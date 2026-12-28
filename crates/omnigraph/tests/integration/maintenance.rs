// Maintenance tests: `optimize` (Lance compact_files) and `cleanup`
// (Lance cleanup_old_versions) at the graph level. Covers no-op edges
// (empty graph, already-optimized graph), the policy-validation contract on
// `cleanup`, and the keep-versions cap that protects head.

use crate::helpers;
use omnigraph_core::staging::transaction_fixture::{Edit, edit};

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Array, LargeBinaryArray, StringArray};
use base64::Engine;
use futures::TryStreamExt;
use lance::Dataset;
use lance::dataset::optimize::{CompactionOptions, compact_files};
use lance::io::WrappingObjectStore;
use lance_core::datatypes::BlobHandling;
use lance_io::utils::tracking_store::IOTracker;
use lance_table::io::commit::ManifestNamingScheme;
use omnigraph::IndexCoverage;
use omnigraph::db::{
    ArtifactRefresh, ArtifactSkip, ConfigurationClear, DeferReason, OptimizeBeforePublish,
    OptimizeCancellation, OptimizeLimits, OptimizePublication, OptimizeRequest, ResourceMeasure,
    RunCancellation, TableCeilings, TableOptimizeOutcome,
};
use omnigraph::db::{CleanupPolicyOptions, MergeOutcome, Omnigraph, ReadTarget, SnapshotId};
use omnigraph::error::{CompletionEvidence, OmniError};
use omnigraph::instrumentation::{QueryIoProbes, with_query_io_probes};
use omnigraph::loader::LoadMode;
use omnigraph::{ExternalBlobBase, ExternalBlobExecutionScope, ExternalBlobPolicy};

use crate::helpers::collector::{
    detached_versions, insert_person, insert_scored, keep_one, main_plan, merge_three_chunk_chain,
    pins_in_history, retained_on, staged_since,
};
use crate::helpers::cost::{
    assert_sweep_delete_requests_flat_in_files, measure_cleanup_after_inserts,
};
use crate::helpers::{
    MUTATION_QUERIES, TEST_DATA, TEST_SCHEMA, count_rows, count_rows_branch, init_and_load,
    mixed_params, mutate_main, snapshot_main,
};

/// Filesystem URI of the live main-branch incarnation of a node table.
/// Physical paths are identity-derived, so test fixtures must resolve the
/// authoritative manifest registration instead of reconstructing a path from
/// the public type name.
async fn node_table_uri(db: &Omnigraph, type_name: &str) -> String {
    let table_key = format!("node:{type_name}");
    let snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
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

async fn person_pin_and_head(db: &Omnigraph, root: &str) -> (u64, u64, String) {
    let snap = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    let entry = snap.dataset("node:Person").unwrap();
    let full = format!("{}/{}", root.trim_end_matches('/'), entry.dataset_path);
    let head = Dataset::open(&full).await.unwrap().version().version;
    let pin = helpers::pinned_version(db, "main", "node:Person").await;
    (pin, head, full)
}

fn assert_same_dataset_entry(
    before: &omnigraph::db::DatasetEntry,
    after: &omnigraph::db::DatasetEntry,
) {
    assert_eq!(after.type_key, before.type_key);
    assert_eq!(after.dataset_path, before.dataset_path);
    assert_eq!(
        after.published_dataset_version,
        before.published_dataset_version
    );
    assert_eq!(after.native_dataset_branch, before.native_dataset_branch);
    assert_eq!(after.entity_count, before.entity_count);
}

async fn add_person_fragments(db: &omnigraph::Session) {
    for (name, age) in [("Eve", 40), ("Frank", 41), ("Grace", 42), ("Heidi", 43)] {
        mutate_main(
            db,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", name)], &[("$age", age as i64)]),
        )
        .await
        .expect("insert");
    }
}

/// Foreign drift: the Person pin restored onto the linear HEAD, then a raw
/// compaction there, above the last linear version. Returns (pin, HEAD, uri).
async fn forge_person_compaction_drift(db: &omnigraph::Session, root: &str) -> (u64, u64, String) {
    add_person_fragments(db).await;
    let (pin, last_linear, full) = person_pin_and_head(db, root).await;
    helpers::forge_linear_head_from_pin(db, "main", "node:Person", 0).await;
    let mut ds = Dataset::open(&full).await.unwrap();
    let metrics = compact_files(&mut ds, CompactionOptions::default(), None)
        .await
        .expect("raw Lance compaction");
    let lance_head_version = ds.version().version;
    assert!(
        lance_head_version > last_linear + 1,
        "raw Lance compaction should land above the restored HEAD"
    );
    assert!(
        metrics.fragments_removed > 0 || metrics.fragments_added > 0,
        "test precondition: raw compaction should rewrite fragments"
    );
    (pin, lance_head_version, full)
}

/// Foreign drift: the Person pin restored onto the linear HEAD, then a raw
/// delete of Alice there. Returns (pin, HEAD, uri).
async fn forge_person_delete_drift(db: &Omnigraph, root: &str) -> (u64, u64, String) {
    let (pin, last_linear, full) = person_pin_and_head(db, root).await;
    helpers::forge_linear_head_from_pin(db, "main", "node:Person", 0).await;
    let mut ds = Dataset::open(&full).await.unwrap();
    let deleted = ds.delete("name = 'Alice'").await.expect("raw Lance delete");
    assert_eq!(deleted.num_deleted_rows, 1, "fixture should delete Alice");
    let lance_head_version = deleted.new_dataset.version().version;
    assert!(
        lance_head_version > last_linear + 1,
        "raw Lance delete should land above the restored HEAD"
    );
    (pin, lance_head_version, full)
}

#[tokio::test]
async fn optimize_on_empty_graph_returns_stats_per_table_with_no_changes() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = Omnigraph::init(uri, TEST_SCHEMA).await.unwrap();

    let head = db.list_commits(None).await.unwrap()[0]
        .graph_commit_id
        .clone();
    let report = db
        .optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap();

    // One outcome per node and edge table, in type-key order; `__manifest`
    // is not a table the run optimizes.
    let keys = report
        .datasets
        .iter()
        .map(|s| s.type_key.as_str())
        .collect::<Vec<_>>();
    let mut sorted = keys.clone();
    sorted.sort();
    assert_eq!(
        keys, sorted,
        "a full-catalog run visits tables in key order"
    );
    assert_eq!(keys.len(), 4);
    for s in &report.datasets {
        assert_eq!(s.outcome, TableOptimizeOutcome::Unchanged, "{s:?}");
        assert_eq!(s.fragments_removed, 0, "{} should not remove", s.type_key);
        assert_eq!(s.fragments_added, 0, "{} should not add", s.type_key);
    }
    assert_eq!(report.input_commit.as_deref(), Some(head.as_str()));
    assert_eq!(report.graph_commit_id, None, "nothing to publish");
    assert_eq!(report.resume_at, None, "no bound stopped the run");
    assert_eq!(
        report.configuration_clear,
        ConfigurationClear::NothingToClear
    );
    assert!(
        !matches!(report.artifact, ArtifactRefresh::Failed(_)),
        "{:?}",
        report.artifact
    );
}

/// A run whose gate hold is used up when its second table's turn comes runs
/// only the first, defers the rest, publishes once, and names the first
/// deferred table; a full-catalog run that starts there visits it first and
/// wraps, so successive runs reach every table.
#[tokio::test]
async fn optimize_stops_at_the_gate_hold_and_resumes_at_the_first_deferred_table() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let bounded = || {
        omnigraph::db::OptimizeRequest::default()
            .with_limits(OptimizeLimits::default().with_max_gate_hold(Duration::ZERO))
    };

    let first = db.optimize_as(None, bounded()).await.unwrap();
    let keys = first
        .datasets
        .iter()
        .map(|s| s.type_key.clone())
        .collect::<Vec<_>>();
    assert_eq!(keys.len(), 4, "every table is reported: {first:?}");
    assert!(
        !matches!(first.datasets[0].outcome, TableOptimizeOutcome::Deferred(_)),
        "the first table always runs: {first:?}"
    );
    for stat in &first.datasets[1..] {
        assert_eq!(
            stat.outcome,
            TableOptimizeOutcome::Deferred(DeferReason::GateHoldLimit),
            "{stat:?}"
        );
        assert_eq!(
            stat.duration,
            Duration::ZERO,
            "a deferred table never started"
        );
    }
    assert_eq!(first.resume_at.as_deref(), Some(keys[1].as_str()));

    let second = db
        .optimize_as(None, bounded().with_start_at(keys[1].clone()))
        .await
        .unwrap();
    let visited = second
        .datasets
        .iter()
        .map(|s| s.type_key.as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        visited,
        [&keys[1], &keys[2], &keys[3], &keys[0]].map(String::as_str),
        "the run starts at the resume position and wraps"
    );
    assert_eq!(second.resume_at.as_deref(), Some(keys[2].as_str()));
    assert_eq!(
        second.input_commit,
        first.graph_commit_id.clone().or(first.input_commit.clone()),
        "each run builds on the head the previous one left"
    );

    // A position after every key wraps to the first, and an unbounded run
    // finishes the catalog and clears the position.
    let wrapped = db
        .optimize_as(
            None,
            omnigraph::db::OptimizeRequest::default().with_start_at("~"),
        )
        .await
        .unwrap();
    assert_eq!(wrapped.datasets[0].type_key, keys[0]);
    assert_eq!(wrapped.resume_at, None);

    // A hold longer than the clock can represent bounds nothing: the run
    // visits every table instead of failing on the deadline's arithmetic
    // after it took the writer gates.
    let unbounded = db
        .optimize_as(
            None,
            omnigraph::db::OptimizeRequest::default()
                .with_limits(OptimizeLimits::default().with_max_gate_hold(Duration::MAX)),
        )
        .await
        .unwrap();
    assert_eq!(unbounded.datasets.len(), 4, "{unbounded:?}");
    for stat in &unbounded.datasets {
        assert!(
            !matches!(stat.outcome, TableOptimizeOutcome::Deferred(_)),
            "{stat:?}"
        );
    }
    assert_eq!(unbounded.resume_at, None);
}

/// A table list runs only those tables, in its order, and neither reads nor
/// sets a resume position; a malformed request is refused before any effect.
#[tokio::test]
async fn optimize_table_list_runs_only_those_tables_and_refuses_bad_requests() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let all = db
        .optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap();
    let keys = all
        .datasets
        .iter()
        .map(|s| s.type_key.clone())
        .collect::<Vec<_>>();

    let listed = db
        .optimize_as(
            None,
            omnigraph::db::OptimizeRequest::default().with_datasets([&keys[2], &keys[0]]),
        )
        .await
        .unwrap();
    let visited = listed
        .datasets
        .iter()
        .map(|s| s.type_key.as_str())
        .collect::<Vec<_>>();
    assert_eq!(visited, [keys[2].as_str(), keys[0].as_str()]);
    assert_eq!(listed.resume_at, None);

    // A bounded list defers its tail but reports no resume position: a list
    // neither reads nor moves it.
    let bounded = db
        .optimize_as(
            None,
            omnigraph::db::OptimizeRequest::default()
                .with_datasets([&keys[2], &keys[0]])
                .with_limits(OptimizeLimits::default().with_max_gate_hold(Duration::ZERO)),
        )
        .await
        .unwrap();
    assert_eq!(
        bounded.datasets[1].outcome,
        TableOptimizeOutcome::Deferred(DeferReason::GateHoldLimit),
        "{bounded:?}"
    );
    assert_eq!(bounded.resume_at, None);

    let head = db.list_commits(None).await.unwrap()[0]
        .graph_commit_id
        .clone();
    for request in [
        omnigraph::db::OptimizeRequest::default().with_datasets(["node:Missing"]),
        omnigraph::db::OptimizeRequest::default().with_datasets([&keys[0], &keys[0]]),
        omnigraph::db::OptimizeRequest::default().with_datasets(Vec::<String>::new()),
        omnigraph::db::OptimizeRequest::default()
            .with_datasets([&keys[0]])
            .with_start_at(keys[1].clone()),
        omnigraph::db::OptimizeRequest::default()
            .with_concurrency(omnigraph::db::OptimizeConcurrency::new(0, 1)),
        omnigraph::db::OptimizeRequest::default().with_limits(
            OptimizeLimits::default()
                .with_table_ceilings(TableCeilings::default().with_source_bytes(2))
                .with_run_source_bytes(1),
        ),
    ] {
        let error = db.optimize_as(None, request.clone()).await.unwrap_err();
        assert_eq!(
            error.completion_evidence(),
            Some(CompletionEvidence::BeforeEffect),
            "{request:?}: {error}"
        );
    }
    assert_eq!(
        db.list_commits(None).await.unwrap()[0].graph_commit_id,
        head,
        "a refused request publishes nothing"
    );
}

fn recording_hook() -> (
    OptimizeBeforePublish,
    std::sync::Arc<std::sync::Mutex<Vec<OptimizePublication>>>,
) {
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorded = std::sync::Arc::clone(&seen);
    let hook = OptimizeBeforePublish::new(move |publication| {
        recorded.lock().unwrap().push(publication);
        async { Ok(()) }
    });
    (hook, seen)
}

#[tokio::test]
async fn optimize_calls_before_publish_once_with_the_nonce_its_commit_answers() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    add_person_fragments(&db).await;
    let head = db.list_commits(None).await.unwrap()[0]
        .graph_commit_id
        .clone();

    let (hook, seen) = recording_hook();
    let report = db
        .optimize_as(None, OptimizeRequest::default().with_before_publish(hook))
        .await
        .unwrap();
    let commit = report.graph_commit_id.clone().expect("the run published");
    let seen = std::mem::take(&mut *seen.lock().unwrap());
    assert_eq!(seen.len(), 1, "the hook runs once: {seen:?}");
    let publication = &seen[0];
    assert!(
        omnigraph_core::graph_commit_id::commit_id_answers(&commit, &publication.nonce).unwrap(),
        "{commit} answers {}",
        publication.nonce
    );
    assert_eq!(publication.input_commit.as_deref(), Some(head.as_str()));
    assert_eq!(publication.input_commit, report.input_commit);
    assert_eq!(
        publication.input_manifest_version,
        report.input_manifest_version
    );
    let outcomes = |tables: &[omnigraph::db::DatasetOptimizeStats]| {
        tables
            .iter()
            .map(|stat| (stat.type_key.clone(), stat.outcome))
            .collect::<Vec<_>>()
    };
    assert_eq!(outcomes(&publication.datasets), outcomes(&report.datasets));

    // A run that stages no table publishes nothing and never calls the hook.
    let (hook, seen) = recording_hook();
    let idle = db
        .optimize_as(None, OptimizeRequest::default().with_before_publish(hook))
        .await
        .unwrap();
    assert_eq!(idle.graph_commit_id, None, "{idle:?}");
    assert!(seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn optimize_publishes_nothing_when_before_publish_fails() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    add_person_fragments(&db).await;
    let head = db.list_commits(None).await.unwrap()[0]
        .graph_commit_id
        .clone();

    // The hook's own evidence claims no effect; the staged rewrites exist, so
    // the run must report them unpublished instead.
    let hook = OptimizeBeforePublish::new(|_| async {
        Err(OmniError::manifest("the operation record was not written").before_effect())
    });
    let error = db
        .optimize_as(None, OptimizeRequest::default().with_before_publish(hook))
        .await
        .unwrap_err();
    assert_eq!(
        error.completion_evidence(),
        Some(CompletionEvidence::Unpublished),
        "{error}"
    );
    assert_eq!(
        db.list_commits(None).await.unwrap()[0].graph_commit_id,
        head,
        "a failed hook publishes nothing"
    );

    // The staged rewrites are unreachable; the next run re-plans and publishes.
    let retry = db
        .optimize_as(None, OptimizeRequest::default())
        .await
        .unwrap();
    assert!(retry.graph_commit_id.is_some(), "{retry:?}");
}

#[tokio::test]
async fn optimize_cancelled_before_it_starts_publishes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    add_person_fragments(&db).await;
    let head = db.list_commits(None).await.unwrap()[0]
        .graph_commit_id
        .clone();

    let cancellation = OptimizeCancellation::new();
    cancellation.cancel();
    let (hook, seen) = recording_hook();
    let report = db
        .optimize_as(
            None,
            OptimizeRequest::default()
                .with_cancellation(cancellation)
                .with_before_publish(hook),
        )
        .await
        .unwrap();
    assert_eq!(report.cancellation, RunCancellation::Cancelled);
    assert!(
        report
            .datasets
            .iter()
            .all(|stat| stat.outcome == TableOptimizeOutcome::Deferred(DeferReason::Cancelled)),
        "{report:?}"
    );
    assert_eq!(report.graph_commit_id, None);
    assert_eq!(report.resume_at, None);
    assert_eq!(report.configuration_clear, ConfigurationClear::NotRun);
    assert_eq!(
        report.artifact,
        ArtifactRefresh::Skipped(ArtifactSkip::Cancelled)
    );
    assert!(
        seen.lock().unwrap().is_empty(),
        "a cancelled run never calls the hook"
    );
    assert_eq!(
        db.list_commits(None).await.unwrap()[0].graph_commit_id,
        head
    );
}

#[tokio::test]
async fn optimize_finishes_a_cancellation_that_arrives_after_its_last_check() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    add_person_fragments(&db).await;

    // The hook runs after the last check, inside the publication helper.
    let cancellation = OptimizeCancellation::new();
    let late = cancellation.clone();
    let hook = OptimizeBeforePublish::new(move |_| {
        late.cancel();
        async { Ok(()) }
    });
    let report = db
        .optimize_as(
            None,
            OptimizeRequest::default()
                .with_cancellation(cancellation)
                .with_before_publish(hook),
        )
        .await
        .unwrap();
    assert_eq!(report.cancellation, RunCancellation::ArrivedLate);
    assert!(report.graph_commit_id.is_some(), "{report:?}");
    assert!(
        report
            .datasets
            .iter()
            .any(|stat| stat.type_key == "node:Person" && stat.committed()),
        "{report:?}"
    );
    assert_eq!(
        report.artifact,
        ArtifactRefresh::Skipped(ArtifactSkip::Cancelled),
        "the edge scan starts only without a cancellation"
    );
}

async fn person_pin(db: &Omnigraph) -> u64 {
    db.snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .published_dataset_version
}

async fn doc_pin(db: &Omnigraph) -> u64 {
    db.snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .dataset("node:Doc")
        .unwrap()
        .published_dataset_version
}

/// Each per-table ceiling defers a table over it with nothing written; the
/// plan holds a deletion file, which records no size, so the byte measure
/// reads it from storage.
#[tokio::test]
async fn optimize_defers_a_table_over_a_ceiling_and_writes_nothing_for_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    add_person_fragments(&db).await;
    // Alice shares her fragment with the other loaded rows, so deleting her
    // writes a deletion file; deleting a row that is a fragment of its own
    // would drop the fragment and leave none.
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "remove_person",
        &helpers::params(&[("$name", "Alice")]),
    )
    .await
    .unwrap();
    let pin = person_pin(&db).await;
    let person = helpers::open_pinned_dataset_for_test(&db, "main", "node:Person").await;
    assert!(
        person
            .get_fragments()
            .iter()
            .any(|fragment| fragment.metadata().deletion_file.is_some()),
        "test precondition: the plan holds a deletion file"
    );

    for (ceilings, measure) in [
        (
            TableCeilings::default().with_source_fragments(1),
            ResourceMeasure::SourceFragments,
        ),
        (
            TableCeilings::default().with_source_rows(1),
            ResourceMeasure::SourceRows,
        ),
        (
            TableCeilings::default().with_source_bytes(1),
            ResourceMeasure::SourceBytes,
        ),
        (
            TableCeilings::default().with_index_rows(1),
            ResourceMeasure::IndexRows,
        ),
    ] {
        let report = db
            .optimize_as(
                None,
                OptimizeRequest::default()
                    .with_limits(OptimizeLimits::default().with_table_ceilings(ceilings)),
            )
            .await
            .unwrap();
        let person = report
            .datasets
            .iter()
            .find(|stat| stat.type_key == "node:Person")
            .unwrap();
        let TableOptimizeOutcome::Deferred(DeferReason::ResourceLimit(exceeded)) = person.outcome
        else {
            panic!("{measure:?}: {person:?}");
        };
        assert_eq!(exceeded.measure, measure);
        assert_eq!(exceeded.ceiling, 1);
        assert!(
            exceeded.measured.is_some_and(|measured| measured > 1),
            "{exceeded:?}"
        );
        assert_eq!(
            report.resume_at, None,
            "a resource limit never moves the resume position"
        );
        assert_eq!(person_pin(&db).await, pin, "{measure:?} wrote nothing");
    }

    // Measured whole, including the deletion file's size, the plan fits.
    let report = db
        .optimize_as(
            None,
            OptimizeRequest::default()
                .with_limits(OptimizeLimits::default().with_run_source_bytes(u64::MAX)),
        )
        .await
        .unwrap();
    let person = report
        .datasets
        .iter()
        .find(|stat| stat.type_key == "node:Person")
        .unwrap();
    assert!(person.committed(), "{person:?}");
    assert!(
        person.source_bytes.is_some_and(|bytes| bytes > 0),
        "{person:?}"
    );
}

/// A size the run cannot read while it measures a plan is not a ceiling the
/// plan passed: the table fails with the storage error, as it does for any
/// other read of its planning, instead of being deferred as a resource limit
/// with the cause dropped. Nothing is written for it, and the other tables
/// still run.
#[tokio::test]
async fn optimize_fails_a_table_whose_plan_size_cannot_be_read() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    add_person_fragments(&db).await;
    // Alice shares her fragment with the other loaded rows, so deleting her
    // writes a deletion file instead of dropping a whole fragment.
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "remove_person",
        &helpers::params(&[("$name", "Alice")]),
    )
    .await
    .unwrap();
    let pin = person_pin(&db).await;
    // The plan's deletion file records no size, so the byte measure asks
    // storage for it: take the file away.
    let deletions =
        std::path::PathBuf::from(node_table_uri(&db, "Person").await).join("_deletions");
    let removed = std::fs::read_dir(&deletions)
        .unwrap()
        .map(|entry| std::fs::remove_file(entry.unwrap().path()).unwrap())
        .count();
    assert!(removed > 0, "test precondition: Person has a deletion file");

    // No plan passes this ceiling; it only makes the run measure.
    let report = db
        .optimize_as(
            None,
            OptimizeRequest::default().with_limits(
                OptimizeLimits::default()
                    .with_table_ceilings(TableCeilings::default().with_source_bytes(u64::MAX)),
            ),
        )
        .await
        .unwrap();
    let person = report
        .datasets
        .iter()
        .find(|stat| stat.type_key == "node:Person")
        .unwrap();
    assert_eq!(person.outcome, TableOptimizeOutcome::Failed, "{person:?}");
    let failure = person.failure.as_ref().expect("the cause is reported");
    assert_eq!(
        failure.completion_evidence(),
        Some(CompletionEvidence::BeforeEffect),
        "{failure}"
    );
    assert!(
        failure.to_string().contains("optimize: size of")
            && failure.to_string().contains("_deletions"),
        "{failure}"
    );
    assert!(
        failure
            .storage_failure()
            .is_some_and(|failure| failure.kind == omnigraph::error::StorageFailureKind::NotFound),
        "{failure:?}"
    );
    assert_eq!(person_pin(&db).await, pin, "nothing was written for Person");
    for stat in report
        .datasets
        .iter()
        .filter(|stat| stat.type_key != "node:Person")
    {
        assert_ne!(stat.outcome, TableOptimizeOutcome::Failed, "{stat:?}");
    }
}

/// A B-tree address remap is index work. Once admitted, it shares the
/// rewrite's detached publication and keeps full index coverage.
#[tokio::test]
async fn optimize_counts_index_remapping_before_writes_and_preserves_coverage() {
    let dir = tempfile::tempdir().unwrap();
    let schema = "node Doc {\n    slug: String @key\n    note: String?\n    n: I64 @index\n    embedding: Vector(4) @index\n}\n";
    let db = helpers::session(
        Omnigraph::init(dir.path().to_str().unwrap(), schema)
            .await
            .unwrap(),
    );
    let lines = (0..4)
        .map(|i| {
            serde_json::json!({
                "type": "Doc",
                "data": {"slug": format!("d{i}"), "note": "n", "n": i, "embedding": [i as f32, 0.0, 0.0, 0.0]},
            })
            .to_string()
        })
        .collect::<Vec<_>>()
        .join("\n");
    db.load_jsonl(&lines, LoadMode::Overwrite).await.unwrap();
    // Settle every index, then prove the table has nothing left to do and
    // every declared index exists.
    db.optimize_as(None, OptimizeRequest::default())
        .await
        .unwrap();
    let settled = db
        .optimize_as(None, OptimizeRequest::default())
        .await
        .unwrap();
    assert!(
        settled.datasets.iter().all(|stat| !stat.committed()),
        "test precondition: {settled:?}"
    );
    let ds = snapshot_main(&db)
        .await
        .unwrap()
        .open_dataset("node:Doc")
        .await
        .unwrap();
    assert!(ds.has_btree_index("n").await.unwrap(), "test precondition");
    assert!(
        ds.has_vector_index("embedding").await.unwrap(),
        "test precondition"
    );
    // Dropping a property is compaction work while every index covers every
    // fragment.
    assert!(
        db.apply_schema("node Doc {\n    slug: String @key\n    n: I64 @index\n    embedding: Vector(4) @index\n}\n")
            .await
            .unwrap()
            .applied
    );
    let pin = doc_pin(&db).await;

    let report = db
        .optimize_as(
            None,
            OptimizeRequest::default().with_limits(
                OptimizeLimits::default()
                    .with_table_ceilings(TableCeilings::default().with_index_rows(1)),
            ),
        )
        .await
        .unwrap();
    let doc = report
        .datasets
        .iter()
        .find(|stat| stat.type_key == "node:Doc")
        .unwrap();
    let TableOptimizeOutcome::Deferred(DeferReason::ResourceLimit(exceeded)) = doc.outcome else {
        panic!("a rewrite that remaps a B-tree must honor its index-row ceiling: {doc:?}");
    };
    assert_eq!(exceeded.measure, ResourceMeasure::IndexRows);
    assert_eq!(exceeded.measured, Some(4));
    assert_eq!(
        doc_pin(&db).await,
        pin,
        "the ceiling refuses before compaction"
    );
    let admitted = db
        .optimize_as(None, OptimizeRequest::default())
        .await
        .unwrap();
    assert!(
        admitted
            .datasets
            .iter()
            .any(|stat| stat.type_key == "node:Doc" && stat.committed())
    );
    assert_eq!(
        doc_pin(&db).await,
        pin + 1,
        "the rewrite is the table's only link: no fold follows it"
    );
    let table = helpers::open_pinned_dataset_for_test(&db, "main", "node:Doc").await;
    let mut lookup = table.scan();
    lookup.filter("n = 2").unwrap().project(&["slug"]).unwrap();
    let plan = lookup.explain_plan(true).await.unwrap();
    assert!(
        plan.contains("ScalarIndexQuery"),
        "the lookup must use the remapped B-tree: {plan}"
    );
    let matches = lookup.try_into_batch().await.unwrap();
    let slugs = matches
        .column_by_name("slug")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(slugs.iter().collect::<Vec<_>>(), [Some("d2")]);
    let settled = db
        .optimize_as(None, OptimizeRequest::default())
        .await
        .unwrap();
    assert!(
        settled.datasets.iter().all(|stat| !stat.committed()),
        "every index still covers every fragment: {settled:?}"
    );

    // A write that inserts rows, or rewrites a row (a merge of an existing
    // key moves it to a new fragment), leaves a fragment outside the id
    // index, so the table has index work again and the ceiling counts its
    // live rows on every run until a run without it folds the index, as
    // docs/user/operations/recorded-operations.md (Table ceilings and the
    // byte budget) says. Both writes leave 5 live rows.
    for (write, slug, n) in [("insert", "d4", 4), ("upsert", "d1", 10)] {
        db.load_jsonl(
            &serde_json::json!({
                "type": "Doc",
                "data": {"slug": slug, "n": n, "embedding": [n as f32, 0.0, 0.0, 0.0]},
            })
            .to_string(),
            LoadMode::Replace,
        )
        .await
        .unwrap();
        let pin = doc_pin(&db).await;
        for _ in 0..2 {
            let report = db
                .optimize_as(
                    None,
                    OptimizeRequest::default().with_limits(
                        OptimizeLimits::default()
                            .with_table_ceilings(TableCeilings::default().with_index_rows(1)),
                    ),
                )
                .await
                .unwrap();
            let doc = report
                .datasets
                .iter()
                .find(|stat| stat.type_key == "node:Doc")
                .unwrap();
            let TableOptimizeOutcome::Deferred(DeferReason::ResourceLimit(exceeded)) = doc.outcome
            else {
                panic!("an {write} is index work again: {doc:?}");
            };
            assert_eq!(exceeded.measure, ResourceMeasure::IndexRows);
            assert_eq!(exceeded.measured, Some(5), "the table's live rows");
            assert_eq!(report.resume_at, None);
            assert_eq!(doc_pin(&db).await, pin, "a deferred table writes nothing");
        }
        let report = db
            .optimize_as(None, OptimizeRequest::default())
            .await
            .unwrap();
        assert!(
            report
                .datasets
                .iter()
                .any(|stat| stat.type_key == "node:Doc" && stat.committed()),
            "a run without the ceiling optimizes it after the {write}: {report:?}"
        );
    }
}

/// The run budget stops the run at the first table that would pass it:
/// that table and every later one are deferred, and the next run resumes
/// there. With no table byte ceiling set, the budget is also that ceiling: a
/// table larger than the budget is deferred `resource_limit` on every run,
/// writes nothing and never moves the resume position, as
/// docs/user/operations/recorded-operations.md (Table ceilings and the byte
/// budget) says.
#[tokio::test]
async fn optimize_byte_budget_defers_the_tables_after_it_and_resumes_there() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    add_person_fragments(&db).await;
    for name in ["Acme", "Beta", "Cygnus", "Delta"] {
        db.load_jsonl(
            &serde_json::json!({"type": "Company", "data": {"name": name}}).to_string(),
            LoadMode::Replace,
        )
        .await
        .unwrap();
    }

    // Measure every table's source bytes in a run whose hook refuses to
    // publish it.
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorded = std::sync::Arc::clone(&seen);
    let probe = OptimizeBeforePublish::new(move |publication| {
        recorded.lock().unwrap().push(publication);
        async { Err(OmniError::manifest("measuring only")) }
    });
    db.optimize_as(
        None,
        OptimizeRequest::default()
            .with_limits(OptimizeLimits::default().with_run_source_bytes(u64::MAX))
            .with_before_publish(probe),
    )
    .await
    .unwrap_err();
    let measured = seen.lock().unwrap()[0]
        .datasets
        .iter()
        .filter_map(|stat| Some((stat.type_key.clone(), stat.source_bytes?)))
        .collect::<Vec<_>>();
    assert_eq!(
        measured
            .iter()
            .map(|(key, _)| key.as_str())
            .collect::<Vec<_>>(),
        ["node:Company", "node:Person"],
        "{measured:?}"
    );

    // A budget below every table's bytes, with no table ceiling: each table
    // is over the ceiling the budget implies, run after run.
    let below = measured[0].1.min(measured[1].1) - 1;
    let pin = person_pin(&db).await;
    for _ in 0..2 {
        let report = db
            .optimize_as(
                None,
                OptimizeRequest::default()
                    .with_limits(OptimizeLimits::default().with_run_source_bytes(below)),
            )
            .await
            .unwrap();
        let mut checked = 0;
        for stat in &report.datasets {
            if !["node:Company", "node:Person"].contains(&stat.type_key.as_str()) {
                continue;
            }
            let TableOptimizeOutcome::Deferred(DeferReason::ResourceLimit(exceeded)) = stat.outcome
            else {
                panic!("{stat:?}");
            };
            assert_eq!(exceeded.measure, ResourceMeasure::SourceBytes);
            assert_eq!(exceeded.ceiling, below, "the budget is the ceiling");
            checked += 1;
        }
        assert_eq!(checked, 2, "{report:?}");
        assert_eq!(report.resume_at, None, "{report:?}");
        assert_eq!(report.graph_commit_id, None, "{report:?}");
        assert_eq!(
            person_pin(&db).await,
            pin,
            "a deferred table is not written"
        );
    }

    // Each table fits alone, both together do not.
    let budget = measured[0].1.max(measured[1].1);
    let limits = OptimizeLimits::default().with_run_source_bytes(budget);

    let report = db
        .optimize_as(None, OptimizeRequest::default().with_limits(limits))
        .await
        .unwrap();
    let outcome = |report: &omnigraph::db::OptimizeReport, key: &str| {
        report
            .datasets
            .iter()
            .find(|stat| stat.type_key == key)
            .unwrap()
            .outcome
    };
    assert!(
        matches!(
            outcome(&report, "node:Company"),
            TableOptimizeOutcome::Optimized
        ),
        "{report:?}"
    );
    assert_eq!(
        outcome(&report, "node:Person"),
        TableOptimizeOutcome::Deferred(DeferReason::ByteBudget)
    );
    assert_eq!(report.resume_at.as_deref(), Some("node:Person"));

    let next = db
        .optimize_as(
            None,
            OptimizeRequest::default()
                .with_limits(limits)
                .with_start_at("node:Person"),
        )
        .await
        .unwrap();
    assert!(
        matches!(
            outcome(&next, "node:Person"),
            TableOptimizeOutcome::Optimized
        ),
        "{next:?}"
    );
    assert_eq!(next.resume_at, None);
}

/// The artifact limit holds before the scan (a lower bound) and during it
/// (the counting build), writes nothing when it stops, and admits the whole
/// object once there is room for it.
#[tokio::test]
async fn optimize_skips_an_artifact_over_its_size_limit() {
    use std::sync::atomic::{AtomicU64, Ordering};
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let artifact = dir.path().join("__graph_index/csr-current.bin");
    let report = db
        .optimize_as(None, OptimizeRequest::default())
        .await
        .unwrap();
    assert_eq!(report.artifact, ArtifactRefresh::Refreshed);
    let size = std::fs::metadata(&artifact).unwrap().len();
    std::fs::remove_file(&artifact).unwrap();

    let bounded = |limit: u64| {
        let builds = std::sync::Arc::new(AtomicU64::new(0));
        let probes = omnigraph::instrumentation::QueryIoProbes {
            graph_build_count: std::sync::Arc::clone(&builds),
            ..Default::default()
        };
        let run = omnigraph::instrumentation::with_query_io_probes(
            probes,
            db.optimize_as(
                None,
                OptimizeRequest::default()
                    .with_limits(OptimizeLimits::default().with_artifact_bytes(limit)),
            ),
        );
        async move { (run.await.unwrap().artifact, builds.load(Ordering::Relaxed)) }
    };

    let (outcome, builds) = bounded(1).await;
    assert!(
        matches!(outcome, ArtifactRefresh::Skipped(ArtifactSkip::SizeLimit { counted, limit: 1 }) if counted > 1),
        "{outcome:?}"
    );
    assert_eq!(builds, 0, "a lower bound over the limit starts no scan");
    assert!(!artifact.exists());

    let (outcome, builds) = bounded(size - 1).await;
    let ArtifactRefresh::Skipped(ArtifactSkip::SizeLimit { counted, limit }) = outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(limit, size - 1);
    assert!(counted > limit, "{counted} vs {limit}");
    assert_eq!(builds, 1, "the counting build started and stopped");
    assert!(!artifact.exists(), "a stopped build writes nothing");

    // The counted header is the widest, so admitting the whole object needs
    // room for its count and length digits.
    let (outcome, _) = bounded(size + 4096).await;
    assert_eq!(outcome, ArtifactRefresh::Refreshed);
    assert_eq!(std::fs::metadata(&artifact).unwrap().len(), size);
}

/// main's history settles a publication whose answer was lost: the input
/// head's child answers the run's nonce, another nonce did not commit, a
/// later commit on main changes neither, an unmoved head stays in doubt, and
/// a page that ends before the child hands its unvisited parent to the next
/// page, which settles it.
#[tokio::test]
async fn resolve_publication_judges_the_input_heads_child() {
    use omnigraph::db::PublicationLookup;
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    add_person_fragments(&db).await;
    let (hook, seen) = recording_hook();
    let report = db
        .optimize_as(None, OptimizeRequest::default().with_before_publish(hook))
        .await
        .unwrap();
    let commit = report.graph_commit_id.clone().expect("the run published");
    let publication = seen.lock().unwrap()[0].clone();
    let lookup = |nonce: String| {
        let input = publication.input_commit.clone();
        let version = publication.input_manifest_version;
        let db = &db;
        async move {
            db.resolve_publication(None, &nonce, input.as_deref(), version, None, 256)
                .await
                .unwrap()
        }
    };
    let committed = PublicationLookup::Committed {
        commit_id: commit.clone(),
    };
    assert_eq!(lookup(publication.nonce.clone()).await, committed);
    assert_eq!(
        lookup("01ARZ3NDEKTSV4RRFFQ69G5FAV".to_string()).await,
        PublicationLookup::NotCommitted
    );

    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Zed")], &[("$age", 50)]),
    )
    .await
    .unwrap();
    assert_eq!(lookup(publication.nonce.clone()).await, committed);

    let head = db.list_commits(None).await.unwrap()[0].clone();
    assert_eq!(
        db.resolve_publication(
            None,
            &publication.nonce,
            Some(&head.graph_commit_id),
            head.graph_manifest_version,
            None,
            256
        )
        .await
        .unwrap(),
        PublicationLookup::HeadUnchanged
    );

    // One commit per page: the tip's page ends before the child and names
    // the child as its next; the page from there settles the run.
    let input = publication.input_commit.as_deref();
    let version = publication.input_manifest_version;
    let PublicationLookup::Walking { next, visited } = db
        .resolve_publication(None, &publication.nonce, input, version, None, 1)
        .await
        .unwrap()
    else {
        panic!("a one-commit page from the tip does not reach the child");
    };
    assert_eq!(visited, 1);
    assert_eq!(next, commit, "the cursor is the unvisited parent");
    assert_eq!(
        db.resolve_publication(None, &publication.nonce, input, version, Some(&next), 1)
            .await
            .unwrap(),
        committed
    );
}

#[tokio::test]
async fn optimize_after_load_then_again_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    // First pass may compact (load wrote real fragments).
    let _first = db
        .optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap();

    let commits_before = db.list_commits(None).await.unwrap();
    let head_before = commits_before
        .first()
        .expect("loaded graph has a lineage head")
        .graph_commit_id
        .clone();

    // Second pass should be a no-op: already-compacted graph produces no
    // fragments_removed / fragments_added.
    let second = db
        .optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap()
        .datasets;
    for s in &second {
        assert_eq!(
            s.fragments_removed, 0,
            "{} re-optimize should be no-op",
            s.type_key
        );
        assert_eq!(
            s.fragments_added, 0,
            "{} re-optimize should be no-op",
            s.type_key
        );
        assert!(
            !s.committed(),
            "{} re-optimize should not commit a new version",
            s.type_key
        );
    }
    let commits_after = db.list_commits(None).await.unwrap();
    assert_eq!(
        commits_after.len(),
        commits_before.len(),
        "steady-state Optimize must not manufacture graph lineage"
    );
    assert_eq!(
        commits_after.first().unwrap().graph_commit_id,
        head_before,
        "steady-state Optimize must preserve the graph head"
    );
    assert!(
        helpers::recovery::sidecar_operation_ids(dir.path()).is_empty(),
        "steady-state Optimize must not arm a recovery sidecar"
    );
}

/// Optimize preserves main's cold registry files and keeps subsequent publishes readable.
#[tokio::test]
async fn optimize_preserves_manifest_registry_fragments() {
    let dir = tempfile::tempdir().unwrap();
    let db = helpers::with_setting(&init_and_load(&dir).await, "history_release_bytes", "2048");

    for i in 0..270 {
        mutate_main(
            &db,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", &format!("p{i}"))], &[("$age", 30)]),
        )
        .await
        .unwrap();
    }

    let manifest_uri = format!("{}/__manifest", dir.path().to_str().unwrap());
    let before = Dataset::open(&manifest_uri).await.unwrap();
    let cold_files: Vec<_> = before
        .fragments()
        .iter()
        .take(before.fragments().len() - 1)
        .flat_map(|fragment| fragment.files.iter().map(|file| file.path.clone()))
        .collect();
    assert!(
        !cold_files.is_empty(),
        "the fixture must release more registry rows than the hot bound"
    );
    let report = db
        .optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap();
    let stats = &report.datasets;
    let after = Dataset::open(&manifest_uri).await.unwrap();
    let after_files: BTreeSet<_> = after
        .fragments()
        .iter()
        .flat_map(|fragment| fragment.files.iter().map(|file| file.path.clone()))
        .collect();
    assert!(
        cold_files.iter().all(|file| after_files.contains(file)),
        "optimize rewrote cold registry files"
    );

    assert!(
        stats.iter().all(|s| s.type_key != "__manifest"),
        "the manifest publisher owns hot and cold fragments, so optimize must not compact them"
    );
    assert_eq!(
        report.configuration_clear,
        ConfigurationClear::NothingToClear,
        "a graph with no stale auto-cleanup keys has nothing to clear"
    );

    assert!(
        !stats
            .iter()
            .any(|s| s.type_key == "_graph_commits" || s.type_key == "_graph_commit_actors"),
        "no commit-graph datasets exist — optimize must not report them"
    );

    let recovery_dir = dir.path().join("__recovery");
    if recovery_dir.exists() {
        let leftover: Vec<_> = std::fs::read_dir(&recovery_dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name())
            .collect();
        assert!(
            leftover.is_empty(),
            "optimize leaked recovery sidecars: {leftover:?}"
        );
    }

    assert!(count_rows(&db, "node:Person").await > 0);
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "after_compact")], &[("$age", 40)]),
    )
    .await
    .unwrap();
    let reopened = Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap();
    assert_eq!(
        count_rows(&reopened, "node:Person").await,
        count_rows(&db, "node:Person").await
    );
}

/// Optimize removes obsolete automatic-cleanup configuration without pruning
/// retained versions of main's manifest.
#[tokio::test]
async fn optimize_clears_stale_auto_cleanup_and_preserves_versions() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    for i in 0..5 {
        mutate_main(
            &db,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", &format!("v{i}"))], &[("$age", 30)]),
        )
        .await
        .unwrap();
    }
    let manifest_uri = format!("{}/__manifest", dir.path().to_str().unwrap());

    // Simulate an upgraded graph: an aggressive stored auto_cleanup config that, if
    // it fired during compaction, would GC old versions.
    {
        let mut ds = Dataset::open(&manifest_uri).await.unwrap();
        ds.update_config([
            ("lance.auto_cleanup.interval", Some("1")),
            ("lance.auto_cleanup.older_than", Some("0s")),
        ])
        .await
        .unwrap();
    }
    let versions_before = Dataset::open(&manifest_uri)
        .await
        .unwrap()
        .versions()
        .await
        .unwrap()
        .len();

    db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap();

    let ds = Dataset::open(&manifest_uri).await.unwrap();
    // (a) the stale auto_cleanup config was cleared (non-destructive by construction).
    assert!(
        !ds.config()
            .keys()
            .any(|k| k.starts_with("lance.auto_cleanup.")),
        "optimize must clear stale auto_cleanup config; config = {:?}",
        ds.config()
    );
    // (b) no version GC: every pre-optimize version survives (compaction + the
    // config-clear each add versions, so the count only grows).
    let versions_after = ds.versions().await.unwrap().len();
    assert!(
        versions_after >= versions_before,
        "optimize must not GC __manifest versions: before={versions_before} after={versions_after}"
    );
}

/// The same non-destructive guarantee on a DATA (node/edge) table, not just the
/// internal tables. `apply_optimize_table_effects` runs `compact_files` / `optimize_indices`
/// with a default `CommitConfig` (`skip_auto_cleanup = false`); on an upgraded
/// graph whose Person table still carries the pre-v7 `lance.auto_cleanup.*` config,
/// those commits would fire Lance's version-GC hook and prune `__manifest`-pinned
/// data-table versions. The path must strip that config first. Without the strip,
/// the aggressive policy below GCs old versions and the config survives the run.
#[tokio::test]
async fn optimize_preserves_versions_under_stale_auto_cleanup_config_on_data_tables() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir
        .path()
        .to_str()
        .unwrap()
        .trim_end_matches('/')
        .to_string();
    let db = init_and_load(&dir).await;
    add_person_fragments(&db).await; // multiple fragments → will_compact

    // Simulate an upgraded graph: set an aggressive stored auto_cleanup config on
    // the Person table. This is an out-of-band Lance commit (an `UpdateConfig`
    // above the table's last linear version); optimize stages on the pin, never
    // the linear HEAD, so it still compacts the table.
    let (_, _, person_full) = person_pin_and_head(&db, &root).await;
    {
        let mut ds = Dataset::open(&person_full).await.unwrap();
        ds.update_config([
            ("lance.auto_cleanup.interval", Some("1")),
            ("lance.auto_cleanup.older_than", Some("0s")),
        ])
        .await
        .unwrap();
    }

    let versions_before = Dataset::open(&person_full)
        .await
        .unwrap()
        .versions()
        .await
        .unwrap()
        .len();
    let rows_before = count_rows(&db, "node:Person").await;

    db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap();

    let ds = Dataset::open(&person_full).await.unwrap();
    assert!(
        ds.config()
            .keys()
            .any(|k| k.starts_with("lance.auto_cleanup.")),
        "the stale auto_cleanup config is inert and left alone; config = {:?}",
        ds.config()
    );
    // (b) no version GC: every pre-optimize version survives (the compaction
    // adds versions, so the count only grows).
    let versions_after = ds.versions().await.unwrap().len();
    assert!(
        versions_after >= versions_before,
        "optimize must not GC Person versions: before={versions_before} after={versions_after}"
    );
    // (c) data is intact — the run rewrote fragments, it did not drop rows.
    assert_eq!(count_rows(&db, "node:Person").await, rows_before);
}

// PR3 (Workstream B): an existing scalar index does not cover fragments
// appended after it was built (build_indices is existence-gated), so those
// rows are scanned unindexed. `optimize` must fold them back in via Lance's
// incremental `optimize_indices`, restoring BTREE coverage. Full-text coverage
// is refreshed only by an explicit rebuild (ADR 0043).
#[tokio::test]
async fn optimize_reindexes_fragments_appended_after_index_build() {
    const SCHEMA: &str = r#"
node Doc {
    slug: String @key
    rank: I32 @index
}
"#;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, SCHEMA).await.unwrap());

    // Loads publish only data effects; establish the initial id + rank BTREEs
    // explicitly through the reconciler before creating partial coverage.
    db.load_jsonl(
        "{\"type\":\"Doc\",\"data\":{\"slug\":\"d1\",\"rank\":1}}\n\
         {\"type\":\"Doc\",\"data\":{\"slug\":\"d2\",\"rank\":2}}",
        LoadMode::Replace,
    )
    .await
    .unwrap();
    db.ensure_indices_as(None).await.unwrap();

    // A second load with NEW keys appends a fragment the existing BTREEs do not
    // cover (the existence gate skips re-building an index that already exists).
    db.load_jsonl(
        "{\"type\":\"Doc\",\"data\":{\"slug\":\"d3\",\"rank\":3}}\n\
         {\"type\":\"Doc\",\"data\":{\"slug\":\"d4\",\"rank\":4}}",
        LoadMode::Replace,
    )
    .await
    .unwrap();

    // Precondition: the appended fragment is unindexed.
    {
        let snap = snapshot_main(&db).await.unwrap();
        let ds = snap.open_dataset("node:Doc").await.unwrap();
        assert!(
            ds.has_unindexed_fragments().await.unwrap(),
            "appended fragment should be unindexed before optimize"
        );
    }

    let stats = db
        .optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap()
        .datasets;

    // Postcondition: optimize_indices folded the scalar tail in, but preserves
    // the existing FTS artifact instead of merging uncertified postings.
    let snap = snapshot_main(&db).await.unwrap();
    let ds = snap.open_dataset("node:Doc").await.unwrap();
    assert!(
        ds.has_unindexed_fragments().await.unwrap(),
        "slug FTS remains partially covered until an explicit full rebuild"
    );
    assert_eq!(
        ds.index_coverage("rank").await.unwrap(),
        IndexCoverage::Indexed,
        "rank BTREE must cover all fragments after optimize"
    );
    let deferred = &stats
        .iter()
        .find(|stat| stat.type_key == "node:Doc")
        .unwrap()
        .pending_indexes;
    assert_eq!(deferred.len(), 1);
    assert_eq!(deferred[0].property, "slug");
    assert!(
        deferred[0]
            .reason
            .contains("omnigraph index rebuild --kind full-text")
    );
    let commits_before = db.list_commits(None).await.unwrap().len();
    for _ in 0..2 {
        let repeated = db
            .optimize_as(None, omnigraph::db::OptimizeRequest::default())
            .await
            .unwrap()
            .datasets;
        let doc = repeated
            .iter()
            .find(|stat| stat.type_key == "node:Doc")
            .unwrap();
        assert!(!doc.committed(), "deferred FTS alone is not optimize work");
        assert_eq!(doc.pending_indexes.len(), 1);
        assert_eq!(doc.pending_indexes[0].property, "slug");
        assert_same_dataset_entry(
            snap.dataset("node:Doc").unwrap(),
            snapshot_main(&db)
                .await
                .unwrap()
                .dataset("node:Doc")
                .unwrap(),
        );
        assert_eq!(recovery_sidecar_count(&dir), 0);
    }
    assert_eq!(db.list_commits(None).await.unwrap().len(), commits_before);
    let rebuilt = db
        .rebuild_full_text_indices_on_as("main", None)
        .await
        .unwrap();
    assert_eq!(rebuilt.rebuilt_indexes.len(), 1);
    assert_eq!(rebuilt.rebuilt_indexes[0].property, "slug");
    let snap = snapshot_main(&db).await.unwrap();
    let ds = snap.open_dataset("node:Doc").await.unwrap();
    assert!(
        !ds.has_unindexed_fragments().await.unwrap(),
        "explicit FTS rebuilding completes coverage without dropping the scalar index"
    );
    assert_eq!(
        ds.index_coverage("rank").await.unwrap(),
        IndexCoverage::Indexed
    );
}

// Regression: `optimize` must compact a graph that has a `Blob` table through
// the same positive path as every other data table; a reintroduced skip would
// hide both fragment growth and a Lance compatibility regression.
//
// History: Lance 8 fixed the first blob-v2 compaction failure, but Lance 9 still
// misclassified a valid empty inline blob at the start of a fragment as null
// during compaction (lance#7965), with a blob-v1 form that could damage a
// neighbouring payload. Lance 10 is therefore the ADR 0033 prerequisite. This
// graph-level twin of `lance_surface_guards.rs::compact_files_succeeds_on_blob_columns`
// proves `optimize` publishes the fixed result atomically with a plain table and
// preserves Arrow validity plus exact bytes, not merely row count.
#[tokio::test]
async fn optimize_compacts_blob_table_alongside_plain_table() {
    async fn assert_doc_blobs(db: &Omnigraph, expected: &[(String, Option<Vec<u8>>)]) {
        let snapshot = snapshot_main(db).await.unwrap();
        let table = snapshot.open_dataset("node:Doc").await.unwrap();
        let mut scanner = table.scan();
        scanner.project(&["slug", "content"]).unwrap();
        scanner.blob_handling(BlobHandling::AllBinary);
        let mut stream = scanner.try_into_stream().await.unwrap();
        let mut actual = Vec::new();
        while let Some(batch) = stream.try_next().await.unwrap() {
            let slugs = batch
                .column_by_name("slug")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let contents = batch
                .column_by_name("content")
                .unwrap()
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap();
            for row in 0..batch.num_rows() {
                actual.push((
                    slugs.value(row).to_owned(),
                    contents.is_valid(row).then(|| contents.value(row).to_vec()),
                ));
            }
        }
        actual.sort_by(|left, right| left.0.cmp(&right.0));
        assert_eq!(
            actual, expected,
            "graph-visible optimize result must preserve null validity, valid empty, and exact bytes"
        );
        assert_eq!(actual[1].1, None, "d1 must remain Arrow-null");
        assert_eq!(
            actual[2].1,
            Some(Vec::new()),
            "d2 must remain a non-null valid empty blob"
        );
    }

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    // One Blob node type (`Doc`) + one plain node type (`Tag`): proves both use
    // the normal compaction path in the same sweep.
    let schema = "\
node Doc {\n    slug: String @key\n    content: Blob?\n}\n\
node Tag {\n    slug: String @key\n}\n";
    let db = helpers::session(Omnigraph::init(uri, schema).await.unwrap());

    // Three two-row writes create the exact lance#7965 shape: payload + null in
    // fragment one, valid empty leading fragment two followed by a neighbouring
    // payload, and two more neighbouring payloads in fragment three.
    db.load_jsonl(
        "{\"type\":\"Doc\",\"data\":{\"slug\":\"d0\",\"content\":\"base64:cm93LXplcm8=\"}}\n\
         {\"type\":\"Doc\",\"data\":{\"slug\":\"d1\",\"content\":null}}",
        LoadMode::Overwrite,
    )
    .await
    .unwrap();
    db.load_jsonl(
        "{\"type\":\"Doc\",\"data\":{\"slug\":\"d2\",\"content\":\"base64:\"}}\n\
         {\"type\":\"Doc\",\"data\":{\"slug\":\"d3\",\"content\":\"base64:cm93LXRocmVl\"}}",
        LoadMode::Replace,
    )
    .await
    .unwrap();
    db.load_jsonl(
        "{\"type\":\"Doc\",\"data\":{\"slug\":\"d4\",\"content\":\"base64:cm93LWZvdXI=\"}}\n\
         {\"type\":\"Doc\",\"data\":{\"slug\":\"d5\",\"content\":\"base64:cm93LWZpdmU=\"}}",
        LoadMode::Replace,
    )
    .await
    .unwrap();
    let expected = vec![
        ("d0".to_string(), Some(b"row-zero".to_vec())),
        ("d1".to_string(), None),
        ("d2".to_string(), Some(Vec::new())),
        ("d3".to_string(), Some(b"row-three".to_vec())),
        ("d4".to_string(), Some(b"row-four".to_vec())),
        ("d5".to_string(), Some(b"row-five".to_vec())),
    ];
    assert_doc_blobs(&db, &expected).await;
    assert_eq!(
        helpers::open_pinned_dataset_for_test(&db, "main", "node:Doc")
            .await
            .get_fragments()
            .len(),
        3,
        "test precondition: valid empty must lead the second of three fragments"
    );
    // Plain table, also multi-fragment so it has something to compact.
    db.load_jsonl("{\"type\":\"Tag\",\"data\":{\"slug\":\"t1\"}}\n{\"type\":\"Tag\",\"data\":{\"slug\":\"t2\"}}", LoadMode::Replace, )
    .await
    .unwrap();
    db.load_jsonl(
        "{\"type\":\"Tag\",\"data\":{\"slug\":\"t3\"}}",
        LoadMode::Replace,
    )
    .await
    .unwrap();

    let original = helpers::checked_fingerprint(&db, "main").await;
    let commits_before = db.list_commits(None).await.unwrap();
    let head_before = commits_before
        .first()
        .expect("seeded graph has a lineage head")
        .graph_commit_id
        .clone();

    let probes = omnigraph::instrumentation::MergeWriteProbes::default();
    let stats = omnigraph::instrumentation::with_merge_write_probes(
        probes.clone(),
        db.optimize_as(None, omnigraph::db::OptimizeRequest::default()),
    )
    .await
    .expect("optimize must not crash on a graph with a Blob table");
    assert_eq!(
        (
            probes.compaction_blob_batch_calls(),
            probes.compaction_blob_batch_rows()
        ),
        (1, 8192),
        "a small-value Blob table still gets the row ceiling set explicitly"
    );

    let doc = stats
        .datasets
        .iter()
        .find(|s| s.type_key == "node:Doc")
        .expect("Doc stat present");
    let tag = stats
        .datasets
        .iter()
        .find(|s| s.type_key == "node:Tag")
        .expect("Tag stat present");
    // Lance 10's null/empty-safe blob-v2 compaction uses the ordinary path.
    assert!(doc.committed(), "blob table compaction must be published");
    assert!(
        doc.fragments_removed >= 2 && doc.fragments_added >= 1,
        "expected a real rewrite of the multi-fragment blob table, got \
         removed={} added={}",
        doc.fragments_removed,
        doc.fragments_added
    );
    assert!(tag.committed(), "plain table compaction must be published");
    let compacted = helpers::checked_fingerprint(&db, "main").await;
    assert_ne!(original.commit_id, compacted.commit_id);
    assert_eq!(original.graph_digest, compacted.graph_digest);
    assert_eq!(original.types, compacted.types);

    // Both productive tables share one graph visibility point. Physical
    // __manifest compaction below may add Lance versions, so lineage is the
    // stable counter for the public Optimize contract.
    let commits_after = db.list_commits(None).await.unwrap();
    assert_eq!(
        commits_after.len(),
        commits_before.len() + 1,
        "one graph-wide Optimize must publish one lineage commit even when two tables move"
    );
    assert_eq!(
        commits_after.first().unwrap().parent_commit_id.as_deref(),
        Some(head_before.as_str()),
        "the graph-wide Optimize commit must extend the prior head"
    );

    // Every exact blob value survives the rewrite through the graph-visible
    // snapshot, including null-vs-empty Arrow validity and neighbouring bytes.
    let count = count_rows(&db, "node:Doc").await;
    assert_eq!(count, 6, "all blob rows must survive compaction");
    assert_doc_blobs(&db, &expected).await;
    assert_eq!(
        helpers::open_pinned_dataset_for_test(&db, "main", "node:Doc")
            .await
            .get_fragments()
            .len(),
        1,
        "graph-published Blob table should expose the compacted single-fragment pin"
    );
}

/// A Blob table of 1 MiB rows compacts in 32-row batches derived from its
/// largest row, across a fragment wider than one batch; every value, the null
/// and the valid empty survive, under one graph commit.
#[tokio::test]
async fn optimize_compacts_large_blob_rows_in_bounded_batches() {
    const MIB: usize = 1024 * 1024;
    // A load decodes at most 32 MiB of Blob input: small rows widen a fragment.
    const LOADS: [(usize, usize); 3] = [(1, 40), (1, 2), (1, 2)];
    let payload = |row: usize, len: usize| vec![u8::try_from(row).unwrap(); len];
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let schema = "node Doc {\n    slug: String @key\n    content: Blob?\n}\n";
    let db = helpers::session(Omnigraph::init(uri, schema).await.unwrap());

    let mut expected = vec![
        ("empty".to_string(), Some(Vec::new())),
        ("null".to_string(), None),
    ];
    let mut row = 0;
    for (load, (large, small)) in LOADS.into_iter().enumerate() {
        let mut lines = Vec::new();
        if load == 0 {
            lines.push(r#"{"type":"Doc","data":{"slug":"null","content":null}}"#.to_string());
            lines.push(r#"{"type":"Doc","data":{"slug":"empty","content":"base64:"}}"#.to_string());
        }
        for index in 0..large + small {
            row += 1;
            let bytes = payload(row, if index < large { MIB } else { 16 });
            lines.push(
                serde_json::json!({
                    "type": "Doc",
                    "data": {
                        "slug": format!("d{row:02}"),
                        "content": format!(
                            "base64:{}",
                            base64::engine::general_purpose::STANDARD.encode(&bytes)
                        ),
                    },
                })
                .to_string(),
            );
            expected.push((format!("d{row:02}"), Some(bytes)));
        }
        let mode = if load == 0 {
            LoadMode::Overwrite
        } else {
            LoadMode::Replace
        };
        db.load_jsonl(&lines.join("\n"), mode).await.unwrap();
    }
    expected.sort_by(|left, right| left.0.cmp(&right.0));
    let fragments_before = helpers::open_pinned_dataset_for_test(&db, "main", "node:Doc")
        .await
        .get_fragments()
        .len();
    let largest_fragment_rows = helpers::open_pinned_dataset_for_test(&db, "main", "node:Doc")
        .await
        .get_fragments()
        .iter()
        .map(|fragment| fragment.metadata().physical_rows.unwrap())
        .max()
        .unwrap();
    assert!(
        fragments_before >= LOADS.len() && largest_fragment_rows > 32,
        "test precondition: one fragment per load and one fragment wider than the \
         derived 32-row batch, got {fragments_before} fragments, the largest \
         {largest_fragment_rows} rows"
    );
    let commits_before = db.list_commits(None).await.unwrap().len();

    let probes = omnigraph::instrumentation::MergeWriteProbes::default();
    let stats = omnigraph::instrumentation::with_merge_write_probes(
        probes.clone(),
        db.optimize_as(None, omnigraph::db::OptimizeRequest::default()),
    )
    .await
    .unwrap();
    assert_eq!(
        probes.compaction_blob_batch_calls(),
        1,
        "the Blob table compacts in one task"
    );
    assert_eq!(
        probes.compaction_blob_batch_rows(),
        32,
        "the task runs with the batch derived from its largest row"
    );
    let doc = stats
        .datasets
        .iter()
        .find(|stat| stat.type_key == "node:Doc")
        .expect("Doc stat present");
    assert!(
        doc.committed(),
        "the Blob table compaction must be published"
    );
    assert_eq!(doc.fragments_removed, fragments_before);
    assert_eq!(
        db.list_commits(None).await.unwrap().len(),
        commits_before + 1,
        "optimize publishes one graph commit"
    );
    assert_eq!(
        helpers::open_pinned_dataset_for_test(&db, "main", "node:Doc")
            .await
            .get_fragments()
            .len(),
        1,
        "the compacted table is one fragment"
    );

    let snapshot = snapshot_main(&db).await.unwrap();
    let table = snapshot.open_dataset("node:Doc").await.unwrap();
    let mut scanner = table.scan();
    scanner.project(&["slug", "content"]).unwrap();
    scanner.blob_handling(BlobHandling::AllBinary);
    let mut stream = scanner.try_into_stream().await.unwrap();
    let mut actual = Vec::new();
    while let Some(batch) = stream.try_next().await.unwrap() {
        let slugs = batch
            .column_by_name("slug")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let contents = batch
            .column_by_name("content")
            .unwrap()
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            actual.push((
                slugs.value(row).to_owned(),
                contents.is_valid(row).then(|| contents.value(row).to_vec()),
            ));
        }
    }
    actual.sort_by(|left, right| left.0.cmp(&right.0));
    assert_eq!(actual.len(), expected.len());
    for (actual, expected) in actual.iter().zip(&expected) {
        assert_eq!(actual.0, expected.0);
        assert!(
            actual.1 == expected.1,
            "row {} changed through compaction (null {} -> {}, length {:?} -> {:?})",
            expected.0,
            expected.1.is_none(),
            actual.1.is_none(),
            expected.1.as_ref().map(Vec::len),
            actual.1.as_ref().map(Vec::len),
        );
    }
}

/// Every `Doc` row's slug and the bytes of the named Blob columns, by slug.
async fn doc_blob_values(db: &Omnigraph, columns: &[&str]) -> Vec<(String, Vec<Option<Vec<u8>>>)> {
    let snapshot = snapshot_main(db).await.unwrap();
    let table = snapshot.open_dataset("node:Doc").await.unwrap();
    let mut scanner = table.scan();
    scanner.project(&[&["slug"], columns].concat()).unwrap();
    scanner.blob_handling(BlobHandling::AllBinary);
    let mut stream = scanner.try_into_stream().await.unwrap();
    let mut rows = Vec::new();
    while let Some(batch) = stream.try_next().await.unwrap() {
        let slugs = batch
            .column_by_name("slug")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            let values = columns
                .iter()
                .map(|column| {
                    let values = batch
                        .column_by_name(column)
                        .unwrap()
                        .as_any()
                        .downcast_ref::<LargeBinaryArray>()
                        .unwrap();
                    values.is_valid(row).then(|| values.value(row).to_vec())
                })
                .collect();
            rows.push((slugs.value(row).to_owned(), values));
        }
    }
    rows.sort_by(|left, right| left.0.cmp(&right.0));
    rows
}

fn base64_blob(bytes: &[u8]) -> String {
    format!(
        "base64:{}",
        base64::engine::general_purpose::STANDARD.encode(bytes)
    )
}

/// A row's Blob columns are summed when sizing the batch: two 1 MiB values on
/// one row derive 16 rows, where the larger column alone would derive 32.
#[tokio::test]
async fn optimize_sizes_a_blob_batch_by_the_sum_of_a_rows_blob_columns() {
    const MIB: usize = 1024 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let schema = "node Doc {\n    slug: String @key\n    content: Blob?\n    preview: Blob?\n}\n";
    let db = helpers::session(
        Omnigraph::init(dir.path().to_str().unwrap(), schema)
            .await
            .unwrap(),
    );
    let rows = [
        ("small", vec![b'c'; 16], vec![b'p'; 16]),
        ("wide", vec![b'C'; MIB], vec![b'P'; MIB]),
    ];
    for (load, (slug, content, preview)) in rows.iter().enumerate() {
        let line = serde_json::json!({
            "type": "Doc",
            "data": {
                "slug": slug,
                "content": base64_blob(content),
                "preview": base64_blob(preview),
            },
        })
        .to_string();
        let mode = if load == 0 {
            LoadMode::Overwrite
        } else {
            LoadMode::Replace
        };
        db.load_jsonl(&line, mode).await.unwrap();
    }

    let probes = omnigraph::instrumentation::MergeWriteProbes::default();
    let stats = omnigraph::instrumentation::with_merge_write_probes(
        probes.clone(),
        db.optimize_as(None, omnigraph::db::OptimizeRequest::default()),
    )
    .await
    .unwrap();
    assert_eq!(probes.compaction_blob_batch_calls(), 1);
    assert_eq!(
        probes.compaction_blob_batch_rows(),
        16,
        "the batch is derived from the row's 2 MiB, not from its largest 1 MiB column"
    );
    let doc = stats
        .datasets
        .iter()
        .find(|stat| stat.type_key == "node:Doc")
        .expect("Doc stat present");
    assert!(
        doc.committed(),
        "the Blob table compaction must be published"
    );
    assert_eq!(doc.fragments_removed, 2);
    let expected = rows
        .into_iter()
        .map(|(slug, content, preview)| (slug.to_string(), vec![Some(content), Some(preview)]))
        .collect::<Vec<_>>();
    assert!(
        doc_blob_values(&db, &["content", "preview"]).await == expected,
        "both Blob columns must survive compaction byte for byte"
    );
}

/// Blob fragments carrying deletion vectors compact: the deleted rows stay
/// gone and every surviving value, the null and the valid empty included, is
/// byte-identical.
#[tokio::test]
async fn optimize_compacts_blob_fragments_with_deleted_rows() {
    let dir = tempfile::tempdir().unwrap();
    let schema = "node Doc {\n    slug: String @key\n    content: Blob?\n}\n";
    let db = helpers::session(
        Omnigraph::init(dir.path().to_str().unwrap(), schema)
            .await
            .unwrap(),
    );
    type Row = (&'static str, Option<Vec<u8>>);
    let loads: [Vec<Row>; 2] = [
        vec![
            ("a0", Some(b"inline".to_vec())),
            ("a1", None),
            ("a2", Some(b"deleted inline".to_vec())),
        ],
        vec![
            ("b0", Some(Vec::new())),
            ("b1", Some(vec![b'd'; 96 * 1024])),
            ("b2", Some(vec![b'p'; 96 * 1024])),
        ],
    ];
    for (load, rows) in loads.iter().enumerate() {
        let lines = rows
            .iter()
            .map(|(slug, content)| {
                serde_json::json!({
                    "type": "Doc",
                    "data": {"slug": slug, "content": content.as_deref().map(base64_blob)},
                })
                .to_string()
            })
            .collect::<Vec<_>>();
        let mode = if load == 0 {
            LoadMode::Overwrite
        } else {
            LoadMode::Replace
        };
        db.load_jsonl(&lines.join("\n"), mode).await.unwrap();
    }
    for slug in ["a2", "b1"] {
        mutate_main(
            &db,
            "query drop($slug: String) {\n    delete Doc where slug = $slug\n}",
            "drop",
            &mixed_params(&[("$slug", slug)], &[]),
        )
        .await
        .unwrap();
    }
    let deletion_files = helpers::open_pinned_dataset_for_test(&db, "main", "node:Doc")
        .await
        .get_fragments()
        .iter()
        .filter(|fragment| fragment.metadata().deletion_file.is_some())
        .count();
    assert_eq!(
        deletion_files, 2,
        "test precondition: both fragments carry a deletion vector"
    );

    let stats = db
        .optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap()
        .datasets;
    let doc = stats
        .iter()
        .find(|stat| stat.type_key == "node:Doc")
        .expect("Doc stat present");
    assert!(
        doc.committed(),
        "the Blob table compaction must be published"
    );
    assert_eq!(doc.fragments_removed, 2);
    let compacted = helpers::open_pinned_dataset_for_test(&db, "main", "node:Doc").await;
    let fragments = compacted.get_fragments();
    assert_eq!(fragments.len(), 1);
    assert!(fragments[0].metadata().deletion_file.is_none());
    let expected = loads
        .into_iter()
        .flatten()
        .filter(|(slug, _)| !["a2", "b1"].contains(slug))
        .map(|(slug, content)| (slug.to_string(), vec![content]))
        .collect::<Vec<_>>();
    assert!(
        doc_blob_values(&db, &["content"]).await == expected,
        "surviving Blob values must be byte-identical after compaction"
    );
}

/// Each compaction task derives its own batch: fragments the id index covers
/// and fragments appended after it plan as two sized tasks, and the last one
/// records 512 rows, where plan-wide sizing would record 32.
#[tokio::test]
async fn optimize_sizes_each_compaction_task_from_its_own_fragments() {
    let dir = tempfile::tempdir().unwrap();
    let schema = "node Doc {\n    slug: String @key\n    content: Blob?\n}\n";
    let db = helpers::session(
        Omnigraph::init(dir.path().to_str().unwrap(), schema)
            .await
            .unwrap(),
    );
    let rows = [
        ("a0", vec![b'a'; 1024 * 1024]),
        ("a1", vec![b'b'; 16]),
        ("b0", vec![b'c'; 64 * 1024]),
        ("b1", vec![b'd'; 16]),
    ];
    for (load, (slug, content)) in rows.iter().enumerate() {
        let line = serde_json::json!({
            "type": "Doc",
            "data": {"slug": slug, "content": base64_blob(content)},
        })
        .to_string();
        let mode = if load == 0 {
            LoadMode::Overwrite
        } else {
            LoadMode::Replace
        };
        db.load_jsonl(&line, mode).await.unwrap();
        if load == 1 {
            db.ensure_indices_as(None).await.unwrap();
        }
    }

    let probes = omnigraph::instrumentation::MergeWriteProbes::default();
    let stats = omnigraph::instrumentation::with_merge_write_probes(
        probes.clone(),
        db.optimize_as(None, omnigraph::db::OptimizeRequest::default()),
    )
    .await
    .unwrap();
    assert_eq!(
        probes.compaction_blob_batch_calls(),
        2,
        "test precondition: indexed and unindexed fragments plan as two tasks"
    );
    assert_eq!(
        probes.compaction_blob_batch_rows(),
        512,
        "the second task is sized by its own 64 KiB row, not the first task's 1 MiB row"
    );
    let doc = stats
        .datasets
        .iter()
        .find(|stat| stat.type_key == "node:Doc")
        .expect("Doc stat present");
    assert!(
        doc.committed(),
        "the Blob table compaction must be published"
    );
    let expected = rows
        .into_iter()
        .map(|(slug, content)| (slug.to_string(), vec![Some(content)]))
        .collect::<Vec<_>>();
    assert!(
        doc_blob_values(&db, &["content"]).await == expected,
        "every Blob value must survive compaction byte for byte"
    );
}

/// External references count nothing toward the batch: a table whose only
/// large Blob cell is a 1 MiB external reference compacts at the row ceiling.
#[tokio::test]
async fn optimize_does_not_size_a_blob_batch_by_external_references() {
    let sources = tempfile::tempdir().unwrap();
    let external_path = sources.path().join("external.bin");
    std::fs::write(&external_path, vec![b'e'; 1024 * 1024]).unwrap();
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
    let dir = tempfile::tempdir().unwrap();
    let schema = "node Doc {\n    slug: String @key\n    content: Blob?\n}\n";
    let db = helpers::session(
        Omnigraph::init(dir.path().to_str().unwrap(), schema)
            .await
            .unwrap()
            .with_external_blob_policy(policy)
            .unwrap(),
    );
    let lines = [
        serde_json::json!({"type": "Doc", "data": {"slug": "external", "content": external_uri}}),
        serde_json::json!({"type": "Doc", "data": {"slug": "small", "content": "base64:AQID"}}),
    ];
    db.load_jsonl(&lines[0].to_string(), LoadMode::Overwrite)
        .await
        .unwrap();
    db.load_jsonl(&lines[1].to_string(), LoadMode::Replace)
        .await
        .unwrap();
    let external = db
        .read_blob_at(
            ReadTarget::branch("main"),
            helpers::node_blob_cell("Doc", "external", "content"),
        )
        .await
        .unwrap();
    assert!(
        matches!(external.content, omnigraph::BlobContent::External(_)),
        "test precondition: the load keeps the external reference as a descriptor"
    );

    // Nor toward the Blob ceiling: only the 3 managed bytes count.
    let bounded = db
        .optimize_as(
            None,
            omnigraph::db::OptimizeRequest::default().with_limits(
                OptimizeLimits::default()
                    .with_table_ceilings(TableCeilings::default().with_blob_bytes(2)),
            ),
        )
        .await
        .unwrap();
    let doc = bounded
        .datasets
        .iter()
        .find(|stat| stat.type_key == "node:Doc")
        .unwrap();
    assert_eq!(
        doc.outcome,
        TableOptimizeOutcome::Deferred(DeferReason::ResourceLimit(
            omnigraph::db::ResourceExceeded {
                measure: ResourceMeasure::BlobBytes,
                measured: Some(3),
                ceiling: 2,
            }
        ))
    );

    let probes = omnigraph::instrumentation::MergeWriteProbes::default();
    let stats = omnigraph::instrumentation::with_merge_write_probes(
        probes.clone(),
        db.optimize_as(None, omnigraph::db::OptimizeRequest::default()),
    )
    .await
    .unwrap();
    assert_eq!(probes.compaction_blob_batch_calls(), 1);
    assert_eq!(
        probes.compaction_blob_batch_rows(),
        8192,
        "a 1 MiB external reference must not lower the batch to 32 rows"
    );
    let doc = stats
        .datasets
        .iter()
        .find(|stat| stat.type_key == "node:Doc")
        .expect("Doc stat present");
    assert!(
        doc.committed(),
        "the Blob table compaction must be published"
    );
    assert_eq!(doc.fragments_removed, 2);
}

/// Deterministic bytes no encoder can shorten, so a window of them found on
/// disk is the stored value.
fn incompressible(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed;
    (0..len)
        .map(|_| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (state >> 56) as u8
        })
        .collect()
}

/// Every file under `root` whose bytes contain `needle`.
fn files_containing(root: &std::path::Path, needle: &[u8]) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else if std::fs::read(&path)
                .unwrap()
                .windows(needle.len())
                .any(|window| window == needle)
            {
                found.push(path);
            }
        }
    }
    found
}

/// The field ids each data file of a table's pinned version lists.
async fn pinned_file_field_ids(db: &Omnigraph, table_key: &str) -> Vec<(String, Vec<i32>)> {
    helpers::open_pinned_dataset_for_test(db, "main", table_key)
        .await
        .get_fragments()
        .iter()
        .flat_map(|fragment| fragment.metadata().files.clone())
        .map(|file| (file.path.clone(), file.fields.to_vec()))
        .collect()
}

/// A drop is logical at apply and erased by maintenance: `optimize` rewrites
/// every fragment still holding a dropped property's values, here one
/// fragment without deletions that Lance's planner leaves alone, in one graph
/// commit with batches sized by the remaining Blob property, and `cleanup`
/// then deletes the old files once nothing retains them, so no file of the
/// graph holds the dropped bytes. A branch made after the drop and before the
/// optimize retains them, even once merged into main, until it is deleted. A
/// table with no dropped column and nothing to compact is neither sized nor
/// committed. Bytes on disk need filesystem assertions.
#[tokio::test]
async fn optimize_then_cleanup_erases_dropped_property_values() {
    const MIB: usize = 1024 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let initial = "node Doc {\n    slug: String @key\n    note: String?\n    content: Blob?\n    secret: Blob?\n}\n\
                   node Tag {\n    slug: String @key\n    icon: Blob?\n}\n";
    let db = helpers::session(
        Omnigraph::init(dir.path().to_str().unwrap(), initial)
            .await
            .unwrap(),
    );
    // Inline, packed and dedicated placements of the dropped Blob, and a
    // 1 MiB kept value that sizes the rewrite's batches.
    let secrets = [
        ("inline", Some(incompressible(1, 512))),
        ("packed", Some(incompressible(2, 96 * 1024))),
        ("dedicated", Some(incompressible(3, 5 * MIB))),
        ("null", None),
    ];
    let content = |slug: &str| match slug {
        "dedicated" => Some(incompressible(4, MIB)),
        "null" => None,
        _ => Some(slug.as_bytes().to_vec()),
    };
    let mut lines = secrets
        .iter()
        .map(|(slug, secret)| {
            serde_json::json!({
                "type": "Doc",
                "data": {
                    "slug": slug,
                    "note": format!("note of {slug}"),
                    "content": content(slug).as_deref().map(base64_blob),
                    "secret": secret.as_deref().map(base64_blob),
                },
            })
            .to_string()
        })
        .collect::<Vec<_>>();
    lines.push(
        serde_json::json!({"type": "Tag", "data": {"slug": "t", "icon": base64_blob(b"icon")}})
            .to_string(),
    );
    db.load_jsonl(&lines.join("\n"), LoadMode::Overwrite)
        .await
        .unwrap();
    // Settle index work, then prove Lance's planner leaves both tables alone.
    db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap();
    for stat in db
        .optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap()
        .datasets
    {
        assert!(!stat.committed(), "test precondition: {stat:?}");
    }
    assert_eq!(
        helpers::open_pinned_dataset_for_test(&db, "main", "node:Doc")
            .await
            .get_fragments()
            .len(),
        1,
        "test precondition: one Doc fragment"
    );
    let dropped_ids = {
        let doc = helpers::open_pinned_dataset_for_test(&db, "main", "node:Doc").await;
        BTreeSet::from([
            doc.schema().field("note").unwrap().id,
            doc.schema().field("secret").unwrap().id,
        ])
    };
    let needles = secrets
        .iter()
        .filter_map(|(_, secret)| secret.as_ref().map(|bytes| bytes[64..96].to_vec()))
        .collect::<Vec<_>>();
    for needle in &needles {
        assert!(
            !files_containing(dir.path(), needle).is_empty(),
            "test precondition: the dropped value is stored"
        );
    }

    let desired = initial
        .replace("    note: String?\n", "")
        .replace("    secret: Blob?\n", "");
    assert!(db.apply_schema(&desired).await.unwrap().applied);
    let files_after_drop = pinned_file_field_ids(&db, "node:Doc").await;
    assert!(
        files_after_drop
            .iter()
            .any(|(_, fields)| dropped_ids.iter().all(|id| fields.contains(id))),
        "test precondition: the drop keeps the data file naming both dropped ids"
    );
    // Its head and fork point pin the table version holding the dropped values.
    db.branch_create("retained").await.unwrap();
    let tag_pin = helpers::pinned_version(&db, "main", "node:Tag").await;
    let commits_before = db.list_commits(None).await.unwrap().len();

    let probes = omnigraph::instrumentation::MergeWriteProbes::default();
    let stats = omnigraph::instrumentation::with_merge_write_probes(
        probes.clone(),
        db.optimize_as(None, omnigraph::db::OptimizeRequest::default()),
    )
    .await
    .unwrap();
    let stat = |key: &str| {
        stats
            .datasets
            .iter()
            .find(|stat| stat.type_key == key)
            .unwrap()
    };
    let doc = stat("node:Doc");
    assert!(
        doc.committed(),
        "the fragment holding dropped values is rewritten"
    );
    assert_eq!((doc.fragments_removed, doc.fragments_added), (1, 1));
    assert!(!stat("node:Tag").committed(), "Tag has nothing to rewrite");
    assert_eq!(
        helpers::pinned_version(&db, "main", "node:Tag").await,
        tag_pin
    );
    assert_eq!(
        (
            probes.compaction_blob_batch_calls(),
            probes.compaction_blob_batch_rows()
        ),
        (1, 32),
        "one task, sized by the kept 1 MiB value, not the dropped 5 MiB one; Tag is not scanned"
    );
    assert_eq!(
        db.list_commits(None).await.unwrap().len(),
        commits_before + 1,
        "optimize publishes one graph commit"
    );
    let live = helpers::open_pinned_dataset_for_test(&db, "main", "node:Doc")
        .await
        .schema()
        .field_ids()
        .into_iter()
        .collect::<BTreeSet<_>>();
    for (path, fields) in pinned_file_field_ids(&db, "node:Doc").await {
        assert!(
            fields.iter().all(|id| live.contains(id)),
            "{path} still names a dropped field id: {fields:?}"
        );
        assert!(files_after_drop.iter().all(|(old, _)| *old != path));
    }
    let mut expected = secrets
        .iter()
        .map(|(slug, _)| (slug.to_string(), vec![content(slug)]))
        .collect::<Vec<_>>();
    expected.sort();
    assert!(
        doc_blob_values(&db, &["content"]).await == expected,
        "the remaining properties survive the rewrite"
    );
    for stat in db
        .optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap()
        .datasets
    {
        assert!(
            !stat.committed(),
            "a second optimize has nothing left: {stat:?}"
        );
    }

    // Older commits still pin the old files until cleanup stops retaining them.
    for needle in &needles {
        assert!(!files_containing(dir.path(), needle).is_empty());
    }
    // Merging the branch does not release its pins, and neither does another
    // optimize of main: cleanup keeps every live branch's head and fork point.
    db.load(
        "retained",
        r#"{"type":"Tag","data":{"slug":"u","icon":"base64:dQ=="}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    assert_eq!(
        db.branch_merge("retained", "main").await.unwrap().outcome,
        MergeOutcome::Merged
    );
    db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap();
    let stats = db.cleanup_as(keep_one(), None).await.unwrap();
    assert!(stats.iter().all(|row| row.error.is_none()), "{stats:?}");
    for needle in &needles {
        assert!(
            !files_containing(dir.path(), needle).is_empty(),
            "the live branch retains the dropped bytes"
        );
    }
    db.branch_delete("retained").await.unwrap();
    let stats = db.cleanup_as(keep_one(), None).await.unwrap();
    assert!(stats.iter().all(|row| row.error.is_none()), "{stats:?}");
    for needle in &needles {
        let found = files_containing(dir.path(), needle);
        assert!(found.is_empty(), "dropped bytes remain in {found:?}");
    }
    let doc_dir = std::path::PathBuf::from(node_table_uri(&db, "Doc").await).join("data");
    for (old, _) in &files_after_drop {
        assert!(!doc_dir.join(old).exists(), "old data file remains: {old}");
        // A local store leaves the emptied sidecar directory behind.
        assert!(
            std::fs::read_dir(doc_dir.join(old.trim_end_matches(".lance")))
                .map_or(true, |mut sidecars| sidecars.next().is_none()),
            "old Blob sidecars remain: {old}"
        );
    }
    assert!(
        doc_blob_values(&db, &["content"]).await == expected,
        "the remaining properties survive cleanup"
    );
}

/// `optimize` publishes its compaction to `__manifest` as a detached pin with
/// fewer fragments, leaves the linear HEAD where it was, and a schema apply
/// on the compacted table then succeeds.
#[tokio::test]
async fn optimize_publishes_compaction_to_manifest_so_schema_apply_succeeds() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir
        .path()
        .to_str()
        .unwrap()
        .trim_end_matches('/')
        .to_string();
    let db = init_and_load(&dir).await;

    // Several separate inserts → multiple Person fragments, so `compact_files`
    // actually merges and moves the Lance HEAD (a single fragment is a no-op).
    for (name, age) in [("Eve", 40), ("Frank", 41), ("Grace", 42), ("Heidi", 43)] {
        mutate_main(
            &db,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", name)], &[("$age", age as i64)]),
        )
        .await
        .expect("insert");
    }
    let (pin_before, head_before, _) = person_pin_and_head(&db, &root).await;
    let fragments_before = helpers::open_pinned_dataset_for_test(&db, "main", "node:Person")
        .await
        .get_fragments()
        .len();

    let stats = db
        .optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap()
        .datasets;
    let person = stats
        .iter()
        .find(|s| s.type_key == "node:Person")
        .expect("Person stat present");
    assert!(
        person.committed(),
        "Person is multi-fragment, so optimize must have compacted it"
    );

    let (pin_after, head_after, _) = person_pin_and_head(&db, &root).await;
    assert_ne!(pin_after, pin_before, "optimize publishes a new pin");
    assert!(
        helpers::is_detached_version(pin_after),
        "the published compaction is a detached version: {pin_after}"
    );
    assert!(
        helpers::open_pinned_dataset_for_test(&db, "main", "node:Person")
            .await
            .get_fragments()
            .len()
            < fragments_before,
        "reads resolve the compacted pin"
    );
    assert_eq!(
        head_after, head_before,
        "optimize never moves the linear HEAD"
    );

    // Reads observe the compacted version with rows preserved (4 seed + 4 inserts).
    assert_eq!(count_rows(&db, "node:Person").await, 8);

    // The headline: an additive (nullable property) migration touching the
    // just-compacted table succeeds, where it previously failed with "stale view".
    let desired = TEST_SCHEMA.replace(
        "    age: I32?\n}",
        "    age: I32?\n    nickname: String?\n}",
    );
    let result = db
        .apply_schema(&desired)
        .await
        .expect("additive schema apply after optimize must succeed");
    assert!(result.applied, "schema apply should report applied=true");
}

/// Optimize plans on the pin: a foreign compaction above the last linear
/// version neither blocks it nor is adopted, and the linear HEAD stays put.
#[tokio::test]
async fn optimize_compacts_the_pin_under_foreign_head_drift() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir
        .path()
        .to_str()
        .unwrap()
        .trim_end_matches('/')
        .to_string();
    let db = init_and_load(&dir).await;
    let (pin_before, head_before, _) = forge_person_compaction_drift(&db, &root).await;
    let rows_before = count_rows(&db, "node:Person").await;

    let stats = db
        .optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap()
        .datasets;
    let person = stats
        .iter()
        .find(|s| s.type_key == "node:Person")
        .expect("Person stat present");
    assert!(
        person.committed(),
        "optimize compacts the multi-fragment pin"
    );

    let (pin_after, head_after, _) = person_pin_and_head(&db, &root).await;
    assert_ne!(pin_after, pin_before, "optimize publishes a new pin");
    assert!(helpers::is_detached_version(pin_after), "{pin_after}");
    assert_eq!(
        head_after, head_before,
        "optimize neither moves nor adopts the foreign HEAD"
    );
    assert_eq!(count_rows(&db, "node:Person").await, rows_before);
}

/// The collector's plan names linear commits above the last linear version
/// as foreign and publishes nothing, and writers stage on the pin
/// regardless: a strict schema apply still succeeds.
#[tokio::test]
async fn foreign_drift_is_listed_without_publishing_and_schema_apply_stages_on_the_pin() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir
        .path()
        .to_str()
        .unwrap()
        .trim_end_matches('/')
        .to_string();
    let db = init_and_load(&dir).await;
    let (pin_before, head_before, _) = forge_person_compaction_drift(&db, &root).await;

    let commits_before = db.list_commits(None).await.unwrap();
    let report = db.cleanup_plan(keep_one()).await.unwrap();
    assert_eq!(
        db.list_commits(None).await.unwrap(),
        commits_before,
        "the collector's plan publishes nothing"
    );
    let person = main_plan(&report, "node:Person");
    let last_linear = person
        .last_linear_version
        .expect("every registration records its last linear version");
    assert_eq!(
        person.foreign_versions,
        (last_linear + 1..=head_before).collect::<Vec<_>>(),
        "the plan names every linear version above the last linear version"
    );

    let (pin_after, head_after, _) = person_pin_and_head(&db, &root).await;
    assert_eq!(pin_after, pin_before);
    assert_eq!(head_after, head_before);

    let desired = TEST_SCHEMA.replace(
        "    age: I32?\n}",
        "    age: I32?\n    nickname: String?\n}",
    );
    let result = db
        .apply_schema(&desired)
        .await
        .expect("strict schema apply stages on the pin under foreign drift");
    assert!(result.applied);
    let (_, head_after_apply, _) = person_pin_and_head(&db, &root).await;
    assert_eq!(
        head_after_apply, head_before,
        "the schema apply neither moves nor adopts the foreign HEAD"
    );
}

#[tokio::test]
async fn a_foreign_delete_is_listed_by_the_collector_and_never_adopted() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir
        .path()
        .to_str()
        .unwrap()
        .trim_end_matches('/')
        .to_string();
    let db = init_and_load(&dir).await;
    let (pin_before, head_before, _) = forge_person_delete_drift(&db, &root).await;

    let report = db.cleanup_plan(keep_one()).await.unwrap();
    let person = main_plan(&report, "node:Person");
    assert!(
        person.foreign_versions.contains(&head_before),
        "the foreign delete is listed: {:?}",
        person.foreign_versions
    );

    let (pin_after, head_after, _) = person_pin_and_head(&db, &root).await;
    assert_eq!(pin_after, pin_before);
    assert_eq!(head_after, head_before);
    assert_eq!(
        count_rows(&db, "node:Person").await,
        4,
        "reads resolve the pin, never the foreign delete"
    );
}

/// A never-written table's linear creation pin under a foreign linear commit:
/// the write stages a detached pin on the pin, the foreign HEAD stays, and
/// the collector lists it as foreign without publishing.
#[tokio::test]
async fn write_on_a_never_written_table_succeeds_over_foreign_drift_and_the_collector_lists_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = helpers::session(
        Omnigraph::init(dir.path().to_str().unwrap(), TEST_SCHEMA)
            .await
            .unwrap(),
    );
    db.load_jsonl(
        r#"{"type":"Person","data":{"name":"Alice","age":30}}"#,
        LoadMode::Append,
    )
    .await
    .unwrap();
    let creation_pin = helpers::pinned_version(&db, "main", "node:Company").await;
    assert!(
        !helpers::is_detached_version(creation_pin),
        "a never-written table keeps its linear creation pin: {creation_pin}"
    );
    let company_uri = node_table_uri(&db, "Company").await;
    let mut raw = Dataset::open(&company_uri).await.unwrap();
    assert_eq!(raw.version().version, creation_pin);
    helpers::lance_delete_inline(&mut raw, "1 = 2").await;
    let forged_head = raw.version().version;
    assert!(
        forged_head > creation_pin,
        "the foreign commit lands above the pin"
    );

    db.load_jsonl(
        r#"{"type":"Company","data":{"name":"Acme"}}"#,
        LoadMode::Append,
    )
    .await
    .expect("the write stages on the pin, not the foreign HEAD");
    let pin = helpers::pinned_version(&db, "main", "node:Company").await;
    assert!(helpers::is_detached_version(pin), "{pin}");
    assert_eq!(count_rows(&db, "node:Company").await, 1);
    assert_eq!(
        Dataset::open(&company_uri).await.unwrap().version().version,
        forged_head,
        "the write neither moves nor adopts the foreign HEAD"
    );

    let report = db.cleanup_plan(keep_one()).await.unwrap();
    let company = main_plan(&report, "node:Company");
    assert_eq!(
        company.foreign_versions,
        vec![forged_head],
        "the foreign commit above the creation pin is listed"
    );
    assert_eq!(
        helpers::pinned_version(&db, "main", "node:Company").await,
        pin
    );
}

fn recovery_sidecar_count(dir: &tempfile::TempDir) -> usize {
    let recovery = dir.path().join("__recovery");
    if !recovery.exists() {
        return 0;
    }
    std::fs::read_dir(recovery).unwrap().count()
}

#[cfg(feature = "failpoints")]
#[tokio::test]
async fn full_text_rebuild_replaces_all_columns_and_segments_in_one_publication() {
    use lance::index::DatasetIndexExt;
    use lance::index::scalar::IndexDetails;
    use lance_index::IndexType;
    use lance_index::scalar::ScalarIndexParams;
    use omnigraph::db::RebuiltFullTextIndex;

    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    db.apply_schema(
        &TEST_SCHEMA
            .replace("age: I32?", "age: I32?\n    biography: String? @index")
            .replace("since: Date?", "since: Date?\n    note: String? @index")
            .replace(
                "edge WorksAt: Person -> Company",
                "edge WorksAt: Person -> Company { note: String? @index }",
            ),
    )
    .await
    .unwrap();
    db.load_jsonl(r#"{"type":"Person","data":{"name":"Alice","age":30,"biography":"organism university running"}}"#, LoadMode::Replace, )
    .await
    .unwrap();
    db.ensure_indices_as(None).await.unwrap();

    helpers::forge_linear_head_from_pin(&db, "main", "node:Person", 0).await;
    let person_uri = node_table_uri(&db, "Person").await;
    let mut raw = Dataset::open(&person_uri).await.unwrap();
    raw.create_index_builder(
        &["name"],
        IndexType::Inverted,
        &lance_index::scalar::InvertedIndexParams::default(),
    )
    .name("historical_name_fts".to_string())
    .await
    .unwrap();
    raw.create_index_builder(&["name"], IndexType::BTree, &ScalarIndexParams::default())
        .name("name_equality".to_string())
        .await
        .unwrap();
    db.failpoint_publish_table_head_without_index_rebuild_for_test("main", "node:Person", None)
        .await
        .unwrap();
    helpers::forge_linear_head_from_pin(&db, "main", "edge:Knows", 0).await;
    let edge_entry = snapshot_main(&db)
        .await
        .unwrap()
        .dataset("edge:Knows")
        .unwrap()
        .clone();
    let mut edge = Dataset::open(&format!("{}/{}", db.uri(), edge_entry.dataset_path))
        .await
        .unwrap();
    edge.create_index_builder(
        &["note"],
        IndexType::Inverted,
        &lance_index::scalar::InvertedIndexParams::default(),
    )
    .name("historical_edge_note_fts".to_string())
    .await
    .unwrap();
    db.failpoint_publish_table_head_without_index_rebuild_for_test("main", "edge:Knows", None)
        .await
        .unwrap();

    let before = snapshot_main(&db).await.unwrap();
    let before_commits = db.list_commits(None).await.unwrap();
    let expected = vec![
        RebuiltFullTextIndex {
            type_key: "edge:Knows".to_string(),
            property: "note".to_string(),
        },
        RebuiltFullTextIndex {
            type_key: "node:Company".to_string(),
            property: "name".to_string(),
        },
        RebuiltFullTextIndex {
            type_key: "node:Person".to_string(),
            property: "biography".to_string(),
        },
        RebuiltFullTextIndex {
            type_key: "node:Person".to_string(),
            property: "name".to_string(),
        },
    ];
    let result = db
        .rebuild_full_text_indices_on_as("main", Some("index-operator"))
        .await
        .unwrap();
    assert_eq!(result.branch, "main");
    assert_eq!(result.rebuilt_indexes, expected);
    let after = snapshot_main(&db).await.unwrap();
    let after_commits = db.list_commits(None).await.unwrap();
    assert_eq!(after_commits.len(), before_commits.len() + 1);
    assert_eq!(
        result.graph_commit_id.as_deref(),
        Some(after_commits[0].graph_commit_id.as_str())
    );
    assert_eq!(after_commits[0].actor_id.as_deref(), Some("index-operator"));
    assert_eq!(
        after_commits[0].parent_commit_id.as_deref(),
        Some(before_commits[0].graph_commit_id.as_str())
    );
    assert_eq!(
        after.graph_manifest_version(),
        before.graph_manifest_version() + 1
    );

    for (table_key, expected_fts) in [("edge:Knows", 1), ("node:Company", 1), ("node:Person", 2)] {
        let old = before.open_dataset(table_key).await.unwrap();
        let new = after.open_dataset(table_key).await.unwrap();
        assert_eq!(
            after.dataset(table_key).unwrap().published_dataset_version,
            before.dataset(table_key).unwrap().published_dataset_version + 1
        );
        assert!(helpers::is_detached_version(
            new.published_dataset_version()
        ));
        let old_indexes = old.load_indices().await.unwrap();
        let new_indexes = new.load_indices().await.unwrap();
        let is_fts = |index: &&lance_table::format::IndexMetadata| {
            index
                .index_details
                .as_ref()
                .is_some_and(|details| IndexDetails(details.clone()).supports_fts())
        };
        assert_eq!(new_indexes.iter().filter(is_fts).count(), expected_fts);
        for old_index in old_indexes.iter() {
            if is_fts(&old_index) {
                assert!(
                    !new_indexes.iter().any(|index| index.uuid == old_index.uuid),
                    "every old full-text segment must be replaced, including historical names"
                );
            } else {
                assert!(
                    new_indexes.iter().any(|index| index.uuid == old_index.uuid),
                    "unrelated indexes and same-column BTREE must remain unchanged"
                );
            }
        }
        assert_eq!(
            old.scan()
                .try_into_stream()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
            new.scan()
                .try_into_stream()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
            "rebuild must preserve exact graph-visible rows"
        );
    }
    // Edge declarations alone do not create FTS: normal ensure only builds
    // edge id/src/dst BTREEs. An existing physical edge FTS is still replaced.
    assert_same_dataset_entry(
        before.dataset("edge:WorksAt").unwrap(),
        after.dataset("edge:WorksAt").unwrap(),
    );
    assert_eq!(recovery_sidecar_count(&dir), 0);

    // A force rebuild remains a real operation after coverage is complete.
    let repeated = db
        .rebuild_full_text_indices_on_as("main", None)
        .await
        .unwrap();
    assert_eq!(repeated.rebuilt_indexes, expected);
    assert_ne!(repeated.graph_commit_id, result.graph_commit_id);
    assert_eq!(
        db.list_commits(None).await.unwrap().len(),
        after_commits.len() + 1
    );
}

/// An index build on a branch builds the declared indexes a type whose first
/// rows landed there lacks, rebuilds a BTREE whose coverage lags the branch's
/// new rows, and publishes both in one commit on that branch, attributed to
/// its actor. Full-text coverage is pending with the rebuild that refreshes
/// it; main keeps its registrations and history; a second run publishes
/// nothing.
#[tokio::test]
async fn index_build_on_a_branch_builds_missing_and_lagging_indexes_issue_840() {
    use omnigraph::db::{BuiltIndex, BuiltIndexAction, BuiltIndexKind};

    let dir = tempfile::tempdir().unwrap();
    let schema =
        format!("{TEST_SCHEMA}\nnode Tag {{\n    slug: String @key\n    rank: I64 @index\n}}\n");
    let db = helpers::init_and_load_with_schema(&dir, &schema).await;
    db.branch_create("feature").await.unwrap();
    db.load(
        "feature",
        concat!(
            r#"{"type":"Tag","data":{"slug":"graphs","rank":1}}"#,
            "\n",
            r#"{"type":"Tag","data":{"slug":"search","rank":2}}"#,
            "\n",
            r#"{"type":"Person","data":{"name":"Eve","age":41}}"#,
        ),
        LoadMode::Replace,
    )
    .await
    .unwrap();
    let main_before = snapshot_main(&db).await.unwrap();
    let main_commits_before = db.list_commits(None).await.unwrap();
    let feature_before = db.snapshot_of(ReadTarget::branch("feature")).await.unwrap();
    let tag = feature_before.open_dataset("node:Tag").await.unwrap();
    assert!(!tag.has_btree_index("__id").await.unwrap());
    assert!(!tag.has_btree_index("rank").await.unwrap());
    assert!(matches!(
        feature_before
            .open_dataset("node:Person")
            .await
            .unwrap()
            .index_coverage("__id")
            .await
            .unwrap(),
        IndexCoverage::Degraded { .. }
    ));

    let result = db
        .ensure_indices_on_as("feature", Some("act-indexer"))
        .await
        .unwrap();
    let built = |type_key: &str, property: &str, kind, action| BuiltIndex {
        type_key: type_key.to_string(),
        property: property.to_string(),
        kind,
        action,
    };
    assert_eq!(result.branch, "feature");
    assert_eq!(
        result.indexes,
        vec![
            built(
                "node:Person",
                "@id",
                BuiltIndexKind::Btree,
                BuiltIndexAction::Refreshed
            ),
            built(
                "node:Tag",
                "@id",
                BuiltIndexKind::Btree,
                BuiltIndexAction::Built
            ),
            built(
                "node:Tag",
                "rank",
                BuiltIndexKind::Btree,
                BuiltIndexAction::Built
            ),
            built(
                "node:Tag",
                "slug",
                BuiltIndexKind::FullText,
                BuiltIndexAction::Built
            ),
        ]
    );
    assert_eq!(result.pending.len(), 1, "{:?}", result.pending);
    assert_eq!(result.pending[0].type_key, "node:Person");
    assert_eq!(result.pending[0].property, "name");
    assert!(
        result.pending[0]
            .reason
            .contains(&omnigraph::error::FULL_TEXT_REBUILD_COMMAND.replace("<branch>", "feature")),
        "{}",
        result.pending[0].reason
    );

    let feature_after = db.snapshot_of(ReadTarget::branch("feature")).await.unwrap();
    let tag = feature_after.open_dataset("node:Tag").await.unwrap();
    for column in ["__id", "rank"] {
        assert!(
            matches!(
                tag.index_coverage(column).await.unwrap(),
                IndexCoverage::Indexed
            ),
            "{column}"
        );
    }
    assert!(matches!(
        feature_after
            .open_dataset("node:Person")
            .await
            .unwrap()
            .index_coverage("__id")
            .await
            .unwrap(),
        IndexCoverage::Indexed
    ));
    let feature_commits = db.list_commits(Some("feature")).await.unwrap();
    assert_eq!(
        result.graph_commit_id.as_deref(),
        Some(feature_commits[0].graph_commit_id.as_str())
    );
    assert_eq!(feature_commits[0].actor_id.as_deref(), Some("act-indexer"));

    let main_after = snapshot_main(&db).await.unwrap();
    for table_key in [
        "node:Person",
        "node:Company",
        "node:Tag",
        "edge:Knows",
        "edge:WorksAt",
    ] {
        assert_same_dataset_entry(
            main_before.dataset(table_key).unwrap(),
            main_after.dataset(table_key).unwrap(),
        );
    }
    assert_eq!(db.list_commits(None).await.unwrap(), main_commits_before);

    let again = db
        .ensure_indices_on_as("feature", Some("act-indexer"))
        .await
        .unwrap();
    assert_eq!(again.graph_commit_id, None);
    assert!(again.indexes.is_empty(), "{:?}", again.indexes);
    assert_eq!(again.pending, result.pending);
    assert_eq!(
        db.list_commits(Some("feature")).await.unwrap(),
        feature_commits
    );
}

/// An `update` of an indexed vector column that leaves a Blob unassigned is
/// a column patch, which withdraws every fragment it touches from the vector
/// index. When that leaves the index covering no fragment, Lance reports no
/// statistics for it, so it has no partition count to keep: `index build`
/// and `optimize` rebuild it as a new declared vector index is built, and
/// build the other indexes of the type, instead of failing the whole batch
/// on every run (findings queue
/// `og-stress-vector-index-after-column-patch-blocks-index-build`).
#[tokio::test]
async fn index_build_and_optimize_rebuild_a_vector_index_a_column_patch_left_empty() {
    use lance::index::DatasetIndexExt;
    use omnigraph::db::{BuiltIndex, BuiltIndexAction, BuiltIndexKind};

    const SCHEMA: &str = "node D {\n    slug: String @key\n    n: I64?\n    s: String?\n    b: Blob?\n    v: Vector(4)? @index\n}\n";
    const UPDATE: &str = r#"
query patch($v: Vector(4)?) {
    update D set { v: $v } where slug in ["k5", "k2"]
}
"#;
    // The vector index's segments, how many of them cover no fragment, and
    // how many current fragments they leave uncovered.
    async fn vector_index(db: &Omnigraph) -> (usize, usize, usize) {
        let ds = helpers::open_pinned_dataset_for_test(db, "main", "node:D").await;
        let field = ds.schema().field("v").unwrap().id;
        let indices = ds.load_indices().await.unwrap();
        let segments = indices
            .iter()
            .filter(|index| index.fields == [field])
            .collect::<Vec<_>>();
        let empty = segments
            .iter()
            .filter(|segment| {
                segment
                    .fragment_bitmap
                    .as_ref()
                    .is_some_and(|bitmap| bitmap.is_empty())
            })
            .count();
        let uncovered = ds
            .get_fragments()
            .iter()
            .filter(|fragment| {
                !segments.iter().any(|segment| {
                    segment
                        .fragment_bitmap
                        .as_ref()
                        .is_some_and(|bitmap| bitmap.contains(fragment.id() as u32))
                })
            })
            .count();
        (segments.len(), empty, uncovered)
    }

    let dir = tempfile::tempdir().unwrap();
    let db = helpers::session(
        Omnigraph::init(dir.path().to_str().unwrap(), SCHEMA)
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
    db.optimize_as(None, OptimizeRequest::default())
        .await
        .unwrap();
    assert_eq!(vector_index(&db).await, (1, 0, 0));

    mutate_main(
        &db,
        UPDATE,
        "patch",
        &helpers::vector_param("v", &[2.0, 1.0, 0.5, 0.0]),
    )
    .await
    .unwrap();
    let (segments, empty, uncovered) = vector_index(&db).await;
    assert_eq!(segments, 1, "the patch keeps the index's definition");
    assert_eq!(empty, 1, "the patch leaves no segment covering a fragment");
    assert!(uncovered > 0, "the patch withdraws the fragment it touched");

    let built = db.ensure_indices_on_as("main", None).await.unwrap();
    assert!(
        built.indexes.contains(&BuiltIndex {
            type_key: "node:D".to_string(),
            property: "v".to_string(),
            kind: BuiltIndexKind::Vector,
            action: BuiltIndexAction::Refreshed,
        }),
        "{:?}",
        built.indexes
    );
    assert_eq!(vector_index(&db).await, (1, 0, 0));

    // The same state reached again, then folded by optimize.
    mutate_main(
        &db,
        UPDATE,
        "patch",
        &helpers::vector_param("v", &[0.0, 1.0, 2.0, 3.0]),
    )
    .await
    .unwrap();
    let (segments, empty, uncovered) = vector_index(&db).await;
    assert_eq!(
        (segments, empty),
        (1, 1),
        "the patch empties the index again"
    );
    assert_ne!(uncovered, 0);
    let optimized = db
        .optimize_as(None, OptimizeRequest::default())
        .await
        .unwrap();
    for table in &optimized.datasets {
        assert_ne!(
            table.outcome,
            TableOptimizeOutcome::Failed,
            "{}: {:?}",
            table.type_key,
            table.failure
        );
    }
    assert_eq!(vector_index(&db).await, (1, 0, 0));

    let rows = helpers::query_main(
        &db,
        "query near($q: Vector(4)) { match { $d: D } return { $d.slug } order { nearest($d.v, $q) } limit 1 }",
        "near",
        &helpers::vector_param("q", &[0.0, 1.0, 2.0, 3.0]),
    )
    .await
    .unwrap();
    assert_eq!(rows.num_rows(), 1);
}

/// A branch rebuild stages a detached pin on the inherited location; main's
/// registrations and rows stay as they were.
#[tokio::test]
async fn full_text_rebuild_on_a_branch_stages_on_the_inherited_location_without_changing_main() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    db.branch_create("feature").await.unwrap();
    let inherited = db.snapshot_of(ReadTarget::branch("feature")).await.unwrap();
    db.ensure_indices_on_as("feature", None).await.unwrap();
    assert_same_dataset_entry(
        inherited.dataset("node:Person").unwrap(),
        db.snapshot_of(ReadTarget::branch("feature"))
            .await
            .unwrap()
            .dataset("node:Person")
            .unwrap(),
    );
    add_person_fragments(&db).await;
    let main_before = snapshot_main(&db).await.unwrap();
    let main_commits_before = db.list_commits(None).await.unwrap();
    let feature_commits_before = db.list_commits(Some("feature")).await.unwrap();

    let result = db
        .rebuild_full_text_indices_on_as("feature", None)
        .await
        .unwrap();
    assert_eq!(result.branch, "feature");
    assert_eq!(result.rebuilt_indexes.len(), 2);
    let feature = db.snapshot_of(ReadTarget::branch("feature")).await.unwrap();
    let main_after = snapshot_main(&db).await.unwrap();
    for table_key in ["node:Person", "node:Company"] {
        let entry = feature.dataset(table_key).unwrap();
        assert_eq!(entry.native_dataset_branch, None);
        assert_eq!(
            entry.dataset_path,
            inherited.dataset(table_key).unwrap().dataset_path
        );
        let rebuilt_pin = feature
            .open_dataset(table_key)
            .await
            .unwrap()
            .published_dataset_version();
        assert!(helpers::is_detached_version(rebuilt_pin), "{rebuilt_pin}");
        assert_ne!(
            rebuilt_pin,
            inherited
                .open_dataset(table_key)
                .await
                .unwrap()
                .published_dataset_version()
        );
        assert_same_dataset_entry(
            main_before.dataset(table_key).unwrap(),
            main_after.dataset(table_key).unwrap(),
        );
        let inherited_indexes = inherited
            .open_dataset(table_key)
            .await
            .unwrap()
            .load_indices()
            .await
            .unwrap();
        let rebuilt_indexes = feature
            .open_dataset(table_key)
            .await
            .unwrap()
            .load_indices()
            .await
            .unwrap();
        assert!(
            inherited_indexes
                .iter()
                .any(|old| !rebuilt_indexes.iter().any(|new| new.uuid == old.uuid)),
            "the branch rebuild must publish new full-text artifacts"
        );
    }
    for table_key in ["edge:Knows", "edge:WorksAt"] {
        assert_same_dataset_entry(
            inherited.dataset(table_key).unwrap(),
            feature.dataset(table_key).unwrap(),
        );
    }
    assert_eq!(
        count_rows_branch(&db, "feature", "node:Person").await,
        4,
        "rebuild reads the inherited pin, never the advanced main HEAD"
    );
    assert_eq!(count_rows(&db, "node:Person").await, 8);
    assert_eq!(
        db.list_commits(None).await.unwrap().len(),
        main_commits_before.len()
    );
    let feature_commits = db.list_commits(Some("feature")).await.unwrap();
    assert_eq!(feature_commits.len(), feature_commits_before.len() + 1);
    assert_eq!(
        result.graph_commit_id.as_deref(),
        Some(feature_commits[0].graph_commit_id.as_str())
    );
    assert_eq!(recovery_sidecar_count(&dir), 0);
}

#[tokio::test]
async fn full_text_rebuild_reports_empty_builds_but_not_no_work() {
    let no_fts = tempfile::tempdir().unwrap();
    let db = Omnigraph::init(
        no_fts.path().to_str().unwrap(),
        "node Doc { n: I64 @key }\nedge Link: Doc -> Doc { note: String @index }",
    )
    .await
    .unwrap();
    let before = snapshot_main(&db).await.unwrap();
    let result = db
        .rebuild_full_text_indices_on_as("main", None)
        .await
        .unwrap();
    assert_eq!(result.branch, "main");
    assert_eq!(result.graph_commit_id, None);
    assert!(result.rebuilt_indexes.is_empty());
    assert_eq!(
        snapshot_main(&db).await.unwrap().graph_manifest_version(),
        before.graph_manifest_version()
    );
    assert_eq!(recovery_sidecar_count(&no_fts), 0);

    let empty = tempfile::tempdir().unwrap();
    let db = Omnigraph::init(empty.path().to_str().unwrap(), TEST_SCHEMA)
        .await
        .unwrap();
    let before = snapshot_main(&db).await.unwrap();
    let result = db
        .rebuild_full_text_indices_on_as("main", None)
        .await
        .unwrap();
    assert_eq!(result.rebuilt_indexes.len(), 2);
    assert!(result.graph_commit_id.is_some());
    let after = snapshot_main(&db).await.unwrap();
    assert_eq!(
        after.graph_manifest_version(),
        before.graph_manifest_version() + 1
    );
    for table_key in ["node:Person", "node:Company"] {
        let table = after.open_dataset(table_key).await.unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 0);
        assert!(table.has_fts_index("name").await.unwrap());
        assert_eq!(
            after.dataset(table_key).unwrap().published_dataset_version,
            before.dataset(table_key).unwrap().published_dataset_version + 1
        );
    }
    assert_eq!(recovery_sidecar_count(&empty), 0);
}

#[cfg(feature = "failpoints")]
#[tokio::test]
async fn full_text_rebuild_refuses_unsupported_physical_inventory_before_effects() {
    use lance::index::DatasetIndexExt;
    use lance_index::IndexType;

    for missing_kind in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = init_and_load(&dir).await;
        helpers::forge_linear_head_from_pin(&db, "main", "node:Person", 0).await;
        let mut raw = Dataset::open(&node_table_uri(&db, "Person").await)
            .await
            .unwrap();
        // The internal ID is a physical String but not a graph text property.
        // The other case models unsupported external/legacy missing-kind metadata,
        // even on a declared, otherwise rebuildable text property.
        raw.create_index_builder(
            &[if missing_kind { "name" } else { "__id" }],
            IndexType::Inverted,
            &lance_index::scalar::InvertedIndexParams::default(),
        )
        .name("unsupported_internal_id_fts".to_string())
        .await
        .unwrap();
        if missing_kind {
            let current = raw
                .load_indices()
                .await
                .unwrap()
                .iter()
                .find(|index| index.name == "unsupported_internal_id_fts")
                .unwrap()
                .clone();
            let mut legacy = current.clone();
            legacy.index_details = None;
            legacy.index_version = 0;
            let transaction = lance::dataset::transaction::Transaction::new(
                raw.version().version,
                lance::dataset::transaction::Operation::CreateIndex {
                    new_indices: vec![legacy],
                    removed_indices: vec![current],
                },
                None,
            );
            raw = lance::dataset::CommitBuilder::new(std::sync::Arc::new(raw))
                .execute(transaction)
                .await
                .unwrap();
            assert!(raw.load_indices().await.unwrap().iter().any(|index| {
                index.name == "unsupported_internal_id_fts" && index.index_details.is_none()
            }));
        }
        db.failpoint_publish_table_head_without_index_rebuild_for_test("main", "node:Person", None)
            .await
            .unwrap();
        let before = snapshot_main(&db).await.unwrap();
        let mut heads_before = Vec::new();
        for table_key in ["node:Company", "node:Person"] {
            let entry = before.dataset(table_key).unwrap();
            heads_before.push(
                Dataset::open(&format!("{}/{}", db.uri(), entry.dataset_path))
                    .await
                    .unwrap()
                    .version()
                    .version,
            );
        }
        let error = db
            .rebuild_full_text_indices_on_as("main", None)
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("unsupported_internal_id_fts"),
            "{error}"
        );
        assert!(
            error.to_string().contains(if missing_kind {
                "docs/user/operations/upgrade.md#unsupported-index-inventory"
            } else {
                "only single, non-list"
            }),
            "{error}"
        );
        assert_eq!(
            snapshot_main(&db).await.unwrap().graph_manifest_version(),
            before.graph_manifest_version()
        );
        let after = snapshot_main(&db).await.unwrap();
        for (table_key, head_before) in ["node:Company", "node:Person"]
            .into_iter()
            .zip(heads_before)
        {
            let entry = before.dataset(table_key).unwrap();
            assert_same_dataset_entry(entry, after.dataset(table_key).unwrap());
            let head = Dataset::open(&format!("{}/{}", db.uri(), entry.dataset_path))
                .await
                .unwrap();
            assert_eq!(head.version().version, head_before);
        }
        assert_eq!(recovery_sidecar_count(&dir), 0);
    }
}

// Regression: `optimize` must REFUSE when an unresolved recovery sidecar is
// pending. Operating on an unrecovered graph could publish a partial write that
// the all-or-nothing recovery sweep would roll back; the operator must reopen
// (run the recovery sweep) first.
#[tokio::test]
async fn cleanup_without_any_policy_option_errors() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    let err = db
        .cleanup_as(CleanupPolicyOptions::default(), None)
        .await
        .expect_err("cleanup with no policy options must error");

    let msg = format!("{}", err);
    assert!(
        msg.contains("keep_versions") && msg.contains("older_than"),
        "error should name the two policy fields, got: {msg}"
    );

    // An age the calendar cannot subtract is refused, not a panic, by both
    // the plan and the run.
    let unrepresentable = CleanupPolicyOptions {
        keep_versions: None,
        older_than: Some(Duration::from_secs(u64::MAX)),
    };
    for err in [
        db.cleanup_plan(unrepresentable.clone())
            .await
            .expect_err("plan must refuse"),
        db.cleanup_as(unrepresentable, None)
            .await
            .expect_err("cleanup must refuse"),
    ] {
        let msg = err.to_string();
        assert!(
            msg.contains("earliest representable time"),
            "error should name the unrepresentable age, got: {msg}"
        );
    }
}

#[tokio::test]
async fn cleanup_keep_one_preserves_head_and_table_remains_readable() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    add_person_fragments(&db).await;

    let people_before = count_rows(&db, "node:Person").await;
    assert!(
        people_before > 0,
        "fixture should seed Person rows for this test to be meaningful"
    );

    let person_uri = node_table_uri(&db, "Person").await;
    assert!(
        detached_versions(&person_uri).await.len() > 1,
        "precondition: Person must have history to collect"
    );

    let _stats = db
        .cleanup_as(
            CleanupPolicyOptions {
                keep_versions: Some(1),
                older_than: None,
            },
            None,
        )
        .await
        .unwrap();

    assert_eq!(count_rows(&db, "node:Person").await, people_before);
    let pin = helpers::pinned_version(&db, "main", "node:Person").await;
    assert_eq!(
        detached_versions(&person_uri).await,
        BTreeSet::from([pin]),
        "keep=1 retains exactly the pin of the one retained `__manifest` version"
    );
}

// contract: E1, read+reclaim
#[tokio::test]
async fn cleanup_keeps_a_snapshot_until_its_last_scan_stream_drops_issue_958() {
    // Reopen on every sweep so no graph handle spans two steps.
    async fn sweep(uri: &str, person: &str) -> BTreeSet<u64> {
        let db = Omnigraph::open(uri).await.unwrap();
        let rows = db.cleanup_as(keep_one(), None).await.unwrap();
        assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
        detached_versions(person).await
    }

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = init_and_load(&dir).await;
    insert_person(&db, "main", "before").await;
    let person = node_table_uri(&db, "Person").await;
    let pin = helpers::pinned_version(&db, "main", "node:Person").await;
    let snapshot = snapshot_main(&db).await.unwrap();
    db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();
    drop(db);

    assert!(sweep(uri, &person).await.contains(&pin), "snapshot");
    let dataset = snapshot.open_dataset("node:Person").await.unwrap();
    drop(snapshot);
    assert!(sweep(uri, &person).await.contains(&pin), "dataset");
    let scanner = dataset.scan();
    drop(dataset);
    assert!(sweep(uri, &person).await.contains(&pin), "scanner");
    let stream = scanner.try_into_stream().await.unwrap();
    drop(scanner);
    assert!(sweep(uri, &person).await.contains(&pin), "stream");

    let batches = stream.try_collect::<Vec<_>>().await.unwrap();
    assert!(
        helpers::collect_column_strings(&batches, "name")
            .iter()
            .any(|name| name == "before")
    );
    assert!(!sweep(uri, &person).await.contains(&pin), "stream dropped");

    // An idle handle holds no read. A new index report must capture the live
    // branch, even after a different handle has swept its old table version.
    let idle = Omnigraph::open(uri).await.unwrap();
    let stale = helpers::pinned_version(&idle, "main", "node:Person").await;
    let writer = helpers::session(Omnigraph::open(uri).await.unwrap());
    insert_person(&writer, "main", "after").await;
    drop(writer);
    assert!(!sweep(uri, &person).await.contains(&stale), "idle handle");
    // Cleanup can itself publish a release decision. Compare with a cold open
    // after the sweep, before the idle handle has done any other work.
    let fresh = Omnigraph::open(uri).await.unwrap();
    let head = snapshot_main(&fresh)
        .await
        .unwrap()
        .graph_manifest_version();
    let report = idle.index_status("main", None).await.unwrap();
    assert_eq!(report.graph_manifest_version, head);
}

#[tokio::test]
async fn cleanup_keep_exceeding_history_preserves_every_available_version() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let person_uri = node_table_uri(&db, "Person").await;
    add_person_fragments(&db).await;
    let before = detached_versions(&person_uri).await;
    assert!(before.len() > 1, "fixture must contain version history");
    let keep_ten = CleanupPolicyOptions {
        keep_versions: Some(10),
        older_than: None,
    };
    let plan = db.cleanup_plan(keep_ten.clone()).await.unwrap();
    assert!(
        retained_on(&plan, None).would_prune.is_empty(),
        "precondition: keep 10 exceeds main's `__manifest` history: {:?}",
        plan.branches
    );

    let pins = pins_in_history(&db, "main", "node:Person").await;
    db.cleanup_as(keep_ten, None).await.unwrap();

    // Every version a commit pins stays; only a chain's links below its
    // pinned tip (the first load's effect beneath its full-text declaration)
    // are reclaimed.
    let after = detached_versions(&person_uri).await;
    assert_eq!(
        after,
        &before & &pins,
        "keep greater than available history must not become an unbounded cleanup"
    );
}

#[tokio::test]
async fn cleanup_older_than_zero_preserves_head() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    // Aggressive policy: every version is "older than zero seconds ago".
    // Lance must still preserve the head manifest, so the table is openable
    // afterwards and a subsequent load still works.
    let _stats = db
        .cleanup_as(
            CleanupPolicyOptions {
                keep_versions: None,
                older_than: Some(Duration::from_secs(0)),
            },
            None,
        )
        .await
        .unwrap();

    // Smoke test: after aggressive cleanup, we can still read and write the
    // graph — head wasn't pruned.
    db.load_jsonl(TEST_DATA, LoadMode::Replace).await.unwrap();
}

#[tokio::test]
async fn cleanup_preserves_main_version_pinned_by_live_lazy_branch() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    db.branch_create("feature").await.unwrap();
    let feature_before = db.snapshot_of(ReadTarget::branch("feature")).await.unwrap();
    let feature_person = feature_before.dataset("node:Person").unwrap();
    assert_eq!(
        feature_person.native_dataset_branch, None,
        "precondition: Person must still be inherited lazily from main"
    );
    let pinned_main_version = feature_person.published_dataset_version;
    let feature_people_before = count_rows_branch(&db, "feature", "node:Person").await;

    // Move main far enough that keep=1 would collect the version inherited by
    // the lazy branch unless cleanup accounts for graph-level branch pins.
    add_person_fragments(&db).await;
    let main_person_version = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .published_dataset_version;
    assert!(
        pinned_main_version < main_person_version.saturating_sub(1),
        "precondition: lazy-branch pin must fall outside keep=1 retention"
    );

    db.cleanup_as(
        CleanupPolicyOptions {
            keep_versions: Some(1),
            older_than: None,
        },
        None,
    )
    .await
    .unwrap();

    assert_eq!(
        count_rows_branch(&db, "feature", "node:Person").await,
        feature_people_before,
        "cleanup must preserve the exact main-table version inherited by a live lazy branch"
    );

    // The same floor must constrain a time-only policy. Lance combines the
    // timestamp and version predicates with AND, so injecting the branch pin
    // as `before_version` keeps the inherited version even when every old
    // manifest satisfies the timestamp cutoff.
    db.cleanup_as(
        CleanupPolicyOptions {
            keep_versions: None,
            older_than: Some(Duration::from_secs(0)),
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        count_rows_branch(&db, "feature", "node:Person").await,
        feature_people_before,
        "time-only cleanup must honor the same live lazy-branch floor"
    );
}

/// A branch started at a past commit keeps that commit retained: its first
/// `__manifest` version is its base, which cleanup always retains with every
/// table version it pins. A commit whose table versions cleanup reclaimed
/// starts no branch: the refusal names the released commit, and nothing is
/// created.
#[tokio::test]
async fn cleanup_retains_the_commit_a_branch_starts_at() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let loaded = db.list_commits(Some("main")).await.unwrap()[0]
        .graph_commit_id
        .clone();
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Ian")], &[("$age", 40)]),
    )
    .await
    .unwrap();
    let ian = db.list_commits(Some("main")).await.unwrap()[0]
        .graph_commit_id
        .clone();
    add_person_fragments(&db).await;
    let at = |id: &str| ReadTarget::snapshot(SnapshotId::new(id));

    db.branch_create_from(at(&loaded), "at-load").await.unwrap();
    let people_at_load = count_rows_branch(&db, "at-load", "node:Person").await;
    db.cleanup_as(
        CleanupPolicyOptions {
            keep_versions: Some(1),
            older_than: None,
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        count_rows_branch(&db, "at-load", "node:Person").await,
        people_at_load,
        "the branch's base keeps the commit's table versions"
    );
    db.branch_create_from(at(&loaded), "again")
        .await
        .expect("a commit a live branch starts at stays retained");

    let refused = db
        .branch_create_from(at(&ian), "at-ian")
        .await
        .expect_err("cleanup reclaimed the Person version Ian's commit pins")
        .into_completion_evidence()
        .0;
    assert!(
        matches!(
            &refused,
            OmniError::SnapshotReleased { graph_commit_id } if graph_commit_id == &ian
        ),
        "{refused:?}"
    );
    assert!(
        !db.branch_list()
            .await
            .unwrap()
            .iter()
            .any(|branch| branch == "at-ian")
    );
}

#[tokio::test]
async fn cleanup_uses_oldest_pin_across_multiple_live_lazy_branches() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    db.branch_create("a-old").await.unwrap();
    let old_rows = count_rows_branch(&db, "a-old", "node:Person").await;
    add_person_fragments(&db).await;
    db.branch_create("z-new").await.unwrap();
    let new_rows = count_rows_branch(&db, "z-new", "node:Person").await;
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "insert_person",
        &mixed_params(&[("$name", "Ivan")], &[("$age", 44)]),
    )
    .await
    .unwrap();

    db.cleanup_as(
        CleanupPolicyOptions {
            keep_versions: Some(1),
            older_than: None,
        },
        None,
    )
    .await
    .unwrap();

    assert_eq!(
        count_rows_branch(&db, "a-old", "node:Person").await,
        old_rows,
        "the oldest live pin must win over later branch pins"
    );
    assert_eq!(
        count_rows_branch(&db, "z-new", "node:Person").await,
        new_rows,
        "newer lazy pins must remain readable too"
    );
}

#[tokio::test]
async fn cleanup_fails_closed_when_live_lazy_branch_pin_is_unopenable() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    db.branch_create("feature").await.unwrap();
    let feature_pin = helpers::pinned_version(&db, "feature", "node:Person").await;
    let published = snapshot_main(&db)
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .published_dataset_version;
    add_person_fragments(&db).await;
    assert_ne!(
        helpers::pinned_version(&db, "main", "node:Person").await,
        feature_pin,
        "precondition: main advanced"
    );

    // Put different data at exactly the lazy branch's logical counter.
    // A matching linear version must never authorize deletion.
    let foreign =
        helpers::forge_linear_head_from_pin(&db, "main", "node:Person", published - 1).await;
    assert_eq!(foreign, published);
    let person_uri = node_table_uri(&db, "Person").await;
    std::fs::remove_file(
        std::path::Path::new(&person_uri)
            .join("_versions")
            .join(format!("d{feature_pin}.manifest")),
    )
    .unwrap();
    let person_before = detached_versions(&person_uri).await;

    let stats = db
        .cleanup_as(
            CleanupPolicyOptions {
                keep_versions: Some(1),
                older_than: None,
            },
            None,
        )
        .await
        .unwrap();
    let row = |type_key: &str| {
        stats
            .iter()
            .find(|row| row.type_key == type_key)
            .cloned()
            .unwrap()
    };
    let person = row("node:Person");
    let message = person.error.clone().unwrap_or_default();
    assert!(
        message.contains("did not finish") && message.contains(&feature_pin.to_string()),
        "the Person row must name the live branch's unopenable pin; got: {person:?}"
    );
    assert_eq!(person.manifests_removed, 0, "{person:?}");
    assert_eq!(
        detached_versions(&person_uri).await,
        person_before,
        "nothing is deleted for a table whose retained pin is missing"
    );
    let company = row("node:Company");
    assert!(
        company
            .error
            .as_deref()
            .is_some_and(|error| error.contains("another table")
                && error.contains("node:Person")
                && error.contains(&feature_pin.to_string())),
        "a failed capture cannot authorize a graph-wide release: {company:?}"
    );
    assert_eq!(company.manifests_removed, 0);
    assert_eq!(company.bytes_removed, 0);
}

/// Bound the tag inventory before opening a body or authorizing any deletion.
#[tokio::test]
async fn cleanup_refuses_an_oversized_native_tag_inventory_before_authorizing_issue_1589() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    add_person_fragments(&db).await;
    let person = node_table_uri(&db, "Person").await;
    let before = detached_versions(&person).await;
    let manifest = dir.path().join("__manifest");
    let uri = manifest.to_str().unwrap();
    let version = Dataset::open(uri).await.unwrap().version().version;
    let directory = manifest.join("_refs/tags");
    std::fs::create_dir_all(&directory).unwrap();
    let limit = omnigraph_catalog::cleanup_release::MAX_CLEANUP_RELEASE_BYTES;
    // This body cannot be decoded. The size refusal proves it was never parsed.
    std::fs::write(directory.join("large.json"), vec![0; limit]).unwrap();
    let error = db.cleanup_as(keep_one(), None).await.unwrap_err();
    assert!(
        matches!(error, OmniError::ResourceLimitExceeded { ref resource, limit: cap, actual }
        if resource == "cleanup_tag_inventory_bytes" && cap == limit as u64 && actual > cap),
        "{error}"
    );
    assert_eq!(Dataset::open(uri).await.unwrap().version().version, version);
    assert_eq!(detached_versions(&person).await, before);
}

/// A named branch inherits only the release descriptor. The number of retired
/// lifetimes does not change ordinary manifest or completed-decision size.
#[tokio::test]
async fn cleanup_release_does_not_copy_retired_history_into_branch_versions_issue_1589() {
    const HEAD: &str = "omnigraph.cleanup_release";
    const BODY: &str = "omnigraph.cleanup_release.body";
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let uri = dir.path().join("__manifest");
    let uri = uri.to_str().unwrap();
    db.cleanup_as(keep_one(), None).await.unwrap();
    let first = Dataset::open(uri).await.unwrap();
    let first_head = first.config()[HEAD].clone();
    db.branch_create("feature").await.unwrap();
    let main = Dataset::open(uri).await.unwrap();
    let native = helpers::native_ref_for(&main, "feature").await.unwrap();
    let branch = main.checkout_branch(&native).await.unwrap();
    assert_eq!(branch.config()[HEAD], first_head);
    assert!(
        branch
            .read_transaction()
            .await
            .unwrap()
            .unwrap()
            .transaction_properties
            .as_ref()
            .is_none_or(|properties| !properties.contains_key(BODY))
    );

    let mut sizes = Vec::new();
    for range in [0..3, 3..5] {
        for index in range {
            let name = format!("task-{index}");
            db.branch_create(&name).await.unwrap();
            db.branch_delete(&name).await.unwrap();
        }
        let reports = db.cleanup_as(keep_one(), None).await.unwrap();
        assert!(reports.iter().all(|row| row.error.is_none()), "{reports:?}");
        let latest = Dataset::open(uri).await.unwrap();
        let head: serde_json::Value = serde_json::from_str(&latest.config()[HEAD]).unwrap();
        let version = head["completed"]["version"].as_u64().unwrap();
        let tx = latest
            .read_transaction_by_version(version)
            .await
            .unwrap()
            .unwrap();
        let raw = &tx.transaction_properties.as_ref().unwrap()[BODY];
        let body: serde_json::Value = serde_json::from_str(raw).unwrap();
        assert!(body["roots"]["floors"]["main"].get("native").is_none());
        assert!(
            body["roots"]["bases"].as_array().unwrap().is_empty(),
            "feature's inherited base is covered by the main floor"
        );
        assert!(!raw.contains("task-") && body["roots"].get("retired").is_none());
        eprintln!(
            "cleanup release: {} descriptor bytes, {} decision bytes",
            latest.config()[HEAD].len(),
            raw.len()
        );
        sizes.push(raw.len());
    }
    assert_eq!(
        sizes[0], sizes[1],
        "the decision grew as more branches retired"
    );
}

/// An unreadable completed decision cannot authorize the sweep, including
/// when another ordinary graph publication inherited its descriptor.
#[tokio::test]
async fn cleanup_refuses_a_missing_or_corrupt_release_body_before_deletion_issue_1589() {
    use lance::dataset::transaction::{Operation, Transaction};

    for (body, refusal) in [(None, "body missing"), (Some("{}"), "body digest mismatch")] {
        let dir = tempfile::tempdir().unwrap();
        let db = init_and_load(&dir).await;
        db.cleanup_as(keep_one(), None).await.unwrap();
        add_person_fragments(&db).await;
        let person = node_table_uri(&db, "Person").await;
        let before = detached_versions(&person).await;
        assert!(
            before.len() > 1,
            "the sweep has historical data it could remove"
        );
        let uri = dir.path().join("__manifest");
        let uri = uri.to_str().unwrap();
        let main = Dataset::open(uri).await.unwrap();
        let version = main.version().version + 1;
        // Preserve the graph rows. Forge an otherwise well-formed completed
        // descriptor at the next version but drop or damage its transaction body.
        let key = "omnigraph.cleanup_release";
        let descriptor = &main.config()[key];
        let encoded: serde_json::Value = serde_json::from_str(descriptor).unwrap();
        let prior = encoded["completed"]["version"].as_u64().unwrap();
        let descriptor = descriptor.replace(
            &format!(r#""version":{prior}"#),
            &format!(r#""version":{version}"#),
        );
        let mut transaction = Transaction::new(
            version - 1,
            Operation::Overwrite {
                fragments: main.fragments().to_vec(),
                schema: main.schema().clone(),
                config_upsert_values: Some([(key.to_owned(), descriptor)].into()),
                initial_bases: None,
            },
            None,
        );
        transaction.transaction_properties = body.map(|bytes| {
            Arc::new(
                [(
                    "omnigraph.cleanup_release.body".to_owned(),
                    bytes.to_owned(),
                )]
                .into(),
            )
        });
        lance::dataset::CommitBuilder::new(Arc::new(main))
            .with_max_retries(0)
            .with_skip_auto_cleanup(true)
            .execute(transaction)
            .await
            .unwrap();
        let error = db.cleanup_as(keep_one(), None).await.unwrap_err();
        assert!(error.to_string().contains(refusal), "{error}");
        assert_eq!(Dataset::open(uri).await.unwrap().version().version, version);
        assert_eq!(detached_versions(&person).await, before);
    }
}

/// The collector reports linear versions above the last linear version on
/// the table's row and keeps them; the pin and the rows stay as they were.
#[tokio::test]
async fn cleanup_reports_foreign_head_drift_and_keeps_it() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap().to_string();
    let db = init_and_load(&dir).await;
    let (pin_before, head_version, _) = forge_person_compaction_drift(&db, &root).await;
    let rows_before = count_rows(&db, "node:Person").await;
    let last_linear = main_plan(&db.cleanup_plan(keep_one()).await.unwrap(), "node:Person")
        .last_linear_version
        .expect("every registration records its last linear version");
    let foreign: Vec<u64> = (last_linear + 1..=head_version).collect();

    let stats = db.cleanup_as(keep_one(), None).await.unwrap();
    let person = stats
        .iter()
        .find(|row| row.type_key == "node:Person")
        .unwrap();
    assert!(person.error.is_none(), "{person:?}");
    assert_eq!(person.foreign_versions, foreign, "{person:?}");

    let (pin_after, head_after, _) = person_pin_and_head(&db, &root).await;
    assert_eq!(pin_after, pin_before);
    assert_eq!(head_after, head_version);
    assert_eq!(count_rows(&db, "node:Person").await, rows_before);
    let plan = db.cleanup_plan(keep_one()).await.unwrap();
    let plan = main_plan(&plan, "node:Person");
    assert_eq!(plan.foreign_versions, foreign, "a rerun still reports them");
    assert!(
        foreign
            .iter()
            .all(|version| plan.linear_present.contains(version)),
        "cleanup never deletes a foreign version: {:?}",
        plan.linear_present
    );
}

#[tokio::test]
async fn cleanup_then_optimize_preserves_rows_and_table_remains_writable() {
    // Cleanup destroys version history; the concern is that subsequent
    // optimize on a freshly-cleaned table could trip over dropped fragment
    // refs or stale manifests. Assert the sequence preserves row content,
    // leaves head readable, and doesn't break a subsequent write.
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    let people_before = count_rows(&db, "node:Person").await;
    let companies_before = count_rows(&db, "node:Company").await;
    assert!(
        people_before > 0 && companies_before > 0,
        "fixture should seed both Person and Company rows"
    );

    db.cleanup_as(
        CleanupPolicyOptions {
            keep_versions: Some(1),
            older_than: None,
        },
        None,
    )
    .await
    .unwrap();
    db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap();

    // Head is preserved through both ops.
    assert_eq!(count_rows(&db, "node:Person").await, people_before);
    assert_eq!(count_rows(&db, "node:Company").await, companies_before);

    // Table is still writable after the cleanup+optimize sequence.
    db.load_jsonl(TEST_DATA, LoadMode::Replace).await.unwrap();
    assert_eq!(count_rows(&db, "node:Person").await, people_before);
}

#[tokio::test]
async fn cleanup_preserves_unowned_native_table_branches() {
    // Neither absence from the graph catalog nor a generated-looking name
    // proves that Omnigraph owns a table branch. Exercise both and a child.
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    let people_before = count_rows(&db, "node:Person").await;
    assert!(people_before > 0, "fixture should seed Person rows");

    let lookalike = "fork.01ARZ3NDEKTSV4RRFFQ69G5FAV.m42.01ARZ3NDEKTSV4RRFFQ69G5FAW";
    let person_uri = node_table_uri(&db, "Person").await;
    let tagged_ref =
        std::path::Path::new(&person_uri).join("_refs/branches/protected%2Fdata%2Ftopic.json");
    {
        let mut ds = Dataset::open(&person_uri).await.unwrap();
        let base = ds.version().version;
        ds.create_branch("ghost", base, None).await.unwrap();
        ds.create_branch(lookalike, base, None).await.unwrap();
        let mut parent = ds
            .create_branch("long-orphan-parent", base, None)
            .await
            .unwrap();
        parent.create_branch("z", base, None).await.unwrap();
        ds.create_branch("zombie", base, None).await.unwrap();
        std::fs::remove_file(format!("{person_uri}/_refs/branches/zombie.json")).unwrap();
        assert!(!ds.list_branches().await.unwrap().contains_key("zombie"));
        let partial = std::path::Path::new(&person_uri).join("tree/partial/_transactions");
        std::fs::create_dir_all(&partial).unwrap();
        std::fs::write(
            partial.join("remaining.txn"),
            b"interrupted deletion residue",
        )
        .unwrap();
        // Lance 15's high-level branch create rejects layout-directory
        // components. Construct the actual on-disk residue the collector
        // can encounter, including one tree still protected by a tag.
        for (name, tag) in [
            ("team/data/topic", None),
            ("team/_versions/topic", None),
            ("team/_transactions/topic", None),
            ("team/_deletions/topic", None),
            ("team/_indices/topic", None),
            ("protected/data/topic", Some("nested-keep")),
        ] {
            use lance::dataset::refs::BranchIdentifier;
            let id = BranchIdentifier::new(&BranchIdentifier::main(), base);
            omnigraph_core::branch_control::install_branch_ref(&ds, name, base, &id, 1)
                .await
                .unwrap();
            omnigraph_core::lance_clone::create_branch_tree(&ds, name, base, None)
                .await
                .unwrap();
            if let Some(tag) = tag {
                ds.tags().create(tag, (name, base)).await.unwrap();
            } else {
                let encoded = name.replace('/', "%2F");
                std::fs::remove_file(format!("{person_uri}/_refs/branches/{encoded}.json"))
                    .unwrap();
            }
        }
        ds.create_branch("tagged", base, None).await.unwrap();
        ds.tags().create("keep", ("tagged", base)).await.unwrap();
        assert!(
            ds.list_branches()
                .await
                .unwrap()
                .keys()
                .any(|name| helpers::is_incarnation_of(name, "ghost")),
            "precondition: orphaned fork staged"
        );
    }

    let original_ref = std::fs::read(&tagged_ref).unwrap();
    std::fs::remove_file(&tagged_ref).unwrap();
    let error = db.cleanup_as(keep_one(), None).await.unwrap_err();
    assert!(
        error.to_string().contains("protected/data/topic"),
        "{error}"
    );
    assert!(
        std::path::Path::new(&person_uri)
            .join("tree/protected/data/topic/_versions")
            .is_dir()
    );
    assert_eq!(count_rows(&db, "node:Person").await, people_before);
    // The tag's exact version and its transitive inputs are readable again
    // after restoring the original physical identity.
    std::fs::write(&tagged_ref, original_ref).unwrap();
    db.cleanup_as(
        CleanupPolicyOptions {
            keep_versions: Some(1),
            older_than: None,
        },
        None,
    )
    .await
    .unwrap();

    let ds = Dataset::open(&person_uri).await.unwrap();
    let refs = ds.list_branches().await.unwrap();
    for name in ["ghost", lookalike, "long-orphan-parent", "z", "tagged"] {
        assert!(refs.contains_key(name), "lost native table ref {name}");
        ds.checkout_branch(name).await.unwrap();
    }
    for name in ["zombie", "partial", "team"] {
        assert!(
            std::path::Path::new(&person_uri)
                .join("tree")
                .join(name)
                .exists(),
            "a missing ref does not confer ownership of {name}"
        );
    }
    ds.tags().delete("keep").await.unwrap();
    assert!(
        std::path::Path::new(&person_uri)
            .join("tree/protected/data/topic")
            .exists(),
        "a tag must protect its native tree under the layout directory"
    );
    ds.tags().delete("nested-keep").await.unwrap();
    assert_eq!(
        count_rows(&db, "node:Person").await,
        people_before,
        "cleanup must preserve main"
    );

    // Removing tags releases the tag pins, not ownership of their branches.
    db.cleanup_as(keep_one(), None).await.unwrap();
    let ds = Dataset::open(&person_uri).await.unwrap();
    for name in ["ghost", lookalike, "tagged", "protected/data/topic"] {
        ds.checkout_branch(name).await.unwrap();
    }
}

/// The graph's own write uses the inherited table location. A native table
/// ref with the exact same name as the live graph ref still has its own owner.
#[tokio::test]
async fn cleanup_preserves_the_branch_write_and_a_same_named_native_ref() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;

    db.branch_create("feature").await.unwrap();
    let feature_native = helpers::graph_native_ref(db.uri(), "feature").await;

    db.load_as(
        "feature",
        None,
        r#"{"type":"Company","data":{"name":"Acme"}}"#,
        LoadMode::Replace,
        None,
    )
    .await
    .unwrap();

    // The feature branch has never written Person.
    let person_uri = node_table_uri(&db, "Person").await;
    {
        let mut ds = Dataset::open(&person_uri).await.unwrap();
        let base = ds.version().version;
        ds.create_branch(&feature_native, base, None).await.unwrap();
        assert!(
            ds.list_branches()
                .await
                .unwrap()
                .contains_key(&feature_native),
            "precondition: forged orphan Person fork present on the live branch"
        );
    }

    let company_uri = node_table_uri(&db, "Company").await;
    let company_entry = helpers::snapshot_branch(&db, "feature")
        .await
        .unwrap()
        .dataset("node:Company")
        .unwrap()
        .clone();
    assert_eq!(company_entry.native_dataset_branch, None);
    assert_eq!(
        company_entry.dataset_path,
        snapshot_main(&db)
            .await
            .unwrap()
            .dataset("node:Company")
            .unwrap()
            .dataset_path,
        "the branch write stages on the inherited location"
    );
    let feature_companies = count_rows_branch(&db, "feature", "node:Company").await;
    let main_people = count_rows(&db, "node:Person").await;
    let main_companies = count_rows(&db, "node:Company").await;

    db.cleanup_as(
        CleanupPolicyOptions {
            keep_versions: Some(1),
            older_than: None,
        },
        None,
    )
    .await
    .unwrap();

    {
        let ds = Dataset::open(&person_uri).await.unwrap();
        assert!(
            ds.list_branches()
                .await
                .unwrap()
                .contains_key(&feature_native),
            "a graph ref cannot authorize deletion of a table ref"
        );
    }
    assert!(
        Dataset::open(&company_uri)
            .await
            .unwrap()
            .list_branches()
            .await
            .unwrap()
            .is_empty(),
        "the branch write created no native ref on Company"
    );
    assert_eq!(count_rows(&db, "node:Person").await, main_people);
    assert_eq!(count_rows(&db, "node:Company").await, main_companies);
    let reopened = Omnigraph::open(db.uri()).await.unwrap();
    let after = helpers::snapshot_branch(&reopened, "feature")
        .await
        .unwrap();
    assert_same_dataset_entry(&company_entry, after.dataset("node:Company").unwrap());
    assert_eq!(
        count_rows_branch(&reopened, "feature", "node:Company").await,
        feature_companies
    );
}

/// Retention crosses a published pointer switch while its graph branch remains live:
/// a snapshot's pin survives inside the age window and is swept outside it.
#[tokio::test]
async fn cleanup_age_window_preserves_a_recent_snapshot_across_a_pointer_switch() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let base_count = count_rows(&db, "node:Company").await;
    db.branch_create("feature").await.unwrap();
    db.load_as(
        "feature",
        None,
        r#"{"type":"Company","data":{"name":"RecentCo"}}"#,
        LoadMode::Replace,
        None,
    )
    .await
    .unwrap();
    let saved = db.snapshot_of(ReadTarget::branch("feature")).await.unwrap();
    let saved_commit = omnigraph::db::SnapshotId::new(saved.graph_head(Some("feature")).unwrap());
    assert_eq!(
        saved.dataset("node:Company").unwrap().native_dataset_branch,
        None
    );
    // Exercise the policy alone, without a running reader.
    drop(saved);
    let saved_pin = helpers::pinned_version(&db, "feature", "node:Company").await;
    let company_uri = node_table_uri(&db, "Company").await;
    assert_eq!(
        db.branch_merge("feature", "main").await.unwrap().outcome,
        MergeOutcome::FastForward
    );
    db.load_as(
        "main",
        None,
        r#"{"type":"Company","data":{"name":"LaterCo"}}"#,
        LoadMode::Replace,
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        db.branch_merge("main", "feature").await.unwrap().outcome,
        MergeOutcome::FastForward
    );
    assert_eq!(
        db.snapshot_of(ReadTarget::branch("feature"))
            .await
            .unwrap()
            .dataset("node:Company")
            .unwrap()
            .native_dataset_branch,
        None,
    );
    let query = "query companies() { match { $c: Company } return { $c.name } }";
    let before = db
        .query(
            ReadTarget::snapshot(saved_commit.clone()),
            query,
            "companies",
            &Default::default(),
        )
        .await
        .unwrap();
    assert_eq!(before.num_rows(), base_count + 1);
    db.cleanup_as(
        CleanupPolicyOptions {
            keep_versions: Some(1),
            older_than: Some(Duration::from_secs(30 * 24 * 60 * 60)),
        },
        None,
    )
    .await
    .unwrap();
    assert!(
        detached_versions(&company_uri).await.contains(&saved_pin),
        "an exact endpoint inside the explicit age window must survive the pointer switch",
    );
    let reopened = helpers::session(Omnigraph::open(db.uri()).await.unwrap());
    let after = reopened
        .query(
            ReadTarget::snapshot(saved_commit),
            query,
            "companies",
            &Default::default(),
        )
        .await
        .unwrap();
    assert_eq!(after.num_rows(), base_count + 1);
    db.cleanup_as(
        CleanupPolicyOptions {
            keep_versions: Some(1),
            older_than: Some(Duration::ZERO),
        },
        None,
    )
    .await
    .unwrap();
    assert!(
        !detached_versions(&company_uri).await.contains(&saved_pin),
        "a pin no retained `__manifest` version names is swept outside the age window",
    );
    assert_eq!(
        count_rows_branch(&reopened, "feature", "node:Company").await,
        base_count + 2
    );
}

/// A ref-absent path can contain both aged residue and a new descendant object.
/// Filesystem modification times and physical grouped deletion require the Rust owner.
#[tokio::test]
async fn cleanup_age_window_preserves_recent_ref_absent_descendant() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let person_uri = node_table_uri(&db, "Person").await;
    let grouped = std::path::Path::new(&person_uri).join("tree/team");
    let old_file = grouped.join("data/topic/_transactions/old.txn");
    let recent_file = grouped.join("data/topic/_transactions/recent.txn");
    std::fs::create_dir_all(old_file.parent().unwrap()).unwrap();
    std::fs::write(&old_file, b"old interrupted residue").unwrap();
    std::fs::File::open(&old_file)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(std::time::SystemTime::UNIX_EPOCH))
        .unwrap();
    std::fs::write(&recent_file, b"recent interrupted residue").unwrap();
    db.cleanup_as(
        CleanupPolicyOptions {
            keep_versions: None,
            older_than: Some(Duration::from_secs(30 * 24 * 60 * 60)),
        },
        None,
    )
    .await
    .unwrap();
    assert!(
        old_file.exists(),
        "a retained descendant protects its whole deletion prefix"
    );
    assert!(
        recent_file.exists(),
        "a missing ref is not permission to discard a recent object"
    );
    db.cleanup_as(
        CleanupPolicyOptions {
            keep_versions: None,
            older_than: Some(Duration::ZERO),
        },
        None,
    )
    .await
    .unwrap();
    assert!(
        old_file.exists() && recent_file.exists(),
        "age alone cannot authorize deleting unowned table files"
    );
}

/// A delete retires the row and leaves the tree to `cleanup`, which removes
/// the tree no live row names, then the retired entry, and counts both on the
/// `__manifest` row. The directory layout and the row set need the Rust owner.
#[tokio::test]
async fn cleanup_reclaims_a_retired_branch_tree_and_its_entry_after_the_last_reader_issue_958() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    db.branch_create("feature").await.unwrap();
    let manifest_uri = dir.path().join("__manifest");
    let manifest = Dataset::open(manifest_uri.to_str().unwrap()).await.unwrap();
    let native = helpers::native_ref_for(&manifest, "feature").await.unwrap();
    let tree = manifest_uri.join("tree").join(&native);
    assert!(
        tree.join("_versions").is_dir(),
        "test setup: the create wrote the tree"
    );
    let native_ref = manifest_uri
        .join("_refs/branches")
        .join(format!("{native}.json"));
    // A materialized tree without its Lance identity must survive a delete.
    // An interrupted create with no tree is recoverable by delete instead.
    let bytes = std::fs::read(&native_ref).unwrap();
    std::fs::remove_file(&native_ref).unwrap();
    let error = db.branch_delete("feature").await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("has stored versions but its native ref could not be verified"),
        "{error}"
    );
    assert!(tree.join("_versions").is_dir());
    assert_eq!(
        helpers::native_ref_for(&manifest, "feature")
            .await
            .as_deref(),
        Some(native.as_str())
    );
    std::fs::write(&native_ref, bytes).unwrap();
    insert_person(&db, "feature", "held").await;
    let read = db.snapshot_of(ReadTarget::branch("feature")).await.unwrap();
    db.branch_delete("feature").await.unwrap();
    assert!(
        helpers::native_ref_for(&manifest, "feature")
            .await
            .is_none()
    );
    assert!(
        helpers::branch_rows(&manifest)
            .await
            .retired()
            .any(|retired| retired == native),
        "the delete retires the row"
    );
    assert!(
        tree.exists() && native_ref.exists(),
        "the retired tree stays addressable until cleanup"
    );
    let held = db.cleanup_as(keep_one(), None).await.unwrap();
    assert!(held.iter().all(|row| row.error.is_none()), "{held:?}");
    assert!(
        tree.exists() && native_ref.exists(),
        "reader lost its branch"
    );
    assert_eq!(
        read.open_dataset("node:Person")
            .await
            .unwrap()
            .count_rows(None)
            .await
            .unwrap(),
        5
    );
    drop(read);

    let rows = db.cleanup_as(keep_one(), None).await.unwrap();
    assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
    let manifest_row = rows
        .iter()
        .find(|row| row.type_key == "__manifest")
        .unwrap();
    assert_eq!(
        (
            manifest_row.manifest_trees_removed,
            manifest_row.branch_entries_removed,
            manifest_row.branch_entries_deferred,
            manifest_row.ref_files_unlinked,
        ),
        (1, 1, 0, 1)
    );
    assert!(
        !tree.exists() && !native_ref.exists(),
        "cleanup reclaims the tree and its Lance identity"
    );
    assert_eq!(
        helpers::branch_rows(&manifest).await.retired().count(),
        0,
        "the retired entry leaves main once its tree is gone"
    );
    assert_eq!(count_rows_branch(&db, "main", "node:Person").await, 4);
}

/// A branch named through a Lance layout directory (`a/data/b`) keeps its tree
/// in `cleanup`: its objects belong to the row's native name, never to the
/// shorter name before the layout segment; a deleted one is still reclaimed.
#[tokio::test]
async fn cleanup_keeps_live_trees_named_through_a_layout_directory() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let manifest_uri = dir.path().join("__manifest");
    let manifest = Dataset::open(manifest_uri.to_str().unwrap()).await.unwrap();
    // A bare prefix has no v20 lifetime. Recursive deletion there could
    // select a valid descendant created by the successor after release.
    let foreign = manifest_uri.join("tree/foreign/data/external");
    std::fs::create_dir_all(foreign.parent().unwrap()).unwrap();
    std::fs::write(&foreign, b"foreign native residue").unwrap();
    let mut trees = Vec::new();
    for branch in ["a/data/b", "a/_indices/c", "a/data/gone"] {
        db.branch_create(branch).await.unwrap();
        insert_person(&db, branch, "on-branch").await;
        let native = helpers::native_ref_for(&manifest, branch).await.unwrap();
        trees.push(manifest_uri.join("tree").join(&native));
    }
    db.branch_delete("a/data/gone").await.unwrap();
    assert!(
        trees.iter().all(|tree| tree.join("_versions").is_dir()),
        "test setup: each create wrote its tree, and the delete leaves it to cleanup"
    );

    let rows = db.cleanup_as(keep_one(), None).await.unwrap();
    assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
    let manifest_row = rows
        .iter()
        .find(|row| row.type_key == "__manifest")
        .unwrap();
    assert_eq!(
        (
            manifest_row.manifest_trees_removed,
            manifest_row.branch_entries_removed,
        ),
        (1, 1),
        "the deleted branch's tree and entry, and no live tree"
    );
    assert!(!trees[2].exists(), "the deleted branch's tree is reclaimed");
    assert!(
        foreign.is_file(),
        "an unowned layout prefix cannot be swept recursively"
    );
    for (branch, tree) in ["a/data/b", "a/_indices/c"].into_iter().zip(&trees) {
        assert!(
            tree.join("_versions").is_dir(),
            "the live branch '{branch}' keeps its tree"
        );
        assert_eq!(count_rows_branch(&db, branch, "node:Person").await, 5);
    }
}

/// A handle that found a commit on a branch looks there first for the other
/// commits of its history block. Once the branch is deleted and `cleanup`
/// reclaims its tree, that branch has no `_versions` listing: the lookup must
/// drop the hint and answer from `__history`, where the deletion archived the
/// branch's commits. A warm handle across `cleanup` is not a `.gqt` step.
#[tokio::test]
async fn commit_lookup_past_a_reclaimed_branch_tree_reads_history() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = init_and_load(&dir).await;
    db.branch_create("feature").await.unwrap();
    for name in ["First", "Second"] {
        let person = mixed_params(&[("$name", name)], &[("$age", 30)]);
        helpers::mutate_branch(&db, "feature", MUTATION_QUERIES, "insert_person", &person)
            .await
            .unwrap();
    }
    let commits = db.list_commits(Some("feature")).await.unwrap();
    let (second, first) = (commits[0].clone(), commits[1].clone());

    let reader = helpers::session(Omnigraph::open(uri).await.unwrap());
    assert_eq!(
        reader.get_commit(&first.graph_commit_id).await.unwrap(),
        first,
        "test setup: the scan finds the commit on `feature` and remembers its block there"
    );
    let manifest = Dataset::open(&format!("{uri}/__manifest")).await.unwrap();
    let native = helpers::native_ref_for(&manifest, "feature").await.unwrap();
    let tree = dir.path().join("__manifest/tree").join(&native);
    db.branch_delete("feature").await.unwrap();
    db.cleanup_as(keep_one(), None).await.unwrap();
    assert!(
        !tree.exists(),
        "test setup: cleanup reclaimed the deleted branch's tree"
    );

    assert_eq!(
        reader.get_commit(&second.graph_commit_id).await.unwrap(),
        second,
        "the hinted branch's tree is gone: the lookup reads `__history`"
    );
    assert_eq!(
        reader.get_commit(&first.graph_commit_id).await.unwrap(),
        first,
        "and keeps reading it once the hint is dropped"
    );
}

/// Recent immutable data protects an aged native ancestor even without a graph owner.
/// Backdated native refs and physical ancestry are observable only in the Rust owner.
#[tokio::test]
async fn cleanup_age_window_preserves_recent_native_mutation_and_aged_parent() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let person_uri = node_table_uri(&db, "Person").await;
    let base = helpers::forge_linear_head_from_pin(&db, "main", "node:Person", 0).await;
    let mut main = Dataset::open(&person_uri).await.unwrap();
    let mut parent = main.create_branch("aged-parent", base, None).await.unwrap();
    let mut child = parent
        .create_branch("aged-child", base, None)
        .await
        .unwrap();
    for native in ["aged-parent", "aged-child"] {
        let live_ref = std::path::Path::new(&person_uri)
            .join("_refs/branches")
            .join(format!("{native}.json"));
        let mut contents: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&live_ref).unwrap()).unwrap();
        contents["create_at"] = serde_json::json!(0);
        std::fs::write(&live_ref, serde_json::to_vec(&contents).unwrap()).unwrap();
        let mut paths = vec![
            std::path::Path::new(&person_uri).join("tree").join(native),
            live_ref,
        ];
        while let Some(path) = paths.pop() {
            if path.is_dir() {
                paths.extend(
                    std::fs::read_dir(&path)
                        .unwrap()
                        .map(|entry| entry.unwrap().path()),
                );
            } else {
                std::fs::File::open(path)
                    .unwrap()
                    .set_times(
                        std::fs::FileTimes::new().set_modified(std::time::SystemTime::UNIX_EPOCH),
                    )
                    .unwrap();
            }
        }
    }
    let changed = child.delete("name = 'Alice'").await.unwrap();
    assert_eq!(changed.num_deleted_rows, 1);
    let latest = changed.new_dataset.version().version;
    db.cleanup_as(
        CleanupPolicyOptions {
            keep_versions: None,
            older_than: Some(Duration::from_secs(30 * 24 * 60 * 60)),
        },
        None,
    )
    .await
    .unwrap();
    let branches = Dataset::open(&person_uri)
        .await
        .unwrap()
        .list_branches()
        .await
        .unwrap();
    assert!(
        branches.contains_key("aged-child"),
        "later data must override initial creation age"
    );
    assert!(
        branches.contains_key("aged-parent"),
        "a recently mutated child protects its older ancestor"
    );
    let retained = Dataset::open(&person_uri)
        .await
        .unwrap()
        .checkout_version(("aged-child", Some(latest)))
        .await
        .unwrap();
    assert_eq!(
        retained.branch_location().branch.as_deref(),
        Some("aged-child")
    );
    assert_eq!(retained.version().version, latest);
    assert_eq!(
        retained.count_rows(None).await.unwrap(),
        count_rows(&db, "node:Person").await - 1
    );
    db.cleanup_as(
        CleanupPolicyOptions {
            keep_versions: None,
            older_than: Some(Duration::ZERO),
        },
        None,
    )
    .await
    .unwrap();
    let branches = Dataset::open(&person_uri)
        .await
        .unwrap()
        .list_branches()
        .await
        .unwrap();
    assert!(branches.contains_key("aged-child"));
    assert!(branches.contains_key("aged-parent"));
}

/// A child branch created from `feature` keeps reading its Company pin after
/// `feature` switches to main's pin and is retired and recreated.
#[tokio::test]
async fn cleanup_preserves_the_pin_a_lazy_child_reads_after_its_parent_retires() {
    for child_writes in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = init_and_load(&dir).await;
        let main_companies = count_rows(&db, "node:Company").await;
        db.branch_create("feature").await.unwrap();
        db.load_as(
            "feature",
            None,
            r#"{"type":"Company","data":{"name":"BorrowedCo"}}"#,
            LoadMode::Replace,
            None,
        )
        .await
        .unwrap();
        db.branch_create_from(ReadTarget::branch("feature"), "child")
            .await
            .unwrap();
        let borrowed = helpers::pinned_version(&db, "child", "node:Company").await;

        assert_eq!(
            db.branch_merge("feature", "main").await.unwrap().outcome,
            MergeOutcome::FastForward
        );
        db.load_as(
            "main",
            None,
            r#"{"type":"Company","data":{"name":"MainCo"}}"#,
            LoadMode::Replace,
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            db.branch_merge("main", "feature").await.unwrap().outcome,
            MergeOutcome::FastForward
        );
        let switched = db.snapshot_of(ReadTarget::branch("feature")).await.unwrap();
        assert_eq!(
            switched
                .dataset("node:Company")
                .unwrap()
                .native_dataset_branch,
            None,
            "no branch write forks Company"
        );
        assert_ne!(
            helpers::pinned_version(&db, "feature", "node:Company").await,
            borrowed,
            "the merge from main switches feature's Company to main's pin"
        );
        assert_eq!(
            count_rows_branch(&db, "feature", "node:Company").await,
            main_companies + 2
        );
        assert_eq!(
            count_rows_branch(&db, "child", "node:Company").await,
            main_companies + 1
        );

        if child_writes {
            db.load_as(
                "child",
                None,
                r#"{"type":"Company","data":{"name":"ChildCo"}}"#,
                LoadMode::Replace,
                None,
            )
            .await
            .unwrap();
        }
        let expected_child = db
            .snapshot_of(ReadTarget::branch("child"))
            .await
            .unwrap()
            .dataset("node:Company")
            .unwrap()
            .clone();
        db.branch_delete("feature").await.unwrap();
        db.branch_create("feature").await.unwrap();
        db.cleanup_as(
            CleanupPolicyOptions {
                keep_versions: Some(1),
                older_than: None,
            },
            None,
        )
        .await
        .unwrap();

        let company_uri = node_table_uri(&db, "Company").await;
        let child_pin = helpers::pinned_version(&db, "child", "node:Company").await;
        assert_eq!(child_pin == borrowed, !child_writes);
        assert!(
            detached_versions(&company_uri).await.contains(&child_pin),
            "the child's retained `__manifest` version keeps its pin a root"
        );
        let reopened = Omnigraph::open(db.uri()).await.unwrap();
        for handle in [&db, &reopened] {
            let after = handle
                .snapshot_of(ReadTarget::branch("child"))
                .await
                .unwrap();
            assert_same_dataset_entry(&expected_child, after.dataset("node:Company").unwrap());
            assert_eq!(
                count_rows_branch(handle, "child", "node:Company").await,
                main_companies + 1 + usize::from(child_writes)
            );
            assert_eq!(
                count_rows_branch(handle, "feature", "node:Company").await,
                main_companies + 2
            );
        }
    }
}

/// Preserve unowned native branches across graph retirement and type drop/re-add.
/// Requires native ref and path inspection beyond GQT's observable results.
#[tokio::test]
async fn cleanup_preserves_unowned_table_trees_across_drop_and_readd() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    db.branch_create("feature").await.unwrap();
    db.load_as(
        "feature",
        None,
        r#"{"type":"Company","data":{"name":"Acme"}}"#,
        LoadMode::Replace,
        None,
    )
    .await
    .unwrap();
    let published = helpers::snapshot_branch(&db, "feature").await.unwrap();
    let live_entry = published.dataset("node:Company").unwrap().clone();
    assert_eq!(live_entry.native_dataset_branch, None);
    let dead_native = "feature.01ARZ3NDEKTSV4RRFFQ69G5FAV".to_string();
    let companies_before = count_rows_branch(&db, "feature", "node:Company").await;

    let company_uri = node_table_uri(&db, "Company").await;
    {
        let mut ds = Dataset::open(&company_uri).await.unwrap();
        let base = ds.version().version;
        ds.create_branch(&dead_native, base, None).await.unwrap();
    }

    db.cleanup_as(
        CleanupPolicyOptions {
            keep_versions: Some(1),
            older_than: None,
        },
        None,
    )
    .await
    .unwrap();

    let branches = Dataset::open(&company_uri)
        .await
        .unwrap()
        .list_branches()
        .await
        .unwrap();
    assert!(
        branches.contains_key(&dead_native),
        "an incarnation-shaped suffix is not proof of ownership"
    );
    assert_eq!(
        count_rows_branch(&db, "feature", "node:Company").await,
        companies_before,
        "cleanup must not disturb the live branch's rows"
    );
    let reopened = Omnigraph::open(db.uri()).await.unwrap();
    let after = helpers::snapshot_branch(&reopened, "feature")
        .await
        .unwrap();
    assert_same_dataset_entry(&live_entry, after.dataset("node:Company").unwrap());
    assert_eq!(
        count_rows_branch(&reopened, "feature", "node:Company").await,
        companies_before
    );

    // Release both graph handles' reads before testing physical reclamation.
    drop((published, after));
    db.branch_delete("feature").await.unwrap();
    let dropped_versions = detached_versions(&company_uri).await;
    assert!(!dropped_versions.is_empty());
    let dropped_data = std::fs::read_dir(std::path::Path::new(&company_uri).join("data"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.extension()
                .is_some_and(|extension| extension == "lance")
        })
        .collect::<Vec<_>>();
    assert!(!dropped_data.is_empty());
    let retired_native = "feature.01ARZ3NDEKTSV4RRFFQ69G5FAW".to_string();
    {
        let mut ds = Dataset::open(&company_uri).await.unwrap();
        let base = ds.version().version;
        ds.create_branch(&retired_native, base, None).await.unwrap();
    }
    let old_tree = std::path::Path::new(&company_uri)
        .join("tree")
        .join(&retired_native);
    assert!(
        old_tree.exists(),
        "precondition: the retired fork is forged"
    );
    db.apply_schema(
        "node Person { name: String @key age: I32? } edge Knows: Person -> Person { since: Date? }",
    )
    .await
    .unwrap();
    assert!(
        old_tree.exists(),
        "a type drop must preserve the old physical incarnation"
    );
    db.apply_schema(TEST_SCHEMA).await.unwrap();
    let replacement_uri = node_table_uri(&db, "Company").await;
    assert_ne!(replacement_uri, company_uri);
    db.cleanup_as(
        CleanupPolicyOptions {
            keep_versions: Some(1),
            older_than: None,
        },
        None,
    )
    .await
    .unwrap();
    assert!(
        old_tree.exists(),
        "dropping a type does not transfer ownership of its native branches"
    );
    assert!(
        detached_versions(&company_uri).await.is_empty(),
        "cleanup sweeps every detached pin of the dropped lifetime: {dropped_versions:?}"
    );
    assert!(
        dropped_data.iter().all(|path| !path.exists()),
        "cleanup removes the dropped lifetime's exclusive data files"
    );
    assert!(
        Dataset::open(&company_uri).await.is_ok(),
        "the dropped lifetime's frozen linear root remains readable"
    );
    assert_eq!(count_rows(&db, "node:Company").await, 0);
    assert!(Dataset::open(&replacement_uri).await.is_ok());
}

// A table with rows but NULL vectors (the load-before-
// embed window) must remain writable and reconcilable. RFC-022-enrolled writes
// publish only their logical data effect; physical indexes are derived work.
// The vector (IVF) index cannot train on 0 vectors, so the index chokepoint must
// defer that column as pending while still building eligible sibling indexes.
// This exercises both halves of the contract: the logical load succeeds without
// inline index work, then `ensure_indices` tolerates the untrainable vector.
#[tokio::test]
async fn index_build_tolerates_null_vector_rows() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let schema = "node Doc {\n    \
        slug: String @key\n    \
        n: I64 @index\n    \
        embedding: Vector(8)? @index\n\
        }\n";
    let db = helpers::session(Omnigraph::init(uri, schema).await.unwrap());
    // Rows present, embeddings null (loaded but not yet embedded).
    db.load_jsonl(
        "{\"type\":\"Doc\",\"data\":{\"slug\":\"d1\",\"n\":1}}\n\
         {\"type\":\"Doc\",\"data\":{\"slug\":\"d2\",\"n\":2}}",
        LoadMode::Replace,
    )
    .await
    .expect("load rows with null embeddings");

    let before = snapshot_main(&db).await.unwrap();
    let before_manifest_version = before.graph_manifest_version();
    let before_table_version = before
        .dataset("node:Doc")
        .unwrap()
        .published_dataset_version;

    // Must not abort: the untrainable vector column is deferred, while id,
    // slug (FTS), and n (BTREE) are built together in one table transaction.
    let pending = db
        .ensure_indices_as(None)
        .await
        .expect("ensure_indices must not abort when a vector column has no trainable vectors yet");
    assert_eq!(pending.len(), 1, "only the null vector index is pending");
    assert_eq!(pending[0].type_key, "node:Doc");
    assert_eq!(pending[0].property, "embedding");
    assert_eq!(
        pending[0].reason,
        "property has no non-null vectors to train on yet"
    );

    let after = snapshot_main(&db).await.unwrap();
    assert_eq!(
        after.dataset("node:Doc").unwrap().published_dataset_version,
        before_table_version + 1,
        "all buildable indexes for one table must land in one CreateIndex transaction"
    );
    assert_eq!(
        after.graph_manifest_version(),
        before_manifest_version + 1,
        "one reconciliation publishes exactly one graph commit"
    );
    let ds = after.open_dataset("node:Doc").await.unwrap();
    assert!(ds.has_btree_index("__id").await.unwrap());
    assert!(ds.has_fts_index("slug").await.unwrap());
    assert!(ds.has_btree_index("n").await.unwrap());
    assert!(!ds.has_vector_index("embedding").await.unwrap());
}

// `optimize` converges declared-but-unbuilt indexes. After an @index is
// added post-data (a metadata-only apply that defers the physical build), the
// column is unindexed and reads scan. `optimize` — the operator's reconciler,
// run on a cron — must materialize it, by composing the ensure_indices
// reconciler after the compaction sweep.
#[tokio::test]
async fn optimize_materializes_index_declared_but_unbuilt() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let v1 = "node Doc {\n    slug: String @key\n    rank: I32\n}\n";
    let db = helpers::session(Omnigraph::init(uri, v1).await.unwrap());
    db.load_jsonl(
        "{\"type\":\"Doc\",\"data\":{\"slug\":\"d1\",\"rank\":1}}\n\
         {\"type\":\"Doc\",\"data\":{\"slug\":\"d2\",\"rank\":2}}",
        LoadMode::Replace,
    )
    .await
    .unwrap();

    // Add @index on `rank` after data exists: a metadata-only apply that defers
    // the physical build, so the column is declared-indexed but unbuilt.
    let v2 = "node Doc {\n    slug: String @key\n    rank: I32 @index\n}\n";
    db.apply_schema(v2).await.expect("index-only apply");

    // Precondition: `rank` is declared @index but unbuilt -> reads degrade.
    {
        let snap = snapshot_main(&db).await.unwrap();
        let ds = snap.open_dataset("node:Doc").await.unwrap();
        assert!(
            matches!(
                ds.index_coverage("rank").await.unwrap(),
                IndexCoverage::Degraded { .. }
            ),
            "rank must be unindexed after the deferred apply"
        );
    }

    db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap();

    // Postcondition: optimize's reconciler materialized the declared index.
    let snap = snapshot_main(&db).await.unwrap();
    let ds = snap.open_dataset("node:Doc").await.unwrap();
    assert!(ds.has_btree_index("__id").await.unwrap());
    assert!(ds.has_fts_index("slug").await.unwrap());
    assert!(ds.has_btree_index("rank").await.unwrap());
    assert_eq!(
        ds.index_coverage("rank").await.unwrap(),
        IndexCoverage::Indexed,
        "optimize must build the declared-but-unbuilt rank index"
    );
}

// The rename path also defers index building. A RenameType
// migration writes the renamed table as a new dataset with the existing rows
// but no indexes (its inline build was removed). optimize must then materialize
// the declared index on the renamed table.
#[tokio::test]
async fn optimize_materializes_index_after_type_rename() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let v1 = "node Doc {\n    slug: String @key\n    rank: I32 @index\n}\n";
    let db = helpers::session(Omnigraph::init(uri, v1).await.unwrap());
    db.load_jsonl(
        "{\"type\":\"Doc\",\"data\":{\"slug\":\"d1\",\"rank\":1}}\n\
         {\"type\":\"Doc\",\"data\":{\"slug\":\"d2\",\"rank\":2}}",
        LoadMode::Replace,
    )
    .await
    .unwrap();

    // Rename Doc -> Item; rows are preserved on the new table key.
    let v2 = "node Item @rename_from(\"Doc\") {\n    slug: String @key\n    rank: I32 @index\n}\n";
    let result = db.apply_schema(v2).await.expect("rename apply");
    assert!(result.applied);
    assert_eq!(
        count_rows(&db, "node:Item").await,
        2,
        "rename must preserve rows"
    );

    // Post-rename the renamed table's declared rank index is unbuilt (deferred).
    {
        let snap = snapshot_main(&db).await.unwrap();
        let ds = snap.open_dataset("node:Item").await.unwrap();
        assert!(
            matches!(
                ds.index_coverage("rank").await.unwrap(),
                IndexCoverage::Degraded { .. }
            ),
            "rank must be unindexed immediately after the rename"
        );
    }

    db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap();

    let snap = snapshot_main(&db).await.unwrap();
    let ds = snap.open_dataset("node:Item").await.unwrap();
    assert_eq!(
        ds.index_coverage("rank").await.unwrap(),
        IndexCoverage::Indexed,
        "optimize must build the renamed table's deferred rank index"
    );
}

/// Revocation remains decidable after the retirement archive is collected;
/// incomplete or foreign witness properties never become revocation proof.
#[tokio::test]
async fn collector_retains_malformed_witnesses_after_retirement_history_is_gone() {
    use lance::dataset::refs::BranchIdentifier;
    use lance::dataset::transaction::{Operation, Transaction};
    use omnigraph::db::StagingVerdict;
    use omnigraph_core::graph_commit_id::HISTORY_BLOCK_SLOTS;
    use std::collections::HashMap;
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    db.branch_create("retired").await.unwrap();
    let manifest = Dataset::open(&format!("{}/__manifest", db.uri()))
        .await
        .unwrap();
    let native = helpers::native_ref_for(&manifest, "retired").await.unwrap();
    let identity = helpers::branch_identifier_for(&manifest, "retired")
        .await
        .unwrap();
    assert_ne!(identity, BranchIdentifier::main());
    db.branch_delete("retired").await.unwrap();
    let rows = db.cleanup_as(keep_one(), None).await.unwrap();
    assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
    assert!(!dir.path().join("__manifest/tree").join(&native).exists());
    let identity = serde_json::to_string(&identity).unwrap();
    let table_uri = node_table_uri(&db, "Person").await;
    let base = helpers::open_dataset_head_exact(&table_uri, None).await;
    let slot_at_ceiling =
        format!("hb1.01ARZ3NDEKTSV4RRFFQ69G5FAV.{HISTORY_BLOCK_SLOTS}.01ARZ3NDEKTSV4RRFFQ69G5FAW");
    let mut versions = Vec::new();
    for (label, owner, head) in [
        ("missing-head", identity.as_str(), None),
        ("malformed-owner", "foreign", Some("")),
        (
            "malformed-head",
            identity.as_str(),
            Some("not-a-graph-head"),
        ),
        ("valid-retired", identity.as_str(), Some("")),
        (
            "valid-retired-block",
            identity.as_str(),
            Some("hb1.01ARZ3NDEKTSV4RRFFQ69G5FAV.3.01ARZ3NDEKTSV4RRFFQ69G5FAW"),
        ),
        (
            "malformed-block-head",
            identity.as_str(),
            Some(slot_at_ceiling.as_str()),
        ),
    ] {
        let mut properties = HashMap::from([(
            "omnigraph.staged_against_branch_incarnation".to_string(),
            owner.to_string(),
        )]);
        if let Some(head) = head {
            properties.insert(
                "omnigraph.staged_against_graph_head".to_string(),
                head.to_string(),
            );
        }
        let mut transaction = Transaction::new(
            base.version().version,
            Operation::Append { fragments: vec![] },
            None,
        );
        transaction.transaction_properties = Some(Arc::new(properties));
        let staged = lance::dataset::CommitBuilder::new(Arc::new(base.clone()))
            .with_detached(true)
            .with_skip_auto_cleanup(true)
            .execute(transaction)
            .await
            .unwrap();
        assert!(lance_table::format::is_detached_version(
            staged.version().version
        ));
        versions.push((label, staged.version().version));
    }
    let report = db.cleanup_plan(keep_one()).await.unwrap();
    let plan = main_plan(&report, "node:Person");
    assert!(plan.errors.is_empty(), "{:?}", plan.errors);
    for (label, version) in &versions {
        let staging = plan
            .unpublished
            .iter()
            .find(|staging| staging.version == *version)
            .unwrap();
        if label.starts_with("valid-retired") {
            assert!(
                matches!(staging.verdict, StagingVerdict::Dead(_)),
                "{staging:?}"
            );
        } else {
            assert!(
                matches!(staging.verdict, StagingVerdict::Undecidable(_)),
                "{label}: {staging:?}"
            );
        }
    }
    let rows = db.cleanup_as(keep_one(), None).await.unwrap();
    assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
    let remaining = detached_versions(&table_uri).await;
    for (label, version) in versions {
        assert_eq!(
            remaining.contains(&version),
            !label.starts_with("valid-retired"),
            "{label}"
        );
    }
    assert_eq!(count_rows(&db, "node:Person").await, 4);
}

/// Detached-only collector, fixture 1 of its `blocked_on` 2: a pin published,
/// then pruned by `--keep 1`, is swept; the retained pin is a root.
#[tokio::test]
async fn collector_sweeps_the_pin_that_only_a_pruned_manifest_version_names() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let person_uri = node_table_uri(&db, "Person").await;
    let before = detached_versions(&person_uri).await;
    insert_person(&db, "main", "Eve").await;
    let first = staged_since(&person_uri, &before).await;
    let after_first = detached_versions(&person_uri).await;
    insert_person(&db, "main", "Frank").await;
    let second = staged_since(&person_uri, &after_first).await;

    let report = db.cleanup_plan(keep_one()).await.unwrap();
    let main = retained_on(&report, None);
    assert_eq!(main.retained.len(), 1, "keep 1 retains only HEAD: {main:?}");
    assert!(
        !main.would_prune.is_empty(),
        "the earlier publications are pruned: {main:?}"
    );
    let plan = main_plan(&report, "node:Person");
    assert!(plan.errors.is_empty(), "{:?}", plan.errors);
    assert_eq!(
        plan.roots,
        BTreeSet::from([second]),
        "only the pin of the retained version is a root"
    );
    assert!(plan.published_set.contains(&first));
    assert!(
        plan.sweep.contains(&first),
        "the pin only pruned versions name is swept: {:?}",
        plan.sweep
    );
    assert!(!plan.sweep.contains(&second));
    assert!(
        !plan.marked_paths.is_empty(),
        "the root's data files are marked"
    );
    assert!(plan.sweep_paths.is_disjoint(&plan.marked_paths));

    let stats = db.cleanup_as(keep_one(), None).await.unwrap();
    let row = stats
        .iter()
        .find(|row| row.type_key == "node:Person")
        .unwrap();
    assert_eq!(
        row.manifests_removed as usize,
        plan.sweep.len(),
        "the cleanup row carries the would-remove count: {row:?}"
    );
    let report = db.cleanup_plan(keep_one()).await.unwrap();
    let plan = main_plan(&report, "node:Person");
    assert!(
        plan.errors.is_empty(),
        "the next plan resolves the retained pin's root without errors: {:?}",
        plan.errors
    );
    assert!(
        plan.roots.contains(&second),
        "the retained detached pin must remain a root: {:?}",
        plan.roots
    );
    for plan in &report.tables {
        assert!(
            plan.errors.is_empty(),
            "{}: {:?}",
            plan.location,
            plan.errors
        );
        for path in &plan.marked_paths {
            if path.starts_with("base:") {
                continue;
            }
            let on_disk = std::path::Path::new(&plan.location).join(path);
            assert!(
                on_disk.exists(),
                "{}: a retained pin's path is absent after today's cleanup: {path}",
                plan.location
            );
        }
    }
    assert_eq!(
        db.cleanup_plan_missing_paths(&report).await.unwrap(),
        Vec::<(String, String)>::new(),
        "the safety predicate holds through the tables' own object store"
    );
}

/// Detached-only collector, fixture 3: a merge chain of three chunks with
/// only its tip pinned sweeps the two links behind the tip.
#[tokio::test]
async fn collector_sweeps_the_unpinned_links_behind_a_merge_chain_tip() {
    let dir = tempfile::tempdir().unwrap();
    let (db, _person_uri, chain) = merge_three_chunk_chain(&dir).await;
    let tip = *chain.last().unwrap();

    let report = db.cleanup_plan(keep_one()).await.unwrap();
    let plan = main_plan(&report, "node:Person");
    assert!(plan.errors.is_empty(), "{:?}", plan.errors);
    assert_eq!(
        plan.roots,
        BTreeSet::from([tip]),
        "the pinned tip is the root"
    );
    for link in &chain {
        assert!(
            plan.published_set.contains(link),
            "link {link} joins the published set through the tip's read-version links: {:?}",
            plan.published_set
        );
    }
    let swept: BTreeSet<u64> = plan.sweep.iter().copied().collect();
    for link in &chain[..2] {
        assert!(
            swept.contains(link),
            "unpinned link {link} is swept: {swept:?}"
        );
    }
    assert!(!swept.contains(&tip));
    assert!(plan.sweep_paths.is_disjoint(&plan.marked_paths));
}

/// Detached-only collector, fixture 4: a branch created after a pin keeps it a
/// root while `--keep 1` prunes it on main; deleting the branch sweeps it.
#[tokio::test]
async fn collector_keeps_a_pin_pruned_on_main_while_a_branch_retains_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let person_uri = node_table_uri(&db, "Person").await;
    let before = detached_versions(&person_uri).await;
    insert_person(&db, "main", "Eve").await;
    let pinned_by_branch = staged_since(&person_uri, &before).await;
    db.branch_create("feature").await.unwrap();
    let after_branch = detached_versions(&person_uri).await;
    insert_person(&db, "main", "Frank").await;
    let pinned_by_main = staged_since(&person_uri, &after_branch).await;

    let report = db.cleanup_plan(keep_one()).await.unwrap();
    let main = retained_on(&report, None);
    assert!(
        !main.would_prune.is_empty(),
        "keep 1 prunes the publication the branch was created from on main: {main:?}"
    );
    let feature = retained_on(&report, Some("feature"));
    assert!(!feature.retained.is_empty(), "{feature:?}");
    let plan = main_plan(&report, "node:Person");
    assert!(plan.errors.is_empty(), "{:?}", plan.errors);
    assert!(
        plan.roots.contains(&pinned_by_branch),
        "the branch's retained HEAD keeps the pin a root: {:?}",
        plan.roots
    );
    assert!(plan.roots.contains(&pinned_by_main));
    assert!(!plan.sweep.contains(&pinned_by_branch));

    db.branch_delete("feature").await.unwrap();
    let report = db.cleanup_plan(keep_one()).await.unwrap();
    assert!(
        report.branches.iter().all(|row| row.branch.is_none()),
        "{:?}",
        report.branches
    );
    let plan = main_plan(&report, "node:Person");
    assert!(plan.errors.is_empty(), "{:?}", plan.errors);
    assert!(!plan.roots.contains(&pinned_by_branch));
    assert!(
        plan.sweep.contains(&pinned_by_branch),
        "with the branch gone the pin is swept: {:?}",
        plan.sweep
    );
}

/// Detached-only collector, fixture 6: a repeat run after a pass that reclaimed
/// the oldest link of a chain, then after one that finished it, tip last.
#[tokio::test]
async fn collector_repeat_run_discovers_what_an_earlier_pass_left() {
    let dir = tempfile::tempdir().unwrap();
    let (db, person_uri, chain) = merge_three_chunk_chain(&dir).await;
    let before = detached_versions(&person_uri).await;
    insert_scored(&db, "after-merge").await;
    let pinned = staged_since(&person_uri, &before).await;

    let report = db.cleanup_plan(keep_one()).await.unwrap();
    let plan = main_plan(&report, "node:Person");
    assert!(plan.errors.is_empty(), "{:?}", plan.errors);
    assert_eq!(plan.roots, BTreeSet::from([pinned]));
    let swept: BTreeSet<u64> = plan.sweep.iter().copied().collect();
    for link in &chain {
        assert!(
            swept.contains(link),
            "{link} is unpinned garbage: {swept:?}"
        );
    }

    let manifest_of = |version: u64| {
        std::path::Path::new(&person_uri)
            .join("_versions")
            .join(format!("d{version}.manifest"))
    };
    std::fs::remove_file(manifest_of(chain[0])).unwrap();
    let report = db.cleanup_plan(keep_one()).await.unwrap();
    let plan = main_plan(&report, "node:Person");
    assert!(
        plan.errors.is_empty(),
        "a link an earlier pass reclaimed ends the walk from the tip and is not an error: {:?}",
        plan.errors
    );
    assert!(!plan.published_set.contains(&chain[0]));
    let swept: BTreeSet<u64> = plan.sweep.iter().copied().collect();
    assert!(!swept.contains(&chain[0]));
    for link in &chain[1..] {
        assert!(
            swept.contains(link),
            "{link} is swept again by the repeat run: {swept:?}"
        );
    }

    for link in &chain[1..] {
        std::fs::remove_file(manifest_of(*link)).unwrap();
    }
    let report = db.cleanup_plan(keep_one()).await.unwrap();
    let plan = main_plan(&report, "node:Person");
    assert!(
        plan.errors.is_empty(),
        "a reclaimed tip is not an error: {:?}",
        plan.errors
    );
    assert!(
        chain.iter().all(|link| !plan.published_set.contains(link)),
        "a chain a pass finished, tip last, leaves nothing to sweep: {:?}",
        plan.published_set
    );
    assert!(chain.iter().all(|link| !plan.sweep.contains(link)));
    assert_eq!(
        plan.roots,
        BTreeSet::from([pinned]),
        "the retained pin is untouched"
    );
}

/// The collector's progress predicate over today's run on the file backend:
/// after `cleanup --keep 1` following writes, compaction, an index build, a
/// merge and a schema apply, no published manifest outside the pins remains.
#[tokio::test]
async fn collector_finds_nothing_to_sweep_after_todays_cleanup() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    db.ensure_indices_as(None).await.unwrap();
    insert_person(&db, "main", "Eve").await;
    mutate_main(
        &db,
        MUTATION_QUERIES,
        "add_friend",
        &helpers::params(&[("$from", "Eve"), ("$to", "Alice")]),
    )
    .await
    .unwrap();
    db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap();
    db.branch_create("feature").await.unwrap();
    insert_person(&db, "feature", "Frank").await;
    db.branch_merge("feature", "main").await.unwrap();
    db.branch_delete("feature").await.unwrap();
    db.apply_schema(
        "node Person { name: String @key age: I32? nick: String? }\nnode Company { name: String @key }\nedge Knows: Person -> Person { since: Date? }\nedge WorksAt: Person -> Company\n",
    )
    .await
    .unwrap();
    let stats = db.cleanup_as(keep_one(), None).await.unwrap();
    for row in &stats {
        assert!(row.error.is_none(), "every table's version GC ran: {row:?}");
    }
    let report = db.cleanup_plan(keep_one()).await.unwrap();
    for plan in &report.tables {
        assert!(
            plan.errors.is_empty(),
            "{}: {:?}",
            plan.location,
            plan.errors
        );
        assert!(
            plan.would_remove().is_empty(),
            "{}: today's cleanup (the ADR 0067 reaper, or the collector under the detached-only switch) left nothing to remove: {:?}",
            plan.location,
            plan.would_remove()
        );
        assert!(
            !plan.roots.is_empty() || !plan.linear_roots.is_empty(),
            "{}: the retained pin is a root",
            plan.location
        );
    }
    assert_eq!(
        db.cleanup_plan_missing_paths(&report).await.unwrap(),
        Vec::<(String, String)>::new()
    );
}

/// ADR 0067: a registration pins the transaction it staged, and everything
/// that opens the pin proves it against the transaction the manifest records.
/// Lance can name that transaction's file by an attempt id other than its
/// UUID, so the file name is not evidence: the pin still verifies, the
/// collector still walks and plans, and the next write still stages on it.
#[tokio::test]
async fn pin_verifies_when_its_transaction_file_is_named_by_another_id() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    insert_person(&db, "main", "Eve").await;
    let table = helpers::open_pinned_dataset_for_test(&db, "main", "node:Person").await;
    let rows = count_rows(&db, "node:Person").await;
    drop(db);
    edit(&table, Edit::FileName).await;

    let reopened = helpers::session(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap());
    assert_eq!(count_rows(&reopened, "node:Person").await, rows);
    let report = reopened.cleanup_plan(keep_one()).await.unwrap();
    for plan in &report.tables {
        assert!(
            plan.errors.is_empty(),
            "{}: {:?}",
            plan.location,
            plan.errors
        );
    }
    insert_person(&reopened, "main", "Fay").await;
    assert_eq!(count_rows(&reopened, "node:Person").await, rows + 1);
}

/// A pin that does not match the transaction its manifest records is
/// refused, wherever it is opened, even when the transaction file's name still
/// carries the pin's UUID.
#[tokio::test]
async fn pin_is_refused_when_the_recorded_transaction_is_another() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    insert_person(&db, "main", "Eve").await;
    let table = helpers::open_pinned_dataset_for_test(&db, "main", "node:Person").await;
    drop(db);
    edit(&table, Edit::InlineUuid).await;

    let reopened = helpers::session(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap());
    let snapshot = snapshot_main(&reopened).await.unwrap();
    let error = snapshot.open_dataset("node:Person").await.unwrap_err();
    assert!(error.to_string().contains("transaction"), "{error}");
    let report = reopened.cleanup_plan(keep_one()).await;
    assert!(
        report.is_err()
            || report
                .unwrap()
                .tables
                .iter()
                .any(|plan| !plan.errors.is_empty()),
        "the collector must not plan over a pin its manifest does not record"
    );
}

/// The `cleanup` consumer fixture on a detached-only graph (ADR "Detached-only tables"):
/// `--keep N` counts content publications. Both removal fields carry the
/// manifests removed, nothing is deferred or GC'd by Lance, a rerun finds nothing.
#[tokio::test]
async fn cleanup_on_a_detached_only_graph_counts_content_publications_for_keep() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let person_uri = node_table_uri(&db, "Person").await;
    let before = detached_versions(&person_uri).await;
    insert_person(&db, "main", "Eve").await;
    let first = staged_since(&person_uri, &before).await;
    let after_first = detached_versions(&person_uri).await;
    insert_person(&db, "main", "Frank").await;
    let second = staged_since(&person_uri, &after_first).await;
    let after_second = detached_versions(&person_uri).await;
    insert_person(&db, "main", "Grace").await;
    let third = staged_since(&person_uri, &after_second).await;

    let stats = db
        .cleanup_as(
            CleanupPolicyOptions {
                keep_versions: Some(2),
                older_than: None,
            },
            None,
        )
        .await
        .unwrap();
    let person = |stats: &[omnigraph::db::DatasetCleanupStats]| {
        stats
            .iter()
            .find(|row| row.type_key == "node:Person")
            .cloned()
            .unwrap()
    };
    let row = person(&stats);
    assert!(row.error.is_none(), "{row:?}");
    assert!(
        row.manifests_removed >= 1,
        "keep 2 prunes the publication that named the first pin: {row:?}"
    );
    assert_eq!(
        row.old_versions_removed, row.manifests_removed,
        "both fields carry the manifests removed for one release: {row:?}"
    );
    assert!(row.bytes_removed > 0, "{row:?}");
    let remaining = detached_versions(&person_uri).await;
    assert!(!remaining.contains(&first), "{remaining:?}");
    assert!(remaining.contains(&second) && remaining.contains(&third));

    let main_uri = dir.path().join("__manifest");
    let main_uri = main_uri.to_str().unwrap();
    let released_at = Dataset::open(main_uri).await.unwrap().version().version;
    for keep in [2, 10] {
        let policy = CleanupPolicyOptions {
            keep_versions: Some(keep),
            older_than: None,
        };
        let rows = db.cleanup_as(policy, None).await.unwrap();
        assert!(
            rows.iter()
                .all(|row| row.error.is_none() && row.manifests_removed == 0),
            "{rows:?}"
        );
        assert_eq!(detached_versions(&person_uri).await, remaining);
        assert_eq!(
            Dataset::open(main_uri).await.unwrap().version().version,
            released_at,
            "release control versions do not consume keep slots and widening cannot restore a released pin"
        );
    }

    let row = person(&db.cleanup_as(keep_one(), None).await.unwrap());
    assert_eq!(
        row.manifests_removed, 1,
        "keep 1 prunes the publication that named the second pin: {row:?}"
    );
    let remaining = detached_versions(&person_uri).await;
    assert!(!remaining.contains(&second), "{remaining:?}");
    assert!(remaining.contains(&third));

    let row = person(&db.cleanup_as(keep_one(), None).await.unwrap());
    assert_eq!(row.manifests_removed, 0, "a rerun finds nothing: {row:?}");
    let report = db.cleanup_plan(keep_one()).await.unwrap();
    for plan in &report.tables {
        assert!(
            plan.errors.is_empty(),
            "{}: {:?}",
            plan.location,
            plan.errors
        );
        assert!(plan.would_remove().is_empty(), "{}", plan.location);
        assert!(
            plan.foreign_versions.is_empty(),
            "{}: {:?}",
            plan.location,
            plan.foreign_versions
        );
    }
    let plan = main_plan(&report, "node:Person");
    assert_eq!(
        plan.linear_present,
        BTreeSet::from([1]),
        "the table's linear history is its creation: Lance version GC never ran"
    );
    assert_eq!(plan.roots, BTreeSet::from([third]));
    assert_eq!(
        db.cleanup_plan_missing_paths(&report).await.unwrap(),
        Vec::<(String, String)>::new()
    );
}

/// The detached-only collector's two cost ceilings, on
/// its own cost counters over two live branches and a forked table.
#[tokio::test]
async fn collector_cost_is_bounded_by_retained_versions_and_garbage_examined() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    insert_person(&db, "main", "Eve").await;
    db.branch_create("feature").await.unwrap();
    insert_person(&db, "feature", "Frank").await;
    insert_person(&db, "main", "Grace").await;

    let report = db
        .cleanup_plan(CleanupPolicyOptions {
            keep_versions: Some(2),
            older_than: None,
        })
        .await
        .unwrap();
    assert_eq!(report.branches.len(), 2, "{:?}", report.branches);
    assert!(
        !report
            .tables
            .iter()
            .any(|plan| plan.location != plan.full_path),
        "the branch write stages on the inherited location and never forks a table: {:?}",
        report
            .tables
            .iter()
            .map(|plan| &plan.location)
            .collect::<Vec<_>>()
    );
    for plan in &report.tables {
        assert!(
            plan.errors.is_empty(),
            "{}: {:?}",
            plan.location,
            plan.errors
        );
        assert!(plan.roots.is_subset(&plan.published_set));
        assert!(
            plan.sweep
                .iter()
                .all(|version| !plan.roots.contains(version))
        );
    }

    let retained: u64 = report
        .branches
        .iter()
        .map(|row| row.retained.len() as u64)
        .sum();
    let live = report.branches.len() as u64;
    assert!(
        report.cost.manifest_snapshots <= retained + live,
        "root marking reads one `__manifest` snapshot per retained version plus at most one HEAD per live branch; {} exceed retained {retained} + live {live}",
        report.cost.manifest_snapshots
    );
    assert_eq!(
        report.cost.manifest_time_reads, 0,
        "--keep alone decides retention from the version listing, reading no commit time"
    );
    assert_eq!(
        report.cost.manifest_rechecks, live,
        "coherent capture revalidates each live branch exactly once"
    );
    let pins: u64 = report
        .tables
        .iter()
        .map(|plan| (plan.roots.len() + plan.linear_roots.len()) as u64)
        .sum();
    assert!(
        pins <= retained * report.tables.len() as u64,
        "at most one pin per retained version per table; {pins} roots exceed retained {retained} times {} locations",
        report.tables.len()
    );

    let physical_tables = report
        .tables
        .iter()
        .map(|plan| plan.full_path.as_str())
        .collect::<std::collections::HashSet<_>>()
        .len() as u64;
    assert_eq!(
        report.cost.listings,
        2 * report.tables.len() as u64 + 3 * physical_tables,
        "list manifests and objects per location, then native trees and both tag inventories per physical table"
    );
    let examined: u64 = report
        .tables
        .iter()
        .map(|plan| {
            (plan.published_set.len()
                + plan.roots.len()
                + plan.linear_roots.len()
                + plan.linear_present.len()
                + plan.unpublished.len()
                + plan.sweep.len()) as u64
        })
        .sum();
    assert!(
        report.cost.table_opens <= examined,
        "every open is a chain link, a root, a frozen linear version, an unpublished manifest or a sweep candidate; {} opens exceed the {examined} examined: {:?}",
        report.cost.table_opens,
        report.cost
    );
    let listed: u64 = report
        .tables
        .iter()
        .map(|plan| (plan.present_manifests.len() + plan.linear_present.len()) as u64)
        .sum();
    assert!(
        report.cost.table_opens <= listed,
        "each listed manifest opens at most once, a chain link at the open that finds its predecessor; {} opens exceed the {listed} listed manifests: {:?}. \
         The bound holds only while no table forks: `table_opens` also counts the opens of native-tree versions that retained forks borrow from, which no plan lists",
        report.cost.table_opens,
        report.cost
    );
    assert!(
        report.cost.index_reads <= report.cost.table_opens + pins,
        "every index read is one of those opens, plus one per root for the bases it borrows: {:?}",
        report.cost
    );
    assert!(
        report.cost.transaction_reads <= report.cost.table_opens,
        "every transaction read is one of those opens: {:?}",
        report.cost
    );
}

/// Attached `__manifest` versions by live branch: `None` for main's
/// `__manifest/_versions/`, the branch's logical name for
/// `__manifest/tree/<branch>.<incarnation>/_versions/`.
type ManifestVersions = BTreeMap<Option<String>, BTreeSet<u64>>;

fn attached_manifest_version(path: &str) -> Option<(Option<String>, u64)> {
    let start = path.find("__manifest")?;
    let (dir, file) = path[start..].rsplit_once("/_versions/")?;
    let version = ManifestNamingScheme::detect_scheme(file)
        .filter(|_| !file.starts_with('d'))?
        .parse_version(file)?;
    let branch = match dir.strip_prefix("__manifest/tree/") {
        Some(tree) => Some(tree.rsplit_once('.')?.0.to_string()),
        None if dir == "__manifest" => None,
        None => return None,
    };
    Some((branch, version))
}

fn attached_manifests_on_disk(root: &std::path::Path) -> ManifestVersions {
    let mut versions = ManifestVersions::new();
    let mut pending = vec![root.join("__manifest")];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else if let Some((branch, version)) =
                attached_manifest_version(path.to_str().unwrap())
            {
                versions.entry(branch).or_default().insert(version);
            }
        }
    }
    versions
}

/// Plan `options` and return the attached `__manifest` versions whose
/// manifest the plan read, from the request log of every `__manifest` store it opened (a
/// store's own tracker also sees Lance's direct local reads).
async fn plan_reading_manifests(
    db: &Omnigraph,
    options: CleanupPolicyOptions,
) -> (omnigraph::db::CollectorReport, ManifestVersions) {
    let probes = QueryIoProbes {
        manifest_wrapper: Some(Arc::new(IOTracker::default()) as Arc<dyn WrappingObjectStore>),
        ..Default::default()
    };
    let stores = probes.manifest_stores.clone();
    let report = with_query_io_probes(probes, db.cleanup_plan(options))
        .await
        .unwrap();
    let mut read = ManifestVersions::new();
    for store in stores.stores() {
        for request in store.io_stats_incremental().requests {
            if let Some((branch, version)) = attached_manifest_version(request.path.as_ref()) {
                read.entry(branch).or_default().insert(version);
            }
        }
    }
    (report, read)
}

/// Issue 644: every policy takes each live branch's `__manifest` version
/// numbers from the `_versions/` listing. `--keep` alone reads the manifests
/// of the versions it retains and of the merge base, however long the history
/// grows; `--older-than` reads the commit time of exactly the versions
/// `--keep` leaves undecided. With a
/// zero age window the cutoff retains nothing `--keep` does not, so both
/// policies plan the same retention and the same sweep, at both depths.
#[tokio::test]
async fn cleanup_plans_from_the_manifest_listing_issue_644() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    for name in ["Eve", "Frank", "Grace", "Heidi"] {
        insert_person(&db, "main", name).await;
    }
    db.branch_create("feature").await.unwrap();
    let main = dir.path().join("__manifest");
    let registration_version = Dataset::open(main.to_str().unwrap())
        .await
        .unwrap()
        .version()
        .version;
    for name in ["Ivan", "Judy", "Mallory"] {
        insert_person(&db, "feature", name).await;
    }
    insert_person(&db, "main", "Niaj").await;
    let keep = CleanupPolicyOptions {
        keep_versions: Some(2),
        older_than: None,
    };
    let aged = CleanupPolicyOptions {
        keep_versions: Some(2),
        older_than: Some(Duration::ZERO),
    };

    let mut time_reads = Vec::new();
    for later in [
        &[][..],
        &["Olivia", "Peggy", "Rupert", "Sybil", "Trent", "Victor"][..],
    ] {
        for name in later {
            insert_person(&db, "main", name).await;
        }
        let on_disk = attached_manifests_on_disk(dir.path());
        assert_eq!(
            on_disk.keys().cloned().collect::<Vec<_>>(),
            vec![None, Some("feature".to_string())],
            "main and the feature tree: {on_disk:?}"
        );
        let (keep_plan, keep_read) = plan_reading_manifests(&db, keep.clone()).await;
        let (aged_plan, aged_read) = plan_reading_manifests(&db, aged.clone()).await;
        assert_eq!(
            keep_plan.cost.manifest_time_reads, 0,
            "--keep alone reads no commit time"
        );

        // The feature tree's oldest version is main's commit at the fork, the
        // merge base of the two heads, which cleanup retains on its own rule.
        let fork = *on_disk[&Some("feature".to_string())].first().unwrap();
        let mut pruned_total = 0;
        for (branch, versions) in &on_disk {
            let row = retained_on(&keep_plan, branch.as_deref());
            let retained = row.retained.iter().copied().collect::<BTreeSet<_>>();
            let pruned = row.would_prune.iter().copied().collect::<BTreeSet<_>>();
            assert_eq!(
                &retained.union(&pruned).copied().collect::<BTreeSet<_>>(),
                versions,
                "{branch:?}: the listing names every attached manifest"
            );
            assert!(!pruned.is_empty(), "{branch:?}: {row:?}");
            // The registration is a control write on main. It carries no
            // publication timestamp the age cutoff could select.
            let mut undecided = pruned.clone();
            if branch.is_none() {
                undecided.remove(&registration_version);
            }
            pruned_total += undecided.len() as u64;
            let mut kept = retained.clone();
            if branch.is_none() {
                kept.insert(fork);
            }
            assert_eq!(
                keep_read.get(branch).cloned().unwrap_or_default(),
                kept,
                "{branch:?}: --keep reads the manifests of the versions it retains \
                 and of the merge base {fork}, and no other"
            );
            let read = aged_read.get(branch).cloned().unwrap_or_default();
            assert!(
                undecided.is_subset(&read),
                "{branch:?}: the cutoff reads each undecided version for its time: \
                 read {read:?}, pruned {pruned:?}"
            );
        }
        assert_eq!(
            aged_plan.cost.manifest_time_reads, pruned_total,
            "the cutoff reads the time of the versions below the --keep floor, \
             other than HEAD and a branch's base, and no other"
        );
        time_reads.push(aged_plan.cost.manifest_time_reads);

        for branch in [None, Some("feature")] {
            let (keep_row, aged_row) = (
                retained_on(&keep_plan, branch),
                retained_on(&aged_plan, branch),
            );
            assert_eq!(keep_row.retained, aged_row.retained, "{branch:?}");
            assert_eq!(keep_row.would_prune, aged_row.would_prune, "{branch:?}");
        }
        let sweep = |report: &omnigraph::db::CollectorReport| {
            report
                .tables
                .iter()
                .map(|plan| {
                    assert!(
                        plan.errors.is_empty(),
                        "{}: {:?}",
                        plan.location,
                        plan.errors
                    );
                    (
                        plan.location.clone(),
                        (
                            plan.roots.clone(),
                            plan.linear_roots.clone(),
                            plan.sweep.clone(),
                            plan.sweep_paths.clone(),
                        ),
                    )
                })
                .collect::<BTreeMap<_, _>>()
        };
        let keep_sweep = sweep(&keep_plan);
        assert!(
            keep_sweep
                .values()
                .any(|(_, _, sweep, _)| !sweep.is_empty()),
            "the fixture has table versions to sweep: {keep_sweep:?}"
        );
        assert_eq!(keep_sweep, sweep(&aged_plan));
    }
    assert_eq!(
        time_reads[1],
        time_reads[0] + 6,
        "the cutoff's time reads grow with main's history, one per new commit"
    );

    // A manifest below the floor that is not the merge base is not read by
    // `--keep`, so a broken one leaves its plan unchanged; the cutoff reads
    // it for its time and refuses. Each plan opens a fresh handle, so no
    // session cache stands in for the store.
    let uri = dir.path().to_str().unwrap().to_string();
    let plan = |options: CleanupPolicyOptions| {
        let uri = uri.clone();
        async move {
            let fresh = Omnigraph::open(&uri).await.unwrap();
            fresh.cleanup_plan(options).await
        }
    };
    let outcome = |report: &omnigraph::db::CollectorReport| {
        let rows = [None, Some("feature")].map(|branch| {
            let row = retained_on(report, branch);
            (row.retained.clone(), row.would_prune.clone())
        });
        let sweep = report
            .tables
            .iter()
            .map(|plan| {
                (
                    plan.location.clone(),
                    (plan.roots.clone(), plan.sweep.clone()),
                )
            })
            .collect::<BTreeMap<_, _>>();
        (rows, sweep)
    };
    let main_manifest = |version: u64| {
        std::fs::read_dir(dir.path().join("__manifest/_versions"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| attached_manifest_version(path.to_str().unwrap()) == Some((None, version)))
            .unwrap()
    };
    let before = outcome(&plan(keep.clone()).await.unwrap());
    let fork = *attached_manifests_on_disk(dir.path())[&Some("feature".to_string())]
        .first()
        .unwrap();
    let (_, pruned) = &before.0[0];
    let (body_swapped, garbage) = (pruned[1], pruned[0]);
    assert!(
        garbage < body_swapped && body_swapped < fork,
        "{pruned:?}, fork {fork}"
    );

    std::fs::copy(main_manifest(body_swapped + 1), main_manifest(body_swapped)).unwrap();
    assert_eq!(outcome(&plan(keep.clone()).await.unwrap()), before);
    let error = plan(aged.clone()).await.unwrap_err();
    assert!(
        error.to_string().contains(&format!(
            "__manifest version {body_swapped} holds a manifest of version {}",
            body_swapped + 1
        )),
        "the cutoff refuses a manifest whose body names another version: {error}"
    );

    std::fs::write(main_manifest(garbage), b"not a manifest").unwrap();
    assert_eq!(outcome(&plan(keep.clone()).await.unwrap()), before);
    let error = plan(aged).await.unwrap_err();
    assert!(
        error.storage_failure().is_some(),
        "the cutoff refuses a manifest it cannot decode: {error}"
    );
    let retained = before.0[0].0[0];
    let wrong = retained + 1;
    std::fs::copy(main_manifest(wrong), main_manifest(retained)).unwrap();
    let error = plan(keep).await.unwrap_err();
    assert!(
        error.to_string().contains(&format!(
            "__manifest version {retained} holds a manifest of version {wrong}"
        )),
        "a release cannot claim to retain table pins from another manifest body: {error}"
    );
}

/// Object ages and physical reclamation need filesystem assertions beyond GQT.
#[tokio::test]
async fn collector_reclaims_aged_orphans_without_deleting_recent_blob_sidecars() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let person_uri = node_table_uri(&db, "Person").await;
    let base = std::path::Path::new(&person_uri);
    let old = [
        "data/unmanifested.lance",
        "data/unmanifested/old.blob",
        "_transactions/0-orphan.txn",
        "_deletions/0-0-orphan.bin",
        "_indices/orphan/index.idx",
        "_omnigraph/deleted_ids/orphan.json",
        "_versions/.tmp.orphan.manifest",
    ];
    let recent = [
        "data/unmanifested/recent.blob",
        "data/recent.lance",
        "_versions/.tmp.recent.manifest",
    ];
    for relative in old.iter().chain(recent.iter()) {
        let path = base.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, b"unpublished residue").unwrap();
        if old.contains(relative) {
            std::fs::File::open(&path)
                .unwrap()
                .set_times(
                    std::fs::FileTimes::new().set_modified(std::time::SystemTime::UNIX_EPOCH),
                )
                .unwrap();
        }
    }
    let report = db.cleanup_plan(keep_one()).await.unwrap();
    let plan = main_plan(&report, "node:Person");
    assert!(plan.errors.is_empty(), "{:?}", plan.errors);
    for relative in recent {
        assert!(!plan.orphan_paths.contains(relative));
    }
    for relative in plan
        .marked_paths
        .iter()
        .filter(|path| path.starts_with("data/"))
    {
        std::fs::File::open(base.join(relative))
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(std::time::SystemTime::UNIX_EPOCH))
            .unwrap();
    }
    let rows_before = count_rows(&db, "node:Person").await;
    let stats = db.cleanup_as(keep_one(), None).await.unwrap();
    assert!(stats.iter().all(|row| row.error.is_none()), "{stats:?}");
    for relative in recent {
        assert!(
            base.join(relative).exists(),
            "recent orphan was deleted: {relative}"
        );
    }
    for relative in old {
        assert!(
            !base.join(relative).exists(),
            "aged orphan remains: {relative}"
        );
    }
    assert_eq!(count_rows(&db, "node:Person").await, rows_before);
    assert!(
        db.cleanup_plan_missing_paths(&report)
            .await
            .unwrap()
            .is_empty()
    );
}

/// Blob sidecars require physical object checks beyond query-result assertions.
#[tokio::test]
async fn collector_reclaims_blob_sidecars_after_the_last_retained_pin() {
    let dir = tempfile::tempdir().unwrap();
    let db = helpers::session(
        Omnigraph::init(
            dir.path().to_str().unwrap(),
            "node Doc { slug: String @key content: Blob }",
        )
        .await
        .unwrap(),
    );
    let old_payload = vec![b'o'; 100 * 1024];
    let current_payload = vec![b'c'; 100 * 1024];
    let row = |payload: &[u8]| {
        serde_json::json!({
            "type": "Doc",
            "data": {
                "slug": "document",
                "content": format!("base64:{}", base64::engine::general_purpose::STANDARD.encode(payload)),
            },
        })
        .to_string()
    };
    db.load_jsonl(&row(&old_payload), LoadMode::Overwrite)
        .await
        .unwrap();
    let doc_uri = node_table_uri(&db, "Doc").await;
    let raw = helpers::open_dataset_head_exact(&doc_uri, None).await;
    let store = raw.object_store(None).await.unwrap();
    let old_sidecars = store
        .read_dir_all(&raw.data_dir(), None)
        .try_filter(|object| futures::future::ready(object.location.extension() == Some("blob")))
        .map_ok(|object| object.location)
        .try_collect::<BTreeSet<_>>()
        .await
        .unwrap();
    assert!(
        !old_sidecars.is_empty(),
        "the large payload must create real Blob sidecars"
    );
    db.branch_create("feature").await.unwrap();
    db.load_jsonl(&row(&current_payload), LoadMode::Overwrite)
        .await
        .unwrap();
    let stats = db.cleanup_as(keep_one(), None).await.unwrap();
    assert!(stats.iter().all(|row| row.error.is_none()), "{stats:?}");
    for path in &old_sidecars {
        assert!(
            store.exists(path).await.unwrap(),
            "the branch still retains {path}"
        );
    }
    assert_eq!(
        helpers::read_managed_blob_bytes(
            &db,
            ReadTarget::branch("feature"),
            helpers::node_blob_cell("Doc", "document", "content"),
        )
        .await,
        old_payload,
    );
    db.branch_delete("feature").await.unwrap();
    let report = db.cleanup_plan(keep_one()).await.unwrap();
    let plan = main_plan(&report, "node:Doc");
    assert!(plan.errors.is_empty(), "{:?}", plan.errors);
    let stats = db.cleanup_as(keep_one(), None).await.unwrap();
    assert!(stats.iter().all(|row| row.error.is_none()), "{stats:?}");
    for path in &old_sidecars {
        assert!(
            !store.exists(path).await.unwrap(),
            "unretained Blob sidecar remains: {path}"
        );
    }
    assert_eq!(
        helpers::read_managed_blob_bytes(
            &db,
            ReadTarget::branch("main"),
            helpers::node_blob_cell("Doc", "document", "content"),
        )
        .await,
        current_payload,
    );
}

/// One graph journey over Blob values, from cell writes on a branch through
/// merge, the change feed, export, a retained historical read and cleanup.
/// Each value state is covered: a replacement, a clear to null, null to valid
/// empty, an untouched empty and an untouched null, and one value of exactly
/// the fixed put limit at default settings, which a byte more refuses before
/// any graph effect. A row-writing merge (the target changed the same table
/// after the fork) is refused when the values it takes exceed one operation's
/// payload allowance, and admitted at exactly the allowance; an unmoved
/// target takes the branch by fast-forward.
/// Rust, not GQT: the format has no Blob put, merge, feed or cleanup step, and
/// reclamation is a physical sidecar assertion.
// contract: merge:2, read:5, E4, E5, reclaim:1, write:3
#[test]
fn blob_values_survive_branch_merge_change_feed_export_and_cleanup() {
    on_big_stack(blob_value_journey);
}

/// Run the journey on a thread with a large stack, as `merge_cost.rs` does:
/// the debug merge future of a 32 MiB row overflows the default test stack.
fn on_big_stack<F>(body: impl FnOnce() -> F + Send + 'static)
where
    F: std::future::Future<Output = ()>,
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

fn blob_value_journey() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()>>> {
    Box::pin(async move {
        use bytes::Bytes;
        use omnigraph::changes::{
            ChangeFeedContinuation, ChangeFeedPosition, ChangeFeedRequest, ChangeFeedScope,
            ChangeFeedStart, ChangeOpKind,
        };
        use omnigraph::{BLOB_WRITE_MAX_BYTES, BlobContent};

        const LIMIT: usize = BLOB_WRITE_MAX_BYTES as usize;
        assert_eq!(LIMIT, 32 * 1024 * 1024, "the acceptance size is 32 MiB");
        let b64 = |bytes: &[u8]| {
            format!(
                "base64:{}",
                base64::engine::general_purpose::STANDARD.encode(bytes)
            )
        };
        let cell = |slug: &str| helpers::node_blob_cell("Doc", slug, "content");
        let feed = |branch: &str, position: ChangeFeedPosition, max_bytes: Option<u64>| {
            ChangeFeedRequest {
                branch: Some(branch.to_string()),
                position,
                scope: ChangeFeedScope::default(),
                max_changes: None,
                max_bytes,
                max_commits: None,
            }
        };
        let cursor_of = |continuation: &ChangeFeedContinuation| match continuation {
            ChangeFeedContinuation::AtBlockBoundary { cursor, .. } => cursor.clone(),
            other => panic!("expected a block-boundary continuation, got {other:?}"),
        };
        let blob_sidecars = |root: &std::path::Path| {
            let mut found = BTreeMap::new();
            let mut stack = vec![root.to_path_buf()];
            while let Some(dir) = stack.pop() {
                for entry in std::fs::read_dir(&dir).unwrap() {
                    let entry = entry.unwrap();
                    let path = entry.path();
                    if entry.file_type().unwrap().is_dir() {
                        stack.push(path);
                    } else if path.extension().is_some_and(|ext| ext == "blob") {
                        found.insert(path, entry.metadata().unwrap().len());
                    }
                }
            }
            found
        };
        let assert_null = |error: OmniError, slug: &str| {
            assert!(
                matches!(&error, OmniError::Manifest(manifest)
                    if manifest.kind == omnigraph::error::ManifestErrorKind::NotFound
                        && manifest.message.contains("is null")),
                "{slug} must read as null, got {error:?}"
            );
        };

        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = helpers::session(
            Omnigraph::init(
                uri,
                "node Doc { slug: String @key content: Blob? note: String? }",
            )
            .await
            .unwrap(),
        );
        let seed = [
            serde_json::json!({"type": "Doc", "data": {"slug": "big", "content": b64(b"seed")}}),
            serde_json::json!({"type": "Doc", "data": {"slug": "replaced", "content": b64(b"v1")}}),
            serde_json::json!({"type": "Doc", "data": {"slug": "cleared", "content": b64(b"gone")}}),
            serde_json::json!({"type": "Doc", "data": {"slug": "emptied"}}),
            serde_json::json!({"type": "Doc", "data": {"slug": "empty-kept", "content": "base64:"}}),
            serde_json::json!({"type": "Doc", "data": {"slug": "null-kept"}}),
        ]
        .map(|row| row.to_string())
        .join("\n");
        db.load_jsonl(&seed, LoadMode::Overwrite).await.unwrap();
        db.branch_create("feature").await.unwrap();
        let fork = db
            .poll_change_feed(feed(
                "feature",
                ChangeFeedPosition::Start(ChangeFeedStart::Now),
                None,
            ))
            .await
            .unwrap();
        let feature_cursor = cursor_of(&fork.continuation);

        // Small value states first, one cell write per commit.
        db.put_blob_at_as(
            "feature",
            cell("replaced"),
            Bytes::from_static(b"v2"),
            None,
            None,
        )
        .await
        .unwrap();
        db.clear_blob_at_as("feature", cell("cleared"), None, None)
            .await
            .unwrap();
        db.put_blob_at_as("feature", cell("emptied"), Bytes::new(), None, None)
            .await
            .unwrap();

        // The exact limit is admitted at default settings; one byte more is
        // refused before the write captures anything.
        let big = Bytes::from(
            (0..LIMIT)
                .map(|index| (index % 251) as u8)
                .collect::<Vec<u8>>(),
        );
        db.put_blob_at_as("feature", cell("big"), big.clone(), None, None)
            .await
            .expect("a value of exactly the fixed put limit is admitted");
        let feature_head = helpers::version_branch(&db, "feature").await.unwrap();
        let over = db
            .put_blob_at_as(
                "feature",
                cell("big"),
                Bytes::from(vec![1_u8; LIMIT + 1]),
                None,
                None,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(&over, OmniError::ResourceLimitExceeded { resource, limit, actual }
                if resource == "Blob write payload bytes"
                    && *limit == LIMIT as u64
                    && *actual == LIMIT as u64 + 1),
            "{over:?}"
        );
        assert_eq!(
            helpers::version_branch(&db, "feature").await.unwrap(),
            feature_head,
            "the refusal precedes any graph effect"
        );
        assert!(
            helpers::read_managed_blob_bytes(&db, ReadTarget::branch("feature"), cell("big")).await
                == big,
            "the exact-limit value reads back byte for byte on its branch"
        );

        // The feature feed delivers the three small commits with exact images,
        // in order, then stops at the large commit's boundary.
        let page = db
            .poll_change_feed(feed(
                "feature",
                ChangeFeedPosition::Cursor(feature_cursor),
                None,
            ))
            .await
            .unwrap();
        let images = page
            .blocks
            .iter()
            .map(|block| {
                assert_eq!(block.changes.len(), 1, "{block:?}");
                let change = &block.changes[0];
                assert_eq!(change.op, ChangeOpKind::Update, "{change:?}");
                (
                    change.id.clone(),
                    change
                        .before
                        .as_ref()
                        .unwrap()
                        .properties
                        .get("content")
                        .cloned(),
                    change
                        .after
                        .as_ref()
                        .unwrap()
                        .properties
                        .get("content")
                        .cloned(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            images[..3.min(images.len())],
            [
                (
                    "replaced".to_string(),
                    Some(serde_json::json!(b64(b"v1"))),
                    Some(serde_json::json!(b64(b"v2"))),
                ),
                (
                    "cleared".to_string(),
                    Some(serde_json::json!(b64(b"gone"))),
                    Some(serde_json::Value::Null),
                ),
                (
                    "emptied".to_string(),
                    Some(serde_json::Value::Null),
                    Some(serde_json::json!("base64:")),
                ),
            ],
        );
        assert_eq!(
            images.len(),
            3,
            "the page ends at the large commit's boundary"
        );
        // The next poll at the default page budget delivers the large commit
        // alone: one change whose exact images exceed the budget is still
        // delivered whole, never cut off or skipped.
        let page = db
            .poll_change_feed(feed(
                "feature",
                ChangeFeedPosition::Cursor(cursor_of(&page.continuation)),
                None,
            ))
            .await
            .unwrap();
        assert_eq!(page.blocks.len(), 1, "one commit per page");
        let changes = &page.blocks[0].changes;
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].id, "big");
        assert_eq!(changes[0].op, ChangeOpKind::Update);
        assert!(
            changes[0].before.as_ref().unwrap().properties["content"]
                == serde_json::json!(b64(b"seed")),
            "the large change's before image"
        );
        assert!(
            changes[0].after.as_ref().unwrap().properties["content"]
                == serde_json::json!(b64(&big)),
            "the large change's after image carries the exact-limit value"
        );
        assert!(
            matches!(
                page.continuation,
                ChangeFeedContinuation::AtBlockBoundary {
                    caught_up: true,
                    ..
                }
            ),
            "the feature feed is caught up after the large commit"
        );

        // A row-writing merge materializes every value it takes from the source
        // under one operation's payload allowance. A target that changed the same
        // table after the fork therefore refuses the feature, whose exact-limit
        // value and two-byte replacement together exceed it, before any effect.
        db.branch_create("diverged").await.unwrap();
        let main_only = serde_json::json!({"type": "Doc", "data": {"slug": "main-only", "content": b64(b"main")}})
            .to_string();
        db.load("diverged", &main_only, LoadMode::Append)
            .await
            .unwrap();
        let diverged_head = helpers::version_branch(&db, "diverged").await.unwrap();
        let refused = db.branch_merge("feature", "diverged").await.unwrap_err();
        assert!(
            matches!(&refused, OmniError::ResourceLimitExceeded { resource, limit, actual }
                if resource == "materialized blob payload bytes"
                    && *limit == LIMIT as u64
                    && *actual == LIMIT as u64 + 2),
            "{refused:?}"
        );
        assert_eq!(
            helpers::version_branch(&db, "diverged").await.unwrap(),
            diverged_head,
            "the refused merge publishes nothing"
        );
        db.branch_delete("diverged").await.unwrap();

        // `main` has not moved since the fork, so it takes the feature whole.
        let main_before_merge = db
            .poll_change_feed(feed(
                "main",
                ChangeFeedPosition::Start(ChangeFeedStart::Now),
                None,
            ))
            .await
            .unwrap();
        let main_cursor = cursor_of(&main_before_merge.continuation);
        let merged = db.branch_merge("feature", "main").await.unwrap();
        assert_eq!(merged.outcome, MergeOutcome::FastForward);
        let mut merge_receipts = BTreeSet::from([merged.commit.unwrap().graph_commit_id]);

        // A second branch replaces the large value with another of exactly the
        // limit while `main` changes the same table, so this merge writes rows
        // and materializes exactly the allowance, which is inclusive.
        db.branch_create("feature2").await.unwrap();
        let big2 = Bytes::from(
            (0..LIMIT)
                .map(|index| (index % 241) as u8 ^ 0x5a)
                .collect::<Vec<u8>>(),
        );
        db.put_blob_at_as("feature2", cell("big"), big2.clone(), None, None)
            .await
            .unwrap();
        db.load("main", &main_only, LoadMode::Append).await.unwrap();
        let merged = db.branch_merge("feature2", "main").await.unwrap();
        assert_eq!(merged.outcome, MergeOutcome::Merged);
        merge_receipts.insert(merged.commit.unwrap().graph_commit_id);
        let merged_snapshot = db.resolve_snapshot("main").await.unwrap();

        let expect_main = |slug: &'static str, bytes: Option<&'static [u8]>| (slug, bytes);
        for (slug, expected) in [
            expect_main("replaced", Some(b"v2")),
            expect_main("emptied", Some(b"")),
            expect_main("empty-kept", Some(b"")),
            expect_main("main-only", Some(b"main")),
            expect_main("cleared", None),
            expect_main("null-kept", None),
        ] {
            match expected {
                Some(bytes) => assert_eq!(
                    helpers::read_managed_blob_bytes(&db, ReadTarget::branch("main"), cell(slug))
                        .await,
                    bytes,
                    "{slug} after merge"
                ),
                None => assert_null(
                    db.read_blob_at(ReadTarget::branch("main"), cell(slug))
                        .await
                        .unwrap_err(),
                    slug,
                ),
            }
        }
        assert!(
            helpers::read_managed_blob_bytes(&db, ReadTarget::branch("main"), cell("big")).await
                == big2,
            "the exact-limit value survives a row-writing merge byte for byte"
        );

        // `main`'s feed after the fork: the feature's four commits, taken by
        // fast-forward, then `main`'s insert, then the merge commit, which
        // carries the second large value without replaying the branch. Pages
        // follow the default budget.
        let mut delivered: BTreeMap<String, Vec<_>> = BTreeMap::new();
        let mut merge_commits = BTreeSet::new();
        let mut position = ChangeFeedPosition::Cursor(main_cursor);
        loop {
            let page = db
                .poll_change_feed(feed("main", position, None))
                .await
                .unwrap();
            for block in &page.blocks {
                if block.cause.merged_parent_commit_id.is_some() {
                    merge_commits.insert(block.cause.graph_commit_id.clone());
                }
                for change in &block.changes {
                    let content = |image: &Option<omnigraph::changes::EntityImage>| {
                        image
                            .as_ref()
                            .map(|image| image.properties.get("content").cloned())
                    };
                    delivered.entry(change.id.clone()).or_default().push((
                        change.op,
                        content(&change.before),
                        content(&change.after),
                    ));
                }
            }
            position = match page.continuation {
                ChangeFeedContinuation::MidBlock { page_token } => {
                    ChangeFeedPosition::PageToken(page_token)
                }
                ChangeFeedContinuation::AtBlockBoundary {
                    caught_up: true, ..
                } => break,
                ChangeFeedContinuation::AtBlockBoundary { cursor, .. } => {
                    ChangeFeedPosition::Cursor(cursor)
                }
            };
        }
        assert_eq!(
            merge_commits, merge_receipts,
            "the feed names each merge receipt's commit once: the fast-forward's and the row-writing merge's"
        );
        let json = |value: serde_json::Value| Some(Some(value));
        assert_eq!(
            delivered.keys().map(String::as_str).collect::<Vec<_>>(),
            ["big", "cleared", "emptied", "main-only", "replaced"],
        );
        assert!(
            delivered["big"]
                == [
                    (
                        ChangeOpKind::Update,
                        json(serde_json::json!(b64(b"seed"))),
                        json(serde_json::json!(b64(&big)))
                    ),
                    (
                        ChangeOpKind::Update,
                        json(serde_json::json!(b64(&big))),
                        json(serde_json::json!(b64(&big2)))
                    ),
                ],
            "main's feed carries both exact-limit values in order"
        );
        assert_eq!(
            delivered["replaced"],
            [(
                ChangeOpKind::Update,
                json(serde_json::json!(b64(b"v1"))),
                json(serde_json::json!(b64(b"v2")))
            )]
        );
        assert_eq!(
            delivered["cleared"],
            [(
                ChangeOpKind::Update,
                json(serde_json::json!(b64(b"gone"))),
                json(serde_json::Value::Null)
            )]
        );
        assert_eq!(
            delivered["emptied"],
            [(
                ChangeOpKind::Update,
                json(serde_json::Value::Null),
                json(serde_json::json!("base64:"))
            )]
        );
        assert_eq!(
            delivered["main-only"],
            [(
                ChangeOpKind::Insert,
                None,
                json(serde_json::json!(b64(b"main")))
            )]
        );

        // Export reproduces every state: the exact-limit value as one base64
        // line, valid empty as `base64:`, and null as an absent or null cell.
        let exported = db.export_jsonl("main", &[]).await.unwrap();
        let exported = exported
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .map(|row| {
                (
                    row["data"]["slug"].as_str().unwrap().to_string(),
                    row["data"]
                        .get("content")
                        .cloned()
                        .unwrap_or(serde_json::Value::Null),
                )
            })
            .collect::<BTreeMap<_, _>>();
        assert_eq!(exported.len(), 7, "{:?}", exported.keys());
        assert!(
            exported["big"] == serde_json::json!(b64(&big2)),
            "big export"
        );
        assert_eq!(exported["replaced"], serde_json::json!(b64(b"v2")));
        assert_eq!(exported["emptied"], serde_json::json!("base64:"));
        assert_eq!(exported["empty-kept"], serde_json::json!("base64:"));
        assert_eq!(exported["cleared"], serde_json::Value::Null);
        assert_eq!(exported["null-kept"], serde_json::Value::Null);

        // Replace the large value on `main` and drop the branch: the merged
        // commit is now the large value's last retained reference.
        db.put_blob_at_as(
            "main",
            cell("big"),
            Bytes::from_static(b"small"),
            None,
            None,
        )
        .await
        .unwrap();
        db.branch_delete("feature").await.unwrap();
        db.branch_delete("feature2").await.unwrap();
        // Release the historical reader before testing reclamation of its files.
        {
            let retained = db
                .read_blob_at(ReadTarget::snapshot(merged_snapshot.clone()), cell("big"))
                .await
                .unwrap();
            let BlobContent::Managed { length, reader, .. } = retained.content else {
                panic!("the retained version keeps a managed value")
            };
            assert_eq!(length, LIMIT as u64);
            assert!(
                helpers::read_managed_blob_bytes(
                    &db,
                    ReadTarget::snapshot(merged_snapshot.clone()),
                    cell("big")
                )
                .await
                    == big2,
                "the retained version reads the replaced value byte for byte"
            );
            // An open reader protects its physical version even when the
            // retention policy would otherwise release it.
            let stats = db.cleanup_as(keep_one(), None).await.unwrap();
            assert!(stats.iter().all(|row| row.error.is_none()), "{stats:?}");
            assert_eq!(
                reader.read_range(length - 64..length).await.unwrap(),
                big2.slice(LIMIT - 64..)
            );
        }
        let before_cleanup = blob_sidecars(dir.path());
        assert!(
            before_cleanup.values().sum::<u64>() >= LIMIT as u64,
            "the exact-limit value is stored in Blob sidecars: {before_cleanup:?}"
        );

        let stats = db.cleanup_as(keep_one(), None).await.unwrap();
        assert!(stats.iter().all(|row| row.error.is_none()), "{stats:?}");
        let after_cleanup = blob_sidecars(dir.path());
        for path in before_cleanup.keys() {
            assert!(
                !after_cleanup.contains_key(path),
                "a sidecar of the unretained value remains: {path:?}"
            );
        }
        let reclaimed = db
            .read_blob_at(ReadTarget::snapshot(merged_snapshot), cell("big"))
            .await
            .unwrap_err();
        assert!(
            matches!(reclaimed, OmniError::HistoricalVersionReclaimed { .. }),
            "{reclaimed:?}"
        );
        for (slug, bytes) in [
            ("big", &b"small"[..]),
            ("replaced", b"v2"),
            ("emptied", b""),
            ("empty-kept", b""),
            ("main-only", b"main"),
        ] {
            assert_eq!(
                helpers::read_managed_blob_bytes(&db, ReadTarget::branch("main"), cell(slug)).await,
                bytes,
                "{slug} after cleanup"
            );
        }
        for slug in ["cleared", "null-kept"] {
            assert_null(
                db.read_blob_at(ReadTarget::branch("main"), cell(slug))
                    .await
                    .unwrap_err(),
                slug,
            );
        }
    })
}

/// Issue 1252: the sweep sends a table's freed files as one delete stream,
/// which S3 answers as one `DeleteObjects` request per 1,000 objects, and
/// sends no HEAD for a file whose size its listing gave. The published
/// manifests stay single deletes, oldest first. So the delete requests beyond
/// one per manifest stay flat as the files removed grow. The S3 twin is
/// `write_cost_s3::cleanup_sweep_delete_requests_on_s3_issue_1252`.
#[tokio::test]
async fn cleanup_sweep_deletes_files_in_one_stream_per_group_issue_1252() {
    let mut curve = Vec::new();
    for commits in [4usize, 16] {
        let dir = tempfile::tempdir().unwrap();
        let db = init_and_load(&dir).await;
        curve.push(measure_cleanup_after_inserts(&db, commits).await);
    }
    assert_sweep_delete_requests_flat_in_files(&curve);
}

//! Fast-forward branch-merge cost + correctness.
//!
//! The data path routes a provenance-proven all-new adopted-source interval
//! directly through row/byte-bounded exact-id fenced writes. It never commits
//! a bare `Operation::Append`; every native Lance `Update` carries RFC-023's
//! key filter. Mixed or unverifiable history keeps the bounded general path.
//!
//! The regression gate here is *structural*, not a brittle size threshold: it
//! asserts WHICH staged-write primitive the merge invokes, via the task-local
//! write probes in `omnigraph::instrumentation`. That is deterministic and
//! machine-independent — it cannot flake on a bigger memory pool.

// Wrapping `branch_merge` in `with_merge_write_probes` (a task-local scope)
// nests the already-deep merge future one layer deeper, overflowing rustc's
// default 128 layout-query depth. Bump it for this test crate.

use crate::helpers;

use arrow_array::Array;
use lance::Dataset;
use omnigraph::db::{MergeOutcome, Omnigraph, ReadTarget};
use omnigraph::error::{ManifestErrorKind, OmniError};
use omnigraph::instrumentation::{MergeWriteProbes, with_merge_write_probes};
use omnigraph::loader::LoadMode;
use omnigraph::{
    BlobContent, ExternalBlobBase, ExternalBlobExecutionScope, ExternalBlobPolicy, Session,
};

use crate::helpers::wide_rows::*;
use crate::helpers::*;

/// Insert `n` brand-new persons (fresh ids) onto `branch`, forking the Person
/// table onto it. All rows are "new on source" — none collide with base ids.
async fn append_new_persons(db: &Session, branch: &str, n: usize) {
    for i in 0..n {
        db.load(
            branch,
            &format!("{{\"type\":\"Person\",\"data\":{{\"name\":\"ff_new_{i}\",\"age\":30}}}}"),
            LoadMode::Append,
        )
        .await
        .unwrap();
    }
}

/// Every successful physical merge operation contributes exactly one publish
/// interval, including ref-only routes with no keyed storage work.
fn assert_single_physical_publish(probes: &MergeWriteProbes) {
    let timings = probes.merge_timing_snapshot();
    let physical_publish = timings
        .iter()
        .find(|reading| reading.phase == "PhysicalPublish")
        .expect("merge timing snapshot must include PhysicalPublish");

    assert_eq!(
        physical_publish.interval_count, 1,
        "one merge operation must complete exactly one PhysicalPublish interval: {timings:?}"
    );
}

/// Keyed storage work is nested inside the operation-level publish interval,
/// so the outer interval must enclose every completed stage and commit.
fn assert_single_physical_publish_encloses_keyed_work(probes: &MergeWriteProbes) {
    assert_single_physical_publish(probes);

    let timings = probes.merge_timing_snapshot();
    let phase = |name| {
        timings
            .iter()
            .find(|reading| reading.phase == name)
            .unwrap_or_else(|| panic!("merge timing snapshot lacks phase '{name}'"))
    };
    let physical_publish = phase("PhysicalPublish");
    let keyed_stage = phase("KeyedStage");
    let keyed_commit = phase("KeyedCommit");

    assert!(
        keyed_stage.interval_count > 0,
        "fixture must exercise keyed staging: {timings:?}"
    );
    assert!(
        keyed_commit.interval_count > 0,
        "fixture must exercise keyed commit: {timings:?}"
    );
    let keyed_stage_calls = probes
        .stage_merge_insert_calls()
        .checked_add(probes.stage_known_present_update_calls())
        .and_then(|calls| calls.checked_add(probes.stage_fenced_insert_calls()))
        .expect("test stage-call total must not overflow");
    assert_eq!(
        keyed_stage.interval_count, keyed_stage_calls,
        "each successful keyed storage stage must complete one KeyedStage interval: {timings:?}"
    );
    assert_eq!(
        keyed_commit.interval_count, keyed_stage.interval_count,
        "each successfully staged keyed chunk must complete one KeyedCommit interval: {timings:?}"
    );
    let keyed_total_us = keyed_stage
        .total_us
        .checked_add(keyed_commit.total_us)
        .expect("test timing totals must not overflow");
    assert!(
        physical_publish.total_us >= keyed_total_us,
        "PhysicalPublish must enclose KeyedStage + KeyedCommit: {timings:?}"
    );
}

/// The pins `table_keys` hold on `branch`, with main's `dataset_path` for each.
async fn source_pins(
    db: &Omnigraph,
    branch: &str,
    table_keys: &[&'static str],
) -> Vec<(&'static str, u64, String)> {
    let main = snapshot_main(db).await.unwrap();
    let mut pins = Vec::new();
    for table_key in table_keys {
        pins.push((
            *table_key,
            pinned_version(db, branch, table_key).await,
            main.dataset(table_key).unwrap().dataset_path.clone(),
        ));
    }
    pins
}

/// A merge onto an unadvanced main is a pointer switch: nothing is staged and
/// main takes each source pin with its `dataset_path` unchanged.
async fn assert_pointer_switch_onto_main(
    db: &Omnigraph,
    probes: &MergeWriteProbes,
    pins: Vec<(&'static str, u64, String)>,
) {
    assert_eq!(probes.stage_append_calls(), 0);
    assert_eq!(probes.stage_merge_insert_calls(), 0);
    assert_eq!(probes.stage_fenced_insert_calls(), 0);
    assert_eq!(probes.stage_known_present_update_calls(), 0);
    assert_eq!(probes.strict_insert_preflight_calls(), 0);
    let main = snapshot_main(db).await.unwrap();
    for (table_key, source_pin, dataset_path) in pins {
        assert_eq!(main.dataset(table_key).unwrap().dataset_path, dataset_path);
        assert_eq!(
            pinned_version(db, "main", table_key).await,
            source_pin,
            "{table_key}: main takes the source's pin"
        );
    }
}

/// The `read_version` links from `dataset` down to `base_pin`; `None` when the
/// chain leaves the recorded history without reaching it.
async fn chain_links_to(dataset: &Dataset, base_pin: u64) -> Option<usize> {
    let mut current = dataset.clone();
    for links in 0..64 {
        if current.version().version == base_pin {
            return Some(links);
        }
        let transaction = current.read_transaction().await.ok()??;
        current = current
            .checkout_version(transaction.read_version)
            .await
            .ok()?;
    }
    None
}

/// A one-chunk append-only source delta merges onto main by pointer switch:
/// no fenced insert, no bare append, no general table walk.
#[tokio::test]
async fn append_only_fast_forward_merge_is_a_pointer_switch() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let main = init_and_load(&dir).await;
    main.branch_create("feature").await.unwrap();

    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
    append_new_persons(&feature, "feature", 5).await;
    let pins = source_pins(&main, "feature", &["node:Person"]).await;

    let probes = MergeWriteProbes::default();
    let outcome = with_merge_write_probes(probes.clone(), main.branch_merge("feature", "main"))
        .await
        .unwrap();
    assert_eq!(outcome.outcome, MergeOutcome::FastForward);

    assert_eq!(
        probes.table_walk_interval_count(),
        0,
        "a pointer switch must bypass the general three-way table walk"
    );
    assert_pointer_switch_onto_main(&main, &probes, pins).await;
    assert_eq!(
        probes.scan_staged_combined_calls(),
        0,
        "append-only merge must consume bounded staged chunks, not materialize the whole delta into \
         one batch via scan_staged_combined; did {}",
        probes.scan_staged_combined_calls(),
    );
    assert_single_physical_publish(&probes);
    assert_eq!(
        count_rows_branch(&main, "main", "node:Person").await,
        count_rows_branch(&main, "feature", "node:Person").await
    );
    assert_eq!(
        probes.validation_scan_batches(),
        0,
        "exact pure-insert fast-forward with only identity-backed @key must not rescan its already accepted source rows for validation",
    );
}

/// The pure-insert proof follows the source's commits by the transactions
/// their manifests record, whatever Lance named those transactions' files, so
/// the pointer switch still applies.
#[tokio::test]
async fn pointer_switch_proof_follows_recorded_transactions_not_file_names() {
    use omnigraph_core::staging::transaction_fixture::{Edit, edit};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let main = init_and_load(&dir).await;
    main.branch_create("feature").await.unwrap();
    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
    append_new_persons(&feature, "feature", 1).await;
    let table = open_pinned_dataset_for_test(&main, "feature", "node:Person").await;
    drop(feature);
    drop(main);
    edit(&table, Edit::FileName).await;

    let main = helpers::session(Omnigraph::open(uri).await.unwrap());
    let probes = MergeWriteProbes::default();
    let outcome = with_merge_write_probes(probes.clone(), main.branch_merge("feature", "main"))
        .await
        .unwrap();
    assert_eq!(outcome.outcome, MergeOutcome::FastForward);
    assert_eq!(
        probes.table_walk_interval_count(),
        0,
        "a proven pointer switch bypasses the general three-way table walk"
    );
}

/// A lazy target adopts the exact source endpoint after main advances.
/// A subsequent target write stages its own pin and leaves the source's.
#[tokio::test]
async fn lazy_target_pointer_fast_forward_uses_pin_after_main_advances() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let main = init_and_load(&dir).await;
    let base_count = count_rows(&main, "node:Person").await;

    main.branch_create("source").await.unwrap();
    main.branch_create("target").await.unwrap();
    let target_before = snapshot_branch(&main, "target").await.unwrap();
    let target_person_before = target_before.dataset("node:Person").unwrap().clone();
    assert_eq!(target_person_before.native_dataset_branch, None);

    main.load(
        "main",
        r#"{"type":"Person","data":{"name":"main-after-fork","age":40}}"#,
        LoadMode::Append,
    )
    .await
    .unwrap();
    let main_after = snapshot_main(&main).await.unwrap();
    assert!(
        main_after
            .dataset("node:Person")
            .unwrap()
            .published_dataset_version
            > target_person_before.published_dataset_version,
        "fixture must advance the inherited native main ref beyond the lazy target pin"
    );

    let source = helpers::session(Omnigraph::open(uri).await.unwrap());
    source
        .load(
            "source",
            r#"{"type":"Person","data":{"name":"source-only","age":41}}"#,
            LoadMode::Append,
        )
        .await
        .unwrap();

    let source_before = snapshot_branch(&source, "source").await.unwrap();
    let source_entry = source_before.dataset("node:Person").unwrap();
    let source_pin = pinned_version(&source, "source", "node:Person").await;
    let merger = helpers::session(Omnigraph::open(uri).await.unwrap());
    let probes = MergeWriteProbes::default();
    let outcome = with_merge_write_probes(probes.clone(), merger.branch_merge("source", "target"))
        .await
        .unwrap();
    assert_eq!(outcome.outcome, MergeOutcome::FastForward);
    assert_eq!(
        probes.stage_fenced_insert_calls(),
        0,
        "a lazy target adopts the exact source ref and version"
    );
    assert_eq!(probes.stage_merge_insert_calls(), 0);
    assert_eq!(probes.strict_insert_preflight_calls(), 0);
    assert_eq!(probes.stage_append_calls(), 0);
    assert_single_physical_publish(&probes);

    let names = collect_column_strings(
        &read_table_branch(&merger, "target", "node:Person").await,
        "name",
    );
    assert_eq!(names.len(), base_count + 1);
    assert!(names.iter().any(|name| name == "source-only"));
    assert!(
        !names.iter().any(|name| name == "main-after-fork"),
        "adoption must preserve the source pin despite main advancing"
    );
    let adopted = snapshot_branch(&merger, "target").await.unwrap();
    let adopted_entry = adopted.dataset("node:Person").unwrap();
    assert_eq!(
        (
            &adopted_entry.type_key,
            &adopted_entry.dataset_path,
            adopted_entry.published_dataset_version,
            &adopted_entry.native_dataset_branch,
            adopted_entry.entity_count,
        ),
        (
            &source_entry.type_key,
            &source_entry.dataset_path,
            source_entry.published_dataset_version,
            &source_entry.native_dataset_branch,
            source_entry.entity_count,
        ),
        "the lazy target must adopt the exact source table pointer"
    );
    merger
        .load(
            "target",
            r#"{"type":"Person","data":{"name":"target-only","age":42}}"#,
            LoadMode::Append,
        )
        .await
        .unwrap();
    let written = snapshot_branch(&merger, "target").await.unwrap();
    assert_eq!(
        written
            .dataset("node:Person")
            .unwrap()
            .native_dataset_branch,
        None
    );
    let written_pin = pinned_version(&merger, "target", "node:Person").await;
    assert!(is_detached_version(written_pin), "{written_pin}");
    assert_ne!(
        written_pin, source_pin,
        "the target write stages its own pin"
    );
    let source_after = snapshot_branch(&merger, "source").await.unwrap();
    assert!(
        source_after
            .dataset("node:Person")
            .unwrap()
            .same_registration(source_entry)
    );
    let reopened = Omnigraph::open(uri).await.unwrap();
    for branch in ["source", "target"] {
        let names = collect_column_strings(
            &read_table_branch(&reopened, branch, "node:Person").await,
            "name",
        );
        assert_eq!(
            names.iter().any(|name| name == "target-only"),
            branch == "target"
        );
        assert!(names.iter().any(|name| name == "source-only"));
        assert!(!names.iter().any(|name| name == "main-after-fork"));
    }
}

/// The fast-forward validation shortcut is deliberately narrower than the
/// provenance route. A row-local constraint still owns a projected validation
/// sweep even though publication is a pointer switch.
#[tokio::test]
async fn pure_insert_fast_forward_retains_value_constraint_validation() {
    const SCHEMA: &str = r#"
node Person {
    name: String @key
    age: I32
    @range(age, 0..200)
}
"#;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let main = helpers::session(Omnigraph::init(uri, SCHEMA).await.unwrap());
    main.load(
        "main",
        r#"{"type":"Person","data":{"name":"base","age":30}}"#,
        LoadMode::Overwrite,
    )
    .await
    .unwrap();
    main.branch_create("feature").await.unwrap();
    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
    feature
        .load(
            "feature",
            r#"{"type":"Person","data":{"name":"new","age":31}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();
    let pins = source_pins(&main, "feature", &["node:Person"]).await;

    let probes = MergeWriteProbes::default();
    let outcome = with_merge_write_probes(probes.clone(), main.branch_merge("feature", "main"))
        .await
        .unwrap();
    assert_eq!(outcome.outcome, MergeOutcome::FastForward);
    assert_pointer_switch_onto_main(&main, &probes, pins).await;
    assert!(
        probes.validation_scan_batches() > 0,
        "@range must keep the general logical validator on a pure-insert fast-forward"
    );
}

/// Pointer adoption preserves the complete certified insertion history.
/// A later pointer switch onto main still admits that history by its chain.
#[tokio::test]
async fn proven_fast_forward_certificate_survives_pointer_adoption() {
    const SCHEMA: &str = r#"
node Person {
    name: String @key
    age: I32
}
"#;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    // Keep this proof-composition fixture free of reconciled physical indexes:
    // it is about transaction-history induction, while nested branch index
    // artifact cloning belongs to Lance/EnsureIndices coverage.
    let main = helpers::session(Omnigraph::init(uri, SCHEMA).await.unwrap());
    main.load(
        "main",
        r#"{"type":"Person","data":{"name":"base","age":30}}"#,
        LoadMode::Overwrite,
    )
    .await
    .unwrap();
    let base_count = count_rows(&main, "node:Person").await;
    main.branch_create("source").await.unwrap();

    let source = helpers::session(Omnigraph::open(uri).await.unwrap());
    source
        .load(
            "source",
            r#"{"type":"Person","data":{"name":"generation-one","age":31}}"#,
            LoadMode::Append,
        )
        .await
        .unwrap();
    source
        .branch_create_from(ReadTarget::branch("source"), "leaf")
        .await
        .unwrap();
    source
        .load(
            "leaf",
            r#"{"type":"Person","data":{"name":"generation-two","age":32}}"#,
            LoadMode::Append,
        )
        .await
        .unwrap();

    let leaf_snapshot = snapshot_branch(&source, "leaf").await.unwrap();
    let leaf_entry = leaf_snapshot.dataset("node:Person").unwrap();
    let first_probes = MergeWriteProbes::default();
    let first =
        with_merge_write_probes(first_probes.clone(), source.branch_merge("leaf", "source"))
            .await
            .unwrap();
    assert_eq!(first.outcome, MergeOutcome::FastForward);
    assert_eq!(first_probes.stage_fenced_insert_rows(), 0);
    assert_eq!(first_probes.stage_merge_insert_calls(), 0);
    assert_eq!(first_probes.stage_append_calls(), 0);
    assert_eq!(first_probes.strict_insert_preflight_calls(), 0);
    assert_eq!(first_probes.proven_insert_history_read_calls(), 1);
    assert_eq!(first_probes.ordered_cursor_scan_calls(), 0);
    let adopted = snapshot_branch(&source, "source").await.unwrap();
    let adopted_entry = adopted.dataset("node:Person").unwrap();
    assert_eq!(
        (
            &adopted_entry.type_key,
            &adopted_entry.dataset_path,
            adopted_entry.published_dataset_version,
            &adopted_entry.native_dataset_branch,
            adopted_entry.entity_count,
        ),
        (
            &leaf_entry.type_key,
            &leaf_entry.dataset_path,
            leaf_entry.published_dataset_version,
            &leaf_entry.native_dataset_branch,
            leaf_entry.entity_count,
        ),
        "the owning target must adopt the exact leaf table pointer"
    );
    assert_eq!(
        count_rows_branch(&source, "source", "node:Person").await,
        base_count + 2
    );

    let pins = source_pins(&main, "source", &["node:Person"]).await;
    let final_probes = MergeWriteProbes::default();
    let final_outcome =
        with_merge_write_probes(final_probes.clone(), main.branch_merge("source", "main"))
            .await
            .unwrap();
    assert_eq!(final_outcome.outcome, MergeOutcome::FastForward);
    assert_pointer_switch_onto_main(&main, &final_probes, pins).await;
    assert_eq!(
        final_probes.proven_insert_history_read_calls(),
        2,
        "each certified insertion must be read once along the adopted commit chain"
    );
    assert_eq!(
        final_probes.ordered_cursor_scan_calls(),
        0,
        "the final merge must accept the insertion certificates preserved by pointer adoption"
    );
    assert_eq!(count_rows(&main, "node:Person").await, base_count + 2);
}

/// An 8,193-row source chain of two commits, past the 8,192-row scanner-batch
/// ceiling, merges onto main by pointer switch after the chain walk proves it.
#[tokio::test]
async fn append_only_fast_forward_merge_of_a_commit_chain_is_a_pointer_switch() {
    const CHUNK_ROWS: usize = 8192;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let main = init_and_load(&dir).await;
    let base_count = count_rows(&main, "node:Person").await;
    main.branch_create("feature").await.unwrap();

    let mut first_commit = String::new();
    for i in 0..CHUNK_ROWS {
        first_commit.push_str(&format!(
            "{{\"type\":\"Person\",\"data\":{{\"name\":\"ff_chunk_{i}\",\"age\":30}}}}\n"
        ));
    }
    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
    feature
        .load("feature", &first_commit, LoadMode::Replace)
        .await
        .unwrap();
    feature
        .load(
            "feature",
            &format!(
                "{{\"type\":\"Person\",\"data\":{{\"name\":\"ff_chunk_{CHUNK_ROWS}\",\"age\":30}}}}\n"
            ),
            LoadMode::Replace,
        )
        .await
        .unwrap();

    let base_pin = pinned_version(&main, "main", "node:Person").await;
    let source_table = open_pinned_dataset_for_test(&main, "feature", "node:Person").await;
    assert_eq!(
        chain_links_to(&source_table, base_pin).await,
        Some(2),
        "fixture must be two commits whose chain reaches the captured merge base"
    );
    let pins = source_pins(&main, "feature", &["node:Person"]).await;

    let probes = MergeWriteProbes::default();
    let outcome = with_merge_write_probes(probes.clone(), main.branch_merge("feature", "main"))
        .await
        .unwrap();
    assert_eq!(outcome.outcome, MergeOutcome::FastForward);
    assert_pointer_switch_onto_main(&main, &probes, pins).await;
    assert_eq!(
        probes.proven_insert_history_read_calls(),
        2,
        "the chain walk reads each of the two source commits once"
    );
    assert_eq!(
        probes.ordered_cursor_scan_calls(),
        0,
        "proven pure inserts must not scan and sort both base and source"
    );
    assert_eq!(
        count_rows(&main, "node:Person").await,
        base_count + CHUNK_ROWS + 1
    );
}

/// An index build on the source branch stages an index-only commit on top of
/// its inserts. It moves no row, so the pure-insert proof walks through it and
/// the fast-forward stays a pointer switch with no ordered scan of either side.
#[tokio::test]
async fn fast_forward_merge_proof_crosses_an_index_build_on_the_source_issue_840() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let main = init_and_load(&dir).await;
    let base_count = count_rows(&main, "node:Person").await;
    main.branch_create("feature").await.unwrap();

    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
    feature
        .load(
            "feature",
            "{\"type\":\"Person\",\"data\":{\"name\":\"ff_indexed\",\"age\":30}}\n",
            LoadMode::Replace,
        )
        .await
        .unwrap();
    let built = feature.ensure_indices_on_as("feature", None).await.unwrap();
    assert!(
        built.graph_commit_id.is_some(),
        "the insert leaves the identity index lagging, so the build publishes"
    );

    let base_pin = pinned_version(&main, "main", "node:Person").await;
    let source_table = open_pinned_dataset_for_test(&main, "feature", "node:Person").await;
    assert_eq!(
        chain_links_to(&source_table, base_pin).await,
        Some(2),
        "fixture must be the insert and the index build, reaching the merge base"
    );
    let pins = source_pins(&main, "feature", &["node:Person"]).await;

    let probes = MergeWriteProbes::default();
    let outcome = with_merge_write_probes(probes.clone(), main.branch_merge("feature", "main"))
        .await
        .unwrap();
    assert_eq!(outcome.outcome, MergeOutcome::FastForward);
    assert_pointer_switch_onto_main(&main, &probes, pins).await;
    assert_eq!(
        probes.proven_insert_history_read_calls(),
        2,
        "the chain walk reads the index build and the insert once each"
    );
    assert_eq!(
        probes.ordered_cursor_scan_calls(),
        0,
        "an index-only commit must not end the proof and force an ordered scan"
    );
    assert_eq!(count_rows(&main, "node:Person").await, base_count + 1);
}

/// A source two branch hops below the merge base is a two-link commit chain on
/// the inherited dataset: valid history, not a table-incarnation conflict, so
/// the merge onto main is a pointer switch.
#[tokio::test]
async fn nested_source_lineage_merges_without_false_read_set_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let main = init_and_load(&dir).await;
    let base_count = count_rows(&main, "node:Person").await;
    main.branch_create("feature").await.unwrap();

    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
    feature
        .load(
            "feature",
            r#"{"type":"Person","data":{"name":"nested-feature","age":31}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();
    feature
        .branch_create_from(ReadTarget::branch("feature"), "experiment")
        .await
        .unwrap();
    feature
        .load(
            "experiment",
            r#"{"type":"Person","data":{"name":"nested-experiment","age":32}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();

    let base_pin = pinned_version(&main, "main", "node:Person").await;
    let source_table = open_pinned_dataset_for_test(&main, "experiment", "node:Person").await;
    assert_eq!(
        chain_links_to(&source_table, base_pin).await,
        Some(2),
        "fixture must hold one commit per branch hop between the base and experiment"
    );
    let pins = source_pins(&main, "experiment", &["node:Person"]).await;

    let probes = MergeWriteProbes::default();
    let outcome = with_merge_write_probes(probes.clone(), main.branch_merge("experiment", "main"))
        .await
        .unwrap();
    assert_eq!(outcome.outcome, MergeOutcome::FastForward);
    assert_pointer_switch_onto_main(&main, &probes, pins).await;
    assert_eq!(count_rows(&main, "node:Person").await, base_count + 2);
    let names = collect_column_strings(&read_table(&main, "node:Person").await, "name");
    assert!(names.iter().any(|name| name == "nested-feature"));
    assert!(names.iter().any(|name| name == "nested-experiment"));
}

/// Cleaned source or ancestor history disables only the provenance shortcut.
/// Immutable snapshot rows remain sufficient for the bounded ordered diff;
/// missing intermediate Lance manifests must not cause a merge failure.
#[tokio::test]
async fn missing_source_transaction_history_falls_back_to_ordered_diff() {
    for ancestor_history in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let main = if ancestor_history {
            let main = helpers::session(
                Omnigraph::init(uri, "node Person {\n name: String @key\n age: I32\n }")
                    .await
                    .unwrap(),
            );
            main.load(
                "main",
                r#"{"type":"Person","data":{"name":"base","age":30}}"#,
                LoadMode::Overwrite,
            )
            .await
            .unwrap();
            main
        } else {
            init_and_load(&dir).await
        };
        let base_count = count_rows(&main, "node:Person").await;
        main.branch_create("feature").await.unwrap();

        let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
        append_new_persons(&feature, "feature", 2).await;

        let base_snapshot = snapshot_main(&main).await.unwrap();
        let base_entry = base_snapshot.dataset("node:Person").unwrap();
        let person_uri = format!(
            "{}/{}",
            main.uri().trim_end_matches('/'),
            base_entry.dataset_path.trim_start_matches('/')
        );
        let base_pin = pinned_version(&main, "main", "node:Person").await;
        let source = open_pinned_dataset_for_test(&main, "feature", "node:Person").await;
        if ancestor_history {
            feature
                .branch_create_from(ReadTarget::branch("feature"), "leaf")
                .await
                .unwrap();
            feature
                .load(
                    "leaf",
                    r#"{"type":"Person","data":{"name":"leaf-new","age":31}}"#,
                    LoadMode::Append,
                )
                .await
                .unwrap();
            feature.branch_merge("leaf", "feature").await.unwrap();
            let adopted = open_pinned_dataset_for_test(&main, "feature", "node:Person").await;
            assert_ne!(adopted.version().version, source.version().version);
            assert_eq!(
                chain_links_to(&adopted, source.version().version).await,
                Some(1),
                "the adopted leaf commit reads the feature pin"
            );
        }
        assert_eq!(
            chain_links_to(&source, base_pin).await,
            Some(2),
            "fixture needs two source transactions above the merge base"
        );
        let missing_version = source
            .read_transaction()
            .await
            .unwrap()
            .expect("a detached commit records its transaction")
            .read_version;
        assert!(is_detached_version(missing_version), "{missing_version}");
        std::fs::remove_file(
            std::path::Path::new(&person_uri)
                .join("_versions")
                .join(format!("d{missing_version}.manifest")),
        )
        .expect("intermediate source manifest must exist before cleanup");
        drop(source);
        drop(feature);
        let pins = source_pins(&main, "feature", &["node:Person"]).await;

        let probes = MergeWriteProbes::default();
        let outcome = with_merge_write_probes(probes.clone(), main.branch_merge("feature", "main"))
            .await
            .unwrap();
        assert_eq!(outcome.outcome, MergeOutcome::FastForward);
        assert!(
            probes.ordered_cursor_scan_calls() >= 2,
            "missing provenance must enter the ordered base/source fallback"
        );
        assert_pointer_switch_onto_main(&main, &probes, pins).await;
        assert_eq!(
            count_rows(&main, "node:Person").await,
            base_count + 2 + usize::from(ancestor_history)
        );
        let names = collect_column_strings(&read_table(&main, "node:Person").await, "name");
        assert_eq!(
            names
                .iter()
                .filter(|name| name.as_str() == "ff_new_0")
                .count(),
            1
        );
        assert_eq!(
            names
                .iter()
                .filter(|name| name.as_str() == "ff_new_1")
                .count(),
            1
        );
        assert_eq!(
            names
                .iter()
                .filter(|name| name.as_str() == "leaf-new")
                .count(),
            usize::from(ancestor_history)
        );

        let recovery_dir = dir.path().join("__recovery");
        assert!(
            !recovery_dir.exists() || std::fs::read_dir(recovery_dir).unwrap().next().is_none(),
            "successful fallback merge must remove its recovery sidecar"
        );
    }
}

/// When main still equals the merge base, a changed-only source adopts onto
/// main by pointer switch: no keyed stage, update-only or general Upsert.
#[tokio::test]
async fn changed_only_adopt_onto_main_is_a_pointer_switch() {
    let dir = tempfile::tempdir().unwrap();
    let main = init_and_load(&dir).await;
    main.branch_create("feature").await.unwrap();
    let feature = helpers::session(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap());
    feature
        .mutate(
            "feature",
            MUTATION_QUERIES,
            "set_age",
            &mixed_params(&[("$name", "Alice")], &[("$age", 99)]),
        )
        .await
        .unwrap();
    let pins = source_pins(&main, "feature", &["node:Person"]).await;

    let probes = MergeWriteProbes::default();
    let outcome = with_merge_write_probes(probes.clone(), main.branch_merge("feature", "main"))
        .await
        .unwrap();
    assert_eq!(outcome.outcome, MergeOutcome::FastForward);
    assert_pointer_switch_onto_main(&main, &probes, pins).await;
    assert_eq!(probes.stage_known_present_update_rows(), 0);
    assert_single_physical_publish(&probes);
    let alice = query_main(
        &main,
        TEST_QUERIES,
        "get_person",
        &params(&[("$name", "Alice")]),
    )
    .await
    .unwrap()
    .concat_batches()
    .unwrap();
    assert_eq!(
        alice
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::Int32Array>()
            .unwrap()
            .value(0),
        99
    );
}

/// Read `column` for the node whose `id == id` from `main`. Outer `None` = id
/// absent; inner `None` = the value is null; inner `Some` = its string value.
/// Distinguishing null from `""` is exactly what the merge comparator must do.
async fn node_string_value(
    db: &Omnigraph,
    type_name: &str,
    id: &str,
    column: &str,
) -> Option<Option<String>> {
    for batch in read_table(db, &format!("node:{type_name}")).await {
        let ids = batch
            .column_by_name("__id")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap();
        let values = batch
            .column_by_name(column)
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap();
        for i in 0..ids.len() {
            if ids.value(i) == id {
                return Some((!values.is_null(i)).then(|| values.value(i).to_string()));
            }
        }
    }
    None
}

/// A three-way merge must not conflate `""` with null. Feature flips a row's
/// `body` from null → "" while main diverges on another row (forcing a true
/// three-way, not a fast-forward). The display-string signature rendered both
/// null and "" as "" and classified the row unchanged, silently dropping the
/// change; typed comparison keeps it. RED before the merge comparator fix.
#[tokio::test]
async fn three_way_merge_detects_empty_string_to_null_change() {
    const SCHEMA: &str = "node Doc {\n    slug: String @key\n    body: String?\n}";
    const SET_BODY: &str = "query set_body($slug: String, $body: String) {\n    update Doc set { body: $body } where slug = $slug\n}";
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let main = helpers::session(Omnigraph::init(uri, SCHEMA).await.unwrap());
    main.load(
        "main",
        "{\"type\":\"Doc\",\"data\":{\"slug\":\"x\"}}\n{\"type\":\"Doc\",\"data\":{\"slug\":\"y\"}}",
        LoadMode::Overwrite,
    )
    .await
    .unwrap();

    main.branch_create("feature").await.unwrap();
    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
    // feature: x body null → "".
    feature
        .mutate(
            "feature",
            SET_BODY,
            "set_body",
            &mixed_params(&[("$slug", "x"), ("$body", "")], &[]),
        )
        .await
        .unwrap();
    // main diverges on y so the merge is a genuine three-way, not a fast-forward.
    main.mutate(
        "main",
        SET_BODY,
        "set_body",
        &mixed_params(&[("$slug", "y"), ("$body", "main")], &[]),
    )
    .await
    .unwrap();

    let outcome = main.branch_merge("feature", "main").await.unwrap();
    assert_eq!(outcome.outcome, MergeOutcome::Merged);

    assert_eq!(
        node_string_value(&main, "Doc", "x", "body").await,
        Some(Some(String::new())),
        "feature's null → empty-string change must survive the merge, not be dropped as unchanged"
    );
}

/// A legal `_row_`-prefixed user property (only the five exact Lance virtual
/// columns are reserved) must participate in merge change detection. The merge
/// signature skipped every `_row`-prefixed column, so feature's change was
/// invisible and silently dropped. RED before the merge comparator fix.
#[tokio::test]
async fn three_way_merge_detects_row_prefix_named_property_change() {
    const SCHEMA: &str = "node Doc {\n    slug: String @key\n    row_notes: String?\n}";
    const SET_NOTES: &str = "query set_notes($slug: String, $notes: String) {\n    update Doc set { row_notes: $notes } where slug = $slug\n}";
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let main = helpers::session(Omnigraph::init(uri, SCHEMA).await.unwrap());
    main.load(
        "main",
        "{\"type\":\"Doc\",\"data\":{\"slug\":\"x\",\"row_notes\":\"before\"}}\n{\"type\":\"Doc\",\"data\":{\"slug\":\"y\",\"row_notes\":\"before\"}}",
        LoadMode::Overwrite,
    )
    .await
    .unwrap();

    main.branch_create("feature").await.unwrap();
    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
    feature
        .mutate(
            "feature",
            SET_NOTES,
            "set_notes",
            &mixed_params(&[("$slug", "x"), ("$notes", "after")], &[]),
        )
        .await
        .unwrap();
    main.mutate(
        "main",
        SET_NOTES,
        "set_notes",
        &mixed_params(&[("$slug", "y"), ("$notes", "main")], &[]),
    )
    .await
    .unwrap();

    let outcome = main.branch_merge("feature", "main").await.unwrap();
    assert_eq!(outcome.outcome, MergeOutcome::Merged);

    assert_eq!(
        node_string_value(&main, "Doc", "x", "row_notes").await,
        Some(Some("after".to_string())),
        "a change to a legal _row_-prefixed property must survive the merge"
    );
}

const WIDE_VALIDATION_SCHEMA: &str = r#"
node Alpha {
    key: String @key
    payload: String
    size: I32
    @range(size, 0..100)
}

node Beta {
    key: String @key
    payload: String
    size: I32
    @range(size, 0..100)
}
"#;

/// The same two types with the wide column under `@unique`: a uniqueness
/// check judges a group's values across the whole delta, so merge validation
/// keeps them until judgment ends.
const WIDE_UNIQUE_VALIDATION_SCHEMA: &str = r#"
node Alpha {
    key: String @key
    payload: String @unique
    size: I32
    @range(size, 0..100)
}

node Beta {
    key: String @key
    payload: String @unique
    size: I32
    @range(size, 0..100)
}
"#;

/// Bytes of the wide `payload` value in each of Alpha and Beta: individually
/// under the 32 MiB merge validation ceiling, together over it.
const WIDE_PAYLOAD_BYTES: usize = 18 * 1024 * 1024;

/// One row per type on `branch`, each in its own load: an `alpha` Alpha
/// holding `a` repeated, a `beta` Beta holding `b` repeated.
async fn load_wide_payload_rows(db: &Session, branch: &str) {
    for (type_name, key, fill) in [("Alpha", "alpha", 'a'), ("Beta", "beta", 'b')] {
        let payload = fill.to_string().repeat(WIDE_PAYLOAD_BYTES);
        let row = serde_json::json!({
            "type": type_name,
            "data": { "key": key, "payload": payload, "size": 1 },
        })
        .to_string();
        db.load(branch, &row, LoadMode::Append).await.unwrap();
    }
}

/// Two proven insert chains whose wide column is `@unique` feed one
/// cross-table validation delta; the key columns the validator keeps are
/// charged as each batch is swept, and the merge is refused before recovery
/// arm once they cross 32 MiB.
#[tokio::test]
async fn branch_merge_validation_delta_is_aggregate_bounded_pre_arm() {
    const LIMIT: u64 = 32 * 1024 * 1024;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let main = helpers::session(
        Omnigraph::init(uri, WIDE_UNIQUE_VALIDATION_SCHEMA)
            .await
            .unwrap(),
    );
    main.branch_create("feature").await.unwrap();

    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
    load_wide_payload_rows(&feature, "feature").await;

    let before = snapshot_main(&main).await.unwrap();
    let before_manifest = before.graph_manifest_version();
    let before_commits = main.list_commits(Some("main")).await.unwrap().len();
    let mut before_tables = Vec::new();
    for table_key in ["node:Alpha", "node:Beta"] {
        let entry = before.dataset(table_key).unwrap();
        let table_uri = format!(
            "{}/{}",
            main.uri().trim_end_matches('/'),
            entry.dataset_path.trim_start_matches('/')
        );
        let head = Dataset::open(&table_uri).await.unwrap().version().version;
        before_tables.push((
            table_key.to_string(),
            table_uri,
            entry.published_dataset_version,
            head,
        ));
    }

    let probes = MergeWriteProbes::default();
    let error = with_merge_write_probes(probes.clone(), main.branch_merge("feature", "main"))
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            OmniError::ResourceLimitExceeded {
                ref resource,
                limit: LIMIT,
                actual,
            } if resource == "branch-merge retained validation key bytes" && actual > LIMIT
        ),
        "wide cross-table validation keys must fail loudly, got {error:?}"
    );
    assert_eq!(
        probes.proven_insert_history_read_calls(),
        4,
        "each table's chain, its first rows and the full-text declaration chained on them, \
         is proven by one history read per link"
    );
    assert_eq!(
        probes.ordered_cursor_scan_calls(),
        0,
        "a proven chain needs no ordered base/source diff"
    );
    assert!(
        probes.validation_scan_batches() >= 2,
        "the aggregate cap must be exercised across multiple projected batches"
    );
    assert!(
        probes.validation_scan_projected_bytes() > LIMIT,
        "the fetched projected batches must cross the aggregate byte ceiling"
    );

    let after = snapshot_main(&main).await.unwrap();
    assert_eq!(
        after.graph_manifest_version(),
        before_manifest,
        "main manifest moved"
    );
    assert_eq!(
        main.list_commits(Some("main")).await.unwrap().len(),
        before_commits,
        "main lineage moved"
    );
    for (table_key, table_uri, table_version, head) in before_tables {
        assert_eq!(
            after.dataset(&table_key).unwrap().published_dataset_version,
            table_version,
            "{table_key} manifest pointer moved"
        );
        assert_eq!(
            Dataset::open(&table_uri).await.unwrap().version().version,
            head,
            "{table_key} Lance HEAD moved"
        );
        assert_eq!(count_rows(&main, &table_key).await, 0);
    }
    let recovery_dir = dir.path().join("__recovery");
    assert!(
        !recovery_dir.exists() || std::fs::read_dir(recovery_dir).unwrap().next().is_none(),
        "validation rejection must happen before recovery sidecar arm"
    );
}

/// #1427: merge validation sweeps its delta from storage a batch at a time
/// and keeps only key columns, so a value that only a row-local check reads
/// is never retained, however wide. The same 36 MiB of `payload` that a
/// `@unique` refuses above sweeps through the `@range` check here, past the
/// 32 MiB ceiling, and merges: as a fast forward over proven inserts, and as
/// a three-way merge, once main diverges on both types, over staged deltas.
#[tokio::test]
async fn branch_merge_validation_streams_wide_non_key_columns_issue_1427() {
    const LIMIT: u64 = 32 * 1024 * 1024;

    for three_way in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let main = helpers::session(Omnigraph::init(uri, WIDE_VALIDATION_SCHEMA).await.unwrap());
        main.branch_create("feature").await.unwrap();
        if three_way {
            for type_name in ["Alpha", "Beta"] {
                let row = serde_json::json!({
                    "type": type_name,
                    "data": { "key": "on_main", "payload": "short", "size": 2 },
                })
                .to_string();
                main.load("main", &row, LoadMode::Append).await.unwrap();
            }
        }
        let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
        load_wide_payload_rows(&feature, "feature").await;

        let probes = MergeWriteProbes::default();
        let merged = with_merge_write_probes(probes.clone(), main.branch_merge("feature", "main"))
            .await
            .unwrap_or_else(|error| panic!("three_way={three_way}: {error:?}"));
        assert_eq!(
            merged.outcome,
            if three_way {
                MergeOutcome::Merged
            } else {
                MergeOutcome::FastForward
            },
            "three_way={three_way}"
        );
        assert!(
            probes.validation_scan_batches() >= 2,
            "three_way={three_way}: both wide rows must be swept by validation"
        );
        assert!(
            probes.validation_scan_projected_bytes() > LIMIT,
            "three_way={three_way}: validation must sweep more than the retained-key ceiling"
        );
        for (type_name, key, fill) in [("Alpha", "alpha", 'a'), ("Beta", "beta", 'b')] {
            let table_key = format!("node:{type_name}");
            assert_eq!(
                count_rows(&main, &table_key).await,
                if three_way { 2 } else { 1 },
                "three_way={three_way}: {table_key} rows"
            );
            let payload = node_string_value(&main, type_name, key, "payload")
                .await
                .flatten()
                .unwrap_or_else(|| panic!("three_way={three_way}: {table_key} {key} merged"));
            assert_eq!(payload.len(), WIDE_PAYLOAD_BYTES);
            assert!(payload.chars().all(|value| value == fill));
        }
    }
}

/// Regression for iss-branch-merge-ordered-scan-row-cap, adopt-fallback route:
/// a small branch update must merge even when an unrelated pre-existing row
/// exceeds the ordered-scan single-row hard cap. The update makes the proven
/// pure-insert route miss, so `compute_adopt_delta` walks base + source; that
/// walk previously sorted complete logical rows and failed on the wide row
/// with `ordered_scan_input_batch_bytes` even though the row was untouched.
#[tokio::test]
async fn small_adopt_merge_succeeds_despite_unrelated_wide_row() {
    let dir = tempfile::tempdir().unwrap();
    let main = init_wide_row_graph(&dir, WIDE_PAYLOAD_BYTES).await;

    main.branch_create("feature").await.unwrap();
    let feature = helpers::session(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap());
    feature
        .mutate(
            "feature",
            WIDE_ROW_SET_PAYLOAD,
            "set_payload",
            &mixed_params(&[("$key", "small-1"), ("$payload", "edited")], &[]),
        )
        .await
        .unwrap();

    let probes = MergeWriteProbes::default();
    let outcome = with_merge_write_probes(probes.clone(), main.branch_merge("feature", "main"))
        .await
        .unwrap();
    assert_eq!(outcome.outcome, MergeOutcome::FastForward);
    assert!(
        probes.ordered_cursor_scan_calls() >= 2,
        "the adopt fallback must walk base and source"
    );
    assert!(
        probes.ordered_cursor_hydration_calls() >= 2,
        "walked rows must arrive through bounded hydration takes"
    );
    assert!(
        probes.ordered_cursor_hydration_bytes() > WIDE_PAYLOAD_BYTES as u64,
        "payload bytes must flow through hydration, never through a SortExec input"
    );
    assert_eq!(
        node_string_value(&main, "Doc", "small-1", "payload").await,
        Some(Some("edited".to_string()))
    );
    let wide = node_string_value(&main, "Doc", "wide", "payload")
        .await
        .flatten()
        .expect("wide row must survive the merge");
    assert_eq!(wide.len(), WIDE_PAYLOAD_BYTES);
    assert_eq!(count_rows(&main, "node:Doc").await, 4);
}

/// Same regression through the general three-way walk: main diverges on
/// another small row after the fork, so the merge takes
/// `stage_streaming_table_merge` (and, in debug builds, the lineage
/// verify-mode cross-check) across base, source, and target. The unrelated
/// wide row flows through every cursor and must not reach a SortExec input.
#[tokio::test]
async fn divergent_merge_succeeds_despite_unrelated_wide_row() {
    let dir = tempfile::tempdir().unwrap();
    let main = init_wide_row_graph(&dir, WIDE_PAYLOAD_BYTES).await;

    main.branch_create("feature").await.unwrap();
    let feature = helpers::session(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap());
    feature
        .mutate(
            "feature",
            WIDE_ROW_SET_PAYLOAD,
            "set_payload",
            &mixed_params(&[("$key", "small-1"), ("$payload", "edited")], &[]),
        )
        .await
        .unwrap();
    main.mutate(
        "main",
        WIDE_ROW_SET_PAYLOAD,
        "set_payload",
        &mixed_params(&[("$key", "small-2"), ("$payload", "diverged")], &[]),
    )
    .await
    .unwrap();

    let outcome = main.branch_merge("feature", "main").await.unwrap();
    assert_eq!(outcome.outcome, MergeOutcome::Merged);
    assert_eq!(
        node_string_value(&main, "Doc", "small-1", "payload").await,
        Some(Some("edited".to_string()))
    );
    assert_eq!(
        node_string_value(&main, "Doc", "small-2", "payload").await,
        Some(Some("diverged".to_string()))
    );
    let wide = node_string_value(&main, "Doc", "wide", "payload")
        .await
        .flatten()
        .expect("wide row must survive the merge");
    assert_eq!(wide.len(), WIDE_PAYLOAD_BYTES);
    assert_eq!(count_rows(&main, "node:Doc").await, 4);
}

/// The per-chunk hydration memory bound holds by construction — every
/// retained batch is hard-charged and an over-budget chunk aborts and
/// retries with half the rows — so it must survive any row-width shape:
/// a contiguous run of wide rows after a narrow prefix (which lets the plan
/// ramp to thousands of rows first), and wide rows sparsely interleaved
/// among narrow ones (which no width sample taken before the scan could
/// have predicted). Without the hard charge, both fixtures retain the whole
/// planned chunk (~100 MiB and ~70 MiB here; unbounded in general) where the
/// pre-hydration cursor failed typed.
async fn run_bounded_hydration_case(rows: String, expected_rows: usize, edited_key: &str) -> u64 {
    // Hard hydration ceiling (2x the 32 MiB chunk target) plus one in-flight
    // scanner batch of margin.
    const MAX_CHUNK_BYTES: u64 = 80 * 1024 * 1024;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let main = helpers::session(Omnigraph::init(uri, WIDE_ROW_SCHEMA).await.unwrap());
    main.load("main", &rows, LoadMode::Overwrite).await.unwrap();

    main.branch_create("feature").await.unwrap();
    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
    feature
        .mutate(
            "feature",
            WIDE_ROW_SET_PAYLOAD,
            "set_payload",
            &mixed_params(&[("$key", edited_key), ("$payload", "edited")], &[]),
        )
        .await
        .unwrap();

    let probes = MergeWriteProbes::default();
    let outcome = with_merge_write_probes(probes.clone(), main.branch_merge("feature", "main"))
        .await
        .unwrap();
    assert_eq!(outcome.outcome, MergeOutcome::FastForward);
    let max_chunk = probes.ordered_cursor_hydration_max_chunk_bytes();
    assert!(
        max_chunk <= MAX_CHUNK_BYTES,
        "one hydration chunk retained {max_chunk} bytes; the hard-charged scan must abort and \
         halve instead of scaling with planned rows or row widths"
    );
    assert!(
        probes.ordered_cursor_hydration_rows() >= (expected_rows * 2) as u64,
        "both adopt cursors must still hydrate every row"
    );
    assert_eq!(
        node_string_value(&main, "Doc", edited_key, "payload").await,
        Some(Some("edited".to_string()))
    );
    assert_eq!(count_rows(&main, "node:Doc").await, expected_rows);
    max_chunk
}

fn doc_row(key: &str, payload_bytes: usize, fill: char) -> String {
    let mut row = serde_json::json!({
        "type": "Doc",
        "data": { "key": key, "payload": fill.to_string().repeat(payload_bytes) },
    })
    .to_string();
    row.push('\n');
    row
}

#[tokio::test]
#[ignore = "heavy-repro: 24 rows of 4 MiB after 4000 narrow rows through one fast-forward merge"]
async fn hydration_chunks_stay_bounded_when_row_widths_step_up() {
    // Enough narrow rows that the plan ramps to cover the whole wide run in
    // one chunk when unguarded (~104 MiB retained without the hard charge).
    const NARROW_ROWS: usize = 4_000;
    const WIDE_ROWS: usize = 24;

    let mut rows = String::new();
    for index in 0..NARROW_ROWS {
        rows.push_str(&doc_row(&format!("a-{index:05}"), 2 * 1024, 'n'));
    }
    for index in 0..WIDE_ROWS {
        rows.push_str(&doc_row(
            &format!("z-wide-{index:02}"),
            4 * 1024 * 1024,
            'x',
        ));
    }
    run_bounded_hydration_case(rows, NARROW_ROWS + WIDE_ROWS, "a-00000").await;
}

#[tokio::test]
#[ignore = "heavy-repro: 30 rows of 4 MiB among 5970 narrow rows through one fast-forward merge"]
async fn hydration_chunks_stay_bounded_when_wide_rows_interleave() {
    const ROWS: usize = 6_000;

    let mut rows = String::new();
    for index in 0..ROWS {
        // A narrow prefix lets the plan ramp with no width history, then a
        // mixed region interleaves one wide row among every 40 narrow ones —
        // ~30 wides that an unguarded full-width planned chunk would retain
        // at once (~120 MiB), in a shape no pre-scan width sample of the
        // narrow history could have predicted.
        let wide = (4_000..5_200).contains(&index) && index % 40 == 0;
        if wide {
            rows.push_str(&doc_row(&format!("k-{index:05}"), 4 * 1024 * 1024, 'x'));
        } else {
            rows.push_str(&doc_row(&format!("k-{index:05}"), 2 * 1024, 'n'));
        }
    }
    run_bounded_hydration_case(rows, ROWS, "k-00001").await;
}

/// A fast-forward merge of an append-only branch leaves main equal to the
/// source: both the node and the edge table switch pins under one
/// operation-level publish interval.
#[tokio::test]
async fn fast_forward_merge_yields_source_state() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let main = init_and_load(&dir).await;
    let base_person_count = count_rows(&main, "node:Person").await;
    let base_knows_count = count_rows(&main, "edge:Knows").await;

    main.branch_create("feature").await.unwrap();
    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
    append_new_persons(&feature, "feature", 5).await;
    let mutation = feature
        .mutate(
            "feature",
            MUTATION_QUERIES,
            "insert_person_and_friend",
            &mixed_params(
                &[("$name", "ff_linked"), ("$friend", "Alice")],
                &[("$age", 31)],
            ),
        )
        .await
        .unwrap();
    assert_eq!(mutation.affected_nodes, 1);
    assert_eq!(mutation.affected_edges, 1);

    let source_person_count = count_rows_branch(&feature, "feature", "node:Person").await;
    let source_knows_count = count_rows_branch(&feature, "feature", "edge:Knows").await;
    assert_eq!(source_person_count, base_person_count + 6);
    assert_eq!(source_knows_count, base_knows_count + 1);
    let pins = source_pins(&main, "feature", &["node:Person", "edge:Knows"]).await;

    let probes = MergeWriteProbes::default();
    let outcome = with_merge_write_probes(probes.clone(), main.branch_merge("feature", "main"))
        .await
        .unwrap();
    assert_eq!(outcome.outcome, MergeOutcome::FastForward);
    assert_pointer_switch_onto_main(&main, &probes, pins).await;
    assert_single_physical_publish(&probes);

    // main now equals source: both changed tables landed and their base rows remain.
    assert_eq!(count_rows(&main, "node:Person").await, source_person_count);
    assert_eq!(count_rows(&main, "edge:Knows").await, source_knows_count);
    let names = collect_column_strings(&read_table(&main, "node:Person").await, "name");
    for i in 0..5 {
        assert!(
            names.contains(&format!("ff_new_{i}")),
            "merged main missing new person ff_new_{i}; have {names:?}"
        );
    }
    assert!(names.iter().any(|name| name == "ff_linked"));
}

const VEC_SCHEMA: &str = "node Chunk {\n  slug: String @key\n  embedding: Vector(8) @index\n}\n";

/// Commit 6 behavior: the fast-forward adopt path does NOT build indices inline
/// — index coverage is reconciler-owned (`optimize`/`ensure_indices`). A merge
/// into a freshly-initialized (unindexed) vector table must perform **0** inline
/// vector-index (IVF) builds; reads stay correct via brute-force until
/// `optimize` covers the new rows. RED before the change (the publish path built
/// the IVF inline); GREEN after.
#[tokio::test]
async fn fast_forward_merge_defers_vector_index_to_reconciler() {
    use omnigraph::loader::LoadMode;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    // Empty Chunk table → no vector index at init (KMeans can't train on 0 rows).
    let main = helpers::session(Omnigraph::init(uri, VEC_SCHEMA).await.unwrap());
    main.branch_create("feature").await.unwrap();

    // Load embedding-bearing chunks onto the branch. Load publishes only the
    // data effect, so the declared vector index remains pending here too.
    let mut rows = String::new();
    for i in 0..24 {
        let v: Vec<String> = (0..8).map(|j| format!("{}.0", (i + j) % 5)).collect();
        rows.push_str(&format!(
            "{{\"type\":\"Chunk\",\"data\":{{\"slug\":\"c{i}\",\"embedding\":[{}]}}}}\n",
            v.join(",")
        ));
    }
    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
    feature
        .load("feature", &rows, LoadMode::Replace)
        .await
        .unwrap();

    // Merge, asserting that its publish path stages no vector-index artifact.
    let probes = MergeWriteProbes::default();
    let outcome = with_merge_write_probes(probes.clone(), main.branch_merge("feature", "main"))
        .await
        .unwrap();
    assert_eq!(outcome.outcome, MergeOutcome::FastForward);

    assert_eq!(
        probes.stage_vector_index_calls(),
        0,
        "fast-forward adopt merge must defer vector-index coverage to the reconciler \
         (0 inline IVF builds); did {}",
        probes.stage_vector_index_calls(),
    );
    // Correctness: the rows landed on main (reads brute-force until optimize).
    assert_eq!(count_rows(&main, "node:Chunk").await, 24);
}

/// A true three-way merge must follow the same derived-index contract as the
/// fast-forward path: publish logical rows first and leave physical coverage to
/// `ensure_indices` / `optimize`.
#[tokio::test]
async fn merged_outcome_defers_vector_index_to_reconciler() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let main = helpers::session(Omnigraph::init(uri, VEC_SCHEMA).await.unwrap());
    main.branch_create("feature").await.unwrap();

    let mut source_rows = String::new();
    for i in 0..24 {
        let vector: Vec<String> = (0..8).map(|j| format!("{}.0", (i + j) % 5)).collect();
        source_rows.push_str(&format!(
            "{{\"type\":\"Chunk\",\"data\":{{\"slug\":\"source-{i}\",\"embedding\":[{}]}}}}\n",
            vector.join(",")
        ));
    }
    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
    feature
        .load("feature", &source_rows, LoadMode::Replace)
        .await
        .unwrap();
    main.load(
        "main",
        r#"{"type":"Chunk","data":{"slug":"target-only","embedding":[0,1,2,3,4,5,6,7]}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();

    let probes = MergeWriteProbes::default();
    let outcome = with_merge_write_probes(probes.clone(), main.branch_merge("feature", "main"))
        .await
        .unwrap();
    assert_eq!(outcome.outcome, MergeOutcome::Merged);
    assert_eq!(
        probes.table_walk_interval_count(),
        1,
        "one diverged scalar table must emit one general table-walk interval"
    );
    assert_eq!(
        probes.stage_vector_index_calls(),
        0,
        "three-way merge must not stage derived vector-index work inline"
    );
    assert_single_physical_publish_encloses_keyed_work(&probes);
    assert_eq!(count_rows(&main, "node:Chunk").await, 25);
}

const BLOB_SCHEMA: &str =
    "node Document {\n  title: String @key\n  content: Blob?\n  note: String?\n}\n";
const BLOB_INSERT: &str = r#"
query insert_doc($title: String, $content: Blob, $note: String) {
    insert Document { title: $title, content: $content, note: $note }
}
"#;

/// A diverged table requires payload materialization and planned write chunks.
/// Both lineage implementations must use the same setting through publication.
#[tokio::test]
async fn write_max_bytes_merge_keeps_independent_payload_and_chunk_allowances() {
    use base64::Engine as _;
    use omnigraph::settings::{SettingId, SettingValue, Source};
    for lineage in ["off", "on", "verify"] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut main = helpers::session(Omnigraph::init(uri, BLOB_SCHEMA).await.unwrap());
        main.branch_create("feature").await.unwrap();
        let payload = format!(
            "base64:{}",
            base64::engine::general_purpose::STANDARD.encode(vec![0; 8191])
        );
        let mut source_rows = vec![
            serde_json::json!({"type":"Document","data":{
                "title":"payload", "content":payload, "note":"scalar"
            }})
            .to_string(),
        ];
        for index in 0..3 {
            source_rows.push(
                serde_json::json!({"type":"Document","data":{
                    "title":format!("source-{index}"), "note":"x".repeat(6000)
                }})
                .to_string(),
            );
        }
        main.load("feature", &source_rows.join("\n"), LoadMode::Append)
            .await
            .unwrap();
        main.load(
            "main",
            r#"{"type":"Document","data":{"title":"target","note":"target"}}"#,
            LoadMode::Append,
        )
        .await
        .unwrap();
        main.set(
            SettingId::MergeLineage,
            &SettingValue::Ident(lineage.to_string()),
            Source::File,
        )
        .unwrap();
        main.set(
            SettingId::WriteMaxBytes,
            &SettingValue::Integer(8190),
            Source::File,
        )
        .unwrap();
        let before = snapshot_main(&main).await.unwrap().graph_manifest_version();
        let probes = MergeWriteProbes::default();
        let error = with_merge_write_probes(probes.clone(), main.branch_merge("feature", "main"))
            .await
            .unwrap_err();
        assert!(
            matches!(
                error,
                OmniError::ResourceLimitExceeded {
                    limit: 8190,
                    actual: 8191,
                    ..
                }
            ),
            "{lineage}: {error:?}"
        );
        assert_eq!(
            snapshot_main(&main).await.unwrap().graph_manifest_version(),
            before
        );
        assert_eq!(
            probes.stage_fenced_insert_calls()
                + probes.stage_merge_insert_calls()
                + probes.stage_known_present_update_calls(),
            0
        );
        main.set(
            SettingId::WriteMaxBytes,
            &SettingValue::Integer(8191),
            Source::File,
        )
        .unwrap();
        let probes = MergeWriteProbes::default();
        let result = with_merge_write_probes(probes.clone(), main.branch_merge("feature", "main"))
            .await
            .expect("exact payload and independently bounded rows must publish");
        assert_eq!(result.outcome, MergeOutcome::Merged);
        assert_eq!(count_rows(&main, "node:Document").await, 5);
        assert!(
            probes.stage_fenced_insert_calls()
                + probes.stage_merge_insert_calls()
                + probes.stage_known_present_update_calls()
                > 1,
            "fixture must publish multiple bounded chunks"
        );
        assert_eq!(
            read_managed_blob_bytes(
                &main,
                ReadTarget::branch("main"),
                node_blob_cell("Document", "payload", "content")
            )
            .await
            .len(),
            8191
        );
    }
}

/// A proven pure-insert fast-forward on a Blob table is a pointer switch onto
/// main: no general ordered diff, no Blob payload read, and the managed bytes
/// of both rows read back through main.
#[tokio::test]
async fn fast_forward_merge_switches_blob_table_pin() {
    use omnigraph::loader::LoadMode;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let main = helpers::session(Omnigraph::init(uri, BLOB_SCHEMA).await.unwrap());
    main.load_jsonl(
        "{\"type\":\"Document\",\"data\":{\"title\":\"seed\",\"content\":\"base64:U2VlZA==\",\"note\":\"base\"}}",
        LoadMode::Overwrite,
    )
    .await
    .unwrap();
    main.branch_create("feature").await.unwrap();

    let feature = helpers::session(Omnigraph::open(uri).await.unwrap());
    mutate_branch(
        &feature,
        "feature",
        BLOB_INSERT,
        "insert_doc",
        &params(&[
            ("$title", "readme"),
            ("$content", "base64:SGVsbG8="),
            ("$note", "branch"),
        ]),
    )
    .await
    .unwrap();
    let pins = source_pins(&main, "feature", &["node:Document"]).await;

    let probes = MergeWriteProbes::default();
    let outcome = with_merge_write_probes(probes.clone(), main.branch_merge("feature", "main"))
        .await
        .unwrap();
    assert_eq!(outcome.outcome, MergeOutcome::FastForward);
    assert_eq!(
        probes.table_walk_interval_count(),
        0,
        "a Blob pointer switch must bypass the general table walk"
    );
    assert_pointer_switch_onto_main(&main, &probes, pins).await;
    assert_eq!(
        probes.ordered_cursor_scan_calls(),
        0,
        "Blob descriptor classification must not pull a proven insert interval back through the general base/source diff"
    );
    assert_eq!(probes.blob_payload_read_calls(), 0);
    assert_eq!(probes.blob_managed_batch_read_calls(), 0);
    assert_eq!(
        probes.stage_vector_index_calls(),
        0,
        "branch merge must leave derived index coverage to the reconciler"
    );

    let readme = read_managed_blob_bytes(
        &main,
        ReadTarget::branch("main"),
        node_blob_cell("Document", "readme", "content"),
    )
    .await;
    assert_eq!(&readme[..], b"Hello");
    let seed = read_managed_blob_bytes(
        &main,
        ReadTarget::branch("main"),
        node_blob_cell("Document", "seed", "content"),
    )
    .await;
    assert_eq!(&seed[..], b"Seed");
}

/// A Blob-bearing changed-only fast-forward, onto main or a named branch, is a
/// pointer switch: no keyed stage, no external probe or GET, and the changed,
/// valid-empty and null descriptors read back exactly as stored.
#[tokio::test]
async fn blob_changed_only_adopt_is_a_pointer_switch() {
    const SET_NOTE: &str = r#"
query set_note($title: String, $note: String) {
    update Document set { note: $note } where title = $title
}
"#;

    for source_main in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let external_dir = tempfile::tempdir().unwrap();
        let external_path = external_dir.path().join("changed.txt");
        std::fs::write(&external_path, b"Changed externally").unwrap();
        let external_uri = url::Url::from_file_path(std::fs::canonicalize(&external_path).unwrap())
            .expect("external Blob path is absolute")
            .to_string();
        let empty_path = external_dir.path().join("valid-empty.txt");
        std::fs::write(&empty_path, b"").unwrap();
        let empty_uri = url::Url::from_file_path(std::fs::canonicalize(&empty_path).unwrap())
            .expect("empty external Blob path is absolute")
            .to_string();
        let external_base = url::Url::from_directory_path(external_dir.path())
            .expect("external Blob base is absolute")
            .to_string();
        let policy = ExternalBlobPolicy::allow(vec![
            ExternalBlobBase::new(external_base, ExternalBlobExecutionScope::EmbeddedOnly).unwrap(),
        ])
        .unwrap();

        let main = helpers::session(
            Omnigraph::init(uri, BLOB_SCHEMA)
                .await
                .unwrap()
                .with_external_blob_policy(policy.clone())
                .unwrap(),
        );
        let base_data = [
            serde_json::json!({
                "type": "Document",
                "data": {"title": "changed", "content": "base64:QmFzZQ==", "note": "base"},
            }),
            serde_json::json!({
                "type": "Document",
                "data": {"title": "valid-empty", "content": empty_uri.clone(), "note": "empty"},
            }),
            serde_json::json!({
                "type": "Document",
                "data": {"title": "null", "content": null, "note": "null"},
            }),
        ]
        .into_iter()
        .map(|row| row.to_string())
        .collect::<Vec<_>>()
        .join("\n");
        main.load("main", &base_data, LoadMode::Overwrite)
            .await
            .unwrap();
        main.branch_create("feature").await.unwrap();

        let feature = helpers::session(
            Omnigraph::open(uri)
                .await
                .unwrap()
                .with_external_blob_policy(policy.clone())
                .unwrap(),
        );
        let source_data = [
            serde_json::json!({
                "type": "Document",
                "data": {"title": "changed", "content": external_uri.clone(), "note": "source"},
            }),
            serde_json::json!({
                "type": "Document",
                "data": {"title": "valid-empty", "content": empty_uri.clone(), "note": "empty"},
            }),
            serde_json::json!({
                "type": "Document",
                "data": {"title": "null", "content": null, "note": "null"},
            }),
        ]
        .into_iter()
        .map(|row| row.to_string())
        .collect::<Vec<_>>()
        .join("\n");
        let (source, target) = if source_main {
            for step in 0..8 {
                feature
                    .mutate(
                        "feature",
                        SET_NOTE,
                        "set_note",
                        &params(&[("$title", "changed"), ("$note", &format!("step-{step}"))]),
                    )
                    .await
                    .unwrap();
            }
            assert_eq!(
                main.branch_merge("feature", "main").await.unwrap().outcome,
                MergeOutcome::FastForward
            );
            ("main", "feature")
        } else {
            ("feature", "main")
        };
        feature
            .load(source, &source_data, LoadMode::Overwrite)
            .await
            .unwrap();
        let source_pin = pinned_version(&main, source, "node:Document").await;
        assert_ne!(
            source_pin,
            pinned_version(&main, target, "node:Document").await,
            "fixture must exercise different pins on the two sides"
        );

        let merger = helpers::session(
            Omnigraph::open(uri)
                .await
                .unwrap()
                .with_external_blob_policy(policy)
                .unwrap(),
        );
        let probes = MergeWriteProbes::default();
        let outcome = with_merge_write_probes(probes.clone(), merger.branch_merge(source, target))
            .await
            .unwrap();
        assert_eq!(outcome.outcome, MergeOutcome::FastForward);
        assert_eq!(
            probes.stage_known_present_update_calls(),
            0,
            "a changed-only adopt onto an unadvanced target is a pointer switch and stages nothing"
        );
        assert_eq!(probes.stage_known_present_update_rows(), 0);
        assert_eq!(probes.stage_merge_insert_calls(), 0);
        assert_eq!(probes.stage_fenced_insert_calls(), 0);
        assert_eq!(probes.strict_insert_preflight_calls(), 0);
        assert_eq!(
            probes.stage_vector_index_calls(),
            0,
            "general Blob adoption must also defer derived index work"
        );
        assert_eq!(
            probes.external_blob_probe_inputs(),
            0,
            "a pointer switch is not Blob ingress and probes nothing"
        );
        assert_eq!(probes.external_blob_probe_calls(), 0);
        assert_eq!(probes.external_blob_payload_read_calls(), 0);
        assert_eq!(
            pinned_version(&merger, target, "node:Document").await,
            source_pin,
            "{target} takes the source's pin"
        );

        assert_eq!(count_rows_branch(&merger, target, "node:Document").await, 3);
        let changed = merger
            .read_blob_at(
                ReadTarget::branch(target),
                node_blob_cell("Document", "changed", "content"),
            )
            .await
            .unwrap();
        let BlobContent::External(changed) = changed.content else {
            panic!("a pointer switch shows the source's external descriptor as stored");
        };
        assert_eq!(changed.uri, external_uri);

        let empty = merger
            .read_blob_at(
                ReadTarget::branch(target),
                node_blob_cell("Document", "valid-empty", "content"),
            )
            .await
            .unwrap();
        let BlobContent::External(empty) = empty.content else {
            panic!("an unchanged retained descriptor must stay pointer-only");
        };
        assert_eq!(empty.uri, empty_uri);
        assert_eq!(empty.offset, 0);
        assert_eq!(empty.length, None);

        let null = merger
            .read_blob_at(
                ReadTarget::branch(target),
                node_blob_cell("Document", "null", "content"),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(
                null,
                OmniError::Manifest(ref error) if error.kind == ManifestErrorKind::NotFound
            ),
            "an unchanged null Blob must remain null rather than becoming valid-empty: {null:?}"
        );
    }
}

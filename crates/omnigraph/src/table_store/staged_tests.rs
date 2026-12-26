#![cfg(test)]

//! Primitive-level tests for `TableStore`'s staged-write API. These exercise
//! `stage_append`, `stage_keyed_write`, `scan_with_staged`, and
//! `count_rows_with_staged` directly against a Lance dataset. Public engine
//! writes are covered by `tests/writes.rs`.
//!
//! Staged scans compose committed and staged fragments without exposing both
//! a superseded fragment and its rewrite. Independently staged keyed writes
//! still see only their committed parent, so overlapping keys across stages
//! appear twice. The engine's pending-table accumulator combines upserts by key
//! before staging once per table; the primitive tests retain this limitation.

use crate::error::{OmniError, StorageFailureKind};
use crate::instrumentation::{MergeWriteProbes, with_merge_write_probes};
use crate::storage_layer::{
    IndexBuildSpec, KEYED_WRITE_MAX_BYTES, KEYED_WRITE_MAX_ROWS, KeyedWriteSemantics,
    PendingFilter, PendingScanBudget, PendingUsage, ProvenInsertChunk, SnapshotHandle, WriteBudget,
};
use crate::table_store::{StagedWrite, TableStore};
use arrow_array::{Array, Int32Array, RecordBatch, StringArray, StructArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use datafusion::prelude::{ident, lit};
use futures::TryStreamExt;
use lance::Dataset;
use lance::dataset::DeleteBuilder;
use lance::dataset::transaction::{Operation, Transaction, UpdateMode};
use lance::dataset::write::merge_insert::inserted_rows::KeyExistenceFilterBuilder;
use lance::datatypes::LANCE_UNENFORCED_PRIMARY_KEY;
use lance_table::format::Fragment;
use omnigraph_compiler::SYSTEM_COLUMNS_V3;
use omnigraph_compiler::schema::vector::VectorDistance;

/// A standalone Lance `Session` per test store (this binary is primitive-level
/// and deliberately does not include the shared `helpers` module).
fn test_session() -> std::sync::Arc<lance::session::Session> {
    std::sync::Arc::new(lance::session::Session::default())
}
use std::sync::Arc;

use super::PendingScanAccount;

#[test]
fn exact_effect_free_commit_adapter_is_the_only_generic_conflict_replay_signal() {
    let retryable = lance::Error::retryable_commit_conflict_source(
        7,
        Box::new(std::io::Error::other("stale exact transaction")),
    );
    assert!(matches!(
        super::map_lance_exact_commit_error(retryable),
        OmniError::RetryableCommitConflict(_)
    ));
    let generic = OmniError::storage(lance::Error::retryable_commit_conflict_source(
        7,
        Box::new(std::io::Error::other("stale exact transaction")),
    ));
    assert_eq!(
        generic.storage_failure().map(|failure| failure.kind),
        Some(StorageFailureKind::Precondition)
    );

    assert!(matches!(
        super::map_lance_exact_commit_error(lance::Error::too_much_write_contention("contention")),
        OmniError::RetryableCommitConflict(_)
    ));
    let generic = OmniError::storage(lance::Error::too_much_write_contention("contention"));
    assert_eq!(
        generic.storage_failure().map(|failure| failure.kind),
        Some(StorageFailureKind::Precondition)
    );

    let timeout = super::map_lance_exact_commit_error(lance::Error::timeout("timeout"));
    assert_eq!(
        timeout.storage_failure().map(|failure| failure.kind),
        Some(StorageFailureKind::Transient)
    );
    assert!(!matches!(timeout, OmniError::RetryableCommitConflict(_)));
}

fn person_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new(SYSTEM_COLUMNS_V3.id, DataType::Utf8, false),
        Field::new("age", DataType::Int32, true),
    ]))
}

fn person_pk_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new(SYSTEM_COLUMNS_V3.id, DataType::Utf8, false).with_metadata(
            [(LANCE_UNENFORCED_PRIMARY_KEY.to_string(), "true".to_string())]
                .into_iter()
                .collect(),
        ),
        Field::new("age", DataType::Int32, true),
    ]))
}

/// Test-only helper: raw `Dataset::append` to advance Lance HEAD without
/// going through the manifest, for these drift-simulation tests.
async fn lance_append_inline_local(ds: &mut Dataset, batch: RecordBatch) {
    use lance::dataset::{WriteMode, WriteParams};
    let schema = batch.schema();
    let reader = arrow_array::RecordBatchIterator::new(vec![Ok(batch)], schema);
    let params = WriteParams {
        mode: WriteMode::Append,
        allow_external_blob_outside_bases: true,
        ..Default::default()
    };
    ds.append(reader, Some(params)).await.unwrap();
}

fn person_batch(rows: &[(&str, Option<i32>)]) -> RecordBatch {
    let ids: Vec<&str> = rows.iter().map(|(id, _)| *id).collect();
    let ages: Vec<Option<i32>> = rows.iter().map(|(_, age)| *age).collect();
    RecordBatch::try_new(
        person_schema(),
        vec![
            Arc::new(StringArray::from(ids)),
            Arc::new(Int32Array::from(ages)),
        ],
    )
    .unwrap()
}

fn person_pk_batch(rows: &[(&str, Option<i32>)]) -> RecordBatch {
    let ids: Vec<&str> = rows.iter().map(|(id, _)| *id).collect();
    let ages: Vec<Option<i32>> = rows.iter().map(|(_, age)| *age).collect();
    RecordBatch::try_new(
        person_pk_schema(),
        vec![
            Arc::new(StringArray::from(ids)),
            Arc::new(Int32Array::from(ages)),
        ],
    )
    .unwrap()
}

fn nested_person_pk_batch(rows: &[(&str, i32)]) -> RecordBatch {
    let ids: Vec<&str> = rows.iter().map(|(id, _)| *id).collect();
    let ranks = Int32Array::from(rows.iter().map(|(_, rank)| *rank).collect::<Vec<_>>());
    let profile = StructArray::from(vec![(
        Arc::new(Field::new("rank", DataType::Int32, false)),
        Arc::new(ranks) as Arc<dyn Array>,
    )]);
    let schema = Arc::new(Schema::new(vec![
        Field::new(SYSTEM_COLUMNS_V3.id, DataType::Utf8, false).with_metadata(
            [(LANCE_UNENFORCED_PRIMARY_KEY.to_string(), "true".to_string())]
                .into_iter()
                .collect(),
        ),
        Field::new("profile", profile.data_type().clone(), false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![Arc::new(StringArray::from(ids)), Arc::new(profile)],
    )
    .unwrap()
}

fn blob_person_pk_batch(id: &str, payload: &[u8]) -> RecordBatch {
    let mut content = lance::blob::BlobArrayBuilder::new(1);
    content.push_bytes(payload).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new(SYSTEM_COLUMNS_V3.id, DataType::Utf8, false).with_metadata(
            [(LANCE_UNENFORCED_PRIMARY_KEY.to_string(), "true".to_string())]
                .into_iter()
                .collect(),
        ),
        lance::blob::blob_field("content", true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec![id])) as _,
            content.finish().unwrap(),
        ],
    )
    .unwrap()
}

#[test]
fn write_max_bytes_separates_only_typed_valid_blob_payloads() {
    let batch = blob_person_pk_batch("one", &vec![0; 4093]);
    let usage = super::write_batch_bytes(&batch).unwrap();
    assert_eq!(usage.payload, 4093);
    assert!(usage.rows < 4093);
    assert!(batch.get_array_memory_size() as u64 > 4093);
    let content = batch
        .column(1)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let null_content = StructArray::new(
        content.fields().clone(),
        content.columns().to_vec(),
        Some(datafusion::arrow::buffer::NullBuffer::from(vec![false])),
    );
    let null_batch = RecordBatch::try_new(
        batch.schema(),
        vec![batch.column(0).clone(), Arc::new(null_content)],
    )
    .unwrap();
    assert_eq!(super::write_batch_bytes(&null_batch).unwrap().payload, 0);
    let ordinary = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "bytes",
            DataType::LargeBinary,
            false,
        )])),
        vec![Arc::new(arrow_array::LargeBinaryArray::from(vec![
            vec![0; 4094].as_slice(),
        ]))],
    )
    .unwrap();
    let usage = super::write_batch_bytes(&ordinary).unwrap();
    assert_eq!(usage.payload, 0);
    assert!(
        usage.rows > 4093,
        "ordinary binary bytes stay in the row account"
    );
    let mut builder = lance::blob::BlobArrayBuilder::new(3);
    for _ in 0..3 {
        builder.push_bytes(vec![0; 2730]).unwrap();
    }
    let content = builder.finish().unwrap();
    let data = content
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap()
        .column_by_name("data")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::LargeBinaryArray>()
        .unwrap();
    assert!(
        data.values().capacity() > 8190,
        "fixture must retain payload capacity slack"
    );
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![lance::blob::blob_field("content", true)])),
        vec![content],
    )
    .unwrap();
    let usage = super::write_batch_bytes(&batch).unwrap();
    assert_eq!(usage.payload, 8190);
    assert!(usage.rows < 8190);
}

fn staged_key_filter(
    staged: &StagedWrite,
) -> &lance::dataset::write::merge_insert::inserted_rows::KeyExistenceFilter {
    match &staged.transaction.operation {
        Operation::Update {
            inserted_rows_filter: Some(filter),
            ..
        } => filter,
        other => panic!("expected filter-bearing Operation::Update, got {other:?}"),
    }
}

fn numbered_person_batch(range: std::ops::Range<i32>) -> RecordBatch {
    let ids: Vec<String> = range.clone().map(|i| format!("p{i}")).collect();
    let ages: Vec<Option<i32>> = range.map(Some).collect();
    RecordBatch::try_new(
        person_schema(),
        vec![
            Arc::new(StringArray::from(ids)),
            Arc::new(Int32Array::from(ages)),
        ],
    )
    .unwrap()
}

fn collect_ids(batches: &[RecordBatch]) -> Vec<String> {
    let mut out = Vec::new();
    for b in batches {
        let ids = b
            .column_by_name(SYSTEM_COLUMNS_V3.id)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for i in 0..ids.len() {
            out.push(ids.value(i).to_string());
        }
    }
    out.sort();
    out
}

fn collect_age_for_id(batches: &[RecordBatch], needle: &str) -> Option<i32> {
    for batch in batches {
        let ids = batch
            .column_by_name(SYSTEM_COLUMNS_V3.id)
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
        for row in 0..batch.num_rows() {
            if ids.value(row) == needle && !ages.is_null(row) {
                return Some(ages.value(row));
            }
        }
    }
    None
}

#[test]
fn pending_scan_budget_caps_are_inclusive_and_one_over_is_typed() {
    PendingScanAccount::new(PendingScanBudget::new(
        "test:people",
        PendingUsage {
            rows: KEYED_WRITE_MAX_ROWS as u64,
            bytes: KEYED_WRITE_MAX_BYTES,
            payload_bytes: 0,
        },
        WriteBudget::default(),
    ))
    .expect("the exact keyed row/byte limits are inclusive");

    let row_error = PendingScanAccount::new(PendingScanBudget::new(
        "test:people",
        PendingUsage {
            rows: KEYED_WRITE_MAX_ROWS as u64 + 1,
            ..PendingUsage::default()
        },
        WriteBudget::default(),
    ))
    .err()
    .expect("one row over must be rejected");
    assert!(matches!(
        row_error,
        OmniError::ResourceLimitExceeded {
            ref resource,
            limit: 8192,
            actual: 8193,
        } if resource == "keyed entities for test:people"
    ));

    let byte_error = PendingScanAccount::new(PendingScanBudget::new(
        "test:people",
        PendingUsage {
            bytes: KEYED_WRITE_MAX_BYTES + 1,
            ..PendingUsage::default()
        },
        WriteBudget::default(),
    ))
    .err()
    .expect("one byte over must be rejected");
    assert!(matches!(
        byte_error,
        OmniError::ResourceLimitExceeded {
            ref resource,
            limit: KEYED_WRITE_MAX_BYTES,
            actual,
        } if resource == "retained keyed batch bytes per operation"
            && actual == KEYED_WRITE_MAX_BYTES + 1
    ));
}

#[tokio::test]
async fn stage_append_is_visible_via_scan_with_staged() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());

    // Seed: one committed row.
    let ds = TableStore::write_dataset(&uri, person_batch(&[("alice", Some(30))]))
        .await
        .unwrap();

    // Stage a second row. First call → empty prior_stages.
    let staged = store
        .stage_append(&ds, person_batch(&[("bob", Some(25))]), &[])
        .await
        .unwrap();

    // scan_with_staged sees both committed alice + staged bob, no duplicates.
    let batches = store
        .scan_with_staged(&ds, std::slice::from_ref(&staged), None, None)
        .await
        .unwrap();
    assert_eq!(collect_ids(&batches), vec!["alice", "bob"]);

    // Plain scan (no staged) still sees only committed alice — dataset HEAD
    // hasn't moved.
    let plain = store.scan_batches(&ds).await.unwrap();
    assert_eq!(collect_ids(&plain), vec!["alice"]);
}

#[tokio::test]
async fn stage_keyed_upsert_dedupes_superseded_committed_fragment() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());

    // Seed: alice age 30 in one committed fragment.
    let ds = TableStore::write_dataset(&uri, person_pk_batch(&[("alice", Some(30))]))
        .await
        .unwrap();

    // Stage a merge_insert that rewrites alice's row. This produces an
    // Operation::Update whose removed_fragment_ids excludes the committed
    // fragment that contained the old alice.
    let staged = store
        .stage_keyed_write(
            ds.clone(),
            "Person",
            person_pk_batch(&[("alice", Some(31))]),
            KeyedWriteSemantics::Upsert,
            SYSTEM_COLUMNS_V3,
            WriteBudget::default(),
        )
        .await
        .unwrap();
    assert!(
        !staged.removed_fragment_ids().is_empty(),
        "merge_insert that rewrites a committed row must set removed_fragment_ids \
         so the scan-with-staged composer can shadow the superseded committed \
         fragment — without it, the committed row and its rewrite both appear, \
         producing duplicates by key"
    );

    // scan_with_staged: alice appears exactly once, with the new age.
    let batches = store
        .scan_with_staged(&ds, std::slice::from_ref(&staged), None, None)
        .await
        .unwrap();
    let ids = collect_ids(&batches);
    assert_eq!(
        ids,
        vec!["alice"],
        "merge_insert must not surface duplicates"
    );

    // Confirm the visible row is the rewritten one.
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 1);
    let ages: Vec<i32> = batches
        .iter()
        .flat_map(|b| {
            let col = b
                .column_by_name("age")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            (0..col.len()).map(|i| col.value(i)).collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(ages, vec![31]);
}

#[tokio::test]
async fn keyed_upsert_forces_filter_route_and_preserves_conflict_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());
    let ds = TableStore::write_dataset(&uri, person_pk_batch(&[("alice", Some(30))]))
        .await
        .unwrap();

    // A mixed batch with an id BTREE takes the bounded full-table key join.
    let staged_index = store
        .stage_create_indices(
            &ds,
            &[IndexBuildSpec::BTree {
                column: SYSTEM_COLUMNS_V3.id.to_string(),
                name: None,
            }],
            &crate::table_store::MaintenanceBudget::default(),
        )
        .await
        .unwrap();
    let ds = store
        .commit_staged(Arc::new(ds), staged_index)
        .await
        .unwrap();
    assert!(
        store
            .has_btree_index(&ds, SYSTEM_COLUMNS_V3.id)
            .await
            .unwrap()
    );

    let id_field_id = ds.schema().field(SYSTEM_COLUMNS_V3.id).unwrap().id;
    let staged = store
        .stage_keyed_write(
            ds.clone(),
            "Person",
            person_pk_batch(&[("alice", Some(31)), ("bob", Some(25))]),
            KeyedWriteSemantics::Upsert,
            SYSTEM_COLUMNS_V3,
            WriteBudget::default(),
        )
        .await
        .unwrap();
    assert!(
        !super::has_insert_absence_certificate(&staged.transaction),
        "an upsert that updates any row must not carry the insertion-only absence certificate"
    );
    assert_eq!(staged_key_filter(&staged).field_ids, vec![id_field_id]);
    assert!(
        staged.commit_metadata.affected_rows.is_some(),
        "the keyed adapter must carry Lance's affected-row rebase metadata"
    );

    let committed = store.commit_staged(Arc::new(ds), staged).await.unwrap();
    let batches = store.scan_batches(&committed).await.unwrap();
    assert_eq!(collect_ids(&batches), vec!["alice", "bob"]);
    assert_eq!(collect_age_for_id(&batches, "alice"), Some(31));
}

#[tokio::test]
async fn known_present_update_is_update_only_and_fails_closed_on_missing_ids() {
    use lance::index::DatasetIndexExt;
    use lance_core::utils::address::RowAddress;

    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());
    // Carol keeps the original indexed fragment live after Alice is rewritten.
    // With Alice alone the old fragment disappears and Lance can use a flat scan.
    let ds = TableStore::write_dataset(
        &uri,
        person_pk_batch(&[("alice", Some(30)), ("carol", Some(28))]),
    )
    .await
    .unwrap();
    let staged_index = store
        .stage_create_indices(
            &ds,
            &[IndexBuildSpec::BTree {
                column: SYSTEM_COLUMNS_V3.id.to_string(),
                name: None,
            }],
            &crate::table_store::MaintenanceBudget::default(),
        )
        .await
        .unwrap();
    let ds = store
        .commit_staged(Arc::new(ds), staged_index)
        .await
        .unwrap();
    let base_version = ds.version().version;
    let original_indices = ds.load_indices().await.unwrap();
    assert_eq!(original_indices.len(), 1);
    let original_id_index = &original_indices[0];
    assert_eq!(
        original_id_index.fields,
        [ds.schema().field(SYSTEM_COLUMNS_V3.id).unwrap().id]
    );
    let original_coverage = original_id_index.fragment_bitmap.as_ref().unwrap();

    let probes = MergeWriteProbes::default();
    let staged = with_merge_write_probes(
        probes.clone(),
        store.stage_keyed_write(
            ds.clone(),
            "Person",
            person_pk_batch(&[("alice", Some(99))]),
            KeyedWriteSemantics::KnownPresentUpdate,
            SYSTEM_COLUMNS_V3,
            WriteBudget::default(),
        ),
    )
    .await
    .unwrap();
    assert_eq!(probes.stage_known_present_update_calls(), 1);
    assert_eq!(probes.stage_known_present_update_rows(), 1);
    assert_eq!(probes.stage_merge_insert_calls(), 0);
    assert!(staged.commit_metadata.affected_rows.is_some());
    match &staged.transaction.operation {
        Operation::Update {
            update_mode,
            inserted_rows_filter,
            ..
        } => {
            assert_eq!(update_mode, &Some(UpdateMode::RewriteRows));
            assert!(
                inserted_rows_filter.is_none(),
                "covered id BTREE must select Lance's indexed v1 update route"
            );
        }
        other => panic!("expected update-only Lance Update, got {other:?}"),
    }

    let error = store
        .stage_keyed_write(
            ds.clone(),
            "Person",
            person_pk_batch(&[("bob", Some(25))]),
            KeyedWriteSemantics::KnownPresentUpdate,
            SYSTEM_COLUMNS_V3,
            WriteBudget::default(),
        )
        .await
        .unwrap_err();
    assert!(error.is_read_set_changed(), "unexpected error: {error}");
    assert_eq!(
        Dataset::open(&uri).await.unwrap().version().version,
        base_version,
        "staging a missing known-present id must not advance HEAD"
    );

    // Keep the original BTREE after committing a row rewrite. Its stable-row-ID
    // posting still names Alice while Alice now lives in an uncovered fragment.
    // The indexed candidate and uncovered tail must not both reach the merge:
    // Lance #6877 used to mistake those for ambiguous duplicate source rows.
    // Native duplicate matching stays strict; no index rebuild may hide it.
    assert!(ds.manifest.uses_stable_row_ids());
    let rewritten = store.commit_staged(Arc::new(ds), staged).await.unwrap();
    assert!(
        store
            .has_btree_index(&rewritten, SYSTEM_COLUMNS_V3.id)
            .await
            .unwrap()
    );
    let retained_indices = rewritten.load_indices().await.unwrap();
    assert_eq!(retained_indices.len(), 1);
    assert_eq!(retained_indices[0].uuid, original_id_index.uuid);
    assert_eq!(
        retained_indices[0].fragment_bitmap.as_ref(),
        Some(original_coverage)
    );
    let mut current_alice = rewritten.scan();
    current_alice
        .with_row_address()
        .use_scalar_index(false)
        .filter_expr(ident(SYSTEM_COLUMNS_V3.id).eq(lit("alice")));
    let current_alice = current_alice.try_into_batch().await.unwrap();
    assert_eq!(current_alice.num_rows(), 1);
    let address = current_alice
        .column_by_name("_rowaddr")
        .unwrap()
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap()
        .value(0);
    assert!(
        !original_coverage.contains(RowAddress::from(address).fragment_id()),
        "the rewritten row must remain outside the retained BTREE's fragment coverage"
    );
    let repeated = store
        .stage_keyed_write(
            rewritten.clone(),
            "Person",
            person_pk_batch(&[("alice", Some(42))]),
            KeyedWriteSemantics::KnownPresentUpdate,
            SYSTEM_COLUMNS_V3,
            WriteBudget::default(),
        )
        .await
        .expect("a repeated update must accept one source row with a stale id BTREE");
    assert!(
        matches!(
            &repeated.transaction.operation,
            Operation::Update {
                inserted_rows_filter: None,
                ..
            }
        ),
        "the repeated update must exercise Lance's indexed v1 route"
    );
    let repeated = store
        .commit_staged(Arc::new(rewritten), repeated)
        .await
        .unwrap();
    let batches = store.scan_batches(&repeated).await.unwrap();
    assert_eq!(collect_ids(&batches), vec!["alice", "carol"]);
    assert_eq!(collect_age_for_id(&batches, "alice"), Some(42));
    assert_eq!(collect_age_for_id(&batches, "carol"), Some(28));

    let uncovered_uri = format!("{}/uncovered-people.lance", dir.path().to_str().unwrap());
    let uncovered =
        TableStore::write_dataset(&uncovered_uri, person_pk_batch(&[("alice", Some(30))]))
            .await
            .unwrap();
    let uncovered_id_field = uncovered.schema().field(SYSTEM_COLUMNS_V3.id).unwrap().id;
    let uncovered_stage = store
        .stage_keyed_write(
            uncovered,
            "Person",
            person_pk_batch(&[("alice", Some(31))]),
            KeyedWriteSemantics::KnownPresentUpdate,
            SYSTEM_COLUMNS_V3,
            WriteBudget::default(),
        )
        .await
        .unwrap();
    match uncovered_stage.transaction.operation {
        Operation::Update {
            inserted_rows_filter: Some(filter),
            ..
        } => assert_eq!(
            filter,
            KeyExistenceFilterBuilder::new(vec![uncovered_id_field]).build(),
            "known-present v2 fallback must carry Some(empty exact-id filter)"
        ),
        other => panic!("uncovered known-present update lost empty v2 filter: {other:?}"),
    }
}

/// Capture only the Omnigraph property after Lance has persisted and reopened it.
/// Replay the saved key and value on the same transaction through the real reader.
fn check_marker_specimen(
    mut transaction: Transaction,
    format: &'static omnigraph_formats::Format,
    version: u32,
    input: &str,
    expected: &str,
    recognizes: fn(&Transaction) -> bool,
) {
    let omnigraph_formats::Location::Nested(key) = format.location else {
        panic!("{} must name a transaction property", format.id);
    };
    let value = Arc::make_mut(transaction.transaction_properties.as_mut().unwrap())
        .remove(key)
        .unwrap();
    assert!(!recognizes(&transaction));
    let emitted = serde_json::to_vec(&(key, value)).unwrap();
    let original = crate::specimen::specimen(
        format.id,
        version,
        "property.json",
        &emitted,
        crate::specimen::Description {
            input,
            expected,
            varying: "none",
        },
    );
    assert_eq!(original, emitted);
    let (key, value): (String, String) = serde_json::from_slice(&original).unwrap();
    Arc::make_mut(transaction.transaction_properties.as_mut().unwrap())
        .insert(key.clone(), "v999".to_owned());
    assert!(!recognizes(&transaction));
    Arc::make_mut(transaction.transaction_properties.as_mut().unwrap()).insert(key, value);
    assert!(recognizes(&transaction));
}

#[tokio::test]
async fn all_new_upsert_certifies_insert_absence_and_persists_it_in_history() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());
    let ds = TableStore::write_dataset(&uri, person_pk_batch(&[("alice", Some(30))]))
        .await
        .unwrap();
    let base_version = ds.version().version;

    let mut staged = store
        .stage_keyed_write(
            ds.clone(),
            "Person",
            person_pk_batch(&[("bob", Some(25))]),
            KeyedWriteSemantics::Upsert,
            SYSTEM_COLUMNS_V3,
            WriteBudget::default(),
        )
        .await
        .unwrap();
    assert!(
        super::has_insert_absence_certificate(&staged.transaction),
        "an all-new upsert must automatically receive the optional insertion-absence certificate"
    );
    let schema_preorder_ids = ds
        .schema()
        .fields_pre_order()
        .map(|field| field.id as u32)
        .collect::<Vec<_>>();
    let properties = Arc::make_mut(staged.transaction.transaction_properties.as_mut().unwrap());
    properties.remove(super::INSERT_ABSENCE_PROPERTY);
    properties.insert("lance.test_property".to_string(), "preserve-me".to_string());
    super::certify_insert_absence(
        omnigraph_formats::Purpose("upsert"),
        &mut staged.transaction,
        base_version,
        ds.schema().field(SYSTEM_COLUMNS_V3.id).unwrap().id,
        &schema_preorder_ids,
        &["bob".to_string()],
        "all_new_upsert_certificate_test",
    )
    .unwrap();
    let mut rebound = staged.transaction_identity();
    rebound.uuid = ulid::Ulid::new().to_string();
    staged.bind_transaction_identity(&rebound).unwrap();
    assert!(
        super::has_insert_absence_certificate(&staged.transaction),
        "an all-new upsert's completed merge proves every inserted id absent from its parent"
    );
    assert_eq!(
        staged
            .transaction
            .transaction_properties
            .as_ref()
            .and_then(|properties| properties.get("lance.test_property"))
            .map(String::as_str),
        Some("preserve-me"),
        "certificate minting and UUID rebinding must preserve unrelated transaction properties"
    );

    let committed = store.commit_staged(Arc::new(ds), staged).await.unwrap();
    let committed_version = committed.version().version;
    let reopened = Dataset::open(&uri).await.unwrap();
    let persisted = reopened
        .read_transaction_by_version(committed_version)
        .await
        .unwrap()
        .expect("committed all-new upsert transaction");
    assert!(
        super::has_insert_absence_certificate(&persisted),
        "certificate must survive commit and reopen"
    );
    assert_eq!(
        persisted
            .transaction_properties
            .as_ref()
            .and_then(|properties| properties.get("lance.test_property"))
            .map(String::as_str),
        Some("preserve-me")
    );
    check_marker_specimen(
        persisted,
        &omnigraph_formats::catalog::insert_absence::FORMAT,
        omnigraph_formats::catalog::insert_absence::V1,
        "Insert bob, age 25, by keyed upsert into a table containing only alice, age 30.",
        "The persisted property key and value certify that the inserted id was absent in the parent.",
        super::has_insert_absence_certificate,
    );

    let history = reopened
        .delta()
        .with_begin_version(base_version)
        .with_end_version(committed_version)
        .build()
        .unwrap()
        .list_transactions()
        .await
        .unwrap();
    assert_eq!(history.len(), 1);
    assert!(super::has_insert_absence_certificate(&history[0]));
}

/// Every general keyed-write `Update` (here an upsert that UPDATES an existing
/// row, so it is not a pure insert and earns no `insert_absence`) carries the
/// durable no-by-source-delete marker, and it survives commit → reopen →
/// `list_transactions` (the exact read path the CDC candidate-pruning classifier
/// uses). This is the durable provenance that lets pruning trust a persisted
/// `Update` removed no rows; an external merge would carry no marker.
#[tokio::test]
async fn keyed_upsert_stamps_no_by_source_delete_marker_and_persists_it() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());
    let ds = TableStore::write_dataset(&uri, person_pk_batch(&[("alice", Some(30))]))
        .await
        .unwrap();
    let base_version = ds.version().version;

    let staged = store
        .stage_keyed_write(
            ds.clone(),
            "Person",
            person_pk_batch(&[("alice", Some(31))]),
            KeyedWriteSemantics::Upsert,
            SYSTEM_COLUMNS_V3,
            WriteBudget::default(),
        )
        .await
        .unwrap();
    assert!(
        super::has_no_by_source_delete_marker(&staged.transaction),
        "every keyed-write Update carries the no-by-source-delete marker"
    );
    assert!(
        !super::has_insert_absence_certificate(&staged.transaction),
        "an upsert that updates an existing row is not a pure insert, so no insert_absence"
    );

    let committed = store.commit_staged(Arc::new(ds), staged).await.unwrap();
    let committed_version = committed.version().version;
    let reopened = Dataset::open(&uri).await.unwrap();
    let persisted = reopened
        .read_transaction_by_version(committed_version)
        .await
        .unwrap()
        .expect("committed keyed upsert transaction");
    assert!(
        super::has_no_by_source_delete_marker(&persisted),
        "the marker must survive commit and reopen"
    );
    check_marker_specimen(
        persisted,
        &omnigraph_formats::catalog::no_by_source_delete::FORMAT,
        omnigraph_formats::catalog::no_by_source_delete::V1,
        "Update alice from age 30 to 31 by keyed upsert.",
        "The persisted property key and value identify a merge without a delete-by-source arm.",
        super::has_no_by_source_delete_marker,
    );

    let history = reopened
        .delta()
        .with_begin_version(base_version)
        .with_end_version(committed_version)
        .build()
        .unwrap()
        .list_transactions()
        .await
        .unwrap();
    assert_eq!(history.len(), 1);
    assert!(
        super::has_no_by_source_delete_marker(&history[0]),
        "list_transactions (the candidate-pruning read path) sees the marker"
    );
}

/// Issue #1248: with an id BTREE, an upsert whose rows are all new stages the
/// join-free absence-proven insert and one whose rows are all present stages a
/// known-present update; neither pays Lance's full-table merge join. A mixed
/// batch takes Lance's indexed merge route when the planner's lookup price
/// favors it (`mixed_upsert_route_follows_the_lookup_price`); a table without
/// the BTREE keeps the join.
#[tokio::test]
async fn upsert_skips_the_merge_join_when_the_id_btree_decides_its_rows_issue_1248() {
    use lance::index::DatasetIndexExt;
    use lance_index::IndexType;
    use lance_index::scalar::ScalarIndexParams;

    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());
    let mut ds = TableStore::write_dataset(
        &uri,
        person_pk_batch(&[("alice", Some(30)), ("bob", Some(25))]),
    )
    .await
    .unwrap();

    let upsert = |ds: Dataset, rows: &'static [(&'static str, Option<i32>)]| {
        let probes = MergeWriteProbes::default();
        let staged = with_merge_write_probes(
            probes.clone(),
            store.stage_keyed_write(
                ds,
                "Person",
                person_pk_batch(rows),
                KeyedWriteSemantics::Upsert,
                SYSTEM_COLUMNS_V3,
                WriteBudget::default(),
            ),
        );
        async move { (staged.await.unwrap(), probes) }
    };
    let routes = |probes: &MergeWriteProbes| {
        (
            probes.stage_merge_insert_calls(),
            probes.stage_fenced_insert_calls(),
            probes.stage_known_present_update_calls(),
        )
    };

    let (_, unindexed) = upsert(ds.clone(), &[("carol", Some(40))]).await;
    assert_eq!(
        routes(&unindexed),
        (1, 0, 0),
        "without the BTREE the probe would read every id, so the join stays"
    );

    ds.create_index_builder(
        &[SYSTEM_COLUMNS_V3.id],
        IndexType::BTree,
        &ScalarIndexParams::default(),
    )
    .name("id_idx".to_string())
    .await
    .unwrap();

    let (staged, all_new) = upsert(ds.clone(), &[("carol", Some(40))]).await;
    assert_eq!(routes(&all_new), (0, 1, 0), "all new: the fenced insert");
    assert!(
        super::has_insert_absence_certificate(&staged.transaction),
        "the all-new upsert carries the absence certificate"
    );

    let (_, all_present) = upsert(ds.clone(), &[("alice", Some(31)), ("bob", Some(26))]).await;
    assert_eq!(
        routes(&all_present),
        (0, 0, 1),
        "all present: the known-present update"
    );

    let (_, mixed) = upsert(ds.clone(), &[("alice", Some(32)), ("dave", Some(50))]).await;
    assert_eq!(
        routes(&mixed),
        (1, 0, 0),
        "a mixed batch is one merge-insert"
    );
    assert_eq!(
        mixed.stage_indexed_merge_insert_calls(),
        0,
        "a table this small prices the join below the per-key index reads"
    );
    assert_eq!(
        unindexed.stage_indexed_merge_insert_calls(),
        0,
        "without the BTREE the join stays"
    );
}

/// Issue #1248: Lance's indexed merge route scans each fragment the id BTREE
/// leaves uncovered for every source column, so an all-present upsert takes
/// it only while that tail's recorded data files fit
/// `KNOWN_PRESENT_TAIL_MAX_BYTES`. A wide tail keeps the id join, whose read
/// does not grow with the row width; a narrow tail of the same fragment count
/// still switches.
#[tokio::test]
async fn all_present_upsert_keeps_the_join_over_a_wide_uncovered_tail_issue_1248() {
    use lance::index::DatasetIndexExt;
    use lance_index::IndexType;
    use lance_index::scalar::ScalarIndexParams;

    let dir = tempfile::tempdir().unwrap();
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());
    // Two covered fragments, then one uncovered fragment of `tail` rows.
    let table = |name: &'static str, tail: Vec<String>| {
        let uri = format!("{}/{name}.lance", dir.path().to_str().unwrap());
        async move {
            let mut seed = vec![
                ("alice".to_string(), Some(30)),
                ("bob".to_string(), Some(25)),
            ];
            seed.extend(filler_rows(8_200));
            let ds = TableStore::write_dataset(&uri, person_rows(&seed))
                .await
                .unwrap();
            let mut ds = TableStore::append_or_create_batch(
                &uri,
                Some(ds),
                person_pk_batch(&[("erin", Some(20))]),
            )
            .await
            .unwrap();
            ds.create_index_builder(
                &[SYSTEM_COLUMNS_V3.id],
                IndexType::BTree,
                &ScalarIndexParams::default(),
            )
            .name("id_idx".to_string())
            .await
            .unwrap();
            let ds = Dataset::open(&uri).await.unwrap();
            let rows: Vec<(&str, Option<i32>)> =
                tail.iter().map(|id| (id.as_str(), Some(1))).collect();
            TableStore::append_or_create_batch(&uri, Some(ds), person_pk_batch(&rows))
                .await
                .unwrap()
        }
    };
    let route = |ds: Dataset| {
        let probes = MergeWriteProbes::default();
        let staged = with_merge_write_probes(
            probes.clone(),
            store.stage_keyed_write(
                ds,
                "Person",
                person_pk_batch(&[("alice", Some(31))]),
                KeyedWriteSemantics::Upsert,
                SYSTEM_COLUMNS_V3,
                WriteBudget::default(),
            ),
        );
        async move {
            staged.await.unwrap();
            (
                probes.stage_merge_insert_calls(),
                probes.stage_fenced_insert_calls(),
                probes.stage_known_present_update_calls(),
            )
        }
    };
    // Ids of pseudo-random hex, so the data files stay above the budget
    // after Lance compresses them.
    let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
    let wide: Vec<String> = (0..3_000)
        .map(|row| {
            let mut id = format!("wide-{row}-");
            while id.len() < 1_024 {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                id.push_str(&format!("{seed:016x}"));
            }
            id
        })
        .collect();

    let narrow = table("narrow", vec!["frank".to_string()]).await;
    let narrow_for_mixed = narrow.clone();
    let tail = crate::dataset_index::key_column_uncovered_tail(&narrow, SYSTEM_COLUMNS_V3.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(tail.fragments, 1);
    assert!(tail.data_file_bytes.unwrap() <= super::KNOWN_PRESENT_TAIL_MAX_BYTES);
    assert_eq!(
        route(narrow).await,
        (0, 0, 1),
        "a narrow tail: the known-present update"
    );

    let mixed_route = |ds: Dataset| {
        let probes = MergeWriteProbes::default();
        let staged = with_merge_write_probes(
            probes.clone(),
            store.stage_keyed_write(
                ds,
                "Person",
                person_pk_batch(&[("alice", Some(31)), ("zed", Some(1))]),
                KeyedWriteSemantics::Upsert,
                SYSTEM_COLUMNS_V3,
                WriteBudget::default(),
            ),
        );
        async move {
            staged.await.unwrap();
            (
                probes.stage_merge_insert_calls(),
                probes.stage_indexed_merge_insert_calls(),
            )
        }
    };
    assert_eq!(
        mixed_route(narrow_for_mixed).await,
        (1, 1),
        "a mixed batch over a narrow tail: the indexed merge"
    );

    let wide = table("wide", wide).await;
    assert_eq!(
        mixed_route(wide.clone()).await,
        (1, 0),
        "a mixed batch over a tail above the byte budget keeps the join"
    );
    let tail = crate::dataset_index::key_column_uncovered_tail(&wide, SYSTEM_COLUMNS_V3.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(tail.fragments, 1);
    assert!(
        tail.data_file_bytes.unwrap() > super::KNOWN_PRESENT_TAIL_MAX_BYTES,
        "the wide tail holds {:?} bytes",
        tail.data_file_bytes
    );
    assert_eq!(
        route(wide).await,
        (1, 0, 0),
        "a tail above the byte budget keeps the join"
    );
}

/// `count` filler rows `fill-<i>`, to give a table the size the lookup price
/// needs before it favors the id index.
fn filler_rows(count: usize) -> Vec<(String, Option<i32>)> {
    (0..count)
        .map(|i| (format!("fill-{i:05}"), Some(1)))
        .collect()
}

fn person_rows(rows: &[(String, Option<i32>)]) -> RecordBatch {
    let borrowed: Vec<(&str, Option<i32>)> =
        rows.iter().map(|(id, age)| (id.as_str(), *age)).collect();
    person_pk_batch(&borrowed)
}

/// A mixed upsert takes the id index exactly when the planner's lookup price
/// says per-key page reads beat the join: its keys times the BTREE page's
/// rows below the table's rows. Two keys over 8,193 rows go indexed, over
/// 8,192 rows they join; the transaction carries the inserted-key filter
/// either way.
#[tokio::test]
async fn mixed_upsert_route_follows_the_lookup_price() {
    use lance::index::DatasetIndexExt;
    use lance_index::IndexType;
    use lance_index::scalar::ScalarIndexParams;

    let dir = tempfile::tempdir().unwrap();
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());
    for (table_rows, indexed) in [(8_192usize, false), (8_193, true), (20_000, true)] {
        let uri = format!("{}/price_{table_rows}.lance", dir.path().to_str().unwrap());
        let mut rows = vec![("alice".to_string(), Some(30))];
        rows.extend(filler_rows(table_rows - 1));
        let mut ds = TableStore::write_dataset(&uri, person_rows(&rows))
            .await
            .unwrap();
        assert_eq!(ds.count_rows(None).await.unwrap(), table_rows);
        ds.create_index_builder(
            &[SYSTEM_COLUMNS_V3.id],
            IndexType::BTree,
            &ScalarIndexParams::default(),
        )
        .name("id_idx".to_string())
        .await
        .unwrap();
        let ds = Dataset::open(&uri).await.unwrap();
        let probes = MergeWriteProbes::default();
        let staged = with_merge_write_probes(
            probes.clone(),
            store.stage_keyed_write(
                ds,
                "Person",
                person_pk_batch(&[("alice", Some(31)), ("dave", Some(2))]),
                KeyedWriteSemantics::Upsert,
                SYSTEM_COLUMNS_V3,
                WriteBudget::default(),
            ),
        )
        .await
        .unwrap();
        assert_eq!(probes.stage_merge_insert_calls(), 1, "{table_rows} rows");
        assert_eq!(
            probes.stage_indexed_merge_insert_calls(),
            u64::from(indexed),
            "2 keys over {table_rows} rows"
        );
        assert!(
            matches!(
                &staged.transaction.operation,
                Operation::Update {
                    inserted_rows_filter: Some(_),
                    ..
                }
            ),
            "{table_rows} rows: the route still carries the inserted-key filter"
        );
    }
}

/// Two writers that stage a mixed upsert from one base through the indexed
/// merge route and insert the same new key must conflict at commit, and two
/// that insert different keys must both commit. The indexed route's
/// inserted-key filter is what Lance's conflict check reads, so a route that
/// dropped it would let the second writer overwrite the first's insert.
#[tokio::test]
async fn indexed_mixed_upserts_inserting_the_same_key_conflict_at_commit() {
    use lance::index::DatasetIndexExt;
    use lance_index::IndexType;
    use lance_index::scalar::ScalarIndexParams;

    let dir = tempfile::tempdir().unwrap();
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());
    for (case, second_new_key, second_commits) in [
        ("same key", "dave", false),
        ("disjoint keys", "frank", true),
    ] {
        let uri = format!(
            "{}/{}.lance",
            dir.path().to_str().unwrap(),
            case.replace(' ', "_")
        );
        // Two fragments, fully covered by the id BTREE, so each writer's
        // present row lives in a different fragment and only the inserted key
        // can make them conflict.
        let mut first = vec![("alice".to_string(), Some(30))];
        first.extend(filler_rows(8_200));
        let ds = TableStore::write_dataset(&uri, person_rows(&first))
            .await
            .unwrap();
        let mut ds = TableStore::append_or_create_batch(
            &uri,
            Some(ds),
            person_pk_batch(&[("erin", Some(20))]),
        )
        .await
        .unwrap();
        ds.create_index_builder(
            &[SYSTEM_COLUMNS_V3.id],
            IndexType::BTree,
            &ScalarIndexParams::default(),
        )
        .name("id_idx".to_string())
        .await
        .unwrap();
        let ds = Dataset::open(&uri).await.unwrap();

        let stage = |rows: &'static [(&'static str, Option<i32>)]| {
            let probes = MergeWriteProbes::default();
            let staged = with_merge_write_probes(
                probes.clone(),
                store.stage_keyed_write(
                    ds.clone(),
                    "Person",
                    person_pk_batch(rows),
                    KeyedWriteSemantics::Upsert,
                    SYSTEM_COLUMNS_V3,
                    WriteBudget::default(),
                ),
            );
            async move {
                let staged = staged.await.unwrap();
                assert_eq!(probes.stage_indexed_merge_insert_calls(), 1, "{case}");
                staged
            }
        };
        let first = stage(&[("alice", Some(31)), ("dave", Some(1))]).await;
        let second = match second_new_key {
            "dave" => stage(&[("erin", Some(21)), ("dave", Some(2))]).await,
            _ => stage(&[("erin", Some(21)), ("frank", Some(2))]).await,
        };
        store
            .commit_staged(Arc::new(ds.clone()), first)
            .await
            .unwrap();
        let outcome = store.commit_staged(Arc::new(ds.clone()), second).await;
        assert_eq!(
            outcome.is_ok(),
            second_commits,
            "{case}: second writer outcome was {:?}",
            outcome.as_ref().err()
        );
    }
}

/// Issue #1225: Lance plans the upsert probe's `IN` list once per fragment
/// the id BTREE leaves uncovered, so the probe runs only while those copies
/// hold at most one keyed batch of ids. One id past that edge keeps the join.
#[tokio::test]
async fn upsert_probe_runs_only_while_its_in_list_copies_fit_one_keyed_batch_issue_1225() {
    use lance::index::DatasetIndexExt;
    use lance_index::IndexType;
    use lance_index::scalar::ScalarIndexParams;

    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());
    let mut ds = TableStore::write_dataset(&uri, person_pk_batch(&[("alice", Some(30))]))
        .await
        .unwrap();
    ds.create_index_builder(
        &[SYSTEM_COLUMNS_V3.id],
        IndexType::BTree,
        &ScalarIndexParams::default(),
    )
    .name("id_idx".to_string())
    .await
    .unwrap();
    let ds = Dataset::open(&uri).await.unwrap();
    let ds = TableStore::append_or_create_batch(&uri, Some(ds), person_pk_batch(&[("x1", None)]))
        .await
        .unwrap();
    let ds = TableStore::append_or_create_batch(&uri, Some(ds), person_pk_batch(&[("x2", None)]))
        .await
        .unwrap();
    let uncovered = crate::dataset_index::key_column_uncovered_tail(&ds, SYSTEM_COLUMNS_V3.id)
        .await
        .unwrap()
        .unwrap()
        .fragments;
    assert_eq!(uncovered, 2);

    let route = |count: usize| {
        let ids: Vec<String> = (0..count).map(|row| format!("new-{row}")).collect();
        let probes = MergeWriteProbes::default();
        let ds = ds.clone();
        let store = &store;
        async move {
            let rows: Vec<(&str, Option<i32>)> = ids.iter().map(|id| (id.as_str(), None)).collect();
            with_merge_write_probes(
                probes.clone(),
                store.stage_keyed_write(
                    ds,
                    "Person",
                    person_pk_batch(&rows),
                    KeyedWriteSemantics::Upsert,
                    SYSTEM_COLUMNS_V3,
                    WriteBudget::default(),
                ),
            )
            .await
            .unwrap();
            (
                probes.stage_merge_insert_calls(),
                probes.stage_fenced_insert_calls(),
                probes.stage_known_present_update_calls(),
            )
        }
    };
    let edge = KEYED_WRITE_MAX_ROWS / uncovered;
    assert_eq!(
        route(edge).await,
        (0, 1, 0),
        "at the edge the probe runs and the new rows take the fenced insert"
    );
    assert_eq!(
        route(edge + 1).await,
        (1, 0, 0),
        "one id past the edge skips the probe and keeps the join"
    );
}

#[tokio::test]
async fn keyed_strict_insert_preflights_typed_conflict_without_changing_mode_issue_1261() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());
    let ds = TableStore::write_dataset(&uri, person_pk_batch(&[("alice", Some(30))]))
        .await
        .unwrap();
    let base_version = ds.version().version;

    let error = store
        .stage_keyed_write(
            ds.clone(),
            "Person",
            person_pk_batch(&[("alice", Some(99))]),
            KeyedWriteSemantics::StrictInsert,
            SYSTEM_COLUMNS_V3,
            WriteBudget::default(),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        OmniError::KeyConflict {
            type_key,
            entity_id
        }
            if type_key == "Person" && entity_id.as_deref() == Some("alice")
    ));
    assert_eq!(
        Dataset::open(&uri).await.unwrap().version().version,
        base_version
    );

    // A fresh strict key still stages the filter-bearing Update transaction;
    // strict semantics are not implemented as a preflight-only shortcut.
    let probes = MergeWriteProbes::default();
    let staged = with_merge_write_probes(
        probes.clone(),
        store.stage_keyed_write(
            ds.clone(),
            "Person",
            person_pk_batch(&[("bob", Some(25))]),
            KeyedWriteSemantics::StrictInsert,
            SYSTEM_COLUMNS_V3,
            WriteBudget::default(),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        probes.strict_insert_preflight_calls(),
        1,
        "general strict insert must exact-probe the pinned target once"
    );
    assert_eq!(
        probes.stage_fenced_insert_calls(),
        1,
        "absence-proven strict insert must stage one join-free fenced insert"
    );
    assert_eq!(
        probes.stage_merge_insert_calls(),
        0,
        "absence-proven strict insert must not pay a redundant target merge join"
    );
    assert!(
        super::has_insert_absence_certificate(&staged.transaction),
        "verified general strict insert must carry the durable absence certificate"
    );
    assert_eq!(
        staged_key_filter(&staged).field_ids,
        vec![ds.schema().field(SYSTEM_COLUMNS_V3.id).unwrap().id]
    );
    let committed = store.commit_staged(Arc::new(ds), staged).await.unwrap();
    let persisted = committed
        .read_transaction()
        .await
        .unwrap()
        .expect("committed strict-insert transaction");
    assert!(
        super::has_insert_absence_certificate(&persisted),
        "strict-insert certificate must survive Lance transaction serialization"
    );
    assert_eq!(
        collect_ids(&store.scan_batches(&committed).await.unwrap()),
        vec!["alice", "bob"]
    );

    // Strict insertion has no merge-insert route (#1261): the merge-insert
    // stager refuses it before handing anything to Lance.
    let batch = person_pk_batch(&[("carol", Some(41))]);
    let schema = batch.schema();
    let reader = arrow_array::RecordBatchIterator::new([Ok(batch)], schema);
    let stream = lance_datafusion::utils::reader_to_stream(Box::new(reader));
    let probes = MergeWriteProbes::default();
    let error = with_merge_write_probes(
        probes.clone(),
        store.stage_keyed_write_from_stream(
            committed.clone(),
            stream,
            1,
            KeyedWriteSemantics::StrictInsert,
            false,
            committed.schema().field(SYSTEM_COLUMNS_V3.id).unwrap().id,
            SYSTEM_COLUMNS_V3,
            "issue_1261",
        ),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            error,
            OmniError::Manifest(ref manifest)
                if manifest.kind == crate::error::ManifestErrorKind::Internal
                    && manifest.message.contains("absence-proven insert writer")
        ),
        "strict insert must not stage through merge-insert, got {error:?}"
    );
    assert_eq!(probes.stage_merge_insert_calls(), 0);
}

#[tokio::test]
async fn proven_strict_insert_pins_update_shape_and_leaves_new_fragments_unindexed() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());
    let ds = TableStore::write_dataset(&uri, nested_person_pk_batch(&[("alice", 1)]))
        .await
        .unwrap();
    let staged_index = store
        .stage_create_indices(
            &ds,
            &[IndexBuildSpec::BTree {
                column: SYSTEM_COLUMNS_V3.id.to_string(),
                name: None,
            }],
            &crate::table_store::MaintenanceBudget::default(),
        )
        .await
        .unwrap();
    let ds = store
        .commit_staged(Arc::new(ds), staged_index)
        .await
        .unwrap();
    assert!(
        !crate::dataset_index::has_unindexed_fragments(&ds)
            .await
            .unwrap()
    );

    let expected_field_ids = ds
        .schema()
        .fields_pre_order()
        .map(|field| field.id as u32)
        .collect::<Vec<_>>();
    assert!(
        expected_field_ids.len() > 2,
        "fixture must include nested field ids, not only top-level columns"
    );
    let staged = store
        .stage_proven_strict_insert(
            ds.clone(),
            ProvenInsertChunk::from_verified_history(
                &SnapshotHandle::new(ds.clone()),
                "Person",
                nested_person_pk_batch(&[("bob", 2)]),
                0,
            )
            .unwrap(),
            SYSTEM_COLUMNS_V3,
            WriteBudget::default(),
        )
        .await
        .unwrap();
    assert!(
        super::has_insert_absence_certificate(&staged.transaction),
        "proven adapter must propagate the absence certificate"
    );
    assert!(
        staged.commit_metadata.affected_rows.is_some(),
        "the pin-coupled adapter mirrors Lance's pure-insert merge metadata"
    );
    match &staged.transaction.operation {
        Operation::Update {
            removed_fragment_ids,
            updated_fragments,
            new_fragments,
            fields_modified,
            compacted_sstables,
            mem_wal_dir_id,
            fields_for_preserving_frag_bitmap,
            update_mode,
            inserted_rows_filter,
            updated_fragment_offsets,
        } => {
            assert!(removed_fragment_ids.is_empty());
            assert!(updated_fragments.is_empty());
            assert!(!new_fragments.is_empty());
            assert!(fields_modified.is_empty());
            assert!(compacted_sstables.is_empty());
            assert!(mem_wal_dir_id.is_none());
            assert_eq!(fields_for_preserving_frag_bitmap, &expected_field_ids);
            assert_eq!(
                update_mode,
                &Some(lance::dataset::transaction::UpdateMode::RewriteRows)
            );
            assert_eq!(
                inserted_rows_filter.as_ref().unwrap().field_ids,
                vec![ds.schema().field(SYSTEM_COLUMNS_V3.id).unwrap().id]
            );
            assert!(updated_fragment_offsets.is_none());
        }
        other => panic!("expected filter-bearing insert-only Update, got {other:?}"),
    }

    let committed = store.commit_staged(Arc::new(ds), staged).await.unwrap();
    let persisted = committed
        .read_transaction()
        .await
        .unwrap()
        .expect("committed transaction file");
    assert!(
        super::has_insert_absence_certificate(&persisted),
        "proven absence certificate must survive transaction serialization"
    );
    assert_eq!(
        super::certified_insert_absence_rows(
            &persisted,
            persisted.read_version,
            committed.schema().field(SYSTEM_COLUMNS_V3.id).unwrap().id,
            &expected_field_ids,
        ),
        Some(1),
        "a proven adapter output must itself be admissible as the next history-proof link"
    );
    match persisted.operation {
        Operation::Update {
            fields_for_preserving_frag_bitmap,
            inserted_rows_filter: Some(filter),
            update_mode,
            ..
        } => {
            assert_eq!(fields_for_preserving_frag_bitmap, expected_field_ids);
            assert_eq!(
                update_mode,
                Some(lance::dataset::transaction::UpdateMode::RewriteRows)
            );
            assert_eq!(
                filter.field_ids,
                vec![committed.schema().field(SYSTEM_COLUMNS_V3.id).unwrap().id]
            );
        }
        other => panic!("persisted proven insert lost its Update/filter shape: {other:?}"),
    }
    assert!(
        crate::dataset_index::has_unindexed_fragments(&committed)
            .await
            .unwrap(),
        "the pre-existing BTREE must not claim the newly inserted fragment"
    );
    assert_eq!(
        TableStore::first_existing_id(&committed, &["bob".to_string()], SYSTEM_COLUMNS_V3)
            .await
            .unwrap(),
        Some("bob".to_string()),
        "indexed lookup must retain its uncovered-fragment correctness fallback"
    );
}

#[tokio::test]
async fn concurrent_proven_strict_inserts_of_same_key_land_exactly_one_effect() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());
    let base = TableStore::write_dataset(&uri, person_pk_batch(&[("alice", Some(30))]))
        .await
        .unwrap();

    let first = store
        .stage_proven_strict_insert(
            base.clone(),
            ProvenInsertChunk::from_verified_history(
                &SnapshotHandle::new(base.clone()),
                "Person",
                person_pk_batch(&[("bob", Some(25))]),
                0,
            )
            .unwrap(),
            SYSTEM_COLUMNS_V3,
            WriteBudget::default(),
        )
        .await
        .unwrap();
    let second = store
        .stage_proven_strict_insert(
            base.clone(),
            ProvenInsertChunk::from_verified_history(
                &SnapshotHandle::new(base.clone()),
                "Person",
                person_pk_batch(&[("bob", Some(26))]),
                1,
            )
            .unwrap(),
            SYSTEM_COLUMNS_V3,
            WriteBudget::default(),
        )
        .await
        .unwrap();

    store
        .commit_staged_exact(Arc::new(base.clone()), first)
        .await
        .unwrap();
    let error = store
        .commit_staged_exact(Arc::new(base), second)
        .await
        .unwrap_err();
    assert!(
        matches!(error, OmniError::RetryableCommitConflict(_)),
        "same-key filtered loser must fail loudly, got {error:?}"
    );

    let latest = Dataset::open(&uri).await.unwrap();
    let batches = store.scan_batches(&latest).await.unwrap();
    assert_eq!(collect_ids(&batches), vec!["alice", "bob"]);
    assert_eq!(collect_age_for_id(&batches, "bob"), Some(25));
}

#[tokio::test]
async fn proven_insert_chunk_rejects_target_version_reuse_before_staging() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());
    let base = TableStore::write_dataset(&uri, person_pk_batch(&[("alice", Some(30))]))
        .await
        .unwrap();
    let chunk = ProvenInsertChunk::from_verified_history(
        &SnapshotHandle::new(base.clone()),
        "Person",
        person_pk_batch(&[("bob", Some(25))]),
        7,
    )
    .unwrap();

    let advance = store
        .stage_keyed_write(
            base.clone(),
            "Person",
            person_pk_batch(&[("carol", Some(40))]),
            KeyedWriteSemantics::StrictInsert,
            SYSTEM_COLUMNS_V3,
            WriteBudget::default(),
        )
        .await
        .unwrap();
    let (advanced, _) = store
        .commit_staged_exact(Arc::new(base), advance)
        .await
        .unwrap();
    let version_before_rejection = advanced.version().version;

    let error = store
        .stage_proven_strict_insert(advanced, chunk, SYSTEM_COLUMNS_V3, WriteBudget::default())
        .await
        .unwrap_err();
    assert!(
        error.is_read_set_changed(),
        "a chunk bound to an older target version must fail closed, got {error:?}"
    );

    let latest = Dataset::open(&uri).await.unwrap();
    assert_eq!(latest.version().version, version_before_rejection);
    assert_eq!(
        collect_ids(&store.scan_batches(&latest).await.unwrap()),
        vec!["alice", "carol"]
    );
}

#[tokio::test]
async fn proven_insert_rejects_prepared_blob_descriptors_before_staging() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap();
    let target_uri = format!("{root}/target.lance");
    let source_uri = format!("{root}/source.lance");
    let store = TableStore::new(root, test_session());
    let target =
        TableStore::write_dataset(&target_uri, blob_person_pk_batch("alice", b"target-owned"))
            .await
            .unwrap();
    let source =
        TableStore::write_dataset(&source_uri, blob_person_pk_batch("bob", b"source-owned"))
            .await
            .unwrap();
    let prepared = store.scan_batches(&source).await.unwrap().remove(0);
    assert!(
        prepared
            .column_by_name("content")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap()
            .column_by_name("kind")
            .is_some(),
        "fixture must carry Lance's prepared blob-v2 descriptor shape"
    );
    let chunk = ProvenInsertChunk::from_verified_history(
        &SnapshotHandle::new(target.clone()),
        "Person",
        prepared,
        0,
    )
    .unwrap();
    let version_before_rejection = target.version().version;

    let error = store
        .stage_proven_strict_insert(target, chunk, SYSTEM_COLUMNS_V3, WriteBudget::default())
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            OmniError::Manifest(ref manifest)
                if manifest.kind == crate::error::ManifestErrorKind::BadRequest
                    && manifest
                        .message
                        .contains("prepared storage descriptors are not accepted")
        ),
        "prepared source descriptors must fail with typed bad-request admission before fragment staging, got {error:?}"
    );

    let latest = Dataset::open(&target_uri).await.unwrap();
    assert_eq!(latest.version().version, version_before_rejection);
    assert_eq!(
        collect_ids(&store.scan_batches(&latest).await.unwrap()),
        vec!["alice"]
    );
}

#[tokio::test]
async fn proven_and_general_strict_same_key_conflict_in_both_commit_orders() {
    let settings = omnigraph_compiler::settings::SessionSettings::default()
        .with("write_max_bytes", "4093")
        .unwrap();
    let budget = WriteBudget::from_settings(&settings);
    for proven_commits_first in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
        let store = TableStore::new(dir.path().to_str().unwrap(), test_session());
        let base = TableStore::write_dataset(&uri, person_pk_batch(&[("alice", Some(30))]))
            .await
            .unwrap();
        let proven = store
            .stage_proven_strict_insert(
                base.clone(),
                ProvenInsertChunk::from_verified_history(
                    &SnapshotHandle::new(base.clone()),
                    "Person",
                    person_pk_batch(&[("bob", Some(25))]),
                    0,
                )
                .unwrap(),
                SYSTEM_COLUMNS_V3,
                budget,
            )
            .await
            .unwrap();
        let general = store
            .stage_keyed_write(
                base.clone(),
                "Person",
                person_pk_batch(&[("bob", Some(26))]),
                KeyedWriteSemantics::StrictInsert,
                SYSTEM_COLUMNS_V3,
                budget,
            )
            .await
            .unwrap();
        let (winner, loser, expected_age) = if proven_commits_first {
            (proven, general, 25)
        } else {
            (general, proven, 26)
        };

        store
            .commit_staged_exact(Arc::new(base.clone()), winner)
            .await
            .unwrap();
        let error = store
            .commit_staged_exact(Arc::new(base), loser)
            .await
            .unwrap_err();
        assert!(
            matches!(error, OmniError::RetryableCommitConflict(_)),
            "mixed filtered loser must fail loudly (proven first: {proven_commits_first}), got {error:?}"
        );

        let latest = Dataset::open(&uri).await.unwrap();
        let batches = store.scan_batches(&latest).await.unwrap();
        assert_eq!(collect_ids(&batches), vec!["alice", "bob"]);
        assert_eq!(collect_age_for_id(&batches, "bob"), Some(expected_age));
    }
}

#[test]
fn keyed_batch_validation_requires_non_null_utf8_unique_physical_ids() {
    let dir = tempfile::tempdir().unwrap();
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());

    let duplicate = person_pk_batch(&[("alice", Some(30)), ("alice", Some(31))]);
    let duplicate_error = store
        .validate_keyed_write_batch("node:Person", &duplicate, SYSTEM_COLUMNS_V3)
        .unwrap_err();
    assert!(matches!(
        duplicate_error,
        OmniError::KeyConflict {
            type_key,
            entity_id
        }
            if type_key == "node:Person" && entity_id.as_deref() == Some("alice")
    ));

    let nullable_schema = Arc::new(Schema::new(vec![
        Field::new(SYSTEM_COLUMNS_V3.id, DataType::Utf8, true),
        Field::new("age", DataType::Int32, true),
    ]));
    let null_id = RecordBatch::try_new(
        nullable_schema,
        vec![
            Arc::new(StringArray::from(vec![None::<&str>])),
            Arc::new(Int32Array::from(vec![Some(30)])),
        ],
    )
    .unwrap();
    assert!(
        store
            .validate_keyed_write_batch("node:Person", &null_id, SYSTEM_COLUMNS_V3)
            .unwrap_err()
            .to_string()
            .contains("null '__id'")
    );

    let non_utf8_schema = Arc::new(Schema::new(vec![
        Field::new(SYSTEM_COLUMNS_V3.id, DataType::Int32, false),
        Field::new("age", DataType::Int32, true),
    ]));
    let non_utf8 = RecordBatch::try_new(
        non_utf8_schema,
        vec![
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![Some(30)])),
        ],
    )
    .unwrap();
    assert!(
        store
            .validate_keyed_write_batch("node:Person", &non_utf8, SYSTEM_COLUMNS_V3)
            .unwrap_err()
            .to_string()
            .contains("not Utf8")
    );
}

#[tokio::test]
async fn keyed_write_rejects_missing_or_non_id_primary_key() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap();
    let store = TableStore::new(root, test_session());

    let missing_uri = format!("{root}/missing-pk.lance");
    let missing = TableStore::write_dataset(&missing_uri, person_batch(&[("alice", Some(30))]))
        .await
        .unwrap();
    let missing_error = store
        .stage_keyed_write(
            missing,
            "Person",
            person_batch(&[("bob", Some(25))]),
            KeyedWriteSemantics::Upsert,
            SYSTEM_COLUMNS_V3,
            WriteBudget::default(),
        )
        .await
        .unwrap_err();
    assert!(missing_error.to_string().contains("exactly ['__id']"));

    let wrong_schema = Arc::new(Schema::new(vec![
        Field::new(SYSTEM_COLUMNS_V3.id, DataType::Utf8, false),
        Field::new("age", DataType::Int32, false).with_metadata(
            [(LANCE_UNENFORCED_PRIMARY_KEY.to_string(), "true".to_string())]
                .into_iter()
                .collect(),
        ),
    ]));
    let wrong_batch = RecordBatch::try_new(
        wrong_schema,
        vec![
            Arc::new(StringArray::from(vec!["alice"])),
            Arc::new(Int32Array::from(vec![Some(30)])),
        ],
    )
    .unwrap();
    let wrong_uri = format!("{root}/wrong-pk.lance");
    let wrong = TableStore::write_dataset(&wrong_uri, wrong_batch.clone())
        .await
        .unwrap();
    let wrong_error = store
        .stage_keyed_write(
            wrong,
            "Person",
            wrong_batch,
            KeyedWriteSemantics::Upsert,
            SYSTEM_COLUMNS_V3,
            WriteBudget::default(),
        )
        .await
        .unwrap_err();
    assert!(wrong_error.to_string().contains("got [\"age\"]"));
}

#[test]
fn proven_insert_delta_scan_never_enables_strict_batch_size() {
    let source = include_str!("../table_store.rs");
    let body = source
        .split_once("pub async fn scan_proven_insert_delta_bounded(")
        .unwrap()
        .1
        .split_once("pub async fn commit_staged(")
        .unwrap()
        .0;
    assert!(
        !body.contains(".strict_batch_size("),
        "strict row coalescing can return retained-parent slices; the bounded normalizer owns this boundary"
    );
}

#[tokio::test]
async fn write_max_bytes_proven_insert_compacts_a_single_retained_row() {
    let schema = person_pk_schema();
    let parent = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec![
                "small".to_string(),
                "x".repeat(5000),
            ])),
            Arc::new(Int32Array::from(vec![Some(1), Some(2)])),
        ],
    )
    .unwrap();
    let slice = parent.slice(0, 1);
    let settings = omnigraph_compiler::settings::SessionSettings::default()
        .with("write_max_bytes", "4093")
        .unwrap();
    let budget = WriteBudget::from_settings(&settings);
    let retained = slice.get_array_memory_size() as u64;
    assert!(retained > budget.bytes() && retained <= 2 * budget.bytes());
    let reader = arrow_array::RecordBatchIterator::new([Ok(slice)], schema.clone());
    let raw = lance_datafusion::utils::reader_to_stream(Box::new(reader));
    let output: Vec<_> =
        super::bounded_proven_insert_stream(schema, raw, "Person".to_string(), budget)
            .try_collect()
            .await
            .unwrap();
    assert_eq!(output.len(), 1);
    assert_eq!(output[0].num_rows(), 1);
    assert!(super::write_batch_bytes(&output[0]).unwrap().rows <= budget.bytes());
}

#[tokio::test]
async fn proven_insert_boundary_normalizer_coalesces_safe_small_batches() {
    let schema = person_pk_schema();
    let batches = (0..10)
        .map(|row| {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(StringArray::from(vec![format!("p{row}")])),
                    Arc::new(Int32Array::from(vec![Some(row)])),
                ],
            )
            .unwrap();
            Ok(batch)
        })
        .collect::<Vec<_>>();
    let reader = arrow_array::RecordBatchIterator::new(batches, schema.clone());
    let raw = lance_datafusion::utils::reader_to_stream(Box::new(reader));
    let output: Vec<RecordBatch> = super::bounded_proven_insert_stream(
        schema,
        raw,
        "Person".to_string(),
        WriteBudget::default(),
    )
    .try_collect()
    .await
    .unwrap();
    assert_eq!(output.len(), 1);
    assert_eq!(output[0].num_rows(), 10);
    assert!(u64::try_from(output[0].get_array_memory_size()).unwrap() <= KEYED_WRITE_MAX_BYTES);
}

#[tokio::test]
async fn proven_insert_boundary_normalizer_splits_retained_parent_lazily() {
    let schema = person_pk_schema();
    let valid_rows = KEYED_WRITE_MAX_ROWS * 3;
    let mut ids = (0..valid_rows)
        .map(|row| format!("p{row}"))
        .collect::<Vec<_>>();
    ids.push("x".repeat(usize::try_from(KEYED_WRITE_MAX_BYTES).unwrap() + 1));
    let parent = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(ids)),
            Arc::new(Int32Array::from(vec![Some(0); valid_rows + 1])),
        ],
    )
    .unwrap();
    assert!(
        u64::try_from(parent.get_array_memory_size()).unwrap() > KEYED_WRITE_MAX_BYTES,
        "fixture must retain more than one transaction's byte ceiling"
    );
    let parent_values = parent
        .column_by_name(SYSTEM_COLUMNS_V3.id)
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .value_data()
        .as_ptr();

    let reader = arrow_array::RecordBatchIterator::new([Ok(parent)], schema.clone());
    let raw = lance_datafusion::utils::reader_to_stream(Box::new(reader));
    let mut output = super::bounded_proven_insert_stream(
        schema,
        raw,
        "Person".to_string(),
        WriteBudget::default(),
    );

    for _ in 0..3 {
        let batch = output
            .try_next()
            .await
            .unwrap()
            .expect("valid prefix must be yielded before the late oversized row");
        assert_eq!(batch.num_rows(), KEYED_WRITE_MAX_ROWS);
        assert!(u64::try_from(batch.get_array_memory_size()).unwrap() <= KEYED_WRITE_MAX_BYTES);
        let values = batch
            .column_by_name(SYSTEM_COLUMNS_V3.id)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value_data();
        assert_ne!(
            values.as_ptr(),
            parent_values,
            "each yielded split must own compact buffers instead of retaining the wide parent"
        );
    }

    let error = output
        .try_next()
        .await
        .expect_err("one over-wide row must fail at its own lazy boundary");
    assert!(
        error
            .to_string()
            .contains("proven insert delta bytes for Person"),
        "unexpected late-row error: {error}"
    );
}

#[tokio::test]
async fn count_rows_with_staged_matches_scan() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());

    let ds = TableStore::write_dataset(&uri, person_batch(&[("alice", Some(30))]))
        .await
        .unwrap();
    let staged = store
        .stage_append(
            &ds,
            person_batch(&[("bob", Some(25)), ("carol", Some(40))]),
            &[],
        )
        .await
        .unwrap();

    let count = store
        .count_rows_with_staged(&ds, std::slice::from_ref(&staged), None)
        .await
        .unwrap();
    assert_eq!(count, 3);
}

/// `scan_with_pending` must reject a call where `key_column` is
/// requested but the projection omits that column. Without the
/// up-front check, the helper silently degraded to union semantics —
/// letting a chained-update bug slip through unnoticed. This test
/// verifies the contract is enforced at the API boundary.
#[tokio::test]
async fn scan_with_pending_rejects_key_column_missing_from_projection() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());

    let schema = Arc::new(Schema::new(vec![
        Field::new(SYSTEM_COLUMNS_V3.id, DataType::Utf8, false),
        Field::new("note", DataType::Utf8, true),
    ]));
    let seed = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["a", "b"])) as _,
            Arc::new(StringArray::from(vec![Some("seed-a"), Some("seed-b")])) as _,
        ],
    )
    .unwrap();
    let ds = TableStore::write_dataset(&uri, seed).await.unwrap();

    let pending = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["a"])) as _,
            Arc::new(StringArray::from(vec![Some("pending-a")])) as _,
        ],
    )
    .unwrap();

    // The projection omits the key column.
    // Pre-fix this silently disabled merge-shadowing and returned both
    // committed "a" and pending "a" rows. Now it must error.
    let err = store
        .scan_with_pending(
            &ds,
            std::slice::from_ref(&pending),
            None,
            Some(&["note"]),
            PendingFilter::Predicate(lit(true)),
            SYSTEM_COLUMNS_V3.id,
            PendingScanBudget::new(
                "test:people",
                PendingUsage::default(),
                WriteBudget::default(),
            ),
        )
        .await
        .expect_err("scan_with_pending must reject merge-shadow with missing key in projection");
    let msg = err.to_string();
    assert!(
        msg.contains("key_column '__id'") && msg.contains("must appear in projection"),
        "unexpected error: {msg}"
    );

    // Good call: projection includes the key column. Shadow works before
    // resource accounting: with 8,190 prior rows, pending 'a' + committed 'b'
    // exactly fill the cap. Charging shadowed committed 'a' would falsely
    // reject this call as row 8,193.
    let batches = store
        .scan_with_pending(
            &ds,
            std::slice::from_ref(&pending),
            None,
            Some(&[SYSTEM_COLUMNS_V3.id, "note"]),
            PendingFilter::Predicate(lit(true)),
            SYSTEM_COLUMNS_V3.id,
            PendingScanBudget::new(
                "test:people",
                PendingUsage {
                    rows: 8190,
                    ..PendingUsage::default()
                },
                WriteBudget::default(),
            ),
        )
        .await
        .expect("projection containing key_column must succeed");
    assert_eq!(
        collect_ids(&batches),
        vec!["a", "b"],
        "merge-shadow should drop committed 'a' and surface pending 'a' + committed 'b'"
    );

    // Both retained sides consume the same budget. One fewer remaining slot
    // admits pending 'a' but rejects committed 'b' with the typed one-over
    // count; the shadowed committed 'a' still does not count.
    let err = store
        .scan_with_pending(
            &ds,
            std::slice::from_ref(&pending),
            None,
            Some(&[SYSTEM_COLUMNS_V3.id, "note"]),
            PendingFilter::Predicate(lit(true)),
            SYSTEM_COLUMNS_V3.id,
            PendingScanBudget::new(
                "test:people",
                PendingUsage {
                    rows: 8191,
                    ..PendingUsage::default()
                },
                WriteBudget::default(),
            ),
        )
        .await
        .expect_err("pending + unshadowed committed output must share the row budget");
    assert!(matches!(
        err,
        OmniError::ResourceLimitExceeded {
            ref resource,
            limit: 8192,
            actual: 8193,
        } if resource == "keyed entities for test:people"
    ));
}

/// Two `stage_append` calls on the same dataset must produce
/// non-overlapping `_rowid` ranges. Without `prior_stages` threading,
/// both calls would assign IDs starting from `ds.manifest.next_row_id`,
/// producing overlapping ranges that break read paths consulting the
/// row-ID index (prefilter, vector search). With the slice threaded
/// through, the second call offsets by the first call's row count.
///
/// This pins the test-only append primitive's provisional identity. Production
/// mutations combine pending inserts before staging a keyed table write.
#[tokio::test]
async fn chained_stage_appends_have_distinct_row_ids() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());

    let ds = TableStore::write_dataset(&uri, person_batch(&[("seed", Some(0))]))
        .await
        .unwrap();

    let s1 = store
        .stage_append(&ds, person_batch(&[("alice", Some(30))]), &[])
        .await
        .unwrap();
    let s2 = store
        .stage_append(
            &ds,
            person_batch(&[("bob", Some(25))]),
            std::slice::from_ref(&s1),
        )
        .await
        .unwrap();

    // Scan with row IDs requested. If s1 and s2 had overlapping _rowid
    // ranges, Lance's scanner would conflict (or surface duplicates) on
    // the combined fragment list.
    let staged = vec![s1, s2];
    let batches = store
        .scan_with_staged(&ds, &staged, None, None)
        .await
        .unwrap();
    let ids = collect_ids(&batches);
    assert_eq!(ids, vec!["alice", "bob", "seed"]);

    // Project _rowid explicitly and assert all rows have distinct IDs.
    let mut scanner = ds.scan();
    scanner.with_row_id();
    scanner.with_fragments(combine_for_scan(&ds, &staged));
    let stream = scanner.try_into_stream().await.unwrap();
    let projected: Vec<_> = stream.try_collect().await.unwrap();
    let row_ids: std::collections::BTreeSet<u64> = projected
        .iter()
        .flat_map(|b| {
            let arr = b
                .column_by_name("_rowid")
                .unwrap()
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            (0..arr.len()).map(|i| arr.value(i)).collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(
        row_ids.len(),
        3,
        "all 3 rows (1 committed + 2 staged) should have distinct _rowid; \
         overlap implies stage_append failed to offset by prior_stages"
    );
}

/// Helper for the chained-append test: replicate the primitive's
/// `combine_committed_with_staged` logic so the test can supply a custom
/// scanner that requests `_rowid`. Kept inline here to avoid making the
/// engine helper public.
fn combine_for_scan(ds: &Dataset, staged: &[StagedWrite]) -> Vec<Fragment> {
    let removed: std::collections::HashSet<u64> = staged
        .iter()
        .flat_map(|w| w.removed_fragment_ids().iter().copied())
        .collect();
    let mut combined: Vec<_> = ds
        .manifest
        .fragments
        .iter()
        .filter(|f| !removed.contains(&f.id))
        .cloned()
        .collect();
    for s in staged {
        combined.extend(s.new_fragments().iter().cloned());
    }
    combined
}

/// `stage_append` + `commit_staged` round-trip: after commit, the
/// dataset's HEAD reflects the staged data and a fresh scan sees it.
/// Validates that our pre-assigned `row_id_meta` doesn't break Lance's
/// commit-time row-ID assignment (transaction.rs:2682).
#[tokio::test]
async fn stage_append_then_commit_persists_data() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());

    let ds = TableStore::write_dataset(&uri, person_batch(&[("alice", Some(30))]))
        .await
        .unwrap();
    let pre_version = ds.version().version;

    let staged = store
        .stage_append(&ds, person_batch(&[("bob", Some(25))]), &[])
        .await
        .unwrap();

    let new_ds = store
        .commit_staged(Arc::new(ds.clone()), staged)
        .await
        .unwrap();
    assert!(
        new_ds.version().version > pre_version,
        "commit_staged must advance the dataset version"
    );

    // Reopen and confirm rows are visible at HEAD.
    let reopened = Dataset::open(&uri).await.unwrap();
    let batches = store.scan_batches(&reopened).await.unwrap();
    assert_eq!(collect_ids(&batches), vec!["alice", "bob"]);
}

/// `stage_keyed_write` + `commit_staged` round-trip: after commit, the
/// merged view (existing alice updated + new bob inserted) is visible.
#[tokio::test]
async fn stage_keyed_upsert_then_commit_persists_merged_view() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());

    let ds = TableStore::write_dataset(&uri, person_pk_batch(&[("alice", Some(30))]))
        .await
        .unwrap();

    let staged = store
        .stage_keyed_write(
            ds.clone(),
            "Person",
            person_pk_batch(&[("alice", Some(31)), ("bob", Some(25))]),
            KeyedWriteSemantics::Upsert,
            SYSTEM_COLUMNS_V3,
            WriteBudget::default(),
        )
        .await
        .unwrap();

    store.commit_staged(Arc::new(ds), staged).await.unwrap();

    let reopened = Dataset::open(&uri).await.unwrap();
    let batches = store.scan_batches(&reopened).await.unwrap();
    assert_eq!(collect_ids(&batches), vec!["alice", "bob"]);
    assert_eq!(collect_age_for_id(&batches, "alice"), Some(31));
    assert_eq!(collect_age_for_id(&batches, "bob"), Some(25));

    // Confirm alice was updated to age=31, not duplicated.
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 2, "merge_insert must not duplicate the matched row");
}

#[tokio::test]
async fn known_present_update_commit_rebases_over_disjoint_committed_delete() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());

    let seed = numbered_person_batch(0..100);
    let seed = RecordBatch::try_new(person_pk_schema(), seed.columns().to_vec()).unwrap();
    let ds = TableStore::write_dataset(&uri, seed).await.unwrap();
    let update_ids: Vec<String> = (0..10).map(|i| format!("p{i}")).collect();
    let update_ages: Vec<Option<i32>> = (0..10).map(|i| Some(1000 + i)).collect();
    let update_batch = RecordBatch::try_new(
        person_pk_schema(),
        vec![
            Arc::new(StringArray::from(update_ids)),
            Arc::new(Int32Array::from(update_ages)),
        ],
    )
    .unwrap();

    let staged = store
        .stage_keyed_write(
            ds.clone(),
            "Person",
            update_batch,
            KeyedWriteSemantics::KnownPresentUpdate,
            SYSTEM_COLUMNS_V3,
            WriteBudget::default(),
        )
        .await
        .unwrap();

    DeleteBuilder::new(Arc::new(ds.clone()), "age >= 10 AND age < 20")
        .execute()
        .await
        .unwrap();

    let committed = store
        .commit_staged(Arc::new(ds.clone()), staged)
        .await
        .unwrap();
    assert_eq!(committed.count_rows(None).await.unwrap(), 90);

    let batches = store.scan_batches(&committed).await.unwrap();
    assert_eq!(collect_age_for_id(&batches, "p0"), Some(1000));
    assert_eq!(collect_age_for_id(&batches, "p10"), None);
}

#[tokio::test]
async fn exact_commit_exposes_lance_preflight_rebase_version() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());

    let ds = TableStore::write_dataset(&uri, person_batch(&[("alice", Some(30))]))
        .await
        .unwrap();
    let staged = store
        .stage_append(&ds, person_batch(&[("bob", Some(25))]), &[])
        .await
        .unwrap();
    let planned = staged.transaction_identity();
    assert_eq!(planned.read_version, 1);

    // A foreign append lands after staging. Even with max_retries(0), Lance
    // performs one preflight conflict-resolution pass and can rebase this
    // append before its sole manifest-write attempt. Lance preserves the
    // transaction fields, so the exact path must expose the later achieved
    // version as the second half of the identity check.
    let mut foreign = ds.clone();
    lance_append_inline_local(&mut foreign, person_batch(&[("carol", Some(40))])).await;
    let (committed, observed) = store
        .commit_staged_exact(Arc::new(ds), staged)
        .await
        .unwrap();
    assert_eq!(committed.version().version, 3);
    assert_eq!(observed, planned);
    assert_ne!(
        committed.version().version,
        planned.read_version + 1,
        "Lance preserves transaction identity during this preflight rebase; \
         the achieved version is the second half of exact-effect identity"
    );

    // Without a concurrent advance, the same one-attempt path lands the exact
    // staged transaction identity.
    let next = store
        .stage_append(&committed, person_batch(&[("dave", Some(50))]), &[])
        .await
        .unwrap();
    let next_planned = next.transaction_identity();
    let (_committed, next_observed) = store
        .commit_staged_exact(Arc::new(committed), next)
        .await
        .unwrap();
    assert_eq!(next_observed, next_planned);
}

#[tokio::test]
async fn staged_create_is_invisible_until_exact_commit_and_never_replaces_a_winner() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap();
    let store = TableStore::new(root, test_session());
    let cases = [
        (
            "empty",
            person_batch(&[("loser", Some(99))]),
            RecordBatch::new_empty(person_schema()),
            Vec::<String>::new(),
        ),
        (
            "rows",
            person_batch(&[("loser", Some(99))]),
            person_batch(&[("alice", Some(30)), ("bob", Some(25))]),
            vec!["alice".to_string(), "bob".to_string()],
        ),
    ];

    for (name, losing_batch, winning_batch, expected_ids) in cases {
        let uri = format!("{root}/{name}.lance");
        // Both writers stage while the dataset is still absent. Distinct
        // payloads and UUIDs are load-bearing: replaying one identical
        // transaction would only test idempotency, not winner preservation.
        let losing_stage = store.stage_create(&uri, losing_batch).await.unwrap();
        let losing_planned = losing_stage.transaction_identity();
        let winning_stage = store.stage_create(&uri, winning_batch).await.unwrap();
        let winning_planned = winning_stage.transaction_identity();
        assert_eq!(
            losing_planned.read_version, 0,
            "first-touch creation must be based on the absent version"
        );
        assert_eq!(winning_planned.read_version, 0);
        assert_ne!(
            losing_planned.uuid, winning_planned.uuid,
            "independent creators must carry distinct transaction identities"
        );

        assert!(
            Dataset::open(&uri).await.is_err(),
            "staging may write data files but must not publish version 1"
        );

        let (created, observed) = store
            .commit_staged_create_exact(&uri, winning_stage)
            .await
            .unwrap();
        assert_eq!(created.version().version, 1);
        assert_eq!(observed, winning_planned);
        assert_eq!(
            collect_ids(&store.scan_batches(&created).await.unwrap()),
            expected_ids
        );
        assert!(
            created.manifest.uses_stable_row_ids(),
            "all graph tables require stable row IDs from their first version"
        );

        store
            .commit_staged_create_exact(&uri, losing_stage)
            .await
            .expect_err("strict read-version-0 overwrite must reject a concurrent winner");
        let winner = Dataset::open(&uri).await.unwrap();
        assert_eq!(
            winner.version().version,
            1,
            "the rejected stale create must not overwrite or advance the winner"
        );
        assert_eq!(
            collect_ids(&store.scan_batches(&winner).await.unwrap()),
            expected_ids,
            "the losing creator's distinct payload must never replace the winner"
        );
    }
}

#[tokio::test]
async fn exact_overwrite_rejects_foreign_append_without_altering_the_winner() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());

    let base = TableStore::write_dataset(&uri, person_batch(&[("alice", Some(30))]))
        .await
        .unwrap();
    let staged = store
        .stage_overwrite(&base, person_batch(&[("replacement", Some(99))]))
        .await
        .unwrap();
    let planned = staged.transaction_identity();
    assert_eq!(planned.read_version, 1);

    // A foreign append owns version 2 before the stale Overwrite attempts its
    // one exact commit. Lance Overwrite is normally permissive relative to a
    // concurrent Append, so `with_max_retries(0)`'s strict-overwrite behavior
    // is the only thing preventing the replacement image from landing at v3.
    let mut foreign_winner = base.clone();
    lance_append_inline_local(&mut foreign_winner, person_batch(&[("foreign", Some(40))])).await;
    assert_eq!(foreign_winner.version().version, 2);

    store
        .commit_staged_exact(Arc::new(base), staged)
        .await
        .expect_err("strict exact Overwrite must reject the already-owned next version");

    let winner = Dataset::open(&uri).await.unwrap();
    assert_eq!(
        winner.version().version,
        2,
        "the rejected Overwrite must not advance HEAD past the foreign winner"
    );
    assert_eq!(
        collect_ids(&store.scan_batches(&winner).await.unwrap()),
        vec!["alice".to_string(), "foreign".to_string()],
        "the foreign append must survive and the replacement image must stay invisible"
    );
}

/// **Limitation closed at the Lance 9.0.0 bump.** Through 9.0.0-rc.1, a
/// filtered `scan_with_staged` silently dropped matching staged rows:
/// Lance's stats-based pruning discarded the staged fragment because
/// uncommitted fragments produced by `write_fragments_internal` lack
/// per-column statistics, and `scanner.use_stats(false)` did not bypass
/// it. This test pinned that behavior with an explicit instruction to
/// rewrite it if Lance ever scanned uncommitted fragments without
/// stats-based pruning.
///
/// Lance 9.0.0 does exactly that, so the assertion is now the correct
/// semantics: a filtered staged scan returns matching committed *and*
/// staged rows. Production was never affected either way — the engine's
/// `MutationStaging` accumulator unions in-memory pending batches with
/// the committed scan via DataFusion `MemTable` for read-your-writes, and
/// no production caller uses `scan_with_staged` with a filter.
#[tokio::test]
async fn scan_with_staged_with_filter_returns_matching_staged_rows() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());

    let ds = TableStore::write_dataset(
        &uri,
        person_batch(&[("alice", Some(30)), ("carol", Some(40))]),
    )
    .await
    .unwrap();

    // Staged: bob=25, dave=35
    let staged = store
        .stage_append(
            &ds,
            person_batch(&[("bob", Some(25)), ("dave", Some(35))]),
            &[],
        )
        .await
        .unwrap();

    // Filter: age >= 30 must return every match, committed or staged —
    // alice and carol from the committed image plus the staged dave.
    let batches = store
        .scan_with_staged(&ds, std::slice::from_ref(&staged), None, Some("age >= 30"))
        .await
        .unwrap();
    assert_eq!(
        collect_ids(&batches),
        vec!["alice", "carol", "dave"],
        "a filtered staged scan must return matching staged rows. Through \
         9.0.0-rc.1 stats-based pruning dropped the staged fragment and this \
         asserted [alice, carol]; Lance 9.0.0 closed that gap. A regression \
         here means either Lance reintroduced the pruning or our \
         scan_with_staged path changed."
    );

    // Without filter, staged data IS visible — confirms the issue is
    // specifically filter pushdown, not fragment scanning per se.
    let unfiltered = store
        .scan_with_staged(&ds, std::slice::from_ref(&staged), None, None)
        .await
        .unwrap();
    assert_eq!(
        collect_ids(&unfiltered),
        vec!["alice", "bob", "carol", "dave"],
        "unfiltered scan_with_staged returns all rows correctly"
    );
}

/// Independently staged keyed upserts cannot dedupe across stages: both
/// `MergeInsertBuilder`s read the same committed parent. The engine avoids
/// this by combining pending upserts by id before one keyed stage per table.
/// Retain the primitive limitation here so callers do not assume that
/// `scan_with_staged` implements inter-stage key supersession.
#[tokio::test]
async fn chained_keyed_upserts_with_shared_key_document_duplicate_behavior() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());

    // Seed empty (an unrelated row keeps the schema unambiguous).
    let ds = TableStore::write_dataset(&uri, person_pk_batch(&[("seed", Some(0))]))
        .await
        .unwrap();

    // Op-1: stage merge_insert of alice. Against committed view: alice
    // doesn't exist, so this lands as a fresh insert into Operation::Update.new_fragments.
    let staged_1 = store
        .stage_keyed_write(
            ds.clone(),
            "Person",
            person_pk_batch(&[("alice", Some(30))]),
            KeyedWriteSemantics::Upsert,
            SYSTEM_COLUMNS_V3,
            WriteBudget::default(),
        )
        .await
        .unwrap();

    // Op-2: stage merge_insert of alice with a different age. Also runs
    // against the committed view (alice doesn't exist there either), so
    // Lance produces another fresh insert. Op-2 has no knowledge of
    // op-1's staged fragments.
    let staged_2 = store
        .stage_keyed_write(
            ds.clone(),
            "Person",
            person_pk_batch(&[("alice", Some(31))]),
            KeyedWriteSemantics::Upsert,
            SYSTEM_COLUMNS_V3,
            WriteBudget::default(),
        )
        .await
        .unwrap();

    // scan_with_staged sees committed (seed) + op-1.new (alice age=30) +
    // op-2.new (alice age=31). Alice appears twice; the engine's pending-table
    // accumulator resolves this overlap before staging.
    let batches = store
        .scan_with_staged(&ds, &[staged_1, staged_2], None, None)
        .await
        .unwrap();
    let ids = collect_ids(&batches);
    let alice_count = ids.iter().filter(|id| *id == "alice").count();
    assert_eq!(
        alice_count, 2,
        "independently staged keyed upserts do not resolve overlapping keys; \
         MutationStaging must combine pending upserts before staging"
    );
}

// ─── stage_overwrite + scalar index staging ─────────────────

/// `stage_overwrite` writes replacement fragments to object storage but
/// does NOT advance Lance HEAD until `commit_staged` runs. Mirrors
/// `stage_append`'s contract.
#[tokio::test]
async fn stage_overwrite_does_not_advance_head_until_commit() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());

    let ds = TableStore::write_dataset(&uri, person_batch(&[("alice", Some(30))]))
        .await
        .unwrap();
    let pre_version = ds.version().version;

    let staged = store
        .stage_overwrite(&ds, person_batch(&[("zoe", Some(99))]))
        .await
        .unwrap();
    assert_eq!(
        ds.version().version,
        pre_version,
        "stage_overwrite must not advance HEAD"
    );
    // Reopen at HEAD; still pre-version (no commit happened on disk).
    let reopened = Dataset::open(&uri).await.unwrap();
    assert_eq!(reopened.version().version, pre_version);

    // After commit_staged, HEAD advances and the dataset shows the
    // overwrite result (zoe alone — alice replaced).
    let new_ds = store
        .commit_staged(Arc::new(ds.clone()), staged)
        .await
        .unwrap();
    assert!(new_ds.version().version > pre_version);
    let after = store.scan_batches(&new_ds).await.unwrap();
    assert_eq!(collect_ids(&after), vec!["zoe"]);
}

/// `stage_overwrite` is used by `schema_apply` to rewrite tables when
/// an additive migration touches data. The rewrite MUST preserve the
/// source dataset's `enable_stable_row_ids` flag — otherwise every
/// schema_apply that triggers a rewrite would silently disable stable
/// row IDs on the affected tables, and downstream readers depending on
/// `_rowid` stability (change-feed validators, index reconcilers) would
/// observe silent corruption.
///
/// Pinned invariant — see `docs/dev/lance.md` "Stable row IDs".
#[tokio::test]
async fn stage_overwrite_preserves_stable_row_ids() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());

    // `write_dataset` creates with `enable_stable_row_ids: true` — see
    // ADR 0001. We verify that as a precondition so a future change to
    // the bootstrap helper that drops the flag surfaces here rather
    // than turning this test into a silent no-op.
    let ds = TableStore::write_dataset(&uri, person_batch(&[("alice", Some(30))]))
        .await
        .unwrap();
    assert!(
        ds.manifest.uses_stable_row_ids(),
        "precondition: TableStore::write_dataset must create datasets \
         with stable row IDs enabled — see ADR 0001"
    );

    let staged = store
        .stage_overwrite(&ds, person_batch(&[("zoe", Some(99))]))
        .await
        .unwrap();
    let new_ds = store
        .commit_staged(Arc::new(ds.clone()), staged)
        .await
        .unwrap();

    assert!(
        new_ds.manifest.uses_stable_row_ids(),
        "stage_overwrite + commit_staged must preserve \
         enable_stable_row_ids from the source dataset. If this fails, \
         schema_apply has been silently disabling stable row IDs on \
         every additive migration that triggers a table rewrite. Fix \
         is in WriteParams at table_store.rs::stage_overwrite — see \
         ADR 0001."
    );
    // Replacement rows must not inherit the identities of the removed rows.
    // Lance 11 keeps both allocation counters above the dataset's history.
    assert!(
        new_ds
            .manifest
            .fragments
            .iter()
            .all(|fragment| fragment.id > ds.manifest.max_fragment_id().unwrap()),
        "overwrite must allocate fresh fragment IDs"
    );
    assert_eq!(new_ds.manifest.next_row_id, ds.manifest.next_row_id + 1);
    let batches: Vec<RecordBatch> = new_ds
        .scan()
        .with_row_id()
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(collect_ids(&batches), vec!["zoe"]);
    let row_ids = batches[0]
        .column_by_name("_rowid")
        .unwrap()
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(row_ids.values().as_ref(), &[ds.manifest.next_row_id]);
}

/// `stage_overwrite` semantically REPLACES every committed fragment.
/// `removed_fragment_ids` lists every committed fragment so
/// `scan_with_staged` shows only the staged rows (not committed + staged).
#[tokio::test]
async fn stage_overwrite_replaces_all_fragments() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());

    let ds = TableStore::write_dataset(
        &uri,
        person_batch(&[("alice", Some(30)), ("bob", Some(25))]),
    )
    .await
    .unwrap();
    let committed_fragment_ids: std::collections::HashSet<u64> =
        ds.manifest.fragments.iter().map(|f| f.id).collect();

    let staged = store
        .stage_overwrite(&ds, person_batch(&[("zoe", Some(99))]))
        .await
        .unwrap();
    let removed: std::collections::HashSet<u64> =
        staged.removed_fragment_ids().iter().copied().collect();
    assert_eq!(
        removed, committed_fragment_ids,
        "stage_overwrite must list every committed fragment as removed so \
         scan_with_staged shadows them all (overwrite semantics — pre-data \
         is being wiped)"
    );

    let batches = store
        .scan_with_staged(&ds, std::slice::from_ref(&staged), None, None)
        .await
        .unwrap();
    assert_eq!(
        collect_ids(&batches),
        vec!["zoe"],
        "scan_with_staged must show only the staged row, not committed + staged"
    );
}

#[tokio::test]
async fn stage_overwrite_empty_batch_replaces_all_rows() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());

    let ds = TableStore::write_dataset(
        &uri,
        person_batch(&[("alice", Some(30)), ("bob", Some(25))]),
    )
    .await
    .unwrap();
    let pre_version = ds.version().version;

    let target_schema = Arc::new(Schema::new(vec![
        Field::new(SYSTEM_COLUMNS_V3.id, DataType::Utf8, false),
        Field::new("age", DataType::Int32, true),
        Field::new("nickname", DataType::Utf8, true),
    ]));
    let staged = store
        .stage_overwrite(&ds, RecordBatch::new_empty(target_schema.clone()))
        .await
        .unwrap();
    assert!(
        staged.new_fragments().is_empty(),
        "empty overwrite should produce a zero-fragment Lance Overwrite transaction"
    );
    assert_eq!(
        staged.removed_fragment_ids().len(),
        ds.manifest.fragments.len(),
        "empty overwrite still removes every committed fragment"
    );
    assert_eq!(
        ds.version().version,
        pre_version,
        "staging empty overwrite must not advance HEAD"
    );

    let new_ds = store
        .commit_staged(Arc::new(ds.clone()), staged)
        .await
        .unwrap();
    assert_eq!(new_ds.version().version, pre_version + 1);
    assert_eq!(new_ds.count_rows(None).await.unwrap(), 0);
    assert!(
        arrow_schema::Schema::from(new_ds.schema())
            .field_with_name("nickname")
            .is_ok(),
        "empty overwrite must commit the replacement batch schema"
    );
}

/// Several batches stage as one `Operation::Overwrite` whose fragments hold
/// every batch's rows; the batches are never concatenated into one Arrow
/// allocation, and a zero-row batch between them contributes nothing.
#[tokio::test]
async fn stage_overwrite_batches_keeps_every_batch_in_one_overwrite() {
    use arrow_select::concat::concat_batches;
    use lance_file::reader::FileReader;
    use lance_io::scheduler::{ScanScheduler, SchedulerConfig};

    // One hot column among many small ones makes the native per-column
    // allowance observable while the entire input still fits write_max_bytes.
    let mut fields = person_schema().fields().to_vec();
    fields.push(Arc::new(Field::new("payload", DataType::Utf8, false)));
    fields.extend(
        (0..29).map(|i| Arc::new(Field::new(format!("small_{i}"), DataType::Int32, false))),
    );
    let schema = Arc::new(Schema::new(fields));
    let batch = |rows: &[(&str, Option<i32>)]| {
        let mut columns = person_batch(rows).columns().to_vec();
        columns.push(Arc::new(StringArray::from_iter_values(
            rows.iter().map(|(id, _)| id.repeat(4096)),
        )));
        columns.extend((0..29).map(|i| Arc::new(Int32Array::from(vec![i; rows.len()])) as _));
        RecordBatch::try_new(schema.clone(), columns).unwrap()
    };
    let inputs = vec![
        batch(&[("zoe", Some(99)), ("yan", Some(1))]),
        batch(&[]),
        batch(&[("xia", None)]),
    ];
    let expected = concat_batches(&schema, &inputs).unwrap();
    let small_settings = omnigraph_compiler::settings::SessionSettings::default()
        .with("write_max_bytes", "131072")
        .unwrap();
    for (budget, expected_hot_pages) in [
        (WriteBudget::from_settings(&small_settings), 2),
        (WriteBudget::default(), 1),
    ] {
        assert!(
            inputs
                .iter()
                .map(|batch| batch.get_array_memory_size() as u64)
                .sum::<u64>()
                < budget.bytes()
        );
        let dir = tempfile::tempdir().unwrap();
        let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
        let store = TableStore::new(dir.path().to_str().unwrap(), test_session());

        let ds = TableStore::write_dataset(&uri, batch(&[("alice", Some(30))]))
            .await
            .unwrap();
        let committed_fragment_ids: std::collections::HashSet<u64> =
            ds.manifest.fragments.iter().map(|f| f.id).collect();
        let pre_version = ds.version().version;

        let staged = store
            .stage_overwrite_batches(&ds, inputs.clone(), budget, 1)
            .await
            .unwrap();
        assert!(matches!(
            staged.transaction.operation,
            Operation::Overwrite { .. }
        ));
        assert_eq!(
            staged
                .new_fragments()
                .iter()
                .map(|fragment| fragment.physical_rows.unwrap_or(0))
                .sum::<usize>(),
            3,
            "the staged fragments hold every row of every batch"
        );
        let removed: std::collections::HashSet<u64> =
            staged.removed_fragment_ids().iter().copied().collect();
        assert_eq!(removed, committed_fragment_ids);
        assert_eq!(ds.version().version, pre_version);
        assert_eq!(
            Dataset::open(&uri).await.unwrap().version().version,
            pre_version
        );

        // Read the actual emitted V2_2 footer, not a copy of the options we
        // passed. The smaller allowance flushes the hot column between input
        // batches; cold columns retain one page. This measures page layout,
        // not peak RSS or an encoded-page byte limit.
        assert_eq!(staged.new_fragments().len(), 1);
        let files = &staged.new_fragments()[0].files;
        assert_eq!(files.len(), 1);
        let scheduler = ScanScheduler::new(
            ds.object_store(None).await.unwrap(),
            SchedulerConfig::new(1024 * 1024),
        );
        let file = scheduler
            .open_file(
                &ds.data_dir().join(files[0].path.as_str()),
                &files[0].file_size_bytes,
            )
            .await
            .unwrap();
        let metadata = FileReader::read_all_metadata(&file).await.unwrap();
        assert_eq!(metadata.num_rows, 3);
        assert_eq!(metadata.column_metadatas[2].pages.len(), expected_hot_pages);
        assert_eq!(metadata.column_metadatas[3].pages.len(), 1);
        assert_eq!(
            metadata.column_metadatas[2]
                .pages
                .iter()
                .map(|page| page.length)
                .sum::<u64>(),
            3
        );

        let batches = store
            .scan_with_staged(&ds, std::slice::from_ref(&staged), None, None)
            .await
            .unwrap();
        assert_eq!(collect_ids(&batches), vec!["xia", "yan", "zoe"]);
        assert_eq!(concat_batches(&schema, &batches).unwrap(), expected);

        let new_ds = store
            .commit_staged(Arc::new(ds.clone()), staged)
            .await
            .unwrap();
        assert_eq!(new_ds.version().version, pre_version + 1);
        let after = store.scan_batches(&new_ds).await.unwrap();
        assert_eq!(collect_ids(&after), vec!["xia", "yan", "zoe"]);
        assert_eq!(concat_batches(&schema, &after).unwrap(), expected);
    }
}

/// With no batch at all the overwrite carries no fragment and keeps the
/// dataset's own schema: the table image becomes empty, nothing else moves.
#[tokio::test]
async fn stage_overwrite_batches_with_no_batch_empties_the_table_keeping_its_schema() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());

    let ds = TableStore::write_dataset(
        &uri,
        person_batch(&[("alice", Some(30)), ("bob", Some(25))]),
    )
    .await
    .unwrap();
    let pre_version = ds.version().version;

    let staged = store
        .stage_overwrite_batches(&ds, Vec::new(), WriteBudget::default(), 4)
        .await
        .unwrap();
    assert!(staged.new_fragments().is_empty());
    assert_eq!(
        staged.removed_fragment_ids().len(),
        ds.manifest.fragments.len()
    );
    assert_eq!(ds.version().version, pre_version);

    let new_ds = store
        .commit_staged(Arc::new(ds.clone()), staged)
        .await
        .unwrap();
    assert_eq!(new_ds.version().version, pre_version + 1);
    assert_eq!(new_ds.count_rows(None).await.unwrap(), 0);
    assert_eq!(
        arrow_schema::Schema::from(new_ds.schema()),
        arrow_schema::Schema::from(ds.schema()),
        "an overwrite without a batch keeps the committed schema"
    );
}

/// Ids in scan order, unsorted: the order the fragments were published in.
fn ids_in_order(batches: &[RecordBatch]) -> Vec<String> {
    batches
        .iter()
        .flat_map(|batch| {
            let ids = batch
                .column_by_name(SYSTEM_COLUMNS_V3.id)
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            (0..ids.len())
                .map(|i| ids.value(i).to_string())
                .collect::<Vec<_>>()
        })
        .collect()
}

/// Several writers stage one overwrite: chunks of exactly the file target (4
/// rows here, the 3-row batches sliced where they straddle it), one Lance call
/// and file per chunk, staged and committed in chunk order, read back in input order.
#[tokio::test]
async fn stage_overwrite_batches_fans_out_writers_in_chunk_order() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());
    let ds = TableStore::write_dataset(&uri, person_batch(&[("alice", Some(30))]))
        .await
        .unwrap();
    let pre_version = ds.version().version;
    let expected: Vec<String> = (0..14).map(|i| format!("p{i:02}")).collect();
    let mut inputs: Vec<RecordBatch> = expected
        .chunks(3)
        .map(|ids| {
            person_batch(
                &ids.iter()
                    .map(|id| (id.as_str(), Some(1)))
                    .collect::<Vec<_>>(),
            )
        })
        .collect();
    inputs.insert(3, person_batch(&[]));
    assert_eq!(
        super::overwrite_chunks(inputs.clone(), 4)
            .iter()
            .map(|chunk| chunk.iter().map(RecordBatch::num_rows).collect::<Vec<_>>())
            .collect::<Vec<_>>(),
        vec![vec![3, 1], vec![2, 2], vec![1, 3], vec![2]],
        "each chunk holds exactly 4 rows, the straddling batch sliced"
    );

    let staged = store
        .stage_overwrite_chunks(&ds, inputs, WriteBudget::default(), 3, 4)
        .await
        .unwrap();
    assert!(matches!(
        staged.transaction.operation,
        Operation::Overwrite { .. }
    ));
    let staged_rows: Vec<usize> = staged
        .new_fragments()
        .iter()
        .map(|fragment| fragment.physical_rows.unwrap_or(0))
        .collect();
    assert_eq!(
        staged_rows,
        vec![4, 4, 4, 2],
        "one file per chunk, in chunk order"
    );
    assert!(
        staged
            .new_fragments()
            .iter()
            .all(|fragment| fragment.files.len() == 1)
    );
    assert_eq!(
        staged
            .new_fragments()
            .iter()
            .map(|fragment| fragment.id)
            .collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );
    let before_commit = store
        .scan_with_staged(&ds, std::slice::from_ref(&staged), None, None)
        .await
        .unwrap();
    assert_eq!(ids_in_order(&before_commit), expected);
    assert_eq!(ds.version().version, pre_version);

    let new_ds = store
        .commit_staged(Arc::new(ds.clone()), staged)
        .await
        .unwrap();
    assert_eq!(new_ds.version().version, pre_version + 1);
    let committed: Vec<(u64, usize)> = new_ds
        .manifest
        .fragments
        .iter()
        .map(|fragment| (fragment.id, fragment.physical_rows.unwrap_or(0)))
        .collect();
    assert_eq!(
        committed.iter().map(|(_, rows)| *rows).collect::<Vec<_>>(),
        vec![4, 4, 4, 2]
    );
    assert!(committed.windows(2).all(|pair| pair[0].0 < pair[1].0));
    assert_eq!(
        new_ds.manifest.uses_stable_row_ids(),
        ds.manifest.uses_stable_row_ids()
    );
    let after = store.scan_batches(&new_ds).await.unwrap();
    assert_eq!(ids_in_order(&after), expected);
}

/// Chunks handed over out of source order, two writers in flight, are joined
/// in `(partition, index)` order: one file per chunk, read back in source
/// order before and after the commit.
#[tokio::test]
async fn stage_overwrite_stream_joins_chunks_in_partition_then_index_order() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());
    let ds = TableStore::write_dataset(&uri, person_batch(&[("alice", Some(30))]))
        .await
        .unwrap();
    let pre_version = ds.version().version;
    let chunk = |order: (u32, u64), ids: &[&str]| -> Result<super::OverwriteChunk, OmniError> {
        let rows: Vec<(&str, Option<i32>)> = ids.iter().map(|id| (*id, Some(1))).collect();
        Ok(super::OverwriteChunk {
            order,
            batches: vec![person_batch(&rows)],
            lease: None,
        })
    };
    let arrival = vec![
        chunk((1, 0), &["d"]),
        chunk((0, 1), &["c"]),
        chunk((1, 1), &["e", "f"]),
        chunk((0, 0), &["a", "b"]),
    ];
    let expected = ["a", "b", "c", "d", "e", "f"];

    let staged = store
        .stage_overwrite_stream(
            &ds,
            futures::stream::iter(arrival),
            None,
            WriteBudget::default(),
            2,
        )
        .await
        .unwrap();
    assert_eq!(
        staged
            .new_fragments()
            .iter()
            .map(|fragment| fragment.physical_rows.unwrap_or(0))
            .collect::<Vec<_>>(),
        vec![2, 1, 1, 2],
        "one file per chunk, in (partition, index) order"
    );
    let before_commit = store
        .scan_with_staged(&ds, std::slice::from_ref(&staged), None, None)
        .await
        .unwrap();
    assert_eq!(ids_in_order(&before_commit), expected);
    assert_eq!(ds.version().version, pre_version);

    let new_ds = store
        .commit_staged(Arc::new(ds.clone()), staged)
        .await
        .unwrap();
    assert_eq!(new_ds.version().version, pre_version + 1);
    let after = store.scan_batches(&new_ds).await.unwrap();
    assert_eq!(ids_in_order(&after), expected);
}

/// Batches of two schemas are refused before any writer starts, as one Lance
/// call refuses them (no data file written, HEAD stays), where Lance's own
/// overwrite would publish a mixed table; a zero-row batch of another schema is dropped.
#[tokio::test]
async fn stage_overwrite_batches_refuses_mixed_schemas_before_writing() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());
    let ds = TableStore::write_dataset(&uri, person_batch(&[("alice", Some(30))]))
        .await
        .unwrap();
    let pre_version = ds.version().version;
    let other_schema = Arc::new(Schema::new(vec![
        Field::new(SYSTEM_COLUMNS_V3.id, DataType::Utf8, false),
        Field::new("age", DataType::Int32, true),
        Field::new("extra", DataType::Int32, true),
    ]));
    let other = RecordBatch::try_new(
        Arc::clone(&other_schema),
        vec![
            Arc::new(StringArray::from(vec!["zed"])),
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![2])),
        ],
    )
    .unwrap();
    let other_empty = RecordBatch::new_empty(other_schema);
    let inputs = vec![
        person_batch(&[("a", Some(1)), ("b", Some(2))]),
        person_batch(&[("c", Some(3)), ("d", Some(4))]),
        other,
    ];

    let data_files = || {
        std::fs::read_dir(format!("{uri}/data"))
            .unwrap()
            .filter_map(|entry| entry.ok())
            .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "lance"))
            .count()
    };
    let before = data_files();

    let error = store
        .stage_overwrite_chunks(&ds, inputs, WriteBudget::default(), 2, 2)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("one schema"), "{error}");
    assert!(
        error
            .to_string()
            .contains("field `extra` Int32 in one batch only"),
        "{error}"
    );
    assert_eq!(data_files(), before, "no chunk was written");
    assert_eq!(ds.version().version, pre_version);
    assert_eq!(
        Dataset::open(&uri).await.unwrap().version().version,
        pre_version
    );

    let staged = store
        .stage_overwrite_chunks(
            &ds,
            vec![
                other_empty,
                person_batch(&[("a", Some(1)), ("b", Some(2))]),
                person_batch(&[("c", Some(3)), ("d", Some(4))]),
            ],
            WriteBudget::default(),
            2,
            2,
        )
        .await
        .unwrap();
    assert_eq!(
        staged
            .new_fragments()
            .iter()
            .map(|fragment| fragment.physical_rows.unwrap_or(0))
            .collect::<Vec<_>>(),
        vec![2, 2],
        "the zero-row batch of another schema is dropped"
    );
    let new_ds = store
        .commit_staged(Arc::new(ds.clone()), staged)
        .await
        .unwrap();
    assert_eq!(new_ds.schema().fields.len(), 2);
    let after = store.scan_batches(&new_ds).await.unwrap();
    assert_eq!(ids_in_order(&after), ["a", "b", "c", "d"]);
}

/// A mixed BTREE + FTS + full-table vector batch writes immutable index files
/// without moving HEAD, then lands every index in one exact transaction and
/// exactly one table-version advance.
#[tokio::test]
async fn stage_create_indices_batches_mixed_types_into_one_exact_commit() {
    use arrow_array::{FixedSizeListArray, Float32Array};
    use arrow_schema::FieldRef;

    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/mixed.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());

    let dim = 4usize;
    let n_rows = 8usize;
    let item_field: FieldRef = Arc::new(Field::new("item", DataType::Float32, true));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("body", DataType::Utf8, false),
        Field::new(
            "embedding",
            DataType::FixedSizeList(item_field.clone(), dim as i32),
            false,
        ),
    ]));
    let ids = StringArray::from((0..n_rows).map(|i| format!("v{i}")).collect::<Vec<_>>());
    let bodies = StringArray::from(
        (0..n_rows)
            .map(|i| format!("searchable document {i}"))
            .collect::<Vec<_>>(),
    );
    let vectors = FixedSizeListArray::new(
        item_field,
        dim as i32,
        Arc::new(Float32Array::from(
            (0..n_rows * dim).map(|i| i as f32).collect::<Vec<_>>(),
        )),
        None,
    );
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(ids), Arc::new(bodies), Arc::new(vectors)],
    )
    .unwrap();
    let ds = TableStore::write_dataset(&uri, batch).await.unwrap();
    let pre_version = ds.version().version;

    let staged = store
        .stage_create_indices(
            &ds,
            &[
                IndexBuildSpec::BTree {
                    column: "id".to_string(),
                    name: None,
                },
                IndexBuildSpec::FullText {
                    column: "body".to_string(),
                    analysis: crate::storage_layer::FullTextBuild::for_test(),
                },
                // Second index on the SAME column: independent builders share
                // one snapshot, so explicit names avoid an uncommitted-name
                // collision. This exercises the primitive's companion shape.
                IndexBuildSpec::BTree {
                    column: "body".to_string(),
                    name: Some("body_btree".to_string()),
                },
                IndexBuildSpec::Vector {
                    column: "embedding".to_string(),
                    distance: VectorDistance::Cosine,
                },
            ],
            &crate::table_store::MaintenanceBudget::default(),
        )
        .await
        .unwrap();
    let planned_transaction = staged.transaction_identity();
    assert_eq!(
        ds.version().version,
        pre_version,
        "building mixed index artifacts must not advance the held snapshot"
    );
    let reopened = Dataset::open(&uri).await.unwrap();
    assert_eq!(
        reopened.version().version,
        pre_version,
        "building mixed index artifacts must not advance on-disk HEAD"
    );
    assert!(!store.has_btree_index(&reopened, "id").await.unwrap());
    assert!(!store.has_fts_index(&reopened, "body").await.unwrap());
    assert!(
        !store
            .has_vector_index_for(&reopened, "embedding", VectorDistance::Cosine)
            .await
            .unwrap()
    );

    let (new_ds, committed_transaction) = store
        .commit_staged_exact(Arc::new(ds), staged)
        .await
        .unwrap();
    assert_eq!(committed_transaction, planned_transaction);
    assert_eq!(
        new_ds.version().version,
        pre_version + 1,
        "one mixed CreateIndex transaction must advance exactly once"
    );
    assert!(store.has_btree_index(&new_ds, "id").await.unwrap());
    assert!(store.has_fts_index(&new_ds, "body").await.unwrap());
    assert!(
        store.has_btree_index(&new_ds, "body").await.unwrap(),
        "the explicitly-named companion BTREE must land beside the FTS index"
    );
    // The vector index is built for the spec's distance, and an index built
    // for another distance does not count as the field's index.
    assert!(
        store
            .has_vector_index_for(&new_ds, "embedding", VectorDistance::Cosine)
            .await
            .unwrap()
    );
    assert!(
        !store
            .has_vector_index_for(&new_ds, "embedding", VectorDistance::L2)
            .await
            .unwrap()
    );

    // Model coverage withdrawn from one of two compatible segments. Lance
    // validates the actual vector files when it commits the segment list, and
    // refuses segments of two metrics in one index, so the empty segment is
    // built for the fixture's cosine distance.
    use lance::index::{DatasetIndexExt, vector::VectorIndexParams};
    use lance_index::{IndexParams, IndexType, scalar::ScalarIndexParams};
    let scalar = ScalarIndexParams::default();
    let vector = VectorIndexParams::ivf_flat(
        super::ENGINE_VECTOR_PARTITIONS,
        lance_linalg::distance::MetricType::Cosine,
    );
    let cases: [(_, _, &dyn IndexParams); 2] = [
        ("id", IndexType::BTree, &scalar),
        ("embedding", IndexType::Vector, &vector),
    ];
    let inventory = new_ds.load_indices().await.unwrap();
    let mut coverage_ds = new_ds;
    for (column, kind, params) in cases {
        let field_id = coverage_ds.schema().field(column).unwrap().id;
        let complete = inventory
            .iter()
            .find(|index| index.fields == [field_id])
            .unwrap()
            .clone();
        let mut empty = coverage_ds
            .create_index_builder(&[column], kind, params)
            .name(complete.name.clone())
            .replace(true)
            .execute_uncommitted()
            .await
            .unwrap();
        empty.fragment_bitmap.as_mut().unwrap().clear();
        let current = coverage_ds.load_indices().await.unwrap();
        let transaction = lance::dataset::transaction::Transaction::new(
            coverage_ds.version().version,
            Operation::CreateIndex {
                new_indices: vec![complete, empty],
                removed_indices: current.as_ref().clone(),
            },
            None,
        );
        coverage_ds = lance::dataset::CommitBuilder::new(Arc::new(coverage_ds))
            .execute(transaction)
            .await
            .unwrap();
        let segments = coverage_ds.load_indices().await.unwrap();
        let mut bitmaps: Vec<_> = segments
            .iter()
            .filter(|index| index.fields == [field_id])
            .map(|index| index.fragment_bitmap.as_ref().unwrap().len())
            .collect();
        bitmaps.sort_unstable();
        assert_eq!(
            bitmaps,
            [0, coverage_ds.fragments().len() as u64],
            "fixture must split {column} into an empty and a complete segment"
        );
        // Issue #1298: coverage is the union of an index's segments (ADR
        // 0046), so an empty segment beside a complete one leaves no row
        // uncovered.
        assert!(
            !crate::dataset_index::has_unindexed_fragments(&coverage_ds)
                .await
                .unwrap(),
            "the segments of {column} cover every fragment together"
        );
        assert_eq!(
            TableStore::has_foldable_unindexed_fragments(&coverage_ds)
                .await
                .unwrap(),
            kind == IndexType::Vector,
            "scalar union coverage must not suppress the vector segment collapse on {column}"
        );
    }
}

/// Saved v10 postings demonstrate the real cross-version false-negative bug;
/// the adapter refuses them and replaces every old segment in one exact commit.
#[tokio::test]
async fn saved_lance10_full_text_index_requires_rebuild_and_preserves_history() {
    use base64::Engine;
    use lance::index::DatasetIndexExt;
    use lance_index::scalar::FullTextSearchQuery;

    let dir = tempfile::tempdir().unwrap();
    let fixture: std::collections::BTreeMap<String, String> =
        serde_json::from_str(include_str!("../../tests/fixtures/lance10-fts.json")).unwrap();
    for (relative, encoded) in fixture {
        assert!(
            std::path::Path::new(&relative)
                .components()
                .all(|part| matches!(part, std::path::Component::Normal(_)))
        );
        let path = dir.path().join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(
            path,
            base64::prelude::BASE64_STANDARD.decode(encoded).unwrap(),
        )
        .unwrap();
    }
    let uri = dir.path().to_str().unwrap();
    let old = Dataset::open(uri).await.unwrap();
    let store = TableStore::new(uri, test_session());
    assert_eq!(old.version().version, 2);
    assert_eq!(store.count_rows(&old, None).await.unwrap(), 3);
    let old_indices = old.load_indices().await.unwrap();

    for (term, unsafe_count) in [("organism", 0), ("university", 0), ("running", 1)] {
        let mut raw = old.scan();
        raw.full_text_search(FullTextSearchQuery::new(term.into()))
            .unwrap();
        let raw_batches: Vec<_> = raw
            .try_into_stream()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(
            raw_batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            unsafe_count,
            "characterize stock v11 reading actual v10 postings"
        );
        // A read of the postings through the guarded scan surface: a
        // `contains_tokens` filter.
        let filter = format!("contains_tokens(text, '{term}')");
        let guarded =
            TableStore::scan_stream_with(&old, None, Some(&filter), None, false, |_| Ok(())).await;
        assert!(matches!(
            guarded,
            Err(OmniError::FullTextIndexRebuildRequired { .. })
        ));
    }
    let staged = store
        .stage_create_indices(
            &old,
            &[IndexBuildSpec::FullText {
                column: "text".into(),
                analysis: crate::storage_layer::FullTextBuild::for_test(),
            }],
            &crate::table_store::MaintenanceBudget::default(),
        )
        .await
        .unwrap();
    let Operation::CreateIndex {
        new_indices,
        removed_indices,
    } = &staged.transaction.operation
    else {
        panic!("expected index-only replacement");
    };
    assert_eq!(new_indices.len(), 1);
    assert_eq!(removed_indices.len(), 1);
    assert_eq!(removed_indices[0].uuid, old_indices[0].uuid);
    assert_eq!(Dataset::open(uri).await.unwrap().version().version, 2);
    let (rebuilt, _) = store
        .commit_staged_exact(Arc::new(old.clone()), staged)
        .await
        .unwrap();
    assert_eq!(rebuilt.version().version, 3);
    assert_eq!(rebuilt.load_indices().await.unwrap().len(), 1);
    let build = crate::storage_layer::FullTextBuild::for_test();
    let rebuilt_index = rebuilt.load_indices().await.unwrap()[0].clone();
    for term in ["organism", "university", "running"] {
        // The rebuilt postings hold every term the old ones lost.
        let mut raw = rebuilt.scan();
        raw.full_text_search(FullTextSearchQuery::new(term.into()))
            .unwrap();
        let raw_batches: Vec<_> = raw
            .try_into_stream()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(
            raw_batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            1
        );
        // The guarded scan surface still refuses a raw filter: it names no
        // field analysis, so no segment qualifies for it.
        let filter = format!("contains_tokens(text, '{term}')");
        match TableStore::scan_stream_with(&rebuilt, None, Some(&filter), None, false, |_| Ok(()))
            .await
        {
            Err(OmniError::FullTextIndexRebuildRequired { reason, .. }) => {
                assert!(reason.contains("names no field analysis"), "{reason}")
            }
            Err(other) => panic!("{other}"),
            Ok(_) => panic!("a raw token filter read a full-text segment"),
        }
    }
    // A binary whose native pipeline has parity qualifies the rebuilt
    // segment for its field; the old one has no certificate at all.
    let native = super::fts_analysis::measured(build.profile)
        .unwrap()
        .native
        .clone();
    let parity = super::fts_analysis::MeasuredAnalysis {
        analyzer: native.clone(),
        native,
    };
    super::fts_compat::verify_index_against(
        &rebuilt,
        &rebuilt_index,
        &build.fingerprint,
        build.profile,
        &parity,
    )
    .await
    .unwrap();
    assert_eq!(store.count_rows(&old, None).await.unwrap(), 3);
    match super::fts_compat::verify_index_against(
        &old,
        &old_indices[0],
        &build.fingerprint,
        build.profile,
        &parity,
    )
    .await
    {
        Err(OmniError::FullTextIndexRebuildRequired { reason, .. }) => {
            assert!(reason.contains("certificate is missing"), "{reason}")
        }
        other => panic!("{other:?}"),
    }
}

/// Staged delete (Lance 7.0 `DeleteBuilder::execute_uncommitted`, lance#6658):
/// `stage_delete` does NOT advance Lance HEAD (two-phase); an in-query
/// `scan_with_staged` sees the deletion via the staged deletion-vector
/// fragments (read-your-writes — proves `Scanner::with_fragments` applies the
/// staged deletion files); `commit_staged` then advances HEAD and persists it;
/// and a 0-row delete is a true no-op (`None`, no version, no fragments).
/// Flipped from the old `delete_where_advances_head_inline_documents_residual`
/// once the two-phase delete landed.
#[tokio::test]
async fn stage_delete_does_not_advance_head_and_reads_through_staged() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());

    let ds = TableStore::write_dataset(
        &uri,
        person_batch(&[("alice", Some(30)), ("bob", Some(25))]),
    )
    .await
    .unwrap();
    let pre_version = ds.version().version;

    // Stage a delete of alice — writes the deletion file but does NOT advance
    // HEAD.
    let staged = store
        .stage_delete(&ds, ident(SYSTEM_COLUMNS_V3.id).eq(lit("alice")))
        .await
        .unwrap()
        .expect("alice matches → Some(StagedWrite)");
    assert_eq!(staged.deleted_rows(), Some(1));
    assert_eq!(
        ds.version().version,
        pre_version,
        "stage_delete must NOT advance Lance HEAD (two-phase)"
    );

    // Read-your-writes: a scan over the staged delete sees the deletion vector
    // — alice is gone, bob remains.
    let batches = store
        .scan_with_staged(&ds, std::slice::from_ref(&staged), None, None)
        .await
        .unwrap();
    assert_eq!(
        collect_ids(&batches),
        vec!["bob"],
        "the staged deletion must be visible to an in-query read (deletion-vector RYW)"
    );

    // Commit advances HEAD and persists the deletion.
    let committed = store
        .commit_staged(std::sync::Arc::new(ds.clone()), staged)
        .await
        .unwrap();
    assert!(committed.version().version > pre_version);
    assert_eq!(committed.count_rows(None).await.unwrap(), 1);

    // A 0-row delete is a true no-op: None, no version, no fragments.
    let none = store
        .stage_delete(&committed, ident(SYSTEM_COLUMNS_V3.id).eq(lit("nobody")))
        .await
        .unwrap();
    assert!(none.is_none(), "a 0-row delete must stage nothing");

    // A filter that matches only part of what it names reports the rows Lance
    // actually removed, which a branch merge compares with its chunk (#1295).
    let partial = store
        .stage_delete(
            &committed,
            ident(SYSTEM_COLUMNS_V3.id).in_list(vec![lit("bob"), lit("nobody")], false),
        )
        .await
        .unwrap()
        .expect("bob matches");
    assert_eq!(partial.deleted_rows(), Some(1));
}

#[tokio::test]
async fn stage_delete_commit_rebases_over_disjoint_committed_delete() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());

    let ds = TableStore::write_dataset(&uri, numbered_person_batch(0..100))
        .await
        .unwrap();
    let staged = store
        .stage_delete(&ds, ident("age").lt(lit(10)))
        .await
        .unwrap()
        .expect("delete should match rows");

    DeleteBuilder::new(Arc::new(ds.clone()), "age >= 10 AND age < 20")
        .execute()
        .await
        .unwrap();

    let committed = store
        .commit_staged(Arc::new(ds.clone()), staged)
        .await
        .unwrap();
    assert_eq!(committed.count_rows(None).await.unwrap(), 80);
}

/// Regression for PR #229: `commit_staged` must skip Lance's per-commit
/// auto-cleanup hook. A graph created BEFORE the v7 bump (6.0.1 defaulted
/// `WriteParams::auto_cleanup` ON) carries `lance.auto_cleanup.*` config on its
/// datasets that `auto_cleanup = None` on new writes cannot retroactively clear;
/// Lance's hook fires off that *stored* config at commit time. Without the skip,
/// the engine's own writes would GC the versions `__manifest` pins for
/// snapshots/time-travel. (The substrate negative control — that the config
/// really does GC without the skip — lives in
/// `lance_surface_guards.rs::skip_auto_cleanup_suppresses_version_gc`.)
#[tokio::test]
async fn commit_staged_skips_auto_cleanup_so_pinned_versions_survive() {
    use std::collections::HashMap;

    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());

    let mut ds = TableStore::write_dataset(&uri, person_batch(&[("seed", Some(0))]))
        .await
        .unwrap();
    let v1 = ds.version().version;

    // Simulate a pre-bump dataset: aggressive legacy auto_cleanup config (fire on
    // every commit, delete anything older than now).
    let mut cfg = HashMap::new();
    cfg.insert("lance.auto_cleanup.interval".to_string(), "1".to_string());
    cfg.insert(
        "lance.auto_cleanup.older_than".to_string(),
        "0ms".to_string(),
    );
    ds.update_config(cfg).await.unwrap();

    // Several writes through the engine's staged commit path.
    for i in 0..5i32 {
        let name = format!("p{i}");
        let staged = store
            .stage_append(&ds, person_batch(&[(name.as_str(), Some(i))]), &[])
            .await
            .unwrap();
        ds = store
            .commit_staged(Arc::new(ds.clone()), staged)
            .await
            .unwrap();
    }

    // `commit_staged` sets `with_skip_auto_cleanup(true)`, so the legacy config
    // must NOT have GC'd the `__manifest`-pinned create version.
    assert!(
        ds.checkout_version(v1).await.is_ok(),
        "commit_staged must skip Lance auto-cleanup so a pre-bump graph's pinned \
         v{v1} survives; it was GC'd"
    );
}

#[test]
fn compaction_blob_batch_rows_bounds_one_batch() {
    use crate::table_store::{
        COMPACTION_BLOB_BATCH_BYTES as BUDGET, COMPACTION_MAX_BATCH_ROWS as MAX_ROWS,
        compaction_blob_batch_rows,
    };
    assert_eq!(compaction_blob_batch_rows(0), MAX_ROWS, "no Blob bytes");
    assert_eq!(compaction_blob_batch_rows(1), MAX_ROWS, "clamped high");
    assert_eq!(compaction_blob_batch_rows(BUDGET / 32), 32, "the quotient");
    assert_eq!(compaction_blob_batch_rows(BUDGET + 1), 1, "clamped low");
    assert_eq!((BUDGET, MAX_ROWS), (32 << 20, 8192));
    assert_eq!(compaction_blob_batch_rows(4096), 8192);
    assert_eq!(compaction_blob_batch_rows(4097), 8190);
    assert_eq!(compaction_blob_batch_rows(BUDGET), 1);
    assert_eq!(compaction_blob_batch_rows(BUDGET / 2 + 1), 1);
    assert_eq!(compaction_blob_batch_rows(BUDGET / 2), 2);
}

/// Lance applies a per-run source budget only to the tasks its own planner
/// returns, so the dropped-column tasks the graph planner appends would run
/// outside it: options that set any budget are refused before planning. A
/// plan is executed against the version it was made for: optimize plans a
/// table once, measures that plan and hands it to staging, which refuses a
/// plan of any other version instead of rewriting fragments it never chose.
#[tokio::test]
async fn table_compaction_planning_refuses_source_budgets() {
    use crate::table_store::MaintenanceBudget;
    use lance::dataset::optimize::CompactionOptions;

    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let mut ds = TableStore::write_dataset(&uri, person_batch(&[("alice", Some(30))]))
        .await
        .unwrap();

    let unbudgeted = TableStore::plan_table_compaction(&ds, &CompactionOptions::default()).await;
    assert!(unbudgeted.is_ok(), "{unbudgeted:?}");
    let stale = unbudgeted.unwrap();
    let planned_at = ds.manifest.version;
    lance_append_inline_local(&mut ds, person_batch(&[("bob", Some(31))])).await;
    assert_ne!(ds.manifest.version, planned_at);
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());
    match store
        .stage_compaction(&ds, stale, &MaintenanceBudget::new(1))
        .await
    {
        Err(OmniError::Manifest(manifest))
            if manifest.kind == crate::error::ManifestErrorKind::Internal => {}
        Err(other) => panic!("a plan of another version must be refused, got {other}"),
        Ok(_) => panic!("a plan of another version was staged"),
    }

    let budgets = [
        CompactionOptions {
            max_source_fragments: Some(1),
            ..CompactionOptions::default()
        },
        CompactionOptions {
            max_source_rows: Some(1),
            ..CompactionOptions::default()
        },
        CompactionOptions {
            max_source_bytes: Some(1),
            ..CompactionOptions::default()
        },
    ];
    for options in budgets {
        match TableStore::plan_table_compaction(&ds, &options).await {
            Err(OmniError::Manifest(manifest))
                if manifest.kind == crate::error::ManifestErrorKind::Internal => {}
            other => panic!("a source budget must be refused, got {other:?}"),
        }
    }
}

/// The schema-evolution planner reads only the manifest: renames and drops
/// plan one Project, additions one Merge, both a Project then a Merge, an
/// unchanged schema nothing; every change that would need a rewrite refuses.
#[tokio::test]
async fn schema_evolution_plans_metadata_only_steps_and_refuses_rewrites() {
    use crate::db::STABLE_PROPERTY_ID_METADATA_KEY as MARKER;

    fn pk_id() -> Field {
        Field::new("id", DataType::Utf8, false).with_metadata(
            [(LANCE_UNENFORCED_PRIMARY_KEY.to_string(), "true".to_string())]
                .into_iter()
                .collect(),
        )
    }
    fn marked(name: &str, data_type: DataType, nullable: bool, id: &str) -> Field {
        Field::new(name, data_type, nullable)
            .with_metadata([(MARKER.to_string(), id.to_string())].into_iter().collect())
    }
    fn renames(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(from, to)| (from.to_string(), to.to_string()))
            .collect()
    }

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("evolve.lance");
    let schema = Arc::new(Schema::new(vec![
        pk_id(),
        marked("age", DataType::Int32, true, "1"),
        marked("note", DataType::Utf8, true, "2"),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["a", "b"])),
            Arc::new(Int32Array::from(vec![Some(1), None])),
            Arc::new(StringArray::from(vec![Some("x"), None])),
        ],
    )
    .unwrap();
    let ds = Dataset::write(
        arrow_array::RecordBatchIterator::new(vec![Ok(batch)], schema.clone()),
        uri.to_str().unwrap(),
        Some(lance::dataset::WriteParams {
            enable_stable_row_ids: true,
            data_storage_version: Some(lance_file::version::LanceFileVersion::V2_2),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());
    let age_id = ds.schema().field("age").unwrap().id;
    let max_id = ds.manifest.max_field_id();

    let mut unchanged = TableStore::plan_schema_evolution(&ds, &schema, &[]).unwrap();
    assert!(unchanged.project.is_none() && unchanged.merge.is_none());
    assert!(
        store
            .stage_schema_evolution(&ds, &mut unchanged)
            .await
            .unwrap()
            .is_none()
    );

    let renamed = Schema::new(vec![pk_id(), marked("years", DataType::Int32, true, "1")]);
    let mut plan =
        TableStore::plan_schema_evolution(&ds, &renamed, &renames(&[("age", "years")])).unwrap();
    assert!(plan.merge.is_none());
    let project = plan.project.clone().unwrap();
    assert_eq!(project.field("years").unwrap().id, age_id);
    assert!(project.field("note").is_none());
    let staged = store
        .stage_schema_evolution(&ds, &mut plan)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        staged.transaction.operation,
        Operation::Project {
            preserves_nullability: true,
            ..
        }
    ));
    assert_eq!(staged.transaction.read_version, ds.version().version);
    // The plan is consumed; a step staged against a dataset the previous
    // step did not leave refuses.
    assert!(plan.project.is_none());
    let error = store
        .stage_schema_evolution(&ds, &mut plan)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("not the ones the plan expects"),
        "{error}"
    );

    let added = Schema::new(vec![
        pk_id(),
        marked("age", DataType::Int32, true, "1"),
        marked("city", DataType::Utf8, true, "3"),
        marked("note", DataType::Utf8, true, "2"),
    ]);
    let mut plan = TableStore::plan_schema_evolution(&ds, &added, &[]).unwrap();
    assert!(plan.project.is_none());
    let merge = plan.merge.clone().unwrap();
    assert_eq!(
        merge
            .fields
            .iter()
            .map(|field| field.name.as_str())
            .collect::<Vec<_>>(),
        ["id", "age", "city", "note"],
        "the evolved schema keeps the target's column order"
    );
    assert_eq!(merge.field("city").unwrap().id, max_id + 1);
    let staged = store
        .stage_schema_evolution(&ds, &mut plan)
        .await
        .unwrap()
        .unwrap();
    match &staged.transaction.operation {
        Operation::Merge { fragments, .. } => {
            assert_eq!(fragments.as_slice(), ds.manifest.fragments.as_slice())
        }
        other => panic!("expected a Merge, got {other:?}"),
    }

    let both = Schema::new(vec![
        pk_id(),
        marked("city", DataType::Utf8, true, "3"),
        marked("years", DataType::Int32, true, "1"),
    ]);
    let plan =
        TableStore::plan_schema_evolution(&ds, &both, &renames(&[("age", "years")])).unwrap();
    let project = plan.project.unwrap();
    assert_eq!(
        project
            .fields
            .iter()
            .map(|field| field.name.as_str())
            .collect::<Vec<_>>(),
        ["id", "years"],
        "the Project carries the renames and drops, the Merge the additions"
    );
    assert!(plan.merge.unwrap().field("city").is_some());

    let refusals = [
        (
            Schema::new(vec![pk_id(), marked("age", DataType::Int64, true, "1")]),
            Vec::new(),
            "without a rewrite",
        ),
        (
            Schema::new(vec![pk_id(), marked("age", DataType::Int64, false, "1")]),
            Vec::new(),
            "without a rewrite",
        ),
        (
            Schema::new(vec![
                pk_id(),
                marked("age", DataType::Int32, true, "1"),
                marked("city", DataType::Utf8, false, "3"),
            ]),
            Vec::new(),
            "is not nullable",
        ),
        (
            Schema::new(vec![pk_id(), marked("age", DataType::Int32, true, "9")]),
            Vec::new(),
            "carries property identity 1, not 9",
        ),
        (
            Schema::new(vec![pk_id(), marked("years", DataType::Int32, true, "1")]),
            renames(&[("ghost", "years")]),
            "which the dataset does not have",
        ),
    ];
    for (target, renames, expected) in refusals {
        let error = TableStore::plan_schema_evolution(&ds, &target, &renames).unwrap_err();
        assert!(
            error.to_string().contains(expected),
            "expected '{expected}', got: {error}"
        );
    }

    // #721: making a nullable column required is metadata only, and the
    // Project commit it plans stops preserving nullability.
    let tightened = Schema::new(vec![pk_id(), marked("age", DataType::Int32, false, "1")]);
    let plan = TableStore::plan_schema_evolution(&ds, &tightened, &[]).unwrap();
    assert!(
        plan.tightens,
        "a nullable to required column is a tightening"
    );
    assert!(plan.merge.is_none());
    assert!(plan.project.is_some());

    // A column written before property markers existed adopts its identity
    // from the target, as the replaced full-table rewrite did.
    let unmarked_schema = Arc::new(Schema::new(vec![
        pk_id(),
        Field::new("age", DataType::Int32, true),
    ]));
    let unmarked = Dataset::write(
        arrow_array::RecordBatchIterator::new(
            vec![Ok(RecordBatch::try_new(
                unmarked_schema.clone(),
                vec![
                    Arc::new(StringArray::from(vec!["a"])),
                    Arc::new(Int32Array::from(vec![Some(1)])),
                ],
            )
            .unwrap())],
            unmarked_schema,
        ),
        dir.path().join("unmarked.lance").to_str().unwrap(),
        Some(lance::dataset::WriteParams {
            enable_stable_row_ids: true,
            data_storage_version: Some(lance_file::version::LanceFileVersion::V2_2),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    let marked_target = Schema::new(vec![pk_id(), marked("age", DataType::Int32, true, "1")]);
    let adopted = TableStore::plan_schema_evolution(&unmarked, &marked_target, &[])
        .unwrap()
        .project
        .unwrap();
    assert_eq!(
        adopted
            .field("age")
            .unwrap()
            .metadata
            .get(MARKER)
            .map(String::as_str),
        Some("1")
    );
    assert_eq!(
        adopted.field("age").unwrap().id,
        unmarked.schema().field("age").unwrap().id
    );
}

/// Issue #1298: Lance keeps an index as segments under one name and serves a
/// scan from their union (`scalar_index_info`, `unindexed_fragments`). A BTREE
/// whose delta segment covers the appended fragment covers the table, as the
/// planner's index facts say. The run-time key-column check read only the
/// first segment it found and the lag report judged each segment alone, so
/// both reported uncovered rows. `run_time_key_coverage_agrees_with_the_plan_facts`
/// (`engine/plan_source/indexes.rs`) pins the shared rule on synthetic
/// metadata; this test builds the segments with Lance itself.
#[tokio::test]
async fn segments_of_one_btree_cover_together_issue_1298() {
    use arrow_array::RecordBatchIterator;
    use lance::dataset::{WriteMode, WriteParams};
    use lance::index::DatasetIndexExt;
    use lance_index::IndexType;
    use lance_index::optimize::OptimizeOptions;
    use lance_index::scalar::ScalarIndexParams;

    async fn write(uri: &str, ids: &[&str], mode: WriteMode) -> Dataset {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(ids.to_vec()))],
        )
        .unwrap();
        let params = WriteParams {
            mode,
            enable_stable_row_ids: true,
            ..Default::default()
        };
        let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
        Dataset::write(reader, uri, Some(params)).await.unwrap()
    }

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("segments.lance");
    let uri = uri.to_str().unwrap();
    let mut ds = write(uri, &["a", "b"], WriteMode::Create).await;
    ds.create_index_builder(&["id"], IndexType::BTree, &ScalarIndexParams::default())
        .name("id_idx".to_string())
        .await
        .unwrap();
    write(uri, &["c"], WriteMode::Append).await;
    let mut ds = Dataset::open(uri).await.unwrap();
    ds.optimize_indices(&OptimizeOptions::append())
        .await
        .unwrap();

    let indices = ds.load_indices().await.unwrap();
    let segments: Vec<_> = indices
        .iter()
        .filter(|index| index.name == "id_idx")
        .collect();
    assert_eq!(segments.len(), 2, "append leaves a delta segment");
    assert!(
        segments.iter().all(|segment| segment
            .fragment_bitmap
            .as_ref()
            .is_some_and(|bitmap| bitmap.len() == 1)),
        "each segment covers one of the two fragments"
    );

    assert_eq!(
        crate::dataset_index::key_column_index_coverage(&ds, "id")
            .await
            .unwrap(),
        crate::dataset_index::IndexCoverage::Indexed
    );
    assert!(
        !crate::dataset_index::has_unindexed_fragments(&ds)
            .await
            .unwrap()
    );
}

/// #1385: a full-text or vector build waits until every BTREE build has
/// released its permit, and a BTREE requested after it waits behind it
/// instead of overtaking it.
#[tokio::test]
async fn index_build_limit_runs_a_lone_build_after_every_shared_one_issue_1385() {
    use futures::FutureExt;
    use lance_index::IndexType;

    let limit = crate::table_store::MaintenanceBudget::new(2);
    assert_eq!(limit.width(), 2);
    assert_eq!(
        crate::table_store::MaintenanceBudget::new(usize::MAX).width(),
        tokio::sync::Semaphore::MAX_PERMITS.min(u32::MAX as usize),
        "a width beyond the semaphore is clamped, so a lone build still takes every permit"
    );
    let first = limit.permit_for(IndexType::BTree).await.unwrap();
    let second = limit.permit_for(IndexType::BTree).await.unwrap();

    let mut alone = Box::pin(limit.permit_for(IndexType::Inverted));
    assert!(
        (&mut alone).now_or_never().is_none(),
        "a lone build waits for both BTREEs"
    );
    let mut later = Box::pin(limit.permit_for(IndexType::BTree));
    drop(first);
    assert!(
        (&mut alone).now_or_never().is_none(),
        "one BTREE is still running"
    );
    assert!(
        (&mut later).now_or_never().is_none(),
        "a later BTREE does not overtake the waiting lone build"
    );
    drop(second);
    let held = alone.await.unwrap();
    assert!(
        (&mut later).now_or_never().is_none(),
        "no BTREE runs beside a lone build"
    );
    drop(held);
    let _permit = later.await.unwrap();
    assert!(
        limit.permit_for(IndexType::Vector).now_or_never().is_none(),
        "a vector build also runs alone"
    );

    // An optimize run's budget is its rewrite width (8 on the direct path):
    // a BTREE takes a share of it, so still at most four build at once.
    let wide = crate::table_store::MaintenanceBudget::new(8);
    let mut held = Vec::new();
    for _ in 0..crate::table_store::INDEX_BUILD_CONCURRENCY {
        held.push(wide.permit_for(IndexType::BTree).await.unwrap());
    }
    assert!(
        wide.permit_for(IndexType::BTree).now_or_never().is_none(),
        "a fifth BTREE waits in a budget of eight"
    );
    drop(held);
    assert!(
        crate::table_store::MaintenanceBudget::new(1)
            .permit_for(IndexType::BTree)
            .now_or_never()
            .is_some(),
        "a budget of one, the served path's, still admits a BTREE"
    );
}

/// #1385: the first specification fails. At most the initial window can
/// enter Lance's builder before that error ends the batch.
#[tokio::test]
async fn stage_create_indices_stops_at_the_first_failed_build_issue_1385() {
    use crate::instrumentation::{IndexBuildProbes, with_index_build_probes};

    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/stop.lance", dir.path().to_str().unwrap());
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());
    let ds = TableStore::write_dataset(&uri, person_batch(&[("a", Some(1)), ("b", Some(2))]))
        .await
        .unwrap();
    let mut specs = vec![IndexBuildSpec::BTree {
        column: "no_such_column".to_string(),
        name: None,
    }];
    specs.extend((0..4).map(|i| IndexBuildSpec::BTree {
        column: SYSTEM_COLUMNS_V3.id.to_string(),
        name: Some(format!("id_btree_{i}")),
    }));

    let limit = crate::table_store::MaintenanceBudget::new(2);
    let probes = IndexBuildProbes::rendezvous(1);
    let observed = probes.clone();
    let Err(error) =
        with_index_build_probes(probes, store.stage_create_indices(&ds, &specs, &limit)).await
    else {
        panic!("a build on a missing column fails the batch");
    };
    assert!(
        error.to_string().contains("no_such_column"),
        "the batch fails with the first build's error: {error}"
    );
    assert!(
        observed.entered() <= 2,
        "no build starts after the failed one; {} of 5 builds entered",
        observed.entered()
    );
    assert_eq!(
        ds.version().version,
        Dataset::open(&uri).await.unwrap().version().version,
        "a failed batch moves nothing"
    );
}

/// #1384: a table's compaction tasks run at once, as Lance's own
/// `compact_files` runs them, instead of one after another. Each task waits
/// at a two-party rendezvous inside its execution, so tasks that never
/// overlap time out instead of passing on equal results.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compaction_runs_a_tables_tasks_concurrently_issue_1384() {
    use crate::instrumentation::{OptimizeStepProbes, with_optimize_step_probes};
    use crate::table_store::MaintenanceBudget;
    use lance::dataset::optimize::CompactionOptions;

    let dir = tempfile::tempdir().unwrap();
    let uri = format!("{}/people.lance", dir.path().to_str().unwrap());
    let mut ds = TableStore::write_dataset(&uri, person_batch(&[("p0", Some(0))]))
        .await
        .unwrap();
    for id in 1..4 {
        lance_append_inline_local(&mut ds, person_batch(&[(&format!("p{id}"), Some(id))])).await;
    }
    assert_eq!(ds.get_fragments().len(), 4);
    let store = TableStore::new(dir.path().to_str().unwrap(), test_session());
    // Two rows per output fragment: Lance plans two tasks of two fragments.
    let options = CompactionOptions {
        target_rows_per_fragment: 2,
        ..CompactionOptions::default()
    };
    let plan = TableStore::plan_table_compaction(&ds, &options)
        .await
        .unwrap();
    assert_eq!(plan.num_tasks(), 2, "the layout plans two tasks");

    let probes = OptimizeStepProbes::rendezvous(2);
    let staged = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        with_optimize_step_probes(
            probes.clone(),
            store.stage_compaction(&ds, plan.clone(), &MaintenanceBudget::new(2)),
        ),
    )
    .await
    .expect("a table's two compaction tasks never ran at the same time")
    .unwrap()
    .expect("the plan has work");
    assert_eq!(probes.entered(), 2);
    assert_eq!(probes.peak_in_flight(), 2);

    // Fragment ids follow task order, as when the tasks ran one by one.
    let Operation::Rewrite { groups, .. } = &staged.staged.transaction.operation else {
        panic!("compaction stages a Rewrite");
    };
    let old = groups
        .iter()
        .map(|group| group.old_fragments.iter().map(|f| f.id).collect::<Vec<_>>())
        .collect::<Vec<_>>();
    let new = groups
        .iter()
        .map(|group| group.new_fragments.iter().map(|f| f.id).collect::<Vec<_>>())
        .collect::<Vec<_>>();
    assert_eq!(old, vec![vec![0, 1], vec![2, 3]]);
    assert_eq!(new, vec![vec![4], vec![5]]);

    // A budget of one, the served path's, still runs them one at a time.
    let probes = OptimizeStepProbes::rendezvous(1);
    with_optimize_step_probes(
        probes.clone(),
        store.stage_compaction(&ds, plan, &MaintenanceBudget::new(1)),
    )
    .await
    .unwrap()
    .expect("the plan has work");
    assert_eq!(probes.entered(), 2);
    assert_eq!(probes.peak_in_flight(), 1);
}

/// #1384: one `MaintenanceBudget` bounds every heavy step taken through it,
/// not only compaction tasks. Two tables' compaction tasks (two each) and two
/// other tables' index links (each the fold of a lagging index) run within
/// one budget of two, and never more than two execute at once. Each step
/// waits at a two-party rendezvous, so a budget that serialized the steps
/// would time out, and a step outside the budget (or a budget per table)
/// would raise the peak above two. This test wires the steps itself; that
/// optimize takes each table's compaction tasks, index fold and index build
/// through its run's one budget is owned by
/// `db::omnigraph::optimize::tests::optimize_takes_every_tables_heavy_steps_through_one_budget_issue_1384`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn optimize_steps_of_several_tables_share_one_budget_issue_1384() {
    use crate::instrumentation::{OptimizeStepProbes, with_optimize_step_probes};
    use crate::table_store::MaintenanceBudget;
    use lance::dataset::optimize::CompactionOptions;
    use lance::index::DatasetIndexExt;
    use lance_index::IndexType;
    use lance_index::scalar::ScalarIndexParams;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap();
    let store = TableStore::new(root, test_session());
    // Four one-row fragments: two compaction tasks of two fragments each.
    let compactable = |name: &'static str| async move {
        let uri = format!("{root}/{name}.lance");
        let mut ds = TableStore::write_dataset(&uri, person_batch(&[("p0", Some(0))]))
            .await
            .unwrap();
        for id in 1..4 {
            lance_append_inline_local(&mut ds, person_batch(&[(&format!("p{id}"), Some(id))]))
                .await;
        }
        ds
    };
    // An id BTREE over the first fragment, then an appended fragment it does
    // not cover: the fold rebuilds it.
    let lagging = |name: &'static str| async move {
        let uri = format!("{root}/{name}.lance");
        let mut ds = TableStore::write_dataset(&uri, person_pk_batch(&[("alice", Some(30))]))
            .await
            .unwrap();
        ds.create_index_builder(
            &[SYSTEM_COLUMNS_V3.id],
            IndexType::BTree,
            &ScalarIndexParams::default(),
        )
        .name("id_idx".to_string())
        .await
        .unwrap();
        let ds = Dataset::open(&uri).await.unwrap();
        TableStore::append_or_create_batch(&uri, Some(ds), person_pk_batch(&[("bob", None)]))
            .await
            .unwrap()
    };
    let (first, second) = (compactable("first").await, compactable("second").await);
    let (third, fourth) = (lagging("third").await, lagging("fourth").await);
    let options = CompactionOptions {
        target_rows_per_fragment: 2,
        ..CompactionOptions::default()
    };
    let mut plans = Vec::new();
    for ds in [&first, &second] {
        let plan = TableStore::plan_table_compaction(ds, &options)
            .await
            .unwrap();
        assert_eq!(plan.num_tasks(), 2, "the layout plans two tasks");
        plans.push(plan);
    }
    let second_plan = plans.pop().unwrap();
    let first_plan = plans.pop().unwrap();

    let limit = MaintenanceBudget::new(2);
    let probes = OptimizeStepProbes::rendezvous(2);
    let (first, second, third, fourth) = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        with_optimize_step_probes(probes.clone(), async {
            tokio::join!(
                store.stage_compaction(&first, first_plan, &limit),
                store.stage_compaction(&second, second_plan, &limit),
                store.stage_index_fold(&third, &limit),
                store.stage_index_fold(&fourth, &limit),
            )
        }),
    )
    .await
    .expect("the run's steps never ran two at a time");
    assert!(first.unwrap().is_some() && second.unwrap().is_some());
    assert!(third.unwrap().staged.is_some() && fourth.unwrap().staged.is_some());
    assert_eq!(probes.entered(), 6, "four compaction tasks and two folds");
    assert_eq!(
        probes.peak_in_flight(),
        2,
        "the steps of every table share the budget of two"
    );
}

/// A lagging vector index is rebuilt whole. A column Lance cannot train (no
/// finite, non-null vector left to train on: its typed `Unprocessable`) is
/// skipped and reported, with the other lagging indexes still staged; any
/// other failure of the rebuild is an error, so a storage fault is never
/// reported as a column that cannot train.
#[tokio::test]
async fn index_fold_skips_only_a_vector_column_that_cannot_train() {
    use arrow_array::{BooleanArray, FixedSizeListArray, Float32Array};
    use arrow_schema::FieldRef;
    use lance::index::DatasetIndexExt;
    use lance::index::vector::VectorIndexParams;
    use lance_index::IndexType;
    use lance_index::scalar::ScalarIndexParams;
    use lance_linalg::distance::MetricType;

    const DIMENSION: usize = 4;
    let item: FieldRef = Arc::new(Field::new("item", DataType::Float32, true));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new(
            "embedding",
            DataType::FixedSizeList(item.clone(), DIMENSION as i32),
            true,
        ),
    ]));
    // Rows `first..first + rows`, with a vector when `with_vectors`.
    let batch = |first: usize, rows: usize, with_vectors: bool| {
        let ids = StringArray::from(
            (first..first + rows)
                .map(|row| format!("v{row}"))
                .collect::<Vec<_>>(),
        );
        let validity = BooleanArray::from(vec![with_vectors; rows]);
        let vectors = FixedSizeListArray::new(
            item.clone(),
            DIMENSION as i32,
            Arc::new(Float32Array::from(
                (0..rows * DIMENSION)
                    .map(|value| (first * DIMENSION + value) as f32)
                    .collect::<Vec<_>>(),
            )),
            Some(validity.values().clone().into()),
        );
        RecordBatch::try_new(schema.clone(), vec![Arc::new(ids), Arc::new(vectors)]).unwrap()
    };

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap();
    let store = TableStore::new(root, test_session());
    // An embedding vector index and an id BTREE over the
    // first fragment, then an appended fragment no index covers: each lags.
    let lagging = |name: &'static str, appended_vectors: bool| {
        let batch = &batch;
        async move {
            let uri = format!("{root}/{name}.lance");
            let mut ds = TableStore::write_dataset(&uri, batch(0, 8, true))
                .await
                .unwrap();
            ds.create_index_builder(&["id"], IndexType::BTree, &ScalarIndexParams::default())
                .name("id_idx".to_string())
                .await
                .unwrap();
            ds.create_index_builder(
                &["embedding"],
                IndexType::Vector,
                &VectorIndexParams::ivf_flat(1, MetricType::L2),
            )
            .name("embedding_idx".to_string())
            .await
            .unwrap();
            let ds = Dataset::open(&uri).await.unwrap();
            let ds =
                TableStore::append_or_create_batch(&uri, Some(ds), batch(8, 4, appended_vectors))
                    .await
                    .unwrap();
            (uri, ds)
        }
    };

    // The indexed rows are deleted and the appended ones hold no vector: the
    // vector index lags over a column with nothing to train on.
    let (uri, mut untrainable) = lagging("untrainable", false).await;
    let indexed = (0..8)
        .map(|row| format!("'v{row}'"))
        .collect::<Vec<_>>()
        .join(", ");
    untrainable
        .delete(&format!("id IN ({indexed})"))
        .await
        .unwrap();
    let untrainable = Dataset::open(&uri).await.unwrap();
    assert_eq!(untrainable.count_rows(None).await.unwrap(), 4);
    let budget = super::MaintenanceBudget::new(1);
    let reconciliation = store
        .stage_index_reconciliation(&untrainable, &[], &budget)
        .await
        .unwrap();
    assert_eq!(reconciliation.skipped.len(), 1, "the vector column");
    let (column, reason) = &reconciliation.skipped[0];
    assert_eq!(column, "embedding");
    assert!(reason.contains("KMeans cannot train"), "{reason}");
    assert_eq!(
        reconciliation.refreshed,
        vec![super::RefreshedIndex {
            column: "id".to_string(),
            vector: false,
            family: Some(omnigraph_core::dataset_index::ScalarIndexFamily::BTree),
        }],
        "the lagging BTREE is still rebuilt"
    );
    assert!(reconciliation.staged.is_some());

    // The trainable vector comes first in index-name order. With a width
    // of one, its missing fragment must stop the fold before the BTREE starts.
    let (uri, faulted) = lagging("faulted", true).await;
    let appended = faulted
        .get_fragments()
        .into_iter()
        .max_by_key(|fragment| fragment.id())
        .unwrap();
    let data_file = appended.metadata().files[0].path.clone();
    std::fs::remove_file(format!("{uri}/data/{data_file}")).unwrap();
    let probes = crate::instrumentation::IndexBuildProbes::rendezvous(1);
    let result = crate::instrumentation::with_index_build_probes(
        probes.clone(),
        store.stage_index_reconciliation(&faulted, &[], &budget),
    )
    .await;
    assert_eq!(probes.entered(), 0, "the later BTREE build must not start");
    let error = match result {
        Ok(reconciliation) => panic!(
            "a rebuild that could not read its rows was reported as skipped {:?}",
            reconciliation.skipped
        ),
        Err(error) => error,
    };
    assert!(
        error
            .to_string()
            .contains("stage_index_fold: fold index 'embedding_idx'"),
        "{error}"
    );
}

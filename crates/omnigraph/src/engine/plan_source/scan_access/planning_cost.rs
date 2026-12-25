//! Cold planning, execution and storage-format seams are not observable in a GQT plan claim.
use super::*;
use arrow_array::{ArrayRef, Int32Array, RecordBatch, RecordBatchIterator, StringArray};
use futures::{TryStreamExt, stream::BoxStream};
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::transaction::{DataOverlayGroup, Operation, Transaction};
use lance::dataset::{CommitBuilder, WriteParams};
use lance::index::DatasetIndexExt;
use lance::io::WrappingObjectStore;
use lance_file::{version::LanceFileVersion, writer::FileWriterOptions};
use lance_index::{IndexType, scalar::ScalarIndexParams};
use lance_io::object_store::{ObjectStore as LanceStore, ObjectStoreParams, ObjectStoreRegistry};
use lance_io::utils::CachedFileSize;
use lance_table::format::DataFile;
use lance_table::format::overlay::{DataOverlayFile, OverlayCoverage};
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as StoreResult, path::Path,
};
use omnigraph_compiler::ir::{IRExpr, ParamMap};
use omnigraph_compiler::query::value::{CompOp, Literal};
use omnigraph_compiler::{ExprType, ScalarType};
use std::collections::BTreeMap;
use std::sync::Mutex;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
struct Cost {
    requests: u64,
    bytes: u64,
}
fn total(costs: &Costs) -> Cost {
    costs.values().fold(Cost::default(), |mut total, cost| {
        total.requests += cost.requests;
        total.bytes += cost.bytes;
        total
    })
}
fn manifest_budget(kind: &str) -> Cost {
    Cost {
        requests: 2,
        bytes: match kind {
            "modern" => 855,
            "overlay" => 894,
            "legacy" => 920,
            _ => panic!("unknown fixture"),
        },
    }
}
type Costs = BTreeMap<&'static str, Cost>;
#[derive(Debug, Clone, Default)]
struct Tracker(Arc<Mutex<Costs>>);
impl Tracker {
    fn record(&self, path: &Path, bytes: u64) {
        let path = path.as_ref();
        let class = if path.contains("/_versions/") || path.ends_with(".manifest") {
            "manifest"
        } else if path.contains("/external-rowids-") {
            "row_ids"
        } else if path.contains("/_deletions/") {
            "deletions"
        } else if path.contains("/_indices/") {
            "index"
        } else if path.contains("/data/") {
            "data"
        } else {
            "other"
        };
        let mut costs = self.0.lock().unwrap();
        let cost = costs.entry(class).or_default();
        cost.requests += 1;
        cost.bytes += bytes;
    }
    fn drain(&self) -> Costs {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}
impl WrappingObjectStore for Tracker {
    fn wrap_paginated(
        &self,
        _: &str,
        _original: Arc<dyn object_store::list::PaginatedListStore>,
    ) -> Option<Arc<dyn object_store::list::PaginatedListStore>> {
        // Keep listings on the wrapped path so faults and request accounting apply.
        None
    }

    fn wrap(&self, _: &str, target: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        Arc::new(TrackingStore {
            target,
            tracker: self.clone(),
        })
    }
}
#[derive(Debug)]
struct TrackingStore {
    target: Arc<dyn ObjectStore>,
    tracker: Tracker,
}
impl std::fmt::Display for TrackingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PlanningCost({})", self.target)
    }
}
#[async_trait::async_trait]
impl ObjectStore for TrackingStore {
    async fn get_opts(&self, path: &Path, options: GetOptions) -> StoreResult<GetResult> {
        let head = options.head;
        let result = self.target.get_opts(path, options).await;
        let bytes = if head {
            0
        } else {
            result
                .as_ref()
                .map_or(0, |result| result.range.end - result.range.start)
        };
        self.tracker.record(path, bytes);
        result
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        self.tracker.record(&prefix.cloned().unwrap_or_default(), 0);
        self.target.list(prefix)
    }
    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        self.tracker.record(&prefix.cloned().unwrap_or_default(), 0);
        self.target.list_with_offset(prefix, offset)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        self.tracker.record(&prefix.cloned().unwrap_or_default(), 0);
        self.target.list_with_delimiter(prefix).await
    }
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> StoreResult<PutResult> {
        self.target.put_opts(path, payload, options).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        self.target.put_multipart_opts(path, options).await
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, StoreResult<Path>>,
    ) -> BoxStream<'static, StoreResult<Path>> {
        self.target.delete_stream(paths)
    }
    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> StoreResult<()> {
        self.target.copy_opts(from, to, options).await
    }
}
fn reader(batch: RecordBatch) -> impl arrow_array::RecordBatchReader + Send + 'static {
    let schema = batch.schema();
    RecordBatchIterator::new(vec![Ok(batch)], schema)
}
async fn commit(ds: Dataset, op: Operation) -> Dataset {
    let version = ds.version().version;
    CommitBuilder::new(Arc::new(ds))
        .execute(Transaction::new(version, op, None))
        .await
        .unwrap()
}
async fn fixture(uri: &str, schema: Arc<Schema>, legacy: bool) -> Dataset {
    let batch = RecordBatch::try_new(
        schema.clone(),
        schema
            .fields()
            .iter()
            .map(|field| match field.name().as_str() {
                "__id" => Arc::new(StringArray::from_iter_values(
                    (0..12).map(|i| format!("p{i}")),
                )) as ArrayRef,
                "age" => {
                    Arc::new(Int32Array::from_iter_values((0..12).map(|i| i * 10))) as ArrayRef
                }
                name => panic!("unexpected field {name}"),
            })
            .collect(),
    )
    .unwrap();
    let mut ds = Dataset::write(
        reader(batch),
        uri,
        Some(WriteParams {
            enable_stable_row_ids: true,
            max_rows_per_file: 6,
            data_storage_version: Some(if legacy {
                LanceFileVersion::Legacy
            } else {
                LanceFileVersion::V2_2
            }),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    ds.create_index(
        &["age"],
        IndexType::BTree,
        Some("age_idx".into()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .unwrap();
    if legacy {
        let current = ds
            .load_indices()
            .await
            .unwrap()
            .iter()
            .find(|index| index.name == "age_idx")
            .unwrap()
            .clone();
        let mut old = current.clone();
        old.index_details = None;
        old.index_version = 0;
        ds = commit(
            ds,
            Operation::CreateIndex {
                new_indices: vec![old],
                removed_indices: vec![current],
            },
        )
        .await;
    }
    ds
}
async fn overlay(mut ds: Dataset, uri: &str) -> Dataset {
    ds.delete("__id = 'p2'").await.unwrap();
    assert!(ds.manifest().fragments[0].deletion_file.is_some());
    let (store, base) = LanceStore::from_uri_and_params(
        Arc::new(ObjectStoreRegistry::default()),
        uri,
        &Default::default(),
    )
    .await
    .unwrap();
    // Keep the native inline row IDs. Lance 13 retired the external-range
    // representation that this fixture used to construct by hand; no Lance
    // writer emitted it. Overlay execution reads the deletion vector from storage.
    let fragment_id = ds.manifest().fragments[0].id;
    let field_id = ds.schema().field("age").unwrap().id;
    let filename = "age-overlay.lance";
    let version = ds.manifest().data_storage_format.lance_file_format();
    let writer = store
        .create(&base.clone().join("data").join(filename))
        .await
        .unwrap();
    let mut writer = lance_file::versions::create_writer(
        version,
        writer,
        ds.schema().project_by_ids(&[field_id], true),
        FileWriterOptions::default(),
    )
    .unwrap();
    writer
        .write_column(0, Arc::new(Int32Array::from(vec![999])) as ArrayRef)
        .await
        .unwrap();
    let summary = writer.finish().await.unwrap();
    let mut data_file = DataFile::new_unstarted(filename, version);
    data_file.fields = writer
        .field_id_to_column_indices()
        .iter()
        .map(|(field, _)| *field as i32)
        .collect::<Vec<_>>()
        .into();
    data_file.column_indices = writer
        .field_id_to_column_indices()
        .iter()
        .map(|(_, column)| *column as i32)
        .collect::<Vec<_>>()
        .into();
    data_file.file_size_bytes = CachedFileSize::new(summary.size_bytes);
    commit(
        ds,
        Operation::DataOverlay {
            groups: vec![DataOverlayGroup {
                fragment_id,
                overlays: vec![DataOverlayFile {
                    data_file,
                    coverage: OverlayCoverage::dense([1u32].into_iter().collect()),
                    committed_version: 0,
                }],
            }],
        },
    )
    .await
}

async fn tracked_dataset(uri: &str, version: u64) -> (Tracker, Dataset) {
    let tracker = Tracker::default();
    let ds = DatasetBuilder::from_uri(uri)
        .with_version(version)
        .with_session(Arc::new(lance::session::Session::default()))
        .with_store_params(ObjectStoreParams {
            object_store_wrapper: Some(Arc::new(tracker.clone())),
            ..Default::default()
        })
        .load()
        .await
        .unwrap();
    (tracker, ds)
}

fn age_filter(value: i64) -> Vec<IRExpr> {
    let ty = ExprType::Value {
        scalar: ScalarType::I32,
        list: false,
        nullable: false,
    };
    vec![IRExpr::comparison(
        IRExpr::PropAccess {
            variable: "p".into(),
            property: "age".into(),
            ty: ty.clone(),
        },
        CompOp::Eq,
        IRExpr::Literal(Literal::Integer(i128::from(value)), ty),
    )]
}

async fn measure(
    uri: &str,
    version: u64,
    catalog: &omnigraph_compiler::catalog::Catalog,
    value: i64,
    finalized: bool,
) -> (Costs, Costs, Vec<String>) {
    let (tracker, ds) = tracked_dataset(uri, version).await;
    assert!(!super::super::indexes::gather(&ds).await.unwrap().is_empty());
    let filters = age_filter(value);
    let params = ParamMap::new();
    let read =
        NodeRead::for_index_split(ds.clone(), "Person", true, &filters, &params, catalog, None)
            .unwrap();
    let (plan, filter) = read
        .plan_inspected(
            crate::engine::operators::lance_batch(1 << 20),
            &Default::default(),
        )
        .await
        .unwrap();
    if finalized {
        assert!(matches!(
            inspect(&plan, &ds, filter, None).await.unwrap(),
            ScanAccess::IndexProbe { .. }
        ));
    }
    let planning = tracker.drain();
    let planned_signature = super::tests::filter_signature(&plan);
    drop(plan);
    let plan = read.plan(None, |_| Ok(())).await.unwrap();
    assert_eq!(planned_signature, super::tests::filter_signature(&plan));
    let batches: Vec<RecordBatch> = lance_datafusion::exec::execute_plan(plan, Default::default())
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let execution = tracker.drain();
    let mut ids = Vec::new();
    for batch in batches {
        ids.extend(
            batch
                .column_by_name("__id")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .map(|id| id.unwrap().to_string()),
        );
    }
    ids.sort();
    (planning, execution, ids)
}
#[tokio::test]
async fn planning_cost_matches_one_cold_builder_for_modern_overlay_and_legacy() {
    let dir = tempfile::tempdir().unwrap();
    let db =
        crate::db::Omnigraph::init(dir.path().to_str().unwrap(), "node Person {\n age: I32\n}")
            .await
            .unwrap();
    let (_, catalog) = db
        .capture_read_view(crate::db::ReadTarget::branch("main"))
        .await
        .unwrap();
    for kind in ["modern", "overlay", "legacy"] {
        let authority = dir
            .path()
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .trim_start_matches('.');
        let uri = format!("shared-memory://planner-{authority}/{kind}");
        let mut ds = fixture(
            &uri,
            catalog.node_types["Person"].arrow_schema.clone(),
            kind == "legacy",
        )
        .await;
        if kind == "overlay" {
            ds = overlay(ds, &uri).await;
            if !cfg!(debug_assertions) {
                // Native overlays remain experimental in release; the modern
                // and legacy cases below still qualify ordinary cold planning.
                assert!(!lance_table::feature_flags::can_read_dataset(
                    lance_table::feature_flags::FLAG_UNSTABLE_DATA_OVERLAY_FILES
                ));
                assert_ne!(
                    ds.manifest().reader_feature_flags
                        & lance_table::feature_flags::FLAG_UNSTABLE_DATA_OVERLAY_FILES,
                    0
                );
                let error = DatasetBuilder::from_uri(&uri)
                    .with_version(ds.version().version)
                    .with_session(Arc::new(lance::session::Session::default()))
                    .load()
                    .await
                    .unwrap_err();
                assert!(
                    matches!(&error, lance::Error::NotSupported { .. }),
                    "{error:?}"
                );
                continue;
            }
        }
        for value in if kind == "overlay" {
            vec![10, 20, 999]
        } else {
            vec![10]
        } {
            let baseline = measure(&uri, ds.version().version, &catalog, value, false).await;
            let finalized = measure(&uri, ds.version().version, &catalog, value, true).await;
            let planning_total = total(&finalized.0);
            let execution_total = total(&finalized.1);
            let combined = Cost {
                requests: planning_total.requests + execution_total.requests,
                bytes: planning_total.bytes + execution_total.bytes,
            };
            eprintln!(
                "planning_cost {kind} value={value} baseline={:?} finalized={:?} first_execution={:?} total={combined:?}",
                baseline.0, finalized.0, finalized.1
            );
            let budget = manifest_budget(kind);
            assert_eq!(
                finalized.0.keys().copied().collect::<Vec<_>>(),
                ["manifest"]
            );
            assert!(
                planning_total.requests <= budget.requests && planning_total.bytes <= budget.bytes,
                "{kind}: {planning_total:?} exceeds {budget:?}"
            );
            assert_eq!(
                finalized.0, baseline.0,
                "{kind}: finalization exceeded one ordinary builder"
            );
            assert_eq!(finalized.2, baseline.2);
            assert_eq!(
                finalized.2,
                if kind == "overlay" && value != 999 {
                    Vec::<String>::new()
                } else {
                    vec!["p1".into()]
                }
            );
            assert!(finalized.1.get("index").is_some_and(|cost| cost.bytes > 0));
            if kind == "overlay" {
                assert!(
                    finalized
                        .1
                        .get("deletions")
                        .is_some_and(|cost| cost.requests == 1
                            && cost.bytes > 0
                            && cost.bytes <= 698)
                );
            }
        }
    }
}

/// Even an identity column can be wide. Count bytes, since reading the
/// key of every discarded row can take fewer GETs than reading one match.
#[tokio::test]
async fn a_filtered_scan_leaves_unmatched_keys_in_storage() {
    let dir = tempfile::tempdir().unwrap();
    let db = crate::db::Omnigraph::init(
        dir.path().to_str().unwrap(),
        "node Person {\n age: I32\n bio: String @key\n}",
    )
    .await
    .unwrap();
    let (_, catalog) = db
        .capture_read_view(crate::db::ReadTarget::branch("main"))
        .await
        .unwrap();
    let uri = format!(
        "shared-memory://projection-{}/person",
        dir.path()
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .trim_start_matches('.')
    );
    let batch = crate::engine::operators::lance_batch(1 << 20);
    let count = batch.0 * 2;
    let schema = catalog.node_types["Person"].arrow_schema.clone();
    let fields = schema
        .fields()
        .iter()
        .map(|field| match field.name().as_str() {
            "__id" => Arc::new(StringArray::from_iter_values(
                (0..count).map(|i| format!("p{i}")),
            )) as ArrayRef,
            "age" => Arc::new(Int32Array::from_iter_values(0..count as i32)),
            "bio" => Arc::new(StringArray::from_iter_values((0..count).map(|i| {
                (0..64)
                    .map(|j| format!("{:08x}", (i as u32 * 64 + j).wrapping_mul(2654435761)))
                    .collect::<String>()
            }))),
            name => panic!("unexpected field {name}"),
        })
        .collect();
    let data = RecordBatch::try_new(schema, fields).unwrap();
    let ds = Dataset::write(reader(data), uri.as_str(), None)
        .await
        .unwrap();
    let (tracker, ds) = tracked_dataset(&uri, ds.version().version).await;
    let size = ds.fragments()[0].files[0]
        .file_size_bytes
        .get()
        .unwrap()
        .get();
    assert!(size <= batch.1 as u64);
    let read = NodeRead::for_index_split(
        ds,
        "Person",
        true,
        &age_filter(0),
        &ParamMap::new(),
        &catalog,
        None,
    )
    .unwrap();
    let plan = read
        .unranked_plan(batch, None, &Default::default())
        .await
        .unwrap();
    let batches: Vec<RecordBatch> = lance_datafusion::exec::execute_plan(plan, Default::default())
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    let bytes = tracker.drain()["data"].bytes;
    assert!(bytes < size / 2, "one match read {bytes} of {size} bytes");
}

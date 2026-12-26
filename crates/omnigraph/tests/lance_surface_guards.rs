//! Lance API surface guards.
//!
//! Each guard pins a Lance API surface that OmniGraph relies on. If a future
//! Lance bump silently renames a variant, restructures a public struct, or
//! flips a method to async, the corresponding guard either fails to compile
//! (compile-time guards) or fails at runtime (runtime guards). The purpose
//! is to turn silent-break risks into red CI bars on the *next* Lance bump,
//! rather than into wrong-state recovery in production.
//!
//! Pair this file with `docs/dev/lance.md`'s alignment audit stanza: any
//! Lance bump runs `cargo test -p omnigraph-engine --test lance_surface_guards`
//! first as the smoke check.
//!
//! ## Compile-only guards
//!
//! Functions prefixed with `_compile_` are gated with a broad `#[allow(...)]`
//! and never called. They exist to make `cargo build -p omnigraph-engine --tests`
//! enforce the API shape. Using `unimplemented!()` as a placeholder lets type
//! inference proceed without running anything.
//!
//! ## Runtime guards
//!
//! Functions decorated `#[tokio::test]` actually run; they construct real
//! values and assert field shapes / types.
#![recursion_limit = "512"]

mod helpers;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, Float32Array, Int32Array, RecordBatch, RecordBatchIterator, StringArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use lance::dataset::BlobRangeRequest;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::cleanup::{CleanupPolicy, cleanup_old_versions};
use lance::dataset::optimize::{CompactionOptions, compact_files};
use lance::dataset::refs::BranchIdentifier;
use lance::dataset::transaction::{Operation, Transaction};
use lance::dataset::write::delete::DeleteResult;
use lance::dataset::write::merge_insert::UncommittedMergeInsert;
use lance::dataset::write::merge_insert::inserted_rows::{FilterType, KeyExistenceFilter};
use lance::dataset::{
    CommitBuilder, InsertBuilder, MergeInsertBuilder, WhenMatched, WhenNotMatched, WriteMode,
    WriteParams,
};
use lance::datatypes::LANCE_UNENFORCED_PRIMARY_KEY;
use lance::index::DatasetIndexExt;
use lance::session::Session;
use lance::{BlobArrayBuilder, Dataset};
use lance_core::datatypes::BlobHandling;
use lance_core::{
    ROW_ADDR, ROW_CREATED_AT_VERSION, ROW_ID, ROW_LAST_UPDATED_AT_VERSION, ROW_OFFSET,
    is_system_column,
};
use lance_file::version::LanceFileVersion;
use lance_index::IndexType;
use lance_index::optimize::OptimizeOptions;
use lance_index::scalar::{FullTextSearchQuery, InvertedIndexParams, ScalarIndexParams};
use lance_io::object_store::ObjectStoreRegistry;
use lance_namespace::LanceNamespace;
use lance_table::format::RowIdMeta;
use lance_table::io::commit::{ManifestLocation, ManifestNamingScheme};
use lance_table::rowids::read_row_ids;
use lance_table::rowids::version::{RowDatasetVersionMeta, read_dataset_versions};
use omnigraph_compiler::schema::parser::parse_schema;

use helpers::{init_and_load, open_pinned_dataset_for_test, snapshot_main};

/// Isolate the native blocking pool without changing process-wide settings.
/// Its bounded shutdown also keeps a failed substrate guard from hanging CI.
struct NativeIoProbeRuntime(Option<tokio::runtime::Runtime>);

impl NativeIoProbeRuntime {
    fn new() -> Self {
        Self(Some(
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .max_blocking_threads(1)
                .build()
                .unwrap(),
        ))
    }

    fn block_on<F: std::future::Future>(&self, future: F) -> F::Output {
        self.0.as_ref().unwrap().block_on(future)
    }
}

impl Drop for NativeIoProbeRuntime {
    fn drop(&mut self) {
        self.0
            .take()
            .unwrap()
            .shutdown_timeout(std::time::Duration::from_secs(5));
    }
}

/// Releasing on unwind is essential: Tokio cannot cancel a started blocking task.
struct NativeBlockingGate(Option<std::sync::mpsc::Sender<()>>);

impl NativeBlockingGate {
    fn occupy_only_worker() -> Self {
        let (release, released) = std::sync::mpsc::channel();
        let (entered, started) = std::sync::mpsc::channel();
        let gate = Self(Some(release));
        tokio::task::spawn_blocking(move || {
            entered.send(()).unwrap();
            let _ = released.recv();
        });
        started
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("the isolated native worker must start");
        gate
    }
}

impl Drop for NativeBlockingGate {
    fn drop(&mut self) {
        if let Some(release) = self.0.take() {
            let _ = release.send(());
        }
    }
}

/// A queued native write can publish the final file even after cancellation
/// drops the writer. The engine needs separate evidence that native I/O
/// has finished (ADR "Engine settlement and resource bounds").
#[test]
fn dropped_local_writer_can_persist_after_its_owner_returns() {
    use lance_io::object_store::ObjectStore;
    use lance_io::traits::Writer;
    use object_store::path::Path;
    use tokio::io::AsyncWriteExt;

    let runtime = NativeIoProbeRuntime::new();
    let directory = tempfile::tempdir().unwrap();
    let final_path = directory.path().join("late-persist.lance");
    let path = Path::from_absolute_path(&final_path).unwrap();
    let payload = b"the native write outlives its caller";

    runtime.block_on(async {
        let mut writer = ObjectStore::local().create(&path).await.unwrap();
        writer.write_all(payload).await.unwrap();
        writer.flush().await.unwrap();
        let gate = NativeBlockingGate::occupy_only_worker();

        {
            let mut shutdown = Box::pin(Writer::shutdown(&mut writer));
            assert!(futures::poll!(&mut shutdown).is_pending());
        }
        drop(writer);
        assert!(
            !final_path.exists(),
            "the final path must not exist while native persistence is parked"
        );

        drop(gate);
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            tokio::task::spawn_blocking(|| ()),
        )
        .await
        .expect("the one blocking worker must run the queued native persist before this barrier")
        .unwrap();
        assert_eq!(std::fs::read(&final_path).unwrap(), payload);
    });
}

/// Negative qualification guard: native multipart Drop schedules cleanup but
/// exposes no join. Observe the actual temporary file, not a wrapper counter.
#[test]
fn dropped_local_multipart_upload_cleans_up_after_its_owner_returns() {
    use object_store::ObjectStore;
    use object_store::local::LocalFileSystem;
    use object_store::path::Path;

    let runtime = NativeIoProbeRuntime::new();
    let directory = tempfile::tempdir().unwrap();
    let store = LocalFileSystem::new_with_prefix(directory.path()).unwrap();
    let final_path = directory.path().join("unfinished-upload.lance");

    runtime.block_on(async {
        let upload = store
            .put_multipart_opts(&Path::from("unfinished-upload.lance"), Default::default())
            .await
            .unwrap();
        let staged: Vec<_> = std::fs::read_dir(directory.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        assert_eq!(staged.len(), 1, "a native multipart upload stages one file");
        assert_ne!(staged[0], final_path);
        let gate = NativeBlockingGate::occupy_only_worker();

        drop(upload);
        assert!(
            staged[0].exists(),
            "dropping the multipart owner must not count as settled cleanup"
        );
        assert!(!final_path.exists());

        drop(gate);
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            tokio::task::spawn_blocking(|| ()),
        )
        .await
        .expect("queued native multipart cleanup must settle")
        .unwrap();
        assert!(!staged[0].exists());
        assert!(!final_path.exists(), "abort never publishes the upload");
    });
}

/// Read-only native work needs its own retained-resource boundary too. The
/// public CPU helper used by KNN searches returns a receiver, not a task join:
/// dropping successive callers leaves all captured inputs owned by native jobs.
/// Parking here models a slow computation; production CPU jobs must never wait.
#[tokio::test]
async fn dropped_native_cpu_futures_retain_each_captured_input_until_completion() {
    use lance_core::utils::tokio::spawn_cpu;

    const ATTEMPTS: usize = 3;
    let mut releases = Vec::new();
    let mut completions = Vec::new();
    let mut inputs = Vec::new();
    for _ in 0..ATTEMPTS {
        let input = Arc::new(vec![17_u8; 4096]);
        inputs.push(Arc::downgrade(&input));
        let (release, released) = std::sync::mpsc::channel();
        // Releasing on panic prevents this negative guard from stranding a
        // native pool worker and blocking unrelated tests.
        releases.push(NativeBlockingGate(Some(release)));
        let (completed, completion) = tokio::sync::oneshot::channel();
        completions.push(completion);
        let result = spawn_cpu(move || {
            let _ = released.recv();
            assert_eq!(input[0], 17);
            drop(input);
            let _ = completed.send(());
            Ok::<_, std::io::Error>(())
        });
        drop(result);
    }

    assert_eq!(
        inputs
            .iter()
            .filter(|input| input.upgrade().is_some())
            .count(),
        ATTEMPTS,
        "all callers are gone, but each submitted native job still owns its input"
    );
    drop(releases);
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        for completion in completions {
            completion.await.unwrap();
        }
    })
    .await
    .expect("released native jobs must finish");
    assert!(inputs.iter().all(|input| input.upgrade().is_none()));
}

/// The live deployment route retains its engine instead of disposing it. A
/// cancelled native read may finish against the old immutable file after schema
/// publication without publishing, reclaiming that file, or reverting the new
/// catalog. This narrow qualification is not a native-resource settlement or
/// a bound on retained bytes; the scheduler negative control below still applies.
#[test]
fn dropped_local_read_futures_still_execute_on_the_native_pool() {
    use lance_io::local::LocalObjectReader;

    // Isolating the read pool lets the real schema apply complete while native
    // reads remain parked. Both phases retain exactly the same engine instance.
    let engine_runtime = NativeIoProbeRuntime::new();
    let read_runtime = NativeIoProbeRuntime::new();
    let directory = tempfile::tempdir().unwrap();
    let db = engine_runtime.block_on(init_and_load(&directory));
    let engine = Arc::clone(db.db());
    let before = engine_runtime.block_on(snapshot_main(&db)).unwrap();
    let old_dataset = engine_runtime
        .block_on(before.open_dataset("node:Person"))
        .unwrap();
    let old_rows = engine_runtime
        .block_on(old_dataset.scan().try_into_stream())
        .unwrap();
    let old_rows = engine_runtime
        .block_on(old_rows.try_collect::<Vec<_>>())
        .unwrap();
    let native_dataset =
        engine_runtime.block_on(open_pinned_dataset_for_test(&db, "main", "node:Person"));
    let path = native_dataset
        .data_dir()
        .join(native_dataset.fragments()[0].files[0].path.as_str());
    let file = lance_io::local::to_local_path(&path);
    let payload = std::fs::read(&file).unwrap();
    assert!(!payload.is_empty());

    let (gate, untouched, readers) = read_runtime.block_on(async {
        // A future that never reaches native dispatch must not consume the
        // offset. This control distinguishes abandonment from opening a file.
        let untouched = LocalObjectReader::open(&path, 4096, Some(payload.len()))
            .await
            .unwrap();
        drop(untouched.get_all());
        let mut readers = Vec::new();
        for _ in 0..3 {
            readers.push(
                LocalObjectReader::open(&path, 4096, Some(payload.len()))
                    .await
                    .unwrap(),
            );
        }
        let gate = NativeBlockingGate::occupy_only_worker();
        for reader in &readers {
            let mut read = reader.get_all();
            assert!(futures::poll!(&mut read).is_pending());
            drop(read);
        }
        (gate, untouched, readers)
    });

    let desired = helpers::TEST_SCHEMA.replace(
        "    age: I32?\n}",
        "    age: I32?\n    nickname: String?\n}",
    );
    let contract_before = db.schema_contract_digest();
    engine_runtime.block_on(db.apply_schema(&desired)).unwrap();
    assert!(Arc::ptr_eq(db.db(), &engine));
    let contract_after = db.schema_contract_digest();
    assert_ne!(contract_after, contract_before);
    assert!(db.catalog().property_id("Person", "nickname").is_some());
    let published = engine_runtime.block_on(snapshot_main(&db)).unwrap();
    let new_dataset = engine_runtime
        .block_on(published.open_dataset("node:Person"))
        .unwrap();
    assert_ne!(
        new_dataset.published_dataset_version(),
        old_dataset.published_dataset_version(),
        "schema apply must actually replace Person's accepted dataset pin"
    );
    assert_eq!(std::fs::read(&file).unwrap(), payload);

    read_runtime.block_on(async {
        drop(gate);
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            tokio::task::spawn_blocking(|| ()),
        )
        .await
        .expect("the native read jobs must run before this one-worker barrier")
        .unwrap();
        assert_eq!(untouched.get_all().await.unwrap().as_ref(), payload);
        for reader in readers {
            assert!(
                reader.get_all().await.unwrap().is_empty(),
                "the abandoned read must have consumed this reader's file offset"
            );
        }
    });
    assert_eq!(std::fs::read(&file).unwrap(), payload);
    engine_runtime.block_on(async {
        let after_tail = snapshot_main(&db).await.unwrap();
        assert_eq!(
            after_tail.graph_manifest_version(),
            published.graph_manifest_version()
        );
        assert_eq!(after_tail.graph_head(None), published.graph_head(None));
        assert_eq!(db.schema_contract_digest(), contract_after);
        assert!(db.catalog().property_id("Person", "nickname").is_some());
        let old_after = old_dataset
            .scan()
            .try_into_stream()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            old_after, old_rows,
            "the old immutable pin remains readable"
        );
        assert_eq!(
            after_tail
                .open_dataset("node:Person")
                .await
                .unwrap()
                .published_dataset_version(),
            new_dataset.published_dataset_version(),
            "late native reads cannot restore the old table binding"
        );
    });
}

/// Observes the first poll of a real local read without replacing its I/O.
#[derive(Debug)]
struct NativeReadPollWitness {
    inner: Arc<dyn lance_io::traits::Reader>,
    polled: Arc<tokio::sync::Notify>,
}

impl lance_core::deepsize::DeepSizeOf for NativeReadPollWitness {
    fn deep_size_of_children(&self, context: &mut lance_core::deepsize::Context) -> usize {
        self.inner.deep_size_of_children(context)
    }
}

impl lance_io::traits::Reader for NativeReadPollWitness {
    fn path(&self) -> &object_store::path::Path {
        self.inner.path()
    }

    fn block_size(&self) -> usize {
        self.inner.block_size()
    }

    fn io_parallelism(&self) -> usize {
        self.inner.io_parallelism()
    }

    fn size(&self) -> futures::future::BoxFuture<'_, object_store::Result<usize>> {
        self.inner.size()
    }

    fn get_range(
        &self,
        range: std::ops::Range<usize>,
    ) -> futures::future::BoxFuture<'static, object_store::Result<bytes::Bytes>> {
        let mut read = self.inner.get_range(range);
        let polled = Arc::clone(&self.polled);
        Box::pin(futures::future::poll_fn(move |cx| {
            let result = read.as_mut().poll(cx);
            polled.notify_one();
            result
        }))
    }

    fn get_all(&self) -> futures::future::BoxFuture<'_, object_store::Result<bytes::Bytes>> {
        self.inner.get_all()
    }
}

/// Standard scheduler limits are per scan. After cancellation each old scan's
/// read remains owned, while a fresh scan can reserve another complete budget.
/// This is read-only and preserves contents, but cannot be accounted as zero
/// retained work merely because the request and scheduler handles disappeared.
#[test]
fn dropped_scan_schedulers_retain_independent_native_read_budgets() {
    use lance_io::local::LocalObjectReader;
    use lance_io::object_store::ObjectStore;
    use lance_io::scheduler::{ScanScheduler, SchedulerConfig};
    use lance_io::traits::Reader;
    use object_store::path::Path;

    let runtime = NativeIoProbeRuntime::new();
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("scheduler-read-tail.lance");
    let payload = vec![29_u8; 4096];
    std::fs::write(&file, &payload).unwrap();
    let path = Path::from_absolute_path(&file).unwrap();

    runtime.block_on(async {
        let mut readers = Vec::new();
        for _ in 0..3 {
            readers.push(
                LocalObjectReader::open(&path, 4096, Some(payload.len()))
                    .await
                    .unwrap(),
            );
        }
        let gate = NativeBlockingGate::occupy_only_worker();
        let mut retained_readers = Vec::new();
        let store = Arc::new(ObjectStore::local());
        for reader in readers {
            let polled = Arc::new(tokio::sync::Notify::new());
            let reader: Arc<dyn Reader> = Arc::new(NativeReadPollWitness {
                inner: Arc::from(reader),
                polled: Arc::clone(&polled),
            });
            retained_readers.push(Arc::downgrade(&reader));
            let scheduler = ScanScheduler::new(
                Arc::clone(&store),
                SchedulerConfig {
                    io_buffer_size_bytes: payload.len() as u64,
                    use_lite_scheduler: Some(false),
                },
            );
            let ranges = std::iter::once(0..payload.len() as u64).collect();
            let read = scheduler.submit_request(reader, ranges, 0, false);
            tokio::time::timeout(std::time::Duration::from_secs(5), polled.notified())
                .await
                .expect("the scheduler must dispatch and poll the real native read");
            drop(read);
            drop(scheduler);
        }
        assert!(
            retained_readers
                .iter()
                .all(|reader| reader.upgrade().is_some())
        );
        assert_eq!(std::fs::read(&file).unwrap(), payload);

        drop(gate);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while retained_readers
                .iter()
                .any(|reader| reader.upgrade().is_some())
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("native scheduler owners must disappear after their reads finish");
        assert_eq!(std::fs::read(&file).unwrap(), payload);
    });
}

/// Public-hook candidate only. The alternate implementation keeps canonical
/// `file:` addressing but does not establish ownership of every native task.
/// Windows UNC construction is scheme-sensitive and is not qualified here.
#[cfg(unix)]
fn file_object_store_registry() -> Arc<ObjectStoreRegistry> {
    use lance_io::object_store::{ObjectStore, ObjectStoreParams, ObjectStoreProvider};
    use object_store::path::Path;
    use url::Url;

    #[derive(Debug)]
    struct FileProvider {
        canonical: Arc<dyn ObjectStoreProvider>,
        alternate: Arc<dyn ObjectStoreProvider>,
    }

    #[async_trait::async_trait]
    impl ObjectStoreProvider for FileProvider {
        async fn new_store(
            &self,
            uri: Url,
            params: &ObjectStoreParams,
        ) -> lance_core::Result<ObjectStore> {
            let prefix = self
                .canonical
                .calculate_object_store_prefix(&uri, params.storage_options())?;
            let alternate_uri = Url::parse(&format!(
                "file-object-store:{}",
                uri.as_str().strip_prefix("file:").unwrap()
            ))
            .expect(
                "the scheme is swapped textually (Url::set_scheme refuses file -> non-special), \
                 so the encoded suffix must still parse",
            );
            let mut store = self.alternate.new_store(alternate_uri, params).await?;
            store.store_prefix = prefix;
            Ok(store)
        }

        fn extract_path(&self, uri: &Url) -> lance_core::Result<Path> {
            self.canonical.extract_path(uri)
        }

        fn calculate_object_store_prefix(
            &self,
            uri: &Url,
            options: Option<&HashMap<String, String>>,
        ) -> lance_core::Result<String> {
            self.canonical.calculate_object_store_prefix(uri, options)
        }
    }

    let registry = ObjectStoreRegistry::default();
    let provider = FileProvider {
        canonical: registry.get_provider("file").unwrap(),
        alternate: registry.get_provider("file-object-store").unwrap(),
    };
    registry.insert("file", Arc::new(provider));
    Arc::new(registry)
}

/// This qualifies canonical addressing and native data interchange only, not
/// cancellation, complete cache parity, performance, or reusable settlement.
#[cfg(unix)]
#[tokio::test]
async fn file_object_store_provider_preserves_canonical_uri_and_physical_contents() {
    use lance_io::object_store::ObjectStore;

    let directory = tempfile::tempdir().unwrap();
    let dataset_path = directory.path().join("provider space β.lance");
    let uri = url::Url::from_file_path(&dataset_path).unwrap().to_string();
    let original = fresh_dataset(&uri).await;
    let original_store = original.object_store(None).await.unwrap();
    let registry = file_object_store_registry();
    let session = Arc::new(Session::new(0, 0, Arc::clone(&registry)));
    let opened = DatasetBuilder::from_uri(&uri)
        .with_session(Arc::clone(&session))
        .load()
        .await
        .unwrap();
    let routed_store = opened.object_store(None).await.unwrap();

    assert_eq!(opened.uri(), original.uri());
    assert_eq!(opened.count_rows(None).await.unwrap(), 2);
    assert_eq!(routed_store.store_prefix, original_store.store_prefix);
    assert_eq!(routed_store.scheme(), "file-object-store");
    assert!(!routed_store.has_direct_local_paths());
    assert_eq!(
        ObjectStore::extract_path_from_uri(registry, &uri).unwrap(),
        ObjectStore::extract_path_from_uri(Arc::new(ObjectStoreRegistry::default()), &uri).unwrap()
    );

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("value", DataType::Int32, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec!["charlie"])),
            Arc::new(Int32Array::from(vec![3])),
        ],
    )
    .unwrap();
    let written = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        &uri,
        Some(WriteParams {
            mode: WriteMode::Append,
            session: Some(session),
            data_storage_version: Some(LanceFileVersion::V2_2),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    let reopened = Dataset::open(&uri).await.unwrap();
    assert_eq!(written.uri(), original.uri());
    assert_eq!(reopened.version().version, original.version().version + 1);
    assert_eq!(reopened.count_rows(None).await.unwrap(), 3);
    assert!(dataset_path.join("_versions").is_dir());
}

/// Native directory cleanup can continue after the caller drops its future
/// only for a store that maps object paths directly onto the filesystem.
#[cfg(unix)]
#[test]
fn native_empty_directory_cleanup_requires_a_direct_local_mapping() {
    use lance_io::object_store::ObjectStore;
    let runtime = NativeIoProbeRuntime::new();
    let directory = tempfile::tempdir().unwrap();
    let indices = directory.path().join("_indices");
    let candidate = indices.join("unreferenced-index");
    std::fs::create_dir_all(&candidate).unwrap();
    let uri = url::Url::from_file_path(&indices).unwrap().to_string();

    runtime.block_on(async {
        for (registry, direct) in [
            (file_object_store_registry(), false),
            (Arc::new(ObjectStoreRegistry::default()), true),
        ] {
            let (store, path) =
                ObjectStore::from_uri_and_params(registry, &uri, &Default::default())
                    .await
                    .unwrap();
            assert_eq!(store.has_direct_local_paths(), direct);
            let gate = NativeBlockingGate::occupy_only_worker();
            {
                let verified = HashSet::from([path.clone().join("unreferenced-index")]);
                let mut cleanup =
                    Box::pin(store.remove_empty_dirs(path, HashSet::new(), verified, None));
                let result = futures::poll!(&mut cleanup);
                if direct {
                    assert!(result.is_pending());
                } else {
                    assert!(matches!(result, std::task::Poll::Ready(Ok(()))));
                }
            }
            drop(store);
            assert!(candidate.is_dir());
            drop(gate);
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                tokio::task::spawn_blocking(|| ()),
            )
            .await
            .expect("queued native directory cleanup must settle")
            .unwrap();
            assert_eq!(
                candidate.is_dir(),
                !direct,
                "direct local mapping: {direct}"
            );
            assert!(indices.is_dir(), "native cleanup preserves its root");
        }
    });
}

#[test]
fn compiler_rejects_five_surveyed_lance_virtual_system_columns() {
    let names = [
        ROW_ID,
        ROW_ADDR,
        ROW_OFFSET,
        ROW_CREATED_AT_VERSION,
        ROW_LAST_UPDATED_AT_VERSION,
    ];
    for name in names {
        assert!(is_system_column(name), "Lance no longer reserves {name}");
        let error = parse_schema(&format!("node N {{ {name}: String }}"))
            .unwrap_err()
            .to_string();
        assert!(error.contains("reserved"), "unexpected error: {error}");
        assert!(error.contains(name), "unexpected error: {error}");
    }
    // The engine drops exactly the names `is_system_column` matches from
    // change images, export and push comparison. The match must stay exact,
    // so a property a persisted contract may still declare is never hidden.
    for name in [
        "_row",
        "_rowdy",
        "_row_custom",
        "_row_created_at",
        "id",
        "rowid",
    ] {
        assert!(!is_system_column(name), "Lance now reserves {name}");
    }
}

/// Guard: a rename-only `Operation::Project` (the ADR 0040 system-column
/// upgrade's per-table effect) keeps every fragment file, field id, the
/// unenforced primary-key marker, and the index on the renamed field.
#[tokio::test]
async fn rename_only_project_keeps_fragments_field_ids_pk_marker_and_indexes() {
    use lance::dataset::transaction::{Operation, Transaction};
    use lance::dataset::{CommitBuilder, WriteMode, WriteParams};
    use lance::index::DatasetIndexExt;
    use lance_index::IndexType;
    use lance_index::scalar::ScalarIndexParams;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let mut metadata = HashMap::new();
    metadata.insert(
        lance::datatypes::LANCE_UNENFORCED_PRIMARY_KEY.to_string(),
        "true".to_string(),
    );
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false).with_metadata(metadata),
        Field::new("value", DataType::Int32, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["alice", "bob"])),
            Arc::new(Int32Array::from(vec![1, 2])),
        ],
    )
    .unwrap();
    let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
    let params = WriteParams {
        mode: WriteMode::Create,
        enable_stable_row_ids: true,
        data_storage_version: Some(LanceFileVersion::V2_2),
        ..Default::default()
    };
    let mut dataset = Dataset::write(reader, uri, Some(params)).await.unwrap();
    dataset
        .create_index(
            &["id"],
            IndexType::Scalar,
            None,
            &ScalarIndexParams::default(),
            false,
        )
        .await
        .unwrap();
    let before_fragments = dataset.get_fragments().len();
    let before_files: Vec<_> = dataset
        .get_fragments()
        .iter()
        .flat_map(|fragment| fragment.metadata().files.iter().map(|f| f.path.clone()))
        .collect();
    let id_field = dataset.schema().field("id").unwrap().id;

    let mut renamed = dataset.schema().clone();
    renamed.mut_field_by_id(id_field).unwrap().name = "__id".to_string();
    renamed.validate().unwrap();
    let transaction = Transaction::new(
        dataset.version().version,
        Operation::Project {
            schema: renamed,
            preserves_nullability: true,
        },
        None,
    );
    let dataset = CommitBuilder::new(Arc::new(dataset))
        .with_max_retries(0)
        .with_skip_auto_cleanup(true)
        .execute(transaction)
        .await
        .unwrap();

    assert!(dataset.schema().field("id").is_none());
    assert_eq!(dataset.schema().field("__id").unwrap().id, id_field);
    assert_eq!(
        dataset
            .schema()
            .unenforced_primary_key()
            .iter()
            .map(|field| field.name.as_str())
            .collect::<Vec<_>>(),
        ["__id"]
    );
    assert_eq!(dataset.get_fragments().len(), before_fragments);
    let after_files: Vec<_> = dataset
        .get_fragments()
        .iter()
        .flat_map(|fragment| fragment.metadata().files.iter().map(|f| f.path.clone()))
        .collect();
    assert_eq!(
        after_files, before_files,
        "a rename-only Project writes no data file"
    );
    let indices = dataset.load_indices().await.unwrap();
    assert!(
        indices.iter().any(|index| index.fields.contains(&id_field)),
        "the scalar index follows the field id across the rename"
    );
    assert_eq!(dataset.count_rows(None).await.unwrap(), 2);
}

/// Guard (#721): the promotion null check reads deleted rows. On a
/// stable-row-id V2_2 table, a scan with `with_row_id` and
/// `include_deleted_rows` returns a deleted row with a null `_rowid` and its
/// stored value (here a null), and `_rowaddr` names its fragment, while an
/// ordinary scan hides it. Schema apply relies on this to find the fragments
/// whose deleted rows hold a null before it makes the column non-nullable.
#[tokio::test]
async fn include_deleted_rows_returns_a_deleted_rows_stored_null_issue_721() {
    use arrow_array::Array;
    use futures::TryStreamExt;
    use lance::dataset::{WriteMode, WriteParams};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("value", DataType::Int32, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["kept", "gone"])),
            Arc::new(Int32Array::from(vec![Some(1), None])),
        ],
    )
    .unwrap();
    let params = WriteParams {
        mode: WriteMode::Create,
        enable_stable_row_ids: true,
        data_storage_version: Some(LanceFileVersion::V2_2),
        ..Default::default()
    };
    let mut dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        uri,
        Some(params),
    )
    .await
    .unwrap();
    dataset.delete("id = 'gone'").await.unwrap();
    assert_eq!(
        dataset
            .count_rows(Some("value IS NULL".to_string()))
            .await
            .unwrap(),
        0,
        "an ordinary count hides the deleted row"
    );

    let mut scanner = dataset.scan();
    scanner.project(&["value"]).unwrap();
    scanner
        .with_row_id()
        .with_row_address()
        .include_deleted_rows();
    let batches: Vec<RecordBatch> = scanner
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let row_ids = batch.column_by_name("_rowid").unwrap();
        let addrs = batch
            .column_by_name("_rowaddr")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::UInt64Array>()
            .unwrap();
        let values = batch.column_by_name("value").unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                row_ids.is_null(row),
                values.is_null(row),
                addrs.value(row) >> 32,
            ));
        }
    }
    let fragment = dataset.get_fragments()[0].id() as u64;
    assert_eq!(
        rows,
        vec![(false, false, fragment), (true, true, fragment)],
        "the deleted row comes back with a null _rowid, its stored null and its fragment"
    );
}

/// Guard: schema apply's metadata-only evolution. On a stable-row-id V2_2
/// table holding inline, packed and dedicated Blob-v2 payloads, null and a
/// valid empty value, a detached `Operation::Project` renames and drops
/// columns and a detached `Operation::Merge` chained on it adds nullable
/// String and Blob columns over the unchanged fragments. Neither writes a
/// data file; surviving fields keep their ids, metadata and indexes with the
/// same fragment coverage; the index on the dropped column leaves; every
/// payload reads back; the added columns read null; HEAD never moves. Lance
/// rejects a Merge that exchanges two existing field names; Project owns renames.
#[tokio::test]
async fn metadata_only_schema_evolution_keeps_blob_files_ids_and_index_coverage() {
    use arrow_array::types::UInt64Type;

    const PROPERTY_ID: &str = "omnigraph.stable_property_id";

    fn data_files(ds: &Dataset) -> Vec<(u64, Vec<String>)> {
        ds.get_fragments()
            .iter()
            .map(|fragment| {
                (
                    fragment.id() as u64,
                    fragment
                        .metadata()
                        .files
                        .iter()
                        .map(|file| file.path.clone())
                        .collect(),
                )
            })
            .collect()
    }

    async fn index_coverage(ds: &Dataset) -> HashMap<String, (Vec<i32>, Vec<u32>)> {
        ds.load_indices()
            .await
            .unwrap()
            .iter()
            .filter(|index| !lance_index::is_system_index(index))
            .map(|index| {
                (
                    index.name.clone(),
                    (
                        index.fields.clone(),
                        index
                            .fragment_bitmap
                            .as_ref()
                            .map(|bitmap| bitmap.iter().collect())
                            .unwrap_or_default(),
                    ),
                )
            })
            .collect()
    }

    async fn commit_detached(ds: &Dataset, operation: Operation) -> lance::Result<Dataset> {
        let transaction = Transaction::new(ds.version().version, operation, None);
        CommitBuilder::new(Arc::new(ds.clone()))
            .with_detached(true)
            .with_skip_auto_cleanup(true)
            .execute(transaction)
            .await
    }

    async fn ids_and_row_ids(ds: &Dataset) -> (Vec<String>, Vec<u64>) {
        let mut scanner = ds.scan();
        scanner.with_row_id();
        scanner.project(&["id"]).unwrap();
        let batch = scanner.try_into_batch().await.unwrap();
        let ids = batch
            .column_by_name("id")
            .unwrap()
            .as_string::<i32>()
            .iter()
            .map(|id| id.unwrap().to_string())
            .collect();
        let row_ids = batch
            .column_by_name(ROW_ID)
            .unwrap()
            .as_primitive::<UInt64Type>()
            .values()
            .to_vec();
        (ids, row_ids)
    }

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("evolve.lance");
    let uri = uri.to_str().unwrap();
    let payloads: Vec<Option<Vec<u8>>> = vec![
        Some(vec![b'i'; 80]),
        Some(vec![b'p'; 96 * 1024]),
        None,
        Some(Vec::new()),
        Some(vec![b'd'; 5 * 1024 * 1024]),
    ];
    let mut content = BlobArrayBuilder::new(payloads.len());
    for payload in &payloads {
        match payload {
            Some(payload) => content.push_bytes(payload).unwrap(),
            None => content.push_null().unwrap(),
        }
    }
    let marked = |field: Field, id: &str| {
        let mut metadata = field.metadata().clone();
        metadata.insert(PROPERTY_ID.to_string(), id.to_string());
        field.with_metadata(metadata)
    };
    let mut pk = HashMap::new();
    pk.insert(LANCE_UNENFORCED_PRIMARY_KEY.to_string(), "true".to_string());
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false).with_metadata(pk),
        marked(Field::new("name", DataType::Utf8, true), "11"),
        marked(Field::new("note", DataType::Utf8, true), "12"),
        marked(lance::blob::blob_field("content", true), "13"),
    ]));
    let ids = ["r0", "r1", "r2", "r3", "r4"];
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(ids.to_vec())),
            Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e"])),
            Arc::new(StringArray::from(vec!["n0", "n1", "n2", "n3", "n4"])),
            content.finish().unwrap(),
        ],
    )
    .unwrap();
    let mut base = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: true,
            data_storage_version: Some(LanceFileVersion::V2_2),
            max_rows_per_file: 3,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    for column in ["name", "note"] {
        base.create_index(
            &[column],
            IndexType::Scalar,
            None,
            &ScalarIndexParams::default(),
            false,
        )
        .await
        .unwrap();
    }
    assert_eq!(base.get_fragments().len(), 2, "two fragments");
    let head = base.version().version;
    let files = data_files(&base);
    let coverage = index_coverage(&base).await;
    let name = base.schema().field("name").unwrap().clone();
    let content_field = base.schema().field("content").unwrap().clone();
    let (_, row_ids) = ids_and_row_ids(&base).await;

    // The native Merge can rename an existing ID to a free sibling name,
    // but exchanging two bound names would remap field identity. Project is
    // the metadata-only rename primitive for either case.
    let mut free = base.schema().clone();
    free.mut_field_by_id(name.id).unwrap().name = "title".into();
    let renamed = commit_detached(
        &base,
        Operation::Merge {
            fragments: base.fragments().to_vec(),
            schema: free,
            preserves_nullability: true,
        },
    )
    .await
    .unwrap();
    assert_eq!(renamed.schema().field("title").unwrap().id, name.id);
    let mut exchanged = base.schema().clone();
    let note = exchanged.field("note").unwrap().id;
    exchanged.mut_field_by_id(note).unwrap().name = "name".into();
    exchanged.mut_field_by_id(name.id).unwrap().name = "note".into();
    let error = commit_detached(
        &base,
        Operation::Merge {
            fragments: base.fragments().to_vec(),
            schema: exchanged,
            preserves_nullability: true,
        },
    )
    .await
    .expect_err("Merge must refuse an exchange of existing field bindings");
    assert!(error.to_string().contains("remaps field id"), "{error}");

    // Step 1: Project renames `name` to `title` and drops `note`.
    let mut projected = base.schema().clone();
    projected.mut_field_by_id(name.id).unwrap().name = "title".to_string();
    projected.fields.retain(|field| field.name != "note");
    projected.validate().unwrap();
    let projected = commit_detached(
        &base,
        Operation::Project {
            schema: projected,
            preserves_nullability: true,
        },
    )
    .await
    .unwrap();
    assert!(lance_table::format::is_detached_version(
        projected.version().version
    ));
    assert_eq!(data_files(&projected), files, "Project writes no data file");
    let title = projected.schema().field("title").unwrap();
    assert_eq!(title.id, name.id);
    assert_eq!(
        title.metadata, name.metadata,
        "the renamed field keeps its metadata"
    );
    assert!(projected.schema().field("note").is_none());
    let projected_coverage = index_coverage(&projected).await;
    assert_eq!(
        projected_coverage.get("name_idx"),
        coverage.get("name_idx"),
        "the renamed column's index keeps its field id and fragment coverage"
    );
    assert!(
        !projected_coverage.contains_key("note_idx"),
        "the dropped column's index leaves with it"
    );

    // Step 2: Merge adds nullable `city` and Blob `thumb` over the unchanged
    // fragments, with ids above every id the data files reference.
    let max_field_id = projected.manifest.max_field_id();
    let mut evolved = projected.schema().clone();
    for added in [
        marked(Field::new("city", DataType::Utf8, true), "14"),
        marked(lance::blob::blob_field("thumb", true), "15"),
    ] {
        evolved
            .fields
            .push(lance::datatypes::Field::try_from(&added).unwrap());
    }
    evolved.set_field_id(Some(max_field_id));
    evolved.validate().unwrap();
    let evolved = commit_detached(
        &projected,
        Operation::Merge {
            fragments: projected.manifest.fragments.as_ref().clone(),
            schema: evolved,
            preserves_nullability: true,
        },
    )
    .await
    .unwrap();
    assert_eq!(data_files(&evolved), files, "Merge writes no data file");
    for added in ["city", "thumb"] {
        let field = evolved.schema().field(added).unwrap();
        assert!(field.id > max_field_id, "{added} takes a fresh field id");
        assert!(field.metadata.contains_key(PROPERTY_ID));
    }
    assert!(evolved.schema().field("thumb").unwrap().is_blob());
    let kept = evolved.schema().field("content").unwrap();
    assert_eq!(kept.id, content_field.id);
    assert_eq!(kept.metadata, content_field.metadata);
    assert_eq!(
        evolved
            .schema()
            .unenforced_primary_key()
            .iter()
            .map(|field| field.name.as_str())
            .collect::<Vec<_>>(),
        ["id"]
    );
    assert_eq!(
        index_coverage(&evolved).await,
        projected_coverage,
        "the Merge keeps every index and its coverage"
    );

    // Every managed payload, the null and the valid empty value read back by
    // stable row id; the added Blob column reads null for every row.
    let (evolved_ids, evolved_row_ids) = ids_and_row_ids(&evolved).await;
    assert_eq!(evolved_ids, ids);
    assert_eq!(evolved_row_ids, row_ids, "stable row ids are unchanged");
    let evolved = Arc::new(evolved);
    let blobs = evolved
        .read_blobs("content")
        .unwrap()
        .with_row_ids(row_ids.clone())
        .preserve_order(true)
        .execute()
        .await
        .unwrap();
    for (blob, expected) in blobs.iter().zip(&payloads) {
        assert_eq!(blob.data.as_deref(), expected.as_deref());
    }
    let thumbs = evolved
        .read_blobs("thumb")
        .unwrap()
        .with_row_ids(row_ids)
        .execute()
        .await
        .unwrap();
    assert_eq!(thumbs.len(), payloads.len());
    assert!(thumbs.iter().all(|blob| blob.data.is_none()));
    let mut scanner = evolved.scan();
    scanner.blob_handling(BlobHandling::AllBinary);
    scanner
        .project(&["id", "title", "city", "thumb", "content"])
        .unwrap();
    let batch = scanner.try_into_batch().await.unwrap();
    assert_eq!(batch.num_rows(), ids.len());
    assert_eq!(
        batch.column_by_name("city").unwrap().null_count(),
        ids.len()
    );
    assert_eq!(
        batch.column_by_name("thumb").unwrap().null_count(),
        ids.len()
    );
    assert_eq!(
        batch
            .column_by_name("title")
            .unwrap()
            .as_string::<i32>()
            .iter()
            .map(Option::unwrap)
            .collect::<Vec<_>>(),
        ["a", "b", "c", "d", "e"]
    );
    let contents = batch.column_by_name("content").unwrap().as_binary::<i64>();
    for (row, expected) in payloads.iter().enumerate() {
        match expected {
            Some(expected) => assert_eq!(contents.value(row), expected.as_slice()),
            None => assert!(contents.is_null(row)),
        }
    }

    // The base version still reads its own schema, and nothing moved HEAD.
    let base_again = DatasetBuilder::from_uri(uri)
        .with_version(base.version().version)
        .load()
        .await
        .unwrap();
    assert!(base_again.schema().field("note").is_some());
    assert!(base_again.schema().field("title").is_none());
    assert_eq!(
        Dataset::open(uri).await.unwrap().version().version,
        head,
        "detached evolution commits never move HEAD"
    );
}

/// Guard: what `optimize`'s erasure of dropped properties relies on
/// (`TableStore::plan_table_compaction`). On a stable-row-id V2_2 table holding
/// inline, packed and dedicated Blob-v2 payloads, every field id a data file
/// lists is a schema field id (a Blob-v2 column is listed by its own id, not
/// by its descriptor children's), so no fragment of an undropped table reads
/// as holding a dropped column. A detached `Operation::Project` dropping a
/// String and a Blob column keeps the data file and its `fields` list, which
/// still names exactly the two dropped ids; Lance's default planner selects
/// nothing for a lone fragment without deletions, dropped columns or not, and
/// compacts by re-encoding. A
/// `CompactionTask` naming that one fragment, executed and committed as a
/// detached single-group `Rewrite`, writes data files whose `fields` are the
/// current schema's ids only, writes no Blob sidecar for the dropped column
/// while carrying the kept one, and preserves every row, value and stable row
/// ID. A raw Rewrite without a remapped scalar index drops its coverage.
#[tokio::test]
async fn compacting_a_chosen_fragment_drops_the_bytes_of_dropped_columns() {
    use arrow_array::types::UInt64Type;
    use std::collections::BTreeSet;

    use lance::dataset::optimize::{CompactionMode, CompactionTask, TaskData, plan_compaction};
    use lance::dataset::transaction::RewriteGroup;

    fn file_field_ids(ds: &Dataset) -> Vec<(String, Vec<i32>)> {
        ds.get_fragments()
            .iter()
            .flat_map(|fragment| fragment.metadata().files.clone())
            .map(|file| (file.path.clone(), file.fields.to_vec()))
            .collect()
    }

    async fn sidecar_parents(ds: &Dataset) -> BTreeSet<String> {
        let store = ds.object_store(None).await.unwrap();
        store
            .read_dir_all(&ds.data_dir(), None)
            .try_filter(|object| {
                futures::future::ready(object.location.extension() == Some("blob"))
            })
            .map_ok(|object| {
                let parts = object.location.parts().collect::<Vec<_>>();
                format!("{}.lance", parts[parts.len() - 2].as_ref())
            })
            .try_collect::<BTreeSet<_>>()
            .await
            .unwrap()
    }

    async fn rows(ds: &Dataset) -> Vec<(String, String, Option<Vec<u8>>, u64)> {
        let mut scanner = ds.scan();
        scanner.with_row_id();
        scanner.blob_handling(BlobHandling::AllBinary);
        scanner.project(&["id", "name", "content"]).unwrap();
        let batch = scanner.try_into_batch().await.unwrap();
        let ids = batch.column_by_name("id").unwrap().as_string::<i32>();
        let names = batch.column_by_name("name").unwrap().as_string::<i32>();
        let contents = batch.column_by_name("content").unwrap().as_binary::<i64>();
        let row_ids = batch
            .column_by_name(ROW_ID)
            .unwrap()
            .as_primitive::<UInt64Type>();
        (0..batch.num_rows())
            .map(|row| {
                (
                    ids.value(row).to_string(),
                    names.value(row).to_string(),
                    contents.is_valid(row).then(|| contents.value(row).to_vec()),
                    row_ids.value(row),
                )
            })
            .collect()
    }

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("erase.lance");
    let uri = uri.to_str().unwrap();
    let blob_column = |name: &str, payloads: &[Option<Vec<u8>>]| {
        let mut builder = BlobArrayBuilder::new(payloads.len());
        for payload in payloads {
            match payload {
                Some(payload) => builder.push_bytes(payload).unwrap(),
                None => builder.push_null().unwrap(),
            }
        }
        (
            lance::blob::blob_field(name, true),
            builder.finish().unwrap(),
        )
    };
    let ids = ["r0", "r1", "r2", "r3", "r4"];
    let kept: Vec<Option<Vec<u8>>> = vec![
        Some(vec![b'k'; 80]),
        Some(vec![b'K'; 96 * 1024]),
        None,
        Some(Vec::new()),
        Some(vec![b'D'; 5 * 1024 * 1024]),
    ];
    let dropped: Vec<Option<Vec<u8>>> = vec![
        Some(vec![b'x'; 80]),
        Some(vec![b'y'; 96 * 1024]),
        Some(vec![b'z'; 5 * 1024 * 1024]),
        None,
        Some(Vec::new()),
    ];
    let (content_field, content) = blob_column("content", &kept);
    let (secret_field, secret) = blob_column("secret", &dropped);
    let mut pk = HashMap::new();
    pk.insert(LANCE_UNENFORCED_PRIMARY_KEY.to_string(), "true".to_string());
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false).with_metadata(pk),
        Field::new("name", DataType::Utf8, true),
        Field::new("note", DataType::Utf8, true),
        content_field,
        secret_field,
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(ids.to_vec())),
            Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e"])),
            Arc::new(StringArray::from(vec!["n0", "n1", "n2", "n3", "n4"])),
            content,
            secret,
        ],
    )
    .unwrap();
    let mut base = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: true,
            data_storage_version: Some(LanceFileVersion::V2_2),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    base.create_index(
        &["name"],
        IndexType::Scalar,
        None,
        &ScalarIndexParams::default(),
        false,
    )
    .await
    .unwrap();
    assert_eq!(base.get_fragments().len(), 1, "one fragment");

    // No false positive: every id a data file names is a schema field id.
    let schema_ids = base
        .schema()
        .field_ids()
        .into_iter()
        .collect::<HashSet<_>>();
    for (path, fields) in file_field_ids(&base) {
        assert!(
            fields.iter().all(|id| schema_ids.contains(id)),
            "{path} names ids {fields:?} outside the schema's {schema_ids:?}"
        );
    }
    let note_id = base.schema().field("note").unwrap().id;
    let secret_id = base.schema().field("secret").unwrap().id;
    let files_before = file_field_ids(&base);
    let sidecars_before = sidecar_parents(&base).await;
    assert!(
        !sidecars_before.is_empty(),
        "the 5 MiB payloads must create dedicated Blob sidecars"
    );
    let expected = rows(&base).await;

    // Drop `note` and `secret` with a detached Project: the data file stays,
    // and its `fields` still names both dropped columns.
    let mut projected = base.schema().clone();
    projected
        .fields
        .retain(|field| field.name != "note" && field.name != "secret");
    projected.validate().unwrap();
    let projected = CommitBuilder::new(Arc::new(base.clone()))
        .with_detached(true)
        .with_skip_auto_cleanup(true)
        .execute(Transaction::new(
            base.version().version,
            Operation::Project {
                schema: projected,
                preserves_nullability: true,
            },
            None,
        ))
        .await
        .unwrap();
    assert_eq!(
        file_field_ids(&projected),
        files_before,
        "a drop keeps the data file and its field ids"
    );
    let live = projected
        .schema()
        .field_ids()
        .into_iter()
        .collect::<HashSet<_>>();
    let held = file_field_ids(&projected)
        .into_iter()
        .flat_map(|(_, fields)| fields)
        .filter(|id| !live.contains(id))
        .collect::<BTreeSet<_>>();
    // A Blob-v2 column is named by its own id; its descriptor children are
    // not listed.
    assert_eq!(
        held,
        BTreeSet::from([note_id, secret_id]),
        "the file still names exactly the dropped `note` and `secret`"
    );

    // Lance's planner does not select a fragment for its dropped columns, and
    // compacts by re-encoding, never by copying pages.
    let options = CompactionOptions::default();
    assert_eq!(options.compaction_mode(), CompactionMode::Reencode);
    assert_eq!(
        plan_compaction(&projected, &options)
            .await
            .unwrap()
            .num_tasks(),
        0,
        "the default planner leaves a lone fragment without deletions alone"
    );

    // A task naming the fragment rewrites it from the current schema.
    let task = CompactionTask {
        task: TaskData::rewrite_fragments(vec![projected.get_fragments()[0].metadata().clone()]),
        read_version: projected.version().version,
        options,
    };
    let result = task.execute(&projected).await.unwrap();
    assert!(
        result.row_addrs.is_some(),
        "the address-domain BTREE requests the original row addresses for remapping"
    );
    let next_id = projected.manifest.max_fragment_id().map_or(0, |id| id + 1);
    let mut new_fragments = result.new_fragments.clone();
    for (fragment, id) in new_fragments.iter_mut().zip(next_id..) {
        fragment.id = id;
    }
    let compacted = CommitBuilder::new(Arc::new(projected.clone()))
        .with_detached(true)
        .with_skip_auto_cleanup(true)
        .execute(Transaction::new(
            projected.version().version,
            Operation::Rewrite {
                groups: vec![RewriteGroup {
                    old_fragments: result.original_fragments.clone(),
                    new_fragments,
                }],
                rewritten_indices: Vec::new(),
                frag_reuse_index: None,
            },
            None,
        ))
        .await
        .unwrap();
    let files_after = file_field_ids(&compacted);
    assert!(
        files_after
            .iter()
            .all(|(path, _)| files_before.iter().all(|(old, _)| old != path)),
        "the rewrite replaces the data file"
    );
    for (path, fields) in &files_after {
        assert!(
            fields.iter().all(|id| live.contains(id)),
            "{path} still names a dropped field id: {fields:?}"
        );
    }
    let sidecars_after = sidecar_parents(&compacted).await;
    let new_sidecars = sidecars_after
        .difference(&sidecars_before)
        .cloned()
        .collect::<BTreeSet<_>>();
    assert!(
        !new_sidecars.is_empty()
            && new_sidecars
                .iter()
                .all(|parent| files_after.iter().any(|(path, _)| path == parent)),
        "the kept 5 MiB value moves to a sidecar of the new file: {new_sidecars:?}"
    );
    let compacted_dir = std::path::Path::new(uri).join("data");
    let sidecar_bytes = new_sidecars
        .iter()
        .map(|parent| {
            std::fs::read_dir(compacted_dir.join(parent.trim_end_matches(".lance")))
                .unwrap()
                .map(|entry| entry.unwrap().metadata().unwrap().len())
                .sum::<u64>()
        })
        .sum::<u64>();
    assert!(
        sidecar_bytes < 6 * 1024 * 1024,
        "only the kept 5 MiB value is carried, not the dropped one: {sidecar_bytes} bytes"
    );
    assert_eq!(rows(&compacted).await, expected, "rows survive the rewrite");
    let indices = compacted.load_indices().await.unwrap();
    assert!(
        indices
            .iter()
            .filter(|index| index.name == "name_idx")
            .all(|index| index
                .fragment_bitmap
                .as_ref()
                .is_some_and(|bitmap| compacted
                    .fragments()
                    .iter()
                    .all(|f| !bitmap.contains(f.id as u32)))),
        "an address-domain index without a remap cannot cover rewritten fragments"
    );
}

/// Helper: build a small fresh dataset in a tempdir. Pinned at V2_2 to match
/// production write paths (blob v2 requires V2_2; see `docs/dev/lance.md`).
async fn fresh_dataset(uri: &str) -> Dataset {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("value", DataType::Int32, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["alice", "bob"])),
            Arc::new(Int32Array::from(vec![1, 2])),
        ],
    )
    .unwrap();
    let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
    let params = WriteParams {
        mode: WriteMode::Create,
        enable_stable_row_ids: true,
        data_storage_version: Some(LanceFileVersion::V2_2),
        ..Default::default()
    };
    Dataset::write(reader, uri, Some(params)).await.unwrap()
}

/// Append one uniquely keyed row while preserving the V2_2/stable-row-id shape
/// used by the production tables. Tag/cleanup guards use this to create exact,
/// distinguishable versions without introducing a graph-level writer.
async fn append_guard_row(dataset: &mut Dataset, id: &str, value: i32) {
    let schema = Arc::new(Schema::from(dataset.schema()));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec![id])),
            Arc::new(Int32Array::from(vec![value])),
        ],
    )
    .unwrap();
    let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
    dataset
        .append(
            reader,
            Some(WriteParams {
                mode: WriteMode::Append,
                enable_stable_row_ids: true,
                data_storage_version: Some(LanceFileVersion::V2_2),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
}

/// Physical identity from public Lance surfaces (ADR 0024).
///
/// `BranchIdentifier` distinguishes named-ref lifetimes, the current
/// transaction UUID distinguishes main-dataset replacement where main's
/// identifier is necessarily empty, and the manifest e_tag gives object stores
/// an independent physical-object witness. The e_tag remains optional at the
/// type level for backends that omit it; the pinned Lance local filesystem backend
/// resolves a metadata-derived e_tag, and the local guards below require it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PublicPhysicalRefIncarnation {
    branch_identifier: BranchIdentifier,
    transaction_uuid: String,
    manifest_e_tag: Option<String>,
}

async fn public_physical_ref_incarnation(dataset: &Dataset) -> PublicPhysicalRefIncarnation {
    let branch_identifier = dataset
        .branch_identifier()
        .await
        .expect("the current dataset/ref must expose its public BranchIdentifier");
    let transaction = dataset
        .read_transaction()
        .await
        .expect("the current manifest transaction must be readable")
        .expect("a heads-format candidate cannot admit a manifest without a transaction UUID");
    assert!(
        !transaction.uuid.is_empty(),
        "a heads-format candidate cannot admit an empty transaction UUID"
    );
    let manifest_e_tag = dataset.manifest_location().e_tag.clone();
    let revalidated_branch_identifier = dataset
        .branch_identifier()
        .await
        .expect("the current dataset/ref must re-expose its public BranchIdentifier");
    assert_eq!(
        branch_identifier, revalidated_branch_identifier,
        "physical-ref capture must reject branch movement while reading manifest authority"
    );
    PublicPhysicalRefIncarnation {
        branch_identifier,
        transaction_uuid: transaction.uuid,
        manifest_e_tag,
    }
}

/// A fragment reader reads a data file in the dataset's own base through the
/// scan scheduler `FragReadConfig` passes, and a file the dataset reaches
/// through a `base_id` (the files a branch inherits) through a
/// maximum-bandwidth scheduler Lance 13 opens for it, ignoring the one
/// passed: the passed scheduler reads that file's rows without a byte.
/// `HydrateExec` bounds Lance's read-ahead with the scheduler it passes, and
/// for this reason reads a fragment holding an inherited file (a table fork
/// created before v11) one row per request (`fragment_rows` in
/// `engine/operators/hydrate.rs`). When this goes
/// red, Lance honors the passed scheduler for every base: drop that fallback
/// and this guard together.
#[tokio::test]
async fn fragment_reads_bypass_the_passed_scheduler_for_inherited_files() {
    use lance::dataset::fragment::FragReadConfig;
    use lance_io::scheduler::{ScanScheduler, SchedulerConfig};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("inherited.lance");
    let mut main = fresh_dataset(uri.to_str().unwrap()).await;
    let mut branch = main
        .create_branch("inherits", main.version().version, None)
        .await
        .unwrap();
    append_guard_row(&mut branch, "carol", 3).await;
    let store = branch.object_store(None).await.unwrap();
    let schema = branch.schema().project(&["value"]).unwrap();
    let mut seen = (false, false);
    for fragment in branch.get_fragments() {
        let inherited = fragment
            .metadata()
            .files
            .iter()
            .any(|file| file.base_id.is_some());
        let scheduler = ScanScheduler::new(Arc::clone(&store), SchedulerConfig::new(1 << 20));
        let reader = fragment
            .open(
                &schema,
                FragReadConfig::default()
                    .with_row_address(true)
                    .with_scan_scheduler(Arc::clone(&scheduler)),
            )
            .await
            .unwrap();
        let mut rows = 0;
        let mut tasks = reader.take(&[0], 1, None).await.unwrap();
        while let Some(task) = futures::StreamExt::next(&mut tasks).await {
            rows += task.await.unwrap().num_rows();
        }
        assert_eq!(rows, 1);
        let read = scheduler.stats().bytes_read;
        if inherited {
            seen.0 = true;
            assert_eq!(
                read, 0,
                "Lance read an inherited file through the passed scheduler: \
                 drop hydration's one-row fallback for inherited files"
            );
        } else {
            seen.1 = true;
            assert!(
                read > 0,
                "an own-base file must read through the passed scheduler"
            );
        }
    }
    assert_eq!(
        seen,
        (true, true),
        "the branch must hold an inherited and an own fragment"
    );
}

async fn recreate_named_branch_and_assert_token_changes(main: &mut Dataset, require_etag: bool) {
    let base_version = main.version().version;
    let first = main
        .create_branch("rfc024-physical-token", base_version, None)
        .await
        .expect("first named-ref incarnation must be created");
    let first_version = first.version().version;
    let first_token = public_physical_ref_incarnation(&first).await;

    main.force_delete_branch("rfc024-physical-token")
        .await
        .expect("first named-ref incarnation must be deleted completely");
    let second = main
        .create_branch("rfc024-physical-token", base_version, None)
        .await
        .expect("same-name named ref must be recreatable");
    let second_version = second.version().version;
    let second_token = public_physical_ref_incarnation(&second).await;

    assert_eq!(
        first_version, second_version,
        "the ABA fixture must recreate the named ref at the same numeric version"
    );
    assert_ne!(
        first_token.branch_identifier, second_token.branch_identifier,
        "a same-name/same-version named-ref recreation must mint a new BranchIdentifier"
    );
    assert_ne!(
        first_token.transaction_uuid, second_token.transaction_uuid,
        "the recreated named ref's current manifest must carry a new transaction UUID"
    );
    assert_ne!(
        first_token, second_token,
        "the complete public physical-ref token must reject named-ref ABA"
    );
    if require_etag {
        let first_etag = first_token
            .manifest_e_tag
            .as_deref()
            .expect("the selected backend must expose the first named-ref manifest e_tag");
        let second_etag = second_token
            .manifest_e_tag
            .as_deref()
            .expect("the selected backend must expose the recreated named-ref manifest e_tag");
        assert_ne!(
            first_etag, second_etag,
            "the selected backend must distinguish the recreated named-ref manifest object by e_tag"
        );
    }
}

/// RFC-023 substrate fixture: a V2_2 table whose internal `id` is Lance's
/// unenforced primary key. `note` is nullable so the matched-only partial-schema
/// guard can omit it without testing an unrelated nullability rejection.
async fn fresh_pk_dataset(uri: &str) -> Dataset {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false).with_metadata(
            [(LANCE_UNENFORCED_PRIMARY_KEY.to_string(), "true".to_string())]
                .into_iter()
                .collect(),
        ),
        Field::new("value", DataType::Int32, false),
        Field::new("note", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["alice", "bob"])),
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec![Some("a"), Some("b")])),
        ],
    )
    .unwrap();
    let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
    let params = WriteParams {
        mode: WriteMode::Create,
        enable_stable_row_ids: true,
        data_storage_version: Some(LanceFileVersion::V2_2),
        ..Default::default()
    };
    Dataset::write(reader, uri, Some(params)).await.unwrap()
}

fn pk_full_row(dataset: &Dataset, id: &str, value: i32) -> RecordBatch {
    let schema = Arc::new(Schema::from(dataset.schema()));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec![id])),
            Arc::new(Int32Array::from(vec![value])),
            Arc::new(StringArray::from(vec![Some("guard")])),
        ],
    )
    .unwrap()
}

async fn stage_pk_merge(
    dataset: Arc<Dataset>,
    batch: RecordBatch,
    on: &str,
    when_matched: WhenMatched,
    when_not_matched: WhenNotMatched,
    use_index: Option<bool>,
) -> UncommittedMergeInsert {
    let schema = batch.schema();
    let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
    let mut builder = MergeInsertBuilder::try_new(dataset, vec![on.to_string()]).unwrap();
    builder
        .when_matched(when_matched)
        .when_not_matched(when_not_matched)
        .conflict_retries(0);
    if let Some(use_index) = use_index {
        builder.use_index(use_index);
    }
    builder
        .try_build()
        .unwrap()
        .execute_uncommitted(reader)
        .await
        .unwrap()
}

fn transaction_inserted_rows_filter(transaction: &Transaction) -> Option<&KeyExistenceFilter> {
    match &transaction.operation {
        Operation::Update {
            inserted_rows_filter,
            ..
        } => inserted_rows_filter.as_ref(),
        other => panic!("expected merge_insert to stage Operation::Update, got {other:?}"),
    }
}

fn staged_inserted_rows_filter(staged: &UncommittedMergeInsert) -> Option<&KeyExistenceFilter> {
    let transaction_filter = transaction_inserted_rows_filter(&staged.transaction);
    assert_eq!(
        staged.inserted_rows_filter.as_ref(),
        transaction_filter,
        "the public uncommitted result and its transaction must expose the same key filter"
    );
    transaction_filter
}

fn assert_bloom_empty(filter: &KeyExistenceFilter, expected_empty: bool, case: &str) {
    let FilterType::Bloom { bitmap, .. } = &filter.filter else {
        panic!("{case}: pinned Lance should emit a Bloom key filter")
    };
    assert_eq!(
        bitmap.iter().all(|byte| *byte == 0),
        expected_empty,
        "{case}: unexpected Bloom-filter population state"
    );
}

#[derive(Debug, Clone, Copy)]
enum ConflictMatrixTxn {
    Filtered { id: &'static str, value: i32 },
    UnfilteredUpdate { id: &'static str, value: i32 },
    Append { id: &'static str, value: i32 },
}

async fn stage_conflict_matrix_txn(dataset: Arc<Dataset>, kind: ConflictMatrixTxn) -> Transaction {
    let (id, value) = match kind {
        ConflictMatrixTxn::Filtered { id, value }
        | ConflictMatrixTxn::UnfilteredUpdate { id, value }
        | ConflictMatrixTxn::Append { id, value } => (id, value),
    };
    let batch = pk_full_row(dataset.as_ref(), id, value);

    let transaction = match kind {
        ConflictMatrixTxn::Filtered { .. } => {
            stage_pk_merge(
                dataset,
                batch,
                "id",
                WhenMatched::UpdateAll,
                WhenNotMatched::InsertAll,
                Some(false),
            )
            .await
            .transaction
        }
        ConflictMatrixTxn::UnfilteredUpdate { .. } => {
            stage_pk_merge(
                dataset,
                batch,
                "value",
                WhenMatched::UpdateAll,
                WhenNotMatched::InsertAll,
                Some(false),
            )
            .await
            .transaction
        }
        ConflictMatrixTxn::Append { .. } => InsertBuilder::new(dataset)
            .with_params(&WriteParams {
                mode: WriteMode::Append,
                ..Default::default()
            })
            .execute_uncommitted(vec![batch])
            .await
            .unwrap(),
    };

    match kind {
        ConflictMatrixTxn::Filtered { .. } => assert!(
            transaction_inserted_rows_filter(&transaction).is_some(),
            "filtered matrix fixture must carry the PK filter"
        ),
        ConflictMatrixTxn::UnfilteredUpdate { .. } => assert!(
            transaction_inserted_rows_filter(&transaction).is_none(),
            "non-PK merge matrix fixture must be an unfiltered Update"
        ),
        ConflictMatrixTxn::Append { .. } => assert!(
            matches!(&transaction.operation, Operation::Append { .. }),
            "append matrix fixture must stage Operation::Append"
        ),
    }
    transaction
}

// --- Guard 1: LanceError::TooMuchWriteContention variant exists ------------
//
// `omnigraph-catalog/src/publisher.rs::map_lance_publish_error` pattern-matches on this
// variant to surface typed `OmniError::ManifestRowLevelCasContention`. If
// Lance renames the variant or removes the builder, this guard fails.

#[tokio::test]
async fn lance_error_too_much_write_contention_variant_exists() {
    let err = lance::Error::too_much_write_contention("guard");
    assert!(
        matches!(err, lance::Error::TooMuchWriteContention { .. }),
        "Lance::Error::TooMuchWriteContention variant missing or renamed; \
         update omnigraph-catalog/src/publisher.rs::map_lance_publish_error and \
         this guard, then re-pin docs/dev/lance.md."
    );
}

// --- Guard 1c: LanceError::DatasetAlreadyExists variant exists --------------
//
// `db/commit_graph.rs` creates an internal Lance table with a create-or-open
// idempotency fallback: a concurrent/prior create races, and the
// `DatasetAlreadyExists` arm falls back to `Dataset::open`. It matches the
// typed variant, NOT the display string ("Dataset already exists: ..."), which
// is not a Lance API contract. If Lance renames the variant the match silently
// stops catching the race and a re-create errors instead of opening — this
// guard turns red to force an update.

#[tokio::test]
async fn lance_error_dataset_already_exists_variant_exists() {
    let err = lance::Error::dataset_already_exists("guard");
    assert!(
        matches!(err, lance::Error::DatasetAlreadyExists { .. }),
        "Lance::Error::DatasetAlreadyExists variant missing or renamed; update the \
         db/commit_graph.rs create-or-open fallback and \
         this guard, then re-pin docs/dev/lance.md."
    );
}

// --- Guard 2: ManifestLocation field shape ---------------------------------
//
// `omnigraph-core/src/metadata.rs:134-138` reads `.path`, `.size`, `.e_tag`,
// `.naming_scheme` off `dataset.manifest_location()`. If any field renames
// or changes type, this guard fails to compile.

#[tokio::test]
async fn manifest_location_field_shape() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("guard.lance");
    let ds = fresh_dataset(uri.to_str().unwrap()).await;

    let loc = ds.manifest_location();
    // Explicit type bindings — these are the load-bearing assertions. If a
    // type drifts (e.g. .size: Option<u64> → .size: u64), this fails to
    // compile.
    let _path: &object_store::path::Path = &loc.path;
    let _size: Option<u64> = loc.size;
    let _e_tag: Option<String> = loc.e_tag.clone();
    let _scheme: ManifestNamingScheme = loc.naming_scheme;
    // Runtime sanity — naming_scheme should produce a Debug string we use
    // verbatim in `TableVersionMetadata::naming_scheme`.
    assert!(!format!("{:?}", loc.naming_scheme).is_empty());
}

// --- Guard 2a: shared client pool with cache-isolated Sessions ---------------
//
// OmniGraph uses a cached data Session and a zero-cache control Session. They
// must reuse the same object-store client pool without turning mutable-tip
// control metadata into a second shared cache. This exercises the public Lance
// construction with real Dataset opens: the second Session hits the first
// Session's live object store, while its own zero-sized metadata cache remains
// empty.

#[tokio::test]
async fn cached_and_zero_cache_sessions_share_store_registry_not_metadata_cache() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shared-registry-isolated-caches.lance");
    let uri = path.to_str().unwrap();
    drop(fresh_dataset(uri).await);

    let registry = Arc::new(ObjectStoreRegistry::default());
    let cached_session = Arc::new(Session::new(
        16 * 1024 * 1024,
        16 * 1024 * 1024,
        Arc::clone(&registry),
    ));
    let control_session = Arc::new(Session::new(0, 0, Arc::clone(&registry)));

    let before = registry.stats();
    let cached = DatasetBuilder::from_uri(uri)
        .with_session(Arc::clone(&cached_session))
        .load()
        .await
        .expect("the cached data Session must open the dataset");
    let after_cached = registry.stats();
    assert!(
        after_cached.misses > before.misses,
        "the first Session open must create an object-store client"
    );
    let cached_metadata_items = cached_session.metadata_cache_stats().await.num_entries;
    assert!(
        cached_metadata_items > 0,
        "a real data-Session open must populate its metadata cache"
    );
    assert_eq!(
        control_session.metadata_cache_stats().await.num_entries,
        0,
        "the control Session must not observe the data Session's metadata entries"
    );

    // Keep `cached` alive so the registry's weak entry still has a live store
    // for the control Session to reuse.
    let control = DatasetBuilder::from_uri(uri)
        .with_session(Arc::clone(&control_session))
        .load()
        .await
        .expect("the zero-cache control Session must open the dataset");
    let after_control = registry.stats();
    assert!(
        after_control.hits > after_cached.hits,
        "the control Session must reuse the data Session's live object-store client"
    );
    assert_eq!(
        after_control.misses, after_cached.misses,
        "the second Session must not build a duplicate client for identical store parameters"
    );
    assert_eq!(
        control_session.metadata_cache_stats().await.num_entries,
        0,
        "a control-plane open must leave the zero-sized metadata cache empty"
    );
    assert_eq!(cached.version().version, control.version().version);
}

/// Lance commits a reserved branch's tree through a
/// `CommitBuilder` it hands no session, so the commit, its existence probe of
/// the new location and the dataset it returns run on `Session::default()`, a
/// registry the graph did not build. Fence: "Bound branch create". Goes red at
/// the bump whose `create_branch` keeps the source's session; the fence's
/// workaround and the ref protocol's gap close there.
#[tokio::test]
async fn create_branch_commits_its_tree_on_a_default_session() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("create-branch-session.lance");
    let uri = path.to_str().unwrap();
    drop(fresh_dataset(uri).await);
    let registry = Arc::new(ObjectStoreRegistry::default());
    let session = Arc::new(Session::new(0, 0, Arc::clone(&registry)));
    let mut main = DatasetBuilder::from_uri(uri)
        .with_session(Arc::clone(&session))
        .load()
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&main.session().store_registry(), &registry));

    let version = main.version().version;
    let branch = main.create_branch("feature", version, None).await.unwrap();
    assert!(
        !Arc::ptr_eq(&branch.session(), &session)
            && !Arc::ptr_eq(&branch.session().store_registry(), &registry),
        "Lance's create_branch now commits on the source's session: drop the bound-branch-create workaround"
    );
}

// --- Guard 2b: Public physical-ref incarnation surfaces -----------
//
// A replacement can reuse the same URI, ref name and version. Pin the
// three witnesses that distinguish it on local and object-store datasets.

#[allow(
    dead_code,
    unreachable_code,
    unused_variables,
    unused_mut,
    clippy::diverging_sub_expression
)]
async fn _compile_public_physical_ref_incarnation_surfaces() -> lance::Result<()> {
    let ds: &Dataset = unimplemented!();
    let _branch_identifier: BranchIdentifier = ds.branch_identifier().await?;
    let transaction: Option<Transaction> = ds.read_transaction().await?;
    if let Some(transaction) = transaction {
        let _transaction_uuid: String = transaction.uuid;
    }
    let location: &ManifestLocation = ds.manifest_location();
    let _manifest_e_tag: Option<String> = location.e_tag.clone();
    Ok(())
}

#[tokio::test]
async fn public_physical_ref_token_rejects_local_same_version_aba() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rfc024-physical-token.lance");
    let uri = path.to_str().unwrap();

    let first = fresh_dataset(uri).await;
    let first_version = first.version().version;
    let first_token = public_physical_ref_incarnation(&first).await;
    drop(first);

    std::fs::remove_dir_all(&path).expect("the first local dataset must be deleted completely");
    let mut second = fresh_dataset(uri).await;
    let second_version = second.version().version;
    let second_token = public_physical_ref_incarnation(&second).await;

    assert_eq!(
        first_version, second_version,
        "the ABA fixture must recreate main at the same numeric version"
    );
    assert_eq!(
        first_token.branch_identifier, second_token.branch_identifier,
        "main's BranchIdentifier is intentionally stable/empty and cannot detect replacement"
    );
    assert_eq!(
        first_token.branch_identifier,
        BranchIdentifier::main(),
        "main must expose Lance's canonical empty BranchIdentifier"
    );
    assert_ne!(
        first_token.transaction_uuid, second_token.transaction_uuid,
        "the public current-transaction UUID must distinguish local main replacement"
    );
    let first_etag = first_token
        .manifest_e_tag
        .as_deref()
        .expect("pinned Lance must expose the first local main manifest's metadata-derived e_tag");
    let second_etag = second_token.manifest_e_tag.as_deref().expect(
        "pinned Lance must expose the recreated local main manifest's metadata-derived e_tag",
    );
    assert_ne!(
        first_etag, second_etag,
        "pinned Lance's local e_tag must distinguish the recreated main manifest object"
    );
    assert_ne!(
        first_token, second_token,
        "the complete public physical-ref token must reject local main ABA"
    );

    recreate_named_branch_and_assert_token_changes(&mut second, true).await;
}

/// Exercise native shared-Session discovery. Lance 13 returns a quoted local
/// ETag from commit and an unquoted one from direct local discovery. The clone
/// adapter owns normalization; this guard pins the upstream discrepancy and
/// still requires stable discovery across unchanged reopens. An ordinary
/// commit must rotate the transaction/e_tag witness, not the branch identifier.
/// Once the canonical first incarnation is cached, deleting and recreating
/// main at the same URI/version must still resolve the second incarnation
/// rather than reuse the cached transaction UUID. A fresh public DatasetBuilder
/// open is the cache-bypass fallback and must agree with the shared-Session
/// result.
#[tokio::test]
async fn local_physical_ref_token_survives_shared_session_aba_with_native_etag_quoting() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rfc024-shared-session-token.lance");
    let uri = path.to_str().unwrap();

    let first_committed = fresh_dataset(uri).await;
    let first_version = first_committed.version().version;
    let first_committed_token = public_physical_ref_incarnation(&first_committed).await;
    assert!(
        first_committed_token.manifest_e_tag.is_some(),
        "pinned Lance's public Dataset result must expose the local manifest's metadata-derived e_tag"
    );
    drop(first_committed);

    let shared_session = Arc::new(Session::default());
    let mut first = DatasetBuilder::from_uri(uri)
        .with_session(shared_session.clone())
        .load()
        .await
        .expect("the first local incarnation must reopen through the shared Session");
    let first_token = public_physical_ref_incarnation(&first).await;
    assert_eq!(
        first_committed_token.branch_identifier,
        first_token.branch_identifier
    );
    assert_eq!(
        first_committed_token.transaction_uuid,
        first_token.transaction_uuid
    );
    let discovered_etag = first_token
        .manifest_e_tag
        .as_ref()
        .expect("native local discovery must expose its metadata-derived ETag");
    assert!(!discovered_etag.starts_with('"'));
    assert_eq!(
        first_committed_token.manifest_e_tag,
        Some(format!("\"{discovered_etag}\"")),
        "Lance's native local ETag quoting changed; re-audit the narrow clone-adapter normalization"
    );

    let first_again = DatasetBuilder::from_uri(uri)
        .with_session(shared_session.clone())
        .load()
        .await
        .expect("the unchanged first incarnation must reopen from the shared Session");
    assert_eq!(
        first_token,
        public_physical_ref_incarnation(&first_again).await,
        "a canonical token must be stable across unchanged shared-Session reopens"
    );
    drop(first_again);

    append_guard_row(&mut first, "ordinary-head-advance", 3).await;
    let advanced_token = public_physical_ref_incarnation(&first).await;
    assert_eq!(
        advanced_token.branch_identifier, first_token.branch_identifier,
        "an ordinary main commit must preserve the native branch identifier"
    );
    assert_ne!(
        advanced_token.transaction_uuid, first_token.transaction_uuid,
        "the public composite is a current-HEAD witness: an ordinary commit must rotate its transaction UUID"
    );
    assert_ne!(
        advanced_token.manifest_e_tag, first_token.manifest_e_tag,
        "the public composite is a current-HEAD witness: an ordinary commit must rotate its manifest e_tag"
    );
    assert_ne!(
        advanced_token, first_token,
        "the current-HEAD witness must not be mistaken for an immutable dataset-incarnation token"
    );
    drop(first);

    std::fs::remove_dir_all(&path).expect("the first local dataset must be deleted completely");
    let second_committed = fresh_dataset(uri).await;
    let second_version = second_committed.version().version;
    assert_eq!(
        first_version, second_version,
        "the shared-Session ABA fixture must recreate main at the same numeric version"
    );
    drop(second_committed);

    let second = DatasetBuilder::from_uri(uri)
        .with_session(shared_session)
        .load()
        .await
        .expect("the recreated local incarnation must reopen through the original Session");
    let second_token = public_physical_ref_incarnation(&second).await;
    assert_ne!(
        first_token.transaction_uuid, second_token.transaction_uuid,
        "the shared Session must not return the deleted incarnation's cached transaction"
    );
    let first_etag = first_token
        .manifest_e_tag
        .as_deref()
        .expect("pinned Lance must retain the first local manifest's metadata-derived e_tag");
    let second_etag = second_token
        .manifest_e_tag
        .as_deref()
        .expect("pinned Lance must expose the recreated local manifest's metadata-derived e_tag");
    assert_ne!(
        first_etag, second_etag,
        "the shared Session must resolve the recreated local manifest's distinct e_tag"
    );
    assert_ne!(
        first_token, second_token,
        "the canonical public token must distinguish shared-Session local main ABA"
    );

    let fresh = DatasetBuilder::from_uri(uri)
        .load()
        .await
        .expect("a fresh public Session must reopen the recreated incarnation");
    assert_eq!(
        second_token,
        public_physical_ref_incarnation(&fresh).await,
        "fresh-session cache bypass must agree with the canonical shared-Session token"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn public_physical_ref_token_rejects_s3_same_version_aba() {
    let Ok(bucket) = std::env::var("OMNIGRAPH_S3_TEST_BUCKET") else {
        eprintln!(
            "SKIP public_physical_ref_token_rejects_s3_same_version_aba: \
             OMNIGRAPH_S3_TEST_BUCKET unset"
        );
        return;
    };
    let prefix = std::env::var("OMNIGRAPH_S3_TEST_PREFIX")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "omnigraph-itests".to_string());
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock must be after the Unix epoch")
        .as_nanos();
    let uri = format!(
        "s3://{bucket}/{prefix}/rfc024-physical-token/{}-{unique}.lance",
        std::process::id()
    );

    let first = fresh_dataset(&uri).await;
    let first_version = first.version().version;
    let first_token = public_physical_ref_incarnation(&first).await;
    let first_again = DatasetBuilder::from_uri(&uri)
        .load()
        .await
        .expect("the unchanged first S3/RustFS incarnation must reopen");
    assert_eq!(
        first_token,
        public_physical_ref_incarnation(&first_again).await,
        "the S3/RustFS token must be stable across an unchanged reopen"
    );
    drop(first_again);
    let (store, path) = lance_io::object_store::ObjectStore::from_uri(&uri)
        .await
        .expect("configured S3/RustFS dataset URI must resolve");
    drop(first);

    store
        .remove_dir_all(path.clone())
        .await
        .expect("the first S3/RustFS dataset must be deleted completely");
    let mut second = fresh_dataset(&uri).await;
    let second_version = second.version().version;
    let second_token = public_physical_ref_incarnation(&second).await;

    assert_eq!(
        first_version, second_version,
        "the ABA fixture must recreate S3/RustFS main at the same numeric version"
    );
    assert_eq!(
        first_token.branch_identifier, second_token.branch_identifier,
        "main's BranchIdentifier is intentionally stable/empty and cannot detect replacement"
    );
    assert_ne!(
        first_token.transaction_uuid, second_token.transaction_uuid,
        "the public current-transaction UUID must distinguish S3/RustFS main replacement"
    );
    let first_etag = first_token
        .manifest_e_tag
        .as_deref()
        .expect("S3/RustFS must expose the first main manifest e_tag");
    let second_etag = second_token
        .manifest_e_tag
        .as_deref()
        .expect("S3/RustFS must expose the recreated main manifest e_tag");
    assert_ne!(
        first_etag, second_etag,
        "S3/RustFS must distinguish the recreated main manifest object by e_tag"
    );
    assert_ne!(
        first_token, second_token,
        "the complete public physical-ref token must reject S3/RustFS main ABA"
    );

    recreate_named_branch_and_assert_token_changes(&mut second, true).await;

    drop(second);
    store
        .remove_dir_all(path)
        .await
        .expect("configured S3/RustFS test prefix cleanup must succeed");
}

// --- Guard 3: checkout_version + restore async chain -----------------------
//
// `db/manifest/recovery.rs:505-522` chains `Dataset::open(...).await?
// .checkout_version(N).await?.restore().await?` as the recovery rollback
// hammer. Compile-only — never runs.

#[allow(
    dead_code,
    unreachable_code,
    unused_variables,
    unused_mut,
    clippy::diverging_sub_expression
)]
async fn _compile_checkout_version_then_restore_signature() -> lance::Result<()> {
    let ds: Dataset = unimplemented!();
    let mut ds: Dataset = ds.checkout_version(1u64).await?;
    // `restore()` takes `&mut self` and returns `Result<()>`; the dataset
    // mutates in place. If Lance flips this to return a fresh `Dataset`
    // (consuming `self`), this guard fails to compile.
    let _: () = ds.restore().await?;
    Ok(())
}

// --- Guard 4: DatasetBuilder::from_namespace fluent chain ------------------
//
// `omnigraph-catalog/src/tests.rs` chains
// `DatasetBuilder::from_namespace(ns, vec![id]).await?.with_branch(...).with_version(...).load().await?`.
// Compile-only.

#[allow(
    dead_code,
    unreachable_code,
    unused_variables,
    unused_mut,
    clippy::diverging_sub_expression
)]
async fn _compile_dataset_builder_from_namespace_signature(
    ns: Arc<dyn LanceNamespace>,
) -> lance::Result<()> {
    let builder: DatasetBuilder =
        DatasetBuilder::from_namespace(ns, vec!["table".to_string()]).await?;
    let builder: DatasetBuilder = builder.with_branch("b", None);
    let builder: DatasetBuilder = builder.with_version(1u64);
    let _ds: Dataset = builder.load().await?;
    Ok(())
}

// --- Guard 5: MergeInsertBuilder fluent chain ------------------------------
//
// `omnigraph-catalog/src/publisher.rs` is the manifest CAS. If any method on
// the builder renames or changes signature, the publisher silently breaks.
// Compile-only.

#[allow(
    dead_code,
    unreachable_code,
    unused_variables,
    unused_mut,
    clippy::diverging_sub_expression
)]
async fn _compile_merge_insert_builder_method_chain() -> lance::Result<()> {
    use lance::dataset::MergeStats;

    let ds: Arc<Dataset> = unimplemented!();
    let job = MergeInsertBuilder::try_new(ds, vec!["object_id".to_string()])?
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::InsertAll)
        .conflict_retries(0)
        .use_index(false)
        .try_build()?;

    // execute_reader takes `impl StreamingWriteSource` (lance trait), which
    // RecordBatchIterator implements. Pin the return shape
    // `(Arc<Dataset>, MergeStats)` — the publisher's CAS loop depends on
    // both: the new Dataset to advance HEAD, the stats for the audit row.
    let source: RecordBatchIterator<Vec<Result<RecordBatch, arrow_schema::ArrowError>>> =
        unimplemented!();
    let result: (Arc<Dataset>, MergeStats) = job.execute_reader(source).await?;
    let _ds: Arc<Dataset> = result.0;
    let _stats: MergeStats = result.1;
    Ok(())
}

// --- Guard 6: WriteParams::default() leaves data_storage_version = None ----
//
// Our V2_2 pin is load-bearing for blob v2 (verified earlier this session
// when V2_1 produced "Blob v2 requires file version >= 2.2" on 13 blob
// tests). If Lance changes the default to pin some version itself, audit
// every `data_storage_version: Some(LanceFileVersion::V2_2)` site.

#[test]
fn write_params_default_does_not_set_storage_version() {
    let params = WriteParams::default();
    assert_eq!(
        params.data_storage_version, None,
        "WriteParams::default().data_storage_version is no longer None; \
         audit every explicit V2_2 pin (see rg 'LanceFileVersion::V2_2')."
    );
}

// --- Guard 7: compact_files signature --------------------------------------
//
// `db/omnigraph/optimize.rs:107` calls `compact_files(&mut ds, options, None)`.
// Compile-only.

#[allow(
    dead_code,
    unreachable_code,
    unused_variables,
    unused_mut,
    clippy::diverging_sub_expression
)]
async fn _compile_compact_files_signature() -> lance::Result<()> {
    let mut ds: Dataset = unimplemented!();
    let options: CompactionOptions = CompactionOptions::default();
    let _metrics = compact_files(&mut ds, options, None).await?;
    Ok(())
}

// --- Guard 8: DeleteBuilder::execute_uncommitted returns
//     UncommittedDelete { transaction, affected_rows, num_deleted_rows } ---
//
// `table_store.rs::stage_delete` uses the two-phase delete (lance#6658, Lance
// 7.0): it reads `num_deleted_rows` (0 ⇒ no-op `None`) and stages `transaction`
// WITHOUT committing, instead of the inline `Dataset::delete`. It must also
// preserve `affected_rows` and pass it to `CommitBuilder::with_affected_rows`
// through `StagedWrite`; dropping it disables Lance's row-level rebase metadata.
// Compile-only.
#[allow(
    dead_code,
    unreachable_code,
    unused_variables,
    unused_mut,
    clippy::diverging_sub_expression
)]
async fn _compile_uncommitted_delete_field_shape() -> lance::Result<()> {
    use lance::dataset::DeleteBuilder;
    use lance_select::mask::RowAddrTreeMap;
    let ds: Arc<Dataset> = unimplemented!();
    let staged = DeleteBuilder::new(ds, "x = 1")
        .execute_uncommitted()
        .await?;
    let _txn: lance::dataset::transaction::Transaction = staged.transaction;
    let _num_deleted: u64 = staged.num_deleted_rows;
    let _affected: Option<RowAddrTreeMap> = staged.affected_rows;
    Ok(())
}

// --- Guard 8a: full-table vector indexing exposes uncommitted metadata -----
//
// EnsureIndices batches BTREE, FTS, and the current one-segment full-table
// vector shape into one exact `Operation::CreateIndex`. This requires the
// pinned Lance builder to return complete public `IndexMetadata` without committing
// HEAD. Compile-only: a Lance bump that removes or narrows the surface must
// turn the compatibility smoke test red.
#[allow(
    dead_code,
    unreachable_code,
    unused_variables,
    unused_mut,
    clippy::diverging_sub_expression
)]
async fn _compile_uncommitted_full_table_vector_index_shape() -> lance::Result<()> {
    use lance::index::vector::VectorIndexParams;
    use lance_linalg::distance::MetricType;
    use lance_table::format::IndexMetadata;

    let mut ds: Dataset = unimplemented!();
    let params = VectorIndexParams::ivf_flat(1, MetricType::L2);
    let metadata: IndexMetadata = ds
        .create_index_builder(&["embedding"], IndexType::Vector, &params)
        .replace(true)
        .execute_uncommitted()
        .await?;
    let _transaction_shape = Operation::CreateIndex {
        new_indices: vec![metadata],
        removed_indices: Vec::new(),
    };
    Ok(())
}

// --- Guard 8b: MergeInsertJob::execute_uncommitted returns
//     UncommittedMergeInsert { transaction, affected_rows, stats, inserted_rows_filter } ---
//
// `TableStore::stage_keyed_write` has the same staged commit contract as
// delete: the Lance transaction and `affected_rows` metadata must travel
// together into `commit_staged`.
#[allow(
    dead_code,
    unreachable_code,
    unused_variables,
    unused_mut,
    clippy::diverging_sub_expression
)]
async fn _compile_uncommitted_merge_insert_field_shape() -> lance::Result<()> {
    use lance_select::mask::RowAddrTreeMap;
    let ds: Arc<Dataset> = unimplemented!();
    let source: Box<dyn arrow_array::RecordBatchReader + Send> = unimplemented!();
    let builder = MergeInsertBuilder::try_new(ds, vec!["x".to_string()])?;
    let job = builder.try_build()?;
    let staged = job.execute_uncommitted(source).await?;
    let Operation::Update { .. } = &staged.transaction.operation else {
        unreachable!()
    };
    let _txn: lance::dataset::transaction::Transaction = staged.transaction;
    let _affected: Option<RowAddrTreeMap> = staged.affected_rows;
    let _stats = staged.stats;
    let _inserted_rows_filter = staged.inserted_rows_filter;
    Ok(())
}

// --- Guard 9: force_delete_branch semantics --------------------------------
//
// These are substrate properties. Omnigraph does not exercise this raw
// operation during table cleanup, even for a missing or unregistered ref.
//   1. plain `delete_branch` errors on a missing ref;
//   2. `force_delete_branch` removes an existing (forked) branch — the orphan
//      case, where a `tree/{branch}/` exists;
//   3. `force_delete_branch` on a *fully-absent* branch (no tree dir) is
//      idempotent. Beta.18 maps object-store absence to Lance `NotFound`, and
//      branch cleanup now treats that as success. Pin the positive contract;
//   4. a clone-only zombie (branch dataset present, BranchContents absent)
//      blocks raw create and is reclaimed by `force_delete_branch`. Lance's
//      tree can survive interrupted deletion after the ref was removed;
//   5. for a live slash-name path-child, force deletion cleans the ancestor's
//      own dataset and preserves the child's separate branch;
//   6. Lance refuses even force deletion while a tag targets the branch.
//      The ref, tree, and tagged snapshot remain readable until the tag is
//      explicitly removed. Graph-level retention authority remains separate.

// Incarnation-suffixed ref names. OmniGraph names every graph-branch life
// `{logical}.{ULID}`. This pins the substrate facts that design relies on:
// Lance accepts the name, stores the life at `tree/{logical}.{ULID}/` as a
// SIBLING of any bare `tree/{logical}/`, and a recreation under a new suffix
// shares no path with a lingering dead tree, so the dead tree is inert
// garbage rather than a clone-target collision.
#[tokio::test]
async fn incarnation_suffixed_branch_names_are_path_disjoint() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("guard-incarnation.lance");
    let uri = uri.to_str().unwrap();
    let mut ds = fresh_dataset(uri).await;
    let base = ds.version().version;

    let first = "feature.01ARZ3NDEKTSV4RRFFQ69G5FAV";
    let second = "feature.01BX5ZZKBKACTAV9WEVGEMMVRZ";
    ds.create_branch(first, base, None)
        .await
        .expect("Lance must accept a `.`-suffixed segment as a branch name");
    let tree = std::path::Path::new(uri).join("tree");
    assert!(tree.join(first).is_dir(), "the life lives at tree/{first}");
    assert!(
        !tree.join("feature").exists(),
        "a suffixed life must not create or nest under a bare tree/feature/"
    );

    // Simulate a delete whose tree removal never settled: remove only the ref.
    std::fs::remove_file(
        std::path::Path::new(uri)
            .join("_refs")
            .join("branches")
            .join(format!("{first}.json")),
    )
    .unwrap();
    assert!(
        tree.join(first).is_dir(),
        "precondition: the dead life's tree lingers"
    );

    // A new life under a new suffix is unaffected by the dead tree.
    ds.create_branch(second, base, None)
        .await
        .expect("a recreation under a new incarnation never collides with a dead tree");
    assert!(tree.join(second).is_dir());
    let branches = ds.list_branches().await.unwrap();
    assert!(branches.contains_key(second));
    assert!(
        !branches.contains_key(first),
        "the dead life is unlisted: ref absence is the only authority Lance keeps"
    );
    // A lingering tree still holds files, but named checkouts require its ref.
    assert!(tree.join(first).is_dir());
    for version in [None, Some(base)] {
        assert!(matches!(
            ds.checkout_version((first, version)).await,
            Err(lance::Error::RefNotFound { .. })
        ));
    }
    assert_eq!(
        ds.checkout_branch(second).await.unwrap().version().version,
        base
    );
}

#[tokio::test]
async fn force_delete_branch_semantics() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("guard9.lance");
    let uri = uri.to_str().unwrap();
    let mut ds = fresh_dataset(uri).await;

    // (1) Plain delete of a never-created branch errors (RefNotFound).
    assert!(
        ds.delete_branch("nope").await.is_err(),
        "Dataset::delete_branch on a missing ref should error"
    );

    // (2) force_delete_branch removes an existing (forked) branch.
    let base = ds.version().version;
    let feature = ds.create_branch("feature", base, None).await.unwrap();
    let feature_version = feature.version().version;
    let branch_delete_tag = concat!(
        "ogcp_v1_01J00000000000000000000000_t_",
        "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
    );
    ds.tags()
        .create(branch_delete_tag, ("feature", feature_version))
        .await
        .expect("the deterministic internal spelling must be a valid Lance tag");
    let error = ds
        .force_delete_branch("feature")
        .await
        .expect_err("a named-branch tag must fence even force deletion");
    assert!(matches!(error, lance::Error::RefConflict { .. }));
    assert!(
        ds.list_branches().await.unwrap().contains_key("feature"),
        "a tag-blocked deletion must preserve the branch ref"
    );
    assert!(
        std::path::Path::new(uri)
            .join("tree")
            .join("feature")
            .exists(),
        "a tag-blocked deletion must preserve the physical branch tree"
    );
    assert_eq!(
        ds.tags().get(branch_delete_tag).await.unwrap().version,
        feature_version,
        "branch deletion must not be mistaken for tag deletion"
    );
    let tagged = ds.checkout_version(branch_delete_tag).await.unwrap();
    assert_eq!(
        tagged.count_rows(None).await.unwrap(),
        feature.count_rows(None).await.unwrap(),
        "a tag-blocked deletion must preserve the tagged snapshot"
    );
    ds.tags().delete(branch_delete_tag).await.unwrap();
    ds.force_delete_branch("feature").await.unwrap();
    assert!(!ds.list_branches().await.unwrap().contains_key("feature"));
    assert!(
        !std::path::Path::new(uri)
            .join("tree")
            .join("feature")
            .exists(),
        "after removing the tag, force deletion must reclaim the branch tree"
    );

    // (3) Force delete is idempotent even when both the ref and tree are absent.
    ds.force_delete_branch("never").await.unwrap();

    // (4) Interrupt deletion after the ref is gone and before tree removal.
    ds.create_branch("zombie", base, None).await.unwrap();
    std::fs::remove_file(
        std::path::Path::new(uri)
            .join("_refs")
            .join("branches")
            .join("zombie.json"),
    )
    .unwrap();
    assert!(
        !ds.list_branches().await.unwrap().contains_key("zombie"),
        "BranchContents is the authority; the clone-only tree must not list as a branch"
    );
    assert!(
        ds.create_branch("zombie", base, None).await.is_err(),
        "the clone-only tree should block an unclassified raw create"
    );
    ds.force_delete_branch("zombie").await.unwrap();
    assert!(
        !std::path::Path::new(uri)
            .join("tree")
            .join("zombie")
            .exists(),
        "force_delete_branch must reclaim the clone-only tree"
    );

    // (5) Slash-separated physical paths overlap even for independent clones.
    let child = ds
        .create_branch("ancestor/child", base, None)
        .await
        .unwrap();
    let child_rows = rfc_detached_only_values(&child).await;
    ds.create_branch("ancestor", base, None).await.unwrap();
    ds.force_delete_branch("ancestor").await.unwrap();
    let refs = ds.list_branches().await.unwrap();
    assert!(!refs.contains_key("ancestor"));
    assert!(refs.contains_key("ancestor/child"));
    assert!(
        !std::path::Path::new(uri)
            .join("tree/ancestor/_versions")
            .exists()
    );
    let child = DatasetBuilder::from_uri(uri)
        .load()
        .await
        .unwrap()
        .checkout_branch("ancestor/child")
        .await
        .unwrap();
    assert_eq!(rfc_detached_only_values(&child).await, child_rows);
}

// --- Guard 9b: Exact tag targets and sparse cleanup protection -----------
//
// These Lance properties were tested for the design recorded in ADR 0025.
//   * the proposed deterministic `ogcp_v1_...` spellings are valid tag names;
//   * exact main and named-branch targets remain distinct even at overlapping
//     numeric versions;
//   * a sparse tagged old version survives cleanup while adjacent eligible
//     versions are reclaimed; and
//   * deleting the tag makes that last old version reclaimable.
#[tokio::test]
async fn native_tags_pin_exact_main_and_named_branch_versions_through_cleanup() {
    const MAIN_TAG: &str = concat!(
        "ogcp_v1_01J00000000000000000000000_m_",
        "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
    );
    const TABLE_TAG: &str = concat!(
        "ogcp_v1_01J00000000000000000000000_t_",
        "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
    );

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("guard9b.lance");
    let uri = uri.to_str().unwrap();
    let mut main = fresh_dataset(uri).await;

    let main_v1 = main.version().version;
    append_guard_row(&mut main, "main-only", 10).await;
    let main_v2 = main.version().version;
    assert_eq!(
        main_v2,
        main_v1 + 1,
        "the main fixture must have two versions"
    );

    // Fork from main v1 after main has advanced. The branch deliberately
    // reuses numeric v1 so the tag's branch component is load-bearing.
    let mut feature = main
        .create_branch("checkpoint-feature", main_v1, None)
        .await
        .unwrap();
    let feature_v1 = feature.version().version;
    assert_eq!(feature_v1, main_v1);
    append_guard_row(&mut feature, "feature-v2", 20).await;
    let feature_v2 = feature.version().version;
    append_guard_row(&mut feature, "feature-v3", 30).await;
    let feature_v3 = feature.version().version;
    append_guard_row(&mut feature, "feature-v4", 40).await;
    let feature_v4 = feature.version().version;
    assert_eq!((feature_v2, feature_v3, feature_v4), (2, 3, 4));

    let main_head_before_tags = main.version().version;
    let feature_head_before_tags = feature.version().version;
    main.tags()
        .create(MAIN_TAG, (None::<&str>, Some(main_v1)))
        .await
        .expect("the deterministic manifest-tag spelling must be accepted");
    main.tags()
        .create(TABLE_TAG, ("checkpoint-feature", feature_v2))
        .await
        .expect("the deterministic table-tag spelling must be accepted");

    let main_contents = main.tags().get(MAIN_TAG).await.unwrap();
    assert_eq!(main_contents.branch, None);
    assert_eq!(main_contents.version, main_v1);
    let table_contents = main.tags().get(TABLE_TAG).await.unwrap();
    assert_eq!(table_contents.branch.as_deref(), Some("checkpoint-feature"));
    assert_eq!(table_contents.version, feature_v2);
    assert_eq!(
        main.version().version,
        main_head_before_tags,
        "tag creation is auxiliary metadata and must not advance main"
    );
    assert_eq!(
        feature.version().version,
        feature_head_before_tags,
        "tag creation is auxiliary metadata and must not advance the named branch"
    );

    let tagged_main = main.checkout_version(MAIN_TAG).await.unwrap();
    assert_eq!(tagged_main.version().version, main_v1);
    assert_eq!(tagged_main.count_rows(None).await.unwrap(), 2);
    let tagged_feature = main.checkout_version(TABLE_TAG).await.unwrap();
    assert_eq!(tagged_feature.version().version, feature_v2);
    assert_eq!(tagged_feature.count_rows(None).await.unwrap(), 3);

    let cleanup_policy = CleanupPolicy {
        before_version: Some(feature_v4),
        error_if_tagged_old_versions: false,
        ..Default::default()
    };
    let removed = cleanup_old_versions(&feature, cleanup_policy.clone())
        .await
        .unwrap();
    assert_eq!(
        removed.old_versions, 2,
        "branch v1 and v3 are eligible and untagged; sparse tagged v2 must survive"
    );
    assert!(feature.checkout_version(feature_v1).await.is_err());
    assert!(feature.checkout_version(feature_v3).await.is_err());
    assert!(feature.checkout_version(feature_v2).await.is_ok());
    assert!(feature.checkout_version(feature_v4).await.is_ok());
    assert!(
        main.checkout_version(MAIN_TAG).await.is_ok(),
        "branch cleanup must not confuse an overlapping main-version tag with a branch tag"
    );

    main.tags().delete(TABLE_TAG).await.unwrap();
    let removed = cleanup_old_versions(&feature, cleanup_policy)
        .await
        .unwrap();
    assert_eq!(
        removed.old_versions, 1,
        "deleting the tag must make the formerly pinned branch v2 reclaimable"
    );
    assert!(feature.checkout_version(feature_v2).await.is_err());
    assert!(
        main.checkout_version(MAIN_TAG).await.is_ok(),
        "deleting one deterministic tag must not disturb a different checkpoint target"
    );
}

// --- Guard 10: blob-column compaction works in this Lance ------------------
//
// Historical: Lance 8 fixed the first blob-v2 compaction failure, but Lance 9
// still misclassified a valid empty inline blob at the start of a fragment as
// null during compaction (lance#7965); the blob-v1 form could also damage a
// neighbouring payload. Lance 10 fixes that defect and makes the planned blob
// selectors total: every requested stable row id produces one result, null is
// `None`, and valid empty is `Some(empty)`. This is the exact positive guard for
// the Lance 10 prerequisite. A future Lance bump that turns it red is blocked;
// if that bump must proceed, it must carry an upstream fix or a tested
// per-table compaction skip in the same change.

#[tokio::test]
async fn compact_files_succeeds_on_blob_columns() {
    use arrow_array::types::{Int32Type, UInt64Type};

    async fn assert_exact_blob_contract(
        dataset: &Arc<Dataset>,
        expected: &[(i32, Option<Vec<u8>>)],
    ) -> Vec<u64> {
        let mut scanner = dataset.scan();
        scanner.with_row_id();
        scanner.blob_handling(BlobHandling::AllBinary);
        let batch = scanner
            .project(&["id", "content"])
            .unwrap()
            .try_into_batch()
            .await
            .unwrap();
        let ids = batch
            .column_by_name("id")
            .unwrap()
            .as_primitive::<Int32Type>();
        let contents = batch.column_by_name("content").unwrap().as_binary::<i64>();
        let row_ids = batch
            .column_by_name(ROW_ID)
            .unwrap()
            .as_primitive::<UInt64Type>()
            .values()
            .to_vec();

        let arrow_values = (0..batch.num_rows())
            .map(|row| {
                (
                    ids.value(row),
                    contents.is_valid(row).then(|| contents.value(row).to_vec()),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            arrow_values, expected,
            "AllBinary scan must preserve null validity, valid empty, and exact neighbouring bytes"
        );
        assert!(contents.is_null(1), "the null blob must remain Arrow-null");
        assert!(
            contents.is_valid(2) && contents.value(2).is_empty(),
            "the valid empty blob must remain non-null"
        );

        // Deliberately request row 3 twice and scramble the order. Every
        // selection API below must preserve both request order and duplicates.
        let request_order = [3_usize, 2, 3, 1, 0];
        let requested_row_ids = request_order
            .iter()
            .map(|&index| row_ids[index])
            .collect::<Vec<_>>();
        let requested_values = request_order
            .iter()
            .map(|&index| &expected[index].1)
            .collect::<Vec<_>>();
        let planned = dataset
            .read_blobs("content")
            .unwrap()
            .with_row_ids(requested_row_ids.clone())
            .execute()
            .await
            .unwrap();
        assert_eq!(
            planned.len(),
            requested_values.len(),
            "read_blobs must return one result per stable-row-id selection"
        );
        for (actual, expected_bytes) in planned.iter().zip(&requested_values) {
            assert_eq!(
                actual.data.as_deref(),
                expected_bytes.as_deref(),
                "read_blobs must preserve order/duplicates and distinguish null from valid empty"
            );
        }

        let files = dataset
            .take_blobs(&requested_row_ids, "content")
            .await
            .unwrap();
        assert_eq!(
            files.len(),
            requested_values.len(),
            "take_blobs must return one result per stable-row-id selection"
        );
        for (actual, expected_bytes) in files.iter().zip(&requested_values) {
            match (actual, *expected_bytes) {
                (None, None) => {}
                (Some(file), Some(expected_bytes)) => {
                    assert_eq!(file.size(), expected_bytes.len() as u64);
                    assert_eq!(file.read().await.unwrap().as_ref(), expected_bytes);
                }
                _ => panic!(
                    "take_blobs must preserve order/duplicates and distinguish null from valid empty"
                ),
            }
        }

        let requests = [
            BlobRangeRequest::new(row_ids[3], 0, 4),
            BlobRangeRequest::new(row_ids[2], 0, 0),
            BlobRangeRequest::new(row_ids[3], 4, 4),
            // Blob-local bounds are not evaluated for null values.
            BlobRangeRequest::new(row_ids[1], 128, 64),
        ];
        let ranges = dataset
            .read_blob_ranges("content")
            .unwrap()
            .with_row_ids(requests)
            .execute()
            .await
            .unwrap();
        let expected_ranges: [Option<&[u8]>; 4] = [
            Some(&expected[3].1.as_ref().unwrap()[..4]),
            Some(&[]),
            Some(&expected[3].1.as_ref().unwrap()[4..8]),
            None,
        ];
        assert_eq!(ranges.len(), expected_ranges.len());
        for (request_index, (actual, expected_bytes)) in
            ranges.iter().zip(expected_ranges).enumerate()
        {
            assert_eq!(actual.request_index, request_index);
            assert_eq!(actual.data.as_deref(), expected_bytes);
        }

        row_ids
    }

    async fn assert_stable_row_id_failure(
        dataset: &Arc<Dataset>,
        valid_row_id: u64,
        rejected_row_id: u64,
        case: &str,
    ) {
        let row_ids = [valid_row_id, rejected_row_id, valid_row_id];
        let error = dataset
            .take_blobs(&row_ids, "content")
            .await
            .expect_err("take_blobs must reject the complete selection");
        assert!(
            matches!(error, lance::Error::InvalidInput { .. }),
            "take_blobs {case} stable row id must be a typed InvalidInput, got {error:?}"
        );

        let error = dataset
            .read_blobs("content")
            .unwrap()
            .with_row_ids(row_ids)
            .execute()
            .await
            .expect_err("read_blobs must reject the complete selection");
        assert!(
            matches!(error, lance::Error::InvalidInput { .. }),
            "read_blobs {case} stable row id must be a typed InvalidInput, got {error:?}"
        );

        let requests = row_ids.map(|row_id| BlobRangeRequest::new(row_id, 0, 0));
        let error = dataset
            .read_blob_ranges("content")
            .unwrap()
            .with_row_ids(requests)
            .execute()
            .await
            .expect_err("read_blob_ranges must reject the complete selection");
        assert!(
            matches!(error, lance::Error::InvalidInput { .. }),
            "read_blob_ranges {case} stable row id must be a typed InvalidInput, got {error:?}"
        );
    }

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("guard10-blob.lance");
    let uri = uri.to_str().unwrap();

    let expected = vec![
        (0, Some(vec![b'0'; 80])),
        (1, None),
        // `max_rows_per_file = 2`: valid empty leads the second fragment.
        (2, Some(Vec::new())),
        (3, Some(vec![b'3'; 80])),
        (4, Some(vec![b'4'; 80])),
        (5, Some(vec![b'5'; 80])),
    ];
    let mut content = BlobArrayBuilder::new(expected.len());
    for (_, value) in &expected {
        match value {
            Some(value) => content.push_bytes(value).unwrap(),
            None => content.push_null().unwrap(),
        }
    }
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        lance::blob::blob_field("content", true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from_iter_values(0..expected.len() as i32)),
            content.finish().unwrap(),
        ],
    )
    .unwrap();
    let mut ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: true,
            data_storage_version: Some(LanceFileVersion::V2_2),
            max_rows_per_file: 2,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        ds.get_fragments().len(),
        3,
        "guard requires the empty blob to lead the second of three fragments"
    );

    let row_ids_before = assert_exact_blob_contract(&Arc::new(ds.clone()), &expected).await;
    let metrics = compact_files(&mut ds, CompactionOptions::default(), None)
        .await
        .expect(
            "compact_files failed the Lance 10 null/empty blob prerequisite; block the \
             dependency bump unless it carries an upstream fix or a tested compaction skip",
        );
    assert!(
        metrics.fragments_removed >= 3 && metrics.fragments_added >= 1,
        "expected a real rewrite of the multi-fragment blob table, got {metrics:?}"
    );
    assert_eq!(
        ds.get_fragments().len(),
        1,
        "compaction must coalesce the three-fragment reproducer"
    );
    let compacted = Arc::new(ds.clone());
    let row_ids_after = assert_exact_blob_contract(&compacted, &expected).await;
    assert_eq!(
        row_ids_after, row_ids_before,
        "compaction must preserve stable row ids as well as blob values"
    );
    assert_stable_row_id_failure(&compacted, row_ids_after[0], u64::MAX, "unknown").await;

    let deleted_row_id = row_ids_after[4];
    let deleted = ds.delete("id = 4").await.unwrap();
    assert_eq!(deleted.num_deleted_rows, 1);
    assert_stable_row_id_failure(
        &deleted.new_dataset,
        row_ids_after[0],
        deleted_row_id,
        "deleted",
    )
    .await;

    assert_batched_blob_reads_cover_every_placement(dir.path()).await;
}

/// Guard 10, continued: every managed placement, null and valid empty survive
/// compaction, a small-buffer `read_blobs` stream equals `execute()` in request
/// order with duplicates, a taken value leaves the next I/O batch unread, and
/// an external row is resolved and read.
async fn assert_batched_blob_reads_cover_every_placement(dir: &std::path::Path) {
    use arrow_array::types::UInt64Type;

    let external_path = dir.join("external-source.bin");
    std::fs::write(&external_path, b"external payload bytes").unwrap();
    let external_uri = url::Url::from_file_path(&external_path)
        .unwrap()
        .to_string();
    let values: Vec<Option<Vec<u8>>> = vec![
        Some(vec![b'i'; 80]),
        Some(vec![b'p'; 96 * 1024]),
        None,
        Some(Vec::new()),
        Some(vec![b'd'; 5 * 1024 * 1024]),
        Some(vec![b'q'; 70 * 1024]),
    ];
    let external_row = values.len();
    let mut content = BlobArrayBuilder::new(values.len() + 1);
    for value in &values {
        match value {
            Some(value) => content.push_bytes(value).unwrap(),
            None => content.push_null().unwrap(),
        }
    }
    content.push_uri(external_uri.as_str()).unwrap();
    let rows = values.len() + 1;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        lance::blob::blob_field("content", true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from_iter_values(0..rows as i32)),
            content.finish().unwrap(),
        ],
    )
    .unwrap();
    let mut ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        dir.join("guard10-placements.lance").to_str().unwrap(),
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: true,
            data_storage_version: Some(LanceFileVersion::V2_2),
            allow_external_blob_outside_bases: true,
            max_rows_per_file: 3,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    assert!(ds.get_fragments().len() > 1);
    compact_files(&mut ds, CompactionOptions::default(), None)
        .await
        .unwrap();
    assert_eq!(ds.get_fragments().len(), 1);
    let ds = Arc::new(ds);

    let mut scanner = ds.scan();
    scanner.with_row_id();
    scanner.project(&["id", "content"]).unwrap();
    let batch = scanner.try_into_batch().await.unwrap();
    let descriptions = batch.column_by_name("content").unwrap().as_struct();
    let kinds = descriptions
        .column_by_name("kind")
        .unwrap()
        .as_primitive::<arrow_array::types::UInt8Type>();
    let placements = (0..descriptions.len())
        .filter(|&row| descriptions.is_valid(row))
        .map(|row| kinds.value(row))
        .collect::<HashSet<_>>();
    assert_eq!(
        placements,
        HashSet::from([0, 1, 2, 3]),
        "the guard needs inline, packed, dedicated and external rows"
    );
    let row_ids = batch
        .column_by_name(ROW_ID)
        .unwrap()
        .as_primitive::<UInt64Type>()
        .values()
        .to_vec();
    assert_eq!(row_ids.len(), rows);

    let request_order = [4_usize, 1, 3, 4, 0, 2, 5, 1];
    let requested = request_order
        .iter()
        .map(|&index| row_ids[index])
        .collect::<Vec<_>>();
    let collected = ds
        .read_blobs("content")
        .unwrap()
        .with_row_ids(requested.clone())
        .preserve_order(true)
        .execute()
        .await
        .unwrap();
    let streamed: Vec<_> = ds
        .read_blobs("content")
        .unwrap()
        .with_row_ids(requested)
        .preserve_order(true)
        .with_io_buffer_size_bytes(64 * 1024)
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(
        streamed, collected,
        "a small-buffer read_blobs stream must equal execute()"
    );
    assert_eq!(streamed.len(), request_order.len());
    for (blob, &index) in streamed.iter().zip(&request_order) {
        assert_eq!(
            blob.data.as_deref(),
            values[index].as_deref(),
            "read_blobs must keep request order, duplicates, null and valid empty (row {index})"
        );
    }

    // Export holds one stream per Blob column across a batch's rows and takes
    // one value at a time, so its memory bound is Lance planning request-order
    // I/O batches no larger than the buffer (a larger value alone) and reading
    // a batch only when the stream reaches it. Under a 64 KiB buffer the
    // 80-byte inline value is its own batch: taking it must not read the 5 MiB
    // dedicated value requested after it.
    let dedicated_bytes = values[4].as_ref().unwrap().len() as u64;
    let store = ds.object_store(None).await.unwrap();
    let mut lazy = ds
        .read_blobs("content")
        .unwrap()
        .with_row_ids(vec![row_ids[0], row_ids[4]])
        .preserve_order(true)
        .with_io_buffer_size_bytes(64 * 1024)
        .try_into_stream()
        .await
        .unwrap();
    let opened = store.io_stats_snapshot().read_bytes;
    let first = lazy.try_next().await.unwrap().unwrap();
    assert_eq!(first.data.as_deref(), values[0].as_deref());
    let after_first = store.io_stats_snapshot().read_bytes;
    assert!(
        after_first - opened < dedicated_bytes,
        "taking the first value read {} bytes: read_blobs read ahead into the next batch",
        after_first - opened
    );
    let second = lazy.try_next().await.unwrap().unwrap();
    assert_eq!(second.data.as_deref(), values[4].as_deref());
    assert!(
        store.io_stats_snapshot().read_bytes - after_first >= dedicated_bytes,
        "the dedicated value is read when the stream reaches it"
    );
    assert!(lazy.try_next().await.unwrap().is_none());

    let external = ds
        .read_blobs("content")
        .unwrap()
        .with_row_ids(vec![row_ids[external_row]])
        .execute()
        .await
        .unwrap();
    assert_eq!(
        external[0].data.as_deref(),
        Some(&b"external payload bytes"[..]),
        "read_blobs reads an external row's object; the engine must pass managed rows only"
    );
}

// --- Guard 10b: an explicit scanner batch size beats LANCE_DEFAULT_BATCH_SIZE --
// Lance reads the variable once per process, hence the child process.

const BATCH_SIZE_ENV_GUARD_CHILD: &str = "OMNIGRAPH_BATCH_SIZE_ENV_GUARD_CHILD";

/// Runs the guard body in a child of this test binary with the variable set.
fn run_batch_size_env_guard_child() {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "explicit_scanner_batch_size_beats_lance_default_batch_size_env_process",
            "--ignored",
            "--nocapture",
        ])
        .env(BATCH_SIZE_ENV_GUARD_CHILD, "1")
        .env("LANCE_DEFAULT_BATCH_SIZE", "4")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "batch-size guard child failed or did not run\nstdout:\n{stdout}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn explicit_scanner_batch_size_beats_lance_default_batch_size_env() {
    run_batch_size_env_guard_child();
}

#[tokio::test]
#[ignore = "subprocess helper; exercised by explicit_scanner_batch_size_beats_lance_default_batch_size_env"]
async fn explicit_scanner_batch_size_beats_lance_default_batch_size_env_process() {
    // An ignored-tests run reaches this without the marker: run the guard then.
    if std::env::var_os(BATCH_SIZE_ENV_GUARD_CHILD).is_none() {
        tokio::task::spawn_blocking(run_batch_size_env_guard_child)
            .await
            .unwrap();
        return;
    }
    assert_eq!(std::env::var("LANCE_DEFAULT_BATCH_SIZE").unwrap(), "4");

    fn blob_batch(ids: std::ops::Range<i32>) -> (Arc<Schema>, RecordBatch) {
        let mut content = BlobArrayBuilder::new(ids.len());
        for id in ids.clone() {
            content
                .push_bytes(vec![u8::try_from(id).unwrap(); 96])
                .unwrap();
        }
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            lance::blob::blob_field("content", true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from_iter_values(ids)),
                content.finish().unwrap(),
            ],
        )
        .unwrap();
        (schema, batch)
    }

    async fn batch_rows(dataset: &Dataset, batch_size: Option<usize>) -> Vec<usize> {
        let mut scanner = dataset.scan();
        scanner.project(&["id", "content"]).unwrap();
        scanner.blob_handling(BlobHandling::AllBinary);
        if let Some(batch_size) = batch_size {
            scanner.batch_size(batch_size);
        }
        scanner
            .try_into_stream()
            .await
            .unwrap()
            .map_ok(|batch| batch.num_rows())
            .try_collect()
            .await
            .unwrap()
    }

    /// Batch row counts of the compaction scanner's shape (`prepare_reader`:
    /// Blob descriptors, row addresses, the task's fragments in order) plus
    /// row ids.
    async fn compaction_scan_batch_rows(
        dataset: &Dataset,
        batch_size: Option<usize>,
    ) -> Vec<usize> {
        let mut scanner = dataset.scan();
        scanner.with_row_address();
        if let Some(batch_size) = batch_size {
            scanner.batch_size(batch_size);
        }
        scanner
            .with_fragments(dataset.fragments().as_ref().clone())
            .scan_in_order(true);
        scanner.with_row_id();
        scanner
            .try_into_stream()
            .await
            .unwrap()
            .map_ok(|batch| batch.num_rows())
            .try_collect()
            .await
            .unwrap()
    }

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("batch-size-env.lance");
    let uri = uri.to_str().unwrap();
    let params = |mode| WriteParams {
        mode,
        enable_stable_row_ids: true,
        data_storage_version: Some(LanceFileVersion::V2_2),
        ..Default::default()
    };
    let (schema, batch) = blob_batch(0..6);
    let mut ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        uri,
        Some(params(WriteMode::Create)),
    )
    .await
    .unwrap();
    assert_eq!(ds.get_fragments().len(), 1);

    let unset = batch_rows(&ds, None).await;
    assert_eq!(unset.iter().sum::<usize>(), 6);
    assert!(
        unset.iter().all(|&rows| rows <= 4) && unset.len() >= 2,
        "LANCE_DEFAULT_BATCH_SIZE=4 must shape an unconfigured scan, got {unset:?}"
    );
    assert_eq!(
        batch_rows(&ds, Some(1)).await,
        vec![1; 6],
        "an explicit Scanner::batch_size must beat LANCE_DEFAULT_BATCH_SIZE"
    );

    let (schema, batch) = blob_batch(6..8);
    ds.append(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        Some(params(WriteMode::Append)),
    )
    .await
    .unwrap();
    assert_eq!(ds.get_fragments().len(), 2);
    let unset = compaction_scan_batch_rows(&ds, None).await;
    assert_eq!(unset.iter().sum::<usize>(), 8);
    assert!(
        unset.iter().all(|&rows| rows <= 4) && unset.contains(&4),
        "LANCE_DEFAULT_BATCH_SIZE=4 must shape an unconfigured compaction scan, got {unset:?}"
    );
    assert_eq!(
        compaction_scan_batch_rows(&ds, Some(1)).await,
        vec![1; 8],
        "a scanner of the compaction shape must honor an explicit Scanner::batch_size \
         over LANCE_DEFAULT_BATCH_SIZE"
    );
    let metrics = compact_files(
        &mut ds,
        CompactionOptions {
            batch_size: Some(1),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(metrics.fragments_removed, 2);
    assert_eq!(ds.get_fragments().len(), 1);
    let mut scanner = ds.scan();
    scanner.project(&["id", "content"]).unwrap();
    scanner.blob_handling(BlobHandling::AllBinary);
    let batch = scanner.try_into_batch().await.unwrap();
    let ids = batch
        .column_by_name("id")
        .unwrap()
        .as_primitive::<arrow_array::types::Int32Type>();
    let contents = batch.column_by_name("content").unwrap().as_binary::<i64>();
    assert_eq!(batch.num_rows(), 8);
    for row in 0..batch.num_rows() {
        let id = ids.value(row);
        assert_eq!(contents.value(row), vec![u8::try_from(id).unwrap(); 96]);
    }
}

// --- Guard 10c: a filtered scan projects Blob-v2 descriptors -----------------
//
// History: before Lance 9, a scan that combined a filter with a projected
// Blob-v2 column tripped the nested-field projection assertion in
// `Field::apply_projection` (lance#7707): the descriptor's synthetic children
// could be projected away while the parent stayed requested. lance#7664 fixed
// it before Lance 9 by treating a Blob descriptor as an atomic layout, like a
// map. OmniGraph's single-cell read (`read_blob_at`) depends on that fix: it
// scans exactly one Blob column as descriptors under an `id` equality filter,
// with stable row ids, and OmniGraph has no fallback read shape. A future
// Lance bump that turns this guard red is blocked until the fix is back.
//
// The table has what the production read meets: stable row ids, a BTREE on
// `id`, several fragments, a deletion, and an unindexed appended tail, so the
// filter runs through `ScalarIndexQuery` plus a scan of the uncovered
// fragment. The guard also pins the original report's shape (a predicate on
// the Blob column itself under a full projection) for every `BlobHandling`
// and the proven-insert shape (a descriptor scan restricted with
// `with_fragments`, no filter), and repeats everything after compaction.
#[tokio::test]
async fn filtered_scan_projects_blob_descriptors_on_indexed_multi_fragment_table() {
    use arrow_array::types::{UInt8Type, UInt32Type, UInt64Type};
    use datafusion::physical_plan::displayable;
    use datafusion::prelude::{col, lit};
    use lance_core::datatypes::BlobKind;

    fn blob_batch(schema: &Arc<Schema>, rows: &[(&str, BlobValue)]) -> RecordBatch {
        let mut content = BlobArrayBuilder::new(rows.len());
        for (_, value) in rows {
            match value {
                BlobValue::Bytes(bytes) => content.push_bytes(bytes).unwrap(),
                BlobValue::Null => content.push_null().unwrap(),
                BlobValue::External(uri) => content.push_uri(uri.as_str()).unwrap(),
            }
        }
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from_iter_values(
                    rows.iter().map(|(id, _)| *id),
                )),
                content.finish().unwrap(),
            ],
        )
        .unwrap()
    }

    #[derive(Clone)]
    enum BlobValue {
        Bytes(Vec<u8>),
        Null,
        External(String),
    }

    fn write_params(mode: WriteMode) -> WriteParams {
        WriteParams {
            mode,
            enable_stable_row_ids: true,
            data_storage_version: Some(LanceFileVersion::V2_2),
            allow_external_blob_outside_bases: true,
            max_rows_per_file: 2,
            ..Default::default()
        }
    }

    /// The exact `read_blob_at` scan. Returns the one selected row's stable
    /// row id, the descriptor's own validity (the null signal the engine's
    /// descriptor decoder reads) and its children, or `None` when no row
    /// matched.
    async fn read_blob_at_scan(ds: &Dataset, id: &str) -> Option<(u64, bool, u8, u64, String)> {
        let mut scanner = ds.scan();
        scanner.project(&["content"]).unwrap();
        scanner.filter_expr(col("id").eq(lit(id.to_string())));
        scanner.blob_handling(BlobHandling::BlobsDescriptions);
        scanner.with_row_id();
        scanner.limit(Some(2), None).unwrap();
        let batches: Vec<RecordBatch> = scanner
            .try_into_stream()
            .await
            .expect("the read_blob_at scan must plan and open")
            .try_collect()
            .await
            .expect("the read_blob_at scan must execute");
        let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
        assert!(
            rows <= 1,
            "id '{id}' must match at most one row, got {rows}"
        );
        let batch = batches.into_iter().find(|batch| batch.num_rows() == 1)?;
        let columns = batch
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        assert_eq!(
            columns,
            ["content", ROW_ID],
            "the scan must return exactly the projected descriptor and the stable row id"
        );
        let descriptor = batch.column(0).as_struct();
        let children = descriptor
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            children,
            ["kind", "position", "size", "blob_id", "blob_uri"],
            "a filtered descriptor scan must keep all five Blob-v2 descriptor children"
        );
        let row_id = batch.column(1).as_primitive::<UInt64Type>().value(0);
        let valid = descriptor.is_valid(0);
        let kind = descriptor
            .column_by_name("kind")
            .unwrap()
            .as_primitive::<UInt8Type>()
            .value(0);
        let size = descriptor
            .column_by_name("size")
            .unwrap()
            .as_primitive::<UInt64Type>()
            .value(0);
        let _blob_id = descriptor
            .column_by_name("blob_id")
            .unwrap()
            .as_primitive::<UInt32Type>()
            .value(0);
        let uri = descriptor
            .column_by_name("blob_uri")
            .unwrap()
            .as_string::<i32>()
            .value(0)
            .to_string();
        Some((row_id, valid, kind, size, uri))
    }

    async fn assert_contract(
        ds: &Dataset,
        live: &[(&str, BlobValue)],
        missing: &[&str],
        external_uri: &str,
        case: &str,
    ) {
        let shared = Arc::new(ds.clone());
        for (id, value) in live {
            let (row_id, valid, kind, size, uri) = read_blob_at_scan(ds, id)
                .await
                .unwrap_or_else(|| panic!("{case}: id '{id}' must match exactly one row"));
            // The scanned descriptor itself distinguishes null from a valid
            // empty value; the separate take_blobs below cross-checks it.
            assert_eq!(
                valid,
                !matches!(value, BlobValue::Null),
                "{case}: '{id}' descriptor validity in the filtered scan"
            );
            let file = shared
                .take_blobs(&[row_id], "content")
                .await
                .unwrap()
                .pop()
                .unwrap();
            match value {
                BlobValue::Null => assert!(
                    file.is_none(),
                    "{case}: '{id}' is null and take_blobs must say so"
                ),
                BlobValue::Bytes(bytes) => {
                    let file = file.unwrap_or_else(|| panic!("{case}: '{id}' is not null"));
                    assert_ne!(kind, BlobKind::External as u8, "{case}: '{id}' is managed");
                    // A valid empty value is a valid descriptor of size 0.
                    assert_eq!(size, bytes.len() as u64, "{case}: '{id}' descriptor size");
                    assert_eq!(file.size(), bytes.len() as u64, "{case}: '{id}' file size");
                    assert_eq!(
                        file.read().await.unwrap().as_ref(),
                        bytes.as_slice(),
                        "{case}: '{id}' bytes"
                    );
                }
                BlobValue::External(expected) => {
                    assert_eq!(kind, BlobKind::External as u8, "{case}: '{id}' kind");
                    assert_eq!(&uri, expected, "{case}: '{id}' descriptor uri");
                    let file = file.unwrap_or_else(|| panic!("{case}: '{id}' is not null"));
                    assert_eq!(file.kind(), BlobKind::External);
                    assert_eq!(file.uri(), Some(external_uri));
                }
            }
        }
        for id in missing {
            assert!(
                read_blob_at_scan(ds, id).await.is_none(),
                "{case}: deleted or absent id '{id}' must match no row"
            );
        }

        // The proven-insert shape: a scan restricted with `with_fragments`
        // and no filter returns each live row's descriptor and stable row id.
        let mut restricted_rows = 0;
        for fragment in ds.fragments().iter() {
            let mut scanner = ds.scan();
            scanner.project(&["id", "content"]).unwrap();
            scanner.with_fragments(vec![fragment.clone()]);
            scanner.blob_handling(BlobHandling::BlobsDescriptions);
            scanner.with_row_id();
            let batches: Vec<RecordBatch> = scanner
                .try_into_stream()
                .await
                .unwrap_or_else(|error| {
                    panic!("{case}: fragment-restricted scan must plan: {error}")
                })
                .try_collect()
                .await
                .unwrap_or_else(|error| {
                    panic!("{case}: fragment-restricted scan must execute: {error}")
                });
            for batch in &batches {
                let ids = batch.column_by_name("id").unwrap().as_string::<i32>();
                let descriptor = batch.column_by_name("content").unwrap().as_struct();
                assert_eq!(
                    descriptor.num_columns(),
                    5,
                    "{case}: a fragment-restricted scan must keep all five descriptor children"
                );
                let row_ids = batch
                    .column_by_name(ROW_ID)
                    .unwrap()
                    .as_primitive::<UInt64Type>();
                for row in 0..batch.num_rows() {
                    let id = ids.value(row);
                    let (_, value) = live
                        .iter()
                        .find(|(live_id, _)| *live_id == id)
                        .unwrap_or_else(|| panic!("{case}: fragment scan returned dead id '{id}'"));
                    assert_eq!(
                        descriptor.is_valid(row),
                        !matches!(value, BlobValue::Null),
                        "{case}: '{id}' descriptor validity in the fragment-restricted scan"
                    );
                    let (filtered_row_id, ..) = read_blob_at_scan(ds, id).await.unwrap();
                    assert_eq!(
                        row_ids.value(row),
                        filtered_row_id,
                        "{case}: '{id}' stable row id in the fragment-restricted scan"
                    );
                    restricted_rows += 1;
                }
            }
        }
        assert_eq!(
            restricted_rows,
            live.len(),
            "{case}: fragment-restricted scans must cover every live row"
        );

        // The original report's shape: a predicate on the Blob column itself
        // under a full projection, for every Blob handling mode.
        let content_id = ds.schema().field("content").unwrap().id as u32;
        let nulls = live
            .iter()
            .filter(|(_, value)| matches!(value, BlobValue::Null))
            .count();
        let handlings = [
            ("AllBinary", BlobHandling::AllBinary),
            ("BlobsDescriptions", BlobHandling::BlobsDescriptions),
            ("AllDescriptions", BlobHandling::AllDescriptions),
            (
                "SomeBlobsBinary",
                BlobHandling::SomeBlobsBinary(HashSet::from([content_id])),
            ),
            (
                "SomeBinary",
                BlobHandling::SomeBinary(HashSet::from([content_id])),
            ),
        ];
        for (name, handling) in handlings {
            for (predicate, expected) in [
                (col("content").is_null(), nulls),
                (col("content").is_not_null(), live.len() - nulls),
            ] {
                let label = format!("{case}: {name} {predicate}");
                let mut scanner = ds.scan();
                scanner.project(&["id", "content"]).unwrap();
                scanner.filter_expr(predicate);
                scanner.blob_handling(handling.clone());
                let batches: Vec<RecordBatch> = scanner
                    .try_into_stream()
                    .await
                    .unwrap_or_else(|error| panic!("{label} must plan: {error}"))
                    .try_collect()
                    .await
                    .unwrap_or_else(|error| panic!("{label} must execute: {error}"));
                let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
                assert_eq!(rows, expected, "{label} row count");
            }
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let external_path = dir.path().join("external-source.bin");
    std::fs::write(&external_path, b"external payload bytes").unwrap();
    let external_uri = url::Url::from_file_path(&external_path)
        .unwrap()
        .to_string();
    let uri = dir.path().join("guard10c-filtered-blob.lance");
    let uri = uri.to_str().unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        lance::blob::blob_field("content", true),
    ]));
    let base: Vec<(&str, BlobValue)> = vec![
        ("a", BlobValue::Bytes(vec![b'a'; 80])),
        ("b", BlobValue::Null),
        ("c", BlobValue::Bytes(Vec::new())),
        ("d", BlobValue::External(external_uri.clone())),
        ("e", BlobValue::Bytes(vec![b'e'; 80])),
        ("f", BlobValue::Bytes(vec![b'f'; 96 * 1024])),
        ("g", BlobValue::Bytes(vec![b'g'; 80])),
        ("h", BlobValue::Bytes(vec![b'h'; 80])),
    ];
    let mut ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(blob_batch(&schema, &base))], schema.clone()),
        uri,
        Some(write_params(WriteMode::Create)),
    )
    .await
    .unwrap();
    ds.create_index_builder(&["id"], IndexType::BTree, &ScalarIndexParams::default())
        .replace(true)
        .await
        .unwrap();
    assert_eq!(ds.delete("id = 'e'").await.unwrap().num_deleted_rows, 1);
    let mut ds = Dataset::open(uri).await.unwrap();
    let tail: Vec<(&str, BlobValue)> = vec![
        ("i", BlobValue::Bytes(vec![b'i'; 80])),
        ("j", BlobValue::Null),
    ];
    ds.append(
        RecordBatchIterator::new(vec![Ok(blob_batch(&schema, &tail))], schema.clone()),
        Some(write_params(WriteMode::Append)),
    )
    .await
    .unwrap();

    assert!(
        ds.get_fragments().len() > 2,
        "the guard needs a multi-fragment table"
    );
    let id_field = ds.schema().field("id").unwrap().id;
    let indices = ds.load_indices().await.unwrap();
    let bitmap = indices
        .iter()
        .find(|index| index.fields == [id_field])
        .and_then(|index| index.fragment_bitmap.clone())
        .expect("the guard needs a BTREE with a fragment bitmap on id");
    assert!(
        ds.fragments()
            .iter()
            .any(|fragment| !bitmap.contains(fragment.id as u32)),
        "the appended tail must be a fragment the BTREE does not cover"
    );
    let mut scanner = ds.scan();
    scanner.project(&["content"]).unwrap();
    scanner.filter_expr(col("id").eq(lit("a")));
    scanner.blob_handling(BlobHandling::BlobsDescriptions);
    scanner.with_row_id();
    let plan = scanner.create_plan().await.unwrap();
    let plan = format!("{}", displayable(plan.as_ref()).indent(true));
    assert!(
        plan.contains("ScalarIndexQuery"),
        "the read_blob_at filter must route through the BTREE, got:\n{plan}"
    );

    let live = base
        .iter()
        .filter(|(id, _)| *id != "e")
        .chain(&tail)
        .cloned()
        .collect::<Vec<_>>();
    assert_contract(&ds, &live, &["e", "zz"], &external_uri, "before compaction").await;

    let metrics = compact_files(&mut ds, CompactionOptions::default(), None)
        .await
        .unwrap();
    assert!(
        metrics.fragments_removed > 1,
        "compaction must rewrite: {metrics:?}"
    );
    assert_contract(&ds, &live, &["e", "zz"], &external_uri, "after compaction").await;
}

// --- Guard 11: scalar-index coverage surface (physical_rows + index details) ---
//
// `dataset_index::key_column_index_coverage` and the planner's index facts
// (`engine/plan_source/indexes.rs`) mirror Lance's `create_filter_plan` C6
// fallback: they read `fragment.physical_rows` (the field whose absence on ANY
// fragment disables the scalar index for the whole scan), group `load_indices()`
// segments by `index.name` and `index.keyed_field()`, classify a BTREE by the
// plugin its details resolve to, and union the segments' `fragment_bitmap`s as
// Lance's `scalar_index_info` does (`dataset_index::SegmentCoverage`). This is the
// one real Lance-internal coupling on the indexed-traversal read path. If any of
// these surfaces renames or changes type, the coverage check (and the cost-based
// traversal chooser that consumes it) silently misclassifies. Compile-only.

#[allow(
    dead_code,
    unreachable_code,
    unused_variables,
    unused_mut,
    clippy::diverging_sub_expression
)]
async fn _compile_scalar_index_coverage_surface() -> lance::Result<()> {
    let ds: Dataset = unimplemented!();
    // The create_filter_plan coupling: a fragment lacking `physical_rows`
    // disables the scalar index for the entire scan.
    for frag in ds.fragments().iter() {
        let _physical_rows: Option<usize> = frag.physical_rows;
        // `key_column_index_coverage` checks each current fragment id against the
        // index `fragment_bitmap`.
        let _id: u64 = frag.id;
    }
    // The index sniff: segments group by name and keyed field; a BTREE is the
    // segment whose details resolve to the "BTree" plugin (the `has_*_index_on`
    // helpers still read the details type_url). The coverage union iterates each
    // segment's `fragment_bitmap` (Option<RoaringBitmap>) as u32 fragment ids.
    let indices = ds.load_indices().await?;
    for index in indices.iter() {
        let _fields: &Vec<i32> = &index.fields;
        let _name: &str = index.name.as_str();
        let _keyed: Option<i32> = index.keyed_field();
        if let Some(details) = index.index_details.as_ref() {
            let _type_url: &str = details.type_url.as_str();
            let _plugin: Option<String> = lance::index::scalar::IndexDetails(details.clone())
                .get_plugin()
                .ok()
                .map(|plugin| plugin.name().to_string());
        }
        let _covered: Option<bool> = index.fragment_bitmap.as_ref().map(|b| b.contains(0u32));
        let _ids: Option<Vec<u32>> = index.fragment_bitmap.as_ref().map(|b| b.iter().collect());
    }
    Ok(())
}

// --- CDC C0 guards: exact-end deltas and production row-version shape -------
//
// Lance 15 checks out the range's end before scanning row images. Both a
// pinned handle and a later HEAD must return the original historical image.
#[tokio::test]
async fn dataset_delta_returns_exact_end_images_from_a_later_head() {
    async fn commit_alice_value(dataset: Dataset, value: i32) -> Dataset {
        let batch = pk_full_row(&dataset, "alice", value);
        let staged = stage_pk_merge(
            Arc::new(dataset.clone()),
            batch,
            "id",
            WhenMatched::UpdateAll,
            WhenNotMatched::InsertAll,
            Some(false),
        )
        .await;
        CommitBuilder::new(Arc::new(dataset))
            .with_skip_auto_cleanup(true)
            .execute(staged.transaction)
            .await
            .expect("the guard update must commit")
    }

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("cdc-exact-end-delta.lance");
    let initial = fresh_pk_dataset(uri.to_str().unwrap()).await;
    let begin_version = initial.version().version;

    let exact_end = commit_alice_value(initial, 20).await;
    let end_version = exact_end.version().version;
    assert_eq!(
        end_version,
        begin_version + 1,
        "the exact-end fixture needs one adjacent update"
    );

    let current_head = commit_alice_value(exact_end.clone(), 30).await;
    assert_eq!(
        current_head.version().version,
        end_version + 1,
        "the negative control needs the same row updated after the selected end"
    );

    let exact_delta = exact_end
        .delta()
        .with_begin_version(begin_version)
        .with_end_version(end_version)
        .build()
        .unwrap();
    let exact_batches: Vec<RecordBatch> = exact_delta
        .get_updated_rows()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let exact_rows = exact_batches
        .iter()
        .map(RecordBatch::num_rows)
        .sum::<usize>();
    assert_eq!(
        exact_rows, 1,
        "the exact-end delta must retain the one row changed in the interval"
    );
    let exact_batch = exact_batches
        .iter()
        .find(|batch| batch.num_rows() == 1)
        .expect("the one changed row must be materialized");
    let exact_ids = exact_batch["id"]
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let exact_values = exact_batch["value"]
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let exact_updated_versions = exact_batch[ROW_LAST_UPDATED_AT_VERSION]
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(exact_ids.value(0), "alice");
    assert_eq!(
        exact_values.value(0),
        20,
        "the delta must return the image at the selected end, not a later image"
    );
    assert_eq!(exact_updated_versions.value(0), end_version);

    let stale_interval_on_head = current_head
        .delta()
        .with_begin_version(begin_version)
        .with_end_version(end_version)
        .build()
        .unwrap();
    let head_batches: Vec<RecordBatch> = stale_interval_on_head
        .get_updated_rows()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(
        head_batches, exact_batches,
        "the later HEAD must yield the same values and version stamps as the exact end"
    );
}

#[tokio::test]
async fn omnigraph_graph_tables_enable_stable_row_ids_and_version_columns() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let snapshot = snapshot_main(&db).await.unwrap();
    let entries = snapshot
        .datasets()
        .map(|entry| entry.type_key.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        entries.len(),
        4,
        "the shared fixture must exercise every declared node and edge table"
    );

    for table_key in entries {
        let table = open_pinned_dataset_for_test(&db, "main", &table_key).await;

        assert!(
            table.manifest().uses_stable_row_ids(),
            "OmniGraph-created graph table {table_key} must keep Lance stable row IDs enabled"
        );

        let selected_version = table.version().version;
        let mut scanner = table.scan();
        scanner
            .project(&[
                "__id",
                ROW_ID,
                ROW_CREATED_AT_VERSION,
                ROW_LAST_UPDATED_AT_VERSION,
            ])
            .expect("stable row-id and row-version columns must be projectable");
        let batches: Vec<RecordBatch> = scanner
            .try_into_stream()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let row_count = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
        assert_ne!(
            row_count, 0,
            "the shared loaded fixture must contain rows in {table_key}"
        );

        let mut row_ids = HashSet::new();
        for batch in &batches {
            let ids = batch[ROW_ID]
                .as_any()
                .downcast_ref::<UInt64Array>()
                .expect("_rowid must retain Lance's UInt64 surface");
            let created = batch[ROW_CREATED_AT_VERSION]
                .as_any()
                .downcast_ref::<UInt64Array>()
                .expect("_row_created_at_version must retain Lance's UInt64 surface");
            let updated = batch[ROW_LAST_UPDATED_AT_VERSION]
                .as_any()
                .downcast_ref::<UInt64Array>()
                .expect("_row_last_updated_at_version must retain Lance's UInt64 surface");
            assert_eq!(
                ids.null_count(),
                0,
                "live {table_key} rows need concrete stable row IDs"
            );
            assert_eq!(
                created.null_count(),
                0,
                "live {table_key} rows need a creation version"
            );
            assert_eq!(
                updated.null_count(),
                0,
                "live {table_key} rows need an update version"
            );
            for row in 0..batch.num_rows() {
                assert!(
                    row_ids.insert(ids.value(row)),
                    "stable row IDs must be unique within {table_key}"
                );
                assert!(created.value(row) <= updated.value(row));
                assert!(updated.value(row) <= selected_version);
            }
        }

        let version_predicate = format!(
            "{ROW_CREATED_AT_VERSION} <= {ROW_LAST_UPDATED_AT_VERSION} AND \
             {ROW_LAST_UPDATED_AT_VERSION} <= {selected_version}"
        );
        let mut predicate_probe = table.scan();
        predicate_probe
            .project(&["__id"])
            .expect("the predicate probe must project a logical column");
        predicate_probe
            .filter(&version_predicate)
            .expect("row-version columns must be usable in a scan predicate");
        let filtered_rows = predicate_probe
            .try_into_stream()
            .await
            .unwrap()
            .try_fold(
                0usize,
                |rows, batch| async move { Ok(rows + batch.num_rows()) },
            )
            .await
            .unwrap();
        assert_eq!(
            filtered_rows, row_count,
            "the row-version predicate must retain every validated live row in {table_key}"
        );
    }
}

// --- Guard 12: can a scalar BTREE be built on a system version column? --------
//
// The deferred persisted-adjacency artifact plan assumed a cheap delta read of
// `_row_last_updated_at_version > V` could be a BTREE range lookup. Lance resolves
// index columns from the dataset schema, and the version columns are system
// metadata — so this probe documents whether the assumption holds. The outcome is
// the load-bearing fact, not a pass/fail of intent: if this starts SUCCEEDING when
// it currently errors (or vice versa), the artifact's delta-cost story changes.

#[tokio::test]
async fn scalar_index_on_system_version_column_probe() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("guard12.lance");
    let mut ds = fresh_dataset(uri.to_str().unwrap()).await;

    // Sanity: the system version column is present (stable row ids + V2_2).
    assert!(
        ds.schema().field("_row_last_updated_at_version").is_none(),
        "PROBE NOTE: `_row_last_updated_at_version` is NOT in the user schema \
         (it is system metadata); indexing it resolves through a different path."
    );

    let result = ds
        .create_index_builder(
            &["_row_last_updated_at_version"],
            IndexType::BTree,
            &ScalarIndexParams::default(),
        )
        .replace(true)
        .await;

    // Pin the observed behavior: a scalar index on the system version column is
    // NOT buildable via the normal create-index path in this Lance. If this turns
    // green (Ok), the artifact delta CAN use a version-column BTREE — revisit the
    // deferred plan's Phase-2 delta-cost note in docs/dev/traversal handoff.
    assert!(
        result.is_err(),
        "create_index on `_row_last_updated_at_version` unexpectedly SUCCEEDED — \
         a system-column scalar index is now buildable; the persisted-artifact \
         delta read could use it. Update the deferred-design notes."
    );
}

// --- Guard 13: per-fragment deletion metadata is exposed without a scan -------
//
// The deferred artifact's delete-correctness coverage model needs to detect,
// cheaply (O(fragments), no row scan), that a covered fragment acquired new
// deletions. That hinges on Lance tracking deletions at fragment-metadata level.
// This pins that a delete populates `fragment.deletion_file`, and probes whether
// the deleted-row COUNT is available as metadata (`num_deleted_rows`) — the
// difference between an O(fragments) coverage check and an O(|E|) scan.

#[tokio::test]
async fn fragment_deletion_metadata_is_available() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("guard13.lance");
    let ds = fresh_dataset(uri.to_str().unwrap()).await; // 2 rows: alice, bob

    let deleted: DeleteResult = {
        let mut ds = ds;
        ds.delete("id = 'alice'").await.unwrap()
    };
    assert_eq!(deleted.num_deleted_rows, 1, "one row deleted");
    let ds = deleted.new_dataset;

    // A delete must be tracked at fragment-metadata level (not only in data).
    let with_deletion = ds
        .fragments()
        .iter()
        .find(|f| f.deletion_file.is_some())
        .expect(
            "after a delete, some fragment must carry a deletion_file — if not, \
             Lance changed deletion tracking; the artifact coverage model's \
             cheap delete-detection assumption is invalid.",
        );

    // Probe: is the deleted-row count available as metadata (cheap), or must the
    // deletion vector be read? Pin whichever holds so the artifact plan knows.
    let count: Option<usize> = with_deletion
        .deletion_file
        .as_ref()
        .and_then(|df| df.num_deleted_rows);
    assert_eq!(
        count,
        Some(1),
        "PROBE: deletion_file.num_deleted_rows is not a populated metadata count \
         (got {count:?}); the artifact coverage model cannot cheaply detect \
         per-fragment deletions and would need to read the deletion vector.",
    );
}

// --- Guard 14: Dataset::optimize_indices signature ----------------------------
//
// `db/omnigraph/optimize.rs::optimize_one_table` calls
// `ds.optimize_indices(&OptimizeOptions::default())` (via `DatasetIndexExt`) to
// fold appended/compacted fragments back into existing indexes. If Lance
// changes the receiver, the options type, or the return shape, this fails to
// compile. Compile-only.

#[allow(
    dead_code,
    unreachable_code,
    unused_variables,
    unused_mut,
    clippy::diverging_sub_expression
)]
async fn _compile_optimize_indices_signature() -> lance::Result<()> {
    let mut ds: Dataset = unimplemented!();
    let options = OptimizeOptions::default();
    // `&mut self`, `&OptimizeOptions`, returns `Result<()>` (mutates in place
    // and commits — there is no uncommitted variant in this Lance, which is why
    // optimize treats it as an inline-commit residual under a recovery sidecar).
    let _: () = ds.optimize_indices(&options).await?;
    Ok(())
}

// --- Guard 15: optimize_indices extends fragment coverage ----------------------
//
// PR3's reindex assumes `optimize_indices` folds fragments appended AFTER an
// index was built into that index (incremental merge, not retrain). This pins
// that Lance behavior at the surface layer so a regression turns red here, the
// first smoke check on a Lance bump, before the slower engine suite.

#[tokio::test]
async fn optimize_indices_extends_fragment_coverage() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("guard_optimize_indices.lance");
    let uri = uri.to_str().unwrap();

    // Fragment 0: alice, bob. Build a BTREE over `value` covering only it.
    let mut ds = fresh_dataset(uri).await;
    ds.create_index_builder(&["value"], IndexType::BTree, &ScalarIndexParams::default())
        .replace(true)
        .await
        .unwrap();

    // Append a second fragment the existing index does not cover.
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("value", DataType::Int32, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["carol"])),
            Arc::new(Int32Array::from(vec![3])),
        ],
    )
    .unwrap();
    let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
    let params = WriteParams {
        mode: WriteMode::Append,
        enable_stable_row_ids: true,
        data_storage_version: Some(LanceFileVersion::V2_2),
        ..Default::default()
    };
    Dataset::write(reader, uri, Some(params)).await.unwrap();

    let mut ds = Dataset::open(uri).await.unwrap();
    assert!(
        value_index_uncovered_count(&ds).await > 0,
        "appended fragment should be uncovered by the BTREE before optimize_indices"
    );

    ds.optimize_indices(&OptimizeOptions::default())
        .await
        .unwrap();

    assert_eq!(
        value_index_uncovered_count(&ds).await,
        0,
        "optimize_indices must fold the appended fragment into the existing index \
         (incremental coverage); if this regresses, PR3's reindex no longer keeps \
         coverage current — revisit db/omnigraph/optimize.rs and docs/dev/lance.md."
    );
}

/// Count current fragments not covered by the single-column `value` BTREE —
/// mirrors `TableStore::has_unindexed_fragments` (load_indices +
/// `fragment_bitmap.contains`), pinned by Guard 11.
async fn value_index_uncovered_count(ds: &Dataset) -> usize {
    let indices = ds.load_indices().await.unwrap();
    let frag_ids: Vec<u32> = ds.fragments().iter().map(|f| f.id as u32).collect();
    let value_fid = ds.schema().field("value").unwrap().id;
    for index in indices.iter() {
        if index.fields.len() == 1 && index.fields[0] == value_fid {
            if let Some(bitmap) = index.fragment_bitmap.as_ref() {
                return frag_ids.iter().filter(|id| !bitmap.contains(**id)).count();
            }
        }
    }
    // No `value` index found — treat as fully uncovered so a missing index
    // is never mistaken for full coverage.
    frag_ids.len()
}

/// Create the deterministic flat-vector shape shared by the two Lance 10
/// regressions below.  The vector for logical row `i` is `[i, 0, ...]`, so an
/// exact L2 search from the origin has one unambiguous result order.  Keeping
/// construction here avoids two copies of the raw Lance fixture while still
/// letting each guard choose the fragment shape that triggers its own bug.
async fn linear_vector_dataset(
    uri: &str,
    rows: usize,
    dimension: usize,
    rows_per_fragment: usize,
) -> Dataset {
    linear_vector_dataset_with_format(
        uri,
        rows,
        dimension,
        rows_per_fragment,
        LanceFileVersion::V2_2,
    )
    .await
}

async fn linear_vector_dataset_with_format(
    uri: &str,
    rows: usize,
    dimension: usize,
    rows_per_fragment: usize,
    file_format: LanceFileVersion,
) -> Dataset {
    use arrow_array::{FixedSizeListArray, Float32Array};

    let item = Arc::new(Field::new("item", DataType::Float32, true));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new(
            "vector",
            DataType::FixedSizeList(item.clone(), dimension as i32),
            false,
        ),
    ]));
    let mut vector_values = vec![0.0_f32; rows * dimension];
    for (row, vector) in vector_values.chunks_exact_mut(dimension).enumerate() {
        vector[0] = row as f32;
    }
    let vectors = FixedSizeListArray::new(
        item,
        dimension as i32,
        Arc::new(Float32Array::from(vector_values)),
        None,
    );
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from_iter_values(0..rows as i32)),
            Arc::new(vectors),
        ],
    )
    .unwrap();
    let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
    Dataset::write(
        reader,
        uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: true,
            max_rows_per_file: rows_per_fragment,
            data_storage_version: Some(file_format),
            ..Default::default()
        }),
    )
    .await
    .unwrap()
}

// --- Lance 10 regression: stable IDs stay aligned through IVF reshuffle ----
//
// lance#7704 fixed `filter_deleted_ids` returning an ID list longer than its
// address list on stable-row-ID datasets.  The deterministic upstream split
// reproducer is load-bearing here: one 20K-row IVF_FLAT partition, a scattered
// delete, then `optimize_indices`.  The partition is large enough that optimize
// must split/reshuffle it, which is the path that calls the fixed helper.  On
// Lance 9 this fails before publication; merely asserting success would still
// miss a future ID/address permutation, so the indexed result is checked all
// the way back to logical IDs, stable IDs, and physical addresses.

#[tokio::test]
async fn vector_optimize_after_delete_keeps_stable_ids_and_addresses_aligned() {
    use arrow_array::types::{Float32Type, Int32Type, UInt64Type};
    use datafusion::physical_plan::displayable;
    use lance::index::vector::{StageParams, VectorIndexParams};
    use lance_linalg::distance::MetricType;

    const ROWS: usize = 20_000;
    const DIMENSION: usize = 32;
    const INDEX_NAME: &str = "vector_idx";

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("stable_id_vector_optimize.lance");
    let uri = uri.to_str().unwrap();
    let mut dataset = linear_vector_dataset(uri, ROWS, DIMENSION, ROWS).await;

    let mut params = VectorIndexParams::ivf_flat(1, MetricType::L2);
    let StageParams::Ivf(ivf) = &mut params.stages[0] else {
        panic!("the first IVF_FLAT stage must be IVF");
    };
    // An explicit partition count otherwise derives a target equal to the
    // training population. The retained rows must exceed the split threshold.
    ivf.target_partition_size = Some(1_024);
    dataset
        .create_index_builder(&["vector"], IndexType::Vector, &params)
        .name(INDEX_NAME.to_string())
        .replace(true)
        .await
        .unwrap();

    let deleted = dataset.delete("id % 5 = 0").await.unwrap();
    assert_eq!(deleted.num_deleted_rows, (ROWS / 5) as u64);
    let mut dataset = (*deleted.new_dataset).clone();
    dataset
        .optimize_indices(&OptimizeOptions::default())
        .await
        .unwrap();

    let stats: serde_json::Value = serde_json::from_str(
        &dataset
            .index_statistics(INDEX_NAME)
            .await
            .expect("the optimized IVF_FLAT index must expose statistics"),
    )
    .unwrap();
    let partition_count = stats["indices"][0]["num_partitions"]
        .as_u64()
        .expect("IVF statistics must expose num_partitions") as usize;
    assert!(
        partition_count > 1,
        "the guard must exercise the split/reshuffle path fixed by lance#7704; stats: {stats}"
    );

    // Lance starts at one partition with no maximum. The engine's guard sets
    // only the maximum: easy queries keep the one-partition minimum, while
    // Lance's centroid-distance heuristic cannot promote it past the ceiling.
    let query = arrow_array::Float32Array::from(vec![0.0_f32; DIMENSION]);
    let mut adaptive = dataset.scan();
    adaptive.nearest("vector", &query, 10).unwrap();
    let adaptive_plan = adaptive.create_plan().await.unwrap();
    let adaptive_plan = format!("{}", displayable(adaptive_plan.as_ref()).indent(true));
    assert!(
        adaptive_plan.contains("minimum_nprobes=1, maximum_nprobes=None"),
        "Lance's default ANN plan must remain adaptive and uncapped; plan:\n{adaptive_plan}"
    );

    let mut bounded = dataset.scan();
    bounded.nearest("vector", &query, 10).unwrap();
    bounded.maximum_nprobes(1);
    let bounded_plan = bounded.create_plan().await.unwrap();
    let bounded_plan = format!("{}", displayable(bounded_plan.as_ref()).indent(true));
    assert!(
        bounded_plan.contains("minimum_nprobes=1, maximum_nprobes=Some(1)"),
        "a maximum-only guard must preserve Lance's adaptive minimum; plan:\n{bounded_plan}"
    );

    let expected_ids = (0..ROWS as i32)
        .filter(|id| id % 5 != 0)
        .collect::<Vec<_>>();
    let mut scanner = dataset.scan();
    scanner
        .nearest("vector", &query, expected_ids.len())
        .unwrap();
    scanner.nprobes(partition_count);
    scanner.target_parallelism(1);
    scanner.with_row_id().with_row_address();

    let plan = scanner.create_plan().await.unwrap();
    let plan = format!("{}", displayable(plan.as_ref()).indent(true));
    assert!(
        plan.contains("ANNIvfPartition"),
        "the alignment check must read through the optimized vector index, got:\n{plan}"
    );

    let batch = scanner.try_into_batch().await.unwrap();
    assert_eq!(batch.num_rows(), expected_ids.len());
    let ids = batch["id"].as_primitive::<Int32Type>();
    let row_ids = batch[ROW_ID].as_primitive::<UInt64Type>();
    let row_addresses = batch[ROW_ADDR].as_primitive::<UInt64Type>();
    let distances = batch["_distance"].as_primitive::<Float32Type>();
    for (position, expected_id) in expected_ids.iter().copied().enumerate() {
        assert_eq!(ids.value(position), expected_id, "logical ID at {position}");
        assert_eq!(
            row_ids.value(position),
            expected_id as u64,
            "stable row ID must stay paired with logical ID {expected_id}"
        );
        assert_eq!(
            row_addresses.value(position),
            expected_id as u64,
            "single-fragment physical address must stay paired with stable ID {expected_id}"
        );
    }
    for pair in distances.values().windows(2) {
        assert!(
            pair[0] <= pair[1],
            "indexed results must remain globally distance-ordered: {} before {}",
            pair[0],
            pair[1]
        );
    }
}

// --- Guard: nearest scan_stats_callback reports the IVF partition counters --
//
// Lance reports `partitions_searched` and `partitions_ranked` through
// `Scanner::scan_stats_callback` (`lance_datafusion::utils::PARTITIONS_*_METRIC`,
// summed over index deltas); the probe ladder fails closed without both.

#[tokio::test]
async fn nearest_scan_stats_report_partitions_searched_and_ranked() {
    use lance::index::vector::VectorIndexParams;
    use lance_datafusion::exec::ExecutionSummaryCounts;
    use lance_datafusion::utils::{PARTITIONS_RANKED_METRIC, PARTITIONS_SEARCHED_METRIC};
    use lance_linalg::distance::MetricType;
    use std::sync::Mutex;

    const ROWS: usize = 20_000;
    const DIMENSION: usize = 32;
    const INDEX_NAME: &str = "vector_idx";

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("nearest_scan_stats.lance");
    let uri = uri.to_str().unwrap();
    let mut dataset = linear_vector_dataset(uri, ROWS, DIMENSION, ROWS).await;
    dataset
        .create_index_builder(
            &["vector"],
            IndexType::Vector,
            &VectorIndexParams::ivf_flat(4, MetricType::L2),
        )
        .name(INDEX_NAME.to_string())
        .replace(true)
        .await
        .unwrap();
    let deleted = dataset.delete("id % 5 = 0").await.unwrap();
    let mut dataset = (*deleted.new_dataset).clone();
    dataset
        .optimize_indices(&OptimizeOptions::default())
        .await
        .unwrap();

    let stats: serde_json::Value = serde_json::from_str(
        &dataset
            .index_statistics(INDEX_NAME)
            .await
            .expect("the optimized IVF_FLAT index must expose statistics"),
    )
    .unwrap();
    let expected_ranked: usize = stats["indices"]
        .as_array()
        .expect("IVF statistics list one entry per index delta")
        .iter()
        .map(|delta| {
            delta["num_partitions"]
                .as_u64()
                .expect("IVF statistics must expose num_partitions") as usize
        })
        .sum();
    assert!(
        expected_ranked > 1,
        "the guard needs more partitions than a cap of one can search; stats: {stats}"
    );

    let query = arrow_array::Float32Array::from(vec![0.0_f32; DIMENSION]);
    let summary: Arc<Mutex<Option<ExecutionSummaryCounts>>> = Arc::new(Mutex::new(None));
    let sink = summary.clone();
    let mut scanner = dataset.scan();
    scanner.nearest("vector", &query, 10).unwrap();
    scanner.maximum_nprobes(1);
    scanner.target_parallelism(1);
    scanner.scan_stats_callback(Arc::new(move |counts| {
        *sink.lock().unwrap() = Some(counts.clone());
    }));
    let batch = scanner.try_into_batch().await.unwrap();
    assert_eq!(batch.num_rows(), 10, "the nearest partition alone fills k");

    let summary = summary
        .lock()
        .unwrap()
        .clone()
        .expect("Lance must fire scan_stats_callback once the scan stream is drained");
    let keys = summary.all_counts.keys().cloned().collect::<Vec<_>>();
    let searched = *summary
        .all_counts
        .get(PARTITIONS_SEARCHED_METRIC)
        .unwrap_or_else(|| {
            panic!("the summary must carry {PARTITIONS_SEARCHED_METRIC}; keys: {keys:?}")
        });
    let ranked = *summary
        .all_counts
        .get(PARTITIONS_RANKED_METRIC)
        .unwrap_or_else(|| {
            panic!("the summary must carry {PARTITIONS_RANKED_METRIC}; keys: {keys:?}")
        });
    assert_eq!(
        ranked, expected_ranked,
        "partitions_ranked must be the partition count summed over index deltas"
    );
    assert!(
        (1..=ranked).contains(&searched),
        "partitions_searched must lie in 1..=partitions_ranked, got {searched} of {ranked}"
    );
    assert!(
        searched < ranked,
        "a cap of one on a multi-partition index must leave partitions unsearched \
         (searched {searched} of {ranked}); the probe ladder's rescan signal depends on it"
    );
}

// --- Guard: IVF_FLAT and the flat kNN honour the declared distance --------
//
// A field's declared distance (`Vector(n, distance = ...)`) is the metric its
// index is built with and every `nearest` scan sets (`ScanTuning::nearest`).
// Lance's `cosine` is `1 - dot / (norm * norm)` and its `dot` is `1 - dot`,
// the RFC's values; an IVF_FLAT index built for either returns them exactly
// (a cosine index normalizes the stored and query vectors, so powers of two
// keep every value exact). A zero vector leaves cosine undefined: the cosine
// index leaves it out (`KeepFiniteVectors` after normalizing) and the flat
// kNN drops its NaN distance, so the index and the scan agree. An explicit
// metric other than the index's makes the scan flat (`Scanner::create_plan`),
// so an index built for another distance is never used.

#[tokio::test]
async fn ivf_flat_and_flat_knn_score_cosine_and_dot_exactly() {
    use arrow_array::FixedSizeListArray;
    use arrow_array::types::{Float32Type, Int32Type};
    use lance::index::vector::VectorIndexParams;
    use lance_datafusion::exec::ExecutionSummaryCounts;
    use lance_datafusion::utils::PARTITIONS_SEARCHED_METRIC;
    use lance_linalg::distance::MetricType;
    use std::sync::Mutex;

    let vectors: [[f32; 4]; 6] = [
        [1.0, 1.0, 1.0, 1.0],
        [1.0, 0.0, 0.0, 0.0],
        [0.0, 0.0, 0.0, 0.0],
        [-2.0, -2.0, -2.0, -2.0],
        [0.0, 0.0, 0.0, -4.0],
        [2.0, 2.0, 2.0, 2.0],
    ];
    let query = Float32Array::from(vec![1.0_f32; 4]);
    let cases = [
        (
            MetricType::Cosine,
            vec![(0, 0.0), (1, 0.5), (3, 2.0), (4, 1.5), (5, 0.0)],
        ),
        (
            MetricType::Dot,
            vec![(0, -3.0), (1, 0.0), (2, 1.0), (3, 9.0), (4, 5.0), (5, -7.0)],
        ),
    ];
    for (metric, expected) in cases {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().join("distances.lance");
        let uri = uri.to_str().unwrap();
        let item = Arc::new(Field::new("item", DataType::Float32, true));
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("vector", DataType::FixedSizeList(item.clone(), 4), false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from_iter_values(0..vectors.len() as i32)),
                Arc::new(FixedSizeListArray::new(
                    item,
                    4,
                    Arc::new(Float32Array::from(vectors.concat())),
                    None,
                )),
            ],
        )
        .unwrap();
        let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
        let mut dataset = Dataset::write(
            reader,
            uri,
            Some(WriteParams {
                mode: WriteMode::Create,
                enable_stable_row_ids: true,
                data_storage_version: Some(LanceFileVersion::V2_2),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
        dataset
            .create_index_builder(
                &["vector"],
                IndexType::Vector,
                &VectorIndexParams::ivf_flat(1, metric),
            )
            .name("vector_idx".to_string())
            .replace(true)
            .await
            .unwrap();

        // The `(id, _distance)` rows of one kNN and whether it searched an
        // IVF partition.
        let knn = |metric: MetricType, use_index: bool| {
            let dataset = &dataset;
            let query = &query;
            async move {
                let summary: Arc<Mutex<Option<ExecutionSummaryCounts>>> =
                    Arc::new(Mutex::new(None));
                let sink = summary.clone();
                let mut scanner = dataset.scan();
                scanner.nearest("vector", query, vectors.len()).unwrap();
                scanner.distance_metric(metric);
                scanner.use_index(use_index);
                scanner.scan_stats_callback(Arc::new(move |counts| {
                    *sink.lock().unwrap() = Some(counts.clone());
                }));
                let batch = scanner.try_into_batch().await.unwrap();
                let ids = batch["id"].as_primitive::<Int32Type>();
                let distances = batch["_distance"].as_primitive::<Float32Type>();
                let mut rows = (0..batch.num_rows())
                    .map(|row| (ids.value(row), distances.value(row)))
                    .collect::<Vec<_>>();
                rows.sort_by_key(|(id, _)| *id);
                let searched = summary.lock().unwrap().as_ref().is_some_and(|summary| {
                    summary.all_counts.contains_key(PARTITIONS_SEARCHED_METRIC)
                });
                (rows, searched)
            }
        };
        assert_eq!(
            knn(metric, true).await,
            (expected.clone(), true),
            "{metric:?}: the index scores exactly by its metric"
        );
        assert_eq!(
            knn(metric, false).await,
            (expected.clone(), false),
            "{metric:?}: the flat kNN scores the same rows exactly"
        );
        // Another explicit metric never uses the index: the scan is flat and
        // scores by the metric it was asked for.
        let (l2, searched) = knn(MetricType::L2, true).await;
        assert!(
            !searched,
            "{metric:?}: an L2 scan must not search a {metric:?} index"
        );
        assert_eq!(
            l2,
            vec![(0, 0.0), (1, 3.0), (2, 4.0), (3, 36.0), (4, 28.0), (5, 4.0)],
            "{metric:?}"
        );
    }
}

// --- Guard: a profile's filters run in Lance's fixed order ---
//
// A full-text profile becomes `InvertedIndexParams` booleans, and Lance 13's
// `InvertedIndexParams::build` applies them in one order: token length,
// lowercase, stemmer, stop words, ASCII folding. `english_v1`'s stop list
// holds each stop word's stem because the stemmer runs first, and folding
// after stemming keeps `résumés` apart from `resumes`. A Lance release that
// reorders the filters changes a released profile's tokens and turns this
// red.

#[test]
fn inverted_params_lowercase_stem_then_remove_stop_words_then_fold() {
    use lance_index::scalar::inverted::tokenizer::document_tokenizer::LanceTokenizer;

    let tokens = |params: &InvertedIndexParams, text: &str| -> Vec<String> {
        let mut tokenizer: Box<dyn LanceTokenizer> = params.build().unwrap();
        let mut stream = tokenizer.token_stream_for_doc(text);
        let mut out = Vec::new();
        while stream.advance() {
            out.push(stream.token().text.clone());
        }
        out
    };
    let english = |stop: &str| {
        InvertedIndexParams::default()
            .base_tokenizer("simple".to_string())
            .language("English")
            .unwrap()
            .max_token_length(None)
            .lower_case(true)
            .stem(true)
            .remove_stop_words(true)
            .custom_stop_words(Some(vec![stop.to_string()]))
            .ascii_folding(true)
    };
    // The stop list meets stems: the stem removes `only`, the word does not.
    assert!(tokens(&english("onli"), "only").is_empty());
    assert_eq!(tokens(&english("only"), "only"), ["onli"]);
    // Lowercase comes before the stemmer.
    assert_eq!(tokens(&english("x"), "RUNNING"), ["run"]);
    // Folding comes after the stemmer: the accented plural stems to the
    // accented singular before folding.
    assert_eq!(tokens(&english("x"), "résumés"), ["resume"]);
    assert_eq!(tokens(&english("x"), "resumes"), ["resum"]);
}

// --- Guard: the native configuration is the tokenizer Lance indexes with ---
//
// The measured fingerprint a full-text certificate records is the digest of
// what `InvertedIndexParams::build` emits for a profile's native parameters
// (`omnigraph_core::fts_analysis::native_params`). That measures the index
// only while Lance 13's builder tokenizes documents with that tokenizer's
// document stream (`InvertedIndexBuilder::update_index` calls `params.build()`)
// and its query path with the same tokenizer's search stream. This guard pins
// what the tokenizer emits for each profile, a stop word's stem, folding
// after stemming, no length filter and no NFC included, and that an index
// built from the parameters holds those tokens and no others: a decomposed
// accent splits a word in the postings as it does in the tokenizer. A Lance
// release that tokenizes differently turns this red by name, beside the
// measured-fingerprint golden.

#[tokio::test]
async fn native_configuration_tokenizes_as_the_index_builder_does() {
    use lance_index::scalar::inverted::tokenizer::document_tokenizer::LanceTokenizer;
    use omnigraph_compiler::schema::analysis::AnalyzerProfile;
    use omnigraph_core::fts_analysis::native_params;

    let tokens = |profile: AnalyzerProfile, text: &str| -> Vec<String> {
        let mut tokenizer: Box<dyn LanceTokenizer> =
            native_params(profile).unwrap().build().unwrap();
        let mut paths = Vec::new();
        for query in [false, true] {
            let mut stream = if query {
                tokenizer.token_stream_for_search(text)
            } else {
                tokenizer.token_stream_for_doc(text)
            };
            let mut out = Vec::new();
            while stream.advance() {
                out.push(stream.token().text.clone());
            }
            paths.push(out);
        }
        assert_eq!(
            paths[0], paths[1],
            "{profile} {text:?}: document and query paths"
        );
        paths.remove(0)
    };
    let long = "x".repeat(41);
    for (profile, text, expected) in [
        (
            AnalyzerProfile::StandardV1,
            "Runners RUNNING",
            vec!["runners", "running"],
        ),
        (AnalyzerProfile::StandardV1, "Café", vec!["café"]),
        (
            AnalyzerProfile::StandardFoldedV1,
            "Café Œuvre",
            vec!["cafe", "oeuvre"],
        ),
        (
            AnalyzerProfile::EnglishV1,
            "Runners were RUNNING",
            vec!["runner", "run"],
        ),
        // `only` stems to `onli`, which the profile's list holds.
        (
            AnalyzerProfile::EnglishV1,
            "only the human beings",
            vec!["human"],
        ),
        (
            AnalyzerProfile::EnglishV1,
            "résumés resumes",
            vec!["resume", "resum"],
        ),
        // No length filter, and no NFC: a combining accent splits the word.
        (
            AnalyzerProfile::StandardV1,
            long.as_str(),
            vec![long.as_str()],
        ),
        (
            AnalyzerProfile::StandardV1,
            "e\u{301}tude",
            vec!["e", "tude"],
        ),
        (
            AnalyzerProfile::StandardFoldedV1,
            "e\u{301}tude",
            vec!["e", "tude"],
        ),
        (
            AnalyzerProfile::StandardV1,
            "x\u{2122} vitamin",
            vec!["x", "vitamin"],
        ),
    ] {
        assert_eq!(tokens(profile, text), expected, "{profile} {text:?}");
    }

    // The postings hold the tokenizer's tokens: built from the native
    // parameters over the decomposed text, the index matches `tude` and not
    // the composed `étude` the profile analyzer would have indexed.
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("native.lance");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("text", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["decomposed", "composed"])),
            Arc::new(StringArray::from(vec![
                "e\u{301}tude one",
                "\u{e9}tude two",
            ])),
        ],
    )
    .unwrap();
    let mut dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        uri.to_str().unwrap(),
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: true,
            data_storage_version: Some(LanceFileVersion::V2_2),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    dataset
        .create_index(
            &["text"],
            IndexType::Inverted,
            Some("text_fts".into()),
            &native_params(AnalyzerProfile::StandardV1).unwrap(),
            true,
        )
        .await
        .unwrap();
    for (term, expected) in [
        ("tude", vec!["decomposed"]),
        ("\u{e9}tude", vec!["composed"]),
        ("one", vec!["decomposed"]),
    ] {
        let mut scan = dataset.scan();
        scan.project(&["id"]).unwrap();
        scan.full_text_search(FullTextSearchQuery::new(term.into()))
            .unwrap();
        let batches: Vec<RecordBatch> = scan
            .try_into_stream()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let ids: Vec<String> = batches
            .iter()
            .flat_map(|batch| {
                let column = batch.column_by_name("id").unwrap().as_string::<i32>();
                (0..batch.num_rows())
                    .map(|row| column.value(row).to_string())
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(ids, expected, "{term:?}");
    }
}

// --- Guard: `distance` scores with the flat kNN's own kernel ---
//
// The engine's `distance` operator scores through
// `DistanceType::batch`, the kernel Lance 15's flat kNN uses
// (`lance-index` `vector/flat.rs`), so `distance` and an exhaustive `nearest`
// give one `F32` value per row and order near ties alike. A Lance release
// whose flat path scores another way turns this red.

#[tokio::test]
async fn distance_kernel_equals_the_flat_knn_distance_bit_for_bit() {
    use arrow_array::FixedSizeListArray;
    use arrow_array::types::{Float32Type, Int32Type};
    use lance_linalg::distance::MetricType;

    const ROWS: usize = 64;
    // Not a multiple of the kernels' lane widths, so the tail is summed too.
    const DIMENSION: usize = 37;
    let mut state = 0x9e37_79b9_u32;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        (state % 2_000) as f32 / 1_000.0 - 1.0
    };
    let components: Vec<f32> = (0..ROWS * DIMENSION).map(|_| next()).collect();
    let query: Vec<f32> = (0..DIMENSION).map(|_| next()).collect();
    let item = Arc::new(Field::new("item", DataType::Float32, true));
    let vectors = FixedSizeListArray::new(
        item.clone(),
        DIMENSION as i32,
        Arc::new(Float32Array::from(components)),
        None,
    );
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new(
            "vector",
            DataType::FixedSizeList(item, DIMENSION as i32),
            false,
        ),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from_iter_values(0..ROWS as i32)),
            Arc::new(vectors.clone()),
        ],
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("kernel.lance");
    let dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        uri.to_str().unwrap(),
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: true,
            data_storage_version: Some(LanceFileVersion::V2_2),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    let query = Float32Array::from(query);
    for metric in [MetricType::L2, MetricType::Cosine, MetricType::Dot] {
        let kernel = metric.batch(&query, &vectors).unwrap();
        let mut scanner = dataset.scan();
        scanner.nearest("vector", &query, ROWS).unwrap();
        scanner.distance_metric(metric);
        scanner.use_index(false);
        let batch = scanner.try_into_batch().await.unwrap();
        let ids = batch["id"].as_primitive::<Int32Type>();
        let distances = batch["_distance"].as_primitive::<Float32Type>();
        assert_eq!(batch.num_rows(), ROWS, "{metric:?}");
        for row in 0..batch.num_rows() {
            let id = ids.value(row) as usize;
            assert_eq!(
                distances.value(row).to_bits(),
                kernel.value(id).to_bits(),
                "{metric:?}: row {id}"
            );
        }
    }
}

// --- Guard: a refined cosine search scores on the stored vectors ---
//
// A cosine IVF_FLAT index stores normalized vectors (`lance-index`
// `vector/ivf.rs`, `NormalizeTransformer`) and searches them under L2. With
// `refine(1)` Lance re-scores the index's candidates on the stored vectors,
// so an index-served `_distance` is the flat kNN's value bit for bit and a
// row's distance does not depend on index coverage.

#[tokio::test]
async fn refined_cosine_index_search_equals_the_flat_distance_bit_for_bit() {
    use arrow_array::FixedSizeListArray;
    use arrow_array::types::{Float32Type, Int32Type};
    use lance::index::vector::VectorIndexParams;
    use lance_linalg::distance::MetricType;

    const ROWS: usize = 64;
    const DIMENSION: usize = 37;
    let mut state = 0x2545_f491_u32;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        (state % 2_000) as f32 / 1_000.0 - 1.0 + 0.0005
    };
    let components: Vec<f32> = (0..ROWS * DIMENSION).map(|_| next()).collect();
    let query = Float32Array::from((0..DIMENSION).map(|_| next()).collect::<Vec<_>>());
    let item = Arc::new(Field::new("item", DataType::Float32, true));
    let vectors = FixedSizeListArray::new(
        item.clone(),
        DIMENSION as i32,
        Arc::new(Float32Array::from(components)),
        None,
    );
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new(
            "vector",
            DataType::FixedSizeList(item, DIMENSION as i32),
            false,
        ),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from_iter_values(0..ROWS as i32)),
            Arc::new(vectors.clone()),
        ],
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("cosine.lance");
    let mut dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        uri.to_str().unwrap(),
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: true,
            data_storage_version: Some(LanceFileVersion::V2_2),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    dataset
        .create_index_builder(
            &["vector"],
            IndexType::Vector,
            &VectorIndexParams::ivf_flat(1, MetricType::Cosine),
        )
        .name("vector_idx".to_string())
        .replace(true)
        .await
        .unwrap();
    let kernel = MetricType::Cosine.batch(&query, &vectors).unwrap();
    let mut scanner = dataset.scan();
    scanner.nearest("vector", &query, ROWS).unwrap();
    scanner.distance_metric(MetricType::Cosine);
    scanner.refine(1);
    let batch = scanner.try_into_batch().await.unwrap();
    let ids = batch["id"].as_primitive::<Int32Type>();
    let distances = batch["_distance"].as_primitive::<Float32Type>();
    assert_eq!(batch.num_rows(), ROWS);
    for row in 0..batch.num_rows() {
        let id = ids.value(row) as usize;
        assert_eq!(
            distances.value(row).to_bits(),
            kernel.value(id).to_bits(),
            "row {id}"
        );
    }
}

// --- Guard: an explicit projection may name `_distance` before `nearest` ---
//
// Lance 13 resolves the scoring columns (`_distance`, `_score`) in
// `ProjectionPlan` independently of the dataset schema (lance-datafusion
// `projection.rs`, `SCORING_COLUMNS`), so `project` before `nearest` is legal.

#[tokio::test]
async fn nearest_scan_accepts_distance_in_a_projection_set_before_nearest() {
    use arrow_array::types::{Float32Type, Int32Type};
    use lance::index::vector::VectorIndexParams;
    use lance_linalg::distance::MetricType;

    const ROWS: usize = 1_000;
    const DIMENSION: usize = 8;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("distance_projection.lance");
    let uri = uri.to_str().unwrap();
    let mut dataset = linear_vector_dataset(uri, ROWS, DIMENSION, ROWS).await;
    dataset
        .create_index_builder(
            &["vector"],
            IndexType::Vector,
            &VectorIndexParams::ivf_flat(1, MetricType::L2),
        )
        .replace(true)
        .await
        .unwrap();

    let query = arrow_array::Float32Array::from(vec![0.0_f32; DIMENSION]);
    let mut scanner = dataset.scan();
    scanner.project(&["id", "_distance"]).unwrap();
    scanner.nearest("vector", &query, 10).unwrap();
    scanner.target_parallelism(1);
    let batch = scanner.try_into_batch().await.unwrap();

    assert_eq!(
        batch
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().to_string())
            .collect::<Vec<_>>(),
        vec!["id".to_string(), "_distance".to_string()],
        "the explicit projection is the output, scoring column included, vector excluded"
    );
    assert_eq!(batch.num_rows(), 10, "k rows");
    assert_eq!(
        batch
            .column(0)
            .as_primitive::<Int32Type>()
            .values()
            .to_vec(),
        (0..10).collect::<Vec<i32>>(),
        "row i sits at distance i^2 from the origin, so the ten nearest are 0..10 in order"
    );
    let distances = batch.column(1).as_primitive::<Float32Type>().values();
    assert!(
        distances.windows(2).all(|pair| pair[0] <= pair[1]),
        "ascending `_distance`: {distances:?}"
    );
}

// --- Guard: parallel late-hydrated KNN preserves global order -----------
//
// Lance carries sorted KNN candidate metadata through parallel V2 payload
// hydration and merges those streams in global rank order.
// Pin the graph's V2_2 format with full payloads, stable row IDs and multiple
// output batches.

#[tokio::test(flavor = "multi_thread")]
async fn flat_knn_v2_late_payload_preserves_order() {
    use arrow_array::types::{Float32Type, Int32Type};
    use datafusion::physical_plan::ExecutionPlanProperties;

    const DIMENSION: usize = 16;
    const FRAGMENTS: usize = 4;
    const ROWS_PER_FRAGMENT: usize = 5_000;
    const K: usize = 8_193;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("flat_knn_global_order.lance");
    let uri = uri.to_str().unwrap();
    let dataset = linear_vector_dataset_with_format(
        uri,
        FRAGMENTS * ROWS_PER_FRAGMENT,
        DIMENSION,
        ROWS_PER_FRAGMENT,
        LanceFileVersion::V2_2,
    )
    .await;
    assert_eq!(
        dataset.fragments().len(),
        FRAGMENTS,
        "the guard needs four independently scheduled scan partitions"
    );
    let query = arrow_array::Float32Array::from(vec![0.0_f32; DIMENSION]);

    let mut parallel = dataset.scan();
    parallel.nearest("vector", &query, K).unwrap();
    parallel.use_index(false);
    parallel.target_parallelism(8);
    let parallel_plan = parallel.create_plan().await.unwrap();
    // Lance 15 merges the sorted parallel hydration streams inside its plan.
    // Its root therefore has one output partition even for parallel payloads.
    let plan = format!(
        "{}",
        datafusion::physical_plan::displayable(parallel_plan.as_ref()).indent(true)
    );
    assert_eq!(parallel_plan.name(), "SortPreservingMergeExec", "{plan}");
    assert!(
        parallel_plan.children()[0]
            .output_partitioning()
            .partition_count()
            > 1
            && plan.contains("source=stream(_rowid)"),
        "the merge must consume parallel, late-hydrated payloads: {plan}"
    );
    assert!(
        parallel_plan.output_ordering().is_some(),
        "V2 late payload hydration must retain KNN ordering for the final merge"
    );

    // Repeated execution catches reordering across output batches, including
    // optimizer changes above the plan node whose properties we checked.
    for iteration in 0..10 {
        let mut scanner = dataset.scan();
        scanner.nearest("vector", &query, K).unwrap();
        scanner.use_index(false);
        scanner.target_parallelism(8);
        let batch = scanner.try_into_batch().await.unwrap();
        assert_eq!(batch.num_rows(), K, "iteration {iteration}");

        let ids = batch["id"].as_primitive::<Int32Type>();
        for position in 0..K {
            assert_eq!(
                ids.value(position),
                position as i32,
                "flat KNN lost exact global order at result {position}, iteration {iteration}"
            );
        }
        let distances = batch["_distance"].as_primitive::<Float32Type>();
        for pair in distances.values().windows(2) {
            assert!(
                pair[0] <= pair[1],
                "flat KNN results must be globally sorted at iteration {iteration}: {} before {}",
                pair[0],
                pair[1]
            );
        }
    }
}

// --- Guard 16: scalar index use requires a literal matching the column type ---
//
// Pins the substrate behavior the pushdown literal-coercion fix relies on
// (`query.rs::literal_to_typed_expr`): Lance uses the BTREE only when the filter
// is `column OP literal` with a matching type. A width-mismatched literal makes
// DataFusion widen and cast the COLUMN (`CAST(n32 AS Int64)`), which drops the
// scalar index and full-scans. Temporal columns are immune (DataFusion casts the
// Utf8 LITERAL to the date type, not the column). If a Lance/DataFusion bump
// changes either coercion direction, this turns red — re-validate the fix.
#[tokio::test]
async fn scalar_index_use_requires_matched_literal_type() {
    use datafusion::physical_plan::displayable;
    use datafusion::prelude::{col, lit};
    use datafusion::scalar::ScalarValue;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("probe_literal_type.lance");
    let uri = uri.to_str().unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("n32", DataType::Int32, false),
        Field::new("d32", DataType::Date32, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["a", "b", "c", "d"])),
            Arc::new(Int32Array::from(vec![1, 5, 9, 13])),
            Arc::new(arrow_array::Date32Array::from(vec![
                19000, 19723, 20000, 20500,
            ])),
        ],
    )
    .unwrap();
    let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
    let params = WriteParams {
        mode: WriteMode::Create,
        enable_stable_row_ids: true,
        data_storage_version: Some(LanceFileVersion::V2_2),
        ..Default::default()
    };
    let mut ds = Dataset::write(reader, uri, Some(params)).await.unwrap();
    for c in ["n32", "d32"] {
        ds.create_index_builder(&[c], IndexType::BTree, &ScalarIndexParams::default())
            .replace(true)
            .await
            .unwrap();
    }

    async fn plan_str(ds: &Dataset, filter: datafusion::prelude::Expr) -> String {
        let mut scanner = ds.scan();
        scanner.filter_expr(filter);
        let plan = scanner.create_plan().await.unwrap();
        format!("{}", displayable(plan.as_ref()).indent(true))
    }

    // (label, filter, expect_index_used)
    let cases = [
        ("n32 = 5i32 (matched Int32)", col("n32").eq(lit(5i32)), true),
        (
            "n32 = 5i64 (widened Int64)",
            col("n32").eq(lit(5i64)),
            // 7.0.0: a width-mismatched literal blocked index pushdown (this
            // pinned `false`). The v8 coercion fixes (lance#6935 et al.) now
            // coerce Int64(5) -> Int32(5) BEFORE pushdown, so the BTREE is
            // used. query.rs::literal_to_typed_expr remains load-bearing for
            // producing exactly-typed literals; Lance now also rescues the
            // widened case.
            true,
        ),
        (
            "d32 = Date32 (matched)",
            col("d32").eq(lit(ScalarValue::Date32(Some(19723)))),
            true,
        ),
        (
            "d32 = '2024-01-01' (Utf8 vs Date32)",
            col("d32").eq(lit("2024-01-01")),
            true,
        ),
        (
            "n32 in four Int32 values (GQ `in`, a list Lance keeps as IN)",
            col("n32").in_list([1i32, 5, 9, 13].map(lit).to_vec(), false),
            true,
        ),
        (
            "d32 in four Date32 values",
            col("d32").in_list(
                [19000, 19723, 20000, 20500]
                    .map(|days| lit(ScalarValue::Date32(Some(days))))
                    .to_vec(),
                false,
            ),
            true,
        ),
    ];

    for (label, filter, expect_index) in cases {
        let s = plan_str(&ds, filter).await;
        let uses_index = s.contains("ScalarIndexQuery");
        assert_eq!(
            uses_index, expect_index,
            "[{label}] expected scalar-index use = {expect_index}, got {uses_index}.\n\
             A change here means Lance/DataFusion shifted its coercion or index \
             pushdown; re-validate query.rs::literal_to_typed_expr.\nplan:\n{s}"
        );
    }

    // 7.0.0 planned the widened case as an index-defeating column-side CAST
    // (`CAST(n32 AS Int64) = 5`); since the v8 coercion fixes the literal is
    // coerced to the column type instead — pin the new mechanism: no column
    // cast, literal narrowed to Int32.
    let widened = plan_str(&ds, col("n32").eq(lit(5i64))).await;
    assert!(
        !widened.contains("CAST(n32") && widened.contains("Int32(5)"),
        "expected a literal coerced to Int32 with no column-side cast, got:\n{widened}"
    );
}

// --- Guard 17: BTREE scalar-index range-boundary correctness (lance#6796) -----
//
// lance#6796 (issue #6792) fixed a BTREE range-query bound-inclusiveness bug:
// `price <= 10 AND price > 5` returned the wrong boundary row (5.0 instead of
// 10.0). OmniGraph today builds BTREE only on string `@key` columns and queries
// them by equality/IN, not range, so its current patterns do not hit this — the
// guard protects any future BTREE-range path. It reproduces the exact #6792 shape
// (5 rows + an explicit BTREE drives the index path even on tiny data, per the
// upstream repro) and pins the corrected inclusive-`<=` / exclusive-`>` semantics.
#[tokio::test]
async fn btree_range_query_boundary_is_correct() {
    use arrow_array::Float64Array;
    use futures::TryStreamExt;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("guard17.lance");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("price", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e"])),
            Arc::new(Float64Array::from(vec![1.0, 5.0, 10.0, 15.0, 20.0])),
        ],
    )
    .unwrap();
    let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
    let params = WriteParams {
        mode: WriteMode::Create,
        enable_stable_row_ids: true,
        data_storage_version: Some(LanceFileVersion::V2_2),
        ..Default::default()
    };
    let mut ds = Dataset::write(reader, uri.to_str().unwrap(), Some(params))
        .await
        .unwrap();

    // Build the BTREE on the numeric column so the range filter resolves through
    // the scalar index (the path lance#6796 fixed).
    ds.create_index_builder(&["price"], IndexType::BTree, &ScalarIndexParams::default())
        .replace(true)
        .await
        .unwrap();

    let mut scanner = ds.scan();
    scanner.filter("price <= 10.0 AND price > 5.0").unwrap();
    let batches: Vec<RecordBatch> = scanner
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut got: Vec<f64> = Vec::new();
    for b in &batches {
        let col = b
            .column_by_name("price")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        for i in 0..col.len() {
            got.push(col.value(i));
        }
    }
    got.sort_by(|a, b| a.partial_cmp(b).unwrap());
    assert_eq!(
        got,
        vec![10.0],
        "BTREE range `price <= 10 AND price > 5` must return exactly [10.0] \
         (lance#6796 / issue #6792 boundary fix); got {got:?}. If this regressed, \
         Lance reintroduced the range-bound inclusiveness bug.",
    );
}

// --- Guard 18: skip_auto_cleanup suppresses version GC (lance#6755 / PR #229) --
//
// After the v7 bump, OmniGraph relies on `CommitBuilder::with_skip_auto_cleanup`
// (`commit_staged`) and `MergeInsertBuilder::skip_auto_cleanup` (the `__manifest`
// publisher) to stop Lance's per-commit auto-cleanup hook from GC'ing versions
// the `__manifest` pins for snapshots/time-travel. This is load-bearing for
// graphs created BEFORE the bump: 6.0.1 defaulted `WriteParams::auto_cleanup` ON,
// so those datasets carry `lance.auto_cleanup.*` config that `auto_cleanup = None`
// on new writes cannot retroactively clear — only the per-commit skip stops it.
//
// Pins both halves: WITHOUT the skip the aggressive config GCs v1; WITH the skip
// (the exact call `commit_staged` makes) v1 survives.
#[tokio::test]
async fn skip_auto_cleanup_suppresses_version_gc() {
    use std::collections::HashMap;

    // The cleanup config 6.0.1 stored by default, made aggressive: fire on every
    // commit, delete anything older than now.
    async fn set_legacy_cleanup(ds: &mut Dataset) {
        let mut cfg = HashMap::new();
        cfg.insert("lance.auto_cleanup.interval".to_string(), "1".to_string());
        cfg.insert(
            "lance.auto_cleanup.older_than".to_string(),
            "0ms".to_string(),
        );
        ds.update_config(cfg).await.unwrap();
    }
    fn row(i: i32) -> (Arc<Schema>, RecordBatch) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("value", DataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![format!("k{i}")])),
                Arc::new(Int32Array::from(vec![i])),
            ],
        )
        .unwrap();
        (schema, batch)
    }

    // Negative control: WITHOUT skip, the legacy config GCs the pinned v1.
    let ctrl = tempfile::tempdir().unwrap();
    let curi = ctrl.path().join("g18_ctrl.lance");
    let curi = curi.to_str().unwrap();
    let mut ds = fresh_dataset(curi).await;
    let v1 = ds.version().version;
    set_legacy_cleanup(&mut ds).await;
    for i in 0..5 {
        let (schema, batch) = row(i);
        let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
        ds.append(
            reader,
            Some(WriteParams {
                mode: WriteMode::Append,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    }
    assert!(
        ds.checkout_version(v1).await.is_err(),
        "negative control: without skip_auto_cleanup, the legacy auto_cleanup \
         config should have GC'd pinned v{v1}; if this fails the config is not \
         firing and the positive assertion below proves nothing."
    );

    // The guarantee: WITH the per-commit skip, v1 survives. Mirrors
    // `TableStore::commit_staged` (InsertBuilder::execute_uncommitted +
    // CommitBuilder::with_skip_auto_cleanup(true)).
    let keep = tempfile::tempdir().unwrap();
    let kuri = keep.path().join("g18.lance");
    let kuri = kuri.to_str().unwrap();
    let mut ds = fresh_dataset(kuri).await;
    let v1 = ds.version().version;
    set_legacy_cleanup(&mut ds).await;
    for i in 0..5 {
        let (_schema, batch) = row(i);
        let tx = InsertBuilder::new(Arc::new(ds.clone()))
            .with_params(&WriteParams {
                mode: WriteMode::Append,
                ..Default::default()
            })
            .execute_uncommitted(vec![batch])
            .await
            .unwrap();
        ds = CommitBuilder::new(Arc::new(ds.clone()))
            .with_skip_auto_cleanup(true)
            .execute(tx)
            .await
            .unwrap();
    }
    assert!(
        ds.checkout_version(v1).await.is_ok(),
        "v{v1} was GC'd despite CommitBuilder::with_skip_auto_cleanup(true) — the \
         commit_staged / publisher skip is the only thing protecting \
         __manifest-pinned versions on upgraded (pre-bump) graphs."
    );
}

// --- Guard 19: unenforced primary key is immutable once set (lance v7) ------
//
// Lance 7 (`lance::dataset::transaction`) makes the unenforced PK reserved:
// once `lance-schema:unenforced-primary-key` is set on a field, any later write
// that touches that reserved key — even re-applying the SAME value — errors
// "the unenforced primary key is a reserved key and cannot be changed once set".
//
// This is the upstream behavior that broke
// `omnigraph-catalog/src/migrations.rs::migrate_v1_to_v2`'s crash-idempotency: a
// pre-v0.4.0 graph that crashed after the field-set but before the stamp bump
// re-enters the migration with the PK already present, and on Lance 6 the
// re-apply was a no-op. The migration now guards the set on the manifest's
// unenforced-PK field (`["object_id"]` → no-op, `[]` → set, anything else →
// loud refusal). If Lance ever relaxes immutability (a re-set becomes a no-op
// again), this guard goes red — revisit whether that field-guard is still
// needed, and re-pin docs/dev/lance.md.
#[tokio::test]
async fn unenforced_primary_key_is_immutable_once_set() {
    use lance::datatypes::LANCE_UNENFORCED_PRIMARY_KEY;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("g19.lance");
    let mut ds = fresh_dataset(uri.to_str().unwrap()).await;

    // Precondition: no unenforced PK yet (mirrors a genuine pre-v0.4.0 manifest).
    assert!(
        ds.schema().unenforced_primary_key().is_empty(),
        "fresh dataset should carry no unenforced primary key"
    );

    // First set succeeds — the genuine pre-v0.4.0 migration path. (Discard the
    // returned &Schema so the &mut borrow ends before the next call.)
    ds.update_field_metadata()
        .update(
            "id",
            [(LANCE_UNENFORCED_PRIMARY_KEY.to_string(), "true".to_string())],
        )
        .unwrap()
        .await
        .unwrap();
    let pk: Vec<String> = ds
        .schema()
        .unenforced_primary_key()
        .iter()
        .map(|field| field.name.clone())
        .collect();
    assert_eq!(
        pk,
        ["id"],
        "first set should install `id` as the unenforced PK"
    );

    // Re-applying the SAME reserved key must still error. Normalize the sync
    // validation stage (`.update()`) and the async commit stage (`.await`) into
    // one Result so the actionable diagnostic below fires whichever stage Lance
    // enforces immutability at — and even if a future Lance relaxes it to `Ok`.
    // Bare `.unwrap()` / `.unwrap_err()` would instead panic with a generic
    // message in those cases, defeating the guard's purpose.
    let outcome: lance::Result<()> = match ds.update_field_metadata().update(
        "id",
        [(LANCE_UNENFORCED_PRIMARY_KEY.to_string(), "true".to_string())],
    ) {
        Ok(builder) => builder.await.map(|_| ()),
        Err(e) => Err(e),
    };
    assert!(
        matches!(&outcome, Err(e) if e.to_string().contains("cannot be changed once set")),
        "Lance no longer rejects re-setting the unenforced PK as immutable \
         (got: {outcome:?}); immutability relaxed or moved off the commit path \
         — revisit migrate_v1_to_v2's field-guard and re-pin docs/dev/lance.md."
    );
}

// Insert-capable exact-PK merges must produce the key-existence filter
// through both the indexed and full-scan routes. Non-PK joins carry none.
#[tokio::test]
async fn unenforced_pk_filter_covers_indexed_and_unindexed_insertions() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("rfc023_filter_v2.lance");
    let dataset = Arc::new(fresh_pk_dataset(uri.to_str().unwrap()).await);
    let id_field_id = dataset.schema().field("id").unwrap().id;

    // Exact PK ON + forced non-index plan: a real insert produces a populated
    // Bloom filter over exactly the PK field id.
    let upsert = stage_pk_merge(
        dataset.clone(),
        pk_full_row(dataset.as_ref(), "fresh-upsert", 10),
        "id",
        WhenMatched::UpdateAll,
        WhenNotMatched::InsertAll,
        Some(false),
    )
    .await;
    assert_eq!(upsert.stats.num_inserted_rows, 1);
    assert_eq!(upsert.stats.num_updated_rows, 0);
    let filter = staged_inserted_rows_filter(&upsert)
        .expect("exact PK v2 upsert must carry a key-existence filter");
    assert_eq!(filter.field_ids, vec![id_field_id]);
    assert_bloom_empty(filter, false, "exact-PK upsert");

    // Strict insert uses the same filter-bearing v2 route. The source
    // key must be fresh: `WhenMatched::Fail` correctly errors during staging
    // if the key already exists.
    let strict_create = stage_pk_merge(
        dataset.clone(),
        pk_full_row(dataset.as_ref(), "fresh-strict", 11),
        "id",
        WhenMatched::Fail,
        WhenNotMatched::InsertAll,
        Some(false),
    )
    .await;
    let filter = staged_inserted_rows_filter(&strict_create)
        .expect("strict create on the PK must retain the key-existence filter");
    assert_eq!(filter.field_ids, vec![id_field_id]);
    assert_bloom_empty(filter, false, "strict PK create");

    // A valid but non-PK ON column still uses v2 when indices are disabled,
    // yet it must not claim PK conflict coverage.
    let mismatched_on = stage_pk_merge(
        dataset.clone(),
        pk_full_row(dataset.as_ref(), "fresh-non-pk", 12),
        "value",
        WhenMatched::UpdateAll,
        WhenNotMatched::InsertAll,
        Some(false),
    )
    .await;
    assert!(
        staged_inserted_rows_filter(&mismatched_on).is_none(),
        "v2 merge on a non-PK field must not emit a PK filter"
    );

    // Matched-only partial-schema v2 update: no Insert action touches the
    // filter builder, but pinned Lance deliberately retains `Some(empty Bloom)`.
    let partial_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("value", DataType::Int32, false),
    ]));
    let partial_batch = RecordBatch::try_new(
        partial_schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["alice"])),
            Arc::new(Int32Array::from(vec![42])),
        ],
    )
    .unwrap();
    let matched_only = stage_pk_merge(
        dataset,
        partial_batch,
        "id",
        WhenMatched::UpdateAll,
        WhenNotMatched::DoNothing,
        Some(false),
    )
    .await;
    assert_eq!(matched_only.stats.num_updated_rows, 1);
    assert_eq!(matched_only.stats.num_inserted_rows, 0);
    let filter = staged_inserted_rows_filter(&matched_only)
        .expect("matched-only PK v2 update must emit Some(empty filter)");
    assert_eq!(filter.field_ids, vec![id_field_id]);
    assert_bloom_empty(filter, true, "matched-only partial-schema PK update");

    // The indexed route builds the same nonempty exact-PK filter.
    let indexed_uri = dir.path().join("rfc023_filter_indexed_v1.lance");
    let mut indexed = fresh_pk_dataset(indexed_uri.to_str().unwrap()).await;
    indexed
        .create_index_builder(&["id"], IndexType::BTree, &ScalarIndexParams::default())
        .replace(true)
        .await
        .unwrap();
    let indexed = Arc::new(indexed);
    let indexed_route = stage_pk_merge(
        indexed.clone(),
        pk_full_row(indexed.as_ref(), "fresh-indexed", 13),
        "id",
        WhenMatched::UpdateAll,
        WhenNotMatched::InsertAll,
        None, // preserve MergeInsertBuilder's default use_index=true
    )
    .await;
    let filter = staged_inserted_rows_filter(&indexed_route)
        .expect("an indexed PK insert must carry its key filter");
    assert_eq!(filter.field_ids, vec![id_field_id]);
    assert_bloom_empty(filter, false, "indexed PK upsert");
}

/// The indexed v1 matched-only route is safe for OmniGraph's update-only merge
/// adapter only if it leaves rewritten fragments outside every stale index's
/// coverage. A future Lance change that over-claims those fragments could
/// silently return stale indexed values.
#[tokio::test]
async fn indexed_update_only_route_leaves_rewritten_fragments_uncovered() {
    use arrow_array::types::Int32Type;
    use arrow_array::{FixedSizeListArray, Float32Array, ListArray};
    use lance::index::vector::VectorIndexParams;
    use lance_index::scalar::InvertedIndexParams;
    use lance_linalg::distance::MetricType;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("indexed-update-coverage.lance");
    let vector_item = Arc::new(Field::new("item", DataType::Float32, true));
    let list_item = Arc::new(Field::new("item", DataType::Int32, true));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false).with_metadata(
            [(LANCE_UNENFORCED_PRIMARY_KEY.to_string(), "true".to_string())]
                .into_iter()
                .collect(),
        ),
        Field::new("text", DataType::Utf8, false),
        Field::new("score", DataType::Int32, false),
        Field::new("tags", DataType::List(list_item), true),
        Field::new(
            "embedding",
            DataType::FixedSizeList(vector_item.clone(), 8),
            false,
        ),
    ]));
    let row_count = 256_usize;
    let ids = (0..row_count)
        .map(|row| {
            if row == 0 {
                "alice".to_string()
            } else {
                format!("row-{row}")
            }
        })
        .collect::<Vec<_>>();
    let texts = (0..row_count)
        .map(|row| format!("searchable document {row}"))
        .collect::<Vec<_>>();
    let tags = ListArray::from_iter_primitive::<Int32Type, _, _>(
        (0..row_count).map(|row| Some(vec![Some(row as i32), Some(row as i32 + 1)])),
    );
    let vectors = FixedSizeListArray::try_new(
        vector_item.clone(),
        8,
        Arc::new(Float32Array::from(
            (0..row_count * 8)
                .map(|value| value as f32)
                .collect::<Vec<_>>(),
        )),
        None,
    )
    .unwrap();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(ids)),
            Arc::new(StringArray::from(texts)),
            Arc::new(Int32Array::from((0..row_count as i32).collect::<Vec<_>>())),
            Arc::new(tags),
            Arc::new(vectors),
        ],
    )
    .unwrap();
    let reader = RecordBatchIterator::new(vec![Ok(batch)], schema.clone());
    let mut dataset = Dataset::write(
        reader,
        uri.to_str().unwrap(),
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: true,
            data_storage_version: Some(LanceFileVersion::V2_2),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    dataset
        .create_index_builder(&["id"], IndexType::BTree, &ScalarIndexParams::default())
        .replace(true)
        .await
        .unwrap();
    dataset
        .create_index_builder(
            &["text"],
            IndexType::Inverted,
            &InvertedIndexParams::default(),
        )
        .replace(true)
        .await
        .unwrap();
    dataset
        .create_index_builder(
            &["embedding"],
            IndexType::Vector,
            &VectorIndexParams::ivf_flat(1, MetricType::L2),
        )
        .replace(true)
        .await
        .unwrap();
    let dataset = Arc::new(dataset);
    let top_level_fields = dataset
        .schema()
        .fields
        .iter()
        .map(|field| field.id as u32)
        .collect::<Vec<_>>();
    let schema_preorder_fields = dataset
        .schema()
        .fields_pre_order()
        .map(|field| field.id as u32)
        .collect::<Vec<_>>();
    assert!(
        schema_preorder_fields.len() > top_level_fields.len(),
        "list property must contribute a nested field id"
    );
    let indices_before = dataset.load_indices().await.unwrap();
    assert_eq!(indices_before.len(), 3);
    for index in indices_before.iter() {
        assert!(
            index
                .fields
                .iter()
                .all(|field_id| top_level_fields.contains(&(*field_id as u32))),
            "index '{}' unexpectedly targets nested fields {:?}",
            index.name,
            index.fields
        );
    }
    let old_fragments = dataset
        .get_fragments()
        .iter()
        .map(|fragment| fragment.id() as u64)
        .collect::<HashSet<_>>();

    let update_tags =
        ListArray::from_iter_primitive::<Int32Type, _, _>([Some(vec![Some(7), Some(8)])]);
    let update_vectors = FixedSizeListArray::try_new(
        vector_item,
        8,
        Arc::new(Float32Array::from(
            (0..8)
                .map(|value| 10_000.0 + value as f32)
                .collect::<Vec<_>>(),
        )),
        None,
    )
    .unwrap();
    let update_batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["alice"])),
            Arc::new(StringArray::from(vec!["updated searchable document"])),
            Arc::new(Int32Array::from(vec![999])),
            Arc::new(update_tags),
            Arc::new(update_vectors),
        ],
    )
    .unwrap();
    let staged = stage_pk_merge(
        dataset.clone(),
        update_batch,
        "id",
        WhenMatched::UpdateAll,
        WhenNotMatched::DoNothing,
        None,
    )
    .await;
    assert_eq!(staged.stats.num_inserted_rows, 0);
    assert_eq!(staged.stats.num_updated_rows, 1);
    assert!(staged.inserted_rows_filter.is_none(), "fixture must use v1");
    assert!(staged.affected_rows.is_some());
    let Operation::Update {
        fields_for_preserving_frag_bitmap,
        update_mode,
        ..
    } = &staged.transaction.operation
    else {
        panic!("indexed update-only route must stage Operation::Update");
    };
    // Lance 13 includes nested field ids: omitting them could make a stale
    // nested-field index falsely claim the rewritten fragment as covered.
    assert_eq!(fields_for_preserving_frag_bitmap, &schema_preorder_fields);
    assert_eq!(
        update_mode,
        &Some(lance::dataset::transaction::UpdateMode::RewriteRows)
    );

    let mut commit = CommitBuilder::new(dataset.clone());
    if let Some(affected_rows) = staged.affected_rows {
        commit = commit.with_affected_rows(affected_rows);
    }
    let committed = commit.execute(staged.transaction).await.unwrap();
    let new_fragments = committed
        .get_fragments()
        .iter()
        .map(|fragment| fragment.id() as u64)
        .filter(|fragment_id| !old_fragments.contains(fragment_id))
        .collect::<Vec<_>>();
    assert!(!new_fragments.is_empty());
    let indices = committed.load_indices().await.unwrap();
    assert_eq!(
        indices.len(),
        3,
        "fixture must exercise BTREE, FTS, and vector index coverage together"
    );
    for index in indices.iter() {
        assert!(
            index
                .fragment_bitmap
                .as_ref()
                .is_none_or(|bitmap| new_fragments
                    .iter()
                    .all(|fragment_id| !bitmap.contains(*fragment_id as u32))),
            "index '{}' falsely claimed rewritten fragments {new_fragments:?}",
            index.name
        );
    }
}

// --- Guard 19c: pinned Lance key-filter conflicts are directional ----------
//
// Lance evaluates compatibility from the transaction currently being rebased
// against the transaction already committed. Pinned Lance is deliberately strict
// for `filtered current / unfiltered committed`, but the reverse order is
// accepted. RFC-023 must not assume a symmetric conflict matrix until the
// upstream resolver actually supplies one.
#[tokio::test]
async fn unenforced_pk_conflict_matrix_is_directional() {
    struct Case {
        name: &'static str,
        committed: ConflictMatrixTxn,
        current: ConflictMatrixTxn,
        current_succeeds: bool,
        assert_disjoint_filters: bool,
    }

    let cases = [
        Case {
            name: "same-key filtered current / filtered committed",
            committed: ConflictMatrixTxn::Filtered {
                id: "same-fresh-key",
                value: 10,
            },
            current: ConflictMatrixTxn::Filtered {
                id: "same-fresh-key",
                value: 11,
            },
            current_succeeds: false,
            assert_disjoint_filters: false,
        },
        Case {
            name: "disjoint filtered current / filtered committed",
            committed: ConflictMatrixTxn::Filtered {
                id: "left-fresh-key",
                value: 10,
            },
            current: ConflictMatrixTxn::Filtered {
                id: "right-fresh-key",
                value: 11,
            },
            current_succeeds: true,
            assert_disjoint_filters: true,
        },
        Case {
            name: "filtered current / unfiltered Update committed",
            committed: ConflictMatrixTxn::UnfilteredUpdate {
                id: "same-mixed-update-key",
                value: 10,
            },
            current: ConflictMatrixTxn::Filtered {
                id: "same-mixed-update-key",
                value: 11,
            },
            current_succeeds: false,
            assert_disjoint_filters: false,
        },
        Case {
            name: "unfiltered Update current / filtered committed",
            committed: ConflictMatrixTxn::Filtered {
                id: "same-mixed-update-key",
                value: 10,
            },
            current: ConflictMatrixTxn::UnfilteredUpdate {
                id: "same-mixed-update-key",
                value: 11,
            },
            current_succeeds: true,
            assert_disjoint_filters: false,
        },
        Case {
            name: "filtered current / Append committed",
            committed: ConflictMatrixTxn::Append {
                id: "same-mixed-append-key",
                value: 10,
            },
            current: ConflictMatrixTxn::Filtered {
                id: "same-mixed-append-key",
                value: 11,
            },
            current_succeeds: false,
            assert_disjoint_filters: false,
        },
        Case {
            name: "Append current / filtered Update committed",
            committed: ConflictMatrixTxn::Filtered {
                id: "same-mixed-append-key",
                value: 10,
            },
            current: ConflictMatrixTxn::Append {
                id: "same-mixed-append-key",
                value: 11,
            },
            current_succeeds: true,
            assert_disjoint_filters: false,
        },
    ];

    let dir = tempfile::tempdir().unwrap();
    for (case_index, case) in cases.into_iter().enumerate() {
        let uri = dir
            .path()
            .join(format!("rfc023_conflict_{case_index}.lance"));
        let base = Arc::new(fresh_pk_dataset(uri.to_str().unwrap()).await);

        // Stage both operations from the exact same stale base. Staging the
        // second after the first commit would avoid the rebase this guard owns.
        let committed_tx = stage_conflict_matrix_txn(base.clone(), case.committed).await;
        let current_tx = stage_conflict_matrix_txn(base.clone(), case.current).await;

        if case.assert_disjoint_filters {
            let committed_filter = transaction_inserted_rows_filter(&committed_tx).unwrap();
            let current_filter = transaction_inserted_rows_filter(&current_tx).unwrap();
            assert_eq!(
                committed_filter.intersects(current_filter).unwrap(),
                (false, false),
                "{}: chosen Bloom-filter fixtures must be definitively disjoint",
                case.name
            );
        }

        CommitBuilder::new(base.clone())
            .with_max_retries(0)
            .execute(committed_tx)
            .await
            .unwrap_or_else(|error| panic!("{}: first commit failed: {error}", case.name));

        // This is the raw commit/rebase result. `MergeInsertJob::execute`
        // wraps an exhausted semantic retry as TooMuchWriteContention; the
        // substrate contract exposed here is RetryableCommitConflict.
        let current_result = CommitBuilder::new(base)
            .with_max_retries(0)
            .execute(current_tx)
            .await;
        if case.current_succeeds {
            assert!(
                current_result.is_ok(),
                "{}: pinned Lance should accept this direction, got {current_result:?}",
                case.name
            );
        } else {
            assert!(
                matches!(
                    &current_result,
                    Err(lance::Error::RetryableCommitConflict { .. })
                ),
                "{}: expected pinned Lance RetryableCommitConflict, got {current_result:?}",
                case.name
            );
        }
    }
}

/// Lance 15 builds the inserted-key conflict filter on the indexed merge route
/// too (lance-format/lance#10606, fix(merge-insert): track indexed primary key
/// inserts). The engine routes a mixed upsert through it, so two writers that
/// stage the same new key from one base must still conflict whichever route
/// each took, and disjoint keys must still both commit. A Lance change that
/// drops the filter from either route turns this red.
#[tokio::test]
async fn indexed_route_concurrent_same_key_insert_conflicts() {
    #[derive(Clone, Copy)]
    enum Route {
        Indexed,
        Join,
    }
    let dir = tempfile::tempdir().unwrap();
    let mut case_index = 0;
    for (name, committed_route, current_route, committed_key, current_key, conflicts) in [
        (
            "indexed/indexed same key",
            Route::Indexed,
            Route::Indexed,
            "k",
            "k",
            true,
        ),
        (
            "indexed/indexed disjoint keys",
            Route::Indexed,
            Route::Indexed,
            "l",
            "r",
            false,
        ),
        (
            "join committed, indexed current, same key",
            Route::Join,
            Route::Indexed,
            "k",
            "k",
            true,
        ),
        (
            "indexed committed, join current, same key",
            Route::Indexed,
            Route::Join,
            "k",
            "k",
            true,
        ),
    ] {
        case_index += 1;
        let uri = dir
            .path()
            .join(format!("indexed_conflict_{case_index}.lance"));
        let mut base = fresh_pk_dataset(uri.to_str().unwrap()).await;
        base.create_index_builder(&["id"], IndexType::BTree, &ScalarIndexParams::default())
            .replace(true)
            .await
            .unwrap();
        let base = Arc::new(base);
        let id_field_id = base.schema().field("id").unwrap().id;
        let stage = |route: Route, key: &'static str, value: i32| {
            let base = base.clone();
            async move {
                // One new key per writer. Updating rows of the one base
                // fragment would conflict at fragment level whatever the
                // keys, so a conflict here comes only from the inserted-key
                // filter.
                let schema = Arc::new(Schema::from(base.schema()));
                let batch = RecordBatch::try_new(
                    schema,
                    vec![
                        Arc::new(StringArray::from(vec![key])),
                        Arc::new(Int32Array::from(vec![value])),
                        Arc::new(StringArray::from(vec![Some("guard")])),
                    ],
                )
                .unwrap();
                let staged = stage_pk_merge(
                    base,
                    batch,
                    "id",
                    WhenMatched::UpdateAll,
                    WhenNotMatched::InsertAll,
                    match route {
                        Route::Indexed => None,
                        Route::Join => Some(false),
                    },
                )
                .await;
                assert_eq!(staged.stats.num_inserted_rows, 1, "{name}");
                assert_eq!(staged.stats.num_updated_rows, 0, "{name}");
                let filter = staged_inserted_rows_filter(&staged)
                    .unwrap_or_else(|| panic!("{name}: a staged insert must carry its key filter"));
                assert_eq!(filter.field_ids, vec![id_field_id], "{name}");
                assert_bloom_empty(filter, false, name);
                staged.transaction
            }
        };
        let committed_tx = stage(committed_route, committed_key, 10).await;
        let current_tx = stage(current_route, current_key, 11).await;
        CommitBuilder::new(base.clone())
            .with_max_retries(0)
            .execute(committed_tx)
            .await
            .unwrap_or_else(|error| panic!("{name}: first commit failed: {error}"));
        let current = CommitBuilder::new(base)
            .with_max_retries(0)
            .execute(current_tx)
            .await;
        if conflicts {
            assert!(
                matches!(&current, Err(lance::Error::RetryableCommitConflict { .. })),
                "{name}: two writers inserting the same key must conflict, got {current:?}"
            );
        } else {
            assert!(
                current.is_ok(),
                "{name}: disjoint inserted keys must both commit, got {current:?}"
            );
        }
    }
}

/// The planner prices an index lookup at one BTREE page of rows per key
/// (`BTREE_PAGE_ROWS`), which is Lance's default BTREE batch size.
#[test]
fn btree_page_rows_matches_lance_default_batch_size() {
    assert_eq!(
        omnigraph_planner::cost::BTREE_PAGE_ROWS,
        lance_index::scalar::btree::DEFAULT_BTREE_BATCH_SIZE,
        "Lance changed its BTREE page size; re-price `choose_keyed_merge_route`"
    );
}

/// The key-existence filter is a fixed 16 KiB split-block Bloom filter sized
/// for 8,192 keys (`BLOOM_FILTER_DEFAULT_NUMBER_OF_ITEMS`) whatever the batch.
/// A Bloom filter has no false negatives at any load, so conflict detection
/// stays complete above that size; only its false-positive rate, which makes
/// disjoint writers conflict, grows. This guard pins the completeness the
/// engine relies on above the sizing point, on both routes.
#[tokio::test]
async fn inserted_key_filter_has_no_false_negatives_above_its_sizing_point() {
    const KEYS: usize = 40_000;
    let dir = tempfile::tempdir().unwrap();
    let batch = |base: &Dataset, ids: Vec<String>| {
        let schema = Arc::new(Schema::from(base.schema()));
        let rows = ids.len();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(ids)),
                Arc::new(Int32Array::from(vec![1; rows])),
                Arc::new(StringArray::from(vec![Some("guard"); rows])),
            ],
        )
        .unwrap()
    };
    let ids = |prefix: &str| -> Vec<String> {
        (0..KEYS).map(|row| format!("{prefix}-{row:06}")).collect()
    };
    for (name, use_index) in [("indexed", None), ("join", Some(false))] {
        let uri = dir.path().join(format!("large_filter_{name}.lance"));
        let mut base = fresh_pk_dataset(uri.to_str().unwrap()).await;
        base.create_index_builder(&["id"], IndexType::BTree, &ScalarIndexParams::default())
            .replace(true)
            .await
            .unwrap();
        let base = Arc::new(base);
        let left = ids("left");
        let staged = stage_pk_merge(
            base.clone(),
            batch(&base, left.clone()),
            "id",
            WhenMatched::UpdateAll,
            WhenNotMatched::InsertAll,
            use_index,
        )
        .await;
        assert_eq!(staged.stats.num_inserted_rows, KEYS as u64, "{name}");
        let filter = staged_inserted_rows_filter(&staged).expect("filter");
        let present = filter
            .might_contain_columns(&[Arc::new(StringArray::from(left)) as _])
            .unwrap();
        assert!(
            present.iter().all(|hit| *hit),
            "{name}: a Bloom filter must report every inserted key at {KEYS} keys"
        );

        // Two large writers sharing exactly one key conflict.
        let mut right = ids("right");
        right[KEYS / 2] = "left-000007".to_string();
        let committed = staged.transaction;
        let current = stage_pk_merge(
            base.clone(),
            batch(&base, right),
            "id",
            WhenMatched::UpdateAll,
            WhenNotMatched::InsertAll,
            use_index,
        )
        .await
        .transaction;
        CommitBuilder::new(base.clone())
            .with_max_retries(0)
            .execute(committed)
            .await
            .unwrap();
        let outcome = CommitBuilder::new(base.clone())
            .with_max_retries(0)
            .execute(current)
            .await;
        assert!(
            matches!(&outcome, Err(lance::Error::RetryableCommitConflict { .. })),
            "{name}: one shared key among {KEYS} must still conflict, got {outcome:?}"
        );
    }
}

// --- Guard 20: camelCase @index equality routes to the scalar index (#283) ----
//
// The #283 read-pushdown fix builds the filter column with datafusion `ident()`
// (case-preserving) instead of `col()` (SQL identifier normalization, which
// lowercases an unquoted name). The correctness tests in literal_filters.rs /
// writes.rs prove the right rows come back, but a result-only assertion also
// passes on a full-scan fallback — exactly the gap testing.md warns about. This
// guard pins the *plan*: an equality on a camelCase BTREE column must compile to
// a `ScalarIndexQuery` under the fix's expr shape, and must NOT under the old
// `col()` shape (which lowercases `repoName` → a nonexistent `reponame`). A
// regression that breaks camelCase index routing — or a revert to `col()` —
// turns this red instead of silently degrading to a full scan.
#[tokio::test]
async fn camelcase_index_equality_routes_to_scalar_index() {
    use datafusion::physical_plan::displayable;
    use datafusion::prelude::{col, ident, lit};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("camelcase_index.lance");
    let uri = uri.to_str().unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("repoName", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["a", "b", "c", "d"])),
            Arc::new(StringArray::from(vec![
                "acme", "globex", "initech", "umbrella",
            ])),
        ],
    )
    .unwrap();
    let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
    let params = WriteParams {
        mode: WriteMode::Create,
        enable_stable_row_ids: true,
        data_storage_version: Some(LanceFileVersion::V2_2),
        ..Default::default()
    };
    let mut ds = Dataset::write(reader, uri, Some(params)).await.unwrap();
    ds.create_index_builder(
        &["repoName"],
        IndexType::BTree,
        &ScalarIndexParams::default(),
    )
    .replace(true)
    .await
    .unwrap();

    async fn plan_str(ds: &Dataset, filter: datafusion::prelude::Expr) -> lance::Result<String> {
        let mut scanner = ds.scan();
        scanner.filter_expr(filter);
        let plan = scanner.create_plan().await?;
        Ok(format!("{}", displayable(plan.as_ref()).indent(true)))
    }

    // The fix's shape: ident() preserves case → resolves `repoName` → index.
    let used = plan_str(&ds, ident("repoName").eq(lit("acme")))
        .await
        .expect("ident(\"repoName\") must plan against the case-preserved schema");
    assert!(
        used.contains("ScalarIndexQuery"),
        "camelCase @index equality must route to the scalar index (not full scan), got:\n{used}"
    );

    // The pre-fix shape: col() normalizes `repoName` → `reponame`, which does not
    // exist in the case-sensitive schema, so planning fails. This is precisely
    // why `col()` could never reach the index and surfaced the #283 runtime error
    // — it could not silently full-scan past the index either.
    let err = plan_str(&ds, col("repoName").eq(lit("acme"))).await;
    assert!(
        err.is_err(),
        "col() lowercases repoName→reponame against a case-sensitive schema; \
         planning must fail rather than resolve, confirming ident() is required \
         for camelCase index routing. got plan:\n{err:?}"
    );
}

// --- Guard: filtered scans tolerate merge_insert's overlapping row-id ranges
//     (lance#7444, fixed upstream by lance#7480 and shipped since Lance 9)
//     --------------------------------------------------------------------
//
// An update-style merge_insert over a fragment that was itself merge-written
// reuses the updated rows' stable row ids in its rewritten fragments (row-id
// lineage spec: updates preserve `_rowid`) while the superseded fragment keeps
// its full id sequence plus a deletion vector — legal, overlapping
// cross-fragment id ranges. A later delete leaves the overlap sparsely tiled;
// unpatched lance-table 7.0.0's `RowIdIndex::new` asserted dense tiling and
// failed any filtered read that builds the id→address map: "Wrong range"
// debug assert, "all columns in a record batch must have the same length" (or
// a silently-wrong batch) in release. Faithful transcription of lance#7444's
// minimal repro: merge-seed → merge-update → delete → filter + with_row_id.
// This guard turns red if a future Lance bump regresses the upstream fix.
// It also pins that the merge-update keeps the updated row's stable row id:
// a Blob write reads that id back from its own detached commit to form the
// ETag a later read at the published snapshot returns (ADR 0033).
#[tokio::test]
async fn filtered_scan_tolerates_merge_update_row_id_overlap() {
    use futures::TryStreamExt;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("slug", DataType::Utf8, false),
        Field::new("title", DataType::Utf8, false),
    ]));
    let mk_batch = |slugs: Vec<String>, titles: Vec<String>| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(slugs)) as arrow_array::ArrayRef,
                Arc::new(StringArray::from(titles)) as arrow_array::ArrayRef,
            ],
        )
        .unwrap()
    };

    // Empty dataset WITH stable row ids; both data writes are merge_inserts
    // (merge-on-merge is lance#7444's trigger qualifier — a plain
    // Dataset::write seed does not reproduce).
    let empty = mk_batch(Vec::new(), Vec::new());
    let reader = RecordBatchIterator::new(vec![Ok(empty)], schema.clone());
    let params = WriteParams {
        mode: WriteMode::Create,
        enable_stable_row_ids: true,
        data_storage_version: Some(LanceFileVersion::V2_2),
        ..Default::default()
    };
    let ds = Dataset::write(reader, uri, Some(params)).await.unwrap();

    let merge = |ds: Dataset, batch: RecordBatch, schema: Arc<Schema>| async move {
        let job = MergeInsertBuilder::try_new(Arc::new(ds), vec!["slug".to_string()])
            .unwrap()
            .when_matched(WhenMatched::UpdateAll)
            .when_not_matched(WhenNotMatched::InsertAll)
            .try_build()
            .unwrap();
        let source = RecordBatchIterator::new(vec![Ok(batch)], schema);
        let (ds, _stats) = job.execute_reader(source).await.unwrap();
        (*ds).clone()
    };

    // Merge #1 seeds 40 rows; merge #2 rewrites 15 of them (keeping their
    // stable ids — the overlap with the merge-written seed fragment).
    let seed = mk_batch(
        (1..=40).map(|i| format!("t{i}")).collect(),
        (1..=40).map(|i| format!("r{i}")).collect(),
    );
    let ds = merge(ds, seed, schema.clone()).await;
    let row_id_of = |ds: Dataset, slug: &'static str| async move {
        let mut scan = ds.scan();
        scan.with_row_id();
        scan.filter(&format!("slug = '{slug}'")).unwrap();
        let batch = scan.try_into_batch().await.unwrap();
        assert_eq!(batch.num_rows(), 1, "{slug}");
        batch
            .column_by_name(ROW_ID)
            .unwrap()
            .as_primitive::<arrow_array::types::UInt64Type>()
            .value(0)
    };
    let seeded_row_id = row_id_of(ds.clone(), "t3").await;
    let updates = mk_batch(
        (1..=15).map(|i| format!("t{i}")).collect(),
        (1..=15).map(|i| format!("e{i}")).collect(),
    );
    let ds = Arc::new(merge(ds, updates, schema.clone()).await);
    assert_eq!(
        row_id_of((*ds).clone(), "t3").await,
        seeded_row_id,
        "a whole-row merge-update keeps the updated row's stable row id"
    );

    // The delete's deletion vector makes the overlapping id region sparse.
    let staged = lance::dataset::DeleteBuilder::new(ds.clone(), "slug = 't20'")
        .execute_uncommitted()
        .await
        .unwrap();
    assert_eq!(staged.num_deleted_rows, 1, "expected exactly t20 deleted");
    let ds = CommitBuilder::new(ds)
        .execute(staged.transaction)
        .await
        .unwrap();

    // filter + with_row_id forces the RowIdIndex build (a full scan does
    // not). On the broken index this errors/panics; on the fixed one every
    // live id resolves.
    for (slug, expected) in [("t3", 1usize), ("t20", 0usize)] {
        let mut scan = ds.scan();
        scan.with_row_id();
        scan.filter(&format!("slug = '{slug}'")).unwrap();
        let batches: Vec<RecordBatch> = scan
            .try_into_stream()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, expected, "filtered read for {slug}");
    }
}

// --- Guard: merge-insert refuses an external Blob reference outside the bases ---
//
// Lance 13 validates source-provided Blob references against the dataset's
// registered external bases before writing. Its writer permits references
// already carried from target columns, but a source supplying an outside URI
// still refuses. The engine reads supplied references and stores managed bytes,
// or refuses them under a denying policy (ADR 0033). When this goes red,
// reconsider the supplied-reference restriction.
#[tokio::test]
async fn merge_insert_refuses_an_external_blob_outside_the_dataset_bases() {
    let dir = tempfile::tempdir().unwrap();
    let external_path = dir.path().join("outside.bin");
    std::fs::write(&external_path, b"outside the dataset").unwrap();
    let external_uri = url::Url::from_file_path(&external_path)
        .unwrap()
        .to_string();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        lance::blob::blob_field("content", true),
    ]));
    let row = |content: arrow_array::ArrayRef| {
        RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec!["a"])), content],
        )
        .unwrap()
    };
    let mut managed = BlobArrayBuilder::new(1);
    managed.push_bytes(b"managed").unwrap();
    let ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(row(managed.finish().unwrap()))], schema.clone()),
        dir.path().join("table.lance").to_str().unwrap(),
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: true,
            data_storage_version: Some(LanceFileVersion::V2_2),
            ..Default::default()
        }),
    )
    .await
    .unwrap();

    let mut external = BlobArrayBuilder::new(1);
    external.push_uri(external_uri.as_str()).unwrap();
    let job = MergeInsertBuilder::try_new(Arc::new(ds), vec!["id".to_string()])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::InsertAll)
        .try_build()
        .unwrap();
    let error = job
        .execute_reader(RecordBatchIterator::new(
            vec![Ok(row(external.finish().unwrap()))],
            schema.clone(),
        ))
        .await
        .expect_err("merge-insert must refuse a reference outside the dataset's bases");
    assert!(
        error
            .to_string()
            .contains("is outside registered external bases"),
        "{error}"
    );
}

// --- Guard 21: starts_with routes to the BTREE (LikePrefix) and stays literal --
//
// The .gq `starts_with` predicate lowers to the DataFusion `starts_with`
// scalar function pushed via `Scanner::filter_expr`. Lance's scalar-index
// expression parser rewrites it to `SargableQuery::LikePrefix`, answered
// exactly by a covering BTREE (range [prefix, next_prefix), unicode-safe
// successor, no recheck). Two load-bearing behaviors are pinned:
//
//   1. The plan uses the scalar index (a result-only assertion would also
//      pass on a silent full-scan fallback).
//   2. The prefix is treated LITERALLY: `_`/`%` in the needle are plain
//      bytes, never LIKE metacharacters ("a_b" must not match "axb").
#[tokio::test]
async fn starts_with_filter_routes_to_btree_and_is_literal() {
    use datafusion::functions::expr_fn::starts_with;
    use datafusion::physical_plan::displayable;
    use datafusion::prelude::{ident, lit};
    use futures::TryStreamExt;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("guard21.lance");
    let uri = uri.to_str().unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["1", "2", "3", "4", "5"])),
            Arc::new(StringArray::from(vec![
                Some("alice"),
                Some("alps"),
                Some("a_b"),
                Some("axb"),
                None,
            ])),
        ],
    )
    .unwrap();
    let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
    let params = WriteParams {
        mode: WriteMode::Create,
        enable_stable_row_ids: true,
        data_storage_version: Some(LanceFileVersion::V2_2),
        ..Default::default()
    };
    let mut ds = Dataset::write(reader, uri, Some(params)).await.unwrap();
    ds.create_index_builder(&["name"], IndexType::BTree, &ScalarIndexParams::default())
        .replace(true)
        .await
        .unwrap();

    async fn ids_for(ds: &Dataset, filter: datafusion::prelude::Expr) -> Vec<String> {
        let mut scanner = ds.scan();
        scanner.filter_expr(filter);
        let batches: Vec<RecordBatch> = scanner
            .try_into_stream()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let mut ids: Vec<String> = Vec::new();
        for b in &batches {
            let col = b
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for i in 0..col.len() {
                ids.push(col.value(i).to_string());
            }
        }
        ids.sort();
        ids
    }

    // Plan shape: the starts_with function expr must reach the scalar index.
    let mut scanner = ds.scan();
    scanner.filter_expr(starts_with(ident("name"), lit("al")));
    let plan = scanner.create_plan().await.unwrap();
    let plan_str = format!("{}", displayable(plan.as_ref()).indent(true));
    assert!(
        plan_str.contains("ScalarIndexQuery"),
        "starts_with on a BTREE'd column must plan a scalar-index probe \
         (LikePrefix); a red here means the Lance expression parser no longer \
         maps the DataFusion `starts_with` function. plan:\n{plan_str}"
    );

    // Exact prefix semantics, NULL excluded.
    assert_eq!(
        ids_for(&ds, starts_with(ident("name"), lit("al"))).await,
        vec!["1", "2"],
        "prefix 'al' must match alice+alps only (never the NULL row)"
    );
    // Literal treatment of LIKE metacharacters: 'a_' matches only 'a_b'.
    assert_eq!(
        ids_for(&ds, starts_with(ident("name"), lit("a_"))).await,
        vec!["3"],
        "starts_with must treat '_' as a literal byte, not a LIKE wildcard \
         ('a_' must not match 'axb')"
    );
}

// --- Guard 22: contains routes to an NGRAM index and rechecks to exact results --
//
// The .gq String `contains` predicate lowers to the DataFusion `contains`
// scalar function. With an NGRAM index on the column, Lance's expression
// parser maps it to `TextQuery::StringContains` — an inexact (AtMost)
// trigram-intersection probe followed by an automatic recheck, so final
// results are exact. Pins: NGram index creation through the same
// `create_index_builder` surface the engine uses, the plan probing the
// index, exact substring semantics across token boundaries, and the
// below-trigram-width needle (< 3 chars) degrading to a correct recheck-all
// rather than an error or a wrong result.
#[tokio::test]
async fn contains_filter_routes_to_ngram_index_and_rechecks_exactly() {
    use datafusion::functions::expr_fn::contains;
    use datafusion::physical_plan::displayable;
    use datafusion::prelude::{ident, lit};
    use futures::TryStreamExt;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("guard22.lance");
    let uri = uri.to_str().unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("text", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["1", "2", "3", "4"])),
            Arc::new(StringArray::from(vec![
                Some("this ramen recipe simmers"),
                Some("the beta ray shines"),
                Some("nothing here"),
                None,
            ])),
        ],
    )
    .unwrap();
    let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
    let params = WriteParams {
        mode: WriteMode::Create,
        enable_stable_row_ids: true,
        data_storage_version: Some(LanceFileVersion::V2_2),
        ..Default::default()
    };
    let mut ds = Dataset::write(reader, uri, Some(params)).await.unwrap();
    ds.create_index_builder(&["text"], IndexType::NGram, &ScalarIndexParams::default())
        .replace(true)
        .await
        .unwrap();

    async fn ids_for(ds: &Dataset, filter: datafusion::prelude::Expr) -> Vec<String> {
        let mut scanner = ds.scan();
        scanner.filter_expr(filter);
        let batches: Vec<RecordBatch> = scanner
            .try_into_stream()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let mut ids: Vec<String> = Vec::new();
        for b in &batches {
            let col = b
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for i in 0..col.len() {
                ids.push(col.value(i).to_string());
            }
        }
        ids.sort();
        ids
    }

    // Plan shape: the contains function expr must reach the NGRAM index.
    let mut scanner = ds.scan();
    scanner.filter_expr(contains(ident("text"), lit("ramen")));
    let plan = scanner.create_plan().await.unwrap();
    let plan_str = format!("{}", displayable(plan.as_ref()).indent(true));
    assert!(
        plan_str.contains("ScalarIndexQuery"),
        "contains on an NGRAM'd column must plan a scalar-index probe \
         (StringContains); a red here means the Lance expression parser no \
         longer maps the DataFusion `contains` function. plan:\n{plan_str}"
    );

    // Exact substring semantics (recheck applied), NULL excluded.
    assert_eq!(
        ids_for(&ds, contains(ident("text"), lit("ramen"))).await,
        vec!["1"]
    );
    // Substring crossing a token boundary — substring, not FTS token match.
    assert_eq!(
        ids_for(&ds, contains(ident("text"), lit("ta ray"))).await,
        vec!["2"]
    );
    // Lance 11 fixes lance-format/lance#7841 by leaving below-trigram-width
    // needles on the full-scan path. They must return every exact match,
    // excluding both a nonmatching row and NULL, rather than interpreting
    // the index's empty lower bound as an empty answer.
    let short_filter = contains(ident("text"), lit("ra"));
    let mut scanner = ds.scan();
    scanner.filter_expr(short_filter.clone());
    let plan = scanner.create_plan().await.unwrap();
    let plan_str = format!("{}", displayable(plan.as_ref()).indent(true));
    assert!(
        !plan_str.contains("ScalarIndexQuery"),
        "below-trigram-width contains must fall back to a full scan. plan:\n{plan_str}"
    );
    assert_eq!(
        ids_for(&ds, short_filter).await,
        vec!["1", "2"],
        "sub-trigram contains must preserve exact substring semantics"
    );
}

// --- Guard 23: index kinds get distinct default names; replacement is by name --
//
// Lance 13 derives `{column}_idx`, then `_2`, `_3`, ... when an existing name
// belongs to another field or index kind. A same-kind rebuild reuses its
// default name, and `.replace(true)` still removes indexes BY NAME. The
// engine retains explicit companion names: independent uncommitted builders
// against one pinned dataset cannot see each other's new names. Pin exact
// sequential naming and replacement without changing that staging policy.
#[tokio::test]
async fn index_default_names_distinguish_kinds_and_replacement_is_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("guard23.lance");
    let uri = uri.to_str().unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("text", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["1", "2"])),
            Arc::new(StringArray::from(vec!["hello world", "beta ray"])),
        ],
    )
    .unwrap();
    let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
    let params = WriteParams {
        mode: WriteMode::Create,
        enable_stable_row_ids: true,
        data_storage_version: Some(LanceFileVersion::V2_2),
        ..Default::default()
    };
    let mut ds = Dataset::write(reader, uri, Some(params)).await.unwrap();

    fn type_urls(indices: &[lance_table::format::IndexMetadata]) -> Vec<String> {
        let mut v: Vec<String> = indices
            .iter()
            .filter_map(|m| m.index_details.as_ref().map(|d| d.type_url.clone()))
            .collect();
        v.sort();
        v.dedup();
        v
    }

    fn index_names(indices: &[lance_table::format::IndexMetadata]) -> Vec<&str> {
        let mut names: Vec<&str> = indices.iter().map(|m| m.name.as_str()).collect();
        names.sort();
        names
    }

    // Baseline: an unnamed FTS build lands under the default `text_idx` name.
    ds.create_index_builder(
        &["text"],
        IndexType::Inverted,
        &lance_index::scalar::InvertedIndexParams::default(),
    )
    .replace(true)
    .await
    .unwrap();
    let after_fts = ds.load_indices().await.unwrap();
    assert_eq!(after_fts.len(), 1);
    assert_eq!(after_fts[0].name, "text_idx");

    // A different kind gets a distinct default name without replacing FTS.
    ds.create_index_builder(&["text"], IndexType::BTree, &ScalarIndexParams::default())
        .replace(true)
        .await
        .unwrap();
    ds.checkout_latest().await.unwrap();
    let after_unnamed = ds.load_indices().await.unwrap();
    assert_eq!(index_names(&after_unnamed), vec!["text_idx", "text_idx_2"]);
    assert_eq!(type_urls(&after_unnamed).len(), 2);
    assert_eq!(
        after_unnamed
            .iter()
            .find(|m| m.name == "text_idx")
            .unwrap()
            .uuid,
        after_fts[0].uuid,
        "the unnamed BTREE must preserve the existing FTS artifact"
    );
    let unnamed_btree_uuid = after_unnamed
        .iter()
        .find(|m| m.name == "text_idx_2")
        .unwrap()
        .uuid;

    // Rebuilding the same kind reuses its default name and replaces only FTS.
    ds.create_index_builder(
        &["text"],
        IndexType::Inverted,
        &lance_index::scalar::InvertedIndexParams::default(),
    )
    .replace(true)
    .await
    .unwrap();
    let after_rebuild = ds.load_indices().await.unwrap();
    assert_eq!(index_names(&after_rebuild), vec!["text_idx", "text_idx_2"]);
    let rebuilt_fts_uuid = after_rebuild
        .iter()
        .find(|m| m.name == "text_idx")
        .unwrap()
        .uuid;
    assert_ne!(rebuilt_fts_uuid, after_fts[0].uuid);
    assert_eq!(
        after_rebuild
            .iter()
            .find(|m| m.name == "text_idx_2")
            .unwrap()
            .uuid,
        unnamed_btree_uuid,
        "rebuilding FTS must preserve the other kind's artifact"
    );

    // An explicitly distinct name also coexists, including with another
    // index of the same kind; replacement is by name, not column or kind.
    ds.create_index_builder(&["text"], IndexType::BTree, &ScalarIndexParams::default())
        .name("text_btree_idx".to_string())
        .replace(true)
        .await
        .unwrap();
    ds.checkout_latest().await.unwrap();
    let after_named = ds.load_indices().await.unwrap();
    assert_eq!(
        index_names(&after_named),
        vec!["text_btree_idx", "text_idx", "text_idx_2"],
        "distinctly-named indexes of different types must coexist on one column"
    );
    for (name, expected_uuid) in [
        ("text_idx", rebuilt_fts_uuid),
        ("text_idx_2", unnamed_btree_uuid),
    ] {
        assert_eq!(
            after_named.iter().find(|m| m.name == name).unwrap().uuid,
            expected_uuid,
            "the explicitly named BTREE must preserve '{name}'"
        );
    }
    assert_eq!(
        type_urls(&after_named).len(),
        2,
        "expected two distinct index types on the column, got {:?}",
        type_urls(&after_named)
    );
}

/// GQT cannot inspect native index base IDs or bypass the engine adapter.
#[tokio::test]
async fn stock_lance_nested_clone_preserves_inherited_index_base_issue_7840() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("nested-index.lance");
    let uri = uri.to_str().unwrap();
    let mut root = fresh_dataset(uri).await;
    root.create_index_builder(&["value"], IndexType::BTree, &ScalarIndexParams::default())
        .replace(true)
        .await
        .unwrap();
    let version = root.version().version;
    let mut first = root.create_branch("first", version, None).await.unwrap();
    let inherited = first.load_indices().await.unwrap()[0].clone();
    let version = first.version().version;
    let second = first.create_branch("second", version, None).await.unwrap();
    let preserved = second.load_indices().await.unwrap()[0].clone();
    assert_eq!(preserved, inherited);
    assert_eq!(
        second.manifest().base_paths[&preserved.base_id.unwrap()].path,
        root.uri()
    );
    // A fresh session must resolve the inherited index's original base from
    // persisted metadata, without either clone's cached index handle.
    let cold = DatasetBuilder::from_uri(uri)
        .with_branch("second", Some(second.version().version))
        .with_session(Arc::new(Session::default()))
        .load()
        .await
        .unwrap();
    let mut scanner = cold.scan();
    scanner.filter("value = 1").unwrap();
    assert!(
        scanner
            .explain_plan(true)
            .await
            .unwrap()
            .contains("ScalarIndexQuery")
    );
    let batch = scanner.try_into_batch().await.unwrap();
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch["id"].as_string::<i32>().value(0), "alice");
    assert_eq!(
        batch["value"]
            .as_primitive::<arrow_array::types::Int32Type>()
            .value(0),
        1
    );
}

fn segment_guard_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("text", DataType::Utf8, false),
        Field::new("status", DataType::Utf8, false),
    ]))
}

fn segment_guard_batch(rows: &[(&str, &str, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        segment_guard_schema(),
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|row| row.0).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|row| row.1).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|row| row.2).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

async fn segment_guard_write(uri: &str, rows: &[(&str, &str, &str)], mode: WriteMode) -> Dataset {
    let batches = if rows.is_empty() {
        Vec::new()
    } else {
        vec![Ok(segment_guard_batch(rows))]
    };
    Dataset::write(
        RecordBatchIterator::new(batches, segment_guard_schema()),
        uri,
        Some(WriteParams {
            mode,
            enable_stable_row_ids: true,
            data_storage_version: Some(LanceFileVersion::V2_2),
            ..Default::default()
        }),
    )
    .await
    .unwrap()
}

/// Every row a full-text search returns, by id, with its score's bits; a row
/// returned twice is listed twice.
async fn segment_guard_search(ds: &Dataset, query: &str) -> Vec<(String, u32)> {
    let mut scanner = ds.scan();
    scanner.project(&["id", "_score"]).unwrap();
    scanner
        .full_text_search(
            FullTextSearchQuery::new(query.to_string())
                .with_column("text".to_string())
                .unwrap(),
        )
        .unwrap();
    let batch = scanner.try_into_batch().await.unwrap();
    let ids = batch.column_by_name("id").unwrap().as_string::<i32>();
    let scores = batch
        .column_by_name("_score")
        .unwrap()
        .as_primitive::<arrow_array::types::Float32Type>();
    let mut rows: Vec<_> = (0..batch.num_rows())
        .map(|row| (ids.value(row).to_string(), scores.value(row).to_bits()))
        .collect();
    rows.sort();
    rows
}

async fn segment_guard_filter(ds: &Dataset, filter: &str) -> Vec<String> {
    let mut scanner = ds.scan();
    scanner.project(&["id"]).unwrap();
    scanner.filter(filter).unwrap();
    let batch = scanner.try_into_batch().await.unwrap();
    let ids = batch.column_by_name("id").unwrap().as_string::<i32>();
    let mut rows: Vec<_> = (0..batch.num_rows())
        .map(|row| ids.value(row).to_string())
        .collect();
    rows.sort();
    rows
}

fn segment_guard_ids(rows: &[(String, u32)]) -> Vec<&str> {
    rows.iter().map(|(id, _)| id.as_str()).collect()
}

/// An inverted index with no trained rows — built over an empty table, or
/// with `train(false)` over a populated one — has an empty fragment bitmap
/// and no postings, yet Lance matches every row it does not cover with that
/// index's tokenizer: the rows and BM25 scores equal a full build's. With no
/// segment at all, Lance's flat path tokenizes with a bare `SimpleTokenizer`
/// (no lowercasing, no stemming) and answers differently. Declaring a
/// full-text index's analyzer with an untrained segment, before its postings
/// are built, rests on this. If it goes red, an untrained segment no longer
/// carries the analyzer to uncovered rows.
#[tokio::test]
async fn fts_untrained_segment_applies_its_analyzer_to_rows_it_does_not_cover() {
    let dir = tempfile::tempdir().unwrap();
    let path = |name: &str| dir.path().join(name).to_str().unwrap().to_string();
    let rows = [
        ("e1", "Deep Learning", "open"),
        ("e2", "deep dive", "open"),
        ("e3", "Diving deeper into graphs", "open"),
        ("e4", "not once seen", "open"),
    ];
    let params = InvertedIndexParams::default();

    let no_segment = segment_guard_write(&path("none.lance"), &rows, WriteMode::Create).await;

    let mut full = segment_guard_write(&path("full.lance"), &rows, WriteMode::Create).await;
    full.create_index(&["text"], IndexType::Inverted, None, &params, true)
        .await
        .unwrap();

    let mut empty_first = segment_guard_write(&path("empty.lance"), &[], WriteMode::Create).await;
    empty_first
        .create_index(&["text"], IndexType::Inverted, None, &params, true)
        .await
        .unwrap();
    let empty_first = segment_guard_write(&path("empty.lance"), &rows, WriteMode::Append).await;

    let mut untrained =
        segment_guard_write(&path("untrained.lance"), &rows, WriteMode::Create).await;
    untrained
        .create_index_builder(&["text"], IndexType::Inverted, &params)
        .train(false)
        .await
        .unwrap();

    for ds in [&empty_first, &untrained] {
        let segments = ds.load_indices().await.unwrap();
        let segment = segments
            .iter()
            .find(|index| {
                index
                    .fields
                    .contains(&ds.schema().field("text").unwrap().id)
            })
            .expect("the untrained full-text segment is published");
        assert!(
            segment.fragment_bitmap.as_ref().unwrap().is_empty(),
            "an untrained segment covers no fragment, so every row is scanned flat"
        );
    }
    for query in ["deep", "Deep", "dive", "not"] {
        let built = segment_guard_search(&full, query).await;
        assert_eq!(
            segment_guard_search(&empty_first, query).await,
            built,
            "{query}"
        );
        assert_eq!(
            segment_guard_search(&untrained, query).await,
            built,
            "{query}"
        );
    }
    assert_eq!(
        segment_guard_ids(&segment_guard_search(&full, "not").await),
        ["e4"],
        "the certified default English analyzer keeps negation"
    );
    assert_eq!(
        segment_guard_ids(&segment_guard_search(&full, "deep").await),
        ["e1", "e2"]
    );
    assert_eq!(
        segment_guard_ids(&segment_guard_search(&no_segment, "deep").await),
        ["e2"],
        "without a segment the flat path is case-sensitive, so this guard tells \
         a segment's analyzer from the bare tokenizer"
    );
}

/// An update moves a stable row id to a new fragment. An older index segment
/// must neither match its obsolete value nor duplicate a match from the new one.
#[tokio::test]
async fn index_delta_segments_mask_obsolete_entries_of_an_updated_row() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("stale.lance");
    let uri = uri.to_str().unwrap();
    let mut ds = segment_guard_write(
        uri,
        &[
            ("a1", "graph engines", "open"),
            ("a2", "graph search", "open"),
            ("a3", "relational databases", "done"),
        ],
        WriteMode::Create,
    )
    .await;
    ds.create_index(
        &["text"],
        IndexType::Inverted,
        Some("text_fts".into()),
        &InvertedIndexParams::default(),
        true,
    )
    .await
    .unwrap();
    ds.create_index(
        &["status"],
        IndexType::BTree,
        Some("status_btree".into()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .unwrap();
    let staged = stage_pk_merge(
        Arc::new(ds.clone()),
        segment_guard_batch(&[("a1", "omega engines", "done")]),
        "id",
        WhenMatched::UpdateAll,
        WhenNotMatched::DoNothing,
        None,
    )
    .await;
    let mut ds = CommitBuilder::new(Arc::new(ds))
        .execute(staged.transaction)
        .await
        .unwrap();

    // One segment per index: the updated row's new fragment is unindexed and
    // the old entry is masked.
    assert_eq!(
        segment_guard_ids(&segment_guard_search(&ds, "graph").await),
        ["a2"]
    );
    assert_eq!(segment_guard_filter(&ds, "status = 'open'").await, ["a2"]);

    ds.optimize_indices(&OptimizeOptions::append())
        .await
        .unwrap();
    let segments = ds.load_indices().await.unwrap();
    for name in ["text_fts", "status_btree"] {
        assert_eq!(
            segments.iter().filter(|index| index.name == name).count(),
            2,
            "append-mode optimize leaves a delta segment for {name}"
        );
    }
    assert_eq!(
        segment_guard_ids(&segment_guard_search(&ds, "graph").await),
        ["a2"]
    );
    assert_eq!(
        segment_guard_ids(&segment_guard_search(&ds, "engines").await),
        ["a1"]
    );
    assert_eq!(
        segment_guard_ids(&segment_guard_search(&ds, "omega").await),
        ["a1"]
    );
    assert_eq!(segment_guard_filter(&ds, "status = 'open'").await, ["a2"]);
    assert_eq!(
        segment_guard_filter(&ds, "status = 'done'").await,
        ["a1", "a3"]
    );
}

/// A branch ref read racing `replace_metadata` on the same ref must succeed:
/// the ref is never deleted, so any error is a torn read (Lance 15 reads refs
/// as `head` then `get_range`, and a rewrite between the two calls yields a prefix).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "hunt: Lance reads ref size and bytes separately; run when auditing the one-get ref read fence"]
async fn branch_ref_read_survives_concurrent_metadata_rewrite() {
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let uri = format!("memory:///guard-ref-rewrite-{unique}.lance");
    let mut ds = fresh_dataset(&uri).await;
    let base = ds.version().version;
    ds.create_branch("feature", base, None).await.unwrap();
    let ds = Arc::new(ds);
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));

    let writer = {
        let ds = ds.clone();
        let stop = stop.clone();
        tokio::spawn(async move {
            for round in 0..20_000usize {
                let metadata: HashMap<String, String> = [(
                    "omnigraph.retired_manifest_branch".to_string(),
                    "x".repeat(round % 97),
                )]
                .into_iter()
                .collect();
                ds.branches()
                    .replace_metadata("feature", metadata)
                    .await
                    .unwrap();
            }
            stop.store(true, std::sync::atomic::Ordering::SeqCst);
        })
    };
    let readers: Vec<_> = (0..3)
        .map(|_| {
            let ds = ds.clone();
            let stop = stop.clone();
            tokio::spawn(async move {
                let mut reads = 0usize;
                let mut failures = Vec::new();
                while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                    reads += 1;
                    if let Err(error) = ds.branches().get("feature").await {
                        failures.push(error.to_string());
                    }
                }
                (reads, failures)
            })
        })
        .collect();
    writer.await.unwrap();
    let mut total_reads = 0usize;
    let mut failures = Vec::new();
    for reader in readers {
        let (reads, mut errors) = reader.await.unwrap();
        total_reads += reads;
        failures.append(&mut errors);
    }
    assert!(total_reads > 100, "readers barely ran: {total_reads} reads");
    assert!(
        failures.is_empty(),
        "{} of {total_reads} branch ref reads failed under a concurrent metadata rewrite \
         (the ref is never deleted, so every error is a failure); first: {}",
        failures.len(),
        failures[0]
    );
}

// ── ADR 0067: detached table commits ──
//
// These fences pin the four Lance behaviours ADR 0067 depends on: a stale
// linear commit rebases over a moved HEAD even at zero retries (why the
// design stages detached); a detached commit from a pinned base ignores the
// HEAD, never moves it, chains, and needs a retry budget; replaying a
// recorded transaction linearly produces an identical twin, and every
// manifest names its transaction file `{read_version}-{uuid}.txn`, which is
// how the engine reads a version's transaction identity without a second
// request; and a replay over its own twin is refused only for the
// transaction kinds whose conflict rules see the twin, which decides what
// may be staged as its own detached commit. A Lance bump that changes any
// of them is a design review, not a test to weaken.

fn rfc0067_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("value", DataType::Int32, false),
    ]))
}

fn rfc0067_batch(ids: &[&str]) -> RecordBatch {
    let values: Vec<i32> = (0..ids.len() as i32).collect();
    RecordBatch::try_new(
        rfc0067_schema(),
        vec![
            Arc::new(StringArray::from(ids.to_vec())),
            Arc::new(Int32Array::from(values)),
        ],
    )
    .unwrap()
}

async fn rfc0067_create(uri: &str) -> Dataset {
    let reader = RecordBatchIterator::new(vec![Ok(rfc0067_batch(&["a1", "a2"]))], rfc0067_schema());
    Dataset::write(
        reader,
        uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: true,
            data_storage_version: Some(LanceFileVersion::V2_2),
            enable_v2_manifest_paths: true,
            ..Default::default()
        }),
    )
    .await
    .unwrap()
}

async fn rfc0067_append(ds: Dataset, ids: &[&str]) -> Dataset {
    InsertBuilder::new(Arc::new(ds))
        .with_params(&WriteParams {
            mode: WriteMode::Append,
            ..Default::default()
        })
        .execute(vec![rfc0067_batch(ids)])
        .await
        .unwrap()
}

async fn rfc0067_staged_append(base: &Dataset, ids: &[&str]) -> Transaction {
    InsertBuilder::new(Arc::new(base.clone()))
        .with_params(&WriteParams {
            mode: WriteMode::Append,
            ..Default::default()
        })
        .execute_uncommitted(vec![rfc0067_batch(ids)])
        .await
        .unwrap()
}

async fn rfc0067_pinned(uri: &str, version: u64) -> Dataset {
    DatasetBuilder::from_uri(uri)
        .with_version(version)
        .load()
        .await
        .unwrap()
}

async fn rfc0067_head(uri: &str) -> Dataset {
    DatasetBuilder::from_uri(uri).load().await.unwrap()
}

async fn rfc0067_ids(ds: &Dataset) -> Vec<String> {
    let mut scanner = ds.scan();
    scanner.project(&["id"]).unwrap();
    let batches: Vec<RecordBatch> = scanner
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut out = Vec::new();
    for batch in batches {
        out.extend(
            batch
                .column(0)
                .as_string::<i32>()
                .iter()
                .map(|v| v.unwrap().to_string()),
        );
    }
    out.sort();
    out
}

async fn rfc0067_stamps(ds: &Dataset) -> Vec<(String, u64)> {
    let mut scanner = ds.scan();
    scanner
        .project(&["id", ROW_LAST_UPDATED_AT_VERSION])
        .unwrap();
    let batches: Vec<RecordBatch> = scanner
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut out = Vec::new();
    for batch in batches {
        let ids = batch.column(0).as_string::<i32>();
        let versions = batch
            .column(1)
            .as_primitive::<arrow_array::types::UInt64Type>();
        for row in 0..batch.num_rows() {
            out.push((ids.value(row).to_string(), versions.value(row)));
        }
    }
    out.sort();
    out
}

/// A linear commit with no retry budget and no auto-cleanup, the shape the
/// RFC uses for promotion.
fn rfc0067_linear(ds: Dataset) -> CommitBuilder<'static> {
    CommitBuilder::new(Arc::new(ds))
        .with_max_retries(0)
        .with_skip_auto_cleanup(true)
}

/// ADR 0067: a linear commit staged from a pinned base is not
/// private. With the table's HEAD one ahead of the pin and zero retries,
/// Lance rebases the commit onto the moved HEAD and carries the foreign rows
/// along. This is the behaviour the recovery sidecar exists to undo.
#[tokio::test]
async fn rfc_0067_stale_linear_commit_rebases_over_a_moved_head_at_zero_retries() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("t.lance");
    let uri = uri.to_str().unwrap();
    let v1 = rfc0067_create(uri).await;
    let v2 = rfc0067_append(v1, &["orphan"]).await;
    assert_eq!(v2.version().version, 2);
    let base = rfc0067_pinned(uri, 1).await;
    let transaction = rfc0067_staged_append(&base, &["c1"]).await;
    assert_eq!(transaction.read_version, 1);
    let committed = rfc0067_linear(base).execute(transaction).await.unwrap();
    assert_eq!(committed.version().version, 3, "rebased past the orphan");
    assert_eq!(
        rfc0067_ids(&committed).await,
        vec!["a1", "a2", "c1", "orphan"],
        "the orphan's rows are carried into the new version"
    );
}

/// ADR 0067: a detached commit from a pinned base ignores a moved
/// HEAD, never moves it, is absent from the linear listing, is readable by
/// id, chains from another detached version, and refuses a zero retry
/// budget (the commit loop never runs).
#[tokio::test]
async fn rfc_0067_detached_commit_from_a_pin_is_private_chains_and_needs_a_retry() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("t.lance");
    let uri = uri.to_str().unwrap();
    let v1 = rfc0067_create(uri).await;
    let _v2 = rfc0067_append(v1, &["orphan"]).await;
    let base = rfc0067_pinned(uri, 1).await;
    let transaction = rfc0067_staged_append(&base, &["c1"]).await;

    let zero_retry = CommitBuilder::new(Arc::new(base.clone()))
        .with_detached(true)
        .with_max_retries(0)
        .with_skip_auto_cleanup(true)
        .execute(transaction.clone())
        .await;
    assert!(zero_retry.is_err(), "detached commits need a retry budget");

    let d1 = CommitBuilder::new(Arc::new(base))
        .with_detached(true)
        .with_skip_auto_cleanup(true)
        .execute(transaction)
        .await
        .unwrap();
    let d1_version = d1.version().version;
    assert!(lance_table::format::is_detached_version(d1_version));
    assert_eq!(
        rfc0067_ids(&d1).await,
        vec!["a1", "a2", "c1"],
        "orphan excluded"
    );

    let root = rfc0067_head(uri).await;
    assert_eq!(root.latest_version_id().await.unwrap(), 2, "HEAD unmoved");
    let linear: Vec<u64> = root
        .version_refs()
        .await
        .unwrap()
        .into_iter()
        .map(|v| v.version)
        .collect();
    assert_eq!(linear, vec![1, 2], "detached versions are not listed");

    let reopened = rfc0067_pinned(uri, d1_version).await;
    let chained = rfc0067_staged_append(&reopened, &["d1"]).await;
    assert_eq!(
        chained.read_version, d1_version,
        "a chained commit records its detached base"
    );
    let d2 = CommitBuilder::new(Arc::new(reopened))
        .with_detached(true)
        .with_skip_auto_cleanup(true)
        .execute(chained)
        .await
        .unwrap();
    assert!(lance_table::format::is_detached_version(
        d2.version().version
    ));
    assert_eq!(rfc0067_ids(&d2).await, vec!["a1", "a2", "c1", "d1"]);
    assert_eq!(root.list_detached_manifests().await.unwrap().len(), 2);
    assert_eq!(
        root.latest_version_id().await.unwrap(),
        2,
        "HEAD still unmoved"
    );
}

/// The pure-insert merge proof crosses a `CreateIndex` link as a commit that
/// moves no row (`is_index_only_commit` in `table_store.rs`). Lance 13
/// applies `CreateIndex` with every fragment of the version it read and
/// changes only the index list, for a first build and for a whole rebuild
/// that removes the older segment, both committed detached as the engine
/// commits them. Red when an apply rewrites fragments inside `CreateIndex`,
/// even with the same ids and row counts: a fast-forward would then adopt
/// bytes the proof never certified.
#[tokio::test]
async fn rfc_0067_create_index_keeps_every_fragment_of_its_read_version() {
    use lance_table::format::{Fragment, IndexMetadata};

    fn fragments(ds: &Dataset) -> Vec<Fragment> {
        ds.get_fragments()
            .iter()
            .map(|fragment| fragment.metadata().clone())
            .collect()
    }

    async fn segments(ds: &Dataset) -> Vec<IndexMetadata> {
        ds.load_indices()
            .await
            .unwrap()
            .iter()
            .filter(|index| index.name == "value_idx")
            .cloned()
            .collect()
    }

    async fn build_detached(base: &Dataset, removed_indices: Vec<IndexMetadata>) -> Dataset {
        let mut staging = base.clone();
        let params = ScalarIndexParams::default();
        let segment = staging
            .create_index_builder(&["value"], IndexType::BTree, &params)
            .name("value_idx".to_string())
            .replace(true)
            .execute_uncommitted()
            .await
            .unwrap();
        let transaction = Transaction::new(
            base.version().version,
            Operation::CreateIndex {
                new_indices: vec![segment],
                removed_indices,
            },
            None,
        );
        CommitBuilder::new(Arc::new(base.clone()))
            .with_detached(true)
            .with_skip_auto_cleanup(true)
            .execute(transaction)
            .await
            .unwrap()
    }

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("t.lance");
    let uri = uri.to_str().unwrap();
    let v1 = rfc0067_create(uri).await;
    let parent = rfc0067_append(v1, &["b1", "b2"]).await;
    assert_eq!(parent.get_fragments().len(), 2, "two fragments to keep");
    let parent_fragments = fragments(&parent);
    let parent_ids = rfc0067_ids(&parent).await;

    let built = build_detached(&parent, Vec::new()).await;
    let built = rfc0067_pinned(uri, built.version().version).await;
    assert_eq!(
        fragments(&built),
        parent_fragments,
        "a first build keeps every fragment: ids, physical rows, data files, deletions"
    );
    let first = segments(&built).await;
    assert_eq!(first.len(), 1, "the build added one segment");

    let rebuilt = build_detached(&built, first.clone()).await;
    let rebuilt = rfc0067_pinned(uri, rebuilt.version().version).await;
    assert_eq!(
        fragments(&rebuilt),
        parent_fragments,
        "a rebuild that removes the older segment keeps every fragment too"
    );
    let second = segments(&rebuilt).await;
    assert_eq!(second.len(), 1, "the rebuild replaced the segment");
    assert_ne!(second[0].uuid, first[0].uuid, "the older segment is gone");
    assert_eq!(rfc0067_ids(&rebuilt).await, parent_ids, "rows unchanged");
}

/// The Lance rules a write carried over a row-preserving publication relies
/// on (ADR 2026-11-10-writes-carried-over-row-preserving-publications,
/// `table_store::rebase_staged_write`): `TransactionRebase` carries an append
/// staged on a version over a compaction `Rewrite` of that version unchanged,
/// and the append committed detached on the compacted version keeps the
/// compaction, every row and unique row ids; a delete staged on the same
/// version whose fragment the rewrite replaced is a retryable conflict. Red
/// when Lance changes either rule: the carry then needs a design review.
#[tokio::test]
async fn transaction_rebase_carries_an_append_over_a_rewrite_and_refuses_an_overlapping_delete() {
    use lance::dataset::DeleteBuilder;
    use lance::io::commit::conflict_resolver::TransactionRebase;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("t.lance");
    let uri = uri.to_str().unwrap();
    let v1 = rfc0067_create(uri).await;
    let v2 = rfc0067_append(v1, &["b1"]).await;
    let base = rfc0067_append(v2, &["c1"]).await;
    assert_eq!(base.get_fragments().len(), 3, "three fragments to compact");

    let append = rfc0067_staged_append(&base, &["d1"]).await;
    let delete = DeleteBuilder::new(Arc::new(base.clone()), "id = 'a1'")
        .execute_uncommitted()
        .await
        .unwrap();

    let mut compacted = base.clone();
    compact_files(&mut compacted, CompactionOptions::default(), None)
        .await
        .unwrap();
    assert_eq!(compacted.get_fragments().len(), 1, "the rewrite compacted");
    let rewrite = compacted.read_transaction().await.unwrap().unwrap();
    assert!(
        matches!(rewrite.operation, Operation::Rewrite { .. }),
        "compaction commits a Rewrite: {:?}",
        rewrite.operation
    );
    assert_eq!(rewrite.read_version, base.version().version);
    let rewrite_version = compacted.version().version;

    let mut rebase = TransactionRebase::try_new(&base, append, None)
        .await
        .unwrap();
    rebase.check_txn(&rewrite, rewrite_version).unwrap();
    let mut carried = rebase.finish(&compacted).await.unwrap();
    carried.read_version = rewrite_version;
    let committed = CommitBuilder::new(Arc::new(compacted.clone()))
        .with_detached(true)
        .with_skip_auto_cleanup(true)
        .execute(carried)
        .await
        .unwrap();
    let committed = rfc0067_pinned(uri, committed.version().version).await;
    assert_eq!(
        committed
            .read_transaction()
            .await
            .unwrap()
            .unwrap()
            .read_version,
        rewrite_version,
        "the carried append reads the compacted version"
    );
    assert_eq!(
        committed.get_fragments().len(),
        2,
        "the compacted fragment and the append's own: the compaction stays"
    );
    assert_eq!(
        rfc0067_ids(&committed).await,
        vec!["a1", "a2", "b1", "c1", "d1"],
        "every row, once"
    );
    let mut scanner = committed.scan();
    scanner.with_row_id().project(&["id"]).unwrap();
    let row_ids: Vec<u64> = scanner
        .try_into_stream()
        .await
        .unwrap()
        .try_collect::<Vec<RecordBatch>>()
        .await
        .unwrap()
        .iter()
        .flat_map(|batch| {
            batch
                .column_by_name("_rowid")
                .unwrap()
                .as_primitive::<arrow_array::types::UInt64Type>()
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(
        row_ids.iter().collect::<HashSet<_>>().len(),
        row_ids.len(),
        "the appended row takes a fresh stable row id"
    );

    let mut rebase =
        TransactionRebase::try_new(&base, delete.transaction, delete.affected_rows.as_ref())
            .await
            .unwrap();
    let refused = rebase.check_txn(&rewrite, rewrite_version).unwrap_err();
    assert!(
        matches!(refused, lance::Error::RetryableCommitConflict { .. }),
        "a delete of a rewritten fragment is a retryable conflict: {refused}"
    );
}

/// The same carry for the operations the engine stages most: a keyed
/// `merge_insert` (`Operation::Update`) and a load overwrite. Over a
/// compaction `Rewrite` of the version they were staged on, `TransactionRebase`
/// carries the insert of a new key and the overwrite, and refuses the upsert
/// of a row whose fragment the rewrite replaced as a retryable conflict; the
/// engine then prepares that write again under the writer gates. Red when
/// Lance changes any of the three rules.
#[tokio::test]
async fn transaction_rebase_carries_keyed_inserts_and_overwrites_over_a_rewrite_and_refuses_an_overlapping_upsert()
 {
    use lance::io::commit::conflict_resolver::TransactionRebase;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("t.lance");
    let uri = uri.to_str().unwrap();
    let v1 = rfc0067_create(uri).await;
    let v2 = rfc0067_append(v1, &["b1"]).await;
    let base = rfc0067_append(v2, &["c1"]).await;
    let base_arc = Arc::new(base.clone());

    let new_key = stage_pk_merge(
        Arc::clone(&base_arc),
        rfc0067_batch(&["e1"]),
        "id",
        WhenMatched::UpdateAll,
        WhenNotMatched::InsertAll,
        Some(false),
    )
    .await;
    let upsert = stage_pk_merge(
        Arc::clone(&base_arc),
        rfc0067_batch(&["b1"]),
        "id",
        WhenMatched::UpdateAll,
        WhenNotMatched::InsertAll,
        Some(false),
    )
    .await;
    assert!(
        matches!(upsert.transaction.operation, Operation::Update { .. }),
        "a keyed write stages an Update: {:?}",
        upsert.transaction.operation
    );
    let overwrite = InsertBuilder::new(Arc::clone(&base_arc))
        .with_params(&WriteParams {
            mode: WriteMode::Overwrite,
            ..Default::default()
        })
        .execute_uncommitted(vec![rfc0067_batch(&["z1"])])
        .await
        .unwrap();

    let mut compacted = base.clone();
    compact_files(&mut compacted, CompactionOptions::default(), None)
        .await
        .unwrap();
    assert_eq!(
        compacted.get_fragments().len(),
        1,
        "every fragment rewritten"
    );
    let rewrite = compacted.read_transaction().await.unwrap().unwrap();
    assert!(matches!(rewrite.operation, Operation::Rewrite { .. }));
    let rewrite_version = compacted.version().version;

    let mut rebase =
        TransactionRebase::try_new(&base, new_key.transaction, new_key.affected_rows.as_ref())
            .await
            .unwrap();
    rebase
        .check_txn(&rewrite, rewrite_version)
        .expect("the insert of a new key carries over the rewrite");
    rebase.finish(&compacted).await.unwrap();

    let mut rebase = TransactionRebase::try_new(&base, overwrite, None)
        .await
        .unwrap();
    rebase
        .check_txn(&rewrite, rewrite_version)
        .expect("an overwrite carries over the rewrite");
    rebase.finish(&compacted).await.unwrap();

    let mut rebase =
        TransactionRebase::try_new(&base, upsert.transaction, upsert.affected_rows.as_ref())
            .await
            .unwrap();
    let refused = rebase.check_txn(&rewrite, rewrite_version).unwrap_err();
    assert!(
        matches!(refused, lance::Error::RetryableCommitConflict { .. }),
        "an upsert of a rewritten row is a retryable conflict: {refused}"
    );
}

/// ADR 0067: replaying the transaction recorded in a detached
/// manifest linearly at its base lands an identical twin: same uuid, same
/// fragment ids, same rows, and the linear row stamps the change feed and
/// merge windows rely on. A chained detached commit promotes onto the twin
/// once its read version is rewritten to the twin's.
#[tokio::test]
async fn rfc_0067_replaying_a_detached_transaction_promotes_an_identical_twin() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("t.lance");
    let uri = uri.to_str().unwrap();
    let _v1 = rfc0067_create(uri).await;
    let base = rfc0067_pinned(uri, 1).await;
    let transaction = rfc0067_staged_append(&base, &["c1"]).await;
    let d1 = CommitBuilder::new(Arc::new(base.clone()))
        .with_detached(true)
        .with_skip_auto_cleanup(true)
        .execute(transaction.clone())
        .await
        .unwrap();
    let recorded = d1.read_transaction().await.unwrap().unwrap();
    assert_eq!(
        recorded.uuid, transaction.uuid,
        "the detached manifest records the transaction"
    );
    assert_eq!(
        d1.manifest().transaction_file.as_deref(),
        Some(format!("1-{}.txn", transaction.uuid).as_str()),
        "the manifest names its transaction file `{{read_version}}-{{uuid}}.txn`"
    );

    let promoted = rfc0067_linear(base.clone())
        .execute(recorded)
        .await
        .unwrap();
    assert_eq!(promoted.version().version, 2);
    assert_eq!(
        promoted.read_transaction().await.unwrap().unwrap().uuid,
        transaction.uuid
    );
    assert_eq!(
        promoted.manifest().transaction_file.as_deref(),
        Some(format!("1-{}.txn", transaction.uuid).as_str()),
        "the twin's manifest names the same transaction under the same base"
    );
    assert_eq!(rfc0067_ids(&promoted).await, rfc0067_ids(&d1).await);
    let d1_fragments: Vec<usize> = d1.get_fragments().iter().map(|f| f.id()).collect();
    let twin_fragments: Vec<usize> = promoted.get_fragments().iter().map(|f| f.id()).collect();
    assert_eq!(
        d1_fragments, twin_fragments,
        "fragment ids are deterministic from the base"
    );
    assert!(
        rfc0067_stamps(&promoted)
            .await
            .iter()
            .all(|(id, version)| if id == "c1" {
                *version == 2
            } else {
                *version == 1
            }),
        "the twin carries linear row stamps"
    );

    let d1_reopened = rfc0067_pinned(uri, d1.version().version).await;
    let chained = rfc0067_staged_append(&d1_reopened, &["e1"]).await;
    let d2 = CommitBuilder::new(Arc::new(d1_reopened))
        .with_detached(true)
        .with_skip_auto_cleanup(true)
        .execute(chained)
        .await
        .unwrap();
    let mut replay = d2.read_transaction().await.unwrap().unwrap();
    assert_eq!(replay.read_version, d1.version().version);
    assert_eq!(
        d2.manifest().transaction_file.as_deref(),
        Some(format!("{}-{}.txn", d1.version().version, replay.uuid).as_str()),
        "a chained detached commit names its detached base in the file name"
    );
    replay.read_version = 2;
    let twin_base = rfc0067_pinned(uri, 2).await;
    let promoted2 = rfc0067_linear(twin_base).execute(replay).await.unwrap();
    assert_eq!(promoted2.version().version, 3);
    assert_eq!(
        promoted2.manifest().transaction_file.as_deref(),
        Some(
            format!(
                "2-{}.txn",
                d2.read_transaction().await.unwrap().unwrap().uuid
            )
            .as_str()
        ),
        "the chained twin names its linear base"
    );
    assert_eq!(rfc0067_ids(&promoted2).await, rfc0067_ids(&d2).await);
    let d2_fragments: Vec<usize> = d2.get_fragments().iter().map(|f| f.id()).collect();
    let twin2_fragments: Vec<usize> = promoted2.get_fragments().iter().map(|f| f.id()).collect();
    assert_eq!(d2_fragments, twin2_fragments);
}

/// ADR 0067: two promoters racing on one pin both replay the same
/// transaction at the same base, and the second is refused only when Lance's
/// conflict rules see the twin. A keyed upsert, a delete, an index creation,
/// a rewrite and a rename-only projection conflict with their twins; a bare
/// append, a fragment reservation and a delete-only config update do not,
/// and rebase onto the twin as a stray commit one past it. The RFC therefore
/// stages only the first group as detached commits of their own.
#[tokio::test]
async fn rfc_0067_replay_over_its_own_twin_is_refused_only_for_self_conflicting_kinds() {
    use lance::dataset::optimize::plan_compaction;
    use lance::dataset::transaction::RewriteGroup;
    use lance::dataset::write::delete::DeleteBuilder;
    use lance_index::scalar::ScalarIndexParams;
    use lance_table::transaction::{UpdateMap, UpdateMapEntry};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("t.lance");
    let uri = uri.to_str().unwrap();
    let mut metadata = HashMap::new();
    metadata.insert(LANCE_UNENFORCED_PRIMARY_KEY.to_string(), "true".to_string());
    let pk_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false).with_metadata(metadata),
        Field::new("value", DataType::Int32, false),
    ]));
    let pk_batch = |ids: &[&str], values: &[i32]| {
        RecordBatch::try_new(
            pk_schema.clone(),
            vec![
                Arc::new(StringArray::from(ids.to_vec())),
                Arc::new(Int32Array::from(values.to_vec())),
            ],
        )
        .unwrap()
    };
    let reader = RecordBatchIterator::new(
        vec![Ok(pk_batch(&["a1", "a2"], &[0, 1]))],
        pk_schema.clone(),
    );
    let base = Dataset::write(
        reader,
        uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: true,
            data_storage_version: Some(LanceFileVersion::V2_2),
            enable_v2_manifest_paths: true,
            ..Default::default()
        }),
    )
    .await
    .unwrap();

    // Keyed upsert: refused.
    let reader = RecordBatchIterator::new(
        vec![Ok(pk_batch(&["c1", "a2"], &[7, 9]))],
        pk_schema.clone(),
    );
    let mut builder =
        MergeInsertBuilder::try_new(Arc::new(base.clone()), vec!["id".to_string()]).unwrap();
    builder
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::InsertAll)
        .conflict_retries(0);
    let staged = builder
        .try_build()
        .unwrap()
        .execute_uncommitted(reader)
        .await
        .unwrap();
    let commit_upsert = |ds: Dataset| {
        let mut commit = rfc0067_linear(ds);
        if let Some(rows) = staged.affected_rows.clone() {
            commit = commit.with_affected_rows(rows);
        }
        commit.execute(staged.transaction.clone())
    };
    let first = commit_upsert(base.clone()).await.unwrap();
    assert_eq!(first.version().version, 2);
    let second = commit_upsert(base.clone()).await;
    assert!(
        matches!(second, Err(lance::Error::RetryableCommitConflict { .. })),
        "a keyed upsert replay over its twin must be refused: {second:?}"
    );
    let head = rfc0067_head(uri).await;
    assert_eq!(head.version().version, 2);
    assert_eq!(rfc0067_ids(&head).await, vec!["a1", "a2", "c1"]);

    // Delete: refused, and content idempotent either way.
    let delete = DeleteBuilder::new(Arc::new(head.clone()), "id = 'a1'")
        .execute_uncommitted()
        .await
        .unwrap();
    let commit_delete = |ds: Dataset| {
        let mut commit = rfc0067_linear(ds);
        if let Some(rows) = delete.affected_rows.clone() {
            commit = commit.with_affected_rows(rows);
        }
        commit.execute(delete.transaction.clone())
    };
    let first = commit_delete(head.clone()).await.unwrap();
    assert_eq!(first.version().version, 3);
    let second = commit_delete(head.clone()).await;
    assert!(
        matches!(second, Err(lance::Error::RetryableCommitConflict { .. })),
        "a delete replay over its twin must be refused: {second:?}"
    );
    let head = rfc0067_head(uri).await;
    assert_eq!(head.version().version, 3);
    assert_eq!(rfc0067_ids(&head).await, vec!["a2", "c1"]);

    // CreateIndex: refused.
    let mut indexed = head.clone();
    let index = indexed
        .create_index_builder(&["id"], IndexType::BTree, &ScalarIndexParams::default())
        .execute_uncommitted()
        .await
        .unwrap();
    let create_index = Transaction::new(
        head.version().version,
        Operation::CreateIndex {
            new_indices: vec![index],
            removed_indices: vec![],
        },
        None,
    );
    let first = rfc0067_linear(head.clone())
        .execute(create_index.clone())
        .await
        .unwrap();
    assert_eq!(first.version().version, 4);
    let second = rfc0067_linear(head.clone()).execute(create_index).await;
    assert!(
        matches!(second, Err(lance::Error::RetryableCommitConflict { .. })),
        "a CreateIndex replay over its twin must be refused: {second:?}"
    );
    let head = rfc0067_head(uri).await;
    assert_eq!(head.version().version, 4);
    assert_eq!(head.load_indices().await.unwrap().len(), 1);

    // Bare append: rebases over its twin and duplicates its rows.
    let append = rfc0067_staged_append(&head, &["z1"]).await;
    let first = rfc0067_linear(head.clone())
        .execute(append.clone())
        .await
        .unwrap();
    assert_eq!(first.version().version, 5);
    let second = rfc0067_linear(head.clone()).execute(append).await.unwrap();
    assert_eq!(
        second.version().version,
        6,
        "the append twin rebased instead of conflicting"
    );
    let head = rfc0067_head(uri).await;
    assert_eq!(
        rfc0067_ids(&head)
            .await
            .iter()
            .filter(|id| *id == "z1")
            .count(),
        2,
        "a replayed bare append duplicates rows"
    );

    // ReserveFragments: rebases over its twin (compatible with everything but
    // Overwrite and Restore), a stray commit one past the pin.
    let reserve = Transaction::new(
        head.version().version,
        Operation::ReserveFragments { num_fragments: 1 },
        None,
    );
    let first = rfc0067_linear(head.clone())
        .execute(reserve.clone())
        .await
        .unwrap();
    assert_eq!(first.version().version, 7);
    let second = rfc0067_linear(head.clone()).execute(reserve).await.unwrap();
    assert_eq!(
        second.version().version,
        8,
        "the reservation twin rebased instead of conflicting"
    );

    // Rewrite: refused, the twin already rewrote the same fragments.
    let mut head = rfc0067_head(uri).await;
    for ids in [["r1"], ["r2"], ["r3"]] {
        head = rfc0067_append(head, &ids).await;
    }
    let plan = plan_compaction(
        &head,
        &CompactionOptions {
            target_rows_per_fragment: 1024,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(
        plan.num_tasks() > 0,
        "the fixture must have fragments to compact"
    );
    let base = Arc::new(head.clone());
    let mut next_id = head
        .manifest()
        .max_fragment_id
        .map(|id| id + 1)
        .unwrap_or(0);
    let mut groups = Vec::new();
    for task in plan.compaction_tasks() {
        let result = task.execute(&base).await.unwrap();
        let mut fragments = result.new_fragments.clone();
        for fragment in fragments.iter_mut() {
            fragment.id = next_id as u64;
            next_id += 1;
        }
        groups.push(RewriteGroup {
            old_fragments: result.original_fragments.clone(),
            new_fragments: fragments,
        });
    }
    let rewrite = Transaction::new(
        head.version().version,
        Operation::Rewrite {
            groups,
            rewritten_indices: vec![],
            frag_reuse_index: None,
        },
        None,
    );
    let rows_before = rfc0067_ids(&head).await;
    let first = rfc0067_linear(head.clone())
        .execute(rewrite.clone())
        .await
        .unwrap();
    assert_eq!(
        rfc0067_ids(&first).await,
        rows_before,
        "a rewrite preserves rows"
    );
    let second = rfc0067_linear(head.clone()).execute(rewrite).await;
    assert!(
        matches!(second, Err(lance::Error::RetryableCommitConflict { .. })),
        "a rewrite replay over its twin must be refused: {second:?}"
    );

    // Delete-only UpdateConfig: rebases over its twin, a stray commit.
    let mut head = rfc0067_head(uri).await;
    head.update_config(vec![("omnigraph.rfc0067.probe", Some("set"))])
        .await
        .unwrap();
    let strip = Transaction::new(
        head.version().version,
        Operation::UpdateConfig {
            config_updates: Some(UpdateMap {
                update_entries: vec![UpdateMapEntry {
                    key: "omnigraph.rfc0067.probe".to_string(),
                    value: None,
                }],
                replace: false,
            }),
            table_metadata_updates: None,
            schema_metadata_updates: None,
            field_metadata_updates: HashMap::new(),
        },
        None,
    );
    let first = rfc0067_linear(head.clone())
        .execute(strip.clone())
        .await
        .unwrap();
    let second = rfc0067_linear(head.clone()).execute(strip).await.unwrap();
    assert_eq!(
        second.version().version,
        first.version().version + 1,
        "the delete-only config twin rebased instead of conflicting"
    );

    // Overwrite: idempotent. An Overwrite replaces every fragment, so Lance
    // has nothing for it to conflict with, and it recognises the already
    // committed twin instead of landing a stray: the replay returns the
    // first commit's version and adds no version. A schema-apply rewrite
    // pin can therefore be promoted by racing promoters without residue.
    let head = rfc0067_head(uri).await;
    let overwrite = InsertBuilder::new(Arc::new(head.clone()))
        .with_params(&WriteParams {
            mode: WriteMode::Overwrite,
            ..Default::default()
        })
        .execute_uncommitted(vec![pk_batch(&["o1"], &[1])])
        .await
        .unwrap();
    let first = rfc0067_linear(head.clone())
        .execute(overwrite.clone())
        .await
        .unwrap();
    assert_eq!(first.version().version, head.version().version + 1);
    let versions_after_first = rfc0067_head(uri).await.versions().await.unwrap().len();
    let second = rfc0067_linear(head.clone())
        .execute(overwrite)
        .await
        .expect("an Overwrite twin is accepted, not refused");
    assert_eq!(
        second.version().version,
        first.version().version,
        "the Overwrite twin resolves to the first commit's version"
    );
    let head = rfc0067_head(uri).await;
    assert_eq!(head.version().version, first.version().version);
    assert_eq!(
        head.versions().await.unwrap().len(),
        versions_after_first,
        "the Overwrite twin adds no version"
    );
    assert_eq!(rfc0067_ids(&head).await, vec!["o1"]);
    let head = rfc0067_head(uri).await;
    // Rename-only Project: refused (the ADR 0040 system-column upgrade's
    // per-table effect), so it may stage detached like the others.
    let mut renamed = head.schema().clone();
    renamed
        .fields
        .iter_mut()
        .find(|field| field.name == "value")
        .unwrap()
        .name = "renamed_value".to_string();
    let project = Transaction::new(
        head.version().version,
        Operation::Project {
            schema: renamed,
            preserves_nullability: true,
        },
        None,
    );
    let first = rfc0067_linear(head.clone())
        .execute(project.clone())
        .await
        .unwrap();
    assert_eq!(first.version().version, head.version().version + 1);
    assert!(first.schema().field("renamed_value").is_some());
    let second = rfc0067_linear(head.clone()).execute(project).await;
    assert!(
        matches!(second, Err(lance::Error::RetryableCommitConflict { .. })),
        "a rename-only Project replay over its twin must be refused: {second:?}"
    );
    assert_eq!(
        rfc0067_head(uri).await.version().version,
        first.version().version,
        "the refused Project twin adds no version"
    );
}

fn rfc_detached_only_batch(ids: &[&str], values: &[i32]) -> RecordBatch {
    RecordBatch::try_new(
        rfc0067_schema(),
        vec![
            Arc::new(StringArray::from(ids.to_vec())),
            Arc::new(Int32Array::from(values.to_vec())),
        ],
    )
    .unwrap()
}

/// A detached commit of `transaction` on `base`: the only commit shape a
/// table takes under the detached-only tables ADR.
async fn rfc_detached_only_commit(base: Dataset, transaction: Transaction) -> Dataset {
    CommitBuilder::new(Arc::new(base))
        .with_detached(true)
        .with_skip_auto_cleanup(true)
        .execute(transaction)
        .await
        .unwrap()
}

async fn rfc_detached_only_append(base: &Dataset, ids: &[&str]) -> Dataset {
    let transaction = rfc0067_staged_append(base, ids).await;
    rfc_detached_only_commit(base.clone(), transaction).await
}

async fn rfc_detached_only_open_in(uri: &str, version: u64, session: &Arc<Session>) -> Dataset {
    DatasetBuilder::from_uri(uri)
        .with_version(version)
        .with_session(session.clone())
        .load()
        .await
        .unwrap()
}

fn rfc_detached_only_fragment_ids(ds: &Dataset) -> Vec<u64> {
    ds.get_fragments().iter().map(|f| f.id() as u64).collect()
}

fn rfc_detached_only_fragment_files(ds: &Dataset, index: usize) -> Vec<String> {
    ds.get_fragments()[index]
        .metadata()
        .files
        .iter()
        .map(|file| file.path.clone())
        .collect()
}

async fn rfc_detached_only_values(ds: &Dataset) -> Vec<(String, i32)> {
    let mut scanner = ds.scan();
    scanner.project(&["id", "value"]).unwrap();
    let batches: Vec<RecordBatch> = scanner
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut out = Vec::new();
    for batch in batches {
        let ids = batch.column(0).as_string::<i32>();
        let values = batch
            .column(1)
            .as_primitive::<arrow_array::types::Int32Type>();
        for row in 0..batch.num_rows() {
            out.push((ids.value(row).to_string(), values.value(row)));
        }
    }
    out.sort();
    out
}

async fn rfc_detached_only_row_ids(ds: &Dataset) -> Vec<(String, u64)> {
    let mut scanner = ds.scan();
    scanner.project(&["id"]).unwrap();
    scanner.with_row_id();
    let batches: Vec<RecordBatch> = scanner
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut out = Vec::new();
    for batch in batches {
        let ids = batch.column_by_name("id").unwrap().as_string::<i32>();
        let row_ids = batch
            .column_by_name(ROW_ID)
            .unwrap()
            .as_primitive::<arrow_array::types::UInt64Type>();
        for row in 0..batch.num_rows() {
            out.push((ids.value(row).to_string(), row_ids.value(row)));
        }
    }
    out.sort();
    out
}

/// A detached commit never runs Lance's auto-cleanup hook, whatever
/// `lance.auto_cleanup.*` says; the hook lives on the linear commit path only
/// (`record_successful_commit`).
#[tokio::test]
async fn rfc_detached_only_detached_commit_never_triggers_auto_cleanup() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("t.lance");
    let uri = uri.to_str().unwrap();
    let mut head = rfc0067_create(uri).await;
    head.update_config(vec![
        ("lance.auto_cleanup.interval", Some("1")),
        ("lance.auto_cleanup.older_than", Some("0ms")),
    ])
    .await
    .unwrap();
    assert_eq!(head.version().version, 2, "the config commit is v2");

    let mut base = head.clone();
    for ids in [["c1"], ["c2"], ["c3"]] {
        let transaction = rfc0067_staged_append(&base, &ids).await;
        base = CommitBuilder::new(Arc::new(base))
            .with_detached(true)
            .with_skip_auto_cleanup(false)
            .execute(transaction)
            .await
            .unwrap();
        assert!(lance_table::format::is_detached_version(
            base.version().version
        ));
    }
    let root = rfc0067_head(uri).await;
    assert!(
        root.checkout_version(1).await.is_ok(),
        "three detached commits with the hook enabled and an aggressive cleanup \
         config must leave v1 in place: the detached path has no cleanup hook"
    );
    assert_eq!(root.list_detached_manifests().await.unwrap().len(), 3);

    let mut linear = root;
    for ids in [["l1"], ["l2"], ["l3"]] {
        let transaction = rfc0067_staged_append(&linear, &ids).await;
        linear = CommitBuilder::new(Arc::new(linear))
            .with_skip_auto_cleanup(false)
            .execute(transaction)
            .await
            .unwrap();
    }
    assert!(
        rfc0067_head(uri).await.checkout_version(1).await.is_err(),
        "control: the same config on the linear path reclaims v1; if this \
         holds, the config never fired and the detached assertion proved nothing"
    );
}

/// Stock cleanup retains every detached manifest and the files its readers need.
/// It can discard an equally old uncommitted file, but only the graph knows
/// which published detached versions have fallen outside its retention policy.
#[tokio::test]
async fn stock_cleanup_retains_detached_versions_and_their_aged_files() {
    use std::time::{Duration, SystemTime};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.lance");
    let uri = path.to_str().unwrap();
    let base = rfc0067_create(uri).await;
    let first = rfc_detached_only_append(&base, &["c1"]).await;
    let second = rfc_detached_only_append(&first, &["d1"]).await;
    let staged = rfc0067_staged_append(&base, &["uncommitted"]).await;
    let Operation::Append { fragments } = staged.operation else {
        panic!("expected a staged append");
    };
    let data_dir = path.join("data");
    let base_files = rfc_detached_only_fragment_files(&base, 0);
    let first_files = rfc_detached_only_fragment_files(&first, 1);
    assert_eq!((base_files.len(), first_files.len()), (1, 1));
    let attached_file = data_dir.join(&base_files[0]);
    let old_pin = data_dir.join(&first_files[0]);
    let orphan = data_dir.join(&fragments[0].files[0].path);
    let aged = SystemTime::now() - Duration::from_secs(8 * 24 * 60 * 60);
    for file in [&attached_file, &old_pin, &orphan] {
        std::fs::File::options()
            .write(true)
            .open(file)
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(aged))
            .unwrap();
    }

    let head = rfc0067_head(uri).await;
    assert_eq!(head.version().version, 1);
    let removed = cleanup_old_versions(&head, CleanupPolicy::default())
        .await
        .unwrap();
    assert_eq!((removed.old_versions, removed.data_files_removed), (0, 1));
    assert!(
        !orphan.exists(),
        "cleanup must exercise its unverified file sweep"
    );
    assert!(
        attached_file.is_file(),
        "the attached manifest still owns its file"
    );
    assert!(old_pin.is_file(), "the detached parent still owns its file");
    assert_eq!(head.list_detached_manifests().await.unwrap().len(), 2);
    for (version, expected) in [
        (base.version().version, vec!["a1", "a2"]),
        (first.version().version, vec!["a1", "a2", "c1"]),
        (second.version().version, vec!["a1", "a2", "c1", "d1"]),
    ] {
        let reopened = rfc0067_pinned(uri, version).await;
        assert_eq!(rfc0067_ids(&reopened).await, expected);
    }
}

/// A detached manifest lists every fragment of its version by its own file, so
/// marking a version's files needs no walk of the chain behind it.
#[tokio::test]
async fn rfc_detached_only_detached_manifest_lists_every_fragment_of_its_version() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("t.lance");
    let uri = uri.to_str().unwrap();
    rfc0067_create(uri).await;
    let base = rfc0067_pinned(uri, 1).await;
    let d1 = rfc_detached_only_append(&base, &["c1"]).await;
    let d2 = rfc_detached_only_append(&d1, &["d1"]).await;

    let reopened = rfc0067_pinned(uri, d2.version().version).await;
    assert_eq!(
        rfc_detached_only_fragment_ids(&reopened),
        vec![0, 1, 2],
        "the second detached manifest names the base fragment and both chained ones"
    );
    let v1 = rfc0067_pinned(uri, 1).await;
    assert_eq!(
        rfc_detached_only_fragment_files(&reopened, 0),
        rfc_detached_only_fragment_files(&v1, 0),
        "the base fragment is listed by the same data file v1 names, not by a link"
    );
    for index in 0..3 {
        assert!(
            !rfc_detached_only_fragment_files(&reopened, index).is_empty(),
            "fragment {index} lists its data file"
        );
    }
    assert_eq!(rfc0067_ids(&reopened).await, vec!["a1", "a2", "c1", "d1"]);
    assert_eq!(
        rfc0067_head(uri).await.versions().await.unwrap().len(),
        1,
        "no linear version carries the chained rows"
    );
}

/// Two writers on one dataset take detached ids with no coordination and never
/// collide; each id opens.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rfc_detached_only_detached_ids_do_not_collide_across_writers() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("t.lance");
    let uri = uri.to_str().unwrap();
    rfc0067_create(uri).await;

    let writer = |label: &'static str, uri: String| async move {
        let base = rfc_detached_only_open_in(&uri, 1, &Arc::new(Session::default())).await;
        let mut ids = Vec::new();
        for i in 0..8 {
            let row = format!("{label}{i}");
            let transaction = rfc0067_staged_append(&base, &[row.as_str()]).await;
            let committed = rfc_detached_only_commit(base.clone(), transaction).await;
            ids.push(committed.version().version);
        }
        ids
    };
    let left = tokio::spawn(writer("l", uri.to_string()));
    let right = tokio::spawn(writer("r", uri.to_string()));
    let (left, right) = (left.await.unwrap(), right.await.unwrap());

    let all: HashSet<u64> = left.iter().chain(right.iter()).copied().collect();
    assert_eq!(all.len(), 16, "sixteen commits, sixteen distinct ids");
    assert!(
        all.iter()
            .all(|id| lance_table::format::is_detached_version(*id))
    );
    let root = rfc0067_head(uri).await;
    assert_eq!(root.list_detached_manifests().await.unwrap().len(), 16);
    assert_eq!(root.latest_version_id().await.unwrap(), 1, "HEAD unmoved");
    for id in &all {
        let pinned = rfc0067_pinned(uri, *id).await;
        assert_eq!(
            rfc0067_ids(&pinned).await.len(),
            3,
            "each id opens to its own three rows, none of a sibling's"
        );
    }
}

/// Compaction is planned on a detached version and its `Rewrite` stages detached
/// from it, the shape `TableStore::stage_compaction` takes once nothing is
/// linear.
#[tokio::test]
async fn rfc_detached_only_rewrite_is_planned_on_and_staged_from_a_detached_version() {
    use lance::dataset::optimize::plan_compaction;
    use lance::dataset::transaction::RewriteGroup;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("t.lance");
    let uri = uri.to_str().unwrap();
    rfc0067_create(uri).await;
    let mut tip = rfc0067_pinned(uri, 1).await;
    for ids in [["r1"], ["r2"], ["r3"]] {
        tip = rfc_detached_only_append(&tip, &ids).await;
    }
    assert_eq!(rfc_detached_only_fragment_ids(&tip), vec![0, 1, 2, 3]);

    let plan = plan_compaction(
        &tip,
        &CompactionOptions {
            target_rows_per_fragment: 1024,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(
        plan.num_tasks() > 0,
        "a plan on the detached tip sees its four small fragments"
    );
    let base = Arc::new(tip.clone());
    let mut next_id = tip.manifest().max_fragment_id.map(|id| id + 1).unwrap_or(0);
    let mut groups = Vec::new();
    for task in plan.compaction_tasks() {
        let result = task.execute(&base).await.unwrap();
        let mut fragments = result.new_fragments.clone();
        for fragment in fragments.iter_mut() {
            fragment.id = next_id as u64;
            next_id += 1;
        }
        groups.push(RewriteGroup {
            old_fragments: result.original_fragments.clone(),
            new_fragments: fragments,
        });
    }
    let rewrite = Transaction::new(
        tip.version().version,
        Operation::Rewrite {
            groups,
            rewritten_indices: vec![],
            frag_reuse_index: None,
        },
        None,
    );
    let compacted = rfc_detached_only_commit(tip.clone(), rewrite).await;
    assert!(lance_table::format::is_detached_version(
        compacted.version().version
    ));
    assert_eq!(
        rfc0067_ids(&compacted).await,
        rfc0067_ids(&tip).await,
        "a rewrite preserves rows"
    );
    assert!(
        compacted.get_fragments().len() < 4,
        "the rewrite merged fragments: {:?}",
        rfc_detached_only_fragment_ids(&compacted)
    );
    let recorded = compacted.read_transaction().await.unwrap().unwrap();
    assert_eq!(
        recorded.read_version,
        tip.version().version,
        "the rewrite records its detached base"
    );
    assert!(matches!(recorded.operation, Operation::Rewrite { .. }));
    assert_eq!(
        rfc0067_head(uri).await.latest_version_id().await.unwrap(),
        1
    );
}

/// Transaction properties set on a staged transaction survive on its detached
/// manifest and read back cold, by id and through `list_detached_manifests`.
#[tokio::test]
async fn rfc_detached_only_transaction_properties_are_readable_from_a_detached_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("t.lance");
    let uri = uri.to_str().unwrap();
    rfc0067_create(uri).await;
    let base = rfc0067_pinned(uri, 1).await;
    let mut transaction = rfc0067_staged_append(&base, &["c1"]).await;
    let mut properties = HashMap::new();
    properties.insert(
        "omnigraph.staged_against_branch_incarnation".to_string(),
        "7".to_string(),
    );
    properties.insert(
        "omnigraph.staged_against_graph_head".to_string(),
        "42".to_string(),
    );
    transaction.transaction_properties = Some(Arc::new(properties.clone()));
    let staged = rfc_detached_only_commit(base, transaction).await;
    let id = staged.version().version;

    let cold = rfc_detached_only_open_in(uri, id, &Arc::new(Session::default())).await;
    let recorded = cold.read_transaction().await.unwrap().unwrap();
    assert_eq!(
        recorded.transaction_properties.as_deref(),
        Some(&properties),
        "a cold open by id reads the properties from the manifest's transaction file"
    );

    let root = rfc0067_head(uri).await;
    let listed = root.list_detached_manifests().await.unwrap();
    assert_eq!(listed.len(), 1);
    let by_listing = root.checkout_version(listed[0].version).await.unwrap();
    assert_eq!(
        by_listing
            .read_transaction()
            .await
            .unwrap()
            .unwrap()
            .transaction_properties
            .as_deref(),
        Some(&properties),
        "the collector's route, list then checkout, reads the same properties"
    );
}

/// Two detached chains from one base carry equal fragment and row ids, and one
/// `Session` scans and merges each correctly with nothing of the other chain
/// consumed.
#[tokio::test]
async fn rfc_detached_only_two_chains_with_equal_ids_scan_and_merge_in_one_session() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("t.lance");
    let uri = uri.to_str().unwrap();
    rfc0067_create(uri).await;
    let session = Arc::new(Session::default());
    let base = rfc_detached_only_open_in(uri, 1, &session).await;
    let left = rfc_detached_only_append(&base, &["x1"]).await;
    let right = rfc_detached_only_append(&base, &["y1"]).await;
    assert_eq!(rfc_detached_only_fragment_ids(&left), vec![0, 1]);
    assert_eq!(
        rfc_detached_only_fragment_ids(&left),
        rfc_detached_only_fragment_ids(&right),
        "both chains allocate the same fragment id for their new fragment"
    );
    let left_rows = rfc_detached_only_row_ids(&left).await;
    let right_rows = rfc_detached_only_row_ids(&right).await;
    let x1 = left_rows.iter().find(|(id, _)| id == "x1").unwrap().1;
    let y1 = right_rows.iter().find(|(id, _)| id == "y1").unwrap().1;
    assert_eq!(x1, y1, "both chains allocate the same stable row id");

    let left_id = left.version().version;
    let right_id = right.version().version;
    let left = rfc_detached_only_open_in(uri, left_id, &session).await;
    let right = rfc_detached_only_open_in(uri, right_id, &session).await;
    assert_eq!(rfc0067_ids(&left).await, vec!["a1", "a2", "x1"]);
    assert_eq!(rfc0067_ids(&right).await, vec!["a1", "a2", "y1"]);
    assert_eq!(
        rfc0067_ids(&left).await,
        vec!["a1", "a2", "x1"],
        "scanning the other chain in the same session leaves this one intact"
    );

    let upsert = stage_pk_merge(
        Arc::new(right.clone()),
        rfc_detached_only_batch(&["y1", "y2"], &[7, 8]),
        "id",
        WhenMatched::UpdateAll,
        WhenNotMatched::InsertAll,
        Some(false),
    )
    .await;
    let merged = rfc_detached_only_commit(right, upsert.transaction).await;
    assert_eq!(
        rfc_detached_only_values(&merged).await,
        vec![
            ("a1".to_string(), 0),
            ("a2".to_string(), 1),
            ("y1".to_string(), 7),
            ("y2".to_string(), 8),
        ],
        "the merge matched y1 on this chain and never saw the other chain's x1"
    );
    assert_eq!(
        rfc0067_ids(&rfc_detached_only_open_in(uri, left_id, &session).await).await,
        vec!["a1", "a2", "x1"],
        "the other chain is untouched by the merge"
    );
}

/// A dataset whose only linear manifest is `v1` opens cold by a detached id and
/// chains on from it.
#[tokio::test]
async fn rfc_detached_only_dataset_whose_only_linear_manifest_is_v1_opens_by_detached_id() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("t.lance");
    let uri = uri.to_str().unwrap();
    rfc0067_create(uri).await;
    let base = rfc0067_pinned(uri, 1).await;
    let d1 = rfc_detached_only_append(&base, &["c1"]).await;
    let d2 = rfc_detached_only_append(&d1, &["d1"]).await;
    let d2_id = d2.version().version;

    let cold = rfc_detached_only_open_in(uri, d2_id, &Arc::new(Session::default())).await;
    assert_eq!(rfc0067_ids(&cold).await, vec!["a1", "a2", "c1", "d1"]);
    let root = rfc0067_head(uri).await;
    assert_eq!(root.version().version, 1, "the linear HEAD is still v1");
    assert_eq!(root.versions().await.unwrap().len(), 1);
    assert_eq!(root.list_detached_manifests().await.unwrap().len(), 2);

    let d3 = rfc_detached_only_append(&cold, &["e1"]).await;
    assert_eq!(
        d3.read_transaction().await.unwrap().unwrap().read_version,
        d2_id,
        "a commit from the cold handle chains on the detached id, not on v1"
    );
    assert_eq!(rfc0067_ids(&d3).await, vec!["a1", "a2", "c1", "d1", "e1"]);
}

/// Lance accepts a detached id as a branch source, but the branch has no head:
/// the shallow clone keeps the source's version number
/// (`Manifest::shallow_clone`).
#[tokio::test]
async fn rfc_detached_only_lance_branch_from_a_detached_version_has_no_head() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("t.lance");
    let uri = uri.to_str().unwrap();
    let v1 = rfc0067_create(uri).await;
    let _v2 = rfc0067_append(v1, &["orphan"]).await;
    let pinned = rfc0067_pinned(uri, 1).await;
    let d1 = rfc_detached_only_append(&pinned, &["c1"]).await;
    let d1_id = d1.version().version;

    let mut root = rfc0067_head(uri).await;
    let fork = root
        .create_branch("fork", d1_id, None)
        .await
        .expect("Lance accepts a detached id as a branch source");
    assert_eq!(
        fork.version().version,
        d1_id,
        "the branch's first manifest keeps the source's detached number"
    );
    assert_eq!(fork.manifest().branch.as_deref(), Some("fork"));
    let branches = root.list_branches().await.unwrap();
    assert_eq!(
        branches["fork"].parent_version, d1_id,
        "`BranchContents` records the detached parent"
    );
    assert!(
        root.checkout_branch("fork").await.is_err(),
        "the branch has no linear manifest, so it has no head to check out"
    );

    let branch_uri = format!("{uri}/tree/fork");
    let explicit = DatasetBuilder::from_uri(&branch_uri)
        .with_version(d1_id)
        .load()
        .await
        .expect("the branch opens by its explicit detached id");
    assert_eq!(rfc0067_ids(&explicit).await, vec!["a1", "a2", "c1"]);

    let transaction = rfc0067_staged_append(&explicit, &["f1"]).await;
    let linear = rfc0067_linear(explicit.clone()).execute(transaction).await;
    assert!(
        linear.is_err(),
        "a linear commit on the fork would take version id + 1, a detached number: {linear:?}"
    );
    let transaction = rfc0067_staged_append(&explicit, &["f1"]).await;
    let chained = rfc_detached_only_commit(explicit, transaction).await;
    assert!(
        lance_table::format::is_detached_version(chained.version().version),
        "a detached commit on the fork chains as on any table"
    );
    assert_eq!(rfc0067_ids(&chained).await, vec!["a1", "a2", "c1", "f1"]);
}

/// Removing an ancestor's ref breaks checkout by its native name, but a
/// registered descendant still reads inherited files from its stored base paths.
#[tokio::test]
async fn native_ref_unlink_keeps_descendant_head_and_fork_point_readable() {
    use object_store::ObjectStoreExt;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("ref-only-retirement.lance");
    let uri = uri.to_str().unwrap();
    let mut root = fresh_dataset(uri).await;
    let version = root.version().version;
    let mut a = root.create_branch("a", version, None).await.unwrap();
    append_guard_row(&mut a, "from-a", 10).await;
    let a_uri = a.uri().to_string();
    let version = a.version().version;
    let mut b = a.create_branch("b", version, None).await.unwrap();
    append_guard_row(&mut b, "from-b", 20).await;
    let b_uri = b.uri().to_string();
    let version = b.version().version;
    let mut c = b.create_branch("c", version, None).await.unwrap();
    let fork_point = c.version().version;
    let fork_rows = rfc_detached_only_values(&c).await;
    assert_eq!(
        fork_rows,
        vec![
            ("alice".to_string(), 1),
            ("bob".to_string(), 2),
            ("from-a".to_string(), 10),
            ("from-b".to_string(), 20),
        ]
    );
    append_guard_row(&mut c, "from-c", 30).await;
    c.create_index_builder(&["value"], IndexType::BTree, &ScalarIndexParams::default())
        .replace(true)
        .await
        .unwrap();
    let head_rows = rfc_detached_only_values(&c).await;
    let bases = c.manifest().base_paths.clone();
    assert!(bases.values().any(|base| base.path == a_uri));
    assert!(bases.values().any(|base| base.path == b_uri));
    let root_path = root.branch_location().find_main().unwrap().path;
    let store = root.object_store(None).await.unwrap();
    drop((root, a, b, c));
    for branch in ["a", "b"] {
        let path = lance::dataset::refs::branch_contents_path(&root_path, branch);
        store.inner.delete(&path).await.unwrap();
    }
    let cold_root = DatasetBuilder::from_uri(uri)
        .with_session(Arc::new(Session::default()))
        .load()
        .await
        .unwrap();
    let refs = cold_root.list_branches().await.unwrap();
    assert_eq!(refs.len(), 1);
    assert!(refs.contains_key("c"));
    assert!(matches!(
        cold_root.checkout_version(("b", fork_point)).await,
        Err(lance::Error::RefNotFound { .. })
    ));
    let cold = cold_root
        .checkout_branch("c")
        .await
        .expect("cold descendant HEAD must open without the parent refs");
    assert_eq!(cold.manifest().base_paths, bases);
    assert_eq!(rfc_detached_only_values(&cold).await, head_rows);
    let mut indexed = cold.scan();
    indexed.project(&["id", "value"]).unwrap();
    indexed.filter("value = 10").unwrap();
    assert!(
        indexed
            .explain_plan(true)
            .await
            .unwrap()
            .contains("ScalarIndexQuery")
    );
    let batch = indexed
        .try_into_batch()
        .await
        .expect("indexed fetch must still read the retired ancestor's data");
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch.column(0).as_string::<i32>().value(0), "from-a");
    let fork = cold
        .checkout_version(fork_point)
        .await
        .expect("descendant fork-point history must open without the parent refs");
    assert_eq!(rfc_detached_only_values(&fork).await, fork_rows);
}

/// Lance 13 refuses a null VALUE inside a packed struct child (the children may be declared
/// nullable) and cannot project a fixed-width child alone, so the stamp-12 `__manifest` keeps its
/// nulls in `record`'s `present` child and scans `record` whole; red at the bump lifting either.
#[tokio::test]
async fn packed_struct_refuses_null_values_and_lone_child_projection_lance_11() {
    let children = arrow_schema::Fields::from(vec![
        Field::new("text", DataType::Utf8, true),
        Field::new("number", DataType::UInt64, true),
    ]);
    let record = Field::new("record", DataType::Struct(children.clone()), false).with_metadata(
        HashMap::from([("lance-encoding:packed".to_string(), "true".to_string())]),
    );
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        record,
    ]));
    let write = |text: StringArray, number: UInt64Array| {
        let record = arrow_array::StructArray::new(
            children.clone(),
            vec![Arc::new(text), Arc::new(number)],
            None,
        );
        let ids = StringArray::from(vec!["a", "b"]);
        let batch =
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ids), Arc::new(record)])
                .unwrap();
        let schema = Arc::clone(&schema);
        async move {
            let dir = tempfile::tempdir().unwrap();
            let reader = RecordBatchIterator::new([Ok(batch)], schema);
            let params = WriteParams {
                data_storage_version: Some(LanceFileVersion::V2_2),
                ..Default::default()
            };
            let result = Dataset::write(reader, dir.path().to_str().unwrap(), Some(params)).await;
            (dir, result)
        }
    };

    let (_dir, refused) = write(
        StringArray::from(vec![Some("x"), None]),
        UInt64Array::from(vec![Some(1u64), Some(2)]),
    )
    .await;
    let error = refused.expect_err("Lance 13 refuses a null inside a packed struct child");
    assert!(
        error
            .to_string()
            .contains("Per-value compression not yet supported for block type Nullable"),
        "{error}"
    );

    let (_dir, written) = write(
        StringArray::from(vec!["x", ""]),
        UInt64Array::from(vec![1u64, 0]),
    )
    .await;
    let dataset = written.expect("null-free children pack");
    let fragments = dataset.get_fragments();
    let file = &fragments[0].metadata().files[0];
    assert_eq!(
        file.column_indices.len(),
        2,
        "the packed struct is one physical column beside `id`: {:?}",
        file.column_indices
    );

    let mut scanner = dataset.scan();
    let child_alone = match scanner.project(&["id", "record.number"]) {
        Ok(_) => scanner.try_into_batch().await.map(|batch| batch.num_rows()),
        Err(error) => Err(error),
    };
    let error = child_alone
        .expect_err("Lance 13 cannot decode a fixed-width child of a packed struct on its own");
    assert!(
        error
            .to_string()
            .contains("invalid variable-width layout for UInt64"),
        "{error}"
    );
    let mut filtered = dataset.scan();
    filtered.project(&["id", "record"]).unwrap();
    filtered.filter("id = 'b'").unwrap();
    let error = filtered.try_into_batch().await.expect_err(
        "Lance 13's default materialization splits the fixed child out of a packed struct",
    );
    assert!(
        error
            .to_string()
            .contains("invalid variable-width layout for UInt64"),
        "{error}"
    );
    let mut late = dataset.scan();
    late.project(&["id", "record"]).unwrap();
    late.filter("id = 'b'").unwrap();
    late.materialization_style(lance::dataset::scanner::MaterializationStyle::AllLate);
    let late_batch = late.try_into_batch().await.unwrap();
    let mut early = dataset.scan();
    early.project(&["id", "record"]).unwrap();
    early.filter("id = 'b'").unwrap();
    early.materialization_style(lance::dataset::scanner::MaterializationStyle::AllEarly);
    let batch = early.try_into_batch().await.unwrap();
    assert_eq!(
        late_batch, batch,
        "both explicit styles retain the whole record"
    );
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch.column(0).as_string::<i32>().value(0), "b");
    let record = batch.column(1).as_struct();
    assert_eq!(record.column(0).as_string::<i32>().value(0), "");
    assert_eq!(
        record
            .column(1)
            .as_primitive::<arrow_array::types::UInt64Type>()
            .value(0),
        0
    );
}

const ROW_IDENTITY_SCHEMA: &str = "node Person {\n    name: String @key\n    age: I32?\n}\n";

fn row_identity_rows(range: std::ops::Range<u64>, age: i32) -> String {
    range
        .map(|index| format!(r#"{{"type":"Person","data":{{"name":"p{index:03}","age":{age}}}}}"#))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Every live row's `(_rowid, _row_last_updated_at_version)` by key.
async fn row_identity_stamps(ds: &Dataset) -> HashMap<String, (u64, u64)> {
    let mut scanner = ds.scan();
    scanner
        .project(&["__id", ROW_ID, ROW_LAST_UPDATED_AT_VERSION])
        .unwrap();
    let batches: Vec<RecordBatch> = scanner
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut out = HashMap::new();
    for batch in batches {
        let ids = batch.column_by_name("__id").unwrap().as_string::<i32>();
        let row_ids = batch
            .column_by_name(ROW_ID)
            .unwrap()
            .as_primitive::<arrow_array::types::UInt64Type>();
        let stamps = batch
            .column_by_name(ROW_LAST_UPDATED_AT_VERSION)
            .unwrap()
            .as_primitive::<arrow_array::types::UInt64Type>();
        for row in 0..batch.num_rows() {
            out.insert(
                ids.value(row).to_string(),
                (row_ids.value(row), stamps.value(row)),
            );
        }
    }
    out
}

/// Every fragment carries both sequences inline and decodable, one entry per
/// physical row (a deleted row keeps its entry; the deletion vector masks it).
/// Returns the fragment count.
fn row_identity_inline_sequences(ds: &Dataset) -> usize {
    let fragments = ds.get_fragments();
    for fragment in &fragments {
        let meta = fragment.metadata();
        let Some(RowIdMeta::Inline(row_id_bytes)) = &meta.row_id_meta else {
            panic!("fragment {} has no inline row id sequence", meta.id);
        };
        let Some(RowDatasetVersionMeta::Inline(stamp_bytes)) = &meta.last_updated_at_version_meta
        else {
            panic!("fragment {} has no inline last-updated sequence", meta.id);
        };
        let row_ids = read_row_ids(&row_id_bytes[..]).unwrap();
        let stamps = read_dataset_versions(&stamp_bytes[..]).unwrap();
        let physical_rows = meta.physical_rows.unwrap() as u64;
        assert_eq!(
            row_ids.len(),
            physical_rows,
            "fragment {}: one row id per physical row",
            meta.id
        );
        assert_eq!(
            stamps.len(),
            physical_rows,
            "fragment {}: one stamp per physical row",
            meta.id
        );
    }
    fragments.len()
}

/// The Lance 13 facts `changes::candidate_scan::row_identity_plan` rests on,
/// through the engine's writers; each assertion names its fact, and a bump
/// that moves one is a design review of the rule, not a test to weaken.
#[tokio::test]
async fn row_identity_discovery_stamps_row_ids_and_rewrites_lance_13() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(
        omnigraph::db::Omnigraph::init(uri, ROW_IDENTITY_SCHEMA)
            .await
            .unwrap(),
    );
    let merge = omnigraph::loader::LoadMode::Replace;
    db.load_with_receipt("main", &row_identity_rows(0..32, 0), merge)
        .await
        .unwrap();
    db.load_with_receipt("main", &row_identity_rows(32..64, 0), merge)
        .await
        .unwrap();
    let loaded = open_pinned_dataset_for_test(&db, "main", "node:Person").await;
    assert!(
        row_identity_inline_sequences(&loaded) >= 2,
        "two loads write at least two fragments"
    );
    let before = row_identity_stamps(&loaded).await;
    assert_eq!(before.len(), 64);

    db.load_with_receipt("main", &row_identity_rows(1..2, 1), merge)
        .await
        .unwrap();
    let updated = open_pinned_dataset_for_test(&db, "main", "node:Person").await;
    row_identity_inline_sequences(&updated);
    let after = row_identity_stamps(&updated).await;
    assert_eq!(
        after["p001"].0, before["p001"].0,
        "an updated row keeps its stable row id"
    );
    assert!(lance_table::format::is_detached_version(
        updated.version().version
    ));
    assert_eq!(
        after["p001"].1,
        loaded.version().version + 1,
        "the stamp is the read manifest's version plus one"
    );
    assert_ne!(
        after["p001"].1,
        updated.version().version,
        "the stamp is not the detached version the commit received"
    );
    for (name, pair) in &before {
        if name != "p001" {
            assert_eq!(
                after[name], *pair,
                "{name}: an untouched row keeps id and stamp"
            );
        }
    }

    db.branch_create("sibling-a").await.unwrap();
    db.branch_create("sibling-b").await.unwrap();
    db.load_with_receipt("sibling-a", &row_identity_rows(2..3, 2), merge)
        .await
        .unwrap();
    db.load_with_receipt("sibling-b", &row_identity_rows(2..3, 3), merge)
        .await
        .unwrap();
    let on_a =
        row_identity_stamps(&open_pinned_dataset_for_test(&db, "sibling-a", "node:Person").await)
            .await;
    let on_b =
        row_identity_stamps(&open_pinned_dataset_for_test(&db, "sibling-b", "node:Person").await)
            .await;
    assert_eq!(
        on_a["p002"].0, on_b["p002"].0,
        "the row id survives both updates"
    );
    assert_eq!(
        on_a["p002"].1, on_b["p002"].1,
        "sibling first commits after one fork stamp the row alike: equality proves a shared \
         row only along one lineage"
    );
    assert_eq!(on_a["p002"].1, updated.version().version + 1);
    assert_ne!(on_a["p002"].1, after["p002"].1);

    db.mutate(
        "main",
        "query d() { match { $x: Person, $x.name = \"p003\" }  delete $x }",
        "d",
        &omnigraph_compiler::ir::ParamMap::new(),
    )
    .await
    .unwrap();
    let deleted = open_pinned_dataset_for_test(&db, "main", "node:Person").await;
    let fragments_before_compaction = row_identity_inline_sequences(&deleted);
    let surviving = row_identity_stamps(&deleted).await;
    assert!(!surviving.contains_key("p003"));
    assert_eq!(surviving.len(), 63);
    for (name, pair) in &surviving {
        assert_eq!(
            after[name], *pair,
            "{name}: a deletion-only commit restamps no surviving row"
        );
    }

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
        "the small fragments must be rewritten: removed {} added {}",
        person.fragments_removed,
        person.fragments_added
    );
    let compacted = open_pinned_dataset_for_test(&db, "main", "node:Person").await;
    assert!(
        row_identity_inline_sequences(&compacted) < fragments_before_compaction,
        "the rewritten fragments keep their sequences inline"
    );
    assert_eq!(
        row_identity_stamps(&compacted).await,
        surviving,
        "compaction carries every live row's id and stamp into the rewritten fragments"
    );
}

/// Issue #1295: a branch merge stages each delete chunk as `_rowid IN (...)`
/// (`exec/merge.rs`, `DeleteIdChunk::delete_expr`), relying on Lance's
/// `TakeOperation::try_from_expr` turning it into a take inside `DeleteJob`:
/// one row read, no data column, no index. The `id IN (...)` form it replaced
/// searches the `id` BTREE and scans the `id` column of every fragment the
/// index does not cover. Measured with Lance's own `analyze_plan` on the scan
/// `DeleteJob::execute_impl` builds (an object-store `IOTracker` does not see
/// the scan scheduler's data reads). Paired with
/// `merge_cost::merge_delete_selects_rows_by_rowid_issue_1295`.
#[tokio::test]
async fn delete_chunk_reads_by_filter_form_issue_1295() {
    use datafusion::prelude::{col, lit};
    use lance::dataset::DeleteBuilder;

    const ROWS: usize = 2000;
    fn batch(prefix: &str) -> (Arc<Schema>, RecordBatch) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("value", DataType::Int32, false),
        ]));
        let ids = (0..ROWS)
            .map(|i| format!("{prefix}-{i}"))
            .collect::<Vec<_>>();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(ids)),
                Arc::new(Int32Array::from((0..ROWS as i32).collect::<Vec<_>>())),
            ],
        )
        .unwrap();
        (schema, batch)
    }
    let params = |mode| WriteParams {
        mode,
        enable_stable_row_ids: true,
        data_storage_version: Some(LanceFileVersion::V2_2),
        ..Default::default()
    };
    for uncovered in [4usize, 16] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().join("t.lance");
        let uri = uri.to_str().unwrap();
        let (schema, first) = batch("covered");
        let mut ds = Dataset::write(
            RecordBatchIterator::new(vec![Ok(first)], schema),
            uri,
            Some(params(WriteMode::Create)),
        )
        .await
        .unwrap();
        ds.create_index(
            &["id"],
            IndexType::BTree,
            None,
            &ScalarIndexParams::default(),
            true,
        )
        .await
        .unwrap();
        for f in 0..uncovered {
            let (schema, rows) = batch(&format!("tail{f}"));
            ds.append(
                RecordBatchIterator::new(vec![Ok(rows)], schema),
                Some(params(WriteMode::Append)),
            )
            .await
            .unwrap();
        }
        for target in ["covered-5", "tail0-5"] {
            let row_id = ds
                .scan()
                .with_row_id()
                .project(&["id"])
                .unwrap()
                .filter(&format!("id = '{target}'"))
                .unwrap()
                .try_into_batch()
                .await
                .unwrap()
                .column_by_name(lance_core::ROW_ID)
                .unwrap()
                .as_primitive::<arrow_array::types::UInt64Type>()
                .value(0);
            for (form, filter) in [
                ("id IN", col("id").in_list(vec![lit(target)], false)),
                (
                    "_rowid IN",
                    col(lance_core::ROW_ID).in_list(vec![lit(row_id)], false),
                ),
            ] {
                let cold = DatasetBuilder::from_uri(uri)
                    .with_session(Arc::new(Session::default()))
                    .load()
                    .await
                    .unwrap();
                // The scan `DeleteJob::execute_impl` runs, measured by Lance.
                let mut scan = cold.scan();
                scan.with_row_id()
                    .project(&[lance_core::ROW_ID])
                    .unwrap()
                    .filter_expr(filter.clone());
                let analyzed = scan.analyze_plan().await.unwrap();
                let deleted = DeleteBuilder::from_expr(Arc::new(cold), filter)
                    .execute_uncommitted()
                    .await
                    .unwrap();
                assert_eq!(deleted.num_deleted_rows, 1, "{form}");
                let read = analyzed
                    .lines()
                    .find(|line| line.trim_start().starts_with("LanceRead:"))
                    .unwrap_or_else(|| panic!("no LanceRead node: {analyzed}"));
                eprintln!(
                    "DELETE   uncovered_fragments={uncovered} target={target:<9} form={form:<9} {read}"
                );
                if form == "_rowid IN" {
                    for metric in [
                        "full_filter=--,",
                        "rows_scanned=1,",
                        "bytes_read=0,",
                        "iops=0,",
                    ] {
                        assert!(
                            read.contains(metric),
                            "Lance no longer takes `_rowid IN` without reading data \
                         ({metric} missing); branch-merge deletes rely on it: {analyzed}"
                        );
                    }
                } else {
                    let fragments_scanned = read
                        .split("fragments_scanned=")
                        .nth(1)
                        .and_then(|rest| rest.split(',').next())
                        .and_then(|value| value.parse::<usize>().ok())
                        .unwrap_or_else(|| panic!("no fragments_scanned metric: {analyzed}"));
                    assert!(
                        fragments_scanned >= uncovered,
                        "an `id IN` delete scanned {fragments_scanned} fragments with {uncovered} \
                     uncovered by the index: {analyzed}"
                    );
                }
            }
        }
    }
}

/// Issue #1264: a native RewriteColumns merge on the unenforced key writes
/// only its non-key assignments, preserving the key index, Blob and vector
/// files, stable row ids and the row versions of unmatched rows.
#[tokio::test]
async fn column_patch_keeps_blob_files_row_ids_and_key_index_coverage_issue_1264() {
    use arrow_array::types::{Int32Type, UInt64Type};
    use lance::dataset::MergeInsertWriteMode;
    use lance::dataset::transaction::UpdateMode;

    const DIM: i32 = 4;
    const ROWS: usize = 8;

    async fn commit_detached(ds: &Dataset, transaction: Transaction) -> Dataset {
        CommitBuilder::new(Arc::new(ds.clone()))
            .with_detached(true)
            .with_skip_auto_cleanup(true)
            .execute(transaction)
            .await
            .unwrap()
    }

    async fn id_coverage(ds: &Dataset) -> Vec<u32> {
        let indices = ds.load_indices().await.unwrap();
        let index = indices
            .iter()
            .find(|index| index.name == "id_idx")
            .expect("the id index");
        index
            .fragment_bitmap
            .as_ref()
            .map(|bitmap| bitmap.iter().collect())
            .unwrap_or_default()
    }

    /// `(id, score, row id, stamp)` per row, and the Blob bytes.
    async fn rows(ds: &Dataset) -> Vec<(String, Option<i32>, u64, u64, Vec<u8>)> {
        let mut scanner = ds.scan();
        scanner.with_row_id();
        scanner.blob_handling(BlobHandling::AllBinary);
        let batch = scanner
            .project(&["id", "score", "content", ROW_LAST_UPDATED_AT_VERSION])
            .unwrap()
            .try_into_batch()
            .await
            .unwrap();
        let ids = batch.column_by_name("id").unwrap().as_string::<i32>();
        let scores = batch
            .column_by_name("score")
            .unwrap()
            .as_primitive::<Int32Type>();
        let row_ids = batch
            .column_by_name(ROW_ID)
            .unwrap()
            .as_primitive::<UInt64Type>();
        let stamps = batch
            .column_by_name(ROW_LAST_UPDATED_AT_VERSION)
            .unwrap()
            .as_primitive::<UInt64Type>();
        let contents = batch.column_by_name("content").unwrap().as_binary::<i64>();
        let mut rows = (0..batch.num_rows())
            .map(|row| {
                (
                    ids.value(row).to_string(),
                    scores.is_valid(row).then(|| scores.value(row)),
                    row_ids.value(row),
                    stamps.value(row),
                    contents.value(row).to_vec(),
                )
            })
            .collect::<Vec<_>>();
        rows.sort();
        rows
    }

    async fn lookup(ds: &Dataset, id: &str) -> Vec<(String, Option<i32>)> {
        let mut scanner = ds.scan();
        scanner.filter(&format!("id = '{id}'")).unwrap();
        let batch = scanner
            .project(&["id", "score"])
            .unwrap()
            .try_into_batch()
            .await
            .unwrap();
        let ids = batch.column_by_name("id").unwrap().as_string::<i32>();
        let scores = batch
            .column_by_name("score")
            .unwrap()
            .as_primitive::<Int32Type>();
        (0..batch.num_rows())
            .map(|row| {
                (
                    ids.value(row).to_string(),
                    scores.is_valid(row).then(|| scores.value(row)),
                )
            })
            .collect()
    }

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("patch.lance");
    let uri = uri.to_str().unwrap();
    let mut pk = HashMap::new();
    pk.insert(LANCE_UNENFORCED_PRIMARY_KEY.to_string(), "true".to_string());
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false).with_metadata(pk),
        Field::new("score", DataType::Int32, true),
        lance::blob::blob_field("content", true),
        Field::new(
            "emb",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), DIM),
            true,
        ),
    ]));
    let ids = (0..ROWS).map(|row| format!("k{row}")).collect::<Vec<_>>();
    let mut content = BlobArrayBuilder::new(ROWS);
    for row in 0..ROWS {
        content.push_bytes(vec![row as u8; 64 * 1024]).unwrap();
    }
    let emb = arrow_array::FixedSizeListArray::try_new(
        Arc::new(Field::new("item", DataType::Float32, true)),
        DIM,
        Arc::new(Float32Array::from(
            (0..ROWS * DIM as usize)
                .map(|value| value as f32)
                .collect::<Vec<_>>(),
        )),
        None,
    )
    .unwrap();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(ids.clone())),
            Arc::new(Int32Array::from(vec![None::<i32>; ROWS])),
            content.finish().unwrap(),
            Arc::new(emb),
        ],
    )
    .unwrap();
    let mut base = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: true,
            data_storage_version: Some(LanceFileVersion::V2_2),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    base.create_index(
        &["id"],
        IndexType::Scalar,
        Some("id_idx".to_string()),
        &ScalarIndexParams::default(),
        false,
    )
    .await
    .unwrap();
    assert_eq!(base.get_fragments().len(), 1);
    let fragment = base.get_fragments()[0].metadata().clone();
    assert_eq!(id_coverage(&base).await, vec![fragment.id as u32]);
    let score_field = base.schema().field("score").unwrap().id as u32;
    let before = rows(&base).await;

    // Stage the patch of two rows, as the engine's KnownPresentColumnPatch does.
    let source_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("score", DataType::Int32, true),
    ]));
    let source = RecordBatch::try_new(
        source_schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["k2", "k5"])),
            Arc::new(Int32Array::from(vec![Some(20), Some(50)])),
        ],
    )
    .unwrap();
    let mut builder =
        MergeInsertBuilder::try_new(Arc::new(base.clone()), vec!["id".into()]).unwrap();
    builder.when_matched(WhenMatched::UpdateAll);
    builder.when_not_matched(WhenNotMatched::DoNothing);
    builder.write_mode(MergeInsertWriteMode::RewriteColumns);
    builder.conflict_retries(0);
    let staged = builder
        .try_build()
        .unwrap()
        .execute_uncommitted(lance_datafusion::utils::reader_to_stream(Box::new(
            RecordBatchIterator::new(vec![Ok(source)], source_schema),
        )))
        .await
        .unwrap();
    assert_eq!(staged.stats.num_updated_rows, 2);
    assert_eq!(staged.stats.num_inserted_rows, 0);
    let Operation::Update {
        removed_fragment_ids,
        updated_fragments,
        new_fragments,
        fields_modified,
        update_mode,
        inserted_rows_filter,
        updated_fragment_offsets,
        ..
    } = &staged.transaction.operation
    else {
        panic!("a column patch stages an Update");
    };
    assert!(removed_fragment_ids.is_empty() && new_fragments.is_empty());
    assert_eq!(update_mode, &Some(UpdateMode::RewriteColumns));
    assert!(inserted_rows_filter.is_none());
    assert!(updated_fragment_offsets.is_some());
    assert_eq!(updated_fragments.len(), 1);
    let patched = &updated_fragments[0];
    assert_eq!(patched.id, fragment.id);
    assert_eq!(
        patched.files.len(),
        fragment.files.len() + 1,
        "the patch attaches one data file"
    );
    for (old, new) in fragment.files.iter().zip(&patched.files) {
        assert_eq!(old.path, new.path, "the existing data files are kept");
    }
    assert_eq!(
        patched.files.last().unwrap().fields.as_ref(),
        &[score_field as i32],
        "the patch only writes the assigned column"
    );
    assert_eq!(fields_modified.as_slice(), &[score_field]);
    let kept = commit_detached(&base, staged.transaction).await;
    assert_eq!(id_coverage(&kept).await, vec![fragment.id as u32]);
    let after = rows(&kept).await;
    for (old, new) in before.iter().zip(&after) {
        assert_eq!(old.0, new.0);
        assert_eq!(old.2, new.2, "{}: the row keeps its stable row id", old.0);
        assert_eq!(old.4, new.4, "{}: the Blob bytes are unchanged", old.0);
        if old.0 == "k2" || old.0 == "k5" {
            assert_eq!(
                new.3,
                base.version().version + 1,
                "{}: a patched row is stamped with the read version plus one",
                old.0
            );
        } else {
            assert_eq!(old.1, new.1);
            assert_eq!(old.3, new.3, "{}: an unpatched row keeps its stamp", old.0);
        }
    }
    assert_eq!(after[2].1, Some(20));
    assert_eq!(after[5].1, Some(50));
    for id in &ids {
        let expected = match id.as_str() {
            "k2" => Some(20),
            "k5" => Some(50),
            _ => None,
        };
        assert_eq!(
            lookup(&kept, id).await,
            vec![(id.clone(), expected)],
            "{id}: the kept index finds the row once, with its patched value"
        );
    }
}

// ─── Scalar index kinds beside BTREE: BITMAP, LABEL_LIST and NGRAM ──────────
//
// `@index` builds a BITMAP for an enum or `Bool`, a LABEL_LIST for a list and
// an NGRAM beside the BTREE of a String (the GQ 3 RFC, section
// 4, docs/dev/lance.md). The engine pushes the predicates below to Lance
// unchanged and relies on Lance's scanner returning the scan's rows with or
// without the index; these guards pin that per kind on a stable-row-ID V2_2
// table with an unindexed tail fragment, as graph tables are written.

/// A V2_2 table of `id`, an enum-like `status`, a `flag`, a `tags` list and a
/// free `text`, every value column nullable, with `indexes` built on the first
/// fragment and a second fragment appended after them.
async fn scalar_kind_dataset(uri: &str, indexes: &[(&str, IndexType, &str)]) -> Dataset {
    use arrow_array::builder::{BooleanBuilder, ListBuilder, StringBuilder};

    type Row = (
        &'static str,
        Option<&'static str>,
        Option<bool>,
        Option<&'static [Option<&'static str>]>,
        Option<&'static str>,
    );
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("status", DataType::Utf8, true),
        Field::new("flag", DataType::Boolean, true),
        Field::new(
            "tags",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            true,
        ),
        Field::new("text", DataType::Utf8, true),
    ]));
    let batch = |rows: &[Row]| {
        let mut status = StringBuilder::new();
        let mut flag = BooleanBuilder::new();
        let mut tags = ListBuilder::new(StringBuilder::new());
        let mut text = StringBuilder::new();
        for (_, s, f, t, x) in rows {
            status.append_option(*s);
            flag.append_option(*f);
            match t {
                Some(items) => {
                    for item in *items {
                        tags.values().append_option(*item);
                    }
                    tags.append(true);
                }
                None => tags.append(false),
            }
            text.append_option(*x);
        }
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(
                    rows.iter().map(|row| row.0).collect::<Vec<_>>(),
                )),
                Arc::new(status.finish()),
                Arc::new(flag.finish()),
                Arc::new(tags.finish()),
                Arc::new(text.finish()),
            ],
        )
        .unwrap()
    };
    let indexed: &[Row] = &[
        (
            "r1",
            Some("active"),
            Some(true),
            Some(&[Some("rust"), Some("db")]),
            Some("Hello World"),
        ),
        (
            "r2",
            Some("archived"),
            Some(false),
            Some(&[Some("go")]),
            Some("hello there"),
        ),
        ("r3", None, None, None, None),
        ("r4", Some("draft"), Some(true), Some(&[]), Some("a-b c")),
        (
            "r5",
            Some("active"),
            Some(false),
            Some(&[None, Some("db")]),
            Some("café crème"),
        ),
        (
            "r6",
            Some("archived"),
            None,
            Some(&[None]),
            Some("WORLDWIDE web"),
        ),
    ];
    let mut dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch(indexed))], schema.clone()),
        uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: true,
            data_storage_version: Some(LanceFileVersion::V2_2),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    for (column, index_type, name) in indexes {
        dataset
            .create_index(
                &[column],
                *index_type,
                Some(name.to_string()),
                &ScalarIndexParams::default(),
                true,
            )
            .await
            .unwrap();
    }
    let tail: &[Row] = &[
        (
            "t1",
            Some("active"),
            Some(true),
            Some(&[Some("rust")]),
            Some("hello world again"),
        ),
        ("t2", None, None, None, None),
    ];
    dataset
        .append(
            RecordBatchIterator::new(vec![Ok(batch(tail))], schema.clone()),
            Some(WriteParams {
                mode: WriteMode::Append,
                data_storage_version: Some(LanceFileVersion::V2_2),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    dataset
}

/// The ids `filter` selects, with and without scalar indexes, and the plan of
/// the indexed scan.
async fn scalar_kind_select(
    dataset: &Dataset,
    filter: datafusion::prelude::Expr,
) -> (Vec<String>, Vec<String>, String) {
    let ids = |use_index: bool| {
        let filter = filter.clone();
        async move {
            let mut scanner = dataset.scan();
            scanner.project(&["id"]).unwrap();
            scanner.filter_expr(filter);
            scanner.use_scalar_index(use_index);
            let plan = scanner.explain_plan(true).await.unwrap();
            let batches: Vec<RecordBatch> = scanner
                .try_into_stream()
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            let mut ids: Vec<String> = batches
                .iter()
                .flat_map(|batch| {
                    let column = batch.column_by_name("id").unwrap().as_string::<i32>();
                    (0..batch.num_rows())
                        .map(|row| column.value(row).to_string())
                        .collect::<Vec<_>>()
                })
                .collect();
            ids.sort();
            (ids, plan)
        }
    };
    let (indexed, plan) = ids(true).await;
    let (scanned, _) = ids(false).await;
    (indexed, scanned, plan)
}

fn scalar_kind_ids(ids: &[&str]) -> Vec<String> {
    ids.iter().map(|id| id.to_string()).collect()
}

/// A BITMAP index answers equality, inequality, `IN`, ranges, `IS NULL` and a
/// Boolean test exactly through Lance's sargable parser, keeps null rows out
/// of `!=` and of a negated equality, and leaves the appended tail to the
/// scan. The engine builds a BITMAP, not a BTREE, for an enum or `Bool`
/// property on the strength of this guard.
#[tokio::test]
async fn bitmap_answers_equality_ranges_membership_and_nulls_exactly() {
    use datafusion::prelude::{col, lit};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("bitmap.lance");
    let dataset = scalar_kind_dataset(
        uri.to_str().unwrap(),
        &[
            ("status", IndexType::Bitmap, "status_bitmap"),
            ("flag", IndexType::Bitmap, "flag_bitmap"),
        ],
    )
    .await;
    let cases: Vec<(datafusion::prelude::Expr, &str, &[&str])> = vec![
        (
            col("status").eq(lit("active")),
            "status_bitmap",
            &["r1", "r5", "t1"],
        ),
        (
            col("status").not_eq(lit("active")),
            "status_bitmap",
            &["r2", "r4", "r6"],
        ),
        (
            datafusion::prelude::not(col("status").eq(lit("active"))),
            "status_bitmap",
            &["r2", "r4", "r6"],
        ),
        (
            col("status").in_list(vec![lit("draft"), lit("archived")], false),
            "status_bitmap",
            &["r2", "r4", "r6"],
        ),
        (
            col("status").lt(lit("b")),
            "status_bitmap",
            &["r1", "r2", "r5", "r6", "t1"],
        ),
        (col("status").is_null(), "status_bitmap", &["r3", "t2"]),
        (
            col("status").is_not_null(),
            "status_bitmap",
            &["r1", "r2", "r4", "r5", "r6", "t1"],
        ),
        (
            col("flag").eq(lit(true)),
            "flag_bitmap",
            &["r1", "r4", "t1"],
        ),
        (col("flag").eq(lit(false)), "flag_bitmap", &["r2", "r5"]),
        (col("flag").not_eq(lit(true)), "flag_bitmap", &["r2", "r5"]),
        (col("flag").is_null(), "flag_bitmap", &["r3", "r6", "t2"]),
    ];
    for (filter, index, expected) in cases {
        let (indexed, scanned, plan) = scalar_kind_select(&dataset, filter.clone()).await;
        assert_eq!(
            indexed,
            scalar_kind_ids(expected),
            "{filter} through the index"
        );
        assert_eq!(
            scanned, indexed,
            "{filter}: the index must select the scan's rows"
        );
        assert!(
            plan.contains(index),
            "{filter} must be served by `{index}`:\n{plan}"
        );
    }
}

/// A LABEL_LIST index answers `array_has(list, value)` exactly, the
/// membership the engine pushes for `value in $x.list`: a list holding a null
/// item still matches its other items, a null or empty list never matches,
/// and a negated membership keeps the null list out. A null needle is not
/// answered by the index (Lance leaves it to the scan). The appended tail is
/// scanned.
#[tokio::test]
async fn label_list_answers_list_membership_exactly_and_never_matches_a_null() {
    use datafusion::functions_nested::expr_fn::array_has;
    use datafusion::prelude::{col, lit};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("label_list.lance");
    let dataset = scalar_kind_dataset(
        uri.to_str().unwrap(),
        &[("tags", IndexType::LabelList, "tags_label_list")],
    )
    .await;
    let cases: Vec<(datafusion::prelude::Expr, bool, &[&str])> = vec![
        (array_has(col("tags"), lit("rust")), true, &["r1", "t1"]),
        (array_has(col("tags"), lit("db")), true, &["r1", "r5"]),
        (array_has(col("tags"), lit("missing")), true, &[]),
        (
            datafusion::prelude::not(array_has(col("tags"), lit("db"))),
            true,
            &["r2", "r4", "r6", "t1"],
        ),
        (
            array_has(
                col("tags"),
                lit(datafusion::scalar::ScalarValue::Utf8(None)),
            ),
            false,
            &[],
        ),
    ];
    for (filter, uses_index, expected) in cases {
        let (indexed, scanned, plan) = scalar_kind_select(&dataset, filter.clone()).await;
        assert_eq!(
            indexed,
            scalar_kind_ids(expected),
            "{filter} through the index"
        );
        assert_eq!(
            scanned, indexed,
            "{filter}: the index must select the scan's rows"
        );
        assert_eq!(
            plan.contains("tags_label_list"),
            uses_index,
            "{filter}: index use\n{plan}"
        );
    }
}

/// Lance 13's NGRAM prepper (`TEXT_PREPPER`) lowercases a value and then
/// ASCII-folds it, so a character that lowercases to itself and folds to
/// capitals yields a trigram with capitals: `x™` prepares to `xTM`.
/// `ngram_to_token` maps only lowercase letters and
/// digits, and maps a capital with wrapping `u8` arithmetic: a release build
/// wraps, alike when it builds the index and when it searches it, and Lance
/// rechecks every candidate, so rows stay exact; a debug build's overflow
/// checks and `debug_assert!` panic. The workspace builds lance-index's
/// arithmetic as a release build does (`Cargo.toml`), so the index builds
/// over such values here and `contains` returns the scan's rows. When the
/// first assertion goes red, the prepper folds before lowercasing: drop that
/// profile override.
#[tokio::test]
async fn ngram_maps_a_folded_capital_trigram_by_wrapping() {
    use datafusion::functions::expr_fn::contains;
    use datafusion::prelude::{col, lit};
    use lance_index::scalar::ngram::{NGRAM_TOKENIZER, TEXT_PREPPER};
    use lance_tokenizer::TokenStream;

    let prepared = |text: &str| -> Vec<String> {
        let mut prepper = TEXT_PREPPER.clone();
        let mut tokenizer = NGRAM_TOKENIZER.clone();
        let mut out = Vec::new();
        let mut raw = prepper.token_stream(text);
        while raw.advance() {
            let mut trigrams = tokenizer.token_stream(&raw.token().text);
            while trigrams.advance() {
                out.push(trigrams.token().text.clone());
            }
        }
        out
    };
    assert_eq!(prepared("x\u{2122}"), ["xTM"]);
    assert_eq!(prepared("d\u{2122}n"), ["dTM", "TMn"]);

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("ngram_capitals.lance");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("text", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["r1", "r2", "r3"])),
            Arc::new(StringArray::from(vec![
                Some("x\u{2122} vitamin"),
                Some("brand\u{2122}name"),
                Some("plain xtm text"),
            ])),
        ],
    )
    .unwrap();
    let mut dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        uri.to_str().unwrap(),
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: true,
            data_storage_version: Some(LanceFileVersion::V2_2),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    dataset
        .create_index(
            &["text"],
            IndexType::NGram,
            Some("text_ngram".into()),
            &ScalarIndexParams::default(),
            true,
        )
        .await
        .unwrap();
    for (needle, expected) in [
        ("x\u{2122} vit", &["r1"][..]),
        ("d\u{2122}n", &["r2"][..]),
        ("xtm", &["r3"][..]),
    ] {
        let (indexed, scanned, plan) =
            scalar_kind_select(&dataset, contains(col("text"), lit(needle))).await;
        assert_eq!(indexed, scalar_kind_ids(expected), "contains `{needle}`");
        assert_eq!(scanned, indexed, "contains `{needle}`");
        assert!(
            plan.contains("text_ngram"),
            "contains `{needle}` probes the index:\n{plan}"
        );
    }
}

/// An NGRAM index answers `contains(text, needle)` with a candidate superset:
/// it indexes the lowercased, ASCII-folded alphanumeric trigrams of each value,
/// so a needle that differs from the value only in case or accents is a
/// candidate, and Lance rechecks every candidate with the case-sensitive
/// `contains`. A needle of fewer than three characters is not sent to the
/// index. A null value never matches, and a negated `contains` is not
/// answered by the index.
///
/// A needle of three or more characters with no alphanumeric trigram (`a-b`,
/// `o W`) is sent to the index, which yields no token: Lance 13's filtered
/// read then read only the guaranteed set and returned no row of an indexed
/// fragment, which the engine worked around by rewriting the needle. Lance 15
/// rechecks that result, so the engine sends every needle as `contains` and
/// this guard requires the index to return the scan's rows for it.
#[tokio::test]
async fn ngram_returns_a_case_folded_superset_that_lance_rechecks() {
    use datafusion::functions::expr_fn::contains;
    use datafusion::prelude::{col, lit};

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("ngram.lance");
    let dataset = scalar_kind_dataset(
        uri.to_str().unwrap(),
        &[("text", IndexType::NGram, "text_ngram")],
    )
    .await;
    let cases: Vec<(datafusion::prelude::Expr, bool, &[&str])> = vec![
        (contains(col("text"), lit("World")), true, &["r1"]),
        (contains(col("text"), lit("world")), true, &["t1"]),
        (contains(col("text"), lit("WORLD")), true, &["r6"]),
        (contains(col("text"), lit("hello")), true, &["r2", "t1"]),
        (contains(col("text"), lit("cafe")), true, &[]),
        (contains(col("text"), lit("café")), true, &["r5"]),
        (contains(col("text"), lit("zzz")), true, &[]),
        (contains(col("text"), lit("lo")), false, &["r1", "r2", "t1"]),
        (
            datafusion::prelude::not(contains(col("text"), lit("hello"))),
            false,
            &["r1", "r4", "r5", "r6"],
        ),
    ];
    for (filter, uses_index, expected) in cases {
        let (indexed, scanned, plan) = scalar_kind_select(&dataset, filter.clone()).await;
        assert_eq!(
            indexed,
            scalar_kind_ids(expected),
            "{filter} through the index"
        );
        assert_eq!(
            scanned, indexed,
            "{filter}: the index must select the scan's rows"
        );
        assert_eq!(
            plan.contains("text_ngram"),
            uses_index,
            "{filter}: index use\n{plan}"
        );
    }
    for (needle, expected) in [("a-b", &["r4"][..]), ("o W", &["r1"][..])] {
        let (indexed, scanned, plan) =
            scalar_kind_select(&dataset, contains(col("text"), lit(needle))).await;
        assert_eq!(
            scanned,
            scalar_kind_ids(expected),
            "contains `{needle}` by the scan"
        );
        assert!(
            plan.contains("text_ngram"),
            "contains `{needle}` reaches the index:\n{plan}"
        );
        assert_eq!(
            indexed,
            scalar_kind_ids(expected),
            "a trigram-less needle `{needle}` through the index returns the scan's rows"
        );
    }
}

// --- Guard: an untrainable vector column is `Error::Unprocessable` ---------
//
// `TableStore::stage_index_fold` rebuilds a lagging vector index
// whole and skips, as pending index work, exactly the column Lance cannot
// train: it matches the typed `lance::Error::Unprocessable` of the uncommitted
// build and treats every other failure as an error, so a storage fault during
// a rebuild is never reported as a column that "cannot train". Lance 13 raises
// `Unprocessable` only from vector training (`train_kmeans` and the PQ
// trainers), when the finite, non-null vectors are fewer than the centroids to
// train; a column whose vectors are all null or all non-finite has none. A
// column with at least one such vector builds, even with fewer vectors than
// partitions. When this goes red the variant or the training rule moved:
// re-derive the fold's skip from the new one before changing the test.
#[tokio::test]
async fn vector_index_build_without_trainable_vectors_is_unprocessable_lance_13() {
    use arrow_array::{BooleanArray, FixedSizeListArray, Float32Array};
    use lance::index::vector::VectorIndexParams;
    use lance_linalg::distance::MetricType;

    const DIMENSION: usize = 4;
    const ROWS: usize = 8;

    /// A nullable vector column whose first `valid` rows are non-null and
    /// hold `value` in every component.
    async fn vector_dataset(uri: &str, valid: usize, value: f32) -> Dataset {
        let item = Arc::new(Field::new("item", DataType::Float32, true));
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(
                "vector",
                DataType::FixedSizeList(item.clone(), DIMENSION as i32),
                true,
            ),
        ]));
        let validity = BooleanArray::from((0..ROWS).map(|row| row < valid).collect::<Vec<_>>());
        let vectors = FixedSizeListArray::new(
            item,
            DIMENSION as i32,
            Arc::new(Float32Array::from(vec![value; ROWS * DIMENSION])),
            Some(validity.values().clone().into()),
        );
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from_iter_values(0..ROWS as i32)),
                Arc::new(vectors),
            ],
        )
        .unwrap();
        Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch)], schema),
            uri,
            Some(WriteParams {
                mode: WriteMode::Create,
                enable_stable_row_ids: true,
                data_storage_version: Some(LanceFileVersion::V2_2),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
    }

    let dir = tempfile::tempdir().unwrap();
    for (name, valid, value, partitions, trainable) in [
        ("every vector null", 0, 1.0, 1, false),
        ("every vector non-finite", ROWS, f32::NAN, 1, false),
        ("one vector", 1, 1.0, 1, true),
        ("fewer vectors than partitions", 3, 1.0, 4, true),
    ] {
        let uri = format!(
            "{}/{}.lance",
            dir.path().to_str().unwrap(),
            name.replace(' ', "_")
        );
        let mut ds = vector_dataset(&uri, valid, value).await;
        let params = VectorIndexParams::ivf_flat(partitions, MetricType::L2);
        let built = ds
            .create_index_builder(&["vector"], IndexType::Vector, &params)
            .name("vector_idx".to_string())
            .replace(true)
            .execute_uncommitted()
            .await;
        match built {
            Ok(_) => assert!(trainable, "{name}: Lance built an index it cannot train"),
            Err(error) => {
                assert!(!trainable, "{name}: {error}");
                assert!(
                    matches!(error, lance::Error::Unprocessable { .. }),
                    "{name}: an untrainable column must surface as Unprocessable: {error:?}"
                );
            }
        }
    }
}

/// Lance records the source branch's absolute URI as the base of a new branch and reads
/// the inherited files there, so a copy of the dataset reads them at the original path.
/// `omnigraph_core::branch_base` puts the opened root there instead. When this fails,
/// Lance may record relative addresses: keep the rule for the branches made before that.
#[tokio::test]
async fn stock_branch_base_records_the_absolute_source_uri_issue_1233() {
    let dir = tempfile::tempdir().unwrap();
    let [original, copy] = ["original", "copy"].map(|name| dir.path().join(name));
    let mut root = fresh_dataset(original.to_str().unwrap()).await;
    let version = root.version().version;
    let mut first = root.create_branch("first", version, None).await.unwrap();
    first.create_branch("second", version, None).await.unwrap();
    let recorded = async |name: &str| {
        let branch = root.checkout_branch(name).await.unwrap();
        let bases = branch.manifest().base_paths.values().cloned();
        let mut bases: Vec<_> = bases.map(|base| (base.name, base.path)).collect();
        bases.sort();
        bases
    };
    let (main, tree) = (root.uri(), format!("{}/tree/first", root.uri()));
    assert_eq!(recorded("first").await, [(None, main.to_owned())]);
    assert_eq!(
        recorded("second").await,
        [(None, main.to_owned()), (Some("first".to_owned()), tree)]
    );

    std::fs::rename(&original, &copy).unwrap();
    let moved = DatasetBuilder::from_uri(copy.to_str().unwrap())
        .with_branch("second", None)
        .with_session(Arc::new(Session::default()))
        .load()
        .await
        .unwrap();
    let error = moved.scan().try_into_batch().await.unwrap_err().to_string();
    assert!(error.contains(original.to_str().unwrap()), "{error}");
}

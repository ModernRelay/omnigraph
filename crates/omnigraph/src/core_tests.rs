//! Tests of `omnigraph-core` code that need engine items (`Omnigraph`,
//! `TableStore`, `seams::FailScenario`), so they live on the engine side.

mod fts_compat_tests {
    use std::sync::Arc;

    use lance::Dataset;
    use lance_table::format::IndexMetadata;

    use crate::error::OmniError;
    use crate::table_store::fts_compat::{
        CERTIFICATE_FILE, MAX_CERTIFICATE_BYTES, certificate_path, verify_index,
    };

    #[tokio::test]
    async fn certificate_file_is_bounded_and_follows_shallow_clone_ownership() {
        use arrow_array::{RecordBatch, StringArray};
        use arrow_schema::{DataType, Field, Schema};
        use lance::{
            dataset::{DEFAULT_INDEX_CACHE_SIZE, DEFAULT_METADATA_CACHE_SIZE},
            index::DatasetIndexExt,
            io::ObjectStoreRegistry,
            session::Session,
        };
        use object_store::ObjectStoreExt;

        use crate::{storage_layer::IndexBuildSpec, table_store::TableStore};

        async fn assert_native_siblings(dataset: &Dataset, index: &IndexMetadata) {
            let parent = certificate_path(dataset, index).unwrap().parent().unwrap();
            let store = dataset.object_store(index.base_id).await.unwrap();
            for file in index.files.as_ref().unwrap() {
                let meta = store
                    .inner
                    .head(&parent.clone().join(file.path.as_str()))
                    .await
                    .unwrap();
                assert_eq!(meta.size, file.size_bytes, "native sibling {}", file.path);
            }
        }

        let directory = tempfile::tempdir().unwrap();
        let uri = directory.path().join("source.lance");
        let uri = uri.to_str().unwrap();
        // Local-file clients (and their counters) are pooled by registry, not
        // dataset path. Isolate I/O accounting while retaining normal caches.
        let session = Arc::new(Session::new(
            DEFAULT_INDEX_CACHE_SIZE,
            DEFAULT_METADATA_CACHE_SIZE,
            Arc::new(ObjectStoreRegistry::default()),
        ));
        let store = TableStore::new(uri, session);
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("body", DataType::Utf8, false)])),
            vec![Arc::new(StringArray::from(vec!["organism"]))],
        )
        .unwrap();
        TableStore::write_dataset(uri, batch).await.unwrap();
        // The low-level bootstrap writer intentionally returns a zero-cache
        // control session. Read through the engine's normal data-table opener
        // and graph-scoped data session before testing warm query behavior.
        let dataset = store.open_dataset_head(uri, None).await.unwrap();
        let staged = store
            .stage_create_indices(
                &dataset,
                &[IndexBuildSpec::FullText {
                    column: "body".into(),
                }],
                &crate::table_store::MaintenanceBudget::default(),
            )
            .await
            .unwrap();
        let (mut dataset, _) = store
            .commit_staged_exact(Arc::new(dataset), staged)
            .await
            .unwrap();
        let index = dataset.load_indices().await.unwrap()[0].clone();
        // Lance wrote the native files independently of certificate_path. A
        // wrong mirror must not pass just because our writer and reader agree.
        assert_native_siblings(&dataset, &index).await;
        let object_store = dataset.object_store(None).await.unwrap();
        let path = certificate_path(&dataset, &index).unwrap();
        let pooled_reader = TableStore::new(
            uri,
            crate::lance_access::LanceAccessContext::new().data_session(),
        )
        .open_dataset_head(uri, None)
        .await
        .unwrap();
        let pooled_store = pooled_reader.object_store(None).await.unwrap();
        assert!(!Arc::ptr_eq(&object_store, &pooled_store));
        object_store.io_stats_incremental();
        verify_index(&dataset, &index).await.unwrap();
        assert!(object_store.io_stats_incremental().read_iops > 0);
        verify_index(&dataset, &index).await.unwrap();
        // Another graph's pooled client must not contaminate these counters.
        // Keep this deterministic instead of relying on parallel test timing.
        pooled_store.read_one_all(&path).await.unwrap();
        let warm = object_store.io_stats_incremental();
        assert_eq!((warm.read_iops, warm.write_iops), (0, 0));

        // Native local read_iops excludes file metadata/open calls. Lance's
        // test scheme uses CloudObjectReader over the same files, exposing
        // both the HEAD and payload GET through its existing object-store tracker.
        let file_uri = url::Url::from_file_path(uri).unwrap().to_string();
        // forbidden-api-allow: test-only native reader seam to count certificate HEAD and GET separately.
        let cloud_reader = Dataset::open(&file_uri.replacen("file:", "file-object-store:", 1))
            .await
            .unwrap();
        let tracked_store = cloud_reader.object_store(None).await.unwrap();
        assert!(!tracked_store.has_direct_local_paths());
        tracked_store.io_stats_incremental();
        verify_index(&cloud_reader, &index).await.unwrap();
        let cold = tracked_store.io_stats_incremental();
        let methods: Vec<_> = cold.requests.iter().map(|request| request.method).collect();
        // Lance labels get_opts with its HEAD flag separately from a payload
        // read. The second request must span exactly the validated extent.
        assert_eq!(methods, vec!["head", "get_opts"], "HEAD then payload GET");
        let certificate_bytes = index
            .files
            .as_ref()
            .unwrap()
            .iter()
            .find(|file| file.path == CERTIFICATE_FILE)
            .unwrap()
            .size_bytes;
        assert_eq!(cold.requests[0].range, None);
        assert_eq!(cold.requests[1].range, Some(0..certificate_bytes));
        assert!(cold.requests.iter().all(|request| request.path == path));
        verify_index(&cloud_reader, &index).await.unwrap();
        assert!(tracked_store.io_stats_incremental().requests.is_empty());

        // A changed certificate inventory or artifact cannot borrow the warm
        // proof even when its immutable UUID is unchanged.
        for changed_certificate in [false, true] {
            let mut changed = index.clone();
            changed
                .files
                .as_mut()
                .unwrap()
                .iter_mut()
                .find(|file| (file.path == CERTIFICATE_FILE) == changed_certificate)
                .unwrap()
                .size_bytes += 1;
            assert!(matches!(
                verify_index(&dataset, &changed).await,
                Err(OmniError::FullTextIndexRebuildRequired { .. })
            ));
        }

        let original = object_store.read_one_all(&path).await.unwrap();

        let clone_uri = directory.path().join("source.lance/tree/certificate-clone");
        let version = dataset.version().version;
        crate::storage_layer::lance_clone::create_branch(
            &mut dataset,
            "certificate-clone",
            version,
            None,
        )
        .await
        .unwrap();
        let mut cloned = dataset.checkout_branch("certificate-clone").await.unwrap();
        assert_ne!(cloned.uri(), dataset.uri());
        let clone_index = cloned.load_indices().await.unwrap()[0].clone();
        assert_eq!(clone_index.uuid, index.uuid);
        assert!(Arc::ptr_eq(&cloned.session(), &dataset.session()));
        let base_id = clone_index
            .base_id
            .expect("shallow clone must reference its source base");
        assert!(
            !clone_uri
                .join("_indices")
                .join(index.uuid.to_string())
                .join(CERTIFICATE_FILE)
                .exists()
        );
        // A different dataset URI sharing the same session and index UUID
        // must acquire its own proof. Failures must not be cached either.
        object_store.inner.delete(&path).await.unwrap();
        assert!(matches!(
            verify_index(&cloned, &clone_index).await,
            Err(OmniError::FullTextIndexRebuildRequired { .. })
        ));
        object_store.put(&path, &original).await.unwrap();
        verify_index(&cloned, &clone_index).await.unwrap();
        assert_native_siblings(&cloned, &clone_index).await;
        // Both public BasePath shapes must resolve the same immutable file.
        let base = Arc::make_mut(&mut cloned.manifest)
            .base_paths
            .get_mut(&base_id)
            .unwrap();
        assert!(base.is_dataset_root);
        base.path.push_str("/_indices");
        base.is_dataset_root = false;
        verify_index(&cloned, &clone_index).await.unwrap();
        assert_native_siblings(&cloned, &clone_index).await;

        for (case, payload) in [
            ("truncated", original[..original.len() - 1].to_vec()),
            (
                "oversized despite small inventory",
                vec![b' '; MAX_CERTIFICATE_BYTES as usize + 1],
            ),
            (
                "invalid JSON at exact recorded size",
                vec![b'x'; original.len()],
            ),
            (
                "invalid UTF-8 at exact recorded size",
                vec![0xff; original.len()],
            ),
        ] {
            object_store.put(&path, &payload).await.unwrap();
            // These deliberate out-of-band rewrites violate immutable-file
            // ownership. Reopening models their first observation by a reader.
            // forbidden-api-allow: test-only cold reader must revalidate deliberately corrupted certificate bytes.
            let cold = Dataset::open(uri).await.unwrap();
            assert!(
                matches!(
                    verify_index(&cold, &index).await,
                    Err(OmniError::FullTextIndexRebuildRequired { .. })
                ),
                "accepted {case}"
            );
            object_store.put(&path, &original).await.unwrap();
            verify_index(&cold, &index).await.unwrap();
        }
        object_store.put(&path, &original).await.unwrap();
        verify_index(&dataset, &index).await.unwrap();

        let mut missing_reference = index.clone();
        missing_reference
            .files
            .as_mut()
            .unwrap()
            .retain(|file| file.path != CERTIFICATE_FILE);
        assert!(matches!(
            verify_index(&dataset, &missing_reference).await,
            Err(OmniError::FullTextIndexRebuildRequired { .. })
        ));
        object_store.inner.delete(&path).await.unwrap();
        // forbidden-api-allow: test-only cold reader must observe deliberate certificate deletion.
        let cold = Dataset::open(uri).await.unwrap();
        assert!(matches!(
            verify_index(&cold, &index).await,
            Err(OmniError::FullTextIndexRebuildRequired { .. })
        ));
        let cold_clone = cold.checkout_branch("certificate-clone").await.unwrap();
        assert!(matches!(
            verify_index(&cold_clone, &clone_index).await,
            Err(OmniError::FullTextIndexRebuildRequired { .. })
        ));
    }
}

mod instrumentation_tests {
    use std::collections::BTreeSet;

    use crate::instrumentation::declared_engine_cargo_features;

    #[test]
    fn benchmark_feature_attestation_covers_every_engine_feature() {
        let manifest = toml::from_str::<toml::Value>(include_str!("../Cargo.toml"))
            .expect("engine Cargo.toml parses as TOML");
        let declared = manifest["features"]
            .as_table()
            .expect("engine Cargo.toml has a features table")
            .keys()
            .cloned()
            .collect::<BTreeSet<_>>();
        let registry = declared_engine_cargo_features()
            .iter()
            .map(|feature| (*feature).to_string())
            .collect::<BTreeSet<_>>();

        assert_eq!(declared, registry, "update the benchmark feature registry");

        let suppressed_optional_dependencies = manifest["features"]
            .as_table()
            .unwrap()
            .values()
            .filter_map(toml::Value::as_array)
            .flatten()
            .filter_map(toml::Value::as_str)
            .filter_map(|feature| feature.strip_prefix("dep:"))
            .map(str::to_string)
            .collect::<BTreeSet<_>>();
        let mut optional_dependencies = BTreeSet::new();
        let mut inspect_dependencies = |value: Option<&toml::Value>| {
            let Some(table) = value.and_then(toml::Value::as_table) else {
                return;
            };
            optional_dependencies.extend(
                table
                    .iter()
                    .filter(|(_name, specification)| {
                        specification
                            .as_table()
                            .and_then(|fields| fields.get("optional"))
                            .and_then(toml::Value::as_bool)
                            .is_some_and(|optional| optional)
                    })
                    .map(|(name, _specification)| name.clone()),
            );
        };
        for table in ["dependencies", "build-dependencies"] {
            inspect_dependencies(manifest.get(table));
        }
        if let Some(targets) = manifest.get("target").and_then(toml::Value::as_table) {
            for target in targets.values() {
                for table in ["dependencies", "build-dependencies"] {
                    inspect_dependencies(target.get(table));
                }
            }
        }
        assert!(
            optional_dependencies
                .difference(&suppressed_optional_dependencies)
                .next()
                .is_none(),
            "optional dependencies must use dep:name so no implicit feature escapes attestation"
        );
    }
}

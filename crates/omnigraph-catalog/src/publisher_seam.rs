//! The publisher seam: where a `dst` build may decorate the publisher a
//! coordinator is about to hold (RFC "Infrastructure for specialized storage
//! formats: the catalog writer", §The publisher seam). Nothing is installed in
//! a build without the `dst` feature, which has no installer.

use std::sync::Arc;

use crate::publisher::ManifestBatchPublisher;

/// The arguments the select place chose its publisher from. A decoration that
/// writes under the root, or that builds a publisher of its own, starts here.
#[cfg(feature = "dst")]
pub struct PublisherSite<'a> {
    pub root_uri: &'a str,
    pub active_branch: Option<&'a str>,
    pub native: Option<&'a str>,
    pub control_session: &'a Arc<lance::session::Session>,
    pub admission: Option<u64>,
}

/// What the publisher seam holds: a decorator over the publisher a
/// coordinator is about to hold. Handed its own kind as `base`, a decorator
/// returns it unchanged.
#[cfg(feature = "dst")]
pub trait DecoratePublisher: omnigraph_seams::Behavior + Send + Sync {
    fn wrap(
        &self,
        base: Arc<dyn ManifestBatchPublisher>,
        site: &PublisherSite<'_>,
    ) -> Arc<dyn ManifestBatchPublisher>;
}

/// The publisher seam, consulted at the one place a coordinator's publisher
/// is chosen, so every publisher of a process is decorated or none is.
#[cfg(feature = "dst")]
pub static PUBLISHER: omnigraph_seams::Seam<
    dyn DecoratePublisher,
    omnigraph_seams::Global<dyn DecoratePublisher>,
> = omnigraph_seams::Seam::new(
    "publisher",
    omnigraph_seams::Op::Unreachable,
    omnigraph_seams::Global::new(),
);

/// Apply the installed publisher decoration, or return `base` unchanged.
#[cfg(feature = "dst")]
pub(crate) fn decorate(
    base: Arc<dyn ManifestBatchPublisher>,
    root_uri: &str,
    active_branch: Option<&str>,
    native: Option<&str>,
    control_session: &Arc<lance::session::Session>,
    admission: Option<u64>,
) -> Arc<dyn ManifestBatchPublisher> {
    let site = PublisherSite {
        root_uri,
        active_branch,
        native,
        control_session,
        admission,
    };
    match PUBLISHER.with(|decorator| decorator.wrap(Arc::clone(&base), &site)) {
        Some(wrapped) => wrapped,
        None => base,
    }
}

/// Without the `dst` feature no decoration authority exists.
#[cfg(not(feature = "dst"))]
#[inline(always)]
pub(crate) fn decorate(
    base: Arc<dyn ManifestBatchPublisher>,
    _root_uri: &str,
    _active_branch: Option<&str>,
    _native: Option<&str>,
    _control_session: &Arc<lance::session::Session>,
    _admission: Option<u64>,
) -> Arc<dyn ManifestBatchPublisher> {
    base
}

#[cfg(any(test, feature = "dst"))]
pub use forwarder::Forwarder;

#[cfg(any(test, feature = "dst"))]
mod forwarder {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    use arrow_array::RecordBatch;
    use async_trait::async_trait;
    use lance::Dataset;

    use crate::error::Result;
    use crate::publisher::{
        CandidateOutcome, GraphHeadExpectation, LineageIntent, ManifestBatchPublisher,
        PublishOutcome, PublishPrecondition, RowIntent, UnattachedIntent, UnattachedOutcome,
        UnattachedWriteBase, WriterEpochClaim,
    };
    use crate::unpublished::UnpublishedMergeInputs;
    use crate::{ExpectedTableVersions, ManifestChange};

    /// The decoration that puts a second publisher in front of the one a
    /// coordinator was about to hold and hands it every call, so the store is
    /// written as without it. It counts the graph publications that went
    /// through. The harness installs it at [`PUBLISHER`](super::PUBLISHER):
    /// production code installs on no seam static.
    #[derive(Default)]
    pub struct Forwarder {
        publications: Arc<AtomicU64>,
    }

    impl Forwarder {
        pub(super) fn wrap(
            &self,
            base: Arc<dyn ManifestBatchPublisher>,
        ) -> Arc<dyn ManifestBatchPublisher> {
            ForwardingPublisher::wrapping(base, Arc::clone(&self.publications))
        }

        /// The graph publications made through every publisher this value
        /// wrapped.
        pub fn publications(&self) -> u64 {
            self.publications.load(Ordering::Relaxed)
        }
    }

    #[cfg(feature = "dst")]
    impl omnigraph_seams::Behavior for Forwarder {}

    #[cfg(feature = "dst")]
    impl super::DecoratePublisher for Forwarder {
        fn wrap(
            &self,
            base: Arc<dyn ManifestBatchPublisher>,
            _site: &super::PublisherSite<'_>,
        ) -> Arc<dyn ManifestBatchPublisher> {
            Forwarder::wrap(self, base)
        }
    }

    /// The publisher a [`Forwarder`] puts in front of `inner`.
    struct ForwardingPublisher {
        inner: Arc<dyn ManifestBatchPublisher>,
        publications: Arc<AtomicU64>,
    }

    impl ForwardingPublisher {
        fn wrapping(
            inner: Arc<dyn ManifestBatchPublisher>,
            publications: Arc<AtomicU64>,
        ) -> Arc<dyn ManifestBatchPublisher> {
            Arc::new(Self {
                inner,
                publications,
            })
        }

        fn rewrapping(
            &self,
            inner: Arc<dyn ManifestBatchPublisher>,
        ) -> Arc<dyn ManifestBatchPublisher> {
            Self::wrapping(inner, Arc::clone(&self.publications))
        }

        fn counted(&self, outcome: Result<PublishOutcome>) -> Result<PublishOutcome> {
            if outcome.is_ok() {
                self.publications.fetch_add(1, Ordering::Relaxed);
            }
            outcome
        }
    }

    #[async_trait]
    impl ManifestBatchPublisher for ForwardingPublisher {
        fn writer_admission(&self) -> Option<u64> {
            self.inner.writer_admission()
        }

        fn bound_to_admission(
            &self,
            native: Option<&str>,
            generation: u64,
        ) -> Option<Arc<dyn ManifestBatchPublisher>> {
            self.inner
                .bound_to_admission(native, generation)
                .map(|bound| self.rewrapping(bound))
        }

        fn cached_rows(&self, dataset: &Dataset) -> Option<RecordBatch> {
            self.inner.cached_rows(dataset)
        }

        async fn adopt_image(&self, dataset: &Dataset, batch: RecordBatch) {
            self.inner.adopt_image(dataset, batch).await
        }

        async fn rekey_image(&self, dataset: &Dataset) {
            self.inner.rekey_image(dataset).await
        }

        fn main_publisher(
            &self,
            root_uri: &str,
            control_session: Arc<lance::session::Session>,
        ) -> Arc<dyn ManifestBatchPublisher> {
            self.rewrapping(self.inner.main_publisher(root_uri, control_session))
        }

        #[cfg(any(test, feature = "test-util"))]
        async fn publish(
            &self,
            changes: &[ManifestChange],
            expected_table_versions: &ExpectedTableVersions,
            lineage: Option<&LineageIntent>,
        ) -> Result<PublishOutcome> {
            self.counted(
                self.inner
                    .publish(changes, expected_table_versions, lineage)
                    .await,
            )
        }

        async fn publish_with_precondition(
            &self,
            changes: &[ManifestChange],
            expected_table_versions: &ExpectedTableVersions,
            lineage: Option<&LineageIntent>,
            precondition: &PublishPrecondition,
        ) -> Result<PublishOutcome> {
            self.counted(
                self.inner
                    .publish_with_precondition(
                        changes,
                        expected_table_versions,
                        lineage,
                        precondition,
                    )
                    .await,
            )
        }

        async fn write_candidate(
            &self,
            changes: &[ManifestChange],
            expected_table_versions: &ExpectedTableVersions,
            intent: &LineageIntent,
            authority: &GraphHeadExpectation,
            merge: Option<UnpublishedMergeInputs>,
        ) -> Result<CandidateOutcome> {
            self.inner
                .write_candidate(changes, expected_table_versions, intent, authority, merge)
                .await
        }

        async fn write_unattached_candidate(
            &self,
            changes: &[ManifestChange],
            expected_table_versions: &ExpectedTableVersions,
            intent: &UnattachedIntent,
            authority: &GraphHeadExpectation,
            base: &UnattachedWriteBase,
        ) -> Result<UnattachedOutcome> {
            self.inner
                .write_unattached_candidate(
                    changes,
                    expected_table_versions,
                    intent,
                    authority,
                    base,
                )
                .await
        }

        async fn claim_writer_epoch(
            &self,
            branch_identifier: &lance::dataset::refs::BranchIdentifier,
        ) -> Result<WriterEpochClaim> {
            self.inner.claim_writer_epoch(branch_identifier).await
        }

        async fn publish_rows(&self, intent: &RowIntent) -> Result<PublishOutcome> {
            self.inner.publish_rows(intent).await
        }

        async fn refuse_if_fenced(&self) -> Result<()> {
            self.inner.refuse_if_fenced().await
        }

        fn held_writer_version(&self, native: Option<&str>) -> Option<u64> {
            self.inner.held_writer_version(native)
        }

        fn withdraw_held_version(&self, branch: &str, native: &str) {
            self.inner.withdraw_held_version(branch, native)
        }

        fn release_writer_epoch(&self, branch: &str, native: &str) {
            self.inner.release_writer_epoch(branch, native)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::Path;
    use std::sync::Mutex;

    use arrow_array::{Int32Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use async_trait::async_trait;
    use lance::Dataset;
    use lance::dataset::refs::BranchIdentifier;
    use omnigraph_compiler::catalog::Catalog;
    use omnigraph_compiler::schema::parser::parse_schema;
    use omnigraph_compiler::{
        SchemaIdentityDomain, build_catalog_from_ir, compile_schema_shape, initialize_schema_ir,
    };

    use super::forwarder::Forwarder;
    use super::*;
    use crate::error::{OmniError, Result};
    use crate::publisher::{
        CandidateOutcome, GraphHeadExpectation, GraphNamespacePublisher, LineageIntent,
        PublishOutcome, PublishPrecondition, RowIntent, UnattachedIntent, UnattachedOutcome,
        UnattachedWriteBase, WriterEpochClaim,
    };
    use crate::unpublished::UnpublishedMergeInputs;
    use crate::{ExpectedTableVersions, HistoryReleaseBytes, ManifestChange, ManifestCoordinator};

    /// A publisher that records, under its `name`, every call it receives.
    struct Recording {
        name: &'static str,
        calls: Arc<Mutex<Vec<String>>>,
        handed_back: Option<Arc<dyn ManifestBatchPublisher>>,
    }

    impl Recording {
        fn named(
            name: &'static str,
            calls: &Arc<Mutex<Vec<String>>>,
            handed_back: Option<Arc<dyn ManifestBatchPublisher>>,
        ) -> Arc<dyn ManifestBatchPublisher> {
            Arc::new(Self {
                name,
                calls: Arc::clone(calls),
                handed_back,
            })
        }

        fn record<T>(&self, call: String, answer: T) -> T {
            self.calls
                .lock()
                .unwrap()
                .push(format!("{}.{call}", self.name));
            answer
        }

        fn refuse<T>(&self, call: String) -> Result<T> {
            let refusal = OmniError::manifest(format!("{}.{call}", self.name));
            self.record(call, Err(refusal))
        }
    }

    #[async_trait]
    impl ManifestBatchPublisher for Recording {
        fn writer_admission(&self) -> Option<u64> {
            self.record("writer_admission".into(), Some(7))
        }

        fn bound_to_admission(
            &self,
            native: Option<&str>,
            generation: u64,
        ) -> Option<Arc<dyn ManifestBatchPublisher>> {
            self.record(
                format!("bound_to_admission({native:?}, {generation})"),
                self.handed_back.clone(),
            )
        }

        fn cached_rows(&self, dataset: &Dataset) -> Option<RecordBatch> {
            self.record(
                format!("cached_rows(v{})", dataset.manifest().version),
                None,
            )
        }

        async fn adopt_image(&self, dataset: &Dataset, batch: RecordBatch) {
            let version = dataset.manifest().version;
            self.record(
                format!("adopt_image(v{version}, {} rows)", batch.num_rows()),
                (),
            )
        }

        async fn rekey_image(&self, dataset: &Dataset) {
            self.record(format!("rekey_image(v{})", dataset.manifest().version), ())
        }

        fn main_publisher(
            &self,
            root_uri: &str,
            _control_session: Arc<lance::session::Session>,
        ) -> Arc<dyn ManifestBatchPublisher> {
            self.record(
                format!("main_publisher({root_uri})"),
                self.handed_back.clone().expect("a publisher to hand back"),
            )
        }

        async fn publish(
            &self,
            changes: &[ManifestChange],
            expected_table_versions: &ExpectedTableVersions,
            lineage: Option<&LineageIntent>,
        ) -> Result<PublishOutcome> {
            self.refuse(format!(
                "publish({}, {}, {:?})",
                changes.len(),
                expected_table_versions.len(),
                lineage.map(|intent| &intent.graph_commit_id),
            ))
        }

        async fn publish_with_precondition(
            &self,
            changes: &[ManifestChange],
            expected_table_versions: &ExpectedTableVersions,
            lineage: Option<&LineageIntent>,
            precondition: &PublishPrecondition,
        ) -> Result<PublishOutcome> {
            self.refuse(format!(
                "publish_with_precondition({}, {}, {:?}, {precondition:?})",
                changes.len(),
                expected_table_versions.len(),
                lineage.map(|intent| &intent.graph_commit_id),
            ))
        }

        async fn write_candidate(
            &self,
            changes: &[ManifestChange],
            expected_table_versions: &ExpectedTableVersions,
            intent: &LineageIntent,
            authority: &GraphHeadExpectation,
            merge: Option<UnpublishedMergeInputs>,
        ) -> Result<CandidateOutcome> {
            self.refuse(format!(
                "write_candidate({}, {}, {}, {:?}, {})",
                changes.len(),
                expected_table_versions.len(),
                intent.graph_commit_id,
                authority.head_commit_id,
                merge.is_some(),
            ))
        }

        async fn write_unattached_candidate(
            &self,
            changes: &[ManifestChange],
            expected_table_versions: &ExpectedTableVersions,
            intent: &UnattachedIntent,
            authority: &GraphHeadExpectation,
            base: &UnattachedWriteBase,
        ) -> Result<UnattachedOutcome> {
            self.refuse(format!(
                "write_unattached_candidate({}, {}, {:?}, {:?}, {base:?})",
                changes.len(),
                expected_table_versions.len(),
                intent.actor_id,
                authority.head_commit_id,
            ))
        }

        async fn claim_writer_epoch(
            &self,
            branch_identifier: &BranchIdentifier,
        ) -> Result<WriterEpochClaim> {
            self.refuse(format!(
                "claim_writer_epoch({})",
                *branch_identifier == BranchIdentifier::main()
            ))
        }

        async fn publish_rows(&self, intent: &RowIntent) -> Result<PublishOutcome> {
            self.refuse(format!("publish_rows({})", intent.attempt_id()))
        }

        async fn refuse_if_fenced(&self) -> Result<()> {
            self.record("refuse_if_fenced".into(), Ok(()))
        }

        fn held_writer_version(&self, native: Option<&str>) -> Option<u64> {
            self.record(format!("held_writer_version({native:?})"), Some(9))
        }

        fn withdraw_held_version(&self, branch: &str, native: &str) {
            self.record(format!("withdraw_held_version({branch}, {native})"), ())
        }

        fn release_writer_epoch(&self, branch: &str, native: &str) {
            self.record(format!("release_writer_epoch({branch}, {native})"), ())
        }
    }

    /// The `__manifest` dataset of a graph after one publication, and a batch
    /// of two rows.
    async fn any_dataset(dir: &Path) -> (Dataset, RecordBatch) {
        let uri = dir.to_str().unwrap();
        ManifestCoordinator::init(uri, &any_catalog())
            .await
            .unwrap();
        let outcome = GraphNamespacePublisher::new(uri, None)
            .publish(&[], &HashMap::new(), Some(&intent("fixture-dataset")))
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1, 2]))]).unwrap();
        (outcome.dataset, batch)
    }

    fn intent(graph_commit_id: &str) -> LineageIntent {
        LineageIntent {
            graph_commit_id: graph_commit_id.to_string(),
            branch: None,
            actor_id: None,
            merged_parent: None,
            created_at: 1,
            history_release_bytes: HistoryReleaseBytes::PRODUCTION,
        }
    }

    fn any_catalog() -> Catalog {
        let schema = parse_schema("node Person {\n    name: String\n}\n").unwrap();
        let shape = compile_schema_shape(&schema).unwrap();
        let domain = SchemaIdentityDomain::parse("01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap();
        let schema_ir = initialize_schema_ir(domain, &shape).unwrap().schema_ir;
        build_catalog_from_ir(&schema_ir).unwrap()
    }

    fn files_under(dir: &Path) -> usize {
        std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .map(|path| if path.is_dir() { files_under(&path) } else { 1 })
            .sum()
    }

    #[tokio::test]
    async fn every_call_reaches_the_wrapped_publisher_with_its_arguments() {
        let dir = tempfile::tempdir().unwrap();
        let (dataset, batch) = any_dataset(dir.path()).await;
        let calls = Arc::new(Mutex::new(Vec::new()));
        let handed_back = Recording::named("handed_back", &calls, None);
        let inner = Recording::named("inner", &calls, Some(Arc::clone(&handed_back)));
        let forwarder = Forwarder::default();
        let publisher = forwarder.wrap(inner);
        let expected = HashMap::new();
        let lineage = intent("c");
        let authority = GraphHeadExpectation::new(None, BranchIdentifier::main(), None);
        let unattached = UnattachedIntent {
            branch: None,
            actor_id: Some("a".to_string()),
            created_at: 1,
        };

        assert_eq!(publisher.writer_admission(), Some(7));
        let bound = publisher.bound_to_admission(Some("n"), 3).unwrap();
        assert!(!Arc::ptr_eq(&bound, &handed_back));
        bound.refuse_if_fenced().await.unwrap();
        assert!(publisher.cached_rows(&dataset).is_none());
        publisher.adopt_image(&dataset, batch).await;
        publisher.rekey_image(&dataset).await;
        let main = publisher.main_publisher("root", crate::lance_access::control_session());
        assert!(!Arc::ptr_eq(&main, &handed_back));
        main.refuse_if_fenced().await.unwrap();
        let refusals = [
            publisher
                .publish(&[], &expected, Some(&lineage))
                .await
                .map(drop),
            publisher
                .publish_with_precondition(&[], &expected, None, &PublishPrecondition::Any)
                .await
                .map(drop),
            publisher
                .write_candidate(&[], &expected, &lineage, &authority, None)
                .await
                .map(drop),
            publisher
                .write_unattached_candidate(
                    &[],
                    &expected,
                    &unattached,
                    &authority,
                    &UnattachedWriteBase::Head,
                )
                .await
                .map(drop),
            publisher
                .claim_writer_epoch(&BranchIdentifier::main())
                .await
                .map(drop),
            publisher
                .publish_rows(&RowIntent::retired_row("n", "attempt".to_string()))
                .await
                .map(drop),
        ];
        publisher.refuse_if_fenced().await.unwrap();
        assert_eq!(publisher.held_writer_version(Some("n")), Some(9));
        publisher.withdraw_held_version("b", "n");
        publisher.release_writer_epoch("b", "n");

        let recorded = calls.lock().unwrap().clone();
        let version = format!("v{}", dataset.manifest().version);
        assert_eq!(
            recorded,
            [
                "inner.writer_admission",
                "inner.bound_to_admission(Some(\"n\"), 3)",
                "handed_back.refuse_if_fenced",
                "inner.cached_rows(VERSION)",
                "inner.adopt_image(VERSION, 2 rows)",
                "inner.rekey_image(VERSION)",
                "inner.main_publisher(root)",
                "handed_back.refuse_if_fenced",
                "inner.publish(0, 0, Some(\"c\"))",
                "inner.publish_with_precondition(0, 0, None, Any)",
                "inner.write_candidate(0, 0, c, None, false)",
                "inner.write_unattached_candidate(0, 0, Some(\"a\"), None, Head)",
                "inner.claim_writer_epoch(true)",
                "inner.publish_rows(attempt)",
                "inner.refuse_if_fenced",
                "inner.held_writer_version(Some(\"n\"))",
                "inner.withdraw_held_version(b, n)",
                "inner.release_writer_epoch(b, n)",
            ]
            .map(|call| call.replace("VERSION", &version))
        );
        let refusals = refusals.map(|refusal| refusal.unwrap_err().to_string());
        for (refusal, call) in refusals.iter().zip(&recorded[8..14]) {
            assert!(refusal.contains(call.as_str()), "{refusal} is not {call}");
        }
        assert_eq!(
            forwarder.publications(),
            0,
            "a refused publication is not counted"
        );
    }

    #[tokio::test]
    async fn a_forwarded_publication_writes_what_the_wrapped_publisher_writes() {
        let catalog = any_catalog();
        let mut files = Vec::new();
        for wrapped in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let uri = dir.path().to_str().unwrap();
            let created = ManifestCoordinator::init(uri, &catalog).await.unwrap();
            let forwarder = Forwarder::default();
            let base: Arc<dyn ManifestBatchPublisher> =
                Arc::new(GraphNamespacePublisher::new(uri, None));
            let publisher = if wrapped { forwarder.wrap(base) } else { base };

            let outcome = publisher
                .publish(&[], &HashMap::new(), Some(&intent("fixture-forwarded")))
                .await
                .unwrap();

            assert!(outcome.dataset.manifest().version > created.version());
            assert_eq!(forwarder.publications(), u64::from(wrapped));
            let reopened = ManifestCoordinator::open(uri).await.unwrap();
            assert_eq!(reopened.version(), outcome.dataset.manifest().version);
            files.push(files_under(dir.path()));
        }
        assert_eq!(files[0], files[1]);
    }
}

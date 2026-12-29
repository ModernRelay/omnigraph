//! The reader seam: the one place the coordinator's reads of catalog rows get
//! their reader (the catalog writer RFC, §The publisher seam, with the read
//! side its decision log adds). The chooser selects the reader once for an
//! opened graph or at the top of a static read. In a `dst` build it selects by
//! the format the process was told (`crate::catalog_format`), the chain's or
//! the log's, and may decorate what it chose. The anchor stays Lance's: a read
//! opens the `__manifest` dataset as today and asks the reader for the rows at
//! a number, the dataset's version on the chain and the position on the log,
//! so a second format answers from its own storage while branch identity,
//! candidates and tags stay refs and versions of the anchor. A build without
//! the `dst` feature has the chain's reader alone: no second format, nothing
//! to select by and no installer.

use std::sync::Arc;

use arrow_array::RecordBatch;
use async_trait::async_trait;
use lance::Dataset;
use lance_table::format::Fragment;

#[cfg(any(test, feature = "dst"))]
use crate::catalog_format::CatalogFormat;
use crate::error::{OmniError, Result};
#[cfg(any(test, feature = "dst"))]
use crate::graph_log::{log::SharedLogStore, publisher::LOG_PREFIX, reader::LogReader};
use crate::state::{
    ChainReader, LineageRegistry, ManifestRows, SchemaContractHead, SchemaContractRow,
};

/// How the catalog rows of a branch are read, given the `__manifest` dataset
/// the read opened and the number it reads at. The first implementation,
/// [`ChainReader`], scans the Lance chain at the dataset's version, which is
/// the number; a second format's reader answers the same questions from where
/// it keeps the rows, the dataset being the branch's anchor.
#[async_trait]
pub trait ManifestRowsReader: Send + Sync {
    /// The rows with the accepted schema identity and not its texts.
    async fn rows_projected(&self, dataset: &Dataset, at: u64) -> Result<ManifestRows>;

    /// The rows with the schema contract, its content error deferred to the caller.
    async fn rows_with_contract(
        &self,
        dataset: &Dataset,
        at: u64,
    ) -> Result<(ManifestRows, Result<SchemaContractRow>)>;

    /// [`Self::rows_with_contract`] keeping the stored batch when the scan read
    /// every column cleanly, the image a publisher holds.
    async fn rows_with_contract_and_batch(
        &self,
        dataset: &Dataset,
        at: u64,
    ) -> Result<(ManifestRows, Result<SchemaContractRow>, Option<RecordBatch>)>;

    /// The schema contract of the number and no other row, its head checked
    /// against `expected` when the caller holds the folded one.
    async fn schema_contract(
        &self,
        dataset: &Dataset,
        at: u64,
        expected: Option<&SchemaContractHead>,
    ) -> Result<SchemaContractRow>;

    /// The registry rows of the number's cold fragments.
    async fn cold_registry(
        &self,
        dataset: &Dataset,
        at: u64,
        fragments: &[Fragment],
    ) -> Result<LineageRegistry>;

    /// The newest incarnation of the branch `dataset` is checked out on, asked
    /// of the store: the freshness probe, whose number a read then reads at.
    async fn newest(
        &self,
        dataset: &Dataset,
        active_branch: Option<&str>,
        main: Option<&Dataset>,
    ) -> Result<crate::ManifestIncarnation>;

    /// The number the opened `dataset` stands at, what a read of its head reads
    /// at: its version on the chain, at no cost; the branch's tail position
    /// under the log, one listing and at most one get.
    async fn opened_at(&self, dataset: &Dataset) -> Result<u64>;

    /// Where the commit `number` is read when this reader numbers commits
    /// itself: the log's entry at the position over its anchor, on `branch`.
    /// `None` on the chain and for a detached version.
    async fn locate(&self, branch: OnBranch<'_>, number: u64) -> Result<Option<Resolved>>;
}

/// The branch a commit's number is resolved on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnBranch<'a> {
    Main,
    Named(&'a str),
    /// A named branch by its native ref name.
    Native(&'a str),
}

impl<'a> OnBranch<'a> {
    /// The logical branch a caller named, `None` or `main` for main.
    pub fn of(branch: Option<&'a str>) -> Self {
        match branch {
            Some(name) if name != "main" => Self::Named(name),
            _ => Self::Main,
        }
    }

    /// The branch whose native ref name is `native`, `None` for main.
    pub fn native(native: Option<&'a str>) -> Self {
        native.map_or(Self::Main, Self::Native)
    }

    /// The named branch, `None` for main.
    pub fn name(self) -> Option<&'a str> {
        match self {
            Self::Named(name) => Some(name),
            Self::Native(native) => Some(crate::branch_names::logical_branch_name(native)),
            Self::Main => None,
        }
    }
}

/// What the reader seam holds: a decorator over the reader a read is about to
/// use.
#[cfg(feature = "dst")]
pub trait DecorateReader: omnigraph_seams::Behavior + Send + Sync {
    fn wrap(&self, base: Arc<dyn ManifestRowsReader>) -> Arc<dyn ManifestRowsReader>;
}

/// The reader seam, consulted at the one place a read gets its reader, so
/// every read of a process is decorated or none is.
#[cfg(feature = "dst")]
pub static READER: omnigraph_seams::Seam<
    dyn DecorateReader,
    omnigraph_seams::Global<dyn DecorateReader>,
> = omnigraph_seams::Seam::new(
    "reader",
    omnigraph_seams::Op::Unreachable,
    omnigraph_seams::Global::new(),
);

/// What the one lookup for a graph selects: the reader of its catalog rows
/// and, in a harness build told the log, the store its commit points share
/// with that reader.
#[derive(Clone)]
pub(crate) struct Selection {
    pub(crate) reader: Arc<dyn ManifestRowsReader>,
    /// The log's store; `None` on the chain.
    #[cfg(any(test, feature = "dst"))]
    pub(crate) log: Option<Arc<SharedLogStore>>,
}

#[cfg(any(test, feature = "dst"))]
impl Selection {
    /// The format the lookup read.
    pub(crate) fn format(&self) -> CatalogFormat {
        match self.log {
            Some(_) => CatalogFormat::Log,
            None => CatalogFormat::Chain,
        }
    }
}

#[cfg(any(test, feature = "dst"))]
impl std::fmt::Debug for Selection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Selection").field(&self.format()).finish()
    }
}

#[cfg(not(any(test, feature = "dst")))]
impl std::fmt::Debug for Selection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Selection(Chain)")
    }
}

/// The selection of the graph at `root_uri` for `session`: one lookup of the
/// format this process is configured for (the catalog writer RFC, rule 1),
/// the reader decorated.
#[cfg(any(test, feature = "dst"))]
pub(crate) fn select(root_uri: &str, session: &Arc<lance::session::Session>) -> Selection {
    match crate::catalog_format::configured(root_uri) {
        CatalogFormat::Chain => Selection {
            reader: chain(),
            log: None,
        },
        CatalogFormat::Log => {
            let store = Arc::new(SharedLogStore::new(root_uri, session, &LOG_PREFIX));
            let reader = LogReader::new(root_uri, session, Arc::clone(&store));
            Selection {
                reader: decorate(Arc::new(reader)),
                log: Some(store),
            }
        }
    }
}

/// Without the `dst` feature the chain is the one catalog: its reader, with
/// no lookup.
#[cfg(not(any(test, feature = "dst")))]
#[inline(always)]
pub(crate) fn select(_root_uri: &str, _session: &Arc<lance::session::Session>) -> Selection {
    Selection { reader: chain() }
}

/// The reader [`select`] answers, for a static read that holds no opened graph.
pub(crate) fn reader(
    root_uri: &str,
    session: &Arc<lance::session::Session>,
) -> Arc<dyn ManifestRowsReader> {
    select(root_uri, session).reader
}

/// The chain's reader, decorated in a harness build: what reads the rows a
/// `__manifest` version itself holds, whatever format serves the graph.
pub(crate) fn chain() -> Arc<dyn ManifestRowsReader> {
    decorate(Arc::new(ChainReader))
}

/// A number resolved: the `__manifest` dataset a read of it opens and the
/// number to read at, which [`ManifestRowsReader`]'s reads take together.
pub struct Resolved {
    pub(crate) dataset: Dataset,
    pub(crate) at: u64,
}

impl<'r> dyn ManifestRowsReader + 'r {
    /// The dataset and number a commit's `number` on the logical `branch`
    /// resolves to: the reader's own answer, else the version opened as today.
    pub(crate) async fn resolve(
        &self,
        root_uri: &str,
        branch: Option<&str>,
        number: u64,
        session: &Arc<lance::session::Session>,
    ) -> Result<Resolved> {
        self.resolve_with(branch, number, || {
            crate::layout::open_manifest_dataset_at_with_session(root_uri, branch, number, session)
        })
        .await
    }

    /// [`Self::resolve`] for a caller that holds the branch's native ref name.
    pub(crate) async fn resolve_native(
        &self,
        root_uri: &str,
        native: Option<&str>,
        number: u64,
        session: &Arc<lance::session::Session>,
    ) -> Result<Resolved> {
        match self.locate(OnBranch::native(native), number).await? {
            Some(resolved) => Ok(resolved),
            None => crate::layout::open_manifest_dataset_native_at_with_session(
                root_uri, native, number, session,
            )
            .await
            .map(|dataset| Resolved {
                dataset,
                at: number,
            }),
        }
    }

    /// [`Self::resolve`] with `chain`, the chain's own open of the version,
    /// run where the reader has no answer of its own. `chain` is built where
    /// it is awaited, so its future is never carried.
    pub(crate) async fn resolve_with<Open, Chain>(
        &self,
        branch: Option<&str>,
        number: u64,
        chain: Open,
    ) -> Result<Resolved>
    where
        Open: FnOnce() -> Chain,
        Chain: Future<Output = Result<Dataset>>,
    {
        match self.locate(OnBranch::of(branch), number).await? {
            Some(resolved) => Ok(resolved),
            None => chain().await.map(|dataset| Resolved {
                dataset,
                at: number,
            }),
        }
    }

    /// [`Self::resolve`] for a caller that holds a `__manifest` dataset of the
    /// graph and would check `reference` out of it: the reader's own answer on
    /// the branch the reference names, `dataset`'s for a plain number, else
    /// that checkout. A tag names no branch and is refused.
    pub(crate) async fn resolve_from(
        &self,
        dataset: &Dataset,
        reference: impl Into<lance::dataset::refs::Ref>,
        number: u64,
    ) -> Result<Resolved> {
        let reference: lance::dataset::refs::Ref = reference.into();
        let branch = match &reference {
            lance::dataset::refs::Ref::Version(native, _) => OnBranch::native(native.as_deref()),
            lance::dataset::refs::Ref::VersionNumber(_) => {
                OnBranch::native(dataset.manifest().branch.as_deref())
            }
            lance::dataset::refs::Ref::Tag(tag) => {
                return Err(OmniError::manifest_internal(format!(
                    "a commit's number is resolved on a branch, and the tag '{tag}' names none"
                )));
            }
        };
        if let Some(resolved) = self.locate(branch, number).await? {
            return Ok(resolved);
        }
        let dataset = crate::branch_base::checkout(dataset, reference)
            .await
            .map_err(OmniError::storage)?;
        Ok(Resolved {
            dataset,
            at: number,
        })
    }
}

#[cfg(feature = "dst")]
fn decorate(base: Arc<dyn ManifestRowsReader>) -> Arc<dyn ManifestRowsReader> {
    match READER.with(|decorator| decorator.wrap(Arc::clone(&base))) {
        Some(wrapped) => wrapped,
        None => base,
    }
}

/// Without the `dst` feature no decoration authority exists.
#[cfg(not(feature = "dst"))]
#[inline(always)]
fn decorate(base: Arc<dyn ManifestRowsReader>) -> Arc<dyn ManifestRowsReader> {
    base
}

#[cfg(any(test, feature = "dst"))]
pub use forwarder::ReadForwarder;

#[cfg(any(test, feature = "dst"))]
mod forwarder {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    use arrow_array::RecordBatch;
    use async_trait::async_trait;
    use lance::Dataset;
    use lance_table::format::Fragment;

    use super::ManifestRowsReader;
    use crate::error::Result;
    use crate::state::{LineageRegistry, ManifestRows, SchemaContractHead, SchemaContractRow};

    /// The decoration that puts a second reader in front of the one a read
    /// was about to use and hands it every call, so the rows are the chain's
    /// as without it. It counts the reads of catalog rows and the freshness
    /// probes that went through; asking where a dataset stands reads nothing
    /// and is not counted. The harness installs it at
    /// [`READER`](super::READER); production code installs on no seam static.
    #[derive(Default)]
    pub struct ReadForwarder {
        reads: Arc<AtomicU64>,
    }

    impl ReadForwarder {
        pub(super) fn wrap(
            &self,
            base: Arc<dyn ManifestRowsReader>,
        ) -> Arc<dyn ManifestRowsReader> {
            Arc::new(ForwardingReader {
                inner: base,
                reads: Arc::clone(&self.reads),
            })
        }

        /// The reads of catalog rows and the freshness probes made through
        /// every reader this value wrapped.
        pub fn reads(&self) -> u64 {
            self.reads.load(Ordering::Relaxed)
        }
    }

    #[cfg(feature = "dst")]
    impl omnigraph_seams::Behavior for ReadForwarder {}

    #[cfg(feature = "dst")]
    impl super::DecorateReader for ReadForwarder {
        fn wrap(&self, base: Arc<dyn ManifestRowsReader>) -> Arc<dyn ManifestRowsReader> {
            ReadForwarder::wrap(self, base)
        }
    }

    /// The reader a [`ReadForwarder`] puts in front of `inner`.
    struct ForwardingReader {
        inner: Arc<dyn ManifestRowsReader>,
        reads: Arc<AtomicU64>,
    }

    impl ForwardingReader {
        fn count(&self) {
            self.reads.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[async_trait]
    impl ManifestRowsReader for ForwardingReader {
        async fn rows_projected(&self, dataset: &Dataset, at: u64) -> Result<ManifestRows> {
            self.count();
            self.inner.rows_projected(dataset, at).await
        }

        async fn rows_with_contract(
            &self,
            dataset: &Dataset,
            at: u64,
        ) -> Result<(ManifestRows, Result<SchemaContractRow>)> {
            self.count();
            self.inner.rows_with_contract(dataset, at).await
        }

        async fn rows_with_contract_and_batch(
            &self,
            dataset: &Dataset,
            at: u64,
        ) -> Result<(ManifestRows, Result<SchemaContractRow>, Option<RecordBatch>)> {
            self.count();
            self.inner.rows_with_contract_and_batch(dataset, at).await
        }

        async fn schema_contract(
            &self,
            dataset: &Dataset,
            at: u64,
            expected: Option<&SchemaContractHead>,
        ) -> Result<SchemaContractRow> {
            self.count();
            self.inner.schema_contract(dataset, at, expected).await
        }

        async fn cold_registry(
            &self,
            dataset: &Dataset,
            at: u64,
            fragments: &[Fragment],
        ) -> Result<LineageRegistry> {
            self.count();
            self.inner.cold_registry(dataset, at, fragments).await
        }

        async fn newest(
            &self,
            dataset: &Dataset,
            active_branch: Option<&str>,
            main: Option<&Dataset>,
        ) -> Result<crate::ManifestIncarnation> {
            self.count();
            self.inner.newest(dataset, active_branch, main).await
        }

        async fn opened_at(&self, dataset: &Dataset) -> Result<u64> {
            self.inner.opened_at(dataset).await
        }

        async fn locate(
            &self,
            branch: super::OnBranch<'_>,
            number: u64,
        ) -> Result<Option<super::Resolved>> {
            self.inner.locate(branch, number).await
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use omnigraph_compiler::catalog::Catalog;
    use omnigraph_compiler::schema::parser::parse_schema;
    use omnigraph_compiler::{
        SchemaIdentityDomain, build_catalog_from_ir, compile_schema_shape, initialize_schema_ir,
    };

    use super::*;
    use crate::publisher::{GraphNamespacePublisher, LineageIntent, ManifestBatchPublisher};
    use crate::{HistoryReleaseBytes, ManifestCoordinator};

    fn any_catalog() -> Catalog {
        let schema = parse_schema("node Person {\n    name: String\n}\n").unwrap();
        let shape = compile_schema_shape(&schema).unwrap();
        let domain = SchemaIdentityDomain::parse("01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap();
        let schema_ir = initialize_schema_ir(domain, &shape).unwrap().schema_ir;
        build_catalog_from_ir(&schema_ir).unwrap()
    }

    #[tokio::test]
    async fn a_forwarded_read_answers_the_chain_reader_s_rows_and_counts() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        ManifestCoordinator::init(uri, &any_catalog())
            .await
            .unwrap();
        let outcome = GraphNamespacePublisher::new(uri, None)
            .publish(
                &[],
                &HashMap::new(),
                Some(&LineageIntent {
                    graph_commit_id: "first".to_string(),
                    branch: None,
                    actor_id: None,
                    merged_parent: None,
                    created_at: 1,
                    history_release_bytes: HistoryReleaseBytes::PRODUCTION,
                }),
            )
            .await
            .unwrap();
        let at = outcome.number;
        let dataset = outcome.dataset;
        let forwarder = ReadForwarder::default();
        let forwarded = forwarder.wrap(Arc::new(ChainReader));
        let chain = ChainReader;

        let (theirs, ours) = (
            chain.rows_projected(&dataset, at).await.unwrap(),
            forwarded.rows_projected(&dataset, at).await.unwrap(),
        );
        assert_eq!(ours.head, theirs.head);
        assert_eq!(ours.tables, theirs.tables);
        let (rows, contract) = forwarded.rows_with_contract(&dataset, at).await.unwrap();
        assert_eq!(rows.head.graph_commit_id, "first");
        assert!(contract.is_ok());
        let (_, _, batch) = forwarded
            .rows_with_contract_and_batch(&dataset, at)
            .await
            .unwrap();
        assert!(batch.is_some());
        let alone = forwarded
            .schema_contract(&dataset, at, Some(&contract.unwrap().head))
            .await
            .unwrap();
        assert_eq!(
            alone.head,
            chain
                .schema_contract(&dataset, at, None)
                .await
                .unwrap()
                .head
        );
        let registry = forwarded.cold_registry(&dataset, at, &[]).await.unwrap();
        assert!(registry.runs.is_empty());
        let newest = forwarded.newest(&dataset, None, None).await.unwrap();
        assert_eq!(
            newest.version, at,
            "the probe answers the published version"
        );
        assert_eq!(forwarded.opened_at(&dataset).await.unwrap(), at);
        assert_eq!(
            forwarder.reads(),
            6,
            "every read and probe through the forwarder is counted, the opened number is not"
        );
        assert_eq!(
            reader(uri, &dataset.session())
                .rows_projected(&dataset, at)
                .await
                .unwrap()
                .head,
            theirs.head,
            "the chooser answers the chain's rows where nothing is installed"
        );
    }
}

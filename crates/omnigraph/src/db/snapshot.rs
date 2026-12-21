//! The engine's read view types: wrappers over the catalog's, exposing only the SDK contract.

use std::sync::Arc;

use datafusion::logical_expr::Expr;
use lance::Dataset;
use lance::dataset::scanner::DatasetRecordBatchStream;
use lance::datatypes::{BlobHandling, Schema as LanceSchema};
use lance_table::format::IndexMetadata;
use omnigraph_compiler::catalog::Catalog;

use super::write_queue::{ReadCapture, ReadPin};
use crate::db::DatasetEntry;
use crate::db::schema_state::SchemaContractIdentity;
use crate::error::Result;

/// Immutable point-in-time view of the database.
///
/// Cheap to create (no storage I/O). All reads within a query go through one
/// Snapshot to guarantee cross-type consistency.
#[derive(Debug, Clone)]
pub struct Snapshot {
    inner: Arc<omnigraph_catalog::Snapshot>,
    pin: Option<Arc<ReadPin>>,
    /// Opened through a branch incarnation that was already retired, by its
    /// exact commit, while a live branch retained the commit.
    retired_incarnation: bool,
    /// Set only on the view a read query at an earlier commit runs against
    /// ([`Self::set_property_views`]): per table key, each property the read
    /// may see, stable property id to current name.
    property_views: Option<Arc<PropertyViews>>,
}

/// Per table key, stable property id to the name a historical read sees the
/// property under.
pub(crate) type PropertyViews =
    std::collections::HashMap<String, std::collections::HashMap<String, String>>;

/// The name a stored column takes in a historical read's view when its
/// property identity is not one the read may see: a dropped property's
/// column, which may share a current name. No property name can begin with
/// a control character, so nothing the read names reaches it.
const HIDDEN_LIFETIME_PREFIX: &str = "\u{1f}omnigraph_hidden_lifetime_";

/// Read-only view of one backing dataset pinned by a [`Snapshot`].
///
/// The underlying Lance [`Dataset`] is deliberately private: a snapshot dataset
/// can scan rows and inspect read metadata, but it cannot reach Lance's
/// mutating APIs or advance a dataset HEAD outside OmniGraph's coordinated write
/// path.
#[derive(Debug, Clone)]
pub struct SnapshotDataset {
    inner: omnigraph_catalog::SnapshotDataset,
    pin: Option<Arc<ReadPin>>,
}

/// Read-only scan builder for a [`SnapshotDataset`].
///
/// This forwards scan configuration and execution, but not Lance's raw
/// [`Scanner`](lance::dataset::scanner::Scanner) or physical-plan construction. A Lance physical scan plan
/// exposes its embedded [`Dataset`], which would let SDK callers recover a
/// writable handle and bypass graph publication.
pub struct SnapshotScanner {
    inner: omnigraph_catalog::SnapshotScanner,
    pin: Option<Arc<ReadPin>>,
}

impl SnapshotScanner {
    /// Select the output columns.
    pub fn project<T: AsRef<str>>(&mut self, columns: &[T]) -> Result<&mut Self> {
        self.inner.project(columns)?;
        Ok(self)
    }

    /// Apply a SQL filter expression.
    pub fn filter(&mut self, filter: &str) -> Result<&mut Self> {
        self.inner.filter(filter)?;
        Ok(self)
    }

    /// Apply a structured DataFusion filter expression.
    pub fn filter_expr(&mut self, filter: Expr) -> &mut Self {
        self.inner.filter_expr(filter);
        self
    }

    /// Set the maximum number of rows returned in one scan batch.
    ///
    /// When [`Self::batch_size_bytes`] is also configured, both limits apply;
    /// whichever is reached first determines the batch size.
    pub fn batch_size(&mut self, batch_size: usize) -> &mut Self {
        self.inner.batch_size(batch_size);
        self
    }

    /// Set the approximate in-memory byte target for one scan batch.
    ///
    /// This composes with [`Self::batch_size`], but cannot be combined with
    /// [`Self::strict_batch_size`] because merging batches can exceed the target.
    pub fn batch_size_bytes(&mut self, batch_size_bytes: u64) -> &mut Self {
        self.inner.batch_size_bytes(batch_size_bytes);
        self
    }

    /// Require full output batches to contain exactly the requested row count.
    ///
    /// The final batch may contain fewer rows. Enabling this with a byte target
    /// (including one inherited from the dataset) fails when the scan executes.
    pub fn strict_batch_size(&mut self, strict_batch_size: bool) -> &mut Self {
        self.inner.strict_batch_size(strict_batch_size);
        self
    }

    /// Apply a row limit and offset.
    pub fn limit(&mut self, limit: Option<i64>, offset: Option<i64>) -> Result<&mut Self> {
        self.inner.limit(limit, offset)?;
        Ok(self)
    }

    /// Include Lance's stable row-id column in the output.
    pub fn with_row_id(&mut self) -> &mut Self {
        self.inner.with_row_id();
        self
    }

    /// Choose how blob columns are represented in scan output.
    pub fn blob_handling(&mut self, blob_handling: BlobHandling) -> &mut Self {
        self.inner.blob_handling(blob_handling);
        self
    }

    /// Execute the configured read without exposing its physical plan.
    pub async fn try_into_stream(&self) -> Result<DatasetRecordBatchStream> {
        use datafusion::physical_plan::{
            SendableRecordBatchStream, stream::RecordBatchStreamAdapter,
        };
        use futures::StreamExt;
        let stream = self.inner.try_into_stream().await?;
        let Some(pin) = self.pin.clone() else {
            return Ok(stream);
        };
        // A stream may be polled after both scanner and snapshot have gone.
        let stream: SendableRecordBatchStream = stream.into();
        let schema = stream.schema();
        let pinned = stream.inspect(move |_| {
            let _ = &pin;
        });
        Ok(DatasetRecordBatchStream::new(Box::pin(
            RecordBatchStreamAdapter::new(schema, pinned),
        )))
    }
}

impl SnapshotDataset {
    /// Build a read-only scanner over this pinned dataset version.
    pub fn scan(&self) -> SnapshotScanner {
        SnapshotScanner {
            inner: self.inner.scan(),
            pin: self.pin.clone(),
        }
    }

    /// Count physical rows in this pinned dataset version, optionally with a filter.
    pub async fn count_rows(&self, filter: Option<String>) -> Result<usize> {
        self.inner.count_rows(filter).await
    }

    /// Lance schema of this pinned dataset version.
    pub fn schema(&self) -> &LanceSchema {
        self.inner.schema()
    }

    /// Lance version of this pinned dataset.
    pub fn published_dataset_version(&self) -> u64 {
        self.inner.published_dataset_version()
    }

    /// Read-only physical index metadata for this pinned dataset version.
    pub async fn load_indices(&self) -> Result<Arc<Vec<IndexMetadata>>> {
        self.inner.load_indices().await
    }

    /// Whether this pinned Lance manifest carries any raw index-metadata
    /// section, without filtering entries by the current reader's supported
    /// index versions.
    ///
    /// An absent section proves an empty physical index inventory. Callers
    /// that require that proof must not substitute [`Self::load_indices`],
    /// whose compatibility filtering can hide unsupported metadata.
    pub fn has_raw_index_section(&self) -> bool {
        self.inner.has_raw_index_section()
    }

    /// Whether this pinned table version depends on files outside its dataset
    /// root through Lance's `base_paths` relocation mechanism.
    ///
    /// The actual paths remain private so this read-only metadata surface
    /// cannot disclose source locations or expose a writable Lance handle.
    pub fn has_external_base_paths(&self) -> bool {
        self.inner.has_external_base_paths()
    }

    /// Whether `column` has complete usable BTREE coverage.
    pub async fn index_coverage(&self, column: &str) -> Result<crate::IndexCoverage> {
        self.inner.index_coverage(column).await
    }

    /// Whether any user index leaves current fragments uncovered.
    pub async fn has_unindexed_fragments(&self) -> Result<bool> {
        self.inner.has_unindexed_fragments().await
    }

    /// Whether this dataset has a user BTREE index on physical `column`.
    pub async fn has_btree_index(&self, column: &str) -> Result<bool> {
        self.inner.has_btree_index(column).await
    }

    /// Whether this dataset has a user full-text index on physical `column`.
    pub async fn has_fts_index(&self, column: &str) -> Result<bool> {
        self.inner.has_fts_index(column).await
    }

    /// Whether a full-text segment on physical `column` holds postings; an
    /// untrained segment, which only declares the analyzer, does not.
    pub async fn has_fts_postings(&self, column: &str) -> Result<bool> {
        self.inner.has_fts_postings(column).await
    }

    /// The names of this version's built index entries, read from the raw
    /// index-metadata section; untrained full-text segments index no row
    /// and are left out. Empty proves the version holds no built index.
    pub async fn built_index_names(&self) -> Result<Vec<String>> {
        self.inner.built_index_names().await
    }

    /// Whether this dataset has a user vector index on physical `column`.
    pub async fn has_vector_index(&self, column: &str) -> Result<bool> {
        self.inner.has_vector_index(column).await
    }
}

/// `dataset` with its columns renamed in memory as `view` says, the
/// metadata-only change Lance's own column rename commits: a column is its
/// field id, which data files, deletion files and indexes reference, and its
/// name is metadata of the manifest's schema. Nothing is written; the handle
/// reads the same pinned version.
fn viewed(mut dataset: Dataset, view: &std::collections::HashMap<String, String>) -> Dataset {
    let renamed: Vec<(usize, String)> = dataset
        .schema()
        .fields
        .iter()
        .enumerate()
        .filter_map(|(at, field)| {
            let id = field
                .metadata
                .get(crate::db::STABLE_PROPERTY_ID_METADATA_KEY)?;
            let name = match view.get(id) {
                Some(name) => name.clone(),
                None => format!("{HIDDEN_LIFETIME_PREFIX}{id}"),
            };
            (name != field.name).then_some((at, name))
        })
        .collect();
    if renamed.is_empty() {
        return dataset;
    }
    let mut manifest = dataset.manifest().clone();
    for (at, name) in renamed {
        manifest.schema.fields[at].name = name;
    }
    dataset.manifest = Arc::new(manifest);
    dataset
}

impl Snapshot {
    pub(crate) fn clone_allocation_bytes(&self) -> usize {
        self.inner.clone_allocation_bytes()
    }

    pub(crate) fn same_manifest_image(&self, other: &Self) -> bool {
        self.inner.same_manifest_image(&other.inner)
    }

    pub(crate) fn wrap(inner: omnigraph_catalog::Snapshot) -> Self {
        Self {
            inner: Arc::new(inner),
            pin: None,
            retired_incarnation: false,
            property_views: None,
        }
    }

    pub(crate) fn protect(&mut self, capture: &ReadCapture) {
        self.pin = Some(capture.pin(&self.inner));
    }

    pub(crate) fn read_pin(&self) -> Option<Arc<ReadPin>> {
        self.pin.clone()
    }

    /// Mark this view as opened through an already retired incarnation. Its
    /// native ref has a unique name no recreated branch can reuse, so there is
    /// no live name to reprove after its tables open.
    pub(crate) fn retired_incarnation(mut self) -> Self {
        self.retired_incarnation = true;
        self
    }

    pub(crate) fn is_retired_incarnation(&self) -> bool {
        self.retired_incarnation
    }

    #[cfg(test)]
    pub(crate) fn raw_mut(&mut self) -> &mut omnigraph_catalog::Snapshot {
        Arc::make_mut(&mut self.inner)
    }

    /// Load the contract at this snapshot's captured native branch and version.
    pub(crate) async fn read_schema_contract(
        &self,
        root_uri: &str,
    ) -> Result<omnigraph_catalog::SchemaContractRow> {
        omnigraph_catalog::ManifestCoordinator::read_schema_contract_for_snapshot(
            root_uri,
            &self.inner,
        )
        .await
    }

    /// The internal-schema (storage-format) stamp of this snapshot's own
    /// `__manifest` version.
    pub(crate) async fn internal_schema_stamp(&self, root_uri: &str) -> Result<Option<u32>> {
        omnigraph_catalog::ManifestCoordinator::internal_schema_stamp_for_snapshot(
            root_uri,
            &self.inner,
        )
        .await
    }

    pub(crate) fn graph_branch(&self) -> Option<&str> {
        self.inner.graph_branch()
    }

    pub(crate) fn native_branch(&self) -> Option<&str> {
        self.inner.native_branch()
    }

    /// Exact `graph_head:<branch>` commit id from this snapshot's own pinned
    /// graph-manifest version (`None` = main). Absent on a branch with no commits.
    ///
    /// This exact row is write authority when present. A fresh named branch has
    /// no materialized row yet; callers that need its effective inherited
    /// lineage head must resolve it through `GraphCoordinator`.
    pub fn graph_head(&self, branch: Option<&str>) -> Option<&str> {
        self.inner.graph_head(branch)
    }

    /// The identity of the `schema_contract` row in this snapshot's own pinned
    /// graph-manifest version; `None` only for a version written before the
    /// row existed.
    pub(crate) fn schema_contract(&self) -> Option<SchemaContractIdentity> {
        self.inner
            .schema_contract()
            .map(SchemaContractIdentity::from)
    }

    /// Whether the schema accepted at this snapshot can be read
    /// ([`Self::read_schema_contract`]).
    pub(crate) fn records_schema(&self) -> bool {
        self.inner.records_schema()
    }

    pub(crate) fn bind_catalog_aliases(
        &mut self,
        catalog: &Catalog,
        live: &Snapshot,
    ) -> Result<()> {
        Arc::make_mut(&mut self.inner).bind_catalog_aliases(catalog, &live.inner)
    }

    /// Whether the accepted contract was published with the version this view
    /// pins for `type_key` (see `omnigraph_catalog::Snapshot::contract_covers`).
    pub(crate) fn contract_covers(&self, type_key: &str) -> bool {
        self.inner.contract_covers(type_key)
    }

    /// Open a backing dataset at its pinned version by qualified graph type key. With read caches present
    /// (live Branch reads), reuse a held handle through the cache (0 open IO on a
    /// warm repeat) and the shared `Session`; otherwise plain-open.
    pub async fn open_dataset(&self, type_key: &str) -> Result<SnapshotDataset> {
        self.inner
            .open_dataset(type_key)
            .await
            .map(|inner| SnapshotDataset {
                inner,
                pin: self.pin.clone(),
            })
    }

    pub(crate) async fn open_lance_dataset(&self, type_key: &str) -> Result<Dataset> {
        let dataset = self.inner.open_lance_dataset(type_key).await?;
        match self
            .property_views
            .as_ref()
            .and_then(|views| views.get(type_key))
        {
            Some(view) => Ok(viewed(dataset, view)),
            None => Ok(dataset),
        }
    }

    /// Read every table this view opens for a query under the names `views`
    /// gives its property identities: a stored column whose stable property
    /// id `views` maps takes that name, and one carrying any other id is
    /// hidden. A column with no id (a system column, or data written before
    /// property identity was persisted) keeps its name.
    pub(crate) fn set_property_views(&mut self, views: PropertyViews) {
        self.property_views = Some(Arc::new(views));
    }

    pub(crate) async fn derived_from_table<T, F, Fut>(
        &self,
        type_key: &str,
        derive: F,
    ) -> Result<std::sync::Arc<T>>
    where
        T: std::any::Any + Send + Sync,
        F: FnOnce(Dataset) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        self.inner.derived_from_table(type_key, derive).await
    }

    pub(crate) fn set_read_caches(&mut self, caches: omnigraph_catalog::SnapshotReadCaches) {
        Arc::make_mut(&mut self.inner).set_read_caches(caches);
    }

    pub fn graph_manifest_version(&self) -> u64 {
        self.inner.graph_manifest_version()
    }

    pub(crate) fn root_uri(&self) -> &str {
        self.inner.root_uri()
    }

    /// Look up backing-dataset metadata by qualified graph type key.
    pub fn dataset(&self, type_key: &str) -> Option<&DatasetEntry> {
        self.inner.dataset(type_key)
    }

    /// Iterate over metadata for every backing dataset in this snapshot.
    pub fn datasets(&self) -> impl Iterator<Item = &DatasetEntry> {
        self.inner.datasets()
    }
}

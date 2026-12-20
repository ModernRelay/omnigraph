//! The tracing collector of the detached-only tables RFC (§Garbage
//! collection). `plan_collection` computes what a run deletes and deletes
//! nothing; `sweep_table` performs one location's plan. `cleanup` runs both
//! under its gates on the detached-only path and copies the counts onto its
//! rows; `Omnigraph::cleanup_plan` runs the plan alone for tests and the DST
//! oracle.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use futures::StreamExt;
use lance::index::DatasetIndexExt;
use lance_table::io::commit::{ManifestLocation, ManifestNamingScheme};
use lance_table::io::manifest::{read_manifest, read_manifest_indexes};

use crate::db::commit_graph::{CommitGraph, GraphCommit, Lineage, MergeBaseResolver};
use crate::db::manifest::cleanup_release::{CleanupRelease, ReleaseRoots, ReleaseSnapshot};
use crate::db::manifest::retention::{ManifestTagInventory, incarnation_digest, merge_input_owner};
use crate::db::manifest::{CatalogSnapshot, CollectorBranch, DatasetEntry, ManifestCoordinator};
use crate::db::omnigraph::Omnigraph;
use crate::error::{OmniError, Result};
use crate::seams::{decide_seam, fail};
use crate::storage_layer::SnapshotHandle;
use crate::table_store::{DeletedIdsRecord, StagingWitness, deleted_ids_record};

use super::promotion::{open_at, table_location};

decide_seam! {
    /// Inside the collector's read of one live branch's `__manifest`, after
    /// its version listing and before the commit times and registration rows
    /// it reads; all come from one open, so a publication landing here is
    /// invisible to every one of them.
    pub static CLEANUP_COLLECTOR_MID_BRANCH_READ = ("cleanup.collector_mid_branch_read", Unreachable, [Fail]);
}

decide_seam! {
    /// After the collector took every live branch's `__manifest` snapshot and
    /// before it lists the first table; a publication landing here is judged
    /// by the snapshot the run already holds.
    pub static CLEANUP_COLLECTOR_POST_SNAPSHOT = ("cleanup.collector_post_snapshot", Unreachable, [Fail]);
}

decide_seam! {
    /// The preparation is durable. Its successor must still inventory the pins.
    pub static CLEANUP_POST_RELEASE_PREPARATION = ("cleanup.post_release_preparation", Unreachable, [Fail]);
}

decide_seam! {
    /// The release is durable, before any file, tag or tree has been deleted.
    pub static CLEANUP_POST_RELEASE_COMPLETION = ("cleanup.post_release_completion", Unreachable, [Fail]);
}

decide_seam! {
    /// Before a write reads the store time of its detached manifest, in
    /// `verify_staged_objects`: a failure here is a failed manifest HEAD.
    pub static STAGED_VERIFY_MANIFEST_HEAD = ("staged_verify.manifest_head", Unreachable, [Fail]);
}

/// Days an object no listed manifest references must be older than before
/// the run deletes it: Lance's `UNVERIFIED_THRESHOLD_DAYS`, the window in
/// which a writer's files still await the manifest that would name them.
///
/// Both sides measure it on the store's clock. A run reads that clock before
/// it lists any table's manifests ([`store_clock`]) and deletes an unnamed
/// object only when the store dates it more than this before that reading. A
/// writer, once its detached manifest exists, proves that the store dates
/// every object the manifest added at most this before the manifest
/// ([`verify_staged_objects`]). A run that listed before the manifest existed
/// read its clock earlier still, so it finds every such object younger than
/// the threshold; a run that lists after it finds the object named. Either
/// way no run deletes an object a publishable manifest names.
pub const UNVERIFIED_THRESHOLD_DAYS: i64 = 7;

/// Where a run records the store's clock: a fixed name under `main`'s
/// `__manifest` location, outside every table location and branch tree, so
/// neither the orphan scan nor graph branch reclamation reads it.
const STORE_CLOCK_OBJECT: &str = "_omnigraph/collector_clock";

/// Write [`STORE_CLOCK_OBJECT`] under `home` on `store` and return the time
/// the store gives it: the store's clock, as the run's own PUT then HEAD see
/// it.
async fn read_store_clock(
    store: &lance::io::ObjectStore,
    home: &object_store::path::Path,
) -> Result<chrono::DateTime<chrono::Utc>> {
    let path = probe_join(home, STORE_CLOCK_OBJECT);
    object_store::ObjectStoreExt::put(
        store.inner.as_ref(),
        &path,
        object_store::PutPayload::from_static(b"collector clock"),
    )
    .await
    .map_err(|error| OmniError::storage(lance::Error::from(error)))?;
    let meta = object_store::ObjectStoreExt::head(store.inner.as_ref(), &path)
        .await
        .map_err(|error| OmniError::storage(lance::Error::from(error)))?;
    Ok(meta.last_modified)
}

/// The store a handle's objects live on, as a key: Lance's store prefix
/// (scheme and bucket or account), which every location on one store shares.
fn store_key(store: &lance::io::ObjectStore) -> String {
    store.store_prefix.clone()
}

/// The clock a collector run dates unreferenced objects by.
///
/// A plan reads nothing from the store, so it takes a clock it can name
/// without a request ([`OrphanClock::Advisory`]); only a sweep, which deletes
/// on the strength of the dates, takes the store's own
/// ([`OrphanClock::Stores`]). There is one clock per store: a table's
/// unreferenced objects are dated by the store that holds them, and a writer
/// dates its objects on the store of the manifest that names them
/// ([`verify_staged_objects`]), so each comparison reads one clock.
pub(crate) enum OrphanClock {
    /// A plan's reference time, usually the host's clock: it reports what a
    /// sweep starting then would find and deletes nothing, so no ordering
    /// argument rests on it.
    Advisory(chrono::DateTime<chrono::Utc>),
    /// A sweep's: each store's reading, by [`store_key`], made at most once
    /// per run and before the run lists any manifest on that store.
    Stores(HashMap<String, chrono::DateTime<chrono::Utc>>),
}

impl OrphanClock {
    /// A plan's clock: `now`, with no store request.
    pub(crate) fn advisory(now: chrono::DateTime<chrono::Utc>) -> Self {
        Self::Advisory(now)
    }

    /// A sweep's clock: reads each store's own the first time a location on
    /// it is needed.
    pub(crate) fn stores() -> Self {
        Self::Stores(HashMap::new())
    }

    /// The reading for the store holding `dataset`'s location, made now when
    /// the run holds none for that store. The object is written beside
    /// `home` when the run reads this store's clock for the first time.
    async fn reading(
        &mut self,
        dataset: &lance::Dataset,
        home: &object_store::path::Path,
        cost: &mut CollectorCost,
    ) -> Result<chrono::DateTime<chrono::Utc>> {
        match self {
            Self::Advisory(now) => Ok(*now),
            Self::Stores(readings) => {
                let store = dataset
                    .object_store(None)
                    .await
                    .map_err(OmniError::storage)?;
                let key = store_key(&store);
                if let Some(reading) = readings.get(&key) {
                    return Ok(*reading);
                }
                let reading = read_store_clock(&store, home).await?;
                cost.clock_reads += 1;
                readings.insert(key, reading);
                Ok(reading)
            }
        }
    }
}

/// One object a detached commit added at its table's store.
enum StagedObject {
    /// A data, deletion or deleted-ids file.
    File(
        std::sync::Arc<lance::io::ObjectStore>,
        object_store::path::Path,
    ),
    /// An index segment's directory, with the files its metadata lists when
    /// it lists them.
    IndexDirectory(
        std::sync::Arc<lance::io::ObjectStore>,
        object_store::path::Path,
        Option<Vec<String>>,
    ),
    /// The Blob sidecars of a new data file: whatever its directory holds.
    Sidecars(
        std::sync::Arc<lance::io::ObjectStore>,
        object_store::path::Path,
    ),
}

impl StagedObject {
    fn store(&self) -> &lance::io::ObjectStore {
        match self {
            Self::File(store, _) | Self::IndexDirectory(store, _, _) | Self::Sidecars(store, _) => {
                store
            }
        }
    }
}

/// Refuse a write whose detached commit names an object `cleanup` may have
/// collected, or may still collect, as an orphan: `committed` is the version
/// the write committed on `base` through `transactions`. Every object the
/// version references that `base` does not must still exist, and the store
/// must date it at most [`UNVERIFIED_THRESHOLD_DAYS`] before the manifest of
/// `committed`; see the threshold for why that closes the window between the
/// staging and the publication. Costs one HEAD for the manifest and for each
/// new file, and one listing for each new index segment and, on a table with
/// Blob columns, each new data file's sidecar directory, all at once. Reads
/// nothing else: what is new comes from the two manifests and the
/// transactions in memory.
pub(crate) async fn verify_staged_objects(
    base: &lance::Dataset,
    committed: &lance::Dataset,
    transactions: &[&lance::dataset::transaction::Transaction],
) -> Result<()> {
    use lance::dataset::transaction::Operation;

    let mut objects = Vec::new();
    let mut base_files = HashSet::new();
    let mut base_deletions = HashSet::new();
    for fragment in base.manifest().fragments.iter() {
        for file in fragment.referenced_lance_files() {
            base_files.insert((file.base_id, file.path.clone()));
        }
        if let Some(deletion) = fragment
            .deletion_file
            .as_ref()
            .filter(|file| !file.is_inline())
        {
            base_deletions.insert(
                deletion_file_location(base, fragment.id, deletion)
                    .await?
                    .1
                    .to_string(),
            );
        }
    }
    let has_blob_columns = committed
        .schema()
        .fields_pre_order()
        .any(|field| field.is_blob());
    for fragment in committed.manifest().fragments.iter() {
        for file in fragment.referenced_lance_files() {
            if base_files.contains(&(file.base_id, file.path.clone())) {
                continue;
            }
            let (store, path) = committed
                .resolve_data_file_location(file)
                .await
                .map_err(OmniError::storage)?;
            if has_blob_columns && let Some(stem) = file.path.strip_suffix(".lance") {
                let directory = probe_directory(committed, file.base_id, "data")?.join(stem);
                objects.push(StagedObject::Sidecars(store.clone(), directory));
            }
            objects.push(StagedObject::File(store, path));
        }
        if let Some(deletion) = fragment
            .deletion_file
            .as_ref()
            .filter(|file| !file.is_inline())
        {
            let (store, path) = deletion_file_location(committed, fragment.id, deletion).await?;
            if !base_deletions.contains(&path.to_string()) {
                objects.push(StagedObject::File(store, path));
            }
        }
    }
    for transaction in transactions {
        let indices: Vec<(Option<u32>, String, Option<Vec<String>>)> = match &transaction.operation
        {
            Operation::CreateIndex { new_indices, .. } => new_indices
                .iter()
                .map(|index| {
                    (
                        index.base_id,
                        index.uuid.to_string(),
                        index
                            .files
                            .as_ref()
                            .map(|files| files.iter().map(|file| file.path.clone()).collect()),
                    )
                })
                .collect(),
            Operation::Rewrite {
                rewritten_indices, ..
            } => rewritten_indices
                .iter()
                .map(|index| {
                    (
                        None,
                        index.new_id.to_string(),
                        index
                            .new_index_files
                            .as_ref()
                            .map(|files| files.iter().map(|file| file.path.clone()).collect()),
                    )
                })
                .collect(),
            _ => Vec::new(),
        };
        for (base_id, uuid, files) in indices {
            let store = committed
                .object_store(base_id)
                .await
                .map_err(OmniError::storage)?;
            let directory = probe_directory(committed, base_id, "_indices")?.join(uuid.as_str());
            objects.push(StagedObject::IndexDirectory(store, directory, files));
        }
        if let Some(DeletedIdsRecord::Spilled(relative)) = deleted_ids_record(transaction) {
            let store = committed
                .object_store(None)
                .await
                .map_err(OmniError::storage)?;
            objects.push(StagedObject::File(
                store,
                probe_join(&location_base(committed), &relative),
            ));
        }
    }
    if objects.is_empty() {
        return Ok(());
    }

    let manifest_store = committed
        .object_store(None)
        .await
        .map_err(OmniError::storage)?;
    // The comparison below reads one clock, the manifest's store. An object
    // another store holds is dated by a clock the manifest has no order
    // against, so the write is refused before publication rather than
    // trusted; every table location of a graph shares its root's store today.
    let manifest_store_key = store_key(&manifest_store);
    if let Some(foreign) = objects
        .iter()
        .find(|object| store_key(object.store()) != manifest_store_key)
    {
        return Err(OmniError::before_effect(OmniError::manifest_internal(
            format!(
                "a staged object lives on store '{}', not the manifest's '{}', \
                 so its age cannot be proven against the manifest's clock",
                store_key(foreign.store()),
                manifest_store_key
            ),
        )));
    }
    let concurrency = manifest_store.io_parallelism().max(1);
    let manifest_path = committed.manifest_location().path.clone();
    let named_at = async {
        // A failed HEAD is a storage error, as the real one below.
        fail(&STAGED_VERIFY_MANIFEST_HEAD).map_err(|injected| {
            OmniError::storage(lance::Error::from(object_store::Error::Generic {
                store: "staged_verify",
                source: injected.to_string().into(),
            }))
        })?;
        object_store::ObjectStoreExt::head(manifest_store.inner.as_ref(), &manifest_path)
            .await
            .map_err(|error| OmniError::storage(lance::Error::from(error)))
    };
    // Each object's store time, `None` for one the store no longer holds.
    let dated = futures::stream::iter(objects.into_iter().map(|object| async move {
        let head = |store: std::sync::Arc<lance::io::ObjectStore>,
                    path: object_store::path::Path| async move {
            match object_store::ObjectStoreExt::head(store.inner.as_ref(), &path).await {
                Ok(meta) => Ok(vec![(path.to_string(), Some(meta.last_modified))]),
                Err(object_store::Error::NotFound { .. }) => Ok(vec![(path.to_string(), None)]),
                Err(error) => Err(OmniError::storage(lance::Error::from(error))),
            }
        };
        match object {
            StagedObject::File(store, path) => head(store, path).await,
            StagedObject::IndexDirectory(store, directory, files) => {
                let listed = list_dated(&store, &directory).await?;
                let mut dated: Vec<_> = listed
                    .iter()
                    .map(|(path, time)| (path.clone(), Some(*time)))
                    .collect();
                match files {
                    Some(files) => {
                        for file in files {
                            let path = probe_join(&directory, &file).to_string();
                            if !listed.iter().any(|(listed, _)| *listed == path) {
                                dated.push((path, None));
                            }
                        }
                    }
                    None if dated.is_empty() => dated.push((directory.to_string(), None)),
                    None => {}
                }
                Ok(dated)
            }
            StagedObject::Sidecars(store, directory) => Ok(list_dated(&store, &directory)
                .await?
                .into_iter()
                .map(|(path, time)| (path, Some(time)))
                .collect()),
        }
    }))
    .buffer_unordered(concurrency);
    let (named_at, dated) = futures::join!(named_at, dated.collect::<Vec<Result<_>>>());
    let named_at = named_at?.last_modified;
    let threshold = chrono::Duration::days(UNVERIFIED_THRESHOLD_DAYS);
    for result in dated {
        for (object, written_at) in result? {
            let expired = match written_at {
                None => true,
                Some(written_at) => named_at - written_at > threshold,
            };
            if expired {
                return Err(OmniError::staged_object_expired(
                    object,
                    written_at.map(|time| time.to_rfc3339()),
                    named_at.to_rfc3339(),
                ));
            }
        }
    }
    Ok(())
}

/// Every object under `directory` with the time the store gives it.
async fn list_dated(
    store: &lance::io::ObjectStore,
    directory: &object_store::path::Path,
) -> Result<Vec<(String, chrono::DateTime<chrono::Utc>)>> {
    let mut entries = store.read_dir_all(directory, None);
    let mut dated = Vec::new();
    while let Some(entry) = entries.next().await {
        match entry {
            Ok(meta) => dated.push((meta.location.to_string(), meta.last_modified)),
            Err(lance::Error::NotFound { .. }) => break,
            Err(error) => return Err(OmniError::storage(error)),
        }
    }
    Ok(dated)
}

decide_seam! {
    /// Before the first delete in a table's sweep.
    pub static CLEANUP_SWEEP_PRE_MANIFEST_DELETE = ("cleanup.sweep_pre_manifest_delete", Unreachable, [Fail]);
}

decide_seam! {
    /// Between two manifests of one table's sweep.
    pub static CLEANUP_SWEEP_BETWEEN_MANIFESTS = ("cleanup.sweep_between_manifests", Unreachable, [Fail]);
}

decide_seam! {
    /// After the last manifest deletion and before any file deletion.
    pub static CLEANUP_SWEEP_PRE_FILE_DELETE = ("cleanup.sweep_pre_file_delete", Unreachable, [Fail]);
}

decide_seam! {
    /// After the published manifests and before the first dead staging.
    pub static CLEANUP_SWEEP_PRE_DEAD_MANIFEST_DELETE = ("cleanup.sweep_pre_dead_manifest_delete", Unreachable, [Fail]);
}

/// Requests the run made, for the two ceilings in `maintenance.rs`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CollectorCost {
    /// `__manifest` reads: one per live branch at HEAD plus one per retained
    /// version below HEAD.
    pub manifest_snapshots: u64,
    /// `__manifest` versions read for their commit time: under a cutoff,
    /// each live branch's versions the newest-N / HEAD / base rule does not
    /// already retain; none without one. The version numbers come from the
    /// `_versions/` listing, which reads no manifest.
    pub manifest_time_reads: u64,
    /// HEAD reads that prove the captured branch snapshots coexisted.
    pub manifest_rechecks: u64,
    /// Two listings per table location for versions and orphans. Each physical
    /// table also lists native trees once and tags at capture and revalidation.
    pub listings: u64,
    /// Table manifests opened: each chain link once, for its predecessor and
    /// its paths together, then each root, frozen linear version, unpublished
    /// manifest and sweep candidate the chain walk did not open, once for its
    /// paths.
    pub table_opens: u64,
    /// Index sections read: one per marked or examined manifest, and one more
    /// per root for the bases it borrows.
    pub index_reads: u64,
    /// Transaction files read for a spilled deleted-ids record: one per
    /// marked or examined manifest that names a transaction.
    pub transaction_reads: u64,
    /// Store clock readings, a write and a HEAD each: one per run, before any
    /// table's manifests are listed.
    pub clock_reads: u64,
}

/// The `__manifest` versions of one live branch the run's `--keep` and
/// `--older-than` retain, and the ones the prune would drop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetainedManifestVersions {
    pub branch: Option<String>,
    pub retained: Vec<u64>,
    pub would_prune: Vec<u64>,
}

/// The staging rule's verdict on a manifest no `__manifest` version named.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StagingVerdict {
    /// Its recorded authority is the branch's current authority: in flight.
    Live,
    /// Its publication can never land; the reason names which case.
    Dead(String),
    /// The snapshot cannot decide it; retained.
    Undecidable(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnpublishedManifest {
    pub version: u64,
    pub bytes: u64,
    pub verdict: StagingVerdict,
}

/// One table location's trace: what a deleting run would do there.
#[derive(Debug, Clone, Default)]
pub struct TableCollectionPlan {
    pub table_key: String,
    pub full_path: String,
    pub location: String,
    /// Detached manifests the `_versions/` listing shows.
    pub present_manifests: BTreeSet<u64>,
    /// Their sizes from the same listing.
    pub manifest_bytes: BTreeMap<u64, u64>,
    /// Linear versions the listing shows.
    pub linear_present: BTreeSet<u64>,
    /// The newest `omnigraph.last_linear_version` any registration records:
    /// a permanent root; linear versions above it are foreign.
    pub last_linear_version: Option<u64>,
    /// Detached versions a `__manifest` version ever named, present in the
    /// listing, with the chain links behind them.
    pub published_set: BTreeSet<u64>,
    /// Members of the published set a retained `__manifest` version pins.
    pub roots: BTreeSet<u64>,
    /// Linear registrations a retained `__manifest` version pins, native
    /// table tags, and the permanent last linear version.
    pub linear_roots: BTreeSet<u64>,
    /// Paths under the location every root references, relative to it.
    pub marked_paths: BTreeSet<String>,
    /// Published, unrooted manifests still present, a chain's links before its
    /// tip: the run deletes them.
    pub sweep: Vec<u64>,
    /// Linear versions below the last linear version that a registration
    /// named and no retained `__manifest` version pins: the run deletes them.
    pub linear_sweep: Vec<u64>,
    /// Paths only the swept manifests reference: the run deletes them.
    pub sweep_paths: BTreeSet<String>,
    pub unpublished: Vec<UnpublishedManifest>,
    /// Paths only the dead stagings reference: the run deletes them with
    /// their manifests.
    pub dead_paths: BTreeSet<String>,
    /// Paths under the location any listed manifest references, roots and
    /// garbage alike: what the orphan rule tests against.
    pub referenced_paths: BTreeSet<String>,
    /// Objects no listed manifest references, older than
    /// [`UNVERIFIED_THRESHOLD_DAYS`]: the run deletes them.
    pub orphan_paths: BTreeSet<String>,
    pub orphan_bytes: u64,
    /// Physical object-store prefixes borrowed by retained native snapshots.
    pub(crate) borrowed_origins: BTreeSet<String>,
    /// Keep Lance's normalized path. Rebuilding it from a string escapes keys again.
    pub(crate) object_base: object_store::path::Path,
    /// The sizes the location's listing gave for the paths the run deletes,
    /// an orphan `_indices/<uuid>` directory as the sum of its files.
    listed_sizes: BTreeMap<String, u64>,
    /// Linear versions above the last registered linear version.
    pub foreign_versions: Vec<u64>,
    /// A root the listing does not show, or a trace that did not finish.
    pub errors: Vec<String>,
}

/// The four collector fields of one `cleanup` row.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CollectorRowSummary {
    pub manifests_removed: u64,
    pub unpublished_manifests: u64,
    pub unpublished_bytes: u64,
    pub foreign_versions: Vec<u64>,
}

/// One unattached snapshot's candidate tag with its place in its chain (RFC
/// "Unattached graph branches"): the parent link orders a chain's release
/// descendants first, and a retained record's link names the ancestors it
/// keeps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnattachedTagRecord {
    pub name: String,
    pub graph_commit_id: String,
    pub parent_commit_id: String,
    pub root_commit_id: String,
}

#[derive(Debug, Clone, Default)]
pub struct CollectorReport {
    pub branches: Vec<RetainedManifestVersions>,
    pub tables: Vec<TableCollectionPlan>,
    pub cost: CollectorCost,
    /// The release and proposed roots from the same capture as the sweep.
    pub(super) release: Option<ReleaseInventory>,
    /// Nonce-owned tags whose target can no longer publish, released only by
    /// destructive cleanup after planning. Inspection never mutates storage.
    pub(crate) expired_merge_input_tags: Vec<String>,
    /// Proposal tags whose unpublished commit can no longer be published
    /// (RFC "Unpublished graph commits"), released beside the merge-input
    /// tags by destructive cleanup.
    pub(crate) expired_unpublished_tags: Vec<String>,
    /// Candidate tags of expired unattached snapshots, released by
    /// destructive cleanup in the order [`unattached_release_order`] gives.
    pub expired_unattached_tags: Vec<UnattachedTagRecord>,
    /// Candidate tags of live or undecidable snapshots and the ancestors
    /// they retain: their complete result pins are roots.
    pub retained_unattached_tags: Vec<UnattachedTagRecord>,
    /// Retired graph trees still supplying an exact root or imported lineage.
    pub(crate) protected_manifest_branches: HashSet<String>,
    /// Native table branches and the file origins their manifests borrow.
    pub(crate) auxiliary_file_origins: BTreeSet<String>,
}

#[derive(Debug, Clone)]
pub(super) struct ReleaseInventory {
    version: u64,
    previous: CleanupRelease,
    roots: ReleaseRoots,
    pins: BTreeMap<String, ReleaseSnapshot>,
}

impl ReleaseInventory {
    async fn capture(main: &CollectorBranch) -> Result<Option<Self>> {
        let dataset = main.dataset();
        crate::db::manifest::migrations::guard_stamp(dataset)?;
        let branches = crate::db::manifest::BranchRows::decode(dataset.manifest())?;
        Ok(Some(Self {
            version: main.head_version(),
            previous: CleanupRelease::read(dataset).await?,
            roots: ReleaseRoots::at_registry(&branches),
            pins: BTreeMap::new(),
        }))
    }
}

impl CollectorReport {
    /// The row fields of one table path, summed over its locations (the main
    /// dataset and its forks); `foreign_versions` from the main location. A
    /// table with a location whose trace did not finish gets zeros: a partial
    /// plan is not a count.
    pub fn row_summary(&self, full_path: &str) -> CollectorRowSummary {
        let mut summary = CollectorRowSummary::default();
        let plans = self
            .tables
            .iter()
            .filter(|plan| plan.full_path == full_path)
            .collect::<Vec<_>>();
        if plans.iter().any(|plan| !plan.errors.is_empty()) {
            return summary;
        }
        for plan in plans {
            summary.manifests_removed += plan.would_remove().len() as u64;
            summary.unpublished_manifests += plan.unpublished.len() as u64;
            summary.unpublished_bytes += plan.unpublished.iter().map(|m| m.bytes).sum::<u64>();
            if plan.location == plan.full_path {
                summary.foreign_versions = plan.foreign_versions.clone();
            }
        }
        summary
    }

    pub fn table(&self, location: &str) -> Option<&TableCollectionPlan> {
        self.tables.iter().find(|plan| plan.location == location)
    }
}

impl TableCollectionPlan {
    /// The published manifests a deleting run removes at this location: the
    /// detached sweep, then the linear one.
    pub fn would_remove(&self) -> Vec<u64> {
        self.sweep
            .iter()
            .chain(self.linear_sweep.iter())
            .copied()
            .collect()
    }

    /// The unpublished manifests the staging rule judged dead.
    pub fn dead_stagings(&self) -> Vec<u64> {
        self.unpublished
            .iter()
            .filter(|manifest| matches!(manifest.verdict, StagingVerdict::Dead(_)))
            .map(|manifest| manifest.version)
            .collect()
    }
}

/// What one location's deleting pass removed so far; partial on an error.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SweepStats {
    /// Manifests deleted, published and dead alike.
    pub manifests_removed: u64,
    pub bytes_removed: u64,
    /// Dead stagings among the manifests deleted.
    pub unpublished_removed: u64,
}

/// Delete every swept manifest before any of their files. Multiple versions
/// may share a file, so interleaving the deletes could leave a visible
/// version pointing at missing data. Delete chain links before their tips
/// so a retry can discover the remaining links. Unreferenced files left by
/// an interruption are subject to the usual orphan age on the next pass.
pub(crate) async fn sweep_table(
    db: &Omnigraph,
    plan: &TableCollectionPlan,
    stats: &mut SweepStats,
) -> Result<()> {
    if !plan.errors.is_empty() {
        return Err(OmniError::manifest_conflict(format!(
            "{}: the collector's trace did not finish, nothing is deleted: {}",
            plan.location,
            plan.errors.join("; ")
        )));
    }
    let Some(root) = plan.roots.iter().chain(plan.linear_roots.iter()).next() else {
        return Ok(());
    };
    let Some(handle) = open_at(db, &plan.location, *root).await? else {
        return Err(OmniError::manifest_conflict(format!(
            "{}: root version {root} is not openable, nothing is deleted",
            plan.location
        )));
    };
    let dataset = handle.dataset();
    let store = dataset
        .object_store(None)
        .await
        .map_err(OmniError::storage)?;
    let naming = dataset.manifest_location().naming_scheme;
    let base = location_base(dataset);
    fail(&CLEANUP_SWEEP_PRE_MANIFEST_DELETE)?;
    for (index, version) in plan.would_remove().iter().enumerate() {
        if index > 0 {
            fail(&CLEANUP_SWEEP_BETWEEN_MANIFESTS)?;
        }
        let manifest = naming.manifest_path(&base, *version);
        let known = plan.manifest_bytes.get(version).copied();
        stats.bytes_removed += delete_object(&store, &manifest, known).await?;
        stats.manifests_removed += 1;
    }
    let dead = plan.dead_stagings();
    if !dead.is_empty() {
        fail(&CLEANUP_SWEEP_PRE_DEAD_MANIFEST_DELETE)?;
    }
    for version in dead {
        let manifest = naming.manifest_path(&base, version);
        let known = plan.manifest_bytes.get(&version).copied();
        stats.bytes_removed += delete_object(&store, &manifest, known).await?;
        stats.manifests_removed += 1;
        stats.unpublished_removed += 1;
    }
    fail(&CLEANUP_SWEEP_PRE_FILE_DELETE)?;
    for paths in [&plan.sweep_paths, &plan.dead_paths, &plan.orphan_paths] {
        stats.bytes_removed += delete_paths(&store, &base, paths, &plan.listed_sizes).await?;
    }
    Ok(())
}

/// The location's base path in its object store: the parent of `_versions/`.
fn location_base(dataset: &lance::Dataset) -> object_store::path::Path {
    let versions_dir = dataset.versions_dir();
    let mut parts: Vec<_> = versions_dir.parts().collect();
    parts.pop();
    parts.into_iter().collect()
}

/// Delete the location-relative `paths` (never an inherited `base:` file),
/// an `_indices/<uuid>` entry as a directory; returns the bytes freed, a
/// file at the size the plan's listing gave (`sizes`), with a file an
/// earlier pass already removed counting nothing. The local store reports
/// an absent index directory as `NotFound`; object stores list it empty.
async fn delete_paths(
    store: &lance::io::ObjectStore,
    base: &object_store::path::Path,
    paths: &BTreeSet<String>,
    sizes: &BTreeMap<String, u64>,
) -> Result<u64> {
    let mut files = Vec::new();
    for path in paths {
        if path.starts_with("base:") {
            continue;
        }
        let full = probe_join(base, path);
        if path.starts_with("_indices/") {
            match store.remove_dir_all(full).await {
                Ok(()) | Err(lance::Error::NotFound { .. }) => {}
                Err(error) => return Err(OmniError::storage(error)),
            }
            continue;
        }
        let size = match sizes.get(path) {
            Some(size) => *size,
            None => match store.size(&full).await {
                Ok(size) => size,
                Err(lance::Error::NotFound { .. }) => continue,
                Err(error) => return Err(OmniError::storage(error)),
            },
        };
        files.push((full, size));
    }
    delete_files(store, files).await
}

/// Delete `files` through one delete stream of the table's store, which S3
/// sends as `DeleteObjects` requests of up to 1,000 keys and other stores
/// delete concurrently. No visible manifest still needs any of these files.
/// Returns the bytes of the files the store reported removed,
/// at each file's `(path, size)`. An absent file counts nothing only on a
/// store that reports it absent: S3 `DeleteObjects` and the read-through
/// store report it removed, so its listed size counts.
async fn delete_files(
    store: &lance::io::ObjectStore,
    files: Vec<(object_store::path::Path, u64)>,
) -> Result<u64> {
    if files.is_empty() {
        return Ok(0);
    }
    let sizes: HashMap<object_store::path::Path, u64> = files.iter().cloned().collect();
    let locations = futures::stream::iter(files.into_iter().map(|(path, _)| Ok(path))).boxed();
    let mut removed = store.inner.delete_stream(locations);
    let mut bytes = 0;
    while let Some(result) = removed.next().await {
        match result {
            Ok(path) => bytes += sizes.get(&path).copied().unwrap_or(0),
            Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(OmniError::storage(lance::Error::from(error))),
        }
    }
    Ok(bytes)
}

/// Delete one object and return its size (`known` when the listing gave it).
/// An object an earlier pass removed counts nothing only on a store that
/// reports it absent: S3 and the read-through store report the delete of an
/// absent key as done, so a `known` size counts there.
async fn delete_object(
    store: &lance::io::ObjectStore,
    path: &object_store::path::Path,
    known: Option<u64>,
) -> Result<u64> {
    let size = match known {
        Some(size) => size,
        None => match store.size(path).await {
            Ok(size) => size,
            Err(lance::Error::NotFound { .. }) => return Ok(0),
            Err(error) => return Err(OmniError::storage(error)),
        },
    };
    match store.delete(path).await {
        Ok(()) => Ok(size),
        Err(lance::Error::NotFound { .. }) => Ok(0),
        Err(error) => Err(OmniError::storage(error)),
    }
}

/// Exact retained objects captured before cleanup, including inherited files
/// and every member of legacy index directories. This snapshot holds no GC authority.
#[derive(Clone, Default)]
pub struct CollectorPathSnapshot {
    objects: Vec<RetainedObject>,
    missing_at_capture: Vec<(String, String)>,
}

#[derive(Clone)]
struct RetainedObject {
    location: String,
    path: object_store::path::Path,
    store: std::sync::Arc<lance::io::ObjectStore>,
}

impl CollectorPathSnapshot {
    /// Probe the exact captured object inventory without refreshing its roots
    /// or re-listing legacy index directories after deletion.
    pub async fn missing_paths(&self) -> Result<Vec<(String, String)>> {
        let mut missing: BTreeSet<_> = self.missing_at_capture.iter().cloned().collect();
        for object in &self.objects {
            if !object
                .store
                .exists(&object.path)
                .await
                .map_err(OmniError::storage)?
            {
                missing.insert((object.location.clone(), object.path.to_string()));
            }
        }
        Ok(missing.into_iter().collect())
    }

    /// The location of a captured object that no longer exists, or `None`
    /// when every one does. Probes at most `concurrency` objects at once and
    /// stops at the first missing one, so a complete inventory costs one
    /// request per object and an incomplete one usually far fewer.
    pub(crate) async fn first_missing_location(
        &self,
        concurrency: usize,
    ) -> Result<Option<String>> {
        use futures::StreamExt;
        if let Some((location, _)) = self.missing_at_capture.first() {
            return Ok(Some(location.clone()));
        }
        let mut probes = futures::stream::iter(self.objects.iter().cloned())
            .map(|object| async move {
                let present = object
                    .store
                    .exists(&object.path)
                    .await
                    .map_err(OmniError::storage)?;
                Ok::<_, OmniError>((!present).then_some(object.location))
            })
            .buffer_unordered(concurrency.max(1));
        while let Some(probed) = probes.next().await {
            if let Some(location) = probed? {
                return Ok(Some(location));
            }
        }
        Ok(None)
    }

    /// Move `other`'s captured objects into this inventory.
    pub(crate) fn absorb(&mut self, other: CollectorPathSnapshot) {
        self.objects.extend(other.objects);
        self.missing_at_capture.extend(other.missing_at_capture);
    }

    fn insert(
        &mut self,
        location: &str,
        store: std::sync::Arc<lance::io::ObjectStore>,
        path: object_store::path::Path,
    ) {
        self.objects.push(RetainedObject {
            location: location.to_string(),
            path,
            store,
        });
    }
}

fn probe_join(base: &object_store::path::Path, relative: &str) -> object_store::path::Path {
    base.parts()
        .chain(object_store::path::Path::from(relative).parts())
        .collect()
}

/// Resolve one root's own base-id namespace using Lance's directory rules.
fn probe_directory(
    dataset: &lance::Dataset,
    base_id: Option<u32>,
    directory: &str,
) -> Result<object_store::path::Path> {
    let Some(base_id) = base_id else {
        let base = location_base(dataset);
        return Ok(if directory.is_empty() {
            base
        } else {
            base.clone().join(directory)
        });
    };
    let base = dataset.manifest().base_paths.get(&base_id).ok_or_else(|| {
        OmniError::manifest(format!("retained root has unknown base path {base_id}"))
    })?;
    if directory.is_empty() && !base.is_dataset_root {
        return Err(OmniError::manifest(format!(
            "deletion base {base_id} is not a dataset root"
        )));
    }
    let path = base
        .extract_path(dataset.session().store_registry())
        .map_err(OmniError::storage)?;
    Ok(if base.is_dataset_root && !directory.is_empty() {
        path.join(directory)
    } else {
        path
    })
}

/// The store and path of fragment `fragment_id`'s deletion file, under the
/// dataset root or its base, which must be a dataset root.
pub(crate) async fn deletion_file_location(
    dataset: &lance::Dataset,
    fragment_id: u64,
    deletion: &lance_table::format::DeletionFile,
) -> Result<(
    std::sync::Arc<lance::io::ObjectStore>,
    object_store::path::Path,
)> {
    let store = dataset
        .object_store(deletion.base_id)
        .await
        .map_err(OmniError::storage)?;
    let base = probe_directory(dataset, deletion.base_id, "")?;
    let path = lance_table::io::deletion::deletion_file_path(&base, fragment_id, deletion);
    Ok((store, path))
}

async fn capture_index_paths(
    snapshot: &mut CollectorPathSnapshot,
    dataset: &lance::Dataset,
    location: &str,
    index: &lance_table::format::IndexMetadata,
) -> Result<()> {
    let store = dataset
        .object_store(index.base_id)
        .await
        .map_err(OmniError::storage)?;
    let directory =
        probe_directory(dataset, index.base_id, "_indices")?.join(index.uuid.to_string());
    if let Some(files) = &index.files {
        if files.is_empty() {
            snapshot
                .missing_at_capture
                .push((location.to_string(), directory.to_string()));
        }
        for file in files {
            snapshot.insert(location, store.clone(), probe_join(&directory, &file.path));
        }
    } else {
        let mut entries = store.read_dir_all(&directory, None);
        let mut found = false;
        while let Some(entry) = entries.next().await {
            let entry = entry.map_err(OmniError::storage)?;
            found = true;
            snapshot.insert(location, store.clone(), entry.location);
        }
        if !found {
            snapshot
                .missing_at_capture
                .push((location.to_string(), directory.to_string()));
        }
    }
    Ok(())
}

pub(crate) async fn capture_dataset_paths(
    snapshot: &mut CollectorPathSnapshot,
    dataset: &lance::Dataset,
    location: &str,
) -> Result<()> {
    let local = dataset
        .object_store(None)
        .await
        .map_err(OmniError::storage)?;
    let base = location_base(dataset);
    snapshot.insert(
        location,
        local.clone(),
        dataset.manifest_location().path.clone(),
    );
    for fragment in dataset.manifest().fragments.iter() {
        for file in fragment.referenced_lance_files() {
            let (store, path) = dataset
                .resolve_data_file_location(file)
                .await
                .map_err(OmniError::storage)?;
            snapshot.insert(location, store, path);
        }
        if let Some(deletion) = fragment
            .deletion_file
            .as_ref()
            .filter(|file| !file.is_inline())
        {
            let (store, path) = deletion_file_location(dataset, fragment.id, deletion).await?;
            snapshot.insert(location, store, path);
        }
    }
    if let Some(transaction) = &dataset.manifest().transaction_file {
        snapshot.insert(
            location,
            local.clone(),
            base.clone()
                .join("_transactions")
                .join(transaction.as_str()),
        );
        if let Some(DeletedIdsRecord::Spilled(relative)) = dataset
            .read_transaction()
            .await
            .map_err(OmniError::storage)?
            .as_ref()
            .and_then(deleted_ids_record)
        {
            snapshot.insert(location, local, probe_join(&base, &relative));
        }
    }
    for index in dataset
        .load_indices()
        .await
        .map_err(OmniError::storage)?
        .iter()
    {
        capture_index_paths(snapshot, dataset, location, index).await?;
    }
    Ok(())
}

/// Capture every retained root separately: base ids are scoped to a manifest.
pub(crate) async fn capture_marked_paths(
    db: &Omnigraph,
    report: &CollectorReport,
) -> Result<CollectorPathSnapshot> {
    let mut snapshot = CollectorPathSnapshot::default();
    for plan in report.tables.iter().filter(|plan| plan.errors.is_empty()) {
        for root in plan.roots.iter().chain(plan.linear_roots.iter()) {
            let Some(handle) = open_at(db, &plan.location, *root).await? else {
                snapshot
                    .missing_at_capture
                    .push((plan.location.clone(), format!("root {root}")));
                continue;
            };
            capture_dataset_paths(&mut snapshot, handle.dataset(), &plan.location).await?;
        }
    }
    Ok(snapshot)
}

/// Probe current retained objects; preserve a path snapshot across cleanup to
/// detect missing siblings in legacy indices without metadata file lists.
pub(crate) async fn missing_marked_paths(
    db: &Omnigraph,
    report: &CollectorReport,
) -> Result<Vec<(String, String)>> {
    capture_marked_paths(db, report)
        .await?
        .missing_paths()
        .await
}

/// One table pin of a `__manifest` version: the table, its branch and the
/// physical version pinned.
type TablePinKey = (String, Option<String>, u64);

fn table_pin_keys(entries: &[DatasetEntry]) -> Vec<TablePinKey> {
    let mut keys: Vec<TablePinKey> = entries
        .iter()
        .map(|entry| {
            (
                entry.dataset_path.clone(),
                entry.native_dataset_branch.clone(),
                entry.published_dataset_version,
            )
        })
        .collect();
    keys.sort();
    keys
}

/// Whether a branch whose version moved since the capture still has the
/// captured head and pins: a control row advanced it and nothing it reads
/// changed, so the capture stands.
async fn cut_unchanged(current: &CollectorBranch, view: &BranchView) -> Result<bool> {
    let head = current
        .snapshot()
        .await?
        .graph_head(view.branch.as_deref())
        .map(str::to_string);
    Ok(head == view.head && table_pin_keys(&current.rows().await?) == view.cut)
}

struct BranchView {
    branch: Option<String>,
    identifier: String,
    manifest_version: u64,
    /// The pins of the captured version, which a control row on main (a
    /// branch row, a retired row, an epoch claim) leaves as they are while it
    /// advances the version.
    cut: Vec<TablePinKey>,
    head: Option<String>,
    commit_graph: CommitGraph,
    /// The lineage of the captured head, read when a staging's judgement
    /// first needs it.
    ancestry: Option<Lineage>,
    /// The branch's first-parent lineage strictly below the snapshot's head,
    /// walked as far as a staging's judgement needed it.
    lineage: HashSet<String>,
    lineage_cursor: Option<String>,
    lineage_started: bool,
}

impl BranchView {
    /// Whether `commit` sits on the branch's first-parent lineage strictly
    /// below the snapshot's head. The walk starts at that head, so a commit
    /// published after the snapshot is never found.
    async fn lineage_holds(&mut self, commit: &str) -> Result<bool> {
        if self.lineage.contains(commit) {
            return Ok(true);
        }
        if !self.lineage_started {
            self.lineage_started = true;
            let Some(head) = self.head.clone() else {
                return Ok(false);
            };
            let ancestry = self.commit_graph.lineage().await?;
            self.lineage_cursor = ancestry
                .get_commit(&head)
                .and_then(|commit| commit.parent_commit_id.clone());
            self.ancestry = Some(ancestry);
        }
        let ancestry = self.ancestry.as_ref();
        while let Some(id) = self.lineage_cursor.take() {
            self.lineage_cursor = ancestry
                .and_then(|ancestry| ancestry.get_commit(&id))
                .and_then(|commit| commit.parent_commit_id.clone())
                .filter(|parent| !self.lineage.contains(parent));
            self.lineage.insert(id.clone());
            if id == commit {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// The form a staging witness records a branch incarnation in.
fn incarnation_key(identifier: &lance::dataset::refs::BranchIdentifier) -> Result<String> {
    serde_json::to_string(identifier).map_err(|error| {
        OmniError::manifest_internal(format!("branch identifier is not serializable: {error}"))
    })
}

/// The `__manifest` versions of one live branch that `keep` and `cutoff`
/// retain, and the ones they prune, both ascending: the newest-N /
/// newer-than rule of Lance's `cleanup_old_versions`, applied to graph
/// commits (`__manifest` versions) per branch rather than to a table's Lance
/// versions. HEAD is always among them and, with `keep_base` (a graph branch,
/// deleting), its oldest: the fork-point merge base.
///
/// Every policy takes the version numbers from the `_versions/` listing,
/// which reads no manifest (Lance's `retain_n_versions` does the same,
/// lance#9019). A commit time is read only where it decides: for the
/// versions the newest-N / HEAD / base rule leaves undecided, and only under
/// a cutoff. Manifest times are not monotonic in the version (each writer
/// stamps its own clock), so every undecided version is read, as many at
/// once as the store's I/O parallelism allows.
async fn retained_versions(
    opened: &CollectorBranch,
    keep: Option<u32>,
    cutoff: Option<chrono::DateTime<chrono::Utc>>,
    keep_base: bool,
    cost: &mut CollectorCost,
) -> Result<(Vec<u64>, Vec<u64>)> {
    let versions = opened.version_numbers().await?;
    fail(&CLEANUP_COLLECTOR_MID_BRANCH_READ)?;
    let (mut retained, undecided) = retained_by_position(&versions, keep, keep_base);
    let Some(cutoff) = cutoff else {
        return Ok((retained, undecided));
    };
    cost.manifest_time_reads += undecided.len() as u64;
    let mut would_prune = Vec::new();
    let read = opened.read_versions(&undecided).await?;
    for (listed, manifest) in undecided.into_iter().zip(read) {
        if manifest.timestamp >= cutoff {
            retained.push(listed);
        } else {
            would_prune.push(listed);
        }
    }
    retained.sort_unstable();
    Ok((retained, would_prune))
}

/// Choose the first content publication to retain. A claim, release, or
/// registration can advance the native version without spending a place in
/// `--keep`. A clock reversal between commits cannot leave a hole above the
/// floor. A fork also retains its inherited snapshot on its own tree.
async fn released_versions(
    opened: &CollectorBranch,
    graph: &CommitGraph,
    keep: Option<u32>,
    cutoff: Option<chrono::DateTime<chrono::Utc>>,
    release: &mut ReleaseInventory,
    cost: &mut CollectorCost,
) -> Result<(Vec<u64>, Vec<u64>)> {
    let versions = opened.version_numbers().await?;
    fail(&CLEANUP_COLLECTOR_MID_BRANCH_READ)?;
    let native = opened
        .dataset()
        .manifest()
        .branch
        .as_deref()
        .unwrap_or("main");
    let mut publications = BTreeMap::new();
    let lineage = graph.lineage().await?;
    let mut commit = lineage.head();
    loop {
        let snapshot = ReleaseSnapshot::from_commit(commit)?;
        if snapshot.native != native {
            if !release.previous.completed_retains(&snapshot) {
                return Err(OmniError::manifest_conflict(format!(
                    "the fork point of '{native}' was released before this branch was captured"
                )));
            }
            release.roots.bases.insert(snapshot);
            break;
        }
        publications.insert(snapshot.version, snapshot);
        let Some(parent_id) = commit.parent_commit_id.as_deref() else {
            break;
        };
        let parent = lineage.get_commit(parent_id).ok_or_else(|| {
            OmniError::manifest_conflict(format!("missing parent '{parent_id}' in '{native}'"))
        })?;
        if parent.generation >= commit.generation {
            return Err(OmniError::manifest_conflict(format!(
                "invalid generation of parent '{parent_id}' in '{native}'"
            )));
        }
        commit = parent;
    }
    let base_version = opened
        .dataset()
        .manifest()
        .branch
        .as_ref()
        .and_then(|_| versions.iter().min().copied());
    let mut retained = BTreeSet::from([opened.head_version()]);
    retained.extend(base_version);
    let keep = keep.unwrap_or(1).max(1) as usize;
    if let Some(floor) = publications
        .keys()
        .nth(publications.len().saturating_sub(keep))
    {
        let mut floor = *floor;
        let previous_floor = release
            .previous
            .completed
            .as_ref()
            .and_then(|completed| completed.roots.floor_version(native))
            .unwrap_or(0);
        floor = floor.max(previous_floor);
        if let Some(cutoff) = cutoff {
            let undecided: Vec<_> = publications
                .range(previous_floor..floor)
                .map(|(version, _)| *version)
                .filter(|v| Some(*v) != base_version)
                .collect();
            cost.manifest_time_reads += undecided.len() as u64;
            for (version, manifest) in undecided
                .iter()
                .zip(opened.read_versions(&undecided).await?)
            {
                if manifest.timestamp >= cutoff {
                    floor = floor.min(*version);
                }
            }
        }
        let exact = publications.get(&floor).ok_or_else(|| {
            OmniError::manifest_conflict(format!(
                "the completed floor of '{native}' is absent from its publication chain"
            ))
        })?;
        release.roots.set_floor(exact.clone());
        retained.extend(publications.range(floor..).map(|(version, _)| *version));
    }
    let listed: BTreeSet<_> = versions.iter().copied().collect();
    if let Some(missing) = retained.difference(&listed).next() {
        return Err(OmniError::manifest_conflict(format!(
            "the retained publication {missing} on '{native}' is missing"
        )));
    }
    Ok(versions
        .into_iter()
        .partition(|version| retained.contains(version)))
}

/// The part of the retention rule that version numbers decide: HEAD, the
/// newest `keep` and, with `keep_base`, the oldest are retained; the rest,
/// ascending, are left to the cutoff, and pruned without one.
fn retained_by_position(
    versions: &[u64],
    keep: Option<u32>,
    keep_base: bool,
) -> (Vec<u64>, Vec<u64>) {
    let mut sorted = versions.to_vec();
    sorted.sort_unstable();
    let (Some(&base), Some(&head)) = (sorted.first(), sorted.last()) else {
        return (Vec::new(), Vec::new());
    };
    let floor = keep.map(|keep| sorted[sorted.len().saturating_sub((keep as usize).max(1))]);
    sorted.into_iter().partition(|&version| {
        version == head
            || (keep_base && version == base)
            || floor.is_some_and(|floor| version >= floor)
    })
}

/// Physical versions named by graph registrations at one table location.
#[derive(Default)]
struct TablePins {
    detached: BTreeMap<u64, String>,
    linear: BTreeSet<u64>,
}

impl TablePins {
    fn record(&mut self, entry: &DatasetEntry) -> Result<()> {
        let metadata = &entry.version_metadata;
        let version = metadata.pinned_version(entry.published_dataset_version)?;
        if let Some(uuid) = metadata.transaction_uuid() {
            let recorded = self
                .detached
                .entry(version)
                .or_insert_with(|| uuid.to_owned());
            if recorded != uuid {
                return Err(OmniError::manifest_internal(format!(
                    "conflicting transactions for detached version {version} of {}",
                    entry.dataset_path
                )));
            }
        } else {
            self.linear.insert(version);
        }
        Ok(())
    }

    fn check_transaction(&self, version: u64, uuid: &str) -> Result<()> {
        if self
            .detached
            .get(&version)
            .is_some_and(|expected| expected != uuid)
        {
            return Err(OmniError::manifest_internal(format!(
                "detached version {version} does not match its registered transaction"
            )));
        }
        Ok(())
    }
}

type PinRoots = HashMap<String, TablePins>;

/// Per table location, its `(type key, full path, native table branch)`.
type TableLocations = BTreeMap<String, (String, String, Option<String>)>;

/// Record every physical pin of one retained `__manifest` version.
fn record_roots(
    db: &Omnigraph,
    snapshot: &CatalogSnapshot,
    roots: &mut PinRoots,
    tables: &mut TableLocations,
) -> Result<()> {
    for entry in snapshot.datasets() {
        let full_path = format!("{}/{}", db.root_uri(), entry.dataset_path);
        let location = table_location(&full_path, entry.native_dataset_branch.as_deref());
        tables.entry(location.clone()).or_insert_with(|| {
            (
                entry.type_key.clone(),
                full_path.clone(),
                entry.native_dataset_branch.clone(),
            )
        });
        roots.entry(location).or_default().record(entry)?;
    }
    Ok(())
}

/// The ids of the recorded chain ancestors of `id`, nearest first: the walk
/// follows `parents` and stops at a published parent (one no record names)
/// or after as many hops as there are records, so a cycle cannot loop.
fn chain_ancestors<'a>(id: &'a str, parents: &HashMap<&'a str, &'a str>) -> Vec<&'a str> {
    let mut ancestors = Vec::new();
    let mut cursor = id;
    while ancestors.len() < parents.len()
        && let Some(parent) = parents.get(cursor)
    {
        ancestors.push(cursor);
        cursor = *parent;
    }
    ancestors
}

/// The expired unattached tags a deleting run releases, in release order:
/// grouped by root, descendants before ancestors (depth descending, then
/// name). An expired record with a retained descendant, live or
/// undecidable, is left out with every ancestor of it: a retained
/// snapshot's bases stay addressable until it is gone.
pub fn unattached_release_order<'a>(
    expired: &'a [UnattachedTagRecord],
    retained: &[UnattachedTagRecord],
) -> Vec<&'a UnattachedTagRecord> {
    let parents: HashMap<&str, &str> = expired
        .iter()
        .chain(retained)
        .map(|record| {
            (
                record.graph_commit_id.as_str(),
                record.parent_commit_id.as_str(),
            )
        })
        .collect();
    let mut blocked = HashSet::new();
    let mut incomplete_roots = HashSet::new();
    for record in retained {
        let ancestors = chain_ancestors(&record.parent_commit_id, &parents);
        if record.graph_commit_id != record.root_commit_id
            && !ancestors.contains(&record.root_commit_id.as_str())
        {
            incomplete_roots.insert(record.root_commit_id.as_str());
        }
        blocked.extend(ancestors);
    }
    let mut order: Vec<(&'a UnattachedTagRecord, usize)> = expired
        .iter()
        .filter(|record| {
            !blocked.contains(record.graph_commit_id.as_str())
                && !incomplete_roots.contains(record.root_commit_id.as_str())
        })
        .map(|record| {
            let depth = chain_ancestors(&record.parent_commit_id, &parents).len();
            (record, depth)
        })
        .collect();
    order.sort_by(|(a, depth_a), (b, depth_b)| {
        a.root_commit_id
            .cmp(&b.root_commit_id)
            .then(depth_b.cmp(depth_a))
            .then(a.name.cmp(&b.name))
    });
    order.into_iter().map(|(record, _)| record).collect()
}

/// The merge bases of every pair of captured heads, over the lineages of those
/// heads. Retired histories supply records no lineage carries.
async fn retained_merge_bases(
    db: &Omnigraph,
    branches: &[(Option<String>, CommitGraph, Option<String>)],
    live_count: usize,
) -> Result<(BTreeMap<String, (GraphCommit, bool)>, HashSet<String>)> {
    let mut bases = BTreeMap::new();
    let mut imported_owners = HashSet::new();
    let mut retired = None;
    let mut lineages = Vec::with_capacity(branches.len());
    for (_, graph, _) in branches {
        lineages.push(graph.lineage().await?);
    }
    for left in 0..branches.len() {
        for right in left + 1..branches.len() {
            let (Some(source_head), Some(target_head)) =
                (branches[left].2.as_deref(), branches[right].2.as_deref())
            else {
                continue;
            };
            if source_head == target_head {
                continue;
            }
            let (source, target) = (&lineages[left], &lineages[right]);
            let mut resolver = MergeBaseResolver::new(source, target, source_head, target_head);
            for (name, graph, _) in branches[..live_count].iter().rev() {
                if !resolver.search().needs_import() {
                    break;
                }
                if name != &branches[left].0 && name != &branches[right].0 {
                    resolver.import(graph.load_commits().await?)?;
                }
            }
            if resolver.search().needs_import() {
                if retired.is_none() {
                    retired = Some(
                        ManifestCoordinator::retired_commit_graphs_with_session(
                            db.root_uri(),
                            &db.history,
                            &db.control_session(),
                        )
                        .await?,
                    );
                }
                for (native, graph) in retired.as_ref().expect("retired histories were loaded") {
                    if !resolver.search().needs_import() {
                        break;
                    }
                    resolver.import_retired(graph.load_commits().await?, native)?;
                }
            }
            let base = resolver.search().base.ok_or_else(|| OmniError::manifest_conflict(
                "collector cannot establish the current branches' merge base; nothing is deleted",
            ))?;
            imported_owners.extend(resolver.retained_import_owners());
            if base.graph_commit_id != source_head && base.graph_commit_id != target_head {
                // A tag's lineage can contribute physical roots, but only a
                // pair of live branches makes its base independently eligible.
                let independent = right < live_count;
                let entry = bases
                    .entry(base.graph_commit_id.clone())
                    .or_insert((base, false));
                entry.1 |= independent;
            }
        }
    }
    Ok((bases, imported_owners))
}

/// Exact native table tags share one capture across all traced locations.
/// Main tags retain their versions too; revalidation precedes every delete.
struct TableTagInventory {
    dataset: lance::Dataset,
    tags: HashMap<String, lance::dataset::refs::TagContents>,
}

impl TableTagInventory {
    async fn capture(dataset: &lance::Dataset) -> Result<Self> {
        Ok(Self {
            dataset: dataset.clone(),
            tags: dataset.tags().list().await.map_err(OmniError::storage)?,
        })
    }

    async fn validate(&self) -> Result<()> {
        let current = self
            .dataset
            .tags()
            .list()
            .await
            .map_err(OmniError::storage)?;
        let unchanged = current.len() == self.tags.len()
            && self.tags.iter().all(|(name, old)| {
                current.get(name).is_some_and(|new| {
                    old.branch == new.branch
                        && old.version == new.version
                        && old.manifest_size == new.manifest_size
                        && old.created_at == new.created_at
                        && old.updated_at == new.updated_at
                        && old.metadata == new.metadata
                })
            });
        if !unchanged {
            return Err(OmniError::manifest_conflict(
                "collector native table tag inventory changed during capture; retry cleanup",
            ));
        }
        Ok(())
    }
}

// Listing precedes cleanup's control-gate acquisition; a listed branch can
// retire while cleanup waits for its gate. The report-only path holds no gates.
// A missing inventory member invalidates the whole capture, just like a changed
// identity or head. Only the matching typed branch miss proves this conflict:
// missing manifests, malformed refs and other storage failures keep their cause.
async fn open_inventory_branch(db: &Omnigraph, branch: Option<&str>) -> Result<CollectorBranch> {
    ManifestCoordinator::collector_branch_under_control_gates(
        db.root_uri(),
        branch,
        &db.control_session(),
    )
    .await
    .map_err(|error| match error {
        OmniError::BranchNotFound { branch: missing } if branch == Some(missing.as_str()) => {
            OmniError::manifest_conflict(format!(
                "collector branch '{missing}' disappeared during capture; retry cleanup"
            ))
        }
        other => other,
    })
}

/// A not-ready branch has no tree to inspect yet. Its row identifies the
/// exact parent snapshot even if that parent has since been retired.
async fn fork_point_snapshot(
    db: &Omnigraph,
    main: &CollectorBranch,
    logical: &str,
) -> Result<crate::db::manifest::retention::PinnedGraphManifest> {
    let rows = crate::db::manifest::BranchRows::decode(main.dataset().manifest())?;
    let row = rows.by_logical(logical).ok_or_else(|| {
        OmniError::manifest_conflict(format!("collector lost the fork point of '{logical}'"))
    })?;
    let dataset = crate::db::manifest::retention::open_exact_manifest_version(
        main.dataset(),
        (!row.parent_is_main()).then_some(row.parent.as_str()),
        row.parent_version,
    )
    .await?;
    crate::db::manifest::retention::PinnedGraphManifest::from_dataset(db.root_uri(), dataset).await
}

/// Plan one run over `branches` (every live graph branch), deleting nothing
/// and writing nothing: `clock` dates unreferenced objects, and only a sweep
/// hands in one that reads the store ([`OrphanClock`]). A not-ready row names no tree, so its branch contributes its fork point
/// alone (RFC "Branch existence in the catalog" §The collector).
pub(crate) async fn plan_collection(
    db: &Omnigraph,
    keep_versions: Option<u32>,
    cutoff: Option<chrono::DateTime<chrono::Utc>>,
    branches: &[Option<String>],
    clock: &mut OrphanClock,
) -> Result<CollectorReport> {
    let mut report = CollectorReport::default();
    let mut views = Vec::new();
    let mut captured_lineages = Vec::new();
    let mut rows: HashMap<String, Vec<DatasetEntry>> = HashMap::new();
    let mut roots = PinRoots::new();
    let mut tables = TableLocations::new();
    let mut table_tags = HashMap::new();
    let main = open_inventory_branch(db, None).await?;
    report.release = ReleaseInventory::capture(&main).await?;
    let tags = ManifestTagInventory::capture(main.dataset()).await?;
    let mut unattached_reader =
        crate::db::manifest::UnattachedInventoryReader::new(&tags, db.root_uri());
    // The sweep's clock for main's store, read before any table's manifests
    // are listed: a detached manifest that is not yet in a listing is written
    // after this reading, and its writer proved its objects younger than the
    // threshold then (`verify_staged_objects`). Another store's is read
    // before the first manifest listing on it.
    clock
        .reading(
            main.dataset(),
            &location_base(main.dataset()),
            &mut report.cost,
        )
        .await?;
    let registry = main.clone();
    let mut main = Some(main);
    for branch in branches {
        let opened = match branch {
            None => main.take().ok_or_else(|| {
                OmniError::manifest_internal("collector captured main more than once")
            })?,
            Some(logical) => match open_inventory_branch(db, Some(logical.as_str())).await {
                Ok(opened) => opened,
                Err(OmniError::BranchNotReady { .. }) => {
                    let fork_point = fork_point_snapshot(db, &registry, logical).await?;
                    if let Some(release) = &mut report.release {
                        let graph = fork_point.commit_graph(db.root_uri(), &db.history).await?;
                        let coordinate = ReleaseSnapshot::from_commit(graph.head())?;
                        if !release.previous.completed_retains(&coordinate) {
                            return Err(OmniError::manifest_conflict(format!(
                                "the fork point of '{logical}' was released before this branch was captured"
                            )));
                        }
                        let head = coordinate.commit.clone();
                        release.roots.bases.insert(coordinate);
                        // The row has admitted the fork. Finishing its tree
                        // later cannot introduce a new reachable merge base.
                        captured_lineages.push((Some(logical.clone()), graph, Some(head)));
                    }
                    report.cost.manifest_snapshots += 1;
                    report
                        .protected_manifest_branches
                        .extend(fork_point.dataset.manifest().branch.iter().cloned());
                    record_roots(db, &fork_point.snapshot, &mut roots, &mut tables)?;
                    continue;
                }
                Err(error) => return Err(error),
            },
        };
        report.cost.manifest_snapshots += 1;
        report
            .protected_manifest_branches
            .extend(opened.dataset().manifest().branch.iter().cloned());
        let head_version = opened.head_version();
        let graph = opened.commit_graph(&db.history).await?;
        let (retained, would_prune) = match &mut report.release {
            Some(release) => {
                released_versions(
                    &opened,
                    &graph,
                    keep_versions,
                    cutoff,
                    release,
                    &mut report.cost,
                )
                .await?
            }
            None => {
                retained_versions(
                    &opened,
                    keep_versions,
                    cutoff,
                    branch.is_some(),
                    &mut report.cost,
                )
                .await?
            }
        };
        let entries = opened.rows().await?;
        let cut = table_pin_keys(&entries);
        for entry in entries {
            let full_path = format!("{}/{}", db.root_uri(), entry.dataset_path);
            let location = table_location(&full_path, entry.native_dataset_branch.as_deref());
            tables.entry(location.clone()).or_insert_with(|| {
                (
                    entry.type_key.clone(),
                    full_path.clone(),
                    entry.native_dataset_branch.clone(),
                )
            });
            rows.entry(location).or_default().push(entry);
        }
        let snapshot = opened.snapshot().await?;
        let effective_head = Some(graph.head().graph_commit_id.clone());
        captured_lineages.push((branch.clone(), graph.clone(), effective_head));
        for version in &retained {
            if *version == head_version {
                record_roots(db, &snapshot, &mut roots, &mut tables)?;
                continue;
            }
            let pinned = opened.snapshot_at(*version).await?;
            report.cost.manifest_snapshots += 1;
            record_roots(db, &pinned, &mut roots, &mut tables)?;
        }
        views.push(BranchView {
            branch: branch.clone(),
            identifier: incarnation_key(opened.identifier())?,
            manifest_version: head_version,
            cut,
            head: snapshot.graph_head(branch.as_deref()).map(str::to_string),
            commit_graph: graph,
            ancestry: None,
            lineage: HashSet::new(),
            lineage_cursor: None,
            lineage_started: false,
        });
        report.branches.push(RetainedManifestVersions {
            branch: branch.clone(),
            retained,
            would_prune,
        });
    }
    let live_count = captured_lineages.len();
    for (name, tag) in &tags.tags {
        if crate::db::manifest::is_unpublished_tag(name) {
            let candidate =
                crate::db::manifest::UnpublishedCommit::from_inventory(&tags, db.root_uri(), name)
                    .await?;
            report.cost.manifest_snapshots += 1;
            match candidate.lifetime {
                crate::db::manifest::UnpublishedLifetime::Expired(_) => {
                    report.expired_unpublished_tags.push(name.clone());
                }
                crate::db::manifest::UnpublishedLifetime::Live
                | crate::db::manifest::UnpublishedLifetime::Undecidable(_) => {
                    report
                        .protected_manifest_branches
                        .extend(tag.branch.iter().cloned());
                    let snapshot = candidate.snapshot(db.root_uri(), &db.control_session())?;
                    record_roots(db, &snapshot, &mut roots, &mut tables)?;
                }
            }
            continue;
        }
        if crate::db::manifest::is_unattached_tag(name) {
            let candidate = unattached_reader.read(name).await?;
            report.cost.manifest_snapshots += 1;
            let record = UnattachedTagRecord {
                name: name.clone(),
                graph_commit_id: candidate.property.graph_commit_id.clone(),
                parent_commit_id: candidate.property.parent_commit_id.clone(),
                root_commit_id: candidate.property.root_commit_id.clone(),
            };
            match candidate.lifetime {
                crate::db::manifest::UnattachedLifetime::Expired(_) => {
                    report.expired_unattached_tags.push(record);
                }
                crate::db::manifest::UnattachedLifetime::Live
                | crate::db::manifest::UnattachedLifetime::Undecidable(_) => {
                    report
                        .protected_manifest_branches
                        .extend(tag.branch.iter().cloned());
                    let snapshot = candidate.snapshot(db.root_uri(), &db.control_session())?;
                    record_roots(db, &snapshot, &mut roots, &mut tables)?;
                    report.retained_unattached_tags.push(record);
                }
            }
            continue;
        }
        let merge_input = merge_input_owner(name)?;
        let dead = if let Some(owner) = &merge_input {
            if let Some(view) = views
                .iter_mut()
                .find(|view| incarnation_digest(&view.identifier) == owner.incarnation_digest)
            {
                if view.head == owner.graph_head {
                    false
                } else if let Some(head) = owner.graph_head.as_deref() {
                    view.lineage_holds(head).await?
                } else {
                    true
                }
            } else {
                true
            }
        } else {
            false
        };
        let released_pin = merge_input.is_some()
            && report
                .release
                .as_ref()
                .and_then(|inventory| inventory.previous.completed.as_ref())
                .is_some_and(|completed| {
                    !completed.may_retain_pin_at(
                        tag.branch.as_deref().unwrap_or("main"),
                        tag.version,
                        name,
                    )
                });
        if dead || released_pin {
            report.expired_merge_input_tags.push(name.clone());
            continue;
        }
        let pinned = tags.snapshot(tag, db.root_uri()).await?;
        let graph = pinned.commit_graph(db.root_uri(), &db.history).await?;
        if merge_input.is_some()
            && let Some(release) = &mut report.release
        {
            let snapshot = ReleaseSnapshot::from_commit(graph.head())?;
            if !release.previous.completed_permits_pin(&snapshot, name) {
                report.expired_merge_input_tags.push(name.clone());
                continue;
            }
            release.pins.insert(name.clone(), snapshot);
        }
        report
            .protected_manifest_branches
            .extend(tag.branch.iter().cloned());
        report.cost.manifest_snapshots += 1;
        record_roots(db, &pinned.snapshot, &mut roots, &mut tables)?;
        let branch = tag
            .branch
            .as_deref()
            .map(crate::branch_names::logical_branch_name)
            .map(str::to_string);
        let head = Some(graph.head().graph_commit_id.clone());
        if !captured_lineages
            .iter()
            .any(|(_, _, previous)| previous == &head)
        {
            captured_lineages.push((branch, graph, head));
        }
    }
    let releasable: HashSet<String> = unattached_release_order(
        &report.expired_unattached_tags,
        &report.retained_unattached_tags,
    )
    .into_iter()
    .map(|record| record.name.clone())
    .collect();
    let expired = std::mem::take(&mut report.expired_unattached_tags);
    for record in expired {
        if releasable.contains(&record.name) {
            report.expired_unattached_tags.push(record);
        } else {
            let candidate = unattached_reader.read(&record.name).await?;
            report.cost.manifest_snapshots += 1;
            report
                .protected_manifest_branches
                .extend(candidate.property.native_branch.iter().cloned());
            record_roots(
                db,
                &candidate.snapshot(db.root_uri(), &db.control_session())?,
                &mut roots,
                &mut tables,
            )?;
            report.retained_unattached_tags.push(record);
        }
    }
    let (bases, imported_owners) = retained_merge_bases(db, &captured_lineages, live_count).await?;
    report.protected_manifest_branches.extend(imported_owners);
    for (base, independent) in bases.into_values() {
        if let Some(release) = &mut report.release {
            let snapshot = ReleaseSnapshot::from_commit(&base)?;
            if !release.previous.completed_retains(&snapshot) {
                continue;
            }
            if independent {
                release.roots.bases.insert(snapshot);
            }
        }
        let pinned = ManifestCoordinator::pinned_graph_commit_with_session(
            db.root_uri(),
            &base,
            &db.control_session(),
        )
        .await?;
        report
            .protected_manifest_branches
            .extend(pinned.dataset.manifest().branch.iter().cloned());
        report.cost.manifest_snapshots += 1;
        record_roots(db, &pinned.snapshot, &mut roots, &mut tables)?;
    }
    // Active reads affect only physical reachability. Never feed these
    // coordinates into release floors, merge eligibility or tag lifetimes.
    let mut readers = PinRoots::new();
    for snapshot in db.write_queue.active_reads() {
        report
            .protected_manifest_branches
            .extend(snapshot.native_branch().map(str::to_owned));
        record_roots(db, &snapshot, &mut readers, &mut tables)?;
    }
    fail(&CLEANUP_COLLECTOR_POST_SNAPSHOT)?;

    for (location, (table_key, full_path, table_branch)) in tables {
        let mut plan = TableCollectionPlan {
            table_key,
            full_path,
            location: location.clone(),
            ..Default::default()
        };
        let table_rows = rows.remove(&location).unwrap_or_default();
        if let Err(error) = trace_table(
            db,
            &mut plan,
            table_branch.as_deref(),
            &table_rows,
            roots.remove(&location).unwrap_or_default(),
            readers.remove(&location).unwrap_or_default(),
            &mut views,
            &registry,
            &mut table_tags,
            clock,
            &mut report.cost,
        )
        .await
        {
            plan.errors.push(error.to_string());
        }
        report.tables.push(plan);
    }
    if report.tables.iter().all(|table| table.errors.is_empty()) {
        for inventory in table_tags.values() {
            protect_native_branches(inventory, &mut report).await?;
        }
    }
    protect_borrowed_files(&mut report);
    let current_branches = super::optimize::cleanup_graph_branches(db).await?;
    if current_branches.as_slice() != branches {
        return Err(OmniError::manifest_conflict(
            "collector branch inventory changed during capture; retry cleanup",
        ));
    }
    for view in &views {
        let current = open_inventory_branch(db, view.branch.as_deref()).await?;
        report.cost.manifest_rechecks += 1;
        if incarnation_key(current.identifier())? != view.identifier
            || (current.head_version() != view.manifest_version
                && !cut_unchanged(&current, view).await?)
        {
            return Err(OmniError::manifest_conflict(format!(
                "collector branch '{}' changed during capture; retry cleanup",
                view.branch.as_deref().unwrap_or("main")
            )));
        }
    }
    tags.validate().await?;
    for inventory in table_tags.values() {
        inventory.validate().await?;
        report.cost.listings += 1;
    }
    Ok(report)
}

/// Bind the sweep to the completed release. Each pass captures main, branches
/// and tags afresh. In particular, only a tag listing begun after a durable
/// preparation can authorize completion. A successor starts at the same door.
pub(super) async fn authorize_collection(
    db: &Omnigraph,
    keep: Option<u32>,
    cutoff: Option<chrono::DateTime<chrono::Utc>>,
    branches: &[Option<String>],
) -> Result<CollectorReport> {
    const MAX_CAPTURES: usize = 5;
    let mut clock = OrphanClock::stores();
    let mut published = false;
    let result = async {
        for _ in 0..MAX_CAPTURES {
            let plan = plan_collection(db, keep, cutoff, branches, &mut clock).await?;
            let coordinator = db.coordinator.load_full();
            coordinator.check_main_writer().await?;
            let Some(inventory) = &plan.release else {
                return Ok(plan);
            };
            if plan.tables.iter().any(|table| !table.errors.is_empty()) {
                // Report the failed locations. This capture cannot authorize
                // a release or any destructive part of the sweep.
                return Ok(plan);
            }
            let previous = &inventory.previous;
            if previous.unchanged(&inventory.roots, &inventory.pins)? {
                return Ok(plan);
            }
            let prepared = previous.prepare(inventory.roots.clone())?;
            let finishing = previous == &prepared;
            let next = if finishing {
                prepared.complete(inventory.pins.clone())?
            } else {
                prepared
            };
            match coordinator
                .publish_cleanup_release(previous, inventory.version, &next)
                .await
            {
                Ok(()) => published = true,
                Err(error) if error.is_read_set_changed() => continue,
                Err(error) => return Err(error),
            }
            if finishing {
                fail(&CLEANUP_POST_RELEASE_COMPLETION)?;
                return Ok(plan);
            }
            fail(&CLEANUP_POST_RELEASE_PREPARATION)?;
        }
        Err(OmniError::manifest_conflict(
            "cleanup release changed during repeated capture; retry cleanup",
        ))
    }
    .await;
    result.map_err(|error| {
        if published {
            error.after_earlier_publication()
        } else {
            error
        }
    })
}

/// The version a detached manifest's file name carries. Lance's parser reads
/// the number before the first dot and ignores the extension, so a staging
/// name (`d{version}.manifest-{uuid}`) would parse too; only a `.manifest`
/// name is a version.
fn parse_detached_name(name: &str) -> Option<u64> {
    if !name.ends_with(".manifest") {
        return None;
    }
    ManifestNamingScheme::parse_detached_version(name)
}

#[allow(clippy::too_many_arguments)]
async fn trace_table(
    db: &Omnigraph,
    plan: &mut TableCollectionPlan,
    table_branch: Option<&str>,
    rows: &[DatasetEntry],
    mut pins: TablePins,
    readers: TablePins,
    views: &mut [BranchView],
    registry: &CollectorBranch,
    table_tags: &mut HashMap<String, TableTagInventory>,
    clock: &mut OrphanClock,
    cost: &mut CollectorCost,
) -> Result<()> {
    let location = plan.location.clone();
    let handle = db
        .storage()
        .open_dataset_head(&plan.full_path, table_branch)
        .await?;
    if let std::collections::hash_map::Entry::Vacant(entry) =
        table_tags.entry(plan.full_path.clone())
    {
        entry.insert(TableTagInventory::capture(handle.dataset()).await?);
        cost.listings += 1;
    }
    plan.object_base = location_base(handle.dataset());
    // Before this table's manifests are listed: see `UNVERIFIED_THRESHOLD_DAYS`.
    let store_now = clock
        .reading(handle.dataset(), &plan.object_base, cost)
        .await?;
    let (present, linear_present) = list_manifests(handle.dataset(), cost).await?;
    let post_inventory_live = registry
        .live_identifiers()
        .await?
        .iter()
        .map(incarnation_key)
        .collect::<Result<BTreeSet<_>>>()?;
    plan.present_manifests = present.keys().copied().collect();
    plan.manifest_bytes = present.clone();
    plan.linear_present = linear_present.clone();
    plan.last_linear_version = rows
        .iter()
        .filter_map(|entry| entry.version_metadata.last_linear_version())
        .max();
    resolve_roots(plan, &pins);
    // A historical read can use one surviving table even when another
    // pin was reclaimed in a previous run. Missing durable roots above
    // are still an error. Protect every reader pin that is still present.
    for (version, uuid) in readers.detached {
        if present.contains_key(&version) {
            pins.check_transaction(version, &uuid)?;
            pins.detached.insert(version, uuid);
            plan.roots.insert(version);
        }
    }
    plan.linear_roots
        .extend(readers.linear.intersection(&linear_present));
    // Historical registrations prove which manifests are ours to sweep.
    // Only the retained registrations above are roots.
    for row in rows {
        pins.record(row)?;
    }
    for tag in table_tags[&plan.full_path].tags.values() {
        if tag.branch != handle.dataset().manifest().branch {
            continue;
        }
        if present.contains_key(&tag.version) {
            plan.roots.insert(tag.version);
        } else if linear_present.contains(&tag.version) {
            plan.linear_roots.insert(tag.version);
        } else {
            plan.errors.push(format!(
                "native table tag version {} is absent from the listing",
                tag.version
            ));
        }
    }
    if let Some(last) = plan.last_linear_version {
        if linear_present.contains(&last) {
            plan.linear_roots.insert(last);
        } else {
            plan.errors.push(format!(
                "the last linear version {last} is absent from the listing"
            ));
        }
    }
    let mut traced = Traced::default();
    let (published, chain_order) =
        discover_published(db, plan, rows, &pins, &present, &mut traced, cost).await?;
    plan.published_set = published.clone();
    let untraced_roots = plan
        .roots
        .iter()
        .filter(|root| !traced.versions.contains(root))
        .chain(plan.linear_roots.iter())
        .copied()
        .collect::<Vec<_>>();
    for root in untraced_roots {
        let Some(handle) = open_at(db, &location, root).await? else {
            plan.errors
                .push(format!("root version {root} listed but not openable"));
            continue;
        };
        cost.table_opens += 1;
        if pins.detached.contains_key(&root) {
            pins.check_transaction(root, &db.storage().transaction_identity(&handle)?.uuid)?;
        }
        trace_root(plan, &handle, cost).await?;
    }
    let outside = judge_outside(
        db,
        plan,
        &present,
        &published,
        &pins.linear,
        views,
        &post_inventory_live,
        cost,
    )
    .await?;
    plan_sweep(db, plan, &chain_order, &outside, traced, cost).await?;
    plan.foreign_versions = linear_present
        .into_iter()
        .filter(|version| *version > plan.last_linear_version.unwrap_or(0))
        .collect();
    plan_orphans(handle.dataset(), plan, store_now, cost).await?;
    Ok(())
}

/// Inventory Blob sidecars of swept data files and unreferenced objects
/// older than [`UNVERIFIED_THRESHOLD_DAYS`] before `store_now`, the store's
/// clock as the run read it before listing the location's manifests, after
/// tracing every manifest.
async fn plan_orphans(
    dataset: &lance::Dataset,
    plan: &mut TableCollectionPlan,
    store_now: chrono::DateTime<chrono::Utc>,
    cost: &mut CollectorCost,
) -> Result<()> {
    let store = dataset
        .object_store(None)
        .await
        .map_err(OmniError::storage)?;
    let base = location_base(dataset);
    let cutoff = store_now - chrono::Duration::days(UNVERIFIED_THRESHOLD_DAYS);
    let mut files = store.read_dir_all(&base, None);
    cost.listings += 1;
    let mut index_dirs: BTreeMap<String, (bool, u64)> = BTreeMap::new();
    while let Some(file) = files.next().await {
        let file = file.map_err(OmniError::storage)?;
        let Some(relative) = relative_to(&base, &file.location) else {
            continue;
        };
        let Some(key) = orphan_key(&relative) else {
            continue;
        };
        if relative.ends_with(".blob") {
            if plan.sweep_paths.contains(&key) {
                plan.sweep_paths.insert(relative.clone());
            } else if plan.dead_paths.contains(&key) {
                plan.dead_paths.insert(relative.clone());
            }
        }
        if plan.sweep_paths.contains(&relative) || plan.dead_paths.contains(&relative) {
            plan.listed_sizes.insert(relative.clone(), file.size);
        }
        if plan.referenced_paths.contains(&key) {
            continue;
        }
        let old = file.last_modified < cutoff;
        if key.starts_with("_indices/") {
            let slot = index_dirs.entry(key).or_insert((true, 0));
            slot.0 &= old;
            slot.1 += file.size;
        } else if old {
            plan.listed_sizes.insert(relative.clone(), file.size);
            plan.orphan_paths.insert(relative);
            plan.orphan_bytes += file.size;
        }
    }
    for (dir, (all_old, bytes)) in index_dirs {
        if all_old {
            plan.listed_sizes.insert(dir.clone(), bytes);
            plan.orphan_paths.insert(dir);
            plan.orphan_bytes += bytes;
        }
    }
    Ok(())
}

/// The location-relative form of an object its listing returned.
fn relative_to(
    base: &object_store::path::Path,
    location: &object_store::path::Path,
) -> Option<String> {
    let base = base.as_ref();
    let location = location.as_ref();
    if base.is_empty() {
        return Some(location.to_string());
    }
    location
        .strip_prefix(base)
        .and_then(|rest| rest.strip_prefix('/'))
        .map(str::to_string)
}

/// Resolve an object's reachability key: its parent for Blob sidecars,
/// UUID directory for indexes, otherwise itself. Unknown layouts are retained.
fn orphan_key(relative: &str) -> Option<String> {
    if relative.starts_with("_versions/.tmp") {
        return Some(relative.to_string());
    }
    let parts: Vec<&str> = relative.split('/').collect();
    match parts.as_slice() {
        ["data", file] if file.ends_with(".lance") => Some(relative.to_string()),
        ["data", stem, blob] if blob.ends_with(".blob") => Some(format!("data/{stem}.lance")),
        ["_deletions", _] | ["_transactions", _] => Some(relative.to_string()),
        ["_omnigraph", "deleted_ids", _] => Some(relative.to_string()),
        ["_indices", uuid, _, ..] => Some(format!("_indices/{uuid}")),
        _ => None,
    }
}

/// The manifests a table location's `_versions/` listing shows: detached
/// versions with their sizes, and linear versions.
async fn list_manifests(
    dataset: &lance::Dataset,
    cost: &mut CollectorCost,
) -> Result<(BTreeMap<u64, u64>, BTreeSet<u64>)> {
    let store = dataset
        .object_store(None)
        .await
        .map_err(OmniError::storage)?;
    let naming = dataset.manifest_location().naming_scheme;
    let mut files = store.read_dir_all(&dataset.versions_dir(), None);
    let mut present = BTreeMap::new();
    let mut linear_present = BTreeSet::new();
    while let Some(file) = files.next().await {
        let file = file.map_err(OmniError::storage)?;
        let Some(name) = file.location.filename() else {
            continue;
        };
        if !name.ends_with(".manifest") {
            continue;
        }
        if let Some(version) = parse_detached_name(name) {
            present.insert(version, file.size);
        } else if let Some(version) = naming.parse_version(name) {
            linear_present.insert(version);
        }
    }
    cost.listings += 1;
    Ok((present, linear_present))
}

/// Versions this run's trace has opened and read, so each detached manifest
/// opens once: a chain link's paths are read at the open that finds its
/// predecessor. `swept_paths` holds the paths of the traced versions that
/// are not roots, which the sweep judges with the rest.
#[derive(Default)]
struct Traced {
    versions: BTreeSet<u64>,
    swept_paths: BTreeSet<String>,
}

/// Mark a root's paths and the native origins it borrows from.
async fn trace_root(
    plan: &mut TableCollectionPlan,
    handle: &SnapshotHandle,
    cost: &mut CollectorCost,
) -> Result<()> {
    let paths = referenced_paths(handle, cost).await?;
    plan.referenced_paths.extend(paths.iter().cloned());
    plan.marked_paths.extend(paths);
    plan.borrowed_origins
        .extend(borrowed_origins(handle.dataset(), cost).await?);
    Ok(())
}

/// The published set (every staged version a registration row ever named that
/// the listing shows, plus the chain links behind it; a walk ends at a covered
/// or absent version) and the same set in sweep order, links before tips.
/// Each version the walk opens is read for its paths at the same open, as a
/// root when the plan's roots hold it and as a sweep candidate otherwise.
async fn discover_published(
    db: &Omnigraph,
    plan: &mut TableCollectionPlan,
    rows: &[DatasetEntry],
    pins: &TablePins,
    present: &BTreeMap<u64, u64>,
    traced: &mut Traced,
    cost: &mut CollectorCost,
) -> Result<(BTreeSet<u64>, Vec<u64>)> {
    let location = plan.location.clone();
    let mut published = BTreeSet::new();
    let mut order = Vec::new();
    for member in rows
        .iter()
        .filter_map(|entry| entry.version_metadata.staged_version())
    {
        let mut walk = Vec::new();
        let mut version = member;
        while present.contains_key(&version) && published.insert(version) {
            let Some(handle) = open_at(db, &location, version).await? else {
                published.remove(&version);
                break;
            };
            let link = db.storage().transaction_identity(&handle)?;
            pins.check_transaction(version, &link.uuid)?;
            walk.push(version);
            cost.table_opens += 1;
            if plan.roots.contains(&version) {
                trace_root(plan, &handle, cost).await?;
            } else {
                let paths = referenced_paths(&handle, cost).await?;
                plan.referenced_paths.extend(paths.iter().cloned());
                traced.swept_paths.extend(paths);
            }
            traced.versions.insert(version);
            if !link.base_is_detached() {
                break;
            }
            version = link.read_version;
        }
        order.extend(walk.into_iter().rev());
    }
    Ok((published, order))
}

/// A matching logical counter in the linear listing says nothing about
/// the physical manifest of a detached pin.
fn resolve_roots(plan: &mut TableCollectionPlan, pins: &TablePins) {
    for root in pins.detached.keys() {
        if plan.present_manifests.contains(root) {
            plan.roots.insert(*root);
        } else {
            plan.errors.push(format!(
                "detached version {root}, pinned by a retained `__manifest` version, is absent from the listing"
            ));
        }
    }
    for root in &pins.linear {
        if plan.linear_present.contains(root) {
            plan.linear_roots.insert(*root);
        } else {
            plan.errors.push(format!(
                "linear version {root}, pinned by a retained `__manifest` version, is absent from the listing"
            ));
        }
    }
}

/// The paths of the manifests outside the published set that are kept: the
/// linear versions that are neither roots nor swept, and each unpublished
/// staging by version.
struct Outside {
    linear: BTreeSet<String>,
    unpublished: BTreeMap<u64, BTreeSet<String>>,
}

impl Outside {
    /// The paths the stagings other than `except` reference.
    fn staging_paths(&self, except: &[u64]) -> BTreeSet<String> {
        self.unpublished
            .iter()
            .filter(|(version, _)| !except.contains(version))
            .flat_map(|(_, paths)| paths.iter().cloned())
            .collect()
    }
}

/// The kept manifests outside the published set, the frozen linear versions
/// and the unpublished staging, with each staging's verdict; the linear
/// versions the run sweeps are recorded on the plan instead.
#[allow(clippy::too_many_arguments)]
async fn judge_outside(
    db: &Omnigraph,
    plan: &mut TableCollectionPlan,
    present: &BTreeMap<u64, u64>,
    published: &BTreeSet<u64>,
    registered_linear: &BTreeSet<u64>,
    views: &mut [BranchView],
    post_inventory_live: &BTreeSet<String>,
    cost: &mut CollectorCost,
) -> Result<Outside> {
    let location = plan.location.clone();
    let mut outside = Outside {
        linear: BTreeSet::new(),
        unpublished: BTreeMap::new(),
    };
    for version in &plan.linear_present {
        if plan.linear_roots.contains(version) {
            continue;
        }
        if plan.last_linear_version.is_some_and(|last| *version < last)
            && registered_linear.contains(version)
        {
            plan.linear_sweep.push(*version);
            continue;
        }
        let Some(handle) = open_at(db, &location, *version).await? else {
            continue;
        };
        cost.table_opens += 1;
        let paths = referenced_paths(&handle, cost).await?;
        plan.referenced_paths.extend(paths.iter().cloned());
        outside.linear.extend(paths);
        plan.borrowed_origins
            .extend(borrowed_origins(handle.dataset(), cost).await?);
    }
    for (version, bytes) in present {
        if published.contains(version) || plan.roots.contains(version) {
            continue;
        }
        let Some(handle) = open_at(db, &location, *version).await? else {
            continue;
        };
        cost.table_opens += 1;
        let paths = referenced_paths(&handle, cost).await?;
        plan.referenced_paths.extend(paths.iter().cloned());
        outside.unpublished.insert(*version, paths);
        let transaction = handle
            .dataset()
            .read_transaction()
            .await
            .map_err(OmniError::storage)?;
        let verdict = match transaction
            .as_ref()
            .and_then(StagingWitness::from_transaction)
        {
            None => StagingVerdict::Undecidable(
                "no staging witness recorded; a writer from before the witness staged it"
                    .to_string(),
            ),
            Some(witness) => judge_staging(&witness, views, post_inventory_live).await?,
        };
        if !matches!(verdict, StagingVerdict::Dead(_)) {
            plan.borrowed_origins
                .extend(borrowed_origins(handle.dataset(), cost).await?);
        }
        plan.unpublished.push(UnpublishedManifest {
            version: *version,
            bytes: *bytes,
            verdict,
        });
    }
    Ok(outside)
}

/// A native clone reads files at these origins without retaining their old
/// manifest versions. Keep each borrowed origin's files until no retained
/// snapshot references it; unrelated locations remain independently collectable.
async fn borrowed_origins(
    dataset: &lance::Dataset,
    cost: &mut CollectorCost,
) -> Result<BTreeSet<String>> {
    let indices = dataset.load_indices().await.map_err(OmniError::storage)?;
    cost.index_reads += 1;
    referenced_origins(
        dataset,
        dataset.manifest(),
        indices.iter().filter_map(|index| index.base_id),
    )
}

fn referenced_origins(
    dataset: &lance::Dataset,
    manifest: &lance_table::format::Manifest,
    index_bases: impl Iterator<Item = u32>,
) -> Result<BTreeSet<String>> {
    let mut ids: BTreeSet<_> = index_bases.collect();
    for fragment in manifest.fragments.iter() {
        ids.extend(
            fragment
                .referenced_lance_files()
                .filter_map(|file| file.base_id),
        );
        ids.extend(
            fragment
                .deletion_file
                .iter()
                .filter(|file| !file.is_inline())
                .filter_map(|file| file.base_id),
        );
    }
    // Managed Blob descriptors can refer to a base even after the enclosing
    // fragment has been rewritten locally. Retain all possible bases.
    if manifest.has_managed_blobs() {
        ids.extend(manifest.base_paths.keys().copied());
    }
    let mut origins = BTreeSet::new();
    for id in ids {
        let base = manifest.base_paths.get(&id).ok_or_else(|| {
            OmniError::manifest_conflict(format!("retained snapshot lacks borrowed base {id}"))
        })?;
        let path = base
            .extract_path(dataset.session().store_registry())
            .map_err(OmniError::storage)?;
        let uri = lance_io::object_store::uri_to_url(&base.path).map_err(OmniError::storage)?;
        let local = matches!(uri.scheme(), "file" | "file-object-store" | "file+uring");
        if local || (base.is_dataset_root && matches!(base.name.as_deref(), None | Some("main"))) {
            let parent = dataset
                .branch_location()
                .find_main()
                .map_err(OmniError::storage)?
                .path;
            if local && path != parent {
                // A different local spelling can be a symlink to any table.
                // The empty prefix protects every payload without probing it.
                origins.insert(String::new());
            }
            origins.insert(parent.to_string());
        }
        origins.insert(path.to_string());
    }
    Ok(origins)
}

/// Graph writes stage detached versions. They never create native table
/// branches, so neither a name nor an absent registration authorizes a
/// tree deletion. Trace every version, including untagged and ref-less
/// trees, before the sweep can delete files borrowed from another location.
async fn protect_native_branches(
    inventory: &TableTagInventory,
    report: &mut CollectorReport,
) -> Result<()> {
    let dataset = &inventory.dataset;
    // A tag promises an openable snapshot, even on a branch outside the graph.
    for tag in inventory.tags.values() {
        if let Some(name) = tag.branch.as_deref() {
            dataset
                .checkout_version((name, tag.version))
                .await
                .map_err(OmniError::storage)?;
            report.cost.table_opens += 1;
        }
    }
    let tree = dataset
        .branch_location()
        .find_main()
        .map_err(OmniError::storage)?
        .path
        .join("tree");
    let store = dataset
        .object_store(None)
        .await
        .map_err(OmniError::storage)?;
    let mut files = store.read_dir_all(&tree, None);
    report.cost.listings += 1;
    while let Some(file) = files.next().await {
        let file = file.map_err(OmniError::storage)?;
        let Some(relative) = relative_to(&tree, &file.location) else {
            return Err(OmniError::manifest_conflict(format!(
                "native tree listing escaped '{tree}'"
            )));
        };
        let Some((_, name)) = relative.rsplit_once("/_versions/") else {
            continue;
        };
        if name.contains('/') || !name.ends_with(".manifest") {
            continue;
        }
        // Lance checkout requires a live ref. Read the exact listed object
        // instead, including the index section that can borrow its own base.
        let mut manifest = read_manifest(&store, &file.location, Some(file.size))
            .await
            .map_err(OmniError::storage)?;
        report.cost.table_opens += 1;
        let naming_scheme = ManifestNamingScheme::detect_scheme(name).ok_or_else(|| {
            OmniError::manifest_conflict(format!(
                "unrecognized native manifest '{}'",
                file.location
            ))
        })?;
        let listed = parse_detached_name(name).or_else(|| naming_scheme.parse_version(name));
        if manifest.version == 0 || listed != Some(manifest.version) {
            return Err(OmniError::manifest_conflict(format!(
                "native manifest '{}' reports version {}",
                file.location, manifest.version
            )));
        }
        // A raw decode alone can hide references in an unsupported feature.
        lance_table::feature_flags::ensure_can_read_manifest(&manifest)
            .map_err(OmniError::storage)?;
        lance_table::feature_flags::ensure_can_write_manifest(&manifest)
            .map_err(OmniError::storage)?;
        lance_table::format::storage_contract::check_manifest_storage_version(&mut manifest)
            .map_err(OmniError::storage)?;
        let location = ManifestLocation {
            version: manifest.version,
            path: file.location,
            size: Some(file.size),
            naming_scheme,
            e_tag: file.e_tag,
            identity: None,
            last_modified: Some(file.last_modified),
        };
        let indices = read_manifest_indexes(&store, &location, &manifest)
            .await
            .map_err(OmniError::storage)?;
        report.cost.index_reads += 1;
        report.auxiliary_file_origins.insert(tree.to_string());
        report.auxiliary_file_origins.extend(referenced_origins(
            dataset,
            &manifest,
            indices.iter().filter_map(|index| index.base_id),
        )?);
    }
    Ok(())
}

/// Object paths are normalized by Lance's registry. Equal paths in different
/// backing stores conservatively retain extra files; they cannot permit a delete.
pub(crate) fn physical_prefixes_overlap(left: &str, right: &str) -> bool {
    fn within(path: &str, prefix: &str) -> bool {
        prefix.is_empty()
            || path == prefix
            || path
                .strip_prefix(prefix)
                .is_some_and(|rest| rest.starts_with('/'))
    }
    within(left, right) || within(right, left)
}

/// Per-location tracing cannot see another native snapshot's borrowed files.
/// Apply that shared retention only after every table's retained inputs are known.
fn protect_borrowed_files(report: &mut CollectorReport) {
    if report.tables.iter().any(|plan| !plan.errors.is_empty()) {
        for plan in &mut report.tables {
            plan.sweep_paths.clear();
            plan.dead_paths.clear();
            plan.orphan_paths.clear();
            plan.orphan_bytes = 0;
        }
        return;
    }
    let origins: BTreeSet<_> = report
        .tables
        .iter()
        .flat_map(|plan| plan.borrowed_origins.iter().cloned())
        .chain(report.auxiliary_file_origins.iter().cloned())
        .collect();
    for plan in &mut report.tables {
        let unborrowed = |relative: &String| {
            let path = probe_join(&plan.object_base, relative);
            !origins
                .iter()
                .any(|origin| physical_prefixes_overlap(path.as_ref(), origin))
        };
        plan.sweep_paths.retain(unborrowed);
        plan.dead_paths.retain(unborrowed);
        plan.orphan_paths.retain(unborrowed);
        plan.orphan_bytes = plan
            .orphan_paths
            .iter()
            .filter_map(|path| plan.listed_sizes.get(path))
            .sum();
    }
}

/// The sweep: published, unrooted, still present, a chain's links before its
/// tip, then the swept linear versions; the paths only the swept manifests
/// reference, and the paths only the dead stagings reference.
async fn plan_sweep(
    db: &Omnigraph,
    plan: &mut TableCollectionPlan,
    chain_order: &[u64],
    outside: &Outside,
    traced: Traced,
    cost: &mut CollectorCost,
) -> Result<()> {
    let location = plan.location.clone();
    let linear_candidates = std::mem::take(&mut plan.linear_sweep);
    let candidates: Vec<u64> = chain_order
        .iter()
        .copied()
        .filter(|version| !plan.roots.contains(version))
        .chain(linear_candidates.iter().copied())
        .collect();
    let mut swept_paths = traced.swept_paths;
    for version in candidates.iter() {
        // A traced version is a detached chain link, never a linear candidate.
        if traced.versions.contains(version) {
            plan.sweep.push(*version);
            continue;
        }
        let Some(handle) = open_at(db, &location, *version).await? else {
            continue;
        };
        cost.table_opens += 1;
        let paths = referenced_paths(&handle, cost).await?;
        plan.referenced_paths.extend(paths.iter().cloned());
        swept_paths.extend(paths);
        if linear_candidates.contains(version) {
            plan.linear_sweep.push(*version);
        } else {
            plan.sweep.push(*version);
        }
    }
    let staging_paths = outside.staging_paths(&[]);
    plan.sweep_paths = swept_paths
        .into_iter()
        .filter(|path| {
            !plan.marked_paths.contains(path)
                && !outside.linear.contains(path)
                && !staging_paths.contains(path)
        })
        .collect();
    let dead = plan.dead_stagings();
    let kept_staging_paths = outside.staging_paths(&dead);
    plan.dead_paths = dead
        .iter()
        .filter_map(|version| outside.unpublished.get(version))
        .flat_map(|paths| paths.iter().cloned())
        .filter(|path| {
            !plan.marked_paths.contains(path)
                && !outside.linear.contains(path)
                && !kept_staging_paths.contains(path)
        })
        .collect();
    Ok(())
}

/// Every path under the location a manifest references, relative to it.
async fn referenced_paths(
    handle: &SnapshotHandle,
    cost: &mut CollectorCost,
) -> Result<BTreeSet<String>> {
    let dataset = handle.dataset();
    let manifest = dataset.manifest();
    let mut paths = BTreeSet::new();
    for fragment in manifest.fragments.iter() {
        for file in fragment.referenced_lance_files() {
            paths.insert(match file.base_id {
                Some(base) => format!("base:{base}/data/{}", file.path),
                None => format!("data/{}", file.path),
            });
        }
        if let Some(deletion) = fragment
            .deletion_file
            .as_ref()
            .filter(|file| !file.is_inline())
        {
            let path = lance_table::io::deletion::deletion_file_path(
                &object_store::path::Path::default(),
                fragment.id,
                deletion,
            )
            .to_string();
            paths.insert(match deletion.base_id {
                Some(base) => format!("base:{base}/{path}"),
                None => path,
            });
        }
    }
    if let Some(transaction_file) = &manifest.transaction_file {
        paths.insert(format!("_transactions/{transaction_file}"));
        cost.transaction_reads += 1;
        if let Some(DeletedIdsRecord::Spilled(relative)) = dataset
            .read_transaction()
            .await
            .map_err(OmniError::storage)?
            .as_ref()
            .and_then(deleted_ids_record)
        {
            paths.insert(relative);
        }
    }
    let indices = dataset.load_indices().await.map_err(OmniError::storage)?;
    cost.index_reads += 1;
    for index in indices.iter() {
        paths.insert(match index.base_id {
            Some(base) => format!("base:{base}/_indices/{}", index.uuid),
            None => format!("_indices/{}", index.uuid),
        });
    }
    Ok(paths)
}

/// Keep captured head decisions; judge absent owners only against a complete
/// authority inventory captured after the staging list. Native IDs never recur.
async fn judge_staging(
    witness: &StagingWitness,
    views: &mut [BranchView],
    post_inventory_live: &BTreeSet<String>,
) -> Result<StagingVerdict> {
    let Some(view) = views
        .iter_mut()
        .find(|view| view.identifier == witness.branch_incarnation())
    else {
        return Ok(
            if !post_inventory_live.contains(witness.branch_incarnation()) {
                StagingVerdict::Dead(
                    "the recorded branch incarnation is absent after the frozen staging inventory"
                        .to_string(),
                )
            } else {
                StagingVerdict::Undecidable(
                    "the recorded branch incarnation is absent from the run's coherent snapshot"
                        .to_string(),
                )
            },
        );
    };
    if view.head.as_deref() == witness.graph_head() {
        return Ok(StagingVerdict::Live);
    }
    let Some(recorded) = witness.graph_head() else {
        return Ok(StagingVerdict::Dead(format!(
            "the branch's head moved from none to {}",
            view.head.as_deref().unwrap_or("none")
        )));
    };
    Ok(if view.lineage_holds(recorded).await? {
        StagingVerdict::Dead(format!(
            "the branch's head moved past {recorded} to {}",
            view.head.as_deref().unwrap_or("none")
        ))
    } else {
        StagingVerdict::Undecidable(format!(
            "recorded head {recorded} is not below the snapshot's head on the branch"
        ))
    })
}

#[cfg(test)]
mod path_probe_tests {
    use super::*;
    use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator};
    use arrow_schema::{DataType, Field, Schema};
    use lance::dataset::transaction::{Operation, Transaction};
    use lance::dataset::{CommitBuilder, WriteParams};
    use lance_index::{IndexType, scalar::ScalarIndexParams};
    use object_store::ObjectStoreExt;
    use std::sync::Arc;

    async fn indexed_dataset(
        uri: &str,
        legacy: bool,
        deletion_inline_limit: Option<&str>,
    ) -> lance::Dataset {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int32,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
        // forbidden-api-allow: test-only raw indexed snapshot fixture for exact physical-path probes
        let mut dataset = lance::Dataset::write(reader, uri, Some(WriteParams::default()))
            .await
            .unwrap();
        if let Some(limit) = deletion_inline_limit {
            dataset
                .update_config([("lance.deletions.inline_max_bytes", limit)])
                .await
                .unwrap();
            let base = dataset.clone();
            dataset.delete("value = 2").await.unwrap();
            verify_staged_objects(&base, &dataset, &[]).await.unwrap();
        }
        let index = dataset
            // forbidden-api-allow: test-only native BTree fixture with multiple persisted sibling files
            .create_index_builder(&["value"], IndexType::BTree, &ScalarIndexParams::default())
            .execute_uncommitted()
            .await
            .unwrap();
        let transaction = Transaction::new(
            dataset.version().version,
            Operation::CreateIndex {
                new_indices: vec![index],
                removed_indices: vec![],
            },
            None,
        );
        // forbidden-api-allow: test-only native index publication for the retained-path probe
        let dataset = CommitBuilder::new(Arc::new(dataset))
            .execute(transaction)
            .await
            .unwrap();
        if !legacy {
            return dataset;
        }
        use lance_io::traits::{WriteExt, Writer};
        let store = dataset.object_store(None).await.unwrap();
        let mut manifest = dataset.manifest().clone();
        let mut indices: Vec<_> = dataset
            .load_indices()
            .await
            .unwrap()
            .iter()
            .cloned()
            .collect();
        for index in &mut indices {
            index.files = None;
        }
        let transaction = dataset.read_transaction().await.unwrap();
        let transaction = transaction
            .as_ref()
            .map(TryInto::try_into)
            .transpose()
            .unwrap();
        let mut writer = store
            .create(&dataset.manifest_location().path)
            .await
            .unwrap();
        let position = lance_table::io::manifest::write_manifest(
            writer.as_mut(),
            &mut manifest,
            Some(indices),
            transaction,
        )
        .await
        .unwrap();
        writer
            .write_magics(
                position,
                lance_table::format::MAJOR_VERSION,
                lance_table::format::MINOR_VERSION,
                lance_table::format::MAGIC,
            )
            .await
            .unwrap();
        Writer::shutdown(writer.as_mut()).await.unwrap();
        // forbidden-api-allow: test-only cold native open after rewriting legacy index metadata
        lance::dataset::builder::DatasetBuilder::from_uri(uri)
            .with_session(Arc::new(lance::session::Session::default()))
            .load()
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn retained_path_snapshot_detects_one_missing_index_sibling() {
        let dir = tempfile::tempdir().unwrap();
        for legacy in [false, true] {
            let uri = dir.path().join(format!("index-{legacy}.lance"));
            let dataset = indexed_dataset(uri.to_str().unwrap(), legacy, None).await;
            let index = dataset.load_indices().await.unwrap()[0].clone();
            assert_eq!(index.files.is_none(), legacy);
            let store = dataset.object_store(None).await.unwrap();
            let directory = location_base(&dataset)
                .join("_indices")
                .join(index.uuid.to_string());
            let mut members = Vec::new();
            let mut entries = store.read_dir_all(&directory, None);
            while let Some(entry) = entries.next().await {
                members.push(entry.unwrap().location);
            }
            members.sort();
            assert!(
                members.len() >= 2,
                "real BTree fixture must have sibling files"
            );
            let mut captured = CollectorPathSnapshot::default();
            capture_dataset_paths(&mut captured, &dataset, dataset.uri())
                .await
                .unwrap();
            assert!(captured.missing_paths().await.unwrap().is_empty());
            let removed = members.last().unwrap();
            store.inner.delete(removed).await.unwrap();
            assert!(
                store
                    .read_dir_all(&directory, None)
                    .next()
                    .await
                    .transpose()
                    .unwrap()
                    .is_some(),
                "the old any-file predicate would still pass"
            );
            let missing = captured.missing_paths().await.unwrap();
            assert!(
                missing.iter().any(|(_, path)| path == removed.as_ref()),
                "{missing:?}"
            );
            if legacy {
                let mut after = CollectorPathSnapshot::default();
                capture_dataset_paths(&mut after, &dataset, dataset.uri())
                    .await
                    .unwrap();
                assert!(
                    after.missing_paths().await.unwrap().is_empty(),
                    "legacy member loss requires preserving the pre-cleanup inventory"
                );
            }
        }
    }

    #[tokio::test]
    async fn retained_path_snapshot_resolves_each_roots_inherited_files() {
        let dir = tempfile::tempdir().unwrap();
        let mut sources = Vec::new();
        let mut branches = Vec::new();
        for (name, limit) in [("first", "0"), ("second", "0"), ("inline", "4096")] {
            let uri = dir.path().join(format!("{name}.lance"));
            let mut source = indexed_dataset(uri.to_str().unwrap(), false, Some(limit)).await;
            assert_eq!(
                source.manifest().fragments[0]
                    .deletion_file
                    .as_ref()
                    .unwrap()
                    .is_inline(),
                limit != "0"
            );
            let version = source.version().version;
            branches.push(source.create_branch("child", version, None).await.unwrap());
            sources.push(source);
        }
        let first_id = branches[0].manifest().fragments[0].files[0].base_id;
        let second_id = branches[1].manifest().fragments[0].files[0].base_id;
        assert!(first_id.is_some());
        assert_eq!(
            first_id, second_id,
            "same base id has different meanings in separate roots"
        );
        let mut captured = CollectorPathSnapshot::default();
        for branch in &branches {
            capture_dataset_paths(&mut captured, branch, branch.uri())
                .await
                .unwrap();
        }
        assert!(captured.missing_paths().await.unwrap().is_empty());
        for source in &sources {
            let base = location_base(source);
            let fragment = &source.manifest().fragments[0];
            let data = probe_join(&base.clone().join("data"), &fragment.files[0].path);
            let deletion = fragment.deletion_file.as_ref().expect("fixture deletion");
            let deletion = (!deletion.is_inline()).then(|| {
                lance_table::io::deletion::deletion_file_path(&base, fragment.id, deletion)
            });
            let index = source.load_indices().await.unwrap()[0].clone();
            let indexed = probe_join(
                &base.clone().join("_indices").join(index.uuid.to_string()),
                &index.files.as_ref().expect("modern index inventory")[0].path,
            );
            let store = source.object_store(None).await.unwrap();
            for path in [data, indexed].into_iter().chain(deletion) {
                let bytes = store.inner.get(&path).await.unwrap().bytes().await.unwrap();
                store.inner.delete(&path).await.unwrap();
                let missing = captured.missing_paths().await.unwrap();
                assert!(
                    missing.iter().any(|(_, absent)| absent == path.as_ref()),
                    "{missing:?}"
                );
                store.inner.put(&path, bytes.into()).await.unwrap();
            }
        }
        assert!(captured.missing_paths().await.unwrap().is_empty());
    }

    /// A detached manifest name parses back to the version Lance wrote it
    /// for; a linear name, a staging name and the version hint do not.
    #[test]
    fn detached_manifest_names_parse_through_lance() {
        let version = lance_table::format::DETACHED_VERSION_MASK | 7;
        let base = object_store::path::Path::from("table.lance");
        for naming in [ManifestNamingScheme::V1, ManifestNamingScheme::V2] {
            let path = naming.manifest_path(&base, version);
            let name = path.filename().unwrap();
            assert_eq!(parse_detached_name(name), Some(version), "{name}");
            let linear = naming.manifest_path(&base, 7);
            assert_eq!(parse_detached_name(linear.filename().unwrap()), None);
            let staging = format!("{name}-9c100374-3298-4537-afc6-f5ee7913666d");
            assert_eq!(parse_detached_name(&staging), None);
        }
        assert_eq!(parse_detached_name("latest_version_hint.json"), None);
    }
}

#[cfg(test)]
mod borrowed_origin_tests {
    use super::*;
    use crate::Session;
    use crate::db::ReadTarget;
    use crate::db::manifest::{
        DatasetUpdate, HistoryReleaseBytes, ManifestChange, TableVersionMetadata,
    };
    use crate::loader::LoadMode;
    use crate::settings::SessionSettings;
    use arrow_array::{Array, Int32Array, StringArray};
    use std::sync::Arc;

    async fn load_person(db: &Session, name: &str, age: i32) {
        db.load_jsonl(
            &format!(r#"{{"type":"Person","data":{{"name":"{name}","age":{age}}}}}"#),
            LoadMode::Overwrite,
        )
        .await
        .unwrap();
    }

    async fn load_company(db: &Session, name: &str) {
        db.load_jsonl(
            &format!(r#"{{"type":"Company","data":{{"name":"{name}"}}}}"#),
            LoadMode::Overwrite,
        )
        .await
        .unwrap();
    }

    /// An upgraded native fork can borrow files from a later main image than
    /// its graph fork point. Reclaim main's history while keeping its files.
    #[tokio::test]
    async fn cleanup_keeps_legacy_native_origins_and_reclaims_unrelated_payloads() {
        #[cfg(feature = "failpoints")]
        let _scenario = crate::seams::FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let schema = "node Person {\n    name: String @key\n    age: I32 @index\n}\nnode Company {\n    name: String @key\n}";
        let db = Session::from_defaults(
            Arc::new(Omnigraph::init(uri, schema).await.unwrap()),
            SessionSettings::default(),
        );
        load_person(&db, "initial", 0).await;
        load_company(&db, "initial-company").await;
        db.branch_create("legacy").await.unwrap();
        load_person(&db, "borrowed", 41).await;
        db.ensure_indices_as(None).await.unwrap();
        let source_snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
        let entry = source_snapshot.dataset("node:Person").unwrap().clone();
        let mut source = source_snapshot
            .open_lance_dataset("node:Person")
            .await
            .unwrap();
        let source_version = source.version().version;
        let source_base = location_base(&source);
        let source_data: Vec<_> = source
            .manifest()
            .fragments
            .iter()
            .flat_map(|fragment| {
                fragment
                    .files
                    .iter()
                    .map(|file| source_base.clone().join("data").join(file.path.as_str()))
            })
            .collect();
        let source_indices: Vec<_> = source
            .load_indices()
            .await
            .unwrap()
            .iter()
            .flat_map(|index| {
                let directory = source_base
                    .clone()
                    .join("_indices")
                    .join(index.uuid.to_string());
                index
                    .files
                    .as_ref()
                    .unwrap()
                    .iter()
                    .map(move |file| probe_join(&directory, &file.path))
            })
            .collect();
        assert!(!source_data.is_empty() && !source_indices.is_empty());
        // forbidden-api-allow: test-only linear legacy fork source; its temporary linear manifest is removed before cleanup
        source.restore().await.unwrap();
        let restored_version = source.version().version;
        let restored_path = source.manifest_location().path.clone();
        let mut fork = crate::storage_layer::lance_clone::create_branch(
            &mut source,
            "legacy-table",
            restored_version,
            None,
        )
        .await
        .unwrap();
        source
            .object_store(None)
            .await
            .unwrap()
            .delete(&restored_path)
            .await
            .unwrap();
        let mut coordinator = ManifestCoordinator::open_at_branch(uri, "legacy")
            .await
            .unwrap();
        let old = coordinator
            .snapshot()
            .dataset("node:Person")
            .unwrap()
            .clone();
        while fork.version().version <= old.published_dataset_version {
            fork.delete("false").await.unwrap();
        }
        let native_version = fork.version().version;
        let metadata = TableVersionMetadata::from_dataset(uri, &entry.dataset_path, &fork)
            .unwrap()
            .with_last_linear_version(Some(native_version));
        let lineage = db
            .new_lineage_intent_for_branch(Some("legacy"), None, HistoryReleaseBytes::PRODUCTION)
            .await
            .unwrap();
        coordinator
            .commit_changes_with_lineage(
                &[ManifestChange::Update(DatasetUpdate {
                    identity: entry.identity,
                    type_key: entry.type_key.clone(),
                    published_dataset_version: native_version,
                    native_dataset_branch: Some("legacy-table".into()),
                    entity_count: 1,
                    version_metadata: metadata,
                })],
                &Default::default(),
                Some(&lineage),
            )
            .await
            .unwrap();
        drop((coordinator, fork, source_snapshot));
        load_company(&db, "unrelated-old").await;
        let company_snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
        let company = company_snapshot
            .open_lance_dataset("node:Company")
            .await
            .unwrap();
        let company_base = location_base(&company);
        let company_old: Vec<_> = company
            .manifest()
            .fragments
            .iter()
            .flat_map(|fragment| {
                fragment
                    .files
                    .iter()
                    .map(|file| company_base.clone().join("data").join(file.path.as_str()))
            })
            .collect();
        assert!(!company_old.is_empty());
        // Leave the native fork as the only borrower. An SDK snapshot
        // would also keep the unrelated table version alive.
        drop(company_snapshot);
        load_company(&db, "unrelated-current").await;
        load_person(&db, "main-current", 99).await;
        db.ensure_indices_as(None).await.unwrap();
        let options = super::super::optimize::CleanupPolicyOptions {
            keep_versions: Some(1),
            older_than: None,
        };
        let report = db.cleanup_plan(options.clone()).await.unwrap();
        let source_plan = report
            .tables
            .iter()
            .find(|plan| plan.table_key == "node:Person" && plan.location == plan.full_path)
            .unwrap();
        assert!(
            source_plan.would_remove().contains(&source_version),
            "borrowed source manifest is reclaimable"
        );
        let rows = db.cleanup_as(options, None).await.unwrap();
        assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
        let source_store = source.object_store(None).await.unwrap();
        for path in source_data.iter().chain(&source_indices) {
            assert!(
                source_store.exists(path).await.unwrap(),
                "borrowed object lost: {path}"
            );
        }
        let company_store = company.object_store(None).await.unwrap();
        for path in &company_old {
            assert!(
                !company_store.exists(path).await.unwrap(),
                "unrelated garbage survived: {path}"
            );
        }
        drop((db, source, company));
        let reopened = Omnigraph::open(uri).await.unwrap();
        let snapshot = reopened
            .snapshot_of(ReadTarget::branch("legacy"))
            .await
            .unwrap();
        assert_eq!(
            snapshot
                .dataset("node:Person")
                .unwrap()
                .native_dataset_branch
                .as_deref(),
            Some("legacy-table")
        );
        let inherited = snapshot.open_lance_dataset("node:Person").await.unwrap();
        let mut scan = inherited.scan();
        scan.project(&["name", "age"]).unwrap();
        scan.filter("age = 41").unwrap();
        assert!(
            scan.explain_plan(true)
                .await
                .unwrap()
                .contains("ScalarIndexQuery")
        );
        let rows = scan.try_into_batch().await.unwrap();
        assert_eq!(rows.num_rows(), 1);
        assert_eq!(
            rows.column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "borrowed"
        );
        assert_eq!(
            rows.column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0),
            41
        );
    }
    #[tokio::test]
    async fn cleanup_keeps_files_borrowed_by_unregistered_native_branches() {
        #[cfg(feature = "failpoints")]
        let _scenario = crate::seams::FailScenario::setup();
        // Separate roots so a tag cannot mask loss of an untagged branch's files.
        for (tagged, missing_ref) in [(true, false), (false, false), (false, true)] {
            check_native_borrower(tagged, missing_ref).await;
        }
    }

    fn check_indirect_native_bases(source: &lance::Dataset, fork: &lance::Dataset) {
        let main = location_base(source).to_string();
        let mut manifest = fork.manifest().clone();
        let base = manifest.base_paths.values_mut().next().unwrap();
        // A clone may spell its parent differently, e.g. through a symlink.
        base.path.push_str("-alias");
        let origins = referenced_origins(source, &manifest, std::iter::empty()).unwrap();
        assert!(origins.contains(&main));
        assert!(origins.contains(""));
        assert!(origins.iter().any(|path| path.ends_with("-alias")));

        // A local rewrite can leave only the Blob descriptors pointing back.
        manifest.fragments = Arc::new(Vec::new());
        assert!(
            referenced_origins(source, &manifest, std::iter::empty())
                .unwrap()
                .is_empty()
        );
        manifest.reader_feature_flags |= lance_table::feature_flags::FLAG_MANAGED_BLOBS;
        manifest.writer_feature_flags |= lance_table::feature_flags::FLAG_MANAGED_BLOBS;
        assert_eq!(
            referenced_origins(source, &manifest, std::iter::empty()).unwrap(),
            origins
        );

        // Provider path extraction resolves encoded object keys without
        // probing the base or requiring credentials.
        for scheme in ["s3", "az", "gs"] {
            let base = manifest.base_paths.values_mut().next().unwrap();
            base.name = Some("primary".into());
            base.path = format!("{scheme}://bucket/path/to%20table");
            assert_eq!(
                referenced_origins(source, &manifest, std::iter::empty()).unwrap(),
                BTreeSet::from(["path/to table".to_owned()])
            );
        }
    }

    async fn check_native_borrower(tagged: bool, missing_ref: bool) {
        use object_store::ObjectStoreExt;
        // Path::from would re-encode the already normalized '~' as '%7E'.
        let dir = tempfile::Builder::new()
            .prefix("native~")
            .tempdir()
            .unwrap();
        let uri = dir.path().to_str().unwrap();
        let schema = "node Person { name: String @key age: I32 }\nnode Author { name: String @key age: I32 }";
        let db = Session::from_defaults(
            Arc::new(Omnigraph::init(uri, schema).await.unwrap()),
            SessionSettings::default(),
        );
        let load = async |name: &str, age: i32| {
            let rows = ["Person", "Author"].map(|kind| {
                format!(r#"{{"type":"{kind}","data":{{"name":"{name}","age":{age}}}}}"#)
            });
            db.load_jsonl(&rows.join("\n"), LoadMode::Overwrite)
                .await
                .unwrap();
        };
        load("tagged", 41).await;
        let snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
        let mut source = snapshot.open_lance_dataset("node:Person").await.unwrap();
        let version = source.version().version;
        let fork = crate::storage_layer::lance_clone::create_branch(
            &mut source,
            "native-only",
            version,
            None,
        )
        .await
        .unwrap();
        let native_version = fork.version().version;
        if tagged {
            source
                .tags()
                .create("native-reader", ("native-only", native_version))
                .await
                .unwrap();
        }
        let store = fork.object_store(None).await.unwrap();
        let path = fork.manifest_location().path.clone();
        #[cfg(unix)]
        if !tagged {
            // An alias can point to the parent or to another table entirely.
            let link = dir.path().join("alias");
            let kind = if missing_ref {
                "node:Author"
            } else {
                "node:Person"
            };
            let table = &snapshot.dataset(kind).unwrap().dataset_path;
            std::os::unix::fs::symlink(dir.path().join(table), &link).unwrap();
            let mut manifest = fork.manifest().clone();
            if missing_ref {
                let other = snapshot.open_lance_dataset(kind).await.unwrap();
                let file = &mut Arc::make_mut(&mut manifest.fragments)[0].files[0];
                file.path
                    .clone_from(&other.manifest().fragments[0].files[0].path);
            }
            let base = manifest.base_paths.values_mut().next().unwrap();
            base.name = Some("primary".into());
            base.path = link.to_str().unwrap().to_owned();
            let indices = read_manifest_indexes(&store, fork.manifest_location(), &manifest)
                .await
                .unwrap();
            lance_table::io::commit::write_manifest_file_to_path(
                &store,
                &mut manifest,
                Some(indices),
                &path,
                None,
            )
            .await
            .unwrap();
        }
        let source_manifest = source.manifest_location().path.clone();
        let table_uri = source.uri().to_string();
        let ref_path =
            lance::dataset::refs::branch_contents_path(&location_base(&source), "native-only");
        let saved_ref = if missing_ref {
            check_indirect_native_bases(&source, &fork);
            let bytes = store
                .inner
                .get(&ref_path)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            store.delete(&ref_path).await.unwrap();
            Some(bytes)
        } else {
            None
        };
        drop((source, fork, snapshot));
        load("current", 99).await;
        let options = super::super::optimize::CleanupPolicyOptions {
            keep_versions: Some(1),
            older_than: None,
        };
        if missing_ref {
            // An unreadable tree can borrow a file from any swept location.
            let bytes = store.inner.get(&path).await.unwrap().bytes().await.unwrap();
            let original = read_manifest(&store, &path, None).await.unwrap();
            let mut unreadable = original.clone();
            unreadable.reader_feature_flags |= lance_table::feature_flags::FLAG_FRAGMENT_TREE;
            let mut incompatible = original.clone();
            incompatible.writer_feature_flags |= lance_table::feature_flags::FLAG_FRAGMENT_TREE;
            let mut mismatched = original;
            mismatched.version ^= 1;
            for mut invalid in [unreadable, incompatible, mismatched] {
                lance_table::io::commit::write_manifest_file_to_path(
                    &store,
                    &mut invalid,
                    None,
                    &path,
                    None,
                )
                .await
                .unwrap();
                db.cleanup_plan(options.clone()).await.unwrap_err();
            }
            store.inner.put(&path, "corrupt".into()).await.unwrap();
            db.cleanup_as(options.clone(), None).await.unwrap_err();
            store.inner.put(&path, bytes.into()).await.unwrap();
        }
        let plan = db.cleanup_plan(options.clone()).await.unwrap();
        assert!(
            plan.tables
                .iter()
                .any(|table| table.would_remove().contains(&version)),
            "the source pin can expire while its files are borrowed"
        );
        let rows = db.cleanup_as(options, None).await.unwrap();
        assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
        assert!(!store.exists(&source_manifest).await.unwrap());
        if let Some(bytes) = saved_ref {
            store.inner.put(&ref_path, bytes.into()).await.unwrap();
        }
        drop(db);
        // forbidden-api-allow: test-only cold reads of tagged and untagged branches absent from graph registrations
        let native = lance::dataset::builder::DatasetBuilder::from_uri(&table_uri)
            .with_session(Arc::new(lance::session::Session::default()))
            .load()
            .await
            .unwrap();
        let native = native
            .checkout_version(("native-only", native_version))
            .await
            .unwrap();
        let mut scan = native.scan();
        scan.project(&["name", "age"]).unwrap();
        let rows = scan.try_into_batch().await.unwrap();
        assert_eq!(rows.num_rows(), 1);
        assert_eq!(
            rows.column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "tagged"
        );
        assert_eq!(
            rows.column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0),
            41
        );
    }
}

#[cfg(test)]
mod overlay_retention_tests {
    use super::*;
    use crate::Session;
    use crate::db::ReadTarget;
    use crate::db::manifest::{
        DatasetUpdate, HistoryReleaseBytes, ManifestChange, TableVersionMetadata,
    };
    use crate::db::omnigraph::optimize::CleanupPolicyOptions;
    use crate::loader::LoadMode;
    use crate::settings::SessionSettings;
    use arrow_array::{Array, Int32Array};
    use lance::dataset::transaction::{Operation, Transaction};
    use lance_table::format::overlay::{DataOverlayFile, OverlayCoverage};
    use std::sync::Arc;

    async fn load_person(db: &Session, age: i32) {
        db.load_jsonl(
            &format!(r#"{{"type":"Person","data":{{"name":"person","age":{age}}}}}"#),
            LoadMode::Overwrite,
        )
        .await
        .unwrap();
    }

    async fn overlay_snapshot(foreign: bool) {
        #[cfg(feature = "failpoints")]
        let _scenario = crate::seams::FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = Session::from_defaults(
            Arc::new(
                Omnigraph::init(uri, "node Person { name: String @key age: I32 }")
                    .await
                    .unwrap(),
            ),
            SessionSettings::default(),
        );
        load_person(&db, 41).await;
        let snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
        let entry = snapshot.dataset("node:Person").unwrap().clone();
        let source = snapshot.open_lance_dataset("node:Person").await.unwrap();
        let table_uri = format!("{uri}/{}", entry.dataset_path);
        let mut fragments = source.manifest().fragments.as_ref().clone();
        assert_eq!(fragments.len(), 1);
        let mut overlay_file = fragments[0].files[0].clone();
        assert!(overlay_file.base_id.is_none());
        let data_dir = probe_directory(&source, None, "data").unwrap();
        let original_path = data_dir.clone().join(overlay_file.path.as_str());
        overlay_file.path = "retained-overlay.lance".to_string();
        let overlay_path = data_dir.join(overlay_file.path.as_str());
        let local_path =
            |path: &object_store::path::Path| std::path::Path::new("/").join(path.as_ref());
        std::fs::copy(local_path(&original_path), local_path(&overlay_path)).unwrap();
        std::fs::File::open(local_path(&overlay_path))
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(std::time::SystemTime::UNIX_EPOCH))
            .unwrap();
        if foreign {
            overlay_file.base_id = Some(7);
        }
        fragments[0].overlays.push(DataOverlayFile {
            data_file: overlay_file,
            coverage: OverlayCoverage::Shared(Arc::new([0_u32].into_iter().collect())),
            committed_version: source.version().version,
        });
        let mut base = if foreign {
            // forbidden-api-allow: test-only foreign linear overlay source
            lance::Dataset::open(&table_uri).await.unwrap()
        } else {
            source.clone()
        };
        if foreign {
            let transaction = Transaction::new(
                base.version().version,
                Operation::UpdateBases {
                    new_bases: vec![lance_table::format::BasePath::new(
                        7,
                        table_uri.clone(),
                        None,
                        true,
                    )],
                },
                None,
            );
            // forbidden-api-allow: test-only overlay base metadata fixture
            base = lance::dataset::CommitBuilder::new(Arc::new(base))
                .with_skip_auto_cleanup(true)
                .execute(transaction)
                .await
                .unwrap();
        }
        let transaction = Transaction::new(
            base.version().version,
            Operation::Overwrite {
                fragments,
                schema: source.schema().clone(),
                config_upsert_values: None,
                initial_bases: None,
            },
            None,
        );
        let transaction_uuid = transaction.uuid.clone();
        // forbidden-api-allow: test-only foreign linear or published detached overlay fixture
        let overlay = lance::dataset::CommitBuilder::new(Arc::new(base))
            .with_detached(!foreign)
            .with_skip_auto_cleanup(true)
            .execute(transaction)
            .await
            .unwrap();
        let version = overlay.version().version;
        if !foreign {
            let mut coordinator = ManifestCoordinator::open(uri).await.unwrap();
            let lineage = db
                .new_lineage_intent_for_branch(None, None, HistoryReleaseBytes::PRODUCTION)
                .await
                .unwrap();
            coordinator
                .commit_changes_with_lineage(
                    &[ManifestChange::Update(DatasetUpdate {
                        identity: entry.identity,
                        type_key: entry.type_key.clone(),
                        published_dataset_version: entry.published_dataset_version + 1,
                        native_dataset_branch: None,
                        entity_count: 1,
                        version_metadata: TableVersionMetadata::from_dataset(
                            uri,
                            &entry.dataset_path,
                            &overlay,
                        )
                        .unwrap()
                        .with_last_linear_version(entry.version_metadata.last_linear_version())
                        .with_staged(version, transaction_uuid),
                    })],
                    &Default::default(),
                    Some(&lineage),
                )
                .await
                .unwrap();
        }
        let options = CleanupPolicyOptions {
            keep_versions: Some(1),
            older_than: None,
        };
        let report = db.cleanup_plan(options.clone()).await.unwrap();
        let plan = report
            .tables
            .iter()
            .find(|plan| plan.location == table_uri)
            .unwrap();
        if !cfg!(debug_assertions) {
            // Native overlays are experimental in release builds. Qualify refusal
            // and retention without enabling the process-wide upstream opt-in.
            assert!(!lance_table::feature_flags::can_read_dataset(
                lance_table::feature_flags::FLAG_UNSTABLE_DATA_OVERLAY_FILES
            ));
            assert_ne!(
                overlay.manifest().reader_feature_flags
                    & lance_table::feature_flags::FLAG_UNSTABLE_DATA_OVERLAY_FILES,
                0
            );
            // forbidden-api-allow: test-only cold read verifies native release refusal
            let error = lance::dataset::builder::DatasetBuilder::from_uri(&table_uri)
                .with_session(Arc::new(lance::session::Session::default()))
                .with_version(version)
                .load()
                .await
                .unwrap_err();
            assert!(
                matches!(&error, lance::Error::NotSupported { .. }),
                "{error:?}"
            );
            assert!(
                plan.errors
                    .iter()
                    .any(|error| error.contains("Not supported")),
                "{:?}",
                plan.errors
            );
            assert!(report.tables.iter().all(|plan| {
                plan.sweep_paths.is_empty()
                    && plan.dead_paths.is_empty()
                    && plan.orphan_paths.is_empty()
            }));
            let mut expected = CollectorPathSnapshot::default();
            capture_dataset_paths(&mut expected, &source, &table_uri)
                .await
                .unwrap();
            capture_dataset_paths(&mut expected, &overlay, &table_uri)
                .await
                .unwrap();
            assert!(
                expected
                    .objects
                    .iter()
                    .any(|object| object.path == overlay_path)
            );
            assert!(expected.missing_paths().await.unwrap().is_empty());
            let rows = db.cleanup_as(options, None).await.unwrap();
            let row = rows
                .iter()
                .find(|row| row.type_key == entry.type_key)
                .unwrap();
            assert!(
                row.error
                    .as_ref()
                    .is_some_and(|error| error.contains("trace did not finish")),
                "{row:?}"
            );
            assert_eq!(row.bytes_removed, 0);
            assert_eq!(row.old_versions_removed, 0);
            assert_eq!(row.manifests_removed, 0);
            assert!(expected.missing_paths().await.unwrap().is_empty());
            return;
        }
        assert!(plan.errors.is_empty(), "{:?}", plan.errors);
        assert!(if foreign {
            plan.foreign_versions.contains(&version)
        } else {
            plan.roots.contains(&version)
        });
        if foreign {
            assert!(
                plan.borrowed_origins
                    .contains(location_base(&source).as_ref()),
                "an overlay-only base id must protect its physical origin"
            );
        }
        assert!(
            !plan
                .orphan_paths
                .iter()
                .any(|path| path.ends_with(overlay_path.filename().unwrap())),
            "a live overlay is not an aged orphan: {plan:?}"
        );
        let mut expected = CollectorPathSnapshot::default();
        capture_dataset_paths(&mut expected, &overlay, &table_uri)
            .await
            .unwrap();
        assert!(
            expected
                .objects
                .iter()
                .any(|object| object.path == overlay_path),
            "the independent pre-cleanup probe must include overlays"
        );
        let rows = db.cleanup_as(options.clone(), None).await.unwrap();
        assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
        let store = overlay.object_store(None).await.unwrap();
        assert!(store.exists(&overlay_path).await.unwrap());
        assert!(expected.missing_paths().await.unwrap().is_empty());
        // forbidden-api-allow: test-only cold read proves cleanup retained the actual overlay file
        let cold = lance::dataset::builder::DatasetBuilder::from_uri(&table_uri)
            .with_session(Arc::new(lance::session::Session::default()))
            .with_version(version)
            .load()
            .await
            .unwrap();
        let mut scan = cold.scan();
        scan.project(&["age"]).unwrap();
        let batch = scan.try_into_batch().await.unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0),
            41
        );
        let bytes = std::fs::read(local_path(&overlay_path)).unwrap();
        store.delete(&overlay_path).await.unwrap();
        assert!(
            expected
                .missing_paths()
                .await
                .unwrap()
                .iter()
                .any(|(_, path)| path == overlay_path.as_ref()),
            "deleting only the overlay must trip the saved inventory"
        );
        std::fs::write(local_path(&overlay_path), bytes).unwrap();
        std::fs::File::open(local_path(&overlay_path))
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(std::time::SystemTime::UNIX_EPOCH))
            .unwrap();
        if foreign {
            store
                .delete(&overlay.manifest_location().path)
                .await
                .unwrap();
        } else {
            load_person(&db, 99).await;
        }
        let rows = db.cleanup_as(options, None).await.unwrap();
        assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
        assert!(
            !store.exists(&overlay_path).await.unwrap(),
            "overlay must be reclaimed once no kept snapshot references it"
        );
    }

    #[tokio::test]
    async fn cleanup_keeps_retained_overlay_and_probe_detects_its_loss() {
        overlay_snapshot(false).await;
    }

    #[tokio::test]
    async fn cleanup_keeps_foreign_overlay_until_foreign_manifest_is_removed() {
        overlay_snapshot(true).await;
    }
}

#[cfg(test)]
mod native_table_tag_tests {
    use super::*;
    use crate::Session;
    use crate::db::ReadTarget;
    use crate::db::manifest::{
        DatasetUpdate, HistoryReleaseBytes, ManifestChange, TableVersionMetadata,
    };
    use crate::db::omnigraph::optimize::CleanupPolicyOptions;
    use crate::loader::LoadMode;
    use crate::settings::SessionSettings;
    use arrow_array::{Array, StringArray};
    use std::sync::Arc;

    async fn load_person(db: &Session, name: &str) {
        db.load_jsonl(
            &format!(r#"{{"type":"Person","data":{{"name":"{name}"}}}}"#),
            LoadMode::Overwrite,
        )
        .await
        .unwrap();
    }

    async fn publish_native(db: &Session, dataset: &lance::Dataset, count: u64) {
        let mut coordinator = ManifestCoordinator::open_at_branch(db.root_uri(), "legacy")
            .await
            .unwrap();
        let entry = coordinator
            .snapshot()
            .dataset("node:Person")
            .unwrap()
            .clone();
        let lineage = db
            .new_lineage_intent_for_branch(Some("legacy"), None, HistoryReleaseBytes::PRODUCTION)
            .await
            .unwrap();
        coordinator
            .commit_changes_with_lineage(
                &[ManifestChange::Update(DatasetUpdate {
                    identity: entry.identity,
                    type_key: entry.type_key.clone(),
                    published_dataset_version: dataset.version().version,
                    native_dataset_branch: dataset.manifest().branch.clone(),
                    entity_count: count,
                    version_metadata: TableVersionMetadata::from_dataset(
                        db.root_uri(),
                        &entry.dataset_path,
                        dataset,
                    )
                    .unwrap()
                    .with_last_linear_version(Some(dataset.version().version)),
                })],
                &Default::default(),
                Some(&lineage),
            )
            .await
            .unwrap();
    }

    async fn tagged_old_version_survives(native: bool) {
        #[cfg(feature = "failpoints")]
        let _scenario = crate::seams::FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let db = Session::from_defaults(
            Arc::new(
                Omnigraph::init(
                    dir.path().to_str().unwrap(),
                    "node Person { name: String @key }",
                )
                .await
                .unwrap(),
            ),
            SessionSettings::default(),
        );
        load_person(&db, "tagged-old").await;
        let snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
        let mut source = snapshot.open_lance_dataset("node:Person").await.unwrap();
        let table_uri = format!(
            "{}/{}",
            db.root_uri(),
            snapshot.dataset("node:Person").unwrap().dataset_path
        );
        let mut tagged = if native {
            db.branch_create("legacy").await.unwrap();
            // forbidden-api-allow: test-only legacy linear fork origin; remove the temporary linear manifest before cleanup
            source.restore().await.unwrap();
            let source_version = source.version().version;
            let restored_path = source.manifest_location().path.clone();
            assert!(!lance_table::format::is_detached_version(source_version));
            let mut fork = crate::storage_layer::lance_clone::create_branch(
                &mut source,
                "registered-native",
                source_version,
                None,
            )
            .await
            .unwrap();
            source
                .object_store(None)
                .await
                .unwrap()
                .delete(&restored_path)
                .await
                .unwrap();
            assert!(!lance_table::format::is_detached_version(
                fork.version().version
            ));
            let counter = snapshot
                .dataset("node:Person")
                .unwrap()
                .published_dataset_version;
            while fork.version().version <= counter {
                fork.delete("false").await.unwrap();
            }
            publish_native(&db, &fork, 1).await;
            fork
        } else {
            source.clone()
        };
        // Test the tag alone, without an active reader of the old version.
        drop(snapshot);
        let version = tagged.version().version;
        let native_branch = tagged.manifest().branch.clone();
        let manifest_path = tagged.manifest_location().path.clone();
        let store = tagged.object_store(None).await.unwrap();
        tagged
            .tags()
            .create(
                "keep-old",
                lance::dataset::refs::Ref::Version(native_branch.clone(), Some(version)),
            )
            .await
            .unwrap();
        let tag = tagged.tags().get("keep-old").await.unwrap();
        assert_eq!(tag.branch, native_branch);
        assert_eq!(tag.version, version);
        if native {
            tagged.delete("name = 'tagged-old'").await.unwrap();
            assert!(tagged.version().version > version);
            assert!(!lance_table::format::is_detached_version(
                tagged.version().version
            ));
            publish_native(&db, &tagged, 0).await;
        } else {
            load_person(&db, "current").await;
        }
        let options = CleanupPolicyOptions {
            keep_versions: Some(1),
            older_than: None,
        };
        let report = db.cleanup_plan(options.clone()).await.unwrap();
        let location = table_location(&table_uri, native_branch.as_deref());
        let plan = report
            .tables
            .iter()
            .find(|plan| plan.location == location)
            .unwrap();
        assert!(plan.errors.is_empty(), "{:?}", plan.errors);
        assert!(
            !plan.would_remove().contains(&version),
            "an exact native table tag must exclude its version from cleanup: {plan:?}",
        );
        let rows = db.cleanup_as(options.clone(), None).await.unwrap();
        assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
        assert!(store.exists(&manifest_path).await.unwrap());
        // forbidden-api-allow: test-only cold native tag read after the graph collector ran
        let cold = lance::dataset::builder::DatasetBuilder::from_uri(&table_uri)
            .with_session(Arc::new(lance::session::Session::default()))
            .load()
            .await
            .unwrap()
            .checkout_version(lance::dataset::refs::Ref::Version(
                native_branch,
                Some(version),
            ))
            .await
            .unwrap();
        let mut scan = cold.scan();
        scan.project(&["name"]).unwrap();
        let rows = scan.try_into_batch().await.unwrap();
        assert_eq!(rows.num_rows(), 1);
        assert_eq!(
            rows.column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "tagged-old"
        );
        tagged.tags().delete("keep-old").await.unwrap();
        let report = db.cleanup_plan(options.clone()).await.unwrap();
        assert!(
            report
                .tables
                .iter()
                .any(|plan| plan.location == location && plan.would_remove().contains(&version)),
            "removing the tag must make the old version reclaimable"
        );
        let rows = db.cleanup_as(options, None).await.unwrap();
        assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
        assert!(
            !store.exists(&manifest_path).await.unwrap(),
            "untagged old manifest survived"
        );
    }

    #[tokio::test]
    async fn cleanup_retains_exact_main_table_tag_until_removed() {
        tagged_old_version_survives(false).await;
    }

    #[tokio::test]
    async fn cleanup_retains_exact_registered_native_table_tag_until_removed() {
        tagged_old_version_survives(true).await;
    }

    #[tokio::test]
    async fn table_tag_capture_rejects_retarget_metadata_removal_and_creation() {
        let dir = tempfile::tempdir().unwrap();
        let db = Session::from_defaults(
            Arc::new(
                Omnigraph::init(
                    dir.path().to_str().unwrap(),
                    "node Person { name: String @key }",
                )
                .await
                .unwrap(),
            ),
            SessionSettings::default(),
        );
        load_person(&db, "first").await;
        let first = db
            .snapshot_of(ReadTarget::branch("main"))
            .await
            .unwrap()
            .open_lance_dataset("node:Person")
            .await
            .unwrap();
        load_person(&db, "second").await;
        let second = db
            .snapshot_of(ReadTarget::branch("main"))
            .await
            .unwrap()
            .open_lance_dataset("node:Person")
            .await
            .unwrap();
        first
            .tags()
            .create("keep", first.version().version)
            .await
            .unwrap();
        let inventory = TableTagInventory::capture(&first).await.unwrap();
        inventory.validate().await.unwrap();
        first
            .tags()
            .update("keep", second.version().version)
            .await
            .unwrap();
        assert!(
            inventory
                .validate()
                .await
                .unwrap_err()
                .to_string()
                .contains("table tag inventory changed")
        );
        let inventory = TableTagInventory::capture(&first).await.unwrap();
        first
            .tags()
            .replace_metadata("keep", HashMap::from([("owner".into(), "changed".into())]))
            .await
            .unwrap();
        assert!(inventory.validate().await.is_err());
        let inventory = TableTagInventory::capture(&first).await.unwrap();
        first.tags().delete("keep").await.unwrap();
        assert!(inventory.validate().await.is_err());
        let inventory = TableTagInventory::capture(&first).await.unwrap();
        first
            .tags()
            .create("later", first.version().version)
            .await
            .unwrap();
        assert!(inventory.validate().await.is_err());
    }
}

#[cfg(test)]
mod unattached_release_order_tests {
    use super::*;

    fn record(name: &str, id: &str, parent: &str, root: &str) -> UnattachedTagRecord {
        UnattachedTagRecord {
            name: name.to_string(),
            graph_commit_id: id.to_string(),
            parent_commit_id: parent.to_string(),
            root_commit_id: root.to_string(),
        }
    }

    fn names(order: Vec<&UnattachedTagRecord>) -> Vec<&str> {
        order
            .into_iter()
            .map(|record| record.name.as_str())
            .collect()
    }

    /// Descendants before ancestors within a root, roots apart; a retained
    /// descendant keeps every ancestor of it while its expired siblings go;
    /// a cyclic ancestry neither loops nor releases what a retained one reaches.
    #[test]
    fn release_order_is_descendants_first_and_a_retained_descendant_keeps_its_ancestors() {
        let expired = vec![
            record("b_root", "b", "published", "b"),
            record("a_root", "a", "published", "a"),
            record("a_child", "a1", "a", "a"),
            record("a_grandchild", "a11", "a1", "a"),
            record("a_sibling", "a2", "a", "a"),
            record("b_child", "b1", "b", "b"),
        ];
        assert_eq!(
            names(unattached_release_order(&expired, &[])),
            [
                "a_grandchild",
                "a_child",
                "a_sibling",
                "a_root",
                "b_child",
                "b_root"
            ]
        );
        let retained = vec![record("a_kept", "a111", "a11", "a")];
        assert_eq!(
            names(unattached_release_order(&expired, &retained)),
            ["a_sibling", "b_child", "b_root"],
            "the retained leaf keeps a11, a1 and a; the sibling path and root b go"
        );
        let missing = vec![record("a_kept", "orphan", "missing", "a")];
        assert_eq!(
            names(unattached_release_order(&expired, &missing)),
            ["b_child", "b_root"],
            "missing ancestry retains every possible ancestor under the recorded root"
        );
        let cyclic = vec![record("c_x", "x", "y", "c"), record("c_y", "y", "x", "c")];
        assert_eq!(unattached_release_order(&cyclic, &[]).len(), 2);
        assert!(unattached_release_order(&cyclic, &[record("c_kept", "z", "x", "c")]).is_empty());
    }
}

#[cfg(test)]
mod orphan_clock_tests {
    use super::*;
    use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    async fn dataset(uri: &str) -> lance::Dataset {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![1]))])
            .unwrap();
        let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
        // forbidden-api-allow: test-only raw dataset on a chosen store for the clock's per-store reading
        lance::Dataset::write(reader, uri, None).await.unwrap()
    }

    /// A sweep reads one clock per store, a plan none: the readings are keyed
    /// by the store a location lives on, so two locations of one store share
    /// a reading and a location on another store makes its own.
    #[tokio::test]
    async fn a_sweep_reads_one_clock_per_store_and_a_plan_reads_none() {
        let dir = tempfile::tempdir().unwrap();
        let local_a = dataset(dir.path().join("a").to_str().unwrap()).await;
        let local_b = dataset(dir.path().join("b").to_str().unwrap()).await;
        let memory = dataset("memory://orphan-clock-test").await;

        let mut sweep = OrphanClock::stores();
        let mut cost = CollectorCost::default();
        for (data, expected_reads) in [(&local_a, 1), (&local_b, 1), (&memory, 2), (&local_a, 2)] {
            sweep
                .reading(data, &location_base(data), &mut cost)
                .await
                .unwrap();
            assert_eq!(cost.clock_reads, expected_reads);
        }
        assert!(
            dir.path().join("a").join(STORE_CLOCK_OBJECT).exists(),
            "the sweep wrote the first location's clock object"
        );
        assert!(
            !dir.path().join("b").join(STORE_CLOCK_OBJECT).exists(),
            "the second location on that store reused the reading"
        );

        let mut plan = OrphanClock::advisory(chrono::Utc::now());
        let mut cost = CollectorCost::default();
        plan.reading(&memory, &location_base(&memory), &mut cost)
            .await
            .unwrap();
        assert_eq!(cost.clock_reads, 0, "a plan makes no store request");
    }
}

#[cfg(test)]
mod retention_tests {
    use super::retained_by_position;

    /// HEAD always; the newest `keep` (at least one); the oldest only for a
    /// graph branch; everything else is left to the cutoff, ascending, and
    /// the listing's order does not matter.
    #[test]
    fn version_numbers_decide_head_newest_and_base() {
        let listed = [4, 1, 5, 2, 3];
        assert_eq!(
            retained_by_position(&[], Some(2), true),
            (Vec::new(), Vec::new())
        );
        assert_eq!(
            retained_by_position(&listed, None, false),
            (vec![5], vec![1, 2, 3, 4])
        );
        assert_eq!(
            retained_by_position(&listed, Some(2), false),
            (vec![4, 5], vec![1, 2, 3])
        );
        assert_eq!(
            retained_by_position(&listed, Some(0), false),
            (vec![5], vec![1, 2, 3, 4]),
            "a zero keep still keeps HEAD"
        );
        assert_eq!(
            retained_by_position(&listed, Some(9), false),
            (vec![1, 2, 3, 4, 5], Vec::new())
        );
        assert_eq!(
            retained_by_position(&listed, Some(2), true),
            (vec![1, 4, 5], vec![2, 3])
        );
        assert_eq!(
            retained_by_position(&[7], None, true),
            (vec![7], Vec::new())
        );
    }
}

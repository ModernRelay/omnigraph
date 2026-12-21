//! The benchmark store: frozen bases, per-repetition clone roots, archived
//! records and per-commit binaries under one local path or one `s3://` prefix
//! (ADR 0039). A base is built where it lives and never written
//! again; a repetition reads it through an empty clone root the engine opens
//! with `Omnigraph::open_clone`; a record is one immutable object; a binary is
//! keyed by the commit it was built from and its target triple.
//!
//! Layout under the store root: `bases/format-<n>/<key>/root/` with
//! `base-manifest.json` beside it (`building.json` while a build holds the
//! entry), `clones/<run>-<rep>/`, `servers/<run>-<rep>/`, `records/<sha256>.json`,
//! `builds/<commit>/<triple>/<product>` with `<product>.sha256` beside it.
//! `<n>` is the internal schema version the base was written in. A frozen
//! cluster root, the base of a server the run starts, is an entry of the same
//! shape with `cluster-manifest.json` beside its `root/`, keyed by the frozen
//! base it was loaded from and the cluster's declaration.
//!
//! A run may look its bases up elsewhere ([`RunStores`]): a bases location
//! holds `format-<n>/<key>/` straight under its root. The clone roots, the
//! cluster roots of the repetitions, the records and the builds stay in the
//! store.
use crate::dataset_cache::GQT_ENGINE_DIGEST;
use crate::dataset_identity::DatasetLogicalV1;
use crate::gqt_case::{DatasetBuildPlan, DatasetRecipe};
use crate::gqt_record::{AnyRunRecordV1, AuthorityRecord, canonical_bytes};
use crate::model::{digest as valid_digest, sha256_bytes, typed_sha256};
use crate::runner::{RunnerError, RunnerResult};
use futures::StreamExt;
use object_store::ObjectStore;
use omnigraph::storage::{StorageAdapter, storage_for_uri};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

/// The object is intact but its contents are not a supported, canonical record.
pub(crate) const RECORD_INVALID: &str = "record_invalid";

/// The key algorithm; a term of every base key.
pub const BASE_KEY_ALGORITHM: &str = "gqt-base-v1";
/// The manifest object beside a published base root.
pub const BASE_MANIFEST: &str = "base-manifest.json";
/// The lease object a build holds under its entry until the manifest is up.
pub const BASE_LEASE: &str = "building.json";
/// The prefix the engine reserves inside a clone root for its own state.
pub const CLONE_MARKER: &str = "__clone";
/// The key algorithm of a frozen cluster root; a term of every cluster key.
pub const CLUSTER_KEY_ALGORITHM: &str = "gqt-cluster-v1";
/// The manifest object beside a published frozen cluster root.
pub const CLUSTER_MANIFEST: &str = "cluster-manifest.json";
const MAX_MANIFEST_BYTES: u64 = 4 * 1024 * 1024;
const MAX_LEASE_BYTES: u64 = 16 * 1024;
const MAX_BINARY_BYTES: u64 = 1024 * 1024 * 1024;
const MAX_LISTED_OBJECTS: usize = 1_000_000;

/// Where a store lives: the one term of a base key that names the place.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum StoreLocation {
    /// A directory on this host, canonical and absolute.
    Local { path: PathBuf },
    /// A prefix of one bucket; empty for the bucket itself.
    S3 { bucket: String, prefix: String },
}

impl StoreLocation {
    /// `s3://bucket/prefix` or a local path; a local path is created and made
    /// canonical, since the key names the place. A prefix segment may carry a
    /// colon: an EC2 role's `aws:userid` is `<role id>:<instance id>`.
    pub fn parse(text: &str) -> RunnerResult<Self> {
        if let Some(rest) = text.strip_prefix("s3://") {
            let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
            let prefix = prefix.trim_matches('/');
            if bucket.is_empty()
                || !bucket
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'.')
            {
                return Err(invalid(format!("`{text}` names no S3 bucket")));
            }
            if prefix.split('/').any(|segment| {
                segment.is_empty()
                    || segment == "."
                    || segment == ".."
                    || !segment
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-_.:".contains(&b))
            }) && !prefix.is_empty()
            {
                return Err(invalid(format!(
                    "`{text}` has a prefix segment outside [A-Za-z0-9-_.:]"
                )));
            }
            return Ok(Self::S3 {
                bucket: bucket.to_owned(),
                prefix: prefix.to_owned(),
            });
        }
        if text.contains("://") {
            return Err(invalid(format!(
                "`{text}`: a store is a local path or an s3:// prefix"
            )));
        }
        let path = Path::new(text);
        std::fs::create_dir_all(path).map_err(|e| io_error(text, e))?;
        let path = path.canonicalize().map_err(|e| io_error(text, e))?;
        Ok(Self::Local { path })
    }

    /// The root URI the storage adapter addresses.
    pub fn uri(&self) -> String {
        match self {
            Self::Local { path } => path.to_string_lossy().into_owned(),
            Self::S3 { bucket, prefix } if prefix.is_empty() => format!("s3://{bucket}"),
            Self::S3 { bucket, prefix } => format!("s3://{bucket}/{prefix}"),
        }
    }

    pub fn is_s3(&self) -> bool {
        matches!(self, Self::S3 { .. })
    }

    fn join(&self, parts: &[&str]) -> String {
        format!("{}/{}", self.uri(), parts.join("/"))
    }
}

/// The storage format a base was written in: the terms of its key beyond the
/// recipe and the place. None changes on an ordinary engine commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageFormatV1 {
    /// The `omnigraph:internal_schema_version` stamp this engine writes.
    pub internal_schema_version: u32,
    /// The pinned `lance` crate version (`Cargo.lock`).
    pub lance_version: String,
    /// What this engine's full-text index certificates record, so a change in
    /// what analysis writes always yields a new base.
    pub fts_certificate: FtsCertificateV1,
}

/// The full-text analysis a base's index certificates record: the
/// certificate format and, per analyzer profile, the measured fingerprints of
/// its native configuration and its analyzer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FtsCertificateV1 {
    pub format_version: u32,
    pub profiles: Vec<FtsProfileV1>,
}

/// One analyzer profile's measured fingerprints in the engine that wrote a
/// base.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FtsProfileV1 {
    pub profile: String,
    pub native: String,
    pub analyzer: String,
}

impl StorageFormatV1 {
    pub fn current() -> Self {
        let profiles = omnigraph_compiler::schema::analysis::AnalyzerProfile::ALL
            .into_iter()
            .map(|profile| {
                // The probe corpus and the analyzers are compiled in, so a
                // measurement that fails is a broken binary, not an input.
                let measured = omnigraph::fts_measured_analysis(profile)
                    .expect("the engine measures every analyzer profile");
                FtsProfileV1 {
                    profile: profile.name().to_owned(),
                    native: measured.native.clone(),
                    analyzer: measured.analyzer.clone(),
                }
            })
            .collect();
        Self {
            internal_schema_version: omnigraph::db::manifest::INTERNAL_MANIFEST_SCHEMA_VERSION,
            lance_version: env!("GQT_LANCE_VERSION").to_owned(),
            fts_certificate: FtsCertificateV1 {
                format_version: omnigraph::FTS_CERTIFICATE_FORMAT_VERSION,
                profiles,
            },
        }
    }
}

#[derive(Serialize)]
struct BaseKeyTerms<'a> {
    algorithm: &'static str,
    recipe_sha256: &'a str,
    needs_indices: bool,
    store: &'a StoreLocation,
    format: &'a StorageFormatV1,
    registered_tree_sha256: Option<&'a str>,
}

/// The key of a frozen base: the recipe, its index requirement, the place, the
/// storage format and the registered source's tree; never the engine commit.
pub fn base_key(
    plan: &DatasetBuildPlan,
    store: &StoreLocation,
    format: &StorageFormatV1,
    registered_tree_sha256: Option<&str>,
) -> RunnerResult<String> {
    typed_sha256(&BaseKeyTerms {
        algorithm: BASE_KEY_ALGORITHM,
        recipe_sha256: &plan.recipe_sha256,
        needs_indices: plan.needs_indices,
        store,
        format,
        registered_tree_sha256,
    })
    .map_err(|e| RunnerError::new("dataset_store_key_failed", e.message))
}

/// One object of a base root as listed: its path under the root, its size and
/// the store's version token (the ETag on S3, the content's sha256 locally).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectWitnessV1 {
    pub path: String,
    pub bytes: u64,
    pub version: String,
}

/// The published description of a frozen base; the listing it must match on
/// every later acquisition and the logical digest the base must reproduce.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BaseManifestV1 {
    pub format_version: u32,
    pub key: String,
    pub recipe_sha256: String,
    /// The harness build that constructed the base: recorded, not keyed.
    pub engine_digest: String,
    pub needs_indices: bool,
    pub storage_format: StorageFormatV1,
    pub summary: DatasetLogicalV1,
    pub registered_source_identity: Option<String>,
    pub objects: Vec<ObjectWitnessV1>,
    pub built_at_unix_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BaseLeaseV1 {
    format_version: u32,
    key: String,
    holder_pid: u32,
    started_unix_ms: u64,
}

/// A frozen base this process acquired: verified against its manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FrozenBase {
    pub key: String,
    pub root_uri: String,
    pub manifest: BaseManifestV1,
    pub cache_hit: bool,
}

#[derive(Serialize)]
struct ClusterKeyTerms<'a> {
    algorithm: &'static str,
    base_key: &'a str,
    declaration_sha256: &'a str,
}

/// The key of a frozen cluster root: the frozen base its one graph was loaded
/// from and the digest of the cluster's declaration, which names the
/// workload's actors; never the commit of the product that built it.
pub fn cluster_key(base_key: &str, declaration_sha256: &str) -> RunnerResult<String> {
    typed_sha256(&ClusterKeyTerms {
        algorithm: CLUSTER_KEY_ALGORITHM,
        base_key,
        declaration_sha256,
    })
    .map_err(|e| RunnerError::new("dataset_store_key_failed", e.message))
}

/// The digest of a cluster's declaration, the files the harness writes for
/// `cluster apply` by name and text: a term of the frozen cluster root's key,
/// since the policy names the workload's actors.
pub fn cluster_declaration_sha256(files: &[(&str, &str)]) -> RunnerResult<String> {
    typed_sha256(&files).map_err(|e| RunnerError::new("dataset_store_key_failed", e.message))
}

/// The published description of a frozen cluster root: the listing it must
/// match on every later acquisition, the base whose manifest holds the rows
/// the load left in it, and the product that built it, recorded and not keyed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterManifestV1 {
    pub format_version: u32,
    pub key: String,
    pub base_key: String,
    /// The digest of the base's manifest: its summary is the row count of
    /// every table the load left in the root.
    pub base_manifest_sha256: String,
    pub declaration_sha256: String,
    pub storage_format: StorageFormatV1,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub builder_commit: Option<String>,
    pub builder_product_sha256: String,
    pub builder_server_sha256: String,
    pub objects: Vec<ObjectWitnessV1>,
    pub built_at_unix_ms: u64,
}

/// A frozen cluster root this process acquired: verified against its manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FrozenCluster {
    pub key: String,
    pub root_uri: String,
    pub manifest: ClusterManifestV1,
    pub cache_hit: bool,
}

/// What the build of a frozen cluster root reports once the server that
/// loaded it has stopped: the product that built it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterBuilt {
    pub builder_commit: Option<String>,
    pub builder_product_sha256: String,
    pub builder_server_sha256: String,
}

/// One repetition's clone root: empty when handed out, deleted after.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloneRoot {
    pub uri: String,
    pub run: String,
    pub repetition: u32,
}

/// One repetition's cluster root: empty when handed out, deleted after. A
/// directory of a local store or a prefix of a bucket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerRoot {
    Local(PathBuf),
    S3(String),
}

impl ServerRoot {
    /// The root as the product takes it for `--target` and as the storage
    /// adapter addresses it: the directory's path or the `s3://` URI.
    pub fn as_os_str(&self) -> &std::ffi::OsStr {
        match self {
            Self::Local(path) => path.as_os_str(),
            Self::S3(uri) => std::ffi::OsStr::new(uri),
        }
    }
}

impl std::fmt::Display for ServerRoot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.as_os_str().to_string_lossy().fmt(f)
    }
}

/// The receipt of one record put: its digest names the object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StoreRecordReceiptV1 {
    pub record_sha256: String,
    pub uri: String,
}

/// A binary under `builds/`: the commit it was built from, the target triple
/// it runs on and which product it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BuildKey<'a> {
    pub commit: &'a str,
    pub target_triple: &'a str,
    pub product: &'a str,
}

impl BuildKey<'_> {
    fn validate(&self) -> RunnerResult<()> {
        if self.commit.len() != 40
            || !self
                .commit
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            return Err(invalid(format!(
                "`{}` is not a full lowercase commit sha",
                self.commit
            )));
        }
        for (name, value) in [
            ("target triple", self.target_triple),
            ("product", self.product),
        ] {
            if value.is_empty()
                || !value
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
            {
                return Err(invalid(format!("`{value}` is not a {name}")));
            }
        }
        Ok(())
    }
}

/// The path at which two listings sorted by path first differ: the object
/// changed in place when the paths agree, else the smaller path, the object
/// only one side lists; the path past the shorter listing when one is a prefix.
fn first_difference(now: &[ObjectWitnessV1], then: &[ObjectWitnessV1]) -> String {
    for (a, b) in now.iter().zip(then) {
        if a != b {
            return if a.path == b.path {
                a.path.clone()
            } else {
                std::cmp::min(&a.path, &b.path).clone()
            };
        }
    }
    now.get(then.len())
        .or_else(|| then.get(now.len()))
        .map(|o| o.path.clone())
        .unwrap_or_default()
}

/// The base manifests (by digest) whose content a run has re-read and digested
/// already; shared by every store the run opens, so the whole-graph export runs
/// once per base per run and the listing alone guards every later acquisition.
pub type ContentVerified = Arc<Mutex<BTreeSet<String>>>;

/// The store, open over its storage adapter.
pub struct FixtureStore {
    location: StoreLocation,
    storage: Arc<dyn StorageAdapter>,
    content_verified: ContentVerified,
    /// The directory of the bases under the root; none where bases lie straight under it.
    bases_dir: Option<&'static str>,
}

impl std::fmt::Debug for FixtureStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FixtureStore")
            .field("location", &self.location)
            .field("bases_dir", &self.bases_dir)
            .finish()
    }
}

/// The entry of one base in one location: its key there and the objects of its entry.
struct BaseEntry {
    key: String,
    format: StorageFormatV1,
    entry: String,
    root_uri: String,
    manifest_uri: String,
    lease_uri: String,
}

impl FixtureStore {
    /// A whole store: bases under `bases/`, clone roots under `clones/`,
    /// records under `records/`, binaries under `builds/`. Its content-verified
    /// set is its own: every base it acquires is digested once by this store.
    pub fn open(text: &str) -> RunnerResult<Self> {
        Self::open_with(text, ContentVerified::default())
    }

    /// The store sharing `content_verified` with the run's other stores: a base
    /// digested by any of them is listed, not re-read, by this one.
    pub fn open_with(text: &str, content_verified: ContentVerified) -> RunnerResult<Self> {
        Self::open_at(text, Some("bases"), content_verified)
    }

    /// A location that holds bases alone, straight under its root (`run
    /// --bases`), sharing `content_verified` as [`Self::open_with`] does.
    pub fn open_bases(text: &str, content_verified: ContentVerified) -> RunnerResult<Self> {
        Self::open_at(text, None, content_verified)
    }

    fn open_at(
        text: &str,
        bases_dir: Option<&'static str>,
        content_verified: ContentVerified,
    ) -> RunnerResult<Self> {
        let location = StoreLocation::parse(text)?;
        let storage = storage_for_uri(&location.uri()).map_err(|e| {
            RunnerError::new(
                "dataset_store_unreachable",
                format!("{}: {e}", location.uri()),
            )
        })?;
        Ok(Self {
            location,
            storage,
            content_verified,
            bases_dir,
        })
    }

    /// The digests of the base manifests this store, or a store sharing its
    /// set, has re-read and digested.
    pub fn content_verified(&self) -> BTreeSet<String> {
        self.content_verified
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub fn location(&self) -> &StoreLocation {
        &self.location
    }

    pub fn uri(&self) -> String {
        self.location.uri()
    }

    pub fn storage(&self) -> &Arc<dyn StorageAdapter> {
        &self.storage
    }

    /// The entry of a base: its key under the storage format it was written in,
    /// so a listing and a lifecycle rule tell formats apart.
    fn entry_uri(&self, key: &str, format: &StorageFormatV1) -> String {
        let format = format!("format-{}", format.internal_schema_version);
        let under: Vec<&str> = self.bases_dir.into_iter().chain([&*format, key]).collect();
        self.location.join(&under)
    }

    fn base_entry(
        &self,
        plan: &DatasetBuildPlan,
        binding: Option<&str>,
    ) -> RunnerResult<BaseEntry> {
        plan.revalidate()
            .map_err(|e| RunnerError::new("invalid_case", e))?;
        let registered = crate::dataset_cache::registered_physical(plan, binding)?;
        let format = StorageFormatV1::current();
        let key = base_key(
            plan,
            &self.location,
            &format,
            registered.as_ref().map(|tree| tree.tree_sha256.as_str()),
        )?;
        let entry = self.entry_uri(&key, &format);
        Ok(BaseEntry {
            root_uri: format!("{entry}/root"),
            manifest_uri: format!("{entry}/{BASE_MANIFEST}"),
            lease_uri: format!("{entry}/{BASE_LEASE}"),
            key,
            format,
            entry,
        })
    }

    /// The base for `plan`: the published one when its manifest is up and the
    /// listing with its version tokens still agrees, and, the first time the
    /// run meets this manifest, the logical digest recomputed from every row
    /// agrees too; else built in place under a lease and published. An entry
    /// with objects and no manifest is refused until it is deleted explicitly;
    /// a held lease is refused as busy.
    pub async fn acquire_base(
        &self,
        plan: &DatasetBuildPlan,
        scratch: &Path,
        binding: Option<&str>,
        no_build: bool,
    ) -> RunnerResult<FrozenBase> {
        if let Some(base) = self.published_base(plan, binding).await? {
            return Ok(base);
        }
        if no_build {
            return Err(RunnerError::new(
                "dataset_store_miss",
                format!(
                    "--no-build requires a published base under {}",
                    self.base_entry(plan, binding)?.entry
                ),
            ));
        }
        self.build_base(plan, scratch, binding).await
    }

    /// The published base for `plan` in this location, verified as
    /// [`Self::acquire_base`] verifies it; none when no manifest is up.
    pub async fn published_base(
        &self,
        plan: &DatasetBuildPlan,
        binding: Option<&str>,
    ) -> RunnerResult<Option<FrozenBase>> {
        let BaseEntry {
            key,
            root_uri,
            manifest_uri,
            ..
        } = self.base_entry(plan, binding)?;
        let Some(text) = self
            .storage
            .read_text_if_exists_bounded(&manifest_uri, MAX_MANIFEST_BYTES)
            .await
            .map_err(|e| storage_error(&manifest_uri, e))?
        else {
            return Ok(None);
        };
        let manifest: BaseManifestV1 =
            serde_json::from_str(&text).map_err(|e| corrupt(format!("{manifest_uri}: {e}")))?;
        if manifest.format_version != 1 || manifest.key != key {
            return Err(corrupt(format!(
                "{manifest_uri} describes key {} under entry {key}",
                manifest.key
            )));
        }
        let base = FrozenBase {
            key,
            root_uri,
            manifest,
            cache_hit: true,
        };
        self.verify_base_once(&base).await?;
        Ok(Some(base))
    }

    /// Build the base for `plan` in this location under a lease and publish
    /// it, with the refusals [`Self::acquire_base`] names.
    pub async fn build_base(
        &self,
        plan: &DatasetBuildPlan,
        scratch: &Path,
        binding: Option<&str>,
    ) -> RunnerResult<FrozenBase> {
        let entry = self.base_entry(plan, binding)?;
        if matches!(plan.dataset, DatasetRecipe::Registered { .. }) && self.location.is_s3() {
            return Err(RunnerError::new(
                "unsupported_runner_axis",
                "a registered dataset is built on a local store only: its bundle is copied into the base root",
            ));
        }
        self.claim_entry(&entry, BASE_MANIFEST).await?;
        let BaseEntry {
            key,
            format,
            root_uri,
            lease_uri,
            ..
        } = &entry;
        let (summary, registered_source_identity) =
            crate::dataset_worker::build_dataset(plan, root_uri, scratch, binding)
                .await
                .map_err(|e| {
                    RunnerError::new(
                        "fixture_build_failed",
                        format!("{e}; {lease_uri} stays until the entry is deleted explicitly"),
                    )
                })?;
        let objects = self.witness(root_uri).await?;
        if objects.is_empty() {
            return Err(corrupt(format!(
                "the base built under {root_uri} lists no object"
            )));
        }
        let manifest = BaseManifestV1 {
            format_version: 1,
            key: key.clone(),
            recipe_sha256: plan.recipe_sha256.clone(),
            engine_digest: GQT_ENGINE_DIGEST.to_owned(),
            needs_indices: plan.needs_indices,
            storage_format: format.clone(),
            summary,
            registered_source_identity,
            objects,
            built_at_unix_ms: unix_time_millis()?,
        };
        self.publish_manifest(&entry, &manifest, "base").await?;
        Ok(FrozenBase {
            key: key.clone(),
            root_uri: root_uri.clone(),
            manifest,
            cache_hit: false,
        })
    }

    /// Takes the build lease of `entry`, whose manifest is `manifest`: refused
    /// as busy while another build holds it, and as unpublished while objects
    /// lie under the entry with no manifest. A local root is created.
    async fn claim_entry(&self, entry: &BaseEntry, manifest: &str) -> RunnerResult<()> {
        let BaseEntry {
            key,
            entry,
            root_uri,
            lease_uri,
            ..
        } = entry;
        if self
            .storage
            .read_text_if_exists_bounded(lease_uri, MAX_LEASE_BYTES)
            .await
            .map_err(|e| storage_error(lease_uri, e))?
            .is_some()
        {
            return Err(RunnerError::new(
                "dataset_store_busy",
                format!("another build holds {lease_uri}"),
            ));
        }
        let present = self.witness(entry).await?;
        if !present.is_empty() {
            return Err(RunnerError::new(
                "dataset_store_unpublished",
                format!(
                    "{} object(s) under {entry} with no {manifest}: an interrupted build; delete the entry explicitly before building again",
                    present.len()
                ),
            ));
        }
        let lease = BaseLeaseV1 {
            format_version: 1,
            key: key.clone(),
            holder_pid: std::process::id(),
            started_unix_ms: unix_time_millis()?,
        };
        let lease_text = serde_json::to_string(&lease).map_err(|e| corrupt(e.to_string()))?;
        if !self
            .storage
            .write_text_if_absent(lease_uri, &lease_text)
            .await
            .map_err(|e| storage_error(lease_uri, e))?
        {
            return Err(RunnerError::new(
                "dataset_store_busy",
                format!("another build took {lease_uri} first"),
            ));
        }
        if let StoreLocation::Local { .. } = self.location {
            std::fs::create_dir_all(root_uri).map_err(|e| io_error(root_uri, e))?;
        }
        Ok(())
    }

    /// Publishes `manifest` at the entry's manifest object and releases the
    /// lease: the one put that freezes the entry.
    async fn publish_manifest<M: Serialize>(
        &self,
        entry: &BaseEntry,
        manifest: &M,
        what: &str,
    ) -> RunnerResult<()> {
        let BaseEntry {
            manifest_uri,
            lease_uri,
            ..
        } = entry;
        let text = serde_json::to_string(manifest).map_err(|e| corrupt(e.to_string()))?;
        if text.len() as u64 > MAX_MANIFEST_BYTES {
            return Err(corrupt(format!(
                "the {what} manifest is {} bytes; the bound is {MAX_MANIFEST_BYTES}",
                text.len()
            )));
        }
        if !self
            .storage
            .write_text_if_absent(manifest_uri, &text)
            .await
            .map_err(|e| storage_error(manifest_uri, e))?
        {
            return Err(corrupt(format!(
                "{manifest_uri} appeared while this process held the lease"
            )));
        }
        self.storage
            .delete(lease_uri)
            .await
            .map_err(|e| storage_error(lease_uri, e))
    }

    /// The entry of the frozen cluster root loaded from `base` under the
    /// cluster declaration `declaration_sha256` names, in this location.
    fn cluster_entry(
        &self,
        base: &FrozenBase,
        declaration_sha256: &str,
    ) -> RunnerResult<BaseEntry> {
        let format = base.manifest.storage_format.clone();
        let key = cluster_key(&base.key, declaration_sha256)?;
        let entry = self.entry_uri(&key, &format);
        Ok(BaseEntry {
            root_uri: format!("{entry}/root"),
            manifest_uri: format!("{entry}/{CLUSTER_MANIFEST}"),
            lease_uri: format!("{entry}/{BASE_LEASE}"),
            key,
            format,
            entry,
        })
    }

    /// The root this location addresses for a server: the local directory
    /// or the `s3://` prefix of `uri`.
    pub fn server_root(&self, uri: &str) -> ServerRoot {
        match self.location {
            StoreLocation::Local { .. } => ServerRoot::Local(PathBuf::from(uri)),
            StoreLocation::S3 { .. } => ServerRoot::S3(uri.to_owned()),
        }
    }

    /// The published frozen cluster root for `base` and the declaration, its
    /// listing verified against the manifest; none when no manifest is up.
    pub async fn published_cluster(
        &self,
        base: &FrozenBase,
        declaration_sha256: &str,
    ) -> RunnerResult<Option<FrozenCluster>> {
        let BaseEntry {
            key,
            root_uri,
            manifest_uri,
            ..
        } = self.cluster_entry(base, declaration_sha256)?;
        let Some(text) = self
            .storage
            .read_text_if_exists_bounded(&manifest_uri, MAX_MANIFEST_BYTES)
            .await
            .map_err(|e| storage_error(&manifest_uri, e))?
        else {
            return Ok(None);
        };
        let manifest: ClusterManifestV1 =
            serde_json::from_str(&text).map_err(|e| corrupt(format!("{manifest_uri}: {e}")))?;
        let base_manifest_sha256 = typed_sha256(&base.manifest)
            .map_err(|e| corrupt(format!("{}: {}", base.root_uri, e.message)))?;
        if manifest.format_version != 1
            || manifest.key != key
            || manifest.base_key != base.key
            || manifest.base_manifest_sha256 != base_manifest_sha256
            || manifest.declaration_sha256 != declaration_sha256
            || manifest.storage_format != base.manifest.storage_format
        {
            return Err(corrupt(format!(
                "{manifest_uri} describes key {} over base {} under declaration {} under entry {key} of base {} under declaration {declaration_sha256}, or another storage format than the base's",
                manifest.key, manifest.base_key, manifest.declaration_sha256, base.key
            )));
        }
        let cluster = FrozenCluster {
            key,
            root_uri,
            manifest,
            cache_hit: true,
        };
        self.verify_cluster_listing(&cluster).await?;
        Ok(Some(cluster))
    }

    /// Builds the frozen cluster root for `base` and the declaration in this
    /// location under a lease and publishes it: `build` applies the cluster,
    /// loads the fixture through the product's server and stops it, on the
    /// empty root it is handed; the listing taken after it is the manifest's.
    pub async fn build_cluster(
        &self,
        base: &FrozenBase,
        declaration_sha256: &str,
        build: impl FnOnce(&ServerRoot) -> RunnerResult<ClusterBuilt>,
    ) -> RunnerResult<FrozenCluster> {
        let entry = self.cluster_entry(base, declaration_sha256)?;
        self.claim_entry(&entry, CLUSTER_MANIFEST).await?;
        let BaseEntry {
            key,
            format,
            root_uri,
            lease_uri,
            ..
        } = &entry;
        let leased = |mut e: RunnerError| {
            e.message.push_str(&format!(
                "; {lease_uri} stays until the entry is deleted explicitly"
            ));
            e
        };
        let built = build(&self.server_root(root_uri)).map_err(leased)?;
        if !valid_digest(&built.builder_product_sha256)
            || !valid_digest(&built.builder_server_sha256)
        {
            return Err(leased(corrupt(format!(
                "the build of {root_uri} names binaries by `{}` and `{}`, not by sha256 digests",
                built.builder_product_sha256, built.builder_server_sha256
            ))));
        }
        let objects = self.witness(root_uri).await?;
        if objects.is_empty() {
            return Err(leased(corrupt(format!(
                "the cluster root built under {root_uri} lists no object"
            ))));
        }
        let manifest = ClusterManifestV1 {
            format_version: 1,
            key: key.clone(),
            base_key: base.key.clone(),
            base_manifest_sha256: typed_sha256(&base.manifest)
                .map_err(|e| corrupt(format!("{}: {}", base.root_uri, e.message)))?,
            declaration_sha256: declaration_sha256.to_owned(),
            storage_format: format.clone(),
            builder_commit: built.builder_commit,
            builder_product_sha256: built.builder_product_sha256,
            builder_server_sha256: built.builder_server_sha256,
            objects,
            built_at_unix_ms: unix_time_millis()?,
        };
        self.publish_manifest(&entry, &manifest, "cluster").await?;
        Ok(FrozenCluster {
            key: key.clone(),
            root_uri: root_uri.clone(),
            manifest,
            cache_hit: false,
        })
    }

    /// The listing of the frozen cluster root against its manifest, as
    /// [`Self::verify_base_listing`] checks a base. Any difference is
    /// corruption, never silently rebuilt.
    pub async fn verify_cluster_listing(&self, cluster: &FrozenCluster) -> RunnerResult<()> {
        let listed = self.witness(&cluster.root_uri).await?;
        if listed != cluster.manifest.objects {
            let differing = first_difference(&listed, &cluster.manifest.objects);
            return Err(corrupt(format!(
                "{} lists {} object(s) against {} in its manifest; first difference at `{differing}`",
                cluster.root_uri,
                listed.len(),
                cluster.manifest.objects.len()
            )));
        }
        Ok(())
    }

    /// The base as it stands against its manifest: the listing with its
    /// version tokens, then the logical digest recomputed from a read-only
    /// open. Any difference is corruption, never silently rebuilt.
    pub async fn verify_base(&self, base: &FrozenBase) -> RunnerResult<()> {
        self.verify_base_listing(base).await?;
        self.verify_base_content(base).await
    }

    /// The listing, then the content digest unless the run's set already holds
    /// this manifest's digest; a digest that passes is recorded, so a base is
    /// digested once per run and listed at every later check.
    pub async fn verify_base_once(&self, base: &FrozenBase) -> RunnerResult<()> {
        self.verify_base_listing(base).await?;
        let manifest_sha256 = typed_sha256(&base.manifest)
            .map_err(|e| corrupt(format!("{}: {}", base.root_uri, e.message)))?;
        let digested = self
            .content_verified
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(&manifest_sha256);
        if !digested {
            self.verify_base_content(base).await?;
            self.content_verified
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(manifest_sha256);
        }
        Ok(())
    }

    /// The listing of the base root against the manifest's objects: path,
    /// size and version token of every object (one LIST of a bucket; on a
    /// local root every object's bytes are read for its token). Any
    /// difference is corruption, never silently rebuilt.
    pub async fn verify_base_listing(&self, base: &FrozenBase) -> RunnerResult<()> {
        let listed = self.witness(&base.root_uri).await?;
        if listed != base.manifest.objects {
            let differing = first_difference(&listed, &base.manifest.objects);
            return Err(corrupt(format!(
                "{} lists {} object(s) against {} in its manifest; first difference at `{differing}`",
                base.root_uri,
                listed.len(),
                base.manifest.objects.len()
            )));
        }
        Ok(())
    }

    /// The logical digest of the base recomputed from a read-only open, every
    /// row of every table read once, against the manifest's summary. Any
    /// difference is corruption, never silently rebuilt.
    pub async fn verify_base_content(&self, base: &FrozenBase) -> RunnerResult<()> {
        let observed = crate::dataset_identity::observe_uri(&base.root_uri)
            .await
            .map_err(|e| corrupt(format!("{}: {e}", base.root_uri)))?;
        let mut expected = base.manifest.summary.clone();
        if base.manifest.registered_source_identity.is_some() {
            expected.logical_content_sha256 = observed.logical_content_sha256.clone();
            expected.algorithm = observed.algorithm.clone();
            if base.manifest.summary.branches != observed.branches {
                return Err(corrupt(format!(
                    "{} reproduces another branch inventory than its manifest",
                    base.root_uri
                )));
            }
        } else if observed.logical_content_sha256 != expected.logical_content_sha256 {
            return Err(corrupt(format!(
                "{} reproduces logical digest {} against {} in its manifest",
                base.root_uri, observed.logical_content_sha256, expected.logical_content_sha256
            )));
        }
        crate::dataset_identity::validate(
            &base.manifest.summary,
            base.manifest.registered_source_identity.as_deref(),
        )
        .map_err(corrupt)?;
        Ok(())
    }

    /// Every object under `uri`, sorted by path, with its version token; empty
    /// when nothing is there. Bounded, and a symlink under a local root refuses.
    pub async fn witness(&self, uri: &str) -> RunnerResult<Vec<ObjectWitnessV1>> {
        let mut objects = match &self.location {
            StoreLocation::Local { .. } => {
                let root = Path::new(uri);
                let mut objects = Vec::new();
                if root.exists() {
                    walk_local(root, root, &mut objects)?;
                }
                objects
            }
            StoreLocation::S3 { bucket, .. } => {
                let client = s3_client(bucket)?;
                let prefix = uri
                    .strip_prefix(&format!("s3://{bucket}/"))
                    .ok_or_else(|| invalid(format!("`{uri}` is outside bucket {bucket}")))?;
                let prefix_path = object_store::path::Path::from(prefix);
                let mut stream = client.list(Some(&prefix_path));
                let mut objects = Vec::new();
                while let Some(meta) = stream.next().await {
                    let meta = meta.map_err(|e| storage_error(uri, e))?;
                    let location = meta.location.as_ref();
                    let path = location
                        .strip_prefix(prefix)
                        .and_then(|rest| rest.strip_prefix('/'))
                        .ok_or_else(|| corrupt(format!("`{location}` listed outside {uri}")))?;
                    let version = meta
                        .e_tag
                        .clone()
                        .ok_or_else(|| corrupt(format!("`{location}` listed without an ETag")))?;
                    objects.push(ObjectWitnessV1 {
                        path: path.to_owned(),
                        bytes: meta.size,
                        version,
                    });
                    if objects.len() > MAX_LISTED_OBJECTS {
                        return Err(corrupt(format!(
                            "{uri} lists more than {MAX_LISTED_OBJECTS} objects"
                        )));
                    }
                }
                objects
            }
        };
        objects.sort();
        Ok(objects)
    }

    /// An empty clone root for one repetition, its emptiness witnessed by a
    /// listing before it is handed out.
    pub async fn empty_clone(&self, run: &str, repetition: u32) -> RunnerResult<CloneRoot> {
        let uri = self
            .empty_root("clones", run, repetition, "clone_root_not_empty")
            .await?;
        Ok(CloneRoot {
            uri,
            run: run.to_owned(),
            repetition,
        })
    }

    /// An empty cluster root for one repetition under `servers/`, its
    /// emptiness witnessed by a listing before it is handed out.
    pub async fn empty_server_root(&self, run: &str, repetition: u32) -> RunnerResult<ServerRoot> {
        let uri = self
            .empty_root("servers", run, repetition, "server_root_not_empty")
            .await?;
        Ok(self.server_root(&uri))
    }

    /// `<store>/<kind>/<run>-<repetition>`, created when the store is local
    /// and refused with `occupied` when a listing finds anything under it.
    async fn empty_root(
        &self,
        kind: &str,
        run: &str,
        repetition: u32,
        occupied: &'static str,
    ) -> RunnerResult<String> {
        if run.is_empty()
            || !run
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return Err(invalid(format!("`{run}` is not a run id")));
        }
        let uri = self
            .location
            .join(&[kind, &format!("{run}-{repetition:08}")]);
        if let StoreLocation::Local { .. } = self.location {
            std::fs::create_dir_all(&uri).map_err(|e| io_error(&uri, e))?;
        }
        let present = self.witness(&uri).await?;
        if !present.is_empty() {
            return Err(RunnerError::new(
                occupied,
                format!(
                    "{} object(s) under {uri} before the repetition",
                    present.len()
                ),
            ));
        }
        Ok(uri)
    }

    /// Deletes everything under `uri` and refuses with `kept` when a listing
    /// still finds an object there.
    async fn delete_root(&self, uri: &str, kept: &'static str) -> RunnerResult<()> {
        self.storage
            .delete_prefix(uri)
            .await
            .map_err(|e| storage_error(uri, e))?;
        let left = self.witness(uri).await?;
        if !left.is_empty() {
            return Err(RunnerError::new(
                kept,
                format!("{} object(s) under {uri} after its deletion", left.len()),
            ));
        }
        Ok(())
    }

    /// The paths under a clone root outside the engine's reserved marker:
    /// empty before the measured step, or the preparation wrote where it must not.
    pub async fn clone_writes_outside_marker(
        &self,
        clone: &CloneRoot,
    ) -> RunnerResult<Vec<String>> {
        Ok(self
            .witness(&clone.uri)
            .await?
            .into_iter()
            .map(|object| object.path)
            .filter(|path| path != CLONE_MARKER && !path.starts_with(&format!("{CLONE_MARKER}/")))
            .collect())
    }

    /// Delete the clone root and witness that nothing is left under it.
    pub async fn delete_clone(&self, clone: &CloneRoot) -> RunnerResult<()> {
        self.delete_root(&clone.uri, "clone_root_not_deleted").await
    }

    /// Delete the cluster root and witness that nothing is left under it.
    pub async fn delete_server_root(&self, root: &ServerRoot) -> RunnerResult<()> {
        self.delete_root(&root.to_string(), "server_root_not_deleted")
            .await
    }

    /// Put one validated record as the immutable object its digest names; a
    /// second put of the same record is refused, not repeated: an existing
    /// object is that record already put, and the conditional put only
    /// settles a race (its lost-answer read-back calls equal bytes applied).
    pub async fn put_record<R: AuthorityRecord>(
        &self,
        record: &R,
    ) -> RunnerResult<StoreRecordReceiptV1> {
        let bytes = canonical_bytes(record)
            .map_err(|e| RunnerError::new("archive_record_invalid", format!("{e:?}")))?;
        let record_sha256 = sha256_bytes(&bytes);
        let uri = self
            .location
            .join(&["records", &format!("{record_sha256}.json")]);
        let text = String::from_utf8(bytes)
            .map_err(|e| RunnerError::new("archive_record_invalid", e.to_string()))?;
        let exists = RunnerError::new(
            "record_exists",
            format!("{uri} already holds this record (an object is named by its bytes)"),
        );
        if self
            .storage
            .exists(&uri)
            .await
            .map_err(|e| storage_error(&uri, e))?
        {
            return Err(exists);
        }
        if !self
            .storage
            .write_text_if_absent(&uri, &text)
            .await
            .map_err(|e| storage_error(&uri, e))?
        {
            return Err(exists);
        }
        Ok(StoreRecordReceiptV1 { record_sha256, uri })
    }

    /// The URIs of every record object, sorted.
    pub async fn list_records(&self) -> RunnerResult<Vec<String>> {
        let records = self.location.join(&["records"]);
        let mut uris = self
            .storage
            .list_dir(&records)
            .await
            .map_err(|e| storage_error(&records, e))?
            .into_iter()
            .filter(|uri| uri.ends_with(".json"))
            .collect::<Vec<_>>();
        uris.sort();
        Ok(uris)
    }

    /// Check the content address before decoding and validating the record.
    pub async fn read_record(&self, uri: &str) -> RunnerResult<AnyRunRecordV1> {
        let named = uri
            .rsplit('/')
            .next()
            .and_then(|name| name.strip_suffix(".json"))
            .filter(|digest| valid_digest(digest))
            .ok_or_else(|| corrupt(format!("`{uri}` is not a record object")))?;
        let bytes = self
            .storage
            .read_bytes_if_exists_bounded(uri, crate::archive::MAX_ARCHIVE_RECORD_BYTES)
            .await
            .map_err(|e| storage_error(uri, e))?
            .ok_or_else(|| corrupt(format!("{uri} disappeared after its listing")))?;
        if sha256_bytes(&bytes) != named {
            return Err(corrupt(format!("{uri} does not hash to its name")));
        }
        crate::gqt_record::parse(&bytes)
            .map_err(|error| RunnerError::new(RECORD_INVALID, format!("{uri}: {error}")))
    }

    fn build_uris(&self, key: BuildKey<'_>) -> (String, String) {
        let product = self
            .location
            .join(&["builds", key.commit, key.target_triple, key.product]);
        (format!("{product}.sha256"), product)
    }

    /// The cached binary of a commit, written to `destination` executable,
    /// or `None` when the store has none or holds its `.sha256` without the
    /// binary yet (a put in flight); a binary whose bytes do not hash to its
    /// `.sha256` is refused.
    pub async fn resolve_build(
        &self,
        key: BuildKey<'_>,
        destination: &Path,
    ) -> RunnerResult<Option<PathBuf>> {
        key.validate()?;
        let (digest_uri, product_uri) = self.build_uris(key);
        let Some(expected) = self
            .storage
            .read_text_if_exists_bounded(&digest_uri, MAX_LEASE_BYTES)
            .await
            .map_err(|e| storage_error(&digest_uri, e))?
        else {
            return Ok(None);
        };
        let expected = expected.trim();
        if !valid_digest(expected) {
            return Err(corrupt(format!("{digest_uri} holds no sha256")));
        }
        let Some(bytes) = self
            .storage
            .read_bytes_if_exists_bounded(&product_uri, MAX_BINARY_BYTES)
            .await
            .map_err(|e| storage_error(&product_uri, e))?
        else {
            return Ok(None);
        };
        if sha256_bytes(&bytes) != expected {
            return Err(corrupt(format!(
                "{product_uri} does not hash to {digest_uri}"
            )));
        }
        write_executable(destination, &bytes)?;
        Ok(Some(destination.to_path_buf()))
    }

    /// Put a binary built from a clean tree at `commit`; a dirty tree's binary
    /// is never cached. The `.sha256` is claimed if-absent first, so of two
    /// concurrent puts one names the product; the other is refused when its
    /// bytes differ, and writes the same bytes when the product is missing
    /// (an if-absent write of equal bytes answers as the writer's own on S3,
    /// so the product's presence, not the claim, says whether it was there).
    /// `Ok(false)` when the store already holds that commit's product.
    pub async fn put_build(
        &self,
        key: BuildKey<'_>,
        binary: &Path,
        clean_tree: bool,
    ) -> RunnerResult<bool> {
        key.validate()?;
        if !clean_tree {
            return Err(RunnerError::new(
                "dirty_tree_not_cached",
                format!(
                    "{} was built from a dirty tree; only a clean tree's binary is cached under {}",
                    binary.display(),
                    key.commit
                ),
            ));
        }
        let bytes =
            std::fs::read(binary).map_err(|e| io_error(&binary.display().to_string(), e))?;
        let digest = sha256_bytes(&bytes);
        let (digest_uri, product_uri) = self.build_uris(key);
        let created = self
            .storage
            .write_text_if_absent(&digest_uri, &digest)
            .await
            .map_err(|e| storage_error(&digest_uri, e))?;
        if !created {
            let existing = self
                .storage
                .read_text_if_exists_bounded(&digest_uri, MAX_LEASE_BYTES)
                .await
                .map_err(|e| storage_error(&digest_uri, e))?
                .unwrap_or_default();
            if existing.trim() != digest {
                return Err(corrupt(format!(
                    "{digest_uri} holds {} for a binary hashing to {digest}",
                    existing.trim()
                )));
            }
        }
        if self
            .storage
            .exists(&product_uri)
            .await
            .map_err(|e| storage_error(&product_uri, e))?
        {
            return Ok(false);
        }
        self.storage
            .write_bytes(&product_uri, &bytes)
            .await
            .map_err(|e| storage_error(&product_uri, e))?;
        Ok(created)
    }
}

/// The places one run addresses. Its clone roots, records and binaries live
/// in the store. A base is looked up in every bases location in the order
/// named, and one that is in none is built in the last. A run that names no
/// bases location keeps its bases in the store too.
#[derive(Debug)]
pub struct RunStores {
    store: FixtureStore,
    bases: Vec<FixtureStore>,
}

impl RunStores {
    /// The store with its bases locations, in order, all sharing
    /// `content_verified`. All are of one kind, local paths or `s3://`
    /// prefixes: a run declares one backend.
    pub fn open(
        store: &str,
        bases: &[String],
        content_verified: ContentVerified,
    ) -> RunnerResult<Self> {
        let s3 = store.starts_with("s3://");
        if let Some(other) = bases.iter().find(|other| other.starts_with("s3://") != s3) {
            return Err(invalid(format!(
                "`{other}` and the store `{store}` are not of one kind: a run's store and its bases locations are all local paths or all s3:// prefixes"
            )));
        }
        Ok(Self {
            store: FixtureStore::open_with(store, content_verified.clone())?,
            bases: bases
                .iter()
                .map(|text| FixtureStore::open_bases(text, content_verified.clone()))
                .collect::<RunnerResult<_>>()?,
        })
    }

    /// The store of the run's clone roots, records and binaries.
    pub fn store(&self) -> &FixtureStore {
        &self.store
    }

    /// Where a base is looked up, in order: the bases locations, else the store.
    pub fn homes(&self) -> Vec<&FixtureStore> {
        if self.bases.is_empty() {
            vec![&self.store]
        } else {
            self.bases.iter().collect()
        }
    }

    /// The base for `plan` from the first location that publishes it, else
    /// built in the last one named, as [`FixtureStore::acquire_base`] builds.
    pub async fn acquire_base(
        &self,
        plan: &DatasetBuildPlan,
        scratch: &Path,
        binding: Option<&str>,
        no_build: bool,
    ) -> RunnerResult<FrozenBase> {
        let homes = self.homes();
        for home in &homes {
            if let Some(base) = home.published_base(plan, binding).await? {
                return Ok(base);
            }
        }
        if no_build {
            let looked: Vec<String> = homes.iter().map(|home| home.uri()).collect();
            return Err(RunnerError::new(
                "dataset_store_miss",
                format!(
                    "--no-build requires a published base; none under {}",
                    looked.join(", ")
                ),
            ));
        }
        self.bases
            .last()
            .unwrap_or(&self.store)
            .build_base(plan, scratch, binding)
            .await
    }

    /// The location `base` lies in: the one its root is under, the deepest
    /// where one location lies inside another.
    pub fn home_of(&self, base: &FrozenBase) -> RunnerResult<&FixtureStore> {
        self.home_of_root(&base.root_uri)
    }

    fn home_of_root(&self, root_uri: &str) -> RunnerResult<&FixtureStore> {
        self.homes()
            .into_iter()
            .filter(|home| root_uri.starts_with(&format!("{}/", home.uri())))
            .max_by_key(|home| home.uri().len())
            .ok_or_else(|| invalid(format!("{root_uri} lies under no location of this run")))
    }

    /// The check after a scenario's last repetition, in the location that
    /// holds `base`, as [`FixtureStore::verify_base_once`] checks it.
    pub async fn verify_base_once(&self, base: &FrozenBase) -> RunnerResult<()> {
        self.home_of(base)?.verify_base_once(base).await
    }

    /// The frozen cluster root for `base` and the declaration from the first
    /// location that publishes it, else built in the last one named, as
    /// [`FixtureStore::build_cluster`] builds; `--no-build` refuses a miss.
    pub async fn acquire_cluster(
        &self,
        base: &FrozenBase,
        declaration_sha256: &str,
        no_build: bool,
        build: impl FnOnce(&ServerRoot) -> RunnerResult<ClusterBuilt>,
    ) -> RunnerResult<FrozenCluster> {
        let homes = self.homes();
        for home in &homes {
            if let Some(cluster) = home.published_cluster(base, declaration_sha256).await? {
                return Ok(cluster);
            }
        }
        if no_build {
            let looked: Vec<String> = homes.iter().map(|home| home.uri()).collect();
            return Err(RunnerError::new(
                "dataset_store_miss",
                format!(
                    "--no-build requires a published frozen cluster root; none under {}",
                    looked.join(", ")
                ),
            ));
        }
        self.bases
            .last()
            .unwrap_or(&self.store)
            .build_cluster(base, declaration_sha256, build)
            .await
    }

    /// The check after a scenario's last repetition, in the location that
    /// holds `cluster`, as [`FixtureStore::verify_cluster_listing`] checks it.
    pub async fn verify_cluster_listing(&self, cluster: &FrozenCluster) -> RunnerResult<()> {
        self.home_of_root(&cluster.root_uri)?
            .verify_cluster_listing(cluster)
            .await
    }
}

fn walk_local(
    root: &Path,
    directory: &Path,
    objects: &mut Vec<ObjectWitnessV1>,
) -> RunnerResult<()> {
    let mut entries = std::fs::read_dir(directory)
        .map_err(|e| io_error(&directory.display().to_string(), e))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| io_error(&directory.display().to_string(), e))?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let path = entry.path();
        let metadata = std::fs::symlink_metadata(&path)
            .map_err(|e| io_error(&path.display().to_string(), e))?;
        if metadata.file_type().is_symlink() {
            return Err(corrupt(format!("{} is a symlink", path.display())));
        }
        if metadata.is_dir() {
            walk_local(root, &path, objects)?;
            continue;
        }
        let bytes = std::fs::read(&path).map_err(|e| io_error(&path.display().to_string(), e))?;
        let relative = path
            .strip_prefix(root)
            .map_err(|e| corrupt(e.to_string()))?
            .components()
            .map(|component| component.as_os_str().to_string_lossy().into_owned())
            .collect::<Vec<_>>()
            .join("/");
        objects.push(ObjectWitnessV1 {
            path: relative,
            bytes: metadata.len(),
            version: sha256_bytes(&bytes),
        });
        if objects.len() > MAX_LISTED_OBJECTS {
            return Err(corrupt(format!(
                "{} lists more than {MAX_LISTED_OBJECTS} objects",
                root.display()
            )));
        }
    }
    Ok(())
}

fn unix_time_millis() -> RunnerResult<u64> {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|e| RunnerError::new("system_clock_invalid", e.to_string()))?;
    u64::try_from(elapsed.as_millis())
        .map_err(|e| RunnerError::new("system_clock_invalid", e.to_string()))
}

fn env_var_truthy(name: &str) -> bool {
    std::env::var(name)
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes"
            )
        })
        .unwrap_or(false)
}

/// The listing client of one bucket from the `AWS_*` environment the engine's
/// own S3 storage reads: the endpoint override, plain HTTP where it asks for it,
/// path-style requests under `AWS_S3_FORCE_PATH_STYLE`.
fn s3_client(bucket: &str) -> RunnerResult<object_store::aws::AmazonS3> {
    let mut builder = object_store::aws::AmazonS3Builder::from_env().with_bucket_name(bucket);
    if let Some(endpoint) = std::env::var("AWS_ENDPOINT_URL_S3")
        .ok()
        .or_else(|| std::env::var("AWS_ENDPOINT_URL").ok())
    {
        builder = builder.with_endpoint(&endpoint);
        if endpoint.starts_with("http://") || env_var_truthy("AWS_ALLOW_HTTP") {
            builder = builder.with_allow_http(true);
        }
    }
    if env_var_truthy("AWS_S3_FORCE_PATH_STYLE") {
        builder = builder.with_virtual_hosted_style_request(false);
    }
    builder
        .build()
        .map_err(|e| RunnerError::new("dataset_store_unreachable", format!("s3://{bucket}: {e}")))
}

fn write_executable(destination: &Path, bytes: &[u8]) -> RunnerResult<()> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o755);
    }
    let mut file = options
        .open(destination)
        .map_err(|e| io_error(&destination.display().to_string(), e))?;
    file.write_all(bytes)
        .and_then(|_| file.sync_all())
        .map_err(|e| io_error(&destination.display().to_string(), e))
}

fn invalid(message: String) -> RunnerError {
    RunnerError::new("invalid_store", message)
}

fn corrupt(message: String) -> RunnerError {
    RunnerError::new("dataset_store_corrupt", message)
}

fn storage_error(uri: &str, error: impl std::fmt::Display) -> RunnerError {
    RunnerError::new("dataset_store_io", format!("{uri}: {error}"))
}

fn io_error(path: &str, error: std::io::Error) -> RunnerError {
    RunnerError::new("dataset_store_io", format!("{path}: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use omnigraph::db::Omnigraph;

    fn tiny_plan() -> DatasetBuildPlan {
        crate::gqt_case::dataset_file(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("../../benchmarks/fixtures/tiny_graph.gqt"),
            None,
            crate::case::Backend::LocalFs {
                filesystem: crate::case::LocalFilesystem::Apfs,
                storage_class: crate::case::LocalStorageClass::NvmeSsd,
            },
            crate::case::ResetMode::Clone,
        )
        .unwrap()
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    #[test]
    fn a_store_location_is_a_path_or_a_bucket_prefix() {
        let directory = tempfile::tempdir().unwrap();
        let local = StoreLocation::parse(directory.path().join("store").to_str().unwrap()).unwrap();
        assert!(matches!(&local, StoreLocation::Local { path } if path.ends_with("store")));
        assert!(directory.path().join("store").is_dir());
        let s3 = StoreLocation::parse("s3://bucket-1/bench/").unwrap();
        assert_eq!(
            s3,
            StoreLocation::S3 {
                bucket: "bucket-1".into(),
                prefix: "bench".into()
            }
        );
        assert_eq!(s3.uri(), "s3://bucket-1/bench");
        assert_eq!(
            StoreLocation::parse("s3://bucket-1").unwrap().uri(),
            "s3://bucket-1"
        );
        let per_machine = StoreLocation::parse("s3://bucket-1/bench-pr/AROA:i-0").unwrap();
        assert_eq!(per_machine.uri(), "s3://bucket-1/bench-pr/AROA:i-0");
        for text in [
            "s3://",
            "s3://Bucket/x",
            "s3://b/a//b",
            "s3://b/a b",
            "s3://b/a#b",
            "s3://b/a?b",
            "s3://b/a%3Ab",
            "gs://bucket/x",
        ] {
            assert_eq!(
                StoreLocation::parse(text).unwrap_err().code,
                "invalid_store",
                "{text}"
            );
        }
    }

    #[test]
    fn the_base_key_names_the_recipe_the_place_and_the_format_never_the_commit() {
        let plan = tiny_plan();
        let here = StoreLocation::S3 {
            bucket: "b".into(),
            prefix: "bench".into(),
        };
        let format = StorageFormatV1::current();
        let key = base_key(&plan, &here, &format, None).unwrap();
        assert_eq!(key, base_key(&plan, &here, &format, None).unwrap());
        let mut other_stamp = format.clone();
        other_stamp.internal_schema_version += 1;
        assert_ne!(key, base_key(&plan, &here, &other_stamp, None).unwrap());
        let mut other_lance = format.clone();
        other_lance.lance_version.push_str("-next");
        assert_ne!(key, base_key(&plan, &here, &other_lance, None).unwrap());
        // A change in what analysis writes, in either measured fingerprint
        // of any profile or in the certificate format, is a new base.
        assert_eq!(format.fts_certificate.profiles.len(), 3);
        for profile in 0..format.fts_certificate.profiles.len() {
            for native in [true, false] {
                let mut other_analysis = format.clone();
                let measured = &mut other_analysis.fts_certificate.profiles[profile];
                if native {
                    measured.native.push_str("-next");
                } else {
                    measured.analyzer.push_str("-next");
                }
                assert_ne!(key, base_key(&plan, &here, &other_analysis, None).unwrap());
            }
        }
        let mut other_certificate = format.clone();
        other_certificate.fts_certificate.format_version += 1;
        assert_ne!(
            key,
            base_key(&plan, &here, &other_certificate, None).unwrap()
        );
        let elsewhere = StoreLocation::S3 {
            bucket: "b".into(),
            prefix: "bench-2".into(),
        };
        assert_ne!(key, base_key(&plan, &elsewhere, &format, None).unwrap());
        assert_ne!(
            key,
            base_key(&plan, &here, &format, Some(&"c".repeat(64))).unwrap()
        );
        assert!(
            !serde_json::to_string(&BaseKeyTerms {
                algorithm: BASE_KEY_ALGORITHM,
                recipe_sha256: &plan.recipe_sha256,
                needs_indices: plan.needs_indices,
                store: &here,
                format: &format,
                registered_tree_sha256: None,
            })
            .unwrap()
            .contains(GQT_ENGINE_DIGEST)
        );
    }

    #[test]
    fn build_keys_are_full_shas_and_plain_names() {
        let sha = "a".repeat(40);
        BuildKey {
            commit: &sha,
            target_triple: "aarch64-apple-darwin",
            product: "omnigraph",
        }
        .validate()
        .unwrap();
        for (commit, triple, product) in [
            ("abc", "aarch64-apple-darwin", "omnigraph"),
            (sha.as_str(), "x86_64/linux", "omnigraph"),
            (sha.as_str(), "aarch64-apple-darwin", "../omnigraph"),
        ] {
            assert_eq!(
                BuildKey {
                    commit,
                    target_triple: triple,
                    product
                }
                .validate()
                .unwrap_err()
                .code,
                "invalid_store"
            );
        }
    }

    /// The store's whole contract over one location, every §Phases step 5 row
    /// in one sequence, the destructive rows (a changed object, a dropped
    /// manifest, a held lease) last.
    fn exercise(location: &str) {
        let runtime = runtime();
        let scratch = tempfile::tempdir().unwrap();
        let store = FixtureStore::open(location).unwrap();
        let plan = tiny_plan();
        let base = runtime
            .block_on(store.acquire_base(&plan, scratch.path(), None, false))
            .unwrap();
        assert!(!base.cache_hit);
        assert!(!base.manifest.objects.is_empty());
        assert_eq!(base.manifest.engine_digest, GQT_ENGINE_DIGEST);
        assert_eq!(base.manifest.storage_format, StorageFormatV1::current());
        let format = &base.manifest.storage_format;
        assert_eq!(
            base.root_uri,
            format!(
                "{}/bases/format-{}/{}/root",
                store.uri(),
                format.internal_schema_version,
                base.key
            ),
            "a base lies under the format it was written in"
        );
        assert!(
            runtime
                .block_on(store.witness(&format!(
                    "{}/{BASE_LEASE}",
                    store.entry_uri(&base.key, format)
                )))
                .unwrap()
                .is_empty(),
            "the lease is gone once the manifest is up"
        );
        let again = runtime
            .block_on(store.acquire_base(&plan, scratch.path(), None, true))
            .unwrap();
        assert!(again.cache_hit);
        assert_eq!(again.manifest, base.manifest);
        assert_eq!(again.root_uri, base.root_uri);
        let digested = store.content_verified();
        assert_eq!(
            digested.len(),
            1,
            "the content was digested once, on the first acquisition of the published manifest"
        );
        let sharing = FixtureStore::open_with(location, store.content_verified.clone()).unwrap();
        assert!(
            runtime
                .block_on(sharing.acquire_base(&plan, scratch.path(), None, true))
                .unwrap()
                .cache_hit
        );
        assert_eq!(
            sharing.content_verified(),
            digested,
            "a store sharing the set lists the base and does not re-read it"
        );
        let apart = FixtureStore::open(location).unwrap();
        runtime
            .block_on(apart.acquire_base(&plan, scratch.path(), None, true))
            .unwrap();
        assert_eq!(
            apart.content_verified(),
            digested,
            "a store with a set of its own digests the same manifest once more"
        );

        let run = "01JRUN";
        for repetition in 1..=10 {
            let clone = runtime
                .block_on(store.empty_clone(run, repetition))
                .unwrap();
            assert!(clone.uri.ends_with(&format!("{run}-{repetition:08}")));
            assert!(
                runtime
                    .block_on(store.witness(&clone.uri))
                    .unwrap()
                    .is_empty()
            );
            runtime.block_on(async {
                let db = Omnigraph::open_clone(&base.root_uri, &clone.uri)
                    .await
                    .unwrap();
                db.branch_create(&format!("rep-{repetition}"))
                    .await
                    .unwrap();
                assert!(db.branch_list().await.unwrap().len() >= 2);
            });
            assert!(
                !runtime
                    .block_on(store.witness(&clone.uri))
                    .unwrap()
                    .is_empty(),
                "the write landed under the clone"
            );
            assert_eq!(
                runtime
                    .block_on(store.empty_clone(run, repetition))
                    .unwrap_err()
                    .code,
                "clone_root_not_empty"
            );
            runtime.block_on(store.delete_clone(&clone)).unwrap();
            assert!(
                runtime
                    .block_on(store.witness(&clone.uri))
                    .unwrap()
                    .is_empty()
            );
        }
        let root = runtime.block_on(store.empty_server_root(run, 1)).unwrap();
        let root_uri = root.to_string();
        assert!(root_uri.ends_with(&format!("servers/{run}-00000001")));
        assert_eq!(
            matches!(root, ServerRoot::S3(_)),
            store.location().is_s3(),
            "a cluster root is of the store's kind"
        );
        runtime
            .block_on(
                store
                    .storage
                    .write_text(&format!("{root_uri}/state.json"), "{}"),
            )
            .unwrap();
        assert_eq!(
            runtime
                .block_on(store.empty_server_root(run, 1))
                .unwrap_err()
                .code,
            "server_root_not_empty"
        );
        runtime.block_on(store.delete_server_root(&root)).unwrap();
        assert!(
            runtime
                .block_on(store.witness(&root_uri))
                .unwrap()
                .is_empty()
        );
        runtime.block_on(store.verify_base(&base)).unwrap();
        let after = runtime
            .block_on(store.acquire_base(&plan, scratch.path(), None, true))
            .unwrap();
        assert_eq!(after.manifest.objects, base.manifest.objects);
        assert_eq!(
            runtime
                .block_on(crate::dataset_identity::observe_uri(&base.root_uri))
                .unwrap()
                .branches
                .iter()
                .map(|branch| branch.name.as_str())
                .collect::<Vec<_>>(),
            base.manifest
                .summary
                .branches
                .iter()
                .map(|branch| branch.name.as_str())
                .collect::<Vec<_>>(),
            "no repetition's branch reached the base"
        );

        let entry = store.entry_uri(&base.key, format);
        let manifest_uri = format!("{entry}/{BASE_MANIFEST}");
        let mut other_harness = base.manifest.clone();
        other_harness.engine_digest = "b".repeat(64);
        runtime
            .block_on(store.storage.write_text(
                &manifest_uri,
                &serde_json::to_string(&other_harness).unwrap(),
            ))
            .unwrap();
        let built_elsewhere = runtime
            .block_on(store.acquire_base(&plan, scratch.path(), None, true))
            .unwrap();
        assert!(
            built_elsewhere.cache_hit,
            "the harness build is recorded, not keyed"
        );
        assert_eq!(built_elsewhere.manifest.engine_digest, "b".repeat(64));
        assert_eq!(
            store.content_verified().len(),
            2,
            "another manifest of the base is digested once too"
        );

        let record = runtime.block_on(crate::gqt_tests::authority_fixture());
        let receipt = runtime.block_on(store.put_record(&record)).unwrap();
        assert!(
            receipt
                .uri
                .ends_with(&format!("{}.json", receipt.record_sha256))
        );
        assert_eq!(
            runtime
                .block_on(store.put_record(&record))
                .unwrap_err()
                .code,
            "record_exists"
        );
        let listed = runtime.block_on(store.list_records()).unwrap();
        assert_eq!(listed.len(), 1);
        let read = runtime.block_on(store.read_record(&listed[0])).unwrap();
        assert_eq!(read.record(), &record);
        assert_eq!(
            sha256_bytes(&canonical_bytes(&read).unwrap()),
            receipt.record_sha256
        );

        let binary = scratch.path().join("omnigraph");
        std::fs::write(&binary, b"#!/bin/sh\nexit 0\n").unwrap();
        let key = BuildKey {
            commit: &"f".repeat(40),
            target_triple: "aarch64-apple-darwin",
            product: "omnigraph",
        };
        let resolved = scratch.path().join("resolved");
        assert_eq!(
            runtime
                .block_on(store.put_build(key, &binary, false))
                .unwrap_err()
                .code,
            "dirty_tree_not_cached"
        );
        assert_eq!(
            runtime
                .block_on(store.resolve_build(key, &resolved))
                .unwrap(),
            None
        );
        assert!(
            runtime
                .block_on(store.put_build(key, &binary, true))
                .unwrap()
        );
        assert!(
            !runtime
                .block_on(store.put_build(key, &binary, true))
                .unwrap()
        );
        assert_eq!(
            runtime
                .block_on(store.resolve_build(key, &resolved))
                .unwrap(),
            Some(resolved.clone())
        );
        assert_eq!(std::fs::read(&resolved).unwrap(), b"#!/bin/sh\nexit 0\n");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&resolved).unwrap().permissions().mode() & 0o111,
                0o111
            );
        }

        let changed = &base.manifest.objects[0];
        runtime
            .block_on(store.storage.write_bytes(
                &format!("{}/{}", base.root_uri, changed.path),
                b"not the base",
            ))
            .unwrap();
        let refused = runtime
            .block_on(store.acquire_base(&plan, scratch.path(), None, true))
            .unwrap_err();
        assert_eq!(refused.code, "dataset_store_corrupt", "{}", refused.message);
        assert!(
            refused.message.contains(&changed.path),
            "{}",
            refused.message
        );

        runtime
            .block_on(store.storage.delete(&manifest_uri))
            .unwrap();
        let unpublished = runtime
            .block_on(store.acquire_base(&plan, scratch.path(), None, false))
            .unwrap_err();
        assert_eq!(
            unpublished.code, "dataset_store_unpublished",
            "{}",
            unpublished.message
        );
        assert_eq!(
            runtime
                .block_on(store.acquire_base(&plan, scratch.path(), None, true))
                .unwrap_err()
                .code,
            "dataset_store_miss"
        );
        runtime
            .block_on(store.storage.delete_prefix(&entry))
            .unwrap();
        runtime
            .block_on(
                store
                    .storage
                    .write_text(&format!("{entry}/{BASE_LEASE}"), "{\"held\":true}"),
            )
            .unwrap();
        assert_eq!(
            runtime
                .block_on(store.acquire_base(&plan, scratch.path(), None, false))
                .unwrap_err()
                .code,
            "dataset_store_busy"
        );
    }

    /// The check after a scenario's last repetition (`verify_base_once`): the
    /// base the scenario built is digested there, once; a later check lists
    /// and refuses a stray object by name.
    #[test]
    fn the_check_after_a_scenario_digests_a_built_base_once_and_lists_the_rest() {
        let runtime = runtime();
        let directory = tempfile::tempdir().unwrap();
        let scratch = tempfile::tempdir().unwrap();
        let store = FixtureStore::open(directory.path().to_str().unwrap()).unwrap();
        let plan = tiny_plan();
        let built = runtime
            .block_on(store.acquire_base(&plan, scratch.path(), None, false))
            .unwrap();
        assert!(!built.cache_hit);
        assert!(
            store.content_verified().is_empty(),
            "the build verifies nothing"
        );
        runtime.block_on(store.verify_base_once(&built)).unwrap();
        assert_eq!(
            store.content_verified().len(),
            1,
            "the check after the scenario that built the base digests it"
        );
        runtime.block_on(store.verify_base_once(&built)).unwrap();
        assert_eq!(
            store.content_verified().len(),
            1,
            "and lists it the next time"
        );
        runtime
            .block_on(store.storage.write_bytes(
                &format!("{}/stray-repetition-write.bin", built.root_uri),
                b"written by a repetition",
            ))
            .unwrap();
        let refused = runtime
            .block_on(store.verify_base_once(&built))
            .unwrap_err();
        assert_eq!(refused.code, "dataset_store_corrupt", "{}", refused.message);
        assert!(
            refused.message.contains("`stray-repetition-write.bin`"),
            "{}",
            refused.message
        );
    }

    /// A republished manifest is another digest and is digested again; a
    /// digest that fails is not recorded; a missing object is named itself.
    #[test]
    fn a_rewritten_manifest_is_digested_again_and_a_refused_digest_is_not_recorded() {
        let runtime = runtime();
        let directory = tempfile::tempdir().unwrap();
        let scratch = tempfile::tempdir().unwrap();
        let store = FixtureStore::open(directory.path().to_str().unwrap()).unwrap();
        let plan = tiny_plan();
        let base = runtime
            .block_on(store.acquire_base(&plan, scratch.path(), None, false))
            .unwrap();
        assert!(base.manifest.registered_source_identity.is_none());
        runtime
            .block_on(store.acquire_base(&plan, scratch.path(), None, true))
            .unwrap();
        let held = store.content_verified();
        assert_eq!(held.len(), 1);
        let manifest_uri = format!(
            "{}/{BASE_MANIFEST}",
            store.entry_uri(&base.key, &base.manifest.storage_format)
        );
        let published = serde_json::to_string(&base.manifest).unwrap();
        let mut lying = base.manifest.clone();
        lying.summary.logical_content_sha256 = "0".repeat(64);
        runtime
            .block_on(
                store
                    .storage
                    .write_text(&manifest_uri, &serde_json::to_string(&lying).unwrap()),
            )
            .unwrap();
        let refused = runtime
            .block_on(store.acquire_base(&plan, scratch.path(), None, true))
            .unwrap_err();
        assert_eq!(refused.code, "dataset_store_corrupt", "{}", refused.message);
        assert!(
            refused.message.contains("reproduces logical digest"),
            "{}",
            refused.message
        );
        assert_eq!(
            store.content_verified(),
            held,
            "a refused digest is not recorded"
        );
        runtime
            .block_on(store.storage.write_text(&manifest_uri, &published))
            .unwrap();
        let objects = &base.manifest.objects;
        let missing = objects[objects.len() / 2].path.clone();
        std::fs::remove_file(std::path::Path::new(&base.root_uri).join(&missing)).unwrap();
        let error = runtime
            .block_on(store.verify_base_listing(&base))
            .unwrap_err();
        assert_eq!(error.code, "dataset_store_corrupt");
        assert!(
            error.message.contains(&format!("`{missing}`")),
            "the missing object is named, not its neighbour: {}",
            error.message
        );
    }

    #[test]
    fn a_local_store_keeps_bases_clones_records_and_builds() {
        let directory = tempfile::tempdir().unwrap();
        exercise(directory.path().join("store").to_str().unwrap());
    }

    /// A run that names where its bases live, over locations under `root`: a
    /// base is built in the one named, found there from another store, and
    /// built in the last location named when it is in none.
    fn exercise_locations(root: &str) {
        let runtime = runtime();
        let scratch = tempfile::tempdir().unwrap();
        let plan = tiny_plan();
        let at = |name: &str| format!("{root}/{name}");
        let nothing_under = |store: &FixtureStore, uri: String| {
            assert!(
                runtime.block_on(store.witness(&uri)).unwrap().is_empty(),
                "{uri}"
            );
        };

        let first =
            RunStores::open(&at("store-a"), &[at("shared")], ContentVerified::default()).unwrap();
        let base = runtime
            .block_on(first.acquire_base(&plan, scratch.path(), None, false))
            .unwrap();
        let shared = first.home_of(&base).unwrap();
        assert!(!base.cache_hit);
        assert_eq!(
            shared.uri(),
            FixtureStore::open(&at("shared")).unwrap().uri()
        );
        assert_eq!(
            base.root_uri,
            format!(
                "{}/format-{}/{}/root",
                shared.uri(),
                base.manifest.storage_format.internal_schema_version,
                base.key
            ),
            "a bases location holds bases alone, straight under its root"
        );
        let store_a = first.store();
        let clone = runtime.block_on(store_a.empty_clone("01JRUN", 1)).unwrap();
        assert_eq!(
            clone.uri,
            format!("{}/clones/01JRUN-00000001", store_a.uri()),
            "the store keeps the clone roots of a base that lies elsewhere"
        );
        runtime.block_on(async {
            let db = Omnigraph::open_clone(&base.root_uri, &clone.uri)
                .await
                .unwrap();
            db.branch_create("rep").await.unwrap();
        });
        assert!(
            !runtime
                .block_on(store_a.witness(&clone.uri))
                .unwrap()
                .is_empty(),
            "the write landed under the clone, in the store"
        );
        runtime.block_on(store_a.delete_clone(&clone)).unwrap();
        runtime.block_on(first.verify_base_once(&base)).unwrap();
        assert_eq!(
            store_a.content_verified().len(),
            1,
            "the run's locations share one set: the store holds the digest taken in the bases location"
        );
        nothing_under(store_a, format!("{}/bases", store_a.uri()));

        let second = RunStores::open(
            &at("store-b"),
            &[at("shared"), at("own")],
            ContentVerified::default(),
        )
        .unwrap();
        let found = runtime
            .block_on(second.acquire_base(&plan, scratch.path(), None, true))
            .unwrap();
        assert!(
            found.cache_hit,
            "a run of another store finds the shared base"
        );
        assert_eq!(
            (&found.root_uri, &found.key, &found.manifest),
            (&base.root_uri, &base.key, &base.manifest)
        );
        let own = second.homes()[1];
        nothing_under(own, own.uri());

        let third = RunStores::open(
            &at("store-b"),
            &[at("empty"), at("own")],
            ContentVerified::default(),
        )
        .unwrap();
        assert_eq!(
            runtime
                .block_on(third.acquire_base(&plan, scratch.path(), None, true))
                .unwrap_err()
                .code,
            "dataset_store_miss"
        );
        let built = runtime
            .block_on(third.acquire_base(&plan, scratch.path(), None, false))
            .unwrap();
        assert!(!built.cache_hit);
        assert!(
            built
                .root_uri
                .starts_with(&format!("{}/format-", third.homes()[1].uri())),
            "a base in no location is built in the last one named: {}",
            built.root_uri
        );
        assert_ne!(
            built.key, base.key,
            "the key names the location a base lies in"
        );
        nothing_under(third.homes()[0], third.homes()[0].uri());
        assert!(
            runtime
                .block_on(third.acquire_base(&plan, scratch.path(), None, true))
                .unwrap()
                .cache_hit
        );
    }

    #[test]
    fn a_run_looks_its_base_up_in_each_bases_location_and_builds_it_in_the_last() {
        let directory = tempfile::tempdir().unwrap();
        exercise_locations(directory.path().to_str().unwrap());
    }

    /// The frozen cluster root beside its base: built once by the run's
    /// closure, found by the next run and listed, keyed by the base and the
    /// declaration, refused on a stray object, built in the last location.
    #[test]
    fn a_frozen_cluster_root_is_built_once_beside_its_base_and_listed_on_every_later_run() {
        let runtime = runtime();
        let directory = tempfile::tempdir().unwrap();
        let scratch = tempfile::tempdir().unwrap();
        let root = directory.path().to_str().unwrap();
        let at = |name: &str| format!("{root}/{name}");
        let stores = RunStores::open(&at("store"), &[], ContentVerified::default()).unwrap();
        let base = runtime
            .block_on(stores.acquire_base(&tiny_plan(), scratch.path(), None, false))
            .unwrap();
        let declaration = "a".repeat(64);
        let built_by = |commit: &'static str| {
            move |root: &ServerRoot| {
                let ServerRoot::Local(path) = root else {
                    panic!("a local store hands a local root");
                };
                std::fs::create_dir_all(path.join("__cluster")).unwrap();
                std::fs::write(path.join("__cluster/state.json"), commit).unwrap();
                Ok(ClusterBuilt {
                    builder_commit: Some(commit.to_string()),
                    builder_product_sha256: "b".repeat(64),
                    builder_server_sha256: "c".repeat(64),
                })
            }
        };
        let refused = runtime
            .block_on(stores.acquire_cluster(&base, &declaration, true, built_by("none")))
            .unwrap_err();
        assert_eq!(refused.code, "dataset_store_miss", "{}", refused.message);
        let unbuilt = runtime
            .block_on(
                stores.acquire_cluster(&base, &"9".repeat(64), false, |_: &ServerRoot| {
                    Ok(ClusterBuilt {
                        builder_commit: None,
                        builder_product_sha256: "b".repeat(64),
                        builder_server_sha256: "c".repeat(64),
                    })
                }),
            )
            .unwrap_err();
        assert_eq!(unbuilt.code, "dataset_store_corrupt", "{}", unbuilt.message);
        assert!(
            unbuilt.message.contains(BASE_LEASE),
            "a build that left no object names the lease it leaves behind: {}",
            unbuilt.message
        );
        let undigested = runtime
            .block_on(
                stores.acquire_cluster(&base, &"8".repeat(64), false, |root: &ServerRoot| {
                    let ServerRoot::Local(path) = root else {
                        panic!("a local store hands a local root");
                    };
                    std::fs::create_dir_all(path.join("__cluster")).unwrap();
                    std::fs::write(path.join("__cluster/state.json"), "x").unwrap();
                    Ok(ClusterBuilt {
                        builder_commit: None,
                        builder_product_sha256: "not-a-digest".to_owned(),
                        builder_server_sha256: String::new(),
                    })
                }),
            )
            .unwrap_err();
        assert_eq!(
            undigested.code, "dataset_store_corrupt",
            "{}",
            undigested.message
        );
        let built = runtime
            .block_on(stores.acquire_cluster(&base, &declaration, false, built_by("first")))
            .unwrap();
        assert!(!built.cache_hit);
        assert_eq!(built.key, cluster_key(&base.key, &declaration).unwrap());
        assert_eq!(
            built.root_uri,
            format!(
                "{}/bases/format-{}/{}/root",
                stores.store().uri(),
                base.manifest.storage_format.internal_schema_version,
                built.key
            ),
            "a frozen cluster root lies where a base lies, under its own key"
        );
        assert_eq!(built.manifest.base_key, base.key);
        assert_eq!(built.manifest.builder_commit.as_deref(), Some("first"));
        assert_eq!(
            built.manifest.objects.len(),
            1,
            "{:?}",
            built.manifest.objects
        );
        let found = runtime
            .block_on(stores.acquire_cluster(&base, &declaration, true, built_by("second")))
            .unwrap();
        assert!(found.cache_hit, "the next run finds the published root");
        assert_eq!(found.manifest, built.manifest, "and builds nothing");
        let reopened = RunStores::open(&at("store"), &[], ContentVerified::default()).unwrap();
        let base_again = runtime
            .block_on(reopened.acquire_base(&tiny_plan(), scratch.path(), None, true))
            .unwrap();
        let found_again = runtime
            .block_on(reopened.acquire_cluster(&base_again, &declaration, true, built_by("later")))
            .unwrap();
        assert!(
            found_again.cache_hit && found_again.manifest == built.manifest,
            "a fresh process reading the base manifest back from disk finds the root"
        );
        let manifest_uri = format!(
            "{}/{CLUSTER_MANIFEST}",
            built.root_uri.strip_suffix("/root").unwrap()
        );
        let mut rewritten: ClusterManifestV1 =
            serde_json::from_str(&std::fs::read_to_string(&manifest_uri).unwrap()).unwrap();
        rewritten.declaration_sha256 = "7".repeat(64);
        std::fs::write(&manifest_uri, serde_json::to_string(&rewritten).unwrap()).unwrap();
        let refused = runtime
            .block_on(stores.acquire_cluster(&base, &declaration, true, built_by("none")))
            .unwrap_err();
        assert_eq!(
            refused.code, "dataset_store_corrupt",
            "a manifest naming another declaration than the one it is looked up by: {}",
            refused.message
        );
        std::fs::write(
            &manifest_uri,
            serde_json::to_string(&built.manifest).unwrap(),
        )
        .unwrap();
        runtime
            .block_on(stores.verify_cluster_listing(&built))
            .unwrap();
        std::fs::write(format!("{}/__cluster/state.json", built.root_uri), "fixed").unwrap();
        let refused = runtime
            .block_on(stores.verify_cluster_listing(&built))
            .unwrap_err();
        assert!(
            refused.code == "dataset_store_corrupt"
                && refused.message.contains("__cluster/state.json"),
            "a same-size rewrite inside the frozen root is caught by its content token: {}",
            refused.message
        );
        std::fs::write(format!("{}/__cluster/state.json", built.root_uri), "first").unwrap();
        let other = runtime
            .block_on(stores.acquire_cluster(&base, &"d".repeat(64), false, built_by("other")))
            .unwrap();
        assert_ne!(
            other.key, built.key,
            "another declaration, another frozen cluster root"
        );
        runtime
            .block_on(
                stores
                    .store()
                    .storage
                    .write_bytes(&format!("{}/__cluster/lock.json", built.root_uri), b"{}"),
            )
            .unwrap();
        let refused = runtime
            .block_on(stores.acquire_cluster(&base, &declaration, true, built_by("third")))
            .unwrap_err();
        assert_eq!(refused.code, "dataset_store_corrupt", "{}", refused.message);
        assert!(
            refused.message.contains("`__cluster/lock.json`"),
            "{}",
            refused.message
        );

        let shared = RunStores::open(
            &at("store-b"),
            &[at("store/bases"), at("own")],
            ContentVerified::default(),
        )
        .unwrap();
        let base_elsewhere = runtime
            .block_on(shared.acquire_base(&tiny_plan(), scratch.path(), None, false))
            .unwrap();
        let built_elsewhere = runtime
            .block_on(shared.acquire_cluster(
                &base_elsewhere,
                &"e".repeat(64),
                false,
                built_by("elsewhere"),
            ))
            .unwrap();
        assert!(
            built_elsewhere
                .root_uri
                .starts_with(&format!("{}/format-", shared.homes()[1].uri())),
            "a frozen cluster root in no location is built in the last one named: {}",
            built_elsewhere.root_uri
        );
        runtime
            .block_on(shared.verify_cluster_listing(&built_elsewhere))
            .unwrap();
    }

    #[test]
    fn the_locations_of_a_run_are_all_local_or_all_s3() {
        let directory = tempfile::tempdir().unwrap();
        let local = |name: &str| directory.path().join(name).to_str().unwrap().to_owned();
        for (store, bases) in [
            (local("store"), vec!["s3://bucket-1/fixtures".to_owned()]),
            ("s3://bucket-1/store".to_owned(), vec![local("bases")]),
        ] {
            let refused = RunStores::open(&store, &bases, ContentVerified::default()).unwrap_err();
            assert_eq!(refused.code, "invalid_store", "{}", refused.message);
        }
        for name in ["store", "bases"] {
            assert!(
                !directory.path().join(name).exists(),
                "a refused run opens nothing: `{name}` was created"
            );
        }
    }

    #[test]
    fn rustfs_integration_a_bucket_store_keeps_bases_clones_records_and_builds() {
        let Ok(bucket) = std::env::var("OMNIGRAPH_S3_TEST_BUCKET") else {
            eprintln!("skipping s3 store: OMNIGRAPH_S3_TEST_BUCKET is not set");
            return;
        };
        let prefix = std::env::var("OMNIGRAPH_S3_TEST_PREFIX")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| "omnigraph-itests".to_string());
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let location = format!("s3://{bucket}/{prefix}/bench-store/AROA:i-{unique}");
        exercise(&location);
        let locations = format!("s3://{bucket}/{prefix}/bench-locations/AROA:i-{unique}");
        exercise_locations(&locations);
        runtime().block_on(async {
            for root in [&location, &locations] {
                storage_for_uri(root)
                    .unwrap()
                    .delete_prefix(root)
                    .await
                    .unwrap();
            }
        });
    }
}

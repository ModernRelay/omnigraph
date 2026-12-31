use std::collections::HashMap;
use std::sync::Arc;

use lance::Dataset;
use lance::dataset::transaction::Transaction;
use lance_namespace::Error as LanceNamespaceError;
use lance_namespace::models::CreateTableVersionRequest;
#[cfg(any(test, feature = "test-util"))]
use lance_namespace::models::TableVersion;
use serde::{Deserialize, Serialize};

use crate::error::{OmniError, Result};
use crate::staging::{is_detached_version, required_transaction};
use crate::storage::{StorageKind, join_uri, storage_kind_for_uri};

pub const OMNIGRAPH_ROW_COUNT_KEY: &str = "omnigraph.row_count";
const OMNIGRAPH_TABLE_BRANCH_KEY: &str = "omnigraph.table_branch";
const OMNIGRAPH_TABLE_FORK_OWNER_KEY: &str = "omnigraph.table_fork_owner";
/// A detached pin records both the physical version and its transaction.
const OMNIGRAPH_STAGED_VERSION_KEY: &str = "omnigraph.staged_version";
const OMNIGRAPH_TRANSACTION_UUID_KEY: &str = "omnigraph.transaction_uuid";
/// Writers carry forward the last linear version of the table.
const OMNIGRAPH_LAST_LINEAR_VERSION_KEY: &str = "omnigraph.last_linear_version";

/// Microseconds since the UNIX epoch — the `created_at` stamp threaded through
/// every graph-lineage / commit-graph row. One canonical
/// helper so the clock-error mapping (variant + message) cannot drift across
/// the call sites that record those timestamps.
pub fn now_micros() -> Result<i64> {
    let duration = crate::dst_clock::system_time_now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|e| OmniError::manifest(format!("system clock before UNIX_EPOCH: {e}")))?;
    Ok(duration.as_micros() as i64)
}

pub fn table_id_to_key(request_id: Option<&Vec<String>>) -> lance_namespace::Result<String> {
    match request_id {
        Some(request_id) if request_id.len() == 1 && !request_id[0].is_empty() => {
            Ok(request_id[0].clone())
        }
        Some(request_id) => Err(LanceNamespaceError::invalid_input(format!(
            "expected single table id component, got {:?}",
            request_id
        ))),
        None => Err(LanceNamespaceError::invalid_input("table id is required")),
    }
}

pub fn namespace_version_metadata(
    row_count: u64,
    table_branch: Option<&str>,
) -> HashMap<String, String> {
    let mut metadata =
        HashMap::from([(OMNIGRAPH_ROW_COUNT_KEY.to_string(), row_count.to_string())]);
    if let Some(table_branch) = table_branch {
        metadata.insert(
            OMNIGRAPH_TABLE_BRANCH_KEY.to_string(),
            table_branch.to_string(),
        );
    }
    metadata
}

pub fn parse_namespace_version_request(
    request: &CreateTableVersionRequest,
) -> lance_namespace::Result<(String, u64, u64, Option<String>, TableVersionMetadata)> {
    let table_key = table_id_to_key(request.id.as_ref())?;
    let version = u64::try_from(request.version)
        .map_err(|_| LanceNamespaceError::invalid_input("table version must be non-negative"))?;
    let metadata = request.metadata.as_ref().ok_or_else(|| {
        LanceNamespaceError::invalid_input("version metadata is required for Omnigraph rows")
    })?;
    let row_count = metadata
        .get(OMNIGRAPH_ROW_COUNT_KEY)
        .ok_or_else(|| {
            LanceNamespaceError::invalid_input("missing omnigraph.row_count in metadata")
        })?
        .parse::<u64>()
        .map_err(|e| {
            LanceNamespaceError::invalid_input(format!("invalid omnigraph.row_count value: {}", e))
        })?;
    let table_branch = metadata.get(OMNIGRAPH_TABLE_BRANCH_KEY).cloned();
    let optional_version = |key: &str| {
        metadata
            .get(key)
            .map(|value| {
                value.parse::<u64>().map_err(|error| {
                    LanceNamespaceError::invalid_input(format!("invalid {key} value: {error}"))
                })
            })
            .transpose()
    };
    let version_metadata = TableVersionMetadata {
        manifest_path: request.manifest_path.clone(),
        manifest_size: request.manifest_size.map(|size| size as u64),
        e_tag: request.e_tag.clone(),
        naming_scheme: request.naming_scheme.clone(),
        table_fork_owner: metadata.get(OMNIGRAPH_TABLE_FORK_OWNER_KEY).cloned(),
        staged_version: optional_version(OMNIGRAPH_STAGED_VERSION_KEY)?,
        transaction_uuid: metadata.get(OMNIGRAPH_TRANSACTION_UUID_KEY).cloned(),
        last_linear_version: optional_version(OMNIGRAPH_LAST_LINEAR_VERSION_KEY)?,
    };

    Ok((
        table_key,
        version,
        row_count,
        table_branch,
        version_metadata,
    ))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableVersionMetadata {
    manifest_path: String,
    manifest_size: Option<u64>,
    e_tag: Option<String>,
    naming_scheme: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    table_fork_owner: Option<String>,
    /// ADR 0067: the detached Lance version this pin was staged
    /// as before publication. `None` on a linear pin.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    staged_version: Option<u64>,
    /// UUID of the transaction that staged the detached version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    transaction_uuid: Option<String>,
    /// The table's last linear version. Graph creation records version 1
    /// and subsequent detached publications carry the same witness.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_linear_version: Option<u64>,
}

/// The full record lives only through the open and any immediate
/// planning. A held handle keeps just the evidence for future pin checks.
pub struct OpenedPin {
    pin: PinnedDataset,
    record: Option<Transaction>,
}

impl OpenedPin {
    pub(crate) async fn read(dataset: Dataset) -> Result<Self> {
        let version = dataset.version_id();
        let record = if is_detached_version(version) {
            let record = dataset
                .read_transaction()
                .await
                .map_err(OmniError::storage)?;
            required_transaction(version, record.as_ref())?;
            record
        } else {
            None
        };
        let pin = PinnedDataset {
            dataset,
            transaction_uuid: record.as_ref().map(|tx| Arc::from(tx.uuid.as_str())),
        };
        Ok(Self { pin, record })
    }

    pub fn pin(&self) -> &PinnedDataset {
        &self.pin
    }

    pub fn into_pin(self) -> PinnedDataset {
        self.pin
    }

    pub fn transaction(&self) -> Option<&Transaction> {
        self.record.as_ref()
    }
}

/// An immutable physical version and its detached transaction identity.
#[derive(Debug, Clone)]
pub struct PinnedDataset {
    dataset: Dataset,
    transaction_uuid: Option<Arc<str>>,
}

impl PinnedDataset {
    pub(crate) fn committed(dataset: Dataset, uuid: &str) -> Self {
        Self {
            dataset,
            transaction_uuid: Some(Arc::from(uuid)),
        }
    }

    pub fn dataset(&self) -> &Dataset {
        &self.dataset
    }

    pub fn into_dataset(self) -> Dataset {
        self.dataset
    }
}

impl TableVersionMetadata {
    /// Conservative owned-string allocation of a clone; shared state is excluded.
    pub fn clone_allocation_bytes(&self) -> usize {
        [
            Some(self.manifest_path.as_str()),
            self.e_tag.as_deref(),
            self.naming_scheme.as_deref(),
            self.table_fork_owner.as_deref(),
            self.transaction_uuid.as_deref(),
        ]
        .into_iter()
        .flatten()
        .fold(0usize, |bytes, value| {
            bytes.saturating_add(value.len().saturating_mul(2).saturating_add(32))
        })
    }

    pub fn from_dataset(root_uri: &str, table_path: &str, dataset: &Dataset) -> Result<Self> {
        Ok(Self {
            manifest_path: full_manifest_object_store_path(
                root_uri,
                table_path,
                dataset.manifest_location().path.as_ref(),
            )?,
            manifest_size: dataset.manifest_location().size,
            e_tag: dataset.manifest_location().e_tag.clone(),
            naming_scheme: Some(format!("{:?}", dataset.manifest_location().naming_scheme)),
            table_fork_owner: None,
            staged_version: None,
            transaction_uuid: None,
            last_linear_version: None,
        })
    }

    pub fn staged_version(&self) -> Option<u64> {
        self.staged_version
    }

    pub fn last_linear_version(&self) -> Option<u64> {
        self.last_linear_version
    }

    /// Carry the base row's last linear version onto a rebuilt row.
    pub fn with_last_linear_version(mut self, version: Option<u64>) -> Self {
        self.last_linear_version = version;
        self
    }

    pub fn transaction_uuid(&self) -> Option<&str> {
        self.transaction_uuid.as_deref()
    }

    /// ADR 0067: mark this pin as staged at a detached version committed
    /// under `uuid`.
    pub fn with_staged(mut self, staged_version: u64, transaction_uuid: String) -> Self {
        self.staged_version = Some(staged_version);
        self.transaction_uuid = Some(transaction_uuid);
        self
    }

    /// Resolve a graph registration to its only physical Lance version.
    /// The logical counter of a staged pin never addresses linear history.
    pub fn pinned_version(&self, published: u64) -> Result<u64> {
        match (
            self.last_linear_version,
            self.staged_version,
            self.transaction_uuid(),
        ) {
            (Some(last), None, None)
                if last == published && last > 0 && !is_detached_version(last) =>
            {
                Ok(last)
            }
            (Some(last), Some(staged), Some(uuid))
                if last > 0
                    && last < published
                    && !is_detached_version(published)
                    && is_detached_version(staged)
                    && !uuid.is_empty() =>
            {
                Ok(staged)
            }
            _ => Err(OmniError::manifest_internal(format!(
                "invalid table pin at version {published}: last linear {:?}, staged {:?}, transaction {:?}",
                self.last_linear_version, self.staged_version, self.transaction_uuid
            ))),
        }
    }

    /// Every open and cache hit proves the physical version and its transaction.
    pub(crate) fn check_pin(&self, expected: u64, pin: &PinnedDataset) -> Result<()> {
        if pin.dataset.version_id() != expected
            || self.transaction_uuid() != pin.transaction_uuid.as_deref()
        {
            return Err(OmniError::manifest_internal(format!(
                "table manifest does not match the pinned version {expected} and transaction"
            )));
        }
        Ok(())
    }

    /// Copying a graph may change the ETag of a detached manifest. Its
    /// pinned version and recorded transaction still identify it.
    pub fn witnesses(&self, pin: &PinnedDataset) -> bool {
        match (self.staged_version, self.transaction_uuid()) {
            (Some(staged), Some(_)) => self.check_pin(staged, pin).is_ok(),
            (None, None) => {
                self.last_linear_version == Some(pin.dataset.version_id())
                    && pin.transaction_uuid.is_none()
                    && self.e_tag.as_deref().is_none_or(|expected| {
                        pin.dataset.manifest_location().e_tag.as_deref() == Some(expected)
                    })
            }
            _ => false,
        }
    }

    pub fn table_fork_owner(&self) -> Option<&str> {
        self.table_fork_owner.as_deref()
    }

    pub fn with_table_fork_owner(mut self, owner: Option<&str>) -> Self {
        self.table_fork_owner = owner.map(str::to_string);
        self
    }

    #[cfg(any(test, feature = "failpoints"))]
    pub fn is_table_fork_of(&self, fork: &str, owner: &str) -> bool {
        self.table_fork_owner
            .as_deref()
            .map_or(fork == owner, |recorded| recorded == owner)
    }

    pub fn from_json_str(value: &str) -> Result<Self> {
        serde_json::from_str(value).map_err(|e| {
            OmniError::manifest_internal(format!("failed to decode manifest metadata: {e}"))
        })
    }

    pub fn to_json_string(&self) -> Result<String> {
        serde_json::to_string(self).map_err(|e| {
            OmniError::manifest_internal(format!("failed to encode manifest metadata: {e}"))
        })
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn manifest_path(&self) -> &str {
        &self.manifest_path
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn manifest_size(&self) -> Option<u64> {
        self.manifest_size
    }

    pub fn e_tag(&self) -> Option<&str> {
        self.e_tag.as_deref()
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn naming_scheme(&self) -> Option<&str> {
        self.naming_scheme.as_deref()
    }

    pub fn to_create_table_version_request(
        &self,
        table_key: &str,
        table_version: u64,
        row_count: u64,
        table_branch: Option<&str>,
    ) -> CreateTableVersionRequest {
        let mut request =
            CreateTableVersionRequest::new(table_version as i64, self.manifest_path.clone());
        request.id = Some(vec![table_key.to_string()]);
        request.manifest_size = self.manifest_size.map(|size| size as i64);
        request.e_tag = self.e_tag.clone();
        request.naming_scheme = self.naming_scheme.clone();
        let mut metadata = namespace_version_metadata(row_count, table_branch);
        if let Some(owner) = &self.table_fork_owner {
            metadata.insert(OMNIGRAPH_TABLE_FORK_OWNER_KEY.to_string(), owner.clone());
        }
        if let Some(staged) = self.staged_version {
            metadata.insert(OMNIGRAPH_STAGED_VERSION_KEY.to_string(), staged.to_string());
        }
        if let Some(uuid) = &self.transaction_uuid {
            metadata.insert(OMNIGRAPH_TRANSACTION_UUID_KEY.to_string(), uuid.clone());
        }
        if let Some(last) = self.last_linear_version {
            metadata.insert(
                OMNIGRAPH_LAST_LINEAR_VERSION_KEY.to_string(),
                last.to_string(),
            );
        }
        request.metadata = Some(metadata);
        request
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn to_namespace_version(&self, version: u64) -> TableVersion {
        self.to_namespace_version_with_details(version, None, None)
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn to_namespace_version_with_details(
        &self,
        version: u64,
        timestamp_millis: Option<i64>,
        metadata: Option<HashMap<String, String>>,
    ) -> TableVersion {
        let mut metadata = metadata.unwrap_or_default();
        if let Some(owner) = &self.table_fork_owner {
            metadata.insert(OMNIGRAPH_TABLE_FORK_OWNER_KEY.to_string(), owner.clone());
        }
        if let Some(naming_scheme) = &self.naming_scheme {
            metadata.insert("naming_scheme".to_string(), naming_scheme.clone());
        }

        TableVersion {
            version: version as i64,
            manifest_path: self.manifest_path.clone(),
            manifest_size: self.manifest_size.map(|size| size as i64),
            e_tag: self.e_tag.clone(),
            timestamp_millis,
            metadata: (!metadata.is_empty()).then_some(metadata),
        }
    }
}

pub fn object_store_path_from_uri(uri: &str) -> Result<String> {
    match storage_kind_for_uri(uri)? {
        StorageKind::Local => {
            if omnigraph_storage::names_local_path(uri) && uri.starts_with("file://") {
                Ok(omnigraph_storage::LocalRoot::parse_as_written(uri)?
                    .as_storage_str()
                    .to_owned())
            } else {
                Ok(uri.to_string())
            }
        }
        StorageKind::S3 => Ok(omnigraph_storage::s3_object_key(uri)?),
        StorageKind::Azure | StorageKind::Gcs => {
            let url = url::Url::parse(uri).map_err(|e| {
                OmniError::manifest_internal(format!(
                    "invalid remote object-store uri '{}': {}",
                    uri, e
                ))
            })?;
            object_store::path::Path::from_url_path(url.path())
                .map(|path| path.to_string())
                .map_err(|e| {
                    OmniError::manifest_internal(format!(
                        "invalid remote object-store path in '{}': {}",
                        uri, e
                    ))
                })
        }
    }
}

fn full_manifest_object_store_path(
    root_uri: &str,
    table_path: &str,
    manifest_path: &str,
) -> Result<String> {
    // Lance may spell the same local object-store root through different
    // filesystem aliases across a commit handle and a later reopen (notably
    // `/var` versus `/private/var` on macOS). Once the canonical graph-relative
    // table path is present, discard that unstable raw prefix and rebuild the
    // object path from the graph root plus the suffix below the dataset.
    if let Some((_, suffix)) = manifest_path.rsplit_once(table_path) {
        let dataset_uri = join_uri(root_uri, table_path);
        let dataset_path = object_store_path_from_uri(&dataset_uri)?;
        let suffix = suffix.trim_start_matches('/');
        return if suffix.is_empty() {
            Ok(dataset_path)
        } else {
            Ok(format!("{}/{}", dataset_path.trim_end_matches('/'), suffix))
        };
    }

    if manifest_path.contains("://") {
        return object_store_path_from_uri(manifest_path);
    }

    let dataset_uri = join_uri(root_uri, table_path);
    let dataset_path = object_store_path_from_uri(&dataset_uri)?;
    let manifest_path = manifest_path.trim_start_matches('/');

    if manifest_path.is_empty() {
        return Ok(dataset_path);
    }

    Ok(format!(
        "{}/{}",
        dataset_path.trim_end_matches('/'),
        manifest_path
    ))
}

#[cfg(any(test, feature = "test-util"))]
pub async fn table_version_metadata_for_state(
    root_uri: &str,
    table_path: &str,
    branch: Option<&str>,
    version: u64,
) -> Result<TableVersionMetadata> {
    let full_path = format!("{}/{}", root_uri.trim_end_matches('/'), table_path);
    let ds = crate::instrumentation::open_dataset(
        &full_path,
        crate::instrumentation::VersionResolution::Latest,
        None,
        crate::instrumentation::table_wrapper(),
    )
    .await?;
    let ds = match branch {
        Some(branch) => ds
            .checkout_branch(branch)
            .await
            .map_err(OmniError::storage)?,
        None => ds,
    };
    let ds = ds
        .checkout_version(version)
        .await
        .map_err(OmniError::storage)?;
    Ok(
        TableVersionMetadata::from_dataset(root_uri, table_path, &ds)?
            .with_last_linear_version(Some(version)),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const LEGACY_JSON: &str = r#"{
        "manifest_path":"graph/nodes/person/_versions/7.manifest",
        "manifest_size":321,
        "e_tag":"version-etag",
        "naming_scheme":"V2"
    }"#;
    const OWNER: &str = "source.01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const TARGET: &str = "target.01ARZ3NDEKTSV4RRFFQ69G5FAW";
    const FORK: &str = "fork.01ARZ3NDEKTSV4RRFFQ69G5FAV.m42.01ARZ3NDEKTSV4RRFFQ69G5FAX";

    #[test]
    fn pin_resolution_rejects_incomplete_or_contradictory_metadata() {
        let linear = TableVersionMetadata::from_json_str(LEGACY_JSON)
            .unwrap()
            .with_last_linear_version(Some(1));
        let version = lance_table::format::DETACHED_VERSION_MASK | 7;
        let staged = linear
            .clone()
            .with_staged(version, "transaction".to_owned());
        assert_eq!(linear.pinned_version(1).unwrap(), 1);
        assert_eq!(staged.pinned_version(2).unwrap(), version);
        assert!(staged.pinned_version(1).is_err());
        for invalid in [
            linear,
            staged.clone().with_last_linear_version(None),
            staged.clone().with_last_linear_version(Some(0)),
            staged.clone().with_last_linear_version(Some(2)),
            staged.clone().with_staged(2, "transaction".to_owned()),
            staged.clone().with_staged(version, String::new()),
            TableVersionMetadata {
                transaction_uuid: None,
                ..staged.clone()
            },
            TableVersionMetadata {
                staged_version: None,
                ..staged
            },
        ] {
            assert!(invalid.pinned_version(2).is_err(), "{invalid:?}");
        }
    }

    /// GQT cannot inject absent owner metadata or inspect its serialized omission.
    #[test]
    fn legacy_metadata_owns_only_the_exact_native_ref() {
        let metadata = TableVersionMetadata::from_json_str(LEGACY_JSON).unwrap();
        assert_eq!(metadata.table_fork_owner(), None);
        for legacy_ref in ["foo", OWNER, "foo.m42.01ARZ3NDEKTSV4RRFFQ69G5FAV"] {
            assert!(metadata.is_table_fork_of(legacy_ref, legacy_ref));
            assert!(!metadata.is_table_fork_of(legacy_ref, TARGET));
        }
        assert!(!metadata.is_table_fork_of("foo.m42.01ARZ3NDEKTSV4RRFFQ69G5FAV", "foo"));
        assert!(!metadata.is_table_fork_of(FORK, OWNER));
        let encoded = metadata.to_json_string().unwrap();
        let value: serde_json::Value = serde_json::from_str(&encoded).unwrap();
        assert!(value.get("table_fork_owner").is_none());
        assert_eq!(
            TableVersionMetadata::from_json_str(&encoded).unwrap(),
            metadata
        );
    }

    /// GQT cannot forge legacy refs and metadata markers independently.
    #[test]
    fn explicit_owner_distinguishes_a_new_fork_from_a_legacy_lookalike() {
        let legacy = TableVersionMetadata::from_json_str(LEGACY_JSON).unwrap();
        let marked = legacy.clone().with_table_fork_owner(Some("foo"));
        let lookalike = "foo.m42.01ARZ3NDEKTSV4RRFFQ69G5FAV";
        assert!(!legacy.is_table_fork_of(lookalike, "foo"));
        assert!(marked.is_table_fork_of(lookalike, "foo"));
        assert!(!marked.is_table_fork_of(lookalike, lookalike));
        assert!(!marked.is_table_fork_of(lookalike, TARGET));
    }

    /// GQT does not expose physical version metadata serialization.
    #[test]
    fn owner_metadata_json_roundtrip_preserves_physical_version_fields() {
        let metadata = TableVersionMetadata::from_json_str(LEGACY_JSON)
            .unwrap()
            .with_table_fork_owner(Some(OWNER));
        let encoded = metadata.to_json_string().unwrap();
        let decoded = TableVersionMetadata::from_json_str(&encoded).unwrap();
        assert_eq!(decoded, metadata);
        assert_eq!(decoded.table_fork_owner(), Some(OWNER));
        assert!(decoded.is_table_fork_of(FORK, OWNER));
        assert!(!decoded.is_table_fork_of(FORK, TARGET));

        let main = decoded.with_table_fork_owner(None);
        assert_eq!(
            main,
            TableVersionMetadata::from_json_str(LEGACY_JSON).unwrap()
        );
    }

    /// GQT does not expose the namespace registration request and response metadata.
    #[test]
    fn namespace_pointer_roundtrip_keeps_source_ownership() {
        let source = TableVersionMetadata {
            staged_version: Some(9_223_372_036_854_775_815),
            transaction_uuid: Some("8b8d7a1e-6f2c-4f0e-9d3a-1c2b3a4d5e6f".to_string()),
            ..TableVersionMetadata::from_json_str(LEGACY_JSON)
                .unwrap()
                .with_table_fork_owner(Some(OWNER))
        };
        let request = source.to_create_table_version_request("node:Person", 7, 3, Some(FORK));
        for key in [
            OMNIGRAPH_STAGED_VERSION_KEY,
            OMNIGRAPH_LAST_LINEAR_VERSION_KEY,
        ] {
            let mut corrupt = request.clone();
            corrupt
                .metadata
                .as_mut()
                .unwrap()
                .insert(key.into(), "invalid".into());
            assert!(parse_namespace_version_request(&corrupt).is_err());
        }
        let request_metadata = request.metadata.as_ref().unwrap();
        assert_eq!(
            request_metadata
                .get(OMNIGRAPH_STAGED_VERSION_KEY)
                .map(String::as_str),
            Some("9223372036854775815")
        );
        assert_eq!(
            request_metadata
                .get(OMNIGRAPH_TRANSACTION_UUID_KEY)
                .map(String::as_str),
            Some("8b8d7a1e-6f2c-4f0e-9d3a-1c2b3a4d5e6f")
        );
        assert_eq!(
            request
                .metadata
                .as_ref()
                .unwrap()
                .get(OMNIGRAPH_TABLE_FORK_OWNER_KEY)
                .map(String::as_str),
            Some(OWNER)
        );
        let (table_key, version, rows, native_ref, target_registration) =
            parse_namespace_version_request(&request).unwrap();
        assert_eq!(table_key, "node:Person");
        assert_eq!(version, 7);
        assert_eq!(rows, 3);
        assert_eq!(native_ref.as_deref(), Some(FORK));
        assert_eq!(target_registration, source);
        assert_eq!(
            target_registration.staged_version(),
            Some(9_223_372_036_854_775_815)
        );
        assert_eq!(
            target_registration.transaction_uuid(),
            Some("8b8d7a1e-6f2c-4f0e-9d3a-1c2b3a4d5e6f")
        );
        assert!(target_registration.is_table_fork_of(FORK, OWNER));
        assert!(!target_registration.is_table_fork_of(FORK, TARGET));

        let response = target_registration.to_namespace_version_with_details(
            7,
            Some(123),
            Some(HashMap::from([(
                "producer".to_string(),
                "test".to_string(),
            )])),
        );
        let metadata = response.metadata.unwrap();
        assert_eq!(
            metadata
                .get(OMNIGRAPH_TABLE_FORK_OWNER_KEY)
                .map(String::as_str),
            Some(OWNER)
        );
        assert_eq!(metadata.get("producer").map(String::as_str), Some("test"));
    }

    /// GQT cannot inject malformed persisted owner JSON types.
    #[test]
    fn malformed_owner_json_types_are_rejected() {
        for owner in [
            serde_json::json!(42),
            serde_json::json!({"name": OWNER}),
            serde_json::json!([OWNER]),
        ] {
            let mut value: serde_json::Value = serde_json::from_str(LEGACY_JSON).unwrap();
            value["table_fork_owner"] = owner;
            assert!(TableVersionMetadata::from_json_str(&value.to_string()).is_err());
        }
    }

    /// GQT cannot name its store's root, and only an `s3://` path has this key.
    #[test]
    fn s3_object_store_path_keeps_a_caret_as_written() {
        assert_eq!(
            object_store_path_from_uri("s3://bucket/a^b/nodes/t/_versions/1.manifest").unwrap(),
            "a^b/nodes/t/_versions/1.manifest"
        );
    }
}

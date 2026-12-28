//! Engine-owned interpretation of Lance Blob-v2 descriptors.
//!
//! Lance remains responsible for resolving physical files and reading bytes.
//! This module owns the logical boundary that every OmniGraph carrier needs:
//! parent validity is the sole null witness, a valid zero-length descriptor is
//! a managed value, and malformed persisted descriptors fail before a caller
//! can silently reinterpret them.

use std::fmt;
use std::fmt::Write as _;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{Array, StringArray, StructArray, UInt8Array, UInt32Array, UInt64Array};
use arrow_schema::DataType;
use bytes::Bytes;
use datafusion::prelude::{col, lit};
use futures::TryStreamExt;
use lance::Dataset;
use lance::dataset::BlobFile;
use lance::datatypes::{BlobHandling, Field};
use lance_core::datatypes::BlobKind;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::changes::EntityKind;
use crate::db::manifest::open_dataset_entry;
use crate::db::omnigraph::schema_for_table_key;
use crate::db::{Omnigraph, ReadTarget, ResolvedTarget};
use crate::error::{OmniError, Result};
use crate::seams::{decide_seam, fail};

/// Inclusive raw-byte ceiling for one configured or input external Blob URI.
///
/// This is checked before trimming, URL parsing, percent decoding, or file
/// canonicalization so parser scratch remains bounded independently of the
/// operation-wide retained-metadata budget.
pub const EXTERNAL_BLOB_URI_MAX_BYTES: u64 = 64 * 1024;
const EXTERNAL_BLOB_URI_BYTES_RESOURCE: &str = "external Blob URI bytes";

/// Maximum managed Blob bytes returned by one [`BlobReader::read_range`] call.
///
/// Larger values remain readable through multiple bounded calls. This is a
/// per-call returned-buffer ceiling, not a Blob-size limit.
pub const BLOB_READ_RANGE_MAX_BYTES: u64 = 4 * 1024 * 1024;
const BLOB_READ_RANGE_BYTES_RESOURCE: &str = "Blob read range bytes";

/// Maximum bytes one Blob put can store, inclusive. A smaller session
/// `write_max_bytes` lowers this bound. The engine refuses larger puts before
/// capturing anything, under [`BLOB_WRITE_PAYLOAD_RESOURCE`].
pub const BLOB_WRITE_MAX_BYTES: u64 = crate::storage_layer::KEYED_WRITE_MAX_BYTES;
/// The resource a refused oversized Blob put names.
pub const BLOB_WRITE_PAYLOAD_RESOURCE: &str = "Blob write payload bytes";

/// One logical Blob cell addressed at graph level.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlobCell {
    pub entity: EntityKind,
    pub type_name: String,
    pub id: String,
    pub property: String,
}

/// Strong, quoted entity tag for one managed Blob value in one exact table
/// version and immutable-manifest transaction-file identity.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BlobEtag(String);

impl BlobEtag {
    /// A caller-supplied strong entity tag, for a [`BlobPrecondition::Tags`]
    /// comparison. It is compared exactly; a tag the engine never issued
    /// matches nothing.
    pub fn from_tag(tag: impl Into<String>) -> Self {
        Self(tag.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_string(self) -> String {
        self.0
    }
}

impl fmt::Display for BlobEtag {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// The condition a Blob write requires of the cell at its pinned write base.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BlobPrecondition {
    /// A non-null value exists, managed or external. A null cell fails it.
    AnyExisting,
    /// The managed value's validator equals one of these. A null or external
    /// cell has no validator and fails it.
    Tags(Vec<BlobEtag>),
}

/// The result of a Blob write: the cell's new state and the exact commit of
/// the publication that made it visible.
#[derive(Debug, Clone)]
pub enum BlobWriteOutcome {
    /// The cell now holds managed bytes. `etag` equals what a read at
    /// `commit` returns.
    Managed {
        length: u64,
        etag: BlobEtag,
        commit: crate::db::GraphCommit,
    },
    /// The cell is now null. `commit` is `None` when it already was, and the
    /// clear published nothing.
    Null {
        commit: Option<crate::db::GraphCommit>,
    },
}

/// Descriptor-only external Blob reference. Reading the cell never probes or
/// dereferences this URI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternalBlobRef {
    pub uri: String,
    pub offset: u64,
    pub length: Option<u64>,
}

impl ExternalBlobRef {
    /// The URI when the descriptor names its whole object. A ranged descriptor
    /// is refused: a whole-object surface would widen it to bytes outside the
    /// cell.
    pub fn whole_object_uri(&self) -> std::result::Result<&str, RangedExternalBlob> {
        if self.offset != 0 || self.length.is_some() {
            Err(RangedExternalBlob {
                offset: self.offset,
                length: self.length,
            })
        } else {
            Ok(&self.uri)
        }
    }
}

/// A persisted external descriptor naming a byte range. A whole-object surface
/// (redirect, URI export, Lance's minimal logical Blob input) cannot carry it;
/// widening it to the whole object would return bytes outside the cell.
/// Display never includes the URI, which may carry credentials.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RangedExternalBlob {
    pub offset: u64,
    pub length: Option<u64>,
}

impl fmt::Display for RangedExternalBlob {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "ranged external Blob descriptor (offset {}, ",
            self.offset
        )?;
        match self.length {
            Some(length) => write!(formatter, "length {length})"),
            None => formatter.write_str("no recorded length)"),
        }
    }
}

/// Snapshot-pinned, bounded reader for one managed Blob value.
///
/// The Lance dataset and Blob handle remain private so callers cannot recover
/// a writable dataset or substrate-specific API from this graph-level facade.
/// A reader keeps the captured version through cleanup in this process.
/// A separate process must coordinate cleanup with readers externally.
#[derive(Clone)]
pub struct BlobReader {
    _dataset: Arc<Dataset>,
    _pin: Option<Arc<crate::db::write_queue::ReadPin>>,
    file: Arc<ManagedFile>,
}

impl fmt::Debug for BlobReader {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BlobReader")
            .field("length", &self.len())
            .finish_non_exhaustive()
    }
}

impl BlobReader {
    pub fn len(&self) -> u64 {
        self.file.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Read one Blob-local half-open byte range without changing reader state.
    pub async fn read_range(&self, range: Range<u64>) -> Result<Bytes> {
        self.file.read_range(range).await
    }
}

/// Lazy payload handle. The caller holds the snapshot for its lifetime.
/// Both bulk readers and the public single-cell facade use the same checks.
pub(crate) struct ManagedFile(BlobFile);

impl ManagedFile {
    /// Select one batch of (stable row ID, expected length) in caller order.
    pub(crate) async fn select(
        dataset: &Arc<Dataset>,
        column: &str,
        rows: &[(u64, u64)],
    ) -> Result<Vec<Self>> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let ids = rows.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        let files = dataset
            .take_blobs(&ids, column)
            .await
            .map_err(OmniError::storage)?;
        if files.len() != rows.len() {
            return Err(OmniError::blob_integrity(format!(
                "managed Blob lookup returned {} slots instead of {}",
                files.len(),
                rows.len()
            )));
        }
        files
            .into_iter()
            .zip(rows)
            .map(|(file, &(_, length))| {
                let file = file.ok_or_else(|| {
                    OmniError::blob_integrity(
                        "a non-null managed Blob descriptor resolved to a null payload slot",
                    )
                })?;
                if file.kind() == BlobKind::External || file.uri().is_some() {
                    return Err(OmniError::blob_integrity(
                        "a managed Blob descriptor resolved to an external payload handle",
                    ));
                }
                if file.size() != length {
                    return Err(OmniError::blob_integrity(format!(
                        "managed Blob descriptor length {} disagrees with payload length {}",
                        length,
                        file.size()
                    )));
                }
                Ok(Self(file))
            })
            .collect()
    }

    pub(crate) fn len(&self) -> u64 {
        self.0.size()
    }

    pub(crate) async fn equal_bytes(&self, other: &Self) -> Result<bool> {
        if self.len() != other.len() {
            return Ok(false);
        }
        let mut equal = true;
        // Keep the pair within one range budget and issue one request at
        // a time. Stop at the first difference.
        for range in self.ranges(BLOB_READ_RANGE_MAX_BYTES / 2) {
            let a = self.read_range(range.clone()).await?;
            let b = other.read_range(range).await?;
            if a != b {
                equal = false;
                break;
            }
        }
        // Count logical payload reads independently of range count.
        crate::instrumentation::record_blob_payload_read();
        crate::instrumentation::record_blob_payload_read();
        Ok(equal)
    }

    /// No prefetch. The caller finishes consuming each range before the
    /// next request. Short reads are terminal, including on the last range.
    pub(crate) fn chunks(&self, width: u64) -> impl futures::Stream<Item = Result<Bytes>> + '_ {
        use futures::StreamExt;
        futures::stream::iter(self.ranges(width)).then(move |range| self.read_range(range))
    }

    fn ranges(&self, width: u64) -> impl Iterator<Item = Range<u64>> {
        let length = self.len();
        (0..length)
            .step_by(width as usize)
            .map(move |start| start..length.min(start.saturating_add(width)))
    }

    pub(crate) async fn read_range(&self, range: Range<u64>) -> Result<Bytes> {
        if range.start > range.end || range.end > self.len() {
            return Err(OmniError::BlobRangeNotSatisfiable {
                start: range.start,
                end: range.end,
                length: self.len(),
            });
        }

        let requested = range.end - range.start;
        if requested > BLOB_READ_RANGE_MAX_BYTES {
            return Err(OmniError::resource_limit(
                BLOB_READ_RANGE_BYTES_RESOURCE,
                BLOB_READ_RANGE_MAX_BYTES,
                requested,
            ));
        }
        if requested == 0 {
            return Ok(Bytes::new());
        }

        let bytes = self.0.read_range(range).await.map_err(OmniError::storage)?;
        if bytes.len() as u64 != requested {
            return Err(OmniError::blob_integrity(format!(
                "managed Blob range returned {} bytes, expected {requested}",
                bytes.len()
            )));
        }
        Ok(bytes)
    }
}

/// Logical content of one non-null Blob cell.
#[derive(Debug, Clone)]
pub enum BlobContent {
    Managed {
        length: u64,
        etag: BlobEtag,
        reader: BlobReader,
    },
    External(ExternalBlobRef),
}

/// One Blob cell resolved against an immutable graph read target.
#[derive(Debug, Clone)]
pub struct BlobRead {
    pub cell: BlobCell,
    pub resolved_target: ResolvedTarget,
    pub content: BlobContent,
}

/// Bound unavoidable URI parser/builder scratch before any caller copies or
/// interprets an external reference.
pub(crate) fn validate_external_blob_uri_raw_limit(raw: &str) -> Result<()> {
    let raw_bytes = u64::try_from(raw.len()).unwrap_or(u64::MAX);
    if raw_bytes > EXTERNAL_BLOB_URI_MAX_BYTES {
        return Err(OmniError::resource_limit(
            EXTERNAL_BLOB_URI_BYTES_RESOURCE,
            EXTERNAL_BLOB_URI_MAX_BYTES,
            raw_bytes,
        ));
    }
    Ok(())
}

/// Reject URI spellings that Lance's Blob builder would otherwise turn into
/// a storage-layer error before operation-wide policy admission runs.
pub(crate) fn validate_external_blob_uri_builder_input(raw: &str) -> Result<()> {
    validate_external_blob_uri_raw_limit(raw)?;
    if raw.is_empty() {
        return Err(policy_error("external Blob URI must be non-empty"));
    }
    Ok(())
}

/// Where an external Blob base is safe to dereference.
///
/// `ServerSafe` is deliberately narrower than "the URI parses": it currently
/// admits only S3 because that is the only remote object-store provider built
/// into OmniGraph. `EmbeddedOnly` additionally admits an exact local
/// `file://` directory. Server boot filters a graph policy to `ServerSafe`
/// before installing it on the engine handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExternalBlobExecutionScope {
    ServerSafe,
    EmbeddedOnly,
}

/// One normalized URI-component base allowed for new external Blob ingress.
///
/// Fields stay private so callers cannot accidentally implement containment
/// with string-prefix comparison. Use [`Self::new`] and the accessors instead.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalBlobBase {
    /// Normalized operator spelling used for the no-I/O containment gate.
    uri: String,
    scope: ExternalBlobExecutionScope,
    /// Canonical filesystem directory used for the final containment proof.
    /// Derived again during policy validation rather than persisted so server
    /// projection can discard embedded-only bases without touching local paths.
    #[serde(skip)]
    canonical_uri: Option<String>,
}

impl ExternalBlobBase {
    /// Parse, normalize, and validate an external Blob base.
    pub fn new(uri: impl AsRef<str>, scope: ExternalBlobExecutionScope) -> Result<Self> {
        let lexical = NormalizedExternalUri::parse(uri.as_ref(), UriRole::Base)?;
        if scope == ExternalBlobExecutionScope::ServerSafe && lexical.scheme == "file" {
            return Err(policy_error(
                "a server-safe external Blob base may not use file://",
            ));
        }
        let canonical = if lexical.scheme == "file" {
            Some(lexical.clone().canonical_file_base()?)
        } else {
            None
        };
        Ok(Self {
            uri: lexical.base_uri(),
            scope,
            canonical_uri: canonical.map(|uri| uri.base_uri()),
        })
    }

    pub fn uri(&self) -> &str {
        &self.uri
    }

    pub fn scope(&self) -> ExternalBlobExecutionScope {
        self.scope
    }

    fn normalized(&self) -> Result<NormalizedExternalUri> {
        NormalizedExternalUri::parse(
            self.canonical_uri.as_deref().unwrap_or(&self.uri),
            UriRole::Base,
        )
    }

    fn lexical_normalized(&self) -> Result<NormalizedExternalUri> {
        NormalizedExternalUri::parse(&self.uri, UriRole::Base)
    }

    /// Refuse a base that contains, or lies inside, an OmniGraph storage root.
    ///
    /// Blob ingress reads with the process's storage principal, so a base over
    /// a graph or cluster root would let any authorized writer copy manifest,
    /// table, or cluster-ledger bytes into a managed cell that Cedar then
    /// serves as graph data. Both the operator spelling and the canonical
    /// filesystem form are compared against every form of the root; the error
    /// names the base only, never the root. A base whose scheme cannot name
    /// the root's storage kind is disjoint without the root being rendered.
    pub fn ensure_disjoint_from_storage_root(
        &self,
        storage_root: &str,
    ) -> std::result::Result<(), StorageRootConflict> {
        let bases = [
            self.lexical_normalized()
                .map_err(StorageRootConflict::InvalidPolicy)?,
            self.normalized()
                .map_err(StorageRootConflict::InvalidPolicy)?,
        ];
        let roots = NormalizedExternalUri::storage_root_forms(storage_root, &bases[0].scheme)
            .map_err(
                |UncomparableStorageRoot| StorageRootConflict::UncomparableRoot {
                    base: self.uri.clone(),
                },
            )?;
        let overlaps = bases
            .iter()
            .any(|base| roots.iter().any(|root| base.overlaps_base(root)));
        if overlaps {
            return Err(StorageRootConflict::Overlap {
                base: self.uri.clone(),
            });
        }
        Ok(())
    }
}

/// Why a policy is refused by a storage-root disjointness check.
#[derive(Debug)]
pub enum StorageRootConflict {
    /// The base contains, or lies inside, the storage root.
    Overlap { base: String },
    /// The base's scheme can name the root's storage kind, and the root has
    /// no form to compare with it. Moving the base cannot clear this.
    UncomparableRoot { base: String },
    /// The base or its policy failed its own validation before any comparison.
    InvalidPolicy(OmniError),
}

impl std::fmt::Display for StorageRootConflict {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Overlap { base } => write!(
                formatter,
                "external Blob base '{base}' overlaps an Omnigraph storage root; bases must name storage outside every graph and cluster root"
            ),
            Self::UncomparableRoot { base } => write!(
                formatter,
                "the storage root cannot be compared with external Blob base '{base}': the root is spelled with a path component or scheme that has no base URI form, so disjointness cannot be proven"
            ),
            Self::InvalidPolicy(error) => error.fmt(formatter),
        }
    }
}

impl StorageRootConflict {
    /// The policy error an engine handle returns for this conflict.
    pub fn into_error(self) -> OmniError {
        match self {
            Self::InvalidPolicy(error) => error,
            refused => policy_error(refused.to_string()),
        }
    }
}

/// Graph-level trust policy for new external Blob references.
///
/// This policy is independent of Cedar authorization: Cedar decides who may
/// write the graph, while this policy limits which resources any authorized
/// writer may cause the engine to probe or read.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExternalBlobPolicy {
    #[default]
    Deny,
    Allow {
        bases: Vec<ExternalBlobBase>,
    },
}

impl ExternalBlobPolicy {
    /// Construct and validate an allow policy. An empty allow-list is rejected
    /// so configuration cannot carry two spellings for `Deny`.
    pub fn allow(bases: Vec<ExternalBlobBase>) -> Result<Self> {
        Self::Allow { bases }.validated()
    }

    /// Return one canonical policy, rejecting deserialized or manually-built
    /// bases that bypassed [`ExternalBlobBase::new`].
    pub fn validated(&self) -> Result<Self> {
        let Self::Allow { bases } = self else {
            return Ok(Self::Deny);
        };
        if bases.is_empty() {
            return Err(policy_error(
                "an allow policy must contain at least one external Blob base",
            ));
        }

        let mut normalized = bases
            .iter()
            .map(|base| ExternalBlobBase::new(&base.uri, base.scope))
            .collect::<Result<Vec<_>>>()?;
        normalized.sort_by(|left, right| {
            left.uri
                .cmp(&right.uri)
                .then_with(|| scope_order(left.scope).cmp(&scope_order(right.scope)))
        });

        for (index, left) in normalized.iter().enumerate() {
            let left_parts = left.normalized()?;
            for right in normalized.iter().skip(index + 1) {
                let right_parts = right.normalized()?;
                if left_parts.overlaps_base(&right_parts) {
                    return Err(policy_error(format!(
                        "external Blob bases '{}' and '{}' overlap; configure one unambiguous base",
                        left.uri, right.uri
                    )));
                }
            }
        }
        Ok(Self::Allow { bases: normalized })
    }

    /// Restrict a validated graph policy for a server execution context.
    /// Embedded-only entries are omitted, never promoted.
    pub fn server_safe_only(&self) -> Result<Self> {
        match self {
            Self::Deny => Ok(Self::Deny),
            Self::Allow { bases } => {
                let bases = bases
                    .iter()
                    .filter(|base| base.scope == ExternalBlobExecutionScope::ServerSafe)
                    .cloned()
                    .collect::<Vec<_>>();
                if bases.is_empty() {
                    Ok(Self::Deny)
                } else {
                    Self::Allow { bases }.validated()
                }
            }
        }
    }

    pub fn bases(&self) -> &[ExternalBlobBase] {
        match self {
            Self::Deny => &[],
            Self::Allow { bases } => bases,
        }
    }

    /// Refuse a policy with any base overlapping `storage_root`, the root of a
    /// graph or of the cluster that stores it. Bases are validated again first
    /// so a deserialized policy regains its canonical filesystem forms.
    pub fn ensure_disjoint_from_storage_root(
        &self,
        storage_root: &str,
    ) -> std::result::Result<(), StorageRootConflict> {
        let validated = self
            .validated()
            .map_err(StorageRootConflict::InvalidPolicy)?;
        for base in validated.bases() {
            base.ensure_disjoint_from_storage_root(storage_root)?;
        }
        Ok(())
    }

    pub(crate) fn authorize(&self, uri: &str) -> Result<NormalizedExternalBlobUri> {
        let candidate = NormalizedExternalUri::parse(uri, UriRole::Input)?;
        let requested_uri = candidate.uri();
        let Self::Allow { bases } = self else {
            return Err(OmniError::external_blob_policy(
                requested_uri,
                "new external Blob URI ingress is denied for this graph",
            ));
        };
        let lexical_match = bases.iter().try_fold(false, |matched, base| {
            Ok::<_, OmniError>(
                matched
                    || base.lexical_normalized()?.contains(&candidate)
                    || base.normalized()?.contains(&candidate),
            )
        })?;
        if !lexical_match {
            return Err(OmniError::external_blob_policy(
                requested_uri,
                "URI is outside every configured external Blob base",
            ));
        }
        let candidate = if candidate.scheme == "file" {
            candidate.canonical_file_input()?
        } else {
            candidate
        };
        let normalized_uri = candidate.uri();
        for base in bases {
            let base = base.normalized()?;
            if base.contains(&candidate) {
                return Ok(NormalizedExternalBlobUri(normalized_uri));
            }
        }
        Err(OmniError::external_blob_policy(
            requested_uri,
            "canonical target escapes its configured external Blob base",
        ))
    }
}

fn policy_error(reason: impl Into<String>) -> OmniError {
    OmniError::external_blob_policy("<redacted>", reason)
}

/// Whether `uri` names a `file://` target that does not exist: the one
/// refusal of [`ExternalBlobPolicy::authorize`] that is the object's absence
/// and not the policy's, since a local target is canonicalized at
/// authorization where an object store's answers with its `HEAD`. A symlink
/// to nothing is a target that does not exist.
pub(crate) fn file_target_is_missing(uri: &str) -> bool {
    let Ok(candidate) = NormalizedExternalUri::parse(uri, UriRole::Input) else {
        return false;
    };
    if candidate.scheme != "file" {
        return false;
    }
    let Ok(path) = file_path_from_normalized_uri(&candidate.uri()) else {
        return false;
    };
    matches!(
        std::fs::metadata(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound
    )
}

fn scope_order(scope: ExternalBlobExecutionScope) -> u8 {
    match scope {
        ExternalBlobExecutionScope::ServerSafe => 0,
        ExternalBlobExecutionScope::EmbeddedOnly => 1,
    }
}

/// Canonical URI admitted by a graph's external Blob policy.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct NormalizedExternalBlobUri(String);

impl NormalizedExternalBlobUri {
    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, Copy)]
enum UriRole {
    Base,
    Input,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct NormalizedExternalUri {
    scheme: String,
    authority: String,
    path: Vec<Vec<u8>>,
    trailing_slash: bool,
}

impl NormalizedExternalUri {
    fn parse(raw: &str, role: UriRole) -> Result<Self> {
        validate_external_blob_uri_raw_limit(raw)?;
        if raw.trim() != raw || raw.is_empty() {
            return Err(policy_error(
                "external Blob URI must be non-empty and contain no surrounding whitespace",
            ));
        }
        if raw.contains('\\') {
            return Err(policy_error(
                "external Blob URI paths may not contain backslashes",
            ));
        }
        reject_raw_dot_path_components(raw)?;
        let parsed = url::Url::parse(raw).map_err(|error| {
            policy_error(format!(
                "external Blob URI is not a valid absolute URI: {error}"
            ))
        })?;
        if parsed.cannot_be_a_base() {
            return Err(policy_error(
                "external Blob URI must use a hierarchical storage scheme",
            ));
        }
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err(policy_error(
                "external Blob URI may not contain user-info credentials",
            ));
        }
        if parsed.query().is_some() || parsed.fragment().is_some() {
            return Err(policy_error(
                "external Blob URI may not contain a query or fragment",
            ));
        }
        if parsed.port().is_some() {
            return Err(policy_error(
                "external Blob URI may not contain an explicit port",
            ));
        }

        let scheme = parsed.scheme().to_ascii_lowercase();
        let authority = match scheme.as_str() {
            "s3" => parsed
                .host_str()
                .filter(|host| !host.is_empty())
                .map(str::to_ascii_lowercase)
                .ok_or_else(|| policy_error("an s3 external Blob URI must contain a bucket"))?,
            "file" => {
                if parsed.host_str().is_some_and(|host| !host.is_empty()) {
                    return Err(policy_error(
                        "file external Blob URIs must be local and may not contain a host",
                    ));
                }
                String::new()
            }
            _ => {
                return Err(policy_error(format!(
                    "external Blob URI scheme '{scheme}' is not supported by this build"
                )));
            }
        };

        let encoded_path = parsed.path();
        if !encoded_path.starts_with('/') {
            return Err(policy_error(
                "external Blob URI must contain an absolute path",
            ));
        }
        let trailing_slash = encoded_path.ends_with('/');
        let body = encoded_path.strip_prefix('/').unwrap_or(encoded_path);
        let raw_segments = if body.is_empty() {
            Vec::new()
        } else {
            body.split('/').collect::<Vec<_>>()
        };
        let ambiguous_empty_component = raw_segments.iter().enumerate().any(|(index, segment)| {
            segment.is_empty()
                && !(matches!(role, UriRole::Base) && index + 1 == raw_segments.len())
        });
        if ambiguous_empty_component {
            return Err(policy_error(
                "external Blob URI contains an ambiguous empty path component",
            ));
        }
        let mut path = raw_segments
            .iter()
            .map(|segment| decode_path_component(segment))
            .collect::<Result<Vec<_>>>()?;
        if matches!(role, UriRole::Base) && path.last().is_some_and(Vec::is_empty) {
            path.pop();
        }
        if matches!(role, UriRole::Base) && path.iter().any(Vec::is_empty) {
            return Err(policy_error(
                "external Blob base contains an ambiguous empty path component",
            ));
        }

        Ok(Self {
            scheme,
            authority,
            path,
            trailing_slash,
        })
    }

    /// Base-shaped forms of a storage root that a base in `base_scheme` can
    /// overlap: none when that scheme cannot name the root's storage kind, the
    /// one spelling of an S3 root, the lexical and canonical forms of a local root.
    fn storage_root_forms(
        root: &str,
        base_scheme: &str,
    ) -> std::result::Result<Vec<Self>, UncomparableStorageRoot> {
        // In-memory and DST shared-memory roots hold nothing a `file` or `s3`
        // base can name; the storage layer refuses the first and admits the
        // second only in DST builds, so both prefixes are recognized here.
        if root.starts_with("memory://") || root.starts_with("shared-memory://") {
            return Ok(Vec::new());
        }
        let kind =
            omnigraph_storage::storage_kind_for_uri(root).map_err(|_| UncomparableStorageRoot)?;
        let root_scheme = match kind {
            omnigraph_storage::StorageKind::S3 => "s3",
            omnigraph_storage::StorageKind::Local => "file",
            omnigraph_storage::StorageKind::Azure | omnigraph_storage::StorageKind::Gcs => {
                return Ok(Vec::new());
            }
        };
        if base_scheme != root_scheme {
            return Ok(Vec::new());
        }
        let form = |uri: &str| Self::parse(uri, UriRole::Base).map_err(|_| UncomparableStorageRoot);
        let directory_form = |path: &std::path::Path| {
            let uri = url::Url::from_directory_path(path).map_err(|_| UncomparableStorageRoot)?;
            form(uri.as_str())
        };
        let path = match kind {
            omnigraph_storage::StorageKind::S3 => {
                return Ok(vec![form(&format!("{}/", root.trim_end_matches('/')))?]);
            }
            _ if root.starts_with("file://") => url::Url::parse(root)
                .ok()
                .and_then(|parsed| parsed.to_file_path().ok())
                .ok_or(UncomparableStorageRoot)?,
            _ => std::path::PathBuf::from(root),
        };
        let absolute =
            omnigraph_storage::absolutize_lexically(path).map_err(|_| UncomparableStorageRoot)?;
        let canonical = canonical_existing_prefix(&absolute).ok_or(UncomparableStorageRoot)?;
        let mut forms = vec![directory_form(&absolute)?];
        let canonical = directory_form(&canonical)?;
        if canonical != forms[0] {
            forms.push(canonical);
        }
        Ok(forms)
    }

    fn canonical_file_base(self) -> Result<Self> {
        let uri = self.uri();
        let path = file_path_from_normalized_uri(&uri)?;
        let canonical = std::fs::canonicalize(&path).map_err(|error| {
            policy_error(format!(
                "embedded file external Blob base must be an existing directory: {error}"
            ))
        })?;
        if !canonical.is_dir() {
            return Err(policy_error(
                "embedded file external Blob base must name a directory",
            ));
        }
        let canonical_uri = url::Url::from_directory_path(&canonical).map_err(|_| {
            policy_error("could not represent canonical external Blob base as file URI")
        })?;
        Self::parse(canonical_uri.as_str(), UriRole::Base)
    }

    fn canonical_file_input(self) -> Result<Self> {
        let uri = self.uri();
        let path = file_path_from_normalized_uri(&uri)?;
        let canonical = std::fs::canonicalize(&path).map_err(|error| {
            OmniError::external_blob_source(
                &uri,
                format!("could not resolve external Blob file target: {error}"),
            )
        })?;
        let metadata = std::fs::metadata(&canonical).map_err(|error| {
            OmniError::external_blob_source(
                &uri,
                format!("could not inspect external Blob file target: {error}"),
            )
        })?;
        if !metadata.is_file() {
            return Err(OmniError::external_blob_source(
                &uri,
                "external Blob file target must name a regular file",
            ));
        }
        let canonical_uri = url::Url::from_file_path(&canonical).map_err(|_| {
            OmniError::external_blob_source(
                &uri,
                "could not represent canonical external Blob target as file URI",
            )
        })?;
        Self::parse(canonical_uri.as_str(), UriRole::Input)
    }

    fn uri(&self) -> String {
        self.render(false)
    }

    fn base_uri(&self) -> String {
        self.render(true)
    }

    fn render(&self, as_base: bool) -> String {
        let mut uri = if self.scheme == "file" {
            "file://".to_string()
        } else {
            format!("{}://{}", self.scheme, self.authority)
        };
        uri.push('/');
        uri.push_str(
            &self
                .path
                .iter()
                .map(|segment| encode_path_component(segment))
                .collect::<Vec<_>>()
                .join("/"),
        );
        if (as_base || self.trailing_slash) && !uri.ends_with('/') {
            uri.push('/');
        }
        uri
    }

    fn contains(&self, candidate: &Self) -> bool {
        self.scheme == candidate.scheme
            && self.authority == candidate.authority
            && candidate.path.len() > self.path.len()
            && candidate.path.starts_with(&self.path)
    }

    fn overlaps_base(&self, other: &Self) -> bool {
        self.scheme == other.scheme
            && self.authority == other.authority
            && (self.path.starts_with(&other.path) || other.path.starts_with(&self.path))
    }
}

fn reject_raw_dot_path_components(raw: &str) -> Result<()> {
    let Some(scheme_end) = raw.find("://") else {
        return Ok(());
    };
    let after_authority = &raw[scheme_end + 3..];
    let Some(path_start) = after_authority.find('/') else {
        return Ok(());
    };
    let raw_path = &after_authority[path_start..];
    let path_end = raw_path.find(['?', '#']).unwrap_or(raw_path.len());
    for component in raw_path[..path_end].split('/') {
        // Run the same exact component decoder before `url::Url` gets a chance
        // to normalize `.` / `..` (including percent-encoded spellings) away.
        // Other malformed escapes are also safer to reject at the raw boundary.
        decode_path_component(component)?;
    }
    Ok(())
}

/// A storage root with no base-shaped form to compare a same-kind base with.
#[derive(Debug)]
struct UncomparableStorageRoot;

/// The deepest existing ancestor of `absolute` resolved through symlinks, the
/// missing suffix appended unchanged. `None` when an ancestor fails to resolve
/// for any reason other than being absent.
fn canonical_existing_prefix(absolute: &std::path::Path) -> Option<std::path::PathBuf> {
    let mut ancestor = absolute;
    let mut suffix = Vec::new();
    loop {
        match std::fs::canonicalize(ancestor) {
            Ok(mut canonical) => {
                for component in suffix.iter().rev() {
                    canonical.push(component);
                }
                return Some(canonical);
            }
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                ) => {}
            Err(_) => return None,
        }
        let mut components = ancestor.components();
        match components.next_back()? {
            std::path::Component::Normal(name) => suffix.push(name.to_os_string()),
            _ => return None,
        }
        ancestor = components.as_path();
    }
}

fn file_path_from_normalized_uri(uri: &str) -> Result<std::path::PathBuf> {
    url::Url::parse(uri)
        .ok()
        .and_then(|parsed| parsed.to_file_path().ok())
        .ok_or_else(|| policy_error("external Blob file URI is not an absolute local path"))
}

fn decode_path_component(component: &str) -> Result<Vec<u8>> {
    let source = component.as_bytes();
    let mut decoded = Vec::with_capacity(source.len());
    let mut index = 0;
    while index < source.len() {
        if source[index] == b'%' {
            if index + 2 >= source.len() {
                return Err(policy_error(
                    "external Blob URI contains an incomplete percent escape",
                ));
            }
            let high = hex_value(source[index + 1]).ok_or_else(|| {
                policy_error("external Blob URI contains an invalid percent escape")
            })?;
            let low = hex_value(source[index + 2]).ok_or_else(|| {
                policy_error("external Blob URI contains an invalid percent escape")
            })?;
            decoded.push((high << 4) | low);
            index += 3;
        } else {
            decoded.push(source[index]);
            index += 1;
        }
    }
    if decoded == b"." || decoded == b".." {
        return Err(policy_error(
            "external Blob URI contains a dot path component",
        ));
    }
    if decoded
        .iter()
        .any(|byte| matches!(*byte, 0 | b'%' | b'/' | b'\\'))
    {
        return Err(policy_error(
            "external Blob URI contains an encoded separator, percent sign, or NUL",
        ));
    }
    Ok(decoded)
}

fn encode_path_component(component: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut encoded = String::with_capacity(component.len());
    for byte in component {
        if byte.is_ascii_alphanumeric() || matches!(*byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(char::from(*byte));
        } else {
            encoded.push('%');
            encoded.push(char::from(HEX[(byte >> 4) as usize]));
            encoded.push(char::from(HEX[(byte & 0x0f) as usize]));
        }
    }
    encoded
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// The first Blob field of `schema` below the top level, if any. Such a field
/// has no top-level descriptor column, so a descriptor scan cannot see it.
pub(crate) fn nested_blob_field(schema: &lance::datatypes::Schema) -> Option<&Field> {
    fn below(field: &Field) -> Option<&Field> {
        field.children.iter().find_map(|child| {
            if child.is_blob() {
                Some(child)
            } else {
                below(child)
            }
        })
    }
    schema.fields.iter().find_map(below)
}

/// Logical state decoded from one persisted Blob-v2 descriptor.
///
/// Physical managed placement (inline, packed, or dedicated) is deliberately
/// not exposed. It is Lance-owned derived state and is irrelevant to callers
/// deciding whether a logical cell is null, managed, or external.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BlobDescriptor {
    Null,
    Managed {
        length: u64,
    },
    External {
        uri: String,
        offset: u64,
        length: Option<u64>,
    },
}

/// Comparison evidence from a single decoded descriptor. A file-relative
/// placement qualifies the range by its immutable owning file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BlobIdentity {
    Null,
    External(ExternalBlobRef),
    File {
        path: String,
        kind: u8,
        offset: u64,
        length: u64,
        blob_id: u32,
    },
}

impl BlobIdentity {
    fn managed_length(&self) -> Option<u64> {
        match self {
            Self::File { length, .. } => Some(*length),
            Self::External(_) | Self::Null => None,
        }
    }

    /// None means the descriptors alone cannot decide. Only distinct
    /// placements of the same positive length need a payload comparison.
    pub(crate) fn equal_by_descriptor(&self, other: &Self) -> Option<bool> {
        if self == other {
            return Some(true);
        }
        match (self.managed_length(), other.managed_length()) {
            (Some(0), Some(0)) => Some(true),
            (Some(left), Some(right)) if left == right => None,
            _ => Some(false),
        }
    }
}

/// One range of a Lance Managed object, with its storage base resolved.
/// All ranges keep the entire object live. Only equal ranges can stand in
/// for one another without comparing bytes.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ManagedBlobReference<'a> {
    pub base_id: Option<u32>,
    pub path: &'a str,
    pub bytes: Range<u64>,
}

/// A schema-validated view over one Arrow batch of Blob-v2 descriptions.
///
/// Construction validates the exact five-child v2 shape once. Per-row
/// classification then validates child validity and range arithmetic without
/// repeating schema lookup/downcasts for every row.
#[derive(Debug)]
pub(crate) struct BlobDescriptorDecoder<'a> {
    descriptions: &'a StructArray,
    kinds: &'a UInt8Array,
    positions: &'a UInt64Array,
    sizes: &'a UInt64Array,
    blob_ids: &'a UInt32Array,
    blob_uris: &'a StringArray,
}

impl<'a> BlobDescriptorDecoder<'a> {
    pub(crate) fn try_new(descriptions: &'a StructArray) -> Result<Self> {
        const EXPECTED: [(&str, DataType); 5] = [
            ("kind", DataType::UInt8),
            ("position", DataType::UInt64),
            ("size", DataType::UInt64),
            ("blob_id", DataType::UInt32),
            ("blob_uri", DataType::Utf8),
        ];

        let fields = descriptions.fields();
        let shape_matches = fields.len() == EXPECTED.len()
            && fields
                .iter()
                .zip(EXPECTED.iter())
                .all(|(actual, (name, data_type))| {
                    actual.name() == *name
                        && actual.data_type() == data_type
                        && !actual.is_nullable()
                });
        if !shape_matches {
            return Err(malformed_descriptor(format!(
                "expected exact children kind:UInt8, position:UInt64, size:UInt64, \
                 blob_id:UInt32, blob_uri:Utf8 (all non-nullable), got {:?}",
                fields
            )));
        }

        let kinds = descriptions
            .column(0)
            .as_any()
            .downcast_ref::<UInt8Array>()
            .ok_or_else(|| malformed_descriptor("kind child is not UInt8"))?;
        let positions = descriptions
            .column(1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| malformed_descriptor("position child is not UInt64"))?;
        let sizes = descriptions
            .column(2)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| malformed_descriptor("size child is not UInt64"))?;
        let blob_ids = descriptions
            .column(3)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .ok_or_else(|| malformed_descriptor("blob_id child is not UInt32"))?;
        let blob_uris = descriptions
            .column(4)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| malformed_descriptor("blob_uri child is not Utf8"))?;

        Ok(Self {
            descriptions,
            kinds,
            positions,
            sizes,
            blob_ids,
            blob_uris,
        })
    }

    pub(crate) fn classify(&self, row: usize) -> Result<BlobDescriptor> {
        if row >= self.descriptions.len() {
            return Err(malformed_descriptor(format!(
                "row {row} is outside descriptor batch of length {}",
                self.descriptions.len()
            )));
        }

        // This check must precede all child inspection. Lance encodes sentinel
        // child values for null parents, and those values carry no logical
        // meaning. Conversely, a non-null parent with a null child is corrupt;
        // child nullness must never become an alternate null representation.
        if self.descriptions.is_null(row) {
            return Ok(BlobDescriptor::Null);
        }

        for (name, child) in [
            ("kind", self.kinds as &dyn Array),
            ("position", self.positions as &dyn Array),
            ("size", self.sizes as &dyn Array),
            ("blob_id", self.blob_ids as &dyn Array),
            ("blob_uri", self.blob_uris as &dyn Array),
        ] {
            if child.is_null(row) {
                return Err(malformed_descriptor(format!(
                    "non-null row {row} has null child '{name}'"
                )));
            }
        }

        let position = self.positions.value(row);
        let size = self.sizes.value(row);
        let _end = position.checked_add(size).ok_or_else(|| {
            malformed_descriptor(format!(
                "row {row} range overflows u64: position={position}, size={size}"
            ))
        })?;

        let blob_id = self.blob_ids.value(row);
        let blob_uri = self.blob_uris.value(row);

        match self.kinds.value(row) {
            // Inline, packed, and dedicated are one logical Managed state, but
            // each physical discriminator owns exact sentinel fields. Fields
            // ignored by Lance must still be canonical here; otherwise corrupt
            // persisted state could be normalized into plausible bytes.
            0 => {
                if blob_id != 0 {
                    return Err(malformed_descriptor(format!(
                        "inline row {row} uses nonzero blob_id {blob_id}"
                    )));
                }
                if !blob_uri.is_empty() {
                    return Err(malformed_descriptor(format!(
                        "managed row {row} has non-empty blob_uri"
                    )));
                }
                Ok(BlobDescriptor::Managed { length: size })
            }
            1 => {
                if blob_id == 0 {
                    return Err(malformed_descriptor(format!(
                        "packed row {row} uses reserved blob_id 0"
                    )));
                }
                if !blob_uri.is_empty() {
                    return Err(malformed_descriptor(format!(
                        "managed row {row} has non-empty blob_uri"
                    )));
                }
                Ok(BlobDescriptor::Managed { length: size })
            }
            2 => {
                if blob_id == 0 {
                    return Err(malformed_descriptor(format!(
                        "dedicated row {row} uses reserved blob_id 0"
                    )));
                }
                if position != 0 {
                    return Err(malformed_descriptor(format!(
                        "dedicated row {row} uses nonzero position {position}"
                    )));
                }
                if !blob_uri.is_empty() {
                    return Err(malformed_descriptor(format!(
                        "managed row {row} has non-empty blob_uri"
                    )));
                }
                Ok(BlobDescriptor::Managed { length: size })
            }
            3 => {
                if blob_id != 0 {
                    return Err(malformed_descriptor(format!(
                        "external row {row} uses unsupported base-relative blob_id {blob_id}"
                    )));
                }
                validate_external_blob_uri_raw_limit(blob_uri).map_err(|error| {
                    malformed_descriptor(format!(
                        "external row {row} blob_uri exceeds the persisted URI contract: {error}"
                    ))
                })?;
                url::Url::parse(blob_uri).map_err(|error| {
                    malformed_descriptor(format!(
                        "external row {row} blob_uri is not an absolute URI: {error}"
                    ))
                })?;
                // Lance's external reader substitutes the object size for size 0
                // but keeps the position, so offset > 0 with size 0 would read
                // past the object's end.
                if size == 0 && position != 0 {
                    return Err(malformed_descriptor(format!(
                        "external row {row} has offset {position} with size 0; a whole-object reference has offset 0"
                    )));
                }
                Ok(BlobDescriptor::External {
                    uri: blob_uri.to_owned(),
                    offset: position,
                    // Lance persists zero when an external length is unknown.
                    length: (size != 0).then_some(size),
                })
            }
            kind => Err(malformed_descriptor(format!(
                "row {row} has unknown Blob-v2 kind {kind}"
            ))),
        }
    }

    /// A file-relative sidecar id and the first byte after the referenced range.
    /// Classification validates the placement, sentinels and checked range first.
    pub(crate) fn sidecar_range_end(&self, row: usize) -> Result<Option<(u32, u64)>> {
        if let BlobDescriptor::Managed { length } = self.classify(row)? {
            let id = self.blob_ids.value(row);
            if id != 0 {
                return Ok(Some((id, self.positions.value(row) + length)));
            }
        }
        Ok(None)
    }

    /// Resolve a Managed reference against the file that holds the descriptor.
    /// An explicit base, including 0, wins over the file base. Classify every
    /// other row too, so a corrupt descriptor cannot look unreferenced.
    /// Logical reads still refuse these kinds through [`Self::classify`].
    pub(crate) fn managed_reference(
        &self,
        row: usize,
        file_base: Option<u32>,
    ) -> Result<Option<ManagedBlobReference<'a>>> {
        if row >= self.descriptions.len()
            || self.descriptions.is_null(row)
            || self.kinds.is_null(row)
        {
            return self.classify(row).map(|_| None);
        }
        let kind = self.kinds.value(row);
        if kind != BlobKind::Managed as u8 && kind != BlobKind::ManagedWithBase as u8 {
            return self.classify(row).map(|_| None);
        }
        if self.positions.is_null(row)
            || self.sizes.is_null(row)
            || self.blob_ids.is_null(row)
            || self.blob_uris.is_null(row)
        {
            return Err(malformed_descriptor(format!(
                "non-null Managed row {row} has a null child"
            )));
        }
        let path = self.blob_uris.value(row);
        let offset = self.positions.value(row);
        let size = self.sizes.value(row);
        lance_core::utils::blob::validate_managed_reference(path, offset, size)
            .map_err(|error| malformed_descriptor(format!("Managed row {row}: {error}")))?;
        let base_id = if kind == BlobKind::ManagedWithBase as u8 {
            Some(self.blob_ids.value(row))
        } else {
            file_base
        };
        Ok(Some(ManagedBlobReference {
            base_id,
            path,
            bytes: offset..offset + size,
        }))
    }

    /// Canonical payload identity of one descriptor row, qualified by the
    /// owning immutable data file. Equal identities reference identical stored
    /// bytes, so a comparator can skip payload I/O on equality; inequality
    /// proves nothing (compaction relocates identical bytes to a new file), so
    /// callers must byte-compare payloads before reporting a change.
    ///
    /// **A managed descriptor's fields are file-relative, not global.** Lance
    /// resolves managed (inline/packed/dedicated) bytes from the row's owning
    /// data file, then `position`/`size`/`blob_id` within it. So the identity
    /// must be qualified by *which* data file. It uses the file's stable path
    /// (`managed_data_file`) — a per-file v4 UUID Lance mints once and never
    /// rewrites; compaction, `Overwrite`, and per-branch writes all produce a
    /// NEW UUID. Unlike the numeric fragment id, this is globally unique: it
    /// does not restart at 0 on `Overwrite` and is not branch-local, so equal
    /// managed identities really do imply equal bytes across overwrites and
    /// branches. External references resolve by URI independently of physical
    /// placement, so their identity is source-independent. Null uses the
    /// classified state, never sentinel child values, so the two physical null
    /// encodings share one identity.
    ///
    /// `managed_data_file` is called only for a managed descriptor. A null or
    /// external identity names no file, and a fragment written before its Blob
    /// column was added has no data file for that column at all: Lance reads
    /// the column there as null.
    pub(crate) fn physical_identity<'path>(
        &self,
        row: usize,
        managed_data_file: impl FnOnce() -> Result<&'path str>,
    ) -> Result<BlobIdentity> {
        match self.classify(row)? {
            BlobDescriptor::Null => Ok(BlobIdentity::Null),
            BlobDescriptor::External {
                uri,
                offset,
                length,
            } => Ok(BlobIdentity::External(ExternalBlobRef {
                uri,
                offset,
                length,
            })),
            BlobDescriptor::Managed { length } => Ok(BlobIdentity::File {
                path: managed_data_file()?.to_owned(),
                kind: self.kinds.value(row),
                offset: self.positions.value(row),
                length,
                blob_id: self.blob_ids.value(row),
            }),
        }
    }
}

pub(crate) struct ResolvedBlobCell {
    pub(crate) table_key: String,
    pub(crate) stable_table_id: u64,
    pub(crate) table_incarnation_id: u64,
    pub(crate) stable_property_id: u64,
}

/// Find one entity's row in an opened table version and classify its Blob
/// cell from the descriptor alone, without opening any payload: the stable
/// row id and the descriptor, or `None` when no row has the id. A duplicate id
/// or a malformed descriptor is a Blob integrity failure.
pub(crate) async fn locate_blob_cell(
    dataset: &lance::Dataset,
    id_column: &str,
    cell: &BlobCell,
) -> Result<Option<(u64, BlobDescriptor)>> {
    let mut scanner = dataset.scan();
    scanner
        .project(&[cell.property.as_str()])
        .map_err(OmniError::storage)?;
    scanner.filter_expr(col(id_column).eq(lit(cell.id.clone())));
    scanner.blob_handling(BlobHandling::BlobsDescriptions);
    scanner.with_row_id();
    scanner.limit(Some(2), None).map_err(OmniError::storage)?;
    let batches = scanner
        .try_into_stream()
        .await
        .map_err(OmniError::storage)?
        .try_collect::<Vec<_>>()
        .await
        .map_err(OmniError::storage)?;

    let mut selected = None;
    for batch in &batches {
        let descriptions = batch
            .column_by_name(&cell.property)
            .and_then(|column| column.as_any().downcast_ref::<StructArray>())
            .ok_or_else(|| {
                OmniError::blob_integrity(format!(
                    "Blob property '{}.{}' did not scan as a Blob-v2 descriptor",
                    cell.type_name, cell.property
                ))
            })?;
        let row_ids = batch
            .column_by_name("_rowid")
            .and_then(|column| column.as_any().downcast_ref::<UInt64Array>())
            .ok_or_else(|| {
                OmniError::blob_integrity(format!(
                    "Blob lookup for '{}.{}' omitted its stable row id",
                    cell.type_name, cell.property
                ))
            })?;
        if descriptions.len() != row_ids.len() {
            return Err(OmniError::blob_integrity(format!(
                "Blob descriptor and stable-row-id cardinalities differ for '{}.{}'",
                cell.type_name, cell.property
            )));
        }
        let decoder = BlobDescriptorDecoder::try_new(descriptions)?;
        for row in 0..batch.num_rows() {
            if selected.is_some() {
                return Err(OmniError::blob_integrity(format!(
                    "entity id '{}' appears more than once in {} type '{}'",
                    cell.id,
                    entity_label(cell.entity),
                    cell.type_name
                )));
            }
            if row_ids.is_null(row) {
                return Err(OmniError::blob_integrity(format!(
                    "Blob lookup for '{}.{}' returned a null stable row id",
                    cell.type_name, cell.property
                )));
            }
            selected = Some((row_ids.value(row), decoder.classify(row)?));
        }
    }
    Ok(selected)
}

/// The strong validator of a managed cell in this exact opened table version:
/// table and property identity, the opened version, the row's stable id and
/// the transaction file named by the version's immutable manifest. A write
/// computes it from its own detached commit, a read from the version it opened,
/// and the two agree for the same version and row.
pub(crate) fn managed_blob_etag(
    dataset: &lance::Dataset,
    stable_table_id: u64,
    table_incarnation_id: u64,
    stable_property_id: u64,
    stable_row_id: u64,
    cell: &BlobCell,
) -> Result<BlobEtag> {
    let transaction_file =
        immutable_transaction_witness(dataset.manifest().transaction_file.as_deref(), cell)?;
    Ok(blob_etag(
        stable_table_id,
        table_incarnation_id,
        stable_property_id,
        dataset.version().version,
        stable_row_id,
        transaction_file,
    ))
}

decide_seam! {
    /// A Blob read has captured one exact graph snapshot and table authority,
    /// but has not opened the selected Lance table version yet. Tests replace
    /// a named branch here to prove a live read fails rather than retargeting.
    pub static BLOB_READ_POST_CAPTURE = ("blob_read.post_capture", Unreachable, [Fail]);
}

impl Omnigraph {
    /// Resolve and read one Blob cell against a branch or immutable snapshot.
    ///
    /// External references are returned descriptor-only, without policy
    /// evaluation, object-store setup, metadata probes, or payload reads.
    pub async fn read_blob_at(
        &self,
        target: impl Into<ReadTarget>,
        cell: BlobCell,
    ) -> Result<BlobRead> {
        let requested_target = target.into();
        let (resolved_target, catalog) = self.capture_read_view(requested_target.clone()).await?;
        let resolved_cell = resolve_blob_cell(&catalog, &cell)?;

        // Resolving an old commit reopens its persisted `(manifest branch,
        // version)`. A deleted and recreated named branch can reuse both, so
        // prove that the reopened graph snapshot still contains the requested
        // commit before trusting any of its table entries. Main snapshots are
        // checked too; this keeps the rule structural even though main cannot
        // undergo branch-name ABA.
        if matches!(requested_target, ReadTarget::Snapshot(_))
            && resolved_target
                .snapshot
                .graph_head(resolved_target.branch.as_deref())
                != resolved_target.graph_commit_id.as_deref()
        {
            return Err(OmniError::manifest(format!(
                "Blob property '{}.{}' has no persisted native-branch incarnation witness at the selected target",
                cell.type_name, cell.property
            )));
        }

        let entry = resolved_target
            .snapshot
            .dataset(&resolved_cell.table_key)
            .ok_or_else(|| {
                OmniError::manifest(format!(
                    "{} type '{}' is unavailable at the selected target",
                    entity_label(cell.entity),
                    cell.type_name
                ))
            })?;
        if entry.identity.stable_table_id != resolved_cell.stable_table_id
            || entry.identity.table_incarnation_id != resolved_cell.table_incarnation_id
        {
            return Err(OmniError::blob_integrity(format!(
                "selected dataset for {} type '{}' has identity {}, expected {:016x}:{:016x}",
                entity_label(cell.entity),
                cell.type_name,
                entry.identity,
                resolved_cell.stable_table_id,
                resolved_cell.table_incarnation_id
            )));
        }
        let expected_table_version = entry.published_dataset_version;
        let stable_table_id = entry.identity.stable_table_id;
        let table_incarnation_id = entry.identity.table_incarnation_id;

        fail(&BLOB_READ_POST_CAPTURE)?;

        let dataset = Arc::new(if entry.native_dataset_branch.is_some() {
            // Local filesystems provide no manifest e-tag, so the ordinary
            // live-read cache key cannot distinguish delete/recreate ABA at the
            // same named branch and numeric table version. Blob reads need a
            // coherent physical-incarnation witness; bypass the held handle for
            // named-native-branch tables and prove the graph ref again below.
            let fresh = crate::lance_access::statement_session(
                self.read_caches().session.store_registry(),
                0,
                0,
            );
            match open_dataset_entry(entry, self.uri(), Some(&fresh)).await {
                Ok(dataset) => dataset,
                Err(error @ OmniError::HistoricalVersionReclaimed { .. }) => {
                    // Incarnation-suffixed refs put a recreated branch on a new
                    // path, so a live-branch capture racing delete/recreate
                    // finds its fork gone rather than replaced. A fork whose
                    // ref is gone was reclaimed with its deleted branch: that
                    // is the incarnation refusal, not a retention gap. Absence
                    // is proven from the ref listing; any other failure keeps
                    // its own class.
                    let native = entry
                        .native_dataset_branch
                        .as_deref()
                        .expect("named-fork arm checked above");
                    let table_uri = self.storage().dataset_uri(&entry.dataset_path);
                    let root = self.storage().open_dataset_head(&table_uri, None).await?;
                    let refs = crate::branch_control::list_branch_contents(root.dataset()).await?;
                    if !refs.contains_key(native) {
                        return Err(OmniError::manifest(format!(
                            "Blob property '{}.{}' has no persisted native-branch incarnation witness at the selected target",
                            cell.type_name, cell.property
                        )));
                    }
                    return Err(error);
                }
                Err(error) => return Err(error),
            }
        } else {
            resolved_target
                .snapshot
                .open_lance_dataset(&resolved_cell.table_key)
                .await?
        });
        if entry.native_dataset_branch.is_some() {
            // A named Lance branch can be deleted and recreated at the same
            // path and numeric version. Neither the table counter nor Lance's
            // local manifest e-tag persist a branch-incarnation witness strong
            // enough to distinguish that ABA. Re-proving the effective current
            // graph head *after* the table open therefore covers both explicit
            // branch-owned snapshots and a live-branch capture racing
            // delete/recreate. A concurrent ordinary branch advance may also
            // make this read fail loudly; it never retargets.
            // This proof must bypass the handle's warm read coordinator: a
            // delete/recreate can reuse the same native path and version while
            // that coordinator still holds the old graph head. Control-plane
            // opens use the zero-cache Lance session, so this observes the
            // selected graph ref that exists now. Its effective head is exact
            // once materialized and inherited on a fresh fork.
            let live_branch = resolved_target.branch.as_deref().ok_or_else(|| {
                OmniError::blob_integrity(format!(
                    "selected named-branch dataset for {} type '{}' has no graph branch identity",
                    entity_label(cell.entity),
                    cell.type_name
                ))
            })?;
            let expected_graph_head = resolved_target.graph_commit_id.as_deref().ok_or_else(|| {
                OmniError::manifest(format!(
                    "Blob property '{}.{}' has no persisted native-branch incarnation witness at the selected target",
                    cell.type_name, cell.property
                ))
            })?;
            let live_coordinator = self.open_coordinator_for_branch(Some(live_branch)).await?;
            if live_coordinator.effective_graph_head().await?.as_deref()
                != Some(expected_graph_head)
            {
                return Err(OmniError::manifest(format!(
                    "Blob property '{}.{}' has no persisted native-branch incarnation witness at the selected target",
                    cell.type_name, cell.property
                )));
            }
        }
        // The version that has no transaction is compared with the schema of its own
        // commit. For a snapshot `catalog` is the current one, which can have other columns.
        let declared = if entry.version_metadata.transaction_uuid().is_none() {
            let (then, _) = self
                .accepted_catalog_for_snapshot(&resolved_target.snapshot)
                .await?;
            schema_for_table_key(&then, &entry.type_key)?
        } else {
            schema_for_table_key(&catalog, &resolved_cell.table_key)?
        };
        if !entry.witnesses(&dataset, &declared) {
            return Err(OmniError::blob_integrity(format!(
                "selected dataset for {} type '{}' opened a different Lance manifest incarnation at published dataset version {}",
                entity_label(cell.entity),
                cell.type_name,
                expected_table_version
            )));
        }

        let field = dataset.schema().field(&cell.property).ok_or_else(|| {
            OmniError::manifest(format!(
                "Blob property '{}.{}' is unavailable at the selected target",
                cell.type_name, cell.property
            ))
        })?;
        if !field.is_blob() {
            return Err(OmniError::blob_integrity(format!(
                "catalog Blob property '{}.{}' is not physically encoded as Blob-v2",
                cell.type_name, cell.property
            )));
        }
        match field
            .metadata
            .get(crate::db::STABLE_PROPERTY_ID_METADATA_KEY)
        {
            Some(persisted_id) => {
                let persisted_id = persisted_id.parse::<u64>().map_err(|error| {
                    OmniError::blob_integrity(format!(
                        "Blob property '{}.{}' has invalid persisted stable-property identity: {error}",
                        cell.type_name, cell.property
                    ))
                })?;
                if persisted_id != resolved_cell.stable_property_id {
                    return Err(OmniError::manifest(format!(
                        "Blob property '{}.{}' belongs to a different property lifetime at the selected target",
                        cell.type_name, cell.property
                    )));
                }
            }
            None if matches!(requested_target, ReadTarget::Snapshot(_)) => {
                // Pre-0.10 v6 tables did not persist stable property identity.
                // A snapshot at the exact current physical table version is
                // still covered by current-catalog validation.  Older physical
                // versions cannot prove that an identically-spelled field did
                // not cross a drop/re-add boundary, so fail closed instead of
                // inferring identity from Lance field ids or positions.
                let live_branch = resolved_target.branch.as_deref().unwrap_or("main");
                let (live_target, live_catalog) = self
                    .capture_read_view(ReadTarget::branch(live_branch))
                    .await?;
                let live_cell = resolve_blob_cell(&live_catalog, &cell)?;
                let live_entry = live_target
                    .snapshot
                    .dataset(&live_cell.table_key)
                    .ok_or_else(|| {
                        OmniError::manifest(format!(
                            "{} type '{}' is unavailable at the current branch head",
                            entity_label(cell.entity),
                            cell.type_name
                        ))
                    })?;
                if live_cell.stable_table_id != resolved_cell.stable_table_id
                    || live_cell.table_incarnation_id != resolved_cell.table_incarnation_id
                    || live_cell.stable_property_id != resolved_cell.stable_property_id
                    || !live_entry.same_physical_version(entry)
                {
                    return Err(OmniError::manifest(format!(
                        "Blob property '{}.{}' has no persisted property-lifetime witness at the selected target",
                        cell.type_name, cell.property
                    )));
                }
            }
            None => {}
        }

        let (stable_row_id, descriptor) =
            locate_blob_cell(&dataset, catalog.system_columns.id, &cell)
                .await?
                .ok_or_else(|| {
                    OmniError::manifest_not_found(format!(
                        "no {} '{}' with id '{}' found",
                        entity_label(cell.entity),
                        cell.type_name,
                        cell.id
                    ))
                })?;

        let content = match descriptor {
            BlobDescriptor::Null => {
                return Err(OmniError::manifest_not_found(format!(
                    "Blob property '{}.{}' is null for id '{}'",
                    cell.type_name, cell.property, cell.id
                )));
            }
            BlobDescriptor::External {
                uri,
                offset,
                length,
            } => BlobContent::External(ExternalBlobRef {
                uri,
                offset,
                length,
            }),
            BlobDescriptor::Managed { length } => {
                // Lance's branch identifier is resolved from the *current*
                // named ref and can change underneath an older pinned Dataset
                // after branch delete/recreate. The transaction-file identity
                // is stored in this exact immutable manifest and carries the
                // UUID of the transaction that produced this table version.
                let etag = managed_blob_etag(
                    &dataset,
                    stable_table_id,
                    table_incarnation_id,
                    resolved_cell.stable_property_id,
                    stable_row_id,
                    &cell,
                )?;
                let file =
                    ManagedFile::select(&dataset, &cell.property, &[(stable_row_id, length)])
                        .await?
                        .pop()
                        .ok_or_else(|| OmniError::blob_integrity("missing managed Blob handle"))?;
                BlobContent::Managed {
                    length,
                    etag,
                    reader: BlobReader {
                        _dataset: Arc::clone(&dataset),
                        _pin: resolved_target.snapshot.read_pin(),
                        file: Arc::new(file),
                    },
                }
            }
        };

        Ok(BlobRead {
            cell,
            resolved_target,
            content,
        })
    }
}

pub(crate) fn resolve_blob_cell(
    catalog: &omnigraph_compiler::catalog::Catalog,
    cell: &BlobCell,
) -> Result<ResolvedBlobCell> {
    let (table_prefix, blob_properties, stable_table_id, table_incarnation_id, property_id) =
        match cell.entity {
            EntityKind::Node => {
                let node = catalog.node_types.get(&cell.type_name).ok_or_else(|| {
                    OmniError::manifest(format!("unknown node type '{}'", cell.type_name))
                })?;
                (
                    "node",
                    &node.blob_properties,
                    catalog.node_type_id(&cell.type_name),
                    catalog.node_table_incarnation_id(&cell.type_name),
                    catalog.node_property_id(&cell.type_name, &cell.property),
                )
            }
            EntityKind::Edge => {
                let edge = catalog.edge_types.get(&cell.type_name).ok_or_else(|| {
                    OmniError::manifest(format!("unknown edge type '{}'", cell.type_name))
                })?;
                (
                    "edge",
                    &edge.blob_properties,
                    catalog.edge_type_id(&cell.type_name),
                    catalog.edge_table_incarnation_id(&cell.type_name),
                    catalog.edge_property_id(&cell.type_name, &cell.property),
                )
            }
        };

    if !blob_properties.contains(&cell.property) {
        return Err(OmniError::manifest(format!(
            "property '{}.{}' is not a Blob",
            cell.type_name, cell.property
        )));
    }
    let stable_table_id = stable_table_id.ok_or_else(|| {
        OmniError::blob_integrity(format!(
            "{} type '{}' lacks a stable type id",
            entity_label(cell.entity),
            cell.type_name
        ))
    })?;
    let table_incarnation_id = table_incarnation_id.ok_or_else(|| {
        OmniError::blob_integrity(format!(
            "{} type '{}' lacks a table incarnation id",
            entity_label(cell.entity),
            cell.type_name
        ))
    })?;
    let property_id = property_id.ok_or_else(|| {
        OmniError::blob_integrity(format!(
            "Blob property '{}.{}' lacks a stable property id",
            cell.type_name, cell.property
        ))
    })?;

    Ok(ResolvedBlobCell {
        table_key: format!("{table_prefix}:{}", cell.type_name),
        stable_table_id: stable_table_id.get(),
        table_incarnation_id: table_incarnation_id.get(),
        stable_property_id: property_id.get(),
    })
}

pub(crate) fn entity_label(kind: EntityKind) -> &'static str {
    match kind {
        EntityKind::Node => "node",
        EntityKind::Edge => "edge",
    }
}

fn immutable_transaction_witness<'a>(
    transaction_file: Option<&'a str>,
    cell: &BlobCell,
) -> Result<&'a str> {
    transaction_file
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            OmniError::blob_integrity(format!(
                "managed Blob '{}.{}' has no immutable Lance transaction witness",
                cell.type_name, cell.property
            ))
        })
}

fn blob_etag(
    stable_table_id: u64,
    table_incarnation_id: u64,
    stable_property_id: u64,
    table_version: u64,
    stable_row_id: u64,
    transaction_file: &str,
) -> BlobEtag {
    let mut digest = Sha256::new();
    digest.update(b"omnigraph/blob-etag/v1\0");
    for value in [
        stable_table_id,
        table_incarnation_id,
        stable_property_id,
        table_version,
        stable_row_id,
    ] {
        digest.update(value.to_be_bytes());
    }
    digest.update(
        u64::try_from(transaction_file.len())
            .unwrap_or(u64::MAX)
            .to_be_bytes(),
    );
    digest.update(transaction_file.as_bytes());
    let digest = digest.finalize();
    let mut value = String::with_capacity(34);
    value.push('"');
    for byte in digest.iter().take(16) {
        write!(&mut value, "{byte:02x}").expect("writing to String cannot fail");
    }
    value.push('"');
    BlobEtag(value)
}

fn malformed_descriptor(message: impl Into<String>) -> OmniError {
    OmniError::blob_integrity(format!("malformed Blob-v2 descriptor: {}", message.into()))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, StructArray};
    use arrow_schema::{Field, Fields};

    use super::*;

    fn assert_blob_integrity(error: OmniError, expected: &str) {
        match error {
            OmniError::BlobIntegrity { reason } => assert!(
                reason.contains(expected),
                "BlobIntegrity reason '{reason}' must contain '{expected}'"
            ),
            other => panic!("expected BlobIntegrity, got {other:?}"),
        }
    }

    #[test]
    fn blob_reader_is_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<BlobReader>();
    }

    #[test]
    fn blob_etag_v1_uses_big_endian_identity_components() {
        let etag = blob_etag(1, 2, 3, 4, 5, "6-00000000000000000000000000000007.txn");
        assert_eq!(etag.as_str(), "\"f0e89bc86388accc9a7877df658a1f1c\"");
        assert_eq!(etag.to_string(), etag.clone().into_string());
    }

    #[test]
    fn managed_blob_requires_an_immutable_transaction_witness() {
        let cell = BlobCell {
            entity: EntityKind::Node,
            type_name: "Document".to_string(),
            id: "doc-1".to_string(),
            property: "content".to_string(),
        };
        for missing in [None, Some("")] {
            assert_blob_integrity(
                immutable_transaction_witness(missing, &cell).unwrap_err(),
                "no immutable Lance transaction witness",
            );
        }
        assert_eq!(
            immutable_transaction_witness(Some("opaque-version-witness"), &cell).unwrap(),
            "opaque-version-witness"
        );
    }

    fn assert_external_uri_byte_limit(role: UriRole) {
        let prefix = "s3://bucket/base/";
        let limit = usize::try_from(EXTERNAL_BLOB_URI_MAX_BYTES).unwrap();
        let mut exact = String::with_capacity(limit + 1);
        exact.push_str(prefix);
        exact.push_str(&"a".repeat(limit - prefix.len()));
        assert_eq!(exact.len(), limit);
        NormalizedExternalUri::parse(&exact, role).unwrap();

        exact.push('a');
        let error = NormalizedExternalUri::parse(&exact, role).unwrap_err();
        assert!(matches!(
            error,
            OmniError::ResourceLimitExceeded {
                ref resource,
                limit: EXTERNAL_BLOB_URI_MAX_BYTES,
                actual,
            } if resource == EXTERNAL_BLOB_URI_BYTES_RESOURCE
                && actual == EXTERNAL_BLOB_URI_MAX_BYTES + 1
        ));
    }

    #[test]
    fn external_blob_base_uri_byte_limit_is_inclusive() {
        assert_external_uri_byte_limit(UriRole::Base);
    }

    #[test]
    fn external_blob_input_uri_byte_limit_is_inclusive() {
        assert_external_uri_byte_limit(UriRole::Input);
    }

    #[test]
    fn external_blob_policy_is_default_deny_and_uses_component_containment() {
        assert_eq!(ExternalBlobPolicy::default(), ExternalBlobPolicy::Deny);
        assert!(
            ExternalBlobPolicy::Deny
                .authorize("s3://bucket/allowed/object")
                .unwrap_err()
                .to_string()
                .contains("denied")
        );

        let policy = ExternalBlobPolicy::allow(vec![
            ExternalBlobBase::new(
                "s3://BUCKET/allowed",
                ExternalBlobExecutionScope::ServerSafe,
            )
            .unwrap(),
        ])
        .unwrap();
        assert_eq!(policy.bases()[0].uri(), "s3://bucket/allowed/");
        assert!(policy.authorize("s3://bucket/allowed").is_err());
        assert_eq!(
            policy
                .authorize("s3://bucket/allowed/%66ile")
                .unwrap()
                .as_str(),
            "s3://bucket/allowed/file"
        );
        assert!(policy.authorize("s3://bucket/allowed-child/file").is_err());
        assert!(policy.authorize("s3://other/allowed/file").is_err());
        assert!(policy.authorize("s3://bucket/allowed//file").is_err());
        assert!(policy.authorize("s3://bucket/allowed/%252Fescape").is_err());
    }

    #[test]
    fn external_blob_policy_rejects_credentials_ambiguity_and_overlapping_bases() {
        for uri in [
            " ",
            " s3://bucket/base",
            "s3://bucket/base ",
            "s3://user@bucket/base",
            "s3://bucket/base?token=secret",
            "s3://bucket/base#fragment",
            "s3://bucket/base/%2Fescape",
            "s3://bucket/base/%00escape",
            "s3://bucket/base//child",
            "s3://bucket/base/../escape",
            "s3://bucket/base/%2e%2e/escape",
            "s3://bucket/base/.%2E/escape",
        ] {
            assert!(
                ExternalBlobBase::new(uri, ExternalBlobExecutionScope::ServerSafe).is_err(),
                "{uri}"
            );
        }

        let parent =
            ExternalBlobBase::new("s3://bucket/base", ExternalBlobExecutionScope::ServerSafe)
                .unwrap();
        let child = ExternalBlobBase::new(
            "s3://bucket/base/child",
            ExternalBlobExecutionScope::EmbeddedOnly,
        )
        .unwrap();
        assert!(ExternalBlobPolicy::allow(vec![parent, child]).is_err());
    }

    #[test]
    fn external_blob_policy_keeps_file_embedded_only() {
        let directory = tempfile::tempdir().unwrap();
        let directory_uri = url::Url::from_directory_path(directory.path()).unwrap();
        let existing_error = ExternalBlobBase::new(
            directory_uri.as_str(),
            ExternalBlobExecutionScope::ServerSafe,
        )
        .unwrap_err();
        let unavailable_uri =
            url::Url::from_directory_path(directory.path().join("missing-server-safe-base"))
                .unwrap();
        let unavailable_error = ExternalBlobBase::new(
            unavailable_uri.as_str(),
            ExternalBlobExecutionScope::ServerSafe,
        )
        .unwrap_err();
        for error in [&existing_error, &unavailable_error] {
            assert!(matches!(
                error,
                OmniError::ExternalBlobPolicy { uri, reason }
                    if uri == "<redacted>"
                        && reason == "a server-safe external Blob base may not use file://"
            ));
        }
        assert_eq!(existing_error.to_string(), unavailable_error.to_string());
        let local = ExternalBlobBase::new(
            directory_uri.as_str(),
            ExternalBlobExecutionScope::EmbeddedOnly,
        )
        .unwrap();
        let policy = ExternalBlobPolicy::allow(vec![local]).unwrap();
        let object = directory.path().join("object");
        std::fs::write(&object, b"payload").unwrap();
        let object_uri = url::Url::from_file_path(object).unwrap();
        assert!(policy.authorize(object_uri.as_str()).is_ok());

        let child_directory = directory.path().join("child-directory");
        std::fs::create_dir(&child_directory).unwrap();
        let child_directory_uri = url::Url::from_directory_path(child_directory).unwrap();
        assert!(policy.authorize(child_directory_uri.as_str()).is_err());
        assert_eq!(policy.server_safe_only().unwrap(), ExternalBlobPolicy::Deny);

        // Server projection must not touch a persisted embedded-only path on
        // the server host. It is filtered before retained bases are validated.
        let unavailable_embedded = ExternalBlobPolicy::Allow {
            bases: vec![ExternalBlobBase {
                uri: "file:///definitely/not/present/omnigraph-blob-base/".to_string(),
                scope: ExternalBlobExecutionScope::EmbeddedOnly,
                canonical_uri: None,
            }],
        };
        assert_eq!(
            unavailable_embedded.server_safe_only().unwrap(),
            ExternalBlobPolicy::Deny
        );

        let missing = directory.path().join("missing");
        let missing_uri = url::Url::from_directory_path(missing).unwrap();
        assert!(
            ExternalBlobBase::new(
                missing_uri.as_str(),
                ExternalBlobExecutionScope::EmbeddedOnly,
            )
            .is_err()
        );
        let plain_file = directory.path().join("not-a-directory");
        std::fs::write(&plain_file, b"payload").unwrap();
        let plain_file_uri = url::Url::from_file_path(plain_file).unwrap();
        assert!(
            ExternalBlobBase::new(
                plain_file_uri.as_str(),
                ExternalBlobExecutionScope::EmbeddedOnly,
            )
            .is_err()
        );
    }

    fn assert_overlaps_storage_root(result: std::result::Result<(), StorageRootConflict>) {
        let conflict = result.expect_err("expected an overlap refusal");
        assert!(
            matches!(conflict, StorageRootConflict::Overlap { .. }),
            "expected an overlap refusal, got {conflict:?}"
        );
        match conflict.into_error() {
            OmniError::ExternalBlobPolicy { uri, reason } => {
                assert_eq!(uri, "<redacted>");
                assert!(
                    reason.contains("overlaps an Omnigraph storage root"),
                    "unexpected reason: {reason}"
                );
            }
            other => panic!("expected a policy error, got {other:?}"),
        }
    }

    fn assert_uncomparable_storage_root(result: std::result::Result<(), StorageRootConflict>) {
        let conflict = result.expect_err("expected an uncomparable-root refusal");
        assert!(
            matches!(conflict, StorageRootConflict::UncomparableRoot { .. }),
            "expected an uncomparable-root refusal, got {conflict:?}"
        );
        let message = conflict.to_string();
        assert!(
            message.contains("storage root cannot be compared") && !message.contains("overlaps"),
            "{message}"
        );
    }

    /// Every URI scheme [`NormalizedExternalUri::parse`] admits for a base;
    /// `storage_root_forms` must yield comparable forms for a root in each.
    const EXTERNAL_BASE_SCHEMES: [&str; 2] = ["s3", "file"];

    #[test]
    fn storage_root_forms_cover_every_base_scheme() {
        let directory = tempfile::tempdir().unwrap();
        let file_root = url::Url::from_directory_path(directory.path()).unwrap();
        for scheme in EXTERNAL_BASE_SCHEMES {
            let root = match scheme {
                "s3" => "s3://bucket/cluster".to_string(),
                "file" => file_root.to_string(),
                other => panic!("no storage root sample for base scheme '{other}'"),
            };
            assert!(
                !NormalizedExternalUri::storage_root_forms(&root, scheme)
                    .unwrap()
                    .is_empty(),
                "a '{scheme}' storage root must yield comparable forms"
            );
            for other in EXTERNAL_BASE_SCHEMES
                .iter()
                .filter(|other| **other != scheme)
            {
                assert!(
                    NormalizedExternalUri::storage_root_forms(&root, other)
                        .unwrap()
                        .is_empty(),
                    "a '{other}' base cannot name a '{scheme}' storage root"
                );
            }
        }
        for root in ["s3://b", "s3://b/", "s3://b/c"] {
            assert_eq!(
                NormalizedExternalUri::storage_root_forms(root, "s3")
                    .unwrap()
                    .len(),
                1,
                "{root}"
            );
        }
        for scheme in EXTERNAL_BASE_SCHEMES {
            for root in [
                "az://container/c",
                "gs://bucket/graph",
                "memory://graph",
                "shared-memory://universe/g",
            ] {
                assert!(
                    NormalizedExternalUri::storage_root_forms(root, scheme)
                        .unwrap()
                        .is_empty(),
                    "{root}"
                );
            }
            for root in ["og://graph", "S3://bucket/graph"] {
                assert!(
                    matches!(
                        NormalizedExternalUri::storage_root_forms(root, scheme),
                        Err(UncomparableStorageRoot)
                    ),
                    "{root}: a scheme the storage layer does not recognize must fail closed"
                );
            }
        }
    }

    /// An absolute local path may contain `://`: `/tmp/og://graph` names the
    /// directory `graph` inside a directory literally called `og:`. It is a
    /// local root, compared like any other, not a URI with scheme `/tmp/og`.
    #[test]
    fn external_blob_base_must_be_disjoint_from_local_root_spelled_with_scheme_separator() {
        let directory = tempfile::tempdir().unwrap();
        let colon_dir = directory.path().join("og:");
        let graph = colon_dir.join("graph");
        let external = directory.path().join("external");
        std::fs::create_dir_all(&graph).unwrap();
        std::fs::create_dir_all(&external).unwrap();
        let root = format!("{}/og://graph", directory.path().display());
        assert!(root.contains("://"));
        assert!(
            !NormalizedExternalUri::storage_root_forms(&root, "file")
                .unwrap()
                .is_empty()
        );
        let base = |path: &std::path::Path| {
            ExternalBlobBase::new(
                url::Url::from_directory_path(path).unwrap().as_str(),
                ExternalBlobExecutionScope::EmbeddedOnly,
            )
            .unwrap()
        };
        for overlapping in [directory.path(), colon_dir.as_path(), graph.as_path()] {
            assert_overlaps_storage_root(
                base(overlapping).ensure_disjoint_from_storage_root(&root),
            );
        }
        base(&external)
            .ensure_disjoint_from_storage_root(&root)
            .unwrap();
    }

    #[test]
    fn external_blob_base_must_be_disjoint_from_s3_storage_roots() {
        let base =
            |uri: &str| ExternalBlobBase::new(uri, ExternalBlobExecutionScope::ServerSafe).unwrap();
        for (uri, root) in [
            ("s3://b/", "s3://b/c"),
            ("s3://b/c/", "s3://b"),
            ("s3://b/anything/", "s3://b/"),
            ("s3://b/c/graphs/x.omni/", "s3://b/c"),
            ("s3://b/c/__cluster/", "s3://b/c/"),
            ("s3://B/c/graphs/", "s3://b/c"),
        ] {
            assert_overlaps_storage_root(base(uri).ensure_disjoint_from_storage_root(root));
        }
        for (uri, root) in [
            ("s3://b/c-external/", "s3://b/c"),
            ("s3://other/c/", "s3://b/c"),
            ("s3://b/c/", "az://b/c"),
        ] {
            base(uri).ensure_disjoint_from_storage_root(root).unwrap();
        }
        let policy = ExternalBlobPolicy::allow(vec![
            base("s3://b/c-external/"),
            base("s3://b/c/graphs/x.omni/"),
        ])
        .unwrap();
        assert_overlaps_storage_root(policy.ensure_disjoint_from_storage_root("s3://b/c"));
        ExternalBlobPolicy::Deny
            .ensure_disjoint_from_storage_root("s3://b/c")
            .unwrap();
    }

    #[test]
    fn external_blob_base_must_be_disjoint_from_local_storage_roots() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("cluster");
        let external = directory.path().join("cluster-external");
        std::fs::create_dir_all(root.join("graphs").join("x.omni")).unwrap();
        std::fs::create_dir_all(&external).unwrap();
        let base = |path: &std::path::Path| {
            ExternalBlobBase::new(
                url::Url::from_directory_path(path).unwrap().as_str(),
                ExternalBlobExecutionScope::EmbeddedOnly,
            )
            .unwrap()
        };
        let plain_root = root.to_str().unwrap();
        let file_root = url::Url::from_directory_path(&root).unwrap().to_string();
        let dotted_root = format!("{}/graphs/../", root.display());
        for storage_root in [plain_root, file_root.as_str(), dotted_root.as_str()] {
            for overlapping in [
                directory.path().to_path_buf(),
                root.clone(),
                root.join("graphs").join("x.omni"),
            ] {
                assert_overlaps_storage_root(
                    base(&overlapping).ensure_disjoint_from_storage_root(storage_root),
                );
            }
            base(&external)
                .ensure_disjoint_from_storage_root(storage_root)
                .unwrap();
        }
        // A root that does not exist yet still compares through its existing
        // ancestors.
        let future_root = directory.path().join("future").join("graph.omni");
        assert_overlaps_storage_root(
            base(directory.path()).ensure_disjoint_from_storage_root(future_root.to_str().unwrap()),
        );
        base(&external)
            .ensure_disjoint_from_storage_root(future_root.to_str().unwrap())
            .unwrap();
    }

    fn embedded_base(path: &std::path::Path) -> ExternalBlobBase {
        ExternalBlobBase::new(
            url::Url::from_directory_path(path).unwrap().as_str(),
            ExternalBlobExecutionScope::EmbeddedOnly,
        )
        .unwrap()
    }

    fn server_base(uri: &str) -> ExternalBlobBase {
        ExternalBlobBase::new(uri, ExternalBlobExecutionScope::ServerSafe).unwrap()
    }

    /// The storage adapter folds `..` lexically, so `<dir>/link/../cluster`
    /// is written at `<dir>/cluster` whatever `link` points to.
    #[cfg(unix)]
    #[test]
    fn local_root_spelled_through_symlink_and_parent_is_compared_where_storage_writes() {
        let directory = tempfile::tempdir().unwrap();
        let cluster = directory.path().join("cluster");
        let link_target = directory.path().join("volume").join("sub");
        let physical_sibling = directory.path().join("volume").join("cluster");
        for path in [&cluster, &link_target, &physical_sibling] {
            std::fs::create_dir_all(path).unwrap();
        }
        std::os::unix::fs::symlink(&link_target, directory.path().join("link")).unwrap();
        let root = format!("{}/link/../cluster", directory.path().display());

        assert_overlaps_storage_root(
            embedded_base(&cluster).ensure_disjoint_from_storage_root(&root),
        );
        embedded_base(&physical_sibling)
            .ensure_disjoint_from_storage_root(&root)
            .unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn local_root_behind_a_symlink_loop_is_uncomparable() {
        let directory = tempfile::tempdir().unwrap();
        let external = directory.path().join("external");
        std::fs::create_dir_all(&external).unwrap();
        let looped = directory.path().join("loop");
        std::os::unix::fs::symlink(&looped, &looped).unwrap();
        let root = looped.join("cluster");

        assert_uncomparable_storage_root(
            embedded_base(&external).ensure_disjoint_from_storage_root(root.to_str().unwrap()),
        );
    }

    #[test]
    fn base_whose_scheme_cannot_name_the_root_storage_kind_is_disjoint() {
        let directory = tempfile::tempdir().unwrap();
        let percent_root = directory.path().join("a%b").join("cluster");
        server_base("s3://bucket/assets/")
            .ensure_disjoint_from_storage_root(percent_root.to_str().unwrap())
            .unwrap();
        embedded_base(directory.path())
            .ensure_disjoint_from_storage_root("s3://b/a//c")
            .unwrap();
    }

    /// A base may not hold a percent sign or an empty component, so no `file`
    /// base lies under `<dir>/a%b` and the refused bases are an ancestor of
    /// the local root and bases beside the S3 root.
    #[test]
    fn same_kind_root_without_a_comparable_form_is_uncomparable() {
        let directory = tempfile::tempdir().unwrap();
        let percent_root = directory.path().join("a%b").join("cluster");
        assert_uncomparable_storage_root(
            embedded_base(directory.path())
                .ensure_disjoint_from_storage_root(percent_root.to_str().unwrap()),
        );
        for base in ["s3://b/a/", "s3://b/elsewhere/", "s3://other/a/"] {
            assert_uncomparable_storage_root(
                server_base(base).ensure_disjoint_from_storage_root("s3://b/a//c"),
            );
        }
        let policy = ExternalBlobPolicy::allow(vec![server_base("s3://b/elsewhere/")]).unwrap();
        assert_uncomparable_storage_root(policy.ensure_disjoint_from_storage_root("s3://b/a//c"));
    }

    #[test]
    fn invalid_policy_is_not_reported_as_a_storage_root_conflict() {
        let unvalidated = ExternalBlobPolicy::Allow { bases: Vec::new() };
        assert!(matches!(
            unvalidated.ensure_disjoint_from_storage_root("s3://b/c"),
            Err(StorageRootConflict::InvalidPolicy(
                OmniError::ExternalBlobPolicy { .. }
            ))
        ));
        let unparsable = ExternalBlobBase {
            uri: "s3://b/c//d/".to_string(),
            scope: ExternalBlobExecutionScope::ServerSafe,
            canonical_uri: None,
        };
        assert!(matches!(
            unparsable.ensure_disjoint_from_storage_root("s3://b/c"),
            Err(StorageRootConflict::InvalidPolicy(_))
        ));
    }

    #[cfg(unix)]
    #[test]
    fn external_blob_file_policy_rejects_symlink_escape() {
        use std::os::unix::fs::symlink;

        let allowed = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let outside_object = outside.path().join("secret");
        std::fs::write(&outside_object, b"secret").unwrap();
        let link = allowed.path().join("escape");
        symlink(&outside_object, &link).unwrap();

        let base_uri = url::Url::from_directory_path(allowed.path()).unwrap();
        let policy = ExternalBlobPolicy::allow(vec![
            ExternalBlobBase::new(base_uri.as_str(), ExternalBlobExecutionScope::EmbeddedOnly)
                .unwrap(),
        ])
        .unwrap();
        let link_uri = url::Url::from_file_path(link).unwrap();
        assert!(policy.authorize(link_uri.as_str()).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn external_blob_file_policy_rejects_special_files() {
        use std::os::unix::net::UnixListener;

        let allowed = tempfile::tempdir().unwrap();
        let socket = allowed.path().join("socket");
        let _listener = UnixListener::bind(&socket).unwrap();
        let base_uri = url::Url::from_directory_path(allowed.path()).unwrap();
        let policy = ExternalBlobPolicy::allow(vec![
            ExternalBlobBase::new(base_uri.as_str(), ExternalBlobExecutionScope::EmbeddedOnly)
                .unwrap(),
        ])
        .unwrap();
        let socket_uri = url::Url::from_file_path(socket).unwrap();

        assert!(policy.authorize(socket_uri.as_str()).is_err());
    }

    fn fields() -> Fields {
        Fields::from(vec![
            Field::new("kind", DataType::UInt8, false),
            Field::new("position", DataType::UInt64, false),
            Field::new("size", DataType::UInt64, false),
            Field::new("blob_id", DataType::UInt32, false),
            Field::new("blob_uri", DataType::Utf8, false),
        ])
    }

    fn descriptor(
        kind: Option<u8>,
        position: Option<u64>,
        size: Option<u64>,
        blob_id: Option<u32>,
        blob_uri: Option<&str>,
    ) -> StructArray {
        StructArray::new(
            fields(),
            vec![
                Arc::new(UInt8Array::from(vec![kind])) as ArrayRef,
                Arc::new(UInt64Array::from(vec![position])) as ArrayRef,
                Arc::new(UInt64Array::from(vec![size])) as ArrayRef,
                Arc::new(UInt32Array::from(vec![blob_id])) as ArrayRef,
                Arc::new(StringArray::from(vec![blob_uri])) as ArrayRef,
            ],
            None,
        )
    }

    #[test]
    fn parent_validity_is_the_only_null_authority() {
        let null = StructArray::new_null(fields(), 1);
        let decoder = BlobDescriptorDecoder::try_new(&null).unwrap();
        assert_eq!(decoder.classify(0).unwrap(), BlobDescriptor::Null);

        // A child-level null representation cannot become a second logical
        // null encoding. Safe Arrow construction requires such a child to be
        // declared nullable, and the decoder rejects that non-v2 shape before
        // any row can be classified.
        let nullable_fields = Fields::from(vec![
            Field::new("kind", DataType::UInt8, true),
            Field::new("position", DataType::UInt64, false),
            Field::new("size", DataType::UInt64, false),
            Field::new("blob_id", DataType::UInt32, false),
            Field::new("blob_uri", DataType::Utf8, false),
        ]);
        let child_null = StructArray::new(
            nullable_fields,
            vec![
                Arc::new(UInt8Array::from(vec![None])) as ArrayRef,
                Arc::new(UInt64Array::from(vec![0])) as ArrayRef,
                Arc::new(UInt64Array::from(vec![0])) as ArrayRef,
                Arc::new(UInt32Array::from(vec![0])) as ArrayRef,
                Arc::new(StringArray::from(vec![""])) as ArrayRef,
            ],
            None,
        );
        assert_blob_integrity(
            BlobDescriptorDecoder::try_new(&child_null).unwrap_err(),
            "expected exact children",
        );
    }

    #[test]
    fn non_null_empty_is_managed_and_all_v2_kinds_are_classified() {
        for kind in 0..=2 {
            let blob_id = if kind == 0 { 0 } else { 1 };
            let descriptions = descriptor(Some(kind), Some(0), Some(0), Some(blob_id), Some(""));
            let decoder = BlobDescriptorDecoder::try_new(&descriptions).unwrap();
            assert_eq!(
                decoder.classify(0).unwrap(),
                BlobDescriptor::Managed { length: 0 },
                "kind {kind}"
            );
        }

        let external = descriptor(
            Some(3),
            Some(4),
            Some(8),
            Some(0),
            Some("s3://bucket/object"),
        );
        let decoder = BlobDescriptorDecoder::try_new(&external).unwrap();
        assert_eq!(
            decoder.classify(0).unwrap(),
            BlobDescriptor::External {
                uri: "s3://bucket/object".to_owned(),
                offset: 4,
                length: Some(8),
            }
        );

        let unknown_length =
            descriptor(Some(3), Some(0), Some(0), Some(0), Some("file:///tmp/blob"));
        let decoder = BlobDescriptorDecoder::try_new(&unknown_length).unwrap();
        assert_eq!(
            decoder.classify(0).unwrap(),
            BlobDescriptor::External {
                uri: "file:///tmp/blob".to_owned(),
                offset: 0,
                length: None,
            }
        );
    }

    /// Only a managed identity names its owning data file. A null or external
    /// descriptor never asks for one, since a fragment written before its Blob
    /// column was added has none; a managed descriptor whose file cannot be
    /// resolved keeps the resolver's integrity error.
    #[test]
    fn physical_identity_resolves_a_data_file_only_for_managed_descriptors() {
        let no_file =
            || -> Result<&'static str> { panic!("a null or external identity names no data file") };
        let null = StructArray::new_null(fields(), 1);
        assert_eq!(
            BlobDescriptorDecoder::try_new(&null)
                .unwrap()
                .physical_identity(0, no_file)
                .unwrap(),
            BlobIdentity::Null
        );
        let external = descriptor(
            Some(3),
            Some(4),
            Some(8),
            Some(0),
            Some("s3://bucket/object"),
        );
        assert_eq!(
            BlobDescriptorDecoder::try_new(&external)
                .unwrap()
                .physical_identity(0, no_file)
                .unwrap(),
            BlobIdentity::External(ExternalBlobRef {
                uri: "s3://bucket/object".into(),
                offset: 4,
                length: Some(8)
            })
        );

        let managed = descriptor(Some(1), Some(16), Some(8), Some(2), Some(""));
        let decoder = BlobDescriptorDecoder::try_new(&managed).unwrap();
        assert_eq!(
            decoder.physical_identity(0, || Ok("a.lance")).unwrap(),
            BlobIdentity::File {
                path: "a.lance".into(),
                kind: 1,
                offset: 16,
                length: 8,
                blob_id: 2
            }
        );
        assert_blob_integrity(
            decoder
                .physical_identity(0, || {
                    Err(OmniError::blob_integrity(
                        "fragment 0 has no data file for blob field 3",
                    ))
                })
                .unwrap_err(),
            "has no data file",
        );
    }

    #[test]
    fn exact_v2_shape_unknown_kind_bounds_and_arithmetic_fail_closed() {
        for index in 0..5 {
            let mut wrong_fields = fields().iter().cloned().collect::<Vec<_>>();
            let field = wrong_fields[index].as_ref();
            wrong_fields[index] = Arc::new(Field::new(
                format!("wrong_{index}"),
                field.data_type().clone(),
                false,
            ));
            let values: Vec<ArrayRef> = vec![
                Arc::new(UInt8Array::from(vec![0])),
                Arc::new(UInt64Array::from(vec![0])),
                Arc::new(UInt64Array::from(vec![0])),
                Arc::new(UInt32Array::from(vec![0])),
                Arc::new(StringArray::from(vec![""])),
            ];
            let wrong = StructArray::new(Fields::from(wrong_fields), values, None);
            assert!(
                BlobDescriptorDecoder::try_new(&wrong).is_err(),
                "child {index}"
            );
        }

        let wrong_type_fields = Fields::from(vec![
            Field::new("kind", DataType::UInt8, false),
            Field::new("position", DataType::UInt64, false),
            Field::new("size", DataType::UInt32, false),
            Field::new("blob_id", DataType::UInt32, false),
            Field::new("blob_uri", DataType::Utf8, false),
        ]);
        let wrong_type = StructArray::new(
            wrong_type_fields,
            vec![
                Arc::new(UInt8Array::from(vec![0])) as ArrayRef,
                Arc::new(UInt64Array::from(vec![0])) as ArrayRef,
                Arc::new(UInt32Array::from(vec![0])) as ArrayRef,
                Arc::new(UInt32Array::from(vec![0])) as ArrayRef,
                Arc::new(StringArray::from(vec![""])) as ArrayRef,
            ],
            None,
        );
        assert_blob_integrity(
            BlobDescriptorDecoder::try_new(&wrong_type).unwrap_err(),
            "expected exact children",
        );

        let missing_child = StructArray::new(
            Fields::from(fields().iter().take(4).cloned().collect::<Vec<_>>()),
            vec![
                Arc::new(UInt8Array::from(vec![0])) as ArrayRef,
                Arc::new(UInt64Array::from(vec![0])) as ArrayRef,
                Arc::new(UInt64Array::from(vec![0])) as ArrayRef,
                Arc::new(UInt32Array::from(vec![0])) as ArrayRef,
            ],
            None,
        );
        assert_blob_integrity(
            BlobDescriptorDecoder::try_new(&missing_child).unwrap_err(),
            "expected exact children",
        );

        let unknown = descriptor(Some(4), Some(0), Some(0), Some(0), Some(""));
        let decoder = BlobDescriptorDecoder::try_new(&unknown).unwrap();
        assert_blob_integrity(decoder.classify(0).unwrap_err(), "unknown");

        let overflow = descriptor(Some(0), Some(u64::MAX), Some(1), Some(0), Some(""));
        let decoder = BlobDescriptorDecoder::try_new(&overflow).unwrap();
        assert_blob_integrity(decoder.classify(0).unwrap_err(), "overflows");
        assert_blob_integrity(decoder.classify(1).unwrap_err(), "outside");

        let offset_without_length =
            descriptor(Some(3), Some(4), Some(0), Some(0), Some("s3://b/o"));
        let decoder = BlobDescriptorDecoder::try_new(&offset_without_length).unwrap();
        assert_blob_integrity(
            decoder.classify(0).unwrap_err(),
            "external row 0 has offset 4 with size 0",
        );
    }

    #[test]
    fn whole_object_uri_refuses_a_ranged_descriptor_without_naming_it() {
        let whole = ExternalBlobRef {
            uri: "s3://bucket/object".to_string(),
            offset: 0,
            length: None,
        };
        assert_eq!(whole.whole_object_uri().unwrap(), "s3://bucket/object");
        for (offset, length, display) in [
            (
                4,
                Some(8),
                "ranged external Blob descriptor (offset 4, length 8)",
            ),
            (
                4,
                None,
                "ranged external Blob descriptor (offset 4, no recorded length)",
            ),
            (
                0,
                Some(8),
                "ranged external Blob descriptor (offset 0, length 8)",
            ),
        ] {
            let ranged = ExternalBlobRef {
                uri: "s3://user:secret@bucket/object?signature=private".to_string(),
                offset,
                length,
            };
            let refused = ranged.whole_object_uri().unwrap_err();
            assert_eq!(refused, RangedExternalBlob { offset, length });
            let message = refused.to_string();
            assert_eq!(message, display);
            assert!(!message.contains("secret") && !message.contains("bucket"));
        }
    }

    #[test]
    fn managed_references_name_their_object_and_fail_closed() {
        let adopted = descriptor(Some(4), Some(2), Some(3), Some(0), Some("data/a/1.blob"));
        let decoder = BlobDescriptorDecoder::try_new(&adopted).unwrap();
        assert_eq!(
            decoder.managed_reference(0, None).unwrap(),
            Some(ManagedBlobReference {
                base_id: None,
                path: "data/a/1.blob",
                bytes: 2..5
            })
        );
        assert_eq!(
            decoder
                .managed_reference(0, Some(9))
                .unwrap()
                .unwrap()
                .base_id,
            Some(9)
        );
        // Reads and writes still refuse the kind.
        assert!(decoder.classify(0).is_err());
        let based = descriptor(Some(5), Some(0), Some(3), Some(7), Some("_blobs/x.blob"));
        let decoder = BlobDescriptorDecoder::try_new(&based).unwrap();
        assert_eq!(
            decoder.managed_reference(0, Some(9)).unwrap(),
            Some(ManagedBlobReference {
                base_id: Some(7),
                path: "_blobs/x.blob",
                bytes: 0..3
            })
        );
        for uri in [
            "",
            "/abs.blob",
            "data/../x.blob",
            "s3://b/x.blob",
            "data//x.blob",
        ] {
            let bad = descriptor(Some(4), Some(0), Some(1), Some(0), Some(uri));
            let decoder = BlobDescriptorDecoder::try_new(&bad).unwrap();
            assert!(decoder.managed_reference(0, None).is_err(), "{uri:?}");
        }
        let zero = descriptor(
            Some(5),
            Some(u64::MAX),
            Some(0),
            Some(0),
            Some("_blobs/x.blob"),
        );
        let decoder = BlobDescriptorDecoder::try_new(&zero).unwrap();
        assert_eq!(
            decoder.managed_reference(0, Some(9)).unwrap(),
            Some(ManagedBlobReference {
                base_id: Some(0),
                path: "_blobs/x.blob",
                bytes: u64::MAX..u64::MAX
            })
        );
        assert!(decoder.managed_reference(1, None).is_err());
        let overflow = descriptor(Some(4), Some(u64::MAX), Some(1), Some(0), Some("_blobs/x"));
        let decoder = BlobDescriptorDecoder::try_new(&overflow).unwrap();
        assert!(decoder.managed_reference(0, None).is_err());
        let packed = descriptor(Some(1), Some(0), Some(4), Some(1), Some(""));
        let decoder = BlobDescriptorDecoder::try_new(&packed).unwrap();
        assert_eq!(decoder.managed_reference(0, None).unwrap(), None);
        let unknown = descriptor(Some(6), Some(0), Some(1), Some(0), Some(""));
        let decoder = BlobDescriptorDecoder::try_new(&unknown).unwrap();
        assert!(decoder.managed_reference(0, None).is_err());
    }

    #[test]
    fn managed_and_external_uri_invariants_fail_closed() {
        let inline_with_sidecar_id = descriptor(Some(0), Some(0), Some(1), Some(9), Some(""));
        let decoder = BlobDescriptorDecoder::try_new(&inline_with_sidecar_id).unwrap();
        assert_blob_integrity(
            decoder.classify(0).unwrap_err(),
            "inline row 0 uses nonzero blob_id",
        );

        for kind in [1, 2] {
            let reserved_id = descriptor(Some(kind), Some(0), Some(1), Some(0), Some(""));
            let decoder = BlobDescriptorDecoder::try_new(&reserved_id).unwrap();
            let error = decoder.classify(0).unwrap_err().to_string();
            assert!(
                error.contains("reserved blob_id 0"),
                "managed kind {kind}: {error}"
            );
        }

        let dedicated_with_position = descriptor(Some(2), Some(7), Some(1), Some(9), Some(""));
        let decoder = BlobDescriptorDecoder::try_new(&dedicated_with_position).unwrap();
        assert_blob_integrity(
            decoder.classify(0).unwrap_err(),
            "dedicated row 0 uses nonzero position",
        );
        let managed_uri = descriptor(
            Some(0),
            Some(0),
            Some(1),
            Some(0),
            Some("s3://bucket/not-managed"),
        );
        let decoder = BlobDescriptorDecoder::try_new(&managed_uri).unwrap();
        assert!(
            decoder
                .classify(0)
                .unwrap_err()
                .to_string()
                .contains("non-empty blob_uri")
        );

        let base_relative = descriptor(Some(3), Some(0), Some(0), Some(7), Some("object.bin"));
        let decoder = BlobDescriptorDecoder::try_new(&base_relative).unwrap();
        assert!(
            decoder
                .classify(0)
                .unwrap_err()
                .to_string()
                .contains("base-relative")
        );

        let relative = descriptor(
            Some(3),
            Some(0),
            Some(0),
            Some(0),
            Some("relative/object.bin"),
        );
        let decoder = BlobDescriptorDecoder::try_new(&relative).unwrap();
        assert!(
            decoder
                .classify(0)
                .unwrap_err()
                .to_string()
                .contains("absolute URI")
        );

        let prefix = "s3://bucket/";
        let oversized = format!(
            "{prefix}{}",
            "x".repeat(EXTERNAL_BLOB_URI_MAX_BYTES as usize + 1 - prefix.len())
        );
        let descriptor = descriptor(Some(3), Some(0), Some(0), Some(0), Some(&oversized));
        let decoder = BlobDescriptorDecoder::try_new(&descriptor).unwrap();
        let error = decoder.classify(0).unwrap_err();
        assert!(error.to_string().contains("malformed Blob-v2 descriptor"));
        assert_blob_integrity(error, "persisted URI contract");
    }
}

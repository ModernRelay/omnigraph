use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::env;
use std::fmt::{self, Debug};
use std::path::{Component, Path, PathBuf};
use std::str::FromStr;
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use futures::TryStreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::azure::{AzureConfigKey, MicrosoftAzureBuilder};
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::prefix::PrefixStore;
use object_store::{DynObjectStore, GetOptions, ObjectStore, ObjectStoreExt, PutMode, PutPayload};
use url::Url;

use thiserror::Error;

mod binding;
pub use binding::{CapturedStorageBinding, StorageDestination, storage_handle_for_binding};

mod gcs;
pub use gcs::gcs_lance_storage_options;

mod scoped;
pub use scoped::{OWNED_STORE_NAME, StorageIoScope};

pub mod conditional;
use conditional::{Answer, ConditionalRequest, Resolution, Step};
pub use conditional::{CONDITIONAL_REQUEST_REISSUES, RequestClient};

mod read_through;
#[cfg(any(test, feature = "test-util"))]
pub mod read_through_contract;
pub use read_through::{FrozenDirectory, ReadThroughMount, ReadThroughStore};

#[cfg(any(test, feature = "dst"))]
pub mod simulated_bucket;

pub type Result<T> = std::result::Result<T, StorageError>;

/// The typed condition established at a storage-substrate boundary.
///
/// This classifies the evidence carried by the failure. It does not say
/// whether an operation is safe to replay; that decision remains local to the
/// operation that can prove its effect boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageFailureKind {
    /// Positive evidence of timeout, throttling, cancellation, or transport
    /// interruption.
    Transient,
    /// Authentication, permission, unsupported operation, malformed
    /// input/location, or an operator-actionable capacity constraint.
    Configuration,
    /// The requested object, dataset, ref, version, index, or namespace entity
    /// is absent.
    NotFound,
    /// An already-exists, not-modified, CAS/concurrency, stale-authority, or
    /// fenced-authority condition requires state to be re-evaluated.
    Precondition,
    /// Positive evidence of corruption, an invariant failure, panic, or a
    /// substrate-internal failure.
    Permanent,
    /// Typed evidence is insufficient. Neither retry nor permanent escalation
    /// is implied.
    Unknown,
}

/// A classified storage failure whose message is already the complete
/// operator-facing diagnostic.
#[derive(Debug, Clone, Error, PartialEq, Eq)]
#[error("{message}")]
pub struct StorageFailure {
    pub kind: StorageFailureKind,
    pub message: String,
}

impl StorageFailure {
    pub fn new(kind: StorageFailureKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    /// True only for positive transient evidence. This is not a replay
    /// decision.
    pub fn is_transient(&self) -> bool {
        self.kind == StorageFailureKind::Transient
    }
}

/// Inspect at most eight source links. A typed cause beyond this bound, a
/// cyclic chain, or a source-free opaque wrapper remains `Unknown`.
const MAX_STORAGE_SOURCE_DEPTH: usize = 8;

/// Callback used by an owning crate to add typed storage wrappers without
/// duplicating the bounded source-chain traversal.
#[doc(hidden)]
pub type StorageSourceClassifier = for<'a> fn(
    &'a (dyn std::error::Error + 'static),
) -> std::ops::ControlFlow<
    StorageFailureKind,
    Option<&'a (dyn std::error::Error + 'static)>,
>;

/// Classify a storage-owned I/O error, recursively consulting a typed inner
/// source only when the outer `ErrorKind` carries no decision.
fn classify_io_error(error: &std::io::Error) -> StorageFailureKind {
    find_storage_source_kind_with(error, no_additional_storage_source)
        .unwrap_or(StorageFailureKind::Unknown)
}

/// Classify an `object_store` 0.13 failure by its typed variant. Opaque
/// `Generic` values are not assumed transient merely because the provider has
/// already exhausted its own retries.
fn classify_object_store_error(error: &object_store::Error) -> StorageFailureKind {
    find_storage_source_kind_with(error, no_additional_storage_source)
        .unwrap_or(StorageFailureKind::Unknown)
}

/// The single bounded typed-source traversal shared by the storage adapter
/// and engine-specific storage wrappers.
/// `Break(kind)` supplies typed engine-owned evidence,
/// `Continue(Some(source))` supplies a recognized wrapper's typed source, and
/// `Continue(None)` means the node is not owned by the extension.
#[doc(hidden)]
pub fn find_storage_source_kind_with(
    source: &(dyn std::error::Error + 'static),
    classify_additional: StorageSourceClassifier,
) -> Option<StorageFailureKind> {
    let mut current = source;
    let mut current_depth = 0;
    let mut saw_storage_wrapper = false;
    loop {
        if current_depth >= MAX_STORAGE_SOURCE_DEPTH {
            return saw_storage_wrapper.then_some(StorageFailureKind::Unknown);
        }
        let evidence = match classify_builtin_storage_source(current) {
            std::ops::ControlFlow::Continue(None) => classify_additional(current),
            evidence => evidence,
        };
        match evidence {
            std::ops::ControlFlow::Break(kind) => return Some(kind),
            std::ops::ControlFlow::Continue(Some(inner)) => {
                saw_storage_wrapper = true;
                current = inner;
                current_depth += 1;
                continue;
            }
            std::ops::ControlFlow::Continue(None) => {}
        }
        let Some(inner) = current.source() else {
            return saw_storage_wrapper.then_some(StorageFailureKind::Unknown);
        };
        current = inner;
        current_depth += 1;
    }
}

fn no_additional_storage_source<'a>(
    _source: &'a (dyn std::error::Error + 'static),
) -> std::ops::ControlFlow<StorageFailureKind, Option<&'a (dyn std::error::Error + 'static)>> {
    std::ops::ControlFlow::Continue(None)
}

fn classify_builtin_storage_source<'a>(
    source: &'a (dyn std::error::Error + 'static),
) -> std::ops::ControlFlow<StorageFailureKind, Option<&'a (dyn std::error::Error + 'static)>> {
    use std::io::ErrorKind;
    use std::ops::ControlFlow::{Break, Continue};

    if let Some(error) = source.downcast_ref::<object_store::client::HttpError>() {
        return Break(match error.kind() {
            object_store::client::HttpErrorKind::Connect
            | object_store::client::HttpErrorKind::Timeout
            | object_store::client::HttpErrorKind::Interrupted => StorageFailureKind::Transient,
            // `Request` also wraps request-construction/serialization failures,
            // and `Decode` does not prove whether the bad response is stable.
            // Neither public kind is positive retry or permanence evidence.
            object_store::client::HttpErrorKind::Request
            | object_store::client::HttpErrorKind::Decode
            | object_store::client::HttpErrorKind::Unknown => StorageFailureKind::Unknown,
            _ => StorageFailureKind::Unknown,
        });
    }
    if let Some(error) = source.downcast_ref::<object_store::Error>() {
        return match error {
            object_store::Error::NotFound { .. } => Break(StorageFailureKind::NotFound),
            object_store::Error::NotModified { .. }
            | object_store::Error::Precondition { .. }
            | object_store::Error::AlreadyExists { .. } => Break(StorageFailureKind::Precondition),
            object_store::Error::InvalidPath { .. }
            | object_store::Error::NotSupported { .. }
            | object_store::Error::NotImplemented { .. }
            | object_store::Error::PermissionDenied { .. }
            | object_store::Error::Unauthenticated { .. }
            | object_store::Error::UnknownConfigurationKey { .. } => {
                Break(StorageFailureKind::Configuration)
            }
            object_store::Error::JoinError { source } if source.is_cancelled() => {
                Break(StorageFailureKind::Transient)
            }
            object_store::Error::JoinError { source } if source.is_panic() => {
                Break(StorageFailureKind::Permanent)
            }
            object_store::Error::JoinError { .. } => Break(StorageFailureKind::Unknown),
            object_store::Error::Generic { source, .. } => Continue(Some(source.as_ref())),
            _ => Break(StorageFailureKind::Unknown),
        };
    }
    if let Some(error) = source.downcast_ref::<std::io::Error>() {
        return match error.kind() {
            ErrorKind::NotFound => Break(StorageFailureKind::NotFound),
            ErrorKind::AlreadyExists => Break(StorageFailureKind::Precondition),
            ErrorKind::PermissionDenied
            | ErrorKind::InvalidInput
            | ErrorKind::Unsupported
            | ErrorKind::StorageFull
            | ErrorKind::QuotaExceeded
            | ErrorKind::ReadOnlyFilesystem
            | ErrorKind::FileTooLarge => Break(StorageFailureKind::Configuration),
            ErrorKind::TimedOut
            | ErrorKind::Interrupted
            | ErrorKind::ConnectionAborted
            | ErrorKind::ConnectionRefused
            | ErrorKind::ConnectionReset
            | ErrorKind::BrokenPipe
            | ErrorKind::NotConnected
            | ErrorKind::HostUnreachable
            | ErrorKind::NetworkUnreachable
            | ErrorKind::WouldBlock => Break(StorageFailureKind::Transient),
            ErrorKind::InvalidData => Break(StorageFailureKind::Permanent),
            _ if error.get_ref().is_some() => Continue(
                error
                    .get_ref()
                    .map(|source| source as &(dyn std::error::Error + 'static)),
            ),
            _ => Break(StorageFailureKind::Unknown),
        };
    }
    Continue(None)
}

/// Resource envelope for one suffix-filtered directory listing.
///
/// The bounds apply while the backend listing stream is consumed, before the
/// adapter can accumulate an unbounded `Vec`. `max_irrelevant_entries` counts
/// both direct children that do not match the requested suffix and recursive
/// descendants, which keeps unrelated prefix residue from turning a small
/// filtered inventory into an unbounded scan. `max_uri_bytes` counts the
/// input-anchored URI bytes for every encountered object, matching or not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListDirBounds {
    /// Maximum direct children that may match the requested suffix.
    pub max_matching_entries: usize,
    /// Maximum other objects encountered beneath the directory prefix.
    pub max_irrelevant_entries: usize,
    /// Maximum cumulative input-anchored URI bytes across all encountered objects.
    pub max_uri_bytes: u64,
}

/// Backend-neutral failure from the shared control-object storage boundary.
///
/// `Internal` preserves the engine's historical manifest-internal message
/// verbatim when converted by the compatibility facade. `Backend` carries the
/// complete historical diagnostic plus typed substrate evidence; `Io` also
/// retains the original structured filesystem source for embedded callers.
#[derive(Debug, Error)]
pub enum StorageError {
    #[error("{0}")]
    Internal(String),
    #[error("{0}")]
    Backend(StorageFailure),
    /// A storage-owned filesystem failure. The classified failure drives
    /// engine/HTTP semantics while the original I/O value remains available
    /// to embedded callers through the source chain.
    #[error("{failure}")]
    Io {
        failure: StorageFailure,
        #[source]
        source: std::io::Error,
    },
    /// A conditional write whose outcome no answer settled: a copy may still
    /// land, or a failed write's read-back could not say whether it applied.
    /// Every other error of a conditional write is a refusal that applied
    /// nothing.
    #[error("{0}")]
    Unresolved(StorageFailure),
    #[error("storage resource '{resource}' for '{uri}' exceeds limit {limit} (actual {actual})")]
    ResourceLimit {
        resource: String,
        limit: u64,
        actual: u64,
        uri: String,
    },
}

impl StorageError {
    fn internal(message: impl Into<String>) -> Self {
        Self::Internal(message.into())
    }

    /// Whether a conditional write ended with no answer that settled it
    /// ([`Self::Unresolved`]). Every other error of a conditional write is a
    /// refusal that applied nothing, the owning scope's refusal of a key with
    /// an unsettled request included.
    pub fn is_unresolved_conditional(&self) -> bool {
        matches!(self, Self::Unresolved(_))
    }

    /// The class of evidence this error carries, for a caller that must
    /// answer its own client by it. A resource limit is an operator-actionable
    /// capacity constraint (`Configuration`), and an internal error a broken
    /// contract of the backend or this adapter (`Permanent`). Like the kind
    /// itself, this is not a replay decision.
    pub fn failure_kind(&self) -> StorageFailureKind {
        match self {
            Self::Backend(failure) | Self::Unresolved(failure) | Self::Io { failure, .. } => {
                failure.kind
            }
            Self::ResourceLimit { .. } => StorageFailureKind::Configuration,
            Self::Internal(_) => StorageFailureKind::Permanent,
        }
    }

    /// The failure this error carries, when it carries one.
    fn failure(&self) -> Option<&StorageFailure> {
        match self {
            Self::Backend(failure) | Self::Unresolved(failure) | Self::Io { failure, .. } => {
                Some(failure)
            }
            Self::Internal(_) | Self::ResourceLimit { .. } => None,
        }
    }

    /// A read-back that was to settle a write's outcome failed, so that
    /// outcome stays unknown.
    fn unread_outcome(self, action: &str, uri: &str) -> Self {
        let kind = self
            .failure()
            .map_or(StorageFailureKind::Unknown, |failure| failure.kind);
        Self::Unresolved(StorageFailure::new(
            kind,
            format!(
                "storage {action} is unresolved for '{}': the read-back that was to settle it \
                 failed, so whether it applied is unknown: {self}",
                redacted_storage_uri(uri)
            ),
        ))
    }

    fn backend(kind: StorageFailureKind, message: impl Into<String>) -> Self {
        Self::Backend(StorageFailure::new(kind, message))
    }

    fn io(error: std::io::Error) -> Self {
        let kind = classify_io_error(&error);
        Self::Io {
            failure: StorageFailure::new(kind, format!("io: {error}")),
            source: error,
        }
    }

    fn io_context(error: std::io::Error, message: impl Into<String>) -> Self {
        let kind = classify_io_error(&error);
        Self::Io {
            failure: StorageFailure::new(kind, message),
            source: error,
        }
    }
}

/// Preserve the pre-v0.10 `?` conversion while enriching the resulting I/O
/// variant with typed storage evidence.
impl From<std::io::Error> for StorageError {
    fn from(error: std::io::Error) -> Self {
        Self::io(error)
    }
}

const FILE_SCHEME_PREFIX: &str = "file://";
const S3_SCHEME_PREFIX: &str = "s3://";
const AZURE_SCHEME_PREFIX: &str = "az://";
const GCS_SCHEME_PREFIX: &str = "gs://";
/// The DST harness's opaque in-memory scheme (Lance's shared-memory
/// provider). Named beside its siblings; every user (the classification
/// arm, the URI normalizer, the Memory-codec strip) is `dst`-gated, so
/// the const is too.
#[cfg(feature = "dst")]
const SHARED_MEMORY_SCHEME_PREFIX: &str = "shared-memory://";
const DEFAULT_AZURITE_BLOB_STORAGE_URL: &str = "http://127.0.0.1:10000";
// Keep the Azure GET -> multipart PUT rename envelope bounded. Five MiB is
// accepted as a non-final multipart part by every object_store backend and
// leaves schema promotion with a small, fixed peak copy buffer.
const AZURE_RENAME_PART_BYTES: u64 = 5 * 1024 * 1024;
// Public, well-known Azurite development key. Never use this for Azure.
const DEFAULT_AZURITE_ACCOUNT_KEY: &str =
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";
const AZURE_ADMISSION_PREFIX: &str = "__omnigraph_azure_admission/v1";

/// Render a storage location for diagnostics without exposing URI credentials.
///
/// This is deliberately not a canonicalization API: callers must use the
/// original URI for I/O. The returned label removes userinfo, query strings,
/// and fragments, and falls back to a scheme-only label when a malformed URI
/// cannot be safely decomposed.
pub fn redacted_storage_uri(uri: &str) -> String {
    if !has_uri_scheme(uri) || is_windows_drive_path(uri) {
        return uri.to_string();
    }

    let Ok(mut url) = Url::parse(uri) else {
        let scheme = uri
            .split_once(':')
            .map(|(scheme, _)| scheme)
            .filter(|scheme| {
                !scheme.is_empty()
                    && scheme.as_bytes()[0].is_ascii_alphabetic()
                    && scheme.bytes().all(|byte| {
                        byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'-' | b'.')
                    })
            })
            .unwrap_or("storage");
        return format!("{scheme}://<invalid or redacted>");
    };

    let had_userinfo = !url.username().is_empty() || url.password().is_some();
    let had_query = url.query().is_some();
    let had_fragment = url.fragment().is_some();
    if had_userinfo && (url.set_password(None).is_err() || url.set_username("").is_err()) {
        return format!("{}://<credentials redacted>", url.scheme());
    }
    url.set_query(None);
    url.set_fragment(None);

    let mut redacted = Vec::new();
    if had_userinfo {
        redacted.push("userinfo");
    }
    if had_query {
        redacted.push("query");
    }
    if had_fragment {
        redacted.push("fragment");
    }
    if redacted.is_empty() {
        url.to_string()
    } else {
        format!("{} [{} redacted]", url, redacted.join(", "))
    }
}

/// Process-wide Azure location and identity selection captured before the
/// first Azure client is built.
///
/// The complete object-store configuration is captured so control-object and
/// Lance clients cannot silently select different accounts, endpoints, or
/// static credentials after the process has started. Upstream managed-identity
/// providers may still refresh short-lived credentials after construction.
#[derive(Clone, PartialEq, Eq)]
pub struct AzureStorageConfig {
    account_name: String,
    endpoint: Option<String>,
    emulator_url: Option<String>,
    use_emulator: bool,
    client_id: Option<String>,
    identity_endpoint: Option<String>,
    identity_header: Option<String>,
    azure_options: BTreeMap<String, String>,
    environment_snapshot: Option<AzureEnvironmentSnapshot>,
}

impl fmt::Debug for AzureStorageConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AzureStorageConfig")
            .field("account_name", &self.account_name)
            .field("endpoint", &self.endpoint.as_ref().map(|_| "<configured>"))
            .field(
                "emulator_url",
                &self.emulator_url.as_ref().map(|_| "<configured>"),
            )
            .field("use_emulator", &self.use_emulator)
            .field("client_id", &self.client_id)
            .field(
                "identity_endpoint",
                &self.identity_endpoint.as_ref().map(|_| "<configured>"),
            )
            .field(
                "identity_header",
                &self.identity_header.as_ref().map(|_| "<redacted>"),
            )
            .field("azure_options", &RedactedAzureOptions(&self.azure_options))
            .field(
                "environment_snapshot",
                &self.environment_snapshot.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

#[derive(Clone, PartialEq, Eq)]
struct AzureEnvironmentSnapshot {
    values: BTreeMap<String, String>,
}

impl fmt::Debug for AzureEnvironmentSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AzureEnvironmentSnapshot")
            .field("keys", &self.values.keys().collect::<Vec<_>>())
            .field("values", &"<redacted>")
            .finish()
    }
}

struct RedactedAzureOptions<'a>(&'a BTreeMap<String, String>);

impl fmt::Debug for RedactedAzureOptions<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map()
            .entries(self.0.keys().map(|key| (key, "<redacted>")))
            .finish()
    }
}

/// Captured secret material consumed only by the narrow Azure lease wrapper.
///
/// This is deliberately hidden from generated documentation. Its `Debug`
/// implementation never prints credential values, and no general raw-secret
/// getter is exposed by [`CanonicalAzureRoot`].
#[doc(hidden)]
#[derive(Clone, PartialEq, Eq)]
pub enum AzureAdmissionCredential {
    BearerToken(String),
    SharedKey {
        account: String,
        encoded_key: String,
    },
    ManagedIdentity {
        endpoint: String,
        secret_header: String,
        client_id: Option<String>,
    },
}

impl fmt::Debug for AzureAdmissionCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BearerToken(_) => f.write_str("BearerToken(<redacted>)"),
            Self::SharedKey { account, .. } => f
                .debug_struct("SharedKey")
                .field("account", account)
                .field("encoded_key", &"<redacted>")
                .finish(),
            Self::ManagedIdentity {
                endpoint,
                client_id,
                ..
            } => f
                .debug_struct("ManagedIdentity")
                .field("endpoint", endpoint)
                .field("secret_header", &"<redacted>")
                .field("client_id", client_id)
                .finish(),
        }
    }
}

impl AzureStorageConfig {
    /// Construct an explicit production configuration.
    ///
    /// Account and endpoint selection come from this value. Supported Azure
    /// credential and HTTP-client environment variables are still captured
    /// once when the root is constructed, so explicit selection does not
    /// weaken the upstream authentication chain.
    pub fn new(account_name: impl Into<String>) -> Self {
        Self {
            account_name: account_name.into(),
            endpoint: None,
            emulator_url: None,
            use_emulator: false,
            client_id: None,
            identity_endpoint: None,
            identity_header: None,
            azure_options: BTreeMap::new(),
            environment_snapshot: None,
        }
    }

    pub fn with_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.endpoint = Some(endpoint.into());
        self
    }

    pub fn with_emulator(mut self, emulator_url: impl Into<String>) -> Self {
        self.use_emulator = true;
        self.emulator_url = Some(emulator_url.into());
        self
    }

    pub fn with_default_emulator(mut self) -> Self {
        self.use_emulator = true;
        self.emulator_url = None;
        self
    }

    pub fn with_client_id(mut self, client_id: impl Into<String>) -> Self {
        self.client_id = Some(client_id.into());
        self
    }

    pub fn with_identity_endpoint(mut self, identity_endpoint: impl Into<String>) -> Self {
        self.identity_endpoint = Some(identity_endpoint.into());
        self
    }

    /// Test/deployment seam for the App Service managed-identity secret
    /// header. The value remains redacted from `Debug` and errors.
    #[doc(hidden)]
    pub fn with_identity_header(mut self, identity_header: impl Into<String>) -> Self {
        self.identity_header = Some(identity_header.into());
        self
    }

    /// Test/deployment seam for static Shared Key authentication. Production
    /// should prefer managed identity.
    #[doc(hidden)]
    pub fn with_account_key(mut self, encoded_key: impl Into<String>) -> Self {
        self.azure_options.insert(
            AzureConfigKey::AccessKey.as_ref().to_string(),
            encoded_key.into(),
        );
        self
    }

    /// Test/deployment seam for a pre-acquired bearer token.
    #[doc(hidden)]
    pub fn with_bearer_token(mut self, token: impl Into<String>) -> Self {
        self.azure_options
            .insert(AzureConfigKey::Token.as_ref().to_string(), token.into());
        self
    }

    fn capture_from_env() -> Result<Self> {
        let (environment_snapshot, azure_options) = capture_azure_environment()?;
        let account_name = required_option(
            &azure_options,
            AzureConfigKey::AccountName,
            "AZURE_STORAGE_ACCOUNT_NAME",
        )?;
        let endpoint = option(&azure_options, AzureConfigKey::Endpoint);
        let client_id = option(&azure_options, AzureConfigKey::ClientId);
        let use_emulator = option(&azure_options, AzureConfigKey::UseEmulator)
            .map(|value| parse_bool("AZURE_STORAGE_USE_EMULATOR", &value))
            .transpose()?
            .unwrap_or(false);
        let emulator_url = environment_snapshot
            .values
            .get("AZURITE_BLOB_STORAGE_URL")
            .cloned();
        let identity_endpoint = option(&azure_options, AzureConfigKey::MsiEndpoint);
        let identity_header = environment_snapshot.values.get("IDENTITY_HEADER").cloned();
        Ok(Self {
            account_name,
            endpoint,
            emulator_url,
            use_emulator,
            client_id,
            identity_endpoint,
            identity_header,
            azure_options,
            environment_snapshot: Some(environment_snapshot),
        })
    }

    fn verify_environment_unchanged(&self) -> Result<()> {
        if let Some(expected) = &self.environment_snapshot {
            expected.verify_unchanged()?;
        }
        Ok(())
    }
}

impl AzureEnvironmentSnapshot {
    fn verify_unchanged(&self) -> Result<()> {
        let (current, _) = capture_azure_environment()?;
        self.verify_matches(&current)
    }

    fn verify_matches(&self, current: &Self) -> Result<()> {
        if current == self {
            return Ok(());
        }
        let changed = self
            .values
            .keys()
            .chain(current.values.keys())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .filter(|key| self.values.get(*key) != current.values.get(*key))
            .cloned()
            .collect::<Vec<_>>();
        Err(StorageError::backend(
            StorageFailureKind::Configuration,
            format!(
                "Azure storage environment changed after process capture (changed keys: {}); restart the process",
                changed.join(", ")
            ),
        ))
    }
}

/// Strict, canonical Azure root plus one process-captured backend selection.
///
/// The public URI deliberately contains only container and object prefix. The
/// account and service endpoint are snapshotted separately from environment so
/// the same URI cannot drift between control-object and Lance clients while a
/// process is alive.
#[derive(Clone, PartialEq, Eq)]
pub struct CanonicalAzureRoot {
    canonical_uri: String,
    account_name: String,
    container: String,
    prefix: String,
    service_url: Url,
    storage_endpoint: String,
    use_emulator: bool,
    client_id: Option<String>,
    identity_endpoint: Option<String>,
    identity_header: Option<String>,
    azure_options: BTreeMap<String, String>,
    environment_snapshot: Option<AzureEnvironmentSnapshot>,
    root_digest_hex: String,
    admission_blob_path: String,
    admission_blob_uri: String,
}

impl fmt::Debug for CanonicalAzureRoot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CanonicalAzureRoot")
            .field("canonical_uri", &self.canonical_uri)
            .field("account_name", &self.account_name)
            .field("container", &self.container)
            .field("prefix", &self.prefix)
            .field("service_url", &self.service_url)
            .field("storage_endpoint", &self.storage_endpoint)
            .field("use_emulator", &self.use_emulator)
            .field("client_id", &self.client_id)
            .field("identity_endpoint", &self.identity_endpoint)
            .field(
                "identity_header",
                &self.identity_header.as_ref().map(|_| "<redacted>"),
            )
            .field("azure_options", &RedactedAzureOptions(&self.azure_options))
            .field(
                "environment_snapshot",
                &self.environment_snapshot.as_ref().map(|_| "<redacted>"),
            )
            .field("root_digest_hex", &self.root_digest_hex)
            .field("admission_blob_path", &self.admission_blob_path)
            .field("admission_blob_uri", &self.admission_blob_uri)
            .finish()
    }
}

impl CanonicalAzureRoot {
    /// Parse an Azure root using the process-wide Azure selection snapshot.
    ///
    /// The first call, including a failed call, fixes the selection for the
    /// process. Operators must restart after changing Azure location variables.
    pub fn from_env(root_uri: &str) -> Result<Self> {
        // URI validity is independent of environment and is checked before a
        // missing account can obscure a malformed or unsafe root.
        let canonical_uri = parse_azure_uri(root_uri)?.canonical_uri;
        static AZURE_CONFIG: OnceLock<std::result::Result<AzureStorageConfig, StorageFailure>> =
            OnceLock::new();
        let config = AZURE_CONFIG.get_or_init(|| {
            AzureStorageConfig::capture_from_env().map_err(|error| {
                StorageFailure::new(StorageFailureKind::Configuration, error.to_string())
            })
        });
        match config {
            Ok(config) => {
                config.verify_environment_unchanged()?;
                Self::from_config(&canonical_uri, config.clone())
            }
            Err(failure) => Err(StorageError::Backend(failure.clone())),
        }
    }

    /// Parse an Azure root against an explicit, immutable selection.
    pub fn from_config(root_uri: &str, config: AzureStorageConfig) -> Result<Self> {
        let (current_environment, ambient_options) = capture_azure_environment()?;
        if let Some(expected) = &config.environment_snapshot {
            expected.verify_matches(&current_environment)?;
        }
        let location = parse_azure_uri(root_uri)?;
        let account_name = validate_azure_account_name(&config.account_name)?;
        if config.use_emulator && config.endpoint.is_some() {
            return Err(StorageError::backend(
                StorageFailureKind::Configuration,
                "Azure emulator configuration cannot also set AZURE_STORAGE_ENDPOINT",
            ));
        }

        let service_url = if config.use_emulator {
            let value = config
                .emulator_url
                .as_deref()
                .unwrap_or(DEFAULT_AZURITE_BLOB_STORAGE_URL);
            parse_azure_service_url(value, "Azurite Blob service")?
        } else if let Some(endpoint) = config.endpoint.as_deref() {
            let endpoint = parse_azure_service_url(endpoint, "Azure Blob service endpoint")?;
            if endpoint.scheme() != "https" {
                return Err(StorageError::backend(
                    StorageFailureKind::Configuration,
                    "invalid Azure Blob service endpoint: HTTPS is required outside Azurite mode",
                ));
            }
            endpoint
        } else {
            let value = format!("https://{account_name}.blob.core.windows.net");
            parse_azure_service_url(&value, "Azure Blob service endpoint")?
        };

        // object_store 0.13.2's emulator branch has no endpoint option: it
        // rereads AZURITE_BLOB_STORAGE_URL at build time. Model Azurite as an
        // ordinary explicit HTTP endpoint instead, including the account path
        // that the emulator branch would otherwise append. This gives control
        // objects and Lance the exact same immutable endpoint.
        let storage_endpoint = if config.use_emulator {
            azure_service_url_with_segment(&service_url, &account_name)?.to_string()
        } else {
            service_url.to_string()
        };

        let mut azure_options = ambient_options;
        azure_options.extend(config.azure_options);
        azure_options.insert(
            AzureConfigKey::AccountName.as_ref().to_string(),
            account_name.clone(),
        );
        azure_options.insert(
            AzureConfigKey::Endpoint.as_ref().to_string(),
            storage_endpoint.clone(),
        );
        azure_options.insert(
            AzureConfigKey::UseEmulator.as_ref().to_string(),
            "false".to_string(),
        );
        azure_options.insert(
            AzureConfigKey::UseFabricEndpoint.as_ref().to_string(),
            "false".to_string(),
        );
        validate_azure_http_policy(
            config.use_emulator,
            &current_environment.values,
            &azure_options,
        )?;
        if config.use_emulator {
            azure_options.insert("allow_http".to_string(), "true".to_string());
        }
        let client_id = nonempty_optional(
            config
                .client_id
                .or_else(|| option(&azure_options, AzureConfigKey::ClientId)),
            "Azure client id",
        )?;
        if let Some(client_id) = &client_id {
            azure_options.insert(
                AzureConfigKey::ClientId.as_ref().to_string(),
                client_id.clone(),
            );
        }
        let identity_endpoint = config
            .identity_endpoint
            .or_else(|| option(&azure_options, AzureConfigKey::MsiEndpoint))
            .as_deref()
            .map(|value| parse_azure_service_url(value, "Azure managed-identity endpoint"))
            .transpose()?
            .map(|url| url.to_string());
        if let Some(identity_endpoint) = &identity_endpoint {
            azure_options.insert(
                AzureConfigKey::MsiEndpoint.as_ref().to_string(),
                identity_endpoint.clone(),
            );
        }

        let has_emulator_credential = [
            AzureConfigKey::AccessKey,
            AzureConfigKey::Token,
            AzureConfigKey::SasKey,
        ]
        .iter()
        .any(|key| azure_options.contains_key(key.as_ref()));
        let uses_default_emulator_key = config.use_emulator && !has_emulator_credential;
        if uses_default_emulator_key {
            azure_options.insert(
                AzureConfigKey::AccessKey.as_ref().to_string(),
                DEFAULT_AZURITE_ACCOUNT_KEY.to_string(),
            );
        }

        let digest_input = format!(
            "omnigraph-azure-root-v1\nservice={}\naccount={}\ncontainer={}\nroot={}",
            service_url.as_str(),
            account_name,
            location.container,
            location.canonical_uri
        );
        let root_digest_hex = sha256_hex(digest_input.as_bytes());
        let admission_blob_path = format!("{AZURE_ADMISSION_PREFIX}/{root_digest_hex}/writer.lock");
        let admission_blob_uri = format!("az://{}/{}", location.container, admission_blob_path);

        Ok(Self {
            canonical_uri: location.canonical_uri,
            account_name,
            container: location.container,
            prefix: location.key,
            service_url,
            storage_endpoint,
            use_emulator: config.use_emulator,
            client_id,
            identity_endpoint,
            identity_header: nonempty_optional(
                config
                    .identity_header
                    .or_else(|| current_environment.values.get("IDENTITY_HEADER").cloned()),
                "Azure managed-identity secret header",
            )?,
            azure_options,
            environment_snapshot: Some(current_environment),
            root_digest_hex,
            admission_blob_path,
            admission_blob_uri,
        })
    }

    pub fn canonical_uri(&self) -> &str {
        &self.canonical_uri
    }

    pub fn account_name(&self) -> &str {
        &self.account_name
    }

    pub fn container(&self) -> &str {
        &self.container
    }

    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// Canonical Blob service base URL. In emulator mode this is the Azurite
    /// base before the required `/account/container` path components.
    pub fn endpoint(&self) -> &Url {
        &self.service_url
    }

    pub fn use_emulator(&self) -> bool {
        self.use_emulator
    }

    pub fn client_id(&self) -> Option<&str> {
        self.client_id.as_deref()
    }

    pub fn identity_endpoint(&self) -> Option<&str> {
        self.identity_endpoint.as_deref()
    }

    /// Refuse to construct another Azure client if any upstream-recognized
    /// Azure setting changed since the process snapshot was captured.
    pub fn verify_environment_unchanged(&self) -> Result<()> {
        if let Some(expected) = &self.environment_snapshot {
            expected.verify_unchanged()?;
        }
        Ok(())
    }

    pub fn root_digest_hex(&self) -> &str {
        &self.root_digest_hex
    }

    pub fn admission_blob_path(&self) -> &str {
        &self.admission_blob_path
    }

    pub fn admission_blob_uri(&self) -> &str {
        &self.admission_blob_uri
    }

    /// Exact REST URL for the reserved admission Blob, including Azurite's
    /// account path component when emulator mode is selected.
    pub fn admission_blob_url(&self) -> Result<Url> {
        self.object_url(self.admission_blob_path())
    }

    /// Exact REST URL for one container-relative object key.
    pub fn object_url(&self, object_path: &str) -> Result<Url> {
        let object_path = validate_relative_object_path(object_path)?;
        let mut url = self.service_url.clone();
        let mut segments = url.path_segments_mut().map_err(|_| {
            StorageError::backend(
                StorageFailureKind::Permanent,
                format!(
                    "Azure Blob service URL cannot be a base: '{}'",
                    self.service_url
                ),
            )
        })?;
        segments.pop_if_empty();
        if self.use_emulator {
            segments.push(&self.account_name);
        }
        segments.push(&self.container);
        for segment in object_path.split('/') {
            segments.push(segment);
        }
        drop(segments);
        Ok(url)
    }

    /// Complete captured options for constructing Lance's redacted
    /// [`StorageOptionsAccessor`](https://docs.rs/lance-io/latest/lance_io/object_store/struct.StorageOptionsAccessor.html).
    ///
    /// This narrow cross-crate seam intentionally includes credentials: if
    /// Lance filled them from its independent environment cache, its data
    /// client could authenticate differently from the control-object client.
    /// Callers must pass the map directly into the accessor and must never log
    /// or otherwise expose it. `StorageOptionsAccessor`'s own `Debug`
    /// implementation does not render option values.
    #[doc(hidden)]
    pub fn lance_storage_options(&self) -> Result<HashMap<String, String>> {
        self.verify_environment_unchanged()?;
        Ok(self
            .azure_options
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect())
    }

    /// Return the captured authentication shape for the dedicated Blob lease
    /// wrapper without exposing general credential getters.
    #[doc(hidden)]
    pub fn admission_credential(&self) -> Result<AzureAdmissionCredential> {
        self.verify_environment_unchanged()?;
        if self.use_emulator {
            let encoded_key = self
                .azure_options
                .get(AzureConfigKey::AccessKey.as_ref())
                .cloned()
                .ok_or_else(|| {
                    StorageError::backend(
                        StorageFailureKind::Configuration,
                        "Azure admission requires a Shared Key in emulator mode",
                    )
                })?;
            return Ok(AzureAdmissionCredential::SharedKey {
                account: self.account_name.clone(),
                encoded_key,
            });
        }
        if let Some(token) = self.azure_options.get(AzureConfigKey::Token.as_ref()) {
            return Ok(AzureAdmissionCredential::BearerToken(token.clone()));
        }
        if let Some(encoded_key) = self.azure_options.get(AzureConfigKey::AccessKey.as_ref()) {
            return Ok(AzureAdmissionCredential::SharedKey {
                account: self.account_name.clone(),
                encoded_key: encoded_key.clone(),
            });
        }
        let endpoint = self.identity_endpoint.clone().ok_or_else(|| {
            StorageError::backend(
                StorageFailureKind::Configuration,
                "IDENTITY_ENDPOINT is required for managed-identity admission",
            )
        })?;
        let secret_header = self.identity_header.clone().ok_or_else(|| {
            StorageError::backend(
                StorageFailureKind::Configuration,
                "IDENTITY_HEADER is required for managed-identity admission",
            )
        })?;
        Ok(AzureAdmissionCredential::ManagedIdentity {
            endpoint,
            secret_header,
            client_id: self.client_id.clone(),
        })
    }
}

#[async_trait]
pub trait StorageAdapter: Debug + Send + Sync {
    /// Explicit mutation owner, when this adapter participates in settlement.
    fn io_scope(&self) -> Option<StorageIoScope> {
        None
    }

    /// The mount this adapter reads through, which every other store of the
    /// same root must read through as well.
    fn read_through_mount(&self) -> Option<ReadThroughMount> {
        None
    }

    async fn read_text(&self, uri: &str) -> Result<String>;
    /// Read a text object if it exists using one backend GET.
    ///
    /// Returns `Ok(None)` only when the object store reports `NotFound`.
    /// Every other transport, permission, body-read, or UTF-8 failure remains
    /// a loud error. Callers must use this instead of `exists()` followed by
    /// `read_text()` when disappearance between the probe and read is a valid
    /// concurrent outcome.
    async fn read_text_if_exists(&self, uri: &str) -> Result<Option<String>>;
    /// Read at most `max_bytes + 1` bytes and refuse an oversized object
    /// before materializing its full body. `None` is reserved for NotFound.
    async fn read_text_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> Result<Option<String>>;
    /// Byte sibling of [`Self::read_text_if_exists_bounded`]: read a binary
    /// object of at most `max_bytes` in one backend GET; `None` is reserved
    /// for NotFound, and an oversized object is refused before its full body
    /// materializes. For binary artifacts (the graph-index adjacency) where
    /// UTF-8 decoding would be wrong, not just wasteful.
    async fn read_bytes_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> Result<Option<Vec<u8>>>;
    async fn write_text(&self, uri: &str, contents: &str) -> Result<()>;
    /// Byte sibling of [`Self::write_text`]: one PUT of a binary body under
    /// the same atomic-visibility backend contract (a reader sees the old
    /// object or the new one, never a truncated in-progress write).
    async fn write_bytes(&self, uri: &str, contents: &[u8]) -> Result<()>;
    /// Write a text object only if no object exists at `uri`.
    ///
    /// Returns `Ok(true)` when this call created the object, `Ok(false)`
    /// when another object already existed, and propagates every other
    /// storage error. Callers use this to establish ownership before running
    /// best-effort cleanup on partial failure.
    ///
    /// A lost answer is re-issued unchanged, a bounded number of times, and
    /// a refusal returns at once (see [`conditional`]). When an earlier copy
    /// of this request may be what the key holds (after a re-issue, or on a
    /// client that retries internally), the key is read back and equal bytes
    /// mean this call created it. `contents` must therefore identify its
    /// writer: two callers that write the same bytes cannot tell their
    /// creates apart, and both can read `Ok(true)`. An error after a lost
    /// answer means the object was still absent and a copy may land.
    async fn write_text_if_absent(&self, uri: &str, contents: &str) -> Result<bool>;
    /// Return whether an exact object or any object recursively below this
    /// URI exists. The prefix probe stops after its first result and
    /// propagates every listing failure; only a successful empty listing is
    /// absence. This also supports directory-shaped dataset roots without
    /// relying on synthetic directory objects.
    async fn exists(&self, uri: &str) -> Result<bool>;
    /// Move a file from `from_uri` to `to_uri`, replacing any existing file at
    /// `to_uri`. Atomic on local POSIX; on S3 implemented as copy + delete
    /// (NOT atomic — callers that depend on atomicity for crash recovery must
    /// tolerate "both source and destination exist after a crash").
    async fn rename_text(&self, from_uri: &str, to_uri: &str) -> Result<()>;
    /// Remove a file. Returns Ok(()) if the file does not exist.
    async fn delete(&self, uri: &str) -> Result<()>;
    /// List all files (non-recursively, files only) directly under `dir_uri`.
    /// Returns full URIs (same scheme as `dir_uri`). The result is unordered.
    /// Returns Ok(empty) if the directory does not exist or is empty.
    /// Consumers must tolerate non-payload residue appearing in storage
    /// (backend staging files are filtered by the backend, but crash residue
    /// of any future producer may not be) — filter by suffix, never assume
    /// every entry is yours.
    async fn list_dir(&self, dir_uri: &str) -> Result<Vec<String>>;
    /// Stream a non-recursive directory inventory and retain only direct files
    /// whose names end with `matching_suffix`.
    ///
    /// The first entry beyond any [`ListDirBounds`] member fails with typed
    /// [`StorageError::ResourceLimit`]; the method never returns a truncated
    /// success. Backends may retain one implementation-defined listing page,
    /// but this adapter does not collect the complete prefix before enforcing
    /// the bounds. Results use the same input-anchored URI shape and unordered
    /// contract as [`StorageAdapter::list_dir`]. A missing directory is empty.
    async fn list_dir_bounded(
        &self,
        dir_uri: &str,
        matching_suffix: &str,
        bounds: ListDirBounds,
    ) -> Result<Vec<String>>;
    /// Read a text object together with its backend version token (stores
    /// with conditional-update support: the object's ETag; local: sha256 of
    /// the content). The token is opaque — valid only for
    /// `write_text_if_match` against the same adapter.
    async fn read_text_versioned(&self, uri: &str) -> Result<(String, String)>;
    /// Bounded existence-tolerant versioned read. The text and CAS token come
    /// from the same GET (remote ETag, or local content hash), never a separate
    /// HEAD/read pair. Metadata and streaming collection enforce the byte cap;
    /// an existing empty object returns its empty text and valid token.
    async fn read_text_versioned_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> Result<Option<(String, String)>>;
    /// Replace the object at `uri` only if its current version still matches
    /// `expected_version` (obtained from a prior versioned read/write on this
    /// adapter). Returns `Ok(Some(new_version))` on success and `Ok(None)`
    /// when the precondition failed (a concurrent writer won — the CAS-lost
    /// case callers must surface, never swallow). Stores with conditional
    /// updates (S3, in-memory) use a true conditional put (If-Match); the
    /// local filesystem has no such primitive (`PutMode::Update` is
    /// unimplemented upstream), so local compares content then replaces via
    /// an atomic staged write — the same single-machine semantics the
    /// callers had before this trait, safe under the callers' own lock
    /// protocol but not a cross-process barrier by itself (see the Known
    /// Gaps entry in docs/dev/invariants.md).
    ///
    /// Answers are resolved as [`Self::write_text_if_absent`] resolves them:
    /// a lost answer is re-issued unchanged, and a read-back holding
    /// `contents` returns its version as this call's. An error after a lost
    /// answer means the object still held `expected_version`, so a copy may
    /// still land.
    async fn write_text_if_match(
        &self,
        uri: &str,
        contents: &str,
        expected_version: &str,
    ) -> Result<Option<String>>;
    /// Recursively delete every object under `prefix_uri`. Returns Ok(())
    /// when nothing exists there (idempotent). Local: `remove_dir_all`
    /// (directories are a local-FS concept; list+delete would leave empty
    /// directory skeletons that local existence probes report as present);
    /// object stores: stream descendants + delete the exact root marker
    /// (NOT atomic — callers must tolerate
    /// partial prefixes on crash, which the cluster delete protocol does by
    /// retry).
    async fn delete_prefix(&self, prefix_uri: &str) -> Result<()>;
}

/// Version token for local files: content identity. The local filesystem
/// backend reports mtime-derived ETags too coarse for CAS (sub-granularity
/// rewrites collide); sha256 is stable, cheap at these object sizes, and
/// already the cluster ledger's CAS vocabulary.
fn local_version_token(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(bytes);
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageKind {
    Local,
    S3,
    Azure,
    Gcs,
}

impl StorageKind {
    /// Whether roots of this kind are object-store keys (`s3://`, `az://`,
    /// `gs://`) rather than local paths. The one exhaustive answer, so a new
    /// kind decides it here and every local-versus-remote branch follows.
    pub fn is_object_store(self) -> bool {
        match self {
            Self::Local => false,
            Self::S3 | Self::Azure | Self::Gcs => true,
        }
    }
}

/// Concrete storage selection for control-plane authority checks.
///
/// Unlike [`StorageAdapter`], this handle cannot be implemented by a caller:
/// it is minted only after this crate selects and initializes a real local,
/// S3, Azure, or Google Cloud Storage backend. Authority factories accept this concrete handle so an
/// in-memory/custom adapter cannot manufacture persisted cluster evidence.
#[derive(Debug, Clone)]
pub struct StorageHandle {
    adapter: Arc<ObjectStorageAdapter>,
    kind: StorageKind,
}

impl StorageHandle {
    pub fn kind(&self) -> StorageKind {
        self.kind
    }

    #[doc(hidden)]
    pub fn adapter(&self) -> Arc<dyn StorageAdapter> {
        self.adapter.clone()
    }
}

/// The one storage implementation: every backend is an
/// [`object_store::ObjectStore`], so the semantics (atomic-visibility puts,
/// conditional creates, path-delimited listing) are upstream-maintained and
/// identical across backends by construction. The per-backend residue is
/// confined to [`UriCodec`] (URI ↔ object path mapping) and the
/// `supports_conditional_update` capability flag (false only for the local
/// filesystem, where upstream `PutMode::Update` is unimplemented).
#[derive(Debug)]
pub struct ObjectStorageAdapter {
    store: Arc<DynObjectStore>,
    scope: Option<StorageIoScope>,
    codec: UriCodec,
    /// Whether the backend implements `PutMode::Update` (ETag-conditioned
    /// put). Gates BOTH the version-token source in `read_text_versioned`
    /// and the `write_text_if_match` strategy — the two must agree or every
    /// CAS loses.
    supports_conditional_update: bool,
    #[cfg(test)]
    omit_read_etag: bool,
    #[cfg(test)]
    omit_write_etag: bool,
    /// Set when `store` reads through a frozen directory; `codec` is then
    /// [`UriCodec::Local`] and nothing may reach the directory tree except
    /// through `store`.
    read_through: Option<ReadThroughMount>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum UriCodec {
    /// Plain absolute/relative paths or `file://` URIs, mapped onto a
    /// root-anchored [`LocalFileSystem`].
    Local,
    /// `s3://{bucket}/{key}` URIs, mapped onto a bucket-scoped store.
    S3 { bucket: String },
    /// `az://{container}/{key}` URIs, mapped onto a container-scoped store.
    Azure { container: String },
    /// `gs://{bucket}/{key}` URIs, mapped onto a bucket-scoped store whose
    /// CAS token is the object generation rather than its ETag.
    Gcs { bucket: String },
    /// Opaque keys for the in-memory test/embedded backend; leading
    /// slashes are stripped.
    Memory,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct S3Location {
    bucket: String,
    key: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct GcsLocation {
    bucket: String,
    key: String,
    canonical_uri: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct AzureLocation {
    container: String,
    key: String,
    canonical_uri: String,
}

impl ObjectStorageAdapter {
    /// Local-filesystem backend rooted at `/`. URIs are plain paths or
    /// `file://` URIs; relative paths are lexically absolutized against the
    /// current working directory.
    pub fn local() -> Self {
        Self {
            store: Arc::new(LocalFileSystem::new()),
            scope: None,
            codec: UriCodec::Local,
            supports_conditional_update: false,
            #[cfg(test)]
            omit_read_etag: false,
            #[cfg(test)]
            omit_write_etag: false,
            read_through: None,
        }
    }

    /// Local storage whose mutations belong to the supplied owner.
    pub fn local_scoped(scope: StorageIoScope) -> Self {
        Self::local().with_scope(scope)
    }

    fn with_scope(mut self, scope: StorageIoScope) -> Self {
        self.store = scope.wrap_object_store(self.store);
        self.scope = Some(scope);
        self
    }

    /// Scope a remote adapter over two clients of one store: `retrying`
    /// serves reads with bounded retries, and the single-attempt client this
    /// adapter was built with serves its conditional and mutable writes.
    fn with_scope_and_retrying(
        mut self,
        scope: StorageIoScope,
        retrying: Arc<dyn ObjectStore>,
    ) -> Self {
        self.store = scope.wrap_object_stores(retrying, self.store);
        self.scope = Some(scope);
        self
    }

    /// A conditional-update object-store backend over `store`. With a scope,
    /// its mutations are accounted to it and its reads go through
    /// `retrying` ([`Self::with_scope_and_retrying`]).
    fn remote(
        store: Arc<DynObjectStore>,
        retrying: Option<Arc<DynObjectStore>>,
        codec: UriCodec,
        scope: Option<StorageIoScope>,
    ) -> Self {
        let adapter = Self {
            store,
            scope: None,
            codec,
            supports_conditional_update: true,
            #[cfg(test)]
            omit_read_etag: false,
            #[cfg(test)]
            omit_write_etag: false,
            read_through: None,
        };
        match (scope, retrying) {
            (Some(scope), Some(retrying)) => adapter.with_scope_and_retrying(scope, retrying),
            _ => adapter,
        }
    }

    /// S3 backend scoped to the bucket named in `root_uri`. Credentials and
    /// endpoint come from the standard `AWS_*` environment variables (the
    /// same ones Lance reads for its dataset stores).
    pub fn s3_from_root_uri(root_uri: &str) -> Result<Self> {
        Self::s3_from_root_uri_with_scope(root_uri, None)
    }

    /// Single-attempt S3 mutations accounted to the supplied owner.
    pub fn s3_from_root_uri_scoped(root_uri: &str, scope: StorageIoScope) -> Result<Self> {
        Self::s3_from_root_uri_with_scope(root_uri, Some(scope))
    }

    fn s3_from_root_uri_with_scope(root_uri: &str, scope: Option<StorageIoScope>) -> Result<Self> {
        let location = parse_s3_uri(root_uri)?;
        Self::s3_from_builder(
            s3_bucket_builder(&location.bucket),
            location.bucket,
            root_uri,
            scope,
        )
    }

    /// The one `s3://` adapter construction ([`s3_clients_from`]), whether
    /// `builder` was captured or read from the environment: a scoped adapter
    /// reads through a retrying client and writes single-attempt, whatever
    /// retry `builder` carries; an unscoped one keeps `builder`'s retry.
    fn s3_from_builder(
        builder: AmazonS3Builder,
        bucket: String,
        root_uri: &str,
        scope: Option<StorageIoScope>,
    ) -> Result<Self> {
        let (store, retrying) = s3_clients_from(builder, root_uri, scope.is_some())?;
        Ok(Self::remote(
            store,
            retrying,
            UriCodec::S3 { bucket },
            scope,
        ))
    }

    /// Azure backend selected from the process-wide canonical root snapshot.
    pub fn azure_from_root_uri(root_uri: &str) -> Result<Self> {
        let root = CanonicalAzureRoot::from_env(root_uri)?;
        Self::azure_from_root(&root)
    }

    /// Azure URI convenience constructor with explicit mutation accounting.
    pub fn azure_from_root_uri_scoped(root_uri: &str, scope: StorageIoScope) -> Result<Self> {
        Self::azure_from_root_scoped(&CanonicalAzureRoot::from_env(root_uri)?, scope)
    }

    /// Azure backend scoped to the canonical root's container.
    pub fn azure_from_root(root: &CanonicalAzureRoot) -> Result<Self> {
        Self::azure_from_root_with_scope(root, None)
    }

    /// Account Azure mutations without changing its independent admission
    /// boundary. Transport retries are disabled for this client.
    pub fn azure_from_root_scoped(
        root: &CanonicalAzureRoot,
        scope: StorageIoScope,
    ) -> Result<Self> {
        Self::azure_from_root_with_scope(root, Some(scope))
    }

    fn azure_from_root_with_scope(
        root: &CanonicalAzureRoot,
        scope: Option<StorageIoScope>,
    ) -> Result<Self> {
        root.verify_environment_unchanged()?;
        // Starting from `new` is load-bearing: `from_env` would refresh live
        // process state and could move control objects away from Lance after
        // CanonicalAzureRoot captured the backend selection.
        let mut builder = MicrosoftAzureBuilder::new();
        for (key, value) in &root.azure_options {
            if matches!(key.as_str(), "client_max_retries" | "client_retry_timeout") {
                continue;
            }
            let key = AzureConfigKey::from_str(key).map_err(|_| {
                StorageError::backend(
                    StorageFailureKind::Configuration,
                    format!("captured Azure option key '{key}' is not supported by object_store"),
                )
            })?;
            builder = builder.with_config(key, value.clone());
        }
        builder = builder
            .with_account(root.account_name())
            .with_container_name(root.container())
            .with_endpoint(root.storage_endpoint.clone())
            .with_use_emulator(false);
        let retrying = match scope {
            Some(_) => Some(
                builder
                    .clone()
                    .with_retry(scoped_read_retry_config())
                    .build()
                    .map_err(|_| {
                        StorageError::backend(
                            StorageFailureKind::Configuration,
                            format!(
                                "failed to initialize Azure storage for '{}'; verify the captured Azure configuration",
                                root.canonical_uri()
                            ),
                        )
                    })?,
            ),
            None => None,
        };
        if scope.is_some() {
            builder = builder.with_retry(single_attempt_retry_config());
        } else if root.azure_options.contains_key("client_max_retries") {
            builder = builder.with_retry(binding::captured_retry_config(
                root.azure_options
                    .get("client_max_retries")
                    .map(String::as_str),
                root.azure_options
                    .get("client_retry_timeout")
                    .map(String::as_str),
            )?);
        }
        let store = builder.build().map_err(|_| {
            StorageError::backend(
                StorageFailureKind::Configuration,
                format!(
                    "failed to initialize Azure storage for '{}'; verify the captured Azure configuration",
                    root.canonical_uri()
                ),
            )
        })?;
        Ok(Self::remote(
            Arc::new(store),
            retrying.map(|retrying| Arc::new(retrying) as Arc<DynObjectStore>),
            UriCodec::Azure {
                container: root.container().to_string(),
            },
            scope,
        ))
    }

    /// Google Cloud Storage backend scoped to the bucket named in `root_uri`,
    /// built from the process's captured `GOOGLE_*` configuration, the same
    /// options Lance's `gs://` datasets receive (`gcs_lance_storage_options`).
    /// Without explicit credentials, Google's application-default chain
    /// applies: a credentials file, then the instance metadata server.
    pub fn gcs_from_root_uri(root_uri: &str) -> Result<Self> {
        Self::gcs_from_root_uri_with_scope(root_uri, None)
    }

    /// Single-attempt Google Cloud Storage mutations accounted to the
    /// supplied owner.
    pub fn gcs_from_root_uri_scoped(root_uri: &str, scope: StorageIoScope) -> Result<Self> {
        Self::gcs_from_root_uri_with_scope(root_uri, Some(scope))
    }

    fn gcs_from_root_uri_with_scope(root_uri: &str, scope: Option<StorageIoScope>) -> Result<Self> {
        // URI validity is independent of environment and is checked first.
        let location = parse_gcs_uri(root_uri)?;
        let environment = gcs::gcs_environment()?;
        let (store, retrying) = remote_clients(scope.is_some(), |retry| {
            gcs_store(&location.bucket, &environment, root_uri, retry)
        })?;
        Ok(Self::remote(
            store,
            retrying,
            UriCodec::Gcs {
                bucket: location.bucket,
            },
            scope,
        ))
    }

    /// In-memory backend for tests and embedded experiments. Implements the
    /// FULL contract including true conditional updates (unlike the local
    /// filesystem), so contract tests exercise the strong-CAS path without a
    /// bucket. State lives only as long as the adapter.
    pub fn in_memory() -> Self {
        Self {
            store: Arc::new(InMemory::new()),
            scope: None,
            codec: UriCodec::Memory,
            supports_conditional_update: true,
            #[cfg(test)]
            omit_read_etag: false,
            #[cfg(test)]
            omit_write_etag: false,
            read_through: None,
        }
    }

    /// A prepared store under DST: the in-memory backend over a frozen
    /// directory mounted at `prefix` ([`ReadThroughStore`]), so reads of the
    /// directory's objects fall through to it, every write stays in memory,
    /// and conditional updates keep the memory backend's full contract.
    pub fn read_through(frozen: Arc<FrozenDirectory>, prefix: ObjectPath) -> Self {
        Self {
            store: Arc::new(ReadThroughStore::new(
                Arc::new(InMemory::new()),
                frozen,
                prefix,
            )),
            scope: None,
            codec: UriCodec::Memory,
            supports_conditional_update: true,
            #[cfg(test)]
            omit_read_etag: false,
            #[cfg(test)]
            omit_write_etag: false,
            read_through: None,
        }
    }

    /// Storage for the graph root `root_uri` read through the base `base_uri`:
    /// an object the root does not hold is read from the base, every write
    /// and every delete marker lands under the root, and the base is never
    /// written. Both are root URIs of one backend: two local directories, or
    /// two `s3://` prefixes of one endpoint (the base may be another bucket).
    /// The root is the layer of a [`ReadThroughMount`], so a later adapter
    /// over the same root finds the same graph, and
    /// [`StorageAdapter::read_through_mount`] hands the mount to the other
    /// stores of the root.
    ///
    /// # Errors
    /// When the two roots are not of one kind, when that kind is neither
    /// local nor S3, when the root and the base are one directory or prefix
    /// or one lies inside the other, under one bucket name or two, when an
    /// `s3://` root or base does not name one key (a percent escape, a query,
    /// an empty path segment), when the base cannot be listed or holds a
    /// symlink, or when the root's delete markers cannot be listed.
    pub async fn durable_read_through(base_uri: &str, root_uri: &str) -> Result<Self> {
        Self::durable_read_through_with_scope(base_uri, root_uri, None).await
    }

    async fn durable_read_through_with_scope(
        base_uri: &str,
        root_uri: &str,
        scope: Option<StorageIoScope>,
    ) -> Result<Self> {
        let kind = storage_kind_for_uri(root_uri)?;
        if storage_kind_for_uri(base_uri)? != kind {
            return Err(StorageError::backend(
                StorageFailureKind::Configuration,
                format!(
                    "read-through storage needs a base and a clone root of one kind, got '{base_uri}' and '{root_uri}'"
                ),
            ));
        }
        match kind {
            StorageKind::Local => {
                let adapter = Self::local_read_through(base_uri, root_uri).await?;
                Ok(match scope {
                    Some(scope) => adapter.with_scope(scope),
                    None => adapter,
                })
            }
            StorageKind::S3 => {
                Self::s3_read_through(base_uri, root_uri, scope, s3_bucket_builder).await
            }
            StorageKind::Azure | StorageKind::Gcs => Err(StorageError::backend(
                StorageFailureKind::Configuration,
                format!("read-through storage needs a local or s3 clone root, got '{root_uri}'"),
            )),
        }
    }

    /// The S3 instance of [`Self::durable_read_through`]: both clients from
    /// `bucket_builder` (the standard `AWS_*` environment, so one endpoint by
    /// construction), the base's index from one listing, the mount named by the
    /// clone root's bucket and prefix. Under a scope the open reads the root
    /// as the adapter will: its reads retry and its marker write is a
    /// single-attempt mutation of the scope.
    async fn s3_read_through(
        base_uri: &str,
        root_uri: &str,
        scope: Option<StorageIoScope>,
        bucket_builder: impl Fn(&str) -> AmazonS3Builder,
    ) -> Result<Self> {
        let root = parse_s3_uri(root_uri)?;
        let base = parse_s3_uri(base_uri)?;
        let root_key = s3_root_key(root_uri)?;
        let base_key = s3_root_key(base_uri)?;
        if root.bucket == base.bucket && s3_prefixes_overlap(root_key.as_ref(), base_key.as_ref()) {
            return Err(StorageError::backend(
                StorageFailureKind::Configuration,
                format!(
                    "read-through storage needs a clone root and a base that do not contain each other, got '{root_uri}' and '{base_uri}'"
                ),
            ));
        }
        let base_store = build_s3_store(bucket_builder(&base.bucket), base_uri)?;
        let (layer, retrying) =
            s3_clients_from(bucket_builder(&root.bucket), root_uri, scope.is_some())?;
        let opener = match (&scope, &retrying) {
            (Some(scope), Some(retrying)) => {
                scope.wrap_object_stores(Arc::clone(retrying), Arc::clone(&layer))
            }
            _ => Arc::clone(&layer),
        };
        let mount = s3_clone_mount(
            base_store,
            base_uri,
            base_key,
            opener.as_ref(),
            root_uri,
            root_key,
        )
        .await?
        .in_bucket(root.bucket.as_str());
        let adapter = Self {
            store: Arc::new(mount.store(layer)),
            scope: None,
            codec: UriCodec::S3 {
                bucket: root.bucket,
            },
            supports_conditional_update: true,
            #[cfg(test)]
            omit_read_etag: false,
            #[cfg(test)]
            omit_write_etag: false,
            read_through: Some(mount.clone()),
        };
        Ok(match (scope, retrying) {
            (Some(scope), Some(retrying)) => {
                let retrying: Arc<dyn ObjectStore> = Arc::new(mount.store(retrying));
                adapter.with_scope_and_retrying(scope, retrying)
            }
            _ => adapter,
        })
    }

    /// The local instance of [`Self::durable_read_through`].
    async fn local_read_through(base_uri: &str, root_uri: &str) -> Result<Self> {
        let root = absolutize_lexically(local_path_from_uri(root_uri)?)?;
        let base = absolutize_lexically(local_path_from_uri(base_uri)?)?;
        let held = resolve_existing(&root);
        let read = resolve_existing(&base);
        if held.starts_with(&read) || read.starts_with(&held) {
            return Err(StorageError::backend(
                StorageFailureKind::Configuration,
                format!(
                    "read-through storage needs a clone root and a base that do not contain each other, got '{root_uri}' and '{base_uri}'"
                ),
            ));
        }
        let prefix = ObjectPath::from_absolute_path(&root).map_err(|err| {
            StorageError::backend(
                StorageFailureKind::Configuration,
                format!("invalid local object path for '{root_uri}': {err}"),
            )
        })?;
        let layer: Arc<DynObjectStore> = Arc::new(LocalFileSystem::new());
        let frozen = FrozenDirectory::local(&base)
            .await
            .map_err(|err| storage_backend_error("read_through_open", base_uri, err))?;
        let mount = ReadThroughMount::open(layer.as_ref(), frozen, prefix)
            .await
            .map_err(|err| storage_backend_error("read_through_open", root_uri, err))?;
        Ok(Self {
            store: Arc::new(mount.store(layer)),
            scope: None,
            codec: UriCodec::Local,
            supports_conditional_update: false,
            #[cfg(test)]
            omit_read_etag: false,
            #[cfg(test)]
            omit_write_etag: false,
            read_through: Some(mount),
        })
    }

    /// [`Self::durable_read_through`] whose mutations belong to the supplied
    /// owner, the scope sitting above the mount as it sits above a plain
    /// store of the same backend.
    pub async fn durable_read_through_scoped(
        base_uri: &str,
        root_uri: &str,
        scope: StorageIoScope,
    ) -> Result<Self> {
        Self::durable_read_through_with_scope(base_uri, root_uri, Some(scope)).await
    }

    /// Shared body of the bounded existence-tolerant reads: one ranged GET of
    /// at most `max_bytes + 1` bytes, `NotFound` mapped to `Ok(None)`, and a
    /// `ResourceLimit` (tagged `resource`) when the object exceeds the bound.
    /// `decode` turns the in-bounds body into the caller's value; it borrows
    /// the fetched buffer, so neither caller copies twice.
    async fn bounded_get<T>(
        &self,
        uri: &str,
        max_bytes: u64,
        resource: &str,
        decode: impl FnOnce(&[u8]) -> Result<T>,
    ) -> Result<Option<T>> {
        let location = self.object_path(uri)?;
        let end = max_bytes.checked_add(1).ok_or_else(|| {
            StorageError::internal(format!(
                "bounded storage read limit overflows for '{uri}': {max_bytes}"
            ))
        })?;
        let bytes = match self.store.get_range(&location, 0..end).await {
            Ok(bytes) => bytes,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(err) => return Err(storage_backend_error("bounded_read", uri, err)),
        };
        let actual = u64::try_from(bytes.len()).map_err(|_| {
            StorageError::internal(format!(
                "bounded storage read length exceeds u64 for '{uri}'"
            ))
        })?;
        if actual > max_bytes {
            return Err(StorageError::ResourceLimit {
                resource: resource.to_string(),
                limit: max_bytes,
                actual,
                uri: uri.to_string(),
            });
        }
        decode(bytes.as_ref()).map(Some)
    }

    fn object_path(&self, uri: &str) -> Result<ObjectPath> {
        match &self.codec {
            UriCodec::Local => {
                let path = absolutize_lexically(local_path_from_uri(uri)?)?;
                ObjectPath::from_absolute_path(&path).map_err(|err| {
                    StorageError::backend(
                        StorageFailureKind::Configuration,
                        format!("invalid local object path for '{}': {}", uri, err),
                    )
                })
            }
            UriCodec::S3 { bucket } => {
                let location = parse_s3_uri(uri)?;
                if &location.bucket != bucket {
                    return Err(StorageError::backend(
                        StorageFailureKind::Configuration,
                        format!(
                            "s3 storage bucket mismatch for '{}': expected '{}', found '{}'",
                            uri, bucket, location.bucket
                        ),
                    ));
                }
                if location.key.is_empty() {
                    return Err(StorageError::backend(
                        StorageFailureKind::Configuration,
                        format!("s3 storage path is empty for '{}'", uri),
                    ));
                }
                ObjectPath::parse(&location.key).map_err(|err| {
                    StorageError::backend(
                        StorageFailureKind::Configuration,
                        format!("invalid s3 object path for '{}': {}", uri, err),
                    )
                })
            }
            UriCodec::Azure { container } => {
                let location = parse_azure_uri(uri)?;
                if &location.container != container {
                    return Err(StorageError::backend(
                        StorageFailureKind::Configuration,
                        format!(
                            "Azure storage container mismatch for '{}': expected '{}', found '{}'",
                            uri, container, location.container
                        ),
                    ));
                }
                if location.key.is_empty() {
                    return Err(StorageError::backend(
                        StorageFailureKind::Configuration,
                        format!("Azure storage path is empty for '{}'", uri),
                    ));
                }
                ObjectPath::parse(&location.key).map_err(|err| {
                    StorageError::backend(
                        StorageFailureKind::Configuration,
                        format!("invalid Azure object path for '{}': {}", uri, err),
                    )
                })
            }
            UriCodec::Gcs { bucket } => {
                let location = parse_gcs_uri(uri)?;
                if &location.bucket != bucket {
                    return Err(StorageError::backend(
                        StorageFailureKind::Configuration,
                        format!(
                            "gcs storage bucket mismatch for '{}': expected '{}', found '{}'",
                            uri, bucket, location.bucket
                        ),
                    ));
                }
                if location.key.is_empty() {
                    return Err(StorageError::backend(
                        StorageFailureKind::Configuration,
                        format!("gcs storage path is empty for '{}'", uri),
                    ));
                }
                ObjectPath::parse(&location.key).map_err(|err| {
                    StorageError::backend(
                        StorageFailureKind::Configuration,
                        format!("invalid gcs object path for '{}': {}", uri, err),
                    )
                })
            }
            UriCodec::Memory => {
                // DST: accept the harness's scheme-carrying roots
                // (shared-memory://name/key) — that scheme is namespacing
                // only; the authority+path becomes the opaque key. Only
                // this one scheme, and only under `dst`: default builds
                // keep the base behavior (scheme-carrying keys error in
                // ObjectPath::parse).
                #[cfg(feature = "dst")]
                let key = uri.strip_prefix(SHARED_MEMORY_SCHEME_PREFIX).unwrap_or(uri);
                #[cfg(not(feature = "dst"))]
                let key = uri;
                ObjectPath::parse(key.trim_start_matches('/')).map_err(|err| {
                    StorageError::backend(
                        StorageFailureKind::Configuration,
                        format!("invalid memory object path for '{}': {}", uri, err),
                    )
                })
            }
        }
    }

    async fn read_azure_rename_part(
        &self,
        from: &ObjectPath,
        from_uri: &str,
        source_etag: &str,
        start: u64,
        end: u64,
    ) -> Result<PutPayload> {
        let expected = end.checked_sub(start).ok_or_else(|| {
            StorageError::backend(
                StorageFailureKind::Permanent,
                format!(
                    "storage rename_read failed for '{}': invalid range {start}..{end}",
                    redacted_storage_uri(from_uri)
                ),
            )
        })?;
        let result = self
            .store
            .get_opts(
                from,
                GetOptions::new()
                    .with_if_match(Some(source_etag.to_string()))
                    .with_range(Some(start..end)),
            )
            .await
            .map_err(|err| storage_backend_error("rename_read", from_uri, err))?;
        let bytes = result
            .bytes()
            .await
            .map_err(|err| storage_backend_error("rename_read", from_uri, err))?;
        let actual = u64::try_from(bytes.len()).map_err(|_| {
            StorageError::backend(
                StorageFailureKind::Permanent,
                format!(
                    "storage rename_read failed for '{}': response length exceeds u64",
                    redacted_storage_uri(from_uri)
                ),
            )
        })?;
        if actual != expected {
            return Err(StorageError::backend(
                StorageFailureKind::Permanent,
                format!(
                    "storage rename_read failed for '{}': expected {expected} bytes for range \
                     {start}..{end}, received {actual}",
                    redacted_storage_uri(from_uri)
                ),
            ));
        }
        Ok(PutPayload::from(bytes))
    }

    async fn abort_azure_rename_after_error(
        upload: &mut Box<dyn object_store::MultipartUpload>,
        to_uri: &str,
        primary: StorageError,
    ) -> StorageError {
        match upload.abort().await {
            Ok(()) => primary,
            Err(abort_error) => StorageError::backend(
                StorageFailureKind::Unknown,
                format!(
                    "{primary}; storage rename_abort failed for '{}': {abort_error}",
                    redacted_storage_uri(to_uri)
                ),
            ),
        }
    }

    /// Map a non-already-exists `PutMode::Create` failure. The local backend
    /// publishes create-if-absent via `std::fs::hard_link` (omnigraph#453),
    /// so probing the destination directory distinguishes "this filesystem
    /// cannot do create-if-absent" from a generic backend failure.
    fn create_if_absent_error(&self, uri: &str, err: object_store::Error) -> StorageError {
        // A scoped refusal must not start unaccounted diagnostic writes after
        // mutation admission has closed or become uncertain.
        if self.scope.is_none()
            && matches!(self.codec, UriCodec::Local)
            && let Ok(path) = local_path_from_uri(uri)
            && let Ok(path) = absolutize_lexically(path)
            && let Some(dir) = path.parent()
            && let Some(link_error) = hard_link_refusal_in(dir)
        {
            let message = format!(
                "the filesystem at '{}' does not support hard links, which the local storage backend requires for atomic create-if-absent writes (seen on Android app storage, FAT/exFAT, and some network mounts); move the graph to a filesystem with hard-link support or use an S3-compatible backend: {}",
                dir.display(),
                link_error
            );
            return StorageError::io_context(link_error, message);
        }
        storage_backend_error("write_if_absent", uri, err)
    }

    /// The client that carries this adapter's conditional requests. An
    /// unscoped remote client retries internally, so its answer can follow
    /// an earlier copy of the same request; a scope's client sends once.
    fn request_client(&self) -> RequestClient {
        if self.scope.is_none()
            && matches!(
                self.codec,
                UriCodec::S3 { .. } | UriCodec::Azure { .. } | UriCodec::Gcs { .. }
            )
        {
            RequestClient::Repeating
        } else {
            RequestClient::SingleAttempt
        }
    }

    /// What one failed copy of a conditional put says; `update` is an
    /// if-match. The local filesystem finishes a put before it answers and
    /// publishes it last, by a link or a rename with no fsync after it
    /// (`LocalFileSystem::new()` leaves fsync off), so its error means the
    /// put did not apply.
    fn conditional_answer<T>(
        &self,
        error: object_store::Error,
        update: bool,
    ) -> Answer<T, object_store::Error> {
        match &error {
            object_store::Error::Precondition { .. } => return Answer::Conflict(error),
            // A create met an object. An if-match's "already exists" is S3's
            // 409 for another conditional write to the key in flight: this
            // copy did not apply and the version may still hold, so it is
            // classified below and re-issued.
            object_store::Error::AlreadyExists { .. } if !update => {
                return Answer::Conflict(error);
            }
            // An if-match on an absent object can never apply.
            object_store::Error::NotFound { .. } if update => return Answer::Conflict(error),
            _ => {}
        }
        if self.codec == UriCodec::Local {
            return Answer::Refused(error);
        }
        match conditional::classify_failed_request(&error, self.request_client()) {
            conditional::FailedRequest::Refused => Answer::Refused(error),
            conditional::FailedRequest::Ambiguous => Answer::Lost(error),
        }
    }

    /// Send one conditional put until an answer ends it (see
    /// [`ConditionalRequest`]). A first conflict ends it only on a
    /// single-attempt client; on a repeating one it may answer this call's
    /// own earlier copy.
    async fn send_conditional_put(
        &self,
        op: &'static str,
        location: &ObjectPath,
        payload: &PutPayload,
        mode: PutMode,
    ) -> Resolution<object_store::PutResult, object_store::Error> {
        let update = matches!(mode, PutMode::Update(_));
        let mut request =
            ConditionalRequest::new(self.request_client() == RequestClient::SingleAttempt);
        loop {
            let answer = match self
                .store
                .put_opts(location, payload.clone(), mode.clone().into())
                .await
            {
                Ok(result) => Answer::Applied(result),
                Err(error) => self.conditional_answer(error, update),
            };
            match request.answer(answer) {
                Step::Done(resolution) => return resolution,
                Step::Reissue {
                    error,
                    reissue,
                    pause,
                } => {
                    log_conditional_reissue(op, reissue, &error);
                    tokio::time::sleep(pause).await;
                }
            }
        }
    }

    /// The token a conditional-update backend compares server-side: the
    /// object generation on Google Cloud Storage, whose `object_store` client
    /// sends `x-goog-if-generation-match` from `UpdateVersion::version` and
    /// never from the ETag, and the ETag everywhere else.
    fn remote_token(&self, e_tag: Option<String>, version: Option<String>) -> Option<String> {
        match self.codec {
            UriCodec::Gcs { .. } => version,
            _ => e_tag,
        }
    }

    /// The `If-Match` precondition naming `token`, in the field this backend
    /// compares (see [`Self::remote_token`]).
    fn update_version(&self, token: &str) -> object_store::UpdateVersion {
        match self.codec {
            UriCodec::Gcs { .. } => object_store::UpdateVersion {
                e_tag: None,
                version: Some(token.to_string()),
            },
            _ => object_store::UpdateVersion {
                e_tag: Some(token.to_string()),
                version: None,
            },
        }
    }

    /// [`required_remote_token`] naming this backend's token.
    fn required_token(&self, action: &str, uri: &str, token: Option<String>) -> Result<String> {
        let name = match self.codec {
            UriCodec::Gcs { .. } => "object generation",
            _ => "ETag",
        };
        required_remote_token(action, uri, token, name)
    }

    /// The one GET every versioned read and read-back takes: the object and
    /// its CAS token (see [`Self::remote_token`]), or the store's error
    /// (`NotFound` when no object exists).
    /// What it observes settles an earlier conditional request to the key
    /// whose precondition no longer holds (scoped.rs), so every owner read
    /// settles alike. An answer without an ETag shows nothing about the
    /// version and settles nothing.
    async fn get_observed(
        &self,
        location: &ObjectPath,
    ) -> object_store::Result<(object_store::GetResult, Option<String>)> {
        let result = self.store.get(location).await;
        if !self.supports_conditional_update {
            return result.map(|result| (result, None));
        }
        let result = match result {
            Ok(result) => result,
            Err(err) => {
                if matches!(err, object_store::Error::NotFound { .. }) {
                    self.settle_superseded(location, None);
                }
                return Err(err);
            }
        };
        let etag = self.remote_token(result.meta.e_tag.clone(), result.meta.version.clone());
        #[cfg(test)]
        let etag = if self.omit_read_etag { None } else { etag };
        if let Some(token) = &etag {
            self.settle_superseded(location, Some(token));
        }
        Ok((result, etag))
    }

    /// Read a key back after a conditional write: its bytes and its ETag,
    /// or `None` when no object exists.
    async fn read_back(
        &self,
        uri: &str,
        location: &ObjectPath,
    ) -> Result<Option<(bytes::Bytes, Option<String>)>> {
        let (result, etag) = match self.get_observed(location).await {
            Ok(observed) => observed,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(err) => return Err(storage_backend_error("read back", uri, err)),
        };
        let bytes = result
            .bytes()
            .await
            .map_err(|err| storage_backend_error("read back", uri, err))?;
        Ok(Some((bytes, etag)))
    }

    /// A read observed `location` at `observed` (absent when `None`).
    fn settle_superseded(&self, location: &ObjectPath, observed: Option<&str>) {
        if let Some(scope) = &self.scope {
            scope.settle_superseded(location, observed);
        }
    }

    /// A local replacement of `location` returned an error and so finished.
    fn settle_returned_local_write(&self, location: &ObjectPath) {
        if let Some(scope) = &self.scope {
            scope.settle_returned_local_write(location);
        }
    }

    /// DST-only bottom-count listing: every key currently held by the
    /// backing store, flat, no prefix filter. This reads BELOW every
    /// harness wrapper (the store itself is the one surface a bypass
    /// writer cannot avoid), so the DST write census can reconcile
    /// wrapper-recorded writes against ground truth. Hidden like the
    /// engine's dst seams; not part of the storage contract.
    ///
    /// UNBOUNDED and unscoped by design (census roots are universe-sized;
    /// a partial listing would hide exactly the bypass writes it exists
    /// to find) — census use on universe-scoped roots only; on a
    /// local-filesystem adapter it walks the store's whole root.
    ///
    /// # Errors
    /// When the backing store's listing fails.
    #[doc(hidden)]
    #[cfg(feature = "dst")]
    pub async fn dst_list_all_keys(&self) -> Result<Vec<String>> {
        let listing: Vec<object_store::ObjectMeta> = self
            .store
            .list(None)
            .try_collect()
            .await
            .map_err(|err| storage_backend_error("dst_list_all_keys", "<all>", err))?;
        Ok(listing
            .into_iter()
            .map(|meta| meta.location.to_string())
            .collect())
    }
}

/// Probe whether `dir` accepts new files but refuses `hard_link(2)` — the
/// signature of a filesystem without hard-link support. Returns the link
/// error only in that case; setup failures and "name taken" outcomes are
/// `None`, and callers keep their original error. Cleanup is best-effort;
/// leftover probe files fall under `list_dir`'s foreign-residue tolerance.
fn hard_link_refusal_in(dir: &Path) -> Option<std::io::Error> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static PROBE_SEQ: AtomicU64 = AtomicU64::new(0);
    let seq = PROBE_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let src = dir.join(format!("__hardlink_probe_{pid}_{seq}_src"));
    let dst = dir.join(format!("__hardlink_probe_{pid}_{seq}_dst"));
    // O_EXCL creation: never follows a pre-placed entry at the predictable
    // path (symlink attack), which instead lands in the inconclusive arm.
    if std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&src)
        .is_err()
    {
        return None;
    }
    let outcome = std::fs::hard_link(&src, &dst);
    // Remove only entries this probe created: on a failed link, `dst` is
    // either absent or a foreign pre-placed entry that must survive.
    if outcome.is_ok() {
        let _ = std::fs::remove_file(&dst);
    }
    let _ = std::fs::remove_file(&src);
    match outcome {
        Ok(()) => None,
        Err(err) if is_hard_link_capability_refusal(&err) => Some(err),
        Err(_) => None,
    }
}

/// Errors that prove the destination directory cannot provide the hard-link
/// primitive used by the local backend's atomic create-if-absent path.
/// Everything else is inconclusive and must preserve the original backend
/// failure rather than replacing it with a filesystem-capability diagnosis.
fn is_hard_link_capability_refusal(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::Unsupported
    )
}

#[async_trait]
impl StorageAdapter for ObjectStorageAdapter {
    fn io_scope(&self) -> Option<StorageIoScope> {
        self.scope.clone()
    }

    fn read_through_mount(&self) -> Option<ReadThroughMount> {
        self.read_through.clone()
    }

    async fn read_text(&self, uri: &str) -> Result<String> {
        let location = self.object_path(uri)?;
        let bytes = self
            .store
            .get(&location)
            .await
            .map_err(|err| storage_backend_error("read", uri, err))?
            .bytes()
            .await
            .map_err(|err| storage_backend_error("read", uri, err))?;

        decode_storage_text(uri, bytes.as_ref())
    }

    async fn read_text_if_exists(&self, uri: &str) -> Result<Option<String>> {
        let location = self.object_path(uri)?;
        let result = match self.store.get(&location).await {
            Ok(result) => result,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(err) => return Err(storage_backend_error("read", uri, err)),
        };
        let bytes = match result.bytes().await {
            Ok(bytes) => bytes,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(err) => return Err(storage_backend_error("read", uri, err)),
        };
        let text = decode_storage_text(uri, bytes.as_ref())?;
        Ok(Some(text))
    }

    async fn read_text_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> Result<Option<String>> {
        self.bounded_get(uri, max_bytes, "storage_text_bytes", |bytes| {
            decode_storage_text(uri, bytes)
        })
        .await
    }

    async fn read_bytes_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> Result<Option<Vec<u8>>> {
        self.bounded_get(uri, max_bytes, "storage_bytes", |bytes| Ok(bytes.to_vec()))
            .await
    }

    async fn write_text(&self, uri: &str, contents: &str) -> Result<()> {
        // Atomic visibility is the backend's contract: object stores via
        // PutObject; LocalFileSystem via an internal staged-temp + rename
        // (a reader sees the old object or the new one, never a truncated
        // in-progress write). Callers (sidecar protocol, cluster state)
        // assume it.
        let location = self.object_path(uri)?;
        self.store
            .put(&location, PutPayload::from(contents.as_bytes().to_vec()))
            .await
            .map_err(|err| storage_backend_error("write", uri, err))?;
        Ok(())
    }

    async fn write_bytes(&self, uri: &str, contents: &[u8]) -> Result<()> {
        // Same atomic-visibility contract as `write_text`, binary body.
        let location = self.object_path(uri)?;
        self.store
            .put(&location, PutPayload::from(contents.to_vec()))
            .await
            .map_err(|err| storage_backend_error("write", uri, err))?;
        Ok(())
    }

    async fn write_text_if_absent(&self, uri: &str, contents: &str) -> Result<bool> {
        // PutMode::Create: atomic no-replace publish on every backend —
        // exactly one of N concurrent claimants wins, and the winner's
        // object is fully readable at the instant it becomes visible
        // (LocalFileSystem stages the temp file completely, then
        // hard_links it; pinned by
        // `local_write_text_if_absent_is_read_visible_on_return`).
        //
        // Create applies at most once, so a lost answer is re-issued
        // unchanged. A conflict after an earlier copy of this request may
        // have been sent is read back: that copy may be what exists, or, on
        // S3, a write still in flight that the store answered 409 over.
        let location = self.object_path(uri)?;
        let payload = PutPayload::from(contents.as_bytes().to_vec());
        let lost = match self
            .send_conditional_put("write_if_absent", &location, &payload, PutMode::Create)
            .await
        {
            Resolution::Applied { .. } => return Ok(true),
            Resolution::Conflict(_) => return Ok(false),
            Resolution::Refused(error) => return Err(self.create_if_absent_error(uri, error)),
            Resolution::Unsettled { error, .. } => error,
        };
        // Equal bytes are this call's: `contents` identifies its writer.
        let read = self.read_back(uri, &location).await;
        match read.map_err(|error| error.unread_outcome("write_if_absent", uri))? {
            // The read-back's observation settled the key (`get_observed`).
            Some((bytes, _)) => Ok(bytes == contents.as_bytes()),
            None => Err(unresolved_conditional_error("write_if_absent", uri, lost)),
        }
    }

    async fn exists(&self, uri: &str) -> Result<bool> {
        // head() answers for objects; the list fallback answers for
        // "directory-shaped" URIs (e.g. a Lance dataset root, whose
        // `_versions/*.manifest` makes any committed dataset non-empty).
        // Object-store semantics throughout: only objects exist —
        // an EMPTY local directory does not (callers that probe local
        // directories use std::fs directly).
        let location = self.object_path(uri)?;
        match self.store.head(&location).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => {
                let mut entries = self.store.list(Some(&location));
                let has_prefix_entries = entries
                    .try_next()
                    .await
                    .map_err(|err| storage_backend_error("exists", uri, err))?
                    .is_some();
                Ok(has_prefix_entries)
            }
            Err(err) => Err(storage_backend_error("exists", uri, err)),
        }
    }

    async fn rename_text(&self, from_uri: &str, to_uri: &str) -> Result<()> {
        let from = self.object_path(from_uri)?;
        let to = self.object_path(to_uri)?;
        if matches!(self.codec, UriCodec::Azure { .. }) {
            // Azure Copy Blob may complete asynchronously. Control-object
            // rename instead performs ETag-pinned bounded range GETs, a
            // visibility-complete PUT, and then DELETE. It is still
            // intentionally non-atomic: a crash after PUT can leave both
            // objects, which recovery owns. Multipart blocks are provider-
            // invisible until complete; every earlier failure aborts them.
            let source = self
                .store
                .head(&from)
                .await
                .map_err(|err| storage_backend_error("rename_read", from_uri, err))?;
            let source_etag = required_remote_etag("rename_read", from_uri, source.e_tag.clone())?;

            if source.size == 0 {
                self.store
                    .put(&to, PutPayload::default())
                    .await
                    .map_err(|err| storage_backend_error("rename_write", to_uri, err))?;
            } else if source.size <= AZURE_RENAME_PART_BYTES {
                let payload = self
                    .read_azure_rename_part(&from, from_uri, &source_etag, 0, source.size)
                    .await?;
                self.store
                    .put(&to, payload)
                    .await
                    .map_err(|err| storage_backend_error("rename_write", to_uri, err))?;
            } else {
                let mut upload = self
                    .store
                    .put_multipart(&to)
                    .await
                    .map_err(|err| storage_backend_error("rename_write", to_uri, err))?;
                let mut start = 0_u64;
                while start < source.size {
                    let end = match start
                        .checked_add(AZURE_RENAME_PART_BYTES)
                        .map(|end| end.min(source.size))
                    {
                        Some(end) => end,
                        None => {
                            let error = StorageError::backend(
                                StorageFailureKind::Permanent,
                                format!(
                                    "storage rename_read failed for '{}': source range arithmetic \
                                     overflow at {start} bytes",
                                    redacted_storage_uri(from_uri)
                                ),
                            );
                            return Err(Self::abort_azure_rename_after_error(
                                &mut upload,
                                to_uri,
                                error,
                            )
                            .await);
                        }
                    };
                    let payload = match self
                        .read_azure_rename_part(&from, from_uri, &source_etag, start, end)
                        .await
                    {
                        Ok(payload) => payload,
                        Err(error) => {
                            return Err(Self::abort_azure_rename_after_error(
                                &mut upload,
                                to_uri,
                                error,
                            )
                            .await);
                        }
                    };
                    if let Err(error) = upload.put_part(payload).await {
                        let error = storage_backend_error("rename_write", to_uri, error);
                        return Err(Self::abort_azure_rename_after_error(
                            &mut upload,
                            to_uri,
                            error,
                        )
                        .await);
                    }
                    start = end;
                }
                if let Err(error) = upload.complete().await {
                    let error = storage_backend_error("rename_write", to_uri, error);
                    return Err(
                        Self::abort_azure_rename_after_error(&mut upload, to_uri, error).await,
                    );
                }
            }
            self.store
                .delete(&from)
                .await
                .map_err(|err| storage_backend_error("rename_delete", from_uri, err))?;
            return Ok(());
        }
        // LocalFileSystem overrides rename with atomic fs::rename. S3 and
        // GCS use a synchronous server-side copy + delete and may leave both
        // names after a crash.
        self.store
            .rename(&from, &to)
            .await
            .map_err(|err| storage_backend_error("rename", from_uri, err))?;
        Ok(())
    }

    async fn delete(&self, uri: &str) -> Result<()> {
        let location = self.object_path(uri)?;
        match self.store.delete(&location).await {
            Ok(()) => Ok(()),
            Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(err) => Err(storage_backend_error("delete", uri, err)),
        }
    }

    async fn list_dir(&self, dir_uri: &str) -> Result<Vec<String>> {
        // list_with_delimiter is non-recursive and path-delimited on every
        // backend (no sibling-prefix bleed: listing `__recovery` cannot
        // match `__recovery_log/...`), and returns Ok(empty) for a missing
        // directory. Output URIs are anchored on the INPUT `dir_uri` plus
        // the entry filename, so the strings round-trip byte-identically
        // into read_text/delete regardless of scheme (plain path, file://,
        // s3://).
        let anchor = dir_uri.trim_end_matches('/');
        let prefix = self.object_path(anchor)?;
        let listing = self
            .store
            .list_with_delimiter(Some(&prefix))
            .await
            .map_err(|err| storage_backend_error("list_dir", dir_uri, err))?;
        let mut out = Vec::with_capacity(listing.objects.len());
        for meta in listing.objects {
            if let Some(name) = meta.location.filename() {
                out.push(format!("{}/{}", anchor, name));
            }
        }
        Ok(out)
    }

    async fn list_dir_bounded(
        &self,
        dir_uri: &str,
        matching_suffix: &str,
        bounds: ListDirBounds,
    ) -> Result<Vec<String>> {
        // `list_with_delimiter` collects every result page before returning.
        // The recursive `list` stream lets us stop at the first over-limit
        // entry instead. Descendants are classified as irrelevant so nested
        // residue cannot evade the scan bounds; only direct suffix matches
        // reach the returned inventory.
        let anchor = dir_uri.trim_end_matches('/');
        let prefix = self.object_path(anchor)?;
        let mut listing = self.store.list(Some(&prefix));
        let mut matching_entries = 0_u64;
        let mut irrelevant_entries = 0_u64;
        let mut uri_bytes = 0_u64;
        let max_matching_entries = u64::try_from(bounds.max_matching_entries).unwrap_or(u64::MAX);
        let max_irrelevant_entries =
            u64::try_from(bounds.max_irrelevant_entries).unwrap_or(u64::MAX);
        let limit_error = |resource: &str, limit: u64, actual: u64| StorageError::ResourceLimit {
            resource: resource.to_string(),
            limit,
            actual,
            uri: dir_uri.to_string(),
        };
        let anchor_bytes = u64::try_from(anchor.len())
            .map_err(|_| limit_error("storage_list_uri_bytes", bounds.max_uri_bytes, u64::MAX))?;
        let prefix_bytes = u64::try_from(prefix.as_ref().len())
            .map_err(|_| limit_error("storage_list_uri_bytes", bounds.max_uri_bytes, u64::MAX))?;
        let mut out = Vec::with_capacity(bounds.max_matching_entries.min(1024));

        while let Some(meta) = listing
            .try_next()
            .await
            .map_err(|err| storage_backend_error("bounded_list_dir", dir_uri, err))?
        {
            let mut parts = meta.location.prefix_match(&prefix).ok_or_else(|| {
                StorageError::internal(format!(
                    "bounded directory list for '{dir_uri}' returned out-of-prefix object '{}'",
                    meta.location
                ))
            })?;
            let Some(first_part) = parts.next() else {
                // ObjectStore::list excludes the exact prefix itself. Stay
                // defensive if a custom backend violates that contract
                // without charging or returning a phantom child.
                continue;
            };
            let is_direct_child = parts.next().is_none();
            let location_bytes = u64::try_from(meta.location.as_ref().len()).map_err(|_| {
                limit_error("storage_list_uri_bytes", bounds.max_uri_bytes, u64::MAX)
            })?;
            let relative_bytes = location_bytes
                .checked_sub(prefix_bytes)
                .and_then(|bytes| {
                    if prefix_bytes == 0 {
                        Some(bytes)
                    } else {
                        bytes.checked_sub(1)
                    }
                })
                .ok_or_else(|| {
                    StorageError::internal(format!(
                        "bounded directory list for '{dir_uri}' returned malformed child '{}'",
                        meta.location
                    ))
                })?;

            let entry_uri_bytes = anchor_bytes
                .checked_add(1)
                .and_then(|bytes| bytes.checked_add(relative_bytes))
                .ok_or_else(|| {
                    limit_error("storage_list_uri_bytes", bounds.max_uri_bytes, u64::MAX)
                })?;
            uri_bytes = uri_bytes.checked_add(entry_uri_bytes).ok_or_else(|| {
                limit_error("storage_list_uri_bytes", bounds.max_uri_bytes, u64::MAX)
            })?;
            if uri_bytes > bounds.max_uri_bytes {
                return Err(limit_error(
                    "storage_list_uri_bytes",
                    bounds.max_uri_bytes,
                    uri_bytes,
                ));
            }

            let direct_matching_name = is_direct_child
                .then_some(first_part.as_ref())
                .filter(|name| name.ends_with(matching_suffix));
            if let Some(name) = direct_matching_name {
                matching_entries = matching_entries.checked_add(1).ok_or_else(|| {
                    limit_error(
                        "storage_list_matching_entries",
                        max_matching_entries,
                        u64::MAX,
                    )
                })?;
                if matching_entries > max_matching_entries {
                    return Err(limit_error(
                        "storage_list_matching_entries",
                        max_matching_entries,
                        matching_entries,
                    ));
                }
                out.push(format!("{anchor}/{name}"));
            } else {
                irrelevant_entries = irrelevant_entries.checked_add(1).ok_or_else(|| {
                    limit_error(
                        "storage_list_irrelevant_entries",
                        max_irrelevant_entries,
                        u64::MAX,
                    )
                })?;
                if irrelevant_entries > max_irrelevant_entries {
                    return Err(limit_error(
                        "storage_list_irrelevant_entries",
                        max_irrelevant_entries,
                        irrelevant_entries,
                    ));
                }
            }
        }
        Ok(out)
    }

    async fn read_text_versioned(&self, uri: &str) -> Result<(String, String)> {
        let location = self.object_path(uri)?;
        let (result, etag) = self
            .get_observed(&location)
            .await
            .map_err(|err| storage_backend_error("read", uri, err))?;
        let bytes = result
            .bytes()
            .await
            .map_err(|err| storage_backend_error("read", uri, err))?;
        // The token SOURCE must agree with the write_text_if_match strategy
        // below: conditional-update backends compare ETags server-side, so
        // the token is the ETag (the generation on GCS); the local emulation
        // compares content, so the token is the content hash. Mixing them
        // makes every CAS lose.
        let version = if self.supports_conditional_update {
            self.required_token("read", uri, etag)?
        } else {
            local_version_token(&bytes)
        };
        let text = decode_storage_text(uri, bytes.as_ref())?;
        Ok((text, version))
    }

    async fn read_text_versioned_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> Result<Option<(String, String)>> {
        let location = self.object_path(uri)?;
        // A normal GET handles empty objects (an HTTP byte range cannot), and
        // exposes the exact generation's size/token before body collection.
        let (result, etag) = match self.get_observed(&location).await {
            Ok(observed) => observed,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(err) => return Err(storage_backend_error("bounded_read", uri, err)),
        };
        let limit_error = |actual| StorageError::ResourceLimit {
            resource: "storage_text_bytes".to_string(),
            limit: max_bytes,
            actual,
            uri: uri.to_string(),
        };
        let expected_bytes = result.meta.size;
        if expected_bytes > max_bytes {
            return Err(limit_error(expected_bytes));
        }
        let remote_token = if self.supports_conditional_update {
            Some(self.required_token("bounded_read", uri, etag)?)
        } else {
            None
        };
        let mut stream = result.into_stream();
        let mut bytes = Vec::new();
        while let Some(chunk) = stream
            .try_next()
            .await
            .map_err(|err| storage_backend_error("bounded_read", uri, err))?
        {
            let actual = (bytes.len() as u64).saturating_add(chunk.len() as u64);
            if actual > max_bytes {
                return Err(limit_error(actual));
            }
            bytes.extend_from_slice(&chunk);
        }
        if bytes.len() as u64 != expected_bytes {
            return Err(StorageError::backend(
                StorageFailureKind::Permanent,
                format!(
                    "bounded storage read for '{}' expected {expected_bytes} bytes, received {}",
                    redacted_storage_uri(uri),
                    bytes.len()
                ),
            ));
        }
        let version = remote_token.unwrap_or_else(|| local_version_token(&bytes));
        Ok(Some((decode_storage_text(uri, &bytes)?, version)))
    }

    async fn write_text_if_match(
        &self,
        uri: &str,
        contents: &str,
        expected_version: &str,
    ) -> Result<Option<String>> {
        let location = self.object_path(uri)?;
        let payload = PutPayload::from(contents.as_bytes().to_vec());
        if self.supports_conditional_update {
            let version = self.update_version(expected_version);
            let lost = match self
                .send_conditional_put(
                    "write_if_match",
                    &location,
                    &payload,
                    PutMode::Update(version),
                )
                .await
            {
                Resolution::Applied { value: result, .. } => {
                    let etag = self.remote_token(result.e_tag, result.version);
                    #[cfg(test)]
                    let etag = if self.omit_write_etag { None } else { etag };
                    return Ok(Some(self.required_token("write_if_match", uri, etag)?));
                }
                Resolution::Conflict(_) => return Ok(None),
                Resolution::Refused(error) => {
                    return Err(storage_backend_error("write_if_match", uri, error));
                }
                Resolution::Unsettled { error, .. } => error,
            };
            let read = self.read_back(uri, &location).await;
            let read = read.map_err(|error| error.unread_outcome("write_if_match", uri))?;
            // What the read-back observed settled the key unless it still
            // shows the expected version (`get_observed`).
            let Some((bytes, etag)) = read else {
                return Ok(None);
            };
            let current = self
                .required_token("read back", uri, etag)
                .map_err(|error| error.unread_outcome("write_if_match", uri))?;
            if current == expected_version {
                return Err(unresolved_conditional_error("write_if_match", uri, lost));
            }
            return Ok((bytes == contents.as_bytes()).then_some(current));
        }
        // Local emulation: content-compare then atomic replace. NOT a
        // cross-process CAS (check-then-act gap) — safe under the callers'
        // lock protocol only; tracked in docs/dev/invariants.md Known Gaps.
        let current = match self.store.get(&location).await {
            Ok(result) => result
                .bytes()
                .await
                .map_err(|err| storage_backend_error("read", uri, err))?,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(err) => return Err(storage_backend_error("read", uri, err)),
        };
        if local_version_token(&current) != expected_version {
            return Ok(None);
        }
        let Err(err) = self.store.put(&location, payload).await else {
            return Ok(Some(local_version_token(contents.as_bytes())));
        };
        if self.codec != UriCodec::Local {
            return Err(storage_backend_error("write_if_match", uri, err));
        }
        // A local write has finished when it returns, so the file holds its
        // outcome and nothing of it can land later: settle the key, then read
        // which outcome it was. Left unsettled, the key would refuse every
        // later write for the life of the process.
        self.settle_returned_local_write(&location);
        let read = self.read_back(uri, &location).await;
        match read.map_err(|error| error.unread_outcome("write_if_match", uri))? {
            Some((bytes, _)) if bytes == contents.as_bytes() => {
                Ok(Some(local_version_token(contents.as_bytes())))
            }
            Some((bytes, _)) if local_version_token(&bytes) == expected_version => {
                Err(storage_backend_error("write_if_match", uri, err))
            }
            _ => Ok(None),
        }
    }

    async fn delete_prefix(&self, prefix_uri: &str) -> Result<()> {
        // Directories are a local-FS concept: a list+delete loop would
        // leave empty directory skeletons that local existence probes
        // (cluster graph_root_exists uses std Path::exists) report as
        // still-present. remove_dir_all reclaims them in one call.
        if self.codec == UriCodec::Local && self.read_through.is_none() {
            let path = absolutize_lexically(local_path_from_uri(prefix_uri)?)?;
            let request = scoped::Request::new(
                "delete_prefix",
                &object_store::path::Path::from(path.to_string_lossy().as_ref()),
                false,
            );
            let mutation = self
                .scope
                .as_ref()
                .map(|scope| scope.begin(request))
                .transpose()
                .map_err(|error| storage_backend_error("delete_prefix", prefix_uri, error))?;
            let result = match tokio::fs::remove_dir_all(&path).await {
                Ok(()) => Ok(()),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(err) => Err(StorageError::io(err)),
            };
            if result.is_ok()
                && let Some(mutation) = mutation
            {
                mutation.settle();
            }
            return result;
        }
        let prefix = self.object_path(prefix_uri.trim_end_matches('/'))?;
        if let Some(mount) = &self.read_through {
            mount
                .refuse_reserved(&prefix)
                .map_err(|err| storage_backend_error("delete_prefix", prefix_uri, err))?;
        }
        let mut entries = self.store.list(Some(&prefix));
        // Consume the backend's paginated stream without retaining the full
        // graph inventory. The caller keeps writers excluded throughout purge.
        while let Some(meta) = entries
            .try_next()
            .await
            .map_err(|err| storage_backend_error("delete_prefix", prefix_uri, err))?
        {
            match self.store.delete(&meta.location).await {
                Ok(()) => {}
                Err(object_store::Error::NotFound { .. }) => {}
                Err(err) => return Err(storage_backend_error("delete_prefix", prefix_uri, err)),
            }
        }
        if self.codec == UriCodec::Local && self.read_through.is_some() {
            return Ok(());
        }
        // ObjectStore::list is segment-scoped and excludes an exact prefix
        // object on some backends. Such a marker belongs to this root too.
        match self.store.delete(&prefix).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(err) => Err(storage_backend_error("delete_prefix", prefix_uri, err)),
        }
    }
}

pub fn storage_kind_for_uri(uri: &str) -> Result<StorageKind> {
    // `shared-memory://` is the DST harness's in-memory scheme (Lance's
    // shared-memory provider). Classified Local: universes need Local
    // layout/probe semantics while all IO is served by the injected
    // adapter. Gated on `dst`, so production builds refuse the scheme
    // like any unknown one.
    #[cfg(feature = "dst")]
    if uri.starts_with(SHARED_MEMORY_SCHEME_PREFIX) {
        return Ok(StorageKind::Local);
    }
    if uri.starts_with(S3_SCHEME_PREFIX) {
        Ok(StorageKind::S3)
    } else if uri.starts_with(AZURE_SCHEME_PREFIX) {
        Ok(StorageKind::Azure)
    } else if uri.starts_with(GCS_SCHEME_PREFIX) {
        Ok(StorageKind::Gcs)
    } else if uri.starts_with(FILE_SCHEME_PREFIX)
        || !has_uri_scheme(uri)
        || is_windows_drive_path(uri)
    {
        Ok(StorageKind::Local)
    } else {
        let scheme = uri.split_once(':').map(|(scheme, _)| scheme).unwrap_or(uri);
        let diagnostic_uri = redacted_storage_uri(uri);
        Err(StorageError::backend(
            StorageFailureKind::Configuration,
            format!("unsupported storage URI scheme '{scheme}' in '{diagnostic_uri}'"),
        ))
    }
}

pub fn storage_for_uri(uri: &str) -> Result<Arc<dyn StorageAdapter>> {
    Ok(storage_handle_for_uri(uri)?.adapter())
}

/// Select a concrete backend for control-plane authority reads and locks.
pub fn storage_handle_for_uri(uri: &str) -> Result<StorageHandle> {
    match storage_kind_for_uri(uri)? {
        StorageKind::Local => Ok(StorageHandle {
            adapter: Arc::new(ObjectStorageAdapter::local()),
            kind: StorageKind::Local,
        }),
        StorageKind::S3 => Ok(StorageHandle {
            adapter: Arc::new(ObjectStorageAdapter::s3_from_root_uri(uri)?),
            kind: StorageKind::S3,
        }),
        StorageKind::Azure => Ok(StorageHandle {
            adapter: Arc::new(ObjectStorageAdapter::azure_from_root_uri(uri)?),
            kind: StorageKind::Azure,
        }),
        StorageKind::Gcs => Ok(StorageHandle {
            adapter: Arc::new(ObjectStorageAdapter::gcs_from_root_uri(uri)?),
            kind: StorageKind::Gcs,
        }),
    }
}

/// Select a concrete single-attempt backend belonging to one mutation owner.
pub fn storage_handle_for_uri_scoped(uri: &str, scope: StorageIoScope) -> Result<StorageHandle> {
    let kind = storage_kind_for_uri(uri)?;
    let adapter = match kind {
        StorageKind::Local => ObjectStorageAdapter::local_scoped(scope),
        StorageKind::S3 => ObjectStorageAdapter::s3_from_root_uri_scoped(uri, scope)?,
        StorageKind::Azure => ObjectStorageAdapter::azure_from_root_scoped(
            &CanonicalAzureRoot::from_env(uri)?,
            scope,
        )?,
        StorageKind::Gcs => ObjectStorageAdapter::gcs_from_root_uri_scoped(uri, scope)?,
    };
    Ok(StorageHandle {
        adapter: Arc::new(adapter),
        kind,
    })
}

/// Logged with the error class alone: paths and messages can carry
/// bucket names and credentials-adjacent detail.
fn log_conditional_reissue(op: &'static str, reissue: u32, error: &object_store::Error) {
    tracing::warn!(
        op,
        reissue,
        kind = ?classify_object_store_error(error),
        "re-issuing a conditional storage write whose answer was lost"
    );
}

/// No answer settled a conditional write and the key does not show it, so
/// a copy may still land.
fn unresolved_conditional_error(action: &str, uri: &str, err: object_store::Error) -> StorageError {
    let kind = classify_object_store_error(&err);
    StorageError::Unresolved(StorageFailure::new(
        kind,
        format!(
            "storage {action} is unresolved for '{uri}': no answer settled the request and the \
             object does not show it, so a copy may still land: {err}"
        ),
    ))
}

fn single_attempt_retry_config() -> object_store::RetryConfig {
    object_store::RetryConfig {
        max_retries: 0,
        ..Default::default()
    }
}

/// A scoped adapter's reads retry the way Lance's own clients do: three
/// retries within three minutes. Its writes keep the single attempt above.
fn scoped_read_retry_config() -> object_store::RetryConfig {
    object_store::RetryConfig {
        max_retries: 3,
        retry_timeout: std::time::Duration::from_secs(180),
        ..Default::default()
    }
}

pub fn normalize_root_uri(uri: &str) -> Result<String> {
    // DST: Lance's `shared-memory://` scheme is opaque —
    // normalized like other object-store URIs, never as a local path.
    // Gated like the classification arm below, so production builds
    // refuse the scheme at every step.
    #[cfg(feature = "dst")]
    if uri.starts_with(SHARED_MEMORY_SCHEME_PREFIX) {
        return Ok(trim_trailing_slashes(uri));
    }
    match storage_kind_for_uri(uri)? {
        StorageKind::Local => {
            let path = normalize_local_path(&local_path_from_uri(uri)?);
            refuse_local_root_delimiters(&path, &['?'])?;
            Ok(path)
        }
        StorageKind::S3 => {
            s3_root_key(uri)?;
            Ok(trim_trailing_slashes(uri))
        }
        StorageKind::Azure => Ok(parse_azure_uri(uri)?.canonical_uri),
        StorageKind::Gcs => Ok(parse_gcs_uri(uri)?.canonical_uri),
    }
}

/// Refuse a local root whose spelling holds one of `delimiters`, before
/// anything is written under it. Lance reads a `?` in a dataset location as
/// the start of a URL query and writes a branch outside the root; a cluster
/// reads its `file://` root back as a URI, where `#` and `%` are delimiters
/// too. A Windows root that [`normalize_local_path`] left in the verbatim
/// form (`\\?\…`) has no plain path and is refused for that reason.
#[doc(hidden)]
pub fn refuse_local_root_delimiters(root: &str, delimiters: &[char]) -> Result<()> {
    let refusal = |reason: &str| {
        Err(StorageError::backend(
            StorageFailureKind::Configuration,
            format!("local storage root '{root}' {reason}"),
        ))
    };
    if cfg!(windows) && root.starts_with(r"\\?\") {
        return refusal(
            "has no plain Windows path: it is longer than 260 characters or holds a name \
             Windows reserves (such as CON, or one ending in a dot or a space); move the graph \
             or cluster to a shorter path without ?, # or %",
        );
    }
    match root.chars().find(|ch| delimiters.contains(ch)) {
        Some(delimiter) => refusal(&format!(
            "holds '{delimiter}', which a storage location reads as a URI delimiter; move the \
             graph or cluster to a path without ?, # or %"
        )),
        None => Ok(()),
    }
}

/// Process-local identity used to share writer queues across handles for the
/// same graph root.
///
/// The storage URI remains unchanged: this identity is used only as the key in
/// the in-process queue registry. Local paths are first made absolute
/// lexically, then the deepest canonicalizable ancestor is resolved so aliases
/// through symlinks converge. Any suffix that does not exist yet is appended
/// unchanged, which makes the identity safe to compute before `init` creates
/// the graph directory. Object-store and caller-defined URI schemes are opaque
/// and retain their normalized spelling.
#[doc(hidden)]
pub fn write_queue_root_identity(normalized_root: &str) -> Result<String> {
    let local_path = if normalized_root.starts_with(FILE_SCHEME_PREFIX) {
        local_path_from_file_uri(normalized_root)?
    } else if Path::new(normalized_root).is_absolute() {
        PathBuf::from(normalized_root)
    } else if has_uri_scheme(normalized_root) {
        return Ok(normalized_root.to_string());
    } else {
        PathBuf::from(normalized_root)
    };

    let absolute = absolutize_lexically(local_path)?;
    let mut ancestor = absolute.as_path();
    let mut suffix = Vec::new();

    let identity = loop {
        if let Ok(canonical) = std::fs::canonicalize(ancestor) {
            let mut identity = canonical;
            for component in suffix.iter().rev() {
                identity.push(component);
            }
            break normalize_local_path(&identity);
        }

        let Some(name) = ancestor.file_name() else {
            // Filesystem roots should always canonicalize. Falling back to the
            // lexical absolute path preserves queue availability on unusual
            // platforms/filesystems without changing the storage root.
            break normalize_local_path(&absolute);
        };
        suffix.push(name.to_os_string());
        let Some(parent) = ancestor.parent() else {
            break normalize_local_path(&absolute);
        };
        ancestor = parent;
    };
    // A resolved alias can lead into a path with `?`, and on Windows a path
    // with no plain form keeps the verbatim `\\?\` prefix.
    refuse_local_root_delimiters(&identity, &['?'])?;
    Ok(identity)
}

pub fn join_uri(root_uri: &str, relative_path: &str) -> String {
    let relative_path = relative_path.trim_start_matches('/');
    match storage_kind_for_uri(root_uri) {
        Ok(kind) if kind.is_object_store() => {
            let root = trim_trailing_slashes(root_uri);
            if root.is_empty() {
                relative_path.to_string()
            } else {
                format!("{}/{}", root, relative_path)
            }
        }
        Ok(_) => {
            let root = if root_uri.starts_with(FILE_SCHEME_PREFIX) {
                local_path_from_file_uri(root_uri)
                    .map(|path| normalize_local_path(&path))
                    .unwrap_or_else(|_| trim_trailing_slashes(root_uri))
            } else {
                normalize_local_path(Path::new(root_uri))
            };
            let joined = Path::new(&root).join(relative_path);
            normalize_local_path(&joined)
        }
        Err(_) => {
            // Joining is intentionally infallible for legacy internal callers,
            // but an unknown URI is never reinterpreted as a filesystem path.
            // Backend selection/normalization remains the fail-closed gate.
            let root = trim_trailing_slashes(root_uri);
            format!("{root}/{relative_path}")
        }
    }
}

fn local_path_from_uri(uri: &str) -> Result<PathBuf> {
    if uri.starts_with(FILE_SCHEME_PREFIX) {
        return local_path_from_file_uri(uri);
    }
    Ok(PathBuf::from(uri))
}

fn has_uri_scheme(value: &str) -> bool {
    let Some(colon) = value.find(':') else {
        return false;
    };
    let scheme = &value[..colon];
    !scheme.is_empty()
        && scheme.as_bytes()[0].is_ascii_alphabetic()
        && scheme
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'-' | b'.'))
}

fn is_windows_drive_path(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && matches!(bytes[2], b'/' | b'\\')
}

/// `path` with its longest existing ancestor resolved through symlinks, so
/// two spellings of one directory compare equal.
fn resolve_existing(path: &Path) -> PathBuf {
    let mut missing = Vec::new();
    let mut existing = path;
    loop {
        if let Ok(resolved) = std::fs::canonicalize(existing) {
            return missing
                .iter()
                .rev()
                .fold(resolved, |path, name| path.join(name));
        }
        let (Some(parent), Some(name)) = (existing.parent(), existing.file_name()) else {
            return path.to_path_buf();
        };
        missing.push(name);
        existing = parent;
    }
}

/// Lexically absolutize a local path: join relative paths onto the current
/// working directory and fold `.` / `..` components, without touching the
/// filesystem. Required because `object_store::path::Path` rejects
/// relative and dot segments, while callers (the CLI in particular) pass
/// paths like `./graph.omni` verbatim.
#[doc(hidden)]
pub fn absolutize_lexically(path: PathBuf) -> Result<PathBuf> {
    let joined = if path.is_absolute() {
        path
    } else {
        std::env::current_dir()
            .map_err(|err| {
                let message = format!(
                    "cannot resolve relative storage path '{}': {}",
                    path.display(),
                    err
                );
                StorageError::io_context(err, message)
            })?
            .join(path)
    };
    let mut out = PathBuf::new();
    for component in joined.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other),
        }
    }
    Ok(out)
}

fn local_path_from_file_uri(uri: &str) -> Result<PathBuf> {
    let url = Url::parse(uri).map_err(|err| {
        StorageError::backend(
            StorageFailureKind::Configuration,
            format!("invalid file uri '{}': {}", uri, err),
        )
    })?;
    // A path holds no query or fragment; `to_file_path` would drop one and
    // name another directory than the one written.
    if url.query().is_some() || url.fragment().is_some() {
        return Err(StorageError::backend(
            StorageFailureKind::Configuration,
            format!(
                "file uri '{}' has a query or a fragment, which no local path holds; move the \
                 graph or cluster to a path without ?, # or %",
                redacted_storage_uri(uri)
            ),
        ));
    }
    url.to_file_path().map_err(|_| {
        StorageError::backend(
            StorageFailureKind::Configuration,
            format!("invalid file uri '{}'", uri),
        )
    })
}

/// An S3 client builder for `bucket` from the standard `AWS_*` environment:
/// the endpoint override, plain HTTP where the endpoint or `AWS_ALLOW_HTTP`
/// asks for it, and path-style requests under `AWS_S3_FORCE_PATH_STYLE`.
fn s3_bucket_builder(bucket: &str) -> AmazonS3Builder {
    let mut builder = AmazonS3Builder::from_env().with_bucket_name(bucket);
    if let Some(endpoint) = env::var("AWS_ENDPOINT_URL_S3")
        .ok()
        .or_else(|| env::var("AWS_ENDPOINT_URL").ok())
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
}

/// The client of `bucket`, built from the `AWS_*` environment as `configure`
/// leaves it ([`build_s3_store`]), for a test that reads a bucket beside the
/// adapter under test.
#[cfg(any(test, feature = "test-util"))]
fn s3_store(
    bucket: &str,
    root_uri: &str,
    configure: impl FnOnce(AmazonS3Builder) -> AmazonS3Builder,
) -> Result<Arc<DynObjectStore>> {
    build_s3_store(configure(s3_bucket_builder(bucket)), root_uri)
}

/// The client `builder` describes, whether its configuration was captured or
/// read from the environment. In a test or a DST build a simulated bucket that
/// answers to the bucket `builder` names is the client, and nothing is built.
fn build_s3_store(builder: AmazonS3Builder, root_uri: &str) -> Result<Arc<DynObjectStore>> {
    #[cfg(any(test, feature = "dst"))]
    if let Some(simulated) = builder
        .get_config_value(&object_store::aws::AmazonS3ConfigKey::Bucket)
        .and_then(|bucket| simulated_bucket::bucket(simulated_bucket::Provider::S3, &bucket))
    {
        return Ok(simulated);
    }
    match builder.build() {
        Ok(store) => Ok(Arc::new(store)),
        Err(err) => Err(StorageError::backend(
            classify_object_store_error(&err),
            format!("failed to initialize s3 storage for '{root_uri}': {err}"),
        )),
    }
}

/// Every object key in `bucket` under the key prefix `prefix`, as the bucket
/// stores it, sorted. No URI is derived, so a test can see the keys every
/// route wrote, whichever spelling it used. `prefix` is a key, taken literally.
#[cfg(any(test, feature = "test-util"))]
pub async fn s3_bucket_keys(bucket: &str, prefix: &str) -> Result<Vec<String>> {
    let uri = format!("s3://{bucket}/{prefix}");
    let store = s3_store(bucket, &uri, |builder| builder)?;
    let prefix = ObjectPath::parse(prefix).map_err(|err| {
        StorageError::backend(
            StorageFailureKind::Configuration,
            format!("invalid s3 key prefix '{prefix}': {err}"),
        )
    })?;
    let mut keys = store
        .list(Some(&prefix))
        .map_ok(|meta| meta.location.to_string())
        .try_collect::<Vec<_>>()
        .await
        .map_err(|err| storage_backend_error("list", &uri, err))?;
    keys.sort();
    Ok(keys)
}

/// The clients of one `s3://` root: the store its reads and writes go to and,
/// when `scoped`, a second client with bounded retries for its reads, the
/// first then single-attempt (`ObjectStorageAdapter::with_scope_and_retrying`).
/// They come from a configured `builder`, the one construction every `s3://`
/// adapter and clone uses, captured or not: [`remote_clients`] over
/// [`build_s3_store`]. A scoped root's reads retry by
/// [`scoped_read_retry_config`] and its writes are single-attempt whatever
/// `builder` carries; an unscoped root keeps `builder`'s own retry.
fn s3_clients_from(
    builder: AmazonS3Builder,
    root_uri: &str,
    scoped: bool,
) -> Result<(Arc<DynObjectStore>, Option<Arc<DynObjectStore>>)> {
    remote_clients(scoped, |retry| {
        let builder = builder.clone();
        build_s3_store(
            match retry {
                Some(retry) => builder.with_retry(retry),
                None => builder,
            },
            root_uri,
        )
    })
}

/// The clients of one remote root, each from `build` with the retry policy it
/// passes (none for an unscoped root): the store its reads and writes go to
/// and, when `scoped`, a second client with bounded retries for its reads, the
/// first then single-attempt (`ObjectStorageAdapter::with_scope_and_retrying`).
fn remote_clients(
    scoped: bool,
    build: impl Fn(Option<object_store::RetryConfig>) -> Result<Arc<DynObjectStore>>,
) -> Result<(Arc<DynObjectStore>, Option<Arc<DynObjectStore>>)> {
    if !scoped {
        return Ok((build(None)?, None));
    }
    let retrying = build(Some(scoped_read_retry_config()))?;
    let single = build(Some(single_attempt_retry_config()))?;
    Ok((single, Some(retrying)))
}

/// Whether two canonical key prefixes of one bucket (object-store paths: no
/// empty or trailing segment) name one set of objects or one lies inside the
/// other; the empty prefix is the bucket itself.
fn s3_prefixes_overlap(a: &str, b: &str) -> bool {
    a == b
        || a.is_empty()
        || b.is_empty()
        || a.starts_with(&format!("{b}/"))
        || b.starts_with(&format!("{a}/"))
}

/// The key prefix of the `s3://` root `uri`: its [`s3_object_key`], which is
/// also the prefix of the key of every child of it. A root whose children
/// would not lie under its own key (a query, a fragment) is refused.
fn s3_root_key(uri: &str) -> Result<ObjectPath> {
    let root = trim_trailing_slashes(uri);
    let key = ObjectPath::parse(s3_object_key(&root)?)
        .map_err(|_| s3_key_refusal(uri, S3KeyRefusal::NoKey))?;
    let child = ObjectPath::parse(s3_object_key(&format!("{root}/child"))?)
        .map_err(|_| s3_key_refusal(uri, S3KeyRefusal::NoKey))?;
    if child != key.clone().join("child") {
        return Err(s3_key_refusal(uri, S3KeyRefusal::NoKey));
    }
    Ok(key)
}

/// The mount of an `s3://` clone over the clients of its two buckets. Keys that
/// overlap reach here under two bucket names: the root's client is asked for one
/// of the base's objects, and finding it, or a base without one, refuses the open.
async fn s3_clone_mount(
    base_store: Arc<DynObjectStore>,
    base_uri: &str,
    base_key: ObjectPath,
    layer: &DynObjectStore,
    root_uri: &str,
    root_key: ObjectPath,
) -> Result<ReadThroughMount> {
    let frozen = FrozenDirectory::over(Arc::new(PrefixStore::new(base_store, base_key.clone())))
        .await
        .map_err(|err| storage_backend_error("read_through_open", base_uri, err))?;
    if s3_prefixes_overlap(root_key.as_ref(), base_key.as_ref()) {
        let shown = frozen.shown_by(layer, &base_key).await.map_err(|err| {
            StorageError::backend(
                classify_object_store_error(&err),
                format!(
                    "read-through storage could not tell whether '{root_uri}' and '{base_uri}' share a bucket: {err}"
                ),
            )
        })?;
        let refusal = match shown {
            Some(false) => None,
            Some(true) => Some(format!(
                "read-through storage needs a clone root and a base that do not contain each other, got '{root_uri}' and '{base_uri}': the root's bucket returns the base's object at the base's key, so the two bucket names address one bucket or the root's bucket holds a copy of the base; use a root key outside the base's key"
            )),
            None => Some(format!(
                "read-through storage could not tell whether '{root_uri}' and '{base_uri}' share a bucket: the base holds no object"
            )),
        };
        if let Some(message) = refusal {
            return Err(StorageError::backend(
                StorageFailureKind::Configuration,
                message,
            ));
        }
    }
    ReadThroughMount::open(layer, frozen, root_key)
        .await
        .map_err(|err| storage_backend_error("read_through_open", root_uri, err))
}

fn parse_s3_uri(uri: &str) -> Result<S3Location> {
    let url = Url::parse(uri).map_err(|err| {
        StorageError::backend(
            StorageFailureKind::Configuration,
            format!("invalid s3 uri '{}': {}", uri, err),
        )
    })?;
    if url.scheme() != "s3" {
        return Err(StorageError::backend(
            StorageFailureKind::Configuration,
            format!("unsupported s3 uri '{}'", uri),
        ));
    }
    let bucket = url.host_str().ok_or_else(|| {
        StorageError::backend(
            StorageFailureKind::Configuration,
            format!("missing s3 bucket in '{}'", uri),
        )
    })?;
    Ok(S3Location {
        bucket: bucket.to_string(),
        key: s3_object_key(uri)?,
    })
}

/// The client of `bucket`, built from the captured configuration with the
/// retry policy `retry` names, or the builder's default.
fn gcs_store(
    bucket: &str,
    environment: &gcs::GcsEnvironment,
    root_uri: &str,
    retry: Option<object_store::RetryConfig>,
) -> Result<Arc<DynObjectStore>> {
    #[cfg(any(test, feature = "dst"))]
    if let Some(simulated) = simulated_bucket::bucket(simulated_bucket::Provider::Gcs, bucket) {
        return Ok(simulated);
    }
    let builder = gcs::gcs_bucket_builder(bucket, environment);
    let builder = match retry {
        Some(retry) => builder.with_retry(retry),
        None => builder,
    };
    match builder.build() {
        Ok(store) => Ok(Arc::new(store)),
        Err(err) => Err(StorageError::backend(
            classify_object_store_error(&err),
            format!(
                "failed to initialize gcs storage for '{}': {err}",
                redacted_storage_uri(root_uri)
            ),
        )),
    }
}

fn gcs_configuration_error(message: impl Into<String>) -> StorageError {
    StorageError::backend(StorageFailureKind::Configuration, message)
}

/// Parse `gs://<bucket>[/<object-prefix>]` strictly. Credentials, ports,
/// queries and fragments never belong in a storage root, and a spelling that
/// another spelling would alias (empty interior segments, dot segments,
/// percent escapes, backslashes, control characters) is refused rather than
/// normalized, so one root has one canonical URI.
fn parse_gcs_uri(uri: &str) -> Result<GcsLocation> {
    let diagnostic_uri = redacted_storage_uri(uri);
    let remainder = uri.strip_prefix(GCS_SCHEME_PREFIX).ok_or_else(|| {
        gcs_configuration_error(format!(
            "unsupported gcs uri '{diagnostic_uri}': expected gs://<bucket>[/<prefix>]"
        ))
    })?;
    let (bucket, key) = remainder.split_once('/').unwrap_or((remainder, ""));
    if bucket.is_empty() {
        return Err(gcs_configuration_error(format!(
            "missing gcs bucket in '{diagnostic_uri}'"
        )));
    }
    validate_gcs_bucket_name(bucket, &diagnostic_uri)?;
    if key.contains(['?', '#', '%', '\\']) || key.chars().any(char::is_control) {
        return Err(gcs_configuration_error(format!(
            "invalid gcs object path in '{diagnostic_uri}': queries, fragments, percent \
             escapes, backslashes and control characters are not accepted"
        )));
    }
    let key = key.trim_end_matches('/');
    if !key.is_empty()
        && key
            .split('/')
            .any(|segment| segment.is_empty() || segment == "." || segment == "..")
    {
        return Err(gcs_configuration_error(format!(
            "invalid gcs object path in '{diagnostic_uri}': empty or dot segments are not accepted"
        )));
    }
    let canonical_uri = if key.is_empty() {
        format!("{GCS_SCHEME_PREFIX}{bucket}")
    } else {
        format!("{GCS_SCHEME_PREFIX}{bucket}/{key}")
    };
    Ok(GcsLocation {
        bucket: bucket.to_string(),
        key: key.to_string(),
        canonical_uri,
    })
}

/// Google's bucket naming rules
/// (<https://cloud.google.com/storage/docs/buckets#naming>): 3 to 63
/// characters of lowercase letters, digits, `-` and `_`, or up to 222 with
/// dot-separated components of at most 63; first and last characters a letter
/// or digit. Anything else (userinfo, ports, uppercase) is refused here, so
/// it cannot reach a request.
fn validate_gcs_bucket_name(bucket: &str, diagnostic_uri: &str) -> Result<()> {
    let invalid = || {
        gcs_configuration_error(format!(
            "invalid gcs bucket name in '{diagnostic_uri}': expected 3-63 lowercase letters, \
             digits, '-', '_' or '.', starting and ending with a letter or digit"
        ))
    };
    let dotted = bucket.contains('.');
    let max_len = if dotted { 222 } else { 63 };
    if bucket.len() < 3 || bucket.len() > max_len {
        return Err(invalid());
    }
    let alnum = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit();
    if !bucket
        .chars()
        .all(|c| alnum(c) || matches!(c, '-' | '_' | '.'))
        || !bucket.starts_with(alnum)
        || !bucket.ends_with(alnum)
    {
        return Err(invalid());
    }
    if dotted
        && bucket
            .split('.')
            .any(|component| component.is_empty() || component.len() > 63)
    {
        return Err(invalid());
    }
    // Names Google reserves: the `goog` prefix, `google` anywhere, and the
    // dotted-decimal form of an IP address.
    if bucket.starts_with("goog")
        || bucket.contains("google")
        || bucket.parse::<std::net::Ipv4Addr>().is_ok()
    {
        return Err(gcs_configuration_error(format!(
            "invalid gcs bucket name in '{diagnostic_uri}': Google reserves names that \
             begin with 'goog', contain 'google' or form an IP address"
        )));
    }
    Ok(())
}

/// The object key the `s3://` URI `uri` names, the one function every
/// Omnigraph route derives an S3 key by. Two spellings exist: the adapter's,
/// the URL path as written (below), and Lance's, the percent-decoded URL path
/// (`lance-io`'s `extract_path`, which Omnigraph does not route). A URI on
/// which they differ at it or below it (a character a URL escapes, such as a
/// space, a non-ASCII letter or a brace; an escape Lance decodes, such as
/// `%41`; a trailing space), or with a query or a fragment, is refused, so a
/// root never splits its objects across two prefixes. An escaped dot segment
/// (`%2e%2e`) is resolved by the URL parser before either key is derived, so
/// it is a respelling, not a second key. A URI
/// must also be the one spelling of its key, `s3://<bucket>/<key>` (trailing
/// slashes aside), so two spellings of one key are never two identities.
#[doc(hidden)]
pub fn s3_object_key(uri: &str) -> Result<String> {
    s3_one_key(uri, true)
}

/// [`s3_object_key`]; `suggest` says whether a refused respelling may name a
/// replacement, which is itself checked by this function with `suggest` off.
fn s3_one_key(uri: &str, suggest: bool) -> Result<String> {
    // Trailing slashes spell a prefix as a directory; they name no other key.
    let trimmed = trim_trailing_slashes(uri);
    let (written, lance) = s3_key_pair(uri, &trimmed, false)?;
    // A URI is also a root: every object below it is named by appending to
    // it, and the URL parser strips a trailing space or control character
    // only at the end of the string. `s3://bucket/graph ` names `graph`, and
    // `graph%20/x` (the adapter) and `graph /x` (Lance) below it, so the keys
    // of a child are compared as well.
    let child = format!("{trimmed}/child");
    let (_, below) = s3_key_pair(uri, &child, true)?;
    // One key has one spelling. The URL parser resolves dot segments (also
    // escaped, `%2e%2e`), drops tabs and newlines, and ignores user
    // information and a port, so each of those spells a key that another,
    // shorter URI names too; such a spelling is refused rather than kept as a
    // second identity of the same objects.
    let bucket = Url::parse(&trimmed)
        .ok()
        .and_then(|url| url.host_str().map(str::to_string))
        .unwrap_or_default();
    let canonical = if lance.as_ref().is_empty() {
        format!("s3://{bucket}")
    } else {
        format!("s3://{bucket}/{}", lance.as_ref())
    };
    if trimmed != canonical {
        // A replacement is named only when it is itself one key in one
        // spelling, at the root and below it, and names the same keys as
        // this URI does there; otherwise none is.
        let same_keys = suggest
            && below == lance.clone().join("child")
            && s3_one_key(&canonical, false).ok().as_deref() == Some(lance.as_ref())
            && s3_one_key(&format!("{canonical}/child"), false)
                .ok()
                .as_deref()
                == Some(below.as_ref());
        return Err(s3_key_refusal(
            uri,
            S3KeyRefusal::Respelled {
                canonical: same_keys.then_some(canonical.as_str()),
            },
        ));
    }
    Ok(written)
}

/// The adapter's key and Lance's for `address` (the URI `uri`, or a child of
/// it when `below`), refused unless both exist and are one key.
fn s3_key_pair(uri: &str, address: &str, below: bool) -> Result<(String, ObjectPath)> {
    let url = Url::parse(address).map_err(|err| {
        StorageError::backend(
            StorageFailureKind::Configuration,
            format!("invalid s3 uri '{}': {err}", redacted_storage_uri(uri)),
        )
    })?;
    if url.query().is_some() || url.fragment().is_some() {
        return Err(s3_key_refusal(uri, S3KeyRefusal::NoKey));
    }
    let written = s3_key_as_written(address, &url);
    let lance = ObjectPath::from_url_path(url.path())
        .map_err(|_| s3_key_refusal(uri, S3KeyRefusal::NoKey))?;
    if ObjectPath::parse(&written).ok().as_ref() != Some(&lance) {
        return Err(s3_key_refusal(
            uri,
            S3KeyRefusal::TwoKeys {
                adapter: &written,
                lance: lance.as_ref(),
                below,
            },
        ));
    }
    Ok((written, lance))
}

/// Why an `s3://` URI names no one key.
enum S3KeyRefusal<'a> {
    /// A query, a fragment, an empty path segment or an escape that decodes
    /// to no text, at the URI or below it. No spelling names its objects.
    NoKey,
    /// The adapter's spelling and Lance's are two keys, for the URI itself
    /// or, when `below`, for an object below it.
    TwoKeys {
        adapter: &'a str,
        lance: &'a str,
        below: bool,
    },
    /// One key in another spelling: `canonical` is the one spelling, when it
    /// names the same keys at the root and below it.
    Respelled { canonical: Option<&'a str> },
}

fn s3_key_refusal(uri: &str, refusal: S3KeyRefusal<'_>) -> StorageError {
    // The URI as the caller wrote it, a tab or a newline made visible, since
    // the refusal is about its spelling; a URI with credentials, a query or a
    // fragment is shown redacted instead.
    let secret = Url::parse(uri).map_or(true, |url| {
        !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
    });
    let uri = if secret {
        redacted_storage_uri(uri)
    } else {
        uri.escape_debug().to_string()
    };
    let why = match refusal {
        S3KeyRefusal::NoKey => "a query, a fragment, an empty path segment or an escape that decodes to no text, at it or below it, names no key, so no spelling names its objects; use a prefix of plain characters".to_string(),
        S3KeyRefusal::TwoKeys {
            adapter,
            lance,
            below,
        } => format!(
            "Omnigraph would store {} under the key '{adapter}' and Lance under '{lance}'; a character a URL escapes (a space, a non-ASCII letter, a brace, a quote), an escape Lance decodes (`%41`, `%20`, `%2F`) or a space at the end of the path has two spellings, so use a path without them",
            if below { "an object below it" } else { "its objects" }
        ),
        S3KeyRefusal::Respelled {
            canonical: Some(canonical),
        } => format!(
            "it is another spelling of '{canonical}' (a dot segment, a port, user information, or a tab or newline the URL parser drops), and one key has one spelling; use that one"
        ),
        S3KeyRefusal::Respelled { canonical: None } => "the URL parser rewrites it (a dot segment, a port, user information, or a tab or newline it drops), and no one spelling names the same objects at it and below it; use a prefix of plain characters".to_string(),
    };
    StorageError::backend(
        StorageFailureKind::Configuration,
        format!("an s3 path must name one object key, got '{uri}': {why}"),
    )
}

/// The key the `s3://` URI `uri`, parsed as `url`, names as written: its URL
/// path as `url` spelled it through 2.5.8, which the store takes literally.
/// From 2.5.9 a `^` is written `%5E`; here it stays a caret, so no `url`
/// release moves an object.
fn s3_key_as_written(uri: &str, url: &Url) -> String {
    let path = url.path().trim_start_matches('/');
    let tilde_for_caret = uri
        .contains('^')
        .then(|| Url::parse(&uri.replace('^', "~")).ok())
        .flatten();
    let Some(tilde_for_caret) = tilde_for_caret else {
        return path.to_string();
    };
    let mut twin = tilde_for_caret.path().trim_start_matches('/');
    let mut rest = path;
    let mut key = String::with_capacity(path.len());
    while let Some(character) = rest.chars().next() {
        if twin.starts_with('~') && !rest.starts_with('~') {
            key.push('^');
            rest = rest.strip_prefix("%5E").unwrap_or(&rest[1..]);
            twin = &twin[1..];
        } else {
            key.push(character);
            rest = &rest[character.len_utf8()..];
            twin = twin.get(character.len_utf8()..).unwrap_or_default();
        }
    }
    key
}

fn storage_backend_error(action: &str, uri: &str, err: object_store::Error) -> StorageError {
    let kind = classify_object_store_error(&err);
    StorageError::backend(
        kind,
        format!("storage {} failed for '{}': {}", action, uri, err),
    )
}

fn decode_storage_text(uri: &str, bytes: &[u8]) -> Result<String> {
    String::from_utf8(bytes.to_vec()).map_err(|error| {
        StorageError::backend(
            StorageFailureKind::Permanent,
            format!("storage read failed for '{uri}': {error}"),
        )
    })
}

fn azure_configuration_error(message: impl Into<String>) -> StorageError {
    StorageError::backend(StorageFailureKind::Configuration, message)
}

fn parse_azure_uri(uri: &str) -> Result<AzureLocation> {
    let diagnostic_uri = redacted_storage_uri(uri);
    let remainder = uri.strip_prefix(AZURE_SCHEME_PREFIX).ok_or_else(|| {
        azure_configuration_error(format!(
            "unsupported Azure URI '{}': expected az://<container>[/<prefix>]",
            diagnostic_uri
        ))
    })?;
    let authority_end = remainder.find(['/', '?', '#']).unwrap_or(remainder.len());
    let raw_authority = &remainder[..authority_end];
    if raw_authority.is_empty() {
        return Err(azure_configuration_error(format!(
            "missing Azure container in '{}'",
            diagnostic_uri
        )));
    }
    let raw_path = &remainder[authority_end..];
    if raw_path.contains('\\') {
        return Err(azure_configuration_error(format!(
            "Azure URI path contains a backslash in '{}'",
            diagnostic_uri
        )));
    }

    let url = Url::parse(uri).map_err(|err| {
        azure_configuration_error(format!("invalid Azure URI '{}': {}", diagnostic_uri, err))
    })?;
    if url.scheme() != "az" {
        return Err(azure_configuration_error(format!(
            "unsupported Azure URI scheme in '{}'",
            diagnostic_uri
        )));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(azure_configuration_error(format!(
            "Azure URI must not contain userinfo in '{}'",
            diagnostic_uri
        )));
    }
    if url.port().is_some() {
        return Err(azure_configuration_error(format!(
            "Azure URI must not contain a port in '{}'",
            diagnostic_uri
        )));
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err(azure_configuration_error(format!(
            "Azure URI must not contain a query or fragment in '{}'",
            diagnostic_uri
        )));
    }
    let container = url.host_str().ok_or_else(|| {
        azure_configuration_error(format!("missing Azure container in '{}'", diagnostic_uri))
    })?;
    // URL parsing normalizes hosts. Requiring the raw authority to equal the
    // validated container rejects account-qualified, case, IDNA, and escaped
    // aliases instead of giving one container multiple accepted spellings.
    if raw_authority != container {
        return Err(azure_configuration_error(format!(
            "Azure container authority is not canonical in '{}'",
            diagnostic_uri
        )));
    }
    validate_azure_container(container)?;

    let raw_path = raw_path.strip_prefix('/').unwrap_or(raw_path);
    let mut raw_segments = raw_path.split('/').collect::<Vec<_>>();
    if raw_segments.last() == Some(&"") {
        raw_segments.pop();
    }
    if raw_segments.iter().any(|segment| segment.is_empty()) {
        return Err(azure_configuration_error(format!(
            "Azure URI path contains an empty segment in '{}'",
            diagnostic_uri
        )));
    }

    let mut decoded_segments = Vec::with_capacity(raw_segments.len());
    for raw_segment in raw_segments {
        let segment = percent_decode_uri_segment(raw_segment, &diagnostic_uri)?;
        validate_azure_path_segment(&segment, &diagnostic_uri)?;
        decoded_segments.push(segment);
    }

    let mut canonical = Url::parse(&format!("az://{container}")).expect("validated Azure base");
    if !decoded_segments.is_empty() {
        let mut segments = canonical
            .path_segments_mut()
            .expect("az URLs are hierarchical");
        segments.pop_if_empty();
        for segment in &decoded_segments {
            segments.push(segment);
        }
    }
    let canonical_uri = canonical.as_str().trim_end_matches('/').to_string();
    Ok(AzureLocation {
        container: container.to_string(),
        key: decoded_segments.join("/"),
        canonical_uri,
    })
}

fn validate_azure_container(container: &str) -> Result<()> {
    let bytes = container.as_bytes();
    let valid = (3..=63).contains(&bytes.len())
        && bytes.first().is_some_and(u8::is_ascii_alphanumeric)
        && bytes.last().is_some_and(u8::is_ascii_alphanumeric)
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'-')
        && !container.contains("--");
    if valid {
        Ok(())
    } else {
        Err(azure_configuration_error(format!(
            "invalid Azure container '{}': expected 3-63 lowercase letters, digits, or single hyphens, starting and ending with a letter or digit",
            container
        )))
    }
}

fn validate_azure_account_name(account: &str) -> Result<String> {
    let account = account.trim();
    let valid = (3..=24).contains(&account.len())
        && account
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit());
    if valid {
        Ok(account.to_string())
    } else {
        Err(azure_configuration_error(format!(
            "invalid AZURE_STORAGE_ACCOUNT_NAME '{}': expected 3-24 lowercase letters or digits",
            account
        )))
    }
}

fn percent_decode_uri_segment(segment: &str, uri: &str) -> Result<String> {
    let bytes = segment.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            if index + 2 >= bytes.len() {
                return Err(azure_configuration_error(format!(
                    "Azure URI contains an incomplete percent encoding in '{}'",
                    uri
                )));
            }
            let high = hex_value(bytes[index + 1]).ok_or_else(|| {
                azure_configuration_error(format!(
                    "Azure URI contains an invalid percent encoding in '{}'",
                    uri
                ))
            })?;
            let low = hex_value(bytes[index + 2]).ok_or_else(|| {
                azure_configuration_error(format!(
                    "Azure URI contains an invalid percent encoding in '{}'",
                    uri
                ))
            })?;
            decoded.push((high << 4) | low);
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(decoded).map_err(|_| {
        azure_configuration_error(format!("Azure URI path is not valid UTF-8 in '{}'", uri))
    })
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn validate_azure_path_segment(segment: &str, uri: &str) -> Result<()> {
    if segment == "." || segment == ".." {
        return Err(azure_configuration_error(format!(
            "Azure URI path contains a dot segment in '{}'",
            uri
        )));
    }
    if segment.contains(['/', '\\']) {
        return Err(azure_configuration_error(format!(
            "Azure URI path contains an encoded separator in '{}'",
            uri
        )));
    }
    if segment.chars().any(char::is_control) {
        return Err(azure_configuration_error(format!(
            "Azure URI path contains a control character in '{}'",
            uri
        )));
    }
    Ok(())
}

fn validate_relative_object_path(path: &str) -> Result<&str> {
    if path.is_empty()
        || path.starts_with('/')
        || path.ends_with('/')
        || path
            .split('/')
            .any(|segment| segment.is_empty() || segment == "." || segment == "..")
        || path.contains('\\')
        || path.chars().any(char::is_control)
    {
        return Err(azure_configuration_error(format!(
            "invalid Azure container-relative object path '{}'",
            path
        )));
    }
    Ok(path)
}

fn parse_azure_service_url(value: &str, label: &str) -> Result<Url> {
    let mut url = Url::parse(value)
        .map_err(|_| azure_configuration_error(format!("invalid {label}: malformed URL")))?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(azure_configuration_error(format!(
            "invalid {label}: expected an HTTP(S) base URL without credentials, query, or fragment"
        )));
    }
    let normalized_path = url.path().trim_end_matches('/').to_string();
    url.set_path(&normalized_path);
    Ok(url)
}

fn azure_service_url_with_segment(base: &Url, segment: &str) -> Result<Url> {
    let mut url = base.clone();
    let mut segments = url.path_segments_mut().map_err(|_| {
        azure_configuration_error("invalid Azure service endpoint: URL cannot be a base")
    })?;
    segments.pop_if_empty();
    segments.push(segment);
    drop(segments);
    Ok(url)
}

fn capture_azure_environment() -> Result<(AzureEnvironmentSnapshot, BTreeMap<String, String>)> {
    capture_azure_environment_values(env::vars_os().filter_map(|(raw_key, raw_value)| {
        Some((raw_key.into_string().ok()?, raw_value.into_string().ok()?))
    }))
}

fn capture_azure_environment_values(
    environment: impl IntoIterator<Item = (String, String)>,
) -> Result<(AzureEnvironmentSnapshot, BTreeMap<String, String>)> {
    let mut values = BTreeMap::new();
    let mut unsupported_aliases = Vec::new();
    for (key, value) in environment {
        let direct = matches!(
            key.as_str(),
            "AZURITE_BLOB_STORAGE_URL"
                | "IDENTITY_ENDPOINT"
                | "IDENTITY_HEADER"
                // Azure Container Apps may inject this deprecated alias
                // alongside IDENTITY_ENDPOINT. Capture it so normalization
                // can prove both clients received one identical endpoint.
                | "MSI_ENDPOINT"
                // Lance reads these outside AzureConfigKey. Capture them so
                // later client construction can detect drift and mirror the
                // effective HTTP allowance in the control adapter.
                | "AZURE_STORAGE_ALLOW_HTTP"
                | "AZURE_STORAGE_USE_HTTP"
                | "AWS_ALLOW_HTTP"
                | "OBJECT_STORE_CLIENT_MAX_RETRIES"
                | "OBJECT_STORE_CLIENT_RETRY_TIMEOUT"
        );
        let recognized = AzureConfigKey::from_str(&key.to_ascii_lowercase()).is_ok();
        if direct || (key.starts_with("AZURE_") && recognized) {
            values.insert(key, value);
        } else if recognized {
            // Lance accepts generic aliases such as TOKEN and ENDPOINT while
            // object_store::MicrosoftAzureBuilder::from_env deliberately does
            // not. Refuse them instead of letting unrelated process variables
            // become Azure credentials or silently split the two clients.
            unsupported_aliases.push(key);
        }
    }
    if values.contains_key("MSI_ENDPOINT") && !values.contains_key("IDENTITY_ENDPOINT") {
        // object_store's Azure builder reads IDENTITY_ENDPOINT directly while
        // Lance also recognizes MSI_ENDPOINT. Accept the legacy alias only as
        // a matching platform duplicate, never as an independent selector.
        unsupported_aliases.push("MSI_ENDPOINT".to_string());
    }
    if !unsupported_aliases.is_empty() {
        unsupported_aliases.sort();
        unsupported_aliases.dedup();
        return Err(azure_configuration_error(format!(
            "unsupported unprefixed Azure environment aliases detected: {}; use the documented AZURE_* names",
            unsupported_aliases.join(", ")
        )));
    }

    let normalized = normalize_azure_environment(&values)?;

    Ok((AzureEnvironmentSnapshot { values }, normalized))
}

fn normalize_azure_environment(
    values: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>> {
    let mut normalized = BTreeMap::<String, (String, String)>::new();
    for (source, value) in values {
        let Ok(key) = AzureConfigKey::from_str(&source.to_ascii_lowercase()) else {
            continue;
        };
        let canonical = key.as_ref().to_string();
        if let Some((previous_source, previous_value)) = normalized.get(&canonical)
            && previous_value != value
        {
            return Err(azure_configuration_error(format!(
                "conflicting Azure storage environment aliases: {previous_source} and {source} differ"
            )));
        }
        normalized.insert(canonical, (source.clone(), value.clone()));
    }
    let mut normalized = normalized
        .into_iter()
        .map(|(key, (_, value))| (key, value))
        .collect::<BTreeMap<_, _>>();
    if let Some(allow_http) = lance_allow_http_override(values)? {
        normalized.insert("allow_http".to_string(), allow_http.to_string());
    }
    Ok(normalized)
}

fn lance_allow_http_override(values: &BTreeMap<String, String>) -> Result<Option<bool>> {
    let mut effective = None;
    // This is Lance StorageOptions::new's load order. Later values win.
    for key in [
        "AZURE_STORAGE_ALLOW_HTTP",
        "AZURE_STORAGE_USE_HTTP",
        "AWS_ALLOW_HTTP",
    ] {
        if let Some(value) = values.get(key) {
            effective = Some(parse_bool(key, value)?);
        }
    }
    Ok(effective)
}

fn validate_azure_http_policy(
    use_emulator: bool,
    environment: &BTreeMap<String, String>,
    options: &BTreeMap<String, String>,
) -> Result<()> {
    let process_override = lance_allow_http_override(environment)?;
    if use_emulator {
        if process_override == Some(false) {
            return Err(azure_configuration_error(
                "Azurite requires HTTP, but a process-wide Lance HTTP override disables it",
            ));
        }
        return Ok(());
    }

    let configured_override = options
        .get("allow_http")
        .map(|value| parse_bool("allow_http", value))
        .transpose()?;
    if process_override == Some(true) || configured_override == Some(true) {
        return Err(azure_configuration_error(
            "production Azure storage forbids HTTP allowances; unset AZURE_STORAGE_ALLOW_HTTP, \
             AZURE_STORAGE_USE_HTTP, and AWS_ALLOW_HTTP",
        ));
    }
    Ok(())
}

fn option(options: &BTreeMap<String, String>, key: AzureConfigKey) -> Option<String> {
    options.get(key.as_ref()).cloned()
}

fn required_option(
    options: &BTreeMap<String, String>,
    key: AzureConfigKey,
    environment_name: &str,
) -> Result<String> {
    option(options, key)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            azure_configuration_error(format!("{environment_name} is required for Azure storage"))
        })
}

fn parse_bool(key: &str, value: &str) -> Result<bool> {
    match value.to_ascii_lowercase().as_str() {
        "1" | "true" | "on" | "yes" | "y" => Ok(true),
        "0" | "false" | "off" | "no" | "n" => Ok(false),
        _ => Err(azure_configuration_error(format!(
            "invalid boolean value for {key}"
        ))),
    }
}

fn nonempty_optional(value: Option<String>, label: &str) -> Result<Option<String>> {
    match value {
        Some(value) if value.trim().is_empty() => Err(azure_configuration_error(format!(
            "{label} must not be empty"
        ))),
        value => Ok(value),
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(bytes);
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn required_remote_etag(action: &str, uri: &str, etag: Option<String>) -> Result<String> {
    required_remote_token(action, uri, etag, "ETag")
}

/// A conditional-update backend's CAS token, or a typed failure: a content
/// hash is never substituted for a token the backend did not return.
fn required_remote_token(
    action: &str,
    uri: &str,
    token: Option<String>,
    name: &str,
) -> Result<String> {
    token.filter(|token| !token.is_empty()).ok_or_else(|| {
        StorageError::backend(
            StorageFailureKind::Permanent,
            format!(
                "storage {action} failed for '{uri}': remote backend omitted the required {name}"
            ),
        )
    })
}

/// The spelling of a local storage path: normalized local roots, their joins
/// and [`write_queue_root_identity`] use it, and a cluster writes its local
/// root as `file://` before it, so one location has one spelling to compare.
/// A trailing separator is dropped, except from a filesystem root (`/`, `C:/`).
///
/// On Windows the spelling separates components with `/` and drops the
/// verbatim prefix `std::fs::canonicalize` answers with (`\\?\C:\…`,
/// `\\?\UNC\server\share\…`) wherever the plain path names the same file. In
/// the verbatim form a joined `/` is part of a name, not a separator, and
/// Lance cuts a location at its `?`, so `<table>/tree/<branch>` lands outside
/// the root. Without the prefix Windows reads `/` as a separator, so the
/// paths joined with `/` (`<root>/graphs/<id>`, `<table>/tree/<branch>`)
/// name what they spell. A path with no plain form keeps its verbatim
/// spelling, which [`refuse_local_root_delimiters`] refuses.
#[doc(hidden)]
pub fn normalize_local_path(path: &Path) -> String {
    let spelled = local_path_spelling(path);
    if Path::new(&spelled).parent().is_none() {
        return spelled;
    }
    trim_trailing_slashes(&spelled)
}

#[cfg(not(windows))]
fn local_path_spelling(path: &Path) -> String {
    path.as_os_str().to_string_lossy().into_owned()
}

#[cfg(windows)]
fn local_path_spelling(path: &Path) -> String {
    let verbatim = matches!(
        path.components().next(),
        Some(Component::Prefix(prefix)) if prefix.kind().is_verbatim()
    );
    if !verbatim {
        return path.as_os_str().to_string_lossy().replace('\\', "/");
    }
    match without_verbatim_prefix(path) {
        Some(plain) => plain.replace('\\', "/"),
        None => path.as_os_str().to_string_lossy().into_owned(),
    }
}

/// `path` without its verbatim prefix, or `None` where only the verbatim
/// form names the file. This is the rule of the `dunce` crate (`simplified`),
/// which drops the prefix from a drive path only, extended to a share: every
/// name must be one Windows accepts outside the verbatim form (not empty, not
/// a reserved device name such as `CON` or `com1.txt`, not ending in a dot
/// or a space, none of `<>:"/\|?*` or a control character, at most 255 UTF-16
/// units), no component may be `.` or `..`, and the verbatim path must fit
/// in `MAX_PATH`, 260 UTF-16 units.
#[cfg(windows)]
fn without_verbatim_prefix(path: &Path) -> Option<String> {
    use std::path::Prefix;
    let text = path.to_str()?;
    let mut components = path.components();
    let plain = match components.next() {
        Some(Component::Prefix(prefix)) => match prefix.kind() {
            // `\\?\C:\…` → `C:\…`
            Prefix::VerbatimDisk(_) => {
                let plain = text.get(4..)?;
                is_windows_drive_path(plain).then(|| plain.to_owned())?
            }
            // `\\?\UNC\server\share\…` → `\\server\share\…`
            Prefix::VerbatimUNC(server, share)
                if plain_windows_name(server) && plain_windows_name(share) =>
            {
                format!(r"\{}", text.get(7..)?)
            }
            _ => return None,
        },
        _ => return None,
    };
    let plain_names = components.all(|component| match component {
        Component::RootDir => true,
        Component::Normal(name) => plain_windows_name(name),
        _ => false,
    });
    (plain_names && text.encode_utf16().count() <= 260).then_some(plain)
}

#[cfg(windows)]
fn plain_windows_name(name: &std::ffi::OsStr) -> bool {
    const RESERVED: [&str; 22] = [
        "AUX", "NUL", "PRN", "CON", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8",
        "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
    ];
    let Some(name) = name.to_str() else {
        return false;
    };
    // `con.txt` and `con .` are the device too.
    let stem = Path::new(name)
        .file_stem()
        .and_then(|stem| stem.to_str())
        .unwrap_or(name)
        .trim_end_matches([' ', '.']);
    !name.is_empty()
        && name.encode_utf16().count() <= 255
        && !name.ends_with(['.', ' '])
        && !name.bytes().any(|byte| {
            matches!(
                byte,
                0..=31 | b'<' | b'>' | b':' | b'"' | b'/' | b'\\' | b'|' | b'?' | b'*'
            )
        })
        && !RESERVED
            .iter()
            .any(|reserved| stem.eq_ignore_ascii_case(reserved))
}

fn trim_trailing_slashes(value: &str) -> String {
    let trimmed = value.trim_end_matches('/');
    if trimmed.is_empty() {
        value.to_string()
    } else {
        trimmed.to_string()
    }
}

fn env_var_truthy(key: &str) -> bool {
    matches!(
        env::var(key).ok().as_deref(),
        Some("1" | "true" | "TRUE" | "True" | "yes" | "YES" | "on" | "ON")
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::error::Error as StdError;
    use std::fmt;

    #[derive(Debug)]
    struct OpaqueError;

    impl fmt::Display for OpaqueError {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("opaque")
        }
    }

    impl StdError for OpaqueError {}

    #[derive(Debug)]
    struct SourceLink {
        source: Box<dyn StdError + Send + Sync>,
    }

    impl fmt::Display for SourceLink {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("source link")
        }
    }

    impl StdError for SourceLink {
        fn source(&self) -> Option<&(dyn StdError + 'static)> {
            Some(self.source.as_ref())
        }
    }

    #[derive(Debug)]
    struct CyclicError;

    impl fmt::Display for CyclicError {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("cycle")
        }
    }

    impl StdError for CyclicError {
        fn source(&self) -> Option<&(dyn StdError + 'static)> {
            Some(self)
        }
    }

    fn boxed_io(kind: std::io::ErrorKind) -> Box<dyn StdError + Send + Sync> {
        Box::new(std::io::Error::new(kind, "typed source"))
    }

    fn source_chain(
        links: usize,
        source: Box<dyn StdError + Send + Sync>,
    ) -> Box<dyn StdError + Send + Sync> {
        (0..links).fold(source, |source, _| Box::new(SourceLink { source }))
    }

    fn generic(source: Box<dyn StdError + Send + Sync>) -> object_store::Error {
        object_store::Error::Generic {
            store: "test",
            source,
        }
    }

    fn spawn_status_server(
        status: u16,
        response_count: usize,
    ) -> (String, tokio::task::JoinHandle<usize>) {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::time::{Duration, Instant};

        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind local status server");
        listener
            .set_nonblocking(true)
            .expect("configure local status server");
        let endpoint = format!(
            "http://{}",
            listener.local_addr().expect("local server address")
        );
        let server = tokio::task::spawn_blocking(move || {
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut served = 0;
            while served < response_count {
                let (mut stream, _) = match listener.accept() {
                    Ok(connection) => connection,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(Instant::now() < deadline, "status server accept timed out");
                        std::thread::sleep(Duration::from_millis(1));
                        continue;
                    }
                    Err(error) => panic!("status server accept failed: {error}"),
                };
                stream
                    .set_nonblocking(false)
                    .expect("configure blocking status connection");
                stream
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .expect("configure status server read timeout");
                stream
                    .set_write_timeout(Some(Duration::from_secs(2)))
                    .expect("configure status server write timeout");

                let mut request = [0_u8; 16 * 1024];
                let mut request_len = 0;
                loop {
                    assert!(
                        request_len < request.len(),
                        "status server request headers exceeded test bound"
                    );
                    let read = stream
                        .read(&mut request[request_len..])
                        .expect("read local status request");
                    assert!(read != 0, "status request ended before its headers");
                    request_len += read;
                    if request[..request_len]
                        .windows(4)
                        .any(|window| window == b"\r\n\r\n")
                    {
                        break;
                    }
                }
                assert!(
                    request[..request_len].starts_with(b"GET "),
                    "status evidence must come from a real object-store GET"
                );
                write!(
                    stream,
                    "HTTP/1.1 {status} Test\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                )
                .expect("write local status response");
                stream.flush().expect("flush local status response");
                served += 1;
            }
            served
        });
        (endpoint, server)
    }

    /// One exchange a scripted server expects: the method of its request, and
    /// the raw response it writes back, or `None` for a request it never
    /// answers, holding the connection until the client gives up.
    pub(crate) type Exchange = (&'static str, Option<Vec<u8>>);

    /// Serves `exchanges` in order, one connection each, closing it after the
    /// answer; returns how many requests it received.
    pub(crate) fn spawn_scripted_server(
        exchanges: Vec<Exchange>,
    ) -> (String, tokio::task::JoinHandle<usize>) {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::time::{Duration, Instant};

        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind local scripted server");
        listener
            .set_nonblocking(true)
            .expect("configure local scripted server");
        let endpoint = format!(
            "http://{}",
            listener.local_addr().expect("local server address")
        );
        let server = tokio::task::spawn_blocking(move || {
            let deadline = Instant::now() + Duration::from_secs(10);
            let mut served = 0;
            for (method, response) in exchanges {
                let (mut stream, _) = loop {
                    match listener.accept() {
                        Ok(connection) => break connection,
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            if Instant::now() >= deadline {
                                return served;
                            }
                            std::thread::sleep(Duration::from_millis(1));
                        }
                        Err(error) => panic!("scripted server accept failed: {error}"),
                    }
                };
                stream
                    .set_nonblocking(false)
                    .expect("configure blocking scripted connection");
                stream
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .expect("configure scripted server read timeout");
                let mut request = [0_u8; 16 * 1024];
                let mut request_len = 0;
                while !request[..request_len]
                    .windows(4)
                    .any(|window| window == b"\r\n\r\n")
                {
                    let read = stream
                        .read(&mut request[request_len..])
                        .expect("read local scripted request");
                    assert!(read != 0, "scripted request ended before its headers");
                    request_len += read;
                }
                assert!(
                    request[..request_len].starts_with(format!("{method} ").as_bytes()),
                    "expected a real object-store {method}, got {:?}",
                    String::from_utf8_lossy(&request[..request_len])
                );
                served += 1;
                let Some(response) = response else {
                    // A stall: wait for the client to close the connection.
                    stream
                        .set_read_timeout(Some(Duration::from_secs(30)))
                        .expect("configure scripted stall");
                    let mut rest = [0_u8; 1024];
                    while matches!(stream.read(&mut rest), Ok(read) if read > 0) {}
                    continue;
                };
                stream
                    .write_all(&response)
                    .expect("write scripted response");
                stream.flush().expect("flush scripted response");
            }
            served
        });
        (endpoint, server)
    }

    /// One raw object response; `range` adds a `Content-Range` header.
    pub(crate) fn object_response(
        status: u16,
        range: Option<&str>,
        length: usize,
        body: &[u8],
    ) -> Vec<u8> {
        let range = range.map_or(String::new(), |range| {
            format!("Content-Range: bytes {range}\r\n")
        });
        let mut response = format!(
            "HTTP/1.1 {status} Test\r\nContent-Length: {length}\r\n{range}ETag: \"e\"\r\nLast-Modified: Mon, 23 Nov 2026 00:00:00 GMT\r\nConnection: close\r\n\r\n"
        )
        .into_bytes();
        response.extend_from_slice(body);
        response
    }

    /// Serves one HEAD answer per entry of `statuses`, in order, and returns
    /// how many it served.
    fn spawn_head_server(statuses: Vec<u16>) -> (String, tokio::task::JoinHandle<usize>) {
        spawn_scripted_server(
            statuses
                .into_iter()
                .map(|status| ("HEAD", Some(object_response(status, None, 0, b""))))
                .collect(),
        )
    }

    fn scoped_test_adapter(endpoint: String) -> ObjectStorageAdapter {
        let builder = AmazonS3Builder::new()
            .with_bucket_name("test-bucket")
            .with_region("us-east-1")
            .with_access_key_id("test-access-key")
            .with_secret_access_key("test-secret-key")
            .with_endpoint(endpoint)
            .with_allow_http(true)
            .with_retry(single_attempt_retry_config());
        ObjectStorageAdapter::s3_from_builder(
            builder,
            "test-bucket".into(),
            "s3://test-bucket/root",
            Some(StorageIoScope::new()),
        )
        .expect("scoped S3 adapter")
    }

    /// A body that ends early fails while streaming. The scoped read client's
    /// retry resumes it with a range request validated by ETag
    /// (object_store's retrying get stream), so a full read answers from the
    /// rest. That is the case Lance's outer download retry
    /// (`download_retry_count`) covers for its own reads; this adapter
    /// inherits it from its read client instead of repeating it.
    #[tokio::test]
    async fn a_scoped_s3_full_read_resumes_a_body_that_ends_early() {
        let truncated = || object_response(200, None, 5, b"he");
        let rest = || object_response(206, Some("2-4/5"), 3, b"llo");
        for read in ["read_text", "read_text_if_exists"] {
            let (endpoint, server) =
                spawn_scripted_server(vec![("GET", Some(truncated())), ("GET", Some(rest()))]);
            let adapter = scoped_test_adapter(endpoint);
            let uri = "s3://test-bucket/root/object";
            let text = match read {
                "read_text" => adapter.read_text(uri).await.map(Some),
                _ => adapter.read_text_if_exists(uri).await,
            }
            .unwrap_or_else(|error| panic!("{read}: a resumed read answers: {error}"));
            assert_eq!(text.as_deref(), Some("hello"), "{read}");
            assert_eq!(server.await.expect("scripted server"), 2, "{read}");
        }
    }

    /// A failure that repeats on every read is answered at once: a denied
    /// read is not retried, and bytes that are not text fail after one read.
    #[tokio::test]
    async fn a_scoped_s3_full_read_does_not_retry_a_failure_that_repeats() {
        for (response, kind) in [
            (
                object_response(403, None, 0, b""),
                StorageFailureKind::Configuration,
            ),
            (
                object_response(200, None, 2, b"\xff\xfe"),
                StorageFailureKind::Permanent,
            ),
        ] {
            // One response only: a retry would find no server and fail with
            // another class, which the class check below refuses.
            let (endpoint, server) = spawn_scripted_server(vec![("GET", Some(response))]);
            let adapter = scoped_test_adapter(endpoint);
            let error = adapter
                .read_text("s3://test-bucket/root/object")
                .await
                .expect_err("the read fails");
            assert_eq!(error.failure_kind(), kind, "{error}");
            assert_eq!(server.await.expect("scripted server"), 1, "{error}");
        }
    }

    /// A scoped `s3://` adapter reads through its retrying client whatever
    /// retry its builder carries: a captured binding's builder and the
    /// environment's go through the same construction.
    #[tokio::test]
    async fn a_scoped_s3_adapter_retries_its_reads_whatever_its_builder_carries() {
        let (endpoint, server) = spawn_head_server(vec![503, 200]);
        let adapter = scoped_test_adapter(endpoint);
        assert!(
            adapter
                .exists("s3://test-bucket/root/object")
                .await
                .expect("a retried read answers")
        );
        assert_eq!(server.await.expect("head server"), 2);
    }

    /// An empty `ListObjectsV2` answer.
    fn empty_listing() -> Vec<u8> {
        let body = r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>test-bucket</Name><KeyCount>0</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>"#;
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .into_bytes()
    }

    /// A scoped `s3://` clone open reads its root as the adapter it returns
    /// does: every read retries a transient answer, and its one write, the
    /// mutable creation marker, is single-attempt. The base is a simulated
    /// bucket; the root is a scripted server, and its key overlaps the base's
    /// so the open also asks whether the two buckets are one.
    #[tokio::test]
    async fn a_scoped_s3_clone_open_retries_its_reads_and_not_its_marker_write() {
        let base = simulated_bucket::SimulatedBucket::new(simulated_bucket::Provider::S3);
        let _names = base.answer_to(&["scoped-clone-open-base"]).unwrap();
        base.put(
            &ObjectPath::from("graph/object"),
            PutPayload::from_static(b"base"),
        )
        .await
        .unwrap();
        let unavailable = || object_response(503, None, 0, b"");
        let absent = || object_response(404, None, 0, b"");
        // The open's requests to the root, in order.
        let open = || {
            vec![
                ("HEAD", Some(absent())),       // the base's object, in the root's bucket
                ("HEAD", Some(absent())),       // graph/__clone/created
                ("GET", Some(empty_listing())), // anything under graph/
                ("GET", Some(empty_listing())), // graph/__clone/deleted/
                ("PUT", Some(object_response(200, None, 0, b""))), // graph/__clone/created
            ]
        };
        // A 503 before each request in turn: a read answers on its retry, the
        // marker write fails on its one attempt and is not sent again.
        for failing in 0..open().len() {
            let mut exchanges = open();
            let method = exchanges[failing].0;
            exchanges.insert(failing, (method, Some(unavailable())));
            let (endpoint, server) = spawn_scripted_server(exchanges);
            let builder = move |bucket: &str| {
                AmazonS3Builder::new()
                    .with_bucket_name(bucket)
                    .with_region("us-east-1")
                    .with_access_key_id("test-access-key")
                    .with_secret_access_key("test-secret-key")
                    .with_endpoint(endpoint.clone())
                    .with_allow_http(true)
            };
            let opened = ObjectStorageAdapter::s3_read_through(
                "s3://scoped-clone-open-base/graph",
                "s3://test-bucket/graph",
                Some(StorageIoScope::new()),
                builder,
            )
            .await;
            let served = server.await.expect("scripted server");
            if method == "PUT" {
                let error = opened
                    .map(|_| ())
                    .expect_err("the marker write is not retried");
                assert_eq!(served, failing + 1, "{error}");
            } else {
                opened.unwrap_or_else(|error| panic!("a 503 on {method} #{failing}: {error}"));
                assert_eq!(served, open().len() + 1, "{method} #{failing}");
            }
        }
    }

    async fn exhausted_s3_status_error(status: u16) -> object_store::Error {
        use std::time::Duration;

        const EXPECTED_REQUESTS: usize = 2;
        let (endpoint, server) = spawn_status_server(status, EXPECTED_REQUESTS);
        let store = AmazonS3Builder::new()
            .with_bucket_name("test-bucket")
            .with_region("us-east-1")
            .with_access_key_id("test-access-key")
            .with_secret_access_key("test-secret-key")
            .with_endpoint(endpoint)
            .with_allow_http(true)
            .with_virtual_hosted_style_request(false)
            .with_retry(object_store::RetryConfig {
                backoff: object_store::BackoffConfig {
                    init_backoff: Duration::from_millis(1),
                    max_backoff: Duration::from_millis(1),
                    base: 2.0,
                },
                max_retries: 1,
                retry_timeout: Duration::from_secs(2),
            })
            .build()
            .expect("build local S3 status client");
        let error = store
            .get(&ObjectPath::from("key"))
            .await
            .expect_err("status response must fail the object-store GET");
        assert_eq!(
            server.await.expect("join local status server"),
            EXPECTED_REQUESTS,
            "object_store must exhaust its configured retry before surfacing status {status}"
        );
        error
    }

    #[test]
    fn storage_failure_is_transient_only_for_transient_kind() {
        for kind in [
            StorageFailureKind::Configuration,
            StorageFailureKind::NotFound,
            StorageFailureKind::Precondition,
            StorageFailureKind::Permanent,
            StorageFailureKind::Unknown,
        ] {
            assert!(!StorageFailure::new(kind, "diagnostic").is_transient());
        }
        assert!(StorageFailure::new(StorageFailureKind::Transient, "diagnostic").is_transient());
    }

    #[test]
    fn io_error_kind_matrix_is_narrow_and_exhaustive_for_the_contract() {
        use std::io::ErrorKind;

        for kind in [
            ErrorKind::TimedOut,
            ErrorKind::Interrupted,
            ErrorKind::ConnectionAborted,
            ErrorKind::ConnectionRefused,
            ErrorKind::ConnectionReset,
            ErrorKind::BrokenPipe,
            ErrorKind::NotConnected,
            ErrorKind::HostUnreachable,
            ErrorKind::NetworkUnreachable,
            ErrorKind::WouldBlock,
        ] {
            assert_eq!(
                classify_io_error(&std::io::Error::new(kind, "test")),
                StorageFailureKind::Transient,
                "{kind:?}"
            );
        }
        for kind in [
            ErrorKind::PermissionDenied,
            ErrorKind::InvalidInput,
            ErrorKind::Unsupported,
            ErrorKind::StorageFull,
            ErrorKind::QuotaExceeded,
            ErrorKind::ReadOnlyFilesystem,
            ErrorKind::FileTooLarge,
        ] {
            assert_eq!(
                classify_io_error(&std::io::Error::new(kind, "test")),
                StorageFailureKind::Configuration,
                "{kind:?}"
            );
        }
        assert_eq!(
            classify_io_error(&std::io::Error::new(ErrorKind::NotFound, "test")),
            StorageFailureKind::NotFound
        );
        assert_eq!(
            classify_io_error(&std::io::Error::new(ErrorKind::AlreadyExists, "test")),
            StorageFailureKind::Precondition
        );
        assert_eq!(
            classify_io_error(&std::io::Error::new(ErrorKind::InvalidData, "test")),
            StorageFailureKind::Permanent
        );
        assert_eq!(
            classify_io_error(&std::io::Error::other("test")),
            StorageFailureKind::Unknown
        );
    }

    #[test]
    fn local_io_adapter_failures_keep_their_complete_message_and_kind() {
        use std::io::ErrorKind;

        for (error_kind, failure_kind) in [
            (ErrorKind::TimedOut, StorageFailureKind::Transient),
            (
                ErrorKind::PermissionDenied,
                StorageFailureKind::Configuration,
            ),
            (ErrorKind::NotFound, StorageFailureKind::NotFound),
            (ErrorKind::AlreadyExists, StorageFailureKind::Precondition),
            (ErrorKind::InvalidData, StorageFailureKind::Permanent),
            (ErrorKind::Other, StorageFailureKind::Unknown),
        ] {
            let error = StorageError::from(std::io::Error::new(error_kind, "local failure"));
            let StorageError::Io { failure, source } = error else {
                panic!("local storage I/O must retain its structured source")
            };
            assert_eq!(failure.kind, failure_kind, "{error_kind:?}");
            assert_eq!(failure.message, "io: local failure");
            assert_eq!(failure.to_string(), "io: local failure");
            assert_eq!(source.kind(), error_kind);
        }

        let raw = std::io::Error::from_raw_os_error(28);
        let expected_kind = classify_io_error(&raw);
        let error = StorageError::io(raw);
        let StorageError::Io { failure, source } = error else {
            panic!("local storage I/O must retain its structured source")
        };
        assert_eq!(failure.kind, expected_kind);
        assert_eq!(source.raw_os_error(), Some(28));
    }

    #[test]
    fn object_store_variant_matrix_uses_only_typed_evidence() {
        use object_store::Error;

        let cases = [
            (
                Error::NotFound {
                    path: "key".to_string(),
                    source: boxed_io(std::io::ErrorKind::Other),
                },
                StorageFailureKind::NotFound,
            ),
            (
                Error::NotModified {
                    path: "key".to_string(),
                    source: boxed_io(std::io::ErrorKind::Other),
                },
                StorageFailureKind::Precondition,
            ),
            (
                Error::Precondition {
                    path: "key".to_string(),
                    source: boxed_io(std::io::ErrorKind::Other),
                },
                StorageFailureKind::Precondition,
            ),
            (
                Error::AlreadyExists {
                    path: "key".to_string(),
                    source: boxed_io(std::io::ErrorKind::Other),
                },
                StorageFailureKind::Precondition,
            ),
            (
                Error::InvalidPath {
                    source: object_store::path::Error::EmptySegment {
                        path: "bad//path".to_string(),
                    },
                },
                StorageFailureKind::Configuration,
            ),
            (
                Error::NotSupported {
                    source: boxed_io(std::io::ErrorKind::Other),
                },
                StorageFailureKind::Configuration,
            ),
            (
                Error::NotImplemented {
                    operation: "op".to_string(),
                    implementer: "test".to_string(),
                },
                StorageFailureKind::Configuration,
            ),
            (
                Error::PermissionDenied {
                    path: "key".to_string(),
                    source: boxed_io(std::io::ErrorKind::Other),
                },
                StorageFailureKind::Configuration,
            ),
            (
                Error::Unauthenticated {
                    path: "key".to_string(),
                    source: boxed_io(std::io::ErrorKind::Other),
                },
                StorageFailureKind::Configuration,
            ),
            (
                Error::UnknownConfigurationKey {
                    store: "test",
                    key: "unknown".to_string(),
                },
                StorageFailureKind::Configuration,
            ),
            (
                generic(boxed_io(std::io::ErrorKind::TimedOut)),
                StorageFailureKind::Transient,
            ),
            (
                generic(Box::new(object_store::client::HttpError::new(
                    object_store::client::HttpErrorKind::Connect,
                    OpaqueError,
                ))),
                StorageFailureKind::Transient,
            ),
            (
                generic(Box::new(object_store::client::HttpError::new(
                    object_store::client::HttpErrorKind::Request,
                    std::io::Error::new(std::io::ErrorKind::TimedOut, "inner timeout"),
                ))),
                StorageFailureKind::Unknown,
            ),
            (
                generic(Box::new(object_store::client::HttpError::new(
                    object_store::client::HttpErrorKind::Timeout,
                    OpaqueError,
                ))),
                StorageFailureKind::Transient,
            ),
            (
                generic(Box::new(object_store::client::HttpError::new(
                    object_store::client::HttpErrorKind::Interrupted,
                    OpaqueError,
                ))),
                StorageFailureKind::Transient,
            ),
            (
                generic(Box::new(object_store::client::HttpError::new(
                    object_store::client::HttpErrorKind::Decode,
                    std::io::Error::new(std::io::ErrorKind::TimedOut, "inner timeout"),
                ))),
                StorageFailureKind::Unknown,
            ),
            (
                generic(Box::new(object_store::client::HttpError::new(
                    object_store::client::HttpErrorKind::Unknown,
                    std::io::Error::new(std::io::ErrorKind::TimedOut, "inner timeout"),
                ))),
                StorageFailureKind::Unknown,
            ),
            (generic(Box::new(OpaqueError)), StorageFailureKind::Unknown),
        ];

        for (error, expected) in cases {
            assert_eq!(classify_object_store_error(&error), expected, "{error}");
        }
    }

    #[tokio::test]
    async fn object_store_join_errors_distinguish_cancellation_and_panic() {
        let cancelled_task = tokio::spawn(async { std::future::pending::<()>().await });
        cancelled_task.abort();
        let cancelled = object_store::Error::JoinError {
            source: cancelled_task.await.unwrap_err(),
        };
        assert_eq!(
            classify_object_store_error(&cancelled),
            StorageFailureKind::Transient
        );

        let panicked_task = tokio::spawn(async { panic!("typed test panic") });
        let panicked = object_store::Error::JoinError {
            source: panicked_task.await.unwrap_err(),
        };
        assert_eq!(
            classify_object_store_error(&panicked),
            StorageFailureKind::Permanent
        );
    }

    #[tokio::test]
    async fn exhausted_http_status_wrappers_remain_unknown_without_public_typed_evidence() {
        // object_store 0.13.2 retains these status codes in a private retry
        // wrapper. The controlled server proves the status supplied to the
        // public client; classification must not recover it from display text.
        for status in [408, 429, 500, 502, 503, 504] {
            let error = exhausted_s3_status_error(status).await;
            assert!(
                matches!(&error, object_store::Error::Generic { .. }),
                "status {status} must exercise object_store's opaque exhausted-retry wrapper"
            );
            assert_eq!(
                classify_object_store_error(&error),
                StorageFailureKind::Unknown,
                "private status evidence must remain unknown for {status}"
            );
        }
    }

    #[test]
    fn typed_source_walk_accepts_depth_seven_and_bounds_depth_eight_and_cycles() {
        let classify = |source: &(dyn std::error::Error + 'static)| {
            find_storage_source_kind_with(source, no_additional_storage_source)
                .unwrap_or(StorageFailureKind::Unknown)
        };
        let depth_seven = source_chain(7, boxed_io(std::io::ErrorKind::TimedOut));
        assert_eq!(
            classify(depth_seven.as_ref()),
            StorageFailureKind::Transient
        );

        let depth_eight = source_chain(8, boxed_io(std::io::ErrorKind::TimedOut));
        assert_eq!(classify(depth_eight.as_ref()), StorageFailureKind::Unknown);
        let http_depth_seven = source_chain(
            7,
            Box::new(object_store::client::HttpError::new(
                object_store::client::HttpErrorKind::Timeout,
                OpaqueError,
            )),
        );
        assert_eq!(
            classify(http_depth_seven.as_ref()),
            StorageFailureKind::Transient
        );
        let http_depth_eight = source_chain(
            8,
            Box::new(object_store::client::HttpError::new(
                object_store::client::HttpErrorKind::Timeout,
                OpaqueError,
            )),
        );
        assert_eq!(
            classify(http_depth_eight.as_ref()),
            StorageFailureKind::Unknown
        );
        assert_eq!(classify(&CyclicError), StorageFailureKind::Unknown);
        assert_eq!(
            classify_object_store_error(&generic(Box::new(CyclicError))),
            StorageFailureKind::Unknown
        );
    }

    #[test]
    fn adapter_failure_keeps_complete_historical_message() {
        let error = storage_backend_error(
            "read",
            "memory://graph/object",
            object_store::Error::NotFound {
                path: "object".to_string(),
                source: Box::new(OpaqueError),
            },
        );
        let StorageError::Backend(failure) = error else {
            panic!("backend failures must be typed")
        };
        assert_eq!(failure.kind, StorageFailureKind::NotFound);
        assert_eq!(
            failure.message,
            "storage read failed for 'memory://graph/object': Object at location object not found: opaque"
        );
        assert_eq!(failure.to_string(), failure.message);
    }
    use futures::stream::BoxStream;
    use object_store::{
        CopyOptions, GetRange, GetResult, ListResult, MultipartUpload, ObjectMeta,
        PutMultipartOptions, PutOptions, PutResult, UploadPart,
    };
    use std::ops::Range;
    use std::sync::Mutex;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum AzureRenameFault {
        None,
        MissingHeadEtag,
        ChangeSourceBeforeSecondRange,
        ChangeSourceAfterGet,
        FailPart(usize),
        FailComplete,
        FailList,
    }

    #[derive(Debug, Default)]
    struct AzureRenameProbe {
        ranges: Mutex<Vec<(Range<u64>, Option<String>)>>,
        get_requests: std::sync::atomic::AtomicUsize,
        head_requests: std::sync::atomic::AtomicUsize,
        multipart_creates: std::sync::atomic::AtomicUsize,
        aborts: Arc<std::sync::atomic::AtomicUsize>,
        completes: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[derive(Debug)]
    struct AzureRenameFaultStore {
        inner: Arc<InMemory>,
        fault: AzureRenameFault,
        probe: Arc<AzureRenameProbe>,
    }

    impl std::fmt::Display for AzureRenameFaultStore {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("azure-rename-fault-store")
        }
    }

    #[derive(Debug)]
    struct AzureRenameFaultUpload {
        inner: Box<dyn MultipartUpload>,
        fault: AzureRenameFault,
        part_index: usize,
        aborts: Arc<std::sync::atomic::AtomicUsize>,
        completes: Arc<std::sync::atomic::AtomicUsize>,
    }

    fn injected_object_store_error(operation: &str) -> object_store::Error {
        object_store::Error::Generic {
            store: "azure-rename-fault-store",
            source: Box::new(std::io::Error::other(format!(
                "injected {operation} failure"
            ))),
        }
    }

    #[async_trait]
    impl MultipartUpload for AzureRenameFaultUpload {
        fn put_part(&mut self, data: PutPayload) -> UploadPart {
            let index = self.part_index;
            self.part_index += 1;
            if self.fault == AzureRenameFault::FailPart(index) {
                return Box::pin(async { Err(injected_object_store_error("multipart part")) });
            }
            self.inner.put_part(data)
        }

        async fn complete(&mut self) -> object_store::Result<PutResult> {
            self.completes
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if self.fault == AzureRenameFault::FailComplete {
                return Err(injected_object_store_error("multipart complete"));
            }
            self.inner.complete().await
        }

        async fn abort(&mut self) -> object_store::Result<()> {
            self.aborts
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.inner.abort().await
        }
    }

    #[async_trait]
    impl ObjectStore for AzureRenameFaultStore {
        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: PutPayload,
            options: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, options).await
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            options: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.probe
                .multipart_creates
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let inner = self.inner.put_multipart_opts(location, options).await?;
            Ok(Box::new(AzureRenameFaultUpload {
                inner,
                fault: self.fault,
                part_index: 0,
                aborts: Arc::clone(&self.probe.aborts),
                completes: Arc::clone(&self.probe.completes),
            }))
        }

        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            let is_head = options.head;
            let prior_gets = if is_head {
                self.probe
                    .head_requests
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            } else {
                self.probe
                    .get_requests
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            };
            let bounded_range = match options.range.as_ref() {
                Some(GetRange::Bounded(range)) => Some(range.clone()),
                _ => None,
            };
            let change_after_read =
                !is_head && prior_gets == 0 && self.fault == AzureRenameFault::ChangeSourceAfterGet;
            if let Some(range) = bounded_range {
                let change_source = {
                    let mut ranges = self.probe.ranges.lock().unwrap();
                    ranges.push((range, options.if_match.clone()));
                    self.fault == AzureRenameFault::ChangeSourceBeforeSecondRange
                        && ranges.len() == 2
                };
                if change_source {
                    let replacement =
                        vec![b'z'; usize::try_from(AZURE_RENAME_PART_BYTES + 17).unwrap()];
                    self.inner
                        .put(location, PutPayload::from(replacement))
                        .await?;
                }
            }
            let mut result = self.inner.get_opts(location, options).await?;
            if change_after_read {
                self.inner.put(location, PutPayload::from("new")).await?;
            }
            if is_head && self.fault == AzureRenameFault::MissingHeadEtag {
                result.meta.e_tag = None;
            }
            Ok(result)
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<ObjectPath>>,
        ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            if self.fault == AzureRenameFault::FailList {
                return Box::pin(futures::stream::once(async {
                    Err(injected_object_store_error("list"))
                }));
            }
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    fn azure_rename_fault_adapter(
        fault: AzureRenameFault,
    ) -> (ObjectStorageAdapter, Arc<AzureRenameProbe>) {
        let probe = Arc::new(AzureRenameProbe::default());
        let store: Arc<DynObjectStore> = Arc::new(AzureRenameFaultStore {
            inner: Arc::new(InMemory::new()),
            fault,
            probe: Arc::clone(&probe),
        });
        (
            ObjectStorageAdapter {
                store,
                scope: None,
                codec: UriCodec::Azure {
                    container: "container".to_string(),
                },
                supports_conditional_update: true,
                omit_read_etag: false,
                omit_write_etag: false,
                read_through: None,
            },
            probe,
        )
    }

    #[tokio::test]
    async fn directory_shaped_exists_propagates_listing_failure() {
        let (adapter, _) = azure_rename_fault_adapter(AzureRenameFault::FailList);
        let error = adapter
            .exists("az://container/graphs/knowledge.omni")
            .await
            .expect_err("a failed recursive probe must not become absence");
        let StorageError::Backend(failure) = error else {
            panic!("object-store listing failures must stay typed");
        };
        assert_eq!(failure.kind, StorageFailureKind::Unknown);
        assert!(failure.message.contains("injected list failure"));
    }

    /// Shared backend assertions; S3 runs in
    /// `tests/integration/s3_storage.rs::s3_adapter_conditional_writes_contract`,
    /// GCS in `contract_suite_gcs_when_configured`.
    async fn contract_suite(adapter: &dyn StorageAdapter, root: &str) {
        // Write/read round-trip; replace is in-place and atomic.
        let a = format!("{root}/contract/a.json");
        adapter.write_text(&a, "v1").await.unwrap();
        assert_eq!(adapter.read_text(&a).await.unwrap(), "v1");
        assert_eq!(
            adapter.read_text_if_exists(&a).await.unwrap().as_deref(),
            Some("v1")
        );
        adapter.write_text(&a, "v2").await.unwrap();
        assert_eq!(adapter.read_text(&a).await.unwrap(), "v2");
        assert_eq!(
            adapter
                .read_text_if_exists(&format!("{root}/contract/missing.json"))
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            adapter
                .read_text_if_exists_bounded(&a, 2)
                .await
                .unwrap()
                .as_deref(),
            Some("v2")
        );
        let bounded = adapter
            .read_text_if_exists_bounded(&a, 1)
            .await
            .expect_err("the bounded reader must refuse before reading the full body");
        assert!(matches!(
            bounded,
            StorageError::ResourceLimit {
                ref resource,
                limit: 1,
                actual: 2,
                ref uri,
            } if resource == "storage_text_bytes" && uri == &a
        ));
        assert_eq!(
            adapter
                .read_text_if_exists_bounded(&format!("{root}/contract/missing-bounded.json"), 2,)
                .await
                .unwrap(),
            None
        );

        // exists: object yes; missing no; non-empty prefix yes (the
        // directory-shaped probe Lance dataset roots rely on).
        assert!(adapter.exists(&a).await.unwrap());
        assert!(
            !adapter
                .exists(&format!("{root}/contract/missing.json"))
                .await
                .unwrap()
        );
        assert!(adapter.exists(&format!("{root}/contract")).await.unwrap());

        // A recursive prefix probe must remain path-component delimited. A
        // sibling with a longer, byte-sharing name is not the requested
        // dataset root.
        let sibling_only = format!("{root}/graphical/__manifest/latest");
        adapter.write_text(&sibling_only, "manifest").await.unwrap();
        assert!(!adapter.exists(&format!("{root}/graph")).await.unwrap());

        // if_absent: exactly one claim wins; the loser leaves the winner's
        // object untouched.
        let claim = format!("{root}/contract/claim.json");
        assert!(adapter.write_text_if_absent(&claim, "first").await.unwrap());
        assert!(
            !adapter
                .write_text_if_absent(&claim, "second")
                .await
                .unwrap()
        );
        assert_eq!(adapter.read_text(&claim).await.unwrap(), "first");

        // Versioned CAS: fresh token wins, stale token loses with Ok(None)
        // (never a silent overwrite), missing object can't match.
        let state = format!("{root}/contract/state.json");
        adapter.write_text(&state, "s1").await.unwrap();
        let (text, v1) = adapter.read_text_versioned(&state).await.unwrap();
        assert_eq!(text, "s1");
        assert_eq!(
            adapter
                .read_text_versioned_if_exists_bounded(&state, 2)
                .await
                .unwrap(),
            Some((text, v1.clone())),
            "bounded text and CAS token must identify the same complete object"
        );
        assert!(matches!(
            adapter
                .read_text_versioned_if_exists_bounded(&state, 1)
                .await,
            Err(StorageError::ResourceLimit {
                limit: 1,
                actual: 2,
                ..
            })
        ));
        assert_eq!(
            adapter
                .read_text_versioned_if_exists_bounded(
                    &format!("{root}/contract/missing-versioned.json"),
                    2,
                )
                .await
                .unwrap(),
            None
        );
        let v2 = adapter
            .write_text_if_match(&state, "s2", &v1)
            .await
            .unwrap()
            .expect("fresh token must win");
        assert_ne!(v2, v1);
        assert!(
            adapter
                .write_text_if_match(&state, "s3", &v1)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(adapter.read_text(&state).await.unwrap(), "s2");
        assert!(
            adapter
                .write_text_if_match(&format!("{root}/contract/absent.json"), "x", &v1)
                .await
                .unwrap()
                .is_none()
        );

        let empty = format!("{root}/contract/empty-versioned.json");
        adapter.write_text(&empty, "").await.unwrap();
        let (text, token) = adapter
            .read_text_versioned_if_exists_bounded(&empty, 0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(text, "");
        assert!(
            adapter
                .write_text_if_match(&empty, "filled", &token)
                .await
                .unwrap()
                .is_some()
        );

        // rename: destination is replaced; source is gone.
        let src = format!("{root}/contract/src.json");
        adapter.write_text(&src, "moved").await.unwrap();
        adapter.rename_text(&src, &a).await.unwrap();
        assert_eq!(adapter.read_text(&a).await.unwrap(), "moved");
        assert!(!adapter.exists(&src).await.unwrap());

        // list_dir: direct children only, no sibling-prefix bleed, output
        // URIs round-trip verbatim into read_text, missing dir is empty.
        let dir_uri = format!("{root}/contract/list");
        adapter
            .write_text(&format!("{dir_uri}/one.json"), "1")
            .await
            .unwrap();
        adapter
            .write_text(&format!("{dir_uri}/two.json"), "2")
            .await
            .unwrap();
        adapter
            .write_text(&format!("{dir_uri}/sub/three.json"), "3")
            .await
            .unwrap();
        adapter
            .write_text(&format!("{root}/contract/list_log/x.json"), "x")
            .await
            .unwrap();
        let mut listed = adapter.list_dir(&dir_uri).await.unwrap();
        listed.sort();
        assert_eq!(
            listed,
            vec![format!("{dir_uri}/one.json"), format!("{dir_uri}/two.json")]
        );
        for uri in &listed {
            adapter.read_text(uri).await.unwrap();
        }
        assert!(
            adapter
                .list_dir(&format!("{root}/contract/nope"))
                .await
                .unwrap()
                .is_empty()
        );

        // delete: idempotent.
        adapter.delete(&claim).await.unwrap();
        assert_eq!(adapter.read_text_if_exists(&claim).await.unwrap(), None);
        adapter.delete(&claim).await.unwrap();
        assert!(!adapter.exists(&claim).await.unwrap());

        let sibling = format!("{root}/contract-peer/keep.json");
        adapter.write_text(&sibling, "peer").await.unwrap();

        // delete_prefix: recursive + idempotent; nothing under the prefix
        // (including local directory skeletons) survives.
        adapter
            .delete_prefix(&format!("{root}/contract"))
            .await
            .unwrap();
        assert!(!adapter.exists(&a).await.unwrap());
        assert!(!adapter.exists(&format!("{root}/contract")).await.unwrap());
        assert_eq!(adapter.read_text(&sibling).await.unwrap(), "peer");
        adapter
            .delete_prefix(&format!("{root}/contract"))
            .await
            .unwrap();
        adapter
            .delete_prefix(&format!("{root}/contract-peer"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn contract_suite_local() {
        let dir = tempfile::tempdir().unwrap();
        let adapter = ObjectStorageAdapter::local();
        contract_suite(&adapter, dir.path().to_str().unwrap()).await;
    }

    #[tokio::test]
    async fn contract_suite_in_memory() {
        // InMemory implements true conditional updates, so this runs the
        // strong-CAS path (ETag tokens + PutMode::Update) without a bucket.
        let adapter = ObjectStorageAdapter::in_memory();
        contract_suite(&adapter, "mem-root").await;
        // Object stores permit an exact root marker alongside descendants.
        // A purge must remove both, without matching a sibling name.
        adapter
            .write_text("mem-root/graph", "marker")
            .await
            .unwrap();
        adapter
            .write_text("mem-root/graph/nested/data", "data")
            .await
            .unwrap();
        adapter
            .write_text("mem-root/graph-peer/data", "peer")
            .await
            .unwrap();
        adapter.delete_prefix("mem-root/graph").await.unwrap();
        assert!(!adapter.exists("mem-root/graph").await.unwrap());
        assert_eq!(
            adapter.read_text("mem-root/graph-peer/data").await.unwrap(),
            "peer"
        );
        adapter.delete_prefix("mem-root/graph").await.unwrap();
    }

    #[tokio::test]
    async fn contract_suite_azure_when_configured() {
        let Ok(container) = env::var("OMNIGRAPH_AZURE_TEST_CONTAINER") else {
            eprintln!("skipping Azure storage contract: OMNIGRAPH_AZURE_TEST_CONTAINER is not set");
            return;
        };
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root_uri = format!(
            "az://{container}/omnigraph-storage-contract-{}-{nonce}",
            std::process::id()
        );
        let root = CanonicalAzureRoot::from_env(&root_uri).unwrap();
        let adapter = Arc::new(ObjectStorageAdapter::azure_from_root(&root).unwrap());
        contract_suite(adapter.as_ref(), root.canonical_uri()).await;

        // The provider-level race is part of Azure's contract: exactly one
        // If-None-Match claimant wins and the losing payload is never visible.
        let claim = format!("{}/concurrent-claim.json", root.canonical_uri());
        let first = {
            let adapter = Arc::clone(&adapter);
            let claim = claim.clone();
            tokio::spawn(async move { adapter.write_text_if_absent(&claim, "first").await })
        };
        let second = {
            let adapter = Arc::clone(&adapter);
            let claim = claim.clone();
            tokio::spawn(async move { adapter.write_text_if_absent(&claim, "second").await })
        };
        let outcomes = [
            first.await.unwrap().unwrap(),
            second.await.unwrap().unwrap(),
        ];
        assert_eq!(outcomes.into_iter().filter(|won| *won).count(), 1);
        assert!(matches!(
            adapter.read_text(&claim).await.unwrap().as_str(),
            "first" | "second"
        ));

        // Cross the multipart threshold against the actual Azure adapter,
        // not only the in-memory fault seam used by the focused unit tests.
        let large_source = format!("{}/large-rename-source.json", root.canonical_uri());
        let large_destination = format!("{}/large-rename-destination.json", root.canonical_uri());
        let large_payload = "x".repeat(usize::try_from(AZURE_RENAME_PART_BYTES + 17).unwrap());
        adapter
            .write_text(&large_source, &large_payload)
            .await
            .unwrap();
        adapter
            .rename_text(&large_source, &large_destination)
            .await
            .unwrap();
        assert_eq!(
            adapter.read_text(&large_destination).await.unwrap(),
            large_payload
        );
        assert!(!adapter.exists(&large_source).await.unwrap());
        adapter.delete_prefix(root.canonical_uri()).await.unwrap();
    }

    #[tokio::test]
    async fn bounded_list_returns_only_direct_suffix_matches() {
        let dir = tempfile::tempdir().unwrap();
        let adapter = ObjectStorageAdapter::local();
        let dir_uri = format!("{}/bounded-filter", dir.path().display());
        let matching = format!("{dir_uri}/one.json");
        let irrelevant = format!("{dir_uri}/residue.tmp");
        adapter.write_text(&matching, "1").await.unwrap();
        adapter.write_text(&irrelevant, "r").await.unwrap();
        adapter
            .write_text(&format!("{dir_uri}/nested/two.json"), "2")
            .await
            .unwrap();

        let listed = adapter
            .list_dir_bounded(
                &dir_uri,
                ".json",
                ListDirBounds {
                    max_matching_entries: 1,
                    max_irrelevant_entries: 2,
                    max_uri_bytes: u64::MAX,
                },
            )
            .await
            .unwrap();
        assert_eq!(listed, vec![matching.clone()]);

        // The existing unbounded API keeps its direct-child, unfiltered
        // contract; introducing the bounded path must not change it.
        let mut unbounded = adapter.list_dir(&dir_uri).await.unwrap();
        unbounded.sort();
        assert_eq!(unbounded, vec![matching, irrelevant]);
        assert!(
            adapter
                .list_dir_bounded(
                    &format!("{}/bounded-filter-missing", dir.path().display()),
                    ".json",
                    ListDirBounds {
                        max_matching_entries: 0,
                        max_irrelevant_entries: 0,
                        max_uri_bytes: 0,
                    },
                )
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn bounded_list_refuses_the_first_excess_matching_entry() {
        let adapter = ObjectStorageAdapter::in_memory();
        let dir_uri = "bounded-matches";
        for index in 0..257 {
            let name = format!("{index:03}.json");
            adapter
                .write_text(&format!("{dir_uri}/{name}"), &name)
                .await
                .unwrap();
        }

        let error = adapter
            .list_dir_bounded(
                dir_uri,
                ".json",
                ListDirBounds {
                    max_matching_entries: 256,
                    max_irrelevant_entries: 0,
                    max_uri_bytes: u64::MAX,
                },
            )
            .await
            .expect_err("the 257th match must refuse instead of returning a truncated list");
        assert!(matches!(
            error,
            StorageError::ResourceLimit {
                ref resource,
                limit: 256,
                actual: 257,
                ref uri,
            } if resource == "storage_list_matching_entries" && uri == dir_uri
        ));
        assert_eq!(adapter.list_dir(dir_uri).await.unwrap().len(), 257);
    }

    #[tokio::test]
    async fn bounded_list_counts_direct_and_nested_residue_as_irrelevant() {
        let adapter = ObjectStorageAdapter::in_memory();
        let dir_uri = "bounded-residue";
        adapter
            .write_text(&format!("{dir_uri}/keep.json"), "k")
            .await
            .unwrap();
        adapter
            .write_text(&format!("{dir_uri}/direct.tmp"), "d")
            .await
            .unwrap();
        adapter
            .write_text(&format!("{dir_uri}/nested/residue.json"), "n")
            .await
            .unwrap();

        let error = adapter
            .list_dir_bounded(
                dir_uri,
                ".json",
                ListDirBounds {
                    max_matching_entries: 1,
                    max_irrelevant_entries: 1,
                    max_uri_bytes: u64::MAX,
                },
            )
            .await
            .expect_err("nested objects must not evade the irrelevant-entry bound");
        assert!(matches!(
            error,
            StorageError::ResourceLimit {
                ref resource,
                limit: 1,
                actual: 2,
                ref uri,
            } if resource == "storage_list_irrelevant_entries" && uri == dir_uri
        ));
    }

    #[tokio::test]
    async fn bounded_list_caps_cumulative_input_anchored_uri_bytes() {
        let adapter = ObjectStorageAdapter::in_memory();
        let dir_uri = "bounded-uri-bytes";
        let first = format!("{dir_uri}/one.json");
        let second = format!("{dir_uri}/two.json");
        adapter.write_text(&first, "1").await.unwrap();
        adapter.write_text(&second, "2").await.unwrap();
        let exact_bytes = u64::try_from(first.len() + second.len()).unwrap();
        let bounds = |max_uri_bytes| ListDirBounds {
            max_matching_entries: 2,
            max_irrelevant_entries: 0,
            max_uri_bytes,
        };

        let mut listed = adapter
            .list_dir_bounded(dir_uri, ".json", bounds(exact_bytes))
            .await
            .unwrap();
        listed.sort();
        assert_eq!(listed, vec![first, second]);

        let error = adapter
            .list_dir_bounded(dir_uri, ".json", bounds(exact_bytes - 1))
            .await
            .expect_err("the aggregate URI bytes must include every encountered object");
        assert!(matches!(
            error,
            StorageError::ResourceLimit {
                ref resource,
                limit,
                actual,
                ref uri,
            } if resource == "storage_list_uri_bytes"
                && limit == exact_bytes - 1
                && actual == exact_bytes
                && uri == dir_uri
        ));
    }

    async fn assert_bounded_list_prefix_and_uri_contract(
        adapter: &ObjectStorageAdapter,
        dir_uri: &str,
        sibling_dir_uri: &str,
    ) {
        let matching = format!("{dir_uri}/one.json");
        let direct_residue = format!("{dir_uri}/direct.tmp");
        let nested_residue = format!("{dir_uri}/nested/two.json");
        let sibling = format!("{sibling_dir_uri}/must-not-bleed.json");
        adapter.write_text(&matching, "1").await.unwrap();
        adapter.write_text(&direct_residue, "d").await.unwrap();
        adapter.write_text(&nested_residue, "n").await.unwrap();
        adapter.write_text(&sibling, "s").await.unwrap();

        // Every object genuinely below the requested directory is charged in
        // its input-anchored URI form. The similarly named sibling is outside
        // the path-delimited prefix and must neither be returned nor consume
        // either bound.
        let exact_uri_bytes =
            u64::try_from(matching.len() + direct_residue.len() + nested_residue.len()).unwrap();
        let bounds = |max_uri_bytes| ListDirBounds {
            max_matching_entries: 1,
            max_irrelevant_entries: 2,
            max_uri_bytes,
        };
        let listed = adapter
            .list_dir_bounded(dir_uri, ".json", bounds(exact_uri_bytes))
            .await
            .unwrap();
        assert_eq!(listed, vec![matching.clone()]);
        assert_eq!(adapter.read_text(&listed[0]).await.unwrap(), "1");

        let error = adapter
            .list_dir_bounded(dir_uri, ".json", bounds(exact_uri_bytes - 1))
            .await
            .expect_err("the exact input-anchored URI-byte boundary must be enforced");
        assert!(matches!(
            error,
            StorageError::ResourceLimit {
                ref resource,
                limit,
                actual,
                ref uri,
            } if resource == "storage_list_uri_bytes"
                && limit == exact_uri_bytes - 1
                && actual == exact_uri_bytes
                && uri == dir_uri
        ));
    }

    #[tokio::test]
    async fn bounded_list_is_path_delimited_and_uri_exact_for_local_file_and_s3_shapes() {
        let plain_dir = tempfile::tempdir().unwrap();
        let plain_adapter = ObjectStorageAdapter::local();
        let plain_root = plain_dir.path().join("plain");
        assert_bounded_list_prefix_and_uri_contract(
            &plain_adapter,
            &format!("{}/__recovery", plain_root.display()),
            &format!("{}/__recovery_log", plain_root.display()),
        )
        .await;

        let file_dir = tempfile::tempdir().unwrap();
        let file_adapter = ObjectStorageAdapter::local();
        let file_root = file_dir.path().join("file scheme with space");
        assert_bounded_list_prefix_and_uri_contract(
            &file_adapter,
            &format!("file://{}/__recovery", file_root.display()),
            &format!("file://{}/__recovery_log", file_root.display()),
        )
        .await;

        // Exercise the S3 URI codec without credentials/network. InMemory has
        // the same component-aware ObjectStore::list contract; the production
        // S3 implementation additionally sends the wire prefix with a trailing
        // slash before streaming pages.
        let s3_adapter = ObjectStorageAdapter {
            store: Arc::new(InMemory::new()),
            scope: None,
            codec: UriCodec::S3 {
                bucket: "bounded-list-bucket".to_string(),
            },
            supports_conditional_update: true,
            omit_read_etag: false,
            omit_write_etag: false,
            read_through: None,
        };
        assert_bounded_list_prefix_and_uri_contract(
            &s3_adapter,
            "s3://bounded-list-bucket/graph/__recovery",
            "s3://bounded-list-bucket/graph/__recovery_log",
        )
        .await;
    }

    #[tokio::test]
    async fn read_text_if_exists_keeps_non_not_found_errors_loud() {
        let adapter = ObjectStorageAdapter::in_memory();
        let uri = "invalid-utf8.json";
        let location = adapter.object_path(uri).unwrap();
        adapter
            .store
            .put(&location, PutPayload::from(vec![0xff]))
            .await
            .unwrap();

        let error = adapter
            .read_text_if_exists(uri)
            .await
            .expect_err("invalid UTF-8 is not absence and must remain loud");
        assert!(
            error.to_string().contains("storage read failed"),
            "unexpected optional-read error: {error}"
        );
    }

    /// `write_text_if_absent` must make the contents visible to any
    /// subsequent reader before it returns — callers acknowledge
    /// success the moment it resolves (cluster state bootstrap reads
    /// the file back; init ownership claims depend on it).
    /// Regression: the previous hand-rolled local adapter wrote through a
    /// buffered `tokio::fs::File` without flushing, so the bytes could
    /// still be in flight on the blocking pool while a reader saw an empty
    /// or partial file. Reads back through `std::fs` deliberately —
    /// cross-API visibility is the point.
    #[tokio::test]
    async fn local_write_text_if_absent_is_read_visible_on_return() {
        let dir = tempfile::tempdir().unwrap();
        let adapter = ObjectStorageAdapter::local();
        let payload = "x".repeat(8 * 1024);
        for i in 0..1000 {
            let path = dir.path().join(format!("obj-{i}.json"));
            let uri = format!("{}", path.display());
            assert!(adapter.write_text_if_absent(&uri, &payload).await.unwrap());
            let read = std::fs::read_to_string(&path).unwrap();
            assert_eq!(
                read.len(),
                payload.len(),
                "iteration {i}: write_text_if_absent returned before its \
                 contents reached the file"
            );
        }
    }

    /// Regression for the write_text_if_absent buffering bug, via the
    /// `storage_for_uri` + `file://` construction path and a multi-thread
    /// runtime (complements `local_write_text_if_absent_is_read_visible_-
    /// on_return`, which uses the direct constructor and plain paths): a
    /// reader immediately after Ok(true) must never see the created file
    /// empty or short.
    #[tokio::test(flavor = "multi_thread")]
    async fn write_text_if_absent_is_read_consistent_immediately() {
        let dir = tempfile::tempdir().unwrap();
        let adapter = storage_for_uri(&format!("file://{}", dir.path().display())).unwrap();
        let payload = "x".repeat(64 * 1024);
        for i in 0..200 {
            let uri = format!("file://{}/f{}.json", dir.path().display(), i);
            assert!(adapter.write_text_if_absent(&uri, &payload).await.unwrap());
            let read = std::fs::read_to_string(dir.path().join(format!("f{i}.json"))).unwrap();
            assert_eq!(read.len(), payload.len(), "iteration {i}: short read");
        }
    }

    /// What the scripted store does with one put; puts past the script pass
    /// through.
    #[derive(Debug, Clone)]
    enum PutScript {
        /// Apply the put, then lose its answer.
        LoseAnswer,
        /// Lose the put before it reaches the object.
        LoseRequest,
        /// Lose the put before it reaches the object, and fail every read
        /// from then on, as a store that stops answering does.
        LoseRequestAndReads,
        /// Refuse the put before it applies.
        Refuse,
        /// Answer as S3 answers a conditional put while another one to the
        /// key is in flight (409, which object_store maps to "already
        /// exists"), without applying.
        InFlight,
        /// Another writer puts these bytes first; then the put runs.
        ForeignFirst(&'static str),
        /// Apply the put, lose its answer and send it again, as a client
        /// that retries internally does: the second answer returns.
        Repeat,
    }

    #[derive(Debug)]
    struct ScriptedPutStore {
        inner: Arc<InMemory>,
        script: Mutex<std::collections::VecDeque<PutScript>>,
        puts: std::sync::atomic::AtomicUsize,
        /// Reads still to fail, as a store that stops answering does.
        failing_gets: std::sync::atomic::AtomicUsize,
    }

    impl ScriptedPutStore {
        fn new(script: impl IntoIterator<Item = PutScript>) -> Arc<Self> {
            Arc::new(Self {
                inner: Arc::new(InMemory::new()),
                script: Mutex::new(script.into_iter().collect()),
                puts: std::sync::atomic::AtomicUsize::new(0),
                failing_gets: std::sync::atomic::AtomicUsize::new(0),
            })
        }

        fn puts(&self) -> usize {
            self.puts.load(std::sync::atomic::Ordering::Relaxed)
        }
    }

    impl std::fmt::Display for ScriptedPutStore {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("scripted-put-store")
        }
    }

    fn lost_answer() -> object_store::Error {
        object_store::Error::Generic {
            store: "scripted-put-store",
            source: Box::new(std::io::Error::other("connection reset")),
        }
    }

    #[async_trait]
    impl ObjectStore for ScriptedPutStore {
        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: PutPayload,
            options: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.puts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let step = self.script.lock().unwrap().pop_front();
            match step {
                None => self.inner.put_opts(location, payload, options).await,
                Some(PutScript::LoseAnswer) => {
                    self.inner.put_opts(location, payload, options).await?;
                    Err(lost_answer())
                }
                Some(PutScript::LoseRequest) => Err(lost_answer()),
                Some(PutScript::LoseRequestAndReads) => {
                    self.failing_gets
                        .store(usize::MAX, std::sync::atomic::Ordering::Relaxed);
                    Err(lost_answer())
                }
                Some(PutScript::Refuse) => Err(object_store::Error::PermissionDenied {
                    path: location.to_string(),
                    source: "access denied".into(),
                }),
                Some(PutScript::InFlight) => Err(object_store::Error::AlreadyExists {
                    path: location.to_string(),
                    source: "409 ConditionalRequestConflict".into(),
                }),
                Some(PutScript::ForeignFirst(bytes)) => {
                    self.inner.put(location, bytes.into()).await?;
                    self.inner.put_opts(location, payload, options).await
                }
                Some(PutScript::Repeat) => {
                    self.inner
                        .put_opts(location, payload.clone(), options.clone())
                        .await?;
                    self.inner.put_opts(location, payload, options).await
                }
            }
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            options: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, options).await
        }

        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            let failing = self
                .failing_gets
                .fetch_update(
                    std::sync::atomic::Ordering::Relaxed,
                    std::sync::atomic::Ordering::Relaxed,
                    |left| left.checked_sub(1),
                )
                .is_ok();
            if failing {
                return Err(lost_answer());
            }
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<ObjectPath>>,
        ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A conditional-update adapter over `store` with this codec and scope.
    fn scripted_adapter(
        store: &Arc<ScriptedPutStore>,
        codec: UriCodec,
        scope: Option<StorageIoScope>,
    ) -> ObjectStorageAdapter {
        let adapter = ObjectStorageAdapter {
            store: store.clone(),
            scope: None,
            codec,
            supports_conditional_update: true,
            omit_read_etag: false,
            omit_write_etag: false,
            read_through: None,
        };
        match scope {
            Some(scope) => adapter.with_scope(scope),
            None => adapter,
        }
    }

    const LOCK: &str = "__cluster/lock.json";

    /// On a local root, `write_text_if_match` is a read, a compare and an
    /// unconditional put. A put that fails has finished, so it settles its
    /// key: the next write of the record goes through, instead of every
    /// write of it being refused until the process restarts. Whether the
    /// failed put applied is read back from the file.
    #[tokio::test]
    async fn a_failed_local_if_match_write_settles_its_key() {
        const RECORD: &str = "/graph/__cluster/operations.json";
        for (case, script, outcome) in [
            ("not applied", PutScript::LoseRequest, None),
            ("applied", PutScript::LoseAnswer, Some("v2")),
        ] {
            let store = ScriptedPutStore::new([]);
            let scope = StorageIoScope::new();
            let adapter = ObjectStorageAdapter {
                store: store.clone(),
                scope: None,
                codec: UriCodec::Local,
                supports_conditional_update: false,
                omit_read_etag: false,
                omit_write_etag: false,
                read_through: None,
            }
            .with_scope(scope.clone());
            adapter.write_text(RECORD, "v1").await.unwrap();
            let (_, v1) = adapter.read_text_versioned(RECORD).await.unwrap();
            store.script.lock().unwrap().push_back(script);
            let result = adapter.write_text_if_match(RECORD, "v2", &v1).await;
            assert_eq!(scope.unsettled_keys(), 0, "{case}: the key is settled");
            match outcome {
                None => {
                    assert!(result.is_err(), "{case}: {result:?}");
                    let held = adapter.read_text(RECORD).await.unwrap();
                    assert_eq!(held, "v1", "{case}");
                    assert!(
                        adapter
                            .write_text_if_match(RECORD, "v2", &v1)
                            .await
                            .unwrap()
                            .is_some(),
                        "{case}: the next write goes through"
                    );
                }
                Some(written) => {
                    assert!(result.unwrap().is_some(), "{case}");
                    assert_eq!(adapter.read_text(RECORD).await.unwrap(), written, "{case}");
                }
            }
            assert!(!scope.is_uncertain(), "{case}: a clean release is possible");
        }
    }

    /// A read-back that was to settle a write's outcome and failed leaves
    /// that outcome unknown, so the write is unresolved, never a refusal that
    /// applied nothing: a create or an if-match whose every answer was lost,
    /// and a failed local put, each with its read-back failing.
    #[tokio::test(start_paused = true)]
    async fn a_failed_read_back_leaves_the_write_unresolved() {
        let all_lost = 1 + CONDITIONAL_REQUEST_REISSUES as usize;
        for case in ["create", "if-match", "local if-match"] {
            let store = ScriptedPutStore::new([]);
            let adapter = match case {
                "local if-match" => ObjectStorageAdapter {
                    store: store.clone(),
                    scope: None,
                    codec: UriCodec::Local,
                    supports_conditional_update: false,
                    omit_read_etag: false,
                    omit_write_etag: false,
                    read_through: None,
                },
                _ => scripted_adapter(&store, UriCodec::Memory, None),
            };
            const KEY: &str = "/graph/state.json";
            let version = if case == "create" {
                None
            } else {
                adapter.write_text(KEY, "v1").await.unwrap();
                Some(adapter.read_text_versioned(KEY).await.unwrap().1)
            };
            let script = match case {
                "local if-match" => vec![PutScript::LoseRequestAndReads],
                _ => [lost(all_lost - 1), vec![PutScript::LoseRequestAndReads]].concat(),
            };
            store.script.lock().unwrap().extend(script);
            let error = match &version {
                None => adapter.write_text_if_absent(KEY, "v2").await.map(|_| ()),
                Some(version) => adapter
                    .write_text_if_match(KEY, "v2", version)
                    .await
                    .map(|_| ()),
            }
            .expect_err(case);
            assert!(error.is_unresolved_conditional(), "{case}: {error}");
        }
    }

    fn lost(times: usize) -> Vec<PutScript> {
        vec![PutScript::LoseRequest; times]
    }

    /// Every answer a create-if-absent can meet: a lost answer resolves by
    /// re-issue and read-back, another writer's object stays theirs, a
    /// refusal returns at once, and an answer never found stays an error
    /// with the object absent, as does a conflict over an absent object,
    /// which an earlier copy still in flight can cause.
    #[tokio::test(start_paused = true)]
    async fn write_text_if_absent_resolves_lost_answers_issue_1067() {
        let all_lost = 1 + CONDITIONAL_REQUEST_REISSUES as usize;
        let cases: Vec<(&str, Vec<PutScript>, Option<bool>, usize)> = vec![
            ("lost answer", vec![PutScript::LoseAnswer], Some(true), 2),
            ("lost request", vec![PutScript::LoseRequest], Some(true), 2),
            (
                "another writer between copies",
                vec![PutScript::LoseRequest, PutScript::ForeignFirst("other")],
                Some(false),
                2,
            ),
            ("refused", vec![PutScript::Refuse], None, 1),
            ("every answer lost", lost(all_lost), None, all_lost),
            (
                "a conflict over an earlier copy in flight",
                vec![PutScript::LoseRequest, PutScript::InFlight],
                None,
                2,
            ),
            (
                "the last copy lands",
                [lost(all_lost - 1), vec![PutScript::LoseAnswer]].concat(),
                Some(true),
                all_lost,
            ),
        ];
        for (case, script, expected, puts) in cases {
            let store = ScriptedPutStore::new(script);
            let adapter = scripted_adapter(&store, UriCodec::Memory, None);
            let result = adapter.write_text_if_absent(LOCK, "owner-a").await;
            assert_eq!(
                result.as_ref().ok(),
                expected.as_ref(),
                "{case}: {result:?}"
            );
            assert_eq!(store.puts(), puts, "{case}");
            let held = adapter.read_text_if_exists_bounded(LOCK, 64).await.unwrap();
            match result {
                Ok(true) => assert_eq!(held.as_deref(), Some("owner-a"), "{case}"),
                Ok(false) => assert_eq!(held.as_deref(), Some("other"), "{case}"),
                Err(error) => {
                    assert_eq!(held, None, "{case}");
                    assert_eq!(
                        error.to_string().contains("unresolved"),
                        case != "refused",
                        "{case}: {error}"
                    );
                }
            }
        }
    }

    /// The if-match sibling: a lost answer resolves to this call's version,
    /// which the next CAS can use; a version moved by another writer is a
    /// lost CAS; an answer never found while the object still holds the
    /// expected version stays an error; and a 409, which leaves the version
    /// in place, is re-issued.
    #[tokio::test(start_paused = true)]
    async fn write_text_if_match_resolves_lost_answers_issue_1067() {
        let all_lost = 1 + CONDITIONAL_REQUEST_REISSUES as usize;
        for (case, script, wins) in [
            ("lost answer", vec![PutScript::LoseAnswer], Some(true)),
            ("lost request", vec![PutScript::LoseRequest], Some(true)),
            (
                "another writer between copies",
                vec![PutScript::LoseRequest, PutScript::ForeignFirst("other")],
                Some(false),
            ),
            ("refused", vec![PutScript::Refuse], None),
            ("every answer lost", lost(all_lost), None),
            (
                "a 409 over another write in flight",
                vec![PutScript::InFlight],
                Some(true),
            ),
        ] {
            let store = ScriptedPutStore::new([]);
            let adapter = scripted_adapter(&store, UriCodec::Memory, None);
            adapter.write_text("state.json", "v1").await.unwrap();
            let (_, version) = adapter.read_text_versioned("state.json").await.unwrap();
            store.script.lock().unwrap().extend(script.clone());
            let result = adapter
                .write_text_if_match("state.json", "v2", &version)
                .await;
            let held = adapter.read_text("state.json").await.unwrap();
            match (wins, result) {
                (Some(true), Ok(Some(next))) => {
                    assert_eq!(held, "v2", "{case}");
                    assert!(
                        adapter
                            .write_text_if_match("state.json", "v3", &next)
                            .await
                            .unwrap()
                            .is_some(),
                        "{case}: the resolved version is the current one"
                    );
                }
                (Some(false), Ok(None)) => assert_eq!(held, "other", "{case}"),
                (None, Err(error)) => {
                    assert_eq!(held, "v1", "{case}");
                    assert_eq!(
                        error.to_string().contains("unresolved"),
                        case == "every answer lost",
                        "{case}: {error}"
                    );
                }
                (wins, result) => panic!("{case}: expected {wins:?}, got {result:?}"),
            }
        }
    }

    /// An unscoped remote client retries internally, so a precondition
    /// conflict can answer its own earlier copy: the read-back finds this
    /// call's bytes. A client that sends each request once reports the
    /// conflict as it is.
    #[tokio::test]
    async fn repeating_client_reads_back_its_own_copy_issue_1067() {
        let s3 = || UriCodec::S3 {
            bucket: "bucket".to_string(),
        };
        let store = ScriptedPutStore::new([PutScript::Repeat]);
        let adapter = scripted_adapter(&store, s3(), None);
        assert!(
            adapter
                .write_text_if_absent("s3://bucket/lock.json", "owner-a")
                .await
                .unwrap(),
            "the conflict was this call's own first copy"
        );
        let (_, version) = adapter
            .read_text_versioned("s3://bucket/lock.json")
            .await
            .unwrap();
        store.script.lock().unwrap().push_back(PutScript::Repeat);
        let next = adapter
            .write_text_if_match("s3://bucket/lock.json", "owner-a2", &version)
            .await
            .unwrap()
            .expect("the precondition conflict was this call's own first copy");
        assert_eq!(
            adapter
                .read_text_versioned("s3://bucket/lock.json")
                .await
                .unwrap(),
            ("owner-a2".to_string(), next)
        );
        assert!(
            !adapter
                .write_text_if_absent("s3://bucket/lock.json", "owner-b")
                .await
                .unwrap(),
            "another writer's object is not read as this call's"
        );

        let single = ScriptedPutStore::new([PutScript::Repeat]);
        let adapter = scripted_adapter(&single, UriCodec::Memory, None);
        assert!(!adapter.write_text_if_absent(LOCK, "owner-a").await.unwrap());
    }

    /// What a failed copy says depends on the client and the store. A local
    /// error means the put did not apply, so it is not re-issued. On a
    /// repeating client, an authorization failure can follow an earlier
    /// attempt that applied, so it is re-issued, and a first conflict over
    /// an absent object (S3's 409 for a write still in flight) stays
    /// unresolved. Equal bytes read back as this call's own, which is why
    /// `contents` must identify its writer.
    #[tokio::test(start_paused = true)]
    async fn the_client_decides_what_a_failed_copy_says_issue_1067() {
        let local_lock = "/omnigraph-test/lock.json";
        let store = ScriptedPutStore::new([PutScript::LoseRequest]);
        let adapter = scripted_adapter(&store, UriCodec::Local, None);
        let error = adapter
            .write_text_if_absent(local_lock, "owner-a")
            .await
            .unwrap_err();
        assert!(!error.to_string().contains("unresolved"), "{error}");
        assert_eq!(store.puts(), 1, "a local error is not re-issued");

        let s3_lock = "s3://bucket/lock.json";
        let s3 = || UriCodec::S3 {
            bucket: "bucket".to_string(),
        };
        let store = ScriptedPutStore::new([PutScript::Refuse]);
        let adapter = scripted_adapter(&store, s3(), None);
        assert!(
            adapter
                .write_text_if_absent(s3_lock, "owner-a")
                .await
                .unwrap()
        );
        assert_eq!(
            store.puts(),
            2,
            "a repeating client's authorization failure is re-issued"
        );
        let scope = StorageIoScope::new();
        let store = ScriptedPutStore::new([PutScript::Refuse]);
        let adapter = scripted_adapter(&store, s3(), Some(scope.clone()));
        assert!(
            adapter
                .write_text_if_absent(s3_lock, "owner-a")
                .await
                .is_err()
        );
        assert_eq!(store.puts(), 1, "a scope's single attempt was refused");
        assert!(!scope.is_uncertain());

        let store = ScriptedPutStore::new([PutScript::InFlight]);
        let adapter = scripted_adapter(&store, s3(), None);
        let error = adapter
            .write_text_if_absent(s3_lock, "owner-a")
            .await
            .unwrap_err();
        assert!(error.to_string().contains("unresolved"), "{error}");
        assert_eq!(store.puts(), 1);

        let store = ScriptedPutStore::new([PutScript::ForeignFirst("owner-a")]);
        let adapter = scripted_adapter(&store, s3(), None);
        assert!(
            adapter
                .write_text_if_absent(s3_lock, "owner-a")
                .await
                .unwrap(),
            "equal bytes are this writer's: the contract callers rely on"
        );
    }

    /// Through a storage scope: the owner's re-issue of a lost conditional
    /// write is admitted, its answer settles the key, and a refusal leaves
    /// nothing unsettled. An answer never found keeps the key unsettled, and
    /// only the same request is admitted to it.
    #[tokio::test(start_paused = true)]
    async fn scoped_conditional_writes_settle_by_reissue_issue_1067() {
        let scope = StorageIoScope::new();
        let store = ScriptedPutStore::new([PutScript::LoseAnswer]);
        let adapter = scripted_adapter(&store, UriCodec::Memory, Some(scope.clone()));
        assert!(adapter.write_text_if_absent(LOCK, "owner-a").await.unwrap());
        assert!(!scope.is_uncertain(), "the re-issue settled the key");

        let (_, version) = adapter.read_text_versioned(LOCK).await.unwrap();
        store
            .script
            .lock()
            .unwrap()
            .push_back(PutScript::LoseAnswer);
        assert!(
            adapter
                .write_text_if_match(LOCK, "owner-a2", &version)
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            !scope.is_uncertain(),
            "the if-match re-issue settled it too"
        );

        store.script.lock().unwrap().push_back(PutScript::Refuse);
        assert!(adapter.write_text_if_absent("refused", "x").await.is_err());
        assert_eq!(store.puts(), 5, "a refusal is not re-issued");
        assert!(!scope.is_uncertain(), "a refusal settles its key");

        let all_lost = 1 + CONDITIONAL_REQUEST_REISSUES as usize;
        store.script.lock().unwrap().extend(lost(all_lost));
        let error = adapter.write_text_if_absent("claim", "owner-a").await;
        assert!(error.unwrap_err().to_string().contains("unresolved"));
        assert_eq!(scope.unsettled_keys(), 1);
        assert!(
            adapter.write_text("claim", "x").await.is_err(),
            "an unconditional write to the unsettled key is refused"
        );
        assert!(
            adapter
                .write_text_if_absent("claim", "owner-a")
                .await
                .unwrap(),
            "the same create is admitted and settles the key"
        );
        assert!(!scope.is_uncertain());
    }

    /// Object-store semantics on the local filesystem: only objects exist.
    /// An empty directory is not an object and not a non-empty prefix —
    /// callers that genuinely probe local directories use std::fs.
    #[tokio::test]
    async fn local_exists_is_object_semantics_for_directories() {
        let dir = tempfile::tempdir().unwrap();
        let probe = dir.path().join("maybe-dataset");
        let adapter = ObjectStorageAdapter::local();
        std::fs::create_dir(&probe).unwrap();
        assert!(
            !adapter.exists(probe.to_str().unwrap()).await.unwrap(),
            "an empty directory is not an object"
        );
        std::fs::write(probe.join("1.manifest"), "m").unwrap();
        assert!(
            adapter.exists(probe.to_str().unwrap()).await.unwrap(),
            "a non-empty prefix exists (the Lance dataset-root probe shape)"
        );
    }

    /// list_dir output is anchored on the INPUT dir_uri, so `file://`
    /// anchors and paths with spaces round-trip byte-identically into
    /// read_text — the cluster store passes file://-schemed roots.
    #[tokio::test]
    async fn local_list_round_trips_file_scheme_and_spaces() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("with space");
        let adapter = ObjectStorageAdapter::local();
        let plain = format!("{}/x.json", root.display());
        adapter.write_text(&plain, "x").await.unwrap();

        let listed = adapter.list_dir(root.to_str().unwrap()).await.unwrap();
        assert_eq!(listed, vec![plain.clone()]);
        assert_eq!(adapter.read_text(&listed[0]).await.unwrap(), "x");

        let file_anchor = format!("file://{}", root.display());
        let listed = adapter.list_dir(&file_anchor).await.unwrap();
        assert_eq!(listed, vec![format!("{file_anchor}/x.json")]);
        assert_eq!(adapter.read_text(&listed[0]).await.unwrap(), "x");
    }

    /// Relative and dot-segment paths are lexically absolutized before
    /// hitting the object-path layer (which rejects them) — the CLI passes
    /// `./graph.omni`-shaped URIs verbatim.
    #[tokio::test]
    async fn local_paths_with_dot_segments_are_absolutized() {
        let dir = tempfile::tempdir().unwrap();
        let adapter = ObjectStorageAdapter::local();
        let uri = format!("{}/sub/../dotted.json", dir.path().display());
        adapter.write_text(&uri, "x").await.unwrap();
        assert_eq!(adapter.read_text(&uri).await.unwrap(), "x");
        assert!(dir.path().join("dotted.json").exists());
    }

    /// Upstream local rename creates missing destination parents — more
    /// lenient than the previous bare fs::rename; pinned so an upstream
    /// regression is loud.
    #[tokio::test]
    async fn local_rename_creates_missing_destination_parents() {
        let dir = tempfile::tempdir().unwrap();
        let adapter = ObjectStorageAdapter::local();
        let src = format!("{}/src.json", dir.path().display());
        adapter.write_text(&src, "x").await.unwrap();
        let dst = format!("{}/new-sub/dst.json", dir.path().display());
        adapter.rename_text(&src, &dst).await.unwrap();
        assert_eq!(adapter.read_text(&dst).await.unwrap(), "x");
    }

    #[tokio::test]
    async fn azure_rename_uses_bounded_etag_pinned_ranges_and_handles_empty() {
        let (adapter, probe) = azure_rename_fault_adapter(AzureRenameFault::None);
        let source = "az://container/source.json";
        let destination = "az://container/destination.json";
        let payload = "x".repeat(usize::try_from(AZURE_RENAME_PART_BYTES + 17).unwrap());
        adapter.write_text(source, &payload).await.unwrap();

        adapter.rename_text(source, destination).await.unwrap();

        assert_eq!(adapter.read_text(destination).await.unwrap(), payload);
        assert!(!adapter.exists(source).await.unwrap());
        let ranges = probe.ranges.lock().unwrap().clone();
        assert_eq!(
            ranges
                .iter()
                .map(|(range, _)| range.clone())
                .collect::<Vec<_>>(),
            vec![
                0..AZURE_RENAME_PART_BYTES,
                AZURE_RENAME_PART_BYTES..AZURE_RENAME_PART_BYTES + 17,
            ]
        );
        assert!(ranges.iter().all(|(range, etag)| range.end - range.start
            <= AZURE_RENAME_PART_BYTES
            && etag.as_deref().is_some_and(|etag| !etag.is_empty())));
        assert!(ranges.windows(2).all(|pair| pair[0].1 == pair[1].1));
        assert_eq!(
            probe
                .multipart_creates
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        assert_eq!(
            probe.completes.load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        assert_eq!(probe.aborts.load(std::sync::atomic::Ordering::Relaxed), 0);

        let empty_source = "az://container/empty-source.json";
        let empty_destination = "az://container/empty-destination.json";
        adapter.write_text(empty_source, "").await.unwrap();
        adapter
            .rename_text(empty_source, empty_destination)
            .await
            .unwrap();
        assert_eq!(adapter.read_text(empty_destination).await.unwrap(), "");
        assert!(!adapter.exists(empty_source).await.unwrap());
        assert_eq!(
            probe
                .multipart_creates
                .load(std::sync::atomic::Ordering::Relaxed),
            1,
            "zero-byte rename must use one atomic empty PUT, not multipart"
        );
    }

    #[tokio::test]
    async fn azure_rename_requires_head_etag_before_writing() {
        let (adapter, probe) = azure_rename_fault_adapter(AzureRenameFault::MissingHeadEtag);
        let source = "az://container/source.json";
        let destination = "az://container/destination.json";
        adapter.write_text(source, "payload").await.unwrap();

        let error = adapter.rename_text(source, destination).await.unwrap_err();

        assert!(error.to_string().contains("omitted the required ETag"));
        assert!(adapter.exists(source).await.unwrap());
        assert!(!adapter.exists(destination).await.unwrap());
        assert!(probe.ranges.lock().unwrap().is_empty());
        assert_eq!(
            probe
                .multipart_creates
                .load(std::sync::atomic::Ordering::Relaxed),
            0
        );
    }

    #[tokio::test]
    async fn azure_rename_aborts_when_source_changes_between_ranges() {
        let (adapter, probe) =
            azure_rename_fault_adapter(AzureRenameFault::ChangeSourceBeforeSecondRange);
        let source = "az://container/source.json";
        let destination = "az://container/destination.json";
        let payload = "x".repeat(usize::try_from(AZURE_RENAME_PART_BYTES + 17).unwrap());
        adapter.write_text(source, &payload).await.unwrap();

        let error = adapter.rename_text(source, destination).await.unwrap_err();

        assert!(error.to_string().contains("rename_read"));
        assert_eq!(
            adapter.read_text(source).await.unwrap().as_bytes()[0],
            b'z',
            "the concurrent source replacement must survive the failed rename"
        );
        assert!(!adapter.exists(destination).await.unwrap());
        assert_eq!(probe.ranges.lock().unwrap().len(), 2);
        assert_eq!(probe.aborts.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert_eq!(
            probe.completes.load(std::sync::atomic::Ordering::Relaxed),
            0
        );
    }

    #[tokio::test]
    async fn azure_rename_aborts_part_and_complete_failures_before_delete() {
        for fault in [
            AzureRenameFault::FailPart(1),
            AzureRenameFault::FailComplete,
        ] {
            let (adapter, probe) = azure_rename_fault_adapter(fault);
            let source = "az://container/source.json";
            let destination = "az://container/destination.json";
            let payload = "x".repeat(usize::try_from(AZURE_RENAME_PART_BYTES + 17).unwrap());
            adapter.write_text(source, &payload).await.unwrap();

            let error = adapter.rename_text(source, destination).await.unwrap_err();

            assert!(error.to_string().contains("rename_write"));
            assert!(adapter.exists(source).await.unwrap());
            assert!(
                !adapter.exists(destination).await.unwrap(),
                "the injected {fault:?} failure happens before the fake upload publishes"
            );
            assert_eq!(probe.aborts.load(std::sync::atomic::Ordering::Relaxed), 1);
            assert_eq!(
                probe.completes.load(std::sync::atomic::Ordering::Relaxed),
                usize::from(fault == AzureRenameFault::FailComplete)
            );
        }
    }

    #[test]
    fn storage_backend_selection_is_scheme_aware() {
        assert_eq!(
            storage_kind_for_uri("/tmp/graph").unwrap(),
            StorageKind::Local
        );
        assert_eq!(
            storage_kind_for_uri("file:///tmp/graph").unwrap(),
            StorageKind::Local
        );
        assert_eq!(
            storage_kind_for_uri(r"C:\omnigraph\graph").unwrap(),
            StorageKind::Local
        );
        assert_eq!(
            storage_kind_for_uri("s3://omnigraph-preview/graph").unwrap(),
            StorageKind::S3
        );
        assert_eq!(
            storage_kind_for_uri("az://omnigraph/graph").unwrap(),
            StorageKind::Azure
        );
        let error = storage_kind_for_uri("https://example.com/graph")
            .expect_err("unknown schemes must never fall through to local storage");
        assert!(error.to_string().contains("unsupported storage URI scheme"));
    }

    #[test]
    fn storage_uri_diagnostics_redact_credentials() {
        let query_secret = "TOPSECRET-QUERY";
        let query_error = normalize_root_uri(&format!(
            "az://container/path?sv=2026-01-01&sig={query_secret}"
        ))
        .unwrap_err()
        .to_string();
        assert!(!query_error.contains(query_secret));
        assert!(query_error.contains("az://container/path"));
        assert!(query_error.contains("query redacted"));

        let password_secret = "TOPSECRET-PASSWORD";
        let userinfo_error =
            normalize_root_uri(&format!("az://operator:{password_secret}@container/path"))
                .unwrap_err()
                .to_string();
        assert!(!userinfo_error.contains(password_secret));
        assert!(userinfo_error.contains("az://container/path"));
        assert!(userinfo_error.contains("userinfo redacted"));

        let https_secret = "TOPSECRET-HTTPS-SAS";
        let unsupported_error = storage_kind_for_uri(&format!(
            "https://account.blob.core.windows.net/container?sig={https_secret}"
        ))
        .unwrap_err()
        .to_string();
        assert!(!unsupported_error.contains(https_secret));
        assert!(unsupported_error.contains("https://account.blob.core.windows.net/container"));

        let malformed_secret = "TOPSECRET-MALFORMED-SAS";
        let malformed_error = normalize_root_uri(&format!("az://[invalid?sig={malformed_secret}"))
            .unwrap_err()
            .to_string();
        assert!(!malformed_error.contains(malformed_secret));
        assert!(malformed_error.contains("az://<invalid or redacted>"));
    }

    #[test]
    fn normalize_root_uri_preserves_local_s3_and_azure_shapes() {
        assert_eq!(
            normalize_root_uri("/tmp/omnigraph/").unwrap(),
            "/tmp/omnigraph"
        );
        assert_eq!(
            normalize_root_uri("file:///tmp/omnigraph/").unwrap(),
            "/tmp/omnigraph"
        );
        assert_eq!(
            normalize_root_uri("s3://bucket/prefix/").unwrap(),
            "s3://bucket/prefix"
        );
        assert_eq!(
            normalize_root_uri("az://container/prefix%20with%20space/").unwrap(),
            "az://container/prefix%20with%20space"
        );
        assert!(normalize_root_uri("custom://root/path").is_err());
    }

    #[test]
    fn write_queue_identity_keeps_remote_and_custom_schemes_opaque() {
        for root in [
            "s3://bucket/prefix",
            "memory://write-queue/custom",
            "custom+transport:opaque-root",
        ] {
            assert_eq!(write_queue_root_identity(root).unwrap(), root);
        }
    }

    /// A local identity, which a captured binding executes at, is itself a
    /// normalized root, and `file://` before it, the cluster's spelling of a
    /// local root, names the same directory. The space stands in for a Windows
    /// profile directory such as `C:\Users\Jane Doe`. On Windows the identity
    /// once kept the `\\?\` prefix `canonicalize` answers with, so its
    /// `file://` form did not read back and a branch path joined onto it
    /// could not be created.
    #[test]
    fn local_identity_reads_back_through_its_file_uri_issue_1538() {
        let parent = tempfile::tempdir().unwrap();
        let root = parent.path().join("graph root");
        std::fs::create_dir(&root).unwrap();
        let identity = write_queue_root_identity(root.to_str().unwrap()).unwrap();
        assert_eq!(
            CapturedStorageBinding::capture(root.to_str().unwrap(), &StorageDestination::Local)
                .unwrap()
                .uri(),
            identity
        );
        assert_eq!(normalize_root_uri(&identity).unwrap(), identity);
        assert_eq!(
            normalize_root_uri(&format!("file://{identity}")).unwrap(),
            identity
        );
        assert_eq!(write_queue_root_identity(&identity).unwrap(), identity);
        assert_eq!(
            std::fs::canonicalize(&identity).unwrap(),
            std::fs::canonicalize(&root).unwrap()
        );
        let branch = join_uri(&identity, "nodes/person/tree/feature");
        assert_eq!(write_queue_root_identity(&branch).unwrap(), branch);
        std::fs::create_dir_all(&branch).unwrap();
        assert_eq!(write_queue_root_identity(&branch).unwrap(), branch);
    }

    /// A `?` in a local root is refused before any write: Lance cuts a
    /// location at it and would write a branch outside the root. A `file:`
    /// URI's query or fragment would be dropped from the path it names, so it
    /// is refused too. `#` and `%` stay usable in a graph root; a cluster
    /// root refuses them by passing them as delimiters.
    #[test]
    fn local_roots_holding_a_question_mark_are_refused_issue_1538() {
        let data = if cfg!(windows) { "C:/data" } else { "/data" };
        let file = |path: &str| format!("file:///{}/{path}", data.trim_start_matches('/'));
        for refused in [
            format!("{data}/q?x/graph"),
            file("q%3Fx/graph"),
            file("q?x/graph"),
            file("h#x/graph"),
        ] {
            let error = normalize_root_uri(&refused).unwrap_err().to_string();
            assert!(
                error.contains("path without ?, # or %"),
                "{refused}: {error}"
            );
            assert!(write_queue_root_identity(&refused).is_err(), "{refused}");
        }
        for accepted in [
            format!("{data}/h#x/graph"),
            format!("{data}/p%x/graph"),
            file("h%23x/graph"),
        ] {
            assert!(normalize_root_uri(&accepted).is_ok(), "{accepted}");
        }
        for (root, delimiter) in [("/data/h#x", '#'), ("/data/p%x", '%'), ("/data/q?x", '?')] {
            let error = refuse_local_root_delimiters(root, &['?', '#', '%'])
                .unwrap_err()
                .to_string();
            assert!(error.contains(&format!("holds '{delimiter}'")), "{error}");
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_paths_drop_the_verbatim_prefix_only_for_a_plain_equivalent_issue_1538() {
        for (path, spelled) in [
            (r"C:\Jane Doe\graph", "C:/Jane Doe/graph"),
            (r"C:\Jane Doe\graph\", "C:/Jane Doe/graph"),
            (r"C:\Jane Doe\graph/tree/a", "C:/Jane Doe/graph/tree/a"),
            (r"\\?\C:\Jane Doe\graph", "C:/Jane Doe/graph"),
            (r"\\server\share\Jane Doe", "//server/share/Jane Doe"),
            (r"\\?\UNC\server\share\Jane Doe", "//server/share/Jane Doe"),
            (r"C:\", "C:/"),
            (r"\\?\C:\", "C:/"),
        ] {
            assert_eq!(normalize_local_path(Path::new(path)), spelled, "{path}");
        }
        // Only the verbatim form names these: a reserved device name, a name
        // ending in a dot, a volume GUID path and a path over 260 characters.
        let long = format!(r"\\?\C:\{}\{}", "a".repeat(150), "b".repeat(150));
        for verbatim in [
            r"\\?\C:\Jane Doe\CON",
            r"\\?\C:\Jane Doe\graph.",
            r"\\?\Volume{0b1c2d3e-0000-0000-0000-100000000000}\graph",
            long.as_str(),
        ] {
            let spelled = normalize_local_path(Path::new(verbatim));
            assert_eq!(spelled, verbatim);
            let error = refuse_local_root_delimiters(&spelled, &['?'])
                .unwrap_err()
                .to_string();
            assert!(error.contains("has no plain Windows path"), "{error}");
        }
        assert!(normalize_root_uri(&long).is_err());
        for (uri, spelled) in [
            ("file:///C:/Jane%20Doe/graph/", "C:/Jane Doe/graph"),
            // A cluster's local root, `file://` before the spelling.
            ("file://C:/Jane Doe/graph", "C:/Jane Doe/graph"),
            (r"\\?\C:\Jane Doe\graph", "C:/Jane Doe/graph"),
            (r"C:\Jane Doe\graph", "C:/Jane Doe/graph"),
        ] {
            assert_eq!(normalize_root_uri(uri).unwrap(), spelled, "{uri}");
        }
    }

    #[test]
    fn join_uri_handles_local_file_s3_and_azure_roots() {
        assert_eq!(
            join_uri("/tmp/omnigraph", "_schema.pg"),
            "/tmp/omnigraph/_schema.pg"
        );
        assert_eq!(
            join_uri("file:///tmp/omnigraph", "_schema.pg"),
            "/tmp/omnigraph/_schema.pg"
        );
        assert_eq!(
            join_uri("s3://bucket/prefix", "_schema.pg"),
            "s3://bucket/prefix/_schema.pg"
        );
        assert_eq!(
            join_uri("az://container/prefix", "_schema.pg"),
            "az://container/prefix/_schema.pg"
        );
        assert_eq!(
            join_uri("custom://opaque/root", "_schema.pg"),
            "custom://opaque/root/_schema.pg",
            "an unsupported scheme may remain opaque during joining but must never become a local path"
        );
    }

    /// An adapter over a simulated GCS bucket, whose ETag is not its CAS
    /// token and which refuses a replace conditioned on the ETag, so an
    /// adapter that conditions on the ETag cannot pass the contract.
    fn gcs_generation_adapter() -> ObjectStorageAdapter {
        ObjectStorageAdapter {
            store: simulated_bucket::SimulatedBucket::new(simulated_bucket::Provider::Gcs),
            scope: None,
            codec: UriCodec::Gcs {
                bucket: "bucket".to_string(),
            },
            supports_conditional_update: true,
            omit_read_etag: false,
            omit_write_etag: false,
            read_through: None,
        }
    }

    #[tokio::test]
    async fn gcs_conditions_on_the_object_generation_not_the_etag_issue_1461() {
        let adapter = gcs_generation_adapter();
        contract_suite(&adapter, "gs://bucket/root").await;

        let state = "gs://bucket/root/state.json";
        adapter.write_text(state, "s1").await.unwrap();
        let (_, v1) = adapter.read_text_versioned(state).await.unwrap();
        assert!(
            !v1.contains("gcs-etag"),
            "the token is the generation, not the ETag: {v1}"
        );
        let v2 = adapter
            .write_text_if_match(state, "s2", &v1)
            .await
            .unwrap()
            .expect("the current generation must win");
        assert!(
            !v2.contains("gcs-etag"),
            "a write returns the new generation: {v2}"
        );
        assert_eq!(adapter.read_text_versioned(state).await.unwrap().1, v2);
        assert!(
            adapter
                .write_text_if_match(state, "s3", &v1)
                .await
                .unwrap()
                .is_none(),
            "a stale generation must lose"
        );
        assert_eq!(adapter.read_text(state).await.unwrap(), "s2");

        // A scoped owner's requests and reads account by the same token.
        let scope = StorageIoScope::new();
        let scoped = gcs_generation_adapter().with_scope(scope.clone());
        contract_suite(&scoped, "gs://bucket/scoped").await;
        assert_eq!(scope.unsettled_keys(), 0);
    }

    #[tokio::test]
    async fn gcs_missing_generation_fails_closed() {
        let mut adapter = gcs_generation_adapter();
        let state = "gs://bucket/root/state.json";
        adapter.write_text(state, "s1").await.unwrap();
        adapter.omit_read_etag = true;
        let error = adapter.read_text_versioned(state).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("omitted the required object generation"),
            "{error}"
        );
    }

    #[test]
    fn parse_gcs_uri_is_strict_and_canonical() {
        let location = parse_gcs_uri("gs://knowledge-bucket/projects/p1/graph.omni/").unwrap();
        assert_eq!(location.bucket, "knowledge-bucket");
        assert_eq!(location.key, "projects/p1/graph.omni");
        assert_eq!(
            location.canonical_uri,
            "gs://knowledge-bucket/projects/p1/graph.omni"
        );
        assert_eq!(
            parse_gcs_uri("gs://bucket").unwrap().canonical_uri,
            "gs://bucket"
        );
        assert_eq!(
            parse_gcs_uri("gs://bucket/").unwrap().canonical_uri,
            "gs://bucket"
        );
        assert_eq!(
            parse_gcs_uri("gs://my.dotted_bucket-1/a").unwrap().bucket,
            "my.dotted_bucket-1"
        );
        for refused in [
            "gs:///prefix",
            "gs://ab/prefix",
            "gs://Bucket/prefix",
            "gs://user@bucket/prefix",
            "gs://bucket:443/prefix",
            "gs://-bucket/prefix",
            "gs://bucket./prefix",
            "gs://bucket..name/prefix",
            "gs://goog-bucket/prefix",
            "gs://my-google-bucket/prefix",
            "gs://192.168.5.4/prefix",
            "gs://bucket/prefix?token=secret",
            "gs://bucket/prefix#fragment",
            "gs://bucket/a//b",
            "gs://bucket/a/./b",
            "gs://bucket/a/../b",
            "gs://bucket/a%2Fb",
            "gs://bucket/a\\b",
            "gs://bucket/a\nb",
            "s3://bucket/prefix",
        ] {
            let error = parse_gcs_uri(refused).expect_err(refused);
            assert_eq!(
                error.failure_kind(),
                StorageFailureKind::Configuration,
                "{refused}: {error}"
            );
            assert!(!error.to_string().contains("secret"), "{error}");
        }
    }

    #[test]
    fn gcs_roots_classify_normalize_and_join_as_object_store_roots() {
        assert_eq!(
            storage_kind_for_uri("gs://bucket/graph").unwrap(),
            StorageKind::Gcs
        );
        assert_eq!(
            normalize_root_uri("gs://bucket/graph/").unwrap(),
            "gs://bucket/graph"
        );
        assert!(normalize_root_uri("gs://bucket/a//b").is_err());
        assert_eq!(
            join_uri("gs://bucket/graph", "/__manifest"),
            "gs://bucket/graph/__manifest"
        );
        assert_eq!(
            write_queue_root_identity("gs://bucket/graph").unwrap(),
            "gs://bucket/graph"
        );
        let adapter = gcs_generation_adapter();
        assert!(adapter.object_path("gs://bucket/graph/a.json").is_ok());
        assert!(adapter.object_path("gs://other/graph/a.json").is_err());
        assert!(adapter.object_path("gs://bucket").is_err());
        assert!(adapter.object_path("s3://bucket/graph/a.json").is_err());
        assert_eq!(adapter.request_client(), RequestClient::Repeating);
    }

    #[tokio::test]
    async fn gcs_roots_refuse_read_through_and_captured_bindings() {
        let error =
            ObjectStorageAdapter::durable_read_through("gs://bucket/base", "gs://bucket/root")
                .await
                .unwrap_err();
        assert_eq!(error.failure_kind(), StorageFailureKind::Configuration);
        let error =
            CapturedStorageBinding::capture("gs://bucket/graph", &StorageDestination::Local)
                .unwrap_err();
        assert!(error.to_string().contains("gs://"), "{error}");
    }

    /// The bucket name for the Google Cloud Storage contract, or `None` to
    /// skip. Credentials come from the application-default chain.
    fn gcs_test_root(suite: &str) -> Option<String> {
        let bucket = env::var("OMNIGRAPH_GCS_TEST_BUCKET").ok()?;
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        Some(format!(
            "gs://{bucket}/omnigraph-storage-{suite}-{}-{nonce}",
            std::process::id()
        ))
    }

    /// The conditional half of the contract against a bucket: it touches
    /// single objects only (PUT, GET, DELETE), so it is the part a store must
    /// prove before anything above it can rely on CAS.
    #[tokio::test]
    async fn conditional_contract_gcs_when_configured() {
        let Some(root) = gcs_test_root("conditional") else {
            eprintln!("skipping GCS conditional contract: OMNIGRAPH_GCS_TEST_BUCKET is not set");
            return;
        };
        let adapter = Arc::new(ObjectStorageAdapter::gcs_from_root_uri(&root).unwrap());
        let scoped = Arc::new(
            ObjectStorageAdapter::gcs_from_root_uri_scoped(&root, StorageIoScope::new()).unwrap(),
        );
        for (name, adapter) in [("unscoped", &adapter), ("scoped", &scoped)] {
            // Create-if-absent: one of eight concurrent claimants wins and its
            // payload is the one stored.
            let claim = format!("{root}/{name}/claim.json");
            let claimants = (0..8).map(|index| {
                let adapter = Arc::clone(adapter);
                let claim = claim.clone();
                tokio::spawn(async move {
                    let payload = format!("claimant-{index}");
                    let won = adapter.write_text_if_absent(&claim, &payload).await;
                    won.map(|won| (won, payload))
                })
            });
            // A failure reports once: each task returns its error and the
            // test unwraps after joining.
            let outcomes = futures::future::join_all(claimants)
                .await
                .into_iter()
                .map(|joined| joined.unwrap())
                .collect::<Result<Vec<_>>>()
                .unwrap();
            let winners: Vec<_> = outcomes.into_iter().filter(|(won, _)| *won).collect();
            assert_eq!(winners.len(), 1, "{name}: exactly one claimant wins");
            assert_eq!(adapter.read_text(&claim).await.unwrap(), winners[0].1);

            // Replace-if-match: the current generation wins once; a stale one
            // and a racing copy of the same one lose without overwriting.
            let state = format!("{root}/{name}/state.json");
            adapter.write_text(&state, "s1").await.unwrap();
            let (text, v1) = adapter.read_text_versioned(&state).await.unwrap();
            assert_eq!(text, "s1");
            assert_eq!(
                adapter
                    .read_text_versioned_if_exists_bounded(&state, 2)
                    .await
                    .unwrap(),
                Some(("s1".to_string(), v1.clone()))
            );
            let racers = (0..4).map(|index| {
                let adapter = Arc::clone(adapter);
                let state = state.clone();
                let v1 = v1.clone();
                tokio::spawn(async move {
                    let payload = format!("racer-{index}");
                    let won = adapter.write_text_if_match(&state, &payload, &v1).await;
                    won.map(|won| (won, payload))
                })
            });
            let outcomes = futures::future::join_all(racers)
                .await
                .into_iter()
                .map(|joined| joined.unwrap())
                .collect::<Result<Vec<_>>>()
                .unwrap();
            let winners: Vec<_> = outcomes
                .into_iter()
                .filter_map(|(won, payload)| won.map(|token| (token, payload)))
                .collect();
            assert_eq!(winners.len(), 1, "{name}: exactly one if-match wins");
            let (v2, payload) = &winners[0];
            assert_ne!(v2, &v1);
            assert_eq!(
                adapter.read_text_versioned(&state).await.unwrap(),
                (payload.clone(), v2.clone())
            );
            assert!(
                adapter
                    .write_text_if_match(&state, "stale", &v1)
                    .await
                    .unwrap()
                    .is_none(),
                "{name}: a stale generation loses"
            );
            let v3 = adapter
                .write_text_if_match(&state, "s3", v2)
                .await
                .unwrap()
                .expect("the current generation wins");
            assert_eq!(adapter.read_text(&state).await.unwrap(), "s3");
            assert_ne!(&v3, v2);
            let missing = format!("{root}/{name}/missing.json");
            assert!(
                adapter
                    .write_text_if_match(&missing, "x", &v3)
                    .await
                    .unwrap()
                    .is_none(),
                "{name}: an if-match cannot create"
            );
            assert_eq!(adapter.read_text_if_exists(&missing).await.unwrap(), None);
            for key in [&claim, &state] {
                adapter.delete(key).await.unwrap();
            }
        }
    }

    /// The whole shared contract against a bucket, listing and prefix
    /// deletion included.
    #[tokio::test]
    async fn contract_suite_gcs_when_configured() {
        let Some(root) = gcs_test_root("contract") else {
            eprintln!("skipping GCS storage contract: OMNIGRAPH_GCS_TEST_BUCKET is not set");
            return;
        };
        let adapter = ObjectStorageAdapter::gcs_from_root_uri(&root).unwrap();
        contract_suite(&adapter, &root).await;
        adapter.delete_prefix(&root).await.unwrap();
    }

    #[test]
    fn parse_s3_uri_splits_bucket_and_key() {
        let location = parse_s3_uri("s3://bucket/graph/_schema.pg").unwrap();
        assert_eq!(location.bucket, "bucket");
        assert_eq!(location.key, "graph/_schema.pg");
    }

    /// GQT cannot name its store's root, and only an `s3://` path has this key.
    #[test]
    fn s3_key_keeps_a_caret_as_written() {
        for (uri, key) in [
            ("s3://bucket/a^b/x", "a^b/x"),
            ("s3://bucket/y^z~^", "y^z~^"),
        ] {
            assert_eq!(parse_s3_uri(uri).unwrap().key, key, "{uri}");
        }
        // Lance decodes `%5E` to a caret, so the escape spelling names a
        // second key for one path, and a dot segment is a second spelling of
        // one key; both are refused (#1527).
        for uri in [
            "s3://bucket/a%5Eb^c",
            "s3://bucket/a%5eb^c",
            "s3://bucket/x^/../y^z~^",
        ] {
            let text = parse_s3_uri(uri).expect_err("no one key").to_string();
            assert!(text.contains("must name one object key"), "{uri}: {text}");
        }
    }

    /// A `url` release that spells one more character differently would move
    /// an object under such a path; this test fails first. A character the
    /// URL escapes is refused, since Lance stores it decoded (#1527); every
    /// other printable character is a key as written.
    #[test]
    fn s3_key_spelling_is_fixed_for_printable_ascii() {
        for byte in b' '..=b'~' {
            let character = char::from(byte);
            if matches!(character, '/' | '?' | '#') {
                continue;
            }
            let uri = format!("s3://bucket/a{character}b");
            if matches!(character, ' ' | '"' | '<' | '>' | '`' | '{' | '}') {
                let text = parse_s3_uri(&uri).expect_err("no one key").to_string();
                assert!(
                    text.contains("must name one object key"),
                    "{character:?}: {text}"
                );
            } else {
                assert_eq!(
                    parse_s3_uri(&uri).unwrap().key,
                    format!("a{character}b"),
                    "{character:?}"
                );
            }
        }
    }

    /// #1527 (second review): the URL parser strips a space or control
    /// character only at the end of a string, so `s3://bucket/graph ` names
    /// `graph` alone and two keys below it (`graph%20/x`, `graph /x`): the
    /// objects an earlier release wrote there are split. Every route refuses
    /// it as a split below the root and names no replacement.
    #[tokio::test]
    async fn s3_root_that_splits_below_itself_is_refused_with_no_replacement_issue_1527() {
        for (uri, adapter, lance) in [
            ("s3://bucket/graph ", "graph%20/child", "graph /child"),
            ("s3://bucket/graph  ", "graph%20%20/child", "graph  /child"),
            (
                "s3://bucket/a/graph \t",
                "a/graph%20/child",
                "a/graph /child",
            ),
        ] {
            let mut texts = vec![
                parse_s3_uri(uri).expect_err("adapter key").to_string(),
                s3_object_key(uri).expect_err("one key").to_string(),
                normalize_root_uri(uri).expect_err("root").to_string(),
                s3_root_key(uri).expect_err("root key").to_string(),
                ObjectStorageAdapter::s3_from_root_uri(uri)
                    .map(|_| ())
                    .expect_err("adapter")
                    .to_string(),
            ];
            texts.push(
                ObjectStorageAdapter::durable_read_through("s3://bucket/base", uri)
                    .await
                    .map(|_| ())
                    .expect_err("clone root")
                    .to_string(),
            );
            for text in texts {
                assert!(
                    text.contains(&format!(
                        "an object below it under the key '{adapter}' and Lance under '{lance}'"
                    )) && !text.contains("another spelling of"),
                    "{uri:?}: {text}"
                );
            }
        }
        // A control character at the end names no key below the root.
        let text = s3_object_key("s3://bucket/graph\u{1}")
            .expect_err("no key below")
            .to_string();
        assert!(
            text.contains("names no key") && !text.contains("another spelling of"),
            "{text}"
        );
    }

    /// #1527 (second review): a refusal names a replacement only when the
    /// replacement is itself one key in one spelling and names the keys the
    /// refused spelling named, at the root and below it, where an earlier
    /// release wrote its objects. Checked over every decoration of a few keys.
    #[test]
    fn s3_refusal_names_only_a_replacement_with_the_same_keys_issue_1527() {
        let mut uris = Vec::new();
        for key in ["graph", "a/b", "c^1/g", "x~[y]"] {
            for (before, after) in [
                ("", " "),
                ("", "  "),
                ("", "\t"),
                ("", "\n"),
                ("", " \t"),
                ("", "\t "),
                ("", "\u{1}"),
                ("", "/."),
                ("", "/x/.."),
                ("", "/%2e"),
                ("", "/z/%2e%2e"),
                ("x/../", ""),
                ("./", ""),
                ("%2e/", ""),
                ("a/%2e%2e/", ""),
                ("a/.%2E/", ""),
                ("\t", ""),
                ("x/../", " "),
                ("./", "/."),
            ] {
                uris.push(format!("s3://bucket/{before}{key}{after}"));
                uris.push(format!("s3://user:pw@bucket/{before}{key}{after}"));
                uris.push(format!("s3://bucket:9000/{before}{key}{after}"));
            }
        }
        let mut named = 0;
        for uri in &uris {
            let Err(error) = s3_object_key(uri) else {
                panic!("{uri:?} is not its key's one spelling, yet was accepted");
            };
            let text = error.to_string();
            let Some(rest) = text.split("another spelling of '").nth(1) else {
                continue;
            };
            let replacement = rest.split('\'').next().unwrap();
            named += 1;
            let trimmed = trim_trailing_slashes(uri);
            let (_, root) = s3_key_pair(uri, &trimmed, false)
                .unwrap_or_else(|e| panic!("{uri:?} named {replacement} with no root key: {e}"));
            let (old_adapter, below) = s3_key_pair(uri, &format!("{trimmed}/child"), true)
                .unwrap_or_else(|e| {
                    panic!("{uri:?} named {replacement} though it splits below: {e}")
                });
            assert_eq!(old_adapter, below.as_ref(), "{uri:?}");
            assert_eq!(
                s3_object_key(replacement).unwrap(),
                root.as_ref(),
                "{uri:?}"
            );
            assert_eq!(normalize_root_uri(replacement).unwrap(), replacement);
            assert_eq!(
                s3_object_key(&format!("{replacement}/child")).unwrap(),
                below.as_ref(),
                "{uri:?}"
            );
        }
        assert!(named > uris.len() / 3, "{named} of {}", uris.len());
    }

    /// #1527 (review): one key has one spelling. The URL parser resolves dot
    /// segments (escaped too), drops tabs and newlines, and ignores user
    /// information and a port, so each of these named the
    /// objects of `s3://bucket/cluster` under a second root identity. Every
    /// route refuses them, and the refusal names the one spelling.
    #[test]
    fn s3_uri_that_respells_a_key_is_refused_by_every_route_issue_1527() {
        for uri in [
            "s3://bucket/a/../cluster",
            "s3://bucket/a/%2e%2e/cluster",
            "s3://bucket/a/.%2E/cluster",
            "s3://bucket/./cluster",
            "s3://bucket/%2e/cluster",
            "s3://bucket/cluster/.",
            "s3://bucket/cluster/x/..",
            "s3://bucket/clu\tster",
            "s3://bucket/clu\nster",
            "s3://user:secret@bucket/cluster",
            "s3://bucket:9000/cluster",
        ] {
            for text in [
                parse_s3_uri(uri).expect_err("adapter key").to_string(),
                s3_object_key(uri).expect_err("one key").to_string(),
                normalize_root_uri(uri).expect_err("root").to_string(),
                s3_root_key(uri).expect_err("root key").to_string(),
                ObjectStorageAdapter::s3_from_root_uri(uri)
                    .map(|_| ())
                    .expect_err("adapter")
                    .to_string(),
            ] {
                assert!(
                    text.contains("must name one object key")
                        && text.contains("another spelling of 's3://bucket/cluster'")
                        && !text.contains("secret"),
                    "{uri:?}: {text}"
                );
            }
        }
        let text = s3_object_key("s3://bucket/a/%2e%2e/cluster")
            .unwrap_err()
            .to_string();
        assert!(
            text.contains("got 's3://bucket/a/%2e%2e/cluster'"),
            "{text}"
        );
        assert_eq!(s3_object_key("s3://bucket/cluster").unwrap(), "cluster");
        assert_eq!(s3_object_key("s3://bucket/cluster//").unwrap(), "cluster");
        assert_eq!(
            normalize_root_uri("s3://bucket/cluster/").unwrap(),
            "s3://bucket/cluster"
        );
    }

    /// #1527: every route derives one key for an `s3://` URI or refuses it.
    /// A spelling Lance decodes to another key (an escape such as `%41`, also a
    /// dot escaped inside a segment, a space, a non-ASCII letter, a brace) is
    /// refused as two keys by the adapter, by root
    /// normalization and by the clone open alike, so two roots that differ
    /// only in escaping are never two sets of keys.
    #[test]
    fn s3_uri_whose_lance_key_differs_is_refused_by_every_route_issue_1527() {
        for uri in [
            "s3://bucket/my data/root",
            "s3://bucket/my%20data/root",
            "s3://bucket/\u{e9}t\u{e9}/root",
            "s3://bucket/%C3%A9t%C3%A9/root",
            "s3://bucket/a%41b",
            "s3://bucket/{x}/root",
            "s3://bucket/50%25off",
            "s3://bucket/a%2eb",
            "s3://bucket/root?x",
            "s3://bucket/root#f",
        ] {
            for text in [
                parse_s3_uri(uri).expect_err("adapter key").to_string(),
                s3_object_key(uri).expect_err("one key").to_string(),
                normalize_root_uri(uri).expect_err("root").to_string(),
                s3_root_key(uri).expect_err("root key").to_string(),
                ObjectStorageAdapter::s3_from_root_uri(uri)
                    .map(|_| ())
                    .expect_err("adapter")
                    .to_string(),
            ] {
                // The upgrade guide keys its recovery on this: a refusal that
                // names two keys is a split; a query or fragment names none.
                let case = if uri.contains(['?', '#']) {
                    "names no key"
                } else {
                    "and Lance under"
                };
                assert!(
                    text.contains("must name one object key") && text.contains(case),
                    "{uri:?}: {text}"
                );
            }
        }
        // The spelling both routes agree on is accepted, unchanged.
        for (uri, key) in [
            ("s3://bucket/aAb", "aAb"),
            ("s3://bucket/a%zz", "a%zz"),
            ("s3://bucket/c^1/g", "c^1/g"),
            ("s3://bucket/my-data_1.x/root", "my-data_1.x/root"),
        ] {
            assert_eq!(s3_object_key(uri).unwrap(), key, "{uri:?}");
            assert_eq!(normalize_root_uri(uri).unwrap(), uri, "{uri:?}");
        }
    }

    #[test]
    fn canonical_azure_root_owns_identity_options_and_admission_location() {
        let config = AzureStorageConfig::new("companybrainprod")
            .with_endpoint("https://companybrainprod.blob.core.windows.net/")
            .with_client_id("00000000-0000-0000-0000-000000000001")
            .with_identity_endpoint("http://127.0.0.1:42342/msi/token");
        let root =
            CanonicalAzureRoot::from_config("az://omnigraph/clusters/company%20brain/", config)
                .unwrap();
        assert_eq!(
            root.canonical_uri(),
            "az://omnigraph/clusters/company%20brain"
        );
        assert_eq!(root.account_name(), "companybrainprod");
        assert_eq!(root.container(), "omnigraph");
        assert_eq!(root.prefix(), "clusters/company brain");
        assert!(!root.use_emulator());
        assert_eq!(
            root.client_id(),
            Some("00000000-0000-0000-0000-000000000001")
        );
        assert_eq!(
            root.identity_endpoint(),
            Some("http://127.0.0.1:42342/msi/token")
        );
        assert_eq!(root.root_digest_hex().len(), 64);
        assert_eq!(
            root.admission_blob_uri(),
            format!(
                "az://omnigraph/{AZURE_ADMISSION_PREFIX}/{}/writer.lock",
                root.root_digest_hex()
            )
        );
        assert_eq!(
            root.admission_blob_url().unwrap().as_str(),
            format!(
                "https://companybrainprod.blob.core.windows.net/omnigraph/{AZURE_ADMISSION_PREFIX}/{}/writer.lock",
                root.root_digest_hex()
            )
        );
        let options = root.lance_storage_options().unwrap();
        assert_eq!(
            options
                .get("azure_storage_account_name")
                .map(String::as_str),
            Some("companybrainprod")
        );
        assert_eq!(
            options.get("azure_storage_endpoint").map(String::as_str),
            Some("https://companybrainprod.blob.core.windows.net/")
        );
        assert_eq!(
            options.get("azure_storage_client_id").map(String::as_str),
            Some("00000000-0000-0000-0000-000000000001")
        );
        assert_eq!(
            options.get("azure_msi_endpoint").map(String::as_str),
            Some("http://127.0.0.1:42342/msi/token")
        );

        let same = CanonicalAzureRoot::from_config(
            "az://omnigraph/clusters/company%20brain",
            AzureStorageConfig::new("companybrainprod")
                .with_endpoint("https://companybrainprod.blob.core.windows.net"),
        )
        .unwrap();
        assert_eq!(same.root_digest_hex(), root.root_digest_hex());
        let other = CanonicalAzureRoot::from_config(
            "az://omnigraph/clusters/other",
            AzureStorageConfig::new("companybrainprod"),
        )
        .unwrap();
        assert_ne!(other.root_digest_hex(), root.root_digest_hex());
    }

    #[test]
    fn canonical_azure_root_builds_exact_azurite_url() {
        let root = CanonicalAzureRoot::from_config(
            "az://omnigraph/clusters/test",
            AzureStorageConfig::new("devstoreaccount1").with_emulator("http://127.0.0.1:10000/"),
        )
        .unwrap();
        assert_eq!(
            root.admission_blob_url().unwrap().as_str(),
            format!(
                "http://127.0.0.1:10000/devstoreaccount1/omnigraph/{AZURE_ADMISSION_PREFIX}/{}/writer.lock",
                root.root_digest_hex()
            )
        );
        let options = root.lance_storage_options().unwrap();
        assert_eq!(
            options
                .get("azure_storage_use_emulator")
                .map(String::as_str),
            Some("false")
        );
        assert_eq!(
            options.get("azure_storage_endpoint").map(String::as_str),
            Some("http://127.0.0.1:10000/devstoreaccount1")
        );
        assert_eq!(options.get("allow_http").map(String::as_str), Some("true"));
        assert_eq!(
            options.get("azure_storage_account_key").map(String::as_str),
            Some(DEFAULT_AZURITE_ACCOUNT_KEY)
        );
        ObjectStorageAdapter::azure_from_root(&root).unwrap();
    }

    #[test]
    fn canonical_azure_root_rejects_production_http_without_leaking_secrets() {
        let token = "TOPSECRET-BEARER-TOKEN";
        let endpoint_path_secret = "TOPSECRET-ENDPOINT-PATH";
        let error = CanonicalAzureRoot::from_config(
            "az://omnigraph/clusters/production",
            AzureStorageConfig::new("companybrainprod")
                .with_endpoint(format!("http://127.0.0.1/{endpoint_path_secret}"))
                .with_bearer_token(token),
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("HTTPS is required outside Azurite mode"));
        assert!(!error.contains(token));
        assert!(!error.contains(endpoint_path_secret));

        let endpoint_query_secret = "TOPSECRET-ENDPOINT-QUERY";
        let query_error = CanonicalAzureRoot::from_config(
            "az://omnigraph/clusters/production",
            AzureStorageConfig::new("companybrainprod")
                .with_endpoint(format!("http://127.0.0.1/?sig={endpoint_query_secret}"))
                .with_bearer_token(token),
        )
        .unwrap_err()
        .to_string();
        assert!(!query_error.contains(token));
        assert!(!query_error.contains(endpoint_query_secret));
    }

    #[test]
    fn canonical_azure_root_seals_default_endpoint_and_fabric_selection() {
        let mut config = AzureStorageConfig::new("companybrainprod");
        config.azure_options.insert(
            AzureConfigKey::Endpoint.as_ref().to_string(),
            "https://ambient.invalid".to_string(),
        );
        config.azure_options.insert(
            AzureConfigKey::UseFabricEndpoint.as_ref().to_string(),
            "true".to_string(),
        );

        let root =
            CanonicalAzureRoot::from_config("az://omnigraph/graphs/knowledge", config).unwrap();
        let options = root.lance_storage_options().unwrap();
        assert_eq!(
            options
                .get(AzureConfigKey::Endpoint.as_ref())
                .map(String::as_str),
            Some("https://companybrainprod.blob.core.windows.net/")
        );
        assert_eq!(
            options
                .get(AzureConfigKey::UseFabricEndpoint.as_ref())
                .map(String::as_str),
            Some("false")
        );
        ObjectStorageAdapter::azure_from_root(&root).unwrap();
    }

    #[test]
    fn azure_environment_aliases_are_normalized_or_rejected() {
        let mut values = BTreeMap::from([
            (
                "AZURE_STORAGE_ENDPOINT".to_string(),
                "https://one.example".to_string(),
            ),
            (
                "AZURE_ENDPOINT".to_string(),
                "https://one.example".to_string(),
            ),
        ]);
        let normalized = normalize_azure_environment(&values).unwrap();
        assert_eq!(
            normalized
                .get(AzureConfigKey::Endpoint.as_ref())
                .map(String::as_str),
            Some("https://one.example")
        );

        values.insert(
            "AZURE_ENDPOINT".to_string(),
            "https://secret-value-that-must-not-render.example".to_string(),
        );
        let message = normalize_azure_environment(&values)
            .unwrap_err()
            .to_string();
        assert!(message.contains("AZURE_STORAGE_ENDPOINT"));
        assert!(message.contains("AZURE_ENDPOINT"));
        assert!(!message.contains("secret-value-that-must-not-render"));

        let managed_identity_endpoint = "http://127.0.0.1:42342/msi/token";
        let (snapshot, normalized) = capture_azure_environment_values([
            (
                "AZURE_STORAGE_ACCOUNT_NAME".to_string(),
                "companybrainprod".to_string(),
            ),
            (
                "IDENTITY_ENDPOINT".to_string(),
                managed_identity_endpoint.to_string(),
            ),
            (
                "MSI_ENDPOINT".to_string(),
                managed_identity_endpoint.to_string(),
            ),
            (
                "IDENTITY_HEADER".to_string(),
                "identity-header-secret".to_string(),
            ),
        ])
        .unwrap();
        assert_eq!(
            normalized
                .get(AzureConfigKey::MsiEndpoint.as_ref())
                .map(String::as_str),
            Some(managed_identity_endpoint)
        );
        assert!(snapshot.values.contains_key("IDENTITY_ENDPOINT"));
        assert!(snapshot.values.contains_key("MSI_ENDPOINT"));

        let conflicting_identity_endpoint = "http://127.0.0.1:42343/msi/token";
        let message = capture_azure_environment_values([
            (
                "IDENTITY_ENDPOINT".to_string(),
                managed_identity_endpoint.to_string(),
            ),
            (
                "MSI_ENDPOINT".to_string(),
                conflicting_identity_endpoint.to_string(),
            ),
        ])
        .unwrap_err()
        .to_string();
        assert!(message.contains("IDENTITY_ENDPOINT"));
        assert!(message.contains("MSI_ENDPOINT"));
        assert!(!message.contains(managed_identity_endpoint));
        assert!(!message.contains(conflicting_identity_endpoint));

        let legacy_only_endpoint = "http://legacy-only.invalid/msi/token";
        let message = capture_azure_environment_values([(
            "MSI_ENDPOINT".to_string(),
            legacy_only_endpoint.to_string(),
        )])
        .unwrap_err()
        .to_string();
        assert!(message.contains("MSI_ENDPOINT"));
        assert!(!message.contains(legacy_only_endpoint));
    }

    #[test]
    fn production_azure_rejects_every_process_wide_http_allowance() {
        for key in [
            "AZURE_STORAGE_ALLOW_HTTP",
            "AZURE_STORAGE_USE_HTTP",
            "AWS_ALLOW_HTTP",
        ] {
            let environment = BTreeMap::from([(key.to_string(), "true".to_string())]);
            let (_, options) = capture_azure_environment_values(environment.clone()).unwrap();
            let error = validate_azure_http_policy(false, &environment, &options)
                .unwrap_err()
                .to_string();
            assert!(error.contains("production Azure storage forbids HTTP allowances"));
            assert!(error.contains(key));
        }

        let mut options = BTreeMap::new();
        options.insert("allow_http".to_string(), "true".to_string());
        assert!(validate_azure_http_policy(false, &BTreeMap::new(), &options).is_err());
        assert!(validate_azure_http_policy(true, &BTreeMap::new(), &options).is_ok());

        let mut config = AzureStorageConfig::new("companybrainprod");
        config
            .azure_options
            .insert("allow_http".to_string(), "true".to_string());
        assert!(
            CanonicalAzureRoot::from_config("az://omnigraph/clusters/production", config)
                .unwrap_err()
                .to_string()
                .contains("production Azure storage forbids HTTP allowances")
        );
    }

    #[test]
    fn azure_environment_rejects_lance_only_unprefixed_aliases() {
        let message = capture_azure_environment_values([
            (
                "AZURE_STORAGE_ACCOUNT_NAME".to_string(),
                "companybrainprod".to_string(),
            ),
            ("TOKEN".to_string(), "unrelated-ci-secret".to_string()),
            (
                "ENDPOINT".to_string(),
                "https://unrelated.example".to_string(),
            ),
        ])
        .unwrap_err()
        .to_string();
        assert!(message.contains("TOKEN"));
        assert!(message.contains("ENDPOINT"));
        assert!(!message.contains("unrelated-ci-secret"));
        assert!(!message.contains("unrelated.example"));
    }

    #[test]
    fn azure_environment_snapshot_detects_drift_without_leaking_values() {
        let (current, _) = capture_azure_environment().unwrap();
        let mut captured = current;
        let changed_key = "AZURE_FABRIC_SESSION_TOKEN";
        let changed_value = format!(
            "{}-secret-drift-value",
            captured
                .values
                .get(changed_key)
                .map(String::as_str)
                .unwrap_or("captured")
        );
        captured
            .values
            .insert(changed_key.to_string(), changed_value.clone());

        let message = captured.verify_unchanged().unwrap_err().to_string();
        assert!(message.contains(changed_key));
        assert!(!message.contains(&changed_value));
    }

    #[test]
    fn azure_config_root_and_credentials_redact_every_secret() {
        let secrets = [
            "shared-key-secret-value",
            "bearer-token-secret-value",
            "client-secret-value",
            "sas-secret-value",
            "fabric-session-secret-value",
            "identity-header-secret-value",
        ];
        let mut config = AzureStorageConfig::new("companybrainprod")
            .with_account_key(secrets[0])
            .with_bearer_token(secrets[1])
            .with_identity_header(secrets[5]);
        config.azure_options.insert(
            AzureConfigKey::ClientSecret.as_ref().to_string(),
            secrets[2].to_string(),
        );
        config.azure_options.insert(
            AzureConfigKey::SasKey.as_ref().to_string(),
            secrets[3].to_string(),
        );
        config.azure_options.insert(
            AzureConfigKey::FabricSessionToken.as_ref().to_string(),
            secrets[4].to_string(),
        );

        let config_debug = format!("{config:?}");
        let unvalidated_config_debug = format!(
            "{:?}",
            AzureStorageConfig::new("companybrainprod")
                .with_endpoint("https://example.invalid/?sig=config-debug-secret")
                .with_identity_endpoint("http://127.0.0.1/msi/token?secret=identity-debug-secret",)
        );
        let root =
            CanonicalAzureRoot::from_config("az://omnigraph/graphs/knowledge", config).unwrap();
        let root_debug = format!("{root:?}");
        let credential_debug = format!("{:?}", root.admission_credential().unwrap());
        for secret in secrets {
            assert!(!config_debug.contains(secret));
            assert!(!root_debug.contains(secret));
            assert!(!credential_debug.contains(secret));
        }
        assert!(!unvalidated_config_debug.contains("config-debug-secret"));
        assert!(!unvalidated_config_debug.contains("identity-debug-secret"));

        // The hidden handoff must carry the exact captured credential set to
        // Lance; callers pass this directly into its redacted accessor.
        let lance_options = root.lance_storage_options().unwrap();
        assert_eq!(
            lance_options
                .get(AzureConfigKey::AccessKey.as_ref())
                .map(String::as_str),
            Some(secrets[0])
        );
        assert_eq!(
            lance_options
                .get(AzureConfigKey::Token.as_ref())
                .map(String::as_str),
            Some(secrets[1])
        );

        let malformed = CanonicalAzureRoot::from_config(
            "az://omnigraph/graphs/knowledge",
            AzureStorageConfig::new("companybrainprod")
                .with_endpoint("https://example.invalid/?sig=endpoint-secret-value"),
        )
        .unwrap_err()
        .to_string();
        assert!(!malformed.contains("endpoint-secret-value"));
    }

    #[test]
    fn azure_uri_parser_rejects_aliases_and_unsafe_paths() {
        for uri in [
            "az://",
            "az://ab/path",
            "az://Uppercase/path",
            "az://container@account/path",
            "az://container:443/path",
            "az://container/path?sig=secret",
            "az://container/path#fragment",
            "az://container/a//b",
            "az://container/a/./b",
            "az://container/a/../b",
            "az://container/%2e",
            "az://container/%2E%2E",
            "az://container/a%2Fb",
            "az://container/a%5Cb",
            "az://container/a\\b",
            "az://container/%00",
        ] {
            assert!(
                parse_azure_uri(uri).is_err(),
                "unsafe or aliased Azure URI unexpectedly accepted: {uri}"
            );
        }
    }

    #[test]
    fn azure_codec_refuses_cross_container_and_empty_object_access() {
        let adapter = ObjectStorageAdapter {
            store: Arc::new(InMemory::new()),
            scope: None,
            codec: UriCodec::Azure {
                container: "container-one".to_string(),
            },
            supports_conditional_update: true,
            omit_read_etag: false,
            omit_write_etag: false,
            read_through: None,
        };
        assert!(
            adapter
                .object_path("az://container-two/path.json")
                .unwrap_err()
                .to_string()
                .contains("container mismatch")
        );
        assert!(adapter.object_path("az://container-one").is_err());
        assert_eq!(
            adapter
                .object_path("az://container-one/a%20b.json")
                .unwrap()
                .as_ref(),
            "a b.json"
        );
    }

    #[tokio::test]
    async fn remote_conditional_updates_require_backend_etags() {
        for action in ["read", "write_if_match"] {
            let error = required_remote_etag(action, "az://container/state.json", None)
                .expect_err("a remote content hash must never replace a missing ETag");
            assert!(error.to_string().contains("omitted the required ETag"));
        }
        assert_eq!(
            required_remote_etag(
                "read",
                "az://container/state.json",
                Some("etag-1".to_string())
            )
            .unwrap(),
            "etag-1"
        );

        let uri = "remote-etag/state.json";
        let mut missing_read = ObjectStorageAdapter::in_memory();
        missing_read.write_text(uri, "v1").await.unwrap();
        missing_read.omit_read_etag = true;
        let error = missing_read
            .read_text_versioned(uri)
            .await
            .expect_err("a remote versioned read without an ETag must fail closed");
        assert!(error.to_string().contains("omitted the required ETag"));
        let error = missing_read
            .read_text_versioned_if_exists_bounded(uri, 2)
            .await
            .expect_err("a bounded remote read must require its own ETag");
        assert!(error.to_string().contains("omitted the required ETag"));

        let mut missing_write = ObjectStorageAdapter::in_memory();
        missing_write.write_text(uri, "v1").await.unwrap();
        let (_, version) = missing_write.read_text_versioned(uri).await.unwrap();
        missing_write.omit_write_etag = true;
        let error = missing_write
            .write_text_if_match(uri, "v2", &version)
            .await
            .expect_err("a successful remote CAS without its new ETag must fail closed");
        assert!(error.to_string().contains("omitted the required ETag"));
        assert_eq!(
            missing_write.read_text(uri).await.unwrap(),
            "v2",
            "the error is post-effect ambiguity, never a claim that the write was absent"
        );
    }

    #[tokio::test]
    async fn bounded_versioned_read_keeps_the_fetched_generation() {
        let (adapter, probe) = azure_rename_fault_adapter(AzureRenameFault::ChangeSourceAfterGet);
        let uri = "az://container/state.json";
        adapter.write_text(uri, "v1").await.unwrap();
        let (text, token) = adapter
            .read_text_versioned_if_exists_bounded(uri, 2)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(text, "v1");
        assert_eq!(
            probe
                .get_requests
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        assert_eq!(
            probe
                .head_requests
                .load(std::sync::atomic::Ordering::Relaxed),
            0
        );
        assert_eq!(adapter.read_text(uri).await.unwrap(), "new");
        assert!(
            adapter
                .write_text_if_match(uri, "bad", &token)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(adapter.read_text(uri).await.unwrap(), "new");
    }

    /// A caller answering its own client by the failure's class (the served
    /// cluster's control-object reads) gets it from the error, never from its
    /// text: bytes that are not UTF-8 and an object over the bound fail the
    /// same way on every read, while an I/O error with no typed kind is
    /// `Unknown`.
    #[tokio::test]
    async fn a_failed_bounded_versioned_read_carries_its_failure_kind_issue_1356() {
        let dir = tempfile::tempdir().unwrap();
        let adapter = ObjectStorageAdapter::local();
        let path = |name: &str| dir.path().join(name).to_str().unwrap().to_owned();

        std::fs::write(dir.path().join("bytes.json"), [0xff, 0xfe, 0xfd]).unwrap();
        let not_text = adapter
            .read_text_versioned_if_exists_bounded(&path("bytes.json"), 16)
            .await
            .expect_err("bytes that are not UTF-8 are not text");
        assert_eq!(not_text.failure_kind(), StorageFailureKind::Permanent);

        std::fs::write(dir.path().join("large.json"), "0123456789").unwrap();
        let over_bound = adapter
            .read_text_versioned_if_exists_bounded(&path("large.json"), 4)
            .await
            .expect_err("an object over the bound is refused");
        assert!(matches!(over_bound, StorageError::ResourceLimit { .. }));
        assert_eq!(over_bound.failure_kind(), StorageFailureKind::Configuration);

        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(dir.path().join("loop.json"), dir.path().join("loop.json"))
                .unwrap();
            let untyped = adapter
                .read_text_versioned_if_exists_bounded(&path("loop.json"), 16)
                .await
                .expect_err("a self-symlink cannot be read");
            assert_eq!(untyped.failure_kind(), StorageFailureKind::Unknown);
        }

        assert_eq!(
            StorageError::internal("broken contract").failure_kind(),
            StorageFailureKind::Permanent
        );
    }

    /// Where hard links work the probe is negative and cleans up after
    /// itself. (The positive branch needs a filesystem that refuses
    /// `hard_link(2)`, e.g. FAT32, which this suite cannot assume.)
    #[test]
    fn hard_link_probe_negative_where_links_work_and_leaves_no_residue() {
        let dir = tempfile::tempdir().unwrap();
        assert!(hard_link_refusal_in(dir.path()).is_none());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);

        assert!(is_hard_link_capability_refusal(&std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "hard links denied",
        )));
        assert!(is_hard_link_capability_refusal(&std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "hard links unsupported",
        )));
        for transient in [
            std::io::ErrorKind::Interrupted,
            std::io::ErrorKind::TimedOut,
            std::io::ErrorKind::OutOfMemory,
            std::io::ErrorKind::Other,
        ] {
            assert!(
                !is_hard_link_capability_refusal(&std::io::Error::new(
                    transient,
                    "transient probe failure",
                )),
                "{transient:?} must preserve the original backend error"
            );
        }
    }

    /// A missing directory is an inconclusive probe, not a capability
    /// verdict: callers keep their original error.
    #[test]
    fn hard_link_probe_inconclusive_on_missing_dir() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("absent");
        assert!(hard_link_refusal_in(&missing).is_none());
    }

    #[tokio::test]
    async fn read_through_storage_refuses_a_remote_clone_root() {
        let err = ObjectStorageAdapter::durable_read_through(
            "az://container/base",
            "az://container/root",
        )
        .await
        .expect_err("a clone root is a local directory or an s3 prefix");
        let text = err.to_string();
        assert!(
            text.contains("read-through storage needs a local or s3 clone root"),
            "{text}"
        );
    }

    #[tokio::test]
    async fn read_through_storage_refuses_s3_prefixes_that_contain_each_other() {
        for (base, root) in [
            ("s3://bucket/graph", "s3://bucket/graph"),
            ("s3://bucket/graph", "s3://bucket/graph/clone"),
            ("s3://bucket/graph/sub", "s3://bucket/graph"),
            ("s3://bucket", "s3://bucket/clone"),
            ("s3://bucket/graph/", "s3://bucket/graph"),
            ("s3://bucket/graph//", "s3://bucket/graph/clone/"),
            ("s3://bucket/graph", "s3://bucket"),
        ] {
            let text = ObjectStorageAdapter::durable_read_through(base, root)
                .await
                .expect_err("one prefix inside the other")
                .to_string();
            assert!(
                text.contains("do not contain each other"),
                "{base} and {root}: {text}"
            );
        }
        for (base, root) in [
            ("s3://bucket/a^b", "s3://bucket/a%5Eb"),
            ("s3://bucket/graph", "s3://bucket/gr%61ph/clone"),
            ("s3://bucket/gr%61ph", "s3://bucket/clone"),
            ("s3://bucket/graph//sub", "s3://bucket/graph/sub"),
            ("s3://bucket/graph/sub", "s3://bucket/graph//sub/"),
            ("s3://bucket//graph", "s3://bucket/graph/clone"),
            ("s3://bucket/graph", "s3://bucket/graph?clone"),
            ("s3://bucket/graph", "s3://bucket/graph/./clone"),
        ] {
            let text = ObjectStorageAdapter::durable_read_through(base, root)
                .await
                .expect_err("a root with two spellings")
                .to_string();
            assert!(
                text.contains("must name one object key"),
                "{base} and {root}: {text}"
            );
        }
        assert!(!s3_prefixes_overlap("graph", "graphs"));
        assert!(!s3_prefixes_overlap("a/graph", "b/graph"));
    }

    /// GQT cannot name its store's root, and only an `s3://` clone has this prefix.
    #[test]
    fn s3_root_key_keeps_a_caret_as_written() {
        for (uri, key) in [
            ("s3://bucket/graph", "graph"),
            ("s3://bucket/a/b//", "a/b"),
            ("s3://bucket/c^1", "c^1"),
            ("s3://bucket/c~1/[x]", "c~1/[x]"),
            ("s3://bucket/~^/g", "~^/g"),
            ("s3://bucket/a|b*c", "a|b*c"),
            ("s3://bucket/a%zz", "a%zz"),
            ("s3://bucket/100%", "100%"),
            ("s3://bucket", ""),
        ] {
            assert_eq!(s3_root_key(uri).unwrap().as_ref(), key, "{uri:?}");
        }
        for uri in [
            "s3://bucket/c%41",
            "s3://bucket/my graph",
            "s3://bucket/caf\u{e9}",
            "s3://bucket/a%5Eb",
            "s3://bucket/a^%5E",
            "s3://bucket/a%2Fb",
            "s3://bucket/{x}",
            "s3://bucket/gr%61ph/clone",
            "s3://bucket/a%2520b",
            "s3://bucket/clone ",
            "s3://bucket/clone?x",
            "s3://bucket/clone#f",
            "s3://bucket/child?x",
            "s3://bucket//clone",
            "s3://bucket/a//b",
            "s3://bucket/graph/../other",
            "s3://bucket/graph\n",
        ] {
            let text = s3_root_key(uri).expect_err("no one key").to_string();
            assert!(text.contains("must name one object key"), "{uri:?}: {text}");
        }
    }

    /// A `.gqt` case cannot name its store's root, give one bucket two names,
    /// nor put a folder marker in it.
    #[tokio::test]
    async fn s3_roots_overlap_in_every_spelling_of_their_bucket() {
        struct Open {
            other: Option<&'static [(&'static str, &'static str)]>,
            folder_marker: Option<&'static str>,
            base_key: &'static str,
            root_key: &'static str,
            base_objects: &'static [(&'static str, &'static str)],
            refused: Option<&'static str>,
        }
        let one = |base_key, root_key, base_objects, refused| Open {
            other: None,
            folder_marker: None,
            base_key,
            root_key,
            base_objects,
            refused,
        };
        let object: &'static [(&'static str, &'static str)] = &[("graph/object", "base")];
        for open in [
            one("graph", "graph/clone", object, Some("address one bucket")),
            one(
                "graph/sub",
                "graph",
                &[("graph/sub/a", "1")],
                Some("address one bucket"),
            ),
            one("graph", "graph", object, Some("address one bucket")),
            one("", "clone", &[("a", "1")], Some("address one bucket")),
            one("graph", "", object, Some("address one bucket")),
            one(
                "graph",
                "graph/clone",
                &[("elsewhere/x", "1")],
                Some("holds no object"),
            ),
            one("graph", "other", object, None),
            one("a/b", "a/bc", &[("a/b/x", "1")], None),
            Open {
                other: Some(&[]),
                ..one("graph", "graph/clone", object, None)
            },
            Open {
                other: Some(&[("graph/object", "another graph")]),
                ..one("graph", "graph/clone", object, None)
            },
            Open {
                other: Some(object),
                ..one("graph", "graph/clone", object, Some("holds a copy"))
            },
            Open {
                folder_marker: Some("graph/"),
                ..one("graph", "graph/clone", object, Some("address one bucket"))
            },
            Open {
                folder_marker: Some("graph/a/"),
                ..one("graph", "graph/clone", object, Some("address one bucket"))
            },
            Open {
                folder_marker: Some("graph/"),
                ..one("graph", "graph/clone", &[], Some("holds no object"))
            },
            Open {
                folder_marker: Some("graph/a/"),
                ..one(
                    "graph",
                    "graph/clone",
                    &[("graph/a", "base")],
                    Some("address one bucket"),
                )
            },
            Open {
                folder_marker: Some("graph/a/"),
                ..one(
                    "graph",
                    "graph/clone",
                    &[("graph/a", "base"), ("graph/object", "base")],
                    Some("address one bucket"),
                )
            },
        ] {
            let shape = format!(
                "root '{}' over base '{}', folder marker {:?}",
                open.root_key, open.base_key, open.folder_marker
            );
            let put = |store: Arc<DynObjectStore>,
                       objects: &'static [(&'static str, &'static str)]| async move {
                for (key, bytes) in objects {
                    let key = ObjectPath::parse(key).unwrap();
                    store
                        .put(&key, PutPayload::from_static(bytes.as_bytes()))
                        .await
                        .unwrap();
                }
            };
            let held = |store: Arc<DynObjectStore>| async move {
                let mut keys: Vec<String> = store
                    .list(None)
                    .map_ok(|meta| meta.location.to_string())
                    .try_collect()
                    .await
                    .unwrap();
                keys.sort();
                keys
            };
            let bucket = simulated_bucket::SimulatedBucket::new(simulated_bucket::Provider::S3);
            if let Some(marker) = open.folder_marker {
                bucket.put_empty(marker).await.unwrap();
            }
            let base_store: Arc<DynObjectStore> = bucket;
            put(Arc::clone(&base_store), open.base_objects).await;
            let layer: Arc<DynObjectStore> = match open.other {
                None => Arc::clone(&base_store),
                Some(objects) => {
                    let other: Arc<DynObjectStore> = Arc::new(InMemory::new());
                    put(Arc::clone(&other), objects).await;
                    other
                }
            };
            let before = held(Arc::clone(&layer)).await;
            let root_key = ObjectPath::parse(open.root_key).unwrap();
            let opened = s3_clone_mount(
                base_store,
                "s3://prod/base",
                ObjectPath::parse(open.base_key).unwrap(),
                layer.as_ref(),
                "s3://scratch/root",
                root_key.clone(),
            )
            .await;
            let after = held(Arc::clone(&layer)).await;
            match (opened, open.refused) {
                (Err(error), Some(words)) => {
                    assert!(error.to_string().contains(words), "{shape}: {error}");
                    assert_eq!(after, before, "{shape}: written before the refusal");
                }
                (Ok(_), None) => {
                    let mut marked = before.clone();
                    marked.push(root_key.join("__clone").join("created").to_string());
                    marked.sort();
                    assert_eq!(after, marked, "{shape}");
                }
                (opened, refused) => panic!(
                    "{shape}: expected {refused:?}, got {:?}",
                    opened.map(|_| "an open mount")
                ),
            }
        }

        let failing = ScriptedPutStore::new(Vec::<PutScript>::new());
        failing
            .failing_gets
            .store(1, std::sync::atomic::Ordering::Relaxed);
        let base_store: Arc<DynObjectStore> = Arc::new(InMemory::new());
        base_store
            .put(
                &ObjectPath::from("graph/object"),
                PutPayload::from_static(b"base"),
            )
            .await
            .unwrap();
        let layer: Arc<DynObjectStore> = failing.clone();
        let text = s3_clone_mount(
            base_store,
            "s3://prod/base",
            ObjectPath::from("graph"),
            layer.as_ref(),
            "s3://scratch/root",
            ObjectPath::from("graph/clone"),
        )
        .await
        .expect_err("a probe that fails")
        .to_string();
        assert!(text.contains("could not tell"), "{text}");
        assert_eq!(failing.puts(), 0, "written before the refusal");
    }

    /// A base object beside a folder marker of its name keeps its own size and
    /// entity tag in a clone. A `.gqt` case cannot put a folder marker in its bucket.
    #[tokio::test]
    async fn a_simulated_base_object_beside_a_folder_marker_keeps_its_size_in_a_clone() {
        let base = simulated_bucket::SimulatedBucket::new(simulated_bucket::Provider::S3);
        let object = ObjectPath::from("graph/a");
        base.put(&object, PutPayload::from_static(b"base"))
            .await
            .unwrap();
        base.put_empty("graph/a/").await.unwrap();
        let own = base.head(&object).await.unwrap();
        let layer: Arc<DynObjectStore> =
            simulated_bucket::SimulatedBucket::new(simulated_bucket::Provider::S3);
        let mount = s3_clone_mount(
            base,
            "s3://prod/base",
            ObjectPath::from("graph"),
            layer.as_ref(),
            "s3://scratch/root",
            ObjectPath::from("clone"),
        )
        .await
        .unwrap();
        let seen = mount
            .store(layer)
            .head(&ObjectPath::from("clone/a"))
            .await
            .unwrap();
        assert_eq!((seen.size, seen.e_tag), (own.size, own.e_tag));
    }

    /// The S3 open end to end on simulated buckets: the storage half of what a
    /// `.gqt` case reaches through the DST environment.
    #[tokio::test]
    async fn read_through_storage_opens_an_s3_clone_on_simulated_buckets() {
        let base = simulated_bucket::SimulatedBucket::new(simulated_bucket::Provider::S3);
        let _base_names = base
            .answer_to(&["simulated-open-base", "simulated-open-base-again"])
            .unwrap();
        let root = simulated_bucket::SimulatedBucket::new(simulated_bucket::Provider::S3);
        let _root_names = root.answer_to(&["simulated-open-root"]).unwrap();
        base.put(
            &ObjectPath::from("graph/object"),
            PutPayload::from_static(b"base"),
        )
        .await
        .unwrap();
        let held = |bucket: Arc<simulated_bucket::SimulatedBucket>| async move {
            let mut keys: Vec<String> = bucket
                .list(None)
                .map_ok(|meta| meta.location.to_string())
                .try_collect()
                .await
                .unwrap();
            keys.sort();
            keys
        };

        let clone = ObjectStorageAdapter::durable_read_through(
            "s3://simulated-open-base/graph",
            "s3://simulated-open-root/clone",
        )
        .await
        .unwrap();
        let read = clone
            .read_text("s3://simulated-open-root/clone/object")
            .await
            .unwrap();
        assert_eq!(read, "base", "an object the root lacks is the base's");
        clone
            .write_text("s3://simulated-open-root/clone/own", "clone")
            .await
            .unwrap();
        assert_eq!(held(Arc::clone(&base)).await, ["graph/object"]);
        assert_eq!(
            held(root).await,
            ["clone/__clone/created", "clone/own"],
            "the marker and the write are the root's"
        );

        let refused = ObjectStorageAdapter::durable_read_through(
            "s3://simulated-open-base/graph",
            "s3://simulated-open-base-again/graph/clone",
        )
        .await
        .err()
        .map(|error| error.to_string());
        assert!(
            refused
                .as_deref()
                .is_some_and(|text| text.contains("address one bucket")),
            "{refused:?}"
        );
        assert_eq!(held(base).await, ["graph/object"]);
    }

    #[tokio::test]
    async fn read_through_storage_refuses_a_base_and_a_clone_root_of_different_kinds() {
        let local = tempfile::tempdir().unwrap();
        let local = local.path().to_str().unwrap();
        for (base, root) in [(local, "s3://bucket/root"), ("s3://bucket/base", local)] {
            let text = ObjectStorageAdapter::durable_read_through(base, root)
                .await
                .expect_err("both roots on one backend")
                .to_string();
            assert!(
                text.contains("needs a base and a clone root of one kind"),
                "{base} and {root}: {text}"
            );
        }
        assert!(!std::path::Path::new(local).join("__clone").exists());
    }

    #[tokio::test]
    async fn delete_prefix_over_a_clone_root_masks_the_base_and_keeps_it() {
        let directory = tempfile::tempdir().unwrap();
        let base = directory.path().join("base");
        let root = directory.path().join("root");
        std::fs::create_dir_all(base.join("graph/table")).unwrap();
        std::fs::create_dir(&root).unwrap();
        std::fs::write(base.join("graph/table/a"), b"base a").unwrap();
        std::fs::write(base.join("graph/other"), b"base other").unwrap();
        let root_uri = root.to_str().unwrap().to_owned();
        let adapter = ObjectStorageAdapter::durable_read_through(base.to_str().unwrap(), &root_uri)
            .await
            .unwrap();
        let table = format!("{root_uri}/graph/table");
        StorageAdapter::write_text(&adapter, &format!("{table}/b"), "clone b")
            .await
            .unwrap();

        StorageAdapter::delete_prefix(&adapter, &table)
            .await
            .unwrap();

        assert_eq!(
            StorageAdapter::list_dir(&adapter, &table).await.unwrap(),
            Vec::<String>::new(),
            "the base object and the clone's own object are both gone from the clone"
        );
        assert_eq!(
            StorageAdapter::read_text(&adapter, &format!("{root_uri}/graph/other"))
                .await
                .unwrap(),
            "base other",
            "a sibling outside the prefix still reads through"
        );
        assert_eq!(
            std::fs::read(base.join("graph/table/a")).unwrap(),
            b"base a"
        );
        assert!(
            root.join("__clone/deleted/graph/table/a").is_file(),
            "the whiteout's key is the deleted key relative to the clone root"
        );
        assert!(!root.join("graph/table/b").exists());
        assert!(
            root.join("__clone/created").is_file(),
            "the reserved directory is never deleted as part of a prefix"
        );
    }

    #[tokio::test]
    async fn delete_prefix_refuses_the_reserved_directory_of_a_clone_root() {
        let directory = tempfile::tempdir().unwrap();
        let base = directory.path().join("base");
        let root = directory.path().join("root");
        std::fs::create_dir_all(base.join("graph")).unwrap();
        std::fs::create_dir(&root).unwrap();
        std::fs::write(base.join("graph/a"), b"base a").unwrap();
        let root_uri = root.to_str().unwrap().to_owned();
        let adapter = ObjectStorageAdapter::durable_read_through(base.to_str().unwrap(), &root_uri)
            .await
            .unwrap();
        StorageAdapter::delete(&adapter, &format!("{root_uri}/graph/a"))
            .await
            .unwrap();

        for reserved in ["__clone", "__clone/deleted", "__clone/deleted/graph"] {
            let text = StorageAdapter::delete_prefix(&adapter, &format!("{root_uri}/{reserved}"))
                .await
                .expect_err("the reserved directory is the storage's own")
                .to_string();
            assert!(
                text.contains("is inside the store's reserved directory"),
                "{reserved}: {text}"
            );
        }
        assert!(root.join("__clone/deleted/graph/a").is_file());
    }

    #[tokio::test]
    async fn read_through_storage_refuses_a_clone_root_and_a_base_that_contain_each_other() {
        let directory = tempfile::tempdir().unwrap();
        let outer = directory.path().join("outer");
        let inner = outer.join("inner");
        std::fs::create_dir_all(&inner).unwrap();
        std::fs::write(inner.join("a"), b"base a").unwrap();
        #[cfg_attr(not(unix), allow(unused_mut))]
        let mut pairs = vec![
            (outer.clone(), outer.clone()),
            (outer.clone(), inner.join("new")),
            (inner.clone(), outer.clone()),
        ];
        #[cfg(unix)]
        {
            let alias = directory.path().join("alias");
            std::os::unix::fs::symlink(&outer, &alias).unwrap();
            pairs.push((outer.clone(), alias.join("inner/new")));
        }

        for (base, root) in pairs {
            let text = ObjectStorageAdapter::durable_read_through(
                base.to_str().unwrap(),
                root.to_str().unwrap(),
            )
            .await
            .expect_err("a clone root apart from its base")
            .to_string();
            assert!(
                text.contains("do not contain each other"),
                "{} over {}: {text}",
                root.display(),
                base.display()
            );
        }
        assert!(!outer.join("__clone").exists());
        assert!(!inner.join("__clone").exists());
        assert!(!inner.join("new").exists());
    }

    /// A generic create-if-absent failure on a link-capable filesystem keeps
    /// the original backend error: the enriched diagnostic fires only when
    /// the probe proves hard links are refused.
    #[tokio::test]
    async fn create_if_absent_failure_keeps_backend_error_where_links_work() {
        let dir = tempfile::tempdir().unwrap();
        let adapter = ObjectStorageAdapter::local();
        // A destination whose parent is a regular FILE makes PutMode::Create
        // fail at staging, before any hard link. The probe on the parent is
        // inconclusive (unwritable dir), so the original error survives.
        let blocker = dir.path().join("blocker");
        std::fs::write(&blocker, "not a directory").unwrap();
        let uri = format!("{}/child.txt", blocker.display());
        let err = StorageAdapter::write_text_if_absent(&adapter, &uri, "x")
            .await
            .expect_err("staging under a regular file must fail");
        assert!(
            matches!(
                err,
                StorageError::Backend(ref failure)
                    if failure.message.contains("write_if_absent")
            ),
            "got: {err}"
        );
    }
}

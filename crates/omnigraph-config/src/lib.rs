//! The Omnigraph operator file: `~/.omnigraph/config.yaml`, or `config.yaml`
//! under `OMNIGRAPH_HOME`.
//!
//! [`read`] turns its text into an [`OperatorConfig`]. `version` is the file's
//! compatibility contract: a reader refuses a version it does not read
//! ([`ConfigError::UnsupportedVersion`]) and ignores fields it does not know,
//! which [`Reading::unknown_fields`] lists. A change an older reader must
//! understand bumps `version`; a field an older reader may skip does not.
//! [`Reading::strict`] refuses unknown fields, for a program that validates
//! the file or rewrites it from these types and so would drop them.
//!
//! Reading opens no file other than the one asked for, and consults no
//! credential, environment variable or network.

use std::collections::BTreeMap;
use std::fmt;
use std::io::Read;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

mod ids;
mod unknown;
mod validation;
mod yaml;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod schema_tests;

/// The `version` this reader reads.
pub const VERSION: u32 = 1;

/// The largest operator file, in UTF-8 bytes, a reader accepts.
pub const MAX_CONFIG_BYTES: usize = 1024 * 1024;

/// The environment variable that names the operator home in place of
/// `~/.omnigraph`.
pub const HOME_ENV: &str = "OMNIGRAPH_HOME";

/// The operator home under the user's home directory.
const HOME_DIR: &str = ".omnigraph";

/// The operator file's name in the operator home.
pub const CONFIG_FILE: &str = "config.yaml";

pub use ids::{
    CATALOGUE_SCOPE, GRAPH_ID_MAX_LEN, MANAGED_ID_MAX_LEN, graph_id_violation, is_managed_id,
    served_graph_violation,
};
pub use unknown::ignored_fields;
pub use validation::is_client_credentials;

/// The query text a Studio link may fill in, at most: a longer one is
/// refused rather than cut.
pub const STUDIO_LINK_QUERY_TEXT_MAX: usize = 64 * 1024;

/// The longest `omnigraph-studio://` link, in bytes, that Studio reads: the
/// longest query text with each of its bytes percent-encoded as three, and
/// room for the rest. A program that makes links refuses a longer one.
pub const STUDIO_LINK_MAX: usize = STUDIO_LINK_QUERY_TEXT_MAX * 3 + 4 * 1024;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct OperatorConfig {
    pub version: u32,
    #[serde(default)]
    pub profiles: BTreeMap<String, Profile>,
    #[serde(default)]
    pub targets: BTreeMap<String, Target>,
    #[serde(default)]
    pub aliases: BTreeMap<String, ReadAlias>,
    #[serde(default)]
    pub defaults: Defaults,
}

/// One identity at one control plane: its `api`, its organization and how it
/// signs in.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Profile {
    pub api: String,
    pub organization_id: String,
    pub auth: AuthProfile,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport: Option<Transport>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Target {
    Managed {
        profile: String,
        cluster_id: String,
        cluster_incarnation: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        endpoint: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        transport: Option<Transport>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        default_graph: Option<String>,
    },
    Server {
        endpoint: String,
        auth: AuthProfile,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        transport: Option<Transport>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        default_graph: Option<String>,
    },
    Direct {
        scope: DirectScope,
        uri: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        default_graph: Option<String>,
    },
}

/// A target's `kind`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetKind {
    Direct,
    Server,
    Managed,
}

impl Target {
    pub fn kind(&self) -> TargetKind {
        match self {
            Self::Direct { .. } => TargetKind::Direct,
            Self::Server { .. } => TargetKind::Server,
            Self::Managed { .. } => TargetKind::Managed,
        }
    }

    /// The graph a command on this target addresses when it names none.
    pub fn default_graph(&self) -> Option<&str> {
        match self {
            Self::Managed { default_graph, .. }
            | Self::Server { default_graph, .. }
            | Self::Direct { default_graph, .. } => default_graph.as_deref(),
        }
    }
}

/// Where a target's requests go, with a managed target's profile resolved.
/// URLs are in [`canonical_url`] form, so two spellings of one control plane
/// or server give one destination.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Destination {
    /// Local storage: a graph, or a root of graphs.
    Direct { uri: String },
    /// A standalone server, by its endpoint.
    Server { endpoint: String },
    /// A cluster a control plane runs, wherever the control plane runs.
    Cluster(Cluster),
}

/// A managed target's cluster and the control plane that runs it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cluster {
    /// The control plane: the profile's `api`.
    pub api: String,
    /// The profile's organization.
    pub organization_id: String,
    pub cluster_id: String,
    pub cluster_incarnation: String,
    /// The cluster's data endpoint; without one the target is control-only.
    pub endpoint: Option<String>,
}

impl OperatorConfig {
    /// The destination of the target `name`, or `None` when there is no such
    /// target or its profile is missing.
    pub fn destination(&self, name: &str) -> Option<Destination> {
        let url = |value: &str| canonical_url(value).unwrap_or_else(|| value.to_owned());
        Some(match self.targets.get(name)? {
            Target::Direct { uri, .. } => Destination::Direct { uri: uri.clone() },
            Target::Server { endpoint, .. } => Destination::Server {
                endpoint: url(endpoint),
            },
            Target::Managed {
                profile,
                cluster_id,
                cluster_incarnation,
                endpoint,
                ..
            } => {
                let profile = self.profiles.get(profile)?;
                Destination::Cluster(Cluster {
                    api: url(&profile.api),
                    organization_id: profile.organization_id.clone(),
                    cluster_id: cluster_id.clone(),
                    cluster_incarnation: cluster_incarnation.clone(),
                    endpoint: endpoint.as_deref().map(url),
                })
            }
        })
    }
}

/// A control plane's route or a server's URL in the one form addresses are
/// compared in: scheme, lower-case host, the port only when it is not the
/// scheme's default, and the path with no trailing `/`; no user, query or
/// fragment. `None` when `url` is not an absolute URL with a host.
pub fn canonical_url(url: &str) -> Option<String> {
    let parsed = url::Url::parse(url).ok()?;
    let host = parsed.host_str()?.to_ascii_lowercase();
    let port = parsed
        .port()
        .map(|port| format!(":{port}"))
        .unwrap_or_default();
    let path = parsed.path().trim_end_matches('/');
    Some(format!("{}://{host}{port}{path}", parsed.scheme()))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DirectScope {
    Graph,
    Root,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(from = "AuthFields", tag = "provider", rename_all = "snake_case")]
pub enum AuthProfile {
    Omnigraph,
    Token {
        source: TokenSource,
    },
    Exec {
        command: Vec<String>,
        timeout: String,
    },
    OauthClientCredentials {
        token_endpoint: String,
        client_id: String,
        client_secret: ClientSecretSource,
        #[serde(skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
    },
    Anonymous,
}

/// The fields each provider reads; a provider with none still is an object.
#[derive(Deserialize)]
#[serde(tag = "provider", rename_all = "snake_case")]
enum AuthFields {
    Omnigraph {},
    Token {
        source: TokenSource,
    },
    Exec {
        command: Vec<String>,
        #[serde(default = "default_timeout")]
        timeout: String,
    },
    OauthClientCredentials {
        token_endpoint: String,
        client_id: String,
        client_secret: ClientSecretSource,
        #[serde(default)]
        scope: Option<String>,
    },
    Anonymous {},
}

impl From<AuthFields> for AuthProfile {
    fn from(value: AuthFields) -> Self {
        match value {
            AuthFields::Omnigraph {} => Self::Omnigraph,
            AuthFields::Token { source } => Self::Token { source },
            AuthFields::Exec { command, timeout } => Self::Exec { command, timeout },
            AuthFields::OauthClientCredentials {
                token_endpoint,
                client_id,
                client_secret,
                scope,
            } => Self::OauthClientCredentials {
                token_endpoint,
                client_id,
                client_secret,
                scope,
            },
            AuthFields::Anonymous {} => Self::Anonymous,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged, try_from = "SourceFields")]
pub enum ClientSecretSource {
    Env { env: String },
    File { file: PathBuf },
}

fn default_timeout() -> String {
    "30s".to_owned()
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged, try_from = "SourceFields")]
pub enum TokenSource {
    Store { store: Empty },
    Env { env: String },
    File { file: PathBuf },
}

/// A secret's source is named by which one of its fields is present, so the
/// fields are read together and exactly one must be: an unknown field beside
/// it is ignored, never a reason to read another source.
#[derive(Deserialize)]
struct SourceFields {
    store: Option<Empty>,
    env: Option<String>,
    file: Option<PathBuf>,
}

impl TryFrom<SourceFields> for TokenSource {
    type Error = String;
    fn try_from(value: SourceFields) -> Result<Self, String> {
        match value {
            SourceFields {
                store: Some(store),
                env: None,
                file: None,
            } => Ok(Self::Store { store }),
            SourceFields {
                store: None,
                env: Some(env),
                file: None,
            } => Ok(Self::Env { env }),
            SourceFields {
                store: None,
                env: None,
                file: Some(file),
            } => Ok(Self::File { file }),
            _ => Err("a token source names exactly one of store, env or file".into()),
        }
    }
}

impl TryFrom<SourceFields> for ClientSecretSource {
    type Error = String;
    fn try_from(value: SourceFields) -> Result<Self, String> {
        match value {
            SourceFields {
                store: None,
                env: Some(env),
                file: None,
            } => Ok(Self::Env { env }),
            SourceFields {
                store: None,
                env: None,
                file: Some(file),
            } => Ok(Self::File { file }),
            _ => Err("a client secret source names exactly one of env or file".into()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Empty {}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Transport {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<Tls>,
    #[serde(default)]
    pub proxy: Proxy,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Tls {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca: Option<Ca>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Ca {
    pub mode: CaMode,
    pub file: PathBuf,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CaMode {
    Append,
    Replace,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(from = "ProxyFields", tag = "mode", rename_all = "snake_case")]
pub enum Proxy {
    #[default]
    Direct,
    Url {
        url: String,
    },
    Environment,
}

#[derive(Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
enum ProxyFields {
    Direct {},
    Url { url: String },
    Environment {},
}

impl From<ProxyFields> for Proxy {
    fn from(value: ProxyFields) -> Self {
        match value {
            ProxyFields::Direct {} => Self::Direct,
            ProxyFields::Url { url } => Self::Url { url },
            ProxyFields::Environment {} => Self::Environment,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Defaults {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[serde(default)]
    pub output: OutputFormat,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputFormat {
    #[default]
    Table,
    Json,
    Jsonl,
    Csv,
    Kv,
    Toon,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ReadAlias {
    pub target: String,
    pub query: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub graph: Option<String>,
    #[serde(default)]
    pub params: BTreeMap<String, serde_json::Value>,
}

/// Why a file could not be read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConfigError {
    /// The file's `version` is not [`VERSION`].
    UnsupportedVersion { found: u64 },
    /// A strict reading found fields this reader does not know, by path.
    UnknownFields(Vec<String>),
    /// The file is not a valid operator file of [`VERSION`].
    Invalid(String),
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedVersion { found } => write!(
                f,
                "the operator file is version {found}, and this reader reads version {VERSION}"
            ),
            Self::UnknownFields(paths) => write!(
                f,
                "{}: unknown field{} for operator file version {VERSION}",
                paths.join(", "),
                if paths.len() == 1 { "" } else { "s" }
            ),
            Self::Invalid(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for ConfigError {}

/// An operator file as read: its configuration, and the fields the reading
/// ignored because this reader does not know them.
#[derive(Clone, Debug, PartialEq)]
pub struct Reading {
    pub config: OperatorConfig,
    /// Each ignored field by its path, such as `targets.prod.region`.
    pub unknown_fields: Vec<String>,
}

impl Reading {
    /// The configuration, refusing it when the file has a field this reader
    /// does not know.
    pub fn strict(self) -> Result<OperatorConfig, ConfigError> {
        if self.unknown_fields.is_empty() {
            Ok(self.config)
        } else {
            Err(ConfigError::UnknownFields(self.unknown_fields))
        }
    }
}

/// Read an operator file's text. `base_dir`, the file's absolute directory,
/// resolves relative token and CA paths.
pub fn read(text: &str, base_dir: &Path) -> Result<Reading, ConfigError> {
    if text.len() > MAX_CONFIG_BYTES {
        return Err(ConfigError::Invalid(
            "operator configuration exceeds the 1 MiB limit".into(),
        ));
    }
    let value = yaml::parse(text)?;
    let input = serde_json::to_value(&value).map_err(|error| {
        ConfigError::Invalid(format!("invalid operator configuration: {error}"))
    })?;
    let mut config: OperatorConfig = yaml_serde::from_value(value).map_err(|error| {
        ConfigError::Invalid(format!("invalid operator configuration: {error}"))
    })?;
    validation::validate(&mut config, base_dir)?;
    let unknown_fields = ignored_fields(&input, &config);
    Ok(Reading {
        config,
        unknown_fields,
    })
}

/// Read the operator file at `path`, or `None` when there is none. Reads at
/// most [`MAX_CONFIG_BYTES`] and one byte more.
pub fn read_file(path: &Path) -> Result<Option<Reading>, ConfigError> {
    let unreadable = |error: std::io::Error| {
        ConfigError::Invalid(format!(
            "could not read operator file '{}': {error}",
            path.display()
        ))
    };
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(unreadable(error)),
    };
    let mut text = String::new();
    file.take(MAX_CONFIG_BYTES as u64 + 1)
        .read_to_string(&mut text)
        .map_err(unreadable)?;
    let base_dir = std::path::absolute(path)
        .map_err(unreadable)?
        .parent()
        .map(Path::to_owned)
        .ok_or_else(|| ConfigError::Invalid("operator file path has no parent".into()))?;
    read(&text, &base_dir).map(Some)
}

/// The operator file this user's commands read by default: `config.yaml`
/// under `OMNIGRAPH_HOME`, else under `~/.omnigraph`. `None` when neither is
/// set. A leading `~` in `OMNIGRAPH_HOME` is the user's home directory.
pub fn default_path() -> Option<PathBuf> {
    home_dir().map(|home| home.join(CONFIG_FILE))
}

/// The operator home: `OMNIGRAPH_HOME`, else `~/.omnigraph`.
pub fn home_dir() -> Option<PathBuf> {
    if let Some(home) = std::env::var_os(HOME_ENV) {
        return Some(expand_tilde(&home.to_string_lossy()));
    }
    std::env::home_dir().map(|home| home.join(HOME_DIR))
}

/// A leading `~` or `~/` is the user's home directory.
fn expand_tilde(raw: &str) -> PathBuf {
    if raw == "~" {
        return std::env::home_dir().unwrap_or_else(|| PathBuf::from(raw));
    }
    if let Some(rest) = raw.strip_prefix("~/")
        && let Some(home) = std::env::home_dir()
    {
        return home.join(rest);
    }
    PathBuf::from(raw)
}

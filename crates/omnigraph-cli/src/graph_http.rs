//! Admission for the graph HTTP protocol, before any response body is exposed.

use std::time::Duration;

use color_eyre::Result;
use color_eyre::eyre::bail;
use omnigraph_api_types::compat::{self, ApiRange, Direction};
use omnigraph_api_types::{
    API_VERSION_HEADER, BUILD_HEADER, CAPABILITIES_HEADER, ErrorCode, IF_ACTOR_HEADER,
};
use reqwest::{Method, RequestBuilder, Response, StatusCode, Url};
use serde::Serialize;

use crate::helpers::MissingCredential;

const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(5);

/// The total time one managed JSON request may take, connection and receipt
/// included. A self-hosted transport sets no deadline of its own, whichever
/// the request asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RequestDeadline {
    /// Thirty seconds: reads, mutations and control writes.
    Standard,
    /// Three hundred seconds: work whose time grows with the data it moves
    /// or compares rather than with the request, which is a load, and a
    /// merge or its preview by either route.
    Data,
}

impl RequestDeadline {
    /// The managed bound of a request of this kind.
    pub(crate) const fn managed(self) -> Duration {
        match self {
            Self::Standard => Duration::from_secs(30),
            Self::Data => Duration::from_secs(300),
        }
    }
}

/// The schemes of a server address. `http` and `https` reach the server over
/// TCP; `unix` carries the same HTTP/1.1 protocol over a Unix-domain socket.
const SERVER_SCHEMES: [&str; 3] = ["http", "https", "unix"];

/// The origin every request over a Unix socket names. The socket alone
/// selects the server: no DNS lookup or proxy sees this host.
#[cfg(unix)]
const UNIX_SOCKET_ORIGIN: &str = "http://localhost";

const SERVER_ADDRESS_SHAPES: &str = "http://HOST[:PORT][/PREFIX], https://HOST[:PORT][/PREFIX] or \
     unix:///ABSOLUTE/PATH.sock";

/// The server scheme a `scheme://…` value names, matched case-insensitively
/// as URL schemes are. `None` for every other value, storage URIs included.
pub(crate) fn server_scheme(value: &str) -> Option<&'static str> {
    let (scheme, _) = value.split_once("://")?;
    SERVER_SCHEMES
        .into_iter()
        .find(|known| scheme.eq_ignore_ascii_case(known))
}

/// How requests reach a server root, decided once from its scheme.
#[derive(Debug, Clone)]
pub(crate) enum ServerTransport {
    /// `http://` or `https://`: each request is sent to its composed URL.
    Tcp,
    /// `unix:///absolute/path.sock`: HTTP/1.1 over the socket at `socket`.
    /// The root's whole path names the socket, so a request's HTTP target is
    /// what its composed URL carries after `root`, the root's URL form.
    #[cfg(unix)]
    Unix {
        root: String,
        socket: std::path::PathBuf,
    },
}

impl ServerTransport {
    /// The one parser of a server address: a captured server target URL, a
    /// configured target endpoint, or a managed endpoint. A value with any
    /// other scheme is refused as a server address, never tried as storage.
    pub(crate) fn parse(root: &str) -> Result<Self> {
        match server_scheme(root) {
            Some("http" | "https") => Ok(Self::Tcp),
            Some(_) => unix_transport(root.trim_end_matches('/')),
            None => match root.split_once("://") {
                Some((scheme, _)) => bail!(
                    "invalid server address: `{scheme}://` is not a server scheme; a server \
                     address is {SERVER_ADDRESS_SHAPES}"
                ),
                None => {
                    bail!("invalid server address: a server address is {SERVER_ADDRESS_SHAPES}")
                }
            },
        }
    }

    /// The URL a request composed under this root is sent to.
    fn http_url(&self, composed: &str) -> Result<Url> {
        let composed = Url::parse(composed)?;
        match self {
            Self::Tcp => Ok(composed),
            #[cfg(unix)]
            Self::Unix { root, .. } => {
                let target = composed
                    .as_str()
                    .strip_prefix(root.as_str())
                    .filter(|target| target.is_empty() || target.starts_with(['/', '?']))
                    .ok_or_else(|| {
                        color_eyre::eyre::eyre!(
                            "request URL is outside the Unix-socket server root; nothing was sent"
                        )
                    })?;
                Ok(Url::parse(&format!("{UNIX_SOCKET_ORIGIN}{target}"))?)
            }
        }
    }
}

/// Where a request composed under a server root goes, as the transport
/// derives it: the endpoint it connects to and the HTTP path it sends, with
/// `.` and `..` segments already resolved. A credential is matched against
/// this, never against the address as written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RequestTarget {
    endpoint: Endpoint,
    /// The sent path's segments, without the empty one a trailing slash
    /// leaves.
    segments: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Endpoint {
    /// Scheme, host and port, the scheme's default port filled in.
    Tcp {
        scheme: String,
        host: String,
        port: Option<u16>,
    },
    /// The socket path the transport connects to.
    #[cfg(unix)]
    Unix(std::path::PathBuf),
}

impl RequestTarget {
    /// The target of `url`, a URL composed under `server_root`.
    pub(crate) fn of(server_root: &str, url: &str) -> Result<Self> {
        let transport = ServerTransport::parse(server_root)?;
        let sent = transport.http_url(url)?;
        Ok(Self::from_sent(&transport, &sent))
    }

    /// The request after transport conversion, retaining the selected Unix socket.
    fn from_sent(transport: &ServerTransport, sent: &Url) -> Self {
        let endpoint = match transport {
            ServerTransport::Tcp => Endpoint::Tcp {
                scheme: sent.scheme().to_owned(),
                host: sent.host_str().unwrap_or_default().to_owned(),
                port: sent.port_or_known_default(),
            },
            #[cfg(unix)]
            ServerTransport::Unix { socket, .. } => Endpoint::Unix(socket.clone()),
        };
        let mut segments: Vec<String> = sent
            .path_segments()
            .map(|segments| segments.map(str::to_owned).collect())
            .unwrap_or_default();
        if segments.last().is_some_and(String::is_empty) {
            segments.pop();
        }
        Self { endpoint, segments }
    }

    /// Whether this target is `base` or lies under it: the same endpoint, and
    /// a path whose leading segments are all of `base`'s.
    pub(crate) fn is_under(&self, base: &Self) -> bool {
        self.endpoint == base.endpoint && self.segments.starts_with(&base.segments)
    }

    /// How many path segments the target names; a deeper base is a more
    /// specific match.
    pub(crate) fn depth(&self) -> usize {
        self.segments.len()
    }
}

/// `unix:///absolute/path.sock`: no host, port, user, query or fragment, and
/// a path that names a socket, never a directory (a `.` or `..` segment that
/// normalizes to one included). The path is percent-decoded, so a socket
/// under a directory with spaces may be written either way.
#[cfg(unix)]
fn unix_transport(root: &str) -> Result<ServerTransport> {
    use std::os::unix::ffi::OsStrExt;

    let shape = || {
        color_eyre::eyre::eyre!(
            "invalid server address: a Unix-socket server is unix:///ABSOLUTE/PATH.sock, with \
             no host, query or fragment"
        )
    };
    let url = Url::parse(root).map_err(|_| shape())?;
    if url.host().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || !url.path().starts_with('/')
        || url.path().ends_with('/')
    {
        return Err(shape());
    }
    let socket: Vec<u8> = percent_encoding::percent_decode_str(url.path()).collect();
    if socket.contains(&0) {
        bail!("invalid server address: a Unix-socket path cannot contain a NUL byte");
    }
    Ok(ServerTransport::Unix {
        socket: std::ffi::OsStr::from_bytes(&socket).into(),
        root: url.into(),
    })
}

#[cfg(not(unix))]
fn unix_transport(_root: &str) -> Result<ServerTransport> {
    bail!("invalid server address: a unix:// server needs a Unix platform")
}

/// A failure establishing the contract for this request. Earlier requests in a
/// compound command may already have effects; this marker says nothing about them.
#[derive(Debug, Serialize)]
pub(crate) struct ApiContractError {
    pub(crate) error: String,
    pub(crate) code: ErrorCode,
    pub(crate) http_status: Option<u16>,
    pub(crate) request_dispatched: bool,
    /// Which stage failed; see [`ContractFailure`].
    pub(crate) kind: ContractFailure,
    /// The capabilities the operation requires that the server's declaration
    /// lacks; set with [`ContractFailure::MissingCapabilities`].
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) missing_capabilities: Vec<String>,
    /// Both sides of a contract mismatch, when the server's side was readable.
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    pub(crate) mismatch: Option<ContractMismatch>,
}

/// The stage at which the contract failed, so a caller never reads a refusal
/// as an unknown outcome or the reverse. A verified pre-effect refusal by the
/// server is its own 400 `api_contract_mismatch` body (`api_contract`), not one
/// of these.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ContractFailure {
    /// Discovery could not establish the contract; the data request was not sent.
    DiscoveryFailed,
    /// The server's declaration lacks a capability the operation requires; the
    /// data request was not sent.
    MissingCapabilities,
    /// A response after dispatch did not carry a trustworthy contract: the
    /// request's effects are unknown.
    UnknownOutcome,
}

/// What this CLI speaks and what the server declared, with the side to
/// upgrade. The same content, in every first-party client, of a refused
/// envelope version.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct ContractMismatch {
    pub(crate) client_speaks: Vec<u32>,
    /// The server's envelope range, from `GET /healthz`, when it was readable.
    pub(crate) server_api: Option<ApiRange>,
    /// The version on the server's response header, when it carried exactly one.
    pub(crate) server_speaks: Option<u32>,
    /// The build that answered, from its `omnigraph-build` header or `version`.
    pub(crate) server_release: Option<String>,
    pub(crate) direction: Direction,
}

/// The envelope versions the CLI implements; every version it can send. The
/// highest in the server's range is used.
pub(crate) const CLIENT_API: &[u32] = &[compat::API_MAX];

/// What `GET /healthz` says, read tolerantly: a server that predates the
/// envelope lacks every field but `version`.
#[derive(Debug, Default, serde::Deserialize)]
struct ServerDeclaration {
    version: Option<String>,
    api: Option<ApiRange>,
    capabilities: Option<Vec<String>>,
    capabilities_digest: Option<String>,
}

/// The most of `GET /healthz` the CLI reads. The declaration is a few
/// kilobytes; a larger body is not one.
const DECLARATION_BYTE_LIMIT: usize = 64 * 1024;

impl ServerDeclaration {
    /// Whether the body agrees with itself and with the stamps of the response
    /// that carried it: the range is well formed and holds the version the probe
    /// saw, and the digest the body states is both the digest header's and the
    /// digest of the capabilities it lists. A contradictory declaration is not
    /// used.
    fn consistent_with(&self, served: u32, digest_header: Option<&str>) -> bool {
        let range_holds_served = self
            .api
            .as_ref()
            .is_none_or(|api| api.min <= api.max && api.admits(served));
        let digest_agrees = match (&self.capabilities, &self.capabilities_digest) {
            (Some(capabilities), Some(digest)) => {
                compat::capabilities_digest(capabilities) == *digest
                    && digest_header.is_none_or(|header| header == digest)
            }
            (None, None) => true,
            // A list without a digest, or the reverse, is not a declaration.
            _ => false,
        };
        range_holds_served && digest_agrees
    }
}

impl ContractMismatch {
    fn new(
        served: Option<u32>,
        release: Option<String>,
        declared: Option<ServerDeclaration>,
    ) -> Self {
        let declared = declared.unwrap_or_default();
        // Direction exists only when the client's versions and the server's
        // range are wholly ordered.
        let direction = match (&declared.api, served) {
            (Some(range), _) => Direction::between(CLIENT_API, range),
            (None, Some(version)) => Direction::between(
                CLIENT_API,
                &ApiRange {
                    min: version,
                    max: version,
                    deprecated: Vec::new(),
                },
            ),
            (None, None) => Direction::Unknown,
        };
        Self {
            client_speaks: CLIENT_API.to_vec(),
            server_api: declared.api,
            server_speaks: served,
            server_release: declared.version.or(release),
            direction,
        }
    }

    /// One message with the same content in every client: both sides, the
    /// side to upgrade, and whether the request was sent.
    fn message(&self, request_dispatched: bool) -> String {
        let versions = match (&self.server_api, self.server_speaks) {
            (Some(range), _) if range.min == range.max => Some(format!("version {}", range.max)),
            (Some(range), _) => Some(format!("versions {} to {}", range.min, range.max)),
            (None, Some(version)) => Some(format!("version {version}")),
            (None, None) => None,
        };
        let server = match (versions, &self.server_release) {
            (Some(versions), Some(release)) => {
                format!("This server admits Omnigraph API envelope {versions} (release {release})")
            }
            (Some(versions), None) => {
                format!("This server admits Omnigraph API envelope {versions}")
            }
            (None, _) => "This server did not state an Omnigraph API envelope version".to_string(),
        };
        let speaks = self
            .client_speaks
            .iter()
            .map(u32::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        let remedy = match self.direction {
            Direction::ClientNewer => "server is older than this CLI: upgrade the server to a release whose range includes the CLI's version, or use an older omnigraph CLI".to_string(),
            Direction::ClientOlder => "CLI is older than the server: upgrade omnigraph to a release that speaks a version in the server's range".to_string(),
            Direction::Unknown => "versions do not line up on one side: compare the two ranges and upgrade the side that lacks the other's version".to_string(),
        };
        let sent = if request_dispatched {
            "This request's effects are unknown; do not retry automatically."
        } else {
            "No request was sent."
        };
        format!(
            "{server}; this omnigraph CLI {} speaks {speaks}. The {remedy}. {sent}",
            omnigraph_api_types::build::reported_version(env!("CARGO_PKG_VERSION")),
        )
    }
}

impl ApiContractError {
    fn discovery(status: Option<StatusCode>) -> Self {
        Self {
            error: format!(
                "could not establish {API_VERSION_HEADER} through successful server discovery; this data request was not sent; configure the server root and select the graph separately"
            ),
            code: ErrorCode::ApiContractMismatch,
            http_status: status.map(|status| status.as_u16()),
            request_dispatched: false,
            kind: ContractFailure::DiscoveryFailed,
            missing_capabilities: Vec::new(),
            mismatch: None,
        }
    }

    fn discovery_transport(error: reqwest::Error, transport: &ServerTransport) -> Self {
        // Classify the typed cause instead of rendering its source chain:
        // connector errors can contain URLs or reflected credentials.
        let cause = if error.is_timeout() {
            "server discovery timed out"
        } else if error.is_connect() {
            match transport {
                ServerTransport::Tcp => {
                    "server discovery connection failed (DNS, TCP, proxy, or TLS)"
                }
                #[cfg(unix)]
                ServerTransport::Unix { .. } => "server discovery connection failed (Unix socket)",
            }
        } else {
            "server discovery transport failed"
        };
        Self {
            error: format!(
                "{cause}; could not establish {API_VERSION_HEADER}; this data request was not sent"
            ),
            code: ErrorCode::ApiContractMismatch,
            http_status: error.status().map(|status| status.as_u16()),
            request_dispatched: false,
            kind: ContractFailure::DiscoveryFailed,
            missing_capabilities: Vec::new(),
            mismatch: None,
        }
    }

    /// The server answered with a contract this CLI does not speak.
    fn mismatched(
        status: StatusCode,
        mismatch: ContractMismatch,
        request_dispatched: bool,
    ) -> Self {
        Self {
            error: mismatch.message(request_dispatched),
            code: ErrorCode::ApiContractMismatch,
            http_status: Some(status.as_u16()),
            request_dispatched,
            kind: if request_dispatched {
                ContractFailure::UnknownOutcome
            } else {
                ContractFailure::DiscoveryFailed
            },
            missing_capabilities: Vec::new(),
            mismatch: Some(mismatch),
        }
    }

    /// The server speaks an accepted contract but its declaration lacks a
    /// capability the operation requires. Nothing was sent.
    fn missing(missing: Vec<String>, mismatch: ContractMismatch) -> Self {
        Self {
            error: format!(
                "This server{} does not declare the capabilit{} this command requires: {}. \
                 Upgrade the server to a release that declares {}, or drop the option that needs {}. No request was sent.",
                mismatch
                    .server_release
                    .as_ref()
                    .map_or(String::new(), |release| format!(" (release {release})")),
                if missing.len() == 1 { "y" } else { "ies" },
                missing.join(", "),
                if missing.len() == 1 { "it" } else { "them" },
                if missing.len() == 1 { "it" } else { "them" },
            ),
            code: ErrorCode::ApiContractMismatch,
            http_status: None,
            request_dispatched: false,
            kind: ContractFailure::MissingCapabilities,
            missing_capabilities: missing,
            mismatch: Some(mismatch),
        }
    }

    /// The response was stamped by a build whose capability set differs from the
    /// one discovery read: a mixed fleet answered. The effects are unknown.
    fn other_build(status: StatusCode, build: Option<&str>) -> Self {
        Self {
            error: format!(
                "the response came from {}, whose capability set differs from the one discovered; this request's effects are unknown: settle it from history, do not retry automatically",
                build.map_or("another build".to_string(), |build| format!(
                    "build {build}"
                )),
            ),
            code: ErrorCode::ApiContractMismatch,
            http_status: Some(status.as_u16()),
            request_dispatched: true,
            kind: ContractFailure::UnknownOutcome,
            missing_capabilities: Vec::new(),
            mismatch: None,
        }
    }

    fn response(status: StatusCode) -> Self {
        Self {
            error: format!(
                "server response did not carry exactly the {API_VERSION_HEADER} version this request named; this request's effects are unknown; do not retry automatically"
            ),
            code: ErrorCode::ApiContractMismatch,
            http_status: Some(status.as_u16()),
            request_dispatched: true,
            kind: ContractFailure::UnknownOutcome,
            missing_capabilities: Vec::new(),
            mismatch: None,
        }
    }
}

impl std::fmt::Display for ApiContractError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.error)?;
        if let Some(status) = self.http_status {
            write!(f, " (HTTP {status})")?;
        }
        Ok(())
    }
}

impl std::error::Error for ApiContractError {}

/// The explicit server root owns discovery, including any proxy path prefix.
/// Never derive it from a graph URL: a proxy prefix may itself contain `graphs`.
#[derive(Clone)]
pub(crate) struct GraphHttpClient {
    /// Whether requests carry the managed deadlines of [`RequestDeadline`].
    managed: bool,
    operator_transport: Option<crate::operator_transport::CapturedTransport>,
    client: reqwest::Client,
    transport: ServerTransport,
    health_url: Url,
    /// Why this client's requests carry no credential, attached to a 401
    /// response so its refusal says how to bind one.
    missing_credential: Option<Box<MissingCredential>>,
    /// The actor `--as` asserts, sent as `omnigraph-if-actor` on every
    /// data request, so the server refuses a credential that resolves to
    /// another actor before anything runs.
    expected_actor: Option<String>,
    /// Self-hosted requests retain the selected owner across every composed route.
    /// Managed authority is independent and never uses operator server declarations.
    request_scope: Option<crate::targets::ServerRequestScope>,
    /// A bearer is a bound credential with a lifetime, not only a header value.
    /// Public discovery may outlive its validity.
    credential: Option<crate::credential_sources::AcquiredCredential>,
}

impl GraphHttpClient {
    pub(crate) fn new(server_root: &str) -> Result<Self> {
        Self::with_deadline(server_root, false)
    }

    pub(crate) fn managed(server_root: &str) -> Result<Self> {
        Self::with_deadline(server_root, true)
    }

    /// Capture self-hosted endpoint ownership and anonymous-401 guidance together.
    pub(crate) fn server_target(
        input: &crate::operator::InvocationConfig,
        target: &crate::targets::ResolvedTarget,
    ) -> Result<Self> {
        use crate::targets::{CredentialOwner, ServerAuth, TargetBinding};
        let TargetBinding::Server { endpoint, auth, .. } = &target.binding else {
            bail!("server HTTP transport requires a server target");
        };
        let scope = crate::targets::capture_server_scope(input, auth, endpoint)?;
        let mut client = Self::new(endpoint)?.with_request_scope(scope);
        if matches!(auth, ServerAuth::Anonymous) {
            let request = RequestTarget::of(endpoint, endpoint)?;
            let missing = match input
                .get(&mut std::io::sink())?
                .credential_owner_for(&request)
            {
                Some(CredentialOwner::Anonymous { target }) => {
                    MissingCredential::AnonymousTarget(target.to_owned())
                }
                _ => MissingCredential::Unbound {
                    server_root: endpoint.clone(),
                    config: input.config_path(),
                },
            };
            client = client.with_missing_credential(missing);
        } else {
            let credential = crate::operator_routing::AUTH
                .try_with(|selected| {
                    selected
                        .as_ref()
                        .ok_or_else(|| color_eyre::eyre::eyre!("no frozen credential binding"))?
                        .cached_credential(endpoint)
                })??
                .ok_or_else(|| {
                    color_eyre::eyre::eyre!("selected server credential is unavailable")
                })?;
            client = client.with_credential(credential)?;
        }
        Ok(client)
    }

    /// Every client of one root shares its transport; only the managed JSON
    /// deadlines differ.
    fn build(
        transport: &ServerTransport,
        managed: bool,
        captured: Option<&crate::operator_transport::CapturedTransport>,
    ) -> Result<reqwest::Client> {
        let builder = reqwest::Client::builder()
            .no_proxy()
            .tls_built_in_webpki_certs(false)
            .tls_built_in_native_certs(true)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never());
        let builder = if let Some(captured) = captured {
            captured.apply(builder)?
        } else {
            builder
        };
        let builder = match transport {
            ServerTransport::Tcp => builder,
            // Proxies and DNS do not apply to the socket.
            #[cfg(unix)]
            ServerTransport::Unix { socket, .. } => builder.unix_socket(socket.as_path()),
        };
        let builder = if managed {
            builder
                .connect_timeout(Duration::from_secs(10))
                .timeout(RequestDeadline::Standard.managed())
        } else {
            builder
        };
        Ok(builder.build()?)
    }

    fn with_deadline(server_root: &str, managed: bool) -> Result<Self> {
        let operator_transport = crate::operator_routing::transport(server_root)?;
        let transport = ServerTransport::parse(server_root)?;
        let mut health_url =
            transport.http_url(&crate::helpers::remote_url(server_root, &["healthz"], &[])?)?;
        // Discovery is public. Never propagate URL-embedded basic credentials.
        let _ = health_url.set_username("");
        let _ = health_url.set_password(None);
        Ok(Self {
            managed,
            client: Self::build(&transport, managed, operator_transport.as_ref())?,
            operator_transport,
            transport,
            health_url,
            missing_credential: None,
            expected_actor: None,
            request_scope: None,
            credential: None,
        })
    }

    pub(crate) fn with_credential(
        mut self,
        credential: crate::credential_sources::AcquiredCredential,
    ) -> Result<Self> {
        use crate::credential_sources::{CredentialError, Purpose};
        let binding = credential.request();
        let endpoint = RequestTarget::of(binding.endpoint(), binding.endpoint())?;
        if binding.purpose() != Purpose::Data
            || !RequestTarget::from_sent(&self.transport, &self.health_url).is_under(&endpoint)
        {
            return Err(CredentialError::BindingMismatch.into());
        }
        self.credential = Some(credential);
        Ok(self)
    }

    pub(crate) fn with_request_scope(mut self, scope: crate::targets::ServerRequestScope) -> Self {
        self.request_scope = Some(scope);
        self
    }

    fn validate_scope(&self, url: &Url) -> Result<()> {
        if let Some(scope) = &self.request_scope {
            scope.validate(&RequestTarget::from_sent(&self.transport, url))?;
        }
        Ok(())
    }

    pub(crate) fn with_missing_credential(mut self, missing: MissingCredential) -> Self {
        self.missing_credential = Some(Box::new(missing));
        self
    }

    /// Assert `actor` on every data request this client sends.
    pub(crate) fn with_expected_actor(mut self, actor: Option<&str>) -> Self {
        self.expected_actor = actor.map(str::to_owned);
        self
    }

    /// Blob delivery retains its existing streaming deadline instead of
    /// inheriting the managed JSON request's total thirty-second deadline.
    pub(crate) fn blob_delivery(&self) -> Result<Self> {
        Ok(Self {
            managed: false,
            client: Self::build(&self.transport, false, self.operator_transport.as_ref())?,
            operator_transport: self.operator_transport.clone(),
            transport: self.transport.clone(),
            health_url: self.health_url.clone(),
            missing_credential: self.missing_credential.clone(),
            expected_actor: self.expected_actor.clone(),
            request_scope: self.request_scope.clone(),
            credential: self.credential.clone(),
        })
    }

    /// A request to `url`, composed under this client's root with
    /// [`crate::helpers::remote_url`].
    pub(crate) fn request(&self, method: Method, url: String) -> Result<RequestBuilder> {
        self.request_within(method, url, RequestDeadline::Standard)
    }

    /// [`Self::request`] bounded by `deadline` on a managed transport.
    pub(crate) fn request_within(
        &self,
        method: Method,
        url: String,
        deadline: RequestDeadline,
    ) -> Result<RequestBuilder> {
        let url = self.transport.http_url(&url)?;
        self.validate_scope(&url)?;
        let request = self.client.request(method, url);
        Ok(if self.managed {
            request.timeout(deadline.managed())
        } else {
            request
        })
    }

    pub(crate) async fn send(&self, request: RequestBuilder) -> Result<Response> {
        let (request, discovered) = self.discovered(request).await?;
        let bearer = self.validate_credential(&request)?;
        crate::command_outcome::dispatched(request.method());
        let mut response = self.client.execute(request).await?;
        crate::command_outcome::response(response.status(), response.headers(), bearer.as_deref());
        // Verify after the fact which build answered and in what shape. The
        // request is already sent: no second request, no fallback, and a body
        // that carries no trustworthy stamp is not read as a refusal.
        match served_version(&response) {
            Served::Version(version) if version == discovered.version => {}
            Served::Version(version) => {
                let release = header_text(&response, BUILD_HEADER);
                return Err(ApiContractError::mismatched(
                    response.status(),
                    ContractMismatch::new(Some(version), release, None),
                    true,
                )
                .into());
            }
            Served::Absent => return Err(ApiContractError::response(response.status()).into()),
        }
        if let Some(expected) = &discovered.capabilities_digest
            && header_text(&response, CAPABILITIES_HEADER).as_deref() != Some(expected.as_str())
        {
            return Err(ApiContractError::other_build(
                response.status(),
                header_text(&response, BUILD_HEADER).as_deref(),
            )
            .into());
        }
        if response.status() == StatusCode::UNAUTHORIZED
            && bearer.is_none()
            && let Some(missing) = &self.missing_credential
        {
            response
                .extensions_mut()
                .insert(MissingCredential::clone(missing));
        }
        Ok(response)
    }

    /// Discovery can outlive a credential. Check its exact bearer and
    /// destination immediately before dispatch on both HTTP protocols.
    fn validate_credential(&self, request: &reqwest::Request) -> Result<Option<String>> {
        let bearer = request
            .headers()
            .get(reqwest::header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .map(str::to_owned);
        if let Some(credential) = &self.credential {
            let binding = credential.request();
            let endpoint = RequestTarget::of(binding.endpoint(), binding.endpoint())?;
            if !RequestTarget::from_sent(&self.transport, request.url()).is_under(&endpoint)
                || Some(
                    credential
                        .bearer_for(binding, time::OffsetDateTime::now_utc())?
                        .expose(),
                ) != bearer.as_deref()
            {
                return Err(crate::credential_sources::CredentialError::BindingMismatch.into());
            }
        }
        Ok(bearer)
    }

    /// [`Self::send`] for `/mcp`, which follows the MCP transport instead of
    /// the graph contract: the request is scoped, asserts its actor and is
    /// preceded by discovery as every other is, but the server stamps no
    /// contract header on an MCP answer, so none is required. Every answer,
    /// a 401 included, is the caller's to read.
    pub(crate) async fn send_mcp(&self, request: RequestBuilder) -> Result<Response> {
        let (request, _) = self.discovered(request).await?;
        self.validate_credential(&request)?;
        Ok(self.client.execute(request).await?)
    }

    /// The request with its envelope and actor headers, once its route lies
    /// in the captured scope and a fresh discovery probe established an
    /// envelope version both sides speak. Nothing of the request has been sent
    /// when this fails.
    async fn discovered(&self, request: RequestBuilder) -> Result<(reqwest::Request, Discovered)> {
        let mut request = request;
        if let Some(actor) = &self.expected_actor {
            request = request.header(IF_ACTOR_HEADER, actor);
        }
        let mut request = request.build()?;
        // Validate the exact route before even public discovery. A nested endpoint
        // declaration cannot silently replace the already captured credential owner.
        self.validate_scope(request.url())?;
        self.validate_scope(&self.health_url)?;
        // No bearer and no body consumption. A fresh probe precedes each data
        // request; it is discovery, not a fence against a changed backend.
        let discovery = self
            .client
            .head(self.health_url.clone())
            .timeout(DISCOVERY_TIMEOUT)
            .send()
            .await
            .map_err(|error| ApiContractError::discovery_transport(error, &self.transport))?;
        if !discovery.status().is_success() {
            return Err(ApiContractError::discovery(Some(discovery.status())).into());
        }
        let served = match served_version(&discovery) {
            Served::Version(value) => value,
            Served::Absent => {
                return Err(ApiContractError::discovery(Some(discovery.status())).into());
            }
        };
        let release = header_text(&discovery, BUILD_HEADER);
        // A probe names only the server's highest version. When that is one the
        // CLI speaks and the operation needs no capability, the probe decides.
        // Anything else reads the declaration, once, from one bounded GET.
        let required = self.required_capabilities();
        let direct = CLIENT_API.contains(&served);
        let declared = if direct && required.is_empty() {
            None
        } else {
            self.declared(served).await
        };
        let version = if direct {
            served
        } else {
            // Membership in a range, not equality: a server whose highest
            // version is newer may still admit one the CLI speaks. Only its
            // declaration says so.
            match declared
                .as_ref()
                .and_then(|declared| declared.api.as_ref())
                .and_then(|api| compat::negotiated(CLIENT_API, api))
            {
                Some(version) => version,
                None => {
                    return Err(ApiContractError::mismatched(
                        discovery.status(),
                        ContractMismatch::new(Some(served), release, declared),
                        false,
                    )
                    .into());
                }
            }
        };
        // A server whose declaration is missing or unreadable promises nothing,
        // so a required capability is missing; it is never assumed from the
        // release or from the probe.
        let capabilities_digest = if required.is_empty() {
            None
        } else {
            let have = declared
                .as_ref()
                .and_then(|declared| declared.capabilities.as_deref())
                .unwrap_or_default();
            let missing = compat::missing_capabilities(&required, have);
            if !missing.is_empty() {
                return Err(ApiContractError::missing(
                    missing.into_iter().map(str::to_string).collect(),
                    ContractMismatch::new(Some(served), release, declared),
                )
                .into());
            }
            declared
                .as_ref()
                .and_then(|declared| declared.capabilities_digest.clone())
        };
        request.headers_mut().insert(
            API_VERSION_HEADER,
            reqwest::header::HeaderValue::from_str(&compat::version_text(version))
                .expect("a decimal is a header value"),
        );
        Ok((
            request,
            Discovered {
                version,
                capabilities_digest,
            },
        ))
    }

    /// The capabilities this client's request needs the server to hold. A
    /// request that asserts an actor (`--as`) needs the server to enforce the
    /// assertion; a server that ignores `Omnigraph-If-Actor` would run the
    /// write as the credential's actor.
    fn required_capabilities(&self) -> Vec<&'static str> {
        let mut required = Vec::new();
        if self.expected_actor.is_some() {
            required.push("http.if_actor_header");
        }
        required
    }

    /// The server's declaration from `GET /healthz`, public and
    /// credential-free: one bounded read, validated against the version the
    /// preceding probe saw (`served`), against the stamps of its own response
    /// and against itself. `None` when it cannot be read within the discovery
    /// bound or contradicts itself.
    async fn declared(&self, served: u32) -> Option<ServerDeclaration> {
        let mut response = self
            .client
            .get(self.health_url.clone())
            .timeout(DISCOVERY_TIMEOUT)
            .send()
            .await
            .ok()?;
        if !response.status().is_success() {
            return None;
        }
        match served_version(&response) {
            Served::Version(value) if value == served => {}
            _ => return None,
        }
        let digest = header_text(&response, CAPABILITIES_HEADER);
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.ok()? {
            if body.len() + chunk.len() > DECLARATION_BYTE_LIMIT {
                return None;
            }
            body.extend_from_slice(&chunk);
        }
        let declared: ServerDeclaration = serde_json::from_slice(&body).ok()?;
        declared
            .consistent_with(served, digest.as_deref())
            .then_some(declared)
    }
}

/// What discovery established for one request.
struct Discovered {
    /// The envelope version the request names and the response must carry.
    version: u32,
    /// The capability-set digest of the build discovery read, when the operation
    /// depends on capabilities; the response must carry the same.
    capabilities_digest: Option<String>,
}

enum Served {
    /// Exactly one envelope header, in the canonical spelling, with this value.
    Version(u32),
    /// No header, a repeated one, or one that is not a canonical integer.
    Absent,
}

fn served_version(response: &Response) -> Served {
    let mut values = response.headers().get_all(API_VERSION_HEADER).iter();
    match (values.next(), values.next()) {
        (Some(value), None) => {
            compat::parse_version(value.as_bytes()).map_or(Served::Absent, Served::Version)
        }
        _ => Served::Absent,
    }
}

fn header_text(response: &Response, name: &str) -> Option<String> {
    let mut values = response.headers().get_all(name).iter();
    match (values.next(), values.next()) {
        (Some(value), None) => value.to_str().ok().map(str::to_string),
        _ => None,
    }
}

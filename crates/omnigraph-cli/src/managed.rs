//! Managed control routing (ADR 0052) and offline data credentials (ADR 0053).
//! One resolved target supplies all managed authority for an invocation.

use crate::cli::{Cli, ClusterCommand, ClusterMembersCommand, ClusterRunArgs, Command};
use reqwest::{Client, Method, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::io::{Read, Write};
use std::time::Duration;
use tokio::time::Instant;
use url::Url;

pub(crate) mod args;
mod auth;
mod custody;
pub(crate) mod data;
mod deployment;
mod lifecycle;
mod members;
mod organization;
pub(crate) use auth::{OrganizationChoice, ProfileRegistration, VerifiedIdentity};

/// Managed transports must not render an endpoint's reflected credential.
pub(crate) fn scrub_response_error(text: String, secret: &str) -> String {
    let text = if let Ok(mut value) = serde_json::from_str::<Value>(&text) {
        auth::scrub_value(&mut value, secret);
        value.to_string()
    } else {
        text
    };
    // JSON object keys can reflect credentials too; normalization decodes escapes first.
    text.replace(secret, "[redacted]")
}

const MAX_BODY: usize = 8 * 1024 * 1024;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const POLL_INTERVAL: Duration = Duration::from_secs(2);

type Result<T> = std::result::Result<T, Failure>;

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub(crate) enum AuthRecovery {
    Login,
    WaitForRenewal,
    LoginAtExpiry,
}

/// Only these managed fields accompany a graph error. The command owns its
/// disposition and only the CLI can supply an authentication action.
#[derive(Debug, Serialize)]
pub(crate) struct GraphProblem {
    #[serde(rename = "type")]
    kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    recovery: Option<AuthRecovery>,
    #[serde(skip_serializing_if = "Option::is_none")]
    renewal: Option<Value>,
    #[serde(skip_serializing_if = "serde_json::Map::is_empty")]
    managed_details: serde_json::Map<String, Value>,
}

#[derive(Debug)]
pub(crate) struct Failure {
    auth_recovery: Option<AuthRecovery>,
    body: Value,
    exit: i32,
    /// Trusted transport evidence, kept separate from an endpoint's error body.
    response_status: Option<StatusCode>,
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.body.fmt(f)
    }
}

impl std::error::Error for Failure {}

impl Failure {
    pub(crate) fn graph_problem(&self) -> Option<(String, GraphProblem)> {
        let kind = self.body["type"].as_str()?;
        let detail = self.body["detail"].as_str().unwrap_or(kind);
        // Keep additional diagnostics nested so they cannot supply command fields.
        let mut managed_details = self.body.as_object()?.clone();
        for key in ["type", "title", "detail", "recovery", "disposition"] {
            managed_details.remove(key);
        }
        Some((
            detail.to_owned(),
            GraphProblem {
                kind: kind.to_owned(),
                recovery: self.auth_recovery,
                renewal: managed_details.remove("renewal"),
                managed_details,
            },
        ))
    }

    pub(crate) fn has_auth_recovery(&self) -> bool {
        self.auth_recovery.is_some()
    }

    pub(crate) fn into_document(mut self) -> (Value, i32) {
        if let Some(recovery) = self.auth_recovery {
            self.body["recovery"] = json!(recovery);
        }
        (self.body, self.exit)
    }

    pub(crate) fn emit(
        self,
        json: bool,
        stdout: &mut dyn Write,
        stderr: &mut dyn Write,
    ) -> color_eyre::Result<i32> {
        Output::from_result(Err(self), json, 0).emit(stdout, stderr)
    }

    fn new(kind: &str, detail: &str, exit: i32) -> Self {
        Self {
            body: json!({"type":kind,"title":kind.replace('_', " "),"detail":detail}),
            exit,
            auth_recovery: None,
            response_status: None,
        }
    }
    fn refused(kind: &str, detail: &str) -> Self {
        Self::new(kind, detail, 2)
    }
    fn output_delivery() -> Self {
        Self::new(
            "output_delivery_failed",
            "could not deliver CLI diagnostic",
            1,
        )
    }
    fn protocol() -> Self {
        Self::new(
            "api_response_invalid",
            "the Intent API returned an invalid response",
            1,
        )
    }
}

pub(crate) struct Output {
    body: Value,
    exit: i32,
    json: bool,
    human: Option<String>,
    recovery: Option<Value>,
}

fn session_details(body: &Value) -> Option<String> {
    let data = &body["data"];
    let org = data["account_id"].as_str()?;
    let deadline = data["refresh_expires_at"].as_str()?;
    let deadline =
        time::OffsetDateTime::parse(deadline, &time::format_description::well_known::Rfc3339)
            .map(|value| {
                let utc = value.to_offset(time::UtcOffset::UTC);
                format!(
                    "{} {:02}:{:02}:{:02} UTC",
                    utc.date(),
                    utc.hour(),
                    utc.minute(),
                    utc.second()
                )
            })
            .unwrap_or_else(|_| deadline.to_owned());
    Some(format!(
        "Organization  {org}\nSign-in ends  {deadline}\nThe CLI renews access as needed until then.\n"
    ))
}

impl Output {
    pub(crate) fn render_login(&mut self, label: &str) {
        if !self.json
            && self.exit == 0
            && let Some(details) = session_details(&self.body)
        {
            self.human = Some(format!("Signed in to {label}\n{details}"));
        }
    }

    pub(crate) fn render_logout(&mut self, label: &str) {
        if self.json || self.exit != 0 {
            return;
        }
        let remote = if self.body["data"]["provider_revocation_confirmed"] == true {
            "Remote revocation confirmed."
        } else {
            "Remote revocation unconfirmed."
        };
        self.human = Some(format!("Signed out of {label} locally. {remote}\n"));
    }

    fn from_result(result: Result<Value>, json: bool, exit: i32) -> Self {
        match result {
            Ok(body) => Self {
                body,
                exit,
                json,
                human: None,
                recovery: None,
            },
            Err(err) => {
                let (body, exit) = err.into_document();
                Self {
                    exit,
                    body,
                    json,
                    human: None,
                    recovery: None,
                }
            }
        }
    }

    pub(crate) fn emit(
        self,
        stdout: &mut dyn Write,
        stderr: &mut dyn Write,
    ) -> color_eyre::Result<i32> {
        let delivered = (|| -> color_eyre::Result<()> {
            if self.json {
                writeln!(stdout, "{}", serde_json::to_string(&self.body)?)?;
                stdout.flush()?;
            } else if let Some(human) = &self.human {
                write!(stdout, "{human}")?;
                stdout.flush()?;
            } else if let Some(detail) = self.body.get("detail").and_then(Value::as_str) {
                writeln!(
                    stderr,
                    "{}: {detail}",
                    self.body["type"].as_str().unwrap_or("error")
                )?;
                for field in [
                    "accepted_preview",
                    "accepted_deployment",
                    "requested_deployment_id",
                    "submission",
                    "idempotency_key",
                ] {
                    if let Some(value) = self.body.get(field) {
                        writeln!(stderr, "{field}: {value}")?;
                    }
                }
                if self.body["type"] == "output_delivery_failed" {
                    let recovery = recovery_evidence(&self.body);
                    for field in ["accepted_operation", "idempotency_key", "original_error"] {
                        if field == "idempotency_key" && self.body.get(field).is_some() {
                            continue;
                        }
                        if let Some(value) = recovery.get(field) {
                            writeln!(stderr, "{field}: {value}")?;
                        }
                    }
                }
                stderr.flush()?;
            } else {
                writeln!(stdout, "{}", serde_json::to_string_pretty(&self.body)?)?;
                stdout.flush()?;
            }
            Ok(())
        })();
        if let Err(mut error) = delivered {
            // Only this branch has left stdout untouched. An accepted operation
            // still needs a recoverable identity when its diagnostic sink fails.
            if !self.json && self.human.is_none() && self.body["detail"].is_string() {
                if let Some(recovery) = accepted_recovery_output(&self.body, self.recovery.as_ref())
                {
                    let delivered = (|| -> color_eyre::Result<()> {
                        writeln!(stdout, "{}", serde_json::to_string(&recovery)?)?;
                        stdout.flush()?;
                        Ok(())
                    })();
                    match delivered {
                        Ok(()) => return Ok(1),
                        Err(failure) => {
                            error = error.wrap_err(format!(
                                "stdout recovery delivery also failed: {failure}"
                            ));
                        }
                    }
                }
            }
            let mut evidence = recovery_evidence(&self.body);
            if let Some(recovery) = &self.recovery {
                evidence["request"] = recovery.clone();
            }
            return Err(error.wrap_err(format!(
                "managed output delivery failed (result exit {}): {}",
                self.exit, evidence
            )));
        }
        Ok(self.exit)
    }
}

/// A fallback record contains only accepted identities and an existing key:
/// never reflected error text, request bodies, source exports or token fields.
fn accepted_recovery_output(body: &Value, recovery: Option<&Value>) -> Option<Value> {
    let mut output = Failure::output_delivery().body;
    let mut accepted = false;
    for (name, fields) in [
        ("accepted_preview", &["preview_id", "revision"][..]),
        (
            "accepted_deployment",
            &["deployment_id", "native_deployment_id", "preview_id"][..],
        ),
        (
            "accepted_operation",
            &["cluster_id", "incarnation", "operation_id", "kind"][..],
        ),
    ] {
        let identity: Option<serde_json::Map<String, Value>> = fields
            .iter()
            .map(|field| {
                body.get(name)?
                    .get(*field)?
                    .as_str()
                    .filter(|value| {
                        !value.is_empty()
                            && value.len() <= 256
                            && !value.chars().any(char::is_control)
                    })
                    .map(|value| ((*field).to_owned(), json!(value)))
            })
            .collect();
        if let Some(identity) = identity {
            output[name] = Value::Object(identity);
            accepted = true;
        }
    }
    if !accepted {
        return None;
    }
    for source in [Some(body), body.get("submission"), recovery]
        .into_iter()
        .flatten()
    {
        if let Some(key) = source
            .get("idempotency_key")
            .and_then(Value::as_str)
            .filter(|key| {
                !key.is_empty()
                    && key.len() <= 256
                    && key.bytes().all(|byte| byte.is_ascii_graphic())
            })
        {
            output["idempotency_key"] = json!(key);
            break;
        }
    }
    Some(output)
}

/// Keep recovery facts if the selected stream cannot deliver the result. Do
/// not copy source-export contents, human display text, or credential extras
/// into an error that the process may subsequently report on another stream.
fn recovery_evidence(body: &Value) -> Value {
    let mut evidence = json!({});
    for field in [
        "type",
        "title",
        "detail",
        "accepted_operation",
        "accepted_preview",
        "accepted_deployment",
        "requested_deployment_id",
        "operation_id",
        "submission",
        "idempotency_key",
    ] {
        if let Some(value) = body.get(field) {
            evidence[field] = value.clone();
        }
    }
    if let Some(original) = body.get("original_error") {
        evidence["original_error"] = recovery_evidence(original);
    }
    for field in [
        "cluster_id",
        "incarnation",
        "operation_id",
        "kind",
        "state",
        "deployment_id",
        "native_deployment_id",
        "preview_id",
        "revision",
        "delivery",
        "archive",
        "native_result_status",
        "principal_id",
        "account_id",
        "expires_at",
        "logged_out",
        "local_credential_removed",
        "revocation_performed",
    ] {
        if let Some(value) = body.get("data").and_then(|data| data.get(field)) {
            evidence["data"][field] = value.clone();
        }
    }
    evidence
}

fn write_diagnostic(stderr: &mut dyn Write, message: std::fmt::Arguments<'_>) -> Result<()> {
    stderr
        .write_fmt(message)
        .and_then(|()| stderr.flush())
        .map_err(|_| Failure::output_delivery())
}

/// The operator-owned managed destination, captured before any authentication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Binding {
    pub(crate) api: String,
    pub(crate) organization_id: Option<String>,
    pub(crate) cluster: Option<ClusterBinding>,
    pub(crate) control_auth: ControlAuth,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ClusterBinding {
    pub(crate) cluster_id: String,
    pub(crate) cluster_incarnation: String,
    pub(crate) endpoint: Option<String>,
    pub(crate) default_graph: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum ControlAuth {
    HumanDevice,
    AutomationEnv,
}

/// Complete cluster authority. Never read from a project or refreshed in flight.
#[derive(Debug, Clone)]
struct Context {
    cluster: String,
    incarnation: String,
    api: String,
    organization_id: String,
    endpoint: Option<String>,
    #[cfg(test)]
    default_graph: Option<String>,
    control_auth: ControlAuth,
}

impl Binding {
    fn organization(&self) -> Result<&str> {
        self.organization_id.as_deref().ok_or_else(|| {
            Failure::refused(
                "organization_required",
                "complete the target's organization_id from login output before this operation",
            )
        })
    }

    fn account(&self) -> Result<()> {
        self.organization()?;
        if self.cluster.is_some() {
            return Err(Failure::refused(
                "managed_account_required",
                "this command requires a managed account target",
            ));
        }
        Ok(())
    }

    fn context(&self) -> Result<Context> {
        let organization_id = self.organization()?.to_owned();
        let cluster = self.cluster.as_ref().ok_or_else(|| {
            Failure::refused(
                "managed_cluster_required",
                "this command requires a managed cluster target",
            )
        })?;
        Ok(Context {
            cluster: cluster.cluster_id.clone(),
            incarnation: cluster.cluster_incarnation.clone(),
            api: self.api.clone(),
            organization_id,
            endpoint: cluster.endpoint.clone(),
            #[cfg(test)]
            default_graph: cluster.default_graph.clone(),
            control_auth: self.control_auth,
        })
    }

    async fn client(&self) -> Result<Api> {
        Api::authenticated(
            self.api.clone(),
            Some(self.organization()?),
            self.control_auth,
        )
        .await
    }
}

pub(crate) fn clear_profile_data() -> color_eyre::Result<()> {
    auth::clear_data().map_err(color_eyre::Report::from)
}

pub(crate) fn credential_status(binding: &Binding) -> Value {
    auth::local_status(&binding.api, binding.organization_id.as_deref())
}

pub(crate) async fn credential_lock() -> color_eyre::Result<auth::LockGuard> {
    auth::cache_lock("static-credential-edit")
        .await
        .map_err(color_eyre::Report::from)
}

pub(crate) async fn export_credential(binding: &Binding) -> color_eyre::Result<String> {
    if binding.cluster.is_some() {
        let client = data::resource(binding, None).await?;
        if let crate::client::GraphClient::Remote {
            token: Some(token), ..
        } = client
        {
            return Ok(token);
        }
        color_eyre::eyre::bail!("managed exchange returned no credential");
    }
    let selected = auth::select(
        &binding.api,
        binding.organization_id.as_deref(),
        binding.control_auth,
    )
    .await?;
    selected
        .credential(&binding.api)
        .await
        .map_err(color_eyre::Report::from)
}

fn attested_endpoint(row: &Value) -> Result<Option<String>> {
    match row.get("data_endpoint") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(endpoint)) => {
            let canonical = canonical_origin(endpoint)?;
            if !canonical.starts_with("https://") {
                return Err(Failure::protocol());
            }
            Ok(Some(format!("{canonical}/")))
        }
        Some(_) => Err(Failure::protocol()),
    }
}

pub(crate) async fn register_target(
    binding: &Binding,
    profile: &str,
    cluster: &str,
) -> Result<crate::operator_schema::Target> {
    cluster_identifier(cluster)?;
    let api = binding.client().await?;
    let body = api.request(Method::GET, "/v1/clusters", None, None).await?;
    target_from_listing(binding, profile, cluster, &body)
}

fn target_from_listing(
    binding: &Binding,
    profile: &str,
    cluster: &str,
    body: &Value,
) -> Result<crate::operator_schema::Target> {
    cluster_identifier(cluster)?;
    let rows = body["data"]["clusters"]
        .as_array()
        .ok_or_else(Failure::protocol)?;
    let mut matches = rows
        .iter()
        .filter(|row| row["cluster_id"].as_str() == Some(cluster));
    let row = matches.next().ok_or_else(|| {
        Failure::refused(
            "cluster_not_found",
            "cluster not found in selected organization",
        )
    })?;
    if matches.next().is_some() {
        return Err(Failure::protocol());
    }
    let incarnation = row["incarnation"].as_str().ok_or_else(Failure::protocol)?;
    cluster_identifier(incarnation)?;
    if let Some(existing) = &binding.cluster {
        if existing.cluster_id != cluster || existing.cluster_incarnation != incarnation {
            return Err(Failure::refused(
                "target_mismatch",
                "registration refresh cannot change the cluster incarnation",
            ));
        }
    }
    let endpoint = attested_endpoint(row)?;
    Ok(crate::operator_schema::Target::Managed {
        profile: profile.into(),
        cluster_id: cluster.into(),
        cluster_incarnation: incarnation.into(),
        endpoint,
        transport: None,
        default_graph: None,
    })
}

impl Context {
    fn verify(&self, body: &Value) -> Result<()> {
        cluster_matches(body, &self.cluster)?;
        if body.pointer("/meta/incarnation").and_then(Value::as_str)
            != Some(self.incarnation.as_str())
        {
            return Err(Failure::refused(
                "target_mismatch",
                "the response belongs to another cluster incarnation",
            ));
        }
        Ok(())
    }

    async fn client(&self) -> Result<Api> {
        let mut api = Api::authenticated(
            self.api.clone(),
            Some(&self.organization_id),
            self.control_auth,
        )
        .await?;
        api.cluster = Some((self.cluster.clone(), self.incarnation.clone()));
        Ok(api)
    }
}

/// Only exact loopback hosts may use HTTP. Url parsing canonicalizes DNS
/// case and default ports; rejecting every non-origin component prevents a
/// stored token from being attached to a caller-supplied path or userinfo.
fn canonical_origin(input: &str) -> Result<String> {
    let invalid = || {
        Failure::refused(
            "api_origin_invalid",
            "the target API must be an HTTPS origin (HTTP is allowed only for localhost, 127.0.0.1, or [::1])",
        )
    };
    let url = Url::parse(input).map_err(|_| invalid())?;
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.host().is_none()
        || !(url.scheme() == "https"
            || (url.scheme() == "http"
                && matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"))))
    {
        return Err(invalid());
    }
    Ok(url.as_str().trim_end_matches('/').to_owned())
}

fn identifier(value: &str) -> Result<()> {
    if !crate::helpers::valid_managed_identifier(value, 256) {
        return Err(Failure::refused(
            "identifier_invalid",
            "cluster and operation ids contain 1–256 ASCII letters, digits, hyphens, or underscores",
        ));
    }
    Ok(())
}

fn organization_id(value: &str) -> Result<()> {
    if !omnigraph_config::is_managed_id(value) {
        return Err(Failure::refused(
            "organization_invalid",
            &format!(
                "organization IDs contain 1–{} ASCII letters, digits, underscores, or hyphens",
                omnigraph_config::MANAGED_ID_MAX_LEN
            ),
        ));
    }
    Ok(())
}

/// A cluster's or incarnation's id, by the rule the operator file holds it to.
fn cluster_identifier(value: &str) -> Result<()> {
    if !omnigraph_config::is_managed_id(value) {
        return Err(Failure::refused(
            "identifier_invalid",
            &format!(
                "cluster and incarnation ids contain 1–{} ASCII letters, digits, hyphens, or \
                 underscores",
                omnigraph_config::MANAGED_ID_MAX_LEN
            ),
        ));
    }
    Ok(())
}

/// Service permissions are bounded display facts, never client-side authority.
fn validate_service_permissions(permissions: &[String]) -> Result<()> {
    if permissions.len() > 256
        || permissions
            .iter()
            .any(|permission| !crate::helpers::valid_managed_identifier(permission, 128))
        || permissions.windows(2).any(|pair| pair[0] >= pair[1])
    {
        return Err(Failure::protocol());
    }
    Ok(())
}

fn provider_timestamp(value: &str) -> Result<time::OffsetDateTime> {
    if value.len() > 64 {
        return Err(Failure::protocol());
    }
    time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339)
        .map_err(|_| Failure::protocol())
}

/// Validate the original observation window, without turning display data into a permit.
fn provider_observation(observed_at: &str, expires_at: &str) -> Result<()> {
    let observed = provider_timestamp(observed_at)?;
    let expires = provider_timestamp(expires_at)?;
    if expires <= observed || expires - observed > time::Duration::seconds(30) {
        return Err(Failure::protocol());
    }
    Ok(())
}

struct Api {
    client: Client,
    origin: String,
    token: Option<String>,
    credential: Option<crate::credential_sources::AcquiredCredential>,
    selection: Option<auth::Selection>,
    cluster: Option<(String, String)>,
}

struct Response {
    status: StatusCode,
    body: Value,
    retry_after: Vec<reqwest::header::HeaderValue>,
}

impl Response {
    fn into_result(self) -> Result<Value> {
        if self.status.is_success() {
            Ok(self.body)
        } else {
            Err(Failure {
                body: self.body,
                auth_recovery: None,
                response_status: Some(self.status),
                exit: if self.status.is_client_error() { 2 } else { 1 },
            })
        }
    }
}

struct ResponseLimits {
    timeout: Duration,
    max_body: usize,
    /// The one `data` field a successful response keeps verbatim, exempt from
    /// credential scrubbing: exact source files, or a secret disclosed once.
    preserved: Option<&'static str>,
    observe_status: bool,
}

impl Api {
    fn url(&self, path: &str) -> Result<Url> {
        let raw_path = path.split('?').next().unwrap_or_default();
        let lower = raw_path.to_ascii_lowercase();
        if !path.starts_with("/v1/")
            || raw_path.contains('\\')
            || raw_path
                .split('/')
                .any(|segment| matches!(segment, "." | ".."))
            || ["%2e", "%2f", "%5c", "%25"]
                .iter()
                .any(|encoding| lower.contains(encoding))
        {
            return Err(Failure::refused(
                "request_scope_invalid",
                "control request must remain inside the selected API route",
            ));
        }
        let base = Url::parse(&format!("{}/", self.origin.trim_end_matches('/')))
            .map_err(|_| Failure::protocol())?;
        let url = base.join(&path[1..]).map_err(|_| Failure::protocol())?;
        let root = crate::graph_http::RequestTarget::of(base.as_str(), base.as_str())
            .map_err(|_| Failure::protocol())?;
        let request = crate::graph_http::RequestTarget::of(base.as_str(), url.as_str())
            .map_err(|_| Failure::protocol())?;
        if !request.is_under(&root) {
            return Err(Failure::protocol());
        }
        Ok(url)
    }
    fn new(origin: String, token: Option<String>) -> Result<Self> {
        let client = crate::operator_routing::http_builder(&origin)
            .map_err(|_| {
                Failure::refused(
                    "transport_invalid",
                    "selected control transport could not be captured",
                )
            })?
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .connect_timeout(REQUEST_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|_| {
                Failure::new(
                    "transport_failed",
                    "could not initialize the Intent API client",
                    1,
                )
            })?;
        Ok(Self {
            client,
            origin,
            token,
            credential: None,
            selection: None,
            cluster: None,
        })
    }

    fn with_credential(
        origin: String,
        credential: crate::credential_sources::AcquiredCredential,
    ) -> Result<Self> {
        let mut api = Self::new(origin, None)?;
        api.credential = Some(credential);
        Ok(api)
    }

    async fn authenticated(
        origin: String,
        organization: Option<&str>,
        mechanism: ControlAuth,
    ) -> Result<Self> {
        let selection = auth::select(&origin, organization, mechanism).await?;
        let mut api = Self::new(origin, None)?;
        api.selection = Some(selection);
        Ok(api)
    }

    fn account_id(&self) -> Result<&str> {
        self.selection
            .as_ref()
            .map(|s| s.account_id.as_str())
            .ok_or_else(Failure::protocol)
    }

    fn matches_principal(&self, principal: &str, account: &str) -> Result<()> {
        if self
            .selection
            .as_ref()
            .is_none_or(|s| s.account_id != account || s.principal_id != principal)
        {
            return Err(Failure::refused(
                "session_identity_mismatch",
                "the API identity changed during this invocation",
            ));
        }
        Ok(())
    }

    async fn raw(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        key: Option<&str>,
    ) -> Result<Response> {
        self.raw_with_timeout(method, path, body, key, REQUEST_TIMEOUT)
            .await
    }

    async fn raw_with_timeout(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        key: Option<&str>,
        timeout: Duration,
    ) -> Result<Response> {
        self.raw_bounded(
            method,
            path,
            body,
            key,
            ResponseLimits {
                timeout,
                max_body: MAX_BODY,
                preserved: None,
                observe_status: false,
            },
        )
        .await
    }

    async fn operation_status(&self, id: &str) -> Result<Response> {
        identifier(id)?;
        self.raw_bounded(
            Method::GET,
            &format!("/v1/operations/{id}"),
            None,
            None,
            ResponseLimits {
                timeout: REQUEST_TIMEOUT,
                max_body: MAX_BODY,
                preserved: None,
                observe_status: true,
            },
        )
        .await
    }

    async fn raw_bounded(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        key: Option<&str>,
        limits: ResponseLimits,
    ) -> Result<Response> {
        let ResponseLimits {
            timeout,
            max_body,
            preserved,
            observe_status,
        } = limits;
        let session_check = path == "/v1/auth/session";
        if observe_status
            && (method != Method::GET
                || !(session_check
                    || path
                        .strip_prefix("/v1/operations/")
                        .is_some_and(|id| identifier(id).is_ok())))
        {
            return Err(Failure::protocol());
        }
        let read_only = method == Method::GET;
        let url = self.url(path)?;
        let mut request = self.client.request(method, url).timeout(timeout);
        if let Some(key) = key {
            request = request.header("Idempotency-Key", key);
        }
        if let Some(body) = body {
            request = request.json(body);
        }
        // Serialization may take time. Check the captured credential only once
        // the request is ready, without rereading its external source.
        let token = if let Some(selection) = &self.selection {
            Some(Box::pin(selection.credential(&self.origin)).await?)
        } else if let Some(credential) = &self.credential {
            Some(auth::acquired_bearer(credential, &self.origin)?.to_owned())
        } else {
            self.token.clone()
        };
        if let Some(token) = &token {
            let mut value = reqwest::header::HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|_| {
                    Failure::refused("credential_invalid", "the managed credential is invalid")
                })?;
            value.set_sensitive(true);
            request = request.header(reqwest::header::AUTHORIZATION, value);
        }
        let transport = || {
            if observe_status && session_check {
                return auth::verification_unavailable();
            }
            let hint = if read_only {
                ""
            } else {
                "; a submitted operation may still exist; retain the original request and inspect its exact ID"
            };
            Failure::new(
                "transport_failed",
                &format!(
                    "managed API request failed or exceeded its {}-second deadline{hint}",
                    timeout.as_secs()
                ),
                1,
            )
        };
        let mut response = request.send().await.map_err(|_| transport())?;
        let status = response.status();
        let retry_after = response
            .headers()
            .get_all(reqwest::header::RETRY_AFTER)
            .iter()
            .cloned()
            .collect();
        // A gateway can return HTML or close the body. These read-only observers
        // can pace another GET from the HTTP status and Retry-After alone.
        let unavailable = if observe_status
            && session_check
            && matches!(status.as_u16(), 408 | 429 | 500..=599)
        {
            Some(auth::verification_unavailable())
        } else if observe_status && !session_check && lifecycle::transient_status(status) {
            Some(Failure::new(
                "operation_status_unavailable",
                "the operation status is temporarily unavailable",
                1,
            ))
        } else {
            None
        };
        if let Some(failure) = unavailable {
            return Ok(Response {
                status,
                body: failure.body,
                retry_after,
            });
        }
        if status.is_redirection() {
            return Err(Failure::new(
                "api_redirect_refused",
                "Intent API redirects are not followed",
                1,
            ));
        }
        if response
            .content_length()
            .is_some_and(|n| n > max_body as u64)
        {
            return Err(Failure::new(
                "api_response_too_large",
                &format!(
                    "Intent API response exceeds {} MiB",
                    max_body / (1024 * 1024)
                ),
                1,
            ));
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| {
            let mut failure = transport();
            if observe_status {
                failure.response_status = Some(status);
            }
            failure
        })? {
            if chunk.len() > max_body.saturating_sub(bytes.len()) {
                return Err(Failure::new(
                    "api_response_too_large",
                    &format!(
                        "Intent API response exceeds {} MiB",
                        max_body / (1024 * 1024)
                    ),
                    1,
                ));
            }
            bytes.extend_from_slice(&chunk);
        }
        let mut body: Value = serde_json::from_slice(&bytes).map_err(|_| Failure::protocol())?;
        if let Some(token) = &token {
            // A preserved field is byte-exact, but reflected credentials in the
            // remaining metadata and in every error must still be redacted.
            let kept = preserved.filter(|_| status.is_success()).and_then(|field| {
                let value = body
                    .get_mut("data")
                    .and_then(Value::as_object_mut)?
                    .remove(field)?;
                Some((field, value))
            });
            auth::scrub_value(&mut body, token);
            if let Some((field, value)) = kept {
                body["data"][field] = value;
            }
        }
        let validate = || -> Result<()> {
            if status.is_success() {
                if !body.get("data").is_some_and(Value::is_object)
                    || !body.get("meta").is_some_and(Value::is_object)
                {
                    return Err(Failure::protocol());
                }
            } else if !body.get("type").is_some_and(Value::is_string) {
                return Err(Failure::protocol());
            }
            if status.is_success()
                && let Some((cluster, incarnation)) = &self.cluster
            {
                cluster_matches(&body, cluster)?;
                if body.pointer("/meta/incarnation").and_then(Value::as_str)
                    != Some(incarnation.as_str())
                {
                    return Err(Failure::refused(
                        "target_mismatch",
                        "the response belongs to another cluster incarnation",
                    ));
                }
            }
            Ok(())
        };
        validate().map_err(|mut error| {
            error.response_status = Some(status);
            error
        })?;
        Ok(Response {
            status,
            body,
            retry_after,
        })
    }

    async fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        key: Option<&str>,
    ) -> Result<Value> {
        self.request_with_timeout(method, path, body, key, REQUEST_TIMEOUT)
            .await
    }

    async fn request_with_timeout(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        key: Option<&str>,
        timeout: Duration,
    ) -> Result<Value> {
        self.raw_with_timeout(method, path, body, key, timeout)
            .await?
            .into_result()
    }
}

fn cluster_matches(body: &Value, cluster: &str) -> Result<()> {
    if body.pointer("/meta/cluster_id").and_then(Value::as_str) != Some(cluster) {
        return Err(Failure::refused(
            "context_mismatch",
            "the API response belongs to another cluster",
        ));
    }
    Ok(())
}

fn idempotency_key(value: Option<&str>, stderr: &mut dyn Write) -> Result<String> {
    let key = value.map_or_else(|| uuid::Uuid::new_v4().to_string(), str::to_string);
    if key.is_empty() || key.len() > 256 || !key.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(Failure::refused(
            "idempotency_key_invalid",
            "idempotency keys must contain 1–256 printable ASCII characters without spaces",
        ));
    }
    write_diagnostic(stderr, format_args!("Idempotency-Key: {key}\n")).map_err(|mut error| {
        error.body["idempotency_key"] = json!(key);
        error
    })?;
    Ok(key)
}

fn command_json(command: &ClusterCommand) -> bool {
    match command {
        ClusterCommand::Plan { json, .. }
        | ClusterCommand::Apply { json, .. }
        | ClusterCommand::Status { json, .. }
        | ClusterCommand::Operation { json, .. }
        | ClusterCommand::History { json, .. }
        | ClusterCommand::Cancel { json, .. }
        | ClusterCommand::Token { json, .. }
        | ClusterCommand::Create { json, .. }
        | ClusterCommand::List { json, .. }
        | ClusterCommand::Pull { json, .. }
        | ClusterCommand::Delete { json, .. }
        | ClusterCommand::UndoDelete { json, .. }
        | ClusterCommand::Push { json, .. } => *json,
        ClusterCommand::Members {
            command: ClusterMembersCommand::List { json },
        } => *json,
        _ => false,
    }
}

fn reject_scope(cli: &Cli) -> Result<()> {
    if cli.as_actor.is_some() || cli.graph.is_some() {
        return Err(Failure::refused(
            "managed_scope_conflict",
            "managed control operations use the target's authenticated identity; --as and --graph do not apply",
        ));
    }
    Ok(())
}

async fn cluster_command(
    cli: &Cli,
    context: &Context,
    command: &ClusterCommand,
    stderr: &mut dyn Write,
) -> Result<(Value, i32)> {
    if let ClusterCommand::Token { ttl, clear, .. } = command {
        return data::token(cli, context, *ttl, *clear)
            .await
            .map(|body| (body, 0));
    }
    let api = context.client().await?;
    deployment::dispatch(&api, context, command, stderr).await
}

/// Refuse, before anything writes, a client secret destination that another
/// output of this invocation would replace. Returns the refusal and whether
/// it should render as JSON.
pub(crate) fn output_collision(
    cli: &Cli,
    input: &crate::operator::InvocationConfig,
) -> Option<(Failure, bool)> {
    match &cli.command {
        Command::Organization { args, command } => {
            organization::output_collision(command, input, cli.stats.as_deref())
                .map(|failure| (failure, args.json))
        }
        _ => None,
    }
}

/// Only a resolved managed target enters this dispatcher; project folders never route.
pub(crate) async fn dispatch(
    cli: &Cli,
    binding: &Binding,
    input: &crate::operator::InvocationConfig,
    prompt: &mut crate::input::Input<'_>,
    stderr: &mut dyn Write,
) -> Option<Output> {
    match &cli.command {
        Command::Organization { args, command } => {
            if let Err(error) = reject_scope(cli).and_then(|()| binding.account()) {
                return Some(Output::from_result(Err(error), args.json, 2));
            }
            Some(
                organization::dispatch(
                    organization::Invocation {
                        input,
                        binding,
                        profile: cli.profile.as_deref(),
                        yes: cli.yes,
                        prompt,
                    },
                    args,
                    command,
                    stderr,
                )
                .await,
            )
        }
        Command::Login {
            json,
            replace_principal,
            ..
        } => {
            let result = async {
                reject_scope(cli)?;
                if binding.control_auth != ControlAuth::HumanDevice {
                    return Err(Failure::refused(
                        "authentication_mode_conflict",
                        "automation targets cannot alter human login sessions",
                    ));
                }
                if binding.cluster.is_some() {
                    binding.organization()?;
                }
                auth::login_replacing(
                    binding.api.clone(),
                    binding.organization_id.as_deref(),
                    replace_principal.as_deref(),
                    stderr,
                )
                .await
            }
            .await;
            Some(Output::from_result(result, *json, 0))
        }
        Command::Logout { json, .. } => {
            let result = async {
                reject_scope(cli)?;
                let organization = binding.organization()?;
                if binding.control_auth != ControlAuth::HumanDevice {
                    return Err(Failure::refused(
                        "authentication_mode_conflict",
                        "automation targets cannot alter human login sessions",
                    ));
                }
                if let Some(profile) = crate::operator_routing::AUTH
                    .try_with(Clone::clone)
                    .ok()
                    .flatten()
                {
                    profile.invalidate().map_err(|_| {
                        Failure::refused(
                            "credential_custody_failed",
                            "could not invalidate the selected profile cache generation",
                        )
                    })?;
                }
                auth::logout(binding.api.clone(), Some(organization)).await
            }
            .await;
            Some(Output::from_result(result, *json, 0))
        }
        Command::Cluster { command } => {
            let json = command_json(command);
            let scope = match command {
                ClusterCommand::Token { ttl, clear, .. } => data::token_scope(cli, *ttl, *clear),
                _ => reject_scope(cli),
            };
            if let Err(error) = scope {
                return Some(Output::from_result(Err(error), json, 2));
            }
            if let ClusterCommand::Plan {
                config: Some(_), ..
            }
            | ClusterCommand::Apply {
                config: Some(_), ..
            } = command
            {
                return Some(Output::from_result(
                    Err(Failure::refused(
                        "managed_source_conflict",
                        "managed plan/apply use pushed source; omit --config and use cluster push for local changes",
                    )),
                    json,
                    2,
                ));
            }
            if lifecycle::handles(command) {
                return Some(
                    match lifecycle::dispatch(binding, input, command, stderr).await {
                        Ok((body, exit)) => Output::from_result(Ok(body), json, exit),
                        Err(error) => Output::from_result(Err(error), json, 1),
                    },
                );
            }
            let context = match binding.context() {
                Ok(context) => context,
                Err(error) => return Some(Output::from_result(Err(error), json, 2)),
            };
            if matches!(command, ClusterCommand::Members { .. }) {
                return Some(members::list(&context, json).await);
            }
            let result = cluster_command(cli, &context, command, stderr).await;
            Some(match result {
                Ok((body, exit)) => {
                    let mut output = Output::from_result(Ok(body), json, exit);
                    if !json && exit == 1 && matches!(command, ClusterCommand::Plan { .. }) {
                        output.human = deployment::human_failure(&output.body);
                    }
                    output
                }
                Err(error) => Output::from_result(Err(error), json, 1),
            })
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests;

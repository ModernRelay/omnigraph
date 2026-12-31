use super::*;
use crate::managed_http_fixture::{IntentApiFixture, IntentReply};
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use workos::transport::{HttpRequest, HttpResponse, HttpTransport, TransportError};

fn automation_credential(
    origin: &str,
    token: &str,
) -> crate::credential_sources::AcquiredCredential {
    use crate::credential_sources::{CredentialRequest, OwnerBinding, OwnerKind, Purpose};
    let owner = OwnerBinding::new(
        OwnerKind::Profile,
        "test-owner".into(),
        "test-auth".into(),
        origin.into(),
        Some("org_test".into()),
    )
    .unwrap();
    let request =
        CredentialRequest::new(owner, Purpose::Control, origin.into(), None, None).unwrap();
    crate::credential_sources::acquire_environment_with(&request, "TEST_TOKEN", |_| {
        Some(token.into())
    })
    .unwrap()
}

#[test]
fn status_reports_unknown_without_requesting_keychain_custody() {
    assert_eq!(
        local_status("https://api.example/prefix", Some("org_test"))["availability"],
        "unknown"
    );
}

#[tokio::test]
async fn selected_control_token_matches_the_canonical_prefixed_route() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("token"), "declared-token\n").unwrap();
    std::fs::write(directory.path().join("config.yaml"), "version: 1\nprofiles:\n  work:\n    api: https://api.example/prefix/\n    organization_id: org_test\n    auth: {provider: token, source: {file: ./token}}\n").unwrap();
    let input = crate::operator::InvocationConfig::at(Some(directory.path().to_owned()), None);
    let cli =
        crate::invocation::parse_from(["omnigraph", "credentials", "status", "--profile", "work"])
            .unwrap()
            .cli;
    let target = crate::scope::resolve(&cli, &input, directory.path(), false, &mut Vec::new())
        .unwrap()
        .unwrap();
    let auth = crate::operator_routing::authentication(&cli, &input, Some(&target)).unwrap();
    crate::operator_routing::AUTH
        .scope(auth, async {
            assert_eq!(
                configured_token("https://api.example/prefix")
                    .await
                    .unwrap()
                    .as_ref()
                    .map(
                        |credential| acquired_bearer(credential, "https://api.example/prefix")
                            .unwrap()
                    ),
                Some("declared-token")
            );
            assert_eq!(
                configured_token("https://api.example/prefix/")
                    .await
                    .unwrap()
                    .as_ref()
                    .map(
                        |credential| acquired_bearer(credential, "https://api.example/prefix/")
                            .unwrap()
                    ),
                Some("declared-token")
            );
            assert!(
                configured_token("https://api.example/sibling")
                    .await
                    .is_err()
            );
        })
        .await;
}

#[cfg(unix)]
#[tokio::test]
async fn automation_credential_expiry_is_rechecked_before_each_control_request() {
    let directory = tempfile::tempdir().unwrap();
    let api = IntentApiFixture::new(vec![
        metadata(120, "principal_one"),
        IntentReply::json(200, json!({"data": {}, "meta": {}})),
        IntentReply::json(
            200,
            json!({"data": {"unexpected": "mutation dispatched"}, "meta": {}}),
        ),
    ]);
    let helper = directory.path().join("helper.sh");
    let response = directory.path().join("response.json");
    let calls = directory.path().join("calls");
    std::fs::write(
        &helper,
        "IFS= read -r request\nprintf 'called\\n' >> \"$2\"\ncat \"$1\"\n",
    )
    .unwrap();
    std::fs::write(
        directory.path().join("config.yaml"),
        json!({
            "version": 1, "profiles": {"work": {
                "api": api.origin, "organization_id": "org_test",
                "auth": {"provider": "exec", "command": ["/bin/sh", helper, response, calls]}
            }}
        })
        .to_string(),
    )
    .unwrap();
    let input = crate::operator::InvocationConfig::at(Some(directory.path().to_owned()), None);
    let cli = crate::invocation::parse_from(["omnigraph", "cluster", "list", "--profile", "work"])
        .unwrap()
        .cli;
    let target = crate::scope::resolve(&cli, &input, directory.path(), false, &mut Vec::new())
        .unwrap()
        .unwrap();
    let authentication =
        crate::operator_routing::authentication(&cli, &input, Some(&target)).unwrap();
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        crate::operator_routing::AUTH
            .scope(authentication, async {
                let expires = OffsetDateTime::now_utc() + time::Duration::seconds(2);
                std::fs::write(
                    &response,
                    json!({"version": 1,
                        "credential": {"type": "bearer", "token": "expiring-control-test-only"},
                        "expires_at": expires.format(&Rfc3339).unwrap()
                    })
                    .to_string(),
                )
                .unwrap();
                let client = Api::authenticated(
                    api.origin.clone(),
                    Some("org_test"),
                    super::super::ControlAuth::AutomationEnv,
                )
                .await
                .unwrap();
                client
                    .request(Method::GET, "/v1/clusters", None, None)
                    .await
                    .unwrap();
                assert_eq!(api.requests().len(), 2);
                while OffsetDateTime::now_utc() < expires {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                let result = client
                    .request(
                        Method::POST,
                        "/v1/clusters",
                        Some(&json!({"name": "must-not-create"})),
                        None,
                    )
                    .await;
                assert_eq!(
                    api.requests().len(),
                    2,
                    "expired control credentials must not dispatch another request"
                );
                let error = result.unwrap_err();
                assert_eq!(error.body["type"], "credential_expired");
                assert!(
                    !error
                        .body
                        .to_string()
                        .contains("expiring-control-test-only")
                );
                assert_eq!(
                    std::fs::read_to_string(&calls).unwrap(),
                    "called\ncalled\n",
                    "an expired helper is read once again, but cannot dispatch with expired authority"
                );
            })
            .await;
    })
    .await;
}

#[derive(Default)]
pub(in crate::managed) struct MemoryStore(pub RefCell<HashMap<String, String>>);
impl Store for MemoryStore {
    fn get(&self, key: &str) -> Result<Option<String>> {
        Ok(self.0.borrow().get(key).cloned())
    }
    fn put(&self, key: &str, value: &str) -> Result<()> {
        self.0.borrow_mut().insert(key.into(), value.into());
        Ok(())
    }
    fn remove(&self, key: &str) -> Result<()> {
        self.0.borrow_mut().remove(key);
        Ok(())
    }
}

struct InterruptedCleanup<'a> {
    raw: &'a MemoryStore,
    remaining: Cell<usize>,
}

impl Store for InterruptedCleanup<'_> {
    fn get(&self, key: &str) -> Result<Option<String>> {
        self.raw.get(key)
    }
    fn put(&self, key: &str, value: &str) -> Result<()> {
        self.raw.put(key, value)
    }
    fn remove(&self, key: &str) -> Result<()> {
        if self.remaining.get() == 0 {
            return Err(keychain_failed());
        }
        self.remaining.set(self.remaining.get() - 1);
        self.raw.remove(key)
    }
}

#[tokio::test]
async fn derived_index_survives_generations_route_changes_and_interrupted_cleanup() {
    let root = tempfile::tempdir().unwrap();
    let input = crate::operator::InvocationConfig::at(Some(root.path().to_owned()), None);
    let binding = |profile, route| {
        crate::operator_routing::registration_auth(&input, profile, route).unwrap()
    };
    let first = binding("human", "https://first.example");
    let other = binding("other", "https://first.example");
    let raw = MemoryStore::default();
    let (index_account, old_key) = crate::operator_routing::AUTH
        .scope(Some(first.clone()), async {
            let key = crate::operator_routing::data_namespace("cluster-one");
            put_data(&raw, &key, "first-generation").unwrap();
            (DataIndex::selected().unwrap().account(), key)
        })
        .await;
    let (other_index, other_key) = crate::operator_routing::AUTH
        .scope(Some(other), async {
            let key = crate::operator_routing::data_namespace("cluster-one");
            put_data(&raw, &key, "other-profile").unwrap();
            (DataIndex::selected().unwrap().account(), key)
        })
        .await;
    first.invalidate().unwrap();
    crate::operator_routing::AUTH
        .scope(Some(first), async {
            assert_eq!(
                put_data(&raw, &old_key, "stale-writer").unwrap_err().body["type"],
                "credential_generation_changed"
            );
            assert_eq!(
                raw.get(&old_key).unwrap().as_deref(),
                Some("first-generation")
            );
        })
        .await;
    let second = binding("human", "https://second.example");
    let new_key = crate::operator_routing::AUTH
        .scope(Some(second.clone()), async {
            let index = DataIndex::selected().unwrap();
            assert_eq!(index.account(), index_account);
            let key = crate::operator_routing::data_namespace("cluster-two");
            assert_ne!(key, old_key);
            put_data(&raw, &key, "second-generation").unwrap();
            assert_eq!(index.load(&raw).unwrap().len(), 2);
            assert!(
                index
                    .clear(&InterruptedCleanup {
                        raw: &raw,
                        remaining: Cell::new(1)
                    })
                    .is_err()
            );
            assert!(raw.get(&index_account).unwrap().is_some());
            key
        })
        .await;
    second.invalidate().unwrap();
    let fresh = binding("human", "https://third.example");
    crate::operator_routing::AUTH
        .scope(Some(fresh), async {
            let index = DataIndex::selected().unwrap();
            assert_eq!(index.account(), index_account);
            index.clear(&raw).unwrap();
            assert!(raw.get(&old_key).unwrap().is_none());
            assert!(raw.get(&new_key).unwrap().is_none());
            assert!(raw.get(&index_account).unwrap().is_none());
            assert_eq!(
                raw.get(&other_key).unwrap().as_deref(),
                Some("other-profile")
            );
            assert!(raw.get(&other_index).unwrap().is_some());
            assert_eq!(raw.0.borrow().len(), 2);
        })
        .await;
}

#[test]
fn derived_index_rejects_foreign_or_malformed_keys_before_any_deletion() {
    let index = DataIndex {
        profile: "owner:one:profile:selected".into(),
    };
    let owned = format!(
        "{}:binding:{}:generation:1:credential:cluster",
        index.profile,
        "a".repeat(64)
    );
    let foreign = format!(
        "owner:one:profile:other:binding:{}:generation:1:credential:cluster",
        "a".repeat(64)
    );
    for invalid in [
        foreign,
        index.account(),
        format!(
            "{}:binding:invalid:generation:1:credential:cluster",
            index.profile
        ),
    ] {
        let raw = MemoryStore::default();
        raw.put(&owned, "selected").unwrap();
        raw.put(&invalid, "foreign").unwrap();
        raw.put(
            &index.account(),
            &serde_json::to_string(&[&owned, &invalid]).unwrap(),
        )
        .unwrap();
        let before = raw.0.borrow().clone();
        assert!(index.clear(&raw).is_err());
        assert!(index.put(&raw, &owned, "replacement").is_err());
        assert_eq!(*raw.0.borrow(), before);
    }
}

struct PromptingStore<'a> {
    inner: &'a MemoryStore,
    prompted: Cell<bool>,
}

impl Store for PromptingStore<'_> {
    fn get(&self, key: &str) -> Result<Option<String>> {
        if key.starts_with("credential:") && !self.prompted.replace(true) {
            // Model synchronous OS consent taking longer than the network budget.
            std::thread::sleep(Duration::from_secs(40));
        }
        self.inner.get(key)
    }

    fn put(&self, key: &str, value: &str) -> Result<()> {
        self.inner.put(key, value)
    }

    fn remove(&self, key: &str) -> Result<()> {
        self.inner.remove(key)
    }
}

pub(in crate::managed) fn specimen_selection() -> Selection {
    let identity: renewal::Identity = serde_json::from_value(json!({
        "principal_id":"principal_one", "account_id":"org_test",
        "subject":"user_one", "session_id":"session_one"
    }))
    .unwrap();
    Selection {
        account_id: identity.account_id.clone(),
        principal_id: identity.principal_id.clone(),
        source: Source::Human(identity),
    }
}

pub(super) fn config() -> provider::Config {
    provider::Config {
        version: 2,
        provider: "workos_authkit".into(),
        client_id: "client_test".into(),
        issuer: "https://issuer.example".into(),
        authorization_endpoint: "https://api.workos.com/user_management/authorize".into(),
        device_authorization_endpoint: "https://api.workos.com/user_management/authorize/device"
            .into(),
        token_endpoint: "https://api.workos.com/user_management/authenticate".into(),
    }
}

pub(super) fn jwt(seconds: i64, user: &str) -> String {
    jwt_at(OffsetDateTime::now_utc().unix_timestamp() + seconds, user)
}

pub(super) fn jwt_at(expires: i64, user: &str) -> String {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    let claims = json!({"iss":"https://issuer.example","sub":user,"sid":"session_one","org_id":"org_test","client_id":"client_test","iat":expires-300,"exp":expires});
    format!(
        "{}.{}.signature",
        URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","kid":"key"}"#),
        URL_SAFE_NO_PAD.encode(claims.to_string())
    )
}

pub(super) fn tokens(seconds: i64, user: &str) -> Value {
    json!({"user":{"object":"user","id":user,"email":"test@example.com","email_verified":true,"created_at":"2026-09-14T00:00:00Z","updated_at":"2026-09-14T00:00:00Z"},
        "organization_id":"org_test","access_token":jwt(seconds,user),"refresh_token":"rotated-refresh"})
}

pub(in crate::managed) fn metadata(seconds: i64, principal: &str) -> IntentReply {
    metadata_for(seconds, principal, "org_test")
}

fn metadata_for(seconds: i64, principal: &str, organization: &str) -> IntentReply {
    IntentReply::json(
        200,
        json!({"data":{"principal_id":principal,"account_id":organization,"kind":"human","service_permissions":["source_read","status"],
        "expires_at":OffsetDateTime::from_unix_timestamp(OffsetDateTime::now_utc().unix_timestamp()+seconds).unwrap().format(&Rfc3339).unwrap()},"meta":{}}),
    )
}

/// A scripted provider reply that never arrives: the request was sent, so the
/// provider may have acted on it.
pub(super) const LOST_RESPONSE: u16 = 0;

#[derive(Default)]
pub(super) struct MockTransport {
    pub requests: Mutex<Vec<HttpRequest>>,
    pub responses: Mutex<VecDeque<(u16, Value)>>,
    pub raw_error_body: Option<Vec<u8>>,
    /// A `Retry-After` value sent with every error reply.
    pub retry_after: Option<&'static str>,
    pending: bool,
}

impl MockTransport {
    pub fn with(responses: Vec<(u16, Value)>) -> Arc<Self> {
        Arc::new(Self {
            responses: Mutex::new(responses.into()),
            ..Self::default()
        })
    }
    pub fn provider(self: &Arc<Self>) -> provider::Provider {
        provider::Provider::with_transport(&config(), self.clone()).unwrap()
    }
}

#[async_trait::async_trait]
impl HttpTransport for MockTransport {
    async fn execute(
        &self,
        request: HttpRequest,
    ) -> std::result::Result<HttpResponse, TransportError> {
        self.requests.lock().unwrap().push(request);
        if self.pending {
            return std::future::pending().await;
        }
        let (status, value) = self.responses.lock().unwrap().pop_front().ok_or_else(|| {
            TransportError::other(std::io::Error::other("unexpected provider call"))
        })?;
        if status == LOST_RESPONSE {
            return Err(TransportError::timeout(std::io::Error::other(
                "response lost after the request was sent",
            )));
        }
        Ok(HttpResponse {
            status: reqwest::StatusCode::from_u16(status).unwrap(),
            headers: match self.retry_after {
                Some(value) if status >= 400 => reqwest::header::HeaderMap::from_iter([(
                    reqwest::header::RETRY_AFTER,
                    reqwest::header::HeaderValue::from_static(value),
                )]),
                _ => reqwest::header::HeaderMap::new(),
            },
            body: if status >= 400 {
                self.raw_error_body
                    .clone()
                    .unwrap_or_else(|| value.to_string().into_bytes())
                    .into()
            } else {
                value.to_string().into()
            },
        })
    }
}

#[test]
fn explicit_automation_requires_its_exact_origin_and_never_uses_human_cache() {
    assert_eq!(
        automation(
            "https://api.example",
            Some("token".into()),
            Some("https://API.example:443".into())
        )
        .unwrap(),
        Some("token".into())
    );
    assert!(automation("https://api.example", Some("token".into()), None).is_err());
    assert!(
        automation(
            "https://api.example",
            None,
            Some("https://api.example".into())
        )
        .is_err()
    );
    assert!(
        automation(
            "https://api.example",
            Some("token".into()),
            Some("https://other.example".into())
        )
        .is_err()
    );
    assert_eq!(automation("https://api.example", None, None).unwrap(), None);
}

#[tokio::test]
async fn explicit_automation_resolves_its_own_principal_before_data_cache_reuse() {
    let api = IntentApiFixture::new(vec![metadata(120, "automation_principal")]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let store = MemoryStore::default();
        // Even unreadable local human custody cannot override an explicit identity.
        store.put(&api.origin, "unrelated-human-record").unwrap();
        let principal = selected_principal_with(
            &store,
            &api.origin,
            Some("org_test"),
            Some(automation_credential(&api.origin, "automation-access")),
            Some(api.origin.clone()),
            super::super::ControlAuth::AutomationEnv,
        )
        .await
        .unwrap();
        assert_eq!(principal.as_deref(), Some("automation_principal"));
        assert_eq!(api.requests()[0].path, "/v1/auth/session");
        api.assert_complete();
    })
    .await;
}

#[test]
fn provider_configuration_rejects_credential_exfiltration_and_other_profiles() {
    config().validate().unwrap();
    for field in [
        "token_endpoint",
        "device_authorization_endpoint",
        "authorization_endpoint",
        "issuer",
    ] {
        let mut value = serde_json::to_value(config()).unwrap();
        value[field] = json!("http://127.0.0.1/steal");
        assert!(
            serde_json::from_value::<provider::Config>(value)
                .unwrap()
                .validate()
                .is_err()
        );
    }
    let mut wrong = config();
    wrong.provider = "connect".into();
    assert!(wrong.validate().is_err());
    for value in [0.0, 4.0, 601.0, 5.5, f64::INFINITY, f64::NAN] {
        assert!(seconds(value, 5, 600).is_err());
    }
}

#[test]
fn redaction_covers_secret_values_and_object_keys_without_provider_error_text() {
    let mut value =
        json!({"access_token":"bearer","nested":{"bearer-key":"bearer","refresh_token":"refresh"}});
    scrub_value(&mut value, "bearer");
    assert!(!value.to_string().contains("bearer"));
    assert!(!value.to_string().contains("refresh"));
    assert!(validate_token("token\nheader").is_err());
    assert!(verification_uri("http://auth.example/device").is_err());
}

#[tokio::test]
async fn explicit_api_credentials_are_scrubbed_from_success_and_error_responses() {
    let token = "explicit-automation-secret";
    let fixture = IntentApiFixture::new(vec![
        IntentReply::json(200, json!({"data":{"reflected":token},"meta":{}})),
        IntentReply::json(403, json!({"type":"permission_denied","detail":token})),
    ]);
    crate::operator_routing::test_transport_scope(&[&fixture.origin], async {
        let api = Api::new(fixture.origin.clone(), Some(token.into())).unwrap();
        let response = api
            .request(Method::GET, "/v1/auth/session", None, None)
            .await
            .unwrap();
        assert!(!response.to_string().contains(token));
        let error = api
            .request(Method::GET, "/v1/auth/session", None, None)
            .await
            .unwrap_err();
        assert_eq!(error.exit, 2);
        assert_eq!(error.body["type"], "permission_denied");
        assert!(!error.body.to_string().contains(token));
        for request in fixture.requests() {
            assert_eq!(request.headers["authorization"], format!("Bearer {token}"));
        }
        fixture.assert_complete();
    })
    .await;
}

#[tokio::test]
async fn official_sdk_uses_public_client_device_and_refresh_without_secret_or_retry() {
    let transport = MockTransport::with(vec![
        (
            200,
            json!({"device_code":"secret-device","user_code":"ABCD","verification_uri":"https://auth.example/device","expires_in":600,"interval":5}),
        ),
        (200, tokens(120, "user_one")),
        (
            503,
            json!({"error":"unavailable","message":"secret-provider-reflection"}),
        ),
    ]);
    let provider = transport.provider();
    provider.device(&config()).await.unwrap();
    provider.poll("secret-device").await.unwrap();
    let error = provider
        .refresh("secret-refresh", "org_test")
        .await
        .err()
        .unwrap();
    assert!(
        !provider::failure(&error)
            .body
            .to_string()
            .contains("secret-provider-reflection")
    );
    {
        let requests = transport.requests.lock().unwrap();
        assert_eq!(requests.len(), 3);
        for request in requests.iter() {
            assert!(!request.headers.contains_key(reqwest::header::AUTHORIZATION));
            let body: Value = serde_json::from_slice(request.body.as_ref().unwrap()).unwrap();
            assert_eq!(body["client_id"], "client_test");
            assert!(body.get("client_secret").is_none());
        }
        assert_eq!(requests[0].url, config().device_authorization_endpoint);
        assert_eq!(requests[1].url, config().token_endpoint);
    }
    for (status, code, transient) in [
        (408, "unavailable", true),
        (429, "unavailable", true),
        (500, "unavailable", true),
        (503, "unavailable", true),
        (400, "invalid_grant", false),
        (401, "refused", false),
        (403, "access_denied", false),
        (302, "redirect", false),
        (503, "invalid_grant", false),
    ] {
        let mut transport = MockTransport::with(vec![(status, json!({"error":code}))]);
        if code == "unavailable" && matches!(status, 500 | 503) {
            Arc::get_mut(&mut transport).unwrap().raw_error_body = Some(if status == 500 {
                Vec::new()
            } else {
                b"<html>Bad Gateway</html>".to_vec()
            });
        }
        let error = transport
            .provider()
            .refresh("secret-refresh", "org_test")
            .await
            .err()
            .unwrap();
        assert_eq!(provider::transient(&error), transient);
        assert_eq!(transport.requests.lock().unwrap().len(), 1);
    }
    for (error, transient) in [
        (
            TransportError::connect(std::io::Error::other("fixture")),
            true,
        ),
        (
            TransportError::timeout(std::io::Error::other("fixture")),
            true,
        ),
        (
            TransportError::other(std::io::Error::other("response refused")),
            false,
        ),
    ] {
        assert_eq!(
            provider::transient(&workos::Error::Network(error)),
            transient
        );
    }
}

#[tokio::test]
async fn api_verifies_new_provider_identity_before_the_cache_accepts_it() {
    for permissions in [
        Some(json!(["source_read", "status"])),
        Some(json!([])),
        Some(json!(["status", "status"])),
        Some(json!(["status", "source_read"])),
        Some(json!(["bad\n"])),
        Some(Value::Null),
        None,
    ] {
        let valid = matches!(&permissions, Some(Value::Array(values)) if values.is_empty() || values == &vec![json!("source_read"), json!("status")]);
        let mut reply = metadata(120, "principal_one");
        let mut body: Value = serde_json::from_slice(&reply.body).unwrap();
        if let Some(permissions) = permissions {
            body["data"]["service_permissions"] = permissions;
        } else {
            body["data"]
                .as_object_mut()
                .unwrap()
                .remove("service_permissions");
            body["data"]["scopes"] = json!({});
        }
        reply.body = body.to_string().into_bytes();
        let api = IntentApiFixture::new(vec![reply]);
        crate::operator_routing::test_transport_scope(&[&api.origin], async {
            let response = serde_json::from_value(tokens(120, "user_one")).unwrap();
            let result = renewal::accept(&api.origin, config(), response).await;
            if valid {
                let (saved, output) = result.unwrap();
                let store = MemoryStore::default();
                renewal::save(&store, &saved).unwrap();
                assert!(renewal::load(&store, &api.origin).unwrap().is_some());
                assert_eq!(
                    output["data"]["service_permissions"],
                    body["data"]["service_permissions"]
                );
                assert!(output["data"].get("scopes").is_none());
                assert!(!output.to_string().contains("rotated-refresh"));
                assert!(!output.to_string().contains(".signature"));
            } else {
                assert!(result.is_err());
            }
            let requests = api.requests();
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].path, "/v1/auth/session");
            assert!(requests[0].headers["authorization"].starts_with("Bearer ey"));
            api.assert_complete();
        })
        .await;
    }
}

#[tokio::test]
async fn cached_login_does_not_restart_provider_authorization() {
    let api = IntentApiFixture::new(vec![
        metadata(120, "principal_one"),
        metadata(120, "principal_one"),
    ]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let tokens = serde_json::from_value(tokens(120, "user_one")).unwrap();
        let (saved, _) = renewal::accept(&api.origin, config(), tokens)
            .await
            .unwrap();
        let deadline = saved.refresh_expires_at.clone();
        let remaining = renewal::timestamp(&deadline).unwrap() - OffsetDateTime::now_utc();
        assert!(remaining > time::Duration::days(30) - time::Duration::seconds(5));
        assert!(remaining <= time::Duration::days(30));
        let store = MemoryStore::default();
        renewal::save(&store, &saved).unwrap();
        let provider = MockTransport::with(vec![]);
        let mut prompt = Vec::new();
        let output = login_with(
            &store,
            &api.origin,
            config(),
            &provider.provider(),
            Some("org_test"),
            &mut prompt,
        )
        .await
        .unwrap();
        assert_eq!(output.body["data"]["principal_id"], "principal_one");
        assert_eq!(output.body["data"]["refresh_expires_at"], deadline);
        assert!(prompt.is_empty());
        let before = store.0.borrow().clone();
        let failure = crate::commands::targets::registration_save_error(
            color_eyre::eyre::eyre!("config edit refused"),
            output.created_session,
            async {
                renewal::logout(&store, &api.origin, Some("org_test")).await?;
                Ok(())
            },
        )
        .await;
        assert!(failure.to_string().contains("sign-in preserved"));
        assert_eq!(*store.0.borrow(), before);
        assert!(provider.requests.lock().unwrap().is_empty());
        api.assert_complete();
    })
    .await;
}

#[tokio::test]
#[ignore = "nightly: real 5 s device-flow poll intervals, 20 s in all"]
async fn device_login_polls_the_provider_and_never_the_old_broker() {
    let api = IntentApiFixture::new(vec![
        memberships(&[("org_test", Some("Test"))]),
        metadata(120, "principal_one"),
    ]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
    let transport = MockTransport::with(vec![
        (
            200,
            json!({"device_code":"device-secret","user_code":"ABCD","verification_uri":"https://auth.example/device","verification_uri_complete":"https://auth.example/device?user_code=ABCD","expires_in":30,"interval":5}),
        ),
        (400, json!({"error":"authorization_pending"})),
        (400, json!({"error":"slow_down"})),
        (200, tokens(120, "user_one")),
    ]);
    let store = MemoryStore::default();
    let mut prompt=Vec::new();
    let output = login_with(
        &store,
        &api.origin,
        config(),
        &transport.provider(),
        None,
        &mut prompt,
    )
    .await
    .unwrap();
    assert_eq!(output.body["data"]["principal_id"], "principal_one");
    assert!(output.created_session);
    assert_eq!(prompt,b"Open https://auth.example/device?user_code=ABCD\nIf prompted, enter code ABCD\nWaiting for approval...\n");
    assert_eq!(transport.requests.lock().unwrap().len(), 4);
    // No organization was named: the sign-in's own is the person's only one.
    assert_eq!(api.requests()[0].path, "/v1/organizations");
    assert_eq!(api.requests()[1].path, "/v1/auth/session");
    api.assert_complete();
}).await;
}

#[tokio::test]
async fn rejected_resource_identity_never_becomes_a_cached_session() {
    let api = IntentApiFixture::new(vec![IntentReply::json(
        401,
        json!({"type":"unauthenticated"}),
    )]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let tokens = serde_json::from_value(tokens(120, "user_one")).unwrap();
        assert!(
            renewal::accept(&api.origin, config(), tokens)
                .await
                .is_err()
        );
        api.assert_complete();
    })
    .await;
}

#[tokio::test]
async fn device_deadline_prevents_a_poll_or_resource_request_after_expiry() {
    use crate::managed::tests::{FailedOutput, OutputFault};
    for fault in [
        None,
        Some(OutputFault::PartialWrite),
        Some(OutputFault::Flush),
    ] {
        let api = IntentApiFixture::new(vec![]);
        crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let transport = MockTransport::with(vec![(
            200,
            json!({"device_code":"device-secret","user_code":"ABCD","verification_uri":"https://auth.example/device","expires_in":if fault.is_some() {30} else {1},"interval":5}),
        )]);
        let store = MemoryStore::default();
        let mut delivered = Vec::new();
        let mut failed = FailedOutput::new(fault.unwrap_or(OutputFault::Flush), 0);
        let stderr: &mut dyn Write = if fault.is_some() {
            &mut failed
        } else {
            &mut delivered
        };
        let error = login_with(
            &store,
            &api.origin,
            config(),
            &transport.provider(),
            None,
            stderr,
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.body["type"],
            if fault.is_some() {
                "output_delivery_failed"
            } else {
                "device_expired"
            }
        );
        if fault.is_none() {
            assert_eq!(
                delivered,
                b"Open https://auth.example/device\nEnter code ABCD\nWaiting for approval...\n"
            );
        }
        assert!(!error.body.to_string().contains("device-secret"));
        assert_eq!(transport.requests.lock().unwrap().len(), 1);
        assert!(store.0.borrow().is_empty());
        assert!(api.requests().is_empty());
    }).await;
    }
}

#[tokio::test]
#[ignore = "nightly: one real 5 s device-flow poll interval"]
async fn failed_login_custody_attempts_to_revoke_the_new_provider_session() {
    struct RefusingStore;
    impl Store for RefusingStore {
        fn get(&self, _: &str) -> Result<Option<String>> {
            Ok(None)
        }
        fn put(&self, _: &str, _: &str) -> Result<()> {
            Err(keychain_failed())
        }
        fn remove(&self, _: &str) -> Result<()> {
            Ok(())
        }
    }
    let api = IntentApiFixture::new(vec![
        memberships(&[("org_test", Some("Test"))]),
        metadata(120, "principal_one"),
        logged_out(),
    ]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
    let transport = MockTransport::with(vec![
        (
            200,
            json!({"device_code":"device-secret","user_code":"ABCD","verification_uri":"https://auth.example/device","expires_in":30,"interval":5}),
        ),
        (200, tokens(120, "user_one")),
    ]);
    let error = login_with(
        &RefusingStore,
        &api.origin,
        config(),
        &transport.provider(),
        None,
        &mut Vec::new(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.body["type"], "keychain_unavailable");
    assert_eq!(api.requests()[2].path, "/v1/auth/logout");
    assert!(api.requests()[2].headers["authorization"].starts_with("Bearer ey"));
    api.assert_complete();
}).await;
}

#[tokio::test]
async fn organization_discovery_starts_fresh_with_zero_one_or_multiple_cached_organizations() {
    for count in [0, 1, 2] {
        let organizations = ["org_test", "org_other"];
        let api = IntentApiFixture::new(
            organizations
                .iter()
                .take(count)
                .map(|org| metadata_for(120, "principal_one", org))
                .collect(),
        );
        crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let store = MemoryStore::default();
        for org in organizations.iter().take(count) {
            let mut supplied = tokens(120, "user_one");
            supplied["organization_id"] = json!(org);
            rewrite_claim(&mut supplied, "org_id", json!(org));
            let (saved, _) = renewal::accept(
                &api.origin,
                config(),
                serde_json::from_value(supplied).unwrap(),
            )
            .await
            .unwrap();
            renewal::save(&store, &saved).unwrap();
        }
        let before = store.0.borrow().clone();
        let transport = MockTransport::with(vec![(
            200,
            json!({"device_code":"device-secret","user_code":"ABCD","verification_uri":"https://auth.example/device","expires_in":1,"interval":5}),
        )]);
        let error = login_with(
            &store,
            &api.origin,
            config(),
            &transport.provider(),
            None,
            &mut Vec::new(),
        )
        .await
        .unwrap_err();
        assert_eq!(error.body["type"], "device_expired");
        assert_eq!(*store.0.borrow(), before);
        let requests = transport.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].url, config().device_authorization_endpoint);
        let body: Value = serde_json::from_slice(requests[0].body.as_ref().unwrap()).unwrap();
        assert_eq!(body, json!({"client_id":"client_test"}));
        api.assert_complete();
    }).await;
    }
}

#[tokio::test]
async fn explicit_organization_must_match_the_verified_automation_account() {
    let api = IntentApiFixture::new(vec![metadata(120, "principal_one")]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let result = select_with(
            &MemoryStore::default(),
            &api.origin,
            Some("org_other"),
            Some(automation_credential(&api.origin, "automation")),
            Some(api.origin.clone()),
            super::super::ControlAuth::AutomationEnv,
        )
        .await;
        assert_eq!(result.err().unwrap().body["type"], "organization_mismatch");
        assert_eq!(api.requests().len(), 1);
        api.assert_complete();
    })
    .await;
}

#[test]
fn discovery_v2_has_no_tenant_selector_and_rejects_v1() {
    let value = serde_json::to_value(config()).unwrap();
    assert_eq!(value["version"], 2);
    assert!(value.get("organization_id").is_none());
    let mut legacy = value.clone();
    legacy["version"] = json!(1);
    assert!(
        serde_json::from_value::<provider::Config>(legacy)
            .unwrap()
            .validate()
            .is_err()
    );
    let mut tenant = value;
    tenant["organization_id"] = json!("org_test");
    assert!(serde_json::from_value::<provider::Config>(tenant).is_err());
}

#[tokio::test]
#[ignore = "nightly: one real 5 s device-flow poll interval"]
async fn device_login_refuses_another_organization_before_saving_credentials() {
    let api = IntentApiFixture::new(vec![]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
    let transport = MockTransport::with(vec![
        (
            200,
            json!({"device_code":"device-secret","user_code":"ABCD","verification_uri":"https://auth.example/device","expires_in":30,"interval":5}),
        ),
        (200, tokens(120, "user_one")),
        (200, tokens(120, "user_one")),
    ]);
    let store = MemoryStore::default();
    let error = login_with(
        &store,
        &api.origin,
        config(),
        &transport.provider(),
        Some("org_other"),
        &mut Vec::new(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.body["type"], "organization_mismatch");
    assert!(store.0.borrow().is_empty());
    assert!(api.requests().is_empty());
    for request in transport.requests.lock().unwrap().iter().take(2) {
        let body: Value = serde_json::from_slice(request.body.as_ref().unwrap()).unwrap();
        assert!(body.get("organization_id").is_none());
    }
    api.assert_complete();
}).await;
}

/// `GET /v1/organizations`: the person's active memberships, with the names
/// the provider holds.
fn memberships(organizations: &[(&str, Option<&str>)]) -> IntentReply {
    IntentReply::json(
        200,
        json!({"data":{"organizations":organizations.iter().map(|(id, name)| json!({"organization_id":id,"name":name})).collect::<Vec<_>>()},"meta":{}}),
    )
}

fn logged_out() -> IntentReply {
    IntentReply::json(200, json!({"data":{"logged_out":true},"meta":{}}))
}

/// A login that names no organization keeps the sign-in's own only when it
/// is the person's only one. With several it asks at a terminal, by number
/// or ID, and exchanges the same session for the one chosen; with no one to
/// ask, or no answer, it refuses with the organizations listed and revokes
/// the sign-in it will not keep.
#[tokio::test]
async fn login_without_an_organization_never_takes_one_of_several_unasked() {
    type Listed = &'static [(&'static str, Option<&'static str>)];
    const ONE: Listed = &[("org_test", Some("Test Org"))];
    const OTHER_ONLY: Listed = &[("org_other", None)];
    const SEVERAL: Listed = &[("org_other", None), ("org_test", Some("Test Org"))];
    // What is typed (`None`: no terminal), and the organization it settles on.
    let cases: [(Listed, Option<&str>, Option<&str>); 10] = [
        (&[], None, None),
        (ONE, None, Some("org_test")),
        (OTHER_ONLY, None, Some("org_other")),
        (OTHER_ONLY, Some(""), Some("org_other")),
        (SEVERAL, None, None),
        (SEVERAL, Some("1\n"), Some("org_other")),
        (SEVERAL, Some("org_test\n"), Some("org_test")),
        (SEVERAL, Some("9\n\n  2 \n"), Some("org_test")),
        (SEVERAL, Some("nine\n0\norg_none\n"), None),
        (SEVERAL, Some(""), None),
    ];
    for (listed, typed, settled) in cases {
        let exchanged = settled == Some("org_other");
        let mut replies = vec![memberships(listed)];
        replies.push(match settled {
            Some(organization) => metadata_for(120, "principal_one", organization),
            None => logged_out(),
        });
        let api = IntentApiFixture::new(replies);
        crate::operator_routing::test_transport_scope(&[&api.origin], async {
            let store = MemoryStore::default();
            let selected = device_tokens(Some("org_other"), "fresh_session", "selected-refresh");
            let transport = MockTransport::with(if exchanged {
                vec![(200, selected.clone())]
            } else {
                vec![]
            });
            let mut typed_input = typed.map(str::as_bytes);
            let choice = match &mut typed_input {
                Some(input) => OrganizationChoice::Ask(input),
                None => OrganizationChoice::Refuse,
            };
            let mut stderr = Vec::new();
            let fresh = device_tokens(Some("org_test"), "fresh_session", "fresh-refresh");
            let result = accept_device(
                &store,
                &api.origin,
                config(),
                &transport.provider(),
                serde_json::from_value(fresh.clone()).unwrap(),
                None,
                choice,
                &mut stderr,
            )
            .await;
            let stderr = String::from_utf8(stderr).unwrap();
            let requests = api.requests();
            assert_eq!(requests[0].path, "/v1/organizations", "{typed:?}");
            assert_eq!(
                requests[0].headers["authorization"],
                format!("Bearer {}", fresh["access_token"].as_str().unwrap())
            );
            match settled {
                Some(organization) => {
                    let body = result.unwrap();
                    assert_eq!(body["data"]["account_id"], organization, "{typed:?}");
                    assert!(
                        renewal::load_selected(&store, &api.origin, Some(organization))
                            .unwrap()
                            .is_some()
                    );
                    assert_eq!(requests[1].path, "/v1/auth/session");
                    // Another organization is the same session exchanged, not
                    // a second sign-in.
                    let provider = transport.requests.lock().unwrap();
                    assert_eq!(provider.len(), usize::from(exchanged), "{typed:?}");
                    if exchanged {
                        let exchange: Value =
                            serde_json::from_slice(provider[0].body.as_ref().unwrap()).unwrap();
                        assert_eq!(exchange["refresh_token"], "fresh-refresh");
                        assert_eq!(exchange["organization_id"], "org_other");
                    }
                }
                None => {
                    let error = result.unwrap_err();
                    assert_eq!(error.body["type"], "organization_required", "{typed:?}");
                    let detail = error.body["detail"].as_str().unwrap();
                    if listed.is_empty() {
                        assert!(
                            detail.contains("no active organization membership"),
                            "{detail}"
                        );
                    } else {
                        for expected in ["--organization", "org_other", "org_test (Test Org)"] {
                            assert!(detail.contains(expected), "{typed:?}: {detail}");
                        }
                        assert_eq!(
                            error.body["organizations"],
                            json!([
                                {"organization_id": "org_other", "name": null},
                                {"organization_id": "org_test", "name": "Test Org"}
                            ])
                        );
                    }
                    assert!(!error.body.to_string().contains("fresh-refresh"));
                    assert!(store.0.borrow().is_empty(), "{typed:?}");
                    assert!(transport.requests.lock().unwrap().is_empty());
                    // The sign-in that is not kept is revoked with its own bearer.
                    assert_eq!(requests[1].path, "/v1/auth/logout");
                    assert_eq!(
                        requests[1].headers["authorization"],
                        requests[0].headers["authorization"]
                    );
                    if typed.is_none() && listed.len() > 1 {
                        let expected = error.body.clone();
                        let (mut out, mut err) = (Vec::new(), Vec::new());
                        let exit = crate::app::complete_onboarding(
                            Err(error.into()),
                            true,
                            &mut out,
                            &mut err,
                        )
                        .unwrap();
                        assert_eq!(exit.code(), 2);
                        assert_eq!(serde_json::from_slice::<Value>(&out).unwrap(), expected);
                        assert!(err.is_empty());
                    }
                }
            }
            assert_eq!(requests.len(), 2, "{typed:?}");
            // Only a person at a terminal with several organizations is asked.
            let asked = typed.is_some() && listed.len() > 1;
            assert_eq!(
                stderr.contains("You are an active member of several organizations"),
                asked,
                "{typed:?}: {stderr}"
            );
            if asked {
                assert!(stderr.contains("  1. org_other\n"), "{stderr}");
                assert!(
                    stderr.contains("  2. org_test (Test Org)  · the one this sign-in opened\n"),
                    "{stderr}"
                );
                assert!(!stderr.contains("fresh-refresh") && !stderr.contains(".signature"));
            }
            api.assert_complete();
        })
        .await;
    }
}

/// A refusal says which check failed and whose fault it is. A fresh sign-in
/// the provider issued for another issuer or client than the API publishes
/// is `provider_response_invalid`, and signing in again cannot fix it; a
/// saved session that no longer reads is `credential_invalid`. Each detail
/// is a fixed text naming its check, and none carries token material.
#[tokio::test]
async fn a_refused_credential_names_the_check_that_failed() {
    // What is wrong, and the refusal's code and a word of its detail.
    for (defect, code, word) in [
        ("issuer", "provider_response_invalid", "issuer"),
        ("client", "provider_response_invalid", "another client"),
        ("lifetime", "provider_response_invalid", "lifetime"),
        ("user", "provider_response_invalid", "another user"),
        ("saved_format", "credential_invalid", "format"),
        ("saved_missing", "credential_invalid", "does not hold"),
        ("saved_index", "credential_invalid", "index"),
    ] {
        let api = IntentApiFixture::new(vec![metadata(120, "principal_one")]);
        crate::operator_routing::test_transport_scope(&[&api.origin], async {
            let store = MemoryStore::default();
            cache_original_session(&store, &api.origin).await;
            let saved_key = store
                .0
                .borrow()
                .keys()
                .find(|key| key.starts_with("credential:"))
                .unwrap()
                .clone();
            let mut fresh = device_tokens(Some("org_test"), "fresh_session", "fresh-refresh");
            match defect {
                "issuer" => rewrite_claim(&mut fresh, "iss", json!("https://other.example")),
                "client" => rewrite_claim(&mut fresh, "client_id", json!("client_other")),
                "lifetime" => rewrite_claim(&mut fresh, "exp", json!(0)),
                "user" => fresh["user"]["id"] = json!("user_other"),
                "saved_format" => {
                    store.0.borrow_mut().insert(saved_key, "{}".into());
                }
                "saved_missing" => {
                    store.0.borrow_mut().remove(&saved_key);
                }
                "saved_index" => {
                    store
                        .0
                        .borrow_mut()
                        .insert(api.origin.clone(), r#"{"version":9,"sessions":{}}"#.into());
                }
                _ => unreachable!(),
            }
            let before = store.0.borrow().clone();
            let transport = MockTransport::with(vec![]);
            let error = accept_device(
                &store,
                &api.origin,
                config(),
                &transport.provider(),
                serde_json::from_value(fresh).unwrap(),
                Some("org_test"),
                OrganizationChoice::Refuse,
                &mut Vec::new(),
            )
            .await
            .unwrap_err();
            assert_eq!(error.body["type"], code, "{defect}: {}", error.body);
            let detail = error.body["detail"].as_str().unwrap();
            assert!(detail.contains(word), "{defect}: {detail}");
            assert!(
                !error.body.to_string().contains("fresh-refresh"),
                "{defect}"
            );
            assert!(!error.body.to_string().contains(".signature"), "{defect}");
            assert_eq!(*store.0.borrow(), before, "{defect}");
            assert!(transport.requests.lock().unwrap().is_empty(), "{defect}");
            // Only the cached session's own verification reached the API.
            assert_eq!(api.requests().len(), 1, "{defect}");
        })
        .await;
    }
}

/// A sign-in that selected no organization, for a login that names none,
/// refuses with what to pass: the API cannot be asked whose organizations
/// there are without one, and nothing is saved or exchanged.
#[tokio::test]
async fn login_without_any_organization_says_to_name_one() {
    let api = IntentApiFixture::new(vec![]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let store = MemoryStore::default();
        let transport = MockTransport::with(vec![]);
        let error = accept_device(
            &store,
            &api.origin,
            config(),
            &transport.provider(),
            serde_json::from_value(device_tokens(None, "fresh_session", "fresh-refresh")).unwrap(),
            None,
            OrganizationChoice::Ask(&mut "1\n".as_bytes()),
            &mut Vec::new(),
        )
        .await
        .unwrap_err();
        assert_eq!(error.body["type"], "organization_required");
        assert!(
            error.body["detail"]
                .as_str()
                .unwrap()
                .contains("--organization ORG_ID"),
            "{}",
            error.body
        );
        assert!(store.0.borrow().is_empty());
        assert!(transport.requests.lock().unwrap().is_empty());
        assert!(api.requests().is_empty());
    })
    .await;
}

/// An API that cannot list the person's organizations cannot make the
/// sign-in's own the default, and one that fails keeps its own refusal.
#[tokio::test]
async fn login_without_an_organization_needs_the_api_to_list_them() {
    for (status, kind, expected) in [
        (404, "not_found", "organization_required"),
        (
            503,
            "identity_provider_unavailable",
            "identity_provider_unavailable",
        ),
    ] {
        let api = IntentApiFixture::new(vec![
            IntentReply::json(status, json!({"type":kind,"title":kind,"status":status})),
            logged_out(),
        ]);
        crate::operator_routing::test_transport_scope(&[&api.origin], async {
            let store = MemoryStore::default();
            let transport = MockTransport::with(vec![]);
            let error = accept_device(
                &store,
                &api.origin,
                config(),
                &transport.provider(),
                serde_json::from_value(device_tokens(
                    Some("org_test"),
                    "fresh_session",
                    "fresh-refresh",
                ))
                .unwrap(),
                None,
                OrganizationChoice::Refuse,
                &mut Vec::new(),
            )
            .await
            .unwrap_err();
            assert_eq!(error.body["type"], expected, "{status}");
            assert!(store.0.borrow().is_empty());
            assert!(transport.requests.lock().unwrap().is_empty());
            let requests = api.requests();
            assert_eq!(requests[0].path, "/v1/organizations");
            assert_eq!(requests[1].path, "/v1/auth/logout");
            api.assert_complete();
        })
        .await;
    }
}

/// Tokens received before the prompt can expire while the user chooses.
/// Refresh before verification if expired or within the verification margin.
#[tokio::test]
async fn a_fresh_token_about_to_expire_is_renewed_for_its_own_organization() {
    for (seconds, renewed) in [(120, false), (20, true), (-10, true)] {
        let api = IntentApiFixture::new(vec![metadata(120, "principal_one")]);
        crate::operator_routing::test_transport_scope(&[&api.origin], async {
            let store = MemoryStore::default();
            let mut fresh = tokens(seconds, "user_one");
            fresh["refresh_token"] = json!("fresh-refresh");
            rewrite_claim(&mut fresh, "sid", json!("fresh_session"));
            let next = device_tokens(Some("org_test"), "fresh_session", "selected-refresh");
            let transport = MockTransport::with(if renewed {
                vec![(200, next.clone())]
            } else {
                vec![]
            });
            let tokens = serde_json::from_value(fresh.clone()).unwrap();
            let received_at = OffsetDateTime::now_utc() - time::Duration::seconds(30);
            let initial = renewal::device_claims(&config(), &tokens, received_at).unwrap();
            let body = finish_device(
                &store,
                &api.origin,
                config(),
                &transport.provider(),
                tokens,
                initial,
                "org_test",
            )
            .await
            .unwrap();
            assert_eq!(body["data"]["account_id"], "org_test");
            assert_eq!(
                transport.requests.lock().unwrap().len(),
                usize::from(renewed)
            );
            let verified = if renewed { &next } else { &fresh };
            assert_eq!(
                api.requests()[0].headers["authorization"],
                format!("Bearer {}", verified["access_token"].as_str().unwrap())
            );
            api.assert_complete();
        })
        .await;
    }
}

fn rewrite_claim(tokens: &mut Value, field: &str, value: Value) {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    let parts: Vec<_> = tokens["access_token"]
        .as_str()
        .unwrap()
        .split('.')
        .collect();
    let mut claims: Value =
        serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[1]).unwrap()).unwrap();
    claims[field] = value;
    tokens["access_token"] = json!(format!(
        "{}.{}.{}",
        parts[0],
        URL_SAFE_NO_PAD.encode(claims.to_string()),
        parts[2]
    ));
}

fn device_tokens(organization: Option<&str>, session: &str, refresh: &str) -> Value {
    let mut value = tokens(120, "user_one");
    value["organization_id"] = json!(organization);
    value["refresh_token"] = json!(refresh);
    rewrite_claim(&mut value, "org_id", json!(organization));
    rewrite_claim(&mut value, "sid", json!(session));
    value
}

async fn cache_original_session(store: &MemoryStore, origin: &str) {
    let original = device_tokens(Some("org_test"), "cached_session", "cached-refresh");
    let (saved, _) = renewal::accept(origin, config(), serde_json::from_value(original).unwrap())
        .await
        .unwrap();
    renewal::save(store, &saved).unwrap();
}

#[tokio::test]
async fn fresh_login_replaces_a_different_human_only_after_exact_confirmation() {
    for confirmed in [false, true] {
        let mut replies = vec![
            metadata(120, "principal_one"),
            metadata(120, "principal_other"),
        ];
        if !confirmed {
            replies.push(IntentReply::json(
                200,
                json!({"data":{"logged_out":true},"meta":{}}),
            ));
        }
        let api = IntentApiFixture::new(replies);
        crate::operator_routing::test_transport_scope(&[&api.origin], async {
            let store = MemoryStore::default();
            cache_original_session(&store, &api.origin).await;
            let before = store.0.borrow().clone();
            let transport = MockTransport::with(vec![]);
            let mut supplied = device_tokens(Some("org_test"), "fresh_session", "fresh-refresh");
            supplied["user"]["id"] = json!("user_other");
            rewrite_claim(&mut supplied, "sub", json!("user_other"));
            let result = REPLACE_PRINCIPAL
                .scope(
                    confirmed.then(|| "principal_other".into()),
                    accept_device(
                        &store,
                        &api.origin,
                        config(),
                        &transport.provider(),
                        serde_json::from_value(supplied).unwrap(),
                        Some("org_test"),
                        OrganizationChoice::Refuse,
                        &mut Vec::new(),
                    ),
                )
                .await;
            if confirmed {
                result.unwrap();
                assert_eq!(
                    renewal::load_selected(&store, &api.origin, Some("org_test"))
                        .unwrap()
                        .unwrap()
                        .identity
                        .principal_id,
                    "principal_other"
                );
            } else {
                assert_eq!(
                    result.unwrap_err().body["type"],
                    "principal_replacement_required"
                );
                assert_eq!(*store.0.borrow(), before);
            }
            assert!(transport.requests.lock().unwrap().is_empty());
            api.assert_complete();
        })
        .await;
    }
}

#[tokio::test]
async fn fresh_device_selection_uses_only_new_credentials_and_preserves_cached_organization() {
    check_fresh_device_selection(false).await;
}

#[tokio::test]
#[ignore = "nightly: one real 40 s synchronous Keychain consent delay"]
async fn fresh_device_selection_excludes_keychain_consent_from_network_deadline() {
    check_fresh_device_selection(true).await;
}

async fn check_fresh_device_selection(wait_for_consent: bool) {
    for initial_org in [None, Some("org_unenrolled")] {
        let api = IntentApiFixture::new(vec![
            metadata(120, "principal_one"),
            metadata_for(120, "principal_one", "org_other"),
        ]);
        crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let store = MemoryStore::default();
        cache_original_session(&store, &api.origin).await;
        let before = store.0.borrow().clone();
        let prompting_store = PromptingStore {
            inner: &store,
            prompted: Cell::new(false),
        };
        // Only one case waits for consent; both fresh organization profiles
        // retain their existing custody and provider-request assertions.
        let device_store: &dyn Store = if wait_for_consent && initial_org.is_none() {
            &prompting_store
        } else {
            &store
        };
        let selected = device_tokens(Some("org_other"), "fresh_session", "selected-refresh");
        let transport = MockTransport::with(vec![(200, selected.clone())]);
        let result = accept_device(
            device_store,
            &api.origin,
            config(),
            &transport.provider(),
            serde_json::from_value(device_tokens(initial_org, "fresh_session", "fresh-refresh"))
                .unwrap(),
            Some("org_other"),
            OrganizationChoice::Refuse,
            &mut Vec::new(),
        )
        .await
        .unwrap();
        assert_eq!(
            prompting_store.prompted.get(),
            wait_for_consent && initial_org.is_none()
        );
        assert_eq!(result["data"]["account_id"], "org_other");
        assert_eq!(result["data"]["principal_id"], "principal_one");
        for (key, value) in before.iter().filter(|(key, _)| *key != &api.origin) {
            assert_eq!(store.0.borrow().get(key), Some(value));
        }
        let original_index: Value = serde_json::from_str(&before[&api.origin]).unwrap();
        let index: Value = serde_json::from_str(&store.0.borrow()[&api.origin]).unwrap();
        assert_eq!(
            index["sessions"]["org_test"],
            original_index["sessions"]["org_test"]
        );
        assert_eq!(index["sessions"].as_object().unwrap().len(), 2);
        let requests = transport.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let body: Value = serde_json::from_slice(requests[0].body.as_ref().unwrap()).unwrap();
        assert_eq!(
            body,
            json!({"client_id":"client_test","grant_type":"refresh_token","refresh_token":"fresh-refresh","organization_id":"org_other","ip_address":null,"device_id":null,"user_agent":null})
        );
        assert_eq!(
            api.requests().len(),
            2,
            "only the selected device bearer reaches the API"
        );
        assert_eq!(
            api.requests()[1].headers["authorization"],
            format!("Bearer {}", selected["access_token"].as_str().unwrap())
        );
        assert!(!result.to_string().contains("selected-refresh"));
        assert!(!result.to_string().contains("fresh-refresh"));
        api.assert_complete();
    }).await;
    }
}

#[tokio::test]
#[ignore = "nightly: one real 35 s organization-selection network deadline"]
async fn fresh_device_selection_network_timeout_preserves_cached_custody_without_replay() {
    let api = IntentApiFixture::new(vec![metadata(120, "principal_one")]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let store = MemoryStore::default();
        cache_original_session(&store, &api.origin).await;
        let before = store.0.borrow().clone();
        let transport = Arc::new(MockTransport {
            pending: true,
            ..MockTransport::default()
        });
        let error = tokio::time::timeout(
            Duration::from_secs(40),
            accept_device(
                &store,
                &api.origin,
                config(),
                &transport.provider(),
                serde_json::from_value(device_tokens(None, "fresh_session", "fresh-refresh"))
                    .unwrap(),
                Some("org_other"),
                OrganizationChoice::Refuse,
                &mut Vec::new(),
            ),
        )
        .await
        .expect("network selection remains bounded")
        .unwrap_err();
        assert_eq!(error.body["type"], "refresh_outcome_unknown");
        assert_eq!(error.into_document().0["recovery"]["action"], "login");
        assert_eq!(*store.0.borrow(), before);
        assert_eq!(transport.requests.lock().unwrap().len(), 1);
        assert_eq!(api.requests().len(), 1, "no acceptance or revocation");
        api.assert_complete();
    })
    .await;
}

#[tokio::test]
async fn fresh_device_selection_refuses_substitutions_without_changing_cached_custody() {
    // Each substitution, and the refusal that names its kind: a response
    // that does not fit the sign-in configuration is the provider's fault,
    // never a saved credential's.
    for (change, refusal) in [
        ("organization", "organization_mismatch"),
        ("user", "session_identity_mismatch"),
        ("subject", "session_identity_mismatch"),
        ("session", "session_identity_mismatch"),
        ("issuer", "provider_response_invalid"),
        ("client", "provider_response_invalid"),
        ("expiry", "provider_response_invalid"),
        ("response_organization", "session_identity_mismatch"),
        ("provider_denial", "login_required"),
        ("uncertain_exchange", "identity_provider_unavailable"),
        ("target_denial", "unauthenticated"),
    ] {
        let mut responses = vec![metadata(120, "principal_one")];
        if change == "target_denial" {
            responses.push(IntentReply::json(401, json!({"type":"unauthenticated"})));
        }
        let api = IntentApiFixture::new(responses);
        crate::operator_routing::test_transport_scope(&[&api.origin], async {
            let store = MemoryStore::default();
            cache_original_session(&store, &api.origin).await;
            let before = store.0.borrow().clone();
            let mut selected =
                device_tokens(Some("org_other"), "fresh_session", "selected-refresh");
            let mut status = 200;
            match change {
                "organization" => {
                    selected["organization_id"] = json!("org_wrong");
                    rewrite_claim(&mut selected, "org_id", json!("org_wrong"));
                }
                "user" => selected["user"]["id"] = json!("user_other"),
                "subject" => rewrite_claim(&mut selected, "sub", json!("user_other")),
                "session" => rewrite_claim(&mut selected, "sid", json!("cached_session")),
                "issuer" => rewrite_claim(&mut selected, "iss", json!("https://other.example")),
                "client" => rewrite_claim(&mut selected, "client_id", json!("client_other")),
                "expiry" => rewrite_claim(&mut selected, "exp", json!(0)),
                "response_organization" => selected["organization_id"] = json!("org_wrong"),
                "provider_denial" => {
                    status = 400;
                    selected = json!({"error":"invalid_grant","message":"fresh-refresh"});
                }
                "uncertain_exchange" => {
                    status = 503;
                    selected = json!({"error":"unavailable","message":"fresh-refresh"});
                }
                "target_denial" => {}
                _ => unreachable!(),
            }
            let transport = MockTransport::with(vec![(status, selected)]);
            let error = accept_device(
                &store,
                &api.origin,
                config(),
                &transport.provider(),
                serde_json::from_value(device_tokens(
                    Some("org_test"),
                    "fresh_session",
                    "fresh-refresh",
                ))
                .unwrap(),
                Some("org_other"),
                OrganizationChoice::Refuse,
                &mut Vec::new(),
            )
            .await
            .unwrap_err();
            assert_eq!(error.body["type"], refusal, "{change}");
            assert!(
                !error.body.to_string().contains("fresh-refresh"),
                "{change}"
            );
            assert!(
                !error.body.to_string().contains("selected-refresh"),
                "{change}"
            );
            assert_eq!(*store.0.borrow(), before, "{change}");
            assert_eq!(
                transport.requests.lock().unwrap().len(),
                1,
                "no replay or fallback: {change}"
            );
            assert_eq!(
                api.requests().len(),
                if change == "target_denial" { 2 } else { 1 },
                "no substituted bearer is accepted or revoked: {change}"
            );
            api.assert_complete();
        })
        .await;
    }
}

/// The new profile is written from the types this CLI knows, so a file with a
/// field it does not know refuses before the sign-in starts, not after the
/// session exists.
#[tokio::test]
async fn profile_registration_refuses_a_file_it_cannot_rewrite_before_signing_in() {
    let home = tempfile::tempdir().unwrap();
    let input = crate::operator::InvocationConfig::at(Some(home.path().to_owned()), None);
    let api = IntentApiFixture::new(vec![]);
    let config = input.config_path().unwrap();
    let document = "version: 1\nstudio: {theme: dark}\n";
    std::fs::write(&config, document).unwrap();
    let registration = crate::operator_routing::test_transport_scope(&[&api.origin], async {
        crate::commands::targets::onboard(
            &input,
            "work",
            &api.origin,
            Some("org_test"),
            OrganizationChoice::Refuse,
            true,
            &mut Vec::new(),
            &mut Vec::new(),
        )
        .await
    });
    let refusal = coordination::TEST_LOCK_DIRECTORY
        .scope(home.path().join("locks"), registration)
        .await
        .unwrap_err();
    assert!(refusal.to_string().contains("studio"), "{refusal}");
    assert!(api.requests().is_empty(), "a request was sent");
    assert_eq!(std::fs::read_to_string(config).unwrap(), document);
    api.assert_complete();
}

#[tokio::test]
async fn queued_profile_registration_refuses_before_using_the_winners_session() {
    let home = tempfile::tempdir().unwrap();
    let input = crate::operator::InvocationConfig::at(Some(home.path().to_owned()), None);
    let api = IntentApiFixture::new(vec![]);
    let race = crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let owner =
            crate::operator_routing::registration_auth(&input, "work", &api.origin).unwrap();
        let first = crate::operator_routing::AUTH
            .scope(Some(owner), coordination::lock(&api.origin))
            .await
            .unwrap();
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let second = crate::commands::targets::onboard(
            &input,
            "work",
            &api.origin,
            Some("org_test"),
            OrganizationChoice::Refuse,
            true,
            &mut stdout,
            &mut stderr,
        );
        tokio::pin!(second);
        assert!(
            futures::poll!(&mut second).is_pending(),
            "the second login must wait for the first"
        );

        let config = input.config_path().unwrap();
        let winner = json!({
            "version": 1,
            "profiles": {"work": {
                "api": api.origin,
                "organization_id": "org_test",
                "auth": {"provider":"omnigraph"}
            }}
        })
        .to_string();
        std::fs::write(&config, &winner).unwrap();
        drop(first);
        let refusal = second.await.unwrap_err();
        assert!(
            refusal.to_string().contains("profile already exists"),
            "{refusal}"
        );
        assert_eq!(std::fs::read_to_string(config).unwrap(), winner);
        api.assert_complete();
    });
    coordination::TEST_LOCK_DIRECTORY
        .scope(home.path().join("locks"), race)
        .await;
}

#[tokio::test]
async fn fresh_device_cannot_select_or_revoke_an_existing_cached_session() {
    // A second profile can claim the same session while the user is choosing.
    struct InstallAtPrompt<'a>(&'a MemoryStore, HashMap<String, String>);
    impl Read for InstallAtPrompt<'_> {
        fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
            self.0.0.replace(std::mem::take(&mut self.1));
            Ok(0)
        }
    }
    for (malformed, prompt) in [(false, false), (true, false), (false, true)] {
        let mut replies = vec![metadata(120, "principal_one")];
        if prompt {
            replies.push(memberships(&[("org_other", None), ("org_test", None)]));
        }
        let api = IntentApiFixture::new(replies);
        crate::operator_routing::test_transport_scope(&[&api.origin], async {
            let store = MemoryStore::default();
            cache_original_session(&store, &api.origin).await;
            if malformed {
                let key = store
                    .0
                    .borrow()
                    .keys()
                    .find(|key| key.starts_with("credential:"))
                    .unwrap()
                    .clone();
                store.0.borrow_mut().insert(key, "invalid".into());
            }
            let before = store.0.borrow().clone();
            let transport = MockTransport::with(vec![]);
            let mut answer = InstallAtPrompt(&store, before.clone()).chain("1\n".as_bytes());
            let (organization, choice) = if prompt {
                store.0.borrow_mut().clear();
                (None, OrganizationChoice::Ask(&mut answer))
            } else {
                (Some("org_other"), OrganizationChoice::Refuse)
            };
            let error = accept_device(
                &store,
                &api.origin,
                config(),
                &transport.provider(),
                serde_json::from_value(device_tokens(
                    Some("org_test"),
                    "cached_session",
                    "fresh-refresh",
                ))
                .unwrap(),
                organization,
                choice,
                &mut Vec::new(),
            )
            .await
            .unwrap_err();
            assert_eq!(
                error.body["type"],
                if malformed {
                    "credential_invalid"
                } else {
                    "session_identity_mismatch"
                }
            );
            assert_eq!(*store.0.borrow(), before);
            assert!(transport.requests.lock().unwrap().is_empty());
            assert_eq!(api.requests().len(), if prompt { 2 } else { 1 });
            api.assert_complete();
        })
        .await;
    }
}

#[tokio::test]
async fn selected_device_custody_failure_revokes_only_the_new_verified_session() {
    struct RefusingStore<'a>(&'a MemoryStore);
    impl Store for RefusingStore<'_> {
        fn get(&self, key: &str) -> Result<Option<String>> {
            self.0.get(key)
        }
        fn put(&self, _: &str, _: &str) -> Result<()> {
            Err(keychain_failed())
        }
        fn remove(&self, _: &str) -> Result<()> {
            panic!("existing custody must not be removed")
        }
    }
    let api = IntentApiFixture::new(vec![
        metadata(120, "principal_one"),
        metadata_for(120, "principal_one", "org_other"),
        IntentReply::json(200, json!({"data":{"logged_out":true},"meta":{}})),
    ]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let store = MemoryStore::default();
        cache_original_session(&store, &api.origin).await;
        let before = store.0.borrow().clone();
        let selected = device_tokens(Some("org_other"), "fresh_session", "selected-refresh");
        let transport = MockTransport::with(vec![(200, selected.clone())]);
        let error = accept_device(
            &RefusingStore(&store),
            &api.origin,
            config(),
            &transport.provider(),
            serde_json::from_value(device_tokens(None, "fresh_session", "fresh-refresh")).unwrap(),
            Some("org_other"),
            OrganizationChoice::Refuse,
            &mut Vec::new(),
        )
        .await
        .unwrap_err();
        assert_eq!(error.body["type"], "keychain_unavailable");
        assert_eq!(*store.0.borrow(), before);
        assert_eq!(transport.requests.lock().unwrap().len(), 1);
        let requests = api.requests();
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[2].path, "/v1/auth/logout");
        assert_eq!(
            requests[2].headers["authorization"],
            format!("Bearer {}", selected["access_token"].as_str().unwrap())
        );
        api.assert_complete();
    })
    .await;
}

#[tokio::test]
async fn target_mechanism_never_falls_back_to_another_credential_class() {
    let store = MemoryStore::default();
    let origin = "https://control.example";
    // A human target ignores foreign automation input.
    let human = select_with(
        &store,
        origin,
        Some("org_one"),
        Some(automation_credential(
            "https://foreign.example",
            "foreign-secret",
        )),
        Some("https://foreign.example".into()),
        super::super::ControlAuth::HumanDevice,
    )
    .await
    .unwrap();
    assert!(human.is_none());
    store.put(origin, "unreadable-human-session").unwrap();
    let error = select_with(
        &store,
        origin,
        Some("org_one"),
        None,
        None,
        super::super::ControlAuth::AutomationEnv,
    )
    .await
    .err()
    .unwrap();
    assert_eq!(error.body["type"], "automation_credential_required");
    assert_eq!(
        selected_principal_with(
            &store,
            origin,
            Some("org_one"),
            None,
            None,
            super::super::ControlAuth::AutomationEnv
        )
        .await
        .unwrap(),
        None
    );
}

#[tokio::test]
async fn workload_session_requires_verified_class_client_and_immutable_identity() {
    let expires = (OffsetDateTime::now_utc() + time::Duration::minutes(5))
        .replace_nanosecond(0)
        .unwrap();
    let original = json!({"data":{"account_id":"org_test","principal_id":"principal_one","kind":"automation","subject":"oauth:issuer:client_one","provider_client_id":"client_one","expires_at":expires.format(&Rfc3339).unwrap(),"service_permissions":["source_read"]},"meta":{"assurance":"verified_workload"}});
    for (profile, strict) in [
        (
            json!({"provider":"oauth_client_credentials","token_endpoint":"https://auth.example/oauth2/token","client_id":"client_one","client_secret":{"env":"UNUSED_TEST_SECRET"}}),
            true,
        ),
        (
            json!({"provider":"exec","command":["/unused/helper"]}),
            false,
        ),
        (
            json!({"provider":"token","source":{"env":"UNUSED_TEST_TOKEN"}}),
            false,
        ),
    ] {
        for (pointer, changed, expected) in [
            (
                "/data/account_id",
                json!("org_other"),
                "organization_mismatch",
            ),
            (
                "/data/principal_id",
                json!("principal_other"),
                "session_identity_mismatch",
            ),
            (
                "/data/subject",
                json!("oauth:other:client_one"),
                "session_identity_mismatch",
            ),
            (
                "/data/provider_client_id",
                json!("client_other"),
                "workload_identity_mismatch",
            ),
            ("/data/kind", json!("human"), "workload_identity_mismatch"),
            (
                "/meta/assurance",
                json!("verified_human"),
                "workload_identity_mismatch",
            ),
            (
                "/data/expires_at",
                Value::Null,
                "workload_identity_mismatch",
            ),
            ("/data/service_permissions", json!(["source_write"]), ""),
        ] {
            let api = IntentApiFixture::with_session(vec![], original.clone());
            let directory = tempfile::tempdir().unwrap();
            std::fs::write(directory.path().join("config.yaml"), json!({"version":1,"profiles":{"work":{"api":api.origin,"organization_id":"org_test","auth":profile}}}).to_string()).unwrap();
            let input =
                crate::operator::InvocationConfig::at(Some(directory.path().to_owned()), None);
            let cli = crate::invocation::parse_from([
                "omnigraph",
                "cluster",
                "list",
                "--profile",
                "work",
            ])
            .unwrap()
            .cli;
            let target =
                crate::scope::resolve(&cli, &input, directory.path(), false, &mut Vec::new())
                    .unwrap()
                    .unwrap();
            let auth =
                crate::operator_routing::authentication(&cli, &input, Some(&target)).unwrap();
            crate::operator_routing::test_transport_scope(&[&api.origin], async {
                crate::operator_routing::AUTH
                    .scope(auth, async {
                        let (_, credential) = verify_external(
                            &api.origin,
                            Some("org_test"),
                            automation_credential(&api.origin, "test-token"),
                        )
                        .await
                        .unwrap();
                        assert_eq!(credential.expires_at(), Some(expires));
                        let mut altered = original.clone();
                        *altered.pointer_mut(pointer).unwrap() = changed;
                        api.set_session(altered.clone());
                        let result = verify_external(
                            &api.origin,
                            Some("org_test"),
                            automation_credential(&api.origin, "rotated-test-token"),
                        )
                        .await;
                        if !expected.is_empty()
                            && (strict
                                || matches!(pointer, "/data/account_id" | "/data/principal_id"))
                        {
                            let failure = result.unwrap_err();
                            assert_eq!(
                                failure.body["type"], expected,
                                "{pointer}: {}",
                                failure.body
                            );
                        } else {
                            let (identity, _) = result.unwrap();
                            assert_eq!(
                                identity.subject.as_deref(),
                                altered["data"]["subject"].as_str()
                            );
                            assert_eq!(
                                identity.assurance.as_deref(),
                                altered["meta"]["assurance"].as_str()
                            );
                        }
                        assert_eq!(
                            api.requests().len(),
                            2,
                            "only session verification is allowed"
                        );
                    })
                    .await;
            })
            .await;
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn concurrent_preissuance_refusals_share_one_new_control_acquisition() {
    let home = tempfile::tempdir().unwrap();
    let helper = home.path().join("helper.sh");
    let response = home.path().join("response.json");
    let calls = home.path().join("calls");
    std::fs::write(
        &helper,
        "IFS= read -r request\nprintf 'called\\n' >> \"$2\"\ncat \"$1\"\n",
    )
    .unwrap();
    let write = |token| {
        std::fs::write(
            &response,
            json!({"version":1,"credential":{"type":"bearer","token":token}}).to_string(),
        )
        .unwrap()
    };
    write("initial-token");
    std::fs::write(home.path().join("config.yaml"), json!({"version":1,"profiles":{"work":{"api":"https://api.example","organization_id":"org_test","auth":{"provider":"exec","command":["/bin/sh", helper, response, calls]}}}}).to_string()).unwrap();
    let input = crate::operator::InvocationConfig::at(Some(home.path().to_owned()), None);
    let cli = crate::invocation::parse_from(["omnigraph", "cluster", "list", "--profile", "work"])
        .unwrap()
        .cli;
    let target = crate::scope::resolve(&cli, &input, home.path(), false, &mut Vec::new())
        .unwrap()
        .unwrap();
    let auth = crate::operator_routing::authentication(&cli, &input, Some(&target))
        .unwrap()
        .unwrap();
    let refused = auth.acquire_credential().await.unwrap().unwrap();
    write("renewed-token");
    let (first, second) = tokio::join!(
        auth.renew_control_credential(&refused),
        auth.renew_control_credential(&refused)
    );
    for credential in [first.unwrap(), second.unwrap()] {
        assert_eq!(
            acquired_bearer(&credential, "https://api.example").unwrap(),
            "renewed-token"
        );
    }
    assert_eq!(
        std::fs::read_to_string(&calls).unwrap(),
        "called\ncalled\n",
        "one initial and one renewal acquisition"
    );
    auth.invalidate().unwrap();
    assert!(auth.renew_control_credential(&refused).await.is_err());
    assert_eq!(
        std::fs::read_to_string(&calls).unwrap(),
        "called\ncalled\n",
        "stale owners must not acquire again"
    );
}

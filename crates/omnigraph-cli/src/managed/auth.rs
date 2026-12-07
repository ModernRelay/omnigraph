//! Managed human credentials never share the legacy named-server token file.
use super::{
    Api, AuthRecovery, Failure, Method, Result, Value, canonical_origin, json, write_diagnostic,
};
use serde::{Deserialize, Serialize};
use std::io::{Read, Write};
use std::time::Duration;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::time::Instant;

#[cfg(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "windows",
    target_os = "linux",
    target_os = "freebsd",
    target_os = "openbsd"
))]
use crate::secure_store_error::{Operation, StoreFailure};

mod coordination;
mod provider;
mod renewal;

pub(super) use crate::command_outcome::retry_delay;
pub(super) use renewal::verification_unavailable;

pub(crate) use coordination::LockGuard;

const MAX_SECRET: usize = 16 * 1024;
// Metadata from another clock may be slightly ahead. Actual expiry never has grace.
const MAX_METADATA_CLOCK_SKEW: time::Duration = time::Duration::seconds(30);

pub(super) trait Store {
    fn cache_without_control(&self) -> Result<bool> {
        Ok(false)
    }
    fn persistent(&self) -> bool {
        true
    }
    fn get(&self, origin: &str) -> Result<Option<String>>;
    fn put(&self, origin: &str, value: &str) -> Result<()>;
    fn remove(&self, origin: &str) -> Result<()>;
    fn session_owner(&self, session: &str) -> Result<Option<String>> {
        self.get(&format!("session-owner:{session}"))
    }
    fn claim_session(&self, session: &str, owner: &str) -> Result<()> {
        self.put(&format!("session-owner:{session}"), owner)
    }
}

pub(super) struct OsStore {
    service: &'static str,
}

impl OsStore {
    fn account(&self, key: &str) -> String {
        if self.service == SESSION_CLAIMS.service {
            key.to_owned()
        } else if self.service == DATA_STORE.service {
            crate::operator_routing::data_namespace(key)
        } else {
            crate::operator_routing::namespace(key)
        }
    }
}

const AUTHKIT_STORE: OsStore = OsStore {
    service: "omnigraph.workos-authkit.session.v2",
};
const SESSION_CLAIMS: OsStore = OsStore {
    service: "omnigraph.workos-authkit.session-owners.v1",
};
struct RawOsStore<'a>(&'a OsStore);

impl Store for OsStore {
    fn session_owner(&self, session: &str) -> Result<Option<String>> {
        SESSION_CLAIMS.get(session)
    }
    fn claim_session(&self, session: &str, owner: &str) -> Result<()> {
        SESSION_CLAIMS.put(session, owner)
    }
    fn get(&self, key: &str) -> Result<Option<String>> {
        RawOsStore(self).get(&self.account(key))
    }
    fn put(&self, key: &str, value: &str) -> Result<()> {
        let raw = RawOsStore(self);
        if self.service == DATA_STORE.service {
            let _lock = coordination::cache_index_lock()?;
            put_data(&raw, &self.account(key), value)
        } else {
            raw.put(&self.account(key), value)
        }
    }
    fn remove(&self, key: &str) -> Result<()> {
        RawOsStore(self).remove(&self.account(key))
    }
}

fn put_data(raw: &dyn Store, account: &str, value: &str) -> Result<()> {
    let auth = crate::operator_routing::AUTH
        .try_with(Clone::clone)
        .ok()
        .flatten()
        .ok_or_else(keychain_failed)?;
    auth.ensure_current().map_err(|error| {
        if let Some(refusal) = error.downcast_ref::<crate::helpers::CodedRefusal>() {
            Failure::refused("configuration_busy", &refusal.message)
        } else {
            Failure::refused(
                "credential_generation_changed",
                "selected credential was replaced or removed; retry with a fresh invocation",
            )
        }
    })?;
    DataIndex::selected()?.put(raw, account, value)
}

struct DataIndex {
    profile: String,
}

impl DataIndex {
    fn selected() -> Result<Self> {
        Ok(Self {
            profile: crate::operator_routing::data_profile_namespace()
                .ok_or_else(keychain_failed)?,
        })
    }

    fn account(&self) -> String {
        format!("{}:data-cache-index", self.profile)
    }

    fn owns(&self, account: &str) -> bool {
        let Some(binding) = account.strip_prefix(&format!("{}:binding:", self.profile)) else {
            return false;
        };
        let Some((binding, rest)) = binding.split_once(":generation:") else {
            return false;
        };
        let Some((generation, key)) = rest.split_once(":credential:") else {
            return false;
        };
        binding.len() == 64
            && binding
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            && generation
                .parse::<u64>()
                .is_ok_and(|value| value.to_string() == generation)
            && !key.is_empty()
            && account.len() <= 4096
            && !key.chars().any(char::is_control)
    }

    fn load(&self, raw: &dyn Store) -> Result<std::collections::BTreeSet<String>> {
        let keys: std::collections::BTreeSet<String> = raw
            .get(&self.account())?
            .map(|value| serde_json::from_str(&value).map_err(|_| keychain_failed()))
            .transpose()?
            .unwrap_or_default();
        if keys.len() > 4096 || keys.iter().any(|key| !self.owns(key)) {
            return Err(keychain_failed());
        }
        Ok(keys)
    }

    fn put(&self, raw: &dyn Store, account: &str, value: &str) -> Result<()> {
        if !self.owns(account) {
            return Err(keychain_failed());
        }
        let mut keys = self.load(raw)?;
        keys.insert(account.to_owned());
        if keys.len() > 4096 {
            return Err(keychain_failed());
        }
        raw.put(
            &self.account(),
            &serde_json::to_string(&keys).map_err(|_| keychain_failed())?,
        )?;
        raw.put(account, value)
    }

    fn clear(&self, raw: &dyn Store) -> Result<()> {
        for key in self.load(raw)? {
            raw.remove(&key)?;
        }
        raw.remove(&self.account())
    }
}
pub(super) const DATA_STORE: OsStore = OsStore {
    service: "omnigraph.data-plane.credential.v1",
};

fn keychain_failed() -> Failure {
    // Some keyring errors contain raw secret bytes: never render the error.
    Failure::refused(
        "keychain_unavailable",
        "the OS keychain is unavailable; no plaintext credential fallback is used",
    )
}

#[cfg(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "windows",
    target_os = "linux",
    target_os = "freebsd",
    target_os = "openbsd"
))]
fn keyring_failed(operation: Operation, error: keyring::Error) -> Failure {
    let diagnostic = StoreFailure::from_keyring(operation, &error);
    let mut failure = Failure::refused("keychain_unavailable", &diagnostic.to_string());
    failure.body["secure_store"] = json!(diagnostic);
    failure
}

#[cfg(all(
    test,
    any(
        target_os = "macos",
        target_os = "ios",
        target_os = "windows",
        target_os = "linux",
        target_os = "freebsd",
        target_os = "openbsd"
    )
))]
#[test]
fn keyring_failure_preserves_refusal_type_and_redacts_backend_payload() {
    let failure = keyring_failed(
        Operation::Read,
        keyring::Error::BadEncoding(b"synthetic-secret".to_vec()),
    );
    assert_eq!(failure.body["type"], "keychain_unavailable");
    assert_eq!(failure.body["secure_store"]["operation"], "read");
    assert_eq!(failure.body["secure_store"]["category"], "invalid_encoding");
    assert!(!failure.body.to_string().contains("synthetic-secret"));
    let graph = crate::command_outcome::Failure::classify(failure.into(), Default::default());
    let document = serde_json::to_value(graph).unwrap();
    assert_eq!(document["type"], "keychain_unavailable");
    assert_eq!(
        document["managed_details"]["secure_store"]["category"],
        "invalid_encoding"
    );
    assert!(!document.to_string().contains("synthetic-secret"));
}

#[cfg(all(test, target_os = "macos"))]
#[test]
fn keyring_failure_exposes_native_status_without_live_keychain_access() {
    let error = keyring::Error::PlatformFailure(Box::new(
        security_framework::base::Error::from_code(-25293),
    ));
    let failure = keyring_failed(Operation::Write, error);
    assert_eq!(failure.body["type"], "keychain_unavailable");
    assert_eq!(failure.body["secure_store"]["os_status"], -25293);
    assert_eq!(failure.body["secure_store"]["symbol"], "errSecAuthFailed");
    assert_eq!(failure.body["secure_store"]["operation"], "write");
}

#[cfg(target_os = "macos")]
use crate::macos_secure_store::Entry as RawStoreEntry;
#[cfg(any(
    target_os = "ios",
    target_os = "windows",
    target_os = "linux",
    target_os = "freebsd",
    target_os = "openbsd"
))]
use keyring::Entry as RawStoreEntry;

#[cfg(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "windows",
    target_os = "linux",
    target_os = "freebsd",
    target_os = "openbsd"
))]
impl Store for RawOsStore<'_> {
    fn get(&self, origin: &str) -> Result<Option<String>> {
        let entry = RawStoreEntry::new(self.0.service, origin)
            .map_err(|error| keyring_failed(Operation::Open, error))?;
        match entry.get_password() {
            Ok(value) => Ok(Some(value)),
            Err(keyring::Error::NoEntry) => Ok(None),
            Err(error) => Err(keyring_failed(Operation::Read, error)),
        }
    }
    fn put(&self, origin: &str, value: &str) -> Result<()> {
        RawStoreEntry::new(self.0.service, origin)
            .map_err(|error| keyring_failed(Operation::Open, error))?
            .set_password(value)
            .map_err(|error| keyring_failed(Operation::Write, error))
    }
    fn remove(&self, origin: &str) -> Result<()> {
        let entry = RawStoreEntry::new(self.0.service, origin)
            .map_err(|error| keyring_failed(Operation::Open, error))?;
        match entry.delete_credential() {
            Ok(()) | Err(keyring::Error::NoEntry) => Ok(()),
            Err(error) => Err(keyring_failed(Operation::Delete, error)),
        }
    }
}

pub(super) fn clear_data() -> Result<()> {
    let _lock = coordination::cache_index_lock()?;
    DataIndex::selected()?.clear(&RawOsStore(&DATA_STORE))
}

// keyring otherwise defaults to an in-memory mock on unsupported targets.
// Refuse explicitly rather than claiming the session was securely persisted.
#[cfg(not(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "windows",
    target_os = "linux",
    target_os = "freebsd",
    target_os = "openbsd"
)))]
impl Store for RawOsStore<'_> {
    fn get(&self, _: &str) -> Result<Option<String>> {
        Err(keychain_failed())
    }
    fn put(&self, _: &str, _: &str) -> Result<()> {
        Err(keychain_failed())
    }
    fn remove(&self, _: &str) -> Result<()> {
        Err(keychain_failed())
    }
}

fn validate_token(token: &str) -> Result<()> {
    if token.is_empty() || token.len() > MAX_SECRET || !token.bytes().all(|b| b.is_ascii_graphic())
    {
        return Err(Failure::refused(
            "credential_invalid",
            "the credential is invalid",
        ));
    }
    Ok(())
}

fn login_required() -> Failure {
    let mut failure = Failure::refused(
        "login_required",
        "sign in with omnigraph login --profile NAME before continuing",
    );
    failure.auth_recovery = Some(AuthRecovery::Login);
    failure
}

fn automation(origin: &str, token: Option<String>, api: Option<String>) -> Result<Option<String>> {
    match (token, api) {
        (None, None) => Ok(None),
        (Some(token), Some(api)) => {
            if canonical_origin(&api)? != origin {
                return Err(Failure::refused(
                    "credential_origin_mismatch",
                    "the declared credential owner does not match the selected API route",
                ));
            }
            validate_token(&token)?;
            Ok(Some(token))
        }
        _ => Err(Failure::refused(
            "credential_origin_required",
            "a control credential requires its explicit owner route",
        )),
    }
}

enum Source {
    Human(renewal::Identity),
    Automation {
        credential: Box<tokio::sync::Mutex<crate::credential_sources::AcquiredCredential>>,
        identity: VerifiedIdentity,
    },
}

/// Complete verified metadata; continuity checks follow the selected provider.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct VerifiedIdentity {
    account_id: String,
    principal_id: String,
    kind: Option<String>,
    subject: Option<String>,
    provider_client_id: Option<String>,
    assurance: Option<String>,
}

impl VerifiedIdentity {
    // Existing external providers pin organization and principal; OAuth also
    // pins its verified client identity. Keep the original metadata intact.
    fn matches_profile(
        &self,
        other: &Self,
        profile: Option<&crate::operator_schema::AuthProfile>,
    ) -> bool {
        self.account_id == other.account_id
            && self.principal_id == other.principal_id
            && (!matches!(
                profile,
                Some(crate::operator_schema::AuthProfile::OauthClientCredentials { .. })
            ) || self == other)
    }
}

async fn verify_external(
    origin: &str,
    organization: Option<&str>,
    credential: crate::credential_sources::AcquiredCredential,
) -> Result<(
    VerifiedIdentity,
    crate::credential_sources::AcquiredCredential,
)> {
    let token = acquired_bearer(&credential, origin)?.to_owned();
    let body = Api::with_credential(origin.into(), credential.clone())?
        .request(Method::GET, "/v1/auth/session", None, None)
        .await
        .map_err(|failure| scrub(failure, &token))?;
    let data = &body["data"];
    let account = bounded_string(data, "account_id", 128)?;
    check_account(organization, account)?;
    let optional = |value: &Value, field, max| -> Result<Option<String>> {
        if value.get(field).is_none_or(Value::is_null) {
            Ok(None)
        } else {
            bounded_string(value, field, max).map(|s| Some(s.into()))
        }
    };
    let identity = VerifiedIdentity {
        account_id: account.into(),
        principal_id: bounded_string(data, "principal_id", 1024)?.into(),
        kind: optional(data, "kind", 64)?,
        subject: optional(data, "subject", 4096)?,
        provider_client_id: optional(data, "provider_client_id", 512)?,
        assurance: optional(&body["meta"], "assurance", 64)?,
    };
    let auth = crate::operator_routing::AUTH
        .try_with(Clone::clone)
        .ok()
        .flatten();
    if let Some(auth) = &auth {
        if let crate::operator_schema::AuthProfile::OauthClientCredentials { client_id, .. } =
            &auth.profile
        {
            if identity.kind.as_deref() != Some("automation")
                || identity.assurance.as_deref() != Some("verified_workload")
                || identity.provider_client_id.as_ref() != Some(client_id)
                || identity.subject.is_none()
                || data.get("expires_at").and_then(Value::as_str).is_none()
            {
                return Err(Failure::refused(
                    "workload_identity_mismatch",
                    "the verified session does not match the selected workload client",
                ));
            }
        }
    }
    let credential = if data
        .get("expires_at")
        .is_some_and(|expiry| !expiry.is_null())
    {
        let expiry = OffsetDateTime::parse(bounded_string(data, "expires_at", 64)?, &Rfc3339)
            .map_err(|_| Failure::protocol())?;
        let bounded = credential.bound_expiry(expiry);
        acquired_bearer(&bounded, origin)?;
        bounded
    } else {
        credential
    };
    if let Some(auth) = auth {
        let pinned = auth
            .verified_managed_identity
            .get_or_init(|| async { identity.clone() })
            .await;
        if !pinned.matches_profile(&identity, Some(&auth.profile)) {
            return Err(Failure::refused(
                "session_identity_mismatch",
                "the verified identity changed during this invocation",
            ));
        }
        auth.retain_verified_expiry(&credential)
            .map_err(|_| Failure::protocol())?;
    }
    Ok((identity, credential))
}

pub(super) fn acquired_bearer<'a>(
    credential: &'a crate::credential_sources::AcquiredCredential,
    origin: &str,
) -> Result<&'a str> {
    let request = credential.request();
    if request.purpose() != crate::credential_sources::Purpose::Control
        || canonical_origin(request.endpoint())? != canonical_origin(origin)?
    {
        return Err(Failure::refused(
            "credential_origin_mismatch",
            "the captured credential belongs to another control destination",
        ));
    }
    credential
        .bearer_for(request, OffsetDateTime::now_utc())
        .map(|secret| secret.expose())
        .map_err(|error| match error {
            crate::credential_sources::CredentialError::Expired => Failure::refused(
                "credential_expired",
                "the captured control credential has expired; no request was sent",
            ),
            _ => Failure::refused(
                "credential_invalid",
                "the captured control credential is invalid",
            ),
        })
}

pub(super) struct Selection {
    pub account_id: String,
    pub principal_id: String,
    source: Source,
}

fn check_account(expected: Option<&str>, actual: &str) -> Result<()> {
    super::organization_id(actual)?;
    if expected.is_some_and(|org| org != actual) {
        return Err(Failure::refused(
            "organization_mismatch",
            "the verified account differs from the selected organization",
        ));
    }
    Ok(())
}

async fn select_with(
    store: &dyn Store,
    origin: &str,
    organization: Option<&str>,
    credential: Option<crate::credential_sources::AcquiredCredential>,
    api: Option<String>,
    mechanism: super::ControlAuth,
) -> Result<Option<Selection>> {
    if let Some(org) = organization {
        super::organization_id(org)?;
    }
    if mechanism == super::ControlAuth::AutomationEnv {
        let token = credential
            .as_ref()
            .map(|credential| acquired_bearer(credential, origin).map(str::to_owned))
            .transpose()?;
        let token = automation(origin, token, api)?.ok_or_else(|| {
            Failure::refused(
                "automation_credential_required",
                "automation targets require OMNIGRAPH_CONTROL_TOKEN and OMNIGRAPH_CONTROL_API",
            )
        })?;
        let credential = credential.ok_or_else(Failure::protocol)?;
        let (identity, credential) = verify_external(origin, organization, credential)
            .await
            .map_err(|failure| scrub(failure, &token))?;
        return Ok(Some(Selection {
            account_id: identity.account_id.clone(),
            principal_id: identity.principal_id.clone(),
            source: Source::Automation {
                credential: Box::new(tokio::sync::Mutex::new(credential)),
                identity,
            },
        }));
    }
    Ok(
        renewal::load_selected(store, origin, organization)?.map(|saved| Selection {
            account_id: saved.identity.account_id.clone(),
            principal_id: saved.identity.principal_id.clone(),
            source: Source::Human(saved.identity),
        }),
    )
}

async fn configured_token(
    origin: &str,
) -> Result<Option<crate::credential_sources::AcquiredCredential>> {
    let auth = crate::operator_routing::AUTH
        .try_with(Clone::clone)
        .ok()
        .flatten()
        .ok_or_else(|| {
            Failure::refused("credential_binding_required", "select a configured profile")
        })?;
    if canonical_origin(auth.owner.route())? != canonical_origin(origin)? {
        return Err(Failure::refused(
            "credential_origin_mismatch",
            "selected owner belongs to another service route",
        ));
    }
    auth.acquire_credential().await.map_err(|error| {
        if error.downcast_ref::<crate::credential_sources::CredentialError>()
            == Some(&crate::credential_sources::CredentialError::Expired)
        {
            return Failure::refused(
                "credential_expired",
                "the captured control credential has expired; no request was sent",
            );
        }
        Failure::refused(
            "credential_unavailable",
            "selected credential source failed; no fallback was attempted",
        )
    })
}

pub(super) async fn select(
    origin: &str,
    organization: Option<&str>,
    mechanism: super::ControlAuth,
) -> Result<Selection> {
    let _lock = if mechanism == super::ControlAuth::HumanDevice {
        Some(coordination::lock(origin).await?)
    } else {
        None
    };
    if mechanism == super::ControlAuth::HumanDevice {
        return select_human_with(&AUTHKIT_STORE, origin, organization).await;
    }
    let selected = select_with(
        &AUTHKIT_STORE,
        origin,
        organization,
        if mechanism == super::ControlAuth::AutomationEnv {
            configured_token(origin).await?
        } else {
            None
        },
        if mechanism == super::ControlAuth::AutomationEnv {
            Some(origin.to_owned())
        } else {
            None
        },
        mechanism,
    )
    .await?
    .ok_or_else(login_required)?;
    Ok(selected)
}

async fn select_human_with(
    store: &dyn Store,
    origin: &str,
    organization: Option<&str>,
) -> Result<Selection> {
    let saved = renewal::load_selected(store, origin, organization)?.ok_or_else(login_required)?;
    let provider = provider::Provider::new(&saved.config)?;
    select_human_loaded(store, saved, &provider).await
}

#[cfg(test)]
async fn select_human_with_provider(
    store: &dyn Store,
    origin: &str,
    organization: Option<&str>,
    provider: &provider::Provider,
) -> Result<Selection> {
    let saved = renewal::load_selected(store, origin, organization)?.ok_or_else(login_required)?;
    select_human_loaded(store, saved, provider).await
}

async fn select_human_loaded(
    store: &dyn Store,
    saved: renewal::Session,
    provider: &provider::Provider,
) -> Result<Selection> {
    let (saved, _) = renewal::verified(store, saved, provider).await?;
    Ok(Selection {
        account_id: saved.identity.account_id.clone(),
        principal_id: saved.identity.principal_id.clone(),
        source: Source::Human(saved.identity),
    })
}

impl Selection {
    pub(super) async fn credential(&self, origin: &str) -> Result<String> {
        match &self.source {
            Source::Automation {
                credential,
                identity,
            } => {
                let authentication = crate::operator_routing::AUTH
                    .try_with(Clone::clone)
                    .ok()
                    .flatten();
                if let Some(auth) = &authentication {
                    auth.ensure_current().map_err(|error| {
                        if let Some(refusal) = error.downcast_ref::<crate::helpers::CodedRefusal>()
                        {
                            Failure::refused("configuration_busy", &refusal.message)
                        } else {
                            Failure::refused(
                                "credential_generation_changed",
                                "the selected credential owner changed; start a fresh invocation",
                            )
                        }
                    })?;
                }
                let mut credential = credential.lock().await;
                if matches!(
                    credential.bearer_for(credential.request(), OffsetDateTime::now_utc()),
                    Err(crate::credential_sources::CredentialError::Expired)
                ) {
                    let fresh = configured_token(origin)
                        .await?
                        .ok_or_else(Failure::protocol)?;
                    let (verified, fresh) =
                        verify_external(origin, Some(&self.account_id), fresh).await?;
                    if !identity.matches_profile(
                        &verified,
                        authentication.as_ref().map(|auth| &auth.profile),
                    ) {
                        return Err(Failure::refused(
                            "session_identity_mismatch",
                            "the renewed credential names another identity",
                        ));
                    }
                    *credential = fresh;
                }
                acquired_bearer(&credential, origin).map(str::to_owned)
            }
            Source::Human(identity) => {
                let _lock = coordination::lock(origin).await?;
                renewal::credential(&AUTHKIT_STORE, origin, identity).await
            }
        }
    }

    pub(super) async fn renew_before_issuance(&self, origin: &str) -> Result<bool> {
        let Source::Automation {
            credential,
            identity,
        } = &self.source
        else {
            return Ok(false);
        };
        let Some(auth) = crate::operator_routing::AUTH
            .try_with(Clone::clone)
            .ok()
            .flatten()
        else {
            return Ok(false);
        };
        if !auth.renewable() {
            return Ok(false);
        }
        let mut current = credential.lock().await;
        let fresh = auth.renew_control_credential(&current).await.map_err(|_| {
            Failure::refused(
                "credential_unavailable",
                "the selected provider could not renew; no fallback was attempted",
            )
        })?;
        let (verified, fresh) = verify_external(origin, Some(&self.account_id), fresh).await?;
        if !identity.matches_profile(&verified, Some(&auth.profile)) {
            return Err(Failure::refused(
                "session_identity_mismatch",
                "the renewed credential names another identity",
            ));
        }
        *current = fresh;
        Ok(true)
    }
}

pub(super) async fn cache_lock(key: &str) -> Result<LockGuard> {
    coordination::lock(key).await
}

pub(super) fn local_status(_origin: &str, _organization: Option<&str>) -> Value {
    json!({"availability":"unknown","identity":"unknown","reason":"noninteractive secure-store inspection is unavailable"})
}

async fn selected_principal_with(
    store: &dyn Store,
    origin: &str,
    organization: Option<&str>,
    credential: Option<crate::credential_sources::AcquiredCredential>,
    api: Option<String>,
    mechanism: super::ControlAuth,
) -> Result<Option<String>> {
    // A valid data credential keeps its independent lifetime after control
    // credentials are removed. Absence cannot fall back to human custody.
    if mechanism == super::ControlAuth::AutomationEnv && credential.is_none() && api.is_none() {
        return Ok(None);
    }
    Ok(
        select_with(store, origin, organization, credential, api, mechanism)
            .await?
            .map(|s| s.principal_id),
    )
}

pub(super) async fn selected_principal(
    origin: &str,
    organization: &str,
    mechanism: super::ControlAuth,
) -> Result<Option<String>> {
    let _lock = if mechanism == super::ControlAuth::HumanDevice {
        Some(coordination::lock(origin).await?)
    } else {
        None
    };
    selected_principal_with(
        &AUTHKIT_STORE,
        origin,
        Some(organization),
        if mechanism == super::ControlAuth::AutomationEnv {
            configured_token(origin).await?
        } else {
            None
        },
        if mechanism == super::ControlAuth::AutomationEnv {
            Some(origin.to_owned())
        } else {
            None
        },
        mechanism,
    )
    .await
}

fn bounded_string<'a>(value: &'a Value, name: &str, max: usize) -> Result<&'a str> {
    value
        .get(name)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty() && s.len() <= max && !s.chars().any(char::is_control))
        .ok_or_else(Failure::protocol)
}

fn verification_uri(uri: &str) -> Result<()> {
    let url = url::Url::parse(uri).map_err(|_| Failure::protocol())?;
    if uri.len() > 4096
        || url.scheme() != "https"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(Failure::protocol());
    }
    Ok(())
}

fn scrub(mut failure: Failure, secret: &str) -> Failure {
    scrub_value(&mut failure.body, secret);
    failure
}

pub(super) fn scrub_value(value: &mut Value, secret: &str) {
    match value {
        Value::String(s) => *s = s.replace(secret, "[redacted]"),
        Value::Array(items) => {
            for item in items {
                scrub_value(item, secret);
            }
        }
        Value::Object(items) => {
            for field in [
                "access_token",
                "refresh_token",
                "device_code",
                "id_token",
                "client_secret",
                "csrf_token",
            ] {
                items.remove(field);
            }
            let original = std::mem::take(items);
            for (key, mut item) in original {
                scrub_value(&mut item, secret);
                items.insert(key.replace(secret, "[redacted]"), item);
            }
        }
        _ => {}
    }
}

fn seconds(value: f64, minimum: u64, maximum: u64) -> Result<u64> {
    if !value.is_finite()
        || value.fract() != 0.0
        || value < minimum as f64
        || value > maximum as f64
    {
        return Err(Failure::protocol());
    }
    Ok(value as u64)
}

#[derive(Debug)]
pub(crate) struct LoginReceipt {
    pub(crate) body: Value,
    pub(crate) created_session: bool,
}

impl LoginReceipt {
    pub(crate) fn write_registration(
        &self,
        name: &str,
        route: &str,
        json: bool,
        stdout: &mut dyn Write,
    ) -> color_eyre::Result<()> {
        let organization = &self.body["data"]["account_id"];
        if !json {
            let details = super::session_details(&self.body).ok_or_else(Failure::protocol)?;
            write!(stdout, "Registered profile {name} on {route}\n{details}")?;
            return Ok(());
        }
        crate::output::write_json(
            &serde_json::json!({"registered":name,"profile":name,"organization_id":organization}),
            stdout,
        )
    }
}

#[cfg(test)]
async fn login_with(
    store: &dyn Store,
    origin: &str,
    config: provider::Config,
    provider: &provider::Provider,
    organization: Option<&str>,
    stderr: &mut dyn Write,
) -> Result<LoginReceipt> {
    let cached = renewal::validate_custody(store, origin)?;
    login_validated(
        store,
        origin,
        config,
        provider,
        organization,
        OrganizationChoice::Refuse,
        stderr,
        cached,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn login_validated(
    store: &dyn Store,
    origin: &str,
    config: provider::Config,
    provider: &provider::Provider,
    organization: Option<&str>,
    choice: OrganizationChoice<'_>,
    stderr: &mut dyn Write,
    cached: Vec<renewal::Session>,
) -> Result<LoginReceipt> {
    if replacement_principal().is_none()
        && organization.is_some()
        && let Some(saved) = cached
            .into_iter()
            .find(|saved| Some(saved.identity.account_id.as_str()) == organization)
        && saved.config == config
    {
        // A saved session needs no new provider sign-in while it renews or
        // verifies; one the provider refused, or that could not renew, does.
        match renewal::verified(store, saved, provider).await {
            Ok((_, body)) => {
                return Ok(LoginReceipt {
                    body,
                    created_session: false,
                });
            }
            Err(error)
                if matches!(
                    error.body["type"].as_str(),
                    Some("login_required" | "unauthenticated" | "refresh_outcome_unknown")
                ) => {}
            Err(error) => return Err(error),
        }
    }
    let started = Instant::now();
    let device = provider
        .device(&config)
        .await
        .map_err(|error| provider::failure(&error))?;
    validate_token(&device.device_code)?;
    if device.user_code.is_empty()
        || device.user_code.len() > 128
        || device.user_code.chars().any(char::is_control)
    {
        return Err(Failure::protocol());
    }
    verification_uri(&device.verification_uri)?;
    let uri = device
        .verification_uri_complete
        .as_deref()
        .unwrap_or(&device.verification_uri);
    verification_uri(uri)?;
    if uri.contains(&device.device_code) || device.user_code.contains(&device.device_code) {
        return Err(Failure::protocol());
    }
    let lifetime = seconds(device.expires_in, 1, 600)?;
    let mut interval = seconds(device.interval.unwrap_or(5.0), 5, 600)?;
    let deadline = started + Duration::from_secs(lifetime);
    let instruction = if device.verification_uri_complete.is_some() {
        "If prompted, enter code"
    } else {
        "Enter code"
    };
    write_diagnostic(
        stderr,
        format_args!(
            "Open {uri}\n{instruction} {}\nWaiting for approval...\n",
            device.user_code
        ),
    )?;
    loop {
        let next = Instant::now() + Duration::from_secs(interval);
        if next >= deadline {
            return Err(Failure::refused(
                "device_expired",
                "device sign-in expired; run login --target NAME again",
            ));
        }
        tokio::time::sleep_until(next).await;
        let reply = tokio::time::timeout_at(deadline, provider.poll(&device.device_code))
            .await
            .map_err(|_| {
                Failure::refused(
                    "device_expired",
                    "device sign-in expired; run login --target NAME again",
                )
            })?;
        match reply {
            Ok(tokens) => {
                return accept_device(
                    store,
                    origin,
                    config,
                    provider,
                    tokens,
                    organization,
                    choice,
                    stderr,
                )
                .await
                .map(|body| LoginReceipt {
                    body,
                    created_session: true,
                });
            }
            Err(error) if error.code() == Some("authorization_pending") => {}
            Err(error) if error.code() == Some("slow_down") => {
                interval = interval.saturating_add(5).min(600);
            }
            Err(error) => return Err(provider::failure(&error)),
        }
    }
}

/// How a login that named no organization settles on one when the person is
/// an active member of several. A profile is bound to one organization for
/// good, so it is never the one a browser session happened to carry.
pub(crate) enum OrganizationChoice<'a> {
    /// No one to ask: refuse, and list the organizations to choose from.
    Refuse,
    /// Ask on the terminal: the list goes to stderr and the answer is read
    /// from here.
    Ask(&'a mut dyn Read),
}

/// The answers a person gets to give before the sign-in is abandoned.
const CHOICE_ATTEMPTS: usize = 3;

fn several_organizations(listed: &[super::organization::Membership], why: &str) -> Failure {
    let organizations: Vec<String> = listed
        .iter()
        .map(super::organization::Membership::label)
        .collect();
    let mut failure = Failure::refused(
        "organization_required",
        &format!(
            "{why}; run login again with --organization ORG_ID, one of: {}",
            organizations.join(", ")
        ),
    );
    failure.body["organizations"] = json!(listed);
    failure
}

/// Asks which of `listed` the profile is for. An answer is a row's number or
/// an organization ID; an end of input, or [`CHOICE_ATTEMPTS`] answers that
/// name none, abandons the sign-in.
fn ask_organization(
    listed: &[super::organization::Membership],
    signed: &str,
    input: &mut dyn Read,
    stderr: &mut dyn Write,
) -> Result<String> {
    let mut rows = String::from("You are an active member of several organizations:\n");
    for (index, organization) in listed.iter().enumerate() {
        rows.push_str(&format!(
            "  {}. {}{}\n",
            index + 1,
            organization.label(),
            if organization.organization_id == signed {
                "  · the one this sign-in opened"
            } else {
                ""
            }
        ));
    }
    write_diagnostic(stderr, format_args!("{rows}"))?;
    for _ in 0..CHOICE_ATTEMPTS {
        write_diagnostic(
            stderr,
            format_args!(
                "Organization for this profile [1-{} or an organization ID]: ",
                listed.len()
            ),
        )?;
        let line = crate::input::read_line(input).map_err(|_| {
            several_organizations(listed, "the organization choice could not be read")
        })?;
        if line.is_empty() {
            break;
        }
        let answer = line.trim();
        let chosen = answer
            .parse::<usize>()
            .ok()
            .and_then(|number| listed.get(number.checked_sub(1)?))
            .or_else(|| {
                listed
                    .iter()
                    .find(|organization| organization.organization_id == answer)
            });
        if let Some(chosen) = chosen {
            return Ok(chosen.organization_id.clone());
        }
    }
    Err(several_organizations(listed, "no organization was chosen"))
}

/// Select the sole active membership, or ask the person to choose. Their wait is
/// unbounded, so this runs before the claims lock and the network deadline
/// of [`accept_device`]; it reads no saved state and keeps nothing.
async fn settle_organization(
    origin: &str,
    tokens: &workos::AuthenticateResponse,
    initial: &renewal::Claims,
    choice: OrganizationChoice<'_>,
    stderr: &mut dyn Write,
) -> Result<String> {
    // The API authenticates a person's session by its organization, so a
    // sign-in without one cannot ask it which organizations there are.
    let signed = initial
        .organization()
        .ok_or_else(renewal::organization_required)?;
    let access: &str = tokens.access_token.as_ref();
    let api = Api::new(origin.into(), Some(access.to_owned()))?;
    let listed = super::organization::list_memberships(&api)
        .await
        .map(|(_, listed)| listed)
        .map_err(|error| {
            let error = scrub(error, access);
            if error.response_status == Some(reqwest::StatusCode::NOT_FOUND) {
                // An API that cannot say whether there are others cannot make
                // this sign-in's organization the right one by default.
                return Failure::refused(
                    "organization_required",
                    "this API does not list your organizations; run login again with --organization ORG_ID",
                );
            }
            error
        })?;
    match listed.as_slice() {
        [] => Err(Failure::refused(
            "organization_required",
            "no active organization membership was found; join an organization before signing in",
        )),
        [only] => Ok(only.organization_id.clone()),
        _ => match choice {
            OrganizationChoice::Refuse => Err(several_organizations(
                &listed,
                "you are an active member of several organizations and this login names none",
            )),
            OrganizationChoice::Ask(input) => ask_organization(&listed, signed, input, stderr),
        },
    }
}

/// Revokes a device sign-in that will not be kept, once it is known to be a
/// new session and none this machine already holds. Best effort: the tokens
/// are dropped either way, and without its refresh token the session cannot
/// be renewed.
async fn discard_device_session(
    store: &dyn Store,
    origin: &str,
    config: &provider::Config,
    tokens: &workos::AuthenticateResponse,
    initial: &renewal::Claims,
) {
    let _claims_lock = if crate::operator_routing::journal_owner().is_some() {
        match coordination::global_session_lock().await {
            Ok(lock) => Some(lock),
            Err(_) => return,
        }
    } else {
        None
    };
    if renewal::check_device_session(store, origin, config, initial).is_ok() {
        let access: &str = tokens.access_token.as_ref();
        renewal::revoke(origin, access.to_owned()).await;
    }
}

#[allow(clippy::too_many_arguments)]
async fn accept_device(
    store: &dyn Store,
    origin: &str,
    config: provider::Config,
    provider: &provider::Provider,
    tokens: workos::AuthenticateResponse,
    organization: Option<&str>,
    choice: OrganizationChoice<'_>,
    stderr: &mut dyn Write,
) -> Result<Value> {
    let initial = renewal::device_claims(&config, &tokens, OffsetDateTime::now_utc())?;
    let settled = match organization {
        Some(organization) => organization.to_owned(),
        None => match settle_organization(origin, &tokens, &initial, choice, stderr).await {
            Ok(organization) => organization,
            Err(error) => {
                // A sign-in without an organization is no session the API
                // knows, so there is nothing it could revoke.
                if tokens.organization_id.is_some() {
                    discard_device_session(store, origin, &config, &tokens, &initial).await;
                }
                return Err(error);
            }
        },
    };
    finish_device(store, origin, config, provider, tokens, initial, &settled).await
}

/// The access token was checked when received. It may have expired during the
/// prompt, so check custody here and renew it before verifying the chosen session.
async fn finish_device(
    store: &dyn Store,
    origin: &str,
    config: provider::Config,
    provider: &provider::Provider,
    tokens: workos::AuthenticateResponse,
    initial: renewal::Claims,
    organization: &str,
) -> Result<Value> {
    let _claims_lock = if crate::operator_routing::journal_owner().is_some() {
        Some(coordination::global_session_lock().await?)
    } else {
        None
    };
    // Keychain reads can require interactive OS consent. Complete the cached
    // session collision check under the origin lock before timing network work.
    renewal::check_device_session(store, origin, &config, &initial)?;
    let (saved, body) = tokio::time::timeout(Duration::from_secs(35), async {
        let tokens =
            renewal::select_device_organization(&config, provider, tokens, initial, organization)
                .await?;
        renewal::accept(origin, config, tokens).await
    })
    .await
    .map_err(|_| renewal::unknown())??;
    if let Err(error) = check_account(Some(organization), &saved.identity.account_id) {
        saved.revoke().await;
        return Err(error);
    }
    if let Err(error) =
        renewal::check_replacement(store, &saved, replacement_principal().as_deref())
    {
        saved.revoke().await;
        return Err(error);
    }
    if replacement_principal().is_some() {
        if let Some(auth) = crate::operator_routing::AUTH
            .try_with(Clone::clone)
            .ok()
            .flatten()
        {
            let cleanup = auth
                .invalidate()
                .map_err(|_| keychain_failed())
                .and_then(|()| clear_data());
            if let Err(error) = cleanup {
                saved.revoke().await;
                return Err(error);
            }
        }
    }
    if let Err(error) = renewal::save(store, &saved) {
        // We cannot retain the new renewable session. Revoke it when possible
        // without obscuring the custody failure or touching another session.
        saved.revoke().await;
        return Err(error);
    }
    Ok(body)
}

tokio::task_local! { static REPLACE_PRINCIPAL: Option<String>; }

fn replacement_principal() -> Option<String> {
    REPLACE_PRINCIPAL.try_with(Clone::clone).ok().flatten()
}

pub(super) async fn login_replacing(
    origin: String,
    organization: Option<&str>,
    principal: Option<&str>,
    stderr: &mut dyn Write,
) -> Result<Value> {
    let _lock = coordination::lock(&origin).await?;
    // An existing profile names its organization, so there is nothing to ask.
    REPLACE_PRINCIPAL
        .scope(
            principal.map(str::to_owned),
            login_locked(&origin, organization, OrganizationChoice::Refuse, stderr),
        )
        .await
        .map(|receipt| receipt.body)
}

/// Keeps a new profile's credential in the creating invocation's custody until
/// the config edit publishes the profile or the new session is discarded.
pub(crate) struct ProfileRegistration<'a> {
    origin: &'a str,
    organization: Option<&'a str>,
    _lock: LockGuard,
}

impl<'a> ProfileRegistration<'a> {
    pub(crate) async fn begin(origin: &'a str, organization: Option<&'a str>) -> Result<Self> {
        if let Some(id) = organization {
            super::organization_id(id)?;
        }
        Ok(Self {
            origin,
            organization,
            _lock: coordination::lock(origin).await?,
        })
    }

    pub(crate) async fn login(
        &self,
        choice: OrganizationChoice<'_>,
        stderr: &mut dyn Write,
    ) -> Result<LoginReceipt> {
        login_locked(self.origin, self.organization, choice, stderr).await
    }

    pub(crate) async fn discard(&self, organization: &str) -> Result<()> {
        // An unpublished profile has acquired no data credentials. Other API
        // bindings of this profile name share the data-credential index.
        renewal::logout(&AUTHKIT_STORE, self.origin, Some(organization)).await?;
        Ok(())
    }
}

async fn login_locked(
    origin: &str,
    organization: Option<&str>,
    choice: OrganizationChoice<'_>,
    stderr: &mut dyn Write,
) -> Result<LoginReceipt> {
    let cached = renewal::validate_custody(&AUTHKIT_STORE, origin)?;
    let config = provider::Config::discover(origin).await?;
    let provider = provider::Provider::new(&config)?;
    login_validated(
        &AUTHKIT_STORE,
        origin,
        config,
        &provider,
        organization,
        choice,
        stderr,
        cached,
    )
    .await
}

pub(super) async fn logout(origin: String, organization: Option<&str>) -> Result<Value> {
    let _lock = coordination::lock(&origin).await?;
    logout_after_data_cleanup(&AUTHKIT_STORE, &origin, organization, clear_data).await
}

async fn logout_after_data_cleanup(
    sessions: &dyn Store,
    origin: &str,
    organization: Option<&str>,
    cleanup: impl FnOnce() -> Result<()>,
) -> Result<Value> {
    cleanup()?;
    renewal::logout(sessions, origin, organization).await
}

#[cfg(test)]
pub(super) mod tests;

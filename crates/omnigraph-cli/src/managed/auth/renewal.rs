//! Provider credentials and their exact identity remain in the OS keychain.
use super::*;
use crate::managed::{MAX_BODY, ResponseLimits};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use sha2::{Digest as _, Sha256};

const MAX_CACHE: usize = 64 * 1024;
const HUMAN_SESSION_LIFETIME: time::Duration = time::Duration::days(30);
/// A saved access token closer than this to its expiry is renewed first.
const RENEW_AHEAD: time::Duration = time::Duration::seconds(30);
/// The network time one renewal or verification may take while it holds the
/// origin lock: less than the 40 seconds another invocation waits for it.
const RENEWAL_DEADLINE: Duration = Duration::from_secs(35);
/// The part of [`RENEWAL_DEADLINE`] the provider exchange may use, leaving
/// at least one verification attempt after it.
const EXCHANGE_BUDGET: Duration = Duration::from_secs(20);
const EXCHANGE_ATTEMPT: Duration = Duration::from_secs(6);
/// The managed API answers a session read within its authority budget, and
/// bounds each identity-provider call it makes inside that budget. These are
/// the control plane's limits, not this client's.
const API_AUTHORITY_BUDGET: Duration = Duration::from_secs(30);
const API_PROVIDER_CALL: Duration = Duration::from_secs(10);
/// Connection setup and delivery on top of the API's own time.
const TRANSPORT_MARGIN: Duration = Duration::from_secs(2);
const RETRY_BACKOFF: [Duration; 2] = [Duration::from_millis(250), Duration::from_secs(1)];
/// The seconds a fresh device token must still have for its verification:
/// [`RENEWAL_DEADLINE`] and the [`RENEW_AHEAD`] a saved token is renewed ahead of.
const VERIFY_MARGIN: i64 = RENEWAL_DEADLINE.as_secs() as i64 + RENEW_AHEAD.whole_seconds();

/// What a saved session's tokens may be used for. The wire names are those
/// of the saved format, which earlier releases also read.
#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
pub(super) enum RefreshState {
    /// The API verified the access token for the pinned identity, and the
    /// refresh token is the newest the provider returned.
    #[serde(rename = "ready")]
    Verified,
    /// The refresh token is the newest this machine holds, and the access
    /// token is not authority until the API verifies it. Earlier releases
    /// wrote this before an exchange whose outcome they might not learn.
    #[serde(rename = "pending")]
    Unverified,
    /// The provider refused the refresh token: only a new login continues.
    #[serde(rename = "login_required")]
    LoginRequired,
}

#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Identity {
    pub principal_id: String,
    pub account_id: String,
    subject: String,
    session_id: String,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Session {
    version: u8,
    origin: String,
    pub config: provider::Config,
    pub identity: Identity,
    access_token: String,
    expires_at: String,
    refresh_token: String,
    pub refresh_expires_at: String,
    pub state: RefreshState,
}

impl Session {
    pub(super) async fn revoke(&self) -> bool {
        revoke(&self.origin, self.access_token.clone()).await
    }
}

#[derive(Deserialize)]
pub(super) struct Claims {
    iss: String,
    sub: String,
    sid: String,
    org_id: Option<String>,
    client_id: String,
    iat: i64,
    exp: i64,
}

impl Claims {
    /// The organization the token names, if the sign-in selected one.
    pub(super) fn organization(&self) -> Option<&str> {
        self.org_id.as_deref()
    }
}

/// A session, its index or its metadata, as this machine saved it, fails a
/// local check. `detail` names the check; it is a fixed text, never derived
/// from the saved material.
fn invalid(detail: &'static str) -> Failure {
    Failure::refused("credential_invalid", detail)
}

/// What the identity provider just returned does not fit the sign-in
/// configuration the API publishes, or is malformed. Nothing saved is at
/// fault, and signing in again does not help while the two disagree.
fn provider_invalid(detail: &'static str) -> Failure {
    Failure::refused("provider_response_invalid", detail)
}

/// A sign-in that selected no organization cannot become a session: every
/// session, saved or verified, belongs to one.
pub(super) fn organization_required() -> Failure {
    Failure::refused(
        "organization_required",
        "this sign-in selected no organization; run login again with --organization ORG_ID",
    )
}

/// Where a token under check came from, which decides its refusal's code.
#[derive(Clone, Copy)]
pub(super) enum Source {
    /// Read from this machine's secure store.
    Saved,
    /// Just returned by the identity provider.
    Provider,
}

impl Source {
    fn refuse(self, detail: &'static str) -> Failure {
        match self {
            Self::Saved => invalid(detail),
            Self::Provider => provider_invalid(detail),
        }
    }
}

pub(super) fn timestamp(value: &str) -> Result<OffsetDateTime> {
    OffsetDateTime::parse(value, &Rfc3339)
        .map_err(|_| invalid("a session time is not an RFC 3339 timestamp"))
}

fn claims(
    token: &str,
    config: &provider::Config,
    allow_expired: bool,
    source: Source,
) -> Result<Claims> {
    let claims = provider_claims(
        token,
        config,
        allow_expired,
        source,
        OffsetDateTime::now_utc(),
    )?;
    if claims.org_id.is_none() {
        return Err(source.refuse("the access token names no organization"));
    }
    Ok(claims)
}

// A fresh device session can be organizationless. Saved credentials and resource
// verification still use claims(), which requires an organization.
fn provider_claims(
    token: &str,
    config: &provider::Config,
    allow_expired: bool,
    source: Source,
    observed_at: OffsetDateTime,
) -> Result<Claims> {
    validate_token(token)
        .map_err(|_| source.refuse("the access token is empty, too long or not printable ASCII"))?;
    let parts: Vec<_> = token.split('.').collect();
    if parts.len() != 3 || parts.iter().any(|part| part.is_empty()) {
        return Err(source.refuse("the access token is not a three-part JWT"));
    }
    // Metadata checks do not authenticate a JWT. The resource server verifies it.
    let unreadable = || source.refuse("the access token's claims cannot be read");
    let claims: Claims =
        serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[1]).map_err(|_| unreadable())?)
            .map_err(|_| unreadable())?;
    let now = observed_at.unix_timestamp();
    if claims.iss != config.issuer {
        return Err(source.refuse(
            "the access token's issuer is not the issuer the API's sign-in configuration names",
        ));
    }
    if claims.client_id != config.client_id {
        return Err(source.refuse(
            "the access token was issued to another client than the API's sign-in configuration names",
        ));
    }
    if claims
        .org_id
        .as_ref()
        .is_some_and(|org| !org.starts_with("org_") || super::super::organization_id(org).is_err())
    {
        return Err(source.refuse("the access token's organization ID is malformed"));
    }
    if [&claims.sub, &claims.sid].iter().any(|s| {
        s.is_empty() || s.len() > 1024 || s.chars().any(|c| c.is_control() || c.is_whitespace())
    }) {
        return Err(source.refuse(
            "the access token's subject or session ID is empty, too long or contains whitespace",
        ));
    }
    if claims.iat > now + 60 {
        return Err(source.refuse(
            "the access token was issued more than 60 seconds in the future; check this machine's clock",
        ));
    }
    if claims.exp <= claims.iat
        || claims
            .exp
            .checked_sub(claims.iat)
            .is_none_or(|lifetime| lifetime > 900)
    {
        return Err(source.refuse("the access token's lifetime is not between 1 and 900 seconds"));
    }
    if !allow_expired && claims.exp <= now {
        return Err(source.refuse("the access token has expired"));
    }
    Ok(claims)
}

fn key(saved: &Session) -> Result<String> {
    let tuple = (
        &saved.origin,
        "workos_authkit",
        &saved.config.issuer,
        &saved.config.client_id,
        &saved.identity.account_id,
        &saved.identity.principal_id,
        &saved.identity.subject,
        &saved.identity.session_id,
    );
    let bytes = serde_json::to_vec(&tuple)
        .map_err(|_| invalid("a session's storage key cannot be derived"))?;
    Ok(format!("credential:{:x}", Sha256::digest(bytes)))
}

fn parse(raw: &str, origin: &str) -> Result<Session> {
    if raw.len() > MAX_CACHE {
        return Err(invalid("a saved session is larger than 64 KiB"));
    }
    crate::local_record::check(
        raw.as_bytes(),
        &omnigraph_formats::cli::session::FORMAT,
        "restore",
    )
    .map_err(|detail| Failure::refused("credential_invalid", &detail))?;
    let saved: Session = serde_json::from_str(raw)
        .map_err(|_| invalid("a saved session is not in the format this CLI reads"))?;
    saved.config.validate()?;
    let decoded = claims(&saved.access_token, &saved.config, true, Source::Saved)?;
    validate_token(&saved.refresh_token)
        .map_err(|_| invalid("a saved refresh token is empty, too long or not printable ASCII"))?;
    let expiry = timestamp(&saved.expires_at)?;
    let refresh_expiry = timestamp(&saved.refresh_expires_at)?;
    let now = OffsetDateTime::now_utc();
    if saved.origin != origin || canonical_origin(origin)? != origin {
        return Err(invalid("a saved session belongs to another API origin"));
    }
    if Some(saved.identity.account_id.as_str()) != decoded.org_id.as_deref() {
        return Err(invalid(
            "a saved session's organization differs from its access token's",
        ));
    }
    if saved.identity.subject != decoded.sub || saved.identity.session_id != decoded.sid {
        return Err(invalid(
            "a saved session's subject or session ID differs from its access token's",
        ));
    }
    if saved.identity.principal_id.is_empty()
        || saved.identity.principal_id.len() > 1024
        || saved
            .identity
            .principal_id
            .chars()
            .any(|c| c.is_control() || c.is_whitespace())
    {
        return Err(invalid(
            "a saved session's principal ID is empty, too long or contains whitespace",
        ));
    }
    if expiry > token_expiry(&decoded)? || expiry > refresh_expiry {
        return Err(invalid(
            "a saved session expires later than its access token or its sign-in deadline",
        ));
    }
    if refresh_expiry > now + HUMAN_SESSION_LIFETIME + MAX_METADATA_CLOCK_SKEW {
        return Err(invalid(
            "a saved session's sign-in deadline is more than 30 days away; check this machine's clock",
        ));
    }
    Ok(saved)
}

fn token_expiry(claims: &Claims) -> Result<OffsetDateTime> {
    OffsetDateTime::from_unix_timestamp(claims.exp)
        .map_err(|_| invalid("an access token's expiry is not a representable time"))
}

/// The saved index names a session the store does not hold.
fn missing() -> Failure {
    invalid("the saved session index names a session the secure store does not hold")
}

/// A saved session is not the one its index entry describes.
fn misfiled() -> Failure {
    invalid("a saved session is filed under another identity's key or organization")
}

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Index {
    version: u8,
    sessions: std::collections::BTreeMap<String, String>,
}

fn index(store: &dyn Store, origin: &str) -> Result<Index> {
    let Some(raw) = store.get(origin)? else {
        return Ok(Index {
            version: omnigraph_formats::cli::session_index::V2,
            sessions: Default::default(),
        });
    };
    if raw.len() > MAX_CACHE {
        return Err(invalid("the saved session index is larger than 64 KiB"));
    }
    crate::local_record::check(
        raw.as_bytes(),
        &omnigraph_formats::cli::session_index::FORMAT,
        "lookup",
    )
    .map_err(|detail| Failure::refused("credential_invalid", &detail))?;
    let index: Index = serde_json::from_str(&raw)
        .map_err(|_| invalid("the saved session index is not in the format this CLI reads"))?;
    if index.sessions.len() > 128
        || index.sessions.iter().any(|(org, key)| {
            super::super::organization_id(org).is_err()
                || !key.starts_with("credential:")
                || key.len() != 75
                || !key[11..].bytes().all(|b| b.is_ascii_hexdigit())
        })
    {
        return Err(invalid(
            "the saved session index has another version or a malformed entry",
        ));
    }
    Ok(index)
}

/// Check the bounded cache without selecting an organization or renewing a session.
pub(super) fn validate_custody(store: &dyn Store, origin: &str) -> Result<Vec<Session>> {
    let index = index(store, origin)?;
    let mut sessions = Vec::new();
    for (organization, reference) in index.sessions {
        let raw = store.get(&reference)?.ok_or_else(missing)?;
        let saved = parse(&raw, origin)?;
        if key(&saved)? != reference || saved.identity.account_id != organization {
            return Err(misfiled());
        }
        sessions.push(saved);
    }
    Ok(sessions)
}

pub(super) fn load_selected(
    store: &dyn Store,
    origin: &str,
    organization: Option<&str>,
) -> Result<Option<Session>> {
    if let Some(org) = organization {
        super::super::organization_id(org)?;
    }
    let index = index(store, origin)?;
    let selected = match organization {
        Some(org) => index.sessions.get(org).map(|key| (org, key)),
        None if index.sessions.len() > 1 => {
            return Err(Failure::refused(
                "organization_required",
                "multiple organizations are signed in; select a target with an organization_id",
            ));
        }
        None => index
            .sessions
            .iter()
            .next()
            .map(|(org, key)| (org.as_str(), key)),
    };
    let Some((org, selected)) = selected else {
        return Ok(None);
    };
    let raw = store.get(selected)?.ok_or_else(missing)?;
    let saved = parse(&raw, origin)?;
    if key(&saved)? != *selected || saved.identity.account_id != org {
        return Err(misfiled());
    }
    Ok(Some(saved))
}

#[cfg(test)]
pub(super) fn load(store: &dyn Store, origin: &str) -> Result<Option<Session>> {
    load_selected(store, origin, None)
}

pub(super) fn save(store: &dyn Store, saved: &Session) -> Result<()> {
    persist(store, saved, "save")
}

fn persist(store: &dyn Store, saved: &Session, purpose: &'static str) -> Result<()> {
    omnigraph_formats::cli::session::FORMAT
        .select(
            omnigraph_formats::Purpose(purpose),
            u32::from(saved.version),
        )
        .map_err(|_| invalid("the session cannot be written in the saved format"))?;
    let value = serde_json::to_string(saved)
        .map_err(|_| invalid("the session cannot be written in the saved format"))?;
    parse(&value, &saved.origin)?;
    let claim = session_claim(&saved.config, &saved.identity.session_id)?;
    let owner = crate::operator_routing::journal_owner().unwrap_or_else(|| "test-unbound".into());
    if store
        .session_owner(&claim)?
        .is_some_and(|previous| previous != owner)
    {
        return Err(Failure::refused(
            "session_identity_mismatch",
            "provider session belongs to another owner/profile",
        ));
    }
    store.claim_session(&claim, &owner)?;
    let selected = key(saved)?;
    let mut index = index(store, &saved.origin)?;
    let previous = index
        .sessions
        .insert(saved.identity.account_id.clone(), selected.clone());
    if index.sessions.len() > 128 {
        return Err(invalid(
            "this profile already holds sessions for 128 organizations",
        ));
    }
    omnigraph_formats::cli::session_index::FORMAT
        .select(omnigraph_formats::Purpose("save"), u32::from(index.version))
        .map_err(|_| unwritable_index())?;
    // Rotation and its pending marker remain one atomic credential value. The
    // index never chooses a most-recent identity, nor copies refresh secrets.
    store.put(&selected, &value)?;
    if previous.as_ref() != Some(&selected) {
        let encoded = serde_json::to_string(&index).map_err(|_| unwritable_index())?;
        if let Err(error) = store.put(&saved.origin, &encoded) {
            let _ = store.remove(&selected);
            return Err(error);
        }
        if let Some(previous) = previous {
            store.remove(&previous)?;
        }
    }
    Ok(())
}

/// The claims of a device sign-in's fresh tokens, checked against the
/// sign-in configuration and the provider's own response. Reads no saved
/// state, so it says nothing yet about whether the session is new.
pub(super) fn device_claims(
    config: &provider::Config,
    tokens: &workos::AuthenticateResponse,
    received_at: OffsetDateTime,
) -> Result<Claims> {
    let initial = provider_claims(
        tokens.access_token.as_ref(),
        config,
        false,
        Source::Provider,
        received_at,
    )?;
    validate_token(tokens.refresh_token.as_ref()).map_err(|_| {
        provider_invalid("the provider's refresh token is empty, too long or not printable ASCII")
    })?;
    if tokens.user.id != initial.sub || tokens.organization_id != initial.org_id {
        return Err(provider_invalid(
            "the provider's response names another user or organization than its access token",
        ));
    }
    Ok(initial)
}

pub(super) fn check_device_session(
    store: &dyn Store,
    origin: &str,
    config: &provider::Config,
    initial: &Claims,
) -> Result<()> {
    // A provider response must be a new session before it can be selected or
    // revoked. Existing token pairs stay untouched under the caller's origin lock.
    for (org, selected) in index(store, origin)?.sessions {
        let raw = store.get(&selected)?.ok_or_else(missing)?;
        let cached = parse(&raw, origin)?;
        if key(&cached)? != selected || cached.identity.account_id != org {
            return Err(misfiled());
        }
        if cached.config.issuer == config.issuer
            && cached.config.client_id == config.client_id
            && cached.identity.session_id == initial.sid
        {
            return Err(Failure::refused(
                "session_identity_mismatch",
                "device sign-in reused a cached session; start a fresh provider sign-in",
            ));
        }
    }
    if store
        .session_owner(&session_claim(config, &initial.sid)?)?
        .is_some()
    {
        return Err(Failure::refused(
            "session_identity_mismatch",
            "device sign-in reused a previously claimed provider session; start a fresh sign-in",
        ));
    }
    Ok(())
}

fn session_claim(config: &provider::Config, sid: &str) -> Result<String> {
    let bytes = serde_json::to_vec(&(&config.issuer, &config.client_id, sid))
        .map_err(|_| invalid("a provider session's claim key cannot be derived"))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

pub(super) fn check_replacement(
    store: &dyn Store,
    saved: &Session,
    confirmed: Option<&str>,
) -> Result<()> {
    if confirmed.is_some_and(|principal| principal != saved.identity.principal_id) {
        return Err(Failure::refused(
            "principal_replacement_mismatch",
            "verified new principal does not match --replace-principal",
        ));
    }
    if let Some(previous) = load_selected(store, &saved.origin, Some(&saved.identity.account_id))? {
        if previous.identity.principal_id != saved.identity.principal_id
            && confirmed != Some(saved.identity.principal_id.as_str())
        {
            return Err(Failure::refused(
                "principal_replacement_required",
                "profile belongs to another principal; confirm the new verified principal with login --replace-principal PRINCIPAL_ID",
            ));
        }
    }
    Ok(())
}

pub(super) async fn select_device_organization(
    config: &provider::Config,
    provider: &provider::Provider,
    tokens: workos::AuthenticateResponse,
    initial: Claims,
    organization: &str,
) -> Result<workos::AuthenticateResponse> {
    super::super::organization_id(organization)?;
    // A token about to expire cannot outlast its verification, which happens
    // when a person took their time choosing: it is renewed for the same
    // organization, as one for another organization is exchanged.
    if initial.org_id.as_deref() == Some(organization)
        && initial.exp > OffsetDateTime::now_utc().unix_timestamp() + VERIFY_MARGIN
    {
        return Ok(tokens);
    }
    let selected = provider
        .refresh(tokens.refresh_token.as_ref(), organization)
        .await
        .map_err(|error| provider::failure(&error))?;
    let claims = claims(
        selected.access_token.as_ref(),
        config,
        false,
        Source::Provider,
    )?;
    if selected.user.id != initial.sub
        || claims.sub != initial.sub
        || claims.sid != initial.sid
        || selected.organization_id != claims.org_id
    {
        return Err(Failure::refused(
            "session_identity_mismatch",
            "organization selection changed the device sign-in identity",
        ));
    }
    super::check_account(Some(organization), claims.org_id.as_deref().unwrap())?;
    Ok(selected)
}

pub(super) async fn verify(
    origin: &str,
    config: &provider::Config,
    token: &str,
    expected_user: Option<&str>,
    source: Source,
    deadline: Instant,
) -> Result<(Identity, String, Value)> {
    let decoded = claims(token, config, false, source)?;
    if expected_user.is_some_and(|id| id != decoded.sub) {
        return Err(
            source.refuse("the access token names another user than the provider's response")
        );
    }
    let body = verify_session_response(&Api::new(origin.into(), Some(token.into()))?, deadline)
        .await
        .map_err(|error| scrub(error, token))?;
    let data = &body["data"];
    let account = bounded_string(data, "account_id", 1024)?;
    let principal = bounded_string(data, "principal_id", 1024)?;
    let expires = bounded_string(data, "expires_at", 128)?;
    let expiry = timestamp(expires)?;
    // What the API verified must be the session the token describes: a
    // person's, in the token's organization, for no longer than the token.
    let unlisted = || invalid("the API's verified session does not list valid service permissions");
    let permissions: Vec<String> =
        serde_json::from_value(data["service_permissions"].clone()).map_err(|_| unlisted())?;
    super::super::validate_service_permissions(&permissions).map_err(|_| unlisted())?;
    if Some(account) != decoded.org_id.as_deref() {
        return Err(invalid(
            "the API verified the session in another organization than its access token names",
        ));
    }
    if data["kind"] != "human" {
        return Err(invalid(
            "the API verified the session as another kind than a person's sign-in",
        ));
    }
    if expiry <= OffsetDateTime::now_utc() || expiry > token_expiry(&decoded)? {
        return Err(invalid(
            "the API's verified session has expired or outlasts its access token",
        ));
    }
    let identity = Identity {
        principal_id: principal.into(),
        account_id: account.into(),
        subject: decoded.sub,
        session_id: decoded.sid,
    };
    // Provider/API extras never reach normal CLI output.
    let mut output = json!({"data":{"principal_id":principal,"account_id":account,"kind":"human","subject":identity.subject,"service_permissions":permissions,"expires_at":expires},"meta":{"assurance":"verified_human"}});
    scrub_value(&mut output, token);
    Ok((identity, expires.into(), output))
}

/// The earlier of a verified access expiry and the sign-in deadline, which
/// no renewal extends.
fn bounded_expiry(expires_at: &str, refresh_expires_at: &str) -> Result<String> {
    Ok(if timestamp(expires_at)? > timestamp(refresh_expires_at)? {
        refresh_expires_at.into()
    } else {
        expires_at.into()
    })
}

/// A verification's output, stating the session's own deadlines.
fn receipt(mut output: Value, saved: &Session) -> Value {
    output["data"]["expires_at"] = json!(saved.expires_at);
    output["data"]["refresh_expires_at"] = json!(saved.refresh_expires_at);
    output
}

/// Verifies a device sign-in's fresh tokens and builds the session to save.
/// Nothing is saved before this succeeds: the storage key names the
/// principal only the API's verification supplies.
pub(super) async fn accept(
    origin: &str,
    config: provider::Config,
    tokens: workos::AuthenticateResponse,
) -> Result<(Session, Value)> {
    // The provider's tokens are fresh here: a defect in them is the
    // provider's, not a saved session's.
    let organization = tokens
        .organization_id
        .clone()
        .ok_or_else(organization_required)?;
    let access = tokens.access_token.into_inner();
    let refresh = tokens.refresh_token.into_inner();
    validate_token(&refresh).map_err(|_| {
        provider_invalid("the provider's refresh token is empty, too long or not printable ASCII")
    })?;
    let (identity, expires_at, output) = verify(
        origin,
        &config,
        &access,
        Some(&tokens.user.id),
        Source::Provider,
        Instant::now() + RENEWAL_DEADLINE,
    )
    .await
    .map_err(|error| scrub(scrub(error, &access), &refresh))?;
    if identity.account_id != organization {
        return Err(provider_invalid(
            "the provider's response names another organization than its access token",
        ));
    }
    let refresh_expires_at = (OffsetDateTime::now_utc() + HUMAN_SESSION_LIFETIME)
        .format(&Rfc3339)
        .map_err(|_| invalid("the sign-in deadline is not a representable time"))?;
    let saved = Session {
        version: omnigraph_formats::cli::session::V2,
        origin: origin.into(),
        config,
        identity,
        access_token: access,
        expires_at: bounded_expiry(&expires_at, &refresh_expires_at)?,
        refresh_token: refresh,
        refresh_expires_at,
        state: RefreshState::Verified,
    };
    let mut output = receipt(output, &saved);
    scrub_value(&mut output, &saved.refresh_token);
    Ok((saved, output))
}

/// A device sign-in's organization selection did not finish in time.
pub(super) fn unknown() -> Failure {
    Failure::refused(
        "refresh_outcome_unknown",
        "renewal may have completed; run login --target NAME explicitly to recover",
    )
}

/// The provider never confirmed an exchange of the saved refresh token. The
/// saved session is unchanged, so the next invocation asks again with the
/// same token, which the provider either accepts or refuses as spent.
fn unconfirmed() -> Failure {
    Failure::refused(
        "refresh_outcome_unknown",
        "the identity provider did not confirm the renewal; the saved sign-in is kept and the next command retries it",
    )
}

/// The step of a renewal a failure came from.
#[derive(Clone, Copy)]
enum Stage {
    /// The refresh-token exchange with the identity provider.
    Exchange,
    /// The managed API's read of the session an access token names.
    Verify,
}

/// Names the stage, the last HTTP status and the attempts behind a renewal
/// failure. Every value is fixed vocabulary, a status code or a count; the
/// provider's request ID is kept only when it is short printable ASCII.
fn staged(
    mut failure: Failure,
    stage: Stage,
    status: Option<u16>,
    attempts: usize,
    request_id: Option<&str>,
) -> Failure {
    let stage = match stage {
        Stage::Exchange => "exchange",
        Stage::Verify => "verify",
    };
    let request_id = request_id
        .filter(|id| !id.is_empty() && id.len() <= 128 && id.bytes().all(|b| b.is_ascii_graphic()));
    failure.body["renewal"] = json!({
        "stage": stage,
        "status": status,
        "attempts": attempts,
        "provider_request_id": request_id,
    });
    failure
}

async fn retry_pause(
    attempt: usize,
    retry_after: &[reqwest::header::HeaderValue],
    deadline: Instant,
    next_attempt: Duration,
) -> bool {
    let Some(delay) = RETRY_BACKOFF
        .get(attempt)
        .and_then(|delay| retry_delay(retry_after, *delay))
    else {
        return false;
    };
    if Instant::now()
        .checked_add(delay)
        .and_then(|next| next.checked_add(next_attempt))
        .is_none_or(|next| next > deadline)
    {
        return false;
    }
    tokio::time::sleep(delay).await;
    true
}

/// Exchanges the saved refresh token, retrying the same token after a
/// transient failure. A retry is safe whenever it happens: the provider
/// accepts a replay of a token it just rotated, or refuses it as spent
/// (`invalid_grant`) while the session's newest token stays valid. No
/// correctness here depends on how long the provider honours a replay.
async fn exchange(
    provider: &provider::Provider,
    saved: &Session,
    deadline: Instant,
) -> Result<workos::AuthenticateResponse> {
    let deadline = deadline.min(Instant::now() + EXCHANGE_BUDGET);
    let (mut status, mut request_id) = (None, None);
    let mut attempts = 0;
    loop {
        if Instant::now() + EXCHANGE_ATTEMPT > deadline {
            break;
        }
        attempts += 1;
        let outcome = tokio::time::timeout(
            EXCHANGE_ATTEMPT,
            provider.refresh(&saved.refresh_token, &saved.identity.account_id),
        )
        .await;
        let headers = match outcome {
            Ok(Ok(tokens)) => return Ok(tokens),
            Ok(Err(error)) => {
                status = error.status();
                request_id = error.api().and_then(|api| api.request_id.clone());
                if !provider::transient(&error) {
                    return Err(staged(
                        provider::failure(&error),
                        Stage::Exchange,
                        status,
                        attempts,
                        request_id.as_deref(),
                    ));
                }
                error
                    .api()
                    .map(|error| {
                        error
                            .headers
                            .get_all(reqwest::header::RETRY_AFTER)
                            .iter()
                            .cloned()
                            .collect()
                    })
                    .unwrap_or_default()
            }
            Err(_) => {
                (status, request_id) = (None, None);
                Vec::new()
            }
        };
        if !retry_pause(attempts - 1, &headers, deadline, EXCHANGE_ATTEMPT).await {
            break;
        }
    }
    Err(staged(
        unconfirmed(),
        Stage::Exchange,
        status,
        attempts,
        request_id.as_deref(),
    ))
}

pub(in crate::managed) fn verification_unavailable() -> Failure {
    Failure::new(
        "identity_verification_unavailable",
        "could not verify the session with the managed API",
        1,
    )
}

/// Reads the session an access token names, retrying a transient failure.
/// An attempt waits as long as the API may take to answer, so it observes
/// the API's verdict instead of abandoning it and making the API repeat its
/// provider calls; one starts only while it can still outlast one provider
/// call inside the API.
async fn verify_session_response(api: &Api, deadline: Instant) -> Result<Value> {
    let (mut status, mut attempts) = (None, 0);
    let mut failure = verification_unavailable();
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining < API_PROVIDER_CALL + TRANSPORT_MARGIN {
            break;
        }
        let attempt = remaining.min(API_AUTHORITY_BUDGET + TRANSPORT_MARGIN);
        attempts += 1;
        let outcome = tokio::time::timeout(
            attempt,
            api.raw_bounded(
                Method::GET,
                "/v1/auth/session",
                None,
                None,
                ResponseLimits {
                    timeout: attempt,
                    max_body: MAX_BODY,
                    preserved: None,
                    observe_status: true,
                },
            ),
        )
        .await;
        let (next, headers, transient) = match outcome {
            Ok(Ok(response)) if response.status.is_success() => return Ok(response.body),
            Ok(Ok(response)) => {
                status = Some(response.status.as_u16());
                let transient = matches!(response.status.as_u16(), 408 | 429 | 500..=599);
                (
                    Failure {
                        body: response.body,
                        exit: if response.status.is_client_error() {
                            2
                        } else {
                            1
                        },
                        response_status: Some(response.status),
                    },
                    response.retry_after,
                    transient,
                )
            }
            Ok(Err(error)) => {
                status = error
                    .response_status
                    .filter(|status| !status.is_success())
                    .map(|status| status.as_u16());
                let transient = error.body["type"] == "identity_verification_unavailable"
                    && error
                        .response_status
                        .is_none_or(|status| status.is_success());
                (error, Vec::new(), transient)
            }
            Err(_) => {
                status = None;
                (verification_unavailable(), Vec::new(), true)
            }
        };
        failure = next;
        if !transient
            || !retry_pause(
                attempts - 1,
                &headers,
                deadline,
                API_PROVIDER_CALL + TRANSPORT_MARGIN,
            )
            .await
        {
            break;
        }
    }
    Err(staged(failure, Stage::Verify, status, attempts, None))
}

/// Verifies a saved session's access token for its pinned identity, then
/// saves it as verified. On failure the record is left as it was, so an
/// unverified token stays unusable and is verified again next time.
async fn confirm(store: &dyn Store, saved: &mut Session, deadline: Instant) -> Result<Value> {
    let (identity, expires_at, output) = verify(
        &saved.origin,
        &saved.config,
        &saved.access_token,
        None,
        Source::Saved,
        deadline,
    )
    .await
    .map_err(|error| scrub(error, &saved.refresh_token))?;
    if identity != saved.identity {
        return Err(Failure::refused(
            "session_identity_mismatch",
            "the API verified this sign-in for another identity than the profile's",
        ));
    }
    saved.expires_at = bounded_expiry(&expires_at, &saved.refresh_expires_at)?;
    saved.state = RefreshState::Verified;
    persist(store, saved, "renew")?;
    Ok(receipt(output, saved))
}

/// The provider's renewal of `saved`, checked locally against the pinned
/// identity and not yet verified by the API. It keeps the sign-in deadline.
fn rotation(saved: &Session, tokens: workos::AuthenticateResponse) -> Result<Session> {
    let access = tokens.access_token.into_inner();
    let refresh = tokens.refresh_token.into_inner();
    validate_token(&refresh).map_err(|_| {
        provider_invalid("the provider's refresh token is empty, too long or not printable ASCII")
    })?;
    let renewed = claims(&access, &saved.config, false, Source::Provider)?;
    if tokens.user.id != renewed.sub || tokens.organization_id != renewed.org_id {
        return Err(provider_invalid(
            "the provider's response names another user or organization than its access token",
        ));
    }
    if renewed.org_id.as_deref() != Some(saved.identity.account_id.as_str())
        || renewed.sub != saved.identity.subject
        || renewed.sid != saved.identity.session_id
    {
        return Err(Failure::refused(
            "session_identity_mismatch",
            "renewal changed the selected identity or provider profile",
        ));
    }
    let expiry = token_expiry(&renewed)?
        .format(&Rfc3339)
        .map_err(|_| invalid("an access token's expiry is not a representable time"))?;
    Ok(Session {
        expires_at: bounded_expiry(&expiry, &saved.refresh_expires_at)?,
        access_token: access,
        refresh_token: refresh,
        state: RefreshState::Unverified,
        ..saved.clone()
    })
}

/// Renews `saved` with its refresh token. The returned rotation is the
/// newest custody, so it is saved before the API verifies it; until then
/// its access token is not authority.
async fn renew(
    store: &dyn Store,
    saved: &mut Session,
    provider: &provider::Provider,
) -> Result<Value> {
    // The provider retires the token it rotates: first prove the keychain
    // still takes this record, by writing it unchanged.
    persist(store, saved, "renew")?;
    let deadline = Instant::now() + RENEWAL_DEADLINE;
    let tokens = match exchange(provider, saved, deadline).await {
        Ok(tokens) => tokens,
        Err(error) => {
            if error.body["type"] == "login_required" {
                saved.state = RefreshState::LoginRequired;
                persist(store, saved, "renew")?;
            }
            return Err(error);
        }
    };
    let next = rotation(saved, tokens)?;
    persist(store, &next, "renew")?;
    *saved = next;
    confirm(store, saved, deadline).await
}

/// Where a saved session stands once it is usable.
enum Usable {
    /// Verified by an earlier invocation and not about to expire.
    Standing(Session),
    /// Verified, after renewal if it was needed, during this call.
    Confirmed(Session, Value),
}

/// Brings `saved` to a verified access token that is not about to expire,
/// verifying a saved unverified one and renewing one about to expire.
async fn usable(
    store: &dyn Store,
    mut saved: Session,
    provider: &provider::Provider,
) -> Result<Usable> {
    let now = OffsetDateTime::now_utc();
    if saved.state == RefreshState::LoginRequired || timestamp(&saved.refresh_expires_at)? <= now {
        return Err(login_required());
    }
    let body = if timestamp(&saved.expires_at)? > now + RENEW_AHEAD {
        if saved.state == RefreshState::Verified {
            return Ok(Usable::Standing(saved));
        }
        confirm(store, &mut saved, Instant::now() + RENEWAL_DEADLINE).await?
    } else {
        renew(store, &mut saved, provider).await?
    };
    Ok(Usable::Confirmed(saved, body))
}

/// The session with an access token the API verified for its identity during
/// this call, renewing it first when needed; the one verification a
/// selection or a login needs, never repeated after a renewal.
pub(super) async fn verified(
    store: &dyn Store,
    saved: Session,
    provider: &provider::Provider,
) -> Result<(Session, Value)> {
    match usable(store, saved, provider).await? {
        Usable::Confirmed(saved, body) => Ok((saved, body)),
        Usable::Standing(saved) => {
            let (identity, _, output) = verify(
                &saved.origin,
                &saved.config,
                &saved.access_token,
                None,
                Source::Saved,
                Instant::now() + RENEWAL_DEADLINE,
            )
            .await?;
            if identity != saved.identity {
                return Err(Failure::refused(
                    "session_identity_mismatch",
                    "the verified sign-in identity changed",
                ));
            }
            let body = receipt(output, &saved);
            Ok((saved, body))
        }
    }
}

pub(super) async fn credential(
    store: &dyn Store,
    origin: &str,
    identity: &Identity,
) -> Result<String> {
    let saved = selected_session(store, origin, identity)?;
    let provider = provider::Provider::new(&saved.config)?;
    Ok(credential_loaded(store, saved, &provider)
        .await?
        .access_token)
}

fn selected_session(store: &dyn Store, origin: &str, identity: &Identity) -> Result<Session> {
    let saved =
        load_selected(store, origin, Some(&identity.account_id))?.ok_or_else(login_required)?;
    if saved.identity != *identity {
        return Err(Failure::refused(
            "session_identity_mismatch",
            "the selected sign-in identity changed during this invocation",
        ));
    }
    Ok(saved)
}

#[cfg(test)]
pub(super) async fn credential_with(
    store: &dyn Store,
    origin: &str,
    provider: &provider::Provider,
) -> Result<String> {
    let saved = load_selected(store, origin, None)?.ok_or_else(login_required)?;
    Ok(credential_loaded(store, saved, provider)
        .await?
        .access_token)
}

#[cfg(test)]
pub(super) async fn credential_selected(
    store: &dyn Store,
    origin: &str,
    identity: &Identity,
    provider: &provider::Provider,
) -> Result<String> {
    let saved = selected_session(store, origin, identity)?;
    Ok(credential_loaded(store, saved, provider)
        .await?
        .access_token)
}

/// A session whose access token may be sent. While the provider or the API
/// cannot complete a renewal, a verified token that has not expired keeps
/// serving; a refusal, an identity change or a keychain failure does not.
async fn credential_loaded(
    store: &dyn Store,
    saved: Session,
    provider: &provider::Provider,
) -> Result<Session> {
    let standing = (saved.state == RefreshState::Verified).then(|| saved.clone());
    match usable(store, saved, provider).await {
        Ok(Usable::Standing(saved) | Usable::Confirmed(saved, _)) => Ok(saved),
        Err(error)
            if matches!(
                error.body["type"].as_str(),
                Some(
                    "refresh_outcome_unknown"
                        | "identity_provider_unavailable"
                        | "identity_verification_unavailable"
                )
            ) =>
        {
            match standing {
                Some(standing) if timestamp(&standing.expires_at)? > OffsetDateTime::now_utc() => {
                    Ok(standing)
                }
                _ => Err(error),
            }
        }
        Err(error) => Err(error),
    }
}

/// The saved index, changed in memory, cannot be written back.
fn unwritable_index() -> Failure {
    invalid("the session index cannot be written in the saved format")
}

pub(super) async fn revoke(origin: &str, token: String) -> bool {
    let Ok(api) = Api::new(origin.into(), Some(token)) else {
        return false;
    };
    api.request(Method::POST, "/v1/auth/logout", None, None)
        .await
        .is_ok_and(|body| body["data"]["logged_out"] == true)
}

pub(super) async fn logout(
    store: &dyn Store,
    origin: &str,
    organization: Option<&str>,
) -> Result<Value> {
    let saved = load_selected(store, origin, organization)?;
    let org = saved
        .as_ref()
        .map(|s| s.identity.account_id.as_str())
        .or(organization);
    if let Some(org) = org {
        let mut index = index(store, origin)?;
        if let Some(selected) = index.sessions.remove(org) {
            if index.sessions.is_empty() {
                store.remove(origin)?;
            } else {
                omnigraph_formats::cli::session_index::FORMAT
                    .select(
                        omnigraph_formats::Purpose("remove"),
                        u32::from(index.version),
                    )
                    .map_err(|_| unwritable_index())?;
                store.put(
                    origin,
                    &serde_json::to_string(&index).map_err(|_| unwritable_index())?,
                )?;
            }
            store.remove(&selected)?;
        }
    }
    let confirmed = if let Some(saved) = &saved {
        revoke(origin, saved.access_token.clone()).await
    } else {
        false
    };
    Ok(
        json!({"data":{"logged_out":true,"organization_id":org,"local_credentials_removed":true,"provider_revocation_confirmed":confirmed},"meta":{}}),
    )
}

#[cfg(test)]
mod tests;

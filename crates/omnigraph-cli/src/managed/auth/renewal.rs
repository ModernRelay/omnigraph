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
/// The first backoff ceiling after a stage's attempts in one command ran out; each
/// further such command doubles it, up to [`MAX_BACKOFF`].
const DEFERRAL_BASE: Duration = Duration::from_secs(2);
/// Only the local backoff is capped.
const MAX_BACKOFF: Duration = Duration::from_secs(120);

/// The wall clock every renewal decision reads. A test installs its own on
/// its thread; production reads the system clock.
pub(super) trait Clock: omnigraph_seams::Behavior {
    fn now(&self) -> OffsetDateTime;
}

omnigraph_seams::thread_local_seam! {
    pub(super) static CLOCK: dyn Clock = ("managed.auth.clock", omnigraph_seams::Op::Unreachable);
}

fn now() -> OffsetDateTime {
    CLOCK
        .with(|clock| clock.now())
        .unwrap_or_else(OffsetDateTime::now_utc)
}

fn rfc3339(at: OffsetDateTime) -> Result<String> {
    at.format(&Rfc3339)
        .map_err(|_| invalid("a session time is not a representable time"))
}

/// An access token and the earlier of its own expiry and the sign-in deadline.
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Access {
    token: String,
    expires_at: String,
}

/// An access token the API verified for the pinned identity: the only token
/// a request may carry.
#[derive(Clone, Deserialize, Serialize)]
#[serde(transparent)]
struct Verified(Access);

impl Verified {
    fn bearer(&self) -> &str {
        &self.0.token
    }
}

/// An access token the provider returned and the API has not verified. It
/// authorizes nothing: only [`confirm`] turns it into a [`Verified`].
#[derive(Clone, Deserialize, Serialize)]
#[serde(transparent)]
struct Unverified(Access);

/// When a stage that ran out of attempts may next run, in any command.
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Deferral {
    /// Commands in a row whose attempts at this stage ran out.
    failures: u32,
    not_before: String,
}

/// The next step that renews a session. A deferral belongs to its stage.
#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Renewal {
    /// Exchange the refresh token once the verified token nears expiry.
    Exchange { deferred: Option<Deferral> },
    /// Verify the provider's rotation, to which the refresh token belongs.
    Verify {
        rotation: Unverified,
        deferred: Option<Deferral>,
    },
    /// The provider refused the refresh token: only a new login continues.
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

/// A saved human session, written as `cli.session` V3.
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Session {
    version: u8,
    origin: String,
    pub config: provider::Config,
    pub identity: Identity,
    /// The newest access token the API verified. It stays after a rotation,
    /// serving until it expires while the rotation is unverified.
    verified: Verified,
    /// The newest refresh token the provider returned; one it rotated away
    /// is never kept.
    refresh_token: String,
    pub refresh_expires_at: String,
    renewal: Renewal,
}

/// `cli.session` V2, which earlier releases wrote and this one only reads.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionV2 {
    #[allow(dead_code)]
    version: u8,
    origin: String,
    config: provider::Config,
    identity: Identity,
    access_token: String,
    expires_at: String,
    refresh_token: String,
    refresh_expires_at: String,
    state: StateV2,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum StateV2 {
    Ready,
    /// Written before an exchange whose outcome its writer might not learn.
    /// The access token is the one verified before it; the refresh token is
    /// retried, which the provider accepts or refuses as spent.
    Pending,
    LoginRequired,
}

impl From<SessionV2> for Session {
    fn from(old: SessionV2) -> Self {
        Self {
            version: omnigraph_formats::cli::session::V3,
            origin: old.origin,
            config: old.config,
            identity: old.identity,
            verified: Verified(Access {
                token: old.access_token,
                expires_at: old.expires_at,
            }),
            refresh_token: old.refresh_token,
            refresh_expires_at: old.refresh_expires_at,
            renewal: match old.state {
                StateV2::Ready | StateV2::Pending => Renewal::Exchange { deferred: None },
                StateV2::LoginRequired => Renewal::LoginRequired,
            },
        }
    }
}

impl Session {
    /// Revokes a device sign-in's new session with its verified token.
    pub(super) async fn revoke(&self) -> bool {
        revoke(&self.origin, self.verified.bearer().to_owned()).await
    }

    /// The session's newest access token, verified or not, which only its
    /// own revocation may carry.
    fn newest_access(&self) -> &str {
        match &self.renewal {
            Renewal::Verify { rotation, .. } => &rotation.0.token,
            _ => self.verified.bearer(),
        }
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
    let claims = provider_claims(token, config, allow_expired, source, now())?;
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
    let unreadable = || invalid("a saved session is not in the format this CLI reads");
    let header: crate::local_record::Header =
        serde_json::from_str(raw).map_err(|_| unreadable())?;
    let saved = if header.version == u32::from(omnigraph_formats::cli::session::V2) {
        Session::from(serde_json::from_str::<SessionV2>(raw).map_err(|_| unreadable())?)
    } else {
        serde_json::from_str::<Session>(raw).map_err(|_| unreadable())?
    };
    validate(&saved, origin)?;
    Ok(saved)
}

/// Checks a saved access token against the pinned identity and deadline.
fn check_access(saved: &Session, access: &Access) -> Result<()> {
    let decoded = claims(&access.token, &saved.config, true, Source::Saved)?;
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
    let expiry = timestamp(&access.expires_at)?;
    if expiry > token_expiry(&decoded)? || expiry > timestamp(&saved.refresh_expires_at)? {
        return Err(invalid(
            "a saved session expires later than its access token or its sign-in deadline",
        ));
    }
    Ok(())
}

fn validate(saved: &Session, origin: &str) -> Result<()> {
    if saved.version != omnigraph_formats::cli::session::V3 {
        return Err(invalid("a saved session has another format version"));
    }
    saved.config.validate()?;
    if saved.origin != origin || canonical_origin(origin)? != origin {
        return Err(invalid("a saved session belongs to another API origin"));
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
    validate_token(&saved.refresh_token)
        .map_err(|_| invalid("a saved refresh token is empty, too long or not printable ASCII"))?;
    let now = now();
    let expires = timestamp(&saved.refresh_expires_at)?;
    if expires > now + HUMAN_SESSION_LIFETIME + MAX_METADATA_CLOCK_SKEW {
        return Err(invalid(
            "a saved session's sign-in deadline is more than 30 days away; check this machine's clock",
        ));
    }
    check_access(saved, &saved.verified.0)?;
    let deferred = match &saved.renewal {
        Renewal::Exchange { deferred } => deferred.as_ref(),
        Renewal::Verify { rotation, deferred } => {
            check_access(saved, &rotation.0)?;
            deferred.as_ref()
        }
        Renewal::LoginRequired => None,
    };
    if let Some(deferral) = deferred {
        check_deferral(deferral, expires)?;
    }
    Ok(())
}

fn check_deferral(deferral: &Deferral, expires: OffsetDateTime) -> Result<()> {
    if deferral.failures == 0 || timestamp(&deferral.not_before)? > expires {
        return Err(invalid(
            "a saved renewal has no failures or is deferred past the sign-in deadline",
        ));
    }
    Ok(())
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
        && initial.exp > now().unix_timestamp() + VERIFY_MARGIN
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

/// A step that did not finish: its failure and, when the service did not
/// complete it (a timeout, 408, 429 or 5xx), the wait the service asked for,
/// which defers the stage beyond this command.
struct Unfinished {
    failure: Failure,
    transient: Option<Duration>,
}

impl From<Failure> for Unfinished {
    fn from(failure: Failure) -> Self {
        Self {
            failure,
            transient: None,
        }
    }
}

/// The wait one `Retry-After` asks for; ambiguous values use the local ceiling.
fn requested_wait(retry_after: &[reqwest::header::HeaderValue]) -> Duration {
    retry_delay(retry_after, Duration::ZERO).unwrap_or(MAX_BACKOFF)
}

async fn verify(
    origin: &str,
    config: &provider::Config,
    token: &str,
    expected_user: Option<&str>,
    source: Source,
    deadline: Instant,
) -> std::result::Result<(Identity, String, Value), Unfinished> {
    let decoded = claims(token, config, false, source)?;
    if expected_user.is_some_and(|id| id != decoded.sub) {
        return Err(source
            .refuse("the access token names another user than the provider's response")
            .into());
    }
    let body = verify_session_response(&Api::new(origin.into(), Some(token.into()))?, deadline)
        .await
        .map_err(|mut unfinished| {
            unfinished.failure = scrub(unfinished.failure, token);
            unfinished
        })?;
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
        )
        .into());
    }
    if data["kind"] != "human" {
        return Err(invalid(
            "the API verified the session as another kind than a person's sign-in",
        )
        .into());
    }
    if expiry <= now() || expiry > token_expiry(&decoded)? {
        return Err(
            invalid("the API's verified session has expired or outlasts its access token").into(),
        );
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
    output["data"]["expires_at"] = json!(saved.verified.0.expires_at);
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
    .map_err(|unfinished| scrub(scrub(unfinished.failure, &access), &refresh))?;
    if identity.account_id != organization {
        return Err(provider_invalid(
            "the provider's response names another organization than its access token",
        ));
    }
    let refresh_expires_at = rfc3339(now() + HUMAN_SESSION_LIFETIME)?;
    let saved = Session {
        version: omnigraph_formats::cli::session::V3,
        origin: origin.into(),
        config,
        identity,
        verified: Verified(Access {
            token: access,
            expires_at: bounded_expiry(&expires_at, &refresh_expires_at)?,
        }),
        refresh_token: refresh,
        refresh_expires_at,
        renewal: Renewal::Exchange { deferred: None },
    };
    let mut output = receipt(output, &saved);
    scrub_value(&mut output, &saved.refresh_token);
    Ok((saved, output))
}

/// A device sign-in's organization selection did not finish in time.
pub(super) fn unknown() -> Failure {
    let mut failure = Failure::refused(
        "refresh_outcome_unknown",
        "organization selection timed out. Run omnigraph login again with the same selection",
    );
    failure.auth_recovery = Some(AuthRecovery::Login);
    failure
}

/// The provider never confirmed an exchange of the saved refresh token. The
/// saved session keeps that token, so a later command asks again with it,
/// which the provider either accepts or refuses as spent.
fn unconfirmed() -> Failure {
    Failure::refused(
        "refresh_outcome_unknown",
        "the identity provider did not confirm the renewal; the saved sign-in is kept and a later command retries it",
    )
}

/// The step of a renewal a failure came from.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    /// The refresh-token exchange with the identity provider.
    Exchange,
    /// The managed API's read of the session an access token names.
    Verify,
}

impl Stage {
    fn name(self) -> &'static str {
        match self {
            Self::Exchange => "exchange",
            Self::Verify => "verify",
        }
    }

    /// The least time one attempt at this stage needs.
    fn attempt(self) -> Duration {
        match self {
            Self::Exchange => EXCHANGE_ATTEMPT,
            Self::Verify => API_PROVIDER_CALL + TRANSPORT_MARGIN,
        }
    }

    /// This stage's failure while it is deferred.
    fn deferred(self) -> Failure {
        match self {
            Self::Exchange => unconfirmed(),
            Self::Verify => verification_unavailable(),
        }
    }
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
    let request_id = request_id
        .filter(|id| !id.is_empty() && id.len() <= 128 && id.bytes().all(|b| b.is_ascii_graphic()));
    failure.body["renewal"] = json!({
        "stage": stage.name(),
        "status": status,
        "attempts": attempts,
        "provider_request_id": request_id,
        "retry_at": null,
    });
    failure
}

/// States when a deferred stage may next run.
fn deferred_until(
    mut failure: Failure,
    stage: Stage,
    deferral: &Deferral,
    expires_at: &str,
) -> Result<Failure> {
    if failure.body.get("renewal").is_none() {
        failure = staged(failure, stage, None, 0, None);
    }
    failure.body["renewal"]["retry_at"] = json!(deferral.not_before);
    let (action, detail) = if timestamp(&deferral.not_before)? >= timestamp(expires_at)? {
        (
            AuthRecovery::LoginAtExpiry,
            "The sign-in expires before renewal can resume. Sign in again",
        )
    } else {
        (
            AuthRecovery::WaitForRenewal,
            match stage {
                Stage::Exchange => "Your sign-in is saved. Renewal can resume",
                Stage::Verify => "The API could not verify your session. Verification can resume",
            },
        )
    };
    failure.auth_recovery = Some(action);
    failure.body["detail"] = json!(format!("{detail} at {}", deferral.not_before));
    Ok(failure)
}

async fn retry_pause(
    attempt: usize,
    retry_after: &[reqwest::header::HeaderValue],
    deadline: Instant,
    next_attempt: Duration,
) -> bool {
    let Some(delay) = RETRY_BACKOFF
        .get(attempt)
        .and_then(|delay| retry_delay(retry_after, jitter(*delay)))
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
) -> std::result::Result<workos::AuthenticateResponse, Unfinished> {
    let deadline = deadline.min(Instant::now() + EXCHANGE_BUDGET);
    let (mut status, mut request_id, mut headers) = (None, None, Vec::new());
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
        match outcome {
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
                    )
                    .into());
                }
                headers = error
                    .api()
                    .map(|error| {
                        error
                            .headers
                            .get_all(reqwest::header::RETRY_AFTER)
                            .iter()
                            .cloned()
                            .collect()
                    })
                    .unwrap_or_default();
            }
            Err(_) => (status, request_id, headers) = (None, None, Vec::new()),
        }
        if !retry_pause(attempts - 1, &headers, deadline, EXCHANGE_ATTEMPT).await {
            break;
        }
    }
    Err(Unfinished {
        failure: staged(
            unconfirmed(),
            Stage::Exchange,
            status,
            attempts,
            request_id.as_deref(),
        ),
        transient: Some(requested_wait(&headers)),
    })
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
async fn verify_session_response(
    api: &Api,
    deadline: Instant,
) -> std::result::Result<Value, Unfinished> {
    let (mut status, mut attempts) = (None, 0);
    let mut failure = verification_unavailable();
    let mut retry_after = Vec::new();
    let mut transient = true;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining < Stage::Verify.attempt() {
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
        (failure, retry_after, transient) = match outcome {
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
                        auth_recovery: None,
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
        if !transient
            || !retry_pause(
                attempts - 1,
                &retry_after,
                deadline,
                Stage::Verify.attempt(),
            )
            .await
        {
            break;
        }
    }
    Err(Unfinished {
        failure: staged(failure, Stage::Verify, status, attempts, None),
        transient: transient.then(|| requested_wait(&retry_after)),
    })
}

/// Spread local retries over the upper half of the backoff window.
/// Apply the service's minimum wait only after sampling.
fn jitter(ceiling: Duration) -> Duration {
    let sample = u32::from(uuid::Uuid::new_v4().as_bytes()[0]);
    ceiling / 2 + ceiling * sample / (2 * u32::from(u8::MAX))
}

fn deferral(
    previous: Option<&Deferral>,
    requested: Duration,
    refresh_expires_at: &str,
) -> Result<Deferral> {
    let failures = previous.map_or(0, |d| d.failures).saturating_add(1);
    let backoff = DEFERRAL_BASE.saturating_mul(1 << (failures - 1).min(16));
    let delay = requested.max(jitter(backoff.min(MAX_BACKOFF)));
    let at = now();
    let expires = timestamp(refresh_expires_at)?;
    // Bound even u64::MAX delay-seconds before adding to a timestamp.
    let not_before = if expires <= at || delay >= (expires - at).unsigned_abs() {
        refresh_expires_at.to_owned()
    } else {
        rfc3339(at + delay)?
    };
    Ok(Deferral {
        failures,
        not_before,
    })
}

/// A renewal step that did not finish, with the stage it stopped at.
struct Stalled {
    stage: Stage,
    failure: Failure,
}

impl Stalled {
    fn at(stage: Stage) -> impl Fn(Failure) -> Self {
        move |failure| Self { stage, failure }
    }

    /// The service did not complete the step, and nothing refused it: not
    /// the provider, the API, the pinned identity or the secure store.
    fn passing(&self) -> bool {
        matches!(
            self.failure.body["type"].as_str(),
            Some(
                "refresh_outcome_unknown"
                    | "identity_provider_unavailable"
                    | "identity_verification_unavailable"
            )
        )
    }
}

/// Saves a stage's deferral and returns its failure, stating the deferral.
fn defer(
    store: &dyn Store,
    saved: &mut Session,
    stage: Stage,
    failure: Failure,
    requested: Duration,
) -> Stalled {
    let stalled = Stalled::at(stage);
    let (previous, next) = match &saved.renewal {
        Renewal::Exchange { deferred } if stage == Stage::Exchange => (deferred.as_ref(), None),
        Renewal::Verify { rotation, deferred } if stage == Stage::Verify => {
            (deferred.as_ref(), Some(rotation.clone()))
        }
        _ => (None, None),
    };
    let deferral = match deferral(previous, requested, &saved.refresh_expires_at) {
        Ok(deferral) => deferral,
        Err(error) => return stalled(error),
    };
    let failure = match deferred_until(failure, stage, &deferral, &saved.refresh_expires_at) {
        Ok(failure) => failure,
        Err(error) => return stalled(error),
    };
    saved.renewal = match next {
        Some(rotation) => Renewal::Verify {
            rotation,
            deferred: Some(deferral),
        },
        None => Renewal::Exchange {
            deferred: Some(deferral),
        },
    };
    match persist(store, saved, "renew") {
        Ok(()) => stalled(failure),
        Err(error) => stalled(error),
    }
}

/// Verifies the provider's rotation for the pinned identity, then saves it
/// as the verified token. Until then the rotation authorizes nothing.
async fn confirm(
    store: &dyn Store,
    saved: &mut Session,
    deadline: Instant,
) -> std::result::Result<Value, Stalled> {
    let stalled = Stalled::at(Stage::Verify);
    let Renewal::Verify { rotation, .. } = &saved.renewal else {
        return Err(stalled(invalid(
            "a saved session has no rotation to verify",
        )));
    };
    let outcome = verify(
        &saved.origin,
        &saved.config,
        &rotation.0.token,
        None,
        Source::Saved,
        deadline,
    )
    .await;
    match outcome {
        Ok((identity, expires_at, output)) => {
            if identity != saved.identity {
                return Err(stalled(Failure::refused(
                    "session_identity_mismatch",
                    "the API verified this sign-in for another identity than the profile's",
                )));
            }
            let verified = Verified(Access {
                token: rotation.0.token.clone(),
                expires_at: bounded_expiry(&expires_at, &saved.refresh_expires_at)
                    .map_err(&stalled)?,
            });
            let next = Session {
                verified,
                renewal: Renewal::Exchange { deferred: None },
                ..saved.clone()
            };
            persist(store, &next, "renew").map_err(&stalled)?;
            *saved = next;
            Ok(receipt(output, saved))
        }
        Err(Unfinished {
            failure,
            transient: Some(requested),
        }) => {
            let failure = scrub(failure, &saved.refresh_token);
            Err(defer(store, saved, Stage::Verify, failure, requested))
        }
        Err(Unfinished { failure, .. }) => Err(stalled(scrub(failure, &saved.refresh_token))),
    }
}

/// The provider's renewal of `saved`, checked locally against the pinned
/// identity: the next session, holding the rotation unverified. It keeps the
/// sign-in deadline and the verified token.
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
    let expiry = rfc3339(token_expiry(&renewed)?)?;
    Ok(Session {
        refresh_token: refresh,
        renewal: Renewal::Verify {
            rotation: Unverified(Access {
                expires_at: bounded_expiry(&expiry, &saved.refresh_expires_at)?,
                token: access,
            }),
            deferred: None,
        },
        ..saved.clone()
    })
}

/// Exchanges the refresh token and verifies the rotation. The rotation is
/// the newest custody, so it is saved before the API verifies it.
async fn renew(
    store: &dyn Store,
    saved: &mut Session,
    provider: &provider::Provider,
    deadline: Instant,
) -> std::result::Result<Value, Stalled> {
    let stalled = Stalled::at(Stage::Exchange);
    // The provider retires the token it rotates: first prove the keychain
    // still takes this record, by writing it unchanged.
    persist(store, saved, "renew").map_err(&stalled)?;
    match exchange(provider, saved, deadline).await {
        Ok(tokens) => {
            let next = rotation(saved, tokens).map_err(&stalled)?;
            persist(store, &next, "renew").map_err(&stalled)?;
            *saved = next;
            confirm(store, saved, deadline).await
        }
        Err(Unfinished {
            failure,
            transient: Some(requested),
        }) => Err(defer(store, saved, Stage::Exchange, failure, requested)),
        Err(Unfinished { failure, .. }) => {
            if failure.body["type"] == "login_required" {
                saved.renewal = Renewal::LoginRequired;
                persist(store, saved, "renew").map_err(&stalled)?;
            }
            Err(stalled(failure))
        }
    }
}

/// Runs the renewal step that is due, if any: an exchange once the verified
/// token nears expiry, or the verification of a saved rotation. A deferred
/// step waits inside this command only when no verified token is left to
/// serve and the wait fits its budget. Returns the verification it made.
async fn advance(
    store: &dyn Store,
    saved: &mut Session,
    provider: &provider::Provider,
    at: OffsetDateTime,
    deadline: Instant,
) -> std::result::Result<Option<Value>, Stalled> {
    let stalled = Stalled::at(Stage::Exchange);
    let verified_expiry = timestamp(&saved.verified.0.expires_at).map_err(&stalled)?;
    let (stage, deferred) = match &saved.renewal {
        Renewal::Exchange { deferred } => {
            if verified_expiry > at + RENEW_AHEAD {
                return Ok(None);
            }
            (Stage::Exchange, deferred.clone())
        }
        Renewal::Verify { rotation, deferred } => {
            let live = timestamp(&rotation.0.expires_at).map_err(&stalled)? > at;
            // An expired rotation is worth nothing; its refresh token is.
            (
                if live { Stage::Verify } else { Stage::Exchange },
                deferred.clone(),
            )
        }
        Renewal::LoginRequired => return Err(stalled(login_required())),
    };
    if let Some(deferral) = &deferred {
        let not_before = timestamp(&deferral.not_before).map_err(&stalled)?;
        if not_before > at {
            let wait = (not_before - at).unsigned_abs();
            let fits = Instant::now()
                .checked_add(wait + stage.attempt())
                .is_some_and(|end| end <= deadline);
            let expires = timestamp(&saved.refresh_expires_at).map_err(&stalled)?;
            if verified_expiry > at || !fits || not_before >= expires {
                return Err(Stalled {
                    stage,
                    failure: deferred_until(
                        stage.deferred(),
                        stage,
                        deferral,
                        &saved.refresh_expires_at,
                    )
                    .map_err(&stalled)?,
                });
            }
            tokio::time::sleep(wait).await;
            if now() >= expires {
                return Err(stalled(login_required()));
            }
        }
    }
    match stage {
        Stage::Exchange => renew(store, saved, provider, deadline).await.map(Some),
        Stage::Verify => confirm(store, saved, deadline).await.map(Some),
    }
}

/// Verifies the session's verified token again, for a fresh selection.
async fn reverify(saved: &Session, deadline: Instant) -> Result<Value> {
    let (identity, _, output) = verify(
        &saved.origin,
        &saved.config,
        saved.verified.bearer(),
        None,
        Source::Saved,
        deadline,
    )
    .await
    .map_err(|unfinished| scrub(unfinished.failure, &saved.refresh_token))?;
    if identity != saved.identity {
        return Err(Failure::refused(
            "session_identity_mismatch",
            "the verified sign-in identity changed",
        ));
    }
    Ok(receipt(output, saved))
}

/// Where the due renewal step left a session whose verified token may serve.
enum Settled {
    /// The step verified a token during this call.
    Confirmed(Value),
    /// No step was due: the verified token is not about to expire.
    Standing,
    /// The provider or the API did not finish the step, and the verified
    /// token, which has not expired, covers for it.
    Covered(Stalled),
}

/// The one acquisition path: runs the due renewal step. A refusal, an
/// identity change, a secure-store failure, or a stall with no unexpired
/// verified token left fails here; nothing else does.
async fn settle(
    store: &dyn Store,
    saved: &mut Session,
    provider: &provider::Provider,
    deadline: Instant,
) -> Result<Settled> {
    let at = now();
    if matches!(saved.renewal, Renewal::LoginRequired)
        || timestamp(&saved.refresh_expires_at)? <= at
    {
        return Err(login_required());
    }
    match advance(store, saved, provider, at, deadline).await {
        Ok(Some(verification)) => Ok(Settled::Confirmed(verification)),
        Ok(None) => Ok(Settled::Standing),
        Err(stalled) if stalled.passing() && timestamp(&saved.verified.0.expires_at)? > now() => {
            Ok(Settled::Covered(stalled))
        }
        Err(stalled) => Err(stalled.failure),
    }
}

/// The session with an access token the API verified for its identity during
/// this call: what a selection or a login rests on. A renewal's verification
/// is never repeated; a standing token is verified again, unless the API is
/// what could not finish.
pub(super) async fn verified(
    store: &dyn Store,
    mut saved: Session,
    provider: &provider::Provider,
) -> Result<(Session, Value)> {
    let deadline = Instant::now() + RENEWAL_DEADLINE;
    let verification = match settle(store, &mut saved, provider, deadline).await? {
        Settled::Confirmed(verification) => verification,
        Settled::Standing
        | Settled::Covered(Stalled {
            stage: Stage::Exchange,
            ..
        }) => reverify(&saved, deadline).await?,
        Settled::Covered(stalled) => return Err(stalled.failure),
    };
    Ok((saved, verification))
}

pub(super) async fn credential(
    store: &dyn Store,
    origin: &str,
    identity: &Identity,
) -> Result<String> {
    let saved = selected_session(store, origin, identity)?;
    let provider = provider::Provider::new(&saved.config)?;
    credential_loaded(store, saved, &provider).await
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
    credential_loaded(store, saved, provider).await
}

#[cfg(test)]
pub(super) async fn credential_selected(
    store: &dyn Store,
    origin: &str,
    identity: &Identity,
    provider: &provider::Provider,
) -> Result<String> {
    let saved = selected_session(store, origin, identity)?;
    credential_loaded(store, saved, provider).await
}

/// One request's bearer: a verified access token that has not expired.
async fn credential_loaded(
    store: &dyn Store,
    mut saved: Session,
    provider: &provider::Provider,
) -> Result<String> {
    settle(
        store,
        &mut saved,
        provider,
        Instant::now() + RENEWAL_DEADLINE,
    )
    .await?;
    Ok(saved.verified.bearer().to_owned())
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
        revoke(origin, saved.newest_access().to_owned()).await
    } else {
        false
    };
    Ok(
        json!({"data":{"logged_out":true,"organization_id":org,"local_credentials_removed":true,"provider_revocation_confirmed":confirmed},"meta":{}}),
    )
}

#[cfg(test)]
mod tests;

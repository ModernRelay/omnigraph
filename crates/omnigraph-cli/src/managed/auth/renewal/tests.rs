use super::*;
use crate::managed::auth::tests::{
    LOST_RESPONSE, MemoryStore, MockTransport, config, jwt, metadata, tokens,
};
use crate::managed_http_fixture::{IntentApiFixture, IntentReply};

/// The test's view of a session.
impl Session {
    /// The verified token, the only one a request may carry.
    fn token(&self) -> &str {
        self.verified.bearer()
    }

    /// The unverified rotation, when one waits for verification.
    fn rotated(&self) -> Option<&str> {
        match &self.renewal {
            Renewal::Verify { rotation, .. } => Some(&rotation.0.token),
            _ => None,
        }
    }

    fn next(&self) -> &'static str {
        match &self.renewal {
            Renewal::Exchange { .. } => "exchange",
            Renewal::Verify { .. } => "verify",
            Renewal::LoginRequired => "login_required",
        }
    }

    fn deferral(&self) -> Option<&Deferral> {
        match &self.renewal {
            Renewal::Exchange { deferred } | Renewal::Verify { deferred, .. } => deferred.as_ref(),
            Renewal::LoginRequired => None,
        }
    }
}

fn saved(origin: &str, seconds: i64) -> Session {
    let expires =
        OffsetDateTime::from_unix_timestamp(OffsetDateTime::now_utc().unix_timestamp() + seconds)
            .unwrap();
    Session {
        version: 3,
        origin: origin.into(),
        config: config(),
        identity: Identity {
            principal_id: "principal_one".into(),
            account_id: "org_test".into(),
            subject: "user_one".into(),
            session_id: "session_one".into(),
        },
        verified: Verified(Access {
            token: jwt(seconds, "user_one"),
            expires_at: expires.format(&Rfc3339).unwrap(),
        }),
        refresh_token: "old-refresh".into(),
        refresh_expires_at: (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&Rfc3339)
            .unwrap(),
        renewal: Renewal::Exchange { deferred: None },
    }
}

/// A session whose every token expired at the start of 2025.
fn expired_specimen(origin: &str) -> Session {
    let mut session = saved(origin, 0);
    let expired = "2025-01-01T00:00:00Z";
    let token = crate::managed::auth::tests::jwt_at(
        timestamp(expired).unwrap().unix_timestamp(),
        "user_one",
    );
    session.refresh_expires_at = "2025-01-01T01:00:00Z".into();
    session.verified = Verified(Access {
        token: token.clone(),
        expires_at: expired.into(),
    });
    session
}

#[test]
fn format_specimen_saved_session_and_index() {
    // An expired session remains readable without making a provider request.
    // The capture holds every field V3 has: a rotation and its deferral.
    let origin = "https://control.example";
    let mut session = expired_specimen(origin);
    session.refresh_token = "rotated-refresh".into();
    session.renewal = Renewal::Verify {
        rotation: Unverified(session.verified.0.clone()),
        deferred: Some(Deferral {
            failures: 2,
            not_before: "2025-01-01T00:00:04Z".into(),
        }),
    };
    let written = MemoryStore::default();
    save(&written, &session).unwrap();
    let restored = MemoryStore::default();
    let reference = key(&session).unwrap();
    for (name, id, version, expected) in [
        (
            reference.as_str(),
            "cli.session",
            3,
            "Restore principal_one, its expired fake tokens and its deferred verification",
        ),
        (
            origin,
            "cli.session_index",
            2,
            "Resolve org_test to the saved session key",
        ),
    ] {
        let value = written.get(name).unwrap().unwrap();
        let bytes = crate::local_record::sample(
            id,
            version,
            value.as_bytes(),
            "Save a fake org_test session awaiting verification to an empty memory store",
            expected,
            "none",
        );
        restored
            .put(name, std::str::from_utf8(&bytes).unwrap())
            .unwrap();
    }
    let loaded = load_selected(&restored, origin, Some("org_test"))
        .unwrap()
        .unwrap();
    assert!(loaded.identity == session.identity);
    assert_eq!(loaded.token(), session.token());
    assert_eq!(loaded.rotated(), session.rotated());
    assert_eq!(loaded.refresh_token, session.refresh_token);
    assert_eq!(loaded.deferral().unwrap().failures, 2);
}

#[test]
fn format_specimen_v2_session_restores_as_a_v3_exchange() {
    // V2 is read only. Each of its states becomes the V3 session it meant:
    // `pending`, written before an exchange whose outcome was lost, keeps
    // the token verified before it and retries its refresh token.
    let origin = "https://control.example";
    let expected = expired_specimen(origin);
    let v2 = crate::local_record::sample(
        "cli.session",
        2,
        b"",
        "Save a fake org_test session to an empty memory store",
        "Restore principal_one and its expired fake tokens",
        "read only: this release writes V3",
    );
    let v2 = String::from_utf8(v2).unwrap();
    for (state, next) in [
        ("ready", "exchange"),
        ("pending", "exchange"),
        ("login_required", "login_required"),
    ] {
        let raw = v2.replace(r#""state":"ready""#, &format!(r#""state":"{state}""#));
        let restored = parse(&raw, origin).unwrap();
        assert_eq!(restored.version, 3);
        assert!(restored.identity == expected.identity);
        assert_eq!(restored.token(), expected.token());
        assert_eq!(
            restored.verified.0.expires_at,
            expected.verified.0.expires_at
        );
        assert_eq!(restored.refresh_token, "old-refresh");
        assert_eq!(restored.refresh_expires_at, expected.refresh_expires_at);
        assert_eq!(restored.next(), next);
        assert!(restored.deferral().is_none());
    }
}

#[tokio::test]
async fn refresh_rotates_one_keychain_record_after_resource_verifies_same_identity() {
    for (transient, verification_failure) in [
        (None, None),
        (Some(408), None),
        (Some(429), None),
        (Some(503), None),
        (None, Some(408)),
        (None, Some(429)),
        (None, Some(502)),
        (None, Some(503)),
    ] {
        let mut replies = Vec::new();
        if let Some(status) = verification_failure {
            replies.push(if status == 502 {
                IntentReply {
                    status,
                    headers: Vec::new(),
                    body: b"<html>Bad Gateway</html>".to_vec(),
                }
            } else if status == 503 {
                IntentReply::json(status, json!({"message":"temporarily unavailable"}))
            } else {
                IntentReply::json(status, json!({"type":"temporarily_unavailable"}))
            });
        }
        replies.push(metadata(120, "principal_one"));
        let api = IntentApiFixture::new(replies);
        crate::operator_routing::test_transport_scope(&[&api.origin], async {
            let store = MemoryStore::default();
            let mut original = saved(&api.origin, -1);
            original.refresh_expires_at = (OffsetDateTime::now_utc() + time::Duration::hours(8))
                .format(&Rfc3339)
                .unwrap();
            save(&store, &original).unwrap();
            let mut responses = Vec::new();
            if let Some(status) = transient {
                responses.push((status, json!({"error":"unavailable"})));
            }
            responses.push((200, tokens(120, "user_one")));
            let mut transport = MockTransport::with(responses);
            if transient == Some(503) {
                std::sync::Arc::get_mut(&mut transport)
                    .unwrap()
                    .raw_error_body = Some(b"<html>Service Unavailable</html>".to_vec());
            }
            let token = credential_with(&store, &api.origin, &transport.provider())
                .await
                .unwrap();
            assert_ne!(token, original.token());
            let next = load(&store, &api.origin).unwrap().unwrap();
            assert_eq!(next.refresh_expires_at, original.refresh_expires_at);
            assert_eq!(next.refresh_token, "rotated-refresh");
            assert!(next.next() == "exchange");
            let requests = transport.requests.lock().unwrap();
            assert_eq!(requests.len(), if transient.is_some() { 2 } else { 1 });
            assert!(
                requests
                    .iter()
                    .all(|request| request.body == requests[0].body)
            );
            let verification = api.requests();
            assert_eq!(
                verification.len(),
                if verification_failure.is_some() { 2 } else { 1 }
            );
            assert!(verification.iter().all(|request| {
                request.path == "/v1/auth/session"
                    && request.headers["authorization"] == verification[0].headers["authorization"]
            }));
            api.assert_complete();
        })
        .await;
    }
}

#[tokio::test]
async fn retry_backoff_refuses_ambiguous_headers_and_attempts_outside_the_budget() {
    use reqwest::header::HeaderValue;
    let future = (OffsetDateTime::now_utc() + time::Duration::days(1))
        .format(&time::format_description::well_known::Rfc2822)
        .unwrap();
    let delay = retry_delay(
        &[HeaderValue::from_str(&future).unwrap()],
        Duration::from_millis(250),
    )
    .unwrap();
    assert!(delay > Duration::from_secs(23 * 3600) && delay <= Duration::from_secs(24 * 3600));
    assert_eq!(
        retry_delay(
            &[HeaderValue::from_static("Sun, 06 Nov 1994 08:49:37 GMT")],
            Duration::from_millis(250)
        ),
        Some(Duration::from_millis(250))
    );
    for (attempt, values, budget) in [
        (2, vec![], Duration::from_secs(20)),
        (0, vec![], Duration::from_secs(6)),
        (0, vec!["20"], Duration::from_secs(20)),
        (0, vec!["18446744073709551615"], Duration::from_secs(20)),
        (
            0,
            vec!["Thu, 01 Jan 2099 00:00:00 GMT"],
            Duration::from_secs(20),
        ),
        (0, vec!["invalid"], Duration::from_secs(20)),
        (0, vec!["0", "0"], Duration::from_secs(20)),
    ] {
        let headers = values
            .iter()
            .map(|value| HeaderValue::from_str(value).unwrap())
            .collect::<Vec<_>>();
        assert!(!retry_pause(attempt, &headers, Instant::now() + budget, EXCHANGE_ATTEMPT).await);
    }
}

#[tokio::test]
async fn verification_transport_failure_identifies_the_session_read() {
    let reply = || IntentReply {
        status: 200,
        headers: vec![("Content-Length".into(), "1024".into())],
        body: b"{".to_vec(),
    };
    let api = IntentApiFixture::new(vec![reply(), reply(), reply()]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let failure = verify_session_response(
            &Api::new(api.origin.clone(), None).unwrap(),
            Instant::now() + RENEWAL_DEADLINE,
        )
        .await
        .unwrap_err();
        let failure = failure.failure;
        assert_eq!(failure.body["type"], "identity_verification_unavailable");
        assert!(
            failure.body["detail"]
                .as_str()
                .unwrap()
                .contains("verify the session")
        );
        api.assert_complete();
    })
    .await;
}

#[tokio::test]
async fn verification_retry_after_outside_budget_keeps_the_unverified_rotation() {
    let mut retry = IntentReply::json(429, json!({"type":"temporarily_unavailable"}));
    retry.headers.push(("Retry-After".into(), "300".into()));
    let api = IntentApiFixture::new(vec![retry]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let (clock, _guard) = TestClock::install();
        let store = MemoryStore::default();
        let original = saved(&api.origin, -1);
        save(&store, &original).unwrap();
        let transport = MockTransport::with(vec![(200, tokens(120, "user_one"))]);
        let failure = credential_with(&store, &api.origin, &transport.provider())
            .await
            .unwrap_err();
        assert_eq!(failure.body["type"], "identity_verification_unavailable");
        assert_eq!(failure.body["renewal"]["attempts"], 1);
        assert_eq!(failure.body["renewal"]["status"], 429);
        assert_eq!(
            failure.into_document().0["recovery"]["action"],
            "wait_for_renewal"
        );
        let retained = load(&store, &api.origin).unwrap().unwrap();
        assert_eq!(retained.refresh_token, "rotated-refresh");
        assert_eq!(retained.refresh_expires_at, original.refresh_expires_at);
        assert_eq!(
            timestamp(&retained.deferral().unwrap().not_before).unwrap(),
            clock.now() + Duration::from_secs(300)
        );
        assert!(retained.next() == "verify");
        assert_eq!(transport.requests.lock().unwrap().len(), 1);
        api.assert_complete();
    })
    .await;
}

#[tokio::test]
async fn invalid_refresh_is_terminal_and_cannot_reuse_still_valid_access() {
    let store = MemoryStore::default();
    let origin = "https://api.example";
    save(&store, &saved(origin, 20)).unwrap();
    let transport = MockTransport::with(vec![(400, json!({"error":"invalid_grant"}))]);
    assert_eq!(
        credential_with(&store, origin, &transport.provider())
            .await
            .unwrap_err()
            .body["type"],
        "login_required"
    );
    assert_eq!(
        credential_with(&store, origin, &transport.provider())
            .await
            .unwrap_err()
            .body["type"],
        "login_required"
    );
    assert_eq!(transport.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn identity_drift_after_rotation_never_makes_the_rotation_usable() {
    let api = IntentApiFixture::new(vec![
        IntentReply::json(503, json!({"type":"temporarily_unavailable"})),
        metadata(120, "other_principal"),
        metadata(120, "other_principal"),
    ]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let store = MemoryStore::default();
        save(&store, &saved(&api.origin, -1)).unwrap();
        let transport = MockTransport::with(vec![(200, tokens(120, "user_one"))]);
        for _ in 0..2 {
            assert_eq!(
                credential_with(&store, &api.origin, &transport.provider())
                    .await
                    .unwrap_err()
                    .body["type"],
                "session_identity_mismatch"
            );
            let retained = load(&store, &api.origin).unwrap().unwrap();
            assert_eq!(retained.identity.principal_id, "principal_one");
            assert_eq!(retained.refresh_token, "rotated-refresh");
            assert!(retained.next() == "verify");
        }
        assert_eq!(transport.requests.lock().unwrap().len(), 1, "no replay");
        api.assert_complete();
    })
    .await;
}

#[test]
fn full_profile_cache_binding_rejects_cross_client_principal_and_origin_reuse() {
    let store = MemoryStore::default();
    let origin = "https://api.example";
    let original = saved(origin, 120);
    save(&store, &original).unwrap();
    let selected = store.get(origin).unwrap().unwrap();
    store.put("https://other.example", &selected).unwrap();
    assert!(load(&store, "https://other.example").is_err());
    let mut other = original.clone();
    other.config.client_id = "client_other".into();
    assert_ne!(key(&original).unwrap(), key(&other).unwrap());
    assert!(save(&store, &other).is_err());
    other = original.clone();
    other.identity.principal_id = "principal_other".into();
    assert_ne!(key(&original).unwrap(), key(&other).unwrap());
    other = original.clone();
    other.identity.session_id = "another_session".into();
    assert_ne!(key(&original).unwrap(), key(&other).unwrap());
}

#[test]
fn replacing_a_human_requires_confirmation_of_the_new_verified_principal() {
    let origin = "https://api.example";
    let store = MemoryStore::default();
    let original = saved(origin, 120);
    save(&store, &original).unwrap();
    let mut other = original.clone();
    other.identity.principal_id = "principal_other".into();
    assert!(check_replacement(&store, &other, None).is_err());
    assert!(check_replacement(&store, &other, Some("principal_one")).is_err());
    check_replacement(&store, &other, Some("principal_other")).unwrap();
    check_replacement(&store, &original, None).unwrap();
    assert_eq!(
        load(&store, origin).unwrap().unwrap().identity.principal_id,
        "principal_one"
    );
}

#[test]
fn access_and_absolute_session_bounds_reject_malformed_and_expired_profiles() {
    let original = saved("https://api.example", 120);
    let raw = serde_json::to_string(&original).unwrap();
    parse(&raw, &original.origin).unwrap();
    for field in ["client_id", "issuer", "organization_id"] {
        let mut value = serde_json::to_value(&original).unwrap();
        value["config"][field] = json!("unexpected");
        assert!(parse(&value.to_string(), &original.origin).is_err());
    }
    let mut over = original.clone();
    over.refresh_expires_at = (OffsetDateTime::now_utc() + time::Duration::days(29))
        .format(&Rfc3339)
        .unwrap();
    parse(&serde_json::to_string(&over).unwrap(), &over.origin).unwrap();
    over.refresh_expires_at = (OffsetDateTime::now_utc() + time::Duration::days(31))
        .format(&Rfc3339)
        .unwrap();
    assert!(parse(&serde_json::to_string(&over).unwrap(), &over.origin).is_err());
    assert!(parse("opaque-legacy-token", &original.origin).is_err());
}

#[tokio::test]
async fn absolute_expiry_does_not_call_provider_even_when_access_would_be_valid() {
    let origin = "https://api.example";
    let mut record = saved(origin, -1);
    record.refresh_expires_at = record.verified.0.expires_at.clone();
    let store = MemoryStore::default();
    save(&store, &record).unwrap();
    let transport = MockTransport::with(vec![]);
    assert_eq!(
        credential_with(&store, origin, &transport.provider())
            .await
            .unwrap_err()
            .body["type"],
        "login_required"
    );
    assert!(transport.requests.lock().unwrap().is_empty());
}

struct RefusingStore {
    inner: MemoryStore,
    refuses: fn(&Session) -> bool,
    reads: std::cell::RefCell<std::collections::BTreeMap<String, usize>>,
    writes: std::cell::RefCell<std::collections::BTreeMap<String, usize>>,
}

impl RefusingStore {
    fn new(inner: MemoryStore, refuses: fn(&Session) -> bool) -> Self {
        Self {
            inner,
            refuses,
            reads: Default::default(),
            writes: Default::default(),
        }
    }
}

impl Store for RefusingStore {
    fn get(&self, key: &str) -> Result<Option<String>> {
        *self.reads.borrow_mut().entry(key.into()).or_default() += 1;
        self.inner.get(key)
    }
    fn put(&self, key: &str, value: &str) -> Result<()> {
        *self.writes.borrow_mut().entry(key.into()).or_default() += 1;
        if serde_json::from_str::<Session>(value).is_ok_and(|saved| (self.refuses)(&saved)) {
            return Err(Failure::refused("keychain_unavailable", "fixture"));
        }
        self.inner.put(key, value)
    }
    fn remove(&self, key: &str) -> Result<()> {
        self.inner.remove(key)
    }
}

#[tokio::test]
async fn keychain_probe_failure_prevents_the_first_provider_effect() {
    let origin = "https://api.example";
    let store = MemoryStore::default();
    let original = saved(origin, 10);
    let selected = key(&original).unwrap();
    save(&store, &original).unwrap();
    let refusing = RefusingStore::new(store, |_| true);
    let transport = MockTransport::with(vec![]);
    assert_eq!(
        credential_with(&refusing, origin, &transport.provider())
            .await
            .unwrap_err()
            .body["type"],
        "keychain_unavailable"
    );
    assert!(transport.requests.lock().unwrap().is_empty());
    assert_eq!(refusing.reads.borrow()[&selected], 1);
    assert_eq!(refusing.writes.borrow()[&selected], 1);
    assert_eq!(
        serde_json::to_value(load(&refusing.inner, origin).unwrap().unwrap()).unwrap(),
        serde_json::to_value(original).unwrap()
    );
}

#[tokio::test]
async fn selection_reads_one_session_and_next_credential_access_observes_other_writer() {
    let api = IntentApiFixture::new(vec![
        metadata(120, "principal_one"),
        metadata(120, "principal_one"),
    ]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let raw = MemoryStore::default();
        let mut original = saved(&api.origin, 180);
        let selected = key(&original).unwrap();
        save(&raw, &original).unwrap();
        let store = RefusingStore::new(raw, |_| false);
        super::super::select_human_with(&store, &api.origin, Some("org_test"))
            .await
            .unwrap();
        assert_eq!(store.reads.borrow()[&api.origin], 1);
        assert_eq!(store.reads.borrow()[&selected], 1);
        assert!(store.writes.borrow().is_empty());
        let transport = MockTransport::with(vec![]);
        super::super::login_with(
            &store,
            &api.origin,
            config(),
            &transport.provider(),
            Some("org_test"),
            &mut Vec::new(),
        )
        .await
        .unwrap();
        assert_eq!(store.reads.borrow()[&api.origin], 2);
        assert_eq!(store.reads.borrow()[&selected], 2);
        assert!(transport.requests.lock().unwrap().is_empty());
        original.renewal = Renewal::LoginRequired;
        save(&store.inner, &original).unwrap();
        let failure = credential(&store, &api.origin, &original.identity)
            .await
            .unwrap_err();
        assert_eq!(failure.body["type"], "login_required");
        assert_eq!(store.reads.borrow()[&api.origin], 3);
        assert_eq!(store.reads.borrow()[&selected], 3);
        api.assert_complete();
    })
    .await;
}

#[tokio::test]
async fn verified_write_failure_propagates_and_keeps_the_rotation_without_replay() {
    let api = IntentApiFixture::new(vec![
        metadata(120, "principal_one"),
        metadata(120, "principal_one"),
    ]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let raw = MemoryStore::default();
        save(&raw, &saved(&api.origin, 10)).unwrap();
        let store = RefusingStore::new(raw, |saved| {
            saved.next() == "exchange" && saved.refresh_token == "rotated-refresh"
        });
        let transport = MockTransport::with(vec![(200, tokens(120, "user_one"))]);
        let failure = credential_with(&store, &api.origin, &transport.provider())
            .await
            .unwrap_err();
        assert_eq!(failure.body["type"], "keychain_unavailable");
        let rotation = load(&store.inner, &api.origin).unwrap().unwrap();
        assert!(rotation.next() == "verify");
        assert_eq!(rotation.refresh_token, "rotated-refresh");
        // The unchanged probe, the rotation, and the refused verified record.
        assert_eq!(store.writes.borrow()[&key(&rotation).unwrap()], 3);
        let token = credential_with(&store.inner, &api.origin, &transport.provider())
            .await
            .unwrap();
        assert_eq!(token, rotation.rotated().unwrap());
        assert!(load(&store.inner, &api.origin).unwrap().unwrap().next() == "exchange");
        assert_eq!(transport.requests.lock().unwrap().len(), 1, "no replay");
        api.assert_complete();
    })
    .await;
}

#[tokio::test]
async fn logout_clears_local_custody_and_reports_unconfirmed_provider_revocation() {
    let api = IntentApiFixture::new(vec![IntentReply::json(
        503,
        json!({"type":"provider_unavailable"}),
    )]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let store = MemoryStore::default();
        save(&store, &saved(&api.origin, 120)).unwrap();
        let result = logout(&store, &api.origin, None).await.unwrap();
        assert_eq!(result["data"]["provider_revocation_confirmed"], false);
        assert!(
            store
                .0
                .borrow()
                .keys()
                .all(|key| key.starts_with("session-owner:"))
        );
        api.assert_complete();
    })
    .await;
}

#[tokio::test]
async fn logout_deletes_local_custody_before_a_frozen_transport_failure() {
    for proxy_conflict in [false, true] {
        let api = IntentApiFixture::new(vec![]);
        let directory = tempfile::tempdir().unwrap();
        let missing_ca = directory.path().join("missing.pem");
        crate::operator_routing::test_transport_scope(&[&api.origin], async {
            crate::operator_routing::test_broken_control_transport_scope(
                &api.origin,
                missing_ca.clone(),
                proxy_conflict,
                async {
                    let sessions = MemoryStore::default();
                    save(&sessions, &saved(&api.origin, 120)).unwrap();
                    let data = MemoryStore::default();
                    let index = super::super::DataIndex {
                        profile: "test-profile".into(),
                    };
                    index
                        .put(
                            &data,
                            &format!(
                                "test-profile:binding:{}:generation:0:credential:cluster-cache",
                                "a".repeat(64)
                            ),
                            "derived-credential",
                        )
                        .unwrap();
                    let cli =
                        crate::invocation::parse_from(["omnigraph", "logout", "--profile", "work"])
                            .unwrap()
                            .cli;
                    let target = crate::targets::ResolvedTarget::new(
                        crate::targets::TargetBinding::Managed(crate::managed::Binding {
                            api: api.origin.clone(),
                            organization_id: Some("org_test".into()),
                            cluster: None,
                            control_auth: crate::managed::ControlAuth::HumanDevice,
                        }),
                        crate::targets::TargetProvenance::Explicit {
                            name: "work".into(),
                        },
                    );
                    crate::operator_routing::freeze_transports(&cli, Some(&target)).unwrap();
                    if !proxy_conflict {
                        std::fs::copy(crate::tls_gateway::ca_path(), &missing_ca).unwrap();
                    }
                    let result = super::super::logout_after_data_cleanup(
                        &sessions,
                        &api.origin,
                        Some("org_test"),
                        || index.clear(&data),
                    )
                    .await
                    .unwrap();
                    assert_eq!(result["data"]["local_credentials_removed"], true);
                    assert_eq!(result["data"]["provider_revocation_confirmed"], false);
                    assert!(
                        load_selected(&sessions, &api.origin, Some("org_test"))
                            .unwrap()
                            .is_none()
                    );
                    assert!(data.0.borrow().is_empty());
                    assert!(api.requests().is_empty());
                },
            )
            .await;
        })
        .await;
        api.assert_complete();
    }
}

#[tokio::test]
async fn concurrent_refresh_waiter_observes_one_completed_rotation() {
    // The waiter either finds the holder's verified rotation, or the
    // unverified one the holder could not verify, which it verifies itself.
    for holder_verifies in [true, false] {
        let outage = || IntentReply::json(503, json!({"type":"temporarily_unavailable"}));
        let mut replies = Vec::new();
        if !holder_verifies {
            replies.extend([outage(), outage(), outage()]);
        }
        replies.push(metadata(120, "principal_one"));
        let api = IntentApiFixture::with_response_delay(replies, Duration::from_millis(75));
        crate::operator_routing::test_transport_scope(&[&api.origin], async {
            let store = MemoryStore::default();
            save(&store, &saved(&api.origin, -1)).unwrap();
            let transport = MockTransport::with(vec![(200, tokens(120, "user_one"))]);
            let provider = transport.provider();
            let root = tempfile::tempdir().unwrap();
            let directory = root.path().join("locks");
            let run = || async {
                let _lock = super::super::coordination::lock_at(
                    &directory,
                    &api.origin,
                    Duration::from_secs(10),
                )
                .await
                .unwrap();
                credential_with(&store, &api.origin, &provider).await
            };
            let (first, second) = tokio::join!(run(), run());
            let rotated = load(&store, &api.origin).unwrap().unwrap();
            assert!(rotated.next() == "exchange");
            if holder_verifies {
                assert_eq!(first.unwrap(), second.unwrap());
            } else {
                let (failed, served) = if first.is_err() {
                    (first, second)
                } else {
                    (second, first)
                };
                assert_eq!(
                    failed.unwrap_err().body["type"],
                    "identity_verification_unavailable"
                );
                assert_eq!(served.unwrap(), rotated.token());
            }
            assert_eq!(transport.requests.lock().unwrap().len(), 1);
            api.assert_complete();
        })
        .await;
    }
}

fn in_organization(mut session: Session, organization: &str) -> Session {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    let token = session.token().to_owned();
    let parts: Vec<_> = token.split('.').collect();
    let mut claims: Value =
        serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[1]).unwrap()).unwrap();
    claims["org_id"] = json!(organization);
    session.verified.0.token = format!(
        "{}.{}.{}",
        parts[0],
        URL_SAFE_NO_PAD.encode(claims.to_string()),
        parts[2]
    );
    session.identity.account_id = organization.into();
    session.refresh_token = format!("refresh-{organization}");
    session
}

#[tokio::test]
async fn organization_custody_is_separate_and_logout_preserves_the_other_session() {
    let api = IntentApiFixture::new(vec![IntentReply::json(
        200,
        json!({"data":{"logged_out":true},"meta":{}}),
    )]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let store = MemoryStore::default();
        let first = in_organization(saved(&api.origin, 120), "org_one");
        let second = in_organization(saved(&api.origin, 120), "org_two");
        save(&store, &first).unwrap();
        save(&store, &second).unwrap();
        assert_eq!(
            load(&store, &api.origin).err().unwrap().body["type"],
            "organization_required"
        );
        assert_eq!(
            load_selected(&store, &api.origin, Some("org_one"))
                .unwrap()
                .unwrap()
                .refresh_token,
            "refresh-org_one"
        );
        assert_eq!(
            load_selected(&store, &api.origin, Some("org_two"))
                .unwrap()
                .unwrap()
                .refresh_token,
            "refresh-org_two"
        );
        assert!(logout(&store, &api.origin, None).await.is_err());
        assert!(api.requests().is_empty());
        let result = logout(&store, &api.origin, Some("org_one")).await.unwrap();
        assert_eq!(result["data"]["organization_id"], "org_one");
        assert_eq!(result["data"]["provider_revocation_confirmed"], true);
        assert!(
            load_selected(&store, &api.origin, Some("org_one"))
                .unwrap()
                .is_none()
        );
        let remaining = load(&store, &api.origin).unwrap().unwrap();
        assert_eq!(
            serde_json::to_value(remaining).unwrap(),
            serde_json::to_value(second).unwrap()
        );
        api.assert_complete();
    })
    .await;
}

#[tokio::test]
async fn invocation_pin_refuses_a_parallel_login_before_refresh_or_request() {
    let origin = "https://api.example";
    let store = MemoryStore::default();
    let first = saved(origin, -1);
    save(&store, &first).unwrap();
    let mut other = first.clone();
    other.identity.principal_id = "principal_other".into();
    save(&store, &other).unwrap();
    let transport = MockTransport::with(vec![]);
    let error = credential_selected(&store, origin, &first.identity, &transport.provider())
        .await
        .unwrap_err();
    assert_eq!(error.body["type"], "session_identity_mismatch");
    assert!(transport.requests.lock().unwrap().is_empty());
    assert_eq!(
        load(&store, origin).unwrap().unwrap().identity.principal_id,
        "principal_other"
    );
}

#[test]
fn legacy_singleton_index_and_context_cannot_select_an_organization() {
    let store = MemoryStore::default();
    store
        .put(
            "https://api.example",
            &format!("credential:{}", "a".repeat(64)),
        )
        .unwrap();
    assert!(load_selected(&store, "https://api.example", Some("org_test")).is_err());
}

#[tokio::test]
async fn two_profiles_for_the_same_human_keep_independent_refresh_custody() {
    for (principal, subject) in [
        ("principal_one", "user_one"),
        ("principal_other", "user_other"),
    ] {
        struct BoundStore(MemoryStore);
        impl Store for BoundStore {
            fn session_owner(&self, session: &str) -> Result<Option<String>> {
                self.0.session_owner(session)
            }
            fn claim_session(&self, session: &str, owner: &str) -> Result<()> {
                self.0.claim_session(session, owner)
            }
            fn get(&self, key: &str) -> Result<Option<String>> {
                self.0.get(&crate::operator_routing::namespace(key))
            }
            fn put(&self, key: &str, value: &str) -> Result<()> {
                self.0.put(&crate::operator_routing::namespace(key), value)
            }
            fn remove(&self, key: &str) -> Result<()> {
                self.0.remove(&crate::operator_routing::namespace(key))
            }
        }
        let directory = tempfile::tempdir().unwrap();
        let input = crate::operator::InvocationConfig::at(Some(directory.path().to_owned()), None);
        let origin = "https://api.example";
        let first = crate::operator_routing::registration_auth(&input, "first", origin).unwrap();
        let second = crate::operator_routing::registration_auth(&input, "second", origin).unwrap();
        let store = BoundStore(MemoryStore::default());
        crate::operator_routing::AUTH
            .scope(Some(first.clone()), async {
                let mut session = saved(origin, 120);
                session.refresh_token = "first-refresh".into();
                save(&store, &session).unwrap();
            })
            .await;
        crate::operator_routing::AUTH
            .scope(Some(second.clone()), async {
                assert!(load(&store, origin).unwrap().is_none());
                let reused = serde_json::from_value(tokens(120, "user_one")).unwrap();
                let initial = device_claims(&config(), &reused, OffsetDateTime::now_utc()).unwrap();
                assert!(check_device_session(&store, origin, &config(), &initial).is_err());
                let mut session = saved(origin, 120);
                session.identity.session_id = "session_two".into();
                session.identity.principal_id = principal.into();
                session.identity.subject = subject.into();
                let token = session.token().to_owned();
                let parts: Vec<_> = token.split('.').collect();
                let mut claims: Value =
                    serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[1]).unwrap()).unwrap();
                claims["sid"] = json!("session_two");
                claims["sub"] = json!(subject);
                session.verified.0.token = format!(
                    "{}.{}.signature",
                    parts[0],
                    URL_SAFE_NO_PAD.encode(claims.to_string())
                );
                session.refresh_token = "second-refresh".into();
                save(&store, &session).unwrap();
            })
            .await;
        crate::operator_routing::AUTH
            .scope(Some(first), async {
                let mut session = load(&store, origin).unwrap().unwrap();
                assert_eq!(session.refresh_token, "first-refresh");
                session.renewal = Renewal::Exchange {
                    deferred: Some(Deferral {
                        failures: 1,
                        not_before: rfc3339(now()).unwrap(),
                    }),
                };
                save(&store, &session).unwrap();
            })
            .await;
        crate::operator_routing::AUTH
            .scope(Some(second), async {
                let session = load(&store, origin).unwrap().unwrap();
                assert_eq!(session.refresh_token, "second-refresh");
                assert!(session.next() == "exchange");
                assert_eq!(session.identity.principal_id, principal);
            })
            .await;
    }
}

fn assert_redacted(failure: &Failure, secrets: &[&str]) {
    let rendered = failure.body.to_string();
    for secret in secrets {
        assert!(
            !rendered.contains(secret),
            "failure body leaks a credential"
        );
    }
}

#[tokio::test]
async fn transient_exchange_exhaustion_is_retried_by_the_next_invocation() {
    // A lost response is the ambiguous case: the provider may have rotated.
    for status in [429, 503, LOST_RESPONSE] {
        let api = IntentApiFixture::new(vec![metadata(120, "principal_one")]);
        crate::operator_routing::test_transport_scope(&[&api.origin], async {
            let store = MemoryStore::default();
            let original = saved(&api.origin, -1);
            save(&store, &original).unwrap();
            let mut responses = vec![
                (
                    status,
                    json!({"error":"unavailable","message":"old-refresh"})
                );
                3
            ];
            responses.push((200, tokens(120, "user_one")));
            let transport = MockTransport::with(responses);
            let failure = credential_with(&store, &api.origin, &transport.provider())
                .await
                .unwrap_err();
            assert_eq!(failure.body["type"], "refresh_outcome_unknown");
            assert_eq!(failure.body["renewal"]["stage"], "exchange");
            assert_eq!(
                failure.body["renewal"]["status"],
                if status == LOST_RESPONSE {
                    Value::Null
                } else {
                    json!(status)
                }
            );
            assert_eq!(failure.body["renewal"]["attempts"], 3);
            assert_redacted(&failure, &["old-refresh", original.token()]);
            assert!(failure.body["renewal"]["retry_at"].is_string());
            // The session keeps its tokens and defers only the exchange.
            let kept = load(&store, &api.origin).unwrap().unwrap();
            assert_eq!(kept.token(), original.token());
            assert_eq!(kept.refresh_token, original.refresh_token);
            assert_eq!(kept.next(), "exchange");
            assert_eq!(kept.deferral().unwrap().failures, 1);
            // A later invocation waits out the short deferral and retries the
            // same refresh token instead of being locked out.
            let token = credential_with(&store, &api.origin, &transport.provider())
                .await
                .unwrap();
            assert_ne!(token, original.token());
            let next = load(&store, &api.origin).unwrap().unwrap();
            assert_eq!(next.refresh_token, "rotated-refresh");
            assert_eq!(next.next(), "exchange");
            let requests = transport.requests.lock().unwrap();
            assert_eq!(requests.len(), 4);
            assert!(
                requests
                    .iter()
                    .all(|request| request.body == requests[0].body)
            );
            api.assert_complete();
        })
        .await;
    }
}

#[tokio::test]
async fn verification_outage_after_rotation_keeps_the_rotation_and_never_its_authority() {
    let outage = || IntentReply::json(503, json!({"type":"temporarily_unavailable"}));
    let api = IntentApiFixture::new(vec![
        outage(),
        outage(),
        outage(),
        metadata(120, "principal_one"),
    ]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let store = MemoryStore::default();
        let original = saved(&api.origin, -1);
        save(&store, &original).unwrap();
        let transport = MockTransport::with(vec![(200, tokens(120, "user_one"))]);
        let failure = credential_with(&store, &api.origin, &transport.provider())
            .await
            .unwrap_err();
        assert_eq!(failure.body["type"], "identity_verification_unavailable");
        assert_eq!(failure.body["renewal"]["stage"], "verify");
        assert_eq!(failure.body["renewal"]["status"], 503);
        let saved = load(&store, &api.origin).unwrap().unwrap();
        let rotation = saved.rotated().unwrap().to_owned();
        assert_redacted(&failure, &["old-refresh", "rotated-refresh", &rotation]);
        // The provider's rotation is the newest custody and is kept, but its
        // access token is not authority until the API verifies it; the token
        // verified before it stays beside it.
        assert_eq!(saved.refresh_token, "rotated-refresh");
        assert_ne!(rotation, original.token());
        assert_eq!(saved.token(), original.token());
        assert_eq!(saved.next(), "verify");
        assert!(saved.identity == original.identity);
        assert_eq!(saved.deferral().unwrap().failures, 1);
        // The next command waits out the short deferral, then verifies.
        let token = credential_with(&store, &api.origin, &transport.provider())
            .await
            .unwrap();
        assert_eq!(token, rotation);
        let verified = load(&store, &api.origin).unwrap().unwrap();
        assert_eq!(verified.next(), "exchange");
        assert!(verified.deferral().is_none());
        assert_eq!(transport.requests.lock().unwrap().len(), 1, "no replay");
        let verification = api.requests();
        assert_eq!(verification.len(), 4);
        assert!(
            verification.iter().all(|request| {
                request.headers["authorization"] == format!("Bearer {rotation}")
            })
        );
        api.assert_complete();
    })
    .await;
}

/// Writes `session` as the V2 record an earlier release would have left.
fn save_v2(store: &dyn Store, session: &Session, state: &str) {
    save(store, session).unwrap();
    let record = json!({
        "version": 2,
        "origin": session.origin,
        "config": session.config,
        "identity": session.identity,
        "access_token": session.token(),
        "expires_at": session.verified.0.expires_at,
        "refresh_token": session.refresh_token,
        "refresh_expires_at": session.refresh_expires_at,
        "state": state,
    });
    store
        .put(&key(session).unwrap(), &record.to_string())
        .unwrap();
}

#[tokio::test]
async fn an_unverified_saved_access_token_is_verified_before_it_is_used() {
    let api = IntentApiFixture::new(vec![metadata(120, "principal_one")]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let store = MemoryStore::default();
        let mut record = saved(&api.origin, -1);
        let rotation = saved(&api.origin, 120).verified.0;
        record.renewal = Renewal::Verify {
            rotation: Unverified(rotation.clone()),
            deferred: None,
        };
        save(&store, &record).unwrap();
        let transport = MockTransport::with(vec![]);
        let token = credential_with(&store, &api.origin, &transport.provider())
            .await
            .unwrap();
        assert_eq!(token, rotation.token);
        assert_eq!(
            load(&store, &api.origin).unwrap().unwrap().next(),
            "exchange"
        );
        assert!(transport.requests.lock().unwrap().is_empty());
        assert_eq!(api.requests().len(), 1);
        api.assert_complete();
    })
    .await;
}

#[tokio::test]
async fn a_pending_record_from_an_earlier_release_recovers_by_retrying_its_refresh_token() {
    for (reply, outcome) in [
        ((200, tokens(120, "user_one")), "exchange"),
        ((400, json!({"error":"invalid_grant"})), "login_required"),
    ] {
        let api = IntentApiFixture::new(if outcome == "exchange" {
            vec![metadata(120, "principal_one")]
        } else {
            vec![]
        });
        crate::operator_routing::test_transport_scope(&[&api.origin], async {
            let store = MemoryStore::default();
            // 0.18.1 left this after an exchange whose outcome it did not learn.
            let legacy = saved(&api.origin, -1);
            save_v2(&store, &legacy, "pending");
            let transport = MockTransport::with(vec![reply.clone()]);
            let result = credential_with(&store, &api.origin, &transport.provider()).await;
            let raw = store.get(&key(&legacy).unwrap()).unwrap().unwrap();
            assert!(raw.starts_with(r#"{"version":3,"#), "rewritten as V3");
            let after = load(&store, &api.origin).unwrap().unwrap();
            assert_eq!(after.next(), outcome);
            match outcome {
                "exchange" => {
                    assert_eq!(result.unwrap(), after.token());
                    assert_eq!(after.refresh_token, "rotated-refresh");
                }
                _ => {
                    assert_eq!(result.unwrap_err().body["type"], "login_required");
                    assert_eq!(after.refresh_token, "old-refresh");
                }
            }
            let requests = transport.requests.lock().unwrap();
            assert_eq!(requests.len(), 1);
            assert!(
                String::from_utf8_lossy(requests[0].body.as_deref().unwrap_or_default())
                    .contains("old-refresh")
            );
            api.assert_complete();
        })
        .await;
    }
}

#[tokio::test]
async fn a_rotation_the_keychain_refuses_leaves_the_previous_record_to_retry() {
    struct RefusingRotation(MemoryStore, std::cell::Cell<bool>);
    impl Store for RefusingRotation {
        fn get(&self, key: &str) -> Result<Option<String>> {
            self.0.get(key)
        }
        fn put(&self, key: &str, value: &str) -> Result<()> {
            if value.contains("rotated-refresh") && !self.1.replace(true) {
                return Err(Failure::refused("keychain_unavailable", "fixture"));
            }
            self.0.put(key, value)
        }
        fn remove(&self, key: &str) -> Result<()> {
            self.0.remove(key)
        }
    }
    let api = IntentApiFixture::new(vec![metadata(120, "principal_one")]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let store = RefusingRotation(MemoryStore::default(), Default::default());
        let original = saved(&api.origin, -1);
        save(&store, &original).unwrap();
        let transport = MockTransport::with(vec![
            (200, tokens(120, "user_one")),
            (200, tokens(120, "user_one")),
        ]);
        let failure = credential_with(&store, &api.origin, &transport.provider())
            .await
            .unwrap_err();
        assert_eq!(failure.body["type"], "keychain_unavailable");
        let kept = load(&store, &api.origin).unwrap().unwrap();
        assert_eq!(kept.refresh_token, "old-refresh");
        assert_eq!(kept.token(), original.token());
        assert_eq!(kept.next(), "exchange");
        // The provider accepts a replay of the token it rotated; the next
        // invocation saves what that replay returns.
        credential_with(&store, &api.origin, &transport.provider())
            .await
            .unwrap();
        assert_eq!(
            load(&store, &api.origin).unwrap().unwrap().refresh_token,
            "rotated-refresh"
        );
        let requests = transport.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].body, requests[1].body);
        api.assert_complete();
    })
    .await;
}

#[tokio::test]
async fn renewal_during_selection_verifies_the_session_once() {
    let api = IntentApiFixture::new(vec![metadata(120, "principal_one")]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let store = MemoryStore::default();
        let original = saved(&api.origin, -1);
        save(&store, &original).unwrap();
        let transport = MockTransport::with(vec![(200, tokens(120, "user_one"))]);
        let selection = super::super::select_human_with_provider(
            &store,
            &api.origin,
            Some("org_test"),
            &transport.provider(),
        )
        .await
        .unwrap();
        let super::super::Source::Human(identity) = &selection.source else {
            unreachable!()
        };
        // The request that follows selection reads the bearer without a
        // second provider call or session read.
        let bearer = credential_selected(&store, &api.origin, identity, &transport.provider())
            .await
            .unwrap();
        assert_ne!(bearer, original.token());
        assert_eq!(transport.requests.lock().unwrap().len(), 1);
        assert_eq!(api.requests().len(), 1, "one session read for one renewal");
        api.assert_complete();
    })
    .await;
}

#[tokio::test]
async fn one_slow_verification_inside_the_api_authority_budget_is_not_abandoned() {
    // The managed API may take its whole authority budget to answer; an
    // attempt abandoned sooner only repeats the API's provider calls.
    let api = IntentApiFixture::with_response_delay(
        vec![metadata(120, "principal_one")],
        Duration::from_secs(5),
    );
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let store = MemoryStore::default();
        save(&store, &saved(&api.origin, -1)).unwrap();
        let transport = MockTransport::with(vec![(200, tokens(120, "user_one"))]);
        credential_with(&store, &api.origin, &transport.provider())
            .await
            .unwrap();
        assert_eq!(api.requests().len(), 1);
        api.assert_complete();
    })
    .await;
}

/// What a release that reads only the V2 record (0.18.1 and `main` before
/// this change) would send as a bearer from these bytes: its version gate,
/// its strict V2 decoding, and its rule that a `pending` or `ready` token with
/// more than 30 seconds left is usable.
fn v2_reader_bearer(raw: &str) -> Option<String> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    #[allow(dead_code)]
    struct V2 {
        version: u8,
        origin: String,
        config: Value,
        identity: Value,
        access_token: String,
        expires_at: String,
        refresh_token: String,
        refresh_expires_at: String,
        state: String,
    }
    let record: V2 = serde_json::from_str(raw).ok()?;
    (record.version == 2
        && record.state != "login_required"
        && timestamp(&record.expires_at).ok()?
            > OffsetDateTime::now_utc() + time::Duration::seconds(30))
    .then_some(record.access_token)
}

#[tokio::test]
async fn a_v2_reader_never_finds_an_unverified_rotation_it_could_send() {
    let outage = || IntentReply::json(503, json!({"type":"temporarily_unavailable"}));
    let api = IntentApiFixture::new(vec![outage(), outage(), outage()]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let store = MemoryStore::default();
        let original = saved(&api.origin, -1);
        save(&store, &original).unwrap();
        let transport = MockTransport::with(vec![(200, tokens(120, "user_one"))]);
        credential_with(&store, &api.origin, &transport.provider())
            .await
            .unwrap_err();
        let raw = store.get(&key(&original).unwrap()).unwrap().unwrap();
        assert!(raw.contains("rotated-refresh"), "the rotation is kept");
        assert_eq!(
            v2_reader_bearer(&raw),
            None,
            "an older reader could send the unverified rotation"
        );
        api.assert_complete();
    })
    .await;
}

#[tokio::test]
async fn selection_verifies_the_standing_token_while_the_provider_is_unavailable() {
    let api = IntentApiFixture::new(vec![metadata(15, "principal_one")]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let store = MemoryStore::default();
        let original = saved(&api.origin, 20);
        save(&store, &original).unwrap();
        let transport = MockTransport::with(vec![(503, json!({"error":"unavailable"})); 3]);
        let selection = super::super::select_human_with_provider(
            &store,
            &api.origin,
            Some("org_test"),
            &transport.provider(),
        )
        .await
        .unwrap();
        assert_eq!(selection.principal_id, "principal_one");
        assert_eq!(transport.requests.lock().unwrap().len(), 3);
        api.assert_complete();
    })
    .await;
}

#[tokio::test]
async fn a_deferred_exchange_is_not_repeated_while_the_standing_token_serves() {
    let store = MemoryStore::default();
    let origin = "https://api.example";
    let original = saved(origin, 25);
    save(&store, &original).unwrap();
    let mut transport = MockTransport::with(vec![(429, json!({"error":"rate_limited"})); 2]);
    std::sync::Arc::get_mut(&mut transport).unwrap().retry_after = Some("60");
    for _ in 0..2 {
        assert_eq!(
            credential_with(&store, origin, &transport.provider())
                .await
                .unwrap(),
            original.token()
        );
    }
    assert_eq!(transport.requests.lock().unwrap().len(), 1);
}

/// A clock the test moves; installed on the test's thread, which is the one
/// every renewal decision runs on.
struct TestClock(std::sync::Mutex<OffsetDateTime>);

impl omnigraph_seams::Behavior for TestClock {}

impl Clock for TestClock {
    fn now(&self) -> OffsetDateTime {
        *self.0.lock().unwrap()
    }
}

impl TestClock {
    fn install() -> (
        std::sync::Arc<Self>,
        omnigraph_seams::Installed<dyn Clock, omnigraph_seams::ThreadLocal<dyn Clock>>,
    ) {
        let clock = std::sync::Arc::new(Self(std::sync::Mutex::new(OffsetDateTime::now_utc())));
        let guard = CLOCK.install(clock.clone());
        (clock, guard)
    }

    fn advance(&self, seconds: i64) {
        *self.0.lock().unwrap() += time::Duration::seconds(seconds);
    }
}

#[test]
fn deferral_backs_off_per_failure_honours_retry_after_and_stays_bounded() {
    let (clock, _guard) = TestClock::install();
    let start = clock.now();
    let expires = rfc3339(start + time::Duration::days(2)).unwrap();
    let mut previous = None;
    for seconds in [2, 4, 8, 16, 32, 64, 120, 120] {
        let next = deferral(previous.as_ref(), Duration::ZERO, &expires).unwrap();
        let wait = (timestamp(&next.not_before).unwrap() - start).unsigned_abs();
        let ceiling = Duration::from_secs(seconds);
        assert!((ceiling / 2..=ceiling).contains(&wait));
        previous = Some(next);
    }
    assert_eq!(previous.unwrap().failures, 8);
    for seconds in [60, 120, 121, 300, 3600, 86_400] {
        let next = deferral(None, Duration::from_secs(seconds), &expires).unwrap();
        assert_eq!(
            timestamp(&next.not_before).unwrap(),
            start + Duration::from_secs(seconds)
        );
    }
    use reqwest::header::HeaderValue;
    assert_eq!(requested_wait(&[]), Duration::ZERO);
    assert_eq!(
        requested_wait(&[HeaderValue::from_static("7")]),
        Duration::from_secs(7)
    );
    assert_eq!(
        requested_wait(&[HeaderValue::from_static("soon")]),
        MAX_BACKOFF,
        "an ambiguous Retry-After uses the local ceiling"
    );
}

#[test]
fn long_http_date_survives_deferral_round_trip() {
    let (clock, _guard) = TestClock::install();
    let expires = clock.now() + time::Duration::days(2);
    let future = (OffsetDateTime::now_utc() + time::Duration::days(1))
        .format(&time::format_description::well_known::Rfc2822)
        .unwrap();
    let delay = requested_wait(&[reqwest::header::HeaderValue::from_str(&future).unwrap()]);
    assert!(delay > Duration::from_secs(23 * 3600));
    let next = deferral(None, delay, &rfc3339(expires).unwrap()).unwrap();
    let encoded = serde_json::to_vec(&next).unwrap();
    let restored: Deferral = serde_json::from_slice(&encoded).unwrap();
    check_deferral(&restored, expires).unwrap();
    assert_eq!(
        timestamp(&restored.not_before).unwrap(),
        clock.now() + delay
    );
}

#[test]
fn saved_deferral_accepts_the_deadline_and_rejects_later_times() {
    use reqwest::header::HeaderValue;
    let (clock, _guard) = TestClock::install();
    let expires = clock.now() + time::Duration::hours(1);
    let requested = requested_wait(&[HeaderValue::from_static("18446744073709551615")]);
    let mut next = deferral(None, requested, &rfc3339(expires).unwrap()).unwrap();
    assert_eq!(timestamp(&next.not_before).unwrap(), expires);
    check_deferral(&next, expires).unwrap();
    let offset = time::UtcOffset::from_hms(2, 0, 0).unwrap();
    let deadline = expires.to_offset(offset).format(&Rfc3339).unwrap();
    assert_ne!(next.not_before, deadline);
    let failure = deferred_until(
        Stage::Exchange.deferred(),
        Stage::Exchange,
        &next,
        &deadline,
    )
    .unwrap();
    assert_eq!(
        failure.into_document().0["recovery"]["action"],
        "login_at_expiry"
    );
    assert!(check_deferral(&next, expires - time::Duration::nanoseconds(1)).is_err());
    next.failures = 0;
    assert!(check_deferral(&next, expires).is_err());
}

#[test]
fn managed_failures_keep_their_type_without_inventing_a_recovery_action() {
    let mut failure = invalid("invalid session time");
    failure.body["recovery"] = json!({"action":"login"});
    failure.body["disposition"] = json!({"effects":"unknown","action":"retry"});
    let graph = crate::command_outcome::Failure::classify(failure.into(), Default::default());
    let document = serde_json::to_value(graph).unwrap();
    assert_eq!(document["type"], "credential_invalid");
    assert_eq!(document["error"], "invalid session time");
    assert!(document.get("recovery").is_none());
    assert!(document.get("renewal").is_none());
    assert_eq!(document["disposition"]["effects"], "none");
}

#[test]
fn unclassified_renewal_failures_keep_stage_exit_and_streams() {
    use crate::invocation::MachineErrors;
    let next = Deferral {
        failures: 1,
        not_before: "2027-01-01T00:00:00Z".into(),
    };
    for (stage, kind, exit) in [
        (Stage::Exchange, "refresh_outcome_unknown", 2),
        (Stage::Verify, "identity_verification_unavailable", 1),
    ] {
        for format in [
            None,
            Some(MachineErrors::Json),
            Some(MachineErrors::Jsonl),
            Some(MachineErrors::Toon),
        ] {
            let failure =
                deferred_until(stage.deferred(), stage, &next, "2027-01-02T00:00:00Z").unwrap();
            let (mut stdout, mut stderr) = (Vec::new(), Vec::new());
            let result = crate::app::finish(
                Err(failure.into()),
                None,
                None,
                format,
                false,
                &mut stdout,
                &mut stderr,
            )
            .unwrap();
            assert_eq!(result.code(), exit);
            if format.is_none() {
                assert!(stdout.is_empty());
                let message = String::from_utf8(stderr).unwrap();
                assert!(message.starts_with(kind) && message.contains(&next.not_before));
                continue;
            }
            assert!(stderr.is_empty());
            let text = String::from_utf8(stdout).unwrap();
            if matches!(format, Some(MachineErrors::Toon)) {
                assert!(
                    text.contains(kind)
                        && text.contains("wait_for_renewal")
                        && text.contains(&next.not_before),
                    "{text}"
                );
            } else {
                if matches!(format, Some(MachineErrors::Jsonl)) {
                    assert_eq!(text.lines().count(), 1);
                }
                let body: Value = serde_json::from_str(&text).unwrap();
                assert_eq!(body["type"], kind);
                assert_eq!(body["recovery"]["action"], "wait_for_renewal");
                assert_eq!(body["renewal"]["retry_at"], next.not_before);
                assert!(body.get("disposition").is_none());
            }
        }
    }
}

#[test]
fn local_retry_jitter_stays_within_each_attempt_window() {
    for ceiling in RETRY_BACKOFF {
        assert!((ceiling / 2..=ceiling).contains(&jitter(ceiling)));
    }
}

#[tokio::test]
async fn a_deferred_exchange_survives_restart_honours_retry_after_and_ends_with_the_token() {
    let api = IntentApiFixture::new(vec![metadata(600, "principal_one")]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let (clock, _guard) = TestClock::install();
        let store = MemoryStore::default();
        let original = saved(&api.origin, 25);
        save(&store, &original).unwrap();
        let mut transport = MockTransport::with(vec![
            (429, json!({"error":"rate_limited","message":"old-refresh"})),
            (200, tokens(600, "user_one")),
        ]);
        std::sync::Arc::get_mut(&mut transport).unwrap().retry_after = Some("300");
        let exchanges = || transport.requests.lock().unwrap().len();
        // The provider asks for five minutes; the valid token keeps serving.
        let token = credential_with(&store, &api.origin, &transport.provider()).await;
        assert_eq!(token.unwrap(), original.token());
        let deferral = load(&store, &api.origin)
            .unwrap()
            .unwrap()
            .deferral()
            .cloned()
            .unwrap();
        assert_eq!(deferral.failures, 1);
        assert_eq!(
            (timestamp(&deferral.not_before).unwrap() - clock.now()).whole_seconds(),
            300
        );
        // A later command, a new process reading the same record, waits too.
        clock.advance(1);
        let token = credential_with(&store, &api.origin, &transport.provider()).await;
        assert_eq!(token.unwrap(), original.token());
        assert_eq!(exchanges(), 1);
        // Once the token expires the command says when renewal resumes,
        // still without asking the provider early.
        clock.advance(149);
        let failure = credential_with(&store, &api.origin, &transport.provider())
            .await
            .unwrap_err();
        assert_eq!(failure.body["type"], "refresh_outcome_unknown");
        assert_eq!(
            failure.body["renewal"]["retry_at"],
            json!(deferral.not_before)
        );
        assert_redacted(&failure, &["old-refresh", original.token()]);
        use crate::command_outcome::{self, CommandKind};
        for (sent, effects, action) in [(false, "none", "refresh"), (true, "unknown", "reconcile")]
        {
            let (error, evidence) = command_outcome::observe(CommandKind::Write, async {
                if sent {
                    command_outcome::dispatched(&reqwest::Method::POST);
                }
                credential_with(&store, &api.origin, &transport.provider())
                    .await
                    .unwrap_err()
            })
            .await;
            let classified = command_outcome::Failure::classify(error.into(), evidence);
            let document = serde_json::to_value(&classified).unwrap();
            assert_eq!(document["type"], "refresh_outcome_unknown");
            assert_eq!(document["recovery"]["action"], "wait_for_renewal");
            assert_eq!(document["renewal"]["retry_at"], deferral.not_before);
            assert_eq!(document["disposition"]["effects"], effects);
            assert_eq!(document["disposition"]["action"], action);
            assert!(!document["error"].as_str().unwrap().contains("retry_at"));
        }
        let (mut stdout, mut stderr) = (Vec::new(), Vec::new());
        assert_eq!(failure.emit(false, &mut stdout, &mut stderr).unwrap(), 2);
        assert!(stdout.is_empty());
        assert!(
            String::from_utf8(stderr)
                .unwrap()
                .contains(&deferral.not_before)
        );
        assert_eq!(exchanges(), 1);
        // After the deferral the same refresh token renews the session.
        clock.advance(151);
        let token = credential_with(&store, &api.origin, &transport.provider())
            .await
            .unwrap();
        let renewed = load(&store, &api.origin).unwrap().unwrap();
        assert_eq!(token, renewed.token());
        assert_ne!(token, original.token());
        assert!(renewed.deferral().is_none());
        assert_eq!(renewed.refresh_expires_at, original.refresh_expires_at);
        let requests = transport.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].body, requests[1].body);
        api.assert_complete();
    })
    .await;
}

#[tokio::test]
async fn a_retry_after_past_expiry_never_restarts_the_exchange() {
    let (clock, _guard) = TestClock::install();
    let store = MemoryStore::default();
    let origin = "https://api.example";
    let mut original = saved(origin, -1);
    original.refresh_expires_at = rfc3339(clock.now() + Duration::from_secs(10)).unwrap();
    save(&store, &original).unwrap();
    let mut transport = MockTransport::with(vec![(429, json!({"error":"rate_limited"}))]);
    std::sync::Arc::get_mut(&mut transport).unwrap().retry_after = Some("300");
    let provider = transport.provider();
    for advance in [0, 9] {
        clock.advance(advance);
        let failure = credential_with(&store, origin, &provider)
            .await
            .unwrap_err();
        let (body, _) = failure.into_document();
        assert_eq!(body["recovery"]["action"], "login_at_expiry");
        assert_eq!(body["type"], "refresh_outcome_unknown");
        assert_eq!(body["renewal"]["retry_at"], original.refresh_expires_at);
    }
    clock.advance(1);
    let failure = credential_with(&store, origin, &provider)
        .await
        .unwrap_err();
    assert_eq!(failure.body["type"], "login_required");
    assert_eq!(transport.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_concurrent_waiter_honours_the_deferral_its_holder_saved() {
    let store = MemoryStore::default();
    let origin = "https://api.example";
    let original = saved(origin, 25);
    save(&store, &original).unwrap();
    let mut transport = MockTransport::with(vec![(429, json!({"error":"rate_limited"}))]);
    std::sync::Arc::get_mut(&mut transport).unwrap().retry_after = Some("60");
    let provider = transport.provider();
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("locks");
    let run = || async {
        let _lock =
            super::super::coordination::lock_at(&directory, origin, Duration::from_secs(10))
                .await
                .unwrap();
        credential_with(&store, origin, &provider).await.unwrap()
    };
    let (first, second) = tokio::join!(run(), run());
    assert_eq!(first, original.token());
    assert_eq!(second, original.token());
    assert_eq!(transport.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn logout_forgets_a_deferred_renewal() {
    let api = IntentApiFixture::new(vec![IntentReply::json(
        200,
        json!({"data":{"logged_out":true},"meta":{}}),
    )]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let store = MemoryStore::default();
        let mut session = saved(&api.origin, 25);
        session.renewal = Renewal::Exchange {
            deferred: Some(
                deferral(None, Duration::from_secs(60), &session.refresh_expires_at).unwrap(),
            ),
        };
        save(&store, &session).unwrap();
        logout(&store, &api.origin, None).await.unwrap();
        assert!(load(&store, &api.origin).unwrap().is_none());
        assert!(store.get(&key(&session).unwrap()).unwrap().is_none());
        api.assert_complete();
    })
    .await;
}

#[tokio::test]
async fn while_the_api_is_deferred_a_request_uses_the_valid_token_and_a_selection_refuses() {
    let api = IntentApiFixture::new(vec![]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let store = MemoryStore::default();
        let mut session = saved(&api.origin, 20);
        session.refresh_token = "rotated-refresh".into();
        session.renewal = Renewal::Verify {
            rotation: Unverified(saved(&api.origin, 120).verified.0),
            deferred: Some(
                deferral(None, Duration::from_secs(60), &session.refresh_expires_at).unwrap(),
            ),
        };
        save(&store, &session).unwrap();
        let transport = MockTransport::with(vec![]);
        assert_eq!(
            credential_with(&store, &api.origin, &transport.provider())
                .await
                .unwrap(),
            session.token()
        );
        // A selection needs the API now; the API asked to wait.
        let failure = super::super::select_human_with_provider(
            &store,
            &api.origin,
            Some("org_test"),
            &transport.provider(),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(failure.body["type"], "identity_verification_unavailable");
        assert_eq!(failure.body["renewal"]["stage"], "verify");
        assert!(failure.body["renewal"]["retry_at"].is_string());
        assert!(transport.requests.lock().unwrap().is_empty());
        assert!(api.requests().is_empty());
    })
    .await;
}

#[tokio::test]
async fn identity_drift_is_never_covered_by_the_still_valid_token() {
    let api = IntentApiFixture::new(vec![metadata(15, "other_principal")]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let store = MemoryStore::default();
        let original = saved(&api.origin, 20);
        save(&store, &original).unwrap();
        let transport = MockTransport::with(vec![(200, tokens(15, "user_one"))]);
        let failure = credential_with(&store, &api.origin, &transport.provider())
            .await
            .unwrap_err();
        assert_eq!(failure.body["type"], "session_identity_mismatch");
        let kept = load(&store, &api.origin).unwrap().unwrap();
        assert_eq!(kept.token(), original.token());
        assert_eq!(kept.next(), "verify");
        api.assert_complete();
    })
    .await;
}

#[tokio::test]
async fn an_expired_rotation_is_renewed_with_its_own_refresh_token() {
    let api = IntentApiFixture::new(vec![metadata(120, "principal_one")]);
    crate::operator_routing::test_transport_scope(&[&api.origin], async {
        let store = MemoryStore::default();
        let mut session = saved(&api.origin, -10);
        session.refresh_token = "rotated-refresh".into();
        session.renewal = Renewal::Verify {
            rotation: Unverified(saved(&api.origin, -1).verified.0),
            deferred: None,
        };
        save(&store, &session).unwrap();
        let transport = MockTransport::with(vec![(200, tokens(120, "user_one"))]);
        credential_with(&store, &api.origin, &transport.provider())
            .await
            .unwrap();
        let requests = transport.requests.lock().unwrap();
        let body = String::from_utf8_lossy(requests[0].body.as_deref().unwrap_or_default());
        assert!(body.contains("rotated-refresh"));
        assert!(
            !body.contains("old-refresh"),
            "a retired refresh token is never sent"
        );
        api.assert_complete();
    })
    .await;
}

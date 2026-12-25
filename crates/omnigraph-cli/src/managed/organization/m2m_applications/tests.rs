use super::*;

const SECRET: &str = "fixture-disclosed-client-secret";

fn summary(id: &str) -> Value {
    json!({"id":id,"secret_hint":"ret","created_at":"2026-11-25T10:00:00Z","updated_at":"2026-11-25T10:00:00Z"})
}

fn secrets(ids: &[&str]) -> Vec<SecretSummary> {
    ids.iter()
        .map(|id| serde_json::from_value(summary(id)).unwrap())
        .collect()
}

fn application() -> Application {
    serde_json::from_value(json!({"client_id":"client_one","organization_id":"org_one","name":"ci bot","permissions":["status"],"actor_id":"principal:01PRINCIPAL","created_at":"2026-11-25T10:00:00Z","updated_at":"2026-11-25T10:00:00Z"})).unwrap()
}

#[test]
fn a_disclosed_secret_leaves_the_body_before_validation() {
    let mut body = json!({"data":{"client_id":"client_one","secret":summary("sec_new"),"client_secret":SECRET},"meta":{}});
    let (secret, value) = take_secret(&mut body, "client_one").unwrap();
    assert_eq!(secret.id, "sec_new");
    assert_eq!(
        value.map(|ClientSecret(value)| value).as_deref(),
        Some(SECRET)
    );
    assert!(!body.to_string().contains(SECRET), "{body}");

    // An exact replay discloses nothing: its client_secret is null.
    let mut body = json!({"data":{"client_id":"client_one","secret":summary("sec_new"),"client_secret":null},"meta":{}});
    assert!(take_secret(&mut body, "client_one").unwrap().1.is_none());

    // Every refusal is generic and the removed value appears in no failure.
    for (pointer, value) in [
        ("/data/client_id", json!("client_other")),
        ("/data/client_secret", json!(format!("{SECRET}\n"))),
        ("/data/client_secret", json!("")),
        ("/data/client_secret", json!(7)),
        ("/data/secret/id", json!("../sec")),
    ] {
        let mut body = json!({"data":{"client_id":"client_one","secret":summary("sec_new"),"client_secret":SECRET},"meta":{}});
        *body.pointer_mut(pointer).unwrap() = value;
        let failure = take_secret(&mut body, "client_one").err().unwrap();
        assert_eq!(failure.body["type"], "api_response_invalid", "{pointer}");
        assert!(!failure.body.to_string().contains(SECRET));
        assert!(!format!("{failure:?}").contains(SECRET));
    }
}

#[test]
fn rotation_revokes_only_an_unambiguous_or_named_earlier_secret() {
    assert!(revocation_targets(&[], &[]).unwrap().is_empty());
    assert_eq!(
        revocation_targets(&secrets(&["sec_a"]), &[]).unwrap(),
        ["sec_a"]
    );
    let two = secrets(&["sec_a", "sec_b"]);
    let ambiguous = revocation_targets(&two, &[]).unwrap_err();
    assert_eq!(ambiguous.body["type"], "m2m_application_secret_ambiguous");
    let detail = ambiguous.body["detail"].as_str().unwrap();
    assert!(
        detail.contains("sec_a (hint ret") && detail.contains("sec_b"),
        "{detail}"
    );
    assert_eq!(
        revocation_targets(&two, &["sec_b".into()]).unwrap(),
        ["sec_b"]
    );
    assert_eq!(
        revocation_targets(&two, &["sec_a".into(), "sec_b".into()]).unwrap(),
        ["sec_a", "sec_b"]
    );
    let missing = revocation_targets(&two, &["sec_c".into()]).unwrap_err();
    assert_eq!(missing.body["type"], "m2m_application_secret_not_found");
    assert!(missing.body["detail"].as_str().unwrap().contains("sec_a"));
}

#[cfg(unix)]
#[test]
fn the_client_secret_file_is_owner_only_atomic_and_never_a_link() {
    use std::os::unix::fs::PermissionsExt;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("client-secret");
    let file = ClientSecretFile::new(&path).unwrap();
    file.check(false).unwrap();
    file.deliver(file.stage().unwrap(), &ClientSecret(SECRET.into()), false)
        .unwrap();
    assert_eq!(std::fs::read_to_string(&path).unwrap(), SECRET);
    let mode = std::fs::metadata(&path).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600, "{mode:o}");
    // Nothing but the destination is left in the directory.
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);

    assert_eq!(
        file.check(false).unwrap_err().body["type"],
        "m2m_application_secret_file_exists"
    );
    assert!(
        file.deliver(file.stage().unwrap(), &ClientSecret("other".into()), false)
            .is_err()
    );
    assert_eq!(std::fs::read_to_string(&path).unwrap(), SECRET);
    file.check(true).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
    file.deliver(file.stage().unwrap(), &ClientSecret("rotated".into()), true)
        .unwrap();
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "rotated");
    let mode = std::fs::metadata(&path).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600, "a replaced file is owner-only again");

    let link = directory.path().join("linked-secret");
    std::os::unix::fs::symlink(&path, &link).unwrap();
    for replace in [false, true] {
        assert_eq!(
            ClientSecretFile::new(&link)
                .unwrap()
                .check(replace)
                .unwrap_err()
                .body["type"],
            "m2m_application_secret_file_invalid"
        );
    }
    assert_eq!(
        ClientSecretFile::new(directory.path())
            .unwrap()
            .check(true)
            .unwrap_err()
            .body["type"],
        "m2m_application_secret_file_invalid"
    );
    assert_eq!(
        ClientSecretFile::new(&directory.path().join("missing/client-secret"))
            .err()
            .unwrap()
            .body["type"],
        "m2m_application_secret_file_invalid"
    );
    assert!(
        ClientSecretFile::new(Path::new("relative-secret"))
            .unwrap()
            .path
            .is_absolute()
    );
}

#[test]
fn applications_must_belong_to_the_organization_and_carry_an_actor_id() {
    let valid = application();
    validate_application(&valid, "org_one").unwrap();
    assert!(validate_application(&valid, "org_two").is_err());
    for change in [
        (|a: &mut Application| a.actor_id = "principal:".into()) as fn(&mut Application),
        |a| a.actor_id = "01PRINCIPAL".into(),
        |a| a.actor_id = "principal:one/two".into(),
        |a| a.client_id = "client/one".into(),
        |a| a.name = " padded".into(),
        |a| a.permissions = vec!["status".into(), "status".into()],
        |a| a.created_at = "yesterday".into(),
    ] {
        let mut invalid = valid.clone();
        change(&mut invalid);
        assert!(validate_application(&invalid, "org_one").is_err());
    }
}

#[test]
fn requested_permissions_are_canonical_and_bounded() {
    assert_eq!(
        validate_create_permissions(&["status".into(), "create".into()]).unwrap(),
        ["create", "status"]
    );
    assert!(validate_create_permissions(&[]).unwrap().is_empty());
    for permissions in [
        vec!["status", "status"],
        vec!["members_manage"],
        vec!["bad permission"],
        vec!["a", "b", "c", "d", "e", "f"],
    ] {
        let permissions: Vec<String> = permissions.into_iter().map(str::to_owned).collect();
        assert_eq!(
            validate_create_permissions(&permissions).unwrap_err().body["type"],
            "m2m_application_permissions_invalid"
        );
    }
}

#[test]
fn each_write_derives_its_own_key_from_one_bounded_request_key() {
    validate_key(&"k".repeat(MAX_KEY)).unwrap();
    assert_eq!(
        validate_key(&"k".repeat(MAX_KEY + 1)).unwrap_err().body["type"],
        "idempotency_key_invalid"
    );
    let key = "k".repeat(MAX_KEY);
    for step in ["application", "secret", "revoke-127"] {
        let derived = step_key(&key, step);
        assert!(derived.len() <= 256 && derived.starts_with(&key));
    }
    assert_ne!(step_key("k", "application"), step_key("k", "secret"));
}

#[tokio::test]
async fn format_specimen_binding_and_organization_journals() {
    use crate::local_record::restore_file;
    use crate::operator_routing::{AUTH, specimen_profile};

    let home = tempfile::tempdir().unwrap();
    let input = crate::operator::InvocationConfig::at(Some(home.path().into()), None);
    let selection = crate::managed::auth::tests::specimen_selection();
    let binding = Binding {
        api: "https://control.example".into(),
        organization_id: Some(selection.account_id.clone()),
        cluster: None,
        control_auth: ControlAuth::HumanDevice,
    };
    let profile = specimen_profile(&input, &binding.api);
    let mut api = Api::new(binding.api.clone(), None).unwrap();
    api.selection = Some(selection);
    AUTH.scope(Some(profile), async {
        let operation = Operation::Send {
            email: "operator@example.test".into(),
            role: Some("reader".into()),
        };
        let invitation = resolve(&api, &operation).await.unwrap();
        let request = Request::Delete {
            selector: "client_one".into(),
        };
        let progress = Progress::Delete {
            client_id: "client_one".into(),
            actor_id: "principal:01PRINCIPAL".into(),
            name: "ci bot".into(),
        };
        let directory = {
            let mut journal = Journal::open(&input, &binding, &api).unwrap();
            journal
                ._organization
                .retain("invite-one", operation.clone(), invitation.clone())
                .unwrap();
            journal.save("remove-one", &request, &progress).unwrap();
            journal.directory.clone()
        };
        restore_file(
            &directory.join("requests.json"),
            "cli.organization",
            1,
            "Retain one invitation for a fake organization under the work profile",
            "Resume invite-one with the original path and body",
        );
        restore_file(
            &directory.join(RECORDS),
            "cli.m2m",
            1,
            "Record deletion progress for one fake application under the work profile",
            "Resume remove-one for client_one without retaining a secret",
        );
        let reopened = Journal::open(&input, &binding, &api).unwrap();
        let retained = reopened
            ._organization
            .retained("invite-one", &operation)
            .unwrap()
            .unwrap();
        assert_eq!(retained.path, invitation.path);
        assert_eq!(retained.body, invitation.body);
        assert!(matches!(reopened.retained("remove-one", &request).unwrap(),
            Some(Progress::Delete { client_id, .. }) if client_id == "client_one"));
    })
    .await;
}

#[test]
fn a_retained_request_records_progress_and_never_a_secret() {
    let request = Request::Rotate {
        profile: "ci".into(),
        revoke: vec!["sec_a".into()],
    };
    let progress = Progress::Rotate {
        client_id: "client_one".into(),
        token_endpoint: "https://auth.example/oauth2/token".into(),
        client_secret_file: "/run/ci-secret".into(),
        revoke: vec!["sec_a".into()],
        delivered: Some(Delivered::of("sec_new", &ClientSecret(SECRET.into()))),
    };
    assert!(progress.matches(&request));
    assert!(!progress.matches(&Request::Delete {
        selector: "ci".into()
    }));
    let record = serde_json::to_value(Record {
        version: 1,
        api: "https://api.example".into(),
        organization_id: "org_one".into(),
        principal_id: "principal_one".into(),
        owner_profile: "owner".into(),
        idempotency_key: "key".into(),
        request,
        progress,
    })
    .unwrap();
    assert_eq!(record["request"]["operation"], "rotate");
    assert_eq!(record["progress"]["state"], "rotate");
    assert_eq!(record["progress"]["delivered"]["secret_id"], "sec_new");
    // The binding identifies the value without holding it.
    assert!(!record.to_string().contains(SECRET), "{record}");
    let mut unknown = record.clone();
    unknown["progress"]["client_secret"] = json!(SECRET);
    assert!(serde_json::from_value::<Record>(unknown).is_err());
}

#[test]
fn page_paths_encode_the_cursor_as_one_query_value() {
    assert_eq!(page_path(ROOT, None), ROOT);
    assert_eq!(
        page_path(ROOT, Some("a/b+c")),
        "/v1/organization/m2m-applications?after=a%2Fb%2Bc"
    );
}

/// Regression (review of PR 1546): a same-key rotation retry proved and
/// revoked whatever the file held, so restoring the earlier client secret
/// after a failed proof got that secret revoked. The delivery now binds the
/// value it wrote, and only that value passes.
#[test]
fn a_delivery_binds_the_value_it_wrote_not_only_its_id() {
    let delivered = Delivered::of("sec_new", &ClientSecret(SECRET.into()));
    assert!(delivered.holds(&ClientSecret(SECRET.into())));
    assert!(!delivered.holds(&ClientSecret("the-restored-earlier-secret".into())));
    // Each delivery salts its own digest, so equal values do not correlate.
    let again = Delivered::of("sec_new", &ClientSecret(SECRET.into()));
    assert_ne!(delivered.digest, again.digest);
    assert!(again.holds(&ClientSecret(SECRET.into())));
}

/// Regression (review of PR 1546): a slash- or dot-terminated destination
/// passed validation and failed only at the rename, after the client secret
/// had been generated.
#[test]
fn a_destination_must_end_in_its_file_name() {
    let directory = tempfile::tempdir().unwrap();
    let base = directory.path().display().to_string();
    for path in [
        format!("{base}/secret/"),
        format!("{base}/secret/."),
        format!("{base}/."),
        format!("{base}/.."),
        format!("{base}/secret//"),
    ] {
        let failure = ClientSecretFile::new(Path::new(&path)).err().unwrap();
        assert_eq!(
            failure.body["type"], "m2m_application_secret_file_invalid",
            "{path}"
        );
    }
    let accepted = ClientSecretFile::new(&directory.path().join("secret")).unwrap();
    assert_eq!(accepted.path, directory.path().join("secret"));
}

/// Regression (review of PR 1546): a platform without owner-only files would
/// have written the client secret with whatever access its directory grants.
#[test]
fn a_platform_without_owner_only_files_refuses_to_write_a_secret() {
    let directory = tempfile::tempdir().unwrap();
    let failure = ClientSecretFile::new_on(&directory.path().join("secret"), false)
        .err()
        .unwrap();
    assert_eq!(
        failure.body["type"],
        "m2m_application_secret_file_unsupported"
    );
    assert!(!directory.path().join("secret").exists());
}

/// Regression (review of PR 1546): replacing a file another account owns
/// installed a new inode owned by the caller, so a rotation run by root locked
/// the workload out of its own secret. The replacement takes the replaced
/// file's owner and group, or refuses before any remote write.
#[cfg(unix)]
#[test]
fn a_replacement_keeps_the_owner_and_group_or_refuses() {
    use std::os::unix::fs::MetadataExt;
    let directory = tempfile::tempdir().unwrap();
    let file = ClientSecretFile::new(&directory.path().join("secret")).unwrap();
    // SAFETY: geteuid has no preconditions.
    let root = unsafe { libc::geteuid() } == 0;
    if root {
        let staged = file.stage_owned(Some((65534, 65534))).unwrap();
        let metadata = staged.as_file().metadata().unwrap();
        assert_eq!((metadata.uid(), metadata.gid()), (65534, 65534));
        assert_eq!(metadata.mode() & 0o777, 0o600);
    } else {
        let failure = file.stage_owned(Some((0, 0))).err().unwrap();
        assert_eq!(failure.body["type"], "m2m_application_secret_file_owner");
        assert!(failure.body["detail"].as_str().unwrap().contains("user 0"));
    }
    // A file the caller already owns needs no change, and the destination's
    // own owner is what staging adopts.
    std::fs::write(&file.path, "earlier").unwrap();
    let staged = file.stage().unwrap();
    let (destination, replacement) = (
        std::fs::metadata(&file.path).unwrap(),
        staged.as_file().metadata().unwrap(),
    );
    assert_eq!(
        (replacement.uid(), replacement.gid()),
        (destination.uid(), destination.gid())
    );
}

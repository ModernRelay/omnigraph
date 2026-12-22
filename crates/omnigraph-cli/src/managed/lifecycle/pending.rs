//! Bounded operator-home custody for exact lifecycle retry identities.
//! These records never authorize a service operation or select a destination.
use super::*;
use crate::local_record::Records;
use omnigraph_formats::cli;
use sha2::{Digest as _, Sha256};
use std::fs::File;
use std::path::PathBuf;

const PENDING: &str = "pending-lifecycle.json";
const ACCEPTED: &str = "accepted-lifecycle.json";
const MAX_ACCEPTED: usize = 128;
const MAX_RECORD_BYTES: u64 = 1024 * 1024;

fn owner_profile() -> Option<String> {
    crate::operator_routing::journal_owner()
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Pending {
    version: u32,
    api: String,
    path: String,
    request_digest: String,
    principal_id: String,
    account_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner_profile: Option<String>,
    pub(super) idempotency_key: String,
    #[serde(skip)]
    pub(super) fresh: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Accepted {
    request: Pending,
    identity: Identity,
}

impl Pending {
    fn valid(&self) -> bool {
        self.version == omnigraph_formats::cli::lifecycle::V1
            && canonical_origin(&self.api).is_ok()
            && organization_id(&self.account_id).is_ok()
            && !self.principal_id.is_empty()
            && self.principal_id.len() <= 1024
            && self.principal_id.chars().all(|c| !c.is_control())
            && self.request_digest.len() == 64
            && self.request_digest.bytes().all(|c| c.is_ascii_hexdigit())
            && !self.idempotency_key.is_empty()
            && self.idempotency_key.len() <= 256
            && self.idempotency_key.bytes().all(|c| c.is_ascii_graphic())
            && (self.path == "/v1/clusters"
                || self.path.starts_with("/v1/clusters/")
                    && (self.path.ends_with(":delete") || self.path.ends_with(":undo")))
    }
}

fn accepted_records(dir: &Path) -> Result<Vec<Accepted>> {
    let records = read::<Vec<Accepted>>(dir, ACCEPTED)?.unwrap_or_default();
    if records.len() > MAX_ACCEPTED
        || records.iter().any(|record| {
            !record.request.valid()
                || [
                    &record.identity.cluster_id,
                    &record.identity.incarnation,
                    &record.identity.operation_id,
                ]
                .into_iter()
                .any(|id| identifier(id).is_err())
                || !matches!(record.identity.kind.as_str(), "create" | "delete" | "undo")
        })
    {
        return Err(failure());
    }
    let mut keys = std::collections::HashSet::new();
    if records
        .iter()
        .any(|record| !keys.insert(&record.request.idempotency_key))
    {
        return Err(failure());
    }
    Ok(records)
}

fn failure() -> Failure {
    Failure::new(
        "lifecycle_record_failed",
        "could not safely persist or read the operator lifecycle recovery record",
        1,
    )
}

fn ensure_directory(path: &Path) -> Result<()> {
    crate::managed::custody::ensure_directory(path).map_err(|_| failure())
}

pub(super) fn directory(
    input: &crate::operator::InvocationConfig,
    binding: &Binding,
    explicit_key: Option<&str>,
) -> Result<PathBuf> {
    let cwd = std::env::current_dir().map_err(|_| failure())?;
    directory_at(input, binding, &cwd, explicit_key)
}

// Presence only. Never open an old record or follow a link to its contents.
fn evidence_exists(path: &Path) -> Result<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(_) => Err(failure()),
    }
}

fn directory_at(
    input: &crate::operator::InvocationConfig,
    binding: &Binding,
    cwd: &Path,
    explicit_key: Option<&str>,
) -> Result<PathBuf> {
    let home = input.directory().ok_or_else(|| {
        Failure::refused(
            "operator_home_required",
            "managed lifecycle custody requires OMNIGRAPH_HOME or a user home directory",
        )
    })?;
    let dir = account_directory(home, &binding.api, binding.organization()?)?;
    let local = cwd.join(".omnigraph");
    // A migration marker proves neither acceptance nor resolution. A pending
    // record can have been copied to a different home before it was retired.
    for name in [
        PENDING,
        "last-lifecycle.json",
        "pending-lifecycle.json.retired",
    ] {
        if evidence_exists(&local.join(name))? {
            return Err(Failure::refused(
                "legacy_lifecycle_custody",
                &format!(
                    "Preserve .omnigraph/{name} and the original operator home. Use the original CLI and principal to verify the final outcome by operation ID or original idempotency key. Only then move the record intact to a private archive outside the project. Do not resubmit an uncertain request."
                ),
            ));
        }
    }
    // Accepted history is not a pending operation. It still rules out a
    // silently generated key that could duplicate a prior submission.
    if explicit_key.is_none()
        && (evidence_exists(&local.join("last-lifecycle.json.retired"))?
            || evidence_exists(&dir.join("legacy-accepted.json"))?)
    {
        return Err(Failure::refused(
            "accepted_lifecycle_requires_key",
            "Retained lifecycle history exists. Check the original operation before submitting. Supply --idempotency-key explicitly, using the original key for a retry and a new key only for a distinct request.",
        ));
    }
    ensure_directory(&dir)?;
    Ok(dir)
}

fn account_directory(home: &Path, api: &str, organization: &str) -> Result<PathBuf> {
    let identity = serde_json::to_vec(&(api, organization)).map_err(|_| failure())?;
    Ok(home
        .join("lifecycle")
        .join(format!("{:x}", Sha256::digest(identity))))
}

fn read<T: serde::de::DeserializeOwned>(dir: &Path, name: &str) -> Result<Option<T>> {
    let (records, purpose) = match name {
        PENDING => (Records::One(&cli::lifecycle::FORMAT), "resume"),
        ACCEPTED => (Records::AcceptedRequests, "resume"),
        _ => return Err(failure()),
    };
    crate::managed::custody::read(dir, name, MAX_RECORD_BYTES, records, purpose)
        .map_err(|_| failure())
}

/// One local submission at a time. This is not a cluster or graph-writer fence.
pub(super) fn lock(dir: &Path) -> Result<File> {
    crate::managed::custody::lock(dir, "lifecycle.lock").map_err(|error| {
        if error.kind() == std::io::ErrorKind::WouldBlock {
            Failure::refused(
                "lifecycle_submission_busy",
                "another process is submitting for this account; retry after it returns",
            )
        } else {
            failure()
        }
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn prepare(
    dir: &Path,
    api: &str,
    path: &str,
    body: &Value,
    principal: &PrincipalIdentity,
    explicit: Option<&str>,
    stderr: &mut dyn Write,
) -> Result<Pending> {
    let request_digest = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(body).map_err(|_| failure())?)
    );
    let same_request = |existing: &Pending| {
        existing.version == omnigraph_formats::cli::lifecycle::V1
            && existing.api == api
            && existing.path == path
            && existing.request_digest == request_digest
            && existing.principal_id == principal.principal_id
            && existing.account_id == principal.account_id
    };
    let matches = |existing: &Pending| {
        same_request(existing)
            && (existing.owner_profile == owner_profile()
                || existing.owner_profile.is_none()
                    && explicit == Some(existing.idempotency_key.as_str()))
    };
    if let Some(existing) = read::<Pending>(dir, PENDING)? {
        if !matches(&existing) || explicit.is_some_and(|key| key != existing.idempotency_key) {
            return Err(Failure::refused(
                "pending_lifecycle_conflict",
                "another exact lifecycle request or principal is pending; recover it with the original principal before submitting a different request or key",
            ));
        }
        idempotency_key(Some(&existing.idempotency_key), stderr)?;
        return Ok(existing);
    }
    let accepted = accepted_records(dir)?;
    if accepted.len() > MAX_ACCEPTED {
        return Err(failure());
    }
    for record in &accepted {
        if record.request.api != api || record.request.account_id != principal.account_id {
            return Err(failure());
        }
        if same_request(&record.request) && explicit.is_none() {
            let mut error = Failure::refused(
                "accepted_lifecycle_requires_key",
                "this exact lifecycle request was already accepted; observe its operation or supply its original idempotency key explicitly",
            );
            error.body["accepted_operation"] =
                serde_json::to_value(&record.identity).map_err(|_| failure())?;
            error.body["idempotency_key"] = json!(record.request.idempotency_key);
            return Err(error);
        }
        if explicit.is_some_and(|key| key == record.request.idempotency_key) {
            if !matches(&record.request) {
                return Err(Failure::refused(
                    "pending_lifecycle_conflict",
                    "the idempotency key belongs to a different accepted request or principal",
                ));
            }
            idempotency_key(Some(&record.request.idempotency_key), stderr)?;
            save(dir, PENDING, &record.request)?;
            return Ok(record.request.clone());
        }
    }
    if accepted.len() == MAX_ACCEPTED {
        return Err(Failure::refused(
            "lifecycle_custody_full",
            "the bounded lifecycle recovery history is full; preserve and migrate the operator home before another submission",
        ));
    }
    let pending = Pending {
        version: omnigraph_formats::cli::lifecycle::V1,
        api: api.into(),
        path: path.into(),
        request_digest,
        principal_id: principal.principal_id.clone(),
        account_id: principal.account_id.clone(),
        owner_profile: owner_profile(),
        idempotency_key: idempotency_key(explicit, stderr)?,
        fresh: true,
    };
    save(dir, PENDING, &pending)?;
    Ok(pending)
}

fn save(dir: &Path, name: &str, value: &impl Serialize) -> Result<()> {
    let (records, purpose) = match name {
        PENDING => (Records::One(&cli::lifecycle::FORMAT), "submit"),
        ACCEPTED => (Records::AcceptedRequests, "record"),
        _ => return Err(failure()),
    };
    crate::managed::custody::save(dir, name, value, MAX_RECORD_BYTES, records, purpose)
        .map_err(|_| failure())
}

pub(super) fn record(dir: &Path, request: &Pending, identity: &Identity) -> Result<()> {
    let mut records = accepted_records(dir)?;
    if let Some(existing) = records
        .iter()
        .find(|record| record.request.idempotency_key == request.idempotency_key)
    {
        if existing.request.api != request.api
            || existing.request.path != request.path
            || existing.request.request_digest != request.request_digest
            || existing.request.principal_id != request.principal_id
            || existing.request.owner_profile != request.owner_profile
            || existing.request.account_id != request.account_id
            || existing.identity != *identity
        {
            return Err(failure());
        }
        return Ok(());
    }
    if records.len() >= MAX_ACCEPTED {
        return Err(failure());
    }
    records.push(Accepted {
        request: request.clone(),
        identity: identity.clone(),
    });
    save(dir, ACCEPTED, &records)
}

pub(super) fn clear(dir: &Path) -> Result<()> {
    std::fs::remove_file(dir.join(PENDING)).map_err(|_| failure())?;
    crate::sync_dir(dir).map_err(|_| failure())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn principal() -> PrincipalIdentity {
        PrincipalIdentity {
            principal_id: "principal-one".into(),
            account_id: "org_one".into(),
        }
    }
    fn identity() -> Identity {
        Identity {
            cluster_id: "cluster-one".into(),
            incarnation: "inc-one".into(),
            operation_id: "op-one".into(),
            kind: "create".into(),
        }
    }
    fn binding() -> Binding {
        Binding {
            api: "https://control.example".into(),
            organization_id: Some("org_one".into()),
            cluster: None,
            control_auth: ControlAuth::HumanDevice,
        }
    }
    #[test]
    fn format_specimen_lifecycle() {
        let dir = tempfile::tempdir().unwrap();
        let _lock = lock(dir.path()).unwrap();
        let submit = || {
            prepare(
                dir.path(),
                "https://control.example",
                "/v1/clusters",
                &json!({"name":"one"}),
                &principal(),
                Some("key-one"),
                &mut Vec::new(),
            )
        };
        assert!(submit().unwrap().fresh);
        crate::local_record::restore_file(
            &dir.path().join(PENDING),
            "cli.lifecycle",
            1,
            "Prepare a create request with key-one in an empty directory",
            "Resume the pending request under the same principal and key",
        );
        let resumed = submit().unwrap();
        assert!(!resumed.fresh);
        assert_eq!(resumed.idempotency_key, "key-one");
    }

    #[test]
    fn accepted_requests_reuse_exact_keys_and_never_regenerate_after_clearing_pending() {
        let dir = tempfile::tempdir().unwrap();
        let _lock = lock(dir.path()).unwrap();
        let body = json!({"name":"one"});
        let prepare_request = |key| {
            prepare(
                dir.path(),
                "https://control.example",
                "/v1/clusters",
                &body,
                &principal(),
                key,
                &mut Vec::new(),
            )
        };
        let first = prepare_request(Some("key-one")).unwrap();
        assert!(first.fresh);
        assert!(!prepare_request(None).unwrap().fresh);
        assert!(prepare_request(Some("different-key")).is_err());
        record(dir.path(), &first, &identity()).unwrap();
        clear(dir.path()).unwrap();
        let durable = std::fs::read(dir.path().join(ACCEPTED)).unwrap();
        for (pointer, invalid) in [
            ("/0/request/version", json!(99)),
            ("/0/request/request_digest", json!("malformed")),
            ("/0/request/api", json!("https://different.example")),
            ("/0/identity/operation_id", json!("../other")),
        ] {
            let mut corrupt: Value = serde_json::from_slice(&durable).unwrap();
            *corrupt.pointer_mut(pointer).unwrap() = invalid;
            std::fs::write(
                dir.path().join(ACCEPTED),
                serde_json::to_vec(&corrupt).unwrap(),
            )
            .unwrap();
            let error = prepare_request(Some("new-key")).err().unwrap();
            assert_eq!(error.body["type"], "lifecycle_record_failed", "{pointer}");
            assert!(!dir.path().join(PENDING).exists());
        }
        std::fs::write(dir.path().join(ACCEPTED), durable).unwrap();
        let refused = prepare_request(None).err().unwrap();
        assert_eq!(refused.body["type"], "accepted_lifecycle_requires_key");
        assert_eq!(refused.body["accepted_operation"]["operation_id"], "op-one");
        let retry = prepare_request(Some("key-one")).unwrap();
        assert_eq!(retry.idempotency_key, first.idempotency_key);
        assert!(!retry.fresh);
        record(dir.path(), &retry, &identity()).unwrap();
        assert_eq!(
            read::<Vec<Accepted>>(dir.path(), ACCEPTED)
                .unwrap()
                .unwrap()
                .len(),
            1
        );
    }
    #[test]
    fn accepted_history_capacity_refuses_without_evicting_recovery_evidence() {
        let dir = tempfile::tempdir().unwrap();
        let _lock = lock(dir.path()).unwrap();
        for i in 0..MAX_ACCEPTED {
            let pending = prepare(
                dir.path(),
                "https://control.example",
                "/v1/clusters",
                &json!({"name":i}),
                &principal(),
                Some(&format!("key-{i}")),
                &mut Vec::new(),
            )
            .unwrap();
            record(dir.path(), &pending, &identity()).unwrap();
            clear(dir.path()).unwrap();
        }
        let before = std::fs::read(dir.path().join(ACCEPTED)).unwrap();
        let error = prepare(
            dir.path(),
            "https://control.example",
            "/v1/clusters",
            &json!({"name":"new"}),
            &principal(),
            Some("new-key"),
            &mut Vec::new(),
        )
        .err()
        .unwrap();
        assert_eq!(error.body["type"], "lifecycle_custody_full");
        assert_eq!(std::fs::read(dir.path().join(ACCEPTED)).unwrap(), before);
        assert!(!dir.path().join(PENDING).exists());
    }
    #[test]
    fn historical_lifecycle_evidence_refuses_without_import_or_replay() {
        let home = tempfile::tempdir().unwrap();
        let source = tempfile::tempdir().unwrap();
        let input = crate::operator::InvocationConfig::at(Some(home.path().to_owned()), None);
        let original = source.path().join(".omnigraph");
        std::fs::create_dir(&original).unwrap();
        let marker = original.join("target-custody-migrated.json");
        std::fs::write(&marker, "unread marker").unwrap();
        for name in [
            PENDING,
            "last-lifecycle.json",
            "pending-lifecycle.json.retired",
        ] {
            let path = original.join(name);
            std::fs::write(&path, "foreign evidence").unwrap();
            for key in [None, Some("explicit")] {
                let error = directory_at(&input, &binding(), source.path(), key).unwrap_err();
                assert_eq!(error.body["type"], "legacy_lifecycle_custody");
                let detail = error.body["detail"].as_str().unwrap();
                assert!(detail.contains(name) && detail.contains("private archive"));
            }
            assert_eq!(std::fs::read_to_string(&path).unwrap(), "foreign evidence");
            assert!(!home.path().join("lifecycle").exists());
            std::fs::remove_file(path).unwrap();
        }
        let dir = directory_at(&input, &binding(), source.path(), None).unwrap();
        assert_eq!(std::fs::read_to_string(marker).unwrap(), "unread marker");
        for archive in [
            original.join("last-lifecycle.json.retired"),
            dir.join("legacy-accepted.json"),
        ] {
            std::fs::write(&archive, "unread history").unwrap();
            let error = directory_at(&input, &binding(), source.path(), None).unwrap_err();
            assert_eq!(error.body["type"], "accepted_lifecycle_requires_key");
            assert_eq!(
                directory_at(&input, &binding(), source.path(), Some("distinct")).unwrap(),
                dir
            );
            assert_eq!(std::fs::read_to_string(&archive).unwrap(), "unread history");
            assert!(!dir.join(PENDING).exists() && !dir.join(ACCEPTED).exists());
            std::fs::remove_file(archive).unwrap();
        }
    }
}

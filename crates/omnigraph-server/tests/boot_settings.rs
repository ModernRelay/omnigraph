//! Server settings loading and mode inference (single vs multi).
//! Moved verbatim from tests/server.rs in the modularization.

use omnigraph_cluster::test_support::applied_graph_path;
use omnigraph_server::api::{HTTP_API_CONTRACT, HTTP_API_CONTRACT_HEADER};
use std::fs;
use std::path::Path;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Method, Request, StatusCode};
use omnigraph::db::Omnigraph;
use omnigraph_server::{AppState, build_app};
use serde_json::Value;
use tower::ServiceExt;

mod support;
use support::*;

/// Serving takes both stamps and preserves the deployed state, even when a
/// later settings or graph-open check refuses.
fn assert_serving_stamp(root: &Path, previous: &[u8], lock_id: &str) -> Vec<u8> {
    let mut expected: Value = serde_json::from_slice(previous).unwrap();
    let previous_stamp = &expected["admission_stamp"];
    assert_ne!(previous_stamp["lock_id"], lock_id);
    let generation = previous_stamp["generation"].as_u64().unwrap() + 1;
    expected["admission_stamp"] = serde_json::json!({"lock_id": lock_id, "generation": generation});
    let bytes = fs::read(root.join("__cluster/state.json")).unwrap();
    assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap(), expected);
    let operations: Value =
        serde_json::from_slice(&fs::read(root.join("__cluster/operations.json")).unwrap()).unwrap();
    assert_eq!(operations["ledger_id"], expected["ledger_id"]);
    assert_eq!(operations["admission_stamp"], expected["admission_stamp"]);
    bytes
}

fn held_lock_id(root: &Path) -> String {
    let lock: Value =
        serde_json::from_slice(&fs::read(root.join("__cluster/lock.json")).unwrap()).unwrap();
    lock["lock_id"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn cluster_management_policy_can_boot_beside_legacy_catalog_rules() {
    let temp = tempfile::tempdir().unwrap();
    let source = omnigraph_server::PolicySource::Inline(
        "version: 1\ngroups:\n  operators: [operator]\nrules:\n  - id: inventory\n    allow:\n      actors: {group: operators}\n      actions: [graph_list]\n  - id: configuration\n    allow:\n      actors: {group: operators}\n      actions: [config_manage]\n".into(),
    );
    let state = omnigraph_server::open_multi_graph_state(
        Vec::new(),
        vec![("operator".into(), "static-token".into())],
        Some(&source),
        temp.path().join("cluster.yaml"),
        false,
    )
    .await
    .unwrap();
    let app = build_app(state);
    let (status, payload) = json_response(&app, get_request("/graphs", "static-token")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload, serde_json::json!({"graphs":[]}));
    let (status, _) = json_response(&app, get_request("/graphs/discovery", "static-token")).await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "new cluster policies do not reclassify static credentials"
    );
}

#[tokio::test]
async fn standalone_server_refuses_deployment_invariants() {
    use omnigraph_server::{PolicySource, workload::WorkloadController};
    let temp = tempfile::tempdir().unwrap();
    let yaml = "version: 1\ninvariants: [no_indirect_reads]\nrules: []\n";
    let path = temp.path().join("server.yaml");
    fs::write(&path, yaml).unwrap();
    for source in [PolicySource::Inline(yaml.into()), PolicySource::File(path)] {
        let error = omnigraph_server::open_multi_graph_state(
            Vec::new(),
            Vec::new(),
            Some(&source),
            temp.path().join("cluster.yaml"),
            false,
        )
        .await
        .err()
        .expect("standalone startup accepted unenforced constraints");
        assert!(error.to_string().contains("invariants"), "{error}");
    }
    // Discovering a cluster for locking cannot turn a caller-supplied
    // override into the policy that cluster actually applies.
    fs::write(temp.path().join("cluster.yaml"), "version: 1\ngraphs: {}\n").unwrap();
    support::apply_cluster_fixture(temp.path()).await;
    let error = omnigraph_server::open_multi_graph_state(
        Vec::new(),
        Vec::new(),
        Some(&PolicySource::Inline(yaml.into())),
        temp.path().to_owned(),
        false,
    )
    .await
    .err()
    .expect("unapplied cluster override accepted");
    assert!(error.to_string().contains("invariants"), "{error}");
    assert!(!temp.path().join("__cluster/lock.json").exists());
    let policy = omnigraph_policy::PolicyEngine::load_cluster_from_source(yaml).unwrap();
    let error = AppState::new_multi(
        Vec::new(),
        Vec::new(),
        Some(policy),
        WorkloadController::from_env(),
        None,
    )
    .err()
    .expect("embedded state accepted unenforced constraints");
    assert!(error.to_string().contains("invariants"), "{error}");
}

/// Deployment routes refuse with the error body: a server that resolves no
/// actor refuses before anything else, and a body that does not decode keeps
/// its own status and code once authorization admits the caller.
#[tokio::test]
async fn deployment_routes_refuse_with_the_error_body() {
    let temp = tempfile::tempdir().unwrap();
    let request = |method: Method,
                   path: &str,
                   token: Option<&str>,
                   content_type: &str,
                   body: &'static str| {
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .header("content-type", content_type);
        if let Some(token) = token {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        request.body(Body::from(body)).unwrap()
    };
    let open = build_app(
        omnigraph_server::open_multi_graph_state(
            Vec::new(),
            Vec::new(),
            None,
            temp.path().join("open.yaml"),
            false,
        )
        .await
        .unwrap(),
    );
    for (method, path) in [
        (Method::GET, "/cluster/deployments"),
        (Method::GET, "/cluster/deployments/some-id"),
        (Method::POST, "/cluster/plan"),
        (Method::POST, "/cluster/deployments"),
    ] {
        let (status, body) = json_response(
            &open,
            request(method.clone(), path, None, "application/json", "{}"),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}: {body}");
        assert_eq!(body["code"], "forbidden", "{method} {path}: {body}");
        assert_eq!(
            body["disposition"],
            serde_json::json!({"effects": "none", "action": "refresh"}),
            "{method} {path}"
        );
    }

    let source = omnigraph_server::PolicySource::Inline(
        "version: 1\ngroups:\n  operators: [operator]\nrules:\n  - id: configuration\n    allow:\n      actors: {group: operators}\n      actions: [config_manage]\n".into(),
    );
    let managed = build_app(
        omnigraph_server::open_multi_graph_state(
            Vec::new(),
            vec![("operator".into(), "static-token".into())],
            Some(&source),
            temp.path().join("cluster.yaml"),
            false,
        )
        .await
        .unwrap(),
    );
    let signed = data_tokens::DataTokens::new();
    let unconfigured = build_app(
        omnigraph_server::open_multi_graph_state(
            Vec::new(),
            vec![("operator".into(), "static-token".into())],
            None,
            temp.path().join("no-policy.yaml"),
            false,
        )
        .await
        .unwrap()
        .with_data_token_trust(signed.trust.clone()),
    );
    for path in ["/cluster/plan", "/cluster/deployments"] {
        // An authenticated caller still needs an applied cluster grant,
        // even before a malformed request gets its own error.
        for token in ["static-token", &signed.identity_token()] {
            let (code, body) = json_response(
                &unconfigured,
                request(Method::POST, path, Some(token), "application/json", "{"),
            )
            .await;
            assert_forbidden(code, body, path);
        }
        for (content_type, body, status, code) in [
            (
                "text/plain",
                "{}",
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "unsupported_media_type",
            ),
            (
                "application/json",
                "{",
                StatusCode::BAD_REQUEST,
                "bad_request",
            ),
        ] {
            let (answered, refusal) = json_response(
                &managed,
                request(Method::POST, path, Some("static-token"), content_type, body),
            )
            .await;
            assert_eq!(answered, status, "{path} {content_type}: {refusal}");
            assert_eq!(refusal["code"], code, "{path} {content_type}: {refusal}");
            assert_eq!(
                refusal["disposition"],
                serde_json::json!({"effects": "none", "action": "fix"}),
                "{path} {content_type}"
            );
        }
    }
}

#[tokio::test]
async fn settings_capture_holds_admission_across_drop_and_refuses_another_server() {
    let temp = converged_cluster_dir("").await;
    let state_before = fs::read(temp.path().join("__cluster/state.json")).unwrap();
    let settings = cluster_settings(temp.path()).await.unwrap();
    let owner = settings.cluster_admission.as_ref().unwrap();
    let lock_id = owner.lock_id().to_string();
    let admitted = assert_serving_stamp(temp.path(), &state_before, &lock_id);
    assert_eq!(
        owner.canonical_root(),
        format!(
            "file://{}",
            fs::canonicalize(temp.path()).unwrap().display()
        )
    );
    let blocked = cluster_settings(temp.path()).await.unwrap_err();
    assert!(blocked.to_string().contains("state_lock_held"), "{blocked}");
    drop(settings);
    assert_eq!(held_lock_id(temp.path()), lock_id);
    let graph = applied_graph_path(temp.path(), "knowledge");
    let blocked = AppState::open_with_bearer_tokens(graph.to_string_lossy(), Vec::new()).await;
    assert!(
        blocked
            .err()
            .unwrap()
            .to_string()
            .contains("state_lock_held")
    );
    assert_eq!(
        fs::read(temp.path().join("__cluster/state.json")).unwrap(),
        admitted
    );
}

#[tokio::test]
async fn direct_server_open_keeps_the_lock_after_all_router_clones_drop() {
    let temp = converged_cluster_dir("").await;
    let graph = applied_graph_path(temp.path(), "knowledge");
    let observe = || async {
        let db = Omnigraph::open_read_only(graph.to_str().unwrap())
            .await
            .unwrap();
        let snapshot = db
            .snapshot_of(omnigraph::db::ReadTarget::branch("main"))
            .await
            .unwrap();
        (
            snapshot.graph_manifest_version(),
            db.list_commits(None).await.unwrap(),
        )
    };
    let (version, history) = observe().await;
    let state = AppState::open_with_bearer_tokens(graph.to_string_lossy(), Vec::new())
        .await
        .unwrap();
    let (claimed, after) = observe().await;
    assert_eq!(claimed, version + 1);
    assert_eq!(after, history);
    let app = build_app(state.clone());
    drop(state);
    let blocked = cluster_settings(temp.path()).await.unwrap_err();
    assert!(blocked.to_string().contains("state_lock_held"), "{blocked}");
    drop(app);
    assert!(temp.path().join("__cluster/lock.json").exists());
}

#[tokio::test]
async fn newer_main_claim_stops_the_whole_admission_during_startup_issue_1528() {
    use omnigraph_server::ServerConfigMode;
    let temp = converged_cluster_dir("  healthy:\n    schema: ./people.pg\n").await;
    let mut settings = cluster_settings(temp.path()).await.unwrap();
    let owner = settings.cluster_admission.take().unwrap();
    let next_generation = owner.writer_generation() + 1;
    owner.release_after_settlement().await.unwrap();
    let graph = applied_graph_path(temp.path(), "knowledge");
    // Model a delayed startup seeing the claim of an already admitted successor.
    let successor = Omnigraph::open(graph.to_str().unwrap())
        .await
        .unwrap()
        .with_writer_admission(next_generation + 1);
    successor.claim_branch_writer("main").await.unwrap();
    let ServerConfigMode::Multi {
        graphs,
        server_policy,
        config_path,
        ..
    } = settings.mode;
    let error = omnigraph_server::open_multi_graph_state(
        graphs,
        Vec::new(),
        server_policy.as_ref(),
        config_path,
        false,
    )
    .await
    .err()
    .expect("a superseded admission cannot keep serving its healthy peer");
    let cause = error.downcast_ref::<omnigraph::error::OmniError>().unwrap();
    assert!(cause.is_writer_admission_superseded(), "{cause}");
}

#[tokio::test]
async fn startup_blocks_only_graphs_with_unavailable_or_changed_accepted_contracts() {
    use omnigraph_server::{GraphId, GraphKey, RegistryLookup, ServerConfigMode};

    for fault in ["missing", "replacement", "source_change"] {
        let temp = converged_cluster_dir("  healthy:\n    schema: ./people.pg\n").await;
        let root = format!("file://{}", temp.path().display());
        let caller = omnigraph_cluster::DeploymentCaller::storage_owner(None);
        // Model a storage holder outside supported admission. Only knowledge
        // is damaged; the achieved healthy graph must remain serviceable.
        let graph = applied_graph_path(temp.path(), "knowledge");
        let db = Omnigraph::open(graph.to_str().unwrap()).await.unwrap();
        let original = db.schema_contract_digest();
        if fault == "source_change" {
            db.apply_schema_as("node Person {\n  name: String @key\n  age: I32?\n}\n", None)
                .await
                .unwrap();
        }
        drop(db);
        if fault != "source_change" {
            fs::remove_dir_all(&graph).unwrap();
        }
        if fault == "replacement" {
            let source = fs::read_to_string(temp.path().join("people.pg")).unwrap();
            let replacement = Omnigraph::init(graph.to_str().unwrap(), &source)
                .await
                .unwrap();
            let replaced = replacement.schema_contract_digest();
            assert_eq!(replaced.source_hash, original.source_hash);
            assert_ne!(
                replaced.schema_identity_domain,
                original.schema_identity_domain
            );
        }
        let ledger = fs::read(temp.path().join("__cluster/state.json")).unwrap();
        let mut settings = cluster_settings(temp.path()).await.unwrap();
        // Metadata-only settings capture has opened no engine. Explicitly
        // release that test owner so the public startup helper acquires its own.
        let admission = settings.cluster_admission.take().unwrap();
        let ledger = assert_serving_stamp(temp.path(), &ledger, admission.lock_id());
        admission.release_after_settlement().await.unwrap();
        let ServerConfigMode::Multi {
            graphs,
            config_path,
            server_policy,
            ..
        } = settings.mode;
        let state = omnigraph_server::open_multi_graph_state(
            graphs.clone(),
            Vec::new(),
            server_policy.as_ref(),
            config_path.clone(),
            false,
        )
        .await
        .unwrap();
        assert!(
            matches!(
                state
                    .routing()
                    .registry
                    .get(&GraphKey::cluster(GraphId::try_from("healthy").unwrap())),
                RegistryLookup::Ready(_)
            ),
            "{fault}"
        );
        assert!(
            matches!(
                state
                    .routing()
                    .registry
                    .get(&GraphKey::cluster(GraphId::try_from("knowledge").unwrap())),
                RegistryLookup::Blocked(_)
            ),
            "{fault}"
        );
        let app = build_app(state);
        let (status, readiness) = json_response(&app, get_request("/readyz", "")).await;
        assert_eq!(status, StatusCode::OK, "{fault}: {readiness}");
        assert_eq!(readiness["status"], "degraded");
        assert_eq!(readiness["ready_graph_count"], 1);
        assert_eq!(readiness["blocked_graph_count"], 1);
        for (id, expected) in [
            ("healthy", StatusCode::OK),
            ("knowledge", StatusCode::SERVICE_UNAVAILABLE),
        ] {
            let (status, _) =
                json_response(&app, get_request(&format!("/graphs/{id}/snapshot"), "")).await;
            assert_eq!(status, expected, "{fault}: {id}");
        }
        drop(app);
        let status = omnigraph_cluster::deployment_status(&root, None, &caller)
            .await
            .unwrap();
        let lock_id = status.lock_id.as_deref().unwrap();
        let ledger = assert_serving_stamp(temp.path(), &ledger, lock_id);
        omnigraph_cluster::force_unlock_storage_root(&root, lock_id)
            .await
            .unwrap();

        let error = omnigraph_server::open_multi_graph_state(
            graphs,
            Vec::new(),
            server_policy.as_ref(),
            config_path,
            true,
        )
        .await
        .err()
        .expect("strict startup must refuse the blocked graph");
        assert!(
            error.to_string().contains("strict multi-graph startup"),
            "{fault}: {error}"
        );
        let status = omnigraph_cluster::deployment_status(&root, None, &caller)
            .await
            .unwrap();
        let lock_id = status.lock_id.as_deref().unwrap();
        let ledger = assert_serving_stamp(temp.path(), &ledger, lock_id);
        omnigraph_cluster::force_unlock_storage_root(&root, lock_id)
            .await
            .unwrap();
        let healthy = applied_graph_path(temp.path(), "healthy");
        let direct = AppState::open_with_bearer_tokens(healthy.to_string_lossy(), Vec::new())
            .await
            .unwrap();
        drop(direct);
        assert_serving_stamp(temp.path(), &ledger, &held_lock_id(temp.path()));
    }
}

/// External consumers may construct and exhaustively destructure the legacy
/// public settings and identity records without opting into managed trust.
#[test]
fn legacy_public_struct_literals_and_destructuring_compile() {
    use omnigraph_cluster::ServingSnapshot;
    use omnigraph_server::{
        AuthSource, BootWitness, DEFAULT_SHUTDOWN_GRACE, ResolvedActor, Scope, ServerConfig,
        ServerConfigMode,
    };

    let ServerConfig {
        mode,
        bind,
        allow_unauthenticated,
        allow_reads_without_policy,
        require_all_graphs,
        witness,
        shutdown_grace,
        cluster_admission,
    } = ServerConfig {
        mode: ServerConfigMode::Multi {
            graphs: vec![],
            config_path: "cluster".into(),
            server_policy: None,
            catalogue_policy: None,
        },
        bind: "127.0.0.1:0".into(),
        allow_unauthenticated: true,
        allow_reads_without_policy: false,
        require_all_graphs: false,
        witness: BootWitness::default(),
        shutdown_grace: DEFAULT_SHUTDOWN_GRACE,
        cluster_admission: None,
    };
    assert!(matches!(mode, ServerConfigMode::Multi { .. }));
    assert_eq!(bind, "127.0.0.1:0");
    assert!(allow_unauthenticated && !allow_reads_without_policy && !require_all_graphs);
    assert!(witness.booted_serving_digest.is_none() && witness.state_cas.is_none());
    assert_eq!(witness.state_revision, 0);
    assert_eq!(shutdown_grace, DEFAULT_SHUTDOWN_GRACE);
    assert!(cluster_admission.is_none());

    let ServingSnapshot {
        graphs,
        queries,
        policies,
        diagnostics,
        config_digest,
        state_revision,
        state_cas,
        applied_graphs,
        quarantined_graphs,
    } = ServingSnapshot {
        graphs: vec![],
        queries: vec![],
        policies: vec![],
        diagnostics: vec![],
        config_digest: None,
        state_revision: 0,
        state_cas: None,
        applied_graphs: vec![],
        quarantined_graphs: vec![],
    };
    assert!(graphs.is_empty() && queries.is_empty() && policies.is_empty());
    assert!(diagnostics.is_empty() && config_digest.is_none() && state_cas.is_none());
    assert_eq!(state_revision, 0);
    assert!(applied_graphs.is_empty() && quarantined_graphs.is_empty());

    let ResolvedActor {
        actor_id,
        tenant_id,
        scopes,
        source,
    } = ResolvedActor {
        actor_id: "legacy-actor".into(),
        tenant_id: None,
        scopes: vec![Scope::Full],
        source: AuthSource::Static,
    };
    assert_eq!(&*actor_id, "legacy-actor");
    assert!(tenant_id.is_none());
    assert_eq!(scopes, vec![Scope::Full]);
    assert_eq!(source, AuthSource::Static);
}

#[tokio::test]
async fn data_trust_root_mismatch_refuses_before_recovery_open() {
    let tokens = data_tokens::DataTokens::new();
    let temp = converged_cluster_dir("").await;
    let graph = applied_graph_path(temp.path(), "knowledge");
    let recovery = graph.join("__recovery");
    fs::create_dir_all(&recovery).unwrap();
    fs::write(recovery.join("unresolved.json"), "malformed sidecar").unwrap();
    assert!(matches!(
        Omnigraph::open(graph.to_str().unwrap()).await,
        Err(omnigraph::error::OmniError::RecoveryRequired { .. })
    ));
    let trust_path = temp.path().join("trust.json");
    fs::write(&trust_path, serde_json::to_vec(&tokens.document).unwrap()).unwrap();
    let ledger = fs::read(temp.path().join("__cluster/state.json")).unwrap();
    let result = omnigraph_server::load_server_settings_with_data_token_trust(
        Some(&temp.path().to_path_buf()),
        Some("127.0.0.1:0".into()),
        true,
        true,
        &trust_path,
    )
    .await;
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("serving-root binding")
    );
    // The settings check runs after the transfer but before engine open.
    assert!(!temp.path().join("__cluster/lock.json").exists());
    let operations: Value =
        serde_json::from_slice(&fs::read(temp.path().join("__cluster/operations.json")).unwrap())
            .unwrap();
    let lock_id = operations["admission_stamp"]["lock_id"].as_str().unwrap();
    assert_serving_stamp(temp.path(), &ledger, lock_id);
    assert_eq!(
        fs::read(recovery.join("unresolved.json")).unwrap(),
        b"malformed sidecar"
    );
}

#[tokio::test]
async fn oidc_root_mismatch_refuses_even_beside_valid_native_trust_before_recovery() {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    use rsa::{RsaPrivateKey, pkcs8::DecodePrivateKey as _, traits::PublicKeyParts as _};
    use serde_json::json;

    let temp = converged_cluster_dir("").await;
    let graph = applied_graph_path(temp.path(), "knowledge");
    let recovery = graph.join("__recovery");
    fs::create_dir_all(&recovery).unwrap();
    fs::write(recovery.join("unresolved.json"), "malformed sidecar").unwrap();
    assert!(matches!(
        Omnigraph::open(graph.to_str().unwrap()).await,
        Err(omnigraph::error::OmniError::RecoveryRequired { .. })
    ));
    let root = format!(
        "file://{}",
        fs::canonicalize(temp.path()).unwrap().display()
    );
    let mut native = data_tokens::DataTokens::new();
    native.document["canonical_root"] = json!(root);
    let native_path = temp.path().join("native-trust.json");
    fs::write(&native_path, serde_json::to_vec(&native.document).unwrap()).unwrap();

    let key = RsaPrivateKey::from_pkcs8_pem(include_str!("fixtures/oidc-test-key.pem")).unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let oidc = json!({"version":1,"revision":1,"generated_at":now,"expires_at":now+300,
        "issuer":"https://identity.example","audience":"https://data.example/clusters/A",
        "organization_id":"org_example","account_id":"account_1","cluster_id":"A",
        "cluster_incarnation":"one","canonical_root":"s3://wrong/root",
        "keys":[{"kid":"one","kty":"RSA","alg":"RS256","use":"sig",
            "n":URL_SAFE_NO_PAD.encode(key.n().to_bytes_be()),"e":URL_SAFE_NO_PAD.encode(key.e().to_bytes_be())}],
        "principals":[]});
    let oidc_path = temp.path().join("oidc-trust.json");
    fs::write(&oidc_path, serde_json::to_vec(&oidc).unwrap()).unwrap();
    let refused = omnigraph_server::load_server_settings_with_identity_trust(
        Some(&temp.path().to_path_buf()),
        Some("127.0.0.1:0".into()),
        true,
        true,
        Some(&native_path),
        Some(&oidc_path),
    )
    .await
    .unwrap_err();
    assert!(
        refused
            .to_string()
            .contains("OIDC identity snapshot or serving-root binding")
    );
}

#[tokio::test]
async fn managed_settings_bind_the_applied_store_not_the_config_directory() {
    use sha2::{Digest, Sha256};

    let mut tokens = data_tokens::DataTokens::new();
    let store = converged_cluster_dir("").await;
    let config = tempfile::tempdir().unwrap();
    let canonical_root = format!(
        "file://{}",
        fs::canonicalize(store.path()).unwrap().display()
    );
    fs::write(
        config.path().join("cluster.yaml"),
        format!("version: 1\nstorage: {canonical_root}\n"),
    )
    .unwrap();
    let config_path = config.path().to_path_buf();
    let trust_path = config.path().join("trust.json");
    tokens.document["canonical_root"] = serde_json::json!(format!(
        "file://{}",
        fs::canonicalize(config.path()).unwrap().display()
    ));
    fs::write(&trust_path, serde_json::to_vec(&tokens.document).unwrap()).unwrap();
    assert!(
        omnigraph_server::load_server_settings_with_data_token_trust(
            Some(&config_path),
            None,
            true,
            false,
            &trust_path,
        )
        .await
        .unwrap_err()
        .to_string()
        .contains("serving-root binding")
    );

    let check_witness = |config: &omnigraph_server::ServerConfig, previous: &[u8]| {
        let owner = config.cluster_admission.as_ref().unwrap();
        let ledger = assert_serving_stamp(store.path(), previous, owner.lock_id());
        let state: Value = serde_json::from_slice(&ledger).unwrap();
        assert_eq!(
            config.witness.state_revision,
            state["state_revision"].as_u64().unwrap()
        );
        let expected_cas = format!("sha256:{:x}", Sha256::digest(&ledger));
        assert_eq!(
            config.witness.state_cas.as_deref(),
            Some(expected_cas.as_str())
        );
        ledger
    };
    let ledger = fs::read(store.path().join("__cluster/state.json")).unwrap();
    tokens.document["canonical_root"] = serde_json::json!(canonical_root);
    fs::write(&trust_path, serde_json::to_vec(&tokens.document).unwrap()).unwrap();
    let managed = omnigraph_server::load_server_settings_with_data_token_trust(
        Some(&config_path),
        None,
        true,
        false,
        &trust_path,
    )
    .await
    .unwrap()
    .with_shutdown_grace(std::time::Duration::from_secs(7));
    let ledger = check_witness(managed.config(), &ledger);
    assert_eq!(managed.canonical_root(), canonical_root);
    assert_eq!(
        managed.config().shutdown_grace,
        std::time::Duration::from_secs(7)
    );
    let omnigraph_server::ServerConfigMode::Multi { graphs, .. } = &managed.config().mode;
    assert_eq!(graphs.len(), 1);
    assert_eq!(graphs[0].graph_id, "knowledge");
    assert_eq!(
        graphs[0].uri,
        applied_graph_path(store.path(), "knowledge")
            .to_str()
            .unwrap()
    );
    let admission = managed.config().cluster_admission.clone().unwrap();
    drop(managed);
    admission.release_after_settlement().await.unwrap();
    let mut legacy = cluster_settings(&config_path).await.unwrap();
    let ledger = check_witness(&legacy, &ledger);
    legacy
        .cluster_admission
        .take()
        .unwrap()
        .release_after_settlement()
        .await
        .unwrap();

    let direct = omnigraph_server::load_server_settings_with_data_token_trust(
        Some(&std::path::PathBuf::from(&canonical_root)),
        None,
        true,
        false,
        &trust_path,
    )
    .await
    .unwrap();
    assert_eq!(direct.canonical_root(), canonical_root);
    check_witness(direct.config(), &ledger);
    assert!(!config.path().join("__cluster").exists());
}

#[tokio::test]
async fn applied_empty_cluster_still_requires_exact_data_trust_root() {
    let temp = tempfile::tempdir().unwrap();
    fs::write(temp.path().join("cluster.yaml"), "version: 1\ngraphs: {}\n").unwrap();
    support::apply_cluster_fixture(temp.path()).await;
    let mut tokens = data_tokens::DataTokens::new();
    let trust = temp.path().join("trust.json");
    fs::write(&trust, serde_json::to_vec(&tokens.document).unwrap()).unwrap();
    let source = temp.path().to_path_buf();
    assert!(
        omnigraph_server::load_server_settings_with_data_token_trust(
            Some(&source),
            None,
            false,
            true,
            &trust,
        )
        .await
        .unwrap_err()
        .to_string()
        .contains("serving-root binding")
    );
    let root = format!(
        "file://{}",
        fs::canonicalize(temp.path()).unwrap().display()
    );
    tokens.document["canonical_root"] = serde_json::json!(root);
    fs::write(&trust, serde_json::to_vec(&tokens.document).unwrap()).unwrap();
    let settings = omnigraph_server::load_server_settings_with_data_token_trust(
        Some(&source),
        None,
        false,
        true,
        &trust,
    )
    .await
    .unwrap();
    assert_eq!(settings.canonical_root(), root);
    assert!(settings.config().require_all_graphs);
    assert!(!settings.config().allow_unauthenticated);
    assert_eq!(
        settings.config().witness.booted_serving_digest,
        Some(
            omnigraph_cluster::capture_deployment(temp.path())
                .unwrap()
                .config_digest()
                .to_owned()
        )
    );
    let omnigraph_server::ServerConfigMode::Multi { graphs, .. } = &settings.config().mode;
    assert!(graphs.is_empty());
    assert!(!temp.path().join("graphs").exists());
}

mod multi_graph_startup {
    use super::*;
    use omnigraph::storage::normalize_root_uri;
    use omnigraph_server::{GraphHandle, GraphId, GraphKey, GraphRegistry, InsertError};
    use std::sync::Arc;

    async fn build_multi_mode_state(
        graph_ids: &[&str],
        blocked_ids: &[&str],
        policy: Option<omnigraph_policy::PolicyEngine>,
    ) -> (Vec<tempfile::TempDir>, AppState) {
        let mut dirs = Vec::with_capacity(graph_ids.len());
        let mut handles = Vec::with_capacity(graph_ids.len());
        for id in graph_ids {
            let dir = tempfile::tempdir().unwrap();
            let graph_uri = dir.path().join(id).to_str().unwrap().to_string();
            let schema = fs::read_to_string(fixture("test.pg")).unwrap();
            let engine = Omnigraph::init(&graph_uri, &schema).await.unwrap();
            handles.push(Arc::new(GraphHandle {
                key: GraphKey::cluster(GraphId::try_from(*id).unwrap()),
                uri: graph_uri,
                engine: Arc::new(engine),
                policy: None,
                queries: None,
            }));
            dirs.push(dir);
        }
        let workload = omnigraph_server::workload::WorkloadController::from_env();
        let mut entries: Vec<_> = handles
            .into_iter()
            .map(omnigraph_server::registry::GraphEntry::ready)
            .collect();
        for id in blocked_ids {
            let dir = tempfile::tempdir().unwrap();
            entries.push(omnigraph_server::registry::GraphEntry::Blocked(Arc::new(
                omnigraph_server::registry::BlockedGraph {
                    key: GraphKey::cluster(GraphId::try_from(*id).unwrap()),
                    uri: dir.path().join(id).to_string_lossy().into_owned(),
                    policy: None,
                    failure: omnigraph_server::api::GraphStartupFailure::OpenFailed,
                },
            )));
            dirs.push(dir);
        }
        let state =
            AppState::new_multi_entries(entries, Vec::new(), policy, workload, None).unwrap();
        (dirs, state)
    }

    async fn build_multi_mode_app(graph_ids: &[&str]) -> (Vec<tempfile::TempDir>, Router) {
        let (dirs, state) = build_multi_mode_state(graph_ids, &[], None).await;
        (dirs, build_app(state))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn identity_registry_lists_policy_authorized_ready_and_blocked_graphs() {
        let tokens = data_tokens::DataTokens::new();
        let policy = omnigraph_policy::PolicyEngine::load_server_from_source(&format!(
            "version: 1\ngroups:\n  viewers: [\"{}\"]\nrules:\n  - id: list\n    allow:\n      actors: {{group: viewers}}\n      actions: [graph_list]\n",tokens.actor
        )).unwrap();
        let (_dirs, state) = build_multi_mode_state(
            &["alpha", "beta"],
            &["ghost-allowed", "ghost-hidden"],
            Some(policy),
        )
        .await;
        let state = state.with_data_token_trust(tokens.trust.clone());
        let app = build_app(state);
        let token = tokens.identity_token();
        let (status, body) = json_response(&app, get_request("/graphs", &token)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["graphs"].as_array().unwrap().len(), 4);
        assert_eq!(body["graphs"][0]["graph_id"], "alpha");
        assert_eq!(body["graphs"][0]["state"], "ready");
        assert_eq!(body["graphs"][2]["graph_id"], "ghost-allowed");
        assert_eq!(body["graphs"][2]["state"], "blocked");
        assert!(body.get("quarantined").is_none());
        // Listing permission reveals availability but grants no data access.
        let (status, _) = json_response(&app, get_request("/graphs/alpha/snapshot", &token)).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        // Discovery names a blocked graph to every admitted identity, so one
        // without the listing permission is told it is unavailable too. Only
        // an unregistered graph is not found.
        let unlisted = tokens.identity_token_for("unlisted");
        for id in ["ghost-allowed", "ghost-hidden"] {
            for credential in [&token, &unlisted] {
                let (status, _) = json_response(
                    &app,
                    get_request(&format!("/graphs/{id}/snapshot"), credential),
                )
                .await;
                assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            }
        }
        let (status, _) =
            json_response(&app, get_request("/graphs/absent/snapshot", &unlisted)).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let retired = tokens.token(serde_json::json!([{"graph_id":"alpha","actions":["read"]}]));
        let (status, _) = json_response(&app, get_request("/graphs", &retired)).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    /// Cluster route `/graphs/{graph_id}/snapshot` resolves to the right
    /// engine. Two graphs side by side; assert each responds to its own
    /// id and does NOT respond to the other's URL.
    #[tokio::test(flavor = "multi_thread")]
    async fn cluster_routes_dispatch_per_graph_handle() {
        let (_dirs, app) = build_multi_mode_app(&["alpha", "beta"]).await;
        for id in ["alpha", "beta"] {
            let resp = app
                .clone()
                .oneshot(
                    Request::builder()
                        .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                        .method(Method::GET)
                        .uri(format!("/graphs/{id}/snapshot?branch=main"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::OK,
                "graph '{id}' must respond OK on its cluster snapshot route"
            );
        }
    }

    /// Unknown graph id under the cluster prefix yields 404 (not 500,
    /// not 410 — `Gone` is reserved for the future DELETE flow).
    #[tokio::test(flavor = "multi_thread")]
    async fn cluster_route_for_unknown_graph_returns_404() {
        let (_dirs, app) = build_multi_mode_app(&["alpha"]).await;
        let resp = app
            .oneshot(
                Request::builder()
                    .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                    .method(Method::GET)
                    .uri("/graphs/nonexistent/snapshot?branch=main")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    /// Coverage net for cluster-route regressions across every
    /// protected handler — not just the few that have inner path
    /// params. Bug-1 surfaced because only `/snapshot` was being
    /// exercised in cluster mode, leaving the other six protected
    /// routes implicitly untested. This sweep hits each one and
    /// asserts the response shows the handler was reached: no 404
    /// (router didn't match), no 500 with "Wrong number of path
    /// arguments" (path extractor broke), no 500 with "missing
    /// extension" (routing middleware didn't inject the handle).
    ///
    /// Status codes are negative assertions because each handler's
    /// happy-path inputs differ — what matters is "the request
    /// reached the handler," not "the handler returned 200." The
    /// individual handlers' logic is already tested in single mode.
    #[tokio::test(flavor = "multi_thread")]
    async fn all_protected_cluster_routes_resolve_to_their_handler() {
        let (_dirs, app) = build_multi_mode_app(&["alpha"]).await;

        // (method, path, body) — one minimal request per protected
        // cluster route. Bodies are valid enough that the router and
        // extractors succeed; whether the engine ultimately returns
        // 200 or 4xx is per-handler and not what this test pins.
        let cases: &[(Method, &str, Option<&str>)] = &[
            (Method::GET, "/graphs/alpha/snapshot?branch=main", None),
            (Method::GET, "/graphs/alpha/schema", None),
            (Method::GET, "/graphs/alpha/branches", None),
            (Method::GET, "/graphs/alpha/commits", None),
            (
                Method::POST,
                "/graphs/alpha/query",
                Some(r#"{"query":"query q() { return {} }"}"#),
            ),
            (
                Method::POST,
                "/graphs/alpha/mutate",
                Some(r#"{"query":"query q() { return {} }"}"#),
            ),
            (
                Method::POST,
                "/graphs/alpha/export",
                Some(r#"{"branch":"main"}"#),
            ),
            (
                Method::POST,
                "/graphs/alpha/load",
                Some(r#"{"mode":"append","data":""}"#),
            ),
            (
                Method::POST,
                "/graphs/alpha/branches/merge",
                Some(r#"{"source":"main","target":"main"}"#),
            ),
        ];

        for (method, path, body) in cases {
            let req_body = body
                .map(|s| Body::from(s.to_string()))
                .unwrap_or_else(Body::empty);
            let req = Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .method(method.clone())
                .uri(*path)
                .header("content-type", "application/json")
                .body(req_body)
                .unwrap();
            let resp = app.clone().oneshot(req).await.unwrap();
            let status = resp.status();
            let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
            let body_str = String::from_utf8_lossy(&bytes);

            assert_ne!(
                status,
                StatusCode::NOT_FOUND,
                "{} {} — router didn't match (cluster-route mounting regression). Body: {}",
                method,
                path,
                body_str,
            );
            assert!(
                !(status == StatusCode::INTERNAL_SERVER_ERROR
                    && body_str.contains("Wrong number of path arguments")),
                "{} {} — path extractor broke (Bug-1 class regression). Body: {}",
                method,
                path,
                body_str,
            );
            assert!(
                !(status == StatusCode::INTERNAL_SERVER_ERROR
                    && body_str.to_lowercase().contains("missing extension")),
                "{} {} — routing middleware didn't inject GraphHandle. Body: {}",
                method,
                path,
                body_str,
            );
        }
    }

    /// Regression for the bot-surfaced path-extractor bug: cluster
    /// routes whose inner path also captures a parameter
    /// (`/graphs/{graph_id}/branches/{branch}`,
    /// `/graphs/{graph_id}/commits/{commit_id}`) must extract the
    /// inner param cleanly. Axum 0.8 propagates the outer `{graph_id}`
    /// capture into nested handlers, so a `Path<String>` extractor
    /// would see two values and fail with "Wrong number of path
    /// arguments. Expected 1 but got 2." Today both DELETE branch and
    /// GET commit-by-id break in multi-mode because their handlers
    /// use bare `Path<String>` — this test pins the fix.
    ///
    /// The broader `all_protected_cluster_routes_resolve_to_their_handler`
    /// test sweeps the full route surface; this one stays narrowly
    /// targeted at the inner-path-param shape because that's the
    /// specific regression class.
    #[tokio::test(flavor = "multi_thread")]
    async fn cluster_routes_with_inner_path_params_deserialize_correctly() {
        let (_dirs, app) = build_multi_mode_app(&["alpha"]).await;

        // Create a branch we can then delete — DELETE /graphs/alpha/branches/feature
        let create_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                    .method(Method::POST)
                    .uri("/graphs/alpha/branches")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"name":"feature"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            create_resp.status(),
            StatusCode::OK,
            "branch create on the cluster route must succeed before delete can be tested"
        );

        // DELETE /graphs/{graph_id}/branches/{branch} — exercises a handler
        // whose only Path extractor (`branch`) is inside a nested route
        // that also captures `graph_id`. The handler must pick `branch`
        // by name, not by position.
        let delete_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                    .method(Method::DELETE)
                    .uri("/graphs/alpha/branches/feature")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let delete_status = delete_resp.status();
        let delete_body = to_bytes(delete_resp.into_body(), usize::MAX).await.unwrap();
        assert_eq!(
            delete_status,
            StatusCode::OK,
            "DELETE /graphs/{{id}}/branches/{{branch}} must extract `branch` cleanly. \
             Body: {}",
            String::from_utf8_lossy(&delete_body),
        );

        // GET /graphs/{graph_id}/commits/{commit_id} — same shape: the
        // handler's only Path extractor is the inner `commit_id`, which
        // must deserialize by name even though `graph_id` is also in scope.
        // We don't know a real commit_id, but the failure mode under test
        // is path extraction, not commit lookup — a 404 from the engine
        // is fine; a 500 with "Wrong number of path arguments" is the bug.
        let commit_resp = app
            .oneshot(
                Request::builder()
                    .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                    .method(Method::GET)
                    .uri("/graphs/alpha/commits/0000000000000000")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let commit_status = commit_resp.status();
        let commit_body = to_bytes(commit_resp.into_body(), usize::MAX).await.unwrap();
        let body_str = String::from_utf8_lossy(&commit_body);
        assert!(
            commit_status != StatusCode::INTERNAL_SERVER_ERROR
                || !body_str.contains("Wrong number of path arguments"),
            "GET /graphs/{{id}}/commits/{{commit_id}} must extract `commit_id` cleanly. \
             Got: {} | {}",
            commit_status,
            body_str,
        );
    }

    /// RFC-011 cluster-only: flat per-graph routes never resolve — the
    /// router only mounts under `/graphs/{graph_id}/...` so a root
    /// `/snapshot` returns 404.
    #[tokio::test(flavor = "multi_thread")]
    async fn flat_routes_404_at_root() {
        let (_dirs, app) = build_multi_mode_app(&["alpha"]).await;
        let resp = app
            .oneshot(
                Request::builder()
                    .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                    .method(Method::GET)
                    .uri("/snapshot?branch=main")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn registry_rejects_duplicate_normalized_graph_uris() {
        let dir = tempfile::tempdir().unwrap();
        let graph_uri = dir.path().join("same").to_str().unwrap().to_string();
        let schema = fs::read_to_string(fixture("test.pg")).unwrap();
        let engine = Arc::new(Omnigraph::init(&graph_uri, &schema).await.unwrap());

        let alpha = Arc::new(GraphHandle {
            key: GraphKey::cluster(GraphId::try_from("alpha").unwrap()),
            uri: graph_uri.clone(),
            engine: Arc::clone(&engine),
            policy: None,
            queries: None,
        });
        let beta = Arc::new(GraphHandle {
            key: GraphKey::cluster(GraphId::try_from("beta").unwrap()),
            uri: format!("file://{graph_uri}/"),
            engine,
            policy: None,
            queries: None,
        });

        match GraphRegistry::from_handles(vec![alpha, beta]) {
            Err(InsertError::DuplicateUri(uri)) => {
                assert!(
                    normalize_root_uri(&uri).is_ok(),
                    "duplicate URI should still be parseable, got {uri}"
                );
            }
            Err(err) => panic!("expected DuplicateUri for normalized aliases, got {err:?}"),
            Ok(_) => panic!("expected DuplicateUri for normalized aliases, got Ok"),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn registry_stores_canonical_graph_uri() {
        let dir = tempfile::tempdir().unwrap();
        let graph_uri = dir.path().join("canonical").to_str().unwrap().to_string();
        let schema = fs::read_to_string(fixture("test.pg")).unwrap();
        let engine = Omnigraph::init(&graph_uri, &schema).await.unwrap();
        let handle = Arc::new(GraphHandle {
            key: GraphKey::cluster(GraphId::try_from("alpha").unwrap()),
            uri: format!("file://{graph_uri}/"),
            engine: Arc::new(engine),
            policy: None,
            queries: None,
        });

        let registry = GraphRegistry::from_handles(vec![handle]).unwrap();
        let listed = registry.list();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].uri, graph_uri);
    }

    /// `GET /graphs` must NOT leak the registry in Open mode without
    /// an explicit server policy. Operators who pass `--unauthenticated`
    /// opted into trusting the network for graph DATA, not for leaking
    /// server topology (graph IDs + URIs, which may contain S3 bucket
    /// paths or internal hostnames). Cedar gating the management
    /// surface is the documented contract for `server_graphs_list`
    /// ("don't leak the registry until the operator explicitly
    /// authorizes it"); enforcing that contract in every runtime
    /// state — not just `PolicyEnabled` — is the correct-by-design
    /// closure of the open-mode hole the bot-review pass surfaced.
    ///
    /// Today (pre-fix) this returns 200 because `authorize_request`'s
    /// no-policy fallback only denies when `actor.is_some()`, so Open
    /// mode (`actor: None`) falls through to `Ok(())`. The fix in the
    /// next commit tightens the fallback so server-scoped actions
    /// always require explicit policy.
    ///
    /// Sort-order coverage previously lived here; it has moved to
    /// `get_graphs_with_server_policy_authorizes_per_cedar` where
    /// the response body is now non-empty and operator-authorized.
    #[tokio::test(flavor = "multi_thread")]
    async fn get_graphs_denied_in_open_mode_without_server_policy() {
        let (_dirs, app) = build_multi_mode_app(&["beta", "alpha"]).await;
        let resp = app
            .oneshot(
                Request::builder()
                    .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                    .method(Method::GET)
                    .uri("/graphs")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = resp.status();
        let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let body_str = String::from_utf8_lossy(&body);
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "GET /graphs must require an explicit server policy in every \
             runtime state; Open-mode bypass would leak server topology. \
             Body: {body_str}",
        );
    }

    /// `GET /graphs` requires bearer auth when tokens are configured.
    #[tokio::test(flavor = "multi_thread")]
    async fn get_graphs_requires_bearer_auth_when_configured() {
        use omnigraph_server::{GraphHandle, GraphId, GraphKey};
        // Build a multi-mode app with bearer tokens configured.
        let dir = tempfile::tempdir().unwrap();
        let graph_uri = dir.path().join("alpha").to_str().unwrap().to_string();
        let schema = fs::read_to_string(fixture("test.pg")).unwrap();
        let engine = Omnigraph::init(&graph_uri, &schema).await.unwrap();
        let handle = Arc::new(GraphHandle {
            key: GraphKey::cluster(GraphId::try_from("alpha").unwrap()),
            uri: graph_uri,
            engine: Arc::new(engine),
            policy: None,
            queries: None,
        });
        let tokens = vec![("act-andrew".to_string(), "secret-token".to_string())];
        let workload = omnigraph_server::workload::WorkloadController::from_env();
        let state = AppState::new_multi(vec![handle], tokens, None, workload, None).unwrap();
        let app = build_app(state);

        // No Authorization header → 401.
        let resp_no_auth = app
            .clone()
            .oneshot(
                Request::builder()
                    .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                    .method(Method::GET)
                    .uri("/graphs")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_no_auth.status(), StatusCode::UNAUTHORIZED);

        // With auth but no server policy → 403 (default-deny, since
        // GraphList is not Read).
        let resp_authed = app
            .oneshot(
                Request::builder()
                    .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                    .method(Method::GET)
                    .uri("/graphs")
                    .header("authorization", "Bearer secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_authed.status(), StatusCode::FORBIDDEN);
    }

    /// `GET /graphs` with a server policy that allows `graph_list` → 200
    /// and returns the registry sorted alphabetically by `graph_id`.
    /// `GET /graphs` with a server policy that does NOT allow
    /// `graph_list` (viewer group) → 403.
    ///
    /// This test owns the alphabetical-sort coverage that previously
    /// lived in `get_graphs_lists_registered_graphs_in_multi_mode`.
    /// That test now asserts denial in Open mode (server-scoped actions
    /// require explicit policy in every runtime state), so the positive
    /// body-shape assertions need a home where the response is
    /// operator-authorized — here.
    #[tokio::test(flavor = "multi_thread")]
    async fn get_graphs_with_server_policy_authorizes_per_cedar() {
        use omnigraph_policy::PolicyEngine;
        use omnigraph_server::{GraphHandle, GraphId, GraphKey};

        let dir = tempfile::tempdir().unwrap();

        // Two graphs deliberately registered in non-alphabetical order
        // so the test would fail if the handler relied on insertion
        // order instead of server-side sorting.
        let schema = fs::read_to_string(fixture("test.pg")).unwrap();
        let mut handles = Vec::new();
        for id in ["beta", "alpha"] {
            let graph_uri = dir.path().join(id).to_str().unwrap().to_string();
            let engine = Omnigraph::init(&graph_uri, &schema).await.unwrap();
            handles.push(Arc::new(GraphHandle {
                key: GraphKey::cluster(GraphId::try_from(id).unwrap()),
                uri: graph_uri,
                engine: Arc::new(engine),
                policy: None,
                queries: None,
            }));
        }

        // Server policy: admins can graph_list, viewers cannot.
        let policy_path = dir.path().join("server-policy.yaml");
        fs::write(
            &policy_path,
            r#"
version: 1
groups:
  admins: [act-andrew]
  viewers: [act-bruno]
rules:
  - id: admins-list-graphs
    allow:
      actors: { group: admins }
      actions: [graph_list]
"#,
        )
        .unwrap();
        let server_policy = PolicyEngine::load_server(&policy_path).unwrap();

        let tokens = vec![
            ("act-andrew".to_string(), "andrew-token".to_string()),
            ("act-bruno".to_string(), "bruno-token".to_string()),
        ];
        let workload = omnigraph_server::workload::WorkloadController::from_env();
        let state =
            AppState::new_multi(handles, tokens, Some(server_policy), workload, None).unwrap();
        let app = build_app(state);

        // Admin → 200, body returns both graphs alphabetically sorted.
        let resp_admin = app
            .clone()
            .oneshot(
                Request::builder()
                    .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                    .method(Method::GET)
                    .uri("/graphs")
                    .header("authorization", "Bearer andrew-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp_admin.status(),
            StatusCode::OK,
            "admin must be allowed graph_list"
        );
        let body = to_bytes(resp_admin.into_body(), usize::MAX).await.unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        let graphs = json["graphs"].as_array().unwrap();
        assert_eq!(graphs.len(), 2, "response must list both registered graphs");
        assert_eq!(
            graphs[0]["graph_id"].as_str().unwrap(),
            "alpha",
            "server must sort graphs alphabetically by graph_id (insertion order was 'beta', 'alpha')"
        );
        assert_eq!(graphs[1]["graph_id"].as_str().unwrap(), "beta");

        // Viewer → 403
        let resp_viewer = app
            .oneshot(
                Request::builder()
                    .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                    .method(Method::GET)
                    .uri("/graphs")
                    .header("authorization", "Bearer bruno-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp_viewer.status(),
            StatusCode::FORBIDDEN,
            "viewer must be denied graph_list (Cedar gate)"
        );
    }
}

mod readiness_witness {
    use super::*;
    use omnigraph::storage::normalize_root_uri;
    use omnigraph_server::{BootWitness, GraphHandle, GraphId, GraphKey};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    /// `/readyz` reports the boot witness and counts only, turns off while
    /// draining, and leaves `/healthz` alone. Both counts and gated graph
    /// availability come from the startup registry, not boot-witness inference.
    #[tokio::test(flavor = "multi_thread")]
    async fn readyz_and_inventory_report_ready_blocked_and_stopping() {
        let dir = tempfile::tempdir().unwrap();
        let graph_uri = dir.path().join("alpha").to_str().unwrap().to_string();
        let schema = fs::read_to_string(fixture("test.pg")).unwrap();
        let engine = Omnigraph::init(&graph_uri, &schema).await.unwrap();
        let handle = Arc::new(GraphHandle {
            key: GraphKey::cluster(GraphId::try_from("alpha").unwrap()),
            uri: normalize_root_uri(&graph_uri).unwrap(),
            engine: Arc::new(engine),
            policy: None,
            queries: None,
        });
        // The inventory is gated: a bearer token and a server policy that
        // permits `graph_list` for it. Readiness needs neither.
        let policy_path = dir.path().join("server-policy.yaml");
        fs::write(
            &policy_path,
            r#"
version: 1
groups:
  operators: [act-test]
rules:
  - id: operators-list-graphs
    allow:
      actors: { group: operators }
      actions: [graph_list]
"#,
        )
        .unwrap();
        let server_policy = omnigraph_policy::PolicyEngine::load_server(&policy_path).unwrap();
        let tokens = vec![("act-test".to_string(), "secret".to_string())];
        let workload = omnigraph_server::workload::WorkloadController::from_env();
        let draining = Arc::new(AtomicBool::new(false));
        let blocked = Arc::new(omnigraph_server::registry::BlockedGraph {
            key: GraphKey::cluster(GraphId::try_from("beta").unwrap()),
            uri: dir.path().join("beta").to_string_lossy().into_owned(),
            policy: None,
            failure: omnigraph_server::api::GraphStartupFailure::OpenFailed,
        });
        let entries = vec![
            omnigraph_server::registry::GraphEntry::ready(handle),
            omnigraph_server::registry::GraphEntry::Blocked(Arc::clone(&blocked)),
        ];
        let state =
            AppState::new_multi_entries(entries, tokens, Some(server_policy), workload, None)
                .unwrap()
                .with_boot_witness(
                    BootWitness {
                        booted_serving_digest: Some("digest-1".to_string()),
                        state_revision: 42,
                        state_cas: Some("sha256:abc".to_string()),
                    },
                    Arc::clone(&draining),
                    std::time::Duration::from_secs(7),
                );
        let app = build_app(state.clone());

        let (status, body) = json_response(&app, get_request("/readyz", "")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["ready"], true);
        assert_eq!(body["status"], "degraded");
        assert_eq!(body["booted_serving_digest"], "digest-1");
        assert_eq!(body["state_revision"], 42);
        assert_eq!(body["state_cas"], "sha256:abc");
        assert_eq!(body["served_graph_count"], 2);
        assert_eq!(body["ready_graph_count"], 1);
        assert_eq!(body["loading_graph_count"], 0);
        assert_eq!(body["blocked_graph_count"], 1);
        assert!(body.get("quarantined_graph_count").is_none());
        assert_eq!(body["shutdown_grace_seconds"], 7);
        assert!(
            body.get("served_graphs").is_none() && body.get("quarantined_graphs").is_none(),
            "public readiness carries no graph id: {body}"
        );

        // The ids live on the gated inventory: refused without the token,
        // listed with it.
        let (status, _) = json_response(&app, get_request("/graphs", "wrong")).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let (status, body) = json_response(&app, get_request("/graphs", "secret")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["graphs"].as_array().unwrap().len(), 2);
        assert_eq!(body["graphs"][0]["graph_id"], "alpha");
        assert_eq!(body["graphs"][0]["state"], "ready");
        assert_eq!(body["graphs"][0]["action"], "none");
        assert_eq!(body["graphs"][0]["read_available"], true);
        assert_eq!(body["graphs"][0]["write_available"], true);
        assert!(body["graphs"][0].get("failure").is_none());
        assert_eq!(body["graphs"][1]["graph_id"], "beta");
        assert_eq!(body["graphs"][1]["state"], "blocked");
        assert_eq!(body["graphs"][1]["failure"], "open_failed");
        assert_eq!(body["graphs"][1]["action"], "apply_correction_or_restart");
        assert_eq!(body["graphs"][1]["read_available"], false);
        assert_eq!(body["graphs"][1]["write_available"], false);
        assert!(body.get("quarantined").is_none());

        let key = GraphKey::cluster(GraphId::try_from("alpha").unwrap());
        let transition = state
            .prepare_same_view(
                &key,
                tokio::time::Instant::now() + std::time::Duration::from_secs(10),
            )
            .unwrap()
            .close()
            .unwrap();
        let (status, body) = json_response(&app, get_request("/readyz", "")).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["status"], "blocked");
        assert_eq!(body["ready_graph_count"], 0);
        assert_eq!(body["blocked_graph_count"], 2);
        let (status, inventory) = json_response(&app, get_request("/graphs", "secret")).await;
        assert_eq!(status, StatusCode::OK);
        let graph = &inventory["graphs"][0];
        assert_eq!(graph["state"], "transitioning");
        assert_eq!(graph["action"], "wait_for_transition");
        assert_eq!(graph["read_available"], false);
        assert_eq!(graph["write_available"], false);
        assert!(graph.get("failure").is_none());
        let (status, unavailable) =
            json_response(&app, get_request("/graphs/alpha/snapshot", "secret")).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(unavailable["code"], "graph_unavailable");
        transition.wait_requests().await.unwrap();
        transition.resume_same_view().unwrap();
        let (status, body) = json_response(&app, get_request("/readyz", "")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["status"], "degraded");
        assert_eq!(body["ready_graph_count"], 1);

        // A completed graph wait cannot override later process shutdown.
        let transition = state
            .prepare_same_view(
                &key,
                tokio::time::Instant::now() + std::time::Duration::from_secs(10),
            )
            .unwrap()
            .close()
            .unwrap();
        transition.wait_requests().await.unwrap();
        state.operation_runtime().close();
        assert!(transition.resume_same_view().is_err());
        draining.store(true, Ordering::SeqCst);
        let (status, body) = json_response(&app, get_request("/readyz", "")).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["ready"], false);
        assert_eq!(body["status"], "draining");
        let (_, inventory) = json_response(&app, get_request("/graphs", "secret")).await;
        for graph in inventory["graphs"].as_array().unwrap() {
            assert_eq!(graph["state"], "stopping");
            assert_eq!(graph["action"], "wait_for_restart");
            assert_eq!(graph["read_available"], false);
            assert_eq!(graph["write_available"], false);
        }
        let (status, _) = json_response(&app, get_request("/healthz", "")).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "liveness is unchanged while draining"
        );
        for (entries, expected, phase) in [
            (vec![], StatusCode::OK, "serving"),
            (
                vec![omnigraph_server::GraphEntry::Loading(Arc::new(
                    omnigraph_server::LoadingGraph {
                        key: blocked.key.clone(),
                        uri: blocked.uri.clone(),
                        policy: None,
                    },
                ))],
                StatusCode::SERVICE_UNAVAILABLE,
                "loading",
            ),
            (
                vec![omnigraph_server::registry::GraphEntry::Blocked(blocked)],
                StatusCode::SERVICE_UNAVAILABLE,
                "blocked",
            ),
        ] {
            let app = build_app(
                AppState::new_multi_entries(
                    entries,
                    vec![],
                    None,
                    omnigraph_server::workload::WorkloadController::with_defaults(),
                    None,
                )
                .unwrap(),
            );
            let (status, body) = json_response(&app, get_request("/readyz", "")).await;
            assert_eq!(status, expected);
            assert_eq!(body["status"], phase);
            assert_eq!(body["ready"], expected == StatusCode::OK);
        }
    }
}

/// Exercise production shutdown while a schema refresh holds the exclusive gate.
/// The HTTP write parks asynchronously so a disconnected client can be observed.
#[cfg(unix)]
mod owned_shutdown {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{Shutdown, TcpStream};
    use std::path::{Path, PathBuf};
    use std::process::{Child, Command, Stdio};
    use std::time::{Duration, Instant};

    const ROOT: &str = "OMNIGRAPH_OWNED_SHUTDOWN_TEST_ROOT";
    const MODE: &str = "OMNIGRAPH_OWNED_SHUTDOWN_TEST_MODE";

    struct ContainedChild(Child);
    impl Drop for ContainedChild {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    fn wait_marker(path: &Path, child: &mut Child) {
        let deadline = Instant::now() + Duration::from_secs(15);
        while !path.exists() {
            assert!(
                child.try_wait().unwrap().is_none(),
                "child exited before {}",
                path.display()
            );
            assert!(
                Instant::now() < deadline,
                "never reached {}",
                path.display()
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn spawn_owned_child(
        root: &Path,
        mode: &str,
    ) -> (ContainedChild, String, std::thread::JoinHandle<()>) {
        let mut child = ContainedChild(
            Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "owned_shutdown::owned_server_child",
                    "--ignored",
                    "--nocapture",
                ])
                .env(ROOT, root)
                .env(MODE, mode)
                .env(
                    "OMNIGRAPH_SERVER_BEARER_TOKENS_JSON",
                    if mode.starts_with("startup-") {
                        r#"{"startup-operator":"startup-secret"}"#
                    } else if mode == "cluster-finish" {
                        r#"{"restart-operator":"restart-secret"}"#
                    } else {
                        "{}"
                    },
                )
                .env_remove("OMNIGRAPH_SERVER_BEARER_TOKEN")
                .env_remove("OMNIGRAPH_SERVER_BEARER_TOKENS_FILE")
                .env_remove("OMNIGRAPH_SERVER_BEARER_TOKENS_AWS_SECRET")
                // The owned graphs carry no policy; a journey that boots from
                // the environment reads them through the operator opt-in.
                .env("OMNIGRAPH_ALLOW_READS_WITHOUT_POLICY", "1")
                .env("OMNIGRAPH_PER_ACTOR_INFLIGHT_MAX", "1")
                .stdout(Stdio::piped())
                .stderr(Stdio::inherit())
                .spawn()
                .unwrap(),
        );
        let stdout = child.0.stdout.take().unwrap();
        let (listen_tx, listen_rx) = std::sync::mpsc::channel();
        let output_thread = std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if let Some(address) = line.strip_prefix(omnigraph_server::LISTEN_ADDR_PREFIX) {
                    let _ = listen_tx.send(address.to_string());
                }
            }
        });
        let address = listen_rx
            .recv_timeout(Duration::from_secs(15))
            .unwrap_or_else(|error| panic!("{mode}: production listener did not start: {error}"));
        (child, address, output_thread)
    }

    async fn wait_ready(address: &str, child: &mut Child, phase: &str) {
        let client = reqwest::Client::new();
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let response = client
                .get(format!("http://{address}/readyz"))
                .timeout(Duration::from_secs(2))
                .send()
                .await
                .unwrap();
            if response.status().is_success() {
                let body: Value = response.json().await.unwrap();
                if body["status"] == phase {
                    return;
                }
            }
            assert!(
                child.try_wait().unwrap().is_none(),
                "server exited before readiness"
            );
            assert!(Instant::now() < deadline, "server never became ready");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn send_mutation(address: &str, name: &str) -> TcpStream {
        let mut socket = TcpStream::connect(address).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        socket
            .set_write_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let body = serde_json::json!({
            "query": MUTATION_QUERIES, "name":"insert_person", "params":{"name":name,"age":17}
        })
        .to_string();
        write!(socket,
            "POST /graphs/owned/mutate HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nContent-Type: application/json\r\n{HTTP_API_CONTRACT_HEADER}: {HTTP_API_CONTRACT}\r\nContent-Length: {}\r\n\r\n{body}", body.len()
        ).unwrap();
        socket.flush().unwrap();
        socket
    }

    async fn mcp_schema(client: &reqwest::Client, address: &str) -> Value {
        let response = client
            .post(format!("http://{address}/mcp"))
            .bearer_auth("restart-secret")
            .header("accept", "application/json, text/event-stream")
            .header("mcp-protocol-version", "2025-11-25")
            .json(&serde_json::json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {"name": "schema", "arguments": {"graph": "knowledge"}}
            }))
            .timeout(Duration::from_secs(3))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = response.json().await.unwrap();
        assert_eq!(body["result"]["isError"], false, "{body}");
        let schema = body["result"]["structuredContent"].clone();
        assert!(
            schema["schema_source"]
                .as_str()
                .unwrap()
                .contains("node Person")
        );
        schema
    }

    fn server_config(root: &Path, grace: Duration) -> omnigraph_server::ServerConfig {
        let graph = graph_path(root);
        omnigraph_server::ServerConfig {
            mode: omnigraph_server::ServerConfigMode::Multi {
                graphs: vec![omnigraph_server::GraphStartupConfig {
                    graph_id: "owned".into(),
                    uri: graph.to_string_lossy().into_owned(),
                    policy: None,
                    embedding: None,
                    startup_failure: None,
                    external_blob_policy: Default::default(),
                    queries: Default::default(),
                }],
                config_path: root.join("cluster.yaml"),
                server_policy: None,
                catalogue_policy: None,
            },
            bind: "127.0.0.1:0".into(),
            allow_unauthenticated: true,
            // The owned graphs carry no policy; these journeys read them with
            // a static token through the operator opt-in.
            allow_reads_without_policy: true,
            require_all_graphs: true,
            witness: Default::default(),
            shutdown_grace: grace,
            cluster_admission: None,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "instrument: subprocess helper for disconnected_write_and_shutdown_share_ownership"]
    async fn owned_server_child() {
        let Some(root) = std::env::var_os(ROOT).map(PathBuf::from) else {
            return;
        };
        let mode = std::env::var(MODE).unwrap();
        if mode.starts_with("startup-") {
            let mut config = server_config(
                &root,
                if mode == "startup-cutoff" {
                    Duration::from_millis(500)
                } else {
                    Duration::from_secs(10)
                },
            );
            config.require_all_graphs = mode.starts_with("startup-strict");
            let omnigraph_server::ServerConfigMode::Multi { server_policy, .. } = &mut config.mode;
            *server_policy = Some(omnigraph_server::PolicySource::Inline(
                "version: 1\ngroups:\n  operators: [startup-operator]\nrules:\n  - id: startup-inventory\n    allow:\n      actors: {group: operators}\n      actions: [graph_list]\n".into(),
            ));
            if mode == "startup-panic" {
                let fault_root = root.clone();
                let _guard = omnigraph::seams::catalog::OPEN_BEFORE_SCHEMA_CONTRACT_READ.observe(
                    move || {
                        fs::write(fault_root.join("fault-reached"), b"reached").unwrap();
                        panic!("contained startup engine panic");
                    },
                );
                let _ = omnigraph_server::serve(config).await;
                fs::write(root.join("serve-returned"), b"unexpected").unwrap();
                std::process::exit(91);
            }
            if mode == "startup-all-failed" {
                let omnigraph_server::ServerConfigMode::Multi { graphs, .. } = &mut config.mode;
                graphs[0].uri = root.join("missing.omni").to_string_lossy().into_owned();
                let result = omnigraph_server::serve(config).await;
                assert!(result.is_err());
                fs::write(root.join("serve-returned"), b"failed").unwrap();
                std::process::exit(1);
            }
            if matches!(
                mode.as_str(),
                "startup-progress" | "startup-strict" | "startup-strict-failed"
            ) {
                let omnigraph_server::ServerConfigMode::Multi { graphs, .. } = &mut config.mode;
                let mut sibling = graphs[0].clone();
                sibling.graph_id = "sibling".into();
                sibling.uri = root
                    .join(if mode == "startup-strict-failed" {
                        "missing.omni"
                    } else {
                        "sibling.omni"
                    })
                    .to_string_lossy()
                    .into_owned();
                graphs.push(sibling);
            }
            // The held refresh owns only this graph's async schema gate. The
            // startup batch can poll its sibling while this open is parked.
            let direct = Omnigraph::open(graph_path(&root).to_str().unwrap())
                .await
                .unwrap();
            let (guard, hold) =
                omnigraph::seams::catalog::SCHEMA_RELOAD_BEFORE_CONTRACT_READ.hold();
            let holder = tokio::spawn(async move {
                direct.refresh().await.unwrap();
            });
            hold.wait_until_reached();
            fs::write(root.join("holder-reached"), b"held").unwrap();
            let control_root = root.clone();
            let control_hold = hold.clone();
            std::thread::spawn(move || {
                let deadline = Instant::now() + Duration::from_secs(20);
                while !control_root.join("release").exists() && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(10));
                }
                control_hold.release();
            });
            let result = omnigraph_server::serve(config).await;
            fs::write(
                root.join("serve-returned"),
                if result.is_ok() { b"okay" } else { b"fail" },
            )
            .unwrap();
            holder.await.unwrap();
            assert!(!hold.timed_out());
            drop(guard);
            std::process::exit(i32::from(result.is_err()));
        }
        if mode.starts_with("cluster-") {
            let mut config = omnigraph_server::load_server_settings(
                Some(&root),
                Some("127.0.0.1:0".into()),
                true,
                true,
            )
            .await
            .unwrap();
            config.shutdown_grace = Duration::from_secs(5);
            if mode == "cluster-swallowed-error" {
                let scope = config
                    .cluster_admission
                    .as_ref()
                    .unwrap()
                    .io_scope()
                    .unwrap();
                let storage =
                    omnigraph::storage::storage_for_uri_scoped(root.to_str().unwrap(), scope)
                        .unwrap();
                let fault_root = root.clone();
                tokio::spawn(async move {
                    while !fault_root.join("inject-error").exists() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    fs::write(fault_root.join("file-blocker"), b"file").unwrap();
                    // Deliberately swallow a real backend error. Logical owner
                    // completion cannot erase the storage scope's uncertainty.
                    assert!(
                        storage
                            .write_text(
                                fault_root.join("file-blocker/child").to_str().unwrap(),
                                "no",
                            )
                            .await
                            .is_err()
                    );
                    fs::write(fault_root.join("fault-reached"), b"reached").unwrap();
                });
            }
            if let Err(error) = omnigraph_server::serve(config).await {
                eprintln!("native shutdown refused: {error:?}");
                std::process::exit(2);
            }
            fs::write(root.join("serve-returned"), b"returned").unwrap();
            std::process::exit(0);
        }
        let cutoff = mode == "cutoff";
        if mode.starts_with("panic-") {
            use omnigraph::seams::catalog::{
                GRAPH_PUBLISH_AFTER_MANIFEST_COMMIT, GRAPH_PUBLISH_BEFORE_COMMIT_APPEND,
            };
            let seam = if mode == "panic-before" {
                &GRAPH_PUBLISH_BEFORE_COMMIT_APPEND
            } else {
                &GRAPH_PUBLISH_AFTER_MANIFEST_COMMIT
            };
            let fault_root = root.clone();
            let _guard = seam.observe(move || {
                fs::write(fault_root.join("fault-reached"), b"reached").unwrap();
                panic!("contained owned-server engine panic");
            });
            if let Err(error) =
                omnigraph_server::serve(server_config(&root, Duration::from_secs(10))).await
            {
                eprintln!("{mode}: production server failed: {error:?}");
            }
            fs::write(root.join("serve-returned"), b"returned").unwrap();
            std::process::exit(91);
        }
        let graph = graph_path(&root);
        let direct = Omnigraph::open(graph.to_str().unwrap()).await.unwrap();
        use omnigraph::seams::catalog::{
            MUTATION_POST_STAGE_PRE_EFFECT_GATE, SCHEMA_RELOAD_BEFORE_CONTRACT_READ,
        };
        let (hold_guard, hold) = SCHEMA_RELOAD_BEFORE_CONTRACT_READ.hold();
        let observed_root = root.clone();
        let staged_hold = hold.clone();
        let stage_guard = MUTATION_POST_STAGE_PRE_EFFECT_GATE.observe(move || {
            fs::write(observed_root.join("start-holder"), b"start").unwrap();
            staged_hold.wait_until_reached();
            fs::write(observed_root.join("http-staged"), b"reached").unwrap();
        });
        let control_root = root.clone();
        let observed_hold = hold.clone();
        std::thread::spawn(move || {
            observed_hold.wait_until_reached();
            fs::write(control_root.join("holder-reached"), b"reached").unwrap();
            let deadline = Instant::now() + Duration::from_secs(20);
            while !control_root.join("release").exists() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(10));
            }
            observed_hold.release();
        });
        let direct_root = root.clone();
        let direct_task = tokio::spawn(async move {
            while !direct_root.join("start-holder").exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            direct.refresh().await.unwrap();
        });
        let signal_root = root.clone();
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).unwrap();
        tokio::spawn(async move {
            terminate.recv().await.unwrap();
            fs::write(signal_root.join("signal-observed"), b"observed").unwrap();
        });
        let result = omnigraph_server::serve(server_config(
            &root,
            if cutoff {
                Duration::from_millis(500)
            } else {
                Duration::from_secs(10)
            },
        ))
        .await;
        if let Err(error) = &result {
            eprintln!("{mode}: production server failed: {error:?}");
        }
        // Immediate exit makes a premature serve return observable even if a
        // blocked runtime worker would otherwise delay Tokio's destructor.
        fs::write(root.join("serve-returned"), b"returned").unwrap();
        if result.is_err() || !root.join("release").exists() || cutoff {
            std::process::exit(91);
        }
        direct_task.await.unwrap();
        assert!(!hold.timed_out());
        drop(stage_guard);
        drop(hold_guard);
        std::process::exit(0);
    }

    async fn startup_listener_reports_progress_and_retains_open_ownership(mode: &str) {
        let temp = init_loaded_graph().await;
        let root = temp.path();
        let schema = fs::read_to_string(fixture("test.pg")).unwrap();
        Omnigraph::init(root.join("sibling.omni").to_str().unwrap(), &schema)
            .await
            .unwrap();
        let graph = graph_path(root);
        let before = Omnigraph::open_read_only(graph.to_str().unwrap())
            .await
            .unwrap()
            .list_commits(None)
            .await
            .unwrap();
        let (mut child, address, output_thread) = spawn_owned_child(root, mode);
        let started = Instant::now();
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            reqwest::header::AUTHORIZATION,
            reqwest::header::HeaderValue::from_static("Bearer startup-secret"),
        );
        let client = reqwest::Client::builder()
            .default_headers(headers)
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        if mode == "startup-panic" {
            wait_marker(&root.join("fault-reached"), &mut child.0);
        } else if mode != "startup-all-failed" {
            wait_marker(&root.join("holder-reached"), &mut child.0);
            assert_eq!(
                client
                    .get(format!("http://{address}/healthz"))
                    .send()
                    .await
                    .unwrap()
                    .status(),
                StatusCode::OK
            );
            if mode == "startup-progress" {
                let deadline = Instant::now() + Duration::from_secs(5);
                loop {
                    let readiness: Value = client
                        .get(format!("http://{address}/readyz"))
                        .send()
                        .await
                        .unwrap()
                        .json()
                        .await
                        .unwrap();
                    if readiness["ready_graph_count"] == 1 {
                        break;
                    }
                    assert!(Instant::now() < deadline, "sibling did not finish opening");
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
            let readiness = client
                .get(format!("http://{address}/readyz"))
                .send()
                .await
                .unwrap();
            assert_eq!(
                readiness.status(),
                StatusCode::SERVICE_UNAVAILABLE,
                "{mode}"
            );
            let readiness: Value = readiness.json().await.unwrap();
            assert_eq!(readiness["status"], "loading", "{mode}: {readiness}");
            assert_eq!(
                readiness["ready_graph_count"],
                usize::from(mode == "startup-progress")
            );
            assert!(readiness["loading_graph_count"].as_u64().unwrap() > 0);
            assert!(readiness.get("graphs").is_none());
            let inventory = client
                .get(format!("http://{address}/graphs"))
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .send()
                .await
                .unwrap();
            assert_eq!(inventory.status(), StatusCode::OK, "{mode}: inventory");
            let inventory: Value = inventory.json().await.unwrap();
            let owned = &inventory["graphs"][0];
            assert_eq!(owned["graph_id"], "owned");
            assert_eq!(owned["state"], "loading");
            assert_eq!(owned["action"], "wait_for_startup");
            assert_eq!(owned["read_available"], false);
            assert_eq!(owned["write_available"], false);
            assert!(owned.get("failure").is_none());
            let response = client
                .get(format!("http://{address}/graphs/owned/snapshot"))
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            // An unavailable graph asks for a retry, and says when.
            assert_eq!(response.headers()["retry-after"], "60");
            let unknown = client
                .get(format!("http://{address}/graphs/unknown/snapshot"))
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .send()
                .await
                .unwrap();
            assert_eq!(unknown.status(), StatusCode::NOT_FOUND);
            if matches!(mode, "startup-progress" | "startup-strict") {
                let sibling = client
                    .get(format!("http://{address}/graphs/sibling/snapshot"))
                    .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                    .send()
                    .await
                    .unwrap();
                assert_eq!(
                    sibling.status(),
                    if mode == "startup-progress" {
                        StatusCode::OK
                    } else {
                        StatusCode::SERVICE_UNAVAILABLE
                    }
                );
                fs::write(root.join("release"), b"release").unwrap();
                wait_ready(&address, &mut child.0, "serving").await;
                let readiness: Value = client
                    .get(format!("http://{address}/readyz"))
                    .send()
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                assert_eq!(readiness["status"], "serving");
                assert_eq!(readiness["ready_graph_count"], 2);
                assert_eq!(readiness["loading_graph_count"], 0);
            }
            if mode == "startup-strict-failed" {
                fs::write(root.join("release"), b"release").unwrap();
            } else {
                assert_eq!(
                    unsafe { libc::kill(child.0.id() as libc::pid_t, libc::SIGTERM) },
                    0
                );
                if matches!(mode, "startup-finish" | "startup-cutoff") {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    assert!(
                        !root.join("serve-returned").exists(),
                        "startup owner was dropped at shutdown"
                    );
                    assert!(child.0.try_wait().unwrap().is_none());
                    if mode == "startup-finish" {
                        fs::write(root.join("release"), b"release").unwrap();
                    }
                }
            }
        }
        let deadline = Instant::now() + Duration::from_secs(15);
        let status = loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                break status;
            }
            assert!(
                Instant::now() < deadline,
                "{mode}: startup shutdown exceeded bound"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert_eq!(
            status.code(),
            Some(match mode {
                "startup-cutoff" | "startup-panic" => 2,
                "startup-strict-failed" | "startup-all-failed" => 1,
                _ => 0,
            }),
            "{mode}"
        );
        if mode == "startup-panic" {
            assert!(started.elapsed() < Duration::from_secs(5));
            assert!(!root.join("serve-returned").exists());
        }
        output_thread.join().unwrap();
        let after = Omnigraph::open_read_only(graph.to_str().unwrap())
            .await
            .unwrap()
            .list_commits(None)
            .await
            .unwrap();
        assert_eq!(
            after, before,
            "startup must not publish graph content: {mode}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn startup_listener_progress_retains_open_ownership() {
        startup_listener_reports_progress_and_retains_open_ownership("startup-progress").await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn startup_listener_strict_retains_open_ownership() {
        startup_listener_reports_progress_and_retains_open_ownership("startup-strict").await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn startup_listener_finish_retains_open_ownership() {
        startup_listener_reports_progress_and_retains_open_ownership("startup-finish").await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn startup_listener_cutoff_retains_open_ownership() {
        startup_listener_reports_progress_and_retains_open_ownership("startup-cutoff").await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn startup_listener_panic_retains_open_ownership() {
        startup_listener_reports_progress_and_retains_open_ownership("startup-panic").await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn startup_listener_strict_failed_retains_open_ownership() {
        startup_listener_reports_progress_and_retains_open_ownership("startup-strict-failed").await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn startup_listener_all_failed_retains_open_ownership() {
        startup_listener_reports_progress_and_retains_open_ownership("startup-all-failed").await;
    }

    async fn disconnected_write_and_shutdown_share_ownership(mode: &str) {
        let cutoff = mode == "cutoff";
        let panic = mode.starts_with("panic-");
        let cluster = mode.starts_with("cluster-");
        let temp = if cluster {
            converged_cluster_dir("").await
        } else {
            init_loaded_graph().await
        };
        let root = temp.path();
        let graph = if cluster {
            applied_graph_path(root, "knowledge")
        } else {
            graph_path(root)
        };
        let ledger_before = cluster.then(|| fs::read(root.join("__cluster/state.json")).unwrap());
        let before = Omnigraph::open_read_only(graph.to_str().unwrap())
            .await
            .unwrap()
            .list_commits(None)
            .await
            .unwrap()
            .len();
        let (mut child, address, output_thread) = spawn_owned_child(root, mode);
        wait_ready(&address, &mut child.0, "serving").await;
        let admitted_ledger = ledger_before
            .as_deref()
            .map(|before| assert_serving_stamp(root, before, &held_lock_id(root)));
        // Keep the authenticated MCP connection pool alive across shutdown;
        // its server-side owners must drain before the native lock is released.
        let mcp_client = reqwest::Client::new();
        let schema_before = if mode == "cluster-finish" {
            Some(mcp_schema(&mcp_client, &address).await)
        } else {
            None
        };
        let fault_started = Instant::now();
        let retained_lock = cluster.then(|| fs::read(root.join("__cluster/lock.json")).unwrap());
        if cluster {
            if mode == "cluster-swallowed-error" {
                fs::write(root.join("inject-error"), b"inject").unwrap();
                wait_marker(&root.join("fault-reached"), &mut child.0);
            }
            let signal = if mode == "cluster-crash" {
                libc::SIGKILL
            } else {
                libc::SIGTERM
            };
            assert_eq!(
                unsafe { libc::kill(child.0.id() as libc::pid_t, signal) },
                0
            );
        } else if panic {
            let mut response = String::new();
            let _lost_as_fatal_shutdown_begins =
                send_mutation(&address, "Uncertain").read_to_string(&mut response);
            wait_marker(&root.join("fault-reached"), &mut child.0);
        } else {
            let socket = send_mutation(&address, "Disconnected");
            wait_marker(&root.join("http-staged"), &mut child.0);
            socket.shutdown(Shutdown::Both).unwrap();
            drop(socket);
            std::thread::sleep(Duration::from_millis(100));
            let mut refused = String::new();
            send_mutation(&address, "MustNotRun")
                .read_to_string(&mut refused)
                .unwrap();
            assert!(
                refused.starts_with("HTTP/1.1 429"),
                "after the connection closed, the next request must still find the \
                 disconnected write's actor reservation occupied: {refused}"
            );
            assert!(refused.contains("too_many_requests"), "{refused}");
            assert_eq!(
                unsafe { libc::kill(child.0.id() as libc::pid_t, libc::SIGTERM) },
                0
            );
            wait_marker(&root.join("signal-observed"), &mut child.0);
            std::thread::sleep(Duration::from_millis(100));
            assert!(
                !root.join("serve-returned").exists(),
                "serve returned while its disconnected write was pending"
            );
            assert!(child.0.try_wait().unwrap().is_none());
            if !cutoff {
                fs::write(root.join("release"), b"release").unwrap();
            }
        }
        let deadline = Instant::now() + Duration::from_secs(15);
        let status = loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                break status;
            }
            assert!(
                Instant::now() < deadline,
                "shutdown did not finish within its process bound"
            );
            std::thread::sleep(Duration::from_millis(10));
        };
        if cluster {
            if mode == "cluster-finish" {
                assert_eq!(status.code(), Some(0));
                assert!(root.join("serve-returned").exists());
            } else if mode == "cluster-crash" {
                use std::os::unix::process::ExitStatusExt;
                assert_eq!(status.signal(), Some(libc::SIGKILL));
            } else {
                assert_eq!(status.code(), Some(2));
            }
            output_thread.join().unwrap();
            let admitted_ledger = admitted_ledger.unwrap();
            assert_eq!(
                fs::read(root.join("__cluster/state.json")).unwrap(),
                admitted_ledger
            );
            if mode == "cluster-finish" {
                assert!(!root.join("__cluster/lock.json").exists());
                // Ordinary boot, without a repair command, must reopen the
                // same populated graph under a newly acquired lifetime.
                let (mut successor, address, output_thread) = spawn_owned_child(root, mode);
                wait_ready(&address, &mut successor.0, "serving").await;
                assert_eq!(
                    Some(mcp_schema(&mcp_client, &address).await),
                    schema_before,
                    "the restarted server must serve the same schema through authenticated MCP"
                );
                let successor_lock = fs::read(root.join("__cluster/lock.json")).unwrap();
                assert_ne!(Some(successor_lock), retained_lock);
                let successor_ledger =
                    assert_serving_stamp(root, &admitted_ledger, &held_lock_id(root));
                assert_eq!(
                    unsafe { libc::kill(successor.0.id() as libc::pid_t, libc::SIGTERM) },
                    0
                );
                let deadline = Instant::now() + Duration::from_secs(15);
                let status = loop {
                    if let Some(status) = successor.0.try_wait().unwrap() {
                        break status;
                    }
                    assert!(Instant::now() < deadline, "successor shutdown timed out");
                    std::thread::sleep(Duration::from_millis(10));
                };
                assert_eq!(status.code(), Some(0));
                output_thread.join().unwrap();
                assert!(!root.join("__cluster/lock.json").exists());
                assert_eq!(
                    fs::read(root.join("__cluster/state.json")).unwrap(),
                    successor_ledger
                );
            } else {
                assert_eq!(
                    fs::read(root.join("__cluster/lock.json")).unwrap(),
                    retained_lock.unwrap()
                );
                let refusal = cluster_settings(root).await.unwrap_err();
                assert!(refusal.to_string().contains("state_lock_held"), "{refusal}");
                assert_eq!(
                    fs::read(root.join("__cluster/state.json")).unwrap(),
                    admitted_ledger
                );
            }
            return;
        }
        assert_eq!(
            status.code(),
            Some(if mode == "finish" { 0 } else { 2 }),
            "mode={mode}"
        );
        if panic {
            assert!(
                fault_started.elapsed() < Duration::from_secs(5),
                "fatal completion should exit after known owners drain, before the ten-second watchdog"
            );
            assert!(
                !root.join("signal-observed").exists(),
                "fatal exit must not need SIGTERM"
            );
            assert!(
                !root.join("serve-returned").exists(),
                "uncertain owner must never be a clean serve return"
            );
        }
        output_thread.join().unwrap();
        if panic {
            let db = Omnigraph::open_read_only(graph.to_str().unwrap())
                .await
                .unwrap();
            assert_eq!(
                db.list_commits(None).await.unwrap().len(),
                before + usize::from(mode == "panic-after"),
                "mode={mode}"
            );
            return;
        }
        let db = session(Omnigraph::open(graph.to_str().unwrap()).await.unwrap());
        assert_eq!(
            db.list_commits(None).await.unwrap().len(),
            before + if cutoff { 0 } else { 1 }
        );
        let rows = db
            .query(
                omnigraph::db::ReadTarget::branch("main"),
                "query q() { match { $p: Person } return { $p.name } }",
                "q",
                &Default::default(),
            )
            .await
            .unwrap();
        let names = rows.to_rust_json().unwrap().to_string();
        assert_eq!(names.contains("Disconnected"), !cutoff, "{names}");
        assert!(
            !names.contains("MustNotRun"),
            "refused work published: {names}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn disconnected_write_and_shutdown_share_ownership_finish() {
        disconnected_write_and_shutdown_share_ownership("finish").await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn disconnected_write_and_shutdown_share_ownership_cutoff() {
        disconnected_write_and_shutdown_share_ownership("cutoff").await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn disconnected_write_and_shutdown_share_ownership_panic_before() {
        disconnected_write_and_shutdown_share_ownership("panic-before").await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn disconnected_write_and_shutdown_share_ownership_panic_after() {
        disconnected_write_and_shutdown_share_ownership("panic-after").await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn disconnected_write_and_shutdown_share_ownership_cluster_finish() {
        disconnected_write_and_shutdown_share_ownership("cluster-finish").await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn disconnected_write_and_shutdown_share_ownership_cluster_crash() {
        disconnected_write_and_shutdown_share_ownership("cluster-crash").await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn disconnected_write_and_shutdown_share_ownership_cluster_swallowed_error() {
        disconnected_write_and_shutdown_share_ownership("cluster-swallowed-error").await;
    }

    /// A raw request to the cluster fixture's `knowledge` graph, whose
    /// schema is `node Person { name: String @key }`.
    fn send_knowledge_request(address: &str, route: &str, body: &Value) -> TcpStream {
        let mut socket = TcpStream::connect(address).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        socket
            .set_write_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let body = body.to_string();
        write!(socket,
            "POST /graphs/knowledge/{route} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nContent-Type: application/json\r\n{HTTP_API_CONTRACT_HEADER}: {HTTP_API_CONTRACT}\r\nContent-Length: {}\r\n\r\n{body}", body.len()
        ).unwrap();
        socket.flush().unwrap();
        socket
    }

    fn knowledge_response(address: &str, route: &str, body: &Value) -> String {
        let mut response = String::new();
        send_knowledge_request(address, route, body)
            .read_to_string(&mut response)
            .unwrap();
        response
    }

    /// A served write whose storage request fails on one of Lance's
    /// write-once table files is a definite failure: the caller gets its
    /// 500, the next write on the same server publishes, reads keep serving,
    /// readiness stays `serving`, and a clean SIGTERM still releases the
    /// native lock. Nothing contains the process and nothing poisons the
    /// storage scope. So is a failure of the publication's own transaction
    /// file, which precedes the conditional manifest put: no manifest request
    /// was sent, so the publication is not in doubt. The faults are real
    /// backend I/O: a file planted where the Person table's `data/` directory
    /// goes makes its first data-file write fail, and one planted where the
    /// graph's `__manifest/_transactions/` goes makes the publisher's
    /// transaction-file write fail.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn definite_write_failure_keeps_serving_and_releases_the_lock_issue_1067() {
        let temp = converged_cluster_dir("").await;
        let root = temp.path();
        let graph = applied_graph_path(root, "knowledge");
        let (commits_before, person_table) = {
            let db = Omnigraph::open_read_only(graph.to_str().unwrap())
                .await
                .unwrap();
            let commits = db.list_commits(None).await.unwrap().len();
            let snapshot = db
                .snapshot_of(omnigraph::db::ReadTarget::branch("main"))
                .await
                .unwrap();
            let table = snapshot
                .dataset("node:Person")
                .unwrap()
                .dataset_path
                .clone();
            (commits, graph.join(table.trim_start_matches('/')))
        };
        let data_blocker = person_table.join("data");
        assert!(
            !data_blocker.exists(),
            "the empty Person table has no data directory yet: {}",
            data_blocker.display()
        );
        let (mut child, address, output_thread) =
            spawn_owned_child(root, "cluster-definite-failure");
        wait_ready(&address, &mut child.0, "serving").await;
        let held_lock = fs::read(root.join("__cluster/lock.json")).unwrap();

        let insert = |name: &str| {
            serde_json::json!({
                "query": "query insert_person($name: String) { replace Person { name: $name } }",
                "name": "insert_person",
                "params": {"name": name}
            })
        };
        fs::write(&data_blocker, b"not a directory").unwrap();
        let failed = knowledge_response(&address, "mutate", &insert("stranded"));
        assert!(failed.starts_with("HTTP/1.1 500"), "{failed}");
        assert!(
            failed.contains("\"code\":\"internal\""),
            "a storage failure is the caller's 500: {failed}"
        );
        fs::remove_file(&data_blocker).unwrap();

        let transactions = graph.join("__manifest/_transactions");
        let parked = graph.join("__manifest/_transactions.parked");
        fs::rename(&transactions, &parked).unwrap();
        fs::write(&transactions, b"not a directory").unwrap();
        let unpublished = knowledge_response(&address, "mutate", &insert("unsent"));
        assert!(unpublished.starts_with("HTTP/1.1 500"), "{unpublished}");
        fs::remove_file(&transactions).unwrap();
        fs::rename(&parked, &transactions).unwrap();

        let published = knowledge_response(&address, "mutate", &insert("after"));
        assert!(
            published.starts_with("HTTP/1.1 200"),
            "the next write on the same server must publish: {published}"
        );
        let names = knowledge_response(
            &address,
            "query",
            &serde_json::json!({
                "query": "query names() { match { $p: Person } return { $p.name } }",
                "name": "names",
                "params": {}
            }),
        );
        assert!(names.starts_with("HTTP/1.1 200"), "{names}");
        assert!(names.contains("after"), "{names}");
        assert!(
            !names.contains("stranded") && !names.contains("unsent"),
            "a failed write published: {names}"
        );
        wait_ready(&address, &mut child.0, "serving").await;

        assert_eq!(
            unsafe { libc::kill(child.0.id() as libc::pid_t, libc::SIGTERM) },
            0
        );
        let deadline = Instant::now() + Duration::from_secs(15);
        let status = loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                break status;
            }
            assert!(Instant::now() < deadline, "clean shutdown timed out");
            std::thread::sleep(Duration::from_millis(10));
        };
        assert_eq!(
            status.code(),
            Some(0),
            "a definite failure never contains the process"
        );
        assert!(root.join("serve-returned").exists());
        output_thread.join().unwrap();
        assert!(
            !root.join("__cluster/lock.json").exists(),
            "clean shutdown releases the lock {}",
            String::from_utf8_lossy(&held_lock)
        );
        let commits_after = Omnigraph::open_read_only(graph.to_str().unwrap())
            .await
            .unwrap()
            .list_commits(None)
            .await
            .unwrap()
            .len();
        assert_eq!(commits_after, commits_before + 1);
    }
}

/// HTTP ownership and retry safety need request/body scheduling and cannot be
/// expressed by GQT. The CLI lifecycle owner separately proves a real PID and
/// listener survive schema/query replacement and graph addition.
#[tokio::test(flavor = "multi_thread")]
async fn live_deployment_retains_disconnected_owner_and_never_replays_original_id() {
    live_deployment_fixture("journey").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn independent_live_deployment_activates_beside_a_blocked_graph() {
    live_deployment_fixture("blocked_peer").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn deletion_of_missing_registry_entry_refuses_before_effects() {
    live_deployment_fixture("missing_peer").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn live_query_deployment_closes_admission_before_waiting_for_a_merge() {
    live_deployment_fixture("merge").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn deployment_acceptance_and_polling_track_the_owned_executor_through_activation() {
    live_deployment_fixture("acceptance").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn live_deployment_installs_updates_preserves_and_removes_catalogue_policy() {
    live_deployment_fixture("catalogue").await;
}

// E6. The server checks the currently applied grants before resolving a
// candidate provider's credentials or accepting an execution identity.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delegated_deployment_checks_each_effect_before_serving_preflight() {
    live_deployment_fixture("delegated").await;
}

// contract: E6, branch:1, branch:4, read:5. Compare new admissions after each
// acknowledged cutover with Lean. Keep the same router, graph and bearer token.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lean_policy_changes_over_time() {
    live_deployment_fixture("temporal").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn superseded_preview_retires_healthy_graph_writes_issue_1592() {
    live_deployment_fixture("superseded_preview").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn superseded_operation_lookup_retires_healthy_graph_writes_issue_1592() {
    live_deployment_fixture("superseded_lookup").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn status_observes_new_owner_and_retires_healthy_graph_writes_issue_1592() {
    live_deployment_fixture("superseded_lock").await;
}

async fn live_deployment_fixture(mode: &str) {
    use omnigraph_cluster::{CapturedDeployment, DeploymentStatus};
    use omnigraph_server::{GraphId, GraphKey, RegistryLookup, ServerConfigMode};
    use std::sync::Arc;
    use std::time::Duration;

    fn submit(id: &str, deployment: &CapturedDeployment, token: &str) -> Request<Body> {
        Request::post("/cluster/deployments")
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::to_vec(&serde_json::json!({
                    "deployment_id": id, "deployment": deployment,
                }))
                .unwrap(),
            ))
            .unwrap()
    }

    fn preview(deployment: &CapturedDeployment, token: &str) -> Request<Body> {
        Request::post("/cluster/plan")
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::to_vec(&serde_json::json!({"deployment": deployment})).unwrap(),
            ))
            .unwrap()
    }
    // Existing lifecycle assertions observe completed activation; the acceptance
    // case below uses the raw HTTP helper to test each intermediate boundary.
    async fn json_response(app: &Router, request: Request<Body>) -> (StatusCode, Value) {
        let token = request
            .headers()
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .unwrap_or("")
            .to_owned();
        let (code, body) = support::json_response(app, request).await;
        if code != StatusCode::ACCEPTED {
            return (code, body);
        }
        assert_eq!(body["in_progress"], true, "{body}");
        let id = body["deployment"]["id"].as_str().unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let (code, result) = support::json_response(
                    app,
                    get_request(&format!("/cluster/deployments/{id}"), &token),
                )
                .await;
                assert_eq!(code, StatusCode::OK, "{result}");
                if result["in_progress"] == false {
                    return (code, result);
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("accepted deployment must finish under its server owner")
    }
    async fn status(app: &Router, id: Option<&str>) -> (DeploymentStatus, bool, bool) {
        let (code, body) =
            json_response(app, get_request("/cluster/deployments", "operator-token")).await;
        assert_eq!(code, StatusCode::OK, "{body}");
        let mut status: DeploymentStatus = serde_json::from_value(body["status"].clone()).unwrap();
        let mut active = body["active"].as_bool().unwrap();
        let mut in_progress = body["in_progress"].as_bool().unwrap();
        if let Some(id) = id {
            let (code, receipt) = json_response(
                app,
                get_request(&format!("/cluster/deployments/{id}"), "operator-token"),
            )
            .await;
            assert_eq!(code, StatusCode::OK, "{receipt}");
            assert!(
                receipt.get("status").is_none(),
                "exact receipts do not expose cluster status"
            );
            status.lookup = Some(serde_json::from_value(receipt["deployment"].clone()).unwrap());
            active = receipt["active"].as_bool().unwrap();
            in_progress = receipt["in_progress"].as_bool().unwrap();
        }
        (status, active, in_progress)
    }

    async fn delegated(root: &Path, app: &Router, signed: &data_tokens::DataTokens) {
        let publisher = signed.identity_token_for("publisher");
        let publisher = publisher.as_str();
        let editor = "editor-token";
        let infrastructure = "infrastructure-token";
        let ledger = || fs::read(root.join("__cluster/state.json")).unwrap();
        let before = ledger();
        let status_path = "/cluster/deployments";
        let legacy = signed.token(serde_json::json!([{"action": "deploy"}]));
        let (code, body) = json_response(app, get_request(status_path, &legacy)).await;
        assert_eq!(code, StatusCode::UNAUTHORIZED, "{body}");
        let (code, body) =
            json_response(app, get_request(status_path, &signed.identity_token())).await;
        assert_forbidden(code, body, "signed identity without a deployment grant");
        let (code, body) = json_response(app, get_request(status_path, publisher)).await;
        assert_eq!(code, StatusCode::OK, "{body}");
        let initial: DeploymentStatus = serde_json::from_value(body["status"].clone()).unwrap();
        let id = initial.next_deployment_id();
        let missing = format!("OG_UNSET_DELEGATED_{}", initial.ledger_id);
        let candidate = |file: &str, from: &str, to: &str| {
            let path = root.join(file);
            let original = fs::read_to_string(&path).unwrap();
            assert!(original.contains(from));
            fs::write(&path, original.replace(from, to)).unwrap();
            let captured = omnigraph_cluster::capture_deployment(root).unwrap();
            fs::write(&path, original).unwrap();
            captured
        };
        let self_grant = candidate("cluster-policy.yaml", "[operator]", "[operator, editor]");
        let graph_grant = candidate("policy.yaml", "[reader]", "[reader, principal:publisher]");
        let provider = candidate(
            "cluster.yaml",
            "kind: mock",
            &format!("kind: openai-compatible\n      api_key: ${{{missing}}}"),
        );
        // Only an authorized actor reaches serving preflight and discovers
        // the provider is unavailable. No response exposes the reference.
        for (token, proposal, expected) in [
            (editor, &self_grant, StatusCode::FORBIDDEN),
            (publisher, &graph_grant, StatusCode::FORBIDDEN),
            (infrastructure, &graph_grant, StatusCode::FORBIDDEN),
            (infrastructure, &self_grant, StatusCode::FORBIDDEN),
            (publisher, &provider, StatusCode::FORBIDDEN),
            (editor, &provider, StatusCode::FORBIDDEN),
            (infrastructure, &provider, StatusCode::CONFLICT),
            ("operator-token", &provider, StatusCode::CONFLICT),
        ] {
            for request in [preview(proposal, token), submit(&id, proposal, token)] {
                let (code, body) = json_response(app, request).await;
                assert_eq!(code, expected, "{body}");
                assert!(!body.to_string().contains(&missing), "{body}");
                assert_eq!(ledger(), before);
            }
        }

        let query = candidate(
            "people.gq",
            "query find_person",
            "// new query\nquery find_person",
        );
        let (code, plan) = json_response(app, preview(&query, publisher)).await;
        assert_eq!(code, StatusCode::OK, "{plan}");
        assert_eq!(plan["ok"], true);
        assert_eq!(ledger(), before);
        let (code, result) = json_response(app, submit(&id, &query, publisher)).await;
        assert_eq!(code, StatusCode::OK, "{result}");
        assert_eq!(result["active"], true);
        assert_eq!(
            result["deployment"]["result"]["graphs"]["knowledge"]["outcome"],
            "query_only"
        );
        let after = ledger();
        let receipt = format!("/cluster/deployments/{id}");
        for token in [publisher, editor] {
            for request in [get_request(&receipt, token), submit(&id, &query, token)] {
                let (code, observed) = json_response(app, request).await;
                if token == publisher {
                    assert_eq!(code, StatusCode::OK, "{observed}");
                    assert_eq!(observed["deployment"], result["deployment"]);
                } else {
                    assert_forbidden(code, observed, "another deployer's receipt");
                }
                assert_eq!(ledger(), after);
            }
        }
        // Keep each successful proposal as the base for the next one, so
        // each delegate changes only the resource it has permission to edit.
        let replace = |file: &str, from: &str, to: &str| {
            let path = root.join(file);
            let original = fs::read_to_string(&path).unwrap();
            assert!(original.contains(from));
            fs::write(path, original.replace(from, to)).unwrap();
        };
        replace(
            "people.gq",
            "query find_person",
            "// new query\nquery find_person",
        );
        let snapshot = || get_request("/graphs/knowledge/snapshot", publisher);
        assert_eq!(
            json_response(app, snapshot()).await.0,
            StatusCode::FORBIDDEN
        );
        for (token, file, from, to) in [
            (
                editor,
                "policy.yaml",
                "[reader]",
                "[reader, principal:publisher]",
            ),
            (
                infrastructure,
                "cluster.yaml",
                "kind: mock",
                "kind: mock\n      model: mock:second",
            ),
        ] {
            replace(file, from, to);
            let proposal = omnigraph_cluster::capture_deployment(root).unwrap();
            let next = status(app, None).await.0.next_deployment_id();
            let (code, plan) = json_response(app, preview(&proposal, token)).await;
            assert_eq!(code, StatusCode::OK, "{plan}");
            assert_eq!(plan["ok"], true, "{plan}");
            let (code, applied) = json_response(app, submit(&next, &proposal, token)).await;
            assert_eq!(code, StatusCode::OK, "{applied}");
            assert_eq!(applied["active"], true, "{applied}");
            assert_eq!(applied["deployment"]["result"]["id"], next);
            assert_eq!(
                applied["deployment"]["result"]["input_digest"],
                plan["input_digest"]
            );
            assert_eq!(json_response(app, snapshot()).await.0, StatusCode::OK);
        }
    }

    async fn changes_over_time(root: &Path, app: &Router, db: &Omnigraph) {
        use serde_json::json;

        // Groups cannot be empty. The operator already has every action used
        // here, so only the member's effective grants and protection vary.
        let deploy = async |groups: &[&str], protected: &[&str], warning: Option<&str>| {
            let before = branch_heads(db).await;
            let members = |group| {
                if groups.contains(&group) {
                    "operator, member"
                } else {
                    "operator"
                }
            };
            let policy = format!(
                "version: 1
groups:
  admins: [operator]
  readers: [{}]
  creators: [{}]
  exporters: [{}]
  alternate: [{}]
protected_branches: [{}]
rules:
  - id: admins
    allow: {{actors: {{group: admins}}, actions: [schema_apply, read, change, export, branch_create, branch_delete]}}
  - id: readers
    allow: {{actors: {{group: readers}}, actions: [read], branch_scope: unprotected}}
  - id: creators
    allow: {{actors: {{group: creators}}, actions: [branch_create], target_branch_scope: unprotected}}
  - id: exporters
    allow: {{actors: {{group: exporters}}, actions: [export], branch_scope: unprotected}}
  - id: alternate
    allow: {{actors: {{group: alternate}}, actions: [export], branch_scope: unprotected}}
",
                members("readers"), members("creators"), members("exporters"),
                members("alternate"), protected.join(", ")
            );
            let engine =
                omnigraph_policy::PolicyEngine::load_graph_from_source(&policy, "knowledge")
                    .unwrap();
            assert_eq!(
                engine.indirect_read().unwrap().map(|witness| witness.actor),
                warning,
                "static advisory for {groups:?}"
            );
            fs::write(root.join("policy.yaml"), policy).unwrap();
            let deployment = omnigraph_cluster::capture_deployment(root).unwrap();
            let (next, _, _) = status(app, None).await;
            let (code, result) = json_response(
                app,
                submit(&next.next_deployment_id(), &deployment, "operator-token"),
            )
            .await;
            assert_eq!(code, StatusCode::OK, "{result}");
            assert_eq!(result["active"], true, "{result}");
            assert_eq!(before, branch_heads(db).await, "policy change moved a head");
        };
        let post = |actor: &str, path: &str, body: Value| {
            Request::post(format!("/graphs/knowledge/{path}"))
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .header("authorization", format!("Bearer {actor}-token"))
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap()
        };
        let insert = async |name: &str| {
            let request = post(
                "operator",
                "mutate",
                json!({
                    "query": "query add($name: String) { insert Person { name: $name } }",
                    "name": "add", "params": {"name": name}
                }),
            );
            let (code, body) = json_response(app, request).await;
            assert_eq!(code, StatusCode::OK, "{body}");
            let commit = body["commit"]["graph_commit_id"]
                .as_str()
                .unwrap()
                .to_owned();
            assert_eq!(branch_heads(db).await["main"], commit);
            commit
        };

        deploy(&["readers", "creators"], &["main"], Some("member")).await;
        let initial = insert("Alice").await;
        enum Operation {
            Query,
            Create,
            Export,
        }
        use Operation::*;

        let observe = async |stage: &str,
                             actor: &str,
                             operation: Operation,
                             branch: &str,
                             expected: Option<&str>| {
            let mut heads = branch_heads(db).await;
            let (action, endpoint, payload) = match operation {
                Query => (
                    "query",
                    "query",
                    json!({
                        "query": "query people() { match { $p: Person } return { $p.name } }",
                        "name": "people", "branch": branch
                    }),
                ),
                Create => ("create", "branches", json!({"name":branch, "from":"main"})),
                Export => (
                    "export",
                    "export",
                    json!({"branch":branch, "type_names":["Person"]}),
                ),
            };
            let (code, body) = json_response(app, post(actor, endpoint, payload)).await;
            let snapshot = if let Some(commit) = expected {
                assert_eq!(code, StatusCode::OK, "{stage} {action}: {body}");
                match operation {
                    Create => {
                        assert_eq!(body["from_commit_id"], commit);
                        assert!(heads.insert(branch.into(), commit.into()).is_none());
                    }
                    Query => {
                        assert_eq!(body["graph_commit_id"], commit);
                        let mut rows: Vec<_> = body["rows"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|row| row["p.name"].as_str().unwrap())
                            .collect();
                        rows.sort_unstable();
                        if commit == initial {
                            assert_eq!(rows, ["Alice"]);
                        } else {
                            assert_eq!(rows, ["Alice", "Bob"]);
                        }
                    }
                    Export => {
                        // Export has no commit envelope. The one original row
                        // must be the entire JSONL body at the retained head.
                        assert_eq!(body["type"], "Person");
                        assert_eq!(body["data"]["name"], "Alice");
                    }
                }
                assert_eq!(heads[branch], commit);
                if heads[branch] == initial {
                    "initial"
                } else {
                    "advanced"
                }
            } else {
                assert_forbidden(code, body, action);
                "-"
            };
            assert_eq!(heads, branch_heads(db).await, "{stage} {action}");
            let decision = if code.is_success() { "allow" } else { "deny" };
            println!("OMNIGRAPH_TRACE {stage} {actor} {action}-{branch} {decision} {snapshot}");
        };
        let original = Some(initial.as_str());
        observe("initial", "member", Query, "main", None).await;
        observe("initial", "member", Create, "scratch", original).await;
        observe("initial", "member", Query, "scratch", original).await;
        let advanced = insert("Bob").await;
        assert_ne!(initial, advanced);
        observe("advanced", "operator", Query, "main", Some(&advanced)).await;
        observe("advanced", "member", Query, "scratch", original).await;

        deploy(&["readers"], &["main"], None).await;
        observe("revoked", "member", Create, "again", None).await;
        observe("revoked", "member", Query, "main", None).await;
        observe("revoked", "member", Query, "scratch", original).await;
        deploy(&["readers"], &["main", "scratch"], None).await;
        observe("reclassified", "member", Query, "scratch", None).await;
        deploy(&["readers"], &["main"], None).await;
        observe("restored", "member", Query, "scratch", original).await;
        deploy(&["exporters"], &["main"], None).await;
        observe("export-only", "member", Query, "scratch", None).await;
        observe("export-only", "member", Export, "scratch", original).await;
        deploy(&["alternate"], &["main"], None).await;
        observe("alternate", "member", Export, "scratch", original).await;
        deploy(&[], &["main"], None).await;
        observe("removed", "member", Query, "scratch", None).await;
        observe("removed", "member", Export, "scratch", None).await;

        // Creation and observation can also be authorized at different
        // times. Neither policy grants both actions to this member.
        deploy(&["creators"], &["main"], None).await;
        observe("blind", "member", Create, "sealed", Some(&advanced)).await;
        observe("blind", "member", Query, "sealed", None).await;
        deploy(&["readers"], &["main"], None).await;
        observe("later", "member", Query, "main", None).await;
        observe("later", "member", Query, "sealed", Some(&advanced)).await;

        // The grant follows the name's current class. An operator can
        // publish a different snapshot by reusing that name.
        observe("retained", "member", Query, "scratch", original).await;
        let mut heads = branch_heads(db).await;
        let delete = Request::delete("/graphs/knowledge/branches/scratch")
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .header("authorization", "Bearer operator-token")
            .body(Body::empty())
            .unwrap();
        let (code, body) = json_response(app, delete).await;
        assert_eq!(code, StatusCode::OK, "{body}");
        assert_eq!(body["name"], "scratch");
        assert_eq!(heads.remove("scratch").as_deref(), original);
        assert_eq!(branch_heads(db).await, heads);
        observe("reused", "operator", Create, "scratch", Some(&advanced)).await;
        observe("reused", "member", Query, "scratch", Some(&advanced)).await;

        // The reused fork inherits both main commits. A saved cursor pins
        // progress, never permission to read the next commit.
        let heads = branch_heads(db).await;
        let poll = async |position: &str| {
            let path = format!("/graphs/knowledge/changes?branch=scratch&limit=1&{position}");
            json_response(app, get_request(&path, "member-token")).await
        };
        let read = async |stage: &str, position: &str, expected: &str| {
            let (code, body) = poll(position).await;
            assert_eq!(code, StatusCode::OK, "{stage}: {body}");
            let page: omnigraph_server::api::ChangeFeedOutput =
                serde_json::from_value(body).unwrap();
            assert!(page.next_page_token.is_none());
            assert_eq!(page.blocks.len(), 1);
            let block = &page.blocks[0];
            assert_eq!(block.cause.authored_branch, "main");
            assert_eq!(block.cause.graph_commit_id, expected);
            assert_eq!(block.changes.len(), 1);
            let snapshot = if block.cause.graph_commit_id == initial {
                assert_eq!(block.changes[0].id, "Alice");
                assert_eq!(page.caught_up, Some(false));
                "initial"
            } else {
                assert_eq!(block.changes[0].id, "Bob");
                assert_eq!(page.caught_up, Some(true));
                "advanced"
            };
            println!("OMNIGRAPH_TRACE {stage} member feed-scratch allow {snapshot}");
            page.cursor.unwrap()
        };
        deploy(&["readers"], &[], None).await;
        let cursor = read("feed-open", "start=beginning", &initial).await;
        let resume = format!("cursor={cursor}");
        deploy(&["readers"], &["main"], None).await;
        // The requested branch remains readable while main is protected.
        let (code, now) = poll("start=now").await;
        assert_eq!(code, StatusCode::OK, "{now}");
        assert_eq!(now["caught_up"], true);
        assert_eq!(now["blocks"], json!([]));
        let (code, body) = poll(&resume).await;
        for field in ["blocks", "cursor", "next_page_token", "caught_up"] {
            assert!(body.get(field).is_none(), "{body}");
        }
        assert_forbidden(code, body, "feed after source revocation");
        println!("OMNIGRAPH_TRACE feed-revoked member feed-scratch deny -");
        deploy(&["readers"], &[], None).await;
        let next = read("feed-restored", &resume, &advanced).await;
        assert_eq!(now["cursor"], next);
        assert_eq!(branch_heads(db).await, heads);
    }

    let temp = tempfile::tempdir().unwrap();
    fs::write(
        temp.path().join("people.pg"),
        "node Person { name: String @key }\n",
    )
    .unwrap();
    fs::write(
        temp.path().join("peer.pg"),
        "node Peer { name: String @key }\n",
    )
    .unwrap();
    fs::write(temp.path().join("people.gq"), "query find_person($name: String) { match { $p: Person, $p.name = $name } return { $p.name } }\n").unwrap();
    fs::write(temp.path().join("policy.yaml"), "version: 1\ngroups:\n  admins: [operator]\n  readers: [reader]\nrules:\n  - id: admins\n    allow:\n      actors: { group: admins }\n      actions: [schema_apply, read, invoke_query]\n  - id: readers\n    allow:\n      actors: { group: readers }\n      actions: [read]\n").unwrap();
    fs::write(temp.path().join("cluster-policy.yaml"), "version: 1\ngroups:\n  admins: [operator]\nrules:\n  - id: manage\n    allow:\n      actors: { group: admins }\n      actions: [config_manage]\n").unwrap();
    fs::write(temp.path().join("cluster.yaml"), "version: 1\ngraphs:\n  knowledge:\n    schema: ./people.pg\n    queries:\n      find_person:\n        file: ./people.gq\n  peer:\n    schema: ./peer.pg\npolicies:\n  access:\n    file: ./policy.yaml\n    applies_to: [knowledge, peer]\n  management:\n    file: ./cluster-policy.yaml\n    applies_to: [cluster]\n").unwrap();
    if mode == "delegated" {
        fs::write(
            temp.path().join("cluster-policy.yaml"),
            r#"version: 1
groups:
  admins: [operator]
  publishers: [principal:publisher, editor, infrastructure]
  editors: [editor]
  operators: [infrastructure]
rules:
  - id: manage
    allow: { actors: { group: admins }, actions: [config_manage] }
  - id: publish
    allow: { actors: { group: publishers }, actions: [deploy] }
  - id: edit
    allow: { actors: { group: editors }, actions: [policy_manage] }
  - id: host
    allow: { actors: { group: operators }, actions: [infrastructure_manage] }
"#,
        )
        .unwrap();
        let config = temp.path().join("cluster.yaml");
        let bound = fs::read_to_string(&config).unwrap().replace(
            "    schema: ./people.pg\n",
            "    schema: ./people.pg\n    embedding_provider: selected\n",
        );
        fs::write(
            config,
            format!("{bound}providers:\n  embedding:\n    selected:\n      kind: mock\n"),
        )
        .unwrap();
    }
    if mode == "journey" {
        let policy = temp.path().join("policy.yaml");
        fs::write(
            &policy,
            fs::read_to_string(&policy)
                .unwrap()
                .replace("[operator]", "[operator, delegate]"),
        )
        .unwrap();
        let management = temp.path().join("cluster-policy.yaml");
        let source = fs::read_to_string(&management)
            .unwrap()
            .replace("groups:\n", "groups:\n  publishers: [delegate]\n");
        fs::write(
            management,
            source + "  - id: publish\n    allow: { actors: { group: publishers }, actions: [deploy] }\n",
        ).unwrap();
    }
    if mode.starts_with("superseded_") {
        let policy = fs::read_to_string(temp.path().join("policy.yaml")).unwrap();
        fs::write(
            temp.path().join("policy.yaml"),
            policy.replace(
                "[schema_apply, read, invoke_query]",
                "[schema_apply, read, invoke_query, maintain, branch_create]",
            ),
        )
        .unwrap();
    }
    if mode == "merge" {
        let policy = fs::read_to_string(temp.path().join("policy.yaml")).unwrap();
        fs::write(temp.path().join("policy.yaml"), policy.replace("[schema_apply, read, invoke_query]", "[schema_apply, read, invoke_query, change, branch_create, branch_merge, branch_delete]")).unwrap();
    }
    apply_cluster_fixture(temp.path()).await;
    let mut settings = cluster_settings(temp.path()).await.unwrap();
    settings
        .cluster_admission
        .take()
        .unwrap()
        .release_after_settlement()
        .await
        .unwrap();
    let ServerConfigMode::Multi {
        mut graphs,
        config_path,
        server_policy,
        ..
    } = settings.mode;
    if mode == "blocked_peer" {
        fs::rename(
            applied_graph_path(temp.path(), "peer"),
            temp.path().join("peer-backup"),
        )
        .unwrap();
    } else if mode == "missing_peer" {
        // An embedding supplied an incomplete registry: refuse deletion before
        // touching the managed root rather than fail activation after purge.
        graphs.retain(|graph| graph.graph_id != "peer");
    }
    let mut tokens = vec![
        ("operator".into(), "operator-token".into()),
        ("reader".into(), "reader-token".into()),
    ];
    if mode == "temporal" {
        tokens.push(("member".into(), "member-token".into()));
    }
    if mode == "journey" {
        tokens.push(("delegate".into(), "delegate-token".into()));
    }
    let signed = (mode == "delegated").then(|| {
        tokens.push(("infrastructure".into(), "infrastructure-token".into()));
        tokens.push(("editor".into(), "editor-token".into()));
        data_tokens::DataTokens::new()
    });
    let state = omnigraph_server::open_multi_graph_state(
        graphs,
        tokens,
        server_policy.as_ref(),
        config_path,
        false,
    )
    .await
    .unwrap();
    let state = if let Some(signed) = &signed {
        state.with_data_token_trust(signed.trust.clone())
    } else if mode == "superseded_lookup" {
        state.with_operation_settings(omnigraph_server::OperationSettings {
            enabled: true,
            ..Default::default()
        })
    } else {
        state
    };
    let app = build_app(state.clone());
    let key = GraphKey::cluster(GraphId::try_from("knowledge").unwrap());
    let RegistryLookup::Ready(original) = state.routing().registry.get(&key) else {
        panic!("ready")
    };
    let original_engine = Arc::clone(&original.engine);
    let original_contract = original_engine.schema_contract_digest();
    let before = fs::read(temp.path().join("__cluster/state.json")).unwrap();
    let boot_ledger: serde_json::Value = serde_json::from_slice(&before).unwrap();
    let boot_id = boot_ledger["deployment_results"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        !status(&app, Some(&boot_id)).await.1,
        "generic construction does not attest deployment bindings"
    );
    assert_eq!(
        fs::read(temp.path().join("__cluster/state.json")).unwrap(),
        before,
        "boot observation does not rewrite the durable receipt"
    );
    let (code, _) = json_response(&app, get_request("/cluster/deployments", "reader-token")).await;
    assert_eq!(code, StatusCode::FORBIDDEN);
    let (initial_status, _, _) = status(&app, None).await;
    let id = initial_status.next_deployment_id();

    if let Some(signed) = signed {
        Box::pin(delegated(temp.path(), &app, &signed)).await;
        return;
    }

    if mode == "temporal" {
        Box::pin(changes_over_time(temp.path(), &app, &original_engine)).await;
        return;
    }

    if mode.starts_with("superseded_") {
        let post = |path: &str, body: Value| {
            Request::post(path)
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .header("authorization", "Bearer operator-token")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&body).unwrap()))
                .unwrap()
        };
        let lock_observation = mode == "superseded_lock";
        let preview = mode == "superseded_preview";
        let candidate = omnigraph_cluster::capture_deployment(temp.path()).unwrap();
        let observe = || {
            if preview {
                post(
                    "/cluster/plan",
                    serde_json::json!({"deployment": candidate}),
                )
            } else if lock_observation {
                get_request("/cluster/deployments", "operator-token")
            } else {
                get_request(
                    "/graphs/knowledge/operations/01ARZ3NDEKTSV4RRFFQ69G5FAV",
                    "operator-token",
                )
            }
        };
        let (status, body) = json_response(&app, observe()).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let write_peer = |name| post("/graphs/peer/branches", serde_json::json!({"name": name}));
        let (status, body) = json_response(&app, write_peer("healthy")).await;
        assert_eq!(status, StatusCode::OK, "{body}");

        // Change one exact control object. The peer graph remains writable
        // until this process acts on the observed replacement.
        let object = if lock_observation {
            "lock.json"
        } else if preview {
            "state.json"
        } else {
            "operations.json"
        };
        let path = temp.path().join("__cluster").join(object);
        let mut value: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        let replacement = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
        if lock_observation {
            value["lock_id"] = serde_json::json!(replacement);
        } else {
            let generation = value["admission_stamp"]["generation"].as_u64().unwrap();
            value["admission_stamp"] = serde_json::json!({
                "lock_id": replacement, "generation": generation + 1
            });
        }
        fs::write(path, serde_json::to_vec(&value).unwrap()).unwrap();

        let (status, answer) = json_response(&app, observe()).await;
        if lock_observation {
            assert_eq!(status, StatusCode::OK, "{answer}");
            assert_eq!(answer["status"]["lock_id"], replacement);
            assert_eq!(answer["active"], false);
        } else {
            assert_eq!(status, StatusCode::CONFLICT, "{answer}");
            assert_eq!(answer["code"], "conflict");
            assert!(
                answer["error"]
                    .as_str()
                    .unwrap()
                    .contains("cluster_admission_superseded"),
                "{answer}"
            );
        }
        let (status, peer) = json_response(&app, write_peer("displaced")).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{peer}");
        assert!(state.operation_runtime().snapshot().startup_uncertain);
        return;
    }

    if mode == "catalogue" {
        let config_path = temp.path().join("cluster.yaml");
        let original_config = fs::read_to_string(&config_path).unwrap();
        let policy_path = temp.path().join("catalogue.policy.yaml");
        let policy_for = |actor: &str| {
            format!(
                "version: 1\ngroups:\n  readers: [{actor}]\nrules:\n  - id: catalogue-read\n    allow:\n      actors: {{group: readers}}\n      actions: [read]\n"
            )
        };
        let catalogue_binding =
            "  catalogue:\n    file: ./catalogue.policy.yaml\n    applies_to: [graph.og_catalog]\n";
        let original_inventory = state.routing().registry.len();
        for change in ["install", "unrelated", "update", "remove"] {
            match change {
                "install" => {
                    fs::write(&policy_path, policy_for("reader")).unwrap();
                    fs::write(
                        &config_path,
                        format!("{original_config}{catalogue_binding}"),
                    )
                    .unwrap();
                }
                "unrelated" => {
                    let query_path = temp.path().join("people.gq");
                    let query = fs::read_to_string(&query_path).unwrap();
                    fs::write(query_path, format!("{query}\n// unrelated query update\n")).unwrap();
                }
                "update" => fs::write(&policy_path, policy_for("operator")).unwrap(),
                "remove" => fs::write(&config_path, &original_config).unwrap(),
                _ => unreachable!(),
            }
            let deployment = omnigraph_cluster::capture_deployment(temp.path()).unwrap();
            let (current, _, _) = status(&app, None).await;
            let id = current.next_deployment_id();
            let ledger_before = fs::read(temp.path().join("__cluster/state.json")).unwrap();
            let (code, refusal) =
                json_response(&app, submit(&id, &deployment, "reader-token")).await;
            assert_eq!(code, StatusCode::FORBIDDEN, "{refusal}");
            assert_eq!(
                fs::read(temp.path().join("__cluster/state.json")).unwrap(),
                ledger_before
            );
            let (code, receipt) =
                json_response(&app, submit(&id, &deployment, "operator-token")).await;
            assert_eq!(code, StatusCode::OK, "{change}: {receipt}");
            assert_eq!(
                receipt["deployment"]["result"]["converged"], true,
                "{receipt}"
            );
            assert_eq!(receipt["active"], true, "{receipt}");
            assert_eq!(state.routing().registry.len(), original_inventory);
            assert!(
                !fs::read_dir(temp.path().join("graphs"))
                    .unwrap()
                    .any(|entry| entry
                        .unwrap()
                        .file_name()
                        .to_string_lossy()
                        .starts_with("og_catalog."))
            );
            // Without its bound policy the catalogue denies every token, as
            // any graph without a policy does.
            for (token, allowed) in [
                ("reader-token", !matches!(change, "update" | "remove")),
                ("operator-token", change == "update"),
            ] {
                let (code, body) =
                    json_response(&app, get_request("/graphs/og_catalog/schema", token)).await;
                assert_eq!(
                    code,
                    if allowed {
                        StatusCode::OK
                    } else {
                        StatusCode::FORBIDDEN
                    },
                    "{change}: {token}: {body}"
                );
                let request = Request::post("/graphs/og_catalog/query")
                    .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                    .header("authorization", format!("Bearer {token}"))
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"query":"query catalogue() { match { $e: @Engine } return { $e.version } }"}"#))
                    .unwrap();
                let (code, body) = json_response(&app, request).await;
                assert_eq!(
                    code,
                    if allowed {
                        StatusCode::OK
                    } else {
                        StatusCode::FORBIDDEN
                    },
                    "{change}: {token}: {body}"
                );
            }
            let snapshot = omnigraph_cluster::read_deployment_serving_snapshot(
                &format!("file://{}", temp.path().display()),
                &[],
            )
            .await
            .unwrap();
            let policy = snapshot.policies.iter().find(|policy| {
                policy
                    .applies_to
                    .iter()
                    .any(|binding| binding == "graph.og_catalog")
            });
            assert_eq!(policy.is_some(), change != "remove");
        }
        return;
    }
    if mode == "merge" {
        use omnigraph::seams::catalog::BRANCH_MERGE_POST_AUTHORITY_CAPTURE;
        struct RequestHold {
            thread: std::thread::ThreadId,
            hold: Arc<omnigraph::seams::Hold>,
        }
        impl omnigraph::seams::Behavior for RequestHold {
            fn uninstalling(&self) {
                self.hold.release();
            }
        }
        impl omnigraph::seams::Decide for RequestHold {
            fn decide(&self, name: &'static str) -> omnigraph::seams::Decision {
                if std::thread::current().id() == self.thread {
                    omnigraph::seams::Decide::decide(self.hold.as_ref(), name)
                } else {
                    omnigraph::seams::Decision::Pass
                }
            }
        }
        original_engine
            .branch_create_as("feature", Some("operator"))
            .await
            .unwrap();
        omnigraph::Session::from_defaults(Arc::clone(&original_engine), Default::default())
            .mutate_as(
                "feature",
                "query add() { replace Person { name: \"Merged\" } }",
                "add",
                &Default::default(),
                Some("operator"),
            )
            .await
            .unwrap();
        let merge_request = Request::post("/graphs/knowledge/branches/merge")
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .header("authorization", "Bearer operator-token")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"source":"feature","delete_branch":true}"#))
            .unwrap();
        let merger_app = app.clone();
        let (start, started) = std::sync::mpsc::channel();
        let merger = std::thread::spawn(move || {
            started.recv().unwrap();
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async move { json_response(&merger_app, merge_request).await })
        });
        let hold = Arc::new(omnigraph::seams::Hold::default());
        let guard = BRANCH_MERGE_POST_AUTHORITY_CAPTURE.install(Arc::new(RequestHold {
            thread: merger.thread().id(),
            hold: Arc::clone(&hold),
        }));
        start.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            while !hold.reached() {
                assert!(
                    !merger.is_finished(),
                    "merge must retain its shared schema gate"
                );
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        // A schema plan observes the accepted contract while this merge owns
        // the shared schema gate. It must not queue an exclusive graph open.
        let schema_path = temp.path().join("people.pg");
        let original_source = fs::read_to_string(&schema_path).unwrap();
        fs::write(
            &schema_path,
            "node Person { name: String @key bio: String? }\n",
        )
        .unwrap();
        let candidate = omnigraph_cluster::capture_deployment(temp.path()).unwrap();
        // Response delivery can precede the producer's final observer drop on
        // another worker. Settle read owners before comparing stable snapshots;
        // the held merge's write and response owners must remain charged.
        let settled_owners = || async {
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let owners = state.operation_runtime().snapshot();
                    if owners.active_reads == 0 {
                        return owners;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("completed read producers must release their observers")
        };
        let owners_before_plan = settled_owners().await;
        let plan_request = preview(&candidate, "operator-token");
        let (code, plan) =
            tokio::time::timeout(Duration::from_secs(5), json_response(&app, plan_request))
                .await
                .expect("schema planning must finish while the merge remains held");
        assert_eq!(code, StatusCode::OK, "{plan}");
        assert_eq!(plan["input_digest"], candidate.input_digest().unwrap());
        assert_eq!(
            plan["ok"], false,
            "the live feature branch still prevents schema apply"
        );
        assert!(
            plan["diagnostics"]
                .as_array()
                .unwrap()
                .iter()
                .any(|diagnostic| {
                    diagnostic["code"] == "schema_preflight_failed"
                        && diagnostic["message"]
                            .as_str()
                            .unwrap()
                            .contains("requires only main")
                }),
            "{plan}"
        );
        assert!(
            plan["changes"].as_array().unwrap().iter().any(|change| {
                change["resource"] == "schema.knowledge" && change["migration"].is_object()
            }),
            "{plan}"
        );
        assert_eq!(settled_owners().await, owners_before_plan);
        assert!(
            !merger.is_finished(),
            "planning must not release the parked writer"
        );
        assert!(!hold.timed_out());
        assert_eq!(
            fs::read(temp.path().join("__cluster/state.json")).unwrap(),
            before
        );
        assert_eq!(original_engine.schema_contract_digest(), original_contract);
        let RegistryLookup::Ready(after_plan) = state.routing().registry.get(&key) else {
            panic!("planning must leave graph admission ready");
        };
        assert!(
            Arc::ptr_eq(&original, &after_plan),
            "planning must preserve the installed binding"
        );
        let (code, _) = tokio::time::timeout(
            Duration::from_secs(5),
            json_response(
                &app,
                get_request("/graphs/knowledge/snapshot", "operator-token"),
            ),
        )
        .await
        .expect("graph reads stay admitted during planning and the held merge");
        assert_eq!(code, StatusCode::OK);
        fs::write(&schema_path, original_source).unwrap();
        fs::write(temp.path().join("people.gq"), "// query-only deployment\nquery find_person($name: String) { match { $p: Person, $p.name = $name } return { $p.name } }\n").unwrap();
        let deployment = omnigraph_cluster::capture_deployment(temp.path()).unwrap();
        let deploy_app = app.clone();
        let request = submit(&id, &deployment, "operator-token");
        let deployer = tokio::spawn(async move { json_response(&deploy_app, request).await });
        tokio::time::timeout(Duration::from_secs(5), async {
            while !matches!(
                state.routing().registry.get(&key),
                RegistryLookup::Transitioning(_)
            ) {
                assert!(
                    !deployer.is_finished(),
                    "deployment must reach closure before the merge finishes"
                );
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("preview must not queue an exclusive graph open ahead of admission closure");
        assert_eq!(
            fs::read(temp.path().join("__cluster/state.json")).unwrap(),
            before
        );
        assert!(!deployer.is_finished());
        assert_eq!(
            json_response(
                &app,
                get_request("/graphs/knowledge/snapshot", "operator-token")
            )
            .await
            .0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            json_response(&app, get_request("/graphs/peer/snapshot", "operator-token"))
                .await
                .0,
            StatusCode::OK
        );
        hold.release();
        let (code, merge) = tokio::task::spawn_blocking(move || merger.join().unwrap())
            .await
            .unwrap();
        assert_eq!(code, StatusCode::OK, "{merge}");
        assert!(!hold.timed_out());
        drop(guard);
        let (code, applied) = deployer.await.unwrap();
        assert_eq!(code, StatusCode::OK, "{applied}");
        assert_eq!(applied["active"], true);
        assert_eq!(
            applied["deployment"]["result"]["graphs"]["knowledge"]["outcome"],
            "query_only"
        );
        assert_eq!(original_engine.schema_contract_digest(), original_contract);
        let RegistryLookup::Ready(view) = state.routing().registry.get(&key) else {
            panic!("ready");
        };
        assert!(
            view.queries
                .as_ref()
                .unwrap()
                .lookup("find_person")
                .unwrap()
                .source
                .starts_with("// query-only deployment")
        );
        return;
    }
    fs::write(
        temp.path().join("people.pg"),
        "node Person { name: String @key bio: String? }\n",
    )
    .unwrap();
    fs::write(temp.path().join("people.gq"), "query find_person($name: String) { match { $p: Person, $p.name = $name } return { $p.name, $p.bio } }\n").unwrap();
    let deployment = omnigraph_cluster::capture_deployment(temp.path()).unwrap();
    if mode == "acceptance" {
        use omnigraph_cluster::seams::catalog::{
            DEPLOYMENT_AFTER_ACCEPTANCE, DEPLOYMENT_AFTER_RESULT, DEPLOYMENT_BEFORE_ACCEPTANCE,
        };
        struct ScopedHold {
            prefix: String,
            hold: Arc<omnigraph::seams::Hold>,
        }
        impl omnigraph::seams::Behavior for ScopedHold {
            fn uninstalling(&self) {
                self.hold.release();
            }
        }
        impl omnigraph::seams::Decide for ScopedHold {
            fn decide(&self, name: &'static str) -> omnigraph::seams::Decision {
                if std::thread::current()
                    .name()
                    .is_some_and(|name| name == self.prefix)
                {
                    omnigraph::seams::Decide::decide(self.hold.as_ref(), name)
                } else {
                    omnigraph::seams::Decision::Pass
                }
            }
        }
        async fn reached(hold: &omnigraph::seams::Hold) {
            tokio::time::timeout(Duration::from_secs(10), async {
                while !hold.reached() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("owned executor must reach its next boundary");
        }
        let plan_request = |token: &str| preview(&deployment, token);
        let (code, plan) = json_response(&app, plan_request("operator-token")).await;
        assert_eq!(code, StatusCode::OK, "{plan}");
        assert_eq!(plan["ok"], true, "{plan}");
        assert!(
            plan["input_digest"]
                .as_str()
                .is_some_and(|digest| !digest.is_empty())
        );
        assert!(
            plan["changes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|change| change.get("migration").is_some())
        );
        assert_eq!(
            json_response(&app, plan_request("reader-token")).await.0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            fs::read(temp.path().join("__cluster/state.json")).unwrap(),
            before
        );
        assert_eq!(original_engine.schema_contract_digest(), original_contract);
        assert!(matches!(
            state.routing().registry.get(&key),
            RegistryLookup::Ready(_)
        ));

        let prefix = format!("deployment-{}", initial_status.ledger_id);
        let before_acceptance = Arc::new(omnigraph::seams::Hold::default());
        let after_acceptance = Arc::new(omnigraph::seams::Hold::default());
        let after_result = Arc::new(omnigraph::seams::Hold::default());
        let guards = [
            DEPLOYMENT_BEFORE_ACCEPTANCE.install(Arc::new(ScopedHold {
                prefix: prefix.clone(),
                hold: Arc::clone(&before_acceptance),
            })),
            DEPLOYMENT_AFTER_ACCEPTANCE.install(Arc::new(ScopedHold {
                prefix: prefix.clone(),
                hold: Arc::clone(&after_acceptance),
            })),
            DEPLOYMENT_AFTER_RESULT.install(Arc::new(ScopedHold {
                prefix: prefix.clone(),
                hold: Arc::clone(&after_result),
            })),
        ];
        let request_app = app.clone();
        let request = submit(&id, &deployment, "operator-token");
        let (response, mut received) = tokio::sync::oneshot::channel();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let server = std::thread::spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_name(prefix)
                .enable_all()
                .build()
                .unwrap()
                .block_on(async move {
                    let reply = support::json_response(&request_app, request).await;
                    response.send(reply).unwrap();
                    let _ = stopped.await;
                });
        });
        reached(&before_acceptance).await;
        assert!(matches!(
            received.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        let path = format!("/cluster/deployments/{id}");
        let (code, preparing) = json_response(&app, get_request(&path, "operator-token")).await;
        assert_eq!(code, StatusCode::OK, "{preparing}");
        assert_eq!(preparing["deployment"]["status"], "not_recorded");
        assert_eq!(preparing["in_progress"], true);
        assert_eq!(
            fs::read(temp.path().join("__cluster/state.json")).unwrap(),
            before
        );
        before_acceptance.release();
        reached(&after_acceptance).await;
        let (code, accepted) = tokio::time::timeout(Duration::from_secs(5), received)
            .await
            .expect("HTTP acceptance must not wait for graph effects or activation")
            .unwrap();
        assert_eq!(code, StatusCode::ACCEPTED, "{accepted}");
        assert_eq!(accepted["deployment"]["status"], "outstanding");
        assert_eq!(accepted["deployment"]["id"], id);
        assert_eq!(accepted["deployment"]["input_digest"], plan["input_digest"]);
        assert_eq!(accepted["active"], false);
        assert_eq!(accepted["in_progress"], true);
        let (_, running) = json_response(&app, get_request(&path, "operator-token")).await;
        assert_eq!(running["deployment"]["status"], "outstanding");
        assert_eq!(running["deployment"]["input_digest"], plan["input_digest"]);
        assert_eq!(running["in_progress"], true);
        assert!(running.get("status").is_none());
        assert_eq!(
            json_response(&app, submit(&id, &deployment, "operator-token"))
                .await
                .0,
            StatusCode::CONFLICT
        );
        assert_eq!(
            json_response(&app, plan_request("operator-token")).await.0,
            StatusCode::CONFLICT
        );
        after_acceptance.release();
        reached(&after_result).await;
        let (_, completing) = json_response(&app, get_request(&path, "operator-token")).await;
        assert_eq!(completing["deployment"]["status"], "complete");
        assert_eq!(completing["active"], false);
        assert_eq!(
            completing["in_progress"], true,
            "durable result precedes activation"
        );
        after_result.release();
        let final_receipt = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let (_, receipt) = json_response(&app, get_request(&path, "operator-token")).await;
                if receipt["in_progress"] == false {
                    break receipt;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(final_receipt["active"], true, "{final_receipt}");
        assert_eq!(final_receipt["deployment"]["result"]["id"], id);
        assert_eq!(
            final_receipt["deployment"]["result"]["input_digest"],
            plan["input_digest"]
        );
        assert!(!state.operation_runtime().snapshot().closed);
        assert!(
            !before_acceptance.timed_out()
                && !after_acceptance.timed_out()
                && !after_result.timed_out()
        );
        stop.send(()).unwrap();
        tokio::task::spawn_blocking(move || server.join().unwrap())
            .await
            .unwrap();
        drop(guards);
        return;
    }
    let (code, _) = json_response(&app, submit(&id, &deployment, "reader-token")).await;
    assert_eq!(code, StatusCode::FORBIDDEN);
    assert_eq!(
        fs::read(temp.path().join("__cluster/state.json")).unwrap(),
        before
    );

    if mode == "blocked_peer" {
        let (code, response) =
            json_response(&app, submit(&id, &deployment, "operator-token")).await;
        assert_eq!(code, StatusCode::OK, "{response}");
        assert_eq!(response["deployment"]["result"]["converged"], true);
        assert!(matches!(
            state.routing().registry.get(&key),
            RegistryLookup::Ready(_)
        ));
        let peer_key = GraphKey::cluster(GraphId::try_from("peer").unwrap());
        assert!(matches!(
            state.routing().registry.get(&peer_key),
            RegistryLookup::Blocked(_)
        ));
        assert!(!state.operation_runtime().snapshot().closed);
        assert_eq!(
            response["active"], true,
            "unrelated availability is not activation"
        );
        assert!(status(&app, Some(&id)).await.1);

        // Restore the graph at its achieved identity, still unavailable in the
        // registry. Preview must leave it untouched. The apply must claim main
        // before preparing its exact schema version and putting it into service.
        let peer = applied_graph_path(temp.path(), "peer");
        fs::rename(temp.path().join("peer-backup"), &peer).unwrap();
        let reader = Omnigraph::open_read_only(peer.to_str().unwrap())
            .await
            .unwrap();
        let main = || omnigraph::db::ReadTarget::branch("main");
        let version = reader.graph_manifest_version_of(main()).await.unwrap();
        let schema = "node Peer { name: String @key\n age: I32? }";
        fs::write(temp.path().join("peer.pg"), schema).unwrap();
        let restored = omnigraph_cluster::capture_deployment(temp.path()).unwrap();
        let plan_request = preview(&restored, "operator-token");
        let (code, plan) = json_response(&app, plan_request).await;
        assert_eq!(code, StatusCode::CONFLICT, "{plan}");
        assert!(
            plan["error"]
                .as_str()
                .unwrap()
                .contains("graph_unavailable")
        );
        assert_eq!(
            reader.graph_manifest_version_of(main()).await.unwrap(),
            version
        );
        let next_id = status(&app, None).await.0.next_deployment_id();
        let (code, result) =
            json_response(&app, submit(&next_id, &restored, "operator-token")).await;
        assert_eq!(code, StatusCode::OK, "{result}");
        assert_eq!(result["active"], true, "{result}");
        let RegistryLookup::Ready(view) = state
            .routing()
            .registry
            .get(&GraphKey::cluster(GraphId::try_from("peer").unwrap()))
        else {
            panic!("restored graph was not activated")
        };
        assert_eq!(view.engine.schema_source().as_str(), schema);
        assert_eq!(
            view.engine.graph_manifest_version_of(main()).await.unwrap(),
            version + 2
        );
        assert_eq!(
            view.engine.writer_admission(),
            boot_ledger["admission_stamp"]["generation"].as_u64()
        );
        return;
    }
    if mode == "missing_peer" {
        let config = fs::read_to_string(temp.path().join("cluster.yaml")).unwrap();
        fs::write(
            temp.path().join("cluster.yaml"),
            config
                .replace("  peer:\n    schema: ./peer.pg\n", "")
                .replace("[knowledge, peer]", "[knowledge]"),
        )
        .unwrap();
        let removal = omnigraph_cluster::capture_deployment(temp.path()).unwrap();
        let (code, response) = json_response(&app, submit(&id, &removal, "operator-token")).await;
        assert_eq!(code, StatusCode::CONFLICT, "{response}");
        assert!(
            response["error"]
                .as_str()
                .unwrap()
                .contains("absent from the serving registry")
        );
        assert!(applied_graph_path(temp.path(), "peer").exists());
        assert_eq!(
            fs::read(temp.path().join("__cluster/state.json")).unwrap(),
            before
        );
        assert!(!state.operation_runtime().snapshot().closed);
        assert_eq!(original_engine.schema_contract_digest(), original_contract);
        return;
    }

    // Runtime-only configuration is checked before creation or ledger acceptance.
    // A typo in a new graph's secret reference must not stop healthy service.
    let config = fs::read_to_string(temp.path().join("cluster.yaml")).unwrap();
    let missing_key = format!("OG_UNSET_LIVE_DEPLOYMENT_{}", initial_status.ledger_id);
    fs::write(
        temp.path().join("blocked.pg"),
        "node Blocked { name: String @key }\n",
    )
    .unwrap();
    let blocked_config = config
        .replace(
            "policies:\n",
            "  blocked:\n    schema: ./blocked.pg\n    embedding_provider: missing\npolicies:\n",
        )
        .replace("[knowledge, peer]", "[knowledge, peer, blocked]");
    fs::write(temp.path().join("cluster.yaml"), format!("{blocked_config}providers:\n  embedding:\n    missing:\n      kind: openai-compatible\n      api_key: ${{{missing_key}}}\n")).unwrap();
    let blocked = omnigraph_cluster::capture_deployment(temp.path()).unwrap();
    let (code, refusal) = json_response(&app, submit(&id, &blocked, "operator-token")).await;
    assert_eq!(code, StatusCode::CONFLICT, "{refusal}");
    assert!(!state.operation_runtime().snapshot().closed);
    assert!(
        !fs::read_dir(temp.path().join("graphs"))
            .unwrap()
            .any(|entry| entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("blocked."))
    );
    assert_eq!(
        fs::read(temp.path().join("__cluster/state.json")).unwrap(),
        before
    );
    assert_eq!(original_engine.schema_contract_digest(), original_contract);
    fs::write(temp.path().join("cluster.yaml"), config).unwrap();

    // A deterministic refusal after closure restores the predecessor binding.
    let future_id = format!(
        "{}:{}:{}",
        initial_status.ledger_id,
        initial_status.next_sequence + 1,
        id.rsplit(':').next().unwrap()
    );
    let (code, refusal) =
        json_response(&app, submit(&future_id, &deployment, "operator-token")).await;
    assert_eq!(code, StatusCode::CONFLICT, "{refusal}");
    assert!(!state.operation_runtime().snapshot().closed);
    assert_eq!(original_engine.schema_contract_digest(), original_contract);
    assert!(matches!(
        state.routing().registry.get(&key),
        RegistryLookup::Ready(_)
    ));
    assert_eq!(
        fs::read(temp.path().join("__cluster/state.json")).unwrap(),
        before
    );

    // Park an already admitted invocation before it reaches the engine.
    let removed_peer = applied_graph_path(temp.path(), "peer");
    let removed_knowledge = applied_graph_path(temp.path(), "knowledge");
    let (polled, body_polled) = tokio::sync::oneshot::channel();
    let (release, body_released) = tokio::sync::oneshot::channel();
    let body = Body::from_stream(futures::stream::once(async move {
        polled.send(()).unwrap();
        body_released.await.unwrap();
        Ok::<_, std::io::Error>(axum::body::Bytes::from_static(
            br#"{"params":{"name":"Alice"}}"#,
        ))
    }));
    let request = Request::post("/graphs/knowledge/queries/find_person")
        .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
        .header("authorization", "Bearer operator-token")
        .header("content-type", "application/json")
        .body(body)
        .unwrap();
    let request_app = app.clone();
    let invocation = tokio::spawn(async move { json_response(&request_app, request).await });
    tokio::time::timeout(Duration::from_secs(10), body_polled)
        .await
        .unwrap()
        .unwrap();
    let deployment_app = app.clone();
    let request = submit(&id, &deployment, "delegate-token");
    let observer = tokio::spawn(async move { json_response(&deployment_app, request).await });
    tokio::time::timeout(Duration::from_secs(10), async {
        while !matches!(
            state.routing().registry.get(&key),
            RegistryLookup::Transitioning(_)
        ) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("deployment must close affected admission before draining");
    assert!(
        !status(&app, Some(&boot_id)).await.1,
        "transitioning bindings are not active"
    );
    let (_, preparing) = json_response(
        &app,
        get_request(&format!("/cluster/deployments/{id}"), "operator-token"),
    )
    .await;
    assert_eq!(preparing["deployment"]["status"], "not_recorded");
    assert_eq!(preparing["in_progress"], true);
    assert!(
        !observer.is_finished(),
        "HTTP acceptance must await durable recording"
    );

    let (code, _) =
        json_response(&app, get_request("/graphs/peer/snapshot", "operator-token")).await;
    assert_eq!(code, StatusCode::OK, "unaffected graph keeps serving");
    let (code, _) = json_response(&app, submit(&id, &deployment, "operator-token")).await;
    assert_eq!(
        code,
        StatusCode::CONFLICT,
        "there is one process deployment owner"
    );
    observer.abort();
    let _ = observer.await;
    // The POST response was lost before acceptance. Polling the exact ID
    // must work even though the ledger cannot yet identify the initiator.
    let poll = || get_request(&format!("/cluster/deployments/{id}"), "delegate-token");
    let (code, observed) = json_response(&app, poll()).await;
    assert_eq!(code, StatusCode::OK, "{observed}");
    assert_eq!(observed, preparing);
    assert!(observed.get("status").is_none());
    release.send(()).unwrap();
    let (code, old_result) = invocation.await.unwrap();
    assert_eq!(code, StatusCode::OK, "{old_result}");
    let completed = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let (observed, active, in_progress) = status(&app, Some(&id)).await;
            if active && !in_progress {
                break observed;
            }
            assert!(
                !state.operation_runtime().snapshot().closed,
                "deployment must not close the process"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("server-owned deployment completes after caller disconnect");
    let (code, recovered) = json_response(&app, poll()).await;
    assert_eq!(code, StatusCode::OK, "{recovered}");
    assert_eq!(recovered["deployment"]["result"]["id"], id);
    assert_eq!(recovered["active"], true);
    assert_eq!(recovered["in_progress"], false);
    let RegistryLookup::Ready(current) = state.routing().registry.get(&key) else {
        panic!("ready")
    };
    assert!(original_engine.shares_runtime_owner(&current.engine));
    assert_ne!(current.engine.schema_contract_digest(), original_contract);
    let committed_head = original_engine.list_commits(None).await.unwrap()[0]
        .graph_commit_id
        .clone();
    let (code, duplicate) = json_response(&app, submit(&id, &deployment, "operator-token")).await;
    assert_eq!(code, StatusCode::OK, "{duplicate}");
    assert_eq!(duplicate["active"], true);
    let persisted: serde_json::Value =
        serde_json::from_slice(&fs::read(temp.path().join("__cluster/state.json")).unwrap())
            .unwrap();
    let receipt = persisted["deployment_results"]
        .as_array()
        .unwrap()
        .iter()
        .find(|receipt| receipt["id"] == id)
        .unwrap();
    assert_eq!(receipt, &duplicate["deployment"]["result"]);
    assert!(receipt.get("activation").is_none());
    assert!(receipt.get("restart_required").is_none());
    assert_eq!(
        original_engine.list_commits(None).await.unwrap()[0].graph_commit_id,
        committed_head
    );

    // A successor supersedes only the current activation observation. An old
    // identity remains lookup-only and can never roll serving bindings back.
    fs::write(
        temp.path().join("people.pg"),
        "node Person { name: String @key bio: String? note: String? }\n",
    )
    .unwrap();
    let successor = omnigraph_cluster::capture_deployment(temp.path()).unwrap();
    let (code, mismatch) = json_response(&app, submit(&id, &successor, "operator-token")).await;
    assert_eq!(code, StatusCode::CONFLICT, "{mismatch}");
    let successor_id = completed.next_deployment_id();
    let (code, next) =
        json_response(&app, submit(&successor_id, &successor, "operator-token")).await;
    assert_eq!(code, StatusCode::OK, "{next}");
    assert_eq!(next["active"], true);
    assert!(!status(&app, Some(&id)).await.1);
    let latest_contract = original_engine.schema_contract_digest();
    let (code, old) = json_response(&app, submit(&id, &deployment, "operator-token")).await;
    assert_eq!(code, StatusCode::OK, "{old}");
    assert_eq!(old["active"], false);
    assert_eq!(original_engine.schema_contract_digest(), latest_contract);
    assert!(!state.operation_runtime().snapshot().closed);

    // Unrelated runtime payload loss cannot veto another graph's cutover.
    // The already-admitted knowledge view retains its verified query source.
    let ledger: serde_json::Value =
        serde_json::from_slice(&fs::read(temp.path().join("__cluster/state.json")).unwrap())
            .unwrap();
    let query_digest =
        ledger["applied_revision"]["resources"]["query.knowledge.find_person"]["digest"]
            .as_str()
            .unwrap();
    let catalog_query = temp.path().join(format!(
        "__cluster/resources/query/knowledge/find_person/{query_digest}.gq"
    ));
    let source = fs::read(&catalog_query).unwrap();
    fs::remove_file(&catalog_query).unwrap();
    fs::write(
        temp.path().join("peer.pg"),
        "node Peer { name: String @key note: String? }\n",
    )
    .unwrap();
    let independent = omnigraph_cluster::capture_deployment(temp.path()).unwrap();
    let (next, _, _) = status(&app, None).await;
    let (code, changed) = json_response(
        &app,
        submit(&next.next_deployment_id(), &independent, "operator-token"),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{changed}");
    assert_eq!(changed["active"], true);
    assert!(
        !catalog_query.exists(),
        "unrelated corruption must not be silently repaired"
    );
    assert!(!state.operation_runtime().snapshot().closed);
    fs::write(catalog_query, source).unwrap();

    // Existing policies can grant and revoke writes on the same runtime.
    // Candidate authorization cannot grant its submitter permission to apply.
    let old_policy = fs::read_to_string(temp.path().join("policy.yaml")).unwrap();
    let old_management = fs::read_to_string(temp.path().join("cluster-policy.yaml")).unwrap();
    let granted = old_policy.replace("actions: [read]", "actions: [read, change]");
    fs::write(temp.path().join("policy.yaml"), &granted).unwrap();
    fs::write(
        temp.path().join("cluster-policy.yaml"),
        old_management.replace("[operator]", "[reader]"),
    )
    .unwrap();
    let denied_candidate = omnigraph_cluster::capture_deployment(temp.path()).unwrap();
    let (next, _, _) = status(&app, None).await;
    let ledger_before = fs::read(temp.path().join("__cluster/state.json")).unwrap();
    let (code, _) = json_response(
        &app,
        submit(
            &next.next_deployment_id(),
            &denied_candidate,
            "reader-token",
        ),
    )
    .await;
    assert_eq!(code, StatusCode::FORBIDDEN);
    assert_eq!(
        fs::read(temp.path().join("__cluster/state.json")).unwrap(),
        ledger_before
    );
    fs::write(temp.path().join("cluster-policy.yaml"), &old_management).unwrap();
    let grant = omnigraph_cluster::capture_deployment(temp.path()).unwrap();
    let grant_id = next.next_deployment_id();
    let (code, body) = json_response(&app, submit(&grant_id, &grant, "operator-token")).await;
    assert_eq!(code, StatusCode::OK, "{body}");
    assert_eq!(body["active"], true);

    fn change(body: Body) -> Request<Body> {
        Request::post("/graphs/knowledge/mutate")
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .header("authorization", "Bearer reader-token")
            .header("content-type", "application/json")
            .body(body)
            .unwrap()
    }
    let mutation = serde_json::json!({"query":"query add() { replace Person { name: \"Granted\" } }", "name":"add"});
    let (code, body) = json_response(&app, change(Body::from(mutation.to_string()))).await;
    assert_eq!(code, StatusCode::OK, "{body}");
    assert!(
        status(&app, Some(&grant_id)).await.1,
        "row commits keep the installed deployment active"
    );

    // A revocation waits for a request admitted under the granted policy. New
    // captures close immediately; after cutover neither HTTP nor engine bypass
    // can use the old grant.
    let (polled, body_polled) = tokio::sync::oneshot::channel();
    let (release, body_released) = tokio::sync::oneshot::channel();
    let parked = change(Body::from_stream(futures::stream::once(async move {
        polled.send(()).unwrap();
        body_released.await.unwrap();
        Ok::<_, std::io::Error>(axum::body::Bytes::from_static(
            br#"{"query":"query add() { replace Person { name: \"BeforeRevocation\" } }","name":"add"}"#,
        ))
    })));
    let request_app = app.clone();
    let writer = tokio::spawn(async move { json_response(&request_app, parked).await });
    tokio::time::timeout(Duration::from_secs(10), body_polled)
        .await
        .unwrap()
        .unwrap();
    fs::write(temp.path().join("policy.yaml"), &old_policy).unwrap();
    let revoke = omnigraph_cluster::capture_deployment(temp.path()).unwrap();
    let (next, _, _) = status(&app, None).await;
    let revoke_request = submit(&next.next_deployment_id(), &revoke, "operator-token");
    let request_app = app.clone();
    let revoker = tokio::spawn(async move { json_response(&request_app, revoke_request).await });
    tokio::time::timeout(Duration::from_secs(10), async {
        while !matches!(
            state.routing().registry.get(&key),
            RegistryLookup::Transitioning(_)
        ) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        !revoker.is_finished(),
        "revocation must await admitted requests"
    );
    let (code, _) = json_response(&app, change(Body::from(mutation.to_string()))).await;
    assert_eq!(code, StatusCode::SERVICE_UNAVAILABLE);
    release.send(()).unwrap();
    let (code, body) = writer.await.unwrap();
    assert_eq!(code, StatusCode::OK, "{body}");
    let (code, body) = revoker.await.unwrap();
    assert_eq!(code, StatusCode::OK, "{body}");
    let (code, _) = json_response(&app, change(Body::from(mutation.to_string()))).await;
    assert_eq!(code, StatusCode::FORBIDDEN);
    let RegistryLookup::Ready(revoked) = state.routing().registry.get(&key) else {
        panic!("ready")
    };
    assert!(revoked.engine.shares_runtime_owner(&original_engine));
    let engine = omnigraph::Session::from_defaults(Arc::clone(&revoked.engine), Default::default());
    assert!(matches!(
        engine
            .mutate_as(
                "main",
                "query add() { replace Person { name: \"EngineBypass\" } }",
                "add",
                &Default::default(),
                Some("reader")
            )
            .await,
        Err(omnigraph::error::OmniError::Policy(_))
    ));

    // Provider definitions, graph selection and Blob allowlists are runtime
    // settings. Updating and removing them keeps data/history and writer owner.
    let base_config = fs::read_to_string(temp.path().join("cluster.yaml")).unwrap();
    for model in ["first-model", "second-model"] {
        let bound = base_config.replace("    schema: ./people.pg\n", "    schema: ./people.pg\n    embedding_provider: selected\n    external_blobs:\n      allow:\n        - base: s3://lifecycle-assets/allowed\n          scope: server_safe\n");
        fs::write(temp.path().join("cluster.yaml"), format!("{bound}providers:\n  embedding:\n    selected:\n      kind: mock\n      model: {model}\n")).unwrap();
        let candidate = omnigraph_cluster::capture_deployment(temp.path()).unwrap();
        let (next, _, _) = status(&app, None).await;
        let (code, body) = json_response(
            &app,
            submit(&next.next_deployment_id(), &candidate, "operator-token"),
        )
        .await;
        assert_eq!(code, StatusCode::OK, "{body}");
        assert_eq!(body["active"], true);
        let RegistryLookup::Ready(view) = state.routing().registry.get(&key) else {
            panic!("ready")
        };
        assert!(view.engine.shares_runtime_owner(&original_engine));
    }
    // An invalid replacement cannot remove the currently working bindings.
    let provider_config = fs::read_to_string(temp.path().join("cluster.yaml")).unwrap();
    let broken = provider_config.replace(
        "kind: mock",
        &format!("kind: openai-compatible\n      api_key: ${{{missing_key}}}"),
    );
    fs::write(temp.path().join("cluster.yaml"), broken).unwrap();
    let candidate = omnigraph_cluster::capture_deployment(temp.path()).unwrap();
    let (next, _, _) = status(&app, None).await;
    let ledger_before = fs::read(temp.path().join("__cluster/state.json")).unwrap();
    let RegistryLookup::Ready(before) = state.routing().registry.get(&key) else {
        panic!("ready")
    };
    let (code, _) = json_response(
        &app,
        submit(&next.next_deployment_id(), &candidate, "operator-token"),
    )
    .await;
    assert_eq!(code, StatusCode::CONFLICT);
    let RegistryLookup::Ready(after) = state.routing().registry.get(&key) else {
        panic!("ready")
    };
    assert!(Arc::ptr_eq(&before, &after));
    assert_eq!(
        fs::read(temp.path().join("__cluster/state.json")).unwrap(),
        ledger_before
    );
    fs::write(temp.path().join("cluster.yaml"), &base_config).unwrap();
    let removed_bindings = omnigraph_cluster::capture_deployment(temp.path()).unwrap();
    let (code, body) = json_response(
        &app,
        submit(
            &next.next_deployment_id(),
            &removed_bindings,
            "operator-token",
        ),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{body}");

    // Removal waits for admitted request descendants and belongs to the
    // server after its caller disconnects. The receipt proves physical deletion.
    let peer_key = GraphKey::cluster(GraphId::try_from("peer").unwrap());
    let RegistryLookup::Ready(peer) = state.routing().registry.get(&peer_key) else {
        panic!("ready")
    };
    let deleted_contract = peer.engine.schema_contract_digest();
    drop(peer);
    let removed = base_config
        .replace("  peer:\n    schema: ./peer.pg\n", "")
        .replace("[knowledge, peer]", "[knowledge]");
    fs::write(temp.path().join("cluster.yaml"), &removed).unwrap();
    let candidate = omnigraph_cluster::capture_deployment(temp.path()).unwrap();
    let (next, _, _) = status(&app, None).await;
    let delete_id = next.next_deployment_id();
    let ledger_before = fs::read(temp.path().join("__cluster/state.json")).unwrap();
    let (code, _) = json_response(&app, submit(&delete_id, &candidate, "reader-token")).await;
    assert_eq!(code, StatusCode::FORBIDDEN);
    assert_eq!(
        fs::read(temp.path().join("__cluster/state.json")).unwrap(),
        ledger_before
    );

    let (polled, body_polled) = tokio::sync::oneshot::channel();
    let (release, body_released) = tokio::sync::oneshot::channel();
    let held_body = Body::from_stream(futures::stream::once(async move {
        polled.send(()).unwrap();
        body_released.await.unwrap();
        Ok::<_, std::io::Error>(axum::body::Bytes::from_static(
            br#"{"query":"query peers() { match { $p: Peer } return { $p.name } }"}"#,
        ))
    }));
    let request = Request::post("/graphs/peer/query")
        .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
        .header("authorization", "Bearer operator-token")
        .header("content-type", "application/json")
        .body(held_body)
        .unwrap();
    let request_app = app.clone();
    let invocation = tokio::spawn(async move { json_response(&request_app, request).await });
    tokio::time::timeout(Duration::from_secs(10), body_polled)
        .await
        .unwrap()
        .unwrap();
    let request = submit(&delete_id, &candidate, "operator-token");
    let deletion_app = app.clone();
    let observer = tokio::spawn(async move { json_response(&deletion_app, request).await });
    tokio::time::timeout(Duration::from_secs(10), async {
        while !matches!(
            state.routing().registry.get(&peer_key),
            RegistryLookup::Transitioning(_)
        ) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("deletion must close admission before waiting for the held request");
    assert!(removed_peer.exists());
    assert_eq!(
        fs::read(temp.path().join("__cluster/state.json")).unwrap(),
        ledger_before
    );
    assert_eq!(
        json_response(&app, get_request("/graphs/peer/snapshot", "operator-token"))
            .await
            .0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        json_response(
            &app,
            get_request("/graphs/knowledge/snapshot", "operator-token")
        )
        .await
        .0,
        StatusCode::OK
    );
    observer.abort();
    let _ = observer.await;
    release.send(()).unwrap();
    let (code, body) = invocation.await.unwrap();
    assert_eq!(code, StatusCode::OK, "{body}");
    let deleted = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let (observed, active, in_progress) = status(&app, Some(&delete_id)).await;
            if active && !in_progress {
                break observed;
            }
            assert!(!state.operation_runtime().snapshot().closed);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("owned deletion must finish after its caller disconnects");
    let deleted = serde_json::to_value(deleted.lookup.unwrap()).unwrap();
    assert_eq!(deleted["result"]["graphs"]["peer"]["outcome"], "deleted");
    assert_eq!(
        deleted["result"]["graphs"]["peer"]["contract"],
        serde_json::to_value(deleted_contract).unwrap()
    );
    assert!(!removed_peer.exists());
    assert!(matches!(
        state.routing().registry.get(&peer_key),
        RegistryLookup::Gone
    ));
    assert_eq!(
        json_response(&app, get_request("/graphs/peer/snapshot", "operator-token"))
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    let after = fs::read(temp.path().join("__cluster/state.json")).unwrap();
    let (code, repeated) =
        json_response(&app, submit(&delete_id, &candidate, "operator-token")).await;
    assert_eq!(code, StatusCode::OK, "{repeated}");
    assert_eq!(repeated["deployment"], deleted);
    assert_eq!(repeated["active"], true);
    assert_eq!(
        fs::read(temp.path().join("__cluster/state.json")).unwrap(),
        after
    );
    assert!(!removed_peer.exists());

    // Removing the final graph leaves an applied, ready empty cluster. The
    // management policy remains usable for future deployments.
    fs::write(
        temp.path().join("cluster.yaml"),
        "version: 1\ngraphs: {}\npolicies:\n  management:\n    file: ./cluster-policy.yaml\n    applies_to: [cluster]\n",
    )
    .unwrap();
    let candidate = omnigraph_cluster::capture_deployment(temp.path()).unwrap();
    let (code, body) =
        json_response(&app, get_request("/cluster/deployments", "operator-token")).await;
    assert_eq!(code, StatusCode::OK, "{body}");
    let next: DeploymentStatus = serde_json::from_value(body["status"].clone()).unwrap();
    let (code, body) = json_response(
        &app,
        submit(&next.next_deployment_id(), &candidate, "operator-token"),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{body}");
    assert_eq!(body["active"], true);
    assert_eq!(
        body["deployment"]["result"]["graphs"]["knowledge"]["outcome"],
        "deleted"
    );
    assert!(!removed_knowledge.exists());
    assert!(state.routing().registry.is_empty());
    let (code, body) = json_response(&app, get_request("/readyz", "operator-token")).await;
    assert_eq!(code, StatusCode::OK, "{body}");
    assert_eq!(body["ready"], true);
    assert_eq!(body["served_graph_count"], 0);

    // Management-policy handoff takes effect on all cloned routers. The old
    // administrator cannot deploy or list; its own receipt remains observable.
    // The newly granted administrator can observe the current cluster.
    fs::write(
        temp.path().join("cluster-policy.yaml"),
        format!(
            "{}  - id: inventory\n    allow:\n      actors: {{ group: admins }}\n      actions: [graph_list]\n",
            old_management.replace("[operator]", "[reader]")
        ),
    )
    .unwrap();
    let candidate = omnigraph_cluster::capture_deployment(temp.path()).unwrap();
    let (next, _, _) = status(&app, None).await;
    let handoff_id = next.next_deployment_id();
    let (code, body) = json_response(&app, submit(&handoff_id, &candidate, "operator-token")).await;
    assert_eq!(code, StatusCode::OK, "{body}");
    assert_eq!(body["active"], true);
    let (code, own_receipt) = json_response(
        &app,
        get_request(
            &format!("/cluster/deployments/{handoff_id}"),
            "operator-token",
        ),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{own_receipt}");
    assert_eq!(own_receipt["deployment"], body["deployment"]);
    assert_eq!(own_receipt["in_progress"], false);
    assert!(own_receipt.get("status").is_none());
    assert_eq!(
        json_response(
            &app,
            get_request(&format!("/cluster/deployments/{boot_id}"), "operator-token")
        )
        .await
        .0,
        StatusCode::FORBIDDEN,
        "storage-owner attribution is not the authenticated receipt owner"
    );
    assert_eq!(
        json_response(&app, get_request("/cluster/deployments", "operator-token"))
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        json_response(&app, get_request("/cluster/deployments", "reader-token"))
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(
        json_response(&app, get_request("/graphs", "operator-token"))
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        json_response(&app, get_request("/graphs", "reader-token"))
            .await
            .0,
        StatusCode::OK
    );
}

/// A stored-query file an older binary applied: one declaration this
/// release refuses beside one it compiles.
const LEGACY_FILE: &str = "query legacy() { match { $p: Person, $p.name == \"!\" } return { $p.name } }\nquery legacy_mate() { match { $p: Person } return { $p.name } }\n";

/// A served graph whose stored query fails to compile under this release
/// (the GQ 3 upgrade) stays served with that query alone unavailable: the
/// health routes report it, `GET /readyz` its count and `GET /graphs` its
/// refusal, and the graph's own catalog lists it with the same diagnostic.
#[tokio::test(flavor = "multi_thread")]
async fn a_served_graph_reports_its_unavailable_stored_queries_on_the_health_routes() {
    let temp = tempfile::tempdir().unwrap();
    fs::write(
        temp.path().join("people.pg"),
        "node Person { name: String @key }\n",
    )
    .unwrap();
    fs::write(temp.path().join("people.gq"), "query find_person($name: String) { match { $p: Person, $p.name = $name } return { $p.name } }\n").unwrap();
    fs::write(temp.path().join("policy.yaml"), "version: 1\ngroups:\n  admins: [operator]\nrules:\n  - id: admins\n    allow:\n      actors: { group: admins }\n      actions: [read, invoke_query]\n").unwrap();
    fs::write(temp.path().join("cluster-policy.yaml"), "version: 1\ngroups:\n  admins: [operator]\nrules:\n  - id: inventory\n    allow:\n      actors: { group: admins }\n      actions: [graph_list]\n").unwrap();
    fs::write(temp.path().join("cluster.yaml"), "version: 1\ngraphs:\n  knowledge:\n    schema: ./people.pg\n    queries:\n      find_person:\n        file: ./people.gq\npolicies:\n  access:\n    file: ./policy.yaml\n    applies_to: [knowledge]\n  management:\n    file: ./cluster-policy.yaml\n    applies_to: [cluster]\n").unwrap();
    apply_cluster_fixture(temp.path()).await;
    let mut settings = cluster_settings(temp.path()).await.unwrap();
    settings
        .cluster_admission
        .take()
        .unwrap()
        .release_after_settlement()
        .await
        .unwrap();
    let omnigraph_server::ServerConfigMode::Multi {
        mut graphs,
        config_path,
        server_policy,
        ..
    } = settings.mode;
    // The registry a newer binary loads from sources an older one applied:
    // one query refused by this release's grammar.
    let knowledge = graphs
        .iter_mut()
        .find(|graph| graph.graph_id == "knowledge")
        .unwrap();
    assert!(!knowledge.queries.is_strict(), "per query by default");
    knowledge.queries = omnigraph_server::queries::QueryRegistry::from_specs_per_query(vec![
        omnigraph_server::queries::RegistrySpec {
            name: "find_person".into(),
            source: fs::read_to_string(temp.path().join("people.gq")).unwrap(),
            expose: true,
            tool_name: None,
        },
        omnigraph_server::queries::RegistrySpec {
            name: "legacy".into(),
            source: LEGACY_FILE.into(),
            expose: true,
            tool_name: None,
        },
        // The refused declaration's file mate serves.
        omnigraph_server::queries::RegistrySpec {
            name: "legacy_mate".into(),
            source: LEGACY_FILE.into(),
            expose: true,
            tool_name: None,
        },
    ])
    .unwrap();
    // The strict setting refuses the registry, and with it the graph, for
    // the one refused declaration.
    let strict = omnigraph_server::queries::QueryRegistry::from_specs(vec![
        omnigraph_server::queries::RegistrySpec {
            name: "legacy_mate".into(),
            source: LEGACY_FILE.into(),
            expose: true,
            tool_name: None,
        },
    ])
    .unwrap_err();
    assert_eq!(strict.len(), 1);
    assert_eq!(strict[0].query.as_deref(), Some("legacy"));
    let state = omnigraph_server::open_multi_graph_state(
        graphs,
        vec![("operator".into(), "operator-token".into())],
        server_policy.as_ref(),
        config_path,
        false,
    )
    .await
    .unwrap();
    let app = build_app(state);

    let (status, readiness) = json_response(&app, get_request("/readyz", "")).await;
    assert_eq!(status, StatusCode::OK, "{readiness}");
    assert_eq!(readiness["status"], "serving", "{readiness}");
    assert_eq!(readiness["unavailable_query_count"], 1, "{readiness}");

    let (status, listed) = json_response(&app, get_request("/graphs", "operator-token")).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    let graph = &listed["graphs"][0];
    assert_eq!(graph["state"], "ready", "{listed}");
    assert_eq!(
        graph["unavailable_queries"][0]["name"], "legacy",
        "{listed}"
    );
    let diagnostic = &graph["unavailable_queries"][0]["diagnostic"];
    assert_eq!(diagnostic["code"], "Q014", "{listed}");
    assert!(diagnostic["fix"].is_string(), "{listed}");

    let (status, catalog) = json_response(
        &app,
        get_request("/graphs/knowledge/queries", "operator-token"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{catalog}");
    assert_eq!(catalog["queries"][0]["name"], "find_person", "{catalog}");
    assert_eq!(catalog["queries"][1]["name"], "legacy_mate", "{catalog}");
    assert_eq!(catalog["unavailable"].as_array().unwrap().len(), 1);
    assert_eq!(
        catalog["unavailable"][0]["diagnostic"], *diagnostic,
        "{catalog}"
    );
}

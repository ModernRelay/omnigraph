use super::*;
use crate::test_support::{applied_graph_path, file_bytes};
use std::sync::Arc;

fn owner() -> DeploymentCaller {
    DeploymentCaller::storage_owner(Some("principal:owner".into()))
}

async fn unlock(root: &str) {
    if let Some(lock) = deployment_status(root, None, &owner())
        .await
        .unwrap()
        .lock_id
    {
        force_unlock_storage_root(root, &lock).await.unwrap();
    }
}

async fn bootstrap(dir: &Path) -> DeploymentResult {
    let result = apply_deployment(dir, None, &owner(), |_, _, _| {})
        .await
        .unwrap();
    let DeploymentLookup::Complete { result } = result else {
        panic!("{result:?}");
    };
    assert!(result.converged);
    result
}

fn add_second_graph(dir: &Path) {
    let path = dir.join(CLUSTER_CONFIG_FILE);
    let source = fs::read_to_string(&path).unwrap();
    fs::write(
        path,
        source
            .replace("graphs:\n", "graphs:\n  second:\n    schema: ./people.pg\n")
            .replace("applies_to: [knowledge]", "applies_to: [knowledge, second]"),
    )
    .unwrap();
}

#[tokio::test]
async fn bootstrap_and_add_graph_use_one_protocol_without_reset_or_unlock_issue_1359() {
    let dir = crate::tests::identity_fixture();
    let root = dir.path().to_str().unwrap();
    let first = bootstrap(dir.path()).await;
    assert!(matches!(
        first.graphs["knowledge"],
        GraphDeploymentResult::Created { .. }
    ));
    let state: serde_json::Value =
        serde_json::from_slice(&fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap()).unwrap();
    assert_eq!(state["version"], crate::types::STAMPED_LEDGER_VERSION);
    assert_eq!(state["admission_stamp"]["generation"], 2);
    assert!(state.get("mode").is_none());
    let uri = applied_graph_path(dir.path(), "knowledge");
    let original = Omnigraph::open_read_only(uri.to_str().unwrap())
        .await
        .unwrap();
    let before = original.schema_contract_digest();
    let version = original
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .graph_manifest_version();
    // A converged direct apply settles its I/O and releases its own lock, so
    // the next writer needs no exact-ID force-unlock (#1359).
    assert_eq!(
        deployment_status(root, None, &owner())
            .await
            .unwrap()
            .lock_id,
        None
    );
    add_second_graph(dir.path());
    let added = bootstrap(dir.path()).await;
    assert_eq!(added.graphs.len(), 1);
    assert!(matches!(
        added.graphs["second"],
        GraphDeploymentResult::Created { .. }
    ));
    let second =
        Omnigraph::open_read_only(applied_graph_path(dir.path(), "second").to_str().unwrap())
            .await
            .unwrap();
    assert_ne!(
        second.schema_contract_digest().schema_identity_domain,
        before.schema_identity_domain
    );
    assert_eq!(original.schema_contract_digest(), before);
    assert_eq!(
        original
            .snapshot_of(ReadTarget::branch("main"))
            .await
            .unwrap()
            .graph_manifest_version(),
        version
    );
    let snapshot = read_serving_snapshot_from_storage(root).await.unwrap();
    assert_eq!(snapshot.graphs.len(), 2);
    assert!(
        snapshot
            .policies
            .iter()
            .any(|policy| policy.applies_to == ["graph.knowledge", "graph.second"])
    );
    assert!(
        snapshot.diagnostics.is_empty(),
        "{:?}",
        snapshot.diagnostics
    );
    // The first server is admitted straight after the second apply.
    assert_eq!(
        deployment_status(root, None, &owner())
            .await
            .unwrap()
            .lock_id,
        None
    );
    let admission = acquire_cluster_admission(root, ClusterAdmissionPurpose::Serve)
        .await
        .unwrap()
        .unwrap();
    let policy_path = dir.path().join("base.policy.yaml");
    let policy_source = fs::read_to_string(&policy_path).unwrap();
    fs::write(
        &policy_path,
        format!("{policy_source}\n# new policy revision\n"),
    )
    .unwrap();
    let captured = capture_deployment(dir.path()).unwrap();
    let before = fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap();
    let preview = prepare_deployment_preview(&captured, &admission, &owner())
        .await
        .unwrap()
        .serving;
    assert_eq!(
        preview
            .graphs
            .iter()
            .map(|graph| &graph.graph_id)
            .collect::<Vec<_>>(),
        snapshot
            .graphs
            .iter()
            .map(|graph| &graph.graph_id)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        preview
            .policies
            .iter()
            .map(|policy| &policy.applies_to)
            .collect::<Vec<_>>(),
        snapshot
            .policies
            .iter()
            .map(|policy| &policy.applies_to)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        preview
            .queries
            .iter()
            .map(|query| (&query.graph_id, &query.name, &query.source))
            .collect::<Vec<_>>(),
        snapshot
            .queries
            .iter()
            .map(|query| (&query.graph_id, &query.name, &query.source))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap(),
        before
    );
}

#[tokio::test]
async fn direct_source_operations_use_selected_root_and_same_id_never_reexecutes() {
    let source = crate::tests::identity_fixture();
    let selected = tempfile::tempdir().unwrap();
    let root = selected.path().to_str().unwrap();
    let source_base = crate::tests::file_dir_uri(source.path());
    edit_config(source.path(), |config| {
        config["graphs"]["knowledge"]["external_blobs"] = yaml_serde::from_str(&format!(
            "allow:\n  - base: {source_base}\n    scope: embedded_only\n"
        ))
        .unwrap();
    });
    let validated = validate_config_dir(source.path());
    assert!(validated.ok, "{:?}", validated.diagnostics);
    let binding = omnigraph_storage::CapturedStorageBinding::capture(
        root,
        &omnigraph_storage::StorageDestination::Local,
    )
    .unwrap();
    let preview =
        plan_config_dir_with_binding_as(source.path(), &binding, Some("principal:owner".into()))
            .await;
    assert!(preview.ok, "{:?}", preview.diagnostics);
    assert!(!source.path().join(CLUSTER_STATE_FILE).exists());
    assert!(!selected.path().join(CLUSTER_STATE_FILE).exists());
    let result =
        apply_deployment_with_binding(source.path(), &binding, None, &owner(), |_, _, _| {})
            .await
            .unwrap();
    let DeploymentLookup::Complete { result } = result else {
        panic!("{result:?}");
    };
    assert!(result.converged);
    assert!(applied_graph_path(selected.path(), "knowledge").is_dir());
    assert!(!source.path().join("graphs").exists());
    assert!(!source.path().join(CLUSTER_STATE_FILE).exists());
    let ledger = fs::read(selected.path().join(CLUSTER_STATE_FILE)).unwrap();
    let repeated = apply_deployment_with_binding(
        source.path(),
        &binding,
        Some(&result.id),
        &owner(),
        |_, _, _| panic!("known identity must not execute"),
    )
    .await
    .unwrap();
    assert!(
        matches!(repeated, DeploymentLookup::Complete { result: prior } if prior.id == result.id)
    );
    assert_eq!(
        fs::read(selected.path().join(CLUSTER_STATE_FILE)).unwrap(),
        ledger
    );
    let observed = observe_config_dir_with_binding(source.path(), &binding).await;
    assert!(observed.ok, "{:?}", observed.diagnostics);
    assert_eq!(
        fs::read(selected.path().join(CLUSTER_STATE_FILE)).unwrap(),
        ledger
    );
    let config_path = source.path().join(CLUSTER_CONFIG_FILE);
    let config = fs::read_to_string(&config_path).unwrap();
    edit_config(source.path(), |config| {
        config["graphs"]["knowledge"]["external_blobs"]["allow"][0]["base"] =
            yaml_serde::Value::String(crate::tests::file_dir_uri(selected.path()));
    });
    // Offline source validation has no destination. Plan and apply must still
    // refuse a policy that overlaps the selected root before ledger effects.
    assert!(validate_config_dir(source.path()).ok);
    let overlap =
        plan_config_dir_with_binding_as(source.path(), &binding, Some("principal:owner".into()))
            .await;
    assert!(!overlap.ok);
    assert!(
        overlap
            .diagnostics
            .iter()
            .any(|error| error.code == "external_blob_base_overlaps_storage_root")
    );
    assert_eq!(
        apply_deployment_with_binding(source.path(), &binding, None, &owner(), |_, _, _| panic!(
            "overlapping destination must not execute"
        ))
        .await
        .unwrap_err()
        .code,
        "external_blob_base_overlaps_storage_root"
    );
    assert_eq!(
        fs::read(selected.path().join(CLUSTER_STATE_FILE)).unwrap(),
        ledger
    );
    fs::write(&config_path, format!("storage: .\n{config}")).unwrap();
    let refused =
        plan_config_dir_with_binding_as(source.path(), &binding, Some("principal:owner".into()))
            .await;
    assert!(!refused.ok);
    assert!(
        refused
            .diagnostics
            .iter()
            .any(|error| error.code == "deployment_input_invalid")
    );
    assert!(
        !observe_config_dir_with_binding(source.path(), &binding)
            .await
            .ok
    );
    assert_eq!(
        apply_deployment_with_binding(source.path(), &binding, None, &owner(), |_, _, _| panic!(
            "mismatched target must not execute"
        ))
        .await
        .unwrap_err()
        .code,
        "deployment_input_invalid"
    );
    assert_eq!(
        fs::read(selected.path().join(CLUSTER_STATE_FILE)).unwrap(),
        ledger
    );
    assert!(!source.path().join(CLUSTER_STATE_FILE).exists());
}

#[tokio::test]
async fn held_server_owner_applies_twice_and_retains_exact_achieved_receipts() {
    let dir = crate::tests::identity_fixture();
    let root = dir.path().to_str().unwrap();
    bootstrap(dir.path()).await;
    unlock(root).await;
    let admission = acquire_cluster_admission(root, ClusterAdmissionPurpose::Serve)
        .await
        .unwrap()
        .unwrap();
    let serving_stamp = serde_json::to_value(admission.stamp()).unwrap();
    let db = Omnigraph::open(
        applied_graph_path(dir.path(), "knowledge")
            .to_str()
            .unwrap(),
    )
    .await
    .unwrap();
    let stale = Omnigraph::open(db.uri())
        .await
        .unwrap()
        .with_writer_admission(admission.writer_generation() - 1);
    assert_eq!(
        admission.bind_graph(stale).await.err().unwrap().code,
        "cluster_admission_mismatch",
    );
    let db = Arc::new(admission.bind_graph(db).await.unwrap());
    db.claim_branch_writer("main").await.unwrap();
    let handles = BTreeMap::from([("knowledge".into(), db.clone())]);
    let base = db.schema_contract_digest();
    for field in ["email", "phone"] {
        fs::write(
            dir.path().join("people.pg"),
            crate::tests::SCHEMA.replace("age: I32?", &format!("age: I32?\n  {field}: String?")),
        )
        .unwrap();
        let bundle = capture_deployment(dir.path()).unwrap();
        let input_digest = bundle.input_digest().unwrap();
        // The serving preview reads control metadata only. Full engine
        // preparation runs after the server closes and drains affected work;
        // reopening here would queue an exclusive schema gate behind writers.
        let graph_root = applied_graph_path(dir.path(), "knowledge");
        let parked_root = dir.path().join("parked-knowledge.omni");
        fs::rename(&graph_root, &parked_root).unwrap();
        let preview = prepare_deployment_preview(&bundle, &admission, &owner()).await;
        fs::rename(&parked_root, &graph_root).unwrap();
        let preview = preview.expect("serving preview must not open an affected graph");
        assert_eq!(preview.affected_graphs, ["knowledge"]);
        let before_plan = fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap();
        let observed = plan_captured_deployment(&bundle, &admission, &owner(), &handles)
            .await
            .unwrap();
        assert!(observed.ok, "{observed:?}");
        assert_eq!(observed.authority, LedgerAuthority::Observed);
        assert!(!observed.state_observations.lock_acquired);
        assert_eq!(
            observed.input_digest.as_deref(),
            Some(sha256_hex(&serde_json::to_vec(&bundle).unwrap()).as_str())
        );
        assert!(
            observed
                .changes
                .iter()
                .any(|change| change.resource == "schema.knowledge"
                    && change.migration.as_ref().is_some_and(|plan| plan.supported))
        );
        assert_eq!(
            fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap(),
            before_plan
        );
        assert_eq!(
            plan_captured_deployment(&bundle, &admission, &owner(), &BTreeMap::new())
                .await
                .unwrap_err()
                .code,
            "graph_unavailable"
        );
        let mut started = false;
        let mut accepted = false;
        let applied = apply_captured_deployment(
            &bundle,
            None,
            &owner(),
            &admission,
            &handles,
            |_, _, _| {},
            |lookup| {
                let DeploymentLookup::Outstanding {
                    id,
                    input_digest: recorded_digest,
                    ..
                } = lookup
                else {
                    panic!("acceptance must be outstanding")
                };
                let state: serde_json::Value =
                    serde_json::from_slice(&fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap())
                        .unwrap();
                assert_eq!(state["admission_stamp"], serving_stamp);
                assert_eq!(state["outstanding"]["id"], id);
                assert_eq!(state["outstanding"]["input_digest"], input_digest);
                assert_eq!(recorded_digest, input_digest);
                accepted = true;
            },
            &mut started,
        )
        .await
        .unwrap();
        assert!(started && accepted);
        let DeploymentLookup::Complete { result } = applied else {
            panic!("{applied:?}");
        };
        assert!(result.converged);
        assert_eq!(result.input_digest, input_digest);
        assert_eq!(
            db.schema_contract_digest().source_hash,
            bundle.resources["schema.knowledge"].digest
        );
        assert_eq!(
            db.schema_contract_digest().schema_identity_domain,
            base.schema_identity_domain
        );
        let contracts = applied_deployment_contracts(&admission, result.result_revision)
            .await
            .unwrap();
        assert_eq!(contracts["knowledge"], db.schema_contract_digest());
        let before = fs::read(dir.path().join("__cluster/state.json")).unwrap();
        let status = deployment_status(root, Some(&result.id), &owner())
            .await
            .unwrap();
        let Some(DeploymentLookup::Complete { result: observed }) = status.lookup else {
            panic!("completed receipt missing");
        };
        assert_eq!(
            serde_json::to_value(&observed).unwrap(),
            serde_json::to_value(&result).unwrap()
        );
        assert_eq!(
            fs::read(dir.path().join("__cluster/state.json")).unwrap(),
            before
        );
        let mut repeated_effects = false;
        apply_captured_deployment(
            &bundle,
            Some(&result.id),
            &owner(),
            &admission,
            &handles,
            |_, _, _| panic!("lookup cannot report a new invocation"),
            |_| panic!("lookup cannot acknowledge new acceptance"),
            &mut repeated_effects,
        )
        .await
        .unwrap();
        assert!(!repeated_effects);
    }
    // A text-only change (a comment) keeps the accepted identity. The plan
    // names it with no step; apply publishes no graph commit and the graph
    // keeps its accepted source; the ledger records the configured text's
    // digest beside the unchanged contract, so the next plan sees nothing.
    let accepted_source = fs::read_to_string(dir.path().join("people.pg")).unwrap();
    let (accepted, version) = graph_state(dir.path(), "knowledge").await;
    fs::write(
        dir.path().join("people.pg"),
        format!("// reviewed\n{accepted_source}"),
    )
    .unwrap();
    let bundle = capture_deployment(dir.path()).unwrap();
    let configured = bundle.resources["schema.knowledge"].digest.clone();
    assert_ne!(configured, accepted.source_hash);
    let planned = plan_captured_deployment(&bundle, &admission, &owner(), &handles)
        .await
        .unwrap();
    assert!(planned.ok && planned.diagnostics.is_empty(), "{planned:?}");
    let change = planned
        .changes
        .iter()
        .find(|change| change.resource == "schema.knowledge")
        .unwrap();
    assert!(change.text_only, "{change:?}");
    assert!(
        change
            .migration
            .as_ref()
            .is_some_and(|plan| plan.supported && plan.steps.is_empty())
    );
    let mut started = false;
    let applied = apply_captured_deployment(
        &bundle,
        None,
        &owner(),
        &admission,
        &handles,
        |_, _, _| {},
        |_| {},
        &mut started,
    )
    .await
    .unwrap();
    let DeploymentLookup::Complete { result } = applied else {
        panic!("{applied:?}");
    };
    assert!(result.converged);
    assert!(
        matches!(
            &result.graphs["knowledge"],
            GraphDeploymentResult::Schema {
                result: SchemaApplySettlement::NoOp { contract, .. }
            } if contract == &accepted
        ),
        "{:?}",
        result.graphs
    );
    assert_eq!(
        graph_state(dir.path(), "knowledge").await,
        (accepted.clone(), version)
    );
    assert_eq!(db.schema_source().as_str(), accepted_source);
    let ledger: serde_json::Value =
        serde_json::from_slice(&fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap()).unwrap();
    assert_eq!(
        ledger["applied_revision"]["resources"]["schema.knowledge"]["digest"],
        configured.as_str()
    );
    assert_eq!(
        ledger["applied_revision"]["schema_contracts"]["knowledge"],
        serde_json::to_value(&accepted).unwrap()
    );
    let replanned = plan_captured_deployment(&bundle, &admission, &owner(), &handles)
        .await
        .unwrap();
    assert!(
        replanned.ok && replanned.changes.is_empty(),
        "{replanned:?}"
    );
    // A real change after it publishes the configured text.
    fs::write(
        dir.path().join("people.pg"),
        format!(
            "// reviewed\n{}",
            accepted_source.replace("age: I32?", "age: I32?\n  nickname: String?")
        ),
    )
    .unwrap();
    let bundle = capture_deployment(dir.path()).unwrap();
    let planned = plan_captured_deployment(&bundle, &admission, &owner(), &handles)
        .await
        .unwrap();
    assert!(
        planned
            .changes
            .iter()
            .any(|change| change.resource == "schema.knowledge"
                && !change.text_only
                && change
                    .migration
                    .as_ref()
                    .is_some_and(|plan| !plan.steps.is_empty())),
        "{planned:?}"
    );
    let applied = apply_captured_deployment(
        &bundle,
        None,
        &owner(),
        &admission,
        &handles,
        |_, _, _| {},
        |_| {},
        &mut started,
    )
    .await
    .unwrap();
    let DeploymentLookup::Complete { result } = applied else {
        panic!("{applied:?}");
    };
    assert!(result.converged);
    assert!(matches!(
        &result.graphs["knowledge"],
        GraphDeploymentResult::Schema {
            result: SchemaApplySettlement::Committed { .. }
        }
    ));
    let (evolved, evolved_version) = graph_state(dir.path(), "knowledge").await;
    assert_eq!(
        evolved.source_hash,
        bundle.resources["schema.knowledge"].digest
    );
    assert_eq!(
        evolved.schema_identity_domain,
        accepted.schema_identity_domain
    );
    assert!(evolved_version > version);
    // Membership captured at server boot is not current deployment authority:
    // create and delete a later graph under this same lifetime writer.
    add_second_graph(dir.path());
    let bundle = capture_deployment(dir.path()).unwrap();
    let mut started = false;
    let created = apply_captured_deployment(
        &bundle,
        None,
        &owner(),
        &admission,
        &handles,
        |_, _, _| {},
        |_| {},
        &mut started,
    )
    .await
    .unwrap();
    let DeploymentLookup::Complete { result: created } = created else {
        panic!("not complete")
    };
    let GraphDeploymentResult::Created { contract, .. } = &created.graphs["second"] else {
        panic!("not created")
    };
    edit_config(dir.path(), |config| {
        config["graphs"]
            .as_mapping_mut()
            .unwrap()
            .remove(yaml_serde::Value::from("second"));
        config["policies"]["base"]["applies_to"] = yaml_serde::from_str("[knowledge]").unwrap();
    });
    let bundle = capture_deployment(dir.path()).unwrap();
    // A removed graph may be blocked without a live engine. Observing its
    // deletion uses ledger authority; apply checks its physical identity later.
    let planned = plan_captured_deployment(&bundle, &admission, &owner(), &handles)
        .await
        .unwrap();
    assert!(planned.ok, "{planned:?}");
    let deletion = planned
        .changes
        .iter()
        .find(|change| change.resource == "graph.second")
        .unwrap();
    assert_eq!(deletion.operation, PlanOperation::Delete);
    let retired_root = applied_graph_path(dir.path(), "second");
    assert_eq!(
        deletion.delete_root.as_deref(),
        Some(
            omnigraph_storage::LocalRoot::from_path(&retired_root)
                .unwrap()
                .as_storage_str()
        )
    );
    assert!(retired_root.exists());
    let deleted = apply_captured_deployment(
        &bundle,
        None,
        &owner(),
        &admission,
        &handles,
        |_, _, _| {},
        |_| {},
        &mut started,
    )
    .await
    .unwrap();
    assert!(
        matches!(deleted, DeploymentLookup::Complete { result } if result.converged && matches!(&result.graphs["second"], GraphDeploymentResult::Deleted { contract: old } if old == contract))
    );
    assert!(!retired_root.exists());

    // A delayed settlement read now sees the successor's healthy record.
    // Continuing past that refusal would let the old deleter resume its purge.
    unlock(root).await;
    let successor = acquire_cluster_admission(root, ClusterAdmissionPurpose::Serve)
        .await
        .unwrap()
        .unwrap();
    let store = ClusterStore::for_storage_root(root).unwrap();
    let before = successor.peek_operations().await.unwrap().unwrap().1;
    let refused = execution::settle_graph_operations(
        &store,
        &admission,
        "second",
        retired_root.to_str().unwrap(),
        &contract.schema_identity_domain,
        true,
    )
    .await
    .unwrap_err();
    assert_eq!(refused.code, "cluster_admission_superseded");
    assert_eq!(
        successor.peek_operations().await.unwrap().unwrap().1,
        before
    );
}

#[tokio::test]
async fn candidate_indirect_reads_warn_once_per_path_even_on_unchanged_plans() {
    let dir = crate::tests::identity_fixture();
    let policy = dir.path().join("base.policy.yaml");
    fs::write(
        &policy,
        r#"
version: 1
protected_branches: [main]
groups:
  authors: [alice]
  owners: [principal:owner]
rules:
  - id: schema
    allow: {actors: {group: owners}, actions: [read, schema_apply]}
  - id: transfer
    allow: {actors: {group: authors}, actions: [branch_create, branch_merge], target_branch_scope: unprotected}
  - id: view
    allow: {actors: {group: authors}, actions: [read], branch_scope: unprotected}
"#,
    )
    .unwrap();
    let config = dir.path().join(CLUSTER_CONFIG_FILE);
    let original = fs::read_to_string(&config).unwrap();
    for (targets, valid) in [("og_catalog", true), ("cluster, knowledge", false)] {
        fs::write(
            &config,
            original.replace("[knowledge]", &format!("[{targets}]")),
        )
        .unwrap();
        let output = validate_config_dir(dir.path());
        assert_eq!(output.ok, valid, "{output:?}");
        assert!(output.diagnostics.iter().all(|d| !matches!(
            d.code.as_str(),
            "policy_indirect_read" | "policy_implicit_transfer_scope"
        )));
    }
    fs::write(&config, original).unwrap();
    add_second_graph(dir.path());
    let validated = validate_config_dir(dir.path());
    assert!(validated.ok, "{validated:?}");
    let scopes: Vec<_> = validated
        .diagnostics
        .iter()
        .filter(|d| d.code == "policy_implicit_transfer_scope")
        .cloned()
        .collect();
    assert_eq!(scopes.len(), 2);
    assert!(scopes.iter().all(|d| d.message.contains("any source")));
    let warnings: Vec<_> = validated
        .diagnostics
        .iter()
        .filter(|d| d.code == "policy_indirect_read")
        .cloned()
        .collect();
    assert_eq!(warnings.len(), 2);
    for (warning, action) in warnings.iter().zip(["branch_create", "branch_merge"]) {
        assert_eq!(warning.severity, DiagnosticSeverity::Warning);
        assert_eq!(warning.path, "policies.base.file");
        assert!(
            warning
                .message
                .contains(&format!(r#"by "alice" via {action}"#))
        );
        assert!(
            warning
                .message
                .contains(r#"Rule "view" grants read to group "authors""#)
        );
    }

    let admins: Vec<_> = validated
        .diagnostics
        .iter()
        .filter(|d| d.code == "policy_admin_escalation")
        .collect();
    assert_eq!(admins.len(), 2);
    assert!(admins[0].message.contains("principal:collaborator"));
    assert!(admins[1].message.contains("principal:owner"));
    assert!(
        admins
            .iter()
            .all(|warning| warning.message.contains("configure-cluster")
                && warning.path == "policies.management.file")
    );
    assert_eq!(
        validated
            .diagnostics
            .iter()
            .filter(|d| d.code == "policy_infrastructure_trust")
            .count(),
        2
    );

    let mut limited = Vec::new();
    let mut remaining = warnings[0].path.len() + warnings[0].message.len();
    crate::policy_analysis::analyze(
        "policy.base",
        &["graph.knowledge".into()],
        Some(&fs::read_to_string(&policy).unwrap()),
        &mut remaining,
        &mut limited,
    );
    assert_eq!(remaining, 0);
    assert_eq!(
        limited
            .iter()
            .filter(|d| d.code == "policy_indirect_read")
            .count(),
        1
    );
    assert_eq!(limited.last().unwrap().code, "policy_analysis_failed");

    bootstrap(dir.path()).await;
    let root = dir.path().to_str().unwrap();
    unlock(root).await;
    let direct = plan_config_dir(dir.path()).await;
    let admission = acquire_cluster_admission(root, ClusterAdmissionPurpose::Serve)
        .await
        .unwrap()
        .unwrap();
    let bundle = capture_deployment(dir.path()).unwrap();
    let source = fs::read_to_string(&policy).unwrap();
    fs::remove_file(&policy).unwrap();
    let served = plan_captured_deployment(&bundle, &admission, &owner(), &BTreeMap::new())
        .await
        .unwrap();
    for plan in [direct, served] {
        assert!(plan.ok && plan.changes.is_empty(), "{plan:?}");
        assert_eq!(
            plan.diagnostics,
            [scopes.as_slice(), warnings.as_slice()].concat()
        );
    }

    admission.release_after_settlement().await.unwrap();
    fs::write(&policy, source).unwrap();
    // A schema change with an outstanding branch fails preflight on both
    // paths. Neither should report the candidate as a viable deployment.
    let mut live = BTreeMap::new();
    let uri = applied_graph_path(dir.path(), "knowledge");
    let db = Omnigraph::open(uri.to_str().unwrap()).await.unwrap();
    db.branch_create("feature").await.unwrap();
    drop(db);
    crate::tests::expand_identity_schema(dir.path());
    let direct = plan_config_dir(dir.path()).await;
    let admission = acquire_cluster_admission(root, ClusterAdmissionPurpose::Serve)
        .await
        .unwrap()
        .unwrap();
    for graph in ["knowledge", "second"] {
        let uri = applied_graph_path(dir.path(), graph);
        let db = Omnigraph::open_read_only(uri.to_str().unwrap())
            .await
            .unwrap();
        live.insert(graph.to_owned(), Arc::new(db));
    }
    let bundle = capture_deployment(dir.path()).unwrap();
    let served = plan_captured_deployment(&bundle, &admission, &owner(), &live)
        .await
        .unwrap();
    for failed in [direct, served] {
        assert!(!failed.ok, "{failed:?}");
        assert!(
            failed
                .diagnostics
                .iter()
                .any(|d| d.code == "schema_preflight_failed"),
            "{failed:?}"
        );
        assert!(
            failed
                .diagnostics
                .iter()
                .all(|d| !d.code.starts_with("policy_")),
            "{failed:?}"
        );
    }
}

#[tokio::test]
async fn policy_plan_reviews_existing_forks_under_the_applied_grants() {
    let dir = crate::tests::identity_fixture();
    let root = dir.path().to_str().unwrap();
    let policy = dir.path().join("base.policy.yaml");
    let applied = r#"
version: 1
protected_branches: [main]
groups:
  managers: [principal:owner]
  members: [principal:reader, principal:owner]
  exporters: [principal:collaborator]
rules:
  - id: inspect
    allow: {actors: {group: managers}, actions: [read]}
  - id: download
    allow: {actors: {group: exporters}, actions: [export]}
  - id: fork
    allow: {actors: {group: members}, actions: [branch_create], target_branch_scope: unprotected}
"#;
    fs::write(&policy, applied).unwrap();
    bootstrap(dir.path()).await;
    unlock(root).await;
    let graph = applied_graph_path(dir.path(), "knowledge");
    let db = Omnigraph::open(graph.to_str().unwrap())
        .await
        .unwrap()
        .with_policy(Arc::new(
            omnigraph_policy::PolicyEngine::load_graph(&policy, "knowledge").unwrap(),
        ));
    db.branch_create_as("sealed", Some("principal:reader"))
        .await
        .unwrap();

    // Change just one grant. Losing sight of the source must trigger
    // review even without any gains or revocation of branch creation.
    let actor = IdentityAuthorization::authenticated("principal:owner").unwrap();
    let mut losses = Vec::new();
    for (action, subject) in [
        ("read", "principal:owner"),
        ("export", "principal:collaborator"),
    ] {
        let grant = format!("actions: [{action}]");
        let candidate = applied.replace(&grant, &format!("{grant}, branch_scope: unprotected"));
        fs::write(&policy, candidate).unwrap();
        let direct = plan_config_dir_authorized(dir.path(), &actor).await;
        losses.push((
            action,
            subject,
            direct.plan,
            capture_deployment(dir.path()).unwrap(),
        ));
    }

    // Each policy alone is clean. The replacement grants read on a live
    // fork while revoking creation. It cannot grant the planner visibility.
    let candidate = applied
        .replace("[main]", "[main, release]")
        .replace(
            "[principal:owner]",
            "[principal:owner, principal:collaborator]",
        )
        .replace(
            "[branch_create], target_branch_scope",
            "[read], branch_scope",
        );
    fs::write(&policy, candidate).unwrap();
    let direct = plan_config_dir_authorized(dir.path(), &actor).await;
    let manager = IdentityAuthorization::authenticated("principal:collaborator").unwrap();
    let limited = plan_config_dir_authorized(dir.path(), &manager).await;
    assert!(limited.plan.ok, "{limited:?}");
    assert!(
        limited
            .plan
            .diagnostics
            .iter()
            .any(|d| d.code == "policy_fork_review_incomplete")
    );
    assert!(
        !serde_json::to_string(&limited.plan)
            .unwrap()
            .contains("sealed")
    );
    let denied = IdentityAuthorization::authenticated("principal:reader").unwrap();
    let refused = plan_config_dir_authorized(dir.path(), &denied).await;
    assert!(!refused.plan.ok && refused.authorization.is_none());
    assert!(
        refused
            .plan
            .diagnostics
            .iter()
            .all(|d| d.code == "policy_denied")
    );

    let admission = acquire_cluster_admission(root, ClusterAdmissionPurpose::Serve)
        .await
        .unwrap()
        .unwrap();
    let bundle = capture_deployment(dir.path()).unwrap();
    let handles = BTreeMap::from([("knowledge".into(), Arc::new(db))]);
    for (action, subject, direct, loss) in losses {
        let served =
            plan_captured_deployment(&loss, &admission, &identity("principal:owner"), &handles)
                .await
                .unwrap();
        for plan in [direct, served] {
            assert!(plan.ok, "{plan:?}");
            let mut permissions = plan
                .diagnostics
                .iter()
                .filter(|d| d.code.starts_with("policy_permission_"))
                .peekable();
            assert!(permissions.peek().is_some(), "{plan:?}");
            assert!(
                permissions.all(|d| d.code == "policy_permission_lost"
                    && d.message.contains(subject)
                    && d.message.contains(&format!("loses {action} "))),
                "{plan:?}"
            );
            assert!(
                plan.diagnostics
                    .iter()
                    .any(|d| d.code == "policy_fork_access_retained"
                        && d.message.contains(subject)
                        && d.message.contains("sealed")
                        && d.message.contains("started from main")),
                "{plan:?}"
            );
        }
    }
    let served =
        plan_captured_deployment(&bundle, &admission, &identity("principal:owner"), &handles)
            .await
            .unwrap();
    for plan in [direct.plan, served] {
        assert!(plan.ok, "{plan:?}");
        assert!(
            plan.diagnostics
                .iter()
                .all(|d| d.code != "policy_indirect_read")
        );
        let root_name = graph.file_name().unwrap().to_str().unwrap();
        assert!(
            plan.diagnostics
                .iter()
                .all(|d| !d.message.contains(root_name))
        );
        for (code, subject) in [
            ("policy_permission_gained", "principal:reader"),
            ("policy_permission_lost", "principal:reader"),
            ("policy_inherited_access", "principal:reader"),
            ("policy_fork_access_retained", "principal:owner"),
            ("policy_branch_reclassified", "release"),
        ] {
            let fork = matches!(
                code,
                "policy_inherited_access" | "policy_fork_access_retained"
            );
            assert!(
                plan.diagnostics.iter().any(|d| d.code == code
                    && d.path == "graph.knowledge"
                    && d.severity == DiagnosticSeverity::Warning
                    && d.message.contains(subject)
                    && (!fork || d.message.contains("sealed"))),
                "missing {code} in {:?}",
                plan.diagnostics
            );
        }
    }
}

#[tokio::test]
async fn captured_input_is_revalidated_and_preflight_keeps_original_writer() {
    let dir = crate::tests::identity_fixture();
    let root = dir.path().to_str().unwrap();
    bootstrap(dir.path()).await;
    unlock(root).await;
    let admission = acquire_cluster_admission(root, ClusterAdmissionPurpose::Serve)
        .await
        .unwrap()
        .unwrap();
    let original_bytes = fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap();
    let mut bundle = capture_deployment(dir.path()).unwrap();
    let original = serde_json::to_value(&bundle).unwrap();
    for field in [
        "options",
        "adopt_graphs",
        "recreate_graphs",
        "schema_corrections",
        "repair_catalog",
        "delete_graphs",
    ] {
        let mut legacy = original.clone();
        legacy[field] = serde_json::json!({});
        let error = serde_json::from_value::<CapturedDeployment>(legacy).unwrap_err();
        assert!(
            error.to_string().contains("unknown field"),
            "{field}: {error}"
        );
    }
    let mut raw: RawClusterConfig = serde_json::from_str(&bundle.config_semantics).unwrap();
    raw.state.lock = Some(false);
    bundle.config_semantics = serde_json::to_string(&raw).unwrap();
    bundle.config_digest = desired_config_digest_from_semantics(
        &bundle.config_semantics,
        &bundle
            .resources
            .iter()
            .map(|(key, value)| (key.clone(), value.digest.clone()))
            .collect(),
    );
    let mut effects = false;
    let error = apply_captured_deployment(
        &bundle,
        None,
        &owner(),
        &admission,
        &BTreeMap::new(),
        |_, _, _| {},
        |_| panic!("refused input must not be accepted"),
        &mut effects,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "deployment_requires_lock");
    assert!(!effects);
    assert_eq!(
        fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap(),
        original_bytes
    );
    assert_eq!(
        deployment_status(root, None, &owner())
            .await
            .unwrap()
            .lock_id
            .as_deref(),
        Some(admission.lock_id())
    );
}

#[tokio::test]
async fn graph_creation_preserves_foreign_roots_and_refuses_a_lost_ledger() {
    async fn assert_bootstrap_refused(dir: &Path) {
        let controls = file_bytes(&dir.join(CLUSTER_STATE_DIR));
        let captured = capture_deployment(dir).unwrap();
        assert_eq!(
            preflight_deployment(&captured, &owner())
                .await
                .unwrap_err()
                .code,
            "graph_root_exists"
        );
        assert_eq!(
            apply_deployment(dir, None, &owner(), |_, _, _| panic!(
                "bootstrap accepted graph residue"
            ))
            .await
            .unwrap_err()
            .code,
            "graph_root_exists"
        );
        assert!(!dir.join(CLUSTER_STATE_FILE).exists());
        assert!(
            file_bytes(&dir.join(CLUSTER_STATE_DIR)) == controls,
            "bootstrap refusal changed control files"
        );
    }

    let dir = crate::tests::identity_fixture();
    bootstrap(dir.path()).await;
    let store = ClusterStore::for_config_dir(dir.path()).unwrap();

    // A populated id-only path has no ledger binding. Adding the same logical
    // graph creates its own physical lifetime and preserves the unrelated files.
    let foreign = dir.path().join("graphs/second.omni");
    // Exact-root preflight may reuse an empty local staging tree only.
    fs::write(&foreign, b"marker").unwrap();
    assert!(
        !store
            .graph_root_is_empty_local_directory(foreign.to_str().unwrap())
            .unwrap()
    );
    fs::remove_file(&foreign).unwrap();
    fs::create_dir(&foreign).unwrap();
    assert!(
        store
            .graph_root_is_empty_local_directory(foreign.to_str().unwrap())
            .unwrap()
    );
    for index in 0..64 {
        fs::create_dir(foreign.join(index.to_string())).unwrap();
    }
    assert!(
        !store
            .graph_root_is_empty_local_directory(foreign.to_str().unwrap())
            .unwrap()
    );
    fs::remove_dir_all(&foreign).unwrap();
    #[cfg(unix)]
    for broken in [false, true] {
        fs::create_dir(&foreign).unwrap();
        let external = tempfile::tempdir().unwrap();
        let target = if broken {
            external.path().join("absent")
        } else {
            external.path().to_path_buf()
        };
        std::os::unix::fs::symlink(target, foreign.join("__manifest")).unwrap();
        assert!(
            !store
                .graph_root_is_empty_local_directory(foreign.to_str().unwrap())
                .unwrap()
        );
        assert!(fs::read_dir(external.path()).unwrap().next().is_none());
        fs::remove_dir_all(&foreign).unwrap();
    }
    let original = Omnigraph::init(foreign.to_str().unwrap(), crate::tests::SCHEMA)
        .await
        .unwrap();
    let original_contract = original.schema_contract_digest();
    drop(original);
    fs::write(foreign.join("keep"), b"foreign").unwrap();
    assert!(
        !store
            .graph_root_is_empty_local_directory(foreign.to_str().unwrap())
            .unwrap()
    );
    for uri in [
        "s3://test/graphs/second.omni",
        "az://test/graphs/second.omni",
    ] {
        assert!(!store.graph_root_is_empty_local_directory(uri).unwrap());
    }
    add_second_graph(dir.path());
    bootstrap(dir.path()).await;
    let knowledge = applied_graph_path(dir.path(), "knowledge");
    let second = applied_graph_path(dir.path(), "second");
    assert_ne!(second, foreign);
    assert_ne!(graph_state(dir.path(), "second").await.0, original_contract);
    assert_eq!(fs::read(foreign.join("keep")).unwrap(), b"foreign");
    assert_eq!(
        Omnigraph::open_read_only(foreign.to_str().unwrap())
            .await
            .unwrap()
            .schema_contract_digest(),
        original_contract
    );

    // Losing the ledger removes the authority to adopt or delete either lifetime.
    let retained = [file_bytes(&knowledge), file_bytes(&second)];
    fs::remove_file(dir.path().join(CLUSTER_STATE_FILE)).unwrap();
    assert_bootstrap_refused(dir.path()).await;
    assert!(
        [file_bytes(&knowledge), file_bytes(&second)] == retained,
        "bootstrap refusal changed a graph whose ledger was lost"
    );
    assert_eq!(fs::read(foreign.join("keep")).unwrap(), b"foreign");

    #[cfg(unix)]
    {
        // A policy-only bootstrap opens no graphs, so the initial inventory
        // check itself must notice the dangling link.
        let graphs = dir.path().join(CLUSTER_GRAPHS_DIR);
        let parked = dir.path().join("retained-graphs");
        fs::rename(&graphs, &parked).unwrap();
        let retained = file_bytes(&parked);
        let absent = dir.path().join("missing-target");
        std::os::unix::fs::symlink(&absent, &graphs).unwrap();
        fs::write(dir.path().join(CLUSTER_CONFIG_FILE),
            "version: 1\npolicies:\n  management:\n    file: ./management.policy.yaml\n    applies_to: [cluster]\n").unwrap();
        assert_bootstrap_refused(dir.path()).await;
        assert_eq!(fs::read_link(&graphs).unwrap(), absent);
        assert!(!absent.exists());
        assert!(
            file_bytes(&parked) == retained,
            "bootstrap refusal changed graph files"
        );
    }
}

/// The achieved revision names each root and records no location, so the
/// ledger resolves, serves and deploys each graph under the root it is read
/// from, and a named branch reads the data it inherited there too (#1233).
/// `failpoints.rs::deployment_recovers_exact_input_at_every_acceptance_seam`
/// refuses an outstanding deployment at a copy.
#[tokio::test]
async fn a_relocated_cluster_resolves_serves_and_deploys_at_its_new_root() {
    let dir = crate::tests::identity_fixture();
    bootstrap(dir.path()).await;
    unlock(dir.path().to_str().unwrap()).await;
    let graph = applied_graph_path(dir.path(), "knowledge");
    let db = Omnigraph::open(graph.to_str().unwrap()).await.unwrap();
    let db = omnigraph::Session::from_defaults(
        Arc::new(db),
        omnigraph::settings::SessionSettings::default(),
    );
    let row = r#"{"type":"Person","data":{"name":"Alice"}}"#;
    db.load_jsonl(row, omnigraph::loader::LoadMode::Upsert)
        .await
        .unwrap();
    db.branch_create("review").await.unwrap();
    db.branch_create_from(ReadTarget::branch("review"), "child")
        .await
        .unwrap();
    drop(db);
    let applied = graph_state(dir.path(), "knowledge").await;
    let name = applied_graph_path(dir.path(), "knowledge")
        .file_name()
        .unwrap()
        .to_owned();
    let ledger: serde_json::Value =
        serde_json::from_slice(&fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap()).unwrap();
    assert_eq!(
        ledger["applied_revision"]["graph_roots"]["knowledge"],
        name.to_str().unwrap()
    );
    // A location is not a name: the same root spelled in full is refused.
    let named = fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap();
    let mut located = ledger.clone();
    located["applied_revision"]["graph_roots"]["knowledge"] =
        applied_graph_path(dir.path(), "knowledge")
            .to_str()
            .unwrap()
            .into();
    fs::write(
        dir.path().join(CLUSTER_STATE_FILE),
        serde_json::to_vec(&located).unwrap(),
    )
    .unwrap();
    assert_eq!(
        crate::resolve_graph_storage_uri(dir.path().to_str().unwrap(), "knowledge")
            .await
            .unwrap_err()
            .code,
        "invalid_state"
    );
    fs::write(dir.path().join(CLUSTER_STATE_FILE), named).unwrap();

    let home = tempfile::tempdir().unwrap();
    let moved = home.path().join("moved");
    fs::rename(dir.path(), &moved).unwrap();
    let root = moved.to_str().unwrap();
    let knowledge = std::path::PathBuf::from(
        omnigraph_storage::LocalRoot::from_path(&moved)
            .unwrap()
            .join(&format!("graphs/{}", name.to_string_lossy()))
            .unwrap()
            .as_storage_str(),
    );
    assert_eq!(
        crate::resolve_graph_storage_uri(root, "knowledge")
            .await
            .unwrap(),
        knowledge.to_str().unwrap()
    );
    let snapshot = crate::read_serving_snapshot(&moved).await.unwrap();
    assert!(snapshot.quarantined_graphs.is_empty());
    assert!(
        snapshot.diagnostics.is_empty(),
        "{:?}",
        snapshot.diagnostics
    );
    assert_eq!(snapshot.graphs[0].root, knowledge);
    assert_eq!(graph_state(&moved, "knowledge").await, applied);
    assert!(!dir.path().exists());
    let served = Omnigraph::open_read_only(knowledge.to_str().unwrap())
        .await
        .unwrap();
    for branch in ["main", "review", "child"] {
        let exported = served.export_jsonl(branch, &[]).await.unwrap();
        assert!(exported.contains("Alice"), "{branch}: {exported}");
    }
    drop(served);

    // A direct writer is admitted at the new root, and a deployment there
    // keeps the first graph and creates the second beside it.
    let admission = crate::acquire_graph_admission(
        knowledge.to_str().unwrap(),
        crate::ClusterAdmissionPurpose::GraphOperation,
    )
    .await
    .unwrap()
    .unwrap();
    admission.release_after_settlement().await.unwrap();
    add_second_graph(&moved);
    bootstrap(&moved).await;
    assert_eq!(applied_graph_path(&moved, "knowledge"), knowledge);
    assert_eq!(graph_state(&moved, "knowledge").await.0, applied.0);
    assert!(
        applied_graph_path(&moved, "second").starts_with(
            omnigraph_storage::LocalRoot::from_path(&moved)
                .unwrap()
                .as_path()
        )
    );
    graph_state(&moved, "second").await;
}

fn identity(actor: &str) -> DeploymentCaller {
    DeploymentCaller::AuthenticatedIdentity(IdentityAuthorization::authenticated(actor).unwrap())
}

fn invariant_violation(d: &Diagnostic) -> bool {
    d.code == "policy_invariant_violation" && d.severity == DiagnosticSeverity::Error
}

fn assert_frozen<T>(result: Result<T, Diagnostic>) {
    let Err(error) = result else {
        panic!("accepted a change prohibited by a policy invariant");
    };
    assert!(invariant_violation(&error), "{error:?}");
}

#[tokio::test]
async fn no_indirect_reads_rejects_the_candidate_before_bootstrap() {
    let dir = crate::tests::identity_fixture();
    let management = dir.path().join("management.policy.yaml");
    let source = fs::read_to_string(&management).unwrap();
    fs::write(management, source + "invariants: [no_indirect_reads]\n").unwrap();
    fs::write(
        dir.path().join("base.policy.yaml"),
        r#"
version: 1
protected_branches: [main]
groups:
  members: [reader]
rules:
  - id: fork
    allow: {actors: {group: members}, actions: [branch_create]}
  - id: team's view
    allow: {actors: {group: members}, actions: [read], branch_scope: unprotected}
"#,
    )
    .unwrap();
    let validated = validate_config_dir(dir.path());
    assert!(
        !validated.ok && validated.diagnostics.iter().any(invariant_violation),
        "{validated:?}"
    );
    let refusal = validated
        .diagnostics
        .iter()
        .find(|d| invariant_violation(d))
        .unwrap();
    for detail in [
        "reader",
        "branch_create",
        "protected",
        "unprotected",
        "team's view",
        "members",
    ] {
        assert!(refusal.message.contains(detail), "{refusal:?}");
    }
    assert_frozen(apply_deployment(dir.path(), None, &owner(), |_, _, _| {}).await);
    assert!(!dir.path().join(CLUSTER_STATE_FILE).exists());

    // A catalogue-only binding cannot create branches.
    edit_config(dir.path(), |config| {
        config["policies"]["base"]["applies_to"] = yaml_serde::from_str("[og_catalog]").unwrap();
    });
    assert!(validate_config_dir(dir.path()).ok);
}

#[tokio::test]
async fn permission_freezes_cover_both_policies_and_every_deployment_path() {
    let dir = crate::tests::identity_fixture();
    let root = dir.path().to_str().unwrap();
    let config = dir.path().join(CLUSTER_CONFIG_FILE);
    let management = dir.path().join("management.policy.yaml");
    let policy = dir.path().join("base.policy.yaml");
    let ledger = dir.path().join(CLUSTER_STATE_FILE);
    let source = fs::read_to_string(&config)
        .unwrap()
        .replace("graphs:\n", "graphs:\n  second:\n    schema: ./people.pg\n");
    let cluster = fs::read_to_string(&management)
        .unwrap()
        .replace("configure-cluster", "owners' rule");
    let frozen =
        format!("{cluster}invariants: [no_new_graph_permissions, no_new_cluster_permissions]\n");
    let graph = r#"
version: 1
protected_branches: [main, hidden]
groups:
  viewers: [reader, former]
rules:
  - id: team's view
    allow: {actors: {group: viewers}, actions: [read], branch_scope: unprotected}
"#;
    fs::write(&config, &source).unwrap();
    fs::write(&management, &frozen).unwrap();
    fs::write(&policy, graph).unwrap();
    bootstrap(dir.path()).await;
    unlock(root).await;
    let before = fs::read(&ledger).unwrap();
    let member = graph.replace("[reader, former]", "[reader, former, new]");
    let actor = IdentityAuthorization::authenticated("principal:owner").unwrap();
    let evidence = plan_config_dir_authorized(dir.path(), &actor)
        .await
        .authorization
        .unwrap();
    let unprotected = graph.replace("[main, hidden]", "[main]");
    let rebound = source.replace("[knowledge]", "[second]");
    let catalogue = source.replace("[knowledge]", "[og_catalog]");
    let catalogue_read = graph.replace(", branch_scope: unprotected", "");
    // The catalogue only asks for read with no branch. A scoped read
    // cannot grant it. The unscoped counterpart below must still fail.
    fs::write(&config, &catalogue).unwrap();
    let scoped = plan_config_dir_authorized(dir.path(), &actor).await;
    assert!(
        scoped.plan.ok && scoped.authorization.is_some(),
        "{scoped:?}"
    );
    let promoted = cluster.replace("principal:collaborator]", "principal:collaborator, new]");
    for (candidate, manager, rules) in [
        (&source, &frozen, unprotected.as_str()),
        (&rebound, &frozen, graph),
        (&catalogue, &frozen, catalogue_read.as_str()),
        (&source, &promoted, graph),
        (&source, &cluster, member.as_str()),
    ] {
        fs::write(&config, candidate).unwrap();
        fs::write(&management, manager).unwrap();
        fs::write(&policy, rules).unwrap();
        let plan = plan_config_dir_authorized(dir.path(), &actor).await;
        assert!(!plan.plan.ok && plan.authorization.is_none());
        assert!(
            plan.plan.diagnostics.iter().any(invariant_violation),
            "{plan:?}"
        );
        // Reauthorization does not run the plan preflight. The invariant
        // must reject this request before comparing stale plan evidence.
        let refusal = authorize_apply_plan(dir.path(), &actor, &evidence)
            .await
            .unwrap_err();
        assert!(invariant_violation(&refusal), "{refusal:?}");
        let details = if manager == &promoted {
            &["new", "config_manage", "owners' rule", "owners"][..]
        } else {
            &["read", "team's view", "viewers"][..]
        };
        for detail in details {
            assert!(refusal.message.contains(detail), "{refusal:?}");
        }
        if rules == member {
            for detail in ["new", "unprotected"] {
                assert!(refusal.message.contains(detail), "{refusal:?}");
            }
        }
        assert_frozen(apply_deployment(dir.path(), None, &owner(), |_, _, _| {}).await);
        assert_eq!(fs::read(&ledger).unwrap(), before);
    }
    // Dropping the old freeze and granting read in one deployment must
    // also fail before the server drains or opens an affected graph.
    let bundle = capture_deployment(dir.path()).unwrap();
    let admission = acquire_cluster_admission(root, ClusterAdmissionPurpose::Serve)
        .await
        .unwrap()
        .unwrap();
    let caller = DeploymentCaller::AuthenticatedIdentity(actor);
    assert_frozen(preflight_deployment(&bundle, &caller).await);
    assert_frozen(prepare_deployment_preview(&bundle, &admission, &caller).await);
    let live = BTreeMap::new();
    assert_frozen(plan_captured_deployment(&bundle, &admission, &caller, &live).await);
    let mut effects = false;
    assert_frozen(
        apply_captured_deployment(
            &bundle,
            None,
            &caller,
            &admission,
            &live,
            |_, _, _| {},
            |_| panic!("accepted a frozen grant"),
            &mut effects,
        )
        .await,
    );
    assert!(!effects);
    admission.release_after_settlement().await.unwrap();

    // Revocation and then removal are allowed. Restoring the freeze and
    // granting in one step is refused. A later unfrozen grant is allowed.
    fs::write(&policy, graph.replace("[reader, former]", "[reader]")).unwrap();
    for active in [&frozen, &cluster] {
        fs::write(&management, active).unwrap();
        bootstrap(dir.path()).await;
        unlock(root).await;
    }
    fs::write(&policy, &member).unwrap();
    fs::write(&management, &frozen).unwrap();
    assert_frozen(apply_deployment(dir.path(), None, &caller, |_, _, _| {}).await);
    fs::write(&management, cluster).unwrap();
    bootstrap(dir.path()).await;
}

fn delegated_fixture() -> tempfile::TempDir {
    let dir = crate::tests::identity_fixture();
    fs::write(
        dir.path().join("management.policy.yaml"),
        r#"
version: 1
groups:
  owners: [root]
  deployers: [builder, editor, operator, both, principal:owner]
  editors: [editor, both, principal:owner, extras]
  operators: [operator, both, principal:owner, extras]
rules:
  - id: own
    allow: {actors: {group: owners}, actions: [config_manage]}
  - id: submit
    allow: {actors: {group: deployers}, actions: [deploy]}
  - id: policies
    allow: {actors: {group: editors}, actions: [policy_manage]}
  - id: infrastructure
    allow: {actors: {group: operators}, actions: [infrastructure_manage]}
"#,
    )
    .unwrap();
    dir
}

#[tokio::test]
async fn deployment_plans_distinguish_new_administrative_trust_from_existing_grants() {
    let dir = delegated_fixture();
    bootstrap(dir.path()).await;
    let root = dir.path().to_str().unwrap();
    unlock(root).await;
    let management = dir.path().join("management.policy.yaml");
    // Extras already has both specialist actions but lacks deploy. Editor
    // gains full management. Root keeps only delegated graph policy edits.
    let proposal = fs::read_to_string(&management)
        .unwrap()
        .replace("[root]", "[editor]")
        .replace("[builder, editor", "[root, extras, builder, editor")
        .replace("[editor, both", "[root, editor, both")
        .replace("id: infrastructure", "id: providers");
    fs::write(&management, proposal).unwrap();
    let direct = plan_config_dir(dir.path()).await;
    let admission = acquire_cluster_admission(root, ClusterAdmissionPurpose::Serve)
        .await
        .unwrap()
        .unwrap();
    let bundle = capture_deployment(dir.path()).unwrap();
    let served = plan_captured_deployment(&bundle, &admission, &owner(), &BTreeMap::new())
        .await
        .unwrap();
    for plan in [direct, served] {
        assert!(plan.ok, "{plan:?}");
        let findings = |code: &str| {
            plan.diagnostics
                .iter()
                .filter(|d| d.code == code)
                .map(|d| d.message.as_str())
                .collect::<Vec<_>>()
        };
        let edits = findings("policy_admin_escalation");
        assert_eq!(edits.len(), 2, "{edits:?}");
        assert!(
            edits
                .iter()
                .any(|m| m.contains(r#""editor" can edit cluster and graph"#))
        );
        assert!(
            edits
                .iter()
                .any(|m| m.contains(r#""extras" can edit graph"#))
        );
        let trust = findings("policy_infrastructure_trust");
        assert_eq!(trust.len(), 2, "{trust:?}");
        assert!(
            trust
                .iter()
                .any(|m| m.contains(r#""editor""#) && m.contains("config_manage"))
        );
        assert!(trust.iter().any(|m| m.contains(r#""extras""#)
            && m.contains("credentials")
            && m.contains("deploy")
            && m.contains("providers")
            && m.contains("infrastructure_manage")));
    }
}

#[tokio::test]
async fn deployment_requires_every_changed_scope_from_the_applied_policy() {
    let dir = delegated_fixture();
    let config = dir.path().join(CLUSTER_CONFIG_FILE);
    let original = fs::read_to_string(&config).unwrap()
        + "providers:\n  embedding:\n    selected: {kind: mock, model: 'mock:first'}\n";
    fs::write(&config, &original).unwrap();
    bootstrap(dir.path()).await;
    unlock(dir.path().to_str().unwrap()).await;
    let store = ClusterStore::for_config_dir(dir.path()).unwrap();
    let (state, _) = execution::read_existing(&store).await.unwrap();
    let applied = crate::authorization::AppliedPolicies::load(&store, &state)
        .await
        .unwrap();
    let rebound = original.replace("[knowledge]", "[graph.og_catalog]");
    let bind_provider = |source: &str| {
        source.replace(
            "  knowledge:\n",
            "  knowledge:\n    embedding_provider: selected\n",
        )
    };
    // Check independent edits as well as combinations. Merely binding an
    // existing provider or moving unchanged policy bytes is a real change.
    let everyone: &[&str] = &["builder", "editor", "operator", "both"];
    let infrastructure: &[&str] = &["operator", "both"];
    let management =
        "  management:\n    file: ./management.policy.yaml\n    applies_to: [cluster]\n";
    let with_blobs = original.replace(
        "  knowledge:\n",
        "  knowledge:\n    external_blobs:\n      allow: [{base: 's3://trusted-bucket/data/', scope: server_safe}]\n",
    );
    let added = original.replace("graphs:\n", "graphs:\n  second:\n    schema: ./people.pg\n");
    fs::copy(
        dir.path().join("management.policy.yaml"),
        dir.path().join("relocated.policy.yaml"),
    )
    .unwrap();
    // A new name or file path changes the desired config digest but
    // neither the policy authority nor the runtime bindings.
    for (source, allowed) in [
        (original.clone(), everyone),
        (original.replace("name: test", "name: renamed"), everyone),
        (
            original.replace("./management.policy.yaml", "./relocated.policy.yaml"),
            everyone,
        ),
        (rebound.clone(), &["editor", "both"]),
        (
            original.replace("mock:first", "mock:second"),
            infrastructure,
        ),
        (bind_provider(&original), infrastructure),
        (with_blobs, infrastructure),
        (added, infrastructure),
        (bind_provider(&rebound), &["both"]),
        (original.replace("  management:", "  renamed:"), &[]),
        (original.replace(management, ""), &[]),
    ] {
        fs::write(&config, &source).unwrap();
        let bundle = capture_deployment(dir.path()).unwrap();
        if source != original && allowed == everyone {
            assert_ne!(
                Some(&bundle.config_digest),
                state.applied_revision.config_digest.as_ref()
            );
        }
        for actor in ["root", "builder", "editor", "operator", "both", "extras"] {
            let result = applied.check_deployment(actor, &state, &bundle);
            assert_eq!(
                result.is_ok(),
                actor == "root" || allowed.contains(&actor),
                "{actor} got {result:?} for {source}"
            );
        }
    }

    // Deleting a graph and its policy needs both delegated grants, plus
    // read and schema_apply from the graph's current policy.
    fs::write(&config, original).unwrap();
    edit_config(dir.path(), |config| {
        config["graphs"] = yaml_serde::from_str("{}").unwrap();
        config["policies"]
            .as_mapping_mut()
            .unwrap()
            .remove(yaml_serde::Value::from("base"));
    });
    let actor = IdentityAuthorization::authenticated("principal:owner").unwrap();
    let plan = plan_config_dir_authorized(dir.path(), &actor).await;
    assert!(plan.plan.ok, "{plan:?}");
    let proof = plan.authorization.unwrap();
    assert_eq!(
        proof
            .checks
            .iter()
            .map(|check| check.action.as_str())
            .collect::<Vec<_>>(),
        [
            "deploy",
            "policy_manage",
            "infrastructure_manage",
            "read",
            "schema_apply"
        ]
    );
    assert_eq!(
        authorize_apply_plan(dir.path(), &actor, &proof)
            .await
            .unwrap(),
        proof
    );
    for actor in ["operator", "editor", "both"] {
        let denied = plan_config_dir_authorized(
            dir.path(),
            &IdentityAuthorization::authenticated(actor).unwrap(),
        )
        .await;
        assert!(
            !denied.plan.ok && denied.authorization.is_none() && denied.plan.changes.is_empty(),
            "{denied:?}"
        );
        assert_eq!(
            apply_deployment(dir.path(), None, &identity(actor), |_, _, _| panic!(
                "denied deployment reported an ID"
            ))
            .await
            .unwrap_err()
            .code,
            "policy_denied"
        );
    }
    let (after, _) = execution::read_existing(&store).await.unwrap();
    assert_eq!(after.state_revision, state.state_revision);
    assert!(applied_graph_path(dir.path(), "knowledge").exists());
}

#[tokio::test]
async fn delegated_deployment_observes_only_its_own_authenticated_receipts() {
    let dir = delegated_fixture();
    let root = dir.path().to_str().unwrap();
    let attributed = bootstrap(dir.path()).await;
    unlock(root).await;
    let caller = identity("builder");
    let builder = IdentityAuthorization::authenticated("builder").unwrap();
    let status = deployment_status(root, None, &caller).await.unwrap();
    let id = status.next_deployment_id();
    assert!(matches!(
        deployment_receipt(root, &id, &builder).await.unwrap().0,
        DeploymentLookup::NotRecorded
    ));
    assert!(matches!(
        deployment_status(root, Some(&id), &caller)
            .await
            .unwrap()
            .lookup,
        Some(DeploymentLookup::NotRecorded)
    ));
    let query = dir.path().join("people.gq");
    fs::write(&query, fs::read_to_string(&query).unwrap() + "\n").unwrap();
    for _ in 0..2 {
        let result = apply_deployment(dir.path(), Some(&id), &caller, |_, _, _| {})
            .await
            .unwrap();
        assert!(matches!(result, DeploymentLookup::Complete { result } if result.converged));
    }
    deployment_status(root, Some(&id), &caller).await.unwrap();
    // A competing nonce and a different ledger disclose no receipt.
    let mismatch = status.next_deployment_id();
    let different = id.replace(&status.ledger_id, &Ulid::new().to_string());
    for (request, expected) in [
        (&mismatch, DeploymentLookup::IdentityMismatch),
        (&different, DeploymentLookup::DifferentLedger),
    ] {
        for observed in [
            deployment_receipt(root, request, &builder).await.unwrap().0,
            deployment_status(root, Some(request), &caller)
                .await
                .unwrap()
                .lookup
                .unwrap(),
        ] {
            assert_eq!(
                std::mem::discriminant(&observed),
                std::mem::discriminant(&expected),
                "{observed:?}"
            );
        }
    }
    // The bootstrap actor was only attributed by a storage owner.
    for (actor, other) in [("editor", &id), ("principal:owner", &attributed.id)] {
        assert_eq!(
            deployment_status(root, Some(other), &identity(actor))
                .await
                .unwrap_err()
                .code,
            "policy_denied"
        );
        assert_eq!(
            deployment_receipt(
                root,
                other,
                &IdentityAuthorization::authenticated(actor).unwrap()
            )
            .await
            .unwrap_err()
            .code,
            "policy_denied"
        );
        assert_eq!(
            apply_deployment(dir.path(), Some(other), &identity(actor), |_, _, _| {})
                .await
                .unwrap_err()
                .code,
            "policy_denied"
        );
    }
    assert_eq!(
        reconcile_deployment(root, &id, true, &caller)
            .await
            .unwrap_err()
            .code,
        "policy_denied"
    );
    let management = dir.path().join("management.policy.yaml");
    fs::write(
        &management,
        fs::read_to_string(&management)
            .unwrap()
            .replace("[root]", "[root, both]"),
    )
    .unwrap();
    assert_eq!(
        apply_deployment(dir.path(), None, &identity("both"), |_, _, _| {})
            .await
            .unwrap_err()
            .code,
        "policy_denied"
    );
    // Revocation preserves the initiating actor's exact receipt, but
    // stops access to current observations. Eviction removes that proof.
    fs::write(
        &management,
        fs::read_to_string(&management)
            .unwrap()
            .replace("[builder, editor", "[editor"),
    )
    .unwrap();
    bootstrap(dir.path()).await;
    assert!(matches!(
        deployment_receipt(root, &id, &builder).await.unwrap().0,
        DeploymentLookup::Complete { result } if result.id == id
    ));
    assert_eq!(
        deployment_status(root, Some(&id), &caller)
            .await
            .unwrap_err()
            .code,
        "policy_denied"
    );
    assert_eq!(
        deployment_receipt(root, &mismatch, &builder)
            .await
            .unwrap_err()
            .code,
        "policy_denied"
    );
    let ledger = dir.path().join(CLUSTER_STATE_FILE);
    let mut retained: serde_json::Value =
        serde_json::from_slice(&fs::read(&ledger).unwrap()).unwrap();
    retained["deployment_results"] = serde_json::json!([]);
    fs::write(ledger, serde_json::to_vec(&retained).unwrap()).unwrap();
    assert_eq!(
        deployment_receipt(root, &id, &builder)
            .await
            .unwrap_err()
            .code,
        "policy_denied"
    );
    let editor = IdentityAuthorization::authenticated("editor").unwrap();
    assert!(matches!(
        deployment_receipt(root, &id, &editor).await.unwrap().0,
        DeploymentLookup::ResultExpired { acceptance, outcome } if acceptance == "unknown" && outcome == "unknown"
    ));
}

#[tokio::test]
async fn authenticated_deployment_checks_current_policy_before_every_effect() {
    let dir = crate::tests::identity_fixture();
    let root = dir.path().to_str().unwrap();
    let policy_path = dir.path().join("base.policy.yaml");
    let policy = fs::read_to_string(&policy_path)
        .unwrap()
        .replace("groups:\n", "groups:\n  schema_owners: [principal:owner]\n")
        .replace(
            "actors: {group: owners}, actions: [schema_apply]",
            "actors: {group: schema_owners}, actions: [schema_apply]",
        );
    fs::write(&policy_path, policy).unwrap();
    bootstrap(dir.path()).await;
    unlock(root).await;
    let before = fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap();
    add_second_graph(dir.path());
    fs::write(
        dir.path().join("people.pg"),
        crate::tests::SCHEMA.replace("age: I32?", "age: I32?\n  email: String?"),
    )
    .unwrap();
    let error = apply_deployment(
        dir.path(),
        None,
        &identity("principal:collaborator"),
        |_, _, _| {},
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "policy_denied");
    assert_eq!(
        fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap(),
        before
    );
    assert_eq!(
        fs::read_dir(dir.path().join(CLUSTER_GRAPHS_DIR))
            .unwrap()
            .count(),
        1
    );
    assert!(
        deployment_status(root, None, &owner())
            .await
            .unwrap()
            .lock_id
            .is_none()
    );
    // Desired policy cannot grant the initiating request privileges it lacked
    // in the achieved policy, including a metadata-only deployment.
    let management = dir.path().join("management.policy.yaml");
    let source = fs::read_to_string(&management).unwrap().replace(
        "principal:collaborator]",
        "principal:collaborator, principal:reader]",
    );
    fs::write(management, source).unwrap();
    let error = apply_deployment(
        dir.path(),
        None,
        &identity("principal:reader"),
        |_, _, _| {},
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "policy_denied");
    assert_eq!(
        fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap(),
        before
    );
    // Graph removal still requires the existing schema capability in addition
    // to cluster management. A candidate policy cannot grant it retroactively.
    edit_config(dir.path(), |config| {
        config["graphs"] = yaml_serde::from_str("{}").unwrap();
        config["policies"]
            .as_mapping_mut()
            .unwrap()
            .remove(yaml_serde::Value::from("base"));
    });
    let graph_before = graph_state(dir.path(), "knowledge").await;
    let error = apply_deployment(
        dir.path(),
        None,
        &identity("principal:collaborator"),
        |_, _, _| {},
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "policy_denied");
    assert_eq!(
        fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap(),
        before
    );
    assert_eq!(graph_state(dir.path(), "knowledge").await, graph_before);
    assert!(!dir.path().join(CLUSTER_LOCK_FILE).exists());
    for actor in [None, Some("principal:collaborator".to_owned())] {
        let error = apply_deployment(
            dir.path(),
            None,
            &DeploymentCaller::storage_owner(actor),
            |_, _, _| {},
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "policy_denied");
        assert_eq!(
            fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap(),
            before
        );
        assert_eq!(graph_state(dir.path(), "knowledge").await, graph_before);
        assert!(!dir.path().join(CLUSTER_LOCK_FILE).exists());
    }
    // An already absent managed root remains removable by an authorized actor,
    // including through the observational planning path.
    fs::remove_dir_all(applied_graph_path(dir.path(), "knowledge")).unwrap();
    let identity = IdentityAuthorization::authenticated("principal:owner").unwrap();
    let plan = plan_config_dir_authorized(dir.path(), &identity).await;
    assert!(plan.plan.ok, "{plan:?}");
    let result = apply_deployment(
        dir.path(),
        None,
        &DeploymentCaller::AuthenticatedIdentity(identity),
        |_, _, _| {},
    )
    .await
    .unwrap();
    assert!(
        matches!(result, DeploymentLookup::Complete { result } if matches!(&result.graphs["knowledge"], GraphDeploymentResult::Deleted { contract } if contract == &graph_before.0))
    );
}

#[tokio::test]
async fn authenticated_deployment_records_the_authenticated_actor() {
    let dir = crate::tests::identity_fixture();
    let root = dir.path().to_str().unwrap();
    bootstrap(dir.path()).await;
    unlock(root).await;
    fs::write(
        dir.path().join("people.pg"),
        crate::tests::SCHEMA.replace("age: I32?", "age: I32?\n  email: String?"),
    )
    .unwrap();
    let result = apply_deployment(dir.path(), None, &identity("principal:owner"), |_, _, _| {})
        .await
        .unwrap();
    let DeploymentLookup::Complete { result } = result else {
        panic!("{result:?}");
    };
    assert_eq!(result.authority.kind, AuthorityKind::AuthenticatedIdentity);
    assert_eq!(result.authority.actor.as_deref(), Some("principal:owner"));
    let GraphDeploymentResult::Schema {
        result: SchemaApplySettlement::Committed { commit, .. },
    } = &result.graphs["knowledge"]
    else {
        panic!("{:?}", result.graphs);
    };
    assert_eq!(commit.actor_id.as_deref(), Some("principal:owner"));

    // The initiator retains only exact receipt access after its own policy
    // handoff. This cannot grant cluster status, successor execution, another
    // actor's result, or a storage owner's merely attributed result.
    unlock(root).await;
    let management = dir.path().join("management.policy.yaml");
    let source = fs::read_to_string(&management)
        .unwrap()
        .replace("principal:owner", "principal:successor");
    fs::write(&management, source).unwrap();
    let handoff = apply_deployment(dir.path(), None, &identity("principal:owner"), |_, _, _| {})
        .await
        .unwrap();
    let DeploymentLookup::Complete { result: handoff } = handoff else {
        panic!("handoff missing")
    };
    let actor = IdentityAuthorization::authenticated("principal:owner").unwrap();
    let before = fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap();
    for id in [&result.id, &handoff.id] {
        assert!(matches!(
            deployment_receipt(root, id, &actor).await.unwrap().0,
            DeploymentLookup::Complete { .. }
        ));
        assert_eq!(
            deployment_receipt(
                root,
                id,
                &IdentityAuthorization::authenticated("principal:reader").unwrap()
            )
            .await
            .unwrap_err()
            .code,
            "policy_denied"
        );
    }
    assert_eq!(
        deployment_status(root, None, &identity("principal:owner"))
            .await
            .unwrap_err()
            .code,
        "policy_denied"
    );
    let store = ClusterStore::for_config_dir(dir.path()).unwrap();
    let (mut state, cas) = execution::read_existing(&store).await.unwrap();
    let attributed = &state.deployment_results.as_ref().unwrap()[0];
    assert_eq!(attributed.authority.kind, AuthorityKind::StorageOwner);
    assert_eq!(
        deployment_receipt(root, &attributed.id, &actor)
            .await
            .unwrap_err()
            .code,
        "policy_denied"
    );
    let next = deployment_status(root, None, &owner())
        .await
        .unwrap()
        .next_deployment_id();
    assert_eq!(
        deployment_receipt(root, &next, &actor)
            .await
            .unwrap_err()
            .code,
        "policy_denied"
    );
    assert_eq!(
        fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap(),
        before
    );
    state
        .deployment_results
        .as_mut()
        .unwrap()
        .retain(|entry| entry.id == handoff.id);
    store
        .write_state(&state, Some(&cas), &mut store.observations())
        .await
        .unwrap();
    assert_eq!(
        deployment_receipt(root, &result.id, &actor)
            .await
            .unwrap_err()
            .code,
        "policy_denied"
    );
}

#[tokio::test]
async fn authenticated_bootstrap_is_explicit_exact_and_single_use() {
    let dir = crate::tests::identity_fixture();
    let error = apply_deployment(dir.path(), None, &identity("principal:owner"), |_, _, _| {})
        .await
        .unwrap_err();
    assert_eq!(error.code, "bootstrap_authority_required");
    assert!(!dir.path().join(CLUSTER_STATE_FILE).exists());
    let capability = DeploymentCaller::AuthenticatedIdentity(
        IdentityAuthorization::bootstrap_config_dir("principal:owner", dir.path()).unwrap(),
    );
    let schema = fs::read_to_string(dir.path().join("people.pg")).unwrap();
    fs::write(
        dir.path().join("people.pg"),
        schema.replace("age: I32?", "age: I32?\n  extra: String?"),
    )
    .unwrap();
    let error = apply_deployment(dir.path(), None, &capability, |_, _, _| {})
        .await
        .unwrap_err();
    assert_eq!(error.code, "bootstrap_authority_mismatch");
    assert!(!dir.path().join(CLUSTER_STATE_FILE).exists());
    fs::write(dir.path().join("people.pg"), schema).unwrap();
    // A pristine stamped ledger may already exist after initialization lost its
    // caller before acceptance. Repeated observed plans consume no authority.
    let store = ClusterStore::for_config_dir(dir.path()).unwrap();
    let pristine = execution::bootstrap_state(crate::types::AdmissionStamp::first(
        &Ulid::new().to_string(),
    ));
    store
        .write_state(&pristine, None, &mut store.observations())
        .await
        .unwrap();
    let before = fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap();
    let DeploymentCaller::AuthenticatedIdentity(bootstrap_identity) = &capability else {
        unreachable!();
    };
    let mut first_authorization = None;
    for _ in 0..2 {
        let planned = plan_config_dir_authorized(dir.path(), bootstrap_identity).await;
        assert!(planned.plan.ok, "{:?}", planned.plan.diagnostics);
        assert_eq!(planned.plan.authority, LedgerAuthority::Observed);
        assert!(!planned.plan.state_observations.lock_acquired);
        let authorization = planned.authorization.unwrap();
        assert_eq!(authorization.state_revision, 1);
        assert!(authorization.bootstrap);
        if let Some(first) = &first_authorization {
            assert_eq!(&authorization, first);
        } else {
            first_authorization = Some(authorization);
        }
        assert_eq!(
            fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap(),
            before
        );
        assert!(!dir.path().join(CLUSTER_LOCK_FILE).exists());
        assert!(!dir.path().join(CLUSTER_GRAPHS_DIR).exists());
    }

    let applied = apply_deployment(dir.path(), None, &capability, |_, _, _| {})
        .await
        .unwrap();
    let DeploymentLookup::Complete { result } = applied else {
        panic!("{applied:?}");
    };
    assert!(result.converged);
    assert_eq!(result.authority.kind, AuthorityKind::AuthenticatedIdentity);
    assert_eq!(result.authority.actor.as_deref(), Some("principal:owner"));
    unlock(dir.path().to_str().unwrap()).await;
    let before = fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap();
    let error = apply_deployment(dir.path(), None, &capability, |_, _, _| {})
        .await
        .unwrap_err();
    assert_eq!(error.code, "bootstrap_already_initialized");
    assert_eq!(
        fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap(),
        before
    );
    assert!(
        deployment_status(dir.path().to_str().unwrap(), None, &owner())
            .await
            .unwrap()
            .lock_id
            .is_none()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn graph_lifecycle_cannot_escape_cluster_root_through_symlink() {
    for deleting in [false, true] {
        let dir = crate::tests::identity_fixture();
        let root = dir.path().to_str().unwrap();
        if deleting {
            add_second_graph(dir.path());
        }
        bootstrap(dir.path()).await;
        unlock(root).await;
        let external = tempfile::tempdir().unwrap();
        fs::write(external.path().join("keep"), b"external").unwrap();
        let graph_root = if deleting {
            let root = applied_graph_path(dir.path(), "second");
            fs::remove_dir_all(&root).unwrap();
            edit_config(dir.path(), |config| {
                config["graphs"]
                    .as_mapping_mut()
                    .unwrap()
                    .remove(yaml_serde::Value::from("second"));
                config["policies"]["base"]["applies_to"] =
                    yaml_serde::from_str("[knowledge]").unwrap();
            });
            root
        } else {
            add_second_graph(dir.path());
            // A symlink at the common parent redirects every proposed incarnation.
            let parent = dir.path().join(CLUSTER_GRAPHS_DIR);
            fs::rename(&parent, dir.path().join("parked-graphs")).unwrap();
            parent
        };
        std::os::unix::fs::symlink(external.path(), &graph_root).unwrap();
        let before = fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap();
        let error = apply_deployment(dir.path(), None, &owner(), |_, _, _| {})
            .await
            .unwrap_err();
        assert_eq!(error.code, "cluster_graph_root_mismatch");
        assert_eq!(
            fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap(),
            before
        );
        assert_eq!(fs::read(external.path().join("keep")).unwrap(), b"external");
        assert!(
            deployment_status(root, None, &owner())
                .await
                .unwrap()
                .lock_id
                .is_none()
        );
    }
}

#[test]
fn remote_capture_does_not_open_server_storage() {
    let dir = crate::tests::identity_fixture();
    let config_path = dir.path().join(CLUSTER_CONFIG_FILE);
    let config = fs::read_to_string(&config_path).unwrap();
    let missing = dir.path().join("server-only-storage");
    let advertised = crate::tests::file_uri(&missing);
    fs::write(&config_path, format!("storage: {advertised}\n{config}")).unwrap();
    assert!(!missing.exists());
    let captured = capture_deployment_for_server(dir.path(), &advertised)
        .expect("remote capture must not canonicalize or open the server's filesystem");
    assert_eq!(captured.canonical_root(), advertised);
    assert!(!missing.exists());
    assert!(!dir.path().join(CLUSTER_STATE_FILE).exists());
    // Direct capture still requires a real canonical root on its own host.
    assert_eq!(
        capture_deployment(dir.path()).unwrap_err().code,
        "storage_root_invalid"
    );
    assert_eq!(
        capture_deployment_for_server(
            dir.path(),
            &crate::tests::file_uri(&dir.path().join("different-server-root")),
        )
        .unwrap_err()
        .code,
        "deployment_input_invalid"
    );

    // Declared paths never resolve against the client's current directory.
    fs::write(
        &config_path,
        format!("storage: ./server-only-storage\n{config}"),
    )
    .unwrap();
    assert_eq!(
        capture_deployment_for_server(dir.path(), &advertised)
            .unwrap_err()
            .code,
        "storage_root_invalid"
    );

    // An omitted storage declaration explicitly selects the authenticated
    // server. S3/Azure capture needs no local backend or cloud credentials.
    fs::write(&config_path, &config).unwrap();
    let captured = capture_deployment_for_server(dir.path(), &advertised).unwrap();
    assert_eq!(captured.canonical_root(), advertised);
    for root in [
        "s3://capture-only-bucket/cluster",
        "az://capture-only-container/cluster",
    ] {
        fs::write(&config_path, format!("storage: {root}/\n{config}")).unwrap();
        let captured = capture_deployment_for_server(dir.path(), root).unwrap();
        assert_eq!(captured.canonical_root(), root);
    }

    // Portable source may allow files beside itself. Only the advertised
    // destination matters, and its path still need not exist on this client.
    let remote_parent = tempfile::tempdir().unwrap();
    let remote_path = remote_parent.path().join("server-only-storage");
    let remote_root = crate::tests::file_uri(&remote_path);
    fs::write(&config_path, &config).unwrap();
    edit_config(dir.path(), |config| {
        config["graphs"]["knowledge"]["external_blobs"] = yaml_serde::from_str(&format!(
            "allow:\n  - base: {}\n    scope: embedded_only\n",
            crate::tests::file_dir_uri(dir.path())
        ))
        .unwrap();
    });
    let captured = capture_deployment_for_server(dir.path(), &remote_root).unwrap();
    assert_eq!(captured.canonical_root(), remote_root);
    assert!(!remote_path.exists());
    let colocated_root = crate::tests::file_uri(dir.path());
    assert_eq!(
        capture_deployment_for_server(dir.path(), &colocated_root)
            .unwrap_err()
            .code,
        "deployment_input_invalid"
    );

    // Direct targets choose storage independently from source. Absence is not
    // a source-directory fallback, and local assertions are source-relative.
    fs::write(&config_path, &config).unwrap();
    let selected = tempfile::tempdir().unwrap();
    let selected_root = selected.path().to_str().unwrap();
    let selected_identity = crate::tests::file_uri(selected.path());
    let direct = capture_deployment_at_root(dir.path(), selected_root).unwrap();
    assert_eq!(direct.canonical_root(), selected_identity);
    for assertion in [selected_root, selected_identity.as_str()] {
        fs::write(&config_path, format!("storage: {assertion}\n{config}")).unwrap();
        let asserted = capture_deployment_at_root(dir.path(), selected_root).unwrap();
        assert_eq!(asserted.canonical_root(), selected_identity);
        validate_bundle(&asserted, &selected_identity).unwrap();
    }
    fs::write(&config_path, &config).unwrap();
    assert!(!dir.path().join(CLUSTER_STATE_FILE).exists());
    assert!(!selected.path().join(CLUSTER_STATE_FILE).exists());
    assert_eq!(
        capture_deployment_at_root(dir.path(), missing.to_str().unwrap())
            .unwrap_err()
            .code,
        "storage_root_invalid"
    );
    fs::write(&config_path, format!("storage: .\n{config}")).unwrap();
    assert_eq!(
        capture_deployment_at_root(dir.path(), selected_root)
            .unwrap_err()
            .code,
        "deployment_input_invalid"
    );
    let colocated = capture_deployment_at_root(dir.path(), dir.path().to_str().unwrap()).unwrap();
    assert_eq!(
        colocated.canonical_root(),
        crate::tests::file_uri(dir.path())
    );
    #[cfg(unix)]
    {
        let alias = dir.path().join("selected-alias");
        std::os::unix::fs::symlink(selected.path(), &alias).unwrap();
        fs::write(&config_path, format!("storage: ./selected-alias\n{config}")).unwrap();
        let asserted = capture_deployment_at_root(dir.path(), selected_root).unwrap();
        assert_eq!(asserted.canonical_root(), selected_identity);
        validate_bundle(&asserted, &selected_identity).unwrap();
    }

    // Existing local roots produce identical frozen input across executors.
    let local_root = crate::tests::file_uri(dir.path());
    fs::write(&config_path, format!("storage: {local_root}\n{config}")).unwrap();
    let direct = capture_deployment(dir.path()).unwrap();
    let remote = capture_deployment_for_server(dir.path(), &local_root).unwrap();
    assert_eq!(
        serde_json::to_value(direct).unwrap(),
        serde_json::to_value(remote).unwrap()
    );
    #[cfg(unix)]
    {
        let alias = dir.path().join("client-storage-alias");
        std::os::unix::fs::symlink(dir.path(), &alias).unwrap();
        fs::write(
            &config_path,
            format!("storage: {}\n{config}", alias.display()),
        )
        .unwrap();
        assert_eq!(
            capture_deployment(dir.path()).unwrap().canonical_root(),
            local_root
        );
        assert_eq!(
            capture_deployment_for_server(dir.path(), &local_root)
                .unwrap_err()
                .code,
            "deployment_input_invalid"
        );
    }
}

fn edit_config(dir: &Path, edit: impl FnOnce(&mut yaml_serde::Value)) {
    let path = dir.join(CLUSTER_CONFIG_FILE);
    let mut value = yaml_serde::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
    edit(&mut value);
    fs::write(path, yaml_serde::to_string(&value).unwrap()).unwrap();
}

async fn graph_state(dir: &Path, graph: &str) -> (omnigraph::db::SchemaContractDigest, u64) {
    let db = Omnigraph::open_read_only(applied_graph_path(dir, graph).to_str().unwrap())
        .await
        .unwrap();
    let snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    (
        db.schema_contract_digest(),
        snapshot.graph_manifest_version(),
    )
}

#[tokio::test]
async fn current_policy_authorizes_policy_edits_rebinding_and_removal() {
    let dir = crate::tests::identity_fixture();
    let root = dir.path().to_str().unwrap();
    bootstrap(dir.path()).await;
    unlock(root).await;
    let original = graph_state(dir.path(), "knowledge").await;
    let graph_policy = dir.path().join("base.policy.yaml");
    let source = fs::read_to_string(&graph_policy)
        .unwrap()
        .replace("principal:reader]", "principal:reader, principal:alice]");
    fs::write(&graph_policy, &source).unwrap();
    let applied = apply_deployment(dir.path(), None, &identity("principal:owner"), |_, _, _| {})
        .await
        .unwrap();
    assert!(matches!(applied, DeploymentLookup::Complete { result } if result.converged));
    let store = ClusterStore::for_config_dir(dir.path()).unwrap();
    let (state, _) = execution::read_existing(&store).await.unwrap();
    let policies = crate::authorization::AppliedPolicies::load(&store, &state)
        .await
        .unwrap();
    policies
        .check_graph(
            "principal:alice",
            "knowledge",
            omnigraph_policy::PolicyAction::Read,
        )
        .unwrap();
    assert_eq!(graph_state(dir.path(), "knowledge").await, original);
    unlock(root).await;
    fs::write(dir.path().join("replacement.policy.yaml"), source).unwrap();
    edit_config(dir.path(), |config| {
        config["policies"]
            .as_mapping_mut()
            .unwrap()
            .remove(yaml_serde::Value::from("base"));
        config["policies"]["replacement"] =
            yaml_serde::from_str("file: ./replacement.policy.yaml\napplies_to: [knowledge]\n")
                .unwrap();
    });
    bootstrap(dir.path()).await;
    unlock(root).await;
    edit_config(dir.path(), |config| {
        config["policies"]
            .as_mapping_mut()
            .unwrap()
            .remove(yaml_serde::Value::from("replacement"));
    });
    bootstrap(dir.path()).await;
    let (state, _) = execution::read_existing(&store).await.unwrap();
    assert!(!state.applied_revision.resources.contains_key("policy.base"));
    assert!(
        !state
            .applied_revision
            .resources
            .contains_key("policy.replacement")
    );
    assert!(
        crate::authorization::AppliedPolicies::load(&store, &state)
            .await
            .unwrap()
            .graph("knowledge")
            .is_none()
    );
    assert_eq!(graph_state(dir.path(), "knowledge").await, original);
    unlock(root).await;
    // Current management policy authorizes revoking the author itself. A
    // subsequent candidate restoring access cannot authorize its own request.
    let management = dir.path().join("management.policy.yaml");
    let source = fs::read_to_string(&management).unwrap();
    fs::write(&management, source.replace("principal:owner, ", "")).unwrap();
    apply_deployment(dir.path(), None, &identity("principal:owner"), |_, _, _| {})
        .await
        .unwrap();
    unlock(root).await;
    fs::write(&management, source).unwrap();
    assert_eq!(
        apply_deployment(dir.path(), None, &identity("principal:owner"), |_, _, _| {})
            .await
            .unwrap_err()
            .code,
        "policy_denied"
    );
}

#[tokio::test]
async fn provider_crud_binding_and_blob_updates_preserve_graph_identity() {
    let dir = crate::tests::identity_fixture();
    let root = dir.path().to_str().unwrap();
    bootstrap(dir.path()).await;
    unlock(root).await;
    let original = graph_state(dir.path(), "knowledge").await;
    for model in ["mock:first", "mock:second"] {
        edit_config(dir.path(), |config| {
            config["providers"] = yaml_serde::from_str(&format!(
                "embedding:\n  selected:\n    kind: mock\n    model: {model}\n"
            ))
            .unwrap();
            config["graphs"]["knowledge"]["embedding_provider"] = "selected".into();
            config["graphs"]["knowledge"]["external_blobs"] = yaml_serde::from_str(
                "allow:\n  - base: s3://trusted-bucket/data/\n    scope: server_safe\n",
            )
            .unwrap();
        });
        bootstrap(dir.path()).await;
        unlock(root).await;
    }
    edit_config(dir.path(), |config| {
        config
            .as_mapping_mut()
            .unwrap()
            .remove(yaml_serde::Value::from("providers"));
        let graph = config["graphs"]["knowledge"].as_mapping_mut().unwrap();
        graph.remove(yaml_serde::Value::from("embedding_provider"));
        graph.remove(yaml_serde::Value::from("external_blobs"));
    });
    bootstrap(dir.path()).await;
    let store = ClusterStore::for_config_dir(dir.path()).unwrap();
    let (state, _) = execution::read_existing(&store).await.unwrap();
    assert!(
        !state
            .applied_revision
            .resources
            .keys()
            .any(|address| matches!(resource_kind(address), ResourceKind::EmbeddingProvider(_)))
    );
    assert!(
        state.applied_revision.resources["graph.knowledge"]
            .embedding_provider
            .is_none()
    );
    assert!(
        state.applied_revision.resources["graph.knowledge"]
            .external_blob_policy
            .is_none()
    );
    assert_eq!(graph_state(dir.path(), "knowledge").await, original);
}

#[tokio::test]
async fn graph_removal_deletes_exact_managed_root_and_retains_peers() {
    for initial_root in ["present", "absent", "foreign"] {
        let already_absent = initial_root == "absent";
        let dir = crate::tests::identity_fixture();
        let root = dir.path().to_str().unwrap();
        add_second_graph(dir.path());
        bootstrap(dir.path()).await;
        unlock(root).await;
        let (contract, _) = graph_state(dir.path(), "second").await;
        let peer = graph_state(dir.path(), "knowledge").await;
        let removed_root = applied_graph_path(dir.path(), "second");
        let neighboring_prefix = removed_root.with_added_extension("other");
        fs::create_dir_all(&neighboring_prefix).unwrap();
        fs::write(neighboring_prefix.join("keep"), "peer").unwrap();
        let external_blob = dir.path().join("external-blob.bin");
        fs::write(&external_blob, b"shared external bytes").unwrap();
        if already_absent {
            fs::remove_dir_all(&removed_root).unwrap();
        }
        let ledger = fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap();
        edit_config(dir.path(), |config| {
            config["graphs"]
                .as_mapping_mut()
                .unwrap()
                .remove(yaml_serde::Value::from("second"));
            config["policies"]["base"]["applies_to"] = yaml_serde::from_str("[knowledge]").unwrap();
        });
        let captured = capture_deployment(dir.path()).unwrap();
        if initial_root == "foreign" {
            fs::remove_dir_all(&removed_root).unwrap();
            Omnigraph::init(removed_root.to_str().unwrap(), crate::tests::SCHEMA)
                .await
                .unwrap();
            let foreign = graph_state(dir.path(), "second").await;
            assert_ne!(foreign.0, contract);
            assert_eq!(
                preflight_deployment(&captured, &owner())
                    .await
                    .unwrap_err()
                    .code,
                "applied_schema_drift"
            );
            assert_eq!(
                apply_deployment(dir.path(), None, &owner(), |_, _, _| {})
                    .await
                    .unwrap_err()
                    .code,
                "applied_schema_drift"
            );
            assert_eq!(
                fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap(),
                ledger
            );
            assert_eq!(graph_state(dir.path(), "second").await, foreign);
            assert_eq!(graph_state(dir.path(), "knowledge").await, peer);
            continue;
        }
        preflight_deployment(&captured, &owner()).await.unwrap();
        assert_eq!(
            fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap(),
            ledger
        );
        assert_eq!(removed_root.exists(), !already_absent);
        let result = bootstrap(dir.path()).await;
        assert!(
            matches!(&result.graphs["second"], GraphDeploymentResult::Deleted { contract: deleted } if deleted == &contract)
        );
        assert!(!removed_root.exists());
        assert_eq!(graph_state(dir.path(), "knowledge").await, peer);
        assert_eq!(fs::read(neighboring_prefix.join("keep")).unwrap(), b"peer");
        assert_eq!(fs::read(&external_blob).unwrap(), b"shared external bytes");
        let state: ClusterState =
            serde_json::from_slice(&fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap())
                .unwrap();
        assert!(
            !state
                .applied_revision
                .schema_contracts
                .unwrap()
                .contains_key("second")
        );
        assert!(state.applied_revision.resources.keys().all(|address| !matches!(resource_kind(address), ResourceKind::Graph(ref id) | ResourceKind::Schema(ref id) if id == "second")));
        assert!(
            state
                .resource_statuses
                .keys()
                .all(|address| !address.ends_with(".second"))
        );
        assert_eq!(
            read_serving_snapshot_from_storage(root)
                .await
                .unwrap()
                .graphs
                .len(),
            1
        );
        // Terminal lookup must never issue another purge, even if a new object
        // subsequently appears at the old path.
        fs::create_dir(&removed_root).unwrap();
        fs::write(removed_root.join("new-owner"), b"keep").unwrap();
        let lookup = reconcile_deployment(root, &result.id, false, &owner())
            .await
            .unwrap();
        assert!(matches!(lookup, DeploymentLookup::Complete { .. }));
        assert_eq!(fs::read(removed_root.join("new-owner")).unwrap(), b"keep");
    }
}

#[tokio::test]
async fn redeclared_graph_is_isolated_from_delayed_old_storage_requests() {
    async fn root(dir: &Path) -> PathBuf {
        read_serving_snapshot_from_storage(dir.to_str().unwrap())
            .await
            .unwrap()
            .graphs
            .into_iter()
            .find(|graph| graph.graph_id == "second")
            .unwrap()
            .root
    }
    async fn load(root: &Path, name: &str) -> omnigraph::db::Snapshot {
        let db = omnigraph::Session::from_defaults(
            Arc::new(Omnigraph::open(root.to_str().unwrap()).await.unwrap()),
            omnigraph::settings::SessionSettings::default(),
        );
        let row = serde_json::json!({"type":"Person","data":{"name":name}});
        db.load_jsonl(&row.to_string(), omnigraph::loader::LoadMode::Replace)
            .await
            .unwrap();
        db.snapshot_of("main").await.unwrap()
    }
    fn manifest_key(root: &Path, version: u64) -> PathBuf {
        root.join("__manifest/_versions")
            .join(format!("{:020}.manifest", u64::MAX - version))
    }

    let dir = crate::tests::identity_fixture();
    add_second_graph(dir.path());
    let config = fs::read(dir.path().join(CLUSTER_CONFIG_FILE)).unwrap();
    bootstrap(dir.path()).await;
    let old = root(dir.path()).await;
    let first = load(&old, "retired").await;
    let data_dir = old
        .join(&first.dataset("node:Person").unwrap().dataset_path)
        .join("data");
    let data_key = fs::read_dir(data_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "lance"))
        .unwrap();
    let data = fs::read(&data_key).unwrap();
    let delete_key = manifest_key(&old, first.graph_manifest_version());
    assert!(delete_key.is_file());
    let second = load(&old, "retired-again").await;
    let put_key = manifest_key(&old, second.graph_manifest_version());
    let manifest = fs::read(&put_key).unwrap();

    // Freeze the backend requests with the exact keys and bytes the old graph used.
    // Deliver them after the same logical graph name has a writable successor.
    let delayed_requests = || {
        fs::create_dir_all(data_key.parent().unwrap()).unwrap();
        fs::write(&data_key, &data).unwrap();
        fs::create_dir_all(put_key.parent().unwrap()).unwrap();
        use std::io::Write;
        fs::File::create_new(&put_key)
            .unwrap()
            .write_all(&manifest)
            .unwrap();
        match fs::remove_file(&delete_key) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => panic!("delayed delete failed: {error}"),
        }
    };
    edit_config(dir.path(), |config| {
        config["graphs"]
            .as_mapping_mut()
            .unwrap()
            .remove(yaml_serde::Value::from("second"));
        config["policies"]["base"]["applies_to"] = yaml_serde::from_str("[knowledge]").unwrap();
    });
    let deletion = bootstrap(dir.path()).await;
    assert!(!old.exists());
    fs::write(dir.path().join(CLUSTER_CONFIG_FILE), config).unwrap();
    bootstrap(dir.path()).await;
    let active = root(dir.path()).await;
    let before = load(&active, "successor").await;
    let active_head = manifest_key(&active, before.graph_manifest_version());
    let active_files = file_bytes(&active);
    delayed_requests();
    assert!(
        active_head.is_file(),
        "the old DELETE removed the successor's head"
    );
    assert!(
        file_bytes(&active) == active_files,
        "delayed storage requests changed successor files"
    );
    assert_ne!(old, active);
    assert!(!active.join(data_key.strip_prefix(&old).unwrap()).exists());
    assert!(!active.join(put_key.strip_prefix(&old).unwrap()).exists());

    // Looking up the completed deletion may see the old prefix reappear. Its
    // receipt still names the completed deletion and cannot purge the successor.
    assert!(matches!(
        reconcile_deployment(dir.path().to_str().unwrap(), &deletion.id, false, &owner())
            .await
            .unwrap(),
        DeploymentLookup::Complete { .. }
    ));
    assert!(
        file_bytes(&active) == active_files,
        "a lookup of the old delete changed successor files"
    );
    let reopened = Omnigraph::open_read_only(active.to_str().unwrap())
        .await
        .unwrap();
    let after = reopened.snapshot_of("main").await.unwrap();
    assert_eq!(after.graph_head(None), before.graph_head(None));
    assert_eq!(
        after.graph_manifest_version(),
        before.graph_manifest_version()
    );
    let row: serde_json::Value =
        serde_json::from_str(reopened.export_jsonl("main", &[]).await.unwrap().trim()).unwrap();
    assert_eq!(row["data"]["name"], "successor");
    let next = load(&active, "next").await;
    assert_eq!(
        next.graph_manifest_version(),
        before.graph_manifest_version() + 1
    );
    let reopened = Omnigraph::open_read_only(active.to_str().unwrap())
        .await
        .unwrap();
    let names: BTreeSet<String> = reopened
        .export_jsonl("main", &[])
        .await
        .unwrap()
        .lines()
        .map(|line| {
            serde_json::from_str::<serde_json::Value>(line).unwrap()["data"]["name"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(
        names,
        BTreeSet::from(["successor".to_owned(), "next".to_owned()])
    );
}

#[tokio::test]
async fn missing_managed_graph_refuses_without_recreating_storage() {
    let dir = crate::tests::identity_fixture();
    let root = dir.path().to_str().unwrap();
    bootstrap(dir.path()).await;
    unlock(root).await;
    let ledger = fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap();
    let graph = applied_graph_path(dir.path(), "knowledge");
    let graph_files = file_bytes(&graph);
    // A matching graph directory and a complete schema contract cannot supply
    // a missing physical binding. Neither preflight nor serving may infer one.
    let mut corrupt: serde_json::Value = serde_json::from_slice(&ledger).unwrap();
    corrupt["applied_revision"]["graph_roots"]
        .as_object_mut()
        .unwrap()
        .remove("knowledge")
        .unwrap();
    let corrupt = serde_json::to_vec(&corrupt).unwrap();
    fs::write(dir.path().join(CLUSTER_STATE_FILE), &corrupt).unwrap();
    let captured = capture_deployment(dir.path()).unwrap();
    assert_eq!(
        preflight_deployment(&captured, &owner())
            .await
            .unwrap_err()
            .code,
        "invalid_state"
    );
    assert_eq!(
        apply_deployment(dir.path(), None, &owner(), |_, _, _| panic!(
            "invalid ledger accepted"
        ))
        .await
        .unwrap_err()
        .code,
        "invalid_state"
    );
    assert!(
        read_serving_snapshot_from_storage(root)
            .await
            .unwrap_err()
            .iter()
            .any(|error| error.code == "invalid_state")
    );
    assert_eq!(
        fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap(),
        corrupt
    );
    assert!(!dir.path().join(CLUSTER_LOCK_FILE).exists());
    assert!(
        file_bytes(&graph) == graph_files,
        "missing ledger binding changed graph files"
    );
    fs::write(dir.path().join(CLUSTER_STATE_FILE), &ledger).unwrap();
    fs::remove_dir_all(&graph).unwrap();
    fs::write(
        dir.path().join("people.pg"),
        format!("{}\nnode Extra {{ value: String }}\n", crate::tests::SCHEMA),
    )
    .unwrap();
    let captured = capture_deployment(dir.path()).unwrap();
    assert_eq!(
        preflight_deployment(&captured, &owner())
            .await
            .unwrap_err()
            .code,
        "graph_unavailable"
    );
    assert_eq!(
        apply_deployment(dir.path(), None, &owner(), |_, _, _| {})
            .await
            .unwrap_err()
            .code,
        "graph_unavailable"
    );
    assert_eq!(
        fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap(),
        ledger
    );
    assert!(!applied_graph_path(dir.path(), "knowledge").exists());
    assert!(!dir.path().join(CLUSTER_LOCK_FILE).exists());
}

#[tokio::test]
async fn unrelated_unavailable_graph_does_not_block_affected_graph_preflight_or_apply() {
    let dir = crate::tests::identity_fixture();
    let root = dir.path().to_str().unwrap();
    add_second_graph(dir.path());
    bootstrap(dir.path()).await;
    unlock(root).await;
    fs::remove_dir_all(applied_graph_path(dir.path(), "second")).unwrap();
    let query_path = dir.path().join("people.gq");
    let source = fs::read_to_string(&query_path).unwrap();
    fs::write(
        query_path,
        source.replace("return { $p.name, $p.age }", "return { $p.name }"),
    )
    .unwrap();
    let captured = capture_deployment(dir.path()).unwrap();
    preflight_deployment(&captured, &owner()).await.unwrap();
    let result = bootstrap(dir.path()).await;
    assert_eq!(result.graphs.keys().collect::<Vec<_>>(), vec!["knowledge"]);
    assert!(!applied_graph_path(dir.path(), "second").exists());
}

#[tokio::test]
async fn corrupt_catalog_payloads_refuse_without_repair_or_candidate_authority() {
    let dir = crate::tests::identity_fixture();
    let root = dir.path().to_str().unwrap();
    bootstrap(dir.path()).await;
    unlock(root).await;
    let original = graph_state(dir.path(), "knowledge").await;
    let ledger = fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap();
    let store = ClusterStore::for_config_dir(dir.path()).unwrap();
    let (state, _) = execution::read_existing(&store).await.unwrap();
    let address = "policy.management";
    let digest = &state.applied_revision.resources[address].digest;
    let relative = ClusterStore::payload_relative(&resource_kind(address), digest).unwrap();
    let payload = dir.path().join(relative);
    let trusted = fs::read(&payload).unwrap();
    fs::write(&payload, [0xff, 0xfe]).unwrap();
    for caller in [owner(), identity("principal:owner")] {
        // Authorization reads the applied policy before any effect. Bytes that
        // are not text fail on every read, and the refusal says so (#1356).
        let refused = apply_deployment(dir.path(), None, &caller, |_, _, _| {})
            .await
            .unwrap_err();
        assert_eq!(refused.code, "catalog_payload_missing", "{refused:?}");
        assert_eq!(
            refused.storage_failure,
            Some(omnigraph_storage::StorageFailureKind::Permanent),
            "{refused:?}"
        );
        assert_eq!(fs::read(&payload).unwrap(), [0xff, 0xfe]);
        assert_eq!(
            fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap(),
            ledger
        );
        assert!(!dir.path().join(CLUSTER_LOCK_FILE).exists());
    }
    // Restore authoritative bytes in the test fixture, then corrupt an applied
    // query. Even replacing/deleting that query is not an implicit repair path.
    fs::write(&payload, trusted).unwrap();
    let address = "query.knowledge.find_person";
    let digest = &state.applied_revision.resources[address].digest;
    let relative = ClusterStore::payload_relative(&resource_kind(address), digest).unwrap();
    let payload = dir.path().join(relative);
    // The deployment's own payload check reads every affected query before
    // any effect; a read that fails on every attempt keeps its class (#1356).
    fs::write(&payload, [0xff, 0xfe]).unwrap();
    fs::write(
        dir.path().join("people.gq"),
        fs::read_to_string(dir.path().join("people.gq")).unwrap() + "\n",
    )
    .unwrap();
    let refused = apply_deployment(dir.path(), None, &owner(), |_, _, _| {})
        .await
        .unwrap_err();
    assert_eq!(refused.code, "resource_payload_read_error", "{refused:?}");
    assert_eq!(
        refused.storage_failure,
        Some(omnigraph_storage::StorageFailureKind::Permanent),
        "{refused:?}"
    );
    assert_eq!(
        fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap(),
        ledger
    );
    assert!(!dir.path().join(CLUSTER_LOCK_FILE).exists());
    fs::write(&payload, "corrupt").unwrap();
    let query_path = dir.path().join("people.gq");
    let source = fs::read_to_string(&query_path).unwrap();
    fs::write(
        &query_path,
        source.replace("return { $p.name, $p.age }", "return { $p.name }"),
    )
    .unwrap();
    for remove in [false, true] {
        if remove {
            edit_config(dir.path(), |config| {
                config["graphs"]["knowledge"]
                    .as_mapping_mut()
                    .unwrap()
                    .remove(yaml_serde::Value::from("queries"));
            });
        }
        let captured = capture_deployment(dir.path()).unwrap();
        assert_eq!(
            preflight_deployment(&captured, &owner())
                .await
                .unwrap_err()
                .code,
            "catalog_payload_invalid"
        );
        assert_eq!(
            apply_deployment(dir.path(), None, &owner(), |_, _, _| {})
                .await
                .unwrap_err()
                .code,
            "catalog_payload_invalid"
        );
        assert_eq!(fs::read(&payload).unwrap(), b"corrupt");
        assert_eq!(
            fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap(),
            ledger
        );
        assert!(!dir.path().join(CLUSTER_LOCK_FILE).exists());
    }
    assert_eq!(graph_state(dir.path(), "knowledge").await, original);
}

#[tokio::test]
async fn configuration_management_does_not_require_unrelated_graph_data_read() {
    let dir = crate::tests::identity_fixture();
    let root = dir.path().to_str().unwrap();
    add_second_graph(dir.path());
    fs::write(
        dir.path().join("closed.policy.yaml"),
        "version: 1\nrules: []\n",
    )
    .unwrap();
    edit_config(dir.path(), |config| {
        config["policies"]["base"]["applies_to"] = yaml_serde::from_str("[knowledge]").unwrap();
        config["policies"]["closed"] =
            yaml_serde::from_str("file: ./closed.policy.yaml\napplies_to: [second]\n").unwrap();
    });
    bootstrap(dir.path()).await;
    unlock(root).await;
    let store = ClusterStore::for_config_dir(dir.path()).unwrap();
    let (state, _) = execution::read_existing(&store).await.unwrap();
    assert!(
        crate::authorization::AppliedPolicies::load(&store, &state)
            .await
            .unwrap()
            .check_graph(
                "principal:owner",
                "second",
                omnigraph_policy::PolicyAction::Read
            )
            .is_err()
    );
    let actor = identity("principal:owner");
    deployment_status(root, None, &actor).await.unwrap();
    let path = dir.path().join("base.policy.yaml");
    let source = fs::read_to_string(&path)
        .unwrap()
        .replace("principal:reader]", "principal:reader, principal:alice]");
    fs::write(path, source).unwrap();
    let result = apply_deployment(dir.path(), None, &actor, |_, _, _| {})
        .await
        .unwrap();
    let DeploymentLookup::Complete { result } = result else {
        panic!("missing result")
    };
    assert!(result.converged);
    assert_eq!(
        result.graphs.keys().map(String::as_str).collect::<Vec<_>>(),
        ["knowledge"]
    );
    deployment_status(root, Some(&result.id), &actor)
        .await
        .unwrap();
    let (state, _) = execution::read_existing(&store).await.unwrap();
    assert!(
        crate::authorization::AppliedPolicies::load(&store, &state)
            .await
            .unwrap()
            .check_graph(
                "principal:owner",
                "second",
                omnigraph_policy::PolicyAction::Read
            )
            .is_err()
    );
}

#[tokio::test]
async fn catalogue_policy_deploys_without_a_managed_graph_and_survives_projection() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap();
    let config = dir.path().join(CLUSTER_CONFIG_FILE);
    let policy = dir.path().join("catalogue.policy.yaml");
    fs::write(
        &config,
        "version: 1\npolicies:\n  catalogue:\n    file: ./catalogue.policy.yaml\n    applies_to: [graph.og_catalog]\n",
    )
    .unwrap();
    fs::write(&policy, "version: 1\nrules: []\n").unwrap();
    let captured = capture_deployment(dir.path()).unwrap();
    assert!(captured.graph_ids().is_empty());
    let first = bootstrap(dir.path()).await;
    assert!(first.graphs.is_empty());
    assert!(!dir.path().join(CLUSTER_GRAPHS_DIR).exists());

    for snapshot in [
        read_serving_snapshot_from_storage(root).await.unwrap(),
        read_deployment_serving_snapshot(root, &[]).await.unwrap(),
        read_deployment_serving_snapshot(root, &["unrelated".into()])
            .await
            .unwrap(),
    ] {
        assert!(snapshot.graphs.is_empty());
        assert!(snapshot.applied_graphs.is_empty());
        assert_eq!(snapshot.policies.len(), 1);
        assert_eq!(snapshot.policies[0].applies_to, ["graph.og_catalog"]);
    }
    unlock(root).await;
    fs::write(&policy, "version: 1\nrules: []\n# updated\n").unwrap();
    let second = bootstrap(dir.path()).await;
    assert!(second.graphs.is_empty());
    let snapshot = read_serving_snapshot_from_storage(root).await.unwrap();
    assert_eq!(
        snapshot.policies[0].source,
        fs::read_to_string(&policy).unwrap()
    );
    unlock(root).await;

    fs::write(&config, "version: 1\n").unwrap();
    let removed = bootstrap(dir.path()).await;
    assert!(removed.graphs.is_empty());
    assert!(
        read_serving_snapshot_from_storage(root)
            .await
            .unwrap()
            .policies
            .is_empty()
    );
    unlock(root).await;

    fs::write(dir.path().join("people.pg"), crate::tests::SCHEMA).unwrap();
    fs::write(
        &config,
        "version: 1\ngraphs:\n  og_reserved:\n    schema: ./people.pg\n",
    )
    .unwrap();
    // The system prefix contains an underscore, so the server's graph id
    // rule refuses it when the configuration is validated (issue 1490).
    let error = apply_deployment(dir.path(), None, &owner(), |_, _, _| {})
        .await
        .unwrap_err();
    assert_eq!(error.code, "invalid_resource_id");
    assert!(error.message.contains("og_reserved"), "{error:?}");
    assert!(!dir.path().join(CLUSTER_GRAPHS_DIR).exists());

    // With no graph, a ledger differs from the v4 one only in its version: v4
    // recorded the location of each root under the field that now holds a
    // name. The version is what lets this release refuse that root before it
    // writes the first name there, which the v4 build could not read.
    let state = dir.path().join(CLUSTER_STATE_FILE);
    let mut ledger: serde_json::Value = serde_json::from_slice(&fs::read(&state).unwrap()).unwrap();
    assert!(ledger["applied_revision"].get("graph_roots").is_none());
    ledger["version"] = 4.into();
    let earlier = serde_json::to_vec(&ledger).unwrap();
    fs::write(&state, &earlier).unwrap();
    fs::write(
        &config,
        "version: 1\ngraphs:\n  knowledge:\n    schema: ./people.pg\n",
    )
    .unwrap();
    let error = apply_deployment(dir.path(), None, &owner(), |_, _, _| {})
        .await
        .unwrap_err();
    assert_eq!(error.code, "unsupported_state_version");
    assert!(
        error.message.contains("cluster.ledger version 4"),
        "{error:?}"
    );
    assert_eq!(fs::read(&state).unwrap(), earlier);
    assert!(!dir.path().join(CLUSTER_GRAPHS_DIR).exists());
    assert!(!dir.path().join(CLUSTER_LOCK_FILE).exists());
}

//! Exercise the policy-only bootstrap through the controlled, in-memory S3
//! adapter. Capture the transient acceptance before the terminal ledger write.

use super::super::tests::owner;
use super::*;
use omnigraph_formats::cluster::{deployment_bundle, plan_authorization};

#[path = "../../../omnigraph-formats/tests/specimen/mod.rs"]
mod specimen;
use specimen::{Description, specimen};

const WRITER: &str = "a2988bcf7c3ec488bfcbd38c5619ae2d7dbdcdef";

fn original(id: &str, version: u32, bytes: &[u8], expected: &str, varying: &str) -> Vec<u8> {
    specimen(
        id,
        version,
        "body.json",
        bytes,
        Description {
            writer: WRITER,
            input: "management policy for principal:owner, fresh s3://bootstrap-tests/root",
            expected,
            varying,
        },
    )
}

#[tokio::test]
async fn bootstrap_plan_authorization_matches_the_original() {
    let (dir, bundle, store, _) = fixture();
    let desired = load_desired(dir.path()).desired.unwrap();
    let identity =
        IdentityAuthorization::bootstrap_config_dir("principal:owner", dir.path()).unwrap();
    let snapshot = store
        .read_state_for(&mut store.observations(), gate::PLAN)
        .await
        .unwrap();
    let changes = crate::diff::diff_state_resources(&BTreeMap::new(), &bundle.resources);
    let (plan, _) = authorization::authorize_candidate(
        &store, &desired, &bundle, &snapshot, &changes, &identity,
    )
    .await
    .unwrap();
    let bytes = serde_json::to_vec(&plan).unwrap();
    let saved = original(
        plan_authorization::FORMAT.id,
        plan_authorization::V1.into(),
        &bytes,
        "Authorize the initial policy on a pristine root",
        "none",
    );
    assert_eq!(saved, bytes);
    let authorization: PlanAuthorization = serde_json::from_slice(&saved).unwrap();
    assert!(authorization.bootstrap);
    authorization::compare_authorization(&authorization, &plan).unwrap();
}

/// Take the exact nested writer bytes, without round-tripping through a map.
fn authorization_bytes(ledger: &str) -> &str {
    let (_, tail) = ledger.split_once("\"authorization\":").unwrap();
    let mut stream = serde_json::Deserializer::from_str(tail).into_iter::<serde::de::IgnoredAny>();
    stream.next().unwrap().unwrap();
    &tail[..stream.byte_offset()]
}

async fn check_acceptance(ledger: &str, receipt: &BootstrapServingReceipt) {
    let current = authorization_bytes(ledger);
    let saved = original(
        deployment_authorization::FORMAT.id,
        deployment_authorization::V2,
        current.as_bytes(),
        "Accept the first deployment by its storage owner",
        "ledger_id, base.capture_cas",
    );
    let saved = std::str::from_utf8(&saved).unwrap();
    let original: DeploymentAuthorization = serde_json::from_str(saved).unwrap();
    let actual: DeploymentAuthorization = serde_json::from_str(current).unwrap();
    assert_eq!(actual.ledger_id, receipt.ledger_id);
    assert_eq!(actual.input_digest, receipt.input_digest);
    let normalized = current
        .replacen(&actual.ledger_id, &original.ledger_id, 1)
        .replacen(&actual.base.capture_cas, &original.base.capture_cas, 1);
    assert_eq!(normalized, saved);

    // Read the original child through the real parent probe and ledger
    // validator. Match the parent ledger and deployment IDs to that child.
    let (_dir, _bundle, store, adapter) = super::super::tests::fixture();
    let restored = ledger
        .replacen(current, saved, 1)
        .replace(&actual.ledger_id, &original.ledger_id);
    assert!(
        adapter
            .write_text_if_absent(&format!("{ROOT}/{CLUSTER_STATE_FILE}"), &restored)
            .await
            .unwrap()
    );
    let state = store
        .read_state_for(&mut store.observations(), gate::INSPECT)
        .await
        .unwrap()
        .state
        .unwrap();
    let accepted = state.outstanding.unwrap();
    assert_eq!(accepted.authorization.ledger_id, original.ledger_id);
    assert_eq!(accepted.authorization.input_digest, receipt.input_digest);
}

#[tokio::test]
async fn bootstrap_bundle_acceptance_and_handoff_match_their_writers() {
    let (_dir, bundle, store, adapter) = fixture();
    let caller = owner();
    let receipt = bootstrap_in_store(&store, &bundle, &caller).await.unwrap();
    let path = format!(
        "{CLUSTER_RESOURCES_DIR}/deployment/{}.json",
        receipt.input_digest
    );
    let stored = adapter.read(&path).await;
    let saved = original(
        deployment_bundle::FORMAT.id,
        deployment_bundle::V2,
        stored.as_bytes(),
        "Captured immutable policy bundle and config semantics",
        "none",
    );
    assert_eq!(saved, stored.as_bytes());
    let captured: CapturedDeployment = serde_json::from_slice(&saved).unwrap();
    validate_bootstrap_bundle(&captured, &caller).unwrap();
    let recovered = store
        .read_deployment_bundle(&receipt.input_digest)
        .await
        .unwrap();
    assert_eq!(
        captured.input_digest().unwrap(),
        recovered.input_digest().unwrap()
    );

    let writes = adapter.writes.lock().unwrap().clone();
    let accepted = writes
        .iter()
        .find(|write| {
            Controlled::point(&write.uri, &write.payload, write.expected_version.is_some())
                == Some(Point::StateAccepted)
        })
        .unwrap();
    check_acceptance(&accepted.payload, &receipt).await;

    let bytes = serde_json::to_vec(&receipt).unwrap();
    let saved = original(
        bootstrap_receipt::FORMAT.id,
        bootstrap_receipt::V1,
        &bytes,
        "Exact handoff of the retained bootstrap lock at revision 3",
        "bootstrap_lock_id, bootstrap_lock_version, ledger_id, deployment_id, state_cas",
    );
    let issued: BootstrapServingReceipt = serde_json::from_slice(&saved).unwrap();
    issued.validate().unwrap();
    let normalized = BootstrapServingReceipt {
        bootstrap_lock_id: issued.bootstrap_lock_id,
        bootstrap_lock_version: issued.bootstrap_lock_version,
        ledger_id: issued.ledger_id,
        deployment_id: issued.deployment_id,
        state_cas: issued.state_cas,
        ..receipt.clone()
    };
    assert_eq!(serde_json::to_vec(&normalized).unwrap(), saved);
    let current = serde_json::from_slice(&bytes).unwrap();
    let (_, _, admission) = claim_in_store(&store, &current).await.unwrap().into_parts();
    admission.unwrap().release_after_settlement().await.unwrap();
    adapter.assert_no_forbidden_calls().await;
}

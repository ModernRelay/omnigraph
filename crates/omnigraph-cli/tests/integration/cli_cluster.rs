//! Direct, served, and explicitly selected managed cluster command workflows.

use omnigraph_cluster::test_support::applied_graph_path;
use serde_json::Value;
use std::fs;

use tempfile::tempdir;

use crate::support::managed_http::{IntentApiFixture, IntentReply, IntentRequest};
use crate::support::*;

fn managed_fixture_command(
    root: &std::path::Path,
    origin: &str,
    target: &str,
) -> assert_cmd::Command {
    if !managed_home(root).join("config.yaml").exists() {
        write_managed_target(root, origin);
    }
    managed_command(root, origin, target)
}

fn lifecycle_record(root: &std::path::Path, origin: &str, name: &str) -> std::path::PathBuf {
    use sha2::{Digest, Sha256};
    let identity = serde_json::to_vec(&(origin, "account-one")).unwrap();
    managed_home(root)
        .join("lifecycle")
        .join(format!("{:x}", Sha256::digest(identity)))
        .join(name)
}

const MANAGED_REVISION: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

fn managed_preview(state: &str) -> Value {
    let mut body = serde_json::json!({"data":{"preview_id":"saved-plan","state":state,"revision":MANAGED_REVISION,"first_attempt_deadline":"2026-10-30T00:44:57Z","failure_code":null,"input_digest":"exact-input","generation":{"state_revision":3}},"meta":{"cluster_id":"managed-test","incarnation":"inc-one","provenance":"service_db"}});
    if state == "ready" {
        body["data"]["native_plan"] = serde_json::json!({"ok":true,"changes":[]});
    }
    body
}

fn managed_delivery(delivery: &str) -> Value {
    serde_json::json!({"data":{"deployment_id":"delivery-one","native_deployment_id":"ledger:1:nonce","preview_id":"saved-plan","delivery":delivery,"archive":"pending","native_result_status":null,"attempted_at":null,"observation":{"state":"not_observed"}},"meta":{"cluster_id":"managed-test","incarnation":"inc-one","provenance":"service_db"}})
}

fn managed_complete(converged: bool, active: bool, archive: &str) -> Value {
    let mut body = managed_delivery("dispatched");
    body["data"]["archive"] = serde_json::json!(archive);
    body["data"]["native_result_status"] = serde_json::json!("complete");
    body["data"]["observation"] = serde_json::json!({"state":"observed","historical":false,"native":{"deployment":{"status":"complete","result":{"id":"ledger:1:nonce","converged":converged,"graphs":{}}},"active":active,"in_progress":false}});
    body
}

fn assert_control_request(
    request: &IntentRequest,
    method: &str,
    path: &str,
    body: serde_json::Value,
    key: Option<&str>,
) {
    assert_eq!(request.method, method);
    assert_eq!(request.path, path);
    assert_eq!(request.body, body);
    assert_eq!(
        request.headers.get("authorization").map(String::as_str),
        Some("Bearer og_fixture_control")
    );
    assert_eq!(
        request.headers.get("idempotency-key").map(String::as_str),
        key
    );
}

fn assert_no_core_effects(root: &std::path::Path) {
    assert!(
        !root.join("__cluster").exists(),
        "managed failure opened Core state"
    );
    assert!(
        !root.join("graphs").exists(),
        "managed failure created graph storage"
    );
}

fn lifecycle_envelope(kind: &str, state: &str, phase: &str) -> serde_json::Value {
    serde_json::json!({"data":{"cluster_id":"managed-test","incarnation":"inc-one","operation_id":"operation-one","kind":kind,"state":state,"canonical_root":"s3://tenant/clusters/managed-test-inc-one","lifecycle":{"phase":phase,"purgeAfter":"2026-09-07T12:00:00Z"}},"meta":{"cluster_id":"managed-test","incarnation":"inc-one","provenance":"service_db","assurance":"verified_workload"}})
}

fn lifecycle_session(principal: &str, account: &str) -> serde_json::Value {
    serde_json::json!({"data":{"principal_id":principal,"account_id":account},"meta":{"provenance":"service_db","assurance":"verified_workload"}})
}

fn lifecycle_fixture(replies: Vec<IntentReply>) -> IntentApiFixture {
    IntentApiFixture::with_session(replies, lifecycle_session("principal-one", "account-one"))
}

/// `--as` on a served cluster command asserts the actor; the server refuses
/// another one before any effect, so the command exits 4 having sent nothing
/// that could change the cluster, with and without `--json`.
#[test]
fn as_on_a_served_cluster_command_exits_4_on_another_actor() {
    let refusal = serde_json::json!({
        "error": "the credential resolves to actor 'act-real', not the expected 'act-nope'",
        "code": "actor_mismatch"
    });
    let root = tempdir().unwrap();
    write_cluster_config_fixture(root.path());
    for command in ["plan", "apply"] {
        for json in [true, false] {
            let api = IntentApiFixture::graph(vec![IntentReply::json(412, refusal.clone())]);
            let mut cmd = cli();
            cmd.args(["cluster", command, "--target"])
                .fixture_target(&api.origin)
                .args(["--as", "act-nope", "--config"])
                .arg(root.path());
            if json {
                cmd.arg("--json");
            }
            let output = cmd.output().unwrap();
            assert_eq!(
                output.status.code(),
                Some(4),
                "{command} json={json}: {output:?}"
            );
            if json {
                assert_eq!(parse_stdout_json(&output)["code"], "actor_mismatch");
            } else {
                assert!(
                    String::from_utf8_lossy(&output.stderr).contains("act-nope"),
                    "{command}: {output:?}"
                );
            }
            let requests = api.workflow_requests();
            assert_eq!(requests.len(), 1, "{command}: {requests:?}");
            assert_eq!(requests[0].method, "GET", "{command}: {requests:?}");
            assert_eq!(
                requests[0].headers["omnigraph-if-actor"], "act-nope",
                "{command}: {requests:?}"
            );
            api.assert_complete();
        }
    }
}

#[test]
fn core_remote_status_uses_only_the_selected_target_credential() {
    let ca = tls_gateway::ca_path().display();
    let status = serde_json::json!({"status":{"canonical_root":"file:///server-only-storage","ledger_id":"01ARZ3NDEKTSV4RRFFQ69G5FAV","state_revision":1,"result_revision":0,"next_sequence":1,"lock_id":"server-owner","outstanding_id":null,"lookup":null},"active":false,"in_progress":false});
    for mode in ["named", "named_anonymous"] {
        let api = IntentApiFixture::graph(vec![IntentReply::json(200, status.clone())]);
        let operator = KeyedServer::new(&api.origin);
        let mut command = cli();
        command.envs(operator.env("keyed-status-token"));
        if mode == "named_anonymous" {
            command.env("OMNIGRAPH_HOME", tls_gateway::anonymous_home(&api.origin));
        }
        let output = output_success(
            command
                .env("OMNIGRAPH_BEARER_TOKEN", "must-not-leak")
                .args(["cluster", "status", "--target", KEYED_SERVER_NAME, "--json"]),
        );
        assert_eq!(parse_stdout_json(&output), status);
        let requests = api.workflow_requests();
        assert_eq!(requests.len(), 1, "{requests:?}");
        assert_eq!(requests[0].method, "GET");
        assert_eq!(requests[0].path, "/cluster/deployments");
        assert_eq!(
            requests[0].headers.get("authorization").map(String::as_str),
            (mode != "named_anonymous").then_some("Bearer keyed-status-token")
        );
        assert_no_core_effects(operator.home());
        api.assert_complete();
    }
    // Inline served selectors no longer inherit registered credentials and
    // cannot dispatch anonymously either. Keep these refusals separate from
    // the named-target credential assertions above.
    for registered in [false, true] {
        let api = IntentApiFixture::graph(vec![]);
        let operator = KeyedServer::new(&api.origin);
        let mut command = cli();
        if registered {
            command.envs(operator.env("must-not-leak"));
        }
        let refused =
            output_failure(command.args(["cluster", "status", "--target", &api.origin, "--json"]));
        assert!(
            String::from_utf8_lossy(&refused.stderr)
                .contains("inline access supports local storage only"),
            "{refused:?}"
        );
        assert!(api.requests().is_empty());
        assert_no_core_effects(operator.home());
        api.assert_complete();
    }
    // A complete request path may cross a more-specific credential boundary
    // even though the selected server root belongs to the keyed owner.
    for suffix in ["cluster", "cluster/deployments"] {
        let api = IntentApiFixture::graph(vec![]);
        let operator = KeyedServer::new(&api.origin);
        let config_path = operator.home().join("config.yaml");
        let config = fs::read_to_string(&config_path).unwrap();
        fs::write(
            &config_path,
            format!(
                "{config}  nested:\n    kind: server\n    transport:\n      tls:\n        ca: {{mode: replace, file: '{ca}'}}\n    endpoint: '{}/{}'\n    auth:\n      provider: anonymous\n",
                api.origin, suffix
            ),
        )
        .unwrap();
        let output = output_failure(cli().envs(operator.env("must-not-cross-boundary")).args([
            "cluster",
            "status",
            "--target",
            KEYED_SERVER_NAME,
            "--json",
        ]));
        assert_eq!(
            parse_stdout_json(&output)["code"],
            "credential_scope_mismatch"
        );
        assert!(
            api.requests().is_empty(),
            "no discovery or credential may be sent"
        );
        api.assert_complete();
    }
}

#[test]
fn core_remote_retired_selectors_refuse_before_operator_or_backend_access() {
    let home = tempdir().unwrap();
    fs::write(home.path().join("config.yaml"), "targets: [\n").unwrap();
    let api = IntentApiFixture::graph(vec![]);
    for selector in ["--server", "--store", "--cluster", "--profile"] {
        let output = output_failure(cli().env("OMNIGRAPH_HOME", home.path()).args([
            "cluster",
            "status",
            selector,
            &api.origin,
            "--json",
        ]));
        let (exit, diagnostic) = if selector == "--profile" {
            (1, "cluster does not accept --profile")
        } else {
            (64, "unexpected argument")
        };
        assert_eq!(output.status.code(), Some(exit), "{output:?}");
        assert!(output.stdout.is_empty(), "{output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(diagnostic),
            "{output:?}"
        );
    }
    assert!(api.requests().is_empty());
    assert_no_core_effects(home.path());
    api.assert_complete();
}

/// The source directory belongs to the caller; the file storage root belongs
/// to the server. An absent client-side mount must not prevent HTTP submission.
#[test]
#[ignore = "nightly: six live-apply modes on the real 500 ms poll interval and a 1 s --timeout"]
fn core_live_apply_captures_server_file_root_without_local_storage_access() {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    let remote_path = temp
        .path()
        .canonicalize()
        .unwrap()
        .join("server-only-storage");
    let remote_root = format!("file://{}", remote_path.display());
    let config = temp.path().join("cluster.yaml");
    let source = fs::read_to_string(&config).unwrap();
    fs::write(&config, format!("storage: {remote_root}\n{source}")).unwrap();
    let id = "01ARZ3NDEKTSV4RRFFQ69G5FAV:1:01ARZ3NDEKTSV4RRFFQ69G5FAW";
    let status = serde_json::json!({
        "status": {"canonical_root":remote_root, "ledger_id":"01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "state_revision":1, "result_revision":0, "next_sequence":1,
            "lock_id":"server-owner", "outstanding_id":null, "lookup":null},
        "active":false, "in_progress":false
    });
    let schema = fs::read_to_string(temp.path().join("people.pg")).unwrap();
    for declared_storage in [Some(remote_root.as_str()), None] {
        let captured_config = match declared_storage {
            Some(root) => format!("storage: {root}\n{source}"),
            None => source.clone(),
        };
        fs::write(&config, &captured_config).unwrap();
        let api = IntentApiFixture::graph(vec![
            IntentReply::json(200, status.clone()),
            // This fixture owns only the client boundary. A typed response proves
            // POST reached it; actual activation remains the process E2E's job.
            IntentReply::json(
                409,
                serde_json::json!({"error":"deployment_fixture_reached", "code":"conflict"}),
            ),
        ]);
        let operator = KeyedServer::new(&api.origin);
        let output = output_failure(
            cli()
                .envs(operator.env("capture-token"))
                .args([
                    "cluster",
                    "apply",
                    "--target",
                    KEYED_SERVER_NAME,
                    "--deployment-id",
                    id,
                    "--config",
                ])
                .arg(temp.path())
                .arg("--json"),
        );
        assert_eq!(
            parse_stdout_json(&output)["error"],
            "deployment_fixture_reached",
            "{output:?}"
        );
        let requests = api.workflow_requests();
        assert_eq!(requests.len(), 2, "{requests:?}");
        assert_eq!(
            (&*requests[0].method, &*requests[0].path),
            ("GET", "/cluster/deployments")
        );
        assert_eq!(
            (&*requests[1].method, &*requests[1].path),
            ("POST", "/cluster/deployments")
        );
        for request in &requests {
            assert_eq!(
                request.headers.get("authorization").map(String::as_str),
                Some("Bearer capture-token")
            );
        }
        assert_eq!(requests[1].body["deployment_id"], id);
        assert!(requests[1].body["deployment"].get("options").is_none());
        assert_eq!(
            requests[1].body["deployment"]["canonical_root"],
            remote_root
        );
        assert!(
            requests[1].body["deployment"]["sources"]
                .as_object()
                .unwrap()
                .values()
                .any(|value| value.as_str() == Some(schema.as_str()))
        );
        assert!(!remote_path.exists());
        assert_no_core_effects(temp.path());
        api.assert_complete();
    }

    // Submission is once-only: acceptance and later activation are distinct
    // observations. Lost delivery permits GETs under the original identity.
    let input_digest = omnigraph_cluster::capture_deployment_for_server(temp.path(), &remote_root)
        .unwrap()
        .input_digest()
        .unwrap();
    let accepted = serde_json::json!({
        "deployment":{"status":"outstanding", "id":id, "input_digest":input_digest, "graphs":{"knowledge":"started"}},
        "active":false, "in_progress":true,
    });
    let complete = serde_json::json!({
        "deployment":{"status":"complete", "result":{
            "id":id, "input_digest":input_digest, "authority":{"kind":"authenticated_identity","actor":"operator"},
            "base":{"result_revision":0,"resource_digests":{},"schema_contracts":{},"capture_cas":"base"},
            "result_revision":1,"config_digest":"desired","graphs":{},"recovery_executors":{},"converged":true,
        }}, "active":true, "in_progress":false,
    });
    for mode in ["accepted", "poll", "lost", "timeout"] {
        let mut replies = vec![IntentReply::json(200, status.clone())];
        replies.push(if mode == "lost" {
            IntentReply::json(504, serde_json::json!({"error":"proxy lost acceptance"}))
        } else {
            IntentReply::json(202, accepted.clone())
        });
        if mode == "lost" {
            replies.push(IntentReply::json(200, serde_json::json!({"deployment":{"status":"not_recorded"},"active":false,"in_progress":true})));
            replies.push(IntentReply::json(200, accepted.clone()));
        }
        if mode == "poll" {
            let mut activating = complete.clone();
            activating["active"] = false.into();
            activating["in_progress"] = true.into();
            replies.push(IntentReply::json(200, activating));
        }
        if mode == "timeout" {
            replies.push(IntentReply::json(200, accepted.clone()));
        } else if mode != "accepted" {
            replies.push(IntentReply::json(200, complete.clone()));
        }
        let api = IntentApiFixture::graph(replies);
        let mut command = cli();
        command
            .args(["cluster", "apply", "--target"])
            .fixture_target(&api.origin)
            .args(["--deployment-id", id, "--config"])
            .arg(temp.path())
            .arg("--json");
        if mode == "accepted" {
            command.args(["--no-wait", "--timeout", "10"]);
        } else {
            command.args(["--timeout", if mode == "timeout" { "1" } else { "10" }]);
        }
        let output = command.output().unwrap();
        let result = parse_stdout_json(&output);
        if mode == "timeout" {
            assert_eq!(output.status.code(), Some(5), "{output:?}");
            assert_eq!(result["outcome"], "wait_timeout");
            assert_eq!(result["deployment_id"], id);
            assert_eq!(result["last_observation"], accepted);
        } else {
            assert!(output.status.success(), "{mode}: {output:?}");
            assert_eq!(
                result,
                if mode == "accepted" {
                    accepted.clone()
                } else {
                    complete.clone()
                }
            );
        }
        let requests = api.workflow_requests();
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.method == "POST")
                .count(),
            1
        );
        for request in requests.iter().skip(2) {
            assert_eq!(request.method, "GET");
            assert_eq!(request.path, format!("/cluster/deployments/{id}"));
        }
        assert_no_core_effects(temp.path());
        api.assert_complete();
    }
    // A proxy can lose the input-mismatch refusal for an existing identity.
    // Observing its older receipt must never acknowledge this different input.
    let mut wrong_input_successes = Vec::new();
    for no_wait in [false, true] {
        let mut old_receipt = if no_wait {
            accepted.clone()
        } else {
            complete.clone()
        };
        if no_wait {
            old_receipt["deployment"]["input_digest"] = "0".repeat(64).into();
        } else {
            old_receipt["deployment"]["result"]["input_digest"] = "0".repeat(64).into();
        }
        let api = IntentApiFixture::graph(vec![
            IntentReply::json(200, status.clone()),
            IntentReply::json(
                504,
                serde_json::json!({"error":"proxy lost input-mismatch refusal"}),
            ),
            IntentReply::json(200, old_receipt),
        ]);
        let mut command = cli();
        command
            .args(["cluster", "apply", "--target"])
            .fixture_target(&api.origin)
            .args(["--deployment-id", id, "--config"])
            .arg(temp.path())
            .args(["--json", "--timeout", "10"]);
        if no_wait {
            command.arg("--no-wait");
        }
        let output = command.output().unwrap();
        if output.status.success() {
            wrong_input_successes.push(no_wait);
        } else {
            let error = format!(
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(error.contains("input digest"), "{output:?}");
        }
        let requests = api.workflow_requests();
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.method == "POST")
                .count(),
            1
        );
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[2].path, format!("/cluster/deployments/{id}"));
        api.assert_complete();
    }
    assert!(
        wrong_input_successes.is_empty(),
        "different input was incorrectly acknowledged for no_wait={wrong_input_successes:?}"
    );

    // Exact status can wait without loading a config or general cluster status.
    let api = IntentApiFixture::graph(vec![
        IntentReply::json(200, accepted.clone()),
        IntentReply::json(200, complete.clone()),
    ]);
    let observed = output_success(
        cli()
            .args(["cluster", "status", "--target"])
            .fixture_target(&api.origin)
            .args(["--deployment-id", id, "--wait", "--timeout", "10", "--json"]),
    );
    assert_eq!(parse_stdout_json(&observed), complete);
    assert!(
        api.workflow_requests()
            .iter()
            .all(|request| request.method == "GET"
                && request.path == format!("/cluster/deployments/{id}"))
    );
    api.assert_complete();

    // Observation is safe to retry after temporary service refusal or a
    // truncated response. Apply submits once; standalone status only reads.
    for apply in [false, true] {
        let mut truncated = IntentReply::json(200, accepted.clone());
        truncated.headers.push((
            "content-length".into(),
            (truncated.body.len() + 1).to_string(),
        ));
        let mut replies = Vec::new();
        if apply {
            replies.extend([
                IntentReply::json(200, status.clone()),
                IntentReply::json(202, accepted.clone()),
            ]);
        }
        replies.extend([
            IntentReply::json(503, serde_json::json!({"error":"observation changed"})),
            IntentReply::json(429, serde_json::json!({"error":"observation throttled"})),
            truncated,
            IntentReply::json(200, complete.clone()),
        ]);
        let api = IntentApiFixture::graph(replies);
        let mut command = cli();
        command
            .timeout(std::time::Duration::from_secs(15))
            .args([
                "cluster",
                if apply { "apply" } else { "status" },
                "--target",
            ])
            .fixture_target(&api.origin)
            .args(["--deployment-id", id, "--timeout", "10", "--json"]);
        if apply {
            command.arg("--config").arg(temp.path());
        } else {
            command.arg("--wait");
        }
        let observed = parse_stdout_json(&output_success(&mut command));
        assert_eq!(observed, complete);
        let requests = api.workflow_requests();
        assert_eq!(requests.len(), if apply { 6 } else { 4 });
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.method == "POST")
                .count(),
            usize::from(apply),
        );
        for request in requests.iter().skip(if apply { 2 } else { 0 }) {
            assert_eq!(request.method, "GET");
            assert_eq!(request.path, format!("/cluster/deployments/{id}"));
        }
        api.assert_complete();
    }

    // Complete transport bytes with invalid JSON or a malformed receipt are
    // protocol failures, not permission to keep retrying an observation.
    let mut invalid_json = IntentReply::json(200, serde_json::json!({}));
    invalid_json.body = b"{".to_vec();
    for reply in [invalid_json, IntentReply::json(200, serde_json::json!({}))] {
        let api = IntentApiFixture::graph(vec![reply]);
        let output = output_failure(
            cli()
                .args(["cluster", "status", "--target"])
                .fixture_target(&api.origin)
                .args(["--deployment-id", id, "--wait", "--timeout", "10", "--json"]),
        );
        assert_ne!(output.status.code(), Some(5), "{output:?}");
        let requests = api.workflow_requests();
        assert_eq!(requests.len(), 1, "invalid receipt must not be retried");
        assert_eq!(requests[0].method, "GET");
        assert_eq!(requests[0].path, format!("/cluster/deployments/{id}"));
        api.assert_complete();
    }

    for terminal in [
        "not_recorded",
        "identity_mismatch",
        "different_ledger",
        "result_expired",
        "outstanding",
        "complete",
    ] {
        let response = match terminal {
            "outstanding" => {
                let mut response = accepted.clone();
                response["in_progress"] = false.into();
                response
            }
            "complete" => {
                let mut response = complete.clone();
                response["active"] = false.into();
                response
            }
            "result_expired" => {
                serde_json::json!({"deployment":{"status":terminal,"acceptance":"unknown","outcome":"unknown"},"active":false,"in_progress":false})
            }
            _ => {
                serde_json::json!({"deployment":{"status":terminal},"active":false,"in_progress":false})
            }
        };
        let api = IntentApiFixture::graph(vec![IntentReply::json(200, response.clone())]);
        let output = output_failure(
            cli()
                .args(["cluster", "status", "--target"])
                .fixture_target(&api.origin)
                .args(["--deployment-id", id, "--wait", "--json"]),
        );
        assert_eq!(parse_stdout_json(&output), response);
        api.assert_complete();
    }

    // A different declared root still refuses before POST; the server's status
    // is binding evidence, never permission to silently retarget the bundle.
    fs::write(&config, format!("storage: {remote_root}-other\n{source}")).unwrap();
    let api = IntentApiFixture::graph(vec![IntentReply::json(200, status)]);
    let operator = KeyedServer::new(&api.origin);
    output_failure(
        cli()
            .envs(operator.env("capture-token"))
            .args([
                "cluster",
                "apply",
                "--target",
                KEYED_SERVER_NAME,
                "--config",
            ])
            .arg(temp.path())
            .arg("--json"),
    );
    let requests = api.workflow_requests();
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert_eq!(requests[0].method, "GET");
    assert!(!remote_path.exists());
    assert_no_core_effects(temp.path());
    api.assert_complete();
}

#[test]
fn managed_lifecycle_uncertain_create_reuses_durable_key_and_preserves_context() {
    for (status, body) in [
        (503, serde_json::json!({"type":"response_uncertain"})),
        (
            408,
            serde_json::json!({"type":"gateway_timeout","status":408,"title":"gateway timeout","detail":"upstream timed out"}),
        ),
        (
            400,
            serde_json::json!({"type":"unknown_proxy_error","status":400,"title":"proxy error","detail":"unknown upstream outcome"}),
        ),
        (403, serde_json::json!({"type":"scope_missing"})),
    ] {
        let temp = tempdir().unwrap();
        let accepted = lifecycle_envelope("create", "proposed", "provisioning");
        let api = lifecycle_fixture(vec![
            IntentReply::json(status, body),
            IntentReply::json(
                403,
                serde_json::json!({"type":"scope_missing","status":403,"title":"scope missing","detail":"grant revoked since first attempt"}),
            ),
            IntentReply::json(202, accepted.clone()),
        ]);
        let invoke = |name: &str, key: Option<&str>| {
            let mut command = managed_fixture_command(temp.path(), &api.origin, "managed-account");
            command
                .current_dir(temp.path())
                .env("OMNIGRAPH_CONTROL_TOKEN", "og_fixture_control")
                .env("OMNIGRAPH_CONTROL_API", &api.origin)
                .args(["cluster", "create", name, "--no-wait", "--json"]);
            if let Some(key) = key {
                command.args(["--idempotency-key", key]);
            }
            command.output().unwrap()
        };
        let uncertain = invoke("new-cluster", None);
        assert_eq!(
            uncertain.status.code(),
            Some(if status < 500 { 2 } else { 1 })
        );
        let pending_path = lifecycle_record(temp.path(), &api.origin, "pending-lifecycle.json");
        let pending: serde_json::Value =
            serde_json::from_slice(&fs::read(&pending_path).unwrap()).unwrap();
        assert_eq!(pending["request_digest"].as_str().unwrap().len(), 64);
        assert!(!pending.to_string().contains("og_fixture_control"));
        assert!(!temp.path().join(".omnigraph/context").exists());
        for output in [
            invoke("different-cluster", None),
            invoke("new-cluster", Some("different-key")),
        ] {
            assert_eq!(output.status.code(), Some(2));
            assert_eq!(
                parse_stdout_json(&output)["type"],
                "pending_lifecycle_conflict"
            );
        }
        // Current authorization can change after the first request was accepted.
        // A later permission refusal must not erase that unresolved identity.
        assert_eq!(invoke("new-cluster", None).status.code(), Some(2));
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&fs::read(&pending_path).unwrap()).unwrap(),
            pending
        );
        let retried = invoke("new-cluster", None);
        assert!(retried.status.success(), "{retried:?}");
        assert_eq!(parse_stdout_json(&retried), accepted);
        let requests = api.workflow_requests();
        assert_eq!(requests.len(), 3);
        assert_eq!(
            requests[0].headers["idempotency-key"],
            requests[1].headers["idempotency-key"]
        );
        assert_eq!(
            requests[0].headers["idempotency-key"],
            requests[2].headers["idempotency-key"]
        );
        assert_control_request(
            &requests[1],
            "POST",
            "/v1/clusters",
            serde_json::json!({"name":"new-cluster"}),
            pending["idempotency_key"].as_str(),
        );
        assert!(!pending_path.exists());
        let saved: serde_json::Value = serde_json::from_slice(
            &fs::read(lifecycle_record(
                temp.path(),
                &api.origin,
                "accepted-lifecycle.json",
            ))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(saved[0]["identity"]["operation_id"], "operation-one");
        let context = fs::read(managed_home(temp.path()).join("config.yaml")).unwrap();
        assert_eq!(invoke("new-cluster", None).status.code(), Some(2));
        assert_eq!(
            fs::read(managed_home(temp.path()).join("config.yaml")).unwrap(),
            context
        );
        assert_eq!(api.workflow_requests().len(), 3);
        api.assert_complete();
        assert_no_core_effects(temp.path());
    }
}

#[test]
fn managed_lifecycle_pending_is_principal_bound_across_session_renewal() {
    let temp = tempdir().unwrap();
    let api = lifecycle_fixture(vec![
        IntentReply::json(503, serde_json::json!({"type":"response_uncertain"})),
        IntentReply::json(
            202,
            lifecycle_envelope("create", "proposed", "provisioning"),
        ),
    ]);
    let invoke = |token: &str| {
        managed_fixture_command(temp.path(), &api.origin, "managed-account")
            .current_dir(temp.path())
            .env("OMNIGRAPH_CONTROL_TOKEN", token)
            .env("OMNIGRAPH_CONTROL_API", &api.origin)
            .args(["cluster", "create", "new-name", "--no-wait", "--json"])
            .output()
            .unwrap()
    };
    assert_eq!(invoke("og_fixture_control").status.code(), Some(1));
    let path = lifecycle_record(temp.path(), &api.origin, "pending-lifecycle.json");
    let pending = fs::read(&path).unwrap();
    let record: serde_json::Value = serde_json::from_slice(&pending).unwrap();
    assert_eq!(record["principal_id"], "principal-one");
    assert_eq!(record["account_id"], "account-one");
    for (principal, account) in [
        ("principal-two", "account-one"),
        ("principal-one", "account-two"),
    ] {
        api.set_session(lifecycle_session(principal, account));
        let output = invoke("og_fixture_another_actor");
        assert_eq!(output.status.code(), Some(2));
        assert_eq!(
            parse_stdout_json(&output)["type"],
            if account == "account-one" {
                "pending_lifecycle_conflict"
            } else {
                "organization_mismatch"
            }
        );
        assert_eq!(fs::read(&path).unwrap(), pending);
        assert_eq!(api.workflow_requests().len(), 1);
        assert!(!temp.path().join(".omnigraph/context").exists());
    }
    api.set_session(lifecycle_session("principal-one", "account-one"));
    assert!(invoke("og_fixture_renewed_session").status.success());
    let requests = api.requests();
    assert_eq!(
        requests
            .iter()
            .filter(|r| r.path == "/v1/auth/session")
            .count(),
        4
    );
    for token in ["og_fixture_control", "og_fixture_renewed_session"] {
        let matching: Vec<_> = requests
            .iter()
            .filter(|r| r.headers["authorization"] == format!("Bearer {token}"))
            .collect();
        assert_eq!(matching.len(), 2);
        assert_eq!(
            (matching[0].method.as_str(), matching[0].path.as_str()),
            ("GET", "/v1/auth/session")
        );
        assert_eq!(matching[1].method, "POST");
    }
    let mutations = api.workflow_requests();
    assert_eq!(
        mutations[0].headers["idempotency-key"],
        mutations[1].headers["idempotency-key"]
    );
    assert!(!path.exists());
    api.assert_complete();
}

#[test]
fn managed_lifecycle_definitive_first_refusal_releases_pending_intent() {
    let temp = tempdir().unwrap();
    let api = lifecycle_fixture(vec![
        IntentReply::json(
            409,
            serde_json::json!({"type":"name_taken","status":409,"title":"name taken","detail":"name already exists"}),
        ),
        IntentReply::json(
            202,
            lifecycle_envelope("create", "proposed", "provisioning"),
        ),
    ]);
    let invoke = |name: &str| {
        managed_fixture_command(temp.path(), &api.origin, "managed-account")
            .current_dir(temp.path())
            .env("OMNIGRAPH_CONTROL_TOKEN", "og_fixture_control")
            .env("OMNIGRAPH_CONTROL_API", &api.origin)
            .args(["cluster", "create", name, "--no-wait", "--json"])
            .output()
            .unwrap()
    };
    assert_eq!(invoke("taken-name").status.code(), Some(2));
    assert!(!lifecycle_record(temp.path(), &api.origin, "pending-lifecycle.json").exists());
    assert!(!temp.path().join(".omnigraph/context").exists());
    assert!(invoke("new-name").status.success());
    let requests = api.workflow_requests();
    assert_eq!(requests.len(), 2);
    assert_ne!(
        requests[0].headers["idempotency-key"],
        requests[1].headers["idempotency-key"]
    );
    api.assert_complete();
}

#[test]
fn managed_lifecycle_delete_and_undo_send_exact_authority_targets() {
    for (kind, args, expected) in [
        (
            "delete",
            vec![
                "delete",
                "--incarnation",
                "inc-one",
                "--retention-seconds",
                "0",
            ],
            serde_json::json!({"incarnation":"inc-one","retention_seconds":0}),
        ),
        (
            "undo",
            vec![
                "undo-delete",
                "--incarnation",
                "inc-one",
                "--deletion-id",
                "delete-one",
            ],
            serde_json::json!({"incarnation":"inc-one","deletion_id":"delete-one"}),
        ),
    ] {
        let temp = tempdir().unwrap();
        let api = lifecycle_fixture(vec![IntentReply::json(
            202,
            lifecycle_envelope(kind, "proposed", "requested"),
        )]);
        write_managed_target(temp.path(), &api.origin);
        let before = fs::read(managed_home(temp.path()).join("config.yaml")).unwrap();
        let output = output_success(
            managed_fixture_command(temp.path(), &api.origin, "managed-test")
                .current_dir(temp.path())
                .env("OMNIGRAPH_CONTROL_TOKEN", "og_fixture_control")
                .env("OMNIGRAPH_CONTROL_API", &api.origin)
                .arg("cluster")
                .args(args)
                .args(["--no-wait", "--idempotency-key", "exact-intent", "--json"]),
        );
        assert_eq!(parse_stdout_json(&output)["data"]["kind"], kind);
        assert_control_request(
            &api.workflow_requests()[0],
            "POST",
            &format!("/v1/clusters/managed-test:{kind}"),
            expected,
            Some("exact-intent"),
        );
        assert_eq!(
            fs::read(managed_home(temp.path()).join("config.yaml")).unwrap(),
            before
        );
        api.assert_complete();
        assert_no_core_effects(temp.path());
    }
}

#[test]
#[ignore = "nightly: real 2 s managed poll and retry intervals"]
fn managed_lifecycle_wait_reports_tombstone_and_checks_every_poll_identity() {
    let temp = tempdir().unwrap();
    let tombstone = lifecycle_envelope("delete", "running", "tombstoned");
    let api = lifecycle_fixture(vec![
        IntentReply::json(202, lifecycle_envelope("delete", "proposed", "requested")),
        IntentReply {
            status: 200,
            headers: vec![("Content-Length".into(), "100".into())],
            body: b"{".to_vec(),
        },
        IntentReply {
            status: 502,
            headers: vec![],
            body: b"Bad gateway".to_vec(),
        },
        IntentReply::json(200, tombstone.clone()),
    ]);
    write_managed_target(temp.path(), &api.origin);
    let output = output_success(
        managed_fixture_command(temp.path(), &api.origin, "managed-test")
            .current_dir(temp.path())
            .env("OMNIGRAPH_CONTROL_TOKEN", "og_fixture_control")
            .env("OMNIGRAPH_CONTROL_API", &api.origin)
            .args([
                "cluster",
                "delete",
                "--incarnation",
                "inc-one",
                "--timeout",
                "10",
                "--json",
            ]),
    );
    assert_eq!(parse_stdout_json(&output), tombstone);
    assert!(String::from_utf8_lossy(&output.stderr).contains("undo deadline:"));
    let requests = api.workflow_requests();
    assert_eq!(requests[0].method, "POST");
    assert_eq!(requests[0].body["retention_seconds"], 86400);
    for read in &requests[1..] {
        assert_control_request(
            read,
            "GET",
            "/v1/operations/operation-one",
            Value::Null,
            None,
        );
    }
    api.assert_complete();

    let temp = tempdir().unwrap();
    let mut mismatched = lifecycle_envelope("create", "converged", "ready");
    mismatched["data"]["incarnation"] = serde_json::json!("other-incarnation");
    mismatched["meta"]["incarnation"] = serde_json::json!("other-incarnation");
    let api = lifecycle_fixture(vec![
        IntentReply::json(429, serde_json::json!({"type":"rate_limited"})),
        IntentReply::json(
            200,
            lifecycle_envelope("create", "running", "bootstrapping"),
        ),
        IntentReply::json(200, mismatched),
    ]);
    let output = managed_fixture_command(temp.path(), &api.origin, "managed-test")
        .current_dir(temp.path())
        .env("OMNIGRAPH_CONTROL_TOKEN", "og_fixture_control")
        .env("OMNIGRAPH_CONTROL_API", &api.origin)
        .args([
            "cluster",
            "operation",
            "operation-one",
            "--wait",
            "--timeout",
            "10",
            "--json",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(parse_stdout_json(&output)["type"], "target_mismatch");
    for read in api.workflow_requests() {
        assert_control_request(
            &read,
            "GET",
            "/v1/operations/operation-one",
            Value::Null,
            None,
        );
    }
    assert!(!temp.path().join(".omnigraph/context").exists());
    api.assert_complete();
}

#[test]
fn managed_lifecycle_status_retries_only_transient_wait_reads_issue_1669() {
    for (wait, status, kind, exit) in [
        (false, 503, "temporarily_unavailable", 1),
        (true, 401, "unauthenticated", 2),
        (true, 403, "scope_missing", 2),
        (true, 404, "operation_not_found", 2),
    ] {
        let temp = tempdir().unwrap();
        let problem = serde_json::json!({"type":kind});
        let api = lifecycle_fixture(vec![IntentReply::json(status, problem.clone())]);
        write_managed_target(temp.path(), &api.origin);
        let mut command = managed_fixture_command(temp.path(), &api.origin, "managed-test");
        command
            .current_dir(temp.path())
            .env("OMNIGRAPH_CONTROL_TOKEN", "og_fixture_control")
            .env("OMNIGRAPH_CONTROL_API", &api.origin)
            .args(["cluster", "operation", "operation-one", "--json"]);
        if wait {
            command.args(["--wait", "--timeout", "5"]);
        }
        let output = command.output().unwrap();
        assert_eq!(output.status.code(), Some(exit));
        assert_eq!(parse_stdout_json(&output), problem);
        api.assert_complete();
    }
}

#[test]
#[ignore = "nightly: real managed poll and caller wait deadlines"]
fn managed_lifecycle_bad_acceptance_and_deadline_keep_recovery_identity() {
    let temp = tempdir().unwrap();
    let mut bad = lifecycle_envelope("create", "proposed", "provisioning");
    bad["meta"]["cluster_id"] = serde_json::json!("foreign");
    let api = lifecycle_fixture(vec![IntentReply::json(202, bad)]);
    let output = managed_fixture_command(temp.path(), &api.origin, "managed-account")
        .current_dir(temp.path())
        .env("OMNIGRAPH_CONTROL_TOKEN", "og_fixture_control")
        .env("OMNIGRAPH_CONTROL_API", &api.origin)
        .args(["cluster", "create", "new", "--no-wait", "--json"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(lifecycle_record(temp.path(), &api.origin, "pending-lifecycle.json").exists());
    assert!(!temp.path().join(".omnigraph/context").exists());
    api.assert_complete();

    let temp = tempdir().unwrap();
    let accepted = lifecycle_envelope("create", "proposed", "provisioning");
    let mut unavailable = IntentReply::json(503, serde_json::json!({"type":"unavailable"}));
    unavailable
        .headers
        .push(("Retry-After".into(), "60".into()));
    let api = lifecycle_fixture(vec![
        IntentReply::json(202, accepted.clone()),
        unavailable.clone(),
    ]);
    let output = managed_fixture_command(temp.path(), &api.origin, "managed-account")
        .current_dir(temp.path())
        .env("OMNIGRAPH_CONTROL_TOKEN", "og_fixture_control")
        .env("OMNIGRAPH_CONTROL_API", &api.origin)
        .args(["cluster", "create", "new", "--timeout", "3", "--json"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(5));
    assert_eq!(parse_stdout_json(&output), accepted);
    assert!(lifecycle_record(temp.path(), &api.origin, "accepted-lifecycle.json").exists());
    assert_control_request(
        &api.workflow_requests()[1],
        "GET",
        "/v1/operations/operation-one",
        Value::Null,
        None,
    );
    let diagnostic = String::from_utf8_lossy(&output.stderr);
    assert!(diagnostic.contains("last observed state: proposed (provisioning)"));
    assert!(
        diagnostic
            .contains("cluster operation operation-one --wait with the same profile or target")
    );
    api.assert_complete();
    assert_no_core_effects(temp.path());

    for (api, last_path) in [
        (
            lifecycle_fixture(vec![unavailable]),
            "/v1/operations/operation-one",
        ),
        // An auth response that arrives after the wait deadline must not
        // replace the timeout or send an operation request.
        (
            IntentApiFixture::with_response_delay(
                vec![IntentReply::json(
                    401,
                    serde_json::json!({"type":"unauthenticated"}),
                )],
                std::time::Duration::from_secs(3),
            ),
            "/v1/auth/session",
        ),
    ] {
        let temp = tempdir().unwrap();
        write_managed_target(temp.path(), &api.origin);
        let output = managed_account_cli(temp.path(), &api.origin)
            .args([
                "operation",
                "operation-one",
                "--wait",
                "--timeout",
                "1",
                "--json",
            ])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(5));
        let expired = parse_stdout_json(&output);
        assert_eq!(expired["type"], "wait_timeout");
        assert_eq!(expired["operation_id"], "operation-one");
        assert!(
            expired["detail"]
                .as_str()
                .unwrap()
                .contains("cluster operation operation-one --wait")
        );
        assert_eq!(api.requests().last().unwrap().path, last_path);
        api.assert_complete();
    }
}

#[test]
fn managed_cluster_list_uses_selected_account_without_folder_routing() {
    let temp = tempdir().unwrap();
    let response =
        serde_json::json!({"data":{"organization_id":"account-one","clusters":[]},"meta":{}});
    let api = lifecycle_fixture(vec![IntentReply::json(200, response.clone())]);
    write_managed_target(temp.path(), &api.origin);
    let output =
        output_success(managed_account_cli(temp.path(), &api.origin).args(["list", "--json"]));
    assert_eq!(parse_stdout_json(&output), response);
    assert_control_request(
        &api.workflow_requests()[0],
        "GET",
        "/v1/clusters",
        Value::Null,
        None,
    );
    assert!(!temp.path().join(".omnigraph").exists());
    api.assert_complete();
}

fn member_directory() -> Value {
    serde_json::json!({
        "data": {"cluster_id":"managed-test","organization_id":"account-one","provider_observed_at":"2026-10-26T10:00:00Z","provider_expires_at":"2026-10-26T10:00:30Z","members":[
            {"user_id":"user_one","membership_id":"om_one","principal_id":"principal-one","name":"Avery Chen","email":"avery@example.com","eligible":true,"service_permissions":["source_read","status"]},
            {"user_id":"user_two","membership_id":"om_two","principal_id":null,"name":null,"email":null,"eligible":true,"service_permissions":[]}
        ]},
        "meta":{"cluster_id":"managed-test","incarnation":"inc-one","provenance":"service_db"}
    })
}

#[test]
fn managed_cluster_members_lists_provider_eligibility_as_json_and_readable_text() {
    for json in [true, false] {
        let temp = tempdir().unwrap();
        let response = member_directory();
        let api = lifecycle_fixture(vec![IntentReply::json(200, response.clone())]);
        write_managed_target(temp.path(), &api.origin);
        let before = fs::read(managed_home(temp.path()).join("config.yaml")).unwrap();
        // Exercise the same explicit target through both nested command levels.
        let mut command = managed_fixture_command(temp.path(), &api.origin, "managed-test");
        command
            .current_dir(temp.path())
            .env("OMNIGRAPH_CONTROL_TOKEN", "og_fixture_control")
            .env("OMNIGRAPH_CONTROL_API", &api.origin)
            .args(["cluster", "members", "list"]);
        if json {
            command.arg("--json");
        }
        let output = output_success(&mut command);
        if json {
            assert_eq!(parse_stdout_json(&output), response);
        } else {
            let text = String::from_utf8(output.stdout).unwrap();
            for expected in [
                "NAME",
                "EMAIL",
                "PRINCIPAL",
                "ELIGIBLE",
                "ORG SERVICE PERMISSIONS",
                "Avery Chen",
                "avery@example.com",
                "principal-one",
                "not yet signed in",
                "source_read, status",
                "Graph permissions are evaluated by Cedar separately.",
            ] {
                assert!(text.contains(expected), "missing {expected}: {text}");
            }
            assert!(!text.contains("\"data\""));
        }
        assert_control_request(
            &api.workflow_requests()[0],
            "GET",
            "/v1/clusters/managed-test/members",
            Value::Null,
            None,
        );
        assert_eq!(
            fs::read(managed_home(temp.path()).join("config.yaml")).unwrap(),
            before
        );
        assert_no_core_effects(temp.path());
        api.assert_complete();
    }
    let temp = tempdir().unwrap();
    let mut empty = member_directory();
    empty["data"]["members"] = serde_json::json!([]);
    let api = lifecycle_fixture(vec![IntentReply::json(200, empty)]);
    write_managed_target(temp.path(), &api.origin);
    let output = output_success(managed_cli(temp.path(), &api.origin).args(["members", "list"]));
    assert!(String::from_utf8_lossy(&output.stdout).contains("No active organization members."));
    api.assert_complete();
}

#[test]
fn managed_cluster_members_refuses_wrong_identity_malformed_results_and_denials() {
    let mut cases = vec![];
    for (pointer, value, kind, exit) in [
        (
            "/meta/cluster_id",
            serde_json::json!("foreign"),
            "context_mismatch",
            2,
        ),
        (
            "/data/cluster_id",
            serde_json::json!("foreign"),
            "context_mismatch",
            2,
        ),
        (
            "/data/organization_id",
            serde_json::json!("foreign"),
            "context_mismatch",
            2,
        ),
        (
            "/data/provider_expires_at",
            serde_json::json!("2026-10-26T10:01:00Z"),
            "api_response_invalid",
            1,
        ),
        (
            "/data/members/1/membership_id",
            serde_json::json!("om_one"),
            "api_response_invalid",
            1,
        ),
        ("/meta/incarnation", Value::Null, "target_mismatch", 2),
        (
            "/meta/incarnation",
            serde_json::json!("foreign-incarnation"),
            "target_mismatch",
            2,
        ),
        (
            "/data/members/0/eligible",
            serde_json::json!("yes"),
            "api_response_invalid",
            1,
        ),
        (
            "/data/members/0/name",
            serde_json::json!("bad\u{001b}[2J"),
            "api_response_invalid",
            1,
        ),
        (
            "/data/members/0/service_permissions",
            serde_json::json!(["status", "status"]),
            "api_response_invalid",
            1,
        ),
        (
            "/data/members/1/eligible",
            serde_json::json!(false),
            "api_response_invalid",
            1,
        ),
        (
            "/data/members/1/principal_id",
            serde_json::json!("principal-one"),
            "api_response_invalid",
            1,
        ),
    ] {
        let mut response = member_directory();
        *response.pointer_mut(pointer).unwrap() = value;
        cases.push((200, response, kind, exit));
    }
    for field in ["principal_id", "service_permissions", "membership_id"] {
        let mut response = member_directory();
        response["data"]["members"][0]
            .as_object_mut()
            .unwrap()
            .remove(field);
        cases.push((200, response, "api_response_invalid", 1));
    }
    for (status, kind) in [
        (401, "unauthorized"),
        (403, "scope_missing"),
        (404, "cluster_not_found"),
    ] {
        cases.push((
            status,
            serde_json::json!({"type":kind,"detail":"not permitted"}),
            kind,
            2,
        ));
    }
    for (status, response, kind, exit) in cases {
        let temp = tempdir().unwrap();
        let api = lifecycle_fixture(vec![IntentReply::json(status, response)]);
        write_managed_target(temp.path(), &api.origin);
        let output = managed_cli(temp.path(), &api.origin)
            .args(["members", "list", "--json"])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(exit), "{output:?}");
        let problem = parse_stdout_json(&output);
        assert_eq!(problem["type"], kind);
        assert!(
            problem.get("data").is_none(),
            "member data leaked in failure"
        );
        assert_eq!(api.workflow_requests().len(), 1);
        assert_no_core_effects(temp.path());
        api.assert_complete();
    }
}

#[test]
fn managed_cluster_members_requires_cluster_target_and_rejects_duplicate_selectors() {
    let temp = tempdir().unwrap();
    let api = lifecycle_fixture(vec![]);
    write_managed_target(temp.path(), &api.origin);
    let output = output_failure(
        managed_account_cli(temp.path(), &api.origin).args(["members", "list", "--json"]),
    );
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("cluster does not accept --profile"),
        "{output:?}"
    );
    for args in [
        vec!["--direct"],
        vec!["--target", "https://other.example"],
        vec!["--server", "https://other.example"],
    ] {
        let output = output_failure(
            managed_cli(temp.path(), &api.origin)
                .args(["members", "list", "--json"])
                .args(args),
        );
        assert_eq!(output.status.code(), Some(64));
    }
    assert!(api.requests().is_empty());
    assert_no_core_effects(temp.path());
    api.assert_complete();
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn source_export(files: Value) -> Value {
    serde_json::json!({"data":{"cluster_id":"managed-test","revision":MANAGED_REVISION,"files":files},"meta":{"cluster_id":"managed-test","incarnation":"inc-one","provenance":"service_db"}})
}

#[test]
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn managed_cluster_pull_downloads_exact_source_and_context_without_printing_contents() {
    use std::os::unix::fs::PermissionsExt;
    for explicit_revision in [false, true] {
        let temp = tempdir().unwrap();
        let files = serde_json::json!({
            "cluster.yaml":"version: 1\nstorage: s3://tenant/root\ngraphs: {}\npolicies:\n  access:\n    file: policies/access.yaml\n",
            "policies/access.yaml":"# og_fixture_control must survive byte-exact download\npolicies: []\n",
        });
        let api = lifecycle_fixture(vec![IntentReply::json(200, source_export(files.clone()))]);
        write_managed_target(temp.path(), &api.origin);
        let mut command = managed_cli(temp.path(), &api.origin);
        command.args(["pull", "--out", "checkout", "--json"]);
        if explicit_revision {
            command.args(["--rev", MANAGED_REVISION]);
        }
        let output = output_success(&mut command);
        let body = parse_stdout_json(&output);
        assert_eq!(body["data"]["revision"], MANAGED_REVISION);
        assert_eq!(body["data"]["file_count"], 2);
        assert!(body["data"].get("files").is_none());
        assert!(!String::from_utf8_lossy(&output.stdout).contains("og_fixture_control"));
        for (path, content) in files.as_object().unwrap() {
            let file = temp.path().join("checkout").join(path);
            assert_eq!(
                fs::read_to_string(&file).unwrap(),
                content.as_str().unwrap()
            );
            assert_eq!(
                fs::metadata(file).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        assert!(!temp.path().join("checkout/.omnigraph").exists());
        assert_eq!(
            fs::metadata(temp.path().join("checkout"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        let expected = format!(
            "/v1/clusters/managed-test/config/export{}",
            if explicit_revision {
                format!("?revision={MANAGED_REVISION}")
            } else {
                String::new()
            }
        );
        assert_control_request(
            &api.workflow_requests()[0],
            "GET",
            &expected,
            Value::Null,
            None,
        );
        api.assert_complete();
        assert_no_core_effects(temp.path());
    }
}

#[test]
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn managed_cluster_pull_refuses_foreign_invalid_and_unsafe_exports_without_partial_output() {
    let normal = serde_json::json!({"cluster.yaml":"version: 1\ngraphs: {}\n"});
    let mut foreign = source_export(normal.clone());
    foreign["meta"]["cluster_id"] = serde_json::json!("another-cluster");
    let mut wrong_revision = source_export(normal.clone());
    wrong_revision["data"]["revision"] = serde_json::json!("b".repeat(40));
    let mut cases = vec![foreign, wrong_revision];
    for bad_path in [
        "../outside",
        "/absolute",
        "a/../../outside",
        "a//b",
        "./schema.pg",
        "a\\b",
        "c:drive",
        ".omnigraph/context",
        "a/.git/config",
        "__cluster/state.json",
    ] {
        let mut files = normal.clone();
        files[bad_path] = serde_json::json!("never write");
        cases.push(source_export(files));
    }
    for files in [
        serde_json::json!({}),
        serde_json::json!({"only.pg":"node Test {}"}),
        serde_json::json!({"cluster.yaml":""}),
        serde_json::json!({"cluster.yaml":17}),
        serde_json::json!({"cluster.yaml":"version: 1", "a":"file", "a/b":"collision"}),
        serde_json::json!({"cluster.yaml":"version: 1", "Schema.pg":"a", "schema.pg":"b"}),
        serde_json::json!({"cluster.yaml":"version: 1", "large.pg":"x".repeat(1024 * 1024 + 1)}),
    ] {
        cases.push(source_export(files));
    }
    for response in cases {
        let temp = tempdir().unwrap();
        let api = lifecycle_fixture(vec![IntentReply::json(200, response)]);
        write_managed_target(temp.path(), &api.origin);
        let output = managed_cli(temp.path(), &api.origin)
            .args([
                "pull",
                "--out",
                "checkout",
                "--rev",
                MANAGED_REVISION,
                "--json",
            ])
            .output()
            .unwrap();
        assert!(!output.status.success(), "{:?}", output);
        assert!(!temp.path().join("checkout").exists());
        assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 1);
        api.assert_complete();
    }
}

#[test]
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn managed_cluster_pull_preserves_existing_destinations_before_http() {
    use std::os::unix::fs::symlink;
    let temp = tempdir().unwrap();
    let api = lifecycle_fixture(vec![]);
    write_managed_target(temp.path(), &api.origin);
    fs::create_dir(temp.path().join("empty")).unwrap();
    fs::write(temp.path().join("edited"), "keep my work").unwrap();
    symlink("missing", temp.path().join("link")).unwrap();
    for out in ["empty", "empty/.", "edited", "link", ".", "missing/child"] {
        let output = managed_cli(temp.path(), &api.origin)
            .args(["pull", "--out", out, "--json"])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2));
    }
    assert_eq!(
        fs::read_to_string(temp.path().join("edited")).unwrap(),
        "keep my work"
    );
    assert_eq!(fs::read_dir(temp.path().join("empty")).unwrap().count(), 0);
    assert!(
        fs::symlink_metadata(temp.path().join("link"))
            .unwrap()
            .is_symlink()
    );
    assert!(api.requests().is_empty());
    api.assert_complete();
}

#[test]
#[cfg(unix)]
fn managed_lifecycle_push_sends_only_complete_referenced_files() {
    let temp = tempdir().unwrap();
    let response = serde_json::json!({"data":{"cluster_id":"managed-test","revision":"a".repeat(40)},"meta":{"cluster_id":"managed-test","incarnation":"inc-one"}});
    let api = lifecycle_fixture(vec![IntentReply::json(200, response.clone())]);
    write_managed_target(temp.path(), &api.origin);
    fs::create_dir(temp.path().join("queries")).unwrap();
    let files = [
        (
            "cluster.yaml",
            "version: 1\ngraphs:\n  sample:\n    schema: ./schema.pg\n    queries: queries/\npolicies:\n  access:\n    file: policy.yaml\n",
        ),
        ("schema.pg", "node Person { name: String @key }\n"),
        (
            "queries/names.gq",
            "query names() { match { $p: Person } return { $p.name } }\n",
        ),
        ("policy.yaml", "policies: []\n"),
    ];
    for (path, text) in files {
        fs::write(temp.path().join(path), text).unwrap();
    }
    fs::write(temp.path().join("private.key"), "NEVER_UPLOAD_ME").unwrap();
    fs::write(temp.path().join("queries/ignored.txt"), "NEVER_UPLOAD_ME").unwrap();
    let output = output_success(
        managed_fixture_command(temp.path(), &api.origin, "managed-test")
            .current_dir(temp.path())
            .env("OMNIGRAPH_CONTROL_TOKEN", "og_fixture_control")
            .env("OMNIGRAPH_CONTROL_API", &api.origin)
            .args([
                "cluster",
                "push",
                "--expected-revision",
                &"b".repeat(40),
                "--message",
                "prepare",
                "--json",
            ]),
    );
    assert_eq!(parse_stdout_json(&output), response);
    let requests = api.workflow_requests();
    assert_eq!(requests[0].body["files"].as_object().unwrap().len(), 4);
    for (path, text) in files {
        assert_eq!(requests[0].body["files"][path], text);
    }
    assert!(!requests[0].body.to_string().contains("NEVER_UPLOAD_ME"));
    assert_eq!(requests[0].path, "/v1/clusters/managed-test/config");
    assert!(!requests[0].headers.contains_key("idempotency-key"));
    api.assert_complete();
    assert_no_core_effects(temp.path());
}

#[test]
fn managed_lifecycle_push_refuses_unsafe_paths_and_oversized_files_before_http() {
    let temp = tempdir().unwrap();
    let api = lifecycle_fixture(vec![]);
    write_managed_target(temp.path(), &api.origin);
    fs::write(
        temp.path().join("large.pg"),
        vec![b'x'; 2 * 1024 * 1024 + 1],
    )
    .unwrap();
    fs::write(temp.path().join("binary.pg"), [0xff, 0xfe]).unwrap();
    for path in [
        "../escape.pg",
        "/absolute.pg",
        ".omnigraph/context",
        "large.pg",
        "binary.pg",
        "missing.pg",
    ] {
        fs::write(
            temp.path().join("cluster.yaml"),
            format!("version: 1\ngraphs:\n  sample:\n    schema: {path}\n"),
        )
        .unwrap();
        let output = managed_fixture_command(temp.path(), &api.origin, "managed-test")
            .current_dir(temp.path())
            .env("OMNIGRAPH_CONTROL_TOKEN", "og_fixture_control")
            .env("OMNIGRAPH_CONTROL_API", &api.origin)
            .args([
                "cluster",
                "push",
                "--expected-revision",
                &"b".repeat(40),
                "--message",
                "prepare",
                "--json",
            ])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2), "{path}: {output:?}");
        assert_eq!(parse_stdout_json(&output)["type"], "config_capture_failed");
    }
    assert!(api.workflow_requests().is_empty());
    assert_no_core_effects(temp.path());
}

#[test]
fn managed_lifecycle_local_lock_and_direct_flags_refuse_without_submission() {
    let temp = tempdir().unwrap();
    let api = lifecycle_fixture(vec![]);
    write_managed_target(temp.path(), &api.origin);
    fs::create_dir_all(
        lifecycle_record(temp.path(), &api.origin, "lifecycle.lock")
            .parent()
            .unwrap(),
    )
    .unwrap();
    let lock = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(lifecycle_record(temp.path(), &api.origin, "lifecycle.lock"))
        .unwrap();
    lock.try_lock().unwrap();
    let output = managed_fixture_command(temp.path(), &api.origin, "managed-account")
        .current_dir(temp.path())
        .env("OMNIGRAPH_CONTROL_TOKEN", "og_fixture_control")
        .env("OMNIGRAPH_CONTROL_API", &api.origin)
        .args(["cluster", "create", "locked", "--no-wait", "--json"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(
        parse_stdout_json(&output)["type"],
        "lifecycle_submission_busy"
    );
    assert!(!lifecycle_record(temp.path(), &api.origin, "pending-lifecycle.json").exists());
    drop(lock);
    for args in [
        vec!["cluster", "create", "direct", "--direct"],
        vec!["cluster", "delete", "--incarnation", "inc-one", "--direct"],
        vec![
            "cluster",
            "undo-delete",
            "--incarnation",
            "inc-one",
            "--deletion-id",
            "op",
            "--direct",
        ],
        vec!["cluster", "operation", "op", "--direct"],
    ] {
        let output = managed_fixture_command(temp.path(), &api.origin, "managed-test")
            .current_dir(temp.path())
            .args(args)
            .arg("--json")
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(64));
        assert!(String::from_utf8_lossy(&output.stderr).contains("unexpected argument"));
    }
    assert!(api.workflow_requests().is_empty());
    assert_no_core_effects(temp.path());
}

#[cfg(unix)]
#[test]
fn managed_lifecycle_capture_and_retry_records_refuse_symlinks_without_reading_targets() {
    let temp = tempdir().unwrap();
    let outside = tempdir().unwrap();
    let api = lifecycle_fixture(vec![]);
    write_managed_target(temp.path(), &api.origin);
    fs::write(outside.path().join("private.pg"), "DO_NOT_SEND").unwrap();
    std::os::unix::fs::symlink(outside.path(), temp.path().join("linked")).unwrap();
    fs::write(
        temp.path().join("cluster.yaml"),
        "version: 1\ngraphs:\n  sample:\n    schema: linked/private.pg\n",
    )
    .unwrap();
    let output = managed_fixture_command(temp.path(), &api.origin, "managed-test")
        .current_dir(temp.path())
        .env("OMNIGRAPH_CONTROL_TOKEN", "og_fixture_control")
        .env("OMNIGRAPH_CONTROL_API", &api.origin)
        .args([
            "cluster",
            "push",
            "--expected-revision",
            &"b".repeat(40),
            "--message",
            "prepare",
            "--json",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(parse_stdout_json(&output)["type"], "config_capture_failed");
    fs::create_dir_all(
        lifecycle_record(temp.path(), &api.origin, "pending-lifecycle.json")
            .parent()
            .unwrap(),
    )
    .unwrap();
    std::os::unix::fs::symlink(
        outside.path().join("private.pg"),
        lifecycle_record(temp.path(), &api.origin, "pending-lifecycle.json"),
    )
    .unwrap();
    let output = managed_fixture_command(temp.path(), &api.origin, "managed-test")
        .current_dir(temp.path())
        .env("OMNIGRAPH_CONTROL_TOKEN", "og_fixture_control")
        .env("OMNIGRAPH_CONTROL_API", &api.origin)
        .args([
            "cluster",
            "delete",
            "--incarnation",
            "inc-one",
            "--no-wait",
            "--json",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        fs::read_to_string(outside.path().join("private.pg")).unwrap(),
        "DO_NOT_SEND"
    );
    assert!(!String::from_utf8_lossy(&output.stdout).contains("DO_NOT_SEND"));
    assert!(api.workflow_requests().is_empty());
}

#[test]
fn managed_data_process_refuses_missing_graph_and_actor_override_before_keychain() {
    let temp = tempdir().unwrap();
    let api = IntentApiFixture::new(vec![]);
    write_managed_target(temp.path(), &api.origin);
    for (args, code, message) in [
        (
            vec!["query", "q", "--json"],
            "target_incompatible",
            "graph_required",
        ),
        (
            vec![
                "mutate",
                "m",
                "--graph",
                "knowledge",
                "--as",
                "forged",
                "--json",
            ],
            "target_incompatible",
            "--as is not available for a managed target",
        ),
        (
            vec![
                "cluster",
                "token",
                "--clear",
                "--graph",
                "knowledge",
                "--json",
            ],
            "argument_conflict",
            "cluster does not accept --graph",
        ),
    ] {
        let output = managed_fixture_command(temp.path(), &api.origin, "managed-test")
            .current_dir(temp.path())
            .env_remove("OMNIGRAPH_PROFILE")
            .args(&args)
            .output()
            .unwrap();
        if code == "argument_conflict" {
            assert_eq!(output.status.code(), Some(1), "{args:?}: {output:?}");
            assert!(output.stdout.is_empty());
            assert!(
                String::from_utf8_lossy(&output.stderr).contains(message),
                "{output:?}"
            );
            assert_no_core_effects(temp.path());
            continue;
        }
        let exit = if args[0] == "cluster" { 2 } else { 1 };
        assert_eq!(output.status.code(), Some(exit), "{args:?}: {output:?}");
        let problem = parse_stdout_json(&output);
        assert_eq!(problem["code"], code, "{args:?}: {problem}");
        assert!(
            problem["error"].as_str().unwrap().contains(message),
            "{args:?}: {problem}"
        );
        assert_no_core_effects(temp.path());
    }
    assert!(api.requests().is_empty());
    assert_no_core_effects(temp.path());
}

#[test]
fn managed_data_named_server_ignores_folder_context() {
    let temp = tempdir().unwrap();
    let api = IntentApiFixture::new(vec![]);
    write_managed_target(temp.path(), &api.origin);
    fs::create_dir_all(temp.path().join(".omnigraph")).unwrap();
    fs::write(temp.path().join(".omnigraph/context"), "malformed").unwrap();
    let data = IntentApiFixture::graph(vec![IntentReply::json(
        200,
        serde_json::json!({
            "query_name":"q", "target":{"branch":"main"}, "row_count":1,
            "columns":["value"], "rows":[{"value":42}], "graph_commit_id":"head-a"
        }),
    )]);
    let operator = KeyedServer::new(&data.origin);
    let output = output_success(
        cli()
            .current_dir(temp.path())
            .envs(operator.env("explicit-legacy-token"))
            .env("OMNIGRAPH_CONTROL_TOKEN", "never-data")
            .env("OMNIGRAPH_CONTROL_API", &api.origin)
            .args(["query", "q", "--graph", "knowledge", "--target"])
            .arg(KEYED_SERVER_NAME)
            .arg("--json"),
    );
    assert_eq!(
        parse_stdout_json(&output)["rows"],
        serde_json::json!([{"value":42}])
    );
    let requests = data.workflow_requests();
    assert_eq!(requests[0].path, "/graphs/knowledge/queries/q");
    assert_eq!(
        requests[0].headers["authorization"],
        "Bearer explicit-legacy-token"
    );
    assert!(api.requests().is_empty());
    data.assert_complete();
    assert_no_core_effects(temp.path());
}

#[test]
fn managed_data_issue_633_explicit_targets_ignore_folder_context() {
    let ca = tls_gateway::ca_path().display();
    for malformed in [false, true] {
        for selector in ["--target"] {
            for verb in ["query", "mutate", "load"] {
                let temp = tempdir().unwrap();
                let api = IntentApiFixture::new(vec![]);
                write_managed_target(temp.path(), &api.origin);
                fs::create_dir_all(temp.path().join(".omnigraph")).unwrap();
                fs::write(
                    temp.path().join(".omnigraph/context"),
                    "version: 2\ncluster: ignored\n",
                )
                .unwrap();
                if malformed {
                    fs::write(temp.path().join(".omnigraph/context"), "malformed").unwrap();
                }
                let reply = if verb == "query" {
                    serde_json::json!({
                        "query_name":"q", "target":{"branch":"main"}, "row_count":1,
                        "columns":["value"], "rows":[{"value":42}], "graph_commit_id":"head-a"
                    })
                } else if verb == "mutate" {
                    serde_json::json!({
                        "branch":"main", "query_name":"q", "affected_nodes":1,
                        "affected_edges":0, "actor_id":"legacy-actor", "commit":null
                    })
                } else {
                    serde_json::json!({
                        "branch":"main", "base_branch":null, "branch_created":false,
                        "mode":"append", "nodes":[{"name":"Person", "entities_loaded":1}],
                        "edges":[], "total_entities":1, "actor_id":"legacy-actor", "commit":null,
                        "status":"published", "embedding_generation":null
                    })
                };
                let data = IntentApiFixture::graph(vec![IntentReply::json(200, reply)]);
                let home = temp.path().join("operator");
                fs::create_dir(&home).unwrap();
                fs::write(
                    home.join("config.yaml"),
                    format!(
                        "version: 1\ntargets:\n  staging:\n    kind: server\n    transport:\n      tls:\n        ca: {{mode: replace, file: '{ca}'}}\n    endpoint: {}\n    auth:\n      provider: token\n      source:\n        env: OMNIGRAPH_TOKEN_STAGING\n    default_graph: knowledge\n",
                        data.origin
                    ),
                )
                .unwrap();
                let mut command = cli();
                command
                    .current_dir(temp.path())
                    .env("OMNIGRAPH_HOME", &home)
                    .env("OMNIGRAPH_PROFILE", "unused-unknown-profile")
                    .env("OMNIGRAPH_TOKEN_STAGING", "explicit-legacy-token")
                    .env("OMNIGRAPH_BEARER_TOKEN", "unused-legacy-fallback")
                    .env("OMNIGRAPH_CONTROL_API", &api.origin)
                    .env("OMNIGRAPH_CONTROL_TOKEN", "never-data")
                    .args([verb, selector, "staging", "--json"])
                    .timeout(std::time::Duration::from_secs(15));
                if verb == "load" {
                    fs::write(temp.path().join("batch.jsonl"), "{}\n").unwrap();
                    command.args(["--data", "batch.jsonl", "--mode", "append"]);
                } else {
                    command.arg("q");
                }
                if selector == "--target" {
                    command.args(["--graph", "knowledge"]);
                }
                let output = output_success(&mut command);
                let payload = parse_stdout_json(&output);
                if verb == "query" {
                    assert_eq!(payload["rows"], serde_json::json!([{"value":42}]));
                } else if verb == "mutate" {
                    assert_eq!(payload["affected_nodes"], 1);
                } else {
                    assert_eq!(payload["total_entities"], 1);
                }
                let requests = data.workflow_requests();
                assert_eq!(requests.len(), 1);
                assert_eq!(
                    requests[0].path,
                    if verb == "load" {
                        "/graphs/knowledge/load/ndjson?branch=main&mode=append"
                    } else {
                        "/graphs/knowledge/queries/q"
                    }
                );
                assert_eq!(
                    requests[0].headers["authorization"],
                    "Bearer explicit-legacy-token"
                );
                assert!(api.requests().is_empty());
                data.assert_complete();
                assert_no_core_effects(temp.path());
            }
        }
    }
}

#[test]
fn managed_status_and_history_verify_selected_target_identity() {
    let temp = tempdir().unwrap();
    let status = serde_json::json!({"data":{"source":{"revision":MANAGED_REVISION},"requested":null,"observed":{"state":"observation_blocked"}},"meta":{"cluster_id":"managed-test","incarnation":"inc-one","provenance":"service_db"}});
    let delivery = managed_complete(false, false, "archived");
    let history = serde_json::json!({"data":{"deployments":[delivery["data"].clone()]},"meta":{"cluster_id":"managed-test","incarnation":"inc-one","provenance":"service_db"}});
    let mut reads = Vec::new();
    for (args, path, response) in [
        (vec!["status"], "/v1/clusters/managed-test/status", status),
        (
            vec!["status", "delivery-one"],
            "/v1/clusters/managed-test/deployments/delivery-one",
            delivery,
        ),
        (
            vec!["history"],
            "/v1/clusters/managed-test/history?limit=100",
            history.clone(),
        ),
        (
            vec![
                "history",
                "--limit",
                "7",
                "--since",
                "2026-09-29T12:30:00+02:00",
            ],
            "/v1/clusters/managed-test/history?limit=7&since=2026-09-29T12%3A30%3A00%2B02%3A00",
            history,
        ),
    ] {
        reads.push((args.clone(), path, response.clone(), false));
        let mut foreign = response.clone();
        foreign["meta"]["cluster_id"] = "another-cluster".into();
        reads.push((args.clone(), path, foreign, true));
        if args == ["status", "delivery-one"] {
            let mut foreign = response;
            foreign["data"]["deployment_id"] = "another-delivery".into();
            reads.push((args, path, foreign, true));
        }
    }
    let replies = reads
        .iter()
        .map(|(_, _, body, _)| IntentReply::json(200, body.clone()))
        .collect();
    let api = lifecycle_fixture(replies);
    write_managed_target(temp.path(), &api.origin);
    let config_path = managed_home(temp.path()).join("config.yaml");
    let config = fs::read_to_string(&config_path).unwrap();
    fs::write(
        &config_path,
        format!(
            "{}\ndefaults:\n  profile: other\n",
            config.replace(
                "profiles:\n",
                "profiles:\n  other:\n    api: https://other.example.test\n    organization_id: account-two\n    auth: {provider: token, source: {env: CLI_TEST_OTHER_TOKEN}}\n",
            )
        ),
    )
    .unwrap();
    for (index, (args, path, response, refused)) in reads.into_iter().enumerate() {
        let output = managed_cli(temp.path(), &api.origin)
            .env_remove("CLI_TEST_OTHER_TOKEN")
            .args(args)
            .arg("--json")
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(if refused { 2 } else { 0 }),
            "{output:?}"
        );
        if refused {
            assert_eq!(parse_stdout_json(&output)["type"], "context_mismatch");
        } else {
            assert_eq!(parse_stdout_json(&output), response);
        }
        assert_eq!(api.workflow_requests().len(), index + 1);
        assert_control_request(
            &api.workflow_requests()[index],
            "GET",
            path,
            Value::Null,
            None,
        );
        assert_no_core_effects(temp.path());
    }
    let invalid = managed_cli(temp.path(), &api.origin)
        .args(["history", "--since", "not-a-time", "--json"])
        .output()
        .unwrap();
    assert_eq!(invalid.status.code(), Some(2));
    assert_eq!(parse_stdout_json(&invalid)["type"], "since_invalid");
    api.assert_complete();
}

#[test]
fn managed_plan_and_apply_submit_exact_native_intent_without_waiting() {
    for (arguments, path, expected, body) in [
        (
            vec!["plan", "--rev", MANAGED_REVISION],
            "/v1/clusters/managed-test/plans",
            serde_json::json!({"revision":MANAGED_REVISION}),
            managed_preview("capturing"),
        ),
        (
            vec!["apply", "--plan", "saved-plan"],
            "/v1/clusters/managed-test/deployments",
            serde_json::json!({"preview_id":"saved-plan"}),
            managed_delivery("queued"),
        ),
    ] {
        let temp = tempdir().unwrap();
        write_cluster_config_fixture(temp.path());
        let api = lifecycle_fixture(vec![IntentReply::json(202, body.clone())]);
        write_managed_target(temp.path(), &api.origin);
        let output = output_success(managed_cli(temp.path(), &api.origin).args(arguments).args([
            "--no-wait",
            "--idempotency-key",
            "exact-key",
            "--json",
        ]));
        let mut expected_output = body;
        if path.ends_with("/plans") {
            expected_output["idempotency_key"] = "exact-key".into();
        }
        assert_eq!(parse_stdout_json(&output), expected_output);
        assert!(String::from_utf8_lossy(&output.stderr).contains("exact-key"));
        assert!(!String::from_utf8_lossy(&output.stderr).contains("og_fixture_control"));
        assert_control_request(
            &api.workflow_requests()[0],
            "POST",
            path,
            expected,
            Some("exact-key"),
        );
        api.assert_complete();
        assert_no_core_effects(temp.path());
    }
}

#[test]
#[ignore = "nightly: holds plan and apply replies past the real 10 s control request bound"]
fn managed_plan_and_apply_submissions_wait_until_their_local_deadline() {
    // A submission is answered only after the service's own work, so
    // `--timeout` bounds it, not the bound of an ordinary control call.
    let slow = std::time::Duration::from_millis(10_500);
    for (arguments, path, expected, body, delay, code) in [
        (
            vec!["plan", "--rev", MANAGED_REVISION, "--timeout", "30"],
            "/v1/clusters/managed-test/plans",
            serde_json::json!({"revision":MANAGED_REVISION}),
            managed_preview("ready"),
            slow,
            0,
        ),
        (
            vec![
                "apply",
                "--plan",
                "saved-plan",
                "--no-wait",
                "--timeout",
                "30",
            ],
            "/v1/clusters/managed-test/deployments",
            serde_json::json!({"preview_id":"saved-plan"}),
            managed_delivery("queued"),
            slow,
            0,
        ),
        (
            vec!["plan", "--rev", MANAGED_REVISION, "--timeout", "1"],
            "/v1/clusters/managed-test/plans",
            serde_json::json!({"revision":MANAGED_REVISION}),
            managed_preview("ready"),
            std::time::Duration::from_millis(2_500),
            5,
        ),
    ] {
        let temp = tempdir().unwrap();
        let api = IntentApiFixture::with_session_and_first_reply_delay(
            vec![IntentReply::json(202, body.clone())],
            lifecycle_session("principal-one", "account-one"),
            delay,
        );
        write_managed_target(temp.path(), &api.origin);
        let started = std::time::Instant::now();
        let output = managed_cli(temp.path(), &api.origin)
            .args(&arguments)
            .args(["--idempotency-key", "slow-key", "--json"])
            // The held reply alone outlasts most of the helper's 15 s bound.
            .timeout(std::time::Duration::from_secs(40))
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(code),
            "{arguments:?}: {output:?}"
        );
        let result = parse_stdout_json(&output);
        if code == 0 {
            assert_eq!(result, body);
            assert!(started.elapsed() >= slow);
        } else {
            assert_eq!(result["type"], "wait_timeout");
            assert_eq!(result["submission"]["idempotency_key"], "slow-key");
            assert_eq!(result["submission"]["acceptance"], "unknown");
        }
        assert_control_request(
            &api.workflow_requests()[0],
            "POST",
            path,
            expected,
            Some("slow-key"),
        );
        api.assert_complete();
        assert_no_core_effects(temp.path());
    }
}

#[test]
fn managed_plan_omitted_revision_captures_public_source_head_once() {
    for state in ["ready", "capturing", "failed", "expired"] {
        let temp = tempdir().unwrap();
        let source = serde_json::json!({"data":{"revision":MANAGED_REVISION},"meta":{"cluster_id":"managed-test","incarnation":"inc-one"}});
        let expected = managed_preview(state);
        let api = lifecycle_fixture(vec![
            IntentReply::json(200, source),
            IntentReply::json(200, expected.clone()),
        ]);
        write_managed_target(temp.path(), &api.origin);
        let output = managed_cli(temp.path(), &api.origin)
            .args([
                "plan",
                "--no-wait",
                "--idempotency-key",
                "snapshot",
                "--json",
            ])
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(match state {
                "ready" | "capturing" => 0,
                _ => 1,
            })
        );
        let mut expected = expected;
        if state == "capturing" {
            expected["idempotency_key"] = "snapshot".into();
        }
        assert_eq!(parse_stdout_json(&output), expected);
        assert_control_request(
            &api.workflow_requests()[0],
            "GET",
            "/v1/clusters/managed-test/config",
            Value::Null,
            None,
        );
        assert_control_request(
            &api.workflow_requests()[1],
            "POST",
            "/v1/clusters/managed-test/plans",
            serde_json::json!({"revision":MANAGED_REVISION}),
            Some("snapshot"),
        );
        api.assert_complete();
        assert_no_core_effects(temp.path());
    }
}

#[test]
fn managed_plan_replay_reads_only_the_original_authorized_preview() {
    for case in [
        "ready",
        "denied",
        "other-id",
        "other-revision",
        "other-deadline",
        "missing-plan",
    ] {
        let temp = tempdir().unwrap();
        let mut accepted = managed_preview("ready");
        accepted["data"]
            .as_object_mut()
            .unwrap()
            .remove("native_plan");
        let mut observed = managed_preview("ready");
        let (status, exit) = match case {
            "denied" => {
                observed = serde_json::json!({"type":"native_authorization_denied","detail":"Current policy denies this preview"});
                (403, 2)
            }
            "other-id" => {
                observed["data"]["preview_id"] = "another-preview".into();
                (200, 2)
            }
            "other-revision" => {
                observed["data"]["revision"] = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into();
                (200, 2)
            }
            "other-deadline" => {
                observed["data"]["first_attempt_deadline"] = "2026-10-30T00:45:57Z".into();
                (200, 2)
            }
            "missing-plan" => {
                observed["data"]
                    .as_object_mut()
                    .unwrap()
                    .remove("native_plan");
                (200, 1)
            }
            _ => (200, 0),
        };
        let api = lifecycle_fixture(vec![
            IntentReply::json(200, accepted),
            IntentReply::json(status, observed.clone()),
        ]);
        write_managed_target(temp.path(), &api.origin);
        let output = managed_cli(temp.path(), &api.origin)
            .args([
                "plan",
                "--rev",
                MANAGED_REVISION,
                "--idempotency-key",
                "original-plan-key",
                "--json",
            ])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(exit), "{case}: {output:?}");
        let body = parse_stdout_json(&output);
        if exit == 0 {
            assert_eq!(body, observed);
        } else {
            assert_eq!(body["accepted_preview"]["preview_id"], "saved-plan");
            assert_eq!(body["accepted_preview"]["revision"], MANAGED_REVISION);
            assert_eq!(body["idempotency_key"], "original-plan-key");
            assert_eq!(
                body["type"],
                match case {
                    "denied" => "native_authorization_denied",
                    "missing-plan" => "api_response_invalid",
                    _ => "context_mismatch",
                }
            );
        }
        assert_control_request(
            &api.workflow_requests()[0],
            "POST",
            "/v1/clusters/managed-test/plans",
            serde_json::json!({"revision":MANAGED_REVISION}),
            Some("original-plan-key"),
        );
        assert_control_request(
            &api.workflow_requests()[1],
            "GET",
            "/v1/clusters/managed-test/plans/saved-plan",
            Value::Null,
            None,
        );
        api.assert_complete();
        assert_no_core_effects(temp.path());
    }
}

#[test]
#[ignore = "nightly: real 2 s delivery polling and a 1 s wait deadline"]
fn managed_plan_and_apply_poll_original_identity_without_resubmission_or_cancellation() {
    for (verb, selector, selected, queued, complete, path, lookup, request) in [
        (
            "plan",
            "--rev",
            MANAGED_REVISION,
            managed_preview("capturing"),
            managed_preview("ready"),
            "/v1/clusters/managed-test/plans",
            "/v1/clusters/managed-test/plans/saved-plan",
            serde_json::json!({"revision":MANAGED_REVISION}),
        ),
        (
            "apply",
            "--plan",
            "saved-plan",
            managed_delivery("queued"),
            managed_complete(true, true, "archived"),
            "/v1/clusters/managed-test/deployments",
            "/v1/clusters/managed-test/deployments/delivery-one",
            serde_json::json!({"preview_id":"saved-plan"}),
        ),
    ] {
        for outcome in ["ready", "timeout", "failed", "expired", "unavailable"] {
            if verb == "apply" && !matches!(outcome, "ready" | "timeout") {
                continue;
            }
            let timeout = outcome == "timeout";
            let terminal_failure = matches!(outcome, "failed" | "expired");
            let mut complete = complete.clone();
            if terminal_failure {
                complete = managed_preview(outcome);
                complete["data"]["failure_code"] = format!("preview_{outcome}").into();
            }
            let temp = tempdir().unwrap();
            let mut replies = if timeout {
                vec![IntentReply::json(202, queued.clone())]
            } else {
                vec![
                    IntentReply::json(202, queued.clone()),
                    IntentReply::json(200, complete.clone()),
                ]
            };
            if outcome == "unavailable" {
                replies.insert(
                    1,
                    IntentReply::json(
                        503,
                        serde_json::json!({"type":"unavailable","detail":"retry this read"}),
                    ),
                );
            }
            let api = lifecycle_fixture(replies);
            write_managed_target(temp.path(), &api.origin);
            let output = managed_cli(temp.path(), &api.origin)
                .args([
                    verb,
                    selector,
                    selected,
                    "--timeout",
                    if timeout { "1" } else { "10" },
                    "--idempotency-key",
                    "poll-key",
                    "--json",
                ])
                .output()
                .unwrap();
            assert_eq!(
                output.status.code(),
                Some(if timeout {
                    5
                } else if terminal_failure {
                    1
                } else {
                    0
                }),
                "{output:?}"
            );
            let mut expected = if timeout {
                queued.clone()
            } else {
                complete.clone()
            };
            if timeout && verb == "plan" {
                expected["idempotency_key"] = "poll-key".into();
            }
            assert_eq!(parse_stdout_json(&output), expected);
            if timeout {
                assert!(
                    String::from_utf8_lossy(&output.stderr).contains(if verb == "plan" {
                        "--idempotency-key KEY --target NAME"
                    } else {
                        "cluster status delivery-one --target NAME"
                    })
                );
            }
            if terminal_failure {
                assert!(
                    String::from_utf8_lossy(&output.stderr).contains(&format!("preview_{outcome}"))
                );
            }
            assert_control_request(
                &api.workflow_requests()[0],
                "POST",
                path,
                request.clone(),
                Some("poll-key"),
            );
            for observation in api.workflow_requests().iter().skip(1) {
                assert_control_request(observation, "GET", lookup, Value::Null, None);
            }
            api.assert_complete();
            assert_no_core_effects(temp.path());
        }
    }
}

#[test]
#[ignore = "nightly: real 1 s native-outcome wait deadlines"]
fn managed_native_outcomes_preserve_activation_archive_and_uncertainty() {
    let mut refused = managed_delivery("dispatched");
    refused["data"]["native_result_status"] = serde_json::json!("refused");
    let mut blocked = managed_delivery("dispatch_unknown");
    blocked["data"]["observation"] =
        serde_json::json!({"state":"observation_blocked","reason":"native_authorization_denied"});
    let mut unavailable = managed_delivery("dispatch_unknown");
    unavailable["data"]["observation"] = serde_json::json!({"state":"observation_blocked","reason":"native_observation_unavailable"});
    let mut historical = managed_complete(true, false, "archived");
    historical["data"]["observation"] = serde_json::json!({"state":"archived","historical":true,"native_result":{"id":"ledger:1:nonce","converged":true}});
    let mut outstanding = managed_delivery("dispatched");
    outstanding["data"]["observation"] = serde_json::json!({"state":"observed","native":{"deployment":{"status":"outstanding","id":"ledger:1:nonce","input_digest":"digest","graphs":{}},"active":false,"in_progress":false}});
    let unknowns = ["not_recorded", "result_expired", "identity_mismatch", "different_ledger"].map(|status| {
        let mut body = managed_delivery("dispatch_unknown");
        body["data"]["observation"] = serde_json::json!({"state":"unknown","lookup":{"status":status},"active":false,"in_progress":false,"historical":false});
        (body, 5)
    });
    for (body, code) in [
        (managed_complete(true, true, "archived"), 0),
        (managed_complete(false, false, "archived"), 1),
        (managed_complete(true, false, "archived"), 5),
        (managed_complete(true, true, "archive_blocked"), 5),
        (managed_complete(true, true, "pending"), 5),
        (managed_delivery("dispatch_unknown"), 5),
        (managed_delivery("expired"), 1),
        (managed_delivery("cancelled"), 1),
        (unavailable, 5),
        (historical, 5),
        (blocked, 2),
        (outstanding, 5),
        (refused, 2),
    ]
    .into_iter()
    .chain(unknowns)
    {
        let temp = tempdir().unwrap();
        let api = lifecycle_fixture(vec![IntentReply::json(200, body.clone())]);
        write_managed_target(temp.path(), &api.origin);
        let output = managed_cli(temp.path(), &api.origin)
            .args([
                "status",
                "delivery-one",
                "--wait",
                "--timeout",
                "1",
                "--json",
            ])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(code), "{body}: {output:?}");
        assert_eq!(parse_stdout_json(&output), body);
        assert_control_request(
            &api.workflow_requests()[0],
            "GET",
            "/v1/clusters/managed-test/deployments/delivery-one",
            Value::Null,
            None,
        );
        api.assert_complete();
        assert_no_core_effects(temp.path());
    }
}

#[test]
fn managed_current_policy_and_stale_preview_refusals_never_submit_again() {
    for (status, kind, args) in [
        (
            403,
            "native_authorization_denied",
            vec!["plan", "--rev", MANAGED_REVISION],
        ),
        (
            409,
            "native_busy_or_stale",
            vec!["apply", "--plan", "saved-plan"],
        ),
        (
            403,
            "native_authorization_denied",
            vec!["apply", "--plan", "saved-plan"],
        ),
    ] {
        let temp = tempdir().unwrap();
        let problem = serde_json::json!({"type":kind,"status":status,"detail":"current native authority refused"});
        let api = lifecycle_fixture(vec![IntentReply::json(status, problem.clone())]);
        write_managed_target(temp.path(), &api.origin);
        let output = managed_cli(temp.path(), &api.origin)
            .args(args)
            .arg("--json")
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2));
        assert_eq!(parse_stdout_json(&output), problem);
        api.assert_complete();
        assert_no_core_effects(temp.path());
    }
}

#[test]
#[ignore = "nightly: four real 2 s delivery polling intervals"]
fn managed_poll_identity_mismatch_retains_original_delivery_and_native_ids() {
    for pointer in [
        "/data/deployment_id",
        "/data/native_deployment_id",
        "/data/preview_id",
        "/data/observation/native/deployment/result/id",
    ] {
        let temp = tempdir().unwrap();
        let queued = managed_delivery("queued");
        let mut changed = managed_complete(true, true, "archived");
        *changed.pointer_mut(pointer).unwrap() = serde_json::json!("foreign");
        let api = lifecycle_fixture(vec![
            IntentReply::json(202, queued),
            IntentReply::json(200, changed),
        ]);
        write_managed_target(temp.path(), &api.origin);
        let output = managed_cli(temp.path(), &api.origin)
            .args(["apply", "--plan", "saved-plan", "--json"])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        let problem = parse_stdout_json(&output);
        assert_eq!(problem["type"], "context_mismatch");
        assert_eq!(
            problem["accepted_deployment"]["deployment_id"],
            "delivery-one"
        );
        assert_eq!(
            problem["accepted_deployment"]["native_deployment_id"],
            "ledger:1:nonce"
        );
        assert_eq!(
            api.workflow_requests()
                .iter()
                .filter(|r| r.method == "POST")
                .count(),
            1
        );
        api.assert_complete();
        assert_no_core_effects(temp.path());
    }
}

#[test]
fn managed_lost_submission_retains_key_without_effect_retry() {
    let temp = tempdir().unwrap();
    let api = lifecycle_fixture(vec![IntentReply {
        status: 202,
        headers: vec![],
        body: b"{".to_vec(),
    }]);
    write_managed_target(temp.path(), &api.origin);
    let output = managed_cli(temp.path(), &api.origin)
        .args([
            "apply",
            "--plan",
            "saved-plan",
            "--idempotency-key",
            "original-key",
            "--json",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    let result = parse_stdout_json(&output);
    assert_eq!(result["submission"]["idempotency_key"], "original-key");
    assert_eq!(result["submission"]["request"]["preview_id"], "saved-plan");
    assert_eq!(result["submission"]["acceptance"], "unknown");
    api.assert_complete();
    assert_no_core_effects(temp.path());
}

#[test]
fn managed_folder_context_is_inert_and_missing_target_never_falls_back() {
    let temp = tempdir().unwrap();
    let api = lifecycle_fixture(vec![]);
    write_cluster_config_fixture(temp.path());
    fs::create_dir(temp.path().join(".omnigraph")).unwrap();
    fs::write(temp.path().join(".omnigraph/context"), "malformed").unwrap();
    for verb in ["plan", "apply", "status"] {
        let output = output_failure(cli().current_dir(temp.path()).args(["cluster", verb]));
        assert!(String::from_utf8_lossy(&output.stderr).contains("target"));
    }
    let preview = cluster_json(temp.path(), "plan");
    assert_eq!(preview["ok"], true);
    let applied = apply_cluster_fixture(temp.path());
    assert_eq!(applied["status"], "complete");
    assert_eq!(
        fs::read(temp.path().join(".omnigraph/context")).unwrap(),
        b"malformed"
    );
    assert!(api.requests().is_empty());
}

#[test]
fn managed_cancel_uses_exact_cluster_scope_and_refuses_foreign_response() {
    let temp = tempdir().unwrap();
    let mut foreign = managed_delivery("cancelled");
    foreign["meta"]["cluster_id"] = serde_json::json!("another-cluster");
    let api = lifecycle_fixture(vec![IntentReply::json(200, foreign)]);
    write_managed_target(temp.path(), &api.origin);
    let output = managed_cli(temp.path(), &api.origin)
        .args(["cancel", "delivery-one", "--json"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(parse_stdout_json(&output)["type"], "context_mismatch");
    assert_control_request(
        &api.workflow_requests()[0],
        "POST",
        "/v1/clusters/managed-test/deployments/delivery-one:cancel",
        Value::Null,
        None,
    );
    api.assert_complete();
    assert_no_core_effects(temp.path());
}

#[test]
fn managed_cancel_is_idempotent_and_cannot_cancel_attempted_native_work() {
    let temp = tempdir().unwrap();
    let cancelled = managed_delivery("cancelled");
    let problem = serde_json::json!({"type":"native_cancellation_too_late","status":409,"detail":"an attempt may have reached the native server"});
    let api = lifecycle_fixture(vec![
        IntentReply::json(200, cancelled.clone()),
        IntentReply::json(200, cancelled.clone()),
        IntentReply::json(409, problem.clone()),
    ]);
    write_managed_target(temp.path(), &api.origin);
    for (expected, code) in [(cancelled.clone(), 0), (cancelled, 0), (problem, 2)] {
        let output = managed_cli(temp.path(), &api.origin)
            .args(["cancel", "delivery-one", "--json"])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(code));
        let mut expected = expected;
        if code == 2 {
            expected["requested_deployment_id"] = serde_json::json!("delivery-one");
        }
        assert_eq!(parse_stdout_json(&output), expected);
    }
    for request in api.workflow_requests() {
        assert_control_request(
            &request,
            "POST",
            "/v1/clusters/managed-test/deployments/delivery-one:cancel",
            Value::Null,
            None,
        );
    }
    api.assert_complete();
    assert_no_core_effects(temp.path());
}

#[test]
fn managed_redirect_and_oversized_reply_fail_without_following_or_core_effects() {
    let redirect_target = lifecycle_fixture(vec![]);
    for (headers, status, expected) in [
        (
            vec![(
                "Location".to_string(),
                format!("{}/must-not-receive-token", redirect_target.origin),
            )],
            302,
            "api_redirect_refused",
        ),
        (
            vec![(
                "Content-Length".to_string(),
                (8 * 1024 * 1024 + 1).to_string(),
            )],
            200,
            "api_response_too_large",
        ),
    ] {
        let temp = tempdir().unwrap();
        write_cluster_config_fixture(temp.path());
        let api = lifecycle_fixture(vec![IntentReply {
            status,
            headers,
            body: vec![],
        }]);
        write_managed_target(temp.path(), &api.origin);
        let output = managed_cli(temp.path(), &api.origin)
            .args(["apply", "--plan", "saved-plan", "--json"])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert_eq!(parse_stdout_json(&output)["type"], expected);
        assert_eq!(api.workflow_requests().len(), 1);
        assert_no_core_effects(temp.path());
    }
    assert!(redirect_target.requests().is_empty());
}

#[test]
fn managed_auth_selector_and_api_down_never_open_core() {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    let api = lifecycle_fixture(vec![]);
    write_managed_target(temp.path(), &api.origin);
    let mismatch = managed_cli(temp.path(), &api.origin)
        .args(["--auth", "unknown-profile"])
        .args(["apply", "--plan", "saved-plan", "--json"])
        .output()
        .unwrap();
    assert_eq!(mismatch.status.code(), Some(64), "{mismatch:?}");
    assert!(mismatch.stdout.is_empty(), "{mismatch:?}");
    assert!(
        String::from_utf8_lossy(&mismatch.stderr).contains("unexpected argument '--auth'"),
        "{mismatch:?}"
    );
    assert!(api.requests().is_empty());
    assert_no_core_effects(temp.path());
    let origin = api.origin.clone();
    drop(api);
    let outage = managed_cli(temp.path(), &origin)
        .args(["apply", "--plan", "saved-plan", "--json"])
        .output()
        .unwrap();
    assert_eq!(outage.status.code(), Some(1));
    assert_eq!(parse_stdout_json(&outage)["type"], "transport_failed");
    assert_no_core_effects(temp.path());
}

#[test]
fn cluster_validate_config_success() {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());

    let output = output_success(
        cli()
            .arg("cluster")
            .arg("validate")
            .arg("--config")
            .arg(temp.path()),
    );
    let stdout = stdout_string(&output);
    assert!(stdout.contains("cluster config valid"), "{stdout}");
}

#[test]
fn cluster_validate_rejects_semantically_invalid_policy() {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    fs::write(
        temp.path().join("base.policy.yaml"),
        r#"
version: 1
groups:
  team: [act-andrew]
rules:
  - id: invalid-invoke-scope
    allow:
      actors: { group: team }
      actions: [invoke_query]
      branch_scope: any
"#,
    )
    .unwrap();

    let output = output_failure(
        cli()
            .arg("cluster")
            .arg("validate")
            .arg("--config")
            .arg(temp.path()),
    );
    let stdout = stdout_string(&output);
    assert!(
        stdout.contains("ERROR policy_invalid policies.base.file"),
        "{stdout}"
    );
    assert!(
        stdout.contains("branch_scope") && stdout.contains("invoke_query"),
        "{stdout}"
    );
}

#[test]
fn cluster_validate_rejects_policy_binding_kind_mismatch() {
    for (applies_to, action, scope, expected_kind) in [
        ("knowledge", "graph_list", "", "server-scoped"),
        ("cluster", "read", "      branch_scope: any\n", "per-graph"),
    ] {
        let temp = tempdir().unwrap();
        write_cluster_config_fixture(temp.path());
        let config_path = temp.path().join("cluster.yaml");
        let config = fs::read_to_string(&config_path).unwrap().replace(
            "applies_to: [knowledge]",
            &format!("applies_to: [{applies_to}]"),
        );
        fs::write(config_path, config).unwrap();
        fs::write(
            temp.path().join("base.policy.yaml"),
            format!(
                r#"
version: 1
groups:
  team: [act-andrew]
rules:
  - id: wrong-kind
    allow:
      actors: {{ group: team }}
      actions: [{action}]
{scope}"#
            ),
        )
        .unwrap();

        let output = output_failure(
            cli()
                .arg("cluster")
                .arg("validate")
                .arg("--config")
                .arg(temp.path()),
        );
        let stdout = stdout_string(&output);
        assert!(
            stdout.contains("ERROR policy_invalid policies.base.file"),
            "{stdout}"
        );
        assert!(
            stdout.contains(expected_kind) && stdout.contains(action),
            "{stdout}"
        );
    }

    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    let config_path = temp.path().join("cluster.yaml");
    let config = fs::read_to_string(&config_path).unwrap().replace(
        "applies_to: [knowledge]",
        "applies_to: [cluster, knowledge]",
    );
    fs::write(config_path, config).unwrap();
    let output = output_failure(
        cli()
            .arg("cluster")
            .arg("validate")
            .arg("--config")
            .arg(temp.path()),
    );
    let stdout = stdout_string(&output);
    assert!(
        stdout.contains("ERROR policy_mixed_binding_kinds policies.base.applies_to"),
        "{stdout}"
    );
}

#[test]
fn cluster_validate_json_is_stable() {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());

    let json = parse_stdout_json(&output_success(
        cli()
            .arg("cluster")
            .arg("validate")
            .arg("--config")
            .arg(temp.path())
            .arg("--json"),
    ));
    assert_eq!(json["ok"], true);
    assert!(json["resource_digests"]["graph.knowledge"].is_string());
    assert!(json["resource_digests"]["query.knowledge.find_person"].is_string());
    assert_eq!(json["dependencies"][0]["from"], "policy.base");
    assert_eq!(json["dependencies"][0]["to"], "graph.knowledge");
}

#[test]
fn cluster_plan_json_reads_inferred_local_state() {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    apply_cluster_fixture(temp.path());
    fs::write(temp.path().join("people.gq"),
        "query find_person($name: String) { match { $p: Person { name: $name } } return { $p.name } }").unwrap();
    let json = cluster_json(temp.path(), "plan");
    assert_eq!(json["ok"], true);
    assert_eq!(json["state_observations"]["state_found"], true);
    assert!(
        json["changes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|change| change["resource"] == "query.knowledge.find_person"
                && change["operation"] == "update"),
        "{json}"
    );
}

#[test]
fn cluster_status_json_reports_missing_state() {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    let output = output_failure(
        cli()
            .args(["cluster", "status", "--target"])
            .arg(temp.path())
            .arg("--json"),
    );
    assert_eq!(
        parse_stdout_json(&output)["diagnostics"][0]["code"],
        "state_missing"
    );
    assert!(!temp.path().join("__cluster/state.json").exists());
}

#[test]
fn cluster_status_json_reports_applied_revision_and_exact_lock() {
    let temp = applied_knowledge_cluster();
    write_cluster_lock(temp.path(), "held-lock", "refresh");
    let state: Value =
        serde_json::from_slice(&fs::read(temp.path().join("__cluster/state.json")).unwrap())
            .unwrap();
    fs::remove_file(temp.path().join("cluster.yaml")).unwrap();
    let output = output_success(
        cli()
            .args(["cluster", "status", "--target"])
            .arg(temp.path())
            .arg("--json"),
    );
    let json = parse_stdout_json(&output);
    assert_eq!(json["lock_id"], "held-lock");
    assert_eq!(json["state_revision"], state["state_revision"]);
    assert_eq!(
        json["result_revision"],
        state["applied_revision"]["result_revision"]
    );
    assert_eq!(json["next_sequence"], state["next_sequence"]);
}

#[test]
fn cluster_plan_json_includes_state_cas_revision_and_lock_observation() {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    apply_cluster_fixture(temp.path());
    let state_path = temp.path().join("__cluster/state.json");
    let before = fs::read(&state_path).unwrap();
    let state: Value = serde_json::from_slice(&before).unwrap();
    let json = cluster_json(temp.path(), "plan");
    assert_eq!(json["ok"], true);
    assert_eq!(
        json["state_observations"]["state_revision"],
        state["state_revision"]
    );
    assert!(
        json["state_observations"]["state_cas"]
            .as_str()
            .unwrap()
            .starts_with("sha256:")
    );
    assert_eq!(json["state_observations"]["locked"], false);
    assert!(!temp.path().join("__cluster/lock.json").exists());
    assert_eq!(fs::read(&state_path).unwrap(), before);
}

#[test]
fn cluster_plan_observes_an_existing_lock() {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    write_cluster_lock(temp.path(), "held-lock", "plan");

    let output = output_success(
        cli()
            .arg("cluster")
            .arg("plan")
            .arg("--target")
            .arg(temp.path())
            .arg("--config")
            .arg(temp.path())
            .arg("--json"),
    );
    let json = parse_stdout_json(&output);
    assert_eq!(json["ok"], true);
    assert_eq!(json["state_observations"]["locked"], true);
    assert_eq!(json["state_observations"]["lock_acquired"], false);
    assert_eq!(json["state_observations"]["lock_id"], "held-lock");
    assert_eq!(json["state_observations"]["lock_operation"], "plan");
    assert_eq!(json["state_observations"]["lock_pid"], 123);
    assert_eq!(
        json["state_observations"]["lock_created_at"],
        "1970-01-01T00:00:00Z"
    );
    assert!(json["state_observations"]["lock_age_seconds"].is_number());
    assert_eq!(json["authority"], "observed");
    assert!(temp.path().join("__cluster/lock.json").exists());
}

#[test]
fn cluster_force_unlock_json_removes_lock() {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    write_cluster_lock(temp.path(), "held-lock", "plan");

    let json = parse_stdout_json(&output_success(
        cli()
            .arg("cluster")
            .arg("force-unlock")
            .arg("held-lock")
            .arg("--target")
            .arg(temp.path())
            .arg("--json"),
    ));
    assert_eq!(json["unlocked"], true);
    assert_eq!(json["lock_id"], "held-lock");
    assert!(!temp.path().join("__cluster/lock.json").exists());
}

#[test]
fn cluster_force_unlock_wrong_id_exits_nonzero() {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    write_cluster_lock(temp.path(), "held-lock", "plan");
    let lock_path = temp.path().join("__cluster/lock.json");
    let before = fs::read(&lock_path).unwrap();

    let json = parse_stdout_json(&output_failure(
        cli()
            .arg("cluster")
            .arg("force-unlock")
            .arg("other-lock")
            .arg("--target")
            .arg(temp.path())
            .arg("--json"),
    ));
    assert_eq!(json["ok"], false);
    assert!(
        json["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .any(|diagnostic| diagnostic["code"] == "state_lock_id_mismatch")
    );
    assert_eq!(fs::read(&lock_path).unwrap(), before);
}

#[test]
fn cluster_plan_succeeds_before_and_after_force_unlock() {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    write_cluster_lock(temp.path(), "held-lock", "plan");

    let locked = parse_stdout_json(&output_success(
        cli()
            .arg("cluster")
            .arg("plan")
            .arg("--target")
            .arg(temp.path())
            .arg("--config")
            .arg(temp.path())
            .arg("--json"),
    ));
    assert_eq!(locked["ok"], true);
    assert_eq!(locked["state_observations"]["lock_id"], "held-lock");

    let unlocked = parse_stdout_json(&output_success(
        cli()
            .arg("cluster")
            .arg("force-unlock")
            .arg("held-lock")
            .arg("--target")
            .arg(temp.path())
            .arg("--json"),
    ));
    assert_eq!(unlocked["unlocked"], true);

    let planned = parse_stdout_json(&output_success(
        cli()
            .arg("cluster")
            .arg("plan")
            .arg("--target")
            .arg(temp.path())
            .arg("--config")
            .arg(temp.path())
            .arg("--json"),
    ));
    assert_eq!(planned["ok"], true);
}

#[test]
fn cluster_validate_invalid_config_exits_nonzero() {
    let temp = tempdir().unwrap();
    fs::write(
        temp.path().join("cluster.yaml"),
        "version: 1\ngraphs: {}\npipelines: {}\n",
    )
    .unwrap();

    let output = output_failure(
        cli()
            .arg("cluster")
            .arg("validate")
            .arg("--config")
            .arg(temp.path()),
    );
    let stdout = stdout_string(&output);
    assert!(stdout.contains("future_phase_field"), "{stdout}");
}

#[test]
fn cluster_apply_json_applies_query_and_policy() {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    let validate = cluster_json(temp.path(), "validate");
    let json = apply_cluster_fixture(temp.path());
    assert_eq!(json["result"]["graphs"]["knowledge"]["outcome"], "created");
    let state: Value =
        serde_json::from_slice(&fs::read(temp.path().join("__cluster/state.json")).unwrap())
            .unwrap();
    assert_eq!(state["version"], 5);
    assert!(state["admission_stamp"]["generation"].as_u64().unwrap() > 0);
    for resource in ["query.knowledge.find_person", "policy.base"] {
        assert_eq!(
            state["applied_revision"]["resources"][resource]["digest"],
            validate["resource_digests"][resource]
        );
    }
    let query_digest = validate["resource_digests"]["query.knowledge.find_person"]
        .as_str()
        .unwrap();
    assert!(
        temp.path()
            .join("__cluster/resources/query/knowledge/find_person")
            .join(format!("{query_digest}.gq"))
            .exists()
    );
}

#[test]
fn cluster_apply_bootstraps_stamped_ledger_and_releases_its_lock_issue_1359() {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    let output = output_success(
        cli()
            .arg("--target")
            .arg(temp.path())
            .args(["cluster", "apply", "--config"])
            .arg(temp.path())
            .arg("--json"),
    );
    let receipt = parse_stdout_json(&output);
    assert_eq!(receipt["status"], "complete");
    assert_eq!(receipt["result"]["converged"], true);
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(receipt["result"]["id"].as_str().unwrap())
    );
    assert!(
        applied_graph_path(temp.path(), "knowledge")
            .join("__manifest")
            .exists()
    );
    // The stderr custody line named the lock; the converged apply released it,
    // so the first server needs no force-unlock.
    assert!(String::from_utf8_lossy(&output.stderr).contains("Admission lock: "));
    assert!(!temp.path().join("__cluster/lock.json").exists());
    let status = parse_stdout_json(&output_success(
        cli()
            .arg("--target")
            .arg(temp.path())
            .args(["cluster", "status", "--json"]),
    ));
    assert!(status["lock_id"].is_null(), "{status}");
}

#[test]
fn cluster_apply_locked_exits_nonzero() {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    apply_cluster_fixture(temp.path());
    let before = fs::read(temp.path().join("__cluster/state.json")).unwrap();
    write_cluster_lock(temp.path(), "held-lock", "plan");
    let output = output_failure(
        cli()
            .arg("--target")
            .arg(temp.path())
            .args(["cluster", "apply", "--config"])
            .arg(temp.path())
            .arg("--json"),
    );
    assert_eq!(
        parse_stdout_json(&output)["diagnostics"][0]["code"],
        "state_lock_held"
    );
    assert_eq!(
        fs::read(temp.path().join("__cluster/state.json")).unwrap(),
        before
    );
    assert!(temp.path().join("__cluster/lock.json").exists());
}

#[test]
fn cluster_apply_uses_explicit_actor_with_version1_operator_home() {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    let operator_home = tempdir().unwrap();
    fs::write(operator_home.path().join("config.yaml"), "version: 1\n").unwrap();
    for (extra, expected) in [
        (vec!["--as", "act-operator"], "act-operator"),
        (vec!["--as", "andrew"], "andrew"),
    ] {
        let output = output_success(
            cli()
                .current_dir(temp.path())
                .env("OMNIGRAPH_HOME", operator_home.path())
                .args(extra)
                .arg("--target")
                .arg(temp.path())
                .args(["cluster", "apply", "--config"])
                .arg(temp.path())
                .arg("--json"),
        );
        let receipt = parse_stdout_json(&output);
        assert_eq!(
            receipt["result"]["authority"]["actor"], expected,
            "{receipt}"
        );
        unlock_cluster_fixture(temp.path());
    }
}

#[test]
fn cluster_commands_ignore_legacy_omnigraph_yaml() {
    // RFC-011: the CLI never reads omnigraph.yaml for cluster commands — a
    // present (even malformed) legacy file is inert. No actor is inferred.
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    fs::write(temp.path().join("omnigraph.yaml"), "{{{{ not yaml").unwrap();

    for command in ["validate", "plan"] {
        let mut invocation = cli();
        invocation
            .current_dir(temp.path())
            .args(["cluster", command, "--config"])
            .arg(temp.path())
            .arg("--json");
        if command == "plan" {
            invocation.arg("--target").arg(temp.path());
        }
        let output = invocation.output().unwrap();
        assert!(output.status.success(), "{output:?}");
        assert!(!String::from_utf8_lossy(&output.stderr).contains("omnigraph.yaml"));
    }
    // Bootstrap apply (no --as, no operator config): the legacy file is never
    // loaded and the no-actor apply succeeds (actor defaults to none).
    let output = cli()
        .current_dir(temp.path())
        .arg("--target")
        .arg(temp.path())
        .args(["cluster", "apply", "--config"])
        .arg(temp.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "cluster apply affected by malformed omnigraph.yaml: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn cluster_commands_ignore_conflicting_local_config() {
    let baseline = tempdir().unwrap();
    write_cluster_config_fixture(baseline.path());
    let with_config = tempdir().unwrap();
    write_cluster_config_fixture(with_config.path());
    fs::write(
        with_config.path().join("omnigraph.yaml"),
        r#"
server:
  bind: 0.0.0.0:9999
graphs:
  phantom:
    uri: ./phantom.omni
"#,
    )
    .unwrap();

    let validate = |dir: &std::path::Path| {
        let output = cli()
            .current_dir(dir)
            .arg("cluster")
            .arg("validate")
            .arg("--config")
            .arg(dir)
            .arg("--json")
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        serde_json::from_str::<serde_json::Value>(String::from_utf8_lossy(&output.stdout).trim())
            .unwrap()
    };
    let (a, b) = (validate(baseline.path()), validate(with_config.path()));
    // Compare the path-free invariants (paths embed each tempdir).
    for key in ["ok", "diagnostics", "resource_digests", "dependencies"] {
        assert_eq!(
            a[key], b[key],
            "conflicting omnigraph.yaml leaked into cluster validate ({key})"
        );
    }
    let leaked = b.to_string();
    assert!(
        !leaked.contains("phantom") && !leaked.contains("9999"),
        "{leaked}"
    );
}

// ── RFC-010 Slice 3: cluster-managed maintenance addressing + init signpost ──

/// Stand up an applied, served cluster with the `knowledge` graph and return
/// its directory guard. Uses the production ledger bootstrap and releases its completed fixture owner.
fn applied_knowledge_cluster() -> tempfile::TempDir {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    apply_cluster_fixture(temp.path());
    temp
}

#[test]
fn direct_maintenance_requires_branch_claim_permission_issue_1528() {
    let temp = converged_policy_cluster(
        "knowledge",
        Some(
            r#"version: 1
groups:
  operators: [act-operator, act-cluster-test]
  claimers: [act-claim-only, act-cluster-test]
rules:
  - id: operators-maintain
    allow:
      actors: { group: operators }
      actions: [schema_apply, maintain, reclaim]
  - id: claimers-claim
    allow:
      actors: { group: claimers }
      actions: [branch_claim]
      target_branch_scope: any
"#,
        ),
        None,
    );
    let graph = applied_graph_path(temp.path(), "knowledge");
    let initial = main_snapshot(&graph);
    let before = initial.graph_manifest_version();
    // Maintenance permission alone grants neither operation a claim.
    let denied = output_failure(
        cli()
            .args(["index", "build", "--claim", "--target"])
            .arg(temp.path())
            .args(["--graph", "knowledge", "--as", "act-operator"]),
    );
    let message = String::from_utf8_lossy(&denied.stderr);
    assert!(message.contains("branch_claim"), "{denied:?}");
    assert_eq!(manifest_dataset_version(&graph), before);
    unlock_cluster_fixture(temp.path());

    let cleanup = |actor: &str| {
        let mut cmd = cli();
        cmd.args(["cleanup", "--confirm", "--keep", "1", "--target"])
            .arg(temp.path())
            .args(["--graph", "knowledge", "--as", actor]);
        cmd
    };
    let denied = output_failure(cleanup("act-operator").arg("--claim"));
    assert!(
        String::from_utf8_lossy(&denied.stderr).contains("branch_claim"),
        "{denied:?}"
    );
    assert_eq!(manifest_dataset_version(&graph), before);
    unlock_cluster_fixture(temp.path());

    // The takeover has already published when the engine checks reclaim.
    let denied = output_failure(cleanup("act-claim-only").args(["--claim", "--json"]));
    assert_eq!(denied.status.code(), Some(2), "{denied:?}");
    let refusal = parse_stdout_json(&denied);
    assert_eq!(refusal["code"], "forbidden", "{refusal}");
    assert!(
        refusal["error"].as_str().unwrap().contains("reclaim"),
        "{refusal}"
    );
    assert_eq!(
        refusal["disposition"],
        serde_json::json!({"effects": "partial", "action": "refresh"})
    );
    assert_eq!(manifest_dataset_version(&graph), before + 1);
    unlock_cluster_fixture(temp.path());

    // The first authorized cleanup publishes the second claim, then prepares
    // and completes the release. Repeating the same policy adds only a claim.
    let first_release = before + 4;
    for (epoch, version) in [(2, first_release), (3, first_release + 1)] {
        let success = output_success(cleanup("act-cluster-test").args(["--claim", "--json"]));
        let result = parse_stdout_json(&success);
        let datasets = result["datasets"].as_array().unwrap();
        assert!(
            !datasets.is_empty() && datasets.iter().all(|row| row["error"].is_null()),
            "{result}"
        );
        if epoch == 3 {
            assert!(
                datasets
                    .iter()
                    .all(|row| row["old_versions_removed"] == 0 && row["bytes_removed"] == 0),
                "{result}"
            );
        }
        assert_eq!(manifest_dataset_version(&graph), version);
        unlock_cluster_fixture(temp.path());

        let stale = output_failure(cleanup("act-cluster-test").arg("--json"));
        assert_eq!(stale.status.code(), Some(1), "{stale:?}");
        let refusal = parse_stdout_json(&stale);
        assert_eq!(refusal["code"], "writer_fenced", "{refusal}");
        assert_eq!(
            refusal["writer_fenced"],
            serde_json::json!({"current": epoch})
        );
        assert_eq!(
            refusal["disposition"],
            serde_json::json!({"effects": "none", "action": "refresh"})
        );
        assert_eq!(manifest_dataset_version(&graph), version);
        unlock_cluster_fixture(temp.path());
    }

    let final_snapshot = main_snapshot(&graph);
    assert_eq!(final_snapshot.graph_head(None), initial.graph_head(None));
    assert_eq!(
        final_snapshot.datasets().count(),
        initial.datasets().count()
    );
    for entry in initial.datasets() {
        assert!(
            entry.same_registration(final_snapshot.dataset(&entry.type_key).unwrap()),
            "{}",
            entry.type_key
        );
    }
}

/// On a cluster graph `--claim` is a claim of `main`. A direct load that
/// forks its destination takes it for the fork, whose branch row is a
/// publication on `main`, and the branch it creates starts at epoch 0. A
/// load onto a named branch that exists publishes nothing on `main`, so it
/// has nothing to claim and is refused before it claims.
#[test]
fn direct_load_that_forks_its_branch_claims_main_on_a_cluster_graph() {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    fs::write(
        temp.path().join("base.policy.yaml"),
        r#"version: 1
groups:
  operators: [act-cluster-test, act-operator]
  claimers: [act-operator, act-claim-only, act-loader]
  loaders: [act-operator, act-loader]
rules:
  - id: operators
    allow:
      actors: { group: operators }
      actions: [schema_apply, maintain, branch_create, branch_merge, branch_delete]
  - id: claimers
    allow:
      actors: { group: claimers }
      actions: [branch_claim]
  - id: loaders
    allow:
      actors: { group: loaders }
      actions: [change]
"#,
    )
    .unwrap();
    apply_cluster_fixture(temp.path());
    let rows = tempdir().unwrap();
    let data = rows.path().join("row.jsonl");
    fs::write(
        &data,
        "{\"type\": \"Person\", \"data\": {\"name\": \"Eve\"}}\n",
    )
    .unwrap();
    let on_graph = |args: &[&str]| {
        let mut command = cli();
        command
            .args(args)
            .arg("--target")
            .arg(temp.path())
            .args(["--graph", "knowledge"]);
        command
    };
    let direct = |args: &[&str]| {
        let mut command = on_graph(args);
        command.args(["--as", "act-operator"]);
        command
    };
    let epoch_of = |name: &str| {
        let listing = parse_stdout_json(&output_success(&mut on_graph(&[
            "branch",
            "list",
            "--detailed",
            "--json",
        ])));
        listing["details"]
            .as_array()
            .unwrap()
            .iter()
            .find(|branch| branch["name"] == name)
            .map(|branch| branch["writer_epoch"].as_u64().unwrap())
    };
    let data = data.to_str().unwrap();
    let load = ["load", "--mode", "append", "--branch", "scratch", "--json"];
    let fork = [load.as_slice(), &["--from", "main", "--data", data]].concat();

    // An earlier direct owner leaves `main` claimed, as a server does.
    output_success(&mut direct(&["index", "build", "--claim"]));
    unlock_cluster_fixture(temp.path());
    assert_eq!(epoch_of("main"), Some(1));

    for (actor, action) in [
        ("act-claim-only", "change"),
        ("act-loader", "branch_create"),
    ] {
        let denied = output_failure(on_graph(&fork).args(["--claim", "--as", actor]));
        unlock_cluster_fixture(temp.path());
        let refusal = parse_stdout_json(&denied);
        assert_eq!(refusal["code"], "forbidden", "{refusal}");
        assert!(
            refusal["error"]
                .as_str()
                .unwrap()
                .contains(&format!("'{action}'")),
            "{refusal}"
        );
        assert_eq!(refusal["disposition"]["effects"], "none", "{refusal}");
        assert_eq!((epoch_of("main"), epoch_of("scratch")), (Some(1), None));
    }

    let fenced = output_failure(&mut direct(&fork));
    unlock_cluster_fixture(temp.path());
    assert_eq!(parse_stdout_json(&fenced)["code"], "writer_fenced");
    assert_eq!(epoch_of("scratch"), None);

    output_success(direct(&fork).arg("--claim"));
    unlock_cluster_fixture(temp.path());
    assert_eq!((epoch_of("main"), epoch_of("scratch")), (Some(2), Some(0)));

    // Neither loading an existing named branch nor merging main into it
    // can publish a row on main, even with best-effort source deletion.
    for args in [
        [load.as_slice(), &["--data", data]].concat(),
        vec![
            "branch",
            "merge",
            "main",
            "--into",
            "scratch",
            "--delete-branch",
            "--json",
        ],
    ] {
        let refused = output_failure(direct(&args).arg("--claim"));
        unlock_cluster_fixture(temp.path());
        let refusal = parse_stdout_json(&refused);
        assert!(
            refusal["error"].as_str().is_some_and(|error| error
                .contains("explicit takeover of managed branch 'scratch' is unavailable")),
            "{refusal}"
        );
        assert_eq!((epoch_of("main"), epoch_of("scratch")), (Some(2), Some(0)));
    }
}

#[test]
fn optimize_resolves_a_cluster_graph_by_id() {
    let temp = applied_knowledge_cluster();
    // No hand-typed storage path: address the graph by cluster dir + id. The
    // applied policy grants `act-operator` `maintain`.
    let out = output_success(
        cli()
            .arg("optimize")
            .arg("--target")
            .arg(temp.path())
            .arg("--graph")
            .arg("knowledge")
            .args(["--as", "act-operator", "--json"]),
    );
    let payload = parse_stdout_json(&out);
    assert!(
        payload["datasets"].as_array().is_some(),
        "optimize did not run against the resolved cluster graph: {payload}"
    );
}

/// A direct `load csv` whose source lies anywhere inside the cluster's
/// storage root (the graph's own root, the root itself, another graph's root,
/// or the ledger directory) is refused before the command takes the
/// cluster's admission, as `cluster validate` refuses a configured Blob base
/// there: it reports no effects, retains no admission lock, and the graph
/// does not move, so the corrected load is not blocked. `explain load csv`
/// refuses the same sources, and a source outside the cluster root loads.
#[test]
fn load_statement_over_the_cluster_root_is_refused_before_admission() {
    let temp = applied_knowledge_cluster();
    let graph = applied_graph_path(temp.path(), "knowledge");
    let other_graph = temp.path().join("graphs/other.omni");
    fs::create_dir_all(&other_graph).unwrap();
    let version_before = manifest_dataset_version(&graph);
    let run = |statement: String| {
        cli()
            .arg("mutate")
            .arg("--target")
            .arg(temp.path())
            .args(["--graph", "knowledge", "--as", "act-operator", "-e"])
            .arg(statement)
            .arg("--json")
            .output()
            .unwrap()
    };
    let load = |csv_path: &std::path::Path| {
        format!(
            "load csv \"file://{}\" into node:Person mode append header",
            csv_path.display()
        )
    };

    for directory in [
        graph.clone(),
        temp.path().to_path_buf(),
        other_graph.clone(),
        temp.path().join("__cluster"),
    ] {
        let csv_path = directory.join("people.csv");
        fs::write(&csv_path, "name,age\nzed,41\n").unwrap();
        let explain = cli()
            .arg("query")
            .arg("--target")
            .arg(temp.path())
            .args(["--graph", "knowledge", "-e"])
            .arg(format!("explain {}", load(&csv_path)))
            .arg("--json")
            .output()
            .unwrap();
        for output in [run(load(&csv_path)), explain] {
            assert_eq!(output.status.code(), Some(1), "{csv_path:?}: {output:?}");
            let refused = parse_stdout_json(&output);
            assert!(
                refused["error"]
                    .as_str()
                    .unwrap()
                    .contains("overlaps an Omnigraph storage root"),
                "{csv_path:?}: {refused}"
            );
            assert_eq!(
                refused["disposition"],
                serde_json::json!({"effects": "none", "action": "fix"}),
                "{csv_path:?}: {refused}"
            );
            assert!(
                !String::from_utf8_lossy(&output.stderr).contains("cluster admission retained"),
                "{csv_path:?}: {output:?}"
            );
        }
        assert!(!temp.path().join("__cluster/lock.json").exists());
        assert_eq!(manifest_dataset_version(&graph), version_before);
    }

    let outside = tempdir().unwrap();
    let csv_path = outside.path().join("people.csv");
    fs::write(&csv_path, "name,age\nzed,41\n").unwrap();
    let output = run(load(&csv_path));
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        parse_stdout_json(&output)["affected_nodes"],
        1,
        "{output:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn root_admission_blocks_cli_write_and_native_control_doors() {
    let temp = applied_knowledge_cluster();
    let root = format!("file://{}", temp.path().display());
    let owner = omnigraph_cluster::acquire_cluster_admission(
        &root,
        omnigraph_cluster::ClusterAdmissionPurpose::Serve,
    )
    .await
    .unwrap()
    .unwrap();
    let graph = applied_graph_path(temp.path(), "knowledge");
    let before = fs::read(temp.path().join("__cluster/state.json")).unwrap();
    // A write under `--base` builds a read-through adapter, which writes the
    // clone marker, so it must be refused before that adapter is built.
    let clone_base = tempdir().unwrap();
    let base_graph = clone_base.path().join("base.omni");
    init_graph(&base_graph);
    let data = clone_base.path().join("row.jsonl");
    fs::write(
        &data,
        "{\"type\": \"Person\", \"data\": {\"name\": \"Eve\"}}\n",
    )
    .unwrap();
    let (data, base_graph) = (data.to_str().unwrap(), base_graph.to_str().unwrap());
    for args in [
        vec!["optimize", "--json"],
        vec!["cleanup", "--keep", "1", "--confirm", "--json"],
        vec!["branch", "create", "must-not-exist"],
        vec![
            "load", "--data", data, "--mode", "append", "--base", base_graph,
        ],
    ] {
        let output = output_failure(cli().args(&args).arg("--target").arg(&graph).arg("--yes"));
        if args[0] == "cleanup" {
            let refusal = parse_stdout_json(&output);
            assert_eq!(refusal["disposition"]["effects"], "none", "{refusal}");
            assert!(
                refusal["error"]
                    .as_str()
                    .unwrap()
                    .contains("state_lock_held"),
                "{refusal}"
            );
        } else {
            assert!(
                String::from_utf8_lossy(&output.stderr).contains("state_lock_held"),
                "{args:?}: {output:?}"
            );
        }
    }
    assert!(!graph.join("__clone").exists());
    assert_eq!(
        fs::read(temp.path().join("__cluster/state.json")).unwrap(),
        before
    );
    owner.release_after_settlement().await.unwrap();

    // A raw writer can leave text-equal but identity-different schema drift.
    // Read-only opening must reject that state without acquiring a lock.
    let db = omnigraph::db::Omnigraph::open(graph.to_str().unwrap())
        .await
        .unwrap();
    let source = db.schema_source();
    let original_contract = db.schema_contract_digest();
    db.apply_schema("node Person { name: String @key }")
        .await
        .unwrap();
    db.apply_schema(&source).await.unwrap();
    assert_eq!(db.schema_source(), source);
    assert_ne!(db.schema_contract_digest(), original_contract);
    let refused = output_failure(cli().args(["schema", "show", "--target"]).arg(&graph));
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("applied_schema_drift"),
        "{refused:?}"
    );
    assert!(!temp.path().join("__cluster/lock.json").exists());
    assert_eq!(
        fs::read(temp.path().join("__cluster/state.json")).unwrap(),
        before
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_cli_reads_preserve_admission_and_applied_state() {
    let temp = applied_knowledge_cluster();
    let root = format!("file://{}", temp.path().display());
    let graph = applied_graph_path(temp.path(), "knowledge");
    let state_path = temp.path().join("__cluster/state.json");
    let lock_path = temp.path().join("__cluster/lock.json");
    let schema = temp.path().join("people.pg");
    let query = temp.path().join("people.gq");
    for held in [false, true] {
        let owner = if held {
            omnigraph_cluster::acquire_cluster_admission(
                &root,
                omnigraph_cluster::ClusterAdmissionPurpose::Serve,
            )
            .await
            .unwrap()
        } else {
            None
        };
        let before = fs::read(&state_path).unwrap();
        let before_lock = fs::read(&lock_path).ok();
        let mut reads = vec![
            vec!["schema", "show"],
            vec!["schema", "plan", "--schema", schema.to_str().unwrap()],
            vec!["lint", "--query", query.to_str().unwrap()],
            vec!["branch", "list"],
            vec!["commit", "list"],
            vec!["export"],
            vec![
                "query",
                "find_person",
                "--query",
                query.to_str().unwrap(),
                "--params",
                r#"{"name":"Alice"}"#,
            ],
        ];
        for args in &mut reads {
            args.extend(["--target", graph.to_str().unwrap()]);
        }
        reads.push(vec![
            "queries",
            "validate",
            "--target",
            temp.path().to_str().unwrap(),
        ]);
        for args in reads {
            let output = output_success(cli().args(&args));
            assert!(
                !String::from_utf8_lossy(&output.stderr).contains("admission retained"),
                "{args:?}: {output:?}"
            );
            assert_eq!(fs::read(&lock_path).ok(), before_lock, "{args:?}");
            assert_eq!(fs::read(&state_path).unwrap(), before, "{args:?}");
        }
        if let Some(owner) = owner {
            owner.release_after_settlement().await.unwrap();
        }
    }
    // Stored-query validation must not combine an older registry with a newer
    // ledger, and an observation cannot validate another graph's handle.
    let before = fs::read(&state_path).unwrap();
    let snapshot = omnigraph_cluster::read_serving_snapshot_from_storage(&root)
        .await
        .unwrap();
    let authority = omnigraph_cluster::GraphReadAuthority::capture(
        graph.to_str().unwrap(),
        snapshot.state_cas.as_deref(),
    )
    .await
    .unwrap()
    .unwrap();
    let db = omnigraph::db::Omnigraph::open_read_only(graph.to_str().unwrap())
        .await
        .unwrap();
    authority.validate_opened(&db).await.unwrap();
    let mut changed: serde_json::Value = serde_json::from_slice(&before).unwrap();
    changed["state_revision"] = serde_json::json!(changed["state_revision"].as_u64().unwrap() + 1);
    fs::write(&state_path, serde_json::to_vec(&changed).unwrap()).unwrap();
    assert_eq!(
        authority.validate_opened(&db).await.unwrap_err().code,
        "cluster_read_revision_changed"
    );
    assert_eq!(
        omnigraph_cluster::GraphReadAuthority::capture(
            graph.to_str().unwrap(),
            snapshot.state_cas.as_deref(),
        )
        .await
        .unwrap_err()
        .code,
        "cluster_read_revision_changed"
    );
    fs::write(&state_path, &before).unwrap();
    let unrelated = tempdir().unwrap();
    let other = omnigraph::db::Omnigraph::init(
        unrelated.path().to_str().unwrap(),
        &fs::read_to_string(&schema).unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(other.schema_source(), db.schema_source());
    assert_eq!(
        authority.validate_opened(&other).await.unwrap_err().code,
        "cluster_graph_root_mismatch"
    );
    assert!(!lock_path.exists());
    // Reads leave the writer door usable; writers still retain their own lock.
    output_success(
        cli()
            .args([
                "branch",
                "create",
                "after-reads",
                "--as",
                "act-operator",
                "--target",
            ])
            .arg(&graph),
    );
    let previous: Value = serde_json::from_slice(&before).unwrap();
    let mut written: Value = serde_json::from_slice(&fs::read(&state_path).unwrap()).unwrap();
    let lock: Value = serde_json::from_slice(&fs::read(&lock_path).unwrap()).unwrap();
    assert_eq!(written["admission_stamp"]["lock_id"], lock["lock_id"]);
    assert_ne!(
        written["admission_stamp"]["lock_id"],
        previous["admission_stamp"]["lock_id"]
    );
    assert_eq!(
        written["admission_stamp"]["generation"].as_u64(),
        Some(previous["admission_stamp"]["generation"].as_u64().unwrap() + 1)
    );
    written["admission_stamp"] = previous["admission_stamp"].clone();
    assert_eq!(
        written, previous,
        "a graph command changes only the ledger's admission stamp"
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn graph_alias_cannot_bypass_server_admission() {
    let temp = applied_knowledge_cluster();
    let root = format!("file://{}", temp.path().display());
    let owner = omnigraph_cluster::acquire_cluster_admission(
        &root,
        omnigraph_cluster::ClusterAdmissionPurpose::Serve,
    )
    .await
    .unwrap()
    .unwrap();
    let alias_dir = tempdir().unwrap();
    let alias = alias_dir.path().join("arbitrary-name");
    std::os::unix::fs::symlink(applied_graph_path(temp.path(), "knowledge"), &alias).unwrap();
    let before_state = fs::read(temp.path().join("__cluster/state.json")).unwrap();
    let before_lock = fs::read(temp.path().join("__cluster/lock.json")).unwrap();
    output_success(cli().args(["schema", "show", "--target"]).arg(&alias));
    let output = output_failure(
        cli()
            .args(["branch", "create", "blocked", "--target"])
            .arg(&alias),
    );
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("state_lock_held"),
        "{output:?}"
    );
    let unknown = temp
        .path()
        .join("graphs/unknown.01ARZ3NDEKTSV4RRFFQ69G5FAV.omni");
    fs::create_dir(&unknown).unwrap();
    let escaped = temp
        .path()
        .join("graphs/escaped.01ARZ3NDEKTSV4RRFFQ69G5FAV.omni");
    let outside = alias_dir.path().join("outside.omni");
    init_graph(&outside);
    std::os::unix::fs::symlink(&outside, &escaped).unwrap();
    for (graph, code) in [
        (&unknown, "graph_not_applied"),
        (&escaped, "cluster_graph_root_mismatch"),
    ] {
        let output = output_failure(cli().args(["schema", "show", "--target"]).arg(graph));
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(code),
            "{output:?}"
        );
    }
    assert_eq!(
        fs::read(temp.path().join("__cluster/state.json")).unwrap(),
        before_state
    );
    assert_eq!(
        fs::read(temp.path().join("__cluster/lock.json")).unwrap(),
        before_lock
    );
    owner.release_after_settlement().await.unwrap();
}

#[test]
fn optimize_unknown_cluster_graph_id_errors() {
    let temp = applied_knowledge_cluster();
    let out = output_failure(
        cli()
            .arg("optimize")
            .arg("--target")
            .arg(temp.path())
            .arg("--graph")
            .arg("does-not-exist")
            .arg("--json"),
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("is not applied in cluster") && stderr.contains("cluster apply"),
        "expected an unapplied-graph error pointing at cluster apply; got: {stderr}"
    );
}

#[test]
fn optimize_uses_only_an_explicit_or_configured_graph() {
    let temp = applied_knowledge_cluster();
    let refused = output_failure(
        cli()
            .args(["optimize", "--target"])
            .arg(temp.path())
            .arg("--json"),
    );
    assert!(String::from_utf8_lossy(&refused.stderr).contains("graph"));
    let home = tempdir().unwrap();
    fs::write(home.path().join("config.yaml"), format!("version: 1\ntargets:\n  root:\n    kind: direct\n    scope: root\n    uri: file://{}\n    default_graph: knowledge\n", temp.path().display())).unwrap();
    let out = output_success(cli().env("OMNIGRAPH_HOME", home.path()).args([
        "optimize",
        "--target",
        "root",
        "--as",
        "act-operator",
        "--json",
    ]));
    assert!(parse_stdout_json(&out)["datasets"].is_array());
}

/// Stand up an applied cluster with two graphs (`knowledge`, `archive`).
fn applied_two_graph_cluster() -> tempfile::TempDir {
    let temp = tempdir().unwrap();
    let root = temp.path();
    fs::write(
        root.join("people.pg"),
        "node Person {\n  name: String @key\n  age: I32?\n}\n",
    )
    .unwrap();
    fs::write(root.join("base.policy.yaml"), "version: 1\nrules: []\n").unwrap();
    fs::write(
        root.join("cluster.yaml"),
        r#"
version: 1
metadata:
  name: two-graph
state:
  backend: cluster
  lock: true
graphs:
  knowledge:
    schema: ./people.pg
  archive:
    schema: ./people.pg
policies:
  base:
    file: ./base.policy.yaml
    applies_to: [knowledge, archive]
"#,
    )
    .unwrap();
    apply_cluster_fixture(root);
    temp
}

#[test]
fn optimize_on_multi_graph_cluster_requires_a_graph_without_discovery() {
    let temp = applied_two_graph_cluster();
    let operator_home = tempdir().unwrap();
    fs::write(
        operator_home.path().join("config.yaml"),
        serde_json::to_vec(&serde_json::json!({
            "version": 1,
            "targets": {"root": {"kind": "direct", "scope": "root", "uri": url::Url::from_directory_path(temp.path()).unwrap().as_str()}}
        }))
        .unwrap(),
    )
    .unwrap();
    let out = output_failure(
        cli()
            .env("OMNIGRAPH_HOME", operator_home.path())
            .args(["optimize", "--target", "root", "--json"]),
    );
    assert_eq!(out.status.code(), Some(2));
    let refusal = parse_stdout_json(&out);
    assert_eq!(refusal["code"], "target_incompatible");
    let message = refusal["error"].as_str().unwrap();
    assert!(
        message.contains("--graph") && message.contains("default_graph"),
        "{refusal}"
    );
}

#[test]
fn init_refuses_a_cluster_managed_path_and_signposts_cluster_apply() {
    let temp = applied_knowledge_cluster();
    // Hand-init a NEW graph into the established cluster's storage layout.
    for schema in ["people.pg", "missing.pg"] {
        let out = output_failure(
            cli()
                .arg("init")
                .arg("--schema")
                .arg(temp.path().join(schema))
                .arg(temp.path().join("graphs").join("sneaky.omni")),
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("cluster apply"),
            "cluster ownership must be checked before reading {schema}; got: {stderr}"
        );
        assert!(out.stdout.is_empty());
        assert!(!temp.path().join("graphs").join("sneaky.omni").exists());
    }
}

#[test]
fn schema_apply_refuses_a_cluster_managed_graph_and_signposts_cluster_apply() {
    // RFC-011 Decision 10: a direct `schema apply` against a cluster-managed
    // graph's storage root would bypass the deployment ledger, so it is
    // refused and points at `cluster apply` (mirrors `init`'s refusal).
    let temp = applied_knowledge_cluster();
    // A schema that WOULD change the graph (adds `bio`) — so the no-mutation
    // assertion below is meaningful, not a no-op re-apply.
    fs::write(
        temp.path().join("people_v2.pg"),
        "node Person {\n  name: String @key\n  age: I32?\n  bio: String?\n}\n",
    )
    .unwrap();
    let graph = applied_graph_path(temp.path(), "knowledge");
    let before = parse_stdout_json(&output_success(
        cli()
            .arg("snapshot")
            .arg("--target")
            .arg(&graph)
            .arg("--json"),
    ));
    for schema in ["people_v2.pg", "missing.pg"] {
        let out = output_failure(
            cli()
                .arg("schema")
                .arg("apply")
                .arg("--schema")
                .arg(temp.path().join(schema))
                .arg("--target")
                .arg(&graph),
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("cluster apply"),
            "cluster ownership must be checked before reading {schema}; got: {stderr}"
        );
        assert!(out.stdout.is_empty());
        let show = output_success(cli().args(["schema", "show", "--target"]).arg(&graph));
        assert!(
            !stdout_string(&show).contains("bio"),
            "the refused apply must not have changed the live schema; got: {}",
            stdout_string(&show)
        );
        let after = parse_stdout_json(&output_success(
            cli()
                .arg("snapshot")
                .arg("--target")
                .arg(&graph)
                .arg("--json"),
        ));
        assert_eq!(after, before, "refusal must not publish a graph change");
    }
}

#[test]
fn init_outside_a_cluster_still_works() {
    // Regression guard: ordinary init (no cluster layout) is unaffected.
    let temp = tempdir().unwrap();
    let schema = fixture("test.pg");
    let out = output_success(
        cli()
            .arg("init")
            .arg("--schema")
            .arg(&schema)
            .arg(temp.path().join("plain.omni")),
    );
    assert!(stdout_string(&out).contains("initialized"));
}

#[test]
fn optimize_by_cluster_works_when_catalog_payloads_are_degraded() {
    // Robustness (Greptile, #221): maintenance resolves the graph URI from the
    // state ledger alone, so an unrelated corrupt/missing catalog payload (or a
    // pending recovery sweep) does NOT block it — unlike the full serving-snapshot
    // read. This is what keeps `optimize --target ROOT --graph GRAPH` usable on a degraded cluster.
    let temp = applied_knowledge_cluster();
    let optimize = || {
        let output = cli()
            .arg("optimize")
            .arg("--target")
            .arg(temp.path())
            .arg("--graph")
            .arg("knowledge")
            .args(["--as", "act-operator", "--json"])
            .output()
            .unwrap();
        unlock_cluster_fixture(temp.path());
        output
    };
    // Remove the stored-query payloads — a serving read would refuse with a
    // catalog-payload diagnostic; the ledger-only resolve must not care.
    let resources = temp.path().join("__cluster").join("resources");
    fs::remove_dir_all(resources.join("query")).unwrap();
    let out = optimize();
    assert!(out.status.success(), "{out:?}");
    assert!(
        parse_stdout_json(&out)["datasets"].as_array().is_some(),
        "optimize should resolve via the ledger despite degraded catalog payloads"
    );
    // The graph's own policy is no unrelated payload: without it the
    // maintenance cannot be judged, so it refuses rather than run unpoliced.
    fs::remove_dir_all(resources.join("policy")).unwrap();
    let refused = optimize();
    assert!(!refused.status.success(), "{refused:?}");
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("catalog_payload_missing"),
        "{refused:?}"
    );
}

#[test]
fn managed_invalid_acknowledgements_keep_request_identity_in_json_and_human_output() {
    for (command, mut body, field) in [
        ("apply", managed_delivery("queued"), "/data/preview_id"),
        ("apply", managed_delivery("queued"), "/meta/cluster_id"),
        ("apply", managed_delivery("queued"), "/meta/incarnation"),
        ("plan", managed_preview("ready"), "/data/revision"),
        ("plan", managed_preview("ready"), "/meta/incarnation"),
    ] {
        *body.pointer_mut(field).unwrap() = serde_json::json!("foreign");
        for json in [false, true] {
            let temp = tempdir().unwrap();
            let api = lifecycle_fixture(vec![IntentReply::json(200, body.clone())]);
            write_managed_target(temp.path(), &api.origin);
            let mut cli = managed_cli(temp.path(), &api.origin);
            cli.args(if command == "apply" {
                vec!["apply", "--plan", "saved-plan"]
            } else {
                vec!["plan", "--rev", MANAGED_REVISION]
            })
            .args(["--idempotency-key", "original-key"]);
            if json {
                cli.arg("--json");
            }
            let output = cli.output().unwrap();
            assert_eq!(output.status.code(), Some(2));
            if json {
                let body = parse_stdout_json(&output);
                assert_eq!(body["submission"]["idempotency_key"], "original-key");
                assert_eq!(body["submission"]["acceptance"], "unknown");
                assert!(body.get("accepted_deployment").is_none());
            } else {
                let stderr = String::from_utf8_lossy(&output.stderr);
                assert!(stderr.contains("submission:") && stderr.contains("original-key"));
            }
            api.assert_complete();
            assert_no_core_effects(temp.path());
        }
    }
}

#[test]
fn managed_cancellation_never_claims_an_attempted_delivery_was_cancelled() {
    let temp = tempdir().unwrap();
    let mut body = managed_delivery("cancelled");
    body["data"]["attempted_at"] = serde_json::json!("2026-10-08T00:00:00Z");
    let api = lifecycle_fixture(vec![IntentReply::json(200, body)]);
    write_managed_target(temp.path(), &api.origin);
    let output = managed_cli(temp.path(), &api.origin)
        .args(["cancel", "delivery-one", "--json"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        parse_stdout_json(&output)["requested_deployment_id"],
        "delivery-one"
    );
    api.assert_complete();
    assert_no_core_effects(temp.path());
}

#[test]
fn managed_operation_rejects_retired_organization_override_before_authentication() {
    let dir = tempdir().unwrap();
    let api = lifecycle_fixture(vec![]);
    write_managed_target(dir.path(), &api.origin);
    let output = output_failure(managed_cli(dir.path(), &api.origin).args([
        "operation",
        "operation-one",
        "--organization",
        "foreign",
        "--json",
    ]));
    assert_eq!(output.status.code(), Some(64));
    assert!(String::from_utf8_lossy(&output.stderr).contains("unexpected argument"));
    assert!(api.requests().is_empty());
}

#[test]
fn managed_native_deployment_commands_refuse_a_foreign_organization_before_work() {
    for arguments in [
        vec!["plan", "--rev", MANAGED_REVISION],
        vec!["apply", "--plan", "saved-plan"],
        vec!["status", "delivery-one"],
        vec!["history"],
        vec!["cancel", "delivery-one"],
    ] {
        let temp = tempdir().unwrap();
        let api = IntentApiFixture::with_session(
            vec![],
            lifecycle_session("principal-one", "account-other"),
        );
        write_managed_target(temp.path(), &api.origin);
        let before = fs::read(managed_home(temp.path()).join("config.yaml")).unwrap();
        let output = managed_cli(temp.path(), &api.origin)
            .args(arguments)
            .arg("--json")
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        assert_eq!(parse_stdout_json(&output)["type"], "organization_mismatch");
        let requests = api.requests();
        assert_eq!(requests.len(), 1);
        assert_control_request(&requests[0], "GET", "/v1/auth/session", Value::Null, None);
        assert!(api.workflow_requests().is_empty());
        assert_eq!(
            fs::read(managed_home(temp.path()).join("config.yaml")).unwrap(),
            before
        );
        api.assert_complete();
        assert_no_core_effects(temp.path());
    }
}

fn organization_cli(root: &std::path::Path, origin: &str) -> assert_cmd::Command {
    let mut command = managed_fixture_command(root, origin, "managed-account");
    command.arg("organization");
    command
}

fn organization_members() -> Value {
    serde_json::json!({"data":{"organization_id":"account-one","provider_observed_at":"2026-10-26T10:00:00Z","provider_expires_at":"2026-10-26T10:00:30Z","members":[
        {"user_id":"user_one","membership_id":"om_one","membership_status":"active","principal_id":"principal-one","roles":["member"],"service_permissions":["source_read","status"],"name":"Avery Chen","email":"avery@example.com"},
        {"user_id":"user_two","membership_id":"om_two","membership_status":"pending","principal_id":null,"roles":["member"],"service_permissions":[],"name":null,"email":null}
    ]},"meta":{"provenance":"service_db"}})
}

fn team_invitation(state: &str) -> Value {
    serde_json::json!({"id":"inv_one","email":"avery@example.com","state":state,"role":"member","organization_id":"account-one","accepted_user_id":null,"created_at":"2026-10-15T00:00:00Z","expires_at":"2026-10-22T00:00:00Z"})
}

fn team_offboard(
    membership: Option<&str>,
    provider: &str,
    session_state: &str,
    revoked: u64,
) -> Value {
    serde_json::json!({"data":{"organization_id":"account-one","user_id":"user_one","principal_id":"principal-one","membership_id":membership,"provider_observed_at":"2026-10-26T10:00:00Z","provider_membership":provider,"sessions":{"revoked":revoked,"total":2,"state":session_state},"graph_policy_changed":false,"maximum_existing_native_credential_lifetime_seconds":86400},"meta":{}})
}

#[test]
fn managed_organization_lists_directory_and_invitation_pages_without_enrolling() {
    for json in [true, false] {
        let temp = tempdir().unwrap();
        let response = organization_members();
        let api = lifecycle_fixture(vec![IntentReply::json(200, response.clone())]);
        let mut command = organization_cli(temp.path(), &api.origin);
        command.args(["members", "list"]);
        if json {
            command.arg("--json");
        }
        let output = output_success(&mut command);
        if json {
            assert_eq!(parse_stdout_json(&output), response);
        } else {
            let text = String::from_utf8_lossy(&output.stdout);
            for expected in [
                "Avery Chen",
                "avery@example.com",
                "user_two",
                "pending",
                "not yet signed in",
                "Organization service permissions: source_read, status",
                "service roles: member",
                "principal:principal-one",
                "Cedar",
            ] {
                assert!(text.contains(expected), "{text}");
            }
        }
        assert_control_request(
            &api.workflow_requests()[0],
            "GET",
            "/v1/organization/members",
            Value::Null,
            None,
        );
        assert!(!temp.path().join(".omnigraph").exists());
        api.assert_complete();
    }
    let temp = tempdir().unwrap();
    let response = serde_json::json!({"data":{"organization_id":"account-one","invitations":[team_invitation("pending")],"after":"cursor-next"},"meta":{}});
    let api = lifecycle_fixture(vec![IntentReply::json(200, response.clone())]);
    write_managed_target(temp.path(), &api.origin);
    let output = output_success(
        managed_fixture_command(temp.path(), &api.origin, "managed-account")
            .current_dir(temp.path())
            .env("OMNIGRAPH_CONTROL_TOKEN", "og_fixture_control")
            .env("OMNIGRAPH_CONTROL_API", &api.origin)
            .args([
                "org",
                "invitations",
                "list",
                "--after",
                "cursor/a+b",
                "--json",
            ]),
    );
    assert_eq!(parse_stdout_json(&output), response);
    assert_control_request(
        &api.workflow_requests()[0],
        "GET",
        "/v1/organization/invitations?after=cursor%2Fa%2Bb",
        Value::Null,
        None,
    );
    api.assert_complete();

    // The person's organizations, with the selected profile's marked. The
    // answer describes the person, so it names no organization of its own.
    let response = serde_json::json!({"data":{"organizations":[
        {"organization_id":"account-one","name":"Acme Research"},
        {"organization_id":"account-two","name":null}
    ]},"meta":{"provenance":"service_db"}});
    for json in [true, false] {
        let temp = tempdir().unwrap();
        let api = lifecycle_fixture(vec![IntentReply::json(200, response.clone())]);
        let mut command = organization_cli(temp.path(), &api.origin);
        command.arg("list");
        if json {
            command.arg("--json");
        }
        let output = output_success(&mut command);
        if json {
            assert_eq!(parse_stdout_json(&output), response);
        } else {
            let text = String::from_utf8_lossy(&output.stdout);
            for expected in [
                "* account-one  Acme Research  · this profile\n",
                "  account-two  (no name)\n",
                "login --create-profile NAME --organization ORG_ID",
            ] {
                assert!(text.contains(expected), "{text}");
            }
        }
        assert_control_request(
            &api.workflow_requests()[0],
            "GET",
            "/v1/organizations",
            Value::Null,
            None,
        );
        assert!(!temp.path().join(".omnigraph").exists());
        api.assert_complete();
    }
    // A listing that is not one refuses whole: a repeated or malformed
    // organization, or a name with a control character.
    for organizations in [
        serde_json::json!([{"organization_id":"account-one","name":"A"},{"organization_id":"account-one","name":"B"}]),
        serde_json::json!([{"organization_id":"account one","name":null}]),
        serde_json::json!([{"organization_id":"account-one","name":"A\u{1b}[2J"}]),
    ] {
        let temp = tempdir().unwrap();
        let api = lifecycle_fixture(vec![IntentReply::json(
            200,
            serde_json::json!({"data":{"organizations":organizations},"meta":{}}),
        )]);
        let output =
            output_failure(organization_cli(temp.path(), &api.origin).args(["list", "--json"]));
        assert_eq!(
            parse_stdout_json(&output)["type"],
            "api_response_invalid",
            "{organizations}"
        );
        api.assert_complete();
    }
    // The API collects ten directory pages into one response.
    for count in [101, 1000, 1001] {
        let organizations: Vec<_> = (0..count)
            .map(|i| serde_json::json!({"organization_id":format!("org_{i}"),"name":null}))
            .collect();
        let response = serde_json::json!({"data":{"organizations":organizations},"meta":{}});
        let temp = tempdir().unwrap();
        let api = lifecycle_fixture(vec![IntentReply::json(200, response.clone())]);
        let mut command = organization_cli(temp.path(), &api.origin);
        command.args(["list", "--json"]);
        if count <= 1000 {
            assert_eq!(parse_stdout_json(&output_success(&mut command)), response);
        } else {
            assert_eq!(
                parse_stdout_json(&output_failure(&mut command))["type"],
                "api_response_invalid"
            );
        }
        api.assert_complete();
    }
}

#[test]
fn managed_organization_writes_send_exact_identity_and_required_key_once() {
    for action in ["send", "resend", "revoke"] {
        let temp = tempdir().unwrap();
        let response = serde_json::json!({"data":{"organization_id":"account-one","action":action,"invitation":team_invitation(if action=="revoke" {"revoked"} else {"pending"})},"meta":{}});
        let api = lifecycle_fixture(vec![IntentReply::json(200, response.clone())]);
        let mut command = organization_cli(temp.path(), &api.origin);
        command.args([
            "invitations",
            action,
            if action == "send" {
                "avery@example.com"
            } else {
                "inv_one"
            },
            "--idempotency-key",
            "invite-key",
            "--json",
        ]);
        if action == "send" {
            command.args(["--role", "member"]);
        }
        let output = output_success(&mut command);
        assert_eq!(parse_stdout_json(&output), response);
        let (path, input) = if action == "send" {
            (
                "/v1/organization/invitations".to_owned(),
                serde_json::json!({"organization_id":"account-one","email":"avery@example.com","role":"member"}),
            )
        } else {
            (
                format!("/v1/organization/invitations/inv_one:{action}"),
                serde_json::json!({"organization_id":"account-one"}),
            )
        };
        assert_control_request(
            &api.workflow_requests()[0],
            "POST",
            &path,
            input,
            Some("invite-key"),
        );
        api.assert_complete();
    }
}

#[test]
fn managed_organization_offboard_preserves_partial_outcome_and_graph_boundary() {
    for (membership, provider, session_state, revoked, exit) in [
        (Some("om_one"), "removed", "complete", 2, 0),
        (Some("om_one"), "removed", "partial", 1, 3),
        (Some("om_one"), "uncertain", "not_attempted", 0, 3),
        (None, "already_absent", "complete", 2, 0),
    ] {
        for json in [true, false] {
            let temp = tempdir().unwrap();
            let response = team_offboard(membership, provider, session_state, revoked);
            let api = lifecycle_fixture(vec![IntentReply::json(200, response.clone())]);
            let mut command = organization_cli(temp.path(), &api.origin);
            command.args([
                "members",
                "offboard",
                "user_one",
                "--expected-membership",
                membership.unwrap_or("absent"),
                "--idempotency-key",
                "offboard-key",
            ]);
            if json {
                command.arg("--json");
            }
            let output = command.output().unwrap();
            assert_eq!(output.status.code(), Some(exit), "{output:?}");
            if json {
                assert_eq!(parse_stdout_json(&output), response);
            } else {
                let text = String::from_utf8_lossy(&output.stdout);
                assert!(text.contains("Graph policy is unchanged"), "{text}");
                assert!(text.contains(provider), "{text}");
                assert!(!text.contains("grant version"), "{text}");
            }
            assert_control_request(
                &api.workflow_requests()[0],
                "POST",
                "/v1/organization/members/user_one:offboard",
                serde_json::json!({"version":2,"organization_id":"account-one","user_id":"user_one","expected_membership_id":membership}),
                Some("offboard-key"),
            );
            api.assert_complete();
        }
    }
}

#[test]
fn managed_organization_refuses_invalid_targets_and_retired_grants_before_external_access() {
    let temp = tempdir().unwrap();
    let api = lifecycle_fixture(vec![]);
    for arguments in [
        vec![
            "members",
            "set",
            "avery@example.com",
            "--role",
            "INVALID ROLE",
            "--idempotency-key",
            "key",
        ],
        vec![
            "members",
            "set",
            "avery@example.com",
            "--role",
            "writer",
            "--role",
            "writer",
            "--idempotency-key",
            "duplicate-key",
        ],
        vec![
            "invitations",
            "send",
            "avery@example.com",
            "--role",
            "INVALID ROLE",
            "--idempotency-key",
            "invalid-role-key",
        ],
        vec![
            "members",
            "offboard",
            "avery@example.com",
            "--expected-membership",
            "absent",
            "--idempotency-key",
            "key",
        ],
        vec![
            "invitations",
            "send",
            "bad\n@example.com",
            "--idempotency-key",
            "key",
        ],
        vec![
            "invitations",
            "revoke",
            "../inv",
            "--idempotency-key",
            "key",
        ],
        vec!["invitations", "list", "--after", "bad\n"],
        vec![
            "members",
            "offboard",
            "../user",
            "--expected-membership",
            "absent",
            "--idempotency-key",
            "key",
        ],
        vec![
            "invitations",
            "send",
            "avery@example.com",
            "--idempotency-key",
            "space key",
            "--role",
            "member",
        ],
    ] {
        let output = organization_cli(temp.path(), &api.origin)
            .args(arguments)
            .arg("--json")
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2), "{output:?}");
    }
    for membership in ["bad/id", "org_wrong", "", "om_bad\n"] {
        let output = organization_cli(temp.path(), &api.origin)
            .args([
                "members",
                "offboard",
                "user_one",
                "--expected-membership",
                membership,
                "--idempotency-key",
                "key",
                "--json",
            ])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2), "{output:?}");
    }
    for arguments in [
        vec![
            "members",
            "apply",
            "member.yaml",
            "--idempotency-key",
            "key",
        ],
        vec![
            "members",
            "offboard",
            "user_one",
            "--expected-version",
            "3",
            "--idempotency-key",
            "key",
        ],
    ] {
        let output = output_failure(organization_cli(temp.path(), &api.origin).args(arguments));
        assert!(output.stdout.is_empty(), "{output:?}");
    }
    write_managed_target(temp.path(), &api.origin);
    for argument in ["--direct", "--target"] {
        let mut command = organization_cli(temp.path(), &api.origin);
        command.args(["members", "list", "--json", argument]);
        if argument == "--target" {
            command.arg("https://other.example");
        }
        let output = command.output().unwrap();
        let (exit, diagnostic) = if argument == "--direct" {
            (64, "unexpected argument '--direct'")
        } else {
            (1, "this operation selects --profile, not --target")
        };
        assert_eq!(output.status.code(), Some(exit), "{output:?}");
        assert!(output.stdout.is_empty());
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(diagnostic),
            "{output:?}"
        );
    }
    let output = organization_cli(temp.path(), &api.origin)
        .args(["members", "list", "--organization", "foreign", "--json"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(api.requests().is_empty());
    assert_no_core_effects(temp.path());
    api.assert_complete();
}

#[test]
fn managed_organization_refuses_foreign_malformed_and_uncertain_results_without_replay() {
    for (pointer, value) in [
        ("/data/user_id", serde_json::json!("user_foreign")),
        ("/data/membership_id", serde_json::json!("om_replaced")),
        ("/data/membership_id", Value::Null),
        ("/data/provider_observed_at", serde_json::json!("invalid")),
        (
            "/data/provider_membership",
            serde_json::json!("already_absent"),
        ),
        ("/data/provider_membership", serde_json::json!("uncertain")),
        ("/data/sessions/revoked", serde_json::json!(3)),
        ("/data/graph_policy_changed", serde_json::json!(true)),
    ] {
        let temp = tempdir().unwrap();
        let mut response = team_offboard(Some("om_one"), "removed", "complete", 2);
        *response.pointer_mut(pointer).unwrap() = value;
        let api = lifecycle_fixture(vec![IntentReply::json(200, response)]);
        let output = organization_cli(temp.path(), &api.origin)
            .args([
                "members",
                "offboard",
                "user_one",
                "--expected-membership",
                "om_one",
                "--idempotency-key",
                "member-key",
                "--json",
            ])
            .output()
            .unwrap();
        assert_eq!(parse_stdout_json(&output)["type"], "api_response_invalid");
        assert_eq!(parse_stdout_json(&output)["idempotency_key"], "member-key");
        assert_eq!(api.workflow_requests().len(), 1);
        api.assert_complete();
    }
    for (pointer, value) in [
        ("/data/organization_id", serde_json::json!("foreign")),
        ("/data/members/0/name", serde_json::json!("bad\u{1b}[2J")),
        (
            "/data/members/1/principal_id",
            serde_json::json!("principal-one"),
        ),
        (
            "/data/members/0/membership_status",
            serde_json::json!("unknown"),
        ),
        ("/data/members/1/user_id", serde_json::json!("user_one")),
        ("/data/members/1/membership_id", serde_json::json!("om_one")),
        (
            "/data/members/1/service_permissions",
            serde_json::json!(["status"]),
        ),
        (
            "/data/members/0/service_permissions",
            serde_json::json!(["status", "status"]),
        ),
        (
            "/data/provider_expires_at",
            serde_json::json!("2026-10-26T10:01:00Z"),
        ),
    ] {
        let temp = tempdir().unwrap();
        let mut response = organization_members();
        *response.pointer_mut(pointer).unwrap() = value;
        let api = lifecycle_fixture(vec![IntentReply::json(200, response)]);
        let output = organization_cli(temp.path(), &api.origin)
            .args(["members", "list", "--json"])
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(parse_stdout_json(&output).get("data").is_none());
        assert_eq!(api.workflow_requests().len(), 1);
        api.assert_complete();
    }
    let role_receipt = |role: Option<&str>| {
        let mut invitation = team_invitation("pending");
        if let Some(role) = role {
            invitation["role"] = serde_json::json!(role);
        } else {
            invitation.as_object_mut().unwrap().remove("role");
        }
        IntentReply::json(
            200,
            serde_json::json!({"data":{"organization_id":"account-one","action":"send","invitation":invitation},"meta":{}}),
        )
    };
    for reply in [
        role_receipt(None),
        role_receipt(Some("writer")),
        IntentReply::json(
            403,
            serde_json::json!({"type":"scope_missing","detail":"not permitted"}),
        ),
        IntentReply::json(
            409,
            serde_json::json!({"type":"team_operation_uncertain","detail":"retain original request"}),
        ),
        IntentReply {
            status: 200,
            headers: vec![],
            body: b"{\"data\":".to_vec(),
        },
        IntentReply::json(
            200,
            serde_json::json!({"data":{"organization_id":"account-one","action":"send","invitation":{"token":"must-never-print"}},"meta":{}}),
        ),
    ] {
        let temp = tempdir().unwrap();
        let api = lifecycle_fixture(vec![reply]);
        let output = organization_cli(temp.path(), &api.origin)
            .args([
                "invitations",
                "send",
                "avery@example.com",
                "--idempotency-key",
                "same-key",
                "--role",
                "member",
                "--json",
            ])
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert_eq!(parse_stdout_json(&output)["idempotency_key"], "same-key");
        assert!(!String::from_utf8_lossy(&output.stdout).contains("must-never-print"));
        assert_eq!(api.workflow_requests().len(), 1);
        assert!(organization_record(temp.path()).exists());
        api.assert_complete();
    }
}

#[test]
fn managed_organization_requires_an_account_target_and_write_keys() {
    let temp = tempdir().unwrap();
    let api = lifecycle_fixture(vec![]);
    write_managed_target(temp.path(), &api.origin);
    let missing = output_failure(cli().args(["organization", "members", "list"]));
    assert!(String::from_utf8_lossy(&missing.stderr).contains("profile_required"));
    for arguments in [
        vec!["members", "set", "member@example.com", "--role", "writer"],
        vec!["invitations", "send", "member@example.com"],
        vec!["invitations", "resend", "inv_one"],
        vec!["invitations", "revoke", "inv_one"],
        vec![
            "members",
            "offboard",
            "user_one",
            "--expected-membership",
            "om_one",
        ],
    ] {
        let output = output_failure(organization_cli(temp.path(), &api.origin).args(arguments));
        assert!(String::from_utf8_lossy(&output.stderr).contains("--idempotency-key"));
    }
    assert!(api.requests().is_empty());
}

fn team_role_result(outcome: &str) -> Value {
    serde_json::json!({"data":{"organization_id":"account-one","user_id":"user_one","membership_id":"om_one","previous_roles":["member"],"requested_roles":["writer"],"role_update":outcome,"roles":[if outcome == "updated" {"writer"} else {"member"}],"service_permissions":["source_read","status"],"provider_observed_at":"2026-10-27T10:00:00Z","graph_policy_changed":false},"meta":{}})
}

fn organization_record(root: &std::path::Path) -> std::path::PathBuf {
    let entries = fs::read_dir(managed_home(root).join("organization"))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(entries.len(), 1);
    entries[0].path().join("requests.json")
}

#[test]
fn managed_organization_resolves_members_once_and_retains_exact_role_and_offboard_requests() {
    for (action, roles) in [
        ("set", &["writer"][..]),
        ("set", &["writer", "source-reader"][..]),
        ("offboard", &[][..]),
    ] {
        for selector in ["AVERY@example.com", "user_one"] {
            let temp = tempdir().unwrap();
            let receipt = if action == "set" {
                let mut roles = roles.to_vec();
                roles.sort();
                let mut receipt = team_role_result("updated");
                receipt["data"]["requested_roles"] = serde_json::json!(roles);
                receipt["data"]["roles"] = serde_json::json!(roles);
                receipt
            } else {
                team_offboard(Some("om_one"), "removed", "complete", 2)
            };
            let api = lifecycle_fixture(vec![
                IntentReply::json(200, organization_members()),
                IntentReply::json(200, receipt.clone()),
                IntentReply::json(200, receipt.clone()),
            ]);
            let arguments = vec![
                "members",
                action,
                selector,
                "--idempotency-key",
                "member-key",
                "--json",
            ];
            for retry in 0..2 {
                let mut arguments = arguments.clone();
                let mut selected = roles.to_vec();
                if retry == 1 {
                    selected.reverse();
                }
                for role in selected {
                    arguments.extend(["--role", role]);
                }
                let output =
                    output_success(organization_cli(temp.path(), &api.origin).args(&arguments));
                assert_eq!(parse_stdout_json(&output), receipt);
            }
            let requests = api.workflow_requests();
            assert_eq!(requests.len(), 3);
            assert_eq!(requests[0].method, "GET");
            assert_eq!(requests[1].method, "POST");
            assert_eq!(requests[1].path, requests[2].path);
            assert_eq!(requests[1].body, requests[2].body);
            assert_eq!(requests[1].body["user_id"], "user_one");
            assert_eq!(requests[1].body["expected_membership_id"], "om_one");
            if action == "set" {
                assert_eq!(
                    requests[1].body["roles"],
                    receipt["data"]["requested_roles"]
                );
                assert!(requests[1].body.get("role").is_none());
            }
            let records: Value =
                serde_json::from_slice(&fs::read(organization_record(temp.path())).unwrap())
                    .unwrap();
            assert_eq!(records.as_array().unwrap().len(), 1);
            assert_eq!(records[0]["request"]["body"], requests[1].body);
            assert_eq!(records[0]["operation"]["selector"], selector);
            let changed = output_failure(organization_cli(temp.path(), &api.origin).args([
                "members",
                "set",
                selector,
                "--role",
                "admin",
                "--idempotency-key",
                "member-key",
                "--json",
            ]));
            assert_eq!(
                parse_stdout_json(&changed)["type"],
                "organization_request_conflict"
            );
            assert_eq!(api.workflow_requests().len(), 3);
            assert_no_core_effects(temp.path());
            api.assert_complete();
        }
    }
}

#[test]
fn managed_organization_preserves_archived_roleless_invitations_without_new_sends() {
    for uncertain in [false, true] {
        let temp = tempdir().unwrap();
        let receipt = serde_json::json!({"data":{"organization_id":"account-one","action":"send","invitation":team_invitation("pending")},"meta":{}});
        let mut archived = receipt.clone();
        archived["data"]["invitation"]
            .as_object_mut()
            .unwrap()
            .remove("role");
        let replay = if uncertain {
            IntentReply::json(
                409,
                serde_json::json!({"type":"team_operation_uncertain","detail":"retain original request"}),
            )
        } else {
            IntentReply::json(200, archived.clone())
        };
        let api = lifecycle_fixture(vec![IntentReply::json(200, receipt), replay]);
        let arguments = [
            "invitations",
            "send",
            "avery@example.com",
            "--idempotency-key",
            "saved-key",
            "--json",
        ];
        output_success(
            organization_cli(temp.path(), &api.origin)
                .args(arguments)
                .args(["--role", "member"]),
        );
        // Reproduce the exact pre-role custody format, without inventing a role
        // for an invitation that may already have been sent by an older CLI.
        let path = organization_record(temp.path());
        let mut records: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        records[0]["operation"]
            .as_object_mut()
            .unwrap()
            .remove("role");
        records[0]["request"]["body"]
            .as_object_mut()
            .unwrap()
            .remove("role");
        let original = serde_json::to_vec(&records).unwrap();
        fs::write(&path, &original).unwrap();
        let output = organization_cli(temp.path(), &api.origin)
            .args(arguments)
            .output()
            .unwrap();
        if uncertain {
            assert!(!output.status.success());
            assert_eq!(
                parse_stdout_json(&output)["type"],
                "team_operation_uncertain"
            );
        } else {
            assert!(output.status.success(), "{output:?}");
            assert_eq!(parse_stdout_json(&output), archived);
        }
        assert_eq!(
            api.workflow_requests()[1].body,
            records[0]["request"]["body"]
        );
        assert!(api.workflow_requests()[1].body.get("role").is_none());
        assert_eq!(fs::read(&path).unwrap(), original);
        let changed = output_failure(
            organization_cli(temp.path(), &api.origin)
                .args(arguments)
                .args(["--role", "member"]),
        );
        assert_eq!(
            parse_stdout_json(&changed)["type"],
            "organization_request_conflict"
        );
        let mut fresh = arguments;
        fresh[4] = "fresh-key";
        let missing = output_failure(organization_cli(temp.path(), &api.origin).args(fresh));
        assert_eq!(parse_stdout_json(&missing)["type"], "role_required");
        assert_eq!(api.workflow_requests().len(), 2);
        assert_eq!(fs::read(&path).unwrap(), original);
        api.assert_complete();
    }
}

#[test]
fn managed_organization_resolves_invitation_email_across_pages_once() {
    for action in ["resend", "revoke"] {
        let temp = tempdir().unwrap();
        let receipt = serde_json::json!({"data":{"organization_id":"account-one","action":action,"invitation":team_invitation(if action == "revoke" { "revoked" } else { "pending" })},"meta":{}});
        let api = lifecycle_fixture(vec![
            IntentReply::json(
                200,
                serde_json::json!({"data":{"organization_id":"account-one","invitations":[],"after":"next"},"meta":{}}),
            ),
            IntentReply::json(
                200,
                serde_json::json!({"data":{"organization_id":"account-one","invitations":[team_invitation("pending")],"after":null},"meta":{}}),
            ),
            IntentReply::json(200, receipt.clone()),
            IntentReply::json(200, receipt.clone()),
        ]);
        for _ in 0..2 {
            let output = output_success(organization_cli(temp.path(), &api.origin).args([
                "invitations",
                action,
                "AVERY@example.com",
                "--idempotency-key",
                "invite-key",
                "--json",
            ]));
            assert_eq!(parse_stdout_json(&output), receipt);
        }
        let requests = api.workflow_requests();
        assert_eq!(requests.len(), 4);
        assert_eq!(requests[1].path, "/v1/organization/invitations?after=next");
        assert_eq!(
            requests[2].path,
            format!("/v1/organization/invitations/inv_one:{action}")
        );
        assert_eq!(requests[2].path, requests[3].path);
        api.assert_complete();
    }
}

#[test]
fn managed_organization_refuses_missing_ambiguous_inactive_and_mismatched_members() {
    for case in ["missing", "ambiguous", "inactive", "assertion"] {
        let temp = tempdir().unwrap();
        let mut directory = organization_members();
        match case {
            "missing" => directory["data"]["members"] = serde_json::json!([]),
            "ambiguous" => {
                directory["data"]["members"][1]["email"] = serde_json::json!("AVERY@example.com")
            }
            "inactive" => {
                directory["data"]["members"][0]["membership_status"] =
                    serde_json::json!("inactive");
                directory["data"]["members"][0]["service_permissions"] = serde_json::json!([]);
            }
            _ => (),
        }
        let api = lifecycle_fixture(vec![IntentReply::json(200, directory)]);
        let mut command = organization_cli(temp.path(), &api.origin);
        if case == "assertion" {
            command.args([
                "members",
                "offboard",
                "avery@example.com",
                "--expected-membership",
                "om_replaced",
            ]);
        } else {
            command.args(["members", "set", "avery@example.com", "--role", "writer"]);
        }
        let output = output_failure(command.args(["--idempotency-key", "member-key", "--json"]));
        assert_eq!(output.status.code(), Some(2), "{case}: {output:?}");
        assert_eq!(api.workflow_requests().len(), 1);
        assert!(!organization_record(temp.path()).exists());
        api.assert_complete();
    }
}

#[test]
fn managed_organization_refuses_incomplete_or_ambiguous_invitation_scans() {
    for case in [
        "missing",
        "ambiguous",
        "cursor-loop",
        "too-many-pages",
        "oversized-page",
        "duplicate-id",
    ] {
        let temp = tempdir().unwrap();
        let page = |invitations: Vec<Value>, after: Option<&str>| {
            IntentReply::json(
                200,
                serde_json::json!({"data":{"organization_id":"account-one","invitations":invitations,"after":after},"meta":{}}),
            )
        };
        let pending = team_invitation("pending");
        let mut other = pending.clone();
        other["id"] = serde_json::json!("inv_other");
        let replies = match case {
            "missing" => vec![page(vec![team_invitation("accepted")], None)],
            "ambiguous" => vec![
                page(vec![pending.clone()], Some("next")),
                page(vec![other], None),
            ],
            "cursor-loop" => vec![page(vec![], Some("next")), page(vec![], Some("next"))],
            "too-many-pages" => (0..10)
                .map(|n| page(vec![], Some(&format!("cursor{n}"))))
                .collect(),
            "oversized-page" => vec![page(vec![pending.clone(); 101], None)],
            "duplicate-id" => vec![
                page(vec![pending.clone()], Some("next")),
                page(vec![pending], None),
            ],
            _ => unreachable!(),
        };
        let count = replies.len();
        let api = lifecycle_fixture(replies);
        let output = output_failure(organization_cli(temp.path(), &api.origin).args([
            "invitations",
            "revoke",
            "avery@example.com",
            "--idempotency-key",
            "invite-key",
            "--json",
        ]));
        assert!(
            !parse_stdout_json(&output)["type"].is_null(),
            "{case}: {output:?}"
        );
        assert_eq!(api.workflow_requests().len(), count);
        assert!(
            api.workflow_requests()
                .iter()
                .all(|request| request.method == "GET")
        );
        assert!(!organization_record(temp.path()).exists());
        api.assert_complete();
    }
}

#[test]
fn managed_organization_preserves_uncertain_requests_and_validates_role_receipts() {
    for outcome in ["updated", "uncertain"] {
        let temp = tempdir().unwrap();
        let receipt = team_role_result(outcome);
        let api = lifecycle_fixture(vec![
            IntentReply::json(200, organization_members()),
            IntentReply::json(200, receipt.clone()),
        ]);
        let output = organization_cli(temp.path(), &api.origin)
            .args([
                "members",
                "set",
                "avery@example.com",
                "--role",
                "writer",
                "--idempotency-key",
                "role-key",
                "--json",
            ])
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(if outcome == "updated" { 0 } else { 3 })
        );
        assert_eq!(parse_stdout_json(&output), receipt);
        assert!(organization_record(temp.path()).exists());
        api.assert_complete();
    }
    for (pointer, value) in [
        ("/data/user_id", serde_json::json!("user_other")),
        ("/data/membership_id", serde_json::json!("om_other")),
        ("/data/requested_roles", serde_json::json!(["admin"])),
        ("/data/role_update", serde_json::json!("unsupported")),
        ("/data/roles", serde_json::json!(["admin"])),
        ("/data/previous_roles", serde_json::json!([])),
        ("/data/graph_policy_changed", serde_json::json!(true)),
        ("/data/provider_observed_at", serde_json::json!("invalid")),
    ] {
        let temp = tempdir().unwrap();
        let mut receipt = team_role_result("updated");
        *receipt.pointer_mut(pointer).unwrap() = value;
        let api = lifecycle_fixture(vec![
            IntentReply::json(200, organization_members()),
            IntentReply::json(200, receipt),
        ]);
        let output = output_failure(organization_cli(temp.path(), &api.origin).args([
            "members",
            "set",
            "avery@example.com",
            "--role",
            "writer",
            "--idempotency-key",
            "role-key",
            "--json",
        ]));
        assert_eq!(parse_stdout_json(&output)["type"], "api_response_invalid");
        assert_eq!(api.workflow_requests().len(), 2);
        assert!(organization_record(temp.path()).exists());
        api.assert_complete();
    }
    let temp = tempdir().unwrap();
    let api = lifecycle_fixture(vec![
        IntentReply::json(200, organization_members()),
        IntentReply {
            status: 200,
            headers: vec![],
            body: b"{\"data\":".to_vec(),
        },
        IntentReply::json(200, team_role_result("updated")),
    ]);
    let arguments = [
        "members",
        "set",
        "avery@example.com",
        "--role",
        "writer",
        "--idempotency-key",
        "role-key",
        "--json",
    ];
    output_failure(organization_cli(temp.path(), &api.origin).args(arguments));
    output_success(organization_cli(temp.path(), &api.origin).args(arguments));
    assert_eq!(api.workflow_requests().len(), 3);
    assert_eq!(
        api.workflow_requests()[1].body,
        api.workflow_requests()[2].body
    );
    api.assert_complete();
}

#[test]
fn managed_organization_custody_refuses_capacity_corruption_and_rebinding_without_effects() {
    for case in [
        "full",
        "corrupt",
        "oversized",
        "principal",
        "organization",
        "api",
        "request-path",
    ] {
        let temp = tempdir().unwrap();
        let receipt = serde_json::json!({"data":{"organization_id":"account-one","action":"send","invitation":team_invitation("pending")},"meta":{}});
        let mut replies = vec![IntentReply::json(200, receipt.clone())];
        if case == "full" {
            replies.push(IntentReply::json(200, receipt));
        }
        let api = lifecycle_fixture(replies);
        let arguments = [
            "invitations",
            "send",
            "avery@example.com",
            "--idempotency-key",
            "invite-key",
            "--role",
            "member",
            "--json",
        ];
        output_success(organization_cli(temp.path(), &api.origin).args(arguments));
        let path = organization_record(temp.path());
        let original = fs::read(&path).unwrap();
        let mut records: Value = serde_json::from_slice(&original).unwrap();
        let config_path = managed_home(temp.path()).join("config.yaml");
        let original_config = fs::read_to_string(&config_path).unwrap();
        let alternate = lifecycle_fixture(vec![]);
        let mut selected_origin = api.origin.as_str();
        match case {
            "full" => {
                let first = records[0].clone();
                for index in 1..128 {
                    let mut record = first.clone();
                    record["idempotency_key"] = serde_json::json!(format!("saved-key-{index}"));
                    records.as_array_mut().unwrap().push(record);
                }
                fs::write(&path, serde_json::to_vec(&records).unwrap()).unwrap();
                output_success(organization_cli(temp.path(), &api.origin).args(arguments));
            }
            "corrupt" => fs::write(&path, b"{").unwrap(),
            "oversized" => fs::write(&path, vec![b' '; 1024 * 1024 + 1]).unwrap(),
            "principal" => api.set_session(lifecycle_session("principal-other", "account-one")),
            "organization" => {
                fs::write(
                    &config_path,
                    original_config.replace("account-one", "account-two"),
                )
                .unwrap();
                api.set_session(lifecycle_session("principal-one", "account-two"));
            }
            "api" => {
                fs::write(
                    &config_path,
                    original_config.replace(&api.origin, &alternate.origin),
                )
                .unwrap();
                selected_origin = &alternate.origin;
            }
            "request-path" => {
                records[0]["request"]["path"] = serde_json::json!("/v1/clusters");
                fs::write(&path, serde_json::to_vec(&records).unwrap()).unwrap();
            }
            _ => unreachable!(),
        }
        let before = fs::read(&path).unwrap();
        let mut retry = arguments;
        if case == "full" {
            retry[4] = "new-key";
        }
        let output = output_failure(organization_cli(temp.path(), selected_origin).args(retry));
        let kind = parse_stdout_json(&output)["type"]
            .as_str()
            .unwrap()
            .to_owned();
        let expected = match case {
            "full" => "organization_custody_full",
            "principal" | "organization" | "api" => "organization_request_conflict",
            _ => "organization_record_failed",
        };
        assert_eq!(kind, expected, "{case}: {output:?}");
        assert_eq!(
            api.workflow_requests().len(),
            if case == "full" { 2 } else { 1 }
        );
        assert!(alternate.workflow_requests().is_empty());
        assert_eq!(fs::read(&path).unwrap(), before);
        api.assert_complete();
        alternate.assert_complete();
    }
}

#[test]
fn managed_organization_profile_rename_preserves_retry_and_other_profiles_have_separate_custody() {
    let temp = tempdir().unwrap();
    let receipt = serde_json::json!({"data":{"organization_id":"account-one","action":"send","invitation":team_invitation("pending")},"meta":{}});
    let api = lifecycle_fixture(vec![
        IntentReply::json(200, receipt.clone()),
        IntentReply::json(200, receipt.clone()),
        IntentReply::json(200, receipt),
    ]);
    let arguments = [
        "organization",
        "invitations",
        "send",
        "avery@example.com",
        "--idempotency-key",
        "invite-key",
        "--role",
        "member",
        "--json",
    ];
    output_success(
        managed_fixture_command(temp.path(), &api.origin, "managed-account").args(arguments),
    );
    let record = organization_record(temp.path());
    output_success(
        cli()
            .env("OMNIGRAPH_HOME", managed_home(temp.path()))
            .args(["config", "rename-profile", "managed-account", "renamed"]),
    );
    let run = |profile: &str| {
        let mut command = cli();
        command
            .env("OMNIGRAPH_HOME", managed_home(temp.path()))
            .env("OMNIGRAPH_CONTROL_TOKEN", "og_fixture_control")
            .env("OMNIGRAPH_CONTROL_API", &api.origin)
            .args(["--profile", profile])
            .args(arguments);
        command
    };
    output_success(&mut run("renamed"));
    assert!(record.exists());
    api.set_session(lifecycle_session("principal-other", "account-one"));
    let config_path = managed_home(temp.path()).join("config.yaml");
    let mut config: serde_json::Value =
        yaml_serde::from_str(&fs::read_to_string(&config_path).unwrap()).unwrap();
    config["profiles"]["other"] = config["profiles"]["renamed"].clone();
    fs::write(&config_path, yaml_serde::to_string(&config).unwrap()).unwrap();
    output_success(&mut run("other"));
    assert_eq!(
        fs::read_dir(managed_home(temp.path()).join("organization"))
            .unwrap()
            .count(),
        2
    );
    assert_eq!(api.workflow_requests().len(), 3);
    api.assert_complete();
}

#[test]
#[cfg(unix)]
fn managed_organization_refuses_symlink_custody_before_selector_reads() {
    use std::os::unix::fs::symlink;
    let temp = tempdir().unwrap();
    let api = lifecycle_fixture(vec![]);
    write_managed_target(temp.path(), &api.origin);
    let outside = tempdir().unwrap();
    symlink(
        outside.path(),
        managed_home(temp.path()).join("organization"),
    )
    .unwrap();
    let output = output_failure(organization_cli(temp.path(), &api.origin).args([
        "members",
        "set",
        "avery@example.com",
        "--role",
        "writer",
        "--idempotency-key",
        "role-key",
        "--json",
    ]));
    assert_eq!(
        parse_stdout_json(&output)["type"],
        "organization_record_failed"
    );
    assert!(api.workflow_requests().is_empty());
    assert_eq!(fs::read_dir(outside.path()).unwrap().count(), 0);
    api.assert_complete();
}

#[test]
#[cfg(unix)]
fn managed_organization_keeps_exact_custody_when_stdout_is_closed_and_lock_is_busy() {
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;
    use std::process::Stdio;
    let temp = tempdir().unwrap();
    let receipt = serde_json::json!({"data":{"organization_id":"account-one","action":"send","invitation":team_invitation("pending")},"meta":{}});
    let api = lifecycle_fixture(vec![
        IntentReply::json(200, receipt.clone()),
        IntentReply::json(200, receipt),
    ]);
    let arguments = [
        "invitations",
        "send",
        "avery@example.com",
        "--idempotency-key",
        "invite-key",
        "--role",
        "member",
        "--json",
    ];
    let (reader, writer) = UnixStream::pair().unwrap();
    drop(reader);
    let writer: OwnedFd = writer.into();
    write_managed_target(temp.path(), &api.origin);
    let mut command = cli_process();
    command
        .env("OMNIGRAPH_HOME", managed_home(temp.path()))
        .env("OMNIGRAPH_CONTROL_TOKEN", "og_fixture_control")
        .env("OMNIGRAPH_CONTROL_API", &api.origin)
        .args(["--profile", "managed-account", "organization"])
        .args(arguments)
        .stdout(Stdio::from(writer));
    let output = command.output().unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("invite-key"));
    let path = organization_record(temp.path());
    let original = fs::read(&path).unwrap();
    let lock = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path.with_file_name("requests.lock"))
        .unwrap();
    lock.lock().unwrap();
    let output = output_failure(organization_cli(temp.path(), &api.origin).args(arguments));
    assert_eq!(
        parse_stdout_json(&output)["type"],
        "organization_submission_busy"
    );
    assert_eq!(api.workflow_requests().len(), 1);
    assert_eq!(fs::read(&path).unwrap(), original);
    drop(lock);
    output_success(organization_cli(temp.path(), &api.origin).args(arguments));
    assert_eq!(api.workflow_requests().len(), 2);
    assert_eq!(
        api.workflow_requests()[0].body,
        api.workflow_requests()[1].body
    );
    assert_eq!(fs::read(&path).unwrap(), original);
    api.assert_complete();
}

#[test]
fn managed_workload_explicit_token_and_clear_use_only_invocation_custody() {
    let temp = tempdir().unwrap();
    let endpoint = "https://graph.example.invalid";
    let (api, tokens) = IntentApiFixture::workload_identity_issuer(endpoint, 1);
    let provider = IntentApiFixture::new(vec![IntentReply::json(
        200,
        serde_json::json!({"access_token":"oauth-initial","token_type":"Bearer","expires_in":600}),
    )]);
    write_managed_data_target(temp.path(), &api.origin, endpoint);
    let home = managed_home(temp.path());
    let config = home.join("config.yaml");
    let mut document: Value = yaml_serde::from_str(&fs::read_to_string(&config).unwrap()).unwrap();
    document["profiles"]["managed-account"]["auth"] = serde_json::json!({
        "provider":"oauth_client_credentials",
        "token_endpoint":format!("{}/oauth2/token", provider.origin),
        "client_id":"client-one","client_secret":{"env":"OG_FIXTURE_CLIENT_SECRET"}});
    fs::write(&config, yaml_serde::to_string(&document).unwrap()).unwrap();
    let output = output_success(
        cli()
            .env("OMNIGRAPH_HOME", &home)
            .env("SSL_CERT_FILE", crate::support::tls_gateway::ca_path())
            .env("OG_FIXTURE_CLIENT_SECRET", "fixture-private-secret")
            .env(
                "DBUS_SESSION_BUS_ADDRESS",
                "unix:path=/nonexistent/omnigraph-no-keyring",
            )
            .current_dir(temp.path())
            .timeout(std::time::Duration::from_secs(15))
            .args(["cluster", "token", "--target", "managed-test", "--json"]),
    );
    let result = parse_stdout_json(&output);
    assert_eq!(result["data"]["actor"], "principal:principal-one");
    assert!(result["data"].get("token").is_none());
    let printed = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    for secret in ["fixture-private-secret", "oauth-initial", &tokens[0]] {
        assert!(!printed.contains(secret));
    }
    assert_eq!(provider.requests().len(), 1);
    assert_eq!(api.workflow_requests().len(), 1);
    assert_eq!(
        api.workflow_requests()[0].path,
        "/v1/clusters/managed-test/tokens"
    );
    provider.assert_complete();
    api.assert_complete();

    // Clear is local even when the provider is unreachable and no secret exists.
    document["profiles"]["managed-account"]["auth"]["token_endpoint"] =
        serde_json::json!("https://provider.example.invalid/oauth2/token");
    fs::write(&config, yaml_serde::to_string(&document).unwrap()).unwrap();
    let cleared = output_success(
        cli()
            .env("OMNIGRAPH_HOME", &home)
            .env_remove("OG_FIXTURE_CLIENT_SECRET")
            .env(
                "DBUS_SESSION_BUS_ADDRESS",
                "unix:path=/nonexistent/omnigraph-no-keyring",
            )
            .timeout(std::time::Duration::from_secs(5))
            .args([
                "cluster",
                "token",
                "--clear",
                "--target",
                "managed-test",
                "--json",
            ]),
    );
    assert_eq!(
        parse_stdout_json(&cleared)["data"]["local_credential_removed"],
        false
    );
    assert_eq!(provider.requests().len(), 1);
    assert_eq!(api.workflow_requests().len(), 1);
}

#[test]
fn managed_workload_token_exchange_refuses_redirects_and_errors_without_secret_output() {
    for status in [302, 401] {
        let temp = tempdir().unwrap();
        let api = lifecycle_fixture(vec![]);
        let provider = IntentApiFixture::new(vec![IntentReply {
            status,
            headers: vec![(
                "Location".into(),
                "https://other.example.invalid/redirected".into(),
            )],
            body: br#"{"error":"fixture-provider-private-response"}"#.to_vec(),
        }]);
        write_managed_target(temp.path(), &api.origin);
        let home = managed_home(temp.path());
        let config = home.join("config.yaml");
        let mut document: Value =
            yaml_serde::from_str(&fs::read_to_string(&config).unwrap()).unwrap();
        document["profiles"]["managed-account"]["auth"] = serde_json::json!({
            "provider":"oauth_client_credentials", "token_endpoint":format!("{}/oauth2/token", provider.origin),
            "client_id":"client-one", "client_secret":{"env":"OG_FIXTURE_CLIENT_SECRET"}});
        fs::write(&config, yaml_serde::to_string(&document).unwrap()).unwrap();
        let output = output_failure(
            cli()
                .env("OMNIGRAPH_HOME", &home)
                .env("SSL_CERT_FILE", crate::support::tls_gateway::ca_path())
                .env("OG_FIXTURE_CLIENT_SECRET", "fixture-private-secret")
                .timeout(std::time::Duration::from_secs(10))
                .args(["cluster", "token", "--target", "managed-test", "--json"]),
        );
        let printed = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        for secret in [
            "fixture-private-secret",
            "fixture-provider-private-response",
        ] {
            assert!(!printed.contains(secret));
        }
        assert_eq!(provider.requests().len(), 1);
        assert!(api.requests().is_empty());
        provider.assert_complete();
        api.assert_complete();
        assert_no_core_effects(temp.path());
    }
}

const APPLICATION_SECRET: &str = "fixture-client-secret-stays-in-its-file";
const ROTATED_SECRET: &str = "fixture-rotated-client-secret-stays-in-its-file";
const APPLICATION_TOKEN_ENDPOINT: &str = "https://auth.example.test/oauth2/token";

fn team_application(client: &str, name: &str) -> Value {
    serde_json::json!({"client_id":client,"organization_id":"account-one","name":name,"permissions":["status"],"actor_id":format!("principal:01P{client}"),"created_at":"2026-11-25T10:00:00Z","updated_at":"2026-11-25T10:00:00Z"})
}

fn application_page(applications: Vec<Value>, after: Option<&str>) -> Value {
    serde_json::json!({"data":{"organization_id":"account-one","applications":applications,"after":after,"grantable_permissions":["create","status"],"token_endpoint":APPLICATION_TOKEN_ENDPOINT},"meta":{"provenance":"service_db"}})
}

fn application_secret(id: &str) -> Value {
    serde_json::json!({"id":id,"secret_hint":"ets","created_at":"2026-11-25T10:00:00Z","updated_at":"2026-11-25T10:00:00Z"})
}

fn application_secret_page(ids: &[&str]) -> Value {
    serde_json::json!({"data":{"client_id":"client_one","secrets":ids.iter().map(|id| application_secret(id)).collect::<Vec<_>>(),"after":null},"meta":{}})
}

fn generated_secret(id: &str, secret: Option<&str>) -> Value {
    serde_json::json!({"data":{"client_id":"client_one","secret":application_secret(id),"client_secret":secret},"meta":{}})
}

/// Neither stream, in any form, carries a disclosed secret.
fn assert_no_secret_output(output: &std::process::Output) {
    let printed = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    for secret in [APPLICATION_SECRET, ROTATED_SECRET] {
        assert!(!printed.contains(secret), "{printed}");
    }
}

/// No operator-home file but the named secret file holds a secret: not the
/// operator config, request custody or credential state.
fn assert_secret_only_in(root: &std::path::Path, secret_file: &std::path::Path) {
    let mut pending = vec![root.to_owned()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else if path != secret_file {
                let text = String::from_utf8_lossy(&fs::read(&path).unwrap()).into_owned();
                for secret in [APPLICATION_SECRET, ROTATED_SECRET] {
                    assert!(!text.contains(secret), "{} holds a secret", path.display());
                }
            }
        }
    }
}

#[cfg(unix)]
fn assert_owner_only(path: &std::path::Path) {
    use std::os::unix::fs::PermissionsExt;
    let mode = fs::metadata(path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600, "{mode:o}");
}

fn application_records(root: &std::path::Path) -> Value {
    let path = organization_record(root).with_file_name("m2m-applications.json");
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

#[test]
fn managed_organization_m2m_applications_list_follows_every_page_and_shows_actor_ids() {
    for json in [true, false] {
        let temp = tempdir().unwrap();
        let api = lifecycle_fixture(vec![
            IntentReply::json(
                200,
                application_page(
                    vec![team_application("client_one", "ci bot")],
                    Some("cursor/2"),
                ),
            ),
            IntentReply::json(
                200,
                application_page(vec![team_application("client_two", "etl")], None),
            ),
        ]);
        let mut command = organization_cli(temp.path(), &api.origin);
        command.args(["m2m-applications", "list"]);
        if json {
            command.arg("--json");
        }
        let output = output_success(&mut command);
        if json {
            let body = parse_stdout_json(&output);
            assert_eq!(body["data"]["applications"].as_array().unwrap().len(), 2);
            assert_eq!(body["data"]["applications"][1]["client_id"], "client_two");
            assert_eq!(body["data"]["after"], Value::Null);
            assert_eq!(body["data"]["token_endpoint"], APPLICATION_TOKEN_ENDPOINT);
            assert_eq!(
                body["data"]["grantable_permissions"],
                serde_json::json!(["create", "status"])
            );
        } else {
            let text = String::from_utf8_lossy(&output.stdout);
            for expected in [
                "ci bot",
                "client_two",
                "principal:01Pclient_one",
                "ACTOR ID",
                APPLICATION_TOKEN_ENDPOINT,
                "Permissions you can grant: create, status",
                "no graph access",
            ] {
                assert!(text.contains(expected), "{text}");
            }
        }
        let requests = api.workflow_requests();
        assert_control_request(
            &requests[0],
            "GET",
            "/v1/organization/m2m-applications",
            Value::Null,
            None,
        );
        assert_control_request(
            &requests[1],
            "GET",
            "/v1/organization/m2m-applications?after=cursor%2F2",
            Value::Null,
            None,
        );
        assert!(!temp.path().join(".omnigraph").exists());
        api.assert_complete();
    }
    // A foreign application, an actor ID that is not `principal:<id>` or a repeated
    // cursor refuses the whole listing.
    for replies in [
        vec![application_page(
            vec![{
                let mut application = team_application("client_one", "ci");
                application["organization_id"] = serde_json::json!("account-two");
                application
            }],
            None,
        )],
        vec![application_page(
            vec![{
                let mut application = team_application("client_one", "ci");
                application["actor_id"] = serde_json::json!("someone-else");
                application
            }],
            None,
        )],
        vec![
            application_page(vec![], Some("same")),
            application_page(vec![], Some("same")),
        ],
    ] {
        let temp = tempdir().unwrap();
        let api = lifecycle_fixture(
            replies
                .into_iter()
                .map(|reply| IntentReply::json(200, reply))
                .collect(),
        );
        let output = output_failure(organization_cli(temp.path(), &api.origin).args([
            "m2m-applications",
            "list",
            "--json",
        ]));
        assert_eq!(parse_stdout_json(&output)["type"], "api_response_invalid");
        api.assert_complete();
    }
}

#[test]
fn managed_organization_m2m_application_create_delivers_its_secret_only_to_the_named_file() {
    for json in [true, false] {
        let temp = tempdir().unwrap();
        let api = lifecycle_fixture(vec![
            IntentReply::json(200, application_page(vec![], None)),
            IntentReply::json(
                201,
                serde_json::json!({"data":{"application":team_application("client_one", "ci bot")},"meta":{}}),
            ),
            IntentReply::json(201, generated_secret("sec_one", Some(APPLICATION_SECRET))),
        ]);
        fs::create_dir_all(temp.path().join("secrets")).unwrap();
        let secret_file = temp.path().join("secrets/ci-secret");
        let arguments = [
            "m2m-applications",
            "create",
            "ci bot",
            "--permission",
            "status",
            "--client-secret-file",
            secret_file.to_str().unwrap(),
            "--create-profile",
            "ci",
            "--idempotency-key",
            "application-key",
        ];
        let run = || {
            let mut command = organization_cli(temp.path(), &api.origin);
            command.args(arguments);
            if json {
                command.arg("--json");
            }
            output_success(&mut command)
        };
        let output = run();
        assert_no_secret_output(&output);
        if json {
            let body = parse_stdout_json(&output);
            assert_eq!(body["data"]["application"]["client_id"], "client_one");
            assert_eq!(
                body["data"]["application"]["actor_id"],
                "principal:01Pclient_one"
            );
            assert_eq!(body["data"]["secret_id"], "sec_one");
            assert_eq!(
                body["data"]["client_secret_file"],
                secret_file.to_str().unwrap()
            );
            assert_eq!(body["data"]["profile"], "ci");
        } else {
            let text = String::from_utf8_lossy(&output.stdout);
            for expected in [
                "Client ID: client_one",
                "Actor ID: principal:01Pclient_one",
                "Client secret sec_one written to",
                "Profile: ci",
                "no graph access",
            ] {
                assert!(text.contains(expected), "{text}");
            }
        }
        assert_eq!(
            fs::read_to_string(&secret_file).unwrap(),
            APPLICATION_SECRET
        );
        #[cfg(unix)]
        assert_owner_only(&secret_file);
        let requests = api.workflow_requests();
        assert_eq!(requests.len(), 3);
        assert_control_request(
            &requests[0],
            "GET",
            "/v1/organization/m2m-applications",
            Value::Null,
            None,
        );
        assert_control_request(
            &requests[1],
            "POST",
            "/v1/organization/m2m-applications",
            serde_json::json!({"organization_id":"account-one","name":"ci bot","permissions":["status"]}),
            Some("application-key:application"),
        );
        assert_control_request(
            &requests[2],
            "POST",
            "/v1/organization/m2m-applications/client_one/secrets",
            serde_json::json!({"organization_id":"account-one"}),
            Some("application-key:secret"),
        );
        let config: Value = yaml_serde::from_str(
            &fs::read_to_string(managed_home(temp.path()).join("config.yaml")).unwrap(),
        )
        .unwrap();
        let profile = &config["profiles"]["ci"];
        assert_eq!(profile["api"], config["profiles"]["managed-account"]["api"]);
        assert_eq!(profile["organization_id"], "account-one");
        assert_eq!(
            profile["auth"],
            serde_json::json!({"provider":"oauth_client_credentials","token_endpoint":APPLICATION_TOKEN_ENDPOINT,"client_id":"client_one","client_secret":{"file":secret_file}})
        );
        assert_eq!(
            profile["transport"],
            config["profiles"]["managed-account"]["transport"]
        );
        assert_secret_only_in(temp.path(), &secret_file);

        // The identical request finds its retained, delivered result and
        // writes nothing again.
        let again = run();
        assert_no_secret_output(&again);
        assert_eq!(api.workflow_requests().len(), 3);
        assert_eq!(
            fs::read_to_string(&secret_file).unwrap(),
            APPLICATION_SECRET
        );
        api.assert_complete();
    }
}

#[test]
fn managed_organization_m2m_application_create_refuses_unsafe_destinations_before_any_write() {
    let temp = tempdir().unwrap();
    let api = lifecycle_fixture(vec![]);
    write_managed_target(temp.path(), &api.origin);
    let config_path = managed_home(temp.path()).join("config.yaml");
    let mut config: Value =
        yaml_serde::from_str(&fs::read_to_string(&config_path).unwrap()).unwrap();
    config["profiles"]["taken"] = config["profiles"]["managed-account"].clone();
    fs::write(&config_path, yaml_serde::to_string(&config).unwrap()).unwrap();
    let existing = temp.path().join("existing-secret");
    fs::write(&existing, "keep me").unwrap();
    let fresh = temp.path().join("fresh-secret");
    let slashed = format!("{}/", fresh.display());
    let key = "k".repeat(201);
    for (arguments, kind) in [
        (
            vec!["--client-secret-file", existing.to_str().unwrap()],
            "m2m_application_secret_file_exists",
        ),
        (
            vec![
                "--client-secret-file",
                temp.path().join("missing/secret").to_str().unwrap(),
            ],
            "m2m_application_secret_file_invalid",
        ),
        // Regression (review of PR 1546): a slash-terminated destination
        // was accepted and failed only after the client secret existed.
        (
            vec!["--client-secret-file", &slashed],
            "m2m_application_secret_file_invalid",
        ),
        (
            vec![
                "--client-secret-file",
                fresh.to_str().unwrap(),
                "--create-profile",
                "taken",
            ],
            "m2m_application_profile_exists",
        ),
        (
            vec![
                "--client-secret-file",
                fresh.to_str().unwrap(),
                "--create-profile",
                "managed-account",
            ],
            "m2m_application_profile_invalid",
        ),
        (
            vec![
                "--client-secret-file",
                fresh.to_str().unwrap(),
                "--permission",
                "members_manage",
            ],
            "m2m_application_permissions_invalid",
        ),
        (
            vec![
                "--client-secret-file",
                fresh.to_str().unwrap(),
                "--idempotency-key",
                &key,
            ],
            "idempotency_key_invalid",
        ),
    ] {
        let mut command = organization_cli(temp.path(), &api.origin);
        command
            .args(["m2m-applications", "create", "ci", "--json"])
            .args(&arguments);
        if !arguments.contains(&"--idempotency-key") {
            command.args(["--idempotency-key", "refused-key"]);
        }
        let output = command.output().unwrap();
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        assert_eq!(parse_stdout_json(&output)["type"], kind, "{arguments:?}");
    }
    assert!(api.workflow_requests().is_empty());
    assert_eq!(fs::read_to_string(&existing).unwrap(), "keep me");
    assert!(!fresh.exists());
    let after: Value = yaml_serde::from_str(&fs::read_to_string(&config_path).unwrap()).unwrap();
    assert_eq!(after, config);

    // The profile is written from the types this CLI knows, so a file with a
    // field it does not know refuses before the application is created.
    let mut unknown = config.clone();
    unknown["profiles"]["managed-account"]["colour"] = Value::from("blue");
    let unknown = yaml_serde::to_string(&unknown).unwrap();
    fs::write(&config_path, &unknown).unwrap();
    let output = organization_cli(temp.path(), &api.origin)
        .args(["m2m-applications", "create", "ci", "--json"])
        .args(["--client-secret-file", fresh.to_str().unwrap()])
        .args(["--create-profile", "ci", "--idempotency-key", "unknown-key"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let refusal = parse_stdout_json(&output);
    assert_eq!(refusal["type"], "operator_config_invalid", "{refusal}");
    assert!(
        refusal["detail"]
            .as_str()
            .unwrap()
            .contains("profiles.managed-account.colour"),
        "{refusal}"
    );
    assert!(api.workflow_requests().is_empty());
    assert!(!fresh.exists());
    assert_eq!(fs::read_to_string(&config_path).unwrap(), unknown);
    api.assert_complete();
}

#[test]
fn managed_organization_m2m_application_secret_lost_in_delivery_is_reported_by_id_never_resent() {
    let temp = tempdir().unwrap();
    let api = lifecycle_fixture(vec![
        IntentReply::json(200, application_page(vec![], None)),
        IntentReply::json(
            201,
            serde_json::json!({"data":{"application":team_application("client_one", "ci")},"meta":{}}),
        ),
        IntentReply::json(
            503,
            serde_json::json!({"type":"provider_unavailable","title":"provider unavailable","status":503}),
        ),
        // The identical retry replays the stored receipt, which never holds a secret.
        IntentReply::json(201, generated_secret("sec_one", None)),
    ]);
    let secret_file = temp.path().join("ci-secret");
    let arguments = [
        "m2m-applications",
        "create",
        "ci",
        "--permission",
        "status",
        "--client-secret-file",
        secret_file.to_str().unwrap(),
        "--create-profile",
        "ci",
        "--idempotency-key",
        "lost-key",
    ];
    let first = output_failure(organization_cli(temp.path(), &api.origin).args(arguments));
    assert_eq!(first.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&first.stderr)
            .contains("repeat the identical request with the same key"),
        "{first:?}"
    );
    assert!(!secret_file.exists());
    let records = application_records(temp.path());
    assert_eq!(
        records[0]["progress"]["application"]["client_id"],
        "client_one"
    );
    assert_eq!(records[0]["progress"]["delivered"], Value::Null);

    for json in [false, true] {
        let mut command = organization_cli(temp.path(), &api.origin);
        command.args(arguments);
        if json {
            command.arg("--json");
        }
        let output = output_failure(&mut command);
        assert_no_secret_output(&output);
        let report = if json {
            let body = parse_stdout_json(&output);
            assert_eq!(body["type"], "m2m_application_secret_undelivered");
            assert_eq!(body["secret_id"], "sec_one");
            body["detail"].as_str().unwrap().to_owned()
        } else {
            String::from_utf8_lossy(&output.stderr).into_owned()
        };
        assert!(report.contains("Revoke client secret sec_one"), "{report}");
        assert!(
            report.contains("secret rotate --application-profile ci"),
            "{report}"
        );
        assert!(
            !String::from_utf8_lossy(&output.stderr).contains("repeat the identical request"),
            "{output:?}"
        );
        if !json {
            // The second replay has no further reply; exactly one was scripted.
            break;
        }
    }
    let requests = api.workflow_requests();
    // Neither retry created the application again or listed again.
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[2].path, requests[3].path);
    assert_eq!(requests[2].body, requests[3].body);
    assert_eq!(
        requests[3]
            .headers
            .get("idempotency-key")
            .map(String::as_str),
        Some("lost-key:secret")
    );
    assert!(!secret_file.exists());
    assert_secret_only_in(temp.path(), &secret_file);
    api.assert_complete();
}

/// A configured application profile `ci` whose client secret file holds `old`.
fn write_application_profile(
    root: &std::path::Path,
    origin: &str,
    token_endpoint: &str,
) -> std::path::PathBuf {
    write_managed_target(root, origin);
    let secret_file = root.join("ci-secret");
    fs::write(&secret_file, "old-client-secret").unwrap();
    let path = managed_home(root).join("config.yaml");
    let mut config: Value = yaml_serde::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
    config["profiles"]["ci"] = serde_json::json!({"api":origin,"organization_id":"account-one","auth":{
        "provider":"oauth_client_credentials","token_endpoint":token_endpoint,
        "client_id":"client_one","client_secret":{"file":secret_file}}});
    fs::write(&path, yaml_serde::to_string(&config).unwrap()).unwrap();
    secret_file
}

fn token_reply(status: u16) -> IntentReply {
    if status == 200 {
        IntentReply::json(
            200,
            serde_json::json!({"access_token":"oauth-application-token","token_type":"Bearer","expires_in":300}),
        )
    } else {
        IntentReply::json(status, serde_json::json!({"error":"invalid_client"}))
    }
}

fn rotate_cli(root: &std::path::Path, origin: &str) -> assert_cmd::Command {
    let mut command = organization_cli(root, origin);
    command
        .env("SSL_CERT_FILE", crate::support::tls_gateway::ca_path())
        .args([
            "m2m-applications",
            "secret",
            "rotate",
            "--application-profile",
            "ci",
        ]);
    command
}

fn revoked_secret(id: &str) -> Value {
    serde_json::json!({"data":{"client_id":"client_one","secret_id":id,"revoked":true},"meta":{}})
}

#[test]
fn managed_organization_m2m_application_rotation_proves_the_new_secret_before_revoking_the_old() {
    for json in [true, false] {
        let temp = tempdir().unwrap();
        let provider = IntentApiFixture::new(vec![token_reply(200), token_reply(200)]);
        let api = lifecycle_fixture(vec![
            IntentReply::json(200, application_secret_page(&["sec_old"])),
            IntentReply::json(201, generated_secret("sec_new", Some(ROTATED_SECRET))),
            IntentReply::json(200, revoked_secret("sec_old")),
            IntentReply::json(200, revoked_secret("sec_old")),
        ]);
        let secret_file = write_application_profile(
            temp.path(),
            &api.origin,
            &format!("{}/oauth2/token", provider.origin),
        );
        let run = || {
            let mut command = rotate_cli(temp.path(), &api.origin);
            command.args(["--idempotency-key", "rotate-key"]);
            if json {
                command.arg("--json");
            }
            output_success(&mut command)
        };
        let output = run();
        assert_no_secret_output(&output);
        if json {
            let body = parse_stdout_json(&output);
            assert_eq!(body["data"]["secret_id"], "sec_new");
            assert_eq!(body["data"]["revoked"], serde_json::json!(["sec_old"]));
            assert_eq!(body["data"]["proved"], true);
        } else {
            let text = String::from_utf8_lossy(&output.stdout);
            assert!(text.contains("Token exchange: succeeded"), "{text}");
            assert!(text.contains("Revoked: sec_old"), "{text}");
        }
        assert_eq!(fs::read_to_string(&secret_file).unwrap(), ROTATED_SECRET);
        #[cfg(unix)]
        assert_owner_only(&secret_file);
        // The proof sent the new secret, and only to the token endpoint.
        let exchange = &provider.requests()[0];
        assert_eq!(exchange.path, "/oauth2/token");
        assert_eq!(exchange.body["client_id"], "client_one");
        assert_eq!(exchange.body["client_secret"], ROTATED_SECRET);
        let requests = api.workflow_requests();
        assert_control_request(
            &requests[0],
            "GET",
            "/v1/organization/m2m-applications/client_one/secrets",
            Value::Null,
            None,
        );
        assert_control_request(
            &requests[1],
            "POST",
            "/v1/organization/m2m-applications/client_one/secrets",
            serde_json::json!({"organization_id":"account-one"}),
            Some("rotate-key:secret"),
        );
        assert_control_request(
            &requests[2],
            "POST",
            "/v1/organization/m2m-applications/client_one/secrets/sec_old:revoke",
            serde_json::json!({"organization_id":"account-one"}),
            Some("rotate-key:revoke-0"),
        );
        assert_secret_only_in(temp.path(), &secret_file);

        // The identical request generates nothing again: it proves the
        // delivered secret and repeats the exact revocation.
        assert_no_secret_output(&run());
        let requests = api.workflow_requests();
        assert_eq!(requests.len(), 4);
        assert_eq!(requests[3].path, requests[2].path);
        assert_eq!(
            requests[3].headers.get("idempotency-key"),
            requests[2].headers.get("idempotency-key")
        );
        assert_eq!(fs::read_to_string(&secret_file).unwrap(), ROTATED_SECRET);
        provider.assert_complete();
        api.assert_complete();
    }
}

#[test]
fn managed_organization_m2m_application_rotation_keeps_both_secrets_until_the_exchange_succeeds() {
    let temp = tempdir().unwrap();
    let provider = IntentApiFixture::new(vec![token_reply(401), token_reply(200)]);
    let api = lifecycle_fixture(vec![
        IntentReply::json(200, application_secret_page(&["sec_old"])),
        IntentReply::json(201, generated_secret("sec_new", Some(ROTATED_SECRET))),
        IntentReply::json(200, revoked_secret("sec_old")),
    ]);
    let secret_file = write_application_profile(
        temp.path(),
        &api.origin,
        &format!("{}/oauth2/token", provider.origin),
    );
    let failed = output_failure(rotate_cli(temp.path(), &api.origin).args([
        "--idempotency-key",
        "rotate-key",
        "--json",
    ]));
    assert_no_secret_output(&failed);
    let body = parse_stdout_json(&failed);
    assert_eq!(body["type"], "m2m_application_secret_unproven");
    assert_eq!(body["secret_id"], "sec_new");
    let detail = body["detail"].as_str().unwrap();
    assert!(
        detail.contains("Nothing was revoked") && detail.contains("same key"),
        "{detail}"
    );
    assert!(!detail.contains("invalid_client"), "{detail}");
    // The new secret stays in the file; no revocation was sent.
    assert_eq!(fs::read_to_string(&secret_file).unwrap(), ROTATED_SECRET);
    assert_eq!(api.workflow_requests().len(), 2);

    let output = output_success(
        rotate_cli(temp.path(), &api.origin).args(["--idempotency-key", "rotate-key"]),
    );
    assert_no_secret_output(&output);
    let requests = api.workflow_requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(
        requests[2].path,
        "/v1/organization/m2m-applications/client_one/secrets/sec_old:revoke"
    );
    assert_eq!(provider.requests().len(), 2);
    assert_secret_only_in(temp.path(), &secret_file);
    provider.assert_complete();
    api.assert_complete();
}

#[test]
fn managed_organization_m2m_application_rotation_with_several_secrets_needs_an_explicit_revocation()
{
    let temp = tempdir().unwrap();
    let api = lifecycle_fixture(vec![
        IntentReply::json(200, application_secret_page(&["sec_a", "sec_b"])),
        IntentReply::json(200, application_secret_page(&["sec_a", "sec_b"])),
    ]);
    let secret_file =
        write_application_profile(temp.path(), &api.origin, APPLICATION_TOKEN_ENDPOINT);
    let output = output_failure(rotate_cli(temp.path(), &api.origin).args([
        "--idempotency-key",
        "ambiguous-key",
        "--json",
    ]));
    let body = parse_stdout_json(&output);
    assert_eq!(body["type"], "m2m_application_secret_ambiguous");
    let detail = body["detail"].as_str().unwrap();
    assert!(detail.contains("sec_a") && detail.contains("sec_b") && detail.contains("--revoke"));
    let output = output_failure(rotate_cli(temp.path(), &api.origin).args([
        "--revoke",
        "sec_c",
        "--idempotency-key",
        "missing-key",
        "--json",
    ]));
    assert_eq!(
        parse_stdout_json(&output)["type"],
        "m2m_application_secret_not_found"
    );
    assert!(
        api.workflow_requests()
            .iter()
            .all(|request| request.method == "GET"),
        "no secret was generated or revoked"
    );
    assert_eq!(
        fs::read_to_string(&secret_file).unwrap(),
        "old-client-secret"
    );
    // Only a client-credentials profile with a file source can be rotated.
    let output = output_failure(organization_cli(temp.path(), &api.origin).args([
        "m2m-applications",
        "secret",
        "rotate",
        "--application-profile",
        "managed-account",
        "--idempotency-key",
        "admin-key",
        "--json",
    ]));
    assert_eq!(
        parse_stdout_json(&output)["type"],
        "m2m_application_profile_invalid"
    );
    api.assert_complete();
}

#[test]
fn managed_organization_m2m_application_revoke_resolves_once_and_requires_confirmation() {
    let listing = application_page(
        vec![
            team_application("client_one", "ci bot"),
            team_application("client_two", "etl"),
            team_application("client_three", "etl"),
        ],
        None,
    );
    let temp = tempdir().unwrap();
    let api = lifecycle_fixture(vec![
        IntentReply::json(200, listing.clone()),
        IntentReply::json(200, listing.clone()),
        IntentReply::json(
            200,
            serde_json::json!({"data":{"client_id":"client_one","deleted":true},"meta":{}}),
        ),
        IntentReply::json(200, listing.clone()),
        IntentReply::json(200, listing.clone()),
        IntentReply::json(
            200,
            serde_json::json!({"data":{"client_id":"client_two","deleted":true},"meta":{}}),
        ),
    ]);
    // Without --yes a noninteractive or JSON run refuses before the write.
    let output = output_failure(organization_cli(temp.path(), &api.origin).args([
        "m2m-applications",
        "delete",
        "ci bot",
        "--idempotency-key",
        "delete-key",
        "--json",
    ]));
    assert_eq!(parse_stdout_json(&output)["type"], "confirmation_required");
    assert!(
        parse_stdout_json(&output)["detail"]
            .as_str()
            .unwrap()
            .contains("--yes"),
        "{output:?}"
    );
    let output = output_success(organization_cli(temp.path(), &api.origin).args([
        "m2m-applications",
        "delete",
        "ci bot",
        "--idempotency-key",
        "delete-key-2",
        "--yes",
    ]));
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(text.contains("ci bot (client_one) deleted"), "{text}");
    assert!(text.contains("principal:01Pclient_one"), "{text}");
    // A shared name is ambiguous; the exact client ID selects one application.
    let output = output_failure(organization_cli(temp.path(), &api.origin).args([
        "m2m-applications",
        "delete",
        "etl",
        "--idempotency-key",
        "delete-etl",
        "--yes",
        "--json",
    ]));
    assert_eq!(
        parse_stdout_json(&output)["type"],
        "m2m_application_ambiguous"
    );
    output_success(organization_cli(temp.path(), &api.origin).args([
        "m2m-applications",
        "delete",
        "client_two",
        "--idempotency-key",
        "delete-etl-client",
        "--yes",
    ]));
    let posts: Vec<_> = api
        .workflow_requests()
        .into_iter()
        .filter(|request| request.method == "POST")
        .collect();
    assert_eq!(posts.len(), 2);
    assert_control_request(
        &posts[0],
        "POST",
        "/v1/organization/m2m-applications/client_one:delete",
        serde_json::json!({"organization_id":"account-one"}),
        Some("delete-key-2"),
    );
    assert_eq!(
        posts[1].path,
        "/v1/organization/m2m-applications/client_two:delete"
    );
    api.assert_complete();
}

/// Regression (review of PR 1546): replaying a completed
/// `create --replace-profile` wrote its profile again, overwriting a profile
/// a later request had installed under the same name.
#[test]
fn managed_organization_m2m_application_create_replay_never_rewrites_its_profile() {
    let temp = tempdir().unwrap();
    let api = lifecycle_fixture(vec![
        IntentReply::json(200, application_page(vec![], None)),
        IntentReply::json(
            201,
            serde_json::json!({"data":{"application":team_application("client_one", "ci")},"meta":{}}),
        ),
        IntentReply::json(201, generated_secret("sec_one", Some(APPLICATION_SECRET))),
    ]);
    write_managed_target(temp.path(), &api.origin);
    let config_path = managed_home(temp.path()).join("config.yaml");
    let mut config: Value =
        yaml_serde::from_str(&fs::read_to_string(&config_path).unwrap()).unwrap();
    config["profiles"]["ci"] = config["profiles"]["managed-account"].clone();
    fs::write(&config_path, yaml_serde::to_string(&config).unwrap()).unwrap();
    let secret_file = temp.path().join("ci-secret");
    let run = || {
        output_success(organization_cli(temp.path(), &api.origin).args([
            "m2m-applications",
            "create",
            "ci",
            "--permission",
            "status",
            "--client-secret-file",
            secret_file.to_str().unwrap(),
            "--create-profile",
            "ci",
            "--replace-profile",
            "--idempotency-key",
            "replace-key",
            "--json",
        ]))
    };
    run();
    let mut later: Value =
        yaml_serde::from_str(&fs::read_to_string(&config_path).unwrap()).unwrap();
    assert_eq!(later["profiles"]["ci"]["auth"]["client_id"], "client_one");
    // A later request installs another application under the same profile.
    later["profiles"]["ci"]["auth"]["client_id"] = serde_json::json!("client_later");
    fs::write(&config_path, yaml_serde::to_string(&later).unwrap()).unwrap();
    let before = fs::read(&config_path).unwrap();
    assert_no_secret_output(&run());
    assert_eq!(fs::read(&config_path).unwrap(), before);
    assert_eq!(api.workflow_requests().len(), 3);
    api.assert_complete();
}

/// Regression (review of PR 1546): a same-key rotation retry proved whatever
/// the file held and then revoked the earlier client secret, even after the
/// operator had restored that secret to the file.
#[test]
fn managed_organization_m2m_application_rotation_retry_never_revokes_a_restored_secret() {
    let temp = tempdir().unwrap();
    let provider = IntentApiFixture::new(vec![token_reply(401)]);
    let api = lifecycle_fixture(vec![
        IntentReply::json(200, application_secret_page(&["sec_old"])),
        IntentReply::json(201, generated_secret("sec_new", Some(ROTATED_SECRET))),
    ]);
    let secret_file = write_application_profile(
        temp.path(),
        &api.origin,
        &format!("{}/oauth2/token", provider.origin),
    );
    let failed = output_failure(rotate_cli(temp.path(), &api.origin).args([
        "--idempotency-key",
        "rotate-key",
        "--json",
    ]));
    assert_eq!(
        parse_stdout_json(&failed)["type"],
        "m2m_application_secret_unproven"
    );
    // The operator rolls back by restoring the earlier client secret.
    fs::write(&secret_file, "old-client-secret").unwrap();
    for json in [true, false] {
        let mut command = rotate_cli(temp.path(), &api.origin);
        command.args(["--idempotency-key", "rotate-key"]);
        if json {
            command.arg("--json");
        }
        let output = output_failure(&mut command);
        assert_no_secret_output(&output);
        let report = if json {
            let body = parse_stdout_json(&output);
            assert_eq!(body["type"], "m2m_application_secret_file_changed");
            assert_eq!(body["secret_id"], "sec_new");
            body["detail"].as_str().unwrap().to_owned()
        } else {
            String::from_utf8_lossy(&output.stderr).into_owned()
        };
        assert!(report.contains("nothing was proven or revoked"), "{report}");
    }
    // No exchange with the restored value and no revocation was sent.
    assert_eq!(provider.requests().len(), 1);
    assert_eq!(api.workflow_requests().len(), 2);
    assert_eq!(
        fs::read_to_string(&secret_file).unwrap(),
        "old-client-secret"
    );
    provider.assert_complete();
    api.assert_complete();
}

/// Regression (review of PR 1546): `--stats` naming the client secret file
/// overwrote the delivered secret with statistics after the command
/// succeeded. Every collision with another output refuses before anything,
/// the statistics recorder included, writes.
#[test]
fn managed_organization_m2m_application_secret_file_never_shares_a_path_with_another_output() {
    let temp = tempdir().unwrap();
    let api = lifecycle_fixture(vec![]);
    let secret_file =
        write_application_profile(temp.path(), &api.origin, APPLICATION_TOKEN_ENDPOINT);
    let fresh = temp.path().join("fresh-secret");
    let config = managed_home(temp.path()).join("config.yaml");
    let custody = managed_home(temp.path())
        .join("organization")
        .join("secret");
    fs::create_dir_all(custody.parent().unwrap()).unwrap();
    let config_before = fs::read(&config).unwrap();
    for (destination, stats) in [
        (fresh.clone(), Some(fresh.clone())),
        (config.clone(), None),
        (custody.clone(), None),
    ] {
        let mut command = organization_cli(temp.path(), &api.origin);
        if let Some(stats) = &stats {
            command.arg("--stats").arg(stats);
        }
        command.args([
            "m2m-applications",
            "create",
            "ci",
            "--client-secret-file",
            destination.to_str().unwrap(),
            "--replace-client-secret-file",
            "--idempotency-key",
            "collision-key",
            "--json",
        ]);
        let output = command.output().unwrap();
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        assert_eq!(
            parse_stdout_json(&output)["type"],
            "m2m_application_secret_file_collision",
            "{destination:?}"
        );
    }
    assert!(
        !fresh.exists(),
        "the statistics recorder wrote the refused path"
    );
    assert!(!custody.exists());
    assert_eq!(fs::read(&config).unwrap(), config_before);
    // Rotation's destination comes from the profile; its file is unchanged.
    let output = output_failure(
        rotate_cli(temp.path(), &api.origin)
            .arg("--stats")
            .arg(&secret_file)
            .args(["--idempotency-key", "rotate-collision", "--json"]),
    );
    assert_eq!(
        parse_stdout_json(&output)["type"],
        "m2m_application_secret_file_collision"
    );
    assert_eq!(
        fs::read_to_string(&secret_file).unwrap(),
        "old-client-secret"
    );
    assert!(api.workflow_requests().is_empty());
    api.assert_complete();
}

/// #1527: an inline `s3://` root that names no one key (an escape Lance
/// decodes to a second key, a query) or respells another root's key (a dot
/// segment, escaped or not) is refused before any request, and names the one
/// spelling to use only when that spelling names the same objects (not for a
/// trailing space, which splits the keys below the root). The storage
/// endpoint is a fixture that records every request it receives; the one
/// spelling of a key, sent to the same endpoint, shows that it would see one.
#[test]
fn inline_s3_root_without_one_key_is_refused_before_any_request_issue_1527() {
    let bucket = IntentApiFixture::new(vec![IntentReply::json(
        403,
        serde_json::json!({"type": "denied"}),
    )]);
    let s3 = || {
        let mut command = cli();
        command.envs([
            ("AWS_ACCESS_KEY_ID", "one-key-test-key"),
            ("AWS_SECRET_ACCESS_KEY", "one-key-test-secret"),
            ("AWS_SESSION_TOKEN", ""),
            (
                "AWS_CONFIG_FILE",
                "/nonexistent/omnigraph-one-key-aws-config",
            ),
            (
                "AWS_SHARED_CREDENTIALS_FILE",
                "/nonexistent/omnigraph-one-key-aws-credentials",
            ),
            ("AWS_REGION", "us-east-1"),
            ("AWS_DEFAULT_REGION", "us-east-1"),
            ("AWS_ENDPOINT", bucket.http_origin.as_str()),
            ("AWS_ENDPOINT_URL", bucket.http_origin.as_str()),
            ("AWS_ENDPOINT_URL_S3", bucket.http_origin.as_str()),
            ("AWS_ALLOW_HTTP", "true"),
            ("AWS_S3_FORCE_PATH_STYLE", "true"),
            ("AWS_EC2_METADATA_DISABLED", "true"),
            ("OBJECT_STORE_CLIENT_MAX_RETRIES", "0"),
            ("OBJECT_STORE_CLIENT_RETRY_TIMEOUT", "2"),
        ]);
        command
    };
    let dir = tempdir().unwrap();
    fs::write(
        dir.path().join("g.pg"),
        "node X {\n  slug: String @key\n}\n",
    )
    .unwrap();
    fs::write(
        dir.path().join("cluster.yaml"),
        "version: 1\ngraphs:\n  g:\n    schema: g.pg\n",
    )
    .unwrap();
    let config = dir.path().to_str().unwrap();
    for spelling in [
        "my data/root",
        "\u{e9}t\u{e9}/root",
        "a%41b/root",
        "{x}/root",
        "x/%2e%2e/root",
        "x/../root",
        "root/.",
        "root ",
    ] {
        let root = format!("s3://one-key-bucket/{spelling}");
        let base = "s3://one-key-bucket/base";
        let commands: [Vec<&str>; 4] = [
            vec!["cluster", "status", "--target", &root, "--json"],
            vec![
                "cluster", "apply", "--target", &root, "--config", config, "--json",
            ],
            vec!["optimize", "--target", &root, "--graph", "g", "--json"],
            vec![
                "query",
                "--target",
                &root,
                "--base",
                base,
                "-e",
                "query q() { match { $x: X } return { $x.slug } }",
                "--json",
            ],
        ];
        for arguments in commands {
            let output = output_failure(s3().args(&arguments));
            let text = format!(
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(
                text.contains("must name one object key"),
                "{arguments:?}: {text}"
            );
            // A replacement is named only where it names the same objects:
            // `root ` splits below itself (`root%20/…`, `root /…`), so none is.
            let named = text.contains("another spelling of 's3://one-key-bucket/root'");
            assert_eq!(
                named,
                matches!(spelling, "x/%2e%2e/root" | "x/../root" | "root/."),
                "{arguments:?}: {text}"
            );
            assert!(
                bucket.requests().is_empty(),
                "{arguments:?} reached the storage endpoint: {:?}",
                bucket.requests()
            );
        }
    }
    let output = output_failure(s3().args([
        "cluster",
        "status",
        "--target",
        "s3://one-key-bucket/root",
        "--json",
    ]));
    assert!(
        !bucket.requests().is_empty(),
        "the one spelling reaches the endpoint: {output:?}"
    );
}

/// `init --cookbook PATH DIR` makes a working local graph in one command: the
/// folder's files without its policies, the cluster's storage with the seed
/// loaded once under the deployment's own admission, released afterwards, and
/// an output whose featured question runs as printed. Running it again on the
/// same directory is refused before anything moves, so the seed is never
/// loaded twice.
#[test]
fn init_cookbook_folder_creates_a_seeded_cluster_and_releases_its_admission() {
    let root = tempdir().unwrap();
    let folder = root.path().join("people");
    write_cookbook_fixture(&folder);
    let directory = root.path().join("graph");
    let output = output_success(
        cli()
            .current_dir(root.path())
            .args(["init", "--cookbook", "./people"])
            .arg(&directory)
            .arg("--json"),
    );
    let report = parse_stdout_json(&output);
    let directory = fs::canonicalize(&directory).unwrap();
    assert_eq!(report["cookbook"], "people", "{report}");
    assert_eq!(report["graph"], "knowledge", "{report}");
    assert_eq!(report["origin"]["kind"], "folder", "{report}");
    assert_eq!(report["directory"], directory.display().to_string());
    assert_eq!(report["load"]["status"], "published", "{report}");
    assert_eq!(report["load"]["mode"], "append", "{report}");
    assert_eq!(report["load"]["total_entities"], 2, "{report}");
    let commit = report["load"]["commit"]["graph_commit_id"].clone();
    assert!(commit.is_string(), "{report}");

    // The cookbook's files, its cluster.yaml without policies, and storage.
    let config = fs::read_to_string(directory.join("cluster.yaml")).unwrap();
    assert!(
        !config.lines().any(|line| line.starts_with("policies:")),
        "{config}"
    );
    assert!(!config.contains("base.policy.yaml"), "{config}");
    for file in ["people.pg", "people.gq", "seed.jsonl", ".gitignore"] {
        assert!(directory.join(file).is_file(), "{file} missing");
    }
    for file in ["base.policy.yaml", "site.json"] {
        assert!(!directory.join(file).exists(), "{file} copied");
    }
    let ignored = fs::read_to_string(directory.join(".gitignore")).unwrap();
    assert!(ignored.contains("__cluster/") && ignored.contains("graphs/"));

    // One admission for the apply and the load, released: nothing to unlock.
    let status = parse_stdout_json(&output_success(
        cli()
            .args(["cluster", "status", "--target"])
            .arg(&directory)
            .arg("--json"),
    ));
    assert_eq!(status["lock_id"], Value::Null, "{status}");

    // The featured question runs as the output gives it.
    let question = &report["next"]["questions"][0];
    assert_eq!(question["query"], "find_person", "{report}");
    let file = question["file"].as_str().unwrap();
    assert_eq!(file, directory.join("people.gq").display().to_string());
    assert!(
        question["command"]
            .as_str()
            .unwrap()
            .starts_with("omnigraph query find_person --query "),
        "{question}"
    );
    let rows = parse_stdout_json(&output_success(
        cli()
            .args(["query", "find_person", "--query", file, "--params"])
            .arg(question["params"].to_string())
            .arg("--target")
            .arg(&directory)
            .args(["--graph", "knowledge", "--json"]),
    ));
    assert_eq!(rows["rows"][0]["p.name"], "Alice", "{rows}");
    let serve = report["next"]["serve"].as_str().unwrap();
    assert!(serve.contains("--bind 127.0.0.1:8080"), "{serve}");
    assert!(
        report["next"]["studio"][1]
            .as_str()
            .unwrap()
            .ends_with("omnigraph studio --target people --graph knowledge"),
        "{report}"
    );

    // Again on the same directory: refused, nothing moves.
    let before = tree_bytes(&directory);
    for json in [true, false] {
        let mut command = cli();
        command
            .current_dir(root.path())
            .args(["init", "--cookbook", "./people"])
            .arg(&directory);
        if json {
            command.arg("--json");
        }
        let output = command.output().unwrap();
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        if json {
            let failure = parse_stdout_json(&output);
            assert_eq!(failure["code"], "init_destination_not_empty", "{failure}");
            assert_eq!(failure["disposition"]["effects"], "none", "{failure}");
            assert_eq!(failure["disposition"]["action"], "fix", "{failure}");
        } else {
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                stderr.contains("error[init_destination_not_empty]"),
                "{stderr}"
            );
            assert!(stderr.contains("effects: none"), "{stderr}");
        }
    }
    assert_eq!(
        tree_bytes(&directory),
        before,
        "a refused init changed the graph"
    );

    // The text report says how to query, serve and open the graph.
    let text = root.path().join("text");
    let output = output_success(
        cli()
            .current_dir(root.path())
            .args(["init", "--cookbook", "./people"])
            .arg(&text),
    );
    let stdout = stdout_string(&output);
    for expected in [
        "from cookbook people",
        "# How old is Alice?",
        "omnigraph query find_person --query ",
        "omnigraph-server --cluster ",
        "omnigraph target add people",
        "omnigraph studio --target people --graph knowledge",
    ] {
        assert!(stdout.contains(expected), "{expected}: {stdout}");
    }
}

/// A seed the load refuses fails `init` after it wrote the directory: the
/// load's own code passes through with `effects: partial` and the directory
/// to delete. A cookbook the layout refuses, and a destination named beside
/// `--target`, are refused before anything is written.
#[test]
fn init_cookbook_reports_partial_effects_after_writing_and_none_before() {
    let root = tempdir().unwrap();
    let folder = root.path().join("people");
    write_cookbook_fixture(&folder);
    // A second row under the same key: the strict append refuses the batch.
    fs::write(
        folder.join("seed.jsonl"),
        "{\"type\":\"Person\",\"data\":{\"name\":\"Alice\"}}\n\
         {\"type\":\"Person\",\"data\":{\"name\":\"Alice\"}}\n",
    )
    .unwrap();
    let directory = root.path().join("graph");
    let output = cli()
        .args(["init", "--cookbook"])
        .arg(&folder)
        .arg(&directory)
        .arg("--json")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let failure = parse_stdout_json(&output);
    let code = failure["code"].as_str().unwrap();
    assert!(!code.is_empty() && code != "load_failed", "{failure}");
    assert!(
        failure["error"]
            .as_str()
            .unwrap()
            .starts_with("loading seed.jsonl failed"),
        "{failure}"
    );
    assert_eq!(failure["disposition"]["effects"], "partial", "{failure}");
    assert_eq!(
        failure["directory"],
        fs::canonicalize(&directory).unwrap().display().to_string()
    );
    assert!(directory.join("cluster.yaml").is_file());
    // Unfinished work keeps the admission: the directory is to be deleted.
    let status = parse_stdout_json(&output_success(
        cli()
            .args(["cluster", "status", "--target"])
            .arg(&directory)
            .arg("--json"),
    ));
    assert!(status["lock_id"].is_string(), "{status}");

    // The load's code is the one a plain load of the same seed reports.
    let plain = root.path().join("plain");
    write_cookbook_fixture(&plain);
    fs::remove_file(plain.join("base.policy.yaml")).unwrap();
    let config = fs::read_to_string(plain.join("cluster.yaml")).unwrap();
    fs::write(
        plain.join("cluster.yaml"),
        &config[..config.find("policies:").unwrap()],
    )
    .unwrap();
    output_success(
        cli()
            .args(["cluster", "apply", "--target"])
            .arg(&plain)
            .arg("--config")
            .arg(&plain)
            .arg("--json"),
    );
    let load = cli()
        .args(["load", "--graph", "knowledge", "--mode", "append", "--data"])
        .arg(folder.join("seed.jsonl"))
        .arg("--target")
        .arg(&plain)
        .arg("--json")
        .output()
        .unwrap();
    assert_eq!(parse_stdout_json(&load)["code"], code, "{load:?}");

    // Refused before any effect: nothing is written.
    fs::remove_file(folder.join("site.json")).unwrap();
    let untouched = root.path().join("untouched");
    let output = cli()
        .args(["init", "--cookbook"])
        .arg(&folder)
        .arg(&untouched)
        .arg("--json")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let failure = parse_stdout_json(&output);
    assert_eq!(failure["code"], "cookbook_invalid", "{failure}");
    assert_eq!(failure["disposition"]["effects"], "none", "{failure}");
    assert!(!untouched.exists());
    let leftovers: Vec<_> = fs::read_dir(root.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.starts_with(".omnigraph-init-"))
        .collect();
    assert!(leftovers.is_empty(), "staging left behind: {leftovers:?}");

    let output = cli()
        .args(["--target", "somewhere", "init", "--cookbook"])
        .arg(&folder)
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("does not accept --target"),
        "{output:?}"
    );
}

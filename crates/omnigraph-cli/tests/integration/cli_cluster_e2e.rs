//! Cluster lifecycle compositions over the spawned binary (recovery, drift, convergence).
//! Moved verbatim from tests/cli.rs in the modularization.

use omnigraph_cluster::test_support::applied_graph_path;
use std::fs;

use omnigraph::db::Omnigraph;
use tempfile::tempdir;

use crate::support;

use crate::support::*;

/// A real listener and the real CLI own the restart-free contract. Registry
/// unit tests own exact epoch/drain/activation races; this verifies the complete
/// captured-input -> durable apply -> new schema/query/graph serving journey.
#[test]
#[ignore = "nightly: the live-apply journey on the real 500 ms poll interval, about 30 s"]
fn cluster_e2e_live_apply_changes_schema_queries_and_adds_graph_without_restart() {
    live_apply_changes_schema_queries_and_adds_graph_without_restart(None);
}

#[test]
fn cluster_e2e_s3_live_apply_without_restart() {
    let Ok(bucket) = std::env::var("OMNIGRAPH_S3_TEST_BUCKET") else {
        eprintln!("skipping s3 live deployment: OMNIGRAPH_S3_TEST_BUCKET is not set");
        return;
    };
    let prefix = std::env::var("OMNIGRAPH_S3_TEST_PREFIX")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "omnigraph-itests".into());
    let root = format!(
        "s3://{bucket}/{prefix}/live-deployment/{}",
        uuid::Uuid::new_v4()
    );
    live_apply_changes_schema_queries_and_adds_graph_without_restart(Some(&root));
}

#[test]
fn cluster_e2e_azure_live_apply_without_restart() {
    let Ok(container) = std::env::var("OMNIGRAPH_AZURE_TEST_CONTAINER") else {
        eprintln!("skipping azure live deployment: OMNIGRAPH_AZURE_TEST_CONTAINER is not set");
        return;
    };
    let root = format!(
        "az://{container}/omnigraph-itests/live-deployment/{}",
        uuid::Uuid::new_v4()
    );
    live_apply_changes_schema_queries_and_adds_graph_without_restart(Some(&root));
}

/// With no server, an inline S3 root takes the stopped-writer doors a local
/// root has: deploy, observe and replay by ID, unlock by exact ID, and run
/// direct maintenance on one of its graphs (#1163, #1082).
#[test]
fn cluster_e2e_s3_direct_root_deploys_unlocks_and_maintains_issue_1163() {
    let Ok(bucket) = std::env::var("OMNIGRAPH_S3_TEST_BUCKET") else {
        eprintln!("skipping s3 direct root: OMNIGRAPH_S3_TEST_BUCKET is not set");
        return;
    };
    let prefix = std::env::var("OMNIGRAPH_S3_TEST_PREFIX")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "omnigraph-itests".into());
    let root = format!(
        "s3://{bucket}/{prefix}/direct-root/{}",
        uuid::Uuid::new_v4()
    );
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    let rooted = |args: &[&str]| {
        let mut command = cli();
        command.args(["--target", &root]).args(args);
        command
    };
    let status = || {
        parse_stdout_json(&output_success(&mut rooted(&[
            "cluster", "status", "--json",
        ])))
    };
    let unlock = |lock_id: &str| {
        let unlocked = parse_stdout_json(&output_success(&mut rooted(&[
            "cluster",
            "force-unlock",
            lock_id,
            "--json",
        ])));
        assert_eq!(unlocked["unlocked"], true, "{unlocked}");
    };

    let output = output_success(
        rooted(&[
            "--as",
            "act-cluster-test",
            "cluster",
            "apply",
            "--json",
            "--config",
        ])
        .arg(temp.path()),
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("direct root") && stderr.contains("provider=S3"),
        "{stderr}"
    );
    let deployed = parse_stdout_json(&output);
    assert_eq!(deployed["status"], "complete", "{deployed}");
    assert_eq!(deployed["result"]["converged"], true, "{deployed}");
    let id = deployed["result"]["id"].as_str().unwrap();

    let observed = parse_stdout_json(&output_success(&mut rooted(&[
        "cluster",
        "status",
        "--deployment-id",
        id,
        "--json",
    ])));
    assert_eq!(observed["lookup"], deployed);
    // The converged apply released its lock on S3 too (#1359).
    assert!(observed["lock_id"].is_null(), "{observed}");
    let replayed = parse_stdout_json(&output_success(&mut rooted(&[
        "cluster",
        "apply",
        "--deployment-id",
        id,
        "--writers-stopped",
        "--json",
    ])));
    assert_eq!(replayed, deployed, "a terminal ID is lookup only");
    assert!(status()["lock_id"].is_null());

    let plan = parse_stdout_json(&output_success(
        rooted(&["cluster", "plan", "--json", "--config"]).arg(temp.path()),
    ));
    assert!(plan["changes"].as_array().unwrap().is_empty(), "{plan}");

    // A non-local cleanup still needs --yes, and refuses before admission.
    let unconfirmed = output_failure(&mut rooted(&[
        "cleanup",
        "--graph",
        "knowledge",
        "--keep",
        "1",
        "--confirm",
        "--json",
    ]));
    assert!(
        String::from_utf8_lossy(&unconfirmed.stdout).contains("refusing destructive `cleanup`")
            || String::from_utf8_lossy(&unconfirmed.stderr)
                .contains("refusing destructive `cleanup`"),
        "{unconfirmed:?}"
    );
    assert!(status()["lock_id"].is_null());

    // The graph's applied policy judges maintenance by its actor.
    for maintenance in [
        vec![
            "optimize",
            "--graph",
            "knowledge",
            "--as",
            "act-operator",
            "--json",
        ],
        vec![
            "cleanup",
            "--graph",
            "knowledge",
            "--keep",
            "1",
            "--confirm",
            "--yes",
            "--as",
            "act-operator",
            "--json",
        ],
    ] {
        output_success(&mut rooted(&maintenance));
        let retained = status();
        unlock(
            retained["lock_id"]
                .as_str()
                .unwrap_or_else(|| panic!("{maintenance:?} retains its lock: {retained}")),
        );
    }
    assert!(status()["lock_id"].is_null());
}

fn live_apply_changes_schema_queries_and_adds_graph_without_restart(storage_root: Option<&str>) {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };
    use std::time::Duration;

    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    fs::copy(temp.path().join("people.pg"), temp.path().join("peer.pg")).unwrap();
    let config = "version: 1\nmetadata:\n  name: live-deployment\nstate:\n  backend: cluster\n  lock: true\ngraphs:\n  knowledge:\n    schema: ./people.pg\n    queries:\n      find_person:\n        file: ./people.gq\n  peer:\n    schema: ./peer.pg\n";
    let config = match storage_root {
        Some(root) => format!("storage: {root}\n{config}"),
        None => config.to_owned(),
    };
    let policies = "policies:\n  operators:\n    file: ./live.policy.yaml\n    applies_to: [cluster]\n  graph_operators:\n    file: ./graph.policy.yaml\n    applies_to: [knowledge, peer]\n";
    fs::write(temp.path().join("live.policy.yaml"), "version: 1\ngroups:\n  operators: [act-live]\nrules:\n  - id: operator\n    allow:\n      actors: { group: operators }\n      actions: [config_manage]\n").unwrap();
    fs::write(temp.path().join("graph.policy.yaml"), "version: 1\ngroups:\n  operators: [act-live]\nrules:\n  - id: operator\n    allow:\n      actors: { group: operators }\n      actions: [schema_apply, read, change, invoke_query]\n").unwrap();
    fs::write(
        temp.path().join("cluster.yaml"),
        format!("{config}{policies}"),
    )
    .unwrap();
    let root = storage_root
        .map(str::to_owned)
        .unwrap_or_else(|| format!("file://{}", temp.path().display()));
    bootstrap_cluster_fixture(temp.path(), &root);
    let unlock = || unlock_storage_fixture(&root);
    fs::write(
        temp.path().join("seed.jsonl"),
        "{\"type\":\"Person\",\"data\":{\"name\":\"Alice\",\"age\":31}}\n",
    )
    .unwrap();
    let bindings = storage_root.is_none().then(LiveBindingsFixture::new);
    let mut server_env = vec![(
        "OMNIGRAPH_SERVER_BEARER_TOKENS_JSON",
        r#"{"act-live":"live-deployment-token","act-reader":"reader-token","act-next":"next-token"}"#,
    )];
    if let Some(bindings) = &bindings {
        server_env.extend(bindings.envs());
    }
    let server = spawn_server_with_cluster_env(temp.path(), &server_env);
    output_success(
        cli()
            .envs(server.credential("live-deployment-token"))
            .args(["load", "--data"])
            .arg(temp.path().join("seed.jsonl"))
            .args([
                "--mode",
                "replace",
                "--target",
                KEYED_SERVER_NAME,
                "--graph",
                "knowledge",
            ]),
    );
    let original_pid = server.id();
    let original_url = server.base_url.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let peer_reads = Arc::new(AtomicUsize::new(0));
    let (started, ready) = std::sync::mpsc::channel();
    let peer = {
        let stop = Arc::clone(&stop);
        let reads = Arc::clone(&peer_reads);
        let base = server.base_url.clone();
        std::thread::spawn(move || {
            let client = graph_http_client();
            let mut started = Some(started);
            while !stop.load(Ordering::Acquire) {
                let response = client.post(format!("{base}/graphs/peer/query"))
                    .timeout(Duration::from_secs(5))
                    .bearer_auth("live-deployment-token")
                    .json(&serde_json::json!({"query":"query people() { match { $p: Person } return { $p.name } }", "name":"people", "params":{}}))
                    .send().unwrap();
                assert!(
                    response.status().is_success(),
                    "{}",
                    response.text().unwrap()
                );
                let result: serde_json::Value = response.json().unwrap();
                assert_eq!(result["row_count"], 0, "{result}");
                reads.fetch_add(1, Ordering::Release);
                if let Some(started) = started.take() {
                    started.send(()).unwrap();
                }
            }
        })
    };
    ready.recv_timeout(Duration::from_secs(10)).unwrap();
    let before_reads = peer_reads.load(Ordering::Acquire);
    fs::write(
        temp.path().join("people.pg"),
        "node Person { name: String @key age: I32? bio: String? }\n",
    )
    .unwrap();
    fs::write(temp.path().join("people.gq"), "query find_person($name: String) { match { $p: Person, $p.name = $name } return { $p.name, $p.bio } }\n").unwrap();
    fs::write(
        temp.path().join("tools.pg"),
        "node Tool { name: String @key }\n",
    )
    .unwrap();
    fs::write(
        temp.path().join("tools.gq"),
        "query tools() { match { $t: Tool } return { $t.name } }\n",
    )
    .unwrap();
    let policies = policies.replace("peer]", "peer, tools]");
    fs::write(temp.path().join("cluster.yaml"), format!("{config}  tools:\n    schema: ./tools.pg\n    queries:\n      tools:\n        file: ./tools.gq\n{policies}")).unwrap();
    let output = cli()
        .envs(server.credential("live-deployment-token"))
        .args([
            "cluster",
            "apply",
            "--target",
            KEYED_SERVER_NAME,
            "--config",
        ])
        .arg(temp.path())
        .arg("--json")
        .timeout(Duration::from_secs(30))
        .output()
        .unwrap();
    stop.store(true, Ordering::Release);
    peer.join().unwrap();
    assert!(
        output.status.success(),
        "{}\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
        server.stderr()
    );
    let applied = parse_stdout_json(&output);
    assert_eq!(applied["active"], true, "{applied}");
    assert_eq!(
        applied["deployment"]["result"]["converged"], true,
        "{applied}"
    );
    assert_eq!(
        applied["deployment"]["result"]["graphs"]["tools"]["outcome"], "created",
        "{applied}"
    );
    assert!(peer_reads.load(Ordering::Acquire) > before_reads);
    assert_eq!(server.id(), original_pid);
    assert_eq!(server.base_url, original_url);
    let client = graph_http_client();
    let result: serde_json::Value = client
        .post(format!(
            "{}/graphs/knowledge/queries/find_person",
            server.base_url
        ))
        .bearer_auth("live-deployment-token")
        .json(&serde_json::json!({"expect_mutation": false, "params":{"name":"Alice"}}))
        .send()
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .unwrap();
    assert_eq!(result["row_count"], 1, "{result}");
    assert_eq!(result["rows"][0]["p.name"], "Alice");
    assert!(
        result["columns"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!("p.bio")),
        "{result}"
    );
    let result: serde_json::Value = client
        .post(format!("{}/graphs/tools/queries/tools", server.base_url))
        .bearer_auth("live-deployment-token")
        .json(&serde_json::json!({"expect_mutation": false, "params":{}}))
        .send()
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .unwrap();
    assert_eq!(result["row_count"], 0, "{result}");
    let id = applied["deployment"]["result"]["id"].as_str().unwrap();
    assert!(String::from_utf8_lossy(&output.stderr).contains(&format!("Deployment-ID: {id}")));
    let status = parse_stdout_json(&output_success(
        cli()
            .envs(server.credential("live-deployment-token"))
            .args([
                "cluster",
                "status",
                "--target",
                KEYED_SERVER_NAME,
                "--deployment-id",
                id,
                "--json",
            ]),
    ));
    assert_eq!(status["active"], true, "{status}");
    assert_eq!(status["deployment"], applied["deployment"]);
    // Repeating the exact identity is observation, never a second schema or
    // graph creation invocation. Changed bytes under that identity refuse.
    let repeat = parse_stdout_json(&output_success(
        cli()
            .envs(server.credential("live-deployment-token"))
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
    ));
    assert_eq!(repeat, applied);
    let tools = temp.path().join("tools.gq");
    fs::write(&tools, format!(" {}", fs::read_to_string(&tools).unwrap())).unwrap();
    let mismatched = output_failure(
        cli()
            .envs(server.credential("live-deployment-token"))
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
    assert!(
        parse_stdout_json(&mismatched)["error"]
            .as_str()
            .unwrap()
            .contains("deployment_input_mismatch"),
        "{mismatched:?}"
    );
    assert_eq!(server.id(), original_pid);
    live_policy_grants_revocations_and_management_handoff(temp.path(), &server);
    if let Some(bindings) = &bindings {
        bindings.exercise(temp.path(), &server);
    }
    let retained = live_graph_removal_deletes_owned_storage(temp.path(), &server, &root);
    assert_eq!(server.id(), original_pid);
    assert_eq!(server.base_url, original_url);

    // Reboot from the durable projection: no source apply is allowed to hide
    // an activation-only change that was never actually persisted.
    let retained_history = live_get(&server, "/graphs/tools/commits");
    let boot_receipt = live_policy_handoff_before_restart(temp.path(), &server);
    let boot_deployment = boot_receipt["result"]["id"].as_str().unwrap();
    server.stop();
    unlock();
    let server = spawn_server_with_cluster_env(temp.path(), &server_env);
    // The initiating actor still observes its exact receipt after its
    // management grant is revoked and the original server process is gone.
    let boot_status = parse_stdout_json(&output_success(
        live_policy_cli(&server, "live-deployment-token").args([
            "cluster",
            "status",
            "--target",
            KEYED_SERVER_NAME,
            "--deployment-id",
            boot_deployment,
            "--wait",
            "--timeout",
            "20",
            "--json",
        ]),
    ));
    assert_eq!(boot_status["active"], true, "{boot_status}");
    assert_eq!(boot_status["deployment"], boot_receipt);
    assert!(boot_status.get("status").is_none());
    live_policy_state_survives_restart(temp.path(), &server);
    assert_live_graph_absent(&server, "retired");
    assert_reclaimed_snapshot(live_snapshot(&server, "tools"), &retained);
    assert_eq!(live_get(&server, "/graphs/tools/commits"), retained_history);
    assert_live_tool_data(&server);
    assert_live_person_query(&server);
    if let Some(bindings) = &bindings {
        bindings.assert_after_restart(temp.path(), &server);
    }
    if storage_root.is_none() {
        // Simulate missing storage while its owner is stopped, then prove an
        // unrelated deployment can complete without hiding unavailable graphs.
        server.stop();
        unlock();
        fs::remove_dir_all(applied_graph_path(temp.path(), "peer")).unwrap();
        apply_schema_outside_deployment(
            temp.path(),
            "knowledge",
            "node Person { name: String @key age: I32? bio: String? bypassed: Bool? }\n",
        );
        let recovering = spawn_server_with_cluster_env(temp.path(), &server_env);
        let recovery_pid = recovering.id();
        let read_peer = || {
            client.post(format!("{}/graphs/peer/query", recovering.base_url))
            .bearer_auth("live-deployment-token")
            .json(&serde_json::json!({"query":"query people() { match { $p: Person } return { $p.name } }", "name":"people", "params":{}}))
            .send().unwrap()
        };
        assert_eq!(read_peer().status(), 503);
        // Change only the tools query. Unrelated unavailable graphs must not
        // turn a converged, activated deployment into a CLI failure.
        fs::write(&tools, format!(" {}", fs::read_to_string(&tools).unwrap())).unwrap();
        let unrelated = parse_stdout_json(&output_success(
            cli()
                .envs(recovering.credential("live-deployment-token"))
                .args([
                    "cluster",
                    "apply",
                    "--target",
                    KEYED_SERVER_NAME,
                    "--config",
                ])
                .arg(temp.path())
                .arg("--json"),
        ));
        assert_eq!(unrelated["deployment"]["status"], "complete", "{unrelated}");
        assert_eq!(
            unrelated["deployment"]["result"]["converged"], true,
            "{unrelated}"
        );
        assert_eq!(unrelated["active"], true, "{unrelated}");
        assert_eq!(read_peer().status(), 503);
        // Drift and missing storage cannot be repaired by accepting new identity.
        for (file, expected) in [
            ("people.pg", "applied_schema_drift"),
            ("peer.pg", "graph_unavailable"),
        ] {
            let path = temp.path().join(file);
            let source = fs::read_to_string(&path).unwrap();
            fs::write(&path, format!("{source}\n")).unwrap();
            let before = fs::read(temp.path().join("__cluster/state.json")).unwrap();
            let refusal = parse_stdout_json(&output_failure(
                cli()
                    .envs(recovering.credential("live-deployment-token"))
                    .args([
                        "cluster",
                        "apply",
                        "--target",
                        KEYED_SERVER_NAME,
                        "--config",
                    ])
                    .arg(temp.path())
                    .arg("--json"),
            ));
            assert!(refusal.to_string().contains(expected), "{refusal}");
            assert_eq!(
                fs::read(temp.path().join("__cluster/state.json")).unwrap(),
                before
            );
            fs::write(&path, source).unwrap();
        }
        assert_eq!(read_peer().status(), 503);
        assert_eq!(recovering.id(), recovery_pid);
        assert!(!applied_graph_path(temp.path(), "peer").exists());
        assert_live_tool_data(&recovering);
    }
}

#[test]
fn cluster_e2e_offline_deployment_has_root_only_receipts_and_explicit_unlock() {
    for root_first in [true, false] {
        let temp = tempdir().unwrap();
        write_cluster_config_fixture(temp.path());
        let config_path = temp.path().join("cluster.yaml");
        let config = fs::read_to_string(&config_path).unwrap();
        fs::write(&config_path, config.split("policies:").next().unwrap()).unwrap();
        apply_cluster_fixture(temp.path());
        let root = format!("file://{}", temp.path().display());
        let rooted = |args: &[&str]| {
            let mut command = cli();
            command.current_dir(temp.path());
            if root_first {
                command.args(["--target", &root]);
            }
            command.arg("cluster").args(args);
            if !root_first {
                command.args(["--target", &root]);
            }
            command
        };
        // Both global-flag positions must work without mutable source files.
        fs::rename(&config_path, temp.path().join("saved-cluster.yaml")).unwrap();
        fs::rename(
            temp.path().join("people.pg"),
            temp.path().join("saved-people.pg"),
        )
        .unwrap();
        let before = fs::read(temp.path().join("__cluster/state.json")).unwrap();
        output_failure(&mut rooted(&["upgrade-ledger", "--json"]));
        assert_eq!(
            fs::read(temp.path().join("__cluster/state.json")).unwrap(),
            before
        );
        fs::rename(temp.path().join("saved-cluster.yaml"), &config_path).unwrap();
        fs::write(
            temp.path().join("people.pg"),
            "node Person { name: String @key age: I32? bio: String? }\n",
        )
        .unwrap();
        fs::write(temp.path().join("people.gq"), "query find_person($name: String) { match { $p: Person, $p.name = $name } return { $p.name, $p.bio } }\n").unwrap();
        let output = output_success(
            cli()
                .args([
                    "--target",
                    &root,
                    "--as",
                    "operator:deploy",
                    "cluster",
                    "apply",
                    "--config",
                ])
                .arg(temp.path())
                .arg("--json"),
        );
        let deployed = parse_stdout_json(&output);
        assert_eq!(deployed["status"], "complete", "{deployed}");
        assert_eq!(deployed["result"]["converged"], true);
        let id = deployed["result"]["id"].as_str().unwrap();
        assert!(String::from_utf8_lossy(&output.stderr).contains(id));
        assert_eq!(
            deployed["result"]["graphs"]["knowledge"]["result"]["Committed"]["commit"]["actor_id"],
            "operator:deploy"
        );
        fs::remove_file(&config_path).unwrap();
        fs::remove_file(temp.path().join("people.pg")).unwrap();
        fs::remove_file(temp.path().join("people.gq")).unwrap();
        fs::create_dir(temp.path().join(".omnigraph")).unwrap();
        fs::write(temp.path().join(".omnigraph/context"), "malformed").unwrap();
        let status = parse_stdout_json(&output_success(&mut rooted(&[
            "status",
            "--deployment-id",
            id,
            "--json",
        ])));
        assert_eq!(status["lookup"], deployed);
        assert_eq!(status["next_sequence"], 3);
        // The converged apply released its lock (#1359); a later direct writer
        // that stopped without release holds the one recovery must name.
        assert!(status["lock_id"].is_null(), "{status}");
        let lock_id = "later-writer-lock";
        write_cluster_lock(temp.path(), lock_id, "graph_operation");
        let ledger_before = fs::read(temp.path().join("__cluster/state.json")).unwrap();
        let lock_before = fs::read(temp.path().join("__cluster/lock.json")).unwrap();
        let refused = output_failure(&mut rooted(&[
            "apply",
            "--deployment-id",
            id,
            "--schema-correction",
            "missing.json",
            "--json",
        ]));
        assert_eq!(refused.status.code(), Some(64));
        assert!(String::from_utf8_lossy(&refused.stderr).contains("unexpected argument"));
        for args in [
            vec!["cluster", "status", "--deployment-id", id],
            vec![
                "cluster",
                "apply",
                "--deployment-id",
                id,
                "--writers-stopped",
            ],
        ] {
            let missing_root = output_failure(cli().current_dir(temp.path()).args(args));
            assert!(!missing_root.status.success());
            assert!(String::from_utf8_lossy(&missing_root.stderr).contains("target"));
        }
        for unsupported_flag in [
            vec!["--no-wait"],
            vec!["--timeout", "1"],
            vec!["--idempotency-key", "key"],
        ] {
            let output = output_failure(
                rooted(&["apply", "--deployment-id", id, "--json"]).args(&unsupported_flag),
            );
            assert!(!output.status.success());
            let expected = if unsupported_flag[0] == "--idempotency-key" {
                "managed"
            } else {
                "target"
            };
            assert_eq!(output.status.code(), Some(2));
            let refusal = parse_stdout_json(&output);
            assert_eq!(refusal["code"], "target_incompatible");
            assert!(
                refusal["error"].as_str().unwrap().contains(expected),
                "{output:?}"
            );
        }
        output_failure(&mut rooted(&["force-unlock", "wrong-lock", "--json"]));
        let unknown_id = format!(
            "{}:00000000000000000000000000",
            id.rsplit_once(':').unwrap().0
        );
        assert_ne!(unknown_id, id);
        let unresolved = output_failure(&mut rooted(&[
            "apply",
            "--deployment-id",
            &unknown_id,
            "--writers-stopped",
            "--json",
        ]));
        assert_eq!(
            parse_stdout_json(&unresolved)["status"],
            "identity_mismatch"
        );
        let guidance = String::from_utf8_lossy(&unresolved.stderr);
        assert!(
            guidance.contains(lock_id) && guidance.contains("exact-ID force-unlock"),
            "{guidance}"
        );
        assert_eq!(
            fs::read(temp.path().join("__cluster/state.json")).unwrap(),
            ledger_before
        );
        assert_eq!(
            fs::read(temp.path().join("__cluster/lock.json")).unwrap(),
            lock_before
        );
        let repeated = parse_stdout_json(&output_success(&mut rooted(&[
            "apply",
            "--deployment-id",
            id,
            "--json",
        ])));
        assert_eq!(
            repeated, deployed,
            "terminal recovery is lookup only and needs no mutable files"
        );
        let unlocked = parse_stdout_json(&output_success(&mut rooted(&[
            "force-unlock",
            lock_id,
            "--json",
        ])));
        assert_eq!(unlocked["unlocked"], true);
        let status = parse_stdout_json(&output_success(&mut rooted(&["status", "--json"])));
        assert!(status["lock_id"].is_null());
        assert_eq!(status["next_sequence"], 3);
        let conflict = output_failure(&mut rooted(&["status", "--config", "."]));
        assert_eq!(conflict.status.code(), Some(64));
        assert!(String::from_utf8_lossy(&conflict.stderr).contains("unexpected argument"));
    }
}

#[test]
fn cluster_e2e_apply_schema_query_and_noop_each_have_exact_receipts() {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    let first = apply_cluster_fixture(temp.path());
    assert_eq!(first["result"]["graphs"]["knowledge"]["outcome"], "created");
    fs::write(
        temp.path().join("people.pg"),
        "node Person { name: String @key age: I32? bio: String? }\n",
    )
    .unwrap();
    fs::write(temp.path().join("people.gq"),
        "query find_person($name: String) { match { $p: Person, $p.name = $name } return { $p.name, $p.bio } }\n").unwrap();
    let evolved = apply_cluster_fixture(temp.path());
    assert_ne!(first["result"]["id"], evolved["result"]["id"]);
    let schema = output_success(
        cli()
            .args(["schema", "show", "--target"])
            .arg(applied_graph_path(temp.path(), "knowledge")),
    );
    assert!(stdout_string(&schema).contains("bio"));
    let plan = cluster_json(temp.path(), "plan");
    assert!(plan["changes"].as_array().unwrap().is_empty(), "{plan}");
    let repeated = apply_cluster_fixture(temp.path());
    assert!(repeated["result"]["graphs"].as_object().unwrap().is_empty());
    assert_ne!(repeated["result"]["id"], evolved["result"]["id"]);

    // A schema change needs an actor the installed policy grants
    // `schema_apply`, as apply does.
    let plan_as = |root: &std::path::Path, json: bool| {
        let mut command = cli();
        command
            .args(["--as", "act-cluster-test", "cluster", "plan", "--target"])
            .arg(root)
            .arg("--config")
            .arg(root);
        if json {
            command.arg("--json");
        }
        output_success(&mut command)
    };
    // A comment-only edit converges with no graph publication: the graph
    // keeps its accepted source and head, the ledger records the configured
    // text's digest beside the unchanged contract, and the next plan sees no
    // difference.
    let graph = applied_graph_path(temp.path(), "knowledge");
    let shown = |graph: &std::path::Path| {
        stdout_string(&output_success(
            cli().args(["schema", "show", "--target"]).arg(graph),
        ))
    };
    let commits = |graph: &std::path::Path| {
        stdout_string(&output_success(
            cli()
                .args(["commit", "list", "--json", "--target"])
                .arg(graph),
        ))
    };
    let (accepted, history) = (shown(&graph), commits(&graph));
    let state = |root: &std::path::Path| -> serde_json::Value {
        serde_json::from_slice(&fs::read(root.join("__cluster/state.json")).unwrap()).unwrap()
    };
    let contract = state(temp.path())["applied_revision"]["schema_contracts"]["knowledge"].clone();
    let schema = fs::read_to_string(temp.path().join("people.pg")).unwrap();
    fs::write(
        temp.path().join("people.pg"),
        format!("// reviewed by the data team\n{schema}"),
    )
    .unwrap();
    let plan = parse_stdout_json(&plan_as(temp.path(), true));
    let change = plan["changes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|change| change["resource"] == "schema.knowledge")
        .unwrap();
    assert_eq!(change["text_only"], true, "{plan}");
    let configured = change["after_digest"].clone();
    let text_only = apply_cluster_fixture(temp.path());
    assert_eq!(
        text_only["result"]["graphs"]["knowledge"]["result"]["NoOp"]["contract"], contract,
        "{text_only}"
    );
    assert_eq!((shown(&graph), commits(&graph)), (accepted, history));
    assert!(!shown(&graph).contains("reviewed"));
    let achieved = state(temp.path());
    assert_eq!(
        achieved["applied_revision"]["resources"]["schema.knowledge"]["digest"],
        configured
    );
    assert_eq!(
        achieved["applied_revision"]["schema_contracts"]["knowledge"],
        contract
    );
    let plan = cluster_json(temp.path(), "plan");
    assert!(plan["changes"].as_array().unwrap().is_empty(), "{plan}");

    // A real change after it publishes the configured text, comment included.
    fs::write(
        temp.path().join("people.pg"),
        format!(
            "// reviewed by the data team\n{}",
            schema.replace("bio: String?", "bio: String? nickname: String?")
        ),
    )
    .unwrap();
    let real = apply_cluster_fixture(temp.path());
    assert!(
        real["result"]["graphs"]["knowledge"]["result"]["Committed"]["commit"].is_object(),
        "{real}"
    );
    let stored = shown(&graph);
    assert!(
        stored.contains("reviewed by the data team") && stored.contains("nickname"),
        "{stored}"
    );
}

/// A deployment refuses an obsolete stored query. The caller reviews the
/// lint suggestion, edits the file and explicitly deploys the new source.
#[test]
fn cluster_e2e_lint_leaves_a_stored_query_unchanged_until_edited() {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    fs::write(temp.path().join("live.policy.yaml"), "version: 1\ngroups:\n  operators: [act-live]\nrules:\n  - id: operator\n    allow:\n      actors: { group: operators }\n      actions: [config_manage]\n").unwrap();
    fs::write(temp.path().join("graph.policy.yaml"), "version: 1\ngroups:\n  operators: [act-live]\nrules:\n  - id: operator\n    allow:\n      actors: { group: operators }\n      actions: [schema_apply, read, change, invoke_query]\n").unwrap();
    fs::write(
        temp.path().join("cluster.yaml"),
        "version: 1\nmetadata:\n  name: lint\nstate:\n  backend: cluster\n  lock: true\ngraphs:\n  knowledge:\n    schema: ./people.pg\n    queries: [./people.gq, ./reports/]\npolicies:\n  operators:\n    file: ./live.policy.yaml\n    applies_to: [cluster]\n  graph_operators:\n    file: ./graph.policy.yaml\n    applies_to: [knowledge]\n",
    )
    .unwrap();
    fs::create_dir(temp.path().join("reports")).unwrap();
    fs::write(
        temp.path().join("reports/adults.gq"),
        "query adults() { match { $p: Person, $p.age >= 18 } return { $p.name } }\n",
    )
    .unwrap();
    let root = format!("file://{}", temp.path().display());
    bootstrap_cluster_fixture(temp.path(), &root);
    let server = spawn_server_with_cluster_env(
        temp.path(),
        &[(
            "OMNIGRAPH_SERVER_BEARER_TOKENS_JSON",
            r#"{"act-live":"live-deployment-token"}"#,
        )],
    );
    fs::write(
        temp.path().join("seed.jsonl"),
        "{\"type\":\"Person\",\"data\":{\"name\":\"Alice\",\"age\":31}}\n",
    )
    .unwrap();
    output_success(
        cli()
            .envs(server.credential("live-deployment-token"))
            .args(["load", "--data"])
            .arg(temp.path().join("seed.jsonl"))
            .args([
                "--mode",
                "replace",
                "--target",
                KEYED_SERVER_NAME,
                "--graph",
                "knowledge",
            ]),
    );

    // The stored query as GQ 2 wrote it: refused before deployment.
    let gq_2 = "query find_person($name: String) {\n  match { $p: Person { name: $name } }\n  return { $p.name $p.age }\n}\n";
    fs::write(temp.path().join("people.gq"), gq_2).unwrap();
    let refused = parse_stdout_json(&output_failure(
        cli()
            .args(["cluster", "validate", "--config"])
            .arg(temp.path())
            .arg("--json"),
    ));
    assert!(
        refused["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .any(|d| d["code"] == "query_parse_error"),
        "{refused}"
    );

    let path = temp.path().join("people.gq");
    let report = parse_stdout_json(&output_failure(
        cli()
            .args(["lint", "--json", "--query"])
            .arg(&path)
            .arg("--schema")
            .arg(temp.path().join("people.pg")),
    ));
    assert_eq!(fs::read_to_string(&path).unwrap(), gq_2);
    let finding = report["findings"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["code"] == "Q016")
        .unwrap_or_else(|| panic!("{report}"));
    let edits = finding["suggestion"]["edits"].as_array().unwrap();
    assert_eq!(edits.len(), 1);
    let edit = &edits[0];
    let mut revised = gq_2.to_string();
    revised.replace_range(
        edit["start"].as_u64().unwrap() as usize..edit["end"].as_u64().unwrap() as usize,
        edit["replacement"].as_str().unwrap(),
    );
    assert_eq!(revised, gq_2.replace("$p.name $p.age", "$p.name, $p.age"));
    fs::write(&path, revised).unwrap();

    live_apply(temp.path(), &server, "live-deployment-token");
    assert_live_person_query(&server);
}

#[test]
fn cluster_e2e_force_unlock_unblocks_apply() {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    apply_cluster_fixture(temp.path());
    write_cluster_lock(temp.path(), "stuck-lock", "apply");
    let before = fs::read(temp.path().join("__cluster/state.json")).unwrap();
    let refused = parse_stdout_json(&output_failure(
        cli()
            .arg("--target")
            .arg(temp.path())
            .args(["cluster", "apply", "--config"])
            .arg(temp.path())
            .arg("--json"),
    ));
    assert_eq!(
        refused["diagnostics"][0]["code"], "state_lock_held",
        "{refused}"
    );
    assert_eq!(
        fs::read(temp.path().join("__cluster/state.json")).unwrap(),
        before
    );
    unlock_cluster_fixture(temp.path());
    apply_cluster_fixture(temp.path());
}

/// A local root whose path holds a space, as a Windows profile directory
/// does (`C:\Users\Jane Doe`), applies, reports a root that a URL parser
/// reads back as its directory, plans no change and branches its graph. On
/// Windows that root was reported as `file://\\?\C:\…`, which no URL parser
/// maps back to the directory, and a branch create was refused as an invalid
/// table location.
#[test]
fn cluster_e2e_local_root_with_a_space_applies_plans_and_branches_issue_1538() {
    let temp = tempdir().unwrap();
    let root = temp.path().join("company data");
    fs::create_dir(&root).unwrap();
    write_cluster_config_fixture(&root);
    apply_cluster_fixture(&root);
    let status = cluster_json(&root, "status");
    let reported = url::Url::parse(status["canonical_root"].as_str().unwrap())
        .unwrap()
        .to_file_path()
        .unwrap();
    assert_eq!(
        fs::canonicalize(reported).unwrap(),
        fs::canonicalize(&root).unwrap(),
        "{status}"
    );
    let plan = cluster_json(&root, "plan");
    assert!(plan["changes"].as_array().unwrap().is_empty(), "{plan}");

    let graph = applied_graph_path(&root, "knowledge");
    output_success(
        cli()
            .args(["--as", "act-cluster-test", "branch", "create", "feature"])
            .arg("--target")
            .arg(&graph),
    );
    unlock_cluster_fixture(&root);
    let branches = tokio::runtime::Runtime::new().unwrap().block_on(async {
        Omnigraph::open_read_only(graph.to_str().unwrap())
            .await
            .unwrap()
            .branch_list()
            .await
            .unwrap()
    });
    assert!(branches.contains(&"feature".to_owned()), "{branches:?}");
}

#[test]
fn cluster_e2e_lost_ledger_does_not_adopt_existing_graphs() {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    apply_cluster_fixture(temp.path());
    let graph = applied_graph_path(temp.path(), "knowledge");
    let before = manifest_dataset_version(&graph);
    fs::remove_file(temp.path().join("__cluster/state.json")).unwrap();
    let refused = output_failure(
        cli()
            .arg("--target")
            .arg(temp.path())
            .args(["cluster", "apply", "--config"])
            .arg(temp.path())
            .arg("--json"),
    );
    assert!(
        parse_stdout_json(&refused)["diagnostics"][0]["code"] == "graph_root_exists",
        "{refused:?}"
    );
    assert_eq!(manifest_dataset_version(&graph), before);
    assert!(!temp.path().join("__cluster/lock.json").exists());
}

#[test]
fn cluster_e2e_destroyed_graph_is_not_silently_recreated() {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    apply_cluster_fixture(temp.path());
    let graph = applied_graph_path(temp.path(), "knowledge");
    let before = fs::read(temp.path().join("__cluster/state.json")).unwrap();
    fs::remove_dir_all(&graph).unwrap();
    // A query change makes this graph affected. An unrelated/no-op deployment
    // must not open every declared graph merely to check its availability.
    fs::write(
        temp.path().join("people.gq"),
        "query find_person($name: String) {
  match { $p: Person, $p.name = $name }
  return { $p.name }
}
",
    )
    .unwrap();
    let refused = output_failure(
        cli()
            .arg("--target")
            .arg(temp.path())
            .args(["cluster", "apply", "--config"])
            .arg(temp.path())
            .arg("--json"),
    );
    assert_eq!(
        parse_stdout_json(&refused)["diagnostics"][0]["code"],
        "graph_unavailable"
    );
    assert_eq!(
        fs::read(temp.path().join("__cluster/state.json")).unwrap(),
        before
    );
    assert!(!graph.exists());
    assert!(!temp.path().join("__cluster/lock.json").exists());
}

#[test]
fn cluster_e2e_declared_graph_removal_deletes_owned_storage() {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    apply_cluster_fixture(temp.path());
    let config = temp.path().join("cluster.yaml");
    let source = fs::read_to_string(&config).unwrap();
    fs::write(
        temp.path().join("service.pg"),
        "node Service { name: String @key }\n",
    )
    .unwrap();
    let expanded = source.replace(
        "policies:",
        "  engineering:\n    schema: ./service.pg\npolicies:",
    );
    fs::write(&config, &expanded).unwrap();
    let created = apply_cluster_fixture(temp.path());
    assert_eq!(
        created["result"]["graphs"]["engineering"]["outcome"],
        "created"
    );
    assert!(
        applied_graph_path(temp.path(), "engineering")
            .join("__manifest")
            .exists()
    );
    let graph = applied_graph_path(temp.path(), "engineering");
    output_success(
        cli()
            .args([
                "mutate",
                "seed",
                "-e",
                "query seed() { replace Service { name: \"Deleted\" } }",
                "--target",
            ])
            .arg(&graph),
    );
    unlock_cluster_fixture(temp.path());
    output_success(
        cli()
            .args(["branch", "create", "retained-history", "--target"])
            .arg(&graph),
    );
    unlock_cluster_fixture(temp.path());
    let peer_before = tokio::runtime::Runtime::new().unwrap().block_on(async {
        let db = Omnigraph::open_read_only(
            applied_graph_path(temp.path(), "knowledge")
                .to_str()
                .unwrap(),
        )
        .await
        .unwrap();
        db.schema_contract_digest()
    });
    let external = temp.path().join("external-blob");
    fs::write(&external, "external owner").unwrap();
    fs::write(&config, &source).unwrap();
    let plan = parse_stdout_json(&output_success(
        cli()
            .arg("--target")
            .arg(temp.path())
            .args(["cluster", "plan", "--config"])
            .arg(temp.path())
            .arg("--json"),
    ));
    assert!(
        plan["changes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|change| change["resource"] == "graph.engineering"
                && change["operation"] == "delete"),
        "{plan}"
    );
    assert!(graph.exists(), "planning must not delete storage");
    let deleted = apply_cluster_fixture(temp.path());
    assert_eq!(
        deleted["result"]["graphs"]["engineering"]["outcome"], "deleted",
        "{deleted}"
    );
    assert!(!graph.exists());
    assert!(
        applied_graph_path(temp.path(), "knowledge")
            .join("__manifest")
            .exists()
    );
    let peer_after = tokio::runtime::Runtime::new().unwrap().block_on(async {
        let db = Omnigraph::open_read_only(
            applied_graph_path(temp.path(), "knowledge")
                .to_str()
                .unwrap(),
        )
        .await
        .unwrap();
        db.schema_contract_digest()
    });
    assert_eq!(peer_after, peer_before);
    assert_eq!(fs::read_to_string(external).unwrap(), "external owner");
    let repeat = apply_cluster_fixture(temp.path());
    assert!(
        repeat["result"]["graphs"].as_object().unwrap().is_empty(),
        "{repeat}"
    );
    assert!(!graph.exists());
    assert!(!temp.path().join("__cluster/lock.json").exists());
}

#[test]
fn cluster_e2e_removed_v1_commands_are_not_executable() {
    for command in ["import", "refresh", "approve"] {
        let temp = tempdir().unwrap();
        write_cluster_config_fixture(temp.path());
        let refused = output_failure(
            cli()
                .args(["cluster", command, "--config"])
                .arg(temp.path()),
        );
        assert_eq!(refused.status.code(), Some(64));
        assert!(String::from_utf8_lossy(&refused.stderr).contains("unrecognized subcommand"));
        assert!(!temp.path().join("__cluster").exists());
    }
}

#[test]
fn cluster_e2e_payload_drift_requires_authoritative_restore() {
    let temp = tempdir().unwrap();
    write_cluster_config_fixture(temp.path());
    apply_cluster_fixture(temp.path());
    let state: serde_json::Value =
        serde_json::from_slice(&fs::read(temp.path().join("__cluster/state.json")).unwrap())
            .unwrap();
    let digest = state["applied_revision"]["resources"]["query.knowledge.find_person"]["digest"]
        .as_str()
        .unwrap();
    let blob = temp
        .path()
        .join("__cluster/resources/query/knowledge/find_person")
        .join(format!("{digest}.gq"));
    let expected = fs::read(&blob).unwrap();
    fs::remove_file(&blob).unwrap();
    let ledger_before = fs::read(temp.path().join("__cluster/state.json")).unwrap();
    let status = cluster_json(temp.path(), "observe");
    assert_eq!(
        fs::read(temp.path().join("__cluster/state.json")).unwrap(),
        ledger_before,
        "observing payload drift must not alter authoritative state"
    );
    assert!(
        status["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .any(|diagnostic| diagnostic["code"] == "catalog_payload_missing"
                && diagnostic["message"]
                    .as_str()
                    .unwrap()
                    .contains("restore the authoritative payload")),
        "{status}"
    );
    apply_cluster_fixture(temp.path());
    assert!(
        !blob.exists(),
        "unchanged configuration must not repair untargeted payloads"
    );
    // Restore the authoritative immutable payload from backup; apply has no
    // repair override that could substitute a different policy or query.
    fs::write(&blob, &expected).unwrap();
    let clean = cluster_json(temp.path(), "observe");
    assert!(
        clean["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .all(|diagnostic| !diagnostic["code"]
                .as_str()
                .unwrap()
                .starts_with("catalog_payload")),
        "{clean}"
    );
}

/// A server on a clone root (`--base`) serves its base's cluster under the
/// base's policies and stored queries, keeps its writes across a clean restart,
/// takes no deployment and never writes the base; a bad start takes no lock.
#[cfg(unix)]
#[test]
fn cluster_e2e_server_on_a_clone_root_serves_its_base_and_takes_no_deployment() {
    let base = tempdir().unwrap();
    write_cluster_config_fixture(base.path());
    fs::write(
        base.path().join("live.policy.yaml"),
        "version: 1\ngroups:\n  operators: [act-live]\nrules:\n  - id: operator\n    allow:\n      actors: { group: operators }\n      actions: [config_manage]\n",
    )
    .unwrap();
    fs::write(
        base.path().join("graph.policy.yaml"),
        "version: 1\ngroups:\n  operators: [act-live]\nrules:\n  - id: operator\n    allow:\n      actors: { group: operators }\n      actions: [read, change, invoke_query]\n",
    )
    .unwrap();
    fs::write(
        base.path().join("cluster.yaml"),
        "version: 1\nmetadata:\n  name: clone-base\nstate:\n  backend: cluster\n  lock: true\ngraphs:\n  knowledge:\n    schema: ./people.pg\n    queries:\n      find_person:\n        file: ./people.gq\npolicies:\n  operators:\n    file: ./live.policy.yaml\n    applies_to: [cluster]\n  graph_operators:\n    file: ./graph.policy.yaml\n    applies_to: [knowledge]\n",
    )
    .unwrap();
    bootstrap_cluster_fixture(base.path(), &format!("file://{}", base.path().display()));
    seed_as_storage_owner(
        &applied_graph_path(base.path(), "knowledge"),
        "{\"type\":\"Person\",\"data\":{\"name\":\"Alice\",\"age\":31}}\n",
    );
    let before = tree_bytes(base.path());

    let clone = tempdir().unwrap();
    let tokens = [(
        "OMNIGRAPH_SERVER_BEARER_TOKENS_JSON",
        r#"{"act-live":"live-token","act-reader":"reader-token"}"#,
    )];
    let find = |server: &TestServer, token: &str, name: &str| {
        let mut command = live_policy_cli(server, token);
        command.args([
            "query",
            "find_person",
            "--target",
            KEYED_SERVER_NAME,
            "--graph",
            "knowledge",
            "--params",
            &serde_json::json!({ "name": name }).to_string(),
            "--json",
        ]);
        command
    };
    let found = |server: &TestServer, name: &str| {
        parse_stdout_json(&output_success(&mut find(server, "live-token", name)))["row_count"]
            .as_u64()
            .unwrap()
    };

    let server = spawn_server_with_cluster_base_env(clone.path(), base.path(), &tokens);
    assert_eq!(
        found(&server, "Alice"),
        1,
        "the base's stored query answers from the base's rows"
    );
    live_policy_expect_forbidden(&mut live_policy_mutation(&server, "Mallory"));
    output_success(live_policy_cli(&server, "live-token").args([
        "mutate",
        "add_person",
        "--target",
        KEYED_SERVER_NAME,
        "--graph",
        "knowledge",
        "-e",
        "query add_person($name: String) { insert Person { name: $name } }",
        "--params",
        r#"{"name":"Bob"}"#,
        "--json",
    ]));
    assert_eq!(found(&server, "Bob"), 1);

    let status = live_policy_status(&server, "live-token");
    assert!(
        status.is_object(),
        "the cluster's status reads its policies through the base: {status}"
    );
    for verb in ["plan", "apply"] {
        let mut command = live_policy_cli(&server, "live-token");
        command
            .args(["cluster", verb, "--target", KEYED_SERVER_NAME, "--config"])
            .arg(base.path())
            .arg("--json");
        let refused = output_failure(&mut command);
        let text = format!(
            "{}{}",
            stdout_string(&refused),
            String::from_utf8_lossy(&refused.stderr)
        );
        assert!(
            text.contains("takes no deployment"),
            "cluster {verb} through a server on a clone root: {text}"
        );
    }

    server.stop_cleanly();
    assert!(
        tree_bytes(base.path()) == before,
        "the base is never written: a file under it was added, removed or changed"
    );
    assert!(clone.path().join("__clone/created").exists());
    assert!(
        !clone.path().join("__cluster/lock.json").exists(),
        "a clean stop releases the clone root's lock"
    );

    let server = spawn_server_with_cluster_base_env(clone.path(), base.path(), &tokens);
    assert_eq!(
        found(&server, "Bob"),
        1,
        "a second start finds the clone's own write"
    );
    assert_eq!(found(&server, "Alice"), 1);
    server.stop_cleanly();

    let uri =
        |path: &std::path::Path| format!("file://{}", fs::canonicalize(path).unwrap().display());
    let (clone_uri, base_uri) = (uri(clone.path()), uri(base.path()));
    let other = tempdir().unwrap();
    let other_uri = uri(other.path());
    let clone_dir = clone.path().to_str().unwrap();
    let refusals: [(&[&str], &str); 5] = [
        (
            &["--cluster", &clone_uri, "--unauthenticated"],
            "start the server with --base",
        ),
        (
            &[
                "--cluster",
                clone_dir,
                "--base",
                &base_uri,
                "--unauthenticated",
            ],
            "not by a config directory",
        ),
        (
            &[
                "--cluster",
                &other_uri,
                "--base",
                &clone_uri,
                "--unauthenticated",
            ],
            "it is a clone root",
        ),
        (&["--base", &base_uri, "--unauthenticated"], "--cluster"),
        (
            &[
                "--cluster",
                &clone_uri,
                "--base",
                &base_uri,
                "--bootstrap-handoff",
                "handoff.json",
            ],
            "--bootstrap-handoff",
        ),
    ];
    for (args, needle) in refusals {
        let refusal = server_start_refusal(args);
        assert!(refusal.contains(needle), "{args:?}: {refusal}");
    }
    assert!(
        !clone.path().join("__cluster/lock.json").exists(),
        "a refused start takes no lock on the clone root"
    );

    let server = spawn_server_with_cluster_base_env(clone.path(), base.path(), &tokens);
    assert_eq!(
        found(&server, "Bob"),
        1,
        "the refused starts left the clone root startable with its base"
    );
}

fn live_apply(config_dir: &std::path::Path, server: &TestServer, token: &str) -> serde_json::Value {
    let mut command = cli();
    command
        .envs(server.credential(token))
        .args([
            "cluster",
            "apply",
            "--target",
            KEYED_SERVER_NAME,
            "--config",
        ])
        .arg(config_dir)
        .arg("--json")
        .timeout(std::time::Duration::from_secs(30));
    let result = parse_stdout_json(&output_success(&mut command));
    assert_eq!(result["active"], true, "{result}");
    assert_eq!(
        result["deployment"]["result"]["converged"], true,
        "{result}"
    );
    result
}

fn live_get(server: &TestServer, path: &str) -> serde_json::Value {
    let response = graph_http_client()
        .get(format!("{}{path}", server.base_url))
        .bearer_auth("live-deployment-token")
        .timeout(std::time::Duration::from_secs(10))
        .send()
        .unwrap();
    let status = response.status();
    let body = response.text().unwrap();
    assert!(status.is_success(), "{path}: {status}: {body}");
    serde_json::from_str(&body).unwrap()
}

/// Restart takes exactly one manifest version for the successor's claim.
/// Compare every other field, including table pins and entity counts.
fn assert_reclaimed_snapshot(actual: serde_json::Value, previous: &serde_json::Value) {
    let mut expected = previous.clone();
    let version = expected["graph_manifest_version"].as_u64().unwrap();
    expected["graph_manifest_version"] = (version + 1).into();
    assert_eq!(actual, expected);
}

fn live_snapshot(server: &TestServer, graph: &str) -> serde_json::Value {
    live_get(server, &format!("/graphs/{graph}/snapshot"))
}

fn assert_live_tool_data(server: &TestServer) {
    let result = parse_stdout_json(&output_success(
        live_policy_cli(server, "live-deployment-token").args([
            "query",
            "tools",
            "--target",
            KEYED_SERVER_NAME,
            "--graph",
            "tools",
            "--json",
        ]),
    ));
    assert_eq!(result["row_count"], 1, "{result}");
    assert_eq!(result["rows"][0]["t.name"], "Retained", "{result}");
}

fn assert_live_person_query(server: &TestServer) {
    let result = parse_stdout_json(&output_success(
        live_policy_cli(server, "live-deployment-token").args([
            "query",
            "find_person",
            "--target",
            KEYED_SERVER_NAME,
            "--graph",
            "knowledge",
            "--params",
            r#"{"name":"Alice"}"#,
            "--json",
        ]),
    ));
    assert_eq!(result["row_count"], 1, "{result}");
    assert_eq!(result["rows"][0]["p.name"], "Alice", "{result}");
}

fn assert_live_graph_absent(server: &TestServer, graph: &str) {
    let response = graph_http_client()
        .get(format!("{}/graphs/{graph}/snapshot", server.base_url))
        .bearer_auth("live-deployment-token")
        .timeout(std::time::Duration::from_secs(10))
        .send()
        .unwrap();
    assert_eq!(response.status(), 404, "{}", response.text().unwrap());
}

fn live_graph_removal_deletes_owned_storage(
    config_dir: &std::path::Path,
    server: &TestServer,
    root: &str,
) -> serde_json::Value {
    output_success(live_policy_cli(server, "live-deployment-token").args([
        "mutate",
        "seed",
        "--target",
        KEYED_SERVER_NAME,
        "--graph",
        "tools",
        "-e",
        "query seed() { replace Tool { name: \"Retained\" } }",
        "--json",
    ]));
    let snapshot = live_snapshot(server, "tools");
    let history = live_get(server, "/graphs/tools/commits");
    assert_live_tool_data(server);
    let config_path = config_dir.join("cluster.yaml");
    let source = fs::read_to_string(&config_path).unwrap();
    let mut expanded: yaml_serde::Value = yaml_serde::from_str(&source).unwrap();
    expanded["graphs"]["retired"] = expanded["graphs"]["tools"].clone();
    expanded["policies"]["graph_operators"]["applies_to"]
        .as_sequence_mut()
        .unwrap()
        .push(yaml_serde::Value::from("retired"));
    fs::write(&config_path, yaml_serde::to_string(&expanded).unwrap()).unwrap();
    live_apply(config_dir, server, "live-deployment-token");
    output_success(live_policy_cli(server, "live-deployment-token").args([
        "mutate",
        "seed",
        "--target",
        KEYED_SERVER_NAME,
        "--graph",
        "retired",
        "-e",
        "query seed() { replace Tool { name: \"Deleted\" } }",
        "--json",
    ]));
    assert!(live_get(server, "/graphs/retired/commits")["commits"].is_array());
    fs::write(&config_path, &source).unwrap();

    // Candidate permissions cannot authorize deletion. The current policy
    // denies this caller and both serving state and durable files stay intact.
    let status_before = live_policy_status(server, "live-deployment-token");
    let deleted_before = live_snapshot(server, "retired");
    live_policy_expect_forbidden(
        live_policy_cli(server, "reader-token")
            .args([
                "cluster",
                "apply",
                "--target",
                KEYED_SERVER_NAME,
                "--config",
            ])
            .arg(config_dir)
            .arg("--json"),
    );
    assert_eq!(
        live_policy_status(server, "live-deployment-token"),
        status_before
    );
    assert_eq!(live_snapshot(server, "retired"), deleted_before);

    // Server-only preview describes destructive removal without changing
    // either the ledger or the graph's readable data/history.
    let plan = parse_stdout_json(&output_success(
        live_policy_cli(server, "live-deployment-token")
            .args(["cluster", "plan", "--target", KEYED_SERVER_NAME, "--config"])
            .arg(config_dir)
            .arg("--json"),
    ));
    assert_eq!(plan["ok"], true, "{plan}");
    let removal = plan["changes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|change| change["resource"] == "graph.retired")
        .unwrap();
    assert_eq!(removal["operation"], "delete");
    let retired_root = tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(omnigraph_cluster::resolve_graph_storage_uri(
            root, "retired",
        ))
        .unwrap();
    assert_eq!(removal["delete_root"], retired_root);
    assert_eq!(
        live_policy_status(server, "live-deployment-token"),
        status_before
    );
    assert_eq!(live_snapshot(server, "retired"), deleted_before);

    let accepted = parse_stdout_json(&output_success(
        live_policy_cli(server, "live-deployment-token")
            .args([
                "cluster",
                "apply",
                "--target",
                KEYED_SERVER_NAME,
                "--config",
            ])
            .arg(config_dir)
            .args(["--no-wait", "--timeout", "30", "--json"]),
    ));
    let deployment_id = accepted["deployment"]["id"]
        .as_str()
        .or_else(|| accepted["deployment"]["result"]["id"].as_str())
        .unwrap();
    let deleted = parse_stdout_json(&output_success(
        live_policy_cli(server, "live-deployment-token").args([
            "cluster",
            "status",
            "--target",
            KEYED_SERVER_NAME,
            "--deployment-id",
            deployment_id,
            "--wait",
            "--timeout",
            "30",
            "--json",
        ]),
    ));
    assert_eq!(deleted["active"], true, "{deleted}");
    assert_eq!(
        deleted["deployment"]["result"]["graphs"]["retired"]["outcome"], "deleted",
        "{deleted}"
    );
    assert_live_graph_absent(server, "retired");
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let storage = omnigraph::storage::storage_for_uri(root).unwrap();
        assert!(!storage.exists(&retired_root).await.unwrap());
    });
    assert_eq!(live_snapshot(server, "tools"), snapshot);
    assert_eq!(live_get(server, "/graphs/tools/commits"), history);
    assert_live_tool_data(server);

    // Reusing the original ID only returns the deletion receipt.
    let id = deleted["deployment"]["result"]["id"].as_str().unwrap();
    let repeat = parse_stdout_json(&output_success(
        live_policy_cli(server, "live-deployment-token")
            .args([
                "cluster",
                "apply",
                "--target",
                KEYED_SERVER_NAME,
                "--deployment-id",
                id,
                "--config",
            ])
            .arg(config_dir)
            .arg("--json"),
    ));
    assert_eq!(repeat, deleted);

    // A later declaration creates a new, empty graph lifetime. An observation
    // of the old deletion ID must never delete this replacement.
    fs::write(&config_path, yaml_serde::to_string(&expanded).unwrap()).unwrap();
    let created = live_apply(config_dir, server, "live-deployment-token");
    assert_eq!(
        created["deployment"]["result"]["graphs"]["retired"]["outcome"],
        "created"
    );
    let replacement = live_snapshot(server, "retired");
    assert_ne!(replacement, deleted_before);
    let empty = parse_stdout_json(&output_success(
        live_policy_cli(server, "live-deployment-token").args([
            "query",
            "tools",
            "--target",
            KEYED_SERVER_NAME,
            "--graph",
            "retired",
            "--json",
        ]),
    ));
    assert_eq!(empty["row_count"], 0, "{empty}");
    // The server that removed the graph writes to its replacement: the claim
    // it held on the removed root does not stand in for one on the new root.
    output_success(live_policy_cli(server, "live-deployment-token").args([
        "mutate",
        "seed",
        "--target",
        KEYED_SERVER_NAME,
        "--graph",
        "retired",
        "-e",
        "query seed() { insert Tool { name: \"Replacement\" } }",
        "--json",
    ]));
    let written = live_snapshot(server, "retired");
    assert_ne!(written, replacement);
    let replacement = written;
    fs::write(&config_path, &source).unwrap();
    let observed = parse_stdout_json(&output_failure(
        live_policy_cli(server, "live-deployment-token")
            .args([
                "cluster",
                "apply",
                "--target",
                KEYED_SERVER_NAME,
                "--deployment-id",
                id,
                "--config",
            ])
            .arg(config_dir)
            .arg("--json"),
    ));
    assert_eq!(observed["active"], false, "{observed}");
    assert_eq!(observed["deployment"], deleted["deployment"]);
    assert_eq!(live_snapshot(server, "retired"), replacement);
    live_apply(config_dir, server, "live-deployment-token");
    assert_live_graph_absent(server, "retired");
    snapshot
}

/// Exercise policy cutover through the public CLI and a real TCP listener.
/// The existing journey owns process startup and the later restart.
fn live_policy_grants_revocations_and_management_handoff(
    config_dir: &std::path::Path,
    server: &TestServer,
) {
    let original_pid = server.id();
    let original_url = server.base_url.clone();
    let graph_policy_path = config_dir.join("graph.policy.yaml");
    let management_path = config_dir.join("live.policy.yaml");
    let original_graph_policy = fs::read_to_string(&graph_policy_path).unwrap();
    let original_management = fs::read_to_string(&management_path).unwrap();

    let before = live_snapshot(server, "knowledge");
    live_policy_expect_forbidden(&mut live_policy_mutation(server, "PolicyBeforeGrant"));
    assert_eq!(live_snapshot(server, "knowledge"), before);
    let before_status = live_policy_status(server, "live-deployment-token");

    let granted = format!(
        "{}  - id: lifecycle-reader\n    allow:\n      actors: {{ group: lifecycle-readers }}\n      actions: [read, change]\n",
        original_graph_policy.replace("groups:\n", "groups:\n  lifecycle-readers: [act-reader]\n")
    );
    fs::write(&graph_policy_path, &granted).unwrap();
    fs::write(
        &management_path,
        original_management.replace("[act-live]", "[act-reader]"),
    )
    .unwrap();
    live_policy_expect_forbidden(
        live_policy_cli(server, "reader-token")
            .args([
                "cluster",
                "apply",
                "--target",
                KEYED_SERVER_NAME,
                "--config",
            ])
            .arg(config_dir)
            .arg("--json"),
    );
    assert_eq!(
        live_policy_status(server, "live-deployment-token"),
        before_status
    );
    assert_eq!(live_snapshot(server, "knowledge"), before);

    // The current administrator can grant data access; the candidate could
    // not authorize its own submission or publish the attempted mutation.
    fs::write(&management_path, &original_management).unwrap();
    live_apply(config_dir, server, "live-deployment-token");
    let mutation = parse_stdout_json(&output_success(&mut live_policy_mutation(
        server,
        "PolicyGranted",
    )));
    assert!(
        mutation["commit"]["graph_commit_id"].is_string(),
        "{mutation}"
    );
    live_policy_assert_granted_row(server);

    fs::write(
        &graph_policy_path,
        granted.replace("actions: [read, change]", "actions: [read]"),
    )
    .unwrap();
    live_apply(config_dir, server, "live-deployment-token");
    let before = live_snapshot(server, "knowledge");
    live_policy_expect_forbidden(&mut live_policy_mutation(server, "PolicyAfterRevocation"));
    assert_eq!(live_snapshot(server, "knowledge"), before);
    live_policy_assert_granted_row(server);

    // Management authority moves independently of graph permissions. act-next
    // has no graph grant and must still be able to observe and restore policy.
    fs::write(
        &management_path,
        original_management.replace("[act-live]", "[act-next]"),
    )
    .unwrap();
    let handoff = live_apply(config_dir, server, "live-deployment-token");
    let current = live_policy_status(server, "next-token");
    assert_eq!(
        current["status"]["result_revision"],
        handoff["deployment"]["result"]["result_revision"]
    );
    live_policy_expect_forbidden(live_policy_cli(server, "live-deployment-token").args([
        "cluster",
        "status",
        "--target",
        KEYED_SERVER_NAME,
        "--json",
    ]));
    fs::write(&management_path, &original_management).unwrap();
    live_policy_expect_forbidden(
        live_policy_cli(server, "live-deployment-token")
            .args([
                "cluster",
                "apply",
                "--target",
                KEYED_SERVER_NAME,
                "--config",
            ])
            .arg(config_dir)
            .arg("--json"),
    );
    assert_eq!(live_policy_status(server, "next-token"), current);
    live_apply(config_dir, server, "next-token");
    live_policy_status(server, "live-deployment-token");
    live_policy_expect_forbidden(live_policy_cli(server, "next-token").args([
        "cluster",
        "status",
        "--target",
        KEYED_SERVER_NAME,
        "--json",
    ]));
    assert_eq!(server.id(), original_pid);
    assert_eq!(server.base_url, original_url);
}

fn live_policy_handoff_before_restart(
    config_dir: &std::path::Path,
    server: &TestServer,
) -> serde_json::Value {
    let management_path = config_dir.join("live.policy.yaml");
    let current = fs::read_to_string(&management_path).unwrap();
    let handoff = current.replace("[act-live]", "[act-next]");
    assert_ne!(
        handoff, current,
        "fixture must still grant act-live management"
    );
    fs::write(management_path, handoff).unwrap();
    let result = live_apply(config_dir, server, "live-deployment-token");
    let receipt = parse_stdout_json(&output_success(
        live_policy_cli(server, "live-deployment-token").args([
            "cluster",
            "status",
            "--target",
            KEYED_SERVER_NAME,
            "--deployment-id",
            result["deployment"]["result"]["id"].as_str().unwrap(),
            "--wait",
            "--timeout",
            "20",
            "--json",
        ]),
    ));
    assert_eq!(receipt["active"], true, "{receipt}");
    assert_eq!(receipt["deployment"], result["deployment"]);
    assert!(receipt.get("status").is_none());
    let current = live_policy_status(server, "next-token");
    live_policy_expect_forbidden(live_policy_cli(server, "live-deployment-token").args([
        "cluster",
        "status",
        "--target",
        KEYED_SERVER_NAME,
        "--json",
    ]));
    live_policy_expect_forbidden(
        live_policy_cli(server, "live-deployment-token")
            .args([
                "cluster",
                "apply",
                "--target",
                KEYED_SERVER_NAME,
                "--config",
            ])
            .arg(config_dir)
            .arg("--json"),
    );
    assert_eq!(live_policy_status(server, "next-token"), current);
    result["deployment"].clone()
}

fn live_policy_state_survives_restart(config_dir: &std::path::Path, server: &TestServer) {
    let before = live_snapshot(server, "knowledge");
    live_policy_expect_forbidden(&mut live_policy_mutation(server, "PolicyAfterRestart"));
    assert_eq!(live_snapshot(server, "knowledge"), before);
    live_policy_assert_granted_row(server);
    live_policy_expect_forbidden(live_policy_cli(server, "live-deployment-token").args([
        "cluster",
        "status",
        "--target",
        KEYED_SERVER_NAME,
        "--json",
    ]));
    let current = live_policy_status(server, "next-token");
    live_policy_expect_forbidden(
        live_policy_cli(server, "live-deployment-token")
            .args([
                "cluster",
                "apply",
                "--target",
                KEYED_SERVER_NAME,
                "--config",
            ])
            .arg(config_dir)
            .arg("--json"),
    );
    assert_eq!(live_policy_status(server, "next-token"), current);
    let management_path = config_dir.join("live.policy.yaml");
    let handoff = fs::read_to_string(&management_path).unwrap();
    let restored = handoff.replace("[act-next]", "[act-live]");
    assert_ne!(restored, handoff, "restart fixture must retain the handoff");
    fs::write(management_path, restored).unwrap();
    live_apply(config_dir, server, "next-token");
    live_policy_status(server, "live-deployment-token");
    live_policy_expect_forbidden(live_policy_cli(server, "next-token").args([
        "cluster",
        "status",
        "--target",
        KEYED_SERVER_NAME,
        "--json",
    ]));
}

fn live_policy_cli(server: &TestServer, token: &str) -> assert_cmd::Command {
    let mut command = cli();
    command
        .envs(server.credential(token))
        .timeout(std::time::Duration::from_secs(30));
    command
}

fn live_policy_mutation(server: &TestServer, name: &str) -> assert_cmd::Command {
    let mut command = live_policy_cli(server, "reader-token");
    command.args([
        "mutate",
        "policy_probe",
        "--target",
        KEYED_SERVER_NAME,
        "--graph",
        "knowledge",
        "-e",
        "query policy_probe($name: String) { replace Person { name: $name } }",
        "--params",
        &serde_json::json!({"name":name}).to_string(),
        "--json",
    ]);
    command
}

fn live_policy_expect_forbidden(command: &mut assert_cmd::Command) {
    let output = output_failure(command);
    let error = parse_stdout_json(&output);
    if let Some(status) = error.get("http_status") {
        assert_eq!(status, 403, "{error}");
        assert_eq!(error["code"], "forbidden", "{error}");
        return;
    }
    let message = error["error"]
        .as_str()
        .expect("CLI error message")
        .to_ascii_lowercase();
    assert!(
        message.contains("forbidden") || message.contains("policy denied"),
        "expected an authorization refusal, got {error}"
    );
}

fn live_policy_status(server: &TestServer, token: &str) -> serde_json::Value {
    parse_stdout_json(&output_success(live_policy_cli(server, token).args([
        "cluster",
        "status",
        "--target",
        KEYED_SERVER_NAME,
        "--json",
    ])))
}

fn live_policy_assert_granted_row(server: &TestServer) {
    let rows = parse_stdout_json(&output_success(live_policy_cli(server, "reader-token").args([
        "query",
        "policy_read",
        "--target",
        KEYED_SERVER_NAME,
        "--graph",
        "knowledge",
        "-e",
        "query policy_read($name: String) { match { $p: Person, $p.name = $name } return { $p.name } }",
        "--params",
        r#"{"name":"PolicyGranted"}"#,
        "--json",
    ])));
    assert_eq!(rows["row_count"], 1, "{rows}");
    assert_eq!(rows["rows"][0]["p.name"], "PolicyGranted", "{rows}");
}

/// Bounded loopback dependencies for the existing local live-deployment journey.
/// The S3 fixture serves HEAD only: overwrite retains the descriptor, while the
/// engine still probes its size before publishing. No cloud credentials or
/// external object service participate in this test.
struct LiveBindingsFixture {
    first: support::managed_http::IntentApiFixture,
    replacement: support::managed_http::IntentApiFixture,
    blobs: support::managed_http::IntentApiFixture,
    final_snapshot: std::cell::RefCell<Option<serde_json::Value>>,
}

impl LiveBindingsFixture {
    fn new() -> Self {
        use crate::support::managed_http::{IntentApiFixture, IntentReply};
        let embedding = |vector| {
            IntentReply::json(
                200,
                serde_json::json!({"data":[{"index":0,"embedding":vector}]}),
            )
        };
        let head = IntentReply {
            status: 200,
            headers: vec![
                ("content-length".into(), "8".into()),
                (
                    "last-modified".into(),
                    "Mon, 05 Oct 2026 00:00:00 GMT".into(),
                ),
                ("etag".into(), "\"lifecycle-external\"".into()),
            ],
            body: Vec::new(),
        };
        Self {
            first: IntentApiFixture::new(vec![
                embedding([1.0, 0.0, 0.0]),
                embedding([1.0, 0.0, 0.0]),
                embedding([0.0, 1.0, 0.0]),
            ]),
            // Rebinding, refused replacement, and post-restart checks each
            // execute a real query. Every call is counted below.
            replacement: IntentApiFixture::new(vec![embedding([1.0, 0.0, 0.0]); 4]),
            blobs: IntentApiFixture::new(vec![head.clone(), head]),
            final_snapshot: std::cell::RefCell::new(None),
        }
    }

    fn envs(&self) -> Vec<(&str, &str)> {
        vec![
            ("OMNIGRAPH_LIFECYCLE_EMBED_KEY", "test-lifecycle-key"),
            ("OMNIGRAPH_EMBEDDINGS_MOCK", "0"),
            ("OMNIGRAPH_EMBED_RETRY_ATTEMPTS", "1"),
            ("OMNIGRAPH_EMBED_TIMEOUT_MS", "2000"),
            ("OMNIGRAPH_EMBED_DEADLINE_MS", "3000"),
            ("AWS_ACCESS_KEY_ID", "lifecycle-test-key"),
            ("AWS_SECRET_ACCESS_KEY", "lifecycle-test-secret"),
            ("AWS_SESSION_TOKEN", ""),
            (
                "AWS_CONFIG_FILE",
                "/nonexistent/omnigraph-lifecycle-aws-config",
            ),
            (
                "AWS_SHARED_CREDENTIALS_FILE",
                "/nonexistent/omnigraph-lifecycle-aws-credentials",
            ),
            ("AWS_REGION", "us-east-1"),
            ("AWS_DEFAULT_REGION", "us-east-1"),
            ("AWS_ENDPOINT", self.blobs.http_origin.as_str()),
            ("AWS_ENDPOINT_URL", self.blobs.http_origin.as_str()),
            ("AWS_ENDPOINT_URL_S3", self.blobs.http_origin.as_str()),
            ("AWS_ALLOW_HTTP", "true"),
            ("AWS_VIRTUAL_HOSTED_STYLE_REQUEST", "false"),
            ("AWS_S3_FORCE_PATH_STYLE", "true"),
            ("AWS_EC2_METADATA_DISABLED", "true"),
            ("OBJECT_STORE_CLIENT_MAX_RETRIES", "0"),
            ("OBJECT_STORE_CLIENT_RETRY_TIMEOUT", "2"),
        ]
    }

    fn exercise(&self, config_dir: &std::path::Path, server: &TestServer) {
        let token = "live-deployment-token";
        let first_profile = yaml_serde::from_str::<yaml_serde::Value>(&format!(
            "kind: openai-compatible\nbase_url: {}/v1\nmodel: space-a\napi_key: ${{OMNIGRAPH_LIFECYCLE_EMBED_KEY}}\n",
            self.first.http_origin
        )).unwrap();
        fs::write(config_dir.join("bindings.pg"), "node SearchDoc { name: String @key text: String embedding: Vector(3) @embed(text) }\nnode Asset { name: String @key content: Blob? }\n").unwrap();
        bindings_edit_config(config_dir, |config| {
            config["graphs"]["bindings"] = yaml_serde::from_str("schema: ./bindings.pg\nembedding_provider: first\nexternal_blobs:\n  allow:\n    - base: s3://lifecycle-assets/first\n      scope: server_safe\n").unwrap();
            config["providers"] = yaml_serde::from_str("embedding: {}\n").unwrap();
            config["providers"]["embedding"]["first"] = first_profile;
            config["policies"]["graph_operators"]["applies_to"]
                .as_sequence_mut()
                .unwrap()
                .push("bindings".into());
        });
        live_apply(config_dir, server, token);
        let data = config_dir.join("binding-vectors.jsonl");
        fs::write(&data, "{\"type\":\"SearchDoc\",\"data\":{\"name\":\"alpha\",\"text\":\"first\",\"embedding\":[1,0,0]}}\n{\"type\":\"SearchDoc\",\"data\":{\"name\":\"beta\",\"text\":\"second\",\"embedding\":[0,1,0]}}\n").unwrap();
        output_success(
            cli()
                .envs(server.credential(token))
                .args([
                    "load",
                    "--target",
                    KEYED_SERVER_NAME,
                    "--graph",
                    "bindings",
                    "--mode",
                    "overwrite",
                    "--yes",
                    "--data",
                ])
                .arg(data)
                .timeout(std::time::Duration::from_secs(30)),
        );
        let before = live_snapshot(server, "bindings");
        bindings_nearest(server, "alpha");
        bindings_nearest(server, "alpha");
        self.assert_embedding_requests(&self.first, &["space-a", "space-a"], "/v1/embeddings");

        // Replacing an already-used profile must replace its lazy engine client.
        bindings_edit_config(config_dir, |config| {
            config["providers"]["embedding"]["first"]["model"] = "space-b".into();
        });
        live_apply(config_dir, server, token);
        bindings_nearest(server, "beta");
        self.assert_embedding_requests(
            &self.first,
            &["space-a", "space-a", "space-b"],
            "/v1/embeddings",
        );
        assert_eq!(live_snapshot(server, "bindings"), before);

        // A new endpoint and graph binding also remove the former definition.
        let replacement = yaml_serde::from_str::<yaml_serde::Value>(&format!(
            "kind: openai-compatible\nbase_url: {}/v2\nmodel: space-c\napi_key: ${{OMNIGRAPH_LIFECYCLE_EMBED_KEY}}\n",
            self.replacement.http_origin
        )).unwrap();
        bindings_edit_config(config_dir, |config| {
            config["providers"]["embedding"]
                .as_mapping_mut()
                .unwrap()
                .remove(yaml_serde::Value::from("first"));
            config["providers"]["embedding"]["replacement"] = replacement;
            config["graphs"]["bindings"]["embedding_provider"] = "replacement".into();
        });
        live_apply(config_dir, server, token);
        bindings_nearest(server, "alpha");
        self.assert_embedding_requests(&self.replacement, &["space-c"], "/v2/embeddings");
        self.first.assert_complete();
        assert_eq!(live_snapshot(server, "bindings"), before);

        // Missing server credentials refuse before acceptance and keep the
        // already-used replacement provider working under its existing binding.
        let config_path = config_dir.join("cluster.yaml");
        let valid_config = fs::read(&config_path).unwrap();
        let ledger = fs::read(config_dir.join("__cluster/state.json")).unwrap();
        let missing = format!(
            "OMNIGRAPH_MISSING_LIFECYCLE_{}",
            uuid::Uuid::new_v4().simple()
        );
        assert!(std::env::var_os(&missing).is_none());
        bindings_edit_config(config_dir, |config| {
            config["providers"]["embedding"]["replacement"]["api_key"] =
                format!("${{{missing}}}").into();
        });
        let refused = output_failure(
            cli()
                .envs(server.credential(token))
                .args([
                    "cluster",
                    "apply",
                    "--target",
                    KEYED_SERVER_NAME,
                    "--config",
                ])
                .arg(config_dir)
                .arg("--json")
                .timeout(std::time::Duration::from_secs(30)),
        );
        // The credential reference is private to the server. The CLI
        // reports the serving conflict and points to the server logs.
        let body = parse_stdout_json(&refused);
        assert_eq!(body["code"], "conflict", "{body}");
        assert!(
            body["error"].as_str().unwrap().contains("server logs"),
            "{body}"
        );
        assert!(!body.to_string().contains(&missing));
        assert!(!String::from_utf8_lossy(&refused.stderr).contains(&missing));
        assert_eq!(
            fs::read(config_dir.join("__cluster/state.json")).unwrap(),
            ledger
        );
        assert_eq!(live_snapshot(server, "bindings"), before);
        assert_eq!(self.replacement.requests().len(), 1);
        fs::write(config_path, valid_config).unwrap();
        bindings_nearest(server, "alpha");
        self.assert_embedding_requests(
            &self.replacement,
            &["space-c", "space-c"],
            "/v2/embeddings",
        );

        bindings_external_load(server, "s3://lifecycle-assets/first/asset.bin", true);
        self.assert_blob_probes(&["/lifecycle-assets/first/asset.bin"]);
        bindings_external_redirect(server, "s3://lifecycle-assets/first/asset.bin");
        let first_blob = live_snapshot(server, "bindings");
        bindings_edit_config(config_dir, |config| {
            config["graphs"]["bindings"]["external_blobs"]["allow"][0]["base"] =
                "s3://lifecycle-assets/second".into();
        });
        live_apply(config_dir, server, token);
        assert_eq!(live_snapshot(server, "bindings"), first_blob);
        bindings_external_load(server, "s3://lifecycle-assets/first/asset.bin", false);
        assert_eq!(live_snapshot(server, "bindings"), first_blob);
        self.assert_blob_probes(&["/lifecycle-assets/first/asset.bin"]);
        bindings_external_redirect(server, "s3://lifecycle-assets/first/asset.bin");

        bindings_external_load(server, "s3://lifecycle-assets/second/asset.bin", true);
        self.assert_blob_probes(&[
            "/lifecycle-assets/first/asset.bin",
            "/lifecycle-assets/second/asset.bin",
        ]);
        let final_snapshot = live_snapshot(server, "bindings");
        // A server must not promote an embedded-only source to server-safe.
        bindings_edit_config(config_dir, |config| {
            config["graphs"]["bindings"]["external_blobs"]["allow"][0]["scope"] =
                "embedded_only".into();
        });
        live_apply(config_dir, server, token);
        bindings_external_load(server, "s3://lifecycle-assets/second/asset.bin", false);
        assert_eq!(live_snapshot(server, "bindings"), final_snapshot);
        bindings_edit_config(config_dir, |config| {
            config["graphs"]["bindings"]
                .as_mapping_mut()
                .unwrap()
                .remove(yaml_serde::Value::from("external_blobs"));
        });
        live_apply(config_dir, server, token);
        bindings_external_load(server, "s3://lifecycle-assets/second/asset.bin", false);
        bindings_external_redirect(server, "s3://lifecycle-assets/second/asset.bin");
        assert_eq!(live_snapshot(server, "bindings"), final_snapshot);
        self.blobs.assert_complete();
        *self.final_snapshot.borrow_mut() = Some(final_snapshot);
    }

    fn assert_after_restart(&self, _config_dir: &std::path::Path, server: &TestServer) {
        let previous = self.replacement.requests().len();
        bindings_nearest(server, "alpha");
        assert_eq!(self.replacement.requests().len(), previous + 1);
        self.assert_embedding_requests(
            &self.replacement,
            &vec!["space-c"; previous + 1],
            "/v2/embeddings",
        );
        self.first.assert_complete();
        bindings_external_load(server, "s3://lifecycle-assets/second/asset.bin", false);
        bindings_external_redirect(server, "s3://lifecycle-assets/second/asset.bin");
        self.blobs.assert_complete();
        assert_reclaimed_snapshot(
            live_snapshot(server, "bindings"),
            self.final_snapshot.borrow().as_ref().unwrap(),
        );
    }

    fn assert_embedding_requests(
        &self,
        fixture: &support::managed_http::IntentApiFixture,
        models: &[&str],
        path: &str,
    ) {
        let requests = fixture.requests();
        assert_eq!(requests.len(), models.len());
        for (request, model) in requests.iter().zip(models) {
            assert_eq!(request.method, "POST");
            assert_eq!(request.path, path);
            assert_eq!(
                request.headers["authorization"],
                "Bearer test-lifecycle-key"
            );
            assert_eq!(request.body["model"], *model);
            assert_eq!(
                request.body["input"],
                serde_json::json!(["same-query-text"])
            );
            assert_eq!(request.body["dimensions"], 3);
        }
    }

    fn assert_blob_probes(&self, paths: &[&str]) {
        let requests = self.blobs.requests();
        assert_eq!(
            requests.len(),
            paths.len(),
            "external I/O must match admitted sources"
        );
        for (request, path) in requests.iter().zip(paths) {
            assert_eq!(
                request.method, "HEAD",
                "overwrite must retain the descriptor without fetching its body"
            );
            assert_eq!(request.path, *path);
        }
    }
}

fn bindings_edit_config(config_dir: &std::path::Path, edit: impl FnOnce(&mut yaml_serde::Value)) {
    let path = config_dir.join("cluster.yaml");
    let mut config: yaml_serde::Value = yaml_serde::from_slice(&fs::read(&path).unwrap()).unwrap();
    edit(&mut config);
    fs::write(path, yaml_serde::to_string(&config).unwrap()).unwrap();
}

fn bindings_nearest(server: &TestServer, expected: &str) {
    let response = graph_http_client().post(format!("{}/graphs/bindings/query", server.base_url))
        .bearer_auth("live-deployment-token")
        .timeout(std::time::Duration::from_secs(10))
        .json(&serde_json::json!({"query":"query nearest_docs($q: String) { match { let $pop = { match { $d: SearchDoc } return { $d } }, from nearest($pop, $d.embedding, $q, k: 1) as $distance } return { $d.name } order { $distance } limit 1 }", "name":"nearest_docs", "params":{"q":"same-query-text"}}))
        .send().unwrap();
    let status = response.status();
    let body: serde_json::Value = response.json().unwrap();
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["row_count"], 1, "{body}");
    assert_eq!(body["rows"][0]["d.name"], expected, "{body}");
}

fn bindings_external_load(server: &TestServer, uri: &str, allowed: bool) {
    let response = graph_http_client().post(format!("{}/graphs/bindings/load", server.base_url))
        .bearer_auth("live-deployment-token")
        .timeout(std::time::Duration::from_secs(10))
        .json(&serde_json::json!({"mode":"overwrite", "data":serde_json::json!({"type":"Asset", "data":{"name":"kept","content":uri}}).to_string()}))
        .send().unwrap();
    let status = response.status();
    let body: serde_json::Value = response.json().unwrap();
    assert_eq!(status.as_u16(), if allowed { 200 } else { 400 }, "{body}");
    if !allowed {
        assert!(
            body["error"].as_str().unwrap().contains("external Blob"),
            "{body}"
        );
    }
}

fn bindings_external_redirect(server: &TestServer, uri: &str) {
    let client = reqwest::blocking::Client::builder()
        .add_root_certificate(tls_gateway::certificate())
        .redirect(reqwest::redirect::Policy::none())
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .unwrap();
    let response = client
        .get(format!("{}/graphs/bindings/blob", server.base_url))
        .header(
            omnigraph_api_types::HTTP_API_CONTRACT_HEADER,
            omnigraph_api_types::HTTP_API_CONTRACT,
        )
        .bearer_auth("live-deployment-token")
        .query(&[
            ("entity", "node"),
            ("type", "Asset"),
            ("id", "kept"),
            ("property", "content"),
        ])
        .send()
        .unwrap();
    assert_eq!(response.status(), 302);
    assert_eq!(response.headers()[reqwest::header::LOCATION], uri);
}

/// Manual release evidence for takeover on AWS, including requests that outlive
/// the real server that signed them. Each delivery order uses a fresh cluster.
#[cfg(unix)]
#[test]
#[ignore = "AWS: native regional S3 bucket, disposable prefix, AWS CLI v2 and qualification roles"]
fn native_aws_s3_takeover() {
    use omnigraph_api_types::{HTTP_API_CONTRACT, HTTP_API_CONTRACT_HEADER, build};
    use std::{collections::BTreeMap, path::Path, process::Command};

    let bucket = std::env::var("OMNIGRAPH_S3_TEST_BUCKET").expect("native AWS test bucket");
    let prefix = std::env::var("OMNIGRAPH_S3_TEST_PREFIX").expect("disposable AWS test prefix");
    let server = std::env::var_os("CARGO_BIN_EXE_omnigraph-server").expect("AWS server binary");
    let commit = build::SOURCE_COMMIT.expect("build the candidate with OMNIGRAPH_SOURCE_VERSION");
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/native_aws_s3");
    let revision = Command::new("git")
        .current_dir(&dir)
        .args(["rev-parse", "HEAD"])
        .output()
        .unwrap();
    assert!(revision.status.success());
    assert_eq!(String::from_utf8(revision.stdout).unwrap().trim(), commit);

    // Capture the changed schema with the same code as a remote CLI apply;
    // the original immutable input must still be recoverable after SIGKILL.
    let temp = tempdir().unwrap();
    for name in ["cluster.yaml", "management.yaml", "graph.yaml"] {
        fs::copy(dir.join("fixture").join(name), temp.path().join(name)).unwrap();
    }
    fs::write(
        temp.path().join("people.pg"),
        "node Person { name: String @key\n note: String? }\n",
    )
    .unwrap();
    let run_id = uuid::Uuid::new_v4().simple().to_string();
    let mut deployments = BTreeMap::new();
    for order in ["before", "after"] {
        let root = format!(
            "s3://{bucket}/{}/native-takeover-{run_id}/deployment-acceptance-{order}",
            prefix.trim_matches('/')
        );
        let bundle = omnigraph_cluster::capture_deployment_for_server(temp.path(), &root).unwrap();
        deployments.insert(root, bundle);
    }
    let inputs = temp.path().join("deployments.json");
    fs::write(&inputs, serde_json::to_vec(&deployments).unwrap()).unwrap();
    let status = Command::new("python3")
        .args(["-E", "-B", "-u"])
        .arg(dir.join("run.py"))
        .args(["--cli", env!("CARGO_BIN_EXE_omnigraph"), "--server"])
        .arg(server)
        .args([
            "--commit",
            commit,
            "--version",
            &build::reported_version(env!("CARGO_PKG_VERSION")),
            "--run-id",
            &run_id,
            "--deployments",
        ])
        .arg(inputs)
        .args([
            "--contract-header",
            HTTP_API_CONTRACT_HEADER,
            "--contract",
            HTTP_API_CONTRACT,
        ])
        .status()
        .expect("run native AWS qualification with Python 3");
    assert!(
        status.success(),
        "native AWS qualification failed: {status}"
    );
}

#[test]
fn cluster_e2e_s3_cluster_moves_to_another_bucket_issue_1233() {
    let bucket = "OMNIGRAPH_S3_TEST_BUCKET";
    a_cluster_moves("s3", bucket, "OMNIGRAPH_S3_TEST_RELOCATION_BUCKET", true);
}

/// The copy of a killed server's root holds its lock, and the next server takes over
/// once that lease runs out.
#[test]
fn cluster_e2e_s3_cluster_of_a_killed_server_moves_to_another_bucket_issue_1233() {
    let bucket = "OMNIGRAPH_S3_TEST_BUCKET";
    a_cluster_moves("s3", bucket, "OMNIGRAPH_S3_TEST_RELOCATION_BUCKET", false);
}

/// Azure keeps the lock after a clean stop, so the copy is unlocked by its exact ID.
#[test]
fn cluster_e2e_azure_cluster_moves_to_another_container_issue_1233() {
    let container = "OMNIGRAPH_AZURE_TEST_CONTAINER";
    let second = "OMNIGRAPH_AZURE_TEST_RELOCATION_CONTAINER";
    a_cluster_moves("az", container, second, true);
}

/// A whole cluster, copied to another bucket and then deleted from the first one, is
/// served, written, deployed to and cleaned by the real binaries (the relocated roots
/// RFC). `first` and `second` are the variables that name the buckets, and `clean_stop`
/// is how the first server ends.
fn a_cluster_moves(scheme: &str, first: &str, second: &str, clean_stop: bool) {
    let Ok(old) = std::env::var(first) else {
        eprintln!("skipping {scheme} cluster move: {first} is not set");
        return;
    };
    let new = std::env::var(second).unwrap_or_else(|_| panic!("{second} names the second one"));
    let run = uuid::Uuid::new_v4();
    let old_root = format!("{scheme}://{old}/cluster-move/{run}");
    let new_root = format!("{scheme}://{new}/moved/{run}");
    let temp = tempdir().unwrap();
    let dir = temp.path();
    write_cluster_config_fixture(dir);
    let policy =
        |rules: &str| format!("version: 1\ngroups:\n  operators: [act-live]\nrules:\n{rules}");
    let allow = |id: &str, actions: &str| {
        format!(
            "  - id: {id}\n    allow:\n      actors: {{ group: operators }}\n      \
             actions: [{actions}]\n"
        )
    };
    let manage = policy(&allow("deploy", "config_manage"));
    fs::write(dir.join("cluster.policy.yaml"), manage).unwrap();
    let data = allow("data", "schema_apply, read, change, maintain, reclaim");
    let branches = allow("branches", "branch_create, branch_delete, branch_claim");
    let graph = policy(&format!("{data}{branches}      target_branch_scope: any\n"));
    fs::write(dir.join("graph.policy.yaml"), graph).unwrap();
    let configure = |root: &str, query: &str| {
        let gq = format!("query {query}() {{ match {{ $p: Person }} return {{ $p.name }} }}\n");
        fs::write(dir.join("people.gq"), gq).unwrap();
        let yaml = format!(
            "storage: {root}\nversion: 1\nmetadata:\n  name: moved\nstate:\n  \
             backend: cluster\n  lock: true\ngraphs:\n  knowledge:\n    schema: ./people.pg\n    \
             queries:\n      {query}:\n        file: ./people.gq\npolicies:\n  operators:\n    \
             file: ./cluster.policy.yaml\n    applies_to: [cluster]\n  graph_operators:\n    \
             file: ./graph.policy.yaml\n    applies_to: [knowledge]\n"
        );
        fs::write(dir.join("cluster.yaml"), yaml).unwrap();
    };
    let start = |cluster: &std::path::Path| {
        let tokens = r#"{"act-live":"live-deployment-token"}"#;
        let env = [
            ("OMNIGRAPH_SERVER_BEARER_TOKENS_JSON", tokens),
            // A silent owner is taken over after one and a half leases.
            ("OMNIGRAPH_CLUSTER_LEASE_SECONDS", "4"),
        ];
        spawn_server_with_cluster_env(cluster, &env)
    };
    let client = |server: &TestServer, args: &[&str]| {
        let mut command = cli();
        command
            .envs(server.credential("live-deployment-token"))
            .args(["--target", KEYED_SERVER_NAME])
            .args(args);
        command
    };
    let on_graph = |server: &TestServer, args: &[&str]| {
        output_success(client(server, args).args(["--graph", "knowledge"]))
    };
    let load = |server: &TestServer, branch: &str, name: &str| {
        let file = dir.join("row.jsonl");
        let row = serde_json::json!({"type":"Person","data":{"name":name,"age":31}});
        fs::write(&file, row.to_string()).unwrap();
        let file = file.to_str().unwrap();
        let args = [
            "load", "--data", file, "--mode", "upsert", "--branch", branch,
        ];
        on_graph(server, &args);
    };
    let branch = |server: &TestServer, name: &str, from: &str| {
        on_graph(server, &["branch", "create", name, "--from", from]);
    };
    let rows = |server: &TestServer, expected: &[(&str, u64)]| {
        for (branch, count) in expected {
            let query = "query people() { match { $p: Person } return { $p.name } }";
            let response = graph_http_client()
                .post(format!("{}/graphs/knowledge/query", server.base_url))
                .bearer_auth("live-deployment-token")
                .json(
                    &serde_json::json!({"query":query,"name":"people","params":{},"branch":branch}),
                )
                .send()
                .unwrap();
            let body: serde_json::Value = response.json().unwrap();
            assert_eq!(body["row_count"], *count, "{branch}: {body}");
        }
    };
    let inventory = |mut listing: assert_cmd::Command| {
        let args = [
            "branch",
            "list",
            "--detailed",
            "--graph",
            "knowledge",
            "--json",
        ];
        let listing = parse_stdout_json(&output_success(listing.args(args)));
        branch_inventory(&listing).unwrap_or_else(|error| panic!("{error}: {listing}"))
    };

    configure(&old_root, "people");
    bootstrap_cluster_fixture(dir, &old_root);
    let server = start(dir);
    load(&server, "main", "Alice");
    branch(&server, "unwritten", "main");
    branch(&server, "written", "main");
    load(&server, "written", "Bob");
    branch(&server, "child", "written");
    branch(&server, "parent", "main");
    load(&server, "parent", "Pat");
    branch(&server, "orphan", "parent");
    on_graph(&server, &["branch", "delete", "parent", "--yes"]);
    load(&server, "main", "Carol");
    let before = [
        ("main", 2),
        ("unwritten", 1),
        ("written", 2),
        ("child", 2),
        ("orphan", 2),
    ];
    rows(&server, &before);
    let source_branches = inventory(client(&server, &[]));
    if clean_stop {
        server.stop_cleanly();
    } else {
        server.stop();
    }

    let source_files = stored_objects(&old_root, Some(&new_root));
    assert_eq!(stored_objects(&new_root, None), source_files);
    empty_store_root(&old_root);
    if scheme == "s3" {
        let mut direct = cli();
        direct.args(["--target", &new_root]);
        assert_eq!(inventory(direct), source_branches);
    } else {
        unlock_storage_fixture(&new_root);
    }

    let server = start(std::path::Path::new(&new_root));
    rows(&server, &before);
    assert_eq!(inventory(client(&server, &[])), source_branches);
    for name in ["main", "unwritten", "child", "orphan"] {
        load(&server, name, "Zed");
    }
    branch(&server, "grandchild", "child");
    let config = dir.to_str().unwrap();
    let apply = ["cluster", "apply", "--json", "--config", config];
    // The configuration still names the first bucket, then the second.
    configure(&old_root, "everyone");
    let refused = output_failure(&mut client(&server, &apply));
    assert!(stored_objects(&old_root, None).is_empty(), "{refused:?}");
    configure(&new_root, "everyone");
    let applied = parse_stdout_json(&output_success(&mut client(&server, &apply)));
    assert_eq!(applied["active"], true, "{applied}");
    server.stop_cleanly();

    // The CLI has no stopped-server commands on Azure.
    if scheme == "s3" {
        let cleanup = [
            "--target",
            &new_root,
            "--as",
            "act-live",
            "cleanup",
            "--graph",
            "knowledge",
            "--keep",
            "1",
            "--confirm",
            "--yes",
            "--claim",
            "--json",
        ];
        output_success(cli().args(cleanup));
    }
    unlock_storage_fixture(&new_root);
    let server = start(std::path::Path::new(&new_root));
    let after = [
        ("main", 3),
        ("unwritten", 2),
        ("written", 2),
        ("child", 3),
        ("orphan", 3),
        ("grandchild", 3),
    ];
    rows(&server, &after);
    server.stop_cleanly();
    assert!(
        stored_objects(&old_root, None).is_empty(),
        "written at the old root"
    );
}

/// The state of every branch in one `branch list --detailed --json`: the commit of a ready
/// branch, or whether the deletion of an unfinished one is pending. It refuses a listing
/// that proves nothing about a copy, so that two of them cannot match.
fn branch_inventory(
    listing: &serde_json::Value,
) -> Result<std::collections::BTreeMap<String, Result<String, bool>>, String> {
    use std::collections::{BTreeMap, BTreeSet};

    let entries = |field: &str| listing[field].as_array().ok_or(format!("no `{field}`"));
    let mut names = BTreeSet::new();
    for name in entries("branches")? {
        let name = name.as_str().ok_or("a branch without a name")?;
        if !names.insert(name) {
            return Err(format!("`{name}` is twice in `branches`"));
        }
    }
    let mut states = BTreeMap::new();
    for detail in entries("details")? {
        let name = detail["name"].as_str().ok_or("a detail without a name")?;
        let pending = match &detail["retirement_pending"] {
            serde_json::Value::Null => false,
            pending => pending.as_bool().ok_or("a malformed retirement")?,
        };
        let state = match (&detail["head"], pending) {
            (serde_json::Value::Null, pending) => Err(pending),
            (_, true) => return Err(format!("`{name}` has a head and a pending deletion")),
            (head, false) => match head["graph_commit_id"].as_str() {
                Some(commit) if !commit.is_empty() => Ok(commit.to_owned()),
                _ => return Err(format!("the head of `{name}` has no commit")),
            },
        };
        if states.insert(name.to_owned(), state).is_some() {
            return Err(format!("`{name}` is twice in `details`"));
        }
    }
    if !names.iter().copied().eq(states.keys().map(String::as_str)) {
        return Err("`branches` and `details` name different branches".to_owned());
    }
    match states.get("main") {
        Some(Ok(_)) => Ok(states),
        _ => Err("`main` is missing or not ready".to_owned()),
    }
}

#[test]
fn a_branch_inventory_that_proves_nothing_is_refused_issue_1233() {
    use serde_json::json;

    let ready = |name: &str| json!({"name": name, "head": {"graph_commit_id": "01J"}});
    let listing = |branches: &[&str], details: &[serde_json::Value]| {
        branch_inventory(&json!({"branches": branches, "details": details}))
    };
    let unfinished = [
        ready("main"),
        json!({"name": "a", "retirement_pending": false}),
        json!({"name": "b"}),
        json!({"name": "c", "retirement_pending": true}),
    ];
    let states = listing(&["main", "a", "b", "c"], &unfinished).unwrap();
    let states: Vec<_> = states.into_iter().collect();
    let expected = [
        ("a", Err(false)),
        ("b", Err(false)),
        ("c", Err(true)),
        ("main", Ok("01J".to_owned())),
    ];
    assert_eq!(
        states,
        expected.map(|(name, state)| (name.to_owned(), state))
    );

    let both = ["main", "a"];
    for (branches, details, reason) in [
        (
            &["main", "main"][..],
            vec![ready("main"), ready("a")],
            "twice in `branches`",
        ),
        (
            &both,
            vec![ready("main"), ready("main")],
            "twice in `details`",
        ),
        (
            &both,
            vec![ready("main"), ready("a"), ready("a")],
            "twice in `details`",
        ),
        (&both, vec![ready("main")], "different branches"),
        (
            &["main"],
            vec![ready("main"), ready("a")],
            "different branches",
        ),
        (&both, vec![ready("main"), ready("b")], "different branches"),
        (&["a"], vec![ready("a")], "`main` is missing"),
        (&[], vec![], "`main` is missing"),
        (
            &["main"],
            vec![json!({"name": "main"})],
            "`main` is missing",
        ),
        (
            &["main"],
            vec![json!({"name": "main", "retirement_pending": true})],
            "`main` is missing",
        ),
        (
            &["main"],
            vec![json!({"name": "main", "head": {"graph_commit_id": ""}})],
            "has no commit",
        ),
        (
            &both,
            vec![ready("main"), json!({"name": "a", "head": {}})],
            "has no commit",
        ),
        (
            &both,
            vec![
                ready("main"),
                json!({
                    "name": "a",
                    "head": {"graph_commit_id": "01J"},
                    "retirement_pending": true,
                }),
            ],
            "a head and a pending deletion",
        ),
    ] {
        let error = listing(branches, &details).expect_err(reason);
        assert!(error.contains(reason), "{error} instead of {reason}");
    }
    branch_inventory(&json!({"branches": ["main"]})).expect_err("no details");
}

/// The size of every object under `root`, by its path in that root, after copying each
/// one to the same path under `copy`, if any.
fn stored_objects(root: &str, copy: Option<&str>) -> std::collections::BTreeMap<String, u64> {
    use futures::TryStreamExt;
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let (store, base) = lance::io::ObjectStore::from_uri(root).await.unwrap();
        let listing = store.read_dir_all(&base, None).try_collect::<Vec<_>>();
        let mut objects = std::collections::BTreeMap::new();
        for object in listing.await.unwrap() {
            if let Some(copy) = copy {
                let (target, target_base) = lance::io::ObjectStore::from_uri(copy).await.unwrap();
                let key = object.location.prefix_match(&base).unwrap();
                let key = target_base.parts().chain(key).collect();
                let bytes = store.read_one_all(&object.location).await.unwrap();
                target.put(&key, &bytes).await.unwrap();
            }
            let key = object
                .location
                .as_ref()
                .strip_prefix(base.as_ref())
                .unwrap();
            objects.insert(key.to_owned(), object.size);
        }
        objects
    })
}

fn empty_store_root(root: &str) {
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let (store, base) = lance::io::ObjectStore::from_uri(root).await.unwrap();
        store.remove_dir_all(base).await.unwrap();
    });
    assert!(stored_objects(root, None).is_empty(), "{root}");
}

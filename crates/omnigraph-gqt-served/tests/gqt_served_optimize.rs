//! `--- optimize` against a server: the served executor submits the
//! recorded operation and waits for its record, as `omnigraph optimize`
//! does by default. The record needs what the conformance server
//! (`gqt_served_conformance.rs`: unauthenticated, no cluster) has not: the
//! operation routes on, an applied cluster and an actor with `maintain`.
//! So this journey boots a production server on an applied cluster in a
//! child process, the way the server's own operation-routes test does, and
//! runs one case through `execute_served`: the seed through `/load`, the
//! optimize through `/operations/optimize`, the reads around it through
//! `/query`. The in-process verdict of the same case is the control.

use std::fs;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use omnigraph_gqt::ServerTarget;

const ROOT: &str = "OMNIGRAPH_GQT_OPTIMIZE_TEST_ROOT";

const SCHEMA: &str = "node Person {\n  name: String @key\n}\n";

/// One operator who may seed, read and maintain the graph.
const POLICY: &str = r#"
version: 1
groups:
  operators: [operator]
rules:
  - id: operate
    allow:
      actors: { group: operators }
      actions: [read, change, maintain]
      branch_scope: any
"#;

/// Two people before the optimize, the same two after it and after the
/// write that follows it: the run changes no answer, and a write after
/// it lands on the republished `main`.
const CASE: &str = r#"# issue: none
# notes: The served optimize step: the recorded operation submitted and waited for between two reads and a write.

--- runner
timeout_ms: 60000
environments:
  - target: omnigraph-server
    storage: local-filesystem

--- schema
node Person {
  name: String @key
}

--- seed
{"type":"Person","data":{"name":"Ada"}}
{"type":"Person","data":{"name":"Grace"}}

--- query
query people() {
    match { $p: Person }
    return { $p.name }
}
--- expect unordered
{"p.name":"Ada"}
{"p.name":"Grace"}
--- expect shape
p.name: String

--- optimize

--- query
query people() {
    match { $p: Person }
    return { $p.name }
}
--- expect unordered
{"p.name":"Ada"}
{"p.name":"Grace"}
--- expect shape
p.name: String

--- mutate
query add() { insert Person { name: "Edsger" } }
--- expect affected: nodes=1 edges=0

--- query
query people() {
    match { $p: Person }
    return { $p.name }
}
--- expect unordered
{"p.name":"Ada"}
{"p.name":"Grace"}
{"p.name":"Edsger"}
--- expect shape
p.name: String
"#;

struct ContainedChild(Child);

impl Drop for ContainedChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn applied_cluster() -> tempfile::TempDir {
    let temp = tempfile::tempdir().unwrap();
    fs::write(temp.path().join("people.pg"), SCHEMA).unwrap();
    fs::write(temp.path().join("policy.yaml"), POLICY).unwrap();
    fs::write(
        temp.path().join("cluster.yaml"),
        "version: 1\ngraphs:\n  knowledge:\n    schema: ./people.pg\npolicies:\n  access:\n    file: ./policy.yaml\n    applies_to: [knowledge]\n",
    )
    .unwrap();
    temp
}

/// Bootstrap through the production v2 protocol and hand the settled
/// fixture to the server; this test owns every writer of the root.
async fn apply_cluster_fixture(config_dir: &Path) {
    let caller = omnigraph_cluster::DeploymentCaller::storage_owner(None);
    let captured = omnigraph_cluster::capture_deployment(config_dir).unwrap();
    let applied = omnigraph_cluster::apply_deployment(config_dir, None, &caller, |_, _, _| {})
        .await
        .unwrap();
    assert!(
        matches!(applied, omnigraph_cluster::DeploymentLookup::Complete { ref result } if result.converged),
        "{applied:?}"
    );
    let status = omnigraph_cluster::deployment_status(captured.canonical_root(), None, &caller)
        .await
        .unwrap();
    if let Some(lock_id) = status.lock_id {
        omnigraph_cluster::force_unlock_storage_root(captured.canonical_root(), &lock_id)
            .await
            .unwrap();
    }
}

fn spawn_server(root: &Path) -> (ContainedChild, String) {
    let mut child = ContainedChild(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "served_child", "--ignored", "--nocapture"])
            .env(ROOT, root)
            .env("OMNIGRAPH_OPERATION_ROUTES", "true")
            .env(
                "OMNIGRAPH_SERVER_BEARER_TOKENS_JSON",
                r#"{"operator":"op-secret"}"#,
            )
            .env_remove("OMNIGRAPH_SERVER_BEARER_TOKEN")
            .env_remove("OMNIGRAPH_SERVER_BEARER_TOKENS_FILE")
            .env_remove("OMNIGRAPH_SERVER_BEARER_TOKENS_AWS_SECRET")
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    );
    let stdout = child.0.stdout.take().unwrap();
    let (listen_tx, listen_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if let Some(address) = line.strip_prefix(omnigraph_server::LISTEN_ADDR_PREFIX) {
                let _ = listen_tx.send(address.to_string());
            }
        }
    });
    let address = listen_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("the served child starts its listener");
    (child, address)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "instrument: subprocess helper for a_served_optimize_step_submits_the_recorded_operation_and_waits_for_it"]
async fn served_child() {
    let Some(root) = std::env::var_os(ROOT).map(PathBuf::from) else {
        return;
    };
    let mut config = omnigraph_server::load_server_settings(Some(&root), None, true, false)
        .await
        .unwrap();
    config.bind = "127.0.0.1:0".into();
    omnigraph_server::serve(config).await.unwrap();
}

async fn wait_ready(base: &str, child: &mut Child) {
    let http = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(response) = http.get(format!("{base}/readyz")).send().await
            && response.status().is_success()
        {
            return;
        }
        assert!(child.try_wait().unwrap().is_none(), "server exited");
        assert!(Instant::now() < deadline, "server never became ready");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The case green in process is green served: one recorded operation under
/// the operator's token ends `succeeded` and the record on storage names it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_served_optimize_step_submits_the_recorded_operation_and_waits_for_it() {
    let case = omnigraph_gqt_core::parse_case("served_optimize", CASE).unwrap();
    omnigraph_gqt::admit_served(&case).expect("the step has a served door");
    let in_process = {
        let dir = tempfile::tempdir().unwrap();
        omnigraph_gqt::execute_in_process(&case, &dir.path().join("served_optimize.gqt")).await
    };
    assert_eq!(in_process, Ok(()), "the control verdict");

    let temp = applied_cluster();
    apply_cluster_fixture(temp.path()).await;
    let (mut child, address) = spawn_server(temp.path());
    let base = format!("http://{address}");
    wait_ready(&base, &mut child.0).await;
    let target = ServerTarget {
        url: base,
        graph: "knowledge".into(),
        token: Some("op-secret".into()),
    };
    let served = omnigraph_gqt::execute_served(&case, &target).await;
    assert_eq!(served, Ok(()), "the served verdict");
    drop(child);

    let record: serde_json::Value =
        serde_json::from_slice(&fs::read(temp.path().join("__cluster/operations.json")).unwrap())
            .unwrap();
    let terminal = record["terminal"].as_array().expect("one terminal record");
    assert_eq!(terminal.len(), 1, "{record}");
    assert_eq!(terminal[0]["state"], "succeeded", "{record}");
    assert_eq!(terminal[0]["request"]["kind"], "optimize", "{record}");
    assert!(record.get("active").is_none(), "{record}");
}

//! Recorded-operation routes: submit, look up and cancel an optimize run
//! through the serving owner, and the operation record that answers them.
//!
//! A separate binary: the journey re-executes it to run a production server
//! that holds the cluster's admission, which the record requires.

use omnigraph_cluster::test_support::applied_graph_path;
use std::fs;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use omnigraph::seams::{Behavior, Decide, Decision, Hold};
use omnigraph_server::api::{HTTP_API_CONTRACT, HTTP_API_CONTRACT_HEADER};
use omnigraph_server::{AppState, OperationSettings, build_app};
use serde_json::{Value, json};

mod support;
use support::*;

const ROOT: &str = "OMNIGRAPH_OPERATIONS_TEST_ROOT";
/// When set, the served child parks the first optimize run at its
/// authority-capture seam until this file exists.
const HOLD_RELEASE: &str = "OMNIGRAPH_OPERATIONS_TEST_HOLD_RELEASE";
/// When set, the served child parks the first run after it decided its
/// ending and before it takes the record gate, until this file exists, and
/// creates the file's `reached` sibling when it parks.
const HOLD_TERMINAL: &str = "OMNIGRAPH_OPERATIONS_TEST_HOLD_TERMINAL";
const OPERATION_ID: &str = "01JC0000000000000000000001";

const POLICY: &str = r#"
version: 1
groups:
  operators: [operator]
  readers: [reader]
rules:
  - id: maintain
    allow:
      actors: { group: operators }
      actions: [maintain, read]
      branch_scope: any
  - id: read
    allow:
      actors: { group: readers }
      actions: [read]
      branch_scope: any
"#;

fn post(uri: &str, token: &str, body: Value) -> Request<Body> {
    Request::post(uri)
        .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap()
}

async fn single_graph_state(settings: Option<OperationSettings>) -> (tempfile::TempDir, AppState) {
    let temp = init_loaded_graph().await;
    let policy = temp.path().join("policy.yaml");
    fs::write(&policy, POLICY).unwrap();
    let state = AppState::open_with_bearer_tokens_and_policy(
        graph_path(temp.path()).to_string_lossy().to_string(),
        vec![
            ("operator".into(), "op-secret".into()),
            ("reader".into(), "read-secret".into()),
        ],
        Some(&policy),
    )
    .await
    .unwrap();
    let state = match settings {
        Some(settings) => state.with_operation_settings(settings),
        None => state,
    };
    (temp, state)
}

/// Off by default; an actor without `maintain` is refused first; a server
/// without cluster admission has no record to keep, and refuses before the
/// ceiling is checked.
#[tokio::test]
async fn routes_refuse_without_a_grant_an_operator_switch_or_a_cluster() {
    let route = "/graphs/default/operations/optimize";
    let body = json!({ "operation_id": OPERATION_ID });

    let (_dir, state) = single_graph_state(None).await;
    let app = build_app(state);
    let (status, error) = json_response(&app, post(route, "read-secret", body.clone())).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{error}");
    let (status, error) = json_response(&app, post(route, "op-secret", body.clone())).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{error}");
    assert_eq!(error["code"], "service_unavailable", "{error}");

    let enabled = OperationSettings {
        enabled: true,
        ..OperationSettings::default()
    };
    let (_dir, state) = single_graph_state(Some(enabled)).await;
    let app = build_app(state);
    let (status, error) = json_response(
        &app,
        post(route, "op-secret", json!({ "operation_id": "not-a-ulid" })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
    // The ceiling is admission's last check (RFC §3.2): without a cluster the
    // record refuses first; the journey below covers the 400.
    let (status, error) = json_response(&app, post(route, "op-secret", body)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{error}");
    assert!(
        error["error"]
            .as_str()
            .unwrap()
            .contains("requires cluster serving admission"),
        "{error}"
    );
}

struct ContainedChild(Child);

impl Drop for ContainedChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn applied_cluster() -> tempfile::TempDir {
    let temp = tempfile::tempdir().unwrap();
    fs::write(
        temp.path().join("people.pg"),
        "node Person {\n  name: String @key\n}\n",
    )
    .unwrap();
    fs::write(temp.path().join("policy.yaml"), POLICY).unwrap();
    fs::write(
        temp.path().join("cluster.yaml"),
        "version: 1\ngraphs:\n  knowledge:\n    schema: ./people.pg\npolicies:\n  access:\n    file: ./policy.yaml\n    applies_to: [knowledge]\n",
    )
    .unwrap();
    temp
}

fn spawn_server(root: &Path, hold_release: Option<&Path>) -> (ContainedChild, String) {
    spawn_server_holding(root, hold_release, None)
}

fn spawn_server_holding(
    root: &Path,
    hold_release: Option<&Path>,
    hold_terminal: Option<&Path>,
) -> (ContainedChild, String) {
    spawn_server_with_env(root, hold_release, hold_terminal, &[])
}

fn spawn_server_with_env(
    root: &Path,
    hold_release: Option<&Path>,
    hold_terminal: Option<&Path>,
    environment: &[(&str, &str)],
) -> (ContainedChild, String) {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command.envs(environment.iter().copied());
    if let Some(release) = hold_terminal {
        command.env(HOLD_TERMINAL, release);
    }
    if let Some(release) = hold_release {
        command.env(HOLD_RELEASE, release);
    }
    let mut child = ContainedChild(
        command
            .args(["--exact", "served_child", "--ignored", "--nocapture"])
            .env(ROOT, root)
            .env("OMNIGRAPH_OPERATION_ROUTES", "true")
            .env(
                "OMNIGRAPH_SERVER_BEARER_TOKENS_JSON",
                r#"{"operator":"op-secret","reader":"read-secret"}"#,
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
#[ignore = "instrument: subprocess helper for recorded_optimize_keeps_a_record_a_caller_reads_by_id"]
async fn served_child() {
    let Some(root) = std::env::var_os(ROOT).map(PathBuf::from) else {
        return;
    };
    // A parked run: the first optimize stops after its `running` write and
    // before any table work, until the parent creates the release file.
    let _scenario = omnigraph::seams::FailScenario::setup();
    let _hold = std::env::var_os(HOLD_RELEASE).map(|release| {
        let release = PathBuf::from(release);
        let (installed, hold) =
            omnigraph::seams::catalog::OPTIMIZE_POST_AUTHORITY_CAPTURE_PRE_GATES.hold();
        std::thread::spawn(move || {
            while !release.exists() {
                std::thread::sleep(Duration::from_millis(20));
            }
            hold.release();
        });
        installed
    });
    let _terminal_hold = std::env::var_os(HOLD_TERMINAL).map(|release| {
        let release = PathBuf::from(release);
        let behavior = Arc::new(ReachedHold {
            hold: Hold::default(),
            reached: release.with_extension("reached"),
        });
        let installed = omnigraph_server::seams::catalog::RECORDED_OPERATION_BEFORE_TERMINAL_WRITE
            .install(behavior.clone() as Arc<dyn Decide>);
        std::thread::spawn(move || {
            while !release.exists() {
                std::thread::sleep(Duration::from_millis(20));
            }
            behavior.hold.release();
        });
        installed
    });
    let mut config = cluster_settings(&root).await.unwrap();
    config.bind = "127.0.0.1:0".into();
    omnigraph_server::serve(config).await.unwrap();
}

/// Parks the first crossing until released, marking it reached first.
struct ReachedHold {
    hold: Hold,
    reached: PathBuf,
}

impl Behavior for ReachedHold {
    fn uninstalling(&self) {
        self.hold.release();
    }
}

impl Decide for ReachedHold {
    fn decide(&self, name: &'static str) -> Decision {
        if !self.hold.reached() {
            fs::write(&self.reached, b"").unwrap();
        }
        self.hold.decide(name)
    }
}

struct Client {
    http: reqwest::Client,
    base: String,
}

impl Client {
    async fn send(&self, request: reqwest::RequestBuilder) -> (u16, Value) {
        let response = request
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        (status, response.json().await.unwrap_or(Value::Null))
    }

    async fn submit(&self, token: &str, body: Value) -> (u16, Value) {
        self.send(
            self.http
                .post(format!(
                    "{}/graphs/knowledge/operations/optimize",
                    self.base
                ))
                .bearer_auth(token)
                .json(&body),
        )
        .await
    }

    async fn lookup(&self, id: &str) -> (u16, Value) {
        self.send(
            self.http
                .get(format!("{}/graphs/knowledge/operations/{id}", self.base))
                .bearer_auth("op-secret"),
        )
        .await
    }

    async fn cancel(&self, id: &str) -> (u16, Value) {
        self.send(
            self.http
                .post(format!(
                    "{}/graphs/knowledge/operations/{id}/cancel",
                    self.base
                ))
                .bearer_auth("op-secret"),
        )
        .await
    }

    async fn wait_ready(&self, child: &mut Child) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Ok(response) = self.http.get(format!("{}/readyz", self.base)).send().await
                && response.status().is_success()
            {
                return;
            }
            assert!(child.try_wait().unwrap().is_none(), "server exited");
            assert!(Instant::now() < deadline, "server never became ready");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

async fn seed_optimize_fragments(root: &Path) {
    // Three loads leave three small fragments for the run to compact.
    let db = session(
        omnigraph::db::Omnigraph::open(applied_graph_path(root, "knowledge").to_str().unwrap())
            .await
            .unwrap(),
    );
    for name in ["Ada", "Grace", "Edsger"] {
        db.load_jsonl(
            &json!({"type": "Person", "data": {"name": name}}).to_string(),
            omnigraph::loader::LoadMode::Merge,
        )
        .await
        .unwrap();
    }
}

/// The journey: a served run is accepted, runs under its owner and ends
/// `succeeded` with its commit; the same request answers the same record,
/// another request under the id is refused, an unknown id is `unknown`, and
/// the record on storage names the cluster's ledger.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recorded_optimize_keeps_a_record_a_caller_reads_by_id() {
    let temp = applied_cluster();
    apply_cluster_fixture(temp.path()).await;
    seed_optimize_fragments(temp.path()).await;
    let (mut child, address) = spawn_server(temp.path(), None);
    let client = Client {
        http: reqwest::Client::new(),
        base: format!("http://{address}"),
    };
    client.wait_ready(&mut child.0).await;

    let body = json!({ "operation_id": OPERATION_ID, "max_gate_hold_ms": 30_000 });
    let (status, refused) = client.submit("read-secret", body.clone()).await;
    assert_eq!(status, 403, "{refused}");
    let (status, refused) = client
        .submit(
            "op-secret",
            json!({ "operation_id": OPERATION_ID, "max_gate_hold_ms": 3_600_000 }),
        )
        .await;
    assert_eq!(status, 400, "a gate hold over the ceiling: {refused}");
    assert_eq!(refused["code"], "bad_request", "{refused}");

    let (status, accepted) = client.submit("op-secret", body.clone()).await;
    assert!(matches!(status, 200 | 202), "{status}: {accepted}");
    assert_eq!(accepted["lookup"], "found", "{accepted}");

    let deadline = Instant::now() + Duration::from_secs(60);
    let terminal = loop {
        let (status, found) = client.lookup(OPERATION_ID).await;
        assert_eq!(status, 200, "{found}");
        let state = found["operation"]["state"].as_str().unwrap().to_string();
        if matches!(
            state.as_str(),
            "succeeded" | "failed" | "cancelled" | "interrupted" | "unsettled"
        ) {
            break found;
        }
        assert!(Instant::now() < deadline, "the run never finished: {found}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let operation = &terminal["operation"];
    assert_eq!(operation["state"], "succeeded", "{terminal}");
    assert_eq!(terminal["in_progress"], false, "{terminal}");
    assert!(operation["published_commit"].is_string(), "{terminal}");
    // RFC §2.2: the terminal record keeps the intent nonce the `publishing`
    // write stored, and the published commit answers it.
    let nonce = operation["nonce"]
        .as_str()
        .expect("terminal record keeps the nonce");
    assert!(
        operation["published_commit"]
            .as_str()
            .unwrap()
            .ends_with(&format!(".{nonce}")),
        "{terminal}"
    );
    assert!(
        operation["outcome"]["datasets"]
            .as_array()
            .unwrap()
            .iter()
            .any(|table| table["type_key"] == "node:Person" && table["outcome"] == "optimized"),
        "{terminal}"
    );
    assert_eq!(operation["principal"], "operator", "{terminal}");

    let (status, repeated) = client.submit("op-secret", body.clone()).await;
    assert_eq!(status, 200, "{repeated}");
    assert_eq!(
        repeated["operation"], *operation,
        "a repeat answers the record"
    );
    let (status, refused) = client
        .submit(
            "op-secret",
            json!({ "operation_id": OPERATION_ID, "datasets": ["node:Person"] }),
        )
        .await;
    assert_eq!(status, 409, "{refused}");
    assert!(
        refused["error"]
            .as_str()
            .unwrap()
            .starts_with("[operation_request_mismatch]"),
        "{refused}"
    );

    let (status, unknown) = client.lookup("01JC0000000000000000000009").await;
    assert_eq!(status, 200, "{unknown}");
    assert_eq!(unknown["lookup"], "unknown", "{unknown}");
    let (status, unchanged) = client.cancel(OPERATION_ID).await;
    assert_eq!(status, 200, "{unchanged}");
    assert_eq!(unchanged["operation"], *operation);

    let record: Value =
        serde_json::from_slice(&fs::read(temp.path().join("__cluster/operations.json")).unwrap())
            .unwrap();
    let ledger: Value =
        serde_json::from_slice(&fs::read(temp.path().join("__cluster/state.json")).unwrap())
            .unwrap();
    assert_eq!(record["ledger_id"], ledger["ledger_id"]);
    assert_eq!(record["terminal"][0]["operation_id"], OPERATION_ID);
    assert!(record.get("active").is_none(), "{record}");
    drop(child);
}

async fn readyz(client: &Client) -> Value {
    client
        .http
        .get(format!("{}/readyz", client.base))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}

async fn wait_for_state(client: &Client, id: &str, states: &[&str]) -> Value {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let (_, found) = client.lookup(id).await;
        if let Some(state) = found["operation"]["state"].as_str()
            && states.contains(&state)
        {
            return found;
        }
        assert!(
            Instant::now() < deadline,
            "{id} never reached {states:?}: {found}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A recorded optimize is batch work: while it runs it holds compute weight in
/// the batch class (clamped to the class capacity, so under a budget of two it
/// holds one unit), and the weight is released when it ends. Parked after its
/// `running` write so the hold is observable on `/readyz`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recorded_optimize_holds_batch_weight_while_it_runs_and_releases_it() {
    let temp = applied_cluster();
    apply_cluster_fixture(temp.path()).await;
    seed_optimize_fragments(temp.path()).await;
    let release = temp.path().join("release-the-run");
    let (mut child, address) = spawn_server_with_env(
        temp.path(),
        Some(&release),
        None,
        &[("OMNIGRAPH_CPU_CLAIM_CORES", "2")],
    );
    let client = Client {
        http: reqwest::Client::new(),
        base: format!("http://{address}"),
    };
    client.wait_ready(&mut child.0).await;
    let ready = readyz(&client).await;
    assert_eq!(
        ready["resources"]["cpu_claim_cores"]["capacity"], 2,
        "{ready}"
    );
    assert_eq!(
        ready["resources"]["batch_cpu_claim_cores"]["capacity"], 1,
        "{ready}"
    );
    assert_eq!(ready["resources"]["cpu_claim_cores"]["held"], 0, "{ready}");

    let (status, accepted) = client
        .submit("op-secret", json!({ "operation_id": OPERATION_ID }))
        .await;
    assert!(matches!(status, 200 | 202), "{status}: {accepted}");
    wait_for_state(&client, OPERATION_ID, &["running"]).await;
    let ready = readyz(&client).await;
    assert_eq!(
        (
            &ready["resources"]["batch_cpu_claim_cores"]["held"],
            &ready["resources"]["cpu_claim_cores"]["held"],
        ),
        (&json!(1), &json!(1)),
        "the running optimize holds its batch weight: {ready}"
    );

    fs::write(&release, "go").unwrap();
    let terminal =
        wait_for_state(&client, OPERATION_ID, &["succeeded", "failed", "cancelled"]).await;
    assert_eq!(terminal["operation"]["state"], "succeeded", "{terminal}");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let ready = readyz(&client).await;
        if ready["resources"]["cpu_claim_cores"]["held"] == 0
            && ready["resources"]["batch_cpu_claim_cores"]["held"] == 0
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the weight was never released: {ready}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    drop(child);
}

/// A budget of one derives a batch capacity of zero, so an optimize is refused
/// its weight: the record ends `failed` with the stable code and the "did not
/// start" message, nothing ran, the active slot is free again, and the same
/// request under a new operation id is accepted (and is refused the same way).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recorded_optimize_refused_its_weight_ends_failed_and_a_new_id_is_accepted() {
    let temp = applied_cluster();
    apply_cluster_fixture(temp.path()).await;
    seed_optimize_fragments(temp.path()).await;
    let (mut child, address) = spawn_server_with_env(
        temp.path(),
        None,
        None,
        &[("OMNIGRAPH_CPU_CLAIM_CORES", "1")],
    );
    let client = Client {
        http: reqwest::Client::new(),
        base: format!("http://{address}"),
    };
    client.wait_ready(&mut child.0).await;
    let ready = readyz(&client).await;
    assert_eq!(
        ready["resources"]["batch_cpu_claim_cores"]["capacity"], 0,
        "{ready}"
    );

    for id in [OPERATION_ID, "01JC0000000000000000000002"] {
        let (status, accepted) = client
            .submit("op-secret", json!({ "operation_id": id }))
            .await;
        assert!(
            matches!(status, 200 | 202),
            "the active slot is free for {id}: {status} {accepted}"
        );
        let terminal = wait_for_state(&client, id, &["succeeded", "failed", "cancelled"]).await;
        let operation = &terminal["operation"];
        assert_eq!(operation["state"], "failed", "{terminal}");
        let reason = operation["reason"].as_str().unwrap();
        assert!(
            reason.starts_with("[batch_cpu_disabled] ")
                && reason.contains("`batch_cpu_claim_cores`")
                && reason.ends_with("the operation did not start"),
            "{terminal}"
        );
        assert!(operation["published_commit"].is_null(), "{terminal}");
    }
    let ready = readyz(&client).await;
    assert_eq!(
        (
            &ready["resources"]["cpu_claim_cores"]["held"],
            &ready["resources"]["batch_cpu_claim_cores"]["waiting"],
        ),
        (&json!(0), &json!(0))
    );
    drop(child);
}

/// With the run parked after its `running` write: a repeat of the same request
/// answers the running record (202, in progress) instead of 429, and another
/// id is refused 429 naming the active one. Then the record is made unreadable
/// while the run finishes, so its final write fails; the known ending is kept
/// and applied by the next lookup once the record reads again, so the run is
/// `succeeded`, never `interrupted`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_known_ending_survives_a_failed_final_write_and_a_repeat_answers_the_running_record() {
    recorded_ending_fixture(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_displaced_optimize_retires_before_its_terminal_record_write_issue_1528() {
    recorded_ending_fixture(true).await;
}

async fn recorded_ending_fixture(displace: bool) {
    let temp = applied_cluster();
    if displace {
        fs::write(
            temp.path().join("policy.yaml"),
            POLICY.replace("[maintain, read]", "[maintain, read, change]"),
        )
        .unwrap();
    }
    apply_cluster_fixture(temp.path()).await;
    if displace {
        seed_optimize_fragments(temp.path()).await;
    }
    let release = temp.path().join("release-the-run");
    let (mut child, address) = spawn_server(temp.path(), Some(&release));
    let client = Client {
        http: reqwest::Client::new(),
        base: format!("http://{address}"),
    };
    client.wait_ready(&mut child.0).await;
    let record_path = temp.path().join("__cluster/operations.json");

    let body = json!({ "operation_id": OPERATION_ID });
    let (status, accepted) = client.submit("op-secret", body.clone()).await;
    assert_eq!(status, 202, "{accepted}");
    // The run reaches the seam after its `running` write.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (_, found) = client.lookup(OPERATION_ID).await;
        if found["operation"]["state"] == "running" {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the run never reached running: {found}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let (status, repeated) = client.submit("op-secret", body.clone()).await;
    assert_eq!(
        status, 202,
        "a repeat answers the running record: {repeated}"
    );
    assert_eq!(repeated["operation"]["state"], "running", "{repeated}");
    assert_eq!(repeated["in_progress"], true, "{repeated}");
    let (status, refused) = client
        .submit(
            "op-secret",
            json!({ "operation_id": "01JC0000000000000000000002" }),
        )
        .await;
    assert_eq!(status, 429, "{refused}");
    assert!(
        refused["error"]
            .as_str()
            .unwrap()
            .contains(&format!("operation {OPERATION_ID} is active")),
        "the refusal names the active id: {refused}"
    );

    if displace {
        // Change the graph fence only. Leaving the control stamps untouched
        // makes an old process's terminal write visible if it attempts one.
        let ledger: Value =
            serde_json::from_slice(&fs::read(temp.path().join("__cluster/state.json")).unwrap())
                .unwrap();
        let generation = ledger["admission_stamp"]["generation"].as_u64().unwrap();
        let successor = omnigraph::db::Omnigraph::open(
            applied_graph_path(temp.path(), "knowledge")
                .to_str()
                .unwrap(),
        )
        .await
        .unwrap()
        .with_writer_admission(generation + 1);
        successor.claim_branch_writer("main").await.unwrap();
        fs::write(&release, b"").unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        let exit = loop {
            if let Some(exit) = child.0.try_wait().unwrap() {
                break exit;
            }
            assert!(
                Instant::now() < deadline,
                "the displaced server kept serving"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert!(!exit.success(), "displacement requires containment");
        let record: omnigraph_cluster::OperationRecord =
            serde_json::from_slice(&fs::read(&record_path).unwrap()).unwrap();
        assert!(
            record.unresolved.is_empty(),
            "the displaced process rewrote the operation as unresolved: {:?}",
            record.unresolved
        );
        let op = record
            .active
            .values()
            .find(|op| op.operation_id == OPERATION_ID)
            .expect("the current owner settles this active operation");
        assert_eq!(
            op.state,
            omnigraph_cluster::OperationState::Publishing,
            "{op:?}"
        );
        let nonce = op
            .nonce
            .as_deref()
            .expect("the publishing record stores its nonce");

        // The subprocess and its local I/O are gone. The operator transfers
        // its retained lock by exact ID before a real successor starts.
        let old_lock = ledger["admission_stamp"]["lock_id"].as_str().unwrap();
        let root = format!("file://{}", temp.path().display());
        omnigraph_cluster::force_unlock_storage_root(&root, old_lock)
            .await
            .unwrap();
        drop(successor);
        let (mut next_child, address) = spawn_server(temp.path(), None);
        let next = Client {
            http: reqwest::Client::new(),
            base: format!("http://{address}"),
        };
        next.wait_ready(&mut next_child.0).await;
        let (status, found) = next.lookup(OPERATION_ID).await;
        assert_eq!(status, 200, "{found}");
        assert_eq!(found["operation"]["state"], "publishing", "{found}");
        assert_eq!(found["operation"]["nonce"], nonce, "{found}");
        assert_eq!(found["in_progress"], false, "{found}");

        // A cancel on the successor is kept on the record, though no run in
        // this process holds the publication, and the settlement keeps it.
        let (status, requested) = next.cancel(OPERATION_ID).await;
        assert_eq!(status, 202, "{requested}");
        assert!(holds_the_request(&requested["operation"]), "{requested}");
        let request = requested["operation"]["cancellation_request"].clone();

        // A fresh accepted main commit settles whether the saved nonce landed.
        let (status, changed) = next
            .send(
                next.http
                    .post(format!("{}/graphs/knowledge/mutate", next.base))
                    .bearer_auth("op-secret")
                    .json(
                        &json!({"query": "query add() { insert Person { name: \"Successor\" } }"}),
                    ),
            )
            .await;
        assert_eq!(status, 200, "{changed}");
        let (status, found) = next.lookup(OPERATION_ID).await;
        assert_eq!(status, 200, "{found}");
        assert_eq!(found["operation"]["operation_id"], OPERATION_ID, "{found}");
        assert_eq!(found["operation"]["state"], "failed", "{found}");
        assert_eq!(found["operation"]["reason"], "not_committed", "{found}");
        assert_eq!(
            found["operation"]["cancellation_request"], request,
            "{found}"
        );
        assert_eq!(found["in_progress"], false, "{found}");
        return;
    }

    // The final write meets an unreadable record, so it cannot land.
    let intact = fs::read(&record_path).unwrap();
    fs::write(&record_path, b"not a record").unwrap();
    fs::write(&release, b"").unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;
    fs::write(&record_path, &intact).unwrap();

    let (status, found) = client.lookup(OPERATION_ID).await;
    assert_eq!(status, 200, "{found}");
    assert_eq!(
        found["operation"]["state"], "succeeded",
        "the kept ending is applied once the record reads again: {found}"
    );
    assert!(
        found["operation"]["outcome"]["datasets"]
            .as_array()
            .is_some_and(|tables| tables
                .iter()
                .any(|table| table["type_key"] == "node:Person")),
        "the ending carries its table outcomes: {found}"
    );
    assert_eq!(found["in_progress"], false, "{found}");
    drop(child);
}

/// An unreadable or foreign record blocks recorded operations while a healthy
/// graph remains queryable. Starting the serving owner must preserve the bytes
/// that explain the refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn damaged_operation_record_at_boot_preserves_graph_reads_issue_1589() {
    for (bytes, expected_error) in [
        (b"{invalid".as_slice(), "operation_record_invalid"),
        (
            br#"{"version":1,"ledger_id":"01JC0000000000000000000003"}"#.as_slice(),
            "operation_record_foreign",
        ),
    ] {
        let temp = applied_cluster();
        apply_cluster_fixture(temp.path()).await;
        let record = temp.path().join(omnigraph_cluster::CLUSTER_OPERATIONS_FILE);
        fs::write(&record, bytes).unwrap();
        let (mut child, address) = spawn_server(temp.path(), None);
        let client = Client {
            http: reqwest::Client::new(),
            base: format!("http://{address}"),
        };
        client.wait_ready(&mut child.0).await;

        let (status, answer) = client
            .send(
                client.http.post(format!("{}/graphs/knowledge/query", client.base))
                    .bearer_auth("read-secret")
                    .json(&json!({"query": "query people() { match { $p: Person } return { $p.name } }"})),
            )
            .await;
        assert_eq!(status, 200, "{answer}");
        assert_eq!(answer["row_count"], 0, "{answer}");
        let (status, refused) = client
            .submit("op-secret", json!({"operation_id": OPERATION_ID}))
            .await;
        assert_eq!(status, 409, "{refused}");
        assert!(
            refused["error"].as_str().unwrap().contains(expected_error),
            "{refused}"
        );
        assert_eq!(fs::read(&record).unwrap(), bytes);
    }
}

/// How a test breaks the reads of one control object.
#[cfg(unix)]
#[derive(Clone, Copy, Debug)]
enum ReadFault {
    /// A symbolic link to itself: every open fails with ELOOP, an I/O error
    /// with no typed kind, so the storage crate classifies it `Unknown`.
    SelfLink,
    /// Bytes that are not UTF-8: every read fails the same way (`Permanent`).
    NotText,
}

/// Break the reads of one control object. Returns the restore.
#[cfg(unix)]
fn break_reads(path: &Path, fault: ReadFault) -> impl FnOnce() + use<> {
    let aside = path.with_extension("json.intact");
    let existed = path.exists();
    if existed {
        fs::rename(path, &aside).unwrap();
    }
    match fault {
        ReadFault::SelfLink => std::os::unix::fs::symlink(path.file_name().unwrap(), path).unwrap(),
        ReadFault::NotText => fs::write(path, [0xff, 0xfe, 0xfd]).unwrap(),
    }
    let path = path.to_path_buf();
    move || {
        fs::remove_file(&path).unwrap();
        if existed {
            fs::rename(&aside, &path).unwrap();
        }
    }
}

/// A failed storage read of the cluster state file or of the operation record
/// comes before any record write, so submit, lookup and cancel answer it with
/// `effects: none`, never the 409 a request change needs. The storage crate's
/// class of the failure decides the rest: a failure with no typed evidence
/// (here ELOOP) may pass, so it is 503 `action: retry`; bytes that are not
/// text fail every read the same way, so they are 500, which does not tell
/// the caller to send the same request again. The same submission is accepted
/// once the store reads again.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_control_read_answers_by_its_storage_class_issue_1356() {
    let temp = applied_cluster();
    apply_cluster_fixture(temp.path()).await;
    let (mut child, address) = spawn_server(temp.path(), None);
    let client = Client {
        http: reqwest::Client::new(),
        base: format!("http://{address}"),
    };
    client.wait_ready(&mut child.0).await;
    let body = json!({ "operation_id": OPERATION_ID });

    for (fault, status, code, action) in [
        (ReadFault::SelfLink, 503, "service_unavailable", "retry"),
        (ReadFault::NotText, 500, "internal", "refresh"),
    ] {
        for object in ["__cluster/state.json", "__cluster/operations.json"] {
            let restore = break_reads(&temp.path().join(object), fault);
            for (route, (answered, refused)) in [
                ("submit", client.submit("op-secret", body.clone()).await),
                (
                    "submit again",
                    client.submit("op-secret", body.clone()).await,
                ),
                ("lookup", client.lookup(OPERATION_ID).await),
                ("cancel", client.cancel(OPERATION_ID).await),
            ] {
                let case = format!("{route} with {object} {fault:?}: {refused}");
                assert_eq!(answered, status, "{case}");
                assert_eq!(refused["code"], code, "{case}");
                assert_eq!(refused["disposition"]["effects"], "none", "{case}");
                assert_eq!(refused["disposition"]["action"], action, "{case}");
            }
            restore();
        }
    }

    let (status, unknown) = client.lookup(OPERATION_ID).await;
    assert_eq!(status, 200, "{unknown}");
    assert_eq!(
        unknown["lookup"], "unknown",
        "nothing was accepted: {unknown}"
    );
    let (status, accepted) = client.submit("op-secret", body).await;
    assert!(matches!(status, 200 | 202), "{status}: {accepted}");
    assert_eq!(accepted["lookup"], "found", "{accepted}");
    drop(child);
}

/// Wait until the run's record has ended and the run is no longer in
/// progress; return the record.
async fn wait_terminal(client: &Client, id: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let (status, found) = client.lookup(id).await;
        assert_eq!(status, 200, "{found}");
        if found["in_progress"] == false
            && matches!(
                found["operation"]["state"].as_str(),
                Some("succeeded" | "failed" | "cancelled" | "interrupted" | "unsettled")
            )
        {
            return found["operation"].clone();
        }
        assert!(Instant::now() < deadline, "the run never finished: {found}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Whether a record holds the operator's cancellation request.
fn holds_the_request(operation: &Value) -> bool {
    operation["cancellation_request"]["by"] == "operator"
        && operation["cancellation_request"]["at"].is_string()
}

/// A cancel answered 202 is never lost: the request is on the record the 202
/// answers and on the operation's ending, whichever way it ends. The 202 and
/// the ending are decided under one hold of the record gate, so no ordering
/// of a cancel and the end of a run leaves an accepted cancel without a
/// trace. A run on a graph with nothing to compact takes a few milliseconds,
/// so the trials sweep the cancel across it in quarter-millisecond steps; on
/// the defect most 202 answers were lost. A stress test only: how many
/// cancels land before the end depends on the host, so it asserts nothing
/// about that count. The record's own transitions are pinned by
/// `a_cancellation_request_survives_every_way_an_operation_ends_issue_1554`
/// in `omnigraph-cluster`.
// contract: E4
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancel_answered_202_reaches_the_terminal_record_issue_1554() {
    const TRIALS: u32 = 90;
    let temp = applied_cluster();
    apply_cluster_fixture(temp.path()).await;
    let (mut child, address) = spawn_server(temp.path(), None);
    let client = Client {
        http: reqwest::Client::new(),
        base: format!("http://{address}"),
    };
    client.wait_ready(&mut child.0).await;

    let mut answered_202 = 0;
    let mut lost = Vec::new();
    for trial in 0..TRIALS {
        // Each id has its own time, so an evicted one never expires the next.
        let id = format!("01JC000{trial:03}0000000000001554");
        let (status, accepted) = client
            .submit("op-secret", json!({ "operation_id": id }))
            .await;
        assert!(matches!(status, 200 | 202), "{status}: {accepted}");
        tokio::time::sleep(Duration::from_micros(u64::from(trial % 30) * 250)).await;
        let (cancel_status, cancelled) = client.cancel(&id).await;
        let terminal = wait_terminal(&client, &id).await;
        match cancel_status {
            202 => {
                answered_202 += 1;
                assert!(holds_the_request(&cancelled["operation"]), "{cancelled}");
                if !holds_the_request(&terminal) {
                    lost.push(terminal);
                }
            }
            // Too late for the route: it answered the ended record, unchanged.
            200 => {
                assert_eq!(cancelled["operation"], terminal, "{cancelled}");
                assert!(terminal.get("cancellation_request").is_none(), "{terminal}");
            }
            _ => panic!("{cancel_status}: {cancelled}"),
        }
    }
    assert!(
        lost.is_empty(),
        "{} of {answered_202} cancels answered 202 are missing from the ending: {lost:#?}",
        lost.len()
    );
    drop(child);
}

/// With the run parked after its `running` write, a cancel is answered 202
/// with the request on the record at once, a second cancel keeps the first
/// request, and the run the request reached ends `cancelled` still holding it.
// contract: E4
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancel_is_on_the_record_before_the_run_ends_issue_1554() {
    let temp = applied_cluster();
    apply_cluster_fixture(temp.path()).await;
    let release = temp.path().join("release-the-run");
    let (mut child, address) = spawn_server(temp.path(), Some(&release));
    let client = Client {
        http: reqwest::Client::new(),
        base: format!("http://{address}"),
    };
    client.wait_ready(&mut child.0).await;

    let (status, accepted) = client
        .submit("op-secret", json!({ "operation_id": OPERATION_ID }))
        .await;
    assert_eq!(status, 202, "{accepted}");
    let (status, answered) = client.cancel(OPERATION_ID).await;
    assert_eq!(status, 202, "{answered}");
    assert_eq!(answered["in_progress"], true, "{answered}");
    assert!(holds_the_request(&answered["operation"]), "{answered}");
    let first = answered["operation"]["cancellation_request"].clone();

    let (_, found) = client.lookup(OPERATION_ID).await;
    assert_eq!(found["operation"]["cancellation_request"], first, "{found}");
    let (status, again) = client.cancel(OPERATION_ID).await;
    assert_eq!(status, 202, "{again}");
    assert_eq!(again["operation"]["cancellation_request"], first, "{again}");

    fs::write(&release, b"").unwrap();
    let terminal = wait_terminal(&client, OPERATION_ID).await;
    assert_eq!(terminal["state"], "cancelled", "{terminal}");
    assert_eq!(terminal["cancellation_request"], first, "{terminal}");
    drop(child);
}

/// A cancel answered 202 after the run decided its ending, and before the run
/// takes the record gate for its terminal write, is on the successful
/// terminal record in full: the 202 and the ending are one transition.
// contract: E4
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancel_between_a_decided_ending_and_its_write_is_kept_issue_1554() {
    let temp = applied_cluster();
    apply_cluster_fixture(temp.path()).await;
    let release = temp.path().join("release-the-terminal-write");
    let (mut child, address) = spawn_server_holding(temp.path(), None, Some(&release));
    let client = Client {
        http: reqwest::Client::new(),
        base: format!("http://{address}"),
    };
    client.wait_ready(&mut child.0).await;

    let (status, accepted) = client
        .submit("op-secret", json!({ "operation_id": OPERATION_ID }))
        .await;
    assert_eq!(status, 202, "{accepted}");
    let reached = release.with_extension("reached");
    let deadline = Instant::now() + Duration::from_secs(30);
    while !reached.exists() {
        assert!(
            Instant::now() < deadline,
            "the run never decided its ending"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let (status, answered) = client.cancel(OPERATION_ID).await;
    assert_eq!(status, 202, "{answered}");
    assert!(holds_the_request(&answered["operation"]), "{answered}");
    let request = answered["operation"]["cancellation_request"].clone();

    fs::write(&release, b"").unwrap();
    let terminal = wait_terminal(&client, OPERATION_ID).await;
    assert_eq!(terminal["state"], "succeeded", "{terminal}");
    assert_eq!(terminal["cancellation_request"], request, "{terminal}");
    drop(child);
}

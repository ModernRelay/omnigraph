#![allow(dead_code)]

use omnigraph_cluster::test_support::applied_graph_path;
use std::fs;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command as StdCommand, Output, Stdio};
use std::sync::mpsc;
use std::thread::sleep;
use std::time::Duration;

use assert_cmd::Command;
use reqwest::blocking::Client;
use serde_json::Value;
use tempfile::{NamedTempFile, TempDir, tempdir};

/// Hermetic default: point OMNIGRAPH_HOME at a path that exists on no
/// machine, so spawned binaries never read the developer's real
/// ~/.omnigraph/ (an absent operator config is an empty layer). Tests
/// exercising the operator layer override the var explicitly. The home must
/// be absolute, so Windows names a drive.
#[cfg(not(windows))]
pub const HERMETIC_OPERATOR_HOME: &str = "/nonexistent/omnigraph-test-home";
#[cfg(windows)]
pub const HERMETIC_OPERATOR_HOME: &str = r"C:\nonexistent\omnigraph-test-home";

/// Controlled diagnostics use the same explicit pool in fixture and SUT children.
pub const HTTP_DIAGNOSTIC_LANCE_POOL_BYTES: &str = "104857600";

/// Bootstrap storage owned by this fixture without relying on CLI direct-cloud
/// selectors. The assertions mirror the deployment receipt checked by CLI setup.
pub fn bootstrap_cluster_fixture(config: &Path, root: &str) {
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let caller = omnigraph_cluster::DeploymentCaller::storage_owner(None);
        let applied = omnigraph_cluster::apply_deployment(config, None, &caller, |_, _, _| {})
            .await
            .unwrap();
        let omnigraph_cluster::DeploymentLookup::Complete { result } = applied else {
            panic!("bootstrap did not complete: {applied:?}")
        };
        assert!(result.converged, "{result:?}");
    });
    unlock_storage_fixture(root);
}

/// Change a stopped local cluster's accepted graph contract without updating
/// the deployment ledger. The direct owner must claim main before publishing.
pub fn apply_schema_outside_deployment(root: &Path, graph: &str, schema: &str) {
    use omnigraph::db::Omnigraph;
    use omnigraph::storage::{CapturedStorageBinding, StorageDestination};

    let root = format!("file://{}", root.display());
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let uri = omnigraph_cluster::resolve_graph_storage_uri(&root, graph)
            .await
            .unwrap();
        let binding = CapturedStorageBinding::capture(&uri, &StorageDestination::Local).unwrap();
        let mut command = omnigraph_cluster::DirectGraphAdmissions::default();
        let (owner, _) = command.acquire(&binding, &root).await.unwrap();
        drop(command);
        let db = owner
            .bind_graph(Omnigraph::open(&uri).await.unwrap())
            .await
            .unwrap();
        db.claim_branch_writer("main").await.unwrap();
        db.apply_schema(schema).await.unwrap();
        drop(db);
        owner.release_after_settlement().await.unwrap();
    });
}

/// Only call after the fixture's writer has stopped: completed direct writers
/// other than a converged apply retain admission, and serving restarts need an
/// explicit exact-ID handoff.
pub fn unlock_storage_fixture(root: &str) {
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let caller = omnigraph_cluster::DeploymentCaller::storage_owner(None);
        let status = omnigraph_cluster::deployment_status(root, None, &caller)
            .await
            .unwrap();
        if let Some(lock) = status.lock_id {
            omnigraph_cluster::force_unlock_storage_root(root, &lock)
                .await
                .unwrap();
        }
    });
}

/// Direct HTTP assertions exercise the current graph contract. CLI journeys
/// still use the production client and its independent discovery gate.
pub fn graph_http_client() -> Client {
    Client::builder()
        .add_root_certificate(tls_gateway::certificate())
        .default_headers(reqwest::header::HeaderMap::from_iter([(
            reqwest::header::HeaderName::from_static(omnigraph_api_types::HTTP_API_CONTRACT_HEADER),
            reqwest::header::HeaderValue::from_static(omnigraph_api_types::HTTP_API_CONTRACT),
        )]))
        .build()
        .unwrap()
}

pub fn cli() -> Command {
    let mut command = Command::cargo_bin("omnigraph").unwrap();
    command.env("OMNIGRAPH_HOME", HERMETIC_OPERATOR_HOME);
    command.env_remove("SSL_CERT_FILE");
    command.env_remove("SSL_CERT_DIR");
    command.env_remove("OMNIGRAPH_TOKEN");
    command.env_remove("OMNIGRAPH_BEARER_TOKEN");
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("OMNIGRAPH_TOKEN_") {
            command.env_remove(name);
        }
    }
    command.env_remove("OMNIGRAPH_CONFIG");
    command.env_remove("OMNIGRAPH_CONTROL_TOKEN");
    command.env_remove("OMNIGRAPH_CONTROL_API");
    command
}

/// Explicit executable for controlled diagnostics. Ordinary test discovery
/// remains unchanged; no process-global environment mutation is needed.
pub fn cli_at(binary: &Path) -> Command {
    let mut command = Command::new(binary);
    command.env_clear();
    command.env_remove("SSL_CERT_FILE");
    command.env("LANCE_MEM_POOL_SIZE", HTTP_DIAGNOSTIC_LANCE_POOL_BYTES);
    command.env("OMNIGRAPH_HOME", HERMETIC_OPERATOR_HOME);
    command.env("LANG", "C");
    command.env("LC_ALL", "C");
    command.timeout(Duration::from_secs(60));
    command
}

pub fn cli_process() -> StdCommand {
    let mut command = StdCommand::new(assert_cmd::cargo::cargo_bin("omnigraph"));
    command.env("OMNIGRAPH_HOME", HERMETIC_OPERATOR_HOME);
    command.env_remove("SSL_CERT_FILE");
    command.env_remove("SSL_CERT_DIR");
    command.env_remove("OMNIGRAPH_TOKEN");
    command.env_remove("OMNIGRAPH_BEARER_TOKEN");
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("OMNIGRAPH_TOKEN_") {
            command.env_remove(name);
        }
    }
    command.env_remove("OMNIGRAPH_CONFIG");
    command.env_remove("OMNIGRAPH_CONTROL_TOKEN");
    command.env_remove("OMNIGRAPH_CONTROL_API");
    command
}

pub mod managed_http;
pub mod tls_gateway;
#[cfg(unix)]
pub mod unix_gateway;

/// Operator home for a managed fixture; folder contents never select a target.
pub fn managed_home(config: &Path) -> PathBuf {
    config.join("operator-home")
}

pub fn write_managed_target(config: &Path, origin: &str) {
    let home = managed_home(config);
    fs::create_dir_all(&home).unwrap();
    fs::write(home.join("config.yaml"), format!(
        "version: 1\nprofiles:\n  managed-account:\n    api: {origin}\n    organization_id: account-one\n    auth:\n      provider: token\n      source: {{env: OMNIGRAPH_CONTROL_TOKEN}}\n    transport:\n      tls:\n        ca: {{mode: replace, file: '{}'}}\ntargets:\n  managed-test:\n    kind: managed\n    profile: managed-account\n    cluster_id: managed-test\n    cluster_incarnation: inc-one\n    transport:\n      tls:\n        ca: {{mode: replace, file: '{}'}}\n", tls_gateway::ca_path().display(), tls_gateway::ca_path().display()
    )).unwrap();
}

pub fn managed_command(config: &Path, origin: &str, target: &str) -> Command {
    let mut command = cli();
    command
        .env("OMNIGRAPH_HOME", managed_home(config))
        .env("OMNIGRAPH_CONTROL_TOKEN", "og_fixture_control")
        .env("OMNIGRAPH_CONTROL_API", origin)
        .env("OMNIGRAPH_TOKEN", "data-token-must-not-be-used")
        .current_dir(config)
        .args([
            if target == "managed-account" {
                "--profile"
            } else {
                "--target"
            },
            target,
        ])
        .timeout(Duration::from_secs(15));
    command
}

pub fn write_managed_data_target(config: &Path, origin: &str, endpoint: &str) {
    use std::io::Write;
    write_managed_target(config, origin);
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(managed_home(config).join("config.yaml"))
        .unwrap();
    writeln!(
        file,
        "    endpoint: {endpoint}\n    default_graph: knowledge"
    )
    .unwrap();
}

pub fn managed_cli(config: &Path, origin: &str) -> Command {
    let mut command = managed_command(config, origin, "managed-test");
    command.arg("cluster");
    command
}

pub fn managed_account_cli(config: &Path, origin: &str) -> Command {
    let mut command = managed_command(config, origin, "managed-account");
    command.arg("cluster");
    command
}

fn server_process() -> StdCommand {
    if let Some(path) = std::env::var_os("CARGO_BIN_EXE_omnigraph-server") {
        StdCommand::new(path)
    } else if let Some(path) = built_server_binary() {
        StdCommand::new(path)
    } else {
        let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
        let mut cmd = StdCommand::new(cargo);
        cmd.arg("run")
            .arg("--quiet")
            .arg("-p")
            .arg("omnigraph-server")
            .arg("--");
        cmd
    }
}

pub fn built_server_binary() -> Option<PathBuf> {
    let workspace_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let candidate = workspace_root
        .join("target")
        .join("debug")
        .join(format!("omnigraph-server{}", std::env::consts::EXE_SUFFIX));
    candidate.exists().then_some(candidate)
}

pub fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../omnigraph/tests/fixtures")
        .join(name)
}

pub fn graph_path(root: &Path) -> PathBuf {
    root.join("demo.omni")
}

pub fn output_success(cmd: &mut Command) -> Output {
    let output = cmd.output().unwrap();
    assert!(
        output.status.success(),
        "command failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

pub fn output_failure(cmd: &mut Command) -> Output {
    let output = cmd.output().unwrap();
    assert!(
        !output.status.success(),
        "command unexpectedly succeeded\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

/// Thread cap for a matrix of independent CLI cases, each owning its fixture.
pub const CASE_WORKERS: usize = 16;

/// Run independent cases on at most `workers` threads. The first failing
/// case's own panic payload reaches the caller, so its message is kept.
pub fn for_each_concurrently<T: Send>(cases: Vec<T>, workers: usize, run: impl Fn(T) + Sync) {
    let queue = std::sync::Mutex::new(cases.into_iter());
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| {
                    loop {
                        let next = queue.lock().unwrap().next();
                        let Some(case) = next else { break };
                        run(case);
                    }
                })
            })
            .collect();
        for worker in workers {
            if let Err(payload) = worker.join() {
                std::panic::resume_unwind(payload);
            }
        }
    });
}

pub fn stdout_string(output: &Output) -> String {
    String::from_utf8(output.stdout.clone()).unwrap()
}

/// The line every failed command ends stderr with, `omnigraph skill` aside.
pub const SKILL_HINT: &str = "hint: `omnigraph skill show` prints the guide to Omnigraph's query language, commands and errors";

/// Machine output may still carry the mandatory resolved-target line on
/// stderr, and a failed command ends it with the skill hint.
pub fn only_target_report(output: &Output) -> bool {
    let stderr = String::from_utf8_lossy(&output.stderr);
    let mut lines = stderr.lines().collect::<Vec<_>>();
    if !output.status.success() && lines.pop() != Some(SKILL_HINT) {
        return false;
    }
    lines
        .iter()
        .all(|line| line.starts_with("target ") || line.starts_with("profile "))
}

pub fn parse_stdout_json(output: &Output) -> Value {
    serde_json::from_slice(&output.stdout).unwrap()
}

pub fn init_graph(graph: &Path) {
    init_graph_from(graph, &fixture("test.pg"));
}

fn init_graph_from(graph: &Path, schema: &Path) {
    output_success(cli().arg("init").arg("--schema").arg(schema).arg(graph));
}

pub fn load_fixture(graph: &Path) {
    let data = fixture("test.jsonl");
    output_success(
        cli()
            .arg("load")
            .arg("--mode")
            .arg("overwrite")
            .arg("--data")
            .arg(&data)
            .arg("--target")
            .arg(graph),
    );
}

pub fn write_jsonl(path: &Path, rows: &str) {
    fs::write(path, rows).unwrap();
}

pub fn write_query_file(path: &Path, source: &str) {
    fs::write(path, source).unwrap();
}

pub fn write_config(path: &Path, source: &str) {
    fs::write(path, source).unwrap();
}

pub fn write_file(path: &Path, source: &str) {
    fs::write(path, source).unwrap();
}

fn yaml_string(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

pub fn local_yaml_config(graph: &Path) -> String {
    format!(
        "\
graphs:
  local:
    uri: {}
cli:
  graph: local
  branch: main
query:
  roots:
    - .
policy: {{}}
",
        yaml_string(&graph.to_string_lossy())
    )
}

pub fn remote_yaml_config(url: &str) -> String {
    format!(
        "\
graphs:
  dev:
    uri: {}
cli:
  graph: dev
  branch: main
query:
  roots:
    - .
policy: {{}}
",
        yaml_string(url)
    )
}

/// The credential owner every [`KeyedServer`] declares under `targets:`, and the variable
/// that binds its token.
pub const KEYED_SERVER_NAME: &str = "test-server";
pub const KEYED_SERVER_TOKEN_ENV: &str = "OMNIGRAPH_TOKEN_TEST_SERVER";

/// Address a shared fixture by its registered name, never an inline URL.
/// Credential tests first install their explicit operator home with `envs`;
/// otherwise this installs the gateway's explicit anonymous profile. It does
/// not invent a token source or repair a caller-supplied configuration.
pub trait FixtureTarget {
    fn fixture_target(&mut self, origin: &str) -> &mut Self;
}

impl FixtureTarget for Command {
    fn fixture_target(&mut self, origin: &str) -> &mut Self {
        let hermetic = self
            .get_envs()
            .find(|(key, _)| *key == "OMNIGRAPH_HOME")
            .and_then(|(_, value)| value)
            .is_none_or(|home| home == HERMETIC_OPERATOR_HOME);
        if hermetic {
            self.env("OMNIGRAPH_HOME", tls_gateway::anonymous_home(origin));
        }
        self.arg(KEYED_SERVER_NAME)
    }
}

impl FixtureTarget for StdCommand {
    fn fixture_target(&mut self, origin: &str) -> &mut Self {
        let hermetic = self
            .get_envs()
            .find(|(key, _)| *key == "OMNIGRAPH_HOME")
            .and_then(|(_, value)| value)
            .is_none_or(|home| home == HERMETIC_OPERATOR_HOME);
        if hermetic {
            self.env("OMNIGRAPH_HOME", tls_gateway::anonymous_home(origin));
        }
        self.arg(KEYED_SERVER_NAME)
    }
}

/// An operator home declaring one server at `url`. The CLI sends a bearer
/// token only to the server it is keyed to, so a served command binds its
/// token through [`KeyedServer::env`].
pub struct KeyedServer {
    home: TempDir,
}

impl KeyedServer {
    pub fn new(url: &str) -> Self {
        let home = tempdir().unwrap();
        fs::write(
            home.path().join("config.yaml"),
            format!(
                "version: 1\ntargets:\n  {KEYED_SERVER_NAME}:\n    kind: server\n    endpoint: {}\n    auth:\n      provider: token\n      source: {{env: {KEYED_SERVER_TOKEN_ENV}}}\n    transport:\n      tls:\n        ca: {{mode: replace, file: '{}'}}\n",
                yaml_string(url), tls_gateway::ca_path().display()
            ),
        )
        .unwrap();
        Self { home }
    }

    pub fn home(&self) -> &Path {
        self.home.path()
    }

    /// `OMNIGRAPH_HOME` at this home, with `token` bound to its server.
    pub fn env(&self, token: &str) -> [(&'static str, std::ffi::OsString); 2] {
        [
            ("OMNIGRAPH_HOME", self.home.path().as_os_str().to_owned()),
            (KEYED_SERVER_TOKEN_ENV, token.into()),
        ]
    }
}

pub struct TestServer {
    _tls: tls_gateway::TlsGateway,
    child: Child,
    pub base_url: String,
    stderr_log: NamedTempFile,
    operator: KeyedServer,
}

impl TestServer {
    pub fn id(&self) -> u32 {
        self.child.id()
    }

    /// The environment that binds `token` to this server for a CLI command
    /// addressing `base_url`.
    pub fn credential(&self, token: &str) -> [(&'static str, std::ffi::OsString); 2] {
        self.operator.env(token)
    }

    pub fn stop(mut self) -> String {
        let _ = self.child.kill();
        self.child.wait().expect("reap test server");
        read_stderr(&self.stderr_log)
    }

    /// Stop on SIGTERM and wait for the exit: the graceful shutdown releases
    /// the cluster's lock, which the kill of [`Self::stop`] never does.
    #[cfg(unix)]
    pub fn stop_cleanly(mut self) -> String {
        let signalled = unsafe { libc::kill(self.child.id() as libc::pid_t, libc::SIGTERM) };
        assert_eq!(signalled, 0, "SIGTERM reaches the test server");
        self.child.wait().expect("reap test server");
        read_stderr(&self.stderr_log)
    }

    /// Everything the server wrote to stderr so far; the diagnostic of a
    /// request that died mid-stream lives here, not in the client's error.
    pub fn stderr(&self) -> String {
        read_stderr(&self.stderr_log)
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn read_stderr(stderr_log: &NamedTempFile) -> String {
    fs::read_to_string(stderr_log.path()).expect("read server stderr log")
}

fn spawn_server_process(mut command: StdCommand) -> TestServer {
    let stderr_log = NamedTempFile::new().unwrap();
    let mut child = command
        .arg("--bind")
        .arg("127.0.0.1:0")
        .stdout(Stdio::piped())
        .stderr(Stdio::from(stderr_log.reopen().unwrap()))
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().expect("server stdout must be piped");
    let (listen_addr_tx, listen_addr_rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let mut stdout = BufReader::new(stdout);
        let mut line = String::new();
        while stdout.read_line(&mut line).unwrap_or(0) != 0 {
            if let Some(address) = line
                .trim_end()
                .strip_prefix(omnigraph_server::LISTEN_ADDR_PREFIX)
            {
                let _ = listen_addr_tx.send(address.to_string());
            }
            line.clear();
        }
    });

    let client = Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let mut base_url = None;
    let mut early_exit = None;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while std::time::Instant::now() < deadline {
        if base_url.is_none()
            && let Ok(address) = listen_addr_rx.try_recv()
        {
            base_url = Some(format!("http://{address}"));
        }
        if let Some(base_url) = &base_url
            && client
                .get(format!("{base_url}/readyz"))
                .send()
                .map(|response| {
                    response.status().is_success()
                        && response
                            .json::<Value>()
                            .map(|body| body["loading_graph_count"] == 0)
                            .unwrap_or(false)
                })
                .unwrap_or(false)
        {
            let tls = tls_gateway::TlsGateway::new(base_url);
            let base_url = tls.origin.clone();
            return TestServer {
                child,
                base_url: base_url.clone(),
                stderr_log,
                operator: KeyedServer::new(&base_url),
                _tls: tls,
            };
        }
        if let Some(status) = child.try_wait().unwrap() {
            early_exit = Some(status);
            break;
        }
        sleep(Duration::from_millis(5));
    }
    // Kill + wait before reading stderr so the final buffered diagnostic is
    // visible for both a stalled process and an early startup failure.
    if early_exit.is_none() {
        let _ = child.kill();
    }
    let _ = child.wait();
    let stderr = read_stderr(&stderr_log);
    match early_exit {
        Some(status) => {
            panic!("server exited before becoming ready ({status}); stderr:\n{stderr}")
        }
        None => panic!(
            "server did not become ready{}; stderr:\n{stderr}",
            base_url
                .as_deref()
                .map(|url| format!(" on {url}"))
                .unwrap_or_else(|| " or report its bound address".to_string())
        ),
    }
}

pub fn spawn_server(graph: &Path) -> TestServer {
    let mut command = server_process();
    command.arg(graph);
    spawn_server_process(command)
}

pub fn spawn_server_with_config(config: &Path) -> TestServer {
    let mut command = server_process();
    command.arg("--config").arg(config);
    spawn_server_process(command)
}

pub fn spawn_server_with_cluster(cluster_dir: &Path) -> TestServer {
    let mut command = server_process();
    command
        .arg("--cluster")
        .arg(cluster_dir)
        .arg("--unauthenticated");
    spawn_server_process(command)
}

/// Cluster boot with `RUST_MIN_STACK` removed from the server's environment,
/// so its runtime threads get the stack the binary itself chooses rather
/// than the test runner's, and with `envs` set.
pub fn spawn_server_with_cluster_default_stack(
    cluster_dir: &Path,
    envs: &[(&str, &str)],
) -> TestServer {
    let mut command = server_process();
    command
        .arg("--cluster")
        .arg(cluster_dir)
        .arg("--unauthenticated")
        .env_remove("RUST_MIN_STACK");
    for (name, value) in envs {
        command.env(name, value);
    }
    spawn_server_process(command)
}

/// Cluster boot on the storage root `root`, read through the applied cluster
/// root `base` (`--base`): `root` holds only what this server writes.
pub fn spawn_server_with_cluster_base(root: &Path, base: &Path) -> TestServer {
    let uri = |path: &Path| format!("file://{}", fs::canonicalize(path).unwrap().display());
    let mut command = server_process();
    command
        .arg("--cluster")
        .arg(uri(root))
        .arg("--base")
        .arg(uri(base))
        .arg("--unauthenticated");
    spawn_server_process(command)
}

/// [`spawn_server_with_cluster_base`] under credentials: no
/// `--unauthenticated`, and `envs` in the server's environment.
pub fn spawn_server_with_cluster_base_env(
    root: &Path,
    base: &Path,
    envs: &[(&str, &str)],
) -> TestServer {
    let uri = |path: &Path| format!("file://{}", fs::canonicalize(path).unwrap().display());
    let mut command = server_process();
    command
        .arg("--cluster")
        .arg(uri(root))
        .arg("--base")
        .arg(uri(base));
    for (name, value) in envs {
        command.env(name, value);
    }
    spawn_server_process(command)
}

/// What the server prints when `args` make it refuse to start. Panics when
/// it starts, or when it has not exited within the deadline.
pub fn server_start_refusal(args: &[&str]) -> String {
    let stderr_log = NamedTempFile::new().unwrap();
    let mut child = server_process()
        .args(args)
        .args(["--bind", "127.0.0.1:0"])
        .stdout(Stdio::piped())
        .stderr(Stdio::from(stderr_log.reopen().unwrap()))
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if std::time::Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!(
                "the server did not refuse {args:?} within the deadline; stderr:\n{}",
                read_stderr(&stderr_log)
            );
        }
        sleep(Duration::from_millis(5));
    };
    let stderr = read_stderr(&stderr_log);
    assert!(
        !status.success(),
        "the server refuses {args:?}; it exited {status} with stderr:\n{stderr}"
    );
    stderr
}

/// Every file under `root` with its bytes, keyed by its path under `root`.
pub fn tree_bytes(root: &Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
    let mut files = std::collections::BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else {
                let relative = path.strip_prefix(root).unwrap().to_path_buf();
                files.insert(relative, fs::read(&path).unwrap());
            }
        }
    }
    files
}

/// Cluster boot with the server process's cwd set explicitly — used to prove
/// rule 0 never touches the cwd omnigraph.yaml search.
pub fn spawn_server_with_cluster_in(cluster_dir: &Path, cwd: &Path) -> TestServer {
    let mut command = server_process();
    command
        .arg("--cluster")
        .arg(cluster_dir)
        .arg("--unauthenticated")
        .current_dir(cwd);
    spawn_server_process(command)
}

pub fn spawn_server_with_cluster_env(cluster_dir: &Path, envs: &[(&str, &str)]) -> TestServer {
    let mut command = server_process();
    command.arg("--cluster").arg(cluster_dir);
    for (name, value) in envs {
        command.env(name, value);
    }
    spawn_server_process(command)
}

/// The same cluster startup owner, with an explicit attested executable and
/// a cleared environment for controlled cross-binary diagnostics.
pub fn spawn_server_with_cluster_binary(cluster_dir: &Path, binary: &Path) -> TestServer {
    spawn_server_with_cluster_binary_env(
        cluster_dir,
        binary,
        &[(
            "OMNIGRAPH_SERVER_BEARER_TOKENS_JSON",
            r#"{"act-parity":"parity-tok"}"#,
        )],
    )
}

pub fn spawn_server_with_cluster_binary_env(
    cluster_dir: &Path,
    binary: &Path,
    envs: &[(&str, &str)],
) -> TestServer {
    let mut command = StdCommand::new(binary);
    command.env_clear();
    command.env("LANCE_MEM_POOL_SIZE", HTTP_DIAGNOSTIC_LANCE_POOL_BYTES);
    command.env("OMNIGRAPH_HOME", HERMETIC_OPERATOR_HOME);
    command.env("LANG", "C");
    command.env("LC_ALL", "C");
    for (name, value) in envs {
        command.env(name, value);
    }
    command.arg("--cluster").arg(cluster_dir);
    spawn_server_process(command)
}

pub fn spawn_server_with_env(graph: &Path, envs: &[(&str, &str)]) -> TestServer {
    let mut command = server_process();
    command.arg(graph);
    for (name, value) in envs {
        command.env(name, value);
    }
    spawn_server_process(command)
}

pub fn spawn_server_with_config_env(config: &Path, envs: &[(&str, &str)]) -> TestServer {
    let mut command = server_process();
    command.arg("--config").arg(config);
    for (name, value) in envs {
        command.env(name, value);
    }
    spawn_server_process(command)
}

pub struct SystemGraph {
    _temp: TempDir,
    graph: PathBuf,
}

impl SystemGraph {
    fn uninitialized() -> Self {
        let temp = tempdir().unwrap();
        let graph = graph_path(temp.path());
        Self { _temp: temp, graph }
    }

    pub fn initialized() -> Self {
        let graph = Self::uninitialized();
        init_graph(graph.path());
        graph
    }

    pub fn with_schema(source: &str) -> Self {
        let graph = Self::uninitialized();
        let schema = graph.write_file("schema.pg", source);
        init_graph_from(graph.path(), &schema);
        graph
    }

    pub fn loaded() -> Self {
        let graph = Self::initialized();
        load_fixture(graph.path());
        graph
    }

    pub fn path(&self) -> &Path {
        &self.graph
    }

    pub fn write_query(&self, name: &str, source: &str) -> PathBuf {
        let path = self.graph.parent().unwrap().join(name);
        write_query_file(&path, source);
        path
    }

    pub fn write_jsonl(&self, name: &str, rows: &str) -> PathBuf {
        let path = self.graph.parent().unwrap().join(name);
        write_jsonl(&path, rows);
        path
    }

    pub fn write_config(&self, name: &str, source: &str) -> PathBuf {
        let path = self.graph.parent().unwrap().join(name);
        write_config(&path, source);
        path
    }

    pub fn write_file(&self, name: &str, source: &str) -> PathBuf {
        let path = self.graph.parent().unwrap().join(name);
        write_file(&path, source);
        path
    }

    pub fn spawn_server(&self) -> TestServer {
        spawn_server(&self.graph)
    }

    pub fn spawn_server_with_config(&self, config: &Path) -> TestServer {
        spawn_server_with_config(config)
    }

    pub fn spawn_server_with_config_env(&self, config: &Path, envs: &[(&str, &str)]) -> TestServer {
        spawn_server_with_config_env(config, envs)
    }
}

/// A converged cluster directory the server can boot from (`--cluster`),
/// serving one graph seeded with the standard fixture. Holds the temp dir
/// alive for the test's lifetime.
pub struct ClusterFixture {
    _temp: TempDir,
    dir: PathBuf,
}

impl ClusterFixture {
    pub fn path(&self) -> &Path {
        &self.dir
    }
}

/// Build a converged cluster (RFC-011 cluster-only serving) with a single
/// graph `graph_id`, seeded with the `test.jsonl` fixture so reads return
/// data. When `policy_yaml` is `Some`, the bundle is bound to the graph
/// scope. The server boots from the returned path via `--cluster`.
pub fn converged_loaded_cluster(graph_id: &str, policy_yaml: Option<&str>) -> ClusterFixture {
    let temp = tempdir().unwrap();
    let dir = temp.path().to_path_buf();
    fs::copy(fixture("test.pg"), dir.join("graph.pg")).unwrap();

    let policy_block = match policy_yaml {
        Some(source) => {
            fs::write(dir.join("graph.policy.yaml"), source).unwrap();
            format!(
                "policies:\n  graph:\n    file: ./graph.policy.yaml\n    applies_to: [{graph_id}]\n"
            )
        }
        None => String::new(),
    };
    fs::write(
        dir.join("cluster.yaml"),
        format!(
            "version: 1\nmetadata:\n  name: sys\nstate:\n  backend: cluster\n  lock: true\ngraphs:\n  {graph_id}:\n    schema: ./graph.pg\n{policy_block}"
        ),
    )
    .unwrap();

    apply_cluster_fixture(&dir);

    // `POLICY_YAML` lets no actor change the protected `main`.
    let served_root = applied_graph_path(&dir, graph_id);
    seed_as_storage_owner(
        &served_root,
        &fs::read_to_string(fixture("test.jsonl")).unwrap(),
    );

    ClusterFixture { _temp: temp, dir }
}

/// Overwrite `graph`'s `main` with the JSONL `data` as a storage owner's
/// embedded host that installs no policy. A direct CLI load of a cluster graph
/// is judged by the graph's applied policy, which may admit no actor to `main`.
pub fn seed_as_storage_owner(graph: &Path, data: &str) {
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let db = Omnigraph::open(&graph.to_string_lossy()).await.unwrap();
        session_over(db)
            .load_jsonl(data, omnigraph::loader::LoadMode::Overwrite)
            .await
            .unwrap();
    });
}

/// Build a converged cluster with one graph `graph_id` and the policy layout
/// `docs/user/operations/policy.md` documents: `graph_policy`, when given, is
/// bound to the graph and `cluster_policy`, when given, to the `cluster`
/// scope. The graph holds no data; the policy commands read only the ledger.
pub fn converged_policy_cluster(
    graph_id: &str,
    graph_policy: Option<&str>,
    cluster_policy: Option<&str>,
) -> ClusterFixture {
    let temp = tempdir().unwrap();
    let dir = temp.path().to_path_buf();
    fs::copy(fixture("test.pg"), dir.join("graph.pg")).unwrap();

    let mut policies = String::new();
    if let Some(source) = graph_policy {
        fs::write(dir.join("graph.policy.yaml"), source).unwrap();
        policies.push_str(&format!(
            "  graph-access:\n    file: ./graph.policy.yaml\n    applies_to: [{graph_id}]\n"
        ));
    }
    if let Some(source) = cluster_policy {
        fs::write(dir.join("server.policy.yaml"), source).unwrap();
        policies.push_str(
            "  server-access:\n    file: ./server.policy.yaml\n    applies_to: [cluster]\n",
        );
    }
    let policy_block = if policies.is_empty() {
        String::new()
    } else {
        format!("policies:\n{policies}")
    };
    fs::write(
        dir.join("cluster.yaml"),
        format!(
            "version: 1\nmetadata:\n  name: sys\nstate:\n  backend: cluster\n  lock: true\ngraphs:\n  {graph_id}:\n    schema: ./graph.pg\n{policy_block}"
        ),
    )
    .unwrap();

    apply_cluster_fixture(&dir);
    ClusterFixture { _temp: temp, dir }
}

/// A `cluster`-scope bundle in the documented shape: configuration and
/// inventory rules, each in its own rule.
pub const CLUSTER_POLICY_YAML: &str = r#"
version: 1
groups:
  owners: [act-andrew]
rules:
  - id: owners-manage-config
    allow:
      actors: { group: owners }
      actions: [config_manage]
  - id: owners-list-graphs
    allow:
      actors: { group: owners }
      actions: [graph_list]
"#;

// ---- helpers moved from the monolithic tests/cli.rs ----
#[allow(unused_imports)]
use lance::Dataset;
#[allow(unused_imports)]
use lance::index::DatasetIndexExt;
#[allow(unused_imports)]
use omnigraph::db::{Omnigraph, ReadTarget};

/// A session with the definition's defaults over a handle the fixture opened.
fn session_over(db: Omnigraph) -> omnigraph::Session {
    omnigraph::Session::from_defaults(
        std::sync::Arc::new(db),
        omnigraph::settings::SessionSettings::default(),
    )
}

pub const POLICY_YAML: &str = r#"
version: 1
groups:
  team: [act-andrew, act-bruno]
  admins: [act-andrew]
protected_branches: [main]
rules:
  - id: team-read
    allow:
      actors: { group: team }
      actions: [read]
      branch_scope: any
  - id: team-write
    allow:
      actors: { group: team }
      actions: [change]
      branch_scope: unprotected
  - id: admins-promote
    allow:
      actors: { group: admins }
      actions: [branch_merge]
      target_branch_scope: protected
"#;

pub const POLICY_TESTS_YAML: &str = r#"
version: 1
cases:
  - id: allow-feature-write
    actor: act-andrew
    action: change
    branch: feature
    expect: allow
  - id: deny-main-write
    actor: act-bruno
    action: change
    branch: main
    expect: deny
"#;

pub fn manifest_dataset_version(graph: &std::path::Path) -> u64 {
    main_snapshot(graph).graph_manifest_version()
}

pub fn main_snapshot(graph: &Path) -> omnigraph::db::Snapshot {
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        Omnigraph::open(graph.to_string_lossy().as_ref())
            .await
            .unwrap()
            .snapshot_of(ReadTarget::branch("main"))
            .await
            .unwrap()
    })
}

/// A foreign commit on the Person table's Lance linear history (a config
/// upsert, which commits on the empty linear HEAD a detached-only table
/// keeps). Returns (published version, Lance HEAD after the commit).
pub fn forge_person_foreign_commit(graph: &std::path::Path) -> (u64, u64) {
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let uri = graph.to_string_lossy();
        let db = Omnigraph::open(uri.as_ref()).await.unwrap();
        let snap = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
        let entry = snap.dataset("node:Person").unwrap();
        let full_path = format!("{}/{}", uri.trim_end_matches('/'), entry.dataset_path);
        let mut ds = Dataset::open(&full_path).await.unwrap();
        let linear_head_before = ds.version().version;
        ds.update_config(vec![("forged_by", Some("cli_data test"))])
            .await
            .unwrap();
        let head = ds.version().version;
        assert!(head > linear_head_before);
        (entry.published_dataset_version, head)
    })
}

pub fn write_policy_config_fixture(
    root: &std::path::Path,
) -> (std::path::PathBuf, std::path::PathBuf) {
    let config = root.join("omnigraph.yaml");
    let policy = root.join("policy.yaml");
    fs::write(
        &config,
        r#"
project:
  name: policy-test-graph
policy:
  file: ./policy.yaml
"#,
    )
    .unwrap();
    fs::write(&policy, POLICY_YAML).unwrap();
    fs::write(root.join("policy.tests.yaml"), POLICY_TESTS_YAML).unwrap();
    (config, policy)
}

pub fn write_cluster_config_fixture(root: &std::path::Path) {
    fs::write(
        root.join("people.pg"),
        r#"
node Person {
  name: String @key
  age: I32?
}
"#,
    )
    .unwrap();
    fs::write(
        root.join("people.gq"),
        r#"
query find_person($name: String) {
  match { $p: Person, $p.name = $name }
  return { $p.name, $p.age }
}
"#,
    )
    .unwrap();
    fs::write(
        root.join("base.policy.yaml"),
        r#"version: 1
groups:
  cluster_operators: [act-cluster-test, act-operator, andrew]
rules:
  - id: cluster-operators-change
    allow:
      actors: { group: cluster_operators }
      actions: [change, schema_apply, maintain]
  - id: cluster-operators-branch
    allow:
      actors: { group: cluster_operators }
      actions: [branch_create]
      target_branch_scope: any
  - id: cluster-operators-reclaim
    allow:
      actors: { group: cluster_operators }
      actions: [reclaim]
"#,
    )
    .unwrap();
    fs::write(
        root.join("cluster.yaml"),
        r#"
version: 1
metadata:
  name: company-brain
state:
  backend: cluster
  lock: true
graphs:
  knowledge:
    schema: ./people.pg
    queries:
      find_person:
        file: ./people.gq
policies:
  base:
    file: ./base.policy.yaml
    applies_to: [knowledge]
"#,
    )
    .unwrap();
}

pub fn write_cluster_lock(root: &std::path::Path, lock_id: &str, operation: &str) {
    let state_dir = root.join("__cluster");
    fs::create_dir_all(&state_dir).unwrap();
    fs::write(
        state_dir.join("lock.json"),
        format!(
            r#"{{"version":1,"lock_id":"{lock_id}","operation":"{operation}","created_at":"1970-01-01T00:00:00Z","pid":123}}"#
        ),
    )
    .unwrap();
}

/// Tests call this only after the fixture's direct CLI process has exited.
/// The exact recorded identity is released before the next fixture owner starts.
pub fn unlock_cluster_fixture(root: &Path) {
    let lock_path = root.join("__cluster/lock.json");
    if !lock_path.exists() {
        return;
    }
    let lock: Value = serde_json::from_slice(&fs::read(&lock_path).unwrap()).unwrap();
    output_success(cli().args([
        "--target",
        &format!("file://{}", root.display()),
        "cluster",
        "force-unlock",
        lock["lock_id"].as_str().unwrap(),
        "--json",
    ]));
}

/// Bootstrap or advance a fixture through the production v2 deployment door.
pub fn apply_cluster_fixture(root: &Path) -> Value {
    let output = output_success(
        cli()
            .args(["--as", "act-cluster-test", "--target"])
            .arg(root)
            .args(["cluster", "apply", "--config"])
            .arg(root)
            .arg("--json"),
    );
    let receipt = parse_stdout_json(&output);
    assert_eq!(receipt["status"], "complete", "{receipt}");
    assert_eq!(receipt["result"]["converged"], true, "{receipt}");
    unlock_cluster_fixture(root);
    receipt
}

pub fn cluster_json(root: &std::path::Path, command: &str) -> serde_json::Value {
    if command == "apply" {
        return apply_cluster_fixture(root);
    }
    let mut invocation = cli();
    invocation.args(["cluster", command, "--json"]);
    if command != "validate" {
        invocation.arg("--target").arg(root);
    }
    if matches!(command, "plan" | "observe" | "validate") {
        invocation.arg("--config").arg(root);
    }
    parse_stdout_json(&output_success(&mut invocation))
}

pub fn write_multi_graph_cluster_fixture(root: &std::path::Path) {
    write_cluster_config_fixture(root);
    fs::write(
        root.join("services.pg"),
        r#"
node Service {
  name: String @key
}
"#,
    )
    .unwrap();
    fs::write(
        root.join("services.gq"),
        r#"
query find_service($name: String) {
  match { $s: Service, $s.name = $name }
  return { $s.name }
}
"#,
    )
    .unwrap();
    fs::write(
        root.join("cluster_wide.policy.yaml"),
        "version: 1\nrules: []\n",
    )
    .unwrap();
    fs::write(root.join("shared.policy.yaml"), "version: 1\nrules: []\n").unwrap();
    fs::write(
        root.join("cluster.yaml"),
        r#"
version: 1
metadata:
  name: company-brain
state:
  backend: cluster
  lock: true
graphs:
  knowledge:
    schema: ./people.pg
    queries:
      find_person:
        file: ./people.gq
  engineering:
    schema: ./services.pg
    queries:
      find_service:
        file: ./services.gq
policies:
  shared:
    file: ./shared.policy.yaml
    applies_to: [knowledge, engineering]
  cluster_wide:
    file: ./cluster_wide.policy.yaml
    applies_to: [cluster]
"#,
    )
    .unwrap();
}

pub fn write_seed_fixture(root: &std::path::Path) -> std::path::PathBuf {
    fs::create_dir_all(root.join("data")).unwrap();
    fs::create_dir_all(root.join("build")).unwrap();
    let raw_seed = root.join("data/seed.jsonl");
    let seed = root.join("seed.yaml");

    fs::write(
        &raw_seed,
        concat!(
            "{\"type\":\"Decision\",\"data\":{\"slug\":\"dec-alpha\",\"intent\":\"Alpha ship\"}}\n",
            "{\"type\":\"Decision\",\"data\":{\"slug\":\"dec-beta\",\"intent\":\"Beta ship\",\"embedding\":[0.1,0.2]}}\n"
        ),
    )
    .unwrap();

    fs::write(
        &seed,
        concat!(
            "graph:\n",
            "  slug: mr-context-graph\n",
            "sources:\n",
            "  raw_seed: ./data/seed.jsonl\n",
            "artifacts:\n",
            "  embedded_seed: ./build/seed.embedded.jsonl\n",
            "embeddings:\n",
            "  model: gemini-embedding-2-preview\n",
            "  dimension: 4\n",
            "  types:\n",
            "    Decision:\n",
            "      target: embedding\n",
            "      fields: [intent]\n"
        ),
    )
    .unwrap();

    seed
}

pub fn write_seed_fixture_with_edge(root: &std::path::Path) -> std::path::PathBuf {
    let seed = write_seed_fixture(root);
    let raw_seed = root.join("data/seed.jsonl");
    fs::write(
        &raw_seed,
        concat!(
            "{\"type\":\"Decision\",\"data\":{\"slug\":\"dec-alpha\",\"intent\":\"Alpha ship\"}}\n",
            "{\"type\":\"Decision\",\"data\":{\"slug\":\"dec-beta\",\"intent\":\"Beta ship\",\"embedding\":[0.1,0.2]}}\n",
            "{\"edge\":\"Triggered\",\"from\":\"sig-alpha\",\"to\":\"dec-alpha\"}\n"
        ),
    )
    .unwrap();
    seed
}

pub fn read_embedded_rows(path: std::path::PathBuf) -> Vec<Value> {
    fs::read_to_string(path)
        .unwrap()
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

pub fn queries_test_config(graph_uri: &str, entry: &str, gq_file: &str) -> String {
    format!(
        "graphs:\n  local:\n    uri: '{}'\n    queries:\n      {entry}:\n        file: ./{gq_file}\n\
         cli:\n  graph: local\npolicy: {{}}\n",
        graph_uri.replace('\'', "''")
    )
}

// ---- parity-matrix harness (RFC-009) ----

pub fn copy_dir(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), &target).unwrap();
        }
    }
}

/// Create a read-only twin whose immutable files retain the source inode
/// identity. Blob-v2's native-manifest proof includes the local object-store
/// ETag, so an ordinary byte copy is intentionally a different incarnation.
pub fn hardlink_dir(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            hardlink_dir(&entry.path(), &target);
        } else {
            fs::hard_link(entry.path(), &target).unwrap();
        }
    }
}

pub const BLOB_CLI_SCHEMA: &str = r#"
node Document {
  title: String @key
  content: Blob?
  note: String?
}

edge Attachment: Document -> Document {
  payload: Blob?
}
"#;

pub const BLOB_CLI_DATA: &str = r#"{"type":"Document","data":{"title":"readme","content":"base64:AAECAwT/","note":"managed"}}
{"type":"Document","data":{"title":"empty","content":"base64:","note":"valid empty"}}
{"type":"Document","data":{"title":"null","note":"null"}}
{"type":"Document","data":{"title":"peer","note":"edge target"}}
{"edge":"Attachment","id":"attachment-1","from":"readme","to":"peer","data":{"payload":"base64:RWRnZQD/"}}"#;

pub const BLOB_NODE_BYTES: &[u8] = &[0, 1, 2, 3, 4, 255];
pub const BLOB_EDGE_BYTES: &[u8] = b"Edge\0\xff";

/// Add one deterministic managed Blob without routing fixture setup through
/// the CLI command under test.
pub fn merge_managed_blob(graph: &Path, title: &str, bytes: &[u8]) {
    let data = serde_json::json!({
        "type": "Document",
        "data": {
            "title": title,
            "content": format!("base64:{}", encode_base64(bytes)),
            "note": "large managed fixture",
        }
    })
    .to_string();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let db = omnigraph::db::Omnigraph::open(&graph.to_string_lossy())
            .await
            .unwrap();
        session_over(db)
            .load_jsonl(&data, omnigraph::loader::LoadMode::Replace)
            .await
            .unwrap();
    });
}

fn encode_base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut encoded = Vec::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let first = chunk[0];
        let second = chunk.get(1).copied().unwrap_or(0);
        let third = chunk.get(2).copied().unwrap_or(0);
        encoded.push(ALPHABET[usize::from(first >> 2)]);
        encoded.push(ALPHABET[usize::from((first & 0b11) << 4 | second >> 4)]);
        encoded.push(if chunk.len() > 1 {
            ALPHABET[usize::from((second & 0b1111) << 2 | third >> 6)]
        } else {
            b'='
        });
        encoded.push(if chunk.len() > 2 {
            ALPHABET[usize::from(third & 0b11_1111)]
        } else {
            b'='
        });
    }
    String::from_utf8(encoded).unwrap()
}

/// Initialize the compact node+edge Blob fixture used by the CLI delivery
/// acceptance tests. Setup goes through the engine so the tests exercise only
/// the CLI operation under test, not a second CLI surface while arranging it.
pub fn init_blob_graph(graph: &Path) {
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let db = omnigraph::db::Omnigraph::init(&graph.to_string_lossy(), BLOB_CLI_SCHEMA)
            .await
            .unwrap();
        session_over(db)
            .load_jsonl(BLOB_CLI_DATA, omnigraph::loader::LoadMode::Overwrite)
            .await
            .unwrap();
    });
}

/// Initialize one retained external descriptor, then let the caller remove the
/// target. `blob stat` and the external classification of `blob get` must not
/// probe or download it.
pub fn init_external_blob_graph(
    graph: &Path,
    external_uri: &str,
    external_base: &str,
    scope: omnigraph::ExternalBlobExecutionScope,
) {
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let policy = omnigraph::ExternalBlobPolicy::allow(vec![
            omnigraph::ExternalBlobBase::new(external_base, scope).unwrap(),
        ])
        .unwrap();
        let db = omnigraph::db::Omnigraph::init(&graph.to_string_lossy(), BLOB_CLI_SCHEMA)
            .await
            .unwrap()
            .with_external_blob_policy(policy)
            .unwrap();
        let data = serde_json::json!({
            "type": "Document",
            "data": {
                "title": "external",
                "content": external_uri,
                "note": "descriptor only",
            }
        })
        .to_string();
        session_over(db)
            .load_jsonl(&data, omnigraph::loader::LoadMode::Overwrite)
            .await
            .unwrap();
    });
}

pub fn resolved_snapshot_id(graph: &Path, branch: &str) -> String {
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        omnigraph::db::Omnigraph::open(&graph.to_string_lossy())
            .await
            .unwrap()
            .resolve_snapshot(branch)
            .await
            .unwrap()
            .to_string()
    })
}

/// Build the Blob-specific parity fixture. The served graph is initialized
/// once and hard-linked read-only into the embedded arm so the native-manifest
/// ETag proof, stable identities, and payload bytes have one source.
pub fn blob_parity_config(root: &Path, local_graph: &Path) -> (PathBuf, String) {
    let policy = root.join("blob-parity.policy.yaml");
    fs::write(&policy, parity_policy_yaml()).unwrap();

    let external_dir = root.join("external-source");
    fs::create_dir_all(&external_dir).unwrap();
    let external_path = external_dir.join("payload.bin");
    fs::write(&external_path, b"must never be read after fixture setup").unwrap();
    let external_base = format!("file://{}/", external_dir.display());
    let external_uri = format!("file://{}", external_path.display());
    let canonical_external_uri = format!(
        "file://{}",
        fs::canonicalize(&external_path).unwrap().display()
    );

    let cluster_dir = root.join("blob-parity-cluster");
    fs::create_dir_all(&cluster_dir).unwrap();
    fs::write(cluster_dir.join("blob.pg"), BLOB_CLI_SCHEMA).unwrap();
    fs::copy(&policy, cluster_dir.join("blob-parity.policy.yaml")).unwrap();
    fs::write(
        cluster_dir.join("cluster.yaml"),
        format!(
            r#"version: 1
metadata:
  name: blob-parity
state:
  backend: cluster
  lock: true
graphs:
  {PARITY_GRAPH_ID}:
    schema: ./blob.pg
policies:
  parity:
    file: ./blob-parity.policy.yaml
    applies_to: [{PARITY_GRAPH_ID}]
"#,
        ),
    )
    .unwrap();

    output_success(
        cli()
            .arg("cluster")
            .arg("apply")
            .arg("--target")
            .arg(&cluster_dir)
            .arg("--config")
            .arg(&cluster_dir),
    );
    unlock_cluster_fixture(&cluster_dir);

    let served_root = parity_served_graph(&cluster_dir);
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let policy = omnigraph::ExternalBlobPolicy::allow(vec![
            omnigraph::ExternalBlobBase::new(
                &external_base,
                omnigraph::ExternalBlobExecutionScope::EmbeddedOnly,
            )
            .unwrap(),
        ])
        .unwrap();
        let db = omnigraph::db::Omnigraph::open(&served_root.to_string_lossy())
            .await
            .unwrap()
            .with_external_blob_policy(policy)
            .unwrap();
        let data = format!(
            "{BLOB_CLI_DATA}\n{{\"type\":\"Document\",\"data\":{{\"title\":\"external\",\"content\":\"{external_uri}\",\"note\":\"descriptor only\"}}}}"
        );
        session_over(db)
            .load_jsonl(&data, omnigraph::loader::LoadMode::Overwrite)
            .await
            .unwrap();
    });
    fs::remove_file(external_path).unwrap();

    if local_graph.exists() {
        fs::remove_dir_all(local_graph).unwrap();
    }
    hardlink_dir(&served_root, local_graph);
    (cluster_dir, canonical_external_uri)
}

/// Scrub declared-volatile fields (the RFC-009 allowlist) so the rest
/// of the JSON must match exactly. Key-based, recursive; both arms get the
/// same placeholders. Everything NOT listed here is contract.
pub fn scrub_volatile(value: &mut serde_json::Value) {
    const VOLATILE_KEYS: &[&str] = &[
        // identity-bearing per-instance values
        "commit_id",
        "from_commit_id",
        "id",
        "__id",
        "parent_id",
        "merge_parent_id",
        "snapshot",
        // wall-clock
        "committed_at",
        "created_at",
        "timestamp",
        // load report phase durations
        "timings",
        // transport / location
        "uri",
        "path",
    ];
    match value {
        serde_json::Value::Object(map) => {
            for (key, val) in map.iter_mut() {
                if VOLATILE_KEYS.contains(&key.as_str()) && !val.is_null() {
                    *val = serde_json::Value::String(format!("<volatile:{key}>"));
                } else {
                    scrub_volatile(val);
                }
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                scrub_volatile(item);
            }
        }
        _ => {}
    }
}

pub const PARITY_ACTOR: &str = "act-parity";
pub const PARITY_TOKEN: &str = "parity-tok";

/// Identical Cedar bundle for BOTH arms — like-for-like enforcement is part
/// of the parity contract (a bare local arm is permissive while a
/// tokens-only server is default-deny; comparing those would measure
/// configuration, not the fork).
pub fn parity_policy_yaml() -> String {
    r#"version: 1
groups:
  parity: ["act-parity"]
protected_branches: []
rules:
  - id: reads
    allow:
      actors: { group: parity }
      actions: [read, export, invoke_query]
  - id: read-scope
    allow:
      actors: { group: parity }
      actions: [read, export]
      branch_scope: any
  - id: writes
    allow:
      actors: { group: parity }
      actions: [change]
      branch_scope: any
  - id: branching
    allow:
      actors: { group: parity }
      actions: [schema_apply, branch_create, branch_delete, branch_merge]
      target_branch_scope: any
"#
    .to_string()
}

/// The graph id the parity cluster serves the remote arm under. The
/// remote arm addresses it with `--graph PARITY_GRAPH_ID` (RFC-011: the
/// server is cluster-only, so a graph selector is required).
pub const PARITY_GRAPH_ID: &str = "parity";

pub fn parity_served_graph(cluster_dir: &Path) -> PathBuf {
    applied_graph_path(cluster_dir, PARITY_GRAPH_ID)
}

/// Build the remote arm's configuration (RFC-011 cluster-only server).
///
/// The remote arm is served from a converged cluster directory whose single
/// graph (id `parity`) carries the parity Cedar bundle (bound to the graph
/// scope). The cluster's applied graph root is
/// seeded with the SAME fixture data as the local twin so the two arms compare
/// like-for-like. The local (`--store`) arm carries no Cedar policy (RFC-011),
/// which is fine because the parity bundle is permissive for `act-parity`.
///
/// `local_graph` is overwritten with a byte-for-byte copy of the cluster's
/// seeded served graph so identity-bearing values that are NOT scrubbed
/// (e.g. `graph_commit_id`, edge `id`s in export) match across the arms —
/// the served graph is the source of truth and the local twin mirrors it.
///
/// Returns the `cluster_dir`. The caller spawns the server with `--cluster`.
pub fn parity_configs(root: &Path, local_graph: &Path) -> PathBuf {
    parity_configs_with_schema(root, local_graph, &fixture("test.pg"))
}

/// The same parity setup with additional schema declarations. Seed data and
/// policy remain shared with the ordinary parity fixture.
pub fn parity_configs_with_schema(root: &Path, local_graph: &Path, schema: &Path) -> PathBuf {
    parity_configs_using_cli(root, local_graph, schema, None)
}

pub fn parity_configs_with_cli(
    root: &Path,
    local_graph: &Path,
    schema: &Path,
    binary: &Path,
) -> PathBuf {
    parity_configs_using_cli(root, local_graph, schema, Some(binary))
}

fn parity_configs_using_cli(
    root: &Path,
    local_graph: &Path,
    schema: &Path,
    binary: Option<&Path>,
) -> PathBuf {
    let fixture_cli = || binary.map(cli_at).unwrap_or_else(cli);
    let policy = root.join("parity.policy.yaml");
    fs::write(&policy, parity_policy_yaml()).unwrap();

    // Remote arm: a cluster directory the server boots from. One graph
    // (`parity`), schema = the shared fixture, policy bound to the graph.
    let cluster_dir = root.join("parity-cluster");
    fs::create_dir_all(&cluster_dir).unwrap();
    fs::copy(schema, cluster_dir.join("parity.pg")).unwrap();
    fs::copy(&policy, cluster_dir.join("parity.policy.yaml")).unwrap();
    fs::write(
        cluster_dir.join("cluster.yaml"),
        format!(
            r#"version: 1
metadata:
  name: parity
state:
  backend: cluster
  lock: true
graphs:
  {PARITY_GRAPH_ID}:
    schema: ./parity.pg
policies:
  parity:
    file: ./parity.policy.yaml
    applies_to: [{PARITY_GRAPH_ID}]
"#
        ),
    )
    .unwrap();

    // Converge the cluster (creates the empty graph at its recorded root),
    // then seed it with the same fixture data the local twin holds.
    output_success(
        fixture_cli()
            .arg("cluster")
            .arg("apply")
            .arg("--target")
            .arg(&cluster_dir)
            .arg("--config")
            .arg(&cluster_dir),
    );
    unlock_cluster_fixture(&cluster_dir);
    let served_root = parity_served_graph(&cluster_dir);
    // A direct write to the cluster graph is judged by its applied policy,
    // which admits `act-parity`.
    output_success(
        fixture_cli()
            .arg("load")
            .args(["--as", "act-parity"])
            .arg("--data")
            .arg(fixture("test.jsonl"))
            .arg("--mode")
            .arg("overwrite")
            .arg("--target")
            .arg(&served_root),
    );

    unlock_cluster_fixture(&cluster_dir);

    // Mirror the seeded served graph into the local twin so both arms hold
    // identical ULIDs / commit ids (the served graph is authoritative).
    if local_graph.exists() {
        fs::remove_dir_all(local_graph).unwrap();
    }
    copy_dir(&served_root, local_graph);

    cluster_dir
}

/// Hermetic version-1 home for the direct arm of [`run_both`]. Actor-bearing
/// commands pass their identity explicitly; configuration cannot supply one.
pub fn parity_operator_home(root: &Path) -> PathBuf {
    let home = root.join("parity-operator-home");
    fs::create_dir_all(&home).unwrap();
    fs::write(home.join("config.yaml"), "version: 1\n").unwrap();
    home
}

/// Run one CLI invocation per arm with identical verb args: locally against
/// `local_graph` and remotely against `server`. Actor-bearing operations resolve
/// `--as` locally and an equivalent bearer
/// identity remotely. Returns raw outputs for parity comparison.
pub fn run_both(
    local_graph: &Path,
    local_operator_home: &Path,
    server: &TestServer,
    args: &[&str],
) -> (std::process::Output, std::process::Output) {
    // The same global --target grammar addresses both direct and served arms.
    // Reads reject --as; the fixture passes it only to actor-bearing verbs.
    let mut local = cli();
    local
        .env("OMNIGRAPH_HOME", local_operator_home)
        .args(args)
        .arg("--target")
        .arg(local_graph);
    if parity_accepts_actor(args) && !args.contains(&"--as") {
        local.args(["--as", PARITY_ACTOR]);
    }
    if args.first() == Some(&"blob") {
        local.env("NO_COLOR", "1");
    }

    let mut remote = cli();
    remote
        .envs(server.credential(PARITY_TOKEN))
        .args(args)
        .arg("--target")
        .fixture_target(&server.base_url)
        // RFC-011: the parity server is cluster-only (multi-graph), so the
        // remote arm must name the graph it addresses.
        .arg("--graph")
        .arg(PARITY_GRAPH_ID);
    if args.first() == Some(&"blob") {
        remote.env("NO_COLOR", "1");
    }
    std::thread::scope(|scope| {
        let remote = scope.spawn(move || remote.output().unwrap());
        let local_out = local.output().unwrap();
        (local_out, remote.join().unwrap())
    })
}

pub fn parity_accepts_actor(args: &[&str]) -> bool {
    matches!(
        args.first().copied(),
        Some("mutate" | "load" | "rebuild-full-text-indexes")
    ) || matches!(
        (args.first().copied(), args.get(1).copied()),
        (Some("branch"), Some("create" | "delete" | "merge"))
            | (Some("blob"), Some("put" | "clear"))
            | (Some("index"), Some("build" | "rebuild"))
            | (Some("commit"), Some("publish" | "drop"))
            | (Some("schema"), Some("apply"))
            | (Some("cluster"), Some("plan" | "apply"))
    )
}

/// Parse, scrub, and pretty-print for diffable assertion messages.
pub fn scrubbed_json(output: &std::process::Output) -> String {
    let mut value: serde_json::Value = serde_json::from_slice(&output.stdout)
        .unwrap_or_else(|e| panic!("non-JSON stdout ({e}): {output:?}"));
    scrub_volatile(&mut value);
    serde_json::to_string_pretty(&value).unwrap()
}

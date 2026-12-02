//! The cross-version matrix for the API envelope: real binaries against each
//! other, the proof the contract rests on (docs/dev/ci.md, "Release manifest
//! and the cross-version matrix").
//!
//! The request carries everything it relies on, and the replica that executes
//! it refuses what it does not understand before any effects. So the proof is
//! two-sided, with the last release before the envelope (`release-0.17.1`, which
//! speaks only envelope 0, the `Omnigraph-Http-Api: 0.14` header) as the old
//! side and this tree's binaries as the new one:
//!
//! - an OLD server REFUSES a NEW client: a typed `api_contract_mismatch` with
//!   effects `none`, never a served answer, whether the request is raw HTTP or
//!   the current CLI;
//! - a NEW server SERVES an OLD client while envelope 0 is inside the
//!   deprecation window: a request with the legacy header is answered in it, a
//!   request naming both headers is refused, and a public discovery probe
//!   carries both stamps so an old CLI, whose preflight reads the legacy one,
//!   proceeds.
//!
//! The row is `release-0.17.1` of `.github/predecessors.toml`; a case skips with
//! a line when it is not provisioned and fails when the job provisioned with
//! `--require`.

use std::fs;
use std::path::Path;
use std::process::Command;

use reqwest::blocking::Client;
use serde_json::Value;

use crate::support::predecessors::predecessor;
use crate::support::{
    HERMETIC_OPERATOR_HOME, cli, converged_loaded_cluster, parse_stdout_json,
    spawn_server_with_cluster, spawn_server_with_cluster_binary_env, tls_gateway,
};

const LEGACY: &str = "omnigraph-http-api";
const ENVELOPE: &str = "omnigraph-api";

/// An operator home whose one target, `local`, is the plain-HTTP `endpoint`.
fn operator_home(directory: &Path, endpoint: &str) -> std::path::PathBuf {
    let home = directory.join("operator-home");
    fs::create_dir_all(&home).unwrap();
    fs::write(
        home.join("config.yaml"),
        format!(
            "version: 1\ntargets:\n  local:\n    kind: server\n    endpoint: '{endpoint}'\n    auth:\n      provider: anonymous\n"
        ),
    )
    .unwrap();
    home
}

fn http() -> Client {
    Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .unwrap()
}

/// The error object a CLI invocation printed, for a command that failed.
fn failed_json(output: &std::process::Output) -> Value {
    assert!(
        !output.status.success(),
        "the command must fail\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    parse_stdout_json(output)
}

#[test]
fn an_envelope_zero_server_refuses_a_new_client_before_any_effect() {
    let Some(old) = predecessor("release-0.17.1") else {
        return;
    };
    // The old binaries make and serve their own cluster, as an operator on that release would.
    let cluster = tempfile::tempdir().unwrap();
    fs::write(
        cluster.path().join("cluster.yaml"),
        "version: 1\nmetadata:\n  name: cross\nstate:\n  backend: cluster\n  lock: true\ngraphs: {}\n",
    )
    .unwrap();
    let applied = Command::new(old.omnigraph())
        .env_clear()
        .env("OMNIGRAPH_HOME", HERMETIC_OPERATOR_HOME)
        .args(["--as", "act-cross", "--target"])
        .arg(cluster.path())
        .args(["cluster", "apply", "--config"])
        .arg(cluster.path())
        .output()
        .unwrap();
    assert!(
        applied.status.success(),
        "the old CLI must bootstrap its own cluster: {}",
        String::from_utf8_lossy(&applied.stderr)
    );
    let server = spawn_server_with_cluster_binary_env(
        cluster.path(),
        &old.binary("omnigraph-server"),
        &[("OMNIGRAPH_UNAUTHENTICATED", "1")],
    );
    let endpoint = tls_gateway::http_upstream(&server.base_url);

    // Raw HTTP: the new header alone is not a request the old server understands.
    let refused = http()
        .get(format!("{endpoint}/graphs/discovery"))
        .header(ENVELOPE, "1")
        .send()
        .unwrap();
    assert_eq!(refused.status(), 400);
    assert_eq!(
        refused.headers()[LEGACY],
        "0.14",
        "the old server answers in its own envelope"
    );
    let body: Value = refused.json().unwrap();
    assert_eq!(body["code"], "api_contract_mismatch", "{body}");
    assert_eq!(body["disposition"]["effects"], "none", "{body}");
    // The same request in the old server's own envelope is understood (and reaches its policy).
    let understood = http()
        .get(format!("{endpoint}/graphs/discovery"))
        .header(LEGACY, "0.14")
        .send()
        .unwrap();
    assert_ne!(
        understood.status(),
        400,
        "the legacy header is what the old server speaks"
    );

    // The current CLI sends the new header: typed refusal, effects none, nothing served.
    let home = tempfile::tempdir().unwrap();
    let operator = operator_home(home.path(), &endpoint);
    let output = cli()
        .env("OMNIGRAPH_HOME", &operator)
        .args(["--target", "local", "graphs", "list", "--json"])
        .output()
        .unwrap();
    let error = failed_json(&output);
    assert_eq!(error["code"], "api_contract_mismatch", "{error}");
    assert_eq!(error["disposition"]["effects"], "none", "{error}");
}

#[test]
fn a_new_server_serves_an_envelope_zero_client_inside_the_window() {
    let fixture = converged_loaded_cluster("cross", None);
    let server = spawn_server_with_cluster(fixture.path());
    let endpoint = tls_gateway::http_upstream(&server.base_url);

    // A discovery probe names no header, so it carries both stamps: an old CLI's
    // preflight reads the legacy one and proceeds; a new client reads the other.
    let probe = http().head(format!("{endpoint}/healthz")).send().unwrap();
    assert_eq!(probe.status(), 200);
    assert_eq!(probe.headers()[LEGACY], "0.14");
    assert_eq!(probe.headers()[ENVELOPE], "1");

    // A legacy-header request is served, and answered in the legacy header alone.
    let served = http()
        .get(format!("{endpoint}/graphs/cross/snapshot?branch=main"))
        .header(LEGACY, "0.14")
        .send()
        .unwrap();
    assert_ne!(served.status(), 400, "envelope 0 is inside the window");
    assert_eq!(served.headers()[LEGACY], "0.14");
    assert!(served.headers().get(ENVELOPE).is_none());

    // The envelope header is answered in itself.
    let new = http()
        .get(format!("{endpoint}/graphs/cross/snapshot?branch=main"))
        .header(ENVELOPE, "1")
        .send()
        .unwrap();
    assert_ne!(new.status(), 400);
    assert_eq!(new.headers()[ENVELOPE], "1");

    // Both headers, a wrong legacy value, and no header are refused before any effect.
    for (label, request) in [
        (
            "both",
            http()
                .get(format!("{endpoint}/graphs/cross/snapshot"))
                .header(LEGACY, "0.14")
                .header(ENVELOPE, "1"),
        ),
        (
            "a wrong legacy value",
            http()
                .get(format!("{endpoint}/graphs/cross/snapshot"))
                .header(LEGACY, "0.13"),
        ),
        (
            "neither",
            http().get(format!("{endpoint}/graphs/cross/snapshot")),
        ),
    ] {
        let refused = request.send().unwrap();
        assert_eq!(refused.status(), 400, "{label}");
        let body: Value = refused.json().unwrap();
        assert_eq!(body["code"], "api_contract_mismatch", "{label}: {body}");
        assert_eq!(body["disposition"]["effects"], "none", "{label}: {body}");
        assert_eq!(body["api_contract"]["min"], 0, "{label}: {body}");
    }
}

#[test]
fn an_old_cli_works_against_a_new_server_inside_the_window() {
    let Some(old) = predecessor("release-0.17.1") else {
        return;
    };
    let fixture = converged_loaded_cluster("cross", None);
    let server = spawn_server_with_cluster(fixture.path());
    let endpoint = tls_gateway::http_upstream(&server.base_url);
    let home = tempfile::tempdir().unwrap();
    let operator = operator_home(home.path(), &endpoint);
    let output = Command::new(old.omnigraph())
        .env_clear()
        .env("OMNIGRAPH_HOME", &operator)
        .args(["--target", "local", "graphs", "list", "--json"])
        .output()
        .unwrap();
    // The old CLI's own preflight passes and the server answers in its envelope. The
    // management surface is closed by policy here, so the answer is a policy refusal
    // reached AFTER admission, never `api_contract_mismatch`.
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(
        !text.contains("api_contract_mismatch"),
        "an old CLI must be admitted by the new server: {text}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

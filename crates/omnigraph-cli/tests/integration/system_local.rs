mod graph_census;

use omnigraph_cluster::test_support::applied_graph_path;
use std::env;
use std::fs;

use omnigraph::db::Omnigraph;
use reqwest::blocking::Client;
use serde_json::Value;

use crate::support::*;

const POLICY_E2E_YAML: &str = r#"
version: 1
groups:
  team: [act-bruno]
  admins: [act-ragnor]
protected_branches: [main]
rules:
  - id: team-read
    allow:
      actors: { group: team }
      actions: [read]
      branch_scope: any
  - id: team-write-unprotected
    allow:
      actors: { group: team }
      actions: [change]
      branch_scope: unprotected
  - id: admins-promote
    allow:
      actors: { group: admins }
      actions: [branch_merge]
      target_branch_scope: protected
  - id: admins-write
    allow:
      actors: { group: admins }
      actions: [change]
      branch_scope: any
  - id: admins-branch-ops
    allow:
      actors: { group: admins }
      actions: [branch_create, branch_delete]
      target_branch_scope: any
  - id: admins-schema-apply
    allow:
      actors: { group: admins }
      actions: [schema_apply]
      target_branch_scope: any
"#;

const POLICY_E2E_TESTS_YAML: &str = r#"
version: 1
cases:
  - id: deny-main-change
    actor: act-bruno
    action: change
    branch: main
    expect: deny
  - id: allow-feature-change
    actor: act-bruno
    action: change
    branch: feature
    expect: allow
"#;

fn insert_person_query(graph: &SystemGraph, name: &str) -> std::path::PathBuf {
    graph.write_query(
        name,
        r#"
query insert_person($name: String, $age: I32) {
    replace Person { name: $name, age: $age }
}
"#,
    )
}

fn add_friend_query(graph: &SystemGraph, name: &str) -> std::path::PathBuf {
    graph.write_query(
        name,
        r#"
query add_friend($from: String, $to: String) {
    insert Knows { @src: $from, @dst: $to }
}
"#,
    )
}

fn snapshot_entity_count(graph: &SystemGraph, entity_kind: &str, type_name: &str) -> u64 {
    snapshot_entity_count_at(graph.path(), entity_kind, type_name)
}

fn snapshot_entity_count_at(graph: &std::path::Path, entity_kind: &str, type_name: &str) -> u64 {
    let payload = parse_stdout_json(&output_success(
        cli()
            .arg("snapshot")
            .arg("--target")
            .arg(graph)
            .arg("--json"),
    ));
    payload["datasets"]
        .as_array()
        .unwrap()
        .iter()
        .find(|dataset| dataset["entity_kind"] == entity_kind && dataset["type_name"] == type_name)
        .unwrap()["entity_count"]
        .as_u64()
        .unwrap()
}

fn served_policy_state(server: &TestServer) -> (Value, Value) {
    let read = |arguments: &[&str]| {
        parse_stdout_json(&output_success(
            cli()
                .envs(server.credential("bruno-tok"))
                .args(["--target"])
                .fixture_target(&server.base_url)
                .args(["--graph", "knowledge"])
                .args(arguments)
                .arg("--json"),
        ))
    };
    (read(&["snapshot"]), read(&["branch", "list"]))
}

fn gemini_base_url() -> String {
    env::var("OMNIGRAPH_GEMINI_BASE_URL")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "https://generativelanguage.googleapis.com/v1beta".to_string())
}

fn embed_text_with_gemini(text: &str, dim: usize) -> Vec<f32> {
    let api_key = env::var("GEMINI_API_KEY").expect("GEMINI_API_KEY must be set");
    let client = Client::new();
    let response = client
        .post(format!(
            "{}/models/gemini-embedding-2-preview:embedContent",
            gemini_base_url().trim_end_matches('/')
        ))
        .header("x-goog-api-key", api_key)
        .json(&serde_json::json!({
            "model": "models/gemini-embedding-2-preview",
            "content": {
                "parts": [
                    {
                        "text": text
                    }
                ]
            },
            "taskType": "RETRIEVAL_QUERY",
            "outputDimensionality": dim,
        }))
        .send()
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .unwrap();

    response["embedding"]["values"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_f64().unwrap() as f32)
        .collect()
}

fn format_vector(values: &[f32]) -> String {
    values
        .iter()
        .map(|value| format!("{:.8}", value))
        .collect::<Vec<_>>()
        .join(", ")
}

fn s3_test_graph_uri(suite: &str) -> Option<String> {
    let bucket = env::var("OMNIGRAPH_S3_TEST_BUCKET").ok()?;
    let prefix = env::var("OMNIGRAPH_S3_TEST_PREFIX")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "omnigraph-itests".to_string());
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_nanos();
    Some(format!("s3://{}/{}/{}/{}", bucket, prefix, suite, unique))
}

fn azure_test_graph_uri(suite: &str) -> Option<String> {
    let container = env::var("OMNIGRAPH_AZURE_TEST_CONTAINER").ok()?;
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_nanos();
    Some(format!(
        "az://{container}/omnigraph-itests/{suite}/{unique}"
    ))
}

#[test]
fn local_cli_end_to_end_init_load_read_change_read_flow() {
    let graph = SystemGraph::initialized();
    let mutation_file = insert_person_query(&graph, "system-local-init-change.gq");

    output_success(
        cli()
            .arg("load")
            .arg("--mode")
            .arg("overwrite")
            .arg("--data")
            .arg(fixture("test.jsonl"))
            .arg("--target")
            .arg(graph.path()),
    );

    let read_before = parse_stdout_json(&output_success(
        cli()
            .arg("query")
            .arg("--target")
            .arg(graph.path())
            .arg("--query")
            .arg(fixture("test.gq"))
            .arg("get_person")
            .arg("--params")
            .arg(r#"{"name":"Alice"}"#)
            .arg("--json"),
    ));
    assert_eq!(read_before["row_count"], 1);
    assert_eq!(read_before["rows"][0]["p.name"], "Alice");

    let change_payload = parse_stdout_json(&output_success(
        cli()
            .arg("mutate")
            .arg("--target")
            .arg(graph.path())
            .arg("--query")
            .arg(&mutation_file)
            .arg("--params")
            .arg(r#"{"name":"Eve","age":29}"#)
            .arg("--json"),
    ));
    assert_eq!(change_payload["branch"], "main");
    assert_eq!(change_payload["affected_nodes"], 1);
    assert!(change_payload["commit"]["graph_commit_id"].is_string());
    assert!(change_payload["commit"]["graph_manifest_version"].is_number());

    let read_after = parse_stdout_json(&output_success(
        cli()
            .arg("query")
            .arg("--target")
            .arg(graph.path())
            .arg("--query")
            .arg(fixture("test.gq"))
            .arg("get_person")
            .arg("--params")
            .arg(r#"{"name":"Eve"}"#)
            .arg("--json"),
    ));
    assert_eq!(read_after["row_count"], 1);
    assert_eq!(read_after["rows"][0]["p.name"], "Eve");

    // Inline-source variants of the same read/change flow (CLI `-e` /
    // `--query-string`). Confirms that file-less invocations reach the
    // engine identically, including param binding and `branch=main` defaults.
    let inline_change = parse_stdout_json(&output_success(
        cli()
            .arg("mutate")
            .arg("--target")
            .arg(graph.path())
            .arg("-e")
            .arg(
                "query add($name: String, $age: I32) { replace Person { name: $name, age: $age } }",
            )
            .arg("--params")
            .arg(r#"{"name":"Inline","age":42}"#)
            .arg("--json"),
    ));
    assert_eq!(inline_change["branch"], "main");
    assert_eq!(inline_change["query_name"], "add");
    assert_eq!(inline_change["affected_nodes"], 1);

    let inline_read = parse_stdout_json(&output_success(
        cli()
            .arg("query")
            .arg("--target")
            .arg(graph.path())
            .arg("--query-string")
            .arg("query find($name: String) { match { $p: Person, $p.name = $name } return { $p.name, $p.age } }")
            .arg("--params")
            .arg(r#"{"name":"Inline"}"#)
            .arg("--json"),
    ));
    assert_eq!(inline_read["row_count"], 1);
    assert_eq!(inline_read["rows"][0]["p.name"], "Inline");
    assert_eq!(inline_read["rows"][0]["p.age"], 42);
}

#[test]
fn local_cli_end_to_end_branch_change_merge_flow() {
    // The file census exercises the full-text certificate. A key alone builds a BTREE.
    let schema = fs::read_to_string(fixture("test.pg")).unwrap().replacen(
        "name: String @key",
        "name: String @key @index(fulltext)",
        1,
    );
    let graph = SystemGraph::with_schema(&schema);
    graph_census::check(graph.path(), "init");
    load_fixture(graph.path());
    graph_census::check(graph.path(), "load");
    let mutation_file = insert_person_query(&graph, "system-local-change.gq");

    output_success(
        cli()
            .arg("branch")
            .arg("create")
            .arg("--target")
            .arg(graph.path())
            .arg("--from")
            .arg("main")
            .arg("feature"),
    );
    graph_census::check(graph.path(), "branch create");

    let change_payload = parse_stdout_json(&output_success(
        cli()
            .arg("mutate")
            .arg("--target")
            .arg(graph.path())
            .arg("--query")
            .arg(&mutation_file)
            .arg("--branch")
            .arg("feature")
            .arg("--params")
            .arg(r#"{"name":"Zoe","age":33}"#)
            .arg("--json"),
    ));
    graph_census::check(graph.path(), "mutate");
    assert_eq!(change_payload["branch"], "feature");
    assert_eq!(change_payload["affected_nodes"], 1);
    assert!(change_payload["commit"]["graph_commit_id"].is_string());

    let feature_read = parse_stdout_json(&output_success(
        cli()
            .arg("query")
            .arg("--target")
            .arg(graph.path())
            .arg("--query")
            .arg(fixture("test.gq"))
            .arg("get_person")
            .arg("--branch")
            .arg("feature")
            .arg("--params")
            .arg(r#"{"name":"Zoe"}"#)
            .arg("--json"),
    ));
    assert_eq!(feature_read["row_count"], 1);
    assert_eq!(feature_read["rows"][0]["p.name"], "Zoe");

    let merge_payload = parse_stdout_json(&output_success(
        cli()
            .arg("branch")
            .arg("merge")
            .arg("--target")
            .arg(graph.path())
            .arg("feature")
            .arg("--json"),
    ));
    graph_census::check(graph.path(), "branch merge");
    assert_eq!(merge_payload["target"], "main");

    let main_read = parse_stdout_json(&output_success(
        cli()
            .arg("query")
            .arg("--target")
            .arg(graph.path())
            .arg("--query")
            .arg(fixture("test.gq"))
            .arg("get_person")
            .arg("--params")
            .arg(r#"{"name":"Zoe"}"#)
            .arg("--json"),
    ));
    assert_eq!(main_read["row_count"], 1);
    assert_eq!(main_read["rows"][0]["p.name"], "Zoe");

    // `omnigraph run list` removed. Audit visible via commit list.
    let commits_payload = parse_stdout_json(&output_success(
        cli()
            .arg("commit")
            .arg("list")
            .arg("--target")
            .arg(graph.path())
            .arg("--branch")
            .arg("main")
            .arg("--json"),
    ));
    assert!(commits_payload["commits"].as_array().unwrap().len() >= 2);
}

#[test]
fn local_cli_ingest_creates_review_branch_and_keeps_it_readable() {
    let graph = SystemGraph::loaded();
    let ingest_data = graph.write_jsonl(
        "system-local-ingest.jsonl",
        r#"{"type":"Person","data":{"name":"Zoe","age":33}}
{"type":"Person","data":{"name":"Bob","age":26}}"#,
    );

    let ingest_output = output_success(
        cli()
            .arg("load")
            .arg("--mode")
            .arg("replace")
            .arg("--data")
            .arg(&ingest_data)
            .arg("--branch")
            .arg("feature-ingest")
            .arg("--from")
            .arg("main")
            .arg("--target")
            .arg(graph.path())
            .arg("--json"),
    );
    let ingest_payload = parse_stdout_json(&ingest_output);
    assert_eq!(ingest_payload["branch"], "feature-ingest");
    assert_eq!(ingest_payload["base_branch"], "main");
    assert_eq!(ingest_payload["branch_created"], true);
    assert!(ingest_payload["commit"]["graph_commit_id"].is_string());
    assert!(ingest_payload["commit"]["graph_manifest_version"].is_number());
    assert_eq!(ingest_payload["mode"], "replace");
    assert_eq!(ingest_payload["nodes"][0]["name"], "Person");
    assert_eq!(ingest_payload["nodes"][0]["entities_loaded"], 2);
    assert_eq!(ingest_payload["total_entities"], 2);
    assert!(ingest_payload.get("tables").is_none());

    let human_ingest = output_success(
        cli()
            .arg("load")
            .arg("--mode")
            .arg("replace")
            .arg("--data")
            .arg(&ingest_data)
            .arg("--branch")
            .arg("feature-ingest-human")
            .arg("--from")
            .arg("main")
            .arg("--target")
            .arg(graph.path()),
    );
    let human_stdout = stdout_string(&human_ingest);
    assert!(human_stdout.contains("2 entities across 1 node types and 0 edge types"));
    assert!(!human_stdout.contains("node:Person"));
    assert!(!human_stdout.contains("rows_loaded"));

    let feature_snapshot = parse_stdout_json(&output_success(
        cli()
            .arg("snapshot")
            .arg("--target")
            .arg(graph.path())
            .arg("--branch")
            .arg("feature-ingest")
            .arg("--json"),
    ));
    assert_eq!(feature_snapshot["graph_branch"], "feature-ingest");

    let zoe = parse_stdout_json(&output_success(
        cli()
            .arg("query")
            .arg("--target")
            .arg(graph.path())
            .arg("--query")
            .arg(fixture("test.gq"))
            .arg("get_person")
            .arg("--branch")
            .arg("feature-ingest")
            .arg("--params")
            .arg(r#"{"name":"Zoe"}"#)
            .arg("--json"),
    ));
    assert_eq!(zoe["row_count"], 1);
    assert_eq!(zoe["rows"][0]["p.name"], "Zoe");

    let bob = parse_stdout_json(&output_success(
        cli()
            .arg("query")
            .arg("--target")
            .arg(graph.path())
            .arg("--query")
            .arg(fixture("test.gq"))
            .arg("get_person")
            .arg("--branch")
            .arg("feature-ingest")
            .arg("--params")
            .arg(r#"{"name":"Bob"}"#)
            .arg("--json"),
    ));
    assert_eq!(bob["row_count"], 1);
    assert_eq!(bob["rows"][0]["p.age"], 26);
}

/// The unified `load` subsumes ingest: `--from` opts into fork-if-missing,
/// while without it a missing branch is an error — never an implicit fork.
#[test]
fn local_cli_load_from_forks_branch_and_missing_branch_errors_without_from() {
    let graph = SystemGraph::loaded();
    let extra = graph.write_jsonl(
        "system-local-load-from.jsonl",
        r#"{"type":"Person","data":{"name":"Zoe","age":33}}"#,
    );

    // Without --from, a missing branch must fail and create nothing.
    let failure = output_failure(
        cli()
            .arg("load")
            .arg("--mode")
            .arg("replace")
            .arg("--data")
            .arg(&extra)
            .arg("--branch")
            .arg("feature-load")
            .arg("--target")
            .arg(graph.path()),
    );
    assert!(
        String::from_utf8_lossy(&failure.stderr).contains("feature-load"),
        "error should name the missing branch"
    );

    // With --from, the branch is forked and the load lands on it.
    let payload = parse_stdout_json(&output_success(
        cli()
            .arg("load")
            .arg("--mode")
            .arg("replace")
            .arg("--data")
            .arg(&extra)
            .arg("--branch")
            .arg("feature-load")
            .arg("--from")
            .arg("main")
            .arg("--target")
            .arg(graph.path())
            .arg("--json"),
    ));
    assert_eq!(payload["branch"], "feature-load");
    assert_eq!(payload["base_branch"], "main");
    assert_eq!(payload["branch_created"], true);
    assert_eq!(payload["mode"], "replace");
    assert_eq!(payload["nodes"][0]["name"], "Person");
    assert_eq!(payload["nodes"][0]["entities_loaded"], 1);
    assert_eq!(payload["total_entities"], 1);
    assert!(payload["commit"]["graph_commit_id"].is_string());
    assert!(payload["commit"]["graph_manifest_version"].is_number());

    let snapshot = parse_stdout_json(&output_success(
        cli()
            .arg("snapshot")
            .arg("--target")
            .arg(graph.path())
            .arg("--branch")
            .arg("feature-load")
            .arg("--json"),
    ));
    assert_eq!(snapshot["graph_branch"], "feature-load");
}

/// `--mode` is required: overwrite is destructive, so the unified `load`
/// has no implicit default.
#[test]
fn local_cli_load_requires_mode_flag() {
    let graph = SystemGraph::loaded();
    let extra = graph.write_jsonl(
        "system-local-load-no-mode.jsonl",
        r#"{"type":"Person","data":{"name":"Zoe","age":33}}"#,
    );

    for check in [false, true] {
        let load = || {
            let mut command = cli();
            command
                .args(["load", "--data"])
                .arg(&extra)
                .arg("--target")
                .arg(graph.path());
            if check {
                command.arg("--check");
            }
            command
        };
        let failure = output_failure(&mut load());
        assert!(
            String::from_utf8_lossy(&failure.stderr).contains("--mode"),
            "clap should demand the missing --mode flag"
        );
        let failure = output_failure(load().args(["--mode", "merge"]));
        let text = String::from_utf8_lossy(&failure.stderr);
        assert!(
            text.contains("replace") && text.contains("upsert"),
            "{text}"
        );
    }
}

#[test]
fn local_cli_export_round_trips_full_branch_graph() {
    let graph = SystemGraph::loaded();

    output_success(
        cli()
            .arg("branch")
            .arg("create")
            .arg("--target")
            .arg(graph.path())
            .arg("--from")
            .arg("main")
            .arg("feature"),
    );

    let feature_data = graph.write_jsonl(
        "system-local-export-feature.jsonl",
        r#"{"type":"Person","data":{"name":"Eve","age":29}}
{"edge":"Knows","from":"Alice","to":"Eve"}"#,
    );
    output_success(
        cli()
            .arg("load")
            .arg("--data")
            .arg(&feature_data)
            .arg("--branch")
            .arg("feature")
            .arg("--mode")
            .arg("insert")
            .arg("--target")
            .arg(graph.path()),
    );

    let exported = stdout_string(&output_success(
        cli()
            .arg("export")
            .arg("--target")
            .arg(graph.path())
            .arg("--branch")
            .arg("feature"),
    ));
    let export_path = graph.write_jsonl("system-local-exported.jsonl", &exported);
    let imported_graph = graph.path().parent().unwrap().join("imported-export.omni");

    output_success(
        cli()
            .arg("init")
            .arg("--schema")
            .arg(fixture("test.pg"))
            .arg(&imported_graph),
    );
    output_success(
        cli()
            .arg("load")
            .arg("--mode")
            .arg("overwrite")
            .arg("--data")
            .arg(&export_path)
            .arg("--target")
            .arg(&imported_graph),
    );

    assert_eq!(
        snapshot_entity_count_at(&imported_graph, "node", "Person"),
        5
    );
    assert_eq!(
        snapshot_entity_count_at(&imported_graph, "node", "Company"),
        2
    );
    assert_eq!(
        snapshot_entity_count_at(&imported_graph, "edge", "Knows"),
        4
    );
    assert_eq!(
        snapshot_entity_count_at(&imported_graph, "edge", "WorksAt"),
        2
    );

    let eve = parse_stdout_json(&output_success(
        cli()
            .arg("query")
            .arg("--target")
            .arg(&imported_graph)
            .arg("--query")
            .arg(fixture("test.gq"))
            .arg("get_person")
            .arg("--params")
            .arg(r#"{"name":"Eve"}"#)
            .arg("--json"),
    ));
    assert_eq!(eve["row_count"], 1);
    assert_eq!(eve["rows"][0]["p.name"], "Eve");

    let friends = parse_stdout_json(&output_success(
        cli()
            .arg("query")
            .arg("--target")
            .arg(&imported_graph)
            .arg("--query")
            .arg(fixture("test.gq"))
            .arg("friends_of")
            .arg("--params")
            .arg(r#"{"name":"Alice"}"#)
            .arg("--json"),
    ));
    assert_eq!(friends["row_count"], 3);
}

#[test]
fn local_cli_s3_end_to_end_init_load_read_flow() {
    let Some(graph_uri) = s3_test_graph_uri("cli-local") else {
        eprintln!("skipping s3 cli test: OMNIGRAPH_S3_TEST_BUCKET is not set");
        return;
    };

    cli_object_store_end_to_end_init_load_read_flow(&graph_uri);
}

#[test]
fn local_cli_azure_end_to_end_init_load_read_flow() {
    let Some(graph_uri) = azure_test_graph_uri("cli-local") else {
        eprintln!("skipping azure cli test: OMNIGRAPH_AZURE_TEST_CONTAINER is not set");
        return;
    };
    cli_object_store_end_to_end_init_load_read_flow(&graph_uri);
}

fn cli_object_store_end_to_end_init_load_read_flow(graph_uri: &str) {
    let temp = tempfile::tempdir().unwrap();
    let query_root = temp.path();
    let query = query_root.join("test.gq");
    fs::copy(fixture("test.gq"), &query).unwrap();

    fs::copy(fixture("test.pg"), temp.path().join("test.pg")).unwrap();
    fs::write(
        temp.path().join("cluster.yaml"),
        format!("version: 1\nstorage: {graph_uri}\ngraphs:\n  knowledge:\n    schema: ./test.pg\n"),
    )
    .unwrap();
    bootstrap_cluster_fixture(temp.path(), graph_uri);
    let server = spawn_server_with_cluster(temp.path());
    output_success(
        cli()
            .current_dir(query_root)
            .arg("load")
            .arg("--mode")
            .arg("overwrite")
            // `--yes` clears the RFC-011 Decision 9 destructive-write
            // confirmation: `--mode overwrite` against a non-local object store
            // target is refused without it.
            .arg("--yes")
            .arg("--data")
            .arg(fixture("test.jsonl"))
            .arg("--target")
            .fixture_target(&server.base_url)
            .args(["--graph", "knowledge"]),
    );

    // The named served target owns cloud access; query files remain cwd-relative.
    let read = parse_stdout_json(&output_success(
        cli()
            .current_dir(query_root)
            .arg("query")
            .arg("--target")
            .fixture_target(&server.base_url)
            .args(["--graph", "knowledge"])
            .arg("--query")
            .arg("test.gq")
            .arg("get_person")
            .arg("--params")
            .arg(r#"{"name":"Alice"}"#)
            .arg("--json"),
    ));
    assert_eq!(read["row_count"], 1);
    assert_eq!(read["rows"][0]["p.name"], "Alice");

    let snapshot = parse_stdout_json(&output_success(
        cli()
            .current_dir(query_root)
            .arg("snapshot")
            .arg("--target")
            .fixture_target(&server.base_url)
            .args(["--graph", "knowledge"])
            .arg("--json"),
    ));
    assert!(snapshot["datasets"].is_array());
}

#[test]
fn local_cli_failed_load_keeps_target_state_unchanged() {
    let graph = SystemGraph::loaded();
    let bad_data = graph.write_jsonl(
        "system-bad-load.jsonl",
        r#"{"edge":"Knows","from":"Alice","to":"Missing"}"#,
    );
    let person_rows_before = snapshot_entity_count(&graph, "node", "Person");
    let knows_rows_before = snapshot_entity_count(&graph, "edge", "Knows");

    let output = output_failure(
        cli()
            .arg("load")
            .arg("--data")
            .arg(&bad_data)
            .arg("--mode")
            .arg("insert")
            .arg("--target")
            .arg(graph.path()),
    );
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("not found") || stderr.contains("Missing"));

    assert_eq!(
        snapshot_entity_count(&graph, "node", "Person"),
        person_rows_before
    );
    assert_eq!(
        snapshot_entity_count(&graph, "edge", "Knows"),
        knows_rows_before
    );
    // Failed loads leave no run record (the run lifecycle has been
    // removed); atomicity is verified above by the unchanged target.
}

#[test]
fn local_cli_failed_change_keeps_target_state_unchanged() {
    let graph = SystemGraph::loaded();
    let mutation_file = add_friend_query(&graph, "system-invalid-change.gq");

    let output = output_failure(
        cli()
            .arg("mutate")
            .arg("--target")
            .arg(graph.path())
            .arg("--query")
            .arg(&mutation_file)
            .arg("--params")
            .arg(r#"{"from":"Alice","to":"Missing"}"#),
    );
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("not found") || stderr.contains("Missing"));

    let friends_payload = parse_stdout_json(&output_success(
        cli()
            .arg("query")
            .arg("--target")
            .arg(graph.path())
            .arg("--query")
            .arg(fixture("test.gq"))
            .arg("friends_of")
            .arg("--params")
            .arg(r#"{"name":"Alice"}"#)
            .arg("--json"),
    ));
    assert_eq!(friends_payload["row_count"], 2);
    // Failed mutations leave no run record (the run lifecycle has been
    // removed); atomicity is verified above by the unchanged target.
}

#[test]
fn local_cli_resolves_relative_query_cwd_relative() {
    // RFC-011: omnigraph.yaml `query.roots` search is gone — a `--query`
    // path is resolved plainly relative to the process cwd. This pins that
    // a bare relative `.gq` filename resolves against `.current_dir`, and
    // that the file actually read is the cwd-local one (a same-named query
    // elsewhere with different columns is never picked up).
    let graph = SystemGraph::loaded();
    let root = graph.path().parent().unwrap();
    let cwd_dir = root.join("cwd");
    let other_dir = root.join("other");
    fs::create_dir_all(&cwd_dir).unwrap();
    fs::create_dir_all(&other_dir).unwrap();

    // The query in the cwd projects (age, name).
    write_query_file(
        &cwd_dir.join("local.gq"),
        r#"
query get_person($name: String) {
    match { $p: Person, $p.name = $name }
    return { $p.age, $p.name }
}
"#,
    );
    // A same-named query elsewhere projects only (name): if cwd-relative
    // resolution regressed and picked this up, the columns assert fails.
    write_query_file(
        &other_dir.join("local.gq"),
        r#"
query get_person($name: String) {
    match { $p: Person, $p.name = $name }
    return { $p.name }
}
"#,
    );

    let payload = parse_stdout_json(&output_success(
        cli()
            .current_dir(&cwd_dir)
            .arg("query")
            .arg("--target")
            .arg(graph.path())
            .arg("--query")
            .arg("local.gq")
            .arg("get_person")
            .arg("--params")
            .arg(r#"{"name":"Alice"}"#)
            .arg("--json"),
    ));
    let columns = payload["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(columns, vec!["p.age", "p.name"]);
    assert_eq!(payload["rows"][0]["p.age"], 30);
    assert_eq!(payload["rows"][0]["p.name"], "Alice");
}

#[test]
fn local_cli_datetime_and_list_types_round_trip_through_load_read_and_change() {
    let temp = tempfile::tempdir().unwrap();
    let graph = graph_path(temp.path());
    let schema = temp.path().join("datatypes.pg");
    let data = temp.path().join("datatypes.jsonl");
    let queries = temp.path().join("datatypes.gq");

    write_query_file(
        &schema,
        r#"
node Task {
    slug: String @key
    title: String
    due_at: DateTime
    tags: [String]
    scores: [I32]?
    active_days: [Date]?
}
"#,
    );
    write_jsonl(
        &data,
        r#"{"type":"Task","data":{"slug":"alpha","title":"Launch prep","due_at":"2026-04-01T08:30:00Z","tags":["launch","priority"],"scores":[1,2],"active_days":["2026-03-30","2026-03-31"]}}
{"type":"Task","data":{"slug":"beta","title":"Archive","due_at":"2026-05-01T12:00:00Z","tags":["backlog"],"scores":[5],"active_days":["2026-04-01"]}}"#,
    );
    write_query_file(
        &queries,
        r#"
query due_with_tag($deadline: DateTime, $tag: String) {
    match { $t: Task, $t.due_at <= $deadline and $tag in $t.tags }
    return { $t.slug, $t.due_at, $t.tags, $t.scores, $t.active_days }
}

query insert_task(
    $slug: String,
    $title: String,
    $due_at: DateTime,
    $tags: [String],
    $scores: [I32],
    $active_days: [Date]
) {
    replace Task {
        slug: $slug,
        title: $title,
        due_at: $due_at,
        tags: $tags,
        scores: $scores,
        active_days: $active_days
    }
}

query update_task(
    $slug: String,
    $due_at: DateTime,
    $tags: [String],
    $scores: [I32],
    $active_days: [Date]
) {
    match { $x: Task, $x.slug = $slug }
    update $x set {
        due_at: $due_at,
        tags: $tags,
        scores: $scores,
        active_days: $active_days
    }
}

query get_task($slug: String) {
    match { $t: Task, $t.slug = $slug }
    return { $t.slug, $t.due_at, $t.tags, $t.scores, $t.active_days }
}
"#,
    );

    output_success(cli().arg("init").arg("--schema").arg(&schema).arg(&graph));
    output_success(
        cli()
            .arg("load")
            .arg("--mode")
            .arg("overwrite")
            .arg("--data")
            .arg(&data)
            .arg("--target")
            .arg(&graph),
    );

    let filtered = parse_stdout_json(&output_success(
        cli()
            .arg("query")
            .arg("--target")
            .arg(&graph)
            .arg("--query")
            .arg(&queries)
            .arg("due_with_tag")
            .arg("--params")
            .arg(r#"{"deadline":"2026-04-02T00:00:00Z","tag":"launch"}"#)
            .arg("--json"),
    ));
    assert_eq!(filtered["row_count"], 1);
    assert_eq!(filtered["rows"][0]["t.slug"], "alpha");
    assert_eq!(filtered["rows"][0]["t.due_at"], "2026-04-01T08:30:00");
    assert_eq!(
        filtered["rows"][0]["t.tags"],
        serde_json::json!(["launch", "priority"])
    );
    assert_eq!(filtered["rows"][0]["t.scores"], serde_json::json!([1, 2]));
    assert_eq!(
        filtered["rows"][0]["t.active_days"],
        serde_json::json!(["2026-03-30", "2026-03-31"])
    );

    let insert_payload = parse_stdout_json(&output_success(
        cli()
            .arg("mutate")
            .arg("--target")
            .arg(&graph)
            .arg("--query")
            .arg(&queries)
            .arg("insert_task")
            .arg("--params")
            .arg(
                r#"{"slug":"gamma","title":"Embed prep","due_at":"2026-04-03T09:15:00Z","tags":["embed","launch"],"scores":[3,8],"active_days":["2026-04-02","2026-04-03"]}"#,
            )
            .arg("--json"),
    ));
    assert_eq!(insert_payload["affected_nodes"], 1);

    let update_payload = parse_stdout_json(&output_success(
        cli()
            .arg("mutate")
            .arg("--target")
            .arg(&graph)
            .arg("--query")
            .arg(&queries)
            .arg("update_task")
            .arg("--params")
            .arg(r#"{"slug":"gamma","due_at":"2026-04-04T10:45:00Z","tags":["embed","released"],"scores":[13,21],"active_days":["2026-04-04","2026-04-05"]}"#)
            .arg("--json"),
    ));
    assert_eq!(update_payload["affected_nodes"], 1);

    let gamma = parse_stdout_json(&output_success(
        cli()
            .arg("query")
            .arg("--target")
            .arg(&graph)
            .arg("--query")
            .arg(&queries)
            .arg("get_task")
            .arg("--params")
            .arg(r#"{"slug":"gamma"}"#)
            .arg("--json"),
    ));
    assert_eq!(gamma["row_count"], 1);
    assert_eq!(gamma["rows"][0]["t.slug"], "gamma");
    assert_eq!(gamma["rows"][0]["t.due_at"], "2026-04-04T10:45:00");
    assert_eq!(
        gamma["rows"][0]["t.tags"],
        serde_json::json!(["embed", "released"])
    );
    assert_eq!(gamma["rows"][0]["t.scores"], serde_json::json!([13, 21]));
    assert_eq!(
        gamma["rows"][0]["t.active_days"],
        serde_json::json!(["2026-04-04", "2026-04-05"])
    );
}

#[test]
#[ignore = "requires GEMINI_API_KEY and network access"]
fn local_cli_real_gemini_string_nearest_query_returns_expected_match() {
    let temp = tempfile::tempdir().unwrap();
    let graph = graph_path(temp.path());
    let schema = temp.path().join("gemini.pg");
    let data = temp.path().join("gemini.jsonl");
    let queries = temp.path().join("gemini.gq");

    write_query_file(
        &schema,
        r#"
node Doc {
    slug: String @key
    title: String
    embedding: Vector(4) @index
}
"#,
    );

    let alpha = embed_text_with_gemini("alpha", 4);
    let beta = embed_text_with_gemini("beta", 4);
    let gamma = embed_text_with_gemini("gamma", 4);
    write_jsonl(
        &data,
        &format!(
            r#"{{"type":"Doc","data":{{"slug":"alpha-doc","title":"alpha","embedding":[{}]}}}}
{{"type":"Doc","data":{{"slug":"beta-doc","title":"beta","embedding":[{}]}}}}
{{"type":"Doc","data":{{"slug":"gamma-doc","title":"gamma","embedding":[{}]}}}}"#,
            format_vector(&alpha),
            format_vector(&beta),
            format_vector(&gamma),
        ),
    );
    write_query_file(
        &queries,
        r#"
query vector_search($q: String) {
    match { let $pop = { match { $d: Doc } return { $d } }, from nearest($pop, $d.embedding, $q, k: 3) as $distance }
    return { $d.slug, $d.title }
    order { $distance }
    limit 3
}
"#,
    );

    output_success(cli().arg("init").arg("--schema").arg(&schema).arg(&graph));
    output_success(
        cli()
            .arg("load")
            .arg("--mode")
            .arg("overwrite")
            .arg("--data")
            .arg(&data)
            .arg("--target")
            .arg(&graph),
    );

    let result = parse_stdout_json(&output_success(
        cli()
            // Stored vectors above were produced with gemini-embedding-2-preview;
            // pin the query-time embedder to the same provider/model so the
            // auto-embedded `$q` lands in the same vector space.
            .env("OMNIGRAPH_EMBED_PROVIDER", "gemini")
            .env("OMNIGRAPH_EMBED_MODEL", "gemini-embedding-2-preview")
            .arg("query")
            .arg("--target")
            .arg(&graph)
            .arg("--query")
            .arg(&queries)
            .arg("vector_search")
            .arg("--params")
            .arg(r#"{"q":"alpha"}"#)
            .arg("--json"),
    ));

    assert_eq!(result["row_count"], 3);
    assert_eq!(result["rows"][0]["d.slug"], "alpha-doc");
}

// The publisher CAS conflict shape is verified end-to-end at the engine
// level in
// `crates/omnigraph/tests/writes.rs::concurrent_writers_one_succeeds_one_gets_expected_version_mismatch`
// and at the HTTP boundary in
// `crates/omnigraph-server/tests/server.rs::change_conflict_returns_manifest_conflict_409`.
// A CLI-level race would be timing-dependent; with direct-publish the
// surface is the same engine path the unit test already covers.

#[test]
fn local_cli_policy_tooling_is_end_to_end() {
    // RFC-011: the read-only policy CLI surfaces source the bundle from a
    // cluster's applied policies (`--target <dir>` + `--graph <id>`), not
    // from an omnigraph.yaml `graphs:` map. These don't mutate the graph;
    // they parse and evaluate the effective bundle bound to the graph.
    let cluster = converged_loaded_cluster("knowledge", Some(POLICY_E2E_YAML));
    // `policy test` has no per-bundle tests file in the cluster model, so
    // the cases are supplied explicitly via `--tests`.
    let tests_file = cluster.path().join("policy.tests.yaml");
    fs::write(&tests_file, POLICY_E2E_TESTS_YAML).unwrap();

    let validate = output_success(
        cli()
            .arg("policy")
            .arg("validate")
            .arg("--target")
            .arg(cluster.path())
            .arg("--graph")
            .arg("knowledge"),
    );
    assert!(stdout_string(&validate).contains("policy valid:"));

    let tests = output_success(
        cli()
            .arg("policy")
            .arg("test")
            .arg("--target")
            .arg(cluster.path())
            .arg("--graph")
            .arg("knowledge")
            .arg("--tests")
            .arg(&tests_file),
    );
    assert!(stdout_string(&tests).contains("policy tests passed: 2 cases"));

    let explain = output_success(
        cli()
            .arg("policy")
            .arg("explain")
            .arg("--target")
            .arg(cluster.path())
            .arg("--graph")
            .arg("knowledge")
            .arg("--actor")
            .arg("act-bruno")
            .arg("--action")
            .arg("change")
            .arg("--branch")
            .arg("main"),
    );
    let explain_stdout = stdout_string(&explain);
    assert!(explain_stdout.contains("decision: deny"));
    assert!(explain_stdout.contains("branch: main"));
}

const MAINTAIN_POLICY_YAML: &str = r#"
version: 1
groups:
  operators: [act-ragnor]
rules:
  - id: operators-maintain
    allow:
      actors: { group: operators }
      actions: [maintain, read]
      branch_scope: any
"#;

/// `optimize` against a server target runs a recorded operation: it prints
/// the id it minted, waits for the terminal record, observes a submitted
/// operation by id, answers `unknown` with exit 2, and returns after
/// acceptance with `--no-wait`. A direct target refuses the served flags.
#[test]
fn local_cli_optimize_runs_a_recorded_operation() {
    if skip_system_e2e("local_cli_optimize_runs_a_recorded_operation") {
        return;
    }
    let cluster = converged_loaded_cluster("knowledge", Some(MAINTAIN_POLICY_YAML));
    let server = spawn_server_with_cluster_env(
        cluster.path(),
        &[
            ("OMNIGRAPH_SERVER_BEARER_TOKENS_JSON", POLICY_TOKENS_JSON),
            ("OMNIGRAPH_OPERATION_ROUTES", "true"),
        ],
    );
    let optimize = |extra: &[&str]| {
        let mut command = cli();
        command
            .envs(server.credential("ragnor-tok"))
            .arg("optimize")
            .arg("--target")
            .fixture_target(&server.base_url)
            .arg("--graph")
            .arg("knowledge")
            .arg("--json");
        command.args(extra);
        command.output().unwrap()
    };

    let run = optimize(&["--timeout", "60s"]);
    assert_eq!(run.status.code(), Some(0), "{run:?}");
    let record = parse_stdout_json(&run);
    assert_eq!(record["operation"]["state"], "succeeded", "{record}");
    let stderr = String::from_utf8_lossy(&run.stderr);
    let id = stderr
        .lines()
        .find_map(|line| line.strip_prefix("operation id: "))
        .unwrap_or_else(|| panic!("the id is printed before the request: {stderr}"))
        .to_string();
    assert_eq!(record["operation"]["operation_id"], id.as_str());

    let observed = optimize(&["--operation", &id]);
    assert_eq!(observed.status.code(), Some(0), "{observed:?}");
    assert_eq!(
        parse_stdout_json(&observed)["operation"],
        record["operation"]
    );

    let unknown = optimize(&["--operation", "01JC0000000000000000000009"]);
    assert_eq!(unknown.status.code(), Some(2), "{unknown:?}");
    assert!(
        String::from_utf8_lossy(&unknown.stderr).contains("holds no record"),
        "{unknown:?}"
    );

    let accepted = optimize(&["--no-wait"]);
    assert_eq!(accepted.status.code(), Some(0), "{accepted:?}");
    assert_eq!(parse_stdout_json(&accepted)["lookup"], "found");

    // An observation takes no request field: the operation ran with what it
    // was submitted with, so a table list or a gate hold beside `--operation`
    // is refused instead of ignored. The server keeps the resume position,
    // so a start position is refused too. Each exits 1: nothing ran.
    for (extra, message) in [
        (
            vec!["--operation", id.as_str(), "--datasets", "node:Person"],
            "observes an existing operation",
        ),
        (
            vec!["--operation", id.as_str(), "--max-gate-hold", "30s"],
            "observes an existing operation",
        ),
        (
            vec!["--start-at", "node:Person"],
            "applies to a direct target only",
        ),
    ] {
        let refused = optimize(&extra);
        assert_eq!(refused.status.code(), Some(1), "{extra:?}: {refused:?}");
        assert!(
            String::from_utf8_lossy(&refused.stderr).contains(message),
            "{extra:?}: {refused:?}"
        );
        assert!(refused.stdout.is_empty(), "{extra:?}: {refused:?}");
    }

    let direct = cli()
        .arg("optimize")
        .arg("--target")
        .arg(applied_graph_path(cluster.path(), "knowledge"))
        .arg("--no-wait")
        .output()
        .unwrap();
    assert!(!direct.status.success(), "{direct:?}");
    assert!(
        String::from_utf8_lossy(&direct.stderr).contains("apply to a server target only"),
        "{direct:?}"
    );
}

/// Token→actor map for the served-policy tests: the bearer tokens the
/// cluster server resolves to `act-bruno` / `act-ragnor`.
const POLICY_TOKENS_JSON: &str = r#"{"act-bruno":"bruno-tok","act-ragnor":"ragnor-tok"}"#;

#[test]
fn local_cli_change_enforces_engine_layer_policy() {
    // RFC-011: a CLI direct-store write carries NO policy — policy lives in
    // the cluster/server. So engine-layer policy on a direct write no longer
    // exists; this test asserts the faithful migration: the SERVER enforces
    // the bundle bound to the served graph, addressed via `--target --graph`
    // with a bearer token that resolves to the actor.
    //
    // Three cases, each discriminating:
    //
    // 1. No token → the server refuses (401, unauthenticated). The old
    //    embedded "no actor" footgun does not apply to the served path
    //    (the actor comes from the token), so this replaces it.
    // 2. bruno token, change on protected main → Cedar denies (bruno can
    //    change unprotected branches; main is protected). Non-zero exit,
    //    "denied" surfaced from the server error body.
    // 3. ragnor token, change on main → Cedar permits (admins-write). Write
    //    succeeds and the inserted row is readable.
    if skip_system_e2e("local_cli_change_enforces_engine_layer_policy") {
        return;
    }
    let cluster = converged_loaded_cluster("knowledge", Some(POLICY_E2E_YAML));
    let server = spawn_server_with_cluster_env(
        cluster.path(),
        &[("OMNIGRAPH_SERVER_BEARER_TOKENS_JSON", POLICY_TOKENS_JSON)],
    );
    let insert =
        "query add($name: String, $age: I32) { replace Person { name: $name, age: $age } }";
    let before = served_policy_state(&server);

    // Case 1: no token → the server refuses before any policy check.
    let no_token = cli()
        .arg("mutate")
        .arg("--target")
        .fixture_target(&server.base_url)
        .arg("--graph")
        .arg("knowledge")
        .arg("-e")
        .arg(insert)
        .arg("--params")
        .arg(r#"{"name":"NoTokenPerson","age":1}"#)
        .arg("--json")
        .output()
        .unwrap();
    assert!(
        !no_token.status.success(),
        "unauthenticated served write must be refused: {no_token:?}"
    );

    // Case 2: bruno token against protected main → denied by the server.
    let denied = cli()
        .envs(server.credential("bruno-tok"))
        .arg("mutate")
        .arg("--target")
        .fixture_target(&server.base_url)
        .arg("--graph")
        .arg("knowledge")
        .arg("-e")
        .arg(insert)
        .arg("--params")
        .arg(r#"{"name":"BrunoOnMain","age":2}"#)
        .arg("--json")
        .output()
        .unwrap();
    assert!(!denied.status.success(), "bruno/main must be denied");
    let refusal = parse_stdout_json(&denied);
    assert_eq!(refusal["code"], "forbidden");
    assert!(
        refusal["error"].as_str().unwrap().contains("denied"),
        "expected a policy denial for bruno/main: {refusal}"
    );
    assert_eq!(served_policy_state(&server), before);

    // Case 3: ragnor token against main → permitted by admins-write.
    let allowed = parse_stdout_json(&output_success(
        cli()
            .envs(server.credential("ragnor-tok"))
            .arg("mutate")
            .arg("--target")
            .fixture_target(&server.base_url)
            .arg("--graph")
            .arg("knowledge")
            .arg("-e")
            .arg(insert)
            .arg("--params")
            .arg(r#"{"name":"RagnorOnMain","age":3}"#)
            .arg("--json"),
    ));
    assert_eq!(allowed["branch"], "main");
    assert_eq!(allowed["affected_nodes"], 1);
    assert_eq!(allowed["actor_id"], "act-ragnor");

    // Verify the row landed — proves the write actually committed, not
    // just that enforce returned Ok and silently dropped the work. The read
    // uses the bruno token: POLICY_E2E_YAML grants `read` to the `team`
    // group (bruno), while admins (ragnor) get write-only rules.
    let verify = parse_stdout_json(&output_success(
        cli()
            .envs(server.credential("bruno-tok"))
            .arg("query")
            .arg("--target")
            .fixture_target(&server.base_url)
            .arg("--graph")
            .arg("knowledge")
            .arg("--query")
            .arg(fixture("test.gq"))
            .arg("get_person")
            .arg("--params")
            .arg(r#"{"name":"RagnorOnMain"}"#)
            .arg("--json"),
    ));
    assert_eq!(verify["row_count"], 1);
    assert_eq!(verify["rows"][0]["p.name"], "RagnorOnMain");
}

#[test]
fn local_cli_direct_store_write_is_unpoliced_regardless_of_actor() {
    // RFC-011: a direct (`--target`) write carries no Cedar policy at all —
    // policy lives in the cluster/server. So a write that the SERVED path
    // would deny (bruno changing protected main) succeeds on the direct
    // path, regardless of the actor. This is the faithful replacement for
    // the obsolete `..._positional_uri_does_not_inherit_default_graph_policy`
    // premise: a positional/`--target` address has no policy to inherit.
    let graph = SystemGraph::loaded();
    let mutation_file = insert_person_query(&graph, "system-local-policy-direct.gq");

    let allowed = parse_stdout_json(&output_success(
        cli()
            .arg("--as")
            .arg("act-bruno")
            .arg("mutate")
            .arg("--target")
            .arg(graph.path())
            .arg("--query")
            .arg(&mutation_file)
            .arg("--params")
            .arg(r#"{"name":"DirectStoreBruno","age":4}"#)
            .arg("--json"),
    ));
    assert_eq!(allowed["branch"], "main");
    assert_eq!(allowed["affected_nodes"], 1);
    assert_eq!(allowed["actor_id"], "act-bruno");
}

// ─── CLI×writer matrix ────────────────────────────────────────────────────
//
// The change writer is covered above by `local_cli_change_enforces_engine_layer_policy`.
// These tests extend the engine-layer-policy assertion to the other 6
// writers, asserting each `omnigraph <writer> --as <actor>` invocation
// reaches the corresponding `_as` method and Cedar evaluates correctly.
// One denied case (`--as act-bruno`) + one allowed case (`--as act-ragnor`
// via the `admins-*` rules) per writer; the no-actor footgun is already
// proved by the change-writer test and applies identically to every
// other `_as` variant.

#[test]
fn local_cli_load_enforces_engine_layer_policy() {
    // RFC-011 served re-point: the server enforces the graph-bound bundle on
    // a remote load. A load into protected main is a `change`: bruno
    // (team-write-unprotected) is denied, ragnor (admins-write) is allowed.
    if skip_system_e2e("local_cli_load_enforces_engine_layer_policy") {
        return;
    }
    let cluster = converged_loaded_cluster("knowledge", Some(POLICY_E2E_YAML));
    let server = spawn_server_with_cluster_env(
        cluster.path(),
        &[("OMNIGRAPH_SERVER_BEARER_TOKENS_JSON", POLICY_TOKENS_JSON)],
    );
    let before = served_policy_state(&server);
    let temp = tempfile::tempdir().unwrap();
    let data = temp.path().join("policy-load.jsonl");
    // The seeded graph (test.jsonl) has Knows/WorksAt edges over its Persons, so a
    // per-table overwrite must be self-consistent: replacing node:Person also
    // replaces the edge datasets that referenced the old Persons, or the retained
    // edges would strand against the new node image (a loud OrphanEdge). The data
    // is incidental to this policy test; it just has to commit cleanly for the
    // allowed actor. WorksAt points at Acme, a Company the overwrite retains.
    fs::write(
        &data,
        "{\"type\":\"Person\",\"data\":{\"name\":\"LoadPolicy\",\"age\":11}}\n\
         {\"edge\":\"Knows\",\"from\":\"LoadPolicy\",\"to\":\"LoadPolicy\"}\n\
         {\"edge\":\"WorksAt\",\"from\":\"LoadPolicy\",\"to\":\"Acme\"}\n",
    )
    .unwrap();

    // act-bruno: change-on-protected is denied (team-write-unprotected only).
    let denied = cli()
        .envs(server.credential("bruno-tok"))
        .arg("load")
        .arg("--mode")
        .arg("overwrite")
        // `--yes` clears the RFC-011 Decision 9 destructive-write confirmation
        // so the policy check (not the confirmation refusal) is what denies.
        .arg("--yes")
        .arg("--target")
        .fixture_target(&server.base_url)
        .arg("--graph")
        .arg("knowledge")
        .arg("--data")
        .arg(&data)
        .arg("--json")
        .output()
        .unwrap();
    assert!(!denied.status.success(), "bruno/main load must be denied");
    let refusal = parse_stdout_json(&denied);
    assert_eq!(refusal["code"], "forbidden");
    assert!(
        refusal["error"].as_str().unwrap().contains("denied"),
        "expected a policy denial for bruno/main load: {refusal}"
    );
    assert_eq!(served_policy_state(&server), before);

    // act-ragnor: admins-write rule permits change anywhere.
    let allowed = parse_stdout_json(&output_success(
        cli()
            .envs(server.credential("ragnor-tok"))
            .arg("load")
            .arg("--mode")
            .arg("overwrite")
            .arg("--yes")
            .arg("--target")
            .fixture_target(&server.base_url)
            .arg("--graph")
            .arg("knowledge")
            .arg("--data")
            .arg(&data)
            .arg("--json"),
    ));
    assert_eq!(allowed["branch"], "main");
    assert!(allowed["total_entities"].as_u64().unwrap() >= 1);
}

#[test]
fn local_cli_ingest_enforces_engine_layer_policy() {
    // RFC-011 served re-point: ingest into a new branch requires both
    // BranchCreate and Change. Bruno has change-unprotected only (no
    // branch-ops) — either gate denies. Ragnor has admins-write +
    // admins-branch-ops — both fire as ingest creates the branch + loads.
    if skip_system_e2e("local_cli_ingest_enforces_engine_layer_policy") {
        return;
    }
    let cluster = converged_loaded_cluster("knowledge", Some(POLICY_E2E_YAML));
    let server = spawn_server_with_cluster_env(
        cluster.path(),
        &[("OMNIGRAPH_SERVER_BEARER_TOKENS_JSON", POLICY_TOKENS_JSON)],
    );
    let before = served_policy_state(&server);
    let temp = tempfile::tempdir().unwrap();
    let data = temp.path().join("policy-ingest.jsonl");
    fs::write(
        &data,
        r#"{"type":"Person","data":{"name":"IngestPolicy","age":12}}"#,
    )
    .unwrap();

    let denied = cli()
        .envs(server.credential("bruno-tok"))
        .arg("load")
        .arg("--mode")
        .arg("replace")
        .arg("--target")
        .fixture_target(&server.base_url)
        .arg("--graph")
        .arg("knowledge")
        .arg("--data")
        .arg(&data)
        .arg("--branch")
        .arg("policy-ingest-feature")
        .arg("--from")
        .arg("main")
        .arg("--json")
        .output()
        .unwrap();
    assert!(!denied.status.success(), "bruno ingest must be denied");
    let refusal = parse_stdout_json(&denied);
    assert_eq!(refusal["code"], "forbidden");
    assert!(
        refusal["error"].as_str().unwrap().contains("denied"),
        "expected a policy denial for bruno ingest: {refusal}"
    );
    assert_eq!(served_policy_state(&server), before);

    let allowed = parse_stdout_json(&output_success(
        cli()
            .envs(server.credential("ragnor-tok"))
            .arg("load")
            .arg("--mode")
            .arg("replace")
            .arg("--target")
            .fixture_target(&server.base_url)
            .arg("--graph")
            .arg("knowledge")
            .arg("--data")
            .arg(&data)
            .arg("--branch")
            .arg("policy-ingest-feature")
            .arg("--from")
            .arg("main")
            .arg("--json"),
    ));
    assert_eq!(allowed["branch"], "policy-ingest-feature");
    assert_eq!(allowed["branch_created"], true);
}

#[test]
fn local_cli_branch_create_enforces_engine_layer_policy() {
    // RFC-011 served re-point: bruno has no branch-ops rule → denied;
    // ragnor has admins-branch-ops → allowed.
    if skip_system_e2e("local_cli_branch_create_enforces_engine_layer_policy") {
        return;
    }
    let cluster = converged_loaded_cluster("knowledge", Some(POLICY_E2E_YAML));
    let server = spawn_server_with_cluster_env(
        cluster.path(),
        &[("OMNIGRAPH_SERVER_BEARER_TOKENS_JSON", POLICY_TOKENS_JSON)],
    );

    let denied = cli()
        .envs(server.credential("bruno-tok"))
        .arg("branch")
        .arg("create")
        .arg("--target")
        .fixture_target(&server.base_url)
        .arg("--graph")
        .arg("knowledge")
        .arg("--from")
        .arg("main")
        .arg("bruno-feature")
        .output()
        .unwrap();
    assert!(
        !denied.status.success(),
        "bruno branch create must be denied"
    );
    let stderr = String::from_utf8_lossy(&denied.stderr);
    assert!(
        stderr.contains("denied"),
        "expected 'denied' for bruno branch create, got: {stderr}"
    );

    output_success(
        cli()
            .envs(server.credential("ragnor-tok"))
            .arg("branch")
            .arg("create")
            .arg("--target")
            .fixture_target(&server.base_url)
            .arg("--graph")
            .arg("knowledge")
            .arg("--from")
            .arg("main")
            .arg("ragnor-feature"),
    );
}

#[test]
fn local_cli_branch_delete_enforces_engine_layer_policy() {
    // RFC-011 served re-point: bruno has no branch-ops rule → denied;
    // ragnor has admins-branch-ops → allowed.
    if skip_system_e2e("local_cli_branch_delete_enforces_engine_layer_policy") {
        return;
    }
    let cluster = converged_loaded_cluster("knowledge", Some(POLICY_E2E_YAML));
    let server = spawn_server_with_cluster_env(
        cluster.path(),
        &[("OMNIGRAPH_SERVER_BEARER_TOKENS_JSON", POLICY_TOKENS_JSON)],
    );

    // Pre-create the branch as ragnor so there's something to delete.
    output_success(
        cli()
            .envs(server.credential("ragnor-tok"))
            .arg("branch")
            .arg("create")
            .arg("--target")
            .fixture_target(&server.base_url)
            .arg("--graph")
            .arg("knowledge")
            .arg("--from")
            .arg("main")
            .arg("doomed"),
    );

    // `--yes` clears the RFC-011 Decision 9 destructive-write confirmation so
    // the policy check (not the confirmation refusal) is what denies.
    let denied = cli()
        .envs(server.credential("bruno-tok"))
        .arg("branch")
        .arg("delete")
        .arg("--yes")
        .arg("--target")
        .fixture_target(&server.base_url)
        .arg("--graph")
        .arg("knowledge")
        .arg("doomed")
        .output()
        .unwrap();
    assert!(
        !denied.status.success(),
        "bruno branch delete must be denied"
    );
    let stderr = String::from_utf8_lossy(&denied.stderr);
    assert!(
        stderr.contains("denied"),
        "expected 'denied' for bruno branch delete, got: {stderr}"
    );

    output_success(
        cli()
            .envs(server.credential("ragnor-tok"))
            .arg("branch")
            .arg("delete")
            .arg("--yes")
            .arg("--target")
            .fixture_target(&server.base_url)
            .arg("--graph")
            .arg("knowledge")
            .arg("doomed"),
    );
}

#[test]
fn local_cli_branch_merge_enforces_engine_layer_policy() {
    // RFC-011 served re-point: merging into protected main needs
    // branch_merge with target_branch_scope protected. bruno has no such
    // rule → denied; ragnor has admins-promote → allowed.
    if skip_system_e2e("local_cli_branch_merge_enforces_engine_layer_policy") {
        return;
    }
    let cluster = converged_loaded_cluster("knowledge", Some(POLICY_E2E_YAML));
    let server = spawn_server_with_cluster_env(
        cluster.path(),
        &[("OMNIGRAPH_SERVER_BEARER_TOKENS_JSON", POLICY_TOKENS_JSON)],
    );

    // Pre-create a feature branch as ragnor (admins-branch-ops covers it).
    output_success(
        cli()
            .envs(server.credential("ragnor-tok"))
            .arg("branch")
            .arg("create")
            .arg("--target")
            .fixture_target(&server.base_url)
            .arg("--graph")
            .arg("knowledge")
            .arg("--from")
            .arg("main")
            .arg("merge-feature"),
    );

    let denied = cli()
        .envs(server.credential("bruno-tok"))
        .arg("branch")
        .arg("merge")
        .arg("--target")
        .fixture_target(&server.base_url)
        .arg("--graph")
        .arg("knowledge")
        .arg("merge-feature")
        .arg("--into")
        .arg("main")
        .output()
        .unwrap();
    assert!(
        !denied.status.success(),
        "bruno branch merge must be denied"
    );
    let stderr = String::from_utf8_lossy(&denied.stderr);
    assert!(
        stderr.contains("denied"),
        "expected 'denied' for bruno branch merge, got: {stderr}"
    );

    output_success(
        cli()
            .envs(server.credential("ragnor-tok"))
            .arg("branch")
            .arg("merge")
            .arg("--target")
            .fixture_target(&server.base_url)
            .arg("--graph")
            .arg("knowledge")
            .arg("merge-feature")
            .arg("--into")
            .arg("main"),
    );
}

// Version 1 deliberately rejects config-level actors. Direct writes identify
// their actor through --as; a rejected legacy config must not publish a commit.
#[test]
fn local_cli_actor_from_config_is_refused_without_writing() {
    let graph = SystemGraph::loaded();
    let home = tempfile::tempdir().unwrap();
    fs::write(
        home.path().join("config.yaml"),
        "version: 1\noperator:\n  actor: act-ragnor\n",
    )
    .unwrap();
    let before = resolved_snapshot_id(graph.path(), "main");
    let mutation_file = insert_person_query(&graph, "system-local-cli-actor.gq");
    for extra in [vec![], vec!["--as", "act-bruno"]] {
        let output = output_failure(
            cli()
                .env("OMNIGRAPH_HOME", home.path())
                .args(extra)
                .arg("mutate")
                .arg("--target")
                .arg(graph.path())
                .arg("--query")
                .arg(&mutation_file)
                .args([
                    "--params",
                    r#"{"name":"ConfigActorEve","age":18}"#,
                    "--json",
                ]),
        );
        let diagnostic = format!(
            "{}{}",
            stdout_string(&output),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(diagnostic.contains("operator"), "{diagnostic}");
        assert_eq!(resolved_snapshot_id(graph.path(), "main"), before);
    }
}

#[test]
fn local_cli_actor_flag_records_explicit_actor() {
    let graph = SystemGraph::loaded();
    let home = tempfile::tempdir().unwrap();
    fs::write(home.path().join("config.yaml"), "version: 1\n").unwrap();
    let mutation_file = insert_person_query(&graph, "system-local-cli-actor-explicit.gq");
    let result = parse_stdout_json(&output_success(
        cli()
            .env("OMNIGRAPH_HOME", home.path())
            .args(["--as", "act-bruno", "mutate"])
            .arg("--target")
            .arg(graph.path())
            .arg("--query")
            .arg(&mutation_file)
            .args(["--params", r#"{"name":"ExplicitEve","age":19}"#, "--json"]),
    ));
    assert_eq!(result["affected_nodes"], 1);
    assert_eq!(result["actor_id"], "act-bruno");
}

/// "Applied means serving" (ADR 0005): converge a cluster with the
/// CLI, boot the real omnigraph-server binary with --cluster, and serve the
/// applied stored query over HTTP with zero omnigraph.yaml involvement.
#[test]
fn local_cluster_apply_then_server_boots_from_cluster_state() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(
        temp.path().join("people.pg"),
        "\nnode Person {\n  name: String @key\n}\n",
    )
    .unwrap();
    std::fs::write(
        temp.path().join("people.gq"),
        "\nquery find_person($name: String) {\n  match { $p: Person, $p.name = $name }\n  return { $p.name }\n}\n",
    )
    .unwrap();
    std::fs::write(
        temp.path().join("cluster.yaml"),
        r#"
version: 1
graphs:
  knowledge:
    schema: ./people.pg
    queries:
      find_person:
        file: ./people.gq
"#,
    )
    .unwrap();
    let output = cli()
        .args(["--target"])
        .arg(temp.path())
        .args(["cluster", "apply", "--config"])
        .arg(temp.path())
        .arg("--json")
        .output()
        .unwrap();
    assert!(output.status.success(), "cluster apply failed: {output:?}");
    unlock_cluster_fixture(temp.path());
    // Seed a row through the graph plane so the stored query has data.
    let data = temp.path().join("seed.jsonl");
    std::fs::write(&data, "{\"type\":\"Person\",\"data\":{\"name\":\"Ada\"}}\n").unwrap();
    let output = cli()
        .arg("load")
        .arg("--mode")
        .arg("overwrite")
        .arg("--data")
        .arg(&data)
        .arg("--target")
        .arg(applied_graph_path(temp.path(), "knowledge"))
        .output()
        .unwrap();
    assert!(output.status.success(), "graph load failed");
    unlock_cluster_fixture(temp.path());

    let server = spawn_server_with_cluster(temp.path());
    let client = graph_http_client();
    let queries: serde_json::Value = client
        .get(format!("{}/graphs/knowledge/queries", server.base_url))
        .send()
        .unwrap()
        .json()
        .unwrap();
    assert!(
        queries["queries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|q| q["name"] == "find_person"),
        "{queries}"
    );
    let response = client
        .post(format!(
            "{}/graphs/knowledge/queries/find_person",
            server.base_url
        ))
        .json(&serde_json::json!({"expect_mutation": false, "params": {"name": "Ada"}}))
        .send()
        .unwrap();
    assert!(response.status().is_success(), "{:?}", response.status());
    let body: serde_json::Value = response.json().unwrap();
    assert!(body.to_string().contains("Ada"), "{body}");
}

/// An applied empty cluster is a serving revision, not a fabricated default
/// graph. Exercise both config-directory and config-free process boot.
#[test]
fn local_applied_empty_cluster_serves_exact_witness_and_empty_inventory() {
    use sha2::{Digest, Sha256};

    let temp = tempfile::tempdir().unwrap();
    fs::write(temp.path().join("server.policy.yaml"),
        "version: 1\ngroups:\n  admins: [act-admin]\nrules:\n  - id: list\n    allow:\n      actors: { group: admins }\n      actions: [graph_list]\n").unwrap();
    fs::write(temp.path().join("cluster.yaml"),
        "version: 1\ngraphs: {}\npolicies:\n  server:\n    file: ./server.policy.yaml\n    applies_to: [cluster]\n").unwrap();
    let applied = cluster_cli(temp.path(), &["apply"]);
    assert_eq!(applied["result"]["converged"], true, "{applied}");
    let state_path = temp.path().join("__cluster/state.json");
    let mut ledger: Value = serde_json::from_slice(&fs::read(&state_path).unwrap()).unwrap();
    assert!(ledger["state_revision"].as_u64().unwrap() > 0);
    let storage_root = std::path::PathBuf::from(format!(
        "file://{}",
        fs::canonicalize(temp.path()).unwrap().display()
    ));
    // Desired graph contents are not serving authority until applied.
    fs::write(
        temp.path().join("cluster.yaml"),
        "version: 1\ngraphs:\n  future:\n    schema: ./missing.pg\n",
    )
    .unwrap();
    for source in [temp.path(), storage_root.as_path()] {
        let server = spawn_server_with_cluster_env(
            source,
            &[
                (
                    "OMNIGRAPH_SERVER_BEARER_TOKENS_JSON",
                    r#"{"act-admin":"admin-token","act-denied":"denied-token"}"#,
                ),
                ("OMNIGRAPH_REQUIRE_ALL_GRAPHS", "true"),
            ],
        );
        let lock: Value = serde_json::from_slice(
            &fs::read(temp.path().join(omnigraph_cluster::CLUSTER_LOCK_FILE)).unwrap(),
        )
        .unwrap();
        let lock_id = lock["lock_id"].as_str().unwrap();
        let previous = &ledger["admission_stamp"];
        assert_ne!(previous["lock_id"], lock_id);
        let generation = previous["generation"].as_u64().unwrap() + 1;
        ledger["admission_stamp"] =
            serde_json::json!({"lock_id": lock_id, "generation": generation});
        let served_bytes = fs::read(&state_path).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&served_bytes).unwrap(),
            ledger
        );
        let state_cas = format!("sha256:{:x}", Sha256::digest(&served_bytes));

        let client = graph_http_client();
        let ready: Value = client
            .get(format!("{}/readyz", server.base_url))
            .send()
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .unwrap();
        assert_eq!(ready["ready"], true, "{ready}");
        assert_eq!(ready["status"], "serving");
        assert_eq!(
            ready["booted_serving_digest"],
            ledger["applied_revision"]["config_digest"]
        );
        assert_eq!(ready["state_revision"], ledger["state_revision"]);
        assert_eq!(ready["state_cas"], state_cas);
        assert_eq!(ready["served_graph_count"], 0);
        assert_eq!(ready["ready_graph_count"], 0);
        assert_eq!(ready["blocked_graph_count"], 0);
        let inventory = format!("{}/graphs", server.base_url);
        assert_eq!(
            client.get(&inventory).send().unwrap().status().as_u16(),
            401
        );
        assert_eq!(
            client
                .get(&inventory)
                .bearer_auth("denied-token")
                .send()
                .unwrap()
                .status()
                .as_u16(),
            403
        );
        let listed: Value = client
            .get(&inventory)
            .bearer_auth("admin-token")
            .send()
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .unwrap();
        assert_eq!(listed["graphs"], serde_json::json!([]));
        // The existing wire format omits the optional empty quarantine list.
        assert!(listed.get("quarantined").is_none(), "{listed}");
        let absent = client
            .post(format!("{}/graphs/future/query", server.base_url))
            .bearer_auth("admin-token")
            .json(&serde_json::json!({"query": "query q() { return { 1 } }"}))
            .send()
            .unwrap();
        assert_eq!(absent.status().as_u16(), 404);
        assert!(!temp.path().join("graphs").exists());
        assert_eq!(fs::read(&state_path).unwrap(), served_bytes);
        drop(server);
        unlock_cluster_fixture(temp.path());
    }
}

// ---- Comprehensive full-cycle cluster e2e ----

/// Run a `cluster` subcommand and return its JSON output. Deliberately does
/// NOT assert a zero exit code: deployment refusals emit structured diagnostics
/// and a nonzero exit. Successful direct apply explicitly hands off its exact
/// fixture lock after the local child process has exited.
/// Commands where failure is never expected must assert on those fields
/// (every call here checks `ok` or `converged`) or use `cli()` directly with
/// `status.success()`.
fn cluster_cli(dir: &std::path::Path, args: &[&str]) -> serde_json::Value {
    let mut command = cli();
    command.arg("cluster");
    for arg in args {
        command.arg(arg);
    }
    if matches!(
        args.first(),
        Some(&"plan" | &"apply" | &"observe" | &"validate")
    ) {
        command.arg("--config").arg(dir);
    }
    if args.first() != Some(&"validate") {
        command.arg("--target").arg(dir);
    }
    let output = command.arg("--json").output().unwrap();
    if args.first() == Some(&"apply") && output.status.success() {
        unlock_cluster_fixture(dir);
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    serde_json::from_str(stdout.trim()).unwrap_or_else(|err| {
        panic!(
            "cluster {args:?} produced unparseable output ({err}): stdout={stdout} stderr={}",
            String::from_utf8_lossy(&output.stderr)
        )
    })
}

fn write_two_graph_cluster(dir: &std::path::Path) {
    std::fs::write(
        dir.join("people.pg"),
        "\nnode Person {\n  name: String @key\n}\n",
    )
    .unwrap();
    std::fs::write(
        dir.join("services.pg"),
        "\nnode Service {\n  name: String @key\n}\n",
    )
    .unwrap();
    std::fs::write(
        dir.join("people.gq"),
        "\nquery find_person($name: String) {\n  match { $p: Person, $p.name = $name }\n  return { $p.name }\n}\n",
    )
    .unwrap();
    std::fs::write(
        dir.join("services.gq"),
        "\nquery find_service($name: String) {\n  match { $s: Service, $s.name = $name }\n  return { $s.name }\n}\n",
    )
    .unwrap();
    std::fs::write(
        dir.join("cluster.yaml"),
        r#"
version: 1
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
"#,
    )
    .unwrap();
}

fn seed_graph(dir: &std::path::Path, graph: &str, row: &str) {
    seed_as_storage_owner(&applied_graph_path(dir, graph), row);
    unlock_cluster_fixture(dir);
}

fn invoke_query(
    client: &Client,
    base_url: &str,
    graph: &str,
    query: &str,
    params: serde_json::Value,
) -> (u16, serde_json::Value) {
    let response = client
        .post(format!("{base_url}/graphs/{graph}/queries/{query}"))
        .json(&serde_json::json!({ "expect_mutation": false, "params": params }))
        .send()
        .unwrap();
    let status = response.status().as_u16();
    let body = response.json().unwrap_or(serde_json::Value::Null);
    (status, body)
}

/// Opt-out for the comprehensive system e2es below. They need no external
/// services — only the workspace-built `omnigraph`/`omnigraph-server`
/// binaries (cargo provides them via `CARGO_BIN_EXE_*`), ephemeral localhost
/// ports, and local-FS temp dirs — but they spawn real server processes and
/// run multi-stage lifecycles, so constrained sandboxes can suppress them:
/// `OMNIGRAPH_SKIP_SYSTEM_E2E=1 cargo test ...` (same skip-with-message
/// pattern as the S3 tests' `OMNIGRAPH_S3_TEST_BUCKET` gate).
fn skip_system_e2e(test_name: &str) -> bool {
    if std::env::var("OMNIGRAPH_SKIP_SYSTEM_E2E").is_ok_and(|v| !v.is_empty() && v != "0") {
        eprintln!("skipping {test_name}: OMNIGRAPH_SKIP_SYSTEM_E2E is set");
        return true;
    }
    false
}

/// The whole control-plane story in one test: declare two graphs → converge
/// (apply creates them) → serve → direct schema/query evolution → serve the new
/// shape → delete one graph and its storage → refuse foreign schema drift.
/// The live same-PID journey is owned by cli_cluster_e2e.
#[test]
fn local_cluster_full_lifecycle_declare_serve_evolve_delete() {
    if skip_system_e2e("local_cluster_full_lifecycle_declare_serve_evolve_delete") {
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    write_two_graph_cluster(dir);

    // One apply creates both graphs and publishes the catalog.
    let converge = cluster_cli(dir, &["apply"]);
    assert_eq!(converge["result"]["converged"], true, "{converge}");
    seed_graph(
        dir,
        "knowledge",
        "{\"type\":\"Person\",\"data\":{\"name\":\"Ada\"}}\n",
    );
    seed_graph(
        dir,
        "engineering",
        "{\"type\":\"Service\",\"data\":{\"name\":\"billing\"}}\n",
    );

    // Serve the applied revision.
    let client = graph_http_client();
    {
        let server = spawn_server_with_cluster(dir);
        let (status, body) = invoke_query(
            &client,
            &server.base_url,
            "knowledge",
            "find_person",
            serde_json::json!({"name": "Ada"}),
        );
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["rows"][0]["p.name"], "Ada", "{body}");
        let (status, body) = invoke_query(
            &client,
            &server.base_url,
            "engineering",
            "find_service",
            serde_json::json!({"name": "billing"}),
        );
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["rows"][0]["s.name"], "billing", "{body}");
    }

    unlock_cluster_fixture(dir);
    // Evolve: schema gains a field, the query returns it — one apply, with
    // the migration previewed in plan.
    std::fs::write(
        dir.join("people.pg"),
        "\nnode Person {\n  name: String @key\n  bio: String?\n}\n",
    )
    .unwrap();
    std::fs::write(
        dir.join("people.gq"),
        "\nquery find_person($name: String) {\n  match { $p: Person, $p.name = $name }\n  return { $p.name, $p.bio }\n}\n",
    )
    .unwrap();
    let plan = cluster_cli(dir, &["plan"]);
    let schema_change = plan["changes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|change| change["resource"] == "schema.knowledge")
        .unwrap();
    assert_eq!(schema_change["migration"]["supported"], true, "{plan}");
    let evolve = cluster_cli(dir, &["apply"]);
    assert_eq!(evolve["result"]["converged"], true, "{evolve}");

    // Restart: the server serves the evolved shape.
    {
        let server = spawn_server_with_cluster(dir);
        let (status, body) = invoke_query(
            &client,
            &server.base_url,
            "knowledge",
            "find_person",
            serde_json::json!({"name": "Ada"}),
        );
        assert_eq!(status, 200, "{body}");
        assert!(
            body["columns"]
                .as_array()
                .unwrap()
                .iter()
                .any(|column| column == "p.bio"),
            "evolved query must project the new field: {body}"
        );
    }

    unlock_cluster_fixture(dir);
    let removed_root = applied_graph_path(dir, "engineering");
    // Removing a declaration deletes its entire owned root. Reboot from the
    // achieved catalog: the removed graph stays absent and its peer keeps data.
    fs::write(dir.join("cluster.yaml"), "version: 1\ngraphs:\n  knowledge:\n    schema: ./people.pg\n    queries:\n      find_person:\n        file: ./people.gq\n").unwrap();
    let deleted = cluster_cli(dir, &["apply"]);
    assert_eq!(
        deleted["result"]["graphs"]["engineering"]["outcome"], "deleted",
        "{deleted}"
    );
    assert!(!removed_root.exists());
    {
        let server = spawn_server_with_cluster(dir);
        let (status, body) = invoke_query(
            &client,
            &server.base_url,
            "engineering",
            "find_service",
            serde_json::json!({"name":"billing"}),
        );
        assert_eq!(status, 404, "{body}");
        let (status, body) = invoke_query(
            &client,
            &server.base_url,
            "knowledge",
            "find_person",
            serde_json::json!({"name":"Ada"}),
        );
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["rows"][0]["p.name"], "Ada", "{body}");
    }
    unlock_cluster_fixture(dir);
    // Desired text alone must not adopt the stopped writer's contract drift.
    let rogue_pg = "node Person { name: String @key bio: String? rogue: String? }\n";
    apply_schema_outside_deployment(dir, "knowledge", rogue_pg);
    // Apply validates only affected graphs. Change this graph's query payload
    // so its exact achieved contract must be checked before catalog publication.
    let query_path = dir.join("people.gq");
    let query_source = fs::read_to_string(&query_path).unwrap();
    fs::write(&query_path, format!("{query_source}\n")).unwrap();
    let before = fs::read(dir.join("__cluster/state.json")).unwrap();
    let refused = cluster_cli(dir, &["apply"]);
    assert_eq!(refused["ok"], false, "{refused}");
    assert_eq!(refused["diagnostics"][0]["code"], "applied_schema_drift");
    assert_eq!(fs::read(dir.join("__cluster/state.json")).unwrap(), before);
    let schema_show = cli()
        .arg("schema")
        .arg("show")
        .arg("--target")
        .arg(applied_graph_path(dir, "knowledge"))
        .output()
        .unwrap();
    assert!(!schema_show.status.success());
    assert!(
        String::from_utf8_lossy(&schema_show.stderr).contains("applied_schema_drift"),
        "schema show must refuse the achieved contract drift: {schema_show:?}"
    );
    let shown = tokio::runtime::Runtime::new().unwrap().block_on(async {
        Omnigraph::open_read_only(
            applied_graph_path(dir, "knowledge")
                .to_string_lossy()
                .as_ref(),
        )
        .await
        .unwrap()
        .schema_source()
        .to_owned()
    });
    assert!(
        shown.contains("Person"),
        "schema show produced no schema: {shown}"
    );
    assert!(
        shown.contains("rogue"),
        "refusing drift must not silently rewrite the graph: {shown}"
    );
}

/// Applied policy bundles gate serving per their bindings: the cluster-bound
/// bundle owns the management surface (graph_list), the graph-bound bundle
/// owns query invocation — enforced over HTTP with bearer-resolved actors.
#[test]
fn local_cluster_serving_enforces_applied_policy_bindings() {
    if skip_system_e2e("local_cluster_serving_enforces_applied_policy_bindings") {
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    std::fs::write(
        dir.join("people.pg"),
        "\nnode Person {\n  name: String @key\n}\n",
    )
    .unwrap();
    std::fs::write(
        dir.join("people.gq"),
        "\nquery find_person($name: String) {\n  match { $p: Person, $p.name = $name }\n  return { $p.name }\n}\n",
    )
    .unwrap();
    std::fs::write(
        dir.join("graph.policy.yaml"),
        r#"
version: 1
groups:
  readers: ["act-reader"]
protected_branches: [main]
rules:
  - id: allow-invoke
    allow:
      actors: { group: readers }
      actions: [invoke_query]
  - id: allow-read
    allow:
      actors: { group: readers }
      actions: [read]
      branch_scope: any
"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("server.policy.yaml"),
        r#"
version: 1
groups:
  admins: ["act-admin"]
rules:
  - id: allow-list
    allow:
      actors: { group: admins }
      actions: [graph_list]
"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("cluster.yaml"),
        r#"
version: 1
graphs:
  knowledge:
    schema: ./people.pg
    queries:
      find_person:
        file: ./people.gq
policies:
  graph_rules:
    file: ./graph.policy.yaml
    applies_to: [knowledge]
  server_rules:
    file: ./server.policy.yaml
    applies_to: [cluster]
"#,
    )
    .unwrap();
    let converge = cluster_cli(dir, &["apply"]);
    assert_eq!(converge["result"]["converged"], true, "{converge}");
    seed_graph(
        dir,
        "knowledge",
        "{\"type\":\"Person\",\"data\":{\"name\":\"Ada\"}}\n",
    );

    let server = spawn_server_with_cluster_env(
        dir,
        &[(
            "OMNIGRAPH_SERVER_BEARER_TOKENS_JSON",
            r#"{"act-admin":"admin-token","act-reader":"reader-token"}"#,
        )],
    );
    let client = graph_http_client();
    let get_graphs = |token: Option<&str>| {
        let mut request = client.get(format!("{}/graphs", server.base_url));
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        request.send().unwrap().status().as_u16()
    };
    // Management surface: cluster-bound bundle, admins only.
    assert_eq!(get_graphs(Some("admin-token")), 200);
    assert_eq!(get_graphs(Some("reader-token")), 403);
    assert_eq!(get_graphs(None), 401);

    // Query invocation: graph-bound bundle, readers only.
    let invoke = |token: &str| {
        client
            .post(format!(
                "{}/graphs/knowledge/queries/find_person",
                server.base_url
            ))
            .bearer_auth(token)
            .json(&serde_json::json!({"expect_mutation": false, "params": {"name": "Ada"}}))
            .send()
            .unwrap()
    };
    let response = invoke("reader-token");
    assert_eq!(response.status().as_u16(), 200);
    let body: serde_json::Value = response.json().unwrap();
    assert_eq!(body["rows"][0]["p.name"], "Ada", "{body}");
    // Denied invocation is deliberately 404, indistinguishable from an
    // unknown query — the server's anti-probing contract.
    assert_eq!(invoke("admin-token").status().as_u16(), 404);
}

/// Rule 0 (axiom 15): a --cluster server never reads omnigraph.yaml — not
/// even the implicit cwd search. A MALFORMED config in the process cwd must
/// not affect boot or serving.
#[test]
fn cluster_server_boot_ignores_local_config_in_cwd() {
    let cluster = tempfile::tempdir().unwrap();
    std::fs::write(
        cluster.path().join("people.pg"),
        "\nnode Person {\n  name: String @key\n}\n",
    )
    .unwrap();
    std::fs::write(
        cluster.path().join("cluster.yaml"),
        "version: 1\ngraphs:\n  knowledge:\n    schema: ./people.pg\n",
    )
    .unwrap();
    let output = cli()
        .arg("--target")
        .arg(cluster.path())
        .args(["cluster", "apply", "--config"])
        .arg(cluster.path())
        .output()
        .unwrap();
    assert!(output.status.success(), "cluster apply failed: {output:?}");
    unlock_cluster_fixture(cluster.path());
    let cwd = tempfile::tempdir().unwrap();
    std::fs::write(cwd.path().join("omnigraph.yaml"), "{{{{ not yaml").unwrap();

    let server = spawn_server_with_cluster_in(cluster.path(), cwd.path());
    let response = graph_http_client()
        .get(format!("{}/healthz", server.base_url))
        .send()
        .unwrap();
    assert!(response.status().is_success());
}

/// Explicit sources are the only credential authority. File rotation is a new
/// invocation; ambient keyed/unkeyed variables and legacy custody never win.
#[test]
fn local_cli_keyed_credentials_authenticate_url_matched_server_issue_1022() {
    let cluster = converged_loaded_cluster("local", None);
    // The graph has no policy: the token reads it through the operator
    // opt-in, so each refusal below is the credential's, not the policy's.
    let server = spawn_server_with_cluster_env(
        cluster.path(),
        &[
            ("OMNIGRAPH_SERVER_BEARER_TOKEN", "secret-tok"),
            ("OMNIGRAPH_ALLOW_READS_WITHOUT_POLICY", "1"),
        ],
    );
    let home = tempfile::tempdir().unwrap();
    let token = home.path().join("token");
    let write_config = |url: &str, source: &str| {
        fs::write(home.path().join("config.yaml"), format!(
            "version: 1\ntargets:\n  test-srv:\n    kind: server\n    endpoint: {url}\n    auth:\n      provider: token\n      source: {source}\n    transport:\n      tls:\n        ca: {{mode: replace, file: '{}'}}\n",
            tls_gateway::ca_path().display())).unwrap();
    };
    write_config(&server.base_url, "{file: ./token}");
    let read = |envs: &[(&str, &str)]| {
        let mut command = cli();
        command.env("OMNIGRAPH_HOME", home.path());
        for (key, value) in envs {
            command.env(key, value);
        }
        command
            .args(["query", "--target", "test-srv"])
            .args(["--graph", "local", "--query"])
            .arg(fixture("test.gq"))
            .args(["get_person", "--params", r#"{"name":"Alice"}"#, "--json"])
            .output()
            .unwrap()
    };
    let ambient = [
        ("OMNIGRAPH_BEARER_TOKEN", "secret-tok"),
        ("OMNIGRAPH_TOKEN_TEST_SRV", "secret-tok"),
    ];
    assert!(
        !read(&ambient).status.success(),
        "ambient variables cannot fill a missing file"
    );
    fs::write(
        home.path().join("credentials"),
        format!(
            "[test-srv]\nendpoint = {}\ntoken = secret-tok\n",
            server.base_url
        ),
    )
    .unwrap();
    assert!(
        !read(&ambient).status.success(),
        "legacy plaintext custody is inert"
    );
    fs::write(&token, "wrong-tok\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&token, fs::Permissions::from_mode(0o600)).unwrap();
    }
    assert!(
        !read(&ambient).status.success(),
        "ambient auth cannot override the declared source"
    );
    fs::write(&token, "secret-tok\n").unwrap();
    let output = read(&[("OMNIGRAPH_TOKEN_TEST_SRV", "wrong-token")]);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(parse_stdout_json(&output)["rows"][0]["p.name"], "Alice");

    // Operator CA selection is authoritative: a valid ambient root cannot
    // rescue an invalid explicitly configured replacement bundle.
    let config_path = home.path().join("config.yaml");
    let trusted_config = fs::read_to_string(&config_path).unwrap();
    let invalid_ca = home.path().join("invalid-ca.pem");
    fs::write(&invalid_ca, "not a PEM certificate\n").unwrap();
    fs::write(
        &config_path,
        trusted_config.replace(
            tls_gateway::ca_path().to_str().unwrap(),
            invalid_ca.to_str().unwrap(),
        ),
    )
    .unwrap();
    let refused = read(&[("SSL_CERT_FILE", tls_gateway::ca_path().to_str().unwrap())]);
    assert!(!refused.status.success(), "{refused:?}");
    assert!(!String::from_utf8_lossy(&refused.stderr).contains("secret-tok"));
    fs::write(&config_path, &trusted_config).unwrap();
    let restored = read(&[]);
    assert!(restored.status.success(), "{restored:?}");
    assert_eq!(parse_stdout_json(&restored)["rows"][0]["p.name"], "Alice");

    let credential = |verb: &str| {
        let mut command = cli();
        command.env("OMNIGRAPH_HOME", home.path()).args([
            "--target",
            "test-srv",
            "credentials",
            verb,
        ]);
        command
    };
    let status = parse_stdout_json(&output_success(credential("status").arg("--json")));
    assert_eq!(status["availability"], "present");
    assert_eq!(status["server_validity"], "unverified");
    assert!(
        !serde_json::to_string(&status)
            .unwrap()
            .contains("secret-tok")
    );
    assert_eq!(
        stdout_string(&output_success(&mut credential("export"))),
        "secret-tok\n"
    );
    // These refusals must never touch the OS secret store or change the file.
    output_failure(
        credential("set")
            .arg("--stdin")
            .write_stdin("replacement\n"),
    );
    output_failure(&mut credential("remove"));
    output_failure(
        cli()
            .env("OMNIGRAPH_HOME", home.path())
            .args(["login", "--target", "test-srv"]),
    );
    output_failure(
        cli()
            .env("OMNIGRAPH_HOME", home.path())
            .args(["logout", "--target", "test-srv"]),
    );
    assert_eq!(fs::read_to_string(&token).unwrap(), "secret-tok\n");
    for args in [
        vec!["credentials", "status", "--auth", "explicit"],
        vec!["login", "--target", "test-srv", "--token", "never-print"],
    ] {
        output_failure(cli().env("OMNIGRAPH_HOME", home.path()).args(args));
    }
    write_config("https://127.0.0.1:1", "{file: ./token}");
    assert!(
        !read(&ambient).status.success(),
        "a different endpoint must never inherit a token"
    );
    write_config(&server.base_url, "{env: CLI_FIXTURE_EXPLICIT_TOKEN}");
    assert!(!read(&ambient).status.success());
    assert!(
        read(&[("CLI_FIXTURE_EXPLICIT_TOKEN", "secret-tok")])
            .status
            .success()
    );
    fs::remove_file(&token).unwrap();
    write_config(&server.base_url, "{file: ./token}");
    assert!(
        !read(&ambient).status.success(),
        "removed source cannot fall back"
    );
}

/// RFC-007 PR 3: --target targeting and operator aliases (pure bindings to
/// stored queries) end to end, with the keyed credential from PR 2.
#[test]
fn local_cli_operator_alias_and_server_flag_invoke_stored_query() {
    let ca = tls_gateway::ca_path().display();
    // RFC-011 cluster-only: build a converged cluster serving graph `local`
    // with a stored query `find_person` and a per-graph policy granting the
    // operator invoke_query + read (invoke_query is policy-gated — anti-probing
    // 404 without the grant).
    let cluster = tempfile::tempdir().unwrap();
    fs::copy(fixture("test.pg"), cluster.path().join("local.pg")).unwrap();
    fs::write(
        cluster.path().join("find-person.gq"),
        "query find_person($name: String) { match { $p: Person, $p.name = $name } return { $p.name } }",
    )
    .unwrap();
    fs::write(
        cluster.path().join("insert-person.gq"),
        "query insert_person($name: String) { replace Person { name: $name, age: 41 } }",
    )
    .unwrap();
    fs::write(
        cluster.path().join("graph.policy.yaml"),
        "version: 1\ngroups:\n  ops: [\"act-op\"]\nprotected_branches: [main]\nrules:\n  - id: allow-invoke\n    allow:\n      actors: { group: ops }\n      actions: [invoke_query]\n  - id: allow-read\n    allow:\n      actors: { group: ops }\n      actions: [read]\n      branch_scope: any\n  - id: allow-change\n    allow:\n      actors: { group: ops }\n      actions: [change]\n      branch_scope: any\n",
    )
    .unwrap();
    fs::write(
        cluster.path().join("cluster.yaml"),
        "version: 1\nmetadata:\n  name: alias-sys\nstate:\n  backend: cluster\n  lock: true\ngraphs:\n  local:\n    schema: ./local.pg\n    queries:\n      find_person:\n        file: ./find-person.gq\n      insert_person:\n        file: ./insert-person.gq\npolicies:\n  graph:\n    file: ./graph.policy.yaml\n    applies_to: [local]\n",
    )
    .unwrap();
    apply_cluster_fixture(cluster.path());
    output_success(
        cli()
            .arg("load")
            .args(["--as", "act-op"])
            .arg("--data")
            .arg(fixture("test.jsonl"))
            .arg("--mode")
            .arg("overwrite")
            .arg("--target")
            .arg(applied_graph_path(cluster.path(), "local")),
    );
    unlock_cluster_fixture(cluster.path());
    let server = spawn_server_with_cluster_env(
        cluster.path(),
        &[(
            "OMNIGRAPH_SERVER_BEARER_TOKENS_JSON",
            r#"{"act-op":"srv-tok"}"#,
        )],
    );

    let operator_home = tempfile::tempdir().unwrap();
    fs::write(
        operator_home.path().join("config.yaml"),
        format!(
            "version: 1\ntargets:\n  dev:\n    kind: server\n    transport:\n      tls:\n        ca: {{mode: replace, file: '{ca}'}}\n    endpoint: {}\n    auth:\n      provider: token\n      source:\n        file: ./token\naliases:\n  who:\n    target: dev\n    graph: local\n    query: find_person\n  create_person:\n    target: dev\n    graph: local\n    query: insert_person\n",
            server.base_url
        ),
    )
    .unwrap();
    fs::write(operator_home.path().join("token"), "srv-tok\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(
            operator_home.path().join("token"),
            fs::Permissions::from_mode(0o600),
        )
        .unwrap();
    }

    // The operator alias (RFC-011 D4): `alias <name> [args]` — server,
    // graph, stored query, and token all resolve from the operator layer.
    let output = cli()
        .env("OMNIGRAPH_HOME", operator_home.path())
        .arg("alias")
        .arg("who")
        .args(["--params", r#"{"name":"Alice"}"#])
        .arg("--json")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "operator alias must invoke the stored query: {output:?}"
    );
    let payload: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(payload["rows"][0]["p.name"], "Alice", "{payload}");

    // Operator aliases are read-only conveniences: a binding to a stored
    // mutation must be rejected before the server executes it.
    let output = cli()
        .env("OMNIGRAPH_HOME", operator_home.path())
        .arg("alias")
        .arg("create_person")
        .args(["--params", r#"{"name":"AliasGuardPerson"}"#])
        .output()
        .unwrap();
    assert!(!output.status.success(), "mutation alias must fail");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("'insert_person' is a mutation")
            && stderr.contains("omnigraph mutate insert_person"),
        "expected mutation-kind mismatch; got: {stderr}"
    );
    let output = cli()
        .env("OMNIGRAPH_HOME", operator_home.path())
        .arg("query")
        .arg("find_person")
        .arg("--target")
        .arg("dev")
        .arg("--graph")
        .arg("local")
        .arg("--params")
        .arg(r#"{"name":"AliasGuardPerson"}"#)
        .arg("--json")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "post-alias read should succeed: {output:?}"
    );
    let payload: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        payload["rows"].as_array().unwrap().len(),
        0,
        "mutation alias must not insert AliasGuardPerson: {payload}"
    );

    // --target/--graph: the same stored query via explicit targeting.
    let output = cli()
        .env("OMNIGRAPH_HOME", operator_home.path())
        .arg("query")
        .arg("--target")
        .arg("dev")
        .arg("--graph")
        .arg("local")
        .arg("--query-string")
        .arg("query q($name: String) { match { $p: Person, $p.name = $name } return { $p.name } }")
        .arg("--params")
        .arg(r#"{"name":"Alice"}"#)
        .arg("--json")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");

    // RFC-011 D3: invoke the STORED query by name (catalog lane, served-only).
    // No `-e`/`--query` — the positional `find_person` is the catalog name.
    let output = cli()
        .env("OMNIGRAPH_HOME", operator_home.path())
        .arg("query")
        .arg("find_person")
        .arg("--target")
        .arg("dev")
        .arg("--graph")
        .arg("local")
        .arg("--params")
        .arg(r#"{"name":"Alice"}"#)
        .arg("--json")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "by-name catalog invocation: {output:?}"
    );
    let payload: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(payload["rows"][0]["p.name"], "Alice", "{payload}");

    // The verb asserts kind: `mutate <a-read>` is rejected by the server.
    let output = cli()
        .env("OMNIGRAPH_HOME", operator_home.path())
        .arg("mutate")
        .arg("find_person")
        .arg("--target")
        .arg("dev")
        .arg("--graph")
        .arg("local")
        .arg("--params")
        .arg(r#"{"name":"Alice"}"#)
        .output()
        .unwrap();
    assert!(!output.status.success(), "mutate on a read query must fail");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("'find_person' is a read — use omnigraph query find_person"),
        "expected a kind-mismatch error; got: {stderr}"
    );

    // An unknown target refuses without trying another name or address.
    let output = cli()
        .env("OMNIGRAPH_HOME", operator_home.path())
        .arg("query")
        .arg("--target")
        .arg("nope")
        .arg("--query-string")
        .arg("query q() { match { $p: Person } return { $p.name } }")
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("unknown target 'nope'") && stderr.contains("target add nope"),
        "{stderr}"
    );

    // Repeating --target is a parser error, never last-value routing.
    let output = cli()
        .env("OMNIGRAPH_HOME", operator_home.path())
        .arg("query")
        .arg("--target")
        .fixture_target(&server.base_url)
        .arg("--target")
        .arg("dev")
        .arg("--query-string")
        .arg("query q() { match { $p: Person } return { $p.name } }")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("multiple times"),
        "{output:?}"
    );
}

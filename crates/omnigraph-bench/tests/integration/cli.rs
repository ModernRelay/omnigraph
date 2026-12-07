use std::fs;
use std::path::{Path, PathBuf};

use assert_cmd::Command;
use omnigraph_bench::RUNNER_OUTPUT_VERSION;
use omnigraph_bench::gqt_case::GqtFixture;
use predicates::prelude::*;

fn repository_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn benchmark_path(relative: &str) -> PathBuf {
    if relative.starts_with("cases/") || relative == "cases" || relative.starts_with("suites/") {
        return legacy_catalog().join(relative);
    }
    let relative =
        relative
            .replacen("datasets/", "fixtures/", 1)
            .replacen("queries/", "workloads/", 1);
    repository_root().join("benchmarks").join(relative)
}

fn legacy_catalog() -> &'static Path {
    static LEGACY: std::sync::OnceLock<tempfile::TempDir> = std::sync::OnceLock::new();
    LEGACY
        .get_or_init(|| {
            let directory = tempfile::tempdir().unwrap();
            fs::create_dir(directory.path().join("cases")).unwrap();
            let catalog = omnigraph_bench::catalog::Catalog::load(
                &repository_root().join("benchmarks/benchmarks.yaml"),
            )
            .unwrap();
            let mut swept = std::collections::BTreeSet::new();
            for scenario in &catalog.definition.scenarios {
                let (case, _) = scenario.expand(
                    &catalog.definition.defaults,
                    &omnigraph_bench::catalog::local_environment(),
                );
                let mut definition = match case.step.clone() {
                    Some(step) => case.measuring(step),
                    None => {
                        let mut points = catalog.points(&scenario.id).unwrap().plans;
                        if points.len() > 1 {
                            swept.insert(scenario.id.as_str());
                            continue;
                        }
                        points.swap_remove(0).definition
                    }
                };
                for path in omnigraph_bench::catalog::fixture_paths(&definition.fixture)
                    .into_iter()
                    .chain([definition.workload.queries.as_path()])
                {
                    let target = directory.path().join(path);
                    fs::create_dir_all(target.parent().unwrap()).unwrap();
                    fs::copy(catalog.root.join(path), target).unwrap();
                }
                match &mut definition.fixture {
                    GqtFixture::Dataset { path } => *path = Path::new("..").join(&*path),
                    GqtFixture::Registered {
                        reference,
                        preparation,
                    } => {
                        *reference = Path::new("..").join(&*reference);
                        *preparation = Path::new("..").join(&*preparation);
                    }
                }
                definition.workload.queries = Path::new("..").join(&definition.workload.queries);
                fs::write(
                    directory
                        .path()
                        .join(format!("cases/{}.case-v1.yaml", scenario.id)),
                    yaml_serde::to_string(&definition).unwrap(),
                )
                .unwrap();
            }
            for (name, ids) in &catalog.definition.suites {
                if ids.iter().any(|id| swept.contains(id.as_str())) {
                    continue;
                }
                let suite = omnigraph_bench::SuiteV1 {
                    version: 1,
                    name: name.clone(),
                    runs: ids
                        .iter()
                        .map(|id| omnigraph_bench::SuiteRunV1 {
                            case: format!("../../cases/{id}.case-v1.yaml").into(),
                            repetitions: catalog
                                .scenario(id)
                                .unwrap()
                                .repetitions(&catalog.definition.defaults),
                        })
                        .collect(),
                };
                let target = directory
                    .path()
                    .join(format!("suites/{name}/suite-v1.yaml"));
                fs::create_dir_all(target.parent().unwrap()).unwrap();
                fs::write(target, yaml_serde::to_string(&suite).unwrap()).unwrap();
            }
            directory
        })
        .path()
}

fn registered_fixture(directory: &Path) -> (PathBuf, PathBuf) {
    let root = directory.join("root");
    fs::create_dir_all(root.join("tables")).expect("fixture tree");
    fs::write(root.join("graph-manifest"), b"head").expect("fixture manifest object");
    fs::write(root.join("tables/nodes.lance"), b"nodes").expect("fixture table");
    let output = Command::cargo_bin("omnigraph-bench")
        .expect("benchmark binary")
        .args([
            "fixture",
            "fingerprint",
            "--id",
            "monarch-main-20260829",
            "--root",
            root.to_str().expect("UTF-8 root path"),
        ])
        .output()
        .expect("fingerprint fixture");
    assert!(output.status.success(), "{output:?}");
    let source: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("registered fixture JSON");
    assert_eq!(source["format_version"], 1);
    assert_eq!(source["fixture_id"], "monarch-main-20260829");
    assert_eq!(
        source["physical"]["tree_sha256"]
            .as_str()
            .expect("tree digest")
            .len(),
        64
    );
    let source_path = directory.join("fixture-source.json");
    fs::write(&source_path, output.stdout).expect("registered fixture source descriptor");
    (source_path, root)
}

fn fixture_reference_yaml(logical_digest: &str) -> String {
    format!(
        r#"version: 1
fixture_id: example-graph-v1
logical:
  builder:
    id: example-import
    version: 1
    recipe_sha256: "{}"
    parameters:
      - {{ name: scale-factor, value: 1 }}
    inputs:
      - role: source
        sha256: "{}"
  data:
    provenance: corpus-derived
    schema_shape:
      algorithm: future-schema-shape-v1
      sha256: "{}"
    node_tables:
      - {{ name: Person, rows: 10 }}
    edge_tables:
      - {{ name: Knows, rows: 20 }}
    payload:
      kind: variable
      algorithm: future-logical-payload-v1
      total_bytes: 1920
    column_shape: scalars
    topology_skew: source-defined
  state:
    aging: bulk-loaded
    indexes: []
    deletion_history: none
    compaction_recency: not-optimized
    history_depth: 1
expected:
  logical_content:
    algorithm: future-logical-graph-v1
    sha256: "{logical_digest}"
"#,
        "1".repeat(64),
        "2".repeat(64),
        "3".repeat(64),
    )
}

#[test]
fn fixture_reference_validate_reports_the_normalized_reference_digest() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("example.fixture-reference-v1.yaml");
    fs::write(&path, fixture_reference_yaml(&"4".repeat(64))).expect("fixture reference");

    let output = Command::cargo_bin("omnigraph-bench")
        .expect("benchmark binary")
        .args([
            "fixture",
            "reference",
            "validate",
            path.to_str().expect("UTF-8 reference path"),
            "--json",
        ])
        .output()
        .expect("validate fixture reference");

    assert!(output.status.success(), "{output:?}");
    let result: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("validation JSON");
    assert_eq!(result["ok"], true);
    assert_eq!(
        result["value"]["definition"]["fixture_id"],
        "example-graph-v1"
    );
    assert_eq!(
        result["value"]["reference_sha256"]
            .as_str()
            .expect("reference digest")
            .len(),
        64
    );
}

#[test]
fn fixture_reference_validate_refuses_a_missing_expected_content_digest() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory
        .path()
        .join("incomplete.fixture-reference-v1.yaml");
    let incomplete = fixture_reference_yaml(&"4".repeat(64))
        .replace(&format!("    sha256: \"{}\"\n", "4".repeat(64)), "");
    fs::write(&path, incomplete).expect("incomplete fixture reference");

    let output = Command::cargo_bin("omnigraph-bench")
        .expect("benchmark binary")
        .args([
            "fixture",
            "reference",
            "validate",
            path.to_str().expect("UTF-8 reference path"),
            "--json",
        ])
        .output()
        .expect("reject incomplete fixture reference");

    assert!(!output.status.success(), "{output:?}");
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).expect("failure JSON");
    assert_eq!(result["ok"], false);
    assert_eq!(
        result["diagnostics"][0]["code"],
        "invalid_fixture_reference_yaml"
    );
}

#[test]
fn retired_real_graph_run_is_not_an_execution_route() {
    Command::cargo_bin("omnigraph-bench")
        .expect("benchmark binary")
        .args(["fixture", "run-graph", "/not/inspected"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "unrecognized subcommand 'run-graph'",
        ));
}

#[test]
fn fixture_verify_binds_a_local_tree_and_fails_closed_on_drift() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let (source, root) = registered_fixture(directory.path());

    let output = Command::cargo_bin("omnigraph-bench")
        .expect("benchmark binary")
        .args([
            "fixture",
            "verify",
            source.to_str().expect("UTF-8 source descriptor path"),
            "--root",
            root.to_str().expect("UTF-8 root path"),
            "--json",
        ])
        .output()
        .expect("verify fixture");
    assert!(output.status.success(), "{output:?}");
    let verified: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("verification JSON");
    assert_eq!(verified["ok"], true);
    assert_eq!(verified["value"]["fixture_id"], "monarch-main-20260829");
    assert_eq!(
        verified["value"]["physical"]["tree_sha256"]
            .as_str()
            .expect("tree digest")
            .len(),
        64
    );
    assert_eq!(
        verified["value"]["source_descriptor_sha256"]
            .as_str()
            .expect("source descriptor digest")
            .len(),
        64
    );

    fs::write(root.join("graph-manifest"), b"tail").expect("mutate fixture");
    let output = Command::cargo_bin("omnigraph-bench")
        .expect("benchmark binary")
        .args([
            "fixture",
            "verify",
            source.to_str().expect("UTF-8 source descriptor path"),
            "--root",
            root.to_str().expect("UTF-8 root path"),
            "--json",
        ])
        .output()
        .expect("verify changed fixture");
    assert!(!output.status.success(), "{output:?}");
    let failure: serde_json::Value = serde_json::from_slice(&output.stdout).expect("failure JSON");
    assert_eq!(failure["ok"], false);
    assert_eq!(
        failure["diagnostics"][0]["code"],
        "registered_fixture_verification_failed"
    );
}

#[test]
fn fixture_preflight_copy_uses_owned_scratch_and_removes_it() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let bundle = directory.path().join("bundle");
    fs::create_dir(&bundle).expect("bundle");
    let (_source, root) = registered_fixture(&bundle);
    let scratch = directory.path().join("scratch");
    fs::create_dir(&scratch).expect("scratch root");
    let binding = format!("monarch-main-20260829={}", bundle.display());

    let output = Command::cargo_bin("omnigraph-bench")
        .expect("benchmark binary")
        .args([
            "fixture",
            "preflight-copy",
            "--fixture",
            &binding,
            "--scratch-root",
            scratch.to_str().expect("UTF-8 scratch path"),
            "--json",
        ])
        .output()
        .expect("stage fixture");

    assert!(output.status.success(), "{output:?}");
    let report: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("preflight result JSON");
    assert_eq!(report["ok"], true);
    assert_eq!(report["value"][0]["fixture_id"], "monarch-main-20260829");
    assert_eq!(
        report["value"][0]["physical"]["tree_sha256"]
            .as_str()
            .expect("tree digest")
            .len(),
        64
    );
    let output_text = String::from_utf8(output.stdout).expect("UTF-8 stage output");
    assert!(!output_text.contains(root.to_str().expect("UTF-8 root path")));
    assert_eq!(fs::read_dir(&scratch).expect("clean scratch").count(), 0);
}

#[test]
fn fixture_preflight_copy_rejects_duplicates_before_scratch_copy() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let bundle = directory.path().join("bundle");
    fs::create_dir(&bundle).expect("bundle");
    registered_fixture(&bundle);
    let scratch = directory.path().join("scratch");
    fs::create_dir(&scratch).expect("scratch root");
    let binding = format!("monarch-main-20260829={}", bundle.display());

    let output = Command::cargo_bin("omnigraph-bench")
        .expect("benchmark binary")
        .args([
            "fixture",
            "preflight-copy",
            "--fixture",
            &binding,
            "--fixture",
            &binding,
            "--scratch-root",
            scratch.to_str().expect("UTF-8 scratch path"),
            "--json",
        ])
        .output()
        .expect("reject duplicate fixture binding");

    assert!(!output.status.success(), "{output:?}");
    let failure: serde_json::Value = serde_json::from_slice(&output.stdout).expect("failure JSON");
    assert_eq!(failure["ok"], false);
    assert!(
        failure["diagnostics"]
            .as_array()
            .expect("diagnostics")
            .iter()
            .any(|diagnostic| diagnostic["code"] == "duplicate_fixture_binding")
    );
    assert_eq!(
        fs::read_dir(&scratch).expect("untouched scratch").count(),
        0
    );
}

#[test]
fn fixture_preflight_copy_rejects_default_scratch_inside_bundle() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let (_source, root) = registered_fixture(directory.path());
    let binding = format!("monarch-main-20260829={}", directory.path().display());

    let output = Command::cargo_bin("omnigraph-bench")
        .expect("benchmark binary")
        .env("TMPDIR", &root)
        .args(["fixture", "preflight-copy", "--fixture", &binding, "--json"])
        .output()
        .expect("reject contained default scratch");

    assert!(!output.status.success(), "{output:?}");
    let failure: serde_json::Value = serde_json::from_slice(&output.stdout).expect("failure JSON");
    assert_eq!(
        failure["diagnostics"][0]["code"],
        "fixture_preflight_scratch_inside_bundle"
    );
    assert_eq!(fs::read_dir(&root).expect("untouched root").count(), 2);
}

#[test]
fn legacy_case_and_suite_validate() {
    Command::cargo_bin("omnigraph-bench")
        .expect("benchmark binary")
        .args([
            "case",
            "validate",
            benchmark_path("cases/branch-merge-d50-warm.case-v1.yaml")
                .to_str()
                .expect("UTF-8 path"),
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("branch-merge-d50-warm"));

    Command::cargo_bin("omnigraph-bench")
        .expect("benchmark binary")
        .args([
            "suite",
            "validate",
            benchmark_path("suites/local-smoke/suite-v1.yaml")
                .to_str()
                .expect("UTF-8 path"),
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("local-smoke"));

    Command::cargo_bin("omnigraph-bench")
        .expect("benchmark binary")
        .args([
            "suite",
            "validate",
            benchmark_path("suites/aws-xfs-process-cold/suite-v1.yaml")
                .to_str()
                .expect("UTF-8 path"),
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("aws-xfs-process-cold"));
}

#[test]
fn suite_commands_accept_a_bare_filename_from_the_suites_directory() {
    let suites = benchmark_path("suites/local-smoke");
    for command in ["validate", "plan"] {
        Command::cargo_bin("omnigraph-bench")
            .expect("benchmark binary")
            .current_dir(&suites)
            .args(["suite", command, "suite-v1.yaml"])
            .assert()
            .success()
            .stdout(predicate::str::contains("local-smoke"));
    }
}

#[test]
fn case_list_is_machine_readable_and_deterministic() {
    let cases = benchmark_path("cases");
    let output = Command::cargo_bin("omnigraph-bench")
        .expect("benchmark binary")
        .args([
            "case",
            "list",
            cases.to_str().expect("UTF-8 path"),
            "--json",
        ])
        .output()
        .expect("run case list");

    assert!(output.status.success(), "{output:?}");
    let listed: serde_json::Value = serde_json::from_slice(&output.stdout).expect("case list JSON");
    let listed = listed.as_array().expect("case array");
    assert!(
        listed
            .iter()
            .any(|case| case["id"] == "branch-merge-d50-warm")
    );
    let paths: Vec<_> = listed
        .iter()
        .map(|case| case["path"].as_str().expect("case path"))
        .collect();
    assert!(paths.windows(2).all(|pair| pair[0] < pair[1]));
}

#[test]
fn suite_plan_resolves_relative_cases_and_supports_selection() {
    let suite = benchmark_path("suites/local-smoke/suite-v1.yaml");
    let output = Command::cargo_bin("omnigraph-bench")
        .expect("benchmark binary")
        .args([
            "suite",
            "plan",
            suite.to_str().expect("UTF-8 path"),
            "--case",
            "branch-merge-d50-warm",
            "--json",
        ])
        .output()
        .expect("run suite plan");

    assert!(output.status.success(), "{output:?}");
    let plan: serde_json::Value = serde_json::from_slice(&output.stdout).expect("suite plan JSON");
    assert_eq!(plan["plan_version"], 1);
    assert_eq!(plan["suite"], "local-smoke");
    assert_eq!(plan["runs"].as_array().expect("runs").len(), 1);
    assert_eq!(
        plan["runs"][0]["case"]["definition"]["id"],
        "branch-merge-d50-warm"
    );
    assert_eq!(plan["runs"][0]["repetitions"], 5);
    assert_eq!(
        plan["runs"][0]["case"]["cache_condition"],
        serde_json::json!({
            "process": "fresh-per-repetition",
            "engine": "warmed-by-program",
            "page_cache": "program-conditioned",
            "program": "gqt-read-set-v1",
            "iterations": 24
        })
    );
    assert_eq!(plan["runs"][0]["case"]["state"], "gqt");
    assert!(plan["runs"][0]["case"].get("point_id").is_none());
    assert_eq!(
        plan["runs"][0]["case"]["planned_sha256"]
            .as_str()
            .unwrap()
            .len(),
        64
    );
}

#[test]
fn unsupported_schema_fails_closed_with_json_diagnostics() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let invalid = directory.path().join("future.case-v1.yaml");
    let source = fs::read_to_string(benchmark_path("cases/branch-merge-d50-warm.case-v1.yaml"))
        .expect("checked-in case");
    fs::write(&invalid, source.replacen("version: 1", "version: 2", 1)).expect("invalid case");

    Command::cargo_bin("omnigraph-bench")
        .expect("benchmark binary")
        .args([
            "case",
            "validate",
            invalid.to_str().expect("UTF-8 path"),
            "--json",
        ])
        .assert()
        .failure()
        .stdout(predicate::str::contains("unsupported_case_version"));
}

#[test]
fn missing_case_selector_fails_instead_of_running_the_full_suite() {
    Command::cargo_bin("omnigraph-bench")
        .expect("benchmark binary")
        .args([
            "suite",
            "plan",
            benchmark_path("suites/local-smoke/suite-v1.yaml")
                .to_str()
                .expect("UTF-8 path"),
            "--case",
            "does-not-exist",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains("does-not-exist"));
}

#[test]
#[cfg(debug_assertions)]
fn legacy_run_accepts_case_files_without_restricting_the_filename() {
    let cases = legacy_catalog().join("cases");
    let original = cases.join("tiny-read.case-v1.yaml");
    for name in ["tiny-read", "custom.case", "custom.YAML", "custom.YML"] {
        let path = cases.join(name);
        fs::copy(&original, &path).unwrap();
        for input in [path.clone(), Path::new(".").join(name), PathBuf::from(name)] {
            let output = Command::cargo_bin("omnigraph-bench")
                .unwrap()
                .current_dir(&cases)
                .arg("run")
                .arg(&input)
                .arg("--json")
                .output()
                .unwrap();
            assert!(!output.status.success());
            let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(
                result["runner_output_version"], RUNNER_OUTPUT_VERSION,
                "{input:?}: {result}"
            );
            assert_eq!(result["error"]["code"], "release_build_required");
            assert_eq!(result["error"]["case_id"], "tiny-read");
            assert!(result["completed_runs"].as_array().unwrap().is_empty());
        }
    }
    let config = repository_root().join("benchmarks/custom.example.yaml");
    let output = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .current_dir(&cases)
        .args(["run", "tiny-read", "--config"])
        .arg(config)
        .arg("--json")
        .output()
        .unwrap();
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(!output.status.success());
    assert_eq!(result["diagnostics"][0]["code"], "unknown_selection");
    let output = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .current_dir(&cases)
        .args(["run", "./missing-case", "--json"])
        .output()
        .unwrap();
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(!output.status.success());
    assert!(result.to_string().contains("missing-case"));
    assert!(!result.to_string().contains("config_not_found"));
    assert!(!result.to_string().contains("unknown_selection"));
}

#[test]
#[cfg(debug_assertions)]
fn suite_run_refuses_debug_wall_clock_measurement_before_fixture_setup() {
    let output = Command::cargo_bin("omnigraph-bench")
        .expect("benchmark binary")
        .args([
            "suite",
            "run",
            benchmark_path("suites/local-smoke/suite-v1.yaml")
                .to_str()
                .expect("UTF-8 path"),
            "--case",
            "branch-merge-d50-warm",
            "--json",
        ])
        .output()
        .expect("run suite");
    assert!(!output.status.success(), "{output:?}");
    let failure: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("runner failure JSON");
    assert_eq!(failure["runner_output_version"], RUNNER_OUTPUT_VERSION);
    assert_eq!(failure["suite"], "local-smoke");
    assert_eq!(failure["completed_runs"].as_array().unwrap().len(), 0);
    assert_eq!(failure["error"]["code"], "release_build_required");
    assert_eq!(failure["error"]["case_id"], "branch-merge-d50-warm");
    assert!(failure["error"].get("point_id").is_none());
}

/// `--server` naming no URL reaches the build check in both spellings, and
/// the public block scenario plans as a server point under `reset: clone`;
/// a URL beside `--store`, and the bare flag without one, are refused by name.
#[test]
#[cfg(debug_assertions)]
fn run_accepts_the_server_flag_bare_and_with_a_path() {
    let directory = tempfile::tempdir().unwrap();
    for spelling in ["--server", "--server=/nonexistent/omnigraph-server"] {
        let output = Command::cargo_bin("omnigraph-bench")
            .unwrap()
            .current_dir(repository_root())
            .args(["run", "--config"])
            .arg(repository_root().join("benchmarks/benchmarks.yaml"))
            .arg("--dataset-cache")
            .arg(directory.path().join("cache"))
            .arg("--store")
            .arg(directory.path().join("store"))
            .args([spelling, "concurrent-writes", "--json"])
            .output()
            .unwrap();
        assert!(!output.status.success(), "{spelling}");
        let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(
            result["error"]["code"], "release_build_required",
            "{spelling}: {result}"
        );
        assert_eq!(
            result["error"]["case_id"], "concurrent-writes",
            "{spelling}: {result}"
        );
    }
    let storeless = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .args(["run", "concurrent-writes", "--server"])
        .output()
        .unwrap();
    assert!(
        !storeless.status.success()
            && String::from_utf8_lossy(&storeless.stderr).contains("requires --store"),
        "{storeless:?}"
    );
    let provisioned_with_store = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .arg("run")
        .arg("--store")
        .arg(directory.path().join("store"))
        .args([
            "concurrent-writes",
            "--server=http://127.0.0.1:1",
            "--graph",
            "bench",
            "--server-receipt",
            "/nonexistent/receipt.json",
        ])
        .output()
        .unwrap();
    assert!(
        !provisioned_with_store.status.success()
            && String::from_utf8_lossy(&provisioned_with_store.stderr)
                .contains("a provisioned server"),
        "{provisioned_with_store:?}"
    );
    let described_as_provisioned = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .arg("run")
        .arg("--store")
        .arg(directory.path().join("store"))
        .args(["concurrent-writes", "--server", "--graph", "bench"])
        .output()
        .unwrap();
    assert!(
        !described_as_provisioned.status.success()
            && String::from_utf8_lossy(&described_as_provisioned.stderr)
                .contains("describe a provisioned server"),
        "{described_as_provisioned:?}"
    );
    for extra in [
        ["--server", "--server-token-env", "BENCH_TOKEN"],
        ["--server", "--network-position", "same-host"],
    ] {
        let refused = Command::cargo_bin("omnigraph-bench")
            .unwrap()
            .arg("run")
            .arg("--store")
            .arg(directory.path().join("store"))
            .arg("concurrent-writes")
            .args(extra)
            .output()
            .unwrap();
        assert!(
            !refused.status.success()
                && String::from_utf8_lossy(&refused.stderr).contains(extra[1]),
            "{extra:?}: {refused:?}"
        );
    }
    for url in [
        "--server=HTTP://127.0.0.1:1",
        "--server=Https://127.0.0.1:1",
    ] {
        let refused = Command::cargo_bin("omnigraph-bench")
            .unwrap()
            .arg("run")
            .arg("--store")
            .arg(directory.path().join("store"))
            .args([
                "concurrent-writes",
                url,
                "--graph",
                "bench",
                "--server-receipt",
                "/nonexistent/receipt.json",
            ])
            .output()
            .unwrap();
        assert!(
            !refused.status.success()
                && String::from_utf8_lossy(&refused.stderr).contains("measured as deployed"),
            "{url}: the scheme reads in any case: {refused:?}"
        );
    }
    let empty = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .arg("run")
        .arg("--store")
        .arg(directory.path().join("store"))
        .args(["concurrent-writes", "--server="])
        .output()
        .unwrap();
    assert!(
        !empty.status.success()
            && String::from_utf8_lossy(&empty.stderr).contains("--server= names no server"),
        "{empty:?}"
    );
    let spaced = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .arg("run")
        .arg("--store")
        .arg(directory.path().join("store"))
        .args(["--server", "http://127.0.0.1:1"])
        .output()
        .unwrap();
    assert!(
        !spaced.status.success()
            && String::from_utf8_lossy(&spaced.stderr).contains("--server=<url>"),
        "a space before the URL is named: {spaced:?}"
    );
    let removed = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .arg("run")
        .arg("--store")
        .arg(directory.path().join("store"))
        .args(["concurrent-writes", "--server-product"])
        .output()
        .unwrap();
    assert!(
        !removed.status.success()
            && String::from_utf8_lossy(&removed.stderr).contains("--server-product"),
        "the removed flag is an unexpected argument: {removed:?}"
    );
}

#[test]
#[cfg(not(debug_assertions))]
fn the_read_through_route_runs_the_production_loop() {
    let directory = tempfile::tempdir().unwrap();
    let output = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .current_dir(repository_root())
        .args(["run", "tiny-read", "--config"])
        .arg(repository_root().join("benchmarks/benchmarks.yaml"))
        .arg("--dataset-cache")
        .arg(directory.path().join("cache"))
        .args([
            "--local-route",
            "read-through",
            "--repetitions",
            "2",
            "--json",
        ])
        .output()
        .unwrap();
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(
        output.status.success(),
        "{result}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(result["local_route"], "read-through", "{result}");
    let runs = result["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 1, "{result}");
    assert_eq!(runs[0]["durable_record"], false, "{result}");
    let samples = runs[0]["samples"].as_array().unwrap();
    assert_eq!(samples.len(), 2, "{result}");
    for sample in samples {
        assert_eq!(sample["outcome"], "expectations-passed", "{sample}");
    }
}

/// The public catalog plus `tiny-slow` (a thousand items, counted through
/// two nested correlated blocks under inequalities, a `timeout_ms: 1000` budget),
/// `tiny-slow-2` and `tiny-wrong` (one wrong row), under `suite` of `members`.
#[cfg(not(debug_assertions))]
fn budget_catalog(directory: &Path, suite: &str, members: &str) -> PathBuf {
    let slow_step = "  measured_step:\n    ordinal: 1\n    text: |\n      --- query branch: main\n      set query_memory_bytes = 4000000000;\n      set read_work_limit = 100000000000;\n      query quadruples() {\n          match { $a: Item } where count { $b: Item where $b.key != $a.key and count { $c: Item where $c.key != $b.key and $c.key != $a.key } > 0 } > 0\n          return { count($a) as n }\n      }\n";
    let read_step = "  measured_step:\n    ordinal: 1\n    text: |\n      --- query branch: main\n      query items() {\n          match { $i: Item }\n          return { $i.key as key, $i.val as val }\n      }\n";
    let catalog = catalog_with(
        directory,
        &PAIR_YAML.replace(
            "suites:\n  pair: [tiny-read, tiny-mutate]\nrun: [pair]\n",
            &format!(
                "- id: tiny-slow\n  fixture: fixtures/many_items.gqt\n  workload: workloads/tiny_slow.gqt\n{slow_step}- id: tiny-slow-2\n  fixture: fixtures/many_items.gqt\n  workload: workloads/tiny_slow.gqt\n{slow_step}- id: tiny-wrong\n  fixture: fixtures/tiny_graph.gqt\n  workload: workloads/tiny_wrong.gqt\n{read_step}suites:\n  {suite}: [{members}]\nrun: [{suite}]\n"
            ),
        ),
    );
    let header = "# issue: none\n# notes: A thousand items, so counting through two nested correlated blocks under inequalities outruns a one second deadline.\n\n--- runner\ntimeout_ms: 600000\nenvironments:\n  - target: omnigraph-engine\n    storage: local-filesystem\n\n";
    let mut fixture =
        format!("{header}--- schema\nnode Item {{ key: String @key val: I64 }}\n\n--- seed\n");
    for n in 0..1000 {
        fixture.push_str(&format!(
            "{{\"type\":\"Item\",\"data\":{{\"key\":\"k{n:04}\",\"val\":{n}}}}}\n"
        ));
    }
    fs::write(catalog.join("fixtures/many_items.gqt"), fixture).unwrap();
    let budgeted = header.replace("timeout_ms: 600000", "timeout_ms: 1000");
    fs::write(
        catalog.join("workloads/tiny_slow.gqt"),
        format!(
            "{budgeted}--- query branch: main\nset query_memory_bytes = 4000000000;\nset read_work_limit = 100000000000;\nquery quadruples() {{\n    match {{ $a: Item }} where count {{ $b: Item where $b.key != $a.key and count {{ $c: Item where $c.key != $b.key and $c.key != $a.key }} > 0 }} > 0\n    return {{ count($a) as n }}\n}}\n--- expect unordered\n{{\"n\":1000}}\n--- expect shape\nn: I64\n"
        ),
    )
    .unwrap();
    let wrong = fs::read_to_string(catalog.join("workloads/tiny_read.gqt"))
        .unwrap()
        .replace("{\"key\":\"a\",\"val\":1}", "{\"key\":\"a\",\"val\":9}");
    fs::write(catalog.join("workloads/tiny_wrong.gqt"), wrong).unwrap();
    catalog
}

/// `run <suite> --catalog <catalog> --dataset-cache <dir>/cache --local-route
/// read-through --repetitions 1 --json`, the embedded route's diagnostic run.
#[cfg(not(debug_assertions))]
fn run_read_through_json(catalog: &Path, directory: &Path, suite: &str) -> std::process::Output {
    Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .current_dir(repository_root())
        .args(["run", suite, "--catalog"])
        .arg(catalog)
        .arg("--dataset-cache")
        .arg(directory.join("cache"))
        .args([
            "--local-route",
            "read-through",
            "--repetitions",
            "1",
            "--json",
        ])
        .output()
        .unwrap()
}

/// A scenario that runs past its deadline is not finished, not failed: the
/// suite goes on to the next scenario, which is measured and counted, the
/// summary names the first with the budget it ran past, and the run exits 0.
#[test]
#[cfg(not(debug_assertions))]
fn a_scenario_past_its_deadline_is_not_finished_and_the_next_one_still_runs() {
    let directory = tempfile::tempdir().unwrap();
    let catalog = budget_catalog(directory.path(), "slow-then-read", "tiny-slow, tiny-read");
    let output = run_read_through_json(&catalog, directory.path(), "slow-then-read");
    let stderr = String::from_utf8_lossy(&output.stderr);
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(output.status.success(), "{result}\n{stderr}");
    assert_eq!(result["completed_run_count"], 1, "{result}");
    let runs = result["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 1, "{result}");
    assert_eq!(runs[0]["case_id"], "tiny-read", "{result}");
    let not_finished = result["not_finished"].as_array().unwrap();
    assert_eq!(not_finished.len(), 1, "{result}");
    assert_eq!(not_finished[0]["case_id"], "tiny-slow", "{result}");
    assert_eq!(not_finished[0]["budget"], "declared-deadline", "{result}");
    assert_eq!(not_finished[0]["budget_seconds"], 1, "{result}");
    assert_eq!(not_finished[0]["requested_repetitions"], 1, "{result}");
    assert_eq!(not_finished[0]["completed_repetitions"], 0, "{result}");
    assert_eq!(
        not_finished[0]["completed_elapsed_us"],
        serde_json::json!([]),
        "{result}"
    );
    let code = not_finished[0]["code"].as_str().unwrap();
    assert!(
        code == "operation_deadline_exceeded" || code == "gqt_budget_exceeded",
        "{result}"
    );
    assert!(
        stderr.contains("tiny-slow not finished within 1 s (0 of 1 repetitions completed; "),
        "{stderr}"
    );
}

/// A defect after a not-finished scenario still ends the run non-zero, and
/// the failure document carries the row gathered before it; a defect alone
/// is the base's failure, with no `not_finished` key and no row on stderr.
#[test]
#[cfg(not(debug_assertions))]
fn a_defect_after_a_not_finished_scenario_fails_the_run_and_carries_the_row() {
    let directory = tempfile::tempdir().unwrap();
    let catalog = budget_catalog(
        directory.path(),
        "slow-read-wrong",
        "tiny-slow, tiny-read, tiny-wrong",
    );
    let output = run_read_through_json(&catalog, directory.path(), "slow-read-wrong");
    let stderr = String::from_utf8_lossy(&output.stderr);
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(!output.status.success(), "{result}\n{stderr}");
    assert_eq!(result["ok"], false, "{result}");
    assert_eq!(result["completed_run_count"], 1, "{result}");
    let rows = result["not_finished"].as_array().unwrap();
    assert_eq!(rows.len(), 1, "{result}");
    assert_eq!(rows[0]["case_id"], "tiny-slow", "{result}");
    assert_eq!(rows[0]["budget_seconds"], 1, "{result}");
    assert!(
        stderr.contains("1 completed suite run(s), 0 published record(s), 1 not finished:"),
        "{stderr}"
    );

    let catalog = budget_catalog(directory.path(), "read-wrong", "tiny-read, tiny-wrong");
    let output = run_read_through_json(&catalog, directory.path(), "read-wrong");
    let stderr = String::from_utf8_lossy(&output.stderr);
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(!output.status.success(), "{result}\n{stderr}");
    assert!(result.get("not_finished").is_none(), "{result}");
    assert!(!stderr.contains("not finished"), "{stderr}");
}

/// Every scenario finished: the `--json` summary has no `not_finished` key
/// and the human header is the base's.
#[test]
#[cfg(not(debug_assertions))]
fn a_suite_with_every_scenario_finished_reports_no_not_finished() {
    let directory = tempfile::tempdir().unwrap();
    let catalog = catalog_with(directory.path(), PAIR_YAML);
    let output = run_read_through_json(&catalog, directory.path(), "pair");
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(
        output.status.success(),
        "{result}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(result.get("not_finished").is_none(), "{result}");
    assert_eq!(result["completed_run_count"], 2, "{result}");
    let output = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .current_dir(repository_root())
        .args(["run", "pair", "--catalog"])
        .arg(&catalog)
        .arg("--dataset-cache")
        .arg(directory.path().join("cache"))
        .args(["--local-route", "read-through", "--repetitions", "1"])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{stdout}");
    assert!(stdout.contains("completed suite pair (2 runs)"), "{stdout}");
    assert!(!stdout.contains("not finished"), "{stdout}");
}

/// A setup step is not held to the workload's budget: one that runs past it
/// before the measured step begins runs on under the harness's own ceiling,
/// and the scenario finishes with its measured step within the budget.
#[test]
#[cfg(not(debug_assertions))]
fn a_setup_step_past_the_budget_is_not_held_to_it() {
    let directory = tempfile::tempdir().unwrap();
    let catalog = budget_catalog(directory.path(), "setup-slow", "tiny-read");
    let header = "# issue: none\n# notes: A slow preparation read before the measured count.\n\n--- runner\ntimeout_ms: 1000\nenvironments:\n  - target: omnigraph-engine\n    storage: local-filesystem\n\n";
    let slow = "--- query branch: main\nset query_memory_bytes = 4000000000;\nset read_work_limit = 100000000000;\nquery quadruples() {\n    match { $a: Item } where count { $b: Item where $b.key != $a.key and count { $c: Item where $c.key != $b.key and $c.key != $a.key } > 0 } > 0\n    return { count($a) as n }\n}\n--- expect unordered\n{\"n\":1000}\n--- expect shape\nn: I64\n\n";
    let count = "--- query branch: main\nquery total() {\n    match { $i: Item }\n    return { count($i) as n }\n}\n--- expect unordered\n{\"n\":1000}\n--- expect shape\nn: I64\n";
    fs::write(
        catalog.join("workloads/prep_slow.gqt"),
        format!("{header}{slow}{count}"),
    )
    .unwrap();
    let yaml_path = catalog.join("benchmarks.yaml");
    let yaml = fs::read_to_string(&yaml_path).unwrap().replace(
        "suites:\n  setup-slow: [tiny-read]\nrun: [setup-slow]\n",
        "- id: tiny-prep-slow\n  fixture: fixtures/many_items.gqt\n  workload: workloads/prep_slow.gqt\n  measured_step:\n    ordinal: 2\n    text: |\n      --- query branch: main\n      query total() {\n          match { $i: Item }\n          return { count($i) as n }\n      }\nsuites:\n  setup-slow: [tiny-prep-slow]\nrun: [setup-slow]\n",
    );
    fs::write(&yaml_path, yaml).unwrap();
    let output = run_read_through_json(&catalog, directory.path(), "setup-slow");
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(output.status.success(), "{result}");
    assert_eq!(result["completed_run_count"], 1, "{result}");
    assert!(result.get("not_finished").is_none(), "{result}");
}

/// A verification read after the measured step is not held to the budget
/// either: slower than the budget and under the harness's ceiling, it runs on
/// and the scenario finishes.
#[test]
#[cfg(not(debug_assertions))]
fn a_verification_read_past_the_budget_is_not_held_to_it() {
    let directory = tempfile::tempdir().unwrap();
    let catalog = budget_catalog(directory.path(), "verify-slow", "tiny-read");
    let header = "# issue: none\n# notes: A fast measured count, then a slow verification read.\n\n--- runner\ntimeout_ms: 1000\nenvironments:\n  - target: omnigraph-engine\n    storage: local-filesystem\n\n";
    let count = "--- query branch: main\nquery total() {\n    match { $i: Item }\n    return { count($i) as n }\n}\n--- expect unordered\n{\"n\":1000}\n--- expect shape\nn: I64\n\n";
    let slow = "--- query branch: main\nset query_memory_bytes = 4000000000;\nset read_work_limit = 100000000000;\nquery quadruples() {\n    match { $a: Item } where count { $b: Item where $b.key != $a.key and count { $c: Item where $c.key != $b.key and $c.key != $a.key } > 0 } > 0\n    return { count($a) as n }\n}\n--- expect unordered\n{\"n\":1000}\n--- expect shape\nn: I64\n";
    fs::write(
        catalog.join("workloads/verify_slow.gqt"),
        format!("{header}{count}{slow}"),
    )
    .unwrap();
    let yaml_path = catalog.join("benchmarks.yaml");
    let yaml = fs::read_to_string(&yaml_path).unwrap().replace(
        "suites:\n  verify-slow: [tiny-read]\nrun: [verify-slow]\n",
        "- id: tiny-verify-slow\n  fixture: fixtures/many_items.gqt\n  workload: workloads/verify_slow.gqt\n  measured_step:\n    ordinal: 1\n    text: |\n      --- query branch: main\n      query total() {\n          match { $i: Item }\n          return { count($i) as n }\n      }\nsuites:\n  verify-slow: [tiny-verify-slow]\nrun: [verify-slow]\n",
    );
    fs::write(&yaml_path, yaml).unwrap();
    let output = run_read_through_json(&catalog, directory.path(), "verify-slow");
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(output.status.success(), "{result}");
    assert_eq!(result["completed_run_count"], 1, "{result}");
    assert!(result.get("not_finished").is_none(), "{result}");
}

/// `show --json` reports the budget as `protocol.deadline_seconds`, read off
/// the workload: a workload at 1500 ms shows 2. Nothing is measured, so this
/// runs in every build.
#[test]
fn show_reports_the_workloads_timeout_as_the_budget() {
    fn deadlines(value: &serde_json::Value, out: &mut Vec<serde_json::Value>) {
        match value {
            serde_json::Value::Object(map) => {
                for (key, child) in map {
                    if key == "protocol" {
                        if let Some(deadline) = child.get("deadline_seconds") {
                            out.push(deadline.clone());
                        }
                    }
                    deadlines(child, out);
                }
            }
            serde_json::Value::Array(items) => items.iter().for_each(|i| deadlines(i, out)),
            _ => {}
        }
    }
    let directory = tempfile::tempdir().unwrap();
    for file in [
        "fixtures/tiny_graph.gqt",
        "workloads/tiny_read.gqt",
        "custom.example.yaml",
    ] {
        let target = directory.path().join(file);
        fs::create_dir_all(target.parent().unwrap()).unwrap();
        fs::copy(repository_root().join("benchmarks").join(file), &target).unwrap();
    }
    let workload = directory.path().join("workloads/tiny_read.gqt");
    let source = fs::read_to_string(&workload).unwrap();
    fs::write(
        &workload,
        source.replace("timeout_ms: 600000", "timeout_ms: 1500"),
    )
    .unwrap();
    let output = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .current_dir(directory.path())
        .args([
            "show",
            "custom-tiny-read",
            "--config",
            "custom.example.yaml",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let mut found = Vec::new();
    deadlines(&result, &mut found);
    assert!(
        !found.is_empty(),
        "show reports protocol.deadline_seconds: {result}"
    );
    for deadline in found {
        assert_eq!(
            deadline, 2,
            "show reads the budget off the workload: {result}"
        );
    }
}

/// `init` writes no deadline, and `show` on the config it wrote reports the
/// workload's budget. Nothing is measured, so this runs in every build.
#[test]
fn init_writes_no_deadline_and_its_config_plans_the_workloads_budget() {
    let directory = tempfile::tempdir().unwrap();
    for file in ["fixtures/tiny_graph.gqt", "workloads/tiny_read.gqt"] {
        let target = directory.path().join(file);
        fs::create_dir_all(target.parent().unwrap()).unwrap();
        fs::copy(repository_root().join("benchmarks").join(file), &target).unwrap();
    }
    let init = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .current_dir(directory.path())
        .args([
            "init",
            "--fixture",
            "fixtures/tiny_graph.gqt",
            "--workload",
            "workloads/tiny_read.gqt",
            "--step",
            "1",
            "--output",
            "custom.yaml",
        ])
        .output()
        .unwrap();
    assert!(
        init.status.success(),
        "{}",
        String::from_utf8_lossy(&init.stderr)
    );
    let written = fs::read_to_string(directory.path().join("custom.yaml")).unwrap();
    assert!(
        !written.contains("deadline"),
        "init writes no deadline:\n{written}"
    );
    let id = written
        .lines()
        .find_map(|line| line.trim_start().strip_prefix("- id: "))
        .expect("the written config names its scenario")
        .trim()
        .to_owned();
    let show = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .current_dir(directory.path())
        .args(["show", &id, "--config", "custom.yaml", "--json"])
        .output()
        .unwrap();
    assert!(
        show.status.success(),
        "{}",
        String::from_utf8_lossy(&show.stderr)
    );
    let shown: serde_json::Value = serde_json::from_slice(&show.stdout).unwrap();
    assert_eq!(
        shown["value"]["protocol"]["deadline_seconds"], 600,
        "{shown}"
    );
}

/// `suite run --deadline-seconds` is refused as an unknown flag, before the
/// pair is planned; the same pair without the flag reaches the debug build's
/// own refusal.
#[test]
#[cfg(debug_assertions)]
fn suite_run_refuses_the_deadline_flag_before_anything_else() {
    let dataset = repository_root().join("benchmarks/fixtures/tiny_graph.gqt");
    let queries = repository_root().join("benchmarks/workloads/tiny_read.gqt");
    let step = [
        "--measured-step",
        "1",
        "--measured-text",
        "--- query branch: main\nquery items() {\n    match { $i: Item }\n    return { $i.key as key, $i.val as val }\n}\n",
    ];
    let with_flag = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .args(["suite", "run", "--dataset"])
        .arg(&dataset)
        .arg("--queries")
        .arg(&queries)
        .args(step)
        .args(["--deadline-seconds", "5", "--json"])
        .output()
        .unwrap();
    assert!(!with_flag.status.success());
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&with_flag.stdout),
        String::from_utf8_lossy(&with_flag.stderr)
    );
    assert!(
        text.contains("deadline-seconds"),
        "the refusal names the flag: {text}"
    );
    assert!(
        !text.contains("release_build_required"),
        "refused as a flag, not later: {text}"
    );
    let without = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .args(["suite", "run", "--dataset"])
        .arg(&dataset)
        .arg("--queries")
        .arg(&queries)
        .args(step)
        .arg("--json")
        .output()
        .unwrap();
    assert!(
        String::from_utf8_lossy(&without.stdout).contains("release_build_required"),
        "{}",
        String::from_utf8_lossy(&without.stdout)
    );
}

/// The clone route end to end over a local store: `OMNIGRAPH_BENCH_PRODUCT`
/// names the product's `omnigraph`; without it the test says why it skipped.
#[test]
#[cfg(not(debug_assertions))]
fn the_clone_route_runs_the_product_binary_over_a_local_store() {
    let Some(product) = std::env::var_os("OMNIGRAPH_BENCH_PRODUCT") else {
        eprintln!("skipping clone route: OMNIGRAPH_BENCH_PRODUCT names no product binary");
        return;
    };
    let directory = tempfile::tempdir().unwrap();
    let store = directory.path().join("store");
    let output = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .current_dir(repository_root())
        .env_remove("OMNIGRAPH_BENCH_PRODUCT")
        .args(["run", "e2e-query-scan", "--config"])
        .arg(repository_root().join("benchmarks/benchmarks.yaml"))
        .arg("--dataset-cache")
        .arg(directory.path().join("cache"))
        .arg("--store")
        .arg(&store)
        .arg("--product")
        .arg(&product)
        .args(["--repetitions", "2", "--json"])
        .output()
        .unwrap();
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(
        output.status.success(),
        "{result}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let runs = result["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 1, "{result}");
    let run = &runs[0];
    assert_eq!(
        run["bound"]["plan"]["definition"]["protocol"]["reset"], "clone",
        "{run}"
    );
    assert_eq!(
        run["bound"]["identity"]["cache_condition"]["process"], "fresh-per-step",
        "{run}"
    );
    assert!(
        run["base"]["objects"]
            .as_array()
            .is_some_and(|o| !o.is_empty()),
        "{run}"
    );
    assert_eq!(
        run["product"]["executable_sha256"].as_str().map(str::len),
        Some(64),
        "{run}"
    );
    assert!(
        run["fixture"].is_null() && run["server_receipt"].is_null(),
        "{run}"
    );
    let samples = run["samples"].as_array().unwrap();
    assert_eq!(samples.len(), 2, "{run}");
    for sample in samples {
        assert_eq!(sample["outcome"], "expectations-passed", "{sample}");
        assert_eq!(
            sample["base_manifest_sha256"].as_str().map(str::len),
            Some(64),
            "{sample}"
        );
        assert!(
            sample["peak_rss_bytes"].as_u64().is_some_and(|n| n > 0),
            "{sample}"
        );
        assert!(sample["logical_store_calls"].is_object(), "{sample}");
        assert!(sample["control_store_calls"].is_null(), "{sample}");
        let offsets: Vec<u64> = [
            "clone_root_us",
            "worker_spawned_us",
            "ready_us",
            "begin_us",
            "settled_us",
            "complete_us",
            "worker_exited_us",
            "clone_deleted_us",
        ]
        .iter()
        .map(|event| sample["repetition_phases"][event].as_u64().unwrap())
        .collect();
        assert!(offsets.is_sorted(), "{sample}");
        assert!(
            offsets[4] - offsets[3] >= sample["elapsed_us"].as_u64().unwrap(),
            "{sample}"
        );
    }
    let clones: Vec<_> = std::fs::read_dir(store.join("clones"))
        .map(|entries| entries.map(|e| e.unwrap().path()).collect())
        .unwrap_or_default();
    assert!(clones.is_empty(), "clones left after the run: {clones:?}");
}

/// The clone route with its bases in a place of their own: the base lies in
/// the bases location by format and key, the store keeps no base, and a run
/// of another store reads that base without building.
#[test]
#[cfg(not(debug_assertions))]
fn the_clone_route_reads_its_base_from_the_bases_location_the_run_names() {
    let Some(product) = std::env::var_os("OMNIGRAPH_BENCH_PRODUCT") else {
        eprintln!(
            "skipping clone route locations: OMNIGRAPH_BENCH_PRODUCT names no product binary"
        );
        return;
    };
    let directory = tempfile::tempdir().unwrap();
    let at = |name: &str| directory.path().join(name);
    let entries = |path: std::path::PathBuf| -> Vec<String> {
        std::fs::read_dir(path)
            .map(|found| {
                found
                    .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
                    .collect()
            })
            .unwrap_or_default()
    };
    let run = |store: &str, locations: &[&str]| {
        let output = Command::cargo_bin("omnigraph-bench")
            .unwrap()
            .current_dir(repository_root())
            .env_remove("OMNIGRAPH_BENCH_PRODUCT")
            .args(["run", "e2e-query-scan", "--config"])
            .arg(repository_root().join("benchmarks/benchmarks.yaml"))
            .arg("--dataset-cache")
            .arg(at("cache"))
            .arg("--store")
            .arg(at(store))
            .args(locations)
            .arg("--product")
            .arg(&product)
            .args(["--repetitions", "1", "--json"])
            .output()
            .unwrap();
        let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert!(
            output.status.success(),
            "{result}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    let shared = at("shared").display().to_string();
    let own = at("own").display().to_string();
    run("store-a", &["--bases", &shared]);
    let formats = entries(at("shared"));
    assert!(
        formats.len() == 1 && formats[0].starts_with("format-"),
        "{formats:?}"
    );
    let keys = entries(at("shared").join(&formats[0]));
    assert!(keys.len() == 1 && keys[0].len() == 64, "{keys:?}");
    let mut entry = entries(at("shared").join(&formats[0]).join(&keys[0]));
    entry.sort();
    assert_eq!(entry, ["base-manifest.json", "root"]);
    let kept = entries(at("store-a"));
    assert!(!kept.iter().any(|name| name == "bases"), "{kept:?}");
    assert_eq!(entries(at("store-a").join("records")).len(), 1);
    assert!(
        entries(at("store-a").join("clones")).is_empty(),
        "a clone root was left"
    );
    run(
        "store-b",
        &["--bases", &shared, "--bases", &own, "--no-build"],
    );
    assert!(
        entries(at("own")).is_empty(),
        "the shared base was not the one read"
    );
    assert_eq!(entries(at("shared").join(&formats[0])), keys);
}

/// `--bases` describes a `--store` run of one kind: each misuse is refused
/// before anything is opened.
#[test]
fn bases_are_refused_outside_a_store_run_of_one_kind() {
    let directory = tempfile::tempdir().unwrap();
    let store = directory.path().join("store");
    let refused = |arguments: &[&str]| {
        let output = Command::cargo_bin("omnigraph-bench")
            .unwrap()
            .current_dir(repository_root())
            .args(["run", "e2e-query-scan", "--config"])
            .arg(repository_root().join("benchmarks/benchmarks.yaml"))
            .arg("--dataset-cache")
            .arg(directory.path().join("cache"))
            .args(arguments)
            .arg("--json")
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&output.stdout).into_owned();
        assert!(!output.status.success(), "{arguments:?}: {said}");
        said
    };
    let store_text = store.display().to_string();
    let said = refused(&["--bases", "elsewhere"]);
    assert!(said.contains("invalid_arguments"), "{said}");
    let said = refused(&["--store", &store_text, "--bases", "s3://bucket-1/fixtures"]);
    assert!(
        said.contains("all local paths or all s3:// prefixes"),
        "{said}"
    );
    assert!(!store.exists(), "a refused run opened the store");
}

/// The server route end to end over a local store, `OMNIGRAPH_BENCH_PRODUCT`
/// and `OMNIGRAPH_BENCH_SERVER_PRODUCT` naming the build's two binaries: the
/// frozen cluster root built once, each repetition's server on a clone of it.
#[test]
fn the_server_route_starts_the_products_server_per_repetition_over_the_frozen_cluster_root() {
    let (Some(product), Some(server)) = (
        std::env::var_os("OMNIGRAPH_BENCH_PRODUCT"),
        std::env::var_os("OMNIGRAPH_BENCH_SERVER_PRODUCT"),
    ) else {
        eprintln!(
            "skipping the server route: OMNIGRAPH_BENCH_PRODUCT and OMNIGRAPH_BENCH_SERVER_PRODUCT name no binaries"
        );
        return;
    };
    if cfg!(debug_assertions) {
        eprintln!("skipping the server route: a debug build does not measure");
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    let store = directory.path().join("store");
    let mut server_product = std::ffi::OsString::from("--server=");
    server_product.push(&server);
    let output = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .current_dir(repository_root())
        .env_remove("OMNIGRAPH_BENCH_PRODUCT")
        .env_remove("OMNIGRAPH_BENCH_SERVER_PRODUCT")
        .args(["run", "concurrent-writes", "--config"])
        .arg(repository_root().join("benchmarks/benchmarks.yaml"))
        .arg("--dataset-cache")
        .arg(directory.path().join("cache"))
        .arg("--store")
        .arg(&store)
        .arg("--product")
        .arg(&product)
        .arg(&server_product)
        .args(["--warmup-seconds", "0", "--duration-seconds", "2"])
        .args(["--repetitions", "2", "--json"])
        .output()
        .unwrap();
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(
        output.status.success(),
        "{result}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let runs = result["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 5, "one run per swept worker count: {result}");
    for run in runs {
        assert_eq!(
            run["bound"]["plan"]["definition"]["protocol"]["reset"], "clone",
            "{run}"
        );
        assert_eq!(
            run["bound"]["identity"]["cache_condition"]["process"], "fresh-per-repetition",
            "{run}"
        );
        let server = &run["product"]["server"]["executable_sha256"];
        assert_eq!(server.as_str().map(str::len), Some(64), "{run}");
        assert_eq!(
            &run["cluster"]["builder_server_sha256"], server,
            "the frozen cluster root names the server that loaded it: {run}"
        );
        assert!(
            run["cluster"]["base_key"].is_string()
                && run["cluster"]["base_key"] == run["base"]["key"],
            "the frozen cluster root names the base it was loaded from: {run}"
        );
        assert_eq!(
            run["dataset_cache_hit"], false,
            "the first run built its roots: {run}"
        );
        let samples = run["samples"].as_array().unwrap();
        assert_eq!(samples.len(), 2, "{run}");
        for sample in samples {
            assert_eq!(sample["outcome"], "expectations-passed", "{sample}");
            assert_eq!(&sample["server_executable_sha256"], server, "{sample}");
            for peak in ["peak_rss_bytes", "client_peak_rss_bytes"] {
                assert!(
                    sample[peak].as_u64().is_some_and(|bytes| bytes > 0),
                    "{peak}: {sample}"
                );
            }
            assert!(sample["logical_store_calls"].is_null(), "{sample}");
            assert!(sample["repetition_phases"].is_null(), "{sample}");
            assert!(
                sample["concurrent"]["readback"]["rows"]
                    .as_u64()
                    .is_some_and(|rows| rows > 0),
                "{sample}"
            );
        }
    }
    let roots: Vec<_> = std::fs::read_dir(store.join("servers"))
        .map(|entries| entries.map(|e| e.unwrap().path()).collect())
        .unwrap_or_default();
    assert!(
        roots.is_empty(),
        "clone roots left after the run: {roots:?}"
    );
    let manifests = std::fs::read_dir(store.join("bases"))
        .unwrap()
        .flat_map(|format| std::fs::read_dir(format.unwrap().path()).unwrap())
        .filter(|entry| {
            entry
                .as_ref()
                .unwrap()
                .path()
                .join("cluster-manifest.json")
                .is_file()
        })
        .count();
    assert!(
        (1..=5).contains(&manifests),
        "one frozen cluster root per cluster declaration, none per repetition: {manifests}"
    );
    let published = cluster_manifests(&store);
    let again = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .current_dir(repository_root())
        .env_remove("OMNIGRAPH_BENCH_PRODUCT")
        .env_remove("OMNIGRAPH_BENCH_SERVER_PRODUCT")
        .args(["run", "concurrent-writes", "--config"])
        .arg(repository_root().join("benchmarks/benchmarks.yaml"))
        .arg("--dataset-cache")
        .arg(directory.path().join("cache"))
        .arg("--store")
        .arg(&store)
        .arg("--product")
        .arg(&product)
        .arg(&server_product)
        .args(["--warmup-seconds", "0", "--duration-seconds", "1"])
        .args(["--repetitions", "1", "--no-build", "--json"])
        .output()
        .unwrap();
    let result: serde_json::Value = serde_json::from_slice(&again.stdout).unwrap();
    assert!(
        again.status.success(),
        "a second run under --no-build finds every root: {result}\n{}",
        String::from_utf8_lossy(&again.stderr)
    );
    for run in result["runs"].as_array().unwrap() {
        assert_eq!(
            run["dataset_cache_hit"], true,
            "the second run built nothing: {run}"
        );
    }
    assert_eq!(
        cluster_manifests(&store),
        published,
        "the second run rewrote a frozen cluster root"
    );
}

/// Every frozen cluster root's manifest under a local store, by path.
fn cluster_manifests(store: &Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
    std::fs::read_dir(store.join("bases"))
        .unwrap()
        .flat_map(|format| std::fs::read_dir(format.unwrap().path()).unwrap())
        .map(|entry| entry.unwrap().path().join("cluster-manifest.json"))
        .filter(|path| path.is_file())
        .map(|path| {
            let bytes = std::fs::read(&path).unwrap();
            (path, bytes)
        })
        .collect()
}

/// A stand-in `--server` that refuses to start: the build of the frozen
/// cluster root fails with the server's own words, the entry stays under its
/// lease, and a second run refuses on that lease without starting it again.
#[test]
#[cfg(unix)]
fn a_server_that_refuses_the_frozen_cluster_root_fails_the_run_and_leaves_the_lease() {
    use std::os::unix::fs::PermissionsExt;
    let Some(product) = std::env::var_os("OMNIGRAPH_BENCH_PRODUCT") else {
        eprintln!("skipping the refusing server: OMNIGRAPH_BENCH_PRODUCT names no binary");
        return;
    };
    if cfg!(debug_assertions) {
        eprintln!("skipping the refusing server: a debug build does not measure");
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    let store = directory.path().join("store");
    let invocations = directory.path().join("invocations");
    let script = directory.path().join("omnigraph-server");
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\necho invoked >> '{}'\necho 'the stand-in refuses the frozen cluster root' >&2\nexit 3\n",
            invocations.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut server_flag = std::ffi::OsString::from("--server=");
    server_flag.push(&script);
    let run = || {
        let output = Command::cargo_bin("omnigraph-bench")
            .unwrap()
            .current_dir(repository_root())
            .env_remove("OMNIGRAPH_BENCH_PRODUCT")
            .env_remove("OMNIGRAPH_BENCH_SERVER_PRODUCT")
            .args(["run", "concurrent-writes", "--config"])
            .arg(repository_root().join("benchmarks/benchmarks.yaml"))
            .arg("--dataset-cache")
            .arg(directory.path().join("cache"))
            .arg("--store")
            .arg(&store)
            .arg("--product")
            .arg(&product)
            .arg(&server_flag)
            .args(["--warmup-seconds", "0", "--duration-seconds", "1"])
            .args(["--repetitions", "1", "--json"])
            .output()
            .unwrap();
        assert!(!output.status.success(), "{output:?}");
        format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    };
    let started = || {
        std::fs::read_to_string(&invocations)
            .map(|text| text.lines().count())
            .unwrap_or(0)
    };
    let text = run();
    assert!(
        text.contains("the stand-in refuses the frozen cluster root")
            && text.contains("building.json")
            && text.contains("stays until the entry is deleted explicitly"),
        "{text}"
    );
    let first = started();
    assert!(first > 0, "the server was never started at the build");
    let text = run();
    assert!(text.contains("another build holds"), "{text}");
    assert_eq!(
        started(),
        first,
        "a second run started the server over a leased entry: {text}"
    );
}

/// The product wrapped so that `version --json` names `commit`, every other
/// invocation passed through: the one binary stands for two commits.
#[cfg(not(debug_assertions))]
fn product_claiming(directory: &Path, product: &str, commit: &str) -> String {
    use std::os::unix::fs::PermissionsExt;
    let wrapper = directory.join(format!("omnigraph-{}", &commit[..12]));
    std::fs::write(
        &wrapper,
        format!(
            "#!/bin/sh\ncase \"$1 $2\" in \"version --json\") \"{product}\" version --json | sed -e 's/\"commit\": *\"[0-9a-f]*\"/\"commit\": \"{commit}\"/'; exit ;; esac\nexec \"{product}\" \"$@\"\n"
        ),
    )
    .unwrap();
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
    wrapper.display().to_string()
}

#[cfg(not(debug_assertions))]
fn commit_of(reference: &str) -> String {
    let output = std::process::Command::new("git")
        .args(["rev-parse", "--verify", &format!("{reference}^{{commit}}")])
        .current_dir(repository_root())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{reference}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_string()
}

/// `tiny-read` and `tiny-mutate` as the public catalog declares them, under
/// the suite `pair`.
#[cfg(not(debug_assertions))]
const PAIR_YAML: &str = "version: 2\nscenarios:\n- id: tiny-read\n  fixture: fixtures/tiny_graph.gqt\n  workload: workloads/tiny_read.gqt\n  measured_step:\n    ordinal: 1\n    text: |\n      --- query branch: main\n      query items() {\n          match { $i: Item }\n          return { $i.key as key, $i.val as val }\n      }\n- id: tiny-mutate\n  fixture: fixtures/tiny_graph.gqt\n  workload: workloads/tiny_mutate.gqt\n  measured_step:\n    ordinal: 1\n    text: |\n      --- mutate\n      query add() { replace Item { key: \"c\", val: 3 } }\nsuites:\n  pair: [tiny-read, tiny-mutate]\nrun: [pair]\n";

/// A catalog beside the public one: its fixture and the two tiny workloads
/// copied from it, with `yaml` as its `benchmarks.yaml`.
#[cfg(not(debug_assertions))]
fn catalog_with(directory: &Path, yaml: &str) -> PathBuf {
    let root = directory.join("catalog");
    for file in [
        "fixtures/tiny_graph.gqt",
        "workloads/tiny_read.gqt",
        "workloads/tiny_mutate.gqt",
    ] {
        fs::create_dir_all(root.join(file).parent().unwrap()).unwrap();
        fs::copy(benchmark_path(file), root.join(file)).unwrap();
    }
    fs::write(root.join("benchmarks.yaml"), yaml).unwrap();
    root
}

/// The two-scenario catalog, so one `run pair` measures two scenarios.
#[cfg(not(debug_assertions))]
fn pair_catalog(directory: &Path) -> PathBuf {
    catalog_with(directory, PAIR_YAML)
}

/// The records a store holds, counted through `report`.
#[cfg(not(debug_assertions))]
fn report_rows(catalog: &Path, store: &Path, selector: &str) -> usize {
    let report = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .current_dir(repository_root())
        .env_remove("OMNIGRAPH_BENCH_PRODUCT")
        .args(["report", selector, "--catalog"])
        .arg(catalog)
        .arg("--store")
        .arg(store)
        .arg("--json")
        .output()
        .unwrap();
    let series: serde_json::Value = serde_json::from_slice(&report.stdout).unwrap();
    assert!(report.status.success(), "{series}");
    series["groups"]
        .as_array()
        .unwrap()
        .iter()
        .map(|group| group["rows"].as_array().unwrap().len())
        .sum()
}

/// `--at <full sha>=<path>` names its commit itself: outside any repository
/// and with no `git` on `PATH` the run gets as far as the binary it names,
/// while that sha without a path or in uppercase is resolved in the repository.
#[test]
fn at_a_full_lowercase_commit_sha_with_a_path_needs_no_repository() {
    let directory = tempfile::tempdir().unwrap();
    let sha = "a".repeat(40);
    let product = directory.path().join("absent").join("omnigraph");
    for (spec, code, named) in [
        (
            format!("{sha}={}", product.display()),
            "product_binary_unreadable",
            "absent",
        ),
        (sha.clone(), "invalid_run_input", "`git` could not be run"),
        (
            format!("{}={}", sha.to_uppercase(), product.display()),
            "invalid_run_input",
            "`git` could not be run",
        ),
    ] {
        let output = Command::cargo_bin("omnigraph-bench")
            .unwrap()
            .current_dir(directory.path())
            .env("PATH", directory.path())
            .args(["run", "tiny-read", "--config"])
            .arg(repository_root().join("benchmarks/benchmarks.yaml"))
            .arg("--dataset-cache")
            .arg(directory.path().join("cache"))
            .arg("--store")
            .arg(directory.path().join("store"))
            .arg("--at")
            .arg(&spec)
            .arg("--json")
            .output()
            .unwrap();
        let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let diagnostic = &result["diagnostics"][0];
        assert!(!output.status.success(), "{spec}: {result}");
        assert_eq!(diagnostic["code"], code, "{spec}: {result}");
        assert!(
            diagnostic["message"].as_str().unwrap().contains(named),
            "{spec}: {result}"
        );
    }
}

/// A selection with one point that resets another way is refused before any
/// run: every scenario's options are checked for every ref first, so no ref
/// measures the scenarios before it and no record is put.
#[test]
#[cfg(not(debug_assertions))]
fn clone_route_at_refuses_a_selection_whole_before_any_run() {
    let Some(product) = std::env::var_os("OMNIGRAPH_BENCH_PRODUCT") else {
        eprintln!("skipping run --at: OMNIGRAPH_BENCH_PRODUCT names no product binary");
        return;
    };
    let directory = tempfile::tempdir().unwrap();
    let store = directory.path().join("store");
    let catalog = catalog_with(
        directory.path(),
        &PAIR_YAML.replace(
            "  workload: workloads/tiny_mutate.gqt\n",
            "  workload: workloads/tiny_mutate.gqt\n  protocol:\n    reset: local-clonefile\n",
        ),
    );
    let product = repository_root().join(&product).display().to_string();
    let head = product_claiming(directory.path(), &product, &commit_of("HEAD"));
    let output = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .current_dir(repository_root())
        .env_remove("OMNIGRAPH_BENCH_PRODUCT")
        .args(["run", "pair", "--catalog"])
        .arg(&catalog)
        .arg("--dataset-cache")
        .arg(directory.path().join("cache"))
        .arg("--store")
        .arg(&store)
        .arg("--at")
        .arg(format!("HEAD={head}"))
        .args(["--repetitions", "1", "--json"])
        .output()
        .unwrap();
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(!output.status.success(), "{result}");
    assert_eq!(
        result["diagnostics"][0]["code"], "invalid_run_input",
        "{result}"
    );
    assert!(
        !store.join("records").exists()
            || fs::read_dir(store.join("records")).unwrap().count() == 0,
        "a record was put before the refusal"
    );
}

/// A ref that fails at a later scenario: the failure document on stdout
/// carries that ref's completed runs, the refs' records put before it are
/// named on stderr, and every record put stays in the store.
#[test]
#[cfg(not(debug_assertions))]
fn clone_route_at_failure_document_keeps_the_refs_completed_runs() {
    let Some(product) = std::env::var_os("OMNIGRAPH_BENCH_PRODUCT") else {
        eprintln!("skipping run --at: OMNIGRAPH_BENCH_PRODUCT names no product binary");
        return;
    };
    let directory = tempfile::tempdir().unwrap();
    let store = directory.path().join("store");
    let catalog = catalog_with(
        directory.path(),
        &PAIR_YAML
            .replace(
                "suites:\n  pair: [tiny-read, tiny-mutate]\n",
                "- id: tiny-wrong\n  fixture: fixtures/tiny_graph.gqt\n  workload: workloads/tiny_wrong.gqt\n  measured_step:\n    ordinal: 1\n    text: |\n      --- query branch: main\n      query items() {\n          match { $i: Item }\n          return { $i.key as key, $i.val as val }\n      }\nsuites:\n  trio: [tiny-read, tiny-mutate, tiny-wrong]\n",
            )
            .replace("run: [pair]\n", "run: [trio]\n"),
    );
    let wrong = fs::read_to_string(catalog.join("workloads/tiny_read.gqt"))
        .unwrap()
        .replace("{\"key\":\"a\",\"val\":1}", "{\"key\":\"a\",\"val\":9}");
    fs::write(catalog.join("workloads/tiny_wrong.gqt"), wrong).unwrap();
    let product = repository_root().join(&product).display().to_string();
    let head = product_claiming(directory.path(), &product, &commit_of("HEAD"));
    let previous = product_claiming(directory.path(), &product, &commit_of("HEAD~1"));
    let output = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .current_dir(repository_root())
        .env_remove("OMNIGRAPH_BENCH_PRODUCT")
        .args(["run", "trio", "--catalog"])
        .arg(&catalog)
        .arg("--dataset-cache")
        .arg(directory.path().join("cache"))
        .arg("--store")
        .arg(&store)
        .arg("--at")
        .arg(format!("HEAD={head}"))
        .arg("--at")
        .arg(format!("HEAD~1={previous}"))
        .args(["--repetitions", "1", "--json"])
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(!output.status.success(), "{result}\n{stderr}");
    assert_eq!(result["ok"], false, "{result}");
    assert_eq!(result["completed_run_count"], 2, "{result}\n{stderr}");
    assert_eq!(
        result["completed_runs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|run| run["case_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["tiny-read", "tiny-mutate"],
        "{result}"
    );
    assert!(
        stderr.contains("completed before `HEAD` failed at `tiny-wrong`: HEAD ")
            && stderr.contains("completed before `HEAD` failed at `tiny-wrong`: HEAD~1 ")
            && stderr.matches("(2 record(s) put)").count() == 2,
        "{stderr}"
    );
    assert_eq!(report_rows(&catalog, &store, "trio"), 4);
}

/// `run pair --catalog <dir> --at HEAD=<product> --at HEAD~1=<product>`
/// measures one binary under two commits, scenario by scenario with the refs
/// interleaved, puts two records per ref, and `report` reads them back in order.
#[test]
#[cfg(not(debug_assertions))]
fn clone_route_at_two_refs_puts_records_the_report_reads_back() {
    let Some(product) = std::env::var_os("OMNIGRAPH_BENCH_PRODUCT") else {
        eprintln!("skipping run --at: OMNIGRAPH_BENCH_PRODUCT names no product binary");
        return;
    };
    let directory = tempfile::tempdir().unwrap();
    let store = directory.path().join("store");
    let catalog = pair_catalog(directory.path());
    let product = repository_root().join(&product).display().to_string();
    let head = product_claiming(directory.path(), &product, &commit_of("HEAD"));
    let previous = product_claiming(directory.path(), &product, &commit_of("HEAD~1"));
    let output = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .current_dir(repository_root())
        .env_remove("OMNIGRAPH_BENCH_PRODUCT")
        .args(["run", "pair", "--catalog"])
        .arg(&catalog)
        .arg("--dataset-cache")
        .arg(directory.path().join("cache"))
        .arg("--store")
        .arg(&store)
        .arg("--at")
        .arg(format!("HEAD={head}"))
        .arg("--at")
        .arg(format!("HEAD~1={previous}"))
        .args(["--repetitions", "1", "--json"])
        .output()
        .unwrap();
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(
        output.status.success(),
        "{result}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let at = result["at"].as_array().unwrap();
    assert_eq!(at.len(), 2, "{result}");
    assert_eq!(at[0]["reference"], "HEAD", "{result}");
    assert_eq!(at[1]["reference"], "HEAD~1", "{result}");
    assert_ne!(at[0]["commit"], at[1]["commit"], "{result}");
    assert_ne!(
        at[0]["output"]["store_records"]["session_id"],
        at[1]["output"]["store_records"]["session_id"],
        "{result}"
    );
    for target in at {
        assert_eq!(
            target["commit"].as_str().map(str::len),
            Some(40),
            "{target}"
        );
        let records = target["output"]["store_records"]["records"]
            .as_array()
            .unwrap();
        assert_eq!(records.len(), 2, "{target}");
        assert_eq!(target["output"]["completed_run_count"], 2, "{target}");
        let runs = target["output"]["runs"].as_array().unwrap();
        assert_eq!(
            runs.iter()
                .map(|run| run["case_id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["tiny-read", "tiny-mutate"],
            "{target}"
        );
        for run in runs {
            assert_eq!(
                run["product"]["requested_commit"], target["commit"],
                "{run}"
            );
        }
    }
    let report = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .current_dir(repository_root())
        .env_remove("OMNIGRAPH_BENCH_PRODUCT")
        .args(["report", "pair", "--catalog"])
        .arg(&catalog)
        .arg("--store")
        .arg(&store)
        .arg("--json")
        .output()
        .unwrap();
    let series: serde_json::Value = serde_json::from_slice(&report.stdout).unwrap();
    assert!(
        report.status.success(),
        "{series}\n{}",
        String::from_utf8_lossy(&report.stderr)
    );
    let groups = series["groups"].as_array().unwrap();
    assert_eq!(groups.len(), 2, "{series}");
    let harness = commit_of("HEAD");
    let mut order = Vec::new();
    for group in groups {
        assert_eq!(
            group["harness_commits"],
            serde_json::json!([harness]),
            "one instrument measured both refs: {group}"
        );
        let rows = group["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 2, "{series}");
        for row in rows {
            assert_eq!(row["sut"], "product-binary", "{row}");
            assert_eq!(row["harness_commit"], harness.as_str(), "{row}");
            assert_eq!(row["status"], "complete", "{row}");
            assert_eq!(row["observed_repetitions"], 1, "{row}");
            order.push((
                row["invoked_at_unix_ms"].as_u64().unwrap(),
                row["case_id"].as_str().unwrap(),
                row["commit"].as_str().unwrap(),
            ));
        }
    }
    order.sort();
    let head_commit = at[0]["commit"].as_str().unwrap();
    let previous_commit = at[1]["commit"].as_str().unwrap();
    assert_eq!(
        order
            .iter()
            .map(|(_, case, commit)| (*case, *commit))
            .collect::<Vec<_>>(),
        [
            ("tiny-read", head_commit),
            ("tiny-read", previous_commit),
            ("tiny-mutate", head_commit),
            ("tiny-mutate", previous_commit),
        ],
        "the refs run interleaved per scenario: {series}"
    );
}

/// `run concurrent-writes --at HEAD=<product> --at HEAD~1=<product>
/// --server`: each ref's server is the `omnigraph-server` beside its
/// `omnigraph`, every swept point is put once per ref, and `report` reads them.
#[test]
#[cfg(not(debug_assertions))]
fn the_server_route_starts_the_products_server_per_repetition_at_each_ref() {
    let (Some(product), Some(server)) = (
        std::env::var_os("OMNIGRAPH_BENCH_PRODUCT"),
        std::env::var_os("OMNIGRAPH_BENCH_SERVER_PRODUCT"),
    ) else {
        eprintln!(
            "skipping the server route at two refs: OMNIGRAPH_BENCH_PRODUCT and OMNIGRAPH_BENCH_SERVER_PRODUCT name no binaries"
        );
        return;
    };
    let directory = tempfile::tempdir().unwrap();
    let store = directory.path().join("store");
    let catalog = repository_root().join("benchmarks");
    let product = repository_root().join(&product).display().to_string();
    let head = product_claiming(directory.path(), &product, &commit_of("HEAD"));
    let previous = product_claiming(directory.path(), &product, &commit_of("HEAD~1"));
    std::os::unix::fs::symlink(
        repository_root().join(&server),
        directory.path().join("omnigraph-server"),
    )
    .unwrap();
    let output = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .current_dir(repository_root())
        .env_remove("OMNIGRAPH_BENCH_PRODUCT")
        .env_remove("OMNIGRAPH_BENCH_SERVER_PRODUCT")
        .args(["run", "concurrent-writes", "--catalog"])
        .arg(&catalog)
        .arg("--dataset-cache")
        .arg(directory.path().join("cache"))
        .arg("--store")
        .arg(&store)
        .arg("--at")
        .arg(format!("HEAD={head}"))
        .arg("--at")
        .arg(format!("HEAD~1={previous}"))
        .arg("--server")
        .args(["--warmup-seconds", "0", "--duration-seconds", "2"])
        .args(["--repetitions", "1", "--json"])
        .output()
        .unwrap();
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(
        output.status.success(),
        "{result}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let at = result["at"].as_array().unwrap();
    assert_eq!(at.len(), 2, "{result}");
    assert_ne!(at[0]["commit"], at[1]["commit"], "{result}");
    let mut servers = Vec::new();
    for target in at {
        let records = target["output"]["store_records"]["records"]
            .as_array()
            .unwrap();
        assert_eq!(
            records.len(),
            5,
            "one record per swept worker count: {target}"
        );
        let runs = target["output"]["runs"].as_array().unwrap();
        assert_eq!(runs.len(), 5, "{target}");
        for run in runs {
            assert_eq!(run["case_id"], "concurrent-writes", "{run}");
            assert_eq!(
                run["product"]["requested_commit"], target["commit"],
                "{run}"
            );
            let server = &run["product"]["server"]["executable_sha256"];
            assert_eq!(server.as_str().map(str::len), Some(64), "{run}");
            servers.push(server.clone());
            for sample in run["samples"].as_array().unwrap() {
                assert_eq!(sample["outcome"], "expectations-passed", "{sample}");
                assert_eq!(&sample["server_executable_sha256"], server, "{sample}");
            }
        }
    }
    servers.dedup();
    assert_eq!(
        servers.len(),
        1,
        "both refs take the one server binary beside their `omnigraph`, which a build that names no commit admits beside any ref: {servers:?}"
    );
    let report = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .current_dir(repository_root())
        .env_remove("OMNIGRAPH_BENCH_PRODUCT")
        .env_remove("OMNIGRAPH_BENCH_SERVER_PRODUCT")
        .args(["report", "concurrent-writes", "--catalog"])
        .arg(&catalog)
        .arg("--store")
        .arg(&store)
        .arg("--json")
        .output()
        .unwrap();
    let series: serde_json::Value = serde_json::from_slice(&report.stdout).unwrap();
    assert!(
        report.status.success(),
        "{series}\n{}",
        String::from_utf8_lossy(&report.stderr)
    );
    let rows: Vec<&serde_json::Value> = series["groups"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|group| group["rows"].as_array().unwrap())
        .collect();
    assert_eq!(rows.len(), 10, "five points per ref: {series}");
    for row in rows {
        assert_eq!(row["sut"], "product-server", "{row}");
        assert_eq!(row["status"], "complete", "{row}");
        assert_eq!(row["observed_repetitions"], 1, "{row}");
    }
    let roots: Vec<_> = std::fs::read_dir(store.join("servers"))
        .map(|entries| entries.map(|e| e.unwrap().path()).collect())
        .unwrap_or_default();
    assert!(
        roots.is_empty(),
        "cluster roots left after the run: {roots:?}"
    );
}

/// A product whose `version --json` writes another storage format is
/// refused before any run: nothing is measured, no record is put.
#[test]
#[cfg(not(debug_assertions))]
fn clone_route_at_refuses_a_product_writing_another_schema() {
    let directory = tempfile::tempdir().unwrap();
    let store = directory.path().join("store");
    let fake = directory.path().join("omnigraph-other-schema");
    fs::write(
        &fake,
        "#!/bin/sh\nprintf '%s' '{\"version\":\"0.0.0\",\"commit\":null,\"http_contract\":\"none\",\"internal_schema\":{\"writes\":1,\"reads\":[1]}}'\n",
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&fake, fs::Permissions::from_mode(0o755)).unwrap();
    }
    let output = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .current_dir(repository_root())
        .env_remove("OMNIGRAPH_BENCH_PRODUCT")
        .args(["run", "e2e-query-scan", "--config"])
        .arg(repository_root().join("benchmarks/benchmarks.yaml"))
        .arg("--dataset-cache")
        .arg(directory.path().join("cache"))
        .arg("--store")
        .arg(&store)
        .arg("--at")
        .arg(format!("HEAD={}", fake.display()))
        .args(["--repetitions", "1", "--json"])
        .output()
        .unwrap();
    assert!(
        !output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let text = result.to_string();
    assert!(text.contains("not_comparable"), "{text}");
    assert!(text.contains("writes internal schema v1"), "{text}");
    assert!(
        !store.join("records").exists(),
        "records written by a refused run"
    );
}

#[test]
fn suite_run_checks_selection_before_execution_guards() {
    Command::cargo_bin("omnigraph-bench")
        .expect("benchmark binary")
        .args([
            "suite",
            "run",
            benchmark_path("suites/local-smoke/suite-v1.yaml")
                .to_str()
                .expect("UTF-8 path"),
            "--case",
            "does-not-exist",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains("unknown_case_selector"));
}

#[test]
fn case_list_rejects_duplicate_catalog_identity() {
    let directory = tempfile::tempdir().expect("temporary directory");
    for child in ["cases", "fixtures", "workloads"] {
        fs::create_dir(directory.path().join(child)).unwrap();
    }
    for relative in ["fixtures/tiny_graph.gqt", "workloads/tiny_read.gqt"] {
        fs::copy(benchmark_path(relative), directory.path().join(relative)).unwrap();
    }
    let cases = directory.path().join("cases");
    let source = fs::read_to_string(benchmark_path("cases/tiny-read.case-v1.yaml")).unwrap();
    fs::write(cases.join("a.case-v1.yaml"), &source).unwrap();
    fs::write(
        cases.join("b.case-v1.yaml"),
        source.replace("id: tiny-read", "id: tiny-read-alias"),
    )
    .unwrap();
    Command::cargo_bin("omnigraph-bench")
        .expect("benchmark binary")
        .args(["case", "list", cases.to_str().unwrap(), "--json"])
        .assert()
        .failure()
        .stdout(predicate::str::contains("duplicate_point_id"));
}

#[test]
fn archived_legacy_point_keeps_its_original_identity() {
    let case = omnigraph_bench::legacy::case::parse_case(include_str!(
        "../fixtures/legacy/branch-merge-d50-warm.case-v1.yaml"
    ))
    .into_result()
    .unwrap();
    assert_eq!(
        case.point_id,
        "96b753e93dfed18c29e9f28f7181661cee413bfb4dbd6e31671b6f7418f71ffc"
    );
}

#[test]
fn archive_verify_accepts_an_empty_authority_without_inventing_records() {
    let archive = tempfile::tempdir().expect("temporary archive");
    let output = Command::cargo_bin("omnigraph-bench")
        .expect("benchmark binary")
        .args([
            "archive",
            "verify",
            archive.path().to_str().expect("UTF-8 path"),
            "--json",
        ])
        .output()
        .expect("verify archive");

    assert!(output.status.success(), "{output:?}");
    let verification: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("archive verification JSON");
    assert_eq!(verification["ok"], true);
    assert_eq!(verification["archive_format_version"], 1);
    assert_eq!(verification["record_count"], 0);
    assert_eq!(
        verification["authority_inventory_sha256"]
            .as_str()
            .unwrap()
            .len(),
        64
    );
    assert!(verification.get("records").is_none());
}

#[test]
fn archive_verify_fails_closed_for_a_missing_root() {
    let directory = tempfile::tempdir().expect("temporary parent");
    let missing = directory.path().join("missing");
    let output = Command::cargo_bin("omnigraph-bench")
        .expect("benchmark binary")
        .args([
            "archive",
            "verify",
            missing.to_str().expect("UTF-8 path"),
            "--json",
        ])
        .output()
        .expect("verify missing archive");

    assert!(!output.status.success(), "{output:?}");
    let failure: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("archive failure JSON");
    assert_eq!(failure["ok"], false);
    assert_eq!(failure["error"]["code"], "archive_root_invalid");
}

#[test]
fn archive_reconcile_reports_a_definitely_absent_candidate() {
    let archive = tempfile::tempdir().expect("temporary archive");
    let digest = "a".repeat(64);
    let output = Command::cargo_bin("omnigraph-bench")
        .expect("benchmark binary")
        .args([
            "archive",
            "reconcile",
            archive.path().to_str().expect("UTF-8 path"),
            "--invocation-id",
            "01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "--record-sha256",
            &digest,
            "--json",
        ])
        .output()
        .expect("reconcile absent publication");

    assert!(!output.status.success(), "{output:?}");
    let reconciliation: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("reconciliation JSON");
    assert_eq!(reconciliation["ok"], false);
    assert_eq!(reconciliation["outcome"]["status"], "absent");
    assert_eq!(
        reconciliation["outcome"]["candidate"]["record_sha256"],
        digest
    );
    assert_eq!(
        reconciliation["archive_root"],
        archive.path().to_string_lossy().as_ref()
    );
}

#[cfg(unix)]
#[test]
fn json_failures_remain_json_for_non_utf8_archive_and_projection_paths() {
    use std::os::unix::ffi::OsStringExt;

    let directory = tempfile::tempdir().expect("temporary parent");
    let non_utf8 = directory
        .path()
        .join(std::ffi::OsString::from_vec(b"missing-\xff".to_vec()));

    for (arguments, path_flag) in [
        (vec!["archive", "verify"], None),
        (vec!["projection", "list-points"], Some("--root")),
    ] {
        let mut command = Command::cargo_bin("omnigraph-bench").expect("benchmark binary");
        command.args(arguments);
        if let Some(flag) = path_flag {
            command.arg(flag);
        }
        command.arg(&non_utf8).arg("--json");
        let output = command.output().expect("run JSON failure command");
        assert!(!output.status.success(), "{output:?}");
        let failure: serde_json::Value = serde_json::from_slice(&output.stdout)
            .unwrap_or_else(|error| panic!("failure must be JSON: {error}; output={output:?}"));
        assert_eq!(failure["ok"], false);
        assert!(
            failure["error"]["path"]
                .as_str()
                .expect("lossy path string")
                .contains("missing-")
        );
    }
}

#[test]
fn projection_export_reports_on_the_stream_its_rows_do_not_use() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let store = directory.path().join("store");
    fs::create_dir_all(store.join("records")).expect("store records");
    fs::write(
        store
            .join("records")
            .join(format!("{}.json", "0".repeat(64))),
        b"{}",
    )
    .expect("a record whose bytes do not hash to its name");
    let store = store.to_str().expect("UTF-8 store path");
    let absent = directory.path().join("absent");
    let absent = absent.to_str().expect("UTF-8 catalog path");
    let export = |arguments: &[&str]| {
        Command::cargo_bin("omnigraph-bench")
            .expect("benchmark binary")
            .args(["projection", "export", "--json"])
            .args(arguments)
            .output()
            .expect("run projection export")
    };

    for (arguments, pointer, expected) in [
        (
            vec!["--store", store],
            "/error/code",
            serde_json::json!("export_record_unreadable"),
        ),
        (
            vec!["--store", "gs://bucket/prefix"],
            "/diagnostics/0/path",
            serde_json::json!("store"),
        ),
        (
            vec!["--store", store, "--catalog", absent],
            "/cli_output_version",
            serde_json::json!(1),
        ),
    ] {
        let output = export(&arguments);
        assert!(!output.status.success(), "{output:?}");
        assert!(
            output.stdout.is_empty(),
            "stdout carries rows alone: {output:?}"
        );
        let failure: serde_json::Value = serde_json::from_slice(&output.stderr)
            .unwrap_or_else(|error| panic!("failure must be JSON on stderr: {error}; {output:?}"));
        assert_eq!(failure["ok"], false, "{arguments:?}");
        assert_eq!(failure.pointer(pointer), Some(&expected), "{failure}");
    }

    let rows = directory.path().join("rows.jsonl");
    let previous = b"{\"type\":\"Catalog\",\"id\":\"previous\"}\n";
    fs::write(&rows, previous).expect("a previous export");
    let output = export(&[
        "--store",
        store,
        "--out",
        rows.to_str().expect("UTF-8 out path"),
    ]);
    assert!(!output.status.success(), "{output:?}");
    let failure: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("with --out the report is on stdout");
    assert_eq!(failure["error"]["code"], "export_record_unreadable");
    assert_eq!(
        fs::read(&rows).expect("the --out file"),
        previous,
        "an export that stops leaves the --out file as it was"
    );

    let empty = directory.path().join("empty");
    fs::create_dir_all(empty.join("records")).expect("empty store records");
    let catalog = repository_root().join("benchmarks");
    let output = export(&[
        "--store",
        empty.to_str().expect("UTF-8 store path"),
        "--catalog",
        catalog.to_str().expect("UTF-8 catalog path"),
    ]);
    assert!(output.status.success(), "{output:?}");
    let exported = String::from_utf8(output.stdout).expect("UTF-8 rows");
    assert!(exported.lines().count() > 0, "the catalog alone has rows");
    for line in exported.lines() {
        let row: serde_json::Value = serde_json::from_str(line).expect("a row is JSON");
        assert!(row.get("type").or(row.get("edge")).is_some(), "{line}");
    }
    let summary: serde_json::Value =
        serde_json::from_slice(&output.stderr).expect("the summary is JSON on stderr");
    assert_eq!(summary["rows"], exported.lines().count(), "{summary}");
}

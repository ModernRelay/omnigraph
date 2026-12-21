use std::fs;
use std::path::{Path, PathBuf};

use assert_cmd::Command;
use serde_json::Value;

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}
fn run(cwd: &Path, args: &[&str], ok: bool) -> Value {
    let output = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .current_dir(cwd)
        .args(args)
        .output()
        .unwrap();
    assert_eq!(
        output.status.success(),
        ok,
        "{args:?}: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    serde_json::from_slice(&output.stdout)
        .unwrap_or_else(|e| panic!("{args:?}: {e}: {}", String::from_utf8_lossy(&output.stdout)))
}
#[test]
fn public_inventory_is_sorted_complete_and_stable() {
    for kind in ["fixtures", "workloads", "scenarios"] {
        let first = run(&root(), &["list", kind, "--json"], true);
        assert_eq!(first, run(&root(), &["list", kind, "--json"], true));
        assert_eq!(first["cli_output_version"], 1);
        assert_eq!(first["ok"], true);
        let entries = first["value"]["entries"].as_array().unwrap();
        assert!(!entries.is_empty());
        assert!(
            entries.iter().all(|e| e["source"] == "available"),
            "{first}"
        );
        let field = if kind == "scenarios" { "id" } else { "path" };
        assert!(
            entries
                .windows(2)
                .all(|w| w[0][field].as_str() < w[1][field].as_str())
        );
        if kind == "scenarios" {
            let catalog =
                omnigraph_bench::catalog::Catalog::load(&root().join("benchmarks/benchmarks.yaml"))
                    .unwrap();
            let mut expected = catalog
                .definition
                .scenarios
                .iter()
                .map(|scenario| scenario.id.as_str())
                .collect::<Vec<_>>();
            expected.sort_unstable();
            assert_eq!(
                entries
                    .iter()
                    .map(|entry| entry["id"].as_str().unwrap())
                    .collect::<Vec<_>>(),
                expected
            );
            assert_eq!(
                first["value"]["suites"]["search"].as_array().unwrap().len(),
                2
            );
        }
    }
    for config in [
        "benchmarks/benchmarks.yaml",
        "benchmarks/custom.example.yaml",
    ] {
        let inventory = run(
            &root(),
            &["list", "fixtures", "--config", config, "--json"],
            true,
        );
        let preparation = inventory["value"]["entries"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["path"] == "fixtures/finbench/finbench_disjoint.gqt")
            .unwrap();
        assert_eq!(preparation["kind"], "preparation", "{config}");
        assert_eq!(preparation["source"], "available", "{config}");
    }
}
#[test]
fn shared_catalog_leaves_the_volume_to_the_host() {
    let shared =
        omnigraph_bench::catalog::Catalog::load(&root().join("benchmarks/benchmarks.yaml"))
            .unwrap()
            .definition;
    assert_eq!(shared.defaults.protocol.reset, None);
    assert_eq!(shared.scenarios.len(), 82);
    let (filesystem, reset) = if cfg!(target_os = "macos") {
        ("apfs", "local-clonefile")
    } else {
        ("xfs", "plain-copy")
    };
    for id in [
        "tiny-read",
        "branch-merge-d50-process-cold",
        "branch-merge-d50-history64",
    ] {
        let shown = run(&root(), &["show", id, "--json"], true);
        assert_eq!(
            shown["value"]["environment"]["backend"]["filesystem"], filesystem,
            "{id}"
        );
        assert_eq!(shown["value"]["protocol"]["reset"], reset, "{id}");
    }
    for suite in ["aws-xfs-process-cold", "aws-xfs-history64"] {
        assert_eq!(shared.suites[suite].len(), 1, "{suite}");
    }
}
#[test]
fn a_swept_scenario_shows_its_block_run_and_every_point() {
    let shown = run(&root(), &["show", "concurrent-writes", "--json"], true);
    let value = &shown["value"];
    assert_eq!(value["measured_step"]["ordinal"], 1);
    assert!(
        value["measured_step"]["text"]
            .as_str()
            .unwrap()
            .starts_with("--- concurrent measured\nwriter x${W}:"),
        "the entry echoes no step, so the block's text is read off the workload"
    );
    assert_eq!(value["repetitions"], 1);
    assert_eq!(
        value["block"],
        serde_json::json!({"warmup_seconds": 5, "duration_seconds": 30})
    );
    let points = value["points"].as_array().unwrap();
    assert_eq!(
        points
            .iter()
            .map(|point| point["sweep"]["W"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [1, 2, 4, 8, 16]
    );
    assert_eq!(points[0]["planned_sha256"], value["planned_sha256"]);
    let distinct: std::collections::BTreeSet<_> = points
        .iter()
        .map(|point| point["planned_sha256"].as_str().unwrap())
        .collect();
    assert_eq!(distinct.len(), 5, "every swept value is a point of its own");

    let single = run(&root(), &["show", "tiny-read", "--json"], true);
    assert!(single["value"].get("block").is_none());
    assert!(single["value"].get("points").is_none());
    let refused = run(
        &root(),
        &["run", "tiny-read", "--duration-seconds", "5", "--json"],
        false,
    );
    assert_eq!(refused["diagnostics"][0]["code"], "invalid_run_input");
    assert!(
        refused["diagnostics"][0]["message"]
            .as_str()
            .unwrap()
            .contains("measures no `--- concurrent measured` block"),
        "{refused}"
    );
}
#[test]
fn human_and_machine_help_need_no_catalog_or_cache() {
    let directory = tempfile::tempdir().unwrap();
    for args in [
        vec!["--help"],
        vec!["run", "--help"],
        vec!["help", "config"],
        vec!["help", "cache"],
        vec!["help", "suite", "run"],
    ] {
        Command::cargo_bin("omnigraph-bench")
            .unwrap()
            .current_dir(directory.path())
            .args(args)
            .assert()
            .success();
    }
    let help = run(directory.path(), &["help", "--json"], true);
    assert_eq!(help["value"]["config_version"], 2);
    let commands = help["value"]["commands"]["subcommands"].as_array().unwrap();
    for name in ["list", "show", "check", "run", "cache", "init", "help"] {
        assert!(commands.iter().any(|c| c["name"] == name));
    }
    assert!(
        !commands
            .iter()
            .any(|c| c["name"].as_str().unwrap().starts_with("__"))
    );
    assert!(
        help["value"]["required_combinations"]["show"]
            .as_str()
            .unwrap()
            .contains("exactly one")
    );
    assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 0);
}
#[test]
fn long_version_names_the_source_commit_and_tree_state_the_build_was_stamped_with() {
    let directory = tempfile::tempdir().unwrap();
    let version = |flag: &str| {
        let output = Command::cargo_bin("omnigraph-bench")
            .unwrap()
            .current_dir(directory.path())
            .arg(flag)
            .output()
            .unwrap();
        assert!(output.status.success(), "{flag}");
        String::from_utf8(output.stdout).unwrap()
    };
    let name = format!("omnigraph-bench {}", env!("CARGO_PKG_VERSION"));
    assert_eq!(version("-V"), format!("{name}\n"));

    let long = version("--version");
    let lines: Vec<&str> = long.lines().collect();
    assert_eq!(lines.len(), 3, "{long}");
    assert_eq!(lines[0], name);
    let commit = lines[1].strip_prefix("source commit: ").expect(&long);
    assert!(
        commit == "unknown"
            || ([40, 64].contains(&commit.len())
                && commit
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))),
        "{long}"
    );
    let dirty = lines[2].strip_prefix("source tree dirty: ").expect(&long);
    assert!(["true", "false", "unknown"].contains(&dirty), "{long}");
}
#[test]
fn argument_and_domain_errors_have_versioned_json() {
    for args in [
        vec!["list", "nonsense", "--json"],
        vec!["show", "--json"],
        vec!["run", "no-such-scenario", "--json"],
        vec!["show", "tiny-read", "--config", "missing.yaml", "--json"],
    ] {
        let result = run(&root(), &args, false);
        assert_eq!(result["cli_output_version"], 1);
        assert_eq!(result["ok"], false);
        assert!(!result["diagnostics"].as_array().unwrap().is_empty());
    }
}
#[test]
fn custom_yaml_and_workload_inspection_resolve_from_another_directory() {
    let directory = tempfile::tempdir().unwrap();
    let config = root().join("benchmarks/custom.example.yaml");
    let show = run(
        directory.path(),
        &[
            "show",
            "custom-tiny-read",
            "--config",
            config.to_str().unwrap(),
            "--json",
        ],
        true,
    );
    assert_eq!(show["value"]["measured_step"]["ordinal"], 1);
    assert_eq!(show["value"]["repetitions"], 5);
    assert!(Path::new(show["value"]["resolved_workload"].as_str().unwrap()).is_absolute());
    let workload = root().join("benchmarks/workloads/tiny_read.gqt");
    let steps = run(
        directory.path(),
        &["show", "--workload", workload.to_str().unwrap(), "--json"],
        true,
    );
    assert_eq!(
        steps["value"]["operations"][0]["text"]
            .as_str()
            .unwrap()
            .trim(),
        show["value"]["measured_step"]["text"]
            .as_str()
            .unwrap()
            .trim()
    );
    assert_eq!(steps["value"]["operations"][0]["in_loop"], false);
}
#[test]
#[cfg(debug_assertions)]
fn named_and_custom_runs_use_existing_release_guard_and_failure_evidence() {
    for args in [
        vec!["run", "tiny-read", "--json"],
        vec![
            "run",
            "--config",
            "benchmarks/custom.example.yaml",
            "--json",
        ],
    ] {
        let result = run(&root(), &args, false);
        assert_eq!(
            result["runner_output_version"],
            omnigraph_bench::RUNNER_OUTPUT_VERSION
        );
        assert_eq!(result["error"]["code"], "release_build_required");
        assert!(result["completed_runs"].as_array().unwrap().is_empty());
    }
}
fn copy_pair(directory: &Path) {
    fs::create_dir(directory.join("fixtures")).unwrap();
    fs::create_dir(directory.join("workloads")).unwrap();
    fs::copy(
        root().join("benchmarks/fixtures/tiny_graph.gqt"),
        directory.join("fixtures/tiny_graph.gqt"),
    )
    .unwrap();
    fs::copy(
        root().join("benchmarks/workloads/tiny_read.gqt"),
        directory.join("workloads/tiny_read.gqt"),
    )
    .unwrap();
}
#[test]
fn init_on_a_measured_block_writes_a_scenario_without_a_step() {
    let directory = tempfile::tempdir().unwrap();
    for folder in ["fixtures", "workloads"] {
        fs::create_dir(directory.path().join(folder)).unwrap();
        fs::copy(
            root()
                .join("benchmarks")
                .join(folder)
                .join("concurrent_writes.gqt"),
            directory.path().join(folder).join("concurrent_writes.gqt"),
        )
        .unwrap();
    }
    run(
        directory.path(),
        &[
            "init",
            "--fixture",
            "fixtures/concurrent_writes.gqt",
            "--workload",
            "workloads/concurrent_writes.gqt",
            "--step",
            "1",
            "--output",
            "custom.yaml",
            "--json",
        ],
        true,
    );
    let written = fs::read_to_string(directory.path().join("custom.yaml")).unwrap();
    assert!(!written.contains("measured_step"), "{written}");
    let show = run(
        directory.path(),
        &["show", "custom", "--config", "custom.yaml", "--json"],
        true,
    );
    assert_eq!(show["value"]["measured_step"]["ordinal"], 1);
    assert_eq!(show["value"]["block"]["duration_seconds"], 30);
    assert_eq!(show["value"]["repetitions"], 5);
    assert_eq!(show["value"]["points"].as_array().unwrap().len(), 5);
}
#[test]
fn init_emits_a_valid_exact_selector_and_never_replaces_existing_output() {
    let directory = tempfile::tempdir().unwrap();
    copy_pair(directory.path());
    let args = [
        "init",
        "--fixture",
        "fixtures/tiny_graph.gqt",
        "--workload",
        "workloads/tiny_read.gqt",
        "--step",
        "1",
        "--output",
        "custom.yaml",
        "--json",
    ];
    let output = run(directory.path(), &args, true);
    assert_eq!(output["value"]["scenario"], "custom");
    let before = fs::read(directory.path().join("custom.yaml")).unwrap();
    let show = run(
        directory.path(),
        &["show", "custom", "--config", "custom.yaml", "--json"],
        true,
    );
    let source =
        omnigraph_bench::gqt_case::read_source(&directory.path().join("workloads/tiny_read.gqt"))
            .unwrap();
    assert_eq!(
        show["value"]["measured_step"]["text"],
        source.parse().unwrap().steps()[0].source
    );
    run(directory.path(), &args, false);
    assert_eq!(
        fs::read(directory.path().join("custom.yaml")).unwrap(),
        before
    );
    let invalid = [
        "init",
        "--fixture",
        "fixtures/tiny_graph.gqt",
        "--workload",
        "workloads/tiny_read.gqt",
        "--step",
        "999",
        "--output",
        "bad.yaml",
        "--json",
    ];
    run(directory.path(), &invalid, false);
    assert!(!directory.path().join("bad.yaml").exists());
}
#[test]
#[cfg(unix)]
fn init_refuses_a_symlink_and_output_outside_the_common_source_root() {
    let directory = tempfile::tempdir().unwrap();
    copy_pair(directory.path());
    fs::write(directory.path().join("sentinel"), "untouched").unwrap();
    std::os::unix::fs::symlink("sentinel", directory.path().join("custom.yaml")).unwrap();
    let args = [
        "init",
        "--fixture",
        "fixtures/tiny_graph.gqt",
        "--workload",
        "workloads/tiny_read.gqt",
        "--step",
        "1",
        "--output",
        "custom.yaml",
        "--json",
    ];
    run(directory.path(), &args, false);
    assert_eq!(
        fs::read_to_string(directory.path().join("sentinel")).unwrap(),
        "untouched"
    );
    fs::create_dir(directory.path().join("nested")).unwrap();
    let mut nested = args;
    nested[8] = "nested/custom.yaml";
    run(directory.path(), &nested, false);
    assert!(!directory.path().join("nested/custom.yaml").exists());
}
#[test]
fn cache_misses_and_missing_sources_are_observations_without_filesystem_writes() {
    let directory = tempfile::tempdir().unwrap();
    copy_pair(directory.path());
    fs::copy(
        root().join("benchmarks/custom.example.yaml"),
        directory.path().join("custom.yaml"),
    )
    .unwrap();
    let args = [
        "cache",
        "status",
        "custom-tiny-read",
        "--config",
        "custom.yaml",
        "--dataset-cache",
        "missing-cache",
        "--json",
    ];
    let result = run(directory.path(), &args, true);
    assert_eq!(result["value"]["cache"], "missing");
    assert_eq!(result["value"]["source"], "available");
    assert!(!directory.path().join("missing-cache").exists());
    fs::copy(
        directory.path().join("workloads/tiny_read.gqt"),
        directory.path().join("fixtures/tiny_graph.gqt"),
    )
    .unwrap();
    let invalid = run(directory.path(), &args, false);
    assert_eq!(invalid["value"]["source"], "invalid");
    let inventory = run(
        directory.path(),
        &["list", "fixtures", "--config", "custom.yaml", "--json"],
        true,
    );
    assert_eq!(inventory["value"]["entries"][0]["kind"], "fixture");
    assert_eq!(inventory["value"]["entries"][0]["source"], "invalid");
    fs::remove_file(directory.path().join("fixtures/tiny_graph.gqt")).unwrap();
    let result = run(directory.path(), &args, true);
    assert_eq!(result["value"]["source"], "missing");
    assert_eq!(result["value"]["cache"], "unknown");
    fs::write(directory.path().join("workloads/tiny_read.gqt"), "not GQT").unwrap();
    let invalid = run(directory.path(), &args, false);
    assert_eq!(invalid["value"]["source"], "invalid");
    assert!(!invalid["diagnostics"].as_array().unwrap().is_empty());
    let page = run(
        directory.path(),
        &[
            "cache",
            "list",
            "--dataset-cache",
            "missing-cache",
            "--json",
        ],
        true,
    );
    assert!(page["value"]["entries"].as_array().unwrap().is_empty());
    assert!(!directory.path().join("missing-cache").exists());
}

#[test]
#[cfg(unix)]
fn cache_list_failures_preserve_entries_cursor_and_diagnostics() {
    use nix::fcntl::{Flock, FlockArg};
    let directory = tempfile::tempdir().unwrap();
    let first_key = "a".repeat(64);
    let second_key = "b".repeat(64);
    let first = directory.path().join(&first_key);
    let second = directory.path().join(&second_key);
    for entry in [&first, &second] {
        fs::create_dir(entry).unwrap();
        fs::write(entry.join("lock"), "").unwrap();
    }
    let args = [
        "cache",
        "list",
        "--dataset-cache",
        ".",
        "--verify",
        "--limit",
        "1",
        "--json",
    ];
    let missing = run(directory.path(), &args, true);
    assert_eq!(missing["value"]["entries"][0]["cache"], "missing");
    let owner = Flock::lock(
        fs::File::open(first.join("lock")).unwrap(),
        FlockArg::LockExclusiveNonblock,
    )
    .unwrap();
    let busy = run(directory.path(), &args, true);
    assert_eq!(busy["value"]["entries"][0]["cache"], "busy");
    drop(owner);
    for state in ["invalid", "incomplete", "unknown"] {
        match state {
            "invalid" => fs::write(first.join("dataset-build.json"), "{broken").unwrap(),
            "incomplete" => {
                fs::remove_file(first.join("dataset-build.json")).unwrap();
                fs::create_dir(first.join("active")).unwrap();
            }
            "unknown" => fs::remove_file(first.join("lock")).unwrap(),
            _ => unreachable!(),
        }
        let page = run(directory.path(), &args, false);
        assert_eq!(page["ok"], false);
        assert_eq!(page["value"]["entries"][0]["cache"], state);
        assert_eq!(page["value"]["next_cursor"], first_key);
        assert_eq!(
            page["diagnostics"][0]["path"],
            first.canonicalize().unwrap().to_str().unwrap()
        );
        assert_eq!(
            page["diagnostics"][0]["code"],
            page["value"]["entries"][0]["diagnostic"]["code"]
        );
        Command::cargo_bin("omnigraph-bench")
            .unwrap()
            .current_dir(directory.path())
            .args(&args[..args.len() - 1])
            .assert()
            .failure();
    }
    let next = run(
        directory.path(),
        &[
            "cache",
            "list",
            "--dataset-cache",
            ".",
            "--after",
            &first_key,
            "--json",
        ],
        true,
    );
    assert_eq!(next["value"]["entries"][0]["key"], second_key);
    assert_eq!(next["value"]["entries"][0]["cache"], "missing");
    assert_eq!(next["value"]["next_cursor"], Value::Null);
}

#[test]
#[cfg(unix)]
fn non_utf8_cache_paths_return_json_diagnostics_instead_of_panicking() {
    use std::os::unix::ffi::OsStringExt;
    let directory = tempfile::tempdir().unwrap();
    let path = directory
        .path()
        .join(std::ffi::OsString::from_vec(b"cache-\xff".to_vec()));
    let output = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .args(["cache", "list", "--dataset-cache"])
        .arg(&path)
        .arg("--json")
        .output()
        .unwrap();
    assert!(!output.status.success());
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["cli_output_version"], 1);
    assert_eq!(
        result["diagnostics"][0]["code"],
        "output_serialization_failed"
    );
    assert!(!path.exists());
}

#[test]
fn served_preflight_rejects_incompatible_selection_before_acquisition() {
    use omnigraph_bench::gqt_served::{
        ServerArtifactV1, ServerBuildAttestationV1, ServerDatasetAttestationV1,
        ServerDeploymentReceiptV1, canonical_endpoint,
    };

    let directory = tempfile::tempdir().unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let config = root().join("benchmarks/benchmarks.yaml");
    let catalog = omnigraph_bench::catalog::Catalog::load(&config).unwrap();
    let served = omnigraph_bench::catalog::served_environment(
        omnigraph_bench::case::Backend::LocalFs {
            filesystem: omnigraph_bench::case::LocalFilesystem::Apfs,
            storage_class: omnigraph_bench::case::LocalStorageClass::NvmeSsd,
        },
        omnigraph_bench::case::NetworkPosition::SameHost,
    );
    let first = &catalog.plan_in("e2e-query-count", &served).unwrap();
    let receipt = ServerDeploymentReceiptV1 {
        format_version: 1,
        endpoint_sha256: omnigraph_bench::gqt_case::sha256_bytes(
            canonical_endpoint(&url).unwrap().as_bytes(),
        ),
        graph: "bench".into(),
        server: ServerBuildAttestationV1 {
            package_version: "0.13.0".into(),
            source_commit: "a".repeat(40),
            source_tree_dirty: false,
            profile: "release".into(),
            cargo_opt_level: "2".into(),
            debug_assertions: false,
            artifact: ServerArtifactV1::Image {
                sha256: "b".repeat(64),
            },
            target_triple: None,
            rustc_version: None,
            engine: None,
        },
        backend: first.definition.environment.backend.clone(),
        dataset: ServerDatasetAttestationV1 {
            recipe_sha256: first.recipe_sha256.clone(),
            logical_content_sha256: "c".repeat(64),
            algorithm: omnigraph_bench::dataset_identity::DATASET_LOGICAL_ALGORITHM.into(),
        },
        machine: None,
    };
    receipt.bind(first).unwrap();
    fs::write(
        directory.path().join("receipt.json"),
        serde_json::to_vec(&receipt).unwrap(),
    )
    .unwrap();

    for (selector, token_env, code, detail) in [
        (
            "query-shapes",
            None,
            "invalid_scenario",
            "matching admitted local-filesystem environment",
        ),
        (
            "tiny-read",
            None,
            "invalid_scenario",
            "matching admitted local-filesystem environment",
        ),
        (
            "e2e-query-count-bare",
            None,
            "invalid_run_input",
            "dataset recipe",
        ),
        (
            first.definition.id.as_str(),
            Some("OMNIGRAPH_BENCH_SOURCE_GIT_COMMIT"),
            "invalid_server_input",
            "runtime namespaces",
        ),
        (
            first.definition.id.as_str(),
            Some("LANCE_MEM_POOL_SIZE"),
            "invalid_server_input",
            "runtime namespaces",
        ),
    ] {
        let mut command = Command::cargo_bin("omnigraph-bench").unwrap();
        command
            .current_dir(directory.path())
            .timeout(std::time::Duration::from_secs(10))
            .args([
                "run",
                selector,
                "--config",
                config.to_str().unwrap(),
                &format!("--server={url}"),
                "--graph",
                "bench",
                "--server-receipt",
                "receipt.json",
                "--dataset-cache",
                "cache",
                "--archive",
                "archive",
                "--repetitions",
                "1",
                "--json",
            ]);
        if let Some(name) = token_env {
            command
                .args(["--server-token-env", name])
                .env(name, "credential-must-not-enter-provenance");
        }
        let output = command.output().unwrap();
        assert!(!output.status.success(), "{selector}");
        let result: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(result["cli_output_version"], 1, "{result}");
        assert_eq!(result["ok"], false, "{result}");
        assert_eq!(result["diagnostics"][0]["code"], code, "{result}");
        assert!(
            result["diagnostics"][0]["message"]
                .as_str()
                .unwrap()
                .contains(detail),
            "{result}"
        );
        for bytes in [&output.stdout, &output.stderr] {
            assert!(
                !String::from_utf8_lossy(bytes).contains("credential-must-not-enter-provenance")
            );
        }
        assert!(!directory.path().join("archive").exists());
        assert!(!directory.path().join("cache").exists());
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 1);
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    let output = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .current_dir(directory.path())
        .timeout(std::time::Duration::from_secs(10))
        .args([
            "run",
            "e2e-query-count",
            "--config",
            config.to_str().unwrap(),
            &format!("--server={url}"),
            "--graph",
            "bench",
            "--server-receipt",
            "receipt.json",
            "--dataset-cache",
            "cache",
            "--local-route",
            "read-through",
            "--repetitions",
            "1",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        result["diagnostics"][0]["code"], "invalid_run_input",
        "{result}"
    );
    assert!(
        result["diagnostics"][0]["message"]
            .as_str()
            .unwrap()
            .contains("a local route applies to engine-target scenarios only"),
        "{result}"
    );
    assert!(!directory.path().join("cache").exists());
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[test]
fn the_catalog_names_no_environment_and_no_twin() {
    let catalog =
        omnigraph_bench::catalog::Catalog::load(&root().join("benchmarks/benchmarks.yaml"))
            .unwrap();
    let source = fs::read_to_string(&catalog.path).unwrap();
    assert!(!source.contains("environment:"), "the run names where");
    for scenario in &catalog.definition.scenarios {
        assert!(
            !scenario.id.ends_with("-served") && !scenario.id.ends_with("-xfs"),
            "{} pins an environment in its name",
            scenario.id
        );
    }
    for suite in catalog.definition.suites.keys() {
        assert!(!suite.ends_with("-served"), "{suite}");
    }
    let workloads: Vec<_> = fs::read_dir(catalog.root.join("workloads"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with("_served.gqt"))
        .collect();
    assert!(workloads.is_empty(), "{workloads:?}");
}

/// `check` on an empty graph of the fixture's schema: a workload that compiles
/// passes with its rows ignored; one naming a property the schema lacks fails
/// with the step and the compiler's error.
#[test]
fn check_runs_a_workload_on_an_empty_graph_and_names_the_step_that_fails() {
    let directory = tempfile::tempdir().unwrap();
    copy_pair(directory.path());
    let read = fs::read_to_string(directory.path().join("workloads/tiny_read.gqt")).unwrap();
    fs::write(
        directory.path().join("workloads/broken_read.gqt"),
        read.replace("$i.val as $val", "$i.nope as $val"),
    )
    .unwrap();
    for (workload, name) in [
        ("workloads/tiny_read.gqt", "custom"),
        ("workloads/broken_read.gqt", "broken"),
    ] {
        run(
            directory.path(),
            &[
                "init",
                "--fixture",
                "fixtures/tiny_graph.gqt",
                "--workload",
                workload,
                "--step",
                "1",
                "--name",
                name,
                "--output",
                &format!("{name}.yaml"),
                "--json",
            ],
            true,
        );
    }
    let checked = run(
        directory.path(),
        &["check", "custom", "--catalog", "custom.yaml", "--json"],
        true,
    );
    assert_eq!(checked["ok"], true, "{checked}");
    assert_eq!(
        checked["value"]["scenarios"][0]["status"], "ok",
        "{checked}"
    );
    assert_eq!(checked["value"]["scenarios"][0]["steps"], 2, "{checked}");
    let failed = run(
        directory.path(),
        &["check", "broken", "--catalog", "broken.yaml", "--json"],
        false,
    );
    assert_eq!(failed["ok"], false, "{failed}");
    assert_eq!(
        failed["diagnostics"][0]["code"], "scenario_failed",
        "{failed}"
    );
    assert_eq!(failed["diagnostics"][0]["path"], "broken", "{failed}");
    let message = failed["diagnostics"][0]["message"].as_str().unwrap();
    assert!(
        message.contains("step 1 (query)") && message.contains("nope"),
        "{failed}"
    );
    assert_eq!(
        failed["value"]["scenarios"][0]["status"], "failed",
        "{failed}"
    );
    assert_eq!(failed["value"]["scenarios"][0]["steps"], 2, "{failed}");
}
/// `check` relaxes what depends on the data and drops the fixture's loads: a
/// fixture loading from a path that does not exist and a workload whose rows,
/// shape and `affected:` count are wrong check `ok`.
#[test]
fn check_relaxes_data_expectations_and_drops_the_fixture_loads() {
    let directory = tempfile::tempdir().unwrap();
    copy_pair(directory.path());
    let fixture = fs::read_to_string(directory.path().join("fixtures/tiny_graph.gqt")).unwrap()
        + "\n--- mutate\nload csv \"file:///nonexistent/check/items.csv\" into node:Item mode insert header\n--- expect ok\n";
    fs::write(directory.path().join("fixtures/loading_graph.gqt"), fixture).unwrap();
    let workload = fs::read_to_string(directory.path().join("workloads/tiny_read.gqt"))
        .unwrap()
        .replace("{\"key\":\"a\",\"val\":1}", "{\"key\":\"zzz\",\"val\":0}")
        .replace("key: String\nval: I64", "key: I64\nval: String")
        + "\n--- mutate\nquery add() { insert Item { key: \"c\", val: 3 } }\n--- expect affected: nodes=42 edges=3\n";
    fs::write(directory.path().join("workloads/wrong_read.gqt"), workload).unwrap();
    run(
        directory.path(),
        &[
            "init",
            "--fixture",
            "fixtures/loading_graph.gqt",
            "--workload",
            "workloads/wrong_read.gqt",
            "--step",
            "1",
            "--name",
            "relaxed",
            "--output",
            "relaxed.yaml",
            "--json",
        ],
        true,
    );
    let checked = run(
        directory.path(),
        &["check", "relaxed", "--catalog", "relaxed.yaml", "--json"],
        true,
    );
    assert_eq!(checked["ok"], true, "{checked}");
    assert_eq!(
        checked["value"]["scenarios"][0]["status"], "ok",
        "{checked}"
    );
    assert_eq!(checked["value"]["scenarios"][0]["steps"], 3, "{checked}");
}
/// `check --sources`: a present `file://` source `ok` named once with both scenarios, a
/// missing one `missing`, a workload's source outside the fixture's directory `ok` and its
/// `s3://` source `denied` as the run has them, a `--- csv` section no source; exit 0, 1, 2.
#[test]
fn check_sources_probes_every_load_csv_source_once_by_the_engine() {
    let directory = tempfile::tempdir().unwrap();
    copy_pair(directory.path());
    fs::create_dir(directory.path().join("sources")).unwrap();
    let sources = directory.path().join("sources").canonicalize().unwrap();
    fs::write(sources.join("items.csv"), "key,val\nc,3\n").unwrap();
    fs::create_dir(directory.path().join("other")).unwrap();
    let other = directory.path().join("other").canonicalize().unwrap();
    fs::write(other.join("more.csv"), "key,val\ne,5\n").unwrap();
    let present = format!("file://{}/items.csv", sources.display());
    let missing = format!("file://{}/absent.csv", sources.display());
    let elsewhere = format!("file://{}/more.csv", other.display());
    let bucket = "s3://absent-bucket/items.csv";
    let fixture = fs::read_to_string(directory.path().join("fixtures/tiny_graph.gqt")).unwrap()
        + &format!(
            "\n--- mutate\nload csv \"{present}\" into node:Item mode insert header\n--- expect ok\n"
        );
    fs::write(directory.path().join("fixtures/loading_graph.gqt"), fixture).unwrap();
    let read = fs::read_to_string(directory.path().join("workloads/tiny_read.gqt")).unwrap();
    fs::write(
        directory.path().join("workloads/loading_read.gqt"),
        read + &format!(
            "\n--- csv extra.csv\nkey,val\nd,4\n\n--- mutate\nload csv \"extra.csv\" into node:Item mode insert header\n--- expect ok\n\n--- mutate\nload csv \"{missing}\" into node:Item mode insert header\n--- expect ok\n\n--- mutate\nload csv \"{elsewhere}\" into node:Item mode insert header\n--- expect ok\n\n--- mutate\nload csv \"{bucket}\" into node:Item mode insert header\n--- expect ok\n"
        ),
    )
    .unwrap();
    let step = "  measured_step:\n    ordinal: 1\n    text: |\n      --- query branch: main\n      query items() {\n          match { $i: Item }\n          return { $i.key as $key, $i.val as $val }\n      }\n";
    fs::write(
        directory.path().join("sources.yaml"),
        format!(
            "version: 2\nscenarios:\n- id: clean\n  fixture: fixtures/loading_graph.gqt\n  workload: workloads/tiny_read.gqt\n{step}- id: loading\n  fixture: fixtures/loading_graph.gqt\n  workload: workloads/loading_read.gqt\n{step}suites:\n  both:\n  - clean\n  - loading\nrun:\n- clean\n"
        ),
    )
    .unwrap();
    let clean = run(
        directory.path(),
        &[
            "check",
            "clean",
            "--catalog",
            "sources.yaml",
            "--sources",
            "--json",
        ],
        true,
    );
    assert_eq!(clean["ok"], true, "{clean}");
    assert_eq!(clean["value"]["selection"], "clean", "{clean}");
    assert_eq!(
        clean["value"]["sources"],
        serde_json::json!([{"uri": present, "status": "ok", "detail": "12 bytes, no version id", "scenarios": ["clean"]}]),
        "{clean}"
    );
    let both = run(
        directory.path(),
        &[
            "check",
            "both",
            "--catalog",
            "sources.yaml",
            "--sources",
            "--json",
        ],
        false,
    );
    assert_eq!(both["ok"], false, "{both}");
    let rows = both["value"]["sources"].as_array().unwrap();
    assert_eq!(rows.len(), 4, "{both}");
    let by_uri = |uri: &str| {
        rows.iter()
            .find(|row| row["uri"] == uri)
            .unwrap_or_else(|| panic!("no row for {uri}: {both}"))
    };
    let absent = by_uri(&missing);
    assert_eq!(absent["status"], "missing", "{both}");
    assert!(
        absent["detail"]
            .as_str()
            .unwrap()
            .contains("could not resolve external Blob file target"),
        "{both}"
    );
    assert_eq!(
        absent["scenarios"],
        serde_json::json!(["loading"]),
        "{both}"
    );
    let shared = by_uri(&present);
    assert_eq!(shared["status"], "ok", "{both}");
    assert_eq!(
        shared["scenarios"],
        serde_json::json!(["clean", "loading"]),
        "{both}"
    );
    let outside = by_uri(&elsewhere);
    assert_eq!(outside["status"], "ok", "{both}");
    assert_eq!(outside["detail"], "12 bytes, no version id", "{both}");
    let refused = by_uri(bucket);
    assert_eq!(refused["status"], "denied", "{both}");
    assert!(
        refused["detail"]
            .as_str()
            .unwrap()
            .contains("new external Blob URI ingress is denied for this graph"),
        "{both}"
    );
    let diagnostics = both["diagnostics"].as_array().unwrap();
    assert_eq!(diagnostics.len(), 2, "{both}");
    assert_eq!(diagnostics[0]["code"], "source_missing", "{both}");
    assert_eq!(diagnostics[0]["path"], missing, "{both}");
    assert_eq!(diagnostics[1]["code"], "source_denied", "{both}");
    assert_eq!(diagnostics[1]["path"], bucket, "{both}");
    let unknown = Command::cargo_bin("omnigraph-bench")
        .unwrap()
        .current_dir(directory.path())
        .args([
            "check",
            "nope",
            "--catalog",
            "sources.yaml",
            "--sources",
            "--json",
        ])
        .output()
        .unwrap();
    assert_eq!(
        unknown.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&unknown.stdout)
    );
}
/// Two catalogs on one call: a name resolves in the first that declares it,
/// `show` names that catalog, `list --json` answers one inventory per catalog.
#[test]
fn several_catalogs_resolve_a_name_in_the_first_that_declares_it() {
    let directory = tempfile::tempdir().unwrap();
    copy_pair(directory.path());
    run(
        directory.path(),
        &[
            "init",
            "--fixture",
            "fixtures/tiny_graph.gqt",
            "--workload",
            "workloads/tiny_read.gqt",
            "--step",
            "1",
            "--output",
            "custom.yaml",
            "--json",
        ],
        true,
    );
    let custom = directory.path().canonicalize().unwrap().join("custom.yaml");
    let custom = custom.to_str().unwrap();
    let public = root()
        .join("benchmarks/benchmarks.yaml")
        .canonicalize()
        .unwrap();
    let public = public.to_str().unwrap();
    let listed = run(
        &root(),
        &[
            "list",
            "scenarios",
            "--catalog",
            "benchmarks",
            "--catalog",
            custom,
            "--json",
        ],
        true,
    );
    let catalogs = listed["value"]["catalogs"].as_array().unwrap();
    assert_eq!(catalogs.len(), 2, "{listed}");
    assert_eq!(catalogs[0]["config"], public, "{listed}");
    assert_eq!(catalogs[1]["config"], custom, "{listed}");
    assert_eq!(catalogs[1]["entries"][0]["id"], "custom", "{listed}");
    let shown = run(
        &root(),
        &[
            "show",
            "custom",
            "--catalog",
            "benchmarks",
            "--catalog",
            custom,
            "--json",
        ],
        true,
    );
    assert_eq!(shown["value"]["config"], custom, "{shown}");
    let shown = run(
        &root(),
        &[
            "show",
            "tiny-read",
            "--catalog",
            custom,
            "--catalog",
            "benchmarks",
            "--json",
        ],
        true,
    );
    assert_eq!(shown["value"]["config"], public, "{shown}");
    let missing = run(
        &root(),
        &[
            "show",
            "missing",
            "--catalog",
            "benchmarks",
            "--catalog",
            custom,
            "--json",
        ],
        false,
    );
    assert_eq!(
        missing["diagnostics"][0]["code"], "unknown_selection",
        "{missing}"
    );
    let message = missing["diagnostics"][0]["message"].as_str().unwrap();
    assert!(
        message.contains(custom) && message.contains(public),
        "{missing}"
    );
}

/// `--config` beside `--catalog` is a usage error; a catalog missing later in
/// the list fails naming its path; `--catalog` takes the catalog route past a
/// local file named like the scenario.
#[test]
fn catalog_flags_and_discovery_keep_names_independent_of_local_files() {
    let public = root().join("benchmarks");
    let public = public.to_str().unwrap();
    let config = root().join("benchmarks/benchmarks.yaml");
    let config = config.to_str().unwrap();
    for args in [
        [
            "list",
            "scenarios",
            "--config",
            config,
            "--catalog",
            public,
            "--json",
        ],
        [
            "run",
            "tiny-read",
            "--config",
            config,
            "--catalog",
            public,
            "--json",
        ],
    ] {
        let conflict = run(&root(), &args, false);
        assert_eq!(
            conflict["diagnostics"][0]["code"], "invalid_arguments",
            "{conflict}"
        );
    }
    let directory = tempfile::tempdir().unwrap();
    let empty = directory.path().join("empty");
    fs::create_dir(&empty).unwrap();
    let missing = run(
        &root(),
        &[
            "show",
            "tiny-read",
            "--catalog",
            public,
            "--catalog",
            empty.to_str().unwrap(),
            "--json",
        ],
        false,
    );
    assert_eq!(
        missing["diagnostics"][0]["code"], "config_read_error",
        "{missing}"
    );
    let message = missing["diagnostics"][0]["message"].as_str().unwrap();
    assert!(
        message.contains(empty.join("benchmarks.yaml").to_str().unwrap()),
        "{missing}"
    );
    fs::write(directory.path().join("tiny-read"), "not a case\n").unwrap();
    fs::write(
        directory.path().join("benchmarks.yaml"),
        "version: 2\nscenarios:\n- id: tiny-read\n  fixture: fixtures/absent.gqt\n  workload: workloads/absent.gqt\n  measured_step:\n    ordinal: 1\n    text: |\n      --- query branch: main\n      query items() { match { $i: Item } return { $i.key as $key } }\n",
    )
    .unwrap();
    let discovered = run(directory.path(), &["run", "tiny-read", "--json"], false);
    assert_eq!(
        discovered["diagnostics"][0]["code"], "invalid_scenario",
        "{discovered}"
    );
    let catalog = run(
        directory.path(),
        &["run", "tiny-read", "--catalog", ".", "--json"],
        false,
    );
    assert_eq!(
        catalog["diagnostics"][0]["code"], "invalid_scenario",
        "{catalog}"
    );
}

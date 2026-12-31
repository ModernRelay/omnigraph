use std::path::Path;
use std::process::Command;

/// A case cannot assert its own file-admission failure.
#[test]
fn csv_missing_fixture_is_refused_before_execution() {
    let fixture =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/runner/csv_missing_fixture.gqt");
    let text = std::fs::read_to_string(fixture).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("csv_missing_fixture.gqt");
    for extra in ["", "--- csv unrelated.csv\nname\nalice\n"] {
        std::fs::write(
            &path,
            text.replace("--- mutate", &format!("{extra}--- mutate")),
        )
        .unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
            .arg(&path)
            .arg("--artifacts")
            .arg(dir.path())
            .output()
            .unwrap();
        assert!(!output.status.success(), "accepted a missing CSV fixture");
        let summary = report(&output).1;
        assert_eq!(summary["code"], "invalid_case", "{summary}");
        assert!(
            summary["result"]["Err"]
                .as_str()
                .unwrap()
                .contains("names no `--- csv people.csv` section"),
            "{summary}"
        );
    }
}

#[test]
fn refuses_unknown_or_unobserved_faults() {
    let expected = if cfg!(tokio_unstable) {
        [
            "unknown seam",
            "was not crossed on occurrence",
            "was not crossed on occurrence",
            "was not crossed on occurrence",
        ]
    } else {
        [
            "DST runner is unavailable",
            "DST runner is unavailable",
            "DST runner is unavailable",
            "DST runner is unavailable",
        ]
    };
    for (name, expected) in [
        "unknown_fault",
        "unreached_fault",
        "spoofed_fault",
        "spoofed_error_fault",
    ]
    .into_iter()
    .zip(expected)
    {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/runner")
            .join(format!("{name}.gqt"));
        let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
            .arg(path)
            .output()
            .expect("run GQT worker refusal fixture");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "accepted {name}");
        assert!(stderr.contains(expected), "{name}: {stderr}");
    }
}

/// A scripted concurrent block runs under the DST runner only; an entry the
/// run never makes starves the block (the session names it), and one whose
/// next entry never arrives starves it after half the case budget.
#[test]
fn concurrent_block_refusals() {
    let expected = if cfg!(tokio_unstable) {
        [
            "has no door for step 1 (concurrent: gates)",
            "finished without its entry 2 `put no_such_object_is_ever_written`",
            "starved: neither an entry nor a request arrived for 4.0 s of wall time after entry 2 `start`",
        ]
    } else {
        [
            "has no door for step 1 (concurrent: gates)",
            "DST runner is unavailable",
            "DST runner is unavailable",
        ]
    };
    for (name, expected) in ["concurrent_on_engine", "starved_order", "starved_wall"]
        .into_iter()
        .zip(expected)
    {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/runner")
            .join(format!("{name}.gqt"));
        let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
            .arg(path)
            .output()
            .expect("run GQT concurrent fixture");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "accepted {name}");
        assert!(stderr.contains(expected), "{name}: {stderr}");
    }
}

#[cfg(tokio_unstable)]
#[test]
fn binary_dispatches_both_runner_modes() {
    let dst = Path::new(env!("CARGO_MANIFEST_DIR")).join("cases/dst_restart_preserves_rows.gqt");
    let normal =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("cases/second_merge_of_merged_branch.gqt");
    for path in [dst, normal] {
        let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
            .arg(&path)
            .output()
            .expect("execute case");
        assert!(
            output.status.success(),
            "{}: {}",
            path.display(),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[cfg(tokio_unstable)]
#[test]
fn file_deadline_bounds_the_worker() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/runner/deadline.gqt");
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(path)
        .output()
        .expect("run file deadline fixture");
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains("exceeded wall-time budget"), "{error}");
}

fn report(output: &std::process::Output) -> (std::path::PathBuf, serde_json::Value) {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let path = stdout
        .lines()
        .find_map(|line| line.strip_prefix("GQT report: "))
        .expect("terminal report path");
    let path = std::path::PathBuf::from(path);
    let value = serde_json::from_slice(&std::fs::read(&path).expect("read retained report"))
        .expect("structured summary");
    (path, value)
}

/// A free-running block replays under `--measure`, where each session's request
/// counts are replay-compared: its work on Lance's CPU pool takes no virtual
/// time, so one seed gives one schedule.
#[cfg(tokio_unstable)]
#[test]
fn free_running_block_replays_under_measure() {
    let case = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("cases/concurrent_free_running_block_replays_under_measure.gqt");
    let dir = tempfile::tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(case)
        .args(["--measure", "--artifacts"])
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(tokio_unstable)]
#[test]
fn trace_flag_retains_each_attempt_without_changing_replay() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let case = root.join("cases/dst_restart_preserves_rows.gqt");
    let original = std::fs::read(&case).unwrap();
    let artifacts = tempfile::tempdir().unwrap();
    let invoke = |trace: bool| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"));
        if trace {
            command.arg("--trace");
        }
        command
            .arg(&case)
            .args([
                "--target",
                "omnigraph-engine-dst",
                "--seed",
                "0",
                "--artifacts",
            ])
            .arg(artifacts.path())
            .output()
            .unwrap()
    };
    let plain = invoke(false);
    assert!(
        plain.status.success(),
        "{}",
        String::from_utf8_lossy(&plain.stderr)
    );
    assert!(!artifacts.path().join("trace").exists());
    let (_, plain_report) = report(&plain);
    let traced = invoke(true);
    assert!(
        traced.status.success(),
        "{}",
        String::from_utf8_lossy(&traced.stderr)
    );
    let (saved, traced_report) = report(&traced);
    let attempts = traced_report["attempts"].as_array().unwrap();
    assert_eq!(attempts.len(), 2);
    assert_ne!(attempts[0]["trace"], attempts[1]["trace"]);
    for (index, attempt) in attempts.iter().enumerate() {
        assert_eq!(attempt["input"], plain_report["attempts"][index]["input"]);
        assert_eq!(
            attempt["outcome"],
            plain_report["attempts"][index]["outcome"]
        );
        let path = Path::new(attempt["trace"].as_str().unwrap());
        assert!(path.starts_with(artifacts.path().canonicalize().unwrap()));
        let text = std::fs::read_to_string(path).unwrap();
        let records = text
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(records[0]["kind"], "start");
        assert_eq!(records[0]["format"], "omnigraph-gqt-diagnostic-trace");
        assert_eq!(records[0]["replay"], index);
        assert!(records[0].get("step").is_none());
        assert_eq!(records.last().unwrap()["kind"], "finish");
        assert_eq!(records.last().unwrap()["code"], "passed");
        assert!(records.last().unwrap()["step"].is_u64());
        for (index, record) in records.iter().enumerate() {
            assert_eq!(record["idx"], index);
        }
        for kind in ["operation", "evidence"] {
            assert!(
                records.iter().any(|r| r["kind"] == kind),
                "missing {kind}: {text}"
            );
        }
        assert!(
            records
                .iter()
                .any(|r| r["kind"] == "evidence" && r["record"] == "assertion")
        );
    }
    let replay = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg("--replay")
        .arg(saved)
        .output()
        .unwrap();
    assert!(
        replay.status.success(),
        "{}",
        String::from_utf8_lossy(&replay.stderr)
    );
    assert!(
        report(&replay).1["attempts"]
            .as_array()
            .unwrap()
            .iter()
            .all(|a| a.get("trace").is_none())
    );
    let repeated = invoke(true);
    assert!(repeated.status.success());
    assert_ne!(
        report(&repeated).1["attempts"][0]["trace"],
        attempts[0]["trace"]
    );
    assert_eq!(std::fs::read(case).unwrap(), original);
}

#[cfg(tokio_unstable)]
#[test]
fn trace_captures_engine_events_from_the_dst_thread() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let dir = tempfile::tempdir().unwrap();
    let case = dir.path().join("traversal.gqt");
    let source = std::fs::read_to_string(root.join("cases/variable_hops_on_a_chain.gqt")).unwrap();
    let source = source.replace(
        "target: omnigraph-engine\n    storage: local-filesystem",
        "target: omnigraph-engine-dst\n    storage: in-memory-object-store\n    seeds: [0]",
    );
    std::fs::write(&case, source).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(case)
        .args(["--trace", "--artifacts"])
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let (_, summary) = report(&output);
    let attempts = summary["attempts"].as_array().unwrap();
    assert_eq!(attempts.len(), 2);
    for attempt in attempts {
        let text = std::fs::read_to_string(attempt["trace"].as_str().unwrap()).unwrap();
        assert!(
            text.lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .any(|r| r["kind"] == "event"
                    && r["target"] == "omnigraph::traverse"
                    && r["fields"]["edge"] == "Knows"),
            "missing engine traversal event"
        );
    }
}

#[cfg(tokio_unstable)]
#[test]
fn trace_records_every_seam_crossing_with_its_step() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let dir = tempfile::tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(root.join("cases/dst_fault_on_second_merge.gqt"))
        .args(["--trace", "--artifacts"])
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let (_, summary) = report(&output);
    let attempts = summary["attempts"].as_array().unwrap();
    assert_eq!(attempts.len(), 2);
    for attempt in attempts {
        let text = std::fs::read_to_string(attempt["trace"].as_str().unwrap()).unwrap();
        let rows = text
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .collect::<Vec<_>>();
        let crossings = rows
            .iter()
            .filter(|row| row["kind"] == "seam_crossing")
            .collect::<Vec<_>>();
        let armed = crossings
            .iter()
            .filter(|row| row["seam"] == "branch_merge.post_authority_capture")
            .map(|row| {
                (
                    row["step"].as_u64(),
                    row["decision"].as_str().unwrap(),
                    row["effect"].as_str(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            armed.last(),
            Some(&(Some(5), "fire", Some("fail"))),
            "{text}"
        );
        assert!(
            armed[..armed.len() - 1]
                .iter()
                .all(|(_, decision, effect)| *decision == "pass" && effect.is_none()),
            "{text}"
        );
        let seams = crossings
            .iter()
            .map(|row| row["seam"].as_str().unwrap())
            .collect::<std::collections::BTreeSet<_>>();
        assert!(seams.len() > 1, "only {seams:?} crossed: {text}");
        assert!(
            crossings.iter().any(|row| row["step"].is_u64()),
            "no crossing carries its step: {text}"
        );
        assert!(
            rows.iter().all(|row| row["kind"] != "store_request"),
            "store rows without --measure: {text}"
        );
    }
}

#[cfg(tokio_unstable)]
#[test]
fn trace_flag_preserves_failure_and_reports_artifact_errors() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let dir = tempfile::tempdir().unwrap();
    let case = dir.path().join("failure.gqt");
    let original =
        std::fs::read_to_string(root.join("cases/dst_restart_preserves_rows.gqt")).unwrap();
    std::fs::write(
        &case,
        original.replace("nodes=1 edges=0", "nodes=2 edges=0"),
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(&case)
        .args([
            "--trace",
            "--target",
            "omnigraph-engine-dst",
            "--seed",
            "0",
            "--artifacts",
        ])
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(!output.status.success());
    let (_, summary) = report(&output);
    assert_eq!(summary["code"], "assertion_failed");
    assert_eq!(summary["attempts"].as_array().unwrap().len(), 2);
    assert!(
        summary["attempts"]
            .as_array()
            .unwrap()
            .iter()
            .all(|a| a["outcome"]["Ok"]["code"] == "assertion_failed")
    );
    for attempt in summary["attempts"].as_array().unwrap() {
        let text = std::fs::read_to_string(attempt["trace"].as_str().unwrap()).unwrap();
        let last: serde_json::Value = serde_json::from_str(text.lines().last().unwrap()).unwrap();
        assert_eq!(last["kind"], "finish");
        assert_eq!(last["code"], "assertion_failed");
    }
    let blocked = tempfile::tempdir().unwrap();
    std::fs::write(blocked.path().join("trace"), "not a directory").unwrap();
    let refused = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(&case)
        .args(["--trace", "--artifacts"])
        .arg(blocked.path())
        .output()
        .unwrap();
    assert!(!refused.status.success());
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("report_failed: create trace directory")
    );
}

#[cfg(tokio_unstable)]
#[test]
fn trace_and_measure_coexist_in_mixed_environments() {
    let case = Path::new(env!("CARGO_MANIFEST_DIR")).join("cases/dst_restart_preserves_rows.gqt");
    let dir = tempfile::tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(case)
        .args(["--trace", "--measure", "--artifacts"])
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let (_, summary) = report(&output);
    let attempts = summary["attempts"].as_array().unwrap();
    assert_eq!(attempts.len(), 5);
    for attempt in attempts {
        if attempt["seed"].is_null() {
            assert!(attempt.get("trace").is_none());
        } else {
            let trace = Path::new(attempt["trace"].as_str().unwrap());
            assert!(trace.is_file());
            assert!(
                !attempt["outcome"]["Ok"]["measurements"]
                    .as_array()
                    .unwrap()
                    .is_empty()
            );
            let text = std::fs::read_to_string(trace).unwrap();
            let stores = text
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|row| row["kind"] == "store_request")
                .collect::<Vec<_>>();
            assert!(
                stores
                    .iter()
                    .any(|row| row["session"] == "setup" && row["step"].is_null()),
                "no setup request before the first step: {text}"
            );
            assert!(
                stores
                    .iter()
                    .any(|row| row["session"] == "step" && row["step"].is_u64()),
                "no step request carries its step: {text}"
            );
            assert!(
                stores.iter().all(|row| row["verb"].is_string()
                    && row["path"].is_string()
                    && row["bytes"].is_u64()),
                "{text}"
            );
        }
    }
}

#[test]
fn trace_flag_requires_a_selected_dst_environment() {
    let case = Path::new(env!("CARGO_MANIFEST_DIR")).join("cases/dst_restart_preserves_rows.gqt");
    let dir = tempfile::tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(case)
        .args(["--trace", "--target", "omnigraph-engine", "--artifacts"])
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("has no door for --trace (request ledger)")
    );
    assert!(report(&output).1["attempts"].as_array().unwrap().is_empty());
    assert!(!dir.path().join("trace").exists());
}

#[test]
fn external_store_persists_mutation_and_restart_and_refuses_replay() {
    let case =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/runner/external_store.gqt");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for option_first in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let uri = format!("file://{}/graph", dir.path().display());
        runtime.block_on(async {
            let db = omnigraph::db::Omnigraph::init(&uri, "node Person { name: String @key }")
                .await
                .unwrap();
            omnigraph::Session::from_defaults(std::sync::Arc::new(db), Default::default())
                .load_jsonl(
                    "{\"type\":\"Person\",\"data\":{\"name\":\"alice\"}}",
                    omnigraph::loader::LoadMode::Overwrite,
                )
                .await
                .unwrap();
        });
        let mut command = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"));
        if option_first {
            command.args(["--store", &uri]).arg(&case);
        } else {
            command.arg(&case).args(["--store", &uri]);
        }
        let output = command.arg("--artifacts").arg(dir.path()).output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let (saved, summary) = report(&output);
        assert_eq!(summary["attempts"][0]["input"]["store"], uri);
        assert!(!String::from_utf8_lossy(&output.stdout).contains("GQT replay: "));
        assert!(
            summary["attempts"][0]["outcome"]["Ok"]["observations"]
                .as_array()
                .unwrap()
                .iter()
                .any(|event| event == "lifetime: opened generation 0")
        );
        #[cfg(tokio_unstable)]
        for event in summary["attempts"][0]["outcome"]["Ok"]["evidence"]
            .as_array()
            .unwrap()
        {
            if event["kind"] == "engine_lifetime" {
                assert_eq!(
                    event["value"]["before"][0], 0,
                    "external execution must not initialize"
                );
                assert_eq!(
                    event["value"]["after"][0], 0,
                    "external execution must not initialize"
                );
            }
        }
        let replay = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
            .arg("--replay")
            .arg(saved)
            .output()
            .unwrap();
        assert!(!replay.status.success());
        assert!(
            String::from_utf8_lossy(&replay.stderr)
                .contains("external-store invocations cannot replay")
        );
        assert!(report(&replay).1["attempts"].as_array().unwrap().is_empty());
        runtime.block_on(async {
            let db = omnigraph::db::Omnigraph::open(&uri).await.unwrap();
            let session =
                omnigraph::Session::from_defaults(std::sync::Arc::new(db), Default::default());
            let rows = session
                .query(
                    omnigraph::db::ReadTarget::branch("main"),
                    "query all() { match { $p: Person } return { $p.name } }",
                    "all",
                    &Default::default(),
                )
                .await
                .unwrap();
            assert_eq!(rows.num_rows(), 2);
        });
    }
}

#[test]
fn external_store_admission_refuses_before_workers() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let case = root.join("tests/fixtures/runner/external_store.gqt");
    let text = std::fs::read_to_string(&case).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("external.gqt");
    let uri = format!("file://{}/untouched", dir.path().display());
    for (text, store, expected) in [
        (text.clone(), None, "requires --store"),
        (
            format!(
                "{}--- schema\nnode Person {{ name: String @key }}\n--- seed\n",
                text.split_once("--- query").unwrap().0
            ),
            Some(uri.as_str()),
            "a store is a local path or an s3:// prefix",
        ),
        (
            text.replace("storage: local-filesystem", "storage: s3-compatible"),
            Some(uri.as_str()),
            "does not match",
        ),
        (
            text.replace(
                "target: omnigraph-engine\n    storage: local-filesystem",
                "target: omnigraph-engine-dst\n    storage: in-memory-object-store\n    seeds: [0]",
            ),
            Some(uri.as_str()),
            "--store root is not a directory",
        ),
        (
            text.replace(
                "target: omnigraph-engine\n    storage: local-filesystem",
                "target: omnigraph-engine-dst\n    storage: in-memory-object-store\n    seeds: [0]",
            ),
            Some("s3://bucket/untouched"),
            "--store takes a file:// root",
        ),
        (
            text.clone(),
            Some("memory://unsupported"),
            "--store requires a file://, s3://, az:// or gs:// URI",
        ),
    ] {
        std::fs::write(&path, text).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"));
        command.arg(&path).arg("--artifacts").arg(dir.path());
        if let Some(store) = store {
            command.args(["--store", store]);
        }
        let output = command.output().unwrap();
        assert!(!output.status.success());
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(expected),
            "{expected}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(report(&output).1["attempts"].as_array().unwrap().is_empty());
        assert!(!dir.path().join("untouched").exists());
    }
    let corpus = omnigraph_gqt::run_corpus_case(
        &case,
        Path::new(env!("CARGO_BIN_EXE_omnigraph-gqt")),
        false,
    );
    assert!(corpus.result.unwrap_err().contains("requires --store"));
    let error = tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(omnigraph_gqt::run_case(case, false))
        .unwrap_err();
    assert!(error.contains("requires --store"), "{error}");
}

/// The second publisher is a runner input: a spelling the runner does not know
/// is `invalid_case` before any worker, and so is the log on a root supplied
/// through `--store` that was not born on it.
#[test]
fn second_publisher_input_refusals_land_before_workers() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let case = root.join("tests/fixtures/runner/external_store.gqt");
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    std::fs::create_dir(&store).unwrap();
    let uri = format!("file://{}", store.display());
    for (value, with_store, expected) in [
        ("forwarder", false, "takes off or graph_log"),
        ("graph_log", true, "was not born on the graph log"),
    ] {
        let args = if with_store {
            vec!["--store", uri.as_str()]
        } else {
            Vec::new()
        };
        let output = run_under(Some(value), &case, dir.path(), &args);
        assert_refused(&output, "invalid_case", expected);
        assert!(
            std::fs::read_dir(&store).unwrap().next().is_none(),
            "the store root stays untouched"
        );
    }
}

const DIRECT: &str = "--- runner\ntimeout_ms: 60000\nenvironments:\n  - target: omnigraph-engine\n    storage: local-filesystem\n";
const DST: &str = "--- runner\ntimeout_ms: 60000\nenvironments:\n  - target: omnigraph-engine-dst\n    storage: in-memory-object-store\n    seeds: [0]\n";

/// A fixture of `people` rows, one commit each.
fn fixture(people: usize) -> String {
    format!(
        "--- schema\nnode Person {{ name: String @key }}\n\n--- seed generate: v1 seed: 0\ntables:\n  - kind: node\n    name: Person\n    rows: {people}\n    commits: {people}\n    columns:\n      name: {{kind: key, prefix: p, width: 3}}\n"
    )
}

/// Reads a root of `people` rows, adds one row and reads it after a restart;
/// with `fixture` the case declares the root's rows itself.
fn reading_case(runner: &str, fixture: &str, people: usize) -> String {
    let count = |n: usize| {
        format!(
            "--- query\nquery q() {{ match {{ $p: Person }} return {{ count($p) as n }} }}\n--- expect unordered\n{{\"n\": {n}}}\n--- expect shape\nn: I64\n"
        )
    };
    format!(
        "# issue: none\n{runner}\n{fixture}\n{}\n--- mutate\nquery add() {{ insert Person {{ name: \"added\" }} }}\n--- expect affected: nodes=1 edges=0\n\n--- restart\n\n{}",
        count(people),
        count(people + 1)
    )
}

fn store_only_case(runner: &str, people: usize) -> String {
    reading_case(runner, "", people)
}

fn fixture_case(runner: &str, people: usize) -> String {
    reading_case(runner, &fixture(people), people)
}

fn write_case(dir: &Path, name: &str, text: &str) -> std::path::PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, text).unwrap();
    path
}

/// The runner on `case` with its catalog input at `publisher`, `None` unset.
fn run_under(
    publisher: Option<&str>,
    case: &Path,
    artifacts: &Path,
    args: &[&str],
) -> std::process::Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"));
    command
        .arg(case)
        .arg("--artifacts")
        .arg(artifacts)
        .args(args);
    match publisher {
        Some(value) => command.env(omnigraph_gqt::SECOND_PUBLISHER_ENV, value),
        None => command.env_remove(omnigraph_gqt::SECOND_PUBLISHER_ENV),
    };
    command.output().unwrap()
}

fn assert_passed(output: &std::process::Output) {
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

/// The run ended red under `code` with `expected` in its message, before any
/// worker started.
fn assert_refused(output: &std::process::Output, code: &str, expected: &str) {
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{expected}: accepted");
    assert!(stderr.contains(expected), "{expected}: {stderr}");
    let summary = report(output).1;
    assert_eq!(summary["code"], code, "{expected}: {summary}");
    assert!(summary["attempts"].as_array().unwrap().is_empty());
}

/// The `GQT base:` line of a run: `built` or `found`, the root and the key.
fn base_line(output: &std::process::Output) -> [String; 3] {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let line = stdout
        .lines()
        .find_map(|line| line.strip_prefix("GQT base: "))
        .unwrap_or_else(|| panic!("no base line: {stdout}"));
    let mut words = line.split(' ');
    let mut word = || words.next().unwrap().to_owned();
    let (outcome, root, key) = (word(), word(), word());
    [outcome, root, key.strip_prefix("key=").unwrap().to_owned()]
}

/// The root of the base a fixture of `people` commits leaves in the fixture
/// store `<dir>/<name>`.
fn saved_root(publisher: Option<&str>, dir: &Path, name: &str, people: usize) -> String {
    let case = write_case(dir, "fixture.gqt", &fixture_case(DIRECT, people));
    let store = dir.join(name);
    let output = run_under(publisher, &case, dir, &["--store", store.to_str().unwrap()]);
    assert_passed(&output);
    let [outcome, root, _] = base_line(&output);
    assert_eq!(outcome, "built");
    root
}

/// The base outlives the run that builds it, which no case can state.
#[test]
fn a_fixture_store_builds_a_base_once_and_finds_it_again() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let store = dir.path().join("store");
    let args = ["--store", store.to_str().unwrap()];
    let case = write_case(dir.path(), "first.gqt", &fixture_case(DIRECT, 3));
    let other_steps = fixture_case(DIRECT, 3).replace("added", "another");
    let other = write_case(dir.path(), "other.gqt", &other_steps);
    let mut keys = Vec::new();
    for publisher in [None, Some("graph_log")] {
        let built = run_under(publisher, &case, dir.path(), &args);
        assert_passed(&built);
        let [outcome, root, key] = base_line(&built);
        assert_eq!(outcome, "built");
        let entry = Path::new(root.strip_prefix("file://").unwrap())
            .parent()
            .unwrap();
        assert!(entry.join("base-manifest.json").is_file());
        assert!(!entry.join("building.json").exists());
        assert!(entry.ends_with(&key) && entry.starts_with(store.canonicalize().unwrap()));
        assert_eq!(
            entry.ancestors().nth(2).unwrap(),
            store.canonicalize().unwrap().join("bases")
        );
        let before = listing(&runtime, &root);
        for case in [&case, &other] {
            let found = run_under(publisher, case, dir.path(), &args);
            assert_passed(&found);
            assert_eq!(
                base_line(&found),
                ["found".to_owned(), root.clone(), key.clone()]
            );
            let summary = report(&found).1;
            assert_eq!(summary["fixture_base"]["built"], false);
            assert_eq!(summary["attempts"][0]["input"]["base"], root);
            assert!(!String::from_utf8_lossy(&found.stdout).contains("GQT replay: "));
        }
        assert_eq!(
            listing(&runtime, &root),
            before,
            "the base is never written"
        );
        let clones = std::fs::read_dir(store.join("clones")).unwrap();
        assert_eq!(clones.count(), 0, "a clone goes with its run");
        keys.push(key);
    }
    assert_ne!(keys[0], keys[1], "the catalog is a term of the key");
}

#[test]
fn a_base_is_looked_up_in_each_bases_location_and_built_in_the_last() {
    let dir = tempfile::tempdir().unwrap();
    let path = |name: &str| dir.path().join(name).to_str().unwrap().to_owned();
    let (store, first, last) = (path("store"), path("first"), path("last"));
    let case = write_case(dir.path(), "reading.gqt", &fixture_case(DIRECT, 2));
    let both = ["--store", &store, "--bases", &first, "--bases", &last];
    let missed = run_under(
        None,
        &case,
        dir.path(),
        &[&both[..], &["--no-build"]].concat(),
    );
    assert_refused(&missed, "invalid_case", "dataset_store_miss");
    let built = run_under(None, &case, dir.path(), &both);
    assert_passed(&built);
    let [outcome, root, _] = base_line(&built);
    assert_eq!(outcome, "built");
    let last_location = Path::new(&last).canonicalize().unwrap();
    let format = std::fs::read_dir(&last_location).unwrap().next().unwrap();
    assert!(
        root.starts_with(&format!("file://{}/", format.unwrap().path().display())),
        "a bases location holds its formats straight under its root: {root}"
    );
    assert!(!Path::new(&store).join("bases").exists());
    let swapped = [
        "--store",
        &store,
        "--bases",
        &last,
        "--bases",
        &first,
        "--no-build",
    ];
    let found = run_under(None, &case, dir.path(), &swapped);
    assert_passed(&found);
    assert_eq!(base_line(&found)[..2], ["found".to_owned(), root]);
}

#[test]
fn fixture_store_refusals_land_before_workers() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    let to_store = ["--store", store.to_str().unwrap()];
    let bucket = ["--store", "s3://bucket/untouched"];
    let plain = fixture_case(DIRECT, 2);
    let schema = "node Person { name: String @key }";
    let on_bucket = DIRECT.replace("local-filesystem", "s3-compatible");
    let bucket_under_dst = DST.replace("in-memory-object-store", "s3-compatible");
    let dst = fixture_case(DST, 2);
    let held = plain.replacen("# issue: none\n", "# issue: none\n# writer: held\n", 1);
    let unkeyed = plain.replace(schema, &format!("{schema}\nnode Note {{ text: String }}"));
    let composite = plain.replace(
        schema,
        &format!("{schema}\nnode Note {{ a: String @key\n b: String\n @index(a, b) }}"),
    );
    let seam = plain.replace(
        "--- mutate",
        "--- seam\nat: publish.load_state\noccurrence: 1\naction: contention\nscope: next_step\n\n--- mutate",
    );
    let large = plain.replace(schema, &format!("// {}\n{schema}", "x".repeat(300_000)));
    let invalid = "invalid_case";
    let unsupported = "unsupported_environment";
    let with = |more: &[&'static str]| -> Vec<&str> { [&to_store[..], more].concat() };
    for (text, publisher, args, code, expected) in [
        (
            plain.clone(),
            None,
            vec!["--bases", "unused"],
            invalid,
            "--bases needs --store",
        ),
        (
            plain.clone(),
            None,
            vec!["--no-build"],
            invalid,
            "--no-build needs --store",
        ),
        (
            store_only_case(DIRECT, 2),
            None,
            with(&["--bases", "unused"]),
            invalid,
            "--bases is for a case with schema and seed",
        ),
        (
            store_only_case(DIRECT, 2),
            None,
            with(&["--no-build"]),
            invalid,
            "--no-build is for a case with schema and seed",
        ),
        (
            plain.clone(),
            None,
            with(&["--base", "file:///unused"]),
            invalid,
            "takes --bases",
        ),
        (
            plain.clone(),
            None,
            with(&["--bases", "file:///unused"]),
            invalid,
            "--bases: invalid_store: `file:///unused`",
        ),
        (
            plain.clone(),
            None,
            with(&["--bases", "s3://bucket/bases"]),
            invalid,
            "are not of one kind",
        ),
        (
            held,
            None,
            with(&[]),
            invalid,
            "`# writer: held` cannot run on --store",
        ),
        (unkeyed, None, with(&[]), invalid, "node Note has no @key"),
        (
            composite,
            None,
            with(&[]),
            invalid,
            "node Note declares a composite index",
        ),
        (large, None, with(&[]), invalid, "exceeds 256 KiB"),
        (seam, None, with(&[]), unsupported, "has no door for step 2"),
        (
            dst,
            None,
            bucket.to_vec(),
            unsupported,
            "a DST environment reads a base from a local directory",
        ),
        (
            fixture_case(&bucket_under_dst, 2),
            None,
            with(&[]),
            unsupported,
            "a simulated bucket that starts empty",
        ),
        (
            plain,
            None,
            bucket.to_vec(),
            unsupported,
            "does not match declared environment",
        ),
        (
            fixture_case(&on_bucket, 2),
            Some("graph_log"),
            bucket.to_vec(),
            invalid,
            "takes a local fixture store",
        ),
    ] {
        let case = write_case(dir.path(), "refused.gqt", &text);
        let output = run_under(publisher, &case, dir.path(), &args);
        assert_refused(&output, code, expected);
        assert!(!store.exists(), "{expected}: made the store");
    }

    let graph = dir.path().join("graph");
    std::fs::create_dir_all(graph.join("__manifest")).unwrap();
    std::fs::write(graph.join("__manifest/entry"), "").unwrap();
    let case = write_case(dir.path(), "refused.gqt", &fixture_case(DIRECT, 2));
    let args = ["--store", graph.to_str().unwrap()];
    let output = run_under(None, &case, dir.path(), &args);
    assert_refused(&output, "invalid_case", "is the root of a graph");
    assert_eq!(std::fs::read_dir(&graph).unwrap().count(), 1);

    if !cfg!(tokio_unstable) {
        let case = write_case(dir.path(), "refused.gqt", &fixture_case(DST, 2));
        let output = run_under(None, &case, dir.path(), &to_store);
        assert_refused(&output, unsupported, "DST runner is unavailable");
        assert!(!store.exists());
    }
}

fn clone_roots(store: &Path) -> usize {
    std::fs::read_dir(store.join("clones")).map_or(0, |entries| entries.count())
}

#[test]
fn a_mutating_case_leaves_the_base_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let store = dir.path().join("store");
    let args = ["--store", store.to_str().unwrap()];
    let case = write_case(dir.path(), "mutating.gqt", &fixture_case(DIRECT, 2));
    let built = run_under(None, &case, dir.path(), &args);
    assert_passed(&built);
    let root = &base_line(&built)[1];
    let before = listing(&runtime, root);
    let found = run_under(None, &case, dir.path(), &args);
    assert_passed(&found);
    assert_eq!(person_names(&runtime, root, None, "main"), ["p000", "p001"]);
    assert_eq!(listing(&runtime, root), before);
    let replay = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg("--replay")
        .arg(report(&found).0)
        .output()
        .unwrap();
    assert_refused(
        &replay,
        "invalid_case",
        "external-store invocations cannot replay",
    );
}

/// Each pass counts the fixture's rows first, so a second pass on the first
/// one's clone would count its writes.
#[test]
fn every_pass_of_a_free_running_block_gets_its_own_clone() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    let args = ["--store", store.to_str().unwrap()];
    let block = "\n--- concurrent\na: query a() { insert Person { name: \"a\" } }\nb: query b() { insert Person { name: \"b\" } }\n--- expect\na: ok\nb: ok\n";
    let text = fixture_case(DIRECT, 2) + block;
    let case = write_case(dir.path(), "passes.gqt", &text);
    let output = run_under(None, &case, dir.path(), &args);
    assert_passed(&output);
    let attempt = report(&output).1["attempts"][0].clone();
    let clones = attempt["input"]["clones"].as_array().unwrap();
    assert_eq!(clones.len(), 2, "one per session order: {clones:?}");
    assert_ne!(clones[0], clones[1]);
    let blocks = attempt["outcome"]["Ok"]["evidence"].as_array().unwrap();
    let blocks = blocks.iter().filter(|row| row["kind"] == "mutation_result");
    assert!(blocks.count() >= 2, "{attempt}");
    assert_eq!(clone_roots(&store), 0);
}

#[test]
fn a_failed_case_deletes_its_clone_and_keeps_the_base() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    let args = ["--store", store.to_str().unwrap()];
    let text = fixture_case(DIRECT, 2);
    let failing = write_case(
        dir.path(),
        "failing.gqt",
        &text.replace("nodes=1", "nodes=7"),
    );
    let failed = run_under(None, &failing, dir.path(), &args);
    assert!(!failed.status.success());
    assert_eq!(report(&failed).1["code"], "assertion_failed");
    assert_eq!(clone_roots(&store), 0);
    let passing = write_case(dir.path(), "passing.gqt", &text);
    let passed = run_under(None, &passing, dir.path(), &args);
    assert_passed(&passed);
    let [_, root, key] = base_line(&failed);
    assert_eq!(base_line(&passed), ["found".to_owned(), root, key]);
}

#[cfg(tokio_unstable)]
#[test]
fn dst_seeds_read_through_one_base() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let store = dir.path().join("store");
    let args = ["--store", store.to_str().unwrap()];
    let runner = DST.replace("[0]", "[0, 42]");
    let case = write_case(dir.path(), "seeds.gqt", &fixture_case(&runner, 40));
    for publisher in [None, Some("graph_log")] {
        let built = run_under(publisher, &case, dir.path(), &args);
        assert_passed(&built);
        let [outcome, root, _] = base_line(&built);
        assert_eq!(outcome, "built");
        let before = listing(&runtime, &root);
        let found = run_under(publisher, &case, dir.path(), &args);
        assert_passed(&found);
        assert_eq!(base_line(&found)[0], "found");
        for output in [&built, &found] {
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert_eq!(stdout.matches("GQT base: ").count(), 1, "{stdout}");
            assert_eq!(stdout.matches("replay matched").count(), 2, "{stdout}");
            let attempts = report(output).1["attempts"].clone();
            let attempts = attempts.as_array().unwrap();
            assert_eq!(attempts.len(), 4);
            for attempt in attempts {
                assert_eq!(attempt["input"]["store"], root);
                let evidence = attempt["outcome"]["Ok"]["evidence"].as_array().unwrap();
                let appended = evidence
                    .iter()
                    .find(|row| row["kind"] == "second_publisher")
                    .map(|row| row["value"]["entries"].as_u64().unwrap());
                assert_eq!(appended, publisher.map(|_| 1), "the insert alone");
            }
        }
        assert_eq!(listing(&runtime, &root), before);
    }
    assert!(!store.join("clones").exists(), "a DST run takes no clone");
}

#[test]
fn a_log_base_and_a_chain_base_have_two_keys() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    let args = ["--store", store.to_str().unwrap()];
    let both = DIRECT.to_string() + DST.split_once("environments:\n").unwrap().1;
    let runner = if cfg!(tokio_unstable) { &both } else { DIRECT };
    let case = write_case(dir.path(), "both.gqt", &fixture_case(runner, 3));
    let [chain, log] = [None, Some("graph_log")].map(|publisher| {
        let output = run_under(publisher, &case, dir.path(), &args);
        assert_passed(&output);
        let [outcome, root, key] = base_line(&output);
        assert_eq!(outcome, "built");
        let root = Path::new(root.strip_prefix("file://").unwrap());
        let on_log = root.join("__log/entries").is_dir();
        assert_eq!(on_log, publisher.is_some(), "{root:?}");
        key
    });
    assert_ne!(chain, log);
}

#[test]
fn two_runners_wanting_one_base_build_it_once() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    let args = ["--store", store.to_str().unwrap()];
    let case = write_case(dir.path(), "shared.gqt", &fixture_case(DIRECT, 40));
    let run = || run_under(None, &case, dir.path(), &args);
    let outputs = std::thread::scope(|scope| {
        [scope.spawn(run), scope.spawn(run)].map(|runner| runner.join().unwrap())
    });
    let mut outcomes = outputs.map(|output| {
        assert_passed(&output);
        base_line(&output)[0].clone()
    });
    outcomes.sort();
    assert_eq!(outcomes, ["built", "found"]);
}

#[test]
fn a_held_lease_is_refused_after_the_case_budget() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    let args = ["--store", store.to_str().unwrap()];
    let text = fixture_case(DIRECT, 2);
    let case = write_case(dir.path(), "waiting.gqt", &text);
    let built = run_under(None, &case, dir.path(), &args);
    assert_passed(&built);
    let root = base_line(&built)[1].clone();
    let entry = Path::new(root.strip_prefix("file://").unwrap())
        .parent()
        .unwrap();
    std::fs::remove_file(entry.join("base-manifest.json")).unwrap();
    let refused = run_under(None, &case, dir.path(), &args);
    assert_refused(&refused, "environment_changed", "dataset_store_unpublished");

    std::fs::write(entry.join("building.json"), "{}").unwrap();
    let hurried = text.replace("timeout_ms: 60000", "timeout_ms: 1500");
    let case = write_case(dir.path(), "waiting.gqt", &hurried);
    let started = std::time::Instant::now();
    let refused = run_under(None, &case, dir.path(), &args);
    assert_refused(&refused, "environment_changed", "dataset_store_busy");
    assert!(started.elapsed() >= std::time::Duration::from_millis(1500));
    assert!(entry.join("building.json").is_file(), "another run's lease");
}

/// Long type names on many branches fill the manifest with few commits.
#[test]
fn a_base_past_the_manifest_limit_is_refused_and_leaves_no_lease() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    let args = ["--store", store.to_str().unwrap()];
    let long = "x".repeat(990);
    let schema: String = (0..230)
        .map(|n| format!("node T{n}{long} {{ k: String @key }}\n"))
        .collect();
    let branches = "--- branches generate: v1 seed: 0 count: 18 prefix: w from: main\ntables:\n  - kind: node\n    name: Person\n    rows: 1\n    commits: 1\n    columns:\n      name: {kind: key, prefix: \"${branch}-\", width: 3}\n";
    let fixture = fixture(1).replace("\n\n--- seed", &format!("\n{schema}\n--- seed")) + branches;
    let text = reading_case(DIRECT, &fixture, 1);
    let case = write_case(dir.path(), "large.gqt", &text);
    let output = run_under(None, &case, dir.path(), &args);
    assert_refused(&output, "invalid_case", "the bound is 4194304");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("the base manifest is "), "{stderr}");
    assert!(stderr.contains("is deleted"), "{stderr}");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let left = listing(&runtime, &format!("file://{}", store.display()));
    assert!(left.is_empty(), "{left:?}");
}

#[test]
fn a_case_of_the_other_catalog_builds_no_base() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    for (required, publisher) in [("chain", Some("graph_log")), ("log", None)] {
        let header = format!("# issue: none\n# catalog: {required}\n");
        let text = fixture_case(DIRECT, 2).replacen("# issue: none\n", &header, 1);
        let case = write_case(dir.path(), "reading.gqt", &text);
        let args = ["--store", store.to_str().unwrap()];
        let output = run_under(publisher, &case, dir.path(), &args);
        assert_passed(&output);
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.contains("GQT not run: reading: "), "{stdout}");
        assert!(!store.exists(), "{required}: made the store");
    }
}

/// Forty commits cross the log's snapshot and hint intervals, so the reads of
/// the saved root start from both.
/// Rust test: a case cannot hand the runner a `--store` root.
#[test]
fn a_saved_log_born_store_runs_on_the_direct_engine_under_the_log() {
    let dir = tempfile::tempdir().unwrap();
    let uri = saved_root(Some("graph_log"), dir.path(), "graph", 40);
    let root = Path::new(uri.strip_prefix("file://").unwrap());
    assert!(root.join("__log/entries").is_dir());
    assert!(root.join("__log/hint/main.json").is_file());
    let case = write_case(dir.path(), "direct.gqt", &store_only_case(DIRECT, 40));
    let output = run_under(Some("graph_log"), &case, dir.path(), &["--store", &uri]);
    assert_passed(&output);
    let evidence = report(&output).1["attempts"][0]["outcome"]["Ok"]["evidence"].clone();
    assert!(
        evidence
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["kind"] == "second_publisher" && event["value"]["entries"] == 1),
        "the insert appends to the saved log: {evidence}"
    );
}

#[cfg(tokio_unstable)]
#[test]
fn a_saved_log_born_store_under_dst_is_read_through_and_never_written() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let uri = saved_root(Some("graph_log"), dir.path(), "graph", 40);
    let before = listing(&runtime, &uri);
    let case = write_case(dir.path(), "reading.gqt", &store_only_case(DST, 40));
    let output = run_under(Some("graph_log"), &case, dir.path(), &["--store", &uri]);
    assert_passed(&output);
    assert_eq!(report(&output).1["attempts"].as_array().unwrap().len(), 2);
    assert_eq!(listing(&runtime, &uri), before, "the root is never written");
}

#[test]
fn a_store_of_the_other_catalog_is_refused_before_workers() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let chain = saved_root(None, dir.path(), "chain", 2);
    let log = saved_root(Some("graph_log"), dir.path(), "log", 2);
    let clone = format!("file://{}/clone", dir.path().display());
    let case = write_case(dir.path(), "reading.gqt", &store_only_case(DIRECT, 2));
    let born_on_chain = "was not born on the graph log";
    let born_on_log =
        "was born on the graph log; run it under OMNIGRAPH_GQ_SECOND_PUBLISHER=graph_log";
    let before = [listing(&runtime, &chain), listing(&runtime, &log)];
    for (publisher, args, expected) in [
        (Some("graph_log"), vec!["--store", &chain], born_on_chain),
        (None, vec!["--store", &log], born_on_log),
        (Some("off"), vec!["--store", &log], born_on_log),
        (
            Some("graph_log"),
            vec!["--store", &clone, "--base", &chain],
            born_on_chain,
        ),
        (None, vec!["--store", &clone, "--base", &log], born_on_log),
    ] {
        let output = run_under(publisher, &case, dir.path(), &args);
        assert_refused(&output, "invalid_case", expected);
    }
    assert_eq!([listing(&runtime, &chain), listing(&runtime, &log)], before);
    let bucket = write_case(
        dir.path(),
        "bucket.gqt",
        &store_only_case(&DIRECT.replace("local-filesystem", "s3-compatible"), 2),
    );
    let output = run_under(
        Some("graph_log"),
        &bucket,
        dir.path(),
        &["--store", "s3://bucket/untouched"],
    );
    assert_refused(&output, "invalid_case", "covers a file:// directory alone");
}

/// A root with a numbered entry directly under `__log/entries/`, the layout of
/// one log a graph: born on the log to the runner, refused by that layout's name
/// where the log's reader opens it. Rust test: no build writes such a root.
#[test]
fn a_store_of_one_log_a_graph_is_refused_by_that_layout_s_name() {
    let dir = tempfile::tempdir().unwrap();
    let uri = saved_root(None, dir.path(), "earlier", 2);
    let entries = Path::new(uri.strip_prefix("file://").unwrap()).join("__log/entries");
    std::fs::create_dir_all(&entries).unwrap();
    std::fs::write(entries.join(format!("{:020}", 2)), b"an entry").unwrap();
    let case = write_case(dir.path(), "reading.gqt", &store_only_case(DIRECT, 2));
    let output = run_under(None, &case, dir.path(), &["--store", &uri]);
    assert_refused(
        &output,
        "invalid_case",
        "was born on the graph log; run it under OMNIGRAPH_GQ_SECOND_PUBLISHER=graph_log",
    );
    let output = run_under(Some("graph_log"), &case, dir.path(), &["--store", &uri]);
    let printed = format!(
        "{}{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
        report(&output).1
    );
    assert!(
        !output.status.success() && printed.contains("the layout of one log a graph"),
        "{printed}"
    );
}

#[test]
fn a_clone_of_a_log_born_base_runs_under_the_log() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let base = saved_root(Some("graph_log"), dir.path(), "base", 40);
    std::fs::create_dir(dir.path().join("clone")).unwrap();
    let clone = format!("file://{}/clone", dir.path().display());
    let before = listing(&runtime, &base);
    let case = write_case(dir.path(), "reading.gqt", &store_only_case(DIRECT, 40));
    let args = ["--store", clone.as_str(), "--base", base.as_str()];
    assert_passed(&run_under(Some("graph_log"), &case, dir.path(), &args));
    assert_eq!(
        listing(&runtime, &base),
        before,
        "the base is never written"
    );
    assert!(
        listing(&runtime, &clone)
            .iter()
            .any(|(name, _, _)| name.starts_with("__log/entries/")),
        "the clone's insert is an entry of its own log"
    );
}

/// A `# catalog:` header is a requirement and selects nothing: under the other
/// catalog the runner plans the case's executions, runs none and passes.
#[test]
fn a_case_of_the_other_catalog_is_planned_and_not_run() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let text =
        std::fs::read_to_string(root.join("cases/second_merge_of_merged_branch.gqt")).unwrap();
    let dir = tempfile::tempdir().unwrap();
    for (required, input) in [("chain", Some("graph_log")), ("log", None)] {
        let path = dir.path().join(format!("requires_{required}.gqt"));
        let header = format!("# issue: none\n# catalog: {required}\n");
        std::fs::write(&path, text.replacen("# issue: none\n", &header, 1)).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"));
        command.arg(&path).arg("--artifacts").arg(dir.path());
        match input {
            Some(value) => command.env(omnigraph_gqt::SECOND_PUBLISHER_ENV, value),
            None => command.env_remove(omnigraph_gqt::SECOND_PUBLISHER_ENV),
        };
        let output = command.output().unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success(),
            "{required}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let line = format!("GQT not run: requires_{required}: its `# catalog: {required}`");
        assert!(stdout.contains(&line), "{stdout}");
        assert!(
            !stdout.contains("GQT replay: "),
            "nothing ran, so nothing replays: {stdout}"
        );
        let summary = report(&output).1;
        assert!(summary["attempts"].as_array().unwrap().is_empty());
        let not_run = summary["not_run"].as_array().unwrap();
        assert_eq!(not_run.len(), summary["planned"].as_array().unwrap().len());
        assert!(
            not_run
                .iter()
                .all(|entry| entry["reason"]["kind"] == "unselected"),
            "{not_run:?}"
        );
        let mut wrong = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"));
        wrong.arg(&path).args(["--seed", "7"]);
        match input {
            Some(value) => wrong.env(omnigraph_gqt::SECOND_PUBLISHER_ENV, value),
            None => wrong.env_remove(omnigraph_gqt::SECOND_PUBLISHER_ENV),
        };
        let refused = wrong.output().unwrap();
        assert!(!refused.status.success(), "{required}: a wrong selector");
        assert!(
            String::from_utf8_lossy(&refused.stderr)
                .contains("--seed requires --target or --storage"),
            "{required}: {}",
            String::from_utf8_lossy(&refused.stderr)
        );
    }
}

/// Under the log a served run is refused before any request: no count is
/// defined for an execution that reaches the engine through a server's routes.
#[test]
fn second_publisher_refuses_a_served_run_before_any_request() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("cases/dst_restart_preserves_rows.gqt");
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(path)
        .args(["--server", "http://127.0.0.1:1", "--graph", "g"])
        .env(omnigraph_gqt::SECOND_PUBLISHER_ENV, "graph_log")
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("covers no served case"), "{stderr}");
    assert!(report(&output).1["attempts"].as_array().unwrap().is_empty());
}

/// In process the catalog is the chain, so a case that requires the log is
/// not run there: its wrong row is never judged.
#[test]
fn a_case_that_requires_the_log_is_not_run_in_process() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("requires_log.gqt");
    let text = concat!(
        "# issue: none\n# catalog: log\n\n",
        "--- runner\ntimeout_ms: 10000\nenvironments:\n",
        "  - target: omnigraph-engine\n    storage: local-filesystem\n\n",
        "--- schema\nnode Person {\n    name: String @key\n}\n\n",
        "--- seed\n{\"type\":\"Person\",\"data\":{\"name\":\"alice\"}}\n\n",
        "--- query\nquery q() { match { $p: Person } return { count($p) as n } }\n\n",
        "--- expect unordered\n{\"n\": 2}\n\n--- expect shape\nn: I64\n",
    );
    std::fs::write(&path, text).unwrap();
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(omnigraph_gqt::run_case(path, false))
        .expect("the case is planned and not run");
}

#[test]
fn measure_requires_a_selected_dst_environment() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("cases/dst_restart_preserves_rows.gqt");
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(path)
        .args(["--target", "omnigraph-engine", "--measure"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("has no door for --measure (request ledger)")
    );
    assert!(report(&output).1["attempts"].as_array().unwrap().is_empty());
}

/// `--server` is refused before any worker or request; without it, a
/// declared server environment is planned but not selected.
#[test]
fn server_target_admission_refuses_before_workers() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("cases/dst_restart_preserves_rows.gqt");
    let dir = tempfile::tempdir().unwrap();
    for (args, expected) in [
        (
            vec!["--server", "http://127.0.0.1:1"],
            "--server needs --graph",
        ),
        (vec!["--graph", "default"], "--graph needs --server"),
        (vec!["--token", "t"], "--token needs --server"),
        (
            vec![
                "--server",
                "http://127.0.0.1:1",
                "--graph",
                "default",
                "--store",
                "file:///unused",
            ],
            "--server and --store are mutually exclusive",
        ),
        (
            vec![
                "--server",
                "http://127.0.0.1:1",
                "--graph",
                "default",
                "--target",
                "omnigraph-engine",
            ],
            "--server runs only omnigraph-server environments",
        ),
        (
            vec!["--server", "http://127.0.0.1:1", "--graph", "default"],
            "--server requires a declared omnigraph-server environment",
        ),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
            .arg(&path)
            .args(&args)
            .arg("--artifacts")
            .arg(dir.path())
            .output()
            .unwrap();
        assert!(!output.status.success(), "{args:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(expected), "{expected}: {stderr}");
        if String::from_utf8_lossy(&output.stdout).contains("GQT report: ") {
            assert!(
                report(&output).1["attempts"].as_array().unwrap().is_empty(),
                "{expected}: a worker ran"
            );
        }
    }
    let served =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("cases/long_branch_names_first_touch.gqt");
    for (args, env, expected) in [
        (
            vec!["--server", "http://127.0.0.1:1", "--graph", "default"],
            Some(("OMNIGRAPH_GQ_BLESS", "1")),
            "bless requires direct engine execution",
        ),
        (
            vec!["--target", "omnigraph-server"],
            None,
            "--target omnigraph-server requires --server",
        ),
    ] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"));
        command
            .arg(&served)
            .args(&args)
            .arg("--artifacts")
            .arg(dir.path());
        if let Some((name, value)) = env {
            command.env(name, value);
        }
        let output = command.output().unwrap();
        assert!(!output.status.success(), "{args:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(expected), "{expected}: {stderr}");
        assert!(
            report(&output).1["attempts"].as_array().unwrap().is_empty(),
            "{expected}: a worker ran"
        );
    }
    let csv_case = dir.path().join("served_csv.gqt");
    let served_text = std::fs::read_to_string(&served).unwrap();
    for (fixture, expected) in [
        (
            "--- csv people.csv\nid\n1\n",
            "has no door for `--- csv` fixtures (csv fixtures)",
        ),
        ("", "load csv source without an absolute URI: local files"),
    ] {
        std::fs::write(
            &csv_case,
            format!(
                "{served_text}\n{fixture}\n--- mutate\nload csv \"people.csv\" into node:Person mode append header\n--- expect ok\n"
            ),
        )
        .unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
            .arg(&csv_case)
            .args(["--server", "http://127.0.0.1:1", "--graph", "default"])
            .arg("--artifacts")
            .arg(dir.path())
            .output()
            .unwrap();
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(expected), "{expected}: {stderr}");
        assert!(
            report(&output).1["attempts"].as_array().unwrap().is_empty(),
            "{expected}: a worker ran"
        );
    }
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(&served)
        .args(["--target", "omnigraph-engine"])
        .arg("--artifacts")
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let summary = report(&output).1;
    assert_eq!(summary["scope"], "partial");
    assert!(
        summary["not_run"].as_array().unwrap().iter().any(|row| {
            row["execution"]["environment"]["target"] == "omnigraph-server"
                && row["reason"]["kind"] == "unselected"
        }),
        "{summary}"
    );
    let copy = dir.path().join("long_branch_names_first_touch.gqt");
    std::fs::copy(&served, &copy).unwrap();
    let before = std::fs::read(&copy).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(&copy)
        .env("OMNIGRAPH_GQ_BLESS", "1")
        .arg("--artifacts")
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "bless counts only the in-process environments, so a server environment beside the one engine environment stays blessable: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(report(&output).1["scope"], "partial");
    assert_eq!(
        std::fs::read(&copy).unwrap(),
        before,
        "a green case blessed stays byte-identical"
    );
    let server_dst = dir.path().join("server_dst_declared.gqt");
    std::fs::write(
        &server_dst,
        std::fs::read_to_string(&served).unwrap().replace(
            "  - target: omnigraph-server\n    storage: local-filesystem\n",
            "  - target: omnigraph-server-dst\n    storage: in-memory-object-store\n    seeds: [0]\n",
        ),
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(&server_dst)
        .arg("--artifacts")
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(
        !output.status.success(),
        "no runner implements omnigraph-server-dst, so declaring it refuses the whole case"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("omnigraph-server-dst") && stderr.contains("unavailable combination"),
        "{stderr}"
    );
    assert!(
        report(&output).1["attempts"].as_array().unwrap().is_empty(),
        "an omnigraph-server-dst declaration is refused before any worker"
    );
    let two_servers = dir.path().join("two_server_environments.gqt");
    std::fs::write(
        &two_servers,
        std::fs::read_to_string(&served).unwrap().replace(
            "  - target: omnigraph-server\n    storage: local-filesystem\n",
            "  - target: omnigraph-server\n    storage: local-filesystem\n  - target: omnigraph-server\n    storage: s3-compatible\n",
        ),
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(&two_servers)
        .args(["--server", "http://127.0.0.1:1", "--graph", "default"])
        .arg("--artifacts")
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(
        !output.status.success(),
        "two server environments would share one graph: --server selects exactly one"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("selects 2 omnigraph-server environments"),
        "{stderr}"
    );
    assert!(report(&output).1["attempts"].as_array().unwrap().is_empty());
}

#[test]
fn external_store_missing_root_is_not_initialized() {
    let case =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/runner/external_store.gqt");
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("missing");
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(case)
        .arg("--store")
        .arg(format!("file://{}", root.display()))
        .arg("--artifacts")
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("open failed:"));
    assert!(!root.join("__manifest").exists());
}

#[test]
fn external_store_runs_every_selected_environment_of_a_mixed_case() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("graph");
    let uri = format!("file://{}", root.display());
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        omnigraph::db::Omnigraph::init(&uri, "node Person { name: String @key }")
            .await
            .unwrap();
    });
    let path = dir.path().join("empty_external.gqt");
    std::fs::write(&path, "# issue: none\n--- runner\ntimeout_ms: 10000\nenvironments:\n  - target: omnigraph-engine\n    storage: local-filesystem\n  - target: omnigraph-engine-dst\n    storage: in-memory-object-store\n    seeds: [0]\n").unwrap();
    for selected in [false, true] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"));
        command
            .arg(&path)
            .args(["--store", &uri])
            .arg("--artifacts")
            .arg(dir.path());
        if selected {
            command.args(["--target", "omnigraph-engine"]);
        }
        let output = command.output().unwrap();
        let (_, summary) = report(&output);
        let stderr = String::from_utf8_lossy(&output.stderr);
        if !selected && !cfg!(tokio_unstable) {
            assert!(!output.status.success());
            assert!(
                stderr.contains("DST runner is unavailable in this build"),
                "{stderr}"
            );
            continue;
        }
        assert!(output.status.success(), "{stderr}");
        let attempts = summary["attempts"].as_array().unwrap();
        assert_eq!(attempts.len(), if selected { 1 } else { 3 }, "{summary}");
        assert_eq!(summary["scope"], if selected { "partial" } else { "full" });
        assert!(
            attempts
                .iter()
                .all(|attempt| attempt["input"]["store"] == uri),
            "{summary}"
        );
    }
}

#[cfg(tokio_unstable)]
#[test]
fn prepared_store_under_dst_runs_a_concurrent_block_and_leaves_the_root_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("file://{}/graph", dir.path().display());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let db = omnigraph::db::Omnigraph::init(&uri, "node Person { name: String @key }")
            .await
            .unwrap();
        omnigraph::Session::from_defaults(std::sync::Arc::new(db), Default::default())
            .load_jsonl(
                "{\"type\":\"Person\",\"data\":{\"name\":\"alice\"}}",
                omnigraph::loader::LoadMode::Overwrite,
            )
            .await
            .unwrap();
    });
    let path = dir.path().join("prepared.gqt");
    std::fs::write(
        &path,
        "# issue: none\n--- runner\ntimeout_ms: 10000\nenvironments:\n  - target: omnigraph-engine-dst\n    storage: in-memory-object-store\n    seeds: [0]\n\n--- concurrent scripted\nw1: query add_bob() { insert Person { name: \"bob\" } }\nr1: query all() { match { $p: Person } return { $p.name } }\norder: w1 park put __manifest/_versions/, r1 start, w1 put __manifest/_versions/, w1, r1\n--- expect\nw1: ok\nr1: ok\n\n--- query\nquery all() { match { $p: Person } return { $p.name } }\n--- expect unordered\n{\"p.name\":\"alice\"}\n{\"p.name\":\"bob\"}\n--- expect shape\np.name: String\n",
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(&path)
        .args(["--store", &uri, "--measure", "--jobs", "2"])
        .arg("--artifacts")
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let (saved, summary) = report(&output);
    assert_eq!(summary["attempts"][0]["input"]["store"], uri);
    let observations = summary["attempts"][0]["outcome"]["Ok"]["observations"]
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(
        observations
            .iter()
            .filter(|event| {
                event.as_str().is_some_and(|text| {
                    text.starts_with("prepared store: ")
                        && text.ends_with("read through below the ledger")
                })
            })
            .count(),
        1,
        "one trace line per attempt: {observations:?}"
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("GQT measure:"));
    let replay = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg("--replay")
        .arg(saved)
        .output()
        .unwrap();
    assert!(
        !replay.status.success(),
        "a prepared root is not frozen by the report"
    );
    assert!(
        String::from_utf8_lossy(&replay.stderr)
            .contains("external-store invocations cannot replay")
    );
    assert!(report(&replay).1["attempts"].as_array().unwrap().is_empty());
    runtime.block_on(async {
        let db = omnigraph::db::Omnigraph::open(&uri).await.unwrap();
        let session =
            omnigraph::Session::from_defaults(std::sync::Arc::new(db), Default::default());
        let rows = session
            .query(
                omnigraph::db::ReadTarget::branch("main"),
                "query all() { match { $p: Person } return { $p.name } }",
                "all",
                &Default::default(),
            )
            .await
            .unwrap();
        assert_eq!(rows.num_rows(), 1, "the prepared root must not change");
    });
}

#[cfg(tokio_unstable)]
#[test]
fn prepared_store_under_dst_runs_seams_on_the_view_ignores_foreign_files_and_refuses_symlinks() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("graph");
    let uri = format!("file://{}", root.display());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let db = omnigraph::db::Omnigraph::init(&uri, "node Person { name: String @key }")
            .await
            .unwrap();
        omnigraph::Session::from_defaults(std::sync::Arc::new(db), Default::default())
            .load_jsonl(
                "{\"type\":\"Person\",\"data\":{\"name\":\"alice\"}}",
                omnigraph::loader::LoadMode::Overwrite,
            )
            .await
            .unwrap();
    });
    let header = "# issue: none\n--- runner\ntimeout_ms: 10000\nenvironments:\n  - target: omnigraph-engine-dst\n    storage: in-memory-object-store\n    seeds: [0]\n\n";
    let retried = format!(
        "{header}--- seam\nat: publish.load_state\noccurrence: 1\naction: contention\nscope: next_step\n\n--- mutate\nquery add_bob() {{ insert Person {{ name: \"bob\" }} }}\n--- expect affected: nodes=1 edges=0\n\n--- query\nquery all() {{ match {{ $p: Person }} return {{ $p.name }} }}\n--- expect unordered\n{{\"p.name\":\"alice\"}}\n{{\"p.name\":\"bob\"}}\n--- expect shape\np.name: String\n"
    );
    let windowed = format!(
        "{header}--- seam\nat: mutation.post_table_commit\noccurrence: 1\naction: fail\nscope: next_step\n\n--- mutate\nquery add_bob() {{ insert Person {{ name: \"bob\" }} }}\n--- expect error: injected failpoint triggered: mutation.post_table_commit\n\n--- query\nquery all() {{ match {{ $p: Person }} return {{ $p.name }} }}\n--- expect unordered\n{{\"p.name\":\"alice\"}}\n--- expect shape\np.name: String\n"
    );
    let run = |name: &str, text: &str| {
        let path = dir.path().join(name);
        std::fs::write(&path, text).unwrap();
        Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
            .arg(&path)
            .args(["--store", &uri])
            .arg("--artifacts")
            .arg(dir.path())
            .output()
            .unwrap()
    };
    for (name, text) in [
        ("copy_retried.gqt", &retried),
        ("copy_windowed.gqt", &windowed),
    ] {
        let output = run(name, text);
        assert!(
            output.status.success(),
            "{name}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let (_, summary) = report(&output);
        let observations = summary["attempts"][0]["outcome"]["Ok"]["observations"].clone();
        assert!(
            observations.as_array().unwrap().iter().any(|event| event
                .as_str()
                .is_some_and(|t| t.starts_with("prepared store: "))),
            "{name}: {observations:?}"
        );
    }
    for foreign in [".stray", "notes.txt"] {
        std::fs::write(root.join(foreign), b"not an engine object").unwrap();
        let output = run("copy_windowed.gqt", &windowed);
        assert!(
            output.status.success(),
            "{foreign}: a foreign file the engine never reads is the directory's business: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            std::fs::read(root.join(foreign)).unwrap(),
            b"not an engine object"
        );
        std::fs::remove_file(root.join(foreign)).unwrap();
    }
    std::os::unix::fs::symlink(".", root.join("loop")).unwrap();
    let output = run("copy_windowed.gqt", &windowed);
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!output.status.success());
    assert!(text.contains("the base holds a symlink"), "{text}");
    std::fs::remove_file(root.join("loop")).unwrap();
    runtime.block_on(async {
        let db = omnigraph::db::Omnigraph::open(&uri).await.unwrap();
        let session =
            omnigraph::Session::from_defaults(std::sync::Arc::new(db), Default::default());
        let rows = session
            .query(
                omnigraph::db::ReadTarget::branch("main"),
                "query all() { match { $p: Person } return { $p.name } }",
                "all",
                &Default::default(),
            )
            .await
            .unwrap();
        assert_eq!(rows.num_rows(), 1, "the prepared root must not change");
    });
}

#[test]
fn store_option_requires_one_nonempty_uri() {
    let case =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/runner/external_store.gqt");
    for args in [
        vec!["--store"],
        vec!["--store", ""],
        vec!["--store", "--measure"],
        vec!["--store", "file:///unused", "--store", "file:///unused"],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
            .arg(&case)
            .args(args)
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("invalid_case:"));
        assert!(report(&output).1["attempts"].as_array().unwrap().is_empty());
    }
}

#[cfg(tokio_unstable)]
#[test]
fn explicit_environment_selection_and_lifetime_evidence() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let path = root.join("cases/dst_restart_preserves_rows.gqt");
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(&path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let (_, summary) = report(&output);
    let attempts = summary["attempts"].as_array().unwrap();
    assert!(
        attempts
            .iter()
            .any(|a| a["environment"]["target"] == "omnigraph-engine")
    );
    assert!(
        attempts
            .iter()
            .any(|a| a["environment"]["target"] == "omnigraph-engine-dst")
    );
    for attempt in attempts {
        let events = attempt["outcome"]["Ok"]["observations"].as_array().unwrap();
        let lifetimes = attempt["outcome"]["Ok"]["evidence"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|event| event["kind"] == "engine_lifetime")
            .map(|event| event["value"].clone())
            .collect::<Vec<_>>();
        assert_eq!(
            lifetimes,
            vec![
                serde_json::json!({"before": [1, 0], "after": [1, 0]}),
                serde_json::json!({"before": [1, 0], "after": [1, 1]}),
                serde_json::json!({"before": [1, 1], "after": [1, 1]}),
            ],
            "the engine must initialize once and reopen only at the restart step"
        );
        assert_eq!(
            events
                .iter()
                .filter(|e| e.as_str().unwrap().starts_with("lifetime: initialized"))
                .count(),
            1
        );
        assert_eq!(
            events
                .iter()
                .filter(|e| e.as_str().unwrap().starts_with("lifetime: reopen"))
                .count(),
            1
        );
        assert!(
            events
                .iter()
                .any(|e| e.as_str().unwrap().contains("actual schema:"))
        );
        assert!(events.iter().any(|e| {
            e.as_str()
                .unwrap()
                .contains("actual affected: nodes=1 edges=0")
        }));
    }
    let selected = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(&path)
        .args(["--storage", "in-memory-object-store", "--seed", "42"])
        .output()
        .unwrap();
    assert!(
        selected.status.success(),
        "{}",
        String::from_utf8_lossy(&selected.stderr)
    );
    let (_, selected) = report(&selected);
    assert_eq!(selected["scope"], "partial");
    let attempts = selected["attempts"].as_array().unwrap();
    assert_eq!(attempts.len(), 2);
    for attempt in attempts {
        assert_eq!(
            attempt["environment"],
            serde_json::json!({
                "target": "omnigraph-engine-dst", "storage": "in-memory-object-store", "seeds": [0, 42]
            })
        );
        assert_eq!(attempt["seed"], 42);
    }
    for args in [
        vec!["--target", "missing"],
        vec!["--storage", "missing"],
        vec![
            "--target",
            "omnigraph-engine",
            "--storage",
            "in-memory-object-store",
        ],
        vec!["--target", "omnigraph-engine-dst", "--seed", "999"],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
            .arg(&path)
            .args(args)
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("matches no declared"));
        assert!(report(&output).1["attempts"].as_array().unwrap().is_empty());
    }
}

#[cfg(tokio_unstable)]
#[test]
fn replay_uses_frozen_case_and_rejects_changed_evidence() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let dir = tempfile::tempdir().unwrap();
    let case_path = dir.path().join("frozen.gqt");
    std::fs::copy(
        root.join("cases/dst_restart_preserves_rows.gqt"),
        &case_path,
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(&case_path)
        .args(["--target", "omnigraph-engine-dst", "--seed", "42"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let (path, mut summary) = report(&output);
    let complete = summary.clone();
    std::fs::write(&case_path, "this is no longer a GQT file").unwrap();
    let replay = |path: &Path| {
        Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
            .arg("--replay")
            .arg(path)
            .output()
            .unwrap()
    };
    let output = replay(&path);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    summary["attempts"][0]["outcome"]["Ok"]["observations"][0] = "changed actual evidence".into();
    let tampered = dir.path().join("tampered.json");
    for field in ["scope", "not_run"] {
        let mut incorrect = complete.clone();
        incorrect[field] = if field == "scope" {
            "full".into()
        } else {
            serde_json::json!([])
        };
        std::fs::write(&tampered, serde_json::to_vec(&incorrect).unwrap()).unwrap();
        let output = replay(&tampered);
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("execution coverage"));
        assert_eq!(report(&output).1["scope"], "partial");
    }
    std::fs::write(&tampered, serde_json::to_vec(&summary).unwrap()).unwrap();
    let output = replay(&tampered);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("replay_mismatch"));
    for duplicate in [false, true] {
        let mut incomplete = complete.clone();
        let attempts = incomplete["attempts"].as_array_mut().unwrap();
        if duplicate {
            attempts.push(attempts[0].clone());
        } else {
            attempts.pop();
        }
        std::fs::write(&tampered, serde_json::to_vec(&incomplete).unwrap()).unwrap();
        let output = replay(&tampered);
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("execution inventory"));
    }
    summary["executable_digest"] = "changed executable".into();
    for attempt in summary["attempts"].as_array_mut().unwrap() {
        attempt["input"]["executable_digest"] = "changed executable".into();
    }
    std::fs::write(&tampered, serde_json::to_vec(&summary).unwrap()).unwrap();
    let output = replay(&tampered);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("environment_changed"));
}

#[cfg(tokio_unstable)]
#[test]
fn several_seams_before_one_step_each_deliver_and_a_repeated_seam_is_refused() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(
        root.join("cases/mutation_contention_and_lost_ack_survive_reopen.gqt"),
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("two_seams.gqt");
    std::fs::write(&path, &text).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(&path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let (_, summary) = report(&output);
    let delivered = summary["attempts"][0]["outcome"]["Ok"]["evidence"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|event| event["kind"] == "seam_delivered")
        .map(|event| event["value"]["at"].as_str().unwrap().to_string())
        .collect::<Vec<_>>();
    assert_eq!(
        delivered,
        vec!["publish.load_state", "publish.post_merge_pre_ack"],
        "one delivery record per seam, in declaration order"
    );

    let confirm_block =
        "--- seam\nat: publish.load_state\noccurrence: 1\naction: contention\nscope: next_step\n";
    let repeated = text.replace(confirm_block, &format!("{confirm_block}\n{confirm_block}"));
    assert_ne!(
        repeated, text,
        "the confirm seam block must be found verbatim"
    );
    std::fs::write(&path, repeated).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(&path)
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("is declared twice before one step"));
}

#[cfg(tokio_unstable)]
#[test]
fn contention_action_records_the_retryable_effect_and_keeps_legacy_fail() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(root.join("cases/mutation_publish_contention_retries.gqt"))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("contention.gqt");
    for action in ["contention", "fail"] {
        std::fs::write(
            &path,
            text.replace("action: contention", &format!("action: {action}")),
        )
        .unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
            .arg(&path)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let (_, summary) = report(&output);
        for attempt in summary["attempts"].as_array().unwrap() {
            let deliveries = attempt["outcome"]["Ok"]["evidence"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|event| event["kind"] == "seam_delivered")
                .collect::<Vec<_>>();
            assert_eq!(deliveries.len(), 1);
            assert_eq!(deliveries[0]["value"]["at"], "publish.load_state");
            assert_eq!(deliveries[0]["value"]["effect"], "contention");
            assert!(
                deliveries[0]["value"]["crossings"].as_u64().unwrap() >= 2,
                "the publisher must retry after the injected contention"
            );
        }
    }
    std::fs::write(
        &path,
        text.replace("publish.load_state", "mutation.post_table_commit"),
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(&path)
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("does not admit action contention"));
}

#[cfg(tokio_unstable)]
#[test]
fn occurrence_is_counted_inside_the_selected_operation() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(root.join("cases/dst_fault_on_second_merge.gqt")).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unreached_occurrence.gqt");
    std::fs::write(&path, text.replace("occurrence: 1", "occurrence: 2")).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(path)
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("seam_unobserved"));
    let (_, summary) = report(&output);
    assert_eq!(
        summary["attempts"].as_array().unwrap().len(),
        2,
        "the completed failure must replay"
    );
}

#[test]
fn fast_corpus_refuses_a_heavy_budget_before_execution() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(root.join("cases/dst_restart_preserves_rows.gqt")).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("heavy_budget.gqt");
    std::fs::write(
        &path,
        text.replace("timeout_ms: 10000", "timeout_ms: 10001"),
    )
    .unwrap();
    let outcome = omnigraph_gqt::run_corpus_case(
        &path,
        Path::new(env!("CARGO_BIN_EXE_omnigraph-gqt")),
        false,
    );
    assert!(
        outcome
            .result
            .unwrap_err()
            .contains("required corpus admits timeout_ms at most 10000")
    );
}

#[test]
fn ambient_execution_overrides_are_refused() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("cases/dst_restart_preserves_rows.gqt");
    for name in [
        "FAILPOINTS",
        "OMNIGRAPH_GQ_CASE_TIMEOUT_SECS",
        "DST_ENTROPY_SEED",
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
            .arg(&path)
            .env(name, "999")
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains(&format!("ambient {name}")));
    }
}

#[cfg(tokio_unstable)]
#[test]
fn selecting_engine_does_not_allow_blessing_a_shared_case() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("cases/dst_restart_preserves_rows.gqt");
    let before = std::fs::read(&path).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(&path)
        .args(["--target", "omnigraph-engine"])
        .env("OMNIGRAPH_GQ_BLESS", "1")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("bless requires"));
    assert_eq!(std::fs::read(&path).unwrap(), before);
}

/// A case that bounds a step's requests is refused under a direct engine
/// environment before any worker: the ledger the section reads runs under DST.
#[test]
fn expect_requests_requires_dst_environments() {
    const CASE: &str = "# issue: none\n--- runner\ntimeout_ms: 10000\nenvironments:\n  - target: omnigraph-engine\n    storage: local-filesystem\n\n--- schema\nnode Person { name: String @key }\n--- seed\n{\"type\":\"Person\",\"data\":{\"name\":\"alice\"}}\n--- mutate\nquery add_bob() { insert Person { name: \"bob\" } }\n--- expect affected: nodes=1 edges=0\n--- expect requests\ntotal <= 100\n";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("capped_on_the_engine.gqt");
    std::fs::write(&path, CASE).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(&path)
        .output()
        .unwrap();
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error.contains("has no door for step 1 (expect requests: request ledger)"),
        "{error}"
    );
    assert!(report(&output).1["attempts"].as_array().unwrap().is_empty());
}

/// The measured counts of a run are report output; a case that pins them
/// bounds a step with `--- expect requests`.
#[cfg(tokio_unstable)]
#[test]
fn measure_counts_schema_contract_requests_issue_817() {
    const CASE: &str = "# issue: none\n--- runner\ntimeout_ms: 10000\nenvironments:\n  - target: omnigraph-engine-dst\n    storage: in-memory-object-store\n    seeds: [0]\n\n--- schema\nnode Person { name: String @key }\n--- seed\n{\"type\":\"Person\",\"data\":{\"name\":\"alice\"}}\n--- mutate\nquery add_bob() { insert Person { name: \"bob\" } }\n--- expect affected: nodes=1 edges=0\n--- mutate\nquery add_carol() { insert Person { name: \"carol\" } }\n--- expect affected: nodes=1 edges=0\n--- query\nquery all() { match { $p: Person } return { $p.name } }\n--- expect unordered\n{\"p.name\":\"alice\"}\n{\"p.name\":\"bob\"}\n{\"p.name\":\"carol\"}\n--- expect shape\np.name: String\n";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("two_inserts_on_main.gqt");
    std::fs::write(&path, CASE).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(&path)
        .arg("--measure")
        .arg("--artifacts")
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let (_, summary) = report(&output);
    let measurements = summary["attempts"][0]["outcome"]["Ok"]["measurements"]
        .as_array()
        .expect("the first attempt is measured");
    let contract_files = |slot: &str, step: u64| -> Vec<String> {
        let group = measurements
            .iter()
            .find(|group| group["slot"] == slot && group["step"] == step)
            .expect("a measured group");
        let mut files: Vec<String> = group["value"]["log"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|request| request["path"].as_str()?.rsplit('/').next())
            .filter(|name| {
                matches!(
                    *name,
                    "_schema.pg" | "_schema.ir.json" | "__schema_state.json"
                )
            })
            .map(str::to_string)
            .collect();
        files.sort();
        files
    };
    assert!(contract_files("setup", 0).is_empty());
    for step in [1, 2, 3] {
        assert!(
            contract_files("step", step).is_empty(),
            "step {step}: the schema contract is inline in the catalog"
        );
    }
    let mut ordinals: std::collections::BTreeMap<&str, std::collections::BTreeSet<u64>> =
        Default::default();
    let mut written = std::collections::BTreeSet::new();
    for group in measurements {
        for request in group["value"]["log"].as_array().unwrap() {
            let path = request["path"].as_str().unwrap();
            let object = request.get("object").and_then(serde_json::Value::as_u64);
            assert_eq!(
                object.is_some(),
                path.contains("<uuid>") || path.contains("<ulid>"),
                "`object` is on a redacted name and on no other: {request}"
            );
            let Some(object) = object else { continue };
            ordinals.entry(path).or_default().insert(object);
            match request["verb"].as_str().unwrap() {
                "put" => assert!(
                    written.insert((path, object)),
                    "two puts on {path} object {object}: a uuid-named object is written \
                     once, so a count that restarts in every group gives two objects one ordinal"
                ),
                "get" | "head" => assert!(
                    written.contains(&(path, object)),
                    "{path} object {object} is read and no earlier put carries that \
                     ordinal: one object has two ordinals"
                ),
                _ => {}
            }
        }
    }
    for (path, seen) in &ordinals {
        assert!(
            seen.iter().copied().eq(1..=seen.len() as u64),
            "{path}: the ordinals of the whole run are 1..n, got {seen:?}"
        );
    }
    assert!(
        ordinals.values().any(|seen| seen.len() > 1),
        "three commits leave several objects under one redacted name; with one each the \
         checks above compare nothing"
    );
    let io_counts = |slot: &str, step: u64| -> serde_json::Value {
        summary["attempts"][0]["outcome"]["Ok"]["evidence"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| {
                row["kind"] == "io" && row["value"]["slot"] == slot && row["value"]["step"] == step
            })
            .expect("an io evidence row")["value"]
            .clone()
    };
    let control_classes = |counts: &serde_json::Value| -> Vec<(String, u64)> {
        counts["by_class"]
            .as_object()
            .unwrap()
            .iter()
            .filter(|(class, _)| class.starts_with("control_"))
            .map(|(class, count)| (class.clone(), count.as_u64().unwrap()))
            .collect()
    };
    assert_eq!(
        control_classes(&io_counts("setup", 0)),
        [
            ("control_claim.delete".to_string(), 1),
            ("control_claim.put".to_string(), 1),
            ("control_manifest.head_failed".to_string(), 2),
            ("control_manifest.list".to_string(), 2),
            ("control_probe.delete".to_string(), 1),
            ("control_probe.put".to_string(), 1),
        ],
        "setup measures the init claim, capability probe and two manifest preflights"
    );
    // `name` is a String `@key`, so Person carries a full-text segment from its
    // first write, and Lance's detached commit loads the base's indexes. Behind
    // a strict insert's inline transaction the index section lies outside the
    // tail block the open read, and Lance opens the manifest again without the
    // size it already learned: that HEAD is one read a step may repeat. The
    // other is the catalog freshness probe's HEAD of the held `__manifest`
    // version, which a write makes when it captures its branch and again when
    // it revalidates that capture.
    let repeated_heads = |step: u64, class: &str| -> u64 {
        let group = measurements
            .iter()
            .find(|group| group["slot"] == "step" && group["step"] == step)
            .expect("a measured group");
        let mut seen = std::collections::BTreeSet::new();
        group["value"]["log"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|request| request["class"] == class && request["verb"] == "head")
            .filter(|request| !seen.insert(request["path"].as_str().unwrap().to_string()))
            .count() as u64
    };
    for step in [1, 2, 3] {
        let counts = io_counts("step", step);
        assert!(
            control_classes(&counts).is_empty(),
            "step {step}: the inline contract needs no control-adapter requests"
        );
        assert_eq!(
            counts["repeat_reads"],
            repeated_heads(step, "table_meta") + repeated_heads(step, "manifest_meta"),
            "step {step}: neither the inline contract nor table data repeats a read, \
             except the reopen of an indexed table's manifest and the freshness \
             probe's HEAD of the held `__manifest` version"
        );
    }
    assert_eq!(
        repeated_heads(2, "table_meta"),
        0,
        "the second insert reopens nothing: the first insert's commit left its handle in \
         the table handle cache under the pin the published row carries"
    );
    assert_eq!(
        repeated_heads(3, "manifest_meta"),
        0,
        "a read probes its branch's freshness once"
    );
}

/// Every object under a root with its size and ETag, sorted by key: a
/// `file://` directory through `LocalFileSystem`, an `s3://` prefix through
/// the storage crate's test helper.
fn listing(runtime: &tokio::runtime::Runtime, uri: &str) -> Vec<(String, u64, Option<String>)> {
    use futures::TryStreamExt;
    use object_store::ObjectStore;
    let store: std::sync::Arc<dyn ObjectStore> = match uri.strip_prefix("file://") {
        Some(dir) => {
            std::sync::Arc::new(object_store::local::LocalFileSystem::new_with_prefix(dir).unwrap())
        }
        None => omnigraph_storage::read_through_contract::s3_prefix_store(uri).unwrap(),
    };
    let mut rows: Vec<_> = runtime
        .block_on(
            store
                .list(None)
                .map_ok(|meta| (meta.location.to_string(), meta.size, meta.e_tag))
                .try_collect(),
        )
        .unwrap();
    rows.sort();
    rows
}

/// The sorted `Person` names a handle over `uri` answers on `branch`: the
/// graph there, or with `base` the clone of that base rooted there.
fn person_names(
    runtime: &tokio::runtime::Runtime,
    uri: &str,
    base: Option<&str>,
    branch: &str,
) -> Vec<String> {
    runtime.block_on(async {
        let db = match base {
            Some(base) => omnigraph::db::Omnigraph::open_clone(base, uri).await,
            None => omnigraph::db::Omnigraph::open(uri).await,
        }
        .unwrap();
        let rows = omnigraph::Session::from_defaults(std::sync::Arc::new(db), Default::default())
            .query(
                omnigraph::db::ReadTarget::branch(branch),
                "query all() { match { $p: Person } return { $p.name } }",
                "all",
                &Default::default(),
            )
            .await
            .unwrap()
            .to_rust_json()
            .unwrap();
        let mut names: Vec<String> = rows
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["p.name"].as_str().unwrap().to_owned())
            .collect();
        names.sort();
        names
    })
}

/// The cases under `tests/fixtures/runner/clone/`: the first, with `--store`
/// alone, gives the base its branch `feature`; the four observations run with
/// `--base`, three on one clone root and the fourth on another.
fn run_clone_cases(
    runtime: &tokio::runtime::Runtime,
    base: &str,
    clone_a: &str,
    clone_b: &str,
    storage: &str,
    artifacts: &Path,
) {
    runtime.block_on(async {
        let db = omnigraph::db::Omnigraph::init(base, "node Person { name: String @key }")
            .await
            .unwrap();
        omnigraph::Session::from_defaults(std::sync::Arc::new(db), Default::default())
            .load_jsonl(
                "{\"type\":\"Person\",\"data\":{\"name\":\"alice\"}}",
                omnigraph::loader::LoadMode::Overwrite,
            )
            .await
            .unwrap();
    });
    let cases = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/runner/clone");
    let run = |case: &str, store: &str, base: Option<&str>| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"));
        command.arg(cases.join(case)).args(["--store", store]);
        if let Some(base) = base {
            command.args(["--base", base]);
        }
        let output = command
            .args(["--target", "omnigraph-engine", "--storage", storage])
            .arg("--artifacts")
            .arg(artifacts)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{case} on {store}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let (_, summary) = report(&output);
        assert_eq!(summary["attempts"][0]["input"]["store"], store);
        match base {
            Some(base) => assert_eq!(summary["attempts"][0]["input"]["base"], base),
            None => assert!(summary["attempts"][0]["input"]["base"].is_null()),
        }
    };
    run("the_base_holds_a_feature_branch.gqt", base, None);
    let before = listing(runtime, base);
    for (case, clone) in [
        ("a_new_clone_answers_as_its_base.gqt", clone_a),
        ("writes_behave_as_on_an_ordinary_root.gqt", clone_a),
        ("a_later_open_finds_the_clones_own_state.gqt", clone_a),
        ("two_clones_of_one_base_are_independent.gqt", clone_b),
    ] {
        run(case, clone, Some(base));
    }
    assert_eq!(
        listing(runtime, base),
        before,
        "the base's listing and ETags are as they were"
    );
    assert_eq!(person_names(runtime, base, None, "main"), ["alice"]);
    assert_eq!(
        person_names(runtime, base, None, "feature"),
        ["alice", "dave"]
    );
    assert_eq!(
        person_names(runtime, clone_a, Some(base), "main"),
        ["alice", "bob"]
    );
    assert_eq!(
        person_names(runtime, clone_b, Some(base), "main"),
        ["alice", "carol"]
    );
    assert_eq!(
        person_names(runtime, clone_b, Some(base), "feature"),
        ["alice", "dave"]
    );
}

#[test]
fn clone_cases_run_over_a_local_base() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    for name in ["base", "clone-a", "clone-b"] {
        std::fs::create_dir(dir.path().join(name)).unwrap();
    }
    let uri = |name: &str| format!("file://{}/{name}", dir.path().display());
    run_clone_cases(
        &runtime,
        &uri("base"),
        &uri("clone-a"),
        &uri("clone-b"),
        "local-filesystem",
        dir.path(),
    );
}

#[test]
fn clone_cases_run_against_a_bucket() {
    let Ok(bucket) = std::env::var("OMNIGRAPH_S3_TEST_BUCKET") else {
        eprintln!("skipping s3 clone cases: OMNIGRAPH_S3_TEST_BUCKET is not set");
        return;
    };
    let prefix = std::env::var("OMNIGRAPH_S3_TEST_PREFIX")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "omnigraph-itests".to_string());
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = format!("s3://{bucket}/{prefix}/gqt-clone/{unique}");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    run_clone_cases(
        &runtime,
        &format!("{root}/base"),
        &format!("{root}/clone-a"),
        &format!("{root}/clone-b"),
        "s3-compatible",
        dir.path(),
    );
    runtime.block_on(async {
        omnigraph::storage::storage_for_uri(&root)
            .unwrap()
            .delete_prefix(&root)
            .await
            .unwrap();
    });
}

#[test]
fn fixture_store_runs_against_a_bucket() {
    let Ok(bucket) = std::env::var("OMNIGRAPH_S3_TEST_BUCKET") else {
        eprintln!("skipping s3 fixture store: OMNIGRAPH_S3_TEST_BUCKET is not set");
        return;
    };
    let prefix = std::env::var("OMNIGRAPH_S3_TEST_PREFIX")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "omnigraph-itests".to_string());
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let store = format!("s3://{bucket}/{prefix}/gqt-fixture-store/{unique}");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runner = DIRECT.replace("local-filesystem", "s3-compatible");
    let case = write_case(dir.path(), "bucket.gqt", &fixture_case(&runner, 2));
    let built = run_under(None, &case, dir.path(), &["--store", &store]);
    assert_passed(&built);
    let [outcome, root, key] = base_line(&built);
    assert_eq!(outcome, "built");
    let before = listing(&runtime, &root);
    let found = run_under(None, &case, dir.path(), &["--store", &store]);
    assert_passed(&found);
    assert_eq!(base_line(&found), ["found".to_owned(), root.clone(), key]);
    assert_eq!(listing(&runtime, &root), before);
    assert!(listing(&runtime, &format!("{store}/clones")).is_empty());
    let graph = run_under(None, &case, dir.path(), &["--store", &root]);
    assert_refused(&graph, "invalid_case", "is the root of a graph");
    runtime.block_on(async {
        omnigraph::storage::storage_for_uri(&store)
            .unwrap()
            .delete_prefix(&store)
            .await
            .unwrap();
    });
}

/// A clone in a simulated bucket reads its base and writes its own root through
/// the control adapter and Lance: the S3 clone path with no bucket to run it on.
/// A `.gqt` case cannot give its bucket a second name, nor put a folder marker in it.
#[test]
fn a_clone_runs_on_a_simulated_bucket() {
    let bucket = omnigraph_storage::simulated_bucket::SimulatedBucket::new(
        omnigraph_storage::simulated_bucket::Provider::S3,
    );
    let _names = bucket
        .answer_to(&["gqt-simulated-clone", "gqt-simulated-clone-again"])
        .unwrap();
    let base = "s3://gqt-simulated-clone/base";
    let clone = "s3://gqt-simulated-clone/clone";
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let load = |db: omnigraph::db::Omnigraph, name: &str, mode: omnigraph::loader::LoadMode| {
        let row = format!("{{\"type\":\"Person\",\"data\":{{\"name\":\"{name}\"}}}}");
        async move {
            omnigraph::Session::from_defaults(std::sync::Arc::new(db), Default::default())
                .load_jsonl(&row, mode)
                .await
                .unwrap();
        }
    };
    runtime.block_on(async {
        let db = omnigraph::db::Omnigraph::init(base, "node Person { name: String @key }")
            .await
            .unwrap();
        load(db, "alice", omnigraph::loader::LoadMode::Overwrite).await;
    });
    let before = listing(&runtime, base);
    assert_eq!(person_names(&runtime, clone, Some(base), "main"), ["alice"]);
    runtime.block_on(async {
        let db = omnigraph::db::Omnigraph::open_clone(base, clone)
            .await
            .unwrap();
        load(db, "bob", omnigraph::loader::LoadMode::Append).await;
    });
    assert_eq!(
        person_names(&runtime, clone, Some(base), "main"),
        ["alice", "bob"]
    );
    assert_eq!(person_names(&runtime, base, None, "main"), ["alice"]);
    assert_eq!(
        listing(&runtime, base),
        before,
        "the base's listing and ETags are as they were"
    );

    runtime.block_on(async { bucket.put_empty("base/").await.unwrap() });
    let marked = listing(&runtime, base);
    assert_eq!(
        person_names(&runtime, clone, Some(base), "main"),
        ["alice", "bob"],
        "a folder marker at the base's key changes nothing for a clone beside it"
    );
    let inside = "s3://gqt-simulated-clone-again/base/inner";
    let refused = runtime.block_on(async {
        omnigraph::db::Omnigraph::open_clone(base, inside)
            .await
            .err()
            .map(|error| error.to_string())
    });
    assert!(
        refused
            .as_deref()
            .is_some_and(|text| text.contains("do not contain each other")),
        "a clone root inside its base under the bucket's second name: {refused:?}"
    );
    assert_eq!(
        listing(&runtime, base),
        marked,
        "a refused open writes nothing into the base"
    );
}

/// A case cannot name the paths and file kinds `--check` is handed.
#[test]
fn check_reports_a_path_that_names_no_case_and_checks_the_rest() {
    const CLEAN: &str = r#"# issue: none
--- runner
timeout_ms: 10000
environments:
  - target: omnigraph-engine
    storage: local-filesystem

--- query
branch list
--- expect unordered
{"name":"main"}
--- expect shape
name: String
"#;
    let dir = tempfile::tempdir().unwrap();
    let empty = dir.path().join("empty");
    std::fs::create_dir(&empty).unwrap();
    let clean = dir.path().join("clean.gqt");
    std::fs::write(&clean, CLEAN).unwrap();
    let refused_twice = dir.path().join("refused_twice.gqt");
    std::fs::write(
        &refused_twice,
        CLEAN
            .replace("timeout_ms: 10000", "timeout_ms: soon")
            .replace("--- expect unordered", "--- expect sorted"),
    )
    .unwrap();
    let check = |json: bool| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"));
        command.arg("--check");
        if json {
            command.arg("--json");
        }
        let output = command
            .args([&empty, &clean, &refused_twice])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert_eq!(
            String::from_utf8_lossy(&output.stderr).trim(),
            "2 errors in 1 of 2 files; 1 path names no case"
        );
        String::from_utf8(output.stdout).unwrap()
    };
    let text = check(false);
    for line in [
        format!("{0}: invalid_case: no .gqt case under {0}", empty.display()),
        format!("ok {}", clean.display()),
        format!("{}:2: runner_config: ", refused_twice.display()),
        format!("{}:10: unknown_expect_mode: ", refused_twice.display()),
    ] {
        assert!(text.contains(&line), "{line}: {text}");
    }
    let objects: Vec<serde_json::Value> = check(true)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let codes: Vec<Vec<&str>> = objects
        .iter()
        .map(|object| {
            object["errors"]
                .as_array()
                .unwrap()
                .iter()
                .map(|error| error["code"].as_str().unwrap())
                .collect()
        })
        .collect();
    assert_eq!(
        codes,
        [
            vec!["invalid_case"],
            vec![],
            vec!["runner_config", "unknown_expect_mode"]
        ]
    );
    assert_eq!(objects[0]["path"], empty.display().to_string());
}

/// Every shape of a concurrent block the parser refuses, one fixture per
/// shape under `tests/fixtures/check/concurrent/`, read by `--check`: the
/// refusal texts are the format's contract, pinned by files, not Rust strings.
#[test]
fn check_refuses_every_concurrent_block_shape() {
    const REFUSALS: &[(&str, &str)] = &[
        (
            "free_running_with_order",
            "takes no `order:` line; a block with a script is `--- concurrent scripted`",
        ),
        (
            "scripted_without_order",
            "ends with its `order:` line; a block with no named interleaving is `--- concurrent`",
        ),
        ("header_other_word", "got `--- concurrent extra`"),
        (
            "counted_label_in_scripted",
            "a worker count belongs to a free-running `--- concurrent` block",
        ),
        ("zero_workers", "`x0` is not a worker count"),
        ("count_not_a_number", "`xabc` is not a worker count"),
        ("one_session", "at least two sessions"),
        ("five_labels", "at most 4 labels"),
        ("unbound_marker", "only `${worker}` is bound inside a block"),
        ("per_worker_expect", "`w1.0` is not a session of the block"),
        ("expect_missing_label", "session `r1` has no expect line"),
        ("expect_twice", "session `w1` has two expect lines"),
        ("expect_unknown_label", "`zz` is not a session of the block"),
        ("expect_with_mode_word", "`--- expect` is bare"),
        (
            "expect_hash_line",
            "`#` lines are refused inside the expect section",
        ),
        ("params_after_block", "takes no params"),
        ("session_with_params", "declares parameters"),
        ("two_declarations", "holds exactly one declaration"),
        (
            "branch_create_statement",
            "a `branch merge` or a `load generate:` recipe",
        ),
        ("settings_line_in_session", "carries `set` or `reset` lines"),
        ("recipe_too_few_rows", "deals 2 rows to 3 workers"),
        ("recipe_without_key", "needs a `kind: key` column"),
        (
            "recipe_branch_header",
            "a session's branch is its `on <branch>`",
        ),
        ("recipe_two_tables", "a dealt recipe has one table, got 2"),
        (
            "recipe_with_marker",
            "bound on the session line and nowhere in the recipe",
        ),
        (
            "recipe_edge_table",
            "`Knows` is an edge table, which the readback after the block cannot match by key",
        ),
        (
            "recipe_blob_column",
            "column `doc` is a blob, which the readback after the block cannot project through GQ",
        ),
        ("block_in_loop", "inside a loop"),
        ("reserved_label", "`setup` is reserved"),
        ("duplicate_label", "session `w1` is declared twice"),
        (
            "uppercase_label",
            "a block opens with `<label>[ x<n>][ on <branch>]: <statement>`",
        ),
        (
            "empty_branch",
            "a block opens with `<label>[ x<n>][ on <branch>]: <statement>`",
        ),
    ];
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/check/concurrent");
    let fixtures = std::fs::read_dir(&dir)
        .unwrap()
        .filter(|entry| {
            entry
                .as_ref()
                .unwrap()
                .path()
                .extension()
                .is_some_and(|ext| ext == "gqt")
        })
        .count();
    assert_eq!(
        fixtures,
        REFUSALS.len(),
        "a fixture without a row, or a row without a fixture"
    );
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg("--check")
        .arg(&dir)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    let text = String::from_utf8(output.stdout).unwrap();
    for (name, needle) in REFUSALS {
        let path = dir.join(format!("{name}.gqt"));
        let prefix = format!("{}:", path.display());
        let lines: Vec<&str> = text
            .lines()
            .filter(|line| line.starts_with(&prefix))
            .collect();
        assert!(
            lines.iter().any(|line| line.contains(needle)),
            "{name}: expected `{needle}` in {lines:?}"
        );
    }
}

/// A dealt row deleted after it was dealt fails the block at the readback, and
/// the red names the pass and the session order that produced it (the dealing
/// worker is declared first, so pass 0 deals the row and then deletes it).
#[test]
fn a_dealt_row_tampered_after_dealing_fails_the_block_naming_the_order() {
    let path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/runner/dealt_row_tampered.gqt");
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(&path)
        .output()
        .expect("run the tampered dealt fixture");
    assert!(!output.status.success(), "accepted a deleted dealt row");
    let stderr = String::from_utf8_lossy(&output.stderr);
    for needle in [
        "session `writer` acknowledged dealt row 0 (slug = \"cw-000\") on main and the readback found 0 rows",
        "pass 0 of 2: step 1 ran its sessions in the order writer, tamper",
    ] {
        assert!(stderr.contains(needle), "missing `{needle}` in {stderr}");
    }
}

/// `--jobs` is the worker processes in flight: a positive integer, given once.
#[test]
fn jobs_takes_a_positive_integer_once() {
    let case = Path::new(env!("CARGO_MANIFEST_DIR")).join("cases/dst_restart_preserves_rows.gqt");
    for (arguments, expected) in [
        (vec!["--jobs"], "--jobs requires a positive integer"),
        (vec!["--jobs", "0"], "--jobs requires a positive integer"),
        (vec!["--jobs", "two"], "--jobs requires a positive integer"),
        (
            vec!["--jobs", "2", "--jobs", "2"],
            "unknown or repeated option",
        ),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
            .arg(&case)
            .args(&arguments)
            .output()
            .expect("run the runner with a --jobs spelling");
        assert!(!output.status.success(), "accepted {arguments:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(expected), "{arguments:?}: {stderr}");
    }
}

/// A seed's two executions at once (`--jobs 2`) write the report that one
/// after the other (`--jobs 1`) writes, for a passing case and for one whose
/// assertion fails in every execution.
#[cfg(tokio_unstable)]
#[test]
fn both_executions_at_once_write_the_report_of_one_after_the_other() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/runner/two_seeds.gqt");
    let text = std::fs::read_to_string(fixture).unwrap();
    let dir = tempfile::tempdir().unwrap();
    for (name, passes) in [("passing", true), ("failing", false)] {
        let path = dir.path().join(format!("{name}.gqt"));
        let bob = "{\"p.name\":\"bob\"}\n";
        std::fs::write(
            &path,
            if passes {
                text.clone()
            } else {
                text.replacen(bob, "", 1)
            },
        )
        .unwrap();
        let run = |jobs: &str| {
            let artifacts = tempfile::tempdir().unwrap();
            let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
                .arg(&path)
                .args(["--jobs", jobs, "--artifacts"])
                .arg(artifacts.path())
                .output()
                .expect("run the two-seed fixture");
            assert_eq!(
                output.status.success(),
                passes,
                "{name} at --jobs {jobs}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let mut summary = report(&output).1;
            summary.as_object_mut().unwrap().remove("invocation_id");
            for attempt in summary["attempts"].as_array_mut().unwrap() {
                attempt.as_object_mut().unwrap().remove("documents");
            }
            summary
        };
        let (one_after_the_other, at_once) = (run("1"), run("2"));
        assert_eq!(
            one_after_the_other["attempts"].as_array().map(Vec::len),
            Some(4),
            "{name}: two seeds, two executions each: {one_after_the_other}"
        );
        assert_eq!(one_after_the_other, at_once, "{name}");
    }
}

/// A seed whose executions outlast the file budget: the first is the timeout,
/// and the second has no attempt and is reported not run, whether it was in
/// flight beside the first or not.
#[cfg(tokio_unstable)]
#[test]
fn file_deadline_ends_a_second_execution_in_flight() {
    let case =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/runner/outlasts_its_budget.gqt");
    for jobs in ["1", "2"] {
        let artifacts = tempfile::tempdir().unwrap();
        let started = std::time::Instant::now();
        let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
            .arg(&case)
            .args(["--jobs", jobs, "--artifacts"])
            .arg(artifacts.path())
            .output()
            .expect("run the fixture that outlasts its budget");
        let elapsed = started.elapsed();
        assert!(
            !output.status.success(),
            "--jobs {jobs} finished 5000 commits in 5 s"
        );
        assert!(
            elapsed < std::time::Duration::from_secs(8),
            "--jobs {jobs}: the runner returned {elapsed:?} after a 5 s budget"
        );
        let summary = report(&output).1;
        assert_eq!(summary["code"], "timeout", "--jobs {jobs}: {summary}");
        let attempts = summary["attempts"].as_array().unwrap();
        assert_eq!(attempts.len(), 1, "--jobs {jobs}: {summary}");
        assert_eq!(attempts[0]["replay"], 0, "--jobs {jobs}: {summary}");
        assert!(
            attempts[0]["outcome"]["Err"]
                .as_str()
                .is_some_and(|error| error.starts_with("timeout: worker exceeded wall-time budget")),
            "--jobs {jobs}: {summary}"
        );
        let not_run = summary["not_run"].as_array().unwrap();
        assert_eq!(not_run.len(), 1, "--jobs {jobs}: {summary}");
        assert_eq!(
            not_run[0]["execution"]["replay"], 1,
            "--jobs {jobs}: {summary}"
        );
        assert_eq!(
            not_run[0]["reason"]["kind"], "suppressed",
            "--jobs {jobs}: {summary}"
        );
    }
}

/// A case cannot read the runner's own output directory.
#[test]
fn artifacts_hold_a_document_per_inspected_query_step() {
    let case = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("cases/v2/planner/cost_decisions_made_again_from_counted_rows.gqt");
    let artifacts = tempfile::tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(&case)
        .arg("--artifacts")
        .arg(artifacts.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let (_, summary) = report(&output);
    let attempts = summary["attempts"].as_array().unwrap();
    assert_eq!(attempts.len(), 1);
    let dir = Path::new(attempts[0]["documents"].as_str().unwrap());
    assert_eq!(
        dir,
        artifacts
            .path()
            .join("documents/cost_decisions_made_again_from_counted_rows/attempt-1")
    );
    let mut names = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect::<Vec<_>>();
    names.sort();
    assert_eq!(
        names,
        [
            "001-step-1.json",
            "002-step-2.json",
            "003-step-3.json",
            "004-step-4.json"
        ]
    );
    for (index, name) in names.iter().enumerate() {
        let document: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join(name)).unwrap()).unwrap();
        assert_eq!(document["step"], index as u64 + 1, "{name}");
        assert!(document["query"].is_string(), "{name}: {document}");
        assert!(
            document["explain"]["physical_plan"].is_object(),
            "{name}: {document}"
        );
        assert!(
            !document["explain"]["decisions"]
                .as_array()
                .unwrap()
                .is_empty(),
            "{name}: {document}"
        );
        let profile = document["profile"].as_array().unwrap();
        assert!(
            profile.iter().any(|row| row["node"] == "Scan"),
            "{name}: {document}"
        );
        if index < 3 {
            assert!(
                profile.iter().any(|row| row["node"] == "decision"),
                "{name}: {document}"
            );
        }
    }
    let plain = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(&case)
        .output()
        .unwrap();
    assert!(
        plain.status.success(),
        "{}",
        String::from_utf8_lossy(&plain.stderr)
    );
    assert!(report(&plain).1["attempts"][0].get("documents").is_none());
}

use std::process::{Command, Output};

fn report(output: &Output) -> serde_json::Value {
    let text = String::from_utf8_lossy(&output.stdout);
    let path = text
        .lines()
        .find_map(|line| line.strip_prefix("GQT report: "))
        .expect("terminal report");
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

/// Replay settings live in invocation JSON, outside the case format.
#[test]
fn reports_settings_and_refuses_modified_replay_settings() {
    let directory = tempfile::tempdir().unwrap();
    let case = directory.path().join("effective_settings.gqt");
    let text = include_str!("../../cases/dst_restart_preserves_rows.gqt");
    let engine_only = text.replace(
        "  - target: omnigraph-engine-dst\n    storage: in-memory-object-store\n    seeds: [0, 42]\n",
        "",
    );
    std::fs::write(&case, engine_only).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
        .arg(&case)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let summary = report(&output);
    let settings = &summary["attempts"][0]["input"]["effective_settings"];
    assert_eq!(settings["rayon_num_threads"], 1);
    assert_eq!(settings["lance_cpu_threads"], 1);
    assert_eq!(settings["lance_deterministic_backoff"], true);
    assert_eq!(settings["dst_entropy_seed"], serde_json::Value::Null);
    assert_eq!(settings["lance_memory_pool"], "dependency_default");
    assert_eq!(settings["tokio"]["kind"], "multi_thread");
    assert_eq!(settings["tokio"]["worker_threads"], 2);
    assert_eq!(settings["tokio"]["thread_stack_bytes"], 16 * 1024 * 1024);

    let changed_path = directory.path().join("changed_settings.json");
    for (field, value) in [
        ("rayon_num_threads", serde_json::json!(2)),
        ("lance_cpu_threads", serde_json::json!(2)),
        ("lance_deterministic_backoff", serde_json::json!(false)),
        ("dst_entropy_seed", serde_json::json!(42)),
        (
            "tokio",
            serde_json::json!({"kind": "seeded_current_thread"}),
        ),
    ] {
        let mut changed = summary.clone();
        changed["attempts"][0]["input"]["effective_settings"][field] = value;
        std::fs::write(&changed_path, serde_json::to_vec(&changed).unwrap()).unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
            .arg("--replay")
            .arg(&changed_path)
            .output()
            .unwrap();
        assert!(!output.status.success(), "accepted changed {field}");
        assert!(
            String::from_utf8_lossy(&output.stderr)
                .contains("environment_changed: effective worker settings differ"),
            "{output:?}"
        );
    }
}

/// `dst_restart_preserves_rows.gqt` on one environment: a seed row, an
/// insert, a restart and a read.
fn seeded_case(path: &std::path::Path, dst: bool) {
    let text = include_str!("../../cases/dst_restart_preserves_rows.gqt");
    let dropped = if dst {
        "  - target: omnigraph-engine\n    storage: local-filesystem\n"
    } else {
        "  - target: omnigraph-engine-dst\n    storage: in-memory-object-store\n    seeds: [0, 42]\n"
    };
    assert!(text.contains(dropped));
    std::fs::write(path, text.replace(dropped, "")).unwrap();
}

/// The `io` evidence rows of every attempt: under `--measure`, the request
/// counts of each of its steps.
fn request_counts(summary: &serde_json::Value) -> Vec<Vec<serde_json::Value>> {
    summary["attempts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|attempt| {
            attempt["outcome"]["Ok"]["evidence"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|event| event["kind"] == "io")
                .cloned()
                .collect()
        })
        .collect()
}

fn assert_worker_second_publisher(dst: bool) {
    let directory = tempfile::tempdir().unwrap();
    let case = directory.path().join("second_publisher.gqt");
    seeded_case(&case, dst);
    let mut measured = Vec::new();
    for value in [None, Some("off"), Some("graph_log")] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"));
        command.arg(&case);
        if dst {
            command
                .arg("--measure")
                .arg("--artifacts")
                .arg(directory.path());
        }
        match value {
            Some(value) => command.env(omnigraph_gqt::SECOND_PUBLISHER_ENV, value),
            None => command.env_remove(omnigraph_gqt::SECOND_PUBLISHER_ENV),
        };
        let output = command.output().unwrap();
        assert!(output.status.success(), "{value:?}: {output:?}");
        let summary = report(&output);
        measured.push(request_counts(&summary));
        let attempts = summary["attempts"].as_array().unwrap();
        assert!(!attempts.is_empty());
        for attempt in attempts {
            let evidence = attempt["outcome"]["Ok"]["evidence"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|event| event["kind"] == "second_publisher")
                .map(|event| &event["value"])
                .collect::<Vec<_>>();
            if value == Some("graph_log") {
                assert_eq!(attempt["input"]["second_publisher"], "graph_log");
                assert_eq!(evidence.len(), 1);
                assert_eq!(evidence[0]["value"], "graph_log");
                assert!(
                    evidence[0]["entries"].as_u64().unwrap() >= 3,
                    "the genesis, the seed and the insert each append an entry: {evidence:?}"
                );
                assert_eq!(
                    evidence[0]["findings"], 0,
                    "a graph of a process told the log appends entries: {evidence:?}"
                );
                let reads = attempt["outcome"]["Ok"]["measurements"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|row| row["kind"] == "second_publisher_reads")
                    .map(|row| row["reads"].as_u64().unwrap())
                    .expect("the read count rides the measurements");
                assert!(
                    reads >= 1,
                    "the open after the restart reads the catalog through the forwarding reader"
                );
            } else {
                assert!(
                    attempt["input"].get("second_publisher").is_none(),
                    "{value:?}"
                );
                assert!(evidence.is_empty(), "{value:?}: {evidence:?}");
            }
        }
    }
    if dst {
        assert!(measured[0].iter().all(|steps| !steps.is_empty()));
        assert!(measured[2].iter().all(|steps| !steps.is_empty()));
        assert_ne!(
            measured[2], measured[0],
            "the log is a second catalog whose requests are its own: entries in place of `__manifest` versions"
        );
    }
}

#[test]
fn direct_worker_publishes_through_the_log() {
    assert_worker_second_publisher(false);
}

#[cfg(tokio_unstable)]
#[test]
fn dst_worker_publishes_through_the_log() {
    assert_worker_second_publisher(true);
}

#[test]
fn invalid_second_publisher_is_refused_before_a_worker_runs() {
    let directory = tempfile::tempdir().unwrap();
    let case = directory.path().join("invalid_second_publisher.gqt");
    seeded_case(&case, false);
    for value in ["typo", "graph"] {
        let output = Command::new(env!("CARGO_BIN_EXE_omnigraph-gqt"))
            .arg(&case)
            .env(omnigraph_gqt::SECOND_PUBLISHER_ENV, value)
            .output()
            .unwrap();
        assert!(!output.status.success(), "{output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr)
                .contains("invalid_case: OMNIGRAPH_GQ_SECOND_PUBLISHER"),
            "{output:?}"
        );
        let summary = report(&output);
        assert_eq!(summary["code"], "invalid_case");
        assert!(summary["attempts"].as_array().unwrap().is_empty());
    }
}

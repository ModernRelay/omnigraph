//! Data commands: load/query/mutate/branch/commit/export/snapshot/policy/embed/maintenance.
//! Moved verbatim from tests/cli.rs in the modularization.

use omnigraph_cluster::test_support::applied_graph_path;
use std::fs;

use assert_cmd::Command;
use serde_json::{Value, json};
use sha2::Digest;
use tempfile::tempdir;

use crate::support::*;

#[test]
fn short_version_flag_prints_current_cli_version() {
    let output = output_success(cli().arg("-v"));
    let stdout = stdout_string(&output);
    assert!(only_target_report(&output), "{output:?}");

    assert_eq!(
        stdout.trim(),
        format!("omnigraph {}", env!("CARGO_PKG_VERSION"))
    );
}

#[test]
fn long_version_flag_prints_current_cli_version() {
    let output = output_success(cli().arg("--version"));
    let stdout = stdout_string(&output);
    assert!(only_target_report(&output), "{output:?}");

    assert_eq!(
        stdout.trim(),
        format!("omnigraph {}", env!("CARGO_PKG_VERSION"))
    );
}

#[test]
fn blob_get_streams_exact_node_edge_empty_range_and_file_bytes() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_blob_graph(&graph);

    let full = output_success(
        cli()
            .arg("blob")
            .arg("get")
            .args(["node", "Document", "readme", "content"])
            .arg("--target")
            .arg(&graph),
    );
    assert_eq!(full.stdout, BLOB_NODE_BYTES);

    let edge = output_success(
        cli()
            .arg("blob")
            .arg("get")
            .args(["edge", "Attachment", "attachment-1", "payload"])
            .arg("--target")
            .arg(&graph),
    );
    assert_eq!(edge.stdout, BLOB_EDGE_BYTES);

    let empty = output_success(
        cli()
            .arg("blob")
            .arg("get")
            .args(["node", "Document", "empty", "content"])
            .arg("--target")
            .arg(&graph),
    );
    assert!(empty.stdout.is_empty(), "a valid empty Blob is a success");

    let empty_path = temp.path().join("empty.bin");
    fs::write(&empty_path, b"old bytes").unwrap();
    output_success(
        cli()
            .arg("blob")
            .arg("get")
            .args(["node", "Document", "empty", "content"])
            .arg("--out")
            .arg(&empty_path)
            .arg("--target")
            .arg(&graph),
    );
    assert!(
        fs::read(&empty_path).unwrap().is_empty(),
        "a successful valid-empty get must create or truncate --out"
    );

    let offset_and_length = output_success(
        cli()
            .arg("blob")
            .arg("get")
            .args(["node", "Document", "readme", "content"])
            .arg("--offset")
            .arg("1")
            .arg("--length")
            .arg("3")
            .arg("--target")
            .arg(&graph),
    );
    assert_eq!(offset_and_length.stdout, [1, 2, 3]);

    let offset_to_end = output_success(
        cli()
            .arg("blob")
            .arg("get")
            .args(["node", "Document", "readme", "content"])
            .arg("--offset")
            .arg("3")
            .arg("--target")
            .arg(&graph),
    );
    assert_eq!(offset_to_end.stdout, [3, 4, 255]);

    let length_from_zero = output_success(
        cli()
            .arg("blob")
            .arg("get")
            .args(["node", "Document", "readme", "content"])
            .arg("--length")
            .arg("2")
            .arg("--target")
            .arg(&graph),
    );
    assert_eq!(length_from_zero.stdout, [0, 1]);

    let clamped_end = output_success(
        cli()
            .arg("blob")
            .arg("get")
            .args(["node", "Document", "readme", "content"])
            .arg("--length")
            .arg("7")
            .arg("--target")
            .arg(&graph),
    );
    assert_eq!(
        clamped_end.stdout, BLOB_NODE_BYTES,
        "an end beyond the representation clamps to its exact length"
    );

    let output_path = temp.path().join("blob.bin");
    let to_file = output_success(
        cli()
            .arg("blob")
            .arg("get")
            .args(["node", "Document", "readme", "content"])
            .arg("--offset")
            .arg("2")
            .arg("--length")
            .arg("3")
            .arg("--out")
            .arg(&output_path)
            .arg("--target")
            .arg(&graph),
    );
    assert!(
        to_file.stdout.is_empty(),
        "--out must not mix status text with Blob bytes"
    );
    assert_eq!(fs::read(output_path).unwrap(), [2, 3, 4]);

    let chunk_boundary = usize::try_from(omnigraph::BLOB_READ_RANGE_MAX_BYTES).unwrap();
    let large_bytes: Vec<u8> = (0..chunk_boundary + 3)
        .map(|index| (index % 251) as u8)
        .collect();
    merge_managed_blob(&graph, "large", &large_bytes);

    let large_path = temp.path().join("large.bin");
    let large = output_success(
        cli()
            .arg("blob")
            .arg("get")
            .args(["node", "Document", "large", "content"])
            .arg("--out")
            .arg(&large_path)
            .arg("--target")
            .arg(&graph),
    );
    assert!(large.stdout.is_empty());
    let large_file = fs::read(&large_path).unwrap();
    assert_eq!(large_file.len(), chunk_boundary + 3);
    assert_eq!(
        sha2::Sha256::digest(&large_file),
        sha2::Sha256::digest(&large_bytes),
        "embedded get must concatenate consecutive bounded reads exactly"
    );

    let cross_boundary = output_success(
        cli()
            .arg("blob")
            .arg("get")
            .args(["node", "Document", "large", "content"])
            .arg("--offset")
            .arg((chunk_boundary - 2).to_string())
            .arg("--length")
            .arg("5")
            .arg("--target")
            .arg(&graph),
    );
    assert_eq!(
        cross_boundary.stdout,
        large_bytes[chunk_boundary - 2..chunk_boundary + 3]
    );
}

#[test]
fn blob_get_rejects_zero_overflow_and_out_of_bounds_ranges() {
    use crate::support::managed_http::{IntentApiFixture, IntentReply};

    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_blob_graph(&graph);
    let destination = temp.path().join("existing.bin");
    fs::write(&destination, b"preserve me").unwrap();

    for (case, range_args) in [
        ("zero length", vec!["--length", "0"]),
        ("offset beyond end", vec!["--offset", "7"]),
        (
            "u64 addition overflow",
            vec!["--offset", "18446744073709551615", "--length", "2"],
        ),
    ] {
        let output = output_failure(
            cli()
                .arg("blob")
                .arg("get")
                .args(["node", "Document", "readme", "content"])
                .args(range_args)
                .arg("--out")
                .arg(&destination)
                .arg("--target")
                .arg(&graph),
        );
        assert!(
            output.stdout.is_empty(),
            "{case}: a rejected range must emit no payload bytes"
        );
        assert_eq!(fs::read(&destination).unwrap(), b"preserve me", "{case}");
    }

    let missing = output_failure(
        cli()
            .arg("blob")
            .arg("get")
            .args(["node", "Document", "missing", "content"])
            .arg("--out")
            .arg(&destination)
            .arg("--target")
            .arg(&graph),
    );
    assert!(missing.stdout.is_empty());
    assert_eq!(
        fs::read(&destination).unwrap(),
        b"preserve me",
        "a pre-transfer failure must not truncate an existing --out destination"
    );

    // Served output has the same lifecycle. A large truncated body makes
    // transfer begin before EOF, without relying on a socket timing race.
    let prefix: Vec<u8> = (0..256 * 1024).map(|index| (index % 256) as u8).collect();
    for (case, status, bytes, length) in [
        ("refused", 403, b"not Blob bytes".to_vec(), 14),
        ("empty", 200, Vec::new(), 0),
        ("truncated", 200, prefix.clone(), prefix.len() + 1),
    ] {
        fs::write(&destination, b"preserve me").unwrap();
        let server = IntentApiFixture::graph(vec![IntentReply {
            status,
            headers: vec![
                ("Content-Length".into(), length.to_string()),
                ("Content-Type".into(), "application/octet-stream".into()),
                ("ETag".into(), "\"blob-version\"".into()),
                ("Omnigraph-Snapshot-Id".into(), "snapshot".into()),
            ],
            body: bytes,
        }]);
        let output = cli()
            .args([
                "blob", "get", "node", "Document", "readme", "content", "--target",
            ])
            .fixture_target(&server.origin)
            .args(["--graph", "knowledge", "--out"])
            .arg(&destination)
            .timeout(std::time::Duration::from_secs(15))
            .output()
            .unwrap();
        assert_eq!(
            output.status.success(),
            case == "empty",
            "{case}: {output:?}"
        );
        assert!(
            output.stdout.is_empty(),
            "--out never mixes payload with stdout: {case}"
        );
        let stored = fs::read(&destination).unwrap();
        match case {
            "refused" => assert_eq!(stored, b"preserve me"),
            "empty" => assert!(
                stored.is_empty(),
                "successful empty delivery truncates --out"
            ),
            _ => {
                assert!(
                    !stored.is_empty(),
                    "truncated delivery must exercise an actual transferred prefix"
                );
                assert!(
                    prefix.starts_with(&stored),
                    "only delivered binary bytes may remain"
                );
                assert!(
                    String::from_utf8_lossy(&output.stderr).contains("Blob delivery stream"),
                    "{output:?}"
                );
            }
        }
        let requests = server.requests();
        assert_eq!(
            requests.len(),
            2,
            "one discovery and one read, without replay: {case}"
        );
        assert_eq!(requests[0].method, "HEAD");
        assert_eq!(requests[1].method, "GET");
        server.assert_complete();
    }
}

/// `omnigraph index status` reports each declared index's state, as a read: a loaded graph's
/// indexes are `missing` (the load receipt says so too), `index build` makes them `current`, and
/// the report publishes nothing. Human and `--json` output both name the type by its logical name.
// contract: E7, maintain:4
#[test]
fn index_status_reports_missing_then_current_around_index_build_issue_1607() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    let data = fixture("test.jsonl");
    let loaded = parse_stdout_json(&output_success(
        cli()
            .args(["load", "--mode", "overwrite", "--json", "--data"])
            .arg(&data)
            .arg("--target")
            .arg(&graph),
    ));
    let listed = loaded["indexes_not_current"].as_array().unwrap();
    assert!(
        !listed.is_empty(),
        "the load receipt lists the missing indexes: {loaded}"
    );
    assert!(
        listed.iter().all(|index| index["state"] == "missing"),
        "{loaded}"
    );

    let status = |args: &[&str]| {
        let mut command = cli();
        command
            .args(["index", "status"])
            .args(args)
            .arg("--target")
            .arg(&graph);
        command
    };
    let head = resolved_snapshot_id(&graph, "main");
    let report = parse_stdout_json(&output_success(&mut status(&["--json"])));
    assert_eq!(report["graph_branch"], "main");
    let indexes = report["indexes"].as_array().unwrap();
    assert!(!indexes.is_empty() && indexes.iter().all(|index| index["state"] == "missing"));
    assert_eq!(
        resolved_snapshot_id(&graph, "main"),
        head,
        "a status read publishes nothing"
    );
    let human = stdout_string(&output_success(&mut status(&[])));
    assert!(human.contains("missing"), "{human}");
    assert!(
        human.contains("node Person"),
        "the logical type name: {human}"
    );
    assert!(!human.contains("node:Person"), "{human}");

    output_success(cli().args(["index", "build", "--target"]).arg(&graph));
    let report = parse_stdout_json(&output_success(&mut status(&["--json"])));
    assert!(
        report["indexes"]
            .as_array()
            .unwrap()
            .iter()
            .all(|index| index["state"] == "current"),
        "{report}"
    );
    let human = stdout_string(&output_success(&mut status(&[])));
    assert!(human.contains("0 of"), "{human}");
}

#[test]
fn removed_upgrade_commands_refuse_before_opening_a_target() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    for args in [
        &["upgrade"][..],
        &["cluster", "upgrade-ledger"],
        &["schema", "upgrade-system-columns"],
    ] {
        let output = output_failure(cli().args(args).arg("--target").arg(&graph));
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("unrecognized subcommand"),
            "{output:?}"
        );
        assert!(!graph.exists());
    }
}

fn walk_files(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut files = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else {
                files.push(path);
            }
        }
    }
    files
}

/// `omnigraph load` against a local graph refuses a JSONL file over `load_source_max_bytes` from
/// its length, before reading it: the file is not valid UTF-8, so a refusal after the read would be
/// an I/O error instead. The refusal names the setting and nothing is published.
#[test]
fn load_refuses_a_file_over_load_source_max_bytes_before_reading_it_issue_1612() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    let head = resolved_snapshot_id(&graph, "main");
    let data = temp.path().join("big.jsonl");
    fs::write(&data, vec![0xff_u8; 128]).unwrap();

    let output = output_failure(
        cli()
            .env("OMNIGRAPH_LOAD_SOURCE_MAX_BYTES", "64")
            .arg("load")
            .args(["--mode", "replace", "--json"])
            .arg("--data")
            .arg(&data)
            .arg("--target")
            .arg(&graph),
    );
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    for named in [
        "load_source_bytes",
        "load_source_max_bytes",
        "OMNIGRAPH_LOAD_SOURCE_MAX_BYTES",
    ] {
        assert!(text.contains(named), "the refusal names {named}: {text}");
    }
    assert_eq!(
        resolved_snapshot_id(&graph, "main"),
        head,
        "nothing published"
    );
}

/// `load --check` validates and writes nothing (the head does not move, the report says `check`),
/// and refuses what the load would; `--on-error skip` loads the valid records as one commit and
/// lists the rejected ones by line; it is refused with `--mode overwrite`. `--json` carries the one
/// report: counts, commit (null for a check), rejected records and timings.
// contract: write:5, E2
#[test]
fn load_check_and_on_error_skip_report_what_they_did() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);
    let head = resolved_snapshot_id(&graph, "main");
    let data = temp.path().join("batch.jsonl");
    write_jsonl(
        &data,
        &[
            r#"{"type":"Person","data":{"name":"Zed","age":30}}"#,
            "not json",
            r#"{"type":"Nope","data":{"name":"x"}}"#,
            r#"{"type":"Person","data":{"name":"Yan","age":31}}"#,
        ]
        .join("\n"),
    );
    let load = |extra: &[&str]| {
        let mut command = cli();
        command
            .args(["load", "--mode", "replace", "--json", "--data"])
            .arg(&data)
            .args(extra)
            .arg("--target")
            .arg(&graph);
        command
    };

    // Without skip the first fault refuses the whole load; with --check nothing moves either way.
    output_failure(&mut load(&[]));
    output_failure(&mut load(&["--check"]));
    assert_eq!(resolved_snapshot_id(&graph, "main"), head);

    // A check under skip reports the rejected records and writes nothing.
    let report = parse_stdout_json(&output_success(&mut load(&[
        "--check",
        "--on-error",
        "skip",
    ])));
    assert_eq!(report["status"], "checked", "{report}");
    assert!(report["commit"].is_null(), "{report}");
    assert_eq!(report["total_entities"], 2, "{report}");
    assert_eq!(report["rejected_count"], 2, "{report}");
    assert_eq!(report["rejected"][0]["line"], 2);
    assert_eq!(
        resolved_snapshot_id(&graph, "main"),
        head,
        "a check writes nothing"
    );

    // The load itself: one commit of the accepted records.
    let report = parse_stdout_json(&output_success(&mut load(&["--on-error", "skip"])));
    assert_eq!(report["status"], "published", "{report}");
    assert!(report["commit"].is_object(), "{report}");
    assert_eq!(report["rejected_count"], 2);
    assert!(report["timings"]["total_ms"].is_u64());
    assert_ne!(resolved_snapshot_id(&graph, "main"), head);

    // Human output: the checked line, the rejected records, the timings.
    let human = stdout_string(&output_success(
        cli()
            .args([
                "load",
                "--mode",
                "replace",
                "--check",
                "--on-error",
                "skip",
                "--data",
            ])
            .arg(&data)
            .arg("--target")
            .arg(&graph),
    ));
    assert!(human.contains("would load; nothing was written"), "{human}");
    assert!(human.contains("2 records rejected:"), "{human}");
    assert!(
        human.contains("line 2:") && human.contains("timings:"),
        "{human}"
    );

    // skip with overwrite is refused (by the engine's own rule, the one text) and changes nothing.
    let refused = output_failure(
        cli()
            .args([
                "load",
                "--mode",
                "overwrite",
                "--on-error",
                "skip",
                "--yes",
                "--data",
            ])
            .arg(&data)
            .arg("--target")
            .arg(&graph),
    );
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&refused.stdout),
        String::from_utf8_lossy(&refused.stderr)
    );
    assert!(text.contains("refused with mode overwrite"), "{text}");
}

#[test]
fn blob_get_honors_branch_and_immutable_snapshot_targets() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_blob_graph(&graph);
    let original_snapshot = resolved_snapshot_id(&graph, "main");

    output_success(
        cli()
            .arg("branch")
            .arg("create")
            .arg("--from")
            .arg("main")
            .arg("feature")
            .arg("--target")
            .arg(&graph),
    );
    let feature_data = temp.path().join("feature.jsonl");
    write_jsonl(
        &feature_data,
        r#"{"type":"Document","data":{"title":"readme","content":"base64:CQgH","note":"feature"}}"#,
    );
    output_success(
        cli()
            .arg("load")
            .arg("--mode")
            .arg("replace")
            .arg("--branch")
            .arg("feature")
            .arg("--data")
            .arg(&feature_data)
            .arg("--target")
            .arg(&graph),
    );

    let main_data = temp.path().join("main.jsonl");
    write_jsonl(
        &main_data,
        r#"{"type":"Document","data":{"title":"readme","content":"base64:BgUEAw==","note":"main head"}}"#,
    );
    output_success(
        cli()
            .arg("load")
            .arg("--mode")
            .arg("replace")
            .arg("--data")
            .arg(&main_data)
            .arg("--target")
            .arg(&graph),
    );

    let feature = output_success(
        cli()
            .arg("blob")
            .arg("get")
            .args(["node", "Document", "readme", "content"])
            .arg("--branch")
            .arg("feature")
            .arg("--target")
            .arg(&graph),
    );
    assert_eq!(feature.stdout, [9, 8, 7]);

    let main = output_success(
        cli()
            .arg("blob")
            .arg("get")
            .args(["node", "Document", "readme", "content"])
            .arg("--target")
            .arg(&graph),
    );
    assert_eq!(main.stdout, [6, 5, 4, 3]);

    let historical = output_success(
        cli()
            .arg("blob")
            .arg("get")
            .args(["node", "Document", "readme", "content"])
            .arg("--snapshot")
            .arg(&original_snapshot)
            .arg("--target")
            .arg(&graph),
    );
    assert_eq!(historical.stdout, BLOB_NODE_BYTES);
}

#[test]
fn blob_stat_is_structured_and_distinguishes_managed_from_external() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_blob_graph(&graph);

    let managed = parse_stdout_json(&output_success(
        cli()
            .arg("blob")
            .arg("stat")
            .args(["node", "Document", "readme", "content"])
            .arg("--json")
            .arg("--target")
            .arg(&graph),
    ));
    assert_eq!(managed["selector"]["entity"], "node");
    assert_eq!(managed["selector"]["type"], "Document");
    assert_eq!(managed["selector"]["id"], "readme");
    assert_eq!(managed["selector"]["property"], "content");
    assert_eq!(managed["kind"], "managed");
    assert_eq!(managed["size"], 6);
    let etag = managed["etag"].as_str().unwrap();
    assert_eq!(etag.len(), 34, "ETag is a quoted 16-byte hex digest");
    assert!(etag.starts_with('"') && etag.ends_with('"'));
    assert!(managed.get("uri").is_none());
    assert!(managed["target"].get("branch").is_none());
    assert!(managed["target"].get("snapshot").is_none());
    let resolved_snapshot = managed["target"]["resolved_snapshot"].as_str().unwrap();
    assert!(
        resolved_snapshot.starts_with("manifest:main:v"),
        "current-branch stat must name its exact manifest witness: {resolved_snapshot}"
    );

    let human = output_success(
        cli()
            .arg("blob")
            .arg("stat")
            .args(["node", "Document", "readme", "content"])
            .arg("--target")
            .arg(&graph),
    );
    let human = stdout_string(&human);
    for fact in [
        "entity: node",
        "type: Document",
        "id: readme",
        "property: content",
        "kind: managed",
        "size: 6",
        "etag: \"",
        "resolved_snapshot: manifest:main:v",
    ] {
        assert!(human.contains(fact), "human stat omitted `{fact}`: {human}");
    }

    let commit_snapshot = resolved_snapshot_id(&graph, "main");
    let immutable = parse_stdout_json(&output_success(
        cli()
            .arg("blob")
            .arg("stat")
            .args(["node", "Document", "readme", "content"])
            .arg("--snapshot")
            .arg(&commit_snapshot)
            .arg("--json")
            .arg("--target")
            .arg(&graph),
    ));
    assert_eq!(immutable["target"]["snapshot"], commit_snapshot);
    assert_eq!(immutable["target"]["resolved_snapshot"], commit_snapshot);
    assert!(immutable["target"].get("branch").is_none());

    let requested_branch = parse_stdout_json(&output_success(
        cli()
            .arg("blob")
            .arg("stat")
            .args(["node", "Document", "readme", "content"])
            .arg("--branch")
            .arg("main")
            .arg("--json")
            .arg("--target")
            .arg(&graph),
    ));
    assert_eq!(requested_branch["target"]["branch"], "main");
    assert!(requested_branch["target"].get("snapshot").is_none());
    assert!(
        requested_branch["target"]["resolved_snapshot"]
            .as_str()
            .unwrap()
            .starts_with("manifest:main:v")
    );

    let edge = parse_stdout_json(&output_success(
        cli()
            .arg("blob")
            .arg("stat")
            .args(["edge", "Attachment", "attachment-1", "payload"])
            .arg("--json")
            .arg("--target")
            .arg(&graph),
    ));
    assert_eq!(edge["kind"], "managed");
    assert_eq!(edge["size"], BLOB_EDGE_BYTES.len());

    let external_graph = temp.path().join("external.omni");
    let external_dir = temp.path().join("external-source");
    fs::create_dir_all(&external_dir).unwrap();
    let external_path = external_dir.join("payload.bin");
    fs::write(&external_path, b"must never be read").unwrap();
    let external_uri = format!("file://{}", external_path.display());
    let canonical_external_uri = format!(
        "file://{}",
        fs::canonicalize(&external_path).unwrap().display()
    );
    let external_base = format!("file://{}/", external_dir.display());
    init_external_blob_graph(
        &external_graph,
        &external_uri,
        &external_base,
        omnigraph::ExternalBlobExecutionScope::EmbeddedOnly,
    );
    fs::remove_file(&external_path).unwrap();

    let external = parse_stdout_json(&output_success(
        cli()
            .arg("blob")
            .arg("stat")
            .args(["node", "Document", "external", "content"])
            .arg("--json")
            .arg("--target")
            .arg(&external_graph),
    ));
    assert_eq!(external["kind"], "external");
    assert_eq!(external["uri"], canonical_external_uri);
    assert!(external.get("size").is_none());
    assert!(external.get("etag").is_none());

    let get = output_failure(
        cli()
            .arg("blob")
            .arg("get")
            .args(["node", "Document", "external", "content"])
            .arg("--target")
            .arg(&external_graph),
    );
    assert!(get.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&get.stderr);
    assert!(stderr.contains(&canonical_external_uri), "{stderr}");
    assert!(stderr.contains("blob stat"), "{stderr}");
}

#[test]
fn blob_stat_fails_loudly_for_null_missing_and_non_blob_cells() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_blob_graph(&graph);

    for (case, id, property) in [
        ("null Blob", "null", "content"),
        ("missing entity", "missing", "content"),
        ("non-Blob property", "readme", "note"),
    ] {
        let output = output_failure(
            cli()
                .arg("blob")
                .arg("stat")
                .args(["node", "Document", id, property])
                .arg("--json")
                .arg("--target")
                .arg(&graph),
        );
        // The failure is the failure envelope, never Blob metadata.
        let failure = parse_stdout_json(&output);
        assert!(failure["error"].is_string(), "{case}: {failure}");
        assert_eq!(
            failure["disposition"]["effects"], "none",
            "{case}: {failure}"
        );
        for metadata in ["kind", "size", "etag"] {
            assert!(failure.get(metadata).is_none(), "{case}: {failure}");
        }
    }
}

#[test]
fn blob_commands_reject_positional_and_retired_scope_addressing() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_blob_graph(&graph);

    let positional = output_failure(
        cli()
            .arg("blob")
            .arg("stat")
            .args(["node", "Document", "readme", "content"])
            .arg(&graph),
    );
    let stderr = String::from_utf8_lossy(&positional.stderr);
    assert!(
        stderr.contains("unexpected argument") && stderr.contains(graph.to_str().unwrap()),
        "Blob selectors must not grow a positional graph URI: {stderr}"
    );

    let cluster = output_failure(
        cli()
            .arg("--cluster")
            .arg(temp.path())
            .arg("--graph")
            .arg("knowledge")
            .arg("blob")
            .arg("stat")
            .args(["node", "Document", "readme", "content"]),
    );
    let stderr = String::from_utf8_lossy(&cluster.stderr);
    assert!(
        stderr.contains("unexpected argument '--cluster'"),
        "{stderr}"
    );

    let actor = output_failure(
        cli()
            .arg("--as")
            .arg("act-reader")
            .arg("blob")
            .arg("stat")
            .args(["node", "Document", "readme", "content"])
            .arg("--target")
            .arg(&graph),
    );
    let stderr = String::from_utf8_lossy(&actor.stderr);
    assert!(
        stderr.contains("blob stat does not accept --as"),
        "{stderr}"
    );
}

/// `blob put` stores a file's or stdin's raw bytes and `blob clear` nulls the
/// cell, each answering the exact receipt; `--as` attributes an embedded
/// write. A stale `--if-match` fails with the Blob precondition detail, and
/// a malformed one or input over 32 MiB is refused before the graph is
/// addressed, so an unreachable store is never touched.
#[test]
fn blob_put_and_clear_write_receipts_and_refuse_bad_input_before_scope() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_blob_graph(&graph);
    let blob = |verb: &str, selector: [&str; 4]| {
        let mut command = cli();
        command
            .arg("blob")
            .arg(verb)
            .args(selector)
            .arg("--target")
            .arg(&graph);
        command
    };
    let readme = ["node", "Document", "readme", "content"];
    let get = |selector: [&str; 4]| output_success(&mut blob("get", selector)).stdout;
    let stat_etag = |selector: [&str; 4]| {
        let output = output_success(blob("stat", selector).arg("--json"));
        parse_stdout_json(&output)["etag"]
            .as_str()
            .unwrap()
            .to_string()
    };

    let file = temp.path().join("payload.bin");
    fs::write(&file, b"from a file\0\xff").unwrap();
    let original = stat_etag(readme);
    let put = output_success(
        blob("put", readme)
            .arg("--file")
            .arg(&file)
            .arg("--if-match")
            .arg(&original)
            .arg("--as")
            .arg("act-writer")
            .arg("--json"),
    );
    let receipt = parse_stdout_json(&put);
    assert_eq!(
        receipt["selector"],
        json!({"entity": "node", "type": "Document", "id": "readme", "property": "content"})
    );
    assert_eq!(receipt["branch"], "main");
    assert_eq!(receipt["kind"], "managed");
    assert_eq!(receipt["size"], 13);
    assert_eq!(receipt["actor_id"], "act-writer");
    assert_eq!(receipt["commit"]["actor_id"], "act-writer");
    assert_eq!(receipt["etag"], stat_etag(readme).as_str());
    assert_eq!(get(readme), b"from a file\0\xff");

    let edge = ["edge", "Attachment", "attachment-1", "payload"];
    let stdin_bytes = b"from stdin\0\xff";
    let human = output_success(blob("put", edge).write_stdin(stdin_bytes.to_vec()));
    let human = stdout_string(&human);
    assert!(
        human.contains("kind: managed") && human.contains("size: 12"),
        "{human}"
    );
    assert_eq!(get(edge), stdin_bytes);

    let stale = output_failure(
        blob("put", readme)
            .arg("--file")
            .arg(&file)
            .arg("--if-match")
            .arg(&original)
            .arg("--json"),
    );
    // The engine refused the write before it published, as a server does.
    assert_eq!(stale.status.code(), Some(4), "an embedded mismatch exits 4");
    let refused = parse_stdout_json(&stale);
    assert_eq!(
        refused["blob_precondition_failure"]["current_etag"],
        stat_etag(readme).as_str()
    );
    assert!(refused.get("precondition_failure").is_none(), "{refused}");
    assert_eq!(refused["disposition"]["action"], "refresh");

    let cleared = parse_stdout_json(&output_success(
        blob("clear", readme)
            .arg("--if-match")
            .arg("*")
            .arg("--json"),
    ));
    assert_eq!(cleared["kind"], "null");
    assert!(
        cleared["commit"]["graph_commit_id"].is_string(),
        "{cleared}"
    );
    assert!(cleared.get("etag").is_none() && cleared.get("size").is_none());
    let again = parse_stdout_json(&output_success(blob("clear", readme).arg("--json")));
    assert!(
        again["commit"].is_null(),
        "a no-op clear publishes nothing: {again}"
    );
    output_failure(&mut blob("get", readme));

    // The process's `write_max_bytes` bounds the value a `--target` put writes.
    let lowered = output_failure(
        blob("put", edge)
            .env("OMNIGRAPH_WRITE_MAX_BYTES", "4093")
            .write_stdin(vec![7_u8; 4094])
            .arg("--json"),
    );
    assert_eq!(
        parse_stdout_json(&lowered)["resource_limit"],
        json!({"resource": "Blob write payload bytes", "limit": 4093, "actual": 4094})
    );
    assert_eq!(get(edge), stdin_bytes);

    // Refused before the graph is addressed: the store does not exist.
    let absent = temp.path().join("absent.omni");
    let unreachable = |verb: &str| {
        let mut command = cli();
        command
            .arg("blob")
            .arg(verb)
            .args(readme)
            .arg("--target")
            .arg(&absent);
        command
    };
    let malformed = output_failure(unreachable("clear").arg("--if-match").arg("unquoted"));
    assert!(
        String::from_utf8_lossy(&malformed.stderr).contains("If-Match"),
        "{malformed:?}"
    );
    let oversized = temp.path().join("oversized.bin");
    fs::File::create(&oversized)
        .unwrap()
        .set_len(32 * 1024 * 1024 + 1)
        .unwrap();
    let too_large = output_failure(
        unreachable("put")
            .arg("--file")
            .arg(&oversized)
            .arg("--json"),
    );
    let refused = parse_stdout_json(&too_large);
    assert_eq!(
        refused["resource_limit"],
        json!({
            "resource": "Blob write payload bytes",
            "limit": 32 * 1024 * 1024,
            "actual": 32 * 1024 * 1024 + 1,
        })
    );
    assert_eq!(refused["disposition"]["effects"], "none");
    assert!(!absent.exists(), "neither arm opened the store");

    // If-Match precedes reading the input; a missing input in turn precedes
    // scope discovery. Neither refusal can contact the selected server.
    for (validator, expected) in [("unquoted", "If-Match"), ("*", "cannot read --file")] {
        let server = crate::support::managed_http::IntentApiFixture::graph(vec![]);
        let output = output_failure(
            cli()
                .args([
                    "blob",
                    "put",
                    "node",
                    "Document",
                    "readme",
                    "content",
                    "--if-match",
                    validator,
                    "--file",
                ])
                .arg(temp.path().join("missing.bin"))
                .args(["--target"])
                .fixture_target(&server.origin)
                .args(["--graph", "knowledge", "--json"]),
        );
        let refused = parse_stdout_json(&output);
        assert!(
            refused["error"].as_str().unwrap().contains(expected),
            "{validator}: {refused}"
        );
        assert_eq!(
            refused["disposition"],
            json!({"effects":"none", "action":"refresh"})
        );
        assert!(server.requests().is_empty());
        server.assert_complete();
    }
}

#[test]
fn embed_seed_fills_missing_and_preserves_existing_vectors_by_default() {
    let temp = tempdir().unwrap();
    let seed = write_seed_fixture(temp.path());

    let output = output_success(
        cli()
            .env("OMNIGRAPH_EMBEDDINGS_MOCK", "1")
            .arg("embed")
            .arg("--seed")
            .arg(&seed)
            .arg("--json"),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(payload["mode"], "fill_missing");
    assert_eq!(payload["embedded_records"], 1);
    assert_eq!(payload["selected_records"], 2);
    for retired in ["rows", "selected_rows", "embedded_rows", "cleaned_rows"] {
        assert!(
            payload.get(retired).is_none(),
            "retired key {retired} leaked"
        );
    }

    let embedded = read_embedded_rows(temp.path().join("build/seed.embedded.jsonl"));
    assert_eq!(
        embedded[0]["data"]["embedding"].as_array().unwrap().len(),
        4
    );
    assert_eq!(
        embedded[1]["data"]["embedding"],
        serde_json::json!([0.1, 0.2])
    );

    let human = stdout_string(&output_success(
        cli()
            .env("OMNIGRAPH_EMBEDDINGS_MOCK", "1")
            .arg("embed")
            .arg("--seed")
            .arg(&seed),
    ));
    assert!(human.contains("embedded 1 records (selected 2, cleaned 0)"));
    assert!(!human.contains("embedded 1 rows"));

    let output = temp.path().join("build/seed.embedded.jsonl");
    let before = fs::read(&output).unwrap();
    let old = fs::read_to_string(&seed)
        .unwrap()
        .replace("sources:\n  raw_seed:", "seed:\n  data:");
    fs::write(&seed, old).unwrap();
    let refusal = output_failure(cli().args(["embed", "--clean", "--seed"]).arg(&seed));
    assert!(
        String::from_utf8_lossy(&refusal.stderr).contains("sources"),
        "{refusal:?}"
    );
    assert_eq!(fs::read(output).unwrap(), before);
}

#[test]
fn embed_clean_removes_selected_embeddings() {
    let temp = tempdir().unwrap();
    let seed = write_seed_fixture(temp.path());

    let output = output_success(
        cli()
            .arg("embed")
            .arg("--seed")
            .arg(&seed)
            .arg("--clean")
            .arg("--select")
            .arg("Decision:slug=dec-beta")
            .arg("--json"),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(payload["mode"], "clean");
    assert_eq!(payload["cleaned_records"], 1);

    let embedded = read_embedded_rows(temp.path().join("build/seed.embedded.jsonl"));
    assert!(embedded[0]["data"].get("embedding").is_none());
    assert!(embedded[1]["data"].get("embedding").is_none());
}

#[test]
fn embed_select_reembeds_only_matching_rows() {
    let temp = tempdir().unwrap();
    let seed = write_seed_fixture(temp.path());

    let output = output_success(
        cli()
            .env("OMNIGRAPH_EMBEDDINGS_MOCK", "1")
            .arg("embed")
            .arg("--seed")
            .arg(&seed)
            .arg("--select")
            .arg("Decision:slug=dec-beta")
            .arg("--json"),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(payload["mode"], "reembed_selected");
    assert_eq!(payload["embedded_records"], 1);
    assert_eq!(payload["selected_records"], 1);

    let embedded = read_embedded_rows(temp.path().join("build/seed.embedded.jsonl"));
    assert!(embedded[0]["data"].get("embedding").is_none());
    assert_ne!(
        embedded[1]["data"]["embedding"],
        serde_json::json!([0.1, 0.2])
    );
    assert_eq!(
        embedded[1]["data"]["embedding"].as_array().unwrap().len(),
        4
    );
}

#[test]
fn embed_seed_preserves_non_entity_rows() {
    let temp = tempdir().unwrap();
    let seed = write_seed_fixture_with_edge(temp.path());

    let output = output_success(
        cli()
            .env("OMNIGRAPH_EMBEDDINGS_MOCK", "1")
            .arg("embed")
            .arg("--seed")
            .arg(&seed)
            .arg("--json"),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(payload["records"], 3);
    assert_eq!(payload["embedded_records"], 1);

    let embedded = read_embedded_rows(temp.path().join("build/seed.embedded.jsonl"));
    assert_eq!(embedded.len(), 3);
    assert_eq!(embedded[2]["edge"], "Triggered");
    assert_eq!(embedded[2]["from"], "sig-alpha");
    assert_eq!(embedded[2]["to"], "dec-alpha");
}

/// A direct run keeps no resume position between invocations, so a bounded
/// run names the table it stopped before and the next one is started there
/// with `--start-at`: it visits that table first and wraps, and successive
/// bounded runs reach every table instead of starting at the first key each
/// time.
#[test]
fn optimize_start_at_resumes_a_bounded_direct_run() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);
    let optimize = |extra: &[&str]| {
        output_success(
            cli()
                .arg("optimize")
                .arg("--target")
                .arg(&graph)
                .args(["--max-gate-hold", "0s"])
                .args(extra),
        )
    };
    let visited = |payload: &Value| {
        payload["datasets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|dataset| dataset["type_key"].as_str().unwrap().to_string())
            .collect::<Vec<_>>()
    };

    // A zero hold runs the first table and defers the rest.
    let first = parse_stdout_json(&optimize(&["--json"]));
    let order = visited(&first);
    assert!(order.len() >= 3, "{first}");
    assert_ne!(first["datasets"][0]["outcome"], "deferred", "{first}");
    assert_eq!(first["datasets"][1]["outcome"], "deferred", "{first}");
    assert_eq!(first["resume_at"], order[1].as_str(), "{first}");

    // Copy the human report's arguments verbatim into the next invocation.
    let human = String::from_utf8(optimize(&[]).stdout).unwrap();
    let hint = human
        .lines()
        .find_map(|line| line.strip_prefix("resume with: "))
        .unwrap_or_else(|| panic!("missing resume hint in {human}"));
    let mut args = vec!["--json"];
    args.extend(hint.split_ascii_whitespace());
    let second = parse_stdout_json(&optimize(&args));
    let mut wrapped = order[1..].to_vec();
    wrapped.push(order[0].clone());
    assert_eq!(visited(&second), wrapped, "{second}");
    assert_ne!(second["datasets"][0]["outcome"], "deferred", "{second}");
    assert_eq!(second["resume_at"], order[2].as_str(), "{second}");

    // A start position belongs to a full-catalog run; the refusal comes
    // before the graph is opened.
    let refused = output_failure(cli().arg("optimize").arg("--target").arg(&graph).args([
        "--start-at",
        &order[1],
        "--datasets",
        &order[0],
    ]));
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("applies to a full-catalog run"),
        "{refused:?}"
    );
}

#[test]
fn optimize_json_succeeds_on_local_graph() {
    // Happy path for the resolve_local_uri swap (RFC-010 Slice 1): a positional
    // local path still resolves and runs embedded.
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    let schema = temp.path().join("schema.pg");
    fs::write(
        &schema,
        fs::read_to_string(fixture("test.pg"))
            .unwrap()
            .replace("age: I32?", "age: I32?\n    embedding: Vector(4)? @index")
            // The keys declare full text, which the rebuild below replaces.
            .replace("name: String @key", "name: String @key @index(fulltext)"),
    )
    .unwrap();
    output_success(cli().arg("init").arg("--schema").arg(&schema).arg(&graph));
    load_fixture(&graph);

    let output = output_success(
        cli()
            .arg("optimize")
            .arg("--json")
            .arg("--target")
            .arg(&graph),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(payload.get("tables").is_none());
    let person = payload["datasets"]
        .as_array()
        .unwrap()
        .iter()
        .find(|dataset| dataset["type_key"] == "node:Person")
        .unwrap();
    let pending = person["pending_indexes"].as_array().unwrap();
    assert!(pending.iter().any(|index| index["property"] == "embedding"));
    assert!(pending.iter().all(|index| index.get("column").is_none()));

    let human = stdout_string(&output_success(
        cli().arg("optimize").arg("--target").arg(&graph),
    ));
    assert!(human.contains(" datasets"), "{human}");
    assert!(human.contains("node type 'Person'"), "{human}");
    assert!(
        human.contains("index pending on property 'embedding': property has no non-null vectors"),
        "{human}"
    );
    assert!(!human.contains("node:Person"), "{human}");

    // Explicit full-text maintenance uses the same storage resolver and
    // attributes one selected branch's publication, leaving row data intact.
    output_success(
        cli()
            .args(["branch", "create", "search-upgrade", "--target"])
            .arg(&graph),
    );
    let rows_before = output_success(cli().arg("export").arg("--target").arg(&graph)).stdout;
    let rebuilt = parse_stdout_json(&output_success(
        cli()
            .args(["index", "rebuild", "--kind", "full-text", "--target"])
            .arg(&graph)
            .args(["--as", "act-cli-rebuild", "--json"]),
    ));
    assert_eq!(rebuilt["branch"], "main");
    assert_eq!(
        rebuilt["warnings"],
        serde_json::json!([
            "Full-text indexes were rebuilt with each property's analyzer profile (english_v1 where none is declared); any previous custom tokenizer settings were replaced.",
            "Binaries before this release refuse full-text reads on this graph from now on; that binary's own `omnigraph index rebuild --kind full-text` restores them."
        ])
    );
    assert_eq!(
        rebuilt["rebuilt_indexes"],
        serde_json::json!([
            {"type_key": "node:Company", "property": "name"},
            {"type_key": "node:Person", "property": "name"},
        ])
    );
    let commit_id = rebuilt["graph_commit_id"].as_str().unwrap();
    let commit = parse_stdout_json(&output_success(
        cli()
            .args(["commit", "show", commit_id, "--target"])
            .arg(&graph)
            .arg("--json"),
    ));
    assert_eq!(commit["actor_id"], "act-cli-rebuild");
    // Commit history represents the native main branch as null.
    assert_eq!(commit["graph_branch"], Value::Null);
    let main_after = resolved_snapshot_id(&graph, "main");
    assert_eq!(main_after, commit_id);
    let feature_before = resolved_snapshot_id(&graph, "search-upgrade");
    let human_output = output_success(
        cli()
            .args(["index", "rebuild", "--kind", "full-text", "--target"])
            .arg(&graph)
            .args(["--branch", "search-upgrade"]),
    );
    let human = stdout_string(&human_output);
    let stderr = String::from_utf8(human_output.stderr).unwrap();
    assert!(
        stderr.contains("warning: Full-text indexes were rebuilt with each property's analyzer profile (english_v1 where none is declared); any previous custom tokenizer settings were replaced."),
        "{stderr}"
    );
    assert!(
        stderr.contains("warning: Binaries before this release refuse full-text reads on this graph from now on; that binary's own `omnigraph index rebuild --kind full-text` restores them."),
        "{stderr}"
    );
    assert!(
        human.contains("branch search-upgrade, 2 indexes rebuilt"),
        "{human}"
    );
    assert!(
        human.contains("node type 'Person', property 'name'"),
        "{human}"
    );
    assert!(human.contains("graph commit:"), "{human}");
    assert!(
        human.contains("node type 'Company', property 'name'"),
        "{human}"
    );
    assert!(!human.contains("node:Person"), "{human}");
    assert_eq!(resolved_snapshot_id(&graph, "main"), main_after);
    assert_ne!(
        resolved_snapshot_id(&graph, "search-upgrade"),
        feature_before
    );
    assert_eq!(
        output_success(cli().arg("export").arg("--target").arg(&graph)).stdout,
        rows_before
    );
}

/// The physical `Scan` access the explain document records for `query` on
/// `branch`: `index_probe` names the indexes Lance's own scanner would probe.
fn scan_access(graph: &std::path::Path, query: &std::path::Path, branch: &str) -> (String, Value) {
    let explain = parse_stdout_json(&output_success(
        cli()
            .arg("query")
            .arg("--query")
            .arg(query)
            .args(["--branch", branch, "--format", "json", "--target"])
            .arg(graph),
    ));
    let scan = explain["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["tree"] == "physical" && row["node"] == "Scan")
        .expect("the explain document has a physical scan");
    let detail: Value = serde_json::from_str(scan["detail"].as_str().unwrap()).unwrap();
    (
        detail["access"].as_str().unwrap().to_string(),
        detail["index"].clone(),
    )
}

/// The claim and the maintenance publication must run in the same CLI
/// process. A fresh reader can inspect the epoch without adopting it.
#[test]
fn direct_writer_claim_ends_with_its_command_issue_1528() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);
    let index = parse_stdout_json(&output_success(
        cli()
            .args(["index", "build", "--claim", "--json", "--target"])
            .arg(&graph),
    ));
    assert_eq!(index["branch"], "main");

    let observe = || {
        let listing = parse_stdout_json(&output_success(
            cli()
                .args(["branch", "list", "--detailed", "--json", "--target"])
                .arg(&graph),
        ));
        listing["details"]
            .as_array()
            .unwrap()
            .iter()
            .find(|branch| branch["name"] == "main")
            .unwrap()
            .clone()
    };
    let first = observe();
    assert_eq!(first["writer_epoch"], 1);
    assert_eq!(first["held"], false);

    let stale = output_failure(
        cli()
            .args(["branch", "create", "peer", "--json", "--target"])
            .arg(&graph),
    );
    assert_eq!(parse_stdout_json(&stale)["code"], "writer_fenced");
    output_success(
        cli()
            .args(["branch", "create", "peer", "--claim", "--target"])
            .arg(&graph),
    );
    let claimed = observe();
    assert_eq!(claimed["writer_epoch"], 2);
    for proposal in [
        ["branch", "merge", "peer", "--as-commit"].as_slice(),
        ["mutate", "-e", "branch merge peer as commit"].as_slice(),
    ] {
        let rejected = output_failure(
            cli()
                .args(proposal)
                .args(["--claim", "--target"])
                .arg(&graph),
        );
        let message = String::from_utf8_lossy(&rejected.stderr);
        assert!(
            message.contains("--claim requires a command that publishes"),
            "{message}"
        );
        assert_eq!(observe(), claimed, "an unpublished proposal claimed main");
    }

    let epoch_of = |name: &str| {
        let listing = parse_stdout_json(&output_success(
            cli()
                .args(["branch", "list", "--detailed", "--json", "--target"])
                .arg(&graph),
        ));
        listing["details"]
            .as_array()
            .unwrap()
            .iter()
            .find(|branch| branch["name"] == name)
            .map(|branch| branch["writer_epoch"].as_u64().unwrap())
    };
    // A load that forks its destination publishes the branch row on `main`,
    // so its claim is of `main`. The branch it creates starts at epoch 0.
    let load_fork = |claim: &[&str]| {
        let mut command = cli();
        command
            .args([
                "load", "--mode", "replace", "--branch", "forked", "--from", "main",
            ])
            .args(claim)
            .arg("--json")
            .arg("--data")
            .arg(fixture("test.jsonl"))
            .arg("--target")
            .arg(&graph);
        command
    };
    let fenced = output_failure(&mut load_fork(&[]));
    assert_eq!(parse_stdout_json(&fenced)["code"], "writer_fenced");
    assert_eq!(epoch_of("forked"), None);
    output_success(&mut load_fork(&["--claim"]));
    assert_eq!((epoch_of("main"), epoch_of("forked")), (Some(3), Some(0)));

    // A merge that deletes its source publishes the retired row on `main`
    // after its commit on the target, so its claim is of both.
    let merged = parse_stdout_json(&output_success(
        cli()
            .args(["branch", "merge", "forked", "--into", "peer"])
            .args(["--delete-branch", "--claim", "--json", "--target"])
            .arg(&graph),
    ));
    assert_eq!(merged["branch_deleted"], true, "{merged}");
    assert_eq!(
        (epoch_of("main"), epoch_of("peer"), epoch_of("forked")),
        (Some(4), Some(1), None)
    );

    // Merging main into a named target still reports the source deletion
    // failure separately. Only the target has a publication to claim.
    let merged = parse_stdout_json(&output_success(
        cli()
            .args(["branch", "merge", "main", "--into", "peer"])
            .args(["--delete-branch", "--claim", "--json", "--target"])
            .arg(&graph),
    ));
    assert_eq!(merged["branch_deleted"], false, "{merged}");
    assert_eq!(
        merged["branch_delete_error_details"]["error"],
        "cannot delete branch 'main'"
    );
    assert_eq!((epoch_of("main"), epoch_of("peer")), (Some(4), Some(2)));
}

/// `index build` builds the declared indexes a branch lacks (a type whose
/// first rows land on the branch) and refreshes each BTREE and NGRAM whose
/// coverage lags the branch's new rows, in one publication on that branch
/// only. Full-text
/// coverage is reported pending with the rebuild that refreshes it, and a
/// second run publishes nothing.
#[test]
fn index_build_builds_missing_and_lagging_indexes_on_a_branch_issue_840() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    let schema = temp.path().join("schema.pg");
    // `Tag` carries each String declaration: a `@key` alone builds a BTREE, a
    // plain `@index` an NGRAM and a BTREE, and `@index(fulltext)` its full
    // text beside them. `Person.name` declares full text, whose coverage the
    // feature row leaves lagging.
    fs::write(
        &schema,
        format!(
            "{}\nnode Tag {{\n    slug: String @key\n    rank: I64 @index\n    label: String? @index\n    body: String? @index(fulltext)\n}}\n",
            fs::read_to_string(fixture("test.pg"))
                .unwrap()
                .replace("name: String @key", "name: String @key @index(fulltext)")
        ),
    )
    .unwrap();
    output_success(cli().arg("init").arg("--schema").arg(&schema).arg(&graph));
    load_fixture(&graph);
    let on_main = parse_stdout_json(&output_success(
        cli()
            .args(["index", "build", "--json", "--target"])
            .arg(&graph),
    ));
    assert_eq!(on_main["branch"], "main");
    assert!(on_main["graph_commit_id"].is_string(), "{on_main}");
    assert!(
        on_main["indexes"]
            .as_array()
            .unwrap()
            .iter()
            .all(|index| index["action"] == "built" && index["type_key"] != "node:Tag"),
        "an empty table has nothing to index: {on_main}"
    );

    output_success(
        cli()
            .args(["branch", "create", "feature", "--target"])
            .arg(&graph),
    );
    let rows = temp.path().join("feature.jsonl");
    fs::write(
        &rows,
        concat!(
            "{\"type\":\"Tag\",\"data\":{\"slug\":\"graphs\",\"rank\":1,\"label\":\"g\",\"body\":\"graph text\"}}\n",
            "{\"type\":\"Tag\",\"data\":{\"slug\":\"search\",\"rank\":2,\"label\":\"s\",\"body\":\"search text\"}}\n",
            "{\"type\":\"Person\",\"data\":{\"name\":\"Eve\",\"age\":41}}\n",
        ),
    )
    .unwrap();
    output_success(
        cli()
            .args(["load", "--mode", "replace", "--branch", "feature", "--data"])
            .arg(&rows)
            .arg("--target")
            .arg(&graph),
    );
    let by_rank = temp.path().join("by_rank.gq");
    fs::write(
        &by_rank,
        "explain query by_rank() {\n  match { $t: Tag, $t.rank > 1 }\n  return { $t.slug }\n}\n",
    )
    .unwrap();
    assert_eq!(scan_access(&graph, &by_rank, "feature").0, "sequential");
    let main_before = resolved_snapshot_id(&graph, "main");
    let feature_before = resolved_snapshot_id(&graph, "feature");

    let built = parse_stdout_json(&output_success(
        cli()
            .args([
                "index", "build", "--branch", "feature", "--json", "--target",
            ])
            .arg(&graph)
            .args(["--as", "act-cli-index"]),
    ));
    assert_eq!(built["branch"], "feature");
    assert_eq!(
        built["indexes"],
        serde_json::json!([
            {"type_key": "node:Person", "property": "@id", "kind": "btree", "action": "refreshed"},
            {"type_key": "node:Person", "property": "name", "kind": "btree", "action": "refreshed"},
            {"type_key": "node:Person", "property": "name", "kind": "ngram", "action": "refreshed"},
            {"type_key": "node:Tag", "property": "@id", "kind": "btree", "action": "built"},
            {"type_key": "node:Tag", "property": "body", "kind": "btree", "action": "built"},
            {"type_key": "node:Tag", "property": "body", "kind": "ngram", "action": "built"},
            {"type_key": "node:Tag", "property": "body", "kind": "full_text", "action": "built"},
            {"type_key": "node:Tag", "property": "label", "kind": "btree", "action": "built"},
            {"type_key": "node:Tag", "property": "label", "kind": "ngram", "action": "built"},
            {"type_key": "node:Tag", "property": "rank", "kind": "btree", "action": "built"},
            {"type_key": "node:Tag", "property": "slug", "kind": "btree", "action": "built"},
        ])
    );
    // `Person.name`'s full-text index lags the branch's rows, but no read
    // uses it, so it is not pending and the one-way full-text rebuild is not
    // recommended.
    assert_eq!(built["pending_indexes"], serde_json::json!([]), "{built}");
    assert!(
        !built.to_string().contains("rebuild --kind full-text"),
        "{built}"
    );
    let commit_id = built["graph_commit_id"].as_str().unwrap();
    let commit = parse_stdout_json(&output_success(
        cli()
            .args(["commit", "show", commit_id, "--target"])
            .arg(&graph)
            .arg("--json"),
    ));
    assert_eq!(commit["actor_id"], "act-cli-index");
    assert_eq!(commit["graph_branch"], "feature");
    assert_eq!(resolved_snapshot_id(&graph, "feature"), commit_id);
    assert_ne!(commit_id, feature_before);
    assert_eq!(resolved_snapshot_id(&graph, "main"), main_before);
    let (access, index) = scan_access(&graph, &by_rank, "feature");
    assert_eq!(access, "index_probe");
    assert_eq!(index, serde_json::json!(["rank_idx"]));

    let again = output_success(
        cli()
            .args(["index", "build", "--branch", "feature", "--target"])
            .arg(&graph),
    );
    let human = stdout_string(&again);
    assert!(
        human.contains("branch feature, 0 indexes built or refreshed"),
        "{human}"
    );
    assert!(!human.contains("index pending"), "{human}");
    assert!(
        human.contains("no-op; no graph commit published"),
        "{human}"
    );
    assert_eq!(resolved_snapshot_id(&graph, "feature"), commit_id);
}

#[test]
fn maintenance_refuses_server_targets_before_network() {
    // `optimize` runs served maintenance on a server target; the rest are
    // direct-storage commands.
    let server = crate::support::managed_http::IntentApiFixture::graph(Vec::new());
    for command in [
        &["index", "build"][..],
        &["index", "rebuild", "--kind", "full-text"],
        &["cleanup"],
    ] {
        let output = output_failure(
            cli()
                .args(command)
                .args(["--target"])
                .fixture_target(&server.origin),
        );
        assert!(
            String::from_utf8_lossy(&output.stderr)
                .contains("not available for this target kind and scope"),
            "{output:?}"
        );
        assert!(output.stdout.is_empty());
        assert!(server.requests().is_empty());
    }
    server.assert_complete();
}

/// `--timeout` bounds every wait, the submission included: a server that
/// answers the submission only after the deadline does not hold the CLI,
/// which names the operation and exits as in doubt.
#[test]
fn optimize_timeout_bounds_a_stalled_submission() {
    use std::io::BufRead;
    let server = crate::support::managed_http::IntentApiFixture::graph_with_response_delay(
        vec![crate::support::managed_http::IntentReply::json(
            202,
            serde_json::json!({"lookup": "found", "operation": {"state": "accepted"}}),
        )],
        std::time::Duration::from_secs(8),
    );
    let mut child = crate::support::cli_process()
        .args(["optimize", "--timeout", "1", "--target"])
        .fixture_target(&server.origin)
        .args(["--graph", "knowledge"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    // Timed from the submission, so the process's own start-up (slow on a
    // freshly linked binary) does not count against the deadline.
    let mut submitted = None;
    let mut stderr = String::new();
    for line in std::io::BufReader::new(child.stderr.take().unwrap()).lines() {
        let line = line.unwrap();
        if line.starts_with("operation id:") {
            submitted = Some(std::time::Instant::now());
        }
        stderr.push_str(&line);
        stderr.push('\n');
    }
    let status = child.wait().unwrap();
    let waited = submitted.expect("the CLI names the operation").elapsed();
    assert_eq!(status.code(), Some(2), "{stderr}");
    assert!(
        waited < std::time::Duration::from_secs(5),
        "the deadline bounds the submission: {waited:?}"
    );
    assert!(stderr.contains("stopped waiting"), "{stderr}");
}

#[test]
fn retired_address_flags_refuse_before_resolving_a_target() {
    for flag in ["--store", "--server", "--cluster", "--profile", "--uri"] {
        let output =
            output_failure(cli().args(["query", flag, "./graph.omni", "-e", "branch list"]));
        let stderr = String::from_utf8_lossy(&output.stderr);
        let (exit, diagnostic) = if flag == "--profile" {
            (1, "query does not accept --profile")
        } else {
            (64, "unexpected argument")
        };
        assert_eq!(output.status.code(), Some(exit), "{output:?}");
        assert!(output.stdout.is_empty(), "{output:?}");
        assert!(
            stderr.contains(diagnostic) && stderr.contains(flag),
            "{stderr}"
        );
    }
}

#[test]
fn graph_flag_on_a_registered_graph_target_errors() {
    let home = target_home();
    let output = output_failure(cli().env("OMNIGRAPH_HOME", home.path()).args([
        "query",
        "--target",
        "localdev",
        "--graph",
        "knowledge",
        "-e",
        "branch list",
    ]));
    assert!(String::from_utf8_lossy(&output.stderr).contains("already identifies its graph"));
}

#[test]
fn query_by_name_against_a_store_needs_a_server() {
    // By-name registry invocation requires a served target. A direct graph
    // takes source through `-e` or `--query` instead.
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    let output = output_failure(
        cli()
            .arg("query")
            .arg("find_people")
            .arg("--target")
            .arg(&graph),
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("target_incompatible")
            && stderr.contains("stored query invocation requires a server or managed target"),
        "expected a served-only by-name error; got: {stderr}"
    );
}

#[test]
fn maintenance_positional_address_is_removed() {
    for command in [
        &["optimize"][..],
        &["index", "build"],
        &["index", "rebuild", "--kind", "full-text"],
    ] {
        let output = output_failure(cli().args(command).arg("https://graph.example.invalid"));
        assert!(String::from_utf8_lossy(&output.stderr).contains("unexpected argument"));
    }
}

/// `--kind` is required, so a later kind cannot change what a bare
/// `index rebuild` means.
#[test]
fn index_rebuild_requires_a_kind_issue_840() {
    let output = output_failure(cli().args(["index", "rebuild", "--target", "./graph.omni"]));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("--kind"), "{stderr}");
    assert!(output.stdout.is_empty());
}

#[test]
fn index_rebuild_json_noops_without_full_text_properties_issue_840() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    let schema = temp.path().join("scalar.pg");
    // The ordinary Person fixture has FTS even without @index because its
    // String @key participates in index intent. A numeric key does not.
    write_file(&schema, "node Metric { key: I64 @key }");
    output_success(cli().arg("init").arg("--schema").arg(&schema).arg(&graph));
    let version_before = manifest_dataset_version(&graph);
    let rebuilt = parse_stdout_json(&output_success(
        cli()
            .args(["index", "rebuild", "--kind", "full-text", "--target"])
            .arg(&graph)
            .arg("--json"),
    ));
    assert_eq!(rebuilt["branch"], "main");
    assert_eq!(rebuilt["graph_commit_id"], Value::Null);
    assert_eq!(rebuilt["rebuilt_indexes"], serde_json::json!([]));
    assert_eq!(rebuilt["warnings"], serde_json::json!([]));
    for actor in [&[][..], &["--as", "act-writer"]] {
        let retired = output_failure(
            cli()
                .arg("rebuild-full-text-indexes")
                .arg("--target")
                .arg(&graph)
                .args(actor),
        );
        assert_eq!(retired.status.code(), Some(64));
        assert!(retired.stdout.is_empty());
        assert!(String::from_utf8_lossy(&retired.stderr).contains("unrecognized subcommand"));
    }
    let human_output = output_success(
        cli()
            .args(["index", "rebuild", "--kind", "full-text", "--target"])
            .arg(&graph),
    );
    let human = stdout_string(&human_output);
    let stderr = String::from_utf8(human_output.stderr).unwrap();
    assert!(!stderr.contains("custom tokenizer settings"), "{stderr}");
    assert!(
        human.contains("no-op; no graph commit published"),
        "{human}"
    );
    assert_eq!(manifest_dataset_version(&graph), version_before);
}

/// A linear commit a foreign Lance writer put above a table's last linear
/// version is listed by a confirmed `cleanup` (under `foreign_versions` in
/// JSON, by name in the human report), never deleted and never adopted; the
/// removed `repair` command is refused as a usage error.
#[test]
fn cleanup_lists_a_foreign_commit_without_deleting_or_adopting_it() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);
    let (_, foreign_head) = forge_person_foreign_commit(&graph);
    let people = || {
        parse_stdout_json(&output_success(
            cli()
                .arg("query")
                .arg("--target")
                .arg(&graph)
                .arg("--query")
                .arg(fixture("test.gq"))
                .arg("total_people")
                .arg("--json"),
        ))["rows"]
            .clone()
    };
    let rows_before = people();

    for _ in 0..2 {
        let cleaned = parse_stdout_json(&output_success(
            cli()
                .args(["cleanup", "--keep", "1", "--confirm", "--json", "--target"])
                .arg(&graph),
        ));
        let person = cleaned["datasets"]
            .as_array()
            .unwrap()
            .iter()
            .find(|dataset| dataset["type_key"] == "node:Person")
            .unwrap();
        assert_eq!(person["error"], Value::Null, "{person}");
        assert_eq!(
            person["foreign_versions"],
            serde_json::json!([foreign_head]),
            "every run lists the foreign commit and none deletes it: {person}"
        );
    }
    let human = stdout_string(&output_success(
        cli()
            .args(["cleanup", "--keep", "1", "--confirm", "--target"])
            .arg(&graph),
    ));
    assert!(
        human.contains(&format!(
            "node type 'Person': foreign Lance versions {foreign_head} kept, never read or adopted"
        )),
        "the human report names the foreign commit: {human}"
    );
    assert_eq!(
        people(),
        rows_before,
        "reads resolve the pin, never the foreign commit"
    );

    let refused = output_failure(cli().arg("repair").arg("--target").arg(&graph));
    assert_eq!(refused.status.code(), Some(64), "{refused:?}");
    assert!(refused.stdout.is_empty());
}

#[test]
fn lint_json_with_schema_reports_warnings() {
    let temp = tempdir().unwrap();
    let schema_path = temp.path().join("schema.pg");
    let query_path = temp.path().join("queries.gq");
    // Offline lint reads cwd-relative source files without loading operator
    // configuration, an ambient profile, or managed folder context.
    let home = temp.path().join("operator");
    fs::create_dir(&home).unwrap();
    write_file(&home.join("config.yaml"), "not: [valid yaml");
    fs::create_dir(temp.path().join(".omnigraph")).unwrap();
    write_file(&temp.path().join(".omnigraph/context"), "invalid");
    write_file(
        &schema_path,
        r#"
node Policy {
    slug: String @key
    name: String?
    effectiveTo: DateTime?
}
"#,
    );
    write_query_file(
        &query_path,
        r#"
query update_policy($slug: String, $name: String) {
    match { $x: Policy, $x.slug = $slug }
    update $x set { name: $name }
}

query list_policies() {
    match { $p: Policy }
    return { $p.name, $p.effectiveTo }
}
"#,
    );

    let output = output_success(
        cli()
            .current_dir(temp.path())
            .env("OMNIGRAPH_HOME", &home)
            .env("OMNIGRAPH_PROFILE", "missing-profile")
            .arg("lint")
            .arg("--query")
            .arg("queries.gq")
            .arg("--schema")
            .arg("schema.pg")
            .arg("--json"),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();

    assert_eq!(payload["status"], "ok");
    assert_eq!(payload["schema_source"]["kind"], "file");
    assert_eq!(payload["queries_processed"], 2);
    assert_eq!(payload["warnings"], 1);
    assert_eq!(
        payload["results"][0]["operation"],
        serde_json::json!({
            "result": [],
            "reads": [{ "kind": "node", "type_name": "Policy" }],
            "writes": [{ "kind": "node", "type_name": "Policy" }]
        })
    );
    assert_eq!(
        payload["results"][1]["operation"],
        serde_json::json!({
            "result": [
                {
                    "name": "p.name",
                    "kind": "string",
                    "nullable": true
                },
                {
                    "name": "p.effectiveTo",
                    "kind": "datetime",
                    "nullable": true
                }
            ],
            "reads": [{ "kind": "node", "type_name": "Policy" }],
            "writes": []
        })
    );
    assert_eq!(payload["findings"][0]["code"], "L201");
    assert_eq!(
        payload["findings"][0]["message"],
        "Policy.effectiveTo exists in schema but no update query sets it"
    );
}

#[test]
fn lint_json_omits_operation_after_compile_failure() {
    let temp = tempdir().unwrap();
    let schema_path = temp.path().join("schema.pg");
    let query_path = temp.path().join("queries.gq");
    write_file(
        &schema_path,
        r#"
node Person {
    slug: String @key
}
"#,
    );
    write_query_file(
        &query_path,
        r#"
query broken($slug: String) {
    match { $x: Person, $x.slug = $slug }
    update $x set { missing: "nope" }
}
"#,
    );

    let output = output_failure(
        cli()
            .arg("lint")
            .arg("--query")
            .arg(&query_path)
            .arg("--schema")
            .arg(&schema_path)
            .arg("--json"),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();

    assert_eq!(payload["status"], "error");
    assert_eq!(payload["results"][0]["status"], "error");
    assert!(payload["results"][0].get("operation").is_none());
}

#[test]
fn removed_cli_spellings_refuse_and_canonical_commands_remain_available() {
    for args in [
        vec!["read"],
        vec!["change"],
        vec!["ingest"],
        vec!["check"],
        vec![
            "query",
            "lint",
            "--query",
            "missing.gq",
            "--schema",
            "missing.pg",
        ],
        vec![
            "query",
            "check",
            "--query",
            "missing.gq",
            "--schema",
            "missing.pg",
        ],
        vec!["export", "--jsonl"],
    ] {
        let output = output_failure(cli().args(&args));
        assert_eq!(output.status.code(), Some(64), "{args:?}: {output:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("unrecognized subcommand") || stderr.contains("unexpected argument"),
            "{args:?}: {stderr}"
        );
        assert!(output.stdout.is_empty(), "{args:?}: {output:?}");
    }
    for command in ["query", "mutate", "load", "lint", "export"] {
        output_success(cli().args([command, "--help"]));
    }
}

#[test]
fn lint_can_use_local_graph_via_inline_target() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    let query_path = temp.path().join("queries.gq");
    init_graph(&graph);
    write_query_file(
        &query_path,
        r#"
query list_people() {
    match { $p: Person }
    return { $p.name }
}
"#,
    );

    let output = output_success(
        cli()
            .arg("lint")
            .arg("--query")
            .arg(&query_path)
            .arg("--json")
            .arg("--target")
            .arg(&graph),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();

    assert_eq!(payload["status"], "ok");
    assert_eq!(payload["schema_source"]["kind"], "graph");
    assert_eq!(
        payload["schema_source"]["uri"].as_str(),
        Some(fs::canonicalize(&graph).unwrap().to_string_lossy().as_ref())
    );
}

#[test]
fn lint_can_resolve_graph_from_registered_target() {
    // The named target selects the graph independently of the query file.
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    let home = tempdir().unwrap();
    fs::write(
        home.path().join("config.yaml"),
        format!(
            "version: 1\ntargets:\n  lint-graph:\n    kind: direct\n    scope: graph\n    uri: {}\n",
            serde_json::to_string(url::Url::from_file_path(&graph).unwrap().as_str()).unwrap()
        ),
    )
    .unwrap();
    let query_path = temp.path().join("queries.gq");
    write_query_file(
        &query_path,
        r#"
query list_people() {
    match { $p: Person }
    return { $p.name }
}
"#,
    );

    let output = output_success(
        cli()
            .env("OMNIGRAPH_HOME", home.path())
            .arg("lint")
            .arg("--query")
            .arg(&query_path)
            .arg("--target")
            .arg("lint-graph")
            .arg("--json"),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();

    assert_eq!(payload["status"], "ok");
    assert_eq!(payload["schema_source"]["kind"], "graph");
    assert_eq!(
        payload["schema_source"]["uri"].as_str(),
        Some(fs::canonicalize(&graph).unwrap().to_string_lossy().as_ref())
    );
}

#[test]
fn lint_rejects_http_targets_without_schema() {
    let server = crate::support::managed_http::IntentApiFixture::new(vec![]);
    let temp = tempdir().unwrap();
    let query_path = temp.path().join("queries.gq");
    write_query_file(
        &query_path,
        r#"
query list_people() {
    match { $p: Person }
    return { $p.name }
}
"#,
    );

    let output = output_failure(
        cli()
            .arg("lint")
            .arg("--query")
            .arg(&query_path)
            .arg("--target")
            .fixture_target(&server.origin),
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(2));
    assert!(
        stderr.contains("target_incompatible")
            && stderr.contains("lint is not available for this target kind and scope"),
        "direct remote-target message not found; got: {stderr}"
    );
    assert!(server.requests().is_empty());
    server.assert_complete();
}

#[test]
fn lint_requires_schema_or_resolvable_graph_target() {
    let temp = tempdir().unwrap();
    let query_path = temp.path().join("queries.gq");
    write_query_file(
        &query_path,
        r#"
query list_people() {
    match { $p: Person }
    return { $p.name }
}
"#,
    );

    let output = output_failure(cli().arg("lint").arg("--query").arg(&query_path));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("target_required")
            && stderr.contains("select --target NAME|ADDRESS or configure defaults.target"),
        "expected a schema-or-graph-target requirement; got: {stderr}"
    );

    // Query bytes are captured before the offline schema is read. If the
    // schema were read first, this would instead fail for its missing path.
    fs::write(&query_path, b"\xff").unwrap();
    let output = output_failure(
        cli()
            .args(["lint", "--query"])
            .arg(&query_path)
            .arg("--schema")
            .arg(temp.path().join("missing.pg"))
            .arg("--json"),
    );
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("UTF-8"),
        "query read must come first: {stderr}"
    );
}

#[test]
fn lint_human_output_reports_warnings() {
    let temp = tempdir().unwrap();
    let schema_path = temp.path().join("schema.pg");
    let query_path = temp.path().join("queries.gq");
    write_file(
        &schema_path,
        r#"
node Policy {
    slug: String @key
    name: String?
    effectiveTo: DateTime?
}
"#,
    );
    write_query_file(
        &query_path,
        r#"
query update_policy($slug: String, $name: String) {
    match { $x: Policy, $x.slug = $slug }
    update $x set { name: $name }
}
"#,
    );

    let output = output_success(
        cli()
            .arg("lint")
            .arg("--query")
            .arg(&query_path)
            .arg("--schema")
            .arg(&schema_path),
    );
    let stdout = stdout_string(&output);

    assert!(stdout.contains("OK    query `update_policy` (mutation)"));
    assert!(
        stdout.contains("WARN  Policy.effectiveTo exists in schema but no update query sets it")
    );
    assert!(stdout.contains(
        "INFO  Lint complete: 1 queries processed (0 error(s), 1 warning(s), 0 info item(s))"
    ));
}

#[test]
fn lint_human_output_reports_strict_validation_errors() {
    let temp = tempdir().unwrap();
    let schema_path = temp.path().join("schema.pg");
    let query_path = temp.path().join("queries.gq");
    write_file(
        &schema_path,
        r#"
node Policy {
    slug: String @key
    name: String?
}
"#,
    );
    write_query_file(
        &query_path,
        r#"
query bad_update($slug: String) {
    match { $x: Policy, $x.slug = $slug }
    update $x set { priority_level: "high" }
}
"#,
    );

    let output = output_failure(
        cli()
            .arg("lint")
            .arg("--query")
            .arg(&query_path)
            .arg("--schema")
            .arg(&schema_path),
    );
    let stdout = stdout_string(&output);

    assert!(stdout.contains("ERROR query `bad_update`:"));
    assert!(stdout.contains("Policy"));
    assert!(stdout.contains(
        "INFO  Lint complete: 1 queries processed (1 error(s), 0 warning(s), 0 info item(s))"
    ));

    // A file declaring one name twice is refused whole, with the code.
    write_query_file(
        &query_path,
        "query twice() { match { $x: Policy } return { $x.slug } }\n\
         query twice() { match { $x: Policy } return { $x.name } }\n",
    );
    let output = output_failure(
        cli()
            .arg("lint")
            .arg("--query")
            .arg(&query_path)
            .arg("--schema")
            .arg(&schema_path),
    );
    let stdout = stdout_string(&output);
    assert!(
        stdout.contains("ERROR line 2, column 7: type error: T83: `twice` is declared twice"),
        "{stdout}"
    );
}

/// Lint reports edits against the source it read. Both successful lint and
/// a refusal leave the file intact. No flag enables a writer.
#[test]
fn lint_reports_suggestions_without_changing_the_source() {
    let temp = tempdir().unwrap();
    let schema = temp.path().join("schema.pg");
    write_file(&schema, "node Person { name: String @key }\n");
    let path = temp.path().join("queries.gq");
    let lint = || {
        let mut cmd = cli();
        cmd.args(["lint", "--json", "--query"])
            .arg(&path)
            .arg("--schema")
            .arg(&schema);
        cmd
    };
    let valid = "query q() { match { $p: Person } return { $p.name } order { $p.name asc } }\n";
    let invalid = "query q() { match { $p: Person  $p.name != \"\" } return { $p.name } }\n";
    let paging = "query q() { match { $p: Person } return { $p.name } offset 1 }\n";
    for (source, code, status, applicability) in [
        (valid, "L208", "ok", "machine_applicable"),
        (invalid, "Q016", "error", "machine_applicable"),
        (paging, "Q015", "error", "needs_review"),
    ] {
        write_query_file(&path, source);
        let output = if status == "ok" {
            output_success(&mut lint())
        } else {
            output_failure(&mut lint())
        };
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["status"], status, "{report}");
        assert!(report.get("fix").is_none(), "{report}");
        let finding = report["findings"]
            .as_array()
            .unwrap()
            .iter()
            .find(|f| f["code"] == code)
            .unwrap_or_else(|| panic!("{report}"));
        assert!(finding["fix"].is_string(), "{finding}");
        assert_eq!(finding["suggestion"]["applicability"], applicability);
        assert!(
            !finding["suggestion"]["edits"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), source);
    }
    write_query_file(&path, invalid);
    let directory = output_failure(
        cli()
            .args(["lint", "--query"])
            .arg(temp.path())
            .arg("--schema")
            .arg(&schema),
    );
    assert!(
        String::from_utf8_lossy(&directory.stderr).contains("is a directory"),
        "{directory:?}"
    );
    assert_eq!(fs::read_to_string(&path).unwrap(), invalid);

    for flag in ["--fix", "--review-fixes", "--dry-run", "--config"] {
        let result = output_failure(lint().arg(flag));
        assert_eq!(result.status.code(), Some(64), "{flag}: {result:?}");
        assert!(
            String::from_utf8_lossy(&result.stderr)
                .contains(&format!("unexpected argument '{flag}'")),
            "{flag}: {result:?}"
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), invalid);
    }
}

#[test]
fn load_json_outputs_summary_for_main_branch() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    let data = fixture("test.jsonl");
    // A positional URI remains an explicit ordinary target, even beside a
    // broken managed context. It must not consult the managed keychain.
    fs::create_dir(temp.path().join(".omnigraph")).unwrap();
    fs::write(temp.path().join(".omnigraph/context"), "invalid").unwrap();

    let output = output_success(
        cli()
            .current_dir(temp.path())
            .arg("load")
            .arg("--mode")
            .arg("overwrite")
            .arg("--data")
            .arg(&data)
            .arg("--json")
            .arg("--target")
            .arg(&graph),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();

    assert_eq!(payload["branch"], "main");
    assert_eq!(payload["mode"], "overwrite");
    for removed in [
        "nodes_loaded",
        "edges_loaded",
        "node_types_loaded",
        "edge_types_loaded",
    ] {
        assert!(
            payload.get(removed).is_none(),
            "removed key {removed} leaked"
        );
    }
    assert_eq!(payload["total_entities"], 11);
    assert_eq!(payload.get("embedding_generation"), Some(&Value::Null));
    assert_eq!(
        payload["nodes"],
        serde_json::json!([
            {"name": "Company", "entities_loaded": 2},
            {"name": "Person", "entities_loaded": 4}
        ])
    );
    assert_eq!(
        payload["edges"],
        serde_json::json!([
            {"name": "Knows", "entities_loaded": 3},
            {"name": "WorksAt", "entities_loaded": 2}
        ])
    );
    assert!(payload["commit"]["graph_commit_id"].is_string());
    assert!(payload["commit"]["graph_manifest_version"].is_number());
    // The load route's body, field for field: no address, the write's actor
    // (none is configured here) and a null base branch without `--from`.
    assert!(payload.get("uri").is_none(), "{payload}");
    assert_eq!(payload.get("base_branch"), Some(&Value::Null));
    assert_eq!(payload.get("actor_id"), Some(&Value::Null));
    assert_eq!(payload["actor_id"], payload["commit"]["actor_id"]);
    let body: omnigraph_api_types::LoadReportOutput =
        serde_json::from_value(payload.clone()).unwrap();
    assert_eq!(serde_json::to_value(&body).unwrap(), payload);

    let commits = parse_stdout_json(&output_success(
        cli()
            .arg("commit")
            .arg("list")
            .arg("--target")
            .arg(&graph)
            .arg("--json"),
    ));
    assert_eq!(
        payload["commit"], commits["commits"][0],
        "load must return the exact commit that became the branch head"
    );
}

#[test]
fn load_into_feature_branch_with_replace_mode_succeeds() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);

    output_success(
        cli()
            .arg("branch")
            .arg("create")
            .arg("--target")
            .arg(&graph)
            .arg("--from")
            .arg("main")
            .arg("feature"),
    );

    let feature_data = temp.path().join("feature.jsonl");
    write_jsonl(
        &feature_data,
        r#"{"type":"Person","data":{"name":"Alice","age":31}}"#,
    );

    let output = output_success(
        cli()
            .arg("load")
            .arg("--data")
            .arg(&feature_data)
            .arg("--branch")
            .arg("feature")
            .arg("--mode")
            .arg("replace")
            .arg("--target")
            .arg(&graph),
    );
    let stdout = stdout_string(&output);

    assert!(stdout.contains("branch feature"));
    assert!(stdout.contains("with replace"));
    assert!(stdout.contains("1 entities across 1 node types and 0 edge types"));
}

/// `--mode upsert` keeps the properties a record omits, `--mode replace`
/// writes the whole entity and `--mode insert` fails on an existing key with
/// nothing published; GQ 2's `append` and `merge` are refused at
/// argument parsing with the mode that now means what they meant.
#[test]
fn load_modes_are_the_write_statements_issue_1278() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);
    let age_of = |name: &str| -> Value {
        let payload = parse_stdout_json(&output_success(
            cli()
                .arg("query")
                .arg("--target")
                .arg(&graph)
                .arg("-e")
                .arg(format!(
                    "query q() {{ match {{ $p: Person, $p.name = \"{name}\" }} return {{ $p.age }} }}"
                ))
                .arg("--json"),
        ));
        payload["rows"][0]["p.age"].clone()
    };
    let rows = temp.path().join("partial.jsonl");
    write_jsonl(&rows, r#"{"type":"Person","data":{"name":"Alice"}}"#);
    let load = |mode: &str| {
        let mut command = cli();
        command
            .arg("load")
            .arg("--data")
            .arg(&rows)
            .arg("--mode")
            .arg(mode)
            .arg("--target")
            .arg(&graph);
        command
    };

    let upserted = output_success(&mut load("upsert"));
    assert!(stdout_string(&upserted).contains("with upsert"));
    assert_eq!(age_of("Alice"), 30, "upsert keeps the age the record omits");

    let refused = output_failure(&mut load("insert"));
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("upsert"),
        "an insert load of an existing key names `upsert`: {refused:?}"
    );
    assert_eq!(
        age_of("Alice"),
        30,
        "the refused insert load changed nothing"
    );

    output_success(&mut load("replace"));
    assert_eq!(
        age_of("Alice"),
        Value::Null,
        "replace writes the whole entity, the omitted age null"
    );

    for (old, new) in [("append", "insert"), ("merge", "replace")] {
        let refused = output_failure(&mut load(old));
        let stderr = String::from_utf8_lossy(&refused.stderr);
        assert!(
            stderr.contains(&format!("the load mode `{old}` was removed"))
                && stderr.contains(&format!("write `{new}`")),
            "{old}: {stderr}"
        );
        // Under `--json` the refusal is the coded error `load csv` and the
        // HTTP route give, naming the mode, never a usage text.
        let refused = output_failure(load(old).arg("--json"));
        assert_eq!(refused.status.code(), Some(1), "{old}: {refused:?}");
        let body: Value = serde_json::from_slice(&refused.stdout)
            .unwrap_or_else(|e| panic!("{old}: {e}: {refused:?}"));
        assert_eq!(body["code"], "bad_request", "{body}");
        assert_eq!(body["disposition"]["effects"], "none", "{body}");
        assert_eq!(body["diagnostic"]["code"], "Q004", "{body}");
        assert_eq!(body["diagnostic"]["fix"], format!("--mode {new}"), "{body}");
        assert!(
            body["error"]
                .as_str()
                .unwrap()
                .contains(&format!("write `{new}`")),
            "{body}"
        );
    }
}

#[test]
fn read_json_outputs_rows_for_named_query() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);
    let queries = fixture("test.gq");

    let output = output_success(
        cli()
            .arg("query")
            .arg("--target")
            .arg(&graph)
            .arg("--query")
            .arg(&queries)
            .arg("get_person")
            .arg("--params")
            .arg(r#"{"name":"Alice"}"#)
            .arg("--json"),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();

    assert_eq!(payload["query_name"], "get_person");
    assert_eq!(payload["target"]["branch"], "main");
    assert_eq!(payload["row_count"], 1);
    assert_eq!(payload["rows"][0]["p.name"], "Alice");
}

#[test]
fn read_toon_format_encodes_the_same_rows_as_json() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);
    let queries = fixture("test.gq");

    let output = output_success(
        cli()
            .arg("query")
            .arg("--target")
            .arg(&graph)
            .arg("--query")
            .arg(&queries)
            .arg("get_person")
            .arg("--params")
            .arg(r#"{"name":"Alice"}"#)
            .arg("--format")
            .arg("toon"),
    );
    let stdout = stdout_string(&output);

    assert!(stdout.starts_with("query_name: get_person\n"), "{stdout}");
    assert!(stdout.contains("row_count: 1\n"), "{stdout}");
    assert!(stdout.contains("columns[2]: p.name,p.age\n"), "{stdout}");
    assert!(
        stdout.contains("rows[1]{p.name,p.age}:\n  Alice,"),
        "{stdout}"
    );
    assert!(stdout.ends_with('\n'), "{stdout}");
}

#[test]
fn read_named_and_default_targets_match_the_inline_target() {
    // Inline, named and default selection must preserve the same graph read.
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);
    let queries = fixture("test.gq");

    let read_rows = |cmd: &mut Command| -> Value {
        let output = output_success(
            cmd.arg("--query")
                .arg(&queries)
                .arg("get_person")
                .arg("--params")
                .arg(r#"{"name":"Alice"}"#)
                .arg("--json"),
        );
        serde_json::from_slice(&output.stdout).unwrap()
    };

    // Baseline: --target names the graph.
    let baseline = read_rows(cli().arg("query").arg("--target").arg(&graph));
    assert_eq!(baseline["rows"][0]["p.name"], "Alice");

    // A named entry captures the same complete direct graph destination.
    let home = temp.path().join("op-home");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::write(
        home.join("config.yaml"),
        format!(
            "version: 1\ndefaults:\n  target: local\ntargets:\n  local:\n    kind: direct\n    scope: graph\n    uri: 'file://{}'\n",
            graph.to_string_lossy()
        ),
    )
    .unwrap();
    let via_named = read_rows(
        cli()
            .env("OMNIGRAPH_HOME", &home)
            .arg("query")
            .arg("--target")
            .arg("local"),
    );
    assert_eq!(via_named["rows"], baseline["rows"]);
    let via_default = read_rows(cli().env("OMNIGRAPH_HOME", &home).arg("query"));
    assert_eq!(via_default["rows"], baseline["rows"]);
}

// A graph made by the released writer exercises the complete on-disk layout.
// Only its current encoding is in scope. See tests/fixtures/catalog-v20.
#[test]
fn released_catalog_v20_preserves_branch_exports_and_shared_history() {
    let fixture =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/catalog-v20");
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    copy_dir(&fixture.join("root"), &graph);
    let read = |args: &[&str]| output_success(cli().args(args).arg("--target").arg(&graph));
    let base = "hb1.01MA30THEB8WNQCBA2SEC4FWBX.1.01MA30THEB8WNQCBA2SEC4FWBX";
    for (branch, tip) in [
        (
            "main",
            "hb1.01MA30THEB8WNQCBA2SEC4FWBX.2.01MA30THHTX1GZS46TN631AJ6N",
        ),
        (
            "draft",
            "hb1.01MA30THGZDD0NXXQD23QQG1AP.2.01MA30THGZDD0NXXQD23QQG1AP",
        ),
    ] {
        let export = read(&["export", "--branch", branch]);
        assert_eq!(
            stdout_string(&export),
            fs::read_to_string(fixture.join(format!("{branch}.jsonl"))).unwrap()
        );
        let history = parse_stdout_json(&read(&["commit", "list", "--branch", branch, "--json"]));
        let commits = history["commits"].as_array().unwrap();
        assert_eq!(commits.len(), 3);
        assert_eq!(commits[0]["graph_commit_id"], tip);
        assert_eq!(commits[0]["parent_commit_id"], base);
        assert_eq!(commits[1]["graph_commit_id"], base);
    }
    let shared = parse_stdout_json(&read(&[
        "query",
        "--snapshot",
        base,
        "-e",
        "query notes() { match { $n: Note } return { $n.text } }",
        "--json",
    ]));
    assert_eq!(shared["graph_commit_id"], base);
    assert_eq!(shared["rows"], json!([{"n.text":"shared"}]));
    assert!(
        tree_bytes(&graph) == tree_bytes(&fixture.join("root")),
        "reads changed the graph"
    );
}

#[test]
fn export_jsonl_outputs_source_rows_for_selected_branch_and_type() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);

    output_success(
        cli()
            .arg("branch")
            .arg("create")
            .arg("--target")
            .arg(&graph)
            .arg("--from")
            .arg("main")
            .arg("feature"),
    );

    let feature_data = temp.path().join("feature-export.jsonl");
    write_jsonl(
        &feature_data,
        r#"{"type":"Person","data":{"name":"Eve","age":29}}"#,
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
            .arg(&graph),
    );

    let output = output_success(
        cli()
            .arg("export")
            .arg("--target")
            .arg(&graph)
            .arg("--branch")
            .arg("feature")
            .arg("--type")
            .arg("Person"),
    );
    let rows = stdout_string(&output)
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();

    assert_eq!(rows.len(), 5);
    assert!(rows.iter().all(|row| row["type"] == "Person"));
    assert!(rows.iter().all(|row| row.get("edge").is_none()));
    assert!(
        rows.iter()
            .any(|row| row["data"]["name"].as_str() == Some("Eve"))
    );
}

// RFC-011: `policy validate|test|explain` source the Cedar bundle from a
// converged cluster's applied policies (`--target <dir>` + `--graph <id>`),
// not omnigraph.yaml's policy.file.

#[test]
fn policy_validate_accepts_cluster_bundle() {
    let validate = |policy: &str| {
        let cluster = converged_loaded_cluster("knowledge", Some(policy));
        output_success(
            cli()
                .arg("policy")
                .arg("validate")
                .arg("--target")
                .arg(cluster.path())
                .arg("--graph")
                .arg("knowledge"),
        )
    };
    let output = validate(POLICY_YAML);
    let stdout = stdout_string(&output);
    assert!(stdout.contains("policy valid:"));
    assert!(stdout.contains("[2 actors]"));
    let warning = String::from_utf8_lossy(&output.stderr);
    assert!(
        warning.contains("admins-promote") && warning.contains("any source"),
        "{warning}"
    );
    let explicit = validate(&POLICY_YAML.replace(
        "target_branch_scope: protected",
        "branch_scope: any\n      target_branch_scope: protected",
    ));
    assert!(only_target_report(&explicit), "{explicit:?}");

    // A scoped change rule also permits transfers into protected branches
    // if those actions share the rule and omit the destination.
    let mixed = validate(&POLICY_YAML.replace("[change]", "[change, branch_create, branch_merge]"));
    let warning = String::from_utf8_lossy(&mixed.stderr);
    for action in ["branch_create", "branch_merge"] {
        assert!(
            warning.lines().any(|s| s.contains("team-write")
                && s.contains(action)
                && s.contains("any destination")),
            "{warning}"
        );
    }

    // The same actor can merge into main and read it, but can no longer
    // read the source. Validation still succeeds with the same stdout.
    let policy = POLICY_YAML.replace("branch_scope: any", "branch_scope: protected");
    let restricted = validate(&policy);
    assert_eq!(restricted.stdout, output.stdout);
    let warning = String::from_utf8_lossy(&restricted.stderr);
    assert!(
        warning.contains(r#"possible indirect read by "act-andrew" via branch_merge from unprotected to protected"#),
        "{warning}"
    );

    assert!(warning.contains(r#"Rule "admins-promote" grants branch_merge to group "admins"."#));
    assert!(warning.contains(r#"Rule "team-read" grants read to group "team"."#));
    assert!(!warning.contains("team-write"));

    let both = policy.replace("admins: [act-andrew]", "admins: [act-andrew, act-bruno]");
    let output = validate(&both);
    let warning = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        warning.matches("possible indirect read").count(),
        2,
        "{warning}"
    );
    assert!(warning.contains(r#"possible indirect read by "act-bruno" via branch_merge"#));

    // The same bundle applied only to the catalogue has no possible transfers.
    let catalogue = tempdir().unwrap();
    fs::write(catalogue.path().join("policy.yaml"), policy).unwrap();
    fs::write(
        catalogue.path().join("cluster.yaml"),
        "version: 1\npolicies:\n  catalogue:\n    file: ./policy.yaml\n    applies_to: [graph.og_catalog]\n",
    )
    .unwrap();
    apply_cluster_fixture(catalogue.path());
    let output = output_success(
        cli()
            .args(["policy", "validate", "--target"])
            .arg(catalogue.path()),
    );
    assert!(stdout_string(&output).contains("policy valid: bundle 'catalogue'"));
    assert!(only_target_report(&output), "{output:?}");

    let management = tempdir().unwrap();
    fs::write(
        management.path().join("policy.yaml"),
        r#"
version: 1
groups:
  submitters: [alice, bob]
  editors: [alice, chris]
rules:
  - id: ship
    allow: {actors: {group: submitters}, actions: [deploy]}
  - id: edit
    allow: {actors: {group: editors}, actions: [policy_manage]}
"#,
    )
    .unwrap();
    fs::write(management.path().join("cluster.yaml"),
        "version: 1\npolicies:\n  management:\n    file: ./policy.yaml\n    applies_to: [cluster]\n").unwrap();
    apply_cluster_fixture(management.path());
    let output = output_success(
        cli()
            .args(["policy", "validate", "--target"])
            .arg(management.path()),
    );
    let warning = String::from_utf8_lossy(&output.stderr);
    assert!(
        warning.contains(r#""alice" can edit graph policies"#),
        "{warning}"
    );
    assert!(warning.contains("submitters") && warning.contains("editors"));
    assert!(!warning.contains("bob") && !warning.contains("chris"));
}

#[test]
fn policy_test_runs_declarative_cases_against_cluster_bundle() {
    let cluster = converged_loaded_cluster("knowledge", Some(POLICY_YAML));
    let tests = cluster.path().join("policy.tests.yaml");
    fs::write(&tests, POLICY_TESTS_YAML).unwrap();

    let output = output_success(
        cli()
            .arg("policy")
            .arg("test")
            .arg("--target")
            .arg(cluster.path())
            .arg("--graph")
            .arg("knowledge")
            .arg("--tests")
            .arg(&tests),
    );
    let stdout = stdout_string(&output);

    assert!(stdout.contains("policy tests passed: 2 cases"));
}

#[test]
fn policy_explain_reports_decision_and_matched_rule() {
    let cluster = converged_loaded_cluster("knowledge", Some(POLICY_YAML));

    let allow = output_success(
        cli()
            .arg("policy")
            .arg("explain")
            .arg("--target")
            .arg(cluster.path())
            .arg("--graph")
            .arg("knowledge")
            .arg("--actor")
            .arg("act-andrew")
            .arg("--action")
            .arg("change")
            .arg("--branch")
            .arg("feature"),
    );
    let allow_stdout = stdout_string(&allow);
    assert!(allow_stdout.contains("decision: allow"));
    assert!(allow_stdout.contains("matched_rule: team-write"));

    let deny = output_success(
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
    let deny_stdout = stdout_string(&deny);
    assert!(deny_stdout.contains("decision: deny"));
    assert!(deny_stdout.contains("message: policy denied action 'change' on branch 'main'"));
}

/// The documented layout binds one bundle to the graph and one to the
/// `cluster` scope. The policy commands answer each action from the bundle
/// serving asks for it: graph actions from the graph's bundle, `graph_list`
/// and `config_manage` from the cluster bundle, each compiled as its kind.
#[test]
fn policy_commands_route_each_action_to_its_bound_bundle_issue_761() {
    let explain = |cluster: &std::path::Path, actor: &str, action: &str| {
        let output = output_success(
            cli()
                .arg("policy")
                .arg("explain")
                .arg("--target")
                .arg(cluster)
                .arg("--graph")
                .arg("knowledge")
                .arg("--actor")
                .arg(actor)
                .arg("--action")
                .arg(action),
        );
        stdout_string(&output)
    };

    // Both bundles, as docs/user/operations/policy.md binds them.
    let both = converged_policy_cluster("knowledge", Some(POLICY_YAML), Some(CLUSTER_POLICY_YAML));
    let validate = stdout_string(&output_success(
        cli()
            .arg("policy")
            .arg("validate")
            .arg("--target")
            .arg(both.path())
            .arg("--graph")
            .arg("knowledge"),
    ));
    assert!(
        validate.contains("policy valid: bundle 'graph-access' [2 actors]"),
        "{validate}"
    );
    assert!(
        validate.contains("policy valid: bundle 'server-access' [1 actors]"),
        "{validate}"
    );

    let read = explain(both.path(), "act-bruno", "read");
    assert!(read.contains("decision: allow"), "{read}");
    assert!(read.contains("matched_rule: team-read"), "{read}");
    let graph_list = explain(both.path(), "act-andrew", "graph-list");
    assert!(graph_list.contains("decision: allow"), "{graph_list}");
    assert!(
        graph_list.contains("matched_rule: owners-list-graphs"),
        "{graph_list}"
    );
    let config_manage = explain(both.path(), "act-andrew", "config-manage");
    assert!(config_manage.contains("decision: allow"), "{config_manage}");
    assert!(
        config_manage.contains("matched_rule: owners-manage-config"),
        "{config_manage}"
    );
    // The cluster bundle names no graph actor, and the graph bundle grants
    // no inventory: no answer falls back to the other scope.
    let bruno_list = explain(both.path(), "act-bruno", "graph-list");
    assert!(bruno_list.contains("decision: deny"), "{bruno_list}");

    // A test file mixing graph and cluster cases runs each against its bundle.
    let tests = both.path().join("policy.tests.yaml");
    fs::write(
        &tests,
        r#"
version: 1
cases:
  - id: bruno-reads
    actor: act-bruno
    action: read
    branch: main
    expect: allow
  - id: andrew-lists-graphs
    actor: act-andrew
    action: graph_list
    expect: allow
  - id: bruno-cannot-list-graphs
    actor: act-bruno
    action: graph_list
    expect: deny
"#,
    )
    .unwrap();
    let tested = stdout_string(&output_success(
        cli()
            .arg("policy")
            .arg("test")
            .arg("--target")
            .arg(both.path())
            .arg("--graph")
            .arg("knowledge")
            .arg("--tests")
            .arg(&tests),
    ));
    assert!(tested.contains("policy tests passed: 3 cases"), "{tested}");

    // Only the cluster bundle: it compiles as a cluster bundle.
    let cluster_only = converged_policy_cluster("knowledge", None, Some(CLUSTER_POLICY_YAML));
    for graph in [Some("knowledge"), None] {
        let mut command = cli();
        command
            .arg("policy")
            .arg("validate")
            .arg("--target")
            .arg(cluster_only.path());
        if let Some(graph) = graph {
            command.arg("--graph").arg(graph);
        }
        let validate = stdout_string(&output_success(&mut command));
        assert!(
            validate.contains("policy valid: bundle 'server-access' [1 actors]"),
            "{validate}"
        );
    }
    let only_list = explain(cluster_only.path(), "act-andrew", "graph-list");
    assert!(only_list.contains("decision: allow"), "{only_list}");
    // A graph action has no bundle to answer it; the cluster one is not used.
    let refused = output_failure(
        cli()
            .arg("policy")
            .arg("explain")
            .arg("--target")
            .arg(cluster_only.path())
            .arg("--graph")
            .arg("knowledge")
            .arg("--actor")
            .arg("act-andrew")
            .arg("--action")
            .arg("read"),
    );
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(
        stderr.contains("no policy bundle bound to graph `knowledge`"),
        "{stderr}"
    );

    // Only the graph bundle: an inventory action has no cluster bundle to
    // answer it, rather than a deny from the graph bundle.
    let graph_only = converged_policy_cluster("knowledge", Some(POLICY_YAML), None);
    let refused = output_failure(
        cli()
            .arg("policy")
            .arg("explain")
            .arg("--target")
            .arg(graph_only.path())
            .arg("--graph")
            .arg("knowledge")
            .arg("--actor")
            .arg("act-andrew")
            .arg("--action")
            .arg("graph-list"),
    );
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(
        stderr.contains("no policy bundle bound to the cluster scope"),
        "{stderr}"
    );
}

#[test]
fn read_resolves_uri_from_default_store_scope() {
    // RFC-011: a zero-flag read resolves its graph from `defaults.store` in the
    // operator config (the local-dev default scope) — no omnigraph.yaml.
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);
    let home = tempdir().unwrap();
    std::fs::write(
        home.path().join("config.yaml"),
        format!("version: 1\ndefaults:\n  target: local\ntargets:\n  local:\n    kind: direct\n    scope: graph\n    uri: file://{}\n", graph.to_string_lossy()),
    )
    .unwrap();

    let output = output_success(
        cli()
            .env("OMNIGRAPH_HOME", home.path())
            .arg("query")
            .arg("--query")
            .arg(fixture("test.gq"))
            .arg("get_person")
            .arg("--params")
            .arg(r#"{"name":"Alice"}"#)
            .arg("--json"),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(payload["row_count"], 1);
}

/// `--format arrow` writes the query's result as one Arrow IPC stream when
/// stdout is a pipe or a file, with each column's declared type and nulls
/// kept, and refuses a terminal before any work, writing nothing to it. A
/// statement has no result batches and refuses too. All of these used to
/// refuse alike.
#[test]
fn query_format_arrow_writes_a_query_s_batches_unless_stdout_is_a_terminal_issue_1428() {
    const PEOPLE: &str =
        "query people() { match { $p: Person } return { $p.name, $p.age } order { $p.name asc } }";
    let graph = SystemGraph::loaded();
    output_success(
        cli()
            .args(["mutate", "--target"])
            .arg(graph.path())
            .args(["-e", "query add() { replace Person { name: \"Eve\" } }"]),
    );
    let arrow_query = |source: &str| {
        let mut command = cli_process();
        command
            .args(["query", "--target"])
            .arg(graph.path())
            .args(["-e", source, "--format", "arrow"])
            .stdin(std::process::Stdio::null());
        command
    };

    // A pipe.
    let piped = arrow_query(PEOPLE).output().unwrap();
    assert!(
        piped.status.success(),
        "{}",
        String::from_utf8_lossy(&piped.stderr)
    );
    assert_people_stream(&piped.stdout);

    // A file.
    let path = graph.path().with_extension("arrow");
    let file = arrow_query(PEOPLE)
        .stdout(fs::File::create(&path).unwrap())
        .output()
        .unwrap();
    assert!(
        file.status.success(),
        "{}",
        String::from_utf8_lossy(&file.stderr)
    );
    assert_people_stream(&fs::read(&path).unwrap());

    // A terminal.
    #[cfg(unix)]
    {
        use std::io::Read;
        let (mut terminal, stdout) = open_terminal();
        let refused = arrow_query(PEOPLE).stdout(stdout).output().unwrap();
        let stderr = String::from_utf8_lossy(&refused.stderr);
        assert_eq!(refused.status.code(), Some(1), "{stderr}");
        assert!(
            stderr.contains(
                "`--format arrow` writes a binary Arrow IPC stream, and stdout is a terminal; \
                 redirect stdout to a file or a pipe, for example `> result.arrow`\n\
                 disposition: {\"effects\":\"none\",\"action\":\"fix\"}\n"
            ),
            "{stderr}"
        );
        // Every descriptor of the terminal's other end is closed now, so a
        // read returns what the command wrote to it, then ends.
        let mut written = Vec::new();
        let mut buffer = [0_u8; 4096];
        loop {
            match terminal.read(&mut buffer) {
                Ok(0) => break,
                Ok(count) => written.extend_from_slice(&buffer[..count]),
                Err(error)
                    if error.kind() == std::io::ErrorKind::WouldBlock
                        || error.raw_os_error() == Some(libc::EIO) =>
                {
                    break;
                }
                Err(error) => panic!("read the terminal: {error}"),
            }
        }
        assert!(written.is_empty(), "wrote to the terminal: {written:?}");
    }

    // A statement's answer is rendered JSON with no batches.
    let statement = arrow_query("branch list").output().unwrap();
    let stderr = String::from_utf8_lossy(&statement.stderr);
    assert_eq!(statement.status.code(), Some(1), "{stderr}");
    assert!(statement.stdout.is_empty());
    assert!(
        stderr.contains(
            "`--format arrow` writes a query's result batches, and `branch list` has none; \
             use `--format json` or `--format jsonl`\n\
             disposition: {\"effects\":\"none\",\"action\":\"fix\"}\n"
        ),
        "{stderr}"
    );
}

/// The `people` result read back from an Arrow IPC stream: complete, with
/// the declared column types and Eve's absent age a null.
fn assert_people_stream(stream: &[u8]) {
    use arrow_array::{Array, Int32Array, StringArray};
    use arrow_schema::DataType;

    assert!(
        stream.ends_with(&[0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0]),
        "the stream ends with its end-of-stream marker"
    );
    let reader =
        arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(stream), None).unwrap();
    let columns = reader
        .schema()
        .fields()
        .iter()
        .map(|field| {
            (
                field.name().clone(),
                field.data_type().clone(),
                field.is_nullable(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        columns,
        [
            ("p.name".to_owned(), DataType::Utf8, false),
            ("p.age".to_owned(), DataType::Int32, true),
        ]
    );
    let mut rows = Vec::new();
    for batch in reader {
        let batch = batch.unwrap();
        let names = batch.column(0).as_any().downcast_ref::<StringArray>();
        let ages = batch.column(1).as_any().downcast_ref::<Int32Array>();
        let (names, ages) = (names.unwrap(), ages.unwrap());
        for row in 0..batch.num_rows() {
            rows.push((
                names.value(row).to_owned(),
                ages.is_valid(row).then(|| ages.value(row)),
            ));
        }
    }
    assert_eq!(
        rows,
        [
            ("Alice".to_owned(), Some(30)),
            ("Bob".to_owned(), Some(25)),
            ("Charlie".to_owned(), Some(35)),
            ("Diana".to_owned(), Some(28)),
            ("Eve".to_owned(), None),
        ]
    );
}

/// A pseudo-terminal: its reading end, nonblocking, and the terminal a
/// child takes as stdout.
#[cfg(unix)]
fn open_terminal() -> (fs::File, fs::File) {
    use std::os::fd::{AsRawFd, FromRawFd};
    use std::os::unix::fs::OpenOptionsExt;

    // SAFETY: each call takes a descriptor this function owns, and
    // `ptsname`'s buffer is copied before any other call can reuse it.
    unsafe {
        let master = libc::posix_openpt(libc::O_RDWR | libc::O_NOCTTY);
        assert!(master >= 0, "{}", std::io::Error::last_os_error());
        let master = fs::File::from_raw_fd(master);
        let fd = master.as_raw_fd();
        assert_eq!(libc::grantpt(fd), 0, "{}", std::io::Error::last_os_error());
        assert_eq!(libc::unlockpt(fd), 0, "{}", std::io::Error::last_os_error());
        let flags = libc::fcntl(fd, libc::F_GETFL);
        assert_eq!(libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK), 0);
        let name = libc::ptsname(fd);
        assert!(!name.is_null(), "{}", std::io::Error::last_os_error());
        let name = std::ffi::CStr::from_ptr(name).to_str().unwrap().to_owned();
        let terminal = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NOCTTY)
            .open(name)
            .unwrap();
        (master, terminal)
    }
}

#[test]
fn read_csv_format_outputs_header_and_row_values() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);

    let output = output_success(
        cli()
            .arg("query")
            .arg("--target")
            .arg(&graph)
            .arg("--query")
            .arg(fixture("test.gq"))
            .arg("get_person")
            .arg("--params")
            .arg(r#"{"name":"Alice"}"#)
            .arg("--format")
            .arg("csv"),
    );
    let stdout = stdout_string(&output);

    assert!(stdout.lines().next().unwrap().contains("p.name"));
    assert!(stdout.contains("Alice"));
}

/// `query --format csv` output loads back through `load csv` with the same
/// values: a null stays null, the stored string "null" stays a string, and a
/// null in a number column loads. The writer (`csv_cell`) and the reader
/// (`utf8_without_empty`) spell null in two crates; this test keeps them in
/// agreement. An empty string reads back as null, because `load csv` has no
/// spelling for an empty string.
#[test]
fn csv_query_output_round_trips_through_load_csv() {
    let temp = tempdir().unwrap();
    let schema = temp.path().join("schema.pg");
    fs::write(
        &schema,
        "node X {\n    slug: String @key\n    s: String?\n    n: I32?\n}\n",
    )
    .unwrap();
    let source = temp.path().join("source.omni");
    let copy = temp.path().join("copy.omni");
    for graph in [&source, &copy] {
        output_success(cli().arg("init").arg("--schema").arg(&schema).arg(graph));
    }
    let rows = temp.path().join("rows.jsonl");
    fs::write(
        &rows,
        concat!(
            r#"{"type":"X","data":{"slug":"empty","s":"","n":1}}"#,
            "\n",
            r#"{"type":"X","data":{"slug":"nul","n":2}}"#,
            "\n",
            r#"{"type":"X","data":{"slug":"word","s":"null"}}"#,
            "\n",
        ),
    )
    .unwrap();
    output_success(
        cli()
            .arg("load")
            .arg("--data")
            .arg(&rows)
            .arg("--mode")
            .arg("replace")
            .arg("--target")
            .arg(&source),
    );

    let read = "query q() { match { $x: X } \
                return { $x.slug as $slug, $x.s as $s, $x.n as $n } order { $x.slug } }";
    let csv = stdout_string(&output_success(
        cli()
            .arg("query")
            .arg("--target")
            .arg(&source)
            .arg("-e")
            .arg(read)
            .arg("--format")
            .arg("csv"),
    ));
    let sources = temp.path().join("sources");
    fs::create_dir(&sources).unwrap();
    let csv_path = sources.join("x.csv");
    fs::write(&csv_path, &csv).unwrap();
    output_success(
        cli()
            .arg("mutate")
            .arg("--target")
            .arg(&copy)
            .arg("--yes")
            .arg("-e")
            .arg(format!(
                "load csv \"file://{}\" into node:X mode overwrite header",
                csv_path.display()
            )),
    );

    let loaded = parse_stdout_json(&output_success(
        cli()
            .arg("query")
            .arg("--target")
            .arg(&copy)
            .arg("-e")
            .arg(read)
            .arg("--json"),
    ));
    assert_eq!(
        loaded["rows"],
        json!([
            {"slug": "empty", "n": 1},
            {"slug": "nul", "n": 2},
            {"slug": "word", "s": "null"},
        ]),
        "csv written by query:\n{csv}"
    );
}

/// RFC-007 PR 1: the format cascade's operator hop — `defaults.output` in
/// ~/.omnigraph/config.yaml applies when nothing more specific is given,
/// and `--format` still wins over it.
#[test]
fn read_uses_operator_default_output_format() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);
    let operator_home = tempdir().unwrap();
    fs::write(
        operator_home.path().join("config.yaml"),
        "version: 1\ndefaults:\n  output: csv\n",
    )
    .unwrap();

    let read = |extra: &[&str]| {
        let mut command = cli();
        command
            .env("OMNIGRAPH_HOME", operator_home.path())
            .arg("query")
            .arg("--target")
            .arg(&graph)
            .arg("--query")
            .arg(fixture("test.gq"))
            .arg("get_person")
            .arg("--params")
            .arg(r#"{"name":"Alice"}"#);
        for arg in extra {
            command.arg(arg);
        }
        stdout_string(&output_success(&mut command))
    };

    let stdout = read(&[]);
    assert!(
        stdout.lines().next().unwrap().contains("p.name") && stdout.contains("Alice"),
        "operator defaults.output: csv applies with no --format: {stdout}"
    );
    let stdout = read(&["--format", "jsonl"]);
    assert!(
        stdout.starts_with('{'),
        "--format wins over the operator default: {stdout}"
    );
}

#[test]
fn read_jsonl_format_outputs_metadata_header_first() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);

    let output = output_success(
        cli()
            .arg("query")
            .arg("--target")
            .arg(&graph)
            .arg("--query")
            .arg(fixture("test.gq"))
            .arg("get_person")
            .arg("--params")
            .arg(r#"{"name":"Alice"}"#)
            .arg("--format")
            .arg("jsonl"),
    );
    let stdout = stdout_string(&output);
    let mut lines = stdout.lines();
    assert!(lines.next().unwrap().contains("\"kind\":\"metadata\""));
    assert!(lines.next().unwrap().contains("\"p.name\":\"Alice\""));
}

/// A ranked read reports its ranking in the `--json` envelope and in the
/// `jsonl` metadata record alike, without the query text it searched for.
#[test]
fn ranked_read_reports_its_ranking_in_json_and_jsonl() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    output_success(
        cli()
            .arg("init")
            .arg("--schema")
            .arg(fixture("search.pg"))
            .arg(&graph),
    );
    output_success(
        cli()
            .arg("load")
            .arg("--mode")
            .arg("overwrite")
            .arg("--data")
            .arg(fixture("search.jsonl"))
            .arg("--target")
            .arg(&graph),
    );
    let queries = temp.path().join("scored.gq");
    write_query_file(
        &queries,
        r#"
query scored($q: String) {
    match { let $pop = { match { $d: Doc } return { $d } }, from bm25($pop, $d.title, $q) as $score }
    return { $d.slug, $score as $relevance }
    order { $score desc }
    limit 2
}
"#,
    );
    let read = |format: &[&str]| {
        let mut command = cli();
        command
            .arg("query")
            .arg("--target")
            .arg(&graph)
            .arg("--query")
            .arg(&queries)
            .arg("scored")
            .arg("--params")
            .arg(r#"{"q":"learning"}"#)
            .args(format);
        stdout_string(&output_success(&mut command))
    };
    let ranking = serde_json::json!({
        "by": "bm25",
        "order": "descending",
        "exhaustive": true,
        "score_columns": ["relevance"]
    });

    let envelope: Value = serde_json::from_str(&read(&["--json"])).unwrap();
    assert_eq!(envelope["ranking"], ranking);

    let jsonl = read(&["--format", "jsonl"]);
    let metadata: Value = serde_json::from_str(jsonl.lines().next().unwrap()).unwrap();
    assert_eq!(metadata["kind"], "metadata");
    assert_eq!(metadata["ranking"], ranking);
    assert!(!jsonl.lines().next().unwrap().contains("learning"));
}

#[test]
fn change_json_outputs_affected_counts_and_persists() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);
    let mutation_file = temp.path().join("mutations.gq");
    write_query_file(
        &mutation_file,
        r#"
query insert_person($name: String, $age: I32) {
    replace Person { name: $name, age: $age }
}
"#,
    );

    let output = output_success(
        cli()
            .arg("mutate")
            .arg("--target")
            .arg(&graph)
            .arg("--query")
            .arg(&mutation_file)
            .arg("--params")
            .arg(r#"{"name":"Eve","age":29}"#)
            .arg("--json"),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(payload["branch"], "main");
    assert_eq!(payload["query_name"], "insert_person");
    assert_eq!(payload["affected_nodes"], 1);
    assert_eq!(payload["affected_edges"], 0);
    assert!(payload["commit"]["graph_commit_id"].is_string());
    assert!(payload["commit"]["graph_manifest_version"].is_number());

    let verify = output_success(
        cli()
            .arg("query")
            .arg("--target")
            .arg(&graph)
            .arg("--query")
            .arg(fixture("test.gq"))
            .arg("get_person")
            .arg("--params")
            .arg(r#"{"name":"Eve"}"#)
            .arg("--json"),
    );
    let verify_payload: Value = serde_json::from_slice(&verify.stdout).unwrap();
    assert_eq!(verify_payload["row_count"], 1);
    assert_eq!(verify_payload["rows"][0]["p.name"], "Eve");
    assert_eq!(
        verify_payload["graph_commit_id"], payload["commit"]["graph_commit_id"],
        "mutation receipt must identify the exact commit read back at branch head"
    );

    let no_op = parse_stdout_json(&output_success(
        cli()
            .arg("mutate")
            .arg("--target")
            .arg(&graph)
            .arg("-e")
            .arg("query no_match() { match { $x: Person, $x.name = \"Nobody\" }  update $x set { age: 99 } }")
            .arg("--json"),
    ));
    assert_eq!(no_op["affected_nodes"], 0);
    assert_eq!(no_op["affected_edges"], 0);
    assert_eq!(
        no_op["commit"],
        Value::Null,
        "an effect-free mutation must not claim a graph commit"
    );
}

/// The `explain` statement through the embedded `query` door: the plan as
/// one row per node (`tree`, `depth`, `node`, `detail`), and the `mutate`
/// door's refusal.
#[test]
fn explain_statement_answers_the_plan_as_rows() {
    const EXPLAIN_ADULTS: &str = "explain query adults() {\n    match { $p: Person, $p.age > 30 }\n    return { $p.name }\n}\n";

    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);

    let payload = parse_stdout_json(&output_success(
        cli()
            .arg("query")
            .arg("--target")
            .arg(&graph)
            .arg("-e")
            .arg(EXPLAIN_ADULTS)
            .arg("--json"),
    ));
    assert_eq!(payload["query_name"], "adults");
    assert_eq!(payload["columns"][0], "tree");
    assert_eq!(payload["columns"][1], "depth");
    assert_eq!(payload["columns"][2], "node");
    assert_eq!(payload["columns"][3], "detail");
    let rows = payload["rows"].as_array().unwrap();
    let root = rows
        .iter()
        .find(|row| row["tree"] == "logical" && row["depth"] == 0)
        .unwrap_or_else(|| panic!("no logical root row: {payload}"));
    assert!(root["node"].is_string(), "{root}");
    let detail: Value = serde_json::from_str(root["detail"].as_str().unwrap())
        .expect("detail holds the node's own fields as JSON");
    assert!(detail.is_object(), "{detail}");
    assert!(
        rows.iter().any(|row| row["tree"] == "physical"),
        "{payload}"
    );
    assert!(
        rows.iter().any(|row| row["tree"] == "plan"
            && row["node"] == "route"
            && row["detail"] == "engine"),
        "{payload}"
    );

    let refused = output_failure(
        cli()
            .arg("mutate")
            .arg("--target")
            .arg(&graph)
            .arg("-e")
            .arg(EXPLAIN_ADULTS)
            .arg("--json"),
    );
    let refusal: Value = serde_json::from_slice(&refused.stdout).unwrap();
    assert!(
        refusal["error"]
            .as_str()
            .unwrap()
            .contains("statement 'explain' is a read; use POST /query"),
        "{refusal}"
    );
}

/// `explain load csv "file://…"` through the embedded `query` door: the planner's document as
/// rows with the `FragmentWrite` root, the source probed under the base a direct load installs
/// and left unread; the `mutate` door's refusal.
#[test]
fn explain_load_statement_answers_the_plan_as_rows() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);
    let sources = temp.path().join("sources");
    fs::create_dir(&sources).unwrap();
    let csv_path = sources.join("people.csv");
    fs::write(&csv_path, "name,age\nzed,41\n").unwrap();
    let statement = format!(
        "explain load csv \"file://{}\" into node:Person mode overwrite header",
        csv_path.display()
    );

    let payload = parse_stdout_json(&output_success(
        cli()
            .arg("query")
            .arg("--target")
            .arg(&graph)
            .arg("-e")
            .arg(&statement)
            .arg("--json"),
    ));
    assert_eq!(payload["query_name"], "load csv", "{payload}");
    assert_eq!(
        payload["columns"],
        json!(["tree", "depth", "node", "detail"]),
        "{payload}"
    );
    let rows = payload["rows"].as_array().unwrap();
    assert!(
        rows.iter().any(|row| row["tree"] == "physical"
            && row["depth"] == 0
            && row["node"] == "FragmentWrite"),
        "{payload}"
    );
    assert!(
        rows.iter().any(|row| row["tree"] == "plan"
            && row["node"] == "route"
            && row["detail"] == "engine"),
        "{payload}"
    );

    let refused = output_failure(
        cli()
            .arg("mutate")
            .arg("--target")
            .arg(&graph)
            .arg("-e")
            .arg(&statement)
            .arg("--json"),
    );
    let refusal: Value = serde_json::from_slice(&refused.stdout).unwrap();
    assert!(
        refusal["error"]
            .as_str()
            .unwrap()
            .contains("statement 'explain' is a read; use POST /query"),
        "{refusal}"
    );
}

/// `load csv … mode overwrite` through the embedded `mutate` door answers its
/// `ChangeOutput` with `executed`, the plan's measurement in post-order; the
/// wire shape has no GQT expression (a served host refuses `expect plan` on a load).
#[test]
fn load_statement_answers_the_executed_plan_beside_the_change() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    let sources = temp.path().join("sources");
    fs::create_dir(&sources).unwrap();
    let csv_path = sources.join("people.csv");
    let csv = "name,age\nzed,41\nyul,39\n";
    fs::write(&csv_path, csv).unwrap();
    let statement = format!(
        "load csv \"file://{}\" into node:Person mode overwrite header",
        csv_path.display()
    );

    let payload = parse_stdout_json(&output_success(
        cli()
            .arg("mutate")
            .arg("--target")
            .arg(&graph)
            .arg("--yes")
            .arg("-e")
            .arg(&statement)
            .arg("--json"),
    ));
    assert_eq!(payload["query_name"], "load csv", "{payload}");
    assert_eq!(payload["affected_nodes"], 2, "{payload}");
    assert!(
        payload["commit"]["graph_commit_id"].is_string(),
        "{payload}"
    );
    let executed = &payload["executed"];
    assert_eq!(executed["partitions"], 1, "{payload}");
    assert_eq!(executed["rows"], 2, "{payload}");
    assert_eq!(executed["source_bytes"], csv.len(), "{payload}");
    let operators: Vec<(&str, &str, u64)> = executed["operators"]
        .as_array()
        .unwrap()
        .iter()
        .map(|operator| {
            (
                operator["node"].as_str().unwrap(),
                operator["operator"].as_str().unwrap(),
                operator["rows"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        operators,
        [
            ("CsvSource", "CsvSourceExec", 2),
            ("Validate", "ValidateExec", 2),
            ("FragmentWrite", "DataSinkExec", 2),
        ],
        "{payload}"
    );
    for operator in executed["operators"].as_array().unwrap() {
        assert!(operator["wall_ns"].as_u64().unwrap() > 0, "{payload}");
        assert!(operator["elapsed_compute_ns"].is_u64(), "{payload}");
    }
}

/// A `load csv` whose source lies inside the graph's storage root is refused
/// while the CLI installs the source's read permission, before the writable
/// open and before the load starts. Nothing ran, so the failure reports no
/// effects and asks for a fixed request, never a reconcile, and the graph does
/// not move. `explain load csv` refuses the same source.
#[test]
fn load_statement_refused_before_its_first_effect_reports_no_effects() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    let csv_path = graph.join("people.csv");
    fs::write(&csv_path, "name,age\nzed,41\n").unwrap();
    let statement = format!(
        "load csv \"file://{}\" into node:Person mode insert header",
        csv_path.display()
    );
    let version_before = manifest_dataset_version(&graph);

    let output = cli()
        .arg("mutate")
        .arg("--target")
        .arg(&graph)
        .arg("-e")
        .arg(&statement)
        .arg("--json")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let refused = parse_stdout_json(&output);
    let message = refused["error"].as_str().unwrap();
    assert!(
        message.contains("overlaps an Omnigraph storage root"),
        "{refused}"
    );
    assert!(!message.contains("OmniGraph"), "{refused}");
    assert_eq!(
        refused["disposition"],
        json!({"effects":"none","action":"fix"}),
        "{refused}"
    );

    let output = cli()
        .arg("query")
        .arg("--target")
        .arg(&graph)
        .arg("-e")
        .arg(format!("explain {statement}"))
        .arg("--json")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let refused = parse_stdout_json(&output);
    assert!(
        refused["error"]
            .as_str()
            .unwrap()
            .contains("overlaps an Omnigraph storage root"),
        "{refused}"
    );
    assert_eq!(manifest_dataset_version(&graph), version_before);
}

/// GitHub #365: the embedded transport must preserve the typed stale-head
/// details all the way through the CLI boundary. A writable open may complete
/// older work, so this cannot claim whole-command no effects or exit 4.
#[test]
fn mutate_if_commit_lost_cas_preserves_details_embedded_issue_365() {
    const FIND_PERSON: &str =
        "query find($name: String) { match { $p: Person, $p.name = $name } return { $p.age } }";
    const SET_AGE: &str = "query set_age($name: String, $age: I32) { match { $x: Person, $x.name = $name }  update $x set { age: $age } }";

    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);

    let read = output_success(
        cli()
            .arg("query")
            .arg("--target")
            .arg(&graph)
            .arg("-e")
            .arg(FIND_PERSON)
            .arg("--params")
            .arg(r#"{"name":"Alice"}"#)
            .arg("--json"),
    );
    let stale_head = parse_stdout_json(&read)["graph_commit_id"]
        .as_str()
        .expect("embedded read must expose graph_commit_id")
        .to_string();

    output_success(
        cli()
            .arg("mutate")
            .arg("--target")
            .arg(&graph)
            .arg("-e")
            .arg(SET_AGE)
            .arg("--params")
            .arg(r#"{"name":"Alice","age":31}"#)
            .arg("--json"),
    );

    let lost = cli()
        .arg("mutate")
        .arg("--target")
        .arg(&graph)
        .arg("-e")
        .arg(SET_AGE)
        .arg("--params")
        .arg(r#"{"name":"Alice","age":52}"#)
        .arg("--if-commit")
        .arg(&stale_head)
        .arg("--json")
        .output()
        .unwrap();
    assert_eq!(
        lost.status.code(),
        Some(4),
        "the engine refused before it published, as a server does; stderr: {}",
        String::from_utf8_lossy(&lost.stderr)
    );
    let body: Value = serde_json::from_slice(&lost.stdout)
        .expect("--json must emit structured precondition details on stdout");
    assert_eq!(
        body["precondition_failure"]["expected"],
        Value::String(stale_head)
    );
    assert_eq!(
        body["disposition"],
        serde_json::json!({"effects":"none","action":"refresh"})
    );

    let verify = output_success(
        cli()
            .arg("query")
            .arg("--target")
            .arg(&graph)
            .arg("-e")
            .arg(FIND_PERSON)
            .arg("--params")
            .arg(r#"{"name":"Alice"}"#)
            .arg("--json"),
    );
    assert_eq!(parse_stdout_json(&verify)["rows"][0]["p.age"], 31);
}

/// `mutate --from` creates a missing branch before the write, under the base's
/// head when `--if-commit` names one: a stale head exits 4 and creates
/// nothing, and a write that fails after its create exits 2.
#[test]
fn mutate_from_creates_a_missing_branch_embedded() {
    const FIND_PERSON: &str =
        "query find($name: String) { match { $p: Person { name: $name } } return { $p.age } }";
    const ADD: &str =
        "query add($name: String, $age: I32) { insert Person { name: $name, age: $age } }";

    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);
    let mutate = |name: &str, branch: &str, extra: &[&str]| {
        let mut command = cli();
        command
            .arg("mutate")
            .arg("--target")
            .arg(&graph)
            .arg("-e")
            .arg(ADD)
            .arg("--params")
            .arg(format!(r#"{{"name":"{name}","age":40}}"#))
            .args(["--branch", branch])
            .args(extra)
            .arg("--json");
        command
    };
    let read = output_success(
        cli()
            .arg("query")
            .arg("--target")
            .arg(&graph)
            .arg("-e")
            .arg(FIND_PERSON)
            .arg("--params")
            .arg(r#"{"name":"Alice"}"#)
            .arg("--json"),
    );
    let main_head = parse_stdout_json(&read)["graph_commit_id"]
        .as_str()
        .unwrap()
        .to_string();

    let missing = mutate("Zoe", "review", &[]).output().unwrap();
    assert_eq!(missing.status.code(), Some(1));
    assert_eq!(parse_stdout_json(&missing)["code"], "not_found");
    assert!(
        String::from_utf8_lossy(&missing.stderr).contains("pass --from <BASE>"),
        "{}",
        String::from_utf8_lossy(&missing.stderr)
    );
    let read_missing = cli()
        .arg("mutate")
        .arg("--target")
        .arg(&graph)
        .arg("-e")
        .arg(FIND_PERSON)
        .arg("--params")
        .arg(r#"{"name":"Alice"}"#)
        .args(["--branch", "review", "--json"])
        .output()
        .unwrap();
    assert!(!read_missing.status.success());
    assert!(
        !String::from_utf8_lossy(&read_missing.stderr).contains("pass --from"),
        "a read is not told to pass a base it would be refused with: {}",
        String::from_utf8_lossy(&read_missing.stderr)
    );

    let created = parse_stdout_json(&output_success(&mut mutate(
        "Zoe",
        "review",
        &["--from", "main", "--if-commit", &main_head],
    )));
    assert_eq!(created["branch"], "review");
    assert_eq!(created["branch_created"], true);
    assert_eq!(created["base_branch"], "main");

    output_success(&mut mutate("Yan", "main", &[]));
    let stale = mutate(
        "Xia",
        "late",
        &["--from", "main", "--if-commit", &main_head],
    )
    .output()
    .unwrap();
    assert_eq!(
        stale.status.code(),
        Some(4),
        "stderr: {}",
        String::from_utf8_lossy(&stale.stderr)
    );
    let body = parse_stdout_json(&stale);
    assert_eq!(body["precondition_failure"]["branch"], "main");
    assert_eq!(body["precondition_failure"]["expected"], main_head);
    assert_eq!(
        body["disposition"],
        serde_json::json!({"effects":"none","action":"refresh"})
    );

    let partial = mutate("Alice", "partial", &["--from", "main"])
        .output()
        .unwrap();
    assert_eq!(
        partial.status.code(),
        Some(2),
        "stderr: {}",
        String::from_utf8_lossy(&partial.stderr)
    );
    let body = parse_stdout_json(&partial);
    assert!(body["key_conflict"].is_object(), "{body}");
    assert_eq!(body["disposition"]["effects"], "partial");

    let listing = parse_stdout_json(&output_success(
        cli()
            .args(["branch", "list", "--json", "--target"])
            .arg(&graph),
    ));
    assert_eq!(
        listing["branches"],
        serde_json::json!(["main", "partial", "review"])
    );
}

/// Under `--claim`, a mutation that names a base claims `main` when it creates
/// its branch and its own branch otherwise. A refusal for its route, its own
/// base or a missing base precedes the claim. No base: `--from` is hinted.
#[test]
fn a_mutation_that_creates_its_branch_claims_main() {
    const ADD: &str =
        "query add($name: String, $age: I32) { insert Person { name: $name, age: $age } }";
    const FIND: &str =
        "query find($name: String) { match { $p: Person { name: $name } } return { $p.age } }";

    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);
    output_success(
        cli()
            .args(["index", "build", "--claim", "--json", "--target"])
            .arg(&graph),
    );
    let epoch_of = |name: &str| {
        let listing = parse_stdout_json(&output_success(
            cli()
                .args(["branch", "list", "--detailed", "--json", "--target"])
                .arg(&graph),
        ));
        listing["details"]
            .as_array()
            .unwrap()
            .iter()
            .find(|branch| branch["name"] == name)
            .map(|branch| branch["writer_epoch"].as_u64().unwrap())
    };
    let mutate_fork = |name: &str, claim: &[&str]| {
        let mut command = cli();
        command
            .args(["mutate", "-e", ADD, "--branch", "forked", "--from", "main"])
            .arg("--params")
            .arg(format!(r#"{{"name":"{name}","age":40}}"#))
            .args(claim)
            .arg("--json")
            .arg("--target")
            .arg(&graph);
        command
    };
    assert_eq!(epoch_of("main"), Some(1));

    let fenced = output_failure(&mut mutate_fork("Zoe", &[]));
    assert_eq!(parse_stdout_json(&fenced)["code"], "writer_fenced");
    assert_eq!(epoch_of("forked"), None);

    output_success(&mut mutate_fork("Zoe", &["--claim"]));
    assert_eq!((epoch_of("main"), epoch_of("forked")), (Some(2), Some(0)));

    output_success(&mut mutate_fork("Yan", &["--claim"]));
    assert_eq!((epoch_of("main"), epoch_of("forked")), (Some(2), Some(1)));

    for (query, params, branch, base, refusal) in [
        (
            ADD,
            r#"{"name":"Xia","age":40}"#,
            "other",
            "nowhere",
            "branch 'nowhere' not found",
        ),
        (
            ADD,
            r#"{"name":"Xia","age":40}"#,
            "solo",
            "solo",
            "cannot be its own base",
        ),
        (
            FIND,
            r#"{"name":"Alice"}"#,
            "reader",
            "main",
            "--claim requires a command that publishes",
        ),
    ] {
        let refused = output_failure(
            cli()
                .args(["mutate", "-e", query, "--params", params])
                .args(["--branch", branch, "--from", base, "--claim", "--json"])
                .arg("--target")
                .arg(&graph),
        );
        let said = format!(
            "{}{}",
            String::from_utf8_lossy(&refused.stdout),
            String::from_utf8_lossy(&refused.stderr)
        );
        assert!(said.contains(refusal), "{branch} from {base}: {said}");
        assert_eq!(
            (epoch_of("main"), epoch_of(branch)),
            (Some(2), None),
            "{branch} from {base} is refused before a claim on `main` and creates nothing"
        );
    }

    let unclaimed = output_failure(
        cli()
            .args(["mutate", "-e", ADD, "--params"])
            .arg(r#"{"name":"Wim","age":40}"#)
            .args(["--branch", "absent", "--claim", "--json"])
            .arg("--target")
            .arg(&graph),
    );
    assert!(
        String::from_utf8_lossy(&unclaimed.stderr).contains("pass --from <BASE>"),
        "a missing branch under --claim is told of --from: {}",
        String::from_utf8_lossy(&unclaimed.stderr)
    );
    assert_eq!((epoch_of("main"), epoch_of("absent")), (Some(2), None));
}

/// An older server cannot establish the current HTTP contract. Discovery must
/// stop even a conditional mutation before its data request is dispatched.
#[test]
fn remote_if_commit_fails_closed_against_an_older_server() {
    const SET_AGE: &str = "query set_age($name: String, $age: I32) { match { $x: Person, $x.name = $name }  update $x set { age: $age } }";

    use crate::support::managed_http::{IntentApiFixture, IntentReply};
    for (status, headers) in [
        (404, vec![]),
        (
            200,
            vec![(
                omnigraph_api_types::HTTP_API_CONTRACT_HEADER.into(),
                "0.12".into(),
            )],
        ),
    ] {
        let server = IntentApiFixture::new(vec![IntentReply {
            status,
            headers,
            body: br#"{"error":"untrusted body"}"#.to_vec(),
        }]);

        let output = cli()
            .arg("mutate")
            .arg("--target")
            .fixture_target(&server.origin)
            .arg("--graph")
            .arg("legacy")
            .arg("-e")
            .arg(SET_AGE)
            .arg("--params")
            .arg(r#"{"name":"Alice","age":52}"#)
            .arg("--if-commit")
            .arg("01HOLDHEAD")
            .arg("--json")
            .output()
            .unwrap();
        assert!(!output.status.success(), "an old server must fail closed");
        let error = parse_stdout_json(&output);
        assert_eq!(error["code"], "api_contract_mismatch");
        assert_eq!(error["http_status"], status);
        assert_eq!(error["request_dispatched"], false);
        assert_eq!(
            error["disposition"],
            serde_json::json!({
                "effects":"none", "action":"fix"
            })
        );
        let requests = server.requests();
        assert_eq!(
            requests.len(),
            1,
            "the CLI must not send any data request to an older server"
        );
        assert_eq!(requests[0].method, "HEAD");
        assert_eq!(requests[0].path, "/healthz");
        server.assert_complete();
    }
}

/// A served request carries a server's token only when the URL the transport
/// sends it to, with its `.` and `..` segments resolved, lies under that
/// server's `url`. Matching the address as written let a path-prefixed
/// server's token reach a sibling prefix, and a socket's token reach another
/// socket. A `--graph` that is not one plain path segment is refused before
/// any request.
#[test]
fn served_credential_follows_the_sent_url_issue_1022() {
    let ca = tls_gateway::ca_path().display();
    use crate::support::managed_http::{IntentApiFixture, IntentReply};

    let rows = || {
        IntentReply::json(
            200,
            json!({
                "query_name":"q", "target":{"branch":"main"}, "row_count":0,
                "columns":["value"], "rows":[], "graph_commit_id":"head"
            }),
        )
    };
    // A path-prefixed root's discovery is `/<prefix>/healthz`, which the
    // fixture answers from its script.
    let discovery = || IntentReply::json(200, json!({}));
    let home = tempdir().unwrap();
    let query = |token: (&str, &str), server: &str, graph: &str| {
        let mut command = cli();
        command
            .env("OMNIGRAPH_HOME", home.path())
            .env(token.0, token.1)
            .args(["query", "q", "--target", server, "--graph", graph, "--json"]);
        command
    };
    let authorization = |fixture: &IntentApiFixture| {
        let requests = fixture.workflow_requests();
        let data = requests.last().expect("a data request");
        (
            data.path.clone(),
            data.headers.get("authorization").cloned(),
        )
    };

    // A server declared under a path prefix.
    let fixture = IntentApiFixture::graph(vec![discovery(), rows()]);
    fs::write(
        home.path().join("config.yaml"),
        format!(
            "version: 1\ntargets:\n  tenant-a:\n    kind: server\n    transport:\n      tls:\n        ca: {{mode: replace, file: '{ca}'}}\n    endpoint: '{}/tenant-a'\n    auth:\n      provider: token\n      source:\n        env: OMNIGRAPH_TOKEN_TENANT_A\n",
            fixture.origin
        ),
    )
    .unwrap();
    let tenant_a = ("OMNIGRAPH_TOKEN_TENANT_A", "tenant-a-token");
    output_success(&mut query(tenant_a, "tenant-a", "knowledge"));
    assert_eq!(
        authorization(&fixture),
        (
            "/tenant-a/graphs/knowledge/queries/q".to_string(),
            Some("Bearer tenant-a-token".to_string())
        )
    );
    // Inline addresses, including escaped siblings, cannot select credentials.
    let escaped = format!("{}/tenant-a/../tenant-b", fixture.origin);
    let before = fixture.requests().len();
    output_failure(&mut query(tenant_a, &escaped, "knowledge"));
    assert_eq!(fixture.requests().len(), before);
    fixture.assert_complete();

    // A `--graph` that is not one plain path segment is refused before any
    // request, whatever the URL parser would make of it.
    let fixture = IntentApiFixture::graph(vec![]);
    fs::write(
        home.path().join("config.yaml"),
        format!(
            "version: 1\ntargets:\n  tenant-a:\n    kind: server\n    transport:\n      tls:\n        ca: {{mode: replace, file: '{ca}'}}\n    endpoint: '{}/tenant-a'\n    auth:\n      provider: token\n      source:\n        env: OMNIGRAPH_TOKEN_TENANT_A\n",
            fixture.origin
        ),
    )
    .unwrap();
    for graph in [
        "../../tenant-b/graphs/knowledge",
        "%2E%2E/%2e./tenant-b/graphs/knowledge",
        r"..\..\tenant-b\graphs\knowledge",
        ".\t./.\t./tenant-b/graphs/knowledge",
        "..%2F..%2Ftenant-b",
        ".",
        "",
    ] {
        let output = query(tenant_a, "tenant-a", graph).output().unwrap();
        assert!(!output.status.success(), "{graph}: {output:?}");
        let refusal = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            refusal.contains("a graph name is one path segment"),
            "{graph}: {refusal}"
        );
    }
    assert!(fixture.requests().is_empty(), "{:?}", fixture.requests());

    // A socket's token never reaches another socket its address resolves to.
    #[cfg(unix)]
    {
        use crate::support::unix_gateway::UnixGateway;

        let declared = IntentApiFixture::graph(vec![]);
        let other = IntentApiFixture::graph(vec![]);
        let declared_socket = UnixGateway::new(&declared.origin);
        let other_socket = UnixGateway::new(&other.origin);
        fs::write(
            home.path().join("config.yaml"),
            format!("version: 1\ntargets:\n  og:\n    kind: server\n    transport:\n      tls:\n        ca: {{mode: replace, file: '{ca}'}}\n    endpoint: '{}'\n    auth:\n      provider: token\n      source:\n        env: OMNIGRAPH_TOKEN_OG\n", declared_socket.url()),
        )
        .unwrap();
        let og = ("OMNIGRAPH_TOKEN_OG", "og-token");
        output_failure(&mut query(og, "og", "knowledge"));
        assert!(declared.requests().is_empty());
        assert_eq!(declared_socket.connections(), 0);
        // `<socket>/../../..` is the directory both gateways' directories share.
        let other_dir = other_socket
            .socket
            .parent()
            .and_then(std::path::Path::parent)
            .and_then(std::path::Path::file_name)
            .unwrap()
            .to_str()
            .unwrap();
        let escaped = format!(
            "{}/../../../{other_dir}/gate way/s.sock",
            declared_socket.url()
        );
        output_failure(&mut query(og, &escaped, "knowledge"));
        assert!(other.requests().is_empty());
        assert_eq!(other_socket.connections(), 0);
        declared.assert_complete();
        other.assert_complete();
    }
}

#[test]
fn remote_json_errors_preserve_server_codes_and_details() {
    use crate::support::managed_http::{IntentApiFixture, IntentReply};

    let mut matrix = Vec::new();
    for (arguments, status, body, exit) in [
        (
            vec!["query", "restricted"],
            403,
            serde_json::json!({"error":"read denied by current policy","code":"forbidden"}),
            1,
        ),
        (
            vec!["mutate", "restricted"],
            403,
            serde_json::json!({"error":"change denied by current policy","code":"forbidden"}),
            1,
        ),
        (
            vec!["schema", "show"],
            403,
            serde_json::json!({"error":"schema read denied by current policy","code":"forbidden"}),
            1,
        ),
        (
            vec!["mutate", "restricted"],
            409,
            serde_json::json!({
                "error":"request exceeds the write budget",
                "resource_limit":{"resource":"entities","limit":100,"actual":101}
            }),
            2,
        ),
        (
            vec!["mutate", "restricted", "--if-commit", "head-before"],
            412,
            serde_json::json!({
                "error":"graph head changed",
                "precondition_failure":{"expected":"head-before","actual":"head-after"}
            }),
            4,
        ),
        (
            vec!["mutate", "restricted", "--if-commit", "head-before"],
            409,
            serde_json::json!({
                "error":"wrong status cannot establish a conditional refusal",
                "precondition_failure":{"expected":"head-before","actual":"head-after"}
            }),
            2,
        ),
        (
            vec!["mutate", "restricted", "--if-commit", "head-before"],
            412,
            serde_json::json!({
                "error":"wrong condition cannot establish this request's refusal",
                "precondition_failure":{"expected":"another-condition","actual":"head-after"}
            }),
            2,
        ),
        (
            vec!["mutate", "restricted"],
            412,
            serde_json::json!({
                "error":"unsolicited condition cannot establish a refusal",
                "precondition_failure":{"expected":"head-before","actual":"head-after"}
            }),
            2,
        ),
        (
            vec!["mutate", "restricted", "--if-commit", "head-before"],
            412,
            serde_json::json!({
                "error":"contradictory effect evidence cannot establish a refusal",
                "precondition_failure":{"expected":"head-before","actual":"head-after"},
                "recovery_required":{"operation_id":"published"}
            }),
            2,
        ),
    ] {
        let formats: &[&[&str]] = if arguments[0] == "query" {
            &[&["--json"], &["--format", "json"]]
        } else {
            &[&["--json"]]
        };
        for format in formats {
            matrix.push((arguments.clone(), status, body.clone(), exit, *format));
        }
    }
    for_each_concurrently(
        matrix,
        CASE_WORKERS,
        |(arguments, status, body, exit, format)| {
            let server = IntentApiFixture::graph(vec![IntentReply::json(status, body.clone())]);
            let output = cli()
                .args(["--target"])
                .fixture_target(&server.origin)
                .args(["--graph", "knowledge"])
                .args(&arguments)
                .args(format)
                .output()
                .unwrap();
            assert_eq!(
                output.status.code(),
                Some(exit),
                "{arguments:?} {format:?}: {output:?}"
            );
            let mut actual = serde_json::from_slice::<Value>(&output.stdout).unwrap_or_else(|error| {
                panic!("{arguments:?} {format:?} lost structured HTTP {status}: {error}; {output:?}")
            });
            // A read changes nothing, and a verified precondition and a typed
            // policy denial both refuse before effects; every other row
            // leaves the effects unknown.
            let effects = if arguments[0] != "mutate" || exit == 4 || body["code"] == "forbidden" {
                "none"
            } else {
                "unknown"
            };
            assert_eq!(actual["http_status"], status);
            assert_eq!(
                actual["disposition"]["effects"], effects,
                "{arguments:?}: {actual}"
            );
            let fields = actual.as_object_mut().unwrap();
            fields.remove("http_status");
            fields.remove("disposition");
            assert_eq!(
                actual, body,
                "{arguments:?} {format:?} must preserve the server's complete error contract"
            );
            assert!(
                only_target_report(&output),
                "{arguments:?} {format:?}: {output:?}"
            );
            server.assert_complete();
        },
    );
}

/// A served load its policy refuses ran nothing, so it exits 1 with
/// `not_started` whether or not `--from` would have forked its branch: the
/// server authorizes the load, the fork included, before its write. An
/// embedded write carries no cluster policy; `command_outcome`'s tests own
/// the embedded projection of an engine policy refusal.
#[test]
fn a_policy_refused_served_load_reports_not_started() {
    let cluster = converged_loaded_cluster("knowledge", Some(POLICY_YAML));
    let rows = cluster.path().join("rows.jsonl");
    fs::write(
        &rows,
        "{\"type\":\"Person\",\"data\":{\"name\":\"Refused\",\"age\":1}}\n",
    )
    .unwrap();
    // act-bruno may change an unprotected branch but neither create a branch
    // nor change `main`.
    let load = |branch: &str| {
        vec![
            "load".to_string(),
            "--mode".into(),
            "insert".into(),
            "--data".into(),
            rows.to_string_lossy().into_owned(),
            "--branch".into(),
            branch.into(),
            "--from".into(),
            "main".into(),
            "--json".into(),
        ]
    };
    let assert_refused = |arm: &str, output: &std::process::Output| {
        assert_eq!(output.status.code(), Some(1), "{arm}: {output:?}");
        let body = parse_stdout_json(output);
        assert_eq!(body["code"], "forbidden", "{arm}: {body}");
        assert_eq!(
            body["disposition"],
            json!({"effects":"none","action":"refresh"}),
            "{arm}: {body}"
        );
    };
    let server = spawn_server_with_cluster_env(
        cluster.path(),
        &[(
            "OMNIGRAPH_SERVER_BEARER_TOKENS_JSON",
            r#"{"act-bruno":"bruno-token"}"#,
        )],
    );
    let operator = KeyedServer::new(&server.base_url);
    for branch in ["fresh", "main"] {
        let output = cli()
            .envs(operator.env("bruno-token"))
            .args(load(branch))
            .args(["--target", KEYED_SERVER_NAME, "--graph", "knowledge"])
            .output()
            .unwrap();
        assert_refused(&format!("served {branch}"), &output);
    }
    // The refused fork left no branch.
    let branches = parse_stdout_json(&output_success(
        cli()
            .envs(operator.env("bruno-token"))
            .args(["branch", "list", "--json"])
            .args(["--target", KEYED_SERVER_NAME, "--graph", "knowledge"]),
    ));
    assert!(
        !branches["branches"]
            .as_array()
            .unwrap()
            .iter()
            .any(|name| name == "fresh"),
        "{branches}"
    );
}

/// An embedded load reports what the engine did rather than a prediction.
/// Onto a branch that exists, `--from` forks nothing, so a refused payload ran
/// nothing. Onto a missing branch the fork publishes before the payload is
/// read, so the same refusal follows that publication and the branch stays.
#[test]
fn an_embedded_load_reports_its_fork_from_the_engine() {
    let temp = tempfile::tempdir().unwrap();
    let graph = temp.path().join("graph.omni");
    init_graph(&graph);
    load_fixture(&graph);
    output_success(
        cli()
            .args(["branch", "create", "feature", "--target"])
            .arg(&graph),
    );
    let rows = temp.path().join("rows.jsonl");
    fs::write(&rows, "not valid graph NDJSON\n").unwrap();
    let load = |branch: &str| {
        cli()
            .args(["load", "--mode", "insert", "--data"])
            .arg(&rows)
            .args(["--branch", branch, "--from", "main", "--json", "--target"])
            .arg(&graph)
            .output()
            .unwrap()
    };
    let branches = || {
        parse_stdout_json(&output_success(
            cli()
                .args(["branch", "list", "--json", "--target"])
                .arg(&graph),
        ))["branches"]
            .as_array()
            .unwrap()
            .iter()
            .map(|name| name.as_str().unwrap().to_string())
            .collect::<std::collections::BTreeSet<_>>()
    };
    let before = branches();

    let existing = load("feature");
    assert_eq!(existing.status.code(), Some(1), "{existing:?}");
    assert_eq!(
        parse_stdout_json(&existing)["disposition"],
        json!({"effects":"none","action":"fix"}),
        "{existing:?}"
    );
    assert_eq!(branches(), before, "no fork onto an existing branch");

    let forked = load("fresh");
    assert_eq!(forked.status.code(), Some(2), "{forked:?}");
    let body = parse_stdout_json(&forked);
    // The fork published, and the engine marks the load's later error as
    // following it. That error's type is a refusal of the rows, so the failing
    // step wrote nothing: the fork alone stands, and the request needs fixing.
    assert_eq!(
        body["disposition"],
        json!({"effects":"partial","action":"fix"}),
        "{body}"
    );
    assert!(branches().contains("fresh"), "the fork published");
}

/// Whole-command outcome classification needs real CLI processes and a wire
/// census; row/error GQT expectations cannot observe exits or resubmission.
#[test]
fn data_write_outcomes_and_retry_permission_issue_466_issue_976() {
    use crate::support::managed_http::{IntentApiFixture, IntentReply};

    let temp = tempdir().unwrap();
    let data = temp.path().join("batch.ndjson");
    fs::write(&data, "").unwrap();
    let data = data.to_str().unwrap();
    let commands = [
        vec!["mutate", "stored_write"],
        vec!["mutate", "-e", "mutation write() {}"],
        vec!["mutate", "-e", "branch create review"],
        vec!["branch", "create", "review"],
        vec!["branch", "delete", "review", "--yes"],
        vec!["branch", "merge", "review"],
        vec!["mutate", "-e", "commit publish \"proposal\""],
        vec!["mutate", "-e", "commit drop \"proposal\"", "--yes"],
        vec!["commit", "publish", "proposal"],
        vec!["commit", "drop", "proposal", "--yes"],
        vec!["load", "--data", data, "--mode", "insert"],
        vec![
            "load", "--data", data, "--mode", "replace", "--branch", "review", "--from", "main",
        ],
        vec![
            "blob", "put", "node", "Document", "readme", "content", "--file", data,
        ],
        vec!["blob", "clear", "node", "Document", "readme", "content"],
    ];
    let not_started = |action: &str| serde_json::json!({"effects":"none","action":action});
    let unknown = |action: &str| serde_json::json!({"effects":"unknown","action":action});
    let cases = [
        (
            429,
            serde_json::json!({"error":"actor is busy","code":"too_many_requests"}),
            75,
            not_started("retry"),
        ),
        (
            429,
            serde_json::json!({"error":"unqualified proxy throttle"}),
            2,
            unknown("reconcile"),
        ),
        (
            409,
            serde_json::json!({"error":"conflict","code":"conflict"}),
            2,
            unknown("reconcile"),
        ),
        (
            503,
            serde_json::json!({"error":"unavailable"}),
            2,
            unknown("reconcile"),
        ),
        (
            409,
            serde_json::json!({"error":"authority changed","read_set_conflict":{"member":"graph_head","expected":"before","actual":"after"}}),
            2,
            unknown("refresh"),
        ),
        (
            409,
            serde_json::json!({"error":"input too large","resource_limit":{"resource":"entities","limit":10,"actual":11}}),
            2,
            unknown("refresh"),
        ),
        // Admission probes an external Blob source before any effect; the
        // typed detail, not the status, makes the refusal a refresh.
        (
            424,
            serde_json::json!({"error":"source unavailable","external_blob_source":{"uri":"s3://bucket/object","reason":"not found"}}),
            2,
            unknown("refresh"),
        ),
        (
            424,
            serde_json::json!({"error":"source unavailable"}),
            2,
            unknown("reconcile"),
        ),
        (
            503,
            serde_json::json!({"error":"schema completion required","recovery_required":{"operation_id":"published-commit"}}),
            2,
            unknown("recover"),
        ),
        (
            429,
            serde_json::json!({"error":"contradictory refusal","code":"too_many_requests","recovery_required":{"operation_id":"published-commit"}}),
            2,
            unknown("recover"),
        ),
        // The server answers these before admission: bearer authentication,
        // then the contract header, then policy, all ahead of any staging.
        (
            401,
            serde_json::json!({"error":"invalid bearer token","code":"unauthorized"}),
            1,
            not_started("fix"),
        ),
        (
            403,
            serde_json::json!({"error":"change denied by current policy","code":"forbidden"}),
            1,
            not_started("refresh"),
        ),
        (
            400,
            serde_json::json!({"error":"exactly one contract header is required","code":"api_contract_mismatch"}),
            1,
            not_started("fix"),
        ),
        // Only the code under its own status proves the refusal; contradictory
        // effect evidence outranks it.
        (
            403,
            serde_json::json!({"error":"denied by an intermediary"}),
            2,
            unknown("reconcile"),
        ),
        (
            400,
            serde_json::json!({"error":"misplaced denial","code":"forbidden"}),
            2,
            unknown("reconcile"),
        ),
        (
            403,
            serde_json::json!({"error":"contradictory denial","code":"forbidden","recovery_required":{"operation_id":"published-commit"}}),
            2,
            unknown("recover"),
        ),
    ];
    let matrix: Vec<_> = commands
        .iter()
        .flat_map(|arguments| cases.iter().map(move |case| (arguments, case)))
        .collect();
    for_each_concurrently(
        matrix,
        CASE_WORKERS,
        |(arguments, (status, body, exit, disposition))| {
            let mut reply = IntentReply::json(*status, body.clone());
            reply.headers.push(("Retry-After".into(), "17".into()));
            let server = IntentApiFixture::graph(vec![reply]);
            let output = cli()
                .args(["--target"])
                .fixture_target(&server.origin)
                .args(["--graph", "knowledge"])
                .args(arguments)
                .arg("--json")
                .output()
                .unwrap();
            assert_eq!(
                output.status.code(),
                Some(*exit),
                "{arguments:?} HTTP {status}: {output:?}"
            );
            let mut actual = parse_stdout_json(&output);
            assert_eq!(actual["http_status"], *status);
            assert_eq!(actual["retry_after"], "17");
            assert_eq!(
                &actual["disposition"], disposition,
                "{arguments:?} HTTP {status} {body}"
            );
            let fields = actual.as_object_mut().unwrap();
            fields.remove("disposition");
            fields.remove("http_status");
            fields.remove("retry_after");
            // No credential is bound to the fixture's URL, so a 401 also says
            // how to bind one, beside the server's unchanged body.
            let missing_credential = fields.remove("missing_credential");
            if *status == 401 {
                assert_eq!(
                    missing_credential,
                    Some(json!({
                        "target": "test-server",
                        "auth": "anonymous",
                        "hint": "target `test-server` uses anonymous authentication: configure a token or exec \
                                 provider; for a token provider with source: store, run \
                                 `omnigraph credentials set --target test-server --stdin`"
                    }))
                );
            } else {
                assert_eq!(missing_credential, None, "{arguments:?} HTTP {status}");
            }
            assert_eq!(&actual, body, "preserve every typed detail");
            assert_eq!(
                server.requests().len(),
                2,
                "one discovery and one submission, without replay"
            );
            server.assert_complete();
        },
    );

    // Both bad JSON and a severed body may follow graph publication. The
    // fixture writes fewer bytes than Content-Length in the second case.
    for headers in [vec![], vec![("Content-Length".into(), "1024".into())]] {
        let server = IntentApiFixture::graph(vec![IntentReply {
            status: 200,
            headers,
            body: b"{unfinished".to_vec(),
        }]);
        let output = cli()
            .args(["--target"])
            .fixture_target(&server.origin)
            .args(["--graph", "knowledge", "mutate", "stored_write", "--json"])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2));
        let actual = parse_stdout_json(&output);
        assert_eq!(
            actual["disposition"],
            serde_json::json!({"effects":"unknown","action":"reconcile"})
        );
        assert_eq!(actual["http_status"], 200);
        assert_eq!(server.requests().len(), 2);
        server.assert_complete();
    }
}

/// A dry run of a merge is a read of both branches: when its answer is lost
/// (a severed body here, a client deadline in the report), nothing can have
/// changed, so it reports no effects and is not sent to reconcile a write. The
/// same lost answer to a real merge stays unknown. A dry run travels on the
/// merge route, so it is a read only when the reply confirms it: a reply that
/// says the server did not run a dry run, or that a dry run wrote, leaves the
/// effects unknown.
#[test]
fn a_dry_run_merge_whose_answer_is_lost_has_no_effects_issue_1447() {
    use crate::support::managed_http::{IntentApiFixture, IntentReply};
    use serde_json::json;

    let lost = || IntentReply {
        status: 200,
        headers: vec![("Content-Length".into(), "1024".into())],
        body: b"{unfinished".to_vec(),
    };
    let cases = [
        ("lost answer to a dry run", true, lost(), 1, "none"),
        ("lost answer to a merge", false, lost(), 2, "unknown"),
        (
            "a dry run answered as a merge",
            true,
            IntentReply::json(
                200,
                json!({"source":"review", "target":"main", "outcome":"already_up_to_date",
                    "actor_id":"alice", "dry_run":false, "commit":null}),
            ),
            2,
            "unknown",
        ),
        (
            "a dry run that reports a write",
            true,
            IntentReply::json(
                200,
                json!({"source":"review", "target":"main", "outcome":"fast_forward",
                    "actor_id":"alice", "dry_run":true, "commit":null, "branch_deleted":true}),
            ),
            2,
            "unknown",
        ),
    ];
    for (case, dry_run, reply, exit, effects) in cases {
        let server = IntentApiFixture::graph(vec![reply]);
        let mut command = cli();
        command
            .args(["--target"])
            .fixture_target(&server.origin)
            .args([
                "--graph",
                "knowledge",
                "branch",
                "merge",
                "review",
                "--json",
            ]);
        if dry_run {
            command.arg("--dry-run");
        }
        let output = command.output().unwrap();
        assert_eq!(output.status.code(), Some(exit), "{case}: {output:?}");
        let actual = parse_stdout_json(&output);
        assert_eq!(
            actual["disposition"]["effects"], effects,
            "{case}: {actual}"
        );
        if effects == "unknown" {
            assert_eq!(
                actual["disposition"]["action"], "reconcile",
                "{case}: {actual}"
            );
        } else {
            assert_ne!(
                actual["disposition"]["action"], "reconcile",
                "{case}: {actual}"
            );
        }
        assert_eq!(
            server.requests().len(),
            2,
            "{case}: one discovery and one merge request"
        );
        server.assert_complete();
    }
}

#[test]
fn remote_response_contract_errors_preserve_status_and_hide_untrusted_bodies() {
    use crate::support::managed_http::{IntentApiFixture, IntentReply};
    use omnigraph_api_types::{HTTP_API_CONTRACT as CONTRACT, HTTP_API_CONTRACT_HEADER as HEADER};

    let mut matrix = Vec::new();
    for (status, headers) in [
        (200, vec![]),
        (403, vec![(HEADER.into(), "0.11".into())]),
        (200, vec![(HEADER.into(), "0.12".into())]),
        (200, vec![(HEADER.into(), "0.13".into())]),
        (200, vec![(HEADER.into(), "0.15".into())]),
        (200, vec![(HEADER.into(), "1.0".into())]),
        (
            503,
            vec![(HEADER.into(), format!("{CONTRACT}, {CONTRACT}"))],
        ),
        (
            200,
            vec![
                (HEADER.into(), CONTRACT.into()),
                (HEADER.into(), CONTRACT.into()),
            ],
        ),
    ] {
        for arguments in [
            vec!["mutate", "write"],
            vec!["mutate", "write", "--json"],
            vec!["query", "read", "--format", "json"],
            vec!["query", "read", "--format", "jsonl"],
        ] {
            matrix.push((status, headers.clone(), arguments));
        }
    }
    for_each_concurrently(matrix, CASE_WORKERS, |(status, headers, arguments)| {
        let server = IntentApiFixture::new(vec![
                IntentReply {
                    status: 200, headers: vec![(HEADER.into(), CONTRACT.into())], body: vec![],
                },
                IntentReply {
                    status, headers,
                    body: br#"{"error":"untrusted-secret-body","code":"forbidden","rows":[{"success":true}]}"#.to_vec(),
                },
            ]);
        let mut command = cli();
        command
            .args(["--target"])
            .fixture_target(&server.origin)
            .args(["--graph", "knowledge"])
            .args(&arguments);
        let output = command.output().unwrap();
        // A write's response lost its contract, so its effects are unknown;
        // a read has none.
        let write = arguments[0] == "mutate";
        assert_eq!(output.status.code(), Some(if write { 2 } else { 1 }));
        if arguments.len() > 2 {
            let error = parse_stdout_json(&output);
            assert_eq!(error["code"], "api_contract_mismatch");
            assert_eq!(
                error["disposition"]["effects"],
                if write { "unknown" } else { "none" }
            );
            assert_eq!(error["http_status"], status);
            assert_eq!(error["request_dispatched"], true);
            assert!(
                error["error"]
                    .as_str()
                    .unwrap()
                    .contains("effects are unknown")
            );
            assert!(only_target_report(&output));
            if arguments.last() == Some(&"jsonl") {
                assert_eq!(
                    stdout_string(&output).lines().count(),
                    1,
                    "JSONL contract errors must occupy one line"
                );
            }
        } else {
            assert!(output.stdout.is_empty());
            let error = String::from_utf8_lossy(&output.stderr);
            assert!(error.contains("effects are unknown"), "{error}");
            assert!(error.contains(&format!("HTTP {status}")), "{error}");
        }
        assert!(!String::from_utf8_lossy(&output.stdout).contains("untrusted-secret-body"));
        assert!(!String::from_utf8_lossy(&output.stderr).contains("untrusted-secret-body"));
        let requests = server.requests();
        assert_eq!(
            requests.len(),
            2,
            "no retry or fallback after response mismatch"
        );
        assert_eq!(requests[0].method, "HEAD");
        assert_eq!(requests[0].path, "/healthz");
        assert_eq!(requests[1].headers[HEADER], CONTRACT);
        server.assert_complete();
    });
}

#[test]
fn remote_human_and_invalid_json_errors_remain_diagnostics() {
    use crate::support::managed_http::{IntentApiFixture, IntentReply};

    for (json, body, expected) in [
        (
            false,
            r#"{"error":"read denied by current policy","code":"forbidden"}"#,
            "read denied by current policy",
        ),
        (
            true,
            "upstream temporarily unavailable",
            "server returned 403",
        ),
    ] {
        let server = IntentApiFixture::graph(vec![IntentReply {
            status: 403,
            headers: Vec::new(),
            body: body.as_bytes().to_vec(),
        }]);
        let mut command = cli();
        command
            .args(["--target"])
            .fixture_target(&server.origin)
            .args(["--graph", "knowledge", "query", "restricted"]);
        if json {
            command.arg("--json");
        }
        let output = command.output().unwrap();
        assert_eq!(output.status.code(), Some(1));
        if json {
            // An untrusted body is never structure: its status and text
            // become the CLI's own failure, which a read cannot leave with
            // effects.
            let failure = parse_stdout_json(&output);
            assert!(
                failure["error"].as_str().unwrap().contains(expected),
                "{failure}"
            );
            assert_eq!(failure["http_status"], 403);
            assert_eq!(failure["disposition"]["effects"], "none");
            // Only the resolved destination and the skill hint are on stderr.
            assert!(only_target_report(&output), "{output:?}");
        } else {
            assert!(output.stdout.is_empty(), "{output:?}");
            assert!(
                String::from_utf8_lossy(&output.stderr).contains(expected),
                "{output:?}"
            );
        }
        server.assert_complete();
    }
}

#[test]
fn change_resolves_uri_and_default_branch_from_store_scope() {
    // RFC-011: a mutate resolves its graph from `--target` and defaults the
    // branch to main (no omnigraph.yaml cli.graph / cli.branch).
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);
    let mutation_file = temp.path().join("config-mutations.gq");
    write_query_file(
        &mutation_file,
        r#"
query insert_person($name: String, $age: I32) {
    replace Person { name: $name, age: $age }
}
"#,
    );

    let output = output_success(
        cli()
            .arg("mutate")
            .arg("--target")
            .arg(&graph)
            .arg("--query")
            .arg(&mutation_file)
            .arg("--params")
            .arg(r#"{"name":"Mia","age":30}"#)
            .arg("--json"),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(payload["branch"], "main");
    assert_eq!(payload["affected_nodes"], 1);
}

#[test]
fn read_requires_name_for_multi_query_files() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);

    let output = output_failure(
        cli()
            .arg("query")
            .arg("--target")
            .arg(&graph)
            .arg("--query")
            .arg(fixture("test.gq")),
    );
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("multiple queries"));
}

/// A `--query` file holding no declaration is refused by count; an empty
/// `-e` is caught earlier by `--query-string must not be empty`.
#[test]
fn read_refuses_an_empty_source_as_no_query() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    let empty_query = temp.path().join("empty.gq");
    fs::write(&empty_query, b"").unwrap();

    let output = output_failure(
        cli()
            .arg("query")
            .arg("--target")
            .arg(&graph)
            .arg("--query")
            .arg(&empty_query),
    );
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("query file contains no query"), "{stderr}");
    assert!(!stderr.contains("multiple queries"), "{stderr}");
}

#[test]
fn read_supports_inline_query_string() {
    let temp = tempdir().unwrap();
    let repo = graph_path(temp.path());
    init_graph(&repo);
    load_fixture(&repo);

    let output = output_success(
        cli()
            .arg("query")
            .arg("--target").arg(&repo)
            .arg("-e")
            .arg("query find($name: String) { match { $p: Person, $p.name = $name } return { $p.name, $p.age } }")
            .arg("--params")
            .arg(r#"{"name":"Alice"}"#)
            .arg("--json"),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(payload["query_name"], "find");
    assert_eq!(payload["row_count"], 1);
    assert_eq!(payload["rows"][0]["p.name"], "Alice");
}

#[test]
fn ordinary_client_setup_keeps_one_operator_config_across_discovery() {
    let ca = tls_gateway::ca_path().display();
    use crate::support::managed_http::{IntentApiFixture, IntentReply};

    let cases: &[(&str, Option<&str>, &[&str], &str)] = &[
        ("query", Some("knowledge"), &["--json"], "json"),
        ("query", Some("knowledge"), &[], "csv"),
        ("query", Some("knowledge"), &["--format", "table"], "table"),
        ("mutate", Some("knowledge"), &["--json"], "json"),
    ];
    for &(verb, graph, flags, expected_format) in cases {
        let source = if verb == "mutate" {
            r#"query q() { replace Person { name: "original-server" } }"#
        } else {
            "query q() { match { $p: Person } return { $p.name } }"
        };
        let home = tempdir().unwrap();
        let config = home.path().join("config.yaml");
        let replacement = home.path().join("replacement.yaml");
        let credentials = home.path().join("credentials");
        let replacement_credentials = home.path().join("replacement-credentials");
        fs::write(&credentials, "captured-root-token\n").unwrap();
        let replacement_tokens = "changed-root-token\n";
        fs::write(&replacement_credentials, replacement_tokens).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for path in [&credentials, &replacement_credentials] {
                fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
            }
        }
        let trap = IntentApiFixture::graph(vec![]);
        let mut replies = Vec::new();
        if graph.is_none() {
            replies.push(IntentReply::json(200, json!({"graphs": []})));
        }
        let response = if verb == "mutate" {
            json!({
                "query_name": "q",
                "branch": "main",
                "affected_nodes": 1,
                "affected_edges": 0,
                "actor_id": null,
                "commit": {
                    "graph_commit_id": "original-server",
                    "graph_manifest_version": 1,
                    "graph_branch": "main",
                    "parent_commit_id": null,
                    "merged_parent_commit_id": null,
                    "actor_id": null,
                    "created_at": 1234567,
                    "published": true,
                    "kind": "published",
                    "root_commit_id": null
                }
            })
        } else {
            json!({
                "query_name": "q",
                "target": {"branch": "main"},
                "row_count": 1,
                "columns": ["p.name"],
                "rows": [{"p.name": "original-server"}]
            })
        };
        replies.push(IntentReply::json(200, response));
        let server = IntentApiFixture::graph_with_discovery_hook(replies, {
            let config = config.clone();
            let replacement = replacement.clone();
            let credentials = credentials.clone();
            let replacement_credentials = replacement_credentials.clone();
            move || {
                fs::rename(replacement, config).unwrap();
                fs::rename(replacement_credentials, credentials).unwrap();
            }
        });
        fs::write(
            &config,
            format!(
                "version: 1\ntargets:\n  prod:\n    kind: server\n    transport:\n      tls:\n        ca: {{mode: replace, file: '{ca}'}}\n    endpoint: '{}'\n    auth:\n      provider: token\n      source:\n        file: ./credentials\n  graph-owner:\n    kind: server\n    transport:\n      tls:\n        ca: {{mode: replace, file: '{ca}'}}\n    endpoint: '{}/unrelated'\n    auth:\n      provider: token\n      source:\n        env: OMNIGRAPH_TOKEN_GRAPH_OWNER\ndefaults:\n  output: csv\n",
                server.origin, server.origin
            ),
        )
        .unwrap();
        let replacement_config = format!(
            "version: 1\ntargets:\n  prod:\n    kind: server\n    transport:\n      tls:\n        ca: {{mode: replace, file: '{ca}'}}\n    endpoint: '{}'\n    auth:\n      provider: token\n      source:\n        file: ./credentials\n  replacement:\n    kind: server\n    transport:\n      tls:\n        ca: {{mode: replace, file: '{ca}'}}\n    endpoint: '{}'\n    auth:\n      provider: token\n      source:\n        env: OMNIGRAPH_TOKEN_REPLACEMENT\ndefaults:\n  output: json\n",
            trap.origin, server.origin
        );
        fs::write(&replacement, &replacement_config).unwrap();

        let mut command = cli();
        command
            .current_dir(home.path())
            .env("OMNIGRAPH_HOME", home.path())
            .env_remove("OMNIGRAPH_TOKEN_PROD")
            .env_remove("OMNIGRAPH_TOKEN_GRAPH_OWNER")
            .env_remove("OMNIGRAPH_TOKEN_REPLACEMENT")
            .env_remove("OMNIGRAPH_BEARER_TOKEN")
            .env_remove("OMNIGRAPH_PROFILE")
            .args([verb, "--target", "prod", "-e", source])
            .args(flags);
        if let Some(graph) = graph {
            command.args(["--graph", graph]);
        }
        let output = command.output().unwrap();
        assert_eq!(fs::read_to_string(&config).unwrap(), replacement_config);
        assert!(!replacement.exists(), "discovery must replace the config");
        assert_eq!(
            fs::read_to_string(&credentials).unwrap(),
            replacement_tokens
        );
        assert!(
            !replacement_credentials.exists(),
            "discovery must replace the credentials"
        );
        assert!(trap.requests().is_empty(), "setup changed destination");
        assert!(
            output.status.success(),
            "{verb} {graph:?} {flags:?}: {output:?}"
        );
        let stdout = stdout_string(&output);
        match expected_format {
            "json" if verb == "mutate" => {
                let receipt = parse_stdout_json(&output);
                assert_eq!(receipt["affected_nodes"], 1);
                assert_eq!(receipt["commit"]["graph_commit_id"], "original-server");
            }
            "json" => assert_eq!(
                parse_stdout_json(&output)["rows"][0]["p.name"],
                "original-server"
            ),
            "csv" => assert_eq!(stdout, "p.name\noriginal-server\n"),
            "table" => {
                assert!(stdout.contains("original-server"), "{stdout}");
            }
            _ => unreachable!(),
        }
        trap.assert_complete();
        server.assert_complete();

        let requests = server.workflow_requests();
        assert_eq!(requests.len(), if graph.is_some() { 1 } else { 2 });
        let (data_path, token) = if graph.is_some() {
            (format!("/graphs/knowledge/{verb}"), "captured-root-token")
        } else {
            assert_eq!(requests[0].method, "GET");
            assert_eq!(requests[0].path, "/graphs");
            assert_eq!(
                requests[0].headers["authorization"],
                "Bearer captured-root-token"
            );
            (format!("/{verb}"), "captured-root-token")
        };
        let data = requests.last().unwrap();
        assert_eq!(data.method, "POST");
        assert_eq!(data.path, data_path);
        assert_eq!(data.body["query"], source);
        assert_eq!(data.headers["authorization"], format!("Bearer {token}"));
        for request in server
            .requests()
            .iter()
            .filter(|request| request.method == "HEAD")
        {
            assert!(!request.headers.contains_key("authorization"));
        }
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(
            stderr.matches("unknown key `captured_only`").count(),
            0,
            "{stderr}"
        );
        // Destination, credentials and presentation share the captured config.
        assert_eq!(
            stderr.matches("unknown key `replacement_only`").count(),
            0,
            "{stderr}"
        );
    }
}

#[test]
fn composed_http_routes_refuse_crossing_captured_auth_boundaries() {
    let ca = tls_gateway::ca_path().display();
    use crate::support::managed_http::IntentApiFixture;

    // A graph base can have the selected owner while a later route suffix
    // belongs to another owner. No discovery or data request may cross it.
    for (root_auth, nested_auth, extra, suffix, args) in [
        (
            "auth: {provider: token, source: {env: OMNIGRAPH_TOKEN_PARENT}}",
            "auth: {provider: anonymous}",
            "",
            "graphs/knowledge/branches",
            vec!["branch", "list", "--json"],
        ),
        (
            "auth: {provider: token, source: {env: OMNIGRAPH_TOKEN_PARENT}}",
            "auth: {provider: token, source: {env: OMNIGRAPH_TOKEN_CHILD}}",
            "",
            "graphs/knowledge/query",
            vec![
                "query",
                "-e",
                "query q() { match { $p: Person } return { $p.name } }",
                "--json",
            ],
        ),
        (
            "auth: {provider: anonymous}",
            "auth: {provider: token, source: {env: OMNIGRAPH_TOKEN_CHILD}}",
            "",
            "graphs/knowledge/branches",
            vec!["branch", "list", "--json"],
        ),
        (
            "auth: {provider: token, source: {env: OMNIGRAPH_TOKEN_PARENT}}",
            "auth: {provider: anonymous}",
            "    default_graph: '../invalid'\n",
            "graphs/knowledge/branches",
            vec!["branch", "list", "--json"],
        ),
        (
            "auth: {provider: token, source: {env: OMNIGRAPH_TOKEN_PARENT}}",
            "",
            "",
            "graphs/knowledge/branches",
            vec!["branch", "list", "--json"],
        ),
        (
            "auth: {provider: token, source: {env: OMNIGRAPH_TOKEN_PARENT}}",
            "auth: {provider: anonymous}",
            "",
            "healthz",
            vec!["branch", "list", "--json"],
        ),
    ] {
        let server = IntentApiFixture::new(vec![]);
        let home = tempdir().unwrap();
        fs::write(home.path().join("config.yaml"), format!(
            "version: 1\ntargets:\n  parent:\n    kind: server\n    transport:\n      tls:\n        ca: {{mode: replace, file: '{ca}'}}\n    endpoint: '{}/api'\n    {root_auth}\n    default_graph: knowledge\n  nested:\n    kind: server\n    transport:\n      tls:\n        ca: {{mode: replace, file: '{ca}'}}\n    endpoint: '{}/api/{suffix}'\n    {nested_auth}\n{extra}",
            server.origin, server.origin,
        )).unwrap();
        let output = output_failure(
            cli()
                .env("OMNIGRAPH_HOME", home.path())
                .env("OMNIGRAPH_TOKEN_PARENT", "parent-secret")
                .env("OMNIGRAPH_TOKEN_CHILD", "child-secret")
                .args(["--target", "parent"])
                .args(&args),
        );
        let diagnostic = format!(
            "{}{}",
            stdout_string(&output),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            if !extra.is_empty() {
                diagnostic.contains("target_config_invalid")
                    && diagnostic.contains("targets.nested.default_graph")
            } else {
                diagnostic.contains("credential_scope_mismatch")
                    || (nested_auth.is_empty() && diagnostic.contains("auth"))
            },
            "{root_auth}/{nested_auth}/{suffix}: {diagnostic}"
        );
        assert!(!diagnostic.contains("parent-secret"));
        assert!(!diagnostic.contains("child-secret"));
        assert!(
            server.requests().is_empty(),
            "a conflicting route received a request: {:?}",
            server.requests()
        );
        server.assert_complete();
    }
}

#[test]
fn ambiguous_or_positional_http_scopes_are_rejected_without_network_io() {
    let server = crate::support::managed_http::IntentApiFixture::new(vec![]);
    for arguments in [
        vec!["snapshot", "graph.omni"],
        vec!["export", "graph.omni"],
        vec!["schema", "show", "graph.omni"],
        vec!["branch", "list", "--uri", "graph.omni"],
        vec!["branch", "merge", "feature", "--uri", "graph.omni"],
        vec!["query", "--target", "./graph.omni", "-e", "branch list"],
    ] {
        let output = output_failure(
            cli()
                .args(["--target"])
                .fixture_target(&server.origin)
                .args(&arguments),
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("unexpected argument")
                || stderr.contains("cannot be used multiple times"),
            "{arguments:?}: {stderr}"
        );
    }
    assert!(server.requests().is_empty());
    server.assert_complete();
}

/// A named server target's endpoint accepts only HTTP, HTTPS or Unix.
/// An invalid endpoint never reinterprets that registered target as direct storage.
#[test]
fn server_scope_refuses_a_non_server_scheme_issue_979() {
    let ca = tls_gateway::ca_path().display();
    let home = tempdir().unwrap();
    for endpoint in [
        "ftp://graph.example.com",
        "s3://bucket/graph.omni",
        "file:///tmp/graph.omni",
    ] {
        fs::write(home.path().join("config.yaml"), format!("version: 1\ntargets:\n  bad:\n    kind: server\n    transport:\n      tls:\n        ca: {{mode: replace, file: '{ca}'}}\n    endpoint: {endpoint}\n    auth:\n      provider: anonymous\n")).unwrap();
        for arguments in [
            vec!["query", "-e", "branch list"],
            vec!["graphs", "list"],
            vec!["cluster", "status"],
        ] {
            let output = output_failure(
                cli()
                    .env("OMNIGRAPH_HOME", home.path())
                    .args(&arguments)
                    .args(["--target", "bad"]),
            );
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                stderr.contains("endpoint"),
                "{endpoint} {arguments:?}: {stderr}"
            );
        }
    }
}

#[test]
fn as_on_a_served_write_asserts_the_actor() {
    use crate::support::managed_http::{IntentApiFixture, IntentReply};
    use omnigraph_api_types::{
        HTTP_API_CONTRACT as CONTRACT, HTTP_API_CONTRACT_HEADER as HEADER, IF_ACTOR_HEADER,
    };

    // A served write resolves its actor from the bearer token. `--as` rides
    // along as `omnigraph-if-actor`, and the server's refusal of another
    // actor is a condition the caller set: nothing ran, exit 4.
    let writes: [&[&str]; 3] = [
        &[
            "mutate",
            "-e",
            "query add($name: String) { replace Person { name: $name } }",
            "--params",
            r#"{"name":"X"}"#,
        ],
        &["commit", "publish", "some-commit"],
        &["commit", "drop", "some-commit", "--yes"],
    ];
    for write in writes {
        let server = IntentApiFixture::new(vec![
            IntentReply {
                status: 200,
                headers: vec![(HEADER.into(), CONTRACT.into())],
                body: vec![],
            },
            IntentReply {
                status: 412,
                headers: vec![(HEADER.into(), CONTRACT.into())],
                body: br#"{"error":"the credential resolves to actor 'act-real', not the expected 'act-nope'","code":"actor_mismatch"}"#.to_vec(),
            },
        ]);
        let output = cli()
            .args(write)
            .args(["--target"])
            .fixture_target(&server.origin)
            .args(["--graph", "knowledge"])
            .args(["--as", "act-nope", "--json"])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(4), "{write:?}: {output:?}");
        let error = parse_stdout_json(&output);
        assert_eq!(error["code"], "actor_mismatch", "{write:?}: {error}");
        assert_eq!(
            error["disposition"],
            json!({"effects":"none","action":"fix"}),
            "{write:?}: {error}"
        );
        let requests = server.requests();
        let write_request = requests.last().unwrap();
        assert_eq!(
            write_request
                .headers
                .get(IF_ACTOR_HEADER)
                .map(String::as_str),
            Some("act-nope"),
            "{write:?}: {write_request:?}"
        );
        server.assert_complete();

        // A server on the contract before the header would ignore it and run
        // the write as the credential's actor; discovery refuses its contract,
        // so nothing is sent.
        let older = IntentApiFixture::new(vec![IntentReply {
            status: 200,
            headers: vec![(HEADER.into(), "0.13".into())],
            body: vec![],
        }]);
        let output = cli()
            .args(write)
            .args(["--target"])
            .fixture_target(&older.origin)
            .args(["--graph", "knowledge"])
            .args(["--as", "act-nope", "--json"])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1), "{write:?}: {output:?}");
        let error = parse_stdout_json(&output);
        assert_eq!(error["code"], "api_contract_mismatch", "{write:?}: {error}");
        assert_eq!(error["request_dispatched"], false, "{write:?}: {error}");
        let requests = older.requests();
        assert_eq!(requests.len(), 1, "{write:?}: only discovery: {requests:?}");
        older.assert_complete();
    }
}

/// `commit publish` and `commit drop` are writes, so a direct graph takes
/// `--as` for them as it does for `mutate -e 'commit publish "<id>"'`. A
/// publication records no publisher: the published commit keeps the actor
/// and timestamp of the write that created it. The `commit` reads refuse
/// `--as`; `as_on_a_served_write_asserts_the_actor` owns the served assertion.
#[test]
fn commit_publish_and_drop_take_as_on_a_direct_graph_issue_1023() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    let propose = |name: &str| {
        let output = output_success(
            cli()
                .arg("mutate")
                .arg("--target")
                .arg(&graph)
                .args(["--as", "act-author", "-e"])
                .arg(format!(
                    "query propose() as commit {{ replace Person {{ name: \"{name}\", age: 33 }} }}"
                ))
                .arg("--json"),
        );
        let commit = parse_stdout_json(&output)["commit"].clone();
        assert_eq!(commit["published"], false, "{commit}");
        assert_eq!(commit["actor_id"], "act-author", "{commit}");
        commit
    };
    let commit_id = |commit: &Value| commit["graph_commit_id"].as_str().unwrap().to_string();
    let commit = |args: &[&str]| {
        let mut command = cli();
        command.arg("commit").args(args).arg("--target").arg(&graph);
        command
    };

    let proposed = propose("Pia");
    let pia = commit_id(&proposed);
    let published = parse_stdout_json(&output_success(&mut commit(&[
        "publish",
        &pia,
        "--as",
        "act-reviewer",
        "--json",
    ])));
    assert_eq!(published["graph_commit_id"], pia.as_str(), "{published}");
    assert_eq!(published["published"], true, "{published}");
    assert_eq!(published["actor_id"], "act-author", "{published}");
    assert_eq!(
        published["created_at"], proposed["created_at"],
        "{published}"
    );
    assert_eq!(resolved_snapshot_id(&graph, "main"), pia);

    let quin = commit_id(&propose("Quin"));
    let dropped = parse_stdout_json(&output_success(&mut commit(&[
        "drop",
        &quin,
        "--as",
        "act-reviewer",
        "--json",
    ])));
    assert_eq!(dropped["graph_commit_id"], quin.as_str(), "{dropped}");
    output_failure(&mut commit(&["show", &quin]));
    let listed = parse_stdout_json(&output_success(&mut commit(&[
        "list",
        "--unpublished",
        "--json",
    ])));
    assert_eq!(listed["commits"], json!([]), "{listed}");
    assert_eq!(resolved_snapshot_id(&graph, "main"), pia);

    for (label, args) in [
        ("commit list", vec!["list"]),
        ("commit show", vec!["show", pia.as_str()]),
        ("commit changes", vec!["changes", pia.as_str()]),
    ] {
        let output = output_failure(commit(&args).args(["--as", "act-reader"]));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains(&format!("{label} does not accept --as")),
            "{label} must refuse an actor it cannot consume: {stderr}"
        );
    }
}

#[test]
fn change_supports_inline_query_string() {
    let temp = tempdir().unwrap();
    let repo = graph_path(temp.path());
    init_graph(&repo);
    load_fixture(&repo);

    let output = output_success(
        cli()
            .arg("mutate")
            .arg("--target")
            .arg(&repo)
            .arg("--query-string")
            .arg(
                "query add($name: String, $age: I32) { replace Person { name: $name, age: $age } }",
            )
            .arg("--params")
            .arg(r#"{"name":"Inline","age":42}"#)
            .arg("--json"),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(payload["query_name"], "add");
    assert_eq!(payload["affected_nodes"], 1);

    let verify = output_success(
        cli()
            .arg("query")
            .arg("--target").arg(&repo)
            .arg("-e")
            .arg("query find($name: String) { match { $p: Person, $p.name = $name } return { $p.name } }")
            .arg("--params")
            .arg(r#"{"name":"Inline"}"#)
            .arg("--json"),
    );
    let verify_payload: Value = serde_json::from_slice(&verify.stdout).unwrap();
    assert_eq!(verify_payload["row_count"], 1);
}

#[test]
fn read_rejects_query_string_combined_with_query() {
    let temp = tempdir().unwrap();
    let repo = graph_path(temp.path());
    init_graph(&repo);
    load_fixture(&repo);

    let output = output_failure(
        cli()
            .arg("query")
            .arg("--target")
            .arg(&repo)
            .arg("--query")
            .arg(fixture("test.gq"))
            .arg("-e")
            .arg("query whatever() { match { $p: Person } return { $p.name } }"),
    );
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr.contains("cannot be used") || stderr.contains("conflict"),
        "expected clap conflict error, got: {stderr}"
    );
}

#[test]
fn read_rejects_empty_query_string() {
    let temp = tempdir().unwrap();
    let repo = graph_path(temp.path());
    init_graph(&repo);
    load_fixture(&repo);

    let output = output_failure(
        cli()
            .arg("query")
            .arg("--target")
            .arg(&repo)
            .arg("-e")
            .arg(""),
    );
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr.contains("must not be empty"),
        "expected empty-string rejection, got: {stderr}"
    );
}

#[test]
fn branch_create_json_outputs_source_and_name() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);

    let output = output_success(
        cli()
            .arg("branch")
            .arg("create")
            .arg("--target")
            .arg(&graph)
            .arg("--from")
            .arg("main")
            .arg("feature")
            .arg("--json"),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();

    assert_eq!(payload["from"], "main");
    assert_eq!(payload["name"], "feature");
    assert_eq!(
        payload["uri"],
        fs::canonicalize(&graph).unwrap().to_string_lossy().as_ref()
    );
}

#[test]
fn branch_list_outputs_sorted_branches() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);

    output_success(
        cli()
            .arg("branch")
            .arg("create")
            .arg("--target")
            .arg(&graph)
            .arg("--from")
            .arg("main")
            .arg("zeta"),
    );
    output_success(
        cli()
            .arg("branch")
            .arg("create")
            .arg("--target")
            .arg(&graph)
            .arg("--from")
            .arg("main")
            .arg("alpha"),
    );

    let output = output_success(cli().arg("branch").arg("list").arg("--target").arg(&graph));
    let stdout = stdout_string(&output);
    let lines = stdout
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>();

    assert_eq!(lines, vec!["alpha", "main", "zeta"]);

    // `--detailed` keeps one line per branch, in the same order, and adds the
    // head, where the branch started and the times.
    let detailed = output_success(
        cli()
            .arg("branch")
            .arg("list")
            .arg("--detailed")
            .arg("--target")
            .arg(&graph),
    );
    let stdout = stdout_string(&detailed);
    let lines = stdout
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>();
    assert_eq!(lines.len(), 3, "{stdout}");
    let head = lines[1]
        .strip_prefix("main head=")
        .and_then(|rest| rest.split(' ').next())
        .unwrap_or_else(|| panic!("{stdout}"));
    for (line, name) in [(lines[0], "alpha"), (lines[2], "zeta")] {
        assert!(
            line.starts_with(&format!(
                "{name} head={head} from=main from_commit_id={head} created_at="
            )),
            "{stdout}"
        );
        assert!(line.contains(" updated_at="), "{stdout}");
    }
}

#[test]
fn branch_delete_json_outputs_name_and_removes_branch() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);

    output_success(
        cli()
            .arg("branch")
            .arg("create")
            .arg("--target")
            .arg(&graph)
            .arg("--from")
            .arg("main")
            .arg("feature"),
    );

    let output = output_success(
        cli()
            .arg("branch")
            .arg("delete")
            .arg("--target")
            .arg(&graph)
            .arg("feature")
            .arg("--json"),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(payload["name"], "feature");
    assert_eq!(
        payload["uri"],
        fs::canonicalize(&graph).unwrap().to_string_lossy().as_ref()
    );

    let listed = output_success(cli().arg("branch").arg("list").arg("--target").arg(&graph));
    let stdout = stdout_string(&listed);
    let lines = stdout
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>();
    assert_eq!(lines, vec!["main"]);
}

#[test]
fn branch_delete_rejects_main() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);

    let output = output_failure(
        cli()
            .arg("branch")
            .arg("delete")
            .arg("--target")
            .arg(&graph)
            .arg("main"),
    );
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("cannot delete branch 'main'"));
}

// ── RFC-011 Decision 9: write diagnostics + non-local destructive-confirm ──

#[test]
fn write_echoes_resolved_target_to_stderr() {
    // Both default and explicit branches are visible without contaminating JSON.
    for branch in [None, Some("review")] {
        let temp = tempdir().unwrap();
        let graph = graph_path(temp.path());
        init_graph(&graph);
        let data = fixture("test.jsonl");
        let mut load = cli();
        load.args(["load", "--mode", "insert", "--data"])
            .arg(&data)
            .arg("--target")
            .arg(&graph)
            .arg("--json");
        if let Some(branch) = branch {
            load.args(["--branch", branch, "--from", "main"]);
        }
        let output = output_success(&mut load);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("(inline): direct graph "), "{stderr}");
        let expected = format!("branch={}", branch.unwrap_or("main"));
        assert!(stderr.contains(&expected), "missing branch: {stderr}");
        let _: Value = serde_json::from_slice(&output.stdout).unwrap();

        let mut mutation = cli();
        mutation
            .args([
                "mutate",
                "-e",
                "query add() { replace Person { name: \"new\" } }",
                "--json",
                "--target",
            ])
            .arg(&graph);
        if let Some(branch) = branch {
            mutation.args(["--branch", branch]);
        }
        let output = output_success(&mut mutation);
        assert!(String::from_utf8_lossy(&output.stderr).contains(&expected));
        let _: Value = serde_json::from_slice(&output.stdout).unwrap();

        // A GQ control statement chooses its own destination, not main or the
        // branch the previous invocation happened to use.
        let output = output_success(
            cli()
                .args([
                    "mutate",
                    "-e",
                    "branch create statement_branch",
                    "--json",
                    "--target",
                ])
                .arg(&graph),
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("branch=statement_branch"), "{stderr}");
        assert!(!stderr.contains("branch=main"), "{stderr}");
        let _: Value = serde_json::from_slice(&output.stdout).unwrap();
    }
}

#[test]
fn quiet_is_retired_and_cannot_hide_the_resolved_target() {
    let output = output_failure(cli().args(["--quiet", "query", "-e", "query q() { return 1 }"]));
    assert!(String::from_utf8_lossy(&output.stderr).contains("unexpected argument '--quiet'"));
}

#[test]
fn branch_delete_against_non_local_scope_refuses_without_yes() {
    let bucket = crate::support::managed_http::IntentApiFixture::new(vec![]);
    let s3 = || {
        let mut command = cli();
        command.envs([
            ("AWS_REGION", "us-east-1"),
            ("AWS_ENDPOINT_URL_S3", bucket.origin.as_str()),
            ("AWS_ENDPOINT_URL", bucket.origin.as_str()),
            ("AWS_ENDPOINT", bucket.origin.as_str()),
        ]);
        command
    };
    use crate::support::managed_http::IntentApiFixture;

    // Direct cloud addressing is retired independently of destructive consent.
    // Neither provider may open storage, even when the caller supplies --yes.
    for target in ["s3://fake-bucket/g.omni", "az://fake-container/g.omni"] {
        for consent in [vec![], vec!["--yes"]] {
            let output = output_failure(
                s3().env_clear()
                    .env("OMNIGRAPH_HOME", HERMETIC_OPERATOR_HOME)
                    .args(["branch", "delete", "--target", target, "feature", "--json"])
                    .args(consent),
            );
            let output = parse_stdout_json(&output);
            let error = output["error"].as_str().unwrap();
            assert!(
                error.contains("inline access supports local storage only"),
                "{error}"
            );
            assert_eq!(output["disposition"]["effects"], "none");
        }
    }

    // Both commit-drop spellings use the same consent gate before submission.
    for arguments in [
        vec!["branch", "delete", "feature"],
        vec!["commit", "drop", "proposal"],
        vec!["mutate", "-e", "commit drop \"proposal\""],
    ] {
        let server = IntentApiFixture::graph(vec![]);
        let output = output_failure(
            cli()
                .args(&arguments)
                .args(["--target"])
                .fixture_target(&server.origin)
                .args(["--graph", "knowledge", "--json"]),
        );
        let error = parse_stdout_json(&output);
        assert!(
            error["error"]
                .as_str()
                .unwrap()
                .contains(if arguments[0] == "branch" {
                    "refusing destructive `branch delete`"
                } else {
                    "refusing destructive `commit drop`"
                }),
            "{arguments:?}: {error}"
        );
        assert_eq!(
            error["disposition"],
            serde_json::json!({"effects":"none", "action":"refresh"}),
            "{arguments:?}"
        );
        let requests = server.requests();
        assert!(
            requests.is_empty(),
            "consent precedes discovery and submission: {arguments:?}"
        );
        server.assert_complete();
    }
    assert!(
        bucket.requests().is_empty(),
        "consent must precede storage access"
    );
    bucket.assert_complete();
}

#[test]
fn branch_delete_against_non_local_scope_passes_gate_with_yes() {
    use crate::support::managed_http::{IntentApiFixture, IntentReply};
    let server = IntentApiFixture::graph(vec![IntentReply::json(
        404,
        json!({"error":"branch absent", "code":"not_found"}),
    )]);
    let output = output_failure(
        cli()
            .args(["branch", "delete", "feature", "--yes", "--json", "--target"])
            .fixture_target(&server.origin)
            .args(["--graph", "knowledge"]),
    );
    let diagnostic = format!(
        "{}{}",
        stdout_string(&output),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!diagnostic.contains("refusing destructive"), "{diagnostic}");
    let requests = server.workflow_requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "DELETE");
    assert_eq!(requests[0].path, "/graphs/knowledge/branches/feature");
    server.assert_complete();
}

#[test]
fn overwrite_load_against_non_local_scope_refuses_without_yes() {
    let bucket = crate::support::managed_http::IntentApiFixture::new(vec![]);
    let s3 = || {
        let mut command = cli();
        command.envs([
            ("AWS_REGION", "us-east-1"),
            ("AWS_ENDPOINT_URL_S3", bucket.origin.as_str()),
            ("AWS_ENDPOINT_URL", bucket.origin.as_str()),
            ("AWS_ENDPOINT", bucket.origin.as_str()),
        ]);
        command
    };
    let output = output_failure(
        s3().arg("load")
            .arg("--mode")
            .arg("overwrite")
            .arg("--data")
            .arg(fixture("test.jsonl"))
            .arg("--target")
            .arg("s3://fake-bucket/g.omni")
            .arg("--json"),
    );
    let output = parse_stdout_json(&output);
    let error = output["error"].as_str().unwrap();
    assert!(
        error.contains(
            "refusing destructive `load --mode overwrite` against non-local target \
             s3://fake-bucket/g.omni without confirmation"
        ),
        "an admitted inline s3:// graph is refused by the consent gate, not the address rule: {error}"
    );
    assert_eq!(output["disposition"]["effects"], "none");
    assert!(
        bucket.requests().is_empty(),
        "the consent refusal runs before any storage request"
    );
    let output = output_failure(
        s3().arg("load")
            .arg("--mode")
            .arg("overwrite")
            .arg("--data")
            .arg(fixture("test.jsonl"))
            .arg("--target")
            .arg("az://fake-container/g.omni")
            .arg("--json"),
    );
    let output = parse_stdout_json(&output);
    assert!(
        output["error"]
            .as_str()
            .unwrap()
            .contains("inline access supports local storage only")
    );
    assert_eq!(output["disposition"]["effects"], "none");

    let temp = tempdir().unwrap();
    let server = crate::support::managed_http::IntentApiFixture::graph(vec![]);
    let output = output_failure(
        cli()
            .args(["load", "--mode", "overwrite", "--data"])
            .arg(temp.path().join("missing.jsonl"))
            .args(["--target"])
            .fixture_target(&server.origin)
            .args(["--graph", "knowledge", "--json"]),
    );
    let refused = parse_stdout_json(&output);
    assert!(
        refused["error"]
            .as_str()
            .unwrap()
            .contains("refusing destructive `load --mode overwrite`"),
        "consent must precede reading --data: {refused}"
    );
    assert_eq!(
        refused["disposition"],
        json!({"effects":"none", "action":"refresh"})
    );
    assert!(
        server.requests().is_empty(),
        "consent must precede discovery and submission"
    );
    server.assert_complete();
    assert!(
        bucket.requests().is_empty(),
        "consent must precede storage access"
    );
    bucket.assert_complete();
}

// write:8 and E4. An older server can accept the same HTTP contract and
// ignore an unknown check flag on a publishing route, even for overwrite.
#[test]
fn remote_load_check_never_posts_to_a_write_route() {
    use crate::support::managed_http::{IntentApiFixture, IntentReply};

    let check = |reply| {
        let server = IntentApiFixture::graph(vec![reply]);
        let output = output_failure(
            cli()
                .args(["load", "--mode", "overwrite", "--check", "--data"])
                .arg(fixture("test.jsonl"))
                .arg("--target")
                .fixture_target(&server.origin)
                .args(["--graph", "knowledge", "--json"]),
        );
        let requests = server.workflow_requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].method, "POST");
        assert_eq!(
            requests[0].path,
            "/graphs/knowledge/load/ndjson/check?branch=main&mode=overwrite"
        );
        server.assert_complete();
        parse_stdout_json(&output)
    };

    let refused = check(IntentReply::json(
        404,
        json!({
            "error":"no route matches the request path", "code":"not_found",
            "disposition":{"effects":"none","action":"fix"}
        }),
    ));
    assert_eq!(refused["code"], "not_found", "{refused}");
    assert_eq!(refused["http_status"], 404);
    assert_eq!(refused["disposition"]["effects"], "none");

    // Refuse to report a successful check when the reply indicates effects
    // or describes a different load.
    let checked = json!({
        "branch":"main", "base_branch":null, "branch_created":false,
        "mode":"overwrite", "nodes":[], "edges":[], "total_entities":0,
        "embedding_generation":null, "status":"checked", "commit":null
    });
    for (field, value) in [
        ("status", json!("published")),
        ("status", json!("nothing_published")),
        ("branch_created", json!(true)),
        ("indexes_not_current", json!([])),
        ("index_check_error", json!("load published")),
        ("branch", json!("other")),
        ("base_branch", json!("other")),
        ("mode", json!("replace")),
        (
            "commit",
            json!({
                "graph_commit_id":"head-load", "graph_branch":"main",
                "graph_manifest_version":7, "parent_commit_id":"before",
                "merged_parent_commit_id":null, "actor_id":"principal:alice",
                "created_at":12345, "published":true, "kind":"published", "root_commit_id":null
            }),
        ),
    ] {
        let mut report = checked.clone();
        report[field] = value;
        let refused = check(IntentReply::json(200, report));
        assert!(
            refused["error"]
                .as_str()
                .unwrap()
                .contains("invalid load check response"),
            "{field}: {refused}"
        );
        assert_eq!(
            refused["disposition"],
            json!({"effects":"unknown", "action":"reconcile"}),
            "{field}: {refused}"
        );
    }
}

#[test]
fn cleanup_against_non_local_scope_refuses_without_yes() {
    let bucket = crate::support::managed_http::IntentApiFixture::new(vec![]);
    let s3 = || {
        let mut command = cli();
        command.envs([
            ("AWS_REGION", "us-east-1"),
            ("AWS_ENDPOINT_URL_S3", bucket.origin.as_str()),
            ("AWS_ENDPOINT_URL", bucket.origin.as_str()),
            ("AWS_ENDPOINT", bucket.origin.as_str()),
        ]);
        command
    };
    // An inline S3 address reaches cleanup only as a cluster root with
    // --graph (#1163); a graph URI refuses before any storage I/O, with or
    // without either confirmation flag.
    for flags in [vec![], vec!["--confirm"], vec!["--confirm", "--yes"]] {
        let output = output_failure(
            s3().args([
                "cleanup",
                "--target",
                "s3://fake-bucket/g.omni",
                "--keep",
                "5",
                "--json",
            ])
            .args(flags),
        );
        let diagnostic = format!(
            "{}{}",
            stdout_string(&output),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            diagnostic.contains("cluster root; select its graph with --graph"),
            "{diagnostic}"
        );
    }

    // Invalid retention is diagnosed before either consent or cloud access.
    let refused = output_failure(s3().args([
        "cleanup",
        "--target",
        "s3://fake-bucket/g.omni",
        "--older-than",
        "invalid",
        "--confirm",
        "--json",
    ]));
    let diagnostic = format!(
        "{}{}",
        stdout_string(&refused),
        String::from_utf8_lossy(&refused.stderr)
    );
    assert!(
        diagnostic.contains("cluster root; select its graph with --graph")
            || diagnostic.contains("invalid duration 'invalid'"),
        "{diagnostic}"
    );
    assert!(
        bucket.requests().is_empty(),
        "consent must precede storage access"
    );
    bucket.assert_complete();
}

#[test]
fn cleanup_against_local_scope_executes_with_confirm() {
    // Local cleanup needs no --yes; --confirm alone executes (and echoes).
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);
    let before = parse_stdout_json(&output_success(
        cli()
            .args(["commit", "list"])
            .arg("--target")
            .arg(&graph)
            .arg("--json"),
    ));
    let version_before = manifest_dataset_version(&graph);
    for (flags, success, message) in [
        (vec!["--keep", "1"], true, "rerun with --confirm"),
        (
            vec!["--confirm"],
            false,
            "cleanup requires at least one of --keep or --older-than",
        ),
        (
            vec!["--older-than", "307445734561825861m"],
            false,
            "invalid duration '307445734561825861m'",
        ),
        (
            vec!["--older-than", "18446744073709551615s", "--confirm"],
            false,
            "earliest representable time",
        ),
        (
            vec!["--older-than", "invalid", "--confirm"],
            false,
            "invalid duration 'invalid'",
        ),
    ] {
        let confirmed = flags.contains(&"--confirm");
        let output = cli()
            .arg("cleanup")
            .arg("--target")
            .arg(&graph)
            .args(flags)
            .arg("--json")
            .output()
            .unwrap();
        assert_eq!(output.status.success(), success, "{output:?}");
        let diagnostic = if confirmed {
            let refusal = parse_stdout_json(&output);
            assert_eq!(refusal["disposition"]["effects"], "none", "{refusal}");
            refusal["error"].as_str().unwrap().to_owned()
        } else {
            assert!(output.stdout.is_empty());
            String::from_utf8(output.stderr).unwrap()
        };
        assert!(diagnostic.contains(message), "{diagnostic}");
        assert_eq!(manifest_dataset_version(&graph), version_before);
        let after = parse_stdout_json(&output_success(
            cli()
                .args(["commit", "list"])
                .arg("--target")
                .arg(&graph)
                .arg("--json"),
        ));
        assert_eq!(
            after, before,
            "preview or refusal must not remove retained history"
        );
    }
    let output = output_success(
        cli()
            .arg("cleanup")
            .arg("--keep")
            .arg("1")
            .arg("--confirm")
            .arg("--target")
            .arg(&graph)
            .arg("--json"),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(payload.get("tables").is_none());
    let datasets = payload["datasets"].as_array().unwrap();
    assert_eq!(datasets.len(), 4, "{payload}");
    assert!(
        datasets
            .iter()
            .all(|dataset| dataset["type_key"].is_string())
    );
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr.contains("(inline): direct graph "),
        "stderr: {stderr}"
    );

    let human = stdout_string(&output_success(
        cli()
            .arg("cleanup")
            .arg("--keep")
            .arg("1")
            .arg("--confirm")
            .arg("--target")
            .arg(&graph),
    ));
    assert!(human.contains("across 4 datasets"), "{human}");

    // Each direct invocation has a fresh writer identity. An explicit claim
    // belongs to the confirmed cleanup that takes it.
    let cleanup = |flags: &[&str]| {
        let mut command = cli();
        command
            .args(["cleanup", "--keep", "1", "--target"])
            .arg(&graph)
            .args(flags);
        command
    };
    output_success(&mut cleanup(&["--confirm", "--claim"]));
    let version = manifest_dataset_version(&graph);
    output_success(&mut cleanup(&[]));
    output_failure(&mut cleanup(&["--claim"]));
    let stale = output_failure(&mut cleanup(&["--confirm", "--json"]));
    assert_eq!(stale.status.code(), Some(1), "{stale:?}");
    let refusal = parse_stdout_json(&stale);
    assert_eq!(refusal["code"], "writer_fenced", "{refusal}");
    assert_eq!(refusal["writer_fenced"], json!({"current": 1}));
    assert_eq!(
        refusal["disposition"],
        json!({"effects": "none", "action": "refresh"})
    );
    assert_eq!(manifest_dataset_version(&graph), version);
    output_success(&mut cleanup(&["--confirm", "--claim"]));
    assert_eq!(manifest_dataset_version(&graph), version + 1);
}

#[test]
fn branch_merge_defaults_target_to_main() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);

    output_success(
        cli()
            .arg("branch")
            .arg("create")
            .arg("--target")
            .arg(&graph)
            .arg("--from")
            .arg("main")
            .arg("feature"),
    );

    let feature_data = temp.path().join("feature.jsonl");
    write_jsonl(
        &feature_data,
        r#"{"type":"Person","data":{"name":"Eve","age":29}}"#,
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
            .arg(&graph),
    );

    let merge_output = output_success(
        cli()
            .arg("branch")
            .arg("merge")
            .arg("--target")
            .arg(&graph)
            .arg("feature")
            .arg("--json"),
    );
    let merge_payload: Value = serde_json::from_slice(&merge_output.stdout).unwrap();
    assert_eq!(merge_payload["source"], "feature");
    assert_eq!(merge_payload["target"], "main");
    assert_eq!(merge_payload["outcome"], "fast_forward");
    let receipt = &merge_payload["commit"];
    assert!(receipt["graph_commit_id"].is_string(), "{merge_payload}");
    assert!(receipt["parent_commit_id"].is_string(), "{merge_payload}");
    assert!(
        receipt["merged_parent_commit_id"].is_string(),
        "{merge_payload}"
    );
    let persisted = parse_stdout_json(&output_success(
        cli()
            .args([
                "commit",
                "show",
                receipt["graph_commit_id"].as_str().unwrap(),
            ])
            .arg("--target")
            .arg(&graph)
            .arg("--json"),
    ));
    assert_eq!(*receipt, persisted);

    let snapshot_output = output_success(
        cli()
            .arg("snapshot")
            .arg("--target")
            .arg(&graph)
            .arg("--branch")
            .arg("main")
            .arg("--json"),
    );
    let snapshot: Value = serde_json::from_slice(&snapshot_output.stdout).unwrap();
    let person_entity_count = snapshot["datasets"]
        .as_array()
        .unwrap()
        .iter()
        .find(|dataset| dataset["entity_kind"] == "node" && dataset["type_name"] == "Person")
        .unwrap()["entity_count"]
        .as_u64()
        .unwrap();
    assert_eq!(person_entity_count, 5);
}

#[test]
fn remote_merge_requires_consistent_receipts_without_replay() {
    use crate::support::managed_http::{IntentApiFixture, IntentReply};
    use serde_json::json;

    for (source, target) in [
        (" ", "main"),
        ("review", "\t"),
        (" review ", "main"),
        ("review", " main "),
    ] {
        let server = IntentApiFixture::graph(vec![]);
        let output = output_failure(
            cli()
                .args(["--target"])
                .fixture_target(&server.origin)
                .args([
                    "--graph",
                    "knowledge",
                    "branch",
                    "merge",
                    source,
                    "--into",
                    target,
                ]),
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("has leading or trailing whitespace")
                || stderr.contains("contains a control character"),
            "{output:?}"
        );
        assert!(server.requests().is_empty());
        server.assert_complete();
    }

    let commit = json!({
        "graph_commit_id": "merge-a", "graph_manifest_version": 9,
        "graph_branch": null, "parent_commit_id": "target-before",
        "merged_parent_commit_id": "source-before", "actor_id": "alice",
        "created_at": 1234567, "published": true, "kind": "published", "root_commit_id": null
    });
    let mut matrix = Vec::new();
    for statement in [false, true] {
        let mut cases = vec![
            ("fast_forward", Some(commit.clone()), true),
            ("merged", Some(commit.clone()), true),
            ("already_up_to_date", Some(Value::Null), true),
            ("fast_forward", None, false),
            ("merged", Some(Value::Null), false),
            ("already_up_to_date", None, false),
            ("already_up_to_date", Some(commit.clone()), false),
        ];
        for (field, value) in [
            ("graph_branch", json!("other")),
            ("graph_commit_id", json!("")),
            ("graph_manifest_version", json!(0)),
            ("parent_commit_id", Value::Null),
            ("merged_parent_commit_id", Value::Null),
            ("actor_id", json!("somebody-else")),
            ("kind", json!("unpublished")),
        ] {
            let mut bad_commit = commit.clone();
            bad_commit[field] = value;
            cases.push(("merged", Some(bad_commit), false));
        }
        for (outcome, receipt, valid) in cases {
            matrix.push((statement, outcome, receipt, valid));
        }
    }
    for_each_concurrently(
        matrix,
        CASE_WORKERS,
        |(statement, outcome, receipt, valid)| {
            let mut body = if statement {
                json!({"branch":"main", "query_name":"branch merge",
                    "affected_nodes":0, "affected_edges":0, "actor_id":"alice",
                    "outcome":{"kind":"merged", "source":"review", "target":"main", "merge":outcome}})
            } else {
                json!({"source":"review", "target":"main", "outcome":outcome, "actor_id":"alice"})
            };
            if let Some(receipt) = receipt {
                body["commit"] = receipt;
            }
            let server = IntentApiFixture::graph(vec![IntentReply::json(200, body.clone())]);
            let mut command = cli();
            command
                .args(["--target"])
                .fixture_target(&server.origin)
                .args(["--graph", "knowledge"]);
            if statement {
                command.args(["mutate", "-e", "branch merge review into main", "--json"]);
            } else {
                command.args(["branch", "merge", "review", "--json"]);
            }
            let output = command.output().unwrap();
            assert_eq!(
                output.status.code(),
                // A receipt that contradicts the request leaves effects unknown.
                Some(if valid { 0 } else { 2 }),
                "{body}: {output:?}"
            );
            if valid {
                assert_eq!(parse_stdout_json(&output), body);
            } else {
                assert!(
                    !stdout_string(&output).contains("graph_commit_id"),
                    "invalid receipt reported as success: {output:?}"
                );
            }
            server.assert_complete();
            let requests = server.workflow_requests();
            assert_eq!(
                requests.len(),
                1,
                "a protocol failure must not replay the merge"
            );
            assert_eq!(requests[0].method, "POST");
            if !statement {
                assert_eq!(requests[0].body["source"], "review");
                assert_eq!(requests[0].body["target"], "main");
            }
        },
    );

    // Optional deletion has its own required result. An old alias or missing
    // structured failure cannot turn an incomplete response into success.
    let deletions = vec![
        (Some(true), None, None, true),
        (
            Some(false),
            Some(json!({"error":"deletion denied", "code":"forbidden"})),
            None,
            true,
        ),
        (None, None, None, false),
        (Some(false), None, None, false),
        (Some(false), None, Some("deletion denied"), false),
        (
            Some(true),
            Some(json!({"error":"deletion denied"})),
            None,
            false,
        ),
    ];
    for_each_concurrently(
        deletions,
        CASE_WORKERS,
        |(deleted, details, legacy, valid)| {
            let mut body = json!({"source":"review", "target":"main", "outcome":"merged",
            "actor_id":"alice", "commit":commit});
            if let Some(deleted) = deleted {
                body["branch_deleted"] = json!(deleted);
            }
            if let Some(details) = details {
                body["branch_delete_error_details"] = details;
            }
            if let Some(legacy) = legacy {
                body["branch_delete_error"] = json!(legacy);
            }
            let server = IntentApiFixture::graph(vec![IntentReply::json(200, body.clone())]);
            let output = cli()
                .args(["--target"])
                .fixture_target(&server.origin)
                .args([
                    "--graph",
                    "knowledge",
                    "branch",
                    "merge",
                    "review",
                    "--into",
                    "main",
                    "--delete-branch",
                    "--json",
                ])
                .output()
                .unwrap();
            assert_eq!(
                output.status.code(),
                // A receipt that contradicts the request leaves effects unknown.
                Some(if valid { 0 } else { 2 }),
                "{body}: {output:?}"
            );
            if valid {
                let mut shown = body.clone();
                if let Some(commit) = shown.get_mut("commit").filter(|commit| commit.is_object()) {
                    commit["published"] = json!(true);
                    commit["kind"] = json!("published");
                    commit["root_commit_id"] = json!(null);
                }
                assert_eq!(parse_stdout_json(&output), shown);
            }
            server.assert_complete();
            assert_eq!(server.workflow_requests().len(), 1);
        },
    );
}

#[test]
fn branch_merge_supports_explicit_target() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);

    output_success(
        cli()
            .arg("branch")
            .arg("create")
            .arg("--target")
            .arg(&graph)
            .arg("--from")
            .arg("main")
            .arg("feature"),
    );
    output_success(
        cli()
            .arg("branch")
            .arg("create")
            .arg("--target")
            .arg(&graph)
            .arg("--from")
            .arg("main")
            .arg("experiment"),
    );

    let feature_data = temp.path().join("feature-explicit.jsonl");
    write_jsonl(
        &feature_data,
        r#"{"type":"Person","data":{"name":"Frank","age":41}}"#,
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
            .arg(&graph),
    );

    let merge_output = output_success(
        cli()
            .arg("branch")
            .arg("merge")
            .arg("--target")
            .arg(&graph)
            .arg("feature")
            .arg("--into")
            .arg("experiment")
            .arg("--json"),
    );
    let merge_payload: Value = serde_json::from_slice(&merge_output.stdout).unwrap();
    assert_eq!(merge_payload["target"], "experiment");
    assert_eq!(merge_payload["outcome"], "fast_forward");
}

#[test]
fn branch_merge_delete_branch_retires_parent_with_live_child() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);

    output_success(
        cli()
            .arg("branch")
            .arg("create")
            .arg("--target")
            .arg(&graph)
            .arg("--from")
            .arg("main")
            .arg("feature"),
    );
    let feature_data = temp.path().join("feature-delete.jsonl");
    write_jsonl(
        &feature_data,
        r#"{"type":"Person","data":{"name":"Gwen","age":35}}"#,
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
            .arg(&graph),
    );

    output_success(
        cli()
            .arg("branch")
            .arg("create")
            .arg("--target")
            .arg(&graph)
            .arg("--from")
            .arg("feature")
            .arg("feature-child"),
    );

    let merge_output = output_success(
        cli()
            .arg("branch")
            .arg("merge")
            .arg("--target")
            .arg(&graph)
            .arg("feature")
            .arg("--delete-branch")
            .arg("--json"),
    );
    let merge_payload: Value = serde_json::from_slice(&merge_output.stdout).unwrap();
    assert_eq!(merge_payload["outcome"], "fast_forward");
    assert_eq!(merge_payload["branch_deleted"], true);
    assert!(merge_payload.get("branch_delete_error").is_none());
    assert!(merge_payload.get("branch_delete_error_details").is_none());
    assert!(merge_payload["commit"]["graph_commit_id"].is_string());

    let list_output = output_success(
        cli()
            .arg("branch")
            .arg("list")
            .arg("--target")
            .arg(&graph)
            .arg("--json"),
    );
    let list_payload: Value = serde_json::from_slice(&list_output.stdout).unwrap();
    assert_eq!(
        list_payload["branches"],
        serde_json::json!(["feature-child", "main"])
    );
}

#[test]
fn branch_merge_delete_branch_refusal_warns_and_exits_zero() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);

    output_success(
        cli()
            .arg("branch")
            .arg("create")
            .arg("--target")
            .arg(&graph)
            .arg("--from")
            .arg("main")
            .arg("feature"),
    );

    let merge_output = output_success(
        cli()
            .arg("branch")
            .arg("merge")
            .arg("--target")
            .arg(&graph)
            .arg("main")
            .arg("--into")
            .arg("feature")
            .arg("--delete-branch")
            .arg("--json"),
    );
    let merge_payload: Value = serde_json::from_slice(&merge_output.stdout).unwrap();
    assert_eq!(merge_payload["outcome"], "already_up_to_date");
    assert_eq!(merge_payload["branch_deleted"], false);
    assert!(merge_payload.get("branch_delete_error").is_none());
    assert!(merge_payload["branch_delete_error_details"]["code"].is_string());
    assert_eq!(merge_payload.get("commit"), Some(&Value::Null));
    assert!(
        merge_payload["branch_delete_error_details"]["error"]
            .as_str()
            .unwrap()
            .contains("cannot delete branch 'main'")
    );
    let stderr = String::from_utf8_lossy(&merge_output.stderr);
    assert!(stderr.contains("could not delete branch 'main'"));

    let list_output = output_success(
        cli()
            .arg("branch")
            .arg("list")
            .arg("--target")
            .arg(&graph)
            .arg("--json"),
    );
    let list_payload: Value = serde_json::from_slice(&list_output.stdout).unwrap();
    assert_eq!(
        list_payload["branches"],
        serde_json::json!(["feature", "main"])
    );
}

#[test]
fn snapshot_json_returns_graph_version_and_datasets() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);

    let output = output_success(
        cli()
            .arg("snapshot")
            .arg("--target")
            .arg(&graph)
            .arg("--json"),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();

    assert_eq!(payload["graph_branch"], "main");
    assert!(payload.get("branch").is_none());
    assert!(payload.get("manifest_version").is_none());
    assert!(payload.get("tables").is_none());
    assert_eq!(
        payload["graph_manifest_version"].as_u64().unwrap(),
        manifest_dataset_version(&graph)
    );
    assert_eq!(
        payload["internal_schema_version"].as_u64().unwrap(),
        u64::from(omnigraph::db::manifest::INTERNAL_MANIFEST_SCHEMA_VERSION)
    );
    let datasets = payload["datasets"].as_array().unwrap();
    assert!(datasets.len() >= 4);
    let person = datasets
        .iter()
        .find(|dataset| dataset["entity_kind"] == "node" && dataset["type_name"] == "Person")
        .unwrap();
    assert!(person["dataset_path"].as_str().is_some());
    assert!(person["published_dataset_version"].is_number());
    assert!(
        person["native_dataset_branch"].is_null() || person["native_dataset_branch"].is_string()
    );
    assert_eq!(person["entity_count"], 4);
}

#[test]
fn snapshot_resolves_uri_from_store_scope() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);

    let output = output_success(
        cli()
            .arg("snapshot")
            .arg("--target")
            .arg(&graph)
            .arg("--json"),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(payload["graph_branch"], "main");
}

#[test]
fn snapshot_human_output_uses_graph_and_dataset_vocabulary() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);

    let output = output_success(cli().arg("snapshot").arg("--target").arg(&graph));
    let stdout = stdout_string(&output);

    assert!(stdout.contains("graph_branch: main"));
    assert!(stdout.contains("graph_manifest_version:"));
    assert!(stdout.contains(&format!(
        "internal_schema_version: {}",
        omnigraph::db::manifest::INTERNAL_MANIFEST_SCHEMA_VERSION
    )));
    assert!(stdout.contains("node type 'Person' published_dataset_version="));
    assert!(stdout.contains("edge type 'Knows' published_dataset_version="));
    assert!(stdout.contains("native_dataset_branch="));
    assert!(stdout.contains("entities="));
    assert!(!stdout.contains("node:Person"));
}

#[test]
fn commit_show_accepts_long_uri_flag() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);

    let list = output_success(
        cli()
            .arg("commit")
            .arg("list")
            .arg("--target")
            .arg(&graph)
            .arg("--json"),
    );
    let list_payload: Value = serde_json::from_slice(&list.stdout).unwrap();
    let commit_id = list_payload["commits"][0]["graph_commit_id"]
        .as_str()
        .unwrap()
        .to_string();

    let list_human = stdout_string(&output_success(
        cli().arg("commit").arg("list").arg("--target").arg(&graph),
    ));
    assert!(list_human.contains("graph_branch="), "{list_human}");
    assert!(
        list_human.contains("graph_manifest_version="),
        "{list_human}"
    );
    assert!(!list_human.contains(" branch="), "{list_human}");

    let output = output_success(
        cli()
            .arg("commit")
            .arg("show")
            .arg("--target")
            .arg(&graph)
            .arg(&commit_id)
            .arg("--json"),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();

    assert_eq!(payload["graph_commit_id"], commit_id);
    assert!(payload["graph_manifest_version"].as_u64().unwrap() >= 1);
    assert!(payload.get("manifest_branch").is_none());
    assert!(payload.get("manifest_version").is_none());

    let human = stdout_string(&output_success(
        cli()
            .arg("commit")
            .arg("show")
            .arg("--target")
            .arg(&graph)
            .arg(&commit_id),
    ));
    assert!(human.contains("graph_branch:"));
    assert!(human.contains("graph_manifest_version:"));
    assert!(!human.contains("manifest_branch:"));
}

/// A root that holds no graph (a typo, or a graph not yet initialized) is
/// refused as not found before anything is written. A data write reports
/// effects none and exits 1 like any refusal that did not start, not an
/// unknown outcome to reconcile, and a read names it the same way. Nothing is
/// created at the root.
#[test]
fn cli_refuses_a_missing_graph_as_not_found_before_any_write() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    let data = fixture("test.jsonl");
    let schema = fixture("test.pg");

    let output = output_failure(cli().arg("snapshot").arg("--target").arg(&graph));
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("no graph at"), "{stderr}");

    let commands: [(&str, Vec<&std::ffi::OsStr>); 5] = [
        (
            "load",
            vec![
                "load".as_ref(),
                "--mode".as_ref(),
                "insert".as_ref(),
                "--data".as_ref(),
                data.as_os_str(),
            ],
        ),
        (
            "mutate",
            vec![
                "mutate".as_ref(),
                "-e".as_ref(),
                "query q() { insert Person { name: \"a\" } }".as_ref(),
            ],
        ),
        (
            "branch create",
            vec!["branch".as_ref(), "create".as_ref(), "feature".as_ref()],
        ),
        (
            "schema apply",
            vec![
                "schema".as_ref(),
                "apply".as_ref(),
                "--schema".as_ref(),
                schema.as_os_str(),
            ],
        ),
        (
            "query",
            vec![
                "query".as_ref(),
                "-e".as_ref(),
                "query q() { match { $p: Person } return { $p.name } }".as_ref(),
            ],
        ),
    ];
    for (command, args) in commands {
        let output = cli()
            .args(args)
            .arg("--json")
            .arg("--target")
            .arg(&graph)
            .output()
            .unwrap();
        let refused = parse_stdout_json(&output);
        assert_eq!(refused["code"], "not_found", "{command}: {refused}");
        assert!(
            refused["error"].as_str().unwrap().contains("no graph at"),
            "{command}: {refused}"
        );
        assert_eq!(
            refused["disposition"],
            json!({"effects": "none", "action": "fix"}),
            "{command}: {refused}"
        );
        assert_eq!(output.status.code(), Some(1), "{command}: {refused}");
        assert!(!graph.exists(), "{command} created {}", graph.display());
    }
}

/// Under `--base`, building read-through storage writes a new clone root's
/// `__clone/created` marker before the engine opens the graph. When the base
/// holds no graph, the open's not-found refusal covers the open alone: the
/// marker stays, so the command does not report effects none. Once the root
/// holds the marker, the same refusal writes nothing and reports effects none.
#[test]
fn cli_does_not_report_no_effects_after_writing_a_clone_marker() {
    let temp = tempdir().unwrap();
    let base = temp.path().join("base");
    fs::create_dir(&base).unwrap();
    let clone = temp.path().join("clone.omni");
    let marker = clone.join("__clone").join("created");
    let branch_create = || {
        cli()
            .args(["branch", "create", "feature", "--json", "--target"])
            .arg(&clone)
            .arg("--base")
            .arg(&base)
            .output()
            .unwrap()
    };

    let output = branch_create();
    let refused = parse_stdout_json(&output);
    assert_eq!(refused["code"], "not_found", "{refused}");
    assert_eq!(
        refused["disposition"],
        json!({"effects": "unknown", "action": "reconcile"}),
        "{refused}"
    );
    assert_eq!(output.status.code(), Some(2), "{refused}");
    assert!(marker.exists(), "{}", marker.display());

    let output = branch_create();
    let refused = parse_stdout_json(&output);
    assert_eq!(refused["code"], "not_found", "{refused}");
    assert_eq!(
        refused["disposition"],
        json!({"effects": "none", "action": "fix"}),
        "{refused}"
    );
    assert_eq!(output.status.code(), Some(1), "{refused}");
    assert_eq!(fs::read_dir(&clone).unwrap().count(), 1);
}

#[test]
fn cli_fails_for_missing_schema_or_data_file() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    let missing_schema = temp.path().join("missing.pg");
    let missing_data = temp.path().join("missing.jsonl");

    let init_output = output_failure(
        cli()
            .arg("init")
            .arg("--schema")
            .arg(&missing_schema)
            .arg(&graph),
    );
    assert!(
        String::from_utf8(init_output.stderr)
            .unwrap()
            .contains("No such file")
    );

    init_graph(&graph);
    let before = parse_stdout_json(&output_success(
        cli()
            .args(["commit", "list"])
            .arg("--target")
            .arg(&graph)
            .arg("--json"),
    ));
    let load_output = output_failure(
        cli()
            .arg("load")
            .arg("--mode")
            .arg("overwrite")
            .arg("--data")
            .arg(&missing_data)
            .arg("--json")
            .arg("--target")
            .arg(&graph),
    );
    let refused = parse_stdout_json(&load_output);
    assert!(
        refused["error"].as_str().unwrap().contains("No such file"),
        "{refused}"
    );
    assert_eq!(
        refused["disposition"],
        json!({"effects":"none", "action":"refresh"}),
        "embedded load reads --data before it opens storage"
    );
    let after = parse_stdout_json(&output_success(
        cli()
            .args(["commit", "list"])
            .arg("--target")
            .arg(&graph)
            .arg("--json"),
    ));
    assert_eq!(after, before, "missing input must not publish a load");

    for (settings, expected) in [
        (None, "No such file"),
        (
            Some("merge_lineage=off"),
            "load takes --set only on an embedded store",
        ),
    ] {
        let server = crate::support::managed_http::IntentApiFixture::graph(vec![]);
        let mut command = cli();
        command
            .args(["load", "--mode", "insert", "--data"])
            .arg(&missing_data)
            .args(["--target"])
            .fixture_target(&server.origin)
            .args(["--graph", "knowledge", "--json"]);
        if let Some(settings) = settings {
            command.args(["--set", settings]);
        }
        let refused = parse_stdout_json(&output_failure(&mut command));
        assert!(
            refused["error"].as_str().unwrap().contains(expected),
            "{settings:?}: {refused}"
        );
        assert_eq!(
            refused["disposition"],
            json!({"effects":"none", "action":"refresh"}),
            "served load validates settings and reads --data before HTTP"
        );
        assert!(server.requests().is_empty());
        server.assert_complete();
    }
}

#[test]
fn cli_fails_for_invalid_merge_requests() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    load_fixture(&graph);

    let missing_branch = output_failure(
        cli()
            .arg("branch")
            .arg("merge")
            .arg("--target")
            .arg(&graph)
            .arg("missing"),
    );
    let missing_branch_stderr = String::from_utf8(missing_branch.stderr).unwrap();
    assert!(
        missing_branch_stderr.contains("missing")
            || missing_branch_stderr.contains("head commit")
            || missing_branch_stderr.contains("not found")
    );

    let same_branch = output_failure(
        cli()
            .arg("branch")
            .arg("merge")
            .arg("--target")
            .arg(&graph)
            .arg("main")
            .arg("--into")
            .arg("main"),
    );
    assert!(
        String::from_utf8(same_branch.stderr)
            .unwrap()
            .contains("distinct source and target")
    );
}

fn target_home() -> tempfile::TempDir {
    let home = tempdir().unwrap();
    fs::write(home.path().join("config.yaml"),
        "version: 1\ndefaults:\n  target: staging\ntargets:\n  staging:\n    kind: server\n    endpoint: https://graph.example.com\n    auth:\n      provider: token\n      source:\n        env: OMNIGRAPH_TOKEN_PROD\n    default_graph: kb\n  localdev:\n    kind: direct\n    scope: graph\n    uri: file:///data/dev.omni\n").unwrap();
    home
}

#[test]
fn target_list_names_each_binding_offline() {
    let home = target_home();
    let output = output_success(
        cli()
            .env("OMNIGRAPH_HOME", home.path())
            .args(["target", "list"]),
    );
    let stdout = stdout_string(&output);
    assert!(stdout.contains("staging\tserver"), "{stdout}");
    assert!(stdout.contains("localdev\tdirect"), "{stdout}");
    assert!(only_target_report(&output));
}

#[test]
fn target_list_and_inspect_have_the_same_versioned_binding() {
    let home = target_home();
    let list = parse_stdout_json(&output_success(
        cli()
            .env("OMNIGRAPH_HOME", home.path())
            .args(["target", "list", "--json"]),
    ));
    let local = &list["localdev"];
    let shown = parse_stdout_json(&output_success(
        cli().env("OMNIGRAPH_HOME", home.path()).args([
            "target",
            "inspect",
            "localdev",
            "--resolved",
            "--json",
        ]),
    ));
    assert_eq!(shown["target"]["kind"], "direct");
    assert_eq!(shown["target"]["scope"], "graph");
    assert_eq!(shown["target"]["uri"], "file:///data/dev.omni");
    assert_eq!(&shown["target"], local);
    assert_eq!(shown["identity"]["status"], "unknown");
    let server = parse_stdout_json(&output_success(
        cli()
            .env("OMNIGRAPH_HOME", home.path())
            .args(["target", "inspect", "staging", "--json"]),
    ));
    assert_eq!(
        server,
        json!({"name": "staging", "target": list["staging"]})
    );
    let missing = output_failure(
        cli()
            .env("OMNIGRAPH_HOME", home.path())
            .args(["target", "inspect", "missing"]),
    );
    assert!(String::from_utf8_lossy(&missing.stderr).contains("unknown target"));
}

/// What the stand-in platform says about Studio.
#[cfg(unix)]
#[derive(Clone, Copy, PartialEq)]
enum StandInStudio {
    /// `open` finds Studio, and `xdg-mime` names its desktop entry, whose
    /// `Exec` runs the `studio-handler` stand-in.
    Installed,
    /// `open` finds no Studio, and `xdg-mime` names no handler.
    Absent,
    /// `open` finds no Studio, and `xdg-mime` names a desktop entry that no
    /// applications directory holds.
    Unresolved,
}

/// Stand-ins on `PATH` for the platform's link openers and what they could
/// fall back to: `open` on macOS; `xdg-mime`, the `studio-handler` Studio's
/// desktop entry runs, and `xdg-open` and `www-browser` elsewhere. The
/// desktop entry lives in its own `XDG_DATA_HOME`, and `XDG_DATA_DIRS`
/// names an empty directory, so the host's entries never take part. Each
/// stand-in records its argv in `log`, one tab-separated line per run;
/// nothing is opened.
#[cfg(unix)]
struct FakeOpeners {
    dir: tempfile::TempDir,
    log: std::path::PathBuf,
}

#[cfg(unix)]
impl FakeOpeners {
    fn new(studio: StandInStudio) -> Self {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempdir().unwrap();
        let log = dir.path().join("calls.log");
        // Shell builtins only: `PATH` holds nothing but these scripts.
        let record = r#"{ printf '%s' "${0##*/}"; for arg in "$@"; do printf '\t%s' "$arg"; done; printf '\n'; } >> "$STUDIO_OPENER_LOG""#;
        let installed = studio == StandInStudio::Installed;
        for (name, answer) in [
            ("open", if installed { "exit 0" } else { "exit 1" }),
            (
                "xdg-mime",
                if studio == StandInStudio::Absent {
                    "exit 0"
                } else {
                    "printf 'omnigraph-studio.desktop\\n'"
                },
            ),
            ("studio-handler", "exit 0"),
            // A generic opener and a browser that would report success.
            ("xdg-open", "exit 0"),
            ("www-browser", "exit 0"),
        ] {
            let path = dir.path().join(name);
            fs::write(&path, format!("#!/bin/sh\n{record}\n{answer}\n")).unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
            // A platform may hold a new executable's first run for a malware
            // scan longer than the opener waits; run each once, unbounded and
            // unrecorded, so the opener sees how it answers.
            std::process::Command::new(&path)
                .env("STUDIO_OPENER_LOG", "/dev/null")
                .stdout(std::process::Stdio::null())
                .status()
                .unwrap();
        }
        let applications = dir.path().join("data/applications");
        fs::create_dir_all(&applications).unwrap();
        if installed {
            fs::write(
                applications.join("omnigraph-studio.desktop"),
                format!(
                    "[Desktop Entry]\nType=Application\nName=OmniGraph Studio\n\
                     Exec=\"{}\" --from-desktop %u\nMimeType=x-scheme-handler/omnigraph-studio;\n",
                    dir.path().join("studio-handler").display()
                ),
            )
            .unwrap();
        }
        Self { dir, log }
    }

    fn studio(&self, home: &std::path::Path, args: &[&str]) -> Command {
        let mut command = cli();
        command
            .env("OMNIGRAPH_HOME", home)
            .env("PATH", self.dir.path())
            .env("XDG_DATA_HOME", self.dir.path().join("data"))
            .env("XDG_DATA_DIRS", self.dir.path().join("no-system-data"))
            .env("STUDIO_OPENER_LOG", &self.log)
            .env_remove("OMNIGRAPH_STAGING_TOKEN")
            .env_remove("DISPLAY")
            .env_remove("WAYLAND_DISPLAY")
            .env_remove("XDG_CURRENT_DESKTOP")
            .env_remove("BROWSER")
            .arg("studio")
            .args(args);
        command
    }

    /// Each recorded run's argv, and forget them. The opener stops waiting
    /// for a handler that keeps running, so a slow stand-in may still be
    /// recording when `studio` exits: wait for `expected` runs, then read.
    fn take_calls(&self, expected: usize) -> Vec<Vec<String>> {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        let read = || fs::read_to_string(&self.log).unwrap_or_default();
        while read().lines().count() < expected && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        let calls = read();
        let _ = fs::remove_file(&self.log);
        calls
            .lines()
            .map(|line| line.split('\t').map(str::to_owned).collect())
            .collect()
    }
}

/// `studio` reads a server or managed target offline and hands the platform
/// one link, which names the graph (`--graph`, else the target's
/// `default_graph`) by its address: a server's endpoint, or a managed
/// target's control plane, organization, cluster and incarnation. It reads no
/// credential. On other Unix desktops the link goes to the program Studio's
/// registered desktop entry runs, never to `xdg-open`, so a browser on `PATH`
/// cannot stand in for Studio. Without anything that opens Studio's links it
/// prints the link and refuses with `studio_unavailable`. A direct target,
/// and a target with no graph to name, refuse before the platform is asked
/// or any endpoint contacted.
#[cfg(unix)]
#[test]
fn studio_opens_a_graph_of_a_server_or_managed_target_by_its_address() {
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    probe.set_nonblocking(true).unwrap();
    let endpoint = format!("https://{}", probe.local_addr().unwrap());
    let encoded = |url: &str| url.replace(':', "%3A").replace('/', "%2F");
    let temp = tempdir().unwrap();
    let absent = temp.path().join("absent");
    // The profile's and the server's CA files do not exist: the command sends
    // no request, so it reads no transport.
    let ca = absent.join("ca.pem");
    let ca = ca.display();
    let document = format!(
        "version: 1\nprofiles:\n  work: {{api: '{endpoint}', organization_id: org, auth: {{provider: omnigraph}}, \
         transport: {{tls: {{ca: {{mode: append, file: '{ca}'}}}}}}}}\n\
         targets:\n  staging:\n    kind: server\n    endpoint: '{endpoint}/graph'\n    \
         auth: {{provider: token, source: {{env: OMNIGRAPH_STAGING_TOKEN}}}}\n    default_graph: knowledge\n    \
         transport: {{tls: {{ca: {{mode: replace, file: '{ca}'}}}}}}\n  \
         long:\n    kind: server\n    endpoint: 'https://graph.example/{long}'\n    auth: {{provider: anonymous}}\n    \
         default_graph: notes\n  \
         local:\n    kind: server\n    endpoint: 'http://127.0.0.1:9'\n    auth: {{provider: anonymous}}\n  \
         scratch:\n    kind: direct\n    scope: graph\n    uri: 'file://{graph}'\n  \
         managed:\n    kind: managed\n    profile: work\n    cluster_id: c\n    cluster_incarnation: i\n    \
         endpoint: '{endpoint}/data'\n    default_graph: knowledge\n  \
         control:\n    kind: managed\n    profile: work\n    cluster_id: c2\n    cluster_incarnation: i2\n",
        graph = absent.join("graph.omni").display(),
        long = "a".repeat(omnigraph_config::STUDIO_LINK_MAX),
    );
    let home = tempdir().unwrap();
    fs::write(home.path().join("config.yaml"), &document).unwrap();
    let home = home.path();
    let opened = |openers: &FakeOpeners, link: &str| {
        let expected: Vec<Vec<String>> = if cfg!(target_os = "macos") {
            vec![vec![
                "open".into(),
                "-b".into(),
                "com.modernrelay.omnigraph-studio".into(),
                link.into(),
            ]]
        } else {
            vec![
                vec![
                    "xdg-mime".into(),
                    "query".into(),
                    "default".into(),
                    "x-scheme-handler/omnigraph-studio".into(),
                ],
                vec![
                    "studio-handler".into(),
                    "--from-desktop".into(),
                    link.into(),
                ],
            ]
        };
        assert_eq!(openers.take_calls(expected.len()), expected);
    };

    let installed = FakeOpeners::new(StandInStudio::Installed);
    let staging = format!(
        "omnigraph-studio://graph?server={}&graph=knowledge",
        encoded(&format!("{endpoint}/graph"))
    );
    let managed = format!(
        "omnigraph-studio://graph?api={}&organization=org&cluster=c&incarnation=i&graph=notes",
        encoded(&endpoint)
    );
    for (args, target, graph, link) in [
        (
            vec!["--target", "staging"],
            "staging",
            "knowledge",
            &staging,
        ),
        (
            vec!["--target", "managed", "--graph", "notes"],
            "managed",
            "notes",
            &managed,
        ),
    ] {
        let report = parse_stdout_json(&output_success(
            &mut installed.studio(home, &[args.as_slice(), &["--json"]].concat()),
        ));
        assert_eq!(
            report,
            json!({"protocol": 2, "target": target, "graph": graph, "link": link})
        );
        opened(&installed, link);
    }
    // Without --json the link is the only line on stdout.
    let output =
        output_success(&mut installed.studio(home, &["--target", "local", "--graph", "notes"]));
    let link = "omnigraph-studio://graph?server=http%3A%2F%2F127.0.0.1%3A9&graph=notes";
    assert_eq!(stdout_string(&output), format!("{link}\n"));
    opened(&installed, link);

    // Without Studio the link is still printed, and nothing else is run. A
    // handler named without a desktop entry to run leaves the generic opener
    // and the browser on `PATH` unrun: neither can make the command succeed.
    for studio in [StandInStudio::Absent, StandInStudio::Unresolved] {
        let missing = FakeOpeners::new(studio);
        let output = missing
            .studio(home, &["--target", "staging", "--json"])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        let refusal = parse_stdout_json(&output);
        assert_eq!(refusal["code"], "studio_unavailable");
        assert_eq!(
            refusal["install"],
            "https://github.com/ModernRelay/omnigraph-studio/releases"
        );
        assert_eq!(refusal["link"], staging.as_str());
        let calls = missing.take_calls(1);
        let asked = if cfg!(target_os = "macos") {
            "open"
        } else {
            "xdg-mime"
        };
        assert_eq!(calls.len(), 1, "{calls:?}");
        assert_eq!(calls[0][0], asked);
        if studio == StandInStudio::Unresolved && !cfg!(target_os = "macos") {
            let error = refusal["error"].as_str().unwrap();
            assert!(error.contains("in no applications directory"), "{error}");
        }
    }

    let inline = absent.join("inline.omni");
    for (target, code) in [
        // A link longer than Studio reads is refused before any opener runs.
        ("long", "target_incompatible"),
        ("scratch", "target_kind_unsupported"),
        (inline.to_str().unwrap(), "target_kind_unsupported"),
        ("local", "graph_required"),
        ("control", "graph_required"),
    ] {
        let output = installed
            .studio(home, &["--target", target, "--json"])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2), "{target}: {output:?}");
        assert_eq!(parse_stdout_json(&output)["code"], code, "{target}");
        assert!(installed.take_calls(0).is_empty(), "{target}");
    }
    assert!(!absent.exists(), "a direct target's storage was touched");
    assert!(probe.accept().is_err(), "an endpoint was contacted");
}

/// `access` says what the caller may do at a target. A cluster graph's
/// applied policy decides for the declared actor, whether a root target with
/// `--graph` or the graph's own store is addressed; a standalone graph
/// without a policy allows everything once it opens; a store that holds no
/// graph refuses, a damaged one keeps its own failure; a server target
/// answers through its access route with the target's token, `--as` riding
/// as the actor assertion; managed targets use the same route with an issued
/// identity, and catalogue access refuses before any I/O.
#[test]
fn access_reports_what_the_caller_may_do_at_a_target() {
    use crate::support::managed_http::{IntentApiFixture, IntentReply};

    let actions = |report: &Value, key: &str| -> Vec<String> {
        report[key]
            .as_array()
            .unwrap_or_else(|| panic!("{key}: {report}"))
            .iter()
            .map(|action| action.as_str().unwrap().to_string())
            .collect()
    };

    // A cluster graph through a root target: its applied policy decides for
    // the declared actor.
    let policy = [
        POLICY_YAML,
        r#"
  - id: team-transfers
    allow:
      actors: {group: team}
      actions: [branch_create, branch_merge]
      branch_scope: protected
      target_branch_scope: unprotected
"#,
    ]
    .concat();
    let cluster = converged_loaded_cluster("knowledge", Some(&policy));
    let access = |actor: Option<&str>, branch: &str, target: Option<&str>| -> Value {
        let mut command = cli();
        command
            .arg("access")
            .arg("--target")
            .arg(cluster.path())
            .args(["--graph", "knowledge", "--branch", branch, "--json"]);
        if let Some(actor) = actor {
            command.args(["--as", actor]);
        }
        if let Some(target) = target {
            command.args(["--target-branch", target]);
        }
        parse_stdout_json(&output_success(&mut command))
    };
    // Contract E6. A rule constraining both ends grants only that pair
    // of classes and never appears as graph-wide access.
    for (source, target, allowed) in [
        ("main", "review", true),
        ("feature", "review", false),
        ("main", "main", false),
        ("review", "main", false),
    ] {
        let report = access(Some("act-bruno"), source, Some(target));
        for action in ["branch_create", "branch_merge"] {
            let action = action.to_string();
            assert_eq!(
                actions(&report, "actions").contains(&action),
                allowed,
                "{report}"
            );
            assert!(
                !actions(&report, "graph_wide").contains(&action),
                "{report}"
            );
        }
    }
    let decide = |actor: Option<&str>, branch: &str| access(actor, branch, None);
    let feature = decide(Some("act-bruno"), "feature");
    assert_eq!(feature["protocol"], 2, "{feature}");
    assert_eq!(feature["source"], "direct", "{feature}");
    assert_eq!(feature["graph_id"], "knowledge");
    assert_eq!(feature["actor_id"], "act-bruno");
    assert!(
        actions(&feature, "actions").contains(&"change".to_string()),
        "{feature}"
    );
    let main = decide(Some("act-bruno"), "main");
    assert!(
        actions(&main, "actions").contains(&"read".to_string()),
        "{main}"
    );
    assert!(
        !actions(&main, "actions").contains(&"change".to_string()),
        "{main}"
    );
    let nobody = decide(None, "feature");
    assert!(actions(&nobody, "graph_wide").is_empty(), "{nobody}");
    assert!(actions(&nobody, "actions").is_empty(), "{nobody}");
    // A graph the cluster does not apply has no policy to read, so access
    // refuses rather than report every action allowed.
    let unknown = output_failure(
        cli()
            .arg("access")
            .arg("--target")
            .arg(cluster.path())
            .args(["--graph", "missing", "--json"]),
    );
    assert_eq!(unknown.status.code(), Some(1), "{unknown:?}");
    let refusal = parse_stdout_json(&unknown);
    assert_eq!(refusal["code"], "not_found", "{refusal}");
    assert_eq!(refusal["disposition"]["effects"], "none", "{refusal}");
    assert!(
        refusal["error"].as_str().unwrap().contains("knowledge"),
        "{refusal}"
    );
    // The same graph addressed by its store answers from the cluster's
    // applied ledger, exactly as the root target does, and an unapplied
    // `storage:` in the cluster's configuration moves neither answer.
    let store = applied_graph_path(cluster.path(), "knowledge");
    let by_store = || {
        parse_stdout_json(&output_success(
            cli().arg("access").arg("--target").arg(&store).args([
                "--as",
                "act-bruno",
                "--branch",
                "main",
                "--json",
            ]),
        ))
    };
    let mut expected = main.clone();
    expected["target"] = json!(store.to_string_lossy());
    assert_eq!(by_store(), expected);
    let by_uri = |uri: &str| {
        let mut command = cli();
        command.args([
            "access",
            "--target",
            uri,
            "--as",
            "act-bruno",
            "--branch",
            "main",
            "--json",
        ]);
        command
    };
    let file_uri = format!("file://{}", store.display());
    let report = parse_stdout_json(&output_success(&mut by_uri(&file_uri)));
    assert_eq!(report["graph_id"], main["graph_id"]);
    assert_eq!(report["actions"], main["actions"]);
    assert_eq!(report["graph_wide"], main["graph_wide"]);
    let retired = store.with_file_name("knowledge.01K00000000000000000000024.omni");
    fs::create_dir(&retired).unwrap();
    let refusal = parse_stdout_json(&output_failure(&mut by_uri(retired.to_str().unwrap())));
    assert_eq!(refusal["code"], "not_found", "{refusal}");
    assert_eq!(refusal["disposition"]["effects"], "none", "{refusal}");
    let config = cluster.path().join("cluster.yaml");
    let applied = fs::read_to_string(&config).unwrap();
    let elsewhere = tempdir().unwrap();
    fs::write(
        &config,
        format!("storage: {}\n{applied}", elsewhere.path().display()),
    )
    .unwrap();
    assert_eq!(by_store(), expected);
    assert_eq!(decide(Some("act-bruno"), "main"), main);
    fs::write(&config, applied).unwrap();
    // A retired recovery record cannot safely identify the affected graph.
    // Both direct addresses must refuse the entire cluster.
    let recoveries = cluster.path().join("__cluster").join("recoveries");
    fs::create_dir_all(&recoveries).unwrap();
    let evidence = recoveries.join("op-pending.json");
    fs::write(&evidence, b"opaque recovery evidence").unwrap();
    for target in [cluster.path().to_path_buf(), store.clone()] {
        let mut command = cli();
        command.arg("access").arg("--target").arg(&target);
        if target == cluster.path() {
            command.args(["--graph", "knowledge"]);
        }
        let failed = output_failure(command.args(["--branch", "main", "--json"]));
        assert_eq!(failed.status.code(), Some(1), "{failed:?}");
        let refusal = parse_stdout_json(&failed);
        assert!(refusal.get("code").is_none(), "{refusal}");
        assert_eq!(
            refusal["disposition"],
            json!({"effects": "none", "action": "refresh"}),
            "{refusal}"
        );
        let message = refusal["error"].as_str().unwrap();
        assert!(message.contains("not servable"), "{refusal}");
        assert!(message.contains("original build"), "{refusal}");
        assert_eq!(fs::read(&evidence).unwrap(), b"opaque recovery evidence");
    }

    // A store that holds no graph has no policy to report.
    let temp = tempdir().unwrap();
    let missing = output_failure(
        cli()
            .arg("access")
            .arg("--target")
            .arg(temp.path().join("absent.omni"))
            .args(["--branch", "main", "--json"]),
    );
    assert_eq!(missing.status.code(), Some(1), "{missing:?}");
    let refusal = parse_stdout_json(&missing);
    assert_eq!(refusal["code"], "not_found", "{refusal}");
    assert_eq!(refusal["disposition"]["effects"], "none", "{refusal}");
    // A graph whose manifest names a missing object is damaged, not absent:
    // the open's own failure stands.
    let damaged = temp.path().join("damaged.omni");
    init_graph(&damaged);
    fs::remove_dir_all(damaged.join("__manifest").join("data")).unwrap();
    let failure = output_failure(
        cli()
            .arg("access")
            .arg("--target")
            .arg(&damaged)
            .args(["--branch", "main", "--json"]),
    );
    let failure = parse_stdout_json(&failure);
    assert_eq!(failure["code"], "internal", "{failure}");
    assert_eq!(failure["disposition"]["effects"], "none", "{failure}");

    // A standalone graph without a policy allows every action.
    let graph = graph_path(temp.path());
    init_graph(&graph);
    let rows = IntentReply::json(
        200,
        json!({
            "actor_id":"act-me", "graph_id":"knowledge", "graph_wide":["read"],
            "branch":"main", "target_branch":null, "actions":["read","change"]
        }),
    );
    let served = IntentApiFixture::graph(vec![rows]);
    let operator = KeyedServer::new(&served.origin);
    let home = operator.home();
    let config = home.join("config.yaml");
    let server_config = fs::read_to_string(&config).unwrap();
    fs::write(
        &config,
        format!(
            "{server_config}    default_graph: knowledge\n  \
             local:\n    kind: direct\n    scope: graph\n    uri: '{}'\n  \
             cloud:\n    kind: managed\n    profile: service\n    \
             cluster_id: cluster\n    cluster_incarnation: one\n    default_graph: knowledge\n\
             profiles:\n  service:\n    api: https://api.example.com\n    organization_id: org\n    \
             auth: {{provider: omnigraph}}\n",
            url::Url::from_file_path(&graph).unwrap()
        ),
    )
    .unwrap();
    let local = parse_stdout_json(&output_success(cli().env("OMNIGRAPH_HOME", home).args([
        "access",
        "--target",
        "local",
        "--branch",
        "main",
        "--target-branch",
        "feature",
        "--json",
    ])));
    assert_eq!(local["target"], "local");
    assert_eq!(local["source"], "direct");
    assert_eq!(local["graph_id"], "default", "{local}");
    assert_eq!(local["target_branch"], "feature", "{local}");
    for action in [
        "read",
        "change",
        "branch_create",
        "branch_merge",
        "commit_publish",
    ] {
        assert!(
            actions(&local, "actions").contains(&action.to_string()),
            "{action}: {local}"
        );
    }
    // The text names the target branch for the actions decided into it.
    let text = output_success(cli().env("OMNIGRAPH_HOME", home).args([
        "access",
        "--target",
        "local",
        "--branch",
        "main",
        "--target-branch",
        "feature",
    ]));
    let text = String::from_utf8(text.stdout).unwrap();
    assert!(
        text.contains("\nfrom main into feature: branch_create, branch_merge\n"),
        "{text}"
    );
    let on_main = text
        .lines()
        .find(|line| line.starts_with("on main: "))
        .unwrap_or_else(|| panic!("{text}"));
    assert!(
        on_main.contains("change") && !on_main.contains("branch_create"),
        "{text}"
    );

    // A server target asks its access route, with the target's token, and
    // `--as` rides as the actor assertion.
    let report = parse_stdout_json(&output_success(
        cli().envs(operator.env("served-token")).args([
            "access",
            "--target",
            KEYED_SERVER_NAME,
            "--as",
            "act-me",
            "--branch",
            "main",
            "--json",
        ]),
    ));
    assert_eq!(report["source"], "server", "{report}");
    assert_eq!(report["target"], KEYED_SERVER_NAME);
    assert_eq!(actions(&report, "actions"), ["read", "change"]);
    let requests = served.workflow_requests();
    let request = requests.last().unwrap();
    assert_eq!(request.method, "GET");
    assert!(
        request.path.starts_with("/graphs/knowledge/access"),
        "{}",
        request.path
    );
    assert_eq!(
        request.headers.get("authorization").map(String::as_str),
        Some("Bearer served-token")
    );
    assert_eq!(
        request
            .headers
            .get("omnigraph-if-actor")
            .map(String::as_str),
        Some("act-me")
    );
    served.assert_complete();

    // The catalogue carries no policy and refuses before any I/O.
    let refused = output_failure(cli().env("OMNIGRAPH_HOME", home).args([
        "access",
        "--target",
        "og_catalog",
        "--json",
    ]));
    let refusal = parse_stdout_json(&refused);
    assert_eq!(refusal["code"], "target_unknown", "{refusal}");
}

/// A graph policy where only `act-writer` may change `main`, `act-reader`
/// may only read, and only `act-maintainer` may maintain and reclaim.
const WRITER_READER_POLICY_YAML: &str = r#"
version: 1
groups:
  writers: [act-writer]
  maintainers: [act-maintainer]
  everyone: [act-writer, act-reader]
protected_branches: [main]
rules:
  - id: maintainers-maintain
    allow:
      actors: { group: maintainers }
      actions: [maintain]
      branch_scope: any
  - id: maintainers-reclaim
    allow:
      actors: { group: maintainers }
      actions: [reclaim]
  - id: everyone-reads
    allow:
      actors: { group: everyone }
      actions: [read]
      branch_scope: any
  - id: writers-change
    allow:
      actors: { group: writers }
      actions: [change]
      branch_scope: any
"#;

/// A direct write to a cluster graph is judged by the policy the cluster
/// applied to it, as `access` reports and as a server would judge it: through
/// the root target and through the graph's own store, for loads, mutations
/// and maintenance. A refused write publishes nothing; an actor the policy
/// admits writes, and the commit records it.
#[test]
fn direct_writes_to_a_cluster_graph_obey_its_applied_policy_issue_1414() {
    let cluster = converged_loaded_cluster("knowledge", Some(WRITER_READER_POLICY_YAML));
    let root = cluster.path().to_path_buf();
    let store = applied_graph_path(&root, "knowledge");
    let temp = tempdir().unwrap();
    let mutation = temp.path().join("insert.gq");
    write_query_file(
        &mutation,
        r#"
query insert_person($name: String, $age: I32) {
    replace Person { name: $name, age: $age }
}
"#,
    );
    let with_actor = |command: &mut Command, actor: Option<&str>| {
        if let Some(actor) = actor {
            command.args(["--as", actor]);
        }
    };
    let may_change_main = |actor: Option<&str>| -> bool {
        let mut command = cli();
        command.arg("access").arg("--target").arg(&root).args([
            "--graph",
            "knowledge",
            "--branch",
            "main",
            "--json",
        ]);
        with_actor(&mut command, actor);
        let report = parse_stdout_json(&output_success(&mut command));
        report["actions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|action| action == "change")
    };
    // One command per address: the root with `--graph`, and the store.
    let addressed = |command: &mut Command, by_store: bool| {
        if by_store {
            command.arg("--target").arg(&store);
        } else {
            command
                .arg("--target")
                .arg(&root)
                .args(["--graph", "knowledge"]);
        }
    };
    let mut row = 0;
    let mut writes = |actor: Option<&str>, by_store: bool| -> Vec<std::process::Output> {
        row += 1;
        let data = temp.path().join(format!("row-{row}.jsonl"));
        fs::write(
            &data,
            format!("{{\"type\": \"Person\", \"data\": {{\"name\": \"p{row}\", \"age\": 1}}}}\n"),
        )
        .unwrap();
        let mut load = cli();
        load.arg("load");
        addressed(&mut load, by_store);
        load.arg("--data")
            .arg(&data)
            .args(["--mode", "insert", "--json"]);
        with_actor(&mut load, actor);
        let mut mutate = cli();
        mutate.arg("mutate");
        addressed(&mut mutate, by_store);
        mutate
            .arg("--query")
            .arg(&mutation)
            .arg("--params")
            .arg(format!(r#"{{"name":"m{row}","age":2}}"#))
            .arg("--json");
        with_actor(&mut mutate, actor);
        [load, mutate]
            .into_iter()
            .map(|mut command| {
                let output = command.output().unwrap();
                // A direct write keeps its cluster admission; release it so
                // the next command is admitted.
                unlock_cluster_fixture(&root);
                output
            })
            .collect()
    };

    for actor in [Some("act-outsider"), Some("act-reader"), None] {
        assert!(!may_change_main(actor), "{actor:?}");
        for by_store in [false, true] {
            let before = manifest_dataset_version(&store);
            for output in writes(actor, by_store) {
                assert!(!output.status.success(), "{actor:?}: {output:?}");
                let refusal = parse_stdout_json(&output);
                assert_eq!(refusal["code"], "forbidden", "{actor:?}: {refusal}");
                assert_eq!(
                    refusal["disposition"]["effects"], "none",
                    "{actor:?}: {refusal}"
                );
                let message = refusal["error"].as_str().unwrap();
                assert!(message.contains("'change'"), "{message}");
                if actor.is_none() {
                    assert!(message.contains("names no actor"), "{message}");
                }
            }
            assert_eq!(manifest_dataset_version(&store), before, "{actor:?}");
        }
    }

    // `--base` over the graph's store is refused before the read-through
    // adapter writes its clone marker: the graph is not a clone root, and a
    // refused write must leave it openable without the base.
    let base = temp.path().join("base.omni");
    init_graph(&base);
    let before = manifest_dataset_version(&store);
    let mut load = cli();
    load.arg("load").arg("--target").arg(&store);
    load.arg("--base")
        .arg(&base)
        .arg("--data")
        .arg(temp.path().join("row-1.jsonl"))
        .args(["--mode", "insert", "--as", "act-outsider", "--json"]);
    let refused = load.output().unwrap();
    unlock_cluster_fixture(&root);
    assert!(!refused.status.success(), "{refused:?}");
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&refused.stdout),
        String::from_utf8_lossy(&refused.stderr)
    );
    assert!(said.contains("not a clone root"), "{said}");
    assert!(!store.join("__clone").exists());
    assert_eq!(manifest_dataset_version(&store), before);
    output_success(
        cli()
            .args(["schema", "show", "--target"])
            .arg(&store)
            .arg("--json"),
    );

    assert!(may_change_main(Some("act-writer")));
    for by_store in [false, true] {
        let before = manifest_dataset_version(&store);
        for output in writes(Some("act-writer"), by_store) {
            assert!(output.status.success(), "{output:?}");
            let report = parse_stdout_json(&output);
            assert_eq!(report["commit"]["actor_id"], "act-writer", "{report}");
        }
        assert_eq!(manifest_dataset_version(&store), before + 2);
    }

    // Maintenance takes the same handle and names its actor with `--as`:
    // changing data grants neither `maintain` nor `reclaim`.
    let maintenance: [(&[&str], &str); 3] = [
        (&["index", "build", "--branch", "main"], "'maintain'"),
        (&["optimize"], "'maintain'"),
        (
            &["cleanup", "--keep", "100", "--confirm", "--yes"],
            "'reclaim'",
        ),
    ];
    let maintain = |args: &[&str], actor: &str| {
        let mut command = cli();
        command.args(args);
        addressed(&mut command, false);
        command.args(["--as", actor, "--json"]);
        let output = command.output().unwrap();
        unlock_cluster_fixture(&root);
        output
    };
    for (args, action) in maintenance {
        let before = manifest_dataset_version(&store);
        let refused = maintain(args, "act-writer");
        assert!(!refused.status.success(), "{args:?}: {refused:?}");
        let message = if args[0] == "cleanup" {
            let refusal = parse_stdout_json(&refused);
            assert_eq!(refused.status.code(), Some(1), "{refusal}");
            assert_eq!(refusal["code"], "forbidden", "{refusal}");
            assert_eq!(
                refusal["disposition"],
                json!({"effects": "none", "action": "refresh"}),
                "{refusal}"
            );
            refusal["error"].as_str().unwrap().to_owned()
        } else {
            String::from_utf8(refused.stderr).unwrap()
        };
        assert!(message.contains(action), "{args:?}: {message}");
        assert_eq!(manifest_dataset_version(&store), before, "{args:?}");
        let admitted = maintain(args, "act-maintainer");
        assert!(admitted.status.success(), "{args:?}: {admitted:?}");
    }
}

#[test]
fn managed_access_uses_the_selected_identity_and_preserves_branch_scope() {
    use crate::support::managed_http::{IntentApiFixture, IntentReply};
    let data = IntentApiFixture::graph(vec![IntentReply::json(
        200,
        json!({
            "actor_id":"principal:principal-one","graph_id":"knowledge","graph_wide":["read"],
            "branch":"feature","target_branch":"main","actions":["read","branch_merge"]
        }),
    )]);
    let (api, tokens) = IntentApiFixture::identity_issuer(&data.origin, 1);
    let config = tempdir().unwrap();
    write_managed_data_target(config.path(), &api.origin, &data.origin);
    let output = output_success(
        managed_command(config.path(), &api.origin, "managed-test").args([
            "access",
            "--branch",
            "feature",
            "--target-branch",
            "main",
            "--json",
        ]),
    );
    let body = parse_stdout_json(&output);
    assert_eq!(body["protocol"], 2);
    assert_eq!(body["actor_id"], "principal:principal-one");
    assert_eq!(body["target"], "managed-test");
    assert_eq!(body["source"], "server");
    let requests = data.workflow_requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].path,
        "/graphs/knowledge/access?branch=feature&target_branch=main"
    );
    assert_eq!(
        requests[0].headers.get("authorization"),
        Some(&format!("Bearer {}", tokens[0]))
    );
    assert_eq!(
        requests[0]
            .headers
            .get("omnigraph-http-api")
            .map(String::as_str),
        Some(omnigraph_api_types::HTTP_API_CONTRACT)
    );
    assert!(!stdout_string(&output).contains(&tokens[0]));
    api.assert_complete();
    data.assert_complete();
}

#[test]
fn legacy_profile_commands_and_environment_cannot_select_a_backend() {
    let home = target_home();
    for arguments in [["profile", "list"], ["profile", "show"]] {
        let output = output_failure(cli().env("OMNIGRAPH_HOME", home.path()).args(arguments));
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("unrecognized subcommand 'profile'")
        );
    }
    // A retired ambient profile cannot select even a configured target.
    // Remove the legitimate default so no real endpoint is considered.
    let config = fs::read_to_string(home.path().join("config.yaml")).unwrap();
    fs::write(
        home.path().join("config.yaml"),
        config.replace("defaults:\n  target: staging\n", ""),
    )
    .unwrap();
    let output = output_failure(
        cli()
            .env("OMNIGRAPH_HOME", home.path())
            .env("OMNIGRAPH_PROFILE", "staging")
            .args(["query", "q"]),
    );
    assert!(String::from_utf8_lossy(&output.stderr).contains("target_required"));
}

/// The SUCCESS path, asserted end-to-end: exit 0, a non-empty paired
/// handshake on stdout, the snapshot rows in the file, and NO terminal
/// handshake record inside the file (it is deliberately out-of-band). The
/// regression this cell exists for: an install-verification guard once
/// expected the handshake INSIDE the snapshot file, so every successful
/// capture bailed after persisting — and nothing caught it, because the
/// parity cell compares the two arms to each other (two identical failures
/// count as parity) and the only direct CLI cell asserted the failure path.
#[test]
fn changes_baseline_succeeds_and_prints_the_paired_cursor() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    let schema = temp.path().join("schema.pg");
    fs::write(&schema, "node Person {\n    name: String @key\n}\n").unwrap();
    output_success(cli().arg("init").arg("--schema").arg(&schema).arg(&graph));
    let data = temp.path().join("seed.jsonl");
    fs::write(
        &data,
        "{\"type\":\"Person\",\"data\":{\"name\":\"alice\"}}\n",
    )
    .unwrap();
    output_success(
        cli()
            .arg("load")
            .arg("--data")
            .arg(&data)
            .arg("--mode")
            .arg("replace")
            .arg("--target")
            .arg(&graph),
    );

    let out = temp.path().join("baseline.jsonl");
    let output = cli()
        .arg("changes")
        .arg("baseline")
        .arg("--out")
        .arg(&out)
        .arg("--target")
        .arg(&graph)
        .arg("--json")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "a plain baseline capture must succeed\nstdout: {stdout}\nstderr: {stderr}"
    );
    let handshake: Value = serde_json::from_str(&stdout).expect("handshake JSON on stdout");
    assert!(
        handshake["resume_cursor"]
            .as_str()
            .is_some_and(|cursor| !cursor.is_empty()),
        "the handshake carries a resume cursor: {handshake}"
    );
    assert!(
        handshake["snapshot_commit_id"]
            .as_str()
            .is_some_and(|id| !id.is_empty()),
        "the handshake names its snapshot commit: {handshake}"
    );
    let snapshot = fs::read_to_string(&out).unwrap();
    assert!(
        snapshot.lines().any(|line| line.contains("alice")),
        "the snapshot carries the seeded entity: {snapshot}"
    );
    assert!(
        !snapshot.contains("\"baseline\""),
        "the handshake is out-of-band, never inside the snapshot file: {snapshot}"
    );
}

#[test]
fn changes_baseline_failure_preserves_existing_out_file() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    let schema = temp.path().join("schema.pg");
    fs::write(&schema, "node Person {\n    name: String @key\n}\n").unwrap();
    output_success(cli().arg("init").arg("--schema").arg(&schema).arg(&graph));

    // A previous good baseline lives at --out; a failed capture must not
    // clobber it or leave temp residue beside it.
    let out = temp.path().join("baseline.jsonl");
    fs::write(&out, "previous good snapshot\n").unwrap();

    let output = cli()
        .arg("changes")
        .arg("baseline")
        .arg("--branch")
        .arg("no-such-branch")
        .arg("--out")
        .arg(&out)
        .arg("--target")
        .arg(&graph)
        .output()
        .unwrap();
    assert!(
        !output.status.success(),
        "a baseline of a missing branch must fail"
    );

    assert_eq!(
        fs::read_to_string(&out).unwrap(),
        "previous good snapshot\n",
        "a failed baseline must not destroy the previous snapshot"
    );
    // The uniquified staging file (NamedTempFile, `.tmp*`) must auto-remove on
    // failure, as must any legacy `.partial`.
    let residue: Vec<String> = fs::read_dir(temp.path())
        .unwrap()
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name.contains("partial") || name.starts_with(".tmp"))
        .collect();
    assert!(residue.is_empty(), "no staging-file residue: {residue:?}");
}

#[test]
fn catalogue_scope_reads_the_binary_registries_without_a_store() {
    let operators = "query operators() { match { $o: @Operator } return { $o.name, $o.inputs } }";
    let reset_one = format!("reset query_memory_bytes; {operators}");
    let reset_all = format!("reset all; {operators}");
    let commands = [
        vec!["schema", "show"],
        vec!["query", "-e", operators],
        vec!["query", "--set", "query_memory_bytes=1", "-e", &reset_one],
        vec!["query", "--set", "query_memory_bytes=1", "-e", &reset_all],
        vec!["query", "--branch", "main", "-e", operators],
        vec![
            "mutate",
            "-e",
            "query add() { insert @Operator { name: \"Teleport\" } }",
        ],
        vec![
            "query",
            "-e",
            "explain load csv \"file:///unavailable.csv\" into node:Person mode overwrite header",
        ],
    ];
    let home = tempdir().unwrap();
    let work = tempdir().unwrap();
    let config = home.path().join("config.yaml");
    let poison = "version: [invalid operator configuration";
    fs::write(&config, poison).unwrap();
    let query_file = home.path().join("catalogue.gq");
    fs::write(&query_file, operators).unwrap();
    let missing_config = home.path().join("missing.yaml");
    for explicit_config in [None, Some(&config), Some(&missing_config)] {
        for from_file in [false, true] {
            for machine in [false, true] {
                let mut invocation = cli();
                invocation
                    .env("OMNIGRAPH_HOME", home.path())
                    .current_dir(work.path())
                    .arg("catalogue");
                if let Some(path) = explicit_config {
                    invocation.arg("--operator-config").arg(path);
                }
                if from_file {
                    invocation.arg("--query").arg(&query_file);
                } else {
                    invocation.args(["-e", operators]);
                }
                if machine {
                    invocation.arg("--json");
                }
                let output = output_success(&mut invocation);
                assert!(output.stderr.is_empty(), "{output:?}");
                if machine {
                    let result = parse_stdout_json(&output);
                    assert!(!result["rows"].as_array().unwrap().is_empty(), "{result}");
                    assert!(result["target"]["branch"].is_null(), "{result}");
                    assert!(result["target"]["snapshot"].is_null(), "{result}");
                    assert!(result["graph_commit_id"].is_null(), "{result}");
                } else {
                    assert!(!output.stdout.is_empty());
                }
                assert_eq!(fs::read_to_string(&config).unwrap(), poison);
                assert_eq!(fs::read_dir(work.path()).unwrap().count(), 0);
                assert_eq!(fs::read_dir(home.path()).unwrap().count(), 2);
            }
        }
    }
    for flag in ["--target", "--profile", "--graph", "--as"] {
        let output = output_failure(
            cli()
                .env("OMNIGRAPH_HOME", home.path())
                .current_dir(work.path())
                .args(["catalogue", "-e", operators, flag, "unavailable", "--json"]),
        );
        let error = parse_stdout_json(&output);
        assert!(error["error"].as_str().unwrap().contains(flag), "{error}");
        assert_eq!(error["disposition"]["effects"], "none", "{error}");
        assert_ne!(error["code"], "target_config_invalid", "{error}");
    }
    for source in [
        "query add() { insert @Operator { name: \"Teleport\" } }",
        "branch list",
        "query missing() { match { $n: Missing } return { $n } }",
    ] {
        let output = output_failure(
            cli()
                .env("OMNIGRAPH_HOME", home.path())
                .current_dir(work.path())
                .args(["catalogue", "-e", source, "--json"]),
        );
        let error = parse_stdout_json(&output);
        assert_eq!(error["disposition"]["effects"], "none", "{error}");
        assert_ne!(error["code"], "target_config_invalid", "{error}");
        assert!(error.get("rows").is_none(), "{error}");
        assert_eq!(fs::read_dir(work.path()).unwrap().count(), 0);
    }
    for (source, code, message) in [
        (
            "version: 1\n",
            "target_unknown",
            "unknown target 'og_catalog'",
        ),
        (
            "version: 1\ntargets:\n  og_catalog:\n    kind: catalogue\n",
            "target_config_invalid",
            "catalogue",
        ),
    ] {
        fs::write(&config, source).unwrap();
        for command in &commands {
            for machine in [false, true] {
                let mut invocation = cli();
                invocation
                    .env("OMNIGRAPH_HOME", home.path())
                    .current_dir(work.path())
                    .args(command)
                    .args(["--target", "og_catalog"]);
                if machine {
                    invocation.arg("--json");
                }
                let output = output_failure(&mut invocation);
                assert_eq!(output.status.code(), Some(1), "{command:?}: {output:?}");
                if machine {
                    let error = parse_stdout_json(&output);
                    assert_eq!(error["code"], code, "{command:?}: {error}");
                    assert_eq!(
                        error["disposition"],
                        serde_json::json!({"effects": "none", "action": "fix"})
                    );
                    assert!(
                        error["error"].as_str().unwrap().contains(message),
                        "{error}"
                    );
                    assert!(error.get("rows").is_none(), "{error}");
                    assert!(error.get("commit").is_none(), "{error}");
                } else {
                    assert!(output.stdout.is_empty(), "{output:?}");
                    let diagnostic = String::from_utf8_lossy(&output.stderr);
                    assert!(
                        diagnostic.contains(code) && diagnostic.contains(message),
                        "{diagnostic}"
                    );
                }
                assert_eq!(fs::read_to_string(&config).unwrap(), source);
                assert_eq!(
                    fs::read_dir(work.path()).unwrap().count(),
                    0,
                    "refusal must not create a graph or load staging files"
                );
            }
        }
        if code == "target_config_invalid" {
            let invalid = output_failure(
                cli()
                    .env("OMNIGRAPH_HOME", home.path())
                    .args(["config", "validate", "--json"]),
            );
            let invalid = parse_stdout_json(&invalid);
            assert_eq!(invalid["code"], code);
            assert!(invalid["error"].as_str().unwrap().contains("catalogue"));
        }
    }

    // An explicitly relative file path still has ordinary direct-storage
    // meaning; removing the magic name does not reserve that filesystem name.
    fs::write(&config, "version: 1\n").unwrap();
    let relative = output_failure(
        cli()
            .env("OMNIGRAPH_HOME", home.path())
            .current_dir(work.path())
            .args(["query", "--target", "./og_catalog", "-e", operators]),
    );
    let diagnostic = String::from_utf8_lossy(&relative.stderr);
    assert!(!diagnostic.contains("target_unknown"), "{diagnostic}");
    assert!(!diagnostic.contains("not available under"), "{diagnostic}");
}

// Ordinary named-server forwarding: `og_catalog` here is an opaque graph ID,
// and the scripted server owns its reply. This does not grant the CLI a magic
// target or specify a locally interpreted catalogue view.
#[test]
fn remote_catalogue_reads_preserve_optional_targets() {
    let ca = tls_gateway::ca_path().display();
    use crate::support::managed_http::{IntentApiFixture, IntentReply};

    let query = "query engine() { match { $e: @Engine } return { $e.version } }";
    for named_target in [false, true] {
        for explain in [false, true] {
            for selector in [
                None,
                Some(("--branch", "main")),
                Some(("--snapshot", "saved")),
            ] {
                let response = if selector.is_some() {
                    json!({
                        "code": "bad_request",
                        "error": "`og_catalog` has no branches or snapshots"
                    })
                } else {
                    json!({
                        "query_name": "engine",
                        "target": {"branch": null, "snapshot": null},
                        "row_count": 1,
                        "columns": ["e.version"],
                        "rows": [{"e.version": "catalogue-reply"}]
                    })
                };
                let server = IntentApiFixture::graph(vec![IntentReply::json(
                    if selector.is_some() { 400 } else { 200 },
                    response,
                )]);
                let home = tempdir().unwrap();
                fs::write(
                    home.path().join("config.yaml"),
                    format!(
                        "version: 1\ntargets:\n  catalogue:\n    kind: server\n    transport:\n      tls:\n        ca: {{mode: replace, file: '{ca}'}}\n    endpoint: '{}'\n    auth:\n      provider: anonymous\n    default_graph: og_catalog\n",
                        server.origin
                    ),
                )
                .unwrap();
                let source = if explain {
                    format!("explain {query}")
                } else {
                    query.to_string()
                };
                let mut command = cli();
                command.env("OMNIGRAPH_HOME", home.path());
                if named_target {
                    command.args(["--target", "catalogue"]);
                } else {
                    command.args(["--target", "catalogue", "--graph", "og_catalog"]);
                }
                command.args(["query", "-e", &source, "--json"]);
                if let Some((flag, value)) = selector {
                    command.args([flag, value]);
                }
                let output = if selector.is_some() {
                    output_failure(&mut command)
                } else {
                    output_success(&mut command)
                };
                let output = parse_stdout_json(&output);
                if selector.is_some() {
                    assert_eq!(output["code"], "bad_request");
                    assert!(
                        output["error"]
                            .as_str()
                            .unwrap()
                            .contains("no branches or snapshots")
                    );
                } else {
                    assert_eq!(output["rows"][0]["e.version"], "catalogue-reply");
                    assert!(output["target"]["branch"].is_null());
                    assert!(output["target"]["snapshot"].is_null());
                }
                server.assert_complete();
                let requests = server.workflow_requests();
                assert_eq!(requests.len(), 1);
                let request = &requests[0];
                assert_eq!(request.method, "POST");
                assert_eq!(request.path, "/graphs/og_catalog/query");
                assert_eq!(request.body["query"], source);
                assert_eq!(
                    request.body["branch"],
                    if selector == Some(("--branch", "main")) {
                        json!("main")
                    } else {
                        Value::Null
                    }
                );
                assert_eq!(
                    request.body["snapshot"],
                    if selector == Some(("--snapshot", "saved")) {
                        json!("saved")
                    } else {
                        Value::Null
                    }
                );
            }
        }
    }
}

/// A full-text index whose certificate no longer qualifies (its recorded native fingerprint is not
/// the one this binary measures, as after an analyzer dependency change) refuses nothing: no query
/// reads a full-text index, so `index status` reports it by coverage alone (`current`), the search
/// answers from the exact scan, and nothing recommends `index rebuild --kind full-text`.
// contract: E7, maintain:4, read:4
#[test]
fn a_full_text_index_that_no_longer_qualifies_refuses_nothing_issue_1607() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    let schema = temp.path().join("schema.pg");
    fs::write(
        &schema,
        "node Doc { slug: String @key body: String @index(fulltext) }\n",
    )
    .unwrap();
    output_success(cli().arg("init").arg("--schema").arg(&schema).arg(&graph));
    let data = temp.path().join("docs.jsonl");
    write_jsonl(
        &data,
        r#"{"type":"Doc","data":{"slug":"a","body":"hello world"}}"#,
    );
    output_success(
        cli()
            .args(["load", "--mode", "overwrite", "--data"])
            .arg(&data)
            .arg("--target")
            .arg(&graph),
    );
    output_success(cli().args(["index", "build", "--target"]).arg(&graph));
    let query = temp.path().join("search.gq");
    fs::write(
        &query,
        "query q() { match { $d: Doc, match_terms($d.body, terms(\"hello\", mode: any)) } return { $d.slug } }\n",
    )
    .unwrap();
    let search = || {
        let mut command = cli();
        command
            .args(["query", "--json", "--query"])
            .arg(&query)
            .arg("--target")
            .arg(&graph);
        command
    };
    let status = || {
        let mut command = cli();
        command
            .args(["index", "status", "--json", "--target"])
            .arg(&graph);
        command
    };
    let full_text_states = || {
        let report = parse_stdout_json(&output_success(&mut status()));
        report["indexes"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|index| index["kind"] == "full_text")
            .map(|index| index["state"].as_str().unwrap().to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(full_text_states(), ["current"]);

    let mut stamped = 0;
    for path in walk_files(&graph) {
        if path
            .file_name()
            .is_some_and(|n| n == "omnigraph_fts_compat.json")
        {
            let text = fs::read_to_string(&path).unwrap();
            let at = text.find("native_fingerprint").unwrap();
            let digest = at + text[at..].find("sha256:").unwrap() + "sha256:".len();
            let mut changed = text.clone();
            changed.replace_range(digest..digest + 64, &"0".repeat(64));
            assert_ne!(changed, text);
            fs::write(&path, changed).unwrap();
            stamped += 1;
        }
    }
    assert!(stamped >= 1);

    assert_eq!(full_text_states(), ["current"]);
    let report = stdout_string(&output_success(&mut status()));
    assert!(!report.contains("incompatible"), "{report}");
    let rows = parse_stdout_json(&output_success(&mut search()));
    assert!(rows.to_string().contains("\"a\""), "{rows}");
}

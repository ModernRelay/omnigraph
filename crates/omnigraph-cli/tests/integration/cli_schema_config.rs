//! init/config scaffolding, schema plan/apply, graphs listing, version, formats,
//! and the built-in agent skill.
//! Moved verbatim from tests/cli.rs in the modularization.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use omnigraph::db::{Omnigraph, ReadTarget};
use serde_json::Value;
use tempfile::tempdir;

use crate::support;

use crate::support::*;

#[test]
fn version_command_prints_cli_version_http_contract_and_storage_formats_issue_977() {
    use omnigraph::db::manifest::{
        INTERNAL_MANIFEST_SCHEMA_VERSION as WRITES, MIN_SUPPORTED_INTERNAL_SCHEMA_VERSION as LOWEST,
    };
    use omnigraph_api_types::HTTP_API_CONTRACT;
    // The GQ language version is spelled once, as this tuple; both outputs
    // must render it `major.minor`.
    let (gq_major, gq_minor) = omnigraph_compiler::GQ_LANGUAGE_VERSION;
    let gq_language = format!("{gq_major}.{gq_minor}");

    // The release workflows stamp both at compile time; the test binary is
    // built with whatever this build was given, normally neither.
    let channel = option_env!("OMNIGRAPH_RELEASE_CHANNEL");
    let commit = option_env!("OMNIGRAPH_SOURCE_VERSION");
    let version = match (channel, commit) {
        (Some("edge"), Some(commit)) => {
            format!("{}-edge+{}", env!("CARGO_PKG_VERSION"), &commit[..7])
        }
        _ => env!("CARGO_PKG_VERSION").to_string(),
    };

    // The first two lines keep their earlier text and position; the contract
    // line follows them, then the GQ language version, then the commit of a
    // packaged build.
    let output = output_success(cli().arg("version"));
    let stdout = stdout_string(&output);
    let mut expected = vec![
        format!("omnigraph {version}"),
        format!("internal-schema {WRITES} (serves v{LOWEST} to v{WRITES})"),
        format!("http-contract {HTTP_API_CONTRACT}"),
        format!("gq-language {gq_language}"),
    ];
    expected.extend(commit.map(|commit| format!("commit {commit}")));
    assert_eq!(stdout.lines().collect::<Vec<_>>(), expected);

    // `--version` prints the first line alone.
    let output = output_success(cli().arg("--version"));
    assert_eq!(
        stdout_string(&output).trim_end(),
        format!("omnigraph {version}")
    );

    // Equality with the whole object pins the field set: a field added or
    // renamed changes this test.
    let output = output_success(cli().args(["version", "--json"]));
    let json: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        json,
        serde_json::json!({
            "version": version,
            "channel": channel,
            "commit": commit,
            "http_contract": HTTP_API_CONTRACT,
            "gq_language": gq_language,
            "protocols": {"studio": 2, "target": 2, "credential": 2, "access": 2},
            "internal_schema": { "writes": WRITES, "serves": [LOWEST, WRITES] },
        }),
    );
}

#[test]
fn formats_lists_the_binarys_exact_capabilities_offline() {
    let home = tempdir().unwrap();
    let config = home.path().join("config.yaml");
    fs::write(&config, "invalid: [").unwrap();
    let local = || {
        let mut command = cli();
        command
            .env_clear()
            .env("OMNIGRAPH_HOME", home.path())
            .current_dir(home.path())
            .arg("--operator-config")
            .arg(&config);
        command
    };
    let report = output_success(local().args(["formats", "--json"]));
    assert!(report.stderr.is_empty(), "{report:?}");
    let json = parse_stdout_json(&report);

    // Start from the declarations, independently of the CLI's operation
    // projection, including purposes that can only read or only write.
    let mut expected = BTreeMap::new();
    for format in omnigraph_formats::all() {
        for version in format.versions {
            for &purpose in version.read_by.iter().chain(version.written_by) {
                expected.entry((format.id, purpose)).or_insert_with(|| {
                    serde_json::json!({
                        "format": format.id,
                        "purpose": purpose.0,
                        "reads": format.reads(purpose).collect::<Vec<_>>(),
                        "writes": format.writes(purpose).collect::<Vec<_>>(),
                    })
                });
            }
        }
    }
    assert_eq!(
        json,
        serde_json::json!({"formats": expected.values().collect::<Vec<_>>() })
    );

    let text = output_success(local().arg("formats"));
    assert!(text.stderr.is_empty(), "{text:?}");
    let human = stdout_string(&text);
    let mut lines = human
        .lines()
        .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "));
    assert_eq!(lines.next().as_deref(), Some("FORMAT PURPOSE READS WRITES"));
    let rows: Vec<_> = lines.collect();
    assert_eq!(rows.len(), expected.len());
    for (row, (id, purpose)) in rows.iter().zip(expected.keys()) {
        assert!(row.starts_with(&format!("{id} {} ", purpose.0)), "{row}");
    }
    for example in [
        "graph.catalog create - 20",
        "graph.catalog publish 20 20",
        "graph.schema_ir validate 5 -",
        "cluster.ledger CLI status 5 -",
        "cluster.lock acquire 1,2,3 1,3",
    ] {
        assert!(rows.iter().any(|row| row == example), "{human}");
    }

    // The engine catalogue continues to report the graph storage stamp.
    let catalogue = parse_stdout_json(&output_success(local().args([
        "catalogue", "-e",
        "query engine() { match { $e: @Engine } return { $e.current_internal_schema_version, $e.min_supported_internal_schema_version } }",
        "--json",
    ])));
    let engine = &catalogue["rows"][0];
    let catalog = |purpose| &expected[&("graph.catalog", omnigraph_formats::Purpose(purpose))];
    assert_eq!(
        catalog("create")["writes"][0],
        engine["e.current_internal_schema_version"]
    );
    assert_eq!(
        catalog("open")["reads"][0],
        engine["e.min_supported_internal_schema_version"]
    );

    for flag in ["--target", "--profile", "--graph", "--as"] {
        let output = output_failure(local().args(["formats", flag, "unused", "--json"]));
        let error = parse_stdout_json(&output);
        assert_eq!(error["error"], format!("formats does not accept {flag}"));
        assert_eq!(error["disposition"]["effects"], "none");
    }
    assert_eq!(fs::read_to_string(&config).unwrap(), "invalid: [");
    assert_eq!(fs::read_dir(home.path()).unwrap().count(), 1);
}

#[cfg(unix)]
#[test]
fn clap_exit_status_survives_closed_output() {
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;
    use std::process::Stdio;

    for (args, expected, uses_stderr) in [
        (vec!["--help"], 0, false),
        (vec!["--version"], 0, false),
        (vec!["query", "--help"], 0, false),
        (vec!["--unknown-option"], 64, true),
    ] {
        // Close the reader before spawning, avoiding the race in `| head -n0`.
        let (reader, writer) = UnixStream::pair().unwrap();
        drop(reader);
        let writer: OwnedFd = writer.into();
        let mut command = cli_process();
        command.args(&args).stdin(Stdio::null());
        if uses_stderr {
            command.stderr(Stdio::from(writer));
        } else {
            command.stdout(Stdio::from(writer));
        }
        let output = command.output().unwrap();
        assert_eq!(output.status.code(), Some(expected), "{args:?}: {output:?}");
        assert!(output.stdout.is_empty(), "{args:?}");
        assert!(output.stderr.is_empty(), "{args:?}: {output:?}");
    }
}

/// A failure the CLI cannot deliver keeps the exit its outcome chose: a write
/// whose receipt meets a closed stdout may have committed, so it exits 2,
/// never the 1 that says nothing changed; a read still exits 1.
#[cfg(unix)]
#[test]
fn an_undelivered_failure_keeps_its_exit() {
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;
    use std::process::Stdio;

    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    let graph = graph.to_str().unwrap();
    for (args, expected) in [
        (
            vec![
                "mutate",
                "--target",
                graph,
                "-e",
                "query add() { replace Person { name: \"Undelivered\", age: 1 } }",
                "--json",
            ],
            2,
        ),
        (vec!["snapshot", "--target", graph, "--json"], 1),
    ] {
        let (reader, writer) = UnixStream::pair().unwrap();
        drop(reader);
        let writer: OwnedFd = writer.into();
        let output = cli_process()
            .args(&args)
            .stdin(Stdio::null())
            .stdout(Stdio::from(writer))
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(expected), "{args:?}: {output:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("could not deliver CLI diagnostic"),
            "{args:?}: {stderr}"
        );
    }
}

/// `skills/omnigraph`, the one copy of the skill the binary embeds.
fn source_skill_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../skills/omnigraph")
}

/// Every file below `root` by `/`-separated path, skipping names that start
/// with `.` as the embedding does (the export record among them).
fn skill_tree(root: &Path) -> BTreeMap<String, Vec<u8>> {
    fn walk(dir: &Path, prefix: &str, files: &mut BTreeMap<String, Vec<u8>>) {
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().into_string().unwrap();
            if name.starts_with('.') {
                continue;
            }
            let path = format!("{prefix}{name}");
            if entry.file_type().unwrap().is_dir() {
                walk(&entry.path(), &format!("{path}/"), files);
            } else {
                files.insert(path, fs::read(entry.path()).unwrap());
            }
        }
    }
    let mut files = BTreeMap::new();
    walk(root, "", &mut files);
    files
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[test]
fn skill_export_writes_the_built_in_skill_byte_for_byte() {
    let temp = tempdir().unwrap();
    let dir = temp.path().join("agent/skills/omnigraph");
    let output = output_success(cli().args(["skill", "export"]).arg(&dir).arg("--json"));
    let report = parse_stdout_json(&output);

    let source = skill_tree(&source_skill_dir());
    let exported = skill_tree(&dir);
    let differing: Vec<&String> = source
        .keys()
        .chain(exported.keys())
        .filter(|path| source.get(*path) != exported.get(*path))
        .collect();
    assert!(
        differing.is_empty(),
        "exported skill differs from skills/omnigraph at {differing:?}"
    );

    assert_eq!(report["directory"], dir.display().to_string());
    assert_eq!(report["skill"], "omnigraph");
    assert_eq!(report["cli_version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(
        report["http_contract"],
        omnigraph_api_types::HTTP_API_CONTRACT
    );
    let skill_md = String::from_utf8(source["SKILL.md"].clone()).unwrap();
    let version_line = format!(
        "  version: \"{}\"",
        report["skill_version"].as_str().unwrap()
    );
    assert!(
        skill_md.lines().any(|line| line == version_line),
        "skill_version {} is not SKILL.md's metadata.version",
        report["skill_version"]
    );
    assert_eq!(
        report["files"],
        serde_json::json!(source.keys().collect::<Vec<_>>())
    );
    assert_eq!(report["record"], ".omnigraph-skill.json");
    assert_eq!(report["removed"], serde_json::json!([]));
    assert_eq!(report["kept"], serde_json::json!([]));

    let record: Value =
        serde_json::from_slice(&fs::read(dir.join(".omnigraph-skill.json")).unwrap()).unwrap();
    assert_eq!(record["format"], 1);
    assert_eq!(record["skill_version"], report["skill_version"]);
    let recorded = record["files"].as_object().unwrap();
    assert_eq!(recorded.len(), source.len());
    for (path, bytes) in &source {
        assert_eq!(recorded[path], sha256_hex(bytes), "{path}");
    }

    let shown = output_success(cli().args(["skill", "show"]));
    assert_eq!(shown.stdout, source["SKILL.md"]);
    let shown = output_success(cli().args(["skill", "show", "references/commands.md"]));
    assert_eq!(shown.stdout, source["references/commands.md"]);
    let missing = output_failure(cli().args(["skill", "show", "references/absent.md"]));
    assert!(
        String::from_utf8_lossy(&missing.stderr).contains("the skill has no references/absent.md"),
        "{}",
        String::from_utf8_lossy(&missing.stderr)
    );
}

/// Every failed invocation ends stderr with one line naming `omnigraph skill
/// show`, after its own report in whichever format it chose; a refused command
/// line carries it too. `skill`'s own refusal lists the skill's files instead,
/// and a success carries none.
#[test]
fn a_failure_ends_with_the_skill_hint() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    let graph = graph.to_str().unwrap();
    let unknown_type = "query q() { match { $x: Nope } return { $x.name } }";
    for (args, hinted) in [
        (vec!["query", "--target", graph, "-e", unknown_type], true),
        (
            vec!["query", "--target", graph, "-e", unknown_type, "--json"],
            true,
        ),
        (vec!["--unknown-option"], true),
        (vec!["skill", "list"], true),
        (vec!["skill", "show", "references/absent.md"], false),
        (vec!["snapshot", "--target", graph], false),
    ] {
        let output = cli().args(&args).output().unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        if hinted {
            assert!(!output.status.success(), "{args:?}: {output:?}");
            assert_eq!(
                stderr.lines().last(),
                Some(SKILL_HINT),
                "{args:?}: {stderr}"
            );
            assert_eq!(stderr.matches(SKILL_HINT).count(), 1, "{args:?}: {stderr}");
        } else {
            assert!(!stderr.contains(SKILL_HINT), "{args:?}: {stderr}");
        }
    }
}

#[test]
fn skill_export_refuses_existing_files_and_force_removes_only_unchanged_recorded_files() {
    let temp = tempdir().unwrap();
    let dir = temp.path().join("omnigraph");
    output_success(cli().args(["skill", "export"]).arg(&dir));
    let skill_md = dir.join("SKILL.md");
    fs::write(&skill_md, "edited\n").unwrap();

    let refused = output_failure(cli().args(["skill", "export"]).arg(&dir));
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("pass --force"),
        "{}",
        String::from_utf8_lossy(&refused.stderr)
    );
    assert_eq!(fs::read_to_string(&skill_md).unwrap(), "edited\n");

    // As if an earlier export had written files this skill no longer has:
    // one still as written, one edited since, and (on Unix) one replaced by a
    // symbolic link to a file outside the directory. `notes.md` was never
    // recorded.
    let record_path = dir.join(".omnigraph-skill.json");
    let mut record: Value = serde_json::from_slice(&fs::read(&record_path).unwrap()).unwrap();
    let written = b"retired reference\n";
    fs::write(dir.join("references/retired.md"), written).unwrap();
    fs::write(dir.join("references/edited.md"), "my notes\n").unwrap();
    let outside = temp.path().join("outside.md");
    fs::write(&outside, written).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(&outside, dir.join("references/linked.md")).unwrap();
    let stale: Vec<&str> = ["references/retired.md", "references/edited.md"]
        .into_iter()
        .chain(cfg!(unix).then_some("references/linked.md"))
        .collect();
    for path in &stale {
        record["files"][path] = serde_json::json!(sha256_hex(written));
    }
    fs::write(&record_path, serde_json::to_vec(&record).unwrap()).unwrap();
    fs::write(dir.join("notes.md"), "unrelated\n").unwrap();

    let output = output_success(
        cli()
            .args(["skill", "export", "--force", "--json"])
            .arg(&dir),
    );
    let report = parse_stdout_json(&output);
    assert_eq!(
        report["removed"],
        serde_json::json!(["references/retired.md"])
    );
    let mut kept = vec![serde_json::json!({"path": "references/edited.md", "reason": "modified"})];
    if cfg!(unix) {
        kept.push(serde_json::json!({"path": "references/linked.md", "reason": "not_a_file"}));
    }
    assert_eq!(report["kept"], serde_json::json!(kept));
    assert!(!dir.join("references/retired.md").exists());
    assert_eq!(
        fs::read_to_string(dir.join("references/edited.md")).unwrap(),
        "my notes\n"
    );
    assert_eq!(fs::read(&outside).unwrap(), written);
    assert_eq!(
        fs::read_to_string(dir.join("notes.md")).unwrap(),
        "unrelated\n"
    );
    assert_eq!(
        fs::read(&skill_md).unwrap(),
        fs::read(source_skill_dir().join("SKILL.md")).unwrap()
    );
    let rewritten: Value = serde_json::from_slice(&fs::read(&record_path).unwrap()).unwrap();
    for path in &stale {
        assert!(rewritten["files"].get(path).is_none(), "{path}");
    }

    // A record naming a path outside the directory refuses a forced export
    // before it writes anything.
    let mut escaping = rewritten.clone();
    escaping["files"]["../escape.md"] = serde_json::json!(sha256_hex(written));
    fs::write(&record_path, serde_json::to_vec(&escaping).unwrap()).unwrap();
    fs::write(&skill_md, "edited again\n").unwrap();
    let refused = output_failure(cli().args(["skill", "export", "--force"]).arg(&dir));
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("leaves the skill directory"),
        "{}",
        String::from_utf8_lossy(&refused.stderr)
    );
    assert_eq!(fs::read_to_string(&skill_md).unwrap(), "edited again\n");
}

/// Top-level help opens with the commands that answer a question from a graph,
/// and `export` presents itself as a copy. Agents read top-level help before
/// their first data command, and without this they printed whole graphs to
/// read them (ModernRelay/omnigraph-evals, results/cli-opus).
#[test]
fn help_opens_with_how_to_answer_a_question() {
    let stdout = stdout_string(&output_success(cli().arg("--help")));
    let lines: Vec<_> = stdout.lines().collect();
    assert_eq!(lines[0], "Answer a question from a graph:", "{stdout}");
    for (line, command) in [
        (1, "omnigraph schema show"),
        (2, "omnigraph query"),
        (3, "omnigraph skill show"),
    ] {
        assert!(lines[line].trim_start().starts_with(command), "{stdout}");
    }

    let export = "Write every node and edge as JSONL, for backup or moving a graph; to answer a question, query it";
    assert!(
        lines.iter().any(|line| line
            .trim_start()
            .strip_prefix("export")
            .is_some_and(|rest| rest.trim() == export)),
        "{stdout}"
    );
    let help = stdout_string(&output_success(cli().args(["export", "--help"])));
    assert_eq!(help.lines().next(), Some(export), "{help}");
}

#[test]
fn help_groups_commands_by_capability() {
    // Help keeps the family ordering and explains the one destination selector
    // and source-only config. Avoid a brittle snapshot of Clap's whole body.
    let output = output_success(cli().arg("--help"));
    let stdout = stdout_string(&output);
    assert!(output.stderr.is_empty(), "{output:?}");

    assert!(
        stdout.contains("--target <NAME|ADDRESS>")
            && stdout.contains("defaults.target")
            && stdout
                .contains("Select resources with --target and account operations with --profile")
            && !stdout.contains("--auth")
            && stdout.contains("--operator-config selects one operator file")
            && stdout.contains("--config supplies deployment sources")
            && stdout.contains(
                "First time using Omnigraph: call the omnigraph skill (`omnigraph skill show`) before a schema or query."
            ),
        "target/capability guidance missing from --help:\n{stdout}"
    );

    // Match command names in the Commands list, not words in descriptions or
    // the capability legend.
    let commands: Vec<_> = stdout
        .split_once("Commands:\n")
        .and_then(|(_, tail)| tail.split_once("\n\n"))
        .unwrap_or_else(|| panic!("Commands list missing from --help:\n{stdout}"))
        .0
        .lines()
        .filter_map(|line| line.strip_prefix("  "))
        .filter(|line| !line.starts_with(' '))
        .filter_map(|line| line.split_whitespace().next())
        .collect();
    let pos = |needle: &str| {
        commands
            .iter()
            .position(|command| *command == needle)
            .unwrap_or_else(|| panic!("'{needle}' not found in --help:\n{stdout}"))
    };
    assert!(
        pos("query") < pos("optimize"),
        "data (any) commands should be listed before direct commands"
    );
    assert!(
        pos("optimize") < pos("cluster"),
        "direct commands should be listed before the control command"
    );

    assert!(pos("formats") < pos("version"));
    let formats = stdout_string(&output_success(cli().args(["formats", "--help"])));
    assert!(formats.contains("Usage: omnigraph formats"), "{formats}");
    assert!(
        formats.contains("--json") && formats.contains("internal format versions"),
        "{formats}"
    );

    // Help must exit before target lookup or deployment input validation.
    let output =
        output_success(cli().args(["cluster", "apply", "--target", "unconfigured", "--help"]));
    assert!(
        stdout_string(&output).contains("Usage: omnigraph cluster apply"),
        "{output:?}"
    );
    assert!(output.stderr.is_empty(), "{output:?}");
}

#[test]
fn graph_vocabulary_help_exposes_only_canonical_export_selection() {
    let root_help = stdout_string(&output_success(cli().arg("--help")));
    assert!(
        !root_help
            .lines()
            .any(|line| line.trim_start().starts_with("ingest")),
        "removed commands must be absent from root help:\n{root_help}"
    );

    let export_help = stdout_string(&output_success(cli().arg("export").arg("--help")));
    assert!(export_help.contains("--type"));
    assert!(!export_help.contains("--table"));

    let removed_table_selector =
        output_failure(cli().arg("export").arg("--table").arg("node:Person"));
    assert!(
        String::from_utf8_lossy(&removed_table_selector.stderr)
            .contains("unexpected argument '--table'"),
        "removed export selector must fail at argument parsing: {removed_table_selector:?}"
    );

    let load_help = stdout_string(&output_success(cli().arg("load").arg("--help")));
    assert!(load_help.contains("existing entities"));
    assert!(!load_help.contains("existing rows"));

    let optimize_help = stdout_string(&output_success(cli().arg("optimize").arg("--help")));
    assert!(optimize_help.contains("backing dataset"));

    let cleanup_help = stdout_string(&output_success(cli().arg("cleanup").arg("--help")));
    assert!(cleanup_help.contains("backing dataset"));
    assert!(cleanup_help.contains("graph commits to keep on every live branch"));
    assert!(!cleanup_help.contains("per dataset"));
    // Without --confirm, cleanup echoes its policy and enumerates nothing.
    assert!(cleanup_help.contains("it lists no"), "{cleanup_help}");
    assert!(
        !cleanup_help.contains("what would be removed"),
        "{cleanup_help}"
    );

    // Inline init addresses local storage or an inline `s3://` graph; other
    // cloud URIs refuse.
    let init_help = stdout_string(&output_success(cli().arg("init").arg("--help")));
    let uri_help = init_help
        .lines()
        .find(|line| line.trim_start().starts_with("[URI]"))
        .unwrap_or_else(|| panic!("[URI] missing from init --help:\n{init_help}"));
    assert!(
        uri_help.contains("Local graph path, `file://` URI or inline `s3://` graph address"),
        "{uri_help}"
    );
    assert!(!uri_help.contains("az://"), "{uri_help}");

    // Exit 4 describes the whole command, including any earlier effects.
    let mutate_help = stdout_string(&output_success(cli().arg("mutate").arg("--help")));
    assert!(
        mutate_help.contains(
            "In both embedded and served modes, a verified mismatch exits 4 only if the command had no earlier effects."
        ),
        "{mutate_help}"
    );
    assert!(!mutate_help.contains("1 embedded"), "{mutate_help}");

    // Members are the organization's active members; nothing enrolls them.
    let cluster_help = stdout_string(&output_success(cli().arg("cluster").arg("--help")));
    assert!(
        cluster_help.contains("active members and their identity eligibility"),
        "{cluster_help}"
    );
    assert!(!cluster_help.contains("enrolled"), "{cluster_help}");

    let embed_help = stdout_string(&output_success(cli().arg("embed").arg("--help")));
    assert!(embed_help.contains("matching records"));
    assert!(!embed_help.contains("matching entities"));

    let schema_apply_help = stdout_string(&output_success(
        cli().arg("schema").arg("apply").arg("--help"),
    ));
    assert!(schema_apply_help.contains("property or type"));
    assert!(schema_apply_help.contains("graph-manifest version"));
}

#[test]
fn init_creates_graph_successfully_on_missing_local_directory() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    let schema = fixture("test.pg");

    let output = output_success(cli().arg("init").arg("--schema").arg(&schema).arg(&graph));
    let stdout = stdout_string(&output);

    assert!(stdout.contains("initialized"));
    assert!(!graph.join("_schema.pg").exists());
    assert!(graph.join("__manifest").exists());
    // RFC-008 stage 3: init no longer scaffolds the legacy config file.
    assert!(!temp.path().join("omnigraph.yaml").exists());
}

#[test]
fn schema_show_preserves_plain_source_and_json_contract() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    let source = fs::read_to_string(fixture("test.pg")).unwrap();

    let plain = output_success(cli().args(["schema", "show"]).arg("--target").arg(&graph));
    assert_eq!(stdout_string(&plain).trim_end(), source.trim_end());
    let json = output_success(
        cli()
            .args(["schema", "show", "--json"])
            .arg("--target")
            .arg(&graph),
    );
    let payload: Value = serde_json::from_slice(&json.stdout).unwrap();
    assert_eq!(
        payload,
        serde_json::json!({
            "schema_source": source,
            "system_columns": { "id": "__id", "src": "__src", "dst": "__dst" },
            "catalogue_source": omnigraph_compiler::catalogue_declarations()
        })
    );
}

#[test]
fn schema_plan_json_reports_supported_additive_change() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    let schema_path = temp.path().join("next.pg");
    init_graph(&graph);

    let next_schema = fs::read_to_string(fixture("test.pg")).unwrap().replace(
        "    age: I32?\n}",
        "    age: I32?\n    nickname: String?\n}",
    );
    fs::write(&schema_path, next_schema).unwrap();

    let output = output_success(
        cli()
            .arg("schema")
            .arg("plan")
            .arg("--schema")
            .arg(&schema_path)
            .arg("--json")
            .arg("--target")
            .arg(&graph),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();

    assert_eq!(payload["supported"], true);
    assert_eq!(payload["step_count"], 1);
    assert_eq!(payload["steps"][0]["kind"], "add_property");
    assert_eq!(payload["steps"][0]["type_kind"], "node");
    assert_eq!(payload["steps"][0]["type_name"], "Person");
    assert_eq!(payload["steps"][0]["property_name"], "nickname");
    assert!(payload.get("one_way_constructs").is_none(), "{payload}");
}

#[test]
fn schema_plan_with_server_flag_errors_wrong_plane() {
    let temp = tempdir().unwrap();
    let server = support::managed_http::IntentApiFixture::graph(Vec::new());
    for command in ["plan", "apply"] {
        for schema in [fixture("test.pg"), temp.path().join("missing.pg")] {
            let output = output_failure(
                cli()
                    .args(["schema", command, "--schema"])
                    .arg(&schema)
                    .args(["--target"])
                    .fixture_target(&server.origin),
            );
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                stderr.contains("not available for this target kind and scope"),
                "{stderr}"
            );
            assert!(output.stdout.is_empty());
            assert!(server.requests().is_empty());
        }
    }
    server.assert_complete();
}

#[test]
fn schema_plan_json_reports_unsupported_type_change() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    let schema_path = temp.path().join("breaking.pg");
    init_graph(&graph);

    let breaking_schema = fs::read_to_string(fixture("test.pg"))
        .unwrap()
        .replace("age: I32?", "age: I64?");
    fs::write(&schema_path, breaking_schema).unwrap();

    let output = output_success(
        cli()
            .arg("schema")
            .arg("plan")
            .arg("--schema")
            .arg(&schema_path)
            .arg("--json")
            .arg("--target")
            .arg(&graph),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();

    assert_eq!(payload["supported"], false);
    assert!(payload["steps"].as_array().unwrap().iter().any(|step| {
        step["kind"] == "unsupported_change"
            && step["entity"]
                .as_str()
                .unwrap_or_default()
                .contains("Person.age")
    }));
}

#[test]
fn schema_apply_json_applies_supported_migration() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    let schema_path = temp.path().join("next.pg");
    init_graph(&graph);
    load_fixture(&graph);
    let read = |source: &str| {
        parse_stdout_json(&output_success(
            cli()
                .args(["query", "people", "-e", source, "--json", "--target"])
                .arg(&graph),
        ))
    };
    let before = read(
        "query people() { match { $p: Person } return { $p.name, $p.age } order { $p.name } }",
    );
    assert!(before["row_count"].as_u64().unwrap() > 0);

    let next_schema = fs::read_to_string(fixture("test.pg")).unwrap().replace(
        "    age: I32?\n}",
        "    age: I32?\n    nickname: String?\n}",
    );
    fs::write(&schema_path, next_schema).unwrap();

    let output = output_success(
        cli()
            .arg("schema")
            .arg("apply")
            .arg("--schema")
            .arg(&schema_path)
            .arg("--json")
            .arg("--target")
            .arg(&graph),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();

    assert_eq!(payload["supported"], true);
    assert_eq!(payload["applied"], true);
    assert_eq!(payload["step_count"], 1);

    // This preserves the old HTTP mirror's AddProperty row-preservation
    // assertion at the supported standalone CLI boundary.
    let after = read(
        "query people() { match { $p: Person } return { $p.name, $p.age, $p.nickname is null as $nickname_is_null } order { $p.name } }",
    );
    assert_eq!(after["row_count"], before["row_count"]);
    let mut rows = after["rows"].as_array().unwrap().clone();
    for row in &mut rows {
        assert_eq!(
            row.as_object_mut().unwrap().remove("nickname_is_null"),
            Some(Value::Bool(true))
        );
    }
    assert_eq!(Value::Array(rows), before["rows"]);

    let db = tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(Omnigraph::open(graph.to_string_lossy().as_ref()))
        .unwrap();
    assert!(
        db.catalog().node_types["Person"]
            .properties
            .contains_key("nickname")
    );
}

#[test]
fn schema_apply_human_reports_noop() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    let schema_path = fixture("test.pg");
    init_graph(&graph);

    let output = output_success(
        cli()
            .arg("schema")
            .arg("apply")
            .arg("--schema")
            .arg(&schema_path)
            .arg("--target")
            .arg(&graph),
    );
    let stdout = stdout_string(&output);

    assert!(stdout.contains("applied: no"));
    assert!(stdout.contains("graph_manifest_version:"));
    assert!(stdout.contains("no schema changes"));

    let source_only = temp.path().join("commented.pg");
    fs::write(
        &source_only,
        format!(
            "// Updated schema documentation.\n{}",
            fs::read_to_string(&schema_path).unwrap()
        ),
    )
    .unwrap();
    let stdout = stdout_string(&output_success(
        cli()
            .args(["schema", "apply", "--schema"])
            .arg(&source_only)
            .arg("--target")
            .arg(&graph),
    ));
    // A text change that keeps the accepted schema publishes nothing: the
    // stored source an older binary re-parses stays as it was.
    assert!(stdout.contains("applied: no"), "{stdout}");
    assert!(stdout.contains("no schema changes"), "{stdout}");
    let shown = stdout_string(&output_success(
        cli().args(["schema", "show", "--target"]).arg(&graph),
    ));
    assert!(!shown.contains("Updated schema documentation"), "{shown}");

    let plan = stdout_string(&output_success(
        cli()
            .args(["schema", "plan", "--schema"])
            .arg(&source_only)
            .arg("--target")
            .arg(&graph),
    ));
    assert!(
        plan.contains("no schema changes; an apply publishes nothing"),
        "{plan}"
    );
}

/// Every row of the one-way table is named by `schema plan` and `schema
/// apply` before and as it is stored, with the line that says what it costs;
/// a plan with no step names nothing, since its apply stores nothing.
#[test]
fn schema_plan_and_apply_name_each_one_way_construct() {
    use omnigraph_compiler::schema::one_way::{ONE_WAY_CONSTRUCTS, one_way_note};
    for row in ONE_WAY_CONSTRUCTS {
        let temp = tempdir().unwrap();
        let graph = graph_path(temp.path());
        let before = temp.path().join("before.pg");
        let after = temp.path().join("after.pg");
        fs::write(&before, row.before).unwrap();
        fs::write(&after, row.after).unwrap();
        output_success(cli().arg("init").arg("--schema").arg(&before).arg(&graph));
        for command in ["plan", "apply"] {
            let output = output_success(
                cli()
                    .args(["schema", command, "--json", "--schema"])
                    .arg(&after)
                    .arg("--target")
                    .arg(&graph),
            );
            let payload: Value = serde_json::from_slice(&output.stdout).unwrap();
            let named: Vec<_> = payload["one_way_constructs"]
                .as_array()
                .unwrap_or_else(|| panic!("{} {command}: {payload}", row.id))
                .iter()
                .map(|c| c["construct"].as_str().unwrap())
                .collect();
            assert!(named.contains(&row.id), "{} {command}: {payload}", row.id);
            // Each construct names the first release that reads it, and the
            // note the latest of those releases.
            let releases: Vec<_> = payload["one_way_constructs"]
                .as_array()
                .unwrap()
                .iter()
                .map(|c| c["first_release"].as_str().unwrap())
                .collect();
            assert!(releases.contains(&row.first_release), "{payload}");
            assert_eq!(
                payload["one_way_note"],
                one_way_note(releases).unwrap(),
                "{payload}"
            );
        }
    }

    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    let omitted = temp.path().join("omitted.pg");
    let explicit = temp.path().join("explicit.pg");
    fs::write(&omitted, "node Doc { slug: String @key emb: Vector(2) }\n").unwrap();
    fs::write(
        &explicit,
        "node Doc { slug: String @key emb: Vector(2, distance: l2) }\n",
    )
    .unwrap();
    output_success(cli().arg("init").arg("--schema").arg(&omitted).arg(&graph));
    for command in ["plan", "apply"] {
        let output = output_success(
            cli()
                .args(["schema", command, "--json", "--schema"])
                .arg(&explicit)
                .arg("--target")
                .arg(&graph),
        );
        let payload: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(payload["step_count"], 0, "{payload}");
        assert!(payload.get("one_way_constructs").is_none(), "{payload}");
        assert!(payload.get("one_way_note").is_none(), "{payload}");
        if command == "apply" {
            assert_eq!(payload["applied"], false, "{payload}");
        }
    }
    let shown = stdout_string(&output_success(
        cli().args(["schema", "show", "--target"]).arg(&graph),
    ));
    assert!(!shown.contains("distance"), "{shown}");
}

#[test]
fn schema_apply_json_renames_type_and_updates_snapshot() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    let schema_path = temp.path().join("rename.pg");
    init_graph(&graph);

    let renamed_schema = fs::read_to_string(fixture("test.pg"))
        .unwrap()
        .replace("node Person {\n", "node Human @rename_from(Person) {\n")
        .replace("edge Knows: Person -> Person", "edge Knows: Human -> Human")
        .replace(
            "edge WorksAt: Person -> Company",
            "edge WorksAt: Human -> Company",
        );
    fs::write(&schema_path, renamed_schema).unwrap();

    let output = output_success(
        cli()
            .arg("schema")
            .arg("apply")
            .arg("--schema")
            .arg(&schema_path)
            .arg("--json")
            .arg("--target")
            .arg(&graph),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(payload["applied"], true);

    let db = tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(Omnigraph::open(graph.to_string_lossy().as_ref()))
        .unwrap();
    let snapshot = tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(db.snapshot_of(ReadTarget::branch("main")))
        .unwrap();
    assert!(snapshot.dataset("node:Human").is_some());
    assert!(snapshot.dataset("node:Person").is_none());
}

#[test]
fn schema_apply_json_renames_property_and_updates_catalog() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    let schema_path = temp.path().join("rename-property.pg");
    init_graph(&graph);

    let renamed_schema = fs::read_to_string(fixture("test.pg"))
        .unwrap()
        .replace("age: I32?", "years: I32? @rename_from(age)");
    fs::write(&schema_path, renamed_schema).unwrap();

    let output = output_success(
        cli()
            .arg("schema")
            .arg("apply")
            .arg("--schema")
            .arg(&schema_path)
            .arg("--json")
            .arg("--target")
            .arg(&graph),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(payload["applied"], true);

    let db = tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(Omnigraph::open(graph.to_string_lossy().as_ref()))
        .unwrap();
    let person = &db.catalog().node_types["Person"];
    assert!(person.properties.contains_key("years"));
    assert!(!person.properties.contains_key("age"));
}

#[test]
fn schema_apply_json_adds_index_for_existing_property() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    let schema_path = temp.path().join("index.pg");
    init_graph(&graph);

    let before_index_count = tokio::runtime::Runtime::new().unwrap().block_on(async {
        let db = Omnigraph::open(graph.to_string_lossy().as_ref())
            .await
            .unwrap();
        let snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
        let dataset = snapshot.open_dataset("node:Person").await.unwrap();
        dataset.load_indices().await.unwrap().len()
    });

    let indexed_schema = fs::read_to_string(fixture("test.pg"))
        .unwrap()
        .replace("name: String @key", "name: String @key @index");
    fs::write(&schema_path, indexed_schema).unwrap();

    let output = output_success(
        cli()
            .arg("schema")
            .arg("apply")
            .arg("--schema")
            .arg(&schema_path)
            .arg("--json")
            .arg("--target")
            .arg(&graph),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(payload["applied"], true);

    let after_index_count = tokio::runtime::Runtime::new().unwrap().block_on(async {
        let db = Omnigraph::open(graph.to_string_lossy().as_ref())
            .await
            .unwrap();
        let snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
        let dataset = snapshot.open_dataset("node:Person").await.unwrap();
        dataset.load_indices().await.unwrap().len()
    });
    // `schema apply` records the `@index` intent but defers the physical
    // index build (materialized later by ensure_indices/optimize; on this empty
    // table nothing builds anyway). So the physical index count is unchanged.
    assert_eq!(
        after_index_count, before_index_count,
        "schema apply records @index intent but defers the physical build"
    );
}

#[test]
fn schema_apply_rejects_unsupported_plan() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    let schema_path = temp.path().join("breaking.pg");
    init_graph(&graph);

    let breaking_schema = fs::read_to_string(fixture("test.pg"))
        .unwrap()
        .replace("age: I32?", "age: I64?");
    fs::write(&schema_path, breaking_schema).unwrap();

    let output = output_failure(
        cli()
            .arg("schema")
            .arg("apply")
            .arg("--schema")
            .arg(&schema_path)
            .arg("--target")
            .arg(&graph),
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("changing property type"));
}

#[test]
fn schema_apply_rejects_when_non_main_branch_exists() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    let schema_path = temp.path().join("next.pg");
    init_graph(&graph);
    output_success(
        cli()
            .arg("branch")
            .arg("create")
            .arg("--from")
            .arg("main")
            .arg("--target")
            .arg(&graph)
            .arg("feature"),
    );

    let next_schema = fs::read_to_string(fixture("test.pg")).unwrap().replace(
        "    age: I32?\n}",
        "    age: I32?\n    nickname: String?\n}",
    );
    fs::write(&schema_path, next_schema).unwrap();

    let output = output_failure(
        cli()
            .arg("schema")
            .arg("apply")
            .arg("--schema")
            .arg(&schema_path)
            .arg("--target")
            .arg(&graph),
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("schema apply requires a graph with only main"));
}

#[test]
fn schema_apply_drop_step_has_no_mode_and_the_removed_flag_is_refused() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    let schema_path = temp.path().join("drop-age.pg");
    init_graph(&graph);

    // Drop the nullable `age` column.
    let next_schema = fs::read_to_string(fixture("test.pg"))
        .unwrap()
        .replace("    age: I32?\n", "");
    fs::write(&schema_path, next_schema).unwrap();

    // A drop reclaims nothing at apply, so no flag opts into one: a script
    // still passing `--allow-data-loss` fails before touching the graph.
    for command in ["plan", "apply"] {
        let refused = output_failure(
            cli()
                .arg("schema")
                .arg(command)
                .arg("--schema")
                .arg(&schema_path)
                .arg("--allow-data-loss")
                .arg("--target")
                .arg(&graph),
        );
        let stderr = String::from_utf8_lossy(&refused.stderr);
        assert!(
            stderr.contains("unexpected argument '--allow-data-loss'"),
            "schema {command}: {stderr}"
        );
    }

    let output = output_success(
        cli()
            .arg("schema")
            .arg("apply")
            .arg("--schema")
            .arg(&schema_path)
            .arg("--json")
            .arg("--target")
            .arg(&graph),
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(payload["applied"], true);
    let drop_step = payload["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["kind"] == "drop_property")
        .expect("plan should include a drop_property step");
    assert_eq!(
        drop_step,
        &serde_json::json!({
            "kind": "drop_property",
            "type_kind": "node",
            "type_name": "Person",
            "property_name": "age",
        })
    );
}

#[test]
fn schema_plan_parity_cli_and_sdk() {
    // Same .pg through `Omnigraph::plan_schema` (SDK) and
    // `omnigraph schema plan --json` (CLI). Asserts the steps array is
    // byte-identical after JSON round-trip. HTTP doesn't expose a
    // separate /schema/plan route — that side of parity is covered by
    // the HTTP drop tests, which exercise apply with identical fixtures.
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    init_graph(&graph);
    let schema_path = temp.path().join("plan-parity.pg");
    let next_schema = fs::read_to_string(fixture("test.pg")).unwrap().replace(
        "    age: I32?\n}",
        "    age: I32?\n    nickname: String?\n}",
    );
    fs::write(&schema_path, &next_schema).unwrap();

    // CLI side.
    let cli_output = output_success(
        cli()
            .arg("schema")
            .arg("plan")
            .arg("--schema")
            .arg(&schema_path)
            .arg("--json")
            .arg("--target")
            .arg(&graph),
    );
    let cli_payload: Value = serde_json::from_slice(&cli_output.stdout).unwrap();

    // SDK side: open graph, call plan_schema.
    let plan = tokio::runtime::Runtime::new().unwrap().block_on(async {
        let db = Omnigraph::open(graph.to_string_lossy().as_ref())
            .await
            .unwrap();
        db.plan_schema(&next_schema).await.unwrap()
    });
    let sdk_steps = serde_json::to_value(&plan.steps).unwrap();

    assert_eq!(
        cli_payload["steps"], sdk_steps,
        "CLI plan steps must match SDK plan steps for identical input",
    );
    assert_eq!(cli_payload["supported"], plan.supported);
}

#[test]
fn graphs_subcommand_help_lists_list_only() {
    let output = output_success(cli().arg("graphs").arg("--help"));
    let stdout = stdout_string(&output);
    assert!(
        stdout.contains("list"),
        "expected `list` subcommand in help output:\n{stdout}"
    );
    let lowered = stdout.to_lowercase();
    assert!(
        !lowered.contains("create a new graph"),
        "graph create should not be in v0.6.0 help; got:\n{stdout}"
    );
    assert!(
        !lowered.contains("delete a graph"),
        "graph delete should not be in v0.6.0 help; got:\n{stdout}"
    );
}

#[test]
fn explicit_graph_discovery_preserves_jwt_shaped_static_catalog_and_skips_context() {
    use crate::support::managed_http::{IntentApiFixture, IntentReply};
    use base64::Engine;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let directory = tempdir().unwrap();
    fs::create_dir(directory.path().join(".omnigraph")).unwrap();
    fs::write(
        directory.path().join(".omnigraph/context"),
        "malformed context",
    )
    .unwrap();
    let claims = serde_json::json!({"version":2,"iss":"https://issuer.example","aud":"urn:omnigraph:data:c",
        "sub":"alice","account_id":"a","cluster_id":"c","cluster_incarnation":"i",
        "principal_kind":"human","assurance":"verified_human","iat":1,"exp":3601,"jti":"j"});
    let token = format!(
        "header.{}.signature",
        URL_SAFE_NO_PAD.encode(claims.to_string())
    );
    for (discovery, json_output) in [(false, false), (false, true), (true, true)] {
        let reply = if discovery {
            serde_json::json!({"graphs":[{"graph_id":"alpha","display_name":"alpha"}]})
        } else {
            serde_json::json!({"graphs":[{"graph_id":"alpha","uri":"file:///private/alpha","state":"ready","read_available":true,"write_available":true,"action":"none"},{"graph_id":"beta","uri":"file:///private/beta","state":"blocked","read_available":false,"write_available":false,"failure":"open_failed","action":"apply_correction_or_restart"}]})
        };
        let server = IntentApiFixture::graph(vec![IntentReply::json(200, reply.clone())]);
        let operator = KeyedServer::new(&server.origin);
        let mut command = cli();
        command
            .current_dir(directory.path())
            .envs(operator.env(&token))
            .args(["graphs", "list", "--target"])
            .fixture_target(&server.origin);
        if json_output {
            command.arg("--json");
        }
        if discovery {
            command.arg("--discovery");
        }
        let output = output_success(&mut command);
        if json_output {
            let actual: Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(actual, reply);
        } else {
            assert_eq!(
                stdout_string(&output),
                "alpha\tready\tfile:///private/alpha\nbeta\tblocked\tfile:///private/beta\n"
            );
        }
        assert_eq!(
            server.workflow_requests()[0].path,
            if discovery {
                "/graphs/discovery"
            } else {
                "/graphs"
            }
        );
        assert_eq!(
            server.workflow_requests()[0].headers["authorization"],
            format!("Bearer {token}")
        );
        server.assert_complete();
    }
}

#[test]
fn init_rejects_two_explicit_destinations() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    let output = output_failure(
        cli()
            .args(["init", "--schema"])
            .arg(fixture("test.pg"))
            .args(["--target", "file:///elsewhere/graph.omni"])
            .arg(&graph),
    );
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("init URI and --target are mutually exclusive")
    );
    assert!(!graph.exists());
}

#[test]
fn init_rejects_managed_profile_selection() {
    let temp = tempdir().unwrap();
    let graph = graph_path(temp.path());
    let output = output_failure(
        cli()
            .args(["init", "--schema"])
            .arg(fixture("test.pg"))
            .args(["--profile", "localdev"])
            .arg(&graph),
    );
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("init does not accept --profile"),
        "{output:?}"
    );
    assert!(!graph.exists());
}

#[test]
fn graphs_list_rejects_direct_storage() {
    let output = output_failure(cli().args(["graphs", "list", "--target", "/tmp/local"]));
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("not available for this target kind and scope")
    );
}

#[test]
fn graphs_list_rejects_graph_selector() {
    let output = output_failure(cli().args([
        "graphs",
        "list",
        "--target",
        "http://127.0.0.1:9",
        "--graph",
        "atlas",
    ]));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("graphs list does not accept --graph")
    );
}

#[test]
fn graphs_list_requires_a_target_and_rejects_legacy_ambient_selection() {
    for (profile, expected) in [("", "target_required"), ("prod", "target_required")] {
        let output = output_failure(
            cli()
                .env("OMNIGRAPH_PROFILE", profile)
                .args(["graphs", "list"]),
        );
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(expected),
            "{output:?}"
        );
        assert!(output.stdout.is_empty());
    }
}

#[test]
fn graphs_list_rejects_named_direct_targets() {
    let home = tempfile::tempdir().unwrap();
    fs::write(home.path().join("config.yaml"), "version: 1\ntargets:\n  graph:\n    kind: direct\n    scope: graph\n    uri: file:///data/dev.omni\n  root:\n    kind: direct\n    scope: root\n    uri: file:///data/root\n").unwrap();
    for target in ["graph", "root"] {
        let output = output_failure(
            cli()
                .env("OMNIGRAPH_HOME", home.path())
                .args(["graphs", "list", "--target", target]),
        );
        assert!(
            String::from_utf8_lossy(&output.stderr)
                .contains("not available for this target kind and scope"),
            "{output:?}"
        );
    }
}

#[test]
fn graphs_list_rejects_as_actor() {
    let output = output_failure(cli().args(["graphs", "list", "--as", "act-op"]));
    assert!(String::from_utf8_lossy(&output.stderr).contains("graphs list does not accept --as"));
}

#[test]
fn operator_config_selection_validation_and_inspection_are_offline() {
    let home = tempfile::tempdir().unwrap();
    let selected = tempfile::tempdir().unwrap();
    let trap = crate::support::managed_http::IntentApiFixture::new(vec![]);
    // Explicit file selection replaces the home file; it does not merge it.
    fs::write(home.path().join("config.yaml"), "invalid: [").unwrap();
    let config = selected.path().join("operator.yaml");
    fs::write(
        &config,
        format!(
            r#"version: 1
profiles:
  account:
    api: {}
    organization_id: account-one
    auth:
      provider: token
      source: {{env: CLI_TEST_ABSENT_TOKEN}}
  other:
    api: https://other.example.test
    organization_id: account-two
    auth: {{provider: omnigraph}}
targets:
  cluster:
    kind: managed
    profile: account
    cluster_id: cluster-one
    cluster_incarnation: inc-one
    default_graph: knowledge
defaults:
  profile: other
  target: cluster
"#,
            trap.origin
        ),
    )
    .unwrap();
    let before = fs::read(&config).unwrap();
    let invoke = |args: &[&str]| {
        let mut command = cli();
        command
            .env("OMNIGRAPH_HOME", home.path())
            .env_remove("CLI_TEST_ABSENT_TOKEN")
            .arg("--operator-config")
            .arg(&config)
            .args(args);
        command
    };
    let valid = parse_stdout_json(&output_success(&mut invoke(&[
        "config", "validate", "--json",
    ])));
    assert_eq!(valid, serde_json::json!({"valid": true, "version": 1}));
    let inspected = parse_stdout_json(&output_success(&mut invoke(&[
        "target",
        "inspect",
        "cluster",
        "--resolved",
        "--json",
    ])));
    assert_eq!(inspected["target"]["profile"], "account");
    assert_eq!(inspected["profile"]["organization_id"], "account-one");
    assert_eq!(inspected["identity"]["status"], "unknown");
    let credential = parse_stdout_json(&output_success(&mut invoke(&[
        "credentials",
        "status",
        "--profile",
        "account",
        "--json",
    ])));
    assert_eq!(credential["availability"], "absent");
    assert_eq!(credential["profile"], "account");
    assert_eq!(credential["owner"]["kind"], "profile");
    for args in [
        vec!["cluster", "list", "--target", "cluster"],
        vec!["branch", "list", "--profile", "account"],
        vec![
            "cluster",
            "list",
            "--profile",
            "account",
            "--target",
            "cluster",
        ],
        vec!["config", "validate", "--auth", "automation"],
        vec![
            "credentials",
            "status",
            "--profile",
            "account",
            "--auth",
            "automation",
        ],
        vec!["credentials", "status", "--auth", "automation"],
        vec![
            "branch",
            "list",
            "--target",
            "cluster",
            "--profile",
            "other",
        ],
        vec![
            "branch",
            "list",
            "--target",
            "cluster",
            "--auth",
            "automation",
        ],
        vec![
            "cluster",
            "status",
            "--target",
            "cluster",
            "--profile",
            "other",
        ],
        vec!["login", "--profile", "account", "--auth", "automation"],
        vec![
            "config",
            "rename-auth",
            "automation",
            "renamed",
            "--profile",
            "account",
        ],
    ] {
        output_failure(&mut invoke(&args));
    }
    for selector in ["--profile", "--operator-config", "--target"] {
        let output = output_failure(
            cli()
                .env("OMNIGRAPH_HOME", home.path())
                .args([selector, "one", "cluster", "status", selector, "two"]),
        );
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("cannot be used multiple times"),
            "{output:?}"
        );
    }
    for args in [
        vec!["cluster", "list", "--connection", "account"],
        vec!["query", "--target", "cluster", "--auth", "old", "-e", "q"],
        vec!["config", "rename-auth", "server", "old", "first", "second"],
        vec!["config", "rename-connection", "account", "renamed"],
    ] {
        let output = output_failure(&mut invoke(&args));
        assert_eq!(output.status.code(), Some(64), "{output:?}");
        assert!(output.stdout.is_empty(), "{output:?}");
    }
    assert_eq!(fs::read(&config).unwrap(), before);
    assert!(trap.requests().is_empty());
    trap.assert_complete();
}

#[test]
fn operator_config_clean_slate_refuses_legacy_and_ambiguous_documents() {
    let home = tempfile::tempdir().unwrap();
    let config = home.path().join("operator.yaml");
    for source in [
        "version: 1\nconnections: {}\n",
        "version: 1\ndefaults: {connection: old}\n",
        "version: 1\nprofiles:\n  old: {api: https://example.test, organization_id: org, auth: {human: {provider: omnigraph}}}\n",
        "version: 1\nprofiles:\n  old: {api: https://example.test, organization_id: org, default_auth: human, auth: {provider: omnigraph}}\n",
        "version: 1\nprofiles:\n  account: {api: https://example.test, organization_id: org, auth: {provider: omnigraph}}\ntargets:\n  old: {kind: managed, connection: account, cluster_id: cluster, cluster_incarnation: one}\n",
        "version: 1\nprofiles:\n  account: {api: https://example.test, organization_id: org, auth: {provider: omnigraph}}\ntargets:\n  old: {kind: managed, profile: account, auth: human, cluster_id: cluster, cluster_incarnation: one}\n",
        "target_config_version: 1\ntargets: {}\n",
        "version: 2\n",
        "version: 1\nversion: 1\n",
        "version: 1\noperator: {actor: act-old}\n",
        "version: 1\nservers: {}\n",
        "version: 1\nunknown: value\n",
        "version: 1\n---\nversion: 1\n",
        "version: 1\ntargets:\n  old: {kind: server, endpoint: https://example.test, credential: old}\n",
        "version: 1\ntargets:\n  old: {kind: server, endpoint: https://example.test, auth: anonymous}\n",
        "version: 1\ntargets:\n  old: {kind: server, endpoint: https://example.test, auth: {named: {provider: anonymous}}}\n",
        "version: 1\ntargets:\n  old: {kind: server, endpoint: https://example.test, auth: {provider: anonymous}, default_auth: named}\n",
        "version: 1\nconnections:\n  old: {api: http://127.0.0.1:9, organization_id: org, auth: {token: {provider: token, source: {env: UNUSED}}}}\n",
        "version: 1\ntargets:\n  old: {kind: server, endpoint: http://127.0.0.1:9, auth: {token: {provider: token, source: {env: UNUSED}}}}\n",
    ] {
        fs::write(&config, source).unwrap();
        let before = fs::read(&config).unwrap();
        output_failure(
            cli()
                .env("OMNIGRAPH_HOME", home.path())
                .arg("--operator-config")
                .arg(&config)
                .args(["config", "validate", "--json"]),
        );
        assert_eq!(fs::read(&config).unwrap(), before);
        assert!(!home.path().join("credentials").exists());
    }
    // Selecting a missing explicit file cannot fall back to a valid home file.
    fs::write(home.path().join("config.yaml"), "version: 1\n").unwrap();
    output_failure(
        cli()
            .env("OMNIGRAPH_HOME", home.path())
            .arg("--operator-config")
            .arg(home.path().join("missing.yaml"))
            .args(["config", "validate"]),
    );
}

/// `version` is the operator file's contract. Commands read a file with
/// fields this CLI does not know and ignore them; `config validate` refuses
/// them, and so does every edit, which would otherwise drop them, leaving the
/// file as it was. A file of another version refuses, naming the one read.
#[test]
fn operator_file_fields_this_cli_does_not_know_are_read_but_never_validated_or_edited() {
    let home = tempdir().unwrap();
    let config = home.path().join("config.yaml");
    let source = "version: 1\nstudio: {theme: dark}\ntargets:\n  s:\n    kind: server\n    \
                  endpoint: https://graph.example\n    auth: {provider: anonymous}\n    \
                  colour: blue\n    default_graph: kb\n";
    fs::write(&config, source).unwrap();
    let invoke = |args: &[&str]| {
        let mut command = cli();
        command.env("OMNIGRAPH_HOME", home.path()).args(args);
        command
    };
    let listed = parse_stdout_json(&output_success(&mut invoke(&["target", "list", "--json"])));
    assert_eq!(
        listed,
        serde_json::json!({"s": {"kind": "server", "endpoint": "https://graph.example/",
            "auth": {"provider": "anonymous"}, "default_graph": "kb"}})
    );
    let target =
        r#"{"kind":"server","endpoint":"https://other.example","auth":{"provider":"anonymous"}}"#;
    for (args, stdin) in [
        (vec!["config", "validate"], None),
        (vec!["config", "rename-target", "s", "t"], None),
        (vec!["target", "add", "t"], Some(target)),
    ] {
        let output = invoke(&args)
            .write_stdin(stdin.unwrap_or_default())
            .output()
            .unwrap();
        assert!(!output.status.success(), "{args:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("studio, targets.s.colour"),
            "{args:?}: {stderr}"
        );
        assert!(stderr.contains("Update omnigraph"), "{args:?}: {stderr}");
        assert_eq!(fs::read_to_string(&config).unwrap(), source, "{args:?}");
    }

    // A target piped to `target add` is written as read, so one with a field
    // this CLI does not know refuses too.
    fs::write(&config, "version: 1\n").unwrap();
    let output = invoke(&["target", "add", "t"])
        .write_stdin(target.replace(r#""kind""#, r#""colour":"blue","kind""#))
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("colour"));
    assert_eq!(fs::read_to_string(&config).unwrap(), "version: 1\n");

    // A key given twice is refused, at any depth, rather than read as its
    // last value.
    for duplicated in [
        target.replace(
            r#""endpoint""#,
            r#""endpoint":"https://first.example","endpoint""#,
        ),
        target.replace(
            r#""provider":"anonymous""#,
            r#""provider":"anonymous","provider":"anonymous""#,
        ),
    ] {
        let output = invoke(&["target", "add", "t"])
            .write_stdin(duplicated.clone())
            .output()
            .unwrap();
        assert!(!output.status.success(), "{duplicated}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("duplicate field"), "{duplicated}: {stderr}");
        assert_eq!(fs::read_to_string(&config).unwrap(), "version: 1\n");
    }

    fs::write(&config, "version: 2\ntargets: {s: {kind: satellite}}\n").unwrap();
    let output = output_failure(&mut invoke(&["target", "list"]));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("the operator file is version 2, and this omnigraph reads version 1"),
        "{stderr}"
    );
}

#[test]
fn server_target_uses_one_auth_source_without_fallback() {
    let home = tempfile::tempdir().unwrap();
    let server = crate::support::managed_http::IntentApiFixture::graph(vec![]);
    let config = home.path().join("config.yaml");
    fs::write(
        &config,
        format!(
            r#"version: 1
targets:
  server:
    kind: server
    endpoint: {}
    auth:
      provider: token
      source: {{env: CLI_TEST_SELECTED_TOKEN}}
"#,
            server.origin
        ),
    )
    .unwrap();
    let before = fs::read(&config).unwrap();
    // The sole configured source cannot fall back to the retired keyed or
    // unkeyed token variables when it is absent.
    output_failure(
        cli()
            .env("OMNIGRAPH_HOME", home.path())
            .env_remove("CLI_TEST_SELECTED_TOKEN")
            .env("OMNIGRAPH_TOKEN_SERVER", "must-not-be-used")
            .env("OMNIGRAPH_BEARER_TOKEN", "must-not-be-used")
            .args([
                "--target",
                "server",
                "--graph",
                "knowledge",
                "branch",
                "list",
            ]),
    );
    let status = parse_stdout_json(&output_success(
        cli()
            .env("OMNIGRAPH_HOME", home.path())
            .env("CLI_TEST_SELECTED_TOKEN", "present-but-not-read")
            .args(["credentials", "status", "--target", "server", "--json"]),
    ));
    assert_eq!(status["availability"], "present");
    assert_eq!(status["server_validity"], "unverified");
    assert_eq!(fs::read(&config).unwrap(), before);
    assert!(server.requests().is_empty());
    server.assert_complete();
}

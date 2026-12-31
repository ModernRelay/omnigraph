//! The embedded/remote parity referee (RFC-009).
//!
//! For every CLI verb with an `is_remote` fork, run the identical
//! invocation against (a) the local graph directly and (b) a spawned
//! server on a twin copy of the same graph. Actor-bearing operations use the
//! SAME actor on both arms (explicit local `--as act-parity` where supported;
//! remote bearer token resolving to `act-parity`).
//! Scrub the declared-volatile allowlist
//! (`support::scrub_volatile` — ids, wall-clock, transport locations);
//! everything else must match exactly.
//!
//! This test PINS behavior; it does not idealize it. Genuine divergences
//! discovered here are recorded in `KNOWN_DIVERGENCES` below (and filed),
//! never silently repaired.

use tempfile::TempDir;

use crate::support::*;

/// Divergences between the arms that exist today, pinned as expectations.
/// Removing an entry requires the corresponding behavior change to be a
/// deliberate, release-noted decision (RFC-009 Compatibility).
const KNOWN_DIVERGENCES: &[&str] = &[
    // populated by the rows below as they are written
];

/// One matched setup per row: twin graphs + the parity Cedar bundle on the
/// served arm. The local (`--target`) arm carries no policy (RFC-011); the
/// bundle is permissive for `act-parity`, so the arms still agree.
struct Parity {
    _temp: TempDir,
    local: std::path::PathBuf,
    cluster_dir: std::path::PathBuf,
    local_operator_home: std::path::PathBuf,
    server: TestServer,
    blob_external_uri: Option<String>,
}

fn parity() -> Parity {
    let temp = tempfile::tempdir().unwrap();
    let local = temp.path().join("local.omni");
    // RFC-011 cluster-only: the remote arm is served from a converged
    // cluster directory (one graph, id `parity`), seeded with the same
    // fixture data as the local twin.
    let cluster_dir = parity_configs(temp.path(), &local);
    // The engine catalogue has no bound policy; the served arm reads it
    // through the operator opt-in.
    let server = spawn_server_with_cluster_env(
        &cluster_dir,
        &[
            (
                "OMNIGRAPH_SERVER_BEARER_TOKENS_JSON",
                r#"{"act-parity":"parity-tok"}"#,
            ),
            ("OMNIGRAPH_ALLOW_READS_WITHOUT_POLICY", "1"),
        ],
    );
    let local_operator_home = parity_operator_home(temp.path());
    Parity {
        _temp: temp,
        local,
        cluster_dir,
        local_operator_home,
        server,
        blob_external_uri: None,
    }
}

fn blob_parity() -> Parity {
    let temp = tempfile::tempdir().unwrap();
    let local = temp.path().join("blob-local.omni");
    let (cluster_dir, blob_external_uri) = blob_parity_config(temp.path(), &local);
    let server = spawn_server_with_cluster_env(
        &cluster_dir,
        &[(
            "OMNIGRAPH_SERVER_BEARER_TOKENS_JSON",
            r#"{"act-parity":"parity-tok"}"#,
        )],
    );
    let local_operator_home = parity_operator_home(temp.path());
    Parity {
        _temp: temp,
        local,
        cluster_dir,
        local_operator_home,
        server,
        blob_external_uri: Some(blob_external_uri),
    }
}

/// Copy the read twin from before server boot so standalone Blob writes use
/// independent files and the server's writer claim stays on the served arm.
fn blob_write_parity() -> Parity {
    let mut p = blob_parity();
    let local = p._temp.path().join("blob-write.omni");
    copy_dir(&p.local, &local);
    p.local = local;
    p
}

impl Parity {
    fn run(&self, args: &[&str]) -> (std::process::Output, std::process::Output) {
        run_both(&self.local, &self.local_operator_home, &self.server, args)
    }
}

fn assert_parity(verb: &str, local: &std::process::Output, remote: &std::process::Output) {
    assert_eq!(
        local.status.code(),
        remote.status.code(),
        "{verb}: exit codes diverge\nlocal: {local:?}\nremote: {remote:?}"
    );
    if local.status.success() {
        let local_json = scrubbed_json(local);
        let remote_json = scrubbed_json(remote);
        assert_eq!(
            local_json, remote_json,
            "{verb}: scrubbed JSON diverges (left=local, right=remote)"
        );
    }
}

/// Boot publishes one control fact after the twins are seeded. A named branch
/// forked after boot inherits that manifest version too.
fn account_for_server_boot_claim(expected: &mut serde_json::Value) {
    let local_version = expected["graph_manifest_version"].as_u64().unwrap();
    expected["graph_manifest_version"] = (local_version + 1).into();
}

/// Write receipts name the exact commit produced by each independently-run
/// arm, so their commit identities and manifest lineage cannot match. Assert
/// that both real outputs carry a complete receipt, then normalize only those
/// receipt-local values before applying the ordinary parity comparison.
fn assert_write_parity(verb: &str, local: &std::process::Output, remote: &std::process::Output) {
    assert_eq!(
        local.status.code(),
        remote.status.code(),
        "{verb}: exit codes diverge\nlocal: {local:?}\nremote: {remote:?}"
    );
    assert!(
        local.status.success(),
        "{verb}: local write failed: {local:?}"
    );

    let normalize_receipt = |arm: &str, output: &std::process::Output| {
        let mut payload = parse_stdout_json(output);
        let commit = payload["commit"]
            .as_object_mut()
            .unwrap_or_else(|| panic!("{verb}: {arm} output must carry a commit receipt"));
        assert!(
            commit["graph_commit_id"].as_str().is_some(),
            "{verb}: {arm} receipt must carry graph_commit_id"
        );
        assert!(
            commit["graph_manifest_version"].as_u64().is_some(),
            "{verb}: {arm} receipt must carry graph_manifest_version"
        );
        for key in [
            "graph_commit_id",
            "parent_commit_id",
            "merged_parent_commit_id",
        ] {
            if let Some(value) = commit.get_mut(key)
                && !value.is_null()
            {
                *value = serde_json::Value::String(format!("<volatile:{key}>"));
            }
        }
        scrub_volatile(&mut payload);
        payload
    };

    let mut expected = normalize_receipt("local", local);
    account_for_server_boot_claim(&mut expected["commit"]);
    assert_eq!(
        expected,
        normalize_receipt("remote", remote),
        "{verb}: normalized write JSON diverges (left=local, right=remote)"
    );
}

fn assert_blob_bytes_parity(
    case: &str,
    local: &std::process::Output,
    remote: &std::process::Output,
    expected: &[u8],
) {
    assert_eq!(
        local.status.code(),
        remote.status.code(),
        "{case}: exit codes diverge\nlocal: {local:?}\nremote: {remote:?}"
    );
    assert!(
        local.status.success(),
        "{case}: local arm failed: {local:?}"
    );
    assert!(
        remote.status.success(),
        "{case}: remote arm failed: {remote:?}"
    );
    assert_eq!(local.stdout, expected, "{case}: wrong local bytes");
    assert_eq!(remote.stdout, expected, "{case}: wrong remote bytes");
}

fn assert_blob_stat_parity(
    case: &str,
    local: &std::process::Output,
    remote: &std::process::Output,
    snapshot: &str,
) -> serde_json::Value {
    assert_eq!(
        local.status.code(),
        remote.status.code(),
        "{case}: exit codes diverge\nlocal: {local:?}\nremote: {remote:?}"
    );
    assert!(
        local.status.success(),
        "{case}: local stat failed: {local:?}"
    );
    assert!(
        remote.status.success(),
        "{case}: remote stat failed: {remote:?}"
    );

    let local_json: serde_json::Value = serde_json::from_slice(&local.stdout).unwrap();
    let remote_json: serde_json::Value = serde_json::from_slice(&remote.stdout).unwrap();
    for (arm, value) in [("local", &local_json), ("remote", &remote_json)] {
        assert_eq!(
            value["target"]["resolved_snapshot"], snapshot,
            "{case}: {arm} stat resolved a different snapshot than requested"
        );
    }

    assert_eq!(
        local_json, remote_json,
        "{case}: exact stat metadata diverges"
    );
    local_json
}

/// A stat of the branch head resolves each arm's own head, and the server's
/// boot claim puts its `main` one manifest version past the local twin's. The
/// two arms agree on everything but the snapshot they resolved, and on the
/// Blob they answer as `at_snapshot`, the stat of the seeded snapshot, did.
fn assert_blob_stat_head_parity(
    case: &str,
    local: &std::process::Output,
    remote: &std::process::Output,
    at_snapshot: &serde_json::Value,
    heads: &[String; 2],
) {
    assert!(
        local.status.success() && remote.status.success(),
        "{case}: a head stat failed\nlocal: {local:?}\nremote: {remote:?}"
    );
    let mut local_json: serde_json::Value = serde_json::from_slice(&local.stdout).unwrap();
    let mut remote_json: serde_json::Value = serde_json::from_slice(&remote.stdout).unwrap();
    for ((arm, value), head) in [("local", &mut local_json), ("remote", &mut remote_json)]
        .into_iter()
        .zip(heads)
    {
        assert_eq!(
            value["target"]["resolved_snapshot"].take(),
            head.as_str(),
            "{case}: {arm} stat did not resolve its main manifest"
        );
    }
    assert_eq!(
        local_json, remote_json,
        "{case}: head stat metadata diverges beyond the resolved snapshot"
    );
    for field in ["kind", "size", "etag", "uri"] {
        assert_eq!(
            local_json.get(field),
            at_snapshot.get(field),
            "{case}: `{field}` at the head differs from the seeded snapshot's"
        );
    }
}

/// A failure's message: the `error` of its JSON envelope on stdout, or the
/// first line of its human report, before its status lines.
fn normalized_blob_error(output: &std::process::Output) -> String {
    if !output.stdout.is_empty() {
        let failure = parse_stdout_json(output);
        return failure["error"]
            .as_str()
            .unwrap_or_else(|| panic!("Blob failure omitted its error: {failure}"))
            .to_string();
    }
    let stderr = std::str::from_utf8(&output.stderr).unwrap();
    // The resolved destination line differs between the arms by design.
    stderr
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty() && !line.starts_with("target "))
        .unwrap_or_else(|| panic!("Blob failure omitted its primary diagnostic: {stderr}"))
        .to_string()
}

#[test]
fn parity_query() {
    let p = parity();
    let query = fixture("test.gq");
    let (l, r) = p.run(&[
        "query",
        "--query",
        query.to_str().unwrap(),
        "get_person",
        "--params",
        r#"{"name":"Alice"}"#,
        "--json",
    ]);
    assert_parity("query", &l, &r);
}

/// A ranked read reports its ranking alike on both arms: the remote arm
/// prints the ranking it decoded from the server.
#[test]
fn parity_ranked_query_ranking() {
    let p = parity();
    let queries = p._temp.path().join("ranked.gq");
    std::fs::write(
        &queries,
        "query ranked($q: String) {\n    match { $p: Person }\n    return { $p.name, bm25($p.name, $q) as relevance }\n    order { bm25($p.name, $q) }\n    limit 2\n}\n",
    )
    .unwrap();
    let (l, r) = p.run(&[
        "query",
        "--query",
        queries.to_str().unwrap(),
        "ranked",
        "--params",
        r#"{"q":"Alice"}"#,
        "--json",
    ]);
    assert_parity("ranked query", &l, &r);
    let local: serde_json::Value = serde_json::from_slice(&l.stdout).unwrap();
    assert_eq!(local["ranking"]["by"], "bm25", "{local}");
    assert_eq!(
        local["ranking"]["score_columns"],
        serde_json::json!(["relevance"]),
        "{local}"
    );
}

#[test]
fn parity_schema_show() {
    let ca = tls_gateway::ca_path().display();
    let p = parity();
    let (l, r) = p.run(&["schema", "show", "--json"]);
    assert_parity("schema show", &l, &r);

    let expected = std::fs::read_to_string(fixture("test.pg")).unwrap();
    let (local, served) = p.run(&["schema", "show"]);
    for (arm, output) in [("direct", local), ("served", served)] {
        assert!(output.status.success(), "{arm}: {output:?}");
        let source = stdout_string(&output);
        assert_eq!(source.trim_end(), expected.trim_end(), "{arm}");
        omnigraph_compiler::schema::parser::parse_schema(&source)
            .unwrap_or_else(|err| panic!("{arm} schema output must re-parse: {err}"));
    }

    let home = p._temp.path().join("operator");
    std::fs::create_dir(&home).unwrap();
    std::fs::write(
        home.join("config.yaml"),
        format!(
            "version: 1\ntargets:\n  local:\n    kind: server\n    transport:\n      tls:\n        ca: {{mode: replace, file: '{ca}'}}\n    endpoint: '{}'\n    auth:\n      provider: token\n      source:\n        env: OMNIGRAPH_TOKEN_LOCAL\n    default_graph: og_catalog\n",
            p.server.base_url
        ),
    )
    .unwrap();
    for addressing in [
        vec!["--target", "local", "--graph", "og_catalog"],
        vec!["--target", "local"],
    ] {
        let output = output_success(
            cli()
                .env("OMNIGRAPH_HOME", &home)
                .env("OMNIGRAPH_TOKEN_LOCAL", "parity-tok")
                .args(&addressing)
                .args(["schema", "show"]),
        );
        let source = stdout_string(&output);
        assert!(
            source.contains(&omnigraph_compiler::catalogue_declarations()),
            "{addressing:?}: {source}"
        );
    }
}

#[test]
fn parity_snapshot() {
    let p = parity();
    let (l, r) = p.run(&["snapshot", "--json"]);
    assert!(l.status.success() && r.status.success(), "{l:?} {r:?}");
    let mut expected = parse_stdout_json(&l);
    account_for_server_boot_claim(&mut expected);
    assert_eq!(expected, parse_stdout_json(&r));
}

#[test]
fn parity_branch_list() {
    let p = parity();
    let (l, r) = p.run(&["branch", "list", "--json"]);
    assert_parity("branch list", &l, &r);
    let (l, r) = p.run(&["branch", "list", "--detailed", "--json"]);
    assert!(l.status.success() && r.status.success(), "{l:?} {r:?}");
    let mut expected = parse_stdout_json(&l);
    let main = &mut expected["details"][0];
    assert_eq!(main["name"], "main");
    assert!(main["head"]["graph_commit_id"].is_string());
    assert_eq!(main["writer_epoch"], 0);
    assert_eq!(main["held"], false);
    main["writer_epoch"] = 1.into();
    main["held"] = true.into();
    assert_eq!(expected, parse_stdout_json(&r));
}

#[test]
fn parity_commit_list() {
    let p = parity();
    let (l, r) = p.run(&["commit", "list", "--json"]);
    assert_parity("commit list", &l, &r);
}

#[test]
fn parity_commit_list_branch() {
    // Exercises the `--branch` fork: the remote arm sends `?branch=` while the
    // embedded arm passes the branch straight to the engine.
    let p = parity();
    let (l, r) = p.run(&["commit", "list", "--branch", "main", "--json"]);
    assert_parity("commit list --branch", &l, &r);
}

#[test]
fn parity_branch_create_at_a_commit() {
    // The twins share their history, so one commit id names the same commit
    // on both arms: the embedded arm starts the branch in the engine, the
    // remote arm through `from_commit` on `POST /branches`.
    let p = parity();
    let (listed, _) = p.run(&["commit", "list", "--branch", "main", "--json"]);
    let head = parse_stdout_json(&listed)["commits"][0]["graph_commit_id"]
        .as_str()
        .unwrap()
        .to_string();
    let (l, r) = p.run(&[
        "branch",
        "create",
        "--from-commit",
        &head,
        "at-head",
        "--json",
    ]);
    assert_parity("branch create at a commit", &l, &r);
    for (arm, output) in [("local", &l), ("remote", &r)] {
        let payload = parse_stdout_json(output);
        assert_eq!(payload["from"], "main", "{arm}");
        assert_eq!(payload["from_commit_id"], head, "{arm}");
    }
    let (l, r) = p.run(&[
        "branch",
        "create",
        "--from-commit",
        "01ARZ3NDEKTSV4RRFFQ69G5FAV",
        "nowhere",
        "--json",
    ]);
    assert_parity("branch create at an unknown commit", &l, &r);
    assert!(!l.status.success(), "{l:?}");
}

#[test]
fn parity_commit_list_pages() {
    // The remote arm sends `?limit=&page_token=` while the embedded arm calls
    // the engine's paged listing; the twins mint the same token.
    let p = parity();
    let (l, r) = p.run(&["commit", "list", "--limit", "1", "--json"]);
    assert_parity("commit list --limit", &l, &r);
    let first = parse_stdout_json(&l);
    assert_eq!(first["commits"].as_array().unwrap().len(), 1, "{first}");
    assert_eq!(
        first["head_commit_id"],
        first["commits"][0]["graph_commit_id"]
    );
    let token = first["next_page_token"]
        .as_str()
        .expect("the fixture has more than one commit")
        .to_string();
    let (l, r) = p.run(&["commit", "list", "--page-token", &token, "--json"]);
    assert_parity("commit list --page-token", &l, &r);
    let (whole, _) = p.run(&["commit", "list", "--json"]);
    let mut paged = first["commits"].as_array().unwrap().clone();
    paged.extend(
        parse_stdout_json(&l)["commits"]
            .as_array()
            .unwrap()
            .iter()
            .cloned(),
    );
    assert_eq!(
        serde_json::Value::Array(paged),
        parse_stdout_json(&whole)["commits"]
    );
}

#[test]
fn parity_mutate() {
    let p = parity();
    let (l, r) = p.run(&[
        "mutate",
        "-e",
        "query add($name: String, $age: I32) { insert Person { name: $name, age: $age } }",
        "--params",
        r#"{"name":"Parity","age":7}"#,
        "--json",
    ]);
    assert_write_parity("mutate", &l, &r);

    let (l, r) = p.run(&[
        "mutate",
        "-e",
        "query no_match() { update Person set { age: 99 } where name = \"Nobody\" }",
        "--json",
    ]);
    assert_parity("no-op mutate", &l, &r);
    for (arm, output) in [("local", &l), ("remote", &r)] {
        let payload = parse_stdout_json(output);
        assert_eq!(payload["affected_nodes"], 0, "{arm} no-op affected rows");
        assert_eq!(
            payload["commit"],
            serde_json::Value::Null,
            "{arm} no-op mutation must not invent a commit"
        );
    }

    let (l, r) = p.run(&["branch", "create", "feature", "--json"]);
    assert_parity("branch create for unattached writes", &l, &r);
    let (local_root, remote_root) = p.run(&[
        "mutate",
        "--branch",
        "feature",
        "-e",
        "query root() as unattached branch { insert Person { name: \"Root\", age: 8 } }",
        "--json",
    ]);
    for (arm, root) in [("local", local_root), ("remote", remote_root)] {
        assert!(root.status.success(), "{arm} unattached root: {root:?}");
        let root = parse_stdout_json(&root);
        let base = root["commit"]["graph_commit_id"].as_str().unwrap();
        let source = format!(
            "query child() as unattached branch on \"{base}\" {{ \
             insert Person {{ name: \"Child\", age: 9 }} }}"
        );
        let run = |args: &[&str]| {
            let mut command = cli();
            command.args(args);
            if arm == "local" {
                command
                    .env("OMNIGRAPH_HOME", &p.local_operator_home)
                    .arg("--target")
                    .arg(&p.local);
                if parity_accepts_actor(args) {
                    command.args(["--as", PARITY_ACTOR]);
                }
            } else {
                command
                    .envs(p.server.credential(PARITY_TOKEN))
                    .arg("--target")
                    .fixture_target(&p.server.base_url)
                    .arg("--graph")
                    .arg(PARITY_GRAPH_ID);
            }
            command.output().unwrap()
        };
        let refused = run(&["mutate", "--branch", "main", "-e", &source]);
        assert!(
            !refused.status.success(),
            "{arm} explicit main: {refused:?}"
        );
        assert!(
            String::from_utf8_lossy(&refused.stderr).contains("is not the recorded target"),
            "{arm} explicit main: {refused:?}"
        );
        let inherited = run(&["mutate", "-e", &source, "--json"]);
        assert!(
            inherited.status.success(),
            "{arm} omitted branch: {inherited:?}"
        );
        let inherited = parse_stdout_json(&inherited);
        assert_eq!(inherited["branch"], "feature", "{arm} receipt target");
        assert_eq!(inherited["affected_nodes"], 1, "{arm} child rows");
    }
}

#[test]
fn parity_branch_create_delete() {
    let p = parity();
    let (l, r) = p.run(&[
        "branch",
        "create",
        "--from",
        "main",
        "parity-branch",
        "--json",
    ]);
    assert_parity("branch create", &l, &r);
    // `branch delete` is destructive: the served (remote) arm is non-local and
    // requires consent (RFC-011 Decision 9), so the row passes `--yes` to test
    // the operation itself, not the safety gate. The local arm ignores `--yes`.
    let (l, r) = p.run(&["branch", "delete", "parity-branch", "--yes", "--json"]);
    assert_parity("branch delete", &l, &r);
}

#[test]
fn parity_branch_merge() {
    let p = parity();
    let (l, r) = p.run(&["branch", "create", "--from", "main", "feature", "--json"]);
    assert_parity("branch create (merge setup)", &l, &r);
    let (l, r) = p.run(&[
        "mutate",
        "--branch",
        "feature",
        "-e",
        "query add() { insert Person { name: \"Receipt\", age: 31 } }",
        "--json",
    ]);
    assert_write_parity("merge source write", &l, &r);
    // A name is used as written on both arms: a padded spelling of a branch
    // is refused, never read as the branch, before any effect.
    for args in [
        &["branch", "merge", " feature ", "--into", " main ", "--json"][..],
        &["branch", "merge", "feature", "--into", "main ", "--json"][..],
        &[
            "mutate",
            "--branch",
            " main",
            "-e",
            "query add() { insert Person { name: \"Padded\", age: 32 } }",
            "--json",
        ][..],
    ] {
        let (l, r) = p.run(args);
        assert_parity("padded branch name", &l, &r);
        for output in [&l, &r] {
            // `--json` reports the error on stdout.
            assert!(
                !output.status.success()
                    && String::from_utf8_lossy(&output.stdout)
                        .contains("has leading or trailing whitespace"),
                "{args:?}: {output:?}"
            );
        }
    }
    let (l, r) = p.run(&["branch", "merge", "feature", "--into", "main", "--json"]);
    assert_write_parity("branch merge own publication", &l, &r);
    for output in [&l, &r] {
        let payload = parse_stdout_json(output);
        assert_eq!(payload["source"], "feature");
        assert_eq!(payload["target"], "main");
        assert_eq!(payload["commit"]["graph_branch"], serde_json::Value::Null);
    }
    let (l, r) = p.run(&["branch", "merge", "feature", "--into", "main", "--json"]);
    assert_parity("branch merge", &l, &r);
    assert_eq!(parse_stdout_json(&l)["outcome"], "already_up_to_date");
    assert_eq!(
        parse_stdout_json(&l).get("commit"),
        Some(&serde_json::Value::Null)
    );
    // `--delete-branch` composes merge + delete at each arm's own boundary
    // (embedded: two engine calls; remote: the server handler) — this row is
    // the referee that keeps the two composition sites from drifting.
    let (l, r) = p.run(&["branch", "create", "--from", "main", "feature2", "--json"]);
    assert_parity("branch create (delete-branch setup)", &l, &r);
    let (l, r) = p.run(&[
        "branch",
        "merge",
        "feature2",
        "--into",
        "main",
        "--delete-branch",
        "--json",
    ]);
    assert_parity("branch merge --delete-branch", &l, &r);
    for output in [&l, &r] {
        assert!(output.status.success(), "{output:?}");
        let payload = parse_stdout_json(output);
        assert_eq!(payload["source"], "feature2");
        assert_eq!(payload["target"], "main");
        assert_eq!(payload["branch_deleted"], true);
    }
    let (l, r) = p.run(&["branch", "list", "--json"]);
    assert_parity("branch list (post delete-branch)", &l, &r);
    assert!(
        !parse_stdout_json(&l)["branches"]
            .as_array()
            .unwrap()
            .iter()
            .any(|branch| branch == "feature2")
    );

    let (l, r) = p.run(&["branch", "create", "retained", "--json"]);
    assert_parity("branch create (deletion refusal setup)", &l, &r);
    let (l, r) = p.run(&[
        "mutate",
        "-e",
        "query add() { insert Person { name: \"Retained\", age: 32 } }",
        "--json",
    ]);
    assert_write_parity("refused deletion source write", &l, &r);
    let (l, r) = p.run(&[
        "branch",
        "merge",
        "main",
        "--into",
        "retained",
        "--delete-branch",
        "--json",
    ]);
    assert_write_parity("merge succeeds despite source deletion refusal", &l, &r);
    for output in [&l, &r] {
        let payload = parse_stdout_json(output);
        assert_eq!(payload["branch_deleted"], false);
        assert!(payload["branch_delete_error_details"]["code"].is_string());
        assert!(payload.get("branch_delete_error").is_none());
    }
    let (l, r) = p.run(&["branch", "list", "--json"]);
    assert_parity("branch list (source retained after refusal)", &l, &r);
    assert!(
        parse_stdout_json(&l)["branches"]
            .as_array()
            .unwrap()
            .iter()
            .any(|b| b == "main")
    );

    let before = p.run(&["commit", "list", "--json"]);
    for (source, target) in [(" ", "main"), ("retained", "\t")] {
        let (l, r) = p.run(&["branch", "merge", source, "--into", target]);
        for output in [&l, &r] {
            assert_eq!(output.status.code(), Some(1));
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                stderr.contains("has leading or trailing whitespace")
                    || stderr.contains("contains a control character"),
                "{output:?}"
            );
        }
    }
    let after = p.run(&["commit", "list", "--json"]);
    for (before, after) in [(&before.0, &after.0), (&before.1, &after.1)] {
        assert!(before.status.success() && after.status.success());
        assert_eq!(parse_stdout_json(before), parse_stdout_json(after));
    }
}

fn listed_statement_names(output: &std::process::Output) -> Vec<String> {
    parse_stdout_json(output)["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["name"].as_str().unwrap().to_string())
        .collect()
}

#[test]
fn parity_branch_statements() {
    let p = parity();
    let (l, r) = p.run(&["mutate", "-e", "branch create stmt", "--json"]);
    assert_parity("branch create statement", &l, &r);
    assert_eq!(parse_stdout_json(&l)["outcome"]["kind"], "created");

    let (l, r) = p.run(&["query", "-e", "branch list", "--json"]);
    assert_parity("branch list statement", &l, &r);
    assert_eq!(listed_statement_names(&l), ["main", "stmt"]);

    let (l, r) = p.run(&["mutate", "-e", "branch merge stmt into main", "--json"]);
    assert_parity("branch merge statement (already up to date)", &l, &r);
    assert_eq!(
        parse_stdout_json(&l)["outcome"]["merge"],
        "already_up_to_date"
    );

    let (l, r) = p.run(&[
        "mutate",
        "--branch",
        "stmt",
        "-e",
        "query add($name: String, $age: I32) { insert Person { name: $name, age: $age } }",
        "--params",
        r#"{"name":"Stmt","age":1}"#,
        "--json",
    ]);
    assert_write_parity("mutate on the statement branch", &l, &r);
    let (l, r) = p.run(&["mutate", "-e", "branch merge stmt into main", "--json"]);
    assert_write_parity(
        "branch merge statement (fast_forward: both arms report their own publication)",
        &l,
        &r,
    );
    assert_eq!(parse_stdout_json(&l)["outcome"]["merge"], "fast_forward");

    let (l, r) = p.run(&["mutate", "-e", "branch delete stmt", "--yes", "--json"]);
    assert_parity(
        "branch delete statement (--yes: the served arm is non-local)",
        &l,
        &r,
    );
    assert_eq!(parse_stdout_json(&l)["outcome"]["kind"], "deleted");
}

#[test]
fn parity_verb_and_statement_agree() {
    let p = parity();
    let (verb_l, verb_r) = p.run(&["branch", "create", "--from", "main", "via-verb", "--json"]);
    let (stmt_l, stmt_r) = p.run(&["mutate", "-e", "branch create via_stmt from main", "--json"]);
    for (arm, verb, stmt) in [("local", &verb_l, &stmt_l), ("remote", &verb_r, &stmt_r)] {
        let verb = parse_stdout_json(verb);
        let stmt = parse_stdout_json(stmt);
        assert_eq!(verb["from"], stmt["outcome"]["from"], "{arm}: create from");
        assert_eq!(verb["name"], "via-verb", "{arm}: verb name");
        assert_eq!(stmt["outcome"]["name"], "via_stmt", "{arm}: statement name");
        assert_eq!(verb["actor_id"], stmt["actor_id"], "{arm}: create actor");
        assert_eq!(verb["actor_id"], PARITY_ACTOR, "{arm}: create actor");
    }

    let (verb_l, verb_r) = p.run(&["branch", "list", "--json"]);
    let (stmt_l, stmt_r) = p.run(&["query", "-e", "branch list", "--json"]);
    for (arm, verb, stmt) in [("local", &verb_l, &stmt_l), ("remote", &verb_r, &stmt_r)] {
        let verb: Vec<String> = parse_stdout_json(verb)["branches"]
            .as_array()
            .unwrap()
            .iter()
            .map(|name| name.as_str().unwrap().to_string())
            .collect();
        assert_eq!(verb, listed_statement_names(stmt), "{arm}: branch list");
        assert_eq!(
            verb,
            ["main", "via-verb", "via_stmt"],
            "{arm}: both branches listed"
        );
    }

    let (verb_l, verb_r) = p.run(&["branch", "merge", "via-verb", "--into", "main", "--json"]);
    let (stmt_l, stmt_r) = p.run(&["mutate", "-e", "branch merge via_stmt into main", "--json"]);
    for (arm, verb, stmt) in [("local", &verb_l, &stmt_l), ("remote", &verb_r, &stmt_r)] {
        let verb = parse_stdout_json(verb);
        let stmt = parse_stdout_json(stmt);
        assert_eq!(
            verb["target"], stmt["outcome"]["target"],
            "{arm}: merge target"
        );
        assert_eq!(
            verb["outcome"], stmt["outcome"]["merge"],
            "{arm}: merge result"
        );
        assert_eq!(
            verb["outcome"], "already_up_to_date",
            "{arm}: nothing to merge"
        );
        assert_eq!(verb["actor_id"], stmt["actor_id"], "{arm}: merge actor");
        assert_eq!(verb["actor_id"], PARITY_ACTOR, "{arm}: merge actor");
    }

    let (verb_l, verb_r) = p.run(&["branch", "delete", "via-verb", "--yes", "--json"]);
    let (stmt_l, stmt_r) = p.run(&["mutate", "-e", "branch delete via_stmt", "--yes", "--json"]);
    for (arm, verb, stmt) in [("local", &verb_l, &stmt_l), ("remote", &verb_r, &stmt_r)] {
        let verb = parse_stdout_json(verb);
        let stmt = parse_stdout_json(stmt);
        assert_eq!(verb["name"], "via-verb", "{arm}: verb delete");
        assert_eq!(
            stmt["outcome"]["name"], "via_stmt",
            "{arm}: statement delete"
        );
        assert_eq!(verb["actor_id"], stmt["actor_id"], "{arm}: delete actor");
        assert_eq!(verb["actor_id"], PARITY_ACTOR, "{arm}: delete actor");
    }
    let (verb_l, _) = p.run(&["branch", "list", "--json"]);
    assert_eq!(
        parse_stdout_json(&verb_l)["branches"],
        serde_json::json!(["main"]),
        "both deletions took effect"
    );
}

#[test]
fn parity_load() {
    let p = parity();
    let data = p.local.parent().unwrap().join("rows.jsonl");
    std::fs::write(
        &data,
        "{\"type\":\"Person\",\"data\":{\"name\":\"Loaded\",\"age\":1}}\n",
    )
    .unwrap();
    let (l, r) = p.run(&[
        "load",
        "--mode",
        "replace",
        "--data",
        data.to_str().unwrap(),
        "--json",
    ]);
    assert_write_parity("load", &l, &r);
    // Both arms print the load route's body: the write's actor, an explicit
    // null base branch without `--from`, and no field the route lacks.
    for (arm, output) in [("local", &l), ("remote", &r)] {
        let payload = parse_stdout_json(output);
        assert_eq!(payload["actor_id"], PARITY_ACTOR, "{arm}");
        assert_eq!(
            payload.get("base_branch"),
            Some(&serde_json::Value::Null),
            "{arm}"
        );
        let body: omnigraph_api_types::LoadReportOutput =
            serde_json::from_value(payload.clone()).unwrap();
        assert_eq!(serde_json::to_value(&body).unwrap(), payload, "{arm}");
    }

    // Overwrite uses Lance's replacement transaction. Only append, replace
    // and upsert go through the bounded keyed adapter.
    // Keep this one row above that adapter's ceiling so local and served CLI
    // routing cannot accidentally impose the keyed limit on bulk replacement.
    const KEYED_LIMIT: usize = 8192;
    let mut overwrite = String::with_capacity((KEYED_LIMIT + 1) * 64);
    for (name, age) in [("Alice", 30), ("Bob", 25), ("Charlie", 35), ("Diana", 28)] {
        overwrite.push_str(&format!(
            "{{\"type\":\"Person\",\"data\":{{\"name\":\"{name}\",\"age\":{age}}}}}\n"
        ));
    }
    for row in 0..(KEYED_LIMIT - 3) {
        overwrite.push_str(&format!(
            "{{\"type\":\"Person\",\"data\":{{\"name\":\"Bulk {row}\",\"age\":1}}}}\n"
        ));
    }
    std::fs::write(&data, overwrite).unwrap();
    let (l, r) = p.run(&[
        "load",
        "--mode",
        "overwrite",
        "--data",
        data.to_str().unwrap(),
        "--yes",
        "--json",
    ]);
    assert!(l.status.success(), "bulk Overwrite local arm failed: {l:?}");
    assert!(
        r.status.success(),
        "bulk Overwrite remote arm failed: {r:?}"
    );
    assert_write_parity("load --mode overwrite above keyed limit", &l, &r);

    // The engine creates --from's branch before parsing the load payload. A
    // later refusal must describe the whole invocation, never imply that the
    // branch was not created or that the load can be blindly replayed.
    std::fs::write(&data, "not valid graph NDJSON\n").unwrap();
    let (l, r) = p.run(&[
        "load",
        "--mode",
        "append",
        "--data",
        data.to_str().unwrap(),
        "--branch",
        "partial-load",
        "--from",
        "main",
        "--json",
    ]);
    for (arm, output) in [("local", &l), ("remote", &r)] {
        assert_eq!(output.status.code(), Some(2), "{arm}: {output:?}");
        let output = parse_stdout_json(output);
        // The branch was created and the refused rows were not: part.
        assert_eq!(output["disposition"]["effects"], "partial", "{arm}");
        assert_ne!(output["disposition"]["action"], "retry", "{arm}");
    }
    let (l, r) = p.run(&["branch", "list", "--json"]);
    assert_parity("compound load retained the created branch", &l, &r);
    for output in [&l, &r] {
        let payload = parse_stdout_json(output);
        assert!(
            payload["branches"]
                .as_array()
                .unwrap()
                .iter()
                .any(|name| name == "partial-load")
        );
    }
}

#[test]
fn parity_load_embedding_diagnostics() {
    let temp = tempfile::tempdir().unwrap();
    let local = temp.path().join("local.omni");
    let schema = temp.path().join("embeddings.pg");
    std::fs::write(
        &schema,
        format!(
            "{}\nnode Doc {{ slug: String @key body: String embedding: Vector(2)? @embed(body) }}\n",
            std::fs::read_to_string(fixture("test.pg")).unwrap(),
        ),
    )
    .unwrap();
    let cluster_dir = parity_configs_with_schema(temp.path(), &local, &schema);
    let server = spawn_server_with_cluster_env(
        &cluster_dir,
        &[(
            "OMNIGRAPH_SERVER_BEARER_TOKENS_JSON",
            r#"{"act-parity":"parity-tok"}"#,
        )],
    );
    let local_operator_home = parity_operator_home(temp.path());
    let p = Parity {
        _temp: temp,
        local,
        cluster_dir,
        local_operator_home,
        server,
        blob_external_uri: None,
    };
    let data = p.local.parent().unwrap().join("embeddings.jsonl");
    std::fs::write(&data, concat!(
        r#"{"type":"Doc","data":{"slug":"omitted","body":"missing vector"}}"#,
        "\n",
        r#"{"type":"Doc","data":{"slug":"supplied","body":"keep vector","embedding":[0.25,0.75]}}"#,
    )).unwrap();
    {
        let verb = "load";
        for structured in [true, false] {
            let mut args = vec![
                verb,
                "--branch",
                "main",
                "--mode",
                "replace",
                "--data",
                data.to_str().unwrap(),
            ];
            if structured {
                args.push("--json");
            }
            let (local, remote) = p.run(&args);
            for (arm, output) in [("local", &local), ("remote", &remote)] {
                assert!(output.status.success(), "{verb} {arm}: {output:?}");
                if structured {
                    assert_eq!(
                        parse_stdout_json(output)["embedding_generation"],
                        "unsupported",
                        "{verb} {arm}"
                    );
                } else {
                    let human = String::from_utf8_lossy(&output.stdout);
                    assert!(
                        human.contains("Loads do not generate embeddings."),
                        "{verb} {arm}: {human}"
                    );
                    assert!(human.contains("omnigraph embed"), "{verb} {arm}: {human}");
                }
            }
            if structured {
                assert_write_parity("load embedding diagnostics", &local, &remote);
            }
        }
    }
    let (local, remote) = p.run(&[
        "query",
        "-e",
        "query docs() { match { $d: Doc } return { $d.slug, $d.embedding } order { $d.slug asc } }",
        "--json",
    ]);
    // Each arm has independently published commits; compare their contents,
    // not the intentionally different graph-commit identities.
    for output in [&local, &remote] {
        assert!(output.status.success(), "{output:?}");
        assert_eq!(
            parse_stdout_json(output)["rows"],
            serde_json::json!([
                {"d.slug": "omitted"},
                {"d.slug": "supplied", "d.embedding": [0.25, 0.75]},
            ])
        );
    }

    std::fs::write(
        &data,
        r#"{"type":"Person","data":{"name":"Plain","age":1}}"#,
    )
    .unwrap();
    {
        let verb = "load";
        let (local, remote) = p.run(&[
            verb,
            "--branch",
            "main",
            "--mode",
            "replace",
            "--data",
            data.to_str().unwrap(),
            "--json",
        ]);
        for output in [&local, &remote] {
            assert!(output.status.success(), "{verb}: {output:?}");
            assert_eq!(
                parse_stdout_json(output).get("embedding_generation"),
                Some(&serde_json::Value::Null)
            );
        }
    }
}

#[test]
fn parity_export() {
    let p = parity();
    let (l, r) = p.run(&["export"]);
    assert!(
        r.status.success(),
        "export remote arm failed: {r:?}\nserver stderr:\n{}",
        p.server.stderr()
    );
    // export emits a JSONL STREAM, not a single `--json` document, so the
    // scrubbed-single-doc `assert_parity` doesn't apply — compare line-wise.
    // The twin graphs are byte-copies of one loaded fixture, so rows carry
    // identical ids/versions and need no scrubbing; sort the lines so any
    // cross-arm row-ordering difference doesn't masquerade as a divergence.
    assert_eq!(
        l.status.code(),
        r.status.code(),
        "export: exit codes diverge\nlocal {l:?}\nremote {r:?}"
    );
    assert!(l.status.success(), "export local arm failed: {l:?}");
    let mut local_lines: Vec<&str> = std::str::from_utf8(&l.stdout).unwrap().lines().collect();
    let mut remote_lines: Vec<&str> = std::str::from_utf8(&r.stdout).unwrap().lines().collect();
    assert!(
        !local_lines.is_empty(),
        "export produced no rows — the parity check would be vacuous"
    );
    local_lines.sort_unstable();
    remote_lines.sort_unstable();
    assert_eq!(
        local_lines, remote_lines,
        "export: JSONL streams diverge (left=local, right=remote)"
    );

    #[cfg(unix)]
    assert_slow_export_and_baseline_complete(&p);
}

/// Exercise the actual Hyper/socket ownership boundary. A Tower body consumer
/// cannot reproduce a transport retaining yielded chunks behind a full socket.
#[cfg(unix)]
fn assert_slow_export_and_baseline_complete(p: &Parity) {
    use std::io::{Read, Write};
    use std::time::{Duration, Instant};

    let data = p._temp.path().join("slow-export.jsonl");
    let mut file = std::io::BufWriter::new(std::fs::File::create(&data).unwrap());
    for row in 0..4096 {
        serde_json::to_writer(
            &mut file,
            &serde_json::json!({
                "type": "Person",
                "data": {"name": format!("slow-{row:04}-{}", "x".repeat(2048)), "age": 12}
            }),
        )
        .unwrap();
        file.write_all(b"\n").unwrap();
    }
    file.flush().unwrap();
    let (local, remote) = p.run(&[
        "load",
        "--mode",
        "replace",
        "--data",
        data.to_str().unwrap(),
        "--json",
    ]);
    assert_write_parity("slow export fixture", &local, &remote);
    let expected = output_success(cli().args(["export", "--target", p.local.to_str().unwrap()]));
    assert!(
        expected.stdout.len() > 8 * 1024 * 1024,
        "fixture must exceed socket buffers"
    );

    let upstream = tls_gateway::http_upstream(&p.server.base_url);
    let address = upstream.strip_prefix("http://").unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .unwrap();
    for route in ["export", "changes/baseline"] {
        let mut socket = runtime.block_on(async {
            let socket = tokio::net::TcpSocket::new_v4().unwrap();
            // Negotiate TCP with the small receive buffer. Shrinking it after
            // connect can throttle Linux loopback even after reads resume.
            socket.set_recv_buffer_size(16 * 1024).unwrap();
            socket
                .connect(address.parse().unwrap())
                .await
                .unwrap()
                .into_std()
                .unwrap()
        });
        socket.set_nonblocking(false).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(15)))
            .unwrap();
        socket
            .set_write_timeout(Some(Duration::from_secs(15)))
            .unwrap();
        let request = r#"{"branch":"main"}"#;
        write!(socket,
            "POST /graphs/parity/{route} HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer parity-tok\r\n{}: {}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{request}",
            omnigraph_api_types::HTTP_API_CONTRACT_HEADER,
            omnigraph_api_types::HTTP_API_CONTRACT,
            request.len(),
        ).unwrap();
        let mut first = [0; 4096];
        let count = socket.read(&mut first).unwrap();
        assert!(count > 0);
        let mut wire = first[..count].to_vec();
        // A headers-only first read does not prove export production started.
        // Consume a little body data before holding the receive window closed.
        let first_body_deadline = Instant::now() + Duration::from_secs(15);
        while !wire
            .windows(4)
            .position(|part| part == b"\r\n\r\n")
            .is_some_and(|offset| wire.len() > offset + 4 + 64)
        {
            let remaining = first_body_deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "{route}: no response body arrived");
            socket.set_read_timeout(Some(remaining)).unwrap();
            let count = socket.read(&mut first).unwrap();
            assert!(count > 0, "{route}: response closed before body data");
            wire.extend_from_slice(&first[..count]);
            assert!(wire.len() < 64 * 1024, "{route}: invalid response headers");
        }
        // This is a protocol-deadline regression, not a throughput threshold:
        // socket backpressure must outlive the 250 ms admission timeout.
        std::thread::sleep(Duration::from_millis(750));
        let drain_started = Instant::now();
        let deadline = drain_started + Duration::from_secs(30);
        let mut buffer = [0; 64 * 1024];
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "{route}: response did not complete");
            socket.set_read_timeout(Some(remaining)).unwrap();
            let count = socket.read(&mut buffer).unwrap_or_else(|error| {
                panic!(
                    "{route}: response read failed after {:?} and {} bytes: {error}\nserver stderr:\n{}",
                    drain_started.elapsed(),
                    wire.len(),
                    p.server.stderr()
                )
            });
            if count == 0 {
                break;
            }
            wire.extend_from_slice(&buffer[..count]);
            assert!(
                wire.len() <= 64 * 1024 * 1024,
                "{route}: unexpected response growth"
            );
        }
        let header_end = wire
            .windows(4)
            .position(|part| part == b"\r\n\r\n")
            .unwrap()
            + 4;
        let headers = std::str::from_utf8(&wire[..header_end]).unwrap();
        assert!(headers.starts_with("HTTP/1.1 200"), "{route}: {headers}");
        assert!(
            headers
                .to_ascii_lowercase()
                .contains("transfer-encoding: chunked")
        );
        let mut remaining = &wire[header_end..];
        let mut body = Vec::new();
        loop {
            let end = remaining
                .windows(2)
                .position(|part| part == b"\r\n")
                .unwrap_or_else(|| {
                    panic!("{route}: truncated response without chunked terminator")
                });
            let count =
                usize::from_str_radix(std::str::from_utf8(&remaining[..end]).unwrap(), 16).unwrap();
            remaining = &remaining[end + 2..];
            if count == 0 {
                assert_eq!(remaining, b"\r\n", "{route}: invalid terminal chunk");
                break;
            }
            assert!(remaining.len() >= count + 2, "{route}: incomplete chunk");
            body.extend_from_slice(&remaining[..count]);
            assert_eq!(&remaining[count..count + 2], b"\r\n");
            remaining = &remaining[count + 2..];
        }
        if route == "changes/baseline" {
            assert!(
                body.starts_with(&expected.stdout),
                "baseline snapshot changed"
            );
            let terminal: serde_json::Value =
                serde_json::from_slice(&body[expected.stdout.len()..]).unwrap();
            assert!(terminal["baseline"]["resume_cursor"].as_str().is_some());
            assert!(
                terminal["baseline"]["snapshot_commit_id"]
                    .as_str()
                    .is_some()
            );
        } else {
            assert_eq!(body, expected.stdout, "slow export lost or changed rows");
        }
    }
}

#[test]
fn parity_blob_get_is_byte_exact_for_full_range_empty_edge_and_snapshot_reads() {
    let p = blob_parity();

    let (local, remote) = p.run(&["blob", "get", "node", "Document", "readme", "content"]);
    assert_blob_bytes_parity("blob get full", &local, &remote, BLOB_NODE_BYTES);

    let (local, remote) = p.run(&[
        "blob", "get", "node", "Document", "readme", "content", "--offset", "1", "--length", "4",
    ]);
    assert_blob_bytes_parity("blob get range", &local, &remote, &[1, 2, 3, 4]);

    let (local, remote) = p.run(&["blob", "get", "node", "Document", "empty", "content"]);
    assert_blob_bytes_parity("blob get valid empty", &local, &remote, &[]);

    let (local, remote) = p.run(&[
        "blob",
        "get",
        "edge",
        "Attachment",
        "attachment-1",
        "payload",
    ]);
    assert_blob_bytes_parity("blob get edge", &local, &remote, BLOB_EDGE_BYTES);

    let snapshot = resolved_snapshot_id(&p.local, "main");
    let (local, remote) = p.run(&[
        "blob",
        "get",
        "node",
        "Document",
        "readme",
        "content",
        "--snapshot",
        &snapshot,
    ]);
    assert_blob_bytes_parity("blob get snapshot", &local, &remote, BLOB_NODE_BYTES);
}

#[test]
fn parity_blob_stat_preserves_exact_managed_and_external_metadata() {
    let p = blob_parity();
    // Both roots retain the same seeded snapshot and its exact native proof.
    let snapshot = resolved_snapshot_id(&p.local, "main");
    // A branch stat identifies the native manifest version and ETag, including
    // the served arm's boot claim, which leaves the seeded graph commit alone.
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let heads = [&p.local, &parity_served_graph(&p.cluster_dir)].map(|root| {
        runtime.block_on(async {
            let manifest = lance::Dataset::open(root.join("__manifest").to_str().unwrap())
                .await
                .unwrap();
            let location = manifest.manifest_location();
            // Lance discovers the local file by inode. Its object store returns
            // the wire ETag for that same file, including the quotes.
            let store = manifest.object_store(None).await.unwrap();
            let object = store
                .inner
                .get_opts(&location.path, Default::default())
                .await
                .unwrap();
            let tag = object.meta.e_tag.expect("the local manifest has an ETag");
            format!("manifest:main:v{}:etag:{tag}", location.version)
        })
    });
    assert_ne!(
        heads[0], heads[1],
        "server boot must advance its main manifest"
    );

    let (local, remote) = p.run(&[
        "blob",
        "stat",
        "node",
        "Document",
        "readme",
        "content",
        "--snapshot",
        &snapshot,
        "--json",
    ]);
    let local_managed = assert_blob_stat_parity("managed Blob stat", &local, &remote, &snapshot);
    let (local, remote) = p.run(&[
        "blob", "stat", "node", "Document", "readme", "content", "--json",
    ]);
    assert_blob_stat_head_parity("managed Blob stat", &local, &remote, &local_managed, &heads);
    assert_eq!(local_managed["kind"], "managed");
    assert_eq!(local_managed["size"], BLOB_NODE_BYTES.len());
    assert!(
        local_managed["etag"].as_str().is_some_and(|etag| {
            etag.len() == 34 && etag.starts_with('"') && etag.ends_with('"')
        })
    );

    let (local, remote) = p.run(&[
        "blob",
        "stat",
        "node",
        "Document",
        "external",
        "content",
        "--snapshot",
        &snapshot,
        "--json",
    ]);
    let local_external = assert_blob_stat_parity("external Blob stat", &local, &remote, &snapshot);
    let (local, remote) = p.run(&[
        "blob", "stat", "node", "Document", "external", "content", "--json",
    ]);
    assert_blob_stat_head_parity(
        "external Blob stat",
        &local,
        &remote,
        &local_external,
        &heads,
    );
    assert_eq!(local_external["kind"], "external");
    assert_eq!(
        local_external["uri"],
        p.blob_external_uri.as_deref().unwrap()
    );
    assert!(local_external.get("size").is_none());
    assert!(local_external.get("etag").is_none());
}

#[test]
fn parity_blob_external_get_never_follows_the_redirect() {
    let p = blob_parity();
    let (local, remote) = p.run(&["blob", "get", "node", "Document", "external", "content"]);
    assert_eq!(
        local.status.code(),
        remote.status.code(),
        "external get exit codes diverge\nlocal: {local:?}\nremote: {remote:?}"
    );
    assert!(!local.status.success());
    assert!(local.stdout.is_empty());
    assert!(remote.stdout.is_empty());
    let external_uri = p.blob_external_uri.as_deref().unwrap();
    for (arm, output) in [("local", local), ("remote", remote)] {
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(external_uri), "{arm}: {stderr}");
        assert!(stderr.contains("blob stat"), "{arm}: {stderr}");
    }
}

#[test]
fn parity_blob_shared_failures_keep_exit_codes_aligned() {
    let p = blob_parity();
    for (case, args) in [
        (
            "zero range",
            vec![
                "blob", "get", "node", "Document", "readme", "content", "--length", "0",
            ],
        ),
        (
            "out of bounds range",
            vec![
                "blob", "get", "node", "Document", "readme", "content", "--offset", "7",
            ],
        ),
        (
            "null cell",
            vec![
                "blob", "stat", "node", "Document", "null", "content", "--json",
            ],
        ),
        (
            "missing row",
            vec![
                "blob", "stat", "node", "Document", "missing", "content", "--json",
            ],
        ),
        (
            "non-Blob property",
            vec![
                "blob", "stat", "node", "Document", "readme", "note", "--json",
            ],
        ),
    ] {
        let (local, remote) = p.run(&args);
        assert_eq!(
            local.status.code(),
            remote.status.code(),
            "{case}: exit codes diverge\nlocal: {local:?}\nremote: {remote:?}"
        );
        assert!(!local.status.success(), "{case}: both arms must fail");
        assert_eq!(
            normalized_blob_error(&local),
            normalized_blob_error(&remote),
            "{case}: normalized diagnostics diverge\nlocal: {}\nremote: {}",
            String::from_utf8_lossy(&local.stderr),
            String::from_utf8_lossy(&remote.stderr),
        );
    }
}

/// The receipts of a Blob write normalized for comparison: each arm's own
/// commit identities and the ETag, which hashes its commit's transaction
/// file, are replaced once they are shown to be present.
fn normalized_blob_receipt(
    verb: &str,
    arm: &str,
    output: &std::process::Output,
) -> serde_json::Value {
    assert!(output.status.success(), "{verb}: {arm} failed: {output:?}");
    let mut receipt = parse_stdout_json(output);
    if let Some(etag) = receipt.get_mut("etag") {
        assert!(
            etag.as_str().is_some_and(|etag| etag.starts_with('"')),
            "{verb}: {arm}"
        );
        *etag = serde_json::Value::String("<volatile:etag>".into());
    }
    if let Some(commit) = receipt
        .get_mut("commit")
        .and_then(|commit| commit.as_object_mut())
    {
        assert!(commit["graph_commit_id"].is_string(), "{verb}: {arm}");
        for key in [
            "graph_commit_id",
            "parent_commit_id",
            "merged_parent_commit_id",
        ] {
            if let Some(value) = commit.get_mut(key)
                && !value.is_null()
            {
                *value = serde_json::Value::String(format!("<volatile:{key}>"));
            }
        }
    }
    scrub_volatile(&mut receipt);
    receipt
}

/// `blob <verb>` on the fixture's readme content cell, with `--json`.
fn blob_write_args<'a>(verb: &'a str, extra: &[&'a str]) -> Vec<&'a str> {
    let mut args = vec!["blob", verb, "node", "Document", "readme", "content"];
    args.extend_from_slice(extra);
    args.push("--json");
    args
}

/// Exercise a complete update whose two JSON images together exceed the
/// ordinary response budget. The twins have independent commit ids, so use
/// each arm's own continuation and compare every byte against the input.
#[test]
fn parity_blob_change_pages_preserve_both_images() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    let p = blob_write_parity();
    let path = p._temp.path().join("pair.bin");
    let put = |value: &[u8]| {
        std::fs::write(&path, value).unwrap();
        let (l, r) = p.run(&blob_write_args("put", &["--file", path.to_str().unwrap()]));
        [l, r].map(|out| {
            assert!(
                out.status.success(),
                "{}",
                String::from_utf8_lossy(&out.stderr)
            );
            parse_stdout_json(&out)["commit"]["graph_commit_id"]
                .as_str()
                .unwrap()
                .to_owned()
        })
    };
    let before = vec![0xfe; 4 * 1024 * 1024 + 1];
    let mut after = before.clone();
    *after.last_mut().unwrap() = 1;
    let [lb, rb] = put(&before);
    let (l, r) = p.run(&["changes", "poll", "--start", "now", "--json"]);
    let [lc, rc] = [l, r].map(|out| {
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        parse_stdout_json(&out)["cursor"]
            .as_str()
            .unwrap()
            .to_owned()
    });
    let [left, right] = put(&after);
    let before = format!("base64:{}", STANDARD.encode(before));
    let after = format!("base64:{}", STANDARD.encode(after));
    for (arm, local, remote) in [
        (
            "diff",
            &[
                "diff", "--from", &lb, "--to", &left, "--limit", "1", "--json",
            ][..],
            &[
                "diff", "--from", &rb, "--to", &right, "--limit", "1", "--json",
            ][..],
        ),
        (
            "commit",
            &["commit", "changes", &left, "--limit", "1", "--json"][..],
            &["commit", "changes", &right, "--limit", "1", "--json"][..],
        ),
        (
            "feed",
            &["changes", "poll", "--cursor", &lc, "--limit", "1", "--json"][..],
            &["changes", "poll", "--cursor", &rc, "--limit", "1", "--json"][..],
        ),
    ] {
        // The storage allowance is per response page, shared by both
        // images. A failed first page may publish neither rows nor a cursor.
        let total = before.len() + after.len() - 2 * "base64:".len();
        let short = (total - 1).to_string();
        let limited = ["--max-spool-bytes", short.as_str()];
        let (l, r) = run_twins(
            &p.local,
            &p.local_operator_home,
            &p.server,
            &[local, &limited].concat(),
            &[remote, &limited].concat(),
        );
        for out in [l, r] {
            assert_eq!(
                out.status.code(),
                Some(1),
                "{arm} accepted a short allowance"
            );
            // Before the first row, --json returns one failure document on
            // stdout. A partial page or a second document must fail parsing.
            let failure = parse_stdout_json(&out);
            assert_eq!(failure["disposition"]["effects"], "none", "{arm}");
            assert_eq!(failure["disposition"]["action"], "fix", "{arm}");
            assert_eq!(failure["code"], "payload_too_large", "{arm}");
            let reason = failure["error"].as_str().unwrap();
            assert!(
                reason.contains("scratch budget")
                    && reason.contains(&short)
                    && reason.contains("--max-spool-bytes"),
                "{arm} {reason}"
            );
            assert_eq!(failure["resource_limit"]["limit"], total - 1, "{arm}");
            assert_eq!(failure["resource_limit"]["actual"], total, "{arm}");
            for key in [
                "changes",
                "blocks",
                "next_page_token",
                "cursor",
                "caught_up",
            ] {
                assert!(
                    failure.get(key).is_none(),
                    "{arm} returned {key} after refusal"
                );
            }
        }
        let exact = total.to_string();
        let limits = ["--max-spool-bytes", exact.as_str()];
        for limits in [&[][..], &limits[..]] {
            let (l, r) = run_twins(
                &p.local,
                &p.local_operator_home,
                &p.server,
                &[local, limits].concat(),
                &[remote, limits].concat(),
            );
            for (out, commit) in [(l, &left), (r, &right)] {
                assert!(
                    out.status.success(),
                    "{arm} {}",
                    String::from_utf8_lossy(&out.stderr)
                );
                assert!(out.stdout.len() > 8 * 1024 * 1024);
                let page = parse_stdout_json(&out);
                assert!(page.get("next_page_token").is_none());
                let block = if arm == "feed" {
                    assert!(page["cursor"].as_str().is_some_and(|c| !c.is_empty()));
                    assert_eq!(page["caught_up"], true);
                    assert_eq!(page["blocks"].as_array().unwrap().len(), 1);
                    &page["blocks"][0]
                } else {
                    &page
                };
                assert_eq!(
                    (if arm == "diff" {
                        &block["to_commit_id"]
                    } else {
                        &block["cause"]["graph_commit_id"]
                    })
                    .as_str(),
                    Some(commit.as_str())
                );
                let changes = block["changes"].as_array().unwrap();
                assert_eq!(changes.len(), 1);
                assert_eq!(changes[0]["op"], "update");
                assert!(changes[0]["before"]["properties"]["content"] == before);
                assert!(changes[0]["after"]["properties"]["content"] == after);
            }
        }
    }
}

#[test]
fn parity_blob_put_and_clear_share_receipts_and_refusals() {
    let p = blob_write_parity();
    let payload = p._temp.path().join("parity-put.bin");
    std::fs::write(&payload, b"parity bytes\0\xff").unwrap();
    let payload = payload.to_str().unwrap();
    let with = blob_write_args;

    for (verb, args) in [
        ("blob put", with("put", &["--file", payload])),
        ("blob clear", with("clear", &[])),
        ("blob clear of a null cell", with("clear", &[])),
    ] {
        let (local, remote) = p.run(&args);
        let mut expected = normalized_blob_receipt(verb, "local", &local);
        if expected["commit"].is_object() {
            account_for_server_boot_claim(&mut expected["commit"]);
        }
        assert_eq!(
            expected,
            normalized_blob_receipt(verb, "remote", &remote),
            "{verb}: normalized receipts diverge (left=local, right=remote)"
        );
        for (arm, output) in [("local", &local), ("remote", &remote)] {
            assert_eq!(
                parse_stdout_json(output)["actor_id"],
                PARITY_ACTOR,
                "{verb}: {arm}"
            );
        }
        if verb.ends_with("null cell") {
            assert!(parse_stdout_json(&local)["commit"].is_null());
        }
    }

    // A stale validator: the same Blob precondition detail on both arms. As
    // for a graph-commit precondition, both arms exit 4: the served arm's
    // verified 412 and the embedded engine's own refusal both precede effects.
    let (local, remote) = p.run(&with(
        "put",
        &["--file", payload, "--if-match", "\"stale\""],
    ));
    assert_eq!(
        (local.status.code(), remote.status.code()),
        (Some(4), Some(4))
    );
    let (local, remote) = (parse_stdout_json(&local), parse_stdout_json(&remote));
    for (arm, refused) in [("local", &local), ("remote", &remote)] {
        assert_eq!(refused["code"], "precondition_failed", "{arm}: {refused}");
        assert!(
            refused.get("precondition_failure").is_none(),
            "{arm}: {refused}"
        );
        assert_eq!(
            refused["blob_precondition_failure"],
            serde_json::json!({}),
            "{arm}: a null cell has no validator"
        );
        assert_eq!(refused["disposition"]["action"], "refresh", "{arm}");
    }
    assert_eq!(local["error"], remote["error"]);

    // An empty file and a file of exactly the limit are written whole on both
    // arms; the served arm streams the file under its exact Content-Length.
    // `blob get` then returns each value byte for byte on both arms, so the
    // receipt's size is backed by the stored bytes. The exact-limit payload
    // is patterned, not zero-filled, so a misplaced range cannot pass.
    for (label, length) in [("empty", 0_u64), ("exact limit", 32 * 1024 * 1024)] {
        let path = p._temp.path().join(format!("parity-{length}.bin"));
        let bytes = (0..length)
            .map(|index| (index % 251) as u8)
            .collect::<Vec<u8>>();
        std::fs::write(&path, &bytes).unwrap();
        let (local, remote) = p.run(&with("put", &["--file", path.to_str().unwrap()]));
        for (arm, output) in [("local", &local), ("remote", &remote)] {
            assert!(output.status.success(), "{label} {arm}: {output:?}");
            assert_eq!(parse_stdout_json(output)["size"], length, "{label} {arm}");
        }
        let (local, remote) = p.run(&["blob", "get", "node", "Document", "readme", "content"]);
        assert_blob_bytes_parity(
            &format!("blob get after {label} put"),
            &local,
            &remote,
            &bytes,
        );
    }

    // Input over the limit is refused identically before either arm starts.
    let oversized = p._temp.path().join("parity-oversized.bin");
    std::fs::File::create(&oversized)
        .unwrap()
        .set_len(32 * 1024 * 1024 + 1)
        .unwrap();
    let (local, remote) = p.run(&with("put", &["--file", oversized.to_str().unwrap()]));
    assert_eq!(local.status.code(), remote.status.code());
    assert_eq!(parse_stdout_json(&local), parse_stdout_json(&remote));
    assert_eq!(parse_stdout_json(&local)["disposition"]["effects"], "none");
}

/// A mutation's receipt on both arms, as JSON and as the human lines. Four
/// facts stay apart: the counts are the nodes the statements matched or
/// wrote, `commit` is the content commit the mutation made or `null`, the
/// commit's kind says whether it is on the branch, and `branch_created` says
/// whether the mutation created its branch. Which nodes an update leaves
/// unchanged is decided in
/// `issue_1430_unchanged_update_publishes_no_commit.gqt`.
// contract: E4, write.changes
#[test]
fn parity_mutation_receipts_state_counts_and_publication_apart_issue_1430() {
    const SET_NOTE: &str = "query q($title: String, $other: String, $note: String) { update Document set { note: $note } where title = $title or title = $other }";
    const SET_CONTENT: &str = "query q($title: String, $c: Blob) { update Document set { content: $c } where title = $title }";
    const PROPOSE_NOTE: &str = "query q($title: String, $note: String) as commit { update Document set { note: $note } where title = $title }";
    const DETACH_NOTE: &str = "query q($title: String, $note: String) as unattached branch { update Document set { note: $note } where title = $title }";
    const README_UNCHANGED: &str = r#"{"title":"readme","other":"readme","note":"managed"}"#;
    const README_BYTES: &str = r#"{"title":"readme","c":"base64:AAECAwT/"}"#;
    const PEER_NOTE: &str = r#"{"title":"peer","note":"proposed"}"#;

    /// One mutation, run once for `--json` and once for the human lines. A row
    /// that changes a value names a fresh one per run, and a row with `from`
    /// names a fresh branch per run, created from `main`.
    struct Row {
        case: &'static str,
        source: &'static str,
        params: [&'static str; 2],
        from: Option<[&'static str; 2]>,
        matched: u64,
        commit_kind: Option<&'static str>,
    }
    let row = |case, source, params, matched, commit_kind| Row {
        case,
        source,
        params,
        from: None,
        matched,
        commit_kind,
    };
    let rows = [
        row(
            "no node matches",
            SET_NOTE,
            [r#"{"title":"nobody","other":"nobody","note":"x"}"#; 2],
            0,
            None,
        ),
        row(
            "the matched node already holds the value",
            SET_NOTE,
            [README_UNCHANGED; 2],
            1,
            None,
        ),
        Row {
            from: Some(["created-json", "created-human"]),
            ..row(
                "the branch is created and no commit is made",
                SET_NOTE,
                [README_UNCHANGED; 2],
                1,
                None,
            )
        },
        row(
            "the matched node changes",
            SET_NOTE,
            [
                r#"{"title":"peer","other":"peer","note":"first"}"#,
                r#"{"title":"peer","other":"peer","note":"second"}"#,
            ],
            1,
            Some("published"),
        ),
        row(
            "one of two matched nodes changes",
            SET_NOTE,
            [
                r#"{"title":"null","other":"peer","note":"null"}"#,
                r#"{"title":"empty","other":"peer","note":"valid empty"}"#,
            ],
            2,
            Some("published"),
        ),
        row(
            "a Blob is assigned the bytes it holds",
            SET_CONTENT,
            [README_BYTES; 2],
            1,
            Some("published"),
        ),
        row(
            "a proposal is a commit off the branch",
            PROPOSE_NOTE,
            [PEER_NOTE; 2],
            1,
            Some("unpublished"),
        ),
        row(
            "an unattached write is a commit off the branch",
            DETACH_NOTE,
            [PEER_NOTE; 2],
            1,
            Some("unattached"),
        ),
    ];

    let p = blob_write_parity();
    for Row {
        case,
        source,
        params,
        from,
        matched,
        commit_kind,
    } in rows
    {
        let args = |run: usize, json: bool| {
            let mut args = vec!["mutate", "-e", source, "--params", params[run]];
            if let Some(branches) = from {
                args.extend(["--branch", branches[run], "--from", "main"]);
            }
            if json {
                args.push("--json");
            }
            args
        };

        let (local, remote) = p.run(&args(0, true));
        match commit_kind {
            None => assert_parity(case, &local, &remote),
            Some("published") => assert_write_parity(case, &local, &remote),
            // Each arm holds its commit at a detached version of its own.
            Some(_) => assert_eq!(local.status.code(), remote.status.code(), "{case}"),
        }
        for (arm, output) in [("local", &local), ("remote", &remote)] {
            let receipt = parse_stdout_json(output);
            assert_eq!(receipt["affected_nodes"], matched, "{case}: {arm}");
            assert_eq!(receipt["affected_edges"], 0, "{case}: {arm}");
            assert_eq!(
                receipt["commit"]["kind"],
                commit_kind.map_or(serde_json::Value::Null, Into::into),
                "{case}: {arm}: {receipt}"
            );
            assert_eq!(
                receipt["branch_created"],
                from.is_some(),
                "{case}: {arm}: {receipt}"
            );
        }

        let (local, remote) = p.run(&args(1, false));
        let branch = from.map_or("main", |branches| branches[1]);
        let mut expected = vec![format!("q on {branch}: affected nodes={matched}, edges=0")];
        if from.is_some() {
            expected.insert(0, format!("branch {branch} created from main"));
        }
        expected.push(format!("actor_id: {PARITY_ACTOR}"));
        for (arm, output) in [("local", &local), ("remote", &remote)] {
            assert!(output.status.success(), "{case}: {arm}: {output:?}");
            let stdout = stdout_string(output);
            let mut lines = stdout.lines().collect::<Vec<_>>();
            assert_eq!(lines.len(), expected.len() + 1, "{case}: {arm}: {stdout:?}");
            let commit = lines.remove(expected.len() - 1);
            assert_eq!(lines, expected, "{case}: {arm}");
            let suffix = match commit_kind {
                None => {
                    assert_eq!(commit, "commit: none", "{case}: {arm}");
                    continue;
                }
                Some("published") => "",
                Some("unpublished") => " (unpublished)",
                Some(_) => " (unattached)",
            };
            let id = commit
                .strip_prefix("commit: ")
                .and_then(|commit| commit.strip_suffix(suffix))
                .unwrap_or_else(|| panic!("{case}: {arm}: {stdout:?}"));
            assert!(
                !id.is_empty() && !id.contains(' ') && id != "none",
                "{case}: {arm}: a commit prints its id and its kind when off the branch: {stdout:?}"
            );
        }
    }
}

// ---- error parity: exit codes must match for shared failure cases ----

#[test]
fn parity_errors_share_exit_codes() {
    let p = parity();

    // unknown branch on merge
    let (l, r) = p.run(&[
        "branch",
        "merge",
        "no-such-branch",
        "--into",
        "main",
        "--json",
    ]);
    assert_eq!(
        (l.status.success(), r.status.success()),
        (false, false),
        "merge of unknown branch must fail on both arms\nlocal {l:?}\nremote {r:?}"
    );

    // unknown query name in the source
    let query = fixture("test.gq");
    let (l, r) = p.run(&[
        "query",
        "--query",
        query.to_str().unwrap(),
        "no_such_query",
        "--json",
    ]);
    assert_eq!(
        (l.status.success(), r.status.success()),
        (false, false),
        "unknown query name must fail on both arms\nlocal {l:?}\nremote {r:?}"
    );

    // Required parameters fail closed on both transports, including when the
    // parameter is consumed by an inline node-property match.
    let (l, r) = p.run(&[
        "query",
        "--query",
        query.to_str().unwrap(),
        "get_person",
        "--json",
    ]);
    assert_eq!(
        (l.status.success(), r.status.success()),
        (false, false),
        "unbound required param must fail on both arms\nlocal {l:?}\nremote {r:?}"
    );
}

// ---- documented exclusions (not bugs) ----
//
// - `graphs list`: server-only today; becomes Both-capability when the
//   embedded arm enumerates the cluster catalog (RFC-009 open Q3, answered).
// - `init`, `optimize`, `cleanup`, `cluster *`: storage-plane by
//   design (must work with the server down).
#[allow(dead_code)]
const EXCLUSIONS_DOCUMENTED: () = ();

#[test]
fn known_divergences_ledger_is_current() {
    // The ledger exists so removals are deliberate: an empty list with all
    // rows green means the arms agree everywhere the matrix looks.
    assert!(
        KNOWN_DIVERGENCES.is_empty(),
        "divergences are pinned: {KNOWN_DIVERGENCES:?}"
    );
}

// ─── Change surfaces ────────────────────────────────────────────────────────

/// The twin graphs share one copied history, so commit ids, opaque type ids,
/// cursors, and page tokens are identical across the arms: parity here is
/// byte-exact after the ordinary scrub.
fn fixture_load_commit(p: &Parity) -> String {
    let (l, _r) = p.run(&["commit", "list", "--json"]);
    let commits: serde_json::Value =
        serde_json::from_slice(&l.stdout).expect("commit list emits JSON");
    let commits = commits["commits"].as_array().unwrap();
    // The oldest commit WITH a parent is the fixture load — a non-empty diff.
    commits
        .iter()
        .rev()
        .find(|commit| !commit["parent_commit_id"].is_null())
        .expect("history has a non-genesis commit")["graph_commit_id"]
        .as_str()
        .unwrap()
        .to_string()
}

#[test]
fn parity_commit_changes() {
    let p = parity();
    let commit_id = fixture_load_commit(&p);
    // --limit 1 forces the client to walk page tokens internally on BOTH arms.
    let (l, r) = p.run(&["commit", "changes", &commit_id, "--limit", "1", "--json"]);
    assert_parity("commit changes", &l, &r);
}

#[test]
fn parity_commit_changes_filtered() {
    let p = parity();
    let commit_id = fixture_load_commit(&p);
    let (l, r) = p.run(&[
        "commit", "changes", &commit_id, "--kind", "node", "--op", "insert", "--json",
    ]);
    assert_parity("commit changes filtered", &l, &r);
}

#[test]
fn parity_diff_over_shared_history() {
    let p = parity();
    let commit_id = fixture_load_commit(&p);
    let (l, _r) = p.run(&["commit", "show", &commit_id, "--json"]);
    let parent = parse_stdout_json(&l)["parent_commit_id"]
        .as_str()
        .unwrap()
        .to_string();
    // --limit 1 walks page tokens on both arms; the shared history makes the
    // endpoints, type ids and rows byte-identical.
    let (l, r) = p.run(&[
        "diff", "--from", &parent, "--to", "main", "--limit", "1", "--json",
    ]);
    assert_parity("diff", &l, &r);
    let (local, remote) = (parse_stdout_json(&l), parse_stdout_json(&r));
    assert_eq!(local, remote, "diff JSON diverges unscrubbed");
    assert_eq!(local["from_commit_id"], parent.as_str());
    assert!(!local["changes"].as_array().unwrap().is_empty());
    // The commit form and the two-point form from its parent agree.
    let (commit, _) = p.run(&["commit", "changes", &commit_id, "--json"]);
    let (between, _) = p.run(&["diff", "--from", &parent, "--to", &commit_id, "--json"]);
    assert_eq!(
        parse_stdout_json(&commit)["changes"],
        parse_stdout_json(&between)["changes"]
    );
    // A side naming nothing is the same refusal on both arms.
    let (l, r) = p.run(&["diff", "--from", "main", "--to", "nowhere"]);
    assert_eq!(l.status.code(), r.status.code());
    for output in [&l, &r] {
        assert!(!output.status.success(), "{output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr)
                .contains("'nowhere' names no branch and no commit"),
            "{output:?}"
        );
    }
}

/// Each arm writes its own commits, so commit ids differ between the arms;
/// only those are normalized before the outputs are compared.
fn without_commit_ids(output: &std::process::Output) -> serde_json::Value {
    fn normalize(value: &mut serde_json::Value) {
        match value {
            serde_json::Value::Object(map) => {
                for (key, value) in map.iter_mut() {
                    if key.ends_with("commit_id") && value.is_string() {
                        *value = serde_json::Value::String(format!("<{key}>"));
                    } else {
                        normalize(value);
                    }
                }
            }
            serde_json::Value::Array(items) => items.iter_mut().for_each(normalize),
            _ => {}
        }
    }
    let mut payload = parse_stdout_json(output);
    normalize(&mut payload);
    if let Some(base) = payload.get_mut("merge_base") {
        for key in ["graph_manifest_version", "created_at"] {
            base[key] = serde_json::Value::Null;
        }
    }
    payload
}

#[test]
fn parity_branch_review() {
    let p = parity();
    let (l, r) = p.run(&["branch", "create", "--from", "main", "feature", "--json"]);
    assert_parity("branch create (review setup)", &l, &r);
    let (l, r) = p.run(&[
        "mutate",
        "--branch",
        "feature",
        "-e",
        "query add() { insert Person { name: \"Reviewed\", age: 31 } }",
        "--json",
    ]);
    assert_write_parity("review source write", &l, &r);
    for args in [
        &["branch", "merge-base", "feature", "--json"][..],
        &[
            "branch", "diff", "feature", "--into", "main", "--limit", "1", "--json",
        ][..],
        &["diff", "--from", "main", "--to", "feature", "--json"][..],
        &["branch", "merge", "feature", "--dry-run", "--json"][..],
        // The same reads as GQ statements at the query door.
        &["query", "-e", "branch merge-base feature", "--json"][..],
        &[
            "query",
            "-e",
            "branch diff feature into main limit 1",
            "--json",
        ][..],
        &["query", "-e", "branch diff main to feature", "--json"][..],
        &["query", "-e", "branch merge feature dry run", "--json"][..],
    ] {
        let (l, r) = p.run(args);
        assert!(
            l.status.success() && r.status.success(),
            "{args:?}: {l:?} {r:?}"
        );
        assert_eq!(
            without_commit_ids(&l),
            without_commit_ids(&r),
            "{args:?}: JSON diverges beyond commit ids"
        );
    }
    let (l, _r) = p.run(&["branch", "diff", "feature", "--json"]);
    let review = parse_stdout_json(&l);
    assert_eq!(review["changes"][0]["id"], "Reviewed");
    assert_eq!(review["changes"][0]["op"], "insert");
    assert_eq!(review["base_commit_id"], review["from_commit_id"]);
    let (l, _r) = p.run(&["branch", "merge", "feature", "--dry-run", "--json"]);
    let dry = parse_stdout_json(&l);
    assert_eq!(dry["outcome"], "fast_forward");
    assert_eq!(dry["dry_run"], true);
    assert!(dry["commit"].is_null());
    let (l, _r) = p.run(&["query", "-e", "branch diff feature", "--json"]);
    let rows = parse_stdout_json(&l);
    assert_eq!(rows["query_name"], "branch diff");
    assert_eq!(rows["rows"][0]["id"], "Reviewed");
    assert_eq!(rows["rows"][0]["type"], "Person");
    assert_eq!(rows["page"]["base_commit_id"], review["base_commit_id"]);
    let (l, r) = p.run(&["query", "-e", "branch merge feature dry run", "--json"]);
    for output in [&l, &r] {
        assert_eq!(
            parse_stdout_json(output)["rows"][0]["outcome"],
            "fast_forward"
        );
    }
    // A branch read sent through `mutate` is refused as a read on both arms.
    let (l, r) = p.run(&["mutate", "-e", "branch diff feature"]);
    for output in [&l, &r] {
        assert!(!output.status.success(), "{output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr)
                .contains("statement 'branch diff' is a read; use POST /query"),
            "{output:?}"
        );
    }
    // The dry run wrote nothing: the real merge still has work to do.
    let (l, r) = p.run(&["branch", "merge", "feature", "--json"]);
    assert_write_parity("merge after the dry run", &l, &r);
    assert_eq!(parse_stdout_json(&l)["outcome"], "fast_forward");
}

#[test]
fn parity_changes_poll_beginning() {
    let p = parity();
    let (l, r) = p.run(&["changes", "poll", "--start", "beginning", "--json"]);
    assert_parity("changes poll", &l, &r);
}

#[test]
fn parity_changes_baseline() {
    let p = parity();
    let out = p._temp.path().join("baseline.jsonl");
    let out_arg = out.to_string_lossy().into_owned();
    let (l, r) = p.run(&["changes", "baseline", "--out", &out_arg, "--json"]);
    assert_parity("changes baseline", &l, &r);
    // run_both executes local then served, so the surviving file is the served
    // arm's snapshot; it must carry the shared fixture entities.
    let snapshot = std::fs::read_to_string(&out).expect("baseline snapshot file");
    assert!(
        snapshot.lines().any(|line| line.contains("Alice")),
        "the snapshot carries the fixture entities: {snapshot}"
    );
    assert!(
        !snapshot.contains("\"baseline\""),
        "the terminal handshake is not written into the snapshot file"
    );
}

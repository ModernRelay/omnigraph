//! HTTP observations for verification/lean/OperationTable.lean.
//! Keep transport errors and durable state checks here, including when the
//! integration suite runs without Lean. The model compares authorization and
//! the identity of the snapshot inherited by a named fork.

use super::*;
use axum::Router;
use tempfile::TempDir;

const FORK: &str = include_str!("../../../../omnigraph-policy/examples/fixtures/fork.yaml");
const OVERLAP: &str =
    include_str!("../../../../omnigraph-policy/examples/fixtures/overlapping.yaml");
const BLIND: &str = "
version: 1
groups: {writers: [writer]}
protected_branches: [main]
rules:
  - id: create
    allow: {actors: {group: writers}, actions: [branch_create], target_branch_scope: any}
";
const EXPORT: &str = "
version: 1
groups: {writers: [writer]}
protected_branches: [main]
rules:
  - id: create
    allow: {actors: {group: writers}, actions: [branch_create], target_branch_scope: unprotected}
  - id: export
    allow: {actors: {group: writers}, actions: [export], branch_scope: unprotected}
";

#[derive(Clone, Copy)]
enum Outcome {
    Allowed,
    Original,
    Advanced,
    Forbidden,
    Hidden,
}
use Outcome::*;

struct Case {
    label: &'static str,
    app: Router,
    fixture: omnigraph::Session,
    _temp: TempDir,
    original: String,
}

impl Case {
    async fn open(label: &'static str, policy: &'static str) -> Self {
        const SPECS: &[(&str, &str, bool)] = &[
            ("find_person", FIND_PERSON_GQ, false),
            (
                "add_person",
                "query add_person($name: String) { insert Person { name: $name } }",
                false,
            ),
        ];
        let tokens = [
            "member",
            "other",
            "writer",
            "act-bruno",
            "act-full",
            "act-invoke",
            "act-invokeonly",
            "act-noinvoke",
        ]
        .map(|actor| (actor, format!("token-{actor}")));
        let bindings = tokens
            .each_ref()
            .map(|(actor, token)| (*actor, token.as_str()));
        // Keep large fixture futures off the stack of the nested route sequences.
        let (temp, app) = Box::pin(app_with_stored_queries(SPECS, &bindings, policy)).await;
        let graph = graph_path(temp.path());
        let db = Box::pin(Omnigraph::open(graph.to_str().unwrap()))
            .await
            .unwrap();
        let original = branch_heads(&db).await["main"].clone();
        Self {
            label,
            app,
            original,
            fixture: session(db),
            _temp: temp,
        }
    }

    fn post(actor: &str, path: &str, body: Value) -> Request<Body> {
        expecting(
            Method::POST,
            &g(path),
            Some(&format!("token-{actor}")),
            &[],
            Some(body),
        )
    }

    async fn check(
        &self,
        actor: &str,
        operation: &str,
        path: &str,
        input: Value,
        expected: Outcome,
    ) -> Value {
        let before = if matches!(expected, Forbidden | Hidden) || input["dry_run"] == true {
            Some(branch_heads(&self.fixture).await)
        } else {
            None
        };
        let request = Self::post(actor, path, input);
        let (status, body) = if path == "/export" && matches!(expected, Allowed) {
            let response = self.app.clone().oneshot(request).await.unwrap();
            let status = response.status();
            let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
            let rows = serde_json::Deserializer::from_slice(&bytes)
                .into_iter::<Value>()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert!(
                rows.iter()
                    .any(|r| r["type"] == "Person" && r["data"]["name"] == "Alice")
            );
            (status, Value::Array(rows))
        } else {
            json_response(&self.app, request).await
        };
        let mut snapshot = "-";
        match expected {
            Forbidden => assert_forbidden(status, body.clone(), operation),
            Hidden => {
                assert_eq!(status, StatusCode::NOT_FOUND, "{operation}: {body}");
                assert_eq!(body["error"], "stored query not found");
            }
            Allowed | Original | Advanced => {
                assert_eq!(status, StatusCode::OK, "{operation}: {body}");
                if matches!(expected, Original | Advanced) {
                    let id = body["from_commit_id"]
                        .as_str()
                        .or_else(|| body["graph_commit_id"].as_str())
                        .expect("creation receipt or pinned query must identify its commit");
                    assert_eq!(
                        id == self.original,
                        matches!(expected, Original),
                        "{operation}: {body}"
                    );
                    snapshot = if id == self.original {
                        "initial"
                    } else {
                        "advanced"
                    };
                }
            }
        }
        if let Some(before) = before {
            assert_eq!(before, branch_heads(&self.fixture).await, "{operation}");
        }
        let decision = if status.is_success() { "allow" } else { "deny" };
        println!(
            "OMNIGRAPH_TRACE {} {actor} {operation} {decision} {snapshot}",
            self.label
        );
        body
    }

    async fn people(&self, actor: &str, branch: &str, expected: Outcome) -> Value {
        self.check(
            actor,
            &format!("query-{branch}"),
            "/query",
            json!({
                "query": "query people() { match { $p: Person } return { $p.name } }",
                "name": "people", "branch": branch
            }),
            expected,
        )
        .await
    }

    async fn create(&self, actor: &str, expected: Outcome) {
        self.check(
            actor,
            "create",
            "/branches",
            json!({"name":"scratch","from":"main"}),
            expected,
        )
        .await;
    }

    async fn export(&self, actor: &str, branch: &str, expected: Outcome) {
        self.check(
            actor,
            &format!("export-{branch}"),
            "/export",
            json!({"branch":branch, "type_names":["Person"]}),
            expected,
        )
        .await;
    }
}

fn names(response: &Value) -> Vec<&str> {
    let mut names: Vec<_> = response["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["p.name"].as_str().unwrap())
        .collect();
    names.sort_unstable();
    names
}

fn load() -> Value {
    json!({"branch":"loaded","from":"main", "mode":"replace",
        "data": r#"{"type":"Person","data":{"name":"Loaded","age":31}}"#})
}

pub(super) async fn transfers() {
    let case = Case::open("fork", FORK).await;
    let initial = case.people("other", "main", Original).await;
    assert!(names(&initial).contains(&"Alice"));
    case.people("member", "main", Forbidden).await;
    case.export("member", "main", Forbidden).await;
    case.create("member", Original).await;
    assert_eq!(
        names(&case.people("member", "scratch", Original).await),
        names(&initial)
    );

    // A separate fixture writer advances the source. The caller retains the
    // old snapshot and receives no grant for the next head.
    Box::pin(case.fixture.load(
        "main",
        r#"{"type":"Person","data":{"name":"Later","age":29}}"#,
        LoadMode::Append,
    ))
    .await
    .unwrap();
    let advanced = case.people("other", "main", Advanced).await;
    assert!(names(&advanced).contains(&"Later"));
    assert_eq!(
        names(&case.people("member", "scratch", Original).await),
        names(&initial)
    );
    case.people("member", "main", Forbidden).await;
    case.export("member", "main", Forbidden).await;

    let merge = |preview| json!({"source":"main","target":"scratch","dry_run":preview});
    for (actor, preview, publish) in [
        ("other", Allowed, Forbidden),
        ("member", Forbidden, Allowed),
    ] {
        let result = case
            .check(actor, "preview", "/branches/merge", merge(true), preview)
            .await;
        if matches!(preview, Allowed) {
            assert_eq!(result["dry_run"], true);
        }
        case.check(actor, "merge", "/branches/merge", merge(false), publish)
            .await;
    }
    let merged = case.people("member", "scratch", Allowed).await;
    assert_eq!(names(&merged), names(&advanced));

    // A missing base gets its own error before the load can fork.
    let before = branch_heads(&case.fixture).await;
    let mut missing = load();
    missing.as_object_mut().unwrap().remove("from");
    let (status, body) = json_response(&case.app, Case::post("member", "/load", missing)).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(body["error"].as_str().unwrap().contains("pass `from`"));
    assert_eq!(before, branch_heads(&case.fixture).await);

    case.check("other", "fork-load", "/load", load(), Forbidden)
        .await;
    let receipt = case
        .check("member", "fork-load", "/load", load(), Allowed)
        .await;
    assert_eq!(receipt["branch_created"], true);
    assert_eq!(receipt["base_branch"], "main");
    let loaded = case.people("member", "loaded", Allowed).await;
    assert_eq!(
        loaded["graph_commit_id"],
        receipt["commit"]["graph_commit_id"]
    );
    assert!(names(&loaded).contains(&"Later"));
    assert!(names(&loaded).contains(&"Loaded"));

    // The same load with change but no branch_create succeeds only after
    // the fixture supplies a destination. A post-fork row failure (D14)
    // has separate assertions in data_routes.
    let change = Case::open("change", POLICY_YAML).await;
    // contract: E6, write:8. Checking the proposed fork needs the same
    // branch_create grant. It cannot create the destination.
    let before = branch_heads(&change.fixture).await;
    let (status, body) =
        json_response(&change.app, Case::post("act-bruno", "/load/check", load())).await;
    assert_forbidden(status, body, "check fork without branch_create");
    assert_eq!(before, branch_heads(&change.fixture).await);
    change
        .check("act-bruno", "fork-load", "/load", load(), Forbidden)
        .await;
    Box::pin(
        change
            .fixture
            .branch_create_from(ReadTarget::branch("main"), "loaded"),
    )
    .await
    .unwrap();
    let receipt = change
        .check("act-bruno", "existing-load", "/load", load(), Allowed)
        .await;
    assert_eq!(receipt["branch_created"], false);
    assert!(names(&change.people("act-bruno", "loaded", Allowed).await).contains(&"Loaded"));

    Box::pin(scoped_transfers()).await;
}

// contract: E6, branch:1, merge:1. A named fork uses the source head's
// branch. A commit start uses the branch that wrote that same commit.
async fn scoped_transfers() {
    const SCOPED: &str = "
version: 1
groups: {team: [member]}
protected_branches: [main, release]
rules:
  - id: read
    allow: {actors: {group: team}, actions: [read], branch_scope: any}
  - id: change
    allow: {actors: {group: team}, actions: [change], branch_scope: unprotected}
  - id: transfer
    allow:
      actors: {group: team}
      actions: [branch_create, branch_merge]
      branch_scope: unprotected
      target_branch_scope: unprotected
";
    let case = Case::open("scoped", SCOPED).await;
    case.fixture.branch_create("team").await.unwrap();
    for (operation, request, expected) in [
        ("create-default", json!({"name":"scratch"}), Forbidden),
        (
            "create-protected",
            json!({"name":"release","from":"team"}),
            Forbidden,
        ),
        ("create", json!({"name":"scratch","from":"team"}), Original),
    ] {
        case.check("member", operation, "/branches", request, expected)
            .await;
    }

    // The start commit of both team and scratch was written on main.
    // Addressing that commit by ID must not disclose a denied source.
    let before = branch_heads(&case.fixture).await;
    let id = &case.original;
    for request in [
        Case::post(
            "member",
            "/branches",
            json!({"name":"copy","from_commit":id}),
        ),
        statement_request(
            "/mutate",
            "token-member",
            &format!(r#"branch create copy from commit "{id}""#),
        ),
    ] {
        let (status, body) = json_response(&case.app, request).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert_eq!(body["error"], format!("commit '{id}' not found"));
    }
    assert_eq!(branch_heads(&case.fixture).await, before);

    case.check("member", "fork-main", "/load", load(), Forbidden)
        .await;
    let mut from_team = load();
    from_team["from"] = json!("team");
    let loaded = case
        .check("member", "fork-team", "/load", from_team, Allowed)
        .await;
    assert_eq!(loaded["branch_created"], true);
    assert_eq!(loaded["base_branch"], "team");

    // The load wrote on an unprotected branch. The very same source-scoped
    // permit must admit this start by ID on both transports.
    let written = loaded["commit"]["graph_commit_id"].as_str().unwrap();
    let receipt = case
        .check(
            "member",
            "commit-start",
            "/branches",
            json!({"name":"copy", "from_commit":written}),
            Advanced,
        )
        .await;
    assert_eq!(receipt["from_commit_id"], written);
    let (status, body) = json_response(
        &case.app,
        statement_request(
            "/mutate",
            "token-member",
            &format!(r#"branch create sibling from commit "{written}""#),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let copied = branch_heads(&case.fixture).await;
    assert_eq!(copied["copy"], written);
    assert_eq!(copied["sibling"], written);

    let preview = case
        .check(
            "member",
            "preview",
            "/branches/merge",
            json!({"source":"main","target":"scratch","dry_run":true}),
            Allowed,
        )
        .await;
    assert_eq!(preview["dry_run"], true);
    case.check(
        "member",
        "merge-main",
        "/mutate",
        json!({"query":"branch merge main into scratch"}),
        Forbidden,
    )
    .await;
    case.check(
        "member",
        "merge-loaded",
        "/branches/merge",
        json!({"source":"loaded","target":"scratch"}),
        Allowed,
    )
    .await;
    let merged = branch_heads(&case.fixture).await;
    assert_ne!(merged["scratch"], before["scratch"]);
    assert_eq!(merged["main"], before["main"]);
}

pub(super) async fn groups() {
    let case = Case::open("overlap", OVERLAP).await;
    case.people("member", "main", Forbidden).await;
    case.create("other", Forbidden).await;
    case.create("member", Original).await;
    for actor in ["member", "other"] {
        case.people(actor, "scratch", Original).await;
    }
    for (label, policy, actor, export) in [
        (
            "creator",
            INGEST_CREATE_ONLY_POLICY_YAML,
            "act-bruno",
            Forbidden,
        ),
        ("blind", BLIND, "writer", Forbidden),
        ("export", EXPORT, "writer", Allowed),
    ] {
        let case = Case::open(label, policy).await;
        case.people(actor, "main", Forbidden).await;
        case.export(actor, "main", Forbidden).await;
        case.create(actor, Original).await;
        case.people(actor, "scratch", Forbidden).await;
        case.export(actor, "scratch", export).await;
    }
}

pub(super) async fn invocations() {
    let case = Case::open("stored", INVOKE_POLICY_YAML).await;
    for (actor, read, write) in [
        ("act-full", Allowed, Allowed),
        ("act-invoke", Allowed, Forbidden),
        ("act-invokeonly", Forbidden, Forbidden),
        ("act-noinvoke", Hidden, Hidden),
    ] {
        let found = case
            .check(
                actor,
                "read",
                "/queries/find_person",
                json!({"expect_mutation":false,"params":{"name":"Alice"}}),
                read,
            )
            .await;
        if matches!(read, Allowed) {
            assert_eq!(found["row_count"], 1);
        }
        let result = case
            .check(
                actor,
                "change",
                "/queries/add_person",
                json!({"expect_mutation":true,"params":{"name":actor}}),
                write,
            )
            .await;
        if matches!(write, Allowed) {
            assert_eq!(result["affected_nodes"], 1);
        }
    }
}

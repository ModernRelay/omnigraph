//! Stored-query registry boot, /queries listing, and invocation routes.
//! Moved verbatim from tests/server.rs in the modularization.

use axum::body::Body;
use axum::http::StatusCode;
use omnigraph_server::AppState;
use omnigraph_server::api::{HTTP_API_CONTRACT, HTTP_API_CONTRACT_HEADER};
use omnigraph_server::queries::{QueryRegistry, RegistrySpec};
use serde_json::{Value, json};
use serial_test::serial;

use crate::support;
use crate::support::*;

#[tokio::test(flavor = "multi_thread")]
async fn stored_wildcard_keeps_both_authorization_gates_issue_659() {
    let source = r#"query neighbors() {
        match { $p: Person, $f: Person, $p * $f, $p.name = "Alice" }
        return { $f.name }
    }"#;
    let (_temp, app) = app_with_stored_queries(
        &[("neighbors", source, false)],
        &[
            ("act-invoke", "t-invoke"),
            ("act-noinvoke", "t-noinvoke"),
            ("act-invokeonly", "t-invokeonly"),
        ],
        INVOKE_POLICY_YAML,
    )
    .await;
    let (missing_status, missing_body) = json_response(
        &app,
        invoke_request(
            "does_not_exist",
            "t-invoke",
            json!({ "expect_mutation": false }),
        ),
    )
    .await;
    let (hidden_status, hidden_body) = json_response(
        &app,
        invoke_request(
            "neighbors",
            "t-noinvoke",
            json!({ "expect_mutation": false }),
        ),
    )
    .await;
    assert_eq!(missing_status, StatusCode::NOT_FOUND);
    assert_eq!(hidden_status, StatusCode::NOT_FOUND);
    assert_eq!(hidden_body, missing_body);
    let (status, body) = json_response(
        &app,
        invoke_request(
            "neighbors",
            "t-invokeonly",
            json!({ "expect_mutation": false }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let (status, body) = json_response(
        &app,
        invoke_request("neighbors", "t-invoke", json!({ "expect_mutation": false })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["row_count"], 2);
}

#[tokio::test]
async fn signed_stored_invocation_requires_both_outer_and_inner_policy_permissions() {
    let tokens = data_tokens::DataTokens::new();
    let temp = init_loaded_graph().await;
    let graph = graph_path(temp.path());
    let policy_path = temp.path().join("policy.yaml");
    let invoker = "01M00000000000000000000005";
    let writer = "01M00000000000000000000006";
    let policy = INVOKE_POLICY_YAML
        .replace("act-noinvoke", &tokens.actor)
        .replace("\"act-invoke\"", &format!("\"principal:{invoker}\""))
        .replace("act-full", &format!("principal:{writer}"));
    std::fs::write(&policy_path, policy).unwrap();
    let registry = stored_query_registry(&[
        (
            "signed_read",
            "query signed_read() { match { $p: Person } return { $p.name } }",
            true,
        ),
        (
            "signed_insert",
            "query signed_insert($name: String, $age: I32) { replace Person { name: $name, age: $age } }",
            true,
        ),
    ]);
    let state = AppState::open_single_with_queries(
        graph.to_string_lossy().to_string(),
        vec![],
        Some(&policy_path),
        registry,
    )
    .await
    .unwrap()
    .with_data_token_trust(tokens.trust.clone());
    let app = omnigraph_server::build_app(state);
    let retired =
        tokens.token(json!([{"graph_id":"default","actions":["invoke_query","change","read"]}]));
    let (status, _) = json_response(
        &app,
        invoke_request(
            "signed_insert",
            &retired,
            json!({ "expect_mutation": true }),
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "retired grants cannot authorize invocation"
    );
    let read = tokens.identity_token();
    let (status, _) = json_response(
        &app,
        invoke_request("signed_read", &read, json!({ "expect_mutation": false })),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "missing invoke grant must hide the query"
    );
    let invoke = tokens.identity_token_for(invoker);
    let (status, _) = json_response(
        &app,
        invoke_request("signed_read", &invoke, json!({ "expect_mutation": false })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (_, before) = json_response(&app, get_request(&g("/commits?branch=main"), &read)).await;
    let params = json!({ "expect_mutation": true, "params":{"name":"Scoped","age":31}});
    let (status, _) = json_response(
        &app,
        invoke_request("signed_insert", &invoke, params.clone()),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "invoke must not authorize an inner mutation"
    );
    let (_, after) = json_response(&app, get_request(&g("/commits?branch=main"), &read)).await;
    assert_eq!(after, before);
    let write = tokens.identity_token_for(writer);
    let (status, body) = json_response(&app, invoke_request("signed_insert", &write, params)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["actor_id"], format!("principal:{writer}"));
}

async fn assert_receipt_commit_matches_get(app: &axum::Router, output: &Value, token: &str) {
    let receipt = output
        .get("commit")
        .filter(|commit| !commit.is_null())
        .expect("successful effectful stored mutation must return a commit receipt");
    let commit_id = receipt["graph_commit_id"]
        .as_str()
        .expect("commit receipt must carry graph_commit_id")
        .to_string();
    let (status, shown) = json_response(
        app,
        get_request(&g(&format!("/commits/{commit_id}")), token),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {shown}");
    assert_eq!(
        &shown, receipt,
        "receipt must be the exact published commit"
    );
}

#[tokio::test]
async fn server_boots_with_a_valid_stored_query_registry() {
    // A stored query that type-checks against the fixture schema
    // (`Person { name, age }`) must let the server boot.
    let temp = init_loaded_graph().await;
    let graph = graph_path(temp.path());
    let registry = stored_query_registry(&[(
        "find_person",
        "query find_person($name: String) { match { $p: Person, $p.name = $name } return { $p.age } }",
        false,
    )]);
    let state = AppState::open_single_with_queries(
        graph.to_string_lossy().to_string(),
        vec![],
        None,
        registry,
    )
    .await;
    assert!(
        state.is_ok(),
        "valid registry should boot: {:?}",
        state.err()
    );
}

/// E1 qualification probe, not a supported deployment path: a raw engine apply
/// cannot replace the serving contract captured before body collection. The
/// negative control deliberately bypasses cluster admission. The positive
/// control uses the production same-view transition on the same router before
/// the separate, deliberately unqualified schema/query replacement probe.
/// This needs HTTP body scheduling and handle identity, which GQT cannot express.
#[tokio::test(flavor = "multi_thread")]
async fn parked_stored_invocation_requires_a_serving_transition_barrier() {
    use std::sync::Arc;
    use std::time::Duration;

    use axum::body::Bytes;
    use axum::http::Request;
    use omnigraph_server::{GraphHandle, build_app, workload::WorkloadController};
    use omnigraph_server::{graph_id::GraphId, identity::GraphKey};
    use tower::ServiceExt;

    fn request(body: Body) -> Request<Body> {
        Request::post(g("/queries/find_person"))
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .header("content-type", "application/json")
            .body(body)
            .unwrap()
    }

    for finish_before_apply in [false, true] {
        let temp = init_loaded_graph().await;
        let state = AppState::open_single_with_queries(
            graph_path(temp.path()).to_string_lossy().into_owned(),
            vec![],
            None,
            stored_query_registry(&[("find_person", FIND_PERSON_GQ, true)]),
        )
        .await
        .unwrap();
        let handle = Arc::clone(state.routing().registry.list().pop().unwrap().handle());
        let sibling_temp = init_loaded_graph().await;
        let sibling = Arc::new(GraphHandle {
            key: GraphKey::cluster(GraphId::try_from("sibling").unwrap()),
            uri: graph_path(sibling_temp.path())
                .to_string_lossy()
                .into_owned(),
            engine: Arc::new(
                omnigraph::db::Omnigraph::open(graph_path(sibling_temp.path()).to_str().unwrap())
                    .await
                    .unwrap(),
            ),
            policy: None,
            queries: None,
        });
        let state = AppState::new_multi(
            vec![Arc::clone(&handle), sibling],
            vec![],
            None,
            WorkloadController::with_defaults(),
            None,
        )
        .unwrap();
        let operations = state.operation_runtime().clone();
        let original_epoch = state
            .routing()
            .registry
            .list()
            .into_iter()
            .find(|view| view.key == handle.key)
            .unwrap()
            .epoch();
        let original_contract = handle.engine.schema_contract_digest();
        let original_head = handle.engine.list_commits(None).await.unwrap()[0]
            .graph_commit_id
            .clone();
        let app = build_app(state.clone());
        let (polled, body_polled) = tokio::sync::oneshot::channel();
        let (release, body_released) = tokio::sync::oneshot::channel();
        let body = Body::from_stream(futures::stream::once(async move {
            polled.send(()).unwrap();
            body_released.await.unwrap();
            Ok::<_, std::io::Error>(Bytes::from_static(
                br#"{"expect_mutation":false,"params":{"name":"Alice"}}"#,
            ))
        }));
        let invocation_app = app.clone();
        let invocation =
            tokio::spawn(async move { json_response(&invocation_app, request(body)).await });
        tokio::time::timeout(Duration::from_secs(10), body_polled)
            .await
            .expect("body collection must reach the deterministic parking point")
            .unwrap();
        assert_eq!(operations.snapshot().active_reads, 1);
        assert!(!invocation.is_finished());

        let transition = if finish_before_apply {
            let transition = state
                .prepare_same_view(
                    &handle.key,
                    tokio::time::Instant::now() + Duration::from_secs(10),
                )
                .unwrap()
                .close()
                .unwrap();
            {
                let wait = transition.wait_requests();
                tokio::pin!(wait);
                assert!(
                    futures::poll!(&mut wait).is_pending(),
                    "body collection must retain the graph root before engine snapshot capture"
                );
            }
            let refused = app
                .clone()
                .oneshot(request(Body::from(
                    r#"{"expect_mutation":false,"params":{"name":"Alice"}}"#,
                )))
                .await
                .unwrap();
            assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
            // An unavailable graph asks for a retry, and says when.
            assert_eq!(refused.headers()["retry-after"], "60");
            drop(refused);
            let (status, ready) = json_response(&app, get_request("/readyz", "")).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(ready["status"], "degraded");
            assert_eq!(ready["ready_graph_count"], 1);
            assert_eq!(ready["blocked_graph_count"], 1);
            let (status, _) =
                json_response(&app, get_request("/graphs/sibling/snapshot", "")).await;
            assert_eq!(
                status,
                StatusCode::OK,
                "an unrelated graph remains available"
            );
            Some(transition)
        } else {
            None
        };

        if !finish_before_apply {
            // Deliberately unsafe composition: this is not cluster apply or the
            // guarded HTTP schema route, which validates the current registry.
            handle
                .engine
                .apply_schema(&renamed_age_schema())
                .await
                .unwrap();
        }
        release.send(()).unwrap();
        let (status, output) = tokio::time::timeout(Duration::from_secs(10), invocation)
            .await
            .expect("released invocation must finish")
            .unwrap();
        // Result delivery can precede the producer's final observer drop.
        assert!(
            tokio::time::timeout(Duration::from_secs(10), operations.wait_logical_owners())
                .await
                .expect("released invocation's logical owners must settle")
        );
        assert_eq!(operations.snapshot().active_reads, 0);
        if finish_before_apply {
            assert_eq!(status, StatusCode::OK, "{output}");
            assert_eq!(output["rows"], json!([{ "p.age": 30 }]));
            let transition = transition.unwrap();
            tokio::time::timeout(Duration::from_secs(10), transition.wait_requests())
                .await
                .unwrap()
                .unwrap();
            let next_epoch = transition.resume_same_view().unwrap();
            assert_ne!(next_epoch, original_epoch);
            let resumed = state
                .routing()
                .registry
                .list()
                .into_iter()
                .find(|view| view.key == handle.key)
                .unwrap();
            assert_eq!(resumed.epoch(), next_epoch);
            assert!(Arc::ptr_eq(resumed.handle(), &handle));
            assert_eq!(resumed.schema_contract(), &original_contract);
            assert_eq!(handle.engine.schema_contract_digest(), original_contract);
            assert_eq!(
                handle.engine.list_commits(None).await.unwrap()[0].graph_commit_id,
                original_head
            );
            let (status, output) = json_response(
                &app,
                request(Body::from(
                    r#"{"expect_mutation":false,"params":{"name":"Alice"}}"#,
                )),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{output}");
            assert_eq!(output["rows"], json!([{ "p.age": 30 }]));
            assert!(!operations.snapshot().closed);
            handle
                .engine
                .apply_schema(&renamed_age_schema())
                .await
                .unwrap();
        } else {
            assert_eq!(status, StatusCode::BAD_REQUEST, "{output}");
            assert!(
                output["error"].as_str().unwrap().contains("age"),
                "{output}"
            );
        }

        // Updating the engine does not update the immutable serving binding.
        // Even refresh cannot repair the stale stored-query source.
        handle.engine.refresh().await.unwrap();
        let old_queries = handle.queries.as_ref().unwrap();
        assert_eq!(
            old_queries.lookup("find_person").unwrap().source.as_ref(),
            FIND_PERSON_GQ
        );
        assert!(
            omnigraph_server::queries::check(old_queries, &handle.engine.catalog()).has_breakages()
        );

        let new_source = FIND_PERSON_GQ.replace("$p.age", "$p.years");
        let new_queries = stored_query_registry(&[("find_person", &new_source, true)]);
        assert!(
            !omnigraph_server::queries::check(&new_queries, &handle.engine.catalog())
                .has_breakages()
        );
        let replacement = Arc::new(GraphHandle {
            key: handle.key.clone(),
            uri: handle.uri.clone(),
            engine: Arc::clone(&handle.engine),
            policy: None,
            queries: Some(Arc::new(new_queries)),
        });
        assert!(Arc::ptr_eq(&replacement.engine, &handle.engine));
        let state = AppState::new_multi(
            vec![replacement],
            vec![],
            None,
            WorkloadController::with_defaults(),
            None,
        )
        .unwrap();
        let (status, output) = json_response(
            &build_app(state),
            request(Body::from(
                r#"{"expect_mutation":false,"params":{"name":"Alice"}}"#,
            )),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{output}");
        assert_eq!(output["rows"], json!([{ "p.years": 30 }]));
    }
}

/// A served graph whose stored query fails to compile stays served (the
/// GQ 3 RFC, Compatibility): that query alone is unavailable. `GET /queries`
/// lists it with its refusal (code, position, fix, byte edits), invoking it
/// answers `stored_query_unavailable` with the same diagnostic, and the
/// graph serves every other query.
#[tokio::test(flavor = "multi_thread")]
async fn a_stored_query_that_fails_to_compile_is_unavailable_and_the_graph_serves() {
    let temp = init_loaded_graph().await;
    let graph = graph_path(temp.path());
    let policy_path = temp.path().join("policy.yaml");
    std::fs::write(&policy_path, INVOKE_POLICY_YAML).unwrap();
    let registry = stored_query_registry_per_query(&[
        ("find_person", FIND_PERSON_GQ, true),
        // A type refusal: no `Widget` in the schema.
        (
            "ghost",
            "query ghost() { match { $w: Widget } return { $w.name } }",
            true,
        ),
        // A parse refusal whose fix is machine-applicable: `==`, a habit
        // the grammar refuses (`||` is an admitted spelling of `concat`).
        (
            "shout",
            "query shout() { match { $p: Person, $p.name == \"Alice\" } return { $p.name } }",
            true,
        ),
        // One file of three declarations, each available on its own: the
        // one that compiles serves, the refused one carries its own
        // diagnostic, and its caller is unavailable naming it.
        ("fine_mate", MIXED_GQ, true),
        ("old_mate", MIXED_GQ, true),
        ("calls_old", MIXED_GQ, true),
    ]);
    let state = AppState::open_single_with_queries(
        graph.to_string_lossy().to_string(),
        vec![("act-invoke".to_string(), "t-invoke".to_string())],
        Some(&policy_path),
        registry,
    )
    .await
    .unwrap_or_else(|err| panic!("the graph stays served: {err}"));
    let app = omnigraph_server::build_app(state);

    let (status, body) = json_response(&app, get_request(&g("/queries"), "t-invoke")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let served: Vec<&str> = body["queries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|q| q["name"].as_str().unwrap())
        .collect();
    assert_eq!(served, ["find_person", "fine_mate"], "{body}");
    let unavailable = body["unavailable"].as_array().expect("unavailable listed");
    assert_eq!(unavailable.len(), 4, "{body}");
    let old_mate = unavailable
        .iter()
        .find(|q| q["name"] == "old_mate")
        .unwrap();
    assert_eq!(old_mate["diagnostic"]["code"], "Q016", "{old_mate}");
    assert_eq!(
        old_mate["diagnostic"]["position"]["line"], 7,
        "the refusal is placed in the file: {old_mate}"
    );
    let calls_old = unavailable
        .iter()
        .find(|q| q["name"] == "calls_old")
        .unwrap();
    assert!(calls_old["diagnostic"].is_null(), "{calls_old}");
    assert!(
        calls_old["error"].as_str().unwrap().contains("`old_mate`"),
        "{calls_old}"
    );
    let ghost = unavailable.iter().find(|q| q["name"] == "ghost").unwrap();
    assert!(
        ghost["diagnostic"]["code"]
            .as_str()
            .unwrap()
            .starts_with('T'),
        "{ghost}"
    );
    assert!(ghost["diagnostic"]["position"]["line"].is_u64(), "{ghost}");
    let shout = unavailable.iter().find(|q| q["name"] == "shout").unwrap();
    assert_eq!(shout["diagnostic"]["code"], "Q014", "{shout}");
    assert!(shout["diagnostic"]["fix"].is_string(), "{shout}");
    assert!(
        !shout["diagnostic"]["suggestion"]["edits"]
            .as_array()
            .unwrap()
            .is_empty(),
        "the byte edits ride the listing: {shout}"
    );
    assert!(
        shout["error"].as_str().unwrap().contains("error[Q014]"),
        "{shout}"
    );

    // Invoking it answers the same refusal; nothing runs.
    let (status, body) = json_response(
        &app,
        invoke_request("shout", "t-invoke", json!({ "expect_mutation": false })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "stored_query_unavailable", "{body}");
    assert_eq!(body["diagnostic"], shout["diagnostic"], "{body}");
    assert_eq!(body["disposition"]["effects"], "none", "{body}");

    // The graph serves its other queries.
    let (status, body) = json_response(
        &app,
        invoke_request(
            "find_person",
            "t-invoke",
            json!({ "expect_mutation": false, "params": { "name": "Alice" } }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["row_count"], 1, "{body}");
    // So does the declaration whose file mate is refused.
    let (status, body) = json_response(
        &app,
        invoke_request("fine_mate", "t-invoke", json!({ "expect_mutation": false })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body["row_count"].as_u64().unwrap() > 0, "{body}");
    let (status, body) = json_response(
        &app,
        invoke_request("calls_old", "t-invoke", json!({ "expect_mutation": false })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "stored_query_unavailable", "{body}");
}

/// A stored-query file whose declarations compile one by one: a refused
/// declaration (line 7) and its caller sit beside one that serves.
const MIXED_GQ: &str = "query fine_mate() {\n  match { $p: Person }\n  return { $p.name }\n}\n\nquery old_mate() {\n  match { $p: Person  $p.name = \"Alice\" }\n  return { $p }\n}\n\nquery calls_old() {\n  match { from old_mate() }\n  return { $p.name }\n}\n";

/// The strict registry keeps today's behavior: one stored query that fails
/// to compile refuses the graph.
#[tokio::test]
async fn a_strict_registry_refuses_boot_on_type_broken_stored_query() {
    // A stored query referencing a type not in the schema (`Widget`)
    // must abort boot, naming the offending query.
    let temp = init_loaded_graph().await;
    let graph = graph_path(temp.path());
    let registry = stored_query_registry(&[(
        "ghost",
        "query ghost() { match { $w: Widget } return { $w.name } }",
        false,
    )]);
    let result = AppState::open_single_with_queries(
        graph.to_string_lossy().to_string(),
        vec![],
        None,
        registry,
    )
    .await;
    // `AppState` is not `Debug`, so match rather than `expect_err`.
    let err = match result {
        Ok(_) => panic!("type-broken stored query must refuse boot"),
        Err(err) => err,
    };
    let msg = err.to_string();
    assert!(
        msg.contains("ghost"),
        "error should name the broken query: {msg}"
    );
    assert!(
        msg.contains("schema check"),
        "error should mention the schema check: {msg}"
    );
    // The type refusal carries its code and where it fails, as a parse
    // refusal does.
    assert!(
        msg.contains("query 'ghost': error[T") && msg.contains(" at line 1, column "),
        "error should carry the refusal's code and position: {msg}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn invoke_stored_read_returns_rows() {
    const RANKED_PEOPLE_GQ: &str = "query ranked_people($q: String) { match { let $pop = { match { $p: Person } return { $p } }, from bm25($pop, $p.name, $q) as $score } return { $p.name, $score as $relevance } order { $score desc } limit 2 }";
    let (_temp, app) = app_with_stored_queries(
        &[
            ("find_person", FIND_PERSON_GQ, false),
            ("ranked_people", RANKED_PEOPLE_GQ, false),
            (
                "load",
                &FIND_PERSON_GQ.replace("find_person", "load"),
                false,
            ),
            (
                "ingest",
                &FIND_PERSON_GQ.replace("find_person", "ingest"),
                false,
            ),
        ],
        &[("act-invoke", "t-invoke")],
        INVOKE_POLICY_YAML,
    )
    .await;
    let (status, body) = json_response(
        &app,
        invoke_request(
            "find_person",
            "t-invoke",
            json!({ "expect_mutation": false, "params": { "name": "Alice" } }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["query_name"], "find_person");
    assert_eq!(
        body["row_count"], 1,
        "Alice is in the fixture; body: {body}"
    );
    assert!(body["rows"].is_array(), "read envelope shape; body: {body}");
    assert!(
        body.get("ranking").is_none(),
        "an unranked read reports no ranking; body: {body}"
    );

    // A stored ranked read reports its ranking as an inline one does.
    let (status, body) = json_response(
        &app,
        invoke_request(
            "ranked_people",
            "t-invoke",
            json!({ "expect_mutation": false, "params": { "q": "Alice" } }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(
        body["ranking"],
        json!({
            "by": "bm25", "order": "descending", "exhaustive": true,
            "score_columns": ["relevance"]
        })
    );

    // The stored query name is a parameter, never an upload-route selector.
    // A second chunk proves refusal happened at collection's 1 MiB bound,
    // rather than after buffering up to the load route's 32 MiB allowance.
    for name in ["find_person", "load", "ingest"] {
        use axum::body::Bytes;
        use futures::StreamExt;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tower::ServiceExt;

        let polls = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&polls);
        let chunks = futures::stream::iter([
            Ok::<_, std::io::Error>(Bytes::from(vec![b' '; 1024 * 1024 + 1])),
            Ok(Bytes::from_static(b"second chunk")),
        ])
        .inspect(move |_| {
            observed.fetch_add(1, Ordering::SeqCst);
        });
        let response = app
            .clone()
            .oneshot(invoke_request_bytes(
                name,
                "t-invoke",
                Body::from_stream(chunks),
                Some("application/json"),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE, "{name}");
        assert_eq!(polls.load(Ordering::SeqCst), 1, "{name}");
        drop(response);
        let (status, body) = json_response(
            &app,
            invoke_request(
                name,
                "t-invoke",
                json!({ "expect_mutation": false, "params":{"name":"Alice"}}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{name}: {body}");
        assert_eq!(body["row_count"], 1, "{name}: {body}");
    }

    // The graph-head precondition is mutation-only. A stored read must reject
    // it instead of silently ignoring a caller's concurrency requirement.
    let request = axum::http::Request::builder()
        .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
        .uri(g("/queries/find_person"))
        .method(axum::http::Method::POST)
        .header("content-type", "application/json")
        .header("authorization", "Bearer t-invoke")
        .header("omnigraph-if-graph-commit", "unused-on-reads")
        .body(Body::from(
            serde_json::to_vec(&json!({ "expect_mutation": false, "params": { "name": "Alice" } }))
                .unwrap(),
        ))
        .unwrap();
    let (status, body) = json_response(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("requires the fail-closed conditional route"),
        "mutation-only header must not be ignored by a stored read; body: {body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn invoke_with_mismatched_expected_kind_is_rejected() {
    // RFC-011 D3: the CLI verb asserts the stored query's kind via
    // `expect_mutation`. Invoking a read with `expect_mutation: true`
    // (i.e. `omnigraph mutate <a-read>`) is a 400 naming the right verb.
    let (_temp, app) = app_with_stored_queries(
        &[("find_person", FIND_PERSON_GQ, false)],
        &[("act-invoke", "t-invoke")],
        INVOKE_POLICY_YAML,
    )
    .await;
    let (status, body) = json_response(
        &app,
        invoke_request(
            "find_person",
            "t-invoke",
            json!({ "expect_mutation": true, "params": { "name": "Alice" } }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("'find_person' is a read — use omnigraph query find_person"),
        "expected a kind-mismatch error; body: {body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn invoke_with_matching_expected_kind_runs() {
    // The matching assertion (`omnigraph query <a-read>`) passes through.
    let (_temp, app) = app_with_stored_queries(
        &[("find_person", FIND_PERSON_GQ, false)],
        &[("act-invoke", "t-invoke")],
        INVOKE_POLICY_YAML,
    )
    .await;
    let (status, body) = json_response(
        &app,
        invoke_request(
            "find_person",
            "t-invoke",
            json!({ "expect_mutation": false, "params": { "name": "Alice" } }),
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "matching kind should run; body: {body}"
    );
    assert_eq!(body["query_name"], "find_person");
}

#[tokio::test(flavor = "multi_thread")]
async fn invoke_stored_read_distinguishes_omission_from_unknown_fields_issue_528() {
    let no_param_query = "query list_people() { match { $p: Person } return { $p.name } }";
    let optional = "query opt_person($name: String?) { match { $p: Person { name: $name } } return { $p.name } }";
    let (_temp, app) = app_with_stored_queries(
        &[
            ("list_people", no_param_query, false),
            ("opt_person", optional, false),
        ],
        &[("act-invoke", "t-invoke")],
        INVOKE_POLICY_YAML,
    )
    .await;

    let (status, body) = json_response(
        &app,
        invoke_request(
            "list_people",
            "t-invoke",
            json!({ "expect_mutation": false }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["query_name"], "list_people");

    // Even a parameterless read requires explicit intent and a JSON body.
    let (status, body) = json_response(
        &app,
        invoke_request_bytes(
            "list_people",
            "t-invoke",
            r#"{"expect_mutation":false}"#,
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE, "{body}");
    for input in ["", "{", "null", "{}", r#"{"expect_mutation":null}"#] {
        let (status, body) = json_response(
            &app,
            invoke_request_bytes("list_people", "t-invoke", input, Some("application/json")),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{input}: {body}");
        assert_eq!(body["code"], "bad_request", "{body}");
    }

    // Omission binds null. A typo must not silently do the same or select main.
    let alice = json!({ "expect_mutation": false, "params": { "name": "Alice" } });
    for (input, count) in [(json!({ "expect_mutation": false }), 0), (alice.clone(), 1)] {
        let (status, body) =
            json_response(&app, invoke_request("opt_person", "t-invoke", input)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["row_count"], count, "{body}");
    }
    for (name, input) in [
        (
            "opt_person",
            json!({ "expect_mutation": false, "branchh": "probe", "params": { "name": "Alice" } }),
        ),
        (
            "opt_person",
            json!({ "expect_mutation": false, "paramz": { "name": "Alice" } }),
        ),
        (
            "opt_person",
            json!({ "expect_mutation": false, "params": { "nmae": "Alice" } }),
        ),
        ("opt_person?branch=probe", alice),
    ] {
        let (status, body) =
            json_response(&app, invoke_request(name, "t-invoke", input.clone())).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{name} {input}: {body}");
        assert_eq!(body["code"], "bad_request", "{body}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn invoke_stored_mutation_double_gates_on_change() {
    use tower::ServiceExt;

    let specs: &[(&str, &str, bool)] = &[(
        "add_person",
        "query add_person($name: String) { replace Person { name: $name } }",
        false,
    )];
    let (_temp, app) = app_with_stored_queries(
        specs,
        &[("act-invoke", "t-invoke"), ("act-full", "t-full")],
        INVOKE_POLICY_YAML,
    )
    .await;

    // Has invoke_query but NOT change → the inner change gate denies (403).
    let (status, body) = json_response(
        &app,
        invoke_request(
            "add_person",
            "t-invoke",
            json!({ "expect_mutation": true, "params": { "name": "Eve" } }),
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "invoke_query without change must 403; body: {body}"
    );

    // Saturate the read response lane with tiny, unconsumed catalog bodies.
    // The registry's typed mutation kind must reserve independent write
    // capacity even though reads and writes share the same invocation route.
    let mut reads = Vec::new();
    for _ in 0..omnigraph_server::operations::DEFAULT_READ_OBSERVERS {
        let response = app
            .clone()
            .oneshot(get_request(&g("/queries"), "t-full"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        reads.push(response);
    }
    let (status, _) = json_response(
        &app,
        invoke_request(
            "does_not_exist",
            "t-full",
            json!({ "expect_mutation": false }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);

    // Has invoke_query + change → applied.
    let (status, body) = json_response(
        &app,
        invoke_request(
            "add_person",
            "t-full",
            json!({ "expect_mutation": true, "params": { "name": "Eve" } }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["affected_nodes"], 1, "body: {body}");
    drop(reads);
    assert_receipt_commit_matches_get(&app, &body, "t-full").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn invoke_stored_query_bad_param_is_400() {
    let (_temp, app) = app_with_stored_queries(
        &[("find_person", FIND_PERSON_GQ, false)],
        &[("act-invoke", "t-invoke")],
        INVOKE_POLICY_YAML,
    )
    .await;
    // `name` is declared String; pass a number.
    let (status, body) = json_response(
        &app,
        invoke_request(
            "find_person",
            "t-invoke",
            json!({ "expect_mutation": false, "params": { "name": 123 } }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert!(
        body["error"].as_str().unwrap_or_default().contains("name"),
        "400 should name the offending param; body: {body}"
    );

    for (params, error) in [
        (json!({}), "parameter 'name' not provided"),
        (
            json!({ "nmae": "Alice" }),
            "unknown stored query parameter 'nmae'",
        ),
    ] {
        let (status, body) = json_response(
            &app,
            invoke_request(
                "find_person",
                "t-invoke",
                json!({ "expect_mutation": false, "params": params }),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
        assert_eq!(body["code"], "bad_request", "body: {body}");
        assert_eq!(body["error"], error, "body: {body}");
    }

    // The invocation's branch is used as written: a padded spelling of main
    // is refused before the inner read gate, not read as main.
    let (status, body) = json_response(
        &app,
        invoke_request(
            "find_person",
            "t-invoke",
            json!({ "expect_mutation": false, "params": { "name": "Alice" }, "branch": "main " }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["code"], "bad_request", "body: {body}");
}

/// A key the invocation body does not define is refused, never ignored: a
/// misspelled `branch` would otherwise read `main`, a misspelled `params`
/// would bind nothing, and a misspelled `expect_mutation` would skip the kind
/// check. The refusal names the key and the keys the body accepts.
#[tokio::test(flavor = "multi_thread")]
async fn invoke_stored_query_refuses_unknown_body_keys_issue_528() {
    let (_temp, app) = app_with_stored_queries(
        &[("find_person", FIND_PERSON_GQ, false)],
        &[("act-invoke", "t-invoke")],
        INVOKE_POLICY_YAML,
    )
    .await;
    for (body, key) in [
        (
            json!({ "params": { "name": "Alice" }, "branchh": "main" }),
            "branchh",
        ),
        (json!({ "paramz": { "name": "Alice" } }), "paramz"),
        (
            json!({ "params": { "name": "Alice" }, "expect_mutaton": true }),
            "expect_mutaton",
        ),
    ] {
        let (status, body) =
            json_response(&app, invoke_request("find_person", "t-invoke", body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
        assert_eq!(body["code"], "bad_request", "body: {body}");
        assert_eq!(body["disposition"]["effects"], "none", "body: {body}");
        let error = body["error"].as_str().unwrap_or_default();
        assert!(
            error.contains(&format!("unknown field `{key}`")),
            "the refusal names the key; body: {body}"
        );
        for accepted in ["params", "branch", "snapshot", "expect_mutation"] {
            assert!(
                error.contains(&format!("`{accepted}`")),
                "the refusal names the accepted key {accepted}; body: {body}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn invoke_unknown_query_and_denied_actor_return_identical_404() {
    use tower::ServiceExt;

    let (_temp, app) = app_with_stored_queries(
        &[
            ("find_person", FIND_PERSON_GQ, false),
            (
                "add_person",
                "query add_person($name: String) { replace Person { name: $name } }",
                false,
            ),
        ],
        &[("act-invoke", "t-invoke"), ("act-noinvoke", "t-noinvoke")],
        INVOKE_POLICY_YAML,
    )
    .await;

    // Authorized actor, unknown query name → 404.
    let (unknown_status, unknown_body) = json_response(
        &app,
        invoke_request(
            "does_not_exist",
            "t-invoke",
            json!({ "expect_mutation": false }),
        ),
    )
    .await;
    // Denied actor (no invoke_query), real query name → 404.
    let (denied_status, denied_body) = json_response(
        &app,
        invoke_request(
            "find_person",
            "t-noinvoke",
            json!({ "expect_mutation": false, "params": { "name": "Alice" } }),
        ),
    )
    .await;

    assert_eq!(unknown_status, StatusCode::NOT_FOUND);
    assert_eq!(denied_status, StatusCode::NOT_FOUND);
    assert_eq!(
        unknown_body, denied_body,
        "deny must be byte-identical to a missing query (no catalog probing)"
    );

    let mut reads = Vec::new();
    for _ in 0..omnigraph_server::operations::DEFAULT_READ_OBSERVERS {
        let response = app
            .clone()
            .oneshot(get_request(&g("/queries"), "t-invoke"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        reads.push(response);
    }
    for name in ["find_person", "add_person", "does_not_exist"] {
        let (status, body) = json_response(
            &app,
            invoke_request(name, "t-noinvoke", json!({ "expect_mutation": false })),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{name}");
        assert_eq!(body, denied_body, "admission must not reveal {name}'s kind");
    }
    drop(reads);
}

#[tokio::test(flavor = "multi_thread")]
async fn invoke_query_holder_without_read_sees_403_not_404() {
    // The 404-hiding is for callers WITHOUT invoke_query. An actor that
    // HOLDS invoke_query but lacks `read` clears the boundary gate, then the
    // inner read gate denies → 403 for an EXISTING read query, vs 404 for an
    // unknown one. Existence is visible to grant-holders by design (the
    // documented double-gate); this pins that actual contract.
    let (_temp, app) = app_with_stored_queries(
        &[("find_person", FIND_PERSON_GQ, false)],
        &[("act-invokeonly", "t-invokeonly")],
        INVOKE_POLICY_YAML,
    )
    .await;
    let (exists_status, _) = json_response(
        &app,
        invoke_request(
            "find_person",
            "t-invokeonly",
            json!({ "expect_mutation": false, "params": { "name": "Alice" } }),
        ),
    )
    .await;
    let (absent_status, _) = json_response(
        &app,
        invoke_request(
            "does_not_exist",
            "t-invokeonly",
            json!({ "expect_mutation": false }),
        ),
    )
    .await;
    assert_eq!(
        exists_status,
        StatusCode::FORBIDDEN,
        "an existing read query the holder can't read → inner-gate 403"
    );
    assert_eq!(
        absent_status,
        StatusCode::NOT_FOUND,
        "unknown query still 404s"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn list_queries_returns_only_exposed_with_typed_params() {
    let (_temp, app) = app_with_stored_queries(
        &[
            ("find_person", FIND_PERSON_GQ, true),
            (
                "add_person",
                "query add_person($name: String) { replace Person { name: $name } }",
                true,
            ),
            (
                "people_named",
                "query people_named($note: String?, $name: String = \"Alice\") { match { $p: Person, $p.name = $name } return { $p.name } }",
                true,
            ),
            (
                "hidden",
                "query hidden() { match { $p: Person } return { $p.name } }",
                false,
            ),
        ],
        &[("act-invoke", "t-invoke")],
        INVOKE_POLICY_YAML,
    )
    .await;
    let (status, body) = json_response(&app, get_request(&g("/queries"), "t-invoke")).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");

    let entries = body["queries"].as_array().unwrap();
    let names: Vec<&str> = entries
        .iter()
        .map(|q| q["name"].as_str().unwrap())
        .collect();
    assert!(
        names.contains(&"find_person") && names.contains(&"add_person"),
        "exposed queries listed: {names:?}"
    );
    assert!(
        !names.contains(&"hidden"),
        "non-exposed query hidden from the catalog: {names:?}"
    );

    let fp = entries.iter().find(|q| q["name"] == "find_person").unwrap();
    assert_eq!(fp["mutation"], false);
    assert_eq!(fp["tool_name"], "find_person");
    assert_eq!(fp["params"][0]["name"], "name");
    assert_eq!(fp["params"][0]["kind"], "string");
    let ap = entries.iter().find(|q| q["name"] == "add_person").unwrap();
    assert_eq!(ap["mutation"], true, "stored insert → mutation");
    // A declared default is listed, so a defaulted parameter reads as one
    // the caller may omit; a nullable one without a default carries none.
    let named = entries
        .iter()
        .find(|q| q["name"] == "people_named")
        .unwrap();
    assert_eq!(
        named["params"],
        json!([
            {"name":"note","kind":"string","nullable":true},
            {"name":"name","kind":"string","nullable":false,"default":"Alice"}
        ])
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn list_queries_is_read_gated_so_a_non_invoker_can_list() {
    // The catalog is read-gated (not invoke_query-gated), so a reader who
    // lacks invoke_query still enumerates the exposed queries — the
    // documented probe-oracle gap until per-query Cedar filtering lands.
    let (_temp, app) = app_with_stored_queries(
        &[("find_person", FIND_PERSON_GQ, true)],
        &[("act-noinvoke", "t-noinvoke")],
        INVOKE_POLICY_YAML,
    )
    .await;
    let (status, body) = json_response(&app, get_request(&g("/queries"), "t-noinvoke")).await;
    assert_eq!(status, StatusCode::OK, "read-gated catalog; body: {body}");
    let names: Vec<&str> = body["queries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|q| q["name"].as_str().unwrap())
        .collect();
    assert!(
        names.contains(&"find_person"),
        "a reader lists the catalog despite lacking invoke_query: {names:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn list_queries_surfaces_query_description_and_instruction() {
    // E2e for the query-level `.gq` surface: `@description`/`@instruction` on
    // a stored query declaration are carried through to clients via the typed
    // `QueryCatalogEntry` fields over `GET /queries`. A query without them
    // omits both fields (serde `skip_serializing_if = "Option::is_none"`).
    let described = "query described($name: String) \
        @description(\"Find a person by exact name.\") \
        @instruction(\"Use for exact lookups; prefer search for fuzzy matches.\") \
        { match { $p: Person, $p.name = $name } return { $p.age } }";
    let (_temp, app) = app_with_stored_queries(
        &[
            ("described", described, true),
            (
                "bare",
                "query bare() { match { $p: Person } return { $p.name } }",
                true,
            ),
        ],
        &[("act-invoke", "t-invoke")],
        INVOKE_POLICY_YAML,
    )
    .await;
    let (status, body) = json_response(&app, get_request(&g("/queries"), "t-invoke")).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let entries = body["queries"].as_array().unwrap();

    let described = entries.iter().find(|q| q["name"] == "described").unwrap();
    assert_eq!(
        described["description"], "Find a person by exact name.",
        "query @description surfaces over GET /queries: {described}"
    );
    assert_eq!(
        described["instruction"], "Use for exact lookups; prefer search for fuzzy matches.",
        "query @instruction surfaces over GET /queries: {described}"
    );

    let bare = entries.iter().find(|q| q["name"] == "bare").unwrap();
    assert!(
        bare.get("description").is_none() && bare.get("instruction").is_none(),
        "a query without the annotations omits both fields: {bare}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn list_queries_is_empty_when_no_registry() {
    let (_temp, app) = app_for_loaded_graph_with_auth("demo-token").await;
    let (status, body) = json_response(&app, get_request(&g("/queries"), "demo-token")).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert!(
        body["queries"].as_array().unwrap().is_empty(),
        "no stored-query registry → empty catalog"
    );
}

/// GitHub #365: a stored mutation invoked by name honors the same
/// `Omnigraph-If-Graph-Commit` branch-head precondition as `POST /mutate` —
/// this is the CLI's `mutate <name>` path in served deployments, so without it
/// the flag would silently not apply to stored mutations.
#[tokio::test(flavor = "multi_thread")]
async fn invoke_stored_mutation_graph_commit_precondition_issue_365() {
    async fn head_commit_id(app: &axum::Router) -> String {
        let (status, out) =
            json_response(app, get_request(&g("/commits?branch=main"), "t-full")).await;
        assert_eq!(status, StatusCode::OK, "body: {out}");
        out["commits"]
            .as_array()
            .expect("commit list")
            .iter()
            .max_by_key(|commit| commit["graph_manifest_version"].as_u64().unwrap())
            .expect("loaded graph has at least one commit")["graph_commit_id"]
            .as_str()
            .unwrap()
            .to_string()
    }
    fn invoke_with_graph_commit_precondition(
        name: &str,
        body: serde_json::Value,
        expected_commit: &str,
    ) -> axum::http::Request<Body> {
        axum::http::Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g(&format!("/queries/{name}/if-graph-commit")))
            .method(axum::http::Method::POST)
            .header("content-type", "application/json")
            .header("authorization", "Bearer t-full")
            .header("omnigraph-if-graph-commit", expected_commit)
            .body(Body::from(serde_json::to_vec(&body).unwrap()))
            .unwrap()
    }

    let specs: &[(&str, &str, bool)] = &[
        ("find_person", FIND_PERSON_GQ, false),
        (
            "add_person",
            "query add_person($name: String) { replace Person { name: $name } }",
            false,
        ),
    ];
    let (_temp, app) =
        app_with_stored_queries(specs, &[("act-full", "t-full")], INVOKE_POLICY_YAML).await;
    let stale_head = head_commit_id(&app).await;

    let params = json!({ "name": "Refused" });
    // Valid parameters and a matching head would allow the write on either
    // route if a missing or mismatched assertion slipped through.
    for input in [
        json!({ "params": params }),
        json!({ "expect_mutation": null, "params": params }),
        json!({ "expect_mutation": false, "params": params }),
        json!({ "expect_mutation": true, "branchh": "probe", "params": params }),
        json!({ "expect_mutaton": false, "params": params }),
    ] {
        for request in [
            invoke_request("add_person", "t-full", input.clone()),
            invoke_with_graph_commit_precondition("add_person", input.clone(), &stale_head),
        ] {
            let (status, error) = json_response(&app, request).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{input}: {error}");
            assert_eq!(error["code"], "bad_request", "{error}");
            assert_eq!(error["disposition"]["effects"], "none", "{error}");
        }
    }
    let (status, rows) = json_response(
        &app,
        invoke_request(
            "find_person",
            "t-full",
            json!({ "expect_mutation": false, "params": params }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{rows}");
    assert_eq!(rows["graph_commit_id"], stale_head, "{rows}");
    assert_eq!(rows["row_count"], 0, "{rows}");

    let conditional_body = json!({ "expect_mutation": true, "params": params });
    let request = axum::http::Request::builder()
        .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
        .uri(g("/queries/add_person/if-graph-commit"))
        .method(axum::http::Method::POST)
        .header("content-type", "application/json")
        .header("authorization", "Bearer t-full")
        .body(Body::from(serde_json::to_vec(&conditional_body).unwrap()))
        .unwrap();
    let (status, _) = json_response(&app, request).await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "the stored conditional capability route requires its header"
    );
    let request = axum::http::Request::builder()
        .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
        .uri(g("/queries/add_person"))
        .method(axum::http::Method::POST)
        .header("content-type", "application/json")
        .header("authorization", "Bearer t-full")
        .header("omnigraph-if-graph-commit", &stale_head)
        .body(Body::from(serde_json::to_vec(&conditional_body).unwrap()))
        .unwrap();
    let (status, _) = json_response(&app, request).await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "the ordinary stored route must reject an unsafe optional CAS header"
    );

    // A plain invoke advances the head past the commit the caller read.
    let (status, body) = json_response(
        &app,
        invoke_request(
            "add_person",
            "t-full",
            json!({ "expect_mutation": true, "params": { "name": "Eve" } }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");

    // Stale precondition: 412 with structured details, no effect.
    let (status, body) = json_response(
        &app,
        invoke_with_graph_commit_precondition(
            "add_person",
            json!({ "expect_mutation": true, "params": { "name": "Zed" } }),
            &stale_head,
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::PRECONDITION_FAILED,
        "stale graph-commit precondition on a stored mutation must 412; body: {body}"
    );
    assert_eq!(body["precondition_failure"]["expected"], json!(stale_head));

    let current_head = head_commit_id(&app).await;
    let (status, body) = json_response(
        &app,
        invoke_with_graph_commit_precondition(
            "add_person",
            json!({ "expect_mutation": true, "params": { "name": "Zed" } }),
            &current_head,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["affected_nodes"], 1, "body: {body}");
    assert_receipt_commit_matches_get(&app, &body, "t-full").await;
}

/// A stored mutation takes `from` on both of its routes, under the rules of
/// `POST /mutate`: the creation grant is asked, a missing branch is created,
/// and a named head covers the create. A stored read refuses the field.
#[tokio::test(flavor = "multi_thread")]
async fn invoke_stored_mutation_with_from_creates_a_missing_branch() {
    let specs: &[(&str, &str, bool)] = &[
        ("find_person", FIND_PERSON_GQ, false),
        (
            "add_person",
            "query add_person($name: String) { insert Person { name: $name } }",
            false,
        ),
    ];
    let add = |name: &str, branch: &str, from: Option<&str>| {
        let mut body = json!({
            "expect_mutation": true,
            "params": { "name": name },
            "branch": branch,
        });
        if let Some(from) = from {
            body["from"] = json!(from);
        }
        body
    };

    let (_temp, app) =
        app_with_stored_queries(specs, &[("act-full", "t-full")], INVOKE_POLICY_YAML).await;
    let (status, body) = json_response(
        &app,
        invoke_request("add_person", "t-full", add("Eve", "review", Some("main"))),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "`act-full` may change every branch and create none: {body}"
    );

    let policy = format!(
        "{INVOKE_POLICY_YAML}  - id: full-can-create\n    allow:\n      actors: {{ group: full }}\n      actions: [branch_create]\n      target_branch_scope: any\n"
    );
    let (_temp, app) = app_with_stored_queries(specs, &[("act-full", "t-full")], &policy).await;

    let (status, body) = json_response(
        &app,
        invoke_request("add_person", "t-full", add("Eve", "review", None)),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(
        body["error"],
        "branch 'review' not found; pass `from` to create it"
    );

    let (status, body) = json_response(
        &app,
        invoke_request("add_person", "t-full", add("Eve", "review", Some("main"))),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["branch_created"], true);
    assert_eq!(body["base_branch"], "main");

    let (status, rows) = json_response(
        &app,
        invoke_request(
            "find_person",
            "t-full",
            json!({ "expect_mutation": false, "params": { "name": "Alice" } }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{rows}");
    let head = rows["graph_commit_id"].as_str().unwrap().to_string();
    let conditional = axum::http::Request::builder()
        .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
        .uri(g("/queries/add_person/if-graph-commit"))
        .method(axum::http::Method::POST)
        .header("content-type", "application/json")
        .header("authorization", "Bearer t-full")
        .header("omnigraph-if-graph-commit", &head)
        .body(Body::from(
            serde_json::to_vec(&add("Fay", "cond", Some("main"))).unwrap(),
        ))
        .unwrap();
    let (status, body) = json_response(&app, conditional).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["branch_created"], true);

    let (status, body) = json_response(
        &app,
        invoke_request(
            "find_person",
            "t-full",
            json!({
                "expect_mutation": false,
                "params": { "name": "Alice" },
                "from": "main",
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        body["error"],
        "a base branch applies only to stored mutations; drop `from`"
    );
}

const OLDER_OR_NAMED_GQ: &str = "query older_or_named($name: String) { match { $p: Person, ($p.age > 30 or $p.name = $name) } return { $p.name } }";

/// A stored query whose predicate is a disjunction answers with the rows of
/// both arms.
#[tokio::test(flavor = "multi_thread")]
async fn stored_read_with_a_compound_predicate_answers_both_arms() {
    let specs: &[(&str, &str, bool)] = &[("older_or_named", OLDER_OR_NAMED_GQ, false)];
    let (_temp, app) =
        app_with_stored_queries(specs, &[("act-invoke", "t-invoke")], INVOKE_POLICY_YAML).await;
    let (status, body) = json_response(
        &app,
        invoke_request(
            "older_or_named",
            "t-invoke",
            json!({ "expect_mutation": false, "params": { "name": "Bob" } }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(
        body["row_count"], 2,
        "Charlie is older than 30 and Bob is named; body: {body}"
    );
    let mut names: Vec<&str> = body["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["p.name"].as_str().unwrap_or_default())
        .collect();
    names.sort_unstable();
    assert_eq!(names, ["Bob", "Charlie"], "body: {body}");
}

fn spec(name: &str, source: &str) -> RegistrySpec {
    RegistrySpec {
        name: name.to_string(),
        source: source.to_string(),
        expose: true,
        tool_name: None,
    }
}

fn cluster_invoke(graph_id: &str, name: &str, body: Value) -> axum::http::Request<Body> {
    axum::http::Request::builder()
        .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
        .uri(format!("/graphs/{graph_id}/queries/{name}"))
        .method(axum::http::Method::POST)
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap()
}

/// A stored `… where and = 1` statement or `as and` no longer parses, the registry refusal the cluster
/// boot quarantines on and the import refuses; rewritten to `conj`, the registry imports,
/// applies, boots under strict `require_all_graphs` with no quarantine, and serves.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn registry_rewritten_away_from_reserved_words_reloads_without_quarantine() {
    let reserved_where = "query clear_flag() { update Person set { and: 0 } where and = 1 }";
    let reserved_alias =
        "query by_and() { match { $p: Person } return { $p.slug, $p.and as and } order { and } }";
    let errors = QueryRegistry::from_specs(vec![
        spec("clear_flag", reserved_where),
        spec("by_and", reserved_alias),
    ])
    .expect_err("reserved-word sources must not load");
    let details: Vec<String> = errors.iter().map(ToString::to_string).collect();
    assert!(
        details.iter().any(|detail| {
            detail.contains("stored query 'clear_flag'") && detail.contains("is not a statement")
        }),
        "{details:?}"
    );
    // The refusal carries what an upgrade rewrites from: its code, where it
    // fails, and its fix with the byte-range edits (the alias and the order
    // key renamed).
    assert!(
        details.iter().any(|detail| {
            detail.contains("stored query 'by_and'")
                && detail.contains("error[Q005] at line 1, column ")
                && detail.contains("cannot be a return alias")
                && detail.contains("edits: bytes ")
                && detail.matches("\"$and_\"").count() == 2
        }),
        "{details:?}"
    );
    assert!(
        details.iter().any(|detail| {
            detail.contains("stored query 'clear_flag'")
                && detail.contains("error[")
                && detail.contains(" at line 1, column ")
        }),
        "{details:?}"
    );

    let cluster_yaml = r#"
version: 1
graphs:
  knowledge:
    schema: ./people.pg
    queries:
      add_person:
        file: ./mutations.gq
      clear_flag:
        file: ./mutations.gq
      by_conj:
        file: ./reads.gq
"#;

    let reserved = tempfile::tempdir().unwrap();
    std::fs::write(
        reserved.path().join("people.pg"),
        "\nnode Person {\n  slug: String @key\n  and: I64\n}\n",
    )
    .unwrap();
    std::fs::write(
        reserved.path().join("mutations.gq"),
        format!(
            "query add_person($slug: String, $n: I64) {{ replace Person {{ slug: $slug, and: $n }} }}\n{reserved_where}\n"
        ),
    )
    .unwrap();
    std::fs::write(
        reserved.path().join("reads.gq"),
        reserved_alias.replace("by_and", "by_conj"),
    )
    .unwrap();
    std::fs::write(reserved.path().join("cluster.yaml"), cluster_yaml).unwrap();
    let import = omnigraph_cluster::validate_config_dir(reserved.path());
    assert!(!import.ok, "{:?}", import.diagnostics);
    let parse_errors: Vec<&str> = import
        .diagnostics
        .iter()
        .filter(|diagnostic| diagnostic.code == "query_parse_error")
        .map(|diagnostic| diagnostic.message.as_str())
        .collect();
    assert!(
        parse_errors
            .iter()
            .any(|message| message.contains("is not a statement"))
            && parse_errors
                .iter()
                .any(|message| message.contains("cannot be a return alias")),
        "both reserved-word sources are refused at import: {:?}",
        import.diagnostics
    );

    let rewritten = tempfile::tempdir().unwrap();
    std::fs::write(
        rewritten.path().join("people.pg"),
        "\nnode Person {\n  slug: String @key\n  conj: I64\n}\n",
    )
    .unwrap();
    std::fs::write(
        rewritten.path().join("mutations.gq"),
        "query add_person($slug: String, $n: I64) { replace Person { slug: $slug, conj: $n } }\nquery clear_flag() { match { $x: Person, $x.conj = 1 }  update $x set { conj: 0 } }\n",
    )
    .unwrap();
    std::fs::write(
        rewritten.path().join("reads.gq"),
        "query by_conj() { match { $p: Person } return { $p.slug, $p.conj as $conj } order { $conj } }\n",
    )
    .unwrap();
    std::fs::write(rewritten.path().join("cluster.yaml"), cluster_yaml).unwrap();
    support::apply_cluster_fixture(rewritten.path()).await;

    let mut settings = cluster_settings(rewritten.path()).await.unwrap();
    settings
        .cluster_admission
        .take()
        .unwrap()
        .release_after_settlement()
        .await
        .unwrap();
    let omnigraph_server::ServerConfigMode::Multi {
        graphs,
        config_path,
        server_policy,
        ..
    } = settings.mode;
    assert_eq!(graphs.len(), 1, "the one graph is served, none quarantined");
    let state = omnigraph_server::open_multi_graph_state(
        graphs,
        Vec::new(),
        server_policy.as_ref(),
        config_path,
        true,
    )
    .await
    .unwrap();
    let app = omnigraph_server::build_app(state);

    let (status, body) = json_response(
        &app,
        cluster_invoke(
            "knowledge",
            "add_person",
            json!({ "expect_mutation": true, "params": { "slug": "one", "n": 1 } }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let (status, body) = json_response(
        &app,
        cluster_invoke(
            "knowledge",
            "clear_flag",
            json!({ "expect_mutation": true }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["affected_nodes"], 1, "body: {body}");
    let (status, body) = json_response(
        &app,
        cluster_invoke("knowledge", "by_conj", json!({ "expect_mutation": false })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["row_count"], 1, "body: {body}");
    assert_eq!(body["rows"][0]["conj"], 0, "body: {body}");
}

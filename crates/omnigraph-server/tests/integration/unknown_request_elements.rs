//! Rule 1 of the compatibility design: servers only add, so a server REJECTS a
//! request element it does not understand, before any effects, instead of
//! ignoring it. An old server that ignored an unknown field would run a new
//! client's request in a shape the client did not ask for.
//!
//! The protected operations come from the one served OpenAPI document, so a new
//! route cannot be added without being held to the rule.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use omnigraph_server::api::{API_VERSION, API_VERSION_HEADER};
use omnigraph_server::served_openapi;
use serde_json::{Value, json};

use crate::support::{app_for_loaded_graph_with_auth, g, json_response};

const QUERY_PROBE: &str = "zz_unknown_query_probe=1";
const BODY_PROBE: &str = "zz_unknown_field_probe";

/// A concrete path for a template, addressing the `default` graph.
fn concrete(template: &str) -> String {
    template
        .replace("/graphs/{graph_id}", "/graphs/default")
        .replace("{branch_name}", "main")
        .replace("{commit_id}", "01HZZZZZZZZZZZZZZZZZZZZZZZ")
        .replace("{operation_id}", "operation-1")
        .replace("{query_name}", "no_such_query")
        .replace("{deployment_id}", "deployment-1")
}

fn request(method: &Method, uri: &str, json_body: Option<Value>) -> Request<Body> {
    let builder = Request::builder()
        .method(method)
        .uri(uri)
        .header(API_VERSION_HEADER, API_VERSION)
        .header("authorization", "Bearer demo-token");
    match json_body {
        Some(body) => builder
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&body).unwrap()))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
    }
}

/// Every protected per-graph operation refuses a query parameter it does not
/// declare, and every JSON body type refuses an unknown field, with the 400 the
/// rest of the error contract uses and before the operation runs.
#[tokio::test(flavor = "multi_thread")]
async fn every_protected_operation_refuses_what_it_does_not_understand() {
    let (_temp, app) = app_for_loaded_graph_with_auth("demo-token").await;
    let doc = serde_json::to_value(served_openapi()).unwrap();
    let mut query_probes = 0;
    let mut body_probes = 0;
    for (template, item) in doc["paths"].as_object().unwrap() {
        // Cluster routes need a cluster-mode server; their body types deny
        // unknown fields (`cluster_request_bodies_deny_unknown_fields` below).
        let protected = template == "/graphs"
            || template == "/graphs/discovery"
            || template.starts_with("/graphs/{graph_id}/");
        if !protected {
            continue;
        }
        for (method, operation) in item.as_object().unwrap() {
            let Ok(http_method) = method.to_ascii_uppercase().parse::<Method>() else {
                continue;
            };
            if !matches!(http_method.as_str(), "GET" | "POST" | "PUT" | "DELETE") {
                continue;
            }
            let path = concrete(template);

            // An unknown query parameter: refused, whatever else the request is.
            let (status, body) = json_response(
                &app,
                request(&http_method, &format!("{path}?{QUERY_PROBE}"), None),
            )
            .await;
            assert_eq!(
                status,
                StatusCode::BAD_REQUEST,
                "{method} {template}: {body}"
            );
            assert!(
                body["error"]
                    .as_str()
                    .unwrap_or_default()
                    .contains("unknown query parameter 'zz_unknown_query_probe'"),
                "{method} {template}: {body}"
            );
            query_probes += 1;

            // An unknown field in a JSON body: serde names the unknown field
            // before it can name a missing one, so this proves the type is closed.
            let json_body = operation["requestBody"]["content"].get("application/json");
            if json_body.is_some() {
                let (status, body) = json_response(
                    &app,
                    request(&http_method, &path, Some(json!({ BODY_PROBE: 1 }))),
                )
                .await;
                // This app's policy does not grant `maintain`, and authorization
                // answers before the body is read; the type is checked statically
                // in `cluster_request_bodies_deny_unknown_fields`.
                if matches!(status, StatusCode::FORBIDDEN | StatusCode::NOT_FOUND) {
                    // Also the stored-query routes: the query name resolves
                    // before the body is read, and this app stores none.
                    assert_eq!(body["disposition"]["effects"], "none", "{template}");
                    assert!(
                        template.ends_with("/operations/optimize")
                            || template.contains("/queries/{query_name}"),
                        "{template}: {body}"
                    );
                    continue;
                }
                assert_eq!(
                    status,
                    StatusCode::BAD_REQUEST,
                    "{method} {template}: {body}"
                );
                assert!(
                    body["error"]
                        .as_str()
                        .unwrap_or_default()
                        .contains(&format!("unknown field `{BODY_PROBE}`")),
                    "{method} {template} ignores an unknown body field: {body}"
                );
                body_probes += 1;
            }
        }
    }
    // The enumeration found the surface; a document that lost its parameters or
    // bodies would otherwise pass vacuously.
    assert!(query_probes >= 25, "only {query_probes} operations probed");
    assert!(body_probes >= 6, "only {body_probes} body types probed");
}

/// A declared query parameter is still accepted: the refusal is for the
/// undeclared, not for queries in general.
#[tokio::test(flavor = "multi_thread")]
async fn a_declared_query_parameter_is_still_accepted() {
    let (_temp, app) = app_for_loaded_graph_with_auth("demo-token").await;
    let (status, _) = json_response(
        &app,
        request(&Method::GET, &g("/snapshot?branch=main"), None),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    // A declared name on a `HEAD` is not refused as unknown either (it may
    // fail for its own reasons, but not this one).
    let (_, body) = json_response(
        &app,
        request(&Method::GET, &g("/commits?branch=main&limit=1"), None),
    )
    .await;
    assert!(
        !body.to_string().contains("unknown query parameter"),
        "{body}"
    );
}

/// The cluster routes' bodies are closed too; they cannot be driven through the
/// single-graph app, so the types are checked directly.
#[test]
fn cluster_request_bodies_deny_unknown_fields() {
    for (name, source) in [
        ("PlanRequest", include_str!("../../src/deployment.rs")),
        ("DeploymentRequest", include_str!("../../src/deployment.rs")),
        (
            "StartOptimizeRequest",
            include_str!("../../src/recorded_operations.rs"),
        ),
    ] {
        let at = source.find(&format!("struct {name}")).expect(name);
        let attributes = &source[..at];
        let attributes = &attributes[attributes.rfind("\n\n").unwrap_or(0)..];
        assert!(attributes.contains("deny_unknown_fields"), "{name}");
    }
}

/// Every request body type refuses an unknown field when decoded, whatever its
/// route answers first (authorization, a stored query's name). This closes the
/// two routes the enumeration above cannot reach with this app's policy and data.
#[test]
fn request_body_types_refuse_an_unknown_field() {
    use omnigraph_server::api::{
        BranchCreateRequest, BranchMergeRequest, ChangeBaselineRequest, ChangeRequest,
        ExportRequest, IngestRequest, InvokeStoredQueryRequest, QueryRequest,
    };
    fn refuses<T: serde::de::DeserializeOwned>(name: &str) {
        let error = serde_json::from_value::<T>(json!({ BODY_PROBE: 1 }))
            .err()
            .unwrap_or_else(|| panic!("{name} ignores an unknown field"));
        assert!(
            error.to_string().contains("unknown field"),
            "{name}: {error}"
        );
    }
    refuses::<QueryRequest>("QueryRequest");
    refuses::<ChangeRequest>("ChangeRequest");
    refuses::<IngestRequest>("IngestRequest");
    refuses::<ExportRequest>("ExportRequest");
    refuses::<BranchCreateRequest>("BranchCreateRequest");
    refuses::<BranchMergeRequest>("BranchMergeRequest");
    refuses::<ChangeBaselineRequest>("ChangeBaselineRequest");
    refuses::<InvokeStoredQueryRequest>("InvokeStoredQueryRequest");
}

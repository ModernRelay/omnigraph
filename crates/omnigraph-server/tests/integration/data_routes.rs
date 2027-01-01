//! Data-plane routes: read/query/mutate/load/branches/snapshot/export.
//! Moved verbatim from tests/server.rs in the modularization.

use omnigraph_server::api::{HTTP_API_CONTRACT, HTTP_API_CONTRACT_HEADER};
use std::convert::Infallible;
use std::fmt::Write;
use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::body::{Body, Bytes, to_bytes};
use axum::http::{HeaderValue, Method, Request, StatusCode};
use futures::TryStreamExt;
use omnigraph::db::{Omnigraph, ReadTarget};
use omnigraph::loader::LoadMode;
use omnigraph::settings::SessionSettings;
use omnigraph::{
    BLOB_READ_RANGE_MAX_BYTES, ExternalBlobBase, ExternalBlobExecutionScope, ExternalBlobPolicy,
    Session,
};
use omnigraph_server::api::{
    BranchCreateRequest, BranchMergeRequest, ChangeRequest, ErrorCode, ErrorOutput, ExportRequest,
    IngestRequest, LoadReportOutput, QueryRequest,
};
use omnigraph_server::{AppState, ProcessDefaults, build_app};
use serde_json::{Value, json};
use serial_test::serial;
use tower::ServiceExt;

use crate::support::*;

const BLOB_HTTP_SCHEMA: &str = r#"
node Document {
    title: String @key
    content: Blob?
}

edge Attachment: Document -> Document {
    payload: Blob?
}
"#;

const BLOB_HTTP_DATA: &str = r#"{"type":"Document","data":{"title":"readme","content":"base64:SGVsbG8gV29ybGQ="}}
{"type":"Document","data":{"title":"empty","content":"base64:"}}
{"type":"Document","data":{"title":"null"}}
{"type":"Document","data":{"title":"peer"}}
{"edge":"Attachment","id":"attachment-1","from":"readme","to":"peer","data":{"payload":"base64:RWRnZQ=="}}"#;

async fn app_for_blob_http_data(data: &str) -> (tempfile::TempDir, axum::Router) {
    let temp = init_graph_with_schema_and_data(BLOB_HTTP_SCHEMA, data).await;
    let graph = graph_path(temp.path());
    let state = AppState::open(graph.to_string_lossy().to_string())
        .await
        .unwrap();
    (temp, build_app(state))
}

fn blob_uri(entity: &str, type_name: &str, id: &str, property: &str, target: &str) -> String {
    g(&format!(
        "/blob?entity={entity}&type={type_name}&id={id}&property={property}{target}"
    ))
}

fn repeated_zero_blob_input(length: usize) -> String {
    let full_triples = length / 3;
    let tail = match length % 3 {
        0 => "",
        1 => "AA==",
        2 => "AAA=",
        _ => unreachable!(),
    };
    format!("base64:{}{tail}", "AAAA".repeat(full_triples))
}

/// A Blob write: PUT with a raw octet-stream body, or DELETE without one.
fn blob_write_request(
    method: Method,
    uri: &str,
    body: impl Into<Body>,
    if_match: Option<&str>,
) -> Request<Body> {
    let mut builder = Request::builder()
        .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
        .uri(uri)
        .method(method.clone());
    if method == Method::PUT {
        builder = builder.header("content-type", "application/octet-stream");
    }
    if let Some(tag) = if_match {
        builder = builder.header("if-match", tag);
    }
    builder.body(body.into()).unwrap()
}

/// Status, `ETag` header and body of one response; the body is JSON for a
/// write and raw bytes for a read. A response chunk owns its request's
/// admission until it drops, so the body is copied out here and the request
/// releases its capacity when this returns.
async fn blob_exchange(
    app: &axum::Router,
    request: Request<Body>,
) -> (StatusCode, Option<String>, Vec<u8>) {
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let etag = response
        .headers()
        .get("etag")
        .map(|value| value.to_str().unwrap().to_string());
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, etag, body.to_vec())
}

async fn main_commit_count(app: &axum::Router) -> usize {
    let (status, commits) = json_response(
        app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/commits"))
            .method(Method::GET)
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{commits}");
    commits["commits"].as_array().unwrap().len()
}

async fn assert_receipt_commit_matches_get(app: &axum::Router, output: &Value) {
    let receipt = output
        .get("commit")
        .filter(|commit| !commit.is_null())
        .expect("successful effectful mutation must return a commit receipt");
    let commit_id = receipt["graph_commit_id"]
        .as_str()
        .expect("commit receipt must carry graph_commit_id")
        .to_string();
    let (status, shown) = json_response(
        app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g(&format!("/commits/{commit_id}")))
            .method(Method::GET)
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        &shown, receipt,
        "receipt must be the exact published commit"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn blob_get_head_ranges_and_conditionals_follow_http_contract() {
    let (_temp, app) = app_for_blob_http_data(BLOB_HTTP_DATA).await;
    let uri = blob_uri("node", "Document", "readme", "content", "");

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(&uri)
                .method(Method::GET)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[HTTP_API_CONTRACT_HEADER],
        HTTP_API_CONTRACT
    );
    assert_eq!(
        response.headers().get("content-type").unwrap(),
        "application/octet-stream"
    );
    assert_eq!(response.headers().get("content-length").unwrap(), "11");
    assert_eq!(response.headers().get("accept-ranges").unwrap(), "bytes");
    let etag = response
        .headers()
        .get("etag")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(etag.starts_with('"') && etag.ends_with('"'));
    let snapshot_id = response
        .headers()
        .get("omnigraph-snapshot-id")
        .expect("managed response carries its exact resolved snapshot")
        .to_str()
        .unwrap()
        .to_string();
    assert!(!snapshot_id.is_empty());
    assert_eq!(
        &to_bytes(response.into_body(), usize::MAX).await.unwrap()[..],
        b"Hello World"
    );

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(&uri)
                .method(Method::GET)
                .header("if-match", "\"stale\"")
                .header("if-none-match", format!("W/{etag}"))
                .header("range", "bytes=0-1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::PRECONDITION_FAILED);
    assert_eq!(response.headers().get("etag").unwrap(), etag.as_str());
    assert_eq!(
        response.headers().get("omnigraph-snapshot-id").unwrap(),
        snapshot_id.as_str()
    );
    let output: ErrorOutput =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(output.code, Some(ErrorCode::PreconditionFailed));

    for (range, expected_range, expected) in [
        ("bytes=1-4", "bytes 1-4/11", &b"ello"[..]),
        ("bytes=6-", "bytes 6-10/11", &b"World"[..]),
        ("bytes=-5", "bytes 6-10/11", &b"World"[..]),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                    .uri(&uri)
                    .method(Method::GET)
                    .header("range", range)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT, "{range}");
        assert_eq!(
            response.headers().get("content-range").unwrap(),
            expected_range
        );
        assert_eq!(response.headers().get("etag").unwrap(), etag.as_str());
        assert_eq!(
            response.headers().get("omnigraph-snapshot-id").unwrap(),
            snapshot_id.as_str()
        );
        assert_eq!(
            &to_bytes(response.into_body(), usize::MAX).await.unwrap()[..],
            expected,
            "{range}"
        );
    }

    // V1 deliberately ignores multipart ranges and returns the full
    // representation instead of silently inventing multipart framing.
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(&uri)
                .method(Method::GET)
                .header("range", "bytes=0-1,6-10")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(response.headers().get("content-range").is_none());
    assert_eq!(
        &to_bytes(response.into_body(), usize::MAX).await.unwrap()[..],
        b"Hello World"
    );

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(&uri)
                .method(Method::GET)
                .header("if-none-match", format!("\"other\", W/{etag}"))
                .header("range", "bytes=0-1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
    assert_eq!(response.headers().get("content-length").unwrap(), "11");
    assert_eq!(response.headers().get("etag").unwrap(), etag.as_str());
    assert_eq!(
        response.headers().get("omnigraph-snapshot-id").unwrap(),
        snapshot_id.as_str()
    );
    assert!(
        to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap()
            .is_empty()
    );

    let weak_etag = format!("W/{etag}");
    for (if_range, expected_status, expected) in [
        (etag.as_str(), StatusCode::PARTIAL_CONTENT, &b"Hello"[..]),
        (weak_etag.as_str(), StatusCode::OK, &b"Hello World"[..]),
        ("\"different\"", StatusCode::OK, &b"Hello World"[..]),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                    .uri(&uri)
                    .method(Method::GET)
                    .header("range", "bytes=0-4")
                    .header("if-range", if_range)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), expected_status, "If-Range: {if_range}");
        assert_eq!(
            &to_bytes(response.into_body(), usize::MAX).await.unwrap()[..],
            expected,
            "If-Range: {if_range}"
        );
    }

    // HEAD is an explicit metadata path: it ignores Range and If-Range, but
    // still honors If-None-Match. In particular, an unsatisfiable range cannot
    // turn HEAD into 416 and no response carries payload bytes.
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(&uri)
                .method(Method::HEAD)
                .header("range", "bytes=99-")
                .header("if-range", &etag)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers().get("content-length").unwrap(), "11");
    assert_eq!(response.headers().get("etag").unwrap(), etag.as_str());
    assert_eq!(
        response.headers().get("omnigraph-snapshot-id").unwrap(),
        snapshot_id.as_str()
    );
    assert!(response.headers().get("content-range").is_none());
    assert!(
        to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap()
            .is_empty()
    );

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(&uri)
                .method(Method::HEAD)
                .header("if-none-match", "*")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
    assert_eq!(response.headers().get("content-length").unwrap(), "11");
    assert_eq!(
        response.headers().get("omnigraph-snapshot-id").unwrap(),
        snapshot_id.as_str()
    );
    assert!(
        to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap()
            .is_empty()
    );

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(&uri)
                .method(Method::HEAD)
                .header("if-match", "W/\"stale\"")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::PRECONDITION_FAILED);
    assert_eq!(response.headers().get("etag").unwrap(), etag.as_str());
    assert_eq!(
        response.headers().get("omnigraph-snapshot-id").unwrap(),
        snapshot_id.as_str()
    );
    assert!(
        to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn blob_get_preserves_empty_null_edge_and_target_semantics() {
    let (temp, app) = app_for_blob_http_data(BLOB_HTTP_DATA).await;
    let graph = graph_path(temp.path());
    let db = Omnigraph::open(graph.to_str().unwrap()).await.unwrap();
    let snapshot_id = db.resolve_snapshot("main").await.unwrap().to_string();
    db.branch_create_from(ReadTarget::branch("main"), "feature")
        .await
        .unwrap();
    drop(db);

    let empty_uri = blob_uri("node", "Document", "empty", "content", "");
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(&empty_uri)
                .method(Method::GET)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers().get("content-length").unwrap(), "0");
    assert!(response.headers().get("etag").is_some());
    assert!(
        to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap()
            .is_empty()
    );

    // A byte range cannot select any representation bytes from a valid empty
    // Blob. This is 416, not the engine's valid half-open descriptor range
    // 0..0 (which HTTP's inclusive Range syntax cannot express).
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(&empty_uri)
                .method(Method::GET)
                .header("range", "bytes=0-0")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(
        response.headers().get("content-range").unwrap(),
        "bytes */0"
    );
    assert_eq!(response.headers().get("accept-ranges").unwrap(), "bytes");
    assert!(response.headers().get("etag").is_some());
    assert!(response.headers().get("omnigraph-snapshot-id").is_some());
    let error: ErrorOutput =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(
        error.code,
        Some(omnigraph_server::api::ErrorCode::RangeNotSatisfiable)
    );
    let range = error
        .blob_range
        .expect("HTTP 416 carries the normalized half-open range");
    assert_eq!((range.start, range.end, range.length), (0, 1, 0));

    for (id, expected) in [
        ("null", StatusCode::NOT_FOUND),
        ("missing", StatusCode::NOT_FOUND),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                    .uri(blob_uri("node", "Document", id, "content", ""))
                    .method(Method::GET)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), expected, "id={id}");
    }

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(blob_uri("node", "Document", "readme", "title", ""))
                .method(Method::GET)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(blob_uri(
                    "edge",
                    "Attachment",
                    "attachment-1",
                    "payload",
                    "",
                ))
                .method(Method::GET)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        &to_bytes(response.into_body(), usize::MAX).await.unwrap()[..],
        b"Edge"
    );

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(blob_uri(
                    "node",
                    "Document",
                    "readme",
                    "content",
                    &format!("&snapshot={snapshot_id}"),
                ))
                .method(Method::GET)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get("omnigraph-snapshot-id").unwrap(),
        snapshot_id.as_str()
    );

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(blob_uri(
                    "node",
                    "Document",
                    "readme",
                    "content",
                    "&branch=feature",
                ))
                .method(Method::GET)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(response.headers().get("omnigraph-snapshot-id").is_some());
    assert_eq!(
        &to_bytes(response.into_body(), usize::MAX).await.unwrap()[..],
        b"Hello World"
    );

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(blob_uri(
                    "node",
                    "Document",
                    "readme",
                    "content",
                    &format!("&branch=main&snapshot={snapshot_id}"),
                ))
                .method(Method::GET)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let malformed_selectors = [
        (
            "missing property",
            g("/blob?entity=node&type=Document&id=readme"),
        ),
        (
            "invalid entity kind",
            g("/blob?entity=dataset&type=Document&id=readme&property=content"),
        ),
        (
            "misspelled branch",
            blob_uri("node", "Document", "readme", "content", "&branchh=probe"),
        ),
    ];
    for method in [Method::GET, Method::HEAD] {
        for (case, uri) in &malformed_selectors {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                        .uri(uri)
                        .method(method.clone())
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                StatusCode::BAD_REQUEST,
                "{method} {case}"
            );
            assert_eq!(
                response.headers().get("content-type").unwrap(),
                "application/json",
                "{method} {case}"
            );
            let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            if method == Method::HEAD {
                assert!(body.is_empty(), "HEAD {case}");
                continue;
            }
            let output: ErrorOutput = serde_json::from_slice(&body).unwrap();
            assert_eq!(
                output.code,
                Some(omnigraph_server::api::ErrorCode::BadRequest),
                "{case}"
            );
            assert!(output.error.starts_with("invalid query string:"), "{case}");
        }
    }
}

/// PUT and DELETE `/blob` replace or clear one cell of a node or an edge by
/// exact id and return the exact receipt of their own commit. A failed
/// `If-Match` is a 412 naming the cell's validator in `ETag` and
/// `blob_precondition_failure`, never the graph-commit
/// `precondition_failure`, and publishes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn blob_put_and_delete_return_exact_receipts_and_blob_preconditions() {
    let (_temp, app) = app_for_blob_http_data(BLOB_HTTP_DATA).await;
    let precondition_failure = |body: &[u8]| {
        let output: Value = serde_json::from_slice(body).unwrap();
        assert_eq!(output["code"], "precondition_failed", "{output}");
        assert!(output.get("precondition_failure").is_none(), "{output}");
        output["blob_precondition_failure"].clone()
    };
    for (entity, type_name, id, property, original) in [
        ("node", "Document", "readme", "content", &b"Hello World"[..]),
        (
            "edge",
            "Attachment",
            "attachment-1",
            "payload",
            &b"Edge"[..],
        ),
    ] {
        let uri = blob_uri(entity, type_name, id, property, "");
        let get = || blob_write_request(Method::GET, &uri, Body::empty(), None);
        let (status, original_etag, bytes) = blob_exchange(&app, get()).await;
        assert_eq!((status, &bytes[..]), (StatusCode::OK, original));
        let original_etag = original_etag.unwrap();
        let commits = main_commit_count(&app).await;

        let (status, etag, body) = blob_exchange(
            &app,
            blob_write_request(Method::PUT, &uri, "never", Some("\"stale\"")),
        )
        .await;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{entity}");
        assert_eq!(etag.as_deref(), Some(original_etag.as_str()));
        assert_eq!(
            precondition_failure(&body),
            json!({"current_etag": original_etag})
        );
        assert_eq!(
            main_commit_count(&app).await,
            commits,
            "a 412 publishes nothing"
        );

        let (status, etag, body) = blob_exchange(
            &app,
            blob_write_request(Method::PUT, &uri, "Replaced", Some(&original_etag)),
        )
        .await;
        let receipt: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(status, StatusCode::OK, "{receipt}");
        let replaced_etag = etag.expect("a put returns the stored value's ETag");
        assert_ne!(replaced_etag, original_etag);
        assert_eq!(
            receipt["selector"],
            json!({"entity": entity, "type": type_name, "id": id, "property": property})
        );
        assert_eq!(receipt["branch"], "main");
        assert_eq!(receipt["kind"], "managed");
        assert_eq!(receipt["size"], 8);
        assert_eq!(receipt["etag"], replaced_etag);
        assert!(receipt["actor_id"].is_null());
        assert_receipt_commit_matches_get(&app, &receipt).await;
        let at_commit = blob_uri(
            entity,
            type_name,
            id,
            property,
            &format!(
                "&snapshot={}",
                receipt["commit"]["graph_commit_id"].as_str().unwrap()
            ),
        );
        for read in [
            get(),
            blob_write_request(Method::GET, &at_commit, Body::empty(), None),
        ] {
            let (status, etag, bytes) = blob_exchange(&app, read).await;
            assert_eq!((status, &bytes[..]), (StatusCode::OK, &b"Replaced"[..]));
            assert_eq!(
                etag.as_deref(),
                Some(replaced_etag.as_str()),
                "the receipt's ETag is the one a read at its commit reports"
            );
        }

        let (status, etag, body) = blob_exchange(
            &app,
            blob_write_request(Method::DELETE, &uri, Body::empty(), Some(&replaced_etag)),
        )
        .await;
        let receipt: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(status, StatusCode::OK, "{receipt}");
        assert_eq!(etag, None);
        assert_eq!(receipt["kind"], "null");
        assert!(receipt.get("size").is_none() && receipt.get("etag").is_none());
        assert_receipt_commit_matches_get(&app, &receipt).await;
        assert_eq!(blob_exchange(&app, get()).await.0, StatusCode::NOT_FOUND);
        let commits = main_commit_count(&app).await;

        let (status, _, body) = blob_exchange(
            &app,
            blob_write_request(Method::DELETE, &uri, Body::empty(), None),
        )
        .await;
        let receipt: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(status, StatusCode::OK, "{receipt}");
        assert!(
            receipt["commit"].is_null(),
            "clearing a null cell publishes nothing: {receipt}"
        );
        for (method, body) in [(Method::DELETE, ""), (Method::PUT, "any")] {
            let (status, etag, body) = blob_exchange(
                &app,
                blob_write_request(method.clone(), &uri, body, Some("*")),
            )
            .await;
            assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{method} *");
            assert_eq!(etag, None, "a null cell has no validator");
            assert_eq!(precondition_failure(&body), json!({}));
        }
        assert_eq!(main_commit_count(&app).await, commits);

        let (status, _, body) = blob_exchange(
            &app,
            blob_write_request(Method::PUT, &uri, original.to_vec(), None),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
        assert_eq!(&blob_exchange(&app, get()).await.2[..], original);
    }

    let commits = main_commit_count(&app).await;
    for (uri, if_match, expected) in [
        (
            blob_uri("node", "Document", "missing", "content", ""),
            None,
            StatusCode::NOT_FOUND,
        ),
        (
            blob_uri("node", "Document", "readme", "content", "&branch=absent"),
            None,
            StatusCode::NOT_FOUND,
        ),
        (
            blob_uri("node", "Document", "readme", "title", ""),
            None,
            StatusCode::BAD_REQUEST,
        ),
        (
            blob_uri("node", "Document", "readme", "content", "&snapshot=any"),
            None,
            StatusCode::BAD_REQUEST,
        ),
        (
            blob_uri("node", "Document", "readme", "content", ""),
            Some("unquoted"),
            StatusCode::BAD_REQUEST,
        ),
    ] {
        for method in [Method::PUT, Method::DELETE] {
            let (status, _, body) = blob_exchange(
                &app,
                blob_write_request(method.clone(), &uri, "x", if_match),
            )
            .await;
            assert_eq!(
                status,
                expected,
                "{method} {uri}: {}",
                String::from_utf8_lossy(&body)
            );
        }
    }
    assert_eq!(
        main_commit_count(&app).await,
        commits,
        "refusals publish nothing"
    );
}

/// Owners release after the response; wait for them before reading the
/// capacity they held.
async fn assert_admission_open(
    operations: &omnigraph_server::operations::OperationRuntime,
    workload: &omnigraph_server::workload::WorkloadController,
    step: &str,
) {
    let settled =
        tokio::time::timeout(Duration::from_secs(10), operations.wait_logical_owners()).await;
    assert!(
        settled.is_ok_and(|clean| clean),
        "{step}: {:?} {:?}",
        operations.snapshot(),
        workload.snapshot()
    );
    assert_eq!(operations.snapshot().active_writes, 0, "{step}");
    assert_eq!(
        workload.snapshot(),
        omnigraph_server::workload::WorkloadSnapshot::default(),
        "{step}"
    );
}

/// The raw PUT body: a wrong media type and a declared length over 32 MiB are
/// refused before any body byte is polled, exactly 32 MiB is stored and one
/// more byte is refused, and an expired body deadline is a 408. Every
/// refusal leaves admission open.
#[tokio::test(flavor = "multi_thread")]
async fn blob_put_raw_body_bounds_media_type_length_and_deadline() {
    const LIMIT: usize = 32 * 1024 * 1024;
    let temp = init_graph_with_schema_and_data(BLOB_HTTP_SCHEMA, BLOB_HTTP_DATA).await;
    let graph = graph_path(temp.path());
    let workload = omnigraph_server::workload::WorkloadController::with_limits(
        omnigraph_server::workload::WorkloadLimits {
            ingress_bytes_max: LIMIT as u64,
            body_timeout: Duration::from_secs(2),
            ..Default::default()
        },
    );
    let state = AppState::new_with_workload(
        graph.to_string_lossy().to_string(),
        Omnigraph::open(graph.to_str().unwrap()).await.unwrap(),
        Vec::new(),
        workload.clone(),
    );
    let operations = state.operation_runtime().clone();
    let app = build_app(state);
    let uri = blob_uri("node", "Document", "readme", "content", "");
    let watched_body = || {
        let polled = Arc::new(AtomicBool::new(false));
        let observed = Arc::clone(&polled);
        let body = Body::from_stream(futures::stream::once(async move {
            observed.store(true, Ordering::SeqCst);
            Ok::<Bytes, Infallible>(Bytes::from_static(b"x"))
        }));
        (polled, body)
    };

    let (polled, body) = watched_body();
    let mut request = blob_write_request(Method::PUT, &uri, body, None);
    request
        .headers_mut()
        .insert("content-type", HeaderValue::from_static("application/json"));
    let (status, _, _) = blob_exchange(&app, request).await;
    assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    assert!(!polled.load(Ordering::SeqCst), "415 precedes the body");
    assert_admission_open(&operations, &workload, "415").await;

    // Another request leaves one byte of ingress capacity. Admit an exact
    // fit. A larger or unframed body must wait for a retry. No refusal
    // gets to poll the body or publish a change.
    let held = workload.try_ingress(LIMIT as u64 - 1).unwrap();
    let start = main_commit_count(&app).await;
    let oversized = (LIMIT + 1).to_string();
    for (declared, expected) in [
        (Some("1"), StatusCode::OK),
        (Some("2"), StatusCode::TOO_MANY_REQUESTS),
        (None, StatusCode::TOO_MANY_REQUESTS),
        (Some("invalid"), StatusCode::BAD_REQUEST),
        (Some(oversized.as_str()), StatusCode::PAYLOAD_TOO_LARGE),
    ] {
        let (polled, body) = watched_body();
        let mut request = blob_write_request(Method::PUT, &uri, body, None);
        if let Some(length) = declared {
            request
                .headers_mut()
                .insert("content-length", HeaderValue::from_str(length).unwrap());
        }
        let (status, _, bytes) = blob_exchange(&app, request).await;
        assert_eq!(
            status,
            expected,
            "length {declared:?}: {}",
            String::from_utf8_lossy(&bytes)
        );
        assert_eq!(polled.load(Ordering::SeqCst), expected.is_success());
    }
    drop(held);
    assert_admission_open(&operations, &workload, "one byte left").await;
    assert_eq!(main_commit_count(&app).await, start + 1);

    let (polled, body) = watched_body();
    let mut request = blob_write_request(Method::PUT, &uri, body, None);
    request.headers_mut().insert(
        "content-length",
        HeaderValue::from_str(&(LIMIT + 1).to_string()).unwrap(),
    );
    let (status, _, body) = blob_exchange(&app, request).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert!(
        !polled.load(Ordering::SeqCst),
        "a declared 413 precedes the body"
    );
    let refused: ErrorOutput = serde_json::from_slice(&body).unwrap();
    let limit = refused.resource_limit.unwrap();
    assert_eq!(
        (limit.resource.as_str(), limit.limit, limit.actual),
        ("Blob write payload bytes", LIMIT as u64, LIMIT as u64 + 1)
    );
    assert_admission_open(&operations, &workload, "declared 413").await;

    let mut request = blob_write_request(Method::PUT, &uri, vec![7_u8; LIMIT], None);
    request.headers_mut().insert(
        "content-length",
        HeaderValue::from_str(&LIMIT.to_string()).unwrap(),
    );
    let (status, _, body) = blob_exchange(&app, request).await;
    let receipt: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(status, StatusCode::OK, "{receipt}");
    assert_eq!(receipt["size"], LIMIT as u64, "exactly 32 MiB is stored");

    // No declared length: the collector refuses the byte past the limit.
    let chunks = futures::stream::iter([
        Ok::<Bytes, Infallible>(Bytes::from(vec![7_u8; LIMIT])),
        Ok(Bytes::from_static(b"!")),
    ]);
    let (status, _, body) = blob_exchange(
        &app,
        blob_write_request(Method::PUT, &uri, Body::from_stream(chunks), None),
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    let refused: ErrorOutput = serde_json::from_slice(&body).unwrap();
    assert_eq!(refused.resource_limit.unwrap().actual, LIMIT as u64 + 1);
    assert_admission_open(&operations, &workload, "collected 413").await;

    let stalled = futures::StreamExt::chain(
        futures::stream::once(async { Ok::<Bytes, Infallible>(Bytes::from_static(b"x")) }),
        futures::stream::pending(),
    );
    let (status, _, _) = tokio::time::timeout(
        Duration::from_secs(10),
        blob_exchange(
            &app,
            blob_write_request(Method::PUT, &uri, Body::from_stream(stalled), None),
        ),
    )
    .await
    .expect("the body deadline bounds an incomplete upload");
    assert_eq!(status, StatusCode::REQUEST_TIMEOUT);
    assert_admission_open(&operations, &workload, "408").await;

    let (status, _, body) =
        blob_exchange(&app, blob_write_request(Method::PUT, &uri, "after", None)).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_admission_open(&operations, &workload, "after").await;

    // A put takes no settings, so the server's process `write_max_bytes` is its
    // limit before the body arrives: a declared body past it is refused
    // unread, and a streamed one at the byte past it.
    let (settings, sources) = omnigraph::settings::from_env_with(|variable| {
        (variable == "OMNIGRAPH_WRITE_MAX_BYTES").then(|| "4093".to_string())
    })
    .unwrap();
    let lowered = build_app(
        AppState::open(graph.to_string_lossy().to_string())
            .await
            .unwrap()
            .with_process_defaults(ProcessDefaults { settings, sources }),
    );
    let refused_at = |body: &[u8]| {
        let refused = serde_json::from_slice::<ErrorOutput>(body)
            .unwrap()
            .resource_limit
            .unwrap();
        (refused.resource, refused.limit, refused.actual)
    };
    let (polled, body) = watched_body();
    let mut request = blob_write_request(Method::PUT, &uri, body, None);
    request
        .headers_mut()
        .insert("content-length", HeaderValue::from_static("4094"));
    let (status, _, body) = blob_exchange(&lowered, request).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert!(
        !polled.load(Ordering::SeqCst),
        "a declared body past the process limit is refused unread"
    );
    assert_eq!(
        refused_at(&body),
        ("Blob write payload bytes".to_string(), 4093, 4094)
    );
    let chunks = futures::stream::iter([
        Ok::<Bytes, Infallible>(Bytes::from(vec![7_u8; 4093])),
        Ok(Bytes::from_static(b"!")),
    ]);
    let (status, _, body) = blob_exchange(
        &lowered,
        blob_write_request(Method::PUT, &uri, Body::from_stream(chunks), None),
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        refused_at(&body),
        ("Blob write payload bytes".to_string(), 4093, 4094)
    );
    let (status, _, body) = blob_exchange(
        &lowered,
        blob_write_request(Method::PUT, &uri, vec![7_u8; 4093], None),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
}

/// The raw PUT body streams into the engine. Chunked bodies with an exact
/// or absent length are stored byte for byte, and an empty body stores an
/// empty value. A false `Content-Length`, a transport abort and an expired
/// deadline refuse, and an unknown-length body is pulled only up to its
/// first byte past the limit. Every refusal publishes nothing, leaves the
/// stored value unchanged and leaves admission open.
#[tokio::test(flavor = "multi_thread")]
async fn blob_put_streams_chunks_and_publishes_nothing_on_a_failed_body() {
    let temp = init_graph_with_schema_and_data(BLOB_HTTP_SCHEMA, BLOB_HTTP_DATA).await;
    let graph = graph_path(temp.path());
    let workload = omnigraph_server::workload::WorkloadController::with_limits(
        omnigraph_server::workload::WorkloadLimits {
            body_timeout: Duration::from_secs(2),
            ..Default::default()
        },
    );
    let (settings, sources) = omnigraph::settings::from_env_with(|variable| {
        (variable == "OMNIGRAPH_WRITE_MAX_BYTES").then(|| "4093".to_string())
    })
    .unwrap();
    let state = AppState::new_with_workload(
        graph.to_string_lossy().to_string(),
        Omnigraph::open(graph.to_str().unwrap()).await.unwrap(),
        Vec::new(),
        workload.clone(),
    )
    .with_process_defaults(ProcessDefaults { settings, sources });
    let operations = state.operation_runtime().clone();
    let app = build_app(state);
    let uri = blob_uri("node", "Document", "readme", "content", "");
    let put = |body: Body, length: Option<&str>| {
        let mut request = blob_write_request(Method::PUT, &uri, body, None);
        if let Some(length) = length {
            request
                .headers_mut()
                .insert("content-length", HeaderValue::from_str(length).unwrap());
        }
        request
    };
    let chunked = |parts: &[&'static [u8]]| {
        Body::from_stream(futures::stream::iter(
            parts
                .iter()
                .map(|part| Ok::<Bytes, Infallible>(Bytes::from_static(part)))
                .collect::<Vec<_>>(),
        ))
    };
    let stored = |app: axum::Router| {
        let uri = uri.clone();
        async move {
            let (status, _, bytes) = blob_exchange(
                &app,
                blob_write_request(Method::GET, &uri, Body::empty(), None),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            bytes
        }
    };

    // Successes: exact and unknown length over several chunks, then empty.
    let parts: &[&'static [u8]] = &[b"ab", b"cd", b"", b"ef", b"g"];
    for (length, expected) in [(Some("7"), &b"abcdefg"[..]), (None, &b"abcdefg"[..])] {
        let commits = main_commit_count(&app).await;
        let (status, _, body) = blob_exchange(&app, put(chunked(parts), length)).await;
        let receipt: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(status, StatusCode::OK, "{receipt}");
        assert_eq!(receipt["size"], 7);
        assert_eq!(stored(app.clone()).await, expected);
        assert_eq!(
            main_commit_count(&app).await,
            commits + 1,
            "one publication"
        );
        assert_admission_open(&operations, &workload, "chunked").await;
    }
    for (body, length) in [(Body::empty(), Some("0")), (chunked(&[]), None)] {
        let (status, _, body) = blob_exchange(&app, put(body, length)).await;
        let receipt: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(status, StatusCode::OK, "{receipt}");
        assert_eq!(
            receipt["size"], 0,
            "an empty body is an empty value, not null"
        );
        assert!(stored(app.clone()).await.is_empty());
        assert_admission_open(&operations, &workload, "empty").await;
    }
    let (status, _, _) = blob_exchange(&app, put(chunked(&[b"kept"]), Some("4"))).await;
    assert_eq!(status, StatusCode::OK);

    // Refusals. Each names its status and code; none publishes.
    let commits = main_commit_count(&app).await;
    let aborted = Body::from_stream(futures::stream::iter([
        Ok(Bytes::from_static(b"partial")),
        Err(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "client went away",
        )),
    ]));
    let cases: Vec<(&str, Body, Option<&str>, StatusCode, &str)> = vec![
        (
            "short",
            chunked(&[b"abc"]),
            Some("10"),
            StatusCode::BAD_REQUEST,
            "bad_request",
        ),
        (
            "long",
            chunked(&[b"ab", b"c"]),
            Some("2"),
            StatusCode::BAD_REQUEST,
            "bad_request",
        ),
        (
            "abort",
            aborted,
            None,
            StatusCode::BAD_REQUEST,
            "bad_request",
        ),
        (
            "stalled",
            Body::from_stream(futures::StreamExt::chain(
                futures::stream::once(async { Ok::<Bytes, Infallible>(Bytes::from_static(b"x")) }),
                futures::stream::pending(),
            )),
            Some("4"),
            StatusCode::REQUEST_TIMEOUT,
            "request_timeout",
        ),
    ];
    for (step, body, length, expected, code) in cases {
        let (status, _, body) = tokio::time::timeout(
            Duration::from_secs(10),
            blob_exchange(&app, put(body, length)),
        )
        .await
        .expect("every failed body settles within its deadline");
        assert_eq!(
            status,
            expected,
            "{step}: {}",
            String::from_utf8_lossy(&body)
        );
        let refused: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(refused["code"], code, "{step}: {refused}");
        let action = if expected == StatusCode::REQUEST_TIMEOUT {
            "retry"
        } else {
            "fix"
        };
        assert_eq!(
            refused["disposition"],
            json!({"effects": "none", "action": action}),
            "{step} failed before the input was complete"
        );
        assert_eq!(
            main_commit_count(&app).await,
            commits,
            "{step} publishes nothing"
        );
        assert_eq!(stored(app.clone()).await, b"kept", "{step}");
        assert_admission_open(&operations, &workload, step).await;
    }

    // An unknown-length body past the limit is read only to its first
    // excess byte: the engine pulls the fifth 1000-byte chunk, refuses it,
    // and drops the transport without pulling another.
    let pulled = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = Arc::clone(&pulled);
    let endless = futures::stream::repeat_with(move || {
        observed.fetch_add(1, Ordering::SeqCst);
        Ok::<Bytes, Infallible>(Bytes::from(vec![7_u8; 1000]))
    });
    let (status, _, body) = blob_exchange(&app, put(Body::from_stream(endless), None)).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    let refused = serde_json::from_slice::<ErrorOutput>(&body)
        .unwrap()
        .resource_limit
        .unwrap();
    assert_eq!(
        (refused.resource.as_str(), refused.limit, refused.actual),
        ("Blob write payload bytes", 4093, 5000)
    );
    assert_eq!(
        pulled.load(Ordering::SeqCst),
        5,
        "no chunk past the refusal is read"
    );
    assert_eq!(
        main_commit_count(&app).await,
        commits,
        "413 publishes nothing"
    );
    assert_eq!(stored(app.clone()).await, b"kept");
    assert_admission_open(&operations, &workload, "streamed 413").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn blob_external_get_and_head_redirect_without_target_io() {
    let temp = tempfile::tempdir().unwrap();
    let graph = graph_path(temp.path());
    fs::create_dir_all(&graph).unwrap();
    let external_dir = tempfile::tempdir().unwrap();
    let external_path = external_dir.path().join("external.bin");
    fs::write(&external_path, b"must not be read by the Blob route").unwrap();
    let external_uri = format!("file://{}", external_path.display());
    let canonical_external_uri = format!(
        "file://{}",
        fs::canonicalize(&external_path).unwrap().display()
    );
    let external_base = format!("file://{}/", external_dir.path().display());
    let policy = ExternalBlobPolicy::allow(vec![
        ExternalBlobBase::new(external_base, ExternalBlobExecutionScope::EmbeddedOnly).unwrap(),
    ])
    .unwrap();
    let db = Arc::new(
        Omnigraph::init(graph.to_str().unwrap(), BLOB_HTTP_SCHEMA)
            .await
            .unwrap()
            .with_external_blob_policy(policy)
            .unwrap(),
    );
    Session::from_defaults(Arc::clone(&db), SessionSettings::default())
        .load_jsonl(
            &serde_json::json!({
                "type": "Document",
                "data": {"title": "external", "content": external_uri},
            })
            .to_string(),
            LoadMode::Overwrite,
        )
        .await
        .unwrap();
    fs::remove_file(&external_path).unwrap();
    let db = Arc::try_unwrap(db)
        .unwrap_or_else(|_| panic!("the loading session is the only other holder and is gone"));

    let app = build_app(AppState::new(graph.to_string_lossy().to_string(), db));
    let uri = blob_uri("node", "Document", "external", "content", "");
    for method in [Method::GET, Method::HEAD] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                    .uri(&uri)
                    .method(method.clone())
                    .header("range", "bytes=1-2")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FOUND, "{method}");
        assert_eq!(
            response.headers().get("location").unwrap(),
            canonical_external_uri.as_str()
        );
        assert_eq!(response.headers().get("cache-control").unwrap(), "no-store");
        assert!(response.headers().get("omnigraph-snapshot-id").is_some());
        assert!(response.headers().get("etag").is_none());
        if let Some(content_length) = response.headers().get("content-length") {
            assert_eq!(
                content_length, "0",
                "a redirect may frame its empty response body but never assert the external object's length"
            );
        }
        assert!(
            to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap()
                .is_empty()
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn blob_get_streams_large_managed_values_in_bounded_chunks() {
    let payload_len = usize::try_from(BLOB_READ_RANGE_MAX_BYTES + 1).unwrap();
    let data = serde_json::json!({
        "type": "Document",
        "data": {
            "title": "large",
            "content": repeated_zero_blob_input(payload_len),
        },
    })
    .to_string();
    let (_temp, app) = app_for_blob_http_data(&data).await;
    let uri = blob_uri("node", "Document", "large", "content", "");
    let head = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(&uri)
                .method(Method::HEAD)
                .header("range", "bytes=0-0")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(
        head.headers().get("content-length").unwrap(),
        payload_len.to_string().as_str()
    );
    assert!(
        to_bytes(head.into_body(), usize::MAX)
            .await
            .unwrap()
            .is_empty()
    );

    let response = app
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(uri)
                .method(Method::GET)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get("content-length").unwrap(),
        payload_len.to_string().as_str()
    );

    let mut body = response.into_body().into_data_stream();
    let mut chunks = 0_u64;
    let mut bytes = 0_usize;
    while let Some(chunk) = body.try_next().await.unwrap() {
        chunks += 1;
        bytes += chunk.len();
        assert!(
            chunk.len() <= usize::try_from(BLOB_READ_RANGE_MAX_BYTES).unwrap(),
            "one HTTP payload chunk exceeded the engine's 4 MiB read bound"
        );
        assert!(chunk.iter().all(|byte| *byte == 0));
    }
    assert_eq!(bytes, payload_len);
    assert!(
        chunks >= 2,
        "the fixture must cross at least one chunk boundary"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn export_route_returns_jsonl_for_branch_snapshot() {
    let token = "demo-token";
    let temp = init_loaded_graph().await;
    let graph = graph_path(temp.path());
    let db = session(Omnigraph::open(graph.to_str().unwrap()).await.unwrap());
    db.branch_create_from(ReadTarget::branch("main"), "feature")
        .await
        .unwrap();
    db.load(
        "feature",
        r#"{"type":"Person","data":{"name":"Eve","age":29}}"#,
        LoadMode::Append,
    )
    .await
    .unwrap();
    let expected = db
        .export_jsonl("feature", &["Person".to_string()])
        .await
        .unwrap();
    drop(db);

    // Tokens without a policy are denied by default. Install a
    // permit-all policy alongside the bearer token so /export
    // (action=Export) passes Cedar evaluation. The test is exercising
    // export semantics, not policy — the policy is just enough to clear
    // the State 3 path.
    let policy_path = temp.path().join("policy.yaml");
    fs::write(&policy_path, permit_all_policy_yaml(&["default"])).unwrap();
    let state = AppState::open_with_bearer_tokens_and_policy(
        graph.to_string_lossy().to_string(),
        vec![("default".to_string(), token.to_string())],
        Some(&policy_path),
    )
    .await
    .unwrap();
    let app = build_app(state);

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/export"))
                .method(Method::POST)
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {}", token))
                .body(Body::from(
                    serde_json::to_vec(&ExportRequest {
                        branch: Some("feature".to_string()),
                        type_names: vec!["Person".to_string()],
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get("content-type").unwrap(),
        "application/x-ndjson; charset=utf-8"
    );
    let body = consume_export(response.into_body()).await;
    let text = String::from_utf8(body.to_vec()).unwrap();
    assert_eq!(text, expected);
}

// A network transport releases server-owned chunks as it copies them to the
// client. BodyExt::collect retains every allocation and intentionally hits the
// served-export outstanding-frame limit, so streaming assertions copy per frame.
async fn consume_export(body: Body) -> Vec<u8> {
    let mut stream = body.into_data_stream();
    let mut copied = Vec::new();
    while let Some(chunk) = stream.try_next().await.unwrap() {
        assert!(chunk.len() <= omnigraph::db::EXPORT_CHUNK_MAX_BYTES);
        copied.extend_from_slice(&chunk);
    }
    copied
}

fn export_request(type_names: Vec<String>) -> Request<Body> {
    Request::builder()
        .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
        .uri(g("/export"))
        .method(Method::POST)
        .header("content-type", "application/json")
        .body(Body::from(
            serde_json::to_vec(&ExportRequest {
                branch: Some("main".to_string()),
                type_names,
            })
            .unwrap(),
        ))
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn export_invalid_filter_refuses_before_success_headers() {
    let (_temp, app) = app_for_loaded_graph().await;
    let response = app
        .oneshot(export_request(vec!["Missing".to_string()]))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        response.headers().get("content-type").unwrap(),
        "application/json"
    );
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let error: ErrorOutput = serde_json::from_slice(&body).unwrap();
    assert!(error.error.contains("unknown export type 'Missing'"));
}

#[tokio::test(flavor = "multi_thread")]
async fn export_json_rejections_preserve_typed_statuses_before_streaming() {
    let (_temp, app) = app_for_loaded_graph().await;
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/export"))
                .method(Method::POST)
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"branch":"main","type_names":[],"table_keys":["node:Person"]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();

    // The JSON extractor rejects the retired field before the handler can
    // capture a cut or emit streaming success headers, and the route projects
    // that rejection into its documented error contract.
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_ne!(
        response.headers().get("content-type").unwrap(),
        "application/x-ndjson; charset=utf-8"
    );
    assert_eq!(
        response.headers().get("content-type").unwrap(),
        "application/json"
    );
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let error: ErrorOutput = serde_json::from_slice(&body).unwrap();
    assert!(error.error.contains("unknown field `table_keys`"));

    let wrong_content_type = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/export"))
                .method(Method::POST)
                .header("content-type", "text/plain")
                .body(Body::from(r#"{"branch":"main","type_names":[]}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        wrong_content_type.status(),
        StatusCode::UNSUPPORTED_MEDIA_TYPE
    );
    assert_eq!(
        wrong_content_type.headers().get("content-type").unwrap(),
        "application/json"
    );
    let body = to_bytes(wrong_content_type.into_body(), usize::MAX)
        .await
        .unwrap();
    let error: ErrorOutput = serde_json::from_slice(&body).unwrap();
    assert!(error.error.contains("Content-Type"));

    // The router's ordinary JSON-body ceiling is 1 MiB. Whitespace remains a
    // valid JSON prefix, so this proves the byte cap wins before syntax parsing.
    let oversized = app
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/export"))
                .method(Method::POST)
                .header("content-type", "application/json")
                .body(Body::from(vec![b' '; 2 * 1024 * 1024]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(oversized.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        oversized.headers().get("content-type").unwrap(),
        "application/json"
    );
    let body = to_bytes(oversized.into_body(), usize::MAX).await.unwrap();
    let error: ErrorOutput = serde_json::from_slice(&body).unwrap();
    assert!(error.error.contains("length limit"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_export_refuses_a_second_cut_and_disconnect_releases_it() {
    for door in ["/export", "/changes/baseline"] {
        let temp = init_loaded_graph().await;
        let state = AppState::open(graph_path(temp.path()).to_string_lossy().to_string())
            .await
            .unwrap();
        let operations = state.operation_runtime().clone();
        let view = state.routing().registry.list().pop().unwrap();
        let app = build_app(state.clone());
        // Enough encoded data for more than three transport frames even when
        // small rows are coalesced into 64 KiB chunks.
        let data = (0..128)
            .map(|row| {
                json!({
                    "type": "Person",
                    "data": {"name": format!("export-{row:03}-{}", "x".repeat(1024)), "age": 12}
                })
                .to_string()
            })
            .collect::<Vec<_>>()
            .join("\n");
        load_commit(&app, &data).await;
        let request = || match door {
            "/export" => export_request(Vec::new()),
            _ => json_post(door, &json!({"branch": "main"})),
        };

        // Keep the first response body completely unpolled. Its bounded channel
        // may fill, but the queued terminal frame or in-flight producer must keep
        // ownership of the sole immutable root cut.
        let first = app.clone().oneshot(request()).await.unwrap();
        assert_eq!(first.status(), StatusCode::OK);

        let second = app.clone().oneshot(request()).await.unwrap();
        assert_eq!(second.status(), StatusCode::PAYLOAD_TOO_LARGE);
        let second_body = to_bytes(second.into_body(), usize::MAX).await.unwrap();
        let error: ErrorOutput = serde_json::from_slice(&second_body).unwrap();
        let limit = error.resource_limit.expect("typed root-cut ceiling");
        assert_eq!(limit.resource, "stream_export_slots");
        assert_eq!((limit.limit, limit.actual), (1, 2));
        drop(second_body);

        // Dropping the body is the HTTP disconnect analogue. The producer's
        // cancellation path must release the cut and the body's byte reservation
        // without waiting for another output write.
        drop(first);
        let response = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let response = app.clone().oneshot(request()).await.unwrap();
                if response.status() == StatusCode::OK {
                    break response;
                }
                assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
                drop(response);
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("disconnect must promptly release served-export ownership");
        let body = consume_export(response.into_body()).await;
        assert!(!body.is_empty());
        assert!(
            tokio::time::timeout(Duration::from_secs(5), operations.wait_logical_owners())
                .await
                .unwrap()
        );

        // Retaining three yielded allocations exhausts this response's lane.
        // Slow transports must backpressure beyond admission's 250 ms timeout,
        // then deliver every row and the baseline cursor once credits return.
        let response = app.clone().oneshot(request()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mut stream = response.into_body().into_data_stream();
        let mut retained = Vec::new();
        for _ in 0..3 {
            let chunk = stream.try_next().await.unwrap().expect("snapshot record");
            assert!(
                !std::str::from_utf8(&chunk)
                    .unwrap()
                    .contains("\"baseline\":")
            );
            retained.push(chunk);
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(300), stream.try_next())
                .await
                .is_err(),
            "{door}: admitted transport backpressure must remain pending"
        );
        let mut completed = retained
            .iter()
            .flat_map(|chunk| chunk.iter().copied())
            .collect::<Vec<_>>();
        drop(retained);
        while let Some(chunk) = stream.try_next().await.unwrap() {
            completed.extend_from_slice(&chunk);
        }
        drop(stream);
        assert_eq!(
            completed, body,
            "{door}: backpressure changed the complete stream"
        );
        if door == "/changes/baseline" {
            let terminal: Value = serde_json::from_slice(
                completed
                    .rsplit(|byte| *byte == b'\n')
                    .find(|line| !line.is_empty())
                    .unwrap(),
            )
            .unwrap();
            assert!(terminal["baseline"]["resume_cursor"].as_str().is_some());
        }
        assert!(
            tokio::time::timeout(Duration::from_secs(5), operations.wait_logical_owners())
                .await
                .unwrap()
        );

        // A graph transition must retain the same body/producer/transport-byte
        // owners without closing the process or replacing the engine.
        let response = app.clone().oneshot(request()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mut stream = response.into_body().into_data_stream();
        let first_chunk = stream.try_next().await.unwrap().expect("snapshot record");
        let transition = state
            .prepare_same_view(
                &view.key,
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
                "{door}: unread body owns the graph"
            );
            drop(stream);
            assert!(
                futures::poll!(&mut wait).is_pending(),
                "{door}: yielded bytes own the graph"
            );
            drop(first_chunk);
            tokio::time::timeout(Duration::from_secs(5), wait)
                .await
                .unwrap()
                .unwrap();
        }
        let next_epoch = transition.resume_same_view().unwrap();
        assert_ne!(next_epoch, view.epoch());
        let resumed = state.routing().registry.list().pop().unwrap();
        assert!(Arc::ptr_eq(resumed.handle(), view.handle()));
        assert!(!operations.snapshot().closed);

        // Exercise the actual streaming handlers through the process-close
        // boundary. Both response bodies and already-yielded transport chunks
        // must retain their observer after their request handler has returned.
        let response = app.clone().oneshot(request()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mut stream = response.into_body().into_data_stream();
        let first_chunk = stream.try_next().await.unwrap().expect("snapshot record");
        assert!(!first_chunk.is_empty());
        operations.close();
        let logical_wait = operations.wait_logical_owners();
        tokio::pin!(logical_wait);
        assert!(
            futures::poll!(&mut logical_wait).is_pending(),
            "{door}: an unread response still owns work"
        );
        let (status, ready) = get_json(&app, "/readyz".to_string()).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(ready["status"], "draining");
        assert_eq!(ready["ready"], false);
        assert_eq!(
            get_json(&app, "/healthz".to_string()).await.0,
            StatusCode::OK
        );
        // Management still reaches its existing authorization boundary. This
        // fixture has no management policy, so 403 remains correct while closed.
        assert_eq!(
            get_json(&app, "/graphs".to_string()).await.0,
            StatusCode::FORBIDDEN
        );
        let (status, refused) = get_json(&app, g("/snapshot")).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(refused["code"], "service_unavailable");
        drop(stream);
        assert!(
            futures::poll!(&mut logical_wait).is_pending(),
            "{door}: yielded transport bytes still own an observer"
        );
        drop(first_chunk);
        assert!(
            tokio::time::timeout(Duration::from_secs(5), logical_wait)
                .await
                .unwrap()
        );
        assert_eq!(operations.snapshot().active_reads, 0);
        assert!(operations.snapshot().closed);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn snapshot_route_returns_graph_and_published_dataset_versions() {
    let (temp, app) = app_for_loaded_graph().await;
    let graph = graph_path(temp.path());
    let expected_graph_manifest_version = manifest_dataset_version(&graph).await;

    let (snapshot_status, snapshot_body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/snapshot?branch=main"))
            .method(Method::GET)
            .body(Body::empty())
            .unwrap(),
    )
    .await;

    assert_eq!(snapshot_status, StatusCode::OK);
    assert_eq!(snapshot_body["graph_branch"], "main");
    assert_eq!(
        snapshot_body["graph_manifest_version"].as_u64().unwrap(),
        expected_graph_manifest_version
    );
    assert_eq!(
        snapshot_body["internal_schema_version"].as_u64().unwrap(),
        u64::from(omnigraph::db::manifest::INTERNAL_MANIFEST_SCHEMA_VERSION)
    );
    let datasets = snapshot_body["datasets"]
        .as_array()
        .expect("datasets array");
    let person = datasets
        .iter()
        .find(|dataset| dataset["type_name"] == "Person")
        .expect("Person dataset");
    assert_eq!(person["entity_kind"], "node");
    assert!(person["dataset_path"].is_string());
    assert!(person["published_dataset_version"].is_u64());
    assert!(person["native_dataset_branch"].is_null());
    assert_eq!(person["entity_count"], 4);
    for retired in [
        "table_key",
        "table_path",
        "table_version",
        "table_branch",
        "row_count",
    ] {
        assert!(person.get(retired).is_none(), "retired field {retired}");
    }
    let knows = datasets
        .iter()
        .find(|dataset| dataset["type_name"] == "Knows")
        .expect("Knows dataset");
    assert_eq!(knows["entity_kind"], "edge");
    assert_eq!(knows["entity_count"], 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn ingest_creates_branch_returns_metadata_and_stamps_actor() {
    let (temp, app) = app_for_loaded_graph_with_auth_tokens(&[("act-andrew", "token-one")]).await;
    let graph = graph_path(temp.path());
    let ingest = IngestRequest {
        branch: Some("feature-ingest".to_string()),
        from: Some("main".to_string()),
        mode: LoadMode::Replace,
        data: r#"{"type":"Person","data":{"name":"Zoe","age":33}}
{"type":"Person","data":{"name":"Bob","age":26}}"#
            .to_string(),
    };

    let (status, body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/load"))
            .method(Method::POST)
            .header("authorization", "Bearer token-one")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&ingest).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["branch"], "feature-ingest");
    assert_eq!(body["base_branch"], "main");
    assert_eq!(body["branch_created"], true);
    assert_eq!(body["mode"], "replace");
    assert_eq!(body["actor_id"], "act-andrew");
    assert_eq!(body["nodes"][0]["name"], "Person");
    assert_eq!(body["nodes"][0]["entities_loaded"], 2);
    assert_eq!(body["edges"], json!([]));
    assert_eq!(body["total_entities"], 2);
    let receipt_commit_id = body["commit"]["graph_commit_id"]
        .as_str()
        .expect("effectful ingest must return a commit receipt")
        .to_string();

    let db = Omnigraph::open(graph.to_str().unwrap()).await.unwrap();
    let snapshot = db
        .snapshot_of(ReadTarget::branch("feature-ingest"))
        .await
        .unwrap();
    let person_ds = snapshot.open_dataset("node:Person").await.unwrap();
    assert_eq!(person_ds.count_rows(None).await.unwrap(), 5);
    let head = db
        .list_commits(Some("feature-ingest"))
        .await
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    assert_eq!(head.graph_commit_id, receipt_commit_id);
    assert_eq!(head.actor_id.as_deref(), Some("act-andrew"));

    // The fork publishes before the rows, so a typed refusal of the rows
    // follows effects: the body says so, and the branch is there.
    let refused = IngestRequest {
        branch: Some("feature-refused".to_string()),
        from: Some("main".to_string()),
        mode: LoadMode::Append,
        data: r#"{"type":"Person","data":{"name":"Bob","age":26}}"#.to_string(),
    };
    let (status, body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/load"))
            .method(Method::POST)
            .header("authorization", "Bearer token-one")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&refused).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body["key_conflict"].is_object(), "{body}");
    assert_eq!(
        body["disposition"],
        json!({"effects": "partial", "action": "refresh"}),
        "{body}"
    );
    let db = Omnigraph::open(graph.to_str().unwrap()).await.unwrap();
    assert!(
        db.branch_list()
            .await
            .unwrap()
            .contains(&"feature-refused".to_string())
    );

    // Onto a branch that exists, `from` forks nothing: the refused rows were
    // the load's one publication, and it did not happen.
    let unforked = IngestRequest {
        branch: Some("feature-ingest".to_string()),
        ..refused
    };
    let commits = db.list_commits(Some("feature-ingest")).await.unwrap().len();
    let (status, body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/load"))
            .method(Method::POST)
            .header("authorization", "Bearer token-one")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&unforked).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body["key_conflict"].is_object(), "{body}");
    assert_eq!(
        body["disposition"],
        json!({"effects": "none", "action": "refresh"}),
        "{body}"
    );
    let db = Omnigraph::open(graph.to_str().unwrap()).await.unwrap();
    assert_eq!(
        db.list_commits(Some("feature-ingest")).await.unwrap().len(),
        commits
    );
}

/// A load the engine refuses before its first effect answers a plain code,
/// with no typed details: a malformed or unknown row, a missing key or a
/// missing endpoint. Nothing ran, so on either load route the
/// answer is no effects and a fixed request, never a reconcile, and the head
/// does not move. After a fork of a missing branch the same refusal follows
/// that fork's publication, which stands.
#[tokio::test(flavor = "multi_thread")]
async fn load_refused_before_its_first_effect_reports_no_effects() {
    let (_temp, app) = app_for_loaded_graph().await;
    let head = main_head_commit_id(&app).await;
    let ndjson = |query: &str, data: &str| ndjson_post(&format!("/load/ndjson?{query}"), data);
    let refused = [
        ("{not json", "invalid"),
        (r#"{"type":"Nope","data":{}}"#, "unknown node type 'Nope'"),
        (r#"{"type":"Person","data":{"age":3}}"#, "'name'"),
        (
            r#"{"edge":"Knows","from":"nobody","to":"nada","data":{}}"#,
            "'nobody' not found",
        ),
    ];
    for (data, needle) in refused {
        for request in [
            ndjson("branch=main&mode=append", data),
            json_post(
                "/load",
                &json!({"branch": "main", "mode": "append", "data": data}),
            ),
        ] {
            let path = request.uri().path().to_string();
            let (status, body) = json_response(&app, request).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path} {data}: {body}");
            assert_eq!(body["code"], "bad_request", "{path} {data}: {body}");
            assert!(
                body["error"].as_str().unwrap().contains(needle),
                "{path} {data}: {body}"
            );
            assert_eq!(
                body["disposition"],
                json!({"effects": "none", "action": "fix"}),
                "{path} {data}: {body}"
            );
        }
    }
    assert_eq!(main_head_commit_id(&app).await, head);

    let (status, body) = json_response(
        &app,
        ndjson("branch=forked&from=main&mode=append", "{not json"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        body["disposition"],
        json!({"effects": "partial", "action": "fix"}),
        "the fork published before the rows: {body}"
    );
    let (_, branches) =
        json_response(&app, json_post("/query", &json!({"query": "branch list"}))).await;
    assert!(
        branches["rows"]
            .as_array()
            .unwrap()
            .contains(&json!({"name": "forked"})),
        "{branches}"
    );
}

/// Whether a load forked its branch is the engine's fact, not the route's. A
/// branch deleted after the route authorized the load, while its body is still
/// arriving, is forked by the load itself, and a refusal of the rows then
/// follows that publication.
#[tokio::test(flavor = "multi_thread")]
async fn a_load_that_forks_a_branch_deleted_during_its_body_reports_the_fork() {
    let temp = init_loaded_graph().await;
    let graph = graph_path(temp.path());
    let db = Arc::new(Omnigraph::open(graph.to_str().unwrap()).await.unwrap());
    db.branch_create("feature").await.unwrap();
    let state = AppState::new_multi(
        vec![Arc::new(omnigraph_server::registry::GraphHandle {
            key: omnigraph_server::identity::GraphKey::cluster(
                omnigraph_server::graph_id::GraphId::try_from("default").unwrap(),
            ),
            uri: graph.to_string_lossy().to_string(),
            engine: Arc::clone(&db),
            policy: None,
            queries: None,
        })],
        Vec::new(),
        None,
        omnigraph_server::workload::WorkloadController::new(1, 1_000_000),
        None,
    )
    .unwrap();
    let app = build_app(state);

    // The route authorizes before it polls the body, so the first poll says
    // the route has listed `feature`; the rows wait for the deletion.
    let (polled, route_listed) = tokio::sync::oneshot::channel::<()>();
    let (send_rows, rows) = tokio::sync::oneshot::channel::<Bytes>();
    let body = Body::from_stream(futures::stream::unfold(
        Some((polled, rows)),
        |state| async move {
            let (polled, rows) = state?;
            let _ = polled.send(());
            let rows = rows.await.ok()?;
            Some((Ok::<_, Infallible>(rows), None))
        },
    ));
    let request = Request::builder()
        .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
        .method(Method::POST)
        .uri(g("/load/ndjson?branch=feature&from=main&mode=append"))
        .header("content-type", "application/x-ndjson")
        .body(body)
        .unwrap();
    let load = tokio::spawn(async move { json_response(&app, request).await });
    tokio::time::timeout(Duration::from_secs(10), route_listed)
        .await
        .expect("the route reads the body after authorizing")
        .unwrap();
    db.branch_delete("feature").await.unwrap();
    // Bob is on main, so appending him to a fork of main is refused.
    send_rows
        .send(Bytes::from_static(
            b"{\"type\":\"Person\",\"data\":{\"name\":\"Bob\",\"age\":26}}\n",
        ))
        .unwrap();
    let (status, body) = load.await.unwrap();

    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body["key_conflict"].is_object(), "{body}");
    assert_eq!(
        body["disposition"],
        json!({"effects": "partial", "action": "refresh"}),
        "the fork published before the rows: {body}"
    );
    assert!(
        db.branch_list()
            .await
            .unwrap()
            .contains(&"feature".to_string()),
        "the load forked `feature` again"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn ingest_existing_branch_skips_branch_create_policy_check() {
    let temp = init_loaded_graph().await;
    let graph = graph_path(temp.path());
    {
        let db = Omnigraph::open(graph.to_str().unwrap()).await.unwrap();
        db.branch_create_from(ReadTarget::branch("main"), "feature")
            .await
            .unwrap();
    }
    let policy_path = temp.path().join("policy.yaml");
    fs::write(&policy_path, POLICY_YAML).unwrap();
    let state = AppState::open_with_bearer_tokens_and_policy(
        graph.to_string_lossy().to_string(),
        vec![("act-bruno".to_string(), "team-token".to_string())],
        Some(&policy_path),
    )
    .await
    .unwrap();
    let app = build_app(state);
    let ingest = IngestRequest {
        branch: Some("feature".to_string()),
        from: Some("other-base".to_string()),
        mode: LoadMode::Replace,
        data: r#"{"type":"Person","data":{"name":"Zoe","age":33}}"#.to_string(),
    };

    let (status, body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/load"))
            .method(Method::POST)
            .header("authorization", "Bearer team-token")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&ingest).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["branch"], "feature");
    assert_eq!(body["branch_created"], false);
    assert_eq!(body["base_branch"], "other-base");
}

#[tokio::test(flavor = "multi_thread")]
async fn ingest_without_from_returns_404_for_missing_branch_and_creates_nothing() {
    let (temp, app) = app_for_loaded_graph().await;
    let graph = graph_path(temp.path());
    let ingest = IngestRequest {
        branch: Some("feature-typo".to_string()),
        from: None,
        mode: LoadMode::Replace,
        data: r#"{"type":"Person","data":{"name":"Zoe","age":33}}"#.to_string(),
    };

    let (status, body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/load"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&ingest).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let error: ErrorOutput = serde_json::from_value(body).unwrap();
    assert_eq!(error.code, Some(omnigraph_server::api::ErrorCode::NotFound));

    let db = Omnigraph::open(graph.to_str().unwrap()).await.unwrap();
    assert!(
        !db.branch_list()
            .await
            .unwrap()
            .contains(&"feature-typo".to_string()),
        "a 404'd ingest must not create the branch"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn ingest_without_from_loads_into_existing_branch() {
    let (temp, app) = app_for_loaded_graph().await;
    let graph = graph_path(temp.path());
    {
        let db = Omnigraph::open(graph.to_str().unwrap()).await.unwrap();
        db.branch_create_from(ReadTarget::branch("main"), "feature")
            .await
            .unwrap();
    }
    let ingest = IngestRequest {
        branch: Some("feature".to_string()),
        from: None,
        mode: LoadMode::Replace,
        data: r#"{"type":"Person","data":{"name":"Zoe","age":33}}"#.to_string(),
    };

    let (status, body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/load"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&ingest).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["branch"], "feature");
    assert_eq!(body["branch_created"], false);
    assert_eq!(body["base_branch"], serde_json::Value::Null);
}

#[tokio::test(flavor = "multi_thread")]
async fn ingest_denies_missing_branch_without_branch_create_permission() {
    let (_temp, app) = app_for_loaded_graph_with_auth_tokens_and_policy(
        &[("act-bruno", "team-token")],
        POLICY_YAML,
    )
    .await;
    let ingest = IngestRequest {
        branch: Some("feature".to_string()),
        from: Some("main".to_string()),
        mode: LoadMode::Replace,
        data: r#"{"type":"Person","data":{"name":"Zoe","age":33}}"#.to_string(),
    };

    let (status, body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/load"))
            .method(Method::POST)
            .header("authorization", "Bearer team-token")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&ingest).unwrap()))
            .unwrap(),
    )
    .await;
    let error: ErrorOutput = serde_json::from_value(body).unwrap();
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(
        error.code,
        Some(omnigraph_server::api::ErrorCode::Forbidden)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn ingest_denies_when_actor_lacks_change_permission() {
    let (_temp, app) = app_for_loaded_graph_with_auth_tokens_and_policy(
        &[("act-bruno", "team-token")],
        INGEST_CREATE_ONLY_POLICY_YAML,
    )
    .await;
    let ingest = IngestRequest {
        branch: Some("feature".to_string()),
        from: Some("main".to_string()),
        mode: LoadMode::Replace,
        data: r#"{"type":"Person","data":{"name":"Zoe","age":33}}"#.to_string(),
    };

    let (status, body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/load"))
            .method(Method::POST)
            .header("authorization", "Bearer team-token")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&ingest).unwrap()))
            .unwrap(),
    )
    .await;
    let error: ErrorOutput = serde_json::from_value(body).unwrap();
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(
        error.code,
        Some(omnigraph_server::api::ErrorCode::Forbidden)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn ingest_rejects_payloads_over_32_mib() {
    let (_temp, app) = app_for_loaded_graph().await;
    let oversize = IngestRequest {
        branch: Some("feature".to_string()),
        from: Some("main".to_string()),
        mode: LoadMode::Replace,
        data: "x".repeat(33 * 1024 * 1024),
    };

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/load"))
                .method(Method::POST)
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&oversize).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
}

/// A loaded graph whose `main` and `feature` branches set Alice's age to
/// different values, so merging `feature` into `main` conflicts.
async fn divergent_alice_graph() -> tempfile::TempDir {
    let temp = init_loaded_graph().await;
    let graph = graph_path(temp.path());
    let db = session(Omnigraph::open(graph.to_str().unwrap()).await.unwrap());
    db.branch_create_from(ReadTarget::branch("main"), "feature")
        .await
        .unwrap();
    db.mutate(
        "main",
        MUTATION_QUERIES,
        "set_age",
        &omnigraph_compiler::json_params_to_param_map(
            Some(&json!({"name": "Alice", "age": 31 })),
            &omnigraph_compiler::find_named_query(MUTATION_QUERIES, "set_age")
                .unwrap()
                .params,
            omnigraph_compiler::JsonParamMode::Standard,
        )
        .unwrap(),
    )
    .await
    .unwrap();
    db.mutate(
        "feature",
        MUTATION_QUERIES,
        "set_age",
        &omnigraph_compiler::json_params_to_param_map(
            Some(&json!({"name": "Alice", "age": 32 })),
            &omnigraph_compiler::find_named_query(MUTATION_QUERIES, "set_age")
                .unwrap()
                .params,
            omnigraph_compiler::JsonParamMode::Standard,
        )
        .unwrap(),
    )
    .await
    .unwrap();
    drop(db);
    temp
}

#[tokio::test(flavor = "multi_thread")]
async fn branch_merge_conflict_response_includes_structured_conflicts() {
    let temp = divergent_alice_graph().await;
    let graph = graph_path(temp.path());

    let state = AppState::open(graph.to_string_lossy().to_string())
        .await
        .unwrap();
    let app = build_app(state);
    let merge = BranchMergeRequest {
        source: "feature".to_string(),
        target: Some("main".to_string()),
        delete_branch: false,
        as_commit: false,
        dry_run: false,
        settings: None,
    };
    let (status, body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/branches/merge"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&merge).unwrap()))
            .unwrap(),
    )
    .await;

    let error: ErrorOutput = serde_json::from_value(body).unwrap();
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(error.code, Some(omnigraph_server::api::ErrorCode::Conflict));
    assert!(error.error.contains("merge conflict"));
    assert!(error.merge_conflicts.iter().any(|conflict| {
        conflict.entity_kind == omnigraph_server::api::EntityKind::Node
            && conflict.type_name == "Person"
            && conflict.entity_id.as_deref() == Some("Alice")
            && conflict.kind == omnigraph_server::api::MergeConflictKind::DivergentUpdate
    }));
}

fn ndjson_post(path: &str, body: &str) -> Request<Body> {
    Request::post(g(path))
        .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
        .header("content-type", "application/x-ndjson")
        .body(Body::from(body.to_owned()))
        .unwrap()
}

fn json_post(path: &str, body: &Value) -> Request<Body> {
    Request::builder()
        .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
        .uri(g(path))
        .method(Method::POST)
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(body).unwrap()))
        .unwrap()
}

/// Hold only this request thread at the existing engine seam. Other server
/// tests may merge concurrently without consuming or waiting on this hold.
struct MergeReturnHold {
    thread: std::thread::ThreadId,
    hold: Arc<omnigraph::seams::Hold>,
}

impl omnigraph::seams::Behavior for MergeReturnHold {
    fn uninstalling(&self) {
        self.hold.release();
    }
}

impl omnigraph::seams::Decide for MergeReturnHold {
    fn decide(&self, name: &'static str) -> omnigraph::seams::Decision {
        if std::thread::current().id() == self.thread {
            omnigraph::seams::Decide::decide(self.hold.as_ref(), name)
        } else {
            omnigraph::seams::Decision::Pass
        }
    }
}

/// Cancel and join the HTTP waiter while its owned write is still pending on
/// the engine's schema gate. The separate schema/control holder leaves main's
/// HEAD unchanged, so eventual graph contents independently prove continuation.
/// This is router cancellation evidence, not an HTTP/2 reset claim.
#[tokio::test(flavor = "multi_thread")]
async fn disconnected_writes_keep_admission_until_the_original_operation_finishes() {
    use omnigraph::seams::catalog::{BRANCH_CREATE_POST_ROW, SCHEMA_RELOAD_BEFORE_CONTRACT_READ};
    const ATOMIC: &str = r#"query atomic() {
        insert Person { name: "Owned", age: 41 }
        insert Company { name: "OwnedCo" }
        insert WorksAt { from: "Owned", to: "OwnedCo" }
    }"#;
    const BATCH: &str = concat!(
        "{\"type\":\"Person\",\"data\":{\"name\":\"Owned\",\"age\":41}}\n",
        "{\"type\":\"Company\",\"data\":{\"name\":\"OwnedCo\"}}\n",
        "{\"edge\":\"WorksAt\",\"from\":\"Owned\",\"to\":\"OwnedCo\"}\n"
    );
    const PHOTO: &str = "owned photo";
    for (door, declared) in [
        ("/mutate", None),
        ("/load", None),
        ("/load/ndjson", None),
        ("/branches/merge", None),
        ("PUT /blob", Some(PHOTO.len() as u64)),
        ("PUT /blob", None),
        ("DELETE /blob", None),
    ] {
        // A Blob door writes Alice's photo on the standard rows; it adds no
        // Person, so its Person counts stay one lower.
        let blob_door = door.ends_with(" /blob");
        let temp = if blob_door {
            init_graph_with_schema_and_data(
                &fs::read_to_string(fixture("test.pg"))
                    .unwrap()
                    .replace("    age: I32?", "    age: I32?\n    photo: Blob?"),
                &fs::read_to_string(fixture("test.jsonl")).unwrap(),
            )
            .await
        } else {
            init_loaded_graph().await
        };
        let graph = graph_path(temp.path());
        let db = Arc::new(Omnigraph::open(graph.to_str().unwrap()).await.unwrap());
        if door == "DELETE /blob" {
            Session::from_defaults(Arc::clone(&db), SessionSettings::default())
                .put_blob_at_as(
                    "main",
                    alice_photo(),
                    Bytes::from_static(b"seeded"),
                    None,
                    None,
                )
                .await
                .unwrap();
        }
        if door == "/branches/merge" {
            db.branch_create("feature").await.unwrap();
            Session::from_defaults(Arc::clone(&db), SessionSettings::default())
                .mutate("feature", ATOMIC, "atomic", &Default::default())
                .await
                .unwrap();
        }
        // A streaming PUT acquires both reservations before the first
        // byte. With no declared size it must be able to hold the limit.
        let cap = if door == "PUT /blob" && declared.is_none() {
            omnigraph::BLOB_WRITE_MAX_BYTES
        } else {
            1_000_000
        };
        let workload = omnigraph_server::workload::WorkloadController::new(1, cap);
        let state = AppState::new_multi(
            vec![Arc::new(omnigraph_server::registry::GraphHandle {
                key: omnigraph_server::identity::GraphKey::cluster(
                    omnigraph_server::graph_id::GraphId::try_from("default").unwrap(),
                ),
                uri: graph.to_string_lossy().to_string(),
                engine: Arc::clone(&db),
                policy: None,
                queries: None,
            })],
            Vec::new(),
            None,
            workload.clone(),
            None,
        )
        .unwrap();
        let operations = state.operation_runtime().clone();
        let view = state.routing().registry.list().pop().unwrap();
        let app = build_app(state.clone());
        let harness = matrix::Harness {
            _temp: temp,
            app: app.clone(),
        };
        let before = db.list_commits(None).await.unwrap();
        let request = match door {
            "/mutate" => json_post(door, &json!({"query": ATOMIC})),
            "/load" => json_post(door, &json!({"data": BATCH, "mode": "append"})),
            "/load/ndjson" => Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .method(Method::POST)
                .uri(g("/load/ndjson?mode=append"))
                .header("content-type", "application/x-ndjson")
                .body(Body::from(BATCH))
                .unwrap(),
            "PUT /blob" => {
                let put = || blob_write_request(Method::PUT, &alice_photo_uri(), PHOTO, None);
                let mut request = put();
                if let Some(length) = declared {
                    // Same input without a length cannot fit the smaller
                    // operation budget. Refusal must leave the slot free.
                    let (status, _, _) = blob_exchange(&app, put()).await;
                    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
                    assert_admission_open(&operations, &workload, "unframed PUT").await;
                    request
                        .headers_mut()
                        .insert("content-length", HeaderValue::from(length));
                }
                request
            }
            "DELETE /blob" => {
                blob_write_request(Method::DELETE, &alice_photo_uri(), Body::empty(), None)
            }
            _ => json_post(door, &json!({"source": "feature", "delete_branch": true})),
        };
        let holder_db = Arc::clone(&db);
        let (start, started) = std::sync::mpsc::channel();
        let holder_thread = std::thread::spawn(move || {
            started.recv().unwrap();
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async move {
                    if door == "/branches/merge" {
                        // Schema apply requires main-only graphs. Creating an
                        // unrelated native branch also holds the exclusive
                        // schema gate, without publishing a main graph commit.
                        holder_db.branch_create("gate-holder").await.unwrap();
                    } else {
                        holder_db.refresh().await.unwrap();
                    }
                });
        });
        let hold = Arc::new(omnigraph::seams::Hold::default());
        let seam = if door == "/branches/merge" {
            &BRANCH_CREATE_POST_ROW
        } else {
            &SCHEMA_RELOAD_BEFORE_CONTRACT_READ
        };
        let guard = seam.install(Arc::new(MergeReturnHold {
            thread: holder_thread.thread().id(),
            hold: Arc::clone(&hold),
        }));
        start.send(()).unwrap();
        hold.wait_until_reached();
        let waiter = tokio::spawn(app.clone().oneshot(request));
        tokio::time::timeout(Duration::from_secs(10), async {
            while operations.snapshot().active_writes == 0 {
                assert!(
                    !waiter.is_finished(),
                    "{door} must reach owned admission before waiting on the schema gate"
                );
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(operations.snapshot().active_writes, 1, "{door}");
        waiter.abort();
        let cancelled = tokio::time::timeout(Duration::from_secs(10), waiter)
            .await
            .unwrap()
            .unwrap_err();
        assert!(
            cancelled.is_cancelled(),
            "the waiter must stop before releasing the engine gate"
        );
        assert!(
            !holder_thread.is_finished(),
            "the original operation is still blocked"
        );
        let (status, refused) = json_response(&app, json_post("/mutate", &json!({"query": MUTATION_QUERIES, "name": "insert_person", "params": {"name": "Refused", "age": 1}}))).await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{door}: {refused}");
        assert_eq!(
            operations.snapshot().active_writes,
            1,
            "disconnect cannot release the write permit"
        );
        assert_eq!(workload.snapshot().operation_count, 1);
        assert_eq!(workload.snapshot().ingress_count, 1);
        match door {
            "PUT /blob" => {
                let held = declared.unwrap_or(omnigraph::BLOB_WRITE_MAX_BYTES);
                let snapshot = workload.snapshot();
                assert_eq!(snapshot.ingress_bytes, held);
                assert_eq!(snapshot.operation_bytes, held);
            }
            "DELETE /blob" => assert_eq!(workload.snapshot().ingress_bytes, 0),
            _ => assert!(
                workload.snapshot().ingress_bytes > 0,
                "disconnect cannot release the retained input budget"
            ),
        }
        let transition = state
            .prepare_same_view(
                &view.key,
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
                "{door}: the detached write must still own its graph root"
            );
        }
        let (status, _) = json_response(&app, get_request(&g("/snapshot"), "")).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        hold.release();
        holder_thread.join().unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(10), operations.wait_logical_owners())
                .await
                .unwrap()
        );
        assert!(!hold.timed_out());
        drop(guard);
        assert_eq!(operations.snapshot().active_writes, 0);
        assert_eq!(operations.snapshot().uncertain_writes, 0);
        assert_eq!(workload.snapshot().operation_count, 0);
        assert_eq!(workload.snapshot().operation_bytes, 0);
        assert_eq!(workload.snapshot().ingress_count, 0);
        assert_eq!(workload.snapshot().ingress_bytes, 0);
        tokio::time::timeout(Duration::from_secs(10), transition.wait_requests())
            .await
            .unwrap()
            .unwrap();
        assert_ne!(transition.resume_same_view().unwrap(), view.epoch());
        assert!(!operations.snapshot().closed);
        let after = db.list_commits(None).await.unwrap();
        assert_eq!(
            after.len(),
            before.len() + 1,
            "one original publication: {door}"
        );
        assert_eq!(
            after[0].parent_commit_id,
            Some(before[0].graph_commit_id.clone())
        );
        let persons = if blob_door { 4 } else { 5 };
        assert_eq!(harness.person_count("main").await, persons, "{door}");
        if blob_door {
            let (status, _, bytes) = blob_exchange(
                &app,
                blob_write_request(Method::GET, &alice_photo_uri(), Body::empty(), None),
            )
            .await;
            if door == "PUT /blob" {
                assert_eq!((status, &bytes[..]), (StatusCode::OK, PHOTO.as_bytes()));
            } else {
                assert_eq!(status, StatusCode::NOT_FOUND, "the clear published");
            }
        } else {
            let (status, rows) = json_response(&app, json_post("/query", &json!({"query": "query q() { match { $p: Person { name: \"Owned\" } $p worksAt $c } return { $p.name, $c.name } }"}))).await;
            assert_eq!(status, StatusCode::OK, "{rows}");
            assert_eq!(
                rows["rows"],
                json!([{ "p.name": "Owned", "c.name": "OwnedCo" }]),
                "all participants must publish together"
            );
        }
        if door == "/branches/merge" {
            assert!(
                !db.branch_list()
                    .await
                    .unwrap()
                    .contains(&"feature".to_string()),
                "optional deletion belongs to the surviving owner"
            );
        }
        let (status, sentinel) = json_response(&app, json_post("/mutate", &json!({"query": MUTATION_QUERIES, "name": "insert_person", "params": {"name": "Sentinel", "age": 2}}))).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "same process must resume: {sentinel}"
        );
        assert_eq!(harness.person_count("main").await, persons + 1);
    }
}

fn alice_photo() -> omnigraph::BlobCell {
    omnigraph::BlobCell {
        entity: omnigraph::EntityKind::Node,
        type_name: "Person".to_string(),
        id: "Alice".to_string(),
        property: "photo".to_string(),
    }
}

fn alice_photo_uri() -> String {
    blob_uri("node", "Person", "Alice", "photo", "")
}

struct ThreadEngineFault {
    thread: std::thread::ThreadId,
    reached: Arc<AtomicBool>,
}

impl omnigraph::seams::Behavior for ThreadEngineFault {}

impl omnigraph::seams::Decide for ThreadEngineFault {
    fn decide(&self, name: &'static str) -> omnigraph::seams::Decision {
        if std::thread::current().id() != self.thread {
            return omnigraph::seams::Decision::Pass;
        }
        self.reached.store(true, Ordering::SeqCst);
        panic!("contained engine panic at {name}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn engine_panics_close_admission_without_fabricating_rollback() {
    use omnigraph::seams::catalog::{
        GRAPH_PUBLISH_AFTER_MANIFEST_COMMIT, GRAPH_PUBLISH_BEFORE_COMMIT_APPEND,
    };
    for (seam, published) in [
        (&GRAPH_PUBLISH_BEFORE_COMMIT_APPEND, false),
        (&GRAPH_PUBLISH_AFTER_MANIFEST_COMMIT, true),
    ] {
        let temp = init_loaded_graph().await;
        let graph = graph_path(temp.path());
        let state = AppState::open(graph.to_string_lossy().to_string())
            .await
            .unwrap();
        let operations = state.operation_runtime().clone();
        let view = state.routing().registry.list().pop().unwrap();
        // Preparing cannot close healthy admission; later uncertainty must
        // invalidate this reserved attempt before it can close or resume.
        let prepared = state
            .prepare_same_view(
                &view.key,
                tokio::time::Instant::now() + Duration::from_secs(10),
            )
            .unwrap();
        let app = build_app(state.clone());
        let history = || {
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/commits"))
                .body(Body::empty())
                .unwrap()
        };
        let (_, before) = json_response(&app, history()).await;
        let request_app = app.clone();
        let (start, started) = std::sync::mpsc::channel();
        let request_thread = std::thread::spawn(move || {
            started.recv().unwrap();
            tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(json_response(&request_app, json_post("/mutate", &json!({"query": MUTATION_QUERIES, "name": "insert_person", "params": {"name": "Uncertain", "age": 12}}))))
        });
        let reached = Arc::new(AtomicBool::new(false));
        let guard = seam.install(Arc::new(ThreadEngineFault {
            thread: request_thread.thread().id(),
            reached: Arc::clone(&reached),
        }));
        start.send(()).unwrap();
        let (status, output) = request_thread.join().unwrap();
        drop(guard);
        assert!(reached.load(Ordering::SeqCst), "required fault must fire");
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{output}");
        assert!(operations.snapshot().closed);
        assert_eq!(operations.snapshot().uncertain_writes, 1);
        assert!(!operations.wait_logical_owners().await);
        assert!(
            prepared.close().is_err(),
            "uncertainty must defeat an earlier prepared transition"
        );
        assert!(
            state
                .prepare_same_view(
                    &view.key,
                    tokio::time::Instant::now() + Duration::from_secs(10),
                )
                .is_err(),
            "uncertainty must refuse a new transition"
        );
        let (status, refusal) = json_response(&app, json_post("/mutate", &json!({"query": MUTATION_QUERIES, "name": "insert_person", "params": {"name": "MustNotRun", "age": 1}}))).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{refusal}");
        // The closed serving epoch cannot provide the oracle. Use a
        // read-only handle after the request runtime has been contained.
        let db = Omnigraph::open_read_only(graph.to_str().unwrap())
            .await
            .unwrap();
        let commits = db.list_commits(None).await.unwrap();
        assert_eq!(
            commits.len(),
            before["commits"].as_array().unwrap().len() + usize::from(published)
        );
        assert_eq!(
            commits[0].graph_commit_id == before["commits"][0]["graph_commit_id"].as_str().unwrap(),
            !published,
            "publication is independent of result delivery"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial(branch_merge_pre_return)]
async fn branch_merge_receipts_keep_own_publication_when_a_later_writer_finishes_first() {
    use omnigraph::seams::catalog::BRANCH_MERGE_PRE_RETURN;

    for door in ["/mutate", "/branches/merge"] {
        for outcome in ["fast_forward", "merged", "already_up_to_date"] {
            let (_temp, app) = app_for_loaded_graph().await;
            let (status, body) = json_response(
                &app,
                json_post("/mutate", &json!({"query": "branch create feature"})),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{body}");
            for (branch, name, write) in [
                ("feature", "Source", outcome != "already_up_to_date"),
                ("main", "Target", outcome == "merged"),
            ] {
                if write {
                    let (status, body) = json_response(
                        &app,
                        json_post(
                            "/mutate",
                            &json!({
                                "query": MUTATION_QUERIES,
                                "name": "insert_person",
                                "params": {"name": name, "age": 31},
                                "branch": branch
                            }),
                        ),
                    )
                    .await;
                    assert_eq!(status, StatusCode::OK, "{body}");
                }
            }
            let commits_request = |branch| {
                Request::builder()
                    .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                    .uri(g(&format!("/commits?branch={branch}")))
                    .body(Body::empty())
                    .unwrap()
            };
            let (_, before) = json_response(&app, commits_request("main")).await;
            let (_, source) = json_response(&app, commits_request("feature")).await;
            let before_count = before["commits"].as_array().unwrap().len();
            let merge_body = if door == "/mutate" {
                json!({"query": "branch merge feature into main"})
            } else {
                json!({"source": "feature", "target": "main"})
            };
            let request = json_post(door, &merge_body);
            let request_app = app.clone();
            let (start, started) = std::sync::mpsc::channel();
            let request_thread = std::thread::spawn(move || {
                started.recv().unwrap();
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(json_response(&request_app, request))
            });
            let hold = Arc::new(omnigraph::seams::Hold::default());
            let guard = BRANCH_MERGE_PRE_RETURN.install(Arc::new(MergeReturnHold {
                thread: request_thread.thread().id(),
                hold: hold.clone(),
            }));
            start.send(()).unwrap();
            hold.wait_until_reached();
            // A has returned from the merge implementation and released its
            // write gates, but has not returned to the HTTP response builder.
            let (_, published) = json_response(&app, commits_request("main")).await;
            assert_eq!(
                published["commits"].as_array().unwrap().len(),
                before_count + usize::from(outcome != "already_up_to_date"),
                "{door} {outcome}"
            );
            let (status, later) = json_response(
                &app,
                json_post(
                    "/mutate",
                    &json!({
                        "query": MUTATION_QUERIES,
                        "name": "insert_person",
                        "params": {"name": "Later", "age": 32},
                        "branch": "main"
                    }),
                ),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{later}");
            assert_eq!(
                later["commit"]["parent_commit_id"],
                published["commits"][0]["graph_commit_id"]
            );
            hold.release();
            let (status, receipt) = request_thread.join().unwrap();
            assert!(!hold.timed_out(), "the test must release the reached hold");
            drop(guard);
            assert_eq!(status, StatusCode::OK, "{receipt}");
            let returned_outcome = if door == "/mutate" {
                &receipt["outcome"]["merge"]
            } else {
                &receipt["outcome"]
            };
            assert_eq!(returned_outcome, outcome, "{door}: {receipt}");
            assert!(receipt.get("commit").is_some(), "{door}: {receipt}");
            if outcome == "already_up_to_date" {
                assert_eq!(receipt["commit"], Value::Null);
                assert_eq!(published["commits"][0], before["commits"][0]);
            } else {
                assert_eq!(
                    receipt["commit"], published["commits"][0],
                    "{door}: A must return its own publication even after B has finished"
                );
                assert_ne!(receipt["commit"], later["commit"]);
                assert_eq!(receipt["commit"]["graph_branch"], Value::Null);
                assert_eq!(
                    receipt["commit"]["parent_commit_id"],
                    before["commits"][0]["graph_commit_id"]
                );
                assert_eq!(
                    receipt["commit"]["merged_parent_commit_id"],
                    source["commits"][0]["graph_commit_id"]
                );
                assert_receipt_commit_matches_get(&app, &receipt).await;
            }
            let (_, after) = json_response(&app, commits_request("main")).await;
            assert_eq!(after["commits"][0], later["commit"]);
            assert_eq!(
                after["commits"].as_array().unwrap().len(),
                before_count + 1 + usize::from(outcome != "already_up_to_date"),
                "neither result construction nor delivery may replay the merge"
            );
        }
    }
}

/// The source takes writes while the merge runs. One confirmed after the merge captured
/// the source must survive `delete_branch`.
#[tokio::test(flavor = "multi_thread")]
#[serial(branch_merge_pre_return)]
async fn branch_merge_keeps_a_source_written_during_the_merge_issue_1723() {
    use omnigraph::seams::catalog::BRANCH_MERGE_PRE_RETURN;

    for outcome in ["fast_forward", "already_up_to_date"] {
        let (_temp, app) = app_for_loaded_graph().await;
        let insert = |name: &str| {
            json_post(
                "/mutate",
                &json!({
                    "query": MUTATION_QUERIES,
                    "name": "insert_person",
                    "params": {"name": name, "age": 31},
                    "branch": "feature"
                }),
            )
        };
        let create = json_post("/mutate", &json!({"query": "branch create feature"}));
        let (status, body) = json_response(&app, create).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        if outcome == "fast_forward" {
            let (status, body) = json_response(&app, insert("Merged")).await;
            assert_eq!(status, StatusCode::OK, "{body}");
        }

        let request = json_post(
            "/branches/merge",
            &json!({"source": "feature", "target": "main", "delete_branch": true}),
        );
        let request_app = app.clone();
        let (start, started) = std::sync::mpsc::channel();
        let request_thread = std::thread::spawn(move || {
            started.recv().unwrap();
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(json_response(&request_app, request))
        });
        let hold = Arc::new(omnigraph::seams::Hold::default());
        let guard = BRANCH_MERGE_PRE_RETURN.install(Arc::new(MergeReturnHold {
            thread: request_thread.thread().id(),
            hold: hold.clone(),
        }));
        start.send(()).unwrap();
        hold.wait_until_reached();
        let (status, confirmed) = json_response(&app, insert("Confirmed")).await;
        assert_eq!(status, StatusCode::OK, "{confirmed}");
        hold.release();
        let (status, receipt) = request_thread.join().unwrap();
        assert!(!hold.timed_out(), "the test must release the reached hold");
        drop(guard);

        assert_eq!(status, StatusCode::OK, "{receipt}");
        assert_eq!(receipt["outcome"], outcome, "{receipt}");
        assert_eq!(receipt["branch_deleted"], false, "{receipt}");
        let refusal = &receipt["branch_delete_error_details"];
        assert_eq!(refusal["code"], "precondition_failed", "{receipt}");
        let commits = Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/commits?branch=feature"))
            .body(Body::empty())
            .unwrap();
        let (status, commits) = json_response(&app, commits).await;
        assert_eq!(status, StatusCode::OK, "{commits}");
        assert_eq!(
            commits["commits"][0], confirmed["commit"],
            "the confirmed write is still the head of its branch"
        );
    }
}

/// A client that lost the response to a merge and sends the same merge again
/// while the first is still running must not merge twice. The first request
/// is held after its detached table effects, right before it publishes. The
/// resend is admitted meanwhile and has to wait on the target branch gate the
/// first holds through publication, then finds the source already merged.
/// Both publishing routes: a fast-forward (main unmoved) and a three-way merge
/// (main moved). A `.gqt` concurrent block cannot pin this: its host runs a
/// session again when its write authority changed, while the server never
/// retries, and its expect names no merge outcome.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_identical_merges_publish_once_issue_415() {
    use omnigraph::seams::catalog::{
        BRANCH_MERGE_POST_PHASE_B_PRE_MANIFEST_COMMIT, GATE_BRANCH_ACQUIRE, GATE_BRANCH_HOLD,
    };
    use std::sync::atomic::AtomicU64;

    for outcome in ["fast_forward", "merged"] {
        let (_temp, app) = app_for_loaded_graph().await;
        let (status, body) = json_response(
            &app,
            json_post("/mutate", &json!({"query": "branch create feature"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        for (branch, name, write) in [
            ("feature", "Source", true),
            ("main", "Target", outcome == "merged"),
        ] {
            if write {
                let (status, body) = json_response(
                    &app,
                    json_post(
                        "/mutate",
                        &json!({
                            "query": MUTATION_QUERIES,
                            "name": "insert_person",
                            "params": {"name": name, "age": 31},
                            "branch": branch
                        }),
                    ),
                )
                .await;
                assert_eq!(status, StatusCode::OK, "{body}");
            }
        }
        let commits = |app: axum::Router| async move {
            let request = Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/commits?branch=main"))
                .body(Body::empty())
                .unwrap();
            json_response(&app, request).await.1["commits"]
                .as_array()
                .unwrap()
                .clone()
        };
        let people = |app: axum::Router| async move {
            let (status, rows) = json_response(
                &app,
                json_post(
                    "/query",
                    &json!({"query": "query people() { match { $p: Person } return { $p.name } }"}),
                ),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{rows}");
            rows["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row["p.name"].as_str().unwrap().to_string())
                .collect::<Vec<_>>()
        };
        let main_before = commits(app.clone()).await;
        let people_before = people(app.clone()).await;
        assert!(!people_before.iter().any(|name| name == "Source"));

        // Each request runs on a thread of its own, so a seam decision can
        // pick out one request's crossings.
        let spawn_merge = |app: axum::Router| {
            let (start, started) = std::sync::mpsc::channel::<()>();
            let thread = std::thread::spawn(move || {
                started.recv().unwrap();
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(json_response(
                        &app,
                        json_post(
                            "/branches/merge",
                            &json!({"source": "feature", "target": "main"}),
                        ),
                    ))
            });
            (start, thread)
        };

        let (first_start, first) = spawn_merge(app.clone());
        let hold = Arc::new(omnigraph::seams::Hold::default());
        let hold_guard =
            BRANCH_MERGE_POST_PHASE_B_PRE_MANIFEST_COMMIT.install(Arc::new(MergeReturnHold {
                thread: first.thread().id(),
                hold: hold.clone(),
            }));
        first_start.send(()).unwrap();
        hold.wait_until_reached();
        assert_eq!(
            commits(app.clone()).await,
            main_before,
            "the held merge has not published"
        );

        // The resend: count its branch-gate acquisitions and holds. An
        // acquisition without its hold is a wait on a gate.
        let (second_start, second) = spawn_merge(app.clone());
        let second_thread = second.thread().id();
        let acquires = Arc::new(AtomicU64::new(0));
        let holds = Arc::new(AtomicU64::new(0));
        let acquire_guard = GATE_BRANCH_ACQUIRE.observe({
            let acquires = acquires.clone();
            move || {
                if std::thread::current().id() == second_thread {
                    acquires.fetch_add(1, Ordering::SeqCst);
                }
            }
        });
        let gate_hold_guard = GATE_BRANCH_HOLD.observe({
            let holds = holds.clone();
            move || {
                if std::thread::current().id() == second_thread {
                    holds.fetch_add(1, Ordering::SeqCst);
                }
            }
        });
        let waiting = || acquires.load(Ordering::SeqCst) > holds.load(Ordering::SeqCst);
        second_start.send(()).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !waiting() {
            assert!(
                std::time::Instant::now() < deadline && !second.is_finished(),
                "{outcome}: the resend never waited on a branch gate \
                 (finished: {})",
                second.is_finished()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // Still waiting a while later: blocked behind the held merge, not
        // between an acquisition and its hold.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            waiting() && !second.is_finished(),
            "{outcome}: the resend ran past the target gate while the first merge held it"
        );

        hold.release();
        let (status, first_receipt) = first.join().unwrap();
        assert!(!hold.timed_out(), "the test must release the reached hold");
        assert_eq!(status, StatusCode::OK, "{outcome}: {first_receipt}");
        let (status, second_receipt) = second.join().unwrap();
        drop((hold_guard, acquire_guard, gate_hold_guard));
        assert_eq!(status, StatusCode::OK, "{outcome}: {second_receipt}");

        assert_eq!(first_receipt["outcome"], outcome, "{first_receipt}");
        assert_eq!(
            second_receipt["outcome"], "already_up_to_date",
            "{outcome}: the resend must find the source merged: {second_receipt}"
        );
        assert_eq!(second_receipt["commit"], Value::Null, "{second_receipt}");
        let main_after = commits(app.clone()).await;
        assert_eq!(
            main_after.len(),
            main_before.len() + 1,
            "{outcome}: one merge publication"
        );
        assert_eq!(main_after[0], first_receipt["commit"]);
        let people_after = people(app.clone()).await;
        assert_eq!(
            people_after.iter().filter(|name| *name == "Source").count(),
            1,
            "{outcome}: the merged row lands once: {people_after:?}"
        );
        assert_eq!(people_after.len(), people_before.len() + 1);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn branch_statements_dispatch_to_their_route_bodies() {
    let (_temp, app) = app_for_loaded_graph().await;
    let loaded = main_head_commit_id(&app).await;

    let (status, body) = json_response(
        &app,
        json_post(
            "/mutate",
            &json!({"query": "branch create feature", "name": null, "params": null, "branch": null}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!({
            "branch": "feature",
            "query_name": "branch create",
            "affected_nodes": 0,
            "affected_edges": 0,
            "actor_id": null,
            "commit": null,
            "outcome": {
                "kind": "created",
                "from": "main",
                "name": "feature",
                "from_commit_id": loaded,
            }
        })
    );

    let (status, body) = json_response(
        &app,
        json_post(
            "/query",
            &json!({"query": "branch list", "name": null, "params": null, "branch": null, "snapshot": null}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!({
            "query_name": "branch list",
            "target": {"branch": null, "snapshot": null},
            "row_count": 2,
            "columns": ["name"],
            "rows": [{"name": "feature"}, {"name": "main"}]
        })
    );

    let (status, body) = json_response(
        &app,
        json_post(
            "/mutate",
            &json!({"query": "branch create \"review/x\" from feature"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["outcome"],
        json!({
            "kind": "created",
            "from": "feature",
            "name": "review/x",
            "from_commit_id": loaded,
        }),
        "a branch with no commit of its own starts at the head it inherited"
    );
    let (_, body) =
        json_response(&app, json_post("/query", &json!({"query": "branch list"}))).await;
    assert_eq!(
        body["rows"],
        json!([{"name": "feature"}, {"name": "main"}, {"name": "review/x"}])
    );
    let alice_on = |branch: &str| {
        json_post(
            "/query",
            &json!({"query": FIND_PERSON_GQ, "params": {"name": "Alice"}, "branch": branch}),
        )
    };
    let (status, body) = json_response(
        &app,
        json_post(
            "/mutate",
            &json!({"query": "branch merge feature into main"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["branch"], "main");
    assert_eq!(body["query_name"], "branch merge");
    assert_eq!(body["commit"], Value::Null);
    assert_eq!(
        body["outcome"],
        json!({"kind": "merged", "source": "feature", "target": "main", "merge": "already_up_to_date"})
    );

    let (status, body) = json_response(
        &app,
        json_post(
            "/mutate",
            &json!({
                "query": MUTATION_QUERIES,
                "name": "insert_person",
                "params": {"name": "Fay", "age": 40},
                "branch": "feature"
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body.get("outcome").is_none(), "{body}");
    let (status, body) = json_response(
        &app,
        json_post("/mutate", &json!({"query": "branch merge feature"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["branch"], "main");
    assert_eq!(body["affected_nodes"], 0);
    assert_eq!(body["affected_edges"], 0);
    assert_eq!(
        body["outcome"],
        json!({"kind": "merged", "source": "feature", "target": "main", "merge": "fast_forward"})
    );
    assert!(
        body["commit"]["graph_commit_id"].is_string(),
        "a fast-forward publishes its own target commit: {body}"
    );
    assert_receipt_commit_matches_get(&app, &body).await;
    let (_, commits) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/commits?branch=main"))
            .method(Method::GET)
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(commits["commits"][0], body["commit"]);

    for (branch, name) in [("main", "Mo"), ("review/x", "Ro")] {
        let (status, body) = json_response(
            &app,
            json_post(
                "/mutate",
                &json!({
                    "query": MUTATION_QUERIES,
                    "name": "insert_person",
                    "params": {"name": name, "age": 50},
                    "branch": branch
                }),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    let (status, body) = json_response(
        &app,
        json_post(
            "/mutate",
            &json!({"query": "branch merge \"review/x\" into main"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["outcome"],
        json!({"kind": "merged", "source": "review/x", "target": "main", "merge": "merged"})
    );
    assert!(
        body["commit"]["merged_parent_commit_id"].is_string(),
        "{body}"
    );
    assert_receipt_commit_matches_get(&app, &body).await;

    let (status, body) = json_response(
        &app,
        json_post("/mutate", &json!({"query": "branch delete \"review/x\""})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!({
            "branch": "review/x",
            "query_name": "branch delete",
            "affected_nodes": 0,
            "affected_edges": 0,
            "actor_id": null,
            "commit": null,
            "outcome": {"kind": "deleted", "name": "review/x"}
        })
    );
    let (_, body) =
        json_response(&app, json_post("/query", &json!({"query": "branch list"}))).await;
    assert_eq!(body["rows"], json!([{"name": "feature"}, {"name": "main"}]));
    let (status, body) = json_response(&app, alice_on("review/x")).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["error"], "branch 'review/x' not found");
}

/// A `load csv` statement naming a source no base admits; the loaded test
/// graph has no external Blob policy, so the served default, deny, applies.
const LOAD_CSV_PEOPLE: &str =
    "load csv \"s3://imports/people.csv\" into node:Person mode append header";

/// Served `load csv` on `/mutate`, with and without the request `branch`:
/// a graph without a policy denies the source before any byte is read, so
/// no commit is published.
#[tokio::test(flavor = "multi_thread")]
async fn load_csv_statement_is_denied_served_without_a_policy_and_moves_no_head() {
    let (temp, app) = app_for_loaded_graph().await;
    let head = main_head_commit_id(&app).await;
    for request in [
        json!({"query": LOAD_CSV_PEOPLE}),
        json!({"query": LOAD_CSV_PEOPLE, "branch": "main"}),
        json!({"query": "load csv \"file:///tmp/people.csv\" into node:Person mode append header"}),
    ] {
        let (status, body) = json_response(&app, json_post("/mutate", &request)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{request}: {body}");
        let error = body["error"].as_str().unwrap_or_default();
        assert!(
            error.contains("ingress is denied for this graph"),
            "{request}: {error}"
        );
        assert_eq!(
            body["disposition"],
            json!({"effects": "none", "action": "fix"}),
            "{request}: {body}"
        );
    }
    assert_eq!(
        main_head_commit_id(&app).await,
        head,
        "a denied load publishes nothing"
    );

    let required = omnigraph_compiler::settings::SessionSettings::default().load_source_max_bytes()
        + LOAD_CSV_PEOPLE.len() as u64;
    let graph = graph_path(temp.path());
    for per_actor in [false, true] {
        for capacity in [required - 1, required] {
            let mut limits = omnigraph_server::workload::WorkloadLimits::default();
            if per_actor {
                limits.per_actor_bytes_max = capacity;
            } else {
                limits.global_bytes_max = capacity;
            }
            let workload = omnigraph_server::workload::WorkloadController::with_limits(limits);
            let state = AppState::new_with_workload(
                graph.to_string_lossy().to_string(),
                Omnigraph::open(graph.to_str().unwrap()).await.unwrap(),
                Vec::new(),
                workload.clone(),
            );
            let operations = state.operation_runtime().clone();
            let app = build_app(state);
            let (status, body) = json_response(
                &app,
                json_post("/mutate", &json!({"query": LOAD_CSV_PEOPLE})),
            )
            .await;
            if capacity < required {
                assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
                assert_eq!(body["code"], "too_many_requests", "{body}");
            } else {
                assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
                assert!(
                    body["error"]
                        .as_str()
                        .unwrap()
                        .contains("ingress is denied for this graph"),
                    "{body}"
                );
            }
            assert_eq!(main_head_commit_id(&app).await, head);
            assert_admission_open(&operations, &workload, "csv source admission").await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn branch_statement_refusals_name_the_door_and_the_envelope() {
    let (_temp, app) = app_for_loaded_graph().await;
    let target_refusal = "a branch statement names its branches itself; drop the request target";
    let name_refusal = "a branch statement takes no name and no parameters";
    let cases = [
        (
            "/query",
            json!({"query": "branch create b0"}),
            "statement 'branch create' is a control write; use POST /mutate",
        ),
        (
            "/query",
            json!({"query": "branch delete b0"}),
            "statement 'branch delete' is a control write; use POST /mutate",
        ),
        (
            "/query",
            json!({"query": "branch merge b0 into main"}),
            "statement 'branch merge' is a control write; use POST /mutate",
        ),
        (
            "/query",
            json!({"query": "branch merge b0", "branch": "main"}),
            "statement 'branch merge' is a control write; use POST /mutate",
        ),
        (
            "/mutate",
            json!({"query": "branch list"}),
            "statement 'branch list' is a read; use POST /query",
        ),
        (
            "/mutate",
            json!({"query": "branch list", "branch": "main"}),
            "statement 'branch list' is a read; use POST /query",
        ),
        (
            "/query",
            json!({"query": "branch list", "branch": "main"}),
            target_refusal,
        ),
        (
            "/query",
            json!({"query": "branch list", "snapshot": "0123456789abcdef"}),
            target_refusal,
        ),
        (
            "/query",
            json!({"query": "branch list", "name": "branch list"}),
            name_refusal,
        ),
        (
            "/query",
            json!({"query": "branch list", "params": {}}),
            name_refusal,
        ),
        (
            "/mutate",
            json!({"query": "branch create b0", "branch": "main"}),
            target_refusal,
        ),
        (
            "/mutate",
            json!({"query": "branch merge b0 into main", "branch": "other"}),
            target_refusal,
        ),
        (
            "/mutate",
            json!({"query": "branch create b0", "name": "x"}),
            name_refusal,
        ),
        (
            "/mutate",
            json!({"query": "branch delete b0", "params": {"a": 1}}),
            name_refusal,
        ),
        (
            "/mutate",
            json!({"query": "branch create b0", "branch": "main", "name": "x"}),
            target_refusal,
        ),
        (
            "/mutate",
            json!({"query": EXPLAIN_ADULTS}),
            "statement 'explain' is a read; use POST /query",
        ),
        (
            "/query",
            json!({"query": LOAD_CSV_PEOPLE}),
            "statement 'load csv' is a control write; use POST /mutate",
        ),
        (
            "/query",
            json!({"query": LOAD_CSV_PEOPLE, "branch": "main"}),
            target_refusal,
        ),
        (
            "/mutate",
            json!({"query": LOAD_CSV_PEOPLE, "name": "x"}),
            name_refusal,
        ),
        (
            "/mutate",
            json!({"query": LOAD_CSV_PEOPLE, "branch": "main", "params": {"a": 1}}),
            name_refusal,
        ),
    ];
    for (path, request, expected) in cases {
        let (status, body) = json_response(&app, json_post(path, &request)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path} {request}: {body}");
        assert_eq!(body["error"], expected, "{path} {request}");
    }

    let conditional = [
        (
            json!({"query": "branch create b0"}),
            "a branch statement takes no commit precondition",
        ),
        (
            json!({"query": "branch create b0", "name": "x"}),
            name_refusal,
        ),
        (
            json!({"query": LOAD_CSV_PEOPLE}),
            "a branch statement takes no commit precondition",
        ),
    ];
    for (request, expected) in conditional {
        let (status, body) = json_response(
            &app,
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/mutate/if-graph-commit"))
                .method(Method::POST)
                .header("content-type", "application/json")
                .header("omnigraph-if-graph-commit", "0123456789abcdef")
                .body(Body::from(serde_json::to_vec(&request).unwrap()))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{request}: {body}");
        assert_eq!(body["error"], expected, "{request}");
    }

    let (route_status, route_body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/branches/nope"))
            .method(Method::DELETE)
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    let (status, body) = json_response(
        &app,
        json_post("/mutate", &json!({"query": "branch delete nope"})),
    )
    .await;
    assert_eq!(route_status, StatusCode::NOT_FOUND, "{route_body}");
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body, route_body);

    let (status, body) =
        json_response(&app, json_post("/query", &json!({"query": "branch list"}))).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["rows"],
        json!([{"name": "main"}]),
        "a refused statement must create nothing"
    );

    let create = BranchCreateRequest {
        from: Some("main".to_string()),
        from_commit: None,
        name: "b0".to_string(),
    };
    let post_create = || {
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/branches"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&create).unwrap()))
            .unwrap()
    };
    let (status, body) = json_response(&app, post_create()).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (route_status, route_body) = json_response(&app, post_create()).await;
    let (status, body) = json_response(
        &app,
        json_post("/mutate", &json!({"query": "branch create b0"})),
    )
    .await;
    assert_eq!(route_status, StatusCode::CONFLICT, "{route_body}");
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body, route_body);
}

#[tokio::test(flavor = "multi_thread")]
async fn parse_error_precedes_policy_denial_on_every_door() {
    // The writer may change unprotected branches, so its read reaches the
    // route. The team member likewise reaches the route on protected main.
    let policy = POLICY_YAML.replace(
        "  admins: [act-ragnor]\n",
        "  admins: [act-ragnor]\n  writers: [act-writer]\n",
    ) + "  - id: writers-change\n    allow:\n      actors: { group: writers }\n      actions: [change]\n      branch_scope: unprotected\n";
    let (_temp, app) = app_for_loaded_graph_with_auth_tokens_and_policy(
        &[("act-bruno", "team-token"), ("act-writer", "writer-token")],
        &policy,
    )
    .await;
    let send = |path: &str, token: &str, body: Value, expected_head: bool| {
        let mut builder = Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g(path))
            .method(Method::POST)
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", "application/json");
        if expected_head {
            builder = builder.header("omnigraph-if-graph-commit", "0123456789abcdef");
        }
        builder
            .body(Body::from(serde_json::to_vec(&body).unwrap()))
            .unwrap()
    };
    let read = json!({"query": FIND_PERSON_GQ, "params": {"name": "Alice"}});
    let write = json!({
        "query": MUTATION_QUERIES,
        "name": "insert_person",
        "params": {"name": "Nia", "age": 20},
        "branch": "main"
    });
    let denied = [
        ("/query", "writer-token", read, false),
        ("/mutate", "team-token", write.clone(), false),
        ("/mutate/if-graph-commit", "team-token", write, true),
    ];
    for (path, token, body, expected_head) in denied {
        let (status, out) = json_response(&app, send(path, token, body, expected_head)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}: {out}");

        let unparseable = json!({"query": "not gq at all", "branch": "main"});
        let (status, out) =
            json_response(&app, send(path, token, unparseable, expected_head)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}: {out}");
        let error: ErrorOutput = serde_json::from_value(out).unwrap();
        assert_ne!(error.code, Some(ErrorCode::Forbidden), "{path}");
        let diagnostic = error
            .diagnostic
            .expect("a refused query carries its diagnostic");
        assert_eq!(diagnostic.code, "Q001", "{path}");
        assert!(diagnostic.position.is_some(), "{path}");

        // The measured shape, a declaration without its parameter list, is
        // refused at the name's end with the one fix at every door.
        let field = "query";
        let missing = json!({field: "query name { match { $p: Person } return { $p.name } }", "branch": "main"});
        let (status, out) = json_response(&app, send(path, token, missing, expected_head)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}: {out}");
        let error: ErrorOutput = serde_json::from_value(out).unwrap();
        let diagnostic = error
            .diagnostic
            .expect("a refused query carries its diagnostic");
        assert_eq!(diagnostic.code, "Q002", "{path}");
        assert_eq!(diagnostic.fix.as_deref(), Some("query name()"), "{path}");
        let suggestion = diagnostic.suggestion.unwrap();
        assert_eq!(
            suggestion.applicability,
            omnigraph_api_types::Applicability::MachineApplicable
        );
        assert_eq!(
            suggestion.edits,
            vec![omnigraph_api_types::TextEditOutput {
                start: 10,
                end: 10,
                replacement: "()".to_string(),
            }],
            "{path}"
        );
        assert_eq!(
            diagnostic.position.map(|at| (at.line, at.column)),
            Some((1, 11)),
            "{path}"
        );

        // A source nested past the bound is refused before the grammar
        // recurses over it; parsed, it would exhaust the worker's stack and
        // abort the server for every caller.
        let deep = format!(
            "query q() {{ match {{ $p: Person {}$p.age > 1{} }} return {{ $p.name }} }}",
            "(".repeat(100_000),
            ")".repeat(100_000)
        );
        let chain = format!(
            "query q() {{ match {{ $p: Person {} }} return {{ $p.name }} }}",
            vec!["$p.age > 1"; 50_000].join(" or ")
        );
        for source in [deep, chain] {
            let body = json!({field: source, "branch": "main"});
            let (status, out) = json_response(&app, send(path, token, body, expected_head)).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path}: {out}");
            let error: ErrorOutput = serde_json::from_value(out).unwrap();
            let diagnostic = error
                .diagnostic
                .expect("a refused query carries its diagnostic");
            assert_eq!(diagnostic.code, "Q006", "{path}");
        }
    }
}

/// A request with no body: the commit control routes take their target from
/// the commit itself.
fn bodiless(method: Method, path: &str) -> Request<Body> {
    Request::builder()
        .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
        .uri(g(path))
        .method(method)
        .body(Body::empty())
        .unwrap()
}

/// One mutation `as commit` on main, answered with its unpublished commit.
async fn propose_person(app: &axum::Router, name: &str) -> Value {
    let (status, body) = json_response(
        app,
        json_post(
            "/mutate",
            &json!({"query": format!(
                "query propose() as commit {{ insert Person {{ name: \"{name}\", age: 33 }} }}"
            )}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["commit"]["published"], false, "{body}");
    body["commit"].clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn commit_routes_list_publish_and_drop_unpublished_commits() {
    let (_temp, app) = app_for_loaded_graph().await;
    let head_before = main_head_commit_id(&app).await;
    // Retired selectors must refuse even when false or empty, never silently
    // select history, and never become valid alongside the replacement.
    for key in ["unpublished", "unattached"] {
        for value in ["true", "false", ""] {
            for suffix in [
                "",
                "&listing=history",
                "&listing=unpublished",
                "&listing=unattached",
            ] {
                let (status, body) =
                    get_json(&app, g(&format!("/commits?{key}={value}{suffix}"))).await;
                assert_eq!(
                    status,
                    StatusCode::BAD_REQUEST,
                    "{key}={value}{suffix}: {body}"
                );
                assert_eq!(body["code"], "bad_request", "{body}");
            }
        }
    }
    for query in [
        "listing=unknown",
        "listing=history&listing=unpublished",
        "future_option=ignored",
        "branchh=probe",
    ] {
        let (status, body) = get_json(&app, g(&format!("/commits?{query}"))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}: {body}");
        assert_eq!(body["code"], "bad_request", "{body}");
        assert_eq!(body["disposition"]["effects"], "none", "{body}");
    }
    assert_eq!(main_head_commit_id(&app).await, head_before);
    let pia = propose_person(&app, "Pia").await;
    let pia_id = pia["graph_commit_id"].as_str().unwrap().to_string();
    assert_eq!(main_head_commit_id(&app).await, head_before);

    let (status, listed) = get_json(&app, g("/commits?listing=unpublished")).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["commits"], json!([pia]));
    let (status, listed) = get_json(&app, g("/commits?listing=unpublished&branch=main")).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["commits"], json!([pia]));
    let (_, history) = get_json(&app, g("/commits")).await;
    let (status, explicit_history) = get_json(&app, g("/commits?listing=history")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(explicit_history, history);
    assert!(
        history["commits"]
            .as_array()
            .unwrap()
            .iter()
            .all(|commit| commit["graph_commit_id"] != pia_id),
        "an unpublished commit is not history: {history}"
    );
    let (status, shown) = get_json(&app, g(&format!("/commits/{pia_id}"))).await;
    assert_eq!(status, StatusCode::OK, "{shown}");
    assert_eq!(shown, pia);

    let publish = || bodiless(Method::POST, &format!("/commits/{pia_id}/publish"));
    let (status, published) = json_response(&app, publish()).await;
    assert_eq!(status, StatusCode::OK, "{published}");
    assert_eq!(published["graph_commit_id"], pia_id);
    assert_eq!(published["published"], true);
    assert_eq!(main_head_commit_id(&app).await, pia_id);
    let (status, again) = json_response(&app, publish()).await;
    assert_eq!(status, StatusCode::OK, "{again}");
    assert_eq!(
        again, published,
        "a repeat publish answers the published commit"
    );
    let (_, listed) = get_json(&app, g("/commits?listing=unpublished")).await;
    assert_eq!(listed["commits"], json!([]));
    let (_, history) = get_json(&app, g("/commits")).await;
    assert_eq!(history["commits"][0], published);
    let (status, body) = json_response(
        &app,
        bodiless(Method::DELETE, &format!("/commits/{pia_id}")),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"], format!("commit '{pia_id}' is published"));

    let quin = propose_person(&app, "Quin").await;
    let quin_id = quin["graph_commit_id"].as_str().unwrap().to_string();
    let response = app
        .clone()
        .oneshot(bodiless(Method::DELETE, &format!("/commits/{quin_id}")))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert!(body.is_empty(), "a drop answers no body: {body:?}");
    for request in [
        bodiless(Method::GET, &format!("/commits/{quin_id}")),
        bodiless(Method::POST, &format!("/commits/{quin_id}/publish")),
        bodiless(Method::DELETE, &format!("/commits/{quin_id}")),
    ] {
        let (status, body) = json_response(&app, request).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    }
    let (_, listed) = get_json(&app, g("/commits?listing=unpublished")).await;
    assert_eq!(listed["commits"], json!([]));

    // An ordinary write past a proposal's parent expires it: reads at its id
    // answer 404, the listing drops it, a publish fails its precondition, and
    // a drop still succeeds.
    let rae = propose_person(&app, "Rae").await;
    let rae_id = rae["graph_commit_id"].as_str().unwrap().to_string();
    let (status, body) = json_response(
        &app,
        json_post(
            "/mutate",
            &json!({"query": "query add() { insert Person { name: \"Sol\", age: 34 } }"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    for path in [
        format!("/commits/{rae_id}"),
        format!("/commits/{rae_id}/changes"),
    ] {
        let (status, body) = get_json(&app, g(&path)).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{path}: {body}");
    }
    let (_, listed) = get_json(&app, g("/commits?listing=unpublished")).await;
    assert_eq!(listed["commits"], json!([]));
    let (status, body) = json_response(
        &app,
        bodiless(Method::POST, &format!("/commits/{rae_id}/publish")),
    )
    .await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{body}");
    let response = app
        .clone()
        .oneshot(bodiless(Method::DELETE, &format!("/commits/{rae_id}")))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
}

/// One mutation `as unattached branch` on main, a root when `base` is `None`
/// and a child of that snapshot otherwise, answered with its unattached
/// snapshot (RFC "Unattached graph branches").
async fn sprout_person(app: &axum::Router, name: &str, base: Option<&str>) -> Value {
    let on = base.map(|id| format!(" on \"{id}\"")).unwrap_or_default();
    let (status, body) = json_response(
        app,
        json_post(
            "/mutate",
            &json!({"query": format!(
                "query sprout() as unattached branch{on} {{ insert Person {{ name: \"{name}\", age: 33 }} }}"
            )}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["branch"], "main", "{body}");
    assert_eq!(body["affected_nodes"], 1, "{body}");
    assert_eq!(body["commit"]["published"], false, "{body}");
    assert_eq!(body["commit"]["kind"], "unattached", "{body}");
    assert_eq!(body["commit"]["graph_branch"], Value::Null, "{body}");
    assert_eq!(
        body["commit"]["merged_parent_commit_id"],
        Value::Null,
        "{body}"
    );
    body["commit"].clone()
}

async fn person_count_at_snapshot(app: &axum::Router, snapshot: &str) -> u64 {
    let (status, body) = json_response(
        app,
        json_post(
            "/query",
            &json!({
                "query": "query people() { match { $p: Person } return { $p.name } }",
                "snapshot": snapshot,
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body["row_count"].as_u64().unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn commit_routes_create_list_refuse_publish_and_drop_unattached_branches() {
    let (_temp, app) = app_for_loaded_graph().await;
    let head_before = main_head_commit_id(&app).await;
    let commits_before = main_commit_count(&app).await;
    let people_on_main = {
        let (_, body) = json_response(
            &app,
            json_post(
                "/query",
                &json!({"query": "query people() { match { $p: Person } return { $p.name } }"}),
            ),
        )
        .await;
        body["row_count"].as_u64().unwrap()
    };

    let root = sprout_person(&app, "Root", None).await;
    let root_id = root["graph_commit_id"].as_str().unwrap().to_string();
    assert_eq!(root["root_commit_id"], root_id, "a root is its own root");
    assert_eq!(root["parent_commit_id"], head_before, "{root}");
    let child = sprout_person(&app, "Child", Some(&root_id)).await;
    let child_id = child["graph_commit_id"].as_str().unwrap().to_string();
    assert_eq!(child["root_commit_id"], root_id, "{child}");
    assert_eq!(child["parent_commit_id"], root_id, "{child}");
    assert_eq!(main_head_commit_id(&app).await, head_before);
    assert_eq!(main_commit_count(&app).await, commits_before);
    assert_eq!(
        person_count_at_snapshot(&app, &root_id).await,
        people_on_main + 1
    );
    assert_eq!(
        person_count_at_snapshot(&app, &child_id).await,
        people_on_main + 2,
        "a child holds its ancestors' effects and its own"
    );

    let (status, listed) = get_json(&app, g("/commits?listing=unattached")).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["commits"], json!([child, root]), "newest first");
    let (status, listed) = get_json(&app, g("/commits?listing=unattached&branch=main")).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["commits"], json!([child, root]));
    let (status, listed) = get_json(&app, g("/commits?listing=unpublished")).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(
        listed["commits"],
        json!([]),
        "unattached is not unpublished"
    );
    let (status, body) = get_json(&app, g("/commits?listing=unattached&listing=unpublished")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let (_, history) = get_json(&app, g("/commits")).await;
    assert!(
        history["commits"]
            .as_array()
            .unwrap()
            .iter()
            .all(|commit| commit["graph_commit_id"] != root_id
                && commit["graph_commit_id"] != child_id),
        "an unattached snapshot is not history: {history}"
    );
    let (status, shown) = get_json(&app, g(&format!("/commits/{child_id}"))).await;
    assert_eq!(status, StatusCode::OK, "{shown}");
    assert_eq!(shown, child);

    for id in [&root_id, &child_id] {
        let (status, body) = json_response(
            &app,
            bodiless(Method::POST, &format!("/commits/{id}/publish")),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        let refusal: ErrorOutput = serde_json::from_value(body).unwrap();
        assert_eq!(refusal.code, Some(ErrorCode::UnattachedCannotPublish));
        assert_eq!(
            refusal.error,
            format!("commit '{id}' is unattached and cannot publish")
        );
        let (status, body) = json_response(
            &app,
            json_post(
                "/mutate",
                &json!({"query": format!("commit publish \"{id}\"")}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["code"], "unattached_cannot_publish", "{body}");
        assert_eq!(
            body["error"],
            format!("commit '{id}' is unattached and cannot publish")
        );
        // An unattached snapshot never becomes branch history, so no branch
        // starts at it.
        let (status, body) = json_response(
            &app,
            json_post(
                "/branches",
                &json!({"from_commit": id, "name": "from-snapshot"}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["code"], "branch_start_refusal", "{body}");
        assert_eq!(
            body["disposition"],
            json!({"effects": "none", "action": "fix"}),
            "{body}"
        );
        assert_eq!(
            body["branch_start_refusal"],
            json!({"reason": "unattached_snapshot", "graph_commit_id": id}),
            "{body}"
        );
    }
    assert_eq!(main_head_commit_id(&app).await, head_before);
    let (_, branches) = get_json(&app, g("/branches")).await;
    assert_eq!(branches["branches"], json!(["main"]));

    let response = app
        .clone()
        .oneshot(bodiless(Method::DELETE, &format!("/commits/{root_id}")))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    for id in [&root_id, &child_id] {
        for request in [
            bodiless(Method::GET, &format!("/commits/{id}")),
            bodiless(Method::POST, &format!("/commits/{id}/publish")),
            bodiless(Method::DELETE, &format!("/commits/{id}")),
        ] {
            let (status, body) = json_response(&app, request).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{id}: {body}");
        }
        let (status, body) = json_response(
            &app,
            json_post(
                "/mutate",
                &json!({"query": format!(
                    "query sprout() as unattached branch on \"{id}\" {{ insert Person {{ name: \"Late\", age: 33 }} }}"
                )}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{id}: {body}");
    }
    let (_, listed) = get_json(&app, g("/commits?listing=unattached")).await;
    assert_eq!(
        listed["commits"],
        json!([]),
        "dropping the root drops the chain"
    );
    assert_eq!(main_head_commit_id(&app).await, head_before);
}

/// A stored declaration keeps its `as unattached branch on $base` clause:
/// each invocation receives the base through `params`, and the request
/// `branch` cannot select another target.
#[tokio::test(flavor = "multi_thread")]
async fn stored_unattached_mutation_keeps_its_clause_per_invocation() {
    let (_temp, app) = app_with_stored_queries(
        &[
            (
                "sprout_root",
                "query sprout_root($name: String) as unattached branch { insert Person { name: $name, age: 33 } }",
                true,
            ),
            (
                "sprout_child",
                "query sprout_child($name: String, $base: String) as unattached branch on $base { insert Person { name: $name, age: 33 } }",
                true,
            ),
        ],
        &[("act-full", "t-full")],
        INVOKE_POLICY_YAML,
    )
    .await;
    let (status, body) = json_response(
        &app,
        invoke_request(
            "sprout_root",
            "t-full",
            json!({"expect_mutation":true,"params": {"name": "Root"}}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["branch"], "main", "{body}");
    assert_eq!(body["commit"]["kind"], "unattached", "{body}");
    let root_id = body["commit"]["graph_commit_id"]
        .as_str()
        .unwrap()
        .to_string();

    let (status, body) = json_response(
        &app,
        invoke_request(
            "sprout_child",
            "t-full",
            json!({"expect_mutation":true,"params": {"name": "Child", "base": root_id}}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["branch"], "main", "{body}");
    assert_eq!(body["commit"]["kind"], "unattached", "{body}");
    assert_eq!(body["commit"]["root_commit_id"], root_id, "{body}");
    assert_eq!(body["commit"]["parent_commit_id"], root_id, "{body}");
    let child_id = body["commit"]["graph_commit_id"]
        .as_str()
        .unwrap()
        .to_string();

    let (status, body) = json_response(
        &app,
        invoke_request(
            "sprout_child",
            "t-full",
            json!({"expect_mutation":true,"params": {"name": "Grandchild", "base": child_id}}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["commit"]["root_commit_id"], root_id, "{body}");
    assert_eq!(body["commit"]["parent_commit_id"], child_id, "{body}");

    let (status, body) = json_response(
        &app,
        invoke_request(
            "sprout_child",
            "t-full",
            json!({"expect_mutation":true,"params": {"name": "Astray", "base": root_id}, "branch": "feature"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let (status, body) = json_response(
        &app,
        invoke_request(
            "sprout_child",
            "t-full",
            json!({"expect_mutation":true,"params": {"name": "Lost"}}),
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "a missing base is 400: {body}"
    );
    let (status, body) = json_response(
        &app,
        get_request(&g("/commits?listing=unattached"), "t-full"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["commits"].as_array().unwrap().len(), 3, "{body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn commit_publish_refuses_a_moved_head_and_merge_as_commit_excludes_delete_branch() {
    let (_temp, app) = app_for_loaded_graph().await;
    let pia = propose_person(&app, "Pia").await;
    let pia_id = pia["graph_commit_id"].as_str().unwrap();
    let (status, body) = json_response(
        &app,
        json_post(
            "/mutate",
            &json!({"query": MUTATION_QUERIES, "name": "insert_person", "params": {"name": "Rae", "age": 20}}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = json_response(
        &app,
        bodiless(Method::POST, &format!("/commits/{pia_id}/publish")),
    )
    .await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("precondition failed on branch 'main'"),
        "{body}"
    );
    let response = app
        .clone()
        .oneshot(bodiless(Method::DELETE, &format!("/commits/{pia_id}")))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);

    let (status, body) = json_response(
        &app,
        json_post(
            "/branches/merge",
            &json!({"source": "feature", "as_commit": true, "delete_branch": true}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("delete_branch"),
        "{body}"
    );

    branch_one_commit_ahead(&app, "feature", "Fay").await;
    let head_before = main_head_commit_id(&app).await;
    let (status, merged) = json_response(
        &app,
        json_post(
            "/branches/merge",
            &json!({"source": "feature", "as_commit": true}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{merged}");
    assert_eq!(merged["outcome"], "fast_forward");
    assert_eq!(merged["commit"]["published"], false);
    assert_eq!(merged["branch_deleted"], Value::Null);
    assert_eq!(main_head_commit_id(&app).await, head_before);
    let merge_id = merged["commit"]["graph_commit_id"].as_str().unwrap();
    let (_, listed) = get_json(&app, g("/commits?listing=unpublished")).await;
    assert_eq!(listed["commits"], json!([merged["commit"]]));
    let (status, published) = json_response(
        &app,
        bodiless(Method::POST, &format!("/commits/{merge_id}/publish")),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{published}");
    assert_eq!(published["graph_commit_id"], merge_id);
    assert_eq!(main_head_commit_id(&app).await, merge_id);
}

#[tokio::test(flavor = "multi_thread")]
async fn branch_merge_statement_conflict_matches_the_route_409() {
    let temp = divergent_alice_graph().await;
    let graph = graph_path(temp.path());
    let state = AppState::open(graph.to_string_lossy().to_string())
        .await
        .unwrap();
    let app = build_app(state);

    let merge = BranchMergeRequest {
        source: "feature".to_string(),
        target: Some("main".to_string()),
        delete_branch: false,
        as_commit: false,
        dry_run: false,
        settings: None,
    };
    let (route_status, route_body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/branches/merge"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&merge).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(route_status, StatusCode::CONFLICT, "{route_body}");

    let (statement_status, statement_body) = json_response(
        &app,
        json_post(
            "/mutate",
            &json!({"query": "branch merge feature into main"}),
        ),
    )
    .await;
    assert_eq!(statement_status, StatusCode::CONFLICT, "{statement_body}");
    assert_eq!(statement_body, route_body);
    let error: ErrorOutput = serde_json::from_value(statement_body).unwrap();
    assert_eq!(error.code, Some(ErrorCode::Conflict));
    assert!(
        error.error.starts_with("merge conflicts: "),
        "{}",
        error.error
    );
    assert!(!error.merge_conflicts.is_empty());
}

const PROCESS_SETTING_NEEDLE: &str = "is a process setting";
const UNKNOWN_VALUE_NEEDLE: &str = "expected one of off, on, verify";
const UNKNOWN_SETTING_NEEDLE: &str = "unknown setting `turbo`";
const SET_PARAMETER_SHAPE: &str = "query parameter 'set' takes <name>=<value>, got 'merge_lineage'";
const NO_STATEMENT_NEEDLE: &str = "carries no statement";
const SHOW_AT_WRITE_DOOR: &str = "statement 'show merge_lineage' is a read; use POST /query";
const SHOW_COLUMNS: [&str; 5] = ["name", "value", "default", "source", "scope"];

/// Every settings refusal is `ApiError::bad_request`: the message, the code,
/// the disposition of a refusal, and nothing else in the body.
fn assert_settings_refusal(status: StatusCode, body: &Value, error: &str) {
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        body,
        &json!({
            "error": error,
            "code": "bad_request",
            "disposition": {"effects": "none", "action": "fix"},
        })
    );
}

/// A refusal whose sentence the settings definition owns: the 400 and the
/// claim, never the whole message, which the definition's own tests pin.
/// A served request may lower a resource budget, or raise it back to the
/// built-in default, but not past the server's ceiling: the larger of the two.
/// The operator raises the ceiling through the environment.
#[tokio::test(flavor = "multi_thread")]
async fn request_budgets_stop_at_the_server_ceiling() {
    let (_temp, app) = app_for_loaded_graph().await;
    let read = |source: String, settings: Value| {
        json_post("/query", &json!({"query": source, "settings": settings}))
    };
    for (setting, above) in [
        ("traversal_work_limit", "9223372036854775807"),
        ("query_memory_bytes", "1099511627776"),
        ("write_max_bytes", "1099511627776"),
        ("load_source_max_bytes", "1099511627776"),
    ] {
        let (status, body) = json_response(
            &app,
            read(
                format!("set {setting} = {above}; show {setting};"),
                json!({}),
            ),
        )
        .await;
        assert_settings_refusal_needle(status, &body, "ceiling");
        let (status, body) = json_response(
            &app,
            read(
                format!("show {setting};"),
                json!({setting: above.parse::<u64>().unwrap()}),
            ),
        )
        .await;
        assert_settings_refusal_needle(status, &body, "ceiling");
        let (status, body) = json_response(
            &app,
            read(format!("set {setting} = 1024; show {setting};"), json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{setting} lowered: {body}");
    }

    let (settings, sources) = omnigraph::settings::from_env_with(|variable| {
        (variable == "OMNIGRAPH_TRAVERSAL_WORK_LIMIT").then(|| "5000000".to_string())
    })
    .unwrap();
    let (_temp, raised) =
        app_for_loaded_graph_with_process_defaults(ProcessDefaults { settings, sources }).await;
    let (status, body) = json_response(
        &raised,
        read(
            "set traversal_work_limit = 5000000; show traversal_work_limit;".to_string(),
            json!({}),
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "up to an operator-raised value: {body}"
    );
    let (status, body) = json_response(
        &raised,
        read(
            "set traversal_work_limit = 5000001; show traversal_work_limit;".to_string(),
            json!({}),
        ),
    )
    .await;
    assert_settings_refusal_needle(status, &body, "OMNIGRAPH_TRAVERSAL_WORK_LIMIT");
}

fn assert_settings_refusal_needle(status: StatusCode, body: &Value, needle: &str) {
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["code"], "bad_request", "{body}");
    let error = body["error"].as_str().unwrap_or_default();
    assert!(error.contains(needle), "{needle} not in {error}");
}

/// A `settings` field naming a `process` setting is serde's unknown-field
/// refusal, projected into the same 400 body shape.
async fn assert_unknown_settings_field(app: &axum::Router, request: Request<Body>) {
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let text = String::from_utf8(
        to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert_eq!(status, StatusCode::BAD_REQUEST, "{status}: {text}");
    let body: Value =
        serde_json::from_str(&text).unwrap_or_else(|_| panic!("not a JSON error body: {text}"));
    assert_eq!(body["code"], "bad_request", "{body}");
    let error = body["error"].as_str().unwrap_or_default();
    assert!(error.contains("unknown field"), "{error}");
    assert_eq!(body.as_object().unwrap().len(), 3, "{body}");
    assert_eq!(body["disposition"]["effects"], "none", "{body}");
}

fn show_row(name: &str, value: &str, default: &str, source: &str, scope: &str) -> Value {
    json!({"name": name, "value": value, "default": default, "source": source, "scope": scope})
}

/// The `show` answer for `rows`: `query_name` `show`, no target, the five
/// string columns, no graph commit.
fn show_output(rows: &[Value]) -> Value {
    json!({
        "query_name": "show",
        "target": {"branch": null, "snapshot": null},
        "row_count": rows.len(),
        "columns": SHOW_COLUMNS,
        "rows": rows,
    })
}

/// The `merge_lineage` value the definition's defaults carry: `verify` in
/// a debug build, the row's `on` otherwise.
fn default_merge_lineage() -> &'static str {
    if cfg!(debug_assertions) {
        "verify"
    } else {
        "on"
    }
}

/// The `change_lineage` value the definition's defaults carry: `verify` in
/// a debug build, the row's `on` otherwise.
fn default_change_lineage() -> &'static str {
    if cfg!(debug_assertions) {
        "verify"
    } else {
        "on"
    }
}

/// The head of `main`: the commit with the largest graph manifest version.
async fn main_head_commit_id(app: &axum::Router) -> String {
    let (status, out) = get_json(app, g("/commits?branch=main")).await;
    assert_eq!(status, StatusCode::OK, "{out}");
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

/// `branch create <name>` then one insert on it, so a merge into `main`
/// fast-forwards.
async fn branch_one_commit_ahead(app: &axum::Router, name: &str, person: &str) {
    let (status, body) = json_response(
        app,
        json_post(
            "/mutate",
            &json!({"query": format!("branch create {name}")}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = json_response(
        app,
        json_post(
            "/mutate",
            &json!({
                "query": MUTATION_QUERIES,
                "name": "insert_person",
                "params": {"name": person, "age": 30},
                "branch": name
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn settings_process_setting_in_request_text_is_refused_at_both_doors() {
    let (_temp, app) = app_for_loaded_graph().await;

    let (status, body) = json_response(
        &app,
        json_post(
            "/query",
            &json!({
                "query": format!("set stage_write_concurrency = 8;\n{FIND_PERSON_GQ}"),
                "params": {"name": "Alice"}
            }),
        ),
    )
    .await;
    assert_settings_refusal_needle(status, &body, PROCESS_SETTING_NEEDLE);

    let (status, body) = json_response(
        &app,
        json_post("/query", &json!({"query": "reset rrf_plan;\nshow all;"})),
    )
    .await;
    assert_settings_refusal_needle(status, &body, PROCESS_SETTING_NEEDLE);

    let (status, body) = json_response(
        &app,
        json_post(
            "/mutate",
            &json!({
                "query": format!("set stage_write_concurrency = 8;\n{MUTATION_QUERIES}"),
                "name": "insert_person",
                "params": {"name": "Pat", "age": 1}
            }),
        ),
    )
    .await;
    assert_settings_refusal_needle(status, &body, PROCESS_SETTING_NEEDLE);
}

/// A `process` name in the `settings` field is refused, never dropped: the
/// conditional mutation route, where the refusal must also leave the branch
/// head where it was.
#[tokio::test(flavor = "multi_thread")]
async fn settings_field_with_a_process_name_is_an_unknown_field() {
    let (_temp, app) = app_for_loaded_graph().await;

    let head = main_head_commit_id(&app).await;
    assert_unknown_settings_field(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/mutate/if-graph-commit"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .header("omnigraph-if-graph-commit", &head)
            .body(Body::from(
                serde_json::to_vec(&json!({
                    "query": MUTATION_QUERIES,
                    "name": "set_age",
                    "params": {"name": "Alice", "age": 42},
                    "branch": "main",
                    "settings": {"stage_write_concurrency": 8}
                }))
                .unwrap(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(
        main_head_commit_id(&app).await,
        head,
        "a refused request has no effect"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn settings_field_round_trips_through_show_and_text_overrides_it() {
    let (_temp, app) = app_for_loaded_graph().await;

    let (status, body) = json_response(
        &app,
        json_post(
            "/query",
            &json!({"query": "show merge_lineage;", "settings": {"merge_lineage": "verify"}}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        show_output(&[show_row(
            "merge_lineage",
            "verify",
            "on",
            "request",
            "request"
        )])
    );

    let (status, body) = json_response(
        &app,
        json_post(
            "/query",
            &json!({"query": "show merge_lineage;", "settings": {"merge_lineage": "off"}}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        show_output(&[show_row("merge_lineage", "off", "on", "request", "request")])
    );

    let (status, body) = json_response(
        &app,
        json_post(
            "/query",
            &json!({
                "query": "set merge_lineage = off;\nshow merge_lineage;",
                "settings": {"merge_lineage": "verify"}
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        show_output(&[show_row("merge_lineage", "off", "on", "file", "request")])
    );
}

/// `reset` in the text drops the field's value with it: the row returns to
/// the process baseline, not to what the request asked for.
#[tokio::test(flavor = "multi_thread")]
async fn settings_reset_in_text_returns_to_the_baseline_not_the_request_value() {
    let (_temp, app) = app_for_loaded_graph().await;

    let (status, body) = json_response(
        &app,
        json_post(
            "/query",
            &json!({
                "query": "reset merge_lineage;\nshow merge_lineage;",
                "settings": {"merge_lineage": "off"}
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        show_output(&[show_row(
            "merge_lineage",
            default_merge_lineage(),
            "on",
            "default",
            "request"
        )])
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn settings_field_carries_ann_nprobes_into_the_session() {
    let (_temp, app) = app_for_loaded_graph().await;

    let (status, body) = json_response(
        &app,
        json_post(
            "/query",
            &json!({"query": "show ann_nprobes;", "settings": {"ann_nprobes": 1}}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        show_output(&[show_row("ann_nprobes", "1", "20", "request", "request")])
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn settings_show_all_lists_the_definition_in_order() {
    let (_temp, app) = app_for_loaded_graph().await;
    let (status, body) =
        json_response(&app, json_post("/query", &json!({"query": "show all;"}))).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        show_output(&[
            show_row("engine", "v2", "v2", "default", "request"),
            show_row("rrf_plan", "auto", "auto", "default", "process"),
            show_row(
                "merge_lineage",
                default_merge_lineage(),
                "on",
                "default",
                "request"
            ),
            show_row(
                "change_lineage",
                default_change_lineage(),
                "on",
                "default",
                "request"
            ),
            show_row("ann_nprobes", "20", "20", "default", "request"),
            show_row("stage_write_concurrency", "8", "8", "default", "process"),
            show_row(
                "traversal_work_limit",
                "1000000",
                "1000000",
                "default",
                "request"
            ),
            show_row(
                "write_max_bytes",
                "33554432",
                "33554432",
                "default",
                "request"
            ),
            show_row(
                "load_source_max_bytes",
                "33554432",
                "33554432",
                "default",
                "request"
            ),
            show_row(
                "query_memory_bytes",
                "157286400",
                "157286400",
                "default",
                "request"
            ),
            show_row(
                "history_release_bytes",
                "262144",
                "262144",
                "default",
                "request"
            ),
            show_row("explain_dump_dir", "", "", "default", "process"),
        ])
    );
}

/// The field is accepted and the conditional mutation lands; that the mode
/// it names selects a classifier is the mode oracle's claim, pinned by
/// `crates/omnigraph/tests/integration/merge_cost.rs::merge_lineage_setting_selects_the_completed_classifier`.
#[tokio::test(flavor = "multi_thread")]
async fn settings_field_is_accepted_at_the_conditional_mutation_route() {
    fn conditional(body: &Value, expected_commit: &str) -> Request<Body> {
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/mutate/if-graph-commit"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .header("omnigraph-if-graph-commit", expected_commit)
            .body(Body::from(serde_json::to_vec(body).unwrap()))
            .unwrap()
    }
    let (_temp, app) = app_for_loaded_graph().await;

    let head = main_head_commit_id(&app).await;
    let (status, body) = json_response(
        &app,
        conditional(
            &json!({
                "query": MUTATION_QUERIES,
                "name": "set_age",
                "params": {"name": "Alice", "age": 41},
                "branch": "main",
                "settings": {"merge_lineage": "off"}
            }),
            &head,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["affected_nodes"], 1, "{body}");
    assert_ne!(
        main_head_commit_id(&app).await,
        head,
        "the conditional mutation landed a commit"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn settings_show_is_refused_at_the_write_door() {
    let (_temp, app) = app_for_loaded_graph().await;

    let (status, body) = json_response(
        &app,
        json_post("/mutate", &json!({"query": "show merge_lineage;"})),
    )
    .await;
    assert_settings_refusal(status, &body, SHOW_AT_WRITE_DOOR);
}

#[tokio::test(flavor = "multi_thread")]
async fn settings_a_file_of_only_set_lines_is_refused_at_both_doors() {
    let (_temp, app) = app_for_loaded_graph().await;
    for door in ["/query", "/mutate"] {
        let (status, body) = json_response(
            &app,
            json_post(door, &json!({"query": "set merge_lineage = off;"})),
        )
        .await;
        assert_settings_refusal_needle(status, &body, NO_STATEMENT_NEEDLE);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn settings_set_parameter_on_the_change_routes_follows_the_definition() {
    let (_temp, app) = app_for_loaded_graph().await;
    let commit_id = load_commit(&app, r#"{"type":"Person","data":{"name":"S1","age":1}}"#).await;

    let cases: [(&str, Option<&str>); 6] = [
        ("set=merge_lineage=off", None),
        ("set=engine=v2", None),
        ("set=merge_lineage=both", Some(UNKNOWN_VALUE_NEEDLE)),
        (
            "set=stage_write_concurrency=8",
            Some(PROCESS_SETTING_NEEDLE),
        ),
        ("set=turbo=v2", Some(UNKNOWN_SETTING_NEEDLE)),
        ("set=merge_lineage", Some(SET_PARAMETER_SHAPE)),
    ];
    for (query, refusal) in cases {
        let uri = format!("/changes?start=now&{query}");
        let (status, body) = get_json(&app, g(&uri)).await;
        match refusal {
            None => assert_eq!(status, StatusCode::OK, "{uri}: {body}"),
            Some(needle) => assert_settings_refusal_needle(status, &body, needle),
        }
    }

    let uri = format!("/commits/{commit_id}/changes?set=merge_lineage=off");
    let (status, body) = get_json(&app, g(&uri)).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "the commit-diff route takes the same parameter: {body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn settings_reset_all_at_the_http_door_returns_to_the_process_defaults() {
    let (settings, sources) = omnigraph::settings::from_env_with(|variable| {
        (variable == "OMNIGRAPH_ANN_NPROBES").then(|| "5".to_string())
    })
    .unwrap();
    let (_temp, app) =
        app_for_loaded_graph_with_process_defaults(ProcessDefaults { settings, sources }).await;

    let (status, body) = json_response(
        &app,
        json_post(
            "/query",
            &json!({"query": "set engine = v2;\nset merge_lineage = off;\nset change_lineage = off;\nreset all;\nshow all;"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["rows"][0],
        show_row("engine", "v2", "v2", "default", "request"),
        "{body}"
    );
    assert_eq!(
        body["rows"][2],
        show_row(
            "merge_lineage",
            default_merge_lineage(),
            "on",
            "default",
            "request"
        ),
        "{body}"
    );
    assert_eq!(
        body["rows"][3],
        show_row(
            "change_lineage",
            default_change_lineage(),
            "on",
            "default",
            "request"
        ),
        "{body}"
    );
    assert_eq!(
        body["rows"][4],
        show_row("ann_nprobes", "5", "20", "env", "request"),
        "reset all returns to the process value, not the definition's: {body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn write_max_bytes_request_override_reset_and_load_process_default() {
    let (settings, sources) = omnigraph::settings::from_env_with(|variable| {
        (variable == "OMNIGRAPH_WRITE_MAX_BYTES").then(|| "4093".to_string())
    })
    .unwrap();
    let (_temp, app) =
        app_for_loaded_graph_with_process_defaults(ProcessDefaults { settings, sources }).await;
    for (query, value, source) in [
        ("show write_max_bytes;", "8191", "request"),
        (
            "set write_max_bytes = 6143; show write_max_bytes;",
            "6143",
            "file",
        ),
        (
            "reset write_max_bytes; show write_max_bytes;",
            "4093",
            "env",
        ),
    ] {
        let (status, body) = json_response(
            &app,
            json_post(
                "/query",
                &json!({
                    "query":query, "settings":{"write_max_bytes":8191}
                }),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            body,
            show_output(&[show_row(
                "write_max_bytes",
                value,
                "33554432",
                source,
                "request"
            )])
        );
    }
    let head = main_head_commit_id(&app).await;
    for limit in [0, -1] {
        let (status, body) = json_response(&app, json_post("/mutate", &json!({
            "query":MUTATION_QUERIES,"name":"insert_person","params":{"name":"refused","age":1},
            "settings":{"write_max_bytes":limit}
        }))).await;
        assert_settings_refusal_needle(status, &body, "an integer of at least 1");
    }
    let data = json!({"type":"Person","data":{"name":"x".repeat(4094),"age":1}}).to_string();
    for path in ["/load", "/load/ndjson"] {
        let request = if path == "/load/ndjson" {
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/load/ndjson?branch=main&mode=append"))
                .method(Method::POST)
                .header("content-type", "application/x-ndjson")
                .body(Body::from(data.clone()))
                .unwrap()
        } else {
            json_post(path, &json!({"branch":"main","mode":"append","data":data}))
        };
        let (status, body) = json_response(&app, request).await;
        assert!(!status.is_success(), "{path}: {body}");
        assert!(body.to_string().contains("4093"), "{path}: {body}");
        assert_eq!(main_head_commit_id(&app).await, head);
    }
    let (status, body) = json_response(&app, json_post("/mutate", &json!({
        "query":MUTATION_QUERIES,"name":"insert_person","params":{"name":"x".repeat(4094),"age":1},
        "settings":{"write_max_bytes":33554432}
    }))).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "a request may raise an environment default: {body}"
    );
}

/// `/readyz` counts the declared indexes of the served graphs by state (a load builds none, so a
/// freshly loaded graph counts `missing`), as counts only: the first request starts a background
/// probe and answers without waiting, a later one carries the figure, and no graph, type or
/// property name appears in the unauthenticated body. Rust: the figure is a background derived
/// view of a served process.
// contract: E7, maintain:1, maintain:4
#[tokio::test(flavor = "multi_thread")]
async fn readyz_counts_declared_indexes_by_state_without_names_issue_1607() {
    let (_temp, app) = app_for_loaded_graph().await;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let ready = loop {
        let (status, ready) = get_json(&app, "/readyz".to_string()).await;
        assert_eq!(status, StatusCode::OK, "{ready}");
        if ready.get("index_counts").is_some() {
            break ready;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no index figure: {ready}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let counts = &ready["index_counts"];
    assert!(counts["missing"].as_u64().unwrap() > 0, "{ready}");
    for state in [
        "current",
        "lagging",
        "incompatible",
        "unbuildable",
        "unsupported",
    ] {
        assert!(counts[state].is_u64(), "{state}: {ready}");
    }
    let text = ready.to_string();
    for name in ["Person", "Company", "node:", "edge:"] {
        assert!(
            !text.contains(name),
            "/readyz names no schema element ({name}): {text}"
        );
    }
}

/// `GET /graphs/{id}/index-status` reports the state of every declared index of a branch: a read
/// gated like the others, defaulting to `main`, with a reason and the entities each index covers.
/// A load builds no index, so the loaded fixture reports `missing`; an unknown branch is a 404.
// contract: E7, maintain:4
#[tokio::test(flavor = "multi_thread")]
async fn index_status_route_reports_declared_index_states_issue_1607() {
    let (_temp, app) = app_for_loaded_graph().await;
    let (status, report) = get_json(&app, g("/index-status")).await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(report["graph_branch"], "main");
    assert!(report["graph_manifest_version"].as_u64().unwrap() > 0);
    let indexes = report["indexes"].as_array().unwrap();
    assert!(!indexes.is_empty(), "{report}");
    for index in indexes {
        let property = index["property"].as_str().unwrap();
        assert!(
            !property.starts_with("__") && property != "id",
            "{property}"
        );
    }
    let person_key = indexes
        .iter()
        .find(|index| index["type_key"] == "node:Person")
        .unwrap_or_else(|| panic!("a Person index is reported: {report}"));
    assert_eq!(person_key["state"], "missing", "{report}");
    assert_eq!(person_key["reason"], "not_built");
    assert_eq!(person_key["entities_indexed"], 0);
    assert!(person_key["entities_unindexed"].as_u64().unwrap() > 0);

    let (status, again) = get_json(&app, g("/index-status?branch=main")).await;
    assert_eq!(status, StatusCode::OK, "{again}");
    assert_eq!(again, report, "a read changes nothing");
    let (status, refused) = get_json(&app, g("/index-status?branch=nope")).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{refused}");
}

/// The raw NDJSON load route refuses a source over `load_source_max_bytes` as the one
/// `load_source_bytes` refusal: from the declared `Content-Length` before the body is polled, and,
/// for a body that declares nothing true, as it is collected. Both name the setting and the CSV
/// bulk path and publish nothing. Rust: the declared length and the streamed bytes are transport
/// facts; the embedded door's counterpart is
/// `writes.rs::load_jsonl_source_over_load_source_max_bytes_is_refused_before_parse_issue_1612`.
#[tokio::test(flavor = "multi_thread")]
async fn ndjson_load_source_over_load_source_max_bytes_is_refused_before_collection_issue_1612() {
    let (_temp, app) = app_for_loaded_graph().await;
    let head = main_head_commit_id(&app).await;
    let limit = omnigraph_compiler::settings::SessionSettings::default().load_source_max_bytes();
    let request = |declared: Option<u64>, body: Vec<u8>| {
        let mut builder = Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/load/ndjson?branch=main&mode=append"))
            .method(Method::POST)
            .header("content-type", "application/x-ndjson");
        if let Some(declared) = declared {
            builder = builder.header("content-length", declared.to_string());
        }
        builder.body(Body::from(body)).unwrap()
    };
    for (what, declared, body) in [
        ("declared", Some(limit + 1), b"{ not json".to_vec()),
        ("streamed", None, vec![b'x'; limit as usize + 1]),
    ] {
        let (status, body) = json_response(&app, request(declared, body)).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{what}: {body}");
        assert_eq!(
            body["resource_limit"]["resource"], "load_source_bytes",
            "{what}: {body}"
        );
        assert_eq!(body["resource_limit"]["limit"], limit, "{what}: {body}");
        let text = body["error"].as_str().unwrap_or_default();
        for named in [
            "load_source_max_bytes",
            "OMNIGRAPH_LOAD_SOURCE_MAX_BYTES",
            "load csv",
        ] {
            assert!(
                text.contains(named),
                "{what}: the refusal names {named}: {body}"
            );
        }
        assert_eq!(
            main_head_commit_id(&app).await,
            head,
            "{what}: nothing published"
        );
    }
}

/// Wire contract: no implicit replacement, even on a check or before a fork.
// contract: write:2, write:5, write:8
#[tokio::test(flavor = "multi_thread")]
async fn load_and_check_require_explicit_write_intent_issue_1278() {
    let (_temp, app) = app_for_loaded_graph().await;
    let head = main_head_commit_id(&app).await;
    let row = r#"{"type":"Person","data":{"name":"Alice"}}"#;
    for suffix in ["", "/check"] {
        for (mode, query) in [(None, ""), (Some("merge"), "&mode=merge")] {
            let mut body = json!({"branch":"probe","from":"main","data":row});
            if let Some(mode) = mode {
                body["mode"] = json!(mode);
            }
            for request in [
                json_post(&format!("/load{suffix}"), &body),
                ndjson_post(
                    &format!("/load/ndjson{suffix}?branch=probe&from=main{query}"),
                    row,
                ),
            ] {
                let path = request.uri().to_string();
                let (status, error) = json_response(&app, request).await;
                assert_eq!(status, StatusCode::BAD_REQUEST, "{path}: {error}");
                assert_eq!(error["code"], "bad_request", "{path}: {error}");
                assert_eq!(error["disposition"]["effects"], "none", "{path}: {error}");
                let message = error["error"].as_str().unwrap();
                assert!(message.contains("mode"), "{path}: {error}");
                if mode.is_some() {
                    assert!(
                        message.contains("replace") && message.contains("upsert"),
                        "{path}: {error}"
                    );
                }
            }
        }
    }
    let (_, branches) = get_json(&app, g("/branches")).await;
    assert_eq!(branches["branches"], json!(["main"]), "{branches}");
    let (status, conflict) = json_response(
        &app,
        json_post(
            "/mutate",
            &json!({
                "query": r#"query add() { insert Person { name: "Alice" } }"#
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
    assert_eq!(conflict["code"], "conflict", "{conflict}");
    assert_eq!(conflict["key_conflict"]["entity_id"], "Alice", "{conflict}");
    assert_eq!(main_head_commit_id(&app).await, head);

    // Give each route a populated row so either one clearing a value is observable.
    let bob = r#"{"type":"Person","data":{"name":"Bob"}}"#;
    for mode in ["upsert", "replace"] {
        for request in [
            json_post("/load", &json!({"data":row,"mode":mode})),
            ndjson_post(&format!("/load/ndjson?mode={mode}"), bob),
        ] {
            let (status, report) = json_response(&app, request).await;
            assert_eq!(status, StatusCode::OK, "{report}");
            assert_eq!(report["mode"], mode, "{report}");
        }
        for (name, age) in [("Alice", 30), ("Bob", 25)] {
            let query = json!({"query": FIND_PERSON_GQ, "params": {"name": name}});
            let (status, result) = json_response(&app, json_post("/query", &query)).await;
            assert_eq!(status, StatusCode::OK, "{result}");
            let expected = if mode == "upsert" {
                json!([{"p.age":age}])
            } else {
                json!([{}])
            };
            assert_eq!(result["rows"], expected, "{name}: {result}");
        }
    }
}

/// Every JSONL door answers one load report: counts per type, the status and the commit (null for
/// a check or a load that rejected everything), index states, rejected records and stage timings.
/// `check` runs the load's validations and writes nothing (the head does not move) at both doors;
/// `on_error=skip` at the strict door rejects record faults by line and commits the rest, or
/// publishes no commit when it rejected them all; the ordinary JSON door refuses `skip`'s premise
/// by not offering it. The two doors' reports have the same keys (one type), so a field dropped
/// at one is seen. Rust: the property is the wire shape and the unmoved head.
// contract: write:8, E2
#[tokio::test(flavor = "multi_thread")]
async fn load_doors_answer_one_report_with_check_and_skip() {
    let (_temp, app) = app_for_loaded_graph().await;
    let head = main_head_commit_id(&app).await;
    let ndjson = |query: &str, body: &str| ndjson_post(&format!("/load/ndjson?{query}"), body);
    let valid = r#"{"type":"Person","data":{"name":"Zed","age":30}}"#;

    // Never interpret a request to validate as a write. The route alone
    // selects the effect, including for a load that could create a branch.
    for suffix in ["", "/check"] {
        for check in [true, false] {
            for request in [
                json_post(
                    &format!("/load{suffix}"),
                    &json!({"branch":"planned","from":"main","mode":"replace","data":valid,"check":check}),
                ),
                ndjson_post(
                    &format!(
                        "/load/ndjson{suffix}?branch=planned&from=main&mode=replace&check={check}"
                    ),
                    valid,
                ),
            ] {
                let (status, error) = json_response(&app, request).await;
                assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
                assert_eq!(error["disposition"]["effects"], "none", "{error}");
                assert!(
                    error["error"].as_str().unwrap().contains("check"),
                    "{error}"
                );
            }
        }
    }

    // Strict door, check: no commit, the would-be counts, the report fields.
    let (status, report) =
        json_response(&app, ndjson_post("/load/ndjson/check?mode=replace", valid)).await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(report["status"], "checked", "{report}");
    assert!(report["commit"].is_null(), "{report}");
    assert_eq!(report["total_entities"], 1);
    assert_eq!(report["rejected_count"], 0);
    assert!(report["timings"]["total_ms"].is_u64(), "{report}");
    assert_eq!(report["timings"]["commit_ms"], 0);
    assert_eq!(
        main_head_commit_id(&app).await,
        head,
        "a check publishes nothing"
    );

    let strict_report = report;
    // JSON door, check: the same shape.
    let (status, report) = json_response(
        &app,
        json_post("/load/check", &json!({"mode": "replace", "data": valid})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(report["status"], "checked", "{report}");
    assert!(report["commit"].is_null(), "{report}");
    assert_eq!(main_head_commit_id(&app).await, head);
    // One report type: the same keys at both doors (the JSON door also echoes the graph's `uri`).
    let keys = |report: &Value| {
        let mut keys: Vec<String> = report.as_object().unwrap().keys().cloned().collect();
        keys.retain(|key| key != "uri");
        keys.sort();
        keys
    };
    assert_eq!(keys(&report), keys(&strict_report));
    assert!(report["uri"].is_string() && strict_report.get("uri").is_none());
    for field in [
        "status",
        "rejected_count",
        "timings",
        "total_entities",
        "nodes",
    ] {
        assert!(report.get(field).is_some(), "the JSON door reports {field}");
    }

    // Check both an existing target and a load that would first create a branch.
    let mixed = format!("{valid}\nnot json");
    let edge = r#"{"edge":"Knows","from":"Diana","to":"Alice"}"#;
    for (request, branch, rejected) in [
        (
            json_post("/load/check", &json!({"data": edge, "mode": "overwrite"})),
            "main",
            0,
        ),
        (
            ndjson_post("/load/ndjson/check?mode=overwrite", edge),
            "main",
            0,
        ),
        (
            json_post(
                "/load/check",
                &json!({"branch": "planned", "from": "main", "mode": "upsert", "data": valid}),
            ),
            "planned",
            0,
        ),
        (
            ndjson_post(
                "/load/ndjson/check?branch=planned&from=main&mode=upsert&on_error=skip&max_rejected=1",
                &mixed,
            ),
            "planned",
            1,
        ),
    ] {
        let path = request.uri().to_string();
        let (status, report) = json_response(&app, request).await;
        assert_eq!(status, StatusCode::OK, "{path}: {report}");
        assert_eq!(report["status"], "checked", "{path}: {report}");
        assert_eq!(report.get("commit"), Some(&Value::Null), "{path}: {report}");
        assert_eq!(report["branch"], branch, "{path}: {report}");
        assert_eq!(report["branch_created"], false, "{path}: {report}");
        assert_eq!(report["total_entities"], 1, "{path}: {report}");
        assert_eq!(report["rejected_count"], rejected, "{path}: {report}");
    }
    for request in [
        json_post(
            "/load/check",
            &json!({"branch": "planned", "from": "main", "mode": "upsert", "data": "not json"}),
        ),
        ndjson_post(
            "/load/ndjson/check?branch=planned&from=main&mode=upsert",
            "not json",
        ),
    ] {
        let (status, error) = json_response(&app, request).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
        assert_eq!(error["disposition"]["effects"], "none", "{error}");
    }
    assert_eq!(main_head_commit_id(&app).await, head);
    let (status, branches) = get_json(&app, g("/branches")).await;
    assert_eq!(status, StatusCode::OK, "{branches}");
    assert_eq!(branches["branches"], json!(["main"]), "{branches}");

    // Strict door, skip: the faulty records are rejected by line, the rest is one commit.
    let source = format!(
        "{valid}\nnot json\n{}\n{}",
        r#"{"type":"Nope","data":{"name":"x"}}"#,
        r#"{"type":"Person","data":{"name":"Yan","age":31}}"#,
    );
    let (status, report) = json_response(
        &app,
        ndjson("mode=replace&on_error=skip&max_rejected=5", &source),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(report["status"], "published", "{report}");
    assert_eq!(report["total_entities"], 2, "{report}");
    assert_eq!(report["rejected_count"], 2, "{report}");
    let lines: Vec<u64> = report["rejected"]
        .as_array()
        .unwrap()
        .iter()
        .map(|record| record["line"].as_u64().unwrap())
        .collect();
    assert_eq!(lines, [2, 3]);
    assert!(report["commit"].is_object(), "{report}");
    assert_ne!(main_head_commit_id(&app).await, head);

    // Every record rejected: no commit, and the report says so.
    let head = main_head_commit_id(&app).await;
    let (status, report) = json_response(
        &app,
        ndjson(
            "mode=replace&on_error=skip&max_rejected=5",
            "not json\n{\"type\":\"Nope\",\"data\":{}}",
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(report["status"], "nothing_published", "{report}");
    assert!(report["commit"].is_null(), "{report}");
    assert_eq!(report["rejected_count"], 2, "{report}");
    assert_eq!(main_head_commit_id(&app).await, head, "no commit was made");

    // Past the bound: nothing is published.
    let (status, refused) = json_response(
        &app,
        ndjson("mode=replace&on_error=skip&max_rejected=1", &source),
    )
    .await;
    assert!(!status.is_success(), "{refused}");
    assert!(
        refused
            .to_string()
            .contains("more than 1 records were rejected"),
        "{refused}"
    );
    assert_eq!(main_head_commit_id(&app).await, head);
    let (status, refused) =
        json_response(&app, ndjson("mode=overwrite&on_error=skip", &source)).await;
    assert!(!status.is_success(), "{refused}");
    assert_eq!(main_head_commit_id(&app).await, head);
}

/// Both carriers are accepted at `branch merge` and the merge runs; that the
/// mode they name selects a classifier is the mode oracle's claim, pinned by
/// `crates/omnigraph/tests/integration/merge_cost.rs::merge_lineage_setting_selects_the_completed_classifier`.
#[tokio::test(flavor = "multi_thread")]
async fn settings_field_and_prefix_are_accepted_at_branch_merge() {
    let (_temp, app) = app_for_loaded_graph().await;

    branch_one_commit_ahead(&app, "feature", "Fay").await;
    let (status, body) = json_response(
        &app,
        json_post(
            "/branches/merge",
            &json!({"source": "feature", "target": "main", "settings": {"merge_lineage": "off"}}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["outcome"], "fast_forward", "{body}");

    branch_one_commit_ahead(&app, "feature2", "Gus").await;
    let (status, body) = json_response(
        &app,
        json_post(
            "/mutate",
            &json!({"query": "set merge_lineage = off;\nbranch merge feature2 into main;"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["branch"], "main");
    assert_eq!(body["query_name"], "branch merge");
    assert_eq!(
        body["outcome"],
        json!({"kind": "merged", "source": "feature2", "target": "main", "merge": "fast_forward"})
    );
    assert!(
        body["commit"]["graph_commit_id"].is_string(),
        "a fast-forward moves main to the commit authored on feature2: {body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn repeated_read_after_change_sees_updated_state_from_same_app() {
    let (_temp, app) = app_for_loaded_graph().await;

    let change = ChangeRequest {
        query: MUTATION_QUERIES.to_string(),
        name: Some("insert_person".to_string()),
        params: Some(json!({ "name": "Mina", "age": 28 })),
        branch: Some("main".to_string()),
        from: None,
        settings: None,
    };
    let (change_status, change_body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/mutate"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&change).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(change_status, StatusCode::OK);
    assert_eq!(change_body["affected_nodes"], 1);

    let read = QueryRequest {
        query: fs::read_to_string(fixture("test.gq")).unwrap(),
        name: Some("get_person".to_string()),
        params: Some(json!({ "name": "Mina" })),
        branch: Some("main".to_string()),
        snapshot: None,
        settings: None,
    };
    let (read_status, read_body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/query"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&read).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(read_status, StatusCode::OK);
    assert_eq!(read_body["row_count"], 1);
    assert_eq!(read_body["rows"][0]["p.name"], "Mina");
}

#[tokio::test(flavor = "multi_thread")]
async fn query_endpoint_runs_inline_read() {
    let (_temp, app) = app_for_loaded_graph().await;

    let query = QueryRequest {
        query: fs::read_to_string(fixture("test.gq")).unwrap(),
        name: Some("get_person".to_string()),
        params: Some(json!({ "name": "Alice" })),
        branch: Some("main".to_string()),
        snapshot: None,
        settings: None,
    };
    let (status, body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/query"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&query).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["query_name"], "get_person");
    assert_eq!(body["row_count"], 1);
    assert_eq!(body["rows"][0]["p.name"], "Alice");
}

const EXPLAIN_ADULTS: &str = "explain query adults() {\n    match {\n        $p: Person\n        $p.age > 30\n    }\n    return { $p.name }\n}\n";

/// One tree of an `explain` answer, rebuilt from its pre-order rows: a node
/// is its `detail` fields plus `node`, its children the rows one level deeper
/// that follow it.
fn explain_tree(body: &Value, tree: &str) -> Value {
    fn build(rows: &[&Value], index: &mut usize, depth: i64) -> Value {
        let row = rows[*index];
        *index += 1;
        let mut node: serde_json::Map<String, Value> =
            serde_json::from_str(row["detail"].as_str().unwrap())
                .unwrap_or_else(|err| panic!("{err}: {row}"));
        node.insert("node".to_string(), row["node"].clone());
        let mut inputs = Vec::new();
        while *index < rows.len() && rows[*index]["depth"] == depth + 1 {
            inputs.push(build(rows, index, depth + 1));
        }
        node.insert("inputs".to_string(), Value::Array(inputs));
        Value::Object(node)
    }
    let rows: Vec<&Value> = body["rows"]
        .as_array()
        .unwrap_or_else(|| panic!("rows: {body}"))
        .iter()
        .filter(|row| row["tree"] == tree)
        .collect();
    assert!(!rows.is_empty(), "no `{tree}` rows: {body}");
    assert_eq!(rows[0]["depth"], 0, "{body}");
    let mut index = 0;
    let root = build(&rows, &mut index, 0);
    assert_eq!(
        index,
        rows.len(),
        "every `{tree}` row hangs off the root: {body}"
    );
    root
}

/// The `plan` rows of an `explain` answer whose `node` is `name`, as details.
fn explain_plan_rows<'a>(body: &'a Value, name: &str) -> Vec<&'a str> {
    body["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["tree"] == "plan" && row["node"] == name)
        .map(|row| {
            assert!(row.get("depth").is_none(), "{row}");
            row["detail"].as_str().unwrap()
        })
        .collect()
}

/// `explain load csv` through `POST /query`: the planner's document as explain rows (`logical`,
/// `physical`, then `plan` rows), no head moved, `branch` honored; `snapshot`, `name`, `params` meet
/// the envelope refusals; `/mutate` refuses the read; a source no base admits is denied unprobed.
#[tokio::test(flavor = "multi_thread")]
async fn query_endpoint_answers_an_explain_load_statement_as_rows() {
    let temp = init_loaded_graph().await;
    let graph = graph_path(temp.path());
    let external_dir = tempfile::tempdir().unwrap();
    let csv_path = external_dir.path().join("people.csv");
    fs::write(&csv_path, "name,age\nzed,41\n").unwrap();
    let external_base = format!("file://{}/", external_dir.path().display());
    let policy = ExternalBlobPolicy::allow(vec![
        ExternalBlobBase::new(external_base, ExternalBlobExecutionScope::EmbeddedOnly).unwrap(),
    ])
    .unwrap();
    let db = Omnigraph::open(graph.to_str().unwrap())
        .await
        .unwrap()
        .with_external_blob_policy(policy)
        .unwrap();
    let app = build_app(AppState::new(graph.to_string_lossy().to_string(), db));
    let head = main_head_commit_id(&app).await;
    let statement = format!(
        "explain load csv \"file://{}\" into node:Person mode overwrite header",
        csv_path.display()
    );

    for request in [
        json!({"query": statement}),
        json!({"query": statement, "branch": "main"}),
    ] {
        let (status, body) = json_response(&app, json_post("/query", &request)).await;
        assert_eq!(status, StatusCode::OK, "{request}: {body}");
        assert_eq!(body["query_name"], "load csv", "{body}");
        assert_eq!(body["columns"], json!(["tree", "depth", "node", "detail"]));
        assert_eq!(body["graph_commit_id"], head, "{body}");
        let physical = explain_tree(&body, "physical");
        assert_eq!(physical["node"], "FragmentWrite", "{physical}");
        assert_eq!(physical["mode"], "overwrite", "{physical}");
        assert_eq!(physical["table"], "node:Person", "{physical}");
        let validate = &physical["inputs"][0];
        assert_eq!(validate["node"], "Validate", "{physical}");
        assert_eq!(validate["inputs"][0]["node"], "CsvSource", "{physical}");
        assert_eq!(explain_tree(&body, "logical")["node"], "FragmentWrite");
        assert_eq!(explain_plan_rows(&body, "route"), ["engine"], "{body}");
        assert_eq!(explain_plan_rows(&body, "explain_version"), ["9"], "{body}");
    }
    assert_eq!(
        main_head_commit_id(&app).await,
        head,
        "an explain publishes nothing"
    );
    assert!(csv_path.exists(), "the source is only probed");

    let cases = [
        (
            "/query",
            json!({"query": statement, "snapshot": head}),
            "a branch statement names its branches itself; drop the request target",
        ),
        (
            "/query",
            json!({"query": statement, "name": "load csv"}),
            "a branch statement takes no name and no parameters",
        ),
        (
            "/query",
            json!({"query": statement, "params": {}}),
            "a branch statement takes no name and no parameters",
        ),
        (
            "/mutate",
            json!({"query": statement}),
            "statement 'explain' is a read; use POST /query",
        ),
        (
            "/mutate",
            json!({"query": statement, "branch": "main"}),
            "statement 'explain' is a read; use POST /query",
        ),
    ];
    for (path, request, expected) in cases {
        let (status, body) = json_response(&app, json_post(path, &request)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path} {request}: {body}");
        assert_eq!(body["error"], expected, "{path} {request}: {body}");
    }

    let (_denied_temp, denied_app) = app_for_loaded_graph().await;
    let (status, body) = json_response(
        &denied_app,
        json_post(
            "/query",
            &json!({"query": format!("explain {LOAD_CSV_PEOPLE}")}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("ingress is denied for this graph"),
        "{body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn query_endpoint_answers_an_explain_statement_as_rows() {
    let (_temp, app) = app_for_loaded_graph().await;

    let (status, body) = json_response(
        &app,
        json_post(
            "/query",
            &json!({"query": EXPLAIN_ADULTS, "branch": "main"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["query_name"], "adults");
    assert_eq!(body["columns"], json!(["tree", "depth", "node", "detail"]));
    assert_eq!(body["rows"][0]["tree"], "logical_initial", "{body}");
    let initial = explain_tree(&body, "logical_initial");
    assert_eq!(
        initial["inputs"][0]["node"], "Filter",
        "before the passes ran the age filter is its own node: {initial}"
    );
    assert!(
        initial["inputs"][0]["inputs"][0]["filter"].is_null(),
        "the initial scan carries no pushed filter: {initial}"
    );
    let logical = explain_tree(&body, "logical");
    assert!(logical["node"].is_string(), "{logical}");
    assert_eq!(
        logical["inputs"][0]["table"], "node:Person",
        "the logical tree scans Person: {logical}"
    );
    assert_eq!(
        logical["inputs"][0]["filter"]["reads"],
        json!([{"binding": "p", "property": "age"}]),
        "the age filter is pushed into the scan: {logical}"
    );
    assert_eq!(
        logical["inputs"][0]["filter"]["text"], "$p.age > 30",
        "the filter prints as GQ: {logical}"
    );
    assert!(
        logical["inputs"][0].get("side").is_none()
            && logical["inputs"][0].get("fragments").is_none(),
        "a query scan carries no diff-side or substrate fields: {logical}"
    );
    let physical = explain_tree(&body, "physical");
    assert!(physical["node"].is_string(), "{physical}");
    assert!(
        !explain_plan_rows(&body, "pass").is_empty(),
        "one plan row per fired pass: {body}"
    );
    assert_eq!(explain_plan_rows(&body, "route"), vec!["engine"], "{body}");
    assert!(
        explain_plan_rows(&body, "logical_hash")[0].len() == 16,
        "{body}"
    );

    let (status, body) = json_response(
        &app,
        json_post(
            "/query",
            &json!({"query": EXPLAIN_ADULTS, "name": "adults", "snapshot": "0123456789abcdef"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

    let (status, body) = json_response(
        &app,
        json_post(
            "/query",
            &json!({"query": EXPLAIN_INSERT_PERSON, "name": "insert_person"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        body["error"], "`explain` applies to a read query; 'insert_person' contains mutations",
        "{body}"
    );
}

const EXPLAIN_INSERT_PERSON: &str = "explain query insert_person($name: String, $age: I32) {\n    insert Person { name: $name, age: $age }\n}\n";

const EXPLAIN_OLDER_PAIRS: &str = "explain query older_pairs() {\n    match {\n        $a: Person\n        $b: Person\n        $a.age > $b.age\n    }\n    return { $a.name, $b.name }\n}\n";

/// The `explain` answer lists the lowered DataFusion tree after the physical
/// tree: a filter over two bindings, which no scan can take, runs in the
/// `CrossJoinExec` of the two `ScanExec` rows.
#[tokio::test(flavor = "multi_thread")]
async fn query_endpoint_explain_lists_the_lowered_datafusion_tree() {
    let (_temp, app) = app_for_loaded_graph().await;

    let (status, body) = json_response(
        &app,
        json_post(
            "/query",
            &json!({"query": EXPLAIN_OLDER_PAIRS, "branch": "main"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let rows = body["rows"].as_array().unwrap();
    let mut trees: Vec<&str> = Vec::new();
    for row in rows {
        let tree = row["tree"].as_str().unwrap();
        if trees.last() != Some(&tree) {
            trees.push(tree);
        }
    }
    assert_eq!(
        trees,
        vec![
            "logical_initial",
            "logical",
            "physical",
            "datafusion",
            "plan"
        ],
        "the four trees then the plan rows: {body}"
    );
    let datafusion: Vec<&Value> = rows
        .iter()
        .filter(|row| row["tree"] == "datafusion")
        .collect();
    assert_eq!(datafusion[0]["depth"], 0, "{body}");
    let join = datafusion
        .iter()
        .find(|row| row["node"] == "CrossJoinExec")
        .unwrap_or_else(|| panic!("a filter over two bindings runs in the CrossJoinExec: {body}"));
    let predicate = join["detail"].as_str().unwrap();
    assert!(
        predicate.contains("a.age") && predicate.contains("b.age"),
        "the predicate reads both bindings: {predicate}"
    );
    assert_eq!(
        datafusion
            .iter()
            .filter(|row| row["node"] == "ScanExec")
            .count(),
        2,
        "one ScanExec per binding: {body}"
    );
    assert!(
        !datafusion.iter().any(|row| row["node"] == "FilterExec"),
        "the join holds the filter, so no FilterExec row: {body}"
    );
    assert!(
        explain_plan_rows(&body, "datafusion").is_empty(),
        "the tree is available, so no `datafusion` plan row: {body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn query_endpoint_rejects_mutation_with_400() {
    let (_temp, app) = app_for_loaded_graph().await;

    let query = QueryRequest {
        query: MUTATION_QUERIES.to_string(),
        name: Some("insert_person".to_string()),
        params: Some(json!({ "name": "Should", "age": 1 })),
        branch: Some("main".to_string()),
        snapshot: None,
        settings: None,
    };
    let (status, body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/query"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&query).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let err = body["error"].as_str().unwrap_or_default();
    assert!(
        err.contains("contains mutations") && err.contains("POST /mutate"),
        "expected mutation-rejection message pointing at canonical /mutate, got: {err}"
    );
}

/// An empty source parses to zero declarations; the refusal names that
/// count, not "multiple queries", and names no CLI flag.
#[tokio::test(flavor = "multi_thread")]
async fn empty_source_is_refused_as_no_query_on_both_doors() {
    let (_temp, app) = app_for_loaded_graph().await;

    for path in ["/query", "/mutate"] {
        let request = json!({ "query": "" });
        let (status, body) = json_response(
            &app,
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g(path))
                .method(Method::POST)
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&request).unwrap()))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}: {body}");
        assert_eq!(
            body["error"], "query file contains no query",
            "{path}: {body}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn mutate_endpoint_runs_inline_mutation() {
    // Canonical mutation endpoint. Pairs with `/query` on the read side.
    // Mutation receipts use the canonical route.
    let (_temp, app) = app_for_loaded_graph().await;

    let request = json!({
        "query": MUTATION_QUERIES,
        "name": "insert_person",
        "params": { "name": "Mutie", "age": 30 },
        "branch": "main",
    });
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/mutate"))
                .method(Method::POST)
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&request).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    // Canonical route is NOT deprecated; no Deprecation header expected.
    assert!(
        response.headers().get("deprecation").is_none(),
        "POST /mutate must not advertise itself as deprecated"
    );
    let body_bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let body: Value = serde_json::from_slice(&body_bytes).unwrap();
    assert_eq!(body["affected_nodes"], 1);
    assert_eq!(body["query_name"], "insert_person");
    assert_eq!(body["branch"], "main");
    assert_receipt_commit_matches_get(&app, &body).await;

    let (status, no_op) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/mutate"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(
                json!({
                    "query": MUTATION_QUERIES,
                    "name": "set_age",
                    "params": { "name": "Missing", "age": 99 },
                    "branch": "main",
                })
                .to_string(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(no_op["affected_nodes"], 0);
    assert!(no_op["commit"].is_null());
}

#[tokio::test(flavor = "multi_thread")]
async fn load_endpoint_loads_into_existing_branch() {
    // The canonical bulk-load endpoint (RFC-009), with no deprecation signal.
    let (_temp, app) = app_for_loaded_graph().await;
    let request = IngestRequest {
        branch: Some("main".to_string()),
        from: None,
        mode: LoadMode::Replace,
        data: r#"{"type":"Person","data":{"name":"Loaded","age":7}}"#.to_string(),
    };
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/load"))
                .method(Method::POST)
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&request).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        response.headers().get("deprecation").is_none(),
        "POST /load must not advertise itself as deprecated"
    );
    let body_bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let body: Value = serde_json::from_slice(&body_bytes).unwrap();
    assert_eq!(body["branch"], "main");
    assert_eq!(body["nodes"][0]["name"], "Person");
    assert_eq!(body["nodes"][0]["entities_loaded"], 1);
    assert_eq!(body["total_entities"], 1);
    body["commit"]["graph_commit_id"]
        .as_str()
        .expect("effectful JSON load must return a commit receipt");
}

#[tokio::test(flavor = "multi_thread")]
async fn loads_report_unsupported_embedding_generation_without_changing_vectors() {
    use futures::FutureExt;
    use std::sync::atomic::AtomicUsize;

    const SCHEMA: &str = r#"
node Doc {
    slug: String @key
    body: String
    embedding: Vector(2)? @embed(body)
}
node RequiredDoc {
    slug: String @key
    body: String
    embedding: Vector(2) @embed(body)
}
node Plain { slug: String @key }
"#;
    // Count every provider request independently of the load response, including
    // unexpected paths. Positive controls prove that this endpoint is reachable
    // and the real embedding client is using it throughout the load matrix.
    let provider_requests = Arc::new(AtomicUsize::new(0));
    let received = Arc::clone(&provider_requests);
    let provider = axum::Router::new().fallback(move |request: Request<Body>| {
        let received = Arc::clone(&received);
        async move {
            received.fetch_add(1, Ordering::SeqCst);
            if to_bytes(request.into_body(), 4096).await.is_ok() {
                (
                    StatusCode::OK,
                    axum::Json(json!({"data": [{"index": 0, "embedding": [1.0, 0.0]}]})),
                )
            } else {
                (
                    StatusCode::PAYLOAD_TOO_LARGE,
                    axum::Json(
                        json!({"error": {"message": "provider request body exceeded test bound"}}),
                    ),
                )
            }
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let (shutdown, stopped) = tokio::sync::oneshot::channel();
    let mut provider_tasks = tokio::task::JoinSet::new();
    provider_tasks.spawn(async move {
        axum::serve(listener, provider)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
    });
    let config = omnigraph::embedding::EmbeddingConfig::from_parts(
        Some("openai-compatible"),
        Some(base_url),
        Some("diagnostics-test".to_string()),
        "diagnostics-key".to_string(),
    )
    .unwrap();
    let client = omnigraph::embedding::EmbeddingClient::new(config.clone()).unwrap();
    // Always signal and join the provider, including after an assertion panic or
    // a stalled request; dropping JoinSet aborts it if graceful shutdown stalls.
    let exercise = async {
        assert_eq!(
            client
                .embed_document_text("positive control before loads", 2)
                .await
                .unwrap(),
            vec![1.0, 0.0]
        );
        assert_eq!(provider_requests.load(Ordering::SeqCst), 1);
        for path in ["/load", "/load/ndjson"] {
            let temp = init_graph_with_schema(SCHEMA).await;
            let graph = graph_path(temp.path());
            let db = Omnigraph::open(graph.to_str().unwrap())
                .await
                .unwrap()
                .with_embedding_config(Arc::new(config.clone()));
            let app = build_app(AppState::new(graph.to_string_lossy().to_string(), db));
            let request = |data: &str| {
                if path == "/load/ndjson" {
                    Request::builder()
                        .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                        .uri(g("/load/ndjson?branch=main&mode=replace"))
                        .method(Method::POST)
                        .header("content-type", "application/x-ndjson")
                        .body(Body::from(data.to_owned()))
                        .unwrap()
                } else {
                    json_post(
                        path,
                        &json!({"branch": "main", "mode": "replace", "data": data}),
                    )
                }
            };
            let (status, body) = json_response(
            &app,
            request(concat!(
                r#"{"type":"Doc","data":{"slug":"omitted","body":"missing vector"}}"#,
                "\n",
                r#"{"type":"Doc","data":{"slug":"supplied","body":"keep vector","embedding":[0.25,0.75]}}"#,
            )),
        )
        .await;
            assert_eq!(status, StatusCode::OK, "{path}: {body}");
            assert_eq!(body["embedding_generation"], "unsupported", "{path}");

            let (status, body) = json_response(
            &app,
            json_post("/query", &json!({"query": "query docs() { match { $d: Doc } return { $d.slug, $d.embedding } order { $d.slug asc } }"})),
        )
        .await;
            assert_eq!(status, StatusCode::OK, "{path}: {body}");
            assert_eq!(
                body["rows"],
                json!([
                    {"d.slug": "omitted"},
                    {"d.slug": "supplied", "d.embedding": [0.25, 0.75]},
                ]),
                "{path}"
            );
            // JSON query projection omits null cells. Independently verify the
            // durable Arrow column so an omitted output key is not our null oracle.
            let persisted = Omnigraph::open(graph.to_str().unwrap()).await.unwrap();
            let snapshot = persisted
                .snapshot_of(ReadTarget::branch("main"))
                .await
                .unwrap();
            let batches: Vec<_> = snapshot
                .open_dataset("node:Doc")
                .await
                .unwrap()
                .scan()
                .try_into_stream()
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            assert_eq!(
                batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
                2
            );
            assert_eq!(
                batches
                    .iter()
                    .map(|batch| batch.column_by_name("embedding").unwrap().null_count())
                    .sum::<usize>(),
                1
            );

            // This is a capability diagnostic, even when every vector is supplied.
            let (status, body) = json_response(
            &app,
            request(r#"{"type":"Doc","data":{"slug":"all-supplied","body":"also keep","embedding":[1,0]}}"#),
        )
        .await;
            assert_eq!(status, StatusCode::OK, "{path}: {body}");
            assert_eq!(body["embedding_generation"], "unsupported", "{path}");

            let (status, body) = json_response(
                &app,
                request(
                    r#"{"type":"RequiredDoc","data":{"slug":"missing","body":"requires vector"}}"#,
                ),
            )
            .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path}: {body}");
            let (status, body) =
                json_response(&app, request(r#"{"type":"Plain","data":{"slug":"plain"}}"#)).await;
            assert_eq!(status, StatusCode::OK, "{path}: {body}");
            assert_eq!(
                body.get("embedding_generation"),
                Some(&Value::Null),
                "{path}"
            );
            assert_eq!(
                provider_requests.load(Ordering::SeqCst),
                1,
                "{path} must not call the embedding provider"
            );
        }
        assert_eq!(
            client
                .embed_document_text("positive control after loads", 2)
                .await
                .unwrap(),
            vec![1.0, 0.0]
        );
        assert_eq!(provider_requests.load(Ordering::SeqCst), 2);
    };
    let exercise = std::panic::AssertUnwindSafe(exercise).catch_unwind();
    let outcome = tokio::time::timeout(Duration::from_secs(10), exercise).await;
    let _ = shutdown.send(());
    tokio::time::timeout(Duration::from_secs(2), provider_tasks.join_next())
        .await
        .expect("embedding provider shutdown timed out")
        .expect("embedding provider task exists")
        .expect("embedding provider task panicked")
        .expect("embedding provider server failed");
    if let Err(panic) = outcome.expect("embedding load matrix timed out") {
        std::panic::resume_unwind(panic);
    }
    assert_eq!(provider_requests.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn raw_graph_batch_load_publishes_mixed_declarations_in_one_commit() {
    let (temp, app) = app_for_loaded_graph().await;
    let graph = graph_path(temp.path());
    let commits_before = Omnigraph::open(graph.to_str().unwrap())
        .await
        .unwrap()
        .list_commits(Some("main"))
        .await
        .unwrap()
        .len();
    let batch = concat!(
        r#"{"type":"Person","data":{"name":"Raw Ada","age":31}}"#,
        "\n",
        r#"{"type":"Company","data":{"name":"Raw Labs"}}"#,
        "\n",
        r#"{"edge":"WorksAt","from":"Raw Ada","to":"Raw Labs","data":{}}"#,
    );

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/load/ndjson?branch=main&mode=append"))
                .method(Method::POST)
                .header("content-type", "application/x-ndjson")
                .body(Body::from(batch))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let text = std::str::from_utf8(&body).unwrap();
    assert!(
        !text.contains("table_key"),
        "graph-batch responses must not expose physical table identity: {text}"
    );
    let output: LoadReportOutput = serde_json::from_slice(&body).unwrap();
    assert_eq!(output.branch, "main");
    assert_eq!(output.total_entities, 3);
    let receipt = output
        .commit
        .as_ref()
        .expect("effectful NDJSON load must return a commit receipt");
    assert!(
        receipt.graph_branch.is_none(),
        "main is represented by the absence of graph branch metadata"
    );
    assert_eq!(
        output
            .nodes
            .iter()
            .map(|entry| (entry.name.as_str(), entry.entities_loaded))
            .collect::<Vec<_>>(),
        [("Company", 1), ("Person", 1)]
    );
    assert_eq!(
        output
            .edges
            .iter()
            .map(|entry| (entry.name.as_str(), entry.entities_loaded))
            .collect::<Vec<_>>(),
        [("WorksAt", 1)]
    );

    let db = Omnigraph::open(graph.to_str().unwrap()).await.unwrap();
    assert_eq!(
        db.list_commits(Some("main")).await.unwrap().len(),
        commits_before + 1,
        "one mixed graph batch must append exactly one graph commit"
    );
    let snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    assert_eq!(
        snapshot
            .open_dataset("node:Person")
            .await
            .unwrap()
            .count_rows(None)
            .await
            .unwrap(),
        5
    );
    assert_eq!(
        snapshot
            .open_dataset("node:Company")
            .await
            .unwrap()
            .count_rows(None)
            .await
            .unwrap(),
        3
    );
    assert_eq!(
        snapshot
            .open_dataset("edge:WorksAt")
            .await
            .unwrap()
            .count_rows(None)
            .await
            .unwrap(),
        3
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn invalid_raw_graph_batch_has_no_effect() {
    let (temp, app) = app_for_loaded_graph().await;
    let graph = graph_path(temp.path());
    let db = Omnigraph::open(graph.to_str().unwrap()).await.unwrap();
    let commits_before = db.list_commits(Some("main")).await.unwrap().len();
    let rows_before = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .open_dataset("node:Person")
        .await
        .unwrap()
        .count_rows(None)
        .await
        .unwrap();
    drop(db);

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/load/ndjson?branch=main&mode=append"))
                .method(Method::POST)
                .header("content-type", "application/x-ndjson")
                .body(Body::from(concat!(
                    r#"{"type":"Person","data":{"name":"Must Not Land","age":9}}"#,
                    "\nnot-json"
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let db = Omnigraph::open(graph.to_str().unwrap()).await.unwrap();
    assert_eq!(
        db.list_commits(Some("main")).await.unwrap().len(),
        commits_before
    );
    assert_eq!(
        db.snapshot_of(ReadTarget::branch("main"))
            .await
            .unwrap()
            .open_dataset("node:Person")
            .await
            .unwrap()
            .count_rows(None)
            .await
            .unwrap(),
        rows_before
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn raw_graph_batch_requires_ndjson_and_enforces_body_cap() {
    let (_temp, app) = app_for_loaded_graph().await;
    for path in [
        "/load/ndjson?branch=main&mode=append",
        "/load/ndjson/check?branch=main&mode=append",
    ] {
        let post = || Request::post(g(path)).header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT);
        let wrong_type = post()
            .header("content-type", "application/json")
            .body(Body::from("{}"))
            .unwrap();
        let oversized = post()
            .header("content-type", "application/x-ndjson")
            .header("content-length", (32_u64 * 1024 * 1024 + 1).to_string())
            .body(Body::from("{}"))
            .unwrap();
        for (request, expected) in [
            (wrong_type, StatusCode::UNSUPPORTED_MEDIA_TYPE),
            (oversized, StatusCode::PAYLOAD_TOO_LARGE),
        ] {
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), expected, "{path}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn raw_graph_batch_policy_refusal_does_not_poll_body() {
    let (_temp, app) = app_for_loaded_graph_with_auth_tokens_and_policy(
        &[("act-bruno", "team-token")],
        INGEST_CREATE_ONLY_POLICY_YAML,
    )
    .await;
    for path in [
        "/load/ndjson?branch=main&mode=append",
        "/load/ndjson/check?branch=main&mode=append",
    ] {
        let polled = Arc::new(AtomicBool::new(false));
        let body_polled = Arc::clone(&polled);
        let body = Body::from_stream(futures::stream::once(async move {
            body_polled.store(true, Ordering::SeqCst);
            Ok::<Bytes, Infallible>(Bytes::from_static(
                br#"{"type":"Person","data":{"name":"Denied","age":1}}"#,
            ))
        }));

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                    .uri(g(path))
                    .method(Method::POST)
                    .header("authorization", "Bearer team-token")
                    .header("content-type", "application/x-ndjson")
                    .body(body)
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert!(
            !polled.load(Ordering::SeqCst),
            "Cedar refusal must happen before the NDJSON body is polled"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn query_endpoint_does_not_emit_deprecation_headers() {
    // Sanity check the inverse: the canonical `/query` endpoint must not
    // carry deprecation signaling, so SDK codegens don't propagate a
    // bogus `@deprecated` marker.
    let (_temp, app) = app_for_loaded_graph().await;

    let request = QueryRequest {
        query: fs::read_to_string(fixture("test.gq")).unwrap(),
        name: Some("get_person".to_string()),
        params: Some(json!({ "name": "Alice" })),
        branch: Some("main".to_string()),
        snapshot: None,
        settings: None,
    };
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/query"))
                .method(Method::POST)
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&request).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        response.headers().get("deprecation").is_none(),
        "POST /query is canonical and must not advertise itself as deprecated"
    );
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert!(
        body["graph_commit_id"].as_str().is_some(),
        "POST /query must expose the pinned graph-commit token used by conditional writes: {body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn query_rows_omit_null_cells() {
    let (_temp, app) = app_for_loaded_graph().await;

    let request = QueryRequest {
        query: "query knows_since() {\n    match {\n        $a: Person\n        $a $k:knows $b\n    }\n    return { $a.name, $k.since }\n}\n"
            .to_string(),
        name: Some("knows_since".to_string()),
        params: None,
        branch: Some("main".to_string()),
        snapshot: None,
        settings: None,
    };
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/query"))
                .method(Method::POST)
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&request).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body_bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let text = std::str::from_utf8(&body_bytes).unwrap();
    let body: Value = serde_json::from_slice(&body_bytes).unwrap();
    assert_eq!(body["columns"], json!(["a.name", "k.since"]), "{body}");
    assert_eq!(body["row_count"], 3, "{body}");
    assert!(
        text.contains(r#""rows":[{"a.name":""#) && !text.contains("k.since\":"),
        "a null cell's key is omitted from its row, and rows travel as the writer's bytes: {text}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn remote_branch_list_create_merge_flow_works() {
    let (_temp, app) = app_for_loaded_graph().await;

    // Native name validation is a refusal before any branch effect. Both
    // creation doors must leave admission open for the valid flow below.
    for from in [Some("main"), None] {
        let (status, _) = json_response(
            &app,
            json_post("/branches", &json!({"from": from, "name": "bad?name"})),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let (status, body) = json_response(
            &app,
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/branches"))
                .method(Method::GET)
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::OK,
            "name refusal must keep admission open"
        );
        assert_eq!(body["branches"], json!(["main"]));
    }

    let (list_status, list_body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/branches"))
            .method(Method::GET)
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(list_status, StatusCode::OK);
    assert_eq!(list_body["branches"], json!(["main"]));

    let create = BranchCreateRequest {
        from: Some("main".to_string()),
        from_commit: None,
        name: "feature".to_string(),
    };
    let (create_status, create_body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/branches"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&create).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(create_status, StatusCode::OK);
    assert_eq!(create_body["from"], "main");
    assert_eq!(create_body["name"], "feature");
    let loaded = main_head_commit_id(&app).await;
    assert_eq!(
        create_body["from_commit_id"], loaded,
        "the receipt names the head the branch starts at"
    );

    let (status, body) = json_response(
        &app,
        json_post(
            "/branches",
            &json!({"from": "main", "name": "feature/child"}),
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "a name below a live branch shares its physical path and is refused on main's rows: {body}"
    );

    let (list_status, list_body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/branches"))
            .method(Method::GET)
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(list_status, StatusCode::OK);
    assert_eq!(list_body["branches"], json!(["feature", "main"]));

    let change = ChangeRequest {
        query: MUTATION_QUERIES.to_string(),
        name: Some("insert_person".to_string()),
        params: Some(json!({ "name": "Zoe", "age": 33 })),
        branch: Some("feature".to_string()),
        from: None,
        settings: None,
    };
    let (change_status, change_body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/mutate"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&change).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(change_status, StatusCode::OK);
    assert_eq!(change_body["branch"], "feature");
    assert_eq!(change_body["affected_nodes"], 1);

    // `detailed=true` adds what `GET /commits?branch=` would otherwise be read
    // for, per branch, and says where each branch started as its create
    // receipt did; the plain listing stays names only.
    assert!(list_body.get("details").is_none(), "{list_body}");
    let (status, detailed) = get_json(&app, g("/branches?detailed=true")).await;
    assert_eq!(status, StatusCode::OK, "{detailed}");
    assert_eq!(detailed["branches"], json!(["feature", "main"]));
    let (_, main_commits) = get_json(&app, g("/commits?branch=main")).await;
    let main_head = &main_commits["commits"][0];
    let main = &detailed["details"][1];
    assert_eq!(main["name"], "main");
    assert_eq!(&main["head"], main_head);
    for absent in ["from", "from_commit_id", "created_at"] {
        assert!(main.get(absent).is_none(), "{main}");
    }
    assert_eq!(main["updated_at"], main_head["created_at"]);
    let feature = &detailed["details"][0];
    assert_eq!(feature["name"], "feature");
    assert_eq!(feature["head"], change_body["commit"]);
    assert_eq!(feature["updated_at"], change_body["commit"]["created_at"]);
    assert_eq!(feature["from"], create_body["from"]);
    assert_eq!(feature["from_commit_id"], create_body["from_commit_id"]);
    assert_eq!(feature["from_commit_id"], main_head["graph_commit_id"]);
    assert!(feature["created_at"].as_i64().unwrap() > 0, "{feature}");

    let read_main_before = QueryRequest {
        query: fs::read_to_string(fixture("test.gq")).unwrap(),
        name: Some("get_person".to_string()),
        params: Some(json!({ "name": "Zoe" })),
        branch: Some("main".to_string()),
        snapshot: None,
        settings: None,
    };
    let (read_status, read_body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/query"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&read_main_before).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(read_status, StatusCode::OK);
    assert_eq!(read_body["row_count"], 0);

    let merge = BranchMergeRequest {
        source: "feature".to_string(),
        target: Some("main".to_string()),
        delete_branch: false,
        as_commit: false,
        dry_run: false,
        settings: None,
    };
    let (merge_status, merge_body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/branches/merge"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&merge).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(merge_status, StatusCode::OK);
    assert_eq!(merge_body["source"], "feature");
    assert_eq!(merge_body["target"], "main");
    assert_eq!(merge_body["outcome"], "fast_forward");

    let read_main_after = QueryRequest {
        query: fs::read_to_string(fixture("test.gq")).unwrap(),
        name: Some("get_person".to_string()),
        params: Some(json!({ "name": "Zoe" })),
        branch: Some("main".to_string()),
        snapshot: None,
        settings: None,
    };
    let (read_status, read_body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/query"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&read_main_after).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(read_status, StatusCode::OK);
    assert_eq!(read_body["row_count"], 1);
    assert_eq!(read_body["rows"][0]["p.name"], "Zoe");

    // A branch started at the commit main held before the merge reads that
    // commit's rows, not main's head.
    let (status, body) = json_response(
        &app,
        json_post(
            "/branches",
            &json!({"from_commit": loaded, "name": "before-zoe"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["from"], "main", "the branch that wrote the commit");
    assert_eq!(body["from_commit_id"], loaded);
    let (status, body) = json_response(
        &app,
        json_post(
            "/query",
            &json!({
                "query": fs::read_to_string(fixture("test.gq")).unwrap(),
                "name": "get_person",
                "params": {"name": "Zoe"},
                "branch": "before-zoe",
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["row_count"], 0);

    // A commit id no commit has is not found, and a start is a branch or a
    // commit, never both.
    let unknown = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    let (status, body) = json_response(
        &app,
        json_post(
            "/branches",
            &json!({"from_commit": unknown, "name": "nowhere"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["error"], format!("commit '{unknown}' not found"));
    let (status, body) = json_response(
        &app,
        json_post(
            "/branches",
            &json!({"from": "main", "from_commit": loaded, "name": "both"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        body["error"],
        "request may specify from or from_commit, not both"
    );
    let (_, body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/branches"))
            .method(Method::GET)
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(
        body["branches"],
        json!(["before-zoe", "feature", "main"]),
        "refused starts create nothing"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[serial(branch_merge_pre_return)] // Shares branch deletion with the pre-tombstone failpoint test.
async fn remote_branch_delete_flow_works() {
    let (_temp, app) = app_for_loaded_graph().await;

    // A branch may carry the name of a branch action (`merge`, `diff`,
    // `merge-base`); DELETE of that name still deletes the branch.
    for name in ["feature", "merge", "diff", "merge-base"] {
        let create = BranchCreateRequest {
            from: Some("main".to_string()),
            from_commit: None,
            name: name.to_string(),
        };
        let (create_status, _) = json_response(
            &app,
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/branches"))
                .method(Method::POST)
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&create).unwrap()))
                .unwrap(),
        )
        .await;
        assert_eq!(create_status, StatusCode::OK, "{name}");

        let (delete_status, delete_body) = json_response(
            &app,
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g(&format!("/branches/{name}")))
                .method(Method::DELETE)
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(delete_status, StatusCode::OK, "{name}: {delete_body}");
        assert_eq!(delete_body["name"], name);
    }
    // Any other method and name answers 405, naming what that name serves.
    for (method, name, allow) in [
        (Method::POST, "feature", "DELETE"),
        (Method::GET, "feature", "DELETE"),
        (Method::GET, "merge", "DELETE, POST"),
        (Method::POST, "diff", "DELETE, GET, HEAD"),
        (Method::PUT, "feature", "DELETE"),
        (Method::PATCH, "merge", "DELETE, POST"),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                    .uri(g(&format!("/branches/{name}")))
                    .method(method.clone())
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::METHOD_NOT_ALLOWED,
            "{method} {name}"
        );
        assert_eq!(response.headers()["allow"], allow, "{method} {name}");
        let body: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert_eq!(
            body["code"], "method_not_allowed",
            "{method} {name}: {body}"
        );
        assert_eq!(
            body["disposition"],
            json!({"effects": "none", "action": "fix"}),
            "{method} {name}"
        );
    }

    let (list_status, list_body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/branches"))
            .method(Method::GET)
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(list_status, StatusCode::OK);
    assert_eq!(list_body["branches"], json!(["main"]));
}

#[tokio::test(flavor = "multi_thread")]
async fn branch_merge_delete_branch_retires_parent_with_live_child() {
    let (_temp, app) = app_for_loaded_graph().await;

    let create = BranchCreateRequest {
        from: Some("main".to_string()),
        from_commit: None,
        name: "feature".to_string(),
    };
    let (create_status, _) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/branches"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&create).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(create_status, StatusCode::OK);

    let change = ChangeRequest {
        query: MUTATION_QUERIES.to_string(),
        name: Some("insert_person".to_string()),
        params: Some(json!({ "name": "Zoe", "age": 33 })),
        branch: Some("feature".to_string()),
        from: None,
        settings: None,
    };
    let (change_status, _) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/mutate"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&change).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(change_status, StatusCode::OK);

    let create_child = BranchCreateRequest {
        from: Some("feature".to_string()),
        from_commit: None,
        name: "feature-child".to_string(),
    };
    let (create_child_status, _) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/branches"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&create_child).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(create_child_status, StatusCode::OK);

    let merge = BranchMergeRequest {
        source: "feature".to_string(),
        target: Some("main".to_string()),
        delete_branch: true,
        as_commit: false,
        dry_run: false,
        settings: None,
    };
    let (merge_status, merge_body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/branches/merge"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&merge).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(merge_status, StatusCode::OK);
    assert_eq!(merge_body["outcome"], "fast_forward");
    assert_receipt_commit_matches_get(&app, &merge_body).await;
    assert_eq!(merge_body["branch_deleted"], true);
    assert!(merge_body.get("branch_delete_error_details").is_none());
    assert!(merge_body.get("branch_delete_error").is_none());

    let (list_status, list_body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/branches"))
            .method(Method::GET)
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(list_status, StatusCode::OK);
    assert_eq!(list_body["branches"], json!(["feature-child", "main"]));
}

#[tokio::test(flavor = "multi_thread")]
async fn branch_merge_delete_branch_refusal_is_non_fatal() {
    let (_temp, app) = app_for_loaded_graph().await;

    let create = BranchCreateRequest {
        from: Some("main".to_string()),
        from_commit: None,
        name: "feature".to_string(),
    };
    let (create_status, _) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/branches"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&create).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(create_status, StatusCode::OK);

    let merge = BranchMergeRequest {
        source: "main".to_string(),
        target: Some("feature".to_string()),
        delete_branch: true,
        as_commit: false,
        dry_run: false,
        settings: None,
    };
    let (merge_status, merge_body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/branches/merge"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&merge).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(merge_status, StatusCode::OK);
    assert_eq!(merge_body["outcome"], "already_up_to_date");
    assert_eq!(merge_body["branch_deleted"], false);
    assert!(merge_body.get("branch_delete_error").is_none());
    assert_eq!(merge_body["commit"], Value::Null);
    assert_eq!(
        merge_body["branch_delete_error_details"]["code"],
        "bad_request"
    );
    assert!(
        merge_body["branch_delete_error_details"]["error"]
            .as_str()
            .unwrap()
            .contains("cannot delete branch 'main'")
    );

    let (list_status, list_body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/branches"))
            .method(Method::GET)
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(list_status, StatusCode::OK);
    assert_eq!(list_body["branches"], json!(["feature", "main"]));
}

#[tokio::test(flavor = "multi_thread")]
#[serial(branch_merge_pre_return)]
async fn delete_failure_preserves_receipt_and_write_capacity_under_slow_reads_issue_1774() {
    use omnigraph::seams::catalog::{BRANCH_DELETE_POST_TOMBSTONE, BRANCH_DELETE_PRE_TOMBSTONE};
    for (seam, compound, effects) in [
        (&BRANCH_DELETE_PRE_TOMBSTONE, false, "none"),
        (&BRANCH_DELETE_PRE_TOMBSTONE, true, "none"),
        (&BRANCH_DELETE_POST_TOMBSTONE, false, "partial"),
        (&BRANCH_DELETE_POST_TOMBSTONE, true, "partial"),
    ] {
        let temp = init_loaded_graph().await;
        let graph = graph_path(temp.path());
        let workload = omnigraph_server::workload::WorkloadController::with_limits(
            omnigraph_server::workload::WorkloadLimits {
                ingress_inflight_max: 1,
                ..Default::default()
            },
        );
        let state = AppState::new_with_workload(
            graph.to_string_lossy().to_string(),
            Omnigraph::open(graph.to_str().unwrap()).await.unwrap(),
            Vec::new(),
            workload.clone(),
        );
        let operations = state.operation_runtime().clone();
        let app = build_app(state);
        let (status, result) = json_response(
            &app,
            json_post("/mutate", &json!({"query": "branch create feature"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{result}");
        let (status, result) = json_response(
            &app,
            json_post(
                "/mutate",
                &json!({
                    "query": MUTATION_QUERIES, "name": "insert_person",
                    "params": {"name": "Source", "age": 31}, "branch": "feature"
                }),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{result}");
        let held_read = app
            .clone()
            .oneshot(
                Request::builder()
                    .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                    .uri(g("/snapshot"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(held_read.status(), StatusCode::OK);
        assert_eq!(operations.snapshot().active_reads, 1);
        let (status, output) = {
            let _fault = seam.fire_always();
            if compound {
                json_response(
                    &app,
                    json_post(
                        "/branches/merge",
                        &json!({"source": "feature", "delete_branch": true}),
                    ),
                )
                .await
            } else {
                json_response(
                    &app,
                    Request::builder()
                        .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                        .uri(g("/branches/feature"))
                        .method(Method::DELETE)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
            }
        };
        if compound {
            assert_eq!(status, StatusCode::OK, "{output}");
            assert_eq!(output["outcome"], "fast_forward");
            assert_eq!(output["branch_deleted"], false);
            assert_eq!(
                output["branch_delete_error_details"]["code"], "bad_request",
                "the injected seam failure is a manifest error: {output}"
            );
            assert_eq!(
                output["branch_delete_error_details"]["disposition"]["effects"], effects,
                "{output}"
            );
            assert!(
                !output["commit"]["graph_commit_id"]
                    .as_str()
                    .unwrap()
                    .is_empty()
            );
        } else {
            assert_eq!(status, StatusCode::BAD_REQUEST, "{output}");
            assert_eq!(output["disposition"]["effects"], effects, "{output}");
        }
        assert!(
            !operations.snapshot().closed,
            "a delete failure whose effects the engine names closes nothing"
        );
        assert_eq!(workload.snapshot().ingress_count, 0);
        let (status, sentinel) = json_response(
            &app,
            json_post(
                "/mutate",
                &json!({
                    "query": MUTATION_QUERIES, "name": "insert_person",
                    "params": {"name": "Sentinel", "age": 32}
                }),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{sentinel}");
        drop(held_read);
        assert!(operations.wait_logical_owners().await);
        if compound {
            assert_receipt_commit_matches_get(&app, &output).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn branch_delete_denies_without_policy_permission() {
    let (temp, app) = app_for_loaded_graph_with_auth_tokens_and_policy(
        &[("act-andrew", "token-admin"), ("act-bruno", "token-team")],
        POLICY_YAML,
    )
    .await;
    let graph = graph_path(temp.path());

    let db = Omnigraph::open(graph.to_str().unwrap()).await.unwrap();
    db.branch_create_from(ReadTarget::branch("main"), "feature")
        .await
        .unwrap();
    drop(db);

    let (status, body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/branches/feature"))
            .method(Method::DELETE)
            .header("authorization", "Bearer token-team")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("policy denied action 'branch_delete'")
    );
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn remote_read_embeds_string_nearest_queries_with_mock_runtime() {
    const EMBED_SCHEMA: &str = r#"
node Doc {
    slug: String @key
    title: String @index
    embedding: Vector(4) @index
}
"#;
    const EMBED_QUERY: &str = r#"
query vector_search_string($q: String) {
    match { $d: Doc }
    return { $d.slug, $d.title }
    order { nearest($d.embedding, $q) }
    limit 3
}
"#;

    let alpha = mock_embedding("alpha", 4);
    let beta = mock_embedding("beta", 4);
    let gamma = mock_embedding("gamma", 4);
    let data = format!(
        concat!(
            r#"{{"type":"Doc","data":{{"slug":"alpha-doc","title":"alpha guide","embedding":[{}]}}}}"#,
            "\n",
            r#"{{"type":"Doc","data":{{"slug":"beta-doc","title":"beta guide","embedding":[{}]}}}}"#,
            "\n",
            r#"{{"type":"Doc","data":{{"slug":"gamma-doc","title":"gamma handbook","embedding":[{}]}}}}"#
        ),
        format_vector(&alpha),
        format_vector(&beta),
        format_vector(&gamma),
    );

    let _guard = EnvGuard::set(&[
        ("OMNIGRAPH_EMBEDDINGS_MOCK", Some("1")),
        ("GEMINI_API_KEY", None),
    ]);
    let temp = init_graph_with_schema_and_data(EMBED_SCHEMA, &data).await;
    let graph = graph_path(temp.path());
    let state = AppState::open(graph.to_string_lossy().to_string())
        .await
        .unwrap();
    let app = build_app(state);

    let read = QueryRequest {
        query: EMBED_QUERY.to_string(),
        name: Some("vector_search_string".to_string()),
        params: Some(json!({ "q": "alpha" })),
        branch: Some("main".to_string()),
        snapshot: None,
        settings: None,
    };
    let (status, body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/query"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&read).unwrap()))
            .unwrap(),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["row_count"], 3);
    assert_eq!(body["rows"][0]["d.slug"], "alpha-doc");
    // The ranking carries no trace of the text it embedded, and no column
    // returns the distance. Three unindexed rows are scored flat.
    assert_eq!(
        body["ranking"],
        json!({
            "by": "nearest",
            "order": "ascending",
            "exhaustive": true,
            "score_columns": []
        })
    );
}

/// A ranked read's envelope reports its ranking: the fusion, the direction
/// its score orders, that two `bm25` arms score every match, and both
/// columns that read the fused score; since the object is compared whole, no
/// parameter value appears. An unranked read carries none.
#[tokio::test(flavor = "multi_thread")]
async fn query_envelope_reports_its_ranking() {
    const SCHEMA: &str = "node Doc {\n    slug: String @key\n    title: String @index\n}\n";
    const QUERIES: &str = r#"
query fused($a: String, $b: String) {
    match { $d: Doc }
    return {
        $d.slug,
        rrf(bm25($d.title, $a), bm25($d.title, $b)) as fused,
        rrf(bm25($d.title, $a), bm25($d.title, $b)) as again
    }
    order { rrf(bm25($d.title, $a), bm25($d.title, $b)) }
    limit 2
}
query unranked() {
    match { $d: Doc }
    return { $d.slug }
    order { $d.slug }
}
"#;
    let data = [
        r#"{"type":"Doc","data":{"slug":"a","title":"needle guide"}}"#,
        r#"{"type":"Doc","data":{"slug":"b","title":"needle"}}"#,
        r#"{"type":"Doc","data":{"slug":"c","title":"handbook"}}"#,
    ]
    .join("\n");
    let temp = init_graph_with_schema_and_data(SCHEMA, &data).await;
    let graph = graph_path(temp.path());
    let app = build_app(
        AppState::open(graph.to_string_lossy().to_string())
            .await
            .unwrap(),
    );

    let (status, body) = json_response(
        &app,
        json_post(
            "/query",
            &json!({
                "query": QUERIES,
                "name": "fused",
                "params": {"a": "needle", "b": "guide"}
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["ranking"],
        json!({
            "by": "rrf",
            "order": "descending",
            "exhaustive": true,
            "score_columns": ["fused", "again"]
        })
    );

    let (status, body) = json_response(
        &app,
        json_post("/query", &json!({"query": QUERIES, "name": "unranked"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body.get("ranking").is_none(), "{body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn change_long_lived_handle_refreshes_before_preparing_write() {
    // A handle that merely predates another committed write is not stale
    // authority: open_write_txn probes the manifest incarnation and prepares
    // from the fresh head. ReadSetChanged is reserved for movement *during* an
    // already-prepared attempt (covered by the concurrent test below).
    let temp = init_loaded_graph().await;
    let graph = graph_path(temp.path());

    // Build the server first, then advance the graph through another handle.
    let state = AppState::open(graph.to_string_lossy().to_string())
        .await
        .unwrap();
    let app = build_app(state);

    {
        let db = session(Omnigraph::open(graph.to_str().unwrap()).await.unwrap());
        db.mutate(
            "main",
            MUTATION_QUERIES,
            "set_age",
            &omnigraph_compiler::json_params_to_param_map(
                Some(&json!({"name": "Alice", "age": 31 })),
                &omnigraph_compiler::find_named_query(MUTATION_QUERIES, "set_age")
                    .unwrap()
                    .params,
                omnigraph_compiler::JsonParamMode::Standard,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    }

    let (status, body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/mutate"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::to_vec(&ChangeRequest {
                    query: MUTATION_QUERIES.to_string(),
                    name: Some("set_age".to_string()),
                    params: Some(json!({ "name": "Alice", "age": 33 })),
                    branch: Some("main".to_string()),
                    from: None,
                    settings: None,
                })
                .unwrap(),
            ))
            .unwrap(),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["affected_nodes"], 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn change_concurrent_inserts_same_key_serialize_without_409() {
    // RFC-022 preservation guard: concurrent retryable inserts still all
    // succeed, but not by rebasing an already-validated Lance transaction.
    // The coarse branch gate serializes effects; a waiter whose authority
    // token changed discards its complete attempt and reprepares from the
    // winner's committed branch state.
    //
    // This test spawns N concurrent /mutate inserts on a single
    // node type and asserts: every request returns 200 (no 409),
    // and the final row count equals the seed count + N (every
    // staged batch actually committed).
    let temp = init_loaded_graph().await;
    let graph = graph_path(temp.path());
    let state = AppState::open(graph.to_string_lossy().to_string())
        .await
        .unwrap();
    let app = build_app(state);

    // test.jsonl seeds 4 Persons (Alice, Bob, Charlie, Diana).
    const SEED_PERSON_ROWS: u64 = 4;
    const N: usize = 12;

    let mut handles = Vec::with_capacity(N);
    for i in 0..N {
        let app = app.clone();
        handles.push(tokio::spawn(async move {
            let body = serde_json::to_vec(&ChangeRequest {
                query: MUTATION_QUERIES.to_string(),
                name: Some("insert_person".to_string()),
                params: Some(json!({ "name": format!("racer-{i}"), "age": i as i32 })),
                branch: Some("main".to_string()),
                from: None,
                settings: None,
            })
            .unwrap();
            let req = Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/mutate"))
                .method(Method::POST)
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap();
            let response = app.oneshot(req).await.unwrap();
            response.status()
        }));
    }

    let mut statuses = Vec::with_capacity(N);
    for h in handles {
        statuses.push(h.await.unwrap());
    }

    let bad: Vec<_> = statuses
        .iter()
        .enumerate()
        .filter(|(_, s)| **s != StatusCode::OK)
        .collect();
    assert!(
        bad.is_empty(),
        "expected every concurrent insert to return 200, got non-200 for: {:?}",
        bad
    );

    // Verify the inserts actually landed. The status check above only proves
    // the publisher CAS didn't reject; the row count proves none of the
    // concurrent commits silently overwrote a peer.
    let (snapshot_status, snapshot_body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/snapshot?branch=main"))
            .method(Method::GET)
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(snapshot_status, StatusCode::OK);
    let person_rows = snapshot_body["datasets"]
        .as_array()
        .and_then(|datasets| {
            datasets.iter().find(|dataset| {
                dataset["entity_kind"].as_str() == Some("node")
                    && dataset["type_name"].as_str() == Some("Person")
            })
        })
        .and_then(|dataset| dataset["entity_count"].as_u64())
        .expect("snapshot must include Person entity_count");
    assert_eq!(
        person_rows,
        SEED_PERSON_ROWS + N as u64,
        "expected {} seeded + {} concurrent inserts = {} Person rows; got {}",
        SEED_PERSON_ROWS,
        N,
        SEED_PERSON_ROWS + N as u64,
        person_rows,
    );
}

/// The wire body fits the 1 MiB route limit; one reused parameter expands to over
/// 32 MiB of retained Arrow across two individually legal tables, so the engine's
/// operation bound makes the refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aggregate_mutation_memory_refusal_keeps_graph_and_admission_usable() {
    let temp = init_graph_with_schema_and_data(
        "node First { name: String @key payload: String }\n\
         node Second { name: String @key payload: String }",
        "",
    )
    .await;
    let graph = graph_path(temp.path());
    let state = AppState::open(graph.to_string_lossy().to_string())
        .await
        .unwrap();
    let operations = state.operation_runtime().clone();
    let app = build_app(state);
    let history = || {
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/commits"))
            .body(Body::empty())
            .unwrap()
    };
    let (_, before) = json_response(&app, history()).await;

    let mut query = String::from("query wide($payload: String) {\n");
    for table in ["First", "Second"] {
        for row in 0..32 {
            writeln!(
                query,
                "insert {table} {{ name: \"row{row}\", payload: $payload }}"
            )
            .unwrap();
        }
    }
    query.push('}');
    let request = json!({"query": query, "params": {"payload": "x".repeat(600_000)}});
    assert!(serde_json::to_vec(&request).unwrap().len() < 1024 * 1024);
    let (status, output) = json_response(&app, json_post("/mutate", &request)).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{output}");
    let error: ErrorOutput = serde_json::from_value(output).unwrap();
    let refusal = error.resource_limit.expect("engine resource refusal");
    assert_eq!(refusal.resource, "retained keyed batch bytes per operation");
    assert_eq!(refusal.limit, 32 * 1024 * 1024);
    assert!(refusal.actual > refusal.limit);
    assert_eq!(operations.snapshot().uncertain_writes, 0);
    assert!(!operations.snapshot().closed);
    let (_, after) = json_response(&app, history()).await;
    assert_eq!(after, before, "refusal must publish no graph commit");

    for table in ["First", "Second"] {
        let (status, rows) = json_response(
            &app,
            json_post(
                "/query",
                &json!({"query": format!(
                    "query rows() {{ match {{ $n: {table} }} return {{ $n.name }} }}"
                )}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{rows}");
        assert_eq!(rows["row_count"], 0);
    }
    let (status, output) = json_response(
        &app,
        json_post(
            "/mutate",
            &json!({"query":
                "query small() { insert First { name: \"ok\", payload: \"ok\" } }"
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{output}");
    assert_receipt_commit_matches_get(&app, &output).await;
}

/// Two 16 MiB ids are seeded through the engine (no route carries them); a `/mutate`
/// delete and a `/load` overwrite must each refuse the removed-id sum as a certain 413.
/// The edge type makes the overwrite's plan scan the removed ids (`removal: scan`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removed_id_memory_refusals_keep_graph_and_admission_usable() {
    let wide = "x".repeat(16 * 1024 * 1024);
    let temp = init_graph_with_schema_and_data(
        "node First { name: String @key tag: String? }\n\
         node Second { name: String @key tag: String? }\n\
         edge Link: First -> Second",
        &format!(
            "{}\n{}",
            json!({"type": "First", "data": {"name": wide}}),
            json!({"type": "Second", "data": {"name": wide}}),
        ),
    )
    .await;
    drop(wide);
    let graph = graph_path(temp.path());
    let state = AppState::open(graph.to_string_lossy().to_string())
        .await
        .unwrap();
    let operations = state.operation_runtime().clone();
    let app = build_app(state);
    let history = || {
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/commits"))
            .body(Body::empty())
            .unwrap()
    };
    let (_, before) = json_response(&app, history()).await;

    for (door, request) in [
        (
            "/mutate",
            json!({"query": "query clear() {\n\
                delete First where name != \"\"\n\
                delete Second where name != \"\"\n\
            }"}),
        ),
        (
            "/load",
            json!({
                "mode": "overwrite",
                "data": "{\"type\":\"First\",\"data\":{\"name\":\"small\"}}\n\
                         {\"type\":\"Second\",\"data\":{\"name\":\"small\"}}",
            }),
        ),
    ] {
        let (status, output) = json_response(&app, json_post(door, &request)).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{door}: {output}");
        let error: ErrorOutput = serde_json::from_value(output).unwrap();
        let refusal = error.resource_limit.expect("engine resource refusal");
        assert_eq!(
            refusal.resource, "retained removed-id bytes per operation",
            "{door}"
        );
        assert_eq!(refusal.limit, 32 * 1024 * 1024, "{door}");
        assert!(refusal.actual > refusal.limit, "{door}");
        assert_eq!(operations.snapshot().uncertain_writes, 0, "{door}");
        assert!(!operations.snapshot().closed, "{door}");
        let (_, after) = json_response(&app, history()).await;
        assert_eq!(after, before, "{door} refusal must publish no graph commit");
    }

    for table in ["First", "Second"] {
        let (status, rows) = json_response(
            &app,
            json_post(
                "/query",
                &json!({"query": format!(
                    "query rows() {{ match {{ $n: {table} }} return {{ $n.tag }} }}"
                )}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{rows}");
        assert_eq!(rows["row_count"], 1);
    }
    let (status, output) = json_response(
        &app,
        json_post(
            "/mutate",
            &json!({"query": "query small() { insert First { name: \"ok\" } }"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{output}");
    assert_receipt_commit_matches_get(&app, &output).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn change_concurrent_updates_same_key_all_commit_by_rerunning_issue_1331() {
    // A strict update overtaken before its effects reruns on the new head
    // under the writer gates, as every write does, so concurrent updates of
    // one row all commit, one after another, and none returns a 409.
    let temp = init_loaded_graph().await;
    let graph = graph_path(temp.path());
    let state = AppState::open(graph.to_string_lossy().to_string())
        .await
        .unwrap();
    let app = build_app(state);

    // Spawn N=8 concurrent UPDATE mutations on Alice (from test.jsonl, age=30 at V0)
    // writing distinct ages.
    const N: usize = 8;
    let mut handles = Vec::with_capacity(N);
    for i in 0..N {
        let app = app.clone();
        let target_age = 100 + i as i32;
        handles.push(tokio::spawn(async move {
            let body = serde_json::to_vec(&ChangeRequest {
                query: MUTATION_QUERIES.to_string(),
                name: Some("set_age".to_string()),
                params: Some(json!({ "name": "Alice", "age": target_age })),
                branch: Some("main".to_string()),
                from: None,
                settings: None,
            })
            .unwrap();
            let req = Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/mutate"))
                .method(Method::POST)
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap();
            let response = app.oneshot(req).await.unwrap();
            let status = response.status();
            let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            (status, body.to_vec())
        }));
    }

    let mut results = Vec::with_capacity(N);
    for h in handles {
        results.push(h.await.unwrap());
    }
    for (status, bytes) in &results {
        assert_eq!(
            *status,
            StatusCode::OK,
            "every overtaken update reruns and commits: {}",
            String::from_utf8_lossy(bytes)
        );
    }
    let (status, rows) = json_response(
        &app,
        json_post(
            "/query",
            &json!({"query": FIND_PERSON_GQ, "params": {"name": "Alice"}, "branch": "main"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{rows}");
    let alice_age = rows["rows"][0]["p.age"]
        .as_i64()
        .expect("Alice is still there");
    assert!(
        (100..100 + N as i64).contains(&alice_age),
        "Alice holds one of the updates' ages, got {alice_age}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn change_disjoint_table_concurrency_succeeds_under_branch_occ_gate() {
    // RFC-022 intentionally serializes effect publication per branch because
    // graph-head authority protects validation dependencies across tables.
    // Disjoint retryable inserts must nevertheless all succeed through bounded
    // full-attempt repreparation, without admission rejection or a user-visible
    // publisher conflict.
    //
    // Setup: test.jsonl seeds 4 Persons + 2 Companies. Spawn N=4 concurrent
    // /mutate inserts on `node:Person` and N=4 concurrent inserts on
    // `node:Company`. All 8 must return 200, and the post-test row counts
    // must reflect every insert.
    const PERSON_QUERY: &str = r#"
query insert_p($name: String, $age: I32) {
    insert Person { name: $name, age: $age }
}
"#;
    const COMPANY_QUERY: &str = r#"
query insert_c($name: String) {
    insert Company { name: $name }
}
"#;
    const SEED_PERSONS: u64 = 4;
    const SEED_COMPANIES: u64 = 2;
    const PER_TYPE: usize = 4;

    let temp = init_loaded_graph().await;
    let graph = graph_path(temp.path());
    let state = AppState::open(graph.to_string_lossy().to_string())
        .await
        .unwrap();
    let app = build_app(state);

    let mut handles = Vec::with_capacity(PER_TYPE * 2);
    for i in 0..PER_TYPE {
        let app_p = app.clone();
        handles.push(tokio::spawn(async move {
            let body = serde_json::to_vec(&ChangeRequest {
                query: PERSON_QUERY.to_string(),
                name: Some("insert_p".to_string()),
                params: Some(json!({ "name": format!("p-{i}"), "age": i as i32 })),
                branch: Some("main".to_string()),
                from: None,
                settings: None,
            })
            .unwrap();
            let req = Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/mutate"))
                .method(Method::POST)
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap();
            app_p.oneshot(req).await.unwrap().status()
        }));
        let app_c = app.clone();
        handles.push(tokio::spawn(async move {
            let body = serde_json::to_vec(&ChangeRequest {
                query: COMPANY_QUERY.to_string(),
                name: Some("insert_c".to_string()),
                params: Some(json!({ "name": format!("c-{i}") })),
                branch: Some("main".to_string()),
                from: None,
                settings: None,
            })
            .unwrap();
            let req = Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/mutate"))
                .method(Method::POST)
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap();
            app_c.oneshot(req).await.unwrap().status()
        }));
    }

    let mut statuses = Vec::with_capacity(PER_TYPE * 2);
    for h in handles {
        statuses.push(h.await.unwrap());
    }

    let bad: Vec<_> = statuses
        .iter()
        .enumerate()
        .filter(|(_, s)| **s != StatusCode::OK)
        .collect();
    assert!(
        bad.is_empty(),
        "expected every disjoint /mutate insert to return 200, got non-200 for: {:?}",
        bad,
    );

    // Verify both tables landed every insert.
    let (status, body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/snapshot?branch=main"))
            .method(Method::GET)
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let lookup_count = |type_name: &str| -> u64 {
        body["datasets"]
            .as_array()
            .and_then(|datasets| {
                datasets.iter().find(|dataset| {
                    dataset["entity_kind"].as_str() == Some("node")
                        && dataset["type_name"].as_str() == Some(type_name)
                })
            })
            .and_then(|dataset| dataset["entity_count"].as_u64())
            .unwrap_or_else(|| panic!("snapshot missing node type {type_name}"))
    };
    assert_eq!(
        lookup_count("Person"),
        SEED_PERSONS + PER_TYPE as u64,
        "Person row count after concurrent inserts",
    );
    assert_eq!(
        lookup_count("Company"),
        SEED_COMPANIES + PER_TYPE as u64,
        "Company row count after concurrent inserts",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ingest_per_actor_admission_cap_returns_429() {
    // Pin the admission gate on `/load`. With per-actor in-flight cap of 1
    // and 8 concurrent requests from the same actor, at least one request
    // must be rejected with HTTP 429 and `code: too_many_requests`.
    //
    // Pre-fix bug class: the admission pattern at `server_mutate`
    // (`crates/omnigraph-server/src/lib.rs:932`) was the only handler
    // that called `WorkloadController::try_admit`. A heavy actor sending
    // bulk-ingest traffic would exhaust shared engine capacity (Lance I/O
    // threads, manifest churn) without ever hitting an admission cap.
    // Pinned at the HTTP boundary so future refactors that drop the
    // try_admit call from a mutating handler turn this red.
    //
    // Post-fix invariant: `/load`, `/branches/create`, `/branches/delete`,
    // and `/branches/merge` all gate on
    // `state.workload.try_admit(&actor_arc, est_bytes)` after Cedar
    // authorization and before the engine call. Cap exhaustion surfaces as
    // 429 with `code: too_many_requests`.
    //
    // Construct the WorkloadController directly with cap=1 instead of
    // mutating `OMNIGRAPH_PER_ACTOR_INFLIGHT_MAX` via EnvGuard. Process-wide
    // env vars are visible to concurrently-running tests; the previous
    // `EnvGuard + #[serial]` pair leaked the override into any other test
    // that called `AppState::open` during the guard's window
    // (matrix CI failure on commit 99b0941). Using the explicit
    // `AppState::new_with_workload` constructor closes that bug class —
    // this test no longer mutates global state and no longer needs
    // `#[serial]`.
    let temp = init_loaded_graph().await;
    let graph = graph_path(temp.path());
    let db = Omnigraph::open(graph.to_str().unwrap()).await.unwrap();
    let workload = omnigraph_server::workload::WorkloadController::new(
        1,             // per-actor in-flight cap (the fixture under test)
        1_000_000_000, // per-actor byte budget — large so it never bottlenecks
    );
    // Install a permit-all policy alongside the bearer token so
    // /load (action=Change) passes Cedar evaluation. The test is
    // exercising the admission cap, not policy — the policy is just
    // enough to clear the State 3 path so the test reaches workload.
    let policy_path = temp.path().join("policy.yaml");
    fs::write(&policy_path, permit_all_policy_yaml(&["act-flooder"])).unwrap();
    let policy_engine =
        omnigraph_server::PolicyEngine::load_graph(&policy_path, graph.to_string_lossy().as_ref())
            .unwrap();
    let state = AppState::new_single(
        graph.to_string_lossy().to_string(),
        db,
        vec![("act-flooder".to_string(), "flooder-token".to_string())],
        Some(policy_engine),
        workload,
    );
    let app = build_app(state);
    let _temp = temp;

    // Eight concurrent ingests, all from act-flooder. Only one fits in a
    // cap=1 in-flight semaphore; the others must 429.
    const N: usize = 8;
    let barrier = Arc::new(tokio::sync::Barrier::new(N));
    let mut handles = Vec::with_capacity(N);
    for i in 0..N {
        let app = app.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            // Align the 8 tasks at the barrier so they all attempt
            // try_admit close in time.
            barrier.wait().await;

            let body = serde_json::to_vec(&IngestRequest {
                data: format!(
                    "{{\"type\":\"Person\",\"data\":{{\"name\":\"flooder-{i}\",\"age\":{i}}}}}\n"
                ),
                branch: Some("main".to_string()),
                from: Some("main".to_string()),
                mode: omnigraph::loader::LoadMode::Replace,
            })
            .unwrap();
            let req = Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/load"))
                .method(Method::POST)
                .header("authorization", "Bearer flooder-token")
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap();
            let response = app.oneshot(req).await.unwrap();
            let status = response.status();
            let headers = response.headers().clone();
            let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            (status, headers, body.to_vec())
        }));
    }

    let mut results = Vec::with_capacity(N);
    for h in handles {
        results.push(h.await.unwrap());
    }
    let statuses: Vec<StatusCode> = results.iter().map(|(s, _, _)| *s).collect();

    let too_many: Vec<usize> = statuses
        .iter()
        .enumerate()
        .filter(|(_, s)| **s == StatusCode::TOO_MANY_REQUESTS)
        .map(|(i, _)| i)
        .collect();
    assert!(
        !too_many.is_empty(),
        "expected at least one /load under cap=1 to return 429; got statuses: {:?}",
        statuses,
    );

    // Validate the structured error body for each 429 (body must carry
    // the `too_many_requests` code so clients can distinguish it from
    // generic conflicts).
    for i in &too_many {
        let body_value: Value = serde_json::from_slice(&results[*i].2).unwrap();
        let error: ErrorOutput = serde_json::from_value(body_value).unwrap();
        assert_eq!(
            error.code,
            Some(omnigraph_server::api::ErrorCode::TooManyRequests),
            "429 body must carry code=too_many_requests; idx {} got {:?}",
            i,
            error.code,
        );
    }

    // Validate the `Retry-After` header is set on every 429. Pinned by
    // the same test so a future refactor that drops the header from
    // `IntoResponse for ApiError` turns this red. The constant
    // matches `crates/omnigraph-server/src/lib.rs::ApiError::into_response`.
    for i in &too_many {
        let retry_after = results[*i]
            .1
            .get(axum::http::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        assert!(
            retry_after.is_some(),
            "429 response must include a Retry-After header; idx {} headers were: {:?}",
            i,
            results[*i].1,
        );
    }
}

/// The mutation routes take `from`: a missing branch is created from it before
/// the write, a named head covers that create, and the answer says what
/// happened. Without `from` it is a 404, and every refusal leaves no branch.
#[tokio::test(flavor = "multi_thread")]
async fn mutate_with_from_creates_a_missing_branch() {
    fn mutate_request(body: &Value, expected_commit: Option<&str>) -> Request<Body> {
        let path = if expected_commit.is_some() {
            "/mutate/if-graph-commit"
        } else {
            "/mutate"
        };
        let mut builder = Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g(path))
            .method(Method::POST)
            .header("content-type", "application/json");
        if let Some(commit_id) = expected_commit {
            builder = builder.header("omnigraph-if-graph-commit", commit_id);
        }
        builder
            .body(Body::from(serde_json::to_vec(body).unwrap()))
            .unwrap()
    }
    fn insert(name: &str, branch: &str, from: Option<&str>) -> Value {
        let mut body = json!({
            "query": MUTATION_QUERIES,
            "name": "insert_person",
            "params": { "name": name, "age": 33 },
            "branch": branch,
        });
        if let Some(from) = from {
            body["from"] = json!(from);
        }
        body
    }
    async fn main_head(app: &axum::Router) -> String {
        let (status, out) = json_response(
            app,
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/query"))
                .method(Method::POST)
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "query": FIND_PERSON_GQ,
                        "params": { "name": "Alice" },
                        "branch": "main",
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        out["graph_commit_id"].as_str().unwrap().to_string()
    }

    let (temp, app) = app_for_loaded_graph().await;

    let (status, body) =
        json_response(&app, mutate_request(&insert("Zoe", "review", None), None)).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(
        body["error"],
        "branch 'review' not found; pass `from` to create it"
    );

    let (status, body) = json_response(
        &app,
        mutate_request(&insert("Zoe", "review", Some("main")), None),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["branch"], "review");
    assert_eq!(body["branch_created"], true);
    assert_eq!(body["base_branch"], "main");

    let (status, body) = json_response(
        &app,
        mutate_request(&insert("Yan", "review", Some("main")), None),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["branch_created"], false);
    assert_eq!(body["base_branch"], "main");

    let (status, body) =
        json_response(&app, mutate_request(&insert("Xia", "review", None), None)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        (body.get("base_branch"), &body["branch_created"]),
        (Some(&Value::Null), &json!(false)),
        "a mutation's answer carries both fields when its request named no base: {body}"
    );

    let (status, body) = json_response(
        &app,
        mutate_request(&json!({ "query": "branch create b9" }), None),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        body.get("base_branch").is_none() && body.get("branch_created").is_none(),
        "a statement's answer carries neither field: {body}"
    );
    let (status, body) = json_response(
        &app,
        mutate_request(
            &json!({ "query": "branch create b10", "from": "main" }),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        body["error"],
        "a statement takes no base branch; `from` applies to a mutation declaration"
    );

    let (status, body) = json_response(
        &app,
        mutate_request(&insert("Wes", "solo", Some("solo")), None),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("cannot be its own base"),
        "{body}"
    );
    let (status, body) = json_response(
        &app,
        mutate_request(
            &json!({
                "query": "query propose($name: String, $age: I32) as commit {\n    insert Person { name: $name, age: $age }\n}",
                "params": { "name": "Vik", "age": 33 },
                "branch": "proposal",
                "from": "main",
            }),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("a base branch applies only to a mutation that publishes"),
        "{body}"
    );
    let read = |from: Option<&str>| {
        let mut body = json!({
            "query": FIND_PERSON_GQ,
            "params": { "name": "Alice" },
            "branch": "reader",
        });
        if let Some(from) = from {
            body["from"] = json!(from);
        }
        mutate_request(&body, None)
    };
    let (status, body) = json_response(&app, read(Some("main"))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("called on a read query"),
        "a read declaration is refused before its base creates a branch: {body}"
    );
    let (status, body) = json_response(&app, read(None)).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(
        body["error"], "branch 'reader' not found",
        "the hint is for a mutation, which a base would let through"
    );

    let head = main_head(&app).await;
    let (status, body) = json_response(
        &app,
        mutate_request(&insert("Uma", "cond", Some("main")), Some(&head)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["branch_created"], true);
    let (status, body) =
        json_response(&app, mutate_request(&insert("Tom", "main", None), None)).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let (status, body) = json_response(
        &app,
        mutate_request(&insert("Sam", "late", Some("main")), Some(&head)),
    )
    .await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{body}");
    assert_eq!(body["disposition"]["effects"], "none");
    let error: ErrorOutput = serde_json::from_value(body).unwrap();
    let failure = error.precondition_failure.unwrap();
    assert_eq!(
        failure.branch.as_deref(),
        Some("main"),
        "while the branch does not exist, the head compared is the base's"
    );
    assert_eq!(failure.expected, head);
    assert_eq!(
        failure.actual.as_deref(),
        Some(main_head(&app).await.as_str())
    );

    let (status, body) = json_response(
        &app,
        mutate_request(&insert("Ray", "cond", Some("main")), Some(&head)),
    )
    .await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{body}");
    let error: ErrorOutput = serde_json::from_value(body).unwrap();
    assert_eq!(
        error.precondition_failure.unwrap().branch.as_deref(),
        Some("cond"),
        "once the branch exists, the head compared is its own"
    );

    let db = Omnigraph::open(graph_path(temp.path()).to_str().unwrap())
        .await
        .unwrap();
    let mut branches = db.branch_list().await.unwrap();
    branches.sort();
    assert_eq!(branches, ["b9", "cond", "main", "review"]);
}

/// A request that names `from` needs `branch_create` from it to its branch
/// whether or not the branch exists, and the handler asks before admission:
/// with no admission slot to take, a denial is still 403.
#[tokio::test(flavor = "multi_thread")]
async fn mutate_with_from_asks_the_creation_grant_whatever_the_branch() {
    let temp = init_loaded_graph().await;
    let graph = graph_path(temp.path());
    let db = Omnigraph::open(graph.to_str().unwrap()).await.unwrap();
    db.branch_create_from(ReadTarget::branch("main"), "feature")
        .await
        .unwrap();
    let policy_path = temp.path().join("policy.yaml");
    fs::write(&policy_path, POLICY_YAML).unwrap();
    let policy =
        omnigraph_server::PolicyEngine::load_graph(&policy_path, graph.to_string_lossy().as_ref())
            .unwrap();
    let no_admission_slot = omnigraph_server::workload::WorkloadController::new(0, 1_000_000_000);
    let app = build_app(AppState::new_single(
        graph.to_string_lossy().to_string(),
        db,
        vec![("act-bruno".to_string(), "team-token".to_string())],
        Some(policy),
        no_admission_slot,
    ));
    let request = |branch: &str, from: Option<&str>| {
        let mut body = json!({
            "query": MUTATION_QUERIES,
            "name": "insert_person",
            "params": { "name": "Zoe", "age": 33 },
            "branch": branch,
        });
        if let Some(from) = from {
            body["from"] = json!(from);
        }
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/mutate"))
            .method(Method::POST)
            .header("authorization", "Bearer team-token")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&body).unwrap()))
            .unwrap()
    };

    for branch in ["feature", "fresh"] {
        let (status, body) = json_response(&app, request(branch, Some("main"))).await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "{branch}: `act-bruno` may change unprotected branches and create none: {body}"
        );
        assert_eq!(body["disposition"]["effects"], "none", "{branch}: {body}");
    }
    let (status, body) = json_response(&app, request("feature", None)).await;
    assert_eq!(
        status,
        StatusCode::TOO_MANY_REQUESTS,
        "without a base `act-bruno` may change `feature`, so the request reaches admission: {body}"
    );

    let db = Omnigraph::open(graph.to_str().unwrap()).await.unwrap();
    let mut branches = db.branch_list().await.unwrap();
    branches.sort();
    assert_eq!(branches, ["feature", "main"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn mutate_graph_commit_precondition_issue_365() {
    // GitHub #365: `Omnigraph-If-Graph-Commit: <commit_id>` makes `mutate` a
    // single-round-trip compare-and-swap. A caller that read the branch at
    // head X must be rejected atomically (412, structured
    // `precondition_failure`, zero effect) once the head has advanced past
    // X; a precondition naming the current head passes.
    fn mutate_request(body: &Value, expected_commit: Option<&str>) -> Request<Body> {
        let path = if expected_commit.is_some() {
            "/mutate/if-graph-commit"
        } else {
            "/mutate"
        };
        let mut builder = Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g(path))
            .method(Method::POST)
            .header("content-type", "application/json");
        if let Some(commit_id) = expected_commit {
            builder = builder.header("omnigraph-if-graph-commit", commit_id);
        }
        builder
            .body(Body::from(serde_json::to_vec(body).unwrap()))
            .unwrap()
    }
    async fn alice_age(app: &axum::Router) -> Value {
        let (status, out) = json_response(
            app,
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/query"))
                .method(Method::POST)
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "query": FIND_PERSON_GQ,
                        "params": { "name": "Alice" },
                        "branch": "main",
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        out["rows"][0]["p.age"].clone()
    }
    async fn head_commit_id(app: &axum::Router) -> String {
        let (status, out) = json_response(
            app,
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/commits?branch=main"))
                .method(Method::GET)
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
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

    let (_temp, app) = app_for_loaded_graph().await;
    let stale_head = head_commit_id(&app).await;

    let conditional_body = json!({
        "query": MUTATION_QUERIES,
        "name": "set_age",
        "params": { "name": "Alice", "age": 77 },
        "branch": "main",
    });
    let (status, _) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/mutate/if-graph-commit"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&conditional_body).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "the conditional capability route must require its header"
    );
    for invalid in ["W/\"weak\"", "\"quoted\"", "one,two"] {
        let (status, _) = json_response(
            &app,
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/mutate/if-graph-commit"))
                .method(Method::POST)
                .header("content-type", "application/json")
                .header("omnigraph-if-graph-commit", invalid)
                .body(Body::from(serde_json::to_vec(&conditional_body).unwrap()))
                .unwrap(),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "entity-tag/list syntax must be refused: {invalid}"
        );
    }
    let mut duplicate = Request::builder()
        .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
        .uri(g("/mutate/if-graph-commit"))
        .method(Method::POST)
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&conditional_body).unwrap()))
        .unwrap();
    duplicate.headers_mut().append(
        "omnigraph-if-graph-commit",
        HeaderValue::from_static("first"),
    );
    duplicate.headers_mut().append(
        "omnigraph-if-graph-commit",
        HeaderValue::from_static("second"),
    );
    let (status, _) = json_response(&app, duplicate).await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "duplicate graph-head preconditions must be refused"
    );
    let (status, _) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/mutate"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .header("omnigraph-if-graph-commit", &stale_head)
            .body(Body::from(serde_json::to_vec(&conditional_body).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "the ordinary mutation route must refuse an unsafe optional CAS header"
    );
    assert_eq!(alice_age(&app).await, 30, "both refusals are pre-effect");

    // Writer A claims first (plain mutate) — the head advances past the
    // commit both writers read.
    let (status, body) = json_response(
        &app,
        mutate_request(
            &json!({
                "query": MUTATION_QUERIES,
                "name": "set_age",
                "params": { "name": "Alice", "age": 31 },
                "branch": "main",
            }),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "writer A's plain mutate: {body}");

    // Writer B lost the race: its precondition names the now-stale head, so
    // the store must reject before any effect.
    let (status, body) = json_response(
        &app,
        mutate_request(
            &json!({
                "query": MUTATION_QUERIES,
                "name": "set_age",
                "params": { "name": "Alice", "age": 52 },
                "branch": "main",
            }),
            Some(&stale_head),
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::PRECONDITION_FAILED,
        "stale graph-commit precondition must be rejected with 412, got {status}: {body}"
    );
    let error: ErrorOutput = serde_json::from_value(body).unwrap();
    assert_eq!(
        error.code,
        Some(omnigraph_server::api::ErrorCode::PreconditionFailed)
    );
    let failure = error
        .precondition_failure
        .expect("412 body must carry structured precondition_failure details");
    assert_eq!(failure.expected, stale_head);
    let current_head = head_commit_id(&app).await;
    assert_eq!(failure.actual.as_deref(), Some(current_head.as_str()));
    assert!(error.read_set_conflict.is_none());

    // The rejected write had no effect: writer A's claim survives.
    assert_eq!(alice_age(&app).await, 31);

    // The read response itself carries the graph commit id of the snapshot
    // the rows came from, so the caller needs no separate id fetch.
    let (status, read_body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/query"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::to_vec(&json!({
                    "query": FIND_PERSON_GQ,
                    "params": { "name": "Alice" },
                    "branch": "main",
                }))
                .unwrap(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let welded_id = read_body["graph_commit_id"]
        .as_str()
        .expect("read response must carry the snapshot's graph_commit_id")
        .to_string();
    assert_eq!(
        welded_id, current_head,
        "the read's id must equal the branch head it was served from"
    );

    // A precondition naming the CURRENT head passes — the CAS succeeds in a
    // single round trip, using the id the read itself supplied.
    let (status, body) = json_response(
        &app,
        mutate_request(
            &json!({
                "query": MUTATION_QUERIES,
                "name": "set_age",
                "params": { "name": "Alice", "age": 33 },
                "branch": "main",
            }),
            Some(&welded_id),
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "graph-commit precondition naming the current head must pass: {body}"
    );
    assert_receipt_commit_matches_get(&app, &body).await;
    assert_eq!(alice_age(&app).await, 33);

    // A newly forked branch has no branch-owned graph-head row yet. Its read
    // response must nevertheless expose main's inherited effective head — the
    // same value the engine compares for the branch's conditional first write.
    let inherited_head = head_commit_id(&app).await;
    let create = BranchCreateRequest {
        from: Some("main".to_string()),
        from_commit: None,
        name: "fresh-cas".to_string(),
    };
    let (status, body) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/branches"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&create).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "create fresh CAS branch: {body}");

    let (status, fresh_read) = json_response(
        &app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/query"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::to_vec(&json!({
                    "query": FIND_PERSON_GQ,
                    "params": { "name": "Alice" },
                    "branch": "fresh-cas",
                }))
                .unwrap(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "read fresh CAS branch: {fresh_read}"
    );
    assert_eq!(fresh_read["graph_commit_id"], json!(inherited_head));

    let (status, body) = json_response(
        &app,
        mutate_request(
            &json!({
                "query": MUTATION_QUERIES,
                "name": "set_age",
                "params": { "name": "Alice", "age": 35 },
                "branch": "fresh-cas",
            }),
            Some(&inherited_head),
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "fresh branch must accept its read token on the first write: {body}"
    );
}

// ─── Graph diff routes ──────────────────────────────────────────────────────

/// One `insert_person` through `POST /mutate` on `branch`.
async fn insert_person_on(app: &axum::Router, branch: &str, name: &str) {
    let (status, body) = json_response(
        app,
        json_post(
            "/mutate",
            &json!({
                "query": MUTATION_QUERIES,
                "name": "insert_person",
                "params": {"name": name, "age": 30},
                "branch": branch
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

fn change_ids(page: &Value) -> Vec<(String, String)> {
    page["changes"]
        .as_array()
        .expect("a diff page lists its changes")
        .iter()
        .map(|change| {
            (
                change["id"].as_str().unwrap().to_string(),
                change["op"].as_str().unwrap().to_string(),
            )
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn diff_routes_review_a_branch_against_its_merge_base() {
    let (_temp, app) = app_for_loaded_graph().await;
    let fork = main_head_commit_id(&app).await;
    branch_one_commit_ahead(&app, "feature", "Featured").await;
    insert_person_on(&app, "feature", "Second").await;
    insert_person_on(&app, "main", "MainOnly").await;

    let (status, base) = get_json(&app, g("/branches/merge-base?source=feature")).await;
    assert_eq!(status, StatusCode::OK, "{base}");
    assert_eq!(base["source"], "feature");
    assert_eq!(base["target"], "main");
    assert_eq!(base["merge_base"]["graph_commit_id"], fork.as_str());

    // The branch form pages like any change surface; every page names the
    // base and the source head it resolved first.
    let (status, first) = get_json(&app, g("/branches/diff?source=feature&limit=1")).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["base_commit_id"], fork.as_str());
    assert_eq!(first["from_commit_id"], fork.as_str());
    assert_eq!(first["to_commit_id"], base["source_commit_id"]);
    assert!(first.get("cause").is_none(), "a diff carries no cause");
    let token = first["next_page_token"]
        .as_str()
        .expect("two changes, pages of one");
    insert_person_on(&app, "feature", "Late").await;
    let (status, second) = get_json(
        &app,
        g(&format!(
            "/branches/diff?source=feature&target=main&limit=1&page_token={token}"
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(second["to_commit_id"], first["to_commit_id"]);
    let mut reviewed = change_ids(&first);
    reviewed.extend(change_ids(&second));
    assert!(second["next_page_token"].is_null());
    assert_eq!(
        reviewed,
        vec![
            ("Featured".to_string(), "insert".to_string()),
            ("Second".to_string(), "insert".to_string()),
        ]
    );

    // The two-point form compares the heads, so main's own insert reads as a
    // delete; a commit id names a side as well as a branch does.
    let (status, heads) = get_json(&app, g("/diff?from=main&to=feature")).await;
    assert_eq!(status, StatusCode::OK, "{heads}");
    assert!(
        change_ids(&heads).contains(&("MainOnly".to_string(), "delete".to_string())),
        "{heads}"
    );
    let (status, since_fork) = get_json(&app, g(&format!("/diff?from={fork}&to=main"))).await;
    assert_eq!(status, StatusCode::OK, "{since_fork}");
    assert_eq!(
        change_ids(&since_fork),
        vec![("MainOnly".to_string(), "insert".to_string())]
    );

    // The branch control reads answer the same through `POST /query`, as
    // rows; a diff's commits and its continuation token travel in `page`.
    let (_, base) = get_json(&app, g("/branches/merge-base?source=feature")).await;
    let (status, base_rows) = query_statement(&app, "branch merge-base feature").await;
    assert_eq!(status, StatusCode::OK, "{base_rows}");
    assert_eq!(base_rows["query_name"], "branch merge-base");
    assert_eq!(
        base_rows["rows"],
        json!([{
            "source": "feature",
            "target": "main",
            "source_commit_id": base["source_commit_id"],
            "target_commit_id": base["target_commit_id"],
            "merge_base_commit_id": fork,
        }])
    );
    let row_ids = |answer: &Value| {
        answer["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                (
                    row["id"].as_str().unwrap().to_string(),
                    row["op"].as_str().unwrap().to_string(),
                )
            })
            .collect::<Vec<_>>()
    };
    let (_, review) = get_json(&app, g("/branches/diff?source=feature")).await;
    let (status, first_rows) = query_statement(&app, "branch diff feature limit 1").await;
    assert_eq!(status, StatusCode::OK, "{first_rows}");
    assert_eq!(
        first_rows["columns"],
        json!(["kind", "type", "id", "op", "before", "after"])
    );
    assert_eq!(first_rows["page"]["base_commit_id"], fork.as_str());
    assert_eq!(first_rows["page"]["to_commit_id"], review["to_commit_id"]);
    assert_eq!(first_rows["rows"][0]["type"], "Person");
    let mut statement_review = row_ids(&first_rows);
    let mut token = first_rows["page"]["next_page_token"]
        .as_str()
        .expect("several changes, pages of one")
        .to_string();
    loop {
        let (status, page) = query_statement(
            &app,
            &format!(r#"branch diff feature into main after page "{token}" limit 1"#),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{page}");
        assert_eq!(page["page"]["to_commit_id"], review["to_commit_id"]);
        statement_review.extend(row_ids(&page));
        match page["page"]["next_page_token"].as_str() {
            Some(next) => token = next.to_string(),
            None => break,
        }
    }
    assert_eq!(statement_review, change_ids(&review));
    let (status, head_rows) = query_statement(&app, "branch diff main to feature").await;
    assert_eq!(status, StatusCode::OK, "{head_rows}");
    assert_eq!(row_ids(&head_rows), change_ids(&heads));
    let (status, dry) = query_statement(&app, "branch merge feature dry run").await;
    assert_eq!(status, StatusCode::OK, "{dry}");
    assert_eq!(
        dry["rows"],
        json!([{"source": "feature", "target": "main", "outcome": "merged"}])
    );
    assert_eq!(main_head_commit_id(&app).await, since_fork["to_commit_id"]);

    // A control read is refused at the write door, under its own name.
    for statement in [
        "branch diff feature",
        "branch merge-base feature",
        "branch merge feature dry run",
    ] {
        let (status, body) =
            json_response(&app, json_post("/mutate", &json!({"query": statement}))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{statement}: {body}");
        let name = statement.split(" feature").next().unwrap();
        let name = if statement.ends_with("dry run") {
            "branch merge dry run"
        } else {
            name
        };
        assert!(
            body["error"]
                .as_str()
                .unwrap()
                .contains(&format!("'{name}' is a read")),
            "{statement}: {body}"
        );
    }
}

/// The route the change intervals of one served call took, read through the
/// engine's request probes: (row identity, exact merge).
async fn change_routes_taken<F: std::future::Future>(op: F) -> (F::Output, (u64, u64)) {
    use omnigraph::instrumentation::{QueryIoProbes, with_query_io_probes};
    let probes = QueryIoProbes::default();
    let row_identity = Arc::clone(&probes.change_intervals_row_identity);
    let exact_merge = Arc::clone(&probes.change_intervals_exact_merge);
    let out = with_query_io_probes(probes, Box::pin(op)).await;
    (
        out,
        (
            row_identity.load(Ordering::Relaxed),
            exact_merge.load(Ordering::Relaxed),
        ),
    )
}

/// `OMNIGRAPH_CHANGE_LINEAGE` is the process default every change route runs
/// under, and the query route's `settings` field selects over it for the
/// `branch diff` statement.
#[tokio::test(flavor = "multi_thread")]
async fn changes_routes_run_under_the_process_change_lineage() {
    let (settings, sources) = omnigraph::settings::from_env_with(|variable| {
        (variable == "OMNIGRAPH_CHANGE_LINEAGE").then(|| "off".to_string())
    })
    .unwrap();
    let (_temp, app) =
        app_for_loaded_graph_with_process_defaults(ProcessDefaults { settings, sources }).await;
    let fork = main_head_commit_id(&app).await;
    branch_one_commit_ahead(&app, "feature", "Featured").await;
    insert_person_on(&app, "feature", "Second").await;
    insert_person_on(&app, "main", "First").await;
    insert_person_on(&app, "main", "Later").await;

    let two_commits = format!("/diff?from={fork}&to=main");
    let ((status, page), routes) = change_routes_taken(get_json(&app, g(&two_commits))).await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(
        change_ids(&page),
        vec![
            ("First".to_string(), "insert".to_string()),
            ("Later".to_string(), "insert".to_string()),
        ]
    );
    assert_eq!(
        routes,
        (0, 1),
        "`off` from the environment takes the exact merge on GET /diff"
    );
    let ((status, page), routes) =
        change_routes_taken(get_json(&app, g("/branches/diff?source=feature"))).await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(routes, (0, 1), "and on GET /branches/diff");
    let ((status, rows), routes) =
        change_routes_taken(query_statement(&app, "branch diff feature")).await;
    assert_eq!(status, StatusCode::OK, "{rows}");
    assert_eq!(routes, (0, 1), "and on the `branch diff` statement");

    let ((status, rows), routes) = change_routes_taken(json_response(
        &app,
        json_post(
            "/query",
            &json!({"query": "branch diff feature", "settings": {"change_lineage": "on"}}),
        ),
    ))
    .await;
    assert_eq!(status, StatusCode::OK, "{rows}");
    assert_eq!(
        routes,
        (1, 0),
        "the request's `change_lineage` selects over the process default"
    );

    let (_temp, app) = app_for_loaded_graph().await;
    let fork = main_head_commit_id(&app).await;
    insert_person_on(&app, "main", "First").await;
    insert_person_on(&app, "main", "Later").await;
    let ((status, page), routes) =
        change_routes_taken(get_json(&app, g(&format!("/diff?from={fork}&to=main")))).await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(
        routes,
        (1, 0),
        "the definition's default pairs the two-commit window's rows by identity"
    );
}

/// One statement at the read door, sent bare.
async fn query_statement(app: &axum::Router, statement: &str) -> (StatusCode, Value) {
    json_response(
        app,
        json_post(
            "/query",
            &json!({"query": statement, "name": null, "params": null, "branch": null, "snapshot": null}),
        ),
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn diff_routes_refuse_malformed_and_unknown_sides() {
    let (_temp, app) = app_for_loaded_graph().await;
    for (uri, status, needle) in [
        (
            "/diff?from=main",
            StatusCode::BAD_REQUEST,
            "query parameter 'to' is required",
        ),
        (
            "/diff?from=main&to=main&branch=main",
            StatusCode::BAD_REQUEST,
            "unknown query parameter 'branch'",
        ),
        (
            "/diff?from=main&to=main&limit=0",
            StatusCode::BAD_REQUEST,
            "greater than zero",
        ),
        (
            "/diff?from=main&to=nowhere",
            StatusCode::NOT_FOUND,
            "'nowhere' names no branch and no commit",
        ),
        (
            "/branches/diff?target=main",
            StatusCode::BAD_REQUEST,
            "query parameter 'source' is required",
        ),
        (
            "/branches/diff?source=nowhere",
            StatusCode::NOT_FOUND,
            "branch 'nowhere' not found",
        ),
        (
            "/branches/merge-base?source=feature&limit=1",
            StatusCode::BAD_REQUEST,
            "unknown query parameter 'limit'",
        ),
    ] {
        let (got, body) = get_json(&app, g(uri)).await;
        assert_eq!(got, status, "{uri}: {body}");
        assert!(
            body["error"].as_str().unwrap_or_default().contains(needle),
            "{uri}: {body}"
        );
    }
}

/// Ignoring an input here can turn a dry run into a merge or direct a
/// request to main. The probe branch has a commit that would fast-forward main.
// contract: E4, E7, merge.changes, branch.changes
#[tokio::test(flavor = "multi_thread")]
async fn misspelled_or_misplaced_branch_options_have_no_effect_issue_528() {
    let graph = matrix::Harness::new().await;
    let app = &graph.app;
    branch_one_commit_ahead(app, "probe", "Featured").await;
    let (status, before) = get_json(app, g("/branches?detailed=true")).await;
    assert_eq!(status, StatusCode::OK, "{before}");
    let row = r#"{"type":"Person","data":{"name":"Unexpected","age":30}}"#;
    for request in [
        json_post(
            "/branches/merge",
            &json!({"source": "probe", "dryRun": true}),
        ),
        json_post(
            "/branches/merge",
            &json!({"source": "probe", "targetBranch": "other"}),
        ),
        json_post(
            "/branches",
            &json!({"name": "child", "fromBranch": "probe"}),
        ),
        json_post(
            "/load",
            &json!({"data": row, "mode": "append", "branchh": "probe"}),
        ),
        json_post(
            "/load?branch=probe",
            &json!({"data": row, "mode": "append"}),
        ),
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/load/ndjson?branchh=probe&mode=append"))
            .method(Method::POST)
            .header("content-type", "application/x-ndjson")
            .body(Body::from(row))
            .unwrap(),
        json_post("/changes/baseline", &json!({"branchh": "probe"})),
        bodiless(Method::GET, "/snapshot?branchh=probe"),
        bodiless(Method::GET, "/branches?branchh=probe"),
    ] {
        let uri = request.uri().clone();
        let (status, body) = json_response(app, request).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
        assert_eq!(body["code"], "bad_request", "{uri}: {body}");
        assert_eq!(
            body["disposition"],
            json!({"effects": "none", "action": "fix"}),
            "{uri}: {body}"
        );
    }
    let (status, after) = get_json(app, g("/branches?detailed=true")).await;
    assert_eq!(status, StatusCode::OK, "{after}");
    assert_eq!(after, before, "branch names and both heads must stay put");
    assert!(!graph.person_exists("main", "Featured").await);
    for branch in ["main", "probe"] {
        assert!(!graph.person_exists(branch, "Unexpected").await, "{branch}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn merge_dry_run_answers_the_merge_without_writing() {
    let (_temp, app) = app_for_loaded_graph().await;
    branch_one_commit_ahead(&app, "feature", "Featured").await;
    let head = main_head_commit_id(&app).await;
    let (status, body) = json_response(
        &app,
        json_post(
            "/branches/merge",
            &json!({"source": "feature", "target": "main", "dry_run": true}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["outcome"], "fast_forward");
    assert!(body["commit"].is_null(), "{body}");
    assert_eq!(body["dry_run"], true);
    assert_eq!(
        main_head_commit_id(&app).await,
        head,
        "a dry run moves nothing"
    );

    let (status, body) = json_response(
        &app,
        json_post(
            "/branches/merge",
            &json!({"source": "feature", "dry_run": true, "as_commit": true}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("a dry run writes nothing")
    );

    // The real merge after the dry run answers the outcome the dry run did.
    let (status, body) = json_response(
        &app,
        json_post("/branches/merge", &json!({"source": "feature"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["outcome"], "fast_forward");
    assert!(
        body.get("dry_run").is_none(),
        "a merge omits the dry-run flag"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn merge_dry_run_conflict_matches_the_merge_409() {
    let temp = divergent_alice_graph().await;
    let graph = graph_path(temp.path());
    let app = build_app(
        AppState::open(graph.to_string_lossy().to_string())
            .await
            .unwrap(),
    );
    let mut bodies = Vec::new();
    for dry_run in [true, false] {
        let (status, body) = json_response(
            &app,
            json_post(
                "/branches/merge",
                &json!({"source": "feature", "target": "main", "dry_run": dry_run}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        bodies.push(body);
    }
    assert_eq!(bodies[0]["merge_conflicts"], bodies[1]["merge_conflicts"]);
    assert_eq!(bodies[0]["error"], bodies[1]["error"]);
}

// ─── Commit entity changes route ────────────────────────────────────────────

async fn load_commit(app: &axum::Router, ndjson: &str) -> String {
    let request = IngestRequest {
        branch: Some("main".to_string()),
        from: None,
        mode: LoadMode::Replace,
        data: ndjson.to_string(),
    };
    let (status, body) = json_response(
        app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(g("/load"))
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&request).unwrap()))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    body["commit"]["graph_commit_id"]
        .as_str()
        .expect("an effectful load returns its commit")
        .to_string()
}

async fn get_json(app: &axum::Router, uri: String) -> (StatusCode, Value) {
    json_response(
        app,
        Request::builder()
            .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
            .uri(uri)
            .method(Method::GET)
            .body(Body::empty())
            .unwrap(),
    )
    .await
}

/// Consume leased frames like an HTTP client. Collecting Bytes handles
/// until EOF would keep every frame credit and prevent forward progress.
async fn change_bytes(app: &axum::Router, uri: String) -> Vec<u8> {
    let request = Request::builder()
        .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
        .uri(uri)
        .body(Body::empty())
        .unwrap();
    change_response_bytes(app, request).await
}

async fn change_response_bytes(app: &axum::Router, request: Request<Body>) -> Vec<u8> {
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "application/json");
    let mut stream = response.into_body().into_data_stream();
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.try_next().await.unwrap() {
        assert!(!chunk.is_empty() && chunk.len() <= omnigraph::db::EXPORT_CHUNK_MAX_BYTES);
        bytes.extend_from_slice(&chunk);
    }
    bytes
}

/// Compare the exact HTTP representation with the collecting DTOs. Neither
/// page boundaries nor empty blocks may depend on the chunk writer.
#[tokio::test(flavor = "multi_thread")]
async fn commit_changes_and_change_feed_stream_the_collecting_dtos() {
    use omnigraph::changes::{ChangeFeedPosition, ChangeFeedRequest, ChangeFeedScope};
    use omnigraph::db::EXPORT_CHUNK_MAX_BYTES;
    use omnigraph_server::api;

    let rows = |size, payload: Option<&str>| {
        let key = "base64:\"[]\nλ";
        [
            json!({"type":"Document","data":{"title":key,"content":repeated_zero_blob_input(size)}}),
            json!({"type":"Document","data":{"title":"peer"}}),
            json!({"edge":"Attachment","id":"attachment-1","from":key,"to":"peer","data":{"payload":payload}}),
        ].map(|v|v.to_string()).join("\n")
    };
    let n = 4 * 1024 * 1024;
    let (temp, app) = app_for_blob_http_data(&rows(n + 1, None)).await;
    let (status, branch) = json_response(
        &app,
        json_post("/mutate", &json!({"query":"branch create frozen"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{branch}");
    let origin = main_head_commit_id(&app).await;
    let (status, start) = get_json(&app, g("/changes?start=now")).await;
    assert_eq!(status, StatusCode::OK);
    let commit = load_commit(&app, &rows(n + 3, Some("base64:"))).await;
    let db = Omnigraph::open(graph_path(temp.path()).to_str().unwrap())
        .await
        .unwrap();
    let scope = ChangeFeedScope::default();
    let lineage = SessionSettings::default().change_lineage();

    // Refusing the very first chunk must stop the writer. Reselect the
    // same page with its original request before trying again.
    let mut calls = 0;
    let failure = api::write_commit_changes(
        db.prepare_commit_changes(&commit, &scope, None, Some(1), None, lineage)
            .await
            .unwrap(),
        |chunk| {
            calls += 1;
            assert_eq!(chunk.len(), EXPORT_CHUNK_MAX_BYTES);
            std::future::ready(Err(omnigraph::error::OmniError::Io(std::io::Error::other(
                "cancel",
            ))))
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(failure, omnigraph::error::OmniError::Io(_)));
    assert_eq!(calls, 1);

    let mut token = None;
    let mut position = ChangeFeedPosition::Cursor(start["cursor"].as_str().unwrap().to_owned());
    for first in [true, false] {
        let mut bytes = Vec::new();
        let mut emit = |chunk: Vec<u8>| {
            assert!(!chunk.is_empty() && chunk.capacity() <= EXPORT_CHUNK_MAX_BYTES);
            bytes.extend_from_slice(&chunk);
            std::future::ready(Ok(()))
        };
        let page = db
            .commit_changes_page(&commit, &scope, token.as_deref(), Some(1), None)
            .await
            .unwrap();
        let expected = api::commit_changes_output(&page);
        assert_eq!(expected.changes.len(), 1);
        assert_eq!(expected.next_page_token.is_some(), first);
        api::write_commit_changes(
            db.prepare_commit_changes(&commit, &scope, token.as_deref(), Some(1), None, lineage)
                .await
                .unwrap(),
            &mut emit,
        )
        .await
        .unwrap();
        assert_eq!(bytes.len() > 8 * 1024 * 1024, first);
        assert!(bytes == serde_json::to_vec(&expected).unwrap());
        let suffix = token
            .as_ref()
            .map(|t| format!("&page_token={t}"))
            .unwrap_or_default();
        assert!(
            bytes
                == change_bytes(
                    &app,
                    g(&format!("/commits/{commit}/changes?limit=1{suffix}"))
                )
                .await
        );
        token = expected.next_page_token;

        let request = ChangeFeedRequest {
            branch: Some("main".into()),
            position: position.clone(),
            scope: scope.clone(),
            max_changes: Some(1),
            max_bytes: None,
            max_commits: None,
        };
        let expected =
            api::change_feed_output(&db.poll_change_feed(request.clone()).await.unwrap());
        assert_eq!(expected.next_page_token.is_some(), first);
        assert_eq!(expected.cursor.is_some(), !first);
        let selected = db
            .prepare_change_feed(request, &mut |_| true, lineage)
            .await
            .unwrap();
        bytes.clear();
        api::write_change_feed(selected, |chunk| {
            assert!(!chunk.is_empty() && chunk.capacity() <= EXPORT_CHUNK_MAX_BYTES);
            bytes.extend_from_slice(&chunk);
            std::future::ready(Ok(()))
        })
        .await
        .unwrap();
        assert!(bytes == serde_json::to_vec(&expected).unwrap());
        let start = match &position {
            ChangeFeedPosition::Cursor(t) => format!("cursor={t}"),
            ChangeFeedPosition::PageToken(t) => format!("page_token={t}"),
            _ => unreachable!(),
        };
        assert!(bytes == change_bytes(&app, g(&format!("/changes?limit=1&{start}"))).await);
        if let Some(next) = expected.next_page_token {
            position = ChangeFeedPosition::PageToken(next);
        }
    }
    use omnigraph::changes::{GraphDiffRequest, GraphDiffSides};
    for (route, statement, sides) in [
        (
            format!("/diff?from={origin}&to=main"),
            format!(r#"branch diff "{origin}" to main"#),
            GraphDiffSides::Between {
                from: origin.clone(),
                to: "main".into(),
            },
        ),
        (
            "/branches/diff?source=main&target=frozen".to_owned(),
            "branch diff main into frozen".to_owned(),
            GraphDiffSides::Branch {
                source: "main".into(),
                target: "frozen".into(),
            },
        ),
    ] {
        let mut request = GraphDiffRequest {
            sides,
            scope: scope.clone(),
            max_changes: Some(1),
            page_token: None,
            max_bytes: None,
        };
        for first in [true, false] {
            let diff = db.diff_page(&request).await.unwrap();
            let expected = api::diff_output(&diff);
            assert_eq!(expected.to_commit_id, commit);
            assert_eq!(expected.from_commit_id, origin);
            assert_eq!(expected.changes.len(), 1);
            assert_eq!(expected.next_page_token.is_some(), first);
            let expected_bytes = serde_json::to_vec(&expected).unwrap();
            assert_eq!(expected_bytes.len() > 8 * 1024 * 1024, first);
            let plan = db.prepare_diff_page(&request, None, lineage).await.unwrap();
            assert_eq!(plan.has_deferred_images(), first);
            let mut wire = Vec::new();
            api::write_diff(plan, |chunk| {
                assert!(!chunk.is_empty() && chunk.capacity() <= EXPORT_CHUNK_MAX_BYTES);
                wire.extend_from_slice(&chunk);
                std::future::ready(Ok(()))
            })
            .await
            .unwrap();
            assert!(wire == expected_bytes);
            let suffix = request
                .page_token
                .as_ref()
                .map(|t| format!("&page_token={t}"))
                .unwrap_or_default();
            assert!(
                change_bytes(&app, g(&format!("{route}&limit=1{suffix}"))).await == expected_bytes
            );
            let after = request
                .page_token
                .as_ref()
                .map(|t| format!(r#" after page "{t}""#))
                .unwrap_or_default();
            let query = format!("{statement}{after} limit 1");
            let http =
                change_response_bytes(&app, json_post("/query", &json!({"query":query}))).await;
            let rows = api::branch_diff_read_output(&diff).unwrap();
            assert!(http == serde_json::to_vec(&rows).unwrap(), "{query}");
            request.page_token = expected.next_page_token;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn commit_changes_pages_are_ordered_with_cause_once() {
    let (_temp, app) = app_for_loaded_graph().await;
    let commit_id = load_commit(
        &app,
        concat!(
            r#"{"type":"Person","data":{"name":"Loaded C","age":7}}"#,
            "\n",
            r#"{"type":"Person","data":{"name":"Loaded A","age":5}}"#,
            "\n",
            r#"{"type":"Person","data":{"name":"Loaded B","age":6}}"#,
        ),
    )
    .await;

    let (status, first) = get_json(&app, g(&format!("/commits/{commit_id}/changes?limit=2"))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(first["cause"]["graph_commit_id"], commit_id.as_str());
    assert_eq!(first["cause"]["authored_branch"], "main");
    assert_eq!(first["changes"][0]["id"], "Loaded A");
    assert_eq!(first["changes"][0]["op"], "insert");
    assert_eq!(first["changes"][0]["kind"], "node");
    assert_eq!(first["changes"][0]["type"]["name"], "Person");
    assert!(
        first["changes"][0]["type"]["id"].is_string(),
        "opaque graph type identity rides every change"
    );
    assert_eq!(first["changes"][1]["id"], "Loaded B");
    let token = first["next_page_token"]
        .as_str()
        .expect("a truncated block continues by page token");

    let (status, second) = get_json(
        &app,
        g(&format!(
            "/commits/{commit_id}/changes?limit=2&page_token={token}"
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(second["changes"][0]["id"], "Loaded C");
    assert!(second["next_page_token"].is_null());
}

#[tokio::test(flavor = "multi_thread")]
async fn commit_list_pages_answer_for_the_head_their_first_page_named() {
    let (_temp, app) = app_for_loaded_graph().await;
    let person = |name: &str| format!(r#"{{"type":"Person","data":{{"name":"{name}","age":1}}}}"#);
    for name in ["Page A", "Page B", "Page C"] {
        load_commit(&app, &person(name)).await;
    }
    let (status, whole) = get_json(&app, g("/commits")).await;
    assert_eq!(status, StatusCode::OK, "{whole}");
    assert!(
        whole.get("head_commit_id").is_none() && whole.get("next_page_token").is_none(),
        "an unpaged listing keeps its shape: {whole}"
    );
    let whole = whole["commits"].as_array().unwrap().clone();
    assert!(whole.len() > 4, "test setup: several pages of two");

    let (status, first) = get_json(&app, g("/commits?branch=main&limit=2")).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["head_commit_id"], whole[0]["graph_commit_id"]);
    assert_eq!(first["commits"], json!(whole[..2]));
    let token = first["next_page_token"]
        .as_str()
        .expect("a first page of two continues")
        .to_string();

    load_commit(&app, &person("Page D")).await;
    let mut paged = first["commits"].as_array().unwrap().clone();
    let mut next = Some(token.clone());
    while let Some(token) = next {
        let (status, page) =
            get_json(&app, g(&format!("/commits?limit=2&page_token={token}"))).await;
        assert_eq!(status, StatusCode::OK, "{page}");
        assert_eq!(page["head_commit_id"], first["head_commit_id"], "{page}");
        paged.extend(page["commits"].as_array().unwrap().iter().cloned());
        next = page["next_page_token"].as_str().map(str::to_string);
    }
    assert_eq!(
        paged, whole,
        "later pages answer for the head the first page named"
    );
    let (status, rest) = get_json(&app, g(&format!("/commits?page_token={token}"))).await;
    assert_eq!(status, StatusCode::OK, "{rest}");
    assert_eq!(
        rest["commits"],
        json!(whole[2..]),
        "100 commits per page by default"
    );
    assert!(rest.get("next_page_token").is_none(), "{rest}");

    for (uri, expected) in [
        (
            format!("/commits?branch=feature&page_token={token}"),
            StatusCode::BAD_REQUEST,
        ),
        (
            "/commits?page_token=not-a-token".to_string(),
            StatusCode::BAD_REQUEST,
        ),
        ("/commits?limit=0".to_string(), StatusCode::BAD_REQUEST),
        (
            "/commits?limit=2&listing=unpublished".to_string(),
            StatusCode::BAD_REQUEST,
        ),
        (
            format!("/commits?page_token={token}&listing=unattached"),
            StatusCode::BAD_REQUEST,
        ),
        (
            "/commits?limit=1001".to_string(),
            StatusCode::PAYLOAD_TOO_LARGE,
        ),
    ] {
        let (status, body) = get_json(&app, g(&uri)).await;
        assert_eq!(status, expected, "{uri}: {body}");
    }
    let (_, body) = get_json(&app, g("/commits?page_token=not-a-token")).await;
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .starts_with("change cursor rejected: "),
        "a rejected page token keeps the continuation prefix: {body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn commit_changes_images_follow_op_shape() {
    let (_temp, app) = app_for_loaded_graph().await;
    load_commit(&app, r#"{"type":"Person","data":{"name":"Shape","age":1}}"#).await;
    let update_commit =
        load_commit(&app, r#"{"type":"Person","data":{"name":"Shape","age":2}}"#).await;

    let (status, page) = get_json(&app, g(&format!("/commits/{update_commit}/changes"))).await;
    assert_eq!(status, StatusCode::OK);
    let change = &page["changes"][0];
    assert_eq!(change["op"], "update");
    assert_eq!(change["before"]["properties"]["age"], 1);
    assert_eq!(change["after"]["properties"]["age"], 2);
    // Edge images carry endpoints inside each image.
    let edge_commit = load_commit(
        &app,
        concat!(
            r#"{"type":"Person","data":{"name":"Shape2","age":1}}"#,
            "\n",
            r#"{"edge":"Knows","from":"Shape","to":"Shape2"}"#,
        ),
    )
    .await;
    let (status, page) = get_json(&app, g(&format!("/commits/{edge_commit}/changes"))).await;
    assert_eq!(status, StatusCode::OK);
    let edge = page["changes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|change| change["kind"] == "edge")
        .expect("the edge insert surfaces");
    assert_eq!(edge["op"], "insert");
    assert_eq!(edge["after"]["endpoints"]["from"], "Shape");
    assert_eq!(edge["after"]["endpoints"]["to"], "Shape2");
    assert!(edge["before"].is_null());
}

#[tokio::test(flavor = "multi_thread")]
async fn commit_changes_filters_are_repeatable_and_strict() {
    let (_temp, app) = app_for_loaded_graph().await;
    let commit_id = load_commit(
        &app,
        concat!(
            r#"{"type":"Person","data":{"name":"F1","age":1}}"#,
            "\n",
            r#"{"edge":"Knows","from":"F1","to":"Alice"}"#,
        ),
    )
    .await;

    let (status, nodes_only) =
        get_json(&app, g(&format!("/commits/{commit_id}/changes?kind=node"))).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        nodes_only["changes"]
            .as_array()
            .unwrap()
            .iter()
            .all(|change| change["kind"] == "node")
    );

    let (status, ops) = get_json(
        &app,
        g(&format!(
            "/commits/{commit_id}/changes?op=insert&op=update&type=Person"
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(!ops["changes"].as_array().unwrap().is_empty());

    // Unknown values and unknown parameters are strict 400s: a caller byte
    // limit or physical vocabulary can never silently ride this surface.
    for query in ["kind=table", "op=upsert", "max_bytes=1", "table_key=x"] {
        let (status, _) = get_json(&app, g(&format!("/commits/{commit_id}/changes?{query}"))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "query: {query}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn commit_changes_limit_bounds_and_token_rejections() {
    let (_temp, app) = app_for_loaded_graph().await;
    let commit_id = load_commit(&app, r#"{"type":"Person","data":{"name":"Bound","age":1}}"#).await;

    let (status, _) = get_json(&app, g(&format!("/commits/{commit_id}/changes?limit=0"))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, body) =
        get_json(&app, g(&format!("/commits/{commit_id}/changes?limit=8193"))).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(body["code"], "payload_too_large");
    assert_eq!(body["disposition"]["action"], "fix");
    assert_eq!(
        body["resource_limit"],
        json!({"resource":"commit_changes_page_changes","limit":8192,"actual":8193})
    );

    let (status, rejected) = get_json(
        &app,
        g(&format!(
            "/commits/{commit_id}/changes?page_token=not-a-token"
        )),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        rejected["error"]
            .as_str()
            .unwrap_or_default()
            .starts_with("change cursor rejected"),
        "a malformed token is a typed 400, never a retention gap: {rejected}"
    );

    let (status, _) = get_json(&app, g("/commits/not-a-commit/changes")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test(flavor = "multi_thread")]
async fn commit_changes_parentless_commit_is_typed_409() {
    let (_temp, app) = app_for_loaded_graph().await;
    let (status, commits) = get_json(&app, g("/commits")).await;
    assert_eq!(status, StatusCode::OK);
    let genesis = commits["commits"]
        .as_array()
        .unwrap()
        .last()
        .expect("history has a genesis")["graph_commit_id"]
        .as_str()
        .unwrap()
        .to_string();

    let (status, refusal) = get_json(&app, g(&format!("/commits/{genesis}/changes"))).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(
        refusal["change_diff_refusal"]["reason"], "parentless_commit",
        "{refusal}"
    );
    assert_eq!(refusal["change_diff_refusal"]["graph_commit_id"], genesis);
}

// ─── Change feed route ──────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn change_routes_report_a_missing_branch_without_storage_detail() {
    let (_temp, app) = app_for_loaded_graph().await;

    let (status, feed) = get_json(&app, g("/changes?branch=missing&start=now")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(feed["error"], "branch 'missing' not found");
    assert!(!feed.to_string().contains("_refs"));

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/changes/baseline"))
                .method(Method::POST)
                .header("content-type", "application/json")
                .body(Body::from(r#"{"branch":"missing"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let baseline: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(baseline["error"], "branch 'missing' not found");
    assert!(!baseline.to_string().contains("_refs"));
}

#[tokio::test(flavor = "multi_thread")]
async fn change_feed_poll_advances_cursor_only_after_complete_commits() {
    let schema = r#"
node Document {
    title: String @key
    body: String?
    content: Blob?
}
"#;
    // A real changed row exceeds the HTTP feed's default packing target;
    // both images and managed-Blob base64 must remain complete. The engine's
    // issue_705 tests separately own the wider-than-sort-cap scan regression.
    let before_body = "x".repeat(4 * 1024 * 1024 + 1);
    let after_body = "y".repeat(before_body.len());
    let before_blob = repeated_zero_blob_input(64 * 1024 + 1);
    let after_blob = repeated_zero_blob_input(64 * 1024 + 2);
    let row = |title: &str, body: &str, content: Option<&str>| {
        json!({"type": "Document", "data": {
            "title": title, "body": body, "content": content,
        }})
        .to_string()
    };
    let temp = init_graph_with_schema_and_data(
        schema,
        &[
            row("A-small", "before", None),
            row("B-wide", &before_body, Some(&before_blob)),
            row("C-tail", "before", None),
        ]
        .join("\n"),
    )
    .await;
    let state = AppState::open(graph_path(temp.path()).to_string_lossy().to_string())
        .await
        .unwrap();
    let view = state.routing().registry.list().pop().unwrap();
    let app = build_app(state.clone());

    // `start=now` captures the head: no replay, a caught-up durable cursor.
    let (status, now) = get_json(&app, g("/changes?start=now")).await;
    assert_eq!(status, StatusCode::OK);
    assert!(now["blocks"].as_array().unwrap().is_empty());
    assert_eq!(now["caught_up"], true);
    let c0 = now["cursor"].as_str().expect("terminal page cursor");

    let commit_id = load_commit(
        &app,
        &[
            row("A-small", "after", None),
            row("B-wide", &after_body, Some(&after_blob)),
            row("C-tail", "after", None),
        ]
        .join("\n"),
    )
    .await;

    // Bytes, not the row limit, split this commit. An initial small change
    // leaves positive space but cannot grant the wide change a second page's
    // solo-overflow allowance. No mid-block cursor is safe to checkpoint.
    let (status, partial) = get_json(&app, g(&format!("/changes?cursor={c0}&limit=100"))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(partial["blocks"].as_array().unwrap().len(), 1);
    assert_eq!(partial["blocks"][0]["changes"].as_array().unwrap().len(), 1);
    assert_eq!(
        partial["blocks"][0]["cause"]["graph_commit_id"],
        commit_id.as_str()
    );
    assert_eq!(partial["blocks"][0]["changes"][0]["id"], "A-small");
    assert_eq!(partial["blocks"][0]["changes"][0]["op"], "update");
    assert!(partial["cursor"].is_null(), "no durable cursor mid-block");
    let token = partial["next_page_token"].as_str().expect("page token");
    assert!(token.len() <= 4 * 1024);

    // A later commit cannot enter this page token's captured cut. It must be
    // reached by the next durable-cursor poll after the original block ends.
    let sentinel_commit = load_commit(&app, &row("D-sentinel", "later", None)).await;

    let wide_uri = g(&format!("/changes?page_token={token}"));
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(&wide_uri)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let transition = state
        .prepare_same_view(
            &view.key,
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
            "unpolled wide response owns the graph"
        );
        let mut stream = response.into_body().into_data_stream();
        let chunk = stream.try_next().await.unwrap().expect("wide feed page");
        assert!(!chunk.is_empty());
        let retained = chunk.slice(..1);
        drop(chunk);
        drop(stream);
        assert!(
            futures::poll!(&mut wait).is_pending(),
            "a yielded byte slice still owns the abandoned response"
        );
        drop(retained);
        tokio::time::timeout(Duration::from_secs(5), wait)
            .await
            .unwrap()
            .unwrap();
    }
    assert_ne!(transition.resume_same_view().unwrap(), view.epoch());
    let resumed_view = state.routing().registry.list().pop().unwrap();
    assert!(Arc::ptr_eq(resumed_view.handle(), view.handle()));

    // Abandoning delivery does not advance a checkpoint. Replaying its exact
    // token returns the complete wide change again, then continuation visits
    // every authored change exactly once in the completed checkpoint walk.
    let resumed: Value = serde_json::from_slice(&change_bytes(&app, wide_uri).await).unwrap();
    assert_eq!(resumed["blocks"].as_array().unwrap().len(), 1);
    assert_eq!(resumed["blocks"][0]["changes"].as_array().unwrap().len(), 1);
    assert_eq!(resumed["blocks"][0]["cause"]["graph_commit_id"], commit_id);
    let wide = &resumed["blocks"][0]["changes"][0];
    assert_eq!(wide["id"], "B-wide");
    assert_eq!(wide["op"], "update");
    assert_eq!(wide["before"]["properties"]["body"], before_body);
    assert_eq!(wide["after"]["properties"]["body"], after_body);
    assert_eq!(wide["before"]["properties"]["content"], before_blob);
    assert_eq!(wide["after"]["properties"]["content"], after_blob);
    assert!(
        serde_json::to_vec(wide).unwrap().len()
            > omnigraph::changes::COMMIT_CHANGES_DEFAULT_BYTES as usize
    );
    assert!(resumed["cursor"].is_null());
    let token = resumed["next_page_token"]
        .as_str()
        .expect("tail page token");
    assert!(token.len() <= 4 * 1024);

    let (status, tail) = get_json(&app, g(&format!("/changes?page_token={token}"))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(tail["blocks"].as_array().unwrap().len(), 1);
    assert_eq!(tail["blocks"][0]["changes"].as_array().unwrap().len(), 1);
    assert_eq!(tail["blocks"][0]["cause"]["graph_commit_id"], commit_id);
    assert_eq!(tail["blocks"][0]["changes"][0]["id"], "C-tail");
    assert_eq!(tail["blocks"][0]["changes"][0]["op"], "update");
    assert!(tail["next_page_token"].is_null());
    assert_eq!(
        tail["caught_up"], false,
        "later commit remains outside the cut"
    );
    let c1 = tail["cursor"].as_str().expect("boundary cursor");

    let (status, sentinel) = get_json(&app, g(&format!("/changes?cursor={c1}"))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(sentinel["blocks"].as_array().unwrap().len(), 1);
    assert_eq!(
        sentinel["blocks"][0]["changes"].as_array().unwrap().len(),
        1
    );
    assert_eq!(
        sentinel["blocks"][0]["cause"]["graph_commit_id"],
        sentinel_commit
    );
    assert_eq!(sentinel["blocks"][0]["changes"][0]["id"], "D-sentinel");
    assert_eq!(sentinel["blocks"][0]["changes"][0]["op"], "insert");
    assert!(sentinel["next_page_token"].is_null());
    assert_eq!(sentinel["caught_up"], true);
    let c2 = sentinel["cursor"]
        .as_str()
        .expect("sentinel boundary cursor");

    let (status, caught_up) = get_json(&app, g(&format!("/changes?cursor={c2}"))).await;
    assert_eq!(status, StatusCode::OK);
    assert!(caught_up["blocks"].as_array().unwrap().is_empty());
    assert_eq!(caught_up["caught_up"], true);
}

#[tokio::test(flavor = "multi_thread")]
async fn change_feed_start_beginning_replays_history() {
    let (_temp, app) = app_for_loaded_graph().await;
    let commit_id = load_commit(
        &app,
        r#"{"type":"Person","data":{"name":"Replayed","age":1}}"#,
    )
    .await;

    let (status, page) = get_json(&app, g("/changes?start=beginning")).await;
    assert_eq!(status, StatusCode::OK);
    let blocks = page["blocks"].as_array().unwrap();
    assert!(!blocks.is_empty());
    assert_eq!(
        blocks.last().unwrap()["cause"]["graph_commit_id"],
        commit_id.as_str(),
        "oldest first: the newest commit is the last block"
    );
    assert!(page["cursor"].is_string());
    assert_eq!(page["caught_up"], true);
}

#[tokio::test(flavor = "multi_thread")]
async fn change_feed_start_and_cursor_are_exclusive_and_validated() {
    let (_temp, app) = app_for_loaded_graph().await;
    let (_, now) = get_json(&app, g("/changes?start=now")).await;
    let cursor = now["cursor"].as_str().unwrap();

    for query in [
        format!("cursor={cursor}&start=beginning"),
        format!("cursor={cursor}&page_token={cursor}"),
        "start=later".to_string(),
        "start=after:".to_string(),
        "start=after:no-such-commit".to_string(),
    ] {
        let (status, _) = get_json(&app, g(&format!("/changes?{query}"))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "query: {query}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn change_feed_scope_mismatch_cursor_is_stable_400() {
    let (_temp, app) = app_for_loaded_graph().await;
    let (_, scoped) = get_json(&app, g("/changes?start=now&op=insert")).await;
    let cursor = scoped["cursor"].as_str().unwrap();

    let (status, rejected) = get_json(&app, g(&format!("/changes?cursor={cursor}"))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        rejected["error"]
            .as_str()
            .unwrap_or_default()
            .starts_with("change cursor rejected"),
        "{rejected}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn change_baseline_streams_snapshot_then_terminal_cursor() {
    let (_temp, app) = app_for_loaded_graph().await;
    load_commit(&app, r#"{"type":"Person","data":{"name":"Base","age":1}}"#).await;

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/changes/baseline"))
                .method(Method::POST)
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({"branch": "main"})).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok()),
        Some("application/x-ndjson; charset=utf-8")
    );
    let body = consume_export(response.into_body()).await;
    let text = String::from_utf8(body.to_vec()).unwrap();
    let lines: Vec<&str> = text.lines().filter(|line| !line.is_empty()).collect();
    assert!(
        lines.len() >= 2,
        "snapshot records plus the terminal record"
    );

    // Every line but the last is a snapshot record; the FINAL line is the
    // handshake — an interrupted stream would simply lack it.
    let (terminal, records) = lines.split_last().unwrap();
    for record in records {
        let value: Value = serde_json::from_str(record).unwrap();
        assert!(
            value.get("baseline").is_none(),
            "the handshake appears exactly once, at the end: {record}"
        );
    }
    let terminal: Value = serde_json::from_str(terminal).unwrap();
    let snapshot_commit = terminal["baseline"]["snapshot_commit_id"]
        .as_str()
        .expect("terminal record names the captured commit");
    let resume_cursor = terminal["baseline"]["resume_cursor"]
        .as_str()
        .expect("terminal record carries the resume cursor");
    assert!(
        text.contains("Base"),
        "the snapshot carries the loaded entity"
    );

    // A commit landing after the handshake is the first block the resumed
    // feed yields.
    let post_commit = load_commit(
        &app,
        r#"{"type":"Person","data":{"name":"PostBase","age":2}}"#,
    )
    .await;
    assert_ne!(post_commit, snapshot_commit);
    let (status, resumed) = get_json(&app, g(&format!("/changes?cursor={resume_cursor}"))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        resumed["blocks"][0]["cause"]["graph_commit_id"],
        post_commit.as_str()
    );
    assert_eq!(resumed["caught_up"], true);
}

/// The wire vocabulary gate: no change-surface response may carry physical
/// storage vocabulary. This walks every JSON key of real commit-diff, feed,
/// and baseline-terminal responses and rejects the forbidden set outright.
#[tokio::test(flavor = "multi_thread")]
async fn change_responses_carry_no_storage_vocabulary() {
    const FORBIDDEN_KEYS: &[&str] = &[
        "table_key",
        "stable_table_id",
        "table_incarnation_id",
        "incarnation",
        "manifest_version",
        "table_version",
        "table_branch",
        "table_path",
        "row_addr",
        "_rowid",
        "fragment",
        "part",
        "commit_complete",
        "change_index",
        "max_bytes",
    ];

    fn assert_clean(value: &Value, context: &str) {
        match value {
            Value::Object(map) => {
                for (key, nested) in map {
                    assert!(
                        !FORBIDDEN_KEYS.contains(&key.as_str()),
                        "forbidden wire key '{key}' in {context}: {value}"
                    );
                    assert_clean(nested, context);
                }
            }
            Value::Array(items) => {
                for item in items {
                    assert_clean(item, context);
                }
            }
            _ => {}
        }
    }

    let (_temp, app) = app_for_loaded_graph().await;
    let commit_id = load_commit(
        &app,
        concat!(
            r#"{"type":"Person","data":{"name":"Vocab","age":1}}"#,
            "\n",
            r#"{"edge":"Knows","from":"Vocab","to":"Alice"}"#,
        ),
    )
    .await;

    let (status, page) = get_json(&app, g(&format!("/commits/{commit_id}/changes"))).await;
    assert_eq!(status, StatusCode::OK);
    assert_clean(&page, "commit changes page");

    let (status, feed) = get_json(&app, g("/changes?start=beginning")).await;
    assert_eq!(status, StatusCode::OK);
    assert_clean(&feed, "change feed page");

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
                .uri(g("/changes/baseline"))
                .method(Method::POST)
                .header("content-type", "application/json")
                .body(Body::from(r#"{"branch":"main"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = consume_export(response.into_body()).await;
    let text = String::from_utf8(body.to_vec()).unwrap();
    let terminal: Value =
        serde_json::from_str(text.lines().rfind(|line| !line.is_empty()).unwrap()).unwrap();
    assert_clean(&terminal, "baseline terminal record");
}

#[tokio::test(flavor = "multi_thread")]
async fn removed_routes_and_legacy_query_fields_refuse_without_graph_effects() {
    let (_temp, app) = app_for_loaded_graph().await;
    let before = main_head_commit_id(&app).await;
    for path in ["/read", "/change", "/ingest"] {
        let response = app
            .clone()
            .oneshot(json_post(
                path,
                &json!({
                    "query": "mutation add() { insert Person { name: \"Unexpected\", age: 1 } }",
                    "data": "{\"type\":\"Person\",\"data\":{\"name\":\"Unexpected\",\"age\":1}}"
                }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
    }
    for path in ["/query", "/mutate"] {
        for body in [
            json!({"query_source": FIND_PERSON_GQ}),
            json!({"query": FIND_PERSON_GQ, "query_name": "find_person"}),
        ] {
            let response = app.clone().oneshot(json_post(path, &body)).await.unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{path}: {body}");
        }
    }
    assert_eq!(main_head_commit_id(&app).await, before);
}

#[tokio::test(flavor = "multi_thread")]
async fn request_dtos_reject_unknown_fields_issue_528() {
    let (_temp, app) = app_for_loaded_graph().await;
    let before = main_head_commit_id(&app).await;

    // 1. BranchMergeRequest: camelCase "dryRun" or extra field must return 400 Bad Request.
    // Prepare a feature branch that is ahead of main so a merge would advance main if executed.
    branch_one_commit_ahead(&app, "feature", "Fay").await;
    assert_eq!(main_head_commit_id(&app).await, before);

    let (status, body) = json_response(
        &app,
        json_post(
            "/branches/merge",
            &json!({"source": "feature", "dryRun": true}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["disposition"]["effects"], "none", "body: {body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("unknown field `dryRun`"),
        "body: {body}"
    );
    assert_eq!(
        main_head_commit_id(&app).await,
        before,
        "main must not advance on rejected merge request"
    );

    // 2. BranchCreateRequest: unknown field must return 400 Bad Request
    let (status, body) = json_response(
        &app,
        json_post(
            "/branches",
            &json!({"name": "new_branch", "unexpected": 123}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["disposition"]["effects"], "none", "body: {body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("unknown field `unexpected`"),
        "body: {body}"
    );
    let (_, branches) = get_json(&app, g("/branches")).await;
    assert!(
        !branches["branches"]
            .as_array()
            .unwrap()
            .contains(&json!("new_branch")),
        "rejected branch must not be present in catalog branches"
    );

    // 3. IngestRequest: unknown field must return 400 Bad Request
    let (status, body) = json_response(
        &app,
        json_post(
            "/load",
            &json!({
                "data": "{\"type\":\"Person\",\"data\":{\"name\":\"X\",\"age\":1}}",
                "unexpected": "val",
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["disposition"]["effects"], "none", "body: {body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("unknown field `unexpected`"),
        "body: {body}"
    );
    assert_eq!(
        main_head_commit_id(&app).await,
        before,
        "main must not advance on rejected ingest request"
    );

    // 4. GraphBatchLoadQuery (/load/ndjson): misspelled query parameter must return 400
    // instead of silently loading into main.
    let ndjson_req = axum::http::Request::builder()
        .header(HTTP_API_CONTRACT_HEADER, HTTP_API_CONTRACT)
        .uri(g("/load/ndjson?branchh=feature"))
        .method(axum::http::Method::POST)
        .header("content-type", "application/x-ndjson")
        .header("authorization", "Bearer test-token")
        .body(axum::body::Body::from(
            "{\"type\":\"Person\",\"data\":{\"name\":\"X\",\"age\":1}}",
        ))
        .unwrap();
    let (status, body) = json_response(&app, ndjson_req).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["disposition"]["effects"], "none", "body: {body}");
    assert_eq!(
        main_head_commit_id(&app).await,
        before,
        "main must not advance on rejected ndjson load query"
    );

    // 5. ChangeBaselineRequest: unknown field must return 400 Bad Request
    let (status, body) = json_response(
        &app,
        json_post(
            "/changes/baseline",
            &json!({"branch": "main", "unexpected": true}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["disposition"]["effects"], "none", "body: {body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("unknown field `unexpected`"),
        "body: {body}"
    );
    assert_eq!(
        main_head_commit_id(&app).await,
        before,
        "main must not advance on rejected change baseline request"
    );
}

/// Rewrite every full-text analyzer certificate under `root` to name the previous analyzer
/// generation (`lance11…` for `lance15…`: the same length, so the certificate's size still matches
/// its inventory and verification reaches the generation check). This is the state a graph built
/// by the previous engine generation is in when the current one opens it.
fn stamp_previous_analyzer_generation(root: &std::path::Path) -> usize {
    let mut rewritten = 0;
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else if path
                .file_name()
                .is_some_and(|name| name == "omnigraph_fts_compat.json")
            {
                let text = fs::read_to_string(&path).unwrap();
                assert!(text.contains(omnigraph::FTS_ANALYZER_GENERATION), "{text}");
                let previous = omnigraph::FTS_ANALYZER_GENERATION.replacen("lance15", "lance11", 1);
                assert_eq!(previous.len(), omnigraph::FTS_ANALYZER_GENERATION.len());
                fs::write(
                    &path,
                    text.replace(omnigraph::FTS_ANALYZER_GENERATION, &previous),
                )
                .unwrap();
                rewritten += 1;
            }
        }
    }
    rewritten
}

/// A graph whose full-text indexes were built under the previous analyzer generation, opened by
/// this build: `index status` and `/readyz` report them `incompatible` (reason, remedy token),
/// the search is refused with the same verdict, and `index rebuild --kind full-text` makes them
/// `current` and the search answers. The fixture is the previous generation's certificate, the
/// one thing that generation leaves behind that this build checks.
// contract: E7, maintain:4
#[tokio::test(flavor = "multi_thread")]
async fn previous_analyzer_generation_is_incompatible_until_rebuilt_issue_1607() {
    const SEARCH: &str =
        "query q($q: String) { match { $d: Doc search($d.body, $q) } return { $d.slug } }";
    let temp = init_graph_with_schema_and_data(
        "node Doc { slug: String @key body: String @index }",
        r#"{"type":"Doc","data":{"slug":"a","body":"hello world"}}"#,
    )
    .await;
    let graph = graph_path(temp.path());
    let uri = graph.to_string_lossy().to_string();
    Omnigraph::open(&uri)
        .await
        .unwrap()
        .ensure_indices_as(None)
        .await
        .unwrap();
    let search = json!({"query": SEARCH, "name": "q", "params": {"q": "hello"}});

    // Control: as built, the search answers and nothing is incompatible.
    let app = build_app(AppState::open(uri.clone()).await.unwrap());
    let (status, answered) = json_response(&app, json_post("/query", &search)).await;
    assert_eq!(status, StatusCode::OK, "{answered}");
    drop(app);

    assert!(stamp_previous_analyzer_generation(&graph) >= 2);
    let app = build_app(AppState::open(uri.clone()).await.unwrap());
    let (status, report) = get_json(&app, g("/index-status")).await;
    assert_eq!(status, StatusCode::OK, "{report}");
    let incompatible: Vec<&Value> = report["indexes"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|index| index["state"] == "incompatible")
        .collect();
    let mut properties: Vec<&str> = incompatible
        .iter()
        .map(|index| index["property"].as_str().unwrap())
        .collect();
    properties.sort_unstable();
    assert_eq!(properties, ["body", "slug"], "{report}");
    for index in &incompatible {
        assert_eq!(index["reason"], "full_text_index_rebuild_required");
        assert_eq!(index["remedy"], "full_text_rebuild");
        assert!(
            index["message"]
                .as_str()
                .unwrap()
                .contains("index rebuild --kind full-text"),
            "{index}"
        );
    }
    let (status, refused) = json_response(&app, json_post("/query", &search)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{refused}");
    assert!(
        refused
            .to_string()
            .contains("full_text_index_rebuild_required"),
        "{refused}"
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let ready = loop {
        let (status, ready) = get_json(&app, "/readyz".to_string()).await;
        assert_eq!(status, StatusCode::OK, "{ready}");
        if ready.get("index_counts").is_some() {
            break ready;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no index figure: {ready}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(ready["index_counts"]["incompatible"], 2, "{ready}");
    drop(app);

    // The explicit rebuild clears it, and the search answers again.
    Omnigraph::open(&uri)
        .await
        .unwrap()
        .rebuild_full_text_indices_on_as("main", None)
        .await
        .unwrap();
    let app = build_app(AppState::open(uri).await.unwrap());
    let (_, report) = get_json(&app, g("/index-status")).await;
    assert!(
        report["indexes"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|index| index["property"] == "body" || index["property"] == "slug")
            .all(|index| index["state"] == "current"),
        "{report}"
    );
    let (status, answered) = json_response(&app, json_post("/query", &search)).await;
    assert_eq!(status, StatusCode::OK, "{answered}");
}

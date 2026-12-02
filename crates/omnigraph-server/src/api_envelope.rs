//! Admission by envelope-version range, and the stamp on every response.
//! Authentication runs first; admission precedes graph resolution and body work.
//! The envelope covers only what every request depends on (headers, auth, error
//! shape, framing); behaviour is a capability (`omnigraph_api_types::compat`).

use axum::extract::Request;
use axum::http::HeaderValue;
use axum::middleware::Next;
use axum::response::Response;
use utoipa::openapi::header::Header;
use utoipa::openapi::path::{Operation, Parameter, ParameterIn};
use utoipa::openapi::schema::{Object, Type};
use utoipa::openapi::{Content, Ref, RefOr};

use crate::ApiError;
use crate::api::compat::{self, API_MAX, API_MIN, ApiRange, Declaration};
use crate::api::{
    API_VERSION_HEADER, BUILD_HEADER, CAPABILITIES_HEADER, ErrorCode, IF_ACTOR_HEADER,
};

/// The Title-Case spelling the published description and messages give a
/// header. HTTP header names are case-insensitive; the constants stay
/// lowercase because `HeaderName::from_static` accepts nothing else.
pub(crate) fn display_header_name(name: &str) -> String {
    name.split('-')
        .map(|part| {
            let mut chars = part.chars();
            chars.next().map_or_else(String::new, |first| {
                first.to_ascii_uppercase().to_string() + chars.as_str()
            })
        })
        .collect::<Vec<_>>()
        .join("-")
}

fn mismatch_message() -> String {
    let header = display_header_name(API_VERSION_HEADER);
    if API_MIN == API_MAX {
        format!("exactly one {header} header with value {API_MAX} is required")
    } else {
        format!("exactly one {header} header with a value from {API_MIN} to {API_MAX} is required")
    }
}

/// The envelope version a request asked for, when it asked for exactly one
/// canonical, admitted value.
fn requested_version(request: &Request) -> Option<u32> {
    let mut values = request.headers().get_all(API_VERSION_HEADER).iter();
    let version = compat::parse_version(values.next()?.as_bytes())?;
    (values.next().is_none() && ApiRange::current().admits(version)).then_some(version)
}

/// The capability digest of this build, computed once.
fn capabilities_digest() -> &'static str {
    static DIGEST: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    DIGEST.get_or_init(|| Declaration::server().capabilities_digest)
}

/// The error body a path's refusals carry: the change routes' projection, or
/// the full error body.
fn error_schema(path: &str) -> &'static str {
    if path.contains("/changes") || path.ends_with("/diff") || path.ends_with("/merge-base") {
        "ChangeErrorOutput"
    } else {
        "ErrorOutput"
    }
}

/// Document `status` on `operation`, or add `description` to the response it
/// already documents, which keeps that response's own body. A response the
/// operation names by reference is left as it is.
fn document_error<'a>(
    operation: &'a mut Operation,
    path: &str,
    status: &str,
    description: &str,
) -> Option<&'a mut utoipa::openapi::Response> {
    let response = operation
        .responses
        .responses
        .entry(status.into())
        .or_insert_with(|| {
            let mut response = utoipa::openapi::Response::new(description);
            response.content.insert(
                "application/json".into(),
                Content::new(Some(Ref::from_schema_name(error_schema(path)))),
            );
            response.into()
        });
    let RefOr::T(response) = response else {
        return None;
    };
    if !response.description.contains(description) {
        response.description.push_str("; ");
        response.description.push_str(description);
    }
    Some(response)
}

fn retry_after_header() -> Header {
    let mut header = Header::new(Object::with_type(Type::String));
    header.description = Some(
        "Minimum delay before a caller-bounded retry of this refused request; not a scheduled server retry."
            .into(),
    );
    header
}

pub(crate) async fn require_api_version(
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    if requested_version(&request).is_none() {
        // Exact and stateless: one canonical integer in the range. The body
        // names this server's range and never echoes the received value.
        return Err(
            ApiError::new(ErrorCode::ApiContractMismatch, mismatch_message())
                .with_details(crate::ApiErrorDetails::ApiContract(ApiRange::current())),
        );
    }
    Ok(next.run(request).await)
}

/// Stamp every response with the envelope version it was answered in (the one
/// the request asked for, or this build's highest when it asked for none or was
/// refused), the build that served it and the digest of its capability set, so
/// a client can verify after the fact which build answered and in what shape.
pub(crate) async fn identify_response(request: Request, next: Next) -> Response {
    let path = request.uri().path();
    if path == "/mcp" || crate::mcp::is_resource_metadata_path(path) {
        return next.run(request).await;
    }
    let discovery = path == "/healthz";
    let version = requested_version(&request).unwrap_or(API_MAX);
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    if let Ok(value) = HeaderValue::from_str(&compat::version_text(version)) {
        headers.insert(API_VERSION_HEADER, value);
    }
    if let Ok(value) = HeaderValue::from_str(&crate::api::build::reported_version(env!(
        "CARGO_PKG_VERSION"
    ))) {
        headers.insert(BUILD_HEADER, value);
    }
    if let Ok(value) = HeaderValue::from_str(capabilities_digest()) {
        headers.insert(CAPABILITIES_HEADER, value);
    }
    if discovery {
        headers.insert(
            axum::http::header::CACHE_CONTROL,
            HeaderValue::from_static("no-store"),
        );
    }
    response
}

/// What the `WWW-Authenticate` header of every protected 401 carries.
const CHALLENGE_DESCRIPTION: &str = "Bearer challenge (RFC 6750 §3). It carries error=\"invalid_token\" when a presented bearer credential was refused, and resource_metadata naming the OAuth protected-resource metadata when the server has an OIDC resource identity.";

pub(crate) fn describe_contract(doc: &mut utoipa::openapi::OpenApi) {
    // An integer, one of the envelope versions this build admits.
    let mut schema = Object::with_type(Type::Integer);
    schema.enum_values = Some((API_MIN..=API_MAX).map(|version| version.into()).collect());
    let contract_header = display_header_name(API_VERSION_HEADER);
    let if_actor_header = display_header_name(IF_ACTOR_HEADER);
    for (path, item) in &mut doc.paths.paths {
        // OAuth resource metadata follows its standard protocol, as does MCP.
        if crate::mcp::is_resource_metadata_path(path) {
            continue;
        }
        let protected =
            path == "/graphs" || path.starts_with("/graphs/") || path.starts_with("/cluster/");
        let per_graph = path.starts_with("/graphs/{graph_id}/");
        for operation in crate::handlers::path_item_operations_mut(item) {
            if protected {
                let mut parameter = Parameter::new(contract_header.as_str());
                parameter.parameter_in = ParameterIn::Header;
                parameter.required = utoipa::openapi::Required::True;
                parameter.schema = Some(schema.clone().into());
                parameter.description = Some(mismatch_message());
                operation
                    .parameters
                    .get_or_insert_with(Vec::new)
                    .push(parameter);
                let mut expected_actor = Parameter::new(if_actor_header.as_str());
                expected_actor.parameter_in = ParameterIn::Header;
                expected_actor.required = utoipa::openapi::Required::False;
                expected_actor.schema = Some(Object::with_type(Type::String).into());
                expected_actor.description = Some(
                    "The actor the caller expects its credential to resolve to. A mismatch is refused with 412 actor_mismatch before graph lookup or effects; a match changes nothing."
                        .to_string(),
                );
                operation
                    .parameters
                    .get_or_insert_with(Vec::new)
                    .push(expected_actor);
                document_error(
                    operation,
                    path,
                    "412",
                    &format!(
                        "actor_mismatch when {if_actor_header} names another actor than the credential resolves to"
                    ),
                );
                document_error(
                    operation,
                    path,
                    "400",
                    "api_contract_mismatch when the required API contract header is missing, duplicated or unsupported",
                );
                // The router's own refusals reach every protected operation;
                // a path under a graph also names a graph that may not be
                // served.
                document_error(
                    operation,
                    path,
                    "404",
                    if per_graph {
                        "not_found when no graph `graph_id` is served or the caller may not see it, or when no route serves the path"
                    } else {
                        "not_found when no route serves the path"
                    },
                );
                if let Some(response) = document_error(
                    operation,
                    path,
                    "405",
                    "method_not_allowed when the path is served, but not with this method",
                ) {
                    let mut allow = Header::new(Object::with_type(Type::String));
                    allow.description = Some("The methods the path serves.".into());
                    response.headers.insert("Allow".into(), allow);
                }
                // Authentication guards every protected router, and every 401
                // carries the challenge.
                if let Some(response) = document_error(
                    operation,
                    path,
                    "401",
                    "unauthorized when no bearer credential is presented or the server refuses it",
                ) {
                    let mut header = Header::new(Object::with_type(Type::String));
                    header.description = Some(CHALLENGE_DESCRIPTION.into());
                    response.headers.insert("WWW-Authenticate".into(), header);
                }
            }
            if per_graph || path.starts_with("/cluster/") {
                for (status, description) in [
                    (
                        "429",
                        "too_many_requests when server observer, ingress or operation admission capacity is exhausted; honor Retry-After",
                    ),
                    (
                        "503",
                        "graph_unavailable for a known graph that is not served, or service_unavailable when server operation admission is closed; honor Retry-After, and reconcile any earlier write before retrying",
                    ),
                    (
                        "408",
                        "request_timeout when the request body deadline passes before operation admission",
                    ),
                    (
                        "413",
                        "payload_too_large when the request body exceeds its route limit before operation admission",
                    ),
                ] {
                    if matches!(status, "408" | "413") && operation.request_body.is_none() {
                        continue;
                    }
                    if let Some(response) = document_error(operation, path, status, description)
                        && matches!(status, "429" | "503")
                    {
                        response
                            .headers
                            .insert("Retry-After".into(), retry_after_header());
                    }
                }
            }
            for response in operation.responses.responses.values_mut() {
                if let RefOr::T(response) = response {
                    let mut header = Header::new(schema.clone());
                    header.description = Some(
                        "The envelope version the response was answered in: the one the request named, or the server's highest."
                            .into(),
                    );
                    response.headers.insert(contract_header.clone(), header);
                    let mut build = Header::new(Object::with_type(Type::String));
                    build.description = Some("The build that served the response.".into());
                    response
                        .headers
                        .insert(display_header_name(BUILD_HEADER), build);
                    let mut digest = Header::new(Object::with_type(Type::String));
                    digest.description = Some(
                        "Digest of the capability set of the build that served the response; it equals `capabilities_digest` of the discovery document."
                            .into(),
                    );
                    response
                        .headers
                        .insert(display_header_name(CAPABILITIES_HEADER), digest);
                    if path == "/healthz" {
                        let mut cache_schema = Object::with_type(Type::String);
                        cache_schema.enum_values = Some(vec!["no-store".into()]);
                        response
                            .headers
                            .insert("Cache-Control".into(), Header::new(cache_schema));
                    }
                }
            }
        }
    }
    // Axum's GET route also serves HEAD. Declare the discovery operation
    // explicitly so clients can use its headers without fetching health JSON.
    if let Some(health) = doc.paths.paths.get_mut("/healthz")
        && let Some(mut head) = health.get.clone()
    {
        head.operation_id = Some("health_head".into());
        health.head = Some(head);
    }
    // HEAD has no response body even when shared admission adds an error.
    // Apply this after every modifier, including the generated health HEAD.
    for item in doc.paths.paths.values_mut() {
        let Some(head) = item.head.as_mut() else {
            continue;
        };
        for response in head.responses.responses.values_mut() {
            if let RefOr::T(response) = response {
                response.content.clear();
            }
        }
    }
}

//! Admission of a request by what it says it relies on, and the version a
//! response is answered in.
//!
//! The request carries everything it relies on; this layer refuses what the
//! server does not understand before authentication-independent graph work:
//! the envelope version (a range, with the legacy `Omnigraph-Http-Api: 0.14`
//! header as envelope `0` for the deprecation window), the GQ language, and the
//! names in `Omnigraph-Require`. Authentication runs first. The envelope covers
//! only what every request depends on (headers, auth, error shape, framing);
//! behaviour is a requirement name (`omnigraph_api_types::compat`).

use axum::extract::Request;
use axum::http::{HeaderMap, HeaderValue};
use axum::middleware::Next;
use axum::response::Response;
use utoipa::openapi::header::Header;
use utoipa::openapi::path::{Operation, Parameter, ParameterIn};
use utoipa::openapi::schema::{Object, Type};
use utoipa::openapi::{Content, Ref, RefOr};

use crate::ApiError;
use crate::api::compat::{
    self, API_MAX, API_MIN, ApiRange, GQ_MAX, GQ_MIN, LEGACY_API_VALUE, VersionRange,
};
use crate::api::{
    API_VERSION_HEADER, ErrorCode, GQ_HEADER, IF_ACTOR_HEADER, LEGACY_API_HEADER, REQUIRE_HEADER,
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
    let (min, max) = (compat::API_HEADER_MIN, API_MAX);
    if min == max {
        format!("exactly one {header} header with value {max} is required")
    } else {
        format!("exactly one {header} header with a value from {min} to {max} is required")
    }
}

fn values<'a>(headers: &'a HeaderMap, name: &str) -> Vec<&'a [u8]> {
    headers
        .get_all(name)
        .iter()
        .map(HeaderValue::as_bytes)
        .collect()
}

/// The envelope version a request named, when it named exactly one admitted
/// version: `Omnigraph-Api` for `1` and up, or the legacy header for `0`.
fn named_version(headers: &HeaderMap) -> Option<u32> {
    compat::admit_envelope(
        &values(headers, API_VERSION_HEADER),
        &values(headers, LEGACY_API_HEADER),
        &ApiRange::current(),
    )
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

/// Refuse, before any graph work, a request that names an envelope version, a
/// GQ language or a requirement this server does not understand. Exact and
/// stateless: the refusal names this server's range (and the unknown
/// requirement names) and never echoes a received value.
pub(crate) async fn require_api_version(
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let headers = request.headers();
    let refuse = |message: String, unknown: Vec<String>| {
        ApiError::new(ErrorCode::ApiContractMismatch, message).with_details(
            crate::ApiErrorDetails::ApiContract(ApiRange::current(), unknown),
        )
    };
    if named_version(headers).is_none() {
        return Err(refuse(mismatch_message(), Vec::new()));
    }
    let gq = VersionRange {
        min: GQ_MIN,
        max: GQ_MAX,
    };
    if compat::admit_gq(&values(headers, GQ_HEADER), &gq).is_none() {
        return Err(refuse(
            format!(
                "at most one {} header, with a GQ language version from {GQ_MIN} to {GQ_MAX}",
                display_header_name(GQ_HEADER)
            ),
            Vec::new(),
        ));
    }
    let Some(requested) = compat::parse_requirements(&values(headers, REQUIRE_HEADER)) else {
        return Err(refuse(
            format!(
                "{} must be one header of comma-separated requirement names",
                display_header_name(REQUIRE_HEADER)
            ),
            Vec::new(),
        ));
    };
    let unknown = compat::unknown_requirements(&requested);
    if !unknown.is_empty() {
        return Err(refuse(
            format!(
                "this server does not understand the requirement{} {}; nothing ran",
                if unknown.len() == 1 { "" } else { "s" },
                unknown.join(", ")
            ),
            unknown,
        ));
    }
    Ok(next.run(request).await)
}

/// Answer in the envelope version the request named: `omnigraph-api: N` for `1`
/// and up, the legacy `omnigraph-http-api: 0.14` for envelope `0`. A request
/// that named none (discovery) or was refused is answered in this build's
/// highest version and, while envelope `0` is in the range, also in the legacy
/// header, so a client of either envelope can read a probe or a refusal.
pub(crate) async fn identify_response(request: Request, next: Next) -> Response {
    let path = request.uri().path();
    if path == "/mcp" || crate::mcp::is_resource_metadata_path(path) {
        return next.run(request).await;
    }
    let discovery = path == "/healthz";
    let named = named_version(request.headers());
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    match named {
        Some(0) => {
            headers.insert(
                LEGACY_API_HEADER,
                HeaderValue::from_static(LEGACY_API_VALUE),
            );
        }
        Some(version) => {
            if let Ok(value) = HeaderValue::from_str(&compat::version_text(version)) {
                headers.insert(API_VERSION_HEADER, value);
            }
        }
        None => {
            headers.insert(
                API_VERSION_HEADER,
                HeaderValue::from_static(crate::api::API_VERSION),
            );
            if API_MIN == 0 {
                headers.insert(
                    LEGACY_API_HEADER,
                    HeaderValue::from_static(LEGACY_API_VALUE),
                );
            }
        }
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
    // An integer, one of the envelope versions a client sends in
    // `Omnigraph-Api`. Version 0 is the legacy header, described below.
    let mut schema = Object::with_type(Type::Integer);
    schema.enum_values = Some(
        (compat::API_HEADER_MIN..=API_MAX)
            .map(|version| version.into())
            .collect(),
    );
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
                // The request carries what it relies on: the legacy envelope
                // header while envelope 0 is served, the names it requires, and
                // the GQ language of its query text.
                let mut extra = Vec::new();
                if API_MIN == 0 {
                    let mut legacy = Parameter::new(display_header_name(LEGACY_API_HEADER));
                    legacy.parameter_in = ParameterIn::Header;
                    legacy.required = utoipa::openapi::Required::False;
                    legacy.deprecated = Some(utoipa::openapi::Deprecated::True);
                    let mut legacy_schema = Object::with_type(Type::String);
                    legacy_schema.enum_values = Some(vec![LEGACY_API_VALUE.into()]);
                    legacy.schema = Some(legacy_schema.into());
                    legacy.description = Some(format!(
                        "Envelope 0, the legacy spelling `{LEGACY_API_VALUE}`, in place of {contract_header}. Served for the deprecation window; the response is answered in the same header."
                    ));
                    extra.push(legacy);
                }
                let mut require = Parameter::new(display_header_name(REQUIRE_HEADER));
                require.parameter_in = ParameterIn::Header;
                require.required = utoipa::openapi::Required::False;
                require.schema = Some(Object::with_type(Type::String).into());
                require.description = Some(
                    "Comma-separated names of behaviours the request relies on (`requirements` in the discovery document). The server refuses an unknown name with 400 api_contract_mismatch before any graph work."
                        .into(),
                );
                extra.push(require);
                let mut gq = Parameter::new(display_header_name(GQ_HEADER));
                gq.parameter_in = ParameterIn::Header;
                gq.required = utoipa::openapi::Required::False;
                let mut gq_schema = Object::with_type(Type::Integer);
                gq_schema.enum_values = Some((GQ_MIN..=GQ_MAX).map(|v| v.into()).collect());
                gq.schema = Some(gq_schema.into());
                gq.description = Some(
                    "The GQ language version of the query text; absent means the lowest the server compiles."
                        .into(),
                );
                extra.push(gq);
                operation
                    .parameters
                    .get_or_insert_with(Vec::new)
                    .extend(extra);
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
                    "api_contract_mismatch when the envelope header is missing, duplicated or unsupported, or the request requires something this server does not understand",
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
                        "The envelope version the response was answered in: the one the request named, or the server's highest when it named none."
                            .into(),
                    );
                    response.headers.insert(contract_header.clone(), header);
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

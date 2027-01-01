//! Reserve wire-input capacity before collection and retain response observers
//! through bodies and yielded chunks. These are server lifetimes, not native-I/O
//! settlement or a bound on decoded engine allocations.

use axum::body::{Body, Bytes};
use axum::extract::{FromRequestParts, MatchedPath, Path, Request};
use axum::http::request::Parts;
use axum::http::{HeaderMap, Method, header::CONTENT_LENGTH};
use axum::middleware::Next;
use axum::response::Response;
use futures::Stream;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::time::Instant;

use crate::operations::ReadObserver;
use crate::serving::GraphRequest;
use crate::workload::IngressLease;
use crate::{
    ApiError, AppState, DEFAULT_REQUEST_BODY_LIMIT_BYTES, INGEST_REQUEST_BODY_LIMIT_BYTES,
};

#[derive(Clone, Copy)]
pub(crate) struct BodyDeadline(pub(crate) Instant);

/// MCP selects its graph after HTTP body collection. The response and owned
/// producer retain the same slot even when selection happens after disconnect.
#[derive(Clone, Default)]
pub(crate) struct McpGraphRequest(tokio::sync::watch::Sender<Option<GraphRequest>>);

impl McpGraphRequest {
    pub(crate) fn set(&self, graph: GraphRequest) -> Result<(), ApiError> {
        if self.0.send_if_modified(|slot| {
            if slot.is_some() {
                return false;
            }
            *slot = Some(graph);
            true
        }) {
            Ok(())
        } else {
            Err(ApiError::internal(
                "MCP request selected its graph more than once",
            ))
        }
    }

    pub(crate) async fn deployment_drain(&self) -> ApiError {
        let mut selected = self.0.subscribe();
        let graph = selected
            .wait_for(Option::is_some)
            .await
            .expect("the MCP graph sender is still held")
            .clone()
            .expect("waited for graph selection");
        graph.deployment_drain().await
    }
}

const READ_TIMEOUT: Duration = Duration::from_secs(30 * 60);

pub(crate) fn body_timeout() -> ApiError {
    ApiError::new(
        crate::api::ErrorCode::RequestTimeout,
        "request body deadline exceeded",
    )
}

#[derive(Clone, Copy)]
enum AdmissionClass {
    Read,
    Write,
}

pub(crate) fn graph_grant(method: &Method, route: &str) -> crate::handlers::GraphGrant {
    let route = route.strip_prefix("/graphs/{graph_id}").unwrap_or(route);
    crate::handlers::GraphGrant::for_query(
        *method == Method::POST
            && matches!(
                route,
                "/queries/{query_name}" | "/queries/{query_name}/if-graph-commit"
            ),
    )
}

async fn classify(parts: &mut Parts, route: &str) -> Result<AdmissionClass, ApiError> {
    if matches!(
        graph_grant(&parts.method, route),
        crate::handlers::GraphGrant::InvokeQuery
    ) {
        let handle = parts
            .extensions
            .get::<GraphRequest>()
            .ok_or_else(|| ApiError::internal("stored query admission is missing its graph"))?
            .clone();
        // Graph admission checked invoke_query against this captured view before
        // reserving input. Only an admitted caller can learn the query's kind.
        let Path(crate::handlers::QueryNamePath { query_name: name }) =
            Path::from_request_parts(parts, &())
                .await
                .map_err(|error| {
                    ApiError::bad_request(format!("invalid stored query path: {error}"))
                })?;
        return Ok(
            if handle
                .queries
                .as_ref()
                .and_then(|registry| registry.lookup(&name))
                .is_some_and(|query| query.is_mutation())
            {
                AdmissionClass::Write
            } else {
                AdmissionClass::Read
            },
        );
    }
    Ok(
        if matches!(parts.method, Method::GET | Method::HEAD)
            || route == "/mcp"
            || (parts.method == Method::POST
                && matches!(
                    route,
                    "/query" | "/export" | "/changes/baseline" | "/cluster/plan"
                ))
        {
            AdmissionClass::Read
        } else {
            AdmissionClass::Write
        },
    )
}

/// Classify once, before any body bytes arrive. Even an invalid request
/// takes a request slot. Only a body the handler may poll needs bytes.
/// Defer the error until after the branch and media type checks.
#[derive(Clone, Copy)]
pub(crate) enum BlobBodySize {
    Exact(u64),
    Unknown { limit: u64 },
    Invalid,
    TooLarge { limit: u64, actual: u64 },
}

impl BlobBodySize {
    fn from_headers(headers: &HeaderMap, limit: u64) -> Self {
        let Some(length) = headers.get(CONTENT_LENGTH) else {
            return Self::Unknown { limit };
        };
        match length.to_str().ok().and_then(|s| s.parse::<u64>().ok()) {
            Some(actual) if actual > limit => Self::TooLarge { limit, actual },
            Some(length) => Self::Exact(length),
            None => Self::Invalid,
        }
    }

    pub(crate) fn reservation(self) -> u64 {
        match self {
            Self::Exact(bytes) | Self::Unknown { limit: bytes } => bytes,
            Self::Invalid | Self::TooLarge { .. } => 0,
        }
    }

    pub(crate) fn declared(self) -> Result<Option<u64>, ApiError> {
        match self {
            Self::Exact(bytes) => Ok(Some(bytes)),
            Self::Unknown { .. } => Ok(None),
            Self::Invalid => Err(ApiError::bad_request("invalid Content-Length")),
            Self::TooLarge { limit, actual } => Err(ApiError::from_omni(
                omnigraph::error::OmniError::resource_limit(
                    omnigraph::BLOB_WRITE_PAYLOAD_RESOURCE,
                    limit,
                    actual,
                ),
            )),
        }
    }
}

pub(crate) fn admit(
    state: &AppState,
    request: Request,
    next: Next,
) -> impl Future<Output = Result<Response, ApiError>> {
    admit_with_read_timeout(state, request, next, READ_TIMEOUT)
}

async fn admit_with_read_timeout(
    state: &AppState,
    request: Request,
    next: Next,
    read_timeout: Duration,
) -> Result<Response, ApiError> {
    let (mut parts, body) = request.into_parts();
    // Match the registered route, not parameter values such as a stored query
    // named `load`. Axum's MatchedPath includes the router's nesting prefix.
    let matched = parts
        .extensions
        .get::<MatchedPath>()
        .ok_or_else(|| ApiError::internal("request admission is missing its matched route"))?
        .clone();
    let route = matched
        .as_str()
        .strip_prefix("/graphs/{graph_id}")
        .or_else(|| matched.as_str().strip_prefix(crate::CATALOGUE_ROUTE_PREFIX))
        .unwrap_or(matched.as_str());
    let class = classify(&mut parts, route).await?;
    let read_graph = match class {
        AdmissionClass::Read => parts.extensions.get::<GraphRequest>().cloned(),
        AdmissionClass::Write => None,
    };
    let serve = dispatch(state, class, route, parts, body, next, read_timeout);
    // Include a slow request body in the drain. MCP selects its graph
    // later, when the host also knows whether the tool can write.
    if let Some(graph) = read_graph {
        tokio::select! {
            biased;
            error = graph.deployment_drain() => Err(error),
            response = serve => response,
        }
    } else {
        serve.await
    }
}

async fn dispatch(
    state: &AppState,
    class: AdmissionClass,
    route: &str,
    mut parts: Parts,
    body: Body,
    next: Next,
    read_timeout: Duration,
) -> Result<Response, ApiError> {
    let graph = parts.extensions.get::<GraphRequest>().cloned();
    let ndjson = matches!(route, "/load/ndjson" | "/load/ndjson/check");
    // Only raw NDJSON and Blob writes take URL selectors. A JSON handler
    // would otherwise ignore e.g. ?branch=probe and write to main.
    if graph.is_some()
        && matches!(parts.method, Method::POST | Method::PUT | Method::DELETE)
        && !ndjson
        && route != "/blob"
        && parts.uri.query().is_some_and(|query| !query.is_empty())
    {
        return Err(ApiError::bad_request(
            "this route does not accept URL query parameters",
        ));
    }
    let mcp_graph = if route == "/mcp" {
        let slot = McpGraphRequest::default();
        parts.extensions.insert(slot.clone());
        Some(slot)
    } else {
        None
    };
    let observer = match class {
        AdmissionClass::Read => state.operations.try_observe()?,
        AdmissionClass::Write => state.operations.try_observe_write()?,
    };
    let receives_body = parts.method == Method::POST || parts.method == Method::PUT;
    // A raw route authorizes before it polls its body, and collects the body
    // itself under the deadline and the lease reserved here.
    let blob_put = parts.method == Method::PUT && route == "/blob";
    let raw = receives_body && (ndjson || blob_put);
    let limit = if !receives_body {
        0
    } else if blob_put {
        let size = BlobBodySize::from_headers(&parts.headers, state.blob_put_limit());
        parts.extensions.insert(size);
        usize::try_from(size.reservation())
            .map_err(|_| ApiError::internal("Blob reservation exceeds usize"))?
    } else if matches!(route, "/cluster/deployments" | "/cluster/plan") {
        crate::deployment::REQUEST_BYTES
    } else if route == "/mcp" {
        crate::mcp::REQUEST_BYTES
    } else if ndjson || matches!(route, "/load" | "/load/check") {
        INGEST_REQUEST_BODY_LIMIT_BYTES
    } else {
        DEFAULT_REQUEST_BODY_LIMIT_BYTES
    };
    let lease = match (class, receives_body) {
        (AdmissionClass::Read, false) => IngressLease::empty(),
        (AdmissionClass::Read, true) => state
            .workload
            .try_read_ingress(limit as u64)
            .map_err(ApiError::from_workload_reject)?,
        (AdmissionClass::Write, _) => state
            .workload
            .try_ingress(limit as u64)
            .map_err(ApiError::from_workload_reject)?,
    };
    let deadline = Instant::now()
        .checked_add(state.workload.limits().body_timeout)
        .ok_or_else(|| ApiError::internal("request body timeout exceeds supported clock range"))?;
    parts.extensions.insert(BodyDeadline(deadline));
    parts.extensions.insert(observer.clone());
    parts.extensions.insert(lease.clone());
    let body = if receives_body && !raw {
        let bytes = tokio::time::timeout_at(deadline, axum::body::to_bytes(body, limit))
            .await
            .map_err(|_| body_timeout())?
            .map_err(|error| {
                // The existing extractor limits use 413 for this same bound.
                // Other body transport failures remain a malformed request.
                use std::error::Error;
                let code = if error
                    .source()
                    .is_some_and(|source| source.is::<http_body_util::LengthLimitError>())
                {
                    crate::api::ErrorCode::PayloadTooLarge
                } else {
                    crate::api::ErrorCode::BadRequest
                };
                ApiError::new(code, format!("request body refused: {error}"))
            })?;
        lease
            .shrink(bytes.len() as u64)
            .map_err(ApiError::from_workload_reject)?;
        Body::from(bytes)
    } else {
        body
    };
    // Raw NDJSON and a Blob put authorize their branch scope before polling
    // any body bytes. Their collectors consume BodyDeadline and the same
    // retained lease.
    let request = Request::from_parts(parts, body);
    match class {
        AdmissionClass::Read => {
            // Wrap before offering the owned result: even an unpolled oneshot
            // response must retain its graph through the stream's destruction.
            // Its task also keeps the request's record of submitted writes.
            let response_observer = observer.clone();
            let response_input = lease.clone();
            let response_graph = graph.clone();
            let response_mcp_graph = mcp_graph.clone();
            // MCP's typed call has its own deadline and write disposition.
            let mcp = mcp_graph.is_some();
            let read = observer
                .spawn_read((lease, graph, mcp_graph), async move {
                    Ok(observe_response(
                        next.run(request).await,
                        response_observer,
                        response_input,
                        response_graph,
                        response_mcp_graph,
                    ))
                })
                .result();
            if mcp {
                return read.await;
            }
            tokio::time::timeout(read_timeout, read)
                .await
                .map_err(|_| {
                    ApiError::new(
                        crate::api::ErrorCode::ServiceUnavailable,
                        "read handler deadline exceeded",
                    )
                })?
        }
        // Effectful handlers register through the owned-write boundary once
        // their typed input, actor and operation reservations are captured.
        AdmissionClass::Write => Ok(observe_response(
            crate::operations::scope_request(next.run(request)).await,
            observer,
            lease,
            graph,
            mcp_graph,
        )),
    }
}

fn observe_response(
    response: Response,
    observer: ReadObserver,
    input: IngressLease,
    graph: Option<GraphRequest>,
    mcp_graph: Option<McpGraphRequest>,
) -> Response {
    let (parts, body) = response.into_parts();
    let stream = ObservedBody {
        stream: Box::pin(body.into_data_stream()),
        observer,
        input,
        graph,
        mcp_graph,
    };
    Response::from_parts(parts, Body::from_stream(stream))
}

struct ObservedBody<S> {
    stream: Pin<Box<S>>,
    observer: ReadObserver,
    input: IngressLease,
    // Guards follow the stream and its resources, so their final drop cannot
    // release logical ownership before wrapped response destructors have run.
    graph: Option<GraphRequest>,
    mcp_graph: Option<McpGraphRequest>,
}

impl<S> Stream for ObservedBody<S>
where
    S: Stream<Item = Result<Bytes, axum::Error>>,
{
    type Item = Result<Bytes, axum::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.stream.as_mut().poll_next(cx).map(|item| {
            item.map(|result| {
                result.map(|bytes| {
                    Bytes::from_owner(ObservedBytes {
                        bytes,
                        _observer: self.observer.clone(),
                        _input: self.input.clone(),
                        _graph: self.graph.clone(),
                        _mcp_graph: self.mcp_graph.clone(),
                    })
                })
            })
        })
    }
}

struct ObservedBytes {
    bytes: Bytes,
    _observer: ReadObserver,
    _input: IngressLease,
    _graph: Option<GraphRequest>,
    _mcp_graph: Option<McpGraphRequest>,
}

impl AsRef<[u8]> for ObservedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

/// The first transport failure of a raw body handed to the engine, kept in
/// its HTTP form. The engine sees only an I/O error and refuses before any
/// effect; the handler answers with the failure recorded here.
#[derive(Clone, Default)]
pub(crate) struct RawBodyFailure(Arc<std::sync::Mutex<Option<ApiError>>>);

impl RawBodyFailure {
    fn record(&self, error: ApiError) -> std::io::Error {
        let message = error.message.to_string();
        let mut slot = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // A failed input can never finish a Blob write. The operation
        // already owns the request, so carry this evidence across settlement.
        slot.get_or_insert_with(|| error.applied_nothing());
        std::io::Error::other(message)
    }

    /// The recorded failure, if the body failed in transport.
    pub(crate) fn take(&self) -> Option<ApiError> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
    }
}

/// A raw request body as the engine's chunk stream, read only when the
/// engine polls it. It holds no buffer of its own: each chunk passes through
/// as the transport delivered it, so a consumer that stops polling stops
/// reading the connection. It applies what HTTP owns and the engine does
/// not: the body deadline, the exact `Content-Length`, and transport errors,
/// each recorded in [`RawBodyFailure`]. The engine applies the byte limit.
/// The ingress reservation is not shrunk here: what the write retains is
/// the engine's to know, so the reservation stays at the declared length,
/// or the limit when none was declared, until the write settles.
pub(crate) struct RawBodyChunks {
    stream: Option<axum::body::BodyDataStream>,
    deadline: Pin<Box<tokio::time::Sleep>>,
    declared: Option<u64>,
    received: u64,
    failure: RawBodyFailure,
}

impl RawBodyChunks {
    pub(crate) fn new(
        body: Body,
        declared: Option<u64>,
        deadline: BodyDeadline,
    ) -> (Self, RawBodyFailure) {
        let failure = RawBodyFailure::default();
        (
            Self {
                stream: Some(body.into_data_stream()),
                deadline: Box::pin(tokio::time::sleep_until(deadline.0)),
                declared,
                received: 0,
                failure: failure.clone(),
            },
            failure,
        )
    }

    fn fail(&mut self, error: ApiError) -> Poll<Option<std::io::Result<Bytes>>> {
        // Drop the transport at once: an aborted body reads nothing more.
        self.stream = None;
        Poll::Ready(Some(Err(self.failure.record(error))))
    }
}

fn length_mismatch() -> ApiError {
    ApiError::bad_request("Blob request body length does not match its Content-Length")
}

impl Stream for RawBodyChunks {
    type Item = std::io::Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // A ready source may never return Pending, even after the deadline.
        let deadline = self.deadline.deadline();
        let Some(stream) = self.stream.as_mut() else {
            return Poll::Ready(None);
        };
        if Instant::now() >= deadline {
            return self.fail(body_timeout());
        }
        match Pin::new(stream).poll_next(cx) {
            Poll::Ready(Some(Ok(chunk))) => {
                let Some(received) = self.received.checked_add(chunk.len() as u64) else {
                    return self.fail(length_mismatch());
                };
                if self.declared.is_some_and(|declared| received > declared) {
                    return self.fail(length_mismatch());
                }
                self.received = received;
                Poll::Ready(Some(Ok(chunk)))
            }
            Poll::Ready(Some(Err(error))) => self.fail(ApiError::bad_request(format!(
                "failed to read Blob request body: {error}"
            ))),
            Poll::Ready(None) => {
                if self
                    .declared
                    .is_some_and(|declared| declared != self.received)
                {
                    return self.fail(length_mismatch());
                }
                self.stream = None;
                Poll::Ready(None)
            }
            Poll::Pending => {
                if self.deadline.as_mut().poll(cx).is_ready() {
                    return self.fail(body_timeout());
                }
                Poll::Pending
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::extract::State;
    use axum::http::StatusCode;
    use axum::middleware;
    use axum::routing::{MethodRouter, get, post};
    use futures::StreamExt;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tower::ServiceExt;

    use crate::operations::OperationRuntime;
    use crate::workload::{WorkloadController, WorkloadLimits, WorkloadSnapshot};

    fn router(limits: WorkloadLimits) -> (Router, AppState, Arc<AtomicUsize>) {
        router_with_read(limits, READ_TIMEOUT, post(|| async { "read response" }))
    }

    fn router_with_read(
        limits: WorkloadLimits,
        read_timeout: Duration,
        read: MethodRouter,
    ) -> (Router, AppState, Arc<AtomicUsize>) {
        // Admission itself needs no graph fixture: an independent handler
        // census proves whether the refused request reached execution.
        let state = AppState::new_multi(
            Vec::new(),
            Vec::new(),
            None,
            WorkloadController::with_limits(limits),
            None,
        )
        .unwrap()
        .with_operations(OperationRuntime::with_read_limit(1));
        let entered = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&entered);
        let app = Router::new()
            .route("/snapshot", get(|| async { "read response" }))
            .route("/query", read)
            .route(
                "/write",
                post(move || {
                    let observed = Arc::clone(&observed);
                    async move {
                        observed.fetch_add(1, Ordering::SeqCst);
                        StatusCode::NO_CONTENT
                    }
                }),
            )
            .layer(middleware::from_fn_with_state(
                state.clone(),
                move |State(state): State<AppState>, request: Request, next: Next| async move {
                    admit_with_read_timeout(&state, request, next, read_timeout).await
                },
            ));
        (app, state, entered)
    }

    fn request(body: Body) -> Request {
        Request::builder()
            .method(Method::POST)
            .uri("/write")
            .header("content-type", "application/json")
            .body(body)
            .unwrap()
    }

    #[tokio::test]
    async fn disconnected_read_releases_handler_input_and_shutdown_ownership_issue_1744() {
        tokio::time::timeout(Duration::from_secs(2), async {
            let entered = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            let completed = Arc::new(AtomicUsize::new(0));
            let (app, state, _) = router_with_read(
                WorkloadLimits::default(),
                READ_TIMEOUT,
                post({
                    let entered = Arc::clone(&entered);
                    let release = Arc::clone(&release);
                    let completed = Arc::clone(&completed);
                    move |body: Bytes| {
                        let entered = Arc::clone(&entered);
                        let release = Arc::clone(&release);
                        let completed = Arc::clone(&completed);
                        async move {
                            entered.notify_one();
                            release.notified().await;
                            assert_eq!(body.as_ref(), b"query input");
                            completed.fetch_add(1, Ordering::SeqCst);
                            "read response"
                        }
                    }
                }),
            );
            let caller = tokio::spawn(
                app.clone().oneshot(
                    Request::post("/query")
                        .body(Body::from("query input"))
                        .unwrap(),
                ),
            );
            entered.notified().await;
            assert_eq!(state.operations.snapshot().active_reads, 1);
            assert_eq!(state.workload.snapshot().read_ingress_bytes, 11);
            assert_eq!(state.workload.snapshot().read_ingress_count, 1);
            let refused = app
                .oneshot(Request::get("/snapshot").body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(refused.status(), StatusCode::TOO_MANY_REQUESTS);
            state.operations.close();
            let shutdown = state.operations.wait_logical_owners();
            tokio::pin!(shutdown);
            assert!(futures::poll!(&mut shutdown).is_pending());
            caller.abort();
            assert!(caller.await.unwrap_err().is_cancelled());
            assert!(shutdown.await);
            assert_eq!(completed.load(Ordering::SeqCst), 0);
            assert_eq!(state.workload.snapshot(), WorkloadSnapshot::default());
        })
        .await
        .expect("disconnected read did not settle");
    }

    #[tokio::test]
    async fn read_handler_has_a_deadline_after_body_collection_issue_1744() {
        assert_eq!(READ_TIMEOUT, Duration::from_secs(1800));
        let timeout = Duration::from_millis(20);
        let (app, state, _) = router_with_read(
            WorkloadLimits::default(),
            timeout,
            post(std::future::pending::<StatusCode>),
        );
        // Collection outlasts the handler budget. The handler must still
        // get its full interval after the last input byte arrives.
        let (sent, delivered) = tokio::sync::oneshot::channel();
        let body = Body::from_stream(futures::stream::once(async move {
            tokio::time::sleep(timeout * 2).await;
            sent.send(Instant::now()).unwrap();
            Ok::<_, std::io::Error>(Bytes::from_static(b"input"))
        }));
        let response = tokio::time::timeout(
            Duration::from_secs(3),
            app.oneshot(Request::post("/query").body(body).unwrap()),
        )
        .await
        .expect("the handler deadline must interrupt the pending read")
        .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(error_code(response).await, "service_unavailable");
        assert!(delivered.await.unwrap().elapsed() >= timeout);
        assert!(state.operations.wait_logical_owners().await);
        assert_eq!(state.workload.snapshot(), WorkloadSnapshot::default());
    }

    #[tokio::test]
    async fn deployment_interrupts_read_before_response_issue_1744() {
        use crate::registry::RegistryCapture;
        use crate::{GraphId, GraphKey};

        let temp = tempfile::TempDir::new().unwrap();
        let uri = temp.path().join("graph").to_string_lossy().into_owned();
        let engine = omnigraph::db::Omnigraph::init(&uri, "node Person { name: String @key }\n")
            .await
            .unwrap();
        let entered = Arc::new(tokio::sync::Notify::new());
        let (app, state, _) = router_with_read(
            WorkloadLimits::default(),
            READ_TIMEOUT,
            post({
                let entered = Arc::clone(&entered);
                move || async move {
                    entered.notify_one();
                    std::future::pending::<StatusCode>().await
                }
            }),
        );
        let key = GraphKey::cluster(GraphId::try_from("default").unwrap());
        let registry =
            AppState::new_single(uri, engine, Vec::new(), None, (*state.workload).clone())
                .routing
                .registry
                .clone();
        let RegistryCapture::Ready(graph) = registry.capture(&state.operations, &key).unwrap()
        else {
            panic!("fixture graph must be available");
        };
        let mut request = Request::post("/query").body(Body::from("input")).unwrap();
        request.extensions_mut().insert(graph.clone());
        let caller = tokio::spawn(app.oneshot(request));
        entered.notified().await;
        let transition = registry
            .prepare_deployment_transition(
                &state.operations,
                std::slice::from_ref(&key),
                Instant::now() + Duration::from_secs(2),
            )
            .unwrap()
            .close()
            .unwrap();
        // A captured request that first polls after close sees the same drain.
        assert!(futures::poll!(Box::pin(graph.deployment_drain())).is_ready());
        drop(graph);
        transition.wait_requests().await.unwrap();
        let response = caller.await.unwrap().unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        let error: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(error["code"], "graph_unavailable");
        assert_eq!(error["disposition"]["effects"], "none");
        transition.abort_before_effects().unwrap();
        let RegistryCapture::Ready(fresh) = registry.capture(&state.operations, &key).unwrap()
        else {
            panic!("pre-effect refusal must reopen the graph");
        };
        assert!(futures::poll!(Box::pin(fresh.deployment_drain())).is_pending());
        assert!(state.operations.wait_logical_owners().await);
        assert_eq!(state.workload.snapshot(), WorkloadSnapshot::default());
    }

    #[tokio::test]
    async fn held_read_response_does_not_consume_write_admission() {
        for body_bearing in [false, true] {
            let (app, state, entered) = router(WorkloadLimits {
                ingress_inflight_max: 1,
                read_ingress_inflight_max: 1,
                ..WorkloadLimits::default()
            });
            let request_builder = if body_bearing {
                Request::post("/query")
            } else {
                Request::get("/snapshot")
            };
            let read = app
                .clone()
                .oneshot(request_builder.body(Body::from("payload")).unwrap())
                .await
                .unwrap();
            assert_eq!(read.status(), StatusCode::OK);
            let mut body = read.into_body().into_data_stream();
            let retained = body.next().await.unwrap().unwrap();
            drop(body);
            let refused = app
                .clone()
                .oneshot(Request::get("/snapshot").body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(refused.status(), StatusCode::TOO_MANY_REQUESTS);
            assert_eq!(state.workload.snapshot().ingress_count, 0);
            assert_eq!(
                state.workload.snapshot().read_ingress_count,
                u64::from(body_bearing)
            );
            let response = app.oneshot(request(Body::from("payload"))).await.unwrap();
            assert_eq!(
                response.status(),
                StatusCode::NO_CONTENT,
                "a held read must not consume the write input or response lane"
            );
            assert_eq!(entered.load(Ordering::SeqCst), 1);
            assert_eq!(state.operations.snapshot().active_write_responses, 1);
            drop(response);
            assert_eq!(state.operations.snapshot().active_reads, 1);
            assert_eq!(state.operations.snapshot().active_write_responses, 0);
            drop(retained);
            assert_eq!(state.operations.snapshot().active_reads, 0);
            assert_eq!(state.workload.snapshot(), WorkloadSnapshot::default());
        }
    }

    #[tokio::test]
    async fn yielded_bytes_keep_observer_and_input_after_response_body_drops() {
        use crate::registry::{GraphHandle, GraphRegistry, RegistryCapture};
        use crate::{GraphId, GraphKey};

        for deferred in [false, true] {
            let temp = tempfile::TempDir::new().unwrap();
            let uri = temp.path().join("graph").to_string_lossy().into_owned();
            let key = GraphKey::cluster(GraphId::try_from("alpha").unwrap());
            let handle = Arc::new(GraphHandle {
                key: key.clone(),
                uri: uri.clone(),
                engine: Arc::new(
                    omnigraph::db::Omnigraph::init(&uri, "node Person { name: String @key }\n")
                        .await
                        .unwrap(),
                ),
                policy: None,
                queries: None,
            });
            let registry = Arc::new(GraphRegistry::from_handles(vec![handle]).unwrap());
            let operations = OperationRuntime::with_read_limit(1);
            let RegistryCapture::Ready(graph) = registry.capture(&operations, &key).unwrap() else {
                panic!("fixture graph must be available");
            };
            let workload = WorkloadController::with_limits(WorkloadLimits {
                read_ingress_inflight_max: 1,
                ..WorkloadLimits::default()
            });
            let input = workload.try_read_ingress(8).unwrap();
            let observer = operations.try_observe().unwrap();
            let slot = McpGraphRequest::default();
            let mut late_graph = Some(graph);
            let mut body = ObservedBody {
                stream: Box::pin(futures::stream::iter([
                    Ok::<_, axum::Error>(Bytes::from_static(b"first")),
                    Ok(Bytes::from_static(b"second")),
                ])),
                observer,
                input,
                graph: if deferred { None } else { late_graph.take() },
                mcp_graph: deferred.then(|| slot.clone()),
            };
            assert!(operations.try_observe().is_err());
            assert!(workload.try_read_ingress(0).is_err());
            let first = body.next().await.unwrap().unwrap();
            let second = body.next().await.unwrap().unwrap();
            let retained_slice = first.slice(1..4);
            assert_eq!(retained_slice.as_ref(), b"irs");
            drop(body);
            drop(first);
            if deferred {
                // MCP may select a graph after the HTTP response disappeared.
                // Even bytes yielded before selection retain this shared slot.
                assert!(slot.set(late_graph.take().unwrap()).is_ok());
            }
            drop(slot);
            let transition = registry
                .prepare_same_view(&operations, &key, Instant::now() + Duration::from_secs(2))
                .unwrap()
                .close()
                .unwrap();
            let settled = transition.wait_requests();
            tokio::pin!(settled);
            assert!(futures::poll!(&mut settled).is_pending());
            assert_eq!(operations.snapshot().active_reads, 1);
            assert_eq!(workload.snapshot().read_ingress_bytes, 8);
            drop(second);
            assert!(operations.try_observe().is_err());
            assert!(workload.try_read_ingress(0).is_err());
            assert!(futures::poll!(&mut settled).is_pending());
            drop(retained_slice);
            settled.await.unwrap();
            assert_eq!(operations.snapshot().active_reads, 0);
            assert_eq!(workload.snapshot(), WorkloadSnapshot::default());
            assert!(operations.try_observe().is_ok());
            assert!(workload.try_read_ingress(0).is_ok());
        }
    }

    #[tokio::test]
    async fn abandoned_body_does_not_release_a_running_producers_registration() {
        let operations = OperationRuntime::with_read_limit(1);
        let workload = WorkloadController::with_defaults();
        let observer = operations.try_observe().unwrap();
        let input = workload.try_read_ingress(8).unwrap();
        let producer_observer = observer.clone();
        let producer_input = input.clone();
        let (release, wait) = tokio::sync::oneshot::channel();
        let producer = tokio::spawn(async move {
            let _observer = producer_observer;
            let _input = producer_input;
            wait.await.unwrap();
        });
        let body = ObservedBody {
            stream: Box::pin(futures::stream::pending::<Result<Bytes, axum::Error>>()),
            observer,
            input,
            graph: None,
            mcp_graph: None,
        };
        operations.close();
        drop(body);
        assert_eq!(operations.snapshot().active_reads, 1);
        assert_eq!(workload.snapshot().read_ingress_count, 1);
        assert_eq!(workload.snapshot().read_ingress_bytes, 8);
        release.send(()).unwrap();
        producer.await.unwrap();
        assert!(operations.wait_logical_owners().await);
        assert_eq!(workload.snapshot(), WorkloadSnapshot::default());
    }

    #[tokio::test]
    async fn completed_handler_retains_actual_input_until_response_body_drops() {
        let (app, state, entered) = router(WorkloadLimits::default());
        let response = app.oneshot(request(Body::from("payload"))).await.unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert_eq!(entered.load(Ordering::SeqCst), 1);
        assert_eq!(state.operations.snapshot().active_reads, 0);
        assert_eq!(state.operations.snapshot().active_write_responses, 1);
        assert_eq!(state.workload.snapshot().ingress_count, 1);
        assert_eq!(state.workload.snapshot().ingress_bytes, 7);
        drop(response);
        assert_eq!(state.operations.snapshot().active_reads, 0);
        assert_eq!(state.operations.snapshot().active_write_responses, 0);
        assert_eq!(state.workload.snapshot(), WorkloadSnapshot::default());
    }

    async fn error_code(response: Response) -> String {
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        body["code"].as_str().unwrap().to_string()
    }

    #[tokio::test]
    async fn ordinary_body_deadline_refuses_without_dispatch_or_retained_capacity() {
        let (app, state, entered) = router(WorkloadLimits {
            body_timeout: Duration::from_millis(1),
            ..WorkloadLimits::default()
        });
        let body = Body::from_stream(futures::stream::pending::<Result<Bytes, std::io::Error>>());
        let response = tokio::time::timeout(Duration::from_secs(2), app.oneshot(request(body)))
            .await
            .expect("the input deadline must bound an incomplete body")
            .unwrap();
        assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
        assert_eq!(error_code(response).await, "request_timeout");
        assert_eq!(entered.load(Ordering::SeqCst), 0);
        assert_eq!(state.operations.snapshot().active_reads, 0);
        assert_eq!(state.workload.snapshot(), WorkloadSnapshot::default());
    }

    #[tokio::test]
    async fn oversized_body_refuses_before_handler_execution_and_releases_capacity() {
        let (app, state, entered) = router(WorkloadLimits::default());
        let response = app
            .oneshot(request(Body::from(vec![
                b' ';
                DEFAULT_REQUEST_BODY_LIMIT_BYTES
                    + 1
            ])))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(error_code(response).await, "payload_too_large");
        assert_eq!(entered.load(Ordering::SeqCst), 0);
        assert_eq!(state.operations.snapshot().active_reads, 0);
        assert_eq!(state.workload.snapshot(), WorkloadSnapshot::default());
    }

    #[tokio::test]
    async fn saturated_ingress_never_polls_the_refused_body() {
        let (app, state, entered) = router(WorkloadLimits {
            ingress_inflight_max: 1,
            ..WorkloadLimits::default()
        });
        let retained = state.workload.try_ingress(8).unwrap();
        let polls = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&polls);
        let body = Body::from_stream(futures::stream::poll_fn(move |_| {
            observed.fetch_add(1, Ordering::SeqCst);
            Poll::Ready(None::<Result<Bytes, std::io::Error>>)
        }));
        let response = app.oneshot(request(body)).await.unwrap();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(polls.load(Ordering::SeqCst), 0);
        assert_eq!(entered.load(Ordering::SeqCst), 0);
        assert_eq!(state.operations.snapshot().active_reads, 0);
        assert_eq!(state.workload.snapshot().ingress_count, 1);
        assert_eq!(state.workload.snapshot().ingress_bytes, 8);
        drop(retained);
        assert_eq!(state.workload.snapshot(), WorkloadSnapshot::default());
    }

    /// The raw body path holds no buffer: a synthetic 10 GiB body flows
    /// through the transport adapter and the engine's bounded stream into a
    /// slow sink (a 256 KiB pipe whose reader pauses), and the source is
    /// never read ahead of what the engine has accepted. The bytes in flight
    /// stay within one chunk plus the pipe and the sink's read buffer,
    /// independent of the total.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn raw_body_streams_ten_gib_into_a_slow_sink_with_bounded_lag() {
        use std::sync::atomic::AtomicU64;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        const CHUNK: u64 = 1 << 20;
        const PIPE: usize = 256 << 10;
        const TOTAL: u64 = 10 << 30;

        let produced = Arc::new(AtomicU64::new(0));
        let consumed = Arc::new(AtomicU64::new(0));
        let chunk = Bytes::from(vec![0x5a_u8; CHUNK as usize]);
        let expected = chunk.clone();
        let source_produced = Arc::clone(&produced);
        let source = futures::stream::unfold(0_u64, move |sent| {
            let chunk = chunk.clone();
            let produced = Arc::clone(&source_produced);
            async move {
                (sent < TOTAL).then(|| {
                    produced.fetch_add(CHUNK, Ordering::SeqCst);
                    (Ok::<Bytes, std::io::Error>(chunk), sent + CHUNK)
                })
            }
        });
        let deadline = BodyDeadline(Instant::now() + Duration::from_secs(3600));
        let (chunks, failure) =
            RawBodyChunks::new(Body::from_stream(source), Some(TOTAL), deadline);
        let mut body = omnigraph::BlobBody::from_stream(Some(TOTAL), chunks)
            .bounded(TOTAL)
            .unwrap();

        let (mut writer, mut reader) = tokio::io::duplex(PIPE);
        let sink_consumed = Arc::clone(&consumed);
        let sink = tokio::spawn(async move {
            let mut buffer = vec![0_u8; PIPE];
            let (mut total, mut reads) = (0_u64, 0_u64);
            loop {
                let read = reader.read(&mut buffer).await.unwrap();
                if read == 0 {
                    return total;
                }
                assert!(
                    buffer[..read] == expected[..read],
                    "unexpected bytes in read starting at offset {total}"
                );
                total += read as u64;
                sink_consumed.store(total, Ordering::SeqCst);
                reads += 1;
                if reads % 64 == 0 {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
        });
        let mut max_lag = 0_u64;
        while let Some(chunk) = body.next().await {
            let chunk = chunk.unwrap();
            assert_eq!(
                produced.load(Ordering::SeqCst),
                body.received(),
                "the source is read only as the engine accepts bytes"
            );
            max_lag =
                max_lag.max(produced.load(Ordering::SeqCst) - consumed.load(Ordering::SeqCst));
            writer.write_all(&chunk).await.unwrap();
        }
        drop(writer);
        assert_eq!(sink.await.unwrap(), TOTAL);
        assert_eq!(body.received(), TOTAL);
        assert!(failure.take().is_none());
        // One chunk held by the engine stream, the pipe, and the sink's own
        // read buffer, which it has taken from the pipe but not yet counted.
        assert!(
            max_lag <= CHUNK + 2 * PIPE as u64,
            "in flight {max_lag} bytes exceeds one chunk plus the pipe and the sink buffer"
        );
    }

    #[tokio::test]
    async fn raw_body_deadline_applies_even_when_the_next_chunk_is_ready() {
        let (mut chunks, failure) =
            RawBodyChunks::new(Body::from("late"), None, BodyDeadline(Instant::now()));
        assert!(chunks.next().await.unwrap().is_err());
        assert_eq!(
            failure.take().unwrap().status(),
            StatusCode::REQUEST_TIMEOUT
        );
        assert!(chunks.next().await.is_none());
    }

    #[tokio::test]
    async fn raw_body_deadline_aborts_a_stalled_body_with_a_recorded_408() {
        let stalled = futures::StreamExt::chain(
            futures::stream::once(async { Ok::<Bytes, std::io::Error>(Bytes::from_static(b"x")) }),
            futures::stream::pending(),
        );
        let deadline = BodyDeadline(Instant::now() + Duration::from_millis(50));
        let (mut chunks, failure) = RawBodyChunks::new(Body::from_stream(stalled), None, deadline);
        assert_eq!(&chunks.next().await.unwrap().unwrap()[..], b"x");
        let error = chunks.next().await.unwrap().unwrap_err();
        assert!(error.to_string().contains("deadline"), "{error}");
        assert!(chunks.next().await.is_none(), "an aborted body ends");
        assert_eq!(
            failure.take().unwrap().status(),
            StatusCode::REQUEST_TIMEOUT
        );
        assert!(failure.take().is_none(), "the failure is answered once");
    }
}

//! Server adapter for the MCP protocol crate. HTTP authentication, admission,
//! handler dispatch, and execution ownership stay on the existing server.
use std::future::Future;
use std::sync::Arc;

use axum::extract::{RawQuery, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json, Router};
use omnigraph_mcp::{
    AdmissionError, ChangeFilters, Encoded, Host, HostError, Pending, ProtocolError,
    ResourceOutput, ResourceRequest, ToolCall, ToolRequest, change_query,
};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::sync::OwnedSemaphorePermit;

use crate::api::{ErrorCode, IngestRequest, InvokeStoredQueryRequest};
use crate::extract::{ApiJson, ApiPath, ApiQuery};
use crate::handlers::{self, QueryNamePath};
use crate::ingress::McpGraphRequest;
use crate::serving::GraphRequest;
use crate::workload::IngressLease;
use crate::{ApiError, AppState, AuthenticatedActor, GraphId, GraphKey};

pub(crate) use omnigraph_mcp::REQUEST_BYTES;
pub use omnigraph_mcp::{McpSettings, ReadBudget};
const RESOURCE_METADATA_PATH: &str = "/.well-known/oauth-protected-resource";

/// Whether `path` is protected-resource metadata: the root document or the
/// path-suffixed location the challenge advertises.
pub(crate) fn is_resource_metadata_path(path: &str) -> bool {
    path.strip_prefix(RESOURCE_METADATA_PATH)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

/// The metadata URL a client derives from the resource identifier (RFC 9728
/// §3.1): the well-known prefix inserted before the resource's path. Every
/// 401's challenge names it.
pub(crate) fn advertised_metadata_url(resource: &str) -> Option<url::Url> {
    let mut url = url::Url::parse(resource).ok()?;
    let path = format!(
        "{RESOURCE_METADATA_PATH}{}",
        url.path().trim_end_matches('/')
    );
    url.set_path(&path);
    url.set_query(None);
    url.set_fragment(None);
    Some(url)
}

/// The metadata path this server advertises, fixed by its boot binding.
#[derive(Clone)]
pub(crate) struct AdvertisedMetadataPath(Arc<str>);

/// Mounted when the server has a bearer credential source. Discovery metadata
/// exists only with an OIDC resource; the 401 challenge is the server's own
/// (`crate::challenge`). Every HTTP request authenticates again; no MCP session
/// retains an actor.
pub(crate) fn router(state: AppState) -> Router<AppState> {
    let resource_url = state.oidc_resource_url();
    let oidc = resource_url.is_some();
    let protected = omnigraph_mcp::router(
        ServerHost {
            state: state.clone(),
        },
        state.mcp_settings().clone(),
        resource_url.as_deref(),
        crate::api::build::reported_version(env!("CARGO_PKG_VERSION")),
        crate::api::build::docs_revision(env!("CARGO_PKG_VERSION")).as_deref(),
    )
    .route_layer(middleware::from_fn_with_state(
        state.clone(),
        |State(state): State<AppState>, request: Request, next: Next| async move {
            crate::ingress::admit(&state, request, next).await
        },
    ))
    .route_layer(middleware::from_fn(
        move |request: Request, next: Next| async move {
            // Without an OIDC resource there is no origin to allow. The
            // SDK treats an empty origin list as unrestricted, so refuse
            // browser requests here; native clients send no `Origin`.
            if !oidc && request.headers().contains_key(header::ORIGIN) {
                return (
                    StatusCode::FORBIDDEN,
                    "Forbidden: Origin header is not allowed",
                )
                    .into_response();
            }
            next.run(request).await
        },
    ))
    .route_layer(middleware::from_fn(handlers::require_expected_actor))
    .route_layer(middleware::from_fn_with_state(
        state.clone(),
        handlers::require_bearer_auth,
    ))
    .route_layer(middleware::from_fn(no_store));
    // Computed once from the fixed binding. A wildcard route compared with the
    // raw request path keeps the configured path out of the router's syntax.
    let advertised = state
        .oidc_resource_url()
        .and_then(|resource| advertised_metadata_url(&resource))
        .map(|url| AdvertisedMetadataPath(Arc::from(url.path())));
    metadata_routes(advertised).into_router().merge(protected)
}

/// The protocol-defined discovery routes keep their boot-time availability
/// and layers while sharing registration with the operation inventory.
fn metadata_routes(
    advertised: Option<AdvertisedMetadataPath>,
) -> crate::http_operations::HttpRoutes {
    let mut discovery = crate::http_operations::HttpRoutes::new("")
        .route("oauth protected resource metadata", resource_metadata);
    if let Some(advertised) = advertised {
        discovery = discovery.resource_metadata(resource_metadata_at_resource_path, |route| {
            route.layer(Extension(advertised))
        });
    }
    discovery
}

#[cfg(test)]
pub(crate) fn metadata_http_operations() -> Vec<(crate::api::operations::HttpMethod, String)> {
    metadata_routes(Some(AdvertisedMetadataPath(Arc::from(
        "/.well-known/oauth-protected-resource/mcp",
    ))))
    .registered()
}

#[utoipa::path(get, path = "/.well-known/oauth-protected-resource", tag = "management",
    operation_id = "oauthProtectedResourceMetadata",
    responses((status = 200, description = "Public OAuth protected resource metadata", body = Value),
              (status = 404, description = "OAuth resource identity is not configured")))]
pub(crate) async fn resource_metadata(State(state): State<AppState>) -> Response {
    match state.oidc_resource_metadata() {
        Some(metadata) => ([(header::CACHE_CONTROL, "no-store")], Json(metadata)).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

/// The same metadata at the location the `/mcp` challenge advertises for a
/// resource identifier with a path: the well-known prefix followed by that
/// path (`/.well-known/oauth-protected-resource/mcp` for `https://host/mcp`).
/// Every other suffix is 404.
#[utoipa::path(get, path = "/.well-known/oauth-protected-resource/{resource_path}", tag = "management",
    operation_id = "oauthProtectedResourceMetadataAtResourcePath",
    params(("resource_path" = String, Path, description = "The configured resource identifier's path, without its leading `/`")),
    responses((status = 200, description = "Public OAuth protected resource metadata", body = Value),
              (status = 404, description = "Not the configured resource's path, or OAuth resource identity is not configured")))]
pub(crate) async fn resource_metadata_at_resource_path(
    State(state): State<AppState>,
    Extension(AdvertisedMetadataPath(advertised)): Extension<AdvertisedMetadataPath>,
    uri: Uri,
) -> Response {
    if uri.path() == &*advertised {
        resource_metadata(State(state)).await
    } else {
        StatusCode::NOT_FOUND.into_response()
    }
}

/// MCP responses answer one credential's request; never cache them.
async fn no_store(request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

/// The admitted HTTP request's actor and reservations, which the SDK carries
/// into its task as request extensions.
struct Admitted {
    actor: AuthenticatedActor,
    observer: crate::operations::ReadObserver,
    input: IngressLease,
    graph: McpGraphRequest,
}

fn admitted(parts: Option<&axum::http::request::Parts>) -> Result<Admitted, AdmissionError> {
    let actor = parts
        .and_then(|parts| parts.extensions.get::<AuthenticatedActor>())
        .cloned()
        .ok_or(AdmissionError::Unauthenticated)?;
    // Reuse the admitted request's one lease and observer instead of admitting
    // again after collection or releasing them before the SDK task finishes.
    let parts = parts.ok_or(AdmissionError::MissingContext)?;
    let observer = parts.extensions.get::<crate::operations::ReadObserver>();
    let input = parts.extensions.get::<IngressLease>();
    let graph = parts.extensions.get::<McpGraphRequest>();
    match (observer, input, graph) {
        (Some(observer), Some(input), Some(graph)) => Ok(Admitted {
            actor,
            observer: observer.clone(),
            input: input.clone(),
            graph: graph.clone(),
        }),
        _ => Err(AdmissionError::MissingContext),
    }
}

#[derive(Clone)]
struct ServerHost {
    state: AppState,
}

impl Host for ServerHost {
    type Context = Admitted;

    fn admit(
        &self,
        parts: Option<&axum::http::request::Parts>,
    ) -> Result<Admitted, AdmissionError> {
        admitted(parts)
    }

    fn error(&self, error: ProtocolError, write: bool) -> HostError {
        project_error(protocol_error(error, write))
    }

    fn start_tool(
        &self,
        context: Admitted,
        request: ToolRequest,
        permit: OwnedSemaphorePermit,
    ) -> Pending<Encoded> {
        let host = self.clone();
        let actor = context.actor.clone();
        let input = context.input.clone();
        let graph = context.graph.clone();
        let write = request.is_write();
        start_owned(context, permit, write, async move {
            host.execute(request, actor, input, graph).await
        })
    }

    fn start_resource(
        &self,
        context: Admitted,
        request: ResourceRequest,
        permit: OwnedSemaphorePermit,
    ) -> Pending<ResourceOutput> {
        let host = self.clone();
        let actor = context.actor.clone();
        let graph = context.graph.clone();
        start_owned(context, permit, false, async move {
            host.read(request, actor, graph).await
        })
    }
}

/// Register before returning the observation future: a caller can cancel or
/// expire without ever polling that future. Only read tools and resources
/// can stop before completion, including on a deployment of their graph.
fn start_owned<T, F>(
    context: Admitted,
    permit: OwnedSemaphorePermit,
    write: bool,
    operation: F,
) -> Pending<T>
where
    T: Send + 'static,
    F: Future<Output = Result<T, ApiError>> + Send + 'static,
{
    // Keep both cancellation polls small on a server worker's 2 MiB stack.
    let operation = Box::pin(operation);
    let graph = context.graph.clone();
    let read = context.observer.spawn_observed(
        (context.input, permit, context.graph),
        write,
        async move {
            tokio::select! {
                biased;
                error = graph.deployment_drain(), if !write => Err(error),
                result = operation => result,
            }
        },
    );
    Box::pin(async move {
        read.result()
            .await
            .map_err(|error| host_error(error, write))
    })
}

/// Project the canonical API contract before crossing the protocol boundary.
/// A failed write receipt must preserve its unknown effects even when the error
/// body itself cannot fit the MCP response bound.
fn host_error(mut error: ApiError, write: bool) -> HostError {
    if write && (error.completion_uncertain() || error.code == ErrorCode::ResultTooLarge) {
        error = error.after_owned_write();
    }
    project_error(error)
}

fn project_error(error: ApiError) -> HostError {
    let output = error.into_output();
    let status = output
        .http_status()
        .and_then(|status| StatusCode::from_u16(status).ok());
    // A body too large to send is replaced by the protocol layer with this
    // host's `result_too_large` refusal for the same call.
    HostError::from_output(status, &output)
}

/// MCP refusals use the server's one error-code and disposition registry.
fn protocol_error(error: ProtocolError, write: bool) -> ApiError {
    let unknown = "The write keeps running and its outcome is unknown. Before replaying it, read the target (`query` or `snapshot`, comparing `graph_commit_id`) or list the branch with `commits_list`, and replay a `mutate` with `if_graph_commit`.";
    let wait_ended = |code, reason: &str| {
        let mut error = ApiError::new(code, format!("{reason} {unknown}")).after_owned_write();
        error.completion_uncertain = true;
        error
    };
    match error {
        ProtocolError::Unauthenticated => ApiError::unauthorized(
            crate::challenge::Unauthenticated::NoCredential,
            "A verified bearer credential is required.",
        ),
        ProtocolError::MissingContext => ApiError::internal("MCP admission context is missing."),
        ProtocolError::Capacity => ApiError::too_many_requests(
            "The server is handling its maximum concurrent MCP tool calls.",
        ),
        ProtocolError::Cancelled if write => {
            wait_ended(ErrorCode::Cancelled, "The write's call was cancelled.")
        }
        ProtocolError::Cancelled => ApiError::new(ErrorCode::Cancelled, "The read was cancelled."),
        ProtocolError::Deadline if write => wait_ended(
            ErrorCode::DeadlineExceeded,
            "The write passed its 30 second wait.",
        ),
        ProtocolError::Deadline => ApiError::new(
            ErrorCode::DeadlineExceeded,
            "The read exceeded its 30 second deadline.",
        ),
        ProtocolError::ResultTooLarge
        | ProtocolError::ReadOverBudget(_)
        | ProtocolError::InvalidResult => {
            let error = match error {
                ProtocolError::ResultTooLarge => ApiError::new(
                    ErrorCode::ResultTooLarge,
                    "The result exceeds 1 MiB; use a narrower stored query.",
                ),
                ProtocolError::ReadOverBudget(budget) => ApiError::new(
                    ErrorCode::ResultTooLarge,
                    format!(
                        "The result exceeds the {budget} read budget, so none of it was sent. Narrow the read and run it again: add filters, lower `limit`, return fewer properties, or use a narrower stored query."
                    ),
                ),
                _ => ApiError::internal("could not encode MCP result"),
            };
            if write {
                error.after_owned_write()
            } else {
                error
            }
        }
    }
}

/// A successful `graphs` result. `setup` appears only on a successful empty
/// list and only when the operator configured `--mcp-setup-url`; the HTTP
/// discovery output stays unchanged.
#[derive(Serialize)]
struct McpGraphsOutput {
    #[serde(flatten)]
    discovery: crate::api::GraphDiscoveryOutput,
    #[serde(skip_serializing_if = "Option::is_none")]
    setup: Option<McpSetupHint>,
}

#[derive(Serialize)]
struct McpSetupHint {
    message: &'static str,
    url: String,
}

const SETUP_MESSAGE: &str = "No graph is visible to you yet. The user can create one on this page; creation happens there, not through these tools.";

fn graphs_output(
    discovery: crate::api::GraphDiscoveryOutput,
    setup_url: Option<&str>,
) -> McpGraphsOutput {
    let setup = setup_url
        .filter(|_| discovery.graphs.is_empty())
        .map(|url| McpSetupHint {
            message: SETUP_MESSAGE,
            url: url.to_owned(),
        });
    McpGraphsOutput { discovery, setup }
}

/// A handler's DTO, encoded under the memory cap; the protocol layer judges
/// its complete size by what the call did.
fn bounded_result<T: Serialize>(value: &T) -> Result<Encoded, ApiError> {
    Ok(Encoded::new(value))
}

async fn bounded_page(response: Response) -> Result<Encoded, ApiError> {
    Encoded::from_json_body(response.into_body())
        .await
        .map_err(|_| ApiError::internal("change page delivery failed"))
}

/// One tool call's work, in its own allocation.
type ToolFuture<'a> =
    std::pin::Pin<Box<dyn Future<Output = Result<Encoded, ApiError>> + Send + 'a>>;

/// Build one tool call's future on the heap, in a frame of its own. A single
/// future over every tool would be as large as the largest handler's, and the
/// frame that polls it reserves room for each arm's handler future: enough,
/// with the server's wrappers around it, to overflow a 2 MiB worker stack on
/// any tool call. Each arm's future instead starts here and the dispatch
/// holds only its pointer, so a tool call needs about the stack its HTTP
/// route needs.
#[inline(never)]
fn boxed<'a, F, Fut>(start: F) -> ToolFuture<'a>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<Encoded, ApiError>> + Send + 'a,
{
    Box::pin(start())
}

impl ServerHost {
    /// The MCP `graphs` listing, for the tool and the `omnigraph://graphs`
    /// resource alike: discovery plus the setup link on an empty list.
    async fn graphs(&self, actor: AuthenticatedActor) -> Result<McpGraphsOutput, ApiError> {
        let discovery = self.discover(actor).await?;
        let setup_url = self.state.mcp_settings().setup_url.as_deref();
        Ok(graphs_output(discovery, setup_url))
    }

    async fn execute(
        &self,
        request: ToolRequest,
        actor: AuthenticatedActor,
        input: IngressLease,
        graph: McpGraphRequest,
    ) -> Result<Encoded, ApiError> {
        // Reserve write ingress before decoding arguments, matching HTTP
        // admission and preserving refusal precedence.
        let ingress = if request.is_write() {
            let bytes = request
                .argument_bytes()
                .map_err(|_| ApiError::bad_request("invalid MCP tool arguments"))?;
            Some(self.write_ingress(bytes)?)
        } else {
            None
        };
        let write_ingress =
            || ingress.ok_or_else(|| ApiError::internal("MCP write admission is missing"));
        let call = request
            .parse()
            .map_err(|_| ApiError::bad_request("invalid MCP tool arguments"))?;
        let state = || State(self.state.clone());
        match call {
            ToolCall::Health => {
                boxed(|| async { bounded_result(&handlers::server_health().await.0) }).await
            }
            ToolCall::Graphs => {
                boxed(move || async move { bounded_result(&self.graphs(actor).await?) }).await
            }
            ToolCall::Schema(args) => {
                boxed(move || async move {
                    let (handle, actor) = self.graph(&args.graph, actor, &graph)?;
                    let output =
                        handlers::server_schema_get(Extension(handle), Some(Extension(actor)))
                            .await?;
                    bounded_result(&output.0)
                })
                .await
            }
            ToolCall::Queries(args) => {
                boxed(move || async move {
                    let (handle, actor) = self.graph(&args.graph, actor, &graph)?;
                    let output =
                        handlers::server_list_queries(Extension(handle), Some(Extension(actor)))
                            .await?;
                    bounded_result(&output.0)
                })
                .await
            }
            ToolCall::Query(args) => {
                boxed(move || async move {
                    let (handle, actor) = self.graph_with_grant(
                        &args.graph,
                        actor,
                        &graph,
                        handlers::GraphGrant::for_query(
                            args.query.is_none() && args.name.is_some(),
                        ),
                    )?;
                    let Some(query) = args.query else {
                        // A stored read, as `omnigraph query NAME` runs it.
                        let name = args.name.ok_or_else(|| {
                            ApiError::bad_request(
                                "query needs `query` (GQ source) or `name` (a stored read)",
                            )
                        })?;
                        let request = ApiJson(InvokeStoredQueryRequest {
                            params: args.params.map(Value::Object),
                            branch: args.branch,
                            from: None,
                            snapshot: args.snapshot,
                            expect_mutation: false,
                        });
                        let output = handlers::server_invoke_query(
                            state(),
                            Extension(handle),
                            Extension(input),
                            Some(Extension(actor)),
                            ApiPath(QueryNamePath { query_name: name }),
                            HeaderMap::new(),
                            request,
                        )
                        .await?;
                        return bounded_result(&output.0);
                    };
                    let request = request_body(json!({
                        "query": query,
                        "name": args.name,
                        "params": args.params,
                        "branch": args.branch,
                        "snapshot": args.snapshot,
                    }))?;
                    let output = handlers::server_query(
                        state(),
                        Extension(handle),
                        Some(Extension(actor)),
                        ApiJson(request),
                    )
                    .await?;
                    match output {
                        handlers::ReadDispatch::Rows(rows) => bounded_result(&rows),
                        handlers::ReadDispatch::Page(page) => bounded_page(page).await,
                    }
                })
                .await
            }
            ToolCall::Snapshot(args) => {
                boxed(move || async move {
                    let (handle, actor) = self.graph(&args.graph, actor, &graph)?;
                    let output = handlers::server_snapshot(
                        Extension(handle),
                        Some(Extension(actor)),
                        ApiQuery(crate::api::SnapshotQuery {
                            branch: args.branch,
                        }),
                    )
                    .await?;
                    bounded_result(&output.0)
                })
                .await
            }
            ToolCall::Access(args) => {
                boxed(move || async move {
                    let access = handlers::GraphAccess::capture(
                        &self.state,
                        graph_key(&args.graph)?,
                        Some(&actor),
                    )?;
                    let output = handlers::access_body(
                        &access,
                        Some(&actor),
                        crate::api::AccessQuery {
                            branch: args.branch,
                            target_branch: args.target_branch,
                        },
                    )?;
                    bounded_result(&output)
                })
                .await
            }
            ToolCall::BranchesList(args) => {
                boxed(move || async move {
                    let (handle, actor) = self.graph(&args.graph, actor, &graph)?;
                    let output = handlers::server_branch_list(
                        Extension(handle),
                        Some(Extension(actor)),
                        ApiQuery(crate::api::BranchListQuery {
                            detailed: args.detailed,
                        }),
                    )
                    .await?;
                    bounded_result(&output.0)
                })
                .await
            }
            ToolCall::CommitsList(args) => {
                boxed(move || async move {
                    let (handle, actor) = self.graph(&args.graph, actor, &graph)?;
                    let listing = match args.listing {
                        Some(listing) => request_body(Value::String(listing))?,
                        None => crate::api::CommitListing::History,
                    };
                    let output = handlers::server_commit_list(
                        Extension(handle),
                        Some(Extension(actor)),
                        ApiQuery(crate::api::CommitListQuery {
                            branch: args.branch,
                            listing,
                            limit: args.limit,
                            page_token: args.page_token,
                        }),
                    )
                    .await?;
                    bounded_result(&output.0)
                })
                .await
            }
            ToolCall::CommitsGet(args) => {
                boxed(move || async move {
                    let (handle, actor) = self.graph(&args.graph, actor, &graph)?;
                    let output = handlers::server_commit_show(
                        Extension(handle),
                        Some(Extension(actor)),
                        ApiPath(handlers::CommitPath {
                            commit_id: args.commit_id,
                        }),
                    )
                    .await?;
                    bounded_result(&output.0)
                })
                .await
            }
            ToolCall::CommitsChanges(args) => {
                boxed(move || async move {
                    let (handle, actor) = self.graph(&args.graph, actor, &graph)?;
                    let query = change_query(&[], &args.filters);
                    let output = handlers::server_commit_changes(
                        state(),
                        Extension(handle),
                        Some(Extension(actor)),
                        ApiPath(handlers::CommitPath {
                            commit_id: args.commit_id,
                        }),
                        RawQuery(query),
                    )
                    .await?;
                    bounded_page(output).await
                })
                .await
            }
            ToolCall::ChangesPoll(args) => {
                boxed(move || async move {
                    let (handle, actor) = self.graph(&args.graph, actor, &graph)?;
                    let query = change_query(
                        &[
                            ("branch", args.branch.as_deref()),
                            ("cursor", args.cursor.as_deref()),
                            ("start", args.start.as_deref()),
                        ],
                        &args.filters,
                    );
                    let output = handlers::server_changes_feed(
                        state(),
                        Extension(handle),
                        Some(Extension(actor)),
                        RawQuery(query),
                    )
                    .await?;
                    bounded_page(output).await
                })
                .await
            }
            ToolCall::Diff(args) => {
                boxed(move || async move {
                    let (handle, actor) = self.graph(&args.graph, actor, &graph)?;
                    let query = change_query(
                        &[
                            ("from", Some(args.from.as_str())),
                            ("to", Some(args.to.as_str())),
                        ],
                        &args.filters,
                    );
                    let output = handlers::server_diff(
                        state(),
                        Extension(handle),
                        Some(Extension(actor)),
                        RawQuery(query),
                    )
                    .await?;
                    bounded_page(output).await
                })
                .await
            }
            ToolCall::BranchesDiff(args) => {
                boxed(move || async move {
                    let (handle, actor) = self.graph(&args.graph, actor, &graph)?;
                    let query = change_query(
                        &[
                            ("source", Some(args.source.as_str())),
                            ("target", args.target.as_deref()),
                        ],
                        &args.filters,
                    );
                    let output = handlers::server_branch_diff(
                        state(),
                        Extension(handle),
                        Some(Extension(actor)),
                        RawQuery(query),
                    )
                    .await?;
                    bounded_page(output).await
                })
                .await
            }
            ToolCall::BranchesMergeBase(args) => {
                boxed(move || async move {
                    let (handle, actor) = self.graph(&args.graph, actor, &graph)?;
                    let query = change_query(
                        &[
                            ("source", Some(args.source.as_str())),
                            ("target", args.target.as_deref()),
                        ],
                        &ChangeFilters::default(),
                    );
                    let output = handlers::server_merge_base(
                        Extension(handle),
                        Some(Extension(actor)),
                        RawQuery(query),
                    )
                    .await?;
                    bounded_result(&output.0)
                })
                .await
            }
            ToolCall::BlobsStat(args) => {
                boxed(move || async move {
                    let (handle, actor) = self.graph(&args.graph, actor, &graph)?;
                    let query: crate::api::BlobReadQuery = request_body(json!({
                        "entity": args.entity,
                        "type": args.r#type,
                        "id": args.id,
                        "property": args.property,
                        "branch": args.branch,
                        "snapshot": args.snapshot,
                    }))?;
                    let response = handlers::server_blob_head(
                        Extension(handle),
                        Some(Extension(actor)),
                        HeaderMap::new(),
                        ApiQuery(query.clone()),
                    )
                    .await?;
                    bounded_result(&blob_stat_output(&query, &response)?)
                })
                .await
            }
            ToolCall::Mutate(args) => {
                boxed(move || async move {
                    let (handle, actor) = self.graph_with_grant(
                        &args.graph,
                        actor,
                        &graph,
                        handlers::GraphGrant::for_query(
                            args.query.is_none() && args.name.is_some(),
                        ),
                    )?;
                    let ingress = write_ingress()?;
                    let precondition = args
                        .if_graph_commit
                        .as_deref()
                        .map(graph_commit_precondition)
                        .transpose()?;
                    let Some(query) = args.query else {
                        // A stored mutation, as `omnigraph mutate NAME` runs it:
                        // the precondition selects the conditional route that
                        // requires it; the plain route refuses one.
                        let name = args.name.ok_or_else(|| {
                            ApiError::bad_request(
                                "mutate needs `query` (GQ source) or `name` (a stored mutation)",
                            )
                        })?;
                        let request = ApiJson(InvokeStoredQueryRequest {
                            params: args.params.map(Value::Object),
                            branch: args.branch,
                            from: args.from,
                            snapshot: None,
                            expect_mutation: true,
                        });
                        let path = ApiPath(QueryNamePath { query_name: name });
                        let output = match precondition {
                            Some(headers) => {
                                handlers::server_invoke_query_if_graph_commit(
                                    state(),
                                    Extension(handle),
                                    Extension(ingress),
                                    Some(Extension(actor)),
                                    path,
                                    headers,
                                    request,
                                )
                                .await?
                            }
                            None => {
                                handlers::server_invoke_query(
                                    state(),
                                    Extension(handle),
                                    Extension(ingress),
                                    Some(Extension(actor)),
                                    path,
                                    HeaderMap::new(),
                                    request,
                                )
                                .await?
                            }
                        };
                        return bounded_result(&output.0);
                    };
                    let request = ApiJson(request_body(json!({
                        "query": query,
                        "name": args.name,
                        "params": args.params,
                        "branch": args.branch,
                        "from": args.from,
                    }))?);
                    let output = match precondition {
                        Some(headers) => {
                            handlers::server_mutate_if_graph_commit(
                                state(),
                                Extension(handle),
                                Extension(ingress),
                                Some(Extension(actor)),
                                headers,
                                request,
                            )
                            .await?
                        }
                        None => {
                            handlers::server_mutate(
                                state(),
                                Extension(handle),
                                Extension(ingress),
                                Some(Extension(actor)),
                                HeaderMap::new(),
                                request,
                            )
                            .await?
                        }
                    };
                    bounded_result(&output.0)
                })
                .await
            }
            ToolCall::Load(args) => {
                boxed(move || async move {
                    let (handle, actor) = self.graph(&args.graph, actor, &graph)?;
                    let ingress = write_ingress()?;
                    let request = IngestRequest {
                        branch: args.branch,
                        from: args.from,
                        mode: args.mode.parse().map_err(ApiError::bad_request)?,
                        data: args.data,
                    };
                    let route = if args.check.unwrap_or(false) {
                        handlers::LoadRoute::Check
                    } else {
                        handlers::LoadRoute::Write
                    };
                    let output = handlers::run_json_load(
                        route,
                        self.state.clone(),
                        handle,
                        ingress,
                        Some(&actor),
                        request,
                    )
                    .await?;
                    bounded_result(&output)
                })
                .await
            }
            ToolCall::BlobsClear(args) => {
                boxed(move || async move {
                    let (handle, actor) = self.graph(&args.graph, actor, &graph)?;
                    let ingress = write_ingress()?;
                    let query = request_body(json!({
                        "entity": args.entity,
                        "type": args.r#type,
                        "id": args.id,
                        "property": args.property,
                        "branch": args.branch,
                    }))?;
                    // The route's `If-Match` field, parsed by the route's own rule.
                    let mut headers = HeaderMap::new();
                    if let Some(tags) = args.if_match {
                        headers.insert(
                            header::IF_MATCH,
                            HeaderValue::from_str(&tags).map_err(|_| {
                                ApiError::bad_request("if_match is not a valid If-Match value")
                            })?,
                        );
                    }
                    let output = handlers::blob_clear_body(
                        &self.state,
                        &handle,
                        ingress,
                        Some(&actor),
                        &headers,
                        query,
                    )
                    .await?;
                    bounded_result(&output)
                })
                .await
            }
            ToolCall::BranchesCreate(args) => {
                boxed(move || async move {
                    let (handle, actor) = self.graph(&args.graph, actor, &graph)?;
                    let ingress = write_ingress()?;
                    let output = handlers::server_branch_create(
                        state(),
                        Extension(handle),
                        Extension(ingress),
                        Some(Extension(actor)),
                        ApiJson(crate::api::BranchCreateRequest {
                            from: args.from,
                            from_commit: args.from_commit,
                            name: args.name,
                        }),
                    )
                    .await?;
                    bounded_result(&output.0)
                })
                .await
            }
            ToolCall::BranchesDelete(args) => {
                boxed(move || async move {
                    let (handle, actor) = self.graph(&args.graph, actor, &graph)?;
                    let ingress = write_ingress()?;
                    let output = handlers::server_branch_delete(
                        state(),
                        Extension(handle),
                        Extension(ingress),
                        Some(Extension(actor)),
                        ApiPath(handlers::BranchPath {
                            branch_name: args.name,
                        }),
                    )
                    .await?;
                    bounded_result(&output.0)
                })
                .await
            }
            ToolCall::BranchesMerge(args) => {
                boxed(move || async move {
                    let (handle, actor) = self.graph(&args.graph, actor, &graph)?;
                    let ingress = write_ingress()?;
                    let request = request_body(json!({
                        "source": args.source,
                        "target": args.target,
                    }))?;
                    let output = handlers::server_branch_merge(
                        state(),
                        Extension(handle),
                        Extension(ingress),
                        Some(Extension(actor)),
                        ApiJson(request),
                    )
                    .await?;
                    bounded_result(&output.0)
                })
                .await
            }
            ToolCall::CommitsPublish(args) => {
                boxed(move || async move {
                    let (handle, actor) = self.graph(&args.graph, actor, &graph)?;
                    let ingress = write_ingress()?;
                    let output = handlers::server_commit_publish(
                        state(),
                        Extension(handle),
                        Extension(ingress),
                        Some(Extension(actor)),
                        ApiPath(handlers::CommitPath {
                            commit_id: args.commit_id,
                        }),
                    )
                    .await?;
                    bounded_result(&output.0)
                })
                .await
            }
            ToolCall::CommitsDrop(args) => {
                boxed(move || async move {
                    let (handle, actor) = self.graph(&args.graph, actor, &graph)?;
                    let ingress = write_ingress()?;
                    handlers::server_commit_drop(
                        state(),
                        Extension(handle),
                        Extension(ingress),
                        Some(Extension(actor)),
                        ApiPath(handlers::CommitPath {
                            commit_id: args.commit_id,
                        }),
                    )
                    .await?;
                    // The route answers 204; structured content must be an object.
                    bounded_result(&json!({}))
                })
                .await
            }
        }
    }

    /// One resource body and its media type, from the same handler and policy
    /// action as the matching tool.
    async fn read(
        &self,
        resource: ResourceRequest,
        actor: AuthenticatedActor,
        graph: McpGraphRequest,
    ) -> Result<(&'static str, String), ApiError> {
        match resource {
            ResourceRequest::Graphs => {
                Ok(("application/json", pretty(&self.graphs(actor).await?)?))
            }
            ResourceRequest::Schema(name) => {
                let (handle, actor) = self.graph(&name, actor, &graph)?;
                let output =
                    handlers::server_schema_get(Extension(handle), Some(Extension(actor))).await?;
                Ok(("text/plain", output.0.schema_source))
            }
            ResourceRequest::Branches(name) => {
                let (handle, actor) = self.graph(&name, actor, &graph)?;
                let output = handlers::server_branch_list(
                    Extension(handle),
                    Some(Extension(actor)),
                    ApiQuery(Default::default()),
                )
                .await?;
                Ok(("application/json", pretty(&output.0)?))
            }
        }
    }

    /// Graph ids and names. An identity credential uses `GET /graphs/discovery`,
    /// which admits every identity; any other credential uses `GET /graphs`
    /// under the `graph_list` action, narrowed to the same two fields.
    async fn discover(
        &self,
        actor: AuthenticatedActor,
    ) -> Result<crate::api::GraphDiscoveryOutput, ApiError> {
        let state = State(self.state.clone());
        if actor.is_identity() {
            return Ok(
                handlers::server_graphs_discovery(state, Some(Extension(actor)))
                    .await?
                    .0,
            );
        }
        let listed = handlers::server_graphs_list(state, Some(Extension(actor)))
            .await?
            .0;
        Ok(crate::api::GraphDiscoveryOutput {
            graphs: listed
                .graphs
                .into_iter()
                .map(|graph| crate::api::GraphDiscoveryEntry {
                    display_name: graph.graph_id.clone(),
                    graph_id: graph.graph_id,
                })
                .collect(),
        })
    }

    /// A write reserves write ingress for its argument bytes, as the write's
    /// HTTP route does at admission; the handler's per-actor admission and
    /// owned-write registration follow unchanged.
    fn write_ingress(&self, bytes: usize) -> Result<IngressLease, ApiError> {
        self.state
            .workload
            .try_ingress(bytes as u64)
            .map_err(ApiError::from_workload_reject)
    }

    fn graph(
        &self,
        name: &str,
        actor: AuthenticatedActor,
        graph: &McpGraphRequest,
    ) -> Result<(GraphRequest, AuthenticatedActor), ApiError> {
        self.graph_with_grant(name, actor, graph, handlers::GraphGrant::AnyAction)
    }

    fn graph_with_grant(
        &self,
        name: &str,
        actor: AuthenticatedActor,
        graph: &McpGraphRequest,
        grant: handlers::GraphGrant,
    ) -> Result<(GraphRequest, AuthenticatedActor), ApiError> {
        let handle = handlers::resolve_registered_graph(
            &self.state,
            &graph_key(name)?,
            Some(&actor),
            grant,
        )?;
        graph.set(handle.clone())?;
        Ok((handle, actor))
    }
}

fn graph_key(name: &str) -> Result<GraphKey, ApiError> {
    GraphId::try_from(name)
        .map(GraphKey::cluster)
        .map_err(|error| ApiError::bad_request(error.to_string()))
}

fn pretty<T: Serialize>(value: &T) -> Result<String, ApiError> {
    serde_json::to_string_pretty(value)
        .map_err(|_| ApiError::internal("could not encode MCP resource"))
}

/// A route's typed request body, built from tool arguments through the same
/// deserializer its JSON extractor uses.
fn request_body<T: serde::de::DeserializeOwned>(value: Value) -> Result<T, ApiError> {
    serde_json::from_value(value).map_err(|_| ApiError::bad_request("invalid MCP tool arguments"))
}

/// `if_graph_commit` as the one `Omnigraph-If-Graph-Commit` header a
/// conditional route requires; that route judges the value, so an empty or
/// malformed one is refused there rather than dropped here.
fn graph_commit_precondition(head: &str) -> Result<HeaderMap, ApiError> {
    let value = HeaderValue::from_str(head)
        .map_err(|_| ApiError::bad_request("if_graph_commit is not a valid commit id"))?;
    let mut headers = HeaderMap::new();
    headers.insert(crate::api::GRAPH_COMMIT_PRECONDITION_HEADER, value);
    Ok(headers)
}

/// `blob stat`'s JSON for a `HEAD /blob` answer, read from its headers as the
/// CLI reads them: a managed value's length, validator and snapshot, or an
/// external value's location and snapshot. Without conditional request
/// headers the route answers no other success.
fn blob_stat_output(
    query: &crate::api::BlobReadQuery,
    response: &Response,
) -> Result<crate::api::BlobStatOutput, ApiError> {
    let value = |name: &str| {
        response
            .headers()
            .get(name)
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| ApiError::internal("the Blob stat answer omitted a header"))
    };
    let snapshot = value(crate::api::SNAPSHOT_ID_HEADER)?;
    match response.status() {
        StatusCode::OK => {
            let size = value(header::CONTENT_LENGTH.as_str())?
                .parse::<u64>()
                .map_err(|_| ApiError::internal("the Blob stat answer has an invalid length"))?;
            Ok(crate::api::BlobStatOutput::managed(
                query,
                snapshot,
                size,
                value(header::ETAG.as_str())?,
            ))
        }
        StatusCode::FOUND => Ok(crate::api::BlobStatOutput::external(
            query,
            snapshot,
            value(header::LOCATION.as_str())?,
        )),
        _ => Err(ApiError::internal("unexpected Blob stat answer")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::sync::Semaphore;

    /// The body a refusal's tool result carries, `{"error", "status"}`.
    fn error_body(error: HostError) -> Value {
        let mut body = json!({"error": error.body().cloned().expect("the body encodes")});
        if let Some(status) = error.status() {
            body["status"] = json!(status.as_u16());
        }
        assert!(body.get("outcome_unknown").is_none(), "{body}");
        body
    }

    #[test]
    fn a_write_whose_wait_ends_first_reports_an_unknown_outcome() {
        let unknown = json!({"effects": "unknown", "action": "reconcile"});
        for refusal in [ProtocolError::Cancelled, ProtocolError::Deadline] {
            let body = error_body(project_error(protocol_error(refusal, true)));
            assert_eq!(body["status"], 500, "{body}");
            assert_eq!(body["error"]["code"], "outcome_unknown", "{body}");
            assert_eq!(body["error"]["disposition"], unknown, "{body}");
        }
        // A handler failure the server cannot settle is an unknown outcome
        // for a write only; a refusal before effects remains a known one.
        for (error, write, code, disposition) in [
            (ApiError::internal("lost"), true, "outcome_unknown", unknown),
            (
                ApiError::bad_request("refused"),
                true,
                "bad_request",
                json!({"effects": "none", "action": "fix"}),
            ),
            (
                ApiError::internal("lost"),
                false,
                "internal",
                json!({"effects": "none", "action": "refresh"}),
            ),
        ] {
            let body = error_body(host_error(error, write));
            assert_eq!(body["error"]["code"], code, "{body}");
            assert_eq!(body["error"]["disposition"], disposition, "{body}");
        }
    }

    /// `blobs_stat` reads the HEAD answer's headers as the CLI does, for a
    /// managed and an external value; a missing header or another status is
    /// the server's own failure, never a guessed body.
    #[test]
    fn blob_stat_reads_a_head_answer_as_the_cli_does() {
        let query: crate::api::BlobReadQuery = serde_json::from_value(
            json!({"entity":"node","type":"Doc","id":"a","property":"body","branch":"main"}),
        )
        .unwrap();
        let answer = |status, headers: &[(&'static str, &str)]| {
            let mut response = StatusCode::into_response(status);
            for (name, value) in headers {
                response
                    .headers_mut()
                    .insert(*name, HeaderValue::from_str(value).unwrap());
            }
            response
        };
        let selector = json!({"entity":"node","type":"Doc","id":"a","property":"body"});
        let target = json!({"branch":"main","resolved_snapshot":"s1"});
        let managed = answer(
            StatusCode::OK,
            &[
                ("content-length", "5"),
                ("etag", "\"e1\""),
                ("omnigraph-snapshot-id", "s1"),
            ],
        );
        assert_eq!(
            serde_json::to_value(blob_stat_output(&query, &managed).unwrap()).unwrap(),
            json!({"selector":selector,"kind":"managed","size":5,"etag":"\"e1\"","target":target})
        );
        let external = answer(
            StatusCode::FOUND,
            &[
                ("location", "s3://bucket/key"),
                ("omnigraph-snapshot-id", "s1"),
            ],
        );
        assert_eq!(
            serde_json::to_value(blob_stat_output(&query, &external).unwrap()).unwrap(),
            json!({"selector":selector,"kind":"external","uri":"s3://bucket/key","target":target})
        );
        for response in [
            answer(
                StatusCode::OK,
                &[("etag", "\"e1\""), ("omnigraph-snapshot-id", "s1")],
            ),
            answer(StatusCode::FOUND, &[("omnigraph-snapshot-id", "s1")]),
            answer(StatusCode::NOT_MODIFIED, &[("omnigraph-snapshot-id", "s1")]),
        ] {
            let error = blob_stat_output(&query, &response).unwrap_err();
            assert_eq!(error.code, ErrorCode::Internal);
        }
    }

    #[test]
    fn protocol_refusals_use_the_server_error_registry() {
        for write in [false, true] {
            for (refusal, status, code, action) in [
                (
                    ProtocolError::Unauthenticated,
                    Some(401),
                    "unauthorized",
                    "fix",
                ),
                (
                    ProtocolError::MissingContext,
                    Some(500),
                    "internal",
                    "refresh",
                ),
                (
                    ProtocolError::Capacity,
                    Some(429),
                    "too_many_requests",
                    "retry",
                ),
            ] {
                let body = error_body(project_error(protocol_error(refusal, write)));
                assert_eq!(body["status"], json!(status), "{body}");
                assert_eq!(body["error"]["code"], code, "{body}");
                assert_eq!(
                    body["error"]["disposition"],
                    json!({"effects": "none", "action": action}),
                    "{body}"
                );
            }
        }
        for (refusal, code, action) in [
            (ProtocolError::Cancelled, "cancelled", "retry"),
            (ProtocolError::Deadline, "deadline_exceeded", "retry"),
            (ProtocolError::ResultTooLarge, "result_too_large", "fix"),
            (
                ProtocolError::ReadOverBudget(omnigraph_mcp::ReadBudget::DEFAULT),
                "result_too_large",
                "fix",
            ),
        ] {
            let body = error_body(project_error(protocol_error(refusal, false)));
            assert!(body.get("status").is_none(), "{body}");
            assert_eq!(body["error"]["code"], code, "{body}");
            assert_eq!(
                body["error"]["disposition"],
                json!({"effects": "none", "action": action}),
                "{body}"
            );
        }
    }

    #[test]
    fn graphs_adds_a_setup_link_only_to_a_successful_empty_list_when_configured() {
        let empty = || crate::api::GraphDiscoveryOutput { graphs: Vec::new() };
        let one = crate::api::GraphDiscoveryOutput {
            graphs: vec![crate::api::GraphDiscoveryEntry {
                graph_id: "brain".into(),
                display_name: "brain".into(),
            }],
        };
        let url = "https://example.com/setup";
        let with_setup = serde_json::to_value(graphs_output(empty(), Some(url))).unwrap();
        assert_eq!(with_setup["graphs"], json!([]));
        assert_eq!(with_setup["setup"]["url"], json!(url));
        assert_eq!(with_setup["setup"]["message"], json!(SETUP_MESSAGE));
        let listed = serde_json::to_value(graphs_output(one, Some(url))).unwrap();
        assert!(listed.get("setup").is_none());
        let unconfigured = serde_json::to_value(graphs_output(empty(), None)).unwrap();
        assert_eq!(unconfigured, json!({"graphs": []}));
    }

    #[test]
    fn a_read_over_budget_names_the_budget_and_how_to_narrow() {
        let budget = omnigraph_mcp::ReadBudget::new(128 * 1024).unwrap();
        let error = protocol_error(ProtocolError::ReadOverBudget(budget), false);
        assert_eq!(error.code, ErrorCode::ResultTooLarge);
        let output = serde_json::to_value(error.into_output()).unwrap();
        let message = output["error"].as_str().unwrap_or_default().to_owned();
        assert!(message.contains("128 KiB read budget"), "{message}");
        assert!(message.contains("Narrow the read"), "{message}");
        assert!(message.contains("`limit`"), "{message}");
    }

    #[tokio::test]
    async fn change_page_obeys_the_tool_result_limit_and_stops_on_failure() {
        use axum::body::Body;
        use futures::stream;
        for extra in [0, 1] {
            let inner = "x".repeat(omnigraph_mcp::RESULT_BYTES - 2 + extra);
            let encoded = serde_json::to_vec(&inner).unwrap();
            let chunks = encoded
                .chunks(32 * 1024)
                .map(|chunk| Ok::<_, std::io::Error>(chunk.to_vec()))
                .collect::<Vec<_>>();
            let output = bounded_page(Response::new(Body::from_stream(stream::iter(chunks))))
                .await
                .unwrap();
            assert_eq!(output, Encoded::new(&inner));
        }
        let broken = Body::from_stream(stream::iter([
            Ok("[]"),
            Err(std::io::Error::other("lost frame")),
        ]));
        assert!(bounded_page(Response::new(broken)).await.is_err());
    }

    /// A DTO or an error body past the memory cap is not kept: the protocol
    /// layer, which judges every complete response, replaces it with this
    /// host's `result_too_large` refusal for the same call, which a write
    /// must reconcile.
    #[test]
    fn oversized_tool_results_and_error_bodies_preserve_write_effects() {
        let over = omnigraph_mcp::RESULT_BYTES + 1;
        assert!(
            Encoded::new(&json!({"text": "x".repeat(over)}))
                .as_value()
                .is_none()
        );
        for write in [false, true] {
            let disposition = if write {
                json!({"effects": "unknown", "action": "reconcile"})
            } else {
                json!({"effects": "none", "action": "fix"})
            };
            let refused = host_error(ApiError::bad_request("x".repeat(over)), write);
            assert!(refused.body().is_none());
            assert_eq!(refused.status(), Some(StatusCode::BAD_REQUEST));
            let body = error_body(project_error(protocol_error(
                ProtocolError::ResultTooLarge,
                write,
            )));
            assert!(body.get("status").is_none(), "{body}");
            assert_eq!(body["error"]["code"], "result_too_large", "{body}");
            assert_eq!(body["error"]["disposition"], disposition, "{body}");
        }
    }

    #[tokio::test]
    async fn mcp_observation_loss_interrupts_only_reads_issue_1744() {
        tokio::time::timeout(Duration::from_secs(10), async {
            use crate::operations::OperationRuntime;
            use crate::workload::{WorkloadController, WorkloadSnapshot};

            enum End {
                Cancel,
                Timeout,
                Deploy,
            }
            for (write, end) in [
                (true, End::Cancel),
                (true, End::Timeout),
                (false, End::Cancel),
                (false, End::Timeout),
                (false, End::Deploy),
            ] {
                let workload = WorkloadController::with_defaults();
                let operations = OperationRuntime::with_read_limit(2);
                let temp = tempfile::TempDir::new().unwrap();
                let uri = temp.path().join("graph").to_string_lossy().into_owned();
                let engine =
                    omnigraph::db::Omnigraph::init(&uri, "node Person { name: String @key }\n")
                        .await
                        .unwrap();
                let service = ServerHost {
                    state: AppState::new_single(uri, engine, Vec::new(), None, workload.clone())
                        .with_operations(operations.clone()),
                };
                let slots = Arc::new(Semaphore::new(1));
                let key = GraphKey::cluster(GraphId::try_from("default").unwrap());
                let registry = service.state.routing.registry.clone();
                let execution_key = key.clone();
                let execution_runtime = operations.clone();
                let graph = McpGraphRequest::default();
                let execution_graph = graph.clone();
                let (select, selected) = tokio::sync::oneshot::channel();
                let (entered, started) = tokio::sync::oneshot::channel();
                let (release, held) = tokio::sync::oneshot::channel();
                let response = start_owned(
                    Admitted {
                        actor: AuthenticatedActor::cluster_static(Arc::from("mcp-test")),
                        observer: operations.try_observe().unwrap(),
                        input: workload.try_read_ingress(17).unwrap(),
                        graph,
                    },
                    slots.clone().try_acquire_owned().unwrap(),
                    write,
                    async move {
                        // Graph resolution can happen after MCP cancellation
                        // has already returned its error to the HTTP task.
                        selected.await.unwrap();
                        let crate::registry::RegistryCapture::Ready(request) = registry
                            .capture(&execution_runtime, &execution_key)
                            .unwrap()
                        else {
                            panic!("fixture graph must be available");
                        };
                        assert!(execution_graph.set(request).is_ok());
                        entered.send(()).unwrap();
                        held.await.unwrap();
                        bounded_result(&json!({"finished": true}))
                    },
                );
                // A selected read must release a held graph. A write must
                // run even when its waiter is lost before graph selection.
                let start = async move {
                    select.send(()).unwrap();
                    started.await.unwrap();
                };
                tokio::pin!(start);
                if !write {
                    start.as_mut().await;
                }
                let deploy = || {
                    service
                        .state
                        .routing
                        .registry
                        .prepare_deployment_transition(
                            &operations,
                            std::slice::from_ref(&key),
                            tokio::time::Instant::now() + Duration::from_secs(2),
                        )
                        .unwrap()
                        .close()
                        .unwrap()
                };
                match end {
                    End::Cancel => drop(response),
                    End::Timeout => assert!(
                        tokio::time::timeout(Duration::ZERO, response)
                            .await
                            .is_err()
                    ),
                    End::Deploy => {
                        let transition = deploy();
                        let Err(error) = response.await else {
                            panic!("draining a graph must interrupt an active MCP read");
                        };
                        assert_eq!(error_body(error)["error"]["code"], "graph_unavailable");
                        transition.wait_requests().await.unwrap();
                    }
                }
                if !write {
                    assert!(operations.wait_logical_owners().await);
                    assert!(release.send(()).is_err());
                    assert_eq!(slots.available_permits(), 1);
                    assert_eq!(workload.snapshot(), WorkloadSnapshot::default());
                    continue;
                }
                start.await;
                let transition = deploy();
                let settled = transition.wait_requests();
                tokio::pin!(settled);
                assert!(futures::poll!(&mut settled).is_pending());
                assert_eq!(operations.snapshot().active_reads, 1);
                assert_eq!(workload.snapshot().read_ingress_bytes, 17);
                assert_eq!(slots.available_permits(), 0);
                assert!(slots.clone().try_acquire_owned().is_err());
                operations.close();
                assert!(matches!(
                    settled.await,
                    Err(crate::serving::ServingTransitionError::ProcessClosed)
                ));
                let shutdown = operations.wait_logical_owners();
                tokio::pin!(shutdown);
                assert!(futures::poll!(&mut shutdown).is_pending());
                release.send(()).unwrap();
                assert!(shutdown.await);
                assert_eq!(slots.available_permits(), 1);
                assert_eq!(workload.snapshot(), WorkloadSnapshot::default());
            }
        })
        .await
        .expect("MCP read did not settle");
    }
}

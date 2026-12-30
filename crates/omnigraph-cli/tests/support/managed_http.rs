#![allow(dead_code)]

use serde_json::Value;
use std::io::{BufRead, BufReader, Read};
use std::thread::sleep;
use std::time::Duration;

/// A bounded HTTP fixture for actual CLI processes. It records every request,
/// including unexpected follow-up calls, without requiring a managed service.
pub struct IntentApiFixture {
    _tls: super::tls_gateway::TlsGateway,
    pub origin: String,
    /// Backing HTTP listener for non-CLI mock storage/embedding dependencies.
    /// CLI control and graph requests must use the HTTPS origin and a target.
    pub http_origin: String,
    requests: std::sync::Arc<std::sync::Mutex<Vec<IntentRequest>>>,
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
    reply_count: Option<usize>,
    graph: bool,
    session: Option<std::sync::Arc<std::sync::Mutex<Value>>>,
    forwarded_responses: std::sync::Arc<std::sync::Mutex<Vec<IntentReply>>>,
    /// `None` until a test opts in with [`Self::tolerating_truncated_bodies`]:
    /// a body that ends before its Content-Length then fails the fixture.
    /// Once opted in, such requests are counted, neither recorded nor
    /// answered, since no server can act on one.
    truncated: std::sync::Arc<std::sync::Mutex<Option<usize>>>,
}

#[derive(Debug, Clone)]
pub struct IntentRequest {
    pub method: String,
    pub path: String,
    pub headers: std::collections::BTreeMap<String, String>,
    pub body: Value,
    pub raw_body: Vec<u8>,
}

#[derive(Clone)]
pub struct IntentReply {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

/// Delivery faults applied only after a real server's successful merge, Blob
/// write or commit control reply has been fully read. They cannot stand in for cancelling a
/// server request.
#[derive(Debug, Clone, Copy)]
pub enum MergeDeliveryFault {
    Disconnect,
    Truncate,
    GatewayTimeout,
    CallerWait,
}

/// Faults on a real deployment submission; all observation requests pass through.
#[derive(Debug, Clone, Copy)]
pub enum DeploymentDeliveryFault {
    PassThrough,
    DisconnectBeforeAcceptance,
    DisconnectAfterAcceptance,
    WaitAfterAcceptance,
}

enum Forwarding {
    Merge(String, MergeDeliveryFault),
    Deployment(String, DeploymentDeliveryFault),
}

impl Forwarding {
    fn upstream(&self) -> &str {
        match self {
            Self::Merge(upstream, _) | Self::Deployment(upstream, _) => upstream,
        }
    }
}

impl IntentReply {
    pub fn json(status: u16, body: Value) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: serde_json::to_vec(&body).unwrap(),
        }
    }
}

impl IntentApiFixture {
    pub fn new(replies: Vec<IntentReply>) -> Self {
        Self::start(replies, None, Duration::ZERO, false)
    }

    /// Exercise request deadlines without introducing another HTTP fixture.
    /// Delays stay bounded even when a caller times out before the response.
    pub fn with_response_delay(replies: Vec<IntentReply>, delay: Duration) -> Self {
        assert!(delay <= Duration::from_secs(32), "fixture delay bound");
        Self::start(replies, None, delay, false)
    }

    pub fn with_session(replies: Vec<IntentReply>, session: Value) -> Self {
        Self::start(replies, Some(session), Duration::ZERO, false)
    }

    /// Hold the first scripted reply while the session lookup answers at once.
    pub fn with_session_and_first_reply_delay(
        replies: Vec<IntentReply>,
        session: Value,
        delay: Duration,
    ) -> Self {
        assert!(delay <= Duration::from_secs(32), "fixture delay bound");
        Self::start_with_origin(
            |_| replies,
            Some(session),
            Duration::ZERO,
            false,
            None,
            None,
            Some((0, delay)),
        )
    }

    /// Graph data fixtures answer public discovery without consuming a scripted
    /// reply. Control-plane and OAuth fixtures retain their separate protocol.
    pub fn graph(replies: Vec<IntentReply>) -> Self {
        Self::start(replies, None, Duration::ZERO, true)
    }

    /// Change fixture state before the first discovery response without races
    /// between a test thread and the client receiving that response.
    pub fn graph_with_discovery_hook(
        replies: Vec<IntentReply>,
        before_discovery: impl FnOnce() + Send + 'static,
    ) -> Self {
        Self::start_with_origin(
            |_| replies,
            None,
            Duration::ZERO,
            true,
            None,
            Some(Box::new(before_discovery)),
            None,
        )
    }

    pub fn graph_with_response_delay(replies: Vec<IntentReply>, delay: Duration) -> Self {
        assert!(delay <= Duration::from_secs(32), "fixture delay bound");
        Self::start(replies, None, delay, true)
    }

    /// Forward discovery and one graph write to an actual server, then break
    /// only delivery of its successful response. Unexpected calls stay counted.
    pub fn graph_merge_proxy(upstream: &str, fault: MergeDeliveryFault) -> Self {
        Self::start_with_origin(
            |_| Vec::new(),
            None,
            Duration::ZERO,
            true,
            Some(Forwarding::Merge(
                super::tls_gateway::http_upstream(upstream),
                fault,
            )),
            None,
            None,
        )
    }

    /// Forward discovery and one Blob put or clear to an actual server, then
    /// break only delivery of its successful receipt.
    pub fn graph_blob_write_proxy(upstream: &str, fault: MergeDeliveryFault) -> Self {
        Self::graph_merge_proxy(upstream, fault)
    }

    pub fn graph_deployment_proxy(upstream: &str, fault: DeploymentDeliveryFault) -> Self {
        Self::start_with_origin(
            |_| Vec::new(),
            None,
            Duration::ZERO,
            true,
            Some(Forwarding::Deployment(
                super::tls_gateway::http_upstream(upstream),
                fault,
            )),
            None,
            None,
        )
    }

    fn start(
        replies: Vec<IntentReply>,
        session: Option<Value>,
        delay: Duration,
        graph: bool,
    ) -> Self {
        Self::start_with_origin(|_| replies, session, delay, graph, None, None, None)
    }

    /// Build replies after binding the exact origin, for origin-bound signed claims.
    pub fn with_origin(replies: impl FnOnce(&str) -> Vec<IntentReply>) -> Self {
        Self::start_with_origin(replies, None, Duration::ZERO, false, None, None, None)
    }

    /// Actual CLI resource acquisition, without persistent credentials. These
    /// fixture JWTs carry exact issuance metadata; the graph fixture owns
    /// transport assertions, not cryptographic server qualification.
    pub fn identity_issuer(endpoint: &str, count: usize) -> (Self, Vec<String>) {
        Self::identity_issuer_with_renewal_delay(endpoint, count, Duration::ZERO)
    }

    /// Hold the second issuance while continuing to answer concurrent requests.
    pub fn identity_issuer_with_renewal_delay(
        endpoint: &str,
        count: usize,
        delay: Duration,
    ) -> (Self, Vec<String>) {
        Self::identity_issuer_for(endpoint, count, delay, false)
    }

    /// The same resource issuer with a verified non-human session.
    pub fn workload_identity_issuer(endpoint: &str, count: usize) -> (Self, Vec<String>) {
        Self::identity_issuer_for(endpoint, count, Duration::ZERO, true)
    }

    fn identity_issuer_for(
        endpoint: &str,
        count: usize,
        delay: Duration,
        workload: bool,
    ) -> (Self, Vec<String>) {
        assert!(delay <= Duration::from_secs(2));
        use base64::Engine;
        use base64::engine::general_purpose::URL_SAFE_NO_PAD;
        use serde_json::json;
        use time::{OffsetDateTime, format_description::well_known::Rfc3339};
        let mut tokens = Vec::new();
        let mut session = json!({"data":{"principal_id":"principal-one","account_id":"account-one"},
            "meta":{"provenance":"service_db","assurance":"verified_workload"}});
        if workload {
            session["data"]["kind"] = json!("automation");
            session["data"]["provider_client_id"] = json!("client-one");
            session["data"]["subject"] = json!("oauth:issuer:client-one");
            session["data"]["expires_at"] = json!(
                (OffsetDateTime::now_utc() + time::Duration::minutes(10))
                    .format(&Rfc3339)
                    .unwrap()
            );
        }
        let api = Self::start_with_origin(
            |origin| {
                (0..count)
                    .map(|index| {
                        let now = OffsetDateTime::now_utc();
                        let kid = "a".repeat(64);
                        let header = json!({"typ":"JWT","alg":"ES256","kid":kid});
                        let claims = json!({"version":2,"iss":origin,"aud":"urn:omnigraph:data:managed-test",
                            "sub":"principal-one","account_id":"account-one","cluster_id":"managed-test",
                            "cluster_incarnation":"inc-one","principal_kind":if workload {"automation"} else {"human"},"assurance":if workload {"verified_workload"} else {"verified_human"},
                            "iat":now.unix_timestamp(),"exp":now.unix_timestamp()+if workload {300} else {3600},"jti":format!("fixture-{index}")});
                        let token = format!("{}.{}.signature", URL_SAFE_NO_PAD.encode(header.to_string()), URL_SAFE_NO_PAD.encode(claims.to_string()));
                        tokens.push(token.clone());
                        IntentReply::json(200, json!({"data":{"version":2,"cluster_id":"managed-test",
                            "endpoint":endpoint,"token":token,"expires_at":(now + time::Duration::seconds(if workload {300} else {3600})).format(&Rfc3339).unwrap(),
                            "kid":kid,"actor":"principal:principal-one"},
                            "meta":{"cluster_id":"managed-test","incarnation":"inc-one"}}))
                    })
                    .collect()
            },
            Some(session),
            Duration::ZERO,
            false,
            None,
            None,
            (!delay.is_zero()).then_some((1, delay)),
        );
        (api, tokens)
    }

    fn start_with_origin(
        replies: impl FnOnce(&str) -> Vec<IntentReply>,
        session: Option<Value>,
        delay: Duration,
        graph: bool,
        forwarding: Option<Forwarding>,
        mut before_discovery: Option<Box<dyn FnOnce() + Send>>,
        delayed_reply: Option<(usize, Duration)>,
    ) -> Self {
        use std::io::Write;
        use std::sync::atomic::Ordering;
        use std::sync::{Arc, Mutex};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let http_origin = format!("http://{}", listener.local_addr().unwrap());
        let tls = super::tls_gateway::TlsGateway::new(&http_origin);
        let origin = tls.origin.clone();
        let replies = replies(&origin);
        let reply_count = match &forwarding {
            Some(Forwarding::Merge(..)) => Some(1),
            Some(Forwarding::Deployment(..)) => None,
            None => Some(replies.len()),
        };
        let requests = Arc::new(Mutex::new(Vec::new()));
        let received = requests.clone();
        let truncated = Arc::new(Mutex::new(None::<usize>));
        let truncated_bodies = truncated.clone();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stopped = stop.clone();
        let session = session.map(|s| Arc::new(Mutex::new(s)));
        let session_response = session.clone();
        let forwarded_responses = Arc::new(Mutex::new(Vec::new()));
        let captured_responses = forwarded_responses.clone();
        let thread = std::thread::spawn(move || {
            let mut replies = std::collections::VecDeque::from(replies);
            let mut reply_index = 0;
            let mut delayed_writers = Vec::new();
            let upstream_client = forwarding.as_ref().map(|_| {
                reqwest::blocking::Client::builder()
                    .redirect(reqwest::redirect::Policy::none())
                    .retry(reqwest::retry::never())
                    .timeout(Duration::from_secs(30))
                    .build()
                    .unwrap()
            });
            while !stopped.load(Ordering::SeqCst) {
                let (mut stream, _) = match listener.accept() {
                    Ok(connection) => connection,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        sleep(Duration::from_millis(2));
                        continue;
                    }
                    Err(error) => panic!("fixture accept: {error}"),
                };
                // Accepted sockets can inherit nonblocking mode on BSD/macOS.
                // The listener polls, but each request uses bounded blocking I/O.
                stream.set_nonblocking(false).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                stream
                    .set_write_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                let request_line: Vec<_> = line.split_whitespace().map(str::to_owned).collect();
                assert_eq!(request_line.len(), 3, "{request_line:?}");
                let mut headers = std::collections::BTreeMap::new();
                loop {
                    line.clear();
                    reader.read_line(&mut line).unwrap();
                    if line == "\r\n" || line.is_empty() {
                        break;
                    }
                    let (key, value) = line.trim_end().split_once(':').unwrap();
                    headers.insert(key.to_ascii_lowercase(), value.trim().to_string());
                    assert!(headers.len() < 100, "fixture request header bound");
                }
                let length = headers
                    .get("content-length")
                    .map_or(0, |n| n.parse::<usize>().unwrap());
                // A Blob put carries up to 32 MiB of raw bytes; every other
                // request stays within the JSON bound.
                assert!(length <= 33 * 1024 * 1024, "fixture request body bound");
                let mut body = vec![0; length];
                if let Err(error) = reader.read_exact(&mut body) {
                    match truncated_bodies.lock().unwrap().as_mut() {
                        Some(count) => *count += 1,
                        None => panic!("fixture request body ended early: {error}"),
                    }
                    continue;
                }
                let raw = headers.get("content-type").is_some_and(|value| {
                    value == "application/x-ndjson" || value == "application/octet-stream"
                });
                let form = headers
                    .get("content-type")
                    .is_some_and(|value| value == "application/x-www-form-urlencoded");
                if !raw {
                    assert!(length <= 1024 * 1024, "fixture JSON request body bound");
                }
                let request = IntentRequest {
                    method: request_line[0].clone(),
                    path: request_line[1].clone(),
                    headers,
                    body: if body.is_empty() || raw {
                        Value::Null
                    } else if form {
                        serde_json::to_value(
                            url::form_urlencoded::parse(&body)
                                .into_owned()
                                .collect::<std::collections::BTreeMap<_, _>>(),
                        )
                        .unwrap()
                    } else {
                        serde_json::from_slice(&body).unwrap()
                    },
                    raw_body: body,
                };
                received.lock().unwrap().push(request.clone());
                let discovery = graph && request_line[0] == "HEAD" && request_line[1] == "/healthz";
                if discovery && let Some(before_discovery) = before_discovery.take() {
                    before_discovery();
                }
                if !discovery {
                    sleep(delay);
                }
                let mut response_delay = Duration::ZERO;
                let mut reply = if let Some(forwarding) = &forwarding {
                    let upstream = forwarding.upstream();
                    let deployment =
                        request.method == "POST" && request.path == "/cluster/deployments";
                    if deployment
                        && matches!(
                            forwarding,
                            Forwarding::Deployment(
                                _,
                                DeploymentDeliveryFault::DisconnectBeforeAcceptance
                            )
                        )
                    {
                        // Write a complete real request, then close the upstream
                        // socket only after the server owns it and is draining.
                        // The test retains a graph request so acceptance cannot race ahead.
                        let url = url::Url::parse(upstream).unwrap();
                        assert_eq!(url.scheme(), "http");
                        let mut upstream_socket = std::net::TcpStream::connect((
                            url.host_str().unwrap(),
                            url.port_or_known_default().unwrap(),
                        ))
                        .unwrap();
                        upstream_socket
                            .set_write_timeout(Some(Duration::from_secs(2)))
                            .unwrap();
                        write!(upstream_socket, "POST {} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nContent-Length: {}\r\n", request.path, &url[url::Position::BeforeHost..url::Position::AfterPort], request.raw_body.len()).unwrap();
                        for (name, value) in &request.headers {
                            if !matches!(name.as_str(), "host" | "connection" | "content-length") {
                                write!(upstream_socket, "{name}: {value}\r\n").unwrap();
                            }
                        }
                        upstream_socket.write_all(b"\r\n").unwrap();
                        upstream_socket.write_all(&request.raw_body).unwrap();
                        let id = request.body["deployment_id"].as_str().unwrap();
                        let deadline = std::time::Instant::now() + Duration::from_secs(10);
                        loop {
                            assert!(
                                std::time::Instant::now() < deadline,
                                "server must own the pre-acceptance request"
                            );
                            let mut status = upstream_client
                                .as_ref()
                                .unwrap()
                                .get(format!("{upstream}/cluster/deployments/{id}"))
                                .timeout(Duration::from_secs(2))
                                .header(
                                    omnigraph_api_types::HTTP_API_CONTRACT_HEADER,
                                    omnigraph_api_types::HTTP_API_CONTRACT,
                                );
                            if let Some(token) = request.headers.get("authorization") {
                                status = status.header("authorization", token);
                            }
                            let status: Value = status
                                .send()
                                .unwrap()
                                .error_for_status()
                                .unwrap()
                                .json()
                                .unwrap();
                            if status["in_progress"] == true {
                                assert_eq!(
                                    status["deployment"]["status"], "not_recorded",
                                    "{status}"
                                );
                                break;
                            }
                            sleep(Duration::from_millis(2));
                        }
                        upstream_socket.shutdown(std::net::Shutdown::Both).unwrap();
                        continue;
                    }
                    let mut forwarded = upstream_client.as_ref().unwrap().request(
                        request.method.parse::<reqwest::Method>().unwrap(),
                        format!("{}{}", upstream.trim_end_matches('/'), request.path),
                    );
                    for (name, value) in &request.headers {
                        if !matches!(name.as_str(), "host" | "connection" | "content-length") {
                            forwarded = forwarded.header(name, value);
                        }
                    }
                    let response = forwarded.body(request.raw_body).send().unwrap();
                    let status = response.status().as_u16();
                    let headers = response
                        .headers()
                        .iter()
                        .filter(|(name, _)| {
                            !matches!(
                                name.as_str(),
                                "connection"
                                    | "content-length"
                                    | "transfer-encoding"
                                    | "content-type"
                            )
                        })
                        .map(|(name, value)| {
                            (name.to_string(), value.to_str().unwrap().to_string())
                        })
                        .collect();
                    let mut body = Vec::new();
                    response
                        .take(1024 * 1024 + 1)
                        .read_to_end(&mut body)
                        .unwrap();
                    assert!(body.len() <= 1024 * 1024, "proxy response body bound");
                    let mut reply = IntentReply {
                        status,
                        headers,
                        body,
                    };
                    let blob_write = matches!(request.method.as_str(), "PUT" | "DELETE")
                        && request
                            .path
                            .split('?')
                            .next()
                            .is_some_and(|path| path.ends_with("/blob"));
                    let segments: Vec<_> = request.path.split('/').collect();
                    let commit_publish = request.method == "POST"
                        && matches!(
                            segments.as_slice(),
                            ["", "graphs", _, "commits", _, "publish"]
                        );
                    let commit_drop = request.method == "DELETE"
                        && matches!(segments.as_slice(), ["", "graphs", _, "commits", _]);
                    if let Forwarding::Merge(_, fault) = forwarding
                        && ((request.method == "POST"
                            && (request.path.ends_with("/branches/merge")
                                || request.path.ends_with("/mutate")))
                            || blob_write
                            || commit_publish
                            || commit_drop)
                    {
                        assert_eq!(
                            reply.status,
                            if commit_drop { 204 } else { 200 },
                            "upstream write must succeed"
                        );
                        captured_responses.lock().unwrap().push(reply.clone());
                        match fault {
                            MergeDeliveryFault::Disconnect => continue,
                            MergeDeliveryFault::Truncate => {
                                assert!(!commit_drop, "a 204 response has no body to truncate");
                                reply
                                    .headers
                                    .push(("content-length".into(), reply.body.len().to_string()));
                                reply.body.truncate(reply.body.len() / 2);
                            }
                            MergeDeliveryFault::GatewayTimeout => {
                                reply.status = 504;
                                reply.body =
                                    br#"{"error":"proxy lost upstream response"}"#.to_vec();
                            }
                            MergeDeliveryFault::CallerWait => {
                                hold_consumed_reply(&mut stream, &stopped, Duration::from_secs(32));
                                continue;
                            }
                        }
                    }
                    if deployment && let Forwarding::Deployment(_, fault) = forwarding {
                        assert!(
                            matches!(reply.status, 200 | 202),
                            "upstream acceptance: {}",
                            String::from_utf8_lossy(&reply.body)
                        );
                        captured_responses.lock().unwrap().push(reply.clone());
                        match fault {
                            DeploymentDeliveryFault::DisconnectAfterAcceptance => continue,
                            DeploymentDeliveryFault::WaitAfterAcceptance => {
                                hold_consumed_reply(&mut stream, &stopped, Duration::from_secs(4));
                                continue;
                            }
                            DeploymentDeliveryFault::PassThrough => {}
                            DeploymentDeliveryFault::DisconnectBeforeAcceptance => unreachable!(),
                        }
                    }
                    reply
                } else if discovery {
                    IntentReply::json(200, serde_json::json!({"status":"ok"}))
                } else if request_line[0] == "GET"
                    && request_line[1] == "/v1/auth/session"
                    && let Some(session) = &session_response
                {
                    IntentReply::json(200, session.lock().unwrap().clone())
                } else {
                    if let Some((index, delay)) = delayed_reply
                        && index == reply_index
                    {
                        response_delay = delay;
                    }
                    reply_index += 1;
                    replies.pop_front().unwrap_or_else(|| {
                        IntentReply::json(500, serde_json::json!({"type":"unexpected_request"}))
                    })
                };
                if graph
                    && forwarding.is_none()
                    && !reply.headers.iter().any(|(name, _)| {
                        name.eq_ignore_ascii_case(omnigraph_api_types::HTTP_API_CONTRACT_HEADER)
                    })
                {
                    reply.headers.push((
                        omnigraph_api_types::HTTP_API_CONTRACT_HEADER.into(),
                        omnigraph_api_types::HTTP_API_CONTRACT.into(),
                    ));
                }
                let mut response = format!(
                    "HTTP/1.1 {} Fixture\r\nConnection: close\r\nContent-Type: application/json\r\n",
                    reply.status
                );
                if !reply.headers.iter().any(|(name, _)| {
                    name.eq_ignore_ascii_case("content-length")
                        || name.eq_ignore_ascii_case("transfer-encoding")
                }) {
                    response.push_str(&format!("Content-Length: {}\r\n", reply.body.len()));
                }
                for (name, value) in reply.headers {
                    response.push_str(&format!("{name}: {value}\r\n"));
                }
                response.push_str("\r\n");
                let mut send = move || {
                    sleep(response_delay);
                    // Redirect/size refusals may close before reading the body.
                    let _ = stream.write_all(response.as_bytes());
                    let _ = stream.write_all(&reply.body);
                };
                if response_delay.is_zero() {
                    send();
                } else {
                    delayed_writers.push(std::thread::spawn(send));
                }
            }
            for writer in delayed_writers {
                writer.join().unwrap();
            }
        });
        Self {
            _tls: tls,
            origin,
            http_origin,
            requests,
            stop,
            thread: Some(thread),
            reply_count,
            graph,
            session,
            forwarded_responses,
            truncated,
        }
    }

    /// Count, rather than fail on, request bodies that end before their
    /// Content-Length. Call before the first request.
    pub fn tolerating_truncated_bodies(self) -> Self {
        self.truncated.lock().unwrap().get_or_insert(0);
        self
    }

    /// Requests whose body ended before its declared Content-Length, once
    /// [`Self::tolerating_truncated_bodies`] opted in.
    pub fn truncated_requests(&self) -> usize {
        self.truncated
            .lock()
            .unwrap()
            .expect("truncated bodies are counted only once tolerated")
    }

    pub fn requests(&self) -> Vec<IntentRequest> {
        self.requests.lock().unwrap().clone()
    }

    pub fn forwarded_responses(&self) -> Vec<IntentReply> {
        self.forwarded_responses.lock().unwrap().clone()
    }

    pub fn workflow_requests(&self) -> Vec<IntentRequest> {
        self.requests()
            .into_iter()
            .filter(|request| {
                !(self.session.is_some()
                    && request.method == "GET"
                    && request.path == "/v1/auth/session"
                    || self.graph && request.method == "HEAD" && request.path == "/healthz")
            })
            .collect()
    }

    pub fn set_session(&self, value: Value) {
        *self.session.as_ref().unwrap().lock().unwrap() = value;
    }

    pub fn assert_complete(&self) {
        if let Some(expected) = self.reply_count {
            assert_eq!(
                self.workflow_requests().len(),
                expected,
                "HTTP fixture request/reply count"
            );
        } else {
            assert_eq!(
                self.requests()
                    .iter()
                    .filter(|request| request.method == "POST"
                        && request.path == "/cluster/deployments")
                    .count(),
                1,
                "a deployment is submitted once, regardless of lost delivery"
            );
        }
    }
}

/// Hold a consumed upstream reply until the caller hangs up, the fixture
/// stops, or `bound` elapses: the caller's abandonment ends it, not a timer.
fn hold_consumed_reply(
    stream: &mut std::net::TcpStream,
    stopped: &std::sync::atomic::AtomicBool,
    bound: Duration,
) {
    use std::sync::atomic::Ordering;

    let until = std::time::Instant::now() + bound;
    stream
        .set_read_timeout(Some(Duration::from_millis(2)))
        .unwrap();
    let mut probe = [0u8; 64];
    while !stopped.load(Ordering::SeqCst) && std::time::Instant::now() < until {
        match stream.read(&mut probe) {
            Ok(0) => break,
            Ok(_) => {}
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(_) => break,
        }
    }
}

impl Drop for IntentApiFixture {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let result = thread.join();
            if !std::thread::panicking() {
                result.unwrap();
            }
        }
    }
}

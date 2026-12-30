use std::{error::Error as StdError, future::Future, time::Duration};

use axum::{
    body::Body,
    extract::{
        ws::{
            rejection::WebSocketUpgradeRejection, CloseFrame, Message as WebSocketMessage,
            WebSocket, WebSocketUpgrade,
        },
        FromRequestParts, Request,
    },
    http::{header, HeaderMap, HeaderName, HeaderValue, Method, Response, StatusCode, Uri},
    response::IntoResponse,
};
use futures::{SinkExt, StreamExt};
use http_body_util::BodyExt;
use hyper::{body::Incoming, upgrade};
use hyper_util::{
    client::legacy::{connect::HttpConnector, Client},
    rt::TokioExecutor,
};
use tokio::{io::copy_bidirectional, net::TcpStream, sync::watch, time::timeout};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{
        self,
        client::IntoClientRequest,
        protocol::{frame::coding::CloseCode, Message as TungsteniteMessage},
    },
    MaybeTlsStream, WebSocketStream,
};
use tracing::{debug, info, trace, warn};

use crate::{
    api::{impls::auth, ApiImpl},
    cfg::ConfigManager,
    orchestrator::{NewTimeout, OrchestratorError, ProxyLookupResult, ProxyTarget, SandboxState},
    prometheus::HttpRouteSource,
    types::SandboxId,
};

/// Shared outbound HTTP client for the client-facing reverse proxy.
pub(crate) type ProxyClient = Client<HttpConnector, Body>;
type UpstreamWebSocket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

struct ResolvedProxyRequest {
    sandbox_id: SandboxId,
    upstream_uri: Uri,
    original_host: Option<HeaderValue>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ProxyDestination {
    pub(super) sandbox_id: SandboxId,
    pub(super) target_port: u16,
}

pub(super) struct ProxyRoute {
    pub(super) destination: ProxyDestination,
    pub(super) source: HttpRouteSource,
}

#[derive(Debug)]
pub(super) enum ProxyRequestError {
    MissingSandboxId,
    InvalidSandboxId,
    MissingTargetPort,
    InvalidTargetPort,
    InvalidHostRoute(&'static str),
    SandboxNotFound(SandboxId),
    SandboxUnavailable(SandboxId, SandboxState),
    AutoResumeFailed(SandboxId),
    AutoResumeTimedOut(SandboxId),
    MissingRuntimeRoute(SandboxId),
    InvalidUpstreamUri,
    InternalServerError,
}

const PROXY_ROUTE: &str = "/proxy";
const ENVD_STREAM_INPUT_PATH: &str = "/process.Process/StreamInput";
/// Header carrying the target sandbox chosen by the client.
const SANDBOX_ID_HEADER: &str = "x-agentenv-sandbox-id";
/// E2B-compatible alias for the sandbox routing header.
const E2B_SANDBOX_ID_HEADER: &str = "e2b-sandbox-id";
/// Header carrying the destination port inside the sandbox network.
const TARGET_PORT_HEADER: &str = "x-agentenv-target-port";
/// E2B-compatible alias for the target port header.
const E2B_TARGET_PORT_HEADER: &str = "e2b-sandbox-port";
/// Response header naming the state of a sandbox that the proxy refuses to
/// route to, so a client can tell a paused sandbox from one being killed.
const SANDBOX_STATE_HEADER: &str = "x-agentenv-sandbox-state";
#[cfg(test)]
const PROXY_CONNECT_TIMEOUT: Duration = Duration::from_millis(100);
#[cfg(not(test))]
const PROXY_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

#[cfg(test)]
const PROXY_HTTP_RESPONSE_HEADER_TIMEOUT: Duration = Duration::from_millis(100);
#[cfg(not(test))]
const PROXY_HTTP_RESPONSE_HEADER_TIMEOUT: Duration = Duration::from_secs(600);

#[cfg(test)]
const PROXY_WEBSOCKET_HANDSHAKE_TIMEOUT: Duration = Duration::from_millis(100);
#[cfg(not(test))]
const PROXY_WEBSOCKET_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);

#[cfg(test)]
const PROXY_REQUEST_BODY_IDLE_TIMEOUT: Duration = Duration::from_millis(100);
#[cfg(not(test))]
const PROXY_REQUEST_BODY_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

#[cfg(test)]
const PROXY_AUTO_RESUME_TIMEOUT: Duration = Duration::from_millis(100);
#[cfg(not(test))]
const PROXY_AUTO_RESUME_TIMEOUT: Duration = Duration::from_secs(60);

fn auto_resume_min_sandbox_timeout() -> Duration {
    static AUTO_RESUME_MIN_SANDBOX_TIMEOUT: std::sync::OnceLock<Duration> =
        std::sync::OnceLock::new();

    *AUTO_RESUME_MIN_SANDBOX_TIMEOUT.get_or_init(|| {
        Duration::from_secs(
            ConfigManager::global_config()
                .orchestrator
                .auto_resume_min_sandbox_timeout_secs,
        )
    })
}

pub(crate) fn build_proxy_client() -> ProxyClient {
    let mut connector = HttpConnector::new();
    // Proxied requests and responses are small, so Nagle only ever adds a
    // delayed-ACK wait to them.
    connector.set_nodelay(true);
    connector.set_connect_timeout(Some(PROXY_CONNECT_TIMEOUT));
    // Interaction IPs are reused across sandbox runtime generations. Hyper keys
    // its idle pool by authority, so a pooled connection can retain a stale VM flow.
    Client::builder(TokioExecutor::new())
        .pool_max_idle_per_host(0)
        .build(connector)
}

pub(super) async fn proxy_request(
    api_impl: &ApiImpl,
    mut request: Request,
    route: &ProxyRoute,
) -> Response<Body> {
    if let Err(status) =
        auth::authorize_sandbox(api_impl, request.headers_mut(), route.destination).await
    {
        return match status {
            StatusCode::NOT_FOUND => proxy_error_response(&ProxyRequestError::SandboxNotFound(
                route.destination.sandbox_id,
            )),
            _ => status.into_response(),
        };
    }

    let is_websocket_request = is_websocket_upgrade_request(request.headers());
    let is_connect_request = request.method() == Method::CONNECT;
    let (mut parts, body) = request.into_parts();
    let resolved = match resolve_proxy_request(api_impl, route, &parts, is_websocket_request).await
    {
        Ok(resolved) => resolved,
        Err(error) => return proxy_error_response(&error),
    };

    if is_connect_request {
        return proxy_connect_request(parts, resolved).await;
    }

    if is_websocket_request {
        let websocket_upgrade = WebSocketUpgrade::from_request_parts(&mut parts, &()).await;
        return proxy_websocket_request(websocket_upgrade, parts, resolved).await;
    }

    proxy_http_request(api_impl, parts, body, resolved).await
}

pub(super) fn proxy_suffix(path: &str) -> Option<&str> {
    path.strip_prefix(PROXY_ROUTE)
        .filter(|suffix| suffix.is_empty() || suffix.starts_with('/'))
}

impl ProxyDestination {
    pub(super) fn from_host(
        raw_host: Option<&str>,
        domains: &[String],
    ) -> Result<Option<Self>, ProxyRequestError> {
        if domains.is_empty() {
            return Ok(None);
        }

        let host = raw_host
            .map(|host| {
                strip_host_port(host.trim())
                    .trim_end_matches('.')
                    .to_ascii_lowercase()
            })
            .unwrap_or_default();
        if host.is_empty() {
            return Ok(None);
        }

        for domain in domains {
            let domain = domain.as_str();
            if host == domain {
                return Ok(None);
            }

            let Some(prefix) = host.strip_suffix(domain) else {
                continue;
            };
            let Some(label) = prefix.strip_suffix('.') else {
                continue;
            };
            if label.is_empty() || label.contains('.') {
                continue;
            }

            let Some((port, sandbox_id)) = label.split_once('-') else {
                continue;
            };
            if sandbox_id.is_empty() {
                return Err(ProxyRequestError::InvalidHostRoute(
                    "invalid sandbox data-plane host: sandbox id is empty",
                ));
            }

            let target_port = port.parse::<u16>().ok().filter(|port| *port > 0).ok_or(
                ProxyRequestError::InvalidHostRoute(
                    "invalid sandbox data-plane host: port is invalid",
                ),
            )?;
            let sandbox_id = SandboxId::parse_str(sandbox_id).map_err(|_| {
                ProxyRequestError::InvalidHostRoute(
                    "invalid sandbox data-plane host: sandbox id is invalid",
                )
            })?;

            return Ok(Some(Self {
                sandbox_id,
                target_port,
            }));
        }

        Ok(None)
    }

    pub(super) fn from_headers(headers: &HeaderMap) -> Result<Self, ProxyRequestError> {
        Ok(Self {
            sandbox_id: parse_sandbox_id_header(headers)?,
            target_port: parse_target_port_header(headers)?,
        })
    }
}

fn strip_host_port(host: &str) -> &str {
    let Some((without_port, port)) = host.rsplit_once(':') else {
        return host;
    };
    if !without_port.is_empty()
        && !without_port.contains(':')
        && port.chars().all(|c| c.is_ascii_digit())
    {
        without_port
    } else {
        host
    }
}

pub(super) fn has_proxy_routing_headers(headers: &HeaderMap) -> bool {
    headers.contains_key(SANDBOX_ID_HEADER)
        || headers.contains_key(E2B_SANDBOX_ID_HEADER)
        || headers.contains_key(TARGET_PORT_HEADER)
        || headers.contains_key(E2B_TARGET_PORT_HEADER)
}

/// Proxies a standard HTTP request to the resolved upstream URI and returns the response.
async fn proxy_http_request(
    api_impl: &ApiImpl,
    mut parts: http::request::Parts,
    body: Body,
    resolved: ResolvedProxyRequest,
) -> Response<Body> {
    let ResolvedProxyRequest {
        sandbox_id,
        upstream_uri,
        original_host,
    } = resolved;

    sanitize_request_headers(&mut parts.headers);
    inject_forwarded_headers(
        &mut parts.headers,
        original_host.as_ref(),
        &parts.method,
        &upstream_uri,
        "http",
    );
    if let Some(authority) = upstream_uri.authority() {
        if let Ok(host) = HeaderValue::from_str(authority.as_str()) {
            parts.headers.insert(header::HOST, host);
        }
    }
    parts.uri = upstream_uri.clone();

    trace!(
        sandbox_id = %sandbox_id,
        method = %parts.method,
        upstream = %upstream_uri,
        "proxying client request"
    );

    let upstream_method = parts.method.clone();
    let upstream_uri_for_log = upstream_uri.clone();
    let is_stream_input =
        is_envd_stream_input_request(&upstream_method, upstream_uri_for_log.path());
    if is_stream_input {
        info!(
            sandbox_id = %sandbox_id,
            method = %upstream_method,
            upstream = %upstream_uri_for_log,
            "client attached to sandbox"
        );
    }

    let (body, activity_rx) = track_request_body_activity(body);
    let upstream_request = Request::from_parts(parts, body);
    let upstream_response_result = match wait_for_upstream_response_headers_with_activity_timeout(
        api_impl.proxy_client().request(upstream_request),
        activity_rx,
    )
    .await
    {
        Ok(result) => result,
        Err(_) => {
            warn!(
                sandbox_id = %sandbox_id,
                method = %upstream_method,
                upstream = %upstream_uri_for_log,
                request_body_idle_timeout_ms = PROXY_REQUEST_BODY_IDLE_TIMEOUT.as_millis(),
                response_header_timeout_ms = PROXY_HTTP_RESPONSE_HEADER_TIMEOUT.as_millis(),
                "timed out waiting for upstream response headers or request body progress"
            );
            return StatusCode::GATEWAY_TIMEOUT.into_response();
        }
    };

    let upstream_response = match upstream_response_result {
        Ok(response) => {
            if is_stream_input {
                info!(
                    sandbox_id = %sandbox_id,
                    status = %response.status(),
                    "client detached from sandbox"
                );
            }
            response
        }
        Err(err) => {
            if is_benign_stream_input_disconnect(
                &upstream_method,
                upstream_uri_for_log.path(),
                &err,
            ) {
                info!(
                    sandbox_id = %sandbox_id,
                    error = %err,
                    "client detached from sandbox"
                );
                return StatusCode::BAD_GATEWAY.into_response();
            }
            warn!(sandbox_id = %sandbox_id, error = %err, "upstream proxy request failed");
            return StatusCode::BAD_GATEWAY.into_response();
        }
    };

    map_upstream_response(upstream_response)
}

/// Tunnels an HTTP CONNECT request to the resolved sandbox as a raw TCP stream.
/// The CONNECT authority is ignored; routing headers select the sandbox and
/// port, and everything after the 200 response is forwarded byte-for-byte.
async fn proxy_connect_request(
    parts: http::request::Parts,
    resolved: ResolvedProxyRequest,
) -> Response<Body> {
    let ResolvedProxyRequest {
        sandbox_id,
        upstream_uri,
        ..
    } = resolved;

    // The CONNECT upgrade mechanism only exists on HTTP/1.1.
    if parts.version != http::Version::HTTP_11 {
        debug!(
            sandbox_id = %sandbox_id,
            version = ?parts.version,
            "rejecting CONNECT tunnel over non-HTTP/1.1 connection"
        );
        return StatusCode::NOT_IMPLEMENTED.into_response();
    }

    let Some(authority) = upstream_uri
        .authority()
        .map(|authority| authority.as_str().to_owned())
    else {
        return StatusCode::BAD_GATEWAY.into_response();
    };

    // Connect upstream before replying so unreachable sandbox ports still
    // produce an HTTP error instead of a silently broken tunnel.
    let mut upstream = match timeout(
        PROXY_CONNECT_TIMEOUT,
        TcpStream::connect(authority.as_str()),
    )
    .await
    {
        Ok(Ok(stream)) => stream,
        Ok(Err(err)) => {
            debug!(
                sandbox_id = %sandbox_id,
                upstream = %authority,
                error = %err,
                "failed to connect to sandbox for CONNECT tunnel"
            );
            return StatusCode::BAD_GATEWAY.into_response();
        }
        Err(_) => {
            warn!(
                sandbox_id = %sandbox_id,
                upstream = %authority,
                timeout_ms = PROXY_CONNECT_TIMEOUT.as_millis(),
                "timed out connecting to sandbox for CONNECT tunnel"
            );
            return StatusCode::GATEWAY_TIMEOUT.into_response();
        }
    };
    if let Err(err) = upstream.set_nodelay(true) {
        debug!(sandbox_id = %sandbox_id, error = %err, "failed to set TCP_NODELAY on CONNECT tunnel");
    }

    tokio::spawn(async move {
        // The upgrade only completes once hyper flushes the 200 response, so
        // it must be awaited from a separate task.
        let mut upgraded = match upgrade::on(Request::from_parts(parts, Body::empty())).await {
            Ok(upgraded) => hyper_util::rt::TokioIo::new(upgraded),
            Err(err) => {
                debug!(sandbox_id = %sandbox_id, error = %err, "CONNECT client upgrade failed");
                return;
            }
        };
        match copy_bidirectional(&mut upgraded, &mut upstream).await {
            Ok((client_to_upstream, upstream_to_client)) => {
                trace!(
                    sandbox_id = %sandbox_id,
                    client_to_upstream,
                    upstream_to_client,
                    "CONNECT tunnel closed"
                );
            }
            Err(err) => {
                debug!(sandbox_id = %sandbox_id, error = %err, "CONNECT tunnel terminated");
            }
        }
    });

    StatusCode::OK.into_response()
}

fn track_request_body_activity(body: Body) -> (Body, watch::Receiver<()>) {
    let (activity_tx, activity_rx) = watch::channel(());
    let body = body.map_frame(move |frame| {
        // Each data frame means upload progress; trailers do not reset the
        // upload idle timer.
        if frame.data_ref().is_some() {
            let _ = activity_tx.send(());
        }
        frame
    });

    (Body::new(body), activity_rx)
}

async fn wait_for_upstream_response_headers_with_activity_timeout<F>(
    request: F,
    mut activity_rx: watch::Receiver<()>,
) -> Result<Result<Response<Incoming>, hyper_util::client::legacy::Error>, ()>
where
    F: Future<Output = Result<Response<Incoming>, hyper_util::client::legacy::Error>>,
{
    let mut request = std::pin::pin!(request);
    let mut timer = std::pin::pin!(tokio::time::sleep(PROXY_REQUEST_BODY_IDLE_TIMEOUT));
    // The sender lives in the wrapped request body. While it is open, the
    // timer measures upload idle time. Once it closes, the upload phase is
    // over, so the timer switches to waiting for upstream response headers.
    let mut activity_open = true;

    loop {
        tokio::select! {
            result = &mut request => return Ok(result),
            _ = &mut timer => return Err(()),
            changed = activity_rx.changed(), if activity_open => {
                if changed.is_ok() {
                    timer.as_mut().reset(tokio::time::Instant::now() + PROXY_REQUEST_BODY_IDLE_TIMEOUT);
                } else {
                    activity_open = false;
                    timer.as_mut().reset(tokio::time::Instant::now() + PROXY_HTTP_RESPONSE_HEADER_TIMEOUT);
                }
            }
        }
    }
}

fn is_envd_stream_input_request(method: &Method, path: &str) -> bool {
    *method == Method::POST && path == ENVD_STREAM_INPUT_PATH
}

fn is_benign_stream_input_disconnect(
    method: &Method,
    path: &str,
    err: &hyper_util::client::legacy::Error,
) -> bool {
    if !is_envd_stream_input_request(method, path) {
        return false;
    }

    is_hyper_stream_closed(err) || is_send_request_failure_text(err)
}

fn is_hyper_stream_closed(err: &hyper_util::client::legacy::Error) -> bool {
    err.source()
        .and_then(|source| source.downcast_ref::<hyper::Error>())
        .is_some_and(|source| source.is_canceled() || source.is_closed())
}

fn is_send_request_failure_text(err: &impl std::fmt::Display) -> bool {
    // hyper-util keeps the ErrorKind private. StreamInput is a long-lived
    // client-streaming attach request, so SendRequest here means the upstream
    // request channel was torn down while the client detached or envd paused.
    err.to_string() == "client error (SendRequest)"
}

/// Proxies a WebSocket upgrade request by performing the handshake with the upstream and then
/// bridging the client and upstream WebSocket streams.
async fn proxy_websocket_request(
    websocket_upgrade: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
    mut parts: http::request::Parts,
    resolved: ResolvedProxyRequest,
) -> Response<Body> {
    let websocket_upgrade = match websocket_upgrade {
        Ok(websocket_upgrade) => websocket_upgrade,
        Err(err) => {
            warn!(error = ?err, "received malformed websocket upgrade request");
            return StatusCode::BAD_REQUEST.into_response();
        }
    };

    let ResolvedProxyRequest {
        sandbox_id,
        upstream_uri,
        original_host,
    } = resolved;

    sanitize_websocket_request_headers(&mut parts.headers);
    inject_forwarded_headers(
        &mut parts.headers,
        original_host.as_ref(),
        &parts.method,
        &upstream_uri,
        "ws",
    );

    let upstream_request = match build_websocket_upstream_request(&upstream_uri, &parts.headers) {
        Ok(request) => request,
        Err(status) => return status.into_response(),
    };

    debug!(
        sandbox_id = %sandbox_id,
        method = %parts.method,
        upstream = %upstream_uri,
        "proxying client websocket request"
    );

    let (upstream_websocket, upstream_response) = match timeout(
        PROXY_WEBSOCKET_HANDSHAKE_TIMEOUT,
        connect_async(upstream_request),
    )
    .await
    {
        Ok(Ok(result)) => result,
        Ok(Err(err)) => match err {
            tungstenite::Error::Http(response) => {
                info!(sandbox_id = %sandbox_id, status = %response.status(), "upstream websocket handshake rejected");
                return map_websocket_handshake_rejection_response(*response);
            }
            err => {
                warn!(sandbox_id = %sandbox_id, error = %err, "upstream websocket handshake failed");
                return StatusCode::BAD_GATEWAY.into_response();
            }
        },
        Err(_) => {
            warn!(
                sandbox_id = %sandbox_id,
                timeout_ms = PROXY_WEBSOCKET_HANDSHAKE_TIMEOUT.as_millis(),
                "timed out waiting for upstream websocket handshake"
            );
            return StatusCode::GATEWAY_TIMEOUT.into_response();
        }
    };

    let sandbox_id_for_upgrade = sandbox_id.to_string();
    let sandbox_id_for_bridge = sandbox_id.to_string();
    let mut websocket_upgrade = websocket_upgrade.on_failed_upgrade(move |error| {
        warn!(
            sandbox_id = %sandbox_id_for_upgrade,
            error = %error,
            "client websocket upgrade failed"
        );
    });

    if let Some(protocol) = upstream_response
        .headers()
        .get(header::SEC_WEBSOCKET_PROTOCOL)
        .and_then(|value| value.to_str().ok())
    {
        websocket_upgrade = websocket_upgrade.protocols([protocol.to_owned()]);
    }

    let mut upstream_headers = upstream_response.headers().clone();
    // The sec-websocket-* headers (Accept, Protocol, Extensions, etc.) are
    // part of the WebSocket handshake between the proxy and the upstream.
    // Axum generates its own set for the client-facing 101 response, so
    // forwarding the upstream's copies would duplicate or conflict with them.
    remove_websocket_handshake_headers(&mut upstream_headers);
    remove_hop_by_hop_headers(&mut upstream_headers);

    let mut response = websocket_upgrade.on_upgrade(move |socket| async move {
        bridge_websocket_streams(socket, upstream_websocket, sandbox_id_for_bridge).await;
    });

    // Axum's on_upgrade() produces a minimal 101 response with only the
    // mandatory WebSocket headers. Extend it with the remaining upstream
    // headers so application-level headers (e.g. X-Request-Id, Set-Cookie)
    // are visible to the client, matching the HTTP proxy path's behavior.
    response.headers_mut().extend(upstream_headers);

    response
}

fn map_websocket_handshake_rejection_response(
    response: http::Response<Option<Vec<u8>>>,
) -> Response<Body> {
    let (mut parts, body) = response.into_parts();
    remove_hop_by_hop_headers(&mut parts.headers);
    let body = body.map_or_else(Body::empty, Body::from);
    Response::from_parts(parts, body)
}

/// Resolve the authorized destination without consulting client headers again.
async fn resolve_proxy_request(
    api_impl: &ApiImpl,
    route: &ProxyRoute,
    parts: &http::request::Parts,
    is_websocket_request: bool,
) -> Result<ResolvedProxyRequest, ProxyRequestError> {
    let ProxyDestination {
        sandbox_id,
        target_port,
    } = route.destination;
    let path = parts.uri.path();
    // On a sandbox host even a literal /proxy belongs to the application.
    let proxy_path = match route.source {
        HttpRouteSource::ProxyPrefix => proxy_suffix(path).unwrap_or(path),
        _ => path,
    };

    let mut auto_resume_attempted = false;
    let target = loop {
        match api_impl.orchestrator().proxy_lookup_for(&sandbox_id).await {
            Ok(ProxyLookupResult::Ready(target)) => break target,
            Ok(ProxyLookupResult::NotFound) => {
                return Err(ProxyRequestError::SandboxNotFound(sandbox_id))
            }
            Ok(ProxyLookupResult::Paused { auto_resume: true }) => {
                if auto_resume_attempted {
                    return Err(ProxyRequestError::AutoResumeFailed(sandbox_id));
                }
                try_auto_resume(api_impl, sandbox_id).await?;
                auto_resume_attempted = true;
                continue;
            }
            Ok(ProxyLookupResult::Paused { auto_resume: false }) => {
                return Err(ProxyRequestError::SandboxUnavailable(
                    sandbox_id,
                    SandboxState::Paused,
                ))
            }
            Ok(ProxyLookupResult::Unavailable(_)) | Ok(ProxyLookupResult::RouteMissing)
                if auto_resume_attempted =>
            {
                return Err(ProxyRequestError::AutoResumeFailed(sandbox_id))
            }
            Ok(ProxyLookupResult::Unavailable(state)) => {
                return Err(ProxyRequestError::SandboxUnavailable(sandbox_id, state))
            }
            Ok(ProxyLookupResult::RouteMissing) => {
                return Err(ProxyRequestError::MissingRuntimeRoute(sandbox_id))
            }
            Err(OrchestratorError::SandboxNotFound(_)) => {
                return Err(ProxyRequestError::SandboxNotFound(sandbox_id))
            }
            Err(err) if auto_resume_attempted => {
                warn!(
                    sandbox_id = %sandbox_id,
                    error = %err,
                    "failed to resolve proxy target after auto-resume"
                );
                return Err(ProxyRequestError::AutoResumeFailed(sandbox_id));
            }
            Err(err) => {
                warn!(sandbox_id = %sandbox_id, error = %err, "failed to resolve proxy target");
                return Err(ProxyRequestError::InternalServerError);
            }
        }
    };

    let upstream_uri = if is_websocket_request {
        build_upstream_uri_with_scheme("ws", &target, target_port, proxy_path, parts.uri.query())
    } else {
        build_upstream_uri_with_scheme("http", &target, target_port, proxy_path, parts.uri.query())
    }
    .map_err(|_| ProxyRequestError::InvalidUpstreamUri)?;

    Ok(ResolvedProxyRequest {
        sandbox_id,
        upstream_uri,
        original_host: parts.headers.get(header::HOST).cloned(),
    })
}

async fn try_auto_resume(
    api_impl: &ApiImpl,
    sandbox_id: SandboxId,
) -> Result<(), ProxyRequestError> {
    match timeout(
        PROXY_AUTO_RESUME_TIMEOUT,
        api_impl.orchestrator().resume_sandbox(
            sandbox_id,
            NewTimeout::EnsureMinimum(auto_resume_min_sandbox_timeout()),
        ),
    )
    .await
    {
        Ok(Ok(_)) => {
            debug!(sandbox_id = %sandbox_id, "sandbox auto-resume completed");
            Ok(())
        }
        Ok(Err(err)) => {
            warn!(sandbox_id = %sandbox_id, error = %err, "sandbox auto-resume failed");
            Err(ProxyRequestError::AutoResumeFailed(sandbox_id))
        }
        Err(_) => {
            warn!(
                sandbox_id = %sandbox_id,
                timeout_ms = PROXY_AUTO_RESUME_TIMEOUT.as_millis(),
                "sandbox auto-resume timed out"
            );
            Err(ProxyRequestError::AutoResumeTimedOut(sandbox_id))
        }
    }
}

fn parse_sandbox_id_header(headers: &HeaderMap) -> Result<SandboxId, ProxyRequestError> {
    let raw_id = first_header_value(headers, &[SANDBOX_ID_HEADER, E2B_SANDBOX_ID_HEADER])
        .ok_or(ProxyRequestError::MissingSandboxId)?;

    SandboxId::parse_str(raw_id).map_err(|_| ProxyRequestError::InvalidSandboxId)
}

fn parse_target_port_header(headers: &HeaderMap) -> Result<u16, ProxyRequestError> {
    let raw_port = first_header_value(headers, &[TARGET_PORT_HEADER, E2B_TARGET_PORT_HEADER])
        .ok_or(ProxyRequestError::MissingTargetPort)?;

    raw_port
        .parse::<u16>()
        .ok()
        .filter(|port| *port > 0)
        .ok_or(ProxyRequestError::InvalidTargetPort)
}

pub(super) fn proxy_error_response(error: &ProxyRequestError) -> Response<Body> {
    let (status, message) = match error {
        ProxyRequestError::MissingSandboxId => {
            (StatusCode::BAD_REQUEST, "missing sandbox routing header")
        }
        ProxyRequestError::InvalidSandboxId => {
            (StatusCode::BAD_REQUEST, "invalid sandbox routing header")
        }
        ProxyRequestError::MissingTargetPort => (
            StatusCode::BAD_REQUEST,
            "missing target port routing header",
        ),
        ProxyRequestError::InvalidTargetPort => (
            StatusCode::BAD_REQUEST,
            "invalid target port routing header",
        ),
        ProxyRequestError::InvalidHostRoute(message) => (StatusCode::BAD_REQUEST, *message),
        ProxyRequestError::SandboxNotFound(_) => (StatusCode::NOT_FOUND, "sandbox not found"),
        ProxyRequestError::SandboxUnavailable(_, SandboxState::Unhealthy) => (
            StatusCode::SERVICE_UNAVAILABLE,
            "sandbox is temporarily unresponsive",
        ),
        ProxyRequestError::SandboxUnavailable(_, _) => (
            StatusCode::GONE,
            "sandbox is not proxyable in its current state",
        ),
        ProxyRequestError::AutoResumeFailed(_) => {
            (StatusCode::BAD_GATEWAY, "sandbox auto-resume failed")
        }
        ProxyRequestError::AutoResumeTimedOut(_) => {
            (StatusCode::GATEWAY_TIMEOUT, "sandbox auto-resume timed out")
        }
        ProxyRequestError::MissingRuntimeRoute(_) => (
            StatusCode::BAD_GATEWAY,
            "sandbox route is temporarily unavailable",
        ),
        ProxyRequestError::InvalidUpstreamUri => {
            (StatusCode::BAD_REQUEST, "failed to construct upstream URI")
        }
        ProxyRequestError::InternalServerError => (StatusCode::INTERNAL_SERVER_ERROR, ""),
    };

    if matches!(error, ProxyRequestError::InternalServerError) {
        return status.into_response();
    }

    match error {
        ProxyRequestError::MissingSandboxId
        | ProxyRequestError::InvalidSandboxId
        | ProxyRequestError::MissingTargetPort
        | ProxyRequestError::InvalidTargetPort
        | ProxyRequestError::InvalidHostRoute(_)
        | ProxyRequestError::InvalidUpstreamUri => {
            debug!(status = %status, message, "rejecting bad proxy request")
        }
        ProxyRequestError::SandboxNotFound(sandbox_id) => {
            debug!(sandbox_id = %sandbox_id, status = %status, message, "proxy request rejected")
        }
        ProxyRequestError::SandboxUnavailable(sandbox_id, state) => {
            debug!(sandbox_id = %sandbox_id, state = ?state, status = %status, message, "proxy request rejected")
        }
        ProxyRequestError::AutoResumeFailed(sandbox_id) => {
            warn!(sandbox_id = %sandbox_id, status = %status, message, "proxy auto-resume failed")
        }
        ProxyRequestError::AutoResumeTimedOut(sandbox_id) => {
            warn!(sandbox_id = %sandbox_id, status = %status, message, "proxy auto-resume timed out")
        }
        ProxyRequestError::MissingRuntimeRoute(sandbox_id) => {
            warn!(sandbox_id = %sandbox_id, status = %status, message, "sandbox route missing for running sandbox")
        }
        ProxyRequestError::InternalServerError => unreachable!("handled above"),
    }

    let mut response = Response::builder().status(status).header(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    if let ProxyRequestError::SandboxUnavailable(_, state) = error {
        response = response.header(SANDBOX_STATE_HEADER, state.to_string());
    }
    response
        .body(Body::from(message))
        .unwrap_or_else(|_| status.into_response())
}

fn first_header_value<'a>(headers: &'a HeaderMap, names: &[&str]) -> Option<&'a str> {
    names.iter().find_map(|name| {
        headers
            .get(*name)
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty())
    })
}

fn build_upstream_uri_with_scheme(
    scheme: &str,
    target: &ProxyTarget,
    target_port: u16,
    proxy_path: &str,
    query: Option<&str>,
) -> Result<Uri, StatusCode> {
    let normalized_path = if proxy_path.is_empty() {
        "/".to_string()
    } else if proxy_path.starts_with('/') {
        proxy_path.to_string()
    } else {
        format!("/{proxy_path}")
    };

    if proxy_path.is_empty() {
        let path_and_query = match query {
            Some(query) => format!("{normalized_path}?{query}"),
            None => normalized_path,
        };

        return Uri::builder()
            .scheme(scheme)
            .authority(format!("{}:{}", target.ip, target_port).as_str())
            .path_and_query(path_and_query)
            .build()
            .map_err(|_| StatusCode::BAD_REQUEST);
    }

    let path_and_query = match query {
        Some(query) => format!("{normalized_path}?{query}"),
        None => normalized_path,
    };

    Uri::builder()
        .scheme(scheme)
        .authority(format!("{}:{}", target.ip, target_port).as_str())
        .path_and_query(path_and_query)
        .build()
        .map_err(|_| StatusCode::BAD_REQUEST)
}

fn sanitize_request_headers(headers: &mut HeaderMap) {
    // These headers are only for the control-plane hop between the client and
    // AgentENV. Upstream sandbox services should not see them.
    headers.remove(SANDBOX_ID_HEADER);
    headers.remove(E2B_SANDBOX_ID_HEADER);
    headers.remove(TARGET_PORT_HEADER);
    headers.remove(E2B_TARGET_PORT_HEADER);
    headers.remove(header::HOST);
    remove_hop_by_hop_headers(headers);
}

fn sanitize_websocket_request_headers(headers: &mut HeaderMap) {
    sanitize_request_headers(headers);
    headers.remove(header::SEC_WEBSOCKET_ACCEPT);
    headers.remove(header::SEC_WEBSOCKET_EXTENSIONS);
    headers.remove(header::SEC_WEBSOCKET_KEY);
    headers.remove(header::SEC_WEBSOCKET_VERSION);
}

fn inject_forwarded_headers(
    headers: &mut HeaderMap,
    original_host: Option<&HeaderValue>,
    method: &Method,
    upstream_uri: &Uri,
    forwarded_proto: &str,
) {
    if let Some(host) = original_host {
        headers.insert(HeaderName::from_static("x-forwarded-host"), host.clone());
    }

    headers.insert(
        HeaderName::from_static("x-forwarded-proto"),
        HeaderValue::from_str(forwarded_proto).unwrap_or_else(|_| HeaderValue::from_static("http")),
    );
    headers.insert(
        HeaderName::from_static("x-forwarded-method"),
        HeaderValue::from_str(method.as_str()).unwrap_or_else(|_| HeaderValue::from_static("GET")),
    );
    if let Some(path_and_query) = upstream_uri.path_and_query() {
        if let Ok(value) = HeaderValue::from_str(path_and_query.as_str()) {
            headers.insert(HeaderName::from_static("x-forwarded-uri"), value);
        }
    }
}

fn build_websocket_upstream_request(
    upstream_uri: &Uri,
    headers: &HeaderMap,
) -> Result<http::Request<()>, StatusCode> {
    let mut request = upstream_uri
        .to_string()
        .into_client_request()
        .map_err(|_| StatusCode::BAD_REQUEST)?;

    for (name, value) in headers {
        request.headers_mut().insert(name, value.clone());
    }

    Ok(request)
}

fn is_websocket_upgrade_request(headers: &HeaderMap) -> bool {
    header_contains_token(headers, header::CONNECTION, "upgrade")
        && header_contains_token(headers, header::UPGRADE, "websocket")
}

fn header_contains_token(headers: &HeaderMap, header_name: HeaderName, token: &str) -> bool {
    headers
        .get_all(header_name)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|value| value.trim().eq_ignore_ascii_case(token))
}

/// Removes `sec-websocket-*` headers that are part of the WebSocket handshake
/// protocol and should not be forwarded across proxy hops.
fn remove_websocket_handshake_headers(headers: &mut HeaderMap) {
    let keys: Vec<_> = headers
        .keys()
        .filter(|name| name.as_str().starts_with("sec-websocket"))
        .cloned()
        .collect();
    for key in keys {
        headers.remove(&key);
    }
}

fn remove_hop_by_hop_headers(headers: &mut HeaderMap) {
    let connection_nominated_headers = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .filter_map(|value| HeaderName::from_bytes(value.as_bytes()).ok())
        .collect::<Vec<_>>();

    for header_name in [
        header::CONNECTION,
        header::UPGRADE,
        header::TE,
        header::TRAILER,
        header::TRANSFER_ENCODING,
        header::PROXY_AUTHENTICATE,
        header::PROXY_AUTHORIZATION,
    ] {
        headers.remove(header_name);
    }

    for header_name in connection_nominated_headers {
        headers.remove(header_name);
    }

    headers.remove(HeaderName::from_static("keep-alive"));
}

fn map_upstream_response(response: Response<Incoming>) -> Response<Body> {
    let (mut parts, body) = response.into_parts();
    // Mirror the request-side filtering on the way back so connection-scoped
    // headers from the upstream do not leak through this proxy hop.
    remove_hop_by_hop_headers(&mut parts.headers);
    Response::from_parts(parts, Body::new(body.map_err(axum::Error::new)))
}

async fn bridge_websocket_streams(
    client_socket: WebSocket,
    upstream_socket: UpstreamWebSocket,
    sandbox_id: String,
) {
    let (client_sender, client_receiver) = client_socket.split();
    let (upstream_sender, upstream_receiver) = upstream_socket.split();

    let client_to_upstream = forward_client_messages(client_receiver, upstream_sender, &sandbox_id);
    let upstream_to_client =
        forward_upstream_messages(upstream_receiver, client_sender, &sandbox_id);

    tokio::join!(client_to_upstream, upstream_to_client);
}

async fn forward_client_messages(
    mut client_receiver: futures::stream::SplitStream<WebSocket>,
    mut upstream_sender: futures::stream::SplitSink<UpstreamWebSocket, TungsteniteMessage>,
    sandbox_id: &str,
) {
    while let Some(message) = client_receiver.next().await {
        let message = match message {
            Ok(message) => message,
            Err(err) => {
                warn!(sandbox_id = sandbox_id, error = %err, "failed to read websocket frame from client");
                break;
            }
        };

        if upstream_sender
            .send(axum_message_to_tungstenite(message))
            .await
            .is_err()
        {
            warn!(
                sandbox_id = sandbox_id,
                "failed to forward websocket frame to upstream"
            );
            break;
        }
    }

    let _ = upstream_sender.close().await;
}

async fn forward_upstream_messages(
    mut upstream_receiver: futures::stream::SplitStream<UpstreamWebSocket>,
    mut client_sender: futures::stream::SplitSink<WebSocket, WebSocketMessage>,
    sandbox_id: &str,
) {
    while let Some(message) = upstream_receiver.next().await {
        let message = match message {
            Ok(message) => message,
            Err(err) => {
                warn!(sandbox_id = sandbox_id, error = %err, "failed to read websocket frame from upstream");
                break;
            }
        };

        let Some(message) = tungstenite_message_to_axum(message) else {
            continue;
        };

        if client_sender.send(message).await.is_err() {
            warn!(
                sandbox_id = sandbox_id,
                "failed to forward websocket frame to client"
            );
            break;
        }
    }

    let _ = client_sender.close().await;
}

fn axum_message_to_tungstenite(message: WebSocketMessage) -> TungsteniteMessage {
    match message {
        WebSocketMessage::Text(text) => TungsteniteMessage::Text(text.to_string().into()),
        WebSocketMessage::Binary(binary) => TungsteniteMessage::Binary(binary),
        WebSocketMessage::Ping(ping) => TungsteniteMessage::Ping(ping),
        WebSocketMessage::Pong(pong) => TungsteniteMessage::Pong(pong),
        WebSocketMessage::Close(Some(close)) => {
            TungsteniteMessage::Close(Some(tokio_tungstenite::tungstenite::protocol::CloseFrame {
                code: CloseCode::from(close.code),
                reason: close.reason.to_string().into(),
            }))
        }
        WebSocketMessage::Close(None) => TungsteniteMessage::Close(None),
    }
}

fn tungstenite_message_to_axum(message: TungsteniteMessage) -> Option<WebSocketMessage> {
    match message {
        TungsteniteMessage::Text(text) => Some(WebSocketMessage::Text(text.to_string().into())),
        TungsteniteMessage::Binary(binary) => Some(WebSocketMessage::Binary(binary)),
        TungsteniteMessage::Ping(ping) => Some(WebSocketMessage::Ping(ping)),
        TungsteniteMessage::Pong(pong) => Some(WebSocketMessage::Pong(pong)),
        TungsteniteMessage::Close(Some(close)) => Some(WebSocketMessage::Close(Some(CloseFrame {
            code: close.code.into(),
            reason: close.reason.to_string().into(),
        }))),
        TungsteniteMessage::Close(None) => Some(WebSocketMessage::Close(None)),
        TungsteniteMessage::Frame(_) => None,
    }
}

#[cfg(test)]
mod tests;

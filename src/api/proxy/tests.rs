use super::*;
use std::{
    convert::Infallible,
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use axum::body::Bytes;
use axum::http::header::HOST;
use axum::{
    extract::ws::{Message as AxumWebSocketMessage, WebSocketUpgrade},
    routing::{get, post},
    Json,
};
use futures::{stream, SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tower::ServiceExt;

use crate::api::{
    impls::auth::{API_KEY_HEADER, ENVD_ACCESS_TOKEN_HEADER, TRAFFIC_ACCESS_TOKEN_HEADER},
    server,
    test_support::{build_api, build_api_with_sandbox_proxy_domains, get_status, TEST_API_KEY},
};

#[test]
fn strip_host_port_handles_dns_and_ipv6_hosts() {
    for (host, expected) in [
        ("sandbox.example.invalid", "sandbox.example.invalid"),
        ("sandbox.example.invalid:443", "sandbox.example.invalid"),
        ("[::1]:8080", "[::1]:8080"),
        ("[::1]", "[::1]"),
        ("::1", "::1"),
    ] {
        assert_eq!(strip_host_port(host), expected);
    }
}

#[test]
fn destination_from_host_matches_configured_domain() {
    let sandbox_id = SandboxId::new();
    let domains = vec!["sandbox.example.invalid".to_string()];
    let host = format!("8080-{sandbox_id}.sandbox.example.invalid");

    let route = ProxyDestination::from_host(Some(&host), &domains)
        .unwrap()
        .expect("host route should match");
    assert_eq!(
        route,
        ProxyDestination {
            sandbox_id,
            target_port: 8080,
        }
    );

    let bare_domain = "sandbox.example.invalid";
    assert_eq!(
        ProxyDestination::from_host(Some(bare_domain), &domains).unwrap(),
        None
    );

    let bad_port = format!("0-{sandbox_id}.sandbox.example.invalid");
    assert!(ProxyDestination::from_host(Some(&bad_port), &domains).is_err());

    let bad_sandbox = "8080-not-a-sandbox.sandbox.example.invalid";
    assert!(ProxyDestination::from_host(Some(bad_sandbox), &domains).is_err());
}

async fn read_http_request_head(stream: &mut tokio::net::TcpStream) {
    let mut request = Vec::new();
    let mut buffer = [0_u8; 1024];
    loop {
        let bytes_read = stream.read(&mut buffer).await.unwrap();
        assert!(bytes_read > 0, "connection closed before request headers");
        request.extend_from_slice(&buffer[..bytes_read]);
        if request.windows(4).any(|window| window == b"\r\n\r\n") {
            return;
        }
    }
}

async fn respond_empty(stream: &mut tokio::net::TcpStream) {
    stream
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n")
        .await
        .unwrap();
}

// `previous_runtime` models the idle flow to the stopped VM. Bytes arriving on
// it mean the client reused that stale connection; a new `accept()` models a
// connection to the next VM that inherited the same address. The return value
// is true only when the previous runtime's connection was reused.

async fn simulate_runtime_generation_change(listener: tokio::net::TcpListener) -> bool {
    let (mut previous_runtime, _) = listener.accept().await.unwrap();
    read_http_request_head(&mut previous_runtime).await;
    respond_empty(&mut previous_runtime).await;

    let mut stale_request = [0_u8; 1024];
    tokio::select! {
        read = previous_runtime.read(&mut stale_request) => {
            match read.unwrap() {
                0 => {
                    let (mut next_runtime, _) = timeout(
                        Duration::from_secs(1),
                        listener.accept(),
                    )
                    .await
                    .expect("client did not connect to the next runtime generation")
                    .unwrap();
                    read_http_request_head(&mut next_runtime).await;
                    respond_empty(&mut next_runtime).await;
                    false
                }
                _ => {
                    // The same address now belongs to another sandbox runtime. A packet on
                    // the previous generation's flow receives the RST observed in production.
                    previous_runtime.set_zero_linger().unwrap();
                    true
                }
            }
        }
        accepted = listener.accept() => {
            let (mut next_runtime, _) = accepted.unwrap();
            read_http_request_head(&mut next_runtime).await;
            respond_empty(&mut next_runtime).await;
            false
        }
    }
}

fn empty_proxy_request(address: SocketAddr) -> Request<Body> {
    Request::builder()
        .uri(format!("http://{address}/health"))
        .body(Body::empty())
        .unwrap()
}

#[tokio::test]
async fn proxy_client_does_not_reuse_connections_across_runtime_generations() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let runtime = tokio::spawn(simulate_runtime_generation_change(listener));
    let client = build_proxy_client();

    let first_response = client.request(empty_proxy_request(address)).await.unwrap();
    assert_eq!(first_response.status(), StatusCode::OK);
    first_response.into_body().collect().await.unwrap();

    let (second_response, reused_previous_runtime) = tokio::join!(
        timeout(
            Duration::from_secs(5),
            client.request(empty_proxy_request(address)),
        ),
        timeout(Duration::from_secs(5), runtime),
    );
    let second_response = second_response.expect("second proxy request timed out");
    let reused_previous_runtime = reused_previous_runtime
        .expect("runtime generation simulation timed out")
        .unwrap();

    assert!(
        !reused_previous_runtime,
        "proxy client reused an idle TCP connection after the runtime generation changed"
    );
    let second_response = second_response.expect("request to the next runtime should succeed");
    assert_eq!(second_response.status(), StatusCode::OK);
    second_response.into_body().collect().await.unwrap();
}

async fn spawn_upstream(router: axum::Router) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    addr
}

async fn start_upstream_server() -> SocketAddr {
    async fn upstream_handler(headers: HeaderMap, uri: Uri) -> Json<Value> {
        Json(json!({
            "path": uri.path(),
            "query": uri.query(),
            "sandbox_header_seen": headers.get(SANDBOX_ID_HEADER).is_some(),
            "e2b_sandbox_header_seen": headers.get(E2B_SANDBOX_ID_HEADER).is_some(),
            "target_port_header_seen": headers.get(TARGET_PORT_HEADER).is_some(),
            "e2b_target_port_header_seen": headers.get(E2B_TARGET_PORT_HEADER).is_some(),
            "api_key_header_seen": headers.get(API_KEY_HEADER).is_some(),
            "admin_token_header_seen": headers.get("x-admin-token").is_some(),
            "traffic_token_header_seen": headers.get(TRAFFIC_ACCESS_TOKEN_HEADER).is_some(),
            "access_token": headers
                .get(ENVD_ACCESS_TOKEN_HEADER)
                .and_then(|value| value.to_str().ok()),
            "authorization": headers
                .get(header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok()),
            "forwarded_host": headers
                .get("x-forwarded-host")
                .and_then(|value| value.to_str().ok()),
        }))
    }

    spawn_upstream(
        axum::Router::new()
            .route("/", get(upstream_handler))
            .route("/{*path}", get(upstream_handler)),
    )
    .await
}

async fn start_connection_header_server() -> SocketAddr {
    async fn connection_handler(headers: HeaderMap) -> Response<Body> {
        let request_foo_seen = headers
            .get("foo")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);

        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONNECTION, "bar")
            .header("bar", "response-hop-by-hop")
            .header("x-request-foo-seen", request_foo_seen.unwrap_or_default())
            .body(Body::empty())
            .unwrap()
    }

    spawn_upstream(axum::Router::new().route("/{*path}", get(connection_handler))).await
}

async fn start_http_rejection_server() -> SocketAddr {
    async fn rejection_handler() -> Response<Body> {
        Response::builder()
            .status(StatusCode::UNAUTHORIZED)
            .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
            .header("x-upstream-error", "denied")
            .body(Body::from("upstream denied http"))
            .unwrap()
    }

    spawn_upstream(axum::Router::new().route("/{*path}", get(rejection_handler))).await
}

async fn start_websocket_upstream_server() -> SocketAddr {
    async fn websocket_handler(
        ws: WebSocketUpgrade,
        headers: HeaderMap,
        uri: Uri,
    ) -> Response<Body> {
        let forwarded_host = headers
            .get("x-forwarded-host")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let requested_protocol = headers
            .get(header::SEC_WEBSOCKET_PROTOCOL)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);

        let mut ws = ws;
        if requested_protocol
            .as_deref()
            .is_some_and(|value| value.split(',').any(|item| item.trim() == "chat"))
        {
            ws = ws.protocols(["chat"]);
        }

        let initial_message = json!({
            "path": uri.path(),
            "query": uri.query(),
            "sandbox_header_seen": headers.get(SANDBOX_ID_HEADER).is_some(),
            "e2b_sandbox_header_seen": headers.get(E2B_SANDBOX_ID_HEADER).is_some(),
            "target_port_header_seen": headers.get(TARGET_PORT_HEADER).is_some(),
            "e2b_target_port_header_seen": headers.get(E2B_TARGET_PORT_HEADER).is_some(),
            "forwarded_host": forwarded_host,
            "requested_protocol": requested_protocol,
        })
        .to_string();

        let mut response = ws.on_upgrade(move |mut socket| async move {
            socket
                .send(AxumWebSocketMessage::Text(initial_message.into()))
                .await
                .unwrap();

            while let Some(message) = socket.next().await {
                let message = match message {
                    Ok(message) => message,
                    Err(_) => break,
                };

                match message {
                    AxumWebSocketMessage::Text(text) => {
                        if socket.send(AxumWebSocketMessage::Text(text)).await.is_err() {
                            break;
                        }
                    }
                    AxumWebSocketMessage::Binary(binary) => {
                        if socket
                            .send(AxumWebSocketMessage::Binary(binary))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    AxumWebSocketMessage::Close(frame) => {
                        let _ = socket.send(AxumWebSocketMessage::Close(frame)).await;
                        break;
                    }
                    AxumWebSocketMessage::Ping(_) | AxumWebSocketMessage::Pong(_) => {}
                }
            }
        });
        response.headers_mut().insert(
            HeaderName::from_static("x-upstream-ws-custom"),
            HeaderValue::from_static("ws-header-value"),
        );
        response.headers_mut().insert(
            header::SEC_WEBSOCKET_EXTENSIONS,
            HeaderValue::from_static("permessage-deflate"),
        );
        response
    }

    spawn_upstream(
        axum::Router::new()
            .route("/", get(websocket_handler))
            .route("/proxy/ws/echo", get(websocket_handler))
            .route("/ws/{*path}", get(websocket_handler)),
    )
    .await
}

async fn start_rejecting_websocket_upstream_server() -> SocketAddr {
    async fn rejecting_handler() -> Response<Body> {
        Response::builder()
            .status(StatusCode::UNAUTHORIZED)
            .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(Body::from("upstream denied websocket"))
            .unwrap()
    }

    spawn_upstream(axum::Router::new().route("/ws/{*path}", get(rejecting_handler))).await
}

async fn start_streaming_sse_server() -> SocketAddr {
    async fn sse_handler() -> Response<Body> {
        let stream = stream::unfold(0, |state| async move {
            match state {
                0 => Some((
                    Ok::<Bytes, Infallible>(Bytes::from_static(b"data: first\n\n")),
                    1,
                )),
                1 => {
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    Some((
                        Ok::<Bytes, Infallible>(Bytes::from_static(b"data: second\n\n")),
                        2,
                    ))
                }
                _ => None,
            }
        });

        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/event-stream")
            .body(Body::from_stream(stream))
            .unwrap()
    }

    spawn_upstream(axum::Router::new().route("/events", get(sse_handler))).await
}

async fn start_large_upload_server() -> SocketAddr {
    async fn upload_handler(request: Request) -> Json<Value> {
        let body = request.into_body().collect().await.unwrap().to_bytes();
        Json(json!({ "size": body.len() }))
    }

    spawn_upstream(axum::Router::new().route("/upload", post(upload_handler))).await
}

async fn start_slow_headers_server() -> SocketAddr {
    async fn slow_handler() -> Response<Body> {
        tokio::time::sleep(Duration::from_millis(150)).await;
        Response::builder()
            .status(StatusCode::OK)
            .body(Body::from("slow"))
            .unwrap()
    }

    spawn_upstream(axum::Router::new().route("/slow", get(slow_handler))).await
}

async fn start_client_stream_response_server() -> SocketAddr {
    async fn client_stream_handler(request: Request) -> Response<Body> {
        let body = request.into_body().collect().await.unwrap().to_bytes();
        Response::builder()
            .status(StatusCode::OK)
            .body(Body::from(body.len().to_string()))
            .unwrap()
    }

    spawn_upstream(axum::Router::new().route(ENVD_STREAM_INPUT_PATH, post(client_stream_handler)))
        .await
}

async fn start_tcp_echo_server() -> SocketAddr {
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let (mut reader, mut writer) = socket.split();
                let _ = tokio::io::copy(&mut reader, &mut writer).await;
            });
        }
    });
    addr
}

async fn proxy_app_for_sandbox_with_state_and_auto_resume(
    sandbox_id: &SandboxId,
    state: crate::orchestrator::SandboxState,
    auto_resume: bool,
) -> axum::Router {
    let api = build_api().await;
    api.orchestrator()
        .set_proxy_target_for_test(*sandbox_id, ProxyTarget::new(Ipv4Addr::LOCALHOST), state)
        .await;
    api.orchestrator()
        .set_auto_resume_for_test(sandbox_id, auto_resume)
        .await
        .unwrap();
    server::new(api)
}

async fn proxy_app_for_sandbox(sandbox_id: &SandboxId) -> axum::Router {
    proxy_app_for_sandbox_with_state_and_auto_resume(
        sandbox_id,
        crate::orchestrator::SandboxState::Running,
        false,
    )
    .await
}

async fn proxy_app_with_access_token_for_sandbox(sandbox_id: &SandboxId) -> (axum::Router, String) {
    let api = build_api().await;
    let access_token = api.traffic_access_token(*sandbox_id);
    api.orchestrator()
        .set_proxy_target_for_test(
            *sandbox_id,
            ProxyTarget::new(Ipv4Addr::LOCALHOST),
            crate::orchestrator::SandboxState::Running,
        )
        .await;
    api.orchestrator()
        .set_allow_public_traffic_for_test(sandbox_id, false)
        .await
        .unwrap();
    (server::new(api), access_token)
}

async fn proxy_app_for_sandbox_with_domains(
    sandbox_id: &SandboxId,
    domains: Vec<String>,
) -> (axum::Router, String) {
    let api = build_api_with_sandbox_proxy_domains(domains).await;
    let access_token = api.traffic_access_token(*sandbox_id);
    api.orchestrator()
        .set_proxy_target_for_test(
            *sandbox_id,
            ProxyTarget::new(Ipv4Addr::LOCALHOST),
            crate::orchestrator::SandboxState::Running,
        )
        .await;
    api.orchestrator()
        .set_allow_public_traffic_for_test(sandbox_id, false)
        .await
        .unwrap();
    (server::new(api), access_token)
}

async fn proxy_app_for_running_sandbox_without_route(sandbox_id: &SandboxId) -> axum::Router {
    let api = build_api().await;
    api.orchestrator()
        .set_metadata_state_for_test(*sandbox_id, crate::orchestrator::SandboxState::Running)
        .await
        .unwrap();
    api.orchestrator()
        .remove_proxy_route_for_test(sandbox_id)
        .await;
    server::new(api)
}

async fn start_proxy_server(sandbox_id: &SandboxId) -> SocketAddr {
    spawn_upstream(proxy_app_for_sandbox(sandbox_id).await).await
}

async fn read_http_response_head(stream: &mut tokio::net::TcpStream) -> String {
    let mut response = Vec::new();
    let mut buffer = [0_u8; 1024];
    loop {
        let bytes_read = stream.read(&mut buffer).await.unwrap();
        assert!(bytes_read > 0, "connection closed before response head");
        response.extend_from_slice(&buffer[..bytes_read]);
        if response.windows(4).any(|window| window == b"\r\n\r\n") {
            return String::from_utf8(response).unwrap();
        }
    }
}

/// Proxies a request to the sandbox and reports whether the guest saw
/// `X-API-Key` and `X-Admin-Token`.
async fn credentials_seen_by_guest(
    app: &axum::Router,
    sandbox_id: SandboxId,
    port: u16,
    headers: &[(&str, &str)],
) -> (bool, bool) {
    let mut request = Request::builder()
        .uri("/proxy/echo")
        .header(SANDBOX_ID_HEADER, sandbox_id.to_string())
        .header(TARGET_PORT_HEADER, port.to_string());
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let payload: Value = serde_json::from_slice(&body).unwrap();
    (
        payload["api_key_header_seen"] == true,
        payload["admin_token_header_seen"] == true,
    )
}

#[test]
fn sanitize_request_headers_removes_internal_routing_headers() {
    let mut headers = HeaderMap::new();
    headers.insert(SANDBOX_ID_HEADER, HeaderValue::from_static("sandbox-id"));
    headers.insert(
        E2B_SANDBOX_ID_HEADER,
        HeaderValue::from_static("sandbox-id"),
    );
    headers.insert(TARGET_PORT_HEADER, HeaderValue::from_static("8080"));
    headers.insert(E2B_TARGET_PORT_HEADER, HeaderValue::from_static("8080"));
    headers.insert(API_KEY_HEADER, HeaderValue::from_static("application-key"));
    headers.insert(HOST, HeaderValue::from_static("client.example"));
    headers.insert(header::CONNECTION, HeaderValue::from_static("keep-alive"));
    headers.insert(
        HeaderName::from_static("x-extra"),
        HeaderValue::from_static("keep"),
    );

    sanitize_request_headers(&mut headers);

    assert!(headers.get(SANDBOX_ID_HEADER).is_none());
    assert!(headers.get(E2B_SANDBOX_ID_HEADER).is_none());
    assert!(headers.get(TARGET_PORT_HEADER).is_none());
    assert!(headers.get(E2B_TARGET_PORT_HEADER).is_none());
    assert_eq!(headers.get(API_KEY_HEADER).unwrap(), "application-key");
    assert!(headers.get(HOST).is_none());
    assert!(headers.get(header::CONNECTION).is_none());
    assert_eq!(headers.get("x-extra").unwrap(), "keep");
}

#[test]
fn build_upstream_uri_preserves_path_and_query() {
    let target = ProxyTarget {
        ip: std::net::Ipv4Addr::LOCALHOST,
    };

    let uri = build_upstream_uri_with_scheme("http", &target, 8080, "echo/test", Some("foo=bar"))
        .unwrap();

    assert_eq!(uri.to_string(), "http://127.0.0.1:8080/echo/test?foo=bar");
}

#[test]
fn classifies_only_envd_stream_input_requests() {
    assert!(is_envd_stream_input_request(
        &Method::POST,
        ENVD_STREAM_INPUT_PATH
    ));
    assert!(!is_envd_stream_input_request(
        &Method::GET,
        ENVD_STREAM_INPUT_PATH
    ));
    assert!(!is_envd_stream_input_request(
        &Method::POST,
        "/process.Process/Connect"
    ));
}

#[tokio::test]
async fn application_proxy_auth_respects_public_and_private_ingress() {
    let upstream_addr = start_upstream_server().await;
    let api = build_api().await;
    let sandbox_id = SandboxId::new();
    api.orchestrator()
        .set_proxy_target_for_test(
            sandbox_id,
            ProxyTarget::new(Ipv4Addr::LOCALHOST),
            crate::orchestrator::SandboxState::Running,
        )
        .await;

    let app = server::new(Arc::clone(&api));
    let sandbox_id_text = sandbox_id.to_string();
    let port = upstream_addr.port().to_string();
    let route = [
        (SANDBOX_ID_HEADER, sandbox_id_text.as_str()),
        (TARGET_PORT_HEADER, port.as_str()),
    ];
    assert_eq!(
        get_status(&app, "/proxy/public", &route).await,
        StatusCode::OK
    );

    api.orchestrator()
        .set_allow_public_traffic_for_test(&sandbox_id, false)
        .await
        .unwrap();
    let traffic_token = api.traffic_access_token(sandbox_id);

    for credential in [
        None,
        Some((API_KEY_HEADER, TEST_API_KEY)),
        Some((TRAFFIC_ACCESS_TOKEN_HEADER, "incorrect")),
        Some((ENVD_ACCESS_TOKEN_HEADER, "envd-token")),
    ] {
        let mut headers = route.to_vec();
        if let Some((header_name, value)) = credential {
            headers.push((header_name, value));
        }
        assert_eq!(
            get_status(&app, "/proxy/private", &headers).await,
            StatusCode::UNAUTHORIZED
        );
    }

    let mut headers = route.to_vec();
    headers.push((TRAFFIC_ACCESS_TOKEN_HEADER, traffic_token.as_str()));
    headers.push((API_KEY_HEADER, "application-api-key"));
    assert_eq!(
        get_status(&app, "/proxy/private", &headers).await,
        StatusCode::OK
    );
}

#[tokio::test]
async fn envd_proxy_auth_depends_only_on_secure_mode_and_envd_token() {
    let api = build_api().await;
    let sandbox_id = SandboxId::new();
    api.orchestrator()
        .set_proxy_target_for_test(
            sandbox_id,
            ProxyTarget::new(Ipv4Addr::LOCALHOST),
            crate::orchestrator::SandboxState::Running,
        )
        .await;
    let target_port = ConfigManager::global_config()
        .tools
        .control_plane_port
        .to_string();
    let app = server::new(Arc::clone(&api));
    let sandbox_id_text = sandbox_id.to_string();
    let route = [
        (SANDBOX_ID_HEADER, sandbox_id_text.as_str()),
        (TARGET_PORT_HEADER, target_port.as_str()),
    ];
    let envd_paths = ["/health", "/metrics", "/proxy/health", "/proxy/metrics"];
    for path in envd_paths {
        assert_ne!(
            get_status(&app, path, &route).await,
            StatusCode::UNAUTHORIZED
        );
    }

    api.orchestrator()
        .set_secure_for_test(&sandbox_id, true)
        .await
        .unwrap();
    let metadata = api
        .orchestrator()
        .get_sandbox(&sandbox_id)
        .await
        .unwrap()
        .unwrap();
    let envd_token = api.orchestrator().get_envd_access_token(&metadata).unwrap();
    let traffic_token = api.traffic_access_token(sandbox_id);

    for credential in [
        None,
        Some((API_KEY_HEADER, TEST_API_KEY)),
        Some((TRAFFIC_ACCESS_TOKEN_HEADER, traffic_token.as_str())),
        Some((ENVD_ACCESS_TOKEN_HEADER, "incorrect")),
    ] {
        for path in envd_paths {
            let mut headers = route.to_vec();
            if let Some((header_name, value)) = credential {
                headers.push((header_name, value));
            }
            assert_eq!(
                get_status(&app, path, &headers).await,
                StatusCode::UNAUTHORIZED
            );
        }
    }

    let mut headers = route.to_vec();
    headers.push((ENVD_ACCESS_TOKEN_HEADER, envd_token.expose()));
    for path in envd_paths {
        assert_ne!(
            get_status(&app, path, &headers).await,
            StatusCode::UNAUTHORIZED
        );
    }
}

#[tokio::test]
async fn proxy_requires_routing_headers() {
    let app = server::new(build_api().await);

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/proxy/hello")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body, Bytes::from_static(b"missing sandbox routing header"));
}

#[tokio::test]
async fn proxy_reports_unavailable_sandbox_state() {
    let gone = "sandbox is not proxyable in its current state";
    for (state, name, status, message) in [
        (SandboxState::Paused, "paused", StatusCode::GONE, gone),
        (SandboxState::Killing, "killing", StatusCode::GONE, gone),
        (
            SandboxState::Unhealthy,
            "unhealthy",
            StatusCode::SERVICE_UNAVAILABLE,
            "sandbox is temporarily unresponsive",
        ),
    ] {
        let id = SandboxId::new();
        let app = proxy_app_for_sandbox_with_state_and_auto_resume(&id, state, false).await;
        let response = app
            .oneshot(
                Request::get("/proxy/health")
                    .header(SANDBOX_ID_HEADER, id.to_string())
                    .header(TARGET_PORT_HEADER, "8080")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), status, "{name}");
        assert_eq!(response.headers()["x-agentenv-sandbox-state"], name);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(body, message, "{name}");
    }
}

#[tokio::test]
async fn proxy_attempts_auto_resume_for_paused_sandbox_when_enabled() {
    let upstream_addr = start_upstream_server().await;
    let sandbox_id = SandboxId::new();
    let app = proxy_app_for_sandbox_with_state_and_auto_resume(
        &sandbox_id,
        crate::orchestrator::SandboxState::Paused,
        true,
    )
    .await;

    let response = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/proxy/health")
                .header(SANDBOX_ID_HEADER, sandbox_id.to_string())
                .header(TARGET_PORT_HEADER, upstream_addr.port().to_string())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body, Bytes::from_static(b"sandbox auto-resume failed"));
}

#[tokio::test]
async fn paused_secure_envd_auto_resume_requires_valid_access_token() {
    let sandbox_id = SandboxId::new();
    let api = build_api().await;
    api.orchestrator()
        .set_proxy_target_for_test(
            sandbox_id,
            ProxyTarget::new(Ipv4Addr::LOCALHOST),
            crate::orchestrator::SandboxState::Paused,
        )
        .await;
    api.orchestrator()
        .set_auto_resume_for_test(&sandbox_id, true)
        .await
        .unwrap();
    api.orchestrator()
        .set_secure_for_test(&sandbox_id, true)
        .await
        .unwrap();
    let metadata = api
        .orchestrator()
        .get_sandbox(&sandbox_id)
        .await
        .unwrap()
        .expect("paused sandbox metadata");
    let valid_token = api
        .orchestrator()
        .get_envd_access_token(&metadata)
        .expect("secure paused sandbox token");
    let app = server::new(api);

    for token in [None, Some("incorrect")] {
        let mut request = Request::builder()
            .method(Method::GET)
            .uri("/proxy/health")
            .header(SANDBOX_ID_HEADER, sandbox_id.to_string())
            .header(
                TARGET_PORT_HEADER,
                ConfigManager::global_config()
                    .tools
                    .control_plane_port
                    .to_string(),
            );
        if let Some(token) = token {
            request = request.header(ENVD_ACCESS_TOKEN_HEADER, token);
        }
        let response = app
            .clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    let response = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/proxy/health")
                .header(SANDBOX_ID_HEADER, sandbox_id.to_string())
                .header(
                    TARGET_PORT_HEADER,
                    ConfigManager::global_config()
                        .tools
                        .control_plane_port
                        .to_string(),
                )
                .header(ENVD_ACCESS_TOKEN_HEADER, valid_token.expose())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
}

#[tokio::test]
async fn proxy_returns_bad_gateway_for_running_sandbox_without_runtime_route() {
    let upstream_addr = start_upstream_server().await;
    let sandbox_id = SandboxId::new();
    let app = proxy_app_for_running_sandbox_without_route(&sandbox_id).await;

    let response = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/proxy/health")
                .header(SANDBOX_ID_HEADER, sandbox_id.to_string())
                .header(TARGET_PORT_HEADER, upstream_addr.port().to_string())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        body,
        Bytes::from_static(b"sandbox route is temporarily unavailable")
    );
}

#[tokio::test]
async fn proxy_rejects_invalid_target_port_with_stable_error_body() {
    let sandbox_id = SandboxId::new();
    let app = proxy_app_for_sandbox(&sandbox_id).await;

    let response = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/proxy/health")
                .header(SANDBOX_ID_HEADER, sandbox_id.to_string())
                .header(TARGET_PORT_HEADER, "0")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        body,
        Bytes::from_static(b"invalid target port routing header")
    );
}

#[tokio::test]
async fn proxy_strips_only_the_prefix_and_preserves_raw_path_and_query() {
    let upstream_addr = start_upstream_server().await;
    let sandbox_id = SandboxId::new();
    let app = proxy_app_for_sandbox(&sandbox_id).await;

    for (uri, path, query) in [
        ("/proxy?foo=bar", "/", Some("foo=bar")),
        ("/proxy/?foo=bar", "/", Some("foo=bar")),
        ("/proxy/a%2Fb/%2525", "/a%2Fb/%2525", None),
        ("/proxy//api", "//api", None),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::get(uri)
                    .header(SANDBOX_ID_HEADER, sandbox_id.to_string())
                    .header(TARGET_PORT_HEADER, upstream_addr.port().to_string())
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK, "{uri}");
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let payload: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(payload["path"], path, "{uri}");
        assert_eq!(payload["query"], json!(query), "{uri}");
    }
}

#[tokio::test]
async fn proxy_forwards_application_headers_and_strips_internal_headers() {
    let upstream_addr = start_upstream_server().await;
    let sandbox_id = SandboxId::new();
    let app = proxy_app_for_sandbox(&sandbox_id).await;

    let response = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/proxy/echo/test?foo=bar".to_string())
                .header("host", "client.example")
                .header(API_KEY_HEADER, "application-key")
                .header(header::AUTHORIZATION, "Bearer application-token")
                .header(SANDBOX_ID_HEADER, sandbox_id.to_string())
                .header(TARGET_PORT_HEADER, upstream_addr.port().to_string())
                .header(ENVD_ACCESS_TOKEN_HEADER, "envd-token")
                .header(TRAFFIC_ACCESS_TOKEN_HEADER, "traffic-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);

    let body = response.into_body().collect().await.unwrap().to_bytes();
    let payload: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload["path"], "/echo/test");
    assert_eq!(payload["query"], "foo=bar");
    assert_eq!(payload["sandbox_header_seen"], false);
    assert_eq!(payload["e2b_sandbox_header_seen"], false);
    assert_eq!(payload["target_port_header_seen"], false);
    assert_eq!(payload["e2b_target_port_header_seen"], false);
    assert!(payload["access_token"].is_null());
    assert_eq!(payload["traffic_token_header_seen"], false);
    assert_eq!(payload["forwarded_host"], "client.example");
    assert_eq!(payload["api_key_header_seen"], true);
    assert_eq!(payload["authorization"], "Bearer application-token");
}

#[tokio::test]
async fn proxy_strips_agentenv_credentials_that_do_not_authenticate() {
    use crate::api::impls::auth::{ADMIN_TOKEN_HEADER, TEAM_ID_HEADER};
    use agentenv_domain::{ApiKeyHash, NewApiKey, TeamBan, TeamSlug, TeamUpdate};

    let port = start_upstream_server().await.port();
    let sandbox_id = SandboxId::new();
    let api = build_api().await;
    api.orchestrator()
        .set_proxy_target_for_test(
            sandbox_id,
            ProxyTarget::new(Ipv4Addr::LOCALHOST),
            crate::orchestrator::SandboxState::Running,
        )
        .await;
    let team = api
        .meta()
        .create_team(TeamSlug::parse("banned-team").unwrap(), "Banned".into())
        .await
        .unwrap();
    let team_key = format!("aenv_{}", "e".repeat(40));
    api.meta()
        .create_api_key(NewApiKey {
            id: uuid::Uuid::now_v7(),
            team_id: team.id,
            name: "test".into(),
            hash: ApiKeyHash::of(&team_key),
            mask_prefix: team_key[5..7].into(),
            mask_suffix: team_key[team_key.len() - 4..].into(),
            value_length: 40,
        })
        .await
        .unwrap();
    api.meta()
        .update_team(
            team.id,
            TeamUpdate {
                ban: Some(TeamBan::Banned { reason: None }),
                ..TeamUpdate::default()
            },
        )
        .await
        .unwrap();
    let app = server::new(api);

    // The admin key with an unknown X-Team-ID does not authenticate.
    assert_eq!(
        credentials_seen_by_guest(
            &app,
            sandbox_id,
            port,
            &[(API_KEY_HEADER, TEST_API_KEY), (TEAM_ID_HEADER, "0")],
        )
        .await,
        (false, false)
    );
    // Neither does the key of a banned team.
    assert_eq!(
        credentials_seen_by_guest(
            &app,
            sandbox_id,
            port,
            &[(API_KEY_HEADER, team_key.as_str())],
        )
        .await,
        (false, false)
    );
    // An admin token is removed without taking the application's key.
    assert_eq!(
        credentials_seen_by_guest(
            &app,
            sandbox_id,
            port,
            &[
                (ADMIN_TOKEN_HEADER, TEST_API_KEY),
                (API_KEY_HEADER, "application-key"),
            ],
        )
        .await,
        (true, false)
    );
    // Values that are not AgentENV credentials are the application's.
    assert_eq!(
        credentials_seen_by_guest(
            &app,
            sandbox_id,
            port,
            &[
                (ADMIN_TOKEN_HEADER, "application-token"),
                (API_KEY_HEADER, "aenv_unknown"),
            ],
        )
        .await,
        (true, true)
    );
}

#[tokio::test]
async fn proxy_strips_connection_nominated_headers_on_requests_and_responses() {
    let upstream_addr = start_connection_header_server().await;
    let sandbox_id = SandboxId::new();
    let app = proxy_app_for_sandbox(&sandbox_id).await;

    let response = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/proxy/check")
                .header(SANDBOX_ID_HEADER, sandbox_id.to_string())
                .header(TARGET_PORT_HEADER, upstream_addr.port().to_string())
                .header(header::CONNECTION, "foo")
                .header("foo", "request-hop-by-hop")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("x-request-foo-seen")
            .unwrap()
            .to_str()
            .unwrap(),
        ""
    );
    assert!(response.headers().get(header::CONNECTION).is_none());
    assert!(response.headers().get("bar").is_none());
}

#[tokio::test]
async fn proxy_preserves_upstream_http_error_status_headers_and_body() {
    let upstream_addr = start_http_rejection_server().await;
    let sandbox_id = SandboxId::new();
    let app = proxy_app_for_sandbox(&sandbox_id).await;

    let response = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/proxy/reject")
                .header(SANDBOX_ID_HEADER, sandbox_id.to_string())
                .header(TARGET_PORT_HEADER, upstream_addr.port().to_string())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        response.headers().get(header::CONTENT_TYPE).unwrap(),
        "text/plain; charset=utf-8"
    );
    assert_eq!(
        response.headers().get("x-upstream-error").unwrap(),
        "denied"
    );

    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body, Bytes::from_static(b"upstream denied http"));
}

#[tokio::test]
async fn proxy_fallback_dispatches_when_routing_header_is_present() {
    let upstream_addr = start_upstream_server().await;
    let sandbox_id = SandboxId::new();
    let app = proxy_app_for_sandbox(&sandbox_id).await;

    let response = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/api/files?path=/")
                .header(SANDBOX_ID_HEADER, sandbox_id.to_string())
                .header(TARGET_PORT_HEADER, upstream_addr.port().to_string())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let payload: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload["path"], "/api/files");
    assert_eq!(payload["query"], "path=/");
    assert_eq!(payload["sandbox_header_seen"], false);
    assert_eq!(payload["target_port_header_seen"], false);
}

#[tokio::test]
async fn proxy_fallback_dispatches_with_e2b_header_alias() {
    let upstream_addr = start_upstream_server().await;
    let sandbox_id = SandboxId::new();
    let app = proxy_app_for_sandbox(&sandbox_id).await;

    let response = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/envd/health")
                .header(E2B_SANDBOX_ID_HEADER, sandbox_id.to_string())
                .header(E2B_TARGET_PORT_HEADER, upstream_addr.port().to_string())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let payload: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload["path"], "/envd/health");
}

#[tokio::test]
async fn proxy_fallback_returns_not_found_without_routing_header() {
    let app = server::new(build_api().await);

    let response = app
        .oneshot(
            Request::builder()
                .uri("/nonexistent/path")
                .header(API_KEY_HEADER, TEST_API_KEY)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let content_type = response
        .headers()
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    assert!(
        content_type.starts_with("application/json"),
        "unexpected content-type: {content_type}"
    );
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let payload: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload["code"], 404);
    let message = payload["message"].as_str().unwrap();
    assert!(
        message.contains("route not found: GET /nonexistent/path"),
        "unexpected message: {message}"
    );
}

#[tokio::test]
async fn sandbox_proxy_host_routes_control_paths_and_authority() {
    let upstream_addr = start_upstream_server().await;
    let sandbox_id = SandboxId::new();
    let (app, access_token) = proxy_app_for_sandbox_with_domains(
        &sandbox_id,
        vec!["sandbox.example.invalid".to_string()],
    )
    .await;

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/health")
                .header(
                    "host",
                    format!(
                        "{}-{}.sandbox.example.invalid",
                        upstream_addr.port(),
                        sandbox_id
                    ),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/health?foo=bar")
                .header(TRAFFIC_ACCESS_TOKEN_HEADER, &access_token)
                .header(
                    "host",
                    format!(
                        "{}-{}.sandbox.example.invalid",
                        upstream_addr.port(),
                        sandbox_id
                    ),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let payload: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload["path"], "/health");
    assert_eq!(payload["query"], "foo=bar");
    assert_eq!(payload["sandbox_header_seen"], false);
    assert_eq!(payload["target_port_header_seen"], false);

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!(
                    "http://{}-{}.sandbox.example.invalid/authority",
                    upstream_addr.port(),
                    sandbox_id
                ))
                .header(TRAFFIC_ACCESS_TOKEN_HEADER, &access_token)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let payload: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload["path"], "/authority");
}

#[tokio::test]
async fn host_route_preserves_paths_and_takes_precedence_over_headers() {
    let upstream = start_upstream_server().await;
    let sandbox_id = SandboxId::new();
    let host = format!("{}-{sandbox_id}.sandbox.example.invalid", upstream.port());
    let (app, token) = proxy_app_for_sandbox_with_domains(
        &sandbox_id,
        vec!["sandbox.example.invalid".to_string()],
    )
    .await;

    for uri in [
        "/",
        "/health",
        "/metrics",
        "/sandboxes",
        "/proxy",
        "/proxy/",
        "/proxy/foo",
        "/proxy/health",
        "/proxy/metrics",
        "/proxy/proxy/a%2Fb",
        "/proxy//api",
        "/proxyish",
    ] {
        for conflicting_headers in [false, true] {
            let mut request = Request::builder()
                .uri(format!("{uri}?x=1"))
                .header(HOST, &host)
                .header(TRAFFIC_ACCESS_TOKEN_HEADER, &token);
            if conflicting_headers {
                request = request
                    .header(SANDBOX_ID_HEADER, SandboxId::new().to_string())
                    .header(TARGET_PORT_HEADER, "1");
            }
            let response = app
                .clone()
                .oneshot(request.body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK, "{uri}");
            let body = response.into_body().collect().await.unwrap().to_bytes();
            let payload: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(payload["path"], uri);
            assert_eq!(payload["query"], "x=1");
            assert_eq!(payload["sandbox_header_seen"], false);
            assert_eq!(payload["target_port_header_seen"], false);
        }
    }

    let response = app
        .oneshot(
            Request::builder()
                .uri("/proxy/health")
                .header(HOST, host)
                .header(SANDBOX_ID_HEADER, SandboxId::new().to_string())
                .header(TARGET_PORT_HEADER, "1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn sandbox_auth_failures_keep_the_proxy_route_source() {
    let sandbox_id = SandboxId::new();
    let (app, _) = proxy_app_with_access_token_for_sandbox(&sandbox_id).await;
    let request = |uri: &str, id: SandboxId| {
        Request::builder()
            .uri(uri)
            .header(SANDBOX_ID_HEADER, id.to_string())
            .header(TARGET_PORT_HEADER, "8080")
            .body(Body::empty())
            .unwrap()
    };

    let denied = app
        .clone()
        .oneshot(request("/health", sandbox_id))
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
    assert!(matches!(
        denied.extensions().get::<HttpRouteSource>(),
        Some(HttpRouteSource::ProxyHeader)
    ));

    let missing = app
        .oneshot(request("/proxy/health", SandboxId::new()))
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    assert!(matches!(
        missing.extensions().get::<HttpRouteSource>(),
        Some(HttpRouteSource::ProxyPrefix)
    ));
}

#[tokio::test]
async fn health_and_metrics_with_routing_headers_use_sandbox_auth_and_forwarding() {
    let upstream = start_upstream_server().await;
    let sandbox_id = SandboxId::new();
    let (app, token) = proxy_app_with_access_token_for_sandbox(&sandbox_id).await;
    let id = sandbox_id.to_string();
    let port = upstream.port().to_string();
    for path in ["/health", "/metrics"] {
        for (id_header, port_header) in [
            (SANDBOX_ID_HEADER, TARGET_PORT_HEADER),
            (E2B_SANDBOX_ID_HEADER, E2B_TARGET_PORT_HEADER),
        ] {
            let route = [(id_header, id.as_str()), (port_header, port.as_str())];
            assert_eq!(
                get_status(&app, path, &route).await,
                StatusCode::UNAUTHORIZED
            );
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(format!("{path}?x=1"))
                        .header(id_header, &id)
                        .header(port_header, &port)
                        .header(TRAFFIC_ACCESS_TOKEN_HEADER, &token)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let body = response.into_body().collect().await.unwrap().to_bytes();
            let payload: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(payload["path"], path);
            assert_eq!(payload["query"], "x=1");
            assert_eq!(payload["traffic_token_header_seen"], false);
        }
    }
}

#[tokio::test]
async fn proxy_accepts_e2b_compatible_headers() {
    let upstream_addr = start_upstream_server().await;
    let sandbox_id = SandboxId::new();
    let (app, access_token) = proxy_app_with_access_token_for_sandbox(&sandbox_id).await;

    let response = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/proxy/e2b/health")
                .header(API_KEY_HEADER, TEST_API_KEY)
                .header(ENVD_ACCESS_TOKEN_HEADER, "envd-token")
                .header(TRAFFIC_ACCESS_TOKEN_HEADER, access_token)
                .header(E2B_SANDBOX_ID_HEADER, sandbox_id.to_string())
                .header(E2B_TARGET_PORT_HEADER, upstream_addr.port().to_string())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);

    let body = response.into_body().collect().await.unwrap().to_bytes();
    let payload: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload["path"], "/e2b/health");
    assert_eq!(payload["api_key_header_seen"], false);
    assert_eq!(payload["traffic_token_header_seen"], false);
    assert_eq!(payload["sandbox_header_seen"], false);
    assert_eq!(payload["e2b_sandbox_header_seen"], false);
    assert_eq!(payload["target_port_header_seen"], false);
    assert_eq!(payload["e2b_target_port_header_seen"], false);
    assert!(
        payload["access_token"].is_null(),
        "envd credential leaked to application port"
    );
}

#[tokio::test]
async fn proxy_streams_sse_response_without_buffering_entire_body() {
    let upstream_addr = start_streaming_sse_server().await;
    let sandbox_id = SandboxId::new();
    let app = proxy_app_for_sandbox(&sandbox_id).await;

    let response = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/proxy/events")
                .header(SANDBOX_ID_HEADER, sandbox_id.to_string())
                .header(TARGET_PORT_HEADER, upstream_addr.port().to_string())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get(header::CONTENT_TYPE).unwrap(),
        "text/event-stream"
    );

    let mut stream = response.into_body().into_data_stream();
    let first_chunk = tokio::time::timeout(Duration::from_millis(50), stream.next())
        .await
        .expect("first chunk should not wait for the full body")
        .unwrap()
        .unwrap();
    assert_eq!(first_chunk, Bytes::from_static(b"data: first\n\n"));

    let second_chunk = tokio::time::timeout(Duration::from_millis(250), stream.next())
        .await
        .expect("second chunk should still be streamed through")
        .unwrap()
        .unwrap();
    assert_eq!(second_chunk, Bytes::from_static(b"data: second\n\n"));
}

#[tokio::test]
async fn proxy_forwards_large_request_bodies() {
    let upstream_addr = start_large_upload_server().await;
    let sandbox_id = SandboxId::new();
    let app = proxy_app_for_sandbox(&sandbox_id).await;
    let chunk = vec![b'x'; 1024 * 1024];
    let expected_size = chunk.len() * 3;
    let body_stream = stream::iter(vec![
        Ok::<Bytes, Infallible>(Bytes::from(chunk.clone())),
        Ok::<Bytes, Infallible>(Bytes::from(chunk.clone())),
        Ok::<Bytes, Infallible>(Bytes::from(chunk)),
    ]);

    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/proxy/upload")
                .header(SANDBOX_ID_HEADER, sandbox_id.to_string())
                .header(TARGET_PORT_HEADER, upstream_addr.port().to_string())
                .body(Body::from_stream(body_stream))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);

    let body = response.into_body().collect().await.unwrap().to_bytes();
    let payload: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload["size"], expected_size);
}

#[tokio::test]
async fn proxy_allows_slow_uploads_while_body_makes_progress() {
    let upstream_addr = start_large_upload_server().await;
    let sandbox_id = SandboxId::new();
    let app = proxy_app_for_sandbox(&sandbox_id).await;
    let body_stream = stream::unfold(0, |state| async move {
        match state {
            0 => Some((Ok::<Bytes, Infallible>(Bytes::from_static(b"first")), 1)),
            1 => {
                tokio::time::sleep(Duration::from_millis(50)).await;
                Some((Ok::<Bytes, Infallible>(Bytes::from_static(b"second")), 2))
            }
            2 => {
                tokio::time::sleep(Duration::from_millis(50)).await;
                Some((Ok::<Bytes, Infallible>(Bytes::from_static(b"third")), 3))
            }
            _ => None,
        }
    });

    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/proxy/upload")
                .header(SANDBOX_ID_HEADER, sandbox_id.to_string())
                .header(TARGET_PORT_HEADER, upstream_addr.port().to_string())
                .body(Body::from_stream(body_stream))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);

    let body = response.into_body().collect().await.unwrap().to_bytes();
    let payload: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload["size"], 16);
}

#[tokio::test]
async fn proxy_returns_gateway_timeout_when_upstream_headers_are_too_slow() {
    let upstream_addr = start_slow_headers_server().await;
    let sandbox_id = SandboxId::new();
    let app = proxy_app_for_sandbox(&sandbox_id).await;

    let response = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/proxy/slow")
                .header(SANDBOX_ID_HEADER, sandbox_id.to_string())
                .header(TARGET_PORT_HEADER, upstream_addr.port().to_string())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
}

#[tokio::test]
async fn proxy_keeps_envd_stream_input_alive_with_body_activity() {
    let upstream_addr = start_client_stream_response_server().await;
    let sandbox_id = SandboxId::new();
    let app = proxy_app_for_sandbox(&sandbox_id).await;
    let body_stream = stream::unfold(0, |state| async move {
        match state {
            0 => Some((Ok::<Bytes, Infallible>(Bytes::from_static(b"first")), 1)),
            1 => {
                tokio::time::sleep(Duration::from_millis(60)).await;
                Some((Ok::<Bytes, Infallible>(Bytes::from_static(b"second")), 2))
            }
            2 => {
                tokio::time::sleep(Duration::from_millis(60)).await;
                Some((Ok::<Bytes, Infallible>(Bytes::from_static(b"third")), 3))
            }
            _ => None,
        }
    });

    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(ENVD_STREAM_INPUT_PATH)
                .header(SANDBOX_ID_HEADER, sandbox_id.to_string())
                .header(TARGET_PORT_HEADER, upstream_addr.port().to_string())
                .body(Body::from_stream(body_stream))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body, Bytes::from_static(b"16"));
}

#[tokio::test]
async fn proxy_connect_tunnels_raw_tcp_via_header_route() {
    let upstream_addr = start_tcp_echo_server().await;
    let sandbox_id = SandboxId::new();
    let proxy_addr = start_proxy_server(&sandbox_id).await;

    let mut stream = tokio::net::TcpStream::connect(proxy_addr).await.unwrap();
    stream
        .write_all(
            format!(
                "CONNECT ignored.example:443 HTTP/1.1\r\n\
                 Host: ignored.example:443\r\n\
                 {SANDBOX_ID_HEADER}: {sandbox_id}\r\n\
                 {TARGET_PORT_HEADER}: {port}\r\n\
                 \r\n",
                port = upstream_addr.port(),
            )
            .as_bytes(),
        )
        .await
        .unwrap();

    let head = read_http_response_head(&mut stream).await;
    assert!(
        head.starts_with("HTTP/1.1 200"),
        "unexpected CONNECT response: {head}"
    );

    // The tunnel forwards bytes in both directions and stays open.
    for payload in [b"ping".as_slice(), b"second message".as_slice()] {
        stream.write_all(payload).await.unwrap();
        let mut echoed = vec![0_u8; payload.len()];
        stream.read_exact(&mut echoed).await.unwrap();
        assert_eq!(echoed, payload);
    }
}

#[tokio::test]
async fn proxy_connect_tunnels_raw_tcp_via_host_route() {
    let upstream_addr = start_tcp_echo_server().await;
    let sandbox_id = SandboxId::new();
    let domain = "sandbox.example.invalid";
    let (app, access_token) =
        proxy_app_for_sandbox_with_domains(&sandbox_id, vec![domain.to_string()]).await;
    let proxy_addr = spawn_upstream(app).await;
    let authority = format!("{}-{sandbox_id}.{domain}", upstream_addr.port());

    let mut stream = tokio::net::TcpStream::connect(proxy_addr).await.unwrap();
    stream
        .write_all(
            format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n{TRAFFIC_ACCESS_TOKEN_HEADER}: {access_token}\r\n\r\n").as_bytes(),
        )
        .await
        .unwrap();

    let head = read_http_response_head(&mut stream).await;
    assert!(
        head.starts_with("HTTP/1.1 200"),
        "unexpected CONNECT response: {head}"
    );

    stream.write_all(b"ping").await.unwrap();
    let mut echoed = [0_u8; 4];
    stream.read_exact(&mut echoed).await.unwrap();
    assert_eq!(&echoed, b"ping");
}

/// Finds an ephemeral port that is verifiably refusing connections. A
/// bind-then-drop port can be snatched by a parallel test between the
/// drop and the connect, so verify with a real connection attempt and
/// retry on collision.
async fn refusing_local_port() -> u16 {
    for _ in 0..10 {
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        if tokio::net::TcpStream::connect((Ipv4Addr::LOCALHOST, port))
            .await
            .is_err()
        {
            return port;
        }
    }
    panic!("failed to find a refusing local port");
}

#[tokio::test]
async fn proxy_connect_returns_bad_gateway_for_unreachable_sandbox_port() {
    let closed_port = refusing_local_port().await;

    let sandbox_id = SandboxId::new();
    let proxy_addr = start_proxy_server(&sandbox_id).await;

    let mut stream = tokio::net::TcpStream::connect(proxy_addr).await.unwrap();
    stream
        .write_all(
            format!(
                "CONNECT ignored.example:443 HTTP/1.1\r\n\
                 Host: ignored.example:443\r\n\
                 {SANDBOX_ID_HEADER}: {sandbox_id}\r\n\
                 {TARGET_PORT_HEADER}: {closed_port}\r\n\
                 \r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();

    let head = read_http_response_head(&mut stream).await;
    assert!(
        head.starts_with("HTTP/1.1 502"),
        "unexpected CONNECT response: {head}"
    );
}

#[tokio::test]
async fn proxy_connect_requires_routing_headers() {
    let sandbox_id = SandboxId::new();
    let proxy_addr = start_proxy_server(&sandbox_id).await;

    let mut stream = tokio::net::TcpStream::connect(proxy_addr).await.unwrap();
    stream
        .write_all(b"CONNECT ignored.example:443 HTTP/1.1\r\nHost: ignored.example:443\r\n\r\n")
        .await
        .unwrap();

    let head = read_http_response_head(&mut stream).await;
    assert!(
        head.starts_with("HTTP/1.1 401"),
        "unexpected CONNECT response: {head}"
    );
}

#[tokio::test]
async fn host_route_preserves_proxy_prefix_on_websocket_upgrade() {
    let upstream = start_websocket_upstream_server().await;
    let sandbox_id = SandboxId::new();
    let (app, token) = proxy_app_for_sandbox_with_domains(
        &sandbox_id,
        vec!["sandbox.example.invalid".to_string()],
    )
    .await;
    let proxy = spawn_upstream(app).await;
    let mut request = format!("ws://{proxy}/proxy/ws/echo?x=1")
        .into_client_request()
        .unwrap();
    let host = format!("{}-{sandbox_id}.sandbox.example.invalid", upstream.port());
    request.headers_mut().insert(HOST, host.parse().unwrap());
    request
        .headers_mut()
        .insert(TRAFFIC_ACCESS_TOKEN_HEADER, token.parse().unwrap());

    let (mut websocket, _) = connect_async(request).await.unwrap();
    let message = websocket.next().await.unwrap().unwrap();
    let payload: Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
    assert_eq!(payload["path"], "/proxy/ws/echo");
    assert_eq!(payload["query"], "x=1");
    websocket.close(None).await.unwrap();
}

#[tokio::test]
async fn proxy_bridges_websocket_upgrade_and_bidirectional_messages() {
    check_websocket_proxy("/proxy/ws/echo", "/ws/echo").await;
}

#[tokio::test]
async fn proxy_root_with_trailing_slash_upgrades_websocket() {
    check_websocket_proxy("/proxy/", "/").await;
}

async fn check_websocket_proxy(path: &str, expected_path: &str) {
    let upstream_addr = start_websocket_upstream_server().await;
    let sandbox_id = SandboxId::new();
    let proxy_addr = start_proxy_server(&sandbox_id).await;

    let mut request = format!("ws://{proxy_addr}{path}?foo=bar")
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("x-api-key", HeaderValue::from_static(TEST_API_KEY));
    request.headers_mut().insert(
        SANDBOX_ID_HEADER,
        HeaderValue::from_str(&sandbox_id.to_string()).unwrap(),
    );
    request.headers_mut().insert(
        TARGET_PORT_HEADER,
        HeaderValue::from_str(&upstream_addr.port().to_string()).unwrap(),
    );
    request
        .headers_mut()
        .insert(HOST, HeaderValue::from_static("client.example"));
    request.headers_mut().insert(
        header::SEC_WEBSOCKET_PROTOCOL,
        HeaderValue::from_static("chat"),
    );

    let (mut websocket, response) = connect_async(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
    assert_eq!(
        response
            .headers()
            .get(header::SEC_WEBSOCKET_PROTOCOL)
            .unwrap(),
        "chat"
    );
    assert_eq!(
        response.headers().get("x-upstream-ws-custom").unwrap(),
        "ws-header-value",
        "upstream WebSocket handshake response headers should be forwarded to the client"
    );
    assert!(
        response
            .headers()
            .get(header::SEC_WEBSOCKET_EXTENSIONS)
            .is_none(),
        "upstream sec-websocket-* headers should not leak through the proxy"
    );

    let initial_message = websocket.next().await.unwrap().unwrap();
    let initial_payload: Value = serde_json::from_str(initial_message.to_text().unwrap()).unwrap();
    assert_eq!(initial_payload["path"], expected_path);
    assert_eq!(initial_payload["query"], "foo=bar");
    assert_eq!(initial_payload["sandbox_header_seen"], false);
    assert_eq!(initial_payload["e2b_sandbox_header_seen"], false);
    assert_eq!(initial_payload["target_port_header_seen"], false);
    assert_eq!(initial_payload["e2b_target_port_header_seen"], false);
    assert_eq!(initial_payload["forwarded_host"], "client.example");
    assert_eq!(initial_payload["requested_protocol"], "chat");

    websocket
        .send(TungsteniteMessage::Text("hello over ws".into()))
        .await
        .unwrap();
    let echoed_message = websocket.next().await.unwrap().unwrap();
    assert_eq!(echoed_message.to_text().unwrap(), "hello over ws");

    websocket
        .send(TungsteniteMessage::Close(None))
        .await
        .unwrap();
}

#[tokio::test]
async fn proxy_preserves_upstream_websocket_handshake_rejection_status() {
    let upstream_addr = start_rejecting_websocket_upstream_server().await;
    let sandbox_id = SandboxId::new();
    let proxy_addr = start_proxy_server(&sandbox_id).await;

    let mut request = format!("ws://{proxy_addr}/proxy/ws/reject")
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("x-api-key", HeaderValue::from_static(TEST_API_KEY));
    request.headers_mut().insert(
        SANDBOX_ID_HEADER,
        HeaderValue::from_str(&sandbox_id.to_string()).unwrap(),
    );
    request.headers_mut().insert(
        TARGET_PORT_HEADER,
        HeaderValue::from_str(&upstream_addr.port().to_string()).unwrap(),
    );

    let err = connect_async(request).await.unwrap_err();
    let response = match err {
        tokio_tungstenite::tungstenite::Error::Http(response) => response,
        other => panic!("expected http rejection, got {other:?}"),
    };

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        response.body().as_deref(),
        Some(b"upstream denied websocket".as_slice())
    );
}

//! Per-sandbox MMDS-compatible endpoint, served inside the sandbox netns.
//!
//! Firecracker's MMDS answers the guest at 169.254.169.254 from inside the
//! VMM. QEMU has none, so the sandbox serves the same [`GuestMetadata`]
//! document with the same IMDSv2-style token flow that `/init` and envd use.
//!
//! [`GuestMetadata`]: crate::sandbox::GuestMetadata
use anyhow::{anyhow, Context, Result};
use axum::{
    body::Body,
    extract::{Request, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use nix::libc;
use serde_json::Value;
use std::{
    convert::Infallible,
    net::{Ipv4Addr, SocketAddr, TcpListener},
    os::fd::AsRawFd,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{net::TcpSocket, task::JoinHandle};

const METADATA_IP: Ipv4Addr = Ipv4Addr::new(169, 254, 169, 254);
/// Longest session token lifetime, as in Firecracker's MMDS.
const MAX_TOKEN_TTL_SECS: u64 = 21600;
/// Bound on live tokens, so a guest cannot grow host memory without limit.
const MAX_TOKENS: usize = 1024;
/// Bound on connections the guest can hold open at once.
const MAX_CONNECTIONS: usize = 64;
/// Bound on how long a connection may take to send its request headers.
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(5);
/// Backoff bounds after consecutive accept failures.
const ACCEPT_BACKOFF_INITIAL: Duration = Duration::from_millis(10);
const ACCEPT_BACKOFF_MAX: Duration = Duration::from_secs(1);
const NEIGHBOR_REFRESH_ATTEMPTS: usize = 3;
const NEIGHBOR_REFRESH_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Clone)]
struct Metadata {
    value: Arc<Value>,
    tokens: Arc<std::sync::Mutex<std::collections::HashMap<String, Instant>>>,
}

pub(super) struct MetadataServer {
    task: JoinHandle<()>,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
}
impl Drop for MetadataServer {
    fn drop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
    }
}

impl MetadataServer {
    /// Stop serving, aborting the server if it does not stop within a second.
    pub(super) async fn shutdown(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        if tokio::time::timeout(Duration::from_secs(1), &mut self.task)
            .await
            .is_err()
        {
            self.task.abort();
            let _ = (&mut self.task).await;
        }
    }
    /// Serve `value` on 169.254.169.254:80 inside the namespace `netns`.
    pub(super) async fn start(netns: &Path, value: Value) -> Result<Self> {
        let netns = netns.to_owned();
        let listener = tokio::task::spawn_blocking(move || {
            let ns = std::fs::File::open(netns)?;
            // Namespace changes are confined to this short-lived thread. Only the
            // socket is returned to Tokio; the server's worker threads never setns.
            crate::privileges::run_with_scoped_capabilities(
                &[
                    crate::privileges::CAP_SYS_ADMIN,
                    crate::privileges::CAP_NET_ADMIN,
                ],
                move || {
                    // SAFETY: `ns` is an open network namespace descriptor; only
                    // this short-lived thread joins it.
                    if unsafe { libc::setns(ns.as_raw_fd(), libc::CLONE_NEWNET) } != 0 {
                        return Err(std::io::Error::last_os_error().into());
                    }
                    let status = std::process::Command::new("ip")
                        .args(["address", "replace", "169.254.169.254/32", "dev", "lo"])
                        .status()?;
                    anyhow::ensure!(
                        status.success(),
                        "configure QEMU metadata address: {status}"
                    );
                    // This sysctl is local to the sandbox network namespace. Avoid
                    // adding CAP_NET_BIND_SERVICE to AgentENV's capability contract.
                    // Restore the namespace default once the socket is bound, even if
                    // binding fails, so the guest keeps unprivileged port rules.
                    let sysctl = "/proc/sys/net/ipv4/ip_unprivileged_port_start";
                    let previous = std::fs::read_to_string(sysctl)?;
                    if let Err(error) = std::fs::write(sysctl, "0") {
                        let _ = std::fs::write(sysctl, previous);
                        return Err(error.into());
                    }
                    let bound = (|| {
                        let listener = TcpListener::bind((METADATA_IP, 80))?;
                        listener.set_nonblocking(true)?;
                        Ok::<_, std::io::Error>(listener)
                    })();
                    if let Err(error) = std::fs::write(sysctl, previous) {
                        return match bound {
                            Ok(_) => Err(error.into()),
                            Err(bind) => Err(bind.into()),
                        };
                    }
                    let listener = match bound {
                        Ok(listener) => listener,
                        Err(error) => {
                            let _ = std::process::Command::new("ip")
                                .args(["address", "del", "169.254.169.254/32", "dev", "lo"])
                                .status();
                            return Err(error.into());
                        }
                    };
                    Ok(listener)
                },
            )
        })
        .await
        .context("join QEMU metadata setup")??;
        let listener = tokio::net::TcpListener::from_std(listener).context("metadata listener")?;
        let state = Metadata {
            value: Arc::new(value),
            tokens: Default::default(),
        };
        let (shutdown, signal) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            serve(
                listener,
                state,
                signal,
                MAX_CONNECTIONS,
                HEADER_READ_TIMEOUT,
            )
            .await;
        });
        Ok(Self {
            task,
            shutdown: Some(shutdown),
        })
    }
}

/// Serve requests until `signal` fires or every sender is dropped. At most
/// `max_connections` connections are live at once; extra connections are
/// closed immediately. Shutdown aborts connections that have not finished.
async fn serve(
    listener: tokio::net::TcpListener,
    state: Metadata,
    mut signal: tokio::sync::oneshot::Receiver<()>,
    max_connections: usize,
    header_read_timeout: Duration,
) {
    let connections = Arc::new(tokio::sync::Semaphore::new(max_connections));
    let mut tasks = tokio::task::JoinSet::new();
    let mut accept_backoff: Option<Duration> = None;
    loop {
        let accepted = tokio::select! {
            _ = &mut signal => break,
            Some(joined) = tasks.join_next(), if !tasks.is_empty() => {
                if let Err(error) = joined {
                    if !error.is_cancelled() {
                        tracing::debug!(%error, "QEMU metadata connection failed");
                    }
                }
                continue;
            }
            accepted = listener.accept() => accepted,
        };
        let (stream, _) = match accepted {
            Ok(accepted) => {
                accept_backoff = None;
                accepted
            }
            Err(error) => {
                tracing::debug!(%error, "QEMU metadata accept failed");
                let delay = accept_backoff
                    .map(|delay| (delay * 2).min(ACCEPT_BACKOFF_MAX))
                    .unwrap_or(ACCEPT_BACKOFF_INITIAL);
                accept_backoff = Some(delay);
                tokio::select! {
                    _ = &mut signal => break,
                    _ = tokio::time::sleep(delay) => {}
                }
                continue;
            }
        };
        let Ok(permit) = Arc::clone(&connections).try_acquire_owned() else {
            drop(stream);
            continue;
        };
        let state = state.clone();
        tasks.spawn(async move {
            let _permit = permit;
            if let Err(error) = serve_connection(stream, state, header_read_timeout).await {
                tracing::debug!(%error, "QEMU metadata connection failed");
            }
        });
    }
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
}

async fn serve_connection(
    stream: tokio::net::TcpStream,
    state: Metadata,
    header_read_timeout: Duration,
) -> Result<()> {
    let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
        let state = state.clone();
        async move {
            let response = handler(State(state), request.map(Body::new)).await;
            Ok::<_, Infallible>(response)
        }
    });
    hyper::server::conn::http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(header_read_timeout)
        .keep_alive(false)
        .serve_connection(TokioIo::new(stream), service)
        .await
        .context("serve QEMU metadata request")
}

pub(super) async fn refresh_guest_neighbor(
    netns: &Path,
    guest: Ipv4Addr,
    envd_port: u16,
) -> Result<()> {
    let ns = std::fs::File::open(netns)?;
    let sockets = tokio::task::spawn_blocking(move || {
        crate::privileges::run_with_scoped_capabilities(
            &[
                crate::privileges::CAP_SYS_ADMIN,
                crate::privileges::CAP_NET_ADMIN,
            ],
            move || {
                if unsafe { libc::setns(ns.as_raw_fd(), libc::CLONE_NEWNET) } != 0 {
                    return Err(std::io::Error::last_os_error().into());
                }
                let status = std::process::Command::new("ip")
                    .args(["neigh", "flush", "to", &guest.to_string(), "dev", "tap0"])
                    .status()
                    .context("flush the guest's neighbor entry")?;
                anyhow::ensure!(
                    status.success(),
                    "flush the guest's neighbor entry: {status}"
                );
                let mut sockets = Vec::with_capacity(NEIGHBOR_REFRESH_ATTEMPTS);
                for _ in 0..NEIGHBOR_REFRESH_ATTEMPTS {
                    let socket = TcpSocket::new_v4()?;
                    socket.bind(SocketAddr::from((METADATA_IP, 0)))?;
                    sockets.push(socket);
                }
                Ok(sockets)
            },
        )
    })
    .await
    .context("join guest neighbor refresh")??;

    let mut last_error = None;
    for (attempt, socket) in sockets.into_iter().enumerate() {
        let address = SocketAddr::from((guest, envd_port));
        match tokio::time::timeout(NEIGHBOR_REFRESH_TIMEOUT, socket.connect(address)).await {
            Ok(Ok(_stream)) => return Ok(()),
            Ok(Err(error)) => {
                tracing::debug!(
                    attempt,
                    %error,
                    "connect to guest envd from the metadata address failed"
                );
                last_error = Some(
                    anyhow::Error::new(error)
                        .context("connect to guest envd from the metadata address"),
                );
            }
            Err(_) => {
                tracing::debug!(
                    attempt,
                    "timed out connecting to guest envd from the metadata address"
                );
                last_error = Some(anyhow!(
                    "timed out refreshing the guest's metadata neighbor"
                ));
            }
        }
    }
    Err(last_error.expect("neighbor refresh makes at least one attempt"))
}

async fn handler(State(state): State<Metadata>, request: Request) -> Response {
    let path = request.uri().path();
    if request.method() == axum::http::Method::PUT && path == "/latest/api/token" {
        // IMDSv2 rejects proxied token requests so a forwarding intermediary
        // cannot fetch tokens on the guest's behalf.
        if request.headers().contains_key("x-forwarded-for") {
            return StatusCode::BAD_REQUEST.into_response();
        }
        let ttl = request
            .headers()
            .get("X-metadata-token-ttl-seconds")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok());
        let Some(ttl @ 1..=MAX_TOKEN_TTL_SECS) = ttl else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        let token = uuid::Uuid::now_v7().to_string();
        let mut tokens = state.tokens.lock().unwrap();
        tokens.retain(|_, expires| *expires > Instant::now());
        if tokens.len() >= MAX_TOKENS {
            return StatusCode::TOO_MANY_REQUESTS.into_response();
        }
        tokens.insert(token.clone(), Instant::now() + Duration::from_secs(ttl));
        return token.into_response();
    }
    let authorized = request
        .headers()
        .get("X-metadata-token")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|token| {
            state
                .tokens
                .lock()
                .unwrap()
                .get(token)
                .is_some_and(|end| *end > Instant::now())
        });
    if !authorized {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if request.method() != axum::http::Method::GET {
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    }
    let mut value = state.value.as_ref();
    for key in path.trim_matches('/').split('/').filter(|s| !s.is_empty()) {
        let Some(next) = value.get(key) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        value = next;
    }
    if request
        .headers()
        .get("accept")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("application/json"))
    {
        return axum::Json(value).into_response();
    }
    match value {
        Value::String(text) => text.clone().into_response(),
        Value::Object(map) => map
            .keys()
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
            .into_response(),
        _ => axum::Json(value).into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{to_bytes, Body},
        http::Request,
    };
    use tokio::io::AsyncReadExt;

    fn state() -> Metadata {
        Metadata {
            value: Arc::new(serde_json::json!({"instanceID":"test-id", "accessTokenHash":"hash"})),
            tokens: Default::default(),
        }
    }
    #[tokio::test]
    async fn metadata_requires_a_valid_token() {
        let state = state();
        assert_eq!(
            handler(State(state.clone()), Request::new(Body::empty()))
                .await
                .status(),
            StatusCode::UNAUTHORIZED
        );
        let response = handler(
            State(state.clone()),
            Request::builder()
                .method("PUT")
                .uri("/latest/api/token")
                .header("X-metadata-token-ttl-seconds", "60")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let token = String::from_utf8(to_bytes(response.into_body(), 1024).await.unwrap().to_vec())
            .unwrap();
        let response = handler(
            State(state.clone()),
            Request::builder()
                .uri("/")
                .header("X-metadata-token", &token)
                .header("Accept", "application/json")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        let value: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 1024).await.unwrap()).unwrap();
        assert_eq!(value["instanceID"], "test-id");
        state
            .tokens
            .lock()
            .unwrap()
            .insert(token.clone(), Instant::now() - Duration::from_secs(1));
        assert_eq!(
            handler(
                State(state),
                Request::builder()
                    .header("X-metadata-token", token)
                    .body(Body::empty())
                    .unwrap()
            )
            .await
            .status(),
            StatusCode::UNAUTHORIZED
        );
    }
    #[tokio::test]
    async fn metadata_paths_select_nested_values() {
        let state = Metadata {
            value: Arc::new(serde_json::json!({
                "instanceID": "test-id",
                "imageConfigs": {"rootfs": {"WorkingDir": "/workspace"}},
            })),
            tokens: Default::default(),
        };
        let token = "token".to_owned();
        state
            .tokens
            .lock()
            .unwrap()
            .insert(token.clone(), Instant::now() + Duration::from_secs(60));
        let get = |uri: &str| {
            handler(
                State(state.clone()),
                Request::builder()
                    .uri(uri)
                    .header("X-metadata-token", &token)
                    .body(Body::empty())
                    .unwrap(),
            )
        };
        let text = |response: Response| async {
            String::from_utf8(to_bytes(response.into_body(), 1024).await.unwrap().to_vec()).unwrap()
        };
        assert_eq!(text(get("/instanceID").await).await, "test-id");
        assert_eq!(text(get("/").await).await, "instanceID\nimageConfigs");
        assert_eq!(
            text(get("/imageConfigs/rootfs/WorkingDir").await).await,
            "/workspace"
        );
        assert_eq!(get("/missing").await.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn metadata_rejects_invalid_ttl() {
        for ttl in ["0", "21601", "invalid"] {
            assert_eq!(
                handler(
                    State(state()),
                    Request::builder()
                        .method("PUT")
                        .uri("/latest/api/token")
                        .header("X-metadata-token-ttl-seconds", ttl)
                        .body(Body::empty())
                        .unwrap()
                )
                .await
                .status(),
                StatusCode::BAD_REQUEST
            );
        }
    }

    #[tokio::test]
    async fn metadata_rejects_forwarded_token_requests() {
        let response = handler(
            State(state()),
            Request::builder()
                .method("PUT")
                .uri("/latest/api/token")
                .header("X-metadata-token-ttl-seconds", "60")
                .header("X-Forwarded-For", "10.0.0.2")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    async fn serve_local(
        max_connections: usize,
        header_read_timeout: Duration,
    ) -> (
        std::net::SocketAddr,
        tokio::sync::oneshot::Sender<()>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let (shutdown, signal) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(serve(
            listener,
            state(),
            signal,
            max_connections,
            header_read_timeout,
        ));
        (address, shutdown, task)
    }

    async fn expect_closed(stream: &mut tokio::net::TcpStream) {
        let mut byte = [0u8; 1];
        let read = tokio::time::timeout(Duration::from_secs(1), stream.read(&mut byte))
            .await
            .expect("connection was not closed");
        assert!(matches!(read, Ok(0)), "expected EOF, got {read:?}");
    }

    #[tokio::test]
    async fn metadata_closes_stalled_connections() {
        let (address, _shutdown, _task) = serve_local(4, Duration::from_millis(50)).await;
        let mut stalled = tokio::net::TcpStream::connect(address).await.unwrap();
        expect_closed(&mut stalled).await;
    }

    #[tokio::test]
    async fn metadata_caps_open_connections() {
        let (address, _shutdown, _task) = serve_local(1, Duration::from_secs(5)).await;
        let _held = tokio::net::TcpStream::connect(address).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut rejected = tokio::net::TcpStream::connect(address).await.unwrap();
        expect_closed(&mut rejected).await;
    }

    #[tokio::test]
    async fn metadata_shutdown_closes_open_connections() {
        let (address, shutdown, task) = serve_local(4, Duration::from_secs(5)).await;
        let mut held = tokio::net::TcpStream::connect(address).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let _ = shutdown.send(());
        expect_closed(&mut held).await;
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("server did not stop")
            .unwrap();
    }
}

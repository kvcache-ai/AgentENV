//! Browser dashboard served by the node on its API listener.
mod api;
mod client;
mod protocol;
// Reuse the existing guest transport without linking the CLI binary.
#[allow(dead_code)]
#[path = "../../aenv/src/grpc/mod.rs"]
mod grpc;
#[allow(dead_code)]
#[path = "../../aenv/src/progress.rs"]
mod progress;
mod service_logs;
pub use service_logs::LogLayer;
mod terminal;
#[cfg(test)]
mod tests;

use crate::client::Client;
use anyhow::Result;
use api::{Reply, Request};
use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    http::{header, HeaderMap, StatusCode},
    response::Response,
    routing::post,
    Json, Router,
};
#[cfg(feature = "embed")]
use axum::{
    response::{IntoResponse, Redirect},
    routing::get,
};
use std::{sync::Arc, time::Duration};

type KeyValidator = Arc<dyn Fn(&str) -> bool + Send + Sync>;
#[derive(Clone)]
struct Dashboard {
    upstream: String,
    validate: KeyValidator,
}

pub fn node(upstream: String, validate: impl Fn(&str) -> bool + Send + Sync + 'static) -> Router {
    routes(Dashboard {
        upstream,
        validate: Arc::new(validate),
    })
}
fn routes(state: Dashboard) -> Router {
    let app = Router::new()
        .route("/dashboard/session", post(session))
        .route("/dashboard/rpc", post(rpc).get(upgrade))
        .with_state(state);
    #[cfg(feature = "embed")]
    let app = app
        .route(
            "/dashboard",
            get(|| async { Redirect::permanent("/dashboard/") }),
        )
        .route("/dashboard/", get(|| async { asset("index.html") }))
        .route("/dashboard/{*file}", get(static_file));
    app
}

#[cfg(feature = "embed")]
async fn static_file(
    axum::extract::Path(file): axum::extract::Path<String>,
) -> Result<Response, StatusCode> {
    asset(&file)
}

// Only serve paths present in the packaged web manifest. No runtime file access.
#[cfg(feature = "embed")]
fn asset(file: &str) -> Result<Response, StatusCode> {
    type Entry = (&'static str, &'static str, usize, usize);
    static INDEX: std::sync::LazyLock<Vec<Entry>> = std::sync::LazyLock::new(|| {
        serde_json::from_str(include_str!("assets/web.json")).expect("invalid dashboard manifest")
    });
    let &(_, kind, offset, len) = INDEX
        .iter()
        .find(|e| e.0 == file)
        .ok_or(StatusCode::NOT_FOUND)?;
    let bytes = &include_bytes!("assets/web.bin")[offset..offset + len];
    Ok((
        [
            (header::CONTENT_TYPE, kind),
            (header::CONTENT_ENCODING, "gzip"),
            (
                header::CACHE_CONTROL,
                if file == "index.html" {
                    "no-store"
                } else {
                    "no-cache"
                },
            ),
            (header::X_FRAME_OPTIONS, "DENY"),
            (header::REFERRER_POLICY, "no-referrer"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        bytes,
    )
        .into_response())
}

fn check_origin(headers: &HeaderMap) -> Result<(), StatusCode> {
    let host = headers
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .ok_or(StatusCode::FORBIDDEN)?;
    let origin = headers
        .get(header::ORIGIN)
        .and_then(|h| h.to_str().ok())
        .ok_or(StatusCode::FORBIDDEN)?;
    if origin == format!("http://{host}") || origin == format!("https://{host}") {
        Ok(())
    } else {
        Err(StatusCode::FORBIDDEN)
    }
}
impl Dashboard {
    fn authenticate(&self, key: &str) -> Result<Client, StatusCode> {
        if key.is_empty() || key.len() > 1024 || !key.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(StatusCode::UNAUTHORIZED);
        }
        if !(self.validate)(key) {
            return Err(StatusCode::UNAUTHORIZED);
        }
        Client::new(&self.upstream, key).map_err(|_| StatusCode::BAD_GATEWAY)
    }
    fn client(&self, headers: &HeaderMap) -> Result<Client, StatusCode> {
        check_origin(headers)?;
        let mut values = headers.get_all("x-api-key").iter();
        let key = values
            .next()
            .and_then(|h| h.to_str().ok())
            .ok_or(StatusCode::UNAUTHORIZED)?;
        if values.next().is_some() {
            return Err(StatusCode::UNAUTHORIZED);
        }
        self.authenticate(key)
    }
}

async fn session(
    State(server): State<Dashboard>,
    headers: HeaderMap,
) -> Result<StatusCode, StatusCode> {
    server.client(&headers)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn rpc(
    State(server): State<Dashboard>,
    headers: HeaderMap,
    Json(req): Json<Request>,
) -> Result<Json<Result<Reply, String>>, StatusCode> {
    let client = server.client(&headers)?;
    if matches!(req, Request::ServiceLogs) {
        return Ok(Json(service_logs::read().await.map_err(|e| e.to_string())));
    }
    let result = tokio::task::spawn_blocking(move || api::execute(&client, req))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(result.map_err(|e| e.to_string())))
}

async fn upgrade(
    State(server): State<Dashboard>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Result<Response, StatusCode> {
    check_origin(&headers)?;
    Ok(ws
        .max_message_size(65536)
        .on_upgrade(move |socket| serve(socket, server)))
}
async fn serve(mut socket: WebSocket, server: Dashboard) {
    let Ok(Some(Ok(Message::Text(raw)))) =
        tokio::time::timeout(Duration::from_secs(15), socket.recv()).await
    else {
        return;
    };
    let Ok((key, Request::Terminal(id))) = serde_json::from_str::<(String, Request)>(&raw) else {
        return;
    };
    let Ok(client) = server.authenticate(&key) else {
        let _ = socket
            .send(Message::Text("Dashboard authentication failed".into()))
            .await;
        return;
    };
    if let Err(error) = terminal::shell(&mut socket, client, id).await {
        let _ = socket.send(Message::Text(error.to_string().into())).await;
    }
}

#[cfg(test)]
mod route_tests {
    #[test]
    fn dashboard_requires_a_matching_browser_origin() {
        let mut headers = super::HeaderMap::new();
        headers.insert("host", "node.test:8000".parse().unwrap());
        assert!(super::check_origin(&headers).is_err());
        for origin in ["http://node.test:8001", "https://other.test:8000", "null"] {
            headers.insert("origin", origin.parse().unwrap());
            assert!(super::check_origin(&headers).is_err());
        }
        headers.insert("origin", "https://node.test:8000".parse().unwrap());
        assert!(super::check_origin(&headers).is_ok());
    }

    #[tokio::test]
    async fn embedded_auth_and_assets() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = super::node(base.clone(), |key| key == "fixture");
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = reqwest::Client::new();
        #[cfg(feature = "embed")]
        check_assets(&client, &base).await;
        for (origin, key, code) in [
            ("https://other.test", "fixture", 403),
            (&base, "wrong", 401),
            (&base, "fixture", 204),
        ] {
            let status = client
                .post(format!("{base}/dashboard/session"))
                .header("Origin", origin)
                .header("X-API-Key", key)
                .send()
                .await
                .unwrap()
                .status();
            assert_eq!(status, code);
        }
        let rpc = client
            .post(format!("{base}/dashboard/rpc"))
            .header("Origin", &base)
            .header("X-API-Key", "wrong")
            .header("Content-Type", "application/json")
            .body(r#""ServiceLogs""#)
            .send()
            .await
            .unwrap();
        assert_eq!(rpc.status(), 401);
        task.abort();
    }

    #[cfg(feature = "embed")]
    async fn check_assets(client: &reqwest::Client, base: &str) {
        let html = client
            .get(format!("{base}/dashboard"))
            .send()
            .await
            .unwrap();
        assert_eq!(html.status(), 200);
        assert_eq!(html.headers()["content-type"], "text/html");
        assert_eq!(html.headers()["x-frame-options"], "DENY");
        let manifest: Vec<(&str, &str, usize, usize)> =
            serde_json::from_str(include_str!("assets/web.json")).unwrap();
        for (path, kind, _, size) in manifest {
            let response = client
                .get(format!("{base}/dashboard/{path}"))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 200, "{path}");
            assert_eq!(response.headers()["content-type"], kind);
            assert_eq!(response.headers()["content-encoding"], "gzip");
            let body = response.bytes().await.unwrap();
            assert_eq!(body.len(), size);
            assert!(body.starts_with(&[0x1f, 0x8b]));
        }
        assert_eq!(
            client
                .get(format!("{base}/dashboard/missing.js"))
                .send()
                .await
                .unwrap()
                .status(),
            404
        );
    }
}

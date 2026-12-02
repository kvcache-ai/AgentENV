use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

use axum::{
    body::{Body, Bytes},
    extract::{FromRequest, MatchedPath, Request, State},
    http::{header, HeaderValue, Method, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    Router,
};

use super::{impls::auth, proxy, ApiImpl};
use crate::prometheus;
use agentenv_http_server::apis;

pub fn new<I, A, E, C>(api_impl: I) -> Router
where
    I: AsRef<A> + AsRef<ApiImpl> + Clone + Send + Sync + 'static,
    A: apis::admin::Admin<E, Claims = C>
        + apis::default::Default<E>
        + apis::images::Images<E, Claims = C>
        + apis::sandboxes::Sandboxes<E, Claims = C>
        + apis::snapshots::Snapshots<E, Claims = C>
        + apis::templates::Templates<E, Claims = C>
        + apis::volumes::Volumes<E, Claims = C>
        + apis::ApiKeyAuthHeader<Claims = C>
        + apis::ApiAuthBasic<Claims = C>
        + Send
        + Sync
        + 'static,
    E: std::fmt::Debug + Send + Sync + 'static,
    C: Send + Sync + 'static,
{
    // Keep the generated control-plane API as the primary router, then merge in
    // the hand-written `/proxy/*` entrypoints needed for the temporary reverse
    // proxy contract.
    agentenv_http_server::server::new::<I, A, E, C>(api_impl.clone())
        .route_layer(middleware::from_fn(optional_connect_body))
        .route_layer(middleware::from_fn(sandbox_logs_cursor))
        .route_layer(middleware::from_fn_with_state(
            <I as AsRef<ApiImpl>>::as_ref(&api_impl).shutdown_flag(),
            fail_health_during_shutdown,
        ))
        .merge(proxy::router(api_impl.clone()))
        .merge(super::impls::image_build::router(api_impl.clone()))
        .merge(super::metrics::router(api_impl.clone()))
        .layer(middleware::from_fn_with_state(
            api_impl.clone(),
            proxy::sandbox_proxy_classifier::<I>,
        ))
        .layer(middleware::from_fn_with_state(
            api_impl,
            auth::require_auth::<I>,
        ))
        .layer(middleware::from_fn(prometheus::http_metrics_middleware))
}

async fn fail_health_during_shutdown(
    State(shutting_down): State<Arc<AtomicBool>>,
    request: Request,
    next: Next,
) -> Response {
    let is_health = matches!(*request.method(), Method::GET | Method::HEAD)
        && request
            .extensions()
            .get::<MatchedPath>()
            .is_some_and(|path| path.as_str() == "/health");
    if is_health && shutting_down.load(Ordering::Acquire) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    next.run(request).await
}

async fn sandbox_logs_cursor(request: Request, next: Next) -> Response {
    if request.method() == Method::GET
        && request
            .extensions()
            .get::<MatchedPath>()
            .is_some_and(|path| path.as_str() == "/v2/sandboxes/{sandbox_id}/logs")
    {
        for (key, value) in
            url::form_urlencoded::parse(request.uri().query().unwrap_or("").as_bytes())
        {
            if key == "cursor" && value.parse::<i64>().map_or(true, |value| value < 0) {
                return (
                    http::StatusCode::BAD_REQUEST,
                    axum::Json(agentenv_http_server::models::Error {
                        code: 400,
                        message: "cursor must be a non-negative int64".into(),
                    }),
                )
                    .into_response();
            }
        }
    }
    next.run(request).await
}

// The generated Json<Option<ConnectSandboxV2>> extractor accepts JSON null,
// but rejects an absent body even though the v2 contract permits it.
async fn optional_connect_body(request: Request, next: Next) -> Response {
    let is_connect = request.method() == Method::POST
        && request
            .extensions()
            .get::<MatchedPath>()
            .is_some_and(|path| path.as_str() == "/v2/sandboxes/{sandbox_id}/connect");
    if !is_connect {
        return next.run(request).await;
    }

    let (mut parts, body) = request.into_parts();
    let bytes = match Bytes::from_request(Request::from_parts(parts.clone(), body), &()).await {
        Ok(bytes) => bytes,
        Err(error) => return error.into_response(),
    };
    let body = if bytes.is_empty() {
        parts.headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        parts
            .headers
            .insert(header::CONTENT_LENGTH, HeaderValue::from_static("4"));
        parts.headers.remove(header::TRANSFER_ENCODING);
        Body::from("null")
    } else {
        Body::from(bytes)
    };
    next.run(Request::from_parts(parts, body)).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use agentenv_http_server::models::ConnectSandboxV2;
    use axum::{
        extract::DefaultBodyLimit,
        routing::{get, post},
        Json,
    };
    use tower::ServiceExt;

    #[tokio::test]
    async fn fail_health_during_shutdown_rejects_health_but_keeps_serving_other_routes() {
        let shutting_down = Arc::new(AtomicBool::new(false));
        let router = Router::new()
            .route("/health", get(|| async { StatusCode::NO_CONTENT }))
            .route("/v2/sandboxes", get(|| async { (StatusCode::OK, "[]") }))
            .route_layer(middleware::from_fn_with_state(
                Arc::clone(&shutting_down),
                fail_health_during_shutdown,
            ))
            .merge(Router::new().route("/proxy/health", get(|| async { StatusCode::OK })));

        for (method, uri, expected) in [
            (Method::GET, "/health", StatusCode::NO_CONTENT),
            (Method::HEAD, "/health", StatusCode::NO_CONTENT),
            (Method::GET, "/v2/sandboxes", StatusCode::OK),
            (Method::GET, "/proxy/health", StatusCode::OK),
        ] {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method.clone())
                        .uri(uri)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                expected,
                "before shutdown: {method} {uri}"
            );
        }

        shutting_down.store(true, Ordering::Release);

        for (method, uri, expected) in [
            (Method::GET, "/health", StatusCode::SERVICE_UNAVAILABLE),
            (Method::HEAD, "/health", StatusCode::SERVICE_UNAVAILABLE),
            (Method::POST, "/health", StatusCode::METHOD_NOT_ALLOWED),
            (Method::GET, "/v2/sandboxes", StatusCode::OK),
            (Method::GET, "/proxy/health", StatusCode::OK),
        ] {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method.clone())
                        .uri(uri)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                expected,
                "during shutdown: {method} {uri}"
            );
        }
    }

    #[tokio::test]
    async fn server_router_fails_health_on_begin_shutdown_while_serving_sandbox_list() {
        let root = tempfile::tempdir().unwrap();
        let orchestrator = crate::orchestrator::Orchestrator::new(
            crate::orchestrator::InMemoryMetadataStore::new(),
            crate::sandbox::FirecrackerSandboxFactory::new(),
            crate::orchestrator::FileBackedSandboxPersister::new_for_test(
                root.path().to_path_buf(),
            ),
        )
        .await
        .unwrap();
        let snapshot_manager = Arc::new(crate::snapshot::mock::mock_snapshot_manager());
        let template_builder = Arc::new(crate::template::TemplateBuilder::new());
        let image_resolver = crate::image::ImageResolver::new(&crate::cfg::AppConfig::default())
            .with_repository(snapshot_manager.repository());
        let volume_manager = Arc::new(
            crate::volume::VolumeManager::open_with_repository(
                root.path().join("volumes/catalog.json"),
                snapshot_manager.repository(),
            )
            .await
            .unwrap(),
        );
        let api_key = "test-shutdown-api-key-0123456789abcdef";
        let api = Arc::new(ApiImpl::new(
            orchestrator,
            snapshot_manager,
            template_builder,
            Arc::new(image_resolver),
            volume_manager,
            None,
            vec!["sandbox.example.com".to_string()],
            crate::api_key::ApiKey::new(api_key).unwrap(),
        ));
        let router = super::new(Arc::clone(&api));

        let health_before = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/health")
                    .header(header::HOST, "127.0.0.1:8000")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(health_before.status(), StatusCode::NO_CONTENT);

        api.begin_shutdown();

        let health_after = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/health")
                    .header(header::HOST, "127.0.0.1:8000")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(health_after.status(), StatusCode::SERVICE_UNAVAILABLE);

        let list_after = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/v2/sandboxes")
                    .header(header::HOST, "127.0.0.1:8000")
                    .header("x-api-key", api_key)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(list_after.status(), StatusCode::OK);
        let body = axum::body::to_bytes(list_after.into_body(), 1024)
            .await
            .unwrap();
        assert_eq!(body.as_ref(), b"[]");

        // Host-based proxy requests to `/health` target a sandbox, not the
        // runtime health endpoint, so shutdown does not answer 503 for them.
        let proxied_health = router
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/health")
                    .header(
                        header::HOST,
                        "8080-00000000-0000-0000-0000-000000000001.sandbox.example.com",
                    )
                    .header("x-api-key", api_key)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(proxied_health.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn optional_connect_body_preserves_json_and_body_limits() {
        let router = Router::new()
            .route(
                "/v2/sandboxes/{sandbox_id}/connect",
                post(|Json(body): Json<Option<ConnectSandboxV2>>| async move {
                    body.and_then(|body| body.timeout)
                        .unwrap_or(300)
                        .to_string()
                }),
            )
            .route_layer(middleware::from_fn(optional_connect_body))
            .layer(DefaultBodyLimit::max(64));

        for (body, content_type, status, expected) in [
            ("", None, StatusCode::OK, "300"),
            ("", Some("application/json"), StatusCode::OK, "300"),
            ("{}", Some("application/json"), StatusCode::OK, "300"),
            ("null", Some("application/json"), StatusCode::OK, "300"),
            (
                r#"{"timeout":60}"#,
                Some("application/json"),
                StatusCode::OK,
                "60",
            ),
            ("{", Some("application/json"), StatusCode::BAD_REQUEST, ""),
            (
                "{}",
                Some("text/plain"),
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "",
            ),
            ("{}", None, StatusCode::UNSUPPORTED_MEDIA_TYPE, ""),
        ] {
            let mut request = Request::builder()
                .method(Method::POST)
                .uri("/v2/sandboxes/test/connect");
            if let Some(content_type) = content_type {
                request = request.header(header::CONTENT_TYPE, content_type);
            }
            let response = router
                .clone()
                .oneshot(request.body(Body::from(body)).unwrap())
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                status,
                "body={body:?}, content_type={content_type:?}"
            );
            if status == StatusCode::OK {
                assert_eq!(
                    axum::body::to_bytes(response.into_body(), 64)
                        .await
                        .unwrap(),
                    expected
                );
            }
        }

        let response = router
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v2/sandboxes/test/connect")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(" ".repeat(65)))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn optional_connect_body_does_not_change_v1() {
        let router = Router::new()
            .route(
                "/sandboxes/{sandbox_id}/connect",
                post(|Json(_): Json<ConnectSandboxV2>| async {}),
            )
            .route_layer(middleware::from_fn(optional_connect_body));
        let response = router
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/sandboxes/test/connect")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
}

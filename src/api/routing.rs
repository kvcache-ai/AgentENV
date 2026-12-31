//! Select the authentication and forwarding path before running any handler.

use axum::{
    body::Body,
    extract::{rejection::RawPathParamsRejection, MatchedPath, RawPathParams, Request, State},
    http::{header, Response, StatusCode},
    middleware::Next,
};

use super::{
    control_plane,
    proxy::{
        has_proxy_routing_headers, proxy_error_response, proxy_request, proxy_suffix,
        ProxyDestination, ProxyRequestError, ProxyRoute,
    },
    ApiImpl,
};
use crate::prometheus::HttpRouteSource;

/// Classification of an incoming request by its intended destination.
enum RequestRoute {
    /// A request to the AgentENV control-plane API.
    ControlPlane,
    /// A request for the node's own `/health` or `/metrics` endpoint.
    LocalProbe,
    /// A request to a service on a specific port inside a sandbox.
    Sandbox(ProxyRoute),
    /// A request with invalid or incomplete sandbox routing information.
    Rejected {
        error: ProxyRequestError,
        source: HttpRouteSource,
    },
}

pub(super) async fn route_request<I>(
    State(api): State<I>,
    params: Result<RawPathParams, RawPathParamsRejection>,
    request: Request,
    next: Next,
) -> Result<Response<Body>, StatusCode>
where
    I: AsRef<ApiImpl> + Clone + Send + Sync + 'static,
{
    let api = api.as_ref();
    match classify_request(&request, api.sandbox_proxy_domains()) {
        RequestRoute::LocalProbe => Ok(next.run(request).await),
        RequestRoute::ControlPlane => {
            control_plane::route_request(api, params.as_ref().ok(), request, next).await
        }
        RequestRoute::Sandbox(route) => {
            let response = proxy_request(api, request, &route).await;
            Ok(with_route_source(response, route.source))
        }
        RequestRoute::Rejected { error, source } => {
            Ok(with_route_source(proxy_error_response(&error), source))
        }
    }
}

/// Select the destination once, before authentication. The same destination
/// is passed to the upstream lookup even if routing headers conflict with Host.
fn classify_request(request: &Request, domains: &[String]) -> RequestRoute {
    let path = request.uri().path();
    let headers = request.headers();

    let host = ProxyDestination::from_host(request_host(request), domains);
    let (destination, source) = if let Some(destination) = host.transpose() {
        (destination, HttpRouteSource::ProxyHost)
    } else {
        let source = if proxy_suffix(path).is_some() {
            HttpRouteSource::ProxyPrefix
        } else if matches!(path, "/health" | "/metrics") {
            // A partial route must not accidentally reach the node's own endpoints.
            if !has_proxy_routing_headers(headers) {
                return RequestRoute::LocalProbe;
            }
            HttpRouteSource::ProxyHeader
        } else if request.extensions().get::<MatchedPath>().is_none()
            && has_proxy_routing_headers(headers)
        {
            HttpRouteSource::ProxyHeader
        } else {
            return RequestRoute::ControlPlane;
        };

        (ProxyDestination::from_headers(headers), source)
    };

    match destination {
        Ok(destination) => RequestRoute::Sandbox(ProxyRoute {
            destination,
            source,
        }),
        Err(error) => RequestRoute::Rejected { error, source },
    }
}

fn request_host(request: &Request) -> Option<&str> {
    request
        .headers()
        .get(header::HOST)
        .and_then(|host| host.to_str().ok())
        .or_else(|| {
            request
                .uri()
                .authority()
                .map(|authority| authority.as_str())
        })
}

/// Tag the response for `http_metrics_middleware`, which otherwise records
/// `route_source` as `control_plane`. Response extensions stay in-process,
/// so the client receives no extra HTTP header.
fn with_route_source(mut response: Response<Body>, source: HttpRouteSource) -> Response<Body> {
    response.extensions_mut().insert(source);
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        api::{
            impls::auth::API_KEY_HEADER,
            server,
            test_support::{build_api, get_status, TEST_API_KEY},
        },
        types::SandboxId,
    };
    use tower::ServiceExt;

    #[tokio::test]
    async fn control_plane_auth_is_separate_from_sandbox_auth() {
        let app = server::new(build_api().await);

        for headers in [
            vec![],
            vec![(header::AUTHORIZATION.as_str(), "Bearer test-key")],
            vec![(API_KEY_HEADER, "wrong-key")],
            vec![
                (API_KEY_HEADER, TEST_API_KEY),
                (API_KEY_HEADER, TEST_API_KEY),
            ],
        ] {
            assert_eq!(
                get_status(&app, "/nonexistent/path", &headers).await,
                StatusCode::UNAUTHORIZED
            );
        }

        assert_eq!(
            get_status(&app, "/nonexistent/path", &[(API_KEY_HEADER, TEST_API_KEY)]).await,
            StatusCode::NOT_FOUND
        );
        assert_ne!(
            get_status(&app, "/health", &[]).await,
            StatusCode::UNAUTHORIZED
        );
        assert_ne!(
            get_status(&app, "/metrics", &[]).await,
            StatusCode::UNAUTHORIZED
        );

        let sandbox_id = SandboxId::new().to_string();
        let route = [
            ("x-agentenv-sandbox-id", sandbox_id.as_str()),
            ("x-agentenv-target-port", "8080"),
        ];
        assert_eq!(
            get_status(&app, "/sandboxes", &route).await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            get_status(&app, "/proxy/health", &route).await,
            StatusCode::NOT_FOUND
        );
    }

    #[tokio::test]
    async fn incomplete_proxy_routes_fail_before_authentication() {
        let app = server::new(build_api().await);
        let id = SandboxId::new().to_string();
        for partial in [
            ("x-agentenv-sandbox-id", id.as_str()),
            ("x-agentenv-target-port", "8080"),
            ("e2b-sandbox-id", id.as_str()),
            ("e2b-sandbox-port", "8080"),
        ] {
            for path in ["/files", "/proxy/files", "/health", "/metrics"] {
                for api_key in [None, Some("wrong-key"), Some(TEST_API_KEY)] {
                    let mut headers = vec![partial];
                    if let Some(key) = api_key {
                        headers.push((API_KEY_HEADER, key));
                    }
                    assert_eq!(
                        get_status(&app, path, &headers).await,
                        StatusCode::BAD_REQUEST,
                        "{path} with {}",
                        partial.0
                    );
                }
            }
            assert_eq!(
                get_status(&app, "/sandboxes", &[partial]).await,
                StatusCode::UNAUTHORIZED
            );
        }
    }

    #[tokio::test]
    async fn snapshot_placement_requires_control_plane_authentication() {
        let app = server::new(build_api().await);
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/internal/snapshots/placement?snapshotID=snapshot-test")
                    .header("x-agentenv-sandbox-id", SandboxId::new().to_string())
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }
}

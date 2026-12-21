//! Attach the dashboard to the node listener without changing the API router.
use crate::api_key::ApiKey;
use axum::{
    extract::Request,
    http::header,
    middleware::{self, Next},
    Router,
};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use tower::ServiceExt;

pub fn mount(api: Router, mut local: SocketAddr, key: ApiKey, domains: Vec<String>) -> Router {
    if local.ip().is_unspecified() {
        local.set_ip(if local.is_ipv4() {
            Ipv4Addr::LOCALHOST.into()
        } else {
            Ipv6Addr::LOCALHOST.into()
        });
    }
    let dashboard = aenv_dashboard_server::node(format!("http://{local}"), move |candidate| {
        key.matches(candidate.as_bytes())
    });
    // A guest can serve its own /dashboard/. Send sandbox hosts and explicitly
    // routed requests through the node's original proxy and authentication stack.
    let proxy = api.clone();
    let domains = std::sync::Arc::new(domains);
    let dashboard =
        dashboard.route_layer(middleware::from_fn(move |mut req: Request, next: Next| {
            let api = proxy.clone();
            let domains = domains.clone();
            async move {
                if routes_to_guest(&req, &domains) {
                    req.extensions_mut().remove::<axum::extract::MatchedPath>();
                    return api.oneshot(req).await;
                }
                Ok(next.run(req).await)
            }
        }));
    api.merge(dashboard)
}

fn routes_to_guest(req: &Request, domains: &[String]) -> bool {
    let headers = req.headers();
    if headers.contains_key("x-agentenv-sandbox-id") || headers.contains_key("e2b-sandbox-id") {
        return true;
    }
    let host = headers
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .or_else(|| req.uri().authority().map(|a| a.as_str()))
        .unwrap_or_default();
    let host = host
        .trim()
        .split(':')
        .next()
        .unwrap_or_default()
        .trim_end_matches('.')
        .to_ascii_lowercase();
    host.split_once('.').is_some_and(|(label, suffix)| {
        label.contains('-') && domains.iter().any(|domain| domain == suffix)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{body::Body, http::StatusCode};

    #[tokio::test]
    async fn dashboard_preserves_node_and_guest_routes() {
        let api = Router::new().fallback(|| async { StatusCode::IM_A_TEAPOT });
        let app = mount(
            api,
            "0.0.0.0:8000".parse().unwrap(),
            ApiKey::new("a".repeat(32)).unwrap(),
            vec!["sandbox.example".into()],
        );
        for (host, path, routed, expected) in [
            ("node.example", "/dashboard/", false, StatusCode::OK),
            (
                "node.example",
                "/v2/sandboxes",
                false,
                StatusCode::IM_A_TEAPOT,
            ),
            ("node.example", "/dashboard/", true, StatusCode::IM_A_TEAPOT),
            (
                "8080-sb1.SANDBOX.EXAMPLE.:8000",
                "/dashboard/",
                false,
                StatusCode::IM_A_TEAPOT,
            ),
        ] {
            let mut req = Request::builder().uri(path).header("host", host);
            if routed {
                req = req.header("e2b-sandbox-id", "sb1");
            }
            let response = app
                .clone()
                .oneshot(req.body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), expected);
        }
    }
}

//! Attach the dashboard to the node listener without changing the API router.
use crate::api::ApiImpl;
use axum::{
    extract::Request,
    http::header,
    middleware::{self, Next},
    Router,
};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use tower::ServiceExt;

// Only the operator can select the API that receives dashboard credentials.
// HTTP requests and terminal frames must use the same cluster endpoint.
fn dashboard_upstream(mut local: SocketAddr, gateway: Option<&str>) -> anyhow::Result<String> {
    if let Some(raw) = gateway {
        let url = url::Url::parse(raw)?;
        anyhow::ensure!(
            matches!(url.scheme(), "http" | "https")
                && url.host().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.path() == "/"
                && url.query().is_none()
                && url.fragment().is_none(),
            "AENV_DASHBOARD_GATEWAY_URL must be an HTTP(S) origin"
        );
        return Ok(url.origin().ascii_serialization());
    }
    if local.ip().is_unspecified() {
        local.set_ip(if local.is_ipv4() {
            Ipv4Addr::LOCALHOST.into()
        } else {
            Ipv6Addr::LOCALHOST.into()
        });
    }
    Ok(format!("http://{local}"))
}

pub fn mount(
    api: Router,
    local: SocketAddr,
    gateway: Option<&str>,
    node: Arc<ApiImpl>,
    domains: Vec<String>,
) -> anyhow::Result<Router> {
    let dashboard =
        aenv_dashboard_server::node(dashboard_upstream(local, gateway)?, move |headers| {
            let node = node.clone();
            async move {
                let claims = node
                    .authenticate(&headers)
                    .await
                    .map_err(|err| err.status())?;
                Ok(aenv_dashboard_server::Session {
                    team_id: claims.team.id.to_string(),
                    slug: claims.team.slug.to_string(),
                    admin: claims.admin,
                })
            }
        });
    Ok(merge_routes(api, dashboard, domains))
}

fn merge_routes(api: Router, dashboard: Router, domains: Vec<String>) -> Router {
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

    #[test]
    fn dashboard_uses_a_trusted_gateway_or_the_local_listener() {
        let addr = "0.0.0.0:8000".parse().unwrap();
        assert_eq!(
            dashboard_upstream(addr, None).unwrap(),
            "http://127.0.0.1:8000"
        );
        assert_eq!(
            dashboard_upstream(addr, Some("http://gateway:8080/")).unwrap(),
            "http://gateway:8080"
        );
        for bad in [
            "",
            "ftp://gateway",
            "https://user@gateway",
            "http://gateway/dashboard/",
            "https://gateway?foo",
        ] {
            assert!(dashboard_upstream(addr, Some(bad)).is_err());
        }
    }

    #[tokio::test]
    async fn dashboard_preserves_node_and_guest_routes() {
        let api = Router::new().fallback(|| async { StatusCode::IM_A_TEAPOT });
        let app = merge_routes(
            api,
            aenv_dashboard_server::node("http://127.0.0.1:8000".into(), |_| async {
                Err(StatusCode::UNAUTHORIZED)
            }),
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

    #[tokio::test]
    async fn dashboard_uses_the_selected_team_for_resources_and_admin_operations(
    ) -> anyhow::Result<()> {
        use crate::api::{team_key, test_api, TEST_API_KEY};
        use crate::volume::VolumeLimits;
        use serde_json::{json, Value};

        let (_root, api, record) = test_api(VolumeLimits::default()).await?;
        let key = team_key(&api, "lab").await?;
        let api = Arc::new(api);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let app = mount(
            crate::api::server::new(api.clone()),
            addr,
            None,
            api,
            vec![],
        )?;
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let origin = format!("http://{addr}");
        let client = reqwest::Client::new();
        let post = |path: &str, credential: &str| {
            client
                .post(format!("{origin}/dashboard/{path}"))
                .header("origin", &origin)
                .header("x-api-key", credential)
        };
        let session: Value = post("session", &key)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(session["admin"], false);
        assert_eq!(session["slug"], "lab");
        let id = session["teamID"].as_str().unwrap();
        let list = json!({"List":"Templates"});
        let own: Value = post("rpc", TEST_API_KEY)
            .json(&list)
            .send()
            .await?
            .json()
            .await?;
        let rows = own["Ok"]["rows"].as_array().unwrap();
        assert!(rows
            .iter()
            .any(|row| row["templateID"] == record.id.to_string()));
        let switched = |body: Value| {
            post("rpc", TEST_API_KEY)
                .header("x-team-id", id)
                .json(&body)
        };
        let other: Value = switched(list).send().await?.json().await?;
        assert_eq!(other["Ok"]["rows"], json!([]));
        let manage = json!({"Admin":{"Team":id}});
        let denied = post("rpc", &key).json(&manage).send().await?;
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
        let quota: Value = switched(json!({"Admin":{"Limits":{"id":id,"cpu":3}}}))
            .send()
            .await?
            .json()
            .await?;
        assert!(quota.get("Ok").is_some(), "{quota}");
        let settings: Value = switched(manage).send().await?.json().await?;
        assert_eq!(
            settings["Ok"]["rows"][0]["limits"]["maxVcpu"], 3,
            "{settings}"
        );
        assert!(settings["Ok"]["rows"][0]["keys"][0]["key"].is_null());
        server.abort();
        Ok(())
    }
}

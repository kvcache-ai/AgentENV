use std::net::Ipv4Addr;

use axum::{
    body::Body,
    extract::Request,
    http::{header, HeaderMap, Method, StatusCode},
};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tower::ServiceExt;

use crate::{
    api::{
        impls::auth::API_KEY_HEADER,
        server,
        test_support::{build_api, control_plane_request, get_status, TEST_API_KEY},
    },
    orchestrator::{ProxyTarget, SandboxState},
    types::SandboxId,
};

#[tokio::test]
async fn sandbox_liveness_headers_keep_e2b_states_compatible() {
    const EXTENDED_STATES: &str = "x-agentenv-extended-states";
    let api = build_api().await;
    let app = server::new(api.clone());
    let id = SandboxId::new();
    let live = SandboxId::new();
    api.orchestrator()
        .set_metadata_state_for_test(live, SandboxState::Running)
        .await
        .unwrap();
    let path = format!("/sandboxes/{id}");
    async fn get(app: &axum::Router, path: &str, extended: bool) -> (StatusCode, HeaderMap, Value) {
        let mut request = Request::get(path)
            .header(header::HOST, "localhost")
            .header(API_KEY_HEADER, TEST_API_KEY);
        if extended {
            request = request.header(EXTENDED_STATES, "true");
        }
        let response = app
            .clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let (parts, body) = response.into_parts();
        assert_eq!(parts.headers[header::CACHE_CONTROL], "no-store");
        let bytes = body.collect().await.unwrap().to_bytes();
        (
            parts.status,
            parts.headers,
            serde_json::from_slice(&bytes).unwrap(),
        )
    }
    for state in [
        SandboxState::Unhealthy,
        SandboxState::Failing,
        SandboxState::Failed,
    ] {
        api.orchestrator()
            .set_metadata_state_for_test(id, state)
            .await
            .unwrap();
        let isolated = state == SandboxState::Unhealthy;
        let (code, headers, body) = get(&app, &path, false).await;
        assert_eq!(headers["x-agentenv-sandbox-state"], state.to_string());
        if isolated {
            assert_eq!(code, StatusCode::OK);
            assert_eq!(body["sandboxID"], id.to_string());
            assert_eq!(body["state"], "paused");
            assert!(body["envdAccessToken"].is_null());
            assert!(body["domain"].is_null());
        } else {
            assert_eq!(code, StatusCode::NOT_FOUND);
            assert_eq!(body["code"], 404);
        }
        let (code, headers, detail) = get(&app, &path, true).await;
        assert_eq!(code, StatusCode::OK);
        assert_eq!(headers["x-agentenv-sandbox-state"], state.to_string());
        assert_eq!(detail["state"], state.to_string());
        assert!(detail["envdAccessToken"].is_null());
        for (url, extended) in [
            ("/sandboxes", false),
            ("/v2/sandboxes?state=running", false),
            ("/v2/sandboxes?state=running", true),
        ] {
            let (status, _, items) = get(&app, url, extended).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(items.as_array().unwrap().len(), 1);
            assert_eq!(items[0]["sandboxID"], live.to_string());
        }
        let (_, headers, list) = get(&app, "/v2/sandboxes", true).await;
        assert_eq!(headers["x-total-running"], "1");
        assert_eq!(list.as_array().unwrap().len(), 2);
        assert!(list
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["state"] == state.to_string()));
        let (_, headers, list) = get(&app, "/v2/sandboxes", false).await;
        assert_eq!(headers["x-total-running"], "1");
        let items = list.as_array().unwrap();
        assert_eq!(items.len(), 1 + usize::from(isolated));
        let fault = items
            .iter()
            .find(|item| item["sandboxID"] == id.to_string());
        assert_eq!(
            fault.and_then(|item| item["state"].as_str()),
            isolated.then_some("paused")
        );

        let (_, _, paused) = get(&app, "/v2/sandboxes?state=paused", false).await;
        assert_eq!(paused.as_array().unwrap().len(), usize::from(isolated));
        if isolated {
            assert_eq!(paused[0]["sandboxID"], id.to_string());
            assert_eq!(paused[0]["state"], "paused");
        }
        let (_, _, paused) = get(&app, "/v2/sandboxes?state=paused", true).await;
        assert!(paused.as_array().unwrap().is_empty());
        let (_, headers, list) = get(&app, "/v2/sandboxes?limit=1", true).await;
        assert_eq!(list.as_array().unwrap().len(), 1);
        assert!(headers.contains_key("x-next-token"));
        assert_eq!(headers["x-total-running"], "1");
        let (_, headers, list) = get(&app, "/v2/sandboxes?limit=1", false).await;
        assert_eq!(headers.contains_key("x-next-token"), isolated);
        assert_eq!(list.as_array().unwrap().len(), 1);
    }
    for (path, extended) in [
        ("/v2/sandboxes?state=failed", "true"),
        ("/v2/sandboxes?state=unhealthy", "false"),
        ("/v2/sandboxes", "invalid"),
        (path.as_str(), "invalid"),
    ] {
        let request = Request::get(path)
            .header(header::HOST, "localhost")
            .header(API_KEY_HEADER, TEST_API_KEY)
            .header(EXTENDED_STATES, extended)
            .body(Body::empty())
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    let (code, headers, _) = get(&app, &format!("/sandboxes/{}", SandboxId::new()), true).await;
    assert_eq!(code, StatusCode::NOT_FOUND);
    assert!(!headers.contains_key("x-agentenv-sandbox-state"));
}

#[tokio::test]
async fn sandbox_logs_http_contract_validates_auth_and_query() {
    let api = build_api().await;
    let app = server::new(api.clone());
    let id = SandboxId::new();
    let path = format!("/v2/sandboxes/{id}/logs");
    let auth = [(API_KEY_HEADER, TEST_API_KEY)];
    assert_eq!(get_status(&app, &path, &[]).await, StatusCode::UNAUTHORIZED);
    for suffix in [
        "?limit=-1",
        "?limit=1001",
        "?cursor=-1",
        "?cursor=9223372036854775808",
        "?direction=sideways",
        "?level=fatal",
        &format!("?search={}", "x".repeat(257)),
    ] {
        assert_eq!(
            get_status(&app, &format!("{path}{suffix}"), &auth).await,
            StatusCode::BAD_REQUEST,
            "{suffix}"
        );
    }
    for suffix in [
        "",
        "?limit=0",
        "?limit=1000",
        "?cursor=9223372036854775807",
        "?direction=forward&level=warn&search=Hello",
    ] {
        assert_eq!(
            get_status(&app, &format!("{path}{suffix}"), &auth).await,
            StatusCode::NOT_FOUND,
            "{suffix}"
        );
    }
    api.orchestrator()
        .set_proxy_target_for_test(
            id,
            ProxyTarget::new(Ipv4Addr::LOCALHOST),
            crate::orchestrator::SandboxState::Paused,
        )
        .await;
    for suffix in ["", "?limit=0"] {
        assert_eq!(
            get_status(&app, &format!("{path}{suffix}"), &auth).await,
            StatusCode::INTERNAL_SERVER_ERROR,
            "paused sandboxes cannot serve guest logs"
        );
    }
}

#[tokio::test]
async fn sandbox_metrics_http_contract_auth_csv_and_time_validation() {
    let app = server::new(build_api().await);
    let a = SandboxId::new();
    let b = SandboxId::new();
    let auth = [(API_KEY_HEADER, TEST_API_KEY)];
    for (uri, expected) in [
        (
            format!("/sandboxes/metrics?sandbox_ids={a},{b}"),
            StatusCode::OK,
        ),
        ("/sandboxes/metrics".into(), StatusCode::BAD_REQUEST),
        (
            "/sandboxes/metrics?sandbox_ids=".into(),
            StatusCode::BAD_REQUEST,
        ),
        (
            "/sandboxes/metrics?sandbox_ids=not-a-uuid".into(),
            StatusCode::BAD_REQUEST,
        ),
        (
            format!("/sandboxes/metrics?sandbox_ids={a},not-a-uuid"),
            StatusCode::BAD_REQUEST,
        ),
        (
            format!("/sandboxes/metrics?sandbox_ids={a},{a}"),
            StatusCode::BAD_REQUEST,
        ),
        (
            format!("/sandboxes/metrics?sandbox_ids={a}&sandbox_ids={b}"),
            StatusCode::BAD_REQUEST,
        ),
        (format!("/sandboxes/{a}/metrics"), StatusCode::NOT_FOUND),
        (
            format!("/sandboxes/{a}/metrics?start=-1"),
            StatusCode::BAD_REQUEST,
        ),
        (
            format!("/sandboxes/{a}/metrics?start=2&end=1"),
            StatusCode::BAD_REQUEST,
        ),
        (
            format!("/sandboxes/{a}/metrics?end=18446744073709551615"),
            StatusCode::BAD_REQUEST,
        ),
    ] {
        assert_eq!(get_status(&app, &uri, &auth).await, expected, "{uri}");
    }
    assert_eq!(
        get_status(&app, &format!("/sandboxes/{a}/metrics"), &[]).await,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        get_status(&app, &format!("/sandboxes/metrics?sandbox_ids={a}"), &[]).await,
        StatusCode::UNAUTHORIZED
    );
    let response = control_plane_request(
        &app,
        Method::GET,
        format!("/sandboxes/metrics?sandbox_ids={a},{b}"),
        Body::empty(),
    )
    .await;
    let body = axum::body::to_bytes(response.into_body(), 1024)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
        json!({"sandboxes": {}})
    );
}

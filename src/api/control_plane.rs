//! Authorization, response caching and audit logging for node API requests.

use axum::{
    body::Body,
    extract::{MatchedPath, RawPathParams, Request},
    http::{header, HeaderValue, Method, Response, StatusCode},
    middleware::Next,
    response::IntoResponse,
};
use tracing::info;

use super::{
    impls::{auth, sandbox_not_found},
    ApiImpl,
};
use crate::types::SandboxId;

pub(super) async fn route_request(
    api: &ApiImpl,
    params: Option<&RawPathParams>,
    request: Request,
    next: Next,
) -> Result<Response<Body>, StatusCode> {
    if request.method() == Method::POST && request.uri().path() == "/api-keys" {
        return Ok(route_team_key_creation(api, request, next).await);
    }
    let sandbox_id = params
        .and_then(|params| params.iter().find(|(key, _)| *key == "sandbox_id"))
        .and_then(|(_, value)| SandboxId::parse_str(value).ok());
    let admin_route = auth::is_admin_route(request.uri().path());
    let authorization =
        auth::authorize_control_plane(api, request.headers(), admin_route, sandbox_id).await;
    let claims = match (authorization, sandbox_id) {
        // Match the handler's JSON 404 so SDKs can decode the error.
        (Err(StatusCode::NOT_FOUND), Some(id)) => {
            let error = axum::Json(sandbox_not_found(id));
            return Ok(no_store((StatusCode::NOT_FOUND, error).into_response()));
        }
        (result, _) => result?,
    };
    if !admin_route {
        return Ok(no_store(next.run(request).await));
    }

    // Only log the route template and typed IDs. Raw paths, query strings
    // and request/response bodies can contain sensitive data.
    let method = request.method().clone();
    let route = request.extensions().get::<MatchedPath>().cloned();
    let target_team_id = params.and_then(|params| {
        params
            .iter()
            .find(|(name, _)| *name == "team_id")
            .and_then(|(_, value)| value.parse::<i64>().ok())
    });
    let response = next.run(request).await;
    info!(
        %method,
        route = route.as_ref().map(MatchedPath::as_str),
        status = response.status().as_u16(),
        effective_team_id = %claims.team.id,
        actor_key_id = ?claims.key_id,
        target_team_id,
        "admin request"
    );
    Ok(response)
}

fn no_store(mut response: Response<Body>) -> Response<Body> {
    response
        .headers_mut()
        .entry(header::CACHE_CONTROL)
        .or_insert(HeaderValue::from_static("no-store"));
    response
}

async fn route_team_key_creation(
    api: &ApiImpl,
    mut request: Request,
    next: Next,
) -> Response<Body> {
    // Even an admin team's key can issue keys only for its own team here.
    // Remove the override before both middleware and generated route auth.
    request.headers_mut().remove(auth::TEAM_ID_HEADER);
    let status = match auth::authorize_control_plane(api, request.headers(), false, None).await {
        Err(status) => status,
        Ok(claims) if claims.key_id.is_none() => StatusCode::UNAUTHORIZED,
        Ok(_) => {
            let response = next.run(request).await;
            // E2B reports malformed or missing JSON and invalid fields as 400.
            match response.status() {
                StatusCode::BAD_REQUEST
                | StatusCode::UNSUPPORTED_MEDIA_TYPE
                | StatusCode::UNPROCESSABLE_ENTITY => StatusCode::BAD_REQUEST,
                _ => return response,
            }
        }
    };
    let message = match status {
        StatusCode::BAD_REQUEST => "Expected a JSON object with a string field 'name'",
        StatusCode::UNAUTHORIZED => "A team API key is required",
        _ => status.canonical_reason().unwrap_or("Request failed"),
    };
    let error = agentenv_http_server::models::Error::new(status.as_u16().into(), message.into());
    (status, axum::Json(error)).into_response()
}

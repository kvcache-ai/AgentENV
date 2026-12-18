//! Tells the gateway who a credential authenticates as, so the gateway neither
//! repeats the authentication rules nor reads the metadata catalog.

use agentenv_http_server::apis::ApiKeyAuthHeader;
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::get,
    Json, Router,
};
use serde::Serialize;

use super::ApiImpl;

const AUTH_ROUTE: &str = "/internal/auth";

#[derive(Debug, Serialize)]
struct AuthResponse {
    #[serde(rename = "teamID")]
    team_id: String,
    /// Whether the credential may call operator routes.
    admin: bool,
}

pub(crate) fn router<I>(api_impl: I) -> Router
where
    I: AsRef<ApiImpl> + Clone + Send + Sync + 'static,
{
    Router::new()
        .route(AUTH_ROUTE, get(get_auth::<I>))
        .with_state(api_impl)
}

async fn get_auth<I>(
    State(api_impl): State<I>,
    headers: HeaderMap,
) -> Result<Json<AuthResponse>, StatusCode>
where
    I: AsRef<ApiImpl> + Clone + Send + Sync + 'static,
{
    // The control-plane middleware has already answered 401 for an unknown
    // key and 403 for a banned team.
    let claims = api_impl
        .as_ref()
        .extract_claims_from_header(&headers, "X-API-Key")
        .await
        .ok_or(StatusCode::UNAUTHORIZED)?;
    Ok(Json(AuthResponse {
        team_id: claims.team.id.to_string(),
        admin: claims.admin,
    }))
}

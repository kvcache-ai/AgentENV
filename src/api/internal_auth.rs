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
const FANOUT_POLICY_ROUTE: &str = "/internal/auth/fanout-policy";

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
        .route(FANOUT_POLICY_ROUTE, get(get_fanout_policy::<I>))
        .with_state(api_impl)
}

#[derive(Serialize)]
struct FanoutPolicy {
    #[serde(rename = "teamID")]
    team_id: String,
    #[serde(rename = "apiTeamRpsList")]
    rate: Option<u64>,
    #[serde(rename = "validForMs")]
    valid_for_ms: u64,
}

async fn get_fanout_policy<I>(
    State(api_impl): State<I>,
    headers: HeaderMap,
) -> Result<Json<FanoutPolicy>, StatusCode>
where
    I: AsRef<ApiImpl> + Clone + Send + Sync + 'static,
{
    let api = api_impl.as_ref();
    let claims = api
        .extract_claims_from_header(&headers, "X-API-Key")
        .await
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let (rate, lifetime) = api
        .team_limits
        .fanout_policy(claims.team.id)
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    Ok(Json(FanoutPolicy {
        team_id: claims.team.id.to_string(),
        rate,
        valid_for_ms: lifetime.as_millis() as u64,
    }))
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

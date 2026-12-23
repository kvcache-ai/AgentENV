use super::{ApiImpl, Claims};
use crate::{
    api::proxy::ProxyDestination, cfg::ConfigManager, orchestrator::SandboxMetadata,
    types::SandboxId,
};
use agentenv_http_server::apis;
use async_trait::async_trait;
use axum::http::{HeaderMap, HeaderValue, StatusCode};

pub(crate) const API_KEY_HEADER: &str = "x-api-key";
pub(crate) const TRAFFIC_ACCESS_TOKEN_HEADER: &str = "e2b-traffic-access-token";
pub(crate) const ENVD_ACCESS_TOKEN_HEADER: &str = "x-access-token";

fn single_header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a HeaderValue> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?;
    values.next().is_none().then_some(value)
}

impl ApiImpl {
    fn has_valid_api_key(&self, headers: &HeaderMap) -> bool {
        single_header(headers, API_KEY_HEADER)
            .is_some_and(|value| self.api_key.matches(value.as_bytes()))
    }

    pub(crate) fn traffic_access_token(&self, sandbox_id: SandboxId) -> String {
        self.orchestrator.traffic_access_token(sandbox_id)
    }

    fn has_valid_traffic_access_token(&self, headers: &HeaderMap, sandbox_id: SandboxId) -> bool {
        single_header(headers, TRAFFIC_ACCESS_TOKEN_HEADER)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|candidate| {
                self.orchestrator
                    .validate_traffic_access_token(sandbox_id, candidate)
            })
    }
}

pub(in crate::api) async fn authorize_control_plane(
    api: &ApiImpl,
    headers: &HeaderMap,
    sandbox_id: Option<SandboxId>,
) -> Result<(), StatusCode> {
    if !api.has_valid_api_key(headers) {
        return Err(StatusCode::UNAUTHORIZED);
    }

    if let Some(id) = sandbox_id {
        let metadata = api
            .orchestrator()
            .get_sandbox(&id)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        if metadata.is_some_and(|metadata| metadata.template_builder) {
            return Err(StatusCode::NOT_FOUND);
        }
    }
    Ok(())
}

/// Authorize the selected sandbox service and retain only credentials it may receive.
pub(in crate::api) async fn authorize_sandbox(
    api: &ApiImpl,
    headers: &mut HeaderMap,
    destination: ProxyDestination,
) -> Result<(), StatusCode> {
    let ProxyDestination {
        sandbox_id,
        target_port,
    } = destination;
    let metadata = api
        .orchestrator()
        .get_sandbox(&sandbox_id)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .filter(|metadata| !metadata.template_builder)
        .ok_or(StatusCode::NOT_FOUND)?;

    let envd = target_port == effective_envd_port(&metadata);
    if envd && metadata.secure {
        let token = single_header(headers, ENVD_ACCESS_TOKEN_HEADER)
            .and_then(|value| value.to_str().ok())
            .ok_or(StatusCode::UNAUTHORIZED)?;
        if !api
            .orchestrator()
            .validate_envd_access_token(sandbox_id, token)
        {
            return Err(StatusCode::UNAUTHORIZED);
        }
    } else {
        if !envd
            && !metadata.network_policy.allow_public_traffic
            && !api.has_valid_traffic_access_token(headers, sandbox_id)
        {
            return Err(StatusCode::UNAUTHORIZED);
        }
        headers.remove(ENVD_ACCESS_TOKEN_HEADER);
    }
    if api.has_valid_api_key(headers) {
        headers.remove(API_KEY_HEADER);
    }
    headers.remove(TRAFFIC_ACCESS_TOKEN_HEADER);
    Ok(())
}

fn effective_envd_port(metadata: &SandboxMetadata) -> u16 {
    metadata
        .paused_state
        .as_ref()
        .and_then(|state| state.control_plane_port())
        .unwrap_or_else(|| ConfigManager::global_config().tools.control_plane_port)
}

#[async_trait]
impl apis::ApiKeyAuthHeader for ApiImpl {
    type Claims = Claims;

    async fn extract_claims_from_header(
        &self,
        headers: &HeaderMap,
        _key: &str,
    ) -> Option<Self::Claims> {
        self.has_valid_api_key(headers).then_some(Claims)
    }
}

#[async_trait]
impl apis::ApiAuthBasic for ApiImpl {
    type Claims = Claims;

    async fn extract_claims_from_auth_header(
        &self,
        _kind: apis::BasicAuthKind,
        headers: &HeaderMap,
        _key: &str,
    ) -> Option<Self::Claims> {
        // The outer middleware is authoritative. This adapter keeps the
        // E2B-compatible generated router from rejecting its API-key request.
        self.has_valid_api_key(headers).then_some(Claims)
    }
}

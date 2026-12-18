use super::{ApiImpl, Claims};
use crate::{api::proxy, types::SandboxId};
use agentenv_domain::{TeamId, TeamRef};
use agentenv_http_server::apis;
use async_trait::async_trait;
use axum::{
    body::Body,
    extract::{rejection::RawPathParamsRejection, RawPathParams, Request, State},
    http::{header::HeaderMap, HeaderValue, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
};
use uuid::Uuid;

pub(crate) const API_KEY_HEADER: &str = "x-api-key";
/// E2B's `AdminApiKeyAuth` header; it accepts only the deployment's admin key.
pub(crate) const ADMIN_TOKEN_HEADER: &str = "x-admin-token";
/// Lets an admin credential act as another team (E2B's `AdminTeamAuth`).
pub(crate) const TEAM_ID_HEADER: &str = "x-team-id";
/// Prefix of team API keys, as in E2B. Sandbox traffic looks up only such
/// values, so an application's own `X-API-Key` never waits for the catalog.
pub(crate) const TEAM_KEY_PREFIX: &str = "e2b_";
pub(crate) const TRAFFIC_ACCESS_TOKEN_HEADER: &str = "e2b-traffic-access-token";
pub(crate) const ENVD_ACCESS_TOKEN_HEADER: &str = "x-access-token";

fn single_header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a HeaderValue> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?;
    values.next().is_none().then_some(value)
}

/// Operator routes that only admin credentials may call.
fn is_admin_route(path: &str) -> bool {
    path == "/nodes" || path.starts_with("/nodes/") || path.starts_with("/admin/")
}

/// Why a request could not be authenticated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AuthError {
    /// No credential, an unknown key, or an unknown `X-Team-ID`.
    Unauthorized,
    /// A valid team key whose team is banned.
    Banned,
    /// The metadata service could not be reached to check a team key.
    Unavailable,
}

impl AuthError {
    fn status(self) -> StatusCode {
        match self {
            Self::Unauthorized => StatusCode::UNAUTHORIZED,
            Self::Banned => StatusCode::FORBIDDEN,
            Self::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
        }
    }
}

impl ApiImpl {
    /// Resolves the team a request acts as.
    ///
    /// The admin key (in `X-Admin-Token` or `X-API-Key`) acts as the `admin`
    /// team. Any other `X-API-Key` must be a team key, which acts as its own
    /// team. The admin key and keys of admin teams may instead act as the team
    /// named by `X-Team-ID`; the header is ignored for other team keys.
    pub(crate) async fn authenticate(&self, headers: &HeaderMap) -> Result<Claims, AuthError> {
        let api_key = single_header(headers, API_KEY_HEADER);
        let admin = match single_header(headers, ADMIN_TOKEN_HEADER) {
            Some(token) if self.api_key.matches(token.as_bytes()) => true,
            Some(_) => return Err(AuthError::Unauthorized),
            None => api_key.is_some_and(|key| self.api_key.matches(key.as_bytes())),
        };
        if admin {
            return self.admin_claims(headers, TeamRef::admin(), None).await;
        }
        let Some(key) = api_key.and_then(|value| value.to_str().ok()) else {
            return Err(AuthError::Unauthorized);
        };
        let identity = self
            .team_keys
            .resolve(key)
            .await
            .map_err(|error| {
                tracing::warn!(%error, "failed to resolve team API key");
                AuthError::Unavailable
            })?
            .ok_or(AuthError::Unauthorized)?;
        if identity.team_banned {
            return Err(AuthError::Banned);
        }
        if identity.team_admin {
            return self
                .admin_claims(headers, identity.team, Some(identity.key_id))
                .await;
        }
        Ok(Claims {
            team: identity.team,
            admin: false,
            key_id: Some(identity.key_id),
        })
    }

    async fn admin_claims(
        &self,
        headers: &HeaderMap,
        own_team: TeamRef,
        key_id: Option<Uuid>,
    ) -> Result<Claims, AuthError> {
        let mut values = headers.get_all(TEAM_ID_HEADER).iter();
        let team = match (values.next(), values.next()) {
            (None, _) => own_team,
            (Some(value), None) => {
                let id = value
                    .to_str()
                    .ok()
                    .and_then(|value| TeamId::parse(value).ok())
                    .ok_or(AuthError::Unauthorized)?;
                self.meta()
                    .get_team(id)
                    .await
                    .map_err(|error| {
                        tracing::warn!(%error, team_id = %id, "failed to look up X-Team-ID");
                        AuthError::Unavailable
                    })?
                    .ok_or(AuthError::Unauthorized)?
                    .team_ref()
            }
            _ => return Err(AuthError::Unauthorized),
        };
        Ok(Claims {
            team,
            admin: true,
            key_id,
        })
    }

    /// Removes AgentENV credentials from a request bound for a sandbox, so a
    /// guest never receives them. A header holding the admin key or a team key
    /// is removed even when the request does not authenticate, and so is a
    /// team key that cannot be checked. Any other value is the application's.
    async fn strip_credentials(&self, headers: &mut HeaderMap) {
        for name in [API_KEY_HEADER, ADMIN_TOKEN_HEADER] {
            let values: Vec<_> = headers.get_all(name).iter().cloned().collect();
            for value in &values {
                if self.is_credential(value).await {
                    headers.remove(name);
                    break;
                }
            }
        }
    }

    async fn is_credential(&self, value: &HeaderValue) -> bool {
        if self.api_key.matches(value.as_bytes()) {
            return true;
        }
        match value.to_str() {
            Ok(key) if key.starts_with(TEAM_KEY_PREFIX) => {
                !matches!(self.team_keys.resolve(key).await, Ok(None))
            }
            _ => false,
        }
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

pub(crate) async fn require_auth<I>(
    State(api_impl): State<I>,
    params: Result<RawPathParams, RawPathParamsRejection>,
    mut request: Request,
    next: Next,
) -> Response<Body>
where
    I: AsRef<ApiImpl> + Clone + Send + Sync + 'static,
{
    let proxy_request =
        proxy::is_sandbox_proxy_request(&request, api_impl.as_ref().sandbox_proxy_domains());
    if matches!(request.uri().path(), "/health" | "/metrics") && !proxy_request {
        return next.run(request).await;
    }

    let api_impl = api_impl.as_ref();
    if !proxy_request {
        let claims = match api_impl.authenticate(request.headers()).await {
            Ok(claims) => claims,
            Err(error) => return error.status().into_response(),
        };
        if is_admin_route(request.uri().path()) && !claims.admin {
            return StatusCode::FORBIDDEN.into_response();
        }
        if let Some(id) = params
            .as_ref()
            .ok()
            .and_then(|params| params.iter().find(|(key, _)| *key == "sandbox_id"))
            .map(|(_, value)| value)
            .and_then(|id| SandboxId::parse_str(id).ok())
        {
            // Another team's sandbox is indistinguishable from a missing one,
            // so sandbox IDs cannot be enumerated across teams.
            match api_impl.orchestrator().get_sandbox(&id).await {
                Ok(Some(metadata))
                    if metadata.template_builder || metadata.team_id != claims.team.id =>
                {
                    return StatusCode::NOT_FOUND.into_response();
                }
                Ok(_) => {}
                Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
            }
        }
        request.extensions_mut().insert(claims);
        return next.run(request).await;
    }

    let Some((sandbox_id, target_port)) =
        proxy::route_for_auth(&request, api_impl.sandbox_proxy_domains())
    else {
        request.headers_mut().remove(ENVD_ACCESS_TOKEN_HEADER);
        return if proxy::has_proxy_prefix(request.uri().path())
            || api_impl.authenticate(request.headers()).await.is_ok()
        {
            next.run(request).await
        } else {
            StatusCode::UNAUTHORIZED.into_response()
        };
    };
    api_impl.strip_credentials(request.headers_mut()).await;
    let metadata = match api_impl.orchestrator().get_sandbox(&sandbox_id).await {
        Ok(Some(metadata)) => metadata,
        Ok(None) => {
            request.headers_mut().remove(ENVD_ACCESS_TOKEN_HEADER);
            return proxy::sandbox_not_found_response(sandbox_id);
        }
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };

    if metadata.template_builder {
        return proxy::sandbox_not_found_response(sandbox_id);
    }

    let envd_request = target_port == proxy::effective_envd_port(&metadata);
    let envd_authorized = envd_request
        && metadata.secure
        && single_header(request.headers(), ENVD_ACCESS_TOKEN_HEADER)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|candidate| {
                api_impl
                    .orchestrator()
                    .validate_envd_access_token(sandbox_id, candidate)
            });
    let authorized = if envd_request {
        !metadata.secure || envd_authorized
    } else {
        metadata.network_policy.allow_public_traffic
            || api_impl.has_valid_traffic_access_token(request.headers(), sandbox_id)
    };

    if !authorized {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if !envd_authorized {
        request.headers_mut().remove(ENVD_ACCESS_TOKEN_HEADER);
    }

    next.run(request).await
}

#[async_trait]
impl apis::ApiKeyAuthHeader for ApiImpl {
    type Claims = Claims;

    async fn extract_claims_from_header(
        &self,
        headers: &HeaderMap,
        _key: &str,
    ) -> Option<Self::Claims> {
        // The outer middleware is authoritative and has already rejected
        // unauthenticated requests; team keys resolve from its warm cache.
        self.authenticate(headers).await.ok()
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
        self.authenticate(headers).await.ok()
    }
}

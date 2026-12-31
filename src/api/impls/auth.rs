use super::{ApiImpl, Claims};
use crate::{
    api::proxy::ProxyDestination, cfg::ConfigManager, orchestrator::SandboxMetadata,
    types::SandboxId,
};
use agentenv_domain::{TeamId, TeamRef};
use agentenv_http_server::apis;
use async_trait::async_trait;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use uuid::Uuid;

pub(crate) const API_KEY_HEADER: &str = "x-api-key";
/// E2B's `AdminApiKeyAuth` header; it accepts only the deployment's admin key.
pub(crate) const ADMIN_TOKEN_HEADER: &str = "x-admin-token";
/// Lets an admin credential act as another team (E2B's `AdminTeamAuth`).
pub(crate) const TEAM_ID_HEADER: &str = "x-team-id";
/// Sandbox traffic only looks up this prefix to avoid a catalog lookup for
/// an application's own `X-API-Key`.
pub(crate) const TEAM_KEY_PREFIX: &str = "aenv_";
pub(crate) const TRAFFIC_ACCESS_TOKEN_HEADER: &str = "e2b-traffic-access-token";
pub(crate) const ENVD_ACCESS_TOKEN_HEADER: &str = "x-access-token";

fn single_header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a HeaderValue> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?;
    values.next().is_none().then_some(value)
}

/// Operator routes that only admin credentials may call.
pub(in crate::api) fn is_admin_route(path: &str) -> bool {
    path == "/nodes"
        || path.starts_with("/nodes/")
        || path == "/admin"
        || path.starts_with("/admin/")
        || path == "/unstable/admin"
        || path.starts_with("/unstable/admin/")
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
            return self
                .admin_claims(headers, TeamRef::default_team(), None)
                .await;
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

pub(in crate::api) async fn authorize_control_plane(
    api: &ApiImpl,
    headers: &HeaderMap,
    admin_route: bool,
    sandbox_id: Option<SandboxId>,
) -> Result<Claims, StatusCode> {
    let claims = api.authenticate(headers).await.map_err(AuthError::status)?;
    if admin_route && !claims.admin {
        return Err(StatusCode::FORBIDDEN);
    }

    if let Some(id) = sandbox_id {
        // Another team's sandbox is indistinguishable from a missing one,
        // so sandbox IDs cannot be enumerated across teams.
        let team = claims.team.id;
        let hidden = api
            .orchestrator()
            .get_sandbox_with(&id, |m| m.template_builder || m.team_id != team)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        if hidden == Some(true) {
            return Err(StatusCode::NOT_FOUND);
        }
    }
    Ok(claims)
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
    let (envd, secure, allow_public_traffic) = api
        .orchestrator()
        .get_sandbox_with(&sandbox_id, |m| {
            (!m.template_builder).then(|| {
                (
                    target_port == effective_envd_port(m),
                    m.secure,
                    m.network_policy.allow_public_traffic,
                )
            })
        })
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .flatten()
        .ok_or(StatusCode::NOT_FOUND)?;

    if envd && secure {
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
            && !allow_public_traffic
            && !api.has_valid_traffic_access_token(headers, sandbox_id)
        {
            return Err(StatusCode::UNAUTHORIZED);
        }
        headers.remove(ENVD_ACCESS_TOKEN_HEADER);
    }
    api.strip_credentials(headers).await;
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use axum::{
        body::Body,
        extract::Request,
        http::{header, HeaderMap, StatusCode},
    };
    use serde_json::{json, Value};
    use tower::ServiceExt;

    use super::{AuthError, ADMIN_TOKEN_HEADER, API_KEY_HEADER, TEAM_ID_HEADER};
    use crate::api::{
        server,
        test_support::{build_api, get_status, TEST_API_KEY},
    };

    /// Asks `/internal/auth` who `key` authenticates as, as the gateway does.
    async fn gateway_identity(app: &axum::Router, key: &str) -> (StatusCode, Value) {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/internal/auth")
                    .header(API_KEY_HEADER, key)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        (status, serde_json::from_slice(&body).unwrap_or_default())
    }

    async fn post_node_status(app: &axum::Router, key: &str) -> StatusCode {
        app.clone()
            .oneshot(
                Request::post("/nodes/node-a")
                    .header(header::HOST, "localhost")
                    .header(API_KEY_HEADER, key)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"status":"draining"}"#))
                    .unwrap(),
            )
            .await
            .unwrap()
            .status()
    }

    #[tokio::test]
    async fn team_keys_act_as_their_team_and_never_reach_admin_routes() {
        use agentenv_domain::{
            ApiKeyHash, NewApiKey, TeamBan, TeamId, TeamRef, TeamSlug, TeamUpdate, DEFAULT_TEAM_ID,
        };

        let api = build_api().await;
        let meta = api.meta().clone();
        let team = meta
            .create_team(TeamSlug::parse("auth-team").unwrap(), "Auth".into())
            .await
            .unwrap();
        let issue = |raw: String| {
            let meta = meta.clone();
            async move {
                meta.create_api_key(NewApiKey {
                    id: uuid::Uuid::now_v7(),
                    team_id: team.id,
                    name: "test".into(),
                    hash: ApiKeyHash::of(&raw),
                    mask_prefix: raw[5..7].into(),
                    mask_suffix: raw[raw.len() - 4..].into(),
                    value_length: 40,
                })
                .await
                .unwrap();
                raw
            }
        };
        let headers = |pairs: &[(&'static str, &str)]| {
            let mut headers = HeaderMap::new();
            for (name, value) in pairs {
                headers.append(*name, value.parse().unwrap());
            }
            headers
        };
        let raw = issue(format!("aenv_{}", "c".repeat(40))).await;

        let claims = api
            .authenticate(&headers(&[(API_KEY_HEADER, raw.as_str())]))
            .await
            .unwrap();
        assert_eq!(claims.team, team.team_ref());
        assert!(!claims.admin);
        assert!(claims.key_id.is_some());
        // X-Team-ID is ignored for keys of teams that are not admin teams.
        let admin_team = DEFAULT_TEAM_ID.to_string();
        assert_eq!(
            api.authenticate(&headers(&[
                (API_KEY_HEADER, raw.as_str()),
                (TEAM_ID_HEADER, admin_team.as_str())
            ]))
            .await
            .unwrap()
            .team,
            team.team_ref()
        );

        let admin = api
            .authenticate(&headers(&[(API_KEY_HEADER, TEST_API_KEY)]))
            .await
            .unwrap();
        assert_eq!(
            (admin.team, admin.admin, admin.key_id),
            (TeamRef::default_team(), true, None)
        );
        let team_id = team.id.to_string();
        let acting = api
            .authenticate(&headers(&[
                (ADMIN_TOKEN_HEADER, TEST_API_KEY),
                (TEAM_ID_HEADER, team_id.as_str()),
            ]))
            .await
            .unwrap();
        assert_eq!((acting.team, acting.admin), (team.team_ref(), true));
        let unknown_team = TeamId::new(i64::MAX).unwrap().to_string();
        for pairs in [
            vec![(ADMIN_TOKEN_HEADER, raw.as_str())],
            vec![
                (API_KEY_HEADER, TEST_API_KEY),
                (TEAM_ID_HEADER, unknown_team.as_str()),
            ],
            vec![
                (API_KEY_HEADER, TEST_API_KEY),
                (TEAM_ID_HEADER, "not-a-team-id"),
            ],
            vec![(API_KEY_HEADER, TEST_API_KEY), (TEAM_ID_HEADER, "0")],
            vec![(API_KEY_HEADER, "aenv_unknown")],
        ] {
            assert_eq!(
                api.authenticate(&headers(&pairs)).await,
                Err(AuthError::Unauthorized)
            );
        }

        let app = server::new(Arc::clone(&api));
        assert_eq!(post_node_status(&app, &raw).await, StatusCode::FORBIDDEN);
        assert_eq!(
            get_status(&app, "/nonexistent/path", &[(API_KEY_HEADER, raw.as_str())]).await,
            StatusCode::NOT_FOUND
        );
        for path in [
            "/nodes",
            "/nodes/node-a/sandboxes",
            "/unstable/admin/teams",
            "/admin/teams/1/api-keys",
            "/unstable/admin/teams/1",
            "/unstable/admin/teams/1/limits",
        ] {
            assert_eq!(
                get_status(&app, path, &[(API_KEY_HEADER, raw.as_str())]).await,
                StatusCode::FORBIDDEN,
                "{path}"
            );
        }
        assert!(!matches!(
            get_status(&app, "/nodes", &[(ADMIN_TOKEN_HEADER, TEST_API_KEY)]).await,
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
        ));

        // The gateway learns from a node who a key authenticates as.
        assert_eq!(
            gateway_identity(&app, &raw).await,
            (StatusCode::OK, json!({"teamID": team_id, "admin": false}))
        );
        assert_eq!(
            gateway_identity(&app, TEST_API_KEY).await,
            (StatusCode::OK, json!({"teamID": admin_team, "admin": true}))
        );
        assert_eq!(
            gateway_identity(&app, "aenv_unknown").await,
            (StatusCode::UNAUTHORIZED, Value::Null)
        );

        // A banned team's keys are rejected once their cache entries expire;
        // a key first seen after the ban is rejected immediately.
        meta.update_team(
            team.id,
            TeamUpdate {
                ban: Some(TeamBan::Banned { reason: None }),
                ..TeamUpdate::default()
            },
        )
        .await
        .unwrap();
        let late = issue(format!("aenv_{}", "d".repeat(40))).await;
        assert_eq!(
            api.authenticate(&headers(&[(API_KEY_HEADER, late.as_str())]))
                .await,
            Err(AuthError::Banned)
        );
        assert_eq!(
            get_status(
                &app,
                "/nonexistent/path",
                &[(API_KEY_HEADER, late.as_str())]
            )
            .await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            gateway_identity(&app, &late).await,
            (StatusCode::FORBIDDEN, Value::Null)
        );
    }

    #[tokio::test]
    async fn admin_team_keys_have_admin_rights() {
        use agentenv_domain::{ApiKeyHash, NewApiKey, TeamSlug, TeamUpdate};

        let api = build_api().await;
        let meta = api.meta().clone();
        let admins = meta
            .create_team(TeamSlug::parse("second-admins").unwrap(), "Admins".into())
            .await
            .unwrap();
        let other = meta
            .create_team(TeamSlug::parse("other-team").unwrap(), "Other".into())
            .await
            .unwrap();
        meta.update_team(
            admins.id,
            TeamUpdate {
                is_admin: Some(true),
                ..TeamUpdate::default()
            },
        )
        .await
        .unwrap();
        let raw = format!("aenv_{}", "e".repeat(40));
        meta.create_api_key(NewApiKey {
            id: uuid::Uuid::now_v7(),
            team_id: admins.id,
            name: "test".into(),
            hash: ApiKeyHash::of(&raw),
            mask_prefix: raw[5..7].into(),
            mask_suffix: raw[raw.len() - 4..].into(),
            value_length: 40,
        })
        .await
        .unwrap();

        let mut headers = HeaderMap::new();
        headers.insert(API_KEY_HEADER, raw.parse().unwrap());
        let claims = api.authenticate(&headers).await.unwrap();
        assert_eq!(
            (claims.team, claims.admin, claims.key_id.is_some()),
            (admins.team_ref(), true, true)
        );

        headers.insert(TEAM_ID_HEADER, other.id.to_string().parse().unwrap());
        let acting = api.authenticate(&headers).await.unwrap();
        assert_eq!((acting.team, acting.admin), (other.team_ref(), true));

        let app = server::new(Arc::clone(&api));
        // An admin team's request reaches the handler. This fixture has no node.
        assert_eq!(post_node_status(&app, &raw).await, StatusCode::NOT_FOUND);
        assert!(!matches!(
            get_status(&app, "/nodes", &[(API_KEY_HEADER, raw.as_str())]).await,
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
        ));
        let admins_id = admins.id.to_string();
        assert_eq!(
            gateway_identity(&app, &raw).await,
            (StatusCode::OK, json!({"teamID": admins_id, "admin": true}))
        );
    }
}

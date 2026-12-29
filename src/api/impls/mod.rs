mod admin;
mod admin_teams;
mod attached_drives;
pub(crate) mod auth;
pub(crate) mod buildkit;
mod error;
mod images;
mod pagination;
mod sandbox;
mod snapshots;
pub(crate) mod template;
mod template_helpers;
#[cfg(test)]
mod tenancy_tests;
mod volumes;

use std::sync::Arc;

use anyhow::Error as AnyhowError;
use async_trait::async_trait;

use super::proxy::{build_proxy_client, ProxyClient};
use super::team_keys::TeamKeyResolver;
use super::team_limits::{RateLimitDecision, TeamQuotaCoordinator};
use crate::api_key::ApiKey;
use crate::image::ImageResolver;
use crate::observability::ObservabilityService;
use crate::orchestrator::Orchestrator;
use crate::repository::RepositoryError;
use crate::snapshot::SnapshotManager;
use crate::template::TemplateBuilder;
use crate::volume::VolumeManager;
use agentenv_domain::{Scope, TeamRef};
use agentenv_http_server::apis;
use agentenv_http_server::models;
use uuid::Uuid;

pub(super) use error::ApiError;
pub(in crate::api) use sandbox::check_resources;
pub(super) use sandbox::sandbox_not_found;
pub(crate) use sandbox::vnc_router;

/// The authenticated identity of an API request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Claims {
    /// The team the request acts as and whose resources it may see.
    pub team: TeamRef,
    /// Whether the request used the deployment's admin key or a key of an
    /// admin team. Either may call operator routes and act as another team
    /// through `X-Team-ID`.
    pub admin: bool,
    /// The team API key that authenticated the request; `None` for the admin key.
    pub key_id: Option<Uuid>,
}

impl Claims {
    /// Catalog visibility of the team the request acts as.
    pub(crate) fn scope(&self) -> Scope {
        self.team.scope()
    }

    /// Claims of a request authenticated with the admin key.
    #[cfg(test)]
    pub(crate) fn admin() -> Self {
        Self {
            team: TeamRef::default_team(),
            admin: true,
            key_id: None,
        }
    }
}

impl From<models::LogLevel> for crate::logging::LogLevel {
    fn from(level: models::LogLevel) -> Self {
        match level {
            models::LogLevel::Debug => Self::Debug,
            models::LogLevel::Info => Self::Info,
            models::LogLevel::Warn => Self::Warn,
            models::LogLevel::Error => Self::Error,
        }
    }
}

impl From<crate::logging::LogLevel> for models::LogLevel {
    fn from(level: crate::logging::LogLevel) -> Self {
        match level {
            crate::logging::LogLevel::Debug => Self::Debug,
            crate::logging::LogLevel::Info => Self::Info,
            crate::logging::LogLevel::Warn => Self::Warn,
            crate::logging::LogLevel::Error => Self::Error,
        }
    }
}

#[derive(Clone)]
pub struct ApiImpl {
    orchestrator: Arc<Orchestrator>,
    snapshot_manager: Arc<SnapshotManager>,
    template_builder: TemplateBuilder,
    image_resolver: Arc<ImageResolver>,
    volume_manager: Arc<VolumeManager>,
    observability: Option<Arc<ObservabilityService>>,
    proxy_client: ProxyClient,
    sandbox_proxy_domains: Vec<String>,
    api_key: ApiKey,
    team_keys: Arc<TeamKeyResolver>,
    pub(super) team_limits: Arc<TeamQuotaCoordinator>,
    builds: Arc<buildkit::BuildState>,
}

impl ApiImpl {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        orchestrator: Arc<Orchestrator>,
        snapshot_manager: Arc<SnapshotManager>,
        template_builder: TemplateBuilder,
        image_resolver: Arc<ImageResolver>,
        volume_manager: Arc<VolumeManager>,
        observability: Option<Arc<ObservabilityService>>,
        sandbox_proxy_domains: Vec<String>,
        api_key: ApiKey,
    ) -> Self {
        let team_keys = Arc::new(TeamKeyResolver::new(snapshot_manager.meta().clone()));
        let team_limits = Arc::new(TeamQuotaCoordinator::new(
            snapshot_manager.meta().clone(),
            snapshot_manager.node_id().to_owned(),
        ));
        Self {
            orchestrator,
            snapshot_manager,
            template_builder,
            image_resolver,
            volume_manager,
            observability,
            proxy_client: build_proxy_client(),
            sandbox_proxy_domains,
            api_key,
            team_keys,
            team_limits,
            builds: Arc::new(buildkit::BuildState::default()),
        }
    }

    pub(in crate::api) async fn check_control_plane_rate_limit(
        &self,
        claims: &Claims,
        method: &http::Method,
        path: &str,
        headers: &axum::http::HeaderMap,
    ) -> Result<Option<RateLimitDecision>, ApiError> {
        self.team_limits
            .check_rate_limit(claims.team.id, method, path, headers, self.api_key.expose())
            .await
            .map_err(ApiError::from)
    }

    pub(crate) fn orchestrator(&self) -> Arc<Orchestrator> {
        Arc::clone(&self.orchestrator)
    }

    pub(crate) fn proxy_client(&self) -> &ProxyClient {
        &self.proxy_client
    }

    pub(crate) fn sandbox_proxy_domains(&self) -> &[String] {
        &self.sandbox_proxy_domains
    }

    pub(crate) fn image_resolver(&self) -> Arc<ImageResolver> {
        Arc::clone(&self.image_resolver)
    }

    pub(crate) fn snapshot_manager(&self) -> Arc<SnapshotManager> {
        Arc::clone(&self.snapshot_manager)
    }

    pub(super) fn meta(&self) -> &agentenv_metadata::MetaClient {
        self.snapshot_manager.meta()
    }

    /// Returns the optional observability service backing node/admin
    /// observability endpoints. This is `None` when the server is configured
    /// with `observability.enabled = false`.
    pub(crate) fn observability(&self) -> Option<Arc<ObservabilityService>> {
        self.observability.as_ref().map(Arc::clone)
    }

    pub(crate) fn find_repository_error(err: &AnyhowError) -> Option<&RepositoryError> {
        ApiError::find_repository_error(err)
    }
}

#[async_trait]
impl apis::ErrorHandler<()> for ApiImpl {}

#[async_trait]
impl apis::default::Default<()> for ApiImpl {
    async fn health_get(
        &self,
        _method: &http::Method,
        _host: &headers::Host,
        _cookies: &axum_extra::extract::CookieJar,
    ) -> Result<apis::default::HealthGetResponse, ()> {
        crate::sandbox::UblkDeviceManager::check_health()
            .await
            .map_err(|error| {
                tracing::warn!(%error, "node is not healthy");
            })?;
        Ok(apis::default::HealthGetResponse::Status204_TheServiceIsHealthy)
    }
}

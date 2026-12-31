//! Team management, API key, and limit endpoints.
//!
//! The auth middleware restricts all routes here to operators except
//! `POST /api-keys`, which issues a key for the authenticated team.

use std::cmp::Ordering;
use std::collections::HashMap;

use agentenv_domain::{
    ApiKeyHash, ApiKeyRecord, LimitPatch, NewApiKey, TeamId, TeamLimits, TeamLimitsUpdate,
    TeamRecord, TeamSlug, TeamUpdate,
};
use agentenv_http_server::{apis::api_keys::*, apis::teams::*, models, types::Nullable};
use async_trait::async_trait;
use axum_extra::extract::CookieJar;
use chrono::{DateTime, Utc};
use headers::Host;
use http::Method;
use uuid::Uuid;

use super::auth::TEAM_KEY_PREFIX;
use super::error::ApiError;
use super::ApiImpl;

const DEFAULT_TEAM_LIST_LIMIT: u32 = 50;

/// Maps an error onto the responses an operation declares; any other error is a 500.
macro_rules! error_response {
    ($response:ident, $error:expr $(, $kind:ident => $variant:ident)+ $(,)?) => {
        match $error {
            $(error @ ApiError::$kind(_) => $response::$variant(error.into_model()),)+
            error => $response::Status500_ServerError(error.into_server_error_model()),
        }
    };
}

fn datetime(unix_ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(unix_ms).unwrap_or_default()
}

fn team_model(team: TeamRecord) -> models::Team {
    models::Team {
        team_id: team.id.to_string(),
        slug: team.slug.to_string(),
        name: team.name,
        is_admin: team.is_admin,
        is_banned: team.is_banned,
        blocked_reason: team.blocked_reason,
        created_at: datetime(team.created_at_unix_ms),
    }
}

fn admin_team_model(team: TeamRecord) -> models::AdminTeam {
    models::AdminTeam {
        id: team.id.to_string(),
        email: team.email,
        name: team.name,
        slug: team.slug.to_string(),
        created_at: datetime(team.created_at_unix_ms),
        is_blocked: false,
        is_banned: team.is_banned,
        blocked_reason: team.blocked_reason,
        sandbox_scheduling_labels: Vec::new(),
        cluster_id: None,
        cluster_name: None,
        is_admin: Some(team.is_admin),
    }
}

fn admin_team_list_item(
    team: TeamRecord,
    running_sandbox_count: Option<u64>,
) -> models::AdminTeamListItem {
    models::AdminTeamListItem {
        id: team.id.to_string(),
        email: team.email,
        name: team.name,
        is_banned: team.is_banned,
        is_blocked: false,
        created_at: datetime(team.created_at_unix_ms),
        member_count: 0,
        running_sandbox_count,
        is_admin: Some(team.is_admin),
    }
}

fn key_mask(key: &ApiKeyRecord) -> models::IdentifierMaskingDetails {
    models::IdentifierMaskingDetails {
        prefix: TEAM_KEY_PREFIX.to_owned(),
        value_length: i32::try_from(key.value_length).unwrap_or(i32::MAX),
        masked_value_prefix: key.mask_prefix.clone(),
        masked_value_suffix: key.mask_suffix.clone(),
    }
}

fn key_model(key: ApiKeyRecord) -> models::TeamApiKey {
    models::TeamApiKey {
        mask: key_mask(&key),
        id: key.id,
        name: key.name,
        created_at: datetime(key.created_at_unix_ms),
        created_by: None,
        last_used: key.last_used_at_unix_ms.map(datetime),
    }
}

fn nullable_limit(limit: Option<u64>) -> Nullable<i64> {
    match limit.and_then(|value| i64::try_from(value).ok()) {
        Some(value) => Nullable::Present(value),
        None => Nullable::Null,
    }
}

fn patch_limit_field(field: Option<Nullable<u64>>) -> LimitPatch {
    match field {
        None => LimitPatch::Unchanged,
        Some(Nullable::Null) => LimitPatch::Clear,
        Some(Nullable::Present(value)) => LimitPatch::Set(value),
    }
}

fn limits_response(limits: TeamLimits) -> models::TeamLimitsResponse {
    models::TeamLimitsResponse {
        limits: models::TeamLimits {
            max_length_hours: nullable_limit(limits.max_length_hours),
            concurrent_sandboxes: nullable_limit(limits.concurrent_sandboxes),
            concurrent_template_builds: nullable_limit(limits.concurrent_template_builds),
            max_vcpu: nullable_limit(limits.max_vcpu),
            max_ram_mb: nullable_limit(limits.max_ram_mb),
            disk_mb: nullable_limit(limits.disk_mb),
            events_ttl_days: Nullable::Null,
            default_free_disk_size_mb: 0,
            max_free_disk_size_mb: Nullable::Null,
            api_team_rps_list: nullable_limit(limits.api_team_rps_list),
            api_team_rps_delete: nullable_limit(limits.api_team_rps_delete),
            max_secrets: Nullable::Null,
        },
    }
}

fn team_not_found() -> ApiError {
    ApiError::not_found("team not found")
}

fn parse_team_id(value: &str) -> Result<TeamId, ApiError> {
    TeamId::parse(value).map_err(|e| ApiError::bad_request(e.to_string()))
}

fn newer_first(a: &TeamRecord, b: &TeamRecord) -> Ordering {
    (b.created_at_unix_ms, b.id).cmp(&(a.created_at_unix_ms, a.id))
}

fn filter_and_page_teams(
    teams: Vec<TeamRecord>,
    query: &models::UnstableAdminTeamsGetQueryParams,
    running_counts: Option<&HashMap<TeamId, u64>>,
) -> models::AdminTeamList {
    let search = query
        .search
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let search_id = search.and_then(|s| TeamId::parse(s).ok());
    let search_text = search
        .filter(|_| search_id.is_none())
        .map(str::to_lowercase);
    let hide_banned = query.hide_banned.unwrap_or(false);

    let mut matching: Vec<TeamRecord> = teams
        .into_iter()
        .filter(|team| {
            if hide_banned && team.is_banned {
                return false;
            }
            if let Some(after) = query.created_after {
                if datetime(team.created_at_unix_ms) < after {
                    return false;
                }
            }
            if let Some(before) = query.created_before {
                if datetime(team.created_at_unix_ms) > before {
                    return false;
                }
            }
            if let Some(wanted_id) = search_id {
                return team.id == wanted_id;
            }
            if let Some(needle) = &search_text {
                return team.email.to_lowercase().contains(needle)
                    || team.name.to_lowercase().contains(needle)
                    || team.slug.as_ref().to_lowercase().contains(needle);
            }
            true
        })
        .collect();

    let desc = !matches!(query.sort_order, Some(models::OrderDirection::Asc));
    let orient = |ord: Ordering| if desc { ord.reverse() } else { ord };
    let running_of = |team: &TeamRecord| {
        running_counts
            .and_then(|counts| counts.get(&team.id).copied())
            .unwrap_or(0)
    };
    matching.sort_by(|a, b| match query.sort_by {
        None => newer_first(a, b),
        Some(models::AdminTeamListSortField::Name) => {
            orient(a.name.cmp(&b.name)).then_with(|| newer_first(a, b))
        }
        Some(models::AdminTeamListSortField::Email) => {
            orient(a.email.cmp(&b.email)).then_with(|| newer_first(a, b))
        }
        Some(models::AdminTeamListSortField::CreatedAt) => {
            orient(a.created_at_unix_ms.cmp(&b.created_at_unix_ms)).then_with(|| newer_first(a, b))
        }
        Some(models::AdminTeamListSortField::RunningSandboxes) => {
            orient(running_of(a).cmp(&running_of(b))).then_with(|| newer_first(a, b))
        }
    });

    let total = i64::try_from(matching.len()).unwrap_or(i64::MAX);
    let offset = query.offset.unwrap_or(0) as usize;
    let limit = query.limit.unwrap_or(DEFAULT_TEAM_LIST_LIMIT) as usize;
    let by_running = matches!(
        query.sort_by,
        Some(models::AdminTeamListSortField::RunningSandboxes)
    );
    let items = matching
        .into_iter()
        .skip(offset)
        .take(limit)
        .map(|team| {
            let count = by_running.then(|| running_of(&team));
            admin_team_list_item(team, count)
        })
        .collect();
    models::AdminTeamList { items, total }
}

impl ApiImpl {
    /// Looks up an existing team; invalid IDs return 400 and unknown IDs return 404.
    async fn existing_team(&self, team_id: &str) -> Result<TeamRecord, ApiError> {
        self.meta()
            .get_team(parse_team_id(team_id)?)
            .await?
            .ok_or_else(team_not_found)
    }

    async fn issue_team_api_key(
        &self,
        team_id: TeamId,
        name: &str,
    ) -> Result<models::CreatedTeamApiKey, ApiError> {
        let value = hex::encode(rand::random::<[u8; 20]>());
        let raw = format!("{TEAM_KEY_PREFIX}{value}");
        let key = self
            .meta()
            .create_api_key(NewApiKey {
                id: Uuid::now_v7(),
                team_id,
                name: name.to_owned(),
                hash: ApiKeyHash::of(&raw),
                mask_prefix: value[..2].to_owned(),
                mask_suffix: value[value.len() - 4..].to_owned(),
                value_length: value.len() as u32,
            })
            .await?;
        Ok(models::CreatedTeamApiKey {
            mask: key_mask(&key),
            id: key.id,
            key: raw,
            name: key.name,
            created_at: datetime(key.created_at_unix_ms),
            created_by: None,
            last_used: None,
        })
    }
}

#[async_trait]
impl ApiKeys<()> for ApiImpl {
    type Claims = super::Claims;

    async fn api_keys_post(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        claims: &Self::Claims,
        body: &models::NewTeamApiKey,
    ) -> Result<ApiKeysPostResponse, ()> {
        let created = self.issue_team_api_key(claims.team.id, &body.name).await;
        Ok(match created {
            Ok(key) => ApiKeysPostResponse::Status201_TeamAPIKeyCreatedSuccessfully(key),
            Err(error) => error_response!(
                ApiKeysPostResponse,
                error,
                BadRequest => Status400_BadRequest,
            ),
        })
    }
}

#[async_trait]
impl Teams<()> for ApiImpl {
    type Claims = super::Claims;

    async fn unstable_admin_teams_post(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        body: &models::NewTeam,
    ) -> Result<UnstableAdminTeamsPostResponse, ()> {
        let created = async {
            let slug = TeamSlug::parse(&body.slug)
                .map_err(|error| ApiError::bad_request(error.to_string()))?;
            self.meta()
                .create_team_with_email(
                    slug,
                    body.name.clone(),
                    body.email.clone().unwrap_or_default(),
                )
                .await
                .map_err(ApiError::from)
        };
        Ok(match created.await {
            Ok(team) => {
                UnstableAdminTeamsPostResponse::Status201_SuccessfullyCreatedATeam(team_model(team))
            }
            Err(error) => error_response!(
                UnstableAdminTeamsPostResponse,
                error,
                BadRequest => Status400_BadRequest,
                Conflict => Status409_Conflict,
            ),
        })
    }

    async fn unstable_admin_teams_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        query_params: &models::UnstableAdminTeamsGetQueryParams,
    ) -> Result<UnstableAdminTeamsGetResponse, ()> {
        let running_counts = if matches!(
            query_params.sort_by,
            Some(models::AdminTeamListSortField::RunningSandboxes)
        ) {
            Some(
                self.team_limits
                    .running_sandbox_counts(self.orchestrator.as_ref())
                    .await,
            )
        } else {
            None
        };
        Ok(match self.meta().list_teams().await {
            Ok(teams) => UnstableAdminTeamsGetResponse::Status200_MatchingTeams(
                filter_and_page_teams(teams, query_params, running_counts.as_ref()),
            ),
            Err(error) => UnstableAdminTeamsGetResponse::Status500_ServerError(
                ApiError::from(error).into_server_error_model(),
            ),
        })
    }

    async fn unstable_admin_teams_team_id_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::UnstableAdminTeamsTeamIdGetPathParams,
    ) -> Result<UnstableAdminTeamsTeamIdGetResponse, ()> {
        Ok(match self.existing_team(&path_params.team_id).await {
            Ok(team) => {
                UnstableAdminTeamsTeamIdGetResponse::Status200_TheTeam(admin_team_model(team))
            }
            Err(error) => error_response!(
                UnstableAdminTeamsTeamIdGetResponse,
                error,
                BadRequest => Status400_BadRequest,
                NotFound => Status404_NotFound,
            ),
        })
    }

    async fn unstable_admin_teams_team_id_admin_put(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::UnstableAdminTeamsTeamIdAdminPutPathParams,
    ) -> Result<UnstableAdminTeamsTeamIdAdminPutResponse, ()> {
        let promoted = async {
            let id = parse_team_id(&path_params.team_id)?;
            let update = TeamUpdate {
                is_admin: Some(true),
                ..TeamUpdate::default()
            };
            self.meta()
                .update_team(id, update)
                .await?
                .ok_or_else(team_not_found)
        };
        Ok(match promoted.await {
            Ok(team) => UnstableAdminTeamsTeamIdAdminPutResponse::Status200_TheTeamIsAnAdminTeam(
                admin_team_model(team),
            ),
            Err(error) => error_response!(
                UnstableAdminTeamsTeamIdAdminPutResponse,
                error,
                BadRequest => Status400_BadRequest,
                NotFound => Status404_NotFound,
            ),
        })
    }

    async fn unstable_admin_teams_team_id_admin_delete(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::UnstableAdminTeamsTeamIdAdminDeletePathParams,
    ) -> Result<UnstableAdminTeamsTeamIdAdminDeleteResponse, ()> {
        let demoted = async {
            let id = parse_team_id(&path_params.team_id)?;
            let update = TeamUpdate {
                is_admin: Some(false),
                ..TeamUpdate::default()
            };
            self.meta()
                .update_team(id, update)
                .await?
                .ok_or_else(team_not_found)
        };
        Ok(match demoted.await {
            Ok(_) => {
                UnstableAdminTeamsTeamIdAdminDeleteResponse::Status204_TheTeamIsNoLongerAnAdminTeam
            }
            Err(error) => error_response!(
                UnstableAdminTeamsTeamIdAdminDeleteResponse,
                error,
                BadRequest => Status400_BadRequest,
                NotFound => Status404_NotFound,
            ),
        })
    }

    async fn unstable_admin_teams_team_id_patch(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::UnstableAdminTeamsTeamIdPatchPathParams,
        body: &models::TeamPatch,
    ) -> Result<UnstableAdminTeamsTeamIdPatchResponse, ()> {
        let updated = async {
            let id = parse_team_id(&path_params.team_id)?;
            if body.name.is_none() && body.email.is_none() {
                return Err(ApiError::bad_request("provide name or email"));
            }
            let update = TeamUpdate {
                name: body.name.clone(),
                email: body.email.clone(),
                ..TeamUpdate::default()
            };
            self.meta()
                .update_team(id, update)
                .await?
                .ok_or_else(team_not_found)
        };
        Ok(match updated.await {
            Ok(team) => {
                UnstableAdminTeamsTeamIdPatchResponse::Status200_UpdatedTeam(admin_team_model(team))
            }
            Err(error) => error_response!(
                UnstableAdminTeamsTeamIdPatchResponse,
                error,
                BadRequest => Status400_BadRequest,
                NotFound => Status404_NotFound,
            ),
        })
    }

    async fn unstable_admin_teams_team_id_limits_patch(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::UnstableAdminTeamsTeamIdLimitsPatchPathParams,
        body: &models::TeamLimitsPatch,
    ) -> Result<UnstableAdminTeamsTeamIdLimitsPatchResponse, ()> {
        let updated = async {
            let id = parse_team_id(&path_params.team_id)?;
            let update = TeamLimitsUpdate {
                max_vcpu: patch_limit_field(body.max_vcpu),
                max_ram_mb: patch_limit_field(body.max_ram_mb),
                max_length_hours: patch_limit_field(body.max_length_hours),
                concurrent_sandboxes: patch_limit_field(body.concurrent_sandboxes),
                concurrent_template_builds: patch_limit_field(body.concurrent_template_builds),
                disk_mb: patch_limit_field(body.disk_mb),
                api_team_rps_list: patch_limit_field(body.api_team_rps_list),
                api_team_rps_delete: patch_limit_field(body.api_team_rps_delete),
            };
            if update.is_empty() {
                return Err(ApiError::bad_request("provide at least one limit"));
            }
            let limits = self
                .meta()
                .update_team_limits(id, update)
                .await?
                .ok_or_else(team_not_found)?;
            self.team_limits.invalidate(id);
            Ok(limits)
        };
        Ok(match updated.await {
            Ok(limits) => UnstableAdminTeamsTeamIdLimitsPatchResponse::Status200_UpdatedTeamLimits(
                limits_response(limits),
            ),
            Err(error) => error_response!(
                UnstableAdminTeamsTeamIdLimitsPatchResponse,
                error,
                BadRequest => Status400_BadRequest,
                NotFound => Status404_NotFound,
            ),
        })
    }

    async fn unstable_admin_teams_team_id_limits_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::UnstableAdminTeamsTeamIdLimitsGetPathParams,
    ) -> Result<UnstableAdminTeamsTeamIdLimitsGetResponse, ()> {
        let limits = async {
            let team = self.existing_team(&path_params.team_id).await?;
            self.meta()
                .get_team_limits(team.id)
                .await
                .map_err(ApiError::from)
        };
        Ok(match limits.await {
            Ok(limits) => {
                UnstableAdminTeamsTeamIdLimitsGetResponse::Status200_SuccessfullyReturnedTheTeamLimits(
                    limits_response(limits),
                )
            }
            Err(error) => error_response!(
                UnstableAdminTeamsTeamIdLimitsGetResponse,
                error,
                BadRequest => Status400_BadRequest,
                NotFound => Status404_NotFound,
            ),
        })
    }

    async fn unstable_teams_team_id_limits_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::UnstableTeamsTeamIdLimitsGetPathParams,
    ) -> Result<UnstableTeamsTeamIdLimitsGetResponse, ()> {
        let limits = async {
            let target_id = parse_team_id(&path_params.team_id)?;
            if !claims.admin && claims.team.id != target_id {
                return Err(ApiError::forbidden(
                    "team API key can only read its own team limits",
                ));
            }
            let team = self.existing_team(&path_params.team_id).await?;
            self.team_limits
                .get_limits(team.id)
                .await
                .map_err(ApiError::from)
        };
        Ok(match limits.await {
            Ok(limits) => {
                UnstableTeamsTeamIdLimitsGetResponse::Status200_SuccessfullyReturnedTheTeamLimits(
                    limits_response(limits),
                )
            }
            Err(error) => error_response!(
                UnstableTeamsTeamIdLimitsGetResponse,
                error,
                BadRequest => Status400_BadRequest,
                Forbidden => Status403_Forbidden,
                NotFound => Status404_NotFound,
                TooManyRequests => Status429_TooManyRequests,
            ),
        })
    }

    async fn admin_teams_team_id_api_keys_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::AdminTeamsTeamIdApiKeysGetPathParams,
    ) -> Result<AdminTeamsTeamIdApiKeysGetResponse, ()> {
        let keys = async {
            let team = self.existing_team(&path_params.team_id).await?;
            self.meta()
                .list_api_keys(team.id)
                .await
                .map_err(ApiError::from)
        };
        Ok(match keys.await {
            Ok(keys) => AdminTeamsTeamIdApiKeysGetResponse::Status200_SuccessfullyReturnedTheTeam(
                keys.into_iter().map(key_model).collect(),
            ),
            Err(error) => error_response!(
                AdminTeamsTeamIdApiKeysGetResponse,
                error,
                BadRequest => Status400_BadRequest,
                NotFound => Status404_NotFound,
            ),
        })
    }

    async fn admin_teams_team_id_api_keys_post(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::AdminTeamsTeamIdApiKeysPostPathParams,
        body: &models::NewTeamApiKey,
    ) -> Result<AdminTeamsTeamIdApiKeysPostResponse, ()> {
        let created = async {
            let team = self.existing_team(&path_params.team_id).await?;
            self.issue_team_api_key(team.id, &body.name).await
        };
        Ok(match created.await {
            Ok(key) => {
                AdminTeamsTeamIdApiKeysPostResponse::Status201_TeamAPIKeyCreatedSuccessfully(key)
            }
            Err(error) => error_response!(
                AdminTeamsTeamIdApiKeysPostResponse,
                error,
                BadRequest => Status400_BadRequest,
                NotFound => Status404_NotFound,
            ),
        })
    }

    async fn admin_teams_team_id_api_keys_api_key_id_delete(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::AdminTeamsTeamIdApiKeysApiKeyIdDeletePathParams,
    ) -> Result<AdminTeamsTeamIdApiKeysApiKeyIdDeleteResponse, ()> {
        let deleted = async {
            let team = self.existing_team(&path_params.team_id).await?;
            let key_id = Uuid::parse_str(&path_params.api_key_id)
                .map_err(|e| ApiError::bad_request(format!("invalid API key ID: {e}")))?;
            match self.meta().delete_api_key(team.id, key_id).await? {
                true => Ok(()),
                false => Err(ApiError::not_found("API key not found")),
            }
        };
        Ok(match deleted.await {
            Ok(()) => {
                AdminTeamsTeamIdApiKeysApiKeyIdDeleteResponse::Status204_TeamAPIKeyDeletedSuccessfully
            }
            Err(error) => error_response!(
                AdminTeamsTeamIdApiKeysApiKeyIdDeleteResponse,
                error,
                BadRequest => Status400_BadRequest,
                NotFound => Status404_NotFound,
            ),
        })
    }
}

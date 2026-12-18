//! E2B-compatible team, project, API key, and limits endpoints.
//!
//! The auth middleware restricts all routes here to operators except
//! `POST /api-keys`, which issues a key for the authenticated team.

use std::cmp::Ordering;
use std::collections::HashSet;

use agentenv_domain::{
    ApiKeyHash, ApiKeyRecord, NewApiKey, TeamBan, TeamId, TeamLimits, TeamRecord, TeamSlug,
    TeamUpdate, TeamUpsert,
};
use agentenv_http_server::{apis::api_keys::*, apis::teams::*, models};
use async_trait::async_trait;
use axum_extra::extract::CookieJar;
use chrono::{DateTime, Utc};
use headers::Host;
use http::Method;
use uuid::Uuid;

use super::auth::TEAM_KEY_PREFIX;
use super::error::ApiError;
use super::ApiImpl;

/// `0` represents an unset / disabled limit in E2B integer limit fields.
const UNLIMITED_LIMIT: i64 = 0;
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
    include_running_sandboxes: bool,
) -> models::AdminTeamListItem {
    models::AdminTeamListItem {
        id: team.id.to_string(),
        email: team.email,
        name: team.name,
        is_banned: team.is_banned,
        is_blocked: false,
        created_at: datetime(team.created_at_unix_ms),
        member_count: 0,
        running_sandbox_count: include_running_sandboxes.then_some(0),
        is_admin: Some(team.is_admin),
    }
}

fn management_project_model(team: TeamRecord) -> models::ManagementProject {
    models::ManagementProject {
        id: team.id.to_string(),
        cluster_id: None,
        name: team.name,
        slug: team.slug.to_string(),
        email: team.email,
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

fn effective_limit(limit: Option<u64>) -> i64 {
    limit
        .and_then(|value| i64::try_from(value).ok())
        .unwrap_or(UNLIMITED_LIMIT)
}

fn limits_response(limits: TeamLimits) -> models::TeamLimitsResponse {
    models::TeamLimitsResponse {
        limits: models::TeamLimits {
            max_length_hours: effective_limit(limits.max_length_hours),
            concurrent_sandboxes: UNLIMITED_LIMIT,
            concurrent_template_builds: UNLIMITED_LIMIT,
            max_vcpu: effective_limit(limits.max_vcpu),
            max_ram_mb: effective_limit(limits.max_ram_mb),
            disk_mb: UNLIMITED_LIMIT,
            events_ttl_days: UNLIMITED_LIMIT,
            default_free_disk_size_mb: 0,
            max_free_disk_size_mb: UNLIMITED_LIMIT,
            api_team_rps_list: UNLIMITED_LIMIT,
            api_team_rps_delete: UNLIMITED_LIMIT,
            max_secrets: UNLIMITED_LIMIT,
        },
    }
}

fn stored_limit(name: &str, value: i64) -> Result<Option<u64>, ApiError> {
    if value < 0 {
        return Err(ApiError::bad_request(format!(
            "{name} must be non-negative"
        )));
    }
    Ok((value > 0).then_some(value as u64))
}

fn validate_project_limits(
    limits: &models::ManagementProjectLimits,
) -> Result<TeamLimits, ApiError> {
    if limits.revision < 1 {
        return Err(ApiError::bad_request("revision must be at least 1"));
    }
    for (name, value) in [
        (
            "concurrent_sandboxes",
            i64::from(limits.concurrent_sandboxes),
        ),
        ("disk_mb", limits.disk_mb),
        (
            "concurrent_template_builds",
            i64::from(limits.concurrent_template_builds),
        ),
        ("events_ttl_days", i64::from(limits.events_ttl_days)),
        (
            "default_free_disk_size_mb",
            limits.default_free_disk_size_mb,
        ),
        ("api_team_rps_list", limits.api_team_rps_list),
        ("api_team_rps_delete", limits.api_team_rps_delete),
        ("max_secrets", i64::from(limits.max_secrets)),
    ] {
        if value < 0 {
            return Err(ApiError::bad_request(format!(
                "{name} must be non-negative"
            )));
        }
    }
    let max_free = match (limits.max_free_disk_size_mb, limits.max_disk_size_mb) {
        (Some(free), Some(legacy)) if free != legacy => {
            return Err(ApiError::bad_request(format!(
                "max_free_disk_size_mb {free} and max_disk_size_mb {legacy} must be equal"
            )));
        }
        (Some(free), _) => free,
        (None, Some(legacy)) => legacy,
        (None, None) => {
            return Err(ApiError::bad_request(
                "one of max_free_disk_size_mb or max_disk_size_mb is required",
            ));
        }
    };
    if max_free < 0 {
        return Err(ApiError::bad_request(
            "max_free_disk_size_mb must be non-negative",
        ));
    }
    if max_free > 0 && limits.default_free_disk_size_mb > max_free {
        return Err(ApiError::bad_request(
            "default_free_disk_size_mb cannot exceed max_free_disk_size_mb",
        ));
    }
    Ok(TeamLimits {
        max_vcpu: stored_limit("max_vcpu", i64::from(limits.max_vcpu))?,
        max_ram_mb: stored_limit("max_ram_mb", limits.max_ram_mb)?,
        max_length_hours: stored_limit(
            "max_sandbox_length_hours",
            i64::from(limits.max_sandbox_length_hours),
        )?,
    })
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
    body: &models::AdminTeamListRequest,
) -> Result<models::AdminTeamList, ApiError> {
    let project_filter: Option<HashSet<TeamId>> = match &body.project_ids {
        Some(ids) => Some(
            ids.iter()
                .map(|raw| parse_team_id(raw))
                .collect::<Result<HashSet<_>, _>>()?,
        ),
        None => None,
    };
    let search = body
        .search
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let search_id = search.and_then(|s| TeamId::parse(s).ok());
    let search_text = search
        .filter(|_| search_id.is_none())
        .map(str::to_lowercase);
    let hide_banned = body.hide_banned.unwrap_or(false);

    let mut matching: Vec<TeamRecord> = teams
        .into_iter()
        .filter(|team| {
            if let Some(allowed) = &project_filter {
                if !allowed.contains(&team.id) {
                    return false;
                }
            }
            if hide_banned && team.is_banned {
                return false;
            }
            if let Some(after) = body.created_after {
                if datetime(team.created_at_unix_ms) < after {
                    return false;
                }
            }
            if let Some(before) = body.created_before {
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

    let desc = !matches!(body.sort_order, Some(models::OrderDirection::Asc));
    let orient = |ord: Ordering| if desc { ord.reverse() } else { ord };
    matching.sort_by(|a, b| match body.sort_by {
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
        Some(models::AdminTeamListSortField::RunningSandboxes) => newer_first(a, b),
    });

    let total = i64::try_from(matching.len()).unwrap_or(i64::MAX);
    let offset = body.offset.unwrap_or(0) as usize;
    let limit = body.limit.unwrap_or(DEFAULT_TEAM_LIST_LIMIT) as usize;
    let by_running = matches!(
        body.sort_by,
        Some(models::AdminTeamListSortField::RunningSandboxes)
    );
    let items = matching
        .into_iter()
        .skip(offset)
        .take(limit)
        .map(|team| admin_team_list_item(team, by_running))
        .collect();
    Ok(models::AdminTeamList { items, total })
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

    async fn admin_teams_post(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        body: &models::NewTeam,
    ) -> Result<AdminTeamsPostResponse, ()> {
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
                AdminTeamsPostResponse::Status201_SuccessfullyCreatedATeam(team_model(team))
            }
            Err(error) => error_response!(
                AdminTeamsPostResponse,
                error,
                BadRequest => Status400_BadRequest,
                Conflict => Status409_Conflict,
            ),
        })
    }

    async fn unstable_admin_teams_query_post(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        body: &models::AdminTeamListRequest,
    ) -> Result<UnstableAdminTeamsQueryPostResponse, ()> {
        let listed = async {
            let teams = self.meta().list_teams().await.map_err(ApiError::from)?;
            filter_and_page_teams(teams, body)
        };
        Ok(match listed.await {
            Ok(page) => {
                UnstableAdminTeamsQueryPostResponse::Status200_ThePageOfMatchingTeamsAndTheNumberOfAllMatchingTeams(
                    page,
                )
            }
            Err(error) => error_response!(
                UnstableAdminTeamsQueryPostResponse,
                error,
                BadRequest => Status400_BadRequest,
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

    async fn unstable_admin_teams_team_id_ban_put(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::UnstableAdminTeamsTeamIdBanPutPathParams,
        body: &Option<models::AdminTeamBanRequest>,
    ) -> Result<UnstableAdminTeamsTeamIdBanPutResponse, ()> {
        let banned = async {
            let id = parse_team_id(&path_params.team_id)?;
            let reason = body.as_ref().and_then(|req| req.reason.clone());
            let update = TeamUpdate {
                ban: Some(TeamBan::Banned { reason }),
                ..TeamUpdate::default()
            };
            self.meta()
                .update_team(id, update)
                .await?
                .ok_or_else(team_not_found)
        };
        Ok(match banned.await {
            Ok(team) => UnstableAdminTeamsTeamIdBanPutResponse::Status200_TheTeamIsBanned(
                models::AdminTeamBanResult {
                    team_id: team.id.to_string(),
                    sandboxes_killed: 0,
                    sandboxes_failed_to_kill: 0,
                    sandbox_kill_error: None,
                    builds_cancelled: 0,
                    builds_failed_to_cancel: 0,
                    build_cancel_error: None,
                },
            ),
            Err(error) => error_response!(
                UnstableAdminTeamsTeamIdBanPutResponse,
                error,
                BadRequest => Status400_BadRequest,
                NotFound => Status404_NotFound,
            ),
        })
    }

    async fn unstable_admin_teams_team_id_ban_delete(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::UnstableAdminTeamsTeamIdBanDeletePathParams,
    ) -> Result<UnstableAdminTeamsTeamIdBanDeleteResponse, ()> {
        let unbanned = async {
            let id = parse_team_id(&path_params.team_id)?;
            let update = TeamUpdate {
                ban: Some(TeamBan::Active),
                ..TeamUpdate::default()
            };
            self.meta()
                .update_team(id, update)
                .await?
                .ok_or_else(team_not_found)
        };
        Ok(match unbanned.await {
            Ok(_) => UnstableAdminTeamsTeamIdBanDeleteResponse::Status204_TheTeamIsNotBanned,
            Err(error) => error_response!(
                UnstableAdminTeamsTeamIdBanDeleteResponse,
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

    async fn unstable_management_projects_project_id_put(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::UnstableManagementProjectsProjectIdPutPathParams,
        body: &models::ManagementProjectUpsertRequest,
    ) -> Result<UnstableManagementProjectsProjectIdPutResponse, ()> {
        let upserted = async {
            let id = parse_team_id(&path_params.project_id)?;
            let slug = TeamSlug::parse(&body.slug)
                .map_err(|error| ApiError::bad_request(error.to_string()))?;
            self.meta()
                .upsert_team(
                    id,
                    TeamUpsert {
                        slug,
                        name: body.name.clone(),
                        email: body.email.clone(),
                    },
                )
                .await
                .map_err(ApiError::from)
        };
        Ok(match upserted.await {
            Ok((team, true)) => {
                UnstableManagementProjectsProjectIdPutResponse::Status201_ProjectCreated(
                    management_project_model(team),
                )
            }
            Ok((team, false)) => {
                UnstableManagementProjectsProjectIdPutResponse::Status200_ExistingProjectReconciled(
                    management_project_model(team),
                )
            }
            Err(error) => error_response!(
                UnstableManagementProjectsProjectIdPutResponse,
                error,
                BadRequest => Status400_BadRequest,
                NotFound => Status404_NotFound,
                Conflict => Status409_Conflict,
            ),
        })
    }

    async fn unstable_management_projects_project_id_limits_put(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::UnstableManagementProjectsProjectIdLimitsPutPathParams,
        body: &models::ManagementProjectLimits,
    ) -> Result<UnstableManagementProjectsProjectIdLimitsPutResponse, ()> {
        let replaced = async {
            let limits = validate_project_limits(body)?;
            let team = self.existing_team(&path_params.project_id).await?;
            self.meta()
                .put_team_limits(team.id, limits)
                .await
                .map_err(ApiError::from)
        };
        Ok(match replaced.await {
            Ok(()) => {
                UnstableManagementProjectsProjectIdLimitsPutResponse::Status204_EffectiveLimitsAreSynchronized
            }
            Err(error) => error_response!(
                UnstableManagementProjectsProjectIdLimitsPutResponse,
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
        _claims: &Self::Claims,
        path_params: &models::UnstableTeamsTeamIdLimitsGetPathParams,
    ) -> Result<UnstableTeamsTeamIdLimitsGetResponse, ()> {
        let limits = async {
            let team = self.existing_team(&path_params.team_id).await?;
            self.meta()
                .get_team_limits(team.id)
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
                NotFound => Status404_NotFound,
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

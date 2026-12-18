//! Operator API for teams, team API keys, and per-team limits. The auth
//! middleware admits only the admin key and keys of admin teams to `/admin/*`.

use agentenv_domain::{
    ApiKeyHash, ApiKeyRecord, NewApiKey, TeamBan, TeamId, TeamLimits, TeamRecord, TeamSlug,
    TeamUpdate,
};
use agentenv_http_server::{apis::teams::*, models};
use async_trait::async_trait;
use axum_extra::extract::CookieJar;
use chrono::{DateTime, Utc};
use headers::Host;
use http::Method;
use uuid::Uuid;

use super::auth::TEAM_KEY_PREFIX;
use super::error::ApiError;
use super::ApiImpl;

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

fn key_mask(key: &ApiKeyRecord) -> models::TeamApiKeyMask {
    models::TeamApiKeyMask {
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
        last_used: key.last_used_at_unix_ms.map(datetime),
    }
}

fn limits_model(limits: TeamLimits) -> models::TeamLimits {
    models::TeamLimits {
        max_vcpu: limits.max_vcpu,
        max_ram_mb: limits.max_ram_mb,
        max_length_hours: limits.max_length_hours,
    }
}

fn team_not_found() -> ApiError {
    ApiError::not_found("team not found")
}

fn parse_team_id(value: &str) -> Result<TeamId, ApiError> {
    TeamId::parse(value).map_err(|_| team_not_found())
}

impl ApiImpl {
    /// Looks up an existing team, so operations on an unknown team return 404.
    async fn existing_team(&self, team_id: &str) -> Result<TeamRecord, ApiError> {
        self.meta()
            .get_team(parse_team_id(team_id)?)
            .await?
            .ok_or_else(team_not_found)
    }
}

#[async_trait]
impl Teams<()> for ApiImpl {
    type Claims = super::Claims;

    async fn admin_teams_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
    ) -> Result<AdminTeamsGetResponse, ()> {
        Ok(
            match self.meta().list_teams().await.map_err(ApiError::from) {
                Ok(teams) => AdminTeamsGetResponse::Status200_SuccessfullyListedTeams(
                    teams.into_iter().map(team_model).collect(),
                ),
                Err(error) => {
                    AdminTeamsGetResponse::Status500_ServerError(error.into_server_error_model())
                }
            },
        )
    }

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
                .create_team(slug, body.name.clone())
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

    async fn admin_teams_team_id_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::AdminTeamsTeamIdGetPathParams,
    ) -> Result<AdminTeamsTeamIdGetResponse, ()> {
        Ok(match self.existing_team(&path_params.team_id).await {
            Ok(team) => {
                AdminTeamsTeamIdGetResponse::Status200_SuccessfullyReturnedTheTeam(team_model(team))
            }
            Err(error) => error_response!(
                AdminTeamsTeamIdGetResponse,
                error,
                NotFound => Status404_NotFound,
            ),
        })
    }

    async fn admin_teams_team_id_patch(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::AdminTeamsTeamIdPatchPathParams,
        body: &models::TeamUpdateRequest,
    ) -> Result<AdminTeamsTeamIdPatchResponse, ()> {
        let updated = async {
            let ban = body.is_banned.map(|banned| match banned {
                true => TeamBan::Banned {
                    reason: body.blocked_reason.clone(),
                },
                false => TeamBan::Active,
            });
            let update = TeamUpdate {
                name: body.name.clone(),
                ban,
                is_admin: body.is_admin,
            };
            self.meta()
                .update_team(parse_team_id(&path_params.team_id)?, update)
                .await?
                .ok_or_else(team_not_found)
        };
        Ok(match updated.await {
            Ok(team) => AdminTeamsTeamIdPatchResponse::Status200_SuccessfullyUpdatedTheTeam(
                team_model(team),
            ),
            Err(error) => error_response!(
                AdminTeamsTeamIdPatchResponse,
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
            Ok(keys) => {
                AdminTeamsTeamIdApiKeysGetResponse::Status200_SuccessfullyListedTheTeamKeys(
                    keys.into_iter().map(key_model).collect(),
                )
            }
            Err(error) => error_response!(
                AdminTeamsTeamIdApiKeysGetResponse,
                error,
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
            let value = hex::encode(rand::random::<[u8; 20]>());
            let raw = format!("{TEAM_KEY_PREFIX}{value}");
            let key = self
                .meta()
                .create_api_key(NewApiKey {
                    id: Uuid::now_v7(),
                    team_id: team.id,
                    name: body.name.clone(),
                    hash: ApiKeyHash::of(&raw),
                    mask_prefix: value[..2].to_owned(),
                    mask_suffix: value[value.len() - 4..].to_owned(),
                    value_length: value.len() as u32,
                })
                .await?;
            Ok::<_, ApiError>(models::CreatedTeamApiKey {
                mask: key_mask(&key),
                id: key.id,
                key: raw,
                name: key.name,
                created_at: datetime(key.created_at_unix_ms),
            })
        };
        Ok(match created.await {
            Ok(key) => {
                AdminTeamsTeamIdApiKeysPostResponse::Status201_SuccessfullyCreatedATeamKey(key)
            }
            Err(error) => error_response!(
                AdminTeamsTeamIdApiKeysPostResponse,
                error,
                BadRequest => Status400_BadRequest,
                NotFound => Status404_NotFound,
            ),
        })
    }

    async fn admin_teams_team_id_api_keys_key_id_delete(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::AdminTeamsTeamIdApiKeysKeyIdDeletePathParams,
    ) -> Result<AdminTeamsTeamIdApiKeysKeyIdDeleteResponse, ()> {
        let deleted = async {
            let team = self.existing_team(&path_params.team_id).await?;
            let not_found = || ApiError::not_found("API key not found");
            let key_id = Uuid::parse_str(&path_params.key_id).map_err(|_| not_found())?;
            match self.meta().delete_api_key(team.id, key_id).await? {
                true => Ok(()),
                false => Err(not_found()),
            }
        };
        Ok(match deleted.await {
            Ok(()) => {
                AdminTeamsTeamIdApiKeysKeyIdDeleteResponse::Status204_SuccessfullyDeletedTheTeamKey
            }
            Err(error) => error_response!(
                AdminTeamsTeamIdApiKeysKeyIdDeleteResponse,
                error,
                NotFound => Status404_NotFound,
            ),
        })
    }

    async fn admin_teams_team_id_limits_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::AdminTeamsTeamIdLimitsGetPathParams,
    ) -> Result<AdminTeamsTeamIdLimitsGetResponse, ()> {
        let limits = async {
            let team = self.existing_team(&path_params.team_id).await?;
            self.meta()
                .get_team_limits(team.id)
                .await
                .map_err(ApiError::from)
        };
        Ok(match limits.await {
            Ok(limits) => {
                AdminTeamsTeamIdLimitsGetResponse::Status200_SuccessfullyReturnedTheTeamLimits(
                    limits_model(limits),
                )
            }
            Err(error) => error_response!(
                AdminTeamsTeamIdLimitsGetResponse,
                error,
                NotFound => Status404_NotFound,
            ),
        })
    }

    async fn admin_teams_team_id_limits_put(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::AdminTeamsTeamIdLimitsPutPathParams,
        body: &models::TeamLimits,
    ) -> Result<AdminTeamsTeamIdLimitsPutResponse, ()> {
        let limits = TeamLimits {
            max_vcpu: body.max_vcpu,
            max_ram_mb: body.max_ram_mb,
            max_length_hours: body.max_length_hours,
        };
        let replaced = async {
            let team = self.existing_team(&path_params.team_id).await?;
            self.meta()
                .put_team_limits(team.id, limits)
                .await
                .map_err(ApiError::from)
        };
        Ok(match replaced.await {
            Ok(()) => {
                AdminTeamsTeamIdLimitsPutResponse::Status200_SuccessfullyReplacedTheTeamLimits(
                    limits_model(limits),
                )
            }
            Err(error) => error_response!(
                AdminTeamsTeamIdLimitsPutResponse,
                error,
                BadRequest => Status400_BadRequest,
                NotFound => Status404_NotFound,
            ),
        })
    }
}

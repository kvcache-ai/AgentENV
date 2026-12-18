use async_trait::async_trait;
use axum::extract::*;
use axum_extra::extract::CookieJar;
use bytes::Bytes;
use headers::Host;
use http::Method;
use serde::{Deserialize, Serialize};

use crate::{models, types::*};

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[must_use]
#[allow(clippy::large_enum_variant)]
pub enum AdminTeamsGetResponse {
    /// Successfully listed teams
    Status200_SuccessfullyListedTeams(Vec<models::Team>),
    /// Authentication error
    Status401_AuthenticationError(models::Error),
    /// Forbidden
    Status403_Forbidden(models::Error),
    /// Server error
    Status500_ServerError(models::Error),
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[must_use]
#[allow(clippy::large_enum_variant)]
pub enum AdminTeamsPostResponse {
    /// Successfully created a team
    Status201_SuccessfullyCreatedATeam(models::Team),
    /// Bad request
    Status400_BadRequest(models::Error),
    /// Authentication error
    Status401_AuthenticationError(models::Error),
    /// Forbidden
    Status403_Forbidden(models::Error),
    /// Conflict
    Status409_Conflict(models::Error),
    /// Server error
    Status500_ServerError(models::Error),
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[must_use]
#[allow(clippy::large_enum_variant)]
pub enum AdminTeamsTeamIdApiKeysGetResponse {
    /// Successfully listed the team keys
    Status200_SuccessfullyListedTheTeamKeys(Vec<models::TeamApiKey>),
    /// Authentication error
    Status401_AuthenticationError(models::Error),
    /// Forbidden
    Status403_Forbidden(models::Error),
    /// Not found
    Status404_NotFound(models::Error),
    /// Server error
    Status500_ServerError(models::Error),
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[must_use]
#[allow(clippy::large_enum_variant)]
pub enum AdminTeamsTeamIdApiKeysKeyIdDeleteResponse {
    /// Successfully deleted the team key
    Status204_SuccessfullyDeletedTheTeamKey,
    /// Authentication error
    Status401_AuthenticationError(models::Error),
    /// Forbidden
    Status403_Forbidden(models::Error),
    /// Not found
    Status404_NotFound(models::Error),
    /// Server error
    Status500_ServerError(models::Error),
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[must_use]
#[allow(clippy::large_enum_variant)]
pub enum AdminTeamsTeamIdApiKeysPostResponse {
    /// Successfully created a team key
    Status201_SuccessfullyCreatedATeamKey(models::CreatedTeamApiKey),
    /// Bad request
    Status400_BadRequest(models::Error),
    /// Authentication error
    Status401_AuthenticationError(models::Error),
    /// Forbidden
    Status403_Forbidden(models::Error),
    /// Not found
    Status404_NotFound(models::Error),
    /// Server error
    Status500_ServerError(models::Error),
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[must_use]
#[allow(clippy::large_enum_variant)]
pub enum AdminTeamsTeamIdGetResponse {
    /// Successfully returned the team
    Status200_SuccessfullyReturnedTheTeam(models::Team),
    /// Authentication error
    Status401_AuthenticationError(models::Error),
    /// Forbidden
    Status403_Forbidden(models::Error),
    /// Not found
    Status404_NotFound(models::Error),
    /// Server error
    Status500_ServerError(models::Error),
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[must_use]
#[allow(clippy::large_enum_variant)]
pub enum AdminTeamsTeamIdLimitsGetResponse {
    /// Successfully returned the team limits
    Status200_SuccessfullyReturnedTheTeamLimits(models::TeamLimits),
    /// Authentication error
    Status401_AuthenticationError(models::Error),
    /// Forbidden
    Status403_Forbidden(models::Error),
    /// Not found
    Status404_NotFound(models::Error),
    /// Server error
    Status500_ServerError(models::Error),
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[must_use]
#[allow(clippy::large_enum_variant)]
pub enum AdminTeamsTeamIdLimitsPutResponse {
    /// Successfully replaced the team limits
    Status200_SuccessfullyReplacedTheTeamLimits(models::TeamLimits),
    /// Bad request
    Status400_BadRequest(models::Error),
    /// Authentication error
    Status401_AuthenticationError(models::Error),
    /// Forbidden
    Status403_Forbidden(models::Error),
    /// Not found
    Status404_NotFound(models::Error),
    /// Server error
    Status500_ServerError(models::Error),
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[must_use]
#[allow(clippy::large_enum_variant)]
pub enum AdminTeamsTeamIdPatchResponse {
    /// Successfully updated the team
    Status200_SuccessfullyUpdatedTheTeam(models::Team),
    /// Bad request
    Status400_BadRequest(models::Error),
    /// Authentication error
    Status401_AuthenticationError(models::Error),
    /// Forbidden
    Status403_Forbidden(models::Error),
    /// Not found
    Status404_NotFound(models::Error),
    /// Server error
    Status500_ServerError(models::Error),
}

/// Teams
#[async_trait]
#[allow(clippy::ptr_arg)]
pub trait Teams<E: std::fmt::Debug + Send + Sync + 'static = ()>: super::ErrorHandler<E> {
    type Claims;

    /// List teams.
    ///
    /// AdminTeamsGet - GET /admin/teams
    async fn admin_teams_get(
        &self,

        method: &Method,
        host: &Host,
        cookies: &CookieJar,
        claims: &Self::Claims,
    ) -> Result<AdminTeamsGetResponse, E>;

    /// Create team.
    ///
    /// AdminTeamsPost - POST /admin/teams
    async fn admin_teams_post(
        &self,

        method: &Method,
        host: &Host,
        cookies: &CookieJar,
        claims: &Self::Claims,
        body: &models::NewTeam,
    ) -> Result<AdminTeamsPostResponse, E>;

    /// List team API keys.
    ///
    /// AdminTeamsTeamIdApiKeysGet - GET /admin/teams/{teamID}/api-keys
    async fn admin_teams_team_id_api_keys_get(
        &self,

        method: &Method,
        host: &Host,
        cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::AdminTeamsTeamIdApiKeysGetPathParams,
    ) -> Result<AdminTeamsTeamIdApiKeysGetResponse, E>;

    /// Delete team API key.
    ///
    /// AdminTeamsTeamIdApiKeysKeyIdDelete - DELETE /admin/teams/{teamID}/api-keys/{keyID}
    async fn admin_teams_team_id_api_keys_key_id_delete(
        &self,

        method: &Method,
        host: &Host,
        cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::AdminTeamsTeamIdApiKeysKeyIdDeletePathParams,
    ) -> Result<AdminTeamsTeamIdApiKeysKeyIdDeleteResponse, E>;

    /// Create team API key.
    ///
    /// AdminTeamsTeamIdApiKeysPost - POST /admin/teams/{teamID}/api-keys
    async fn admin_teams_team_id_api_keys_post(
        &self,

        method: &Method,
        host: &Host,
        cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::AdminTeamsTeamIdApiKeysPostPathParams,
        body: &models::NewTeamApiKey,
    ) -> Result<AdminTeamsTeamIdApiKeysPostResponse, E>;

    /// Get team.
    ///
    /// AdminTeamsTeamIdGet - GET /admin/teams/{teamID}
    async fn admin_teams_team_id_get(
        &self,

        method: &Method,
        host: &Host,
        cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::AdminTeamsTeamIdGetPathParams,
    ) -> Result<AdminTeamsTeamIdGetResponse, E>;

    /// Get team limits.
    ///
    /// AdminTeamsTeamIdLimitsGet - GET /admin/teams/{teamID}/limits
    async fn admin_teams_team_id_limits_get(
        &self,

        method: &Method,
        host: &Host,
        cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::AdminTeamsTeamIdLimitsGetPathParams,
    ) -> Result<AdminTeamsTeamIdLimitsGetResponse, E>;

    /// Replace team limits.
    ///
    /// AdminTeamsTeamIdLimitsPut - PUT /admin/teams/{teamID}/limits
    async fn admin_teams_team_id_limits_put(
        &self,

        method: &Method,
        host: &Host,
        cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::AdminTeamsTeamIdLimitsPutPathParams,
        body: &models::TeamLimits,
    ) -> Result<AdminTeamsTeamIdLimitsPutResponse, E>;

    /// Update team.
    ///
    /// AdminTeamsTeamIdPatch - PATCH /admin/teams/{teamID}
    async fn admin_teams_team_id_patch(
        &self,

        method: &Method,
        host: &Host,
        cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::AdminTeamsTeamIdPatchPathParams,
        body: &models::TeamUpdateRequest,
    ) -> Result<AdminTeamsTeamIdPatchResponse, E>;
}

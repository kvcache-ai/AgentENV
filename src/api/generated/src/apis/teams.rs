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
pub enum AdminTeamsTeamIdApiKeysApiKeyIdDeleteResponse {
    /// Team API key deleted successfully
    Status204_TeamAPIKeyDeletedSuccessfully,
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
pub enum AdminTeamsTeamIdApiKeysGetResponse {
    /// Successfully returned the team's API keys
    Status200_SuccessfullyReturnedTheTeam(Vec<models::TeamApiKey>),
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
pub enum AdminTeamsTeamIdApiKeysPostResponse {
    /// Team API key created successfully
    Status201_TeamAPIKeyCreatedSuccessfully(models::CreatedTeamApiKey),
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
pub enum UnstableAdminTeamsGetResponse {
    /// Matching teams
    Status200_MatchingTeams(models::AdminTeamList),
    /// Bad request
    Status400_BadRequest(models::Error),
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
pub enum UnstableAdminTeamsPostResponse {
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
pub enum UnstableAdminTeamsTeamIdAdminDeleteResponse {
    /// The team is no longer an admin team
    Status204_TheTeamIsNoLongerAnAdminTeam,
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
pub enum UnstableAdminTeamsTeamIdAdminPutResponse {
    /// The team is an admin team
    Status200_TheTeamIsAnAdminTeam(models::AdminTeam),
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
pub enum UnstableAdminTeamsTeamIdGetResponse {
    /// The team
    Status200_TheTeam(models::AdminTeam),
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
pub enum UnstableAdminTeamsTeamIdLimitsGetResponse {
    /// Successfully returned the team limits
    Status200_SuccessfullyReturnedTheTeamLimits(models::TeamLimitsResponse),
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
pub enum UnstableAdminTeamsTeamIdLimitsPatchResponse {
    /// Updated team limits
    Status200_UpdatedTeamLimits(models::TeamLimitsResponse),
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
pub enum UnstableAdminTeamsTeamIdPatchResponse {
    /// Updated team
    Status200_UpdatedTeam(models::AdminTeam),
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
pub enum UnstableTeamsTeamIdLimitsGetResponse {
    /// Successfully returned the team limits
    Status200_SuccessfullyReturnedTheTeamLimits(models::TeamLimitsResponse),
    /// Bad request
    Status400_BadRequest(models::Error),
    /// Authentication error
    Status401_AuthenticationError(models::Error),
    /// Forbidden
    Status403_Forbidden(models::Error),
    /// Not found
    Status404_NotFound(models::Error),
    /// Too many requests
    Status429_TooManyRequests(models::Error),
    /// Server error
    Status500_ServerError(models::Error),
}

/// Teams
#[async_trait]
#[allow(clippy::ptr_arg)]
pub trait Teams<E: std::fmt::Debug + Send + Sync + 'static = ()>: super::ErrorHandler<E> {
    type Claims;

    /// Delete team API key as admin.
    ///
    /// AdminTeamsTeamIdApiKeysApiKeyIdDelete - DELETE /admin/teams/{teamID}/api-keys/{apiKeyID}
    async fn admin_teams_team_id_api_keys_api_key_id_delete(
        &self,

        method: &Method,
        host: &Host,
        cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::AdminTeamsTeamIdApiKeysApiKeyIdDeletePathParams,
    ) -> Result<AdminTeamsTeamIdApiKeysApiKeyIdDeleteResponse, E>;

    /// List team API keys as admin.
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

    /// Create team API key as admin.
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

    /// List teams.
    ///
    /// UnstableAdminTeamsGet - GET /unstable/admin/teams
    async fn unstable_admin_teams_get(
        &self,

        method: &Method,
        host: &Host,
        cookies: &CookieJar,
        claims: &Self::Claims,
        query_params: &models::UnstableAdminTeamsGetQueryParams,
    ) -> Result<UnstableAdminTeamsGetResponse, E>;

    /// Create team.
    ///
    /// UnstableAdminTeamsPost - POST /unstable/admin/teams
    async fn unstable_admin_teams_post(
        &self,

        method: &Method,
        host: &Host,
        cookies: &CookieJar,
        claims: &Self::Claims,
        body: &models::NewTeam,
    ) -> Result<UnstableAdminTeamsPostResponse, E>;

    /// Demote an admin team.
    ///
    /// UnstableAdminTeamsTeamIdAdminDelete - DELETE /unstable/admin/teams/{teamID}/admin
    async fn unstable_admin_teams_team_id_admin_delete(
        &self,

        method: &Method,
        host: &Host,
        cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::UnstableAdminTeamsTeamIdAdminDeletePathParams,
    ) -> Result<UnstableAdminTeamsTeamIdAdminDeleteResponse, E>;

    /// Promote a team to an admin team.
    ///
    /// UnstableAdminTeamsTeamIdAdminPut - PUT /unstable/admin/teams/{teamID}/admin
    async fn unstable_admin_teams_team_id_admin_put(
        &self,

        method: &Method,
        host: &Host,
        cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::UnstableAdminTeamsTeamIdAdminPutPathParams,
    ) -> Result<UnstableAdminTeamsTeamIdAdminPutResponse, E>;

    /// Team as admin.
    ///
    /// UnstableAdminTeamsTeamIdGet - GET /unstable/admin/teams/{teamID}
    async fn unstable_admin_teams_team_id_get(
        &self,

        method: &Method,
        host: &Host,
        cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::UnstableAdminTeamsTeamIdGetPathParams,
    ) -> Result<UnstableAdminTeamsTeamIdGetResponse, E>;

    /// Team limits as admin.
    ///
    /// UnstableAdminTeamsTeamIdLimitsGet - GET /unstable/admin/teams/{teamID}/limits
    async fn unstable_admin_teams_team_id_limits_get(
        &self,

        method: &Method,
        host: &Host,
        cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::UnstableAdminTeamsTeamIdLimitsGetPathParams,
    ) -> Result<UnstableAdminTeamsTeamIdLimitsGetResponse, E>;

    /// Update team limits.
    ///
    /// UnstableAdminTeamsTeamIdLimitsPatch - PATCH /unstable/admin/teams/{teamID}/limits
    async fn unstable_admin_teams_team_id_limits_patch(
        &self,

        method: &Method,
        host: &Host,
        cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::UnstableAdminTeamsTeamIdLimitsPatchPathParams,
        body: &models::TeamLimitsPatch,
    ) -> Result<UnstableAdminTeamsTeamIdLimitsPatchResponse, E>;

    /// Update team name or email.
    ///
    /// UnstableAdminTeamsTeamIdPatch - PATCH /unstable/admin/teams/{teamID}
    async fn unstable_admin_teams_team_id_patch(
        &self,

        method: &Method,
        host: &Host,
        cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::UnstableAdminTeamsTeamIdPatchPathParams,
        body: &models::TeamPatch,
    ) -> Result<UnstableAdminTeamsTeamIdPatchResponse, E>;

    /// Team limits.
    ///
    /// UnstableTeamsTeamIdLimitsGet - GET /unstable/teams/{teamID}/limits
    async fn unstable_teams_team_id_limits_get(
        &self,

        method: &Method,
        host: &Host,
        cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::UnstableTeamsTeamIdLimitsGetPathParams,
    ) -> Result<UnstableTeamsTeamIdLimitsGetResponse, E>;
}

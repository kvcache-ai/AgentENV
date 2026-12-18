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
pub enum ApiKeysPostResponse {
    /// Team API key created successfully
    Status201_TeamAPIKeyCreatedSuccessfully(models::CreatedTeamApiKey),
    /// Bad request
    Status400_BadRequest(models::Error),
    /// Authentication error
    Status401_AuthenticationError(models::Error),
    /// Forbidden
    Status403_Forbidden(models::Error),
    /// Too many requests
    Status429_TooManyRequests {
        body: models::Error,
        retry_after: Option<u32>,
    },
    /// Server error
    Status500_ServerError(models::Error),
}

/// ApiKeys
#[async_trait]
#[allow(clippy::ptr_arg)]
pub trait ApiKeys<E: std::fmt::Debug + Send + Sync + 'static = ()>: super::ErrorHandler<E> {
    type Claims;

    /// Create team API key.
    ///
    /// ApiKeysPost - POST /api-keys
    async fn api_keys_post(
        &self,

        method: &Method,
        host: &Host,
        cookies: &CookieJar,
        claims: &Self::Claims,
        body: &models::NewTeamApiKey,
    ) -> Result<ApiKeysPostResponse, E>;
}

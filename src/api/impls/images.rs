use async_trait::async_trait;
use axum_extra::extract::CookieJar;
use headers::Host;
use http::Method;
use tracing::warn;

use agentenv_http_server::apis::images::*;
use agentenv_http_server::models;

use crate::image::{ImageError, PulledPublication, IMAGE_TAG_PREFIX};

use super::error::ApiError;
use super::ApiImpl;

#[async_trait]
impl Images<()> for ApiImpl {
    type Claims = super::Claims;

    async fn images_post(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        claims: &Self::Claims,
        body: &models::ImagePullRequest,
    ) -> Result<ImagesPostResponse, ()> {
        let (tag, publication) = match self
            .image_resolver
            .pull_and_publish(claims.team.id, &body.image)
            .await
        {
            Ok(published) => published,
            Err(error @ ImageError::NotFound { .. }) => {
                return Ok(ImagesPostResponse::Status404_NotFound(
                    ApiError::not_found(error.to_string()).into_model(),
                ));
            }
            Err(error) if error.is_user_error() => {
                return Ok(ImagesPostResponse::Status400_BadRequest(
                    ApiError::bad_request(error.to_string()).into_model(),
                ));
            }
            Err(error) => {
                warn!(error = %format_args!("{error:#}"), image = %body.image, "failed to pull and publish image");
                return Ok(ImagesPostResponse::Status500_ServerError(
                    ApiError::internal(format!(
                        "pull and publish image '{}': {error:#}",
                        body.image
                    ))
                    .into_model(),
                ));
            }
        };
        let image = format!("{IMAGE_TAG_PREFIX}{tag}");
        Ok(match publication {
            PulledPublication::Published(digest) | PulledPublication::Unchanged(digest) => {
                ImagesPostResponse::Status200_SuccessfullyPublishedTheImage(
                    models::PulledImage::new(image, digest),
                )
            }
            PulledPublication::OtherArchitecture(architecture) => {
                ImagesPostResponse::Status409_Conflict(
                    ApiError::conflict(format!(
                        "{image} points to an image for {architecture}; it was left unchanged"
                    ))
                    .into_model(),
                )
            }
        })
    }
}

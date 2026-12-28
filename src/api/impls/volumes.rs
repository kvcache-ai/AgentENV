use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use async_trait::async_trait;
use axum_extra::extract::CookieJar;
use headers::Host;
use http::Method;

use agentenv_http_server::apis::volumes::*;
use agentenv_http_server::models;

use crate::sandbox::{normalize_mount_path, ExtraDrive};
use crate::types::Scope;
use crate::volume::{
    VolumeError, VolumeFilesystem, VolumeManager, VolumeMode, VolumeRecord, VolumeStatus,
    DEFAULT_VOLUME_PAGE_SIZE, DEFAULT_VOLUME_SIZE_MB,
};

use super::error::ApiError;
use super::ApiImpl;

/// Reserves the volumes `mounts` names, resolving names within `scope`'s team.
pub(super) async fn resolve_volume_mounts(
    manager: &VolumeManager,
    scope: Scope,
    mounts: &HashMap<String, String>,
    owner: &str,
    expected_filesystem: VolumeFilesystem,
) -> Result<(Vec<ExtraDrive>, HashMap<String, String>), ApiError> {
    let mut reserved = Vec::with_capacity(mounts.len());
    let result = resolve_volume_mounts_inner(
        manager,
        scope,
        mounts,
        owner,
        expected_filesystem,
        &mut reserved,
    )
    .await;
    if result.is_err() {
        if let Err(error) = manager.release_for(owner, &reserved).await {
            tracing::warn!(%owner, %error, "failed to clean up volume reservations after mount resolution failed");
        }
    }
    result
}

async fn resolve_volume_mounts_inner(
    manager: &VolumeManager,
    scope: Scope,
    mounts: &HashMap<String, String>,
    owner: &str,
    expected_filesystem: VolumeFilesystem,
    reserved: &mut Vec<String>,
) -> Result<(Vec<ExtraDrive>, HashMap<String, String>), ApiError> {
    let mut drives = Vec::with_capacity(mounts.len());
    let limits = manager.limits();
    if mounts.len() > limits.max_mounts {
        return Err(ApiError::from(VolumeError::TooManyMountedVolumes {
            max_count: limits.max_mounts,
        }));
    }
    let mut volume_ids = HashSet::with_capacity(mounts.len());
    let mut normalized_mounts = HashMap::with_capacity(mounts.len());

    let mut mounts = mounts.iter().collect::<Vec<_>>();
    mounts.sort_unstable_by_key(|(mount_path, _)| *mount_path);
    for (mount_path, reference) in mounts {
        let mount_path = normalize_mount_path(PathBuf::from(mount_path))
            .map_err(|error| ApiError::bad_request(error.to_string()))?;
        if normalized_mounts.keys().any(|existing| {
            let existing = PathBuf::from(existing);
            existing.starts_with(&mount_path) || mount_path.starts_with(existing)
        }) {
            return Err(ApiError::bad_request(format!(
                "volume mount path overlaps another mount: {}",
                mount_path.display()
            )));
        }
        // An exclusive reservation clears the NTFS clean-detach marker.
        // Check the immutable filesystem first, then reserve the resolved ID.
        let volume = manager
            .get(scope, reference)
            .await
            .map_err(ApiError::from)?;
        if volume.filesystem != expected_filesystem {
            return Err(ApiError::from(VolumeError::FilesystemMismatch));
        }
        if !volume_ids.insert(volume.id.clone()) {
            return Err(ApiError::bad_request(format!(
                "volume {} is mounted more than once",
                volume.id
            )));
        }
        if volume.size_mb > limits.max_size_mb {
            return Err(ApiError::from(VolumeError::SizeLimitExceeded {
                max_size_mb: limits.max_size_mb,
            }));
        }

        let volume = manager
            .reserve(scope, &volume.id, owner)
            .await
            .map_err(ApiError::from)?;
        reserved.push(volume.id.clone());
        let normalized_path = mount_path.to_string_lossy().into_owned();
        let drive = manager
            .prepare_mount_drive(&volume, mount_path)
            .await
            .map_err(ApiError::from)?;
        drives.push(drive);
        normalized_mounts.insert(normalized_path, volume.id);
    }

    Ok((drives, normalized_mounts))
}

fn volume_to_model(record: VolumeRecord) -> models::Volume {
    let status = match record.status {
        VolumeStatus::Ready => "ready",
        VolumeStatus::Uploading => "uploading",
        VolumeStatus::Failed => "failed",
    }
    .to_string();
    let mode = match record.mode {
        VolumeMode::ReadOnly => "ro".to_owned(),
        VolumeMode::Exclusive => "exclusive".to_owned(),
    };
    models::Volume {
        volume_id: record.id,
        name: record.name,
        mode,
        size_mb: record.size_mb,
        status,
    }
}

#[async_trait]
impl Volumes<()> for ApiImpl {
    type Claims = super::Claims;

    async fn volumes_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        claims: &Self::Claims,
        query_params: &models::VolumesGetQueryParams,
    ) -> Result<VolumesGetResponse, ()> {
        match self
            .volume_manager
            .list_page(
                claims.scope(),
                query_params.next_token.as_deref(),
                query_params
                    .limit
                    .map(|limit| limit as usize)
                    .unwrap_or(DEFAULT_VOLUME_PAGE_SIZE),
            )
            .await
        {
            Ok((records, next_token)) => Ok(
                VolumesGetResponse::Status200_SuccessfullyListedTeamVolumes {
                    body: records.into_iter().map(volume_to_model).collect(),
                    x_next_token: next_token,
                },
            ),
            Err(error @ (VolumeError::InvalidNextToken | VolumeError::InvalidPageLimit)) => Ok(
                VolumesGetResponse::Status400_BadRequest(ApiError::from(error).into_model()),
            ),
            Err(error) => Ok(VolumesGetResponse::Status500_ServerError(
                ApiError::from(error).into_server_error_model(),
            )),
        }
    }

    async fn volumes_windows_post(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        claims: &Self::Claims,
        body: &models::NewWindowsVolume,
    ) -> Result<VolumesWindowsPostResponse, ()> {
        use VolumesWindowsPostResponse::*;
        let mode = match body.mode.as_str() {
            "exclusive" => VolumeMode::Exclusive,
            "ro" => VolumeMode::ReadOnly,
            _ => {
                return Ok(Status400_BadRequest(
                    ApiError::bad_request("volume mode must be exclusive or ro").into_model(),
                ))
            }
        };
        let result = self
            .volume_manager
            .create_ntfs(
                claims.team.id,
                body.name.clone(),
                mode,
                body.from_volume.clone(),
                body.size_mb,
            )
            .await
            .map_err(ApiError::from);
        Ok(match result {
            Ok(volume) => Status201_SuccessfullyCreatedANewNTFSTeamVolume(volume_to_model(volume)),
            Err(e @ ApiError::BadRequest(_)) => Status400_BadRequest(e.into_model()),
            Err(e @ ApiError::NotFound(_)) => Status404_NotFound(e.into_model()),
            Err(e @ ApiError::Conflict(_)) => Status409_Conflict(e.into_model()),
            Err(e) => Status500_ServerError(e.into_server_error_model()),
        })
    }

    async fn volumes_post(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        claims: &Self::Claims,
        body: &models::NewVolume,
    ) -> Result<VolumesPostResponse, ()> {
        let mode = match body.mode.as_deref() {
            None | Some("exclusive") => VolumeMode::Exclusive,
            Some("ro") => VolumeMode::ReadOnly,
            Some(mode) => {
                return Ok(VolumesPostResponse::Status400_BadRequest(
                    ApiError::bad_request(format!("unsupported volume mode: {mode}")).into_model(),
                ))
            }
        };
        if body.from_volume.is_some() && body.image.is_some() {
            return Ok(VolumesPostResponse::Status400_BadRequest(
                ApiError::from(VolumeError::MultipleSources).into_model(),
            ));
        }
        let resolved_image = match (body.from_volume.is_none(), body.image.as_deref()) {
            (true, Some(image)) => match self.image_resolver.resolve(claims.team.id, image).await {
                Ok(resolved) => Some(resolved.overlaybd_config_path),
                Err(error) => {
                    let message = format!("resolve volume image: {error:#}");
                    return Ok(if error.is_user_error() {
                        VolumesPostResponse::Status400_BadRequest(
                            ApiError::bad_request(message).into_model(),
                        )
                    } else {
                        VolumesPostResponse::Status500_ServerError(
                            ApiError::internal(message).into_model(),
                        )
                    });
                }
            },
            _ => None,
        };

        match self
            .volume_manager
            .create(
                claims.team.id,
                body.name.clone(),
                mode,
                body.from_volume.clone(),
                resolved_image,
                body.size_mb.unwrap_or(DEFAULT_VOLUME_SIZE_MB),
            )
            .await
            .map_err(ApiError::from)
        {
            Ok(record) => Ok(
                VolumesPostResponse::Status201_SuccessfullyCreatedANewTeamVolume(volume_to_model(
                    record,
                )),
            ),
            Err(error) => Ok(match error {
                ApiError::BadRequest(_) => {
                    VolumesPostResponse::Status400_BadRequest(error.into_model())
                }
                ApiError::Conflict(_) => {
                    VolumesPostResponse::Status409_Conflict(error.into_model())
                }
                other => {
                    VolumesPostResponse::Status500_ServerError(other.into_server_error_model())
                }
            }),
        }
    }

    async fn volumes_volume_id_delete(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::VolumesVolumeIdDeletePathParams,
    ) -> Result<VolumesVolumeIdDeleteResponse, ()> {
        match self
            .volume_manager
            .delete(claims.scope(), &path_params.volume_id)
            .await
            .map_err(ApiError::from)
        {
            Ok(()) => Ok(VolumesVolumeIdDeleteResponse::Status204_SuccessfullyDeletedATeamVolume),
            Err(error) => Ok(match error {
                ApiError::NotFound(_) => {
                    VolumesVolumeIdDeleteResponse::Status404_NotFound(error.into_model())
                }
                ApiError::Conflict(_) => {
                    VolumesVolumeIdDeleteResponse::Status409_Conflict(error.into_model())
                }
                other => VolumesVolumeIdDeleteResponse::Status500_ServerError(
                    other.into_server_error_model(),
                ),
            }),
        }
    }

    async fn volumes_volume_id_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::VolumesVolumeIdGetPathParams,
    ) -> Result<VolumesVolumeIdGetResponse, ()> {
        match self
            .volume_manager
            .get(claims.scope(), &path_params.volume_id)
            .await
            .map_err(ApiError::from)
        {
            Ok(record) => Ok(
                VolumesVolumeIdGetResponse::Status200_SuccessfullyRetrievedATeamVolume(
                    volume_to_model(record),
                ),
            ),
            Err(error) => Ok(match error {
                ApiError::NotFound(_) => {
                    VolumesVolumeIdGetResponse::Status404_NotFound(error.into_model())
                }
                other => VolumesVolumeIdGetResponse::Status500_ServerError(
                    other.into_server_error_model(),
                ),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::impls::template::tests::{test_api, test_api_without_template};
    use crate::volume::VolumeLimits;

    #[tokio::test]
    async fn volume_create_with_from_volume_and_image_returns_400() -> anyhow::Result<()> {
        let (_root, api) = test_api_without_template(VolumeLimits::default()).await?;

        let body = models::NewVolume {
            name: "child".to_string(),
            size_mb: Some(1024),
            mode: Some("exclusive".to_string()),
            from_volume: Some("vol_0123456789abcdef0123456789abcdef".to_string()),
            image: Some("bogus-image-reference".to_string()),
        };
        let response = api
            .volumes_post(
                &Method::POST,
                &Host::from(http::uri::Authority::from_static("localhost")),
                &CookieJar::new(),
                &super::super::Claims::admin(),
                &body,
            )
            .await
            .expect("handler should not fail");

        match response {
            VolumesPostResponse::Status400_BadRequest(error) => {
                assert_eq!(error.code, 400);
                assert_eq!(error.message, VolumeError::MultipleSources.to_string());
            }
            response => panic!(
                "expected 400 MultipleSources when both fromVolume and image are set, got: {response:?}"
            ),
        }
        Ok(())
    }

    #[tokio::test]
    async fn volume_create_with_from_volume_only_succeeds() -> anyhow::Result<()> {
        let (_root, api, _template) = test_api(VolumeLimits::default()).await?;
        let parent = api
            .volume_manager
            .create(
                crate::types::DEFAULT_TEAM_ID,
                "parent".to_owned(),
                VolumeMode::Exclusive,
                None,
                None,
                1024,
            )
            .await?;

        let body = models::NewVolume {
            name: "child".to_string(),
            size_mb: Some(1024),
            mode: Some("exclusive".to_string()),
            from_volume: Some(parent.id.clone()),
            image: None,
        };
        let response = api
            .volumes_post(
                &Method::POST,
                &Host::from(http::uri::Authority::from_static("localhost")),
                &CookieJar::new(),
                &super::super::Claims::admin(),
                &body,
            )
            .await
            .expect("handler should not fail");

        assert!(
            matches!(
                response,
                VolumesPostResponse::Status201_SuccessfullyCreatedANewTeamVolume(_)
            ),
            "expected 201 for fromVolume-only request, got: {response:?}"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn disconnected_client_does_not_leak_volume_lease() -> anyhow::Result<()> {
        use crate::layer::{LayerRef, ManagedLayerRef};
        use crate::repository::{BlobKey, BlobLocation, Repository, RepositoryResult};
        use crate::snapshot::{
            mock::write_mock_built_artifacts, SnapshotAlias, SnapshotConfig, SnapshotId,
        };
        use axum::body::Body;
        use http::{Request, StatusCode};
        use std::sync::{Arc, Mutex as StdMutex};
        use std::time::Duration;
        use tokio::io::AsyncWriteExt;
        use tower::ServiceExt;

        struct BlockingLocateRepo {
            inner: Arc<dyn Repository>,
            hit: StdMutex<Option<tokio::sync::oneshot::Sender<()>>>,
            release: StdMutex<Option<tokio::sync::oneshot::Receiver<()>>>,
        }

        #[async_trait::async_trait]
        impl Repository for BlockingLocateRepo {
            fn locate_blob(&self, key: &BlobKey) -> RepositoryResult<BlobLocation> {
                if matches!(key, BlobKey::Layer(_)) {
                    if let Some(tx) = self.hit.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    if let Some(rx) = self.release.lock().unwrap().take() {
                        let _ = tokio::task::block_in_place(|| rx.blocking_recv());
                    }
                }
                self.inner.locate_blob(key)
            }
        }

        let (root, mut api, _) = test_api(VolumeLimits::default()).await?;
        let (_, _, mut manifest) =
            write_mock_built_artifacts(&root.path().join("disconnect-artifacts"))?;
        manifest.volume_drive_slots = 4;
        let record = api
            .snapshot_manager
            .publish(
                crate::types::DEFAULT_TEAM_ID,
                SnapshotId::generate(),
                Some(SnapshotAlias::parse("disconnect-template")?),
                SnapshotConfig::mock(),
                manifest,
                None,
            )
            .await?;

        let (hit_tx, hit_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let blocking_repo: Arc<dyn Repository> = Arc::new(BlockingLocateRepo {
            inner: api.snapshot_manager.repository(),
            hit: StdMutex::new(Some(hit_tx)),
            release: StdMutex::new(Some(release_rx)),
        });
        api.volume_manager = Arc::new(VolumeManager::open_with_metadata_and_limits(
            root.path().join("volumes-disconnect"),
            blocking_repo,
            api.meta().clone(),
            VolumeLimits::default(),
        ));

        let volume = api
            .volume_manager
            .create_from_snapshot(crate::volume::SnapshotVolumeSpec {
                team_id: crate::types::DEFAULT_TEAM_ID,
                name: "disconnect-exclusive".into(),
                mode: VolumeMode::Exclusive,
                size_mb: 1024,
                backing_layers: vec![LayerRef::Managed(ManagedLayerRef {
                    digest: crate::digest::sha256_digest(b"exclusive-volume-disconnect-test"),
                    size: 4096,
                    uuid: None,
                })],
                owner: None,
                filesystem: VolumeFilesystem::Ext4,
            })
            .await?;

        let app = crate::api::server::new(Arc::new(api.clone()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let body = serde_json::json!({
            "templateID": record.id.to_string(),
            "volumeMounts": [{ "name": volume.id, "path": "/mnt/data" }]
        })
        .to_string();
        let raw_req = format!(
            "POST /sandboxes HTTP/1.1\r\nHost: {addr}\r\nX-API-Key: build-cleanup-test-api-key-0123456789\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        let mut stream = tokio::net::TcpStream::connect(addr).await?;
        stream.write_all(raw_req.as_bytes()).await?;
        stream.flush().await?;

        tokio::time::timeout(Duration::from_secs(5), hit_rx).await??;
        let owner = api
            .volume_manager
            .get(crate::types::Scope::DEFAULT_TEAM, &volume.id)
            .await?
            .reserved_by_sandbox_id
            .expect("volume should be reserved by the launching sandbox");
        assert!(crate::types::SandboxId::parse_str(&owner).is_ok());

        drop(stream);
        tokio::time::sleep(Duration::from_millis(50)).await;
        let _ = release_tx.send(());

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while api
            .volume_manager
            .get(crate::types::Scope::DEFAULT_TEAM, &volume.id)
            .await?
            .reserved_by_sandbox_id
            .is_some()
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "volume lease leaked"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let app = crate::api::server::new(Arc::new(api));
        let delete_resp = app
            .oneshot(
                Request::builder()
                    .method(Method::DELETE)
                    .uri(format!("/volumes/{}", volume.id))
                    .header("host", "localhost")
                    .header("x-api-key", "build-cleanup-test-api-key-0123456789")
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(delete_resp.status(), StatusCode::NO_CONTENT);
        server_task.abort();
        Ok(())
    }
}

use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use axum_extra::extract::CookieJar;
use headers::Host;
use http::Method;

use agentenv_http_server::apis::snapshots::*;
use agentenv_http_server::models;

use crate::repository::RepositoryError;
use crate::snapshot::{
    SnapshotEntry, SnapshotId, SnapshotListCursor, SnapshotListFilter, SnapshotManager,
    SnapshotPlacement, SnapshotSource, SnapshotSourceKind,
};

use super::error::ApiError;
use super::pagination::{Paginated, PaginationCursor};
use super::ApiImpl;

pub(super) fn snapshot_info_from_entry(entry: SnapshotEntry) -> models::SnapshotInfo {
    let names = entry
        .alias
        .map(|alias| vec![alias.to_string()])
        .unwrap_or_default();
    models::SnapshotInfo {
        snapshot_id: entry.id.to_string(),
        names,
        created_at: chrono::DateTime::<chrono::Utc>::from(system_time_from_unix_ms(
            entry.created_at_unix_ms,
        )),
        updated_at: chrono::DateTime::<chrono::Utc>::from(system_time_from_unix_ms(
            entry.updated_at_unix_ms,
        )),
        snapshot_type: entry.placement.map(|placement| match placement {
            SnapshotPlacement::Local => models::SnapshotType::Local,
            SnapshotPlacement::Distributed => models::SnapshotType::Distributed,
        }),
        // The directory entry does not hold this map. Only the lookup of one
        // Distributed snapshot returns it, from `source_sandbox_metadata`.
        source_sandbox_metadata: None,
    }
}

/// Reads the user metadata that a Distributed snapshot saved from its source
/// sandbox at capture time.
///
/// The snapshot directory does not hold this map, so this reads the snapshot's
/// stored content from the repository. The content of a Local snapshot stays
/// in the process that captured it, so the result for one is `None`.
async fn source_sandbox_metadata(
    manager: &SnapshotManager,
    entry: &SnapshotEntry,
) -> anyhow::Result<Option<HashMap<String, String>>> {
    if entry.placement != Some(SnapshotPlacement::Distributed) {
        return Ok(None);
    }
    let record = manager.assemble_entries(vec![entry.clone()]).await?.pop();
    Ok(record.and_then(|record| match record.config.source {
        SnapshotSource::Sandbox {
            source_sandbox_metadata,
            ..
        } => source_sandbox_metadata,
        SnapshotSource::Template => None,
    }))
}

fn system_time_from_unix_ms(unix_ms: i64) -> SystemTime {
    if unix_ms >= 0 {
        UNIX_EPOCH + Duration::from_millis(unix_ms as u64)
    } else {
        UNIX_EPOCH - Duration::from_millis(unix_ms.unsigned_abs())
    }
}

pub(super) fn parse_descending_snapshot_cursor(
    token: Option<&str>,
) -> Result<Option<SnapshotListCursor>, ApiError> {
    let Some(token) = token else {
        return Ok(None);
    };
    let cursor = PaginationCursor::<SnapshotId>::parse(token)
        .map_err(|err| ApiError::bad_request(format!("invalid next token: {err}")))?;
    if !cursor.is_descending() {
        return Err(ApiError::bad_request(
            "next token was issued for a different sort order",
        ));
    }
    let dt = chrono::DateTime::<chrono::Utc>::from(cursor.time());
    let ms = dt.timestamp_millis();
    if dt.timestamp_subsec_nanos() % 1_000_000 == 0 {
        Ok(Some(SnapshotListCursor {
            created_at_unix_ms: ms,
            snapshot_id: cursor.value().clone(),
        }))
    } else {
        Ok(ms.checked_add(1).map(|next_ms| SnapshotListCursor {
            created_at_unix_ms: next_ms,
            snapshot_id: SnapshotId::max(),
        }))
    }
}

pub(super) async fn paginate_snapshot_metadata(
    manager: &SnapshotManager,
    mut filter: SnapshotListFilter,
    cursor: Option<SnapshotListCursor>,
    limit: Option<u32>,
) -> anyhow::Result<Paginated<SnapshotEntry>> {
    if matches!(limit, Some(0)) {
        return Ok(Paginated {
            items: Vec::new(),
            next_token: None,
        });
    }
    filter.cursor = cursor;
    filter.limit = limit.and_then(|value| value.checked_add(1));
    let items = manager.list_metadata(filter).await?;
    Ok(snapshot_page(items, limit, |entry| {
        (entry.created_at_unix_ms, &entry.id)
    }))
}

pub(super) fn snapshot_page<T>(
    mut items: Vec<T>,
    limit: Option<u32>,
    key: impl Fn(&T) -> (i64, &SnapshotId),
) -> Paginated<T> {
    let next_token = match limit.and_then(|value| usize::try_from(value).ok()) {
        Some(limit) if items.len() > limit => {
            items.truncate(limit);
            items.last().map(|entry| {
                let (created_at, id) = key(entry);
                PaginationCursor::new_descending(system_time_from_unix_ms(created_at), id.clone())
                    .encode()
            })
        }
        _ => None,
    };
    Paginated { items, next_token }
}

#[async_trait]
impl Snapshots<()> for ApiImpl {
    type Claims = super::Claims;

    async fn snapshots_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        query_params: &models::SnapshotsGetQueryParams,
    ) -> Result<SnapshotsGetResponse, ()> {
        let cursor = match parse_descending_snapshot_cursor(query_params.next_token.as_deref()) {
            Ok(cursor) => cursor,
            Err(error) => {
                return Ok(SnapshotsGetResponse::Status400_BadRequest(
                    error.into_model(),
                ));
            }
        };

        let server_error = |err: &anyhow::Error| match ApiError::from_reusable_snapshot_manager(err)
        {
            error @ ApiError::ServiceUnavailable(_) => {
                SnapshotsGetResponse::Status503_ServiceUnavailable(error.into_model())
            }
            error => SnapshotsGetResponse::Status500_ServerError(error.into_server_error_model()),
        };

        let snapshot_name_filter = query_params.name.as_deref().map(|value| {
            let unqualified = value.rsplit_once('/').map_or(value, |(_, name)| name);
            unqualified
                .split_once(':')
                .map_or(unqualified, |(name, _)| name)
                .to_owned()
        });
        let page = match paginate_snapshot_metadata(
            &self.snapshot_manager,
            SnapshotListFilter::sandbox_snapshots(
                query_params.sandbox_id.clone(),
                snapshot_name_filter,
            ),
            cursor,
            query_params.limit,
        )
        .await
        {
            Ok(page) => page,
            Err(err) => return Ok(server_error(&err)),
        };

        Ok(
            SnapshotsGetResponse::Status200_SuccessfullyReturnedSnapshots {
                body: page
                    .items
                    .into_iter()
                    .map(snapshot_info_from_entry)
                    .collect(),
                x_next_token: page.next_token,
            },
        )
    }

    async fn snapshots_snapshot_id_delete(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::SnapshotsSnapshotIdDeletePathParams,
        // The type hint only guides upstream request routing; the API
        // semantics do not depend on it.
        _query_params: &models::SnapshotsSnapshotIdDeleteQueryParams,
    ) -> Result<SnapshotsSnapshotIdDeleteResponse, ()> {
        // Mirror the scoping of the get/list endpoints: only sandbox-sourced
        // snapshots are exposed here. Template records must be deleted through
        // the template APIs instead.
        let server_error = |err: &anyhow::Error| match ApiError::from_reusable_snapshot_manager(err)
        {
            error @ ApiError::ServiceUnavailable(_) => {
                SnapshotsSnapshotIdDeleteResponse::Status503_ServiceUnavailable(error.into_model())
            }
            error => SnapshotsSnapshotIdDeleteResponse::Status500_ServerError(
                error.into_server_error_model(),
            ),
        };
        let entry = match self
            .snapshot_manager
            .get_metadata(&path_params.snapshot_id)
            .await
        {
            Ok(Some(entry)) if entry.source_kind == SnapshotSourceKind::Sandbox => entry,
            Ok(_) => {
                return Ok(SnapshotsSnapshotIdDeleteResponse::Status404_NotFound(
                    ApiError::not_found(format!(
                        "snapshot '{}' not found",
                        path_params.snapshot_id
                    ))
                    .into_model(),
                ))
            }
            Err(err) => return Ok(server_error(&err)),
        };

        match self.snapshot_manager.delete_id(entry.id).await {
            Ok(()) => {
                Ok(SnapshotsSnapshotIdDeleteResponse::Status204_TheSnapshotWasDeletedSuccessfully)
            }
            Err(err) => Ok(server_error(&err)),
        }
    }

    async fn snapshots_snapshot_id_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::SnapshotsSnapshotIdGetPathParams,
    ) -> Result<SnapshotsSnapshotIdGetResponse, ()> {
        let server_error = |err: &anyhow::Error| match ApiError::from_reusable_snapshot_manager(err)
        {
            error @ ApiError::BadRequest(_) => {
                SnapshotsSnapshotIdGetResponse::Status400_BadRequest(error.into_model())
            }
            error @ ApiError::ServiceUnavailable(_) => {
                SnapshotsSnapshotIdGetResponse::Status503_ServiceUnavailable(error.into_model())
            }
            error => SnapshotsSnapshotIdGetResponse::Status500_ServerError(
                error.into_server_error_model(),
            ),
        };
        match self
            .snapshot_manager
            .get_metadata(&path_params.snapshot_id)
            .await
        {
            // Scope this endpoint to sandbox-sourced snapshots so it stays
            // consistent with the list API, which only exposes
            // `SnapshotSourceKind::Sandbox` records. Template records are
            // surfaced through the template APIs instead.
            Ok(Some(entry)) if entry.source_kind == SnapshotSourceKind::Sandbox => {
                // A failed read fails the lookup. Leaving the map out would
                // tell the caller that the snapshot saved no metadata.
                let source_sandbox_metadata =
                    match source_sandbox_metadata(&self.snapshot_manager, &entry).await {
                        Ok(metadata) => metadata,
                        Err(err) => return Ok(server_error(&err)),
                    };
                Ok(
                    SnapshotsSnapshotIdGetResponse::Status200_SuccessfullyReturnedTheSnapshot(
                        models::SnapshotInfo {
                            source_sandbox_metadata,
                            ..snapshot_info_from_entry(entry)
                        },
                    ),
                )
            }
            Ok(_) => Ok(SnapshotsSnapshotIdGetResponse::Status404_NotFound(
                ApiError::not_found(format!("snapshot '{}' not found", path_params.snapshot_id))
                    .into_model(),
            )),
            Err(err) => Ok(server_error(&err)),
        }
    }

    async fn snapshots_snapshot_id_promote_post(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::SnapshotsSnapshotIdPromotePostPathParams,
    ) -> Result<SnapshotsSnapshotIdPromotePostResponse, ()> {
        match self
            .snapshot_manager
            .promote(&path_params.snapshot_id)
            .await
        {
            Ok(Some(entry)) => Ok(
                SnapshotsSnapshotIdPromotePostResponse::Status200_SnapshotIsAvailableAsDistributed(
                    snapshot_info_from_entry(entry),
                ),
            ),
            Ok(None) => Ok(SnapshotsSnapshotIdPromotePostResponse::Status404_NotFound(
                ApiError::not_found(format!("snapshot '{}' not found", path_params.snapshot_id))
                    .into_model(),
            )),
            Err(error) => {
                let error = match error {
                    RepositoryError::InvalidRequest { .. } => ApiError::conflict(error.to_string()),
                    _ => ApiError::from_reusable_repository(&error),
                };
                Ok(match error {
                    ApiError::NotFound(_) => {
                        SnapshotsSnapshotIdPromotePostResponse::Status404_NotFound(
                            error.into_model(),
                        )
                    }
                    ApiError::Conflict(_) => {
                        SnapshotsSnapshotIdPromotePostResponse::Status409_Conflict(
                            error.into_model(),
                        )
                    }
                    ApiError::ServiceUnavailable(_) => {
                        SnapshotsSnapshotIdPromotePostResponse::Status503_ServiceUnavailable(
                            error.into_model(),
                        )
                    }
                    other => SnapshotsSnapshotIdPromotePostResponse::Status500_ServerError(
                        other.into_server_error_model(),
                    ),
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot::{SnapshotAlias, SnapshotState};

    #[test]
    fn snapshot_info_maps_directory_entry_uniformly() {
        let id = SnapshotId::generate();
        let entry = SnapshotEntry {
            id: id.clone(),
            source_kind: SnapshotSourceKind::Sandbox,
            alias: Some(SnapshotAlias::parse("checkpoint").unwrap()),
            state: SnapshotState::Active,
            placement: Some(SnapshotPlacement::Distributed),
            owner_node_id: None,
            source_sandbox_id: Some("sbx-1".into()),
            created_at_unix_ms: 1_700_000_000_000,
            updated_at_unix_ms: 1_700_000_000_500,
        };

        let info = snapshot_info_from_entry(entry);

        assert_eq!(info.snapshot_id, id.to_string());
        assert_eq!(info.names, vec!["checkpoint".to_string()]);
        assert_eq!(info.snapshot_type, Some(models::SnapshotType::Distributed));
        let serialized = serde_json::to_value(&info).expect("serialize SnapshotInfo");
        assert!(serialized.get("imageRef").is_none());
        assert!(serialized.get("cpuCount").is_none());
        assert!(serialized.get("sourceSandboxMetadata").is_none());
    }

    fn sandbox_snapshot_config(
        source_sandbox_metadata: Option<serde_json::Value>,
    ) -> crate::snapshot::SnapshotConfig {
        crate::snapshot::SnapshotConfig {
            source: SnapshotSource::Sandbox {
                source_sandbox_id: "source-sandbox".to_string(),
                source_sandbox_metadata: source_sandbox_metadata
                    .map(|metadata| serde_json::from_value(metadata).unwrap()),
            },
            ..crate::snapshot::SnapshotConfig::mock()
        }
    }

    async fn request(api: &ApiImpl, method: Method, path: &str) -> axum::response::Response {
        use tower::ServiceExt;

        let request = http::Request::builder()
            .method(method)
            .uri(path)
            .header("host", "localhost")
            .header("x-api-key", "build-cleanup-test-api-key-0123456789")
            .body(axum::body::Body::empty())
            .unwrap();
        crate::api::server::new(std::sync::Arc::new(api.clone()))
            .oneshot(request)
            .await
            .unwrap()
    }

    async fn send(api: &ApiImpl, method: Method, path: &str) -> serde_json::Value {
        let response = request(api, method, path).await;
        assert_eq!(response.status(), http::StatusCode::OK, "{path}");
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        serde_json::from_slice(&body).unwrap()
    }

    #[tokio::test]
    async fn lookup_returns_source_metadata_of_distributed_snapshot() {
        use crate::api::impls::template::tests::test_api_without_template;
        use crate::snapshot::mock::write_mock_built_artifacts;

        let (root, api) = test_api_without_template(crate::volume::VolumeLimits::default())
            .await
            .unwrap();

        // A saved map, a saved empty map, and a snapshot that saved none.
        for (alias, saved) in [
            (
                "with-metadata",
                Some(serde_json::json!({"network": "private", "team": "alpha"})),
            ),
            ("empty-metadata", Some(serde_json::json!({}))),
            ("no-metadata", None),
        ] {
            let (_, _, manifest) = write_mock_built_artifacts(&root.path().join(alias)).unwrap();
            let record = api
                .snapshot_manager
                .publish(
                    SnapshotId::generate(),
                    Some(SnapshotAlias::parse(alias).unwrap()),
                    sandbox_snapshot_config(saved.clone()),
                    manifest,
                    None,
                )
                .await
                .unwrap();

            for path in [
                format!("/snapshots/{}", record.id),
                format!("/snapshots/{alias}"),
            ] {
                let snapshot = send(&api, Method::GET, &path).await;
                assert_eq!(snapshot["snapshotID"], record.id.to_string(), "{path}");
                assert_eq!(
                    snapshot.get("sourceSandboxMetadata"),
                    saved.as_ref(),
                    "{path}"
                );
            }
        }

        // The list reads only the snapshot directory, so it leaves the map out.
        let list = send(&api, Method::GET, "/snapshots").await;
        let list = list.as_array().unwrap();
        assert_eq!(list.len(), 3);
        for snapshot in list {
            assert!(snapshot.get("sourceSandboxMetadata").is_none());
        }
    }

    #[tokio::test]
    async fn lookup_returns_source_metadata_of_local_snapshot_after_promotion() {
        use crate::api::impls::template::tests::test_api_without_template;
        use crate::snapshot::mock::write_mock_built_artifacts;
        use crate::snapshot::SnapshotHandle;

        let (root, api) = test_api_without_template(crate::volume::VolumeLimits::default())
            .await
            .unwrap();
        let saved = serde_json::json!({"network": "private"});
        let capture_dir = tempfile::Builder::new()
            .prefix("capture")
            .rand_bytes(0)
            .tempdir_in(root.path())
            .unwrap();
        let manifest = write_mock_built_artifacts(capture_dir.path()).unwrap().2;
        let capture = std::sync::Arc::new(SnapshotHandle::new(
            SnapshotId::generate(),
            manifest,
            capture_dir,
        ));
        let local = api
            .snapshot_manager
            .publish_snapshot(
                capture,
                SnapshotPlacement::Local,
                None,
                sandbox_snapshot_config(Some(saved.clone())),
            )
            .await
            .unwrap();
        let path = format!("/snapshots/{}", local.id);

        let snapshot = send(&api, Method::GET, &path).await;
        assert_eq!(snapshot["snapshotType"], "local");
        assert!(snapshot.get("sourceSandboxMetadata").is_none());

        let promoted = send(&api, Method::POST, &format!("{path}/promote")).await;
        assert_eq!(promoted["snapshotType"], "distributed");
        assert!(promoted.get("sourceSandboxMetadata").is_none());

        let snapshot = send(&api, Method::GET, &path).await;
        assert_eq!(snapshot.get("sourceSandboxMetadata"), Some(&saved));
    }

    #[tokio::test]
    async fn lookup_fails_when_content_of_distributed_snapshot_is_missing() {
        use crate::api::impls::template::tests::test_api_without_template;
        use crate::repository::{BlobKey, SnapshotFile};
        use crate::snapshot::mock::write_mock_built_artifacts;

        let (root, api) = test_api_without_template(crate::volume::VolumeLimits::default())
            .await
            .unwrap();
        let (_, _, manifest) = write_mock_built_artifacts(&root.path().join("built")).unwrap();
        let record = api
            .snapshot_manager
            .publish(
                SnapshotId::generate(),
                None,
                sandbox_snapshot_config(Some(serde_json::json!({"network": "private"}))),
                manifest,
                None,
            )
            .await
            .unwrap();
        // The directory still lists the snapshot, but its stored content is gone.
        api.snapshot_manager
            .repository()
            .delete_blob(&BlobKey::Snapshot(record.id.clone(), SnapshotFile::Record))
            .await
            .unwrap();

        let response = request(&api, Method::GET, &format!("/snapshots/{}", record.id)).await;

        assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
    }
}

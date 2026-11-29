use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use axum_extra::extract::CookieJar;
use headers::Host;
use http::Method;

use agentenv_http_server::apis::snapshots::*;
use agentenv_http_server::models;

use crate::repository::RepositoryError;
use crate::snapshot::{SnapshotEntry, SnapshotId, SnapshotPlacement, SnapshotSourceKind};

use super::error::ApiError;
use super::pagination::PaginationCursor;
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
    }
}

fn system_time_from_unix_ms(unix_ms: i64) -> SystemTime {
    if unix_ms >= 0 {
        UNIX_EPOCH + Duration::from_millis(unix_ms as u64)
    } else {
        UNIX_EPOCH - Duration::from_millis(unix_ms.unsigned_abs())
    }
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
        let cursor = match query_params.next_token.as_deref() {
            Some(token) => match PaginationCursor::<SnapshotId>::parse(token) {
                Ok(cursor) if cursor.is_descending() => cursor,
                Ok(_) => {
                    return Ok(SnapshotsGetResponse::Status400_BadRequest(
                        ApiError::bad_request("next token was issued for a different sort order")
                            .into_model(),
                    ));
                }
                Err(err) => {
                    return Ok(SnapshotsGetResponse::Status400_BadRequest(
                        ApiError::bad_request(format!("invalid next token: {err}")).into_model(),
                    ));
                }
            },
            None => PaginationCursor::new_descending(SystemTime::now(), SnapshotId::max()),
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
        let summaries = match self
            .snapshot_manager
            .list_metadata(crate::snapshot::SnapshotListFilter::sandbox_snapshots(
                query_params.sandbox_id.clone(),
                snapshot_name_filter,
            ))
            .await
        {
            Ok(summaries) => summaries,
            Err(err) => return Ok(server_error(&err)),
        };

        let page = cursor.paginate_sorted(
            summaries,
            query_params.limit,
            |record, cursor| {
                PaginationCursor::compare_desc(
                    system_time_from_unix_ms(record.created_at_unix_ms),
                    &record.id,
                    cursor.time(),
                    cursor.value(),
                )
            },
            |record| {
                PaginationCursor::new_descending(
                    system_time_from_unix_ms(record.created_at_unix_ms),
                    record.id.clone(),
                )
            },
        );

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
        match self
            .snapshot_manager
            .get_metadata(&path_params.snapshot_id)
            .await
        {
            // Scope this endpoint to sandbox-sourced snapshots so it stays
            // consistent with the list API, which only exposes
            // `SnapshotSourceKind::Sandbox` records. Template records are
            // surfaced through the template APIs instead.
            Ok(Some(entry)) if entry.source_kind == SnapshotSourceKind::Sandbox => Ok(
                SnapshotsSnapshotIdGetResponse::Status200_SuccessfullyReturnedTheSnapshot(
                    snapshot_info_from_entry(entry),
                ),
            ),
            Ok(_) => Ok(SnapshotsSnapshotIdGetResponse::Status404_NotFound(
                ApiError::not_found(format!("snapshot '{}' not found", path_params.snapshot_id))
                    .into_model(),
            )),
            Err(err) => Ok(match ApiError::from_reusable_snapshot_manager(&err) {
                error @ ApiError::BadRequest(_) => {
                    SnapshotsSnapshotIdGetResponse::Status400_BadRequest(error.into_model())
                }
                error @ ApiError::ServiceUnavailable(_) => {
                    SnapshotsSnapshotIdGetResponse::Status503_ServiceUnavailable(error.into_model())
                }
                error => SnapshotsSnapshotIdGetResponse::Status500_ServerError(
                    error.into_server_error_model(),
                ),
            }),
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
    }
}

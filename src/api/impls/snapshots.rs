use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use axum_extra::extract::CookieJar;
use headers::Host;
use http::Method;

use agentenv_http_server::apis::snapshots::*;
use agentenv_http_server::models;

use crate::repository::RepositoryError;
use crate::snapshot::{
    SnapshotAlias, SnapshotEntry, SnapshotId, SnapshotListCursor, SnapshotListFilter,
    SnapshotManager, SnapshotPlacement, SnapshotSourceKind,
};
use crate::types::Scope;

use super::error::ApiError;
use super::pagination::{Paginated, PaginationCursor};
use super::ApiImpl;

/// E2B-style `namespace/alias` name of a snapshot alias.
pub(super) fn namespaced_name(entry: &SnapshotEntry, alias: &SnapshotAlias) -> String {
    format!("{}/{alias}", entry.team.slug)
}

pub(super) fn snapshot_info_from_entry(entry: SnapshotEntry) -> models::SnapshotInfo {
    let names = entry
        .alias
        .as_ref()
        .map(|alias| vec![namespaced_name(&entry, alias)])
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
    scope: Scope,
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
    let items = manager.list_metadata(scope, filter).await?;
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
        claims: &Self::Claims,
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

        // Names are returned as `team-slug/alias`; another team's namespace
        // matches nothing.
        let name = query_params.name.as_deref();
        let namespace = name
            .and_then(|value| value.rsplit_once('/'))
            .map(|(slug, _)| slug);
        if namespace.is_some_and(|slug| claims.team.slug.as_ref() != slug) {
            return Ok(
                SnapshotsGetResponse::Status200_SuccessfullyReturnedSnapshots {
                    body: Vec::new(),
                    x_next_token: None,
                },
            );
        }
        let snapshot_name_filter = name.map(|value| {
            let unqualified = value.rsplit_once('/').map_or(value, |(_, name)| name);
            unqualified
                .split_once(':')
                .map_or(unqualified, |(name, _)| name)
                .to_owned()
        });
        let page = match paginate_snapshot_metadata(
            &self.snapshot_manager,
            claims.scope(),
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
        claims: &Self::Claims,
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
            .get_metadata(claims.scope(), &path_params.snapshot_id)
            .await
        {
            Ok(Some(entry))
                if entry.source_kind == SnapshotSourceKind::Sandbox
                    && entry.team.id == claims.team.id =>
            {
                entry
            }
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

        match delete_snapshot_and_evict_idle(
            self.snapshot_manager.clone(),
            claims.scope(),
            entry.id.clone(),
        )
        .await
        {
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
        claims: &Self::Claims,
        path_params: &models::SnapshotsSnapshotIdGetPathParams,
    ) -> Result<SnapshotsSnapshotIdGetResponse, ()> {
        match self
            .snapshot_manager
            .get_metadata(claims.scope(), &path_params.snapshot_id)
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
        claims: &Self::Claims,
        path_params: &models::SnapshotsSnapshotIdPromotePostPathParams,
    ) -> Result<SnapshotsSnapshotIdPromotePostResponse, ()> {
        match self
            .snapshot_manager
            .promote(claims.scope(), &path_params.snapshot_id)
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

pub(super) async fn delete_snapshot_and_evict_idle(
    snapshot_manager: std::sync::Arc<crate::snapshot::SnapshotManager>,
    scope: agentenv_domain::Scope,
    id: crate::snapshot::SnapshotId,
) -> anyhow::Result<()> {
    tokio::spawn(async move {
        snapshot_manager.delete_id(scope, id.clone()).await?;
        if let Some(manager) = crate::sandbox::UblkDeviceManager::try_global() {
            manager.evict_idle_shared_mem_for_snapshot(&id.to_string());
        }
        Ok(())
    })
    .await
    .map_err(|err| anyhow::anyhow!("snapshot deletion task failed: {err}"))?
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
            team: agentenv_domain::TeamRef::default_team(),
            public: false,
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
        assert_eq!(info.names, vec!["admin/checkpoint".to_string()]);
        assert_eq!(info.snapshot_type, Some(models::SnapshotType::Distributed));
        let serialized = serde_json::to_value(&info).expect("serialize SnapshotInfo");
        assert!(serialized.get("imageRef").is_none());
        assert!(serialized.get("cpuCount").is_none());
    }
}

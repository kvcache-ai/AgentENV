//! Durable snapshot storage over the SQL metadata directory (`MetaClient`),
//! immutable artifact [`Repository`], and optional source-registry export.

use agentenv_domain::{Scope, SnapshotListFilter, SnapshotPlacement, TeamId};
use agentenv_metadata::{MetaClient, MetaError, SnapshotEntry};
use futures::{stream, StreamExt, TryStreamExt};
use tracing::{debug, info, warn};

use super::acr::{
    rollback_disk_publications, AcrDiskImageExporter, DiskImageSubject, SnapshotOciConfigInput,
};
use super::layer_size::fill_missing_layer_size;
use super::now_unix_ms;
use super::regctl::Regctl;
use super::startup_pack::build_startup_manifest;
use super::{
    CommittedAttachedDrive, MemoryStartupPackInfo, PersistedDiskImagePublication, SnapshotAlias,
    SnapshotConfig, SnapshotId, SnapshotManifest, SnapshotRecord, SnapshotRuntimeManifest,
    StartupRecording,
};
use crate::cfg::SnapshotImageStoragePolicy;
use crate::layer::{ExternalLayer, LayerChain, LayerRef, LayerSource, PreparedLayerUpload};
use crate::metadata::{commit_with_layer_restore, map_meta_error};
use crate::repository::{
    same_repo_blob_url, BlobBody, BlobKey, LayerRole, Repository, RepositoryError,
    RepositoryLayerWriter, RepositoryResult, SnapshotFile,
};

pub(crate) const LIST_RECORD_CONCURRENCY: usize = 8;

#[derive(serde::Deserialize, serde::Serialize)]
struct SnapshotContentWire {
    config: SnapshotConfig,
    manifest: SnapshotManifest,
}

/// Encodes a Distributed snapshot's immutable `snapshot.json` content payload.
pub(crate) fn encode_snapshot_content(record: &SnapshotRecord) -> serde_json::Result<Vec<u8>> {
    let manifest = record.manifest.clone().ok_or_else(|| {
        serde::ser::Error::custom("snapshot content requires a published manifest")
    })?;
    serde_json::to_vec_pretty(&SnapshotContentWire {
        config: record.config.clone(),
        manifest,
    })
}

/// Reads a Distributed snapshot's immutable `snapshot.json` content blob from `repository`.
pub(crate) async fn read_snapshot_content(
    repository: &dyn Repository,
    id: &SnapshotId,
) -> RepositoryResult<Option<(SnapshotConfig, SnapshotManifest)>> {
    let key = BlobKey::Snapshot(id.clone(), SnapshotFile::Record);
    let bytes = match repository.read_blob(&key).await {
        Ok(bytes) => bytes,
        Err(RepositoryError::ArtifactNotFound { .. }) => return Ok(None),
        Err(error) => return Err(error),
    };
    let content: SnapshotContentWire = serde_json::from_slice(&bytes).map_err(|error| {
        RepositoryError::backend(format!("parse snapshot content '{id}'"), error)
    })?;
    Ok(Some((content.config, content.manifest)))
}

/// Removes one snapshot's repository blobs and, best-effort, its source-registry publications.
pub(crate) async fn delete_snapshot_artifacts<R>(
    repository: &R,
    id: &SnapshotId,
    publications: &[PersistedDiskImagePublication],
) -> RepositoryResult<()>
where
    R: Repository + ?Sized,
{
    rollback_disk_publications(id, publications).await;
    repository.delete_snapshot_blobs(id).await
}

async fn write_content(
    repository: &dyn Repository,
    record: &SnapshotRecord,
) -> RepositoryResult<()> {
    let bytes = encode_snapshot_content(record)
        .map_err(|error| RepositoryError::backend("encode snapshot content", error))?;
    repository
        .put_blob(
            &BlobKey::Snapshot(record.id.clone(), SnapshotFile::Record),
            BlobBody::Bytes(bytes),
        )
        .await
}

pub(crate) async fn assemble_record(
    repository: &dyn Repository,
    entry: SnapshotEntry,
) -> RepositoryResult<SnapshotRecord> {
    if entry.placement != Some(SnapshotPlacement::Distributed) {
        return Err(RepositoryError::InvalidRequest {
            reason: format!("snapshot '{}' is not published as Distributed", entry.id),
        });
    }
    let (config, manifest) = read_snapshot_content(repository, &entry.id)
        .await?
        .ok_or_else(|| RepositoryError::Unavailable {
            reason: format!("snapshot content '{}' is missing", entry.id),
        })?;
    entry
        .into_record(config, Some(manifest))
        .map_err(map_meta_error)
}

async fn prepare_distributed(
    meta: &MetaClient,
    owner: TeamId,
    id: &SnapshotId,
    alias: Option<&SnapshotAlias>,
    promoting: Option<&SnapshotEntry>,
) -> RepositoryResult<()> {
    if promoting.is_none() {
        if let Some(entry) = meta
            .get_snapshot_by_id(id.to_string())
            .await
            .map_err(map_meta_error)?
            .filter(|entry| &entry.id == id)
        {
            if !entry.is_visible() {
                return Err(RepositoryError::Unavailable {
                    reason: format!("snapshot '{id}' is {}", entry.state),
                });
            }
            if entry.placement == Some(SnapshotPlacement::Distributed) {
                return Err(RepositoryError::InvalidRequest {
                    reason: format!("snapshot '{id}' is already committed"),
                });
            }
        }
    }
    let alias_unchanged = promoting.is_some_and(|entry| entry.alias.as_ref() == alias);
    if let Some(alias) = alias.filter(|_| !alias_unchanged) {
        if let Some(entry) = meta
            .list_snapshots(
                Scope::of_owner(owner),
                SnapshotListFilter {
                    alias: Some(alias.to_string()),
                    limit: Some(1),
                    ..SnapshotListFilter::default()
                },
            )
            .await
            .map_err(map_meta_error)?
            .into_iter()
            .find(|entry| &entry.id != id)
        {
            return Err(RepositoryError::AliasConflict {
                alias: alias.to_string(),
                existing: entry.id,
                new_id: id.clone(),
            });
        }
    }
    Ok(())
}

pub(crate) async fn commit_local(
    meta: &MetaClient,
    owner: TeamId,
    record: SnapshotRecord,
) -> RepositoryResult<SnapshotRecord> {
    if record.snapshot_type != SnapshotPlacement::Local {
        return Err(RepositoryError::Unsupported {
            feature: "metadata-only commit of Distributed snapshots".to_string(),
        });
    }
    record
        .validate()
        .map_err(|reason| RepositoryError::InvalidRequest { reason })?;
    let entry = meta
        .register_snapshot(owner, record.clone(), Vec::new())
        .await
        .map_err(map_meta_error)?;
    entry
        .into_record(record.config, record.manifest)
        .map_err(map_meta_error)
}

async fn commit_distributed(
    meta: &MetaClient,
    repository: &dyn Repository,
    owner: TeamId,
    record: SnapshotRecord,
    uploads: &[PreparedLayerUpload],
    promoting: bool,
) -> RepositoryResult<SnapshotRecord> {
    debug_assert!(record.manifest.is_some(), "published Distributed manifest");
    let layers: Vec<_> = record
        .managed_layer_chains()
        .into_iter()
        .flatten()
        .collect();
    let entry = commit_with_layer_restore(
        repository,
        &layers,
        uploads,
        map_meta_error,
        std::convert::identity,
        |restored| {
            let record = record.clone();
            async move {
                if promoting {
                    let id = record.id.clone();
                    meta.promote_snapshot(Scope::of_owner(owner), record, restored)
                        .await?
                        .ok_or_else(|| MetaError::Unavailable {
                            reason: format!("snapshot '{id}' is not found for promotion"),
                        })
                } else {
                    meta.register_snapshot(owner, record, restored).await
                }
            }
        },
    )
    .await?;
    entry
        .into_record(record.config, record.manifest)
        .map_err(map_meta_error)
}

pub(crate) async fn get_snapshot(
    meta: &MetaClient,
    repository: &dyn Repository,
    scope: Scope,
    id_or_alias: &str,
) -> RepositoryResult<Option<SnapshotRecord>> {
    match get_snapshot_metadata(meta, scope, id_or_alias).await? {
        Some(entry) => assemble_record(repository, entry).await.map(Some),
        None => Ok(None),
    }
}

pub(crate) async fn get_snapshot_metadata(
    meta: &MetaClient,
    scope: Scope,
    reference: &str,
) -> RepositoryResult<Option<SnapshotEntry>> {
    Ok(meta
        .get_snapshot(scope, reference.to_string())
        .await
        .map_err(map_meta_error)?
        .filter(SnapshotEntry::is_visible))
}

/// Reads a snapshot of any team by ID, for server paths that already hold the ID.
pub(crate) async fn get_snapshot_metadata_by_id(
    meta: &MetaClient,
    id: &str,
) -> RepositoryResult<Option<SnapshotEntry>> {
    Ok(meta
        .get_snapshot_by_id(id.to_string())
        .await
        .map_err(map_meta_error)?
        .filter(SnapshotEntry::is_visible))
}

/// Reads an internal template, which only the server launches, by ID or alias.
pub(crate) async fn get_internal_snapshot_metadata(
    meta: &MetaClient,
    reference: &str,
) -> RepositoryResult<Option<SnapshotEntry>> {
    Ok(meta
        .get_internal_snapshot(reference.to_string())
        .await
        .map_err(map_meta_error)?
        .filter(SnapshotEntry::is_visible))
}

pub(crate) async fn list_snapshot_metadata(
    meta: &MetaClient,
    scope: Scope,
    filter: SnapshotListFilter,
) -> RepositoryResult<Vec<SnapshotEntry>> {
    meta.list_snapshots(scope, filter)
        .await
        .map_err(map_meta_error)
}

pub(crate) async fn assemble_records(
    repository: &dyn Repository,
    entries: Vec<SnapshotEntry>,
) -> RepositoryResult<Vec<SnapshotRecord>> {
    stream::iter(entries)
        .map(|entry| async move { assemble_record(repository, entry).await })
        .buffered(LIST_RECORD_CONCURRENCY)
        .try_collect()
        .await
}

pub(crate) async fn list_snapshots(
    meta: &MetaClient,
    repository: &dyn Repository,
    scope: Scope,
    filter: SnapshotListFilter,
) -> RepositoryResult<Vec<SnapshotRecord>> {
    let sql = list_snapshot_metadata(meta, scope, filter).await?;
    assemble_records(repository, sql).await
}

/// Publish artifacts before committing their record to the metadata directory.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn publish_snapshot(
    meta: &MetaClient,
    repository: &dyn Repository,
    regctl: &Regctl,
    owner: TeamId,
    id: SnapshotId,
    alias: Option<SnapshotAlias>,
    mut config: SnapshotConfig,
    mut manifest: SnapshotRuntimeManifest,
    recording: Option<StartupRecording>,
    promoting: Option<&SnapshotEntry>,
) -> RepositoryResult<(SnapshotRecord, Vec<PreparedLayerUpload>)> {
    config
        .validate()
        .map_err(|reason| RepositoryError::InvalidRequest { reason })?;
    manifest
        .validate_attached_drives()
        .map_err(|error| RepositoryError::InvalidRequest {
            reason: error.to_string(),
        })?;
    if manifest.rootfs.layers.layers.is_empty() && manifest.windows.is_none() {
        return Err(RepositoryError::InvalidRequest {
            reason: "snapshot rootfs has no layers".into(),
        });
    }
    prepare_distributed(meta, owner, &id, alias.as_ref(), promoting).await?;

    let chains = [&mut manifest.rootfs.layers, &mut manifest.memory.layers]
        .into_iter()
        .chain(
            manifest
                .attached_drives
                .iter_mut()
                .map(|drive| &mut drive.layers),
        );
    for chain in chains {
        for layer in &mut chain.layers {
            if let LayerSource::Referenced {
                reference,
                local_file,
            } = layer
            {
                fill_missing_layer_size(reference, repository, regctl, local_file.as_deref(), None)
                    .await?;
            }
        }
    }
    for volume in &mut config.volume_snapshots {
        for layer in &mut volume.layers {
            fill_missing_layer_size(layer, repository, regctl, None, None).await?;
        }
    }

    let mut disk_publications = Vec::new();
    let mut sql_attempted = false;
    let published = async {
        let (mut committed, local_layers) =
            store_snapshot(repository, &id, &config, &manifest).await?;
        committed.memory_startup = match recording {
            Some(recording) => store_startup_manifest(repository, &id, recording).await,
            None => None,
        };
        disk_publications = committed.disk_publications.clone();
        let mut record = SnapshotRecord::new(
            id.clone(),
            SnapshotPlacement::Distributed,
            alias,
            config,
            Some(committed),
            now_unix_ms(),
        );
        if let Some(previous) = promoting {
            record.created_at_unix_ms = previous.created_at_unix_ms;
        }
        record
            .validate()
            .map_err(|reason| RepositoryError::InvalidRequest { reason })?;
        write_content(repository, &record).await?;
        sql_attempted = true;
        let record = commit_distributed(
            meta,
            repository,
            owner,
            record,
            &local_layers,
            promoting.is_some(),
        )
        .await?;
        Ok::<_, RepositoryError>((record, local_layers))
    }
    .await;
    match published {
        Ok((record, local_layers)) => {
            debug!(snapshot_id = %record.id, "published snapshot");
            Ok((record, local_layers))
        }
        Err(error) => {
            if !sql_attempted || can_rollback_distributed(meta, &id, &error).await {
                if let Err(cleanup) =
                    delete_snapshot_artifacts(repository, &id, &disk_publications).await
                {
                    warn!(snapshot_id = %id, error = %cleanup, "failed to roll back snapshot files");
                }
            } else {
                warn!(snapshot_id = %id, "retaining snapshot artifacts for reconciliation or retry");
            }
            Err(error)
        }
    }
}

async fn store_startup_manifest<R: Repository + ?Sized>(
    repository: &R,
    id: &SnapshotId,
    recording: StartupRecording,
) -> Option<MemoryStartupPackInfo> {
    let Some(_guard) = super::startup_pack::StartupManifestTaskGuard::try_register() else {
        recording.detach();
        return None;
    };
    let StartupRecording { trace, keep_alive } = recording;
    let _keep_alive = keep_alive;
    let path = match trace.await {
        Ok(Some(path)) => path,
        Ok(None) => return None,
        Err(error) => {
            warn!(%error, snapshot_id = %id, "startup recording failed");
            return None;
        }
    };
    if super::startup_pack::startup_manifest_abort_requested() {
        return None;
    }
    let stored = async {
        let (info, bytes) = build_startup_manifest(&path).await?;
        repository
            .put_blob(
                &BlobKey::Snapshot(id.clone(), SnapshotFile::StartupManifest),
                BlobBody::Bytes(bytes),
            )
            .await?;
        anyhow::Ok(info)
    }
    .await;
    match stored {
        Ok(info) => Some(info),
        Err(error) => {
            warn!(%error, snapshot_id = %id, "startup manifest failed (best-effort)");
            None
        }
    }
}

async fn can_rollback_distributed(
    meta: &MetaClient,
    id: &SnapshotId,
    error: &RepositoryError,
) -> bool {
    if matches!(error, RepositoryError::Backend { .. }) {
        return false;
    }
    matches!(
        meta.get_snapshot_by_id(id.to_string()).await,
        Ok(entry)
            if !matches!(
                entry.as_ref().and_then(|entry| entry.placement),
                Some(SnapshotPlacement::Distributed)
            )
    )
}

/// Stores one captured snapshot's files and layers. On failure it removes
/// what it stored, except shared content-addressed layers.
pub(crate) async fn store_snapshot<R>(
    repository: &R,
    id: &SnapshotId,
    config: &SnapshotConfig,
    manifest: &SnapshotRuntimeManifest,
) -> RepositoryResult<(SnapshotManifest, Vec<PreparedLayerUpload>)>
where
    R: Repository + ?Sized,
{
    let mut layers = RepositoryLayerWriter::new(repository);
    let exporter = matches!(
        repository.publish_policy().image_storage,
        SnapshotImageStoragePolicy::SourceRegistry
    )
    .then(|| AcrDiskImageExporter::new(layers.compression()));
    let mut disk_publications = Vec::new();
    let result = async {
        let is_windows = manifest.windows.is_some();
        if is_windows && manifest.backend != crate::snapshot::STRATOVIRT_BACKEND {
            return Err(crate::repository::RepositoryError::InvalidRequest {
                reason: "non-StratoVirt snapshot carries a Windows profile".to_string(),
            });
        }
        if is_windows && manifest.stratovirt.is_some() {
            return Err(crate::repository::RepositoryError::InvalidRequest {
                reason: "StratoVirt snapshot carries both Linux and Windows profiles".to_string(),
            });
        }
        let rootfs_config =
            SnapshotOciConfigInput::new(&config.context, config.image_configs.rootfs_config());
        let rootfs_layers = if is_windows {
            Vec::new()
        } else {
            store_disk_image(
                &mut layers,
                &mut disk_publications,
                exporter.as_ref(),
                id,
                DiskImageSubject::Rootfs,
                &manifest.rootfs.layers,
                Some(rootfs_config),
            )
            .await?
        };
        let memory_layers = if is_windows {
            Vec::new()
        } else {
            layers.store_memory_chain(&manifest.memory.layers).await?
        };

        if let Some(windows) = &manifest.windows {
            repository
                .put_blob(
                    &BlobKey::Snapshot(id.clone(), SnapshotFile::WindowsFirmware),
                    BlobBody::File(&windows.firmware),
                )
                .await?;
            repository
                .put_blob(
                    &BlobKey::Snapshot(id.clone(), SnapshotFile::WindowsVars),
                    BlobBody::File(&windows.variables),
                )
                .await?;
            repository
                .put_blob(
                    &BlobKey::Snapshot(id.clone(), SnapshotFile::WindowsDisk),
                    BlobBody::File(&windows.disk.path),
                )
                .await?;
            if windows.profile.boot_kind == crate::snapshot::WindowsBootKind::Memory {
                let state = windows.state.as_ref().ok_or_else(|| {
                    crate::repository::RepositoryError::InvalidRequest {
                        reason: "Windows memory snapshot is missing state path".to_string(),
                    }
                })?;
                let memory = windows.memory.as_ref().ok_or_else(|| {
                    crate::repository::RepositoryError::InvalidRequest {
                        reason: "Windows memory snapshot is missing memory path".to_string(),
                    }
                })?;
                repository
                    .put_blob(
                        &BlobKey::Snapshot(id.clone(), SnapshotFile::VmState),
                        BlobBody::File(state),
                    )
                    .await?;
                repository
                    .put_blob(
                        &BlobKey::Snapshot(id.clone(), SnapshotFile::StratoVirtMemory),
                        BlobBody::File(memory),
                    )
                    .await?;
            }
        } else {
            repository
                .put_blob(
                    &BlobKey::Snapshot(id.clone(), SnapshotFile::VmState),
                    BlobBody::File(&manifest.vm_state_path),
                )
                .await?;
            if let Some(sv) = &manifest.stratovirt {
                if manifest.backend != crate::snapshot::STRATOVIRT_BACKEND {
                    return Err(crate::repository::RepositoryError::InvalidRequest {
                        reason: "non-StratoVirt snapshot carries a StratoVirt profile".to_string(),
                    });
                }
                repository
                    .put_blob(
                        &BlobKey::Snapshot(id.clone(), SnapshotFile::StratoVirtMemory),
                        BlobBody::File(&sv.memory_file),
                    )
                    .await?;
            }
        }

        let mut attached_drives = Vec::with_capacity(manifest.attached_drives.len());
        for drive in &manifest.attached_drives {
            let drive_layers = store_disk_image(
                &mut layers,
                &mut disk_publications,
                exporter.as_ref(),
                id,
                DiskImageSubject::AttachedDrive {
                    drive_id: drive.drive_id.clone(),
                },
                &drive.layers,
                None,
            )
            .await?;
            attached_drives.push(CommittedAttachedDrive::Overlaybd {
                drive_id: drive.drive_id.clone(),
                layers: drive_layers,
                read_only: drive.read_only,
                virtual_size: drive.virtual_size,
                mount_path: crate::types::normalize_mount_path_for_drive(
                    &drive.drive_id,
                    drive.mount_path.clone(),
                )
                .unwrap_or_else(|_| crate::types::ExtraDrive::default_mount_path(&drive.drive_id)),
                sub_path: drive.sub_path.clone(),
            });
        }
        let committed_windows = if let Some(windows) = &manifest.windows {
            let mut profile = windows.profile.clone();
            let path = &windows.disk.path;
            let digest = crate::digest::FileDigest::describe(path)
                .await
                .map_err(|error| {
                    crate::repository::RepositoryError::backend(
                        format!("digest Windows disk {}", path.display()),
                        error,
                    )
                })?;
            profile.disk.file = Some(crate::snapshot::StratoVirtFileDigest {
                size: digest.size,
                sha256: digest.sha256,
            });
            Some(profile)
        } else {
            None
        };
        Ok((
            rootfs_layers,
            memory_layers,
            attached_drives,
            committed_windows,
        ))
    }
    .await;
    match result {
        Ok((rootfs_layers, memory_layers, attached_drives, committed_windows)) => Ok((
            SnapshotManifest {
                backend: manifest.backend.clone(),
                stratovirt: manifest.stratovirt.as_ref().map(|sv| sv.profile.clone()),
                windows: committed_windows,
                memory_virtual_size: manifest.memory.virtual_size,
                rootfs_virtual_size: manifest.rootfs.virtual_size,
                volume_drive_slots: manifest.volume_drive_slots,
                physical_extra_drive_count: manifest.physical_extra_drive_count,
                rootfs_layers,
                attached_drives,
                memory_layers,
                disk_publications,
                memory_startup: None,
            },
            layers.into_local_layers(),
        )),
        Err(error) => {
            rollback_disk_publications(id, &disk_publications).await;
            Err(error)
        }
    }
}

async fn store_disk_image<R: Repository + ?Sized>(
    layers: &mut RepositoryLayerWriter<'_, R>,
    disk_publications: &mut Vec<PersistedDiskImagePublication>,
    exporter: Option<&AcrDiskImageExporter>,
    id: &SnapshotId,
    subject: DiskImageSubject,
    chain: &LayerChain,
    config: Option<SnapshotOciConfigInput<'_>>,
) -> RepositoryResult<Vec<LayerRef>> {
    let role = match subject {
        DiskImageSubject::Rootfs => LayerRole::Rootfs,
        DiskImageSubject::AttachedDrive { .. } => LayerRole::AttachedDrive,
    };
    let Some(exporter) = exporter else {
        return layers.store_disk_chain(chain, role).await;
    };
    match exporter.export(id, subject.clone(), chain, config).await {
        Ok(outcome) => {
            disk_publications.extend(outcome.publication);
            layers.record_local_layers(outcome.local_layers);
            Ok(outcome.layers)
        }
        Err(RepositoryError::Unsupported { feature }) => {
            let managed_url = layers.managed_layers_repo_blob_url().unwrap_or("");
            if fallback_would_mix_sources(chain, managed_url) {
                return Err(RepositoryError::Unsupported {
                    feature: format!(
                        "source-registry export is unsupported for this remote-backed disk image: {feature}"
                    ),
                });
            }
            info!(
                snapshot_id = %id,
                subject = subject.log_label(),
                reason = %feature,
                "falling back to managed disk image layers"
            );
            layers.store_disk_chain(chain, role).await
        }
        Err(error) => Err(error),
    }
}

fn fallback_would_mix_sources(layers: &LayerChain, managed_layers_repo_blob_url: &str) -> bool {
    layers.layers.iter().any(|layer| {
        let source = match layer {
            LayerSource::Referenced {
                reference: LayerRef::External(ExternalLayer { repo_blob_url, .. }),
                ..
            } => Some(repo_blob_url.as_str()),
            LayerSource::Referenced {
                reference: LayerRef::Managed(_),
                ..
            } => layers.managed_repo_blob_url.as_deref(),
            LayerSource::File(_) => None,
        };
        source.is_some_and(|source| !same_repo_blob_url(source, managed_layers_repo_blob_url))
    })
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    use agentenv_metadata::{transport, DatabaseConfig, MetaServer};
    use tempfile::TempDir;
    use tokio::io::AsyncWriteExt;
    use tokio::net::{TcpListener, TcpStream};

    use super::*;
    use crate::layer::ManagedLayerRef;
    use crate::repository::backends::PosixFsRepository;
    use crate::snapshot::mock::{test_metadata, test_posix_storage, write_mock_built_artifacts};
    use crate::snapshot::{SnapshotHandle, SnapshotManager, SnapshotSource};
    use crate::types::ExtraDrive;

    #[test]
    fn detects_source_registry_fallback_source_mixing() {
        let external = LayerChain::from(vec![LayerSource::Referenced {
            reference: LayerRef::External(ExternalLayer {
                digest: "sha256:base".into(),
                size: 4096,
                repo_blob_url: "https://registry.example/v2/ns/image/blobs".into(),
            }),
            local_file: Some(std::path::PathBuf::from("cached-base.commit")),
        }]);
        assert!(fallback_would_mix_sources(
            &external,
            "s3://bucket/prefix/managed-layers"
        ));

        let mut managed = LayerChain {
            layers: vec![LayerSource::Referenced {
                reference: LayerRef::Managed(ManagedLayerRef {
                    digest: "sha256:base".into(),
                    size: 4096,
                    uuid: None,
                }),
                local_file: None,
            }],
            managed_repo_blob_url: Some("s3://bucket/prefix/managed-layers".into()),
        };
        assert!(!fallback_would_mix_sources(
            &managed,
            "s3://bucket/prefix/managed-layers"
        ));
        managed.managed_repo_blob_url = Some("s3://other/managed-layers".into());
        assert!(fallback_would_mix_sources(
            &managed,
            "s3://bucket/prefix/managed-layers"
        ));
    }

    fn built_capture(root: &Path, id: SnapshotId) -> Arc<SnapshotHandle> {
        let dir = tempfile::Builder::new()
            .prefix("capture-")
            .tempdir_in(root)
            .unwrap();
        let mut manifest = write_mock_built_artifacts(dir.path()).unwrap().2;
        manifest.memory.virtual_size = overlaybd::startup_pack::PACK_PAGE_BYTES;
        for layer in &mut manifest.rootfs.layers.layers {
            if let LayerSource::File(file) = layer {
                file.uuid = uuid::Uuid::now_v7();
            }
        }
        for layer in &mut manifest.memory.layers.layers {
            if let LayerSource::File(file) = layer {
                file.uuid = uuid::Uuid::now_v7();
            }
        }
        crate::snapshot::finish_snapshot(&mut manifest, dir.path()).unwrap();
        Arc::new(SnapshotHandle::new(id, manifest, dir))
    }

    fn node_manager(root: &Path, node_id: &str, meta: MetaClient) -> SnapshotManager {
        let (repository, resolver) =
            test_posix_storage(root, root.join(format!("node-{node_id}"))).unwrap();
        SnapshotManager::from_parts(meta, repository, resolver, None).with_node_id(node_id)
    }

    async fn spawn_drop_response_proxy(
        server_addr: std::net::SocketAddr,
        drop_next_promote: Arc<AtomicBool>,
    ) -> std::net::SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((client_stream, _)) = listener.accept().await {
                let Ok(server_stream) = TcpStream::connect(server_addr).await else {
                    break;
                };
                let drop_flag = Arc::clone(&drop_next_promote);
                tokio::spawn(async move {
                    let (mut c_read, mut c_write) = client_stream.into_split();
                    let (mut s_read, mut s_write) = server_stream.into_split();
                    let drop_this = Arc::new(AtomicBool::new(false));
                    let drop_req = Arc::clone(&drop_this);
                    let to_server = async {
                        let mut buf = vec![0_u8; 64 * 1024];
                        loop {
                            let n = tokio::io::AsyncReadExt::read(&mut c_read, &mut buf).await?;
                            if n == 0 {
                                return Ok::<_, std::io::Error>(());
                            }
                            if drop_flag.load(Ordering::SeqCst)
                                && String::from_utf8_lossy(&buf[..n])
                                    .contains("/rpc/v1/promote_snapshot")
                            {
                                drop_flag.store(false, Ordering::SeqCst);
                                drop_req.store(true, Ordering::SeqCst);
                            }
                            s_write.write_all(&buf[..n]).await?;
                            s_write.flush().await?;
                        }
                    };
                    let to_client = async {
                        let mut buf = vec![0_u8; 64 * 1024];
                        loop {
                            let n = tokio::io::AsyncReadExt::read(&mut s_read, &mut buf).await?;
                            if n == 0 {
                                return Ok::<_, std::io::Error>(());
                            }
                            if drop_this.swap(false, Ordering::SeqCst) {
                                let _ = c_write.shutdown().await;
                                return Ok(());
                            }
                            c_write.write_all(&buf[..n]).await?;
                            c_write.flush().await?;
                        }
                    };
                    let _ = tokio::select! {
                        res = to_server => res,
                        res = to_client => res,
                    };
                });
            }
        });
        proxy_addr
    }

    #[tokio::test]
    async fn metadata_catalog_drives_snapshot_lifecycle_and_retains_committed_artifacts_on_lost_response(
    ) -> anyhow::Result<()> {
        let root = TempDir::new()?;
        let sqlite = DatabaseConfig::Sqlite {
            path: root.path().join("metadata.sqlite3"),
        };
        sqlite.migrate().await?;
        let server = MetaServer::open(&sqlite).await?;

        let node_a = node_manager(root.path(), "node-a", transport::embedded(server.clone()));
        let node_b = node_manager(root.path(), "node-b", transport::embedded(server.clone()));

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let server_addr = listener.local_addr()?;
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let serving = tokio::spawn(transport::serve_tcp(
            listener,
            server.clone(),
            "metadata-test-token",
            async move {
                let _ = stopped.await;
                Ok(())
            },
        ));

        let drop_promote = Arc::new(AtomicBool::new(false));
        let proxy_addr = spawn_drop_response_proxy(server_addr, Arc::clone(&drop_promote)).await;
        let tcp_node_a = node_manager(
            root.path(),
            "node-a",
            transport::connect(&proxy_addr.to_string(), "metadata-test-token").await?,
        );

        let local_id = SnapshotId::generate();
        let local_snap = built_capture(root.path(), local_id.clone());
        let local_config = SnapshotConfig {
            source: SnapshotSource::Sandbox {
                source_sandbox_id: "sbx-local".into(),
                source_sandbox_metadata: None,
            },
            ..SnapshotConfig::mock()
        };
        let local_record = tcp_node_a
            .publish_snapshot(
                agentenv_domain::DEFAULT_TEAM_ID,
                local_snap,
                SnapshotPlacement::Local,
                None,
                local_config,
            )
            .await?;
        assert_eq!(local_record.snapshot_type, SnapshotPlacement::Local);
        assert!(!root
            .path()
            .join("repository/snapshots")
            .join(local_id.to_string())
            .exists());
        assert!(tcp_node_a
            .load_runnable(Scope::DEFAULT_TEAM, local_id.to_string())
            .await?
            .is_some());
        assert!(node_b
            .load_runnable(Scope::DEFAULT_TEAM, local_id.to_string())
            .await
            .is_err());

        drop_promote.store(true, Ordering::SeqCst);
        assert!(tcp_node_a
            .promote(Scope::DEFAULT_TEAM, &local_id.to_string())
            .await
            .is_err());
        let snapshot_dir = root
            .path()
            .join("repository/snapshots")
            .join(local_id.to_string());
        assert!(snapshot_dir.join(SnapshotFile::VmState.name()).is_file());

        let promoted = node_a
            .promote(Scope::DEFAULT_TEAM, &local_id.to_string())
            .await?
            .unwrap();
        assert_eq!(promoted.placement, Some(SnapshotPlacement::Distributed));
        assert!(node_b
            .load_runnable(Scope::DEFAULT_TEAM, local_id.to_string())
            .await?
            .unwrap()
            .manifest
            .runtime_manifest()
            .vm_state_path
            .is_file());

        // Direct Distributed publish with startup trace, alias conflict rollback, and duplicate drive guard.
        let dist_id = SnapshotId::generate();
        let alias = SnapshotAlias::parse(&format!("snap-{dist_id}"))?;
        let dist_capture = built_capture(root.path(), dist_id.clone());
        let trace_path = root.path().join("startup.trace");
        std::fs::write(
            &trace_path,
            overlaybd::startup_pack::encode_trace(
                dist_capture.runtime_manifest().memory.virtual_size,
                &[0],
            )?,
        )?;
        dist_capture.set_startup_recording(StartupRecording {
            trace: tokio::spawn(async move { Some(trace_path) }),
            keep_alive: Box::new(Arc::clone(&dist_capture)),
        });
        let dist_config = SnapshotConfig {
            source: SnapshotSource::Sandbox {
                source_sandbox_id: "sbx-dist".into(),
                source_sandbox_metadata: None,
            },
            ..SnapshotConfig::mock()
        };
        node_a
            .publish_snapshot(
                agentenv_domain::DEFAULT_TEAM_ID,
                dist_capture,
                SnapshotPlacement::Distributed,
                Some(alias.clone()),
                dist_config.clone(),
            )
            .await?;
        let resolved_dist = node_b
            .load_runnable(Scope::DEFAULT_TEAM, alias.as_ref())
            .await?
            .unwrap();
        assert!(resolved_dist.config.source == dist_config.source);

        let conflict_id = SnapshotId::generate();
        assert!(matches!(
            node_a
                .publish_snapshot(
                    agentenv_domain::DEFAULT_TEAM_ID,
                    built_capture(root.path(), conflict_id.clone()),
                    SnapshotPlacement::Distributed,
                    Some(alias.clone()),
                    dist_config,
                )
                .await,
            Err(RepositoryError::AliasConflict { .. })
        ));
        assert!(!root
            .path()
            .join("repository/snapshots")
            .join(conflict_id.to_string())
            .exists());

        let dup_drive = ExtraDrive::Overlaybd {
            layers: None,
            drive_id: "data".into(),
            image_config_path: "drives/data/image.json".into(),
            read_only: true,
            mount_path: ExtraDrive::default_mount_path("data"),
            virtual_size: Some(32768),
            sub_path: None,
            snapshot_output_dir: None,
            kind: crate::types::ExtraDriveKind::Physical,
        };
        assert!(matches!(
            publish_snapshot(
                node_a.meta(),
                node_a.repository().as_ref(),
                &Regctl::new("regctl"),
                agentenv_domain::DEFAULT_TEAM_ID,
                SnapshotId::generate(),
                None,
                SnapshotConfig::mock(),
                SnapshotRuntimeManifest::for_test(32768, &[dup_drive.clone(), dup_drive]),
                None,
                None,
            )
            .await,
            Err(RepositoryError::InvalidRequest { .. })
        ));

        node_b.delete(Scope::DEFAULT_TEAM, alias.as_ref()).await?;
        assert!(node_a
            .get(Scope::DEFAULT_TEAM, alias.as_ref())
            .await?
            .is_none());

        let _ = stop.send(());
        serving.await??;
        server.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn publishing_a_child_resolves_inherited_sizes_without_changing_the_parent(
    ) -> anyhow::Result<()> {
        use crate::snapshot::regctl::fixture::{external_ref, install_fake_regctl, seed_blob};
        let root = TempDir::new()?;
        let (server, manager) = crate::snapshot::mock::test_snapshot_manager(root.path()).await;
        let repo = manager.repository();
        let parent_id = SnapshotId::generate();
        let mut parent = manager
            .publish_snapshot(
                agentenv_domain::DEFAULT_TEAM_ID,
                built_capture(root.path(), parent_id.clone()),
                SnapshotPlacement::Distributed,
                None,
                SnapshotConfig::mock(),
            )
            .await?;
        let manifest = parent.manifest.as_mut().unwrap();
        let LayerRef::Managed(rootfs) = &mut manifest.rootfs_layers[0] else {
            unreachable!()
        };
        let rootfs_size = rootfs.size;
        let mem_size = manifest.memory_layers[0].size;
        rootfs.size = 0;
        manifest.memory_layers[0].size = 0;
        let mut external = external_ref(b"registry base", "https://reg.example/v2/team/base/blobs");
        let LayerRef::External(layer) = &mut external else {
            unreachable!()
        };
        layer.size = 0;
        seed_blob(
            root.path(),
            "reg.example/team/base",
            &layer.digest,
            b"registry base",
        );
        manifest.rootfs_layers.insert(0, external);
        write_content(repo.as_ref(), &parent).await?;

        let runnable = manager
            .load_runnable(Scope::DEFAULT_TEAM, parent_id.to_string())
            .await?
            .unwrap();
        let child_id = SnapshotId::generate();
        publish_snapshot(
            manager.meta(),
            repo.as_ref(),
            &Regctl::new(install_fake_regctl(root.path())),
            agentenv_domain::DEFAULT_TEAM_ID,
            child_id.clone(),
            None,
            runnable.config,
            runnable.manifest.runtime_manifest().clone(),
            None,
            None,
        )
        .await?;
        let (_, child) = read_snapshot_content(repo.as_ref(), &child_id)
            .await?
            .unwrap();
        assert!(matches!(&child.rootfs_layers[0], LayerRef::External(l) if l.size == 13));
        assert!(
            matches!(&child.rootfs_layers[1], LayerRef::Managed(l) if l.size == rootfs_size && l.size > 0)
        );
        assert_eq!(child.memory_layers[0].size, mem_size);
        let (_, old) = read_snapshot_content(repo.as_ref(), &parent_id)
            .await?
            .unwrap();
        assert_eq!(old.memory_layers[0].size, 0);
        assert!(matches!(&old.rootfs_layers[0], LayerRef::External(l) if l.size == 0));
        server.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn publication_reuploads_a_layer_collected_before_registration() -> anyhow::Result<()> {
        use crate::layer::prepare_layer_file_upload;
        use overlaybd::{
            backend::local::LocalFile,
            config::OverlaybdCompactOutput,
            index_file::{create_file_rw, LayerInfo},
            layer::LayerFile,
            virtual_file::VirtualFile,
        };

        let root = TempDir::new()?;
        let repo: Arc<dyn Repository> = Arc::new(PosixFsRepository::new(root.path().join("repo")));
        let (server, meta) = test_metadata(root.path(), Arc::clone(&repo)).await;
        let source = root.path().join("captured.commit");
        let info = LayerInfo::new(
            Arc::new(LocalFile::new(&source)?),
            Some(Arc::new(LocalFile::new(root.path().join("captured.idx"))?)),
            4 * 1024 * 1024,
        );
        let rw = create_file_rw(info).await?;
        rw.write_at(0, &[0xAB; 4096]).await?;
        rw.close_seal().await?;
        let bytes = std::fs::read(&source)?;
        let (prepared, uuid) = prepare_layer_file_upload(
            LayerFile::from_path(source.clone(), None).await?,
            OverlaybdCompactOutput::Raw,
            || Ok(tempfile::NamedTempFile::new()?),
        )
        .await?;
        let digest = prepared.digest().to_owned();
        let manifest = SnapshotManifest {
            memory_layers: vec![ManagedLayerRef {
                digest: digest.clone(),
                size: prepared.size(),
                uuid,
            }],
            ..SnapshotManifest::default()
        };
        let make_config = || SnapshotConfig {
            source: SnapshotSource::Sandbox {
                source_sandbox_id: "source-sandbox".into(),
                source_sandbox_metadata: None,
            },
            ..SnapshotConfig::mock()
        };
        let key = BlobKey::Layer(digest.clone());
        repo.put_blob(&key, BlobBody::File(&source)).await?;
        let first_record = SnapshotRecord::new(
            SnapshotId::generate(),
            SnapshotPlacement::Distributed,
            None,
            make_config(),
            Some(manifest.clone()),
            now_unix_ms(),
        );
        write_content(repo.as_ref(), &first_record).await?;
        let first = commit_distributed(
            &meta,
            repo.as_ref(),
            agentenv_domain::DEFAULT_TEAM_ID,
            first_record,
            &[],
            false,
        )
        .await?;
        meta.retire_snapshot(Scope::DEFAULT_TEAM, first.id)
            .await
            .unwrap();
        assert_eq!(meta.collect_garbage(64).await?.deleted_layers, 1);
        assert!(!repo.has_blob(&key).await?);

        let next_id = SnapshotId::generate();
        let next_record = SnapshotRecord::new(
            next_id.clone(),
            SnapshotPlacement::Distributed,
            None,
            make_config(),
            Some(manifest),
            now_unix_ms(),
        );
        write_content(repo.as_ref(), &next_record).await?;
        commit_distributed(
            &meta,
            repo.as_ref(),
            agentenv_domain::DEFAULT_TEAM_ID,
            next_record,
            &[prepared],
            false,
        )
        .await?;
        assert_eq!(repo.read_blob(&key).await?, bytes);
        assert!(get_snapshot(
            &meta,
            repo.as_ref(),
            Scope::DEFAULT_TEAM,
            &next_id.to_string()
        )
        .await?
        .is_some());
        server.close().await;
        Ok(())
    }
}

#[cfg(test)]
mod posix_tests;

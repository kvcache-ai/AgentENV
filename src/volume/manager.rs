use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use agentenv_domain::{
    is_valid_volume_component, Scope, TeamId, VolumeFilesystem, VolumeLeaseOp, VolumeMode,
    VolumeRecord, VolumeStatus,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use tracing::{debug, info, warn};
use uuid::Uuid;

use super::backing::LocalVolumeBackingStore;
use super::error::VolumeError;
use crate::layer::{LayerRef, PreparedLayerUpload};
use crate::metadata::{commit_with_layer_restore, MetaClient, MetaError};
use crate::repository::{Repository, RepositoryError};
use crate::types::ExtraDrive;

pub const DEFAULT_VOLUME_SIZE_MB: u64 = 64 * 1024;
pub const DEFAULT_VOLUME_PAGE_SIZE: usize = 100;

/// Mutually exclusive data source for creating a new volume.
enum VolumeSource<'a> {
    Empty,
    Clone {
        reference: String,
        expected_owner: Option<&'a str>,
    },
    CloneRecord(Box<VolumeRecord>),
    ImageConfig(PathBuf),
}

struct CreateVolumeSpec<'a> {
    team_id: TeamId,
    name: String,
    mode: VolumeMode,
    source: VolumeSource<'a>,
    size_mb: u64,
    reserved_owner: Option<&'a str>,
    filesystem: Option<VolumeFilesystem>,
}

pub(crate) struct SnapshotVolumeSpec<'a> {
    pub(crate) team_id: TeamId,
    pub(crate) name: String,
    pub(crate) mode: VolumeMode,
    pub(crate) size_mb: u64,
    pub(crate) backing_layers: Vec<LayerRef>,
    pub(crate) owner: Option<&'a str>,
    pub(crate) filesystem: VolumeFilesystem,
}

#[derive(Clone, Copy, Debug)]
pub struct VolumeLimits {
    pub max_size_mb: u64,
    pub max_mounts: usize,
}

impl Default for VolumeLimits {
    fn default() -> Self {
        let config = crate::cfg::VolumeConfig::default();
        Self {
            max_size_mb: config.max_size_mb,
            max_mounts: config.max_volume_count,
        }
    }
}

#[derive(Clone)]
pub struct VolumeManager {
    pub(super) backings: LocalVolumeBackingStore,
    repository: Arc<dyn Repository>,
    meta: MetaClient,
    limits: VolumeLimits,
}

impl VolumeManager {
    pub fn open_with_metadata(
        volumes_root: impl Into<PathBuf>,
        repository: Arc<dyn Repository>,
        meta: MetaClient,
    ) -> Self {
        Self::open_with_metadata_and_limits(volumes_root, repository, meta, VolumeLimits::default())
    }

    pub fn open_with_metadata_and_limits(
        volumes_root: impl Into<PathBuf>,
        repository: Arc<dyn Repository>,
        meta: MetaClient,
        mut limits: VolumeLimits,
    ) -> Self {
        limits.max_mounts = limits.max_mounts.min(crate::cfg::MAX_VOLUME_MOUNTS);
        Self {
            backings: LocalVolumeBackingStore::new(volumes_root.into()),
            repository,
            meta,
            limits,
        }
    }

    /// Removes node-local backing directories under `<volumes>/data/<id>` whose
    /// volume records no longer exist in shared metadata (e.g. deleted from
    /// another node). Fails closed on metadata errors and skips in-flight
    /// creations/materializations.
    pub async fn reclaim_orphaned_local_backings(&self) -> anyhow::Result<usize> {
        let data_root = self.backings.data_root();
        let mut entries = match tokio::fs::read_dir(&data_root).await {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(error) => return Err(error.into()),
        };
        let mut reclaimed = 0usize;
        while let Some(entry) = entries.next_entry().await? {
            let file_type = match entry.file_type().await {
                Ok(file_type) => file_type,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            if !file_type.is_dir() {
                continue;
            }
            let Some(volume_id) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if !volume_id.starts_with("vol_") || !is_valid_volume_component(&volume_id) {
                continue;
            }
            if self.backings.is_creating(&volume_id) {
                continue;
            }
            match self.meta.get_volume_by_id(volume_id.clone()).await {
                Ok(Some(_)) => continue,
                Err(error) => {
                    warn!(
                        %volume_id,
                        %error,
                        "skipping orphaned volume backing check due to metadata error"
                    );
                    continue;
                }
                Ok(None) => {}
            }
            if self.backings.is_creating(&volume_id) {
                continue;
            }
            self.backings.evict_cached(&volume_id).await;
            let path = entry.path();
            match tokio::fs::remove_dir_all(&path).await {
                Ok(()) => {
                    reclaimed += 1;
                    info!(
                        %volume_id,
                        path = %path.display(),
                        "reclaimed orphaned node-local volume backing"
                    );
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    warn!(
                        %volume_id,
                        path = %path.display(),
                        %error,
                        "failed to remove orphaned node-local volume backing"
                    );
                }
            }
        }
        Ok(reclaimed)
    }

    /// Periodically reclaims node-local backing directories for volumes deleted
    /// by peer nodes.
    pub fn start_local_backing_reclaimer(
        self: &Arc<Self>,
        interval: Duration,
    ) -> tokio::task::JoinHandle<()> {
        let manager = Arc::clone(self);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                if let Err(error) = manager.reclaim_orphaned_local_backings().await {
                    warn!(
                        error = %format_args!("{error:#}"),
                        "periodic orphaned volume backing cleanup failed"
                    );
                }
            }
        })
    }

    pub fn limits(&self) -> VolumeLimits {
        self.limits
    }

    /// Finds a volume by ID, or by name within the scope's team.
    pub async fn get(&self, scope: Scope, reference: &str) -> Result<VolumeRecord, VolumeError> {
        let record = self
            .meta
            .get_volume(scope, reference.to_owned())
            .await
            .map_err(meta_error)?
            .ok_or_else(|| VolumeError::NotFound(reference.to_owned()))?;
        validate_volume_id(&record.id)?;
        Ok(record)
    }

    /// Finds a volume of any team by ID, for server paths that act on a
    /// volume a sandbox or a snapshot already holds.
    pub(crate) async fn get_by_id(&self, volume_id: &str) -> Result<VolumeRecord, VolumeError> {
        let record = self
            .meta
            .get_volume_by_id(volume_id.to_owned())
            .await
            .map_err(meta_error)?
            .ok_or_else(|| VolumeError::NotFound(volume_id.to_owned()))?;
        validate_volume_id(&record.id)?;
        Ok(record)
    }

    pub async fn list_page(
        &self,
        scope: Scope,
        next_token: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<VolumeRecord>, Option<String>), VolumeError> {
        if limit == 0 {
            return Err(VolumeError::InvalidPageLimit);
        }
        let after_volume_id = next_token.map(decode_volume_cursor).transpose()?;
        let limit = u32::try_from(limit).unwrap_or(u32::MAX);
        let (records, next_volume_id) = self
            .meta
            .list_volumes(scope, after_volume_id, limit)
            .await
            .map_err(meta_error)?;
        for record in &records {
            validate_volume_id(&record.id)?;
        }
        Ok((records, next_volume_id.map(encode_volume_cursor)))
    }

    pub fn data_dir(&self, volume_id: &str) -> PathBuf {
        self.backings.data_dir(volume_id)
    }

    pub async fn local_backing(&self, record: &VolumeRecord) -> Option<PathBuf> {
        self.backings.local_backing(record).await
    }

    pub async fn materialize_backing(
        &self,
        reference: &str,
    ) -> Result<Option<PathBuf>, VolumeError> {
        let record = self.get_by_id(reference).await?;
        self.backings
            .materialize(self.repository.as_ref(), &record)
            .await
    }

    /// Materializes `record`'s backing on this node and builds its runtime [`ExtraDrive`].
    pub async fn prepare_mount_drive(
        &self,
        record: &VolumeRecord,
        mount_path: PathBuf,
    ) -> Result<ExtraDrive, VolumeError> {
        let image_config_path = self
            .backings
            .materialize(self.repository.as_ref(), record)
            .await?
            .ok_or_else(|| {
                VolumeError::Storage(format!("volume {} has no backing image", record.id))
            })?;
        let virtual_size = record
            .size_mb
            .checked_mul(1024 * 1024)
            .ok_or_else(|| VolumeError::InvalidMount("volume size is too large".to_owned()))?;
        let drive = ExtraDrive::try_new_overlaybd_with_mount_path(
            record.id.clone(),
            image_config_path,
            record.mode == VolumeMode::ReadOnly,
            mount_path,
            None::<PathBuf>,
        )
        .and_then(|drive| drive.try_with_virtual_size(virtual_size))
        .map_err(|error| VolumeError::InvalidMount(error.to_string()))?;
        let snapshot_output_dir =
            (record.mode == VolumeMode::Exclusive).then(|| self.data_dir(&record.id));
        Ok(drive.with_volume_snapshot_output_dir(snapshot_output_dir))
    }

    pub async fn create(
        &self,
        team_id: TeamId,
        name: String,
        mode: VolumeMode,
        from_volume: Option<String>,
        source_config: Option<PathBuf>,
        size_mb: u64,
    ) -> Result<VolumeRecord, VolumeError> {
        let source = match (from_volume, source_config) {
            (Some(_), Some(_)) => return Err(VolumeError::MultipleSources),
            (Some(reference), None) => VolumeSource::Clone {
                reference,
                expected_owner: None,
            },
            (None, Some(path)) => VolumeSource::ImageConfig(path),
            (None, None) => VolumeSource::Empty,
        };
        self.create_volume(CreateVolumeSpec {
            team_id,
            name,
            mode,
            source,
            size_mb,
            reserved_owner: None,
            filesystem: None,
        })
        .await
    }

    /// Creates a Windows NTFS volume or read-only clone of a cleanly detached
    /// NTFS generation.
    pub async fn create_ntfs(
        &self,
        team_id: TeamId,
        name: String,
        mode: VolumeMode,
        from_volume: Option<String>,
        size_mb: Option<u64>,
    ) -> Result<VolumeRecord, VolumeError> {
        let (source, size_mb) = match from_volume {
            Some(reference) => {
                let parent = self
                    .get(Scope::of_owner(team_id), &reference)
                    .await
                    .map_err(|error| match error {
                        VolumeError::NotFound(_) => VolumeError::SourceNotFound(reference),
                        other => other,
                    })?;
                let size_mb = size_mb.unwrap_or(parent.size_mb);
                (VolumeSource::CloneRecord(Box::new(parent)), size_mb)
            }
            None => {
                if mode == VolumeMode::ReadOnly {
                    return Err(VolumeError::NotCleanlyDetached);
                }
                (
                    VolumeSource::Empty,
                    size_mb.unwrap_or(DEFAULT_VOLUME_SIZE_MB),
                )
            }
        };
        self.create_volume(CreateVolumeSpec {
            team_id,
            name,
            mode,
            source,
            size_mb,
            reserved_owner: None,
            filesystem: Some(VolumeFilesystem::Ntfs),
        })
        .await
    }

    pub(crate) async fn release_after_shutdown(
        &self,
        team_id: TeamId,
        owner: &str,
        volume_ids: &[String],
    ) -> Result<(), VolumeError> {
        for id in volume_ids {
            self.meta
                .update_volume_lease(
                    Scope::of_owner(team_id),
                    id.clone(),
                    VolumeLeaseOp::ReleaseClean {
                        owner: owner.to_owned(),
                    },
                )
                .await
                .map_err(meta_error)?;
        }
        Ok(())
    }

    /// Creates a system-owned read-only clone with a deterministic `id`.
    pub(crate) async fn create_system_readonly_clone(
        &self,
        id: &str,
        name: String,
        source: &VolumeRecord,
    ) -> Result<VolumeRecord, VolumeError> {
        let record = VolumeRecord {
            id: id.to_owned(),
            team_id: source.team_id,
            name,
            mode: VolumeMode::ReadOnly,
            size_mb: source.size_mb,
            status: VolumeStatus::Ready,
            reserved_by_sandbox_id: None,
            backing_layers: source.backing_layers.clone(),
            read_only_mounts: Vec::new(),
            filesystem: source.filesystem,
            clean_detach_layers: None,
        };
        self.create_volume_in_meta(record.clone(), Some(source.id.clone()), &[])
            .await?;
        Ok(record)
    }

    /// Creates a writable volume pre-reserved to `owner` without uploading an unchanged backing.
    pub(crate) async fn create_reserved(
        &self,
        team_id: TeamId,
        name: String,
        from_volume: Option<VolumeRecord>,
        size_mb: u64,
        owner: &str,
    ) -> Result<VolumeRecord, VolumeError> {
        let source = match from_volume {
            Some(parent) => VolumeSource::CloneRecord(Box::new(parent)),
            None => VolumeSource::Empty,
        };
        self.create_volume(CreateVolumeSpec {
            team_id,
            name,
            mode: VolumeMode::Exclusive,
            source,
            size_mb,
            reserved_owner: Some(owner),
            filesystem: None,
        })
        .await
    }

    /// Atomically replaces `backing_layers` on an unmounted read-only volume,
    /// releasing superseded layer heads for GC.
    pub(crate) async fn replace_backing_layers(
        &self,
        record: &mut VolumeRecord,
        backing_layers: Vec<LayerRef>,
    ) -> Result<(), VolumeError> {
        record.status = VolumeStatus::Ready;
        record.backing_layers = backing_layers;
        self.persist_catalog(record, &[]).await
    }

    fn validate_volume_params(&self, name: &str, size_mb: u64) -> Result<(), VolumeError> {
        validate_name(name)?;
        if size_mb == 0 {
            return Err(VolumeError::InvalidSize);
        }
        if size_mb > self.limits.max_size_mb {
            return Err(VolumeError::SizeLimitExceeded {
                max_size_mb: self.limits.max_size_mb,
            });
        }
        Ok(())
    }

    async fn validate_new_volume(
        &self,
        team_id: TeamId,
        name: &str,
        size_mb: u64,
    ) -> Result<(), VolumeError> {
        self.validate_volume_params(name, size_mb)?;
        match self.get(Scope::of_owner(team_id), name).await {
            Ok(_) => Err(VolumeError::NameConflict(name.to_owned())),
            Err(VolumeError::NotFound(_)) => Ok(()),
            Err(error) => Err(error),
        }
    }

    async fn create_volume(&self, spec: CreateVolumeSpec<'_>) -> Result<VolumeRecord, VolumeError> {
        let CreateVolumeSpec {
            team_id,
            name,
            mode,
            source,
            size_mb,
            reserved_owner,
            filesystem,
        } = spec;
        self.validate_new_volume(team_id, &name, size_mb).await?;

        let id = format!("vol_{}", Uuid::now_v7().simple());
        let _creating_guard = self.backings.track_creating(&id);
        debug!(volume_id = %id, mode = ?mode, size_mb, "creating volume");
        let mut backing_layers = Vec::new();
        let mut cloned_from_id = None;
        let check_clone = |parent: &VolumeRecord| -> Result<VolumeFilesystem, VolumeError> {
            if filesystem.is_some_and(|requested| requested != parent.filesystem) {
                return Err(VolumeError::FilesystemMismatch);
            }
            if parent.filesystem == VolumeFilesystem::Ntfs
                && mode == VolumeMode::ReadOnly
                && parent
                    .clean_detach_layers
                    .as_deref()
                    .is_none_or(|layers| layers != parent.backing_layers.as_slice())
            {
                return Err(VolumeError::NotCleanlyDetached);
            }
            Ok(parent.filesystem)
        };
        let (backing_image_config, resolved_filesystem) = match source {
            VolumeSource::Clone {
                reference,
                expected_owner,
            } => {
                let parent = self
                    .get(Scope::of_owner(team_id), &reference)
                    .await
                    .map_err(|error| match error {
                        VolumeError::NotFound(_) => VolumeError::SourceNotFound(reference),
                        other => other,
                    })?;
                let fs = check_clone(&parent)?;
                let config = self
                    .prepare_clone_source(
                        &id,
                        parent,
                        expected_owner,
                        size_mb,
                        &mut backing_layers,
                        &mut cloned_from_id,
                    )
                    .await?;
                (config, fs)
            }
            VolumeSource::CloneRecord(parent) => {
                let fs = check_clone(&parent)?;
                let config = self
                    .prepare_clone_source(
                        &id,
                        *parent,
                        None,
                        size_mb,
                        &mut backing_layers,
                        &mut cloned_from_id,
                    )
                    .await?;
                (config, fs)
            }
            VolumeSource::ImageConfig(source_config) => (
                Some(self.backings.create_child(&id, &source_config).await?),
                filesystem.unwrap_or(VolumeFilesystem::Ext4),
            ),
            VolumeSource::Empty => {
                let fs = filesystem.unwrap_or(VolumeFilesystem::Ext4);
                let config = if fs == VolumeFilesystem::Ntfs {
                    self.backings.create_empty_ntfs(&id, size_mb).await?
                } else {
                    self.backings.create_empty(&id, size_mb).await?
                };
                (Some(config), fs)
            }
        };
        if resolved_filesystem == VolumeFilesystem::Ntfs {
            super::ntfs::validate_size(size_mb)?;
        }

        let mut record = VolumeRecord {
            id,
            team_id,
            name,
            mode,
            size_mb,
            status: VolumeStatus::Ready,
            reserved_by_sandbox_id: reserved_owner.map(str::to_owned),
            backing_layers,
            read_only_mounts: Vec::new(),
            filesystem: resolved_filesystem,
            clean_detach_layers: None,
        };
        let create_result = async {
            let uploads = if reserved_owner.is_none() {
                self.publish_backing(&mut record, backing_image_config.as_deref())
                    .await?
            } else {
                Vec::new()
            };
            let committed = self
                .create_volume_in_meta(record.clone(), cloned_from_id, &uploads)
                .await?;
            record = committed;
            if let Some(path) = backing_image_config.clone() {
                self.backings.cache(&record, path).await;
            }
            Ok(())
        }
        .await;
        if let Err(error) = create_result {
            if let Some(config) = backing_image_config.as_ref() {
                if let Some(directory) = config.parent() {
                    let _ = tokio::fs::remove_dir_all(directory).await;
                }
            }
            return Err(error);
        }
        info!(
            volume_id = %record.id,
            mode = ?record.mode,
            size_mb = record.size_mb,
            "volume created"
        );
        Ok(record)
    }

    async fn prepare_clone_source(
        &self,
        child_id: &str,
        parent: VolumeRecord,
        expected_owner: Option<&str>,
        size_mb: u64,
        backing_layers: &mut Vec<LayerRef>,
        cloned_from_id: &mut Option<String>,
    ) -> Result<Option<PathBuf>, VolumeError> {
        match parent.status {
            VolumeStatus::Uploading => return Err(VolumeError::Uploading(parent.id.clone())),
            VolumeStatus::Failed => return Err(VolumeError::Failed(parent.id.clone())),
            VolumeStatus::Ready => {}
        }
        if let Some(owner) = parent.reserved_by_sandbox_id.as_deref() {
            if expected_owner != Some(owner) {
                return Err(VolumeError::Reserved(owner.to_owned()));
            }
        }
        if parent.size_mb != size_mb {
            return Err(VolumeError::SizeMismatch);
        }
        if parent.reserved_by_sandbox_id.is_none() && !parent.backing_layers.is_empty() {
            // Let SQL atomically copy the parent's current committed layers under FOR SHARE
            // and attach the child's layer heads in the same transaction.
            *cloned_from_id = Some(parent.id);
            return Ok(None);
        }
        if !parent.backing_layers.is_empty() {
            *cloned_from_id = Some(parent.id.clone());
            *backing_layers = parent.backing_layers.clone();
        }
        let parent_config = self
            .backings
            .materialize(self.repository.as_ref(), &parent)
            .await?;
        match parent_config.as_ref() {
            Some(path) => Ok(Some(self.backings.create_child(child_id, path).await?)),
            None => Ok(None),
        }
    }

    pub async fn delete(&self, scope: Scope, reference: &str) -> Result<(), VolumeError> {
        debug!(%reference, "deleting volume");
        let Some(volume_id) = self
            .meta
            .delete_volume(scope, reference.to_owned())
            .await
            .map_err(meta_error)?
        else {
            return Err(VolumeError::NotFound(reference.to_owned()));
        };
        self.backings.remove_and_clean(&volume_id).await;
        info!(%volume_id, "volume deleted");
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn create_child_for_owner(
        &self,
        team_id: TeamId,
        reference: &str,
        name: String,
        mode: VolumeMode,
        size_mb: u64,
        source_owner: &str,
        child_owner: &str,
    ) -> Result<VolumeRecord, VolumeError> {
        self.create_volume(CreateVolumeSpec {
            team_id,
            name,
            mode,
            source: VolumeSource::Clone {
                reference: reference.to_owned(),
                expected_owner: Some(source_owner),
            },
            size_mb,
            reserved_owner: Some(child_owner),
            filesystem: None,
        })
        .await
    }

    pub(crate) async fn create_from_snapshot(
        &self,
        spec: SnapshotVolumeSpec<'_>,
    ) -> Result<VolumeRecord, VolumeError> {
        if spec.backing_layers.is_empty() {
            return Err(VolumeError::EmptySnapshotLayers);
        }
        self.validate_volume_params(&spec.name, spec.size_mb)?;

        let (reserved_by_sandbox_id, read_only_mounts) = match (spec.mode, spec.owner) {
            (VolumeMode::Exclusive, Some(owner)) => (Some(owner.to_owned()), Vec::new()),
            (VolumeMode::ReadOnly, Some(owner)) => (None, vec![owner.to_owned()]),
            (_, None) => (None, Vec::new()),
        };
        let record = VolumeRecord {
            id: format!("vol_{}", Uuid::now_v7().simple()),
            team_id: spec.team_id,
            name: spec.name,
            mode: spec.mode,
            size_mb: spec.size_mb,
            status: VolumeStatus::Ready,
            reserved_by_sandbox_id,
            backing_layers: spec.backing_layers,
            read_only_mounts,
            filesystem: spec.filesystem,
            clean_detach_layers: None,
        };
        debug!(
            volume_id = %record.id,
            mode = ?record.mode,
            size_mb = record.size_mb,
            "creating volume from snapshot"
        );
        self.create_volume_in_meta(record.clone(), None, &[])
            .await?;
        info!(
            volume_id = %record.id,
            mode = ?record.mode,
            size_mb = record.size_mb,
            "volume created from snapshot"
        );
        Ok(record)
    }

    pub(crate) async fn snapshot_volume_state(
        &self,
        reference: &str,
    ) -> Result<VolumeRecord, VolumeError> {
        let mut parent = self.get_by_id(reference).await?;
        // Read-only volumes are immutable; their committed layers are already in SQL.
        if parent.reserved_by_sandbox_id.is_none()
            && parent.mode == VolumeMode::ReadOnly
            && !parent.backing_layers.is_empty()
        {
            return Ok(parent);
        }
        // A running sandbox restacks its volume upper into this same local
        // image config before capture. Publish that latest state before making
        // the logical volume snapshot.
        let owner = parent.reserved_by_sandbox_id.clone();
        if let Some(owner) = owner.as_deref() {
            self.recover_backing_record(owner, &mut parent).await?;
            self.publish_owned_backing(&mut parent).await?;
        } else {
            let local_backing = self.local_backing(&parent).await;
            let uploads = self
                .publish_backing(&mut parent, local_backing.as_deref())
                .await?;
            self.persist_catalog(&parent, &uploads).await?;
            if let Some(path) = local_backing {
                self.backings.cache(&parent, path).await;
            }
        }
        Ok(parent)
    }

    /// Atomically validates readiness, acquires a lease for `owner`, and returns
    /// the latest locked [`VolumeRecord`] so callers always materialize the
    /// committed backing layers from the previous owner.
    pub async fn reserve(
        &self,
        scope: Scope,
        reference: &str,
        owner: &str,
    ) -> Result<VolumeRecord, VolumeError> {
        let record = self
            .meta
            .update_volume_lease(
                scope,
                reference.to_owned(),
                VolumeLeaseOp::Acquire {
                    owner: owner.to_owned(),
                },
            )
            .await
            .map_err(meta_error)?
            .ok_or_else(|| VolumeError::NotFound(reference.to_owned()))?;
        debug!(volume_id = %record.id, mode = ?record.mode, "volume reserved");
        Ok(record)
    }

    pub async fn release_for(&self, owner: &str, volume_ids: &[String]) -> Result<(), VolumeError> {
        for volume_id in volume_ids {
            self.meta
                .release_volume_lease(volume_id.clone(), owner.to_owned())
                .await
                .map_err(meta_error)?;
            debug!(volume_id = %volume_id, %owner, "volume reservation released");
        }
        Ok(())
    }

    /// Keep an incomplete capture unavailable after its sandbox is stopped.
    pub(crate) async fn fail_backings(
        &self,
        owner: &str,
        volume_ids: &[String],
    ) -> Result<(), VolumeError> {
        for volume_id in volume_ids {
            let mut record = self.get_by_id(volume_id).await?;
            if record.reserved_by_sandbox_id.as_deref() == Some(owner) {
                record.status = VolumeStatus::Failed;
                self.persist_catalog(&record, &[]).await?;
            }
        }
        Ok(())
    }

    async fn recover_backing_record(
        &self,
        owner: &str,
        record: &mut VolumeRecord,
    ) -> Result<(), VolumeError> {
        if self.local_backing(record).await.is_some() {
            return Ok(());
        }
        let path = self.data_dir(&record.id).join("image.json");
        let exists = tokio::fs::try_exists(&path)
            .await
            .map_err(|error| VolumeError::Storage(error.to_string()))?;
        if !exists {
            record.status = VolumeStatus::Failed;
            if let Err(error) = self.persist_catalog(record, &[]).await {
                warn!(
                    volume_id = %record.id,
                    %error,
                    "failed to persist volume failure status"
                );
            }
            warn!(
                volume_id = %record.id,
                path = %path.display(),
                "reserved volume backing is missing"
            );
            return Err(VolumeError::Storage(format!(
                "local backing for reserved volume '{}' is missing",
                record.id
            )));
        }
        debug!(volume_id = %record.id, %owner, "volume backing recovered");
        self.backings.cache(record, path).await;
        Ok(())
    }

    /// Restores deterministic node-local config paths after a server restart.
    pub async fn recover_backings(
        &self,
        owner: &str,
        volume_ids: &[String],
    ) -> Result<(), VolumeError> {
        for volume_id in volume_ids {
            let mut record = self.get_by_id(volume_id).await?;
            if record.reserved_by_sandbox_id.as_deref() == Some(owner) {
                self.recover_backing_record(owner, &mut record).await?;
            }
        }
        Ok(())
    }

    pub async fn recover_and_publish_backings(
        &self,
        owner: &str,
        volume_ids: &[String],
    ) -> Result<(), VolumeError> {
        let mut owned = Vec::with_capacity(volume_ids.len());
        for volume_id in volume_ids {
            let mut record = self.get_by_id(volume_id).await?;
            if record.reserved_by_sandbox_id.as_deref() == Some(owner) {
                self.recover_backing_record(owner, &mut record).await?;
                owned.push(record);
            }
        }
        for mut record in owned {
            self.publish_owned_backing(&mut record).await?;
        }
        Ok(())
    }

    async fn publish_owned_backing(&self, record: &mut VolumeRecord) -> Result<(), VolumeError> {
        // Publish the state transition before uploading any writable
        // upper layer so other nodes cannot mount stale content.
        record.status = VolumeStatus::Uploading;
        if let Err(error) = self.persist_catalog(record, &[]).await {
            self.mark_publication_failed(record.clone(), "mark_uploading", &error)
                .await;
            return Err(error);
        }
        let local_backing = self.local_backing(record).await;
        debug!(volume_id = %record.id, "publishing volume backing");
        let uploads = match self.publish_backing(record, local_backing.as_deref()).await {
            Ok(uploads) => uploads,
            Err(error) => {
                self.mark_publication_failed(record.clone(), "publish_backing", &error)
                    .await;
                return Err(error);
            }
        };
        record.status = VolumeStatus::Ready;
        if let Err(error) = self.persist_catalog(record, &uploads).await {
            self.mark_publication_failed(record.clone(), "mark_ready", &error)
                .await;
            return Err(error);
        }
        info!(
            volume_id = %record.id,
            layer_count = record.backing_layers.len(),
            "volume backing published"
        );
        if let Some(path) = local_backing {
            self.backings.cache(record, path).await;
        }
        Ok(())
    }

    async fn mark_publication_failed(
        &self,
        mut record: VolumeRecord,
        stage: &'static str,
        error: &VolumeError,
    ) {
        record.status = VolumeStatus::Failed;
        if let Err(status_error) = self.persist_catalog(&record, &[]).await {
            warn!(
                volume_id = %record.id,
                error = %status_error,
                "failed to persist volume failure status"
            );
        }
        warn!(
            volume_id = %record.id,
            stage,
            %error,
            "volume backing publication failed"
        );
    }

    async fn publish_backing(
        &self,
        record: &mut VolumeRecord,
        local_backing: Option<&Path>,
    ) -> Result<Vec<PreparedLayerUpload>, VolumeError> {
        if let Some(path) = local_backing {
            let (layers, uploads) =
                crate::repository::store_disk_layers_with_uploads(self.repository.as_ref(), path)
                    .await
                    .map_err(repository_error)?;
            record.backing_layers = layers;
            return Ok(uploads);
        }
        Ok(Vec::new())
    }

    async fn create_volume_in_meta(
        &self,
        record: VolumeRecord,
        from_volume_id: Option<String>,
        uploads: &[PreparedLayerUpload],
    ) -> Result<VolumeRecord, VolumeError> {
        let managed = managed_layers(&record.backing_layers);
        let has_source = from_volume_id.is_some();
        commit_with_layer_restore(
            self.repository.as_ref(),
            &managed,
            uploads,
            |error| match error {
                MetaError::VolumeNotFound { lookup } if has_source => {
                    VolumeError::SourceNotFound(lookup)
                }
                other => meta_error(other),
            },
            repository_error,
            |restored| {
                let record = record.clone();
                let from_volume_id = from_volume_id.clone();
                async move {
                    self.meta
                        .create_volume(record, from_volume_id, restored)
                        .await
                }
            },
        )
        .await
    }

    pub(super) async fn persist_catalog(
        &self,
        record: &VolumeRecord,
        uploads: &[PreparedLayerUpload],
    ) -> Result<(), VolumeError> {
        let managed = managed_layers(&record.backing_layers);
        commit_with_layer_restore(
            self.repository.as_ref(),
            &managed,
            uploads,
            meta_error,
            repository_error,
            |restored| {
                let record = record.clone();
                async move { self.meta.update_volume(record, restored).await }
            },
        )
        .await?;
        Ok(())
    }
}

fn repository_error(error: RepositoryError) -> VolumeError {
    VolumeError::Storage(error.to_string())
}

fn managed_layers(layers: &[LayerRef]) -> Vec<&agentenv_domain::ManagedLayerRef> {
    layers
        .iter()
        .filter_map(|layer| match layer {
            LayerRef::Managed(layer) => Some(layer),
            LayerRef::External(_) => None,
        })
        .collect()
}

fn meta_error(error: MetaError) -> VolumeError {
    match error {
        MetaError::VolumeNotFound { lookup } => VolumeError::NotFound(lookup),
        MetaError::VolumeNameConflict { name } => VolumeError::NameConflict(name),
        MetaError::VolumeReserved { owner, .. } => VolumeError::Reserved(owner),
        MetaError::VolumeNotReady {
            id,
            status: VolumeStatus::Uploading,
        } => VolumeError::Uploading(id),
        MetaError::VolumeNotReady { id, .. } => VolumeError::Failed(id),
        other => VolumeError::Storage(other.to_string()),
    }
}

fn encode_volume_cursor(volume_id: String) -> String {
    URL_SAFE_NO_PAD.encode(volume_id)
}

fn decode_volume_cursor(token: &str) -> Result<String, VolumeError> {
    let bytes = URL_SAFE_NO_PAD
        .decode(token)
        .map_err(|_| VolumeError::InvalidNextToken)?;
    let volume_id = String::from_utf8(bytes).map_err(|_| VolumeError::InvalidNextToken)?;
    validate_volume_id(&volume_id).map_err(|_| VolumeError::InvalidNextToken)?;
    Ok(volume_id)
}

fn validate_name(name: &str) -> Result<(), VolumeError> {
    if is_valid_volume_component(name) {
        Ok(())
    } else {
        Err(VolumeError::InvalidName)
    }
}

fn validate_volume_id(id: &str) -> Result<(), VolumeError> {
    if is_valid_volume_component(id) {
        Ok(())
    } else {
        Err(VolumeError::Storage(format!("invalid volume id '{id}'")))
    }
}

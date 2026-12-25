//! Persisted launch settings shared by sandbox backends.
//!
//! A backend's own config embeds [`SandboxCommonConfig`] with
//! `#[serde(flatten)]`, so these fields keep their place in persisted paused
//! states and snapshot configs.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

use crate::cfg::{AppConfig, ConfigManager, EnvdConfig, ToolsConfig};
use crate::sandbox::{
    validate_drive_id, CustomExtensionParams, EnvdAccessToken, ExtraDrive, GuestMetadata,
    OverlaybdConfig, SandboxLaunchConfig, SandboxNetworkPolicy, SnapshotRuntimeManifest,
};
use crate::snapshot::{SnapshotHandle, SnapshotRecord};
use crate::types::SandboxId;

/// Extra drives are exposed as `/dev/vdc..=/dev/vdz`.
pub(crate) const MAX_EXTRA_DRIVES: usize = (b'z' - b'c' + 1) as usize;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SandboxCommonConfig {
    /// Immutable release version of the complete tools drive.
    pub tools_drive_version: String,
    /// Optional parent directory for this sandbox's runtime working directory.
    /// This is a host-side directory containing VMM sockets/symlinks/logs and
    /// OverlayBD writable upper layer files; it is unrelated to the guest default workdir.
    /// When omitted, the system temp directory is used.
    #[serde(rename = "firecracker_work_base_dir")]
    pub work_base_dir: Option<PathBuf>,
    /// Base directory for serial output.
    /// The actual serial output files will be created under `{serial_output_base_dir}/{sandbox_id}/`.
    ///
    /// Used only when logging is enabled. Overridden by explicit stdout/stderr destinations.
    pub serial_output_base_dir: Option<PathBuf>,
    pub envd_version: String,
    /// Control plane port inside the VM (default: 49983).
    pub control_plane_port: u16,
    pub env_vars: Option<HashMap<String, String>>,
    pub default_workdir: Option<String>,
    pub default_user: Option<String>,
    /// Startup metadata delivered to the guest.
    #[serde(rename = "mmds_metadata")]
    pub guest_metadata: Option<GuestMetadata>,
    /// OverlayBD config for the sandbox user rootfs drive.
    pub rootfs_image_config: Option<OverlaybdConfig>,
    /// Virtual size of the sandbox user rootfs block device in bytes.
    pub rootfs_virtual_size: Option<u64>,
    #[serde(default)]
    pub rootfs_allow_shrink: bool,
    /// Per-sandbox cap on how many MiB may be written into the rootfs upper
    /// before writes fail with ENOSPC. `None` uses the node default
    /// (`machine.disk.default_upper_write_mib`). The serde default keeps older
    /// persisted paused states compatible.
    #[serde(default)]
    pub rootfs_upper_write_mib: Option<u64>,
    /// Upper write budget the rootfs had consumed when this snapshot was
    /// captured. The restack that produced the snapshot sealed the old upper
    /// into a layer, so a resume restores this into the fresh upper it
    /// creates instead of starting the budget over. The serde default keeps
    /// older persisted states compatible.
    #[serde(default)]
    pub rootfs_upper_write_consumed: Option<u64>,
    pub extra_drives: Vec<ExtraDrive>,
    pub network_policy: Option<SandboxNetworkPolicy>,
    /// Opaque user-provided JSON passed through to the custom extension
    /// start-fresh / start-resume hooks. Persisted with snapshot configs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_extension_params: Option<CustomExtensionParams>,
    /// User-provided sandbox metadata retained across pause/resume.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_metadata: Option<HashMap<String, String>>,
    /// Team that owns the sandbox, retained across pause/resume for the
    /// custom extension hooks. Paused records predating tenancy are admin's.
    #[serde(default)]
    pub team_id: crate::types::TeamId,
    /// Effective disk I/O rate limit for the user rootfs drive. Carried in the
    /// common config so fresh boot and snapshot resume apply the same config
    /// and it persists across pause/resume, instead of each path reaching for
    /// the process-global config.
    #[serde(default)]
    pub disk_rate_limit: crate::cfg::DiskRateLimitConfig,
    /// Runtime-only envd credential. It is re-derived from sandbox metadata on
    /// resume and is intentionally excluded from persisted snapshot configs.
    #[serde(skip)]
    pub envd_access_token: Option<EnvdAccessToken>,
}

impl SandboxCommonConfig {
    pub fn new(tools_drive_version: String) -> Self {
        Self {
            tools_drive_version,
            work_base_dir: None,
            serial_output_base_dir: None,
            envd_version: EnvdConfig::default().version,
            control_plane_port: ToolsConfig::default().control_plane_port,
            env_vars: None,
            default_workdir: None,
            default_user: None,
            guest_metadata: None,
            rootfs_image_config: None,
            rootfs_virtual_size: None,
            rootfs_allow_shrink: false,
            rootfs_upper_write_mib: None,
            rootfs_upper_write_consumed: None,
            extra_drives: Vec::new(),
            network_policy: None,
            custom_extension_params: None,
            user_metadata: None,
            team_id: crate::types::TeamId::default(),
            disk_rate_limit: crate::cfg::DiskRateLimitConfig::default(),
            envd_access_token: None,
        }
    }

    pub fn from_app_config(config: &AppConfig) -> Result<Self> {
        let mut common = Self::new(config.resolved_tools_version().to_string());
        common.envd_version = config.envd.version.clone();
        common.disk_rate_limit = config.machine.disk_rate_limit.clone();
        common.rootfs_allow_shrink = config.ublk.overlaybd.allow_shrink;
        common.control_plane_port = config.tools.control_plane_port;
        common.work_base_dir = config.firecracker.work_dir.clone();
        common.serial_output_base_dir =
            Self::resolve_serial_output_dir(config.firecracker.serial_dir.clone())?;
        Ok(common)
    }

    pub(crate) fn resolved_tools_drive_path(&self, config: &AppConfig) -> Result<PathBuf> {
        if self.tools_drive_version.trim().is_empty() {
            anyhow::bail!(
                "sandbox state does not record a tools drive version; migrate its persisted metadata before resuming it"
            );
        }
        config
            .resolved_tools_drive_path_for_version(&self.tools_drive_version)
            .with_context(|| {
                format!(
                    "resolve tools drive version '{}' under dependency root {}",
                    self.tools_drive_version,
                    config.deps_path.display()
                )
            })
    }

    pub(crate) fn validate_persisted_artifacts(&self) -> Result<()> {
        validate_overlaybd_extra_drive_set(&self.extra_drives)?;
        if matches!(self.rootfs_virtual_size, Some(0)) {
            anyhow::bail!("rootfs virtual size must be non-zero");
        }
        if matches!(self.rootfs_upper_write_mib, Some(0)) {
            anyhow::bail!("rootfs upper write limit must be non-zero when set");
        }
        if let Some(mib) = self.rootfs_upper_write_mib {
            if mib.checked_mul(1024 * 1024).is_none() {
                anyhow::bail!("rootfs upper write limit is too large to convert to bytes");
            }
        }
        Ok(())
    }

    pub(crate) fn resolve_serial_output_dir(
        serial_output_dir: Option<PathBuf>,
    ) -> Result<Option<PathBuf>> {
        let Some(output_dir) = serial_output_dir else {
            return Ok(None);
        };

        let output_dir = if output_dir.is_absolute() {
            output_dir
        } else {
            std::env::current_dir()
                .context("resolve serial output dir")?
                .join(output_dir)
        };

        Ok(Some(output_dir))
    }

    /// Apply a fresh launch request's identity, auth, policy and metadata.
    pub fn apply_launch_config(&mut self, launch_config: &SandboxLaunchConfig) {
        if let Some(env_vars) = launch_config
            .env_vars
            .as_ref()
            .filter(|env_vars| !env_vars.is_empty())
        {
            let env = self.env_vars.get_or_insert_with(Default::default);
            env.extend(env_vars.clone());
        }
        self.guest_metadata = Some(
            GuestMetadata::new(launch_config.sandbox_id, launch_config.snapshot_id.clone())
                .with_access_token(launch_config.envd_access_token.as_ref())
                .with_extra(launch_config.extra_mmds.clone()),
        );
        self.network_policy = launch_config.network.clone();
        self.custom_extension_params = launch_config.custom_extension_params.clone();
        self.user_metadata = launch_config.user_metadata.clone();
        self.team_id = launch_config.team_id;
        self.envd_access_token = launch_config.envd_access_token.clone();
        if launch_config.rootfs_upper_write_mib.is_some() {
            self.rootfs_upper_write_mib = launch_config.rootfs_upper_write_mib;
        }
    }

    /// Bind persisted guest state to the sandbox identity and auth it runs with.
    pub(crate) fn set_runtime_identity(
        &mut self,
        id: SandboxId,
        envd_access_token: Option<EnvdAccessToken>,
    ) {
        self.envd_access_token = envd_access_token;
        let metadata = self
            .guest_metadata
            .get_or_insert_with(|| GuestMetadata::new(id, "unknown"));
        metadata.sandbox_id = id.to_string();
        metadata.set_access_token(self.envd_access_token.as_ref());
    }

    /// Derive the settings for launching `snapshot`, which `backend` must have
    /// captured, on top of this node's defaults.
    pub(crate) fn for_runnable_snapshot(
        self,
        snapshot: &SnapshotRecord<Arc<SnapshotHandle>>,
        backend: &str,
    ) -> Result<Self> {
        let manifest = snapshot.manifest.runtime_manifest();
        if manifest.backend != backend {
            bail!(
                "snapshot '{}' was captured by the {} backend, and a capture is restored by \
                 the VMM which took it",
                snapshot.id,
                manifest.backend
            );
        }

        let app_config = ConfigManager::global_config();
        let snapshot_mode = snapshot.config.virtualization_mode;
        if snapshot_mode != app_config.virtualization_mode {
            bail!(
                "snapshot '{}' uses virtualization mode '{}', but this node runs in mode '{}'",
                snapshot.id,
                snapshot_mode,
                app_config.virtualization_mode
            );
        }
        let tools_drive_version = &snapshot.config.runtime_versions.tools_drive_version;
        if tools_drive_version.trim().is_empty() {
            bail!(
                "snapshot does not record a tools drive version; migrate its metadata before launching it"
            );
        }
        let rootfs_image_config = OverlaybdConfig {
            layers: Some(manifest.rootfs.layers.clone()),
            image_config_path: manifest.rootfs.image_config_path.clone(),
            read_only: app_config.ublk.overlaybd.read_only,
            runtime_upper_mode: app_config.ublk.overlaybd.runtime_upper_mode,
        };

        let build_context = &snapshot.config.context;
        let env_vars = build_context.env_vars.clone();
        Ok(Self {
            tools_drive_version: tools_drive_version.clone(),
            envd_version: snapshot.config.runtime_versions.envd_version.clone(),
            env_vars: (!env_vars.is_empty()).then_some(env_vars),
            default_workdir: Some(build_context.workdir.clone()),
            default_user: build_context.user.clone(),
            rootfs_image_config: Some(rootfs_image_config),
            rootfs_virtual_size: Some(manifest.rootfs.virtual_size),
            rootfs_upper_write_consumed: manifest.rootfs.upper_write_consumed,
            extra_drives: manifest.extra_drives(),
            ..self
        })
    }

    /// Apply a launch request's drives, identity, auth, policy and metadata to
    /// the settings derived from `snapshot`.
    pub(crate) fn apply_snapshot_launch(
        &mut self,
        snapshot: &SnapshotRecord<Arc<SnapshotHandle>>,
        launch_config: &SandboxLaunchConfig,
    ) -> Result<()> {
        let free_slots = snapshot.manifest.runtime_manifest().free_drive_slots();
        anyhow::ensure!(
            launch_config.extra_drives.len() <= free_slots,
            "snapshot supports at most {} launch-time drives, requested {}",
            free_slots,
            launch_config.extra_drives.len()
        );
        anyhow::ensure!(
            launch_config
                .extra_drives
                .iter()
                .all(ExtraDrive::uses_reserved_slot)
                && launch_config
                    .extra_drives
                    .is_sorted_by_key(ExtraDrive::is_volume),
            "launch-time drives must use reserved slots, with attached drives before volumes"
        );
        self.extra_drives.extend(launch_config.extra_drives.clone());
        self.guest_metadata = Some(
            GuestMetadata::new(launch_config.sandbox_id, launch_config.snapshot_id.clone())
                .with_access_token(launch_config.envd_access_token.as_ref())
                .with_extra(launch_config.extra_mmds.clone()),
        );
        self.envd_access_token = launch_config.envd_access_token.clone();
        self.network_policy = launch_config.network.clone();
        // The request's value is authoritative: a limit set on this launch
        // applies to this child, and an omitted one means the node default
        // (per the create API contract), never the cap the source snapshot's
        // own sandbox happened to run with.
        self.rootfs_upper_write_mib = launch_config.rootfs_upper_write_mib;

        // Launch-provided custom config overrides the value persisted in the
        // source snapshot; otherwise inherit the snapshot's.
        self.custom_extension_params = launch_config
            .custom_extension_params
            .clone()
            .or_else(|| snapshot.config.custom_extension_params.clone());

        // A new sandbox uses its launch metadata, not the source snapshot's provenance.
        self.user_metadata = launch_config.user_metadata.clone();
        self.team_id = launch_config.team_id;

        if let Some(launch_env_vars) = &launch_config.env_vars {
            self.env_vars
                .get_or_insert_default()
                .extend(launch_env_vars.clone());
        }
        Ok(())
    }

    /// Point the rootfs and drives at a just-captured manifest, keeping the
    /// launch-time volumes this sandbox runs with.
    pub(crate) fn apply_snapshot_manifest(&mut self, manifest: &SnapshotRuntimeManifest) {
        let config = ConfigManager::global_config();
        let rootfs = OverlaybdConfig {
            layers: Some(manifest.rootfs.layers.clone()),
            image_config_path: manifest.rootfs.image_config_path.clone(),
            read_only: self
                .rootfs_image_config
                .as_ref()
                .map_or(config.ublk.overlaybd.read_only, |image| image.read_only),
            runtime_upper_mode: self
                .rootfs_image_config
                .as_ref()
                .map_or(config.ublk.overlaybd.runtime_upper_mode, |image| {
                    image.runtime_upper_mode
                }),
        };
        let volume_drives = self
            .extra_drives
            .iter()
            .filter(|drive| drive.is_volume())
            .cloned()
            .collect::<Vec<_>>();
        self.rootfs_image_config = Some(rootfs);
        self.rootfs_virtual_size = Some(manifest.rootfs.virtual_size);
        self.rootfs_upper_write_consumed = manifest.rootfs.upper_write_consumed;
        self.extra_drives = manifest.extra_drives();
        self.extra_drives.extend(volume_drives);
    }
}

fn validate_overlaybd_extra_drive_set(extra_drives: &[ExtraDrive]) -> Result<()> {
    if extra_drives.len() > MAX_EXTRA_DRIVES {
        bail!(
            "too many extra drives: {} configured, but at most {} are supported (/dev/vdc..=/dev/vdz)",
            extra_drives.len(),
            MAX_EXTRA_DRIVES
        );
    }
    let mut drive_ids = HashSet::new();
    let mut mount_paths = HashSet::new();
    extra_drives.iter().try_for_each(|drive| {
        validate_overlaybd_extra_drive(drive, &mut drive_ids, &mut mount_paths)
    })
}

fn validate_overlaybd_extra_drive(
    drive: &ExtraDrive,
    drive_ids: &mut HashSet<String>,
    mount_paths: &mut HashSet<PathBuf>,
) -> Result<()> {
    let drive_id = drive.drive_id();
    let image_config_path = drive.image_config_path();

    validate_drive_id(drive_id)?;
    if !drive_ids.insert(drive_id.to_string()) {
        anyhow::bail!("duplicate extra drive id: {}", drive_id);
    }
    let mount_path = crate::sandbox::normalize_mount_path(drive.mount_path().to_path_buf())?;
    if mount_paths
        .iter()
        .any(|existing| existing.starts_with(&mount_path) || mount_path.starts_with(existing))
    {
        anyhow::bail!(
            "overlapping extra drive mount path: {}",
            drive.mount_path().display()
        );
    }
    mount_paths.insert(mount_path);
    if matches!(drive.virtual_size(), Some(0)) {
        anyhow::bail!("extra drive virtual size must be non-zero: {}", drive_id);
    }
    if !image_config_path.exists() {
        anyhow::bail!(
            "overlaybd image config not found at {}",
            image_config_path.display()
        );
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ExtraDriveKind;
    use std::path::Path;
    use tempfile::tempdir;

    fn write_file(dir: &Path, name: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, b"test").expect("write temp file");
        path
    }

    #[test]
    fn validate_rejects_duplicate_extra_drive_ids() {
        let temp = tempdir().expect("tempdir");
        let first_image = write_file(temp.path(), "overlaybd-image-1.json");
        let second_image = write_file(temp.path(), "overlaybd-image-2.json");

        let mut config = SandboxCommonConfig::new("0.1.0".to_string());
        config.extra_drives = vec![
            ExtraDrive::Overlaybd {
                layers: None,

                drive_id: "data".to_string(),
                image_config_path: first_image,
                read_only: true,
                mount_path: ExtraDrive::default_mount_path("data"),
                virtual_size: None,
                sub_path: None,
                snapshot_output_dir: None,
                kind: ExtraDriveKind::Physical,
            },
            ExtraDrive::Overlaybd {
                layers: None,

                drive_id: "data".to_string(),
                image_config_path: second_image,
                read_only: true,
                mount_path: ExtraDrive::default_mount_path("data"),
                virtual_size: None,
                sub_path: None,
                snapshot_output_dir: None,
                kind: ExtraDriveKind::Physical,
            },
        ];

        let err = config
            .validate_persisted_artifacts()
            .expect_err("duplicate extra drive ids should fail");
        assert!(err.to_string().contains("duplicate extra drive id"));
    }

    #[test]
    fn validate_rejects_too_many_extra_drives() {
        let temp = tempdir().expect("tempdir");

        let mut config = SandboxCommonConfig::new("0.1.0".to_string());
        config.extra_drives = (0..=MAX_EXTRA_DRIVES)
            .map(|i| {
                let drive_id = format!("data_{i}");
                ExtraDrive::Overlaybd {
                    layers: None,

                    mount_path: ExtraDrive::default_mount_path(&drive_id),
                    drive_id,
                    image_config_path: write_file(
                        temp.path(),
                        &format!("overlaybd-image-{i}.json"),
                    ),
                    read_only: true,
                    virtual_size: None,
                    sub_path: None,
                    snapshot_output_dir: None,
                    kind: ExtraDriveKind::Physical,
                }
            })
            .collect();

        let err = config
            .validate_persisted_artifacts()
            .expect_err("too many extra drives should fail");
        assert!(err.to_string().contains("too many extra drives"));
    }
}

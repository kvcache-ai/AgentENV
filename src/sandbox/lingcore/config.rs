//! Configuration for the `lingcore` process backend.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use overlaybd::config::UpperMode;
use serde::{Deserialize, Serialize};

use crate::cfg::{AppConfig, ConfigManager};
use crate::sandbox::{OverlaybdConfig, SandboxCommonConfig, SandboxLaunchConfig};
use crate::snapshot::{SnapshotHandle, SnapshotRecord, LINGCORE_BACKEND};

/// Fixed disks ahead of extra drives: tools drive (`/dev/vda`) and user rootfs (`/dev/vdb`).
const FIXED_DISKS: usize = 2;
/// `lingcore`'s `machine::DISKS` limit.
pub(crate) const MAX_DISKS: usize = 8;

fn default_balloon() -> bool {
    true
}

pub(crate) fn validate_machine_shape(
    vcpu_count: u32,
    mem_size_mib: u32,
    disk_count: usize,
) -> Result<()> {
    if !(1..=u32::from(u16::MAX)).contains(&vcpu_count) {
        bail!("vCPU count {vcpu_count} does not fit lingcore's 1..=65535 range");
    }
    if mem_size_mib == 0 {
        bail!("memory size (MiB) must be non-zero");
    }
    if disk_count > MAX_DISKS {
        bail!(
            "lingcore supports at most {MAX_DISKS} disks ({} extra drives); {disk_count} configured",
            MAX_DISKS - FIXED_DISKS
        );
    }
    Ok(())
}

/// Timeouts for control-socket and envd readiness waits.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct LingcoreRuntimePolicy {
    pub socket_timeout: Duration,
    pub socket_poll_interval: Duration,
    pub envd_timeout: Duration,
    pub envd_poll_interval: Duration,
}

impl LingcoreRuntimePolicy {
    fn from_app_config(config: &AppConfig) -> Self {
        Self {
            socket_timeout: Duration::from_secs(config.lingcore.socket_timeout_secs),
            socket_poll_interval: Duration::from_millis(config.lingcore.socket_poll_ms),
            envd_timeout: Duration::from_secs(config.envd.init_timeout_secs),
            envd_poll_interval: Duration::from_millis(config.envd.poll_ms),
        }
    }
}

/// Launch settings shared by fresh boots and snapshot/paused resumes.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LingcoreCommonConfig {
    #[serde(flatten)]
    pub sandbox: SandboxCommonConfig,
    /// `lingcore` VMM executable spawned per sandbox.
    pub lingcore_binary: PathBuf,
    pub stdout_path: Option<PathBuf>,
    pub stderr_path: Option<PathBuf>,
    pub log_level: Option<String>,
    pub runtime_policy: LingcoreRuntimePolicy,
    pub vcpu_count: u32,
    pub mem_size_mib: u32,
    /// Extra drives physically present before the reserved launch-time volume slots.
    #[serde(default)]
    pub physical_extra_drive_count: usize,
    /// Placeholder drive slots reserved for launch-time volumes.
    #[serde(default)]
    pub volume_drive_slots: usize,
    #[serde(default = "default_balloon")]
    pub balloon: bool,
    #[serde(default)]
    pub confine: bool,
}

impl LingcoreCommonConfig {
    pub fn from_app_config(config: &AppConfig) -> Result<Self> {
        let mut sandbox = SandboxCommonConfig::from_app_config(config)?;
        sandbox.work_base_dir = config.lingcore.work_dir.clone();
        sandbox.serial_output_base_dir =
            SandboxCommonConfig::resolve_serial_output_dir(config.lingcore.serial_dir.clone())?;
        Ok(Self {
            sandbox,
            lingcore_binary: config.resolved_lingcore_binary_path(),
            stdout_path: None,
            stderr_path: None,
            log_level: config
                .lingcore
                .log_level
                .as_ref()
                .map(|level| level.trim().to_string())
                .filter(|level| !level.is_empty()),
            runtime_policy: LingcoreRuntimePolicy::from_app_config(config),
            vcpu_count: config.machine.vcpu_count,
            mem_size_mib: config.machine.mem_size_mib,
            physical_extra_drive_count: 0,
            volume_drive_slots: 0,
            balloon: config.lingcore.balloon,
            confine: config.lingcore.confine,
        })
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if !cfg!(target_os = "linux") {
            bail!("lingcore requires a Linux host");
        }
        if !self.lingcore_binary.is_file() {
            bail!(
                "lingcore binary not found at {}",
                self.lingcore_binary.display()
            );
        }
        self.sandbox
            .resolved_tools_drive_path(ConfigManager::global_config())?;
        self.validate_persisted()
    }

    pub(crate) fn validate_persisted(&self) -> Result<()> {
        self.sandbox.validate_persisted_artifacts()?;
        let disk_count = FIXED_DISKS
            .checked_add(self.physical_extra_drive_count)
            .and_then(|count| count.checked_add(self.volume_drive_slots))
            .context("lingcore disk count overflow")?;
        validate_machine_shape(self.vcpu_count, self.mem_size_mib, disk_count)
    }
}

/// Fresh-boot configuration for a `lingcore` sandbox.
#[derive(Clone, Debug)]
pub struct LingcoreSandboxConfig {
    pub common: LingcoreCommonConfig,
    pub kernel_image: PathBuf,
    pub boot_args: Option<String>,
}

impl LingcoreSandboxConfig {
    pub fn from_app_config_with_user_image(
        config: &AppConfig,
        mut user_image_config: OverlaybdConfig,
    ) -> Result<Self> {
        user_image_config.runtime_upper_mode = config.ublk.overlaybd.runtime_upper_mode;
        let mut common = LingcoreCommonConfig::from_app_config(config)?;
        common.sandbox.rootfs_image_config = Some(user_image_config);
        Ok(Self {
            common,
            kernel_image: config.resolved_kernel_image_path(),
            boot_args: Some(config.firecracker.boot_args.clone()),
        })
    }

    pub fn from_global_config_with_user_image(user_image_config: OverlaybdConfig) -> Result<Self> {
        Self::from_app_config_with_user_image(ConfigManager::global_config(), user_image_config)
    }

    pub fn apply_launch_config(mut self, launch_config: &SandboxLaunchConfig) -> Self {
        self.common.sandbox.apply_launch_config(launch_config);
        self
    }

    pub(crate) fn validate(&self) -> Result<()> {
        self.common.validate()?;
        if !self.kernel_image.is_file() {
            bail!("kernel image not found at {}", self.kernel_image.display());
        }
        let rootfs = self
            .common
            .sandbox
            .rootfs_image_config
            .as_ref()
            .context("user image overlaybd config is missing")?;
        if !rootfs.image_config_path.is_file() {
            bail!(
                "user image overlaybd config not found at {}",
                rootfs.image_config_path.display()
            );
        }
        Ok(())
    }
}

fn lingcore_backend_tag() -> String {
    LINGCORE_BACKEND.to_string()
}

/// Snapshot or paused configuration restored by a `lingcore` sandbox.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LingcoreSnapshotConfig {
    /// Routes persisted paused state back to this backend.
    #[serde(default = "lingcore_backend_tag")]
    pub backend: String,
    pub common: LingcoreCommonConfig,
    pub vm_state_path: PathBuf,
    pub mem_overlaybd_config: OverlaybdConfig,
    pub mem_virtual_size: u64,
    #[serde(skip)]
    pub memory_startup_pack: Option<crate::snapshot::ResolvedStartupPack>,
}

impl LingcoreSnapshotConfig {
    pub fn from_runnable_snapshot(snapshot: &SnapshotRecord<Arc<SnapshotHandle>>) -> Result<Self> {
        let base = LingcoreCommonConfig::from_app_config(ConfigManager::global_config())
            .context("load lingcore common config")?;
        let manifest = snapshot.manifest.runtime_manifest();
        let mem_size_mib = u32::try_from(manifest.memory.virtual_size >> 20)
            .context("snapshot memory size overflows u32 MiB")?;
        let vcpu_count = if snapshot.config.resources.cpu_count > 0 {
            snapshot.config.resources.cpu_count
        } else {
            base.vcpu_count
        };
        let common = LingcoreCommonConfig {
            sandbox: base
                .sandbox
                .for_runnable_snapshot(snapshot, LINGCORE_BACKEND)?,
            vcpu_count,
            mem_size_mib,
            physical_extra_drive_count: manifest.effective_physical_extra_drive_count(),
            volume_drive_slots: manifest.volume_drive_slots,
            balloon: manifest.balloon.unwrap_or(base.balloon),
            ..base
        };
        Ok(Self {
            backend: lingcore_backend_tag(),
            common,
            vm_state_path: manifest.vm_state_path.clone(),
            mem_overlaybd_config: OverlaybdConfig {
                layers: Some(manifest.memory.layers.clone()),
                image_config_path: manifest.memory.image_config_path.clone(),
                read_only: true,
                runtime_upper_mode: UpperMode::Sparse,
            },
            mem_virtual_size: manifest.memory.virtual_size,
            memory_startup_pack: manifest.memory_startup_pack.clone(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agentenv_domain::{SnapshotManifest, SnapshotRecord};
    use std::sync::Arc;

    #[test]
    fn runnable_snapshot_restores_capture_time_balloon() -> Result<()> {
        let make_record = |balloon: Option<bool>| {
            let mut runtime = crate::snapshot::SnapshotRuntimeManifest::new(
                LINGCORE_BACKEND,
                "vm_state.bin",
                "mem.json",
                128 << 20,
                "rootfs.json",
                128 << 20,
                &[],
            )?;
            runtime.balloon = balloon;
            let handle = Arc::new(crate::snapshot::SnapshotHandle::new(
                crate::snapshot::SnapshotId::generate(),
                runtime,
                (),
            ));
            Ok::<_, anyhow::Error>(
                SnapshotRecord::mock_ready(SnapshotManifest::mock()).with_manifest(handle),
            )
        };

        // Node default is balloon = true; a capture without balloon must stay without it.
        let without = LingcoreSnapshotConfig::from_runnable_snapshot(&make_record(Some(false))?)?;
        assert!(!without.common.balloon);

        let with = LingcoreSnapshotConfig::from_runnable_snapshot(&make_record(Some(true))?)?;
        assert!(with.common.balloon);

        // Legacy snapshots without the field fall back to the node default.
        let legacy = LingcoreSnapshotConfig::from_runnable_snapshot(&make_record(None)?)?;
        assert!(legacy.common.balloon);
        Ok(())
    }
}

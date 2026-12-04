//! QEMU launch inputs, mirroring Firecracker's fresh/snapshot config split.
use super::*;
use crate::sandbox::FirecrackerCommonConfig;
use serde::{Deserialize, Serialize};

// ── QemuSnapshotConfig ──────────────────────────────────────────────────────

/// Captured QEMU guest state and everything needed to launch it again.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct QemuSnapshotConfig {
    pub(crate) common: FirecrackerCommonConfig,
    /// The state-only QEMU migration stream (`vm-state.mig`).
    pub(crate) vm_state_path: PathBuf,
    /// The memory overlaybd image config; the guest RAM image.
    pub(crate) mem_overlaybd_config: OverlaybdConfig,
    /// Virtual size of the memory image in bytes.
    pub(crate) mem_virtual_size: u64,
    // QEMU's `restore` needs the captured command line; unlike Firecracker's
    // VM state, the migration stream does not describe the machine.
    pub(crate) kernel_image: PathBuf,
    pub(crate) boot_args: Option<String>,
    pub(crate) vcpu_count: u32,
    /// UEFI variables of a Windows guest, reopened in place on resume.
    pub(crate) uefi_vars_path: Option<PathBuf>,
    #[serde(default)]
    pub(crate) guest_os: GuestOs,
}

impl QemuSnapshotConfig {
    pub(super) fn validate_persisted(&self) -> Result<()> {
        ensure!(
            self.mem_virtual_size > 0,
            "memory virtual size must be non-zero"
        );
        ensure!(
            self.common.rootfs_virtual_size.is_some_and(|size| size > 0),
            "rootfs virtual size must be non-zero"
        );
        let rootfs = self
            .common
            .rootfs_image_config
            .as_ref()
            .context("QEMU snapshot rootfs image config is missing")?;
        for path in [
            &self.vm_state_path,
            &self.mem_overlaybd_config.image_config_path,
            &rootfs.image_config_path,
        ]
        .into_iter()
        .chain(self.uefi_vars_path.as_ref())
        {
            ensure!(
                path.is_file(),
                "QEMU snapshot artifact missing: {}",
                path.display()
            );
        }
        Ok(())
    }
}

// ── LaunchMode ──────────────────────────────────────────────────────────────

/// How a [`QemuSandbox`] starts: a cold boot, or a restore of paused state.
#[derive(Clone, Debug)]
pub(super) enum LaunchMode {
    Fresh(FirecrackerSandboxConfig),
    Paused(QemuSnapshotConfig),
}

impl LaunchMode {
    pub(super) fn common(&self) -> &FirecrackerCommonConfig {
        match self {
            Self::Fresh(config) => &config.common,
            Self::Paused(config) => &config.common,
        }
    }

    pub(super) fn common_mut(&mut self) -> &mut FirecrackerCommonConfig {
        match self {
            Self::Fresh(config) => &mut config.common,
            Self::Paused(config) => &mut config.common,
        }
    }

    pub(super) fn kernel_image(&self) -> &Path {
        match self {
            Self::Fresh(config) => &config.kernel_image,
            Self::Paused(config) => &config.kernel_image,
        }
    }

    pub(super) fn boot_args(&self) -> Option<&str> {
        match self {
            Self::Fresh(config) => config.boot_args.as_deref(),
            Self::Paused(config) => config.boot_args.as_deref(),
        }
    }

    pub(super) fn vcpu_count(&self) -> u32 {
        match self {
            Self::Fresh(config) => config.vcpu_count,
            Self::Paused(config) => config.vcpu_count,
        }
    }

    pub(super) fn mem_size_mib(&self) -> u32 {
        match self {
            Self::Fresh(config) => config.mem_size_mib,
            Self::Paused(config) => (config.mem_virtual_size >> 20) as u32,
        }
    }

    pub(super) fn snapshot(&self) -> Option<&QemuSnapshotConfig> {
        match self {
            Self::Fresh(_) => None,
            Self::Paused(config) => Some(config),
        }
    }
}

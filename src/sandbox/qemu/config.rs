//! QEMU launch inputs, mirroring Firecracker's fresh/snapshot config split.
use super::*;
use crate::sandbox::{FirecrackerCommonConfig, FirecrackerSnapshotConfig};
use crate::snapshot::{SnapshotHandle, SnapshotQemuMachine, SnapshotRecord};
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
    /// Restore the config of a QEMU-captured snapshot for `launch_config`.
    /// Shared settings follow Firecracker's snapshot launch exactly; the
    /// machine comes from the capture, the q35 kernel from this node.
    pub(super) fn for_launch(
        snapshot: &SnapshotRecord<Arc<SnapshotHandle>>,
        launch_config: &SandboxLaunchConfig,
    ) -> Result<Self> {
        let machine = snapshot
            .manifest
            .runtime_manifest()
            .qemu
            .clone()
            .context("QEMU snapshot does not record its machine")?;
        let config = FirecrackerSnapshotConfig::from_runnable_snapshot_for(snapshot, QEMU_BACKEND)?;
        let config =
            FirecrackerSandbox::apply_launch_to_snapshot_config(config, snapshot, launch_config)?;
        Ok(Self::from_firecracker(
            config,
            machine,
            snapshot.config.resources.cpu_count,
        ))
    }

    fn from_firecracker(
        config: FirecrackerSnapshotConfig,
        machine: SnapshotQemuMachine,
        vcpu_count: u32,
    ) -> Self {
        Self {
            common: config.common,
            vm_state_path: config.vm_state_path,
            mem_overlaybd_config: config.mem_overlaybd_config,
            mem_virtual_size: config.mem_virtual_size,
            kernel_image: ConfigManager::global_config().resolved_qemu_kernel_image_path(),
            boot_args: machine.boot_args,
            vcpu_count,
            uefi_vars_path: None,
            guest_os: machine.guest_os,
        }
    }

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

/// How a [`QemuSandbox`] starts: a cold boot, a launch from a committed
/// snapshot, or a restore of its own paused state.
#[derive(Clone, Debug)]
pub(super) enum LaunchMode {
    Fresh(FirecrackerSandboxConfig),
    Snapshot(QemuSnapshotConfig),
    Paused(QemuSnapshotConfig),
}

impl LaunchMode {
    pub(super) fn common(&self) -> &FirecrackerCommonConfig {
        match self {
            Self::Fresh(config) => &config.common,
            Self::Snapshot(config) | Self::Paused(config) => &config.common,
        }
    }

    pub(super) fn common_mut(&mut self) -> &mut FirecrackerCommonConfig {
        match self {
            Self::Fresh(config) => &mut config.common,
            Self::Snapshot(config) | Self::Paused(config) => &mut config.common,
        }
    }

    pub(super) fn kernel_image(&self) -> &Path {
        match self {
            Self::Fresh(config) => &config.kernel_image,
            Self::Snapshot(config) | Self::Paused(config) => &config.kernel_image,
        }
    }

    pub(super) fn boot_args(&self) -> Option<&str> {
        match self {
            Self::Fresh(config) => config.boot_args.as_deref(),
            Self::Snapshot(config) | Self::Paused(config) => config.boot_args.as_deref(),
        }
    }

    pub(super) fn vcpu_count(&self) -> u32 {
        match self {
            Self::Fresh(config) => config.vcpu_count,
            Self::Snapshot(config) | Self::Paused(config) => config.vcpu_count,
        }
    }

    pub(super) fn mem_size_mib(&self) -> u32 {
        match self {
            Self::Fresh(config) => config.mem_size_mib,
            Self::Snapshot(config) | Self::Paused(config) => (config.mem_virtual_size >> 20) as u32,
        }
    }

    pub(super) fn snapshot(&self) -> Option<&QemuSnapshotConfig> {
        match self {
            Self::Fresh(_) => None,
            Self::Snapshot(config) | Self::Paused(config) => Some(config),
        }
    }
}

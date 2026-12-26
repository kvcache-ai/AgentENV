//! Private contract between the sandbox engine and a VMM driver.
//!
//! The engine owns sandbox lifetime, guest readiness, volumes, hooks, image
//! pins and capture publication. A driver owns only the machine: planning,
//! workspace acquisition, device/API configuration, execution control and
//! machine-state capture. No Firecracker HTTP models or Firecracker
//! configuration types appear in this interface.

use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use futures::future::BoxFuture;
use tempfile::TempDir;

use crate::sandbox::backend::{
    PausedSandboxState, SandboxBackend, SandboxCaptureError, SandboxCaptureResult, SandboxForkSpec,
};
use crate::sandbox::extra_drive::DriveMount;
use crate::sandbox::memory_snapshot::MemoryCaptureMode;
use crate::sandbox::network::SlotLease;
use crate::sandbox::ublk::OverlaybdConfig;
use crate::sandbox::{
    CustomExtensionParams, ExtraDrive, SandboxCommonConfig, SandboxNetworkPolicy,
};
use crate::snapshot::{
    ResolvedStartupPack, SnapshotHandle, SnapshotImageArtifacts, SnapshotRuntimeManifest,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GuestKind {
    Linux,
    Windows,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LaunchKind {
    Fresh,
    Snapshot,
    Paused,
}

impl LaunchKind {
    pub(crate) fn is_restore(self) -> bool {
        !matches!(self, Self::Fresh)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RootfsRuntimeMode {
    Fresh,
    Snapshot,
    Paused,
}

/// How the engine should acquire the per-sandbox writable rootfs runtime device.
#[derive(Clone, Debug)]
pub struct RootfsPlan {
    pub image_config: OverlaybdConfig,
    pub requested_virtual_size: Option<u64>,
    pub known_source_virtual_size: Option<u64>,
    pub allow_shrink: bool,
    pub mode: RootfsRuntimeMode,
}

/// How the engine should acquire the snapshot memory device, if any.
#[derive(Clone, Debug)]
pub enum MemoryPlan {
    Shared {
        image_config_path: PathBuf,
        virtual_size: u64,
        startup_pack: Option<ResolvedStartupPack>,
        read_only_upper: bool,
    },
    DedicatedRecording {
        image_config_path: PathBuf,
        vm_state_path: PathBuf,
    },
}

/// Effective network binding exposed to the driver after the engine allocates
/// and configures the slot.
#[derive(Clone, Debug)]
pub struct NetworkBinding {
    pub host_interaction_ip: Ipv4Addr,
    pub namespace_path: PathBuf,
    pub ip_boot_arg: String,
}

/// Result of the driver's acquisition step. A pool hit returns the adopted
/// workspace and its existing network lease; a miss returns `None` for both.
pub struct AcquiredMachine {
    pub workspace: Option<Arc<TempDir>>,
    pub network_slot: Option<SlotLease>,
}

/// Everything prepared by the engine before the driver configures and starts
/// or resumes the machine.
pub struct MachineInput {
    pub workspace: PathBuf,
    pub rootfs_device_path: PathBuf,
    pub extra_drive_attachments: Vec<DriveMount>,
    pub network: Option<NetworkBinding>,
    pub memory_backing_path: Option<PathBuf>,
    pub hook_boot_args: Option<String>,
}

/// Snapshot manifest facts owned by the driver's device model.
#[derive(Clone, Copy, Debug)]
pub struct ManifestIdentity {
    pub backend: &'static str,
    pub physical_extra_drive_count: usize,
    pub volume_drive_slots: usize,
}

/// Driver-owned machine state and memory description for a snapshot/fork.
pub struct MachineSnapshot<C> {
    pub vm_state_path: PathBuf,
    pub memory: SnapshotImageArtifacts,
    pub stratovirt: Option<crate::snapshot::StratoVirtRuntimeArtifacts>,
    pub windows: Option<crate::snapshot::WindowsRuntimeArtifacts>,
    pub commit: C,
}

/// Driver-owned machine state and memory description for a private pause.
pub struct PausedMachineCapture {
    pub vm_state_path: PathBuf,
    pub memory: OverlaybdConfig,
    pub memory_virtual_size: u64,
}

/// Engine-owned disk section of a private pause continuation.
pub struct PausedDisksCapture {
    pub rootfs: OverlaybdConfig,
    pub rootfs_virtual_size: u64,
    pub extra_drives: Vec<ExtraDrive>,
}

pub enum StopOutcome {
    /// The process is gone and the driver has no deferred process state.
    Stopped,
    /// The machine was frozen and killed; the engine may release non-mmap
    /// devices, then call [`take_reaper`](VmmDriver::take_reaper) for a
    /// background task that waits for process exit and drains capture state.
    KilledPaused,
}

/// Private machine driver contract.
#[async_trait]
pub trait VmmDriver: Send + Sync + 'static {
    /// Driver-owned pause token returned by [`pause_execution`](Self::pause_execution).
    type Capture: Send;
    /// Bookkeeping to apply only after the engine has retained the snapshot.
    type SnapshotCommit: Send;
    /// Driver-owned state retained between private-pause pre-capture and capture.
    type Precapture: Send;
    /// Driver-owned configuration used to construct fork children after capture.
    type ForkContext: Send;

    fn launch_kind(&self) -> LaunchKind;

    fn guest_kind(&self) -> GuestKind {
        GuestKind::Linux
    }

    fn requires_tools_drive(&self) -> bool {
        self.guest_kind() != GuestKind::Windows
    }

    fn rootfs_is_runtime_device(&self) -> bool {
        true
    }

    fn uses_dhcp_network(&self) -> bool {
        false
    }

    fn guest_envd_enabled(&self) -> bool {
        true
    }

    fn guest_sync_before_capture(&self) -> bool {
        self.guest_kind() != GuestKind::Windows
    }

    fn supports_cold_snapshot(&self) -> bool {
        false
    }

    fn will_reconstruct_on_resume(&self) -> bool {
        false
    }

    async fn prepare_volume_capture(
        &mut self,
        _envd: Option<&crate::sandbox::envd::EnvdInstance>,
    ) -> Result<()> {
        Ok(())
    }

    async fn wait_for_guest_ready(
        &self,
        _envd: Option<&crate::sandbox::envd::EnvdInstance>,
    ) -> Result<()> {
        Ok(())
    }

    async fn capture_cold_snapshot_machine(
        &mut self,
        _snapshot_dir: &Path,
        _storage_root: &Path,
    ) -> SandboxCaptureResult<MachineSnapshot<Self::SnapshotCommit>> {
        Err(SandboxCaptureError::recoverable(anyhow::anyhow!(
            "cold snapshot capture is not supported by this driver"
        )))
    }

    fn common(&self) -> &SandboxCommonConfig;

    fn validate(&self) -> Result<()>;

    /// Rootfs virtual size initially known from a restored configuration.
    fn initial_rootfs_virtual_size(&self) -> Option<u64> {
        None
    }

    /// Guest drives that must be mounted after boot instead of by init.
    fn initial_guest_drive_mounts(&self) -> Vec<(usize, ExtraDrive)> {
        Vec::new()
    }

    fn allocate_workspace(&mut self) -> Result<Arc<TempDir>>;

    fn rootfs_plan(&self) -> Result<RootfsPlan>;

    fn extra_drive_prepare_mode(
        &self,
        index: usize,
        drive: &ExtraDrive,
        is_new: bool,
    ) -> Result<crate::sandbox::extra_drive::ExtraDrivePrepareMode>;

    fn memory_plan(&self) -> Option<MemoryPlan>;

    /// Memory plan to reconstruct the parent from a retained capture after a
    /// successful snapshot or fork export. `None` keeps the live machine.
    fn resume_memory_plan(&self) -> Option<MemoryPlan> {
        None
    }

    /// Publish the newly acquired memory backing path used by parent
    /// reconstruction.
    fn update_memory_backing_path(&mut self, _path: Option<PathBuf>) {}

    /// True once after a successful process reconstruction, so the engine can
    /// verify guest readiness under the original identity.
    fn take_resumed_reconstruction(&mut self) -> bool {
        false
    }

    fn manifest_identity(&self) -> ManifestIdentity;

    fn envd_timeouts(&self) -> (Duration, Duration);

    fn stop_timeout(&self) -> Duration;

    /// Whether custom extension start hooks must be suppressed for this launch
    /// (for example a throwaway startup-pack recording VM).
    fn suppress_custom_extension_hooks(&self) -> bool {
        false
    }

    /// Early validation/resolution that must finish before any writable state
    /// is opened.
    async fn prepare_start(&mut self) -> Result<()> {
        Ok(())
    }

    /// Acquire a machine context: an optional warm machine workspace/lease.
    /// A pool hit transfers ownership; a miss returns `None` for both.
    async fn acquire(&mut self) -> Result<AcquiredMachine>;

    /// Resolve the read-only tools binding before consuming a paused rootfs.
    fn bind_tools_drive(&self, workspace: &Path, tools: &Path) -> Result<()>;

    /// Configure and activate the VMM using the engine-prepared devices,
    /// network binding, memory backing and guest settings.
    async fn prepare_and_activate(&mut self, input: MachineInput) -> Result<()>;

    /// Verify that a capture is allowed under the driver's current state.
    fn ensure_capture_ready(&self) -> SandboxCaptureResult<()> {
        Ok(())
    }

    /// Stop guest execution and return a driver-owned capture token.
    async fn pause_execution(&mut self) -> Result<Self::Capture>;

    /// Prepare state required before parallel memory/disk capture on a private
    /// pause (for example, a state snapshot when writable volumes exist).
    async fn precapture_pause(
        &mut self,
        _storage_root: &Path,
    ) -> SandboxCaptureResult<Option<Self::Precapture>> {
        Ok(None)
    }

    /// Save driver state and capture memory while execution is stopped.
    async fn capture_snapshot_machine(
        &mut self,
        capture: &mut Self::Capture,
        snapshot_dir: &Path,
        memory_source: Option<&Path>,
        storage_root: &Path,
        mode: MemoryCaptureMode,
    ) -> SandboxCaptureResult<MachineSnapshot<Self::SnapshotCommit>>;

    /// Save driver state and save paused memory while execution is stopped.
    async fn capture_paused_machine(
        &mut self,
        capture: Self::Capture,
        storage_root: &Path,
        memory_source: Option<&Path>,
        precapture: Option<Self::Precapture>,
    ) -> SandboxCaptureResult<PausedMachineCapture>;

    /// Recover the live source after a failed capture; returns a recoverable
    /// or terminal classification.
    async fn recover_capture(&mut self, error: SandboxCaptureError) -> SandboxCaptureError;

    /// Resume execution of a paused source.
    async fn resume_execution(&mut self) -> Result<()>;

    /// Update driver bookkeeping after a successful private pause capture.
    fn finish_pause(&mut self) {}

    /// Commit driver memory baseline/clear bookkeeping after a successful
    /// snapshot capture has been finalized.
    async fn commit_snapshot_capture(
        &mut self,
        _manifest: &SnapshotRuntimeManifest,
        _snapshot_dir: &Path,
        _storage_root: &Path,
        _live_memory_config: Option<&Path>,
        _commit: Self::SnapshotCommit,
    ) -> Result<()> {
        Ok(())
    }

    /// Build an opaque paused continuation from captured machine and disk state.
    fn build_paused_state(
        &self,
        machine: PausedMachineCapture,
        disks: PausedDisksCapture,
        policy: Option<SandboxNetworkPolicy>,
        extension: Option<CustomExtensionParams>,
    ) -> Arc<dyn PausedSandboxState>;

    /// Prepare per-driver data used to construct fork children from a capture.
    fn prepare_fork_context(
        &self,
        manifest: &SnapshotRuntimeManifest,
        policy: Option<SandboxNetworkPolicy>,
        extension: Option<CustomExtensionParams>,
    ) -> Result<Self::ForkContext>;

    /// Build one fork child backend from a captured manifest.
    fn build_fork_child(
        &self,
        context: &Self::ForkContext,
        spec: &SandboxForkSpec,
        capture: &Arc<SnapshotHandle>,
    ) -> Result<Box<dyn SandboxBackend>>;

    /// Optional startup-pack recording task for a distributed capture. The
    /// engine attaches the returned future to the capture handle.
    fn startup_recording(
        &self,
        manifest: &SnapshotRuntimeManifest,
        snapshot_dir: PathBuf,
        policy: Option<SandboxNetworkPolicy>,
        extension: Option<CustomExtensionParams>,
    ) -> Option<BoxFuture<'static, Option<PathBuf>>>;

    /// Stop the machine. A frozen paused machine may return a deferred reaper.
    async fn stop_machine(&mut self, timeout: Duration) -> Result<StopOutcome>;

    /// Send a termination signal to any live process for sandbox drop.
    fn kill_for_drop(&mut self) -> Result<()>;

    /// Take the process/capture reaper for a machine that is being killed or
    /// has already been killed. The returned future waits for process exit and
    /// drains deferred capture state; `None` means nothing remains to reap.
    fn take_reaper(&mut self) -> Result<Option<BoxFuture<'static, Result<()>>>>;

    /// Drain any remaining capture-side background work after stop.
    async fn drain_capture_resources(&mut self) -> Result<()> {
        Ok(())
    }
}

//! StratoVirt VMM driver for the shared sandbox engine.
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use async_trait::async_trait;
use overlaybd::config::OverlaybdCompactOutput;
use serde::{Deserialize, Serialize};
use tempfile::TempDir;
use tokio::process::Command;
use tracing::{debug, warn};

use super::backend::{
    build_devices, capture_kernel_digest, capture_profile, default_balloon, default_network,
    file_digest, verify_profile, BootFiles, SNAPSHOT_FORMAT_VERSION, STRATOVIRT_ARCH,
    STRATOVIRT_MACHINE, STRATOVIRT_MEMORY_LAYOUT, STRATOVIRT_MODE,
};
use super::memory;
use super::metadata::{MetadataHandler, MetadataResponder};
use super::uffd::{self, Handoff, PageServer};
use super::windows::{
    self, instance_disk_name, windows_volume_path, StratoVirtWindowsConfig,
    StratoVirtWindowsPausedState, WindowsCommandSpec,
};
use super::{canonical_file, lock_vm_file, path_arg, wait_for_qmp_status, StratoVirtVm};
use crate::cfg::ConfigManager;
use crate::digest::FileDigest;
use crate::image::attach_local_layer_locations;
use crate::layer::LayerChain;
use crate::sandbox::driver::{
    AcquiredMachine, LaunchKind, MachineInput, MachineSnapshot, ManifestIdentity, MemoryPlan,
    PausedDisksCapture, PausedMachineCapture, RootfsPlan, RootfsRuntimeMode, StopOutcome,
    VmmDriver,
};
use crate::sandbox::engine::Sandbox;
use crate::sandbox::extra_drive::{DriveMount, ExtraDrivePrepareMode};
use crate::sandbox::linux_boot::{
    append_boot_arg, build_drives_boot_arg, GUEST_ARP_NOTIFY_BOOT_ARG,
};
use crate::sandbox::memory_snapshot::{
    capture_memory_snapshot, DirtyMemoryRanges, MemoryCaptureMode,
};
use crate::sandbox::{
    backend::{
        PausedSandboxState, SandboxBackend, SandboxCaptureError, SandboxCaptureResult,
        SandboxForkSpec,
    },
    CustomExtensionParams, ExtraDrive, SandboxCommonConfig, SandboxLaunchConfig,
    SandboxNetworkPolicy,
};
use crate::snapshot::{
    SnapshotImageArtifacts, SnapshotRecord, SnapshotRuntimeManifest, StratoVirtBalloon,
    StratoVirtDevice, StratoVirtLinuxSnapshot, StratoVirtRuntimeArtifacts, WindowsBootKind,
    WindowsDisk, WindowsDiskFormat, WindowsDiskRuntime, WindowsMigrationProfile, WindowsReadiness,
    WindowsRuntimeArtifacts, WindowsSnapshot, WindowsVolume, STRATOVIRT_BACKEND,
};
use crate::types::{RuntimeArtifactSet, SandboxId};
use crate::virtualization::VirtualizationMode;

pub(crate) const SV_MAX_EXTRA_DRIVES: usize = 2;
const DEFAULT_SV_BOOT_ARGS: &str =
    "console=tty0 reboot=k panic=1 pci=off root=/dev/vda ro rootwait init=/init";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct StratoVirtSandboxConfig {
    pub common: SandboxCommonConfig,
    pub cpu_count: u32,
    pub memory_mib: u32,
    pub kernel: PathBuf,
    pub binary: PathBuf,
    #[serde(default)]
    pub extra_boot_args: Option<String>,
    #[serde(skip)]
    pub recording: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct StratoVirtSnapshotConfig {
    pub common: SandboxCommonConfig,
    pub cpu_count: u32,
    pub memory_mib: u32,
    pub kernel: PathBuf,
    pub binary: PathBuf,
    pub state_path: PathBuf,
    pub memory_metadata_path: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_image: Option<PathBuf>,
    pub memory_layers: LayerChain,
    pub memory_virtual_size: u64,
    pub profile: StratoVirtLinuxSnapshot,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_startup_pack: Option<crate::snapshot::ResolvedStartupPack>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pause_root: Option<PathBuf>,
    #[serde(skip)]
    pub recording: bool,
}

#[derive(Clone)]
enum SvLaunchMode {
    Fresh(StratoVirtSandboxConfig),
    Snapshot(StratoVirtSnapshotConfig),
    Paused(StratoVirtSnapshotConfig),
    FreshWindows(StratoVirtWindowsConfig),
    SnapshotWindows(StratoVirtWindowsConfig),
    PausedWindows(StratoVirtWindowsConfig),
}

impl SvLaunchMode {
    fn common(&self) -> &SandboxCommonConfig {
        match self {
            Self::Fresh(config) => &config.common,
            Self::Snapshot(config) | Self::Paused(config) => &config.common,
            Self::FreshWindows(config)
            | Self::SnapshotWindows(config)
            | Self::PausedWindows(config) => &config.common,
        }
    }

    fn kind(&self) -> LaunchKind {
        match self {
            Self::Fresh(_) | Self::FreshWindows(_) => LaunchKind::Fresh,
            Self::Snapshot(_) | Self::SnapshotWindows(_) => LaunchKind::Snapshot,
            Self::Paused(_) | Self::PausedWindows(_) => LaunchKind::Paused,
        }
    }

    fn recording(&self) -> bool {
        match self {
            Self::Fresh(config) => config.recording,
            Self::Snapshot(config) | Self::Paused(config) => config.recording,
            Self::FreshWindows(_) | Self::SnapshotWindows(_) | Self::PausedWindows(_) => false,
        }
    }
    fn windows(&self) -> Option<&StratoVirtWindowsConfig> {
        match self {
            Self::FreshWindows(config)
            | Self::SnapshotWindows(config)
            | Self::PausedWindows(config) => Some(config),
            _ => None,
        }
    }
}

/// Engine specialisation using the StratoVirt driver.
pub type StratoVirtSandbox = Sandbox<StratoVirtDriver>;

/// Opaque private paused continuation for StratoVirt.
#[derive(Clone, Debug)]
pub struct StratoVirtPausedState {
    config: StratoVirtSnapshotConfig,
}

impl StratoVirtPausedState {
    pub(crate) fn new(config: StratoVirtSnapshotConfig) -> Self {
        Self { config }
    }

    pub(crate) fn decode(value: serde_json::Value) -> Result<Self> {
        let object = value
            .as_object()
            .context("StratoVirt paused state must be an object")?;
        ensure!(
            object.get("backend").and_then(|v| v.as_str()) == Some(STRATOVIRT_BACKEND),
            "StratoVirt paused state has wrong backend tag"
        );
        ensure!(
            !object.contains_key("guest"),
            "StratoVirt guest-tagged paused state must use its guest decoder"
        );
        ensure!(
            object.get("version").and_then(|v| v.as_u64()) == Some(SNAPSHOT_FORMAT_VERSION as u64),
            "unsupported StratoVirt paused state version"
        );
        let config_value = object
            .get("config")
            .context("missing StratoVirt paused config")?;
        let config: StratoVirtSnapshotConfig = serde_json::from_value(config_value.clone())
            .context("deserialize StratoVirt paused state")?;
        let root = config
            .pause_root
            .as_ref()
            .context("StratoVirt paused state is missing its private root")?;
        let state = canonical_file(&config.state_path)?;
        let memory = canonical_file(&config.memory_metadata_path)?;
        ensure!(
            state.starts_with(root) && memory.starts_with(root),
            "StratoVirt paused files are outside their private root"
        );
        Ok(Self { config })
    }
}

impl PausedSandboxState for StratoVirtPausedState {
    fn encode(&self) -> Result<serde_json::Value> {
        serde_json::to_value(serde_json::json!({
            "backend": STRATOVIRT_BACKEND,
            "version": SNAPSHOT_FORMAT_VERSION,
            "config": self.config,
        }))
        .context("serialize StratoVirt paused state")
    }

    fn runtime_artifacts(&self) -> RuntimeArtifactSet {
        RuntimeArtifactSet::from_overlaybd_image_configs(
            crate::sandbox::config::rootfs_and_extra_drive_image_config_paths(&self.config.common),
        )
    }

    fn control_plane_port(&self) -> Option<u16> {
        let port = self.config.common.control_plane_port;
        (port != 0).then_some(port)
    }
}

pub(crate) struct StratoVirtDriver {
    id: SandboxId,
    launch: SvLaunchMode,
    workspace: Option<Arc<TempDir>>,
    workspace_path: PathBuf,
    vm: Option<StratoVirtVm>,
    page_server: Option<PageServer>,
    metadata: Option<MetadataResponder>,
    network_binding: Option<crate::sandbox::driver::NetworkBinding>,
    rootfs_device_path: Option<PathBuf>,
    extra_drive_attachments: Vec<DriveMount>,
    hook_boot_args: Option<String>,
    memory_backing_path: Option<PathBuf>,
    reconstruct_incoming: Option<BootFiles>,
    resumed_reconstruction: bool,
    memory_upper_needs_sealing: bool,
    memory_layers: LayerChain,
    memory_image: Option<PathBuf>,
    memory_dir: Option<TempDir>,
    paused_profile: Option<StratoVirtLinuxSnapshot>,
    windows_runtime: Option<WindowsRuntime>,
    windows_paused: Option<WindowsPausedArtifacts>,
    windows_incoming: Option<BootFiles>,
    windows_recovery: Option<TempDir>,
    windows_resume_cold: bool,
}

#[derive(Clone)]
struct WindowsRuntime {
    firmware: PathBuf,
    variables: PathBuf,
    disk: PathBuf,
    disk_format: WindowsDiskFormat,
}

#[derive(Clone)]
struct WindowsPausedArtifacts {
    root: PathBuf,
    firmware: PathBuf,
    variables: PathBuf,
    disk_file: PathBuf,
    incoming: BootFiles,
    profile: WindowsSnapshot,
}

pub(crate) enum SvForkContext {
    Linux(StratoVirtSnapshotConfig),
    Windows(StratoVirtWindowsConfig),
}

pub(crate) enum PausePrecapture {
    Linux {
        pause_path: PathBuf,
        saved: BootFiles,
        profile: Box<StratoVirtLinuxSnapshot>,
        pid: nix::unistd::Pid,
        dirty: DirtyMemoryRanges,
    },
    Windows {
        pause_path: PathBuf,
        saved: BootFiles,
        firmware: PathBuf,
        variables: PathBuf,
        disk_file: PathBuf,
    },
}

impl StratoVirtDriver {
    fn create(id: SandboxId, launch: SvLaunchMode) -> Result<Self> {
        let config = ConfigManager::global_config();
        let work_root = config.stratovirt_work_dir();
        fs::create_dir_all(&work_root).ok();
        let workspace = tempfile::Builder::new()
            .prefix("agentenv-sv-")
            .tempdir_in(&work_root)
            .or_else(|_| tempfile::Builder::new().prefix("agentenv-sv-").tempdir())?;
        let workspace_path = workspace.path().to_path_buf();
        let memory_layers = match &launch {
            SvLaunchMode::Snapshot(config) | SvLaunchMode::Paused(config) => {
                config.memory_layers.clone()
            }
            SvLaunchMode::Fresh(_)
            | SvLaunchMode::FreshWindows(_)
            | SvLaunchMode::SnapshotWindows(_)
            | SvLaunchMode::PausedWindows(_) => LayerChain::default(),
        };
        let memory_image = match &launch {
            SvLaunchMode::Snapshot(config) | SvLaunchMode::Paused(config) => {
                config.memory_image.clone()
            }
            SvLaunchMode::Fresh(_)
            | SvLaunchMode::FreshWindows(_)
            | SvLaunchMode::SnapshotWindows(_)
            | SvLaunchMode::PausedWindows(_) => None,
        };
        let windows_incoming = launch.windows().and_then(|config| config.incoming.clone());
        Ok(Self {
            id,
            launch,
            workspace: Some(Arc::new(workspace)),
            workspace_path,
            vm: None,
            page_server: None,
            metadata: None,
            network_binding: None,
            rootfs_device_path: None,
            extra_drive_attachments: Vec::new(),
            hook_boot_args: None,
            memory_backing_path: None,
            reconstruct_incoming: None,
            resumed_reconstruction: false,
            memory_upper_needs_sealing: false,
            memory_layers,
            memory_image,
            memory_dir: None,
            paused_profile: None,
            windows_runtime: None,
            windows_paused: None,
            windows_incoming,
            windows_recovery: None,
            windows_resume_cold: false,
        })
    }

    fn memory_size_from_mib(memory_mib: u32) -> u64 {
        u64::from(memory_mib) << 20
    }

    fn memory_size(&self) -> u64 {
        match &self.launch {
            SvLaunchMode::Fresh(config) => Self::memory_size_from_mib(config.memory_mib),
            SvLaunchMode::Snapshot(config) | SvLaunchMode::Paused(config) => {
                Self::memory_size_from_mib(config.memory_mib)
            }
            SvLaunchMode::FreshWindows(config)
            | SvLaunchMode::SnapshotWindows(config)
            | SvLaunchMode::PausedWindows(config) => Self::memory_size_from_mib(config.memory_mib),
        }
    }

    fn cpu_count(&self) -> u32 {
        match &self.launch {
            SvLaunchMode::Fresh(config) => config.cpu_count,
            SvLaunchMode::Snapshot(config) | SvLaunchMode::Paused(config) => config.cpu_count,
            SvLaunchMode::FreshWindows(config)
            | SvLaunchMode::SnapshotWindows(config)
            | SvLaunchMode::PausedWindows(config) => config.cpu_count,
        }
    }

    fn kernel(&self) -> &Path {
        match &self.launch {
            SvLaunchMode::Fresh(config) => &config.kernel,
            SvLaunchMode::Snapshot(config) | SvLaunchMode::Paused(config) => &config.kernel,
            SvLaunchMode::FreshWindows(_)
            | SvLaunchMode::SnapshotWindows(_)
            | SvLaunchMode::PausedWindows(_) => Path::new(""),
        }
    }

    fn binary(&self) -> &Path {
        match &self.launch {
            SvLaunchMode::Fresh(config) => &config.binary,
            SvLaunchMode::Snapshot(config) | SvLaunchMode::Paused(config) => &config.binary,
            SvLaunchMode::FreshWindows(config)
            | SvLaunchMode::SnapshotWindows(config)
            | SvLaunchMode::PausedWindows(config) => &config.binary,
        }
    }

    fn balloon(&self) -> StratoVirtBalloon {
        match &self.launch {
            SvLaunchMode::Fresh(_) => default_balloon(),
            SvLaunchMode::Snapshot(config) | SvLaunchMode::Paused(config) => {
                config.profile.balloon.clone()
            }
            SvLaunchMode::FreshWindows(_)
            | SvLaunchMode::SnapshotWindows(_)
            | SvLaunchMode::PausedWindows(_) => default_balloon(),
        }
    }

    fn windows_config(&self) -> Option<&StratoVirtWindowsConfig> {
        self.launch.windows()
    }

    async fn copy_windows_file(source: &Path, destination: &Path, mode: u32) -> Result<()> {
        use std::os::unix::fs::PermissionsExt;
        let source = canonical_file(source)?;
        if let Some(parent) = destination.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let status = tokio::process::Command::new("cp")
            .args(["--sparse=always", "--reflink=auto", "--"])
            .arg(&source)
            .arg(destination)
            .kill_on_drop(true)
            .status()
            .await
            .context("start sparse Windows artifact copy")?;
        ensure!(
            status.success(),
            "copy Windows artifact {}: {status}",
            source.display()
        );
        tokio::fs::set_permissions(destination, fs::Permissions::from_mode(mode)).await?;
        tokio::fs::File::open(destination).await?.sync_all().await?;
        Ok(())
    }

    async fn prepare_windows_runtime(&self, input: &MachineInput) -> Result<WindowsRuntime> {
        let config = self
            .windows_config()
            .context("missing Windows driver config")?;
        let workspace = &input.workspace;
        let firmware = workspace.join("windows-firmware.raw");
        Self::copy_windows_file(&config.firmware, &firmware, 0o400).await?;
        let variables = workspace.join("uefi-vars.raw");
        Self::copy_windows_file(&config.variables, &variables, 0o600).await?;
        let destination = workspace.join(instance_disk_name(config.disk_format));
        Self::copy_windows_file(&config.disk, &destination, 0o600).await?;
        let (disk, disk_format) = (destination, config.disk_format);
        Ok(WindowsRuntime {
            firmware,
            variables,
            disk,
            disk_format,
        })
    }

    async fn spawn_windows_vm(
        &self,
        runtime: &WindowsRuntime,
        incoming: Option<&Path>,
    ) -> Result<StratoVirtVm> {
        let config = self
            .windows_config()
            .context("missing Windows driver config")?;
        let network = self
            .network_binding
            .as_ref()
            .context("missing StratoVirt network binding")?;
        let workspace = self.workspace_path.clone();
        let runtime_path = ConfigManager::global_config().runtime_path.clone();
        let volumes = self
            .extra_drive_attachments
            .iter()
            .map(|mount| (workspace.join(&mount.attachment_path), mount.read_only))
            .collect::<Vec<_>>();
        let work_lock = lock_vm_file(&workspace.join(".lock"), true)?;
        let disk_lock = lock_vm_file(&runtime.disk, false)?;
        let binary = config.binary.clone();
        let firmware = runtime.firmware.clone();
        let variables = runtime.variables.clone();
        let disk = runtime.disk.clone();
        let disk_format = runtime.disk_format;
        let cpus = config.cpu_count;
        let memory_mib = config.memory_mib;
        let incoming = incoming.map(Path::to_path_buf);
        let incoming_for_command = incoming.clone();
        let mut vm = StratoVirtVm::spawn(
            &workspace,
            &network.namespace_path,
            &runtime_path,
            work_lock,
            disk_lock,
            move |qmp| {
                windows::build_windows_command(&WindowsCommandSpec {
                    binary: &binary,
                    firmware: &firmware,
                    variables: &variables,
                    disk: &disk,
                    disk_format,
                    cpus,
                    memory_mib,
                    qmp_socket: qmp,
                    vnc_display: 20,
                    tap: Some("tap0"),
                    incoming: incoming_for_command.as_deref(),
                    volumes: &volumes,
                    windows_iso: None,
                    virtio_iso: None,
                })
            },
        )
        .await?;
        let status = tokio::select! {
            status = wait_for_qmp_status(&vm.qmp_socket) => status?,
            status = vm.child.wait() => bail!("StratoVirt Windows exited before QMP readiness: {}", status?),
        };
        if incoming.is_some() && status["running"] == false {
            vm.execute("cont").await?;
            ensure!(
                vm.execute("query-status").await?["running"] == true,
                "StratoVirt Windows failed to resume after incoming restore"
            );
        } else {
            ensure!(
                status["running"] == true,
                "expected running StratoVirt Windows VM: {status}"
            );
        }
        Ok(vm)
    }

    async fn windows_profile_from_paths(
        &self,
        boot_kind: WindowsBootKind,
        firmware_path: &Path,
        variables_path: &Path,
        disk_file_path: &Path,
        state_path: Option<&Path>,
        memory_path: Option<&Path>,
    ) -> Result<WindowsSnapshot> {
        let config = self
            .windows_config()
            .context("missing Windows driver config")?;
        let firmware = file_digest(firmware_path).await?;
        let variables = file_digest(variables_path).await?;
        let mut profile = WindowsSnapshot {
            format_version: 1,
            guest: "windows".into(),
            machine: "virt".into(),
            arch: "aarch64".into(),
            virtualization_mode: "kvm".into(),
            boot_kind,
            readiness: if config.envd_version.is_some() {
                WindowsReadiness::Envd
            } else {
                WindowsReadiness::Probe
            },
            envd_version: config.envd_version.clone(),
            control_plane_port: config.control_plane_port,
            firmware,
            variables,
            disk: WindowsDisk {
                format: config.disk_format,
                file: Some(file_digest(disk_file_path).await?),
            },
            volumes: config
                .common
                .extra_drives
                .iter()
                .enumerate()
                .map(|(slot, drive)| WindowsVolume {
                    slot: slot.try_into().unwrap_or(u16::MAX),
                    mount_path: drive.mount_path().to_string_lossy().into_owned(),
                    read_only: drive.read_only(),
                })
                .collect(),
            migration: None,
            image_versions: config.image_versions.clone(),
        };
        match boot_kind {
            WindowsBootKind::Memory => {
                let state_path = state_path.context("Windows migration state is missing")?;
                let memory_path = memory_path.context("Windows migration memory is missing")?;
                profile.migration = Some(WindowsMigrationProfile {
                    vmm_digest: FileDigest::describe_blocking(&which::which(&config.binary)?)?
                        .sha256,
                    cpu_profile: super::backend::cpu_profile()?,
                    state: file_digest(state_path).await?,
                    memory: file_digest(memory_path).await?,
                });
            }
            WindowsBootKind::Cold => {}
        }
        Ok(profile)
    }

    async fn capture_windows_files_and_profile(
        &self,
        snapshot_dir: &Path,
        migration: Option<(&Path, &Path)>,
        disk_file: &Path,
        vars_source: &Path,
        firmware_source: &Path,
    ) -> Result<WindowsRuntimeArtifacts> {
        let boot_kind = if migration.is_some() {
            WindowsBootKind::Memory
        } else {
            WindowsBootKind::Cold
        };
        let config = self
            .windows_config()
            .context("missing Windows driver config")?;
        let firmware_target = snapshot_dir.join("windows-firmware.raw");
        let variables_target = snapshot_dir.join("windows-vars.raw");
        Self::copy_windows_file(firmware_source, &firmware_target, 0o600).await?;
        Self::copy_windows_file(vars_source, &variables_target, 0o600).await?;
        let disk_target = snapshot_dir.join("windows-disk.img");
        Self::copy_windows_file(disk_file, &disk_target, 0o600).await?;
        let disk_runtime = WindowsDiskRuntime {
            path: disk_target.clone(),
            format: config.disk_format,
        };
        let (state_path, memory_path) = match migration {
            Some((state_source, memory_source)) => {
                let state_path = snapshot_dir.join("vm_state.bin");
                let memory_path = snapshot_dir.join("stratovirt-memory.bin");
                Self::copy_windows_file(state_source, &state_path, 0o600).await?;
                Self::copy_windows_file(memory_source, &memory_path, 0o600).await?;
                (Some(state_path), Some(memory_path))
            }
            None => (None, None),
        };
        let profile = self
            .windows_profile_from_paths(
                boot_kind,
                &firmware_target,
                &variables_target,
                &disk_target,
                state_path.as_deref(),
                memory_path.as_deref(),
            )
            .await?;
        Ok(WindowsRuntimeArtifacts {
            profile,
            firmware: firmware_target,
            variables: variables_target,
            disk: disk_runtime,
            state: state_path,
            memory: memory_path,
        })
    }

    async fn resume_windows_process(&mut self, incoming: Option<BootFiles>) -> Result<()> {
        let runtime = self
            .windows_runtime
            .clone()
            .context("missing Windows runtime for reconstruction")?;
        let workspace = self.workspace_path.clone();
        let incoming_dir = if let Some(files) = incoming {
            let dir = workspace.join("incoming");
            files.stage(&dir)?;
            Some(dir)
        } else {
            None
        };
        let vm = self
            .spawn_windows_vm(&runtime, incoming_dir.as_deref())
            .await?;
        self.vm = Some(vm);
        self.windows_incoming = None;
        self.windows_recovery = None;
        self.windows_resume_cold = false;
        self.resumed_reconstruction = true;
        Ok(())
    }

    async fn capture_windows_memory_snapshot(
        &mut self,
        snapshot_dir: &Path,
    ) -> SandboxCaptureResult<MachineSnapshot<()>> {
        let workspace = self.workspace_path.clone();
        let runtime = self
            .windows_runtime
            .clone()
            .context("missing Windows runtime for snapshot")
            .map_err(SandboxCaptureError::from)?;
        let migration = tempfile::Builder::new()
            .prefix("migration-")
            .tempdir_in(&workspace)
            .map_err(|e| SandboxCaptureError::recoverable(anyhow::Error::from(e)))?;
        let vm = self
            .vm
            .as_ref()
            .context("Windows VM is not running")
            .map_err(SandboxCaptureError::from)?;
        vm.save(migration.path(), false)
            .await
            .map_err(SandboxCaptureError::recoverable)?;
        let state = migration.path().join("state");
        let memory = migration.path().join("memory");
        for path in [&state, &memory] {
            let meta = fs::metadata(path)
                .with_context(|| format!("Windows capture file {}", path.display()))
                .map_err(SandboxCaptureError::from)?;
            if !(meta.is_file() && meta.len() > 0) {
                return Err(SandboxCaptureError::recoverable(anyhow::anyhow!(
                    "Windows capture file {} is empty",
                    path.display()
                )));
            }
        }
        // Keep the native pair independent of the export. A copy failure
        // after reaping must reconstruct the parent from these files.
        self.reap_migrated_writer().await?;
        self.windows_incoming = Some(BootFiles {
            state: state.clone(),
            memory: memory.clone(),
        });
        self.windows_recovery = Some(migration);
        let windows = self
            .capture_windows_files_and_profile(
                snapshot_dir,
                Some((&state, &memory)),
                &runtime.disk,
                &runtime.variables,
                &runtime.firmware,
            )
            .await
            .map_err(SandboxCaptureError::from)?;
        self.windows_resume_cold = false;
        self.windows_paused = None;
        let vm_state_path = windows.state.clone().unwrap_or_default();
        Ok(MachineSnapshot {
            vm_state_path,
            memory: SnapshotImageArtifacts {
                image_config_path: PathBuf::new(),
                layers: LayerChain::default(),
                virtual_size: 0,
            },
            stratovirt: None,
            windows: Some(windows),
            commit: (),
        })
    }

    async fn capture_windows_cold_snapshot(
        &mut self,
        snapshot_dir: &Path,
    ) -> SandboxCaptureResult<MachineSnapshot<()>> {
        let runtime = self
            .windows_runtime
            .clone()
            .context("missing Windows runtime for cold snapshot")
            .map_err(SandboxCaptureError::from)?;
        if !self.windows_resume_cold || self.vm.is_some() {
            return Err(SandboxCaptureError::terminal(anyhow::anyhow!(
                "Windows cold snapshot requires a clean shutdown"
            )));
        }
        let windows = self
            .capture_windows_files_and_profile(
                snapshot_dir,
                None,
                &runtime.disk,
                &runtime.variables,
                &runtime.firmware,
            )
            .await
            .map_err(SandboxCaptureError::from)?;
        self.windows_incoming = None;
        self.windows_paused = None;
        Ok(MachineSnapshot {
            vm_state_path: PathBuf::new(),
            memory: SnapshotImageArtifacts {
                image_config_path: PathBuf::new(),
                layers: LayerChain::default(),
                virtual_size: 0,
            },
            stratovirt: None,
            windows: Some(windows),
            commit: (),
        })
    }

    async fn precapture_windows_pause(
        &mut self,
        storage_root: &Path,
    ) -> SandboxCaptureResult<PausePrecapture> {
        fs::create_dir_all(storage_root)
            .map_err(|e| SandboxCaptureError::recoverable(anyhow::Error::from(e)))?;
        let pause_dir = tempfile::Builder::new()
            .prefix("sv-pause-")
            .tempdir_in(storage_root)
            .map_err(|e| SandboxCaptureError::recoverable(anyhow::Error::from(e)))?;
        let pause_path = pause_dir.path().to_path_buf();
        let runtime = self
            .windows_runtime
            .clone()
            .context("missing Windows runtime for pause")
            .map_err(SandboxCaptureError::from)?;
        let vm = self
            .vm
            .as_ref()
            .context("Windows VM is not running")
            .map_err(SandboxCaptureError::from)?;
        vm.save(&pause_path, false)
            .await
            .map_err(SandboxCaptureError::recoverable)?;
        let saved = BootFiles {
            state: pause_path.join("state"),
            memory: pause_path.join("memory"),
        };
        for path in [&saved.state, &saved.memory] {
            let meta = fs::metadata(path)
                .with_context(|| format!("Windows paused file {}", path.display()))
                .map_err(SandboxCaptureError::from)?;
            if !(meta.is_file() && meta.len() > 0) {
                return Err(SandboxCaptureError::recoverable(anyhow::anyhow!(
                    "Windows paused file {} is empty",
                    path.display()
                )));
            }
        }
        self.reap_migrated_writer().await?;
        self.windows_incoming = Some(saved.clone());
        self.windows_recovery = Some(pause_dir);
        let firmware = pause_path.join("windows-firmware.raw");
        let variables = pause_path.join("windows-vars.raw");
        Self::copy_windows_file(&runtime.firmware, &firmware, 0o600)
            .await
            .map_err(SandboxCaptureError::from)?;
        Self::copy_windows_file(&runtime.variables, &variables, 0o600)
            .await
            .map_err(SandboxCaptureError::from)?;
        let target = pause_path.join(instance_disk_name(runtime.disk_format));
        Self::copy_windows_file(&runtime.disk, &target, 0o600)
            .await
            .map_err(SandboxCaptureError::from)?;
        Ok(PausePrecapture::Windows {
            pause_path,
            saved,
            firmware,
            variables,
            disk_file: target,
        })
    }

    async fn capture_windows_paused_machine(
        &mut self,
        pre: PausePrecapture,
    ) -> SandboxCaptureResult<PausedMachineCapture> {
        let PausePrecapture::Windows {
            pause_path,
            saved,
            firmware,
            variables,
            disk_file,
        } = pre
        else {
            return Err(SandboxCaptureError::terminal(anyhow::anyhow!(
                "Linux pause pre-capture reached the Windows capture path"
            )));
        };
        let profile = self
            .windows_profile_from_paths(
                WindowsBootKind::Memory,
                &firmware,
                &variables,
                &disk_file,
                Some(&saved.state),
                Some(&saved.memory),
            )
            .await
            .map_err(SandboxCaptureError::from)?;
        self.windows_paused = Some(WindowsPausedArtifacts {
            root: pause_path.clone(),
            firmware,
            variables,
            disk_file,
            incoming: saved.clone(),
            profile,
        });
        Ok(PausedMachineCapture {
            vm_state_path: saved.state,
            memory: crate::sandbox::OverlaybdConfig {
                image_config_path: PathBuf::new(),
                read_only: true,
                runtime_upper_mode: overlaybd::config::UpperMode::LogStructured,
                layers: None,
            },
            memory_virtual_size: 0,
        })
    }

    fn verify_windows_profile(
        &self,
        profile: &WindowsSnapshot,
        config: &StratoVirtWindowsConfig,
    ) -> Result<()> {
        ensure!(
            profile.format_version == 1
                && profile.guest == "windows"
                && profile.machine == "virt"
                && profile.arch == "aarch64"
                && profile.virtualization_mode == "kvm",
            "Windows snapshot profile is incompatible with this node"
        );
        ensure!(
            profile.disk.format == config.disk_format,
            "Windows snapshot disk format differs from the configured disk"
        );
        ensure!(
            FileDigest::describe_blocking(&canonical_file(&config.firmware)?)?.sha256
                == profile.firmware.sha256,
            "Windows firmware digest differs from its profile"
        );
        let global = ConfigManager::global_config();
        ensure!(
            accepts_windows_firmware(
                &global.stratovirt.firmware_compatibility,
                &profile.firmware.sha256
            ),
            "Windows firmware is not accepted by stratovirt.firmware_compatibility"
        );
        ensure!(
            FileDigest::describe_blocking(&canonical_file(&config.variables)?)?.sha256
                == profile.variables.sha256,
            "Windows variables digest differs from its profile"
        );
        ensure!(
            FileDigest::describe_blocking(&canonical_file(&config.disk)?)?.sha256
                == profile
                    .disk
                    .file
                    .as_ref()
                    .context("Windows file disk profile is missing its digest")?
                    .sha256,
            "Windows disk digest differs from its profile"
        );
        match (&profile.migration, profile.boot_kind) {
            (Some(migration), WindowsBootKind::Memory) => {
                let exe = which::which(&config.binary)?;
                ensure!(
                    FileDigest::describe_blocking(&exe)?.sha256 == migration.vmm_digest
                        && super::backend::cpu_profile()? == migration.cpu_profile,
                    "Windows memory snapshot requires its original StratoVirt binary and CPU profile"
                );
                let incoming = config
                    .incoming
                    .as_ref()
                    .context("Windows memory snapshot is missing incoming files")?;
                ensure!(
                    FileDigest::describe_blocking(&canonical_file(&incoming.state)?)?.sha256
                        == migration.state.sha256
                        && FileDigest::describe_blocking(&canonical_file(&incoming.memory)?)?
                            .sha256
                            == migration.memory.sha256,
                    "Windows memory snapshot file digest mismatch"
                );
            }
            (None, WindowsBootKind::Cold) => {}
            _ => bail!("Windows profile boot kind and migration mismatch"),
        }
        ensure!(
            profile.envd_version == config.envd_version
                && profile.control_plane_port == config.control_plane_port,
            "Windows snapshot envd settings differ from launch configuration"
        );
        if profile.boot_kind == WindowsBootKind::Memory {
            ensure!(
                profile.volumes.len() == config.common.extra_drives.len(),
                "Windows memory snapshot volume layout differs from launch configuration"
            );
        } else {
            ensure!(
                profile.volumes.len() <= config.common.extra_drives.len(),
                "Windows snapshot volume layout exceeds launch configuration"
            );
        }
        for (slot, (volume, drive)) in profile
            .volumes
            .iter()
            .zip(&config.common.extra_drives)
            .enumerate()
        {
            ensure!(
                volume.slot as usize == slot
                    && volume.mount_path == drive.mount_path().to_string_lossy()
                    && volume.read_only == drive.read_only(),
                "Windows snapshot volume layout differs from launch configuration"
            );
        }
        Ok(())
    }

    fn validate_device_layout(&self) -> Result<()> {
        let common = self.common();
        ensure!(
            !ConfigManager::global_config().machine.disk_rate_limit.enabled,
            "StratoVirt cannot enforce Firecracker disk rate limiting; disable machine.disk_rate_limit"
        );
        if let Some(config) = self.windows_config() {
            ensure!(
                common.extra_drives.len() <= 16
                    && common.extra_drives.iter().all(ExtraDrive::is_volume),
                "StratoVirt Windows supports up to 16 NTFS persistent volumes"
            );
            ensure!(
                common.extra_drives.is_empty() || config.envd_version.is_some(),
                "Windows volumes require envd"
            );
            let mut mounts = Vec::<PathBuf>::new();
            for drive in &common.extra_drives {
                windows_volume_path(drive.mount_path())?;
                let path = PathBuf::from(drive.mount_path().to_string_lossy().to_ascii_lowercase());
                ensure!(
                    !mounts
                        .iter()
                        .any(|p| p.starts_with(&path) || path.starts_with(p)),
                    "overlapping Windows volume mount: {}",
                    drive.mount_path().display()
                );
                mounts.push(path);
            }
            ensure!(
                config.envd_version.is_some() || common.envd_access_token.is_none(),
                "Windows probe templates do not use envd tokens"
            );
            ensure!(
                common
                    .custom_extension_params
                    .as_ref()
                    .is_none_or(|params| params.is_empty()),
                "Windows guests do not support custom extension parameters"
            );
            ensure!(
                config.rootfs_virtual_size > 0,
                "Windows rootfs virtual size must be non-zero"
            );
            return Ok(());
        }
        ensure!(
            common.extra_drives.len() <= SV_MAX_EXTRA_DRIVES,
            "StratoVirt MicroVM supports at most {SV_MAX_EXTRA_DRIVES} extra drives including volumes"
        );
        match &self.launch {
            SvLaunchMode::Fresh(_) => {}
            SvLaunchMode::Snapshot(config) | SvLaunchMode::Paused(config) => {
                ensure!(
                    config.profile.migration.format_version == SNAPSHOT_FORMAT_VERSION,
                    "unsupported StratoVirt profile version"
                );
                ensure!(
                    config.profile.migration.arch == STRATOVIRT_ARCH
                        && config.profile.migration.machine == STRATOVIRT_MACHINE
                        && config.profile.migration.virtualization_mode == STRATOVIRT_MODE,
                    "StratoVirt snapshot requires aarch64 microvm KVM"
                );
                ensure!(
                    config.profile.memory_layout == STRATOVIRT_MEMORY_LAYOUT
                        && config.profile.external_memory_bytes > 0,
                    "StratoVirt native RAM snapshots are not supported"
                );
                ensure!(
                    config.memory_virtual_size == config.profile.external_memory_bytes
                        && config.profile.external_memory_bytes
                            == Self::memory_size_from_mib(config.memory_mib),
                    "StratoVirt snapshot memory size mismatch"
                );
                ensure!(
                    !config.memory_layers.layers.is_empty(),
                    "StratoVirt snapshot is missing external RAM layers"
                );
                validate_profile_devices(&config.profile, &common.extra_drives)?;
                ensure!(
                    config.profile.control_plane_port == common.control_plane_port,
                    "StratoVirt snapshot envd port differs from node configuration"
                );
            }
            _ => unreachable!("Windows layout returned above"),
        }
        Ok(())
    }

    fn command(
        &self,
        qmp: &str,
        input: &MachineInput,
        incoming: Option<&Path>,
        uffd_socket: Option<&Path>,
    ) -> Result<Command> {
        let network = input
            .network
            .as_ref()
            .context("missing StratoVirt network binding")?;
        let common = self.common();
        let workspace = &input.workspace;
        let tools = workspace.join("tools.ext4");
        if !tools.exists() {
            bail!("StratoVirt tools drive binding is missing");
        }
        let mut boot_args: Option<String> = Some(DEFAULT_SV_BOOT_ARGS.to_string());
        if !network.ip_boot_arg.trim().is_empty() {
            append_boot_arg(&mut boot_args, network.ip_boot_arg.trim());
        }
        append_boot_arg(&mut boot_args, GUEST_ARP_NOTIFY_BOOT_ARG);
        if let Some(drives_arg) = build_drives_boot_arg(&common.extra_drives) {
            append_boot_arg(&mut boot_args, &drives_arg);
        }
        if let SvLaunchMode::Fresh(config) = &self.launch {
            if let Some(extra) = config.extra_boot_args.as_deref() {
                if !extra.trim().is_empty() {
                    append_boot_arg(&mut boot_args, extra.trim());
                }
            }
        }
        if let Some(hook_args) = input
            .hook_boot_args
            .as_deref()
            .filter(|args| !args.trim().is_empty())
        {
            append_boot_arg(&mut boot_args, hook_args.trim());
        }
        let boot_args = boot_args.unwrap_or_default();
        let balloon = self.balloon();
        let memory_mib = match &self.launch {
            SvLaunchMode::Fresh(config) => config.memory_mib,
            SvLaunchMode::Snapshot(config) | SvLaunchMode::Paused(config) => config.memory_mib,
            _ => bail!("Windows launch does not use the Linux command builder"),
        };
        let mut command = Command::new(self.binary());
        command.args([
            "-machine",
            "microvm",
            "-S",
            "-smp",
            &self.cpu_count().to_string(),
            "-m",
            &format!("{memory_mib}M"),
            "-kernel",
            path_arg(self.kernel())?,
            "-append",
            &boot_args,
            "-qmp",
            &format!("unix:{qmp},server,nowait"),
            "-serial",
            "file,path=serial.log",
            "-D",
            "stratovirt.log",
        ]);
        add_disk(&mut command, "tools", &tools, true)?;
        add_disk(&mut command, "rootfs", &input.rootfs_device_path, false)?;
        for (index, mount) in input.extra_drive_attachments.iter().enumerate() {
            let path = workspace.join(&mount.attachment_path);
            add_disk(
                &mut command,
                &format!("extra{index}"),
                &path,
                mount.read_only,
            )?;
        }
        command.args([
            "-netdev",
            "tap,id=tapnet,ifname=tap0",
            "-device",
            "virtio-net-device,netdev=tapnet,id=eth0,mac=06:00:AC:10:00:02",
            "-device",
            &format!(
                "virtio-balloon-device,id=balloon0,free-page-reporting={},deflate-on-oom={}",
                balloon.free_page_reporting, balloon.deflate_on_oom
            ),
        ]);
        if let Some(path) = incoming {
            let mut uri = format!("file:{}", path_arg(path)?);
            if let Some(socket) = uffd_socket {
                uri.push_str(&format!(
                    ",mapped=false,memory=external,uffd_sock={}",
                    path_arg(socket)?
                ));
            }
            command.args(["-incoming", &uri]);
        }
        Ok(command)
    }

    fn metadata_handler(&self) -> Result<MetadataHandler> {
        let common = self.common();
        let metadata = common
            .guest_metadata
            .clone()
            .unwrap_or_else(|| crate::sandbox::GuestMetadata::new(self.id, "unknown"));
        MetadataHandler::new(&metadata, None)
    }

    async fn activate_vm(
        &mut self,
        network: &crate::sandbox::driver::NetworkBinding,
    ) -> Result<()> {
        if self.metadata.is_none() {
            let handler = self.metadata_handler()?;
            self.metadata = Some(MetadataResponder::start(
                network.namespace_path.clone(),
                handler,
            )?);
        }
        let vm = self.vm.as_ref().context("StratoVirt VM is not running")?;
        vm.execute("cont").await?;
        ensure!(
            vm.execute("query-status").await?["running"] == true,
            "StratoVirt Linux failed to resume"
        );
        Ok(())
    }

    async fn save_linux(&self, vm: &StratoVirtVm, directory: &Path) -> Result<()> {
        vm.save(directory, true).await?;
        // Migration drains StratoVirt's requests, but direct=off can leave writes
        // in the host block cache. Flush before the engine seals the ublk layers,
        // especially on pause where disk capture races the old process exiting.
        for mount in &self.extra_drive_attachments {
            if !mount.read_only {
                let path = self.workspace_path.join(&mount.attachment_path);
                tokio::fs::File::open(&path)
                    .await?
                    .sync_all()
                    .await
                    .with_context(|| format!("flush StratoVirt drive {}", mount.drive_id))?;
            }
        }
        Ok(())
    }

    async fn capture_profile_and_files(
        &self,
        saved: &BootFiles,
    ) -> Result<StratoVirtLinuxSnapshot> {
        let migration = capture_profile(self.binary()).await?;
        let kernel_digest = capture_kernel_digest(self.kernel()).await?;
        let state = file_digest(&saved.state).await?;
        let memory = file_digest(&saved.memory).await?;
        let devices = build_devices(&self.common().extra_drives);
        if devices.len() > 4 {
            bail!("StratoVirt supports at most four block devices");
        }
        Ok(StratoVirtLinuxSnapshot {
            migration,
            kernel_digest,
            control_plane_port: self.common().control_plane_port,
            memory_layout: STRATOVIRT_MEMORY_LAYOUT.to_string(),
            external_memory_bytes: self.memory_size(),
            state,
            memory,
            devices,
            network: default_network(),
            balloon: self.balloon(),
        })
    }
}

impl StratoVirtDriver {
    async fn reap_migrated_writer(&mut self) -> SandboxCaptureResult<()> {
        let mut vm = self.vm.take().context("missing migrated StratoVirt VM")?;
        vm.terminate_paused()
            .await
            .map_err(SandboxCaptureError::terminal)?;
        if let Some(server) = self.page_server.take() {
            server
                .finish()
                .await
                .map_err(SandboxCaptureError::terminal)?;
        }
        Ok(())
    }

    async fn reconstruct_parent(&mut self) -> Result<()> {
        let files = self
            .reconstruct_incoming
            .clone()
            .context("missing StratoVirt reconstruction files")?;
        let workspace = self.workspace_path.clone();
        let network = self
            .network_binding
            .clone()
            .context("missing StratoVirt network binding for reconstruction")?;
        let rootfs = self
            .rootfs_device_path
            .clone()
            .context("missing StratoVirt rootfs device for reconstruction")?;
        let memory_backing = self
            .memory_backing_path
            .clone()
            .context("missing StratoVirt memory backing for reconstruction")?;
        let incoming = workspace.join("incoming");
        files.stage(&incoming)?;
        let handoff = Handoff::bind(&workspace, &memory_backing)?;
        let input = MachineInput {
            workspace: workspace.clone(),
            rootfs_device_path: rootfs,
            extra_drive_attachments: self.extra_drive_attachments.clone(),
            network: Some(network.clone()),
            memory_backing_path: Some(memory_backing),
            hook_boot_args: self.hook_boot_args.clone(),
        };
        let build_vm =
            |qmp: &str| self.command(qmp, &input, Some(&incoming), Some(handoff.socket.as_path()));
        let work_lock = lock_vm_file(&workspace.join(".lock"), true)?;
        let disk_lock = lock_vm_file(&input.rootfs_device_path, false)?;
        let mut vm = StratoVirtVm::spawn(
            &workspace,
            &network.namespace_path,
            &ConfigManager::global_config().runtime_path,
            work_lock,
            disk_lock,
            build_vm,
        )
        .await?;
        let server = handoff.start(&mut vm, self.memory_size()).await?;
        let status = tokio::select! {
            status = wait_for_qmp_status(&vm.qmp_socket) => status?,
            status = vm.child.wait() => bail!("StratoVirt exited before reconstruction QMP readiness: {}", status?),
        };
        ensure!(
            status["running"] == false,
            "expected paused reconstructed StratoVirt VM: {status}"
        );
        self.vm = Some(vm);
        self.page_server = Some(server);
        self.activate_vm(&network).await?;
        self.reconstruct_incoming = None;
        self.resumed_reconstruction = true;
        Ok(())
    }
}

fn accepts_windows_firmware(allowed: &[PathBuf], digest: &str) -> bool {
    allowed.is_empty()
        || allowed.iter().any(|path| {
            FileDigest::describe_blocking(path).is_ok_and(|firmware| firmware.sha256 == digest)
        })
}

fn validate_profile_devices(
    profile: &StratoVirtLinuxSnapshot,
    drives: &[ExtraDrive],
) -> Result<()> {
    ensure!(
        profile.devices == build_devices(drives),
        "StratoVirt captured device layout does not match requested launch drives"
    );
    Ok(())
}

fn add_disk(command: &mut Command, id: &str, path: &Path, read_only: bool) -> Result<()> {
    let mode = if read_only { "on" } else { "off" };
    command.args([
        "-drive",
        &format!(
            "file={},id={id},format=raw,direct=off,aio=off,readonly={mode}",
            path_arg(path)?
        ),
        "-device",
        &format!("virtio-blk-device,drive={id},id=blk-{id}"),
    ]);
    Ok(())
}

impl StratoVirtSandbox {
    pub(crate) fn new(
        config: StratoVirtSandboxConfig,
        id: SandboxId,
        storage_root: Option<&Path>,
    ) -> Result<Self> {
        let driver = StratoVirtDriver::create(id, SvLaunchMode::Fresh(config))?;
        driver.validate_device_layout()?;
        Sandbox::from_driver(id, storage_root, driver)
    }

    pub(crate) fn from_snapshot(
        snapshot: &SnapshotRecord<Arc<crate::snapshot::SnapshotHandle>>,
        launch_config: &SandboxLaunchConfig,
        storage_root: Option<&Path>,
    ) -> Result<Self> {
        if !launch_config.extra_drives.iter().all(ExtraDrive::is_volume) {
            bail!("StratoVirt restore cannot add new attached drives");
        }
        let manifest = snapshot.manifest.runtime_manifest();
        ensure!(
            manifest.backend == STRATOVIRT_BACKEND,
            "snapshot was not captured by StratoVirt"
        );
        let artifacts = manifest
            .stratovirt
            .as_ref()
            .context("StratoVirt snapshot is missing its profile artifacts")?;
        let global = ConfigManager::global_config();
        let mut common = SandboxCommonConfig::from_app_config(global)?
            .for_runnable_snapshot(snapshot, STRATOVIRT_BACKEND)?;
        common.apply_snapshot_launch(snapshot, launch_config)?;
        let config = StratoVirtSnapshotConfig {
            common,
            cpu_count: snapshot.config.resources.cpu_count,
            memory_mib: snapshot.config.resources.memory_mib,
            kernel: global.resolved_kernel_image_path(),
            binary: global
                .stratovirt_binary_path()
                .context("StratoVirt is not configured on this node")?
                .to_path_buf(),
            state_path: manifest.vm_state_path.clone(),
            memory_metadata_path: artifacts.memory_file.clone(),
            memory_image: Some(manifest.memory.image_config_path.clone()),
            memory_layers: manifest.memory.layers.clone(),
            memory_virtual_size: manifest.memory.virtual_size,
            profile: artifacts.profile.clone(),
            memory_startup_pack: manifest.memory_startup_pack.clone(),
            pause_root: None,
            recording: false,
        };
        let driver =
            StratoVirtDriver::create(launch_config.sandbox_id, SvLaunchMode::Snapshot(config))?;
        driver.validate_device_layout()?;
        let mut sandbox = Sandbox::from_driver(launch_config.sandbox_id, storage_root, driver)?;
        sandbox.resources.source_snapshot = Some(snapshot.manifest.clone());
        Ok(sandbox)
    }

    pub(crate) fn new_windows(
        config: StratoVirtWindowsConfig,
        id: SandboxId,
        storage_root: Option<&Path>,
    ) -> Result<Self> {
        let driver = StratoVirtDriver::create(id, SvLaunchMode::FreshWindows(config))?;
        driver.validate_device_layout()?;
        Sandbox::from_driver(id, storage_root, driver)
    }

    pub(crate) fn from_windows_snapshot_config(
        config: StratoVirtWindowsConfig,
        id: SandboxId,
        storage_root: Option<&Path>,
        source_snapshot: Option<Arc<crate::snapshot::SnapshotHandle>>,
    ) -> Result<Self> {
        let driver = StratoVirtDriver::create(id, SvLaunchMode::SnapshotWindows(config))?;
        driver.validate_device_layout()?;
        let mut sandbox = Sandbox::from_driver(id, storage_root, driver)?;
        sandbox.resources.source_snapshot = source_snapshot;
        Ok(sandbox)
    }

    pub(crate) fn from_windows_paused_state(
        state: &StratoVirtWindowsPausedState,
        id: SandboxId,
        envd_access_token: Option<crate::sandbox::EnvdAccessToken>,
        storage_root: &Path,
    ) -> Result<Self> {
        let mut config = state.config().clone();
        config.common.set_runtime_identity(id, envd_access_token);
        let driver = StratoVirtDriver::create(id, SvLaunchMode::PausedWindows(config))?;
        driver.validate_device_layout()?;
        Sandbox::from_driver(id, Some(storage_root), driver)
    }

    pub(crate) fn from_paused_state(
        state: &StratoVirtPausedState,
        id: SandboxId,
        envd_access_token: Option<crate::sandbox::EnvdAccessToken>,
        storage_root: &Path,
    ) -> Result<Self> {
        let mut config = state.config.clone();
        config.common.set_runtime_identity(id, envd_access_token);
        let driver = StratoVirtDriver::create(id, SvLaunchMode::Paused(config))?;
        driver.validate_device_layout()?;
        Sandbox::from_driver(id, Some(storage_root), driver)
    }
}

#[async_trait]
impl VmmDriver for StratoVirtDriver {
    type Capture = ();
    type SnapshotCommit = ();
    type Precapture = PausePrecapture;
    type ForkContext = SvForkContext;

    fn launch_kind(&self) -> LaunchKind {
        self.launch.kind()
    }
    fn guest_kind(&self) -> crate::sandbox::driver::GuestKind {
        if self.windows_config().is_some() {
            crate::sandbox::driver::GuestKind::Windows
        } else {
            crate::sandbox::driver::GuestKind::Linux
        }
    }
    fn rootfs_is_runtime_device(&self) -> bool {
        self.windows_config().is_none()
    }
    fn uses_dhcp_network(&self) -> bool {
        self.windows_config().is_some()
    }
    fn guest_envd_enabled(&self) -> bool {
        self.windows_config()
            .is_none_or(|config| config.envd_version.is_some())
    }
    fn supports_cold_snapshot(&self) -> bool {
        self.windows_config().is_some()
    }
    fn will_reconstruct_on_resume(&self) -> bool {
        self.windows_config().is_some()
            && (self.windows_resume_cold || self.windows_incoming.is_some())
    }
    async fn prepare_volume_capture(
        &mut self,
        envd: Option<&crate::sandbox::envd::EnvdInstance>,
    ) -> Result<()> {
        if self.windows_config().is_none() {
            return Ok(());
        }
        let vm = self.vm.as_mut().context("Windows VM is not running")?;
        ensure!(
            vm.child.try_wait()?.is_none(),
            "Windows VM exited before orderly shutdown"
        );
        if let Some(envd) = envd {
            let executor = crate::sandbox::Executor::new(envd.clone());
            let result = tokio::time::timeout(
                Duration::from_secs(10),
                executor.run_command(r"C:\Windows\System32\shutdown.exe", &["/s", "/t", "3"]),
            )
            .await
            .context("request orderly Windows shutdown")??;
            ensure!(
                result.exit_code == 0,
                "Windows rejected orderly shutdown (exit {})",
                result.exit_code
            );
        } else {
            vm.execute("system_powerdown").await?;
        }
        let status = tokio::time::timeout(Duration::from_secs(120), vm.child.wait())
            .await
            .context("Windows did not finish orderly shutdown")??;
        ensure!(status.success(), "StratoVirt Windows exited with {status}");
        self.vm.take();
        self.windows_resume_cold = true;
        Ok(())
    }
    async fn wait_for_guest_ready(
        &self,
        envd: Option<&crate::sandbox::envd::EnvdInstance>,
    ) -> Result<()> {
        let Some(config) = self.windows_config() else {
            return Ok(());
        };
        ensure!(self.vm.is_some(), "Windows VM is not running");
        let network = self
            .network_binding
            .as_ref()
            .context("missing Windows network binding")?;
        windows::wait_windows_readiness(envd, config, self.id, network.host_interaction_ip).await
    }
    fn common(&self) -> &SandboxCommonConfig {
        self.launch.common()
    }
    fn validate(&self) -> Result<()> {
        ensure!(
            cfg!(target_arch = "aarch64")
                && ConfigManager::global_config().virtualization_mode == VirtualizationMode::Kvm,
            "StratoVirt requires an AArch64 KVM node"
        );
        let config = ConfigManager::global_config();
        ensure!(
            config.stratovirt_binary_path().is_some(),
            "StratoVirt binary is not configured"
        );
        let binary = self.binary();
        ensure!(
            binary.is_file(),
            "StratoVirt binary not found at {}",
            binary.display()
        );
        self.common().validate_persisted_artifacts()?;
        self.validate_device_layout()?;
        if let Some(windows) = self.windows_config() {
            ensure!(
                config.windows_enabled(),
                "Windows guests require stratovirt.windows_enabled = true"
            );
            ensure!(windows.binary.is_file(), "StratoVirt binary not found");
            ensure!(
                windows.firmware.is_file() && windows.variables.is_file() && windows.disk.is_file(),
                "Windows firmware, variables or disk artifact is missing"
            );
            if windows.envd_version.is_some() {
                ensure!(
                    windows.common.envd_access_token.is_some(),
                    "Windows envd requires a sandbox access token"
                );
            }
            if let Some(profile) = windows.profile.as_ref() {
                self.verify_windows_profile(profile, windows)?;
            }
            return Ok(());
        }
        ensure!(
            self.kernel().is_file(),
            "kernel image not found at {}",
            self.kernel().display()
        );
        if let SvLaunchMode::Snapshot(snapshot) | SvLaunchMode::Paused(snapshot) = &self.launch {
            verify_profile(binary, self.kernel(), &snapshot.profile)?;
            ensure!(
                snapshot.state_path.is_file()
                    && snapshot.memory_metadata_path.is_file()
                    && snapshot.memory_image.as_ref().is_some_and(|p| p.is_file()),
                "StratoVirt snapshot artifacts are missing"
            );
        }
        Ok(())
    }
    fn initial_rootfs_virtual_size(&self) -> Option<u64> {
        if let Some(windows) = self.windows_config() {
            return Some(windows.rootfs_virtual_size);
        }
        match &self.launch {
            SvLaunchMode::Fresh(_) => None,
            SvLaunchMode::Snapshot(config) | SvLaunchMode::Paused(config) => {
                config.common.rootfs_virtual_size
            }
            _ => None,
        }
    }
    fn allocate_workspace(&mut self) -> Result<Arc<TempDir>> {
        self.workspace
            .take()
            .context("StratoVirt workspace already allocated")
    }
    fn rootfs_plan(&self) -> Result<RootfsPlan> {
        if let Some(windows) = self.windows_config() {
            let global = ConfigManager::global_config();
            let image_config = crate::sandbox::OverlaybdConfig {
                image_config_path: windows.disk.clone(),
                read_only: false,
                runtime_upper_mode: global.ublk.overlaybd.runtime_upper_mode,
                layers: None,
            };
            let mode = match &self.launch {
                SvLaunchMode::FreshWindows(_) => RootfsRuntimeMode::Fresh,
                SvLaunchMode::SnapshotWindows(_) => RootfsRuntimeMode::Snapshot,
                SvLaunchMode::PausedWindows(_) => RootfsRuntimeMode::Paused,
                _ => unreachable!(),
            };
            return Ok(RootfsPlan {
                image_config,
                requested_virtual_size: Some(windows.rootfs_virtual_size),
                known_source_virtual_size: (mode != RootfsRuntimeMode::Fresh)
                    .then_some(windows.rootfs_virtual_size),
                allow_shrink: false,
                mode,
            });
        }
        let common = self.common();
        let image_config = common
            .rootfs_image_config
            .clone()
            .context("missing StratoVirt rootfs image config")?;
        match &self.launch {
            SvLaunchMode::Fresh(_) => Ok(RootfsPlan {
                image_config,
                requested_virtual_size: common.rootfs_virtual_size,
                known_source_virtual_size: None,
                allow_shrink: common.rootfs_allow_shrink,
                mode: RootfsRuntimeMode::Fresh,
            }),
            SvLaunchMode::Snapshot(_) | SvLaunchMode::Paused(_) => {
                let size = common
                    .rootfs_virtual_size
                    .context("snapshot rootfs virtual size is missing")?;
                Ok(RootfsPlan {
                    image_config,
                    requested_virtual_size: Some(size),
                    known_source_virtual_size: Some(size),
                    allow_shrink: false,
                    mode: if matches!(self.launch, SvLaunchMode::Paused(_)) {
                        RootfsRuntimeMode::Paused
                    } else {
                        RootfsRuntimeMode::Snapshot
                    },
                })
            }
            _ => unreachable!("Windows rootfs returned above"),
        }
    }
    fn extra_drive_prepare_mode(
        &self,
        _index: usize,
        _drive: &ExtraDrive,
        is_new: bool,
    ) -> Result<ExtraDrivePrepareMode> {
        let allow_shrink = ConfigManager::global_config().ublk.overlaybd.allow_shrink;
        if self.windows_config().is_some() {
            ensure!(
                _drive.is_volume(),
                "Windows supports only NTFS persistent volumes"
            );
            if matches!(self.launch, SvLaunchMode::FreshWindows(_)) {
                return Ok(ExtraDrivePrepareMode::Fresh { allow_shrink });
            } else if is_new && !_drive.is_volume() {
                bail!("StratoVirt restore cannot attach new drives");
            } else if matches!(self.launch, SvLaunchMode::PausedWindows(_)) {
                return Ok(ExtraDrivePrepareMode::Paused);
            } else {
                return Ok(ExtraDrivePrepareMode::Snapshot);
            }
        }
        if matches!(self.launch, SvLaunchMode::Fresh(_)) {
            Ok(ExtraDrivePrepareMode::Fresh { allow_shrink })
        } else if is_new && !_drive.is_volume() {
            bail!("StratoVirt restore cannot attach new drives")
        } else if matches!(self.launch, SvLaunchMode::Paused(_)) {
            Ok(ExtraDrivePrepareMode::Paused)
        } else {
            Ok(ExtraDrivePrepareMode::Snapshot)
        }
    }
    fn memory_plan(&self) -> Option<MemoryPlan> {
        if self.windows_config().is_some() {
            return None;
        }
        match &self.launch {
            SvLaunchMode::Fresh(_) => None,
            SvLaunchMode::Snapshot(config) | SvLaunchMode::Paused(config) => {
                if config.recording {
                    Some(MemoryPlan::DedicatedRecording {
                        image_config_path: config
                            .memory_image
                            .clone()
                            .unwrap_or_else(|| config.memory_metadata_path.clone()),
                        vm_state_path: config.state_path.clone(),
                    })
                } else {
                    Some(MemoryPlan::Shared {
                        image_config_path: config
                            .memory_image
                            .clone()
                            .context("StratoVirt snapshot memory image is missing")
                            .ok()?,
                        virtual_size: config.memory_virtual_size,
                        startup_pack: config.memory_startup_pack.clone(),
                        read_only_upper: false,
                    })
                }
            }
            _ => None,
        }
    }
    fn resume_memory_plan(&self) -> Option<MemoryPlan> {
        self.reconstruct_incoming.as_ref()?;
        Some(MemoryPlan::Shared {
            image_config_path: self.memory_image.clone()?,
            virtual_size: self.memory_size(),
            // A launch pack describes the original snapshot's RAM.
            startup_pack: None,
            read_only_upper: false,
        })
    }
    fn update_memory_backing_path(&mut self, path: Option<PathBuf>) {
        self.memory_backing_path = path;
    }
    fn take_resumed_reconstruction(&mut self) -> bool {
        std::mem::take(&mut self.resumed_reconstruction)
    }
    fn manifest_identity(&self) -> ManifestIdentity {
        if self.windows_config().is_some() {
            return ManifestIdentity {
                backend: STRATOVIRT_BACKEND,
                physical_extra_drive_count: 0,
                volume_drive_slots: self.common().extra_drives.len(),
            };
        }
        ManifestIdentity {
            backend: STRATOVIRT_BACKEND,
            physical_extra_drive_count: self
                .common()
                .extra_drives
                .iter()
                .filter(|d| !d.is_volume())
                .count(),
            volume_drive_slots: 0,
        }
    }
    fn envd_timeouts(&self) -> (Duration, Duration) {
        let envd = &ConfigManager::global_config().envd;
        (
            Duration::from_secs(envd.init_timeout_secs),
            Duration::from_millis(envd.poll_ms),
        )
    }
    fn stop_timeout(&self) -> Duration {
        Duration::from_secs(
            ConfigManager::global_config()
                .firecracker
                .socket_timeout_secs,
        )
    }
    fn suppress_custom_extension_hooks(&self) -> bool {
        self.windows_config().is_some() || self.launch.recording()
    }
    async fn prepare_start(&mut self) -> Result<()> {
        if self.windows_config().is_none() {
            uffd::check_support()?;
        }
        Ok(())
    }
    async fn acquire(&mut self) -> Result<AcquiredMachine> {
        Ok(AcquiredMachine {
            workspace: None,
            network_slot: None,
        })
    }
    fn bind_tools_drive(&self, workspace: &Path, tools: &Path) -> Result<()> {
        let tools = fs::canonicalize(tools)
            .with_context(|| format!("resolve StratoVirt tools drive {}", tools.display()))?;
        let target = workspace.join("tools.ext4");
        if target.exists() {
            let _ = fs::remove_file(&target);
        }
        std::os::unix::fs::symlink(tools, target)?;
        Ok(())
    }
    async fn prepare_and_activate(&mut self, input: MachineInput) -> Result<()> {
        let network = input
            .network
            .clone()
            .context("missing StratoVirt network binding")?;
        let workspace = input.workspace.clone();
        self.workspace_path = workspace.clone();
        self.rootfs_device_path = Some(input.rootfs_device_path.clone());
        self.extra_drive_attachments = input.extra_drive_attachments.clone();
        self.hook_boot_args = input.hook_boot_args.clone();
        self.memory_backing_path = input.memory_backing_path.clone();
        if self.windows_config().is_some() {
            self.network_binding = Some(network);
            let runtime = self.prepare_windows_runtime(&input).await?;
            let incoming_files = self.windows_incoming.clone();
            let incoming_dir = if let Some(files) = &incoming_files {
                let dir = workspace.join("incoming");
                files.stage(&dir)?;
                Some(dir)
            } else {
                None
            };
            let vm = self
                .spawn_windows_vm(&runtime, incoming_dir.as_deref())
                .await?;
            self.vm = Some(vm);
            self.windows_runtime = Some(runtime);
            self.windows_incoming = None;
            self.windows_resume_cold = false;
            debug!(sandbox_id = %self.id, "StratoVirt Windows guest activated");
            return Ok(());
        }
        let incoming = workspace.join("incoming");
        let mut uffd_handoff = None;
        if let SvLaunchMode::Snapshot(config) | SvLaunchMode::Paused(config) = &self.launch {
            let files = BootFiles {
                state: config.state_path.clone(),
                memory: config.memory_metadata_path.clone(),
            };
            files.stage(&incoming)?;
        }
        if let Some(memory_backing) = input.memory_backing_path.as_deref() {
            let handoff = Handoff::bind(&workspace, memory_backing)?;
            uffd_handoff = Some(handoff);
        }
        let rootfs = input.rootfs_device_path.clone();
        if !rootfs.exists() {
            bail!("StratoVirt rootfs device is missing");
        }
        let incoming_opt = matches!(
            self.launch,
            SvLaunchMode::Snapshot(_) | SvLaunchMode::Paused(_)
        )
        .then_some(incoming.as_path());
        let build_vm = |qmp: &str| {
            self.command(
                qmp,
                &input,
                incoming_opt,
                uffd_handoff.as_ref().map(|h| h.socket.as_path()),
            )
        };
        let work_lock = lock_vm_file(&workspace.join(".lock"), true)?;
        let disk_lock = lock_vm_file(&rootfs, false)?;
        let mut vm = StratoVirtVm::spawn(
            &workspace,
            &network.namespace_path,
            &ConfigManager::global_config().runtime_path,
            work_lock,
            disk_lock,
            build_vm,
        )
        .await?;
        if let Some(handoff) = uffd_handoff {
            let size = self.memory_size();
            let server = handoff.start(&mut vm, size).await?;
            self.page_server = Some(server);
        }
        let status = tokio::select! {
            status = wait_for_qmp_status(&vm.qmp_socket) => status?,
            status = vm.child.wait() => bail!("StratoVirt exited before QMP readiness: {}", status?),
        };
        ensure!(
            status["running"] == false,
            "expected paused StratoVirt VM: {status}"
        );
        self.vm = Some(vm);
        self.network_binding = Some(network.clone());
        self.activate_vm(&network).await?;
        debug!(sandbox_id = %self.id, "StratoVirt guest activated");
        Ok(())
    }
    async fn pause_execution(&mut self) -> Result<()> {
        let vm = self.vm.as_ref().context("StratoVirt VM is not running")?;
        vm.execute("stop").await?;
        ensure!(
            vm.execute("query-status").await?["running"] == false,
            "StratoVirt did not stop"
        );
        Ok(())
    }
    async fn capture_cold_snapshot_machine(
        &mut self,
        snapshot_dir: &Path,
        _storage_root: &Path,
    ) -> SandboxCaptureResult<MachineSnapshot<Self::SnapshotCommit>> {
        if self.windows_config().is_none() {
            return Err(SandboxCaptureError::recoverable(anyhow::anyhow!(
                "cold snapshot capture is only supported for Windows StratoVirt guests"
            )));
        }
        self.capture_windows_cold_snapshot(snapshot_dir).await
    }

    async fn capture_snapshot_machine(
        &mut self,
        _capture: &mut Self::Capture,
        snapshot_dir: &Path,
        memory_source: Option<&Path>,
        _storage_root: &Path,
        mode: MemoryCaptureMode,
    ) -> SandboxCaptureResult<MachineSnapshot<Self::SnapshotCommit>> {
        if self.windows_config().is_some() {
            return self.capture_windows_memory_snapshot(snapshot_dir).await;
        }
        let workspace = self.workspace_path.clone();
        let migration = tempfile::Builder::new()
            .prefix("migration-")
            .tempdir_in(&workspace)
            .map_err(|e| SandboxCaptureError::recoverable(anyhow::Error::from(e)))?;
        let vm = self.vm.as_ref().context("StratoVirt VM is not running")?;
        self.save_linux(vm, migration.path())
            .await
            .map_err(SandboxCaptureError::recoverable)?;
        let temp_files = BootFiles {
            state: migration.path().join("state"),
            memory: migration.path().join("memory"),
        };
        for path in [&temp_files.state, &temp_files.memory] {
            let meta = fs::metadata(path)
                .with_context(|| format!("StratoVirt capture file {}", path.display()))
                .map_err(SandboxCaptureError::from)?;
            if !(meta.is_file() && meta.len() > 0) {
                return Err(SandboxCaptureError::recoverable(anyhow::anyhow!(
                    "StratoVirt capture file {} is empty",
                    path.display()
                )));
            }
        }
        let saved = temp_files
            .persist_fixed(snapshot_dir, "vm_state.bin", "stratovirt-memory.bin")
            .await
            .map_err(SandboxCaptureError::from)?;
        let profile = self.capture_profile_and_files(&saved).await?;
        let (pid, dirty) =
            memory::resident_pages(vm, self.memory_size(), self.memory_image.is_some())
                .await
                .map_err(SandboxCaptureError::recoverable)?;
        let config = ConfigManager::global_config();
        let encoding =
            OverlaybdCompactOutput::from(&config.effective_snapshot_publish_compression());
        let mut base_layers = self.memory_layers.clone();
        let (mut image, _) = capture_memory_snapshot(
            pid,
            &dirty,
            memory_source.or(self.memory_image.as_deref()),
            migration.path(),
            &config.memory_snapshot.overlaybd_global_config_path,
            encoding,
            &mut self.memory_upper_needs_sealing,
            mode,
            &[workspace
                .canonicalize()
                .map_err(|e| SandboxCaptureError::recoverable(anyhow::Error::from(e)))?],
            &mut base_layers,
            &workspace,
        )
        .await
        .map_err(SandboxCaptureError::from)?;
        // Keep the parent's full baseline in its own workspace. The exported
        // directory can disappear on disk-capture failure or after a fork.
        image
            .layers
            .finalize_retained_config(
                &image.image_config_path,
                migration.path(),
                attach_local_layer_locations,
            )
            .map_err(SandboxCaptureError::from)?;
        self.reap_migrated_writer().await?;
        self.memory_layers = image.layers.clone();
        self.memory_image = Some(image.image_config_path.clone());
        self.memory_dir = Some(migration);
        self.reconstruct_incoming = Some(temp_files);
        // The engine's finish_snapshot retains the export's own layer chain.
        image.image_config_path = snapshot_dir.join("mem_image.json");
        Ok(MachineSnapshot {
            vm_state_path: saved.state,
            memory: image,
            stratovirt: Some(StratoVirtRuntimeArtifacts {
                profile,
                memory_file: saved.memory,
            }),
            windows: None,
            commit: (),
        })
    }
    async fn precapture_pause(
        &mut self,
        storage_root: &Path,
    ) -> SandboxCaptureResult<Option<Self::Precapture>> {
        if self.windows_config().is_some() {
            return self.precapture_windows_pause(storage_root).await.map(Some);
        }
        fs::create_dir_all(storage_root)
            .map_err(|e| SandboxCaptureError::recoverable(anyhow::Error::from(e)))?;
        let pause_dir = tempfile::Builder::new()
            .prefix("sv-pause-")
            .tempdir_in(storage_root)
            .map_err(|e| SandboxCaptureError::recoverable(anyhow::Error::from(e)))?;
        let pause_path = pause_dir.keep();
        let vm = self
            .vm
            .as_ref()
            .context("StratoVirt VM is not running")
            .map_err(SandboxCaptureError::from)?;
        // Finish migration here, before the engine starts parallel disk
        // capture, so the block layer has drained all in-flight I/O.
        self.save_linux(vm, &pause_path)
            .await
            .map_err(SandboxCaptureError::recoverable)?;
        let saved = BootFiles {
            state: pause_path.join("state"),
            memory: pause_path.join("memory"),
        };
        for path in [&saved.state, &saved.memory] {
            let meta = fs::metadata(path)
                .with_context(|| format!("StratoVirt paused file {}", path.display()))
                .map_err(SandboxCaptureError::from)?;
            if !(meta.is_file() && meta.len() > 0) {
                return Err(SandboxCaptureError::recoverable(anyhow::anyhow!(
                    "StratoVirt paused file {} is empty",
                    path.display()
                )));
            }
        }
        let profile = self.capture_profile_and_files(&saved).await?;
        let (pid, dirty) =
            memory::resident_pages(vm, self.memory_size(), self.memory_image.is_some())
                .await
                .map_err(SandboxCaptureError::recoverable)?;
        Ok(Some(PausePrecapture::Linux {
            pause_path,
            saved,
            profile: Box::new(profile),
            pid,
            dirty,
        }))
    }
    async fn capture_paused_machine(
        &mut self,
        _capture: Self::Capture,
        _storage_root: &Path,
        memory_source: Option<&Path>,
        precapture: Option<Self::Precapture>,
    ) -> SandboxCaptureResult<PausedMachineCapture> {
        let pre = precapture
            .context("missing StratoVirt pause migration")
            .map_err(SandboxCaptureError::from)?;
        if matches!(pre, PausePrecapture::Windows { .. }) {
            return self.capture_windows_paused_machine(pre).await;
        }
        let workspace = self.workspace_path.clone();
        let PausePrecapture::Linux {
            pause_path,
            saved,
            profile,
            pid,
            dirty,
        } = pre
        else {
            return Err(SandboxCaptureError::terminal(anyhow::anyhow!(
                "Windows pause pre-capture reached the Linux capture path"
            )));
        };
        let layer_dir = tempfile::Builder::new()
            .prefix("ram-")
            .tempdir_in(&workspace)
            .map_err(|e| SandboxCaptureError::recoverable(anyhow::Error::from(e)))?;
        let config = ConfigManager::global_config();
        let encoding =
            OverlaybdCompactOutput::from(&config.effective_snapshot_publish_compression());
        let mut base_layers = self.memory_layers.clone();
        let (mut image, _) = capture_memory_snapshot(
            pid,
            &dirty,
            memory_source.or(self.memory_image.as_deref()),
            layer_dir.path(),
            &config.memory_snapshot.overlaybd_global_config_path,
            encoding,
            &mut self.memory_upper_needs_sealing,
            MemoryCaptureMode::Sparse,
            &[workspace
                .canonicalize()
                .map_err(|e| SandboxCaptureError::recoverable(anyhow::Error::from(e)))?],
            &mut base_layers,
            &workspace,
        )
        .await
        .map_err(SandboxCaptureError::from)?;
        let memory_config_path = pause_path.join("mem_image.json");
        image.image_config_path = memory_config_path.clone();
        image
            .layers
            .finalize_retained_config(
                &memory_config_path,
                &pause_path,
                attach_local_layer_locations,
            )
            .map_err(SandboxCaptureError::from)?;
        self.reap_migrated_writer().await?;
        self.memory_layers = image.layers.clone();
        self.memory_image = Some(memory_config_path.clone());
        self.reconstruct_incoming = Some(saved.clone());
        self.paused_profile = Some(*profile);
        self.memory_dir = Some(layer_dir);
        Ok(PausedMachineCapture {
            vm_state_path: saved.state,
            memory: crate::sandbox::OverlaybdConfig {
                image_config_path: memory_config_path,
                read_only: true,
                runtime_upper_mode: overlaybd::config::UpperMode::LogStructured,
                layers: Some(image.layers),
            },
            memory_virtual_size: image.virtual_size.max(self.memory_size()),
        })
    }
    async fn recover_capture(&mut self, error: SandboxCaptureError) -> SandboxCaptureError {
        if error.is_terminal() {
            return error;
        }
        match self.resume_execution().await {
            Ok(()) => error,
            Err(resume_error) => SandboxCaptureError::terminal(anyhow::anyhow!(
                "capture failed: {error}; resume failed: {resume_error:#}"
            )),
        }
    }
    async fn resume_execution(&mut self) -> Result<()> {
        if self.windows_config().is_some() {
            if self.windows_resume_cold {
                return self.resume_windows_process(None).await;
            }
            if let Some(incoming) = self.windows_incoming.clone() {
                return self.resume_windows_process(Some(incoming)).await;
            }
            let vm = self.vm.as_ref().context("Windows VM is not running")?;
            if vm.execute("query-status").await?["running"] == true {
                return Ok(());
            }
            vm.execute("cont").await?;
            ensure!(
                vm.execute("query-status").await?["running"] == true,
                "StratoVirt Windows failed to resume"
            );
            return Ok(());
        }
        if self.reconstruct_incoming.is_some() {
            return self.reconstruct_parent().await;
        }
        let vm = self.vm.as_ref().context("StratoVirt VM is not running")?;
        vm.execute("cont").await?;
        ensure!(
            vm.execute("query-status").await?["running"] == true,
            "StratoVirt Linux failed to resume"
        );
        Ok(())
    }
    fn finish_pause(&mut self) {
        // Only a completed pause transfers the directory to the persisted state.
        if let Some(directory) = self.windows_recovery.take() {
            let _ = directory.keep();
        }
    }

    fn build_paused_state(
        &self,
        machine: PausedMachineCapture,
        disks: PausedDisksCapture,
        policy: Option<SandboxNetworkPolicy>,
        extension: Option<CustomExtensionParams>,
    ) -> Arc<dyn PausedSandboxState> {
        if let Some(artifacts) = self.windows_paused.clone() {
            let config = self
                .windows_config()
                .expect("Windows paused capture requires Windows config")
                .clone();
            let mut rootfs = disks.rootfs;
            rootfs.image_config_path = artifacts.disk_file.clone();
            let rootfs_virtual_size = disks.rootfs_virtual_size;
            let mut common = self.common().clone();
            common.network_policy = policy;
            common.custom_extension_params = None;
            common.envd_access_token = None;
            common.extra_drives = disks.extra_drives;
            common.rootfs_image_config = Some(rootfs);
            common.rootfs_virtual_size = Some(rootfs_virtual_size);
            let paused = StratoVirtWindowsConfig {
                common,
                cpu_count: config.cpu_count,
                memory_mib: config.memory_mib,
                binary: config.binary,
                firmware: artifacts.firmware,
                variables: artifacts.variables,
                disk: artifacts.disk_file,
                disk_format: config.disk_format,
                rootfs_virtual_size,
                envd_version: config.envd_version,
                control_plane_port: config.control_plane_port,
                image_versions: config.image_versions,
                profile: Some(artifacts.profile),
                incoming: Some(artifacts.incoming),
                pause_root: Some(artifacts.root),
            };
            return Arc::new(StratoVirtWindowsPausedState::new(paused));
        }
        let (cpu_count, memory_mib, kernel, binary) = match &self.launch {
            SvLaunchMode::Fresh(c) => (
                c.cpu_count,
                c.memory_mib,
                c.kernel.clone(),
                c.binary.clone(),
            ),
            SvLaunchMode::Snapshot(c) | SvLaunchMode::Paused(c) => (
                c.cpu_count,
                c.memory_mib,
                c.kernel.clone(),
                c.binary.clone(),
            ),
            _ => (0, 0, PathBuf::new(), PathBuf::new()),
        };
        let mut common = self.common().clone();
        common.network_policy = policy;
        common.custom_extension_params = extension;
        common.extra_drives = disks.extra_drives;
        common.rootfs_image_config = Some(disks.rootfs);
        common.rootfs_virtual_size = Some(disks.rootfs_virtual_size);
        let root = machine.vm_state_path.parent().map(Path::to_path_buf);
        let memory_metadata_path = root.as_ref().map(|r| r.join("memory")).unwrap_or_default();
        let config = StratoVirtSnapshotConfig {
            common,
            cpu_count,
            memory_mib,
            kernel,
            binary,
            state_path: machine.vm_state_path,
            memory_metadata_path,
            memory_image: Some(machine.memory.image_config_path),
            memory_layers: machine.memory.layers.unwrap_or_default(),
            memory_virtual_size: machine.memory_virtual_size,
            profile: self
                .paused_profile
                .clone()
                .expect("paused profile captured before building state"),
            memory_startup_pack: None,
            pause_root: root,
            recording: false,
        };
        Arc::new(StratoVirtPausedState::new(config))
    }
    fn prepare_fork_context(
        &self,
        manifest: &SnapshotRuntimeManifest,
        policy: Option<SandboxNetworkPolicy>,
        extension: Option<CustomExtensionParams>,
    ) -> Result<Self::ForkContext> {
        if let Some(windows) = manifest.windows.as_ref() {
            let config = self
                .windows_config()
                .context("missing Windows config for fork")?;
            let profile = windows.profile.clone();
            let disk = windows.disk.path.clone();
            let mut common = self.common().clone();
            common.network_policy = policy;
            common.custom_extension_params = None;
            common.envd_access_token = None;
            common.rootfs_image_config = Some(crate::sandbox::OverlaybdConfig {
                layers: None,
                image_config_path: disk.clone(),
                read_only: false,
                runtime_upper_mode: overlaybd::config::UpperMode::LogStructured,
            });
            common.rootfs_virtual_size = Some(manifest.rootfs.virtual_size);
            common.extra_drives = manifest.extra_drives();
            let incoming = match profile.boot_kind {
                WindowsBootKind::Memory => Some(BootFiles {
                    state: windows
                        .state
                        .clone()
                        .context("Windows memory fork is missing state path")?,
                    memory: windows
                        .memory
                        .clone()
                        .context("Windows memory fork is missing memory path")?,
                }),
                WindowsBootKind::Cold => None,
            };
            return Ok(SvForkContext::Windows(StratoVirtWindowsConfig {
                common,
                cpu_count: config.cpu_count,
                memory_mib: config.memory_mib,
                binary: config.binary.clone(),
                firmware: windows.firmware.clone(),
                variables: windows.variables.clone(),
                disk,
                disk_format: profile.disk.format,
                rootfs_virtual_size: manifest.rootfs.virtual_size,
                envd_version: profile.envd_version.clone(),
                control_plane_port: profile.control_plane_port,
                image_versions: profile.image_versions.clone(),
                profile: Some(profile),
                incoming,
                pause_root: None,
            }));
        }
        let artifacts = manifest
            .stratovirt
            .as_ref()
            .context("missing StratoVirt fork artifacts")?;
        let (cpu_count, memory_mib, kernel, binary) = match &self.launch {
            SvLaunchMode::Fresh(c) => (
                c.cpu_count,
                c.memory_mib,
                c.kernel.clone(),
                c.binary.clone(),
            ),
            SvLaunchMode::Snapshot(c) | SvLaunchMode::Paused(c) => (
                c.cpu_count,
                c.memory_mib,
                c.kernel.clone(),
                c.binary.clone(),
            ),
            _ => (0, 0, PathBuf::new(), PathBuf::new()),
        };
        let mut common = self.common().clone();
        common.network_policy = policy;
        common.custom_extension_params = extension;
        common.rootfs_image_config = Some(crate::sandbox::OverlaybdConfig {
            layers: Some(manifest.rootfs.layers.clone()),
            image_config_path: manifest.rootfs.image_config_path.clone(),
            read_only: false,
            runtime_upper_mode: overlaybd::config::UpperMode::LogStructured,
        });
        common.rootfs_virtual_size = Some(manifest.rootfs.virtual_size);
        common.extra_drives = manifest.extra_drives();
        Ok(SvForkContext::Linux(StratoVirtSnapshotConfig {
            common,
            cpu_count,
            memory_mib,
            kernel,
            binary,
            state_path: manifest.vm_state_path.clone(),
            memory_metadata_path: artifacts.memory_file.clone(),
            memory_image: Some(manifest.memory.image_config_path.clone()),
            memory_layers: manifest.memory.layers.clone(),
            memory_virtual_size: manifest.memory.virtual_size,
            profile: artifacts.profile.clone(),
            memory_startup_pack: manifest.memory_startup_pack.clone(),
            pause_root: None,
            recording: false,
        }))
    }
    fn build_fork_child(
        &self,
        context: &Self::ForkContext,
        spec: &SandboxForkSpec,
        capture: &Arc<crate::snapshot::SnapshotHandle>,
    ) -> Result<Box<dyn SandboxBackend>> {
        let (mut common, launch) = match context {
            SvForkContext::Linux(config) => {
                let mut config = config.clone();
                config
                    .common
                    .set_runtime_identity(spec.sandbox_id, spec.envd_access_token.clone());
                let common = config.common.clone();
                (common, SvLaunchMode::Snapshot(config))
            }
            SvForkContext::Windows(config) => {
                let mut config = config.clone();
                config
                    .common
                    .set_runtime_identity(spec.sandbox_id, spec.envd_access_token.clone());
                let common = config.common.clone();
                (common, SvLaunchMode::SnapshotWindows(config))
            }
        };
        // The manifest omits managed volumes. The orchestrator supplies all
        // child leases in mount order, including the shared read-only ones.
        ensure!(
            spec.extra_drives.iter().all(ExtraDrive::is_volume),
            "cannot append a drive to captured StratoVirt state"
        );
        common.extra_drives.extend_from_slice(&spec.extra_drives);
        let launch = match launch {
            SvLaunchMode::Snapshot(mut config) => {
                config.common = common;
                SvLaunchMode::Snapshot(config)
            }
            SvLaunchMode::SnapshotWindows(mut config) => {
                config.common = common;
                SvLaunchMode::SnapshotWindows(config)
            }
            _ => unreachable!(),
        };
        let driver = StratoVirtDriver::create(spec.sandbox_id, launch)?;
        driver.validate_device_layout()?;
        let mut sandbox = Sandbox::from_driver(spec.sandbox_id, Some(&spec.storage_root), driver)?;
        sandbox.resources.source_snapshot = Some(Arc::clone(capture));
        Ok(Box::new(sandbox))
    }
    fn startup_recording(
        &self,
        manifest: &SnapshotRuntimeManifest,
        snapshot_dir: PathBuf,
        policy: Option<SandboxNetworkPolicy>,
        _extension: Option<CustomExtensionParams>,
    ) -> Option<futures::future::BoxFuture<'static, Option<PathBuf>>> {
        let enabled = ConfigManager::global_config()
            .snapshot
            .memory_startup_pack
            .enabled;
        if !recording_eligible(manifest, enabled)
            || self.common().extra_drives.iter().any(ExtraDrive::is_volume)
        {
            return None;
        }
        let artifacts = manifest.stratovirt.as_ref()?;
        let (cpu_count, memory_mib, kernel, binary) = match &self.launch {
            SvLaunchMode::Fresh(c) => (
                c.cpu_count,
                c.memory_mib,
                c.kernel.clone(),
                c.binary.clone(),
            ),
            SvLaunchMode::Snapshot(c) | SvLaunchMode::Paused(c) => (
                c.cpu_count,
                c.memory_mib,
                c.kernel.clone(),
                c.binary.clone(),
            ),
            _ => (0, 0, PathBuf::new(), PathBuf::new()),
        };
        let global = ConfigManager::global_config();
        let recording_id = SandboxId::new();
        let mut common = self.common().clone();
        common.network_policy = policy;
        common.custom_extension_params = None;
        common.user_metadata = None;
        common.team_id = Default::default();
        common.envd_access_token = None;
        common.env_vars = None;
        common.guest_metadata = Some(crate::sandbox::GuestMetadata::new(
            recording_id,
            "recording",
        ));
        common.rootfs_image_config = Some(crate::sandbox::OverlaybdConfig {
            layers: Some(manifest.rootfs.layers.clone()),
            image_config_path: manifest.rootfs.image_config_path.clone(),
            read_only: false,
            runtime_upper_mode: global.ublk.overlaybd.runtime_upper_mode,
        });
        common.rootfs_virtual_size = Some(manifest.rootfs.virtual_size);
        common.extra_drives = manifest.extra_drives();
        let config = StratoVirtSnapshotConfig {
            common,
            cpu_count,
            memory_mib,
            kernel,
            binary,
            state_path: manifest.vm_state_path.clone(),
            memory_metadata_path: artifacts.memory_file.clone(),
            memory_image: Some(manifest.memory.image_config_path.clone()),
            memory_layers: manifest.memory.layers.clone(),
            memory_virtual_size: manifest.memory.virtual_size,
            profile: artifacts.profile.clone(),
            memory_startup_pack: None,
            pause_root: None,
            recording: true,
        };
        Some(Box::pin(record_startup_pack(
            recording_id,
            config,
            snapshot_dir,
        )))
    }
    async fn stop_machine(&mut self, _timeout: Duration) -> Result<StopOutcome> {
        if let Some(mut vm) = self.vm.take() {
            vm.kill_now().await;
        }
        if let Some(server) = self.page_server.take() {
            let _ = server.finish().await;
        }
        if let Some(metadata) = self.metadata.take() {
            metadata.stop().await?;
        }
        Ok(StopOutcome::Stopped)
    }
    fn kill_for_drop(&mut self) -> Result<()> {
        Ok(())
    }
    fn take_reaper(&mut self) -> Result<Option<futures::future::BoxFuture<'static, Result<()>>>> {
        let metadata = self.metadata.take();
        let mut vm = self.vm.take();
        let server = self.page_server.take();
        if metadata.is_none() && vm.is_none() && server.is_none() {
            return Ok(None);
        }
        Ok(Some(Box::pin(async move {
            if let Some(vm) = vm.as_mut() {
                vm.kill_now().await;
            }
            if let Some(server) = server {
                let _ = server.finish().await;
            }
            if let Some(metadata) = metadata {
                metadata.stop().await?;
            }
            Ok(())
        })))
    }
}

pub(crate) fn recording_eligible(manifest: &SnapshotRuntimeManifest, enabled: bool) -> bool {
    enabled
        && manifest.memory.virtual_size > 0
        && manifest.stratovirt.is_some()
        && manifest.stratovirt.as_ref().is_some_and(|sv| {
            !sv.profile
                .devices
                .iter()
                .any(|device| matches!(device, StratoVirtDevice::Volume { .. }))
        })
}

/// Boot a throwaway restored VM with a dedicated recording memory device and
/// wait for the daemon-side first-touch trace. Any failure returns `None`;
/// cleanup is unconditional.
async fn record_startup_pack(
    id: SandboxId,
    config: StratoVirtSnapshotConfig,
    snapshot_dir: PathBuf,
) -> Option<PathBuf> {
    use uvm_ublk_daemon::protocol::PackRecordingState;
    let global = ConfigManager::global_config();
    let budget_secs = global.snapshot.memory_startup_pack.record_budget_secs;
    let trace_path = snapshot_dir.join(crate::snapshot::MEMORY_STARTUP_TRACE_ARTIFACT);
    let driver = match StratoVirtDriver::create(id, SvLaunchMode::Snapshot(config)) {
        Ok(driver) => driver,
        Err(error) => {
            warn!(%error, "startup pack: build recording StratoVirt driver failed");
            return None;
        }
    };
    if let Err(error) = driver.validate_device_layout() {
        warn!(%error, "startup pack: invalid recording device layout");
        return None;
    }
    let mut sandbox = match Sandbox::from_driver(id, None, driver) {
        Ok(sandbox) => sandbox,
        Err(error) => {
            warn!(%error, "startup pack: build recording sandbox failed");
            return None;
        }
    };
    if let Err(error) = sandbox.start_nowait().await {
        warn!(%error, "startup pack: recording sandbox start failed");
        let _ = sandbox.stop_and_wait().await;
        let _ = tokio::fs::remove_file(&trace_path).await;
        return None;
    }
    let Some(dev_id) = sandbox.dedicated_mem_device_id() else {
        warn!("startup pack: recording sandbox has no dedicated memory device");
        let _ = sandbox.stop_and_wait().await;
        let _ = tokio::fs::remove_file(&trace_path).await;
        return None;
    };
    let wait = async {
        loop {
            match crate::sandbox::ublk::UblkDeviceManager::global()
                .pack_recording_status(dev_id)
                .await
            {
                Ok(PackRecordingState::Done { pages, bytes, .. }) => {
                    debug!(pages, bytes, "startup pack: recording completed");
                    break Some(());
                }
                Ok(PackRecordingState::Failed { reason }) => {
                    warn!(%reason, "startup pack: daemon recording failed");
                    break None;
                }
                Ok(PackRecordingState::Recording) => {}
                Err(error) => {
                    warn!(%error, "startup pack: recording status poll failed");
                    break None;
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    };
    enum Outcome {
        Done(Option<()>),
        Timeout,
        Shutdown,
    }
    let outcome = tokio::select! {
        outcome = tokio::time::timeout(Duration::from_secs(budget_secs), wait) => match outcome {
            Ok(done) => Outcome::Done(done),
            Err(_) => Outcome::Timeout,
        },
        _ = crate::snapshot::startup_pack::startup_manifest_abort_notify() => Outcome::Shutdown,
    };
    let succeeded = matches!(outcome, Outcome::Done(Some(())));
    if !succeeded {
        let abort = async {
            if let Err(error) = crate::sandbox::ublk::UblkDeviceManager::global()
                .abort_pack_recording(dev_id)
                .await
            {
                warn!(%error, "startup pack: abort recording failed");
            }
        };
        let _ = tokio::time::timeout(Duration::from_secs(3), abort).await;
    }
    if let Err(error) = sandbox.stop_and_wait().await {
        warn!(%error, "startup pack: recording sandbox stop failed");
    }
    if succeeded {
        Some(trace_path)
    } else {
        let _ = tokio::fs::remove_file(&trace_path).await;
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot::{
        SnapshotImageArtifacts, StratoVirtBalloon, StratoVirtDevice, StratoVirtFileDigest,
        StratoVirtLinuxSnapshot, StratoVirtMigrationProfile, StratoVirtNetwork,
    };

    fn manifest(devices: Vec<StratoVirtDevice>) -> SnapshotRuntimeManifest {
        let digest = StratoVirtFileDigest {
            size: 1,
            sha256: crate::digest::sha256_digest(b"x"),
        };
        let profile = StratoVirtLinuxSnapshot {
            migration: StratoVirtMigrationProfile {
                format_version: 2,
                vmm_digest: digest.sha256.clone(),
                cpu_profile: digest.sha256.clone(),
                arch: "aarch64".into(),
                machine: "microvm".into(),
                virtualization_mode: "kvm".into(),
            },
            kernel_digest: digest.sha256.clone(),
            control_plane_port: 49983,
            memory_layout: "external".into(),
            external_memory_bytes: 4096,
            state: digest.clone(),
            memory: digest,
            devices,
            network: StratoVirtNetwork {
                id: "eth0".into(),
                mac: "06:00:AC:10:00:02".into(),
            },
            balloon: StratoVirtBalloon {
                free_page_reporting: true,
                deflate_on_oom: true,
            },
        };
        SnapshotRuntimeManifest {
            backend: STRATOVIRT_BACKEND.into(),
            stratovirt: Some(StratoVirtRuntimeArtifacts {
                profile,
                memory_file: PathBuf::from("memory"),
            }),
            windows: None,
            vm_state_path: PathBuf::from("state"),
            memory: SnapshotImageArtifacts {
                image_config_path: PathBuf::from("mem_image.json"),
                layers: LayerChain::default(),
                virtual_size: 4096,
            },
            rootfs: SnapshotImageArtifacts {
                image_config_path: PathBuf::from("rootfs.json"),
                layers: LayerChain::default(),
                virtual_size: 4096,
            },
            attached_drives: Vec::new(),
            volume_drive_slots: 0,
            physical_extra_drive_count: 0,
            memory_startup_pack: None,
        }
    }

    #[test]
    fn vmm_stratovirt_windows_firmware_allowlist() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("firmware.fd");
        fs::write(&path, b"test firmware")?;
        let digest = FileDigest::describe_blocking(&path)?.sha256;
        assert!(accepts_windows_firmware(&[], &digest));
        let allowed = [path];
        assert!(accepts_windows_firmware(&allowed, &digest));
        assert!(!accepts_windows_firmware(&allowed, "different"));
        Ok(())
    }

    #[test]
    fn vmm_stratovirt_recording_eligibility() {
        let base = manifest(vec![
            StratoVirtDevice::Tools { read_only: true },
            StratoVirtDevice::Rootfs { read_only: false },
        ]);
        assert!(!recording_eligible(&base, false));
        assert!(recording_eligible(&base, true));
        let with_volume = manifest(vec![
            StratoVirtDevice::Tools { read_only: true },
            StratoVirtDevice::Rootfs { read_only: false },
            StratoVirtDevice::Volume {
                mount_path: "/mnt/work".into(),
                read_only: false,
            },
        ]);
        assert!(!recording_eligible(&with_volume, true));
    }

    #[test]
    fn vmm_stratovirt_profile_device_layout_rejects_invalid_order() -> Result<()> {
        let mut profile = manifest(vec![
            StratoVirtDevice::Tools { read_only: true },
            StratoVirtDevice::Rootfs { read_only: false },
            StratoVirtDevice::Volume {
                mount_path: "/mnt/data".into(),
                read_only: true,
            },
        ])
        .stratovirt
        .unwrap()
        .profile;
        let drive = ExtraDrive::try_new_overlaybd_with_mount_path(
            "child",
            "/child.json",
            true,
            "/mnt/data",
            None::<PathBuf>,
        )?;
        let volumes = [drive.with_volume_snapshot_output_dir(None)];
        validate_profile_devices(&profile, &volumes)?;
        assert!(validate_profile_devices(&profile, &[]).is_err());
        assert!(validate_profile_devices(&profile, &[drive]).is_err());
        profile.devices.swap(0, 1);
        assert!(validate_profile_devices(&profile, &volumes).is_err());
        profile.devices.swap(0, 1);
        profile.devices[2] = StratoVirtDevice::Volume {
            mount_path: "/mnt/data".into(),
            read_only: false,
        };
        assert!(validate_profile_devices(&profile, &volumes).is_err());
        Ok(())
    }

    #[test]
    fn vmm_stratovirt_memory_plans_open_sealed_layers_without_an_upper() {
        let profile = manifest(vec![
            StratoVirtDevice::Tools { read_only: true },
            StratoVirtDevice::Rootfs { read_only: false },
        ])
        .stratovirt
        .unwrap()
        .profile;
        let snapshot = StratoVirtSnapshotConfig {
            common: SandboxCommonConfig::new("test".into()),
            cpu_count: 1,
            memory_mib: 1,
            kernel: PathBuf::from("kernel"),
            binary: PathBuf::from("stratovirt"),
            state_path: PathBuf::from("state"),
            memory_metadata_path: PathBuf::from("memory"),
            memory_image: Some(PathBuf::from("mem_image.json")),
            memory_layers: LayerChain::default(),
            memory_virtual_size: 4096,
            profile,
            memory_startup_pack: None,
            pause_root: None,
            recording: false,
        };
        let driver = StratoVirtDriver {
            id: SandboxId::new(),
            launch: SvLaunchMode::Snapshot(snapshot),
            workspace: None,
            workspace_path: PathBuf::new(),
            vm: None,
            page_server: None,
            metadata: None,
            network_binding: None,
            rootfs_device_path: None,
            extra_drive_attachments: Vec::new(),
            hook_boot_args: None,
            memory_backing_path: None,
            reconstruct_incoming: Some(BootFiles {
                state: PathBuf::from("state"),
                memory: PathBuf::from("memory"),
            }),
            resumed_reconstruction: false,
            memory_upper_needs_sealing: false,
            memory_layers: LayerChain::default(),
            memory_image: Some(PathBuf::from("mem_image.json")),
            memory_dir: None,
            paused_profile: None,
            windows_runtime: None,
            windows_paused: None,
            windows_incoming: None,
            windows_recovery: None,
            windows_resume_cold: false,
        };
        let Some(MemoryPlan::Shared {
            read_only_upper, ..
        }) = driver.memory_plan()
        else {
            panic!("expected shared memory plan");
        };
        assert!(!read_only_upper);
        let Some(MemoryPlan::Shared {
            read_only_upper, ..
        }) = driver.resume_memory_plan()
        else {
            panic!("expected shared resume memory plan");
        };
        assert!(!read_only_upper);
    }
}

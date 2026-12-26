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
use super::{canonical_file, lock_vm_file, path_arg, wait_for_qmp_status, StratoVirtVm};
use crate::cfg::ConfigManager;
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
    SnapshotRecord, SnapshotRuntimeManifest, StratoVirtBalloon, StratoVirtDevice,
    StratoVirtLinuxSnapshot, StratoVirtRuntimeArtifacts, STRATOVIRT_BACKEND,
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
}

impl SvLaunchMode {
    fn common(&self) -> &SandboxCommonConfig {
        match self {
            Self::Fresh(config) => &config.common,
            Self::Snapshot(config) | Self::Paused(config) => &config.common,
        }
    }

    fn kind(&self) -> LaunchKind {
        match self {
            Self::Fresh(_) => LaunchKind::Fresh,
            Self::Snapshot(_) => LaunchKind::Snapshot,
            Self::Paused(_) => LaunchKind::Paused,
        }
    }

    fn recording(&self) -> bool {
        match self {
            Self::Fresh(config) => config.recording,
            Self::Snapshot(config) | Self::Paused(config) => config.recording,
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
}

pub(crate) struct PausePrecapture {
    pause_path: PathBuf,
    saved: BootFiles,
    profile: StratoVirtLinuxSnapshot,
    pid: nix::unistd::Pid,
    dirty: DirtyMemoryRanges,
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
            SvLaunchMode::Fresh(_) => LayerChain::default(),
        };
        let memory_image = match &launch {
            SvLaunchMode::Snapshot(config) | SvLaunchMode::Paused(config) => {
                config.memory_image.clone()
            }
            SvLaunchMode::Fresh(_) => None,
        };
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
        }
    }

    fn cpu_count(&self) -> u32 {
        match &self.launch {
            SvLaunchMode::Fresh(config) => config.cpu_count,
            SvLaunchMode::Snapshot(config) | SvLaunchMode::Paused(config) => config.cpu_count,
        }
    }

    fn kernel(&self) -> &Path {
        match &self.launch {
            SvLaunchMode::Fresh(config) => &config.kernel,
            SvLaunchMode::Snapshot(config) | SvLaunchMode::Paused(config) => &config.kernel,
        }
    }

    fn binary(&self) -> &Path {
        match &self.launch {
            SvLaunchMode::Fresh(config) => &config.binary,
            SvLaunchMode::Snapshot(config) | SvLaunchMode::Paused(config) => &config.binary,
        }
    }

    fn balloon(&self) -> StratoVirtBalloon {
        match &self.launch {
            SvLaunchMode::Fresh(_) => default_balloon(),
            SvLaunchMode::Snapshot(config) | SvLaunchMode::Paused(config) => {
                config.profile.balloon.clone()
            }
        }
    }

    fn validate_device_layout(&self) -> Result<()> {
        let common = self.common();
        ensure!(
            !ConfigManager::global_config().machine.disk_rate_limit.enabled,
            "StratoVirt cannot enforce Firecracker disk rate limiting; disable machine.disk_rate_limit"
        );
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
    type ForkContext = StratoVirtSnapshotConfig;

    fn launch_kind(&self) -> LaunchKind {
        self.launch.kind()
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
        ensure!(
            self.kernel().is_file(),
            "kernel image not found at {}",
            self.kernel().display()
        );
        self.common().validate_persisted_artifacts()?;
        self.validate_device_layout()?;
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
        match &self.launch {
            SvLaunchMode::Fresh(_) => None,
            SvLaunchMode::Snapshot(config) | SvLaunchMode::Paused(config) => {
                config.common.rootfs_virtual_size
            }
        }
    }
    fn allocate_workspace(&mut self) -> Result<Arc<TempDir>> {
        self.workspace
            .take()
            .context("StratoVirt workspace already allocated")
    }
    fn rootfs_plan(&self) -> Result<RootfsPlan> {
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
        }
    }
    fn extra_drive_prepare_mode(
        &self,
        _index: usize,
        _drive: &ExtraDrive,
        is_new: bool,
    ) -> Result<ExtraDrivePrepareMode> {
        let allow_shrink = ConfigManager::global_config().ublk.overlaybd.allow_shrink;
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
        self.launch.recording()
    }
    async fn prepare_start(&mut self) -> Result<()> {
        uffd::check_support()?;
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
    async fn capture_snapshot_machine(
        &mut self,
        _capture: &mut Self::Capture,
        snapshot_dir: &Path,
        memory_source: Option<&Path>,
        _storage_root: &Path,
        mode: MemoryCaptureMode,
    ) -> SandboxCaptureResult<MachineSnapshot<Self::SnapshotCommit>> {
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
            commit: (),
        })
    }
    async fn precapture_pause(
        &mut self,
        storage_root: &Path,
    ) -> SandboxCaptureResult<Option<Self::Precapture>> {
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
        Ok(Some(PausePrecapture {
            pause_path,
            saved,
            profile,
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
        let workspace = self.workspace_path.clone();
        let PausePrecapture {
            pause_path,
            saved,
            profile,
            pid,
            dirty,
        } = pre;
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
        self.paused_profile = Some(profile);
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
    fn build_paused_state(
        &self,
        machine: PausedMachineCapture,
        disks: PausedDisksCapture,
        policy: Option<SandboxNetworkPolicy>,
        extension: Option<CustomExtensionParams>,
    ) -> Arc<dyn PausedSandboxState> {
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
        Ok(StratoVirtSnapshotConfig {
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
        })
    }
    fn build_fork_child(
        &self,
        context: &Self::ForkContext,
        spec: &SandboxForkSpec,
        capture: &Arc<crate::snapshot::SnapshotHandle>,
    ) -> Result<Box<dyn SandboxBackend>> {
        let mut config = context.clone();
        config
            .common
            .set_runtime_identity(spec.sandbox_id, spec.envd_access_token.clone());
        // The manifest omits managed volumes. The orchestrator supplies all
        // child leases in mount order, including the shared read-only ones.
        ensure!(
            spec.extra_drives.iter().all(ExtraDrive::is_volume),
            "cannot append a drive to captured StratoVirt state"
        );
        config
            .common
            .extra_drives
            .extend_from_slice(&spec.extra_drives);
        let driver = StratoVirtDriver::create(spec.sandbox_id, SvLaunchMode::Snapshot(config))?;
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

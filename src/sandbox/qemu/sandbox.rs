//! A QEMU (q35 + KVM) sandbox: cold boots of Linux and Windows guests, and
//! pause/resume.
//!
//! The lifecycle mirrors [`FirecrackerSandbox`](crate::sandbox::FirecrackerSandbox):
//! [`start_nowait`](QemuSandbox::start_nowait) acquires storage and network
//! and spawns the VMM, [`wait_for_ready`](QemuSandbox::wait_for_ready) waits
//! for envd, and every acquired host resource lives in [`SandboxResources`]
//! so `stop` or `Drop` releases it.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use nix::unistd::Pid;
use overlaybd::config::OverlaybdCompactOutput;
use serde_json::Value;
use tempfile::TempDir;
use tracing::{debug, info, warn};
use uvm_ublk_daemon::CreateOverlaybdRuntimeDeviceRequest;

use super::args::{self, Disk};
use super::config::{QemuRuntimePolicy, QemuSandboxConfig, QemuSnapshotConfig};
use super::dhcp::DhcpServer;
use super::instance::{QemuInstance, MIGRATION_TIMEOUT};
use super::metadata::{self, MetadataServer};
use crate::cfg::ConfigManager;
use crate::layer::LayerChain;
use crate::sandbox::backend::{
    PausedSandboxState, SandboxBackend, SandboxCaptureError, SandboxCaptureResult,
    SandboxForkResult, SandboxForkSpecs, SandboxRuntimeInfo,
};
use crate::sandbox::config::{create_sandbox_work_dir, SandboxCommonConfig};
use crate::sandbox::custom_extension::{
    CustomExtensionClient, CustomExtensionHookGuard, CustomExtensionParams,
};
use crate::sandbox::envd::EnvdInstance;
use crate::sandbox::extra_drive::{
    build_drives_boot_arg, prepare_extra_drives, ExtraDrivePrepareMode,
};
use crate::sandbox::factory::PAUSED_STATE_BACKEND_KEY;
use crate::sandbox::memory_snapshot::{
    capture_memory_snapshot, save_paused_memory, DirtyMemoryRanges, MemoryCaptureMode,
};
use crate::sandbox::network::{NetworkManager, SandboxNetworkPolicy, SlotLease};
use crate::sandbox::overlaybd_snapshot::{
    canonicalized_runtime_owned_roots, capture_disk_snapshot,
};
use crate::sandbox::process::Executor;
use crate::sandbox::resources::SandboxResources;
use crate::sandbox::startup_pack::{finish_recording, prepare_recording, wait_for_recording};
use crate::sandbox::ublk::{
    PackRecordingWindow, SharedReadOnlyDevice, UblkCreateSpec, UblkDeviceManager,
};
use crate::sandbox::{
    EnvdAccessToken, EnvdApi, GuestMetadata, OverlaybdConfig, SandboxBackendKind,
    SandboxLaunchConfig,
};
use crate::snapshot::{
    create_snapshot_dir, finish_snapshot, SnapshotAttachedDriveArtifacts, SnapshotHandle,
    SnapshotId, SnapshotPlacement, SnapshotRecord, SnapshotRuntimeManifest, StartupRecording,
    MEMORY_STARTUP_TRACE_ARTIFACT, QEMU_BACKEND,
};
use crate::types::{GuestOs, RuntimeArtifactSet, SandboxId};
use storage_util::{abort_on_drop, fatal_exit};

const WORK_DIR_PREFIX: &str = "agentenv-qemu-";
/// The state-only QEMU migration stream of a paused guest.
const VM_STATE_FILE_NAME: &str = "vm_state.mig";
const ROOTFS_DRIVE_PATH: &str = "rootfs.ext4";
const USER_ROOTFS_DRIVE_PATH: &str = "user-rootfs";
/// Guest userspace may change eth0's MAC after boot; without a gratuitous
/// ARP the tap0 neighbour entry goes stale. Same as Firecracker's.
const GUEST_ARP_NOTIFY_BOOT_ARG: &str = "sysctl.net.ipv4.conf.all.arp_notify=1";
/// How long QEMU may take to quit before it is killed.
const STOP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);
/// UEFI firmware and its variable-store template in the QEMU runtime.
const UEFI_CODE_FIRMWARE: &str = "edk2-x86_64-code.fd";
const UEFI_VARS_FIRMWARE: &str = "edk2-i386-vars.fd";
const WINDOWS_POWERSHELL: &str = r"C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe";
/// Grow C: into space added at the end of the disk. A partition after C:
/// (e.g. a recovery partition) leaves C: as is.
const WINDOWS_EXTEND_SYSTEM_VOLUME: &str = "$ErrorActionPreference = 'Stop'; \
    Update-HostStorageCache; \
    $max = (Get-PartitionSupportedSize -DriveLetter C).SizeMax; \
    if ($max -gt (Get-Partition -DriveLetter C).Size + 1MB) { Resize-Partition -DriveLetter C -Size $max }";

pub struct QemuSandbox {
    id: SandboxId,
    launch: LaunchMode,
    storage_root: PathBuf,
    work_dir: Arc<TempDir>,
    instance: QemuInstance,
    runtime_policy: QemuRuntimePolicy,
    resources: SandboxResources,
    /// Serves the guest's startup metadata in place of Firecracker's MMDS.
    metadata_server: Option<MetadataServer>,
    /// Hands a Windows guest its address, which Linux takes from `ip=`.
    dhcp_server: Option<DhcpServer>,
    current_network_policy: Option<SandboxNetworkPolicy>,
    current_custom_extension_params: Option<CustomExtensionParams>,
    envd_instance: Option<EnvdInstance>,
    paused_state_consumed: bool,
    /// The paused upper must be sealed once before this runtime exports a snapshot.
    memory_upper_needs_sealing: bool,
    memory_layers: LayerChain,
    current_rootfs_virtual_size: Option<u64>,
}

/// A paused QEMU sandbox. Its encoded form is tagged with the QEMU backend,
/// so the sandbox factory routes it back here.
#[derive(Clone, Debug)]
pub struct QemuPausedState {
    snapshot_config: QemuSnapshotConfig,
}

impl QemuPausedState {
    pub fn new(snapshot_config: QemuSnapshotConfig) -> Self {
        Self { snapshot_config }
    }

    pub fn decode(state: Value) -> Result<Self> {
        let snapshot_config: QemuSnapshotConfig =
            serde_json::from_value(state).context("deserialize QEMU paused state")?;
        snapshot_config
            .validate_persisted()
            .context("validate QEMU paused state artifacts")?;
        Ok(Self::new(snapshot_config))
    }

    pub fn snapshot_config(&self) -> &QemuSnapshotConfig {
        &self.snapshot_config
    }
}

impl PausedSandboxState for QemuPausedState {
    fn control_plane_port(&self) -> Option<u16> {
        let port = self.snapshot_config.common.control_plane_port;
        (port != 0).then_some(port)
    }

    fn encode(&self) -> Result<Value> {
        let mut state =
            serde_json::to_value(&self.snapshot_config).context("serialize QEMU paused state")?;
        state
            .as_object_mut()
            .context("QEMU paused state is not an object")?
            .insert(
                PAUSED_STATE_BACKEND_KEY.to_owned(),
                serde_json::to_value(SandboxBackendKind::Qemu)?,
            );
        Ok(state)
    }

    fn runtime_artifacts(&self) -> RuntimeArtifactSet {
        RuntimeArtifactSet::from_overlaybd_image_configs(rootfs_and_extra_drive_image_config_paths(
            &self.snapshot_config.common,
        ))
    }
}

impl QemuSandbox {
    /// Create a sandbox handle for a fresh boot. This does not start QEMU;
    /// it only prepares the object and its per-instance work directory.
    pub fn new(config: QemuSandboxConfig, id: SandboxId, storage_root: &Path) -> Result<Self> {
        debug!(
            qemu_binary = %config.qemu_binary.display(),
            kernel_image = %config.kernel_image.display(),
            "creating fresh QEMU sandbox"
        );
        Self::build(id, LaunchMode::Fresh(config), Some(storage_root))
    }

    /// Create a sandbox handle that resumes `state` in place. Like `new`,
    /// this does not start QEMU.
    pub fn from_paused_state(
        state: &QemuPausedState,
        id: SandboxId,
        envd_access_token: Option<EnvdAccessToken>,
        storage_root: &Path,
    ) -> Result<Self> {
        let mut snapshot = state.snapshot_config().clone();
        snapshot.common.set_runtime_identity(id, envd_access_token);
        debug!(
            vm_state_path = %snapshot.vm_state_path.display(),
            mem_image_config_path = %snapshot.mem_overlaybd_config.image_config_path.display(),
            "creating QEMU sandbox from paused state"
        );
        Self::build(id, LaunchMode::Paused(snapshot), Some(storage_root))
    }

    /// Create a sandbox handle that boots from a resolved runnable committed
    /// snapshot. Call `start` to boot it.
    pub(super) fn from_snapshot(
        snapshot: &SnapshotRecord<Arc<SnapshotHandle>>,
        launch_config: &SandboxLaunchConfig,
        storage_root: &Path,
    ) -> Result<Self> {
        let config = QemuSnapshotConfig::for_launch(snapshot, launch_config)?;
        config.validate_persisted()?;
        let mut sandbox = Self::build(
            launch_config.sandbox_id,
            LaunchMode::Snapshot(config),
            Some(storage_root),
        )?;
        sandbox.resources.source_snapshot = Some(snapshot.manifest.clone());
        Ok(sandbox)
    }

    /// Create a sandbox handle from a snapshot config, such as a fork child
    /// or a startup-pack recording VM.
    fn from_snapshot_config(
        mut snapshot: QemuSnapshotConfig,
        id: SandboxId,
        envd_access_token: Option<EnvdAccessToken>,
        storage_root: Option<&Path>,
    ) -> Result<Self> {
        snapshot.common.set_runtime_identity(id, envd_access_token);
        snapshot
            .validate_persisted()
            .context("validate QEMU snapshot artifacts")?;
        debug!(
            vm_state_path = %snapshot.vm_state_path.display(),
            mem_image_config_path = %snapshot.mem_overlaybd_config.image_config_path.display(),
            "creating QEMU sandbox from snapshot config"
        );
        Self::build(id, LaunchMode::Snapshot(snapshot), storage_root)
    }

    fn build(id: SandboxId, launch: LaunchMode, storage_root: Option<&Path>) -> Result<Self> {
        let config = launch.runtime_config()?;
        let work_dir = Arc::new(create_sandbox_work_dir(
            config.common.work_base_dir.as_deref(),
            WORK_DIR_PREFIX,
        )?);
        let log_dir = match &config.common.serial_output_base_dir {
            Some(base) if config.persist_logs => base.join(id.to_string()),
            _ => work_dir.path().join("logs"),
        };
        debug!(work_dir = %work_dir.path().display(), "sandbox work directory prepared");
        let storage_root = storage_root
            .map(Path::to_path_buf)
            .unwrap_or_else(|| work_dir.path().to_path_buf());
        Ok(Self {
            id,
            instance: QemuInstance::new(work_dir.path(), &log_dir, config.persist_logs),
            runtime_policy: config.runtime_policy,
            current_network_policy: config.common.network_policy.clone(),
            current_custom_extension_params: config.common.custom_extension_params.clone(),
            current_rootfs_virtual_size: match launch {
                LaunchMode::Fresh(_) => None,
                LaunchMode::Snapshot(_) | LaunchMode::Paused(_) => {
                    config.common.rootfs_virtual_size
                }
            },
            launch,
            storage_root,
            work_dir,
            resources: SandboxResources::default(),
            metadata_server: None,
            dhcp_server: None,
            envd_instance: None,
            paused_state_consumed: false,
            memory_upper_needs_sealing: false,
            memory_layers: LayerChain::default(),
        })
    }

    /// Start the sandbox WITHOUT waiting for envd's readiness.
    pub(crate) async fn start_nowait(&mut self) -> Result<()> {
        let config = self.launch.runtime_config()?;
        // Windows guests run their own disk without the tools drive.
        if config.guest_os == GuestOs::Linux {
            self.resources
                .prepare_tools_drive(&config.common.tools_drive_version)
                .await?;
        }
        config.validate(ConfigManager::global_config())?;
        let global_config = ConfigManager::global_config();
        crate::deps::ensure_qemu(global_config).await?;
        match config.guest_os {
            GuestOs::Linux => {
                crate::deps::ensure_qemu_kernel(global_config).await?;
                self.boot_linux(config).await
            }
            GuestOs::Windows => self.boot_windows(config).await,
        }
    }

    async fn boot_linux(&mut self, config: QemuSandboxConfig) -> Result<()> {
        let common = &config.common;
        let work_dir = self.work_dir.path().to_owned();
        let global_config = ConfigManager::global_config();

        // ── Tools drive (/dev/vda) and user image (/dev/vdb) ──
        self.resources
            .link_tools_drive(common, &work_dir.join(ROOTFS_DRIVE_PATH), self.id)?;
        self.attach_user_rootfs().await?;

        // ── Extra drives (/dev/vdc...) ──
        let mode = match self.launch {
            LaunchMode::Fresh(_) => ExtraDrivePrepareMode::Fresh {
                allow_shrink: common.rootfs_allow_shrink,
            },
            LaunchMode::Snapshot(_) => ExtraDrivePrepareMode::Snapshot,
            LaunchMode::Paused(_) => ExtraDrivePrepareMode::Paused,
        };
        let extra_drives = prepare_extra_drives(
            &common.extra_drives,
            &global_config.ublk.overlaybd.global_config_path,
            &work_dir,
            &self.storage_root,
            global_config.ublk.overlaybd.runtime_upper_mode,
            |_| mode,
            &mut self.resources.extra_drive_runtimes,
        )
        .await
        .context("prepare extra drives")?;
        let mut boot_args: Vec<String> = build_drives_boot_arg(&common.extra_drives)
            .into_iter()
            .collect();

        // ── Network slot and the services the guest reaches through it ──
        let slot = self
            .allocate_network_slot(common.network_policy.clone())
            .await?;
        let interaction_ip = slot.host_interaction_ip;
        let netns = slot.namespace_path();
        boot_args.push(slot.build_ip_boot_arg());
        boot_args.push(GUEST_ARP_NOTIFY_BOOT_ARG.to_owned());
        self.start_metadata_server(&netns).await?;

        // ── Custom extension hook: start-fresh may contribute boot args ──
        boot_args.extend(self.start_custom_extension(&netns, interaction_ip).await?);

        // ── Memory image of a restored guest ──
        let memory = self.prepare_memory_device().await?;

        let mut disks = vec![
            Disk {
                path: ROOTFS_DRIVE_PATH.into(),
                read_only: true,
                block_device: self.resources.tools_ublk_device.is_some(),
            },
            Disk {
                path: USER_ROOTFS_DRIVE_PATH.into(),
                read_only: false,
                block_device: true,
            },
        ];
        disks.extend(extra_drives.into_iter().map(|drive| Disk {
            path: drive.attachment_path,
            read_only: drive.read_only,
            block_device: true,
        }));
        let mut args = args::linux_args(
            config.vcpu_count,
            config.mem_size_mib,
            &config.kernel_image,
            &args::linux_boot_args(config.boot_args.as_deref(), &boot_args),
            &disks,
            &config.common.disk_rate_limit,
        );
        if let Some((device, size)) = &memory {
            args::add_memory_image(&mut args, device, *size);
        }
        self.spawn_qemu(&config.qemu_binary, &args, &netns).await?;
        self.restore_vm_state().await?;
        self.init_envd_instance(interaction_ip);
        debug!("QEMU sandbox started");
        Ok(())
    }

    async fn boot_windows(&mut self, config: QemuSandboxConfig) -> Result<()> {
        // ── UEFI firmware, then the system disk (enlarged to the requested
        // size). Prepare firmware while the paused disk is still unopened, so
        // a setup failure leaves the paused sandbox retryable. ──
        let binary = config.qemu_binary.clone();
        let workspace = Arc::clone(&self.work_dir);
        tokio::task::spawn_blocking(move || prepare_uefi(&binary, workspace.path()))
            .await
            .context("join UEFI preparation task")??;
        self.attach_user_rootfs().await?;

        // ── Network slot and the services the guest reaches through it ──
        let slot = self
            .allocate_network_slot(config.common.network_policy.clone())
            .await?;
        let interaction_ip = slot.host_interaction_ip;
        let guest = slot.guest_ipv4();
        let netns = slot.namespace_path();
        self.start_metadata_server(&netns).await?;
        self.dhcp_server =
            Some(DhcpServer::start(&netns, guest).context("start QEMU guest DHCP responder")?);

        // ── Custom extension hook ──
        if let Some(boot_args) = self.start_custom_extension(&netns, interaction_ip).await? {
            bail!(
                "the custom extension returned boot arguments ({boot_args}), \
                 but Windows guests have no kernel command line"
            );
        }

        // ── Memory image of a restored guest ──
        let memory = self.prepare_memory_device().await?;

        let mut args = args::windows_args(
            config.vcpu_count,
            config.mem_size_mib,
            &Disk {
                path: USER_ROOTFS_DRIVE_PATH.into(),
                read_only: false,
                block_device: true,
            },
            &config.common.disk_rate_limit,
        );
        if let Some((device, size)) = &memory {
            args::add_memory_image(&mut args, device, *size);
        }
        self.spawn_qemu(&config.qemu_binary, &args, &netns).await?;
        self.restore_vm_state().await?;
        self.init_envd_instance(interaction_ip);
        debug!("QEMU Windows sandbox started");
        Ok(())
    }

    /// Deliver the custom extension's start-fresh or start-resume hook;
    /// returns the boot arguments start-fresh contributes, if any.
    async fn start_custom_extension(
        &mut self,
        netns: &Path,
        interaction_ip: std::net::Ipv4Addr,
    ) -> Result<Option<String>> {
        if self.launch.pack_recording() {
            return Ok(None);
        }
        let Some(client) = CustomExtensionClient::global() else {
            return Ok(None);
        };
        let common = self.launch.common();
        let netns = netns.to_string_lossy();
        let params = common.custom_extension_params.as_ref();
        let user_metadata = common.user_metadata.as_ref();
        let mut guard = CustomExtensionHookGuard::new(client, self.id, common.team_id);
        let extra_boot_args = match self.launch {
            LaunchMode::Fresh(_) => {
                guard
                    .start_fresh(&netns, interaction_ip, params, user_metadata)
                    .await?
            }
            LaunchMode::Snapshot(_) | LaunchMode::Paused(_) => {
                guard
                    .start_resume(&netns, interaction_ip, params, user_metadata)
                    .await?;
                None
            }
        };
        self.resources.custom_extension_hook_guard = Some(guard);
        Ok(extra_boot_args.filter(|args| !args.trim().is_empty()))
    }

    /// Wait for the guest's envd, then initialize it.
    pub(crate) async fn wait_for_ready(&self) -> Result<()> {
        let envd = self
            .envd_instance
            .as_ref()
            .context("envd instance not initialized")?;
        envd.wait_for_ready(
            self.runtime_policy.envd_timeout,
            self.runtime_policy.envd_poll_interval,
        )
        .await
        .with_context(|| match self.instance.console_path() {
            Some(path) => format!(
                "QEMU guest envd not ready; see the guest console in {}",
                path.display()
            ),
            None => {
                "QEMU guest envd not ready; set qemu.log_level to keep the guest console".to_owned()
            }
        })?;
        if let Some(tools) = &self.resources.tools_ublk_device {
            UblkDeviceManager::global()
                .notify_sandbox_ready(&[tools.canonical_image_config_path()])
                .await;
        }
        if let Some(device) = &self.resources.mem_ublk_device {
            UblkDeviceManager::global()
                .notify_sandbox_ready(&[device.canonical_image_config_path()])
                .await;
        }
        if let (Some(runtime), Some(source)) = (
            &self.resources.rootfs_runtime,
            &self.launch.common().rootfs_image_config,
        ) {
            UblkDeviceManager::global()
                .notify_sandbox_ready(&[&source.image_config_path, &runtime.image_config_path])
                .await;
        }
        let common = self.launch.common();
        if !matches!(self.launch, LaunchMode::Fresh(_))
            && (self.launch.guest_os() == GuestOs::Windows || common.envd_access_token.is_some())
        {
            let slot = self
                .resources
                .network_slot
                .as_ref()
                .context("sandbox has no active network slot")?;
            metadata::refresh_guest_neighbor(
                &slot.namespace_path(),
                slot.guest_ipv4().address,
                common.control_plane_port,
            )
            .await?;
        }
        envd.init(
            common.env_vars.clone(),
            common.default_workdir.clone(),
            common.default_user.clone(),
        )
        .await?;
        if matches!(self.launch, LaunchMode::Fresh(_))
            && extends_windows_system_volume(self.launch.guest_os(), common.rootfs_virtual_size)
        {
            let output = Executor::new(envd.clone())
                .run_command(
                    WINDOWS_POWERSHELL,
                    &[
                        "-NoProfile",
                        "-NonInteractive",
                        "-Command",
                        WINDOWS_EXTEND_SYSTEM_VOLUME,
                    ],
                )
                .await
                .context("extend the Windows system volume")?;
            anyhow::ensure!(
                output.exit_code == 0,
                "extend the Windows system volume (exit code {}): {}",
                output.exit_code,
                output.stderr.trim()
            );
        }
        Ok(())
    }

    /// Stop QEMU and release every host resource. Idempotent.
    pub(crate) async fn stop(&mut self) -> Result<()> {
        debug!("stopping QEMU sandbox");
        self.resources.cancel_startup_prefetch();
        self.instance.stop(STOP_TIMEOUT).await?;
        if let Some(envd) = self.envd_instance.take() {
            envd.invalidate();
        }
        if let Some(mut server) = self.metadata_server.take() {
            server.shutdown().await;
        }
        if let Some(server) = self.dhcp_server.take() {
            server.shutdown().await;
        }
        self.resources.release(STOP_TIMEOUT).await?;
        debug!("QEMU sandbox stopped");
        Ok(())
    }

    /// Build a QEMU snapshot config from a captured runtime manifest.
    fn snapshot_config_from_manifest(
        manifest: &SnapshotRuntimeManifest,
        mut common: SandboxCommonConfig,
        vcpu_count: u32,
    ) -> Result<QemuSnapshotConfig> {
        common.apply_snapshot_manifest(manifest);
        Ok(QemuSnapshotConfig::from_manifest(
            manifest, common, vcpu_count,
        ))
    }

    /// Capture a reusable snapshot and leave the VM paused. Recoverable
    /// failures resume the source VM.
    async fn capture_snapshot_with_mode(
        &mut self,
        snapshot_id: SnapshotId,
        mode: MemoryCaptureMode,
    ) -> SandboxCaptureResult<Arc<SnapshotHandle>> {
        let extra_drives = &self.launch.common().extra_drives;
        if extra_drives.iter().any(|drive| drive.is_volume()) {
            return Err(SandboxCaptureError::recoverable(anyhow::anyhow!(
                "QEMU snapshots do not support persistent volumes yet"
            )));
        }
        if self.launch.guest_os() != GuestOs::Linux && !extra_drives.is_empty() {
            return Err(SandboxCaptureError::recoverable(anyhow::anyhow!(
                "QEMU snapshots support attached drives only for Linux guests"
            )));
        }
        let directory = Arc::new(create_snapshot_dir(&snapshot_id).await?);
        // QEMU may have stopped the guest even if the QMP reply was lost.
        if let Err(error) = self.instance.pause().await {
            return Err(self.recover_capture_error(error).await);
        }
        self.resources.cancel_startup_prefetch();
        let capture = async {
            let mut manifest = self.write_snapshot(directory.path(), mode).await?;
            let source = self.resources.source_snapshot.clone();
            let work_dir = Arc::clone(&self.work_dir);
            let capture_directory = Arc::clone(&directory);
            let snapshot = tokio::task::spawn_blocking(move || {
                let _source = (source, work_dir);
                finish_snapshot(&mut manifest, capture_directory.path())?;
                Ok::<_, anyhow::Error>(Arc::new(SnapshotHandle::new(
                    snapshot_id,
                    manifest,
                    capture_directory,
                )))
            })
            .await
            .context("finish snapshot task failed")??;
            if mode == MemoryCaptureMode::Distributed {
                let mut common = self.launch.common().clone();
                common.network_policy = self.current_network_policy.clone();
                common.custom_extension_params = self.current_custom_extension_params.clone();
                let config = Self::snapshot_config_from_manifest(
                    snapshot.runtime_manifest(),
                    common,
                    self.launch.vcpu_count(),
                )?;
                snapshot.set_startup_recording(StartupRecording::spawn_with_capture_lease(
                    Self::record_startup_pack(config, directory.path().to_path_buf()),
                    directory,
                ));
            }
            Ok::<_, anyhow::Error>(snapshot)
        }
        .await;
        match capture {
            Ok(snapshot) => Ok(snapshot),
            Err(error) => Err(self.recover_capture_error(error).await),
        }
    }

    async fn record_startup_pack(
        mut config: QemuSnapshotConfig,
        snapshot_dir: PathBuf,
    ) -> Option<PathBuf> {
        let recording_config = prepare_recording(
            &config.mem_overlaybd_config.image_config_path,
            &snapshot_dir,
        )
        .await?;
        config.mem_overlaybd_config.image_config_path = recording_config.clone();
        config.pack_recording = true;

        let succeeded = Self::run_recording_vm(config).await;
        finish_recording(&snapshot_dir, &recording_config, succeeded).await
    }

    async fn run_recording_vm(mut config: QemuSnapshotConfig) -> bool {
        let envd_access_token = config.common.envd_access_token.take();
        let mut vm =
            match Self::from_snapshot_config(config, SandboxId::new(), envd_access_token, None) {
                Ok(vm) => vm,
                Err(error) => {
                    warn!(%error, "startup pack: build recording VM failed");
                    return false;
                }
            };
        let succeeded = if let Err(error) = vm.start_nowait().await {
            warn!(%error, "startup pack: recording VM start failed");
            false
        } else if let Some(device) = &vm.resources.mem_dedicated_device {
            wait_for_recording(device.dev_id()).await
        } else {
            warn!("startup pack: recording VM has no dedicated memory device");
            false
        };
        // Even a failed start can leave a process or dedicated device to reclaim.
        match vm.stop().await {
            Ok(()) => info!("startup pack: recording VM stopped"),
            Err(error) => {
                warn!(%error, "startup pack: recording VM stop failed");
                // Wait for remaining devices before finish_recording removes their config.
                if let Some(cleanup) = vm.spawn_teardown() {
                    if let Err(error) = cleanup.await {
                        warn!(%error, "startup pack: recording VM teardown failed");
                    }
                }
            }
        }
        succeeded
    }

    async fn write_snapshot(
        &mut self,
        snapshot_dir: &Path,
        mode: MemoryCaptureMode,
    ) -> Result<SnapshotRuntimeManifest> {
        let vm_state_path = snapshot_dir.join(VM_STATE_FILE_NAME);
        let (pid, dirty) =
            Self::capture_state_and_dirty_memory(&self.instance, &vm_state_path).await?;
        let source = self
            .resources
            .mem_ublk_device
            .as_ref()
            .map(SharedReadOnlyDevice::opened_image_config_path);
        let config = ConfigManager::global_config();
        let publish_compression = config.effective_snapshot_publish_compression();
        let memory_encoding = OverlaybdCompactOutput::from(&publish_compression);
        let compute_disk_digest = mode == MemoryCaptureMode::Distributed
            && matches!(memory_encoding, OverlaybdCompactOutput::Raw);
        // QEMU has no incremental dirty-clear policy, so the kept-prefix
        // length reported by the memory capture is unused.
        let (memory, _) = capture_memory_snapshot(
            pid,
            &dirty,
            source,
            snapshot_dir,
            &config.memory_snapshot.overlaybd_global_config_path,
            memory_encoding,
            &mut self.memory_upper_needs_sealing,
            mode,
            canonicalized_runtime_owned_roots(),
            &mut self.memory_layers,
            &self.storage_root,
        )
        .await?;
        // Sealing the rootfs upper is the step a pause skips.
        let rootfs = capture_disk_snapshot(
            self.resources
                .rootfs_runtime
                .as_mut()
                .context("snapshot rootfs device")?,
            &snapshot_dir.join("rootfs"),
            "rootfs",
            canonicalized_runtime_owned_roots(),
            compute_disk_digest,
        )
        .await
        .context("snapshot overlaybd runtime state to persistent dir")?;
        let attached_drives = self
            .snapshot_extra_drives(snapshot_dir, compute_disk_digest)
            .await?;
        let physical_extra_drive_count = self
            .launch
            .common()
            .extra_drives
            .iter()
            .filter(|drive| !drive.is_volume() && !drive.uses_reserved_slot())
            .count();
        Ok(SnapshotRuntimeManifest {
            backend: QEMU_BACKEND.to_string(),
            vm_state_path,
            memory,
            rootfs,
            attached_drives,
            volume_drive_slots: 0,
            physical_extra_drive_count,
            memory_startup_pack: None,
            guest_os: self.launch.guest_os(),
            boot_args: self.launch.boot_args().map(str::to_owned),
        })
    }

    async fn snapshot_extra_drives(
        &mut self,
        snapshot_dir: &Path,
        compute_digest: bool,
    ) -> Result<Vec<SnapshotAttachedDriveArtifacts>> {
        let extra_drives = self.launch.common().extra_drives.clone();
        anyhow::ensure!(
            extra_drives.len() == self.resources.extra_drive_runtimes.len(),
            "extra drive bookkeeping mismatch: {} configured drives but {} prepared devices",
            extra_drives.len(),
            self.resources.extra_drive_runtimes.len()
        );
        let mut attached_drives = Vec::with_capacity(extra_drives.len());
        for (drive, runtime) in extra_drives
            .iter()
            .zip(self.resources.extra_drive_runtimes.iter_mut())
        {
            let output_dir = snapshot_dir.join("drives").join(drive.drive_id());
            let image = capture_disk_snapshot(
                runtime,
                &output_dir,
                "drive",
                canonicalized_runtime_owned_roots(),
                compute_digest,
            )
            .await
            .with_context(|| format!("snapshot extra drive '{}'", drive.drive_id()))?;
            attached_drives.push(SnapshotAttachedDriveArtifacts {
                drive_id: drive.drive_id().to_string(),
                read_only: drive.read_only(),
                mount_path: drive.mount_path().to_path_buf(),
                sub_path: drive.sub_path().map(Path::to_path_buf),
                virtual_size: image.virtual_size,
                image_config_path: image.image_config_path,
                layers: image.layers,
            });
        }
        Ok(attached_drives)
    }

    /// Run the guest again after a capture failed before changing it.
    async fn recover_capture_error(&mut self, error: anyhow::Error) -> SandboxCaptureError {
        let capture_error = SandboxCaptureError::from(error);
        if capture_error.is_terminal() {
            return capture_error;
        }
        match self.instance.resume().await {
            Ok(()) => capture_error,
            Err(resume_error) => SandboxCaptureError::terminal(anyhow::anyhow!(
                "capture failed: {capture_error}; resume failed: {resume_error:#}"
            )),
        }
    }

    /// Write the stopped guest's state and dirty RAM, and flush its disks,
    /// so that a resume reopens them in place.
    async fn save_paused_state(&mut self) -> Result<QemuSnapshotConfig> {
        let rootfs_virtual_size = self
            .current_rootfs_virtual_size
            .context("running rootfs size")?;
        let vm_state_path = self.storage_root.join(VM_STATE_FILE_NAME);
        // Its pause record was consumed before this VM could run again.
        match tokio::fs::remove_file(&vm_state_path).await {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let (mem_size_mib, vcpu_count, boot_args) = match &self.launch {
            LaunchMode::Fresh(c) => (c.mem_size_mib, c.vcpu_count, &c.boot_args),
            LaunchMode::Snapshot(c) | LaunchMode::Paused(c) => {
                (c.mem_size_mib()?, c.vcpu_count, &c.boot_args)
            }
        };
        let common = self.launch.common();
        let source = common
            .rootfs_image_config
            .as_ref()
            .context("running rootfs image config")?;
        let rootfs = self
            .resources
            .rootfs_runtime
            .as_ref()
            .context("running rootfs device")?;
        let runtimes = &self.resources.extra_drive_runtimes;
        anyhow::ensure!(
            common.extra_drives.len() == runtimes.len(),
            "extra drive bookkeeping mismatch: {} configured drives but {} prepared devices",
            common.extra_drives.len(),
            runtimes.len()
        );

        let instance = &self.instance;
        let mem_source = self
            .resources
            .mem_ublk_device
            .as_ref()
            .map(SharedReadOnlyDevice::opened_image_config_path);
        let memory_layers = &mut self.memory_layers;
        let storage_root = &self.storage_root;
        let memory_global_config = ConfigManager::global_config()
            .memory_snapshot
            .overlaybd_global_config_path
            .clone();
        let vm_state_path_ref = &vm_state_path;
        let memory = async move {
            let (pid, dirty) =
                Self::capture_state_and_dirty_memory(instance, vm_state_path_ref).await?;
            let mem_virtual_size = dirty.memory_size;
            anyhow::ensure!(
                mem_virtual_size == u64::from(mem_size_mib) << 20,
                "QEMU reported {mem_virtual_size} bytes of guest RAM, expected {} MiB",
                mem_size_mib
            );
            let mem_overlaybd_config = save_paused_memory(
                pid,
                &dirty,
                mem_source,
                storage_root,
                &memory_global_config,
                canonicalized_runtime_owned_roots(),
                memory_layers,
            )
            .await?;
            Ok::<_, anyhow::Error>((mem_overlaybd_config, mem_virtual_size))
        };
        let disks = async move {
            if !source.read_only {
                UblkDeviceManager::global()
                    .flush_for_checkpoint(&rootfs.device)
                    .await?;
            }
            let mut extra_drives = Vec::with_capacity(runtimes.len());
            for (drive, runtime) in common.extra_drives.iter().zip(runtimes) {
                if !drive.read_only() {
                    UblkDeviceManager::global()
                        .flush_for_checkpoint(&runtime.device)
                        .await?;
                }
                extra_drives.push(
                    drive
                        .clone()
                        .with_image_config_path(runtime.image_config_path.clone())
                        .with_layers(runtime.layers.clone())
                        .try_with_virtual_size(runtime.actual_virtual_size)?,
                );
            }
            let rootfs = OverlaybdConfig {
                image_config_path: rootfs.image_config_path.clone(),
                read_only: source.read_only,
                runtime_upper_mode: source.runtime_upper_mode,
                layers: Some(rootfs.layers.clone()),
            };
            Ok::<_, anyhow::Error>((rootfs, extra_drives))
        };
        // Both branches finish before an error can release storage or resume the VM.
        let (memory, disks) = tokio::join!(memory, disks);
        let (mem_overlaybd_config, mem_virtual_size) = memory?;
        let (rootfs_config, extra_drives) = disks?;

        let mut common = common.clone();
        common.network_policy = self.current_network_policy.clone();
        common.custom_extension_params = self.current_custom_extension_params.clone();
        common.extra_drives = extra_drives;
        common.rootfs_image_config = Some(rootfs_config);
        common.rootfs_virtual_size = Some(rootfs_virtual_size);
        Ok(QemuSnapshotConfig {
            common,
            guest_os: self.launch.guest_os(),
            boot_args: boot_args.clone(),
            vcpu_count,
            vm_state_path,
            mem_overlaybd_config,
            mem_virtual_size,
            pack_recording: false,
            memory_startup_pack: None,
        })
    }

    async fn capture_state_and_dirty_memory(
        instance: &QemuInstance,
        vm_state_path: &Path,
    ) -> Result<(Pid, DirtyMemoryRanges)> {
        let pid = instance.pid()?;
        instance
            .create_state_only_snapshot(vm_state_path, MIGRATION_TIMEOUT)
            .await?;
        let dirty_ranges = instance.get_dirty_memory_ranges().await?;
        Ok((pid, dirty_ranges))
    }

    /// Create the writable user-image runtime, resized to the requested
    /// disk size, or reopen a paused one in place, and link it into the work
    /// directory as `user-rootfs`.
    async fn attach_user_rootfs(&mut self) -> Result<()> {
        let common = self.launch.common();
        let image = common
            .rootfs_image_config
            .as_ref()
            .context("sandbox rootfs image config is missing")?;
        let global_config = &ConfigManager::global_config()
            .ublk
            .overlaybd
            .global_config_path;
        let layers = image.resolve_layers().await?;
        let manager = UblkDeviceManager::global();
        let runtime = match self.launch {
            LaunchMode::Fresh(_) => {
                let (source, source_root) =
                    crate::sandbox::ublk::load_runtime_source(&image.image_config_path)?;
                manager
                    .create_overlaybd_runtime_device(
                        CreateOverlaybdRuntimeDeviceRequest {
                            image: source,
                            source_root: &source_root,
                            global_config,
                            runtime_dir: &self.storage_root.join("overlaybd"),
                            read_only: image.read_only,
                            runtime_upper_mode: image.runtime_upper_mode,
                            requested_virtual_size: common.rootfs_virtual_size,
                            known_source_virtual_size: None,
                            allow_shrink: common.rootfs_allow_shrink,
                        },
                        layers,
                    )
                    .await
                    .context("create user image overlaybd runtime device")?
            }
            LaunchMode::Snapshot(_) => {
                // Once writable storage is opened, a failed launch must
                // discard the snapshot launch record.
                self.paused_state_consumed = true;
                let source_virtual_size = common
                    .rootfs_virtual_size
                    .context("snapshot rootfs virtual size is missing")?;
                let (source, source_root) =
                    crate::sandbox::ublk::load_runtime_source(&image.image_config_path)?;
                manager
                    .create_overlaybd_runtime_device(
                        CreateOverlaybdRuntimeDeviceRequest {
                            image: source,
                            source_root: &source_root,
                            global_config,
                            runtime_dir: &self.storage_root.join("overlaybd"),
                            read_only: image.read_only,
                            runtime_upper_mode: image.runtime_upper_mode,
                            requested_virtual_size: Some(source_virtual_size),
                            known_source_virtual_size: Some(source_virtual_size),
                            allow_shrink: false,
                        },
                        layers,
                    )
                    .await
                    .context("create user image overlaybd runtime device from snapshot")?
            }
            LaunchMode::Paused(_) => {
                // Once writable storage is opened, a failed resume must
                // discard the paused record.
                self.paused_state_consumed = true;
                manager
                    .open_overlaybd_runtime(
                        &image.image_config_path,
                        global_config,
                        common
                            .rootfs_virtual_size
                            .context("paused rootfs virtual size is missing")?,
                        layers,
                    )
                    .await
                    .context("reopen paused user image overlaybd runtime")?
            }
        };
        let device_path = runtime.device.device_path().to_path_buf();
        self.current_rootfs_virtual_size = Some(runtime.actual_virtual_size);
        self.resources.rootfs_runtime = Some(runtime);
        tokio::fs::symlink(
            device_path,
            self.work_dir.path().join(USER_ROOTFS_DRIVE_PATH),
        )
        .await
        .context("symlink user-rootfs to ublk device")
    }

    /// Acquire the guest RAM device for a resumed or snapshot-launched guest
    /// (or the dedicated recording device), and start any startup-pack prefetch.
    async fn prepare_memory_device(&mut self) -> Result<Option<(PathBuf, u64)>> {
        let snapshot = match &self.launch {
            LaunchMode::Fresh(_) => return Ok(None),
            LaunchMode::Snapshot(config) | LaunchMode::Paused(config) => config.clone(),
        };
        let is_paused = matches!(self.launch, LaunchMode::Paused(_));
        let device_path = if snapshot.pack_recording {
            self.create_pack_recording_mem_device(&snapshot).await?
        } else {
            self.acquire_shared_mem_device(&snapshot, is_paused).await?
        };
        self.memory_upper_needs_sealing = is_paused;
        Ok(Some((device_path, snapshot.mem_virtual_size)))
    }

    /// Pack-recording VMs get a dedicated, non-shared memory device: sharing
    /// one (or the block-device page cache behind it) would hide first-touch
    /// reads from the recorder.
    async fn create_pack_recording_mem_device(
        &mut self,
        snapshot: &QemuSnapshotConfig,
    ) -> Result<PathBuf> {
        let global_config = ConfigManager::global_config();
        let device = UblkDeviceManager::global()
            .create_dedicated_mem_device(&UblkCreateSpec {
                image_config: snapshot.mem_overlaybd_config.image_config_path.clone(),
                global_config: global_config
                    .memory_snapshot
                    .overlaybd_global_config_path
                    .clone(),
                read_only_upper: false,
            })
            .await
            .context("create dedicated memory ublk device for pack recording")?;
        let device_path = device.device_path().to_path_buf();
        let device_id = device.dev_id();
        // Store the device BEFORE any fallible step below: `stop()` owns
        // its deletion, so an arming failure cannot leak the device.
        self.resources.mem_dedicated_device = Some(device);

        // Arm the first-touch recorder BEFORE the snapshot loads so QEMU's
        // restore-time reads and the guest's first faults are all recorded.
        let pack_config = &global_config.snapshot.memory_startup_pack;
        let output = snapshot
            .vm_state_path
            .parent()
            .map(|dir| dir.join(MEMORY_STARTUP_TRACE_ARTIFACT))
            .context("pack recording requires a snapshot artifact dir")?;
        UblkDeviceManager::global()
            .start_pack_recording(
                device_id,
                &output,
                PackRecordingWindow {
                    max_pages: u32::try_from(
                        (pack_config.max_pack_bytes / overlaybd::startup_pack::PACK_PAGE_BYTES)
                            .min(u64::from(overlaybd::startup_pack::MAX_PACK_PAGES)),
                    )
                    .unwrap_or(overlaybd::startup_pack::MAX_PACK_PAGES),
                    min_window_ms: pack_config.record_min_window_ms,
                    quiet_ms: pack_config.record_quiet_ms,
                    max_window_ms: pack_config.record_max_window_ms,
                },
            )
            .await
            .context("arm startup pack recorder")?;
        Ok(device_path)
    }

    /// Create or reuse the shared memory device for this snapshot and start
    /// any configured startup-pack prefetch.
    async fn acquire_shared_mem_device(
        &mut self,
        snapshot: &QemuSnapshotConfig,
        read_only_upper: bool,
    ) -> Result<PathBuf> {
        let mem_overlaybd_config = &snapshot.mem_overlaybd_config;
        let mem_virtual_size = snapshot.mem_virtual_size;
        self.memory_layers = mem_overlaybd_config.resolve_layers().await?;
        let mem_global_config = ConfigManager::global_config()
            .memory_snapshot
            .overlaybd_global_config_path
            .clone();
        if let Some(pack) = &snapshot.memory_startup_pack {
            match &pack.source {
                crate::snapshot::ResolvedStartupPackSource::OssUrl(_) => {
                    UblkDeviceManager::global()
                        .prefetch_startup_pack(
                            &mem_overlaybd_config.image_config_path,
                            &mem_global_config,
                            pack,
                        )
                        .await;
                }
                crate::snapshot::ResolvedStartupPackSource::LocalPath(_) => {
                    // Local prefetch needs the actual shared memory device,
                    // acquired below. Warming lower files is insufficient.
                }
            }
        }
        let device = UblkDeviceManager::global()
            .get_or_create_shared_mem(
                &UblkCreateSpec {
                    image_config: mem_overlaybd_config.image_config_path.clone(),
                    global_config: mem_global_config.clone(),
                    read_only_upper,
                },
                mem_virtual_size,
                self.resources.source_snapshot.clone(),
            )
            .await
            .context("create or reuse shared memory ublk device for resume")?;
        let device_path = device.device_path().to_path_buf();

        if let Some(pack) = &snapshot.memory_startup_pack {
            if matches!(
                &pack.source,
                crate::snapshot::ResolvedStartupPackSource::LocalPath(_)
            ) {
                self.resources
                    .stop_startup_prefetch(self.runtime_policy.qmp_timeout)
                    .await;
                self.resources.startup_prefetch_task =
                    Some(crate::sandbox::ublk::submit_local_startup_prefetch(
                        device.clone(),
                        mem_global_config.clone(),
                        pack.clone(),
                    ));
            }
        }

        self.resources.mem_ublk_device = Some(device);
        Ok(device_path)
    }

    /// Load a restored guest's state into QEMU, started stopped, run it, and
    /// wait for it to report a running guest.
    async fn restore_vm_state(&mut self) -> Result<()> {
        let snapshot = match &self.launch {
            LaunchMode::Snapshot(snapshot) | LaunchMode::Paused(snapshot) => snapshot,
            LaunchMode::Fresh(_) => return Ok(()),
        };
        let vm_state_path = snapshot.vm_state_path.clone();
        self.instance.load_state(&vm_state_path).await?;
        self.instance.resume().await?;
        self.instance
            .wait_for_ready(
                self.runtime_policy.qmp_timeout,
                self.runtime_policy.qmp_poll_interval,
            )
            .await
    }

    async fn allocate_network_slot(
        &mut self,
        policy: Option<SandboxNetworkPolicy>,
    ) -> Result<&mut SlotLease> {
        let lease = NetworkManager::global().allocate_configured(policy).await?;
        Ok(self.resources.network_slot.insert(lease))
    }

    async fn start_metadata_server(&mut self, netns: &Path) -> Result<()> {
        let metadata = self
            .launch
            .common()
            .guest_metadata
            .clone()
            .unwrap_or_else(|| GuestMetadata::new(self.id, "unknown"));
        self.metadata_server = Some(
            MetadataServer::start(netns, serde_json::to_value(metadata)?)
                .await
                .context("start QEMU guest metadata server")?,
        );
        Ok(())
    }

    /// Spawn QEMU inside the network namespace so it can open tap0, then
    /// wait for its QMP socket.
    async fn spawn_qemu(&mut self, binary: &Path, args: &[String], netns: &Path) -> Result<()> {
        self.instance.spawn(binary, args, netns).await?;
        if matches!(self.launch, LaunchMode::Paused(_) | LaunchMode::Snapshot(_)) {
            // A restored guest starts stopped (`-S`) as `prelaunch`; restore
            // its state before waiting for it to run.
            self.instance
                .wait_for_qmp(
                    self.runtime_policy.qmp_timeout,
                    self.runtime_policy.qmp_poll_interval,
                )
                .await
        } else {
            self.instance
                .wait_for_ready(
                    self.runtime_policy.qmp_timeout,
                    self.runtime_policy.qmp_poll_interval,
                )
                .await
        }
    }

    fn init_envd_instance(&mut self, interaction_ip: std::net::Ipv4Addr) {
        let common = self.launch.common();
        self.envd_instance = Some(
            EnvdInstance::new(
                format!("http://{interaction_ip}:{}", common.control_plane_port),
                common.envd_access_token.clone(),
            )
            .with_guest_os(self.launch.guest_os()),
        );
    }

    fn runtime_image_config_paths(&self) -> Vec<PathBuf> {
        let mut paths = Vec::new();
        if let Some(tools) = &self.resources.tools_ublk_device {
            paths.push(tools.canonical_image_config_path().to_path_buf());
        }
        if let Some(rootfs_runtime) = &self.resources.rootfs_runtime {
            paths.push(rootfs_runtime.image_config_path.clone());
        }
        paths.extend(
            self.resources
                .extra_drive_runtimes
                .iter()
                .map(|runtime| runtime.image_config_path.clone()),
        );
        paths
    }

    /// Keep the workspace until the process and devices stop.
    fn spawn_teardown(&mut self) -> Option<tokio::task::JoinHandle<()>> {
        if let Some(envd) = self.envd_instance.as_ref() {
            envd.invalidate();
        }
        // Shut the servers down before the slot can be reused, so the next
        // sandbox in this namespace can bind its ports.
        let metadata_server = self.metadata_server.take();
        let dhcp_server = self.dhcp_server.take();
        let child = self.instance.take_process();
        let resources = std::mem::take(&mut self.resources);
        if child.is_none()
            && resources.rootfs_runtime.is_none()
            && resources.tools_ublk_device.is_none()
            && resources.mem_ublk_device.is_none()
            && resources.mem_dedicated_device.is_none()
            && resources.extra_drive_runtimes.is_empty()
            && resources.network_slot.is_none()
            && resources.startup_prefetch_task.is_none()
            && resources.custom_extension_hook_guard.is_none()
        {
            return None;
        }
        resources.cancel_startup_prefetch();
        let mut retained = abort_on_drop(
            (
                child,
                resources,
                Arc::clone(&self.work_dir),
                metadata_server,
                dhcp_server,
            ),
            "sandbox teardown was cancelled",
        );
        if let Some(child) = retained.0.as_mut() {
            child
                .start_kill()
                .unwrap_or_else(|error| fatal_exit(&format!("kill QEMU during drop: {error}")));
        }
        let runtime = tokio::runtime::Handle::try_current()
            .unwrap_or_else(|_| fatal_exit("runtime unavailable for sandbox teardown"));
        Some(runtime.spawn(async move {
            if let Some(child) = retained.0.as_mut() {
                child.wait().await.unwrap_or_else(|error| {
                    fatal_exit(&format!("wait for QEMU during sandbox teardown: {error}"))
                });
            }
            if let Some(server) = retained.3.as_mut() {
                server.shutdown().await;
            }
            if let Some(server) = retained.4.take() {
                server.shutdown().await;
            }
            retained
                .1
                .release(STOP_TIMEOUT)
                .await
                .unwrap_or_else(|error| {
                    fatal_exit(&format!("sandbox device teardown failed: {error:#}"))
                });
            drop(retained.complete());
        }))
    }
}

#[async_trait]
impl SandboxBackend for QemuSandbox {
    fn envd(&self) -> Option<Arc<dyn EnvdApi>> {
        let envd = self.envd_instance.clone()?;
        Some(Arc::new(envd))
    }

    async fn start(&mut self) -> Result<()> {
        QemuSandbox::start_nowait(self).await?;
        QemuSandbox::wait_for_ready(self).await
    }

    async fn start_nowait(&mut self) -> Result<()> {
        QemuSandbox::start_nowait(self).await
    }

    async fn wait_for_ready(&self) -> Result<()> {
        QemuSandbox::wait_for_ready(self).await
    }

    fn consumed_paused_state(&self) -> bool {
        self.paused_state_consumed
    }

    /// Stops the guest and saves it under the storage root; the guest stays
    /// stopped until `resume` or `stop`.
    async fn pause(&mut self) -> SandboxCaptureResult<Arc<dyn PausedSandboxState>> {
        // A failed `stop` may still have stopped the guest.
        if let Err(error) = self.instance.pause().await {
            return Err(self.recover_capture_error(error).await);
        }
        self.resources.cancel_startup_prefetch();
        let snapshot_config = match self.save_paused_state().await {
            Ok(config) => config,
            Err(error) => return Err(self.recover_capture_error(error).await),
        };
        Ok(Arc::new(QemuPausedState::new(snapshot_config)))
    }

    async fn resume(&mut self) -> Result<()> {
        self.instance.resume().await
    }

    async fn snapshot(
        &mut self,
        snapshot_id: SnapshotId,
        placement: SnapshotPlacement,
    ) -> SandboxCaptureResult<Arc<SnapshotHandle>> {
        let compression = ConfigManager::global_config().effective_snapshot_publish_compression();
        let mode = MemoryCaptureMode::for_snapshot(placement, &compression);
        let snapshot = self.capture_snapshot_with_mode(snapshot_id, mode).await?;
        self.instance
            .resume()
            .await
            .map_err(SandboxCaptureError::terminal)?;
        Ok(snapshot)
    }

    async fn fork(
        &mut self,
        specs: SandboxForkSpecs<'_>,
    ) -> SandboxCaptureResult<Vec<SandboxForkResult>> {
        if self.launch.guest_os() != GuestOs::Linux && !self.launch.common().extra_drives.is_empty()
        {
            return Err(SandboxCaptureError::Unsupported(
                "QEMU fork with attached drives is only supported for Linux guests",
            ));
        }
        let vcpu_count = self.launch.vcpu_count();
        let snapshot = self
            .capture_snapshot_with_mode(SnapshotId::generate(), MemoryCaptureMode::Sparse)
            .await?;
        self.instance
            .resume()
            .await
            .map_err(SandboxCaptureError::terminal)?;
        let mut common = self.launch.common().clone();
        common.network_policy = self.current_network_policy.clone();
        common.custom_extension_params = self.current_custom_extension_params.clone();
        let snapshot_config =
            Self::snapshot_config_from_manifest(snapshot.runtime_manifest(), common, vcpu_count)?;

        let children = specs.await.map_err(SandboxCaptureError::recoverable)?;
        let children = children
            .iter()
            .map(|child| {
                if !child.extra_drives.is_empty() || !child.replace_drive_ids.is_empty() {
                    return Err(anyhow::anyhow!(
                        "QEMU fork children do not support attached drives"
                    ));
                }
                Self::from_snapshot_config(
                    snapshot_config.clone(),
                    child.sandbox_id,
                    child.envd_access_token.clone(),
                    Some(&child.storage_root),
                )
                .map(|mut sandbox| {
                    sandbox.storage_root = child.storage_root.clone();
                    sandbox.resources.source_snapshot = Some(Arc::clone(&snapshot));
                    Box::new(sandbox) as Box<dyn SandboxBackend>
                })
                .context("build QEMU fork child")
            })
            .collect::<Vec<_>>();

        let start_results = futures::future::join_all(children.into_iter().map(|child| {
            async move {
                let mut child = child?;
                match child.start().await {
                    Ok(()) => Ok(child),
                    Err(err) => {
                        if let Err(stop_err) = child.stop().await {
                            warn!(error = ?stop_err, "failed to stop QEMU fork child after start failure");
                        }
                        Err(err.context("start QEMU fork child"))
                    }
                }
            }
        }))
        .await;
        Ok(start_results)
    }

    async fn stop(&mut self) -> Result<()> {
        QemuSandbox::stop(self).await
    }

    async fn stop_detached(&mut self) -> (Result<()>, Option<tokio::task::JoinHandle<()>>) {
        if !self.instance.is_paused() {
            return (self.stop().await, None);
        }

        // QMP stop drained guest I/O. Detach disks before resume can reopen
        // them, then reap QEMU and release mapped memory and networking off-path.
        self.resources.cancel_startup_prefetch();
        if let Err(error) = self.instance.start_kill_paused() {
            return (Err(error), None);
        }
        if let Some(envd) = self.envd_instance.take() {
            envd.invalidate();
        }
        if let Err(error) = self
            .resources
            .release_before_process_reap(STOP_TIMEOUT)
            .await
        {
            return (Err(error), None);
        }
        (Ok(()), self.spawn_teardown())
    }

    async fn freeze_and_snapshot_volumes(&mut self) -> SandboxCaptureResult<()> {
        // Persistent volumes are rejected before launch.
        Ok(())
    }

    async fn thaw_volumes(&mut self) -> Result<()> {
        Ok(())
    }

    fn host_interaction_ip(&self) -> Option<std::net::Ipv4Addr> {
        self.resources
            .network_slot
            .as_ref()
            .map(|slot| slot.host_interaction_ip)
    }

    fn vnc_socket(&self) -> Option<PathBuf> {
        (self.launch.guest_os() == GuestOs::Windows && self.resources.network_slot.is_some())
            .then(|| self.work_dir.path().join(args::VNC_SOCKET_FILE_NAME))
    }

    fn runtime_info(&self) -> SandboxRuntimeInfo {
        SandboxRuntimeInfo {
            rootfs_virtual_size: self.current_rootfs_virtual_size,
            runtime_artifacts: RuntimeArtifactSet::from_overlaybd_image_configs(
                self.runtime_image_config_paths(),
            ),
        }
    }

    fn startup_artifacts(&self) -> RuntimeArtifactSet {
        RuntimeArtifactSet::from_overlaybd_image_configs(rootfs_and_extra_drive_image_config_paths(
            self.launch.common(),
        ))
    }

    async fn update_network_policy(&mut self, policy: Option<SandboxNetworkPolicy>) -> Result<()> {
        if self.resources.network_slot.is_some() {
            // iptables-restore runs on the blocking pool, not this worker.
            NetworkManager::global()
                .configure(&mut self.resources.network_slot, policy.clone())
                .await
                .context("configure sandbox network policy")?;
            self.current_network_policy = policy;
            Ok(())
        } else if policy.is_none() {
            self.current_network_policy = policy;
            Ok(())
        } else {
            bail!("sandbox has no active network slot")
        }
    }

    fn update_custom_extension_params(&mut self, params: Option<CustomExtensionParams>) {
        self.current_custom_extension_params = params;
    }
}

fn rootfs_and_extra_drive_image_config_paths(common: &SandboxCommonConfig) -> Vec<PathBuf> {
    common
        .rootfs_image_config
        .iter()
        .map(|rootfs| rootfs.image_config_path.clone())
        .chain(
            common
                .extra_drives
                .iter()
                .map(|drive| drive.image_config_path().to_path_buf()),
        )
        .collect()
}

/// Link the read-only UEFI firmware into `work_dir` and give this guest a
/// writable copy of the variable store, both from the QEMU runtime's
/// `share/qemu`.
fn prepare_uefi(qemu_binary: &Path, work_dir: &Path) -> Result<()> {
    let firmware = qemu_binary
        .parent()
        .and_then(Path::parent)
        .context("QEMU binary has no runtime directory")?
        .join("share/qemu");
    let code = firmware.join(UEFI_CODE_FIRMWARE);
    anyhow::ensure!(
        code.is_file(),
        "UEFI firmware missing at {}",
        code.display()
    );
    std::os::unix::fs::symlink(&code, work_dir.join(args::UEFI_CODE_FILE_NAME))
        .context("link UEFI firmware")?;
    let vars = firmware.join(UEFI_VARS_FIRMWARE);
    std::fs::copy(&vars, work_dir.join(args::UEFI_VARS_FILE_NAME))
        .with_context(|| format!("copy UEFI variable store {}", vars.display()))?;
    Ok(())
}

/// A requested disk size may have added space after C:, which Windows does
/// not claim by itself.
fn extends_windows_system_volume(guest_os: GuestOs, requested_size: Option<u64>) -> bool {
    guest_os == GuestOs::Windows && requested_size.is_some()
}

impl Drop for QemuSandbox {
    fn drop(&mut self) {
        drop(self.spawn_teardown());
    }
}

/// How a [`QemuSandbox`] starts: a cold boot, a launch from a committed
/// snapshot, or a resume of its own paused state from the storage root.
enum LaunchMode {
    Fresh(QemuSandboxConfig),
    Snapshot(QemuSnapshotConfig),
    Paused(QemuSnapshotConfig),
}

impl LaunchMode {
    fn common(&self) -> &SandboxCommonConfig {
        match self {
            Self::Fresh(config) => &config.common,
            Self::Snapshot(config) | Self::Paused(config) => &config.common,
        }
    }

    fn guest_os(&self) -> GuestOs {
        match self {
            Self::Fresh(config) => config.guest_os,
            Self::Snapshot(config) | Self::Paused(config) => config.guest_os,
        }
    }

    fn boot_args(&self) -> Option<&str> {
        match self {
            Self::Fresh(config) => config.boot_args.as_deref(),
            Self::Snapshot(config) | Self::Paused(config) => config.boot_args.as_deref(),
        }
    }

    fn vcpu_count(&self) -> u32 {
        match self {
            Self::Fresh(config) => config.vcpu_count,
            Self::Snapshot(config) | Self::Paused(config) => config.vcpu_count,
        }
    }

    fn pack_recording(&self) -> bool {
        match self {
            Self::Fresh(_) => false,
            Self::Snapshot(config) | Self::Paused(config) => config.pack_recording,
        }
    }

    fn runtime_config(&self) -> Result<QemuSandboxConfig> {
        match self {
            Self::Fresh(config) => Ok(config.clone()),
            Self::Snapshot(snapshot) | Self::Paused(snapshot) => {
                QemuSandboxConfig::from_snapshot_config(ConfigManager::global_config(), snapshot)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sandbox::FreshSandboxBuildSpec;

    fn sandbox(root: &Path) -> Result<QemuSandbox> {
        let mut config = QemuSandboxConfig::from_build_spec(
            &crate::cfg::AppConfig::default(),
            &FreshSandboxBuildSpec {
                backend: crate::sandbox::SandboxBackendKind::Qemu,
                guest_os: Default::default(),
                layers: None,
                image_config_path: root.join("image.json"),
                context: Default::default(),
                resources: Default::default(),
                extra_drives: Vec::new(),
                extra_boot_args: None,
            },
        )?;
        config.common.work_base_dir = Some(root.join("work"));
        QemuSandbox::new(config, SandboxId::new(), root)
    }

    #[test]
    fn prepare_uefi_links_code_and_copies_vars() -> Result<()> {
        let root = tempfile::tempdir()?;
        let runtime = root.path().join("qemu");
        std::fs::create_dir_all(runtime.join("bin"))?;
        std::fs::create_dir_all(runtime.join("share/qemu"))?;
        std::fs::write(runtime.join("share/qemu").join(UEFI_CODE_FIRMWARE), b"code")?;
        std::fs::write(runtime.join("share/qemu").join(UEFI_VARS_FIRMWARE), b"vars")?;
        let work = root.path().join("work");
        std::fs::create_dir(&work)?;
        prepare_uefi(&runtime.join("bin/qemu-system-x86_64"), &work)?;
        let code = work.join(args::UEFI_CODE_FILE_NAME);
        assert!(code.symlink_metadata()?.file_type().is_symlink());
        assert_eq!(std::fs::read(&code)?, b"code");
        let vars = work.join(args::UEFI_VARS_FILE_NAME);
        assert!(!vars.symlink_metadata()?.file_type().is_symlink());
        // The guest writes its variables to its own copy only.
        std::fs::write(&vars, b"changed")?;
        assert_eq!(
            std::fs::read(runtime.join("share/qemu").join(UEFI_VARS_FIRMWARE))?,
            b"vars"
        );

        let empty = root.path().join("empty/bin/qemu-system-x86_64");
        assert!(prepare_uefi(&empty, &work).is_err());
        Ok(())
    }

    #[test]
    fn only_enlarged_windows_disks_extend_the_system_volume() {
        assert!(extends_windows_system_volume(
            GuestOs::Windows,
            Some(64 << 30)
        ));
        assert!(!extends_windows_system_volume(GuestOs::Windows, None));
        assert!(!extends_windows_system_volume(
            GuestOs::Linux,
            Some(64 << 30)
        ));
    }

    #[tokio::test]
    async fn work_dir_uses_the_recovered_prefix() -> Result<()> {
        let root = tempfile::tempdir()?;
        let sandbox = sandbox(root.path())?;
        let name = sandbox
            .work_dir
            .path()
            .file_name()
            .unwrap()
            .to_string_lossy();
        assert!(name.starts_with(WORK_DIR_PREFIX), "{name}");
        assert!(sandbox
            .work_dir
            .path()
            .starts_with(root.path().join("work")));
        Ok(())
    }

    #[tokio::test]
    async fn wait_for_ready_requires_a_started_guest() -> Result<()> {
        let root = tempfile::tempdir()?;
        let sandbox = sandbox(root.path())?;
        let error = sandbox.wait_for_ready().await.unwrap_err();
        assert!(error.to_string().contains("envd instance not initialized"));
        Ok(())
    }

    #[tokio::test]
    async fn stop_before_start_is_idempotent() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut sandbox = sandbox(root.path())?;
        sandbox.stop().await?;
        sandbox.stop().await?;
        assert!(SandboxBackend::envd(&sandbox).is_none());
        Ok(())
    }

    #[tokio::test]
    async fn fork_with_linux_attached_drives_enters_capture() -> Result<()> {
        let root = tempfile::tempdir()?;
        let drive_config = root.path().join("drive.json");
        std::fs::write(&drive_config, b"{}")?;
        let mut config = QemuSandboxConfig::from_build_spec(
            &crate::cfg::AppConfig::default(),
            &FreshSandboxBuildSpec {
                backend: crate::sandbox::SandboxBackendKind::Qemu,
                guest_os: GuestOs::Linux,
                layers: None,
                image_config_path: root.path().join("image.json"),
                context: Default::default(),
                resources: Default::default(),
                extra_drives: vec![crate::sandbox::ExtraDrive::try_new_overlaybd(
                    "data",
                    &drive_config,
                    false,
                )?],
                extra_boot_args: None,
            },
        )?;
        config.common.work_base_dir = Some(root.path().join("work"));
        let mut sandbox = QemuSandbox::new(config, SandboxId::new(), root.path())?;

        // The unstarted guest reaches capture, where both stop and recovery fail.
        let error =
            match SandboxBackend::fork(&mut sandbox, Box::pin(async { Ok(Vec::new()) })).await {
                Err(error) => error,
                Ok(_) => panic!("fork before start should fail"),
            };
        assert!(error.is_terminal(), "{error}");
        assert!(error.to_string().contains("resume failed"), "{error}");
        Ok(())
    }

    #[test]
    fn snapshot_config_from_manifest_keeps_attached_drive_layers() -> Result<()> {
        let drive =
            crate::sandbox::ExtraDrive::try_new_overlaybd("data", "/tmp/data/image.json", false)?
                .try_with_virtual_size(4096)?;
        let mut manifest = SnapshotRuntimeManifest::for_test(4096, &[drive]);
        manifest.backend = QEMU_BACKEND.to_string();
        manifest.volume_drive_slots = 0;
        manifest.physical_extra_drive_count = 1;
        let config = QemuSandbox::snapshot_config_from_manifest(
            &manifest,
            SandboxCommonConfig::new("test".into()),
            2,
        )?;
        assert_eq!(config.common.extra_drives.len(), 1);
        let drive = &config.common.extra_drives[0];
        assert_eq!(drive.drive_id(), "data");
        assert_eq!(drive.virtual_size(), Some(4096));
        assert_eq!(
            drive.image_config_path(),
            Path::new("drives/data/image.json")
        );
        Ok(())
    }

    #[test]
    fn snapshot_config_from_manifest_records_guest_machine() -> Result<()> {
        let mut manifest = SnapshotRuntimeManifest::for_test(4096, &[]);
        manifest.boot_args = Some("console=ttyS0".into());
        manifest.guest_os = GuestOs::Windows;
        let common = SandboxCommonConfig::new("test".into());
        let config = QemuSandbox::snapshot_config_from_manifest(&manifest, common, 2)?;
        assert_eq!(config.guest_os, GuestOs::Windows);
        assert_eq!(config.boot_args.as_deref(), Some("console=ttyS0"));
        assert_eq!(config.vcpu_count, 2);
        assert_eq!(config.vm_state_path, manifest.vm_state_path);
        assert_eq!(config.mem_virtual_size, manifest.memory.virtual_size);
        assert!(!config.pack_recording);
        assert!(config.memory_startup_pack.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn pause_without_a_guest_cannot_resume_it() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut sandbox = sandbox(root.path())?;
        let error = SandboxBackend::pause(&mut sandbox).await.unwrap_err();
        assert!(error.is_terminal(), "{error}");
        assert!(!root.path().join(VM_STATE_FILE_NAME).exists());
        Ok(())
    }

    #[test]
    fn paused_state_is_tagged_and_requires_its_artifacts() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut snapshot = QemuSnapshotConfig::for_test(dir.path())?;
        let drive_config = dir.path().join("drive.json");
        std::fs::write(&drive_config, b"{}")?;
        snapshot.common.extra_drives = vec![crate::sandbox::ExtraDrive::try_new_overlaybd(
            "data",
            &drive_config,
            false,
        )?];
        snapshot.common.control_plane_port = 49983;
        let state = QemuPausedState::new(snapshot.clone());

        let encoded = state.encode()?;
        assert!(encoded.get("mem_size_mib").is_none());
        assert_eq!(encoded[PAUSED_STATE_BACKEND_KEY], "qemu");
        let error = format!(
            "{:#}",
            QemuPausedState::decode(encoded.clone()).unwrap_err()
        );
        assert!(error.contains("vm state not found"), "{error}");

        std::fs::write(&snapshot.vm_state_path, b"")?;
        let decoded = QemuPausedState::decode(encoded)?;
        let config = decoded.snapshot_config();
        assert_eq!(config.guest_os, GuestOs::Windows);
        assert_eq!(config.vm_state_path, snapshot.vm_state_path);
        assert_eq!(config.mem_virtual_size, 1 << 30);
        assert_eq!(decoded.control_plane_port(), Some(49983));
        assert_eq!(
            decoded.runtime_artifacts(),
            RuntimeArtifactSet::from_overlaybd_image_configs(vec![
                dir.path().join("image.json"),
                drive_config,
            ])
        );
        Ok(())
    }

    #[tokio::test]
    async fn paused_state_resumes_with_this_launch_identity() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut snapshot = QemuSnapshotConfig::for_test(dir.path())?;
        snapshot.common.work_base_dir = Some(dir.path().join("work"));
        snapshot.common.guest_metadata = Some(GuestMetadata::new(SandboxId::new(), "unknown"));
        snapshot.common.network_policy = Some(Default::default());
        let id = SandboxId::new();
        let token = crate::sandbox::SandboxAccessTokenGenerator::new("test-seed")?.generate(id);
        let sandbox = QemuSandbox::from_paused_state(
            &QemuPausedState::new(snapshot.clone()),
            id,
            Some(token.clone()),
            dir.path(),
        )?;

        let common = sandbox.launch.common();
        assert_eq!(
            common
                .envd_access_token
                .as_ref()
                .map(EnvdAccessToken::expose),
            Some(token.expose())
        );
        assert_eq!(
            common.guest_metadata.as_ref().unwrap().sandbox_id,
            id.to_string()
        );
        assert_eq!(
            sandbox.current_network_policy,
            snapshot.common.network_policy
        );
        assert_eq!(sandbox.launch.guest_os(), GuestOs::Windows);
        assert_eq!(sandbox.current_rootfs_virtual_size, Some(64 << 30));
        assert!(matches!(
            &sandbox.launch,
            LaunchMode::Paused(config)
                if config.vm_state_path == snapshot.vm_state_path && config.mem_virtual_size == 1 << 30
        ));
        assert!(!SandboxBackend::consumed_paused_state(&sandbox));
        assert!(sandbox.work_dir.path().starts_with(dir.path().join("work")));
        Ok(())
    }
}

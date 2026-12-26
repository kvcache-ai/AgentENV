//! Generic sandbox engine shared by VMM drivers.
//!
//! The engine owns sandbox lifetime, guest readiness, host resources,
//! volumes, hooks, image pins and capture publication. A driver implements
//! only the machine side behind [`VmmDriver`].

use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use futures::stream::{self, StreamExt};
use overlaybd::config::OverlaybdCompactOutput;
use tempfile::TempDir;
use tracing::{debug, warn};
use uvm_ublk_daemon::CreateOverlaybdRuntimeDeviceRequest;

use crate::cfg::ConfigManager;
use crate::image::attach_local_layer_locations;
use crate::sandbox::custom_extension::{
    CustomExtensionClient, CustomExtensionHookGuard, CustomExtensionParams,
};
use crate::sandbox::driver::{
    AcquiredMachine, GuestKind, LaunchKind, MachineInput, MachineSnapshot, MemoryPlan,
    NetworkBinding, PausedDisksCapture, RootfsPlan, RootfsRuntimeMode, StopOutcome, VmmDriver,
};
use crate::sandbox::envd::EnvdInstance;
use crate::sandbox::extra_drive::prepare_extra_drives;
use crate::sandbox::guest_volumes;
use crate::sandbox::memory_snapshot::MemoryCaptureMode;
use crate::sandbox::network::{NetworkManager, SandboxNetworkPolicy};
use crate::sandbox::overlaybd_snapshot::{
    canonicalized_runtime_owned_roots, capture_disk_snapshot,
};
use crate::sandbox::process::{Executor, ProcessOutput};
use crate::sandbox::resources::SandboxResources;
use crate::sandbox::ublk::{OverlaybdConfig, UblkDeviceManager};
use crate::sandbox::{
    backend::{
        PausedSandboxState, SandboxBackend, SandboxCaptureError, SandboxCaptureResult,
        SandboxExecutor, SandboxForkResult, SandboxForkSpecs, SandboxRuntimeInfo,
    },
    EnvdApi, ExtraDrive, SandboxCommonConfig,
};
use crate::snapshot::{
    create_snapshot_dir, finish_snapshot, SnapshotAttachedDriveArtifacts, SnapshotHandle,
    SnapshotId, SnapshotImageArtifacts, SnapshotPlacement, SnapshotRuntimeManifest,
    StartupRecording,
};
use crate::types::{RuntimeArtifactSet, SandboxId};
use storage_util::{abort_on_drop, fatal_exit};

const SNAPSHOT_DRIVE_CONCURRENCY: usize = 4;

/// Generic sandbox implementation driven by a private VMM driver.
pub struct Sandbox<D: VmmDriver> {
    pub(in crate::sandbox) id: SandboxId,
    pub(in crate::sandbox) storage_root: PathBuf,
    pub(in crate::sandbox) work_dir: Arc<TempDir>,
    pub(in crate::sandbox) driver: D,
    pub(in crate::sandbox) resources: SandboxResources,
    pub(in crate::sandbox) current_network_policy: Option<SandboxNetworkPolicy>,
    pub(in crate::sandbox) current_custom_extension_params: Option<CustomExtensionParams>,
    pub(in crate::sandbox) envd_instance: Option<EnvdInstance>,
    pub(in crate::sandbox) frozen_volume_mounts: Vec<(PathBuf, String)>,
    pub(in crate::sandbox) initial_guest_drive_mounts: Vec<(usize, ExtraDrive)>,
    pub(in crate::sandbox) paused_state_consumed: bool,
    pub(in crate::sandbox) current_rootfs_virtual_size: Option<u64>,
    pub(in crate::sandbox) teardown_task: Option<tokio::task::JoinHandle<()>>,
    #[cfg(test)]
    test_host: bool,
}

impl<D: VmmDriver> Sandbox<D> {
    pub(crate) fn from_driver(
        id: SandboxId,
        storage_root: Option<&Path>,
        mut driver: D,
    ) -> Result<Self> {
        let work_dir = driver.allocate_workspace()?;
        let storage_root = storage_root
            .map(Path::to_path_buf)
            .unwrap_or_else(|| work_dir.path().to_path_buf());
        let current_network_policy = driver.common().network_policy.clone();
        let current_custom_extension_params = driver.common().custom_extension_params.clone();
        let initial_guest_drive_mounts = driver.initial_guest_drive_mounts();
        let current_rootfs_virtual_size = driver.initial_rootfs_virtual_size();
        Ok(Self {
            id,
            storage_root,
            work_dir,
            driver,
            resources: SandboxResources::default(),
            current_network_policy,
            current_custom_extension_params,
            envd_instance: None,
            frozen_volume_mounts: Vec::new(),
            initial_guest_drive_mounts,
            paused_state_consumed: false,
            current_rootfs_virtual_size,
            teardown_task: None,
            #[cfg(test)]
            test_host: false,
        })
    }

    /// Identity of this sandbox, including for capture provenance.
    pub fn sandbox_id(&self) -> SandboxId {
        self.id
    }

    /// The dedicated startup-pack recording memory device ID, when this
    /// sandbox was started with `MemoryPlan::DedicatedRecording`.
    pub(crate) fn dedicated_mem_device_id(&self) -> Option<u32> {
        self.resources
            .mem_dedicated_device
            .as_ref()
            .map(|device| device.dev_id())
    }

    async fn prepare_tools_drive(&mut self) -> Result<()> {
        #[cfg(test)]
        if self.test_host {
            return Ok(());
        }
        if self.resources.tools_ublk_device.is_some() {
            return Ok(());
        }
        let config = ConfigManager::global_config();
        let tools_version = self.driver.common().tools_drive_version.clone();
        if let Some(image_config) =
            crate::sandbox::resolve_tools_image(config, &tools_version).await?
        {
            self.resources.tools_ublk_device = Some(
                UblkDeviceManager::global()
                    .get_or_create_shared_tools(&crate::sandbox::ublk::UblkCreateSpec {
                        image_config,
                        global_config: config.ublk.overlaybd.global_config_path.clone(),
                        read_only_upper: false,
                    })
                    .await?,
            );
        }
        Ok(())
    }

    async fn prepare_rootfs_runtime(&mut self, plan: RootfsPlan) -> Result<()> {
        let global_cfg_path = ConfigManager::global_config()
            .ublk
            .overlaybd
            .global_config_path
            .clone();
        let runtime_dir = self.storage_root.join("overlaybd");
        let layers = plan.image_config.resolve_layers().await?;
        let (image, source_root) =
            crate::sandbox::ublk::load_runtime_source(&plan.image_config.image_config_path)?;
        let request = CreateOverlaybdRuntimeDeviceRequest {
            image,
            source_root: &source_root,
            global_config: &global_cfg_path,
            runtime_dir: &runtime_dir,
            read_only: plan.image_config.read_only,
            runtime_upper_mode: plan.image_config.runtime_upper_mode,
            requested_virtual_size: plan.requested_virtual_size,
            known_source_virtual_size: plan.known_source_virtual_size,
            allow_shrink: plan.allow_shrink,
        };
        let manager = UblkDeviceManager::global();
        let runtime_device = match plan.mode {
            RootfsRuntimeMode::Paused => {
                manager
                    .open_overlaybd_runtime(
                        &plan.image_config.image_config_path,
                        &global_cfg_path,
                        plan.known_source_virtual_size
                            .context("paused rootfs size")?,
                        layers,
                    )
                    .await?
            }
            mode => {
                if mode == RootfsRuntimeMode::Snapshot {
                    match tokio::fs::remove_dir_all(&runtime_dir).await {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(error.into()),
                    }
                }
                manager
                    .create_overlaybd_runtime_device(request, layers)
                    .await
                    .context("create user image overlaybd runtime device")?
            }
        };
        self.current_rootfs_virtual_size = Some(runtime_device.actual_virtual_size);
        self.resources.rootfs_runtime = Some(runtime_device);
        Ok(())
    }

    async fn prepare_extra_drive_attachments(
        &mut self,
    ) -> Result<Vec<crate::sandbox::extra_drive::DriveMount>> {
        let common = self.driver.common().clone();
        if common.extra_drives.is_empty() {
            self.resources.extra_drive_runtimes.clear();
            return Ok(Vec::new());
        }
        let mut modes = Vec::with_capacity(common.extra_drives.len());
        for (index, drive) in common.extra_drives.iter().enumerate() {
            let is_new = self
                .initial_guest_drive_mounts
                .iter()
                .any(|(mount_index, _)| *mount_index == index);
            modes.push(self.driver.extra_drive_prepare_mode(index, drive, is_new)?);
        }
        let global_config = ConfigManager::global_config();
        let overlaybd = &global_config.ublk.overlaybd;
        let attachments = prepare_extra_drives(
            &common.extra_drives,
            &overlaybd.global_config_path,
            self.work_dir.path(),
            &self.storage_root,
            overlaybd.runtime_upper_mode,
            |index| modes[index],
            &mut self.resources.extra_drive_runtimes,
        )
        .await?;
        Ok(attachments)
    }

    fn tools_drive_path(&self) -> Result<PathBuf> {
        #[cfg(test)]
        if self.test_host {
            return Ok(PathBuf::new());
        }
        match &self.resources.tools_ublk_device {
            Some(device) => Ok(device.device_path().to_path_buf()),
            None => self
                .driver
                .common()
                .resolved_tools_drive_path(ConfigManager::global_config()),
        }
    }

    fn rootfs_device_path(&self) -> Result<PathBuf> {
        Ok(self
            .resources
            .rootfs_runtime
            .as_ref()
            .context("missing rootfs runtime device")?
            .device
            .device_path()
            .to_path_buf())
    }

    /// Start the sandbox by launching the machine and waiting for readiness.
    pub async fn start(&mut self) -> Result<()> {
        debug!("starting sandbox");
        self.start_nowait().await?;
        self.wait_for_ready().await
    }

    /// Start the sandbox without waiting for guest readiness.
    pub(crate) async fn start_nowait(&mut self) -> Result<()> {
        if self.driver.requires_tools_drive() {
            self.prepare_tools_drive().await?;
        }
        self.driver.validate()?;
        self.driver.prepare_start().await?;

        let AcquiredMachine {
            workspace,
            network_slot,
        } = self.driver.acquire().await?;
        if let Some(lease) = network_slot {
            if self.resources.network_slot.is_some() {
                bail!("machine acquisition returned a network lease while one is already active");
            }
            self.resources.network_slot = Some(lease);
        }
        if let Some(workspace) = workspace {
            let old_work_dir = self.work_dir.path().to_path_buf();
            if self.storage_root == old_work_dir {
                self.storage_root = workspace.path().to_path_buf();
            }
            self.work_dir = workspace;
        }

        let launch_kind = self.driver.launch_kind();
        // Validate the machine plan before opening any writable persisted state.
        let rootfs_plan = self.driver.rootfs_plan()?;
        if self.driver.requires_tools_drive() {
            self.driver
                .bind_tools_drive(self.work_dir.path(), &self.tools_drive_path()?)?;
        }
        // Mark the point at which persisted writable state may be opened.
        // A failure before this point can still roll the record back.
        if launch_kind.is_restore() {
            self.paused_state_consumed = true;
        }
        let input = self.prepare_machine_input(launch_kind, rootfs_plan).await?;
        self.driver.prepare_and_activate(input).await
    }

    async fn prepare_machine_input(
        &mut self,
        launch_kind: LaunchKind,
        rootfs_plan: RootfsPlan,
    ) -> Result<MachineInput> {
        #[cfg(test)]
        if self.test_host {
            return Ok(MachineInput {
                workspace: self.work_dir.path().to_path_buf(),
                rootfs_device_path: PathBuf::new(),
                extra_drive_attachments: Vec::new(),
                network: Some(NetworkBinding {
                    host_interaction_ip: std::net::Ipv4Addr::LOCALHOST,
                    namespace_path: self.storage_root.join("test-netns"),
                    ip_boot_arg: String::new(),
                }),
                memory_backing_path: None,
                hook_boot_args: None,
            });
        }
        let rootfs_device_path = if self.driver.rootfs_is_runtime_device() {
            self.prepare_rootfs_runtime(rootfs_plan).await?;
            self.rootfs_device_path()?
        } else {
            self.current_rootfs_virtual_size = rootfs_plan
                .requested_virtual_size
                .or(rootfs_plan.known_source_virtual_size);
            rootfs_plan.image_config.image_config_path.clone()
        };
        let extra_drive_attachments = self.prepare_extra_drive_attachments().await?;

        let network = {
            if self.resources.network_slot.is_none() {
                let lease = if self.driver.uses_dhcp_network() {
                    NetworkManager::global().allocate_dhcp_slot(None).await?
                } else if launch_kind == LaunchKind::Fresh {
                    NetworkManager::global()
                        .allocate_configured(self.current_network_policy.clone())
                        .await?
                } else {
                    NetworkManager::global().allocate_configured(None).await?
                };
                self.resources.network_slot = Some(lease);
            } else if launch_kind != LaunchKind::Fresh && !self.driver.uses_dhcp_network() {
                NetworkManager::global()
                    .configure(
                        &mut self.resources.network_slot,
                        self.current_network_policy.clone(),
                    )
                    .await
                    .context("Failed to configure sandbox egress policy for resume")?;
            }
            let slot = self
                .resources
                .network_slot
                .as_ref()
                .context("missing sandbox network slot")?;
            let binding = NetworkBinding {
                host_interaction_ip: slot.host_interaction_ip,
                namespace_path: slot.namespace_path(),
                ip_boot_arg: if self.driver.uses_dhcp_network() {
                    String::new()
                } else {
                    slot.build_ip_boot_arg()
                },
            };
            if self.driver.uses_dhcp_network() && self.resources.dhcp_child.is_none() {
                let log = self.work_dir.path().join("dhcp.log");
                self.resources.dhcp_child = Some(slot.start_dhcp(&log).await?);
                slot.isolate_windows_bootstrap().await?;
            }
            binding
        };
        let interaction_ip = network.host_interaction_ip;
        let netns = network.namespace_path.clone();

        let mut hook_boot_args = None;
        if let Some(client) = CustomExtensionClient::global()
            .filter(|_| !self.driver.suppress_custom_extension_hooks())
        {
            let mut guard =
                CustomExtensionHookGuard::new(client, self.id, self.driver.common().team_id);
            let params = self.current_custom_extension_params.as_ref();
            let user_metadata = self.driver.common().user_metadata.as_ref();
            if launch_kind == LaunchKind::Fresh {
                hook_boot_args = guard
                    .start_fresh(
                        &netns.to_string_lossy(),
                        interaction_ip,
                        params,
                        user_metadata,
                    )
                    .await?;
            } else {
                guard
                    .start_resume(
                        &netns.to_string_lossy(),
                        interaction_ip,
                        params,
                        user_metadata,
                    )
                    .await?;
            }
            self.resources.custom_extension_hook_guard = Some(guard);
        }

        let common = self.driver.common().clone();
        self.envd_instance = self.driver.guest_envd_enabled().then(|| {
            EnvdInstance::new(
                format!("http://{}:{}", interaction_ip, common.control_plane_port),
                common.envd_access_token.clone(),
            )
        });

        let memory_backing_path = match self.driver.memory_plan() {
            None => None,
            Some(MemoryPlan::DedicatedRecording {
                image_config_path,
                vm_state_path,
            }) => Some(
                self.resources
                    .create_pack_recording_mem_device(&image_config_path, &vm_state_path)
                    .await?,
            ),
            Some(MemoryPlan::Shared {
                image_config_path,
                virtual_size,
                startup_pack,
                read_only_upper,
            }) => Some(
                self.resources
                    .acquire_shared_mem_device(
                        &image_config_path,
                        virtual_size,
                        startup_pack.as_ref(),
                        read_only_upper,
                        self.driver.stop_timeout(),
                    )
                    .await?,
            ),
        };

        Ok(MachineInput {
            workspace: self.work_dir.path().to_path_buf(),
            rootfs_device_path,
            extra_drive_attachments,
            network: Some(network),
            memory_backing_path,
            hook_boot_args,
        })
    }

    /// Wait for the sandbox to become fully ready.
    pub(crate) async fn wait_for_ready(&mut self) -> Result<()> {
        #[cfg(test)]
        if self.test_host {
            return Ok(());
        }
        if self.driver.guest_kind() == GuestKind::Windows {
            self.driver
                .wait_for_guest_ready(self.envd_instance.as_ref())
                .await?;
            if self.resources.network_slot.is_some() {
                NetworkManager::global()
                    .configure(
                        &mut self.resources.network_slot,
                        self.current_network_policy.clone(),
                    )
                    .await
                    .context("Failed to activate Windows sandbox egress policy")?;
                if let Some(slot) = self.resources.network_slot.as_ref() {
                    slot.finish_windows_bootstrap().await?;
                }
            }
            if let Some(device) = &self.resources.mem_ublk_device {
                UblkDeviceManager::global()
                    .notify_sandbox_ready(&[device.canonical_image_config_path()])
                    .await;
            }
            if let Some(runtime) = &self.resources.rootfs_runtime {
                if let Some(source) = &self.driver.common().rootfs_image_config {
                    UblkDeviceManager::global()
                        .notify_sandbox_ready(&[
                            &source.image_config_path,
                            &runtime.image_config_path,
                        ])
                        .await;
                }
            }
            return Ok(());
        }
        let envd_instance = self
            .envd_instance
            .as_ref()
            .context("envd instance not initialized")?;
        let (envd_timeout, envd_poll) = self.driver.envd_timeouts();
        envd_instance
            .wait_for_ready(envd_timeout, envd_poll)
            .await?;
        if let Some(tools) = &self.resources.tools_ublk_device {
            let _ = UblkDeviceManager::global()
                .notify_sandbox_ready(&[tools.canonical_image_config_path()])
                .await;
        }
        if let Some(device) = &self.resources.mem_ublk_device {
            UblkDeviceManager::global()
                .notify_sandbox_ready(&[device.canonical_image_config_path()])
                .await;
        }
        if let Some(runtime) = &self.resources.rootfs_runtime {
            if let Some(source) = &self.driver.common().rootfs_image_config {
                UblkDeviceManager::global()
                    .notify_sandbox_ready(&[&source.image_config_path, &runtime.image_config_path])
                    .await;
            }
        }
        let common = self.driver.common();
        envd_instance
            .init(
                common.env_vars.clone(),
                common.default_workdir.clone(),
                common.default_user.clone(),
            )
            .await?;

        // The snapshot already carries mount state for its existing drives,
        // and init mounts fresh drives except read-only volumes. Only the
        // remaining drives need a guest-side mount.
        if !self.initial_guest_drive_mounts.is_empty() {
            let envd = self
                .envd_instance
                .clone()
                .context("Sandbox is not running")?;
            guest_volumes::mount_initial_guest_drives(
                envd,
                self.initial_guest_drive_mounts.clone(),
            )
            .await?;
        }
        Ok(())
    }

    async fn isolate_windows_network(&self) -> Result<()> {
        if self.driver.guest_kind() != GuestKind::Windows {
            return Ok(());
        }
        if let Some(slot) = self.resources.network_slot.as_ref() {
            slot.isolate_windows_bootstrap().await?;
        }
        Ok(())
    }

    pub async fn resume(&mut self) -> Result<()> {
        // A failed private-pause save also resumes here. Its old RAM device
        // may be absent (fresh boot) or refer to the previous generation.
        self.adopt_resume_memory_plan().await?;
        let isolate = self.driver.guest_kind() == GuestKind::Windows
            && self.driver.will_reconstruct_on_resume();
        if isolate {
            self.isolate_windows_network().await?;
        }
        self.driver.resume_execution().await?;
        if self.driver.take_resumed_reconstruction() {
            self.wait_for_ready().await?;
        }
        Ok(())
    }

    pub(crate) async fn connect_console(&self) -> Result<Option<tokio::net::TcpStream>> {
        if self.driver.guest_kind() != GuestKind::Windows {
            return Ok(None);
        }
        let slot = self
            .resources
            .network_slot
            .as_ref()
            .context("Windows sandbox has no network slot")?;
        let netns = std::fs::File::open(slot.namespace_path())?;
        let (sender, receiver) = tokio::sync::oneshot::channel();
        std::thread::Builder::new()
            .name("aenv-vnc-connect".into())
            .spawn(move || {
                use std::os::fd::AsFd;
                let result = (|| -> std::io::Result<std::net::TcpStream> {
                    nix::sched::setns(netns.as_fd(), nix::sched::CloneFlags::CLONE_NEWNET)
                        .map_err(std::io::Error::from)?;
                    let stream = std::net::TcpStream::connect_timeout(
                        &std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 5920).into(),
                        std::time::Duration::from_secs(2),
                    )?;
                    stream.set_nonblocking(true)?;
                    Ok(stream)
                })();
                let _ = sender.send(result);
            })?;
        Ok(Some(tokio::net::TcpStream::from_std(receiver.await??)?))
    }

    async fn set_volume_freeze(
        &self,
        mount: &Path,
        frozen_device: Option<&str>,
    ) -> Result<ProcessOutput> {
        let envd = self.envd_instance.clone().context("envd is not running")?;
        guest_volumes::set_volume_freeze(envd, mount, frozen_device).await
    }

    async fn sync_writable_volumes(&self) -> Result<()> {
        if self.driver.guest_sync_before_capture()
            && has_writable_persistent_volumes(self.driver.common())
        {
            let envd = self
                .envd_instance
                .clone()
                .context("cannot flush writable volumes because envd is not running")?;
            guest_volumes::sync_writable_volume_filesystems(envd).await?;
        }
        Ok(())
    }

    async fn adopt_resume_memory_plan(&mut self) -> Result<()> {
        let Some(plan) = self.driver.resume_memory_plan() else {
            return Ok(());
        };
        match plan {
            MemoryPlan::Shared {
                image_config_path,
                virtual_size,
                startup_pack,
                read_only_upper,
            } => {
                self.resources
                    .stop_startup_prefetch(self.driver.stop_timeout())
                    .await;
                if let Some(old) = self.resources.mem_ublk_device.take() {
                    old.release().await?;
                }
                let path = self
                    .resources
                    .acquire_shared_mem_device(
                        &image_config_path,
                        virtual_size,
                        startup_pack.as_ref(),
                        read_only_upper,
                        self.driver.stop_timeout(),
                    )
                    .await?;
                self.driver.update_memory_backing_path(Some(path));
                Ok(())
            }
            MemoryPlan::DedicatedRecording { .. } => {
                bail!("parent reconstruction cannot use a dedicated recording memory device")
            }
        }
    }

    /// Capture a snapshot and leave the machine paused.
    pub(crate) async fn capture_snapshot_with_mode(
        &mut self,
        snapshot_id: SnapshotId,
        mode: MemoryCaptureMode,
    ) -> SandboxCaptureResult<Arc<SnapshotHandle>> {
        self.driver.ensure_capture_ready()?;
        let directory = Arc::new(self.snapshot_directory(&snapshot_id).await?);
        self.sync_writable_volumes().await?;
        let mut capture = self
            .driver
            .pause_execution()
            .await
            .map_err(SandboxCaptureError::from)?;

        let capture_result: SandboxCaptureResult<Arc<SnapshotHandle>> = async {
            let memory_source = self
                .resources
                .mem_ublk_device
                .as_ref()
                .map(|device| device.opened_image_config_path().to_path_buf());
            let machine = match self
                .driver
                .capture_snapshot_machine(
                    &mut capture,
                    directory.path(),
                    memory_source.as_deref(),
                    &self.storage_root,
                    mode,
                )
                .await
            {
                Ok(machine) => machine,
                Err(error) => {
                    cleanup_failed_snapshot_dir(directory.path()).await;
                    return Err(error);
                }
            };
            let MachineSnapshot {
                vm_state_path,
                memory,
                stratovirt,
                windows,
                commit,
            } = machine;
            let config = ConfigManager::global_config();
            let memory_encoding =
                OverlaybdCompactOutput::from(&config.effective_snapshot_publish_compression());
            let compute_disk_digest = mode == MemoryCaptureMode::Distributed
                && matches!(memory_encoding, OverlaybdCompactOutput::Raw);
            let (rootfs, attached_drives) = match if let Some(windows) = windows.as_ref() {
                let virtual_size = self
                    .current_rootfs_virtual_size
                    .context("Windows rootfs virtual size is missing")
                    .map_err(SandboxCaptureError::from)?;
                self.snapshot_extra_drives(directory.path(), compute_disk_digest)
                    .await
                    .map(|drives| {
                        (
                            SnapshotImageArtifacts {
                                image_config_path: windows.disk.path.clone(),
                                layers: crate::layer::LayerChain::default(),
                                virtual_size,
                            },
                            drives,
                        )
                    })
            } else {
                self.capture_disks_for_snapshot(directory.path(), compute_disk_digest)
                    .await
            } {
                Ok(result) => result,
                Err(error) => {
                    cleanup_failed_snapshot_dir(directory.path()).await;
                    return Err(SandboxCaptureError::from(error));
                }
            };
            let identity = self.driver.manifest_identity();
            let manifest = SnapshotRuntimeManifest {
                backend: identity.backend.to_string(),
                stratovirt,
                windows,
                vm_state_path,
                memory,
                rootfs,
                attached_drives,
                volume_drive_slots: identity.volume_drive_slots,
                physical_extra_drive_count: identity.physical_extra_drive_count,
                memory_startup_pack: None,
            };
            let source = self.resources.source_snapshot.clone();
            let work_dir = Arc::clone(&self.work_dir);
            let capture_directory = Arc::clone(&directory);
            let snapshot_id_for_handle = snapshot_id.clone();
            let snapshot = tokio::task::spawn_blocking(move || {
                let _source = (source, work_dir);
                let mut manifest = manifest;
                finish_snapshot(&mut manifest, capture_directory.path())?;
                Ok::<_, anyhow::Error>(Arc::new(SnapshotHandle::new(
                    snapshot_id_for_handle,
                    manifest,
                    capture_directory,
                )))
            })
            .await
            .context("finish snapshot task failed")??;

            self.driver
                .commit_snapshot_capture(
                    snapshot.runtime_manifest(),
                    directory.path(),
                    &self.storage_root,
                    memory_source.as_deref(),
                    commit,
                )
                .await
                .map_err(SandboxCaptureError::from)?;

            if mode == MemoryCaptureMode::Distributed {
                let policy = self.current_network_policy.clone();
                let extension = self.current_custom_extension_params.clone();
                if let Some(recording) = self.driver.startup_recording(
                    snapshot.runtime_manifest(),
                    directory.path().to_path_buf(),
                    policy,
                    extension,
                ) {
                    snapshot.set_startup_recording(StartupRecording::spawn_with_capture_lease(
                        recording,
                        Arc::clone(&directory),
                    ));
                }
            }
            Ok(snapshot)
        }
        .await;

        match capture_result {
            Ok(snapshot) => Ok(snapshot),
            Err(error) => Err(self.recover_capture(error).await),
        }
    }

    async fn recover_capture(&mut self, error: SandboxCaptureError) -> SandboxCaptureError {
        if error.is_terminal() {
            return error;
        }
        if let Err(adopt_error) = self.adopt_resume_memory_plan().await {
            return SandboxCaptureError::terminal(anyhow::anyhow!(
                "capture failed: {error}; prepare parent reconstruction memory failed: {adopt_error:#}"
            ));
        }
        let isolate = self.driver.guest_kind() == GuestKind::Windows
            && self.driver.will_reconstruct_on_resume();
        if isolate {
            if let Err(isolate_error) = self.isolate_windows_network().await {
                return SandboxCaptureError::terminal(anyhow::anyhow!(
                    "capture failed: {error}; isolate Windows network failed: {isolate_error:#}"
                ));
            }
        }
        let error = self.driver.recover_capture(error).await;
        if !error.is_terminal() && self.driver.take_resumed_reconstruction() {
            if let Err(wait_error) = self.wait_for_ready().await {
                return SandboxCaptureError::terminal(anyhow::anyhow!(
                    "capture failed: {error}; reconstructed parent failed readiness: {wait_error:#}"
                ));
            }
        }
        error
    }

    async fn capture_cold_snapshot(
        &mut self,
        snapshot_id: SnapshotId,
    ) -> SandboxCaptureResult<Arc<SnapshotHandle>> {
        if !self.driver.supports_cold_snapshot() {
            return Err(SandboxCaptureError::recoverable(anyhow::anyhow!(
                "cold disk snapshots are not supported by this driver"
            )));
        }
        match self.capture_cold_snapshot_inner(snapshot_id).await {
            // A failure before shutdown leaves the original guest running.
            Err(error) if self.driver.will_reconstruct_on_resume() => {
                Err(self.recover_capture(error).await)
            }
            result => result,
        }
    }

    async fn capture_cold_snapshot_inner(
        &mut self,
        snapshot_id: SnapshotId,
    ) -> SandboxCaptureResult<Arc<SnapshotHandle>> {
        self.driver.ensure_capture_ready()?;
        let directory = Arc::new(
            self.snapshot_directory(&snapshot_id)
                .await
                .map_err(SandboxCaptureError::from)?,
        );
        self.driver
            .prepare_volume_capture(self.envd_instance.as_ref())
            .await
            .map_err(SandboxCaptureError::terminal)?;
        let machine = match self
            .driver
            .capture_cold_snapshot_machine(directory.path(), &self.storage_root)
            .await
        {
            Ok(machine) => machine,
            Err(error) => {
                cleanup_failed_snapshot_dir(directory.path()).await;
                return Err(error);
            }
        };
        let config = ConfigManager::global_config();
        let memory_encoding =
            OverlaybdCompactOutput::from(&config.effective_snapshot_publish_compression());
        let compute_disk_digest = matches!(memory_encoding, OverlaybdCompactOutput::Raw);
        let (rootfs, attached_drives) = match if let Some(windows) = machine.windows.as_ref() {
            let virtual_size = self
                .current_rootfs_virtual_size
                .context("Windows rootfs virtual size is missing")
                .map_err(SandboxCaptureError::from)?;
            self.snapshot_extra_drives(directory.path(), compute_disk_digest)
                .await
                .map(|drives| {
                    (
                        SnapshotImageArtifacts {
                            image_config_path: windows.disk.path.clone(),
                            layers: crate::layer::LayerChain::default(),
                            virtual_size,
                        },
                        drives,
                    )
                })
        } else {
            self.capture_disks_for_snapshot(directory.path(), compute_disk_digest)
                .await
        } {
            Ok(result) => result,
            Err(error) => {
                cleanup_failed_snapshot_dir(directory.path()).await;
                return Err(SandboxCaptureError::from(error));
            }
        };
        let identity = self.driver.manifest_identity();
        let mut manifest = SnapshotRuntimeManifest {
            backend: identity.backend.to_string(),
            stratovirt: machine.stratovirt,
            windows: machine.windows,
            vm_state_path: PathBuf::new(),
            memory: SnapshotImageArtifacts {
                image_config_path: PathBuf::new(),
                layers: crate::layer::LayerChain::default(),
                virtual_size: 0,
            },
            rootfs,
            attached_drives,
            volume_drive_slots: identity.volume_drive_slots,
            physical_extra_drive_count: identity.physical_extra_drive_count,
            memory_startup_pack: None,
        };
        let capture_directory = Arc::clone(&directory);
        let snapshot_id_for_handle = snapshot_id.clone();
        let source = self.resources.source_snapshot.clone();
        let work_dir = Arc::clone(&self.work_dir);
        let snapshot = tokio::task::spawn_blocking(move || {
            let _source = (source, work_dir);
            finish_snapshot(&mut manifest, capture_directory.path())?;
            Ok::<_, anyhow::Error>(Arc::new(SnapshotHandle::new(
                snapshot_id_for_handle,
                manifest,
                capture_directory,
            )))
        })
        .await
        .context("finish cold snapshot task failed")
        .map_err(SandboxCaptureError::from)?
        .map_err(SandboxCaptureError::from)?;
        self.driver
            .commit_snapshot_capture(
                snapshot.runtime_manifest(),
                directory.path(),
                &self.storage_root,
                None,
                machine.commit,
            )
            .await
            .map_err(SandboxCaptureError::from)?;
        self.resume().await.map_err(SandboxCaptureError::terminal)?;
        Ok(snapshot)
    }

    async fn snapshot_directory(&self, id: &SnapshotId) -> Result<TempDir> {
        #[cfg(test)]
        if self.test_host {
            return Ok(tempfile::tempdir()?);
        }
        create_snapshot_dir(id).await
    }

    async fn capture_disks_for_snapshot(
        &mut self,
        snapshot_dir: &Path,
        compute_digest: bool,
    ) -> Result<(SnapshotImageArtifacts, Vec<SnapshotAttachedDriveArtifacts>)> {
        #[cfg(test)]
        if self.test_host {
            return Ok((tests::fake_image(snapshot_dir, "rootfs")?, Vec::new()));
        }
        let roots = canonicalized_runtime_owned_roots();
        let rootfs = capture_disk_snapshot(
            self.resources
                .rootfs_runtime
                .as_mut()
                .context("snapshot rootfs device")?,
            &snapshot_dir.join("rootfs"),
            "rootfs",
            roots,
            compute_digest,
        )
        .await
        .context("snapshot overlaybd runtime state to persistent dir")?;
        let attached_drives = self
            .snapshot_extra_drives(snapshot_dir, compute_digest)
            .await?;
        Ok((rootfs, attached_drives))
    }

    async fn snapshot_extra_drives(
        &mut self,
        snapshot_dir: &Path,
        compute_digest: bool,
    ) -> Result<Vec<SnapshotAttachedDriveArtifacts>> {
        let extra_drives = self.driver.common().extra_drives.clone();
        if extra_drives.len() != self.resources.extra_drive_runtimes.len() {
            bail!(
                "extra drive bookkeeping mismatch: {} configured drives but {} prepared devices",
                extra_drives.len(),
                self.resources.extra_drive_runtimes.len()
            );
        }
        let captures = extra_drives
            .iter()
            .cloned()
            .zip(self.resources.extra_drive_runtimes.iter_mut())
            .enumerate()
            .map(|(index, (drive, runtime))| async move {
                let output_dir = drive.snapshot_output_dir().map_or_else(
                    || snapshot_dir.join("drives").join(drive.drive_id()),
                    PathBuf::from,
                );
                let mut image = capture_disk_snapshot(
                    runtime,
                    &output_dir,
                    "drive",
                    canonicalized_runtime_owned_roots(),
                    compute_digest,
                )
                .await
                .with_context(|| format!("snapshot extra drive '{}'", drive.drive_id()))?;
                if drive.is_volume() {
                    image.layers.finalize_retained_config(
                        &image.image_config_path,
                        &output_dir,
                        attach_local_layer_locations,
                    )?;
                    return Ok::<_, anyhow::Error>((index, None));
                }
                Ok((
                    index,
                    Some(SnapshotAttachedDriveArtifacts {
                        drive_id: drive.drive_id().to_string(),
                        read_only: drive.read_only(),
                        mount_path: drive.mount_path().to_path_buf(),
                        sub_path: drive.sub_path().map(Path::to_path_buf),
                        image_config_path: image.image_config_path,
                        layers: image.layers,
                        virtual_size: image.virtual_size,
                    }),
                ))
            })
            .collect::<Vec<_>>();
        let snapped = stream::iter(captures)
            .buffer_unordered(SNAPSHOT_DRIVE_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
        Ok(finish_drive_capture(snapped)?
            .into_iter()
            .flatten()
            .collect())
    }

    async fn snapshot_persistent_volume_drives(&mut self) -> Result<()> {
        let extra_drives = self.driver.common().extra_drives.clone();
        anyhow::ensure!(
            extra_drives.len() == self.resources.extra_drive_runtimes.len(),
            "extra drive bookkeeping mismatch: {} configured drives but {} prepared devices",
            extra_drives.len(),
            self.resources.extra_drive_runtimes.len()
        );
        for (drive, runtime) in extra_drives
            .iter()
            .zip(self.resources.extra_drive_runtimes.iter_mut())
        {
            let Some(output_dir) = drive.snapshot_output_dir() else {
                continue;
            };
            if drive.read_only() {
                continue;
            }
            let mut capture = capture_disk_snapshot(
                runtime,
                output_dir,
                "volume",
                canonicalized_runtime_owned_roots(),
                true,
            )
            .await
            .with_context(|| format!("snapshot persistent volume '{}'", drive.drive_id()))?;
            capture.layers.finalize_retained_config(
                &capture.image_config_path,
                output_dir,
                attach_local_layer_locations,
            )?;
        }
        Ok(())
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

    async fn stop_detaching_teardown(&mut self) -> Result<()> {
        debug!("stopping sandbox");
        let timeout = self.driver.stop_timeout();
        self.resources.cancel_startup_prefetch();
        let outcome = self.driver.stop_machine(timeout).await?;
        if let Some(envd) = self.envd_instance.take() {
            envd.invalidate();
        }
        self.frozen_volume_mounts.clear();
        match outcome {
            StopOutcome::Stopped => {
                self.resources.release(timeout).await?;
                self.driver.drain_capture_resources().await?;
                debug!("sandbox stopped");
                Ok(())
            }
            StopOutcome::KilledPaused => {
                // On failure keep the killed process and devices here, so a
                // retried stop waits for exit and releases them through the
                // normal path.
                self.resources.release_before_process_reap(timeout).await?;
                let reaper = self.driver.take_reaper()?;
                let resources = std::mem::take(&mut self.resources);
                self.teardown_task = self.spawn_teardown_with(reaper, resources);
                debug!("paused sandbox detached for teardown");
                Ok(())
            }
        }
    }

    /// Stop the sandbox and release all associated resources.
    pub async fn stop(&mut self) -> Result<()> {
        let result = self.stop_detaching_teardown().await;
        match self.teardown_task.take() {
            Some(teardown) => result.and(teardown.await.context("join sandbox teardown")),
            None => result,
        }
    }

    /// Finish cleanup before releasing the last owner.
    pub async fn stop_and_wait(mut self) -> Result<()> {
        let result = self.stop().await;
        if let Some(cleanup) = self.teardown_task.take().or_else(|| self.spawn_teardown()) {
            return result.and(cleanup.await.context("join sandbox teardown"));
        }
        result
    }

    fn spawn_teardown(&mut self) -> Option<tokio::task::JoinHandle<()>> {
        if let Err(error) = self.driver.kill_for_drop() {
            fatal_exit(&format!("kill sandbox during drop: {error:#}"));
        }
        let reaper = match self.driver.take_reaper() {
            Ok(reaper) => reaper,
            Err(error) => fatal_exit(&format!("prepare sandbox teardown: {error:#}")),
        };
        let resources = std::mem::take(&mut self.resources);
        self.spawn_teardown_with(reaper, resources)
    }

    fn spawn_teardown_with(
        &mut self,
        reaper: Option<futures::future::BoxFuture<'static, Result<()>>>,
        resources: SandboxResources,
    ) -> Option<tokio::task::JoinHandle<()>> {
        if let Some(envd) = self.envd_instance.as_ref() {
            envd.invalidate();
        }
        if reaper.is_none() && resources_is_empty(&resources) {
            return None;
        }
        resources.cancel_startup_prefetch();
        let mut retained = abort_on_drop(
            (reaper, resources, Arc::clone(&self.work_dir)),
            "sandbox teardown was cancelled",
        );
        let runtime = tokio::runtime::Handle::try_current()
            .unwrap_or_else(|_| fatal_exit("runtime unavailable for sandbox teardown"));
        let timeout = self.driver.stop_timeout();
        Some(runtime.spawn(async move {
            if let Some(reaper) = retained.0.take() {
                reaper.await.unwrap_or_else(|error| {
                    fatal_exit(&format!(
                        "sandbox process reap failed during teardown: {error:#}"
                    ))
                });
            }
            retained.1.release(timeout).await.unwrap_or_else(|error| {
                fatal_exit(&format!("sandbox device teardown failed: {error:#}"))
            });
            drop(retained.complete());
        }))
    }
}

fn resources_is_empty(resources: &SandboxResources) -> bool {
    resources.rootfs_runtime.is_none()
        && resources.mem_ublk_device.is_none()
        && resources.mem_dedicated_device.is_none()
        && resources.tools_ublk_device.is_none()
        && resources.extra_drive_runtimes.is_empty()
        && resources.network_slot.is_none()
        && resources.dhcp_child.is_none()
        && resources.startup_prefetch_task.is_none()
        && resources.custom_extension_hook_guard.is_none()
}

pub(crate) fn has_writable_persistent_volumes(common: &SandboxCommonConfig) -> bool {
    common
        .extra_drives
        .iter()
        .any(|drive| !drive.read_only() && drive.snapshot_output_dir().is_some())
}

pub(crate) async fn cleanup_failed_snapshot_dir(path: &Path) {
    match tokio::fs::remove_dir_all(path).await {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            warn!(
                snapshot_dir = %path.display(),
                error = %err,
                "failed to clean up incomplete snapshot directory"
            );
        }
    }
}

// Either branch can irreversibly change storage. A simultaneous retryable
// failure must never cause the engine to resume such a machine.
fn combine_pause_results<M, D>(
    machine: SandboxCaptureResult<M>,
    disks: Result<D>,
) -> SandboxCaptureResult<(M, D)> {
    match (machine, disks.map_err(SandboxCaptureError::from)) {
        (_, Err(error @ SandboxCaptureError::Terminal(_))) => Err(error),
        (machine, disks) => Ok((machine?, disks?)),
    }
}

async fn capture_pause_disks(
    resources: &mut SandboxResources,
    common: &SandboxCommonConfig,
    rootfs_virtual_size: u64,
) -> Result<PausedDisksCapture> {
    let source = common
        .rootfs_image_config
        .as_ref()
        .context("running rootfs image config")?;
    if let Some(runtime) = resources.rootfs_runtime.as_ref() {
        if !source.read_only {
            UblkDeviceManager::global()
                .flush_for_checkpoint(&runtime.device)
                .await?;
        }
    }
    let extra_drives = common.extra_drives.clone();
    if extra_drives.len() != resources.extra_drive_runtimes.len() {
        bail!(
            "extra drive bookkeeping mismatch: {} configured drives but {} prepared devices",
            extra_drives.len(),
            resources.extra_drive_runtimes.len()
        );
    }
    let captures = extra_drives
        .iter()
        .cloned()
        .zip(resources.extra_drive_runtimes.iter_mut())
        .enumerate()
        .map(|(index, (drive, runtime))| async move {
            if !drive.read_only() {
                if let Some(output_dir) = drive.snapshot_output_dir() {
                    let mut capture = capture_disk_snapshot(
                        runtime,
                        output_dir,
                        "volume",
                        canonicalized_runtime_owned_roots(),
                        true,
                    )
                    .await
                    .with_context(|| {
                        format!("snapshot persistent volume '{}'", drive.drive_id())
                    })?;
                    capture.layers.finalize_retained_config(
                        &capture.image_config_path,
                        output_dir,
                        attach_local_layer_locations,
                    )?;
                    return Ok((
                        index,
                        drive
                            .clone()
                            .with_image_config_path(capture.image_config_path)
                            .with_layers(capture.layers)
                            .try_with_virtual_size(capture.virtual_size)?,
                    ));
                }
                UblkDeviceManager::global()
                    .flush_for_checkpoint(&runtime.device)
                    .await?;
            }
            let path = runtime.image_config_path.clone();
            Ok((
                index,
                drive
                    .clone()
                    .with_image_config_path(path)
                    .with_layers(runtime.layers.clone())
                    .try_with_virtual_size(runtime.actual_virtual_size)?,
            ))
        })
        .collect::<Vec<_>>();
    let results = stream::iter(captures)
        .buffer_unordered(SNAPSHOT_DRIVE_CONCURRENCY)
        .collect::<Vec<_>>()
        .await;
    let rootfs = if let Some(runtime) = resources.rootfs_runtime.as_ref() {
        OverlaybdConfig {
            image_config_path: runtime.image_config_path.clone(),
            read_only: source.read_only,
            runtime_upper_mode: source.runtime_upper_mode,
            layers: Some(runtime.layers.clone()),
        }
    } else {
        OverlaybdConfig {
            image_config_path: source.image_config_path.clone(),
            read_only: true,
            runtime_upper_mode: source.runtime_upper_mode,
            layers: None,
        }
    };
    Ok(PausedDisksCapture {
        rootfs,
        rootfs_virtual_size,
        extra_drives: finish_drive_capture(results)?,
    })
}

pub(crate) fn finish_drive_capture<T>(results: Vec<Result<(usize, T)>>) -> Result<Vec<T>> {
    let mut drives = Vec::with_capacity(results.len());
    let mut failure = None;
    for result in results {
        match result {
            Ok(drive) => drives.push(drive),
            Err(error) => {
                // Completion order must not let a recoverable error hide a
                // different drive's irreversible mutation.
                if failure.is_none()
                    || error
                        .downcast_ref::<SandboxCaptureError>()
                        .is_some_and(SandboxCaptureError::is_terminal)
                {
                    failure = Some(error);
                }
            }
        }
    }
    if let Some(error) = failure {
        return Err(error);
    }
    drives.sort_by_key(|(index, _)| *index);
    Ok(drives.into_iter().map(|(_, drive)| drive).collect())
}

#[async_trait]
impl<D: VmmDriver> SandboxBackend for Sandbox<D> {
    fn envd(&self) -> Option<Arc<dyn EnvdApi>> {
        let envd = self.envd_instance.clone()?;
        Some(Arc::new(envd))
    }

    async fn start(&mut self) -> Result<()> {
        Sandbox::start(self).await
    }

    async fn start_nowait(&mut self) -> Result<()> {
        Sandbox::start_nowait(self).await
    }

    async fn wait_for_ready(&mut self) -> Result<()> {
        Sandbox::wait_for_ready(self).await
    }

    fn consumed_paused_state(&self) -> bool {
        self.paused_state_consumed
    }

    async fn pause(&mut self) -> SandboxCaptureResult<Arc<dyn PausedSandboxState>> {
        self.driver.ensure_capture_ready()?;
        self.sync_writable_volumes().await?;
        let capture = self
            .driver
            .pause_execution()
            .await
            .map_err(SandboxCaptureError::from)?;
        self.resources.cancel_startup_prefetch();

        let capture_result: SandboxCaptureResult<Arc<dyn PausedSandboxState>> = async {
            let size = self
                .current_rootfs_virtual_size
                .context("running rootfs size")?;
            let storage_root = self.storage_root.clone();
            let precapture = self.driver.precapture_pause(&storage_root).await?;
            let common = self.driver.common().clone();
            let memory_source = self
                .resources
                .mem_ublk_device
                .as_ref()
                .map(|device| device.opened_image_config_path().to_path_buf());
            let policy = self.current_network_policy.clone();
            let extension = self.current_custom_extension_params.clone();
            let driver = &mut self.driver;
            let resources = &mut self.resources;
            let (machine_result, disks_result) = tokio::join!(
                driver.capture_paused_machine(
                    capture,
                    &storage_root,
                    memory_source.as_deref(),
                    precapture,
                ),
                capture_pause_disks(resources, &common, size),
            );
            let (machine, disks) = combine_pause_results(machine_result, disks_result)?;
            Ok(driver.build_paused_state(machine, disks, policy, extension))
        }
        .await;

        match capture_result {
            Ok(state) => {
                self.driver.finish_pause();
                Ok(state)
            }
            Err(error) => Err(self.recover_capture(error).await),
        }
    }

    async fn resume(&mut self) -> Result<()> {
        Sandbox::resume(self).await
    }

    async fn snapshot(
        &mut self,
        snapshot_id: SnapshotId,
        placement: SnapshotPlacement,
    ) -> SandboxCaptureResult<Arc<SnapshotHandle>> {
        let compression = ConfigManager::global_config().effective_snapshot_publish_compression();
        let mode = MemoryCaptureMode::for_snapshot(placement, &compression);
        let snapshot = self.capture_snapshot_with_mode(snapshot_id, mode).await?;
        self.resume().await.map_err(SandboxCaptureError::terminal)?;
        Ok(snapshot)
    }

    async fn disk_snapshot(
        &mut self,
        snapshot_id: SnapshotId,
    ) -> SandboxCaptureResult<Arc<SnapshotHandle>> {
        self.capture_cold_snapshot(snapshot_id).await
    }

    async fn fork(
        &mut self,
        specs: SandboxForkSpecs<'_>,
    ) -> SandboxCaptureResult<Vec<SandboxForkResult>> {
        // The capture seals writable volumes into their backings with memory.
        let snapshot = self
            .capture_snapshot_with_mode(SnapshotId::generate(), MemoryCaptureMode::Sparse)
            .await?;
        // Even a failed child plan must leave the parent running.
        self.resume().await.map_err(SandboxCaptureError::terminal)?;
        let context = self.driver.prepare_fork_context(
            snapshot.runtime_manifest(),
            self.current_network_policy.clone(),
            self.current_custom_extension_params.clone(),
        )?;

        let spec = specs.await.map_err(SandboxCaptureError::recoverable)?;
        let children = spec
            .iter()
            .map(|child| {
                self.driver
                    .build_fork_child(&context, child, &snapshot)
                    .context("build forked sandbox")
            })
            .collect::<Vec<_>>();

        let start_results = futures::future::join_all(children.into_iter().map(|child| async move {
            let mut child = child?;
            match child.start().await {
                Ok(()) => Ok(child),
                Err(err) => {
                    if let Err(stop_err) = child.stop().await {
                        warn!(error = ?stop_err, "failed to stop fork child after start failure");
                    }
                    Err(err.context("start forked sandbox"))
                }
            }
        }))
        .await;
        Ok(start_results)
    }

    async fn stop(&mut self) -> Result<()> {
        Sandbox::stop(self).await
    }

    async fn stop_detached(&mut self) -> (Result<()>, Option<tokio::task::JoinHandle<()>>) {
        let result = self.stop_detaching_teardown().await;
        (result, self.teardown_task.take())
    }

    async fn freeze_and_snapshot_volumes(&mut self) -> SandboxCaptureResult<()> {
        let started = std::time::Instant::now();
        if self.driver.guest_kind() == GuestKind::Windows {
            self.driver
                .prepare_volume_capture(self.envd_instance.as_ref())
                .await
                .map_err(SandboxCaptureError::terminal)?;
            self.snapshot_persistent_volume_drives()
                .await
                .map_err(SandboxCaptureError::terminal)?;
            debug!(
                elapsed_ms = started.elapsed().as_millis() as u64,
                "Windows volume filesystems shut down and sealed"
            );
            return Ok(());
        }
        let result = async {
            let mounts = self
                .driver
                .common()
                .extra_drives
                .iter()
                .filter(|drive| !drive.read_only() && drive.snapshot_output_dir().is_some())
                .map(|drive| drive.mount_path().to_path_buf())
                .collect::<Vec<_>>();
            for mount in mounts {
                // An RPC failure leaves the ioctl's outcome unknown, so the VM
                // cannot safely be returned to service in that case.
                // Record the mount before awaiting so cancellation leaves a
                // thaw obligation on the owned sandbox handle.
                self.frozen_volume_mounts
                    .push((mount.clone(), String::new()));
                let output = self
                    .set_volume_freeze(&mount, None)
                    .await
                    .map_err(SandboxCaptureError::terminal)?;
                if output.exit_code != 0 {
                    self.frozen_volume_mounts.pop();
                    anyhow::bail!(
                        "freeze volume {} failed: {}",
                        mount.display(),
                        output.stderr.trim()
                    );
                }
                self.frozen_volume_mounts.last_mut().unwrap().1 = output.stdout.trim().to_owned();
            }
            self.snapshot_persistent_volume_drives().await?;
            Ok::<(), anyhow::Error>(())
        }
        .await;
        if let Err(error) = result {
            let error = SandboxCaptureError::from(error);
            if !error.is_terminal() {
                self.thaw_volumes().await.map_err(|thaw_error| {
                    SandboxCaptureError::terminal(anyhow::anyhow!(
                        "volume capture failed: {error}; thaw failed: {thaw_error:#}"
                    ))
                })?;
            }
            return Err(error);
        }
        debug!(
            elapsed_ms = started.elapsed().as_millis() as u64,
            "volume filesystems frozen and sealed"
        );
        Ok(())
    }

    async fn thaw_volumes(&mut self) -> Result<()> {
        if self.driver.guest_kind() == GuestKind::Windows {
            anyhow::bail!("Windows has already shut down to persist its NTFS volume writes");
        }
        while let Some((mount, device)) = self.frozen_volume_mounts.last().cloned() {
            let output = self.set_volume_freeze(&mount, Some(&device)).await?;
            anyhow::ensure!(
                output.exit_code == 0,
                "thaw {} failed: {}",
                mount.display(),
                output.stderr
            );
            self.frozen_volume_mounts.pop();
        }
        Ok(())
    }

    fn host_interaction_ip(&self) -> Option<std::net::Ipv4Addr> {
        self.resources
            .network_slot
            .as_ref()
            .map(|slot| slot.host_interaction_ip)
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
        let common = self.driver.common();
        // File-backed system disks are not OverlayBD image configurations.
        let paths = if self.driver.rootfs_is_runtime_device() {
            crate::sandbox::config::rootfs_and_extra_drive_image_config_paths(common)
        } else {
            crate::sandbox::config::extra_drive_image_config_paths(common)
        };
        RuntimeArtifactSet::from_overlaybd_image_configs(paths)
    }

    async fn connect_console(&mut self) -> Result<Option<tokio::net::TcpStream>> {
        Sandbox::connect_console(self).await
    }

    async fn update_network_policy(&mut self, policy: Option<SandboxNetworkPolicy>) -> Result<()> {
        if let Some(slot) = self.resources.network_slot.as_mut() {
            slot.set_egress_policy(policy.as_ref())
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

#[async_trait(?Send)]
impl<D: VmmDriver> SandboxExecutor for Sandbox<D> {
    fn executor(&self) -> Result<Executor> {
        let envd = self
            .envd_instance
            .as_ref()
            .context("Sandbox is not running")?;
        Ok(Executor::new(envd.clone()))
    }
}

impl<D: VmmDriver> Drop for Sandbox<D> {
    fn drop(&mut self) {
        drop(self.spawn_teardown());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sandbox::driver::{
        AcquiredMachine, LaunchKind, MachineInput, MachineSnapshot, ManifestIdentity, MemoryPlan,
        PausedDisksCapture, PausedMachineCapture, RootfsPlan, RootfsRuntimeMode, StopOutcome,
        VmmDriver,
    };
    use crate::sandbox::extra_drive::ExtraDrivePrepareMode;
    use crate::sandbox::{OverlaybdConfig, PausedSandboxState, SandboxBackend, SandboxForkSpec};
    use crate::snapshot::{SnapshotId, SnapshotImageArtifacts, SnapshotPlacement};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;
    use std::time::Duration;

    #[derive(Default)]
    struct FakeStats {
        acquired: AtomicUsize,
        released: AtomicUsize,
        live: AtomicUsize,
    }

    pub(super) fn fake_image(dir: &Path, name: &str) -> Result<SnapshotImageArtifacts> {
        let path = dir.join(name);
        std::fs::write(&path, [0u8; 4096])?;
        let layer = overlaybd::layer::LayerFile::sealed_sparse(path, uuid::Uuid::new_v4());
        Ok(SnapshotImageArtifacts {
            image_config_path: dir.join(format!("{name}.json")),
            layers: crate::layer::LayerChain::from(vec![crate::layer::LayerSource::File(layer)]),
            virtual_size: 4096,
        })
    }

    struct FakeDriver {
        common: SandboxCommonConfig,
        events: Arc<Mutex<Vec<&'static str>>>,
        stats: Arc<FakeStats>,
        kind: LaunchKind,
        fail_rootfs_plan: bool,
        fail_activate: bool,
        file_rootfs: bool,
    }

    impl FakeDriver {
        fn new(events: Arc<Mutex<Vec<&'static str>>>) -> Self {
            Self::new_with(events, LaunchKind::Fresh, Arc::new(FakeStats::default()))
        }

        fn new_with(
            events: Arc<Mutex<Vec<&'static str>>>,
            kind: LaunchKind,
            stats: Arc<FakeStats>,
        ) -> Self {
            Self {
                common: SandboxCommonConfig::new("fake".into()),
                events,
                stats,
                kind,
                fail_rootfs_plan: false,
                fail_activate: false,
                file_rootfs: false,
            }
        }

        fn record(&self, event: &'static str) {
            self.events.lock().unwrap().push(event);
        }
    }

    #[async_trait]
    impl VmmDriver for FakeDriver {
        type Capture = ();
        type SnapshotCommit = ();
        type Precapture = ();
        type ForkContext = ();

        fn launch_kind(&self) -> LaunchKind {
            self.kind
        }
        fn rootfs_is_runtime_device(&self) -> bool {
            !self.file_rootfs
        }
        fn common(&self) -> &SandboxCommonConfig {
            &self.common
        }
        fn validate(&self) -> Result<()> {
            Ok(())
        }
        fn allocate_workspace(&mut self) -> Result<Arc<TempDir>> {
            Ok(Arc::new(tempfile::tempdir()?))
        }
        fn rootfs_plan(&self) -> Result<RootfsPlan> {
            if self.fail_rootfs_plan {
                bail!("fake rootfs plan failure");
            }
            Ok(RootfsPlan {
                image_config: OverlaybdConfig {
                    image_config_path: PathBuf::from("fake-rootfs.json"),
                    read_only: false,
                    runtime_upper_mode: overlaybd::config::UpperMode::LogStructured,
                    layers: None,
                },
                requested_virtual_size: None,
                known_source_virtual_size: None,
                allow_shrink: false,
                mode: RootfsRuntimeMode::Fresh,
            })
        }
        fn extra_drive_prepare_mode(
            &self,
            _index: usize,
            _drive: &ExtraDrive,
            _is_new: bool,
        ) -> Result<ExtraDrivePrepareMode> {
            Ok(ExtraDrivePrepareMode::Fresh {
                allow_shrink: false,
            })
        }
        fn memory_plan(&self) -> Option<MemoryPlan> {
            None
        }
        fn manifest_identity(&self) -> ManifestIdentity {
            ManifestIdentity {
                backend: "fake",
                physical_extra_drive_count: 0,
                volume_drive_slots: 0,
            }
        }
        fn envd_timeouts(&self) -> (Duration, Duration) {
            (Duration::from_millis(1), Duration::from_millis(1))
        }
        fn stop_timeout(&self) -> Duration {
            Duration::from_millis(1)
        }
        async fn acquire(&mut self) -> Result<AcquiredMachine> {
            self.record("acquire");
            self.stats.acquired.fetch_add(1, Ordering::SeqCst);
            self.stats.live.fetch_add(1, Ordering::SeqCst);
            Ok(AcquiredMachine {
                workspace: None,
                network_slot: None,
            })
        }
        fn bind_tools_drive(&self, _workspace: &Path, _tools: &Path) -> Result<()> {
            Ok(())
        }
        async fn prepare_and_activate(&mut self, _input: MachineInput) -> Result<()> {
            if self.fail_activate {
                bail!("fake activation failure");
            }
            self.record("activate");
            Ok(())
        }
        async fn pause_execution(&mut self) -> Result<Self::Capture> {
            self.record("pause");
            Ok(())
        }
        async fn capture_snapshot_machine(
            &mut self,
            _capture: &mut Self::Capture,
            snapshot_dir: &Path,
            _memory_source: Option<&Path>,
            _storage_root: &Path,
            _mode: MemoryCaptureMode,
        ) -> SandboxCaptureResult<MachineSnapshot<Self::SnapshotCommit>> {
            self.record("capture");
            let vm_state_path = snapshot_dir.join("vm_state.bin");
            std::fs::write(&vm_state_path, b"fake").context("write fake machine state")?;
            Ok(MachineSnapshot {
                vm_state_path,
                memory: fake_image(snapshot_dir, "memory")?,
                stratovirt: None,
                windows: None,
                commit: (),
            })
        }
        async fn capture_paused_machine(
            &mut self,
            _capture: Self::Capture,
            _storage_root: &Path,
            _memory_source: Option<&Path>,
            _precapture: Option<Self::Precapture>,
        ) -> SandboxCaptureResult<PausedMachineCapture> {
            Err(SandboxCaptureError::recoverable(anyhow::anyhow!(
                "unused pause capture"
            )))
        }
        async fn recover_capture(&mut self, error: SandboxCaptureError) -> SandboxCaptureError {
            self.record("recover");
            error
        }
        async fn resume_execution(&mut self) -> Result<()> {
            self.record("resume");
            Ok(())
        }
        async fn commit_snapshot_capture(
            &mut self,
            manifest: &SnapshotRuntimeManifest,
            _snapshot_dir: &Path,
            _storage_root: &Path,
            _live_memory_config: Option<&Path>,
            _commit: Self::SnapshotCommit,
        ) -> Result<()> {
            assert!(manifest.memory.image_config_path.is_file());
            assert!(manifest.rootfs.image_config_path.is_file());
            self.record("commit");
            Ok(())
        }
        fn build_paused_state(
            &self,
            _machine: PausedMachineCapture,
            _disks: PausedDisksCapture,
            _policy: Option<SandboxNetworkPolicy>,
            _extension: Option<CustomExtensionParams>,
        ) -> Arc<dyn PausedSandboxState> {
            unimplemented!("fake driver does not encode paused state")
        }
        fn prepare_fork_context(
            &self,
            _manifest: &SnapshotRuntimeManifest,
            _policy: Option<SandboxNetworkPolicy>,
            _extension: Option<CustomExtensionParams>,
        ) -> Result<Self::ForkContext> {
            self.record("fork plan");
            bail!("fake fork planning failure")
        }
        fn build_fork_child(
            &self,
            _context: &Self::ForkContext,
            _spec: &SandboxForkSpec,
            _capture: &Arc<SnapshotHandle>,
        ) -> Result<Box<dyn SandboxBackend>> {
            bail!("fake driver has no fork children")
        }
        fn startup_recording(
            &self,
            _manifest: &SnapshotRuntimeManifest,
            _snapshot_dir: PathBuf,
            _policy: Option<SandboxNetworkPolicy>,
            _extension: Option<CustomExtensionParams>,
        ) -> Option<futures::future::BoxFuture<'static, Option<PathBuf>>> {
            None
        }
        async fn stop_machine(&mut self, _timeout: Duration) -> Result<StopOutcome> {
            self.record("stop");
            let live = self.stats.live.swap(0, Ordering::SeqCst);
            if live > 0 {
                self.stats.released.fetch_add(live, Ordering::SeqCst);
            }
            Ok(StopOutcome::Stopped)
        }
        fn kill_for_drop(&mut self) -> Result<()> {
            Ok(())
        }
        fn take_reaper(
            &mut self,
        ) -> Result<Option<futures::future::BoxFuture<'static, Result<()>>>> {
            Ok(None)
        }
    }

    #[test]
    fn vmm_refactor_terminal_pause_failure_wins_in_either_branch() {
        let retry = || SandboxCaptureError::recoverable(anyhow::anyhow!("retryable"));
        let fatal = || SandboxCaptureError::terminal(anyhow::anyhow!("storage consumed"));
        for (machine, disks) in [(retry(), fatal()), (fatal(), retry())] {
            let error =
                combine_pause_results::<(), ()>(Err(machine), Err(disks.into())).unwrap_err();
            assert!(error.is_terminal());
        }
    }

    #[tokio::test]
    async fn vmm_refactor_fake_driver_construction_and_stop() -> Result<()> {
        let events = Arc::new(Mutex::new(Vec::new()));
        let driver = FakeDriver::new(Arc::clone(&events));
        let mut sandbox = Sandbox::from_driver(SandboxId::new(), None, driver)?;
        let id = sandbox.sandbox_id();
        assert_eq!(id, sandbox.id);
        let _ = SandboxBackend::startup_artifacts(&sandbox);
        SandboxBackend::update_network_policy(&mut sandbox, None).await?;
        sandbox.stop().await?;
        assert_eq!(*events.lock().unwrap(), vec!["stop"]);
        Ok(())
    }

    #[tokio::test]
    async fn vmm_refactor_fake_driver_pause_recovery() -> Result<()> {
        let events = Arc::new(Mutex::new(Vec::new()));
        let driver = FakeDriver::new(Arc::clone(&events));
        let mut sandbox = Sandbox::from_driver(SandboxId::new(), None, driver)?;
        // No rootfs size recorded: the engine fails after pausing and asks the
        // driver to recover, preserving the recoverable error contract.
        let error = SandboxBackend::pause(&mut sandbox)
            .await
            .expect_err("pause must fail without a running rootfs");
        assert!(!error.is_terminal());
        assert_eq!(*events.lock().unwrap(), vec!["pause", "recover"]);
        sandbox.stop().await?;
        Ok(())
    }

    #[tokio::test]
    async fn file_rootfs_is_not_an_overlaybd_startup_artifact() -> Result<()> {
        let mut driver = FakeDriver::new(Arc::new(Mutex::new(Vec::new())));
        driver.file_rootfs = true;
        driver.common.rootfs_image_config = Some(driver.rootfs_plan()?.image_config);
        let mut sandbox = Sandbox::from_driver(SandboxId::new(), None, driver)?;
        sandbox.test_host = true;
        assert!(sandbox.startup_artifacts().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn vmm_refactor_start_ready_snapshot_resume_stop() -> Result<()> {
        let events = Arc::new(Mutex::new(Vec::new()));
        let stats = Arc::new(FakeStats::default());
        let driver =
            FakeDriver::new_with(Arc::clone(&events), LaunchKind::Fresh, Arc::clone(&stats));
        let mut sandbox = Sandbox::from_driver(SandboxId::new(), None, driver)?;
        sandbox.test_host = true;
        sandbox.start().await?;

        assert!(matches!(
            SandboxBackend::disk_snapshot(&mut sandbox, SnapshotId::generate()).await,
            Err(SandboxCaptureError::Recoverable(_))
        ));
        let snapshot = SandboxBackend::snapshot(
            &mut sandbox,
            SnapshotId::generate(),
            SnapshotPlacement::Local,
        )
        .await?;
        assert_eq!(snapshot.runtime_manifest().backend, "fake");
        assert!(snapshot
            .runtime_manifest()
            .vm_state_path
            .ends_with("vm_state.bin"));
        sandbox.stop().await?;

        assert_eq!(
            *events.lock().unwrap(),
            vec!["acquire", "activate", "pause", "capture", "commit", "resume", "stop"]
        );
        assert_eq!(stats.acquired.load(Ordering::SeqCst), 1);
        assert_eq!(stats.released.load(Ordering::SeqCst), 1);
        assert_eq!(stats.live.load(Ordering::SeqCst), 0);
        Ok(())
    }

    #[tokio::test]
    async fn vmm_refactor_failed_fork_plan_leaves_parent_running() -> Result<()> {
        let events = Arc::new(Mutex::new(Vec::new()));
        let driver = FakeDriver::new(Arc::clone(&events));
        let mut sandbox = Sandbox::from_driver(SandboxId::new(), None, driver)?;
        sandbox.test_host = true;
        sandbox.start().await?;
        let result = sandbox.fork(Box::pin(async { Ok(Vec::new()) })).await;
        assert!(matches!(result, Err(SandboxCaptureError::Recoverable(_))));
        assert!(events.lock().unwrap().ends_with(&["resume", "fork plan"]));
        sandbox.stop().await
    }

    #[tokio::test]
    async fn vmm_refactor_restore_failure_before_writable_attachment_allows_retry() -> Result<()> {
        let events = Arc::new(Mutex::new(Vec::new()));
        let stats = Arc::new(FakeStats::default());
        let mut driver =
            FakeDriver::new_with(Arc::clone(&events), LaunchKind::Paused, Arc::clone(&stats));
        driver.fail_rootfs_plan = true;
        let mut sandbox = Sandbox::from_driver(SandboxId::new(), None, driver)?;
        sandbox.test_host = true;

        let error = sandbox
            .start_nowait()
            .await
            .expect_err("planning failure must fail the launch");
        assert!(error.to_string().contains("fake rootfs plan failure"));
        assert!(!sandbox.consumed_paused_state());
        // The orchestrator stops this attempt before retrying the saved record.
        sandbox.stop().await?;

        assert_eq!(stats.acquired.load(Ordering::SeqCst), 1);
        assert_eq!(stats.released.load(Ordering::SeqCst), 1);
        assert_eq!(stats.live.load(Ordering::SeqCst), 0);
        Ok(())
    }

    #[tokio::test]
    async fn vmm_refactor_restore_failure_after_writable_attachment_consumes_state() -> Result<()> {
        let events = Arc::new(Mutex::new(Vec::new()));
        let stats = Arc::new(FakeStats::default());
        let mut driver =
            FakeDriver::new_with(Arc::clone(&events), LaunchKind::Paused, Arc::clone(&stats));
        driver.fail_activate = true;
        let mut sandbox = Sandbox::from_driver(SandboxId::new(), None, driver)?;
        sandbox.test_host = true;

        let error = sandbox
            .start_nowait()
            .await
            .expect_err("activation failure must fail the launch");
        assert!(error.to_string().contains("fake activation failure"));
        assert!(sandbox.consumed_paused_state());
        sandbox.stop().await?;

        assert_eq!(stats.acquired.load(Ordering::SeqCst), 1);
        assert_eq!(stats.released.load(Ordering::SeqCst), 1);
        assert_eq!(stats.live.load(Ordering::SeqCst), 0);
        Ok(())
    }
}

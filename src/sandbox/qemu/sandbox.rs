//! A QEMU (q35 + KVM) sandbox: cold boots of Linux and Windows guests.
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
use tempfile::TempDir;
use tracing::debug;
use uvm_ublk_daemon::CreateOverlaybdRuntimeDeviceRequest;

use super::args::{self, Disk};
use super::config::{QemuRuntimePolicy, QemuSandboxConfig};
use super::dhcp::DhcpServer;
use super::instance::QemuInstance;
use super::metadata::MetadataServer;
use crate::cfg::ConfigManager;
use crate::sandbox::backend::{
    PausedSandboxState, SandboxBackend, SandboxCaptureError, SandboxCaptureResult,
    SandboxForkResult, SandboxForkSpecs, SandboxRuntimeInfo,
};
use crate::sandbox::config::create_sandbox_work_dir;
use crate::sandbox::custom_extension::{
    CustomExtensionClient, CustomExtensionHookGuard, CustomExtensionParams,
};
use crate::sandbox::envd::EnvdInstance;
use crate::sandbox::extra_drive::{
    build_drives_boot_arg, prepare_extra_drives, ExtraDrivePrepareMode,
};
use crate::sandbox::network::{NetworkManager, SandboxNetworkPolicy, SlotLease};
use crate::sandbox::process::Executor;
use crate::sandbox::resources::SandboxResources;
use crate::sandbox::ublk::UblkDeviceManager;
use crate::sandbox::{EnvdApi, GuestMetadata};
use crate::snapshot::{SnapshotHandle, SnapshotId, SnapshotPlacement};
use crate::types::{GuestOs, RuntimeArtifactSet, SandboxId};
use storage_util::{abort_on_drop, fatal_exit};

const WORK_DIR_PREFIX: &str = "agentenv-qemu-";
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
    config: QemuSandboxConfig,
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
    current_rootfs_virtual_size: Option<u64>,
}

impl QemuSandbox {
    /// Create a sandbox handle for a fresh boot. This does not start QEMU;
    /// it only prepares the object and its per-instance work directory.
    pub fn new(config: QemuSandboxConfig, id: SandboxId, storage_root: &Path) -> Result<Self> {
        let work_dir = Arc::new(create_sandbox_work_dir(
            config.common.work_base_dir.as_deref(),
            WORK_DIR_PREFIX,
        )?);
        let log_dir = match &config.common.serial_output_base_dir {
            Some(base) if config.persist_logs => base.join(id.to_string()),
            _ => work_dir.path().join("logs"),
        };
        debug!(
            work_dir = %work_dir.path().display(),
            qemu_binary = %config.qemu_binary.display(),
            kernel_image = %config.kernel_image.display(),
            "creating fresh QEMU sandbox"
        );
        Ok(Self {
            id,
            instance: QemuInstance::new(work_dir.path(), &log_dir, config.persist_logs),
            runtime_policy: config.runtime_policy,
            current_network_policy: config.common.network_policy.clone(),
            current_custom_extension_params: config.common.custom_extension_params.clone(),
            config,
            storage_root: storage_root.to_owned(),
            work_dir,
            resources: SandboxResources::default(),
            metadata_server: None,
            dhcp_server: None,
            envd_instance: None,
            current_rootfs_virtual_size: None,
        })
    }

    /// Start the sandbox WITHOUT waiting for envd's readiness.
    pub(crate) async fn start_nowait(&mut self) -> Result<()> {
        // Windows guests run their own disk without the tools drive.
        if self.config.guest_os == GuestOs::Linux {
            self.resources
                .prepare_tools_drive(&self.config.common.tools_drive_version)
                .await?;
        }
        self.config.validate(ConfigManager::global_config())?;
        self.start_fresh().await
    }

    async fn start_fresh(&mut self) -> Result<()> {
        let global_config = ConfigManager::global_config();
        crate::deps::ensure_qemu(global_config).await?;
        match self.config.guest_os {
            GuestOs::Linux => {
                crate::deps::ensure_qemu_kernel(global_config).await?;
                self.boot_linux().await
            }
            GuestOs::Windows => self.boot_windows().await,
        }
    }

    async fn boot_linux(&mut self) -> Result<()> {
        let config = self.config.clone();
        let common = &config.common;
        let work_dir = self.work_dir.path().to_owned();
        let global_config = ConfigManager::global_config();

        // ── Tools drive (/dev/vda) and user image (/dev/vdb) ──
        self.resources
            .link_tools_drive(common, &work_dir.join(ROOTFS_DRIVE_PATH), self.id)?;
        self.attach_user_rootfs().await?;

        // ── Extra drives (/dev/vdc...) ──
        let extra_drives = prepare_extra_drives(
            &common.extra_drives,
            &global_config.ublk.overlaybd.global_config_path,
            &work_dir,
            &self.storage_root,
            global_config.ublk.overlaybd.runtime_upper_mode,
            |_| ExtraDrivePrepareMode::Fresh {
                allow_shrink: common.rootfs_allow_shrink,
            },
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

        // ── Custom extension hook: start-fresh (may contribute boot args) ──
        boot_args.extend(self.start_custom_extension(&netns, interaction_ip).await?);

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
        let args = args::linux_args(
            config.vcpu_count,
            config.mem_size_mib,
            &config.kernel_image,
            &args::linux_boot_args(config.boot_args.as_deref(), &boot_args),
            &disks,
        );
        self.spawn_qemu(&config.qemu_binary, &args, &netns).await?;
        self.init_envd_instance(interaction_ip);
        debug!("fresh QEMU sandbox started");
        Ok(())
    }

    async fn boot_windows(&mut self) -> Result<()> {
        let config = self.config.clone();

        // ── System disk (enlarged to the requested size) and UEFI firmware ──
        self.attach_user_rootfs().await?;
        let binary = config.qemu_binary.clone();
        let workspace = Arc::clone(&self.work_dir);
        tokio::task::spawn_blocking(move || prepare_uefi(&binary, workspace.path()))
            .await
            .context("join UEFI preparation task")??;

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

        // ── Custom extension hook: start-fresh ──
        if let Some(boot_args) = self.start_custom_extension(&netns, interaction_ip).await? {
            bail!(
                "the custom extension returned boot arguments ({boot_args}), \
                 but Windows guests have no kernel command line"
            );
        }

        let args = args::windows_args(
            config.vcpu_count,
            config.mem_size_mib,
            &Disk {
                path: USER_ROOTFS_DRIVE_PATH.into(),
                read_only: false,
                block_device: true,
            },
        );
        self.spawn_qemu(&config.qemu_binary, &args, &netns).await?;
        self.init_envd_instance(interaction_ip);
        debug!("fresh QEMU Windows sandbox started");
        Ok(())
    }

    /// Deliver the custom extension's start-fresh hook; returns the boot
    /// arguments it contributes, if any.
    async fn start_custom_extension(
        &mut self,
        netns: &Path,
        interaction_ip: std::net::Ipv4Addr,
    ) -> Result<Option<String>> {
        let Some(client) = CustomExtensionClient::global() else {
            return Ok(None);
        };
        let common = &self.config.common;
        let mut guard = CustomExtensionHookGuard::new(client, self.id, common.team_id);
        let extra_boot_args = guard
            .start_fresh(
                &netns.to_string_lossy(),
                interaction_ip,
                common.custom_extension_params.as_ref(),
                common.user_metadata.as_ref(),
            )
            .await?;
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
        if let (Some(runtime), Some(source)) = (
            &self.resources.rootfs_runtime,
            &self.config.common.rootfs_image_config,
        ) {
            UblkDeviceManager::global()
                .notify_sandbox_ready(&[&source.image_config_path, &runtime.image_config_path])
                .await;
        }
        let common = &self.config.common;
        envd.init(
            common.env_vars.clone(),
            common.default_workdir.clone(),
            common.default_user.clone(),
        )
        .await?;
        if extends_windows_system_volume(self.config.guest_os, common.rootfs_virtual_size) {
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

    /// Create the writable user-image runtime, resized to the requested
    /// disk size, and link it into the work directory as `user-rootfs`.
    async fn attach_user_rootfs(&mut self) -> Result<()> {
        let common = &self.config.common;
        let image = common
            .rootfs_image_config
            .as_ref()
            .context("fresh sandbox rootfs image config is missing")?;
        let global_config = &ConfigManager::global_config()
            .ublk
            .overlaybd
            .global_config_path;
        let layers = image.resolve_layers().await?;
        let (source, source_root) =
            crate::sandbox::ublk::load_runtime_source(&image.image_config_path)?;
        let runtime = UblkDeviceManager::global()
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
            .context("create user image overlaybd runtime device")?;
        let device_path = runtime.device.device_path().to_path_buf();
        self.current_rootfs_virtual_size = Some(runtime.actual_virtual_size);
        self.resources.rootfs_runtime = Some(runtime);
        std::os::unix::fs::symlink(
            device_path,
            self.work_dir.path().join(USER_ROOTFS_DRIVE_PATH),
        )
        .context("symlink user-rootfs to ublk device")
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
            .config
            .common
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
        self.instance
            .wait_for_ready(
                self.runtime_policy.qmp_timeout,
                self.runtime_policy.qmp_poll_interval,
            )
            .await
    }

    fn init_envd_instance(&mut self, interaction_ip: std::net::Ipv4Addr) {
        let common = &self.config.common;
        self.envd_instance = Some(EnvdInstance::new(
            format!("http://{interaction_ip}:{}", common.control_plane_port),
            common.envd_access_token.clone(),
        ));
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
            && resources.extra_drive_runtimes.is_empty()
            && resources.network_slot.is_none()
            && resources.custom_extension_hook_guard.is_none()
        {
            return None;
        }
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
        false
    }

    async fn pause(&mut self) -> SandboxCaptureResult<Arc<dyn PausedSandboxState>> {
        Err(SandboxCaptureError::Unsupported("pause"))
    }

    async fn resume(&mut self) -> Result<()> {
        // Never paused: pause is unsupported.
        Ok(())
    }

    async fn snapshot(
        &mut self,
        _snapshot_id: SnapshotId,
        _placement: SnapshotPlacement,
    ) -> SandboxCaptureResult<Arc<SnapshotHandle>> {
        Err(SandboxCaptureError::Unsupported("snapshot"))
    }

    async fn fork(
        &mut self,
        _specs: SandboxForkSpecs<'_>,
    ) -> SandboxCaptureResult<Vec<SandboxForkResult>> {
        Err(SandboxCaptureError::Unsupported("fork"))
    }

    async fn stop(&mut self) -> Result<()> {
        QemuSandbox::stop(self).await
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
        (self.config.guest_os == GuestOs::Windows && self.resources.network_slot.is_some())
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
        let common = &self.config.common;
        let paths = common
            .rootfs_image_config
            .iter()
            .map(|rootfs| rootfs.image_config_path.clone())
            .chain(
                common
                    .extra_drives
                    .iter()
                    .map(|drive| drive.image_config_path().to_path_buf()),
            )
            .collect::<Vec<_>>();
        RuntimeArtifactSet::from_overlaybd_image_configs(paths)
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
    async fn stop_before_start_is_idempotent_and_capture_is_unsupported() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut sandbox = sandbox(root.path())?;
        sandbox.stop().await?;
        sandbox.stop().await?;
        assert!(SandboxBackend::envd(&sandbox).is_none());
        assert!(matches!(
            SandboxBackend::pause(&mut sandbox).await,
            Err(SandboxCaptureError::Unsupported("pause"))
        ));
        assert!(matches!(
            SandboxBackend::snapshot(
                &mut sandbox,
                SnapshotId::generate(),
                SnapshotPlacement::Local
            )
            .await,
            Err(SandboxCaptureError::Unsupported("snapshot"))
        ));
        Ok(())
    }
}

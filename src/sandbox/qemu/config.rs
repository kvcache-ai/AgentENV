//! QEMU sandbox launch configs: a fresh boot's, and the paused state that
//! a resume restores.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};

use crate::cfg::{AppConfig, ConfigManager};
use crate::sandbox::factory::filter_extra_boot_args;
use crate::sandbox::{
    ExtraDrive, FreshSandboxBuildSpec, OverlaybdConfig, SandboxCommonConfig, SandboxLaunchConfig,
};
use crate::snapshot::{SnapshotHandle, SnapshotRecord, SnapshotRuntimeManifest, QEMU_BACKEND};
use crate::types::GuestOs;
use crate::virtualization::VirtualizationMode;

#[derive(Clone, Copy, Debug)]
pub struct QemuRuntimePolicy {
    /// How long QEMU may take to answer on its QMP socket after spawn.
    pub qmp_timeout: Duration,
    pub qmp_poll_interval: Duration,
    pub envd_timeout: Duration,
    pub envd_poll_interval: Duration,
}

impl QemuRuntimePolicy {
    fn from_app_config(config: &AppConfig) -> Self {
        Self {
            qmp_timeout: Duration::from_secs(config.qemu.socket_timeout_secs),
            qmp_poll_interval: Duration::from_millis(config.qemu.socket_poll_ms),
            envd_timeout: Duration::from_secs(config.envd.init_timeout_secs),
            envd_poll_interval: Duration::from_millis(config.envd.poll_ms),
        }
    }
}

#[derive(Clone, Debug)]
pub struct QemuSandboxConfig {
    pub common: SandboxCommonConfig,
    pub guest_os: GuestOs,
    pub qemu_binary: PathBuf,
    pub kernel_image: PathBuf,
    pub boot_args: Option<String>,
    pub vcpu_count: u32,
    pub mem_size_mib: u32,
    pub runtime_policy: QemuRuntimePolicy,
    pub persist_logs: bool,
}

impl QemuSandboxConfig {
    /// Settings for a fresh boot of `build_spec` on this node.
    pub fn from_build_spec(config: &AppConfig, build_spec: &FreshSandboxBuildSpec) -> Result<Self> {
        let mut common = SandboxCommonConfig::from_app_config_with_paths(
            config,
            config.qemu.work_dir.clone(),
            config.qemu.serial_dir.clone(),
        )?;
        common.rootfs_image_config = Some(OverlaybdConfig {
            layers: build_spec.layers.clone(),
            image_config_path: build_spec.image_config_path.clone(),
            read_only: false,
            runtime_upper_mode: config.ublk.overlaybd.runtime_upper_mode,
        });
        common.apply_build_spec(build_spec)?;
        let mut boot_args = config.qemu.boot_args.clone();
        if let Some(extra) = filter_extra_boot_args(
            build_spec.extra_boot_args.as_deref(),
            config
                .qemu
                .allowed_extra_boot_args_prefixes
                .as_deref()
                .unwrap_or_default(),
        ) {
            boot_args = format!("{boot_args} {extra}");
        }
        Ok(Self::on_node(
            config,
            common,
            build_spec.guest_os,
            Some(boot_args),
            build_spec.resources.cpu_count,
            build_spec.resources.memory_mib,
        ))
    }

    /// Settings to resume the paused guest `snapshot` on this node: the
    /// captured guest and machine with this node's QEMU runtime.
    pub fn from_snapshot_config(config: &AppConfig, snapshot: &QemuSnapshotConfig) -> Result<Self> {
        Ok(Self::on_node(
            config,
            snapshot.common.clone(),
            snapshot.guest_os,
            snapshot.boot_args.clone(),
            snapshot.vcpu_count,
            snapshot.mem_size_mib()?,
        ))
    }

    fn on_node(
        config: &AppConfig,
        common: SandboxCommonConfig,
        guest_os: GuestOs,
        boot_args: Option<String>,
        vcpu_count: u32,
        mem_size_mib: u32,
    ) -> Self {
        Self {
            common,
            guest_os,
            qemu_binary: config.resolved_qemu_binary_path(),
            kernel_image: config.resolved_qemu_kernel_image_path(),
            boot_args,
            vcpu_count,
            mem_size_mib,
            runtime_policy: QemuRuntimePolicy::from_app_config(config),
            persist_logs: config
                .qemu
                .log_level
                .as_deref()
                .is_some_and(|level| !level.trim().is_empty()),
        }
    }

    pub fn apply_launch_config(mut self, launch_config: &SandboxLaunchConfig) -> Self {
        self.common.apply_launch_config(launch_config);
        self
    }

    /// Check what can be checked before the QEMU runtime is provisioned.
    pub fn validate(&self, config: &AppConfig) -> Result<()> {
        ensure!(
            cfg!(all(target_os = "linux", target_arch = "x86_64"))
                && config.virtualization_mode == VirtualizationMode::Kvm,
            "QEMU sandboxes require a Linux x86_64 KVM host"
        );
        match self.guest_os {
            GuestOs::Linux => {
                self.common.resolved_tools_drive_path(config)?;
            }
            GuestOs::Windows => ensure!(
                self.common.extra_drives.is_empty(),
                "Windows sandboxes do not support attached drives"
            ),
        }
        ensure!(
            !self.common.extra_drives.iter().any(ExtraDrive::is_volume),
            "QEMU sandboxes do not support persistent volumes yet"
        );
        self.common.disk_rate_limit.validate_qemu()?;
        let rootfs = self
            .common
            .rootfs_image_config
            .as_ref()
            .context("user image overlaybd config is missing")?;
        ensure!(
            rootfs.image_config_path.is_file(),
            "user image overlaybd config not found at {}",
            rootfs.image_config_path.display()
        );
        self.common.validate_persisted_artifacts()
    }
}

// ── QemuSnapshotConfig ──────────────────────────────────────────────────────

/// A paused QEMU guest: its settings and the artifacts a resume restores.
///
/// Unlike Firecracker's VM state, QEMU's state-only migration stream does not
/// describe the machine, so the guest OS and the machine are kept here.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QemuSnapshotConfig {
    pub common: SandboxCommonConfig,
    pub guest_os: GuestOs,
    pub boot_args: Option<String>,
    pub vcpu_count: u32,
    /// The state-only QEMU migration stream, without guest RAM.
    pub vm_state_path: PathBuf,
    /// The memory overlaybd image config; the guest RAM image.
    pub mem_overlaybd_config: OverlaybdConfig,
    /// Virtual size of the memory image in bytes.
    pub mem_virtual_size: u64,
    /// Marks a throwaway VM booted only to record the startup memory pack at
    /// publish time: the memory device becomes dedicated (never shared or
    /// pooled), the pack recorder is armed before the snapshot loads, and
    /// custom-extension hooks are suppressed. Runtime-only, never persisted.
    #[serde(skip)]
    pub pack_recording: bool,
    /// Startup manifest to prefetch for this resume (resolved by the OSS
    /// resolver when consumption is enabled and the committed record carries
    /// a manifest). Runtime-only, never persisted.
    #[serde(skip)]
    pub memory_startup_pack: Option<crate::snapshot::ResolvedStartupPack>,
}

impl QemuSnapshotConfig {
    /// Restore the config of a QEMU-captured snapshot for `launch_config`.
    /// Shared launch settings follow Firecracker's snapshot launch; the
    /// machine comes from the capture, the q35 kernel from this node.
    pub(super) fn for_launch(
        snapshot: &SnapshotRecord<Arc<SnapshotHandle>>,
        launch_config: &SandboxLaunchConfig,
    ) -> Result<Self> {
        let app_config = ConfigManager::global_config();
        let mut common = SandboxCommonConfig::from_app_config_with_paths(
            app_config,
            app_config.qemu.work_dir.clone(),
            app_config.qemu.serial_dir.clone(),
        )?
        .for_runnable_snapshot(snapshot, QEMU_BACKEND)?;
        let manifest = snapshot.manifest.runtime_manifest();
        common.apply_snapshot_launch(snapshot, launch_config)?;
        Ok(Self::from_manifest(
            manifest,
            common,
            snapshot.config.resources.cpu_count,
        ))
    }

    /// Build a snapshot config from a captured runtime manifest and the
    /// already-applied common settings.
    pub(super) fn from_manifest(
        manifest: &SnapshotRuntimeManifest,
        common: SandboxCommonConfig,
        vcpu_count: u32,
    ) -> Self {
        let mem_overlaybd_config = OverlaybdConfig {
            layers: Some(manifest.memory.layers.clone()),
            image_config_path: manifest.memory.image_config_path.clone(),
            read_only: true,
            runtime_upper_mode: overlaybd::config::UpperMode::LogStructured,
        };
        Self {
            common,
            guest_os: manifest.guest_os,
            boot_args: manifest.boot_args.clone(),
            vcpu_count,
            vm_state_path: manifest.vm_state_path.clone(),
            mem_overlaybd_config,
            mem_virtual_size: manifest.memory.virtual_size,
            pack_recording: false,
            memory_startup_pack: manifest.memory_startup_pack.clone(),
        }
    }

    pub(super) fn mem_size_mib(&self) -> Result<u32> {
        ensure!(
            self.mem_virtual_size > 0 && self.mem_virtual_size.is_multiple_of(1 << 20),
            "memory image size must be a positive whole number of MiB"
        );
        u32::try_from(self.mem_virtual_size >> 20).context("memory image size exceeds u32 MiB")
    }

    pub(super) fn validate_persisted(&self) -> Result<()> {
        self.common.validate_persisted_artifacts()?;
        self.mem_size_mib()?;
        ensure!(
            self.common.rootfs_virtual_size.is_some(),
            "rootfs virtual size is missing"
        );
        let rootfs = self
            .common
            .rootfs_image_config
            .as_ref()
            .context("rootfs image config is missing")?;
        for (name, path) in [
            ("vm state", &self.vm_state_path),
            (
                "memory image config",
                &self.mem_overlaybd_config.image_config_path,
            ),
            ("rootfs image config", &rootfs.image_config_path),
        ] {
            ensure!(path.is_file(), "{name} not found at {}", path.display());
        }
        Ok(())
    }
}

#[cfg(test)]
impl QemuSnapshotConfig {
    /// A paused 1 GiB Windows guest whose artifacts live in `dir`; the VM
    /// state file is left for the caller to create.
    pub(super) fn for_test(dir: &std::path::Path) -> Result<Self> {
        let image_config = |name: &str| -> Result<OverlaybdConfig> {
            let path = dir.join(name);
            std::fs::write(&path, b"{}")?;
            Ok(OverlaybdConfig {
                image_config_path: path,
                read_only: false,
                runtime_upper_mode: overlaybd::config::UpperMode::Sparse,
                layers: None,
            })
        };
        let mut common = SandboxCommonConfig::new("test".into());
        common.rootfs_image_config = Some(image_config("image.json")?);
        common.rootfs_virtual_size = Some(64 << 30);
        Ok(Self {
            common,
            guest_os: GuestOs::Windows,
            boot_args: Some("console=ttyS0".into()),
            vcpu_count: 3,
            vm_state_path: dir.join("vm_state.mig"),
            mem_overlaybd_config: image_config("mem_image.json")?,
            mem_virtual_size: 1 << 30,
            pack_recording: false,
            memory_startup_pack: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::SandboxId;

    fn build_spec(root: &std::path::Path) -> FreshSandboxBuildSpec {
        FreshSandboxBuildSpec {
            backend: crate::sandbox::SandboxBackendKind::Qemu,
            guest_os: Default::default(),
            layers: None,
            image_config_path: root.join("image.json"),
            context: Default::default(),
            resources: Default::default(),
            extra_drives: Vec::new(),
            extra_boot_args: None,
        }
    }

    #[test]
    fn qemu_paths_and_log_persistence_come_from_the_qemu_section() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut config = AppConfig::default();
        config.firecracker.work_dir = Some(root.path().join("fc-work"));
        config.firecracker.serial_dir = Some(root.path().join("fc-serial"));
        config.firecracker.log_level = Some("Info".to_owned());
        config.firecracker.boot_args = "fc-boot-args".to_owned();
        config.firecracker.socket_timeout_secs = 3;
        config.firecracker.socket_poll_ms = 1;
        config.qemu.work_dir = Some(root.path().join("qemu-work"));
        config.qemu.serial_dir = Some(root.path().join("qemu-serial"));
        config.qemu.log_level = Some("Debug".to_owned());
        config.qemu.boot_args = "console=ttyS0 qemu-arg=1".to_owned();
        config.qemu.allowed_extra_boot_args_prefixes = Some(vec!["qemu-custom.".to_owned()]);
        config.qemu.socket_timeout_secs = 7;
        config.qemu.socket_poll_ms = 5;

        let mut spec = build_spec(root.path());
        spec.extra_boot_args = Some("qemu-custom.keep=1 other.drop=1".to_owned());
        let sandbox = QemuSandboxConfig::from_build_spec(&config, &spec)?;
        assert_eq!(
            sandbox.common.work_base_dir.as_deref(),
            Some(root.path().join("qemu-work").as_path())
        );
        assert_eq!(
            sandbox.common.serial_output_base_dir.as_deref(),
            Some(root.path().join("qemu-serial").as_path())
        );
        assert!(sandbox.persist_logs);
        assert_eq!(
            sandbox.boot_args.as_deref(),
            Some("console=ttyS0 qemu-arg=1 qemu-custom.keep=1")
        );
        assert_eq!(sandbox.runtime_policy.qmp_timeout, Duration::from_secs(7));
        assert_eq!(
            sandbox.runtime_policy.qmp_poll_interval,
            Duration::from_millis(5)
        );

        config.qemu.log_level = None;
        let sandbox = QemuSandboxConfig::from_build_spec(&config, &build_spec(root.path()))?;
        assert!(!sandbox.persist_logs);
        Ok(())
    }

    #[test]
    fn resume_config_keeps_the_captured_guest_on_this_node() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut snapshot = QemuSnapshotConfig::for_test(dir.path())?;
        snapshot.common.disk_rate_limit.enabled = true;
        snapshot.common.disk_rate_limit.iops = 3000;
        let app_config = AppConfig::default();
        let config = QemuSandboxConfig::from_snapshot_config(&app_config, &snapshot)?;
        assert!(config.common.disk_rate_limit.enabled);
        assert_eq!(config.common.disk_rate_limit.iops, 3000);
        assert_eq!(config.guest_os, GuestOs::Windows);
        assert_eq!(config.boot_args.as_deref(), Some("console=ttyS0"));
        assert_eq!((config.vcpu_count, config.mem_size_mib), (3, 1024));
        assert_eq!(config.common.rootfs_virtual_size, Some(64 << 30));
        assert_eq!(config.qemu_binary, app_config.resolved_qemu_binary_path());
        assert_eq!(
            config.kernel_image,
            app_config.resolved_qemu_kernel_image_path()
        );
        Ok(())
    }

    fn qemu_snapshot(
        backend: &str,
        guest_os: GuestOs,
        boot_args: Option<&str>,
    ) -> SnapshotRecord<Arc<SnapshotHandle>> {
        let mut record = SnapshotRecord::mock_ready(crate::snapshot::SnapshotManifest::mock());
        record.config.resources.cpu_count = 3;
        let mut runnable = SnapshotHandle::record_from_test_manifest(record, &[]);
        let mut manifest = runnable.manifest.runtime_manifest().clone();
        manifest.backend = backend.into();
        manifest.guest_os = guest_os;
        manifest.boot_args = boot_args.map(str::to_owned);
        runnable.manifest = Arc::new(SnapshotHandle::new(runnable.id.clone(), manifest, ()));
        runnable
    }

    #[test]
    fn launch_restores_captured_machine_on_local_kernel() -> Result<()> {
        let snapshot = qemu_snapshot(QEMU_BACKEND, GuestOs::Windows, Some("console=ttyS0"));
        let mut launch = SandboxLaunchConfig::new(SandboxId::new(), snapshot.id.to_string());
        launch.network = Some(Default::default());

        let config = QemuSnapshotConfig::for_launch(&snapshot, &launch)?;

        assert_eq!(config.boot_args.as_deref(), Some("console=ttyS0"));
        assert_eq!(config.guest_os, GuestOs::Windows);
        assert_eq!(config.vcpu_count, 3);
        assert_eq!(
            config.common.guest_metadata.as_ref().unwrap().sandbox_id,
            launch.sandbox_id.to_string()
        );
        assert_eq!(config.common.network_policy, launch.network);
        assert_eq!(
            config.mem_overlaybd_config.image_config_path,
            snapshot
                .manifest
                .runtime_manifest()
                .memory
                .image_config_path
        );
        assert!(!config.pack_recording);
        assert!(config.memory_startup_pack.is_none());
        Ok(())
    }

    #[test]
    fn launch_requires_matching_backend() {
        let snapshot = qemu_snapshot(QEMU_BACKEND, GuestOs::Linux, None);
        assert_eq!(
            crate::sandbox::SandboxBackendKind::of_snapshot(&snapshot),
            crate::sandbox::SandboxBackendKind::Qemu
        );
        assert!(
            crate::sandbox::FirecrackerSnapshotConfig::from_runnable_snapshot(&snapshot)
                .unwrap_err()
                .to_string()
                .contains("captured by the qemu backend")
        );

        let snapshot = qemu_snapshot(crate::snapshot::FIRECRACKER_BACKEND, GuestOs::Linux, None);
        let launch = SandboxLaunchConfig::new(SandboxId::new(), snapshot.id.to_string());
        assert!(QemuSnapshotConfig::for_launch(&snapshot, &launch)
            .unwrap_err()
            .to_string()
            .contains("captured by the firecracker backend"));
    }

    #[test]
    fn runtime_startup_pack_fields_are_not_serialized() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut snapshot = QemuSnapshotConfig::for_test(dir.path())?;
        snapshot.pack_recording = true;
        let value = serde_json::to_value(&snapshot)?;
        assert!(value.get("pack_recording").is_none());
        assert!(value.get("memory_startup_pack").is_none());
        let decoded: QemuSnapshotConfig = serde_json::from_value(value)?;
        assert!(!decoded.pack_recording);
        assert!(decoded.memory_startup_pack.is_none());
        Ok(())
    }

    #[test]
    fn paused_config_requires_its_artifacts_and_valid_memory_size() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut snapshot = QemuSnapshotConfig::for_test(dir.path())?;
        let error = snapshot.validate_persisted().unwrap_err().to_string();
        assert!(error.contains("vm state not found"), "{error}");
        std::fs::write(&snapshot.vm_state_path, b"")?;
        snapshot.validate_persisted()?;

        for size in [0, (1 << 30) + 1, 1_u64 << 52] {
            snapshot.mem_virtual_size = size;
            assert!(snapshot.validate_persisted().is_err());
        }
        snapshot.mem_virtual_size = 1 << 30;

        snapshot.common.rootfs_virtual_size = None;
        assert!(snapshot.validate_persisted().is_err());
        Ok(())
    }
}

//! QEMU sandbox launch config.

use std::path::PathBuf;
use std::time::Duration;

use anyhow::{ensure, Context, Result};

use crate::cfg::AppConfig;
use crate::sandbox::factory::filter_extra_boot_args;
use crate::sandbox::{
    ExtraDrive, FreshSandboxBuildSpec, OverlaybdConfig, SandboxCommonConfig, SandboxLaunchConfig,
};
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
        Ok(Self {
            common,
            guest_os: build_spec.guest_os,
            qemu_binary: config.resolved_qemu_binary_path(),
            kernel_image: config.resolved_qemu_kernel_image_path(),
            boot_args: Some(boot_args),
            vcpu_count: build_spec.resources.cpu_count,
            mem_size_mib: build_spec.resources.memory_mib,
            runtime_policy: QemuRuntimePolicy::from_app_config(config),
            persist_logs: config
                .qemu
                .log_level
                .as_deref()
                .is_some_and(|level| !level.trim().is_empty()),
        })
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
        ensure!(
            !self.common.disk_rate_limit.enabled,
            "QEMU sandboxes do not support disk rate limits yet; disable machine.disk_rate_limit"
        );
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

#[cfg(test)]
mod tests {
    use super::*;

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
}

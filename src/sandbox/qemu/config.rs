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
    pub envd_timeout: Duration,
    pub envd_poll_interval: Duration,
}

impl QemuRuntimePolicy {
    fn from_app_config(config: &AppConfig) -> Self {
        Self {
            qmp_timeout: Duration::from_secs(10),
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
    /// Keep QEMU's console and error logs under `serial_output_base_dir`
    /// after the sandbox stops, as `firecracker.log_level` does for Firecracker.
    pub persist_logs: bool,
}

impl QemuSandboxConfig {
    /// Settings for a fresh boot of `build_spec` on this node.
    pub fn from_build_spec(config: &AppConfig, build_spec: &FreshSandboxBuildSpec) -> Result<Self> {
        let mut common = SandboxCommonConfig::from_app_config(config)?;
        common.rootfs_image_config = Some(OverlaybdConfig {
            layers: build_spec.layers.clone(),
            image_config_path: build_spec.image_config_path.clone(),
            read_only: false,
            runtime_upper_mode: config.ublk.overlaybd.runtime_upper_mode,
        });
        common.apply_build_spec(build_spec)?;
        let mut boot_args = config.firecracker.boot_args.clone();
        if let Some(extra) = filter_extra_boot_args(
            build_spec.extra_boot_args.as_deref(),
            config
                .firecracker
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
                .firecracker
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

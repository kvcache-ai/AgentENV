//! Firecracker sandbox config.
//!
//! This module defines the configuration structures for creating and managing Firecracker sandboxes,
//! including [`FirecrackerSandboxConfig`] for new instances and
//! [`FirecrackerSnapshotConfig`] for snapshot-based instances.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::cfg::{AppConfig, ConfigManager};
use crate::sandbox::{
    OverlaybdConfig, SandboxCommonConfig, SandboxLaunchConfig, FIRECRACKER_BACKEND,
};
use crate::snapshot::{SnapshotHandle, SnapshotRecord};
use crate::virtualization::VirtualizationMode;
use anyhow::{Context, Result};
use overlaybd::config::UpperMode;
use serde::{Deserialize, Serialize};
use tempfile::TempDir;
use tokio::time::Duration;

// ── Constants ────────────────────────────────────────────────────────────────

fn default_clear_dirty_pages_max_overlap_ratio() -> f64 {
    super::clear_policy::DEFAULT_CLEAR_DIRTY_PAGES_MAX_OVERLAP_RATIO
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct FirecrackerRuntimePolicy {
    pub socket_timeout: Duration,
    pub socket_poll_interval: Duration,
    pub envd_timeout: Duration,
    pub envd_poll_interval: Duration,
}

impl FirecrackerRuntimePolicy {
    fn from_app_config(config: &AppConfig) -> Self {
        Self {
            socket_timeout: Duration::from_secs(config.firecracker.socket_timeout_secs),
            socket_poll_interval: Duration::from_millis(config.firecracker.socket_poll_ms),
            envd_timeout: Duration::from_secs(config.envd.init_timeout_secs),
            envd_poll_interval: Duration::from_millis(config.envd.poll_ms),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FirecrackerCommonConfig {
    pub firecracker_binary: PathBuf,
    /// Explicit stdout directory; enables capture even without a log level.
    pub stdout_path: Option<PathBuf>,
    /// Explicit stderr directory; enables capture even without a log level.
    pub stderr_path: Option<PathBuf>,
    /// Optional Firecracker log level. A non-empty value enables stdout/stderr
    /// capture and Firecracker logging to `firecracker.log`. Unset/empty disables both
    /// unless an explicit stdout/stderr destination is provided.
    pub firecracker_log_level: Option<String>,
    pub runtime_policy: FirecrackerRuntimePolicy,
    /// Enable Firecracker KVM dirty-page tracking for memory snapshot capture.
    pub track_dirty_pages: bool,
    /// Enable incremental dirty-memory CLEAR for memory snapshots.
    #[serde(default)]
    pub clear_dirty_pages: bool,
    /// Maximum overlap fraction in `(0.0, 1.0]` before skipping one CLEAR.
    #[serde(default = "default_clear_dirty_pages_max_overlap_ratio")]
    pub clear_dirty_pages_max_overlap_ratio: f64,
    /// Extra drives physically present in the Firecracker snapshot before its
    /// reserved launch-time volume slots.
    #[serde(default)]
    pub physical_extra_drive_count: usize,
    /// Existing placeholder drives that can be rebound to launch-time volumes.
    #[serde(default)]
    pub volume_drive_slots: usize,
    /// Cluster-wide CPU intersection received from the scheduler.
    /// When set, applied via `PUT /cpu-config` before the VM boots.
    pub cpu_config_json: Option<String>,
    /// Settings shared with other sandbox backends, stored inline.
    #[serde(flatten)]
    pub sandbox: SandboxCommonConfig,
}

impl FirecrackerCommonConfig {
    pub fn new(
        firecracker_binary: PathBuf,
        tools_drive_version: String,
        runtime_policy: FirecrackerRuntimePolicy,
    ) -> Self {
        Self {
            firecracker_binary,
            stdout_path: None,
            stderr_path: None,
            firecracker_log_level: None,
            runtime_policy,
            track_dirty_pages: true,
            clear_dirty_pages: false,
            clear_dirty_pages_max_overlap_ratio: default_clear_dirty_pages_max_overlap_ratio(),
            physical_extra_drive_count: 0,
            volume_drive_slots: 0,
            cpu_config_json: None,
            sandbox: SandboxCommonConfig::new(tools_drive_version),
        }
    }

    pub fn from_app_config(config: &AppConfig) -> Result<Self> {
        let runtime_policy = FirecrackerRuntimePolicy::from_app_config(config);
        let firecracker_binary = config.resolved_firecracker_binary_path();

        let mut common = Self::new(firecracker_binary, String::new(), runtime_policy);
        common.sandbox = SandboxCommonConfig::from_app_config(config)?;
        common.track_dirty_pages = config.memory_snapshot.track_dirty_pages;
        common.clear_dirty_pages = config.memory_snapshot.clear_dirty_pages;
        common.clear_dirty_pages_max_overlap_ratio =
            config.memory_snapshot.clear_dirty_pages_max_overlap_ratio;
        common.firecracker_log_level = config
            .firecracker
            .log_level
            .as_ref()
            .map(|level| level.trim().to_string())
            .filter(|level| !level.is_empty());

        Ok(common)
    }

    pub fn from_global_config() -> Result<Self> {
        Self::from_app_config(ConfigManager::global_config())
    }

    pub fn validate(&self) -> Result<()> {
        let config = ConfigManager::global_config();
        self.sandbox.resolved_tools_drive_path(config)?;
        if !cfg!(target_os = "linux") {
            anyhow::bail!("Firecracker requires a Linux host");
        }
        if !self.firecracker_binary.exists() {
            anyhow::bail!(
                "firecracker binary not found at {}",
                self.firecracker_binary.display()
            );
        }
        self.sandbox.validate_persisted_artifacts()
    }
}

/// Compose the cold-boot policy with the cluster CPU intersection, without changing it.
pub(super) fn fresh_cpu_config(
    configured: Option<&str>,
    mode: VirtualizationMode,
) -> Result<Option<String>> {
    let configured = configured.filter(|json| !json.is_empty());
    if !cfg!(target_arch = "x86_64") || mode != VirtualizationMode::Kvm {
        return Ok(configured.map(str::to_owned));
    }

    let mut template: serde_json::Value = serde_json::from_str(configured.unwrap_or("{}"))
        .context("Failed to parse cpu_config_json")?;
    let modifiers = template
        .as_object_mut()
        .context("CPU configuration must be an object")?
        .entry("cpuid_modifiers")
        .or_insert_with(|| serde_json::json!([]))
        .as_array_mut()
        .context("cpuid_modifiers must be an array")?;

    // Firecracker applies modifiers in order. Clear only nested APF VM-exit
    // delivery after the intersection, retaining ordinary APF and VMX/SVM.
    modifiers.push(serde_json::json!({
        "leaf": "0x40000001", "subleaf": "0x0", "flags": 0,
        "modifiers": [{
            "register": "eax",
            "bitmap": "0bxxxxxxxxxxxxxxxxxxxxx0xxxxxxxxxx"
        }]
    }));
    Ok(Some(serde_json::to_string(&template)?))
}

pub(super) fn logging_enabled(log_level: Option<&str>) -> bool {
    log_level.is_some_and(|level| !level.trim().is_empty())
}

pub(crate) fn create_firecracker_work_dir(work_dir: Option<&Path>) -> Result<TempDir> {
    match work_dir {
        Some(parent) => {
            fs::create_dir_all(parent)
                .with_context(|| format!("create firecracker work_dir {}", parent.display()))?;
            TempDir::with_prefix_in("agentenv-fc-", parent).with_context(|| {
                format!(
                    "create firecracker sandbox work directory under {}",
                    parent.display()
                )
            })
        }
        None => TempDir::with_prefix("agentenv-fc-")
            .context("create firecracker sandbox work directory"),
    }
}

// ── FirecrackerSandboxConfig ────────────────────────────────────────────────

#[derive(Clone, Debug)]
pub struct FirecrackerSandboxConfig {
    pub common: FirecrackerCommonConfig,
    pub kernel_image: PathBuf,
    pub boot_args: Option<String>,
    pub free_page_reporting: bool,
    pub vcpu_count: u32,
    pub mem_size_mib: u32,
}

impl FirecrackerSandboxConfig {
    pub fn new(
        firecracker_binary: PathBuf,
        kernel_image: PathBuf,
        tools_drive_version: String,
        user_image_config_path: PathBuf,
    ) -> Self {
        let app_config = AppConfig::default();
        let mut common = FirecrackerCommonConfig::new(
            firecracker_binary,
            tools_drive_version,
            FirecrackerRuntimePolicy::from_app_config(&app_config),
        );
        common.sandbox.rootfs_image_config = Some(OverlaybdConfig {
            layers: None,

            image_config_path: user_image_config_path,
            read_only: false,
            runtime_upper_mode: UpperMode::LogStructured,
        });
        common.sandbox.disk_rate_limit = app_config.machine.disk_rate_limit;
        Self {
            common,
            kernel_image,
            boot_args: Some(app_config.firecracker.boot_args),
            free_page_reporting: app_config.firecracker.free_page_reporting,
            vcpu_count: app_config.machine.vcpu_count,
            mem_size_mib: app_config.machine.mem_size_mib,
        }
    }

    pub fn from_app_config_with_user_image(
        config: &AppConfig,
        mut user_image_config: OverlaybdConfig,
    ) -> Result<Self> {
        let kernel_image = config.resolved_kernel_image_path();

        user_image_config.runtime_upper_mode = config.ublk.overlaybd.runtime_upper_mode;

        let mut common = FirecrackerCommonConfig::from_app_config(config)?;
        common.sandbox.rootfs_image_config = Some(user_image_config);

        Ok(Self {
            common,
            kernel_image,
            boot_args: Some(config.firecracker.boot_args.clone()),
            free_page_reporting: config.firecracker.free_page_reporting,
            vcpu_count: config.machine.vcpu_count,
            mem_size_mib: config.machine.mem_size_mib,
        })
    }

    pub fn from_global_config_with_user_image(user_image_config: OverlaybdConfig) -> Result<Self> {
        Self::from_app_config_with_user_image(ConfigManager::global_config(), user_image_config)
    }

    pub fn apply_launch_config(mut self, launch_config: &SandboxLaunchConfig) -> Self {
        self.common.sandbox.apply_launch_config(launch_config);
        self
    }

    pub fn validate(&self) -> Result<()> {
        self.common.validate()?;
        if !self.kernel_image.exists() {
            anyhow::bail!("kernel image not found at {}", self.kernel_image.display());
        }
        let rootfs_image_config = self
            .common
            .sandbox
            .rootfs_image_config
            .as_ref()
            .context("user image overlaybd config is missing")?;
        if !rootfs_image_config.image_config_path.exists() {
            anyhow::bail!(
                "user image overlaybd config not found at {}",
                rootfs_image_config.image_config_path.display()
            );
        }
        if !rootfs_image_config.image_config_path.is_file() {
            anyhow::bail!(
                "user image overlaybd config path is not a file: {}",
                rootfs_image_config.image_config_path.display()
            );
        }
        Ok(())
    }
}

// ── FirecrackerSnapshotConfig ───────────────────────────────────────────────

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FirecrackerSnapshotConfig {
    pub common: FirecrackerCommonConfig,
    /// The path to the Firecracker VM state snapshot file (for example, `vm_state.bin`).
    pub vm_state_path: PathBuf,
    /// The memory overlaybd image config (image config path + read_only).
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

impl FirecrackerSnapshotConfig {
    pub fn from_runnable_snapshot(snapshot: &SnapshotRecord<Arc<SnapshotHandle>>) -> Result<Self> {
        let base_common =
            FirecrackerCommonConfig::from_global_config().context("load sandbox common config")?;
        let manifest = snapshot.manifest.runtime_manifest();
        // cpu_config_json is intentionally not set here. It is a pre-boot Firecracker
        // API call (PUT /cpu-config) that configures the virtual CPU before the VM
        // starts for the first time. When resuming from a snapshot, the full CPU state
        // is already serialised inside vm_state.bin, so re-applying a template would
        // be incorrect and is rejected by Firecracker anyway.
        let snapshot_common = FirecrackerCommonConfig {
            sandbox: base_common
                .sandbox
                .for_runnable_snapshot(snapshot, FIRECRACKER_BACKEND)?,
            physical_extra_drive_count: manifest.effective_physical_extra_drive_count(),
            volume_drive_slots: manifest.volume_drive_slots,
            ..base_common
        };

        let mem_overlaybd_config = OverlaybdConfig {
            layers: Some(manifest.memory.layers.clone()),
            image_config_path: manifest.memory.image_config_path.clone(),
            read_only: true,
            runtime_upper_mode: UpperMode::LogStructured,
        };

        Ok(Self {
            common: snapshot_common,
            vm_state_path: manifest.vm_state_path.clone(),
            mem_overlaybd_config,
            mem_virtual_size: manifest.memory.virtual_size,
            pack_recording: false,
            memory_startup_pack: manifest.memory_startup_pack.clone(),
        })
    }

    pub fn validate(&self) -> Result<()> {
        self.common.validate()?;
        self.validate_persisted_artifacts()
    }

    /// Validates stored artifacts while deferring node launch dependencies until resume.
    pub(super) fn validate_persisted(&self) -> Result<()> {
        self.common.sandbox.validate_persisted_artifacts()?;
        self.validate_persisted_artifacts()
    }

    fn validate_persisted_artifacts(&self) -> Result<()> {
        anyhow::ensure!(
            self.mem_virtual_size > 0,
            "memory virtual size must be non-zero"
        );
        let rootfs_virtual_size = self
            .common
            .sandbox
            .rootfs_virtual_size
            .context("rootfs virtual size must be non-zero")?;
        let rootfs_image_config = self
            .common
            .sandbox
            .rootfs_image_config
            .as_ref()
            .context("base rootfs image config is missing")?;
        anyhow::ensure!(
            rootfs_virtual_size > 0,
            "rootfs virtual size must be non-zero"
        );
        if !self.vm_state_path.exists() {
            anyhow::bail!(
                "vm state snapshot not found at {}",
                self.vm_state_path.display()
            );
        }
        if !self.mem_overlaybd_config.image_config_path.exists() {
            anyhow::bail!(
                "mem overlaybd image config not found at {}",
                self.mem_overlaybd_config.image_config_path.display()
            );
        }
        let rootfs_path = &rootfs_image_config.image_config_path;
        if !rootfs_path.exists() {
            anyhow::bail!("base rootfs not found at {}", rootfs_path.display());
        }
        if !self.mem_overlaybd_config.image_config_path.is_file() {
            anyhow::bail!(
                "mem overlaybd image config path is not a file: {}",
                self.mem_overlaybd_config.image_config_path.display()
            );
        }
        if !rootfs_path.is_file() {
            anyhow::bail!("base rootfs path is not a file: {}", rootfs_path.display());
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cfg::{UblkOverlaybdTomlConfig, UblkTomlConfig};
    use crate::snapshot::{SnapshotManifest, SnapshotRecord};
    use crate::types::{ExtraDrive, ExtraDriveKind};
    #[cfg(target_arch = "x86_64")]
    use serde_json::{json, Value};
    use std::fs;
    use std::sync::{Mutex, OnceLock};
    use tempfile::tempdir;

    #[test]
    fn other_backends_preserve_configuration() {
        for configured in [None, Some(""), Some("{\"reg_modifiers\":[]}")] {
            assert_eq!(
                fresh_cpu_config(configured, VirtualizationMode::Pvm).unwrap(),
                configured.filter(|s| !s.is_empty()).map(str::to_owned)
            );
            if !cfg!(target_arch = "x86_64") {
                assert_eq!(
                    fresh_cpu_config(configured, VirtualizationMode::Kvm).unwrap(),
                    configured.filter(|s| !s.is_empty()).map(str::to_owned)
                );
            }
        }
    }

    #[test]
    #[cfg(target_arch = "x86_64")]
    fn default_mask_changes_only_bit_10() {
        for configured in [None, Some(""), Some("{}"), Some("{\"cpuid_modifiers\":[]}")] {
            let result = fresh_cpu_config(configured, VirtualizationMode::Kvm)
                .unwrap()
                .unwrap();
            let template: Value = serde_json::from_str(&result).unwrap();
            let leaf = &template["cpuid_modifiers"][0];
            assert_eq!(leaf["leaf"], "0x40000001");
            assert_eq!(leaf["subleaf"], "0x0");
            assert_eq!(leaf["flags"], 0);
            assert_eq!(leaf["modifiers"][0]["register"], "eax");
            let bitmap = leaf["modifiers"][0]["bitmap"].as_str().unwrap();
            let bits = bitmap.strip_prefix("0b").unwrap();
            assert_eq!(bits.len(), 32);
            for initial in [0, u32::MAX, 0x0100_7efb, 1 << 4, 1 << 14] {
                let mut actual = initial;
                for (bit, action) in bits.bytes().rev().enumerate() {
                    match action {
                        b'0' => actual &= !(1 << bit),
                        b'1' => actual |= 1 << bit,
                        b'x' => (),
                        _ => panic!("invalid bitmap"),
                    }
                }
                assert_eq!(actual, initial & !(1 << 10));
            }
        }
    }

    #[test]
    #[cfg(target_arch = "x86_64")]
    fn intersection_is_preserved_and_policy_is_last() {
        let original = json!({
            "cpuid_modifiers": [
                {"leaf":"0x1", "subleaf":"0x0", "flags":0,
                 "modifiers":[{"register":"ecx", "bitmap":"0bxxxxxxxxxxxxxxxxxxxxxxxxxx1xxxxx"}]},
                {"leaf":"0x40000001", "subleaf":"0x0", "flags":0,
                 "modifiers":[{"register":"eax", "bitmap":"0b11111111111111111111111111111111"}]}
            ],
            "msr_modifiers": [{"addr":"0x174", "bitmap":"0b0"}],
            "kvm_capabilities": ["!79"]
        });
        let source = original.to_string();
        let result = fresh_cpu_config(Some(&source), VirtualizationMode::Kvm)
            .unwrap()
            .unwrap();
        let mut result: Value = serde_json::from_str(&result).unwrap();
        let policy = result["cpuid_modifiers"]
            .as_array_mut()
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(result, original);
        assert_eq!(
            policy["modifiers"][0]["bitmap"],
            "0bxxxxxxxxxxxxxxxxxxxxx0xxxxxxxxxx"
        );
    }

    #[test]
    #[cfg(target_arch = "x86_64")]
    fn malformed_configuration_is_rejected() {
        for input in ["{", "null", "[]", "{\"cpuid_modifiers\":{}}"] {
            assert!(fresh_cpu_config(Some(input), VirtualizationMode::Kvm).is_err());
        }
    }

    struct CurrentDirGuard(PathBuf);

    impl Drop for CurrentDirGuard {
        fn drop(&mut self) {
            let _ = std::env::set_current_dir(&self.0);
        }
    }

    fn cwd_lock() -> &'static Mutex<()> {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(()))
    }

    fn write_file(dir: &Path, name: &str) -> PathBuf {
        let path = dir.join(name);
        fs::write(&path, b"test").expect("write temp file");
        path
    }

    fn base_app_config() -> AppConfig {
        let mut config = AppConfig::default();
        config.firecracker.binary_path = Some("firecracker".into());
        config.kernel.image_path = Some("vmlinux.bin".into());
        config.tools.drive_path = Some("tools.ext4".into());
        config
    }

    #[test]
    fn free_page_reporting_defaults_on_and_follows_cold_boot_config() -> Result<()> {
        let mut config = base_app_config();
        assert!(config.firecracker.free_page_reporting);
        let default = FirecrackerSandboxConfig::new(
            "firecracker".into(),
            "vmlinux.bin".into(),
            "test-tools".into(),
            "custom-image.json".into(),
        );
        assert!(default.free_page_reporting);
        for enabled in [false, true] {
            config.firecracker.free_page_reporting = enabled;
            let cold = FirecrackerSandboxConfig::from_app_config_with_user_image(
                &config,
                default.common.sandbox.rootfs_image_config.clone().unwrap(),
            )?;
            assert_eq!(cold.free_page_reporting, enabled);
            assert_eq!(cold.boot_args, default.boot_args);
        }
        Ok(())
    }

    #[test]
    fn sandbox_boot_args_use_defaults_and_preserve_overrides() -> Result<()> {
        let mut config = base_app_config();
        let default_boot_args = config.firecracker.boot_args.clone();
        let sandbox_config = FirecrackerSandboxConfig::new(
            "firecracker".into(),
            "vmlinux.bin".into(),
            "test-tools".into(),
            "custom-image.json".into(),
        );
        assert_eq!(
            sandbox_config.boot_args.as_deref(),
            Some(default_boot_args.as_str())
        );

        for boot_args in [default_boot_args.as_str(), "console=hvc0 custom=1", ""] {
            config.firecracker.boot_args = boot_args.to_string();
            let sandbox_config = FirecrackerSandboxConfig::from_app_config_with_user_image(
                &config,
                OverlaybdConfig {
                    layers: None,
                    image_config_path: "custom-image.json".into(),
                    read_only: false,
                    runtime_upper_mode: UpperMode::LogStructured,
                },
            )?;
            assert_eq!(sandbox_config.boot_args.as_deref(), Some(boot_args));
        }
        Ok(())
    }

    #[test]
    fn resolve_serial_output_path_resolves_relative_directory() -> Result<()> {
        let _guard = cwd_lock().lock().expect("cwd lock");
        let temp = tempdir()?;
        let previous = std::env::current_dir()?;
        let _restore = CurrentDirGuard(previous);
        std::env::set_current_dir(temp.path())?;

        let output =
            SandboxCommonConfig::resolve_serial_output_dir(Some(PathBuf::from("serial-output")))?
                .expect("serial path should be present");

        assert_eq!(output, temp.path().join("serial-output"));
        Ok(())
    }

    #[test]
    fn sandbox_config_binds_overlaybd_to_user_image() -> Result<()> {
        let mut config = base_app_config();
        config.ublk = UblkTomlConfig {
            daemon_binary_path: None,
            daemon_log_path: None,
            overlaybd: UblkOverlaybdTomlConfig {
                global_config_path: "overlaybd_global.json".into(),
                read_only: true,
                runtime_upper_mode: UpperMode::Sparse,
                ..Default::default()
            },
            ..UblkTomlConfig::default()
        };

        let sandbox_config = FirecrackerSandboxConfig::from_app_config_with_user_image(
            &config,
            OverlaybdConfig {
                layers: None,

                image_config_path: PathBuf::from("custom-image.json"),
                read_only: false,
                runtime_upper_mode: UpperMode::LogStructured,
            },
        )?;
        let rootfs = sandbox_config
            .common
            .sandbox
            .rootfs_image_config
            .as_ref()
            .unwrap();
        assert_eq!(rootfs.image_config_path, PathBuf::from("custom-image.json"));
        assert!(!rootfs.read_only);
        assert_eq!(rootfs.runtime_upper_mode, UpperMode::Sparse);
        Ok(())
    }

    // Literal pre-split layout: do not generate this fixture from the new types.
    #[test]
    fn pre_split_snapshot_config_and_paused_state_round_trip() -> Result<()> {
        use crate::sandbox::{FirecrackerPausedState, PausedSandboxState};
        let temp = tempdir()?;
        let vm_state = write_file(temp.path(), "vm_state.bin");
        let memory = write_file(temp.path(), "mem_image.json");
        let rootfs = write_file(temp.path(), "rootfs.json");
        let legacy = serde_json::json!({
            "common": {
                "firecracker_binary": "/legacy/firecracker",
                "tools_drive_version": "legacy-tools",
                "firecracker_work_base_dir": "/legacy/work",
                "serial_output_base_dir": null,
                "stdout_path": null,
                "stderr_path": null,
                "firecracker_log_level": "Info",
                "runtime_policy": {
                    "socket_timeout": {"secs": 3, "nanos": 0},
                    "socket_poll_interval": {"secs": 0, "nanos": 1000000},
                    "envd_timeout": {"secs": 60, "nanos": 0},
                    "envd_poll_interval": {"secs": 0, "nanos": 3000000}
                },
                "track_dirty_pages": true,
                "clear_dirty_pages": true,
                "clear_dirty_pages_max_overlap_ratio": 0.5,
                "envd_version": "legacy-envd",
                "control_plane_port": 49983,
                "env_vars": {"HELLO": "world"},
                "default_workdir": "/workspace",
                "default_user": "root",
                "mmds_metadata": {
                    "instanceID": "sandbox-id",
                    "envID": "snapshot-id",
                    "address": "",
                    "accessTokenHash": "old-hash",
                    "custom": 42
                },
                "rootfs_image_config": {
                    "image_config_path": rootfs,
                    "read_only": false,
                    "runtime_upper_mode": "logStructured"
                },
                "rootfs_virtual_size": 4096,
                "rootfs_allow_shrink": false,
                "rootfs_upper_write_mib": null,
                "rootfs_upper_write_consumed": null,
                "extra_drives": [],
                "physical_extra_drive_count": 0,
                "volume_drive_slots": 1,
                "cpu_config_json": null,
                "network_policy": null,
                "custom_extension_params": {"tenant": "a"},
                "user_metadata": {"owner": "b"},
                "team_id": 1,
                "disk_rate_limit": {
                    "enabled": false,
                    "bandwidth_bytes_per_sec": 0,
                    "bandwidth_burst_bytes": 0,
                    "iops": 0,
                    "iops_burst": 0
                }
            },
            "vm_state_path": vm_state,
            "mem_overlaybd_config": {
                "image_config_path": memory,
                "read_only": true,
                "runtime_upper_mode": "logStructured"
            },
            "mem_virtual_size": 4096
        });

        let snapshot: FirecrackerSnapshotConfig = serde_json::from_value(legacy.clone())?;
        assert_eq!(
            snapshot.common.sandbox.work_base_dir,
            Some(PathBuf::from("/legacy/work"))
        );
        assert_eq!(snapshot.common.sandbox.envd_version, "legacy-envd");
        assert_eq!(
            snapshot
                .common
                .sandbox
                .guest_metadata
                .as_ref()
                .map(|metadata| metadata.access_token_hash.as_str()),
            Some("old-hash")
        );
        assert_eq!(snapshot.common.volume_drive_slots, 1);
        assert!(snapshot.common.clear_dirty_pages);
        assert_eq!(serde_json::to_value(&snapshot)?, legacy);

        let paused = FirecrackerPausedState::decode(legacy.clone())?;
        assert_eq!(paused.encode()?, legacy);

        // Fields older states omit keep their defaults after flattening.
        let mut older = legacy;
        let common = older["common"].as_object_mut().unwrap();
        for key in [
            "clear_dirty_pages",
            "clear_dirty_pages_max_overlap_ratio",
            "rootfs_allow_shrink",
            "physical_extra_drive_count",
            "volume_drive_slots",
            "custom_extension_params",
            "user_metadata",
            "team_id",
            "disk_rate_limit",
        ] {
            common.remove(key);
        }
        let snapshot: FirecrackerSnapshotConfig = serde_json::from_value(older)?;
        assert!(!snapshot.common.clear_dirty_pages);
        assert_eq!(snapshot.common.volume_drive_slots, 0);
        assert!(snapshot.common.sandbox.custom_extension_params.is_none());
        assert!(snapshot.common.sandbox.user_metadata.is_none());
        assert_eq!(
            snapshot.common.sandbox.team_id,
            crate::types::DEFAULT_TEAM_ID
        );
        assert!(!snapshot.common.sandbox.disk_rate_limit.enabled);
        Ok(())
    }

    #[test]
    fn persisted_common_config_accepts_removed_ublk_field() -> Result<()> {
        let mut common = FirecrackerCommonConfig::from_app_config(&base_app_config())?;
        common.sandbox.rootfs_image_config = Some(OverlaybdConfig {
            layers: None,

            image_config_path: "rootfs/image.json".into(),
            read_only: true,
            runtime_upper_mode: UpperMode::Sparse,
        });
        let mut persisted = serde_json::to_value(common)?;
        persisted["ublk_config"] = serde_json::json!({
            "backend": { "Overlaybd": persisted["rootfs_image_config"].clone() }
        });

        let restored: FirecrackerCommonConfig = serde_json::from_value(persisted)?;
        let rootfs = restored.sandbox.rootfs_image_config.as_ref().unwrap();
        assert_eq!(rootfs.image_config_path, PathBuf::from("rootfs/image.json"));
        assert!(rootfs.read_only);
        assert_eq!(rootfs.runtime_upper_mode, UpperMode::Sparse);
        assert!(serde_json::to_value(restored)?.get("ublk_config").is_none());
        Ok(())
    }

    #[test]
    fn snapshot_persisted_validation_checks_each_required_artifact() -> Result<()> {
        let temp = tempdir()?;
        let vm_state_path = temp.path().join("vm_state.bin");
        let image_config_path = temp.path().join("mem_image.json");
        let rootfs_path = temp.path().join("rootfs.ext4");
        let mut common = FirecrackerSandboxConfig::new(
            "firecracker".into(),
            "vmlinux".into(),
            "0.1.0".to_string(),
            rootfs_path.clone(),
        )
        .common;
        common.sandbox.rootfs_virtual_size = Some(0);
        let mut snapshot = FirecrackerSnapshotConfig {
            memory_startup_pack: None,
            common,
            vm_state_path: vm_state_path.clone(),
            mem_overlaybd_config: OverlaybdConfig {
                layers: None,

                image_config_path: image_config_path.clone(),
                read_only: true,
                runtime_upper_mode: UpperMode::LogStructured,
            },
            mem_virtual_size: 4096,
            pack_recording: false,
        };

        let err = snapshot
            .validate_persisted()
            .expect_err("rootfs virtual size must be non-zero");
        assert!(err
            .to_string()
            .contains("rootfs virtual size must be non-zero"));

        snapshot.common.sandbox.rootfs_virtual_size = Some(4096);
        let err = snapshot
            .validate_persisted()
            .expect_err("missing vm state snapshot");
        assert!(err.to_string().contains("vm state snapshot not found"));

        fs::write(&vm_state_path, b"snapshot")?;
        let err = snapshot
            .validate_persisted()
            .expect_err("missing mem image config");
        assert!(err
            .to_string()
            .contains("mem overlaybd image config not found"));

        fs::write(&image_config_path, b"{}")?;
        let err = snapshot.validate_persisted().expect_err("missing rootfs");
        assert!(err.to_string().contains("base rootfs not found"));

        fs::write(&rootfs_path, b"rootfs")?;
        snapshot.validate_persisted()?;
        Ok(())
    }

    #[test]
    fn snapshot_config_round_trips_rootfs_upper_write_consumed() -> Result<()> {
        let temp = tempdir()?;
        let mut common = FirecrackerSandboxConfig::new(
            "firecracker".into(),
            "vmlinux".into(),
            "0.1.0".to_string(),
            temp.path().join("rootfs.ext4"),
        )
        .common;
        common.sandbox.rootfs_upper_write_mib = Some(20);
        common.sandbox.rootfs_upper_write_consumed = Some(8192);

        // The consumed budget is persisted with the snapshot config.
        let json = serde_json::to_value(&common)?;
        assert_eq!(json["rootfs_upper_write_consumed"], json!(8192));

        // Older persisted snapshots carry no consumed record.
        let mut legacy = json;
        legacy
            .as_object_mut()
            .expect("common config is an object")
            .remove("rootfs_upper_write_consumed");
        let decoded: FirecrackerCommonConfig = serde_json::from_value(legacy)?;
        assert_eq!(decoded.sandbox.rootfs_upper_write_consumed, None);
        assert_eq!(decoded.sandbox.rootfs_upper_write_mib, Some(20));
        Ok(())
    }

    #[test]
    fn runnable_snapshot_uses_its_tools_drive_version() -> Result<()> {
        let snapshot_version = "9.9.9";
        let mut record = SnapshotRecord::mock_ready(SnapshotManifest::mock());
        record.config.runtime_versions.tools_drive_version = snapshot_version.to_string();
        let snapshot = crate::snapshot::SnapshotHandle::record_from_test_manifest(record, &[]);

        let config = FirecrackerSnapshotConfig::from_runnable_snapshot(&snapshot)?;

        assert_eq!(config.common.sandbox.tools_drive_version, snapshot_version);
        Ok(())
    }

    #[test]
    fn legacy_runnable_snapshot_treats_manifest_drives_as_physical() -> Result<()> {
        let drive = ExtraDrive::Overlaybd {
            drive_id: "data".to_owned(),
            image_config_path: "/tmp/data.json".into(),
            layers: None,
            read_only: true,
            virtual_size: Some(4096),
            mount_path: ExtraDrive::default_mount_path("data"),
            sub_path: None,
            snapshot_output_dir: None,
            kind: crate::sandbox::ExtraDriveKind::Physical,
        };
        let snapshot = crate::snapshot::SnapshotHandle::record_from_test_legacy_manifest(
            SnapshotRecord::mock_ready(SnapshotManifest::mock()),
            &[drive],
        );

        let config = FirecrackerSnapshotConfig::from_runnable_snapshot(&snapshot)?;

        assert_eq!(config.common.physical_extra_drive_count, 1);
        assert_eq!(config.common.volume_drive_slots, 0);
        Ok(())
    }

    #[test]
    fn runnable_snapshot_keeps_committed_slot_drives_in_slots() -> Result<()> {
        let drive = ExtraDrive::Overlaybd {
            drive_id: "data".to_owned(),
            image_config_path: "/tmp/data.json".into(),
            layers: None,
            read_only: false,
            virtual_size: Some(4096),
            mount_path: ExtraDrive::default_mount_path("data"),
            sub_path: None,
            snapshot_output_dir: None,
            kind: crate::sandbox::ExtraDriveKind::Physical,
        };
        let snapshot = crate::snapshot::SnapshotHandle::record_from_test_slot_drive_manifest(
            SnapshotRecord::mock_ready(SnapshotManifest::mock()),
            &[drive],
        );

        let config = FirecrackerSnapshotConfig::from_runnable_snapshot(&snapshot)?;

        assert_eq!(config.common.physical_extra_drive_count, 0);
        assert_eq!(
            config.common.volume_drive_slots,
            snapshot.manifest.runtime_manifest().volume_drive_slots
        );
        assert_eq!(
            config.common.sandbox.extra_drives[0].kind(),
            ExtraDriveKind::LaunchSlot
        );
        assert_eq!(
            snapshot.manifest.runtime_manifest().free_drive_slots(),
            snapshot.manifest.runtime_manifest().volume_drive_slots - 1
        );
        Ok(())
    }

    #[test]
    fn runnable_snapshot_without_tools_drive_version_is_not_launchable() {
        let mut record = SnapshotRecord::mock_ready(SnapshotManifest::mock());
        record.config.runtime_versions.tools_drive_version.clear();
        let snapshot = crate::snapshot::SnapshotHandle::record_from_test_manifest(record, &[]);

        let err = FirecrackerSnapshotConfig::from_runnable_snapshot(&snapshot)
            .expect_err("legacy snapshot must not launch without a tools drive version");

        assert!(err
            .to_string()
            .contains("snapshot does not record a tools drive version"));
    }

    #[test]
    fn runnable_snapshot_rejects_cross_virtualization_mode() {
        use crate::virtualization::VirtualizationMode;

        let node_mode = ConfigManager::global_config().virtualization_mode;
        let snapshot_mode = match node_mode {
            VirtualizationMode::Kvm => VirtualizationMode::Pvm,
            VirtualizationMode::Pvm => VirtualizationMode::Kvm,
        };
        let mut record = SnapshotRecord::mock_ready(SnapshotManifest::mock());
        record.config.virtualization_mode = snapshot_mode;
        let snapshot = crate::snapshot::SnapshotHandle::record_from_test_manifest(record, &[]);

        let err = FirecrackerSnapshotConfig::from_runnable_snapshot(&snapshot)
            .expect_err("node must reject a snapshot from the other virtualization mode");

        assert!(err
            .to_string()
            .contains(&format!("uses virtualization mode '{snapshot_mode}'")));
    }
}

//! Node-level sandbox factory and typed temporary constructors.
//!
//! The node factory chooses a VMM when constructing a fresh sandbox and
//! dispatches snapshot restores by their recorded backend. Initially only
//! Firecracker is accepted.

use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use anyhow::{bail, ensure, Context, Result};
use serde_json::Value;

use crate::cfg::ConfigManager;
use crate::sandbox::backend::{PausedSandboxState, SandboxBackend, SandboxBackendFactory};
use crate::sandbox::firecracker::{
    FirecrackerSandbox, FirecrackerSandboxConfig, FirecrackerSandboxFactory,
};
use crate::sandbox::stratovirt::{
    BootFiles, StratoVirtPausedState, StratoVirtSandbox, StratoVirtSandboxConfig,
    StratoVirtWindowsConfig, StratoVirtWindowsPausedState, WindowsSandboxBuildSpec,
};
use crate::sandbox::{
    EnvdAccessToken, ExtraDrive, FreshSandboxBuildSpec, OverlaybdConfig, SandboxCommonConfig,
    SandboxLaunchConfig,
};
use crate::snapshot::{
    CommandContext, SnapshotHandle, SnapshotId, SnapshotRecord, FIRECRACKER_BACKEND,
    STRATOVIRT_BACKEND,
};
use crate::types::{ImageConfigs, SandboxId, TeamId};

/// Node-level backend factory.
pub struct NodeSandboxFactory {
    firecracker: FirecrackerSandboxFactory,
}

impl NodeSandboxFactory {
    pub fn new() -> Self {
        Self {
            firecracker: FirecrackerSandboxFactory::new(),
        }
    }

    pub fn with_cpu_config(cpu_config_arc: Arc<RwLock<Option<String>>>) -> Self {
        Self {
            firecracker: FirecrackerSandboxFactory::with_cpu_config(cpu_config_arc),
        }
    }
}

/// Select the driver for restoring a snapshot by its captured backend.
/// `_default_vmm` is intentionally ignored: restore follows the capture.
pub(crate) fn select_snapshot_driver(
    backend: &str,
    _default_vmm: &str,
    enabled: &[String],
) -> Result<&'static str> {
    let driver = match backend {
        "" | FIRECRACKER_BACKEND => FIRECRACKER_BACKEND,
        STRATOVIRT_BACKEND => STRATOVIRT_BACKEND,
        other => bail!("snapshot uses unsupported sandbox backend '{other}'"),
    };
    if !enabled.iter().any(|entry| entry == driver) {
        bail!("snapshot requires disabled driver {driver}");
    }
    Ok(driver)
}

/// Classify a persisted paused-state payload before backend decoding.
pub(crate) fn paused_state_backend_tag(value: &Value) -> Result<Option<&str>> {
    match value.get("backend").and_then(Value::as_str) {
        Some(STRATOVIRT_BACKEND) => Ok(Some(STRATOVIRT_BACKEND)),
        Some(other) => bail!("unknown paused sandbox backend '{other}'"),
        None => {
            if value.is_object() || value.is_null() {
                Ok(None)
            } else {
                bail!("paused sandbox state must be a JSON object")
            }
        }
    }
}

impl Default for NodeSandboxFactory {
    fn default() -> Self {
        Self::new()
    }
}

impl SandboxBackendFactory for NodeSandboxFactory {
    fn build(
        &self,
        build_spec: FreshSandboxBuildSpec,
        launch_config: SandboxLaunchConfig,
        storage_root: &Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        let config = ConfigManager::global_config();
        match config.default_vmm() {
            crate::sandbox::FIRECRACKER_BACKEND => {
                self.firecracker
                    .build(build_spec, launch_config, storage_root)
            }
            STRATOVIRT_BACKEND => {
                if !config.vmm_enabled(STRATOVIRT_BACKEND) {
                    bail!("sandbox.default_vmm stratovirt is not enabled");
                }
                let config = build_stratovirt_fresh_config(&build_spec, &launch_config)?;
                let sandbox =
                    StratoVirtSandbox::new(config, launch_config.sandbox_id, Some(storage_root))?;
                Ok(Box::new(sandbox))
            }
            other => bail!("unknown sandbox.default_vmm '{other}'"),
        }
    }

    fn build_windows(
        &self,
        spec: WindowsSandboxBuildSpec,
        launch_config: SandboxLaunchConfig,
        storage_root: &Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        let config = ConfigManager::global_config();
        ensure!(
            config.windows_enabled(),
            "Windows templates require stratovirt.windows_enabled = true"
        );
        ensure!(
            config.vmm_enabled(STRATOVIRT_BACKEND),
            "Windows templates require enabled stratovirt"
        );
        if let Some(snapshot) = spec.snapshot() {
            let windows_config = build_windows_snapshot_config(snapshot, &launch_config)?;
            let sandbox = StratoVirtSandbox::from_windows_snapshot_config(
                windows_config,
                launch_config.sandbox_id,
                Some(storage_root),
                Some(snapshot.manifest.clone()),
            )?;
            return Ok(Box::new(sandbox));
        }
        let windows_config = build_windows_fresh_config(&spec, &launch_config)?;
        let sandbox = StratoVirtSandbox::new_windows(
            windows_config,
            launch_config.sandbox_id,
            Some(storage_root),
        )?;
        Ok(Box::new(sandbox))
    }

    fn build_from_snapshot(
        &self,
        snapshot: &SnapshotRecord<Arc<SnapshotHandle>>,
        launch_config: SandboxLaunchConfig,
        storage_root: &Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        let runtime = snapshot.manifest.runtime_manifest();
        let backend = runtime.backend.as_str();
        let config = ConfigManager::global_config();
        if runtime.windows.is_some() {
            ensure!(
                backend == STRATOVIRT_BACKEND,
                "Windows snapshot must use the StratoVirt backend"
            );
            select_snapshot_driver(backend, config.default_vmm(), &config.sandbox.enabled_vmms)?;
            ensure!(
                config.windows_enabled(),
                "Windows snapshots require stratovirt.windows_enabled = true"
            );
            let windows_config = build_windows_snapshot_config(snapshot, &launch_config)?;
            let sandbox = StratoVirtSandbox::from_windows_snapshot_config(
                windows_config,
                launch_config.sandbox_id,
                Some(storage_root),
                Some(snapshot.manifest.clone()),
            )?;
            return Ok(Box::new(sandbox));
        }
        match select_snapshot_driver(backend, config.default_vmm(), &config.sandbox.enabled_vmms)? {
            FIRECRACKER_BACKEND => {
                self.firecracker
                    .build_from_snapshot(snapshot, launch_config, storage_root)
            }
            STRATOVIRT_BACKEND => {
                let sandbox =
                    StratoVirtSandbox::from_snapshot(snapshot, &launch_config, Some(storage_root))?;
                Ok(Box::new(sandbox))
            }
            _ => unreachable!(),
        }
    }

    fn decode_paused_state(&self, state: Value) -> Result<Arc<dyn PausedSandboxState>> {
        match paused_state_backend_tag(&state)? {
            Some(STRATOVIRT_BACKEND) => match state.get("guest").and_then(Value::as_str) {
                Some("windows") => {
                    ensure!(
                        ConfigManager::global_config().windows_enabled(),
                        "Windows paused sandbox requires stratovirt.windows_enabled = true"
                    );
                    Ok(Arc::new(StratoVirtWindowsPausedState::decode(state)?))
                }
                Some(other) => bail!("unknown StratoVirt guest '{other}'"),
                None => Ok(Arc::new(StratoVirtPausedState::decode(state)?)),
            },
            Some(other) => bail!("unknown paused sandbox backend '{other}'"),
            None => self.firecracker.decode_paused_state(state),
        }
    }

    fn build_from_paused_state(
        &self,
        sandbox_id: SandboxId,
        state: &dyn PausedSandboxState,
        envd_access_token: Option<EnvdAccessToken>,
        storage_root: &Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        if let Some(sv) = state.downcast_ref::<StratoVirtWindowsPausedState>() {
            let config = ConfigManager::global_config();
            if !config.vmm_enabled(STRATOVIRT_BACKEND) {
                bail!("paused sandbox requires disabled driver stratovirt");
            }
            if !config.windows_enabled() {
                bail!("Windows paused sandbox requires stratovirt.windows_enabled = true");
            }
            let sandbox = StratoVirtSandbox::from_windows_paused_state(
                sv,
                sandbox_id,
                envd_access_token,
                storage_root,
            )?;
            return Ok(Box::new(sandbox));
        }
        if let Some(sv) = state.downcast_ref::<StratoVirtPausedState>() {
            if !ConfigManager::global_config().vmm_enabled(STRATOVIRT_BACKEND) {
                bail!("paused sandbox requires disabled driver stratovirt");
            }
            let sandbox = StratoVirtSandbox::from_paused_state(
                sv,
                sandbox_id,
                envd_access_token,
                storage_root,
            )?;
            return Ok(Box::new(sandbox));
        }
        if !ConfigManager::global_config().vmm_enabled(FIRECRACKER_BACKEND) {
            bail!("paused sandbox requires disabled driver firecracker");
        }
        self.firecracker
            .build_from_paused_state(sandbox_id, state, envd_access_token, storage_root)
    }
}

fn windows_image_versions_opt(
    versions: &crate::snapshot::WindowsImageVersions,
) -> Option<crate::snapshot::WindowsImageVersions> {
    (versions.windows_build.is_some()
        || versions.virtio_drivers.is_some()
        || versions.stratovirt.is_some())
    .then(|| versions.clone())
}

fn build_windows_fresh_config(
    spec: &WindowsSandboxBuildSpec,
    launch_config: &SandboxLaunchConfig,
) -> Result<StratoVirtWindowsConfig> {
    let global = ConfigManager::global_config();
    ensure!(
        launch_config.extra_drives.iter().all(ExtraDrive::is_volume),
        "Windows supports up to 16 NTFS persistent volumes"
    );
    ensure!(
        spec.envd_version().is_none() || launch_config.envd_access_token.is_some(),
        "Windows envd requires a sandbox access token"
    );
    let template = &spec.template;
    let envd_version = spec.envd_version().map(str::to_owned);
    let control_plane_port = envd_version
        .as_ref()
        .map(|_| global.tools.control_plane_port);
    let mut common = SandboxCommonConfig::from_app_config(global)?;
    common.envd_version = envd_version.clone().unwrap_or_else(|| "0.0.0".into());
    common.control_plane_port = control_plane_port.unwrap_or(0);
    common.rootfs_image_config = Some(OverlaybdConfig {
        image_config_path: template.disk.clone(),
        read_only: false,
        runtime_upper_mode: global.ublk.overlaybd.runtime_upper_mode,
        layers: None,
    });
    common.rootfs_virtual_size = Some(spec.rootfs_virtual_size);
    common.extra_drives = launch_config.extra_drives.clone();
    common.default_workdir = Some(r"C:\workspace".into());
    common.apply_launch_config(launch_config);
    Ok(StratoVirtWindowsConfig {
        common,
        cpu_count: spec.resources.cpu_count,
        memory_mib: spec.resources.memory_mib,
        binary: spec.binary.clone(),
        firmware: template.firmware.clone(),
        variables: template.uefi_vars.clone(),
        disk: template.disk.clone(),
        disk_format: template.disk_format,
        rootfs_virtual_size: spec.rootfs_virtual_size,
        envd_version,
        control_plane_port,
        image_versions: windows_image_versions_opt(&template.image_versions),
        profile: None,
        incoming: spec.boot.clone(),
        pause_root: None,
    })
}

fn build_windows_snapshot_config(
    snapshot: &SnapshotRecord<Arc<SnapshotHandle>>,
    launch_config: &SandboxLaunchConfig,
) -> Result<StratoVirtWindowsConfig> {
    let global = ConfigManager::global_config();
    ensure!(
        launch_config.extra_drives.iter().all(ExtraDrive::is_volume),
        "Windows supports up to 16 NTFS persistent volumes"
    );
    let manifest = snapshot.manifest.runtime_manifest();
    ensure!(
        manifest.backend == STRATOVIRT_BACKEND,
        "Windows snapshot must use the StratoVirt backend"
    );
    let windows = manifest
        .windows
        .as_ref()
        .context("snapshot has no Windows boot profile")?;
    let profile = &windows.profile;
    ensure!(
        profile.envd_version.is_none() || launch_config.envd_access_token.is_some(),
        "Windows envd requires a sandbox access token"
    );
    let binary = global
        .stratovirt_binary_path()
        .context("stratovirt is not configured")?
        .to_path_buf();
    let mut common = SandboxCommonConfig::from_app_config(global)?;
    common.envd_version = profile
        .envd_version
        .clone()
        .unwrap_or_else(|| "0.0.0".into());
    common.control_plane_port = profile.control_plane_port.unwrap_or(0);
    common.rootfs_image_config = Some(OverlaybdConfig {
        layers: Some(manifest.rootfs.layers.clone()),
        image_config_path: manifest.rootfs.image_config_path.clone(),
        read_only: false,
        runtime_upper_mode: global.ublk.overlaybd.runtime_upper_mode,
    });
    common.rootfs_virtual_size = Some(manifest.rootfs.virtual_size);
    common.extra_drives = launch_config.extra_drives.clone();
    common.default_workdir = Some(r"C:\workspace".into());
    common.apply_launch_config(launch_config);
    let disk = windows.disk.path.clone();
    let incoming = match profile.boot_kind {
        crate::snapshot::WindowsBootKind::Memory => Some(BootFiles {
            state: windows
                .state
                .clone()
                .context("Windows memory snapshot is missing state path")?,
            memory: windows
                .memory
                .clone()
                .context("Windows memory snapshot is missing memory path")?,
        }),
        crate::snapshot::WindowsBootKind::Cold => None,
    };
    Ok(StratoVirtWindowsConfig {
        common,
        cpu_count: snapshot.config.resources.cpu_count,
        memory_mib: snapshot.config.resources.memory_mib,
        binary,
        firmware: windows.firmware.clone(),
        variables: windows.variables.clone(),
        disk,
        disk_format: profile.disk.format,
        rootfs_virtual_size: manifest.rootfs.virtual_size,
        envd_version: profile.envd_version.clone(),
        control_plane_port: profile.control_plane_port,
        image_versions: profile.image_versions.clone(),
        profile: Some(profile.clone()),
        incoming,
        pause_root: None,
    })
}

fn build_stratovirt_fresh_config(
    build_spec: &FreshSandboxBuildSpec,
    launch_config: &SandboxLaunchConfig,
) -> Result<StratoVirtSandboxConfig> {
    let global = ConfigManager::global_config();
    let mut common = SandboxCommonConfig::from_app_config(global)?;
    common.rootfs_image_config = Some(OverlaybdConfig {
        layers: build_spec.layers.clone(),
        image_config_path: build_spec.image_config_path.clone(),
        read_only: false,
        runtime_upper_mode: global.ublk.overlaybd.runtime_upper_mode,
    });
    common.rootfs_virtual_size = if build_spec.resources.disk_size_mib == 0 {
        None
    } else {
        Some(u64::from(build_spec.resources.disk_size_mib) * 1024 * 1024)
    };
    common.extra_drives = build_spec.extra_drives.clone();
    common.env_vars =
        (!build_spec.context.env_vars.is_empty()).then_some(build_spec.context.env_vars.clone());
    common.default_workdir = Some(build_spec.context.workdir.clone());
    common.default_user = build_spec.context.user.clone();
    let allowed = global
        .firecracker
        .allowed_extra_boot_args_prefixes
        .as_deref()
        .unwrap_or_default();
    let extra_boot_args = crate::sandbox::linux_boot::filter_extra_boot_args(
        build_spec.extra_boot_args.as_deref(),
        allowed,
    );
    common.apply_launch_config(launch_config);
    Ok(StratoVirtSandboxConfig {
        common,
        cpu_count: build_spec.resources.cpu_count,
        memory_mib: build_spec.resources.memory_mib,
        kernel: global.resolved_kernel_image_path(),
        binary: global
            .stratovirt_binary_path()
            .context("stratovirt is not configured")?
            .to_path_buf(),
        extra_boot_args,
        recording: false,
    })
}

pub(crate) fn build_template_fresh_stratovirt(
    input: TemplateFreshSandbox,
) -> Result<StratoVirtSandbox> {
    let build_spec = FreshSandboxBuildSpec {
        layers: None,
        image_config_path: input.launch_rootfs_path,
        context: input.context,
        resources: input.resources,
        extra_drives: Vec::new(),
        extra_boot_args: None,
    };
    let launch = SandboxLaunchConfig::new(input.sandbox_id, input.build_snapshot_id.to_string())
        .with_team(input.team_id)
        .with_image_configs(&input.image_configs);
    let config = build_stratovirt_fresh_config(&build_spec, &launch)?;
    StratoVirtSandbox::new(config, input.sandbox_id, None)
}

pub(crate) fn build_template_snapshot_stratovirt(
    input: TemplateSnapshotSandbox,
) -> Result<StratoVirtSandbox> {
    let launch = SandboxLaunchConfig::new(input.sandbox_id, input.build_snapshot_id.to_string())
        .with_team(input.team_id)
        .with_image_configs(&input.image_configs);
    StratoVirtSandbox::from_snapshot(&input.base_snapshot, &launch, None)
}

/// Inputs for constructing a temporary image-based template build sandbox.
pub(crate) struct TemplateFreshSandbox {
    pub sandbox_id: SandboxId,
    pub team_id: TeamId,
    pub build_snapshot_id: SnapshotId,
    pub launch_rootfs_path: PathBuf,
    pub image_configs: ImageConfigs,
    pub context: CommandContext,
    pub resources: crate::types::SandboxResources,
    pub cpu_config_json: Option<String>,
}

/// Inputs for constructing a temporary derived-template build sandbox.
pub(crate) struct TemplateSnapshotSandbox {
    pub sandbox_id: SandboxId,
    pub team_id: TeamId,
    pub build_snapshot_id: SnapshotId,
    pub base_snapshot: SnapshotRecord<Arc<SnapshotHandle>>,
    pub image_configs: ImageConfigs,
}

pub(crate) fn build_template_fresh_sandbox(
    input: TemplateFreshSandbox,
) -> Result<FirecrackerSandbox> {
    let user_image_config = OverlaybdConfig {
        layers: None,
        image_config_path: input.launch_rootfs_path,
        read_only: false,
        runtime_upper_mode: overlaybd::config::UpperMode::LogStructured,
    };
    let mut config =
        FirecrackerSandboxConfig::from_global_config_with_user_image(user_image_config)
            .context("load sandbox config for snapshot build")?;
    config.vcpu_count = input.resources.cpu_count;
    config.mem_size_mib = input.resources.memory_mib;
    config.common.cpu_config_json = input.cpu_config_json;
    config.common.sandbox.env_vars =
        (!input.context.env_vars.is_empty()).then_some(input.context.env_vars);
    config.common.sandbox.default_user = input.context.user;
    config.common.sandbox.default_workdir = Some(input.context.workdir);
    let launch_config =
        SandboxLaunchConfig::new(input.sandbox_id, input.build_snapshot_id.to_string())
            .with_team(input.team_id)
            .with_image_configs(&input.image_configs);
    config = config.apply_launch_config(&launch_config);
    FirecrackerSandbox::new(config, input.sandbox_id, None)
}

pub(crate) fn build_template_snapshot_sandbox(
    input: TemplateSnapshotSandbox,
) -> Result<FirecrackerSandbox> {
    let launch_config =
        SandboxLaunchConfig::new(input.sandbox_id, input.build_snapshot_id.to_string())
            .with_team(input.team_id)
            .with_image_configs(&input.image_configs);
    FirecrackerSandbox::from_snapshot(&input.base_snapshot, &launch_config, None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vmm_stratovirt_snapshot_routing_follows_capture_not_default() {
        let both = vec!["firecracker".to_string(), "stratovirt".to_string()];
        assert_eq!(
            select_snapshot_driver("", "firecracker", &both).unwrap(),
            "firecracker"
        );
        assert_eq!(
            select_snapshot_driver("stratovirt", "firecracker", &both).unwrap(),
            "stratovirt"
        );
        assert_eq!(
            select_snapshot_driver("firecracker", "stratovirt", &both).unwrap(),
            "firecracker"
        );
        assert!(
            select_snapshot_driver("stratovirt", "firecracker", &["firecracker".to_string()])
                .is_err()
        );
        assert!(select_snapshot_driver("qemu", "firecracker", &both).is_err());
    }

    #[test]
    fn vmm_stratovirt_paused_state_tag_classification() {
        assert_eq!(
            paused_state_backend_tag(&serde_json::json!({"backend": "stratovirt", "version": 2}))
                .unwrap(),
            Some("stratovirt")
        );
        assert_eq!(
            paused_state_backend_tag(&serde_json::json!({"common": {}})).unwrap(),
            None
        );
        assert!(paused_state_backend_tag(&serde_json::json!({"backend": "qemu"})).is_err());
        assert!(paused_state_backend_tag(&serde_json::json!([])).is_err());
    }
}

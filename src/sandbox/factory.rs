//! Node-level sandbox factory and typed temporary constructors.
//!
//! The node factory chooses a VMM when constructing a fresh sandbox and
//! dispatches snapshot restores by their recorded backend. Initially only
//! Firecracker is accepted.

use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use anyhow::{bail, Context, Result};
use serde_json::Value;

use crate::cfg::ConfigManager;
use crate::sandbox::backend::{PausedSandboxState, SandboxBackend, SandboxBackendFactory};
use crate::sandbox::firecracker::{
    FirecrackerSandbox, FirecrackerSandboxConfig, FirecrackerSandboxFactory,
};
use crate::sandbox::stratovirt::{
    StratoVirtPausedState, StratoVirtSandbox, StratoVirtSandboxConfig,
};
use crate::sandbox::{
    EnvdAccessToken, FreshSandboxBuildSpec, OverlaybdConfig, SandboxCommonConfig,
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

    fn build_from_snapshot(
        &self,
        snapshot: &SnapshotRecord<Arc<SnapshotHandle>>,
        launch_config: SandboxLaunchConfig,
        storage_root: &Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        let backend = snapshot.manifest.runtime_manifest().backend.as_str();
        let config = ConfigManager::global_config();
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
            Some(STRATOVIRT_BACKEND) => Ok(Arc::new(StratoVirtPausedState::decode(state)?)),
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

//! Node-level sandbox factory and typed temporary constructors.
//!
//! The node factory chooses a VMM when constructing a fresh sandbox and
//! dispatches snapshot restores by their recorded backend. Initially only
//! Firecracker is accepted.

use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use anyhow::{bail, Context, Result};
use serde_json::Value;

use crate::sandbox::backend::{PausedSandboxState, SandboxBackend, SandboxBackendFactory};
use crate::sandbox::firecracker::{
    FirecrackerSandbox, FirecrackerSandboxConfig, FirecrackerSandboxFactory,
};
use crate::sandbox::{
    EnvdAccessToken, FreshSandboxBuildSpec, OverlaybdConfig, SandboxLaunchConfig,
};
use crate::snapshot::{
    CommandContext, SnapshotHandle, SnapshotId, SnapshotRecord, FIRECRACKER_BACKEND,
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
        self.firecracker
            .build(build_spec, launch_config, storage_root)
    }

    fn build_from_snapshot(
        &self,
        snapshot: &SnapshotRecord<Arc<SnapshotHandle>>,
        launch_config: SandboxLaunchConfig,
        storage_root: &Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        let backend = snapshot.manifest.runtime_manifest().backend.as_str();
        if backend != FIRECRACKER_BACKEND {
            bail!(
                "snapshot '{}' uses unsupported sandbox backend '{}'",
                snapshot.id,
                backend
            );
        }
        self.firecracker
            .build_from_snapshot(snapshot, launch_config, storage_root)
    }

    fn decode_paused_state(&self, state: Value) -> Result<Arc<dyn PausedSandboxState>> {
        self.firecracker.decode_paused_state(state)
    }

    fn build_from_paused_state(
        &self,
        sandbox_id: SandboxId,
        state: &dyn PausedSandboxState,
        envd_access_token: Option<EnvdAccessToken>,
        storage_root: &Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        self.firecracker
            .build_from_paused_state(sandbox_id, state, envd_access_token, storage_root)
    }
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

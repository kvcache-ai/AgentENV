//! Factory for creating [`LingcoreSandbox`] instances.

use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
use serde_json::Value;

use crate::cfg::ConfigManager;
use crate::sandbox::backend::{PausedSandboxState, SandboxBackend, SandboxBackendFactory};
use crate::sandbox::lingcore::config::LingcoreSandboxConfig;
use crate::sandbox::lingcore::sandbox::{LingcorePausedState, LingcoreSandbox};
use crate::sandbox::{
    EnvdAccessToken, FreshSandboxBuildSpec, OverlaybdConfig, SandboxLaunchConfig,
};
use crate::snapshot::{SnapshotHandle, SnapshotRecord};
use crate::types::SandboxId;

pub struct LingcoreSandboxFactory;

impl LingcoreSandboxFactory {
    pub fn new() -> Self {
        Self
    }
}

impl Default for LingcoreSandboxFactory {
    fn default() -> Self {
        Self::new()
    }
}

impl SandboxBackendFactory for LingcoreSandboxFactory {
    fn build(
        &self,
        build_spec: FreshSandboxBuildSpec,
        launch_config: SandboxLaunchConfig,
        storage_root: &Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        let user_image_config = OverlaybdConfig {
            layers: build_spec.layers,
            image_config_path: build_spec.image_config_path,
            read_only: false,
            runtime_upper_mode: overlaybd::config::UpperMode::LogStructured,
        };
        let mut config = LingcoreSandboxConfig::from_app_config_with_user_image(
            ConfigManager::global_config(),
            user_image_config,
        )?;
        config.common.vcpu_count = build_spec.resources.cpu_count;
        config.common.mem_size_mib = build_spec.resources.memory_mib;
        config.common.sandbox.rootfs_virtual_size = if build_spec.resources.disk_size_mib == 0 {
            None
        } else {
            Some(
                u64::from(build_spec.resources.disk_size_mib)
                    .checked_mul(1024 * 1024)
                    .context("requested rootfs size overflows bytes")?,
            )
        };
        config.common.sandbox.extra_drives = build_spec.extra_drives;
        let allowed_prefixes = ConfigManager::global_config()
            .firecracker
            .allowed_extra_boot_args_prefixes
            .clone();
        if let Some(extra_boot_args) = crate::sandbox::filter_extra_boot_args(
            build_spec.extra_boot_args.as_deref(),
            allowed_prefixes.as_deref().unwrap_or_default(),
        ) {
            config.boot_args = Some(match config.boot_args.take() {
                Some(existing) => format!("{existing} {extra_boot_args}"),
                None => extra_boot_args,
            });
        }
        config.common.sandbox.env_vars = (!build_spec.context.env_vars.is_empty())
            .then_some(build_spec.context.env_vars.clone());
        config.common.sandbox.default_workdir = Some(build_spec.context.workdir.clone());
        config.common.sandbox.default_user = build_spec.context.user.clone();
        let config = config.apply_launch_config(&launch_config);
        let sandbox = LingcoreSandbox::new(config, launch_config.sandbox_id, Some(storage_root))?;
        Ok(Box::new(sandbox))
    }

    fn build_from_snapshot(
        &self,
        snapshot: &SnapshotRecord<Arc<SnapshotHandle>>,
        launch_config: SandboxLaunchConfig,
        storage_root: &Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        let sandbox = LingcoreSandbox::from_snapshot(snapshot, &launch_config, Some(storage_root))?;
        Ok(Box::new(sandbox))
    }

    fn decode_paused_state(&self, state: Value) -> Result<Arc<dyn PausedSandboxState>> {
        Ok(Arc::new(LingcorePausedState::decode(state)?))
    }

    fn build_from_paused_state(
        &self,
        sandbox_id: SandboxId,
        state: &dyn PausedSandboxState,
        envd_access_token: Option<EnvdAccessToken>,
        storage_root: &Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        let paused_state = state
            .downcast_ref::<LingcorePausedState>()
            .context("The provided PausedSandboxState is not a lingcore paused state")?;
        let sandbox = LingcoreSandbox::from_paused_state(
            paused_state,
            sandbox_id,
            envd_access_token,
            storage_root,
        )?;
        Ok(Box::new(sandbox))
    }
}

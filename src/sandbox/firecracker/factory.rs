//! Factory for creating FirecrackerSandbox instances.
//!
//! This module implements the [`FirecrackerSandboxFactory`] which creates instances of [`FirecrackerSandbox`] by
//! reading configuration from the global [`ConfigManager`]. It also handles
//! launches from committed snapshots and resumes from snapshot configs.

use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};
use serde_json::Value;

use super::config::FirecrackerSandboxConfig;
use super::sandbox::{FirecrackerPausedState, FirecrackerSandbox};
use crate::cfg::ConfigManager;
use crate::sandbox::backend::{PausedSandboxState, SandboxBackend, SandboxBackendFactory};
use crate::sandbox::factory::filter_extra_boot_args;
use crate::sandbox::{
    EnvdAccessToken, FreshSandboxBuildSpec, OverlaybdConfig, SandboxLaunchConfig,
};
use crate::snapshot::{SnapshotHandle, SnapshotRecord};
use crate::types::SandboxId;

pub struct FirecrackerSandboxFactory {
    cpu_config_arc: Option<Arc<RwLock<Option<String>>>>,
}

impl FirecrackerSandboxFactory {
    /// Configure a dedicated server before spawning node services.
    pub fn configure_benchmark_worker() -> Result<()> {
        super::benchmark::pretouch_binary()?;
        super::benchmark::configure()
    }

    pub fn new() -> Self {
        Self {
            cpu_config_arc: None,
        }
    }

    pub fn with_cpu_config(arc: Arc<RwLock<Option<String>>>) -> Self {
        Self {
            cpu_config_arc: Some(arc),
        }
    }
}

impl Default for FirecrackerSandboxFactory {
    fn default() -> Self {
        Self::new()
    }
}

impl SandboxBackendFactory for FirecrackerSandboxFactory {
    fn build(
        &self,
        build_spec: FreshSandboxBuildSpec,
        launch_config: SandboxLaunchConfig,
        storage_root: &Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        let user_image_config = OverlaybdConfig {
            layers: build_spec.layers.clone(),
            image_config_path: build_spec.image_config_path.clone(),
            read_only: false,
            runtime_upper_mode: overlaybd::config::UpperMode::LogStructured,
        };
        let mut config =
            FirecrackerSandboxConfig::from_global_config_with_user_image(user_image_config)?;
        config.vcpu_count = build_spec.resources.cpu_count;
        config.mem_size_mib = build_spec.resources.memory_mib;
        config.common.sandbox.apply_build_spec(&build_spec)?;
        let allowed_extra_boot_args_prefixes = ConfigManager::global_config()
            .firecracker
            .allowed_extra_boot_args_prefixes
            .as_deref()
            .unwrap_or_default();
        if let Some(extra_boot_args) = filter_extra_boot_args(
            build_spec.extra_boot_args.as_deref(),
            allowed_extra_boot_args_prefixes,
        ) {
            config.boot_args = Some(match config.boot_args.take() {
                Some(existing) => format!("{existing} {extra_boot_args}"),
                None => extra_boot_args,
            });
        }
        config.common.cpu_config_json = self
            .cpu_config_arc
            .as_ref()
            .and_then(|arc| arc.read().unwrap().clone());
        let config = config.apply_launch_config(&launch_config);
        let sandbox =
            FirecrackerSandbox::new(config, launch_config.sandbox_id, Some(storage_root))?;
        Ok(Box::new(sandbox))
    }

    fn build_from_snapshot(
        &self,
        snapshot: &SnapshotRecord<Arc<SnapshotHandle>>,
        launch_config: SandboxLaunchConfig,
        storage_root: &Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        let sandbox =
            FirecrackerSandbox::from_snapshot(snapshot, &launch_config, Some(storage_root))?;
        Ok(Box::new(sandbox))
    }

    fn decode_paused_state(&self, state: Value) -> Result<Arc<dyn PausedSandboxState>> {
        Ok(Arc::new(FirecrackerPausedState::decode(state)?))
    }

    fn build_from_paused_state(
        &self,
        sandbox_id: SandboxId,
        state: &dyn PausedSandboxState,
        envd_access_token: Option<EnvdAccessToken>,
        storage_root: &Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        let paused_state = state
            .downcast_ref::<FirecrackerPausedState>()
            .context("The provided PausedSandboxState is not a Firecracker paused state")?;
        let sandbox = FirecrackerSandbox::from_paused_state(
            paused_state,
            sandbox_id,
            envd_access_token,
            storage_root,
        )?;
        Ok(Box::new(sandbox))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use crate::sandbox::{PausedSandboxState, RuntimeArtifactSet};

    #[derive(Debug)]
    struct WrongPausedState;

    impl PausedSandboxState for WrongPausedState {
        fn encode(&self) -> Result<Value> {
            Ok(Value::Null)
        }

        fn runtime_artifacts(&self) -> RuntimeArtifactSet {
            RuntimeArtifactSet::empty()
        }
    }

    #[test]
    fn build_from_paused_state_rejects_wrong_snapshot_type() {
        let factory = FirecrackerSandboxFactory::new();
        let state: Arc<dyn PausedSandboxState> = Arc::new(WrongPausedState);

        match factory.build_from_paused_state(
            SandboxId::new(),
            state.as_ref(),
            None,
            Path::new("/tmp/test-runtime"),
        ) {
            Ok(_) => panic!("wrong snapshot type should fail"),
            Err(err) => assert!(err.to_string().contains("not a Firecracker paused state")),
        }
    }
}

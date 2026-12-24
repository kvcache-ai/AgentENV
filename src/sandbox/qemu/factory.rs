//! Factory for QEMU sandboxes: cold boots, launches from committed snapshots,
//! and resumes of their own paused states.

use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
use serde_json::Value;

use super::config::QemuSandboxConfig;
use super::sandbox::{QemuPausedState, QemuSandbox};
use crate::cfg::ConfigManager;
use crate::sandbox::backend::{PausedSandboxState, SandboxBackend, SandboxBackendFactory};
use crate::sandbox::{EnvdAccessToken, FreshSandboxBuildSpec, SandboxLaunchConfig};
use crate::snapshot::{SnapshotHandle, SnapshotRecord};
use crate::types::SandboxId;

#[derive(Clone, Copy, Debug, Default)]
pub struct QemuSandboxFactory;

impl SandboxBackendFactory for QemuSandboxFactory {
    fn build(
        &self,
        build_spec: FreshSandboxBuildSpec,
        launch_config: SandboxLaunchConfig,
        storage_root: &Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        let config =
            QemuSandboxConfig::from_build_spec(ConfigManager::global_config(), &build_spec)?
                .apply_launch_config(&launch_config);
        Ok(Box::new(QemuSandbox::new(
            config,
            launch_config.sandbox_id,
            storage_root,
        )?))
    }

    fn build_from_snapshot(
        &self,
        snapshot: &SnapshotRecord<Arc<SnapshotHandle>>,
        launch_config: SandboxLaunchConfig,
        storage_root: &Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        Ok(Box::new(QemuSandbox::from_snapshot(
            snapshot,
            &launch_config,
            storage_root,
        )?))
    }

    fn decode_paused_state(&self, state: Value) -> Result<Arc<dyn PausedSandboxState>> {
        Ok(Arc::new(QemuPausedState::decode(state)?))
    }

    fn build_from_paused_state(
        &self,
        sandbox_id: SandboxId,
        state: &dyn PausedSandboxState,
        envd_access_token: Option<EnvdAccessToken>,
        storage_root: &Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        let paused_state = state
            .downcast_ref::<QemuPausedState>()
            .context("The provided PausedSandboxState is not a QEMU paused state")?;
        Ok(Box::new(QemuSandbox::from_paused_state(
            paused_state,
            sandbox_id,
            envd_access_token,
            storage_root,
        )?))
    }
}

//! Factory for QEMU sandboxes. QEMU sandboxes only cold boot: they cannot
//! be captured, so there are no snapshots or paused states to restore.

use std::path::Path;
use std::sync::Arc;

use anyhow::{bail, Result};
use serde_json::Value;

use super::config::QemuSandboxConfig;
use super::sandbox::QemuSandbox;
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
        _snapshot: &SnapshotRecord<Arc<SnapshotHandle>>,
        _launch_config: SandboxLaunchConfig,
        _storage_root: &Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        bail!("QEMU sandboxes cannot launch snapshots yet")
    }

    fn decode_paused_state(&self, _state: Value) -> Result<Arc<dyn PausedSandboxState>> {
        bail!("QEMU sandboxes cannot be paused yet")
    }

    fn build_from_paused_state(
        &self,
        _sandbox_id: SandboxId,
        _state: &dyn PausedSandboxState,
        _envd_access_token: Option<EnvdAccessToken>,
        _storage_root: &Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        bail!("QEMU sandboxes cannot be paused yet")
    }
}

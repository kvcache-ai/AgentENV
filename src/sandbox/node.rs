//! Node-level runtime selection and lifecycle helpers.
//!
//! These functions keep Firecracker provisioning, process-pool lifecycle,
//! work-root ownership and version probing behind the sandbox construction
//! layer so callers do not reach into the concrete driver.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tracing::info;

use crate::cfg::{AppConfig, ConfigManager};
use crate::sandbox::firecracker::snapshot_free_slots;
use crate::sandbox::{FirecrackerPool, SandboxExecutor};
use crate::snapshot::{SnapshotHandle, SnapshotRecord, SnapshotRuntimeVersions};

/// Resolve the Firecracker executable configured for this node.
pub fn firecracker_binary_path() -> PathBuf {
    ConfigManager::global_config().resolved_firecracker_binary_path()
}

/// Resolve the node's Firecracker work root (temporary per-sandbox directories).
pub fn firecracker_work_root(config: &AppConfig) -> Result<PathBuf> {
    config
        .firecracker
        .work_dir
        .clone()
        .context("Firecracker work root")
}

/// Resolve the CPU template helper executable for this node.
pub fn cpu_template_helper(config: &AppConfig) -> Option<PathBuf> {
    config.resolved_cpu_template_helper()
}

/// Prime warm VMM processes before serving requests.
pub async fn prime_pools(timeout: Duration) -> Result<()> {
    FirecrackerPool::prime(timeout).await
}

/// Shut down node-owned warm VMM pools.
pub async fn shutdown_pools() -> Result<()> {
    if let Some(pool) = FirecrackerPool::global() {
        info!(target: "agentenv", "shutting down firecracker pool");
        pool.shutdown().await?;
    }
    Ok(())
}

/// Runtime versions recorded for newly started sandboxes on this node.
pub fn configured_runtime_versions() -> SnapshotRuntimeVersions {
    let config = ConfigManager::global_config();
    SnapshotRuntimeVersions::new(
        config.resolved_kernel_version().to_string(),
        config.resolved_firecracker_version().to_string(),
        config.envd.version.clone(),
        config.resolved_tools_version().to_string(),
    )
}

/// Probe runtime versions from a running template-build sandbox.
pub async fn probe_build_runtime_versions(
    sandbox: &impl SandboxExecutor,
    tools_drive_version: String,
) -> Result<SnapshotRuntimeVersions> {
    super::runtime_versions::probe_runtime_versions(
        sandbox,
        firecracker_binary_path(),
        tools_drive_version,
    )
    .await
}

/// Number of launch-time drives a resolved snapshot can still accept.
pub fn snapshot_free_drive_slots(snapshot: &SnapshotRecord<Arc<SnapshotHandle>>) -> usize {
    snapshot_free_slots(snapshot.manifest.runtime_manifest())
}

/// Directory validation helper shared by startup recovery.
pub fn is_firecracker_work_dir(path: &Path) -> bool {
    path.exists()
}

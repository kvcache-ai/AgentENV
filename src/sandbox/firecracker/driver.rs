//! Firecracker implementation of the private VMM driver contract.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use firecracker_client::models::drive::IoEngine;
use futures::future::BoxFuture;
use nix::libc;
use nix::unistd::Pid;
use overlaybd::config::OverlaybdCompactOutput;
use tempfile::TempDir;
use tracing::{debug, warn};

use super::clear_policy::ClearPolicy;
use super::config::{
    create_firecracker_work_dir, fresh_cpu_config, logging_enabled, FirecrackerCommonConfig,
    FirecrackerRuntimePolicy, FirecrackerSandboxConfig, FirecrackerSnapshotConfig,
};
use super::instance::ClearDirtyMemoryOutcome;
use super::pool::{warm_stdio_paths, FirecrackerPool};
use super::FirecrackerInstance;
use crate::cfg::ConfigManager;
use crate::layer::LayerChain;
use crate::sandbox::config::MAX_EXTRA_DRIVES;
use crate::sandbox::driver::{
    AcquiredMachine, LaunchKind, MachineInput, MachineSnapshot, ManifestIdentity, MemoryPlan,
    PausedDisksCapture, PausedMachineCapture, RootfsPlan, RootfsRuntimeMode, StopOutcome,
    VmmDriver,
};
use crate::sandbox::engine::has_writable_persistent_volumes;
use crate::sandbox::extra_drive::{DriveMount, ExtraDrivePrepareMode};
use crate::sandbox::linux_boot::{
    append_boot_arg, build_drives_boot_arg, mounts_after_boot, GUEST_ARP_NOTIFY_BOOT_ARG,
};
use crate::sandbox::memory_snapshot::{
    advance_runtime_memory_baseline, capture_memory_snapshot, save_paused_memory,
    DeferredMemoryLayerReclaim, DirtyMemoryRanges, MemoryCaptureMode,
};
use crate::sandbox::network::SandboxNetworkPolicy;
use crate::sandbox::overlaybd_snapshot::canonicalized_runtime_owned_roots;
use crate::sandbox::ublk::UblkDeviceManager;
use crate::sandbox::{
    backend::{
        PausedSandboxState, SandboxBackend, SandboxCaptureError, SandboxCaptureResult,
        SandboxForkSpec,
    },
    CustomExtensionParams, ExtraDrive, GuestMetadata, SandboxLaunchConfig,
};
use crate::snapshot::{SnapshotHandle, SnapshotRuntimeManifest, FIRECRACKER_BACKEND};
use crate::types::{
    ExtraDriveKind, RuntimeArtifactSet, SandboxId, ROOTFS_DRIVE_ID, USER_ROOTFS_DRIVE_ID,
    VOLUME_DRIVE_SLOT_PREFIX,
};

// ── Constants ────────────────────────────────────────────────────────────────

pub(super) const VM_STATE_FILE_NAME: &str = "vm_state.bin";
pub(super) const ROOTFS_DRIVE_PATH: &str = "rootfs.ext4";
pub(super) const USER_ROOTFS_DRIVE_PATH: &str = "user-rootfs";

/// Firecracker's `TokenBucket::size` is the number of tokens replenished every
/// `refill_time`, not a per-second rate. Pinning the refill period to 1000 ms
/// makes the configured `*_per_sec` values equal the sustained per-second rate.
pub(super) const RATE_LIMIT_REFILL_TIME_MS: i64 = 1000;

pub(super) const VOLUME_DRIVE_PLACEHOLDER_SIZE: u64 = 4096;

pub(super) fn bandwidth_bucket(
    cfg: &crate::cfg::DiskRateLimitConfig,
) -> Result<Option<Box<firecracker_client::models::TokenBucket>>> {
    if cfg.bandwidth_bytes_per_sec == 0 {
        return Ok(None);
    }
    let size = i64::try_from(cfg.bandwidth_bytes_per_sec)
        .context("disk bandwidth_bytes_per_sec exceeds Firecracker's i64 range")?;
    let mut bw = firecracker_client::models::TokenBucket::new(RATE_LIMIT_REFILL_TIME_MS, size);
    if cfg.bandwidth_burst_bytes > 0 {
        bw.one_time_burst = Some(
            i64::try_from(cfg.bandwidth_burst_bytes)
                .context("disk bandwidth_burst_bytes exceeds Firecracker's i64 range")?,
        );
    }
    Ok(Some(Box::new(bw)))
}

pub(super) fn ops_bucket(
    cfg: &crate::cfg::DiskRateLimitConfig,
) -> Result<Option<Box<firecracker_client::models::TokenBucket>>> {
    if cfg.iops == 0 {
        return Ok(None);
    }
    let size = i64::try_from(cfg.iops).context("disk iops exceeds Firecracker's i64 range")?;
    let mut ops = firecracker_client::models::TokenBucket::new(RATE_LIMIT_REFILL_TIME_MS, size);
    if cfg.iops_burst > 0 {
        ops.one_time_burst = Some(
            i64::try_from(cfg.iops_burst)
                .context("disk iops_burst exceeds Firecracker's i64 range")?,
        );
    }
    Ok(Some(Box::new(ops)))
}

pub(super) fn build_disk_rate_limiter(
    cfg: &crate::cfg::DiskRateLimitConfig,
) -> Result<Option<Box<firecracker_client::models::RateLimiter>>> {
    if !cfg.enabled {
        return Ok(None);
    }
    let bandwidth = bandwidth_bucket(cfg)?;
    let ops = ops_bucket(cfg)?;
    if bandwidth.is_none() && ops.is_none() {
        return Ok(None);
    }
    let mut rl = firecracker_client::models::RateLimiter::new();
    rl.bandwidth = bandwidth;
    rl.ops = ops;
    Ok(Some(Box::new(rl)))
}

pub(super) fn disabled_bucket() -> Box<firecracker_client::models::TokenBucket> {
    Box::new(firecracker_client::models::TokenBucket::new(0, 0))
}

pub(super) fn reconcile_disk_rate_limiter(
    cfg: &crate::cfg::DiskRateLimitConfig,
) -> Result<Box<firecracker_client::models::RateLimiter>> {
    let (bandwidth, ops) = if cfg.enabled {
        (bandwidth_bucket(cfg)?, ops_bucket(cfg)?)
    } else {
        (None, None)
    };
    let mut rl = firecracker_client::models::RateLimiter::new();
    rl.bandwidth = Some(bandwidth.unwrap_or_else(disabled_bucket));
    rl.ops = Some(ops.unwrap_or_else(disabled_bucket));
    Ok(Box::new(rl))
}

pub(super) fn volume_drive_slot_id(index: usize) -> String {
    format!("{VOLUME_DRIVE_SLOT_PREFIX}{index}")
}

/// Reserved slots not occupied by attached drives.
pub(crate) fn snapshot_free_slots(manifest: &SnapshotRuntimeManifest) -> usize {
    manifest.free_drive_slots()
}

/// Validate launch-time drive additions against the captured Firecracker layout.
pub(super) fn validate_snapshot_launch_drives(
    manifest: &SnapshotRuntimeManifest,
    launch_config: &SandboxLaunchConfig,
) -> Result<()> {
    let free_slots = snapshot_free_slots(manifest);
    anyhow::ensure!(
        launch_config.extra_drives.len() <= free_slots,
        "snapshot supports at most {} launch-time drives, requested {}",
        free_slots,
        launch_config.extra_drives.len()
    );
    anyhow::ensure!(
        launch_config
            .extra_drives
            .iter()
            .all(ExtraDrive::uses_reserved_slot)
            && launch_config
                .extra_drives
                .is_sorted_by_key(ExtraDrive::is_volume),
        "launch-time drives must use reserved slots, with attached drives before volumes"
    );
    Ok(())
}

// ── Pause/dirty state ────────────────────────────────────────────────────────

/// Tracks whether a paused sandbox has dirty memory awaiting CLEAR before
/// in-place resume, or became unrecoverable after a failed/cancelled clear.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) enum PauseMemoryClearState {
    #[default]
    Idle,
    PendingClear,
    BaselinePoisoned,
}

/// Firecracker paused state: the serialized snapshot config plus identity-free
/// continuation data. Kept as a compatibility type for existing records.
#[derive(Clone, Debug)]
pub struct FirecrackerPausedState {
    snapshot_config: FirecrackerSnapshotConfig,
}

impl FirecrackerPausedState {
    pub fn new(snapshot_config: FirecrackerSnapshotConfig) -> Self {
        Self { snapshot_config }
    }

    pub fn decode(state: serde_json::Value) -> Result<Self> {
        let snapshot_config: FirecrackerSnapshotConfig =
            serde_json::from_value(state).context("deserialize Firecracker paused state")?;
        snapshot_config
            .validate_persisted()
            .context("validate Firecracker paused state artifacts")?;
        Ok(Self::new(snapshot_config))
    }

    pub fn snapshot_config(&self) -> &FirecrackerSnapshotConfig {
        &self.snapshot_config
    }
}

impl PausedSandboxState for FirecrackerPausedState {
    fn control_plane_port(&self) -> Option<u16> {
        let port = self.snapshot_config.common.sandbox.control_plane_port;
        (port != 0).then_some(port)
    }

    fn encode(&self) -> Result<serde_json::Value> {
        serde_json::to_value(&self.snapshot_config).context("serialize Firecracker paused state")
    }

    fn runtime_artifacts(&self) -> RuntimeArtifactSet {
        RuntimeArtifactSet::from_overlaybd_image_configs(
            crate::sandbox::config::rootfs_and_extra_drive_image_config_paths(
                &self.snapshot_config.common.sandbox,
            ),
        )
    }
}

// ── Launch mode and driver ───────────────────────────────────────────────────

#[derive(Clone)]
pub(super) enum LaunchMode {
    Fresh(FirecrackerSandboxConfig),
    Snapshot(FirecrackerSnapshotConfig),
    Paused(FirecrackerSnapshotConfig),
}

impl LaunchMode {
    pub(super) fn common(&self) -> &FirecrackerCommonConfig {
        match self {
            LaunchMode::Fresh(config) => &config.common,
            LaunchMode::Snapshot(config) | LaunchMode::Paused(config) => &config.common,
        }
    }

    pub(super) fn validate(&self) -> Result<()> {
        match self {
            LaunchMode::Fresh(config) => config.validate(),
            LaunchMode::Snapshot(config) | LaunchMode::Paused(config) => config.validate(),
        }
    }

    fn kind(&self) -> LaunchKind {
        match self {
            LaunchMode::Fresh(_) => LaunchKind::Fresh,
            LaunchMode::Snapshot(_) => LaunchKind::Snapshot,
            LaunchMode::Paused(_) => LaunchKind::Paused,
        }
    }
}

pub struct FirecrackerDriver {
    pub(super) id: SandboxId,
    pub(super) launch: LaunchMode,
    pub(super) fc_instance: FirecrackerInstance,
    pub(super) runtime_policy: FirecrackerRuntimePolicy,
    pub(super) memory_upper_needs_sealing: bool,
    pub(super) pause_memory_clear_state: PauseMemoryClearState,
    pub(super) clear_policy: ClearPolicy,
    pub(super) memory_layers: LayerChain,
    pub(super) pending_memory_layer_reclaims: Vec<DeferredMemoryLayerReclaim>,
    pub(super) memory_layer_reclaim_task: Option<tokio::task::JoinHandle<()>>,
    initial_guest_drive_mounts: Vec<(usize, ExtraDrive)>,
    initial_workspace: Option<Arc<TempDir>>,
    warm_adopted: bool,
}

// ── FC planning helpers ──────────────────────────────────────────────────────

/// Apply fresh-launch slot arithmetic and return post-boot mounts.
pub(super) fn plan_fresh_launch(
    mut config: FirecrackerSandboxConfig,
) -> Result<(FirecrackerSandboxConfig, Vec<(usize, ExtraDrive)>)> {
    let (mut physical_drives, mut volume_drives): (Vec<_>, Vec<_>) =
        std::mem::take(&mut config.common.sandbox.extra_drives)
            .into_iter()
            .partition(|drive| !drive.uses_reserved_slot());
    // Committed slot drives must take the first slots, before volumes.
    volume_drives.sort_by_key(ExtraDrive::is_volume);
    config.common.physical_extra_drive_count = physical_drives.len();
    config.common.volume_drive_slots = ConfigManager::global_config()
        .volume
        .max_volume_count
        .min(MAX_EXTRA_DRIVES.saturating_sub(config.common.physical_extra_drive_count));
    anyhow::ensure!(
        volume_drives.len() <= config.common.volume_drive_slots,
        "fresh sandbox has {} volumes but only {} reserved volume slots",
        volume_drives.len(),
        config.common.volume_drive_slots
    );
    physical_drives.extend(volume_drives);
    config.common.sandbox.extra_drives = physical_drives;
    let initial_guest_drive_mounts = config
        .common
        .sandbox
        .extra_drives
        .iter()
        .cloned()
        .enumerate()
        .filter(|(_, drive)| mounts_after_boot(drive))
        .collect();
    Ok((config, initial_guest_drive_mounts))
}

pub(super) fn plan_snapshot_config(
    mut snapshot: FirecrackerSnapshotConfig,
    id: SandboxId,
    envd_access_token: Option<crate::sandbox::EnvdAccessToken>,
) -> Result<FirecrackerSnapshotConfig> {
    if snapshot.common.volume_drive_slots == 0 {
        // Legacy snapshots contain every configured extra drive directly.
        snapshot.common.physical_extra_drive_count = snapshot.common.sandbox.extra_drives.len();
    }
    anyhow::ensure!(
        snapshot.common.physical_extra_drive_count <= snapshot.common.sandbox.extra_drives.len(),
        "snapshot records {} physical extra drives but only {} logical drives",
        snapshot.common.physical_extra_drive_count,
        snapshot.common.sandbox.extra_drives.len()
    );
    anyhow::ensure!(
        snapshot.common.sandbox.extra_drives.len() - snapshot.common.physical_extra_drive_count
            <= snapshot.common.volume_drive_slots,
        "snapshot has {} launch-time volume drives but only {} reserved drive slots",
        snapshot.common.sandbox.extra_drives.len() - snapshot.common.physical_extra_drive_count,
        snapshot.common.volume_drive_slots
    );
    // Runtime identity and auth override their values in the source snapshot.
    snapshot
        .common
        .sandbox
        .set_runtime_identity(id, envd_access_token);
    Ok(snapshot)
}

pub(super) fn snapshot_config_from_manifest(
    manifest: &SnapshotRuntimeManifest,
    mut common: FirecrackerCommonConfig,
) -> FirecrackerSnapshotConfig {
    common.sandbox.apply_snapshot_manifest(manifest);
    common.physical_extra_drive_count = manifest.physical_extra_drive_count;
    common.volume_drive_slots = manifest.volume_drive_slots;
    FirecrackerSnapshotConfig {
        common,
        vm_state_path: manifest.vm_state_path.clone(),
        mem_overlaybd_config: crate::sandbox::OverlaybdConfig {
            layers: Some(manifest.memory.layers.clone()),
            image_config_path: manifest.memory.image_config_path.clone(),
            read_only: true,
            runtime_upper_mode: overlaybd::config::UpperMode::LogStructured,
        },
        mem_virtual_size: manifest.memory.virtual_size,
        pack_recording: false,
        memory_startup_pack: manifest.memory_startup_pack.clone(),
    }
}

pub(super) fn snapshot_config_for_fork(
    source: &FirecrackerSnapshotConfig,
    child: &SandboxForkSpec,
) -> Result<FirecrackerSnapshotConfig> {
    let mut snapshot = source.clone();
    if child.replace_drive_ids.is_empty() && child.extra_drives.is_empty() {
        return Ok(snapshot);
    }
    let mut replacement_ids = std::collections::HashSet::new();
    for (drive_id, replacement_id) in &child.replace_drive_ids {
        anyhow::ensure!(
            replacement_ids.insert(replacement_id.clone()),
            "duplicate fork replacement drive {}",
            replacement_id
        );
        let replacement = child
            .extra_drives
            .iter()
            .find(|drive| drive.drive_id() == replacement_id)
            .ok_or_else(|| anyhow::anyhow!("missing fork replacement drive {replacement_id}"))?;
        let index = snapshot
            .common
            .sandbox
            .extra_drives
            .iter()
            .position(|drive| drive.drive_id() == drive_id)
            .ok_or_else(|| anyhow::anyhow!("fork source drive {drive_id} does not exist"))?;
        snapshot.common.sandbox.extra_drives[index] = replacement.clone();
    }
    for drive in &child.extra_drives {
        anyhow::ensure!(
            snapshot
                .common
                .sandbox
                .extra_drives
                .iter()
                .any(|existing| existing.drive_id() == drive.drive_id()),
            "fork cannot append drive {} to captured Firecracker state",
            drive.drive_id()
        );
    }
    Ok(snapshot)
}

pub(super) fn initial_guest_drive_mounts_for_snapshot_launch(
    snapshot_config: &FirecrackerSnapshotConfig,
    launch_config: &crate::sandbox::SandboxLaunchConfig,
) -> Vec<(usize, ExtraDrive)> {
    if launch_config.extra_drives_in_snapshot {
        return Vec::new();
    }
    // Launch-time drives follow the snapshot's own drives.
    let first_slot_index =
        snapshot_config.common.sandbox.extra_drives.len() - launch_config.extra_drives.len();
    launch_config
        .extra_drives
        .iter()
        .cloned()
        .enumerate()
        .map(|(index, drive)| (first_slot_index + index, drive))
        .collect()
}

// ── Logging and path helpers ─────────────────────────────────────────────────

pub(super) fn default_log_dir(
    id: SandboxId,
    common: &FirecrackerCommonConfig,
    work_dir: &Path,
) -> PathBuf {
    common
        .sandbox
        .serial_output_base_dir
        .clone()
        .map(|p| p.join(id.to_string()))
        .unwrap_or_else(|| work_dir.join("logs"))
}

pub(super) fn firecracker_stdout_path_for(
    id: SandboxId,
    common: &FirecrackerCommonConfig,
    work_dir: &Path,
) -> PathBuf {
    common
        .stdout_path
        .clone()
        .unwrap_or_else(|| default_log_dir(id, common, work_dir))
        .join("firecracker-stdout.log")
}

pub(super) fn firecracker_stderr_path_for(
    id: SandboxId,
    common: &FirecrackerCommonConfig,
    work_dir: &Path,
) -> PathBuf {
    common
        .stderr_path
        .clone()
        .unwrap_or_else(|| default_log_dir(id, common, work_dir))
        .join("firecracker-stderr.log")
}

pub(super) fn firecracker_log_path_for(
    id: SandboxId,
    common: &FirecrackerCommonConfig,
    work_dir: &Path,
) -> PathBuf {
    default_log_dir(id, common, work_dir).join("firecracker.log")
}

pub(super) fn firecracker_stdio_paths_for(
    id: SandboxId,
    common: &FirecrackerCommonConfig,
    work_dir: &Path,
) -> (Option<PathBuf>, Option<PathBuf>) {
    let capture_output = logging_enabled(common.firecracker_log_level.as_deref());
    (
        (capture_output || common.stdout_path.is_some())
            .then(|| firecracker_stdout_path_for(id, common, work_dir)),
        (capture_output || common.stderr_path.is_some())
            .then(|| firecracker_stderr_path_for(id, common, work_dir)),
    )
}

fn mmds_metadata(id: SandboxId, common: &FirecrackerCommonConfig) -> GuestMetadata {
    common
        .sandbox
        .guest_metadata
        .clone()
        .unwrap_or_else(|| GuestMetadata::new(id, "unknown"))
}

pub(super) fn relocate_warm_log(src: Option<&Path>, target: &Path) -> Result<()> {
    let Some(src) = src else {
        return Ok(());
    };
    if src == target || !src.exists() {
        return Ok(());
    }
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("create firecracker log directory {}", parent.display()))?;
    }
    if target.exists() {
        fs::remove_file(target)
            .with_context(|| format!("remove existing firecracker log {}", target.display()))?;
    }
    match fs::rename(src, target) {
        Ok(()) => Ok(()),
        Err(err) if err.raw_os_error() == Some(libc::EXDEV) => {
            fs::copy(src, target).with_context(|| {
                format!(
                    "copy warm firecracker log {} to {} after cross-device rename failed",
                    src.display(),
                    target.display()
                )
            })?;
            match fs::remove_file(src) {
                Ok(()) => Ok(()),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(err) => Err(err).with_context(|| {
                    format!(
                        "remove warm firecracker log {} after cross-device copy",
                        src.display()
                    )
                }),
            }
        }
        Err(err) => Err(err).with_context(|| {
            format!(
                "move warm firecracker log {} to {}",
                src.display(),
                target.display()
            )
        }),
    }
}

// ── DAMON boot args (FC memory-map policy) ───────────────────────────────────

pub(super) const MIB: u64 = 1024 * 1024;
pub(super) const GIB: u64 = 1024 * MIB;

pub(super) fn damon_monitor_region(mem_size_mib: u32, arch: &str) -> Option<(u64, u64)> {
    let memory_size = u64::from(mem_size_mib).checked_mul(MIB)?;
    if memory_size == 0 {
        return None;
    }

    match arch {
        "x86_64" => {
            let end = if memory_size <= 3 * GIB {
                memory_size
            } else if memory_size <= 255 * GIB {
                memory_size + GIB
            } else {
                memory_size + 257 * GIB
            };
            Some((4096, end))
        }
        "aarch64" => {
            let end = if memory_size <= 254 * GIB {
                2 * GIB + memory_size
            } else {
                memory_size + 258 * GIB
            };
            Some((2 * GIB, end))
        }
        _ => None,
    }
}

pub(super) fn add_damon_monitor_region(
    boot_args: Option<String>,
    mem_size_mib: u32,
    arch: &str,
) -> Option<String> {
    let mut args = boot_args?;
    let has_monitor_region = args.split_whitespace().any(|arg| {
        arg.starts_with("damon_reclaim.monitor_region_start=")
            || arg.starts_with("damon_reclaim.monitor_region_end=")
    });
    let use_computed_region = args
        .split_whitespace()
        .any(|arg| arg == "damon_reclaim.monitor_region_start=0")
        && args
            .split_whitespace()
            .any(|arg| arg == "damon_reclaim.monitor_region_end=0");
    if has_monitor_region && !use_computed_region {
        return Some(args);
    }

    let Some((start, end)) = damon_monitor_region(mem_size_mib, arch) else {
        return Some(args);
    };
    if use_computed_region {
        args = args
            .split_whitespace()
            .filter(|arg| {
                *arg != "damon_reclaim.monitor_region_start=0"
                    && *arg != "damon_reclaim.monitor_region_end=0"
            })
            .collect::<Vec<_>>()
            .join(" ");
    }
    Some(format!(
        "{args} damon_reclaim.monitor_region_start={start} damon_reclaim.monitor_region_end={end}"
    ))
}

// ── FirecrackerDriver constructors and helpers ───────────────────────────────

impl FirecrackerDriver {
    pub(super) fn create(
        id: SandboxId,
        mut launch: LaunchMode,
        initial_guest_drive_mounts: Vec<(usize, ExtraDrive)>,
    ) -> Result<Self> {
        // Restores must use the same runtime and clear policy as the node's pool.
        if let LaunchMode::Snapshot(config) | LaunchMode::Paused(config) = &mut launch {
            let node = ConfigManager::global_config();
            config.common.firecracker_binary = node.resolved_firecracker_binary_path();
            config.common.clear_dirty_pages = node.memory_snapshot.clear_dirty_pages;
            config.common.clear_dirty_pages_max_overlap_ratio =
                node.memory_snapshot.clear_dirty_pages_max_overlap_ratio;
        }
        let common = launch.common();
        let work_dir = Arc::new(create_firecracker_work_dir(
            common.sandbox.work_base_dir.as_deref(),
        )?);
        let fc_instance = FirecrackerInstance::new(work_dir.path().to_path_buf());
        let runtime_policy = common.runtime_policy;
        let clear_enabled = common.track_dirty_pages && common.clear_dirty_pages;
        let clear_max_overlap_ratio = common.clear_dirty_pages_max_overlap_ratio;
        Ok(Self {
            id,
            launch,
            fc_instance,
            runtime_policy,
            memory_upper_needs_sealing: false,
            pause_memory_clear_state: PauseMemoryClearState::Idle,
            clear_policy: ClearPolicy::new(clear_enabled, clear_max_overlap_ratio),
            memory_layers: LayerChain::default(),
            pending_memory_layer_reclaims: Vec::new(),
            memory_layer_reclaim_task: None,
            initial_guest_drive_mounts,
            initial_workspace: Some(work_dir),
            warm_adopted: false,
        })
    }

    fn ensure_dirty_baseline_reliable(&self) -> SandboxCaptureResult<()> {
        if self.pause_memory_clear_state == PauseMemoryClearState::BaselinePoisoned {
            return Err(SandboxCaptureError::terminal(anyhow::anyhow!(
                "sandbox dirty-memory baseline is poisoned after an incomplete clear or memory commit; stop and recreate the sandbox"
            )));
        }
        Ok(())
    }

    fn reset_memory_clear_state(&mut self) {
        self.pause_memory_clear_state = PauseMemoryClearState::Idle;
        self.clear_policy.reset();
    }

    fn spawn_pending_memory_layer_reclaims(&mut self) {
        if self.pending_memory_layer_reclaims.is_empty() {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let reclaims = std::mem::take(&mut self.pending_memory_layer_reclaims);
        let previous = self.memory_layer_reclaim_task.take();
        self.memory_layer_reclaim_task = Some(runtime.spawn(async move {
            if let Some(prev) = previous {
                let _ = prev.await;
            }
            for reclaim in reclaims {
                reclaim.execute().await;
            }
        }));
    }

    async fn drain_memory_layer_reclaims(&mut self) {
        self.spawn_pending_memory_layer_reclaims();
        if let Some(task) = self.memory_layer_reclaim_task.as_mut() {
            let _ = task.await;
        }
        self.memory_layer_reclaim_task = None;
    }

    pub(super) async fn configure_logger(
        &self,
        common: &FirecrackerCommonConfig,
        workspace: &Path,
    ) -> Result<()> {
        let Some(level) = common.firecracker_log_level.as_deref() else {
            return Ok(());
        };
        if level.trim().is_empty() {
            return Ok(());
        }
        let log_path = firecracker_log_path_for(self.id, common, workspace);
        if let Some(parent) = log_path.parent() {
            tokio::fs::create_dir_all(parent).await.with_context(|| {
                format!("create firecracker log directory {}", parent.display())
            })?;
        }
        self.fc_instance.set_logger(&log_path, level).await?;
        debug!(
            log_path = %log_path.display(),
            level,
            "firecracker logger enabled"
        );
        Ok(())
    }

    fn link_tools_drive(
        &self,
        common: &FirecrackerCommonConfig,
        workspace: &Path,
        tools_drive_path: &Path,
    ) -> Result<()> {
        let tools_drive_path = fs::canonicalize(tools_drive_path).with_context(|| {
            format!(
                "open tools drive version '{}' at {} for sandbox {}",
                common.sandbox.tools_drive_version,
                tools_drive_path.display(),
                self.id
            )
        })?;
        let firecracker_path = workspace.join(ROOTFS_DRIVE_PATH);
        std::os::unix::fs::symlink(&tools_drive_path, &firecracker_path).with_context(|| {
            format!(
                "link tools drive version '{}' from {} to {} for sandbox {}",
                common.sandbox.tools_drive_version,
                tools_drive_path.display(),
                firecracker_path.display(),
                self.id
            )
        })?;
        debug!(
            sandbox_id = %self.id,
            tools_drive_version = %common.sandbox.tools_drive_version,
            source = %tools_drive_path.display(),
            destination = %firecracker_path.display(),
            "linked tools drive into Firecracker work directory"
        );
        Ok(())
    }

    async fn configure_microvm(
        &self,
        config: &FirecrackerSandboxConfig,
        boot_args: Option<&str>,
        extra_drive_attachments: &[DriveMount],
        has_network: bool,
        workspace: &Path,
    ) -> Result<()> {
        self.configure_logger(&config.common, workspace).await?;

        self.fc_instance
            .set_machine_config(
                config.mem_size_mib,
                config.vcpu_count,
                false,
                config.common.track_dirty_pages,
            )
            .await?;

        if let Some(cpu_json) = fresh_cpu_config(
            config.common.cpu_config_json.as_deref(),
            ConfigManager::global_config().virtualization_mode,
        )? {
            self.fc_instance.set_cpu_config(&cpu_json).await?;
        }

        let kernel_image =
            fs::canonicalize(&config.kernel_image).unwrap_or_else(|_| config.kernel_image.clone());
        self.fc_instance
            .set_boot_source(&kernel_image, None, boot_args)
            .await?;

        // Drive 0 (/dev/vda): tools drive as root device, always read-only.
        self.fc_instance
            .add_drive(
                ROOTFS_DRIVE_ID,
                Path::new(ROOTFS_DRIVE_PATH),
                true,
                true,
                false,
                IoEngine::Sync,
                None,
            )
            .await
            .with_context(|| {
                format!(
                    "attach tools drive version '{}' as {} for fresh sandbox {}",
                    config.common.sandbox.tools_drive_version, ROOTFS_DRIVE_PATH, self.id
                )
            })?;

        // Drive 1 (/dev/vdb): user image, writable.
        self.fc_instance
            .add_drive(
                USER_ROOTFS_DRIVE_ID,
                Path::new(USER_ROOTFS_DRIVE_PATH),
                false,
                false,
                true,
                IoEngine::Async,
                build_disk_rate_limiter(&config.common.sandbox.disk_rate_limit)?,
            )
            .await?;

        // Drive 2+ (/dev/vdc...): physical extra drives followed by volume slots.
        let physical_count = config.common.physical_extra_drive_count;
        anyhow::ensure!(
            physical_count <= extra_drive_attachments.len(),
            "fresh sandbox expects {physical_count} physical extra drives, but only {} were prepared",
            extra_drive_attachments.len()
        );
        let (physical_drive_attachments, volume_drive_attachments) =
            extra_drive_attachments.split_at(physical_count);
        self.configure_extra_drives(physical_drive_attachments)
            .await?;
        let volume_slots = self.prepare_volume_drive_slots(
            physical_count,
            config.common.volume_drive_slots,
            workspace,
        )?;
        anyhow::ensure!(
            volume_drive_attachments.len() <= volume_slots.len(),
            "fresh sandbox has more volume drives than reserved volume slots"
        );
        for (slot, drive) in volume_slots.iter().zip(volume_drive_attachments) {
            self.bind_volume_drive_slot(slot, drive, workspace)
                .with_context(|| {
                    format!(
                        "bind fresh volume {} to reserved drive {}",
                        drive.drive_id, slot.drive_id
                    )
                })?;
        }
        self.configure_extra_drives(&volume_slots).await?;

        if has_network {
            self.fc_instance
                .add_network_interface("eth0", None, "tap0".to_string(), None, None)
                .await
                .context("Failed to add network interface to microVM")?;
            self.fc_instance
                .set_mmds_config("eth0")
                .await
                .context("Failed to set MMDS network configuration")?;
            let metadata = mmds_metadata(self.id, &config.common);
            self.fc_instance.set_mmds(&metadata).await?;
        }

        // Balloon: enable free page reporting.
        self.fc_instance
            .set_balloon(config.free_page_reporting)
            .await?;
        Ok(())
    }

    async fn configure_extra_drives(&self, extra_drive_attachments: &[DriveMount]) -> Result<()> {
        for drive in extra_drive_attachments {
            self.fc_instance
                .add_drive(
                    &drive.drive_id,
                    &drive.attachment_path,
                    false,
                    drive.read_only,
                    true,
                    IoEngine::Async,
                    None,
                )
                .await
                .with_context(|| format!("Failed to add extra drive {}", drive.drive_id))?;
        }
        Ok(())
    }

    fn prepare_volume_drive_slots(
        &self,
        physical_extra_drive_count: usize,
        count: usize,
        workspace: &Path,
    ) -> Result<Vec<DriveMount>> {
        let mut slots = Vec::with_capacity(count);
        for index in 0..count {
            let drive_id = volume_drive_slot_id(index);
            let attachment_name = format!("{drive_id}.img");
            let attachment_path = workspace.join(&attachment_name);
            let file = fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&attachment_path)
                .with_context(|| {
                    format!("create reserved volume drive {}", attachment_path.display())
                })?;
            file.set_len(VOLUME_DRIVE_PLACEHOLDER_SIZE)
                .with_context(|| {
                    format!("size reserved volume drive {}", attachment_path.display())
                })?;
            slots.push(DriveMount {
                drive_id,
                attachment_path: PathBuf::from(attachment_name),
                read_only: false,
            });
        }
        anyhow::ensure!(
            physical_extra_drive_count + slots.len() <= MAX_EXTRA_DRIVES,
            "{} physical extra drives plus {} volume slots exceed Firecracker's {}-drive limit",
            physical_extra_drive_count,
            slots.len(),
            MAX_EXTRA_DRIVES
        );
        Ok(slots)
    }

    fn bind_volume_drive_slot(
        &self,
        slot: &DriveMount,
        drive: &DriveMount,
        workspace: &Path,
    ) -> Result<()> {
        let slot_path = workspace.join(&slot.attachment_path);
        fs::remove_file(&slot_path)
            .with_context(|| format!("remove reserved volume drive {}", slot_path.display()))?;
        std::os::unix::fs::symlink(&drive.attachment_path, &slot_path).with_context(|| {
            format!(
                "link reserved volume drive {} to {}",
                slot_path.display(),
                drive.attachment_path.display()
            )
        })
    }

    fn prepare_resume_volume_binds(
        &self,
        common: &FirecrackerCommonConfig,
        attachments: &[DriveMount],
        workspace: &Path,
    ) -> Result<Vec<(DriveMount, DriveMount)>> {
        let new_indices = self
            .initial_guest_drive_mounts
            .iter()
            .map(|(index, _)| *index)
            .collect::<Vec<_>>();
        let is_new_drive = |index: usize| new_indices.contains(&index);
        let volume_slots = self
            .prepare_volume_drive_slots(
                common.physical_extra_drive_count,
                common.volume_drive_slots,
                workspace,
            )
            .context("prepare reserved volume drive slots for resume")?;
        let physical_count = common.physical_extra_drive_count;
        anyhow::ensure!(
            physical_count <= attachments.len(),
            "snapshot expects {physical_count} physical extra drives, but only {} were prepared",
            attachments.len()
        );
        let volume_drive_attachments = &attachments[physical_count..];
        anyhow::ensure!(
            volume_drive_attachments.len() <= volume_slots.len(),
            "snapshot has more launch-time drives than reserved volume slots"
        );
        let mut new_binds = Vec::new();
        for (offset, (slot, drive)) in volume_slots
            .into_iter()
            .zip(volume_drive_attachments.iter().cloned())
            .enumerate()
        {
            if is_new_drive(physical_count + offset) {
                new_binds.push((slot, drive));
                continue;
            }
            self.bind_volume_drive_slot(&slot, &drive, workspace)
                .with_context(|| {
                    format!(
                        "bind restored drive {} to reserved drive {} before snapshot load",
                        drive.drive_id, slot.drive_id
                    )
                })?;
        }
        Ok(new_binds)
    }

    async fn attach_new_volume_drives(
        &self,
        volume_binds: &[(DriveMount, DriveMount)],
        workspace: &Path,
    ) -> Result<()> {
        for (slot, drive) in volume_binds {
            self.bind_volume_drive_slot(slot, drive, workspace)
                .with_context(|| {
                    format!(
                        "bind new volume {} to reserved drive {}",
                        drive.drive_id, slot.drive_id
                    )
                })?;
            self.fc_instance
                .patch_drive_path(&slot.drive_id, &slot.attachment_path)
                .await
                .with_context(|| {
                    format!(
                        "attach new volume {} through reserved drive {}",
                        drive.drive_id, slot.drive_id
                    )
                })?;
        }
        Ok(())
    }

    async fn spawn_firecracker(
        &mut self,
        common: &FirecrackerCommonConfig,
        netns: &Path,
        workspace: &Path,
    ) -> Result<()> {
        let (stdout_path, stderr_path) = firecracker_stdio_paths_for(self.id, common, workspace);
        self.fc_instance
            .spawn_with_netns(
                &common.firecracker_binary,
                stdout_path.as_deref(),
                stderr_path.as_deref(),
                Some(netns),
            )
            .await
    }

    fn adopt_warm_firecracker(
        &mut self,
        common: &FirecrackerCommonConfig,
    ) -> Option<(Arc<TempDir>, crate::sandbox::network::SlotLease)> {
        if common.stdout_path.is_some() || common.stderr_path.is_some() {
            return None;
        }
        let capture_output = logging_enabled(common.firecracker_log_level.as_deref());
        let warm = FirecrackerPool::global().and_then(|pool| pool.try_acquire(capture_output))?;
        let warm_dir = warm.work_dir.path().to_path_buf();
        let (warm_stdout, warm_stderr) = warm_stdio_paths(&warm_dir, capture_output);
        debug!(
            slot = warm.slot.idx,
            pool_work_dir = %warm_dir.display(),
            "using warm firecracker from pool"
        );
        let workspace = Arc::new(warm.work_dir);
        let _cold = std::mem::replace(&mut self.fc_instance, warm.fc_instance);
        let stdout_target = firecracker_stdout_path_for(self.id, common, &warm_dir);
        let stderr_target = firecracker_stderr_path_for(self.id, common, &warm_dir);
        if let Err(err) = relocate_warm_log(warm_stdout.as_deref(), &stdout_target) {
            warn!(error = %err, "failed to relocate warm firecracker stdout log");
        }
        if let Err(err) = relocate_warm_log(warm_stderr.as_deref(), &stderr_target) {
            warn!(error = %err, "failed to relocate warm firecracker stderr log");
        }
        self.warm_adopted = true;
        Some((workspace, warm.slot))
    }

    async fn capture_state_and_dirty_memory(
        fc_instance: &FirecrackerInstance,
        vm_state_path: &Path,
    ) -> Result<(Pid, DirtyMemoryRanges, u64)> {
        let firecracker_pid = fc_instance.pid()?;
        fc_instance
            .create_state_only_snapshot(vm_state_path)
            .await?;
        let dirty_ranges = fc_instance.get_dirty_memory_ranges().await?;
        let memory_size = dirty_ranges.memory_size;
        Ok((firecracker_pid, dirty_ranges, memory_size))
    }

    async fn start_fresh_prepared(
        &mut self,
        config: FirecrackerSandboxConfig,
        input: MachineInput,
    ) -> Result<()> {
        std::os::unix::fs::symlink(
            &input.rootfs_device_path,
            input.workspace.join(USER_ROOTFS_DRIVE_PATH),
        )
        .context("symlink user-rootfs to ublk device")?;

        let mut boot_args = config.boot_args.clone();
        let missing_explicit_init_arg = match boot_args.as_deref() {
            Some(args) => !args.split_whitespace().any(|arg| arg.starts_with("init=")),
            None => true,
        };
        if missing_explicit_init_arg {
            append_boot_arg(&mut boot_args, "init=/init");
        }
        if let Some(drives_arg) = build_drives_boot_arg(&config.common.sandbox.extra_drives) {
            append_boot_arg(&mut boot_args, &drives_arg);
        }
        let network = input
            .network
            .as_ref()
            .context("missing Linux network slot")?;
        append_boot_arg(&mut boot_args, &network.ip_boot_arg);
        append_boot_arg(&mut boot_args, GUEST_ARP_NOTIFY_BOOT_ARG);
        if let Some(extra) = input
            .hook_boot_args
            .as_deref()
            .filter(|args| !args.trim().is_empty())
        {
            append_boot_arg(&mut boot_args, extra);
        }
        boot_args =
            add_damon_monitor_region(boot_args, config.mem_size_mib, std::env::consts::ARCH);

        self.spawn_firecracker(&config.common, &network.namespace_path, &input.workspace)
            .await?;
        self.fc_instance
            .wait_for_ready(
                self.runtime_policy.socket_timeout,
                self.runtime_policy.socket_poll_interval,
            )
            .await?;
        self.configure_microvm(
            &config,
            boot_args.as_deref(),
            &input.extra_drive_attachments,
            input.network.is_some(),
            &input.workspace,
        )
        .await?;
        self.fc_instance.start().await?;
        debug!("fresh sandbox started");
        Ok(())
    }

    async fn start_resume_prepared(
        &mut self,
        config: FirecrackerSnapshotConfig,
        input: MachineInput,
    ) -> Result<()> {
        let network = input
            .network
            .as_ref()
            .context("missing Linux network slot")?;
        std::os::unix::fs::symlink(
            &input.rootfs_device_path,
            input.workspace.join(USER_ROOTFS_DRIVE_PATH),
        )
        .context("symlink user-rootfs to ublk device")?;

        let new_volume_binds = self.prepare_resume_volume_binds(
            &config.common,
            &input.extra_drive_attachments,
            &input.workspace,
        )?;

        if !self.warm_adopted {
            self.spawn_firecracker(&config.common, &network.namespace_path, &input.workspace)
                .await?;
            self.fc_instance
                .wait_for_ready(
                    self.runtime_policy.socket_timeout,
                    self.runtime_policy.socket_poll_interval,
                )
                .await?;
        }

        self.configure_logger(&config.common, &input.workspace)
            .await?;
        let vm_state_src = fs::canonicalize(&config.vm_state_path)
            .unwrap_or_else(|_| config.vm_state_path.clone());
        let memory_backing_path = input
            .memory_backing_path
            .as_deref()
            .context("snapshot memory backing is missing")?;
        let network_overrides = [("eth0", "tap0")];
        self.fc_instance
            .load_snapshot_file(
                &vm_state_src,
                memory_backing_path,
                &network_overrides,
                false,
                config.common.track_dirty_pages,
            )
            .await?;

        self.attach_new_volume_drives(&new_volume_binds, &input.workspace)
            .await?;
        let metadata = mmds_metadata(self.id, &config.common);
        self.fc_instance.set_mmds(&metadata).await?;

        let reconciled = reconcile_disk_rate_limiter(&config.common.sandbox.disk_rate_limit)?;
        self.fc_instance
            .patch_drive_rate_limiter(USER_ROOTFS_DRIVE_ID, reconciled)
            .await
            .context("reconcile disk rate limiter on snapshot resume")?;

        self.fc_instance.resume().await?;
        debug!("sandbox restored from snapshot config");
        Ok(())
    }
}

pub struct FirecrackerSnapshotCommit {
    dirty: DirtyMemoryRanges,
    clear_after: bool,
    pending_kept: Option<usize>,
}

#[async_trait]
impl VmmDriver for FirecrackerDriver {
    type Capture = ();
    type SnapshotCommit = FirecrackerSnapshotCommit;
    type Precapture = (Pid, DirtyMemoryRanges, u64);
    type ForkContext = FirecrackerSnapshotConfig;

    fn launch_kind(&self) -> LaunchKind {
        self.launch.kind()
    }

    fn common(&self) -> &crate::sandbox::SandboxCommonConfig {
        &self.launch.common().sandbox
    }

    fn validate(&self) -> Result<()> {
        self.launch.validate()
    }

    fn initial_rootfs_virtual_size(&self) -> Option<u64> {
        match &self.launch {
            LaunchMode::Fresh(_) => None,
            LaunchMode::Snapshot(config) | LaunchMode::Paused(config) => {
                config.common.sandbox.rootfs_virtual_size
            }
        }
    }

    fn initial_guest_drive_mounts(&self) -> Vec<(usize, ExtraDrive)> {
        self.initial_guest_drive_mounts.clone()
    }

    fn allocate_workspace(&mut self) -> Result<Arc<TempDir>> {
        self.initial_workspace
            .take()
            .context("Firecracker driver workspace already allocated")
    }

    fn rootfs_plan(&self) -> Result<RootfsPlan> {
        let common = &self.launch.common().sandbox;
        match &self.launch {
            LaunchMode::Fresh(_) => {
                let image_config = common
                    .rootfs_image_config
                    .clone()
                    .context("fresh sandbox rootfs image config is missing")?;
                Ok(RootfsPlan {
                    image_config,
                    requested_virtual_size: common.rootfs_virtual_size,
                    known_source_virtual_size: None,
                    allow_shrink: common.rootfs_allow_shrink,
                    mode: RootfsRuntimeMode::Fresh,
                })
            }
            LaunchMode::Snapshot(config) => {
                let image_config = common
                    .rootfs_image_config
                    .clone()
                    .context("snapshot rootfs image config is missing")?;
                let rootfs_virtual_size = config
                    .common
                    .sandbox
                    .rootfs_virtual_size
                    .context("snapshot rootfs virtual size is missing")?;
                Ok(RootfsPlan {
                    image_config,
                    requested_virtual_size: Some(rootfs_virtual_size),
                    known_source_virtual_size: Some(rootfs_virtual_size),
                    allow_shrink: false,
                    mode: RootfsRuntimeMode::Snapshot,
                })
            }
            LaunchMode::Paused(config) => {
                let image_config = common
                    .rootfs_image_config
                    .clone()
                    .context("snapshot rootfs image config is missing")?;
                let rootfs_virtual_size = config
                    .common
                    .sandbox
                    .rootfs_virtual_size
                    .context("snapshot rootfs virtual size is missing")?;
                Ok(RootfsPlan {
                    image_config,
                    requested_virtual_size: Some(rootfs_virtual_size),
                    known_source_virtual_size: Some(rootfs_virtual_size),
                    allow_shrink: false,
                    mode: RootfsRuntimeMode::Paused,
                })
            }
        }
    }

    fn extra_drive_prepare_mode(
        &self,
        _index: usize,
        drive: &ExtraDrive,
        is_new: bool,
    ) -> Result<ExtraDrivePrepareMode> {
        let allow_shrink = ConfigManager::global_config().ublk.overlaybd.allow_shrink;
        let mode = if matches!(self.launch, LaunchMode::Fresh(_))
            || (is_new && drive.kind() == ExtraDriveKind::LaunchSlot)
        {
            ExtraDrivePrepareMode::Fresh { allow_shrink }
        } else if matches!(self.launch, LaunchMode::Paused(_)) {
            ExtraDrivePrepareMode::Paused
        } else {
            ExtraDrivePrepareMode::Snapshot
        };
        Ok(mode)
    }

    fn memory_plan(&self) -> Option<MemoryPlan> {
        match &self.launch {
            LaunchMode::Fresh(_) => None,
            LaunchMode::Snapshot(config) | LaunchMode::Paused(config) => {
                if config.pack_recording {
                    Some(MemoryPlan::DedicatedRecording {
                        image_config_path: config.mem_overlaybd_config.image_config_path.clone(),
                        vm_state_path: config.vm_state_path.clone(),
                    })
                } else {
                    Some(MemoryPlan::Shared {
                        image_config_path: config.mem_overlaybd_config.image_config_path.clone(),
                        virtual_size: config.mem_virtual_size,
                        startup_pack: config.memory_startup_pack.clone(),
                        read_only_upper: matches!(self.launch, LaunchMode::Paused(_)),
                    })
                }
            }
        }
    }

    fn manifest_identity(&self) -> ManifestIdentity {
        let common = self.launch.common();
        let physical_extra_drive_count = common
            .sandbox
            .extra_drives
            .iter()
            .filter(|drive| !drive.is_volume() && !drive.uses_reserved_slot())
            .count();
        ManifestIdentity {
            backend: FIRECRACKER_BACKEND,
            physical_extra_drive_count,
            volume_drive_slots: common.volume_drive_slots,
        }
    }

    fn envd_timeouts(&self) -> (Duration, Duration) {
        (
            self.runtime_policy.envd_timeout,
            self.runtime_policy.envd_poll_interval,
        )
    }

    fn stop_timeout(&self) -> Duration {
        self.runtime_policy.socket_timeout
    }

    fn suppress_custom_extension_hooks(&self) -> bool {
        match &self.launch {
            LaunchMode::Fresh(_) => false,
            LaunchMode::Snapshot(config) | LaunchMode::Paused(config) => config.pack_recording,
        }
    }

    async fn prepare_start(&mut self) -> Result<()> {
        let layers = match &self.launch {
            LaunchMode::Fresh(_) => None,
            LaunchMode::Snapshot(config) | LaunchMode::Paused(config) => {
                Some(config.mem_overlaybd_config.resolve_layers().await?)
            }
        };
        if let Some(layers) = layers {
            self.memory_layers = layers;
            anyhow::ensure!(
                UblkDeviceManager::global().is_available(),
                "snapshot resume requires an available ublk daemon client"
            );
        }
        Ok(())
    }

    async fn acquire(&mut self) -> Result<AcquiredMachine> {
        if matches!(self.launch, LaunchMode::Fresh(_)) {
            return Ok(AcquiredMachine {
                workspace: None,
                network_slot: None,
            });
        }
        let common = self.launch.common().clone();
        if let Some((workspace, slot)) = self.adopt_warm_firecracker(&common) {
            Ok(AcquiredMachine {
                workspace: Some(workspace),
                network_slot: Some(slot),
            })
        } else {
            Ok(AcquiredMachine {
                workspace: None,
                network_slot: None,
            })
        }
    }

    fn bind_tools_drive(&self, workspace: &Path, tools: &Path) -> Result<()> {
        self.link_tools_drive(self.launch.common(), workspace, tools)
    }

    async fn prepare_and_activate(&mut self, input: MachineInput) -> Result<()> {
        self.memory_upper_needs_sealing = matches!(self.launch, LaunchMode::Paused(_));
        self.reset_memory_clear_state();
        match self.launch.clone() {
            LaunchMode::Fresh(config) => self.start_fresh_prepared(config, input).await,
            LaunchMode::Snapshot(config) | LaunchMode::Paused(config) => {
                self.start_resume_prepared(config, input).await
            }
        }
    }

    fn ensure_capture_ready(&self) -> SandboxCaptureResult<()> {
        self.ensure_dirty_baseline_reliable()
    }

    async fn pause_execution(&mut self) -> Result<Self::Capture> {
        self.fc_instance.pause().await?;
        Ok(())
    }

    async fn precapture_pause(
        &mut self,
        storage_root: &Path,
    ) -> SandboxCaptureResult<Option<Self::Precapture>> {
        let vm_state_path = storage_root.join(VM_STATE_FILE_NAME);
        match tokio::fs::remove_file(&vm_state_path).await {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(SandboxCaptureError::from(anyhow::Error::from(error))),
        }
        let has_writable_volumes = has_writable_persistent_volumes(self.common());
        if !has_writable_volumes {
            return Ok(None);
        }
        Ok(Some(
            Self::capture_state_and_dirty_memory(&self.fc_instance, &vm_state_path)
                .await
                .map_err(SandboxCaptureError::from)?,
        ))
    }

    async fn capture_snapshot_machine(
        &mut self,
        _capture: &mut Self::Capture,
        snapshot_dir: &Path,
        memory_source: Option<&Path>,
        storage_root: &Path,
        mode: MemoryCaptureMode,
    ) -> SandboxCaptureResult<MachineSnapshot<Self::SnapshotCommit>> {
        let vm_state_path = snapshot_dir.join(VM_STATE_FILE_NAME);
        let (pid, dirty, _) =
            Self::capture_state_and_dirty_memory(&self.fc_instance, &vm_state_path)
                .await
                .map_err(SandboxCaptureError::from)?;
        let config = ConfigManager::global_config();
        let publish_compression = config.effective_snapshot_publish_compression();
        let memory_encoding = OverlaybdCompactOutput::from(&publish_compression);
        let clear_after = self.clear_policy.should_clear(&dirty);
        let (memory, pending_kept) = capture_memory_snapshot(
            pid,
            &dirty,
            memory_source,
            snapshot_dir,
            &config.memory_snapshot.overlaybd_global_config_path,
            memory_encoding,
            &mut self.memory_upper_needs_sealing,
            mode,
            canonicalized_runtime_owned_roots(),
            &mut self.memory_layers,
            storage_root,
        )
        .await
        .map_err(SandboxCaptureError::from)?;
        Ok(MachineSnapshot {
            vm_state_path,
            memory,
            stratovirt: None,
            windows: None,
            commit: FirecrackerSnapshotCommit {
                dirty,
                clear_after,
                pending_kept: clear_after.then_some(pending_kept).flatten(),
            },
        })
    }

    async fn capture_paused_machine(
        &mut self,
        _capture: Self::Capture,
        storage_root: &Path,
        memory_source: Option<&Path>,
        precapture: Option<Self::Precapture>,
    ) -> SandboxCaptureResult<PausedMachineCapture> {
        let vm_state_path = storage_root.join(VM_STATE_FILE_NAME);
        let (pid, dirty, mem_virtual_size) = match precapture {
            Some(captured) => captured,
            None => Self::capture_state_and_dirty_memory(&self.fc_instance, &vm_state_path)
                .await
                .map_err(SandboxCaptureError::from)?,
        };
        let mem_config = save_paused_memory(
            pid,
            &dirty,
            memory_source,
            storage_root,
            &ConfigManager::global_config()
                .memory_snapshot
                .overlaybd_global_config_path,
            canonicalized_runtime_owned_roots(),
            &mut self.memory_layers,
        )
        .await?;
        Ok(PausedMachineCapture {
            vm_state_path,
            memory: mem_config,
            memory_virtual_size: mem_virtual_size,
        })
    }

    async fn recover_capture(&mut self, error: SandboxCaptureError) -> SandboxCaptureError {
        if error.is_terminal() {
            return error;
        }
        if self.pause_memory_clear_state == PauseMemoryClearState::PendingClear {
            self.pause_memory_clear_state = PauseMemoryClearState::Idle;
        }
        match self.fc_instance.resume().await {
            Ok(()) => {
                self.spawn_pending_memory_layer_reclaims();
                error
            }
            Err(resume_error) => SandboxCaptureError::terminal(anyhow::anyhow!(
                "capture failed: {error}; resume failed: {resume_error:#}"
            )),
        }
    }

    async fn resume_execution(&mut self) -> Result<()> {
        if let Err(error) = self.ensure_dirty_baseline_reliable() {
            return Err(anyhow::Error::new(error));
        }
        if self.pause_memory_clear_state == PauseMemoryClearState::PendingClear {
            // Poison before awaiting CLEAR so cancellation mid-request cannot
            // resume a VM whose KVM dirty log may have been partially cleared.
            self.pause_memory_clear_state = PauseMemoryClearState::BaselinePoisoned;
            match self.fc_instance.clear_dirty_memory_ranges().await? {
                ClearDirtyMemoryOutcome::Cleared => {
                    self.pause_memory_clear_state = PauseMemoryClearState::Idle;
                }
                ClearDirtyMemoryOutcome::Unsupported => {
                    warn!(
                        sandbox_id = %self.id,
                        "Firecracker does not expose PUT /vm/dirty-memory-ranges/clear; \
                         disabling incremental CLEAR for this sandbox"
                    );
                    self.clear_policy.mark_unsupported();
                    self.pause_memory_clear_state = PauseMemoryClearState::Idle;
                }
            }
        }
        debug!("resuming paused sandbox in-place");
        let result = self.fc_instance.resume().await;
        // Reclaim replaced runtime memory layers after the parent VM has resumed
        // so last-link filesystem block frees do not extend guest pause downtime.
        self.spawn_pending_memory_layer_reclaims();
        result
    }

    fn finish_pause(&mut self) {
        if self.pause_memory_clear_state == PauseMemoryClearState::PendingClear {
            self.pause_memory_clear_state = PauseMemoryClearState::Idle;
        }
        self.clear_policy.reset();
        if self.clear_policy.is_active() && matches!(self.launch, LaunchMode::Paused(_)) {
            self.memory_upper_needs_sealing = true;
        }
    }

    async fn commit_snapshot_capture(
        &mut self,
        manifest: &SnapshotRuntimeManifest,
        snapshot_dir: &Path,
        storage_root: &Path,
        live_memory_config: Option<&Path>,
        commit: Self::SnapshotCommit,
    ) -> Result<()> {
        if let Some(kept_prefix_len) = commit.pending_kept {
            advance_runtime_memory_baseline(
                storage_root,
                live_memory_config,
                snapshot_dir,
                &manifest.memory.layers,
                kept_prefix_len,
                &mut self.memory_layers,
                Some(manifest.memory.virtual_size),
                Some(&mut self.pending_memory_layer_reclaims),
            )
            .await?;
        }
        self.clear_policy.commit(&commit.dirty, commit.clear_after);
        if commit.clear_after {
            self.pause_memory_clear_state = PauseMemoryClearState::PendingClear;
        }
        Ok(())
    }

    fn build_paused_state(
        &self,
        machine: PausedMachineCapture,
        disks: PausedDisksCapture,
        policy: Option<SandboxNetworkPolicy>,
        extension: Option<CustomExtensionParams>,
    ) -> Arc<dyn PausedSandboxState> {
        let mut common = self.launch.common().clone();
        common.sandbox.network_policy = policy;
        common.sandbox.custom_extension_params = extension;
        common.sandbox.extra_drives = disks.extra_drives;
        common.sandbox.rootfs_image_config = Some(disks.rootfs);
        common.sandbox.rootfs_virtual_size = Some(disks.rootfs_virtual_size);
        let config = FirecrackerSnapshotConfig {
            common,
            vm_state_path: machine.vm_state_path,
            mem_overlaybd_config: machine.memory,
            mem_virtual_size: machine.memory_virtual_size,
            pack_recording: false,
            memory_startup_pack: None,
        };
        Arc::new(FirecrackerPausedState::new(config))
    }

    fn prepare_fork_context(
        &self,
        manifest: &SnapshotRuntimeManifest,
        policy: Option<SandboxNetworkPolicy>,
        extension: Option<CustomExtensionParams>,
    ) -> Result<Self::ForkContext> {
        let mut common = self.launch.common().clone();
        common.sandbox.network_policy = policy;
        common.sandbox.custom_extension_params = extension;
        Ok(snapshot_config_from_manifest(manifest, common))
    }

    fn build_fork_child(
        &self,
        context: &Self::ForkContext,
        spec: &SandboxForkSpec,
        capture: &Arc<SnapshotHandle>,
    ) -> Result<Box<dyn SandboxBackend>> {
        let physical_count = context.common.physical_extra_drive_count;
        if spec.replace_drive_ids.iter().any(|(drive_id, _)| {
            context
                .common
                .sandbox
                .extra_drives
                .iter()
                .take(physical_count)
                .any(|drive| drive.drive_id() == drive_id)
        }) {
            bail!("fork replacement drives must refer to launch-time volume drives");
        }
        let child_snapshot_config = snapshot_config_for_fork(context, spec)?;
        let mut sandbox = super::sandbox::FirecrackerSandbox::from_snapshot_config_with_override(
            child_snapshot_config,
            spec.sandbox_id,
            spec.envd_access_token.clone(),
            Some(&spec.storage_root),
        )?;
        sandbox.resources.source_snapshot = Some(Arc::clone(capture));
        Ok(Box::new(sandbox) as Box<dyn SandboxBackend>)
    }

    fn startup_recording(
        &self,
        manifest: &SnapshotRuntimeManifest,
        snapshot_dir: PathBuf,
        policy: Option<SandboxNetworkPolicy>,
        extension: Option<CustomExtensionParams>,
    ) -> Option<BoxFuture<'static, Option<PathBuf>>> {
        let mut common = self.launch.common().clone();
        common.sandbox.network_policy = policy;
        common.sandbox.custom_extension_params = extension;
        let config = snapshot_config_from_manifest(manifest, common);
        Some(Box::pin(super::startup_pack::record_startup_pack(
            config,
            snapshot_dir,
        )))
    }

    async fn stop_machine(&mut self, timeout: Duration) -> Result<StopOutcome> {
        debug!("stopping firecracker sandbox");
        if self.fc_instance.is_paused() {
            // The VM is frozen and a state snapshot drained its I/O: send SIGKILL
            // immediately, synchronously detach non-mmap block devices so callers
            // can reopen or delete storage right away, and reap kernel `exit_mm`,
            // memory-device VMA unmap, and TAP teardown in the background.
            self.fc_instance.start_kill_paused()?;
            self.memory_upper_needs_sealing = false;
            self.reset_memory_clear_state();
            debug!("paused firecracker sandbox stopped");
            return Ok(StopOutcome::KilledPaused);
        }
        self.fc_instance.stop(timeout).await;
        self.memory_upper_needs_sealing = false;
        self.reset_memory_clear_state();
        debug!("firecracker sandbox stopped");
        Ok(StopOutcome::Stopped)
    }

    fn kill_for_drop(&mut self) -> Result<()> {
        self.fc_instance.kill_for_drop()
    }

    fn take_reaper(&mut self) -> Result<Option<BoxFuture<'static, Result<()>>>> {
        let child = self.fc_instance.take_process();
        let pending_reclaims = std::mem::take(&mut self.pending_memory_layer_reclaims);
        let reclaim_task = self.memory_layer_reclaim_task.take();
        if child.is_none() && pending_reclaims.is_empty() && reclaim_task.is_none() {
            return Ok(None);
        }
        let timeout = self.runtime_policy.socket_timeout;
        let future = async move {
            if let Some(mut child) = child {
                let status = match tokio::time::timeout(timeout, child.wait()).await {
                    Ok(status) => status,
                    Err(_) => {
                        warn!(
                            "Firecracker exit still pending during sandbox teardown; continuing to wait"
                        );
                        child.wait().await
                    }
                };
                status?;
            }
            if let Some(task) = reclaim_task {
                let _ = task.await;
            }
            for reclaim in pending_reclaims {
                reclaim.execute().await;
            }
            Ok(())
        };
        Ok(Some(Box::pin(future)))
    }

    async fn drain_capture_resources(&mut self) -> Result<()> {
        self.drain_memory_layer_reclaims().await;
        Ok(())
    }
}

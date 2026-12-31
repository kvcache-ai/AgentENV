//! `SandboxBackend` implementation spawning the `lingcore` VMM binary.

use std::fs::{self, File};
use std::net::Ipv4Addr;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use futures::stream::{self, StreamExt};
use overlaybd::backend::local::LocalFile;
use overlaybd::config::OverlaybdCompactOutput;
use overlaybd::index::{Segment, SegmentMapping};
use overlaybd::virtual_file::VirtualFile;
use tempfile::TempDir;
use tracing::{debug, warn};
use uvm_ublk_daemon::CreateOverlaybdRuntimeDeviceRequest;

use crate::cfg::ConfigManager;
use crate::image::attach_local_layer_locations;
use crate::layer::LayerChain;
use crate::sandbox::access::EnvdAccessToken;
use crate::sandbox::backend::{
    PausedSandboxState, SandboxBackend, SandboxCaptureError, SandboxCaptureResult, SandboxExecutor,
    SandboxForkResult, SandboxForkSpec, SandboxForkSpecs, SandboxRuntimeInfo,
};
use crate::sandbox::custom_extension::{
    CustomExtensionClient, CustomExtensionHookGuard, CustomExtensionParams,
};
use crate::sandbox::envd::EnvdInstance;
use crate::sandbox::extra_drive::{prepare_extra_drives, DriveMount, ExtraDrivePrepareMode};
use crate::sandbox::guest_volumes;
use crate::sandbox::lingcore::config::{
    validate_machine_shape, LingcoreCommonConfig, LingcoreSandboxConfig, LingcoreSnapshotConfig,
    MAX_DISKS,
};
use crate::sandbox::lingcore::instance::LingcoreInstance;
use crate::sandbox::memory_snapshot::{
    advance_runtime_memory_baseline, write_virtual_file_memory_layer, DeferredMemoryLayerReclaim,
    MemoryCaptureMode,
};
use crate::sandbox::network::{NetworkManager, SandboxNetworkPolicy, SlotLease};
use crate::sandbox::overlaybd_snapshot::{
    canonicalized_runtime_owned_roots, capture_disk_snapshot, record_sealed_upper_size,
    rewrite_lowers_with_prefix, runtime_owned_roots_for_live_config, write_image_config,
};
use crate::sandbox::process::Executor;
use crate::sandbox::resources::SandboxResources;
use crate::sandbox::ublk::{OverlaybdConfig, UblkCreateSpec, UblkDeviceManager};
use crate::sandbox::{GuestMetadata, SandboxLaunchConfig};
use crate::snapshot::{
    create_snapshot_dir, finish_snapshot, SnapshotAttachedDriveArtifacts, SnapshotHandle,
    SnapshotId, SnapshotImageArtifacts, SnapshotPlacement, SnapshotRecord, SnapshotRuntimeManifest,
    LINGCORE_BACKEND,
};
use crate::types::{
    ExtraDrive, ExtraDriveKind, RuntimeArtifactSet, SandboxId, VOLUME_DRIVE_SLOT_PREFIX,
};

const VM_STATE_FILE_NAME: &str = "vm_state.bin";
const RESTORE_DIR_NAME: &str = "restore";
const RESTORE_MEMORY_FILE: &str = "memory";
const RESTORE_STATE_FILE: &str = "state.json";
const MMDS_FILE_NAME: &str = "mmds.json";
const TOOLS_DRIVE_PATH: &str = "tools.ext4";
const USER_ROOTFS_DRIVE_PATH: &str = "user-rootfs";
const TAP_DEVICE_NAME: &str = "tap0";
const MMDS_ENDPOINT: &str = "169.254.169.254";
const VOLUME_DRIVE_PLACEHOLDER_SIZE: u64 = 4096;
const SNAPSHOT_DRIVE_CONCURRENCY: usize = 4;
const SECTOR_SIZE: u64 = 512;
const PAGE_SIZE: u64 = 4096;
/// Extra time on top of the socket timeout for the VMM to write dirty RAM to disk.
const SNAPSHOT_WRITE_BUDGET: std::time::Duration = std::time::Duration::from_secs(60);
const GUEST_ARP_NOTIFY_BOOT_ARG: &str = "sysctl.net.ipv4.conf.all.arp_notify=1";

fn append_boot_arg(boot_args: &mut Option<String>, arg: &str) {
    match boot_args {
        Some(existing) if !existing.trim().is_empty() => {
            existing.push(' ');
            existing.push_str(arg);
        }
        _ => *boot_args = Some(arg.to_owned()),
    }
}

fn ensure_boot_arg(boot_args: &mut Option<String>, prefix: &str, default_arg: &str) {
    let present = boot_args
        .as_deref()
        .is_some_and(|args| args.split_whitespace().any(|arg| arg.starts_with(prefix)));
    if !present {
        append_boot_arg(boot_args, default_arg);
    }
}

fn linux_disk_suffix(mut index: usize) -> String {
    let mut chars = Vec::new();
    loop {
        chars.push((b'a' + (index % 26) as u8) as char);
        index /= 26;
        if index == 0 {
            break;
        }
        index -= 1;
    }
    chars.iter().rev().collect()
}

fn build_drives_boot_arg(extra_drives: &[ExtraDrive]) -> Option<String> {
    let entries: Vec<String> = extra_drives
        .iter()
        .enumerate()
        .filter(|(_, drive)| !mounts_after_boot(drive))
        .map(|(index, drive)| {
            let mut entry = format!(
                "vd{}:{}",
                linux_disk_suffix(index + 2),
                drive.mount_path().display()
            );
            if let Some(sub_path) = drive.sub_path() {
                entry.push(':');
                entry.push_str(&sub_path.display().to_string());
            }
            entry
        })
        .collect();
    (!entries.is_empty()).then(|| format!("agentenv_drives={}", entries.join(",")))
}

fn mounts_after_boot(drive: &ExtraDrive) -> bool {
    drive.uses_reserved_slot() && drive.read_only()
}

/// `virtio_mmio.device=` arguments matching `lingcore`'s x86_64 MMIO slot
/// order (entropy, disks, network, balloon) for guest kernels built without
/// ACPI. Kernels with ACPI deduplicate these against the DSDT entries.
#[cfg(target_arch = "x86_64")]
fn lingcore_mmio_boot_args(disk_count: usize, network: bool, balloon: bool) -> Option<String> {
    const VIRTIO_BASE: u64 = 0xd000_0000;
    const SLOT_SIZE: u64 = 0x200;
    const IRQ_LINES: [u8; 17] = [
        5, 6, 7, 8, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23,
    ];

    let device_count = 1 + disk_count + usize::from(network) + usize::from(balloon);
    if device_count > IRQ_LINES.len() {
        return None;
    }
    let mut args = String::new();
    for (slot, irq) in IRQ_LINES.iter().take(device_count).enumerate() {
        if !args.is_empty() {
            args.push(' ');
        }
        args.push_str(&format!(
            "virtio_mmio.device={SLOT_SIZE}@{:#x}:{irq}",
            VIRTIO_BASE + slot as u64 * SLOT_SIZE
        ));
    }
    Some(args)
}

#[cfg(not(target_arch = "x86_64"))]
fn lingcore_mmio_boot_args(_disk_count: usize, _network: bool, _balloon: bool) -> Option<String> {
    None
}

fn volume_drive_slot_id(index: usize) -> String {
    format!("{VOLUME_DRIVE_SLOT_PREFIX}{index}")
}

fn create_work_dir(work_dir: Option<&Path>) -> Result<TempDir> {
    match work_dir {
        Some(parent) => {
            fs::create_dir_all(parent)
                .with_context(|| format!("create work_dir {}", parent.display()))?;
            TempDir::with_prefix_in("agentenv-lc-", parent).with_context(|| {
                format!("create sandbox work directory under {}", parent.display())
            })
        }
        None => TempDir::with_prefix("agentenv-lc-").context("create sandbox work directory"),
    }
}

fn disk_image_config_paths(common: &LingcoreCommonConfig) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    if let Some(rootfs) = &common.sandbox.rootfs_image_config {
        paths.push(rootfs.image_config_path.clone());
    }
    paths.extend(
        common
            .sandbox
            .extra_drives
            .iter()
            .map(|drive| drive.image_config_path().to_path_buf()),
    );
    paths
}

fn format_disk_flag(
    path: &Path,
    read_only: bool,
    rate: Option<&crate::cfg::DiskRateLimitConfig>,
) -> String {
    // `lingcore` escapes a literal comma in `--disk` paths as `,,`.
    let escaped = path.display().to_string().replace(',', ",,");
    let mut flag = format!("--disk={escaped}");
    if read_only {
        flag.push_str(",ro");
    }
    if let Some(rate) = rate.filter(|rate| rate.enabled) {
        if rate.bandwidth_bytes_per_sec > 0 {
            flag.push_str(&format!(",bytes={}", rate.bandwidth_bytes_per_sec));
        }
        if rate.iops > 0 {
            flag.push_str(&format!(",ops={}", rate.iops));
        }
    }
    flag
}

/// Check that `dir` reports sparse holes at 4 KiB page granularity before a
/// dirty delta is stacked over a base memory layer.
fn ensure_page_granular_sparse(dir: &Path) -> Result<()> {
    use std::io::{Seek, SeekFrom, Write};

    let probe_path = dir.join(".sparse-probe");
    let probe = File::create(&probe_path).context("create sparse granularity probe")?;
    let result = (|| {
        probe.set_len(4 * PAGE_SIZE)?;
        let mut probe = &probe;
        probe.seek(SeekFrom::Start(PAGE_SIZE))?;
        probe.write_all(&[0x5a; PAGE_SIZE as usize])?;
        let fd = probe.as_raw_fd();
        // SAFETY: `fd` is open for the duration of both offset queries.
        let data = unsafe { libc::lseek(fd, 0, libc::SEEK_DATA) };
        // SAFETY: `fd` is open for the duration of both offset queries.
        let hole = unsafe { libc::lseek(fd, PAGE_SIZE as libc::off_t, libc::SEEK_HOLE) };
        anyhow::ensure!(
            data == PAGE_SIZE as libc::off_t && hole == (2 * PAGE_SIZE) as libc::off_t,
            "staging filesystem reports sparse extents coarser than 4 KiB pages \
             (data={data}, hole={hole}); cannot stack a dirty memory delta safely"
        );
        Ok(())
    })();
    let _ = fs::remove_file(&probe_path);
    result
}

/// Scan allocated extents of a sparse RAM image into OverlayBD sector mappings.
fn sparse_memory_mappings(file: &File, virtual_size: u64) -> Result<Vec<SegmentMapping>> {
    let fd = file.as_raw_fd();
    let file_len = file.metadata()?.len();
    anyhow::ensure!(
        file_len == virtual_size,
        "unexpected sparse RAM image size: expected {virtual_size} bytes, got {file_len}"
    );
    let mut mappings = Vec::new();
    let mut pos = 0u64;
    while pos < file_len {
        // SAFETY: `fd` is open for the duration of the call; SEEK_DATA only queries offsets.
        let data = unsafe { libc::lseek(fd, pos as libc::off_t, libc::SEEK_DATA) };
        if data < 0 {
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() == Some(libc::ENXIO) {
                break;
            }
            return Err(error).context("seek sparse memory data");
        }
        let data = data as u64;
        // SAFETY: `fd` is open for the duration of the call; SEEK_HOLE only queries offsets.
        let hole = unsafe { libc::lseek(fd, data as libc::off_t, libc::SEEK_HOLE) };
        if hole < 0 {
            return Err(std::io::Error::last_os_error()).context("seek sparse memory hole");
        }
        let end = (hole as u64).min(virtual_size);
        // Widen to page boundaries: filesystem block extents may be sub-page on
        // some filesystems, while `write_dirty` writes whole 4 KiB pages.
        let start = data & !(PAGE_SIZE - 1);
        let stop = ((end + PAGE_SIZE - 1) & !(PAGE_SIZE - 1)).min(virtual_size);
        let mut offset = start;
        while offset < stop {
            let sectors = ((stop - offset) / SECTOR_SIZE).min(u64::from(Segment::MAX_LENGTH));
            mappings.push(SegmentMapping::new(
                offset / SECTOR_SIZE,
                sectors as u32,
                offset / SECTOR_SIZE,
                false,
                0,
            ));
            offset += sectors * SECTOR_SIZE;
        }
        pos = end.max(data + 1);
    }
    Ok(mappings)
}

async fn write_sparse_memory_layer(
    sparse_image: &Path,
    virtual_size: u64,
    output_dir: &Path,
    mode: OverlaybdCompactOutput,
    compute_digest: bool,
) -> Result<Option<overlaybd::layer::LayerFile>> {
    let path = sparse_image.to_path_buf();
    let (file, mappings) = tokio::task::spawn_blocking(move || -> Result<_> {
        let file = File::open(&path)
            .with_context(|| format!("open sparse memory image {}", path.display()))?;
        let mappings = sparse_memory_mappings(&file, virtual_size)?;
        Ok((file, mappings))
    })
    .await
    .context("join sparse memory extent scan")??;
    drop(file);
    if mappings.is_empty() {
        return Ok(None);
    }
    let source: Arc<dyn VirtualFile> =
        Arc::new(LocalFile::open_ro(sparse_image).context("open sparse memory virtual file")?);
    write_virtual_file_memory_layer(
        &[source],
        &mappings,
        virtual_size,
        output_dir,
        mode,
        compute_digest,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn stack_memory_layers(
    base_config_path: Option<&Path>,
    base_layers: &LayerChain,
    delta: Option<overlaybd::layer::LayerFile>,
    output_dir: &Path,
    overlaybd_global_config_path: &Path,
    runtime_mem_root: &Path,
    compaction_output: OverlaybdCompactOutput,
    compute_digest: bool,
) -> Result<(LayerChain, bool, usize)> {
    let mut roots = base_config_path.map_or_else(
        || canonicalized_runtime_owned_roots().to_vec(),
        |path| runtime_owned_roots_for_live_config(canonicalized_runtime_owned_roots(), path),
    );
    let runtime_mem_root =
        fs::canonicalize(runtime_mem_root).unwrap_or_else(|_| runtime_mem_root.to_path_buf());
    if !roots.contains(&runtime_mem_root) {
        roots.push(runtime_mem_root);
    }
    rewrite_lowers_with_prefix(
        base_layers,
        overlaybd_global_config_path,
        output_dir,
        delta,
        "mem_compacted.commit",
        &roots,
        compaction_output,
        compute_digest,
    )
    .await
}

/// Paused state persisted by the orchestrator and decoded by
/// [`crate::sandbox::LingcoreSandboxFactory`].
#[derive(Debug)]
pub struct LingcorePausedState {
    snapshot_config: LingcoreSnapshotConfig,
}

impl LingcorePausedState {
    pub fn new(snapshot_config: LingcoreSnapshotConfig) -> Self {
        Self { snapshot_config }
    }

    pub fn decode(state: serde_json::Value) -> Result<Self> {
        let snapshot_config: LingcoreSnapshotConfig =
            serde_json::from_value(state).context("deserialize lingcore paused state")?;
        snapshot_config
            .common
            .validate_persisted()
            .context("validate lingcore paused state")?;
        Ok(Self::new(snapshot_config))
    }

    pub fn snapshot_config(&self) -> &LingcoreSnapshotConfig {
        &self.snapshot_config
    }
}

impl PausedSandboxState for LingcorePausedState {
    fn control_plane_port(&self) -> Option<u16> {
        let port = self.snapshot_config.common.sandbox.control_plane_port;
        (port != 0).then_some(port)
    }

    fn encode(&self) -> Result<serde_json::Value> {
        serde_json::to_value(&self.snapshot_config).context("serialize lingcore paused state")
    }

    fn runtime_artifacts(&self) -> RuntimeArtifactSet {
        RuntimeArtifactSet::from_overlaybd_image_configs(disk_image_config_paths(
            &self.snapshot_config.common,
        ))
    }
}

enum LaunchMode {
    Fresh(LingcoreSandboxConfig),
    Snapshot(LingcoreSnapshotConfig),
    Paused(LingcoreSnapshotConfig),
}

impl LaunchMode {
    fn common(&self) -> &LingcoreCommonConfig {
        match self {
            Self::Fresh(config) => &config.common,
            Self::Snapshot(config) | Self::Paused(config) => &config.common,
        }
    }

    fn validate(&self) -> Result<()> {
        match self {
            Self::Fresh(config) => config.validate(),
            Self::Snapshot(config) | Self::Paused(config) => config.common.validate(),
        }
    }
}

/// Marks a capture failure that left the guest running untouched, so recovery
/// propagates it instead of sending a redundant `resume` order.
#[derive(Debug)]
struct GuestUnchanged(anyhow::Error);

impl std::fmt::Display for GuestUnchanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

impl std::error::Error for GuestUnchanged {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0.as_ref())
    }
}

/// A sandbox run by an external `lingcore` process over its control socket.
pub struct LingcoreSandbox {
    id: SandboxId,
    launch: LaunchMode,
    storage_root: PathBuf,
    /// True when no persistent storage root was supplied and `storage_root`
    /// points inside `work_dir`, which is deleted with the sandbox.
    ephemeral_storage: bool,
    work_dir: Arc<TempDir>,
    instance: LingcoreInstance,
    resources: SandboxResources,
    envd_instance: Option<EnvdInstance>,
    current_rootfs_virtual_size: Option<u64>,
    current_network_policy: Option<SandboxNetworkPolicy>,
    current_custom_extension_params: Option<CustomExtensionParams>,
    frozen_volume_mounts: Vec<(PathBuf, String)>,
    initial_guest_drive_mounts: Vec<(usize, ExtraDrive)>,
    paused_state_consumed: bool,
    memory_layers: LayerChain,
    pending_memory_layer_reclaims: Vec<DeferredMemoryLayerReclaim>,
    memory_layer_reclaim_task: Option<tokio::task::JoinHandle<()>>,
}

/// Apply host-local settings on restore or paused resume. `confine` filters
/// host syscalls rather than guest-visible devices, so it follows the node's
/// current security policy instead of the value persisted at capture time.
fn apply_node_runtime_overrides(common: &mut LingcoreCommonConfig, global: &crate::cfg::AppConfig) {
    common.lingcore_binary = global.resolved_lingcore_binary_path();
    common.confine = global.lingcore.confine;
}

impl LingcoreSandbox {
    pub fn new(
        mut config: LingcoreSandboxConfig,
        id: SandboxId,
        storage_root: Option<&Path>,
    ) -> Result<Self> {
        let (mut physical_drives, mut volume_drives): (Vec<_>, Vec<_>) =
            std::mem::take(&mut config.common.sandbox.extra_drives)
                .into_iter()
                .partition(|drive| !drive.uses_reserved_slot());
        volume_drives.sort_by_key(ExtraDrive::is_volume);
        config.common.physical_extra_drive_count = physical_drives.len();
        let max_extra = MAX_DISKS.saturating_sub(2);
        config.common.volume_drive_slots = ConfigManager::global_config()
            .volume
            .max_volume_count
            .min(max_extra.saturating_sub(config.common.physical_extra_drive_count));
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
            .enumerate()
            .filter(|(_, drive)| mounts_after_boot(drive))
            .map(|(index, drive)| (index, drive.clone()))
            .collect();
        let mut sandbox = Self::build(id, LaunchMode::Fresh(config), storage_root)?;
        sandbox.initial_guest_drive_mounts = initial_guest_drive_mounts;
        Ok(sandbox)
    }

    pub fn from_snapshot(
        snapshot: &SnapshotRecord<Arc<SnapshotHandle>>,
        launch_config: &SandboxLaunchConfig,
        storage_root: Option<&Path>,
    ) -> Result<Self> {
        let mut snapshot_config = LingcoreSnapshotConfig::from_runnable_snapshot(snapshot)?;
        snapshot_config
            .common
            .sandbox
            .apply_snapshot_launch(snapshot, launch_config)?;
        let initial_guest_drive_mounts = if launch_config.extra_drives_in_snapshot {
            Vec::new()
        } else {
            let first_slot_index = snapshot_config.common.sandbox.extra_drives.len()
                - launch_config.extra_drives.len();
            launch_config
                .extra_drives
                .iter()
                .cloned()
                .enumerate()
                .map(|(index, drive)| (first_slot_index + index, drive))
                .collect()
        };
        let mut sandbox = Self::build(
            launch_config.sandbox_id,
            LaunchMode::Snapshot(snapshot_config),
            storage_root,
        )?;
        sandbox.resources.source_snapshot = Some(snapshot.manifest.clone());
        sandbox.initial_guest_drive_mounts = initial_guest_drive_mounts;
        Ok(sandbox)
    }

    pub fn from_paused_state(
        state: &LingcorePausedState,
        id: SandboxId,
        envd_access_token: Option<EnvdAccessToken>,
        storage_root: &Path,
    ) -> Result<Self> {
        let mut snapshot = state.snapshot_config().clone();
        snapshot
            .common
            .sandbox
            .set_runtime_identity(id, envd_access_token);
        Self::build(id, LaunchMode::Paused(snapshot), Some(storage_root))
    }

    fn from_snapshot_config(
        mut snapshot: LingcoreSnapshotConfig,
        id: SandboxId,
        envd_access_token: Option<EnvdAccessToken>,
        storage_root: Option<&Path>,
    ) -> Result<Self> {
        if snapshot.common.volume_drive_slots == 0 {
            snapshot.common.physical_extra_drive_count = snapshot.common.sandbox.extra_drives.len();
        }
        snapshot
            .common
            .sandbox
            .set_runtime_identity(id, envd_access_token);
        Self::build(id, LaunchMode::Snapshot(snapshot), storage_root)
    }

    fn snapshot_config_from_manifest(
        manifest: &SnapshotRuntimeManifest,
        mut common: LingcoreCommonConfig,
    ) -> LingcoreSnapshotConfig {
        common.sandbox.apply_snapshot_manifest(manifest);
        common.physical_extra_drive_count = manifest.physical_extra_drive_count;
        common.volume_drive_slots = manifest.volume_drive_slots;
        LingcoreSnapshotConfig {
            backend: LINGCORE_BACKEND.to_string(),
            common,
            vm_state_path: manifest.vm_state_path.clone(),
            mem_overlaybd_config: OverlaybdConfig {
                layers: Some(manifest.memory.layers.clone()),
                image_config_path: manifest.memory.image_config_path.clone(),
                read_only: true,
                runtime_upper_mode: overlaybd::config::UpperMode::Sparse,
            },
            mem_virtual_size: manifest.memory.virtual_size,
            memory_startup_pack: manifest.memory_startup_pack.clone(),
        }
    }

    fn build(id: SandboxId, mut launch: LaunchMode, storage_root: Option<&Path>) -> Result<Self> {
        if let LaunchMode::Snapshot(config) | LaunchMode::Paused(config) = &mut launch {
            apply_node_runtime_overrides(&mut config.common, ConfigManager::global_config());
            config
                .common
                .sandbox
                .guest_metadata
                .get_or_insert_with(|| GuestMetadata::new(id, "unknown"))
                .sandbox_id = id.to_string();
        }
        let work_dir = Arc::new(create_work_dir(
            launch.common().sandbox.work_base_dir.as_deref(),
        )?);
        let instance = LingcoreInstance::new(work_dir.path().to_path_buf());
        let current_network_policy = launch.common().sandbox.network_policy.clone();
        let current_custom_extension_params =
            launch.common().sandbox.custom_extension_params.clone();
        Ok(Self {
            id,
            current_rootfs_virtual_size: launch.common().sandbox.rootfs_virtual_size,
            launch,
            storage_root: storage_root.unwrap_or(work_dir.path()).to_path_buf(),
            ephemeral_storage: storage_root.is_none(),
            work_dir,
            instance,
            resources: SandboxResources::default(),
            envd_instance: None,
            current_network_policy,
            current_custom_extension_params,
            frozen_volume_mounts: Vec::new(),
            initial_guest_drive_mounts: Vec::new(),
            paused_state_consumed: false,
            memory_layers: LayerChain::default(),
            pending_memory_layer_reclaims: Vec::new(),
            memory_layer_reclaim_task: None,
        })
    }

    fn mmds_metadata(&self, common: &LingcoreCommonConfig) -> GuestMetadata {
        common
            .sandbox
            .guest_metadata
            .clone()
            .unwrap_or_else(|| GuestMetadata::new(self.id, "unknown"))
    }

    fn write_mmds_file(&self, common: &LingcoreCommonConfig) -> Result<PathBuf> {
        let path = self.work_dir.path().join(MMDS_FILE_NAME);
        let document = serde_json::to_vec(&self.mmds_metadata(common))
            .context("serialize guest MMDS metadata")?;
        fs::write(&path, document).context("write guest MMDS document")?;
        Ok(path)
    }

    fn log_dir(&self, common: &LingcoreCommonConfig) -> PathBuf {
        common
            .sandbox
            .serial_output_base_dir
            .as_ref()
            .map(|base| base.join(self.id.to_string()))
            .unwrap_or_else(|| self.work_dir.path().join("logs"))
    }

    fn stdio_paths(&self, common: &LingcoreCommonConfig) -> (Option<PathBuf>, Option<PathBuf>) {
        let capture = common
            .log_level
            .as_deref()
            .is_some_and(|level| !level.trim().is_empty());
        if !capture && common.stdout_path.is_none() && common.stderr_path.is_none() {
            return (None, None);
        }
        let dir = self.log_dir(common);
        // Resolve against the parent working directory once: the parent opens
        // these files and passes stderr as `--log-file`, while `lingcore` runs
        // with `work_dir` as its working directory.
        let absolutize = |path: PathBuf| {
            if path.is_absolute() {
                return path;
            }
            match std::env::current_dir() {
                Ok(cwd) => cwd.join(path),
                Err(_) => path,
            }
        };
        (
            (capture || common.stdout_path.is_some()).then(|| {
                absolutize(
                    common
                        .stdout_path
                        .clone()
                        .unwrap_or_else(|| dir.join("lingcore-stdout.log")),
                )
            }),
            (capture || common.stderr_path.is_some()).then(|| {
                absolutize(
                    common
                        .stderr_path
                        .clone()
                        .unwrap_or_else(|| dir.join("lingcore-stderr.log")),
                )
            }),
        )
    }

    fn init_envd_instance(&mut self, interaction_ip: Ipv4Addr, common: &LingcoreCommonConfig) {
        let envd_base_url = format!(
            "http://{}:{}",
            interaction_ip, common.sandbox.control_plane_port
        );
        self.envd_instance = Some(EnvdInstance::new(
            envd_base_url,
            common.sandbox.envd_access_token.clone(),
        ));
    }

    async fn allocate_network_slot(
        &mut self,
        policy: Option<SandboxNetworkPolicy>,
    ) -> Result<&mut SlotLease> {
        let lease = NetworkManager::global().allocate_configured(policy).await?;
        Ok(self.resources.network_slot.insert(lease))
    }

    async fn prepare_tools_drive(&mut self) -> Result<()> {
        if self.resources.tools_ublk_device.is_some() {
            return Ok(());
        }
        let config = ConfigManager::global_config();
        if let Some(image_config) = crate::sandbox::resolve_tools_image(
            config,
            &self.launch.common().sandbox.tools_drive_version,
        )
        .await?
        {
            self.resources.tools_ublk_device = Some(
                UblkDeviceManager::global()
                    .get_or_create_shared_tools(&UblkCreateSpec {
                        image_config,
                        global_config: config.ublk.overlaybd.global_config_path.clone(),
                        read_only_upper: false,
                    })
                    .await?,
            );
        }
        Ok(())
    }

    fn link_tools_drive(&self, common: &LingcoreCommonConfig) -> Result<PathBuf> {
        let tools_path = match &self.resources.tools_ublk_device {
            Some(device) => device.device_path().to_path_buf(),
            None => common
                .sandbox
                .resolved_tools_drive_path(ConfigManager::global_config())?,
        };
        let tools_path = fs::canonicalize(&tools_path).with_context(|| {
            format!(
                "resolve tools drive '{}'",
                common.sandbox.tools_drive_version
            )
        })?;
        let link = self.work_dir.path().join(TOOLS_DRIVE_PATH);
        std::os::unix::fs::symlink(&tools_path, &link)
            .with_context(|| format!("link tools drive {}", tools_path.display()))?;
        Ok(link)
    }

    async fn attach_user_rootfs(
        &mut self,
        rootfs_image_config: &OverlaybdConfig,
        requested_virtual_size: Option<u64>,
        known_source_virtual_size: Option<u64>,
        allow_shrink: bool,
    ) -> Result<()> {
        let global_cfg_path = ConfigManager::global_config()
            .ublk
            .overlaybd
            .global_config_path
            .clone();
        let runtime_dir = self.storage_root.join("overlaybd");
        let layers = rootfs_image_config.resolve_layers().await?;
        let (image, source_root) =
            crate::sandbox::ublk::load_runtime_source(&rootfs_image_config.image_config_path)?;
        let manager = UblkDeviceManager::global();
        let source_image_config = &rootfs_image_config.image_config_path;
        let runtime_device = if matches!(self.launch, LaunchMode::Paused(_)) {
            // Everything before this point is read-only preparation; once writable
            // storage is opened, a failed resume must discard the paused record.
            self.paused_state_consumed = true;
            manager
                .open_overlaybd_runtime(
                    source_image_config,
                    &global_cfg_path,
                    known_source_virtual_size.context("paused rootfs size")?,
                    layers,
                )
                .await?
        } else {
            if matches!(self.launch, LaunchMode::Snapshot(_)) {
                match tokio::fs::remove_dir_all(&runtime_dir).await {
                    Ok(()) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
            }
            manager
                .create_overlaybd_runtime_device(
                    CreateOverlaybdRuntimeDeviceRequest {
                        image,
                        source_root: &source_root,
                        global_config: &global_cfg_path,
                        runtime_dir: &runtime_dir,
                        read_only: rootfs_image_config.read_only,
                        runtime_upper_mode: rootfs_image_config.runtime_upper_mode,
                        requested_virtual_size,
                        known_source_virtual_size,
                        allow_shrink,
                    },
                    layers,
                )
                .await
                .context("create user image overlaybd runtime device")?
        };
        let device_path = runtime_device.device.device_path().to_path_buf();
        self.current_rootfs_virtual_size = Some(runtime_device.actual_virtual_size);
        self.resources.rootfs_runtime = Some(runtime_device);
        std::os::unix::fs::symlink(
            &device_path,
            self.work_dir.path().join(USER_ROOTFS_DRIVE_PATH),
        )
        .context("symlink user-rootfs to ublk device")?;
        Ok(())
    }

    async fn prepare_snapshot_backing_drives(
        &mut self,
        extra_drives: &[ExtraDrive],
        mode: impl Fn(usize) -> ExtraDrivePrepareMode,
    ) -> Result<Vec<DriveMount>> {
        if extra_drives.is_empty() {
            self.resources.extra_drive_runtimes.clear();
            return Ok(Vec::new());
        }
        let global = ConfigManager::global_config();
        prepare_extra_drives(
            extra_drives,
            &global.ublk.overlaybd.global_config_path,
            self.work_dir.path(),
            &self.storage_root,
            global.ublk.overlaybd.runtime_upper_mode,
            mode,
            &mut self.resources.extra_drive_runtimes,
        )
        .await
    }

    fn prepare_volume_drive_slots(
        &self,
        physical_extra_drive_count: usize,
        count: usize,
    ) -> Result<Vec<DriveMount>> {
        let mut slots = Vec::with_capacity(count);
        for index in 0..count {
            let drive_id = volume_drive_slot_id(index);
            let attachment_name = format!("{drive_id}.img");
            let attachment_path = self.work_dir.path().join(&attachment_name);
            let file = fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&attachment_path)
                .with_context(|| {
                    format!("create reserved volume drive {}", attachment_path.display())
                })?;
            file.set_len(VOLUME_DRIVE_PLACEHOLDER_SIZE)?;
            slots.push(DriveMount {
                drive_id,
                attachment_path,
                read_only: false,
            });
        }
        validate_machine_shape(
            self.launch.common().vcpu_count,
            self.launch.common().mem_size_mib,
            2 + physical_extra_drive_count + count,
        )?;
        Ok(slots)
    }

    fn bind_volume_drive_slot(&self, slot: &mut DriveMount, drive: &DriveMount) -> Result<()> {
        fs::remove_file(&slot.attachment_path)
            .with_context(|| format!("remove placeholder {}", slot.attachment_path.display()))?;
        std::os::unix::fs::symlink(&drive.attachment_path, &slot.attachment_path).with_context(
            || {
                format!(
                    "bind reserved drive {} to {}",
                    slot.attachment_path.display(),
                    drive.attachment_path.display()
                )
            },
        )?;
        slot.read_only = drive.read_only;
        Ok(())
    }

    fn base_vmm_args(
        &self,
        common: &LingcoreCommonConfig,
        tools_link: &Path,
        extra_mounts: &[DriveMount],
        mmds_path: &Path,
        stderr_path: Option<&Path>,
    ) -> Vec<String> {
        let mut args = vec![
            format!("--memory={}", common.mem_size_mib),
            format!("--vcpus={}", common.vcpu_count),
            format!("--control={}", self.instance.control_path().display()),
            format_disk_flag(tools_link, true, None),
            format_disk_flag(
                &self.work_dir.path().join(USER_ROOTFS_DRIVE_PATH),
                common
                    .sandbox
                    .rootfs_image_config
                    .as_ref()
                    .is_some_and(|image| image.read_only),
                Some(&common.sandbox.disk_rate_limit),
            ),
        ];
        for drive in extra_mounts {
            args.push(format_disk_flag(
                &drive.attachment_path,
                drive.read_only,
                None,
            ));
        }
        args.push(format!("--network=tap:{TAP_DEVICE_NAME}"));
        args.push(format!(
            "--metadata={MMDS_ENDPOINT}={}",
            mmds_path.display()
        ));
        if common.balloon {
            args.push("--balloon".to_string());
        }
        args.push(format!(
            "--seccomp={}",
            if common.confine { "errno" } else { "none" }
        ));
        if let Some(stderr) = stderr_path {
            args.push(format!("--log-file={}", stderr.display()));
        }
        // lingcore defaults to Warn; -v is Info, -vv is Debug, -vvv is Trace.
        match common.log_level.as_deref().map(str::trim) {
            Some(level) if level.eq_ignore_ascii_case("info") => args.push("-v".to_string()),
            Some(level) if level.eq_ignore_ascii_case("debug") => args.push("-vv".to_string()),
            Some(level) if level.eq_ignore_ascii_case("trace") => args.push("-vvv".to_string()),
            _ => {}
        }
        args
    }

    async fn spawn_vmm(
        &mut self,
        common: &LingcoreCommonConfig,
        args: &[String],
        netns: &Path,
    ) -> Result<()> {
        let (stdout_path, stderr_path) = self.stdio_paths(common);
        self.instance
            .spawn_with_netns(
                &common.lingcore_binary,
                args,
                stdout_path.as_deref(),
                stderr_path.as_deref(),
                Some(netns),
            )
            .await?;
        self.instance
            .wait_for_ready(
                common.runtime_policy.socket_timeout,
                common.runtime_policy.socket_poll_interval,
            )
            .await
    }

    fn stage_restore_dir(&self, mem_device_path: &Path, vm_state_path: &Path) -> Result<PathBuf> {
        let restore_dir = self.work_dir.path().join(RESTORE_DIR_NAME);
        match fs::remove_dir_all(&restore_dir) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        fs::create_dir_all(&restore_dir)?;
        std::os::unix::fs::symlink(mem_device_path, restore_dir.join(RESTORE_MEMORY_FILE))
            .context("link shared memory device into restore directory")?;
        let state = fs::canonicalize(vm_state_path).context("resolve VM state path")?;
        std::os::unix::fs::symlink(state, restore_dir.join(RESTORE_STATE_FILE))
            .context("link VM state into restore directory")?;
        Ok(restore_dir)
    }

    async fn start_fresh(&mut self, config: LingcoreSandboxConfig) -> Result<()> {
        let tools_link = self.link_tools_drive(&config.common)?;
        let rootfs_image_config = config
            .common
            .sandbox
            .rootfs_image_config
            .clone()
            .context("fresh sandbox rootfs image config is missing")?;
        self.attach_user_rootfs(
            &rootfs_image_config,
            config.common.sandbox.rootfs_virtual_size,
            None,
            config.common.sandbox.rootfs_allow_shrink,
        )
        .await?;

        let mut boot_args = config.boot_args.clone();
        ensure_boot_arg(&mut boot_args, "root=", "root=/dev/vda");
        ensure_boot_arg(&mut boot_args, "init=", "init=/init");
        ensure_boot_arg(&mut boot_args, "pci=", "pci=off");

        let global = ConfigManager::global_config();
        let extra_drive_attachments = prepare_extra_drives(
            &config.common.sandbox.extra_drives,
            &global.ublk.overlaybd.global_config_path,
            self.work_dir.path(),
            &self.storage_root,
            global.ublk.overlaybd.runtime_upper_mode,
            |_| ExtraDrivePrepareMode::Fresh {
                allow_shrink: global.ublk.overlaybd.allow_shrink,
            },
            &mut self.resources.extra_drive_runtimes,
        )
        .await
        .context("prepare extra drives")?;

        if let Some(drives_arg) = build_drives_boot_arg(&config.common.sandbox.extra_drives) {
            append_boot_arg(&mut boot_args, &drives_arg);
        }

        let slot = self
            .allocate_network_slot(config.common.sandbox.network_policy.clone())
            .await?;
        let interaction_ip = slot.host_interaction_ip;
        let netns = slot.namespace_path();
        append_boot_arg(&mut boot_args, &slot.build_ip_boot_arg());
        append_boot_arg(&mut boot_args, GUEST_ARP_NOTIFY_BOOT_ARG);

        if let Some(client) = CustomExtensionClient::global() {
            let mut guard =
                CustomExtensionHookGuard::new(client, self.id, config.common.sandbox.team_id);
            let extra = guard
                .start_fresh(
                    &netns.to_string_lossy(),
                    interaction_ip,
                    config.common.sandbox.custom_extension_params.as_ref(),
                    config.common.sandbox.user_metadata.as_ref(),
                )
                .await?;
            self.resources.custom_extension_hook_guard = Some(guard);
            if let Some(extra) = extra.filter(|args| !args.trim().is_empty()) {
                append_boot_arg(&mut boot_args, &extra);
            }
        }

        let physical_count = config.common.physical_extra_drive_count;
        anyhow::ensure!(
            physical_count <= extra_drive_attachments.len(),
            "fresh sandbox expects {physical_count} physical extra drives"
        );
        let (physical, volumes) = extra_drive_attachments.split_at(physical_count);
        let mut slots =
            self.prepare_volume_drive_slots(physical_count, config.common.volume_drive_slots)?;
        anyhow::ensure!(
            volumes.len() <= slots.len(),
            "fresh sandbox has more volume drives than reserved volume slots"
        );
        for (slot, drive) in slots.iter_mut().zip(volumes) {
            self.bind_volume_drive_slot(slot, drive)?;
        }
        let mut all_mounts = physical.to_vec();
        all_mounts.extend(slots);
        if let Some(mmio_args) =
            lingcore_mmio_boot_args(2 + all_mounts.len(), true, config.common.balloon)
        {
            append_boot_arg(&mut boot_args, &mmio_args);
        }

        let mmds_path = self.write_mmds_file(&config.common)?;
        let kernel_image =
            fs::canonicalize(&config.kernel_image).unwrap_or_else(|_| config.kernel_image.clone());
        let (_, stderr_path) = self.stdio_paths(&config.common);
        let mut args = self.base_vmm_args(
            &config.common,
            &tools_link,
            &all_mounts,
            &mmds_path,
            stderr_path.as_deref(),
        );
        args.push(format!("--kernel={}", kernel_image.display()));
        args.push(format!("--cmdline={}", boot_args.unwrap_or_default()));

        self.spawn_vmm(&config.common, &args, &netns).await?;
        self.init_envd_instance(interaction_ip, &config.common);
        debug!(sandbox_id = %self.id, "fresh lingcore sandbox started");
        Ok(())
    }

    async fn start_resume(&mut self, config: LingcoreSnapshotConfig) -> Result<()> {
        // Resolve the read-only VM state first: failing after writable storage
        // is opened would discard a paused record that is still usable.
        let vm_state_path =
            fs::canonicalize(&config.vm_state_path).context("resolve VM state path")?;
        anyhow::ensure!(
            UblkDeviceManager::global().is_available(),
            "snapshot resume requires an available ublk daemon client"
        );
        self.memory_layers = config.mem_overlaybd_config.resolve_layers().await?;
        let rootfs_virtual_size = config
            .common
            .sandbox
            .rootfs_virtual_size
            .context("snapshot rootfs virtual size is missing")?;
        self.current_rootfs_virtual_size = Some(rootfs_virtual_size);

        let tools_link = self.link_tools_drive(&config.common)?;
        let rootfs_image_config = config
            .common
            .sandbox
            .rootfs_image_config
            .clone()
            .context("snapshot rootfs image config is missing")?;
        self.attach_user_rootfs(
            &rootfs_image_config,
            Some(rootfs_virtual_size),
            Some(rootfs_virtual_size),
            false,
        )
        .await?;

        // Prepare snapshot-backed drives and bind all reserved slots before
        // spawning: `lingcore --restore` opens every disk during assembly.
        let new_indices: Vec<usize> = self
            .initial_guest_drive_mounts
            .iter()
            .map(|(index, _)| *index)
            .collect();
        let allow_shrink = ConfigManager::global_config().ublk.overlaybd.allow_shrink;
        let paused = matches!(self.launch, LaunchMode::Paused(_));
        let extra_drive_attachments = self
            .prepare_snapshot_backing_drives(&config.common.sandbox.extra_drives, |index| {
                if new_indices.contains(&index)
                    && config.common.sandbox.extra_drives[index].kind()
                        == ExtraDriveKind::LaunchSlot
                {
                    ExtraDrivePrepareMode::Fresh { allow_shrink }
                } else if paused {
                    ExtraDrivePrepareMode::Paused
                } else {
                    ExtraDrivePrepareMode::Snapshot
                }
            })
            .await
            .context("prepare snapshot-backed extra drives for resume")?;
        let physical_count = config.common.physical_extra_drive_count;
        anyhow::ensure!(
            physical_count <= extra_drive_attachments.len(),
            "snapshot expects {physical_count} physical extra drives"
        );
        let (physical, volumes) = extra_drive_attachments.split_at(physical_count);
        let mut slots =
            self.prepare_volume_drive_slots(physical_count, config.common.volume_drive_slots)?;
        anyhow::ensure!(
            volumes.len() <= slots.len(),
            "snapshot has more launch-time drives than reserved volume slots"
        );
        for (slot, drive) in slots.iter_mut().zip(volumes) {
            self.bind_volume_drive_slot(slot, drive)?;
        }
        let mut all_mounts = physical.to_vec();
        all_mounts.extend(slots);

        self.allocate_network_slot(None).await?;
        let slot = NetworkManager::global()
            .configure(
                &mut self.resources.network_slot,
                config.common.sandbox.network_policy.clone(),
            )
            .await
            .context("configure sandbox egress policy for resume")?;
        let interaction_ip = slot.host_interaction_ip;
        let netns = slot.namespace_path();

        if let Some(client) = CustomExtensionClient::global() {
            let mut guard =
                CustomExtensionHookGuard::new(client, self.id, config.common.sandbox.team_id);
            guard
                .start_resume(
                    &netns.to_string_lossy(),
                    interaction_ip,
                    config.common.sandbox.custom_extension_params.as_ref(),
                    config.common.sandbox.user_metadata.as_ref(),
                )
                .await?;
            self.resources.custom_extension_hook_guard = Some(guard);
        }

        // Paused and snapshot memory configs carry immutable lowers only: the
        // VMM maps the shared device MAP_PRIVATE (copy-on-write).
        let mem_device_path = self.acquire_shared_mem_device(&config).await?;
        let restore_dir = self.stage_restore_dir(&mem_device_path, &vm_state_path)?;
        let mmds_path = self.write_mmds_file(&config.common)?;
        let (_, stderr_path) = self.stdio_paths(&config.common);
        let mut args = self.base_vmm_args(
            &config.common,
            &tools_link,
            &all_mounts,
            &mmds_path,
            stderr_path.as_deref(),
        );
        args.push(format!("--restore={}", restore_dir.display()));

        self.spawn_vmm(&config.common, &args, &netns).await?;
        self.init_envd_instance(interaction_ip, &config.common);
        debug!(sandbox_id = %self.id, "lingcore sandbox restored from snapshot");
        Ok(())
    }

    async fn acquire_shared_mem_device(
        &mut self,
        config: &LingcoreSnapshotConfig,
    ) -> Result<PathBuf> {
        let mem_global_config = ConfigManager::global_config()
            .memory_snapshot
            .overlaybd_global_config_path
            .clone();
        if let Some(pack) = &config.memory_startup_pack {
            if matches!(
                pack.source,
                crate::snapshot::ResolvedStartupPackSource::OssUrl(_)
            ) {
                UblkDeviceManager::global()
                    .prefetch_startup_pack(
                        &config.mem_overlaybd_config.image_config_path,
                        &mem_global_config,
                        pack,
                    )
                    .await;
            }
        }
        let mem_device = UblkDeviceManager::global()
            .get_or_create_shared_mem(
                &UblkCreateSpec {
                    image_config: config.mem_overlaybd_config.image_config_path.clone(),
                    global_config: mem_global_config.clone(),
                    read_only_upper: false,
                },
                config.mem_virtual_size,
                self.resources.source_snapshot.clone(),
            )
            .await
            .context("create or reuse shared memory ublk device for resume")?;
        let device_path = mem_device.device_path().to_path_buf();
        if let Some(pack) = &config.memory_startup_pack {
            if matches!(
                pack.source,
                crate::snapshot::ResolvedStartupPackSource::LocalPath(_)
            ) {
                self.resources.startup_prefetch_task =
                    Some(crate::sandbox::ublk::submit_local_startup_prefetch(
                        mem_device.clone(),
                        mem_global_config,
                        pack.clone(),
                    ));
            }
        }
        self.resources.mem_ublk_device = Some(mem_device);
        Ok(device_path)
    }

    pub async fn start(&mut self) -> Result<()> {
        self.start_nowait().await?;
        self.wait_for_ready().await
    }

    pub(crate) async fn start_nowait(&mut self) -> Result<()> {
        crate::deps::ensure_lingcore(ConfigManager::global_config()).await?;
        self.prepare_tools_drive().await?;
        self.launch.validate()?;
        match &self.launch {
            LaunchMode::Fresh(config) => self.start_fresh(config.clone()).await,
            LaunchMode::Snapshot(config) | LaunchMode::Paused(config) => {
                self.start_resume(config.clone()).await
            }
        }
    }

    pub(crate) async fn wait_for_ready(&self) -> Result<()> {
        let envd = self
            .envd_instance
            .as_ref()
            .context("envd instance not initialized")?;
        let policy = self.launch.common().runtime_policy;
        envd.wait_for_ready(policy.envd_timeout, policy.envd_poll_interval)
            .await?;
        if let Some(tools) = &self.resources.tools_ublk_device {
            let _ = UblkDeviceManager::global()
                .notify_sandbox_ready(&[tools.canonical_image_config_path()])
                .await;
        }
        if let Some(device) = &self.resources.mem_ublk_device {
            UblkDeviceManager::global()
                .notify_sandbox_ready(&[device.canonical_image_config_path()])
                .await;
        }
        if let Some(runtime) = &self.resources.rootfs_runtime {
            if let Some(source) = &self.launch.common().sandbox.rootfs_image_config {
                UblkDeviceManager::global()
                    .notify_sandbox_ready(&[&source.image_config_path, &runtime.image_config_path])
                    .await;
            }
        }
        let sandbox_cfg = &self.launch.common().sandbox;
        envd.init(
            sandbox_cfg.env_vars.clone(),
            sandbox_cfg.default_workdir.clone(),
            sandbox_cfg.default_user.clone(),
        )
        .await?;
        if !self.initial_guest_drive_mounts.is_empty() {
            guest_volumes::mount_initial_guest_drives(
                envd.clone(),
                self.initial_guest_drive_mounts.clone(),
            )
            .await?;
        }
        Ok(())
    }

    fn has_writable_persistent_volumes(&self) -> bool {
        self.launch
            .common()
            .sandbox
            .extra_drives
            .iter()
            .any(|drive| !drive.read_only() && drive.snapshot_output_dir().is_some())
    }

    fn snapshot_common_with_storage(
        &self,
        rootfs_image_config: OverlaybdConfig,
        rootfs_virtual_size: u64,
        extra_drives: Vec<ExtraDrive>,
    ) -> LingcoreCommonConfig {
        let mut common = self.launch.common().clone();
        common.sandbox.network_policy = self.current_network_policy.clone();
        common.sandbox.custom_extension_params = self.current_custom_extension_params.clone();
        common.sandbox.extra_drives = extra_drives;
        common.sandbox.rootfs_image_config = Some(rootfs_image_config);
        common.sandbox.rootfs_virtual_size = Some(rootfs_virtual_size);
        common
    }

    /// Hold the guest via the control socket, moving `state.json` into place and
    /// returning the staging directory holding the sparse dirty RAM image.
    /// Prepare the staging directory before any control order is sent, so a
    /// failure here leaves the guest running and needs no resume recovery.
    fn prepare_capture_staging(&self, vm_state_path: &Path) -> Result<crate::deps::StagingDir> {
        let parent = vm_state_path
            .parent()
            .context("vm state path has no parent directory")?;
        let staging = TempDir::with_prefix_in("capture-", parent)
            .context("create lingcore capture staging directory")?;
        if !self.memory_layers.layers.is_empty() || self.memory_base_config().is_some() {
            ensure_page_granular_sparse(staging.path())?;
        }
        Ok(crate::deps::StagingDir::new(staging))
    }

    async fn capture_state_and_memory(
        &mut self,
        vm_state_path: &Path,
        staging: crate::deps::StagingDir,
    ) -> SandboxCaptureResult<crate::deps::StagingDir> {
        let timeout = self.launch.common().runtime_policy.socket_timeout + SNAPSHOT_WRITE_BUDGET;
        if let Err(error) = self.instance.snapshot(staging.path(), timeout).await {
            let mutated = error.is_mutated();
            let error = anyhow::Error::new(error).context("lingcore snapshot order failed");
            return Err(if mutated {
                SandboxCaptureError::terminal(error)
            } else {
                SandboxCaptureError::recoverable(anyhow::Error::new(GuestUnchanged(error)))
            });
        }
        tokio::fs::rename(staging.path().join(RESTORE_STATE_FILE), vm_state_path)
            .await
            .with_context(|| {
                format!(
                    "move captured state into place at {}",
                    vm_state_path.display()
                )
            })
            .map_err(SandboxCaptureError::terminal)?;
        Ok(staging)
    }

    fn memory_base_config(&self) -> Option<PathBuf> {
        self.resources
            .mem_ublk_device
            .as_ref()
            .map(crate::sandbox::ublk::SharedReadOnlyDevice::opened_image_config_path)
            .map(Path::to_path_buf)
    }

    fn memory_bytes(&self) -> u64 {
        u64::from(self.launch.common().mem_size_mib) << 20
    }

    async fn save_paused_disks(
        common: &LingcoreCommonConfig,
        rootfs_runtime: Option<&crate::sandbox::ublk::OverlaybdRuntimeHandle>,
        extra_drive_runtimes: &mut [crate::sandbox::ublk::OverlaybdRuntimeHandle],
    ) -> Result<(OverlaybdConfig, Vec<ExtraDrive>)> {
        let source = common
            .sandbox
            .rootfs_image_config
            .as_ref()
            .context("running rootfs image config")?;
        let runtime = rootfs_runtime.context("running rootfs device")?;
        if !source.read_only {
            UblkDeviceManager::global()
                .flush_for_checkpoint(&runtime.device)
                .await?;
        }
        let rootfs = OverlaybdConfig {
            image_config_path: runtime.image_config_path.clone(),
            read_only: source.read_only,
            runtime_upper_mode: source.runtime_upper_mode,
            layers: Some(runtime.layers.clone()),
        };
        let captures = common
            .sandbox
            .extra_drives
            .iter()
            .zip(extra_drive_runtimes.iter_mut())
            .enumerate()
            .map(|(index, (drive, runtime))| async move {
                if !drive.read_only() {
                    if let Some(output_dir) = drive.snapshot_output_dir() {
                        let mut capture = capture_disk_snapshot(
                            runtime,
                            output_dir,
                            "volume",
                            canonicalized_runtime_owned_roots(),
                            true,
                        )
                        .await
                        .with_context(|| {
                            format!("snapshot persistent volume '{}'", drive.drive_id())
                        })?;
                        capture.layers.finalize_retained_config(
                            &capture.image_config_path,
                            output_dir,
                            attach_local_layer_locations,
                        )?;
                        return Ok((
                            index,
                            drive
                                .clone()
                                .with_image_config_path(capture.image_config_path)
                                .with_layers(capture.layers)
                                .try_with_virtual_size(capture.virtual_size)?,
                        ));
                    }
                    UblkDeviceManager::global()
                        .flush_for_checkpoint(&runtime.device)
                        .await?;
                }
                Ok((
                    index,
                    drive
                        .clone()
                        .with_image_config_path(runtime.image_config_path.clone())
                        .with_layers(runtime.layers.clone())
                        .try_with_virtual_size(runtime.actual_virtual_size)?,
                ))
            })
            .collect::<Vec<_>>();
        let results = stream::iter(captures)
            .buffer_unordered(SNAPSHOT_DRIVE_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
        Ok((rootfs, finish_drive_capture(results)?))
    }

    async fn save_paused_state(
        &mut self,
        size: u64,
        vm_state_path: PathBuf,
        staging: crate::deps::StagingDir,
    ) -> SandboxCaptureResult<LingcoreSnapshotConfig> {
        let staging = self
            .capture_state_and_memory(&vm_state_path, staging)
            .await?;
        // Capture already cleared the VMM dirty log; failing before the new
        // baseline is saved leaves the next delta incomplete.
        let captured = async {
            let root = self.storage_root.clone();
            let mem_virtual_size = self.memory_bytes();
            let delta = write_sparse_memory_layer(
                &staging.path().join(RESTORE_MEMORY_FILE),
                mem_virtual_size,
                &root
                    .join("mem_overlaybd")
                    .join(uuid::Uuid::now_v7().to_string()),
                OverlaybdCompactOutput::Raw,
                false,
            )
            .await?;
            drop(staging);

            let global = ConfigManager::global_config();
            let base = self.memory_base_config();
            let (layers, _, _) = stack_memory_layers(
                base.as_deref(),
                &self.memory_layers,
                delta,
                &root,
                &global.memory_snapshot.overlaybd_global_config_path,
                &root.join("mem_overlaybd"),
                OverlaybdCompactOutput::Raw,
                false,
            )
            .await?;
            let mem_image = root.join("mem_image.json");
            write_image_config(&mem_image, &layers.to_runtime_config(), "paused memory")?;
            self.memory_layers = layers.clone();
            let mem_overlaybd_config = OverlaybdConfig {
                image_config_path: mem_image,
                layers: Some(layers),
                read_only: true,
                runtime_upper_mode: overlaybd::config::UpperMode::Sparse,
            };
            let common = self.launch.common();
            let resources = &mut self.resources;
            let (rootfs, extra_drives) = Self::save_paused_disks(
                common,
                resources.rootfs_runtime.as_ref(),
                &mut resources.extra_drive_runtimes,
            )
            .await?;
            Ok(LingcoreSnapshotConfig {
                backend: LINGCORE_BACKEND.to_string(),
                common: self.snapshot_common_with_storage(rootfs, size, extra_drives),
                vm_state_path,
                mem_overlaybd_config,
                mem_virtual_size,
                memory_startup_pack: None,
            })
        }
        .await;
        captured.map_err(SandboxCaptureError::terminal)
    }

    async fn write_snapshot(
        &mut self,
        snapshot_dir: &Path,
        staging: crate::deps::StagingDir,
        mode: MemoryCaptureMode,
    ) -> Result<(SnapshotRuntimeManifest, Option<usize>)> {
        let vm_state_path = snapshot_dir.join(VM_STATE_FILE_NAME);
        let staging = self
            .capture_state_and_memory(&vm_state_path, staging)
            .await
            .map_err(anyhow::Error::new)?;
        let captured = async {
            let config = ConfigManager::global_config();
            let publish_compression = config.effective_snapshot_publish_compression();
            let memory_encoding = OverlaybdCompactOutput::from(&publish_compression);
            let prepare_for_publication = mode != MemoryCaptureMode::Sparse;
            let compaction_output = if prepare_for_publication {
                memory_encoding
            } else {
                OverlaybdCompactOutput::Raw
            };
            let compute_disk_digest = mode == MemoryCaptureMode::Distributed
                && matches!(memory_encoding, OverlaybdCompactOutput::Raw);
            let mem_virtual_size = self.memory_bytes();
            let delta = write_sparse_memory_layer(
                &staging.path().join(RESTORE_MEMORY_FILE),
                mem_virtual_size,
                &snapshot_dir.join("mem_overlaybd"),
                compaction_output,
                prepare_for_publication,
            )
            .await?;
            let delta_path = delta.as_ref().map(|layer| layer.path.clone());
            let has_new_delta = delta.is_some();
            drop(staging);

            let base = self.memory_base_config();
            let (layers, compacted, kept_prefix_len) = stack_memory_layers(
                base.as_deref(),
                &self.memory_layers,
                delta,
                snapshot_dir,
                &config.memory_snapshot.overlaybd_global_config_path,
                &self.storage_root.join("mem_overlaybd"),
                compaction_output,
                prepare_for_publication,
            )
            .await?;
            if let Some(delta_path) = delta_path {
                record_sealed_upper_size("memory", &delta_path, compacted).await;
            }
            let memory = SnapshotImageArtifacts {
                image_config_path: snapshot_dir.join("mem_image.json"),
                layers,
                virtual_size: mem_virtual_size,
            };
            let rootfs = capture_disk_snapshot(
                self.resources
                    .rootfs_runtime
                    .as_mut()
                    .context("snapshot rootfs device")?,
                &snapshot_dir.join("rootfs"),
                "rootfs",
                canonicalized_runtime_owned_roots(),
                compute_disk_digest,
            )
            .await
            .context("snapshot overlaybd runtime state to persistent dir")?;
            let attached_drives = self
                .snapshot_extra_drives(snapshot_dir, compute_disk_digest)
                .await?;
            let physical_extra_drive_count = self
                .launch
                .common()
                .sandbox
                .extra_drives
                .iter()
                .filter(|drive| !drive.is_volume() && !drive.uses_reserved_slot())
                .count();
            let manifest = SnapshotRuntimeManifest {
                backend: LINGCORE_BACKEND.to_string(),
                vm_state_path,
                memory,
                rootfs,
                attached_drives,
                volume_drive_slots: self.launch.common().volume_drive_slots,
                physical_extra_drive_count,
                balloon: Some(self.launch.common().balloon),
                memory_startup_pack: None,
                guest_os: crate::types::GuestOs::default(),
                boot_args: None,
            };
            Ok((manifest, has_new_delta.then_some(kept_prefix_len)))
        }
        .await;
        if captured.is_err() {
            match tokio::fs::remove_dir_all(snapshot_dir).await {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => warn!(%error, "failed to clean up incomplete snapshot directory"),
            }
        }
        captured.map_err(|error| SandboxCaptureError::terminal(error).into())
    }

    async fn snapshot_extra_drives(
        &mut self,
        snapshot_dir: &Path,
        compute_digest: bool,
    ) -> Result<Vec<SnapshotAttachedDriveArtifacts>> {
        let extra_drives = &self.launch.common().sandbox.extra_drives;
        anyhow::ensure!(
            extra_drives.len() == self.resources.extra_drive_runtimes.len(),
            "extra drive bookkeeping mismatch: {} configured drives but {} prepared devices",
            extra_drives.len(),
            self.resources.extra_drive_runtimes.len()
        );
        let captures = extra_drives
            .iter()
            .zip(self.resources.extra_drive_runtimes.iter_mut())
            .enumerate()
            .map(|(index, (drive, runtime))| async move {
                let output_dir = drive.snapshot_output_dir().map_or_else(
                    || snapshot_dir.join("drives").join(drive.drive_id()),
                    PathBuf::from,
                );
                let mut image = capture_disk_snapshot(
                    runtime,
                    &output_dir,
                    "drive",
                    canonicalized_runtime_owned_roots(),
                    compute_digest,
                )
                .await
                .with_context(|| format!("snapshot extra drive '{}'", drive.drive_id()))?;
                if drive.is_volume() {
                    image.layers.finalize_retained_config(
                        &image.image_config_path,
                        &output_dir,
                        attach_local_layer_locations,
                    )?;
                    return Ok::<_, anyhow::Error>((index, None));
                }
                Ok((
                    index,
                    Some(SnapshotAttachedDriveArtifacts {
                        drive_id: drive.drive_id().to_string(),
                        read_only: drive.read_only(),
                        mount_path: drive.mount_path().to_path_buf(),
                        sub_path: drive.sub_path().map(Path::to_path_buf),
                        image_config_path: image.image_config_path,
                        layers: image.layers,
                        virtual_size: image.virtual_size,
                    }),
                ))
            })
            .collect::<Vec<_>>();
        let snapped = stream::iter(captures)
            .buffer_unordered(SNAPSHOT_DRIVE_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
        Ok(finish_drive_capture(snapped)?
            .into_iter()
            .flatten()
            .collect())
    }

    async fn snapshot_persistent_volume_drives(&mut self) -> Result<()> {
        let extra_drives = &self.launch.common().sandbox.extra_drives;
        anyhow::ensure!(
            extra_drives.len() == self.resources.extra_drive_runtimes.len(),
            "extra drive bookkeeping mismatch"
        );
        for (drive, runtime) in extra_drives
            .iter()
            .zip(self.resources.extra_drive_runtimes.iter_mut())
        {
            let Some(output_dir) = drive.snapshot_output_dir() else {
                continue;
            };
            if drive.read_only() {
                continue;
            }
            let mut capture = capture_disk_snapshot(
                runtime,
                output_dir,
                "volume",
                canonicalized_runtime_owned_roots(),
                true,
            )
            .await
            .with_context(|| format!("snapshot persistent volume '{}'", drive.drive_id()))?;
            capture.layers.finalize_retained_config(
                &capture.image_config_path,
                output_dir,
                attach_local_layer_locations,
            )?;
        }
        Ok(())
    }

    async fn capture_snapshot_with_mode(
        &mut self,
        snapshot_id: SnapshotId,
        mode: MemoryCaptureMode,
    ) -> SandboxCaptureResult<Arc<SnapshotHandle>> {
        let directory = Arc::new(create_snapshot_dir(&snapshot_id).await?);
        if self.has_writable_persistent_volumes() {
            let envd = self
                .envd_instance
                .clone()
                .context("cannot flush writable volumes because envd is not running")?;
            guest_volumes::sync_writable_volume_filesystems(envd).await?;
        }
        self.resources.cancel_startup_prefetch();
        let staging = self
            .prepare_capture_staging(&directory.path().join(VM_STATE_FILE_NAME))
            .map_err(SandboxCaptureError::recoverable)?;
        let written = self.write_snapshot(directory.path(), staging, mode).await;
        let capture = match written {
            Ok((mut manifest, pending_kept)) => async {
                let source = self.resources.source_snapshot.clone();
                let work_dir = Arc::clone(&self.work_dir);
                let capture_directory = Arc::clone(&directory);
                let snapshot = tokio::task::spawn_blocking(move || {
                    let _source = (source, work_dir);
                    finish_snapshot(&mut manifest, capture_directory.path())?;
                    Ok::<_, anyhow::Error>(Arc::new(SnapshotHandle::new(
                        snapshot_id,
                        manifest,
                        capture_directory,
                    )))
                })
                .await
                .context("finish snapshot task failed")??;
                if let Some(kept_prefix_len) = pending_kept {
                    let live_config =
                        self.resources.mem_ublk_device.as_ref().map(
                            crate::sandbox::ublk::SharedReadOnlyDevice::opened_image_config_path,
                        );
                    advance_runtime_memory_baseline(
                        &self.storage_root,
                        live_config,
                        directory.path(),
                        &snapshot.runtime_manifest().memory.layers,
                        kept_prefix_len,
                        &mut self.memory_layers,
                        None,
                        Some(&mut self.pending_memory_layer_reclaims),
                    )
                    .await?;
                }
                Ok::<_, anyhow::Error>(snapshot)
            }
            .await
            .map_err(|error| SandboxCaptureError::terminal(error).into()),
            Err(error) => Err(error),
        };
        match capture {
            Ok(snapshot) => Ok(snapshot),
            Err(error) => Err(self.recover_capture_error(error).await),
        }
    }

    async fn recover_capture_error(&mut self, error: anyhow::Error) -> SandboxCaptureError {
        match error.downcast::<SandboxCaptureError>() {
            Ok(capture_error) => {
                let untouched = matches!(
                    &capture_error,
                    SandboxCaptureError::Recoverable(err)
                        if err.downcast_ref::<GuestUnchanged>().is_some()
                );
                if !capture_error.is_terminal() && !untouched {
                    if let Err(resume_error) = self.resume().await {
                        return SandboxCaptureError::terminal(anyhow::anyhow!(
                            "{capture_error}; failed to resume sandbox: {resume_error:#}"
                        ));
                    }
                }
                capture_error
            }
            Err(error) if error.downcast_ref::<GuestUnchanged>().is_some() => {
                SandboxCaptureError::recoverable(error)
            }
            Err(error) => match self.resume().await {
                Ok(()) => SandboxCaptureError::recoverable(error),
                Err(resume_error) => SandboxCaptureError::terminal(anyhow::anyhow!(
                    "{error:#}; failed to resume sandbox: {resume_error:#}"
                )),
            },
        }
    }

    fn spawn_pending_memory_layer_reclaims(&mut self) {
        if self
            .memory_layer_reclaim_task
            .as_ref()
            .is_some_and(|task| task.is_finished())
        {
            self.memory_layer_reclaim_task = None;
        }
        if self.pending_memory_layer_reclaims.is_empty() || self.memory_layer_reclaim_task.is_some()
        {
            return;
        }
        let reclaims = std::mem::take(&mut self.pending_memory_layer_reclaims);
        self.memory_layer_reclaim_task = Some(tokio::spawn(async move {
            for reclaim in reclaims {
                reclaim.execute().await;
            }
        }));
    }

    async fn drain_memory_layer_reclaims(&mut self) {
        if let Some(task) = self.memory_layer_reclaim_task.take() {
            let _ = task.await;
        }
        for reclaim in std::mem::take(&mut self.pending_memory_layer_reclaims) {
            reclaim.execute().await;
        }
    }

    pub async fn resume(&mut self) -> Result<()> {
        let timeout = self.launch.common().runtime_policy.socket_timeout;
        self.instance.resume(timeout).await?;
        self.spawn_pending_memory_layer_reclaims();
        Ok(())
    }

    pub async fn stop(&mut self) -> Result<()> {
        debug!(sandbox_id = %self.id, "stopping lingcore sandbox");
        let timeout = self.launch.common().runtime_policy.socket_timeout;
        self.resources.cancel_startup_prefetch();
        self.instance.stop(timeout).await;
        if let Some(envd) = self.envd_instance.take() {
            envd.invalidate();
        }
        self.frozen_volume_mounts.clear();
        self.resources.release(timeout).await?;
        self.drain_memory_layer_reclaims().await;
        Ok(())
    }

    async fn set_volume_freeze(
        &self,
        mount: &Path,
        frozen_device: Option<&str>,
    ) -> Result<crate::sandbox::ProcessOutput> {
        let envd = self.envd_instance.clone().context("envd is not running")?;
        guest_volumes::set_volume_freeze(envd, mount, frozen_device).await
    }

    fn runtime_image_config_paths(&self) -> Vec<PathBuf> {
        let mut paths = Vec::new();
        if let Some(tools) = &self.resources.tools_ublk_device {
            paths.push(tools.canonical_image_config_path().to_path_buf());
        }
        if let Some(rootfs_runtime) = &self.resources.rootfs_runtime {
            paths.push(rootfs_runtime.image_config_path.clone());
        }
        paths.extend(
            self.resources
                .extra_drive_runtimes
                .iter()
                .map(|runtime| runtime.image_config_path.clone()),
        );
        paths
    }
}

fn finish_drive_capture<T>(results: Vec<Result<(usize, T)>>) -> Result<Vec<T>> {
    let mut drives = Vec::with_capacity(results.len());
    let mut failure = None;
    for result in results {
        match result {
            Ok(drive) => drives.push(drive),
            Err(error) => {
                if failure.is_none()
                    || error
                        .downcast_ref::<SandboxCaptureError>()
                        .is_some_and(SandboxCaptureError::is_terminal)
                {
                    failure = Some(error);
                }
            }
        }
    }
    if let Some(error) = failure {
        return Err(error);
    }
    drives.sort_by_key(|(index, _)| *index);
    Ok(drives.into_iter().map(|(_, drive)| drive).collect())
}

fn snapshot_config_for_fork(
    source: &LingcoreSnapshotConfig,
    child: &SandboxForkSpec,
) -> Result<LingcoreSnapshotConfig> {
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
            "fork cannot append drive {} to captured lingcore state",
            drive.drive_id()
        );
    }
    Ok(snapshot)
}

#[async_trait]
impl SandboxBackend for LingcoreSandbox {
    fn envd(&self) -> Option<Arc<dyn crate::sandbox::EnvdApi>> {
        let envd = self.envd_instance.clone()?;
        Some(Arc::new(envd))
    }

    fn process_executor(&self) -> Result<Executor> {
        SandboxExecutor::executor(self)
    }

    async fn start(&mut self) -> Result<()> {
        LingcoreSandbox::start(self).await
    }

    async fn start_nowait(&mut self) -> Result<()> {
        LingcoreSandbox::start_nowait(self).await
    }

    async fn wait_for_ready(&self) -> Result<()> {
        LingcoreSandbox::wait_for_ready(self).await
    }

    fn consumed_paused_state(&self) -> bool {
        self.paused_state_consumed
    }

    async fn pause(&mut self) -> SandboxCaptureResult<Arc<dyn PausedSandboxState>> {
        if self.ephemeral_storage {
            return Err(SandboxCaptureError::recoverable(anyhow::anyhow!(
                "cannot pause a lingcore sandbox without a persistent storage root"
            )));
        }
        if self.has_writable_persistent_volumes() {
            let envd = self
                .envd_instance
                .clone()
                .context("cannot flush writable volumes because envd is not running")?;
            guest_volumes::sync_writable_volume_filesystems(envd).await?;
        }
        self.resources.cancel_startup_prefetch();
        let size = self
            .current_rootfs_virtual_size
            .context("running rootfs size")?;
        let vm_state_path = self.storage_root.join(VM_STATE_FILE_NAME);
        match tokio::fs::remove_file(&vm_state_path).await {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(SandboxCaptureError::recoverable(error.into())),
        }
        let staging = self
            .prepare_capture_staging(&vm_state_path)
            .map_err(SandboxCaptureError::recoverable)?;
        let snapshot_config = match self.save_paused_state(size, vm_state_path, staging).await {
            Ok(config) => config,
            Err(error) => {
                return Err(match error {
                    SandboxCaptureError::Recoverable(error) => {
                        self.recover_capture_error(error).await
                    }
                    terminal => terminal,
                });
            }
        };
        Ok(Arc::new(LingcorePausedState::new(snapshot_config)))
    }

    async fn snapshot(
        &mut self,
        snapshot_id: SnapshotId,
        placement: SnapshotPlacement,
    ) -> SandboxCaptureResult<Arc<SnapshotHandle>> {
        let compression = ConfigManager::global_config().effective_snapshot_publish_compression();
        let mode = MemoryCaptureMode::for_snapshot(placement, &compression);
        let snapshot = self.capture_snapshot_with_mode(snapshot_id, mode).await?;
        LingcoreSandbox::resume(self)
            .await
            .map_err(SandboxCaptureError::terminal)?;
        Ok(snapshot)
    }

    async fn fork(
        &mut self,
        specs: SandboxForkSpecs<'_>,
    ) -> SandboxCaptureResult<Vec<SandboxForkResult>> {
        let snapshot = self
            .capture_snapshot_with_mode(SnapshotId::generate(), MemoryCaptureMode::Sparse)
            .await?;
        let mut common = self.launch.common().clone();
        common.sandbox.network_policy = self.current_network_policy.clone();
        common.sandbox.custom_extension_params = self.current_custom_extension_params.clone();
        let snapshot_config =
            Self::snapshot_config_from_manifest(snapshot.runtime_manifest(), common);

        LingcoreSandbox::resume(self)
            .await
            .map_err(SandboxCaptureError::terminal)?;

        let spec = specs.await.map_err(SandboxCaptureError::recoverable)?;
        let children = spec
            .iter()
            .map(|child| {
                let physical_count = snapshot_config.common.physical_extra_drive_count;
                if child.replace_drive_ids.iter().any(|(drive_id, _)| {
                    snapshot_config
                        .common
                        .sandbox
                        .extra_drives
                        .iter()
                        .take(physical_count)
                        .any(|drive| drive.drive_id() == drive_id)
                }) {
                    return Err(anyhow::anyhow!(
                        "fork replacement drives must refer to launch-time volume drives"
                    ));
                }
                let child_snapshot_config = snapshot_config_for_fork(&snapshot_config, child)?;
                Self::from_snapshot_config(
                    child_snapshot_config,
                    child.sandbox_id,
                    child.envd_access_token.clone(),
                    Some(&child.storage_root),
                )
                .map(|mut sandbox| {
                    sandbox.storage_root = child.storage_root.clone();
                    sandbox.resources.source_snapshot = Some(Arc::clone(&snapshot));
                    Box::new(sandbox) as Box<dyn SandboxBackend>
                })
                .context("build forked sandbox")
            })
            .collect::<Vec<_>>();

        let start_results = futures::future::join_all(children.into_iter().map(|child| {
            async move {
                let mut child = child?;
                match child.start().await {
                    Ok(()) => Ok(child),
                    Err(err) => {
                        if let Err(stop_err) = child.stop().await {
                            warn!(error = ?stop_err, "failed to stop fork child after start failure");
                        }
                        Err(err.context("start forked sandbox"))
                    }
                }
            }
        }))
        .await;
        Ok(start_results)
    }

    async fn resume(&mut self) -> Result<()> {
        LingcoreSandbox::resume(self).await
    }

    async fn stop(&mut self) -> Result<()> {
        LingcoreSandbox::stop(self).await
    }

    async fn freeze_and_snapshot_volumes(&mut self) -> SandboxCaptureResult<()> {
        let result = async {
            let mounts = self
                .launch
                .common()
                .sandbox
                .extra_drives
                .iter()
                .filter(|drive| !drive.read_only() && drive.snapshot_output_dir().is_some())
                .map(|drive| drive.mount_path().to_path_buf())
                .collect::<Vec<_>>();
            for mount in mounts {
                self.frozen_volume_mounts
                    .push((mount.clone(), String::new()));
                let output = self
                    .set_volume_freeze(&mount, None)
                    .await
                    .map_err(SandboxCaptureError::terminal)?;
                if output.exit_code != 0 {
                    self.frozen_volume_mounts.pop();
                    bail!(
                        "freeze volume {} failed: {}",
                        mount.display(),
                        output.stderr.trim()
                    );
                }
                self.frozen_volume_mounts.last_mut().unwrap().1 = output.stdout.trim().to_owned();
            }
            self.snapshot_persistent_volume_drives().await?;
            Ok::<(), anyhow::Error>(())
        }
        .await;
        if let Err(error) = result {
            let error = SandboxCaptureError::from(error);
            if !error.is_terminal() {
                self.thaw_volumes().await.map_err(|thaw_error| {
                    SandboxCaptureError::terminal(anyhow::anyhow!(
                        "volume capture failed: {error}; thaw failed: {thaw_error:#}"
                    ))
                })?;
            }
            return Err(error);
        }
        Ok(())
    }

    async fn thaw_volumes(&mut self) -> Result<()> {
        while let Some((mount, device)) = self.frozen_volume_mounts.last().cloned() {
            let output = self.set_volume_freeze(&mount, Some(&device)).await?;
            anyhow::ensure!(
                output.exit_code == 0,
                "thaw volume {} failed: {}",
                mount.display(),
                output.stderr.trim()
            );
            self.frozen_volume_mounts.pop();
        }
        Ok(())
    }

    fn host_interaction_ip(&self) -> Option<Ipv4Addr> {
        self.resources
            .network_slot
            .as_ref()
            .map(|slot| slot.host_interaction_ip)
    }

    fn runtime_info(&self) -> SandboxRuntimeInfo {
        SandboxRuntimeInfo {
            rootfs_virtual_size: self.current_rootfs_virtual_size,
            runtime_artifacts: RuntimeArtifactSet::from_overlaybd_image_configs(
                self.runtime_image_config_paths(),
            ),
        }
    }

    fn startup_artifacts(&self) -> RuntimeArtifactSet {
        RuntimeArtifactSet::from_overlaybd_image_configs(disk_image_config_paths(
            self.launch.common(),
        ))
    }

    async fn update_network_policy(&mut self, policy: Option<SandboxNetworkPolicy>) -> Result<()> {
        if let Some(slot) = self.resources.network_slot.as_mut() {
            slot.set_egress_policy(policy.as_ref())
                .context("configure sandbox network policy")?;
            self.current_network_policy = policy;
            Ok(())
        } else if policy.is_none() {
            self.current_network_policy = policy;
            Ok(())
        } else {
            bail!("sandbox has no active network slot")
        }
    }

    fn update_custom_extension_params(&mut self, params: Option<CustomExtensionParams>) {
        self.current_custom_extension_params = params;
    }
}

#[async_trait(?Send)]
impl SandboxExecutor for LingcoreSandbox {
    fn executor(&self) -> Result<Executor> {
        let envd = self
            .envd_instance
            .as_ref()
            .context("Sandbox is not running")?;
        Ok(Executor::new(envd.clone()))
    }
}

#[cfg(test)]
mod tests {
    use crate::sandbox::lingcore::sandbox::*;
    use std::os::unix::fs::FileExt;

    #[test]
    fn boot_args_fill_missing_root_init_and_pci_only() {
        let mut args = Some("console=ttyS0".to_string());
        ensure_boot_arg(&mut args, "root=", "root=/dev/vda");
        ensure_boot_arg(&mut args, "init=", "init=/init");
        ensure_boot_arg(&mut args, "pci=", "pci=off");
        assert_eq!(
            args.as_deref(),
            Some("console=ttyS0 root=/dev/vda init=/init pci=off")
        );
    }

    #[cfg(target_arch = "x86_64")]
    #[test]
    fn mmio_boot_args_follow_lingcore_slot_order() {
        // Slot 0: entropy; slots 1..=2: vda, vdb; slot 3: network; slot 4: balloon.
        assert_eq!(
            lingcore_mmio_boot_args(2, true, true).as_deref(),
            Some(
                "virtio_mmio.device=512@0xd0000000:5 \
                 virtio_mmio.device=512@0xd0000200:6 \
                 virtio_mmio.device=512@0xd0000400:7 \
                 virtio_mmio.device=512@0xd0000600:8 \
                 virtio_mmio.device=512@0xd0000800:11"
            )
        );
    }

    #[test]
    fn disk_flag_escapes_commas_and_encodes_rate_limits() {
        let rate = crate::cfg::DiskRateLimitConfig {
            enabled: true,
            bandwidth_bytes_per_sec: 1048576,
            iops: 500,
            ..Default::default()
        };
        assert_eq!(
            format_disk_flag(Path::new("/tmp/a,b.img"), false, Some(&rate)),
            "--disk=/tmp/a,,b.img,bytes=1048576,ops=500"
        );
        assert_eq!(
            format_disk_flag(Path::new("/tmp/tools.ext4"), true, None),
            "--disk=/tmp/tools.ext4,ro"
        );
    }

    #[tokio::test]
    async fn pause_staging_failure_sends_no_control_orders() -> Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let temp = tempfile::tempdir()?;
        let app = crate::cfg::AppConfig::default();
        let mut common = LingcoreCommonConfig::from_app_config(&app)?;
        common.runtime_policy.socket_timeout = std::time::Duration::from_millis(50);
        let missing_storage = temp.path().join("missing-storage");
        let mut sandbox = LingcoreSandbox::new(
            LingcoreSandboxConfig {
                common,
                kernel_image: temp.path().join("vmlinux"),
                boot_args: None,
            },
            SandboxId::new(),
            Some(&missing_storage),
        )?;
        sandbox.current_rootfs_virtual_size = Some(128 << 20);

        let connections = Arc::new(AtomicUsize::new(0));
        let listener =
            tokio::net::UnixListener::bind(sandbox.work_dir.path().join("lingcore.control"))?;
        let counter = Arc::clone(&connections);
        let server = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                counter.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    drop(stream);
                });
            }
        });

        let error = SandboxBackend::pause(&mut sandbox).await.unwrap_err();
        assert!(
            !error.is_terminal(),
            "pre-flight failure must stay recoverable: {error}"
        );
        assert_eq!(connections.load(Ordering::SeqCst), 0);
        server.abort();
        Ok(())
    }

    #[tokio::test]
    async fn pause_without_persistent_storage_sends_no_control_orders() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let app = crate::cfg::AppConfig::default();
        let common = LingcoreCommonConfig::from_app_config(&app)?;
        let mut sandbox = LingcoreSandbox::new(
            LingcoreSandboxConfig {
                common,
                kernel_image: temp.path().join("vmlinux"),
                boot_args: None,
            },
            SandboxId::new(),
            None,
        )?;
        sandbox.current_rootfs_virtual_size = Some(128 << 20);
        assert!(sandbox.ephemeral_storage);

        let listener =
            tokio::net::UnixListener::bind(sandbox.work_dir.path().join("lingcore.control"))?;
        let error = SandboxBackend::pause(&mut sandbox).await.unwrap_err();
        assert!(
            !error.is_terminal(),
            "missing persistent storage must stay recoverable: {error}"
        );
        assert!(
            error.to_string().contains("persistent storage root"),
            "unexpected error: {error}"
        );
        // The guard fires before any control order is sent.
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), listener.accept())
                .await
                .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn paused_state_not_consumed_on_missing_vm_state() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let app = crate::cfg::AppConfig::default();
        let mut common = LingcoreCommonConfig::from_app_config(&app)?;
        common.sandbox.rootfs_virtual_size = Some(128 << 20);
        let paused = LingcorePausedState::new(LingcoreSnapshotConfig {
            backend: LINGCORE_BACKEND.to_string(),
            common,
            vm_state_path: temp.path().join("missing-state.json"),
            mem_overlaybd_config: OverlaybdConfig {
                layers: None,
                image_config_path: temp.path().join("mem.json"),
                read_only: true,
                runtime_upper_mode: overlaybd::config::UpperMode::Sparse,
            },
            mem_virtual_size: 128 << 20,
            memory_startup_pack: None,
        });
        let mut sandbox =
            LingcoreSandbox::from_paused_state(&paused, SandboxId::new(), None, temp.path())?;
        let config = match &sandbox.launch {
            LaunchMode::Paused(config) => config.clone(),
            _ => unreachable!("paused launch"),
        };
        let error = sandbox.start_resume(config).await.unwrap_err();
        assert!(
            format!("{error:#}").contains("resolve VM state path"),
            "unexpected error: {error:#}"
        );
        assert!(!sandbox.consumed_paused_state());
        Ok(())
    }

    #[tokio::test]
    async fn unchanged_capture_failure_sends_no_resume_order() -> Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        let temp = tempfile::tempdir()?;
        let app = crate::cfg::AppConfig::default();
        let mut common = LingcoreCommonConfig::from_app_config(&app)?;
        common.runtime_policy.socket_timeout = std::time::Duration::from_millis(500);
        let mut sandbox = LingcoreSandbox::new(
            LingcoreSandboxConfig {
                common,
                kernel_image: temp.path().join("vmlinux"),
                boot_args: None,
            },
            SandboxId::new(),
            Some(temp.path()),
        )?;
        sandbox.current_rootfs_virtual_size = Some(128 << 20);

        let orders = Arc::new(AtomicUsize::new(0));
        let listener =
            tokio::net::UnixListener::bind(sandbox.work_dir.path().join("lingcore.control"))?;
        let counter = Arc::clone(&orders);
        let server = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                counter.fetch_add(1, Ordering::SeqCst);
                let mut line = String::new();
                let _ = BufReader::new(&mut stream).read_line(&mut line).await;
                let _ = stream
                    .write_all(br#"{"ok":false,"mutated":false,"error":"refused"}"#)
                    .await;
                let _ = stream.write_all(b"\n").await;
            }
        });

        let error = SandboxBackend::pause(&mut sandbox).await.unwrap_err();
        assert!(
            !error.is_terminal(),
            "unchanged guest failure must stay recoverable: {error}"
        );
        // Give a redundant resume order a chance to arrive before asserting.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(orders.load(Ordering::SeqCst), 1, "resume must not be sent");
        server.abort();
        Ok(())
    }

    #[test]
    fn stage_restore_dir_resolves_relative_state_path() -> Result<()> {
        let temp = tempfile::tempdir_in(".")?;
        let state = temp.path().join("state.json");
        std::fs::write(&state, b"{}")?;
        let relative = state.strip_prefix(std::env::current_dir()?)?;
        assert!(relative.is_relative());

        let app = crate::cfg::AppConfig::default();
        let common = LingcoreCommonConfig::from_app_config(&app)?;
        let sandbox = LingcoreSandbox::new(
            LingcoreSandboxConfig {
                common,
                kernel_image: temp.path().join("vmlinux"),
                boot_args: None,
            },
            SandboxId::new(),
            None,
        )?;
        let restore = sandbox.stage_restore_dir(&temp.path().join("mem"), relative)?;
        let link = std::fs::read_link(restore.join(RESTORE_STATE_FILE))?;
        assert!(link.is_absolute());
        assert_eq!(std::fs::canonicalize(link)?, std::fs::canonicalize(&state)?);
        Ok(())
    }

    #[tokio::test]
    async fn paused_state_not_consumed_on_read_only_rootfs_failure() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let app = crate::cfg::AppConfig::default();
        let mut common = LingcoreCommonConfig::from_app_config(&app)?;
        common.sandbox.rootfs_virtual_size = Some(128 << 20);
        let rootfs = OverlaybdConfig {
            layers: None,
            image_config_path: temp.path().join("missing-rootfs.json"),
            read_only: false,
            runtime_upper_mode: overlaybd::config::UpperMode::Sparse,
        };
        common.sandbox.rootfs_image_config = Some(rootfs.clone());
        let paused = LingcorePausedState::new(LingcoreSnapshotConfig {
            backend: LINGCORE_BACKEND.to_string(),
            common,
            vm_state_path: temp.path().join("state.json"),
            mem_overlaybd_config: OverlaybdConfig {
                layers: None,
                image_config_path: temp.path().join("mem.json"),
                read_only: true,
                runtime_upper_mode: overlaybd::config::UpperMode::Sparse,
            },
            mem_virtual_size: 128 << 20,
            memory_startup_pack: None,
        });
        let mut sandbox =
            LingcoreSandbox::from_paused_state(&paused, SandboxId::new(), None, temp.path())?;
        assert!(sandbox
            .attach_user_rootfs(&rootfs, Some(128 << 20), Some(128 << 20), false)
            .await
            .is_err());
        assert!(!sandbox.consumed_paused_state());
        Ok(())
    }

    #[test]
    fn restore_adopts_current_node_confine_policy() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let app = crate::cfg::AppConfig::default();
        let mut common = LingcoreCommonConfig::from_app_config(&app)?;

        let mut confined_node = crate::cfg::AppConfig {
            deps_path: temp.path().to_path_buf(),
            ..Default::default()
        };
        confined_node.lingcore.confine = true;
        common.confine = false;
        apply_node_runtime_overrides(&mut common, &confined_node);
        assert!(common.confine);

        let mut unconfined_node = confined_node.clone();
        unconfined_node.lingcore.confine = false;
        common.confine = true;
        apply_node_runtime_overrides(&mut common, &unconfined_node);
        assert!(!common.confine);
        Ok(())
    }

    #[test]
    fn vmm_args_propagate_rootfs_read_only_flag() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let app = crate::cfg::AppConfig::default();
        let common = LingcoreCommonConfig::from_app_config(&app)?;
        let sandbox = LingcoreSandbox::new(
            LingcoreSandboxConfig {
                common: common.clone(),
                kernel_image: temp.path().join("vmlinux"),
                boot_args: None,
            },
            SandboxId::new(),
            None,
        )?;
        let rootfs_path = sandbox.work_dir.path().join(USER_ROOTFS_DRIVE_PATH);
        let flag_for = |read_only: bool| {
            let mut c = common.clone();
            c.sandbox.rootfs_image_config = Some(OverlaybdConfig {
                layers: None,
                image_config_path: temp.path().join("rootfs.json"),
                read_only,
                runtime_upper_mode: overlaybd::config::UpperMode::Sparse,
            });
            sandbox
                .base_vmm_args(&c, Path::new("/tools"), &[], Path::new("/mmds"), None)
                .into_iter()
                .find(|arg| arg.starts_with(&format!("--disk={}", rootfs_path.display())))
                .unwrap()
        };

        assert_eq!(
            flag_for(true),
            format!("--disk={},ro", rootfs_path.display())
        );
        assert_eq!(flag_for(false), format!("--disk={}", rootfs_path.display()));
        Ok(())
    }

    #[test]
    fn vmm_args_map_log_level_to_verbosity_flags() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let app = crate::cfg::AppConfig::default();
        let common = LingcoreCommonConfig::from_app_config(&app)?;
        let sandbox = LingcoreSandbox::new(
            LingcoreSandboxConfig {
                common: common.clone(),
                kernel_image: temp.path().join("vmlinux"),
                boot_args: None,
            },
            SandboxId::new(),
            None,
        )?;
        let log = temp.path().join("stderr.log");
        let args_for = |level: Option<&str>| {
            let mut c = common.clone();
            c.log_level = level.map(str::to_string);
            sandbox.base_vmm_args(&c, Path::new("/tools"), &[], Path::new("/mmds"), Some(&log))
        };

        assert!(!args_for(None).iter().any(|a| a.starts_with("-v")));
        assert!(args_for(Some("Info")).iter().any(|a| a == "-v"));
        assert!(args_for(Some("debug")).iter().any(|a| a == "-vv"));
        assert!(args_for(Some("Trace")).iter().any(|a| a == "-vvv"));
        assert!(!args_for(Some("warn")).iter().any(|a| a.starts_with("-v")));
        Ok(())
    }

    #[test]
    fn stdio_paths_require_log_level_or_explicit_path() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let mut app = crate::cfg::AppConfig {
            deps_path: temp.path().to_path_buf(),
            ..Default::default()
        };
        app.lingcore.serial_dir = Some(temp.path().join("serial"));
        let mut common = LingcoreCommonConfig::from_app_config(&app)?;
        let sandbox = LingcoreSandbox::new(
            LingcoreSandboxConfig {
                common: common.clone(),
                kernel_image: temp.path().join("vmlinux"),
                boot_args: None,
            },
            SandboxId::new(),
            None,
        )?;

        assert_eq!(sandbox.stdio_paths(&common), (None, None));
        common.stdout_path = Some(temp.path().join("out.log"));
        assert_eq!(
            sandbox.stdio_paths(&common),
            (Some(temp.path().join("out.log")), None)
        );
        common.stdout_path = None;
        common.log_level = Some("Info".to_string());
        let (out, err) = sandbox.stdio_paths(&common);
        assert!(out.is_some() && err.is_some());

        // Relative paths resolve once against the parent working directory so
        // the parent open, `--log-file`, and `stderr_summary` name one file.
        common.log_level = None;
        common.stdout_path = Some(PathBuf::from("logs/vmm-out.log"));
        common.stderr_path = Some(PathBuf::from("logs/vmm-err.log"));
        let cwd = std::env::current_dir()?;
        assert_eq!(
            sandbox.stdio_paths(&common),
            (
                Some(cwd.join("logs/vmm-out.log")),
                Some(cwd.join("logs/vmm-err.log"))
            )
        );
        Ok(())
    }

    #[test]
    fn sparse_granularity_probe_accepts_page_extents() -> Result<()> {
        let dir = tempfile::tempdir()?;
        ensure_page_granular_sparse(dir.path())?;
        assert!(!dir.path().join(".sparse-probe").exists());
        Ok(())
    }

    #[test]
    fn capture_error_downcast_preserves_terminal_classification() {
        let terminal =
            anyhow::Error::new(SandboxCaptureError::terminal(anyhow::anyhow!("mutated")));
        assert!(terminal
            .downcast_ref::<SandboxCaptureError>()
            .unwrap()
            .is_terminal());
        let recoverable =
            anyhow::Error::new(SandboxCaptureError::recoverable(anyhow::anyhow!("held")));
        assert!(!recoverable
            .downcast_ref::<SandboxCaptureError>()
            .unwrap()
            .is_terminal());
    }

    #[test]
    fn sparse_memory_mappings_cover_only_allocated_extents() -> Result<()> {
        let temp = tempfile::NamedTempFile::new()?;
        let file = temp.as_file();
        file.set_len(4 * PAGE_SIZE)?;
        file.write_all_at(&[0x5a; PAGE_SIZE as usize], PAGE_SIZE)?;
        let mappings = sparse_memory_mappings(file, 4 * PAGE_SIZE)?;
        let covered: u64 = mappings
            .iter()
            .map(|m| u64::from(m.length()) * SECTOR_SIZE)
            .sum();
        assert_eq!(covered, PAGE_SIZE);
        assert_eq!(mappings[0].offset() * SECTOR_SIZE, PAGE_SIZE);
        assert_eq!(mappings[0].moffset * SECTOR_SIZE, PAGE_SIZE);
        Ok(())
    }

    #[test]
    fn sparse_memory_mappings_rejects_truncated_image() -> Result<()> {
        let temp = tempfile::NamedTempFile::new()?;
        let file = temp.as_file();
        file.set_len(PAGE_SIZE)?;
        let error = sparse_memory_mappings(file, 4 * PAGE_SIZE).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("unexpected sparse RAM image size"),
            "unexpected error: {error}"
        );
        Ok(())
    }
}

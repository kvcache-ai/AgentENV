use std::path::{Path, PathBuf};
use std::sync::OnceLock;

mod database;
pub(crate) mod image;
pub(crate) mod network;
use anyhow::{anyhow, bail, Context, Result};
use confique::{Config, Layer};
pub use database::{DatabaseConfig, MetadataStoreConfig};
pub use image::{
    ImageCacheConfig, ImageConfig, ImageRemoteBlocksCacheConfig, ImageResolverConfig,
    ResolvedImageCacheConfig, ResolvedImageCacheGcConfig,
};
pub use network::{NetworkConfig, NetworkEgressConfig, NetworkInternalConfig};
use overlaybd::config::UpperMode;
use serde::Deserialize;

use crate::virtualization::VirtualizationMode;

const ENV_CONFIG_PATH: &str = "AENV_CONFIG_PATH";

#[cfg(test)]
const TEST_ACCESS_TOKEN_HASH_SEED: &str = "agentenv-unit-test-access-token-seed";

#[derive(Debug, Deserialize)]
struct SetupDependencyManifest {
    firecracker: ManifestVirtualizationDownloads,
    qemu: ManifestDownload,
    kernel: ManifestVirtualizationDownloads,
    tools: ManifestTools,
    overlaybd: ManifestDownload,
    #[serde(rename = "regclient")]
    regclient: ManifestDownload,
}

#[derive(Debug, Deserialize)]
struct ManifestDownload {
    version: String,
}

#[derive(Debug, Deserialize)]
struct ManifestVirtualizationDownloads {
    kvm: ManifestDownload,
    pvm: ManifestDownload,
    /// The q35 guest kernel; present only under `[kernel]`.
    qemu: Option<ManifestDownload>,
}

impl ManifestVirtualizationDownloads {
    fn for_mode(&self, mode: VirtualizationMode) -> &ManifestDownload {
        match mode {
            VirtualizationMode::Kvm => &self.kvm,
            VirtualizationMode::Pvm => &self.pvm,
        }
    }
}

#[derive(Debug, Deserialize)]
struct ManifestTools {
    version: String,
}

impl SetupDependencyManifest {
    fn get() -> &'static Self {
        use std::sync::LazyLock;

        static MANIFEST: LazyLock<SetupDependencyManifest> = LazyLock::new(|| {
            toml::from_str(include_str!("../config/deps_manifest.toml"))
                .expect("bundled setup dependency manifest is valid")
        });
        &MANIFEST
    }
}

pub(crate) fn regctl_path(deps_path: &Path) -> PathBuf {
    deps_path
        .join("regctl")
        .join(&SetupDependencyManifest::get().regclient.version)
        .join("regctl")
}

#[derive(Debug, Clone, Config)]
pub struct AppConfig {
    #[config(
        env = "AENV_HOME_PATH",
        parse_env = parse_required_path,
        default = "/var/lib/aenv"
    )]
    pub home_path: PathBuf,
    #[config(
        env = "AENV_RUNTIME_PATH",
        parse_env = parse_required_path,
        default = "/run/aenv"
    )]
    pub runtime_path: PathBuf,
    #[config(
        env = "AENV_DEPS_PATH",
        parse_env = parse_required_path,
        default = "$AENV_HOME/deps"
    )]
    pub deps_path: PathBuf,
    #[config(default = "kvm", env = "AENV_VIRTUALIZATION_MODE")]
    pub virtualization_mode: VirtualizationMode,
    #[config(nested)]
    pub firecracker: FirecrackerConfig,
    #[config(nested)]
    pub qemu: QemuConfig,
    #[config(nested)]
    pub kernel: KernelConfig,
    #[config(nested)]
    pub tools: ToolsConfig,
    pub overlaybd: Option<OverlaybdDependencyConfig>,
    #[config(nested)]
    pub machine: MachineConfig,
    #[config(nested)]
    pub backend: BackendConfig,
    #[config(nested)]
    pub envd: EnvdConfig,
    #[config(nested)]
    pub sandbox: SandboxConfig,
    #[config(nested)]
    pub volume: VolumeConfig,
    #[config(nested)]
    pub orchestrator: OrchestratorConfig,
    #[config(nested)]
    pub snapshot: SnapshotConfig,
    #[config(nested)]
    pub qpl: QplConfig,
    #[config(nested)]
    pub database: DatabaseConfig,
    #[config(nested)]
    pub ublk: UblkTomlConfig,
    #[config(nested)]
    pub observability: ObservabilityConfig,
    #[config(nested)]
    pub cluster: ClusterConfig,
    #[config(nested)]
    pub node_identity: NodeIdentityConfig,
    #[config(nested)]
    pub template_build: TemplateBuildConfig,
    #[config(nested)]
    pub memory_snapshot: MemorySnapshotConfig,
    #[config(nested)]
    pub pool: PoolTomlConfig,
    #[config(nested)]
    pub p2p: P2pConfig,
    #[config(nested)]
    pub image: ImageConfig,
    #[config(nested)]
    pub sandbox_proxy: SandboxProxyConfig,
    #[config(nested)]
    pub network: NetworkConfig,
    #[config(nested)]
    pub custom_extension: CustomExtensionConfig,
}

#[derive(Debug, Deserialize, Clone, Config)]
pub struct BackendConfig {
    pub posix_fs: Option<PosixFsBackendConfig>,
    pub oss: Option<OssBackendConfig>,
}

#[derive(Debug, Deserialize, Clone, Config)]
pub struct PosixFsBackendConfig {
    #[config(
        default = "$AENV_HOME/snapshot-store",
        env = "AENV_SNAPSHOT_STORE",
        parse_env = parse_required_path
    )]
    pub snapshot_store: PathBuf,
}

/// The optional QEMU backend, selected per cold start. Its runtime and q35
/// kernel are downloaded on first use unless these paths are set.
#[derive(Debug, Clone, Config)]
pub struct QemuConfig {
    /// `qemu-system-x86_64` of a runtime whose `../share/qemu` holds firmware.
    pub binary_path: Option<PathBuf>,
    /// Linux kernel with built-in PCI and virtio-pci drivers.
    pub kernel_image_path: Option<PathBuf>,
    /// Complete kernel command line. Keep defaults in sync with `config/default.toml`.
    #[config(default = "\
        console=ttyS0 reboot=k panic=1 mitigations=off \
        page_reporting.page_reporting_order=6")]
    pub boot_args: String,
    /// Prefix allowlist for cold-start request extraBootArgs. Empty means none.
    pub allowed_extra_boot_args_prefixes: Option<Vec<String>>,
    /// Maximum QMP-socket wait in seconds.
    #[config(default = 10u64)]
    pub socket_timeout_secs: u64,
    /// QMP-socket polling interval in milliseconds.
    #[config(default = 10u64)]
    pub socket_poll_ms: u64,
    /// Optional override for the per-sandbox QEMU work root.
    /// Defaults to `$AENV_HOME/qemu-work` after normalization.
    #[config(env = "AENV_QEMU_WORK_DIR", parse_env = parse_required_path)]
    pub work_dir: Option<PathBuf>,
    /// Optional override for the persistent QEMU log directory.
    /// Defaults to `$AENV_HOME/logs/serial` after normalization.
    /// Files are grouped under `{serial_dir}/{sandbox_id}/` when logging is enabled.
    #[config(env = "AENV_QEMU_SERIAL_DIR", parse_env = parse_required_path)]
    pub serial_dir: Option<PathBuf>,
    /// Optional QEMU log level (e.g. "Error", "Warning", "Info", "Debug", "Trace").
    /// When set (non-empty), keeps QEMU's console and error logs under
    /// `serial_dir` after the sandbox stops. Unset/empty keeps them in the
    /// ephemeral per-sandbox work directory.
    pub log_level: Option<String>,
}

#[derive(Debug, Clone, Config)]
pub struct FirecrackerConfig {
    pub binary_path: Option<PathBuf>,
    /// Request free page reporting on the balloon device at cold boot.
    #[config(env = "AENV_FIRECRACKER_FREE_PAGE_REPORTING", default = true)]
    pub free_page_reporting: bool,
    /// Complete kernel command line. Keep defaults in sync with `config/default.toml`.
    ///
    /// DAMON reclaim parameters:
    ///   min_age        = 100 000 us (100 ms) — page must be cold for 100 ms before reclaim
    ///   quota_ms       = 20            — spend at most 20 ms per quota interval reclaiming
    ///   quota_sz       = 1 GiB         — reclaim at most 1 GiB per quota interval
    ///   quota_reset_interval_ms = 500  — reset quota counters every 500 ms
    ///   wmarks_high    = 990 (‰)       — stop reclaim when free pages > 99 %
    ///   wmarks_mid     = 990 (‰)       — start reclaim when free pages < 99 %
    ///   wmarks_low     = 200 (‰)       — stop DAMON below 20 % and fall back to LRU reclaim
    ///   wmarks_interval= 1 000 000 us  — check watermarks every 1 s
    ///   skip_anon      = Y             — only reclaim file-backed (pagecache) pages
    #[config(default = "\
        console=ttyS0 reboot=k panic=1 pci=off mitigations=off init=/init \
        page_reporting.page_reporting_order=6 \
        damon_reclaim.enabled=Y \
        damon_reclaim.min_age=100000 \
        damon_reclaim.quota_ms=20 \
        damon_reclaim.quota_sz=1073741824 \
        damon_reclaim.quota_reset_interval_ms=500 \
        damon_reclaim.wmarks_high=990 \
        damon_reclaim.wmarks_mid=990 \
        damon_reclaim.wmarks_low=200 \
        damon_reclaim.skip_anon=Y \
        damon_reclaim.wmarks_interval=1000000")]
    pub boot_args: String,
    pub allowed_extra_boot_args_prefixes: Option<Vec<String>>,
    #[config(default = 3u64)]
    pub socket_timeout_secs: u64,
    #[config(default = 1u64)]
    pub socket_poll_ms: u64,
    pub version: Option<String>,
    pub url: Option<String>,
    /// Optional override for the per-sandbox Firecracker work root.
    /// Defaults to `$AENV_HOME/firecracker-work` after normalization.
    #[config(env = "AENV_FIRECRACKER_WORK_DIR", parse_env = parse_required_path)]
    pub work_dir: Option<PathBuf>,
    /// Optional override for the persistent Firecracker serial output directory.
    /// Defaults to `$AENV_HOME/logs/serial` after normalization.
    /// Files are grouped under `{serial_dir}/{sandbox_id}/` when logging is enabled.
    #[config(env = "AENV_FIRECRACKER_SERIAL_DIR", parse_env = parse_required_path)]
    pub serial_dir: Option<PathBuf>,
    /// Optional Firecracker log level (e.g. "Error", "Warning", "Info", "Debug", "Trace").
    /// When set (non-empty), enables stdout/stderr capture and Firecracker logging
    /// to `firecracker.log` in the same directory. Unset/empty disables all three.
    pub log_level: Option<String>,
}

#[derive(Debug, Config, Clone)]
pub struct PoolTomlConfig {
    #[config(default = 2usize)]
    pub low_watermark: usize,
    #[config(default = 64usize)]
    pub high_watermark: usize,
    #[config(nested)]
    pub network: PoolComponentConfig,
    #[config(nested)]
    pub block: PoolComponentConfig,
    #[config(nested)]
    pub firecracker: FirecrackerProcessPoolConfig,
}

#[derive(Debug, Config, Clone)]
pub struct PoolComponentConfig {
    #[config(default = true)]
    pub enabled: bool,
    #[config(default = true)]
    pub maintenance_enabled: bool,
    #[config(default = true)]
    pub startup_prewarm: bool,
}

#[derive(Debug, Config, Clone)]
pub struct FirecrackerProcessPoolConfig {
    #[config(default = true)]
    pub enabled: bool,
    #[config(default = true)]
    pub maintenance_enabled: bool,
    #[config(default = true)]
    pub startup_prewarm: bool,
    #[config(default = 4usize)]
    pub fill_concurrency: usize,
}

#[derive(Debug, Clone)]
pub struct ResolvedFirecrackerPoolConfig {
    pub pool: warm_pool::PoolConfig,
    pub fill_concurrency: usize,
}

#[derive(Debug, Clone, Config)]
pub struct KernelConfig {
    pub image_path: Option<PathBuf>,
    pub version: Option<String>,
    pub url: Option<String>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct OverlaybdDependencyConfig {
    pub version: String,
    pub url: Option<String>,
    pub package_url: Option<String>,
}

#[derive(Debug, Clone, Config)]
pub struct ToolsConfig {
    /// Explicit source path for importing a local tools drive ext4 file.
    pub drive_path: Option<PathBuf>,
    /// Immutable tools drive release version (e.g. "0.1.0").
    pub version: Option<String>,
    /// Container registry URL template (e.g. "ghcr.io/org/agentenv-tools:{version}").
    pub url: Option<String>,
    /// Control plane port inside the VM (default: 49983).
    #[config(default = 49983u16)]
    pub control_plane_port: u16,
}

#[derive(Debug, Config, Clone)]
pub struct SandboxProxyConfig {
    #[config(
        default = [],
        env = "AENV_SANDBOX_PROXY_DOMAINS",
        parse_env = confique::env::parse::list_by_comma
    )]
    pub domains: Vec<String>,
}

#[derive(Debug, Config, Clone)]
pub struct EnvdConfig {
    #[config(default = "0.5.15")]
    pub version: String,
    #[config(default = 60u64)]
    pub init_timeout_secs: u64,
    #[config(default = 3u64)]
    pub poll_ms: u64,
}

#[derive(Clone, Config)]
pub struct SandboxConfig {
    #[config(
        env = "AENV_SANDBOX_ACCESS_TOKEN_HASH_SEED",
        parse_env = parse_trimmed_string
    )]
    pub access_token_hash_seed: Option<String>,
}

impl std::fmt::Debug for SandboxConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SandboxConfig")
            .field(
                "access_token_hash_seed",
                &self.access_token_hash_seed.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

/// Firecracker exposes /dev/vdc through /dev/vdz for extra drives.
pub const MAX_VOLUME_MOUNTS: usize = 24;

#[derive(Debug, Config, Clone)]
pub struct VolumeConfig {
    /// Operator-configured maximum persistent volume size in MiB.
    #[config(default = 262144u64)]
    pub max_size_mb: u64,
    /// Maximum number of persistent volumes a sandbox may mount.
    #[config(default = 4usize)]
    pub max_volume_count: usize,
}

#[derive(Debug, Config, Clone)]
pub struct MachineConfig {
    #[config(default = 2u32)]
    pub vcpu_count: u32,
    #[config(default = 1024u32)]
    pub mem_size_mib: u32,
    #[config(nested)]
    pub disk_rate_limit: DiskRateLimitConfig,
}

#[derive(Debug, Config, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct DiskRateLimitConfig {
    /// Enable per-sandbox disk I/O rate limiting via Firecracker's virtio-blk rate limiter.
    #[config(default = false)]
    pub enabled: bool,
    /// Sustained disk bandwidth limit in bytes per second (0 = unlimited).
    #[config(default = 0u64)]
    pub bandwidth_bytes_per_sec: u64,
    /// One-time bandwidth burst in bytes, granted once when the VM starts (maps
    /// to Firecracker's `one_time_burst`). It is a separate allowance consumed
    /// before the sustained bucket and is not replenished after use, so it only
    /// absorbs the initial I/O spike; it does not raise the steady-state rate.
    #[config(default = 0u64)]
    pub bandwidth_burst_bytes: u64,
    /// Sustained IOPS limit (0 = unlimited).
    #[config(default = 0u64)]
    pub iops: u64,
    /// One-time IOPS burst, granted once when the VM starts (maps to
    /// Firecracker's `one_time_burst`). Consumed before the sustained bucket and
    /// not replenished, so it only absorbs the initial spike, not steady state.
    #[config(default = 0u64)]
    pub iops_burst: u64,
}

#[derive(Debug, Config, Clone)]
pub struct SnapshotConfig {
    #[config(
        env = "AENV_SNAPSHOT_LOCAL_ROOT",
        parse_env = parse_required_path,
        default = "$AENV_HOME/snapshots"
    )]
    pub local_root: PathBuf,
    /// Legacy v0.2.6 alias for `local_root`, honored when `local_root` is left at its default.
    #[config(env = "AENV_SNAPSHOT_LOCAL_CACHE_PATH", parse_env = parse_required_path)]
    pub local_cache_path: Option<PathBuf>,
    /// Soft admission limit on retained snapshot artifacts, excluding cache.
    /// Capture requests check allocated bytes, deduplicated by inode, at most
    /// once per minute. Concurrent captures can exceed it; unset is unlimited.
    #[config(env = "AENV_SNAPSHOT_MAX_LOCAL_ARTIFACT_BYTES")]
    pub max_local_artifact_bytes: Option<u64>,
    #[config(default = "posix_fs")]
    pub repository_backend: SnapshotRepositoryBackendKind,
    /// When true, snapshot artifacts are published to and fetched from the P2P
    /// transport after each commit. Has no effect unless `[p2p].enabled` is also true.
    #[config(default = true)]
    pub p2p_enabled: bool,
    #[config(nested)]
    pub image_publish: SnapshotImagePublishConfig,
    #[config(nested)]
    pub publish_compression: SnapshotPublishCompressionConfig,
    #[config(nested)]
    pub memory_startup_pack: SnapshotStartupPackConfig,
    #[config(nested)]
    pub gc: SnapshotGcConfig,
}

/// Periodic background garbage collection for retired snapshots and unreferenced
/// shared layers. Runs only on processes hosting an embedded metadata server.
#[derive(Debug, Config, Clone)]
pub struct SnapshotGcConfig {
    #[config(default = true, env = "AENV_SNAPSHOT_GC_ENABLED")]
    pub enabled: bool,
    #[config(default = 300u64, env = "AENV_SNAPSHOT_GC_INTERVAL_SECS")]
    pub interval_secs: u64,
    #[config(default = 64u32, env = "AENV_SNAPSHOT_GC_BATCH_LIMIT")]
    pub batch_limit: u32,
}

impl SnapshotGcConfig {
    pub fn validate(&self) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        if self.interval_secs == 0 {
            bail!("snapshot.gc.interval_secs must be greater than 0");
        }
        if self.batch_limit == 0 {
            bail!("snapshot.gc.batch_limit must be greater than 0");
        }
        Ok(())
    }
}

#[derive(Debug, Config, Clone)]
pub struct SnapshotImagePublishConfig {
    #[config(default = false)]
    pub enabled: bool,
}

/// Compression for snapshot layers uploaded to OSS/ACR. Local snapshot memory
/// layers stay uncompressed sparse by default so local resume pays no
/// decompression cost, unless `precompress_local` opts into capture-time
/// encoding; Distributed snapshot memory layers are written in the configured
/// format at capture time, and incremental read-write disk layers are
/// compressed once as they are uploaded.
#[derive(Debug, Config, Clone)]
pub struct SnapshotPublishCompressionConfig {
    #[config(default = true)]
    pub enabled: bool,
    #[config(default = "lz4")]
    pub algorithm: OverlaybdCompressionAlgorithm,
    /// Number of blocking threads used to compress 4KiB blocks within a
    /// layer. 1 = sequential (identical output layout at any value).
    #[config(default = 4)]
    pub workers: usize,
    /// Precompress reusable Local snapshot memory layers with digests at
    /// capture time so promotion skips re-encoding and staging writes.
    /// Ephemeral forks remain uncompressed sparse; ignored when `enabled` is
    /// `false`.
    #[config(default = false)]
    pub precompress_local: bool,
}

/// Intel QPL (IAA) codec settings; only builds with the `qpl` feature use them.
#[derive(Debug, Config, Clone)]
pub struct QplConfig {
    /// QPL jobs in the server, which compresses layers on publish.
    #[config(default = 256usize)]
    pub server_job_pool_size: usize,
    /// QPL jobs in uvm-ublk-daemon, which decompresses layers on reads.
    #[config(default = 1024usize)]
    pub ublk_daemon_job_pool_size: usize,
    /// Hardware decompression writes straight into the reader's buffer;
    /// `false` goes through a pre-faulted bounce buffer and an extra copy.
    #[config(default = true)]
    pub direct_decompress: bool,
}

impl QplConfig {
    /// Upper bound for either pool; 4096 hardware jobs hold about 800 MiB.
    pub const MAX_JOB_POOL_SIZE: usize = 4096;
}

/// Bucket addressing style for the S3-compatible snapshot backend.
///
/// When unset, the backend auto-detects the style: Alibaba OSS and
/// bucket-in-endpoint hosts use virtual-host addressing, and everything else
/// falls back to path style. Set this explicitly when a provider's required
/// or preferred style differs from that default.
#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OssAddressingStyle {
    Path,
    Virtual,
}

/// Startup memory manifest for OSS and POSIX snapshots. Records the
/// pages touched during a short local re-resume at capture, uploads a tiny
/// v4 page manifest in first-touch order, and prefetches the listed
/// positions concurrently on cold resume. Pages not yet prefetched fall back
/// to the normal OverlayBD demand path immediately.
#[derive(Debug, Config, Clone)]
pub struct SnapshotStartupPackConfig {
    #[config(default = true)]
    pub enabled: bool,
    /// Minimum observation window after the recording device's first read.
    #[config(default = 200u64)]
    pub record_min_window_ms: u64,
    /// Stop recording when no new page AND no in-flight read persists for
    /// this long (in-flight reads never count as quiet).
    #[config(default = 300u64)]
    pub record_quiet_ms: u64,
    /// Hard cap of the recording window.
    #[config(default = 2000u64)]
    pub record_max_window_ms: u64,
    /// Best-effort budget for prepare + record + package; aborts the pack
    /// (not the publish) when exceeded. Cleanup is NOT bounded by this.
    #[config(default = 10u64)]
    pub record_budget_secs: u64,
    /// Per-pack page-data cap (hard truncation in the pack writer).
    #[config(default = 1073741824u64)]
    pub max_pack_bytes: u64,
    /// Consume startup manifests at resume time (A/B switch, independent of
    /// recording): register the manifest's layers with the shared layer cache
    /// and prefetch their listed blocks. Legacy v1/v2 records and missing
    /// descriptors always fall back to plain on-demand resume.
    #[config(default = true)]
    pub consume_enabled: bool,
    /// Hard bound on a manifest's queueing plus download time; an overdue
    /// manifest fails and resume proceeds on-demand.
    #[config(default = 30u64)]
    pub consume_timeout_secs: u64,
}

#[derive(Deserialize, Clone)]
pub struct OssBackendConfig {
    pub endpoint: String,
    pub bucket: String,
    pub prefix: Option<String>,
    #[serde(alias = "credentialProcess", alias = "credential-process")]
    pub credential_process: Option<String>,
    pub access_key_id: Option<String>,
    pub access_key_secret: Option<String>,
    pub security_token: Option<String>,
    pub region: Option<String>,
    #[serde(alias = "addressingStyle", alias = "addressing-style")]
    pub addressing_style: Option<OssAddressingStyle>,
    pub cache_max_size_gb: Option<u64>,
    /// Parts of one file upload in flight at once, from 1 to 32. Default 8.
    /// The server holds about 64 MiB in memory for each part in flight.
    pub upload_concurrency: Option<usize>,
}

impl std::fmt::Debug for OssBackendConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OssBackendConfig")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .field("credential_process", &self.credential_process)
            .field("access_key_id", &self.access_key_id)
            .field(
                "access_key_secret",
                &self.access_key_secret.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "security_token",
                &self.security_token.as_ref().map(|_| "<redacted>"),
            )
            .field("region", &self.region)
            .field("addressing_style", &self.addressing_style)
            .field("cache_max_size_gb", &self.cache_max_size_gb)
            .field("upload_concurrency", &self.upload_concurrency)
            .finish()
    }
}

#[derive(Debug, Deserialize, Clone, Copy, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotImageStoragePolicy {
    #[default]
    ObjectStorage,
    SourceRegistry,
}

#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotRepositoryBackendKind {
    PosixFs,
    Oss,
}

impl AppConfig {
    pub fn image_storage_policy(&self) -> SnapshotImageStoragePolicy {
        if self.snapshot.image_publish.enabled {
            SnapshotImageStoragePolicy::SourceRegistry
        } else {
            SnapshotImageStoragePolicy::ObjectStorage
        }
    }

    /// Effective layer compression policy for snapshots published to the
    /// configured repository (`repository_backend`).
    ///
    /// `PosixFsRepository` stores uncompressed `Raw` layers
    /// (`PublishPolicy::default`), whereas `OssRepository` applies
    /// `snapshot.publish_compression`.
    pub fn effective_snapshot_publish_compression(&self) -> SnapshotPublishCompressionConfig {
        match self.snapshot.repository_backend {
            SnapshotRepositoryBackendKind::PosixFs => SnapshotPublishCompressionConfig {
                enabled: false,
                ..self.snapshot.publish_compression.clone()
            },
            SnapshotRepositoryBackendKind::Oss => self.snapshot.publish_compression.clone(),
        }
    }
}

#[derive(Debug, Config, Clone)]
pub struct UblkTomlConfig {
    /// Path to the `uvm-ublk-daemon` binary.
    #[config(env = "AENV_UBLK_DAEMON_BINARY_PATH", parse_env = parse_required_path)]
    pub daemon_binary_path: Option<PathBuf>,
    /// Unix socket path for the ublk daemon.
    #[config(default = "$AENV_RUNTIME/ublk-daemon.sock")]
    pub daemon_socket_path: PathBuf,
    /// Optional override for the ublk daemon log file.
    /// Defaults to `$AENV_HOME/logs/ublk-daemon.log` after normalization.
    pub daemon_log_path: Option<PathBuf>,
    /// HTTP listen address for ublk daemon metrics. Empty string disables it.
    #[config(env = "AENV_UBLK_DAEMON_METRICS_LISTEN_ADDR", parse_env = parse_trimmed_string, default = "0.0.0.0:9103")]
    pub daemon_metrics_listen_addr: String,
    /// Create ublk devices that survive a daemon restart or crash, when the
    /// kernel supports user recovery. Default: `true`.
    #[config(default = true)]
    pub recovery_enabled: bool,
    /// How many devices a replacement daemon recovers at the same time.
    /// Unset or `0` uses one per CPU.
    pub recovery_concurrency: Option<usize>,
    /// Queue depth (maximum concurrent requests) per ublk queue. Default: `16`.
    #[config(env = "AENV_UBLK_QUEUE_DEPTH", default = 16u16)]
    pub queue_depth: u16,
    #[config(nested)]
    pub overlaybd: UblkOverlaybdTomlConfig,
}

#[derive(Debug, Config, Clone)]
pub struct UblkOverlaybdTomlConfig {
    #[config(default = "$AENV_HOME/overlaybd/overlaybd-global.json")]
    pub global_config_path: PathBuf,
    #[config(default = false)]
    pub read_only: bool,
    /// Runtime upper format for newly materialized writable OverlayBD images.
    /// Existing source uppers keep their own mode. Default: `hybridLogStructured`.
    #[config(default = "hybridLogStructured")]
    pub runtime_upper_mode: UpperMode,
    /// Permit shrinking a fresh cold-sandbox rootfs. Default: `false`.
    #[config(default = false)]
    pub allow_shrink: bool,
    /// Timeout for the OverlayBD resize tool. Default: `120`.
    #[config(default = 120u64)]
    pub resize_timeout_secs: u64,
    /// Worker threads of the overlaybd runtime's dedicated remote-I/O
    /// runtime (OSS/registry downloads); written as `remoteIoWorkers` into
    /// generated overlaybd global configs. Default: `4`.
    #[config(default = 4u64)]
    pub remote_io_workers: u64,
    /// Enable overlaybd layer-level background download. Default: `false`.
    #[config(default = false)]
    pub download_enable: bool,
    /// Timeout for overlaybd P2P provider lookup requests. Default: `300`.
    #[config(default = 300u64)]
    pub p2p_lookup_timeout_ms: u64,
    /// Timeout for overlaybd P2P foreground range fetches. Default: `2000`.
    #[config(default = 2000u64)]
    pub p2p_fetch_range_timeout_ms: u64,
    /// Open writable OverlayBD `upper.data` files with `O_DIRECT` (paired with
    /// chunked preallocation on hybrid uppers) to bypass host page-cache
    /// writeback stalls and io_uring worker-thread offload. Default: `false`.
    #[config(env = "AENV_UBLK_OVERLAYBD_UPPER_DIRECT_IO", default = false)]
    pub upper_direct_io: bool,
    /// Shared worker threads for offloading ZFile (LZ4/ZSTD) decompression off
    /// ublk queue threads (`0` decodes inline on the queue thread). Default: `0`.
    #[config(env = "AENV_UBLK_OVERLAYBD_DECOMPRESS_WORKERS", default = 0usize)]
    pub decompress_workers: usize,
}

pub use overlaybd::config::CompressionAlgorithm as OverlaybdCompressionAlgorithm;

#[derive(Debug, Config, Clone)]
pub struct MemorySnapshotConfig {
    #[config(default = "$AENV_HOME/overlaybd/mem-overlaybd-global.json")]
    pub overlaybd_global_config_path: PathBuf,
    /// Enable Firecracker KVM dirty-page tracking for memory snapshots.
    /// Default: true; set the environment variable to false to use mincore.
    #[config(env = "AGENTENV_MEMORY_SNAPSHOT_TRACK_DIRTY_PAGES", default = true)]
    pub track_dirty_pages: bool,
    /// Chunk reads of guest memory in flight while the capture of a
    /// Distributed snapshot copies dirty memory into a new layer. Pauses,
    /// Local snapshots and a capture that seals the upper of a resumed
    /// pause write a sparse upper and do not use it.
    #[config(default = 4usize)]
    pub capture_concurrency: usize,
    /// Enable incremental dirty-memory CLEAR (`PUT /vm/dirty-memory-ranges/clear`)
    /// for memory snapshots when `track_dirty_pages` is enabled.
    #[config(env = "AGENTENV_MEMORY_SNAPSHOT_CLEAR_DIRTY_PAGES", default = true)]
    pub clear_dirty_pages: bool,
    /// Maximum overlap fraction in `(0.0, 1.0]` with the previous cleared
    /// capture before skipping one incremental CLEAR.
    #[config(
        env = "AGENTENV_MEMORY_SNAPSHOT_CLEAR_DIRTY_PAGES_MAX_OVERLAP_RATIO",
        default = 0.75f64
    )]
    pub clear_dirty_pages_max_overlap_ratio: f64,
    #[config(nested)]
    pub background_download: MemorySnapshotBackgroundDownloadConfig,
    #[config(nested)]
    pub startup_precow: MemoryStartupPrecowConfig,
}

/// Node-local hot write-page learning and pre-COW settings for snapshot resume.
#[derive(Debug, Config, Clone)]
pub struct MemoryStartupPrecowConfig {
    /// Enable learning guest write pages from Firecracker dirty ranges and pre-COWing
    /// frequent write pages before resuming vCPUs. Requires `track_dirty_pages=true`.
    #[config(env = "AGENTENV_MEMORY_STARTUP_PRECOW_ENABLED", default = false)]
    pub enabled: bool,
    /// Number of early profile resumes used to build a snapshot's pre-COW range set.
    #[config(default = 2usize)]
    pub profile_windows: usize,
    /// Minimum number of profile windows in which a page must be dirtied to include it.
    #[config(default = 2usize)]
    pub min_window_hits: usize,
    /// Maximum pre-COW pages per snapshot (output budget).
    #[config(default = 1024usize)]
    pub max_pages: usize,
    /// Maximum contiguous pre-COW ranges per snapshot (must not exceed `max_pages`).
    #[config(default = 256usize)]
    pub max_ranges: usize,
    /// Per-window dirty-page budget for learning; oversized windows are skipped
    /// while still consuming an attempt from `max_attempts`.
    #[config(default = 8192usize)]
    pub max_window_pages: usize,
    /// Maximum sampling attempts per snapshot before learning is disabled for it.
    #[config(default = 8usize)]
    pub max_attempts: usize,
    /// Timeout in milliseconds for inline dirty-range sampling.
    #[config(default = 200u64)]
    pub learn_timeout_ms: u64,
    /// Timeout in milliseconds for one pre-fault HTTP request on the host side.
    #[config(default = 100u64)]
    pub apply_timeout_ms: u64,
    /// Maximum concurrent pre-fault requests per node; excess resumes skip pre-COW.
    #[config(default = 4usize)]
    pub max_concurrent_applies: usize,
}

/// Resources for managed Dockerfile build workers.
#[derive(Debug, Config, Clone)]
pub struct TemplateBuildConfig {
    /// Maximum managed builds admitted per node, including publication and cleanup.
    #[config(default = 4usize)]
    pub max_concurrent_builds: usize,
    #[config(default = "docker.io/moby/buildkit:v0.33.0")]
    pub builder_image: String,
    #[config(default = 16u32)]
    pub builder_cpu_count: u32,
    #[config(default = 32768u32)]
    pub builder_memory_mb: u32,
    /// Capacity of each build's writable clone of the repository's shared cache seed.
    #[config(default = 65536u64)]
    pub cache_size_mb: u64,
}

#[derive(Debug, Config, Clone)]
pub struct MemorySnapshotBackgroundDownloadConfig {
    #[config(default = true)]
    pub enable: bool,
    #[config(default = 0i32)]
    pub delay: i32,
    #[config(default = 1i32)]
    pub delay_extra: i32,
    #[config(default = 5i32)]
    pub try_cnt: i32,
    #[config(default = 16_777_216u32)]
    pub block_size: u32,
    #[config(default = 4usize)]
    pub concurrency: usize,
    /// Cap on in-flight background download blocks enforced by the cache
    /// backend's download queue, shared by every layer download on the node
    /// (bounds total scratch memory). Fixed when the backend is created;
    /// per-image overrides never resize it.
    #[config(default = 16usize)]
    pub max_inflight_blocks: usize,
}

impl MemorySnapshotBackgroundDownloadConfig {
    pub(crate) fn to_overlaybd_download_config(&self) -> overlaybd::config::DownloadConfig {
        overlaybd::config::DownloadConfig {
            enable: self.enable,
            delay: self.delay,
            delay_extra: self.delay_extra,
            // Memory-snapshot background download is intentionally unthrottled;
            // OSS/registry image configs may still carry maxMBps and it keeps
            // working there via the shared throttle.
            max_mbps: 0,
            try_cnt: self.try_cnt,
            block_size: self.block_size,
            concurrency: self.concurrency,
            max_inflight_blocks: self.max_inflight_blocks,
            // Not a memory-snapshot knob: the cache scheduler default applies.
            max_concurrent_files: overlaybd::config::DownloadConfig::default().max_concurrent_files,
        }
    }
}

#[derive(Debug, Config, Clone)]
pub struct ObservabilityConfig {
    /// Enables the node/admin observability service exposed by the API layer.
    #[config(default = true)]
    pub enabled: bool,
    #[config(nested)]
    pub scheduler_report: ObservabilitySchedulerReportConfig,
}

#[derive(Debug, Config, Clone)]
pub struct ObservabilitySchedulerReportConfig {
    /// Enables scheduler heartbeat reporting. The scheduler endpoint is read
    /// from `[cluster].scheduler_endpoint`.
    #[config(default = false, env = "AENV_OBSERVABILITY_SCHEDULER_REPORT_ENABLED")]
    pub enabled: bool,
    #[config(default = 5u64, env = "AENV_OBSERVABILITY_REPORT_INTERVAL_SECS")]
    pub interval_secs: u64,
}

#[derive(Debug, Config, Clone)]
pub struct ClusterConfig {
    /// Shared gRPC scheduler endpoint for cluster-level services.
    #[config(
        env = "AENV_OBSERVABILITY_SCHEDULER_ENDPOINT",
        parse_env = parse_trimmed_string
    )]
    pub scheduler_endpoint: Option<String>,
}

#[derive(Debug, Config, Clone)]
pub struct NodeIdentityConfig {
    #[config(env = "AENV_NODE_ID")]
    pub node_id: Option<String>,
    #[config(env = "AENV_CLUSTER_ID")]
    pub cluster_id: Option<String>,
    #[config(env = "AENV_SERVICE_INSTANCE_ID")]
    pub service_instance_id: Option<String>,
}

#[derive(Debug, Config, Clone)]
pub struct OrchestratorConfig {
    #[config(default = 15u64)]
    pub metrics_interval_secs: u64,
    #[config(default = 3600u64)]
    pub metrics_retention_secs: u64,
    /// Opt in to publishing sandbox identities and guest usage on /metrics.
    #[config(default = false)]
    pub metrics_prometheus_enabled: bool,
    /// Maximum sample age for Prometheus export, independent of API history.
    #[config(default = 60u64)]
    pub metrics_prometheus_max_age_secs: u64,

    #[config(default = 1000u64)]
    pub auto_evict_interval_ms: u64,
    #[config(default = 15u64)]
    pub default_sandbox_timeout_secs: u64,
    #[config(default = 300u64)]
    pub auto_resume_min_sandbox_timeout_secs: u64,
    #[config(
        default = "$AENV_HOME/sandboxes",
        env = "AENV_PERSISTED_SANDBOX_STORE_PATH",
        parse_env = parse_required_path
    )]
    pub persisted_sandbox_store_path: PathBuf,
}

/// Custom extension service integration.
///
/// The custom extension is an external HTTP service that extends node
/// behavior. Its only current capability is sandbox lifecycle hooks
/// (`/sandbox-hook/*`), but more may be added in the future.
#[derive(Debug, Config, Clone)]
pub struct CustomExtensionConfig {
    /// Optional HTTP base URL of the custom extension service.
    /// When unset, the custom extension integration is fully disabled.
    #[config(env = "AENV_CUSTOM_EXTENSION_URL", parse_env = parse_trimmed_string)]
    pub url: Option<String>,
    /// Timeout for custom extension HTTP calls, in milliseconds.
    #[config(default = 5000u64)]
    pub timeout_ms: u64,
}

#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum P2pTransportKind {
    Disabled,
    Iroh,
}

#[derive(Debug, Config, Clone)]
pub struct P2pConfig {
    #[config(default = false)]
    pub enabled: bool,
    #[config(default = "iroh")]
    pub transport: P2pTransportKind,
    #[config(default = "$AENV_HOME/p2p/store")]
    pub store_dir: PathBuf,
    #[config(default = "0.0.0.0:0")]
    pub listen_addr: String,
    #[config(default = 5000u64)]
    pub lookup_timeout_ms: u64,
    #[config(default = 30000u64)]
    pub fetch_timeout_ms: u64,
    #[config(default = 5u64)]
    pub peer_discovery_refresh_interval_secs: u64,
}

macro_rules! impl_config_default {
    ($($ty:ty),+ $(,)?) => {
        $(
            impl Default for $ty {
                fn default() -> Self {
                    <$ty as confique::Config>::builder()
                        .load()
                        .expect(concat!(stringify!($ty), " defaults are complete"))
                }
            }
        )+
    };
}
pub(crate) use impl_config_default;

impl_config_default!(
    AppConfig,
    BackendConfig,
    PosixFsBackendConfig,
    FirecrackerConfig,
    QemuConfig,
    PoolTomlConfig,
    PoolComponentConfig,
    FirecrackerProcessPoolConfig,
    KernelConfig,
    ToolsConfig,
    SandboxProxyConfig,
    EnvdConfig,
    SandboxConfig,
    VolumeConfig,
    MachineConfig,
    SnapshotConfig,
    SnapshotGcConfig,
    SnapshotImagePublishConfig,
    SnapshotPublishCompressionConfig,
    UblkTomlConfig,
    UblkOverlaybdTomlConfig,
    MemorySnapshotConfig,
    TemplateBuildConfig,
    MemorySnapshotBackgroundDownloadConfig,
    ObservabilityConfig,
    ObservabilitySchedulerReportConfig,
    ClusterConfig,
    NodeIdentityConfig,
    OrchestratorConfig,
    P2pConfig,
    CustomExtensionConfig,
);

impl AppConfig {
    fn manifest_firecracker(&self) -> &ManifestDownload {
        SetupDependencyManifest::get()
            .firecracker
            .for_mode(self.virtualization_mode)
    }

    fn manifest_kernel(&self) -> &ManifestDownload {
        SetupDependencyManifest::get()
            .kernel
            .for_mode(self.virtualization_mode)
    }

    pub fn resolved_firecracker_version(&self) -> &str {
        self.firecracker
            .version
            .as_deref()
            .unwrap_or(&self.manifest_firecracker().version)
    }

    pub fn resolved_kernel_version(&self) -> &str {
        self.kernel
            .version
            .as_deref()
            .unwrap_or(&self.manifest_kernel().version)
    }

    pub fn resolved_firecracker_binary_path(&self) -> PathBuf {
        self.firecracker.binary_path.clone().unwrap_or_else(|| {
            self.deps_path
                .join("firecracker")
                .join(self.resolved_firecracker_version())
                .join("firecracker")
        })
    }

    pub fn resolved_qemu_binary_path(&self) -> PathBuf {
        self.qemu.binary_path.clone().unwrap_or_else(|| {
            self.deps_path
                .join("qemu")
                .join(self.resolved_qemu_version())
                .join("bin/qemu-system-x86_64")
        })
    }

    /// Version of the managed QEMU runtime; `unknown` for a configured binary.
    pub fn resolved_qemu_version(&self) -> &str {
        match self.qemu.binary_path {
            Some(_) => "unknown",
            None => &SetupDependencyManifest::get().qemu.version,
        }
    }

    /// Version of the managed q35 kernel; `unknown` for a configured image.
    pub fn resolved_qemu_kernel_version(&self) -> &str {
        match self.qemu.kernel_image_path {
            Some(_) => "unknown",
            None => {
                &SetupDependencyManifest::get()
                    .kernel
                    .qemu
                    .as_ref()
                    .expect("bundled manifest has [kernel.qemu]")
                    .version
            }
        }
    }

    pub fn resolved_qemu_kernel_image_path(&self) -> PathBuf {
        self.qemu.kernel_image_path.clone().unwrap_or_else(|| {
            self.deps_path
                .join("kernel")
                .join(self.resolved_qemu_kernel_version())
                .join("vmlinux.bin")
        })
    }

    pub fn resolved_kernel_image_path(&self) -> PathBuf {
        self.kernel.image_path.clone().unwrap_or_else(|| {
            self.deps_path
                .join("kernel")
                .join(self.resolved_kernel_version())
                .join("vmlinux.bin")
        })
    }

    pub fn resolved_tools_version(&self) -> &str {
        self.tools
            .version
            .as_deref()
            .unwrap_or(&SetupDependencyManifest::get().tools.version)
    }

    pub fn resolved_tools_drive_path_for_version(&self, version: &str) -> Result<PathBuf> {
        let version = semver::Version::parse(version).with_context(|| {
            format!(
                "invalid tools drive version '{version}': expected SemVer without build metadata"
            )
        })?;
        if !version.build.is_empty() {
            bail!("invalid tools drive version '{version}': build metadata is not supported");
        }
        Ok(self
            .deps_path
            .join("tools")
            .join(version.to_string())
            .join("tools.ext4"))
    }

    pub fn resolved_tools_drive_path(&self) -> Result<PathBuf> {
        self.resolved_tools_drive_path_for_version(self.resolved_tools_version())
    }

    pub fn resolved_overlaybd_oci_converter_id(&self) -> String {
        let version = self
            .overlaybd
            .as_ref()
            .map(|overlaybd| overlaybd.version.as_str())
            .unwrap_or(&SetupDependencyManifest::get().overlaybd.version);
        format!("overlaybd-oci:{version}:agentenv-cache-v1")
    }

    /// Path of the generated overlaybd global config dedicated to the offline
    /// C++ conversion tools (`overlaybd-apply`). It mirrors the runtime global
    /// config but points at an isolated cacheDir: the C++ file cache manages
    /// cacheDir as flat files and evicts (truncate+unlink) whatever it finds,
    /// which would destroy the Rust runtime cache's per-entry directories if
    /// both shared `remote-blocks`.
    pub(crate) fn resolved_overlaybd_convert_global_config_path(&self) -> PathBuf {
        self.ublk
            .overlaybd
            .global_config_path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join("convert-overlaybd-global.json")
    }

    /// Path of the generated overlaybd global config dedicated to the offline
    /// C++ resize tool (`overlaybd-resize`). It mirrors the runtime global
    /// config but points at an isolated cacheDir: the C++ file cache manages
    /// cacheDir as flat files and evicts (truncate+unlink) whatever it finds,
    /// which would destroy the Rust runtime cache's per-entry directories if
    /// both shared `remote-blocks`.
    pub(crate) fn resolved_overlaybd_resize_global_config_path(&self) -> PathBuf {
        self.ublk
            .overlaybd
            .global_config_path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join("resize-overlaybd-global.json")
    }

    /// Resolve the cpu-template-helper binary path derived from deps_path + version.
    /// Returns `None` if the binary does not exist on disk.
    pub fn resolved_cpu_template_helper(&self) -> Option<PathBuf> {
        let version = self
            .firecracker
            .version
            .as_deref()
            .unwrap_or(&self.manifest_firecracker().version);
        let path = self
            .deps_path
            .join("firecracker")
            .join(version)
            .join("cpu-template-helper");
        path.exists().then_some(path)
    }

    pub fn resolved_regctl_binary(&self) -> PathBuf {
        regctl_path(&self.deps_path)
    }

    pub(crate) fn image_cache_layout(&self) -> ResolvedImageCacheConfig {
        self.image.cache.layout()
    }

    pub fn network_pool_config(&self) -> warm_pool::PoolConfig {
        let pool = &self.pool.network;

        warm_pool::PoolConfig {
            low_watermark: self.pool.low_watermark,
            high_watermark: self.pool.high_watermark,
            maintenance_enabled: pool.enabled && pool.maintenance_enabled,
            startup_prewarm: pool.startup_prewarm,
        }
    }

    pub fn block_pool_config(&self) -> Option<warm_pool::PoolConfig> {
        let pool = &self.pool.block;

        if !pool.enabled {
            return None;
        }

        Some(warm_pool::PoolConfig {
            low_watermark: self.pool.low_watermark,
            high_watermark: self.pool.high_watermark,
            // The ublk daemon uses async request-time refill because the
            // reusable device shape is image/size dependent.
            maintenance_enabled: false,
            startup_prewarm: pool.startup_prewarm,
        })
    }

    pub fn firecracker_pool_config(&self) -> Option<ResolvedFirecrackerPoolConfig> {
        let pool = &self.pool.firecracker;

        if !pool.enabled {
            return None;
        }

        Some(ResolvedFirecrackerPoolConfig {
            pool: warm_pool::PoolConfig {
                low_watermark: self.pool.low_watermark,
                high_watermark: self.pool.high_watermark,
                maintenance_enabled: pool.maintenance_enabled,
                startup_prewarm: pool.startup_prewarm,
            },
            fill_concurrency: pool.fill_concurrency,
        })
    }

    fn normalize(&mut self, config_dir: &Path) -> Result<()> {
        // Resolve config-owned filesystem paths relative to the active config file.
        // This preserves existing mounted-config behavior while letting confique own
        // layered value selection.
        self.home_path = resolve_relative_to(config_dir, &self.home_path);
        self.runtime_path = resolve_path(&self.home_path, config_dir, &self.runtime_path);
        self.deps_path = resolve_path(&self.home_path, config_dir, &self.deps_path);
        self.database.normalize(&self.home_path, config_dir)?;

        self.normalize_dependency_override_paths(config_dir);
        resolve_optional_config_path_or(
            &mut self.firecracker.work_dir,
            &self.home_path,
            config_dir,
            "firecracker-work",
        );
        resolve_optional_config_path_or(
            &mut self.firecracker.serial_dir,
            &self.home_path,
            config_dir,
            "logs/serial",
        );
        resolve_optional_config_path_or(
            &mut self.qemu.work_dir,
            &self.home_path,
            config_dir,
            "qemu-work",
        );
        resolve_optional_config_path_or(
            &mut self.qemu.serial_dir,
            &self.home_path,
            config_dir,
            "logs/serial",
        );

        resolve_optional_config_path_or(
            &mut self.ublk.daemon_binary_path,
            &self.home_path,
            config_dir,
            "ublk/uvm-ublk-daemon",
        );
        self.ublk.daemon_socket_path = resolve_runtime_path(
            &self.home_path,
            &self.runtime_path,
            config_dir,
            &self.ublk.daemon_socket_path,
        );
        resolve_optional_config_path_or(
            &mut self.ublk.daemon_log_path,
            &self.home_path,
            config_dir,
            "logs/ublk-daemon.log",
        );

        self.ublk.overlaybd.global_config_path = resolve_path(
            &self.home_path,
            config_dir,
            &self.ublk.overlaybd.global_config_path,
        );

        ImageConfig::normalize(&mut self.image, config_dir, &self.home_path);

        self.memory_snapshot.overlaybd_global_config_path = resolve_path(
            &self.home_path,
            config_dir,
            &self.memory_snapshot.overlaybd_global_config_path,
        );
        self.orchestrator.persisted_sandbox_store_path = resolve_path(
            &self.home_path,
            config_dir,
            &self.orchestrator.persisted_sandbox_store_path,
        );

        if self.snapshot.local_root == Path::new("$AENV_HOME/snapshots") {
            if let Some(legacy) = self
                .snapshot
                .local_cache_path
                .as_ref()
                .filter(|p| !p.as_os_str().is_empty())
            {
                self.snapshot.local_root = legacy.clone();
            }
        }
        self.snapshot.local_root =
            resolve_path(&self.home_path, config_dir, &self.snapshot.local_root);

        if self.snapshot.repository_backend == SnapshotRepositoryBackendKind::PosixFs {
            let posix_fs = self
                .backend
                .posix_fs
                .get_or_insert_with(PosixFsBackendConfig::default);
            posix_fs.snapshot_store =
                resolve_path(&self.home_path, config_dir, &posix_fs.snapshot_store);
        } else if let Some(posix_fs) = self.backend.posix_fs.as_mut() {
            posix_fs.snapshot_store =
                resolve_path(&self.home_path, config_dir, &posix_fs.snapshot_store);
        }

        self.p2p.store_dir = resolve_path(&self.home_path, config_dir, &self.p2p.store_dir);

        self.cluster.normalize();
        self.sandbox_proxy.normalize()?;

        Ok(())
    }

    fn normalize_dependency_override_paths(&mut self, config_dir: &Path) {
        let home_path = self.home_path.clone();

        if let Some(binary_path) = self.firecracker.binary_path.as_mut() {
            *binary_path = resolve_path(&home_path, config_dir, binary_path);
        }

        for path in [
            self.qemu.binary_path.as_mut(),
            self.qemu.kernel_image_path.as_mut(),
        ]
        .into_iter()
        .flatten()
        {
            *path = resolve_path(&home_path, config_dir, path);
        }

        if let Some(image_path) = self.kernel.image_path.as_mut() {
            *image_path = resolve_path(&home_path, config_dir, image_path);
        }

        if let Some(drive_path) = self.tools.drive_path.as_mut() {
            *drive_path = resolve_path(&home_path, config_dir, drive_path);
        }
    }

    fn validate(&self) -> Result<()> {
        self.database.validate()?;
        self.snapshot.gc.validate()?;
        self.validate_pool_config()?;
        self.image.cache.gc.validate()?;
        self.image.cache.remote_blocks.validate()?;
        NetworkConfig::validate(&self.network)?;
        if self.ublk.queue_depth == 0 || self.ublk.queue_depth > 1024 {
            bail!(
                "invalid ublk config: queue_depth must be in 1..=1024, got {}",
                self.ublk.queue_depth
            );
        }
        if self.ublk.overlaybd.resize_timeout_secs == 0 {
            bail!("invalid ublk.overlaybd config: resize_timeout_secs must be > 0");
        }
        self.validate_memory_snapshot_options()?;
        self.validate_memory_startup_precow()?;
        if self.ublk.overlaybd.remote_io_workers == 0 {
            bail!("invalid ublk.overlaybd config: remote_io_workers must be > 0");
        }
        self.validate_memory_snapshot_background_download()?;
        self.validate_overlaybd_global_config_paths()?;
        self.validate_disk_rate_limit()?;
        self.validate_volume_limits()?;
        self.validate_template_builder()?;
        self.validate_publish_compression()?;
        self.validate_qpl()?;
        Ok(())
    }

    fn validate_qpl(&self) -> Result<()> {
        for (key, size) in [
            ("server_job_pool_size", self.qpl.server_job_pool_size),
            (
                "ublk_daemon_job_pool_size",
                self.qpl.ublk_daemon_job_pool_size,
            ),
        ] {
            if !(1..=QplConfig::MAX_JOB_POOL_SIZE).contains(&size) {
                bail!(
                    "qpl.{key} must be between 1 and {}, got {size}",
                    QplConfig::MAX_JOB_POOL_SIZE
                );
            }
        }
        Ok(())
    }

    fn validate_publish_compression(&self) -> Result<()> {
        let compression = &self.snapshot.publish_compression;
        if compression.enabled
            && compression.algorithm == OverlaybdCompressionAlgorithm::Qpl
            && !cfg!(all(feature = "qpl", target_arch = "x86_64"))
        {
            bail!(
                "snapshot.publish_compression.algorithm = \"qpl\" requires a build with \
                 the `qpl` feature on x86_64"
            );
        }
        Ok(())
    }

    fn validate_template_builder(&self) -> Result<()> {
        let builder = &self.template_build;
        if builder.max_concurrent_builds == 0 {
            bail!("template_build.max_concurrent_builds must be greater than 0");
        }
        if builder.builder_image.trim().is_empty() {
            bail!("template_build.builder_image must not be empty");
        }
        if !(1..=255).contains(&builder.builder_cpu_count) {
            bail!("template_build.builder_cpu_count must be between 1 and 255");
        }
        if !(256..=i32::MAX as u32).contains(&builder.builder_memory_mb) {
            bail!(
                "template_build.builder_memory_mb must be between 256 and {} MiB",
                i32::MAX
            );
        }
        if builder.cache_size_mb < 1024 {
            bail!("template_build.cache_size_mb must be at least 1024 MiB");
        }
        Ok(())
    }

    fn validate_volume_limits(&self) -> Result<()> {
        if self.volume.max_size_mb == 0 {
            bail!("volume.max_size_mb must be greater than 0");
        }
        if self.volume.max_size_mb > u64::MAX / (1024 * 1024) {
            bail!(
                "volume.max_size_mb must be at most {}",
                u64::MAX / (1024 * 1024)
            );
        }
        if self.volume.max_volume_count == 0 || self.volume.max_volume_count > MAX_VOLUME_MOUNTS {
            bail!(
                "volume.max_volume_count must be between 1 and {}",
                MAX_VOLUME_MOUNTS
            );
        }
        Ok(())
    }

    /// Reject internally inconsistent or out-of-range disk rate limit configs so
    /// operator mistakes fail at load time. Disabled sections are skipped: both
    /// the fresh-boot and snapshot-resume paths ignore all configured values when
    /// disabled, so dormant/pre-staged values must not block startup.
    ///
    /// When enabled: a one-time burst is meaningless without a nonzero sustained
    /// limit (`build_disk_rate_limiter` only creates a bucket when the sustained
    /// value is > 0, so a burst paired with a zero sustained limit is silently
    /// ignored), and every value must fit Firecracker's signed `i64` token-bucket
    /// fields (the consumer converts with `i64::try_from`, so an out-of-range
    /// value would otherwise only fail later at sandbox start).
    fn validate_disk_rate_limit(&self) -> Result<()> {
        let cfg = &self.machine.disk_rate_limit;
        if !cfg.enabled {
            return Ok(());
        }
        if cfg.bandwidth_burst_bytes > 0 && cfg.bandwidth_bytes_per_sec == 0 {
            bail!(
                "machine.disk_rate_limit: bandwidth_burst_bytes is set but \
                 bandwidth_bytes_per_sec is 0; a burst requires a nonzero sustained limit"
            );
        }
        if cfg.iops_burst > 0 && cfg.iops == 0 {
            bail!(
                "machine.disk_rate_limit: iops_burst is set but iops is 0; \
                 a burst requires a nonzero sustained limit"
            );
        }
        for (name, value) in [
            ("bandwidth_bytes_per_sec", cfg.bandwidth_bytes_per_sec),
            ("bandwidth_burst_bytes", cfg.bandwidth_burst_bytes),
            ("iops", cfg.iops),
            ("iops_burst", cfg.iops_burst),
        ] {
            if value > i64::MAX as u64 {
                bail!(
                    "machine.disk_rate_limit.{name} ({value}) exceeds the maximum \
                     supported value {}",
                    i64::MAX
                );
            }
        }
        Ok(())
    }

    fn validate_memory_snapshot_options(&self) -> Result<()> {
        let ratio = self.memory_snapshot.clear_dirty_pages_max_overlap_ratio;
        if !ratio.is_finite() || ratio <= 0.0 || ratio > 1.0 {
            bail!(
                "memory_snapshot.clear_dirty_pages_max_overlap_ratio must be in (0.0, 1.0], got {ratio}"
            );
        }
        if !self.memory_snapshot.track_dirty_pages {
            return Ok(());
        }
        if self.virtualization_mode == VirtualizationMode::Pvm {
            bail!(
                "memory_snapshot.track_dirty_pages=true is disabled in PVM mode because this combination has not been tested"
            );
        }
        Ok(())
    }

    fn validate_memory_startup_precow(&self) -> Result<()> {
        let cfg = &self.memory_snapshot.startup_precow;
        if cfg.profile_windows == 0 || cfg.profile_windows > 32 {
            bail!("memory_snapshot.startup_precow.profile_windows must be between 1 and 32");
        }
        if cfg.min_window_hits == 0 || cfg.min_window_hits > cfg.profile_windows {
            bail!(
                "memory_snapshot.startup_precow.min_window_hits must be between 1 and profile_windows"
            );
        }
        if cfg.max_pages < 64 || cfg.max_pages > 65_536 {
            bail!("memory_snapshot.startup_precow.max_pages must be between 64 and 65536");
        }
        if cfg.max_ranges == 0 || cfg.max_ranges > cfg.max_pages {
            bail!("memory_snapshot.startup_precow.max_ranges must be between 1 and max_pages");
        }
        if !(64..=1_048_576).contains(&cfg.max_window_pages) {
            bail!("memory_snapshot.startup_precow.max_window_pages must be between 64 and 1048576");
        }
        if cfg.max_attempts < cfg.profile_windows || cfg.max_attempts > 128 {
            bail!(
                "memory_snapshot.startup_precow.max_attempts must be between profile_windows and 128"
            );
        }
        if cfg.learn_timeout_ms == 0 || cfg.learn_timeout_ms > 10_000 {
            bail!("memory_snapshot.startup_precow.learn_timeout_ms must be between 1 and 10000");
        }
        if cfg.apply_timeout_ms == 0 || cfg.apply_timeout_ms > 10_000 {
            bail!("memory_snapshot.startup_precow.apply_timeout_ms must be between 1 and 10000");
        }
        if cfg.max_concurrent_applies == 0 || cfg.max_concurrent_applies > 64 {
            bail!("memory_snapshot.startup_precow.max_concurrent_applies must be between 1 and 64");
        }
        Ok(())
    }

    /// Sanity-bound the memory-snapshot background download knobs so a legal
    /// config cannot allocate unbounded scratch or fan out unbounded requests.
    /// Peak scratch per active layer download is `block_size × concurrency`
    /// (the download chunk is `block_size` cache blocks fetched per request),
    /// and `max_inflight_blocks × block_size` node-wide.
    fn validate_memory_snapshot_background_download(&self) -> Result<()> {
        const MAX_BLOCK_SIZE: u64 = 64 * 1024 * 1024;
        const MAX_CONCURRENCY: usize = 16;
        const MAX_SCRATCH_BYTES: u64 = 256 * 1024 * 1024;
        let cfg = &self.memory_snapshot.background_download;
        if cfg.concurrency == 0 {
            bail!("memory_snapshot.background_download.concurrency must be > 0");
        }
        if cfg.concurrency > MAX_CONCURRENCY {
            bail!("memory_snapshot.background_download.concurrency must be <= {MAX_CONCURRENCY}");
        }
        if u64::from(cfg.block_size) > MAX_BLOCK_SIZE {
            bail!("memory_snapshot.background_download.block_size must be <= {MAX_BLOCK_SIZE}");
        }
        if u64::from(cfg.block_size) * cfg.concurrency as u64 > MAX_SCRATCH_BYTES {
            bail!(
                "memory_snapshot.background_download block_size * concurrency must be <= \
                 {MAX_SCRATCH_BYTES} bytes"
            );
        }
        const MAX_INFLIGHT_BLOCKS: usize = 128;
        if cfg.max_inflight_blocks == 0 {
            bail!("memory_snapshot.background_download.max_inflight_blocks must be > 0");
        }
        if cfg.max_inflight_blocks > MAX_INFLIGHT_BLOCKS {
            bail!(
                "memory_snapshot.background_download.max_inflight_blocks must be <= \
                 {MAX_INFLIGHT_BLOCKS}"
            );
        }
        // Backend-wide scratch budget: every in-flight chunk may allocate one
        // block_size buffer, so the global product must stay bounded too.
        const MAX_GLOBAL_SCRATCH_BYTES: u64 = 2 * 1024 * 1024 * 1024;
        let global_scratch = u64::from(cfg.block_size)
            .checked_mul(cfg.max_inflight_blocks as u64)
            .ok_or_else(|| {
                anyhow::anyhow!("memory_snapshot.background_download scratch overflow")
            })?;
        if global_scratch > MAX_GLOBAL_SCRATCH_BYTES {
            bail!(
                "memory_snapshot.background_download block_size * max_inflight_blocks must be <= \
                 {MAX_GLOBAL_SCRATCH_BYTES} bytes"
            );
        }
        if cfg.delay < 0 {
            bail!("memory_snapshot.background_download.delay must be >= 0");
        }
        if cfg.try_cnt < 1 {
            bail!("memory_snapshot.background_download.try_cnt must be >= 1");
        }
        Ok(())
    }

    pub(crate) fn validate_overlaybd_global_config_paths(&self) -> Result<()> {
        let paths = [
            (
                "ublk.overlaybd.global_config_path",
                &self.ublk.overlaybd.global_config_path,
            ),
            (
                "memory_snapshot.overlaybd_global_config_path",
                &self.memory_snapshot.overlaybd_global_config_path,
            ),
            (
                "derived convert overlaybd global config path",
                &self.resolved_overlaybd_convert_global_config_path(),
            ),
            (
                "derived resize overlaybd global config path",
                &self.resolved_overlaybd_resize_global_config_path(),
            ),
        ];
        let normalized =
            paths.map(|(name, path)| (name, overlaybd::config::lexically_normalize_path(path)));
        let canonical = normalized
            .clone()
            .map(|(name, path)| (name, std::fs::canonicalize(&path).ok()));

        for left in 0..normalized.len() {
            for right in (left + 1)..normalized.len() {
                let lexical_alias = normalized[left].1 == normalized[right].1;
                let canonical_alias =
                    canonical[left].1.is_some() && canonical[left].1 == canonical[right].1;
                if lexical_alias || canonical_alias {
                    bail!(
                        "{} ({:?}) and {} ({:?}) must be different",
                        normalized[left].0,
                        normalized[left].1,
                        normalized[right].0,
                        normalized[right].1,
                    );
                }
            }
        }
        Ok(())
    }

    fn validate_pool_config(&self) -> Result<()> {
        let network = self.network_pool_config();
        if network.maintenance_enabled {
            PoolTomlConfig::validate("network", &network)?;
        }
        if let Some(block) = self.block_pool_config() {
            PoolTomlConfig::validate("block", &block)?;
        }
        if let Some(firecracker) = self.firecracker_pool_config() {
            PoolTomlConfig::validate("firecracker", &firecracker.pool)?;
            if firecracker.fill_concurrency == 0 {
                bail!("invalid firecracker pool config: fill_concurrency must be > 0");
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct ConfigManager {
    config: AppConfig,
    config_path: Option<PathBuf>,
}

static GLOBAL_CONFIG_MANAGER: OnceLock<ConfigManager> = OnceLock::new();

impl ConfigManager {
    pub fn global() -> &'static Self {
        if let Some(manager) = GLOBAL_CONFIG_MANAGER.get() {
            return manager;
        }

        #[cfg(test)]
        {
            Self::init_global().expect("test ConfigManager initialization failed")
        }

        #[cfg(not(test))]
        {
            GLOBAL_CONFIG_MANAGER
                .get()
                .expect("ConfigManager must be initialized before use")
        }
    }

    pub fn init_global() -> Result<&'static Self> {
        if let Some(manager) = GLOBAL_CONFIG_MANAGER.get() {
            return Ok(manager);
        }
        Self::set_global(Self::new()?)
    }

    pub fn init_global_from_path(path: &Path) -> Result<&'static Self> {
        if let Some(manager) = GLOBAL_CONFIG_MANAGER.get() {
            return Ok(manager);
        }
        Self::set_global(Self::new_from_path(path)?)
    }

    fn set_global(manager: Self) -> Result<&'static Self> {
        #[cfg(test)]
        let manager = {
            let mut manager = manager;
            manager
                .config
                .sandbox
                .access_token_hash_seed
                .get_or_insert_with(|| TEST_ACCESS_TOKEN_HASH_SEED.to_string());
            manager
        };
        let _ = GLOBAL_CONFIG_MANAGER.set(manager);
        GLOBAL_CONFIG_MANAGER
            .get()
            .ok_or_else(|| anyhow!("failed to initialize global sandbox config manager"))
    }

    pub fn new() -> Result<Self> {
        let (config_path, required) = match Self::env_path(ENV_CONFIG_PATH) {
            Some(path) => (path, true),
            None => (Self::default_config_path(), false),
        };
        let (config, loaded) = Self::load_config_file(&config_path, required)?;
        Ok(Self {
            config,
            config_path: loaded.then_some(config_path),
        })
    }

    pub fn new_from_path(path: &Path) -> Result<Self> {
        let (config, _) = Self::load_config_file(path, true)?;
        Ok(Self {
            config,
            config_path: Some(path.to_path_buf()),
        })
    }

    pub fn config(&self) -> &AppConfig {
        &self.config
    }

    pub fn global_config() -> &'static AppConfig {
        Self::global().config()
    }

    pub fn config_path(&self) -> Option<&Path> {
        self.config_path.as_deref()
    }

    fn default_config_path() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("config")
            .join("default.toml")
    }

    /// Loads and path-normalizes [`AppConfig`] without running node-runtime validation
    /// so administrative subcommands (such as `server metadata serve`) can share a node config file.
    pub fn load_unvalidated(explicit_path: Option<&Path>) -> Result<AppConfig> {
        let (path, required) = match explicit_path {
            Some(path) => (path.to_path_buf(), true),
            None => match Self::env_path(ENV_CONFIG_PATH) {
                Some(path) => (path, true),
                None => (Self::default_config_path(), false),
            },
        };
        Self::load_unvalidated_with_env(
            &path,
            required,
            Some(<AppConfig as Config>::Layer::from_env()?),
        )
    }

    fn build_config(
        environment: Option<<AppConfig as Config>::Layer>,
        file_layer: Option<<AppConfig as Config>::Layer>,
        config_dir: &Path,
        path: &Path,
    ) -> Result<AppConfig> {
        let mut builder = AppConfig::builder();
        if let Some(environment) = environment {
            builder = builder.preloaded(environment);
        }
        if let Some(file_layer) = file_layer {
            builder = builder.preloaded(file_layer);
        }
        let mut config = builder
            .load()
            .with_context(|| format!("load config {}", path.display()))?;
        config.normalize(config_dir)?;
        Ok(config)
    }

    fn load_unvalidated_with_env(
        path: &Path,
        required: bool,
        environment: Option<<AppConfig as Config>::Layer>,
    ) -> Result<AppConfig> {
        let file_layer = Self::config_file_layer(path, required)?;
        let config_dir = file_layer
            .as_ref()
            .and_then(|_| path.parent())
            .unwrap_or_else(|| Path::new("."));
        Self::build_config(environment, file_layer, config_dir, path)
    }

    fn load_config_file(path: &Path, required: bool) -> Result<(AppConfig, bool)> {
        let environment = <AppConfig as Config>::Layer::from_env()?;
        let file_layer = Self::config_file_layer(path, required)?;
        let loaded = file_layer.is_some();
        let config_dir = loaded
            .then(|| path.parent())
            .flatten()
            .unwrap_or_else(|| Path::new("."));
        let config = Self::load_config_from_layers(environment, file_layer, config_dir, path)?;
        Ok((config, loaded))
    }

    fn load_config_from_layers(
        environment: <AppConfig as Config>::Layer,
        file_layer: Option<<AppConfig as Config>::Layer>,
        config_dir: &Path,
        path: &Path,
    ) -> Result<AppConfig> {
        // Auto-disable dirty-page tracking under PVM unless explicitly enabled via env,
        // warning on legacy v0.2.6 config files that still set `track_dirty_pages = true`.
        let env_dirty_pages_true = environment.memory_snapshot.track_dirty_pages == Some(true);
        let file_dirty_pages_true = file_layer
            .as_ref()
            .is_some_and(|l| l.memory_snapshot.track_dirty_pages == Some(true));
        let mut config = Self::build_config(Some(environment), file_layer, config_dir, path)?;
        if config.virtualization_mode == VirtualizationMode::Pvm && !env_dirty_pages_true {
            if file_dirty_pages_true {
                tracing::warn!(
                    path = %path.display(),
                    "disabling memory_snapshot.track_dirty_pages=true in PVM mode"
                );
            }
            config.memory_snapshot.track_dirty_pages = false;
        }
        config.validate()?;
        Ok(config)
    }

    fn config_file_layer(
        path: &Path,
        required: bool,
    ) -> Result<Option<<AppConfig as Config>::Layer>> {
        confique::File::new(path)?;
        let contents = match std::fs::read_to_string(path) {
            Ok(contents) => contents,
            Err(error) if !required && error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(None);
            }
            Err(error) => {
                return Err(error).with_context(|| format!("read config {}", path.display()))
            }
        };
        let layer =
            toml::from_str(&contents).with_context(|| format!("load config {}", path.display()))?;
        Ok(Some(layer))
    }

    fn env_path(name: &str) -> Option<PathBuf> {
        std::env::var(name)
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
    }
}

fn resolve_relative_to(base_dir: &Path, path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        base_dir.join(path)
    }
}

const HOME_PATH_PLACEHOLDER: &str = "$AENV_HOME";
const RUNTIME_PATH_PLACEHOLDER: &str = "$AENV_RUNTIME";

fn resolve_path(home_path: &Path, config_dir: &Path, raw: &Path) -> PathBuf {
    let expanded = match raw.to_str() {
        Some(s) if s.contains(HOME_PATH_PLACEHOLDER) => {
            PathBuf::from(s.replace(HOME_PATH_PLACEHOLDER, &home_path.to_string_lossy()))
        }
        _ => raw.to_path_buf(),
    };
    resolve_relative_to(config_dir, &expanded)
}

fn resolve_runtime_path(
    home_path: &Path,
    runtime_path: &Path,
    config_dir: &Path,
    raw: &Path,
) -> PathBuf {
    let expanded = match raw.to_str() {
        Some(s) => PathBuf::from(
            s.replace(HOME_PATH_PLACEHOLDER, &home_path.to_string_lossy())
                .replace(RUNTIME_PATH_PLACEHOLDER, &runtime_path.to_string_lossy()),
        ),
        None => raw.to_path_buf(),
    };
    resolve_relative_to(config_dir, &expanded)
}

fn resolve_optional_config_path_or(
    path: &mut Option<PathBuf>,
    home_path: &Path,
    config_dir: &Path,
    default_relative_path: &str,
) {
    let resolved = match path.take() {
        Some(raw) => resolve_path(home_path, config_dir, &raw),
        None => home_path.join(default_relative_path),
    };
    *path = Some(resolved);
}

fn parse_required_path(raw: &str) -> std::result::Result<PathBuf, std::convert::Infallible> {
    Ok(PathBuf::from(raw.trim()))
}

fn parse_trimmed_string(raw: &str) -> std::result::Result<String, std::convert::Infallible> {
    Ok(raw.trim().to_string())
}

impl PoolTomlConfig {
    fn validate(name: &str, pool: &warm_pool::PoolConfig) -> Result<()> {
        if pool.low_watermark > pool.high_watermark {
            bail!(
                "invalid {name} pool config: low_watermark ({}) must be <= high_watermark ({})",
                pool.low_watermark,
                pool.high_watermark
            );
        }

        Ok(())
    }
}

impl ClusterConfig {
    fn normalize(&mut self) {
        self.scheduler_endpoint = self
            .scheduler_endpoint
            .as_deref()
            .map(str::trim)
            .filter(|endpoint| !endpoint.is_empty())
            .map(ToOwned::to_owned);
    }
}

impl SandboxProxyConfig {
    fn normalize(&mut self) -> Result<()> {
        let domains = &self.domains;
        let mut normalized = Vec::with_capacity(domains.len());
        for domain in domains {
            let domain = domain.trim().trim_end_matches('.');
            if domain.is_empty() {
                continue;
            }
            let Some(domain) = network::normalize_dns_name(domain) else {
                bail!("sandbox_proxy.domains contains invalid domain {domain:?}");
            };
            if !normalized.iter().any(|seen| seen == &domain) {
                normalized.push(domain);
            }
        }
        // Keep user order: domains[0] is the advertised sandbox response domain.
        self.domains = normalized;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use tempfile::tempdir;

    #[test]
    fn bundled_default_config_loads() -> Result<()> {
        let workspace = Path::new(env!("CARGO_MANIFEST_DIR"));
        ConfigManager::new_from_path(&workspace.join("config/default.toml"))?;

        // `[database].url` routes SQLite, PostgreSQL, and remote metadata URLs cleanly.
        let check = |raw: &str| -> Result<DatabaseConfig> {
            let mut db = DatabaseConfig {
                url: raw.to_owned(),
            };
            db.normalize(Path::new("/var/lib/aenv"), Path::new("/etc/aenv"))?;
            db.validate()?;
            Ok(db)
        };
        assert_eq!(
            check("")?.embedded_sqlite_path(),
            Some(Path::new("/var/lib/aenv/metadata.sqlite3"))
        );
        assert_eq!(
            check("   ")?.embedded_sqlite_path(),
            Some(Path::new("/var/lib/aenv/metadata.sqlite3"))
        );
        assert_eq!(
            check("sqlite://nested/meta.sqlite3")?.embedded_sqlite_path(),
            Some(Path::new("/etc/aenv/nested/meta.sqlite3"))
        );
        assert_eq!(
            check("sqlite:///tmp/meta.sqlite3")?.embedded_sqlite_path(),
            Some(Path::new("/tmp/meta.sqlite3"))
        );
        let pg_db = check(" postgresql://agentenv:super-secret@db/a ")?;
        assert!(matches!(
            pg_db.store_config()?,
            MetadataStoreConfig::Embedded(agentenv_metadata::DatabaseConfig::Postgres { url })
                if url == "postgresql://agentenv:super-secret@db/a"
        ));
        assert!(!format!("{pg_db:?}").contains("super-secret"));
        let remote_db = check(" http://agentenv-metadata:9230/ ")?;
        assert!(matches!(
            remote_db.store_config()?,
            MetadataStoreConfig::Remote { address } if address == "http://agentenv-metadata:9230"
        ));
        assert!(matches!(
            check("https://meta.example.internal:9230")?.store_config()?,
            MetadataStoreConfig::Remote { address } if address == "https://meta.example.internal:9230"
        ));

        // `ConfigManager::load_unvalidated` skips node-runtime validation
        // while still normalizing paths and synthesizing default POSIX storage.
        let temp = tempdir()?;
        let node_cfg = temp.path().join("node.toml");
        std::fs::write(
            &node_cfg,
            "home_path = \"./state\"\n\
             [database]\nurl = \"http://agentenv-metadata:9230\"\n\
             [snapshot.gc]\nenabled = false\n\
             [backend.posix_fs]\nsnapshot_store = \"$AENV_HOME/store\"\n",
        )?;
        let storage_cfg = ConfigManager::load_unvalidated_with_env(&node_cfg, true, None)?;
        assert!(!storage_cfg.snapshot.gc.enabled);
        assert_eq!(
            storage_cfg
                .backend
                .posix_fs
                .as_ref()
                .map(|p| p.snapshot_store.as_path()),
            Some(temp.path().join("state/store").as_path())
        );

        let minimal_posix_cfg = temp.path().join("minimal-posix.toml");
        std::fs::write(&minimal_posix_cfg, "home_path = \"./state\"\n")?;
        let minimal_storage =
            ConfigManager::load_unvalidated_with_env(&minimal_posix_cfg, true, None)?;
        assert!(minimal_storage.snapshot.gc.enabled);
        assert_eq!(
            minimal_storage
                .backend
                .posix_fs
                .as_ref()
                .map(|p| p.snapshot_store.as_path()),
            Some(temp.path().join("state/snapshot-store").as_path())
        );

        let bad_snapshot_cfg = temp.path().join("bad-snapshot.toml");
        std::fs::write(
            &bad_snapshot_cfg,
            "[[snapshot]]\nrepository_backend = \"oss\"\n",
        )?;
        assert!(ConfigManager::load_unvalidated_with_env(&bad_snapshot_cfg, true, None).is_err());

        for invalid in [
            "sqlite://",
            "agentenv-metadata:9230",
            "mysql://db/a",
            "postgresql:///no-host",
            "http://",
        ] {
            assert!(check(invalid).is_err(), "expected error for {invalid:?}");
        }
        Ok(())
    }

    /// Dotted paths of every leaf key in the configuration schema.
    fn config_keys(meta: &confique::meta::Meta, prefix: &str, keys: &mut BTreeSet<String>) {
        for field in meta.fields {
            let path = if prefix.is_empty() {
                field.name.to_string()
            } else {
                format!("{prefix}.{}", field.name)
            };
            match field.kind {
                confique::meta::FieldKind::Leaf { .. } => {
                    keys.insert(path);
                }
                confique::meta::FieldKind::Nested { meta } => config_keys(meta, &path, keys),
            }
        }
    }

    /// Keys in the reference's tables. A `` ## `[section]` `` heading sets the
    /// table prefix, `## Global Settings` selects top-level keys, and any
    /// other `##` heading ends the current section. A row may name a
    /// subsection in its first column, as in `` | `[pool.block]` | `enabled` | ``.
    fn documented_config_keys(reference: &str) -> BTreeSet<String> {
        // Documents config/deps_manifest.toml, not the runtime configuration.
        const OTHER_FILE_SECTIONS: &[&str] = &["protoc"];

        let mut keys = BTreeSet::new();
        let mut section = None;
        for line in reference.lines() {
            if let Some(heading) = line.strip_prefix("## ") {
                section = match heading {
                    "Global Settings" => Some(String::new()),
                    _ => heading
                        .strip_prefix("`[")
                        .and_then(|rest| rest.strip_suffix("]`"))
                        .filter(|name| !OTHER_FILE_SECTIONS.contains(name))
                        .map(|name| format!("{name}.")),
                };
                continue;
            }
            let (Some(section), Some(row)) = (&section, line.strip_prefix("| `")) else {
                continue;
            };
            let Some((first, rest)) = row.split_once("` |") else {
                continue;
            };
            let key = match first.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
                Some(subsection) => match rest.trim_start().strip_prefix('`') {
                    Some(rest) => match rest.split_once('`') {
                        Some((key, _)) => format!("{subsection}.{key}"),
                        None => continue,
                    },
                    None => continue,
                },
                None => format!("{section}{first}"),
            };
            keys.insert(key);
        }
        keys
    }

    #[test]
    fn configuration_reference_documents_every_key() {
        let mut keys = BTreeSet::new();
        config_keys(&AppConfig::META, "", &mut keys);
        let documented =
            documented_config_keys(include_str!("../docs/src/configuration/reference.md"));

        // A leaf such as `backend.oss` deserializes a whole table that the
        // schema cannot list, so its documented subkeys stand for it.
        let within_leaf = |key: &String| {
            keys.iter()
                .any(|leaf| key.starts_with(leaf) && key[leaf.len()..].starts_with('.'))
        };
        let undocumented: Vec<_> = keys
            .iter()
            .filter(|key| {
                !documented.contains(*key)
                    && !documented.iter().any(|doc| {
                        doc.starts_with(key.as_str()) && doc[key.len()..].starts_with('.')
                    })
            })
            .collect();
        let unknown: Vec<_> = documented
            .iter()
            .filter(|key| !keys.contains(*key) && !within_leaf(key))
            .collect();
        assert!(
            undocumented.is_empty() && unknown.is_empty(),
            "docs/src/configuration/reference.md is out of date\n\
             missing keys: {undocumented:?}\n\
             keys not in src/cfg.rs: {unknown:?}"
        );
    }

    #[test]
    fn bundled_default_config_sets_only_known_keys() {
        fn walk(
            table: &toml::Table,
            prefix: &str,
            keys: &BTreeSet<String>,
            unknown: &mut Vec<String>,
        ) {
            for (name, value) in table {
                let path = if prefix.is_empty() {
                    name.clone()
                } else {
                    format!("{prefix}.{name}")
                };
                if keys.contains(&path) {
                    continue;
                }
                match value {
                    toml::Value::Table(table) => walk(table, &path, keys, unknown),
                    _ => unknown.push(path),
                }
            }
        }

        let mut keys = BTreeSet::new();
        config_keys(&AppConfig::META, "", &mut keys);
        let bundled: toml::Table = toml::from_str(include_str!("../config/default.toml")).unwrap();
        let mut unknown = Vec::new();
        walk(&bundled, "", &keys, &mut unknown);
        assert!(
            unknown.is_empty(),
            "config/default.toml sets keys that src/cfg.rs does not read: {unknown:?}"
        );
    }

    #[test]
    fn bundled_default_config_matches_code_defaults() {
        /// Leaf keys whose bundled value differs from the `#[config(default)]`.
        fn differing(
            meta: &confique::meta::Meta,
            table: &toml::Table,
            prefix: &str,
            out: &mut Vec<String>,
        ) {
            for (name, value) in table {
                let path = if prefix.is_empty() {
                    name.clone()
                } else {
                    format!("{prefix}.{name}")
                };
                // Unknown keys are reported by `bundled_default_config_sets_only_known_keys`.
                let Some(field) = meta.fields.iter().find(|field| field.name == name) else {
                    continue;
                };
                match (field.kind, value) {
                    (confique::meta::FieldKind::Nested { meta }, toml::Value::Table(table)) => {
                        differing(meta, table, &path, out)
                    }
                    (confique::meta::FieldKind::Leaf { kind, .. }, _) => {
                        let default = match kind {
                            confique::meta::LeafKind::Required {
                                default: Some(expr),
                            } => Some(toml::Value::try_from(expr).unwrap()),
                            _ => None,
                        };
                        if default.as_ref() != Some(value) {
                            out.push(path);
                        }
                    }
                    _ => out.push(path),
                }
            }
        }

        // Values the bundled file sets on purpose, without a code default.
        const INTENTIONAL: &[&str] = &[
            "image.cache.capacity_gb",
            "node_identity.cluster_id",
            "node_identity.node_id",
            "node_identity.service_instance_id",
        ];

        let bundled: toml::Table = toml::from_str(include_str!("../config/default.toml")).unwrap();
        let mut differ = Vec::new();
        differing(&AppConfig::META, &bundled, "", &mut differ);
        differ.sort();
        assert_eq!(
            differ, INTENTIONAL,
            "config/default.toml and the #[config(default)] values in src/cfg.rs drifted; \
             update one to match the other, or INTENTIONAL if the difference is deliberate"
        );
    }

    #[test]
    fn snapshot_memory_defaults_allow_independent_opt_outs() -> Result<()> {
        let load = |contents: &str| -> Result<AppConfig> {
            ConfigManager::build_config(
                None,
                Some(toml::from_str(contents)?),
                Path::new("."),
                Path::new("config.toml"),
            )
        };

        let defaults = load("")?;
        assert!(defaults.snapshot.memory_startup_pack.enabled);
        assert!(defaults.snapshot.memory_startup_pack.consume_enabled);
        assert!(defaults.memory_snapshot.clear_dirty_pages);

        let record_only = load("[snapshot.memory_startup_pack]\nconsume_enabled = false")?;
        assert!(record_only.snapshot.memory_startup_pack.enabled);
        assert!(!record_only.snapshot.memory_startup_pack.consume_enabled);

        let consume_only = load(
            "[snapshot.memory_startup_pack]\nenabled = false\n\
             [memory_snapshot]\nclear_dirty_pages = false",
        )?;
        assert!(!consume_only.snapshot.memory_startup_pack.enabled);
        assert!(consume_only.snapshot.memory_startup_pack.consume_enabled);
        assert!(!consume_only.memory_snapshot.clear_dirty_pages);
        Ok(())
    }

    #[test]
    fn pvm_config_disables_dirty_page_tracking() -> Result<()> {
        let temp = tempdir()?;
        let path = temp.path().join("pvm.toml");
        std::fs::write(&path, "virtualization_mode = \"pvm\"")?;

        let config = ConfigManager::new_from_path(&path)?;
        assert_eq!(config.config().virtualization_mode, VirtualizationMode::Pvm);
        assert!(!config.config().memory_snapshot.track_dirty_pages);

        let explicit_pvm = temp.path().join("pvm-dirty.toml");
        std::fs::write(
            &explicit_pvm,
            "virtualization_mode = \"pvm\"\n[memory_snapshot]\ntrack_dirty_pages = true\n",
        )?;
        let downgraded = ConfigManager::new_from_path(&explicit_pvm)?;
        assert_eq!(
            downgraded.config().virtualization_mode,
            VirtualizationMode::Pvm
        );
        assert!(!downgraded.config().memory_snapshot.track_dirty_pages);

        let missing = temp.path().join("does-not-exist.toml");
        assert!(ConfigManager::new_from_path(&missing).is_err());

        // Stock `config/default.toml` leaves `track_dirty_pages` at its mode
        // default so mounting it explicitly with `AENV_VIRTUALIZATION_MODE=pvm`
        // auto-disables dirty-page tracking, while KVM keeps it enabled.
        let workspace = Path::new(env!("CARGO_MANIFEST_DIR"));
        let stock_path = workspace.join("config/default.toml");
        let pvm_env = |track_dirty_pages: Option<bool>| {
            let mut env = <<AppConfig as Config>::Layer as confique::Layer>::empty();
            env.virtualization_mode = Some(VirtualizationMode::Pvm);
            env.memory_snapshot.track_dirty_pages = track_dirty_pages;
            env
        };
        let stock_pvm = ConfigManager::load_config_from_layers(
            pvm_env(None),
            ConfigManager::config_file_layer(&stock_path, true)?,
            stock_path.parent().unwrap(),
            &stock_path,
        )?;
        assert_eq!(stock_pvm.virtualization_mode, VirtualizationMode::Pvm);
        assert!(!stock_pvm.memory_snapshot.track_dirty_pages);

        let stock_kvm = ConfigManager::load_config_from_layers(
            <<AppConfig as Config>::Layer as confique::Layer>::empty(),
            ConfigManager::config_file_layer(&stock_path, true)?,
            stock_path.parent().unwrap(),
            &stock_path,
        )?;
        assert_eq!(stock_kvm.virtualization_mode, VirtualizationMode::Kvm);
        assert!(stock_kvm.memory_snapshot.track_dirty_pages);

        let env_true_err = ConfigManager::load_config_from_layers(
            pvm_env(Some(true)),
            ConfigManager::config_file_layer(&stock_path, true)?,
            stock_path.parent().unwrap(),
            &stock_path,
        )
        .expect_err("explicit env track_dirty_pages=true in PVM must be rejected");
        assert!(env_true_err.to_string().contains("is disabled in PVM mode"));
        Ok(())
    }

    #[test]
    fn sandbox_access_token_seed_is_redacted() {
        let config = SandboxConfig {
            access_token_hash_seed: Some("cluster-secret".to_string()),
        };
        assert!(!format!("{config:?}").contains("cluster-secret"));

        let oss = OssBackendConfig {
            endpoint: "https://oss.example.com".into(),
            bucket: "bucket".into(),
            prefix: None,
            credential_process: None,
            access_key_id: Some("ak-id".into()),
            access_key_secret: Some("super-secret-key".into()),
            security_token: Some("sts-secret-token".into()),
            region: None,
            addressing_style: None,
            cache_max_size_gb: None,
            upload_concurrency: None,
        };
        let rendered = format!("{oss:?}");
        assert!(!rendered.contains("super-secret-key"));
        assert!(!rendered.contains("sts-secret-token"));
        assert!(rendered.contains("<redacted>"));
    }

    #[test]
    fn template_builder_defaults_and_validation() {
        let mut config = AppConfig::default();
        assert_eq!(config.template_build.builder_cpu_count, 16);
        assert_eq!(config.template_build.builder_memory_mb, 32768);
        assert_eq!(config.template_build.max_concurrent_builds, 4);
        assert_eq!(config.template_build.cache_size_mb, 65536);
        assert_eq!(
            config.template_build.builder_image,
            format!(
                "docker.io/moby/buildkit:{}",
                include_str!("../config/buildkit-version").trim()
            )
        );
        config.validate_template_builder().unwrap();
        config.template_build.max_concurrent_builds = 0;
        assert!(config.validate_template_builder().is_err());
        config.template_build.max_concurrent_builds = 1;
        config.validate_template_builder().unwrap();
        config.template_build.builder_cpu_count = 0;
        assert!(config.validate_template_builder().is_err());
        config.template_build.builder_cpu_count = 16;
        config.template_build.builder_memory_mb = 255;
        assert!(config.validate_template_builder().is_err());
        config.template_build.builder_memory_mb = i32::MAX as u32;
        config.validate_template_builder().unwrap();
        config.template_build.builder_memory_mb += 1;
        assert!(config.validate_template_builder().is_err());
        config.template_build.builder_memory_mb = 32768;
        config.volume.max_size_mb = 8192;
        config.validate().unwrap();
        config.template_build.cache_size_mb = 1023;
        assert!(config.validate_template_builder().is_err());
        config.template_build.cache_size_mb = 65536;
        config.template_build.builder_image = " ".into();
        assert!(config.validate_template_builder().is_err());
    }

    #[test]
    fn validate_bounds_memory_startup_precow() {
        let defaults = AppConfig::default();
        assert!(!defaults.memory_snapshot.startup_precow.enabled);
        defaults
            .validate()
            .expect("startup precow defaults are valid");

        let mut config = AppConfig::default();
        config.memory_snapshot.startup_precow.enabled = true;
        config.validate().expect("enabled startup precow is valid");

        config.memory_snapshot.startup_precow.profile_windows = 0;
        assert!(config.validate().is_err());

        let mut config = AppConfig::default();
        config.memory_snapshot.startup_precow.min_window_hits = 5;
        assert!(config.validate().is_err());

        let mut config = AppConfig::default();
        config.memory_snapshot.startup_precow.max_ranges = 0;
        assert!(config.validate().is_err());

        let mut config = AppConfig::default();
        config.memory_snapshot.startup_precow.max_ranges = 2048;
        assert!(config.validate().is_err());

        let mut config = AppConfig::default();
        config.memory_snapshot.startup_precow.max_attempts = 1;
        assert!(config.validate().is_err());

        let mut config = AppConfig::default();
        config.memory_snapshot.startup_precow.max_concurrent_applies = 0;
        assert!(config.validate().is_err());

        let mut config = AppConfig::default();
        config.memory_snapshot.startup_precow.apply_timeout_ms = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn validate_memory_snapshot_options_enforces_dirty_page_requirements() {
        let cases = [
            (VirtualizationMode::Kvm, false, None),
            (VirtualizationMode::Kvm, true, None),
            (
                VirtualizationMode::Pvm,
                true,
                Some("is disabled in PVM mode"),
            ),
        ];

        for (virtualization_mode, track_dirty_pages, expected_error) in cases {
            let config = AppConfig {
                virtualization_mode,
                memory_snapshot: MemorySnapshotConfig {
                    track_dirty_pages,
                    ..Default::default()
                },
                ..Default::default()
            };

            let result = config.validate_memory_snapshot_options();
            match expected_error {
                Some(expected_error) => {
                    let error = result.unwrap_err();
                    assert!(
                        error.to_string().contains(expected_error),
                        "expected error containing {expected_error:?}, got: {error}"
                    );
                }
                None => result.expect("supported memory snapshot options should be valid"),
            }
        }
    }

    #[test]
    fn validate_accepts_only_refill_sizes_that_overlaybd_accepts() {
        for refill_size in [0, 2048, 3 * 4096] {
            let mut config = AppConfig::default();
            config.image.cache.remote_blocks.refill_size = refill_size;
            let err = config.validate().unwrap_err();
            assert!(
                err.to_string()
                    .contains("image.cache.remote_blocks.refill_size"),
                "expected a refill_size error for {refill_size}, got: {err}"
            );
        }
        for refill_size in [4096, 262144, 4 * 1024 * 1024] {
            let mut config = AppConfig::default();
            config.image.cache.remote_blocks.refill_size = refill_size;
            config
                .validate()
                .unwrap_or_else(|err| panic!("refill_size {refill_size} must be valid: {err}"));
        }
    }

    #[test]
    fn validate_rejects_zero_memory_snapshot_download_concurrency() {
        let mut config = AppConfig::default();
        config.memory_snapshot.background_download.concurrency = 0;

        let err = config.validate().unwrap_err();
        assert!(
            err.to_string()
                .contains("memory_snapshot.background_download.concurrency must be > 0"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn validate_rejects_invalid_disk_rate_limit() {
        let cases = [
            (
                DiskRateLimitConfig {
                    enabled: true,
                    bandwidth_burst_bytes: 1024,
                    ..Default::default()
                },
                "bandwidth_burst_bytes is set but",
            ),
            (
                DiskRateLimitConfig {
                    enabled: true,
                    iops_burst: 500,
                    ..Default::default()
                },
                "iops_burst is set but",
            ),
            (
                DiskRateLimitConfig {
                    enabled: true,
                    bandwidth_bytes_per_sec: i64::MAX as u64 + 1,
                    ..Default::default()
                },
                "machine.disk_rate_limit.bandwidth_bytes_per_sec",
            ),
        ];

        for (disk_rate_limit, expected_error) in cases {
            let mut config = AppConfig::default();
            config.machine.disk_rate_limit = disk_rate_limit;

            let err = config.validate().unwrap_err();
            assert!(
                err.to_string().contains(expected_error),
                "expected error containing {expected_error:?}, got: {err}"
            );
        }
    }

    #[test]
    fn validate_skips_disabled_disk_rate_limit() {
        // A disabled section is ignored at runtime, so even internally
        // inconsistent or out-of-range values must not block startup.
        let mut config = AppConfig::default();
        config.machine.disk_rate_limit.enabled = false;
        config.machine.disk_rate_limit.bandwidth_bytes_per_sec = 0;
        config.machine.disk_rate_limit.bandwidth_burst_bytes = 1024;
        config.machine.disk_rate_limit.iops = u64::MAX;
        config
            .validate()
            .expect("disabled disk rate limit config is not validated");
    }

    #[test]
    fn validate_accepts_consistent_disk_rate_limit() {
        let mut config = AppConfig::default();
        config.machine.disk_rate_limit.enabled = true;
        config.machine.disk_rate_limit.bandwidth_bytes_per_sec = 104_857_600;
        config.machine.disk_rate_limit.bandwidth_burst_bytes = 10_485_760;
        config.machine.disk_rate_limit.iops = 3000;
        config.machine.disk_rate_limit.iops_burst = 500;
        config
            .validate()
            .expect("consistent disk rate limit config passes");
    }

    #[test]
    fn validate_rejects_invalid_volume_limits() {
        let mut config = AppConfig::default();
        config.volume.max_size_mb = 0;
        let error = config.validate().unwrap_err();
        assert!(error.to_string().contains("volume.max_size_mb"));

        let mut config = AppConfig::default();
        config.volume.max_volume_count = 0;
        let error = config.validate().unwrap_err();
        assert!(error.to_string().contains("volume.max_volume_count"));

        let mut config = AppConfig::default();
        config.volume.max_size_mb = u64::MAX;
        let error = config.validate().unwrap_err();
        assert!(error.to_string().contains("volume.max_size_mb"));

        let mut config = AppConfig::default();
        config.volume.max_volume_count = MAX_VOLUME_MOUNTS + 1;
        let error = config.validate().unwrap_err();
        assert!(error.to_string().contains("volume.max_volume_count"));
    }

    #[test]
    fn validate_rejects_colliding_overlaybd_global_config_paths() {
        let cases = [
            (
                "/tmp/shared-overlaybd-global.json",
                "/tmp/shared-overlaybd-global.json",
                "ublk.overlaybd.global_config_path",
                "memory_snapshot.overlaybd_global_config_path",
            ),
            (
                "/tmp/aenv/x/../global.json",
                "/tmp/aenv/global.json",
                "ublk.overlaybd.global_config_path",
                "memory_snapshot.overlaybd_global_config_path",
            ),
            (
                "/tmp/overlaybd/resize-overlaybd-global.json",
                "/var/lib/aenv/overlaybd/mem-overlaybd-global.json",
                "ublk.overlaybd.global_config_path",
                "derived resize",
            ),
            (
                "/tmp/overlaybd/overlaybd-global.json",
                "/tmp/overlaybd/convert-overlaybd-global.json",
                "memory_snapshot.overlaybd_global_config_path",
                "derived convert",
            ),
        ];

        for (runtime_path, memory_path, left_name, right_name) in cases {
            let mut config = AppConfig::default();
            config.ublk.overlaybd.global_config_path = runtime_path.into();
            config.memory_snapshot.overlaybd_global_config_path = memory_path.into();

            let err = config.validate().unwrap_err();
            let message = err.to_string();
            assert!(message.contains(left_name), "unexpected error: {err}");
            assert!(message.contains(right_name), "unexpected error: {err}");
            assert!(
                message.contains("must be different"),
                "unexpected error: {err}"
            );
        }
    }

    #[test]
    fn validate_bounds_memory_snapshot_background_download() {
        let mut config = AppConfig::default();
        config.memory_snapshot.background_download.concurrency = 17;
        assert!(config.validate().is_err());

        let mut config = AppConfig::default();
        config.memory_snapshot.background_download.block_size = 65 * 1024 * 1024;
        config.memory_snapshot.background_download.concurrency = 1;
        assert!(config.validate().is_err());

        let mut config = AppConfig::default();
        config.memory_snapshot.background_download.block_size = 64 * 1024 * 1024;
        config.memory_snapshot.background_download.concurrency = 8;
        assert!(config.validate().is_err());

        let mut config = AppConfig::default();
        config.memory_snapshot.background_download.block_size = 32 * 1024 * 1024;
        config.memory_snapshot.background_download.concurrency = 8;
        config.validate().expect("defaults-shaped config passes");

        let mut config = AppConfig::default();
        config.memory_snapshot.background_download.delay = -1;
        assert!(config.validate().is_err());

        let mut config = AppConfig::default();
        config.memory_snapshot.background_download.try_cnt = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn overlaybd_converter_cache_id_includes_configured_tool_version() {
        let config = AppConfig {
            overlaybd: Some(OverlaybdDependencyConfig {
                version: "test-version".to_string(),
                url: None,
                package_url: None,
            }),
            ..Default::default()
        };
        assert_eq!(
            config.resolved_overlaybd_oci_converter_id(),
            "overlaybd-oci:test-version:agentenv-cache-v1"
        );
    }

    #[test]
    fn resolve_path_joins_relative_paths_against_config_dir() -> Result<()> {
        let temp = tempdir()?;
        let config_dir = temp.path();
        let home_path = temp.path().join("home");

        assert_eq!(
            resolve_path(&home_path, config_dir, Path::new("bin/firecracker")),
            config_dir.join("bin/firecracker")
        );
        assert_eq!(
            resolve_path(&home_path, config_dir, Path::new("$AENV_HOME/image-cache")),
            home_path.join("image-cache")
        );

        Ok(())
    }

    #[test]
    fn normalize_paths_relative_to_config_dir() -> Result<()> {
        let temp = tempdir()?;
        let config_dir = temp.path().join("configs");
        let mut config = AppConfig {
            deps_path: "./env".into(),
            ..Default::default()
        };
        config.firecracker.binary_path = Some("./bin/firecracker".into());
        config.firecracker.work_dir = Some("./firecracker-work".into());
        config.firecracker.serial_dir = Some("./firecracker-serial".into());
        config.qemu.work_dir = Some("./qemu-work".into());
        config.qemu.serial_dir = Some("./qemu-serial".into());
        config.kernel.image_path = Some("./kernel/vmlinux.bin".into());
        config.tools.drive_path = Some("./tools.ext4".into());
        config.image.cache.root_dir = "./custom-image-cache".into();
        config.snapshot.local_root = "./custom-snapshots".into();
        config.backend.posix_fs = Some(PosixFsBackendConfig {
            snapshot_store: "./snapshot-store".into(),
        });
        config.p2p.store_dir = "./p2p-store".into();
        config.ublk.daemon_binary_path = Some("./bin/uvm-ublk-daemon".into());
        config.ublk.daemon_socket_path = "./run/uvm-ublk-daemon.sock".into();
        config.ublk.daemon_log_path = Some("./logs/uvm-ublk-daemon.log".into());
        config.ublk.overlaybd.global_config_path = "./overlaybd-global.json".into();
        config.memory_snapshot.overlaybd_global_config_path = "./mem-overlaybd-global.json".into();
        config.orchestrator.persisted_sandbox_store_path = "./custom-sandboxes".into();
        config.normalize(&config_dir)?;

        assert_eq!(config.deps_path, config_dir.join("env"));
        assert_eq!(
            config.firecracker.binary_path,
            Some(config_dir.join("bin/firecracker"))
        );
        assert_eq!(
            config.firecracker.work_dir,
            Some(config_dir.join("firecracker-work"))
        );
        assert_eq!(
            config.firecracker.serial_dir,
            Some(config_dir.join("firecracker-serial"))
        );
        assert_eq!(config.qemu.work_dir, Some(config_dir.join("qemu-work")));
        assert_eq!(config.qemu.serial_dir, Some(config_dir.join("qemu-serial")));
        assert_eq!(
            config.kernel.image_path,
            Some(config_dir.join("kernel/vmlinux.bin"))
        );
        assert_eq!(config.tools.drive_path, Some(config_dir.join("tools.ext4")));
        assert_eq!(
            config.image.cache.root_dir,
            config_dir.join("custom-image-cache")
        );
        assert_eq!(
            config.snapshot.local_root,
            config_dir.join("custom-snapshots")
        );
        assert_eq!(config.p2p.store_dir, config_dir.join("p2p-store"));
        assert_eq!(
            config.backend.posix_fs.as_ref().unwrap().snapshot_store,
            config_dir.join("snapshot-store")
        );
        assert_eq!(
            config.ublk.daemon_binary_path,
            Some(config_dir.join("bin/uvm-ublk-daemon"))
        );
        assert_eq!(
            config.ublk.daemon_socket_path,
            config_dir.join("run/uvm-ublk-daemon.sock")
        );
        assert_eq!(
            config.ublk.daemon_log_path,
            Some(config_dir.join("logs/uvm-ublk-daemon.log"))
        );
        assert_eq!(
            config.ublk.overlaybd.global_config_path,
            config_dir.join("overlaybd-global.json")
        );
        assert_eq!(
            config.memory_snapshot.overlaybd_global_config_path,
            config_dir.join("mem-overlaybd-global.json")
        );
        assert_eq!(
            config.orchestrator.persisted_sandbox_store_path,
            config_dir.join("custom-sandboxes")
        );

        Ok(())
    }

    #[test]
    fn managed_dependency_paths_remain_implicit_and_resolve_from_deps_path() -> Result<()> {
        let temp = tempdir()?;
        let config_dir = temp.path().join("configs");
        let mut config = AppConfig {
            deps_path: "./deps".into(),
            ..Default::default()
        };
        config.firecracker.version = Some("fc-test".to_string());
        config.kernel.version = Some("kernel-test".to_string());
        config.tools.version = Some("1.2.3-custom.1".to_string());

        config.normalize(&config_dir)?;

        let deps_path = config_dir.join("deps");
        assert_eq!(config.deps_path, deps_path);
        assert_eq!(config.firecracker.binary_path, None);
        assert_eq!(config.kernel.image_path, None);
        assert_eq!(config.tools.drive_path, None);
        assert_eq!(
            config.resolved_firecracker_binary_path(),
            deps_path.join("firecracker/fc-test/firecracker")
        );
        assert_eq!(
            config.resolved_kernel_image_path(),
            deps_path.join("kernel/kernel-test/vmlinux.bin")
        );
        assert_eq!(
            config.resolved_tools_drive_path()?,
            deps_path.join("tools/1.2.3-custom.1/tools.ext4")
        );
        assert!(config
            .resolved_tools_drive_path_for_version("../escape")
            .is_err());
        assert!(config
            .resolved_tools_drive_path_for_version("1.2.3+rebuilt")
            .is_err());

        Ok(())
    }

    #[test]
    fn qemu_dependency_paths_are_separate_and_overridable() -> Result<()> {
        let root = tempdir()?;
        let mut config = AppConfig {
            deps_path: root.path().join("deps"),
            ..Default::default()
        };
        let manifest = SetupDependencyManifest::get();
        assert_eq!(
            config.resolved_qemu_binary_path(),
            root.path()
                .join("deps/qemu")
                .join(&manifest.qemu.version)
                .join("bin/qemu-system-x86_64")
        );
        assert_eq!(
            config.resolved_qemu_kernel_image_path(),
            root.path()
                .join("deps/kernel")
                .join(&manifest.kernel.qemu.as_ref().unwrap().version)
                .join("vmlinux.bin")
        );
        // The Firecracker kernel override does not apply to QEMU.
        config.kernel.image_path = Some(root.path().join("fc-kernel"));
        assert_ne!(
            config.resolved_qemu_kernel_image_path(),
            config.resolved_kernel_image_path()
        );
        config.qemu.binary_path = Some("./qemu/bin/qemu-system-x86_64".into());
        config.qemu.kernel_image_path = Some("./q35-kernel".into());
        config.normalize(root.path())?;
        assert_eq!(
            config.resolved_qemu_binary_path(),
            root.path().join("qemu/bin/qemu-system-x86_64")
        );
        assert_eq!(
            config.resolved_qemu_kernel_image_path(),
            root.path().join("q35-kernel")
        );
        Ok(())
    }

    #[test]
    fn managed_dependency_paths_select_the_active_mode_versions() {
        let manifest = SetupDependencyManifest::get();
        let mut config = AppConfig {
            deps_path: PathBuf::from("/deps"),
            virtualization_mode: VirtualizationMode::Kvm,
            ..Default::default()
        };
        assert_eq!(
            config.resolved_firecracker_binary_path(),
            PathBuf::from("/deps/firecracker")
                .join(&manifest.firecracker.kvm.version)
                .join("firecracker")
        );
        assert_eq!(
            config.resolved_kernel_image_path(),
            PathBuf::from("/deps/kernel")
                .join(&manifest.kernel.kvm.version)
                .join("vmlinux.bin")
        );

        config.virtualization_mode = VirtualizationMode::Pvm;
        assert_eq!(
            config.resolved_firecracker_binary_path(),
            PathBuf::from("/deps/firecracker")
                .join(&manifest.firecracker.pvm.version)
                .join("firecracker")
        );
        assert_eq!(
            config.resolved_kernel_image_path(),
            PathBuf::from("/deps/kernel")
                .join(&manifest.kernel.pvm.version)
                .join("vmlinux.bin")
        );
    }

    #[test]
    fn home_relative_toml_values_derive_from_home_path() -> Result<()> {
        let temp = tempdir()?;
        let config_dir = temp.path().join("configs");
        let mut config = AppConfig {
            home_path: "./env".into(),
            runtime_path: "$AENV_HOME/run".into(),
            deps_path: "$AENV_HOME/deps".into(),
            ..Default::default()
        };
        config.ublk.daemon_socket_path = "$AENV_RUNTIME/ublk-daemon.sock".into();
        config.firecracker.serial_dir = Some("$AENV_HOME/logs/serial".into());
        config.image.cache.root_dir = "$AENV_HOME/image-cache".into();
        config.snapshot.local_root = "$AENV_HOME/snapshots".into();
        config.p2p.store_dir = "$AENV_HOME/p2p/store".into();
        config.ublk.overlaybd.global_config_path =
            "$AENV_HOME/overlaybd/overlaybd-global.json".into();
        config.memory_snapshot.overlaybd_global_config_path =
            "$AENV_HOME/overlaybd/mem-overlaybd-global.json".into();
        config.normalize(&config_dir)?;

        let home_path = config_dir.join("env");
        assert_eq!(config.runtime_path, home_path.join("run"));
        assert_eq!(
            config.ublk.daemon_socket_path,
            home_path.join("run/ublk-daemon.sock")
        );
        assert_eq!(
            config.firecracker.serial_dir,
            Some(home_path.join("logs/serial"))
        );
        assert_eq!(config.deps_path, home_path.join("deps"));
        assert_eq!(config.image.cache.root_dir, home_path.join("image-cache"));
        assert_eq!(config.snapshot.local_root, home_path.join("snapshots"));
        assert_eq!(config.p2p.store_dir, home_path.join("p2p").join("store"));
        assert_eq!(
            config.ublk.overlaybd.global_config_path,
            home_path.join("overlaybd").join("overlaybd-global.json")
        );
        assert_eq!(
            config.memory_snapshot.overlaybd_global_config_path,
            home_path
                .join("overlaybd")
                .join("mem-overlaybd-global.json")
        );

        Ok(())
    }

    #[test]
    fn compile_time_defaults_derive_from_home_path() -> Result<()> {
        let temp = tempdir()?;
        let config_dir = temp.path().join("configs");
        let mut config = AppConfig {
            home_path: "./env".into(),
            ..Default::default()
        };
        config.normalize(&config_dir)?;

        let home_path = config_dir.join("env");
        assert_eq!(config.runtime_path, PathBuf::from("/run/aenv"));
        assert_eq!(config.deps_path, home_path.join("deps"));
        assert_eq!(
            config.firecracker.work_dir,
            Some(home_path.join("firecracker-work"))
        );
        assert_eq!(
            config.firecracker.serial_dir,
            Some(home_path.join("logs/serial"))
        );
        assert_eq!(config.qemu.work_dir, Some(home_path.join("qemu-work")));
        assert_eq!(config.qemu.serial_dir, Some(home_path.join("logs/serial")));
        assert_eq!(config.image.cache.root_dir, home_path.join("image-cache"));
        assert_eq!(config.snapshot.local_root, home_path.join("snapshots"));
        assert_eq!(config.p2p.store_dir, home_path.join("p2p/store"));
        assert_eq!(
            config.ublk.overlaybd.global_config_path,
            home_path.join("overlaybd/overlaybd-global.json")
        );
        assert_eq!(
            config.memory_snapshot.overlaybd_global_config_path,
            home_path.join("overlaybd/mem-overlaybd-global.json")
        );
        assert_eq!(
            config.orchestrator.persisted_sandbox_store_path,
            home_path.join("sandboxes")
        );
        assert_eq!(
            config.backend.posix_fs.as_ref().unwrap().snapshot_store,
            home_path.join("snapshot-store")
        );
        assert_eq!(
            config.ublk.daemon_binary_path,
            Some(home_path.join("ublk/uvm-ublk-daemon"))
        );
        assert_eq!(
            config.ublk.daemon_socket_path,
            PathBuf::from("/run/aenv/ublk-daemon.sock")
        );
        assert_eq!(
            config.ublk.daemon_log_path,
            Some(home_path.join("logs/ublk-daemon.log"))
        );

        Ok(())
    }

    #[test]
    fn sandbox_proxy_domains_are_normalized() -> Result<()> {
        let mut config = SandboxProxyConfig {
            domains: vec![
                " Sandbox.Example.Invalid. ".to_string(),
                "sandbox.example.invalid".to_string(),
                "".to_string(),
                "old.example.invalid".to_string(),
            ],
        };
        config.normalize()?;

        assert_eq!(
            config.domains,
            vec!["sandbox.example.invalid", "old.example.invalid"]
        );

        Ok(())
    }

    #[test]
    fn sandbox_proxy_domains_reject_invalid_domain() {
        let mut config = SandboxProxyConfig {
            domains: vec!["not a domain".to_string()],
        };
        let err = config.normalize().unwrap_err();
        assert!(
            err.to_string()
                .contains("sandbox_proxy.domains contains invalid domain"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn cluster_normalize_trims_and_drops_blank_scheduler_endpoint() {
        let mut config = ClusterConfig {
            scheduler_endpoint: Some("  ".to_string()),
        };
        config.normalize();
        assert_eq!(config.scheduler_endpoint, None);

        let mut config = ClusterConfig {
            scheduler_endpoint: Some("  http://scheduler:9090  ".to_string()),
        };
        config.normalize();
        assert_eq!(
            config.scheduler_endpoint.as_deref(),
            Some("http://scheduler:9090")
        );
    }

    #[test]
    fn resolve_config_path_keeps_absolute_paths_unchanged() {
        let absolute = PathBuf::from("/tmp/agentenv-absolute");
        assert_eq!(
            resolve_path(Path::new("/ignored-home"), Path::new("/ignored"), &absolute),
            absolute
        );
    }

    #[test]
    fn validate_pool_config_rejects_invalid_values() {
        let config = AppConfig {
            pool: PoolTomlConfig {
                low_watermark: 64,
                high_watermark: 32,
                ..PoolTomlConfig::default()
            },
            ..AppConfig::default()
        };
        let err = config.validate_pool_config().unwrap_err();
        assert!(
            err.to_string().contains("low_watermark"),
            "unexpected error: {err}"
        );

        let config = AppConfig {
            pool: PoolTomlConfig {
                low_watermark: 64,
                high_watermark: 32,
                network: PoolComponentConfig {
                    maintenance_enabled: false,
                    ..PoolComponentConfig::default()
                },
                block: PoolComponentConfig {
                    enabled: false,
                    ..PoolComponentConfig::default()
                },
                firecracker: FirecrackerProcessPoolConfig {
                    enabled: false,
                    ..FirecrackerProcessPoolConfig::default()
                },
            },
            ..AppConfig::default()
        };
        assert!(config.validate_pool_config().is_ok());
    }

    #[test]
    fn firecracker_pool_fill_concurrency_rejects_zero() {
        let config = AppConfig {
            pool: PoolTomlConfig {
                firecracker: FirecrackerProcessPoolConfig {
                    enabled: true,
                    fill_concurrency: 0,
                    ..FirecrackerProcessPoolConfig::default()
                },
                ..PoolTomlConfig::default()
            },
            ..AppConfig::default()
        };

        let err = config.validate_pool_config().unwrap_err();
        assert!(
            err.to_string().contains("fill_concurrency"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn validate_rejects_zero_overlaybd_resize_timeout() {
        let mut config = AppConfig::default();
        config.ublk.overlaybd.resize_timeout_secs = 0;
        let err = config.validate().unwrap_err();
        assert!(
            err.to_string().contains("resize_timeout_secs must be > 0"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn validate_checks_qpl_publish_compression_against_build() {
        let mut config = AppConfig::default();
        assert_eq!(config.snapshot.publish_compression.workers, 4);
        config.snapshot.publish_compression.algorithm = OverlaybdCompressionAlgorithm::Qpl;
        let result = config.validate();
        if cfg!(all(feature = "qpl", target_arch = "x86_64")) {
            result.expect("qpl builds accept algorithm = qpl");
        } else {
            let err = result.unwrap_err();
            assert!(
                err.to_string().contains("`qpl` feature"),
                "unexpected error: {err}"
            );
        }

        // A disabled section is never used, so it must not block startup.
        config.snapshot.publish_compression.enabled = false;
        config
            .validate()
            .expect("disabled publish compression is not validated");

        config.snapshot.publish_compression.enabled = true;
        config.snapshot.repository_backend = SnapshotRepositoryBackendKind::PosixFs;
        assert!(!config.effective_snapshot_publish_compression().enabled);
        config.snapshot.repository_backend = SnapshotRepositoryBackendKind::Oss;
        assert!(config.effective_snapshot_publish_compression().enabled);
    }

    #[test]
    fn validate_rejects_out_of_range_qpl_job_pool_sizes() {
        let mut config = AppConfig::default();
        config.qpl.server_job_pool_size = 0;
        assert!(config.validate().is_err());

        config.qpl.server_job_pool_size = 256;
        config.qpl.ublk_daemon_job_pool_size = QplConfig::MAX_JOB_POOL_SIZE + 1;
        let err = config.validate().unwrap_err();
        assert!(
            err.to_string().contains("qpl.ublk_daemon_job_pool_size"),
            "unexpected error: {err}"
        );
    }
}

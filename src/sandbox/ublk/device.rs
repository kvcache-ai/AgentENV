use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use dashmap::DashMap;
use storage_util::{abort_on_drop, fatal_exit};
use tokio::sync::{Notify, OnceCell};
use tracing::{debug, info, warn};
use uvm_ublk_daemon::protocol::PackRecordingState;
use uvm_ublk_daemon::{
    CreateOverlaybdRuntimeDeviceRequest, RestackSnapshotTerminalFailure, SnapshotDeviceResult,
    UblkDaemonClient, UblkDaemonSpawnConfig,
};

use super::overlaybd::OverlaybdRuntimeHandle;
use crate::layer::LayerChain;
use crate::prometheus::MetricGuard;
use crate::sandbox::SandboxCaptureError;
use crate::snapshot::SnapshotHandle;

const UBLK_OPERATION_DURATION: &str = "agentenv_ublk_operation_duration_seconds";

/// Window and guard parameters for one startup pack recording, derived from
/// `[snapshot.memory_startup_pack]` by the recording orchestration.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PackRecordingWindow {
    pub max_pages: u32,
    pub min_window_ms: u64,
    pub quiet_ms: u64,
    pub max_window_ms: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct UblkCreateSpec {
    pub(crate) image_config: PathBuf,
    pub(crate) global_config: PathBuf,
    pub(crate) read_only_upper: bool,
}

/// Configuration for spawning the `uvm-ublk-daemon` process.
pub type UblkDaemonConfig = UblkDaemonSpawnConfig;

/// Resolve daemon configuration from the application config.
///
/// Returns `Err` if the daemon binary cannot be found (fail-fast).
fn daemon_spawn_config_from_app_config(config: &crate::cfg::AppConfig) -> Result<UblkDaemonConfig> {
    let ublk = &config.ublk;
    let binary_path = ublk.daemon_binary_path.clone().ok_or_else(|| {
        anyhow!(
            "ublk daemon binary not found; \
             set ublk.daemon_binary_path in config"
        )
    })?;

    Ok(UblkDaemonSpawnConfig {
        binary_path,
        socket_path: ublk.daemon_socket_path.clone(),
        global_config: ublk.overlaybd.global_config_path.clone(),
        resize_global_config: config.resolved_overlaybd_resize_global_config_path(),
        app_config: crate::cfg::ConfigManager::global()
            .config_path()
            .map(PathBuf::from),
        log_file: ublk.daemon_log_path.clone(),
        metrics_listen_addr: ublk.daemon_metrics_listen_addr.clone(),
        pool_config: config.block_pool_config(),
        p2p_publish_url: None,
        recovery_enabled: ublk.recovery_enabled,
        qpl_job_pool_size: Some(config.qpl.ublk_daemon_job_pool_size),
        qpl_direct_decompress: Some(config.qpl.direct_decompress),
    })
}

/// Idle retention settings for shared read-only memory ublk devices.
#[derive(Clone, Copy, Debug)]
struct SharedMemIdleSettings {
    enabled: bool,
    capacity: usize,
    ttl: Duration,
}

impl SharedMemIdleSettings {
    fn disabled() -> Self {
        Self {
            enabled: false,
            capacity: 0,
            ttl: Duration::ZERO,
        }
    }

    fn from_app_config(config: &crate::cfg::AppConfig) -> Self {
        let idle = &config.memory_snapshot.shared_idle_device;
        Self {
            enabled: idle.enabled,
            capacity: idle.capacity,
            ttl: Duration::from_secs(idle.ttl_secs),
        }
    }
}

/// Global ublk device manager.
///
/// Wraps the daemon client for device lifecycle management. Device IDs are
/// assigned by the kernel and returned by the daemon.
///
/// Also maintains a pool of shared read-only ublk devices keyed by canonical
/// `image_config` path. Multiple sandboxes using the same memory snapshot
/// image share a single read-only ublk device (and thus the same page cache).
///
/// Initialized once via [`init_global`] (which spawns the daemon if
/// configured). Accessed everywhere else via [`global`].
pub struct UblkDeviceManager {
    client: Option<Arc<UblkDaemonClient>>,
    pool_enabled: bool,
    /// Pool of shared read-only ublk devices, keyed by canonical image config path and upper access.
    /// Values are `Weak` references: when the last `SharedReadOnlyDevice` handle is
    /// dropped, the device is deleted asynchronously and the entry becomes stale.
    shared_readonly_devices: DashMap<(PathBuf, bool), Weak<SharedReadOnlyDeviceInner>>,
    /// Per-image notifications for asynchronous shared-memory releases. A new
    /// acquire for the same image waits until the previous last-handle release
    /// has completed so the daemon does not reuse stale opened image state.
    shared_readonly_releases: DashMap<(PathBuf, bool), Arc<Notify>>,
    recent_tools_device: std::sync::Mutex<Option<SharedReadOnlyDevice>>,
    shared_mem_idle_cfg: SharedMemIdleSettings,
    shared_mem_idle_sweeper_started: AtomicBool,
    idle_shared_mem_devices: std::sync::Mutex<IdleLruMap<(PathBuf, bool), SharedReadOnlyDevice>>,
}

static GLOBAL_MANAGER: OnceCell<UblkDeviceManager> = OnceCell::const_new();

impl UblkDeviceManager {
    #[cfg(test)]
    fn new(client: Option<Arc<UblkDaemonClient>>, pool_enabled: bool) -> Self {
        Self::new_with_idle(client, pool_enabled, SharedMemIdleSettings::disabled())
    }

    fn new_with_idle(
        client: Option<Arc<UblkDaemonClient>>,
        pool_enabled: bool,
        shared_mem_idle_cfg: SharedMemIdleSettings,
    ) -> Self {
        Self {
            client,
            pool_enabled,
            shared_readonly_devices: DashMap::new(),
            shared_readonly_releases: DashMap::new(),
            recent_tools_device: std::sync::Mutex::new(None),
            shared_mem_idle_cfg,
            shared_mem_idle_sweeper_started: AtomicBool::new(false),
            idle_shared_mem_devices: std::sync::Mutex::new(IdleLruMap::new()),
        }
    }

    /// Initialize the global device manager.
    ///
    /// If `config` is `Some`, spawns the `uvm-ublk-daemon` process and
    /// creates a client. If `config` is `None`, the manager has no daemon
    /// client (device operations will fail with a clear error).
    ///
    /// Safe to call multiple times — only the first call takes effect.
    pub async fn init_global(config: Option<UblkDaemonConfig>) -> Result<()> {
        Self::init_global_with_idle(config, SharedMemIdleSettings::disabled()).await
    }

    async fn init_global_with_idle(
        config: Option<UblkDaemonConfig>,
        shared_mem_idle: SharedMemIdleSettings,
    ) -> Result<()> {
        let manager = GLOBAL_MANAGER
            .get_or_try_init(|| async {
                let (client, pool_enabled) = match config {
                    Some(cfg) => {
                        let pool_enabled = cfg.pool_config.is_some();
                        let client = UblkDaemonClient::new(cfg).await?;
                        (Some(client), pool_enabled)
                    }
                    None => (None, false),
                };
                Ok::<_, anyhow::Error>(Self::new_with_idle(client, pool_enabled, shared_mem_idle))
            })
            .await?;
        manager.start_shared_mem_idle_sweeper();
        Ok(())
    }

    /// Convenience: resolve daemon config from [`AppConfig`] and initialize.
    ///
    /// Returns an error if the daemon binary cannot be found.
    pub async fn init_global_from_config(config: &crate::cfg::AppConfig) -> Result<()> {
        Self::init_global_with_idle(
            Some(daemon_spawn_config_from_app_config(config)?),
            SharedMemIdleSettings::from_app_config(config),
        )
        .await
    }

    /// Convenience: resolve daemon config and pass a P2P publish endpoint to the daemon.
    pub async fn init_global_from_config_with_p2p_publish_url(
        config: &crate::cfg::AppConfig,
        p2p_publish_url: Option<&str>,
    ) -> Result<()> {
        let mut daemon_config = daemon_spawn_config_from_app_config(config)?;
        daemon_config.p2p_publish_url = p2p_publish_url.map(|s| s.to_string());
        Self::init_global_with_idle(
            Some(daemon_config),
            SharedMemIdleSettings::from_app_config(config),
        )
        .await
    }

    /// Get the global manager if it has been initialized.
    pub fn try_global() -> Option<&'static Self> {
        GLOBAL_MANAGER.get()
    }

    /// Get the global manager instance.
    ///
    /// Panics if [`init_global`] has not been called.
    pub fn global() -> &'static Self {
        GLOBAL_MANAGER
            .get()
            .expect("UblkDeviceManager::init_global() must be called before global()")
    }

    /// Returns `true` if the ublk daemon client was successfully spawned.
    pub fn is_available(&self) -> bool {
        self.client.is_some()
    }

    fn require_client(&self) -> Result<&Arc<UblkDaemonClient>> {
        self.client
            .as_ref()
            .context("ublk daemon client is unavailable")
    }

    /// Release downloads registered by source probing or by the runtime open.
    /// Failure leaves the existing fallback timeout in effect.
    pub(crate) async fn notify_sandbox_ready(&self, device_keys: &[&Path]) {
        let Ok(client) = self.require_client() else {
            return;
        };
        let mut notified = Vec::with_capacity(device_keys.len());
        for device_key in device_keys {
            let key =
                std::fs::canonicalize(device_key).unwrap_or_else(|_| device_key.to_path_buf());
            if notified.contains(&key) {
                continue;
            }
            if let Err(error) = client.notify_sandbox_ready(&key.to_string_lossy()).await {
                tracing::warn!(
                    %error,
                    device_key = %key.display(),
                    "failed to notify daemon of sandbox readiness; downloads start after fallback timeout"
                );
            }
            notified.push(key);
        }
    }

    // ── Device lifecycle ────────────────────────────────────────────────

    /// Release a ublk device back to the warm pool (if enabled) or delete it.
    pub(crate) async fn release_device(&self, device: &UblkDevice) -> Result<()> {
        let client = self.require_client()?;
        let dev_id = device.dev_id;
        debug!(dev_id, "releasing ublk device");

        if !self.pool_enabled {
            return self.delete_device(device).await;
        }

        let mut metric = MetricGuard::operation(UBLK_OPERATION_DURATION, "release");
        let result = client
            .release_overlaybd(dev_id)
            .await
            .context("release overlaybd device via daemon");
        metric.finish(&result);
        result?;

        debug!(dev_id, "ublk device released");
        Ok(())
    }

    /// Create a raw overlaybd device via the daemon.
    ///
    /// Used for shared memory and reopening paused runtimes when the pool
    /// is disabled. New runtimes use [`Self::create_overlaybd_runtime_device`].
    async fn create_raw_overlaybd_device(&self, spec: &UblkCreateSpec) -> Result<UblkDevice> {
        let client = self.require_client()?;

        debug!(?spec, "creating ublk device via daemon");

        let mut metric = MetricGuard::operation(UBLK_OPERATION_DURATION, "create_raw_overlaybd");
        let created = client
            .create_overlaybd_with_upper_access(
                &spec.image_config,
                &spec.global_config,
                spec.read_only_upper,
            )
            .await
            .context("create overlaybd device via daemon");
        metric.finish(&created);

        let (dev_id, device_path) = created?;

        debug!(dev_id, path = %device_path.display(), "ublk device ready");

        Ok(UblkDevice {
            dev_id,
            device_path,
        })
    }

    /// Create a dedicated (non-shared, non-pooled) overlaybd memory device for
    /// a startup-pack recording VM. The device is created directly via the
    /// daemon and is NOT registered in the shared-memory maps, so no other
    /// sandbox can share it (sharing the block-device page cache would hide
    /// first-touch reads from the recorder). It must always be released with
    /// [`Self::delete_device`], never `release_device` — `release_device`
    /// would return a non-pool device to the warm pool when pooling is
    /// globally enabled.
    pub(crate) async fn create_dedicated_mem_device(
        &self,
        spec: &UblkCreateSpec,
    ) -> Result<UblkDevice> {
        self.create_raw_overlaybd_device(spec).await
    }

    /// Arm a startup-pack first-touch recorder on a memory device.
    pub(crate) async fn start_pack_recording(
        &self,
        dev_id: u32,
        output: &Path,
        window: PackRecordingWindow,
    ) -> Result<()> {
        let client = self.require_client()?;
        client
            .start_pack_recording(
                dev_id,
                output,
                window.max_pages,
                window.min_window_ms,
                window.quiet_ms,
                window.max_window_ms,
            )
            .await
    }

    /// Poll the state of the pack recording running on `dev_id`.
    pub(crate) async fn pack_recording_status(&self, dev_id: u32) -> Result<PackRecordingState> {
        let client = self.require_client()?;
        client.pack_recording_status(dev_id).await
    }

    /// Abort the pack recording on `dev_id` (idempotent).
    pub(crate) async fn abort_pack_recording(&self, dev_id: u32) -> Result<()> {
        let client = self.require_client()?;
        client.abort_pack_recording(dev_id).await
    }

    /// Best-effort: ask the daemon to prefetch a v4 startup manifest for
    /// the memory image. Never fails the resume: registration problems are
    /// logged and swallowed here (the daemon logs execution failures).
    pub(crate) async fn prefetch_startup_pack(
        &self,
        image_config: &Path,
        global_config: &Path,
        pack: &crate::snapshot::ResolvedStartupPack,
    ) {
        let timeout_secs = crate::cfg::ConfigManager::global_config()
            .snapshot
            .memory_startup_pack
            .consume_timeout_secs;
        let crate::snapshot::ResolvedStartupPackSource::OssUrl(url) = &pack.source else {
            return;
        };
        let result = async {
            let client = self.require_client()?;
            client
                .prefetch_startup_pack(
                    image_config,
                    global_config,
                    url,
                    pack.pack_size,
                    &pack.index_sha256,
                    pack.mem_virtual_size,
                    timeout_secs,
                )
                .await
        }
        .await;
        if let Err(error) = result {
            tracing::warn!(
                %error,
                image_config = %image_config.display(),
                "startup pack prefetch registration failed (best-effort)"
            );
        }
    }

    /// Reopen storage already owned by this sandbox; no new upper or directory.
    pub(crate) async fn open_overlaybd_runtime(
        &self,
        image_config: &Path,
        global_config: &Path,
        virtual_size: u64,
        layers: LayerChain,
    ) -> Result<OverlaybdRuntimeHandle> {
        let device = if self.pool_enabled {
            let (dev_id, device_path, _) = self
                .require_client()?
                .acquire_overlaybd(
                    image_config,
                    global_config,
                    Some(virtual_size),
                    uvm_ublk_daemon::AccessMode::Exclusive,
                )
                .await?;
            UblkDevice {
                dev_id,
                device_path,
            }
        } else {
            self.create_raw_overlaybd_device(&UblkCreateSpec {
                image_config: image_config.to_path_buf(),
                global_config: global_config.to_path_buf(),
                read_only_upper: false,
            })
            .await?
        };
        Ok(OverlaybdRuntimeHandle {
            device,
            image_config_path: image_config.to_path_buf(),
            actual_virtual_size: virtual_size,
            layers,
        })
    }

    pub(crate) async fn create_overlaybd_runtime_device(
        &self,
        request: CreateOverlaybdRuntimeDeviceRequest<'_>,
        mut layers: LayerChain,
    ) -> Result<OverlaybdRuntimeHandle> {
        let client = self.require_client()?;
        let mut metric =
            MetricGuard::operation(UBLK_OPERATION_DURATION, "create_runtime_overlaybd");
        let created = client
            .create_overlaybd_runtime_device(request)
            .await
            .context("create overlaybd runtime device via daemon");
        metric.finish(&created);
        let created = created?;

        let device = UblkDevice {
            dev_id: created.dev_id,
            device_path: created.device_path,
        };
        if created.lower_files.len() != layers.layers.len() {
            self.release_device(&device).await?;
            anyhow::bail!("runtime lower count differs from source chain");
        }
        for (layer, path) in layers.layers.iter_mut().zip(created.lower_files) {
            if let Some(path) = path {
                layer.relocate_file(path);
            }
        }
        Ok(OverlaybdRuntimeHandle {
            device,
            image_config_path: created.runtime_image_config_path,
            actual_virtual_size: created.actual_virtual_size,
            layers,
        })
    }

    /// Delete a ublk device via the daemon.
    ///
    /// This is also the release path for dedicated (non-pooled) memory
    /// devices created with [`Self::create_dedicated_mem_device`]: those must
    /// never go through `release_device`, which returns devices to the warm
    /// pool when pooling is globally enabled.
    pub(crate) async fn delete_device(&self, device: &UblkDevice) -> Result<()> {
        let client = self.require_client()?;
        let dev_id = device.dev_id;
        debug!(dev_id, "deleting ublk device via daemon");

        let mut metric = MetricGuard::operation(UBLK_OPERATION_DURATION, "delete");
        let result = client.delete(dev_id).await;
        metric.finish(&result);
        if let Err(e) = result {
            warn!(dev_id, error = %e, "ublk daemon delete failed");
            return Err(e);
        }

        debug!(dev_id, "ublk device deleted");
        Ok(())
    }

    /// Merge immutable layers through the daemon's existing readers and cache.
    pub(crate) async fn compact_layers(
        &self,
        image: &overlaybd::config::ImageConfig,
        global_config: &Path,
        output_path: &Path,
        output: overlaybd::config::OverlaybdCompactOutput,
        compute_digest: bool,
    ) -> Result<overlaybd::layer::LayerFile> {
        self.require_client()?
            .compact_layers(image, global_config, output_path, output, compute_digest)
            .await
    }

    /// Request a restack-style snapshot of an overlaybd device's upper layer.
    pub(crate) async fn snapshot_device(
        &self,
        device: &UblkDevice,
        compact_from: Option<usize>,
        kind: &'static str,
        compute_compaction_digest: bool,
    ) -> Result<SnapshotDeviceResult> {
        let client = self.require_client()?;
        debug!(
            dev_id = device.dev_id,
            "requesting overlaybd device snapshot"
        );
        let mut metric = MetricGuard::operation(UBLK_OPERATION_DURATION, "restack_snapshot");
        let result = client
            .snapshot_device(device.dev_id, compact_from, compute_compaction_digest)
            .await;
        metric.finish(&result);
        match result {
            Ok(result) => {
                record_restack_usage_stats(device.dev_id, kind, &result);
                let descriptor = result
                    .restack
                    .as_ref()
                    .and_then(|r| r.sealed_upper.descriptor.as_ref());
                debug!(
                    dev_id = device.dev_id,
                    digest = descriptor.map(|d| d.digest.as_str()),
                    size = descriptor.map(|d| d.size),
                    "overlaybd device snapshot completed"
                );
                Ok(result)
            }
            Err(err) if err.is::<RestackSnapshotTerminalFailure>() => {
                Err(SandboxCaptureError::terminal(err).into())
            }
            Err(err) => {
                Err(err).with_context(|| format!("snapshot overlaybd device {}", device.dev_id))
            }
        }
    }

    /// Flush a live OverlayBD image before preserving its mutable upper.
    pub(crate) async fn flush_for_checkpoint(&self, device: &UblkDevice) -> Result<()> {
        let client = self.require_client()?;
        let dev_id = device.dev_id;
        let mut metric = MetricGuard::operation(UBLK_OPERATION_DURATION, "flush_checkpoint");
        let result = client.flush_for_checkpoint(dev_id).await;
        metric.finish(&result);
        result.with_context(|| format!("flush overlaybd device {dev_id} for checkpoint"))
    }

    pub async fn check_health() -> Result<()> {
        GLOBAL_MANAGER
            .get()
            .context("ublk manager is not initialized")?
            .require_client()?
            .get_features()
            .await
            .map(|_| ())
    }

    /// Gracefully shut down the daemon process.
    pub async fn shutdown_daemon(&self) -> Result<()> {
        let recent = self.recent_tools_device.lock().unwrap().take();
        if let Some(device) = recent {
            if let Err(error) = device.release_now().await {
                warn!(error = %error, "failed to release cached tools device during shutdown");
            }
        }
        let idle_devices: Vec<SharedReadOnlyDevice> = {
            let mut cache = self.idle_shared_mem_devices.lock().unwrap();
            let drained = cache.drain();
            drop(cache);
            metrics::gauge!("agentenv_ublk_shared_mem_idle_entries").set(0.0);
            drained
        };
        for device in idle_devices {
            if let Err(error) = device.release_now().await {
                warn!(error = %error, "failed to release idle shared memory device during shutdown");
            }
        }
        if let Some(client) = &self.client {
            client.shutdown().await?;
        }
        Ok(())
    }

    // ── Shared memory device pool ───────────────────────────────────────

    /// Get or create a shared, reference-counted memory ublk device.
    ///
    /// Shared devices are read-only overlaybd devices that can be
    /// used by multiple sandboxes simultaneously. When multiple sandboxes
    /// boot from the same snapshot template, they share a single ublk
    /// device (and thus the same Linux page cache).
    ///
    /// Released devices are kept in the bounded idle cache (when enabled) so
    /// their page cache survives between resumes; otherwise the device is
    /// deleted when the last [`SharedReadOnlyDevice`] handle is dropped.
    pub(crate) async fn get_or_create_shared_mem(
        &self,
        spec: &UblkCreateSpec,
        virtual_size: u64,
        source_snapshot: Option<Arc<SnapshotHandle>>,
    ) -> Result<SharedReadOnlyDevice> {
        self.get_or_create_shared_readonly(spec, Some(virtual_size), source_snapshot, true)
            .await
    }

    pub(crate) async fn get_or_create_shared_tools(
        &self,
        spec: &UblkCreateSpec,
    ) -> Result<SharedReadOnlyDevice> {
        // Tools capacity comes from the published block image. The retained
        // device is created once per release and reused across launches.
        let device = self
            .get_or_create_shared_readonly(spec, None, None, false)
            .await?;
        // Retain one idle tools image; active sandboxes retain any other versions.
        self.recent_tools_device
            .lock()
            .unwrap()
            .replace(device.clone());
        Ok(device)
    }

    fn start_shared_mem_idle_sweeper(&'static self) {
        let cfg = self.shared_mem_idle_cfg;
        if !cfg.enabled || cfg.capacity == 0 {
            return;
        }
        if self
            .shared_mem_idle_sweeper_started
            .swap(true, Ordering::AcqRel)
        {
            return;
        }
        let interval_secs = (cfg.ttl.as_secs() / 2).clamp(10, 60);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(interval_secs));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                interval.tick().await;
                self.sweep_idle_shared_mem();
            }
        });
    }

    fn sweep_idle_shared_mem(&self) {
        let cfg = self.shared_mem_idle_cfg;
        let (count, len) = {
            let mut cache = self.idle_shared_mem_devices.lock().unwrap();
            let evicted = cache.evict_expired(Instant::now(), cfg.ttl);
            let count = evicted.len();
            // Drop under the idle lock so release barriers are registered before
            // concurrent lookups can observe an empty idle cache and Weak map.
            drop(evicted);
            (count, cache.len())
        };
        metrics::gauge!("agentenv_ublk_shared_mem_idle_entries").set(len as f64);
        if count > 0 {
            metrics::counter!("agentenv_ublk_shared_mem_idle_events_total", "event" => "evict_ttl")
                .increment(count as u64);
            debug!(count, "released expired idle shared memory ublk devices");
        }
    }

    /// Release idle retained shared memory devices belonging to a deleted
    /// snapshot (matching its snapshot handle ID or artifact path component).
    pub fn evict_idle_shared_mem_for_snapshot(&self, snapshot_id: &str) {
        let target = std::ffi::OsStr::new(snapshot_id);
        let (count, len) = {
            let mut cache = self.idle_shared_mem_devices.lock().unwrap();
            let removed = cache.remove_matching(|key, device| {
                key.0.components().any(|c| c.as_os_str() == target)
                    || device.inner.source_snapshot_id.lock().unwrap().as_deref()
                        == Some(snapshot_id)
            });
            let count = removed.len();
            drop(removed);
            (count, cache.len())
        };
        metrics::gauge!("agentenv_ublk_shared_mem_idle_entries").set(len as f64);
        if count > 0 {
            metrics::counter!("agentenv_ublk_shared_mem_idle_events_total", "event" => "evict_delete")
                .increment(count as u64);
            info!(
                snapshot_id,
                count, "evicted idle shared memory ublk devices for deleted snapshot"
            );
        }
    }

    async fn get_or_create_shared_readonly(
        &self,
        spec: &UblkCreateSpec,
        virtual_size: Option<u64>,
        source_snapshot: Option<Arc<SnapshotHandle>>,
        idle_cacheable: bool,
    ) -> Result<SharedReadOnlyDevice> {
        let UblkCreateSpec {
            image_config,
            global_config,
            read_only_upper,
        } = spec;

        // The memory backend configuration is fixed for this process.
        let key = (
            std::fs::canonicalize(image_config).unwrap_or_else(|_| image_config.clone()),
            *read_only_upper,
        );
        loop {
            // If the previous last handle is still releasing the daemon-side
            // shared device, wait before acquiring the same key again.
            if let Some(notify) = self
                .shared_readonly_releases
                .get(&key)
                .map(|entry| Arc::clone(entry.value()))
            {
                let notified = notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self
                    .shared_readonly_releases
                    .get(&key)
                    .is_some_and(|current| Arc::ptr_eq(current.value(), &notify))
                {
                    notified.await;
                }
                continue;
            }

            // Hold the idle cache lock across idle checkout and active Weak
            // lookup so parked devices are never simultaneously upgraded from
            // the active map. Lock order is always idle cache -> pool DashMap.
            let current_fp = if idle_cacheable {
                image_file_fingerprint(&key.0)
            } else {
                None
            };
            let (acquired, expired_count, mismatch_count, idle_len) = {
                let mut cache = self.idle_shared_mem_devices.lock().unwrap();
                let mut expired = Vec::new();
                let mut fp_mismatch: Option<SharedReadOnlyDevice> = None;
                let mut acquired: Option<(SharedReadOnlyDevice, bool)> = None;
                if idle_cacheable {
                    if let Some(parked) = cache.take(
                        &key,
                        Instant::now(),
                        self.shared_mem_idle_cfg.ttl,
                        &mut expired,
                    ) {
                        if !parked.inner.released.load(Ordering::Acquire)
                            && current_fp.is_some()
                            && parked.inner.image_fingerprint == current_fp
                        {
                            let snapshot_id = source_snapshot
                                .as_ref()
                                .map(|handle| handle.id().to_string());
                            *parked.inner.source_snapshot.lock().unwrap() = source_snapshot.clone();
                            *parked.inner.source_snapshot_id.lock().unwrap() = snapshot_id;
                            self.shared_readonly_devices
                                .insert(key.clone(), Arc::downgrade(&parked.inner));
                            acquired = Some((parked, true));
                        } else {
                            fp_mismatch = Some(parked);
                        }
                    }
                }
                if acquired.is_none() && expired.is_empty() && fp_mismatch.is_none() {
                    if let Some(weak) = self.shared_readonly_devices.get(&key) {
                        if let Some(strong) = weak
                            .upgrade()
                            .filter(|inner| !inner.released.load(Ordering::Acquire))
                        {
                            acquired = Some((SharedReadOnlyDevice { inner: strong }, false));
                        }
                    }
                }
                // Drop rejected handles while still holding the idle lock so each
                // inner's Drop registers its release barrier before a competing
                // lookup can observe an empty idle cache and empty Weak map.
                let expired_count = expired.len();
                let mismatch_count = usize::from(fp_mismatch.is_some());
                drop(fp_mismatch);
                drop(expired);
                (acquired, expired_count, mismatch_count, cache.len())
            };

            metrics::gauge!("agentenv_ublk_shared_mem_idle_entries").set(idle_len as f64);
            if let Some((device, from_idle)) = acquired {
                if from_idle {
                    metrics::counter!("agentenv_ublk_shared_mem_idle_events_total", "event" => "reuse")
                        .increment(1);
                }
                debug!(
                    key = %key.0.display(),
                    read_only_upper = key.1,
                    dev_id = device.inner.device.dev_id,
                    from_idle,
                    "reusing shared read-only ublk device"
                );
                return Ok(device);
            }
            if expired_count > 0 || mismatch_count > 0 {
                metrics::counter!("agentenv_ublk_shared_mem_idle_events_total", "event" => "evict_fingerprint")
                    .increment(mismatch_count as u64);
                metrics::counter!("agentenv_ublk_shared_mem_idle_events_total", "event" => "evict_ttl")
                    .increment(expired_count as u64);
                info!(
                    key = %key.0.display(),
                    expired_count, mismatch_count,
                    "idle shared memory ublk device expired or image config fingerprint changed, recreating device"
                );
                continue;
            }
            if self.shared_readonly_releases.contains_key(&key) {
                continue;
            }
            break;
        }

        let (device, opened_image_config_path) = if self.pool_enabled {
            let client = self.require_client()?;
            let mut metric =
                MetricGuard::operation(UBLK_OPERATION_DURATION, "acquire_shared_memory");
            let acquired = client
                .acquire_overlaybd_with_upper_access(
                    image_config,
                    global_config,
                    virtual_size,
                    uvm_ublk_daemon::AccessMode::Shared,
                    *read_only_upper,
                )
                .await
                .context("acquire shared read-only ublk device");
            metric.finish(&acquired);
            let (dev_id, device_path, opened_config) = acquired?;

            (
                UblkDevice {
                    dev_id,
                    device_path,
                },
                opened_config,
            )
        } else {
            (
                self.create_raw_overlaybd_device(spec)
                    .await
                    .context("create shared memory ublk device")?,
                image_config.clone(),
            )
        };

        let cache_fd = match File::open(&device.device_path) {
            Ok(file) => file,
            Err(error) => {
                let source = abort_on_drop(source_snapshot, "shared memory release was cancelled");
                self.release_device(&device).await.unwrap_or_else(|error| {
                    fatal_exit(&format!("release shared memory: {error:#}"))
                });
                drop(source.complete());
                return Err(error).context("keep shared read-only device open");
            }
        };
        debug!(
            key = %key.0.display(),
            read_only_upper = key.1,
            dev_id = device.dev_id,
            path = %device.device_path.display(),
            "created or acquired shared read-only ublk device"
        );

        let source_snapshot_id = source_snapshot
            .as_ref()
            .map(|source| source.id().to_string());
        let inner = Arc::new(SharedReadOnlyDeviceInner {
            device,
            image_config_key: key.clone(),
            opened_image_config_path,
            source_snapshot: std::sync::Mutex::new(source_snapshot),
            source_snapshot_id: std::sync::Mutex::new(source_snapshot_id),
            released: AtomicBool::new(false),
            pending_release_notify: std::sync::Mutex::new(None),
            idle_cacheable,
            image_fingerprint: image_file_fingerprint(&key.0),
            cache_fd: std::sync::Mutex::new(Some(cache_fd)),
        });

        // Use the entry API to avoid overwriting a live Weak inserted by a
        // concurrent caller that won the race. Take the idle lock so this
        // Weak upgrade/insert cannot interleave with idle checkout or parking.
        {
            let _idle_guard = self.idle_shared_mem_devices.lock().unwrap();
            let mut entry = self
                .shared_readonly_devices
                .entry(key)
                .or_insert_with(|| Arc::downgrade(&inner));
            if let Some(winner) = entry
                .upgrade()
                .filter(|inner| !inner.released.load(Ordering::Acquire))
            {
                if !Arc::ptr_eq(&winner, &inner) {
                    drop(entry);
                    // Another caller inserted a live device while we were acquiring
                    // ours. Reuse theirs; `inner` will be dropped, triggering
                    // automatic cleanup of our redundant device.
                    debug!(
                        dev_id = inner.device.dev_id,
                        winner_dev_id = winner.device.dev_id,
                        "concurrent caller won the race, reusing their shared memory device"
                    );
                    return Ok(SharedReadOnlyDevice { inner: winner });
                }
            } else {
                // The existing entry was stale (Weak::upgrade failed). Replace it
                // with our freshly-created device.
                *entry = Arc::downgrade(&inner);
            }
            drop(entry);
        }

        Ok(SharedReadOnlyDevice { inner })
    }
}

// ── Shared memory device ────────────────────────────────────────────────────

/// Inner state of a shared read-only ublk device.
///
/// When the last `Arc<SharedReadOnlyDeviceInner>` is dropped, the device is
/// deleted asynchronously and the stale entry is removed from the pool.
struct SharedReadOnlyDeviceInner {
    device: UblkDevice,
    /// Canonical key used for the shared device pool lookup.
    image_config_key: (PathBuf, bool),
    opened_image_config_path: PathBuf,
    source_snapshot: std::sync::Mutex<Option<Arc<SnapshotHandle>>>,
    /// Snapshot ID of the last checkout, for idle eviction without pinning a handle.
    source_snapshot_id: std::sync::Mutex<Option<String>>,
    released: AtomicBool,
    pending_release_notify: std::sync::Mutex<Option<Arc<Notify>>>,
    /// Whether `release()` parks this device in the idle memory cache instead
    /// of tearing it down. Tools images use `recent_tools_device` instead.
    idle_cacheable: bool,
    /// `(size, mtime_nanos)` of the materialized `image.json` at device creation.
    image_fingerprint: Option<(u64, u128)>,
    // Linux clears a block device's page cache when its last opener closes
    // (blkdev_put_whole -> kill_bdev). Keep an opener between sandbox launches;
    // the daemon's /dev/ublkcN handle does not keep /dev/ublkbN open. This does
    // not prevent normal cache reclaim under memory pressure.
    cache_fd: std::sync::Mutex<Option<File>>,
}

impl Drop for SharedReadOnlyDeviceInner {
    fn drop(&mut self) {
        let notify = if let Some(notify) = self.pending_release_notify.get_mut().unwrap().take() {
            notify
        } else if self.released.swap(true, Ordering::AcqRel) {
            return;
        } else {
            let notify = Arc::new(Notify::new());
            UblkDeviceManager::global()
                .shared_readonly_releases
                .insert(self.image_config_key.clone(), Arc::clone(&notify));
            notify
        };

        drop(self.cache_fd.get_mut().unwrap().take());
        let dev_id = self.device.dev_id;
        let key = self.image_config_key.clone();
        let device_path = self.device.device_path.clone();
        let device = UblkDevice {
            dev_id,
            device_path,
        };
        info!(
            dev_id,
            key = %key.0.display(),
            "last reference to shared read-only ublk device dropped, scheduling release"
        );
        let runtime = tokio::runtime::Handle::try_current()
            .unwrap_or_else(|_| fatal_exit("runtime unavailable for shared memory release"));
        let release = release_shared_readonly_device(
            UblkDeviceManager::global(),
            key,
            device,
            notify,
            self.source_snapshot.get_mut().unwrap().take(),
        );
        runtime.spawn(async move {
            let _ = release.await;
        });
    }
}

fn release_shared_readonly_device(
    manager: &'static UblkDeviceManager,
    key: (PathBuf, bool),
    device: UblkDevice,
    notify: Arc<Notify>,
    source_snapshot: Option<Arc<SnapshotHandle>>,
) -> impl std::future::Future<Output = Result<()>> + Send + 'static {
    let source = abort_on_drop(source_snapshot, "shared memory release was cancelled");
    async move {
        manager.shared_readonly_devices.remove_if(&key, |_, weak| {
            weak.strong_count() == 0
                || weak
                    .upgrade()
                    .is_some_and(|inner| inner.released.load(Ordering::Acquire))
        });
        manager
            .release_device(&device)
            .await
            .unwrap_or_else(|error| fatal_exit(&format!("release shared memory: {error:#}")));
        manager
            .shared_readonly_releases
            .remove_if(&key, |_, existing| Arc::ptr_eq(existing, &notify));
        notify.notify_waiters();
        drop(source.complete());
        Ok(())
    }
}

/// A shared, reference-counted handle to a read-only memory ublk device.
///
/// Cloning this handle increments the reference count. The underlying ublk
/// device is deleted only when the last handle is dropped.
#[derive(Clone)]
pub(crate) struct SharedReadOnlyDevice {
    inner: Arc<SharedReadOnlyDeviceInner>,
}

impl SharedReadOnlyDevice {
    /// Identity of this live device generation, not a recyclable kernel ID.
    /// The caller must retain a clone while using this identity.
    pub(crate) fn prefetch_identity(&self) -> usize {
        Arc::as_ptr(&self.inner) as usize
    }

    pub(crate) fn opened_image_config_path(&self) -> &Path {
        &self.inner.opened_image_config_path
    }

    pub(crate) fn canonical_image_config_path(&self) -> &Path {
        &self.inner.image_config_key.0
    }

    /// The `/dev/ublkb<N>` path of this device.
    pub fn device_path(&self) -> &Path {
        self.inner.device.device_path()
    }

    /// Fence new lookups for this shared memory key when `self` is the sole
    /// live handle (`strong_count == 1`), while deferring `cache_fd` closure
    /// and daemon pool release until [`release`](Self::release) runs after the
    /// dying VM process has unmapped its `MAP_PRIVATE` memory VMA.
    pub(crate) fn fence_if_sole_owner(&self) {
        self.fence_if_sole_owner_in(UblkDeviceManager::global());
    }

    fn fence_if_sole_owner_in(&self, manager: &UblkDeviceManager) {
        let key = self.inner.image_config_key.clone();
        let entry = manager.shared_readonly_devices.get_mut(&key);
        if Arc::strong_count(&self.inner) != 1 {
            return;
        }
        if self.inner.released.swap(true, Ordering::AcqRel) {
            return;
        }
        let notify = Arc::new(Notify::new());
        manager
            .shared_readonly_releases
            .insert(key, Arc::clone(&notify));
        *self.inner.pending_release_notify.lock().unwrap() = Some(notify);
        drop(entry);
    }

    pub async fn release(self) -> Result<()> {
        self.release_in(UblkDeviceManager::global()).await
    }

    async fn release_in(self, manager: &'static UblkDeviceManager) -> Result<()> {
        let idle_cfg = manager.shared_mem_idle_cfg;
        if self.inner.idle_cacheable && idle_cfg.enabled && idle_cfg.capacity > 0 {
            let attempt = (|this: Self| {
                let key = this.inner.image_config_key.clone();
                let (cap_count, pending_notify, parked_pin, idle_len) = {
                    let mut cache = manager.idle_shared_mem_devices.lock().unwrap();
                    // Hold the pool map write guard while checking sole ownership so
                    // no concurrent Weak upgrade can add another live handle mid-check.
                    // Once parked, the entry is removed from the active map so only
                    // idle checkout can hand this inner out again.
                    let map_entry = manager.shared_readonly_devices.get_mut(&key);
                    if Arc::strong_count(&this.inner) != 1 {
                        return Err(this);
                    }
                    drop(map_entry);
                    manager.shared_readonly_devices.remove_if(&key, |_, weak| {
                        std::sync::Weak::as_ptr(weak) == Arc::as_ptr(&this.inner)
                    });
                    this.inner.released.store(false, Ordering::Release);
                    let pending_notify = this.inner.pending_release_notify.lock().unwrap().take();
                    let parked_pin = this.inner.source_snapshot.lock().unwrap().take();
                    let (evicted, cap_count) = cache.park(
                        key.clone(),
                        this,
                        Instant::now(),
                        idle_cfg.capacity,
                        idle_cfg.ttl,
                    );
                    // Capacity/TTL evictions of other keys also drop under the
                    // idle lock so their release barriers precede lock release.
                    drop(evicted);
                    let idle_len = cache.len();
                    (cap_count, pending_notify, parked_pin, idle_len)
                };
                Ok((cap_count, pending_notify, parked_pin, idle_len, key))
            })(self);

            match attempt {
                Ok((cap_count, pending_notify, parked_pin, idle_len, key)) => {
                    metrics::gauge!("agentenv_ublk_shared_mem_idle_entries").set(idle_len as f64);
                    drop(parked_pin);
                    metrics::counter!("agentenv_ublk_shared_mem_idle_events_total", "event" => "park")
                        .increment(1);
                    if cap_count > 0 {
                        metrics::counter!("agentenv_ublk_shared_mem_idle_events_total", "event" => "evict_capacity")
                            .increment(cap_count as u64);
                    }
                    if let Some(notify) = pending_notify {
                        manager
                            .shared_readonly_releases
                            .remove_if(&key, |_, existing| Arc::ptr_eq(existing, &notify));
                        notify.notify_waiters();
                    }
                    return Ok(());
                }
                Err(this) => return this.release_now_in(manager).await,
            }
        }

        self.release_now_in(manager).await
    }

    /// Release the underlying device immediately without parking it in the
    /// idle cache. Drops only the caller's reference when other handles remain.
    pub(crate) async fn release_now(self) -> Result<()> {
        self.release_now_in(UblkDeviceManager::global()).await
    }

    async fn release_now_in(self, manager: &'static UblkDeviceManager) -> Result<()> {
        let pending_notify = self.inner.pending_release_notify.lock().unwrap().take();
        if let Some(notify) = pending_notify {
            let key = self.inner.image_config_key.clone();
            let device = self.inner.device.clone();
            drop(self.inner.cache_fd.lock().unwrap().take());
            let source = self.inner.source_snapshot.lock().unwrap().take();
            return release_shared_readonly_device(manager, key, device, notify, source).await;
        }

        let key = self.inner.image_config_key.clone();
        let entry = manager.shared_readonly_devices.get_mut(&key);
        if Arc::strong_count(&self.inner) != 1 {
            return Ok(());
        }
        if self.inner.released.swap(true, Ordering::AcqRel) {
            return Ok(());
        }

        let key = self.inner.image_config_key.clone();
        let device = self.inner.device.clone();
        let notify = Arc::new(Notify::new());
        manager
            .shared_readonly_releases
            .insert(key.clone(), Arc::clone(&notify));
        drop(entry);
        drop(self.inner.cache_fd.lock().unwrap().take());
        let source = self.inner.source_snapshot.lock().unwrap().take();
        release_shared_readonly_device(manager, key, device, notify, source).await
    }
}

fn image_file_fingerprint(path: &Path) -> Option<(u64, u128)> {
    let meta = std::fs::metadata(path).ok()?;
    let mtime = meta
        .modified()
        .ok()?
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_nanos();
    Some((meta.len(), mtime))
}

struct IdleLruEntry<K, V> {
    key: K,
    value: V,
    last_used: Instant,
}

/// Bounded least-recently-used map with per-entry TTL. Dropped values are
/// returned to the caller so device teardown runs outside the manager mutex.
struct IdleLruMap<K, V> {
    entries: Vec<IdleLruEntry<K, V>>,
}

impl<K: PartialEq, V> IdleLruMap<K, V> {
    fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    fn park(
        &mut self,
        key: K,
        value: V,
        now: Instant,
        capacity: usize,
        ttl: Duration,
    ) -> (Vec<V>, usize) {
        let mut evicted = Vec::new();
        if capacity == 0 {
            evicted.push(value);
            return (evicted, 0);
        }
        if let Some(pos) = self.entries.iter().position(|entry| entry.key == key) {
            evicted.push(self.entries.remove(pos).value);
        }
        self.entries.push(IdleLruEntry {
            key,
            value,
            last_used: now,
        });
        self.evict_expired_into(now, ttl, &mut evicted);
        let mut cap_count = 0;
        while self.entries.len() > capacity {
            let oldest = self
                .entries
                .iter()
                .enumerate()
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(idx, _)| idx)
                .unwrap_or(0);
            evicted.push(self.entries.remove(oldest).value);
            cap_count += 1;
        }
        (evicted, cap_count)
    }

    fn take(&mut self, key: &K, now: Instant, ttl: Duration, expired: &mut Vec<V>) -> Option<V> {
        let pos = self.entries.iter().position(|entry| &entry.key == key)?;
        let entry = self.entries.remove(pos);
        if now.saturating_duration_since(entry.last_used) >= ttl {
            expired.push(entry.value);
            None
        } else {
            Some(entry.value)
        }
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    fn evict_expired(&mut self, now: Instant, ttl: Duration) -> Vec<V> {
        let mut evicted = Vec::new();
        self.evict_expired_into(now, ttl, &mut evicted);
        evicted
    }

    fn evict_expired_into(&mut self, now: Instant, ttl: Duration, evicted: &mut Vec<V>) {
        let mut idx = 0;
        while idx < self.entries.len() {
            if now.saturating_duration_since(self.entries[idx].last_used) >= ttl {
                evicted.push(self.entries.remove(idx).value);
            } else {
                idx += 1;
            }
        }
    }

    fn remove_matching(&mut self, mut pred: impl FnMut(&K, &V) -> bool) -> Vec<V> {
        let mut removed = Vec::new();
        let mut idx = 0;
        while idx < self.entries.len() {
            if pred(&self.entries[idx].key, &self.entries[idx].value) {
                removed.push(self.entries.remove(idx).value);
            } else {
                idx += 1;
            }
        }
        removed
    }

    fn drain(&mut self) -> Vec<V> {
        self.entries.drain(..).map(|entry| entry.value).collect()
    }
}

/// A handle to a single `/dev/ublkb<N>` device.
///
/// This is a pure data struct. All lifecycle operations (create, delete,
/// snapshot) go through [`UblkDeviceManager`].
#[derive(Clone, Debug)]
pub(crate) struct UblkDevice {
    pub(super) dev_id: u32,
    pub(super) device_path: PathBuf,
}

impl UblkDevice {
    pub fn device_path(&self) -> &Path {
        &self.device_path
    }

    pub fn dev_id(&self) -> u32 {
        self.dev_id
    }
}

/// Record per-device overlaybd/ext4 usage gauges piggybacked on a restack RPC.
fn record_restack_usage_stats(dev_id: u32, kind: &'static str, stats: &SnapshotDeviceResult) {
    let dev_id = dev_id.to_string();
    if let Some(stat) = &stats.data_stat {
        metrics::gauge!(
            "agentenv_overlaybd_data_bytes",
            "dev_id" => dev_id.clone(),
            "kind" => kind,
            "stat" => "valid",
        )
        .set(stat.valid_data_size as f64);
    }
    if let Some(used) = stats.ext4_used_bytes {
        metrics::gauge!(
            "agentenv_ext4_used_bytes",
            "dev_id" => dev_id.clone(),
            "kind" => kind,
        )
        .set(used as f64);
        if let Some(stat) = &stats.data_stat {
            metrics::gauge!(
                "agentenv_trim_reclaimable_bytes",
                "dev_id" => dev_id,
                "kind" => kind,
            )
            .set(stat.valid_data_size.saturating_sub(used) as f64);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn shared_memory_uses_daemon_backing_path_when_reusing_an_alias() {
        use uvm_ublk_daemon::protocol::{
            recv_message, send_message, DaemonRequest, DaemonResponse,
        };

        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("image.json");
        std::fs::write(&config, "{}").unwrap();
        let first = dir.path().join("first/image.json");
        std::fs::create_dir(first.parent().unwrap()).unwrap();
        std::os::unix::fs::symlink(&config, &first).unwrap();
        let alias = dir.path().join("alias.json");
        std::os::unix::fs::symlink(&config, &alias).unwrap();
        let socket = dir.path().join("daemon.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let opened_path = first.clone();
        let device_path = dir.path().join("mock-device");
        std::fs::write(&device_path, []).unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            assert!(matches!(
                recv_message::<DaemonRequest>(&mut stream).await.unwrap(),
                Some(DaemonRequest::AcquireOverlaybd { .. })
            ));
            send_message(
                &mut stream,
                &DaemonResponse::DeviceAcquired {
                    dev_id: 123,
                    device_path,
                    image_config_path: opened_path,
                },
            )
            .await
            .unwrap();
        });
        let manager = UblkDeviceManager::new(Some(UblkDaemonClient::new_for_test(socket)), true);
        let mut spec = UblkCreateSpec {
            image_config: alias,
            global_config: dir.path().join("global.json"),
            read_only_upper: true,
        };
        let device = manager
            .get_or_create_shared_mem(&spec, 4096, None)
            .await
            .unwrap();
        server.await.unwrap();
        assert_eq!(device.opened_image_config_path(), first);
        assert_eq!(
            device.canonical_image_config_path(),
            config.canonicalize().unwrap()
        );
        spec.image_config = config;
        let reused = manager
            .get_or_create_shared_mem(&spec, 4096, None)
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&device.inner, &reused.inner));
        assert_eq!(reused.opened_image_config_path(), first);
        // The mocked device has no kernel resource to release.
        device.inner.released.store(true, Ordering::Release);
    }

    #[tokio::test]
    async fn ready_notifies_source_and_runtime_once_per_canonical_key() {
        use uvm_ublk_daemon::protocol::{
            recv_message, send_message, DaemonRequest, DaemonResponse,
        };

        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source.json");
        let runtime = dir.path().join("runtime.json");
        let alias = dir.path().join("source-alias.json");
        std::fs::write(&source, "{}").unwrap();
        std::fs::write(&runtime, "{}").unwrap();
        std::os::unix::fs::symlink(&source, &alias).unwrap();
        let socket = dir.path().join("daemon.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let server = tokio::spawn(async move {
            let mut keys = Vec::new();
            while let Ok((mut stream, _)) = listener.accept().await {
                match recv_message::<DaemonRequest>(&mut stream)
                    .await
                    .unwrap()
                    .unwrap()
                {
                    DaemonRequest::NotifySandboxReady { device_key } => keys.push(device_key),
                    DaemonRequest::GetFeatures => {
                        send_message(&mut stream, &DaemonResponse::Ok)
                            .await
                            .unwrap();
                        return keys;
                    }
                    request => panic!("unexpected request: {request:?}"),
                }
                send_message(&mut stream, &DaemonResponse::Ok)
                    .await
                    .unwrap();
            }
            unreachable!()
        });
        let client = UblkDaemonClient::new_for_test(socket.clone());
        let manager = UblkDeviceManager::new(Some(client), false);
        manager
            .notify_sandbox_ready(&[&source, &runtime, &alias])
            .await;
        // A final request ensures all notifications, including duplicates, were observed.
        let mut stream = tokio::net::UnixStream::connect(socket).await.unwrap();
        send_message(&mut stream, &DaemonRequest::GetFeatures)
            .await
            .unwrap();
        let _: DaemonResponse = recv_message(&mut stream).await.unwrap().unwrap();
        assert_eq!(
            server.await.unwrap(),
            vec![
                source
                    .canonicalize()
                    .unwrap()
                    .to_string_lossy()
                    .into_owned(),
                runtime
                    .canonicalize()
                    .unwrap()
                    .to_string_lossy()
                    .into_owned(),
            ]
        );
    }

    #[tokio::test]
    async fn fenced_shared_memory_defers_daemon_release_until_process_reap() {
        use std::sync::atomic::AtomicUsize;
        use uvm_ublk_daemon::protocol::{
            recv_message, send_message, DaemonRequest, DaemonResponse,
        };

        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("mem_image.json");
        std::fs::write(&config, "{}").unwrap();
        let device_path = dir.path().join("mock-mem-device");
        std::fs::write(&device_path, []).unwrap();
        let socket = dir.path().join("daemon.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();

        let release_calls = Arc::new(AtomicUsize::new(0));
        let release_calls_server = Arc::clone(&release_calls);
        let server_config = config.clone();
        let server_device = device_path.clone();
        let server = tokio::spawn(async move {
            // 1. Initial acquire
            let (mut stream, _) = listener.accept().await.unwrap();
            assert!(matches!(
                recv_message::<DaemonRequest>(&mut stream).await.unwrap(),
                Some(DaemonRequest::AcquireOverlaybd { .. })
            ));
            send_message(
                &mut stream,
                &DaemonResponse::DeviceAcquired {
                    dev_id: 77,
                    device_path: server_device.clone(),
                    image_config_path: server_config.clone(),
                },
            )
            .await
            .unwrap();

            // 2. Release must only arrive once `release_in` runs after reap.
            let (mut stream, _) = listener.accept().await.unwrap();
            match recv_message::<DaemonRequest>(&mut stream).await.unwrap() {
                Some(DaemonRequest::ReleaseOverlaybd { dev_id: 77 }) => {
                    release_calls_server.fetch_add(1, Ordering::AcqRel);
                    send_message(&mut stream, &DaemonResponse::Released)
                        .await
                        .unwrap();
                }
                other => panic!("expected ReleaseOverlaybd(77) before re-acquire, got {other:?}"),
            }

            // 3. Re-acquire unblocks after release finishes.
            let (mut stream, _) = listener.accept().await.unwrap();
            assert!(matches!(
                recv_message::<DaemonRequest>(&mut stream).await.unwrap(),
                Some(DaemonRequest::AcquireOverlaybd { .. })
            ));
            send_message(
                &mut stream,
                &DaemonResponse::DeviceAcquired {
                    dev_id: 78,
                    device_path: server_device,
                    image_config_path: server_config,
                },
            )
            .await
            .unwrap();
        });

        let manager: &'static UblkDeviceManager = Box::leak(Box::new(UblkDeviceManager::new(
            Some(UblkDaemonClient::new_for_test(socket)),
            true,
        )));
        let spec = UblkCreateSpec {
            image_config: config,
            global_config: dir.path().join("global.json"),
            read_only_upper: true,
        };
        let first = manager
            .get_or_create_shared_mem(&spec, 4096, None)
            .await
            .unwrap();
        assert_eq!(first.inner.device.dev_id, 77);

        // Fencing blocks stale reuse immediately, while keeping the ublk device
        // out of the daemon idle pool until `release_in` runs after `child.wait()`.
        first.fence_if_sole_owner_in(manager);
        let spec_reacquire = spec.clone();
        let reacquire = tokio::spawn(async move {
            manager
                .get_or_create_shared_mem(&spec_reacquire, 4096, None)
                .await
        });
        tokio::task::yield_now().await;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert_eq!(release_calls.load(Ordering::Acquire), 0);
        assert!(!reacquire.is_finished());

        first.release_in(manager).await.unwrap();
        assert_eq!(release_calls.load(Ordering::Acquire), 1);

        let second = reacquire.await.unwrap().unwrap();
        assert_eq!(second.inner.device.dev_id, 78);
        second.inner.released.store(true, Ordering::Release);
        server.await.unwrap();
    }

    #[test]
    fn idle_lru_evicts_oldest_beyond_capacity_and_releases_value() {
        let ttl = Duration::from_secs(300);
        let t0 = Instant::now();
        let mut cache: IdleLruMap<u32, Arc<u32>> = IdleLruMap::new();
        let mut refs = Vec::new();
        for idx in 0..4u32 {
            let value = Arc::new(idx);
            refs.push(Arc::downgrade(&value));
            let (evicted, _) =
                cache.park(idx, value, t0 + Duration::from_secs(u64::from(idx)), 3, ttl);
            assert!(evicted.is_empty() || idx == 3);
            drop(evicted);
        }
        assert!(refs[0].upgrade().is_none(), "oldest entry must be evicted");
        for weak in &refs[1..] {
            assert!(weak.upgrade().is_some(), "newer entries stay cached");
        }
    }

    #[test]
    fn idle_lru_repark_refreshes_order_and_take_and_ttl_work() {
        let ttl = Duration::from_secs(60);
        let t0 = Instant::now();
        let mut cache: IdleLruMap<u32, u32> = IdleLruMap::new();
        cache.park(1, 1, t0, 2, ttl);
        cache.park(2, 2, t0 + Duration::from_secs(10), 2, ttl);
        cache.park(1, 11, t0 + Duration::from_secs(20), 2, ttl);

        let mut expired_take = Vec::new();
        assert_eq!(
            cache.take(&2, t0 + Duration::from_secs(20), ttl, &mut expired_take),
            Some(2)
        );
        assert_eq!(
            cache.take(&2, t0 + Duration::from_secs(20), ttl, &mut expired_take),
            None
        );
        assert!(expired_take.is_empty());
        cache.park(4, 44, t0, 3, ttl);
        assert_eq!(
            cache.take(&4, t0 + Duration::from_secs(60), ttl, &mut expired_take),
            None
        );
        assert_eq!(
            expired_take,
            vec![44],
            "expired entry must not be reused past TTL"
        );

        cache.park(3, 3, t0 + Duration::from_secs(30), 2, ttl);
        let expired = cache.evict_expired(t0 + Duration::from_secs(81), ttl);
        assert_eq!(expired, vec![11]);
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn image_file_fingerprint_tracks_size_and_mtime_changes() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("image.json");
        std::fs::write(&file, b"1234").unwrap();
        let fp1 = image_file_fingerprint(&file);
        assert_eq!(fp1.map(|v| v.0), Some(4));
        std::fs::write(&file, b"12345678").unwrap();
        assert_ne!(fp1, image_file_fingerprint(&file));
        std::fs::remove_file(&file).unwrap();
        assert_eq!(image_file_fingerprint(&file), None);
    }

    #[tokio::test]
    async fn idle_park_resolves_fence_barrier_and_reuses_without_daemon_release() {
        use uvm_ublk_daemon::protocol::{
            recv_message, send_message, DaemonRequest, DaemonResponse,
        };

        let dir = tempfile::tempdir().unwrap();
        let snap_dir = dir.path().join("snap-123");
        std::fs::create_dir(&snap_dir).unwrap();
        let config = snap_dir.join("mem_image.json");
        std::fs::write(&config, "{}").unwrap();
        let device_path = dir.path().join("mock-mem-device");
        std::fs::write(&device_path, []).unwrap();
        let socket = dir.path().join("daemon.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();

        let manager: &'static UblkDeviceManager =
            Box::leak(Box::new(UblkDeviceManager::new_with_idle(
                Some(UblkDaemonClient::new_for_test(socket)),
                true,
                SharedMemIdleSettings {
                    enabled: true,
                    capacity: 2,
                    ttl: Duration::from_secs(300),
                },
            )));
        let snap1 = std::sync::Arc::new(crate::snapshot::SnapshotHandle::new(
            crate::snapshot::SnapshotId::generate(),
            crate::snapshot::SnapshotRuntimeManifest::for_test(0, &[]),
            (),
        ));
        let snap1_weak = std::sync::Arc::downgrade(&snap1);
        let snap1_id = snap1.id().to_string();
        let snap2 = std::sync::Arc::new(crate::snapshot::SnapshotHandle::new(
            crate::snapshot::SnapshotId::generate(),
            crate::snapshot::SnapshotRuntimeManifest::for_test(0, &[]),
            (),
        ));
        let snap2_weak = std::sync::Arc::downgrade(&snap2);
        let snap2_id = snap2.id().to_string();

        let config_for_reacquire = config.clone();
        let spec = UblkCreateSpec {
            image_config: config,
            global_config: dir.path().join("global.json"),
            read_only_upper: true,
        };

        let first_pin = snap1.clone();
        let acquire1 = tokio::spawn(async move {
            manager
                .get_or_create_shared_mem(&spec, 4096, Some(first_pin))
                .await
        });
        let (mut stream, _) = listener.accept().await.unwrap();
        assert!(matches!(
            recv_message::<DaemonRequest>(&mut stream).await.unwrap(),
            Some(DaemonRequest::AcquireOverlaybd { .. })
        ));
        send_message(
            &mut stream,
            &DaemonResponse::DeviceAcquired {
                dev_id: 77,
                device_path: device_path.clone(),
                image_config_path: config_for_reacquire.clone(),
            },
        )
        .await
        .unwrap();
        let first = acquire1.await.unwrap().unwrap();
        assert_eq!(first.inner.device.dev_id, 77);

        first.fence_if_sole_owner_in(manager);
        assert!(manager
            .shared_readonly_releases
            .contains_key(&first.inner.image_config_key));

        let config_for_second = config_for_reacquire.clone();
        let second_pin = snap2.clone();
        let reacquire = tokio::spawn(async move {
            let spec = UblkCreateSpec {
                image_config: config_for_second,
                global_config: dir.path().join("global.json"),
                read_only_upper: true,
            };
            manager
                .get_or_create_shared_mem(&spec, 4096, Some(second_pin))
                .await
        });
        tokio::task::yield_now().await;
        assert!(!reacquire.is_finished());

        let first_key = first.inner.image_config_key.clone();
        first.release_in(manager).await.unwrap();
        assert!(
            !manager.shared_readonly_devices.contains_key(&first_key),
            "parked device must not remain in active Weak map"
        );
        assert_eq!(std::sync::Arc::strong_count(&snap1), 1);
        drop(snap1);
        assert!(
            snap1_weak.upgrade().is_none(),
            "parked device must not pin SnapshotHandle"
        );

        let second = reacquire.await.unwrap().unwrap();
        assert_eq!(second.inner.device.dev_id, 77);
        assert!(!second.inner.released.load(Ordering::Acquire));
        assert!(second
            .inner
            .source_snapshot
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|s| std::sync::Arc::ptr_eq(s, &snap2)));
        assert!(manager
            .idle_shared_mem_devices
            .lock()
            .unwrap()
            .entries
            .is_empty());
        assert!(
            tokio::time::timeout(Duration::from_millis(50), listener.accept())
                .await
                .is_err()
        );

        second.fence_if_sole_owner_in(manager);
        second.release_in(manager).await.unwrap();
        assert_eq!(std::sync::Arc::strong_count(&snap2), 1);
        drop(snap2);
        assert!(
            snap2_weak.upgrade().is_none(),
            "re-parked device must release pin again"
        );
        {
            let cache = manager.idle_shared_mem_devices.lock().unwrap();
            assert_eq!(cache.entries.len(), 1);
            assert!(!cache.entries[0]
                .value
                .inner
                .released
                .load(Ordering::Acquire));
            // Eviction below drops the last Arc without touching global().
            cache.entries[0]
                .value
                .inner
                .released
                .store(true, Ordering::Release);
        }
        assert_eq!(
            manager.idle_shared_mem_devices.lock().unwrap().entries[0]
                .value
                .inner
                .source_snapshot_id
                .lock()
                .unwrap()
                .as_deref(),
            Some(snap2_id.as_str())
        );
        manager.evict_idle_shared_mem_for_snapshot(&snap1_id);
        assert_eq!(manager.idle_shared_mem_devices.lock().unwrap().len(), 1);
        manager.evict_idle_shared_mem_for_snapshot(&snap2_id);
        assert_eq!(manager.idle_shared_mem_devices.lock().unwrap().len(), 0);
    }

    #[tokio::test]
    async fn active_shared_memory_reuse_ignores_image_config_mtime_change() {
        use uvm_ublk_daemon::protocol::{
            recv_message, send_message, DaemonRequest, DaemonResponse,
        };

        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("image.json");
        std::fs::write(&config, "{}").unwrap();
        let device_path = dir.path().join("mock-device");
        std::fs::write(&device_path, []).unwrap();
        let socket = dir.path().join("daemon.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();

        let acquire_task = tokio::spawn({
            let config = config.clone();
            let device_path = device_path.clone();
            async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                assert!(matches!(
                    recv_message::<DaemonRequest>(&mut stream).await.unwrap(),
                    Some(DaemonRequest::AcquireOverlaybd { .. })
                ));
                send_message(
                    &mut stream,
                    &DaemonResponse::DeviceAcquired {
                        dev_id: 51,
                        device_path,
                        image_config_path: config,
                    },
                )
                .await
                .unwrap();
                listener
            }
        });
        let manager = UblkDeviceManager::new(Some(UblkDaemonClient::new_for_test(socket)), true);
        let spec = UblkCreateSpec {
            image_config: config.clone(),
            global_config: dir.path().join("global.json"),
            read_only_upper: true,
        };
        let first = manager
            .get_or_create_shared_mem(&spec, 4096, None)
            .await
            .unwrap();
        let listener = acquire_task.await.unwrap();

        std::fs::write(&config, "{ \"changed\": true, \"padding\": 1 }").unwrap();
        let second = manager
            .get_or_create_shared_mem(&spec, 4096, None)
            .await
            .unwrap();
        assert!(std::sync::Arc::ptr_eq(&first.inner, &second.inner));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), listener.accept())
                .await
                .is_err()
        );
        first.inner.released.store(true, Ordering::Release);
        second.inner.released.store(true, Ordering::Release);
    }
}

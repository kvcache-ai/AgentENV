//! Compatibility surface for the Firecracker sandbox.
//!
//! `FirecrackerSandbox` is the generic engine specialised with the
//! Firecracker driver. These constructors and helper methods preserve the
//! public API used by integration tests, benchmarks and the template builder.

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Result;
use tracing::debug;

use super::config::{FirecrackerCommonConfig, FirecrackerSandboxConfig, FirecrackerSnapshotConfig};
pub use super::driver::FirecrackerPausedState;
use super::driver::{
    firecracker_stderr_path_for, firecracker_stdout_path_for,
    initial_guest_drive_mounts_for_snapshot_launch, plan_fresh_launch, plan_snapshot_config,
    snapshot_config_from_manifest, FirecrackerDriver, LaunchMode, USER_ROOTFS_DRIVE_PATH,
};
use crate::cfg::ConfigManager;
use crate::sandbox::engine::Sandbox;
use crate::sandbox::memory_snapshot::MemoryCaptureMode;
use crate::sandbox::{EnvdAccessToken, SandboxCaptureResult, SandboxLaunchConfig};
use crate::snapshot::{
    SnapshotHandle, SnapshotId, SnapshotPlacement, SnapshotRecord, FIRECRACKER_BACKEND,
};
use crate::types::SandboxId;

pub type FirecrackerSandbox = Sandbox<FirecrackerDriver>;

impl Sandbox<FirecrackerDriver> {
    /// Create a sandbox handle for a fresh boot.
    ///
    /// This does not start Firecracker; it only prepares the object and its
    /// per-instance work directory.
    pub fn new(
        config: FirecrackerSandboxConfig,
        id: SandboxId,
        storage_root: Option<&std::path::Path>,
    ) -> Result<Self> {
        let (config, initial_guest_drive_mounts) = plan_fresh_launch(config)?;
        debug!(
            firecracker_binary = %config.common.firecracker_binary.display(),
            kernel_image = %config.kernel_image.display(),
            tools_drive_version = %config.common.sandbox.tools_drive_version,
            "creating fresh firecracker sandbox"
        );
        let driver =
            FirecrackerDriver::create(id, LaunchMode::Fresh(config), initial_guest_drive_mounts)?;
        Sandbox::from_driver(id, storage_root, driver)
    }

    /// Create a sandbox handle that resumes from the provided snapshot config.
    #[tracing::instrument(skip(snapshot))]
    pub fn from_snapshot_config(
        snapshot: &FirecrackerSnapshotConfig,
        id: SandboxId,
        storage_root: Option<&std::path::Path>,
    ) -> Result<Self> {
        Self::from_snapshot_config_with_override(
            snapshot.clone(),
            id,
            snapshot.common.sandbox.envd_access_token.clone(),
            storage_root,
        )
    }

    pub fn from_snapshot_files(
        snapshot: Arc<SnapshotHandle>,
        common: FirecrackerCommonConfig,
        id: SandboxId,
        storage_root: Option<&std::path::Path>,
    ) -> Result<Self> {
        let manifest = snapshot.runtime_manifest();
        anyhow::ensure!(
            manifest.backend == FIRECRACKER_BACKEND,
            "cannot restore a '{}' snapshot with Firecracker",
            manifest.backend
        );
        let config = snapshot_config_from_manifest(manifest, common);
        let token = config.common.sandbox.envd_access_token.clone();
        let mut sandbox =
            Self::from_snapshot_config_with_override(config, id, token, storage_root)?;
        sandbox.resources.source_snapshot = Some(snapshot);
        Ok(sandbox)
    }

    pub(super) fn from_snapshot_config_with_override(
        snapshot: FirecrackerSnapshotConfig,
        id: SandboxId,
        envd_access_token: Option<EnvdAccessToken>,
        storage_root: Option<&std::path::Path>,
    ) -> Result<Self> {
        let snapshot = plan_snapshot_config(snapshot, id, envd_access_token)?;
        debug!(
            vm_state_path = %snapshot.vm_state_path.display(),
            mem_image_config_path = %snapshot.mem_overlaybd_config.image_config_path.display(),
            rootfs_path = ?snapshot.common.sandbox.rootfs_image_config.as_ref().map(|rootfs| &rootfs.image_config_path),
            tools_drive_version = %snapshot.common.sandbox.tools_drive_version,
            "creating firecracker sandbox from snapshot config"
        );
        let driver = FirecrackerDriver::create(id, LaunchMode::Snapshot(snapshot), Vec::new())?;
        Sandbox::from_driver(id, storage_root, driver)
    }

    pub fn from_paused_state(
        state: &FirecrackerPausedState,
        id: SandboxId,
        envd_access_token: Option<EnvdAccessToken>,
        storage_root: &std::path::Path,
    ) -> Result<Self> {
        let mut snapshot = state.snapshot_config().clone();
        snapshot
            .common
            .sandbox
            .set_runtime_identity(id, envd_access_token);
        let driver = FirecrackerDriver::create(id, LaunchMode::Paused(snapshot), Vec::new())?;
        Sandbox::from_driver(id, Some(storage_root), driver)
    }

    /// Create a sandbox handle that boots from a resolved runnable committed snapshot.
    pub fn from_snapshot(
        snapshot: &SnapshotRecord<Arc<SnapshotHandle>>,
        launch_config: &SandboxLaunchConfig,
        storage_root: Option<&std::path::Path>,
    ) -> Result<Self> {
        let snapshot_config = Self::snapshot_config_for_launch(snapshot, launch_config)?;
        let initial_guest_drive_mounts =
            initial_guest_drive_mounts_for_snapshot_launch(&snapshot_config, launch_config);
        let driver = FirecrackerDriver::create(
            launch_config.sandbox_id,
            LaunchMode::Snapshot(snapshot_config),
            initial_guest_drive_mounts,
        )?;
        let mut sandbox = Sandbox::from_driver(launch_config.sandbox_id, storage_root, driver)?;
        sandbox.resources.source_snapshot = Some(snapshot.manifest.clone());
        Ok(sandbox)
    }

    fn snapshot_config_for_launch(
        snapshot: &SnapshotRecord<Arc<SnapshotHandle>>,
        launch_config: &SandboxLaunchConfig,
    ) -> Result<FirecrackerSnapshotConfig> {
        let mut snapshot_config = FirecrackerSnapshotConfig::from_runnable_snapshot(snapshot)?;
        super::driver::validate_snapshot_launch_drives(
            snapshot.manifest.runtime_manifest(),
            launch_config,
        )?;
        snapshot_config
            .common
            .sandbox
            .apply_snapshot_launch(snapshot, launch_config)?;
        Ok(snapshot_config)
    }

    /// The dedicated pack-recording memory device's id, when this sandbox was
    /// started with `pack_recording = true`.
    pub(crate) fn dedicated_mem_device_id(&self) -> Option<u32> {
        self.resources
            .mem_dedicated_device
            .as_ref()
            .map(|device| device.dev_id())
    }

    /// Capture a reusable snapshot and leave the VM paused.
    /// The returned config keeps its managed files alive until its last clone is dropped.
    /// Recoverable failures leave the source VM running.
    pub async fn capture_snapshot(
        &mut self,
        snapshot_id: SnapshotId,
        placement: SnapshotPlacement,
    ) -> SandboxCaptureResult<Arc<SnapshotHandle>> {
        let compression = ConfigManager::global_config().effective_snapshot_publish_compression();
        let mode = MemoryCaptureMode::for_snapshot(placement, &compression);
        self.capture_snapshot_with_mode(snapshot_id, mode).await
    }

    /// Resolve the Firecracker stdout log path (created only when capture is enabled).
    pub fn firecracker_stdout_path(&self) -> PathBuf {
        firecracker_stdout_path_for(self.id, self.driver.launch.common(), self.work_dir.path())
    }

    /// Resolve the Firecracker stderr log path (created only when capture is enabled).
    pub fn firecracker_stderr_path(&self) -> PathBuf {
        firecracker_stderr_path_for(self.id, self.driver.launch.common(), self.work_dir.path())
    }

    /// Return the writable user image path inside this sandbox's Firecracker CWD.
    pub fn work_rootfs_path(&self) -> PathBuf {
        self.work_dir.path().join(USER_ROOTFS_DRIVE_PATH)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cfg::ToolsConfig;
    use crate::layer::LayerChain;
    use crate::sandbox::backend::SandboxBackend;
    use crate::sandbox::backend::SandboxCaptureError;
    use crate::sandbox::driver::VmmDriver;
    use crate::sandbox::engine::finish_drive_capture;
    use crate::sandbox::envd::EnvdInstance;
    use crate::sandbox::firecracker::config::logging_enabled;
    use crate::sandbox::firecracker::driver::{
        add_damon_monitor_region, build_disk_rate_limiter, damon_monitor_region,
        reconcile_disk_rate_limiter, relocate_warm_log, PauseMemoryClearState, GIB, MIB,
        RATE_LIMIT_REFILL_TIME_MS,
    };
    use crate::sandbox::firecracker::driver::{default_log_dir, firecracker_stdio_paths_for};
    use crate::sandbox::firecracker::pool::warm_stdio_paths;
    use crate::sandbox::linux_boot::build_drives_boot_arg;
    use crate::sandbox::memory_snapshot::DeferredMemoryLayerReclaim;
    use crate::sandbox::ublk::OverlaybdConfig;
    use crate::sandbox::NetworkManager;
    use crate::sandbox::PausedSandboxState;
    use crate::sandbox::{
        CustomExtensionParams, GuestMetadata, RuntimeArtifactSet, SandboxAccessTokenGenerator,
        SandboxExecutor,
    };
    use crate::snapshot::{SnapshotManifest, SnapshotRecord};
    use crate::types::{ExtraDrive, ExtraDriveKind};
    use anyhow::Context;
    use std::collections::HashMap;
    use std::fs;
    use std::path::Path;
    use tempfile::TempDir;

    impl FirecrackerSandbox {
        fn firecracker_stdio_paths(&self) -> (Option<PathBuf>, Option<PathBuf>) {
            firecracker_stdio_paths_for(self.id, self.driver.launch.common(), self.work_dir.path())
        }
    }

    fn fresh_config() -> FirecrackerSandboxConfig {
        FirecrackerSandboxConfig::new(
            "firecracker".into(),
            "vmlinux.bin".into(),
            "0.1.0".to_string(),
            "user-image.json".into(),
        )
    }

    #[tokio::test]
    async fn sandbox_keeps_its_source_config_pinned_until_stopped() -> Result<()> {
        use crate::snapshot::artifact_cache::LocalArtifactCache;

        let temp = tempfile::tempdir()?;
        let cache = LocalArtifactCache::new(temp.path().join("cache"), Some(0))?;
        let handle = cache
            .ensure_cached("memory/image.json", |path| async move {
                let bytes = br#"{"lowers":[],"upper":{}}"#;
                tokio::fs::write(path, bytes).await?;
                Ok(bytes.len() as u64)
            })
            .await?;
        let memory_path = handle.path().to_path_buf();
        let template = crate::snapshot::SnapshotHandle::mock_record();
        let mut manifest = template.manifest.runtime_manifest().clone();
        manifest.memory.image_config_path = memory_path.clone();
        let runnable = template.clone().with_manifest(Arc::new(SnapshotHandle::new(
            template.id.clone(),
            manifest,
            Arc::new(vec![handle]),
        )));
        let mut sandbox = FirecrackerSandbox::from_snapshot(
            &runnable,
            &SandboxLaunchConfig::new(SandboxId::new(), "cache-test"),
            None,
        )?;
        drop(runnable);

        cache.evict_lru().await;
        assert!(
            memory_path.exists(),
            "capture still needs the source config after launch input is dropped"
        );
        sandbox.stop().await?;
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while memory_path.exists() {
                cache.evict_lru().await;
                tokio::task::yield_now().await;
            }
        })
        .await
        .context("stopped sandbox must release its source lease")?;
        Ok(())
    }

    #[test]
    fn damon_monitor_region_follows_firecracker_memory_layout() {
        assert_eq!(damon_monitor_region(1024, "x86_64"), Some((4096, GIB)));
        assert_eq!(damon_monitor_region(3072, "x86_64"), Some((4096, 3 * GIB)));
        assert_eq!(
            damon_monitor_region(3073, "x86_64"),
            Some((4096, 4 * GIB + MIB))
        );
        assert_eq!(damon_monitor_region(4096, "x86_64"), Some((4096, 5 * GIB)));
        assert_eq!(damon_monitor_region(8192, "x86_64"), Some((4096, 9 * GIB)));
        assert_eq!(
            damon_monitor_region(255 * 1024, "x86_64"),
            Some((4096, 256 * GIB))
        );
        assert_eq!(
            damon_monitor_region(255 * 1024 + 1, "x86_64"),
            Some((4096, 512 * GIB + MIB))
        );
        assert_eq!(
            damon_monitor_region(u32::MAX, "x86_64"),
            Some((4096, u64::from(u32::MAX) * MIB + 257 * GIB))
        );

        assert_eq!(
            damon_monitor_region(1024, "aarch64"),
            Some((2 * GIB, 3 * GIB))
        );
        assert_eq!(
            damon_monitor_region(254 * 1024, "aarch64"),
            Some((2 * GIB, 256 * GIB))
        );
        assert_eq!(
            damon_monitor_region(254 * 1024 + 1, "aarch64"),
            Some((2 * GIB, 512 * GIB + MIB))
        );
        assert_eq!(
            damon_monitor_region(u32::MAX, "aarch64"),
            Some((2 * GIB, u64::from(u32::MAX) * MIB + 258 * GIB))
        );
        assert_eq!(damon_monitor_region(0, "x86_64"), None);
        assert_eq!(damon_monitor_region(1024, "riscv64"), None);
    }

    #[test]
    fn damon_monitor_region_is_added_only_when_needed() {
        for args in [
            "console=ttyS0",
            "console=ttyS0 damon_reclaim.enabled=Y",
            "console=ttyS0 damon_reclaim.enabled=N",
        ] {
            let expected = format!(
                "{args} damon_reclaim.monitor_region_start=4096 \
                 damon_reclaim.monitor_region_end=5368709120"
            );
            assert_eq!(
                add_damon_monitor_region(Some(args.to_string()), 4096, "x86_64").as_deref(),
                Some(expected.as_str())
            );
        }

        for unchanged in [
            "damon_reclaim.enabled=Y damon_reclaim.monitor_region_start=1234",
            "damon_reclaim.enabled=Y damon_reclaim.monitor_region_end=5678",
            "damon_reclaim.monitor_region_start=1234 damon_reclaim.monitor_region_end=5678",
        ] {
            assert_eq!(
                add_damon_monitor_region(Some(unchanged.to_string()), 4096, "x86_64").as_deref(),
                Some(unchanged)
            );
        }

        assert_eq!(
            add_damon_monitor_region(
                Some(
                    "console=ttyS0 damon_reclaim.monitor_region_start=0 \
                     damon_reclaim.monitor_region_end=0"
                        .to_string()
                ),
                4096,
                "x86_64"
            )
            .as_deref(),
            Some(
                "console=ttyS0 damon_reclaim.monitor_region_start=4096 \
                 damon_reclaim.monitor_region_end=5368709120"
            )
        );

        assert_eq!(
            add_damon_monitor_region(Some("console=ttyS0".to_string()), 4096, "riscv64"),
            Some("console=ttyS0".to_string())
        );
        assert_eq!(add_damon_monitor_region(None, 4096, "x86_64"), None);
    }

    #[tokio::test]
    async fn disabled_firecracker_logging_creates_no_serial_files() -> Result<()> {
        for level in [None, Some(""), Some(" \t ")] {
            for persistent in [false, true] {
                let root = TempDir::new()?;
                let serial_root = root.path().join("serial");
                let mut config = fresh_config();
                config.common.sandbox.work_base_dir = Some(root.path().join("work"));
                config.common.sandbox.serial_output_base_dir =
                    persistent.then(|| serial_root.clone());
                config.common.firecracker_log_level = level.map(str::to_owned);
                let mut sandbox =
                    FirecrackerSandbox::new(config, crate::types::SandboxId::new(), None)?;
                sandbox
                    .driver
                    .configure_logger(sandbox.driver.launch.common(), sandbox.work_dir.path())
                    .await?;
                for (stdout, stderr) in [
                    sandbox.firecracker_stdio_paths(),
                    warm_stdio_paths(sandbox.work_dir.path(), logging_enabled(level)),
                ] {
                    sandbox
                        .driver
                        .fc_instance
                        .spawn_with_netns(
                            Path::new("/bin/true"),
                            stdout.as_deref(),
                            stderr.as_deref(),
                            None,
                        )
                        .await?;
                    sandbox
                        .driver
                        .fc_instance
                        .stop(std::time::Duration::from_secs(1))
                        .await;
                    relocate_warm_log(stdout.as_deref(), &sandbox.firecracker_stdout_path())?;
                    relocate_warm_log(stderr.as_deref(), &sandbox.firecracker_stderr_path())?;
                }

                assert!(!sandbox
                    .work_dir
                    .path()
                    .join("firecracker-stdout.log")
                    .exists());
                assert!(!sandbox
                    .work_dir
                    .path()
                    .join("firecracker-stderr.log")
                    .exists());
                assert!(
                    !serial_root.exists(),
                    "disabled logging created a serial root"
                );
                assert!(!default_log_dir(
                    sandbox.id,
                    sandbox.driver.launch.common(),
                    sandbox.work_dir.path()
                )
                .exists());
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn enabled_firecracker_logging_captures_cold_and_warm_output() -> Result<()> {
        for warm in [false, true] {
            let root = TempDir::new()?;
            let mut config = fresh_config();
            config.common.sandbox.work_base_dir = Some(root.path().join("work"));
            config.common.sandbox.serial_output_base_dir = Some(root.path().join("serial"));
            config.common.firecracker_log_level = Some(" Info ".to_owned());
            let mut sandbox =
                FirecrackerSandbox::new(config, crate::types::SandboxId::new(), None)?;
            let (stdout, stderr) = if warm {
                warm_stdio_paths(sandbox.work_dir.path(), true)
            } else {
                sandbox.firecracker_stdio_paths()
            };

            // echo accepts the Firecracker arguments and writes them to stdout.
            sandbox
                .driver
                .fc_instance
                .spawn_with_netns(
                    Path::new("/bin/echo"),
                    stdout.as_deref(),
                    stderr.as_deref(),
                    None,
                )
                .await?;
            let err = sandbox
                .driver
                .fc_instance
                .wait_for_ready(
                    std::time::Duration::from_secs(1),
                    std::time::Duration::from_millis(1),
                )
                .await
                .expect_err("echo exits without creating an API socket");
            assert!(err.to_string().contains("exited before its API socket"));
            sandbox
                .driver
                .fc_instance
                .stop(std::time::Duration::from_secs(1))
                .await;

            relocate_warm_log(stdout.as_deref(), &sandbox.firecracker_stdout_path())?;
            relocate_warm_log(stderr.as_deref(), &sandbox.firecracker_stderr_path())?;
            assert!(fs::read_to_string(sandbox.firecracker_stdout_path())?.contains("--api-sock"));
            assert!(sandbox.firecracker_stderr_path().is_file());
        }
        Ok(())
    }

    #[test]
    fn explicit_firecracker_stdio_enables_only_the_requested_stream() -> Result<()> {
        for capture_stdout in [false, true] {
            let root = TempDir::new()?;
            let destination = root.path().join("capture");
            let mut config = fresh_config();
            config.common.sandbox.work_base_dir = Some(root.path().join("work"));
            config.common.stdout_path = capture_stdout.then(|| destination.clone());
            config.common.stderr_path = (!capture_stdout).then(|| destination.clone());
            let sandbox = FirecrackerSandbox::new(config, crate::types::SandboxId::new(), None)?;
            let (stdout, stderr) = sandbox.firecracker_stdio_paths();
            assert_eq!(
                stdout,
                capture_stdout.then(|| destination.join("firecracker-stdout.log"))
            );
            assert_eq!(
                stderr,
                (!capture_stdout).then(|| destination.join("firecracker-stderr.log"))
            );
        }
        Ok(())
    }

    #[test]
    fn fresh_volume_drives_use_reserved_slots() -> Result<()> {
        let work_base = TempDir::new()?;
        let physical_drive = ExtraDrive::try_new_overlaybd("data", "/tmp/data-image.json", true)?;
        let volume_drive =
            ExtraDrive::try_new_overlaybd("volume", "/tmp/volume-image.json", false)?
                .with_volume_snapshot_output_dir(None);
        let mut config = fresh_config();
        config.common.sandbox.work_base_dir = Some(work_base.path().to_path_buf());
        config.common.sandbox.extra_drives = vec![volume_drive.clone(), physical_drive.clone()];

        let sandbox = FirecrackerSandbox::new(config, crate::types::SandboxId::new(), None)?;
        let common = sandbox.driver.launch.common();

        assert_eq!(common.physical_extra_drive_count, 1);
        assert!(common.volume_drive_slots >= 1);
        assert_eq!(
            common.sandbox.extra_drives,
            vec![physical_drive, volume_drive]
        );
        assert!(sandbox.initial_guest_drive_mounts.is_empty());
        Ok(())
    }

    #[test]
    fn fresh_read_only_volumes_are_mounted_after_boot() -> Result<()> {
        let work_base = TempDir::new()?;
        let physical_drive = ExtraDrive::try_new_overlaybd("data", "/tmp/data-image.json", true)?;
        let writable_volume =
            ExtraDrive::try_new_overlaybd("volume", "/tmp/volume-image.json", false)?
                .with_volume_snapshot_output_dir(None);
        let read_only_volume =
            ExtraDrive::try_new_overlaybd("image", "/tmp/image-image.json", true)?
                .with_volume_snapshot_output_dir(None);
        let mut config = fresh_config();
        config.common.sandbox.work_base_dir = Some(work_base.path().to_path_buf());
        config.common.sandbox.extra_drives = vec![
            read_only_volume.clone(),
            physical_drive.clone(),
            writable_volume.clone(),
        ];

        let sandbox = FirecrackerSandbox::new(config, SandboxId::new(), None)?;

        assert_eq!(
            sandbox.driver.launch.common().sandbox.extra_drives,
            vec![physical_drive, read_only_volume.clone(), writable_volume]
        );
        assert_eq!(
            sandbox.initial_guest_drive_mounts,
            vec![(1, read_only_volume)]
        );
        assert_eq!(
            build_drives_boot_arg(&sandbox.driver.launch.common().sandbox.extra_drives),
            Some("agentenv_drives=vdc:/mnt/data,vde:/mnt/volume".to_string())
        );
        Ok(())
    }

    fn overlaybd_config() -> FirecrackerSandboxConfig {
        let mut config = fresh_config();
        config.common.sandbox.rootfs_image_config = Some(OverlaybdConfig {
            layers: None,

            image_config_path: "overlaybd-image.json".into(),
            read_only: false,
            runtime_upper_mode: overlaybd::config::UpperMode::LogStructured,
        });
        config
    }

    fn rate_limit_cfg() -> crate::cfg::DiskRateLimitConfig {
        crate::cfg::DiskRateLimitConfig {
            enabled: true,
            bandwidth_bytes_per_sec: 0,
            bandwidth_burst_bytes: 0,
            iops: 0,
            iops_burst: 0,
        }
    }

    #[test]
    fn rate_limiter_disabled_returns_none() {
        let mut cfg = rate_limit_cfg();
        cfg.enabled = false;
        cfg.bandwidth_bytes_per_sec = 100 << 20;
        cfg.iops = 3000;
        assert!(build_disk_rate_limiter(&cfg).unwrap().is_none());
    }

    #[test]
    fn rate_limiter_bandwidth_size_equals_per_second_rate() {
        let mut cfg = rate_limit_cfg();
        cfg.bandwidth_bytes_per_sec = 104_857_600; // 100 MB/s
        cfg.bandwidth_burst_bytes = 10_485_760;
        let rl = build_disk_rate_limiter(&cfg)
            .unwrap()
            .expect("limiter present");
        let bw = rl.bandwidth.expect("bandwidth bucket");
        // With refill pinned to 1000 ms, bucket size == sustained bytes/sec.
        assert_eq!(bw.refill_time, RATE_LIMIT_REFILL_TIME_MS);
        assert_eq!(bw.size, 104_857_600);
        assert_eq!(bw.one_time_burst, Some(10_485_760));
        assert!(rl.ops.is_none());
    }

    #[test]
    fn rate_limiter_iops_bucket_populated() {
        let mut cfg = rate_limit_cfg();
        cfg.iops = 3000;
        cfg.iops_burst = 500;
        let rl = build_disk_rate_limiter(&cfg)
            .unwrap()
            .expect("limiter present");
        let ops = rl.ops.expect("ops bucket");
        assert_eq!(ops.refill_time, RATE_LIMIT_REFILL_TIME_MS);
        assert_eq!(ops.size, 3000);
        assert_eq!(ops.one_time_burst, Some(500));
        assert!(rl.bandwidth.is_none());
    }

    #[test]
    fn rate_limiter_rejects_values_beyond_i64_range() {
        let mut cfg = rate_limit_cfg();
        cfg.bandwidth_bytes_per_sec = u64::MAX;
        assert!(build_disk_rate_limiter(&cfg).is_err());
    }

    #[test]
    fn reconcile_disabled_makes_both_buckets_disabled() {
        // Firecracker treats an absent bucket in a PATCH as "leave unchanged", so
        // clearing an inherited limiter requires overwriting BOTH buckets with a
        // disabled (size == 0) bucket rather than sending an empty RateLimiter.
        let mut cfg = rate_limit_cfg();
        cfg.enabled = false;
        cfg.bandwidth_bytes_per_sec = 100 << 20;
        cfg.iops = 3000;
        let rl = reconcile_disk_rate_limiter(&cfg).unwrap();
        let bw = rl.bandwidth.expect("bandwidth bucket present");
        let ops = rl.ops.expect("ops bucket present");
        assert_eq!(bw.size, 0);
        assert_eq!(ops.size, 0);
    }

    #[test]
    fn reconcile_bandwidth_only_clears_inherited_iops() {
        // Enabled with bandwidth but no iops: bandwidth gets its configured
        // bucket, while the unset iops dimension is overwritten with a disabled
        // bucket so a snapshot-inherited IOPS limit does not survive the resume.
        let mut cfg = rate_limit_cfg();
        cfg.enabled = true;
        cfg.bandwidth_bytes_per_sec = 100 << 20;
        cfg.iops = 0;
        let rl = reconcile_disk_rate_limiter(&cfg).unwrap();
        let bw = rl.bandwidth.expect("bandwidth bucket present");
        let ops = rl.ops.expect("ops bucket present");
        assert_eq!(bw.refill_time, RATE_LIMIT_REFILL_TIME_MS);
        assert_eq!(bw.size, 100 << 20);
        assert_eq!(ops.size, 0);
    }

    #[test]
    fn reconcile_iops_only_clears_inherited_bandwidth() {
        let mut cfg = rate_limit_cfg();
        cfg.enabled = true;
        cfg.bandwidth_bytes_per_sec = 0;
        cfg.iops = 3000;
        let rl = reconcile_disk_rate_limiter(&cfg).unwrap();
        let bw = rl.bandwidth.expect("bandwidth bucket present");
        let ops = rl.ops.expect("ops bucket present");
        assert_eq!(bw.size, 0);
        assert_eq!(ops.refill_time, RATE_LIMIT_REFILL_TIME_MS);
        assert_eq!(ops.size, 3000);
    }

    #[test]
    fn paused_state_image_cache_paths_use_snapshot_artifact_config() {
        let mut common = fresh_config().common;
        common
            .sandbox
            .rootfs_image_config
            .as_mut()
            .expect("fresh config has a rootfs")
            .image_config_path = "snapshot/rootfs/image.json".into();
        let state = FirecrackerPausedState::new(FirecrackerSnapshotConfig {
            memory_startup_pack: None,
            common,
            vm_state_path: "snapshot/vm_state.bin".into(),
            mem_overlaybd_config: OverlaybdConfig {
                layers: None,

                image_config_path: "snapshot/mem_image.json".into(),
                read_only: true,
                runtime_upper_mode: overlaybd::config::UpperMode::LogStructured,
            },
            mem_virtual_size: 4096,
            pack_recording: false,
        });

        assert_eq!(
            state.runtime_artifacts(),
            RuntimeArtifactSet::from_overlaybd_image_configs(vec![PathBuf::from(
                "snapshot/rootfs/image.json"
            )])
        );
    }

    #[test]
    fn vmm_refactor_snapshot_restore_selects_current_runtime_and_preserves_guest_assets(
    ) -> Result<()> {
        let mut common = fresh_config().common;
        common.firecracker_binary = "/missing/old/firecracker".into();
        let policy = &ConfigManager::global_config().memory_snapshot;
        common.clear_dirty_pages = !policy.clear_dirty_pages;
        common.sandbox.tools_drive_version = "captured-tools".into();
        common.sandbox.envd_version = "captured-envd".into();
        let rootfs = common.sandbox.rootfs_image_config.clone();
        let drives = serde_json::to_value(&common.sandbox.extra_drives)?;
        let snapshot = FirecrackerSnapshotConfig {
            common,
            vm_state_path: "snapshot/vm_state.bin".into(),
            mem_overlaybd_config: OverlaybdConfig {
                layers: None,
                image_config_path: "snapshot/mem_image.json".into(),
                read_only: true,
                runtime_upper_mode: overlaybd::config::UpperMode::LogStructured,
            },
            mem_virtual_size: 4096,
            pack_recording: false,
            memory_startup_pack: None,
        };
        let sandbox = FirecrackerSandbox::from_snapshot_config(&snapshot, SandboxId::new(), None)?;
        let paused = FirecrackerPausedState::new(snapshot);
        let storage = tempfile::tempdir()?;
        let resumed =
            FirecrackerSandbox::from_paused_state(&paused, SandboxId::new(), None, storage.path())?;
        for restored in [
            sandbox.driver.launch.common(),
            resumed.driver.launch.common(),
        ] {
            assert_eq!(
                restored.firecracker_binary,
                ConfigManager::global_config().resolved_firecracker_binary_path()
            );
            assert_eq!(restored.clear_dirty_pages, policy.clear_dirty_pages);
            assert_eq!(restored.sandbox.tools_drive_version, "captured-tools");
            assert_eq!(restored.sandbox.envd_version, "captured-envd");
            assert_eq!(
                serde_json::to_value(&restored.sandbox.rootfs_image_config)?,
                serde_json::to_value(&rootfs)?
            );
            assert_eq!(
                serde_json::to_value(&restored.sandbox.extra_drives)?,
                drives
            );
        }
        Ok(())
    }

    #[test]
    fn snapshot_config_runtime_identity_replaces_source_auth() -> Result<()> {
        let source_id = SandboxId::new();
        let child_id = SandboxId::new();
        let generator = SandboxAccessTokenGenerator::new("fork-test-seed")?;
        let source_token = generator.generate(source_id);
        let child_token = generator.generate(child_id);
        let mut common = fresh_config().common;
        common.sandbox.guest_metadata =
            Some(GuestMetadata::new(source_id, "snapshot").with_access_token(Some(&source_token)));
        common.sandbox.envd_access_token = Some(source_token.clone());
        let snapshot = FirecrackerSnapshotConfig {
            common,
            vm_state_path: "snapshot/vm_state.bin".into(),
            mem_overlaybd_config: OverlaybdConfig {
                layers: None,

                image_config_path: "snapshot/mem_image.json".into(),
                read_only: true,
                runtime_upper_mode: overlaybd::config::UpperMode::LogStructured,
            },
            mem_virtual_size: 4096,
            pack_recording: false,
            memory_startup_pack: None,
        };

        let child = FirecrackerSandbox::from_snapshot_config_with_override(
            snapshot,
            child_id,
            Some(child_token.clone()),
            None,
        )?;
        let common = child.driver.launch.common();
        let metadata = common
            .sandbox
            .guest_metadata
            .as_ref()
            .expect("child MMDS metadata");
        let expected =
            GuestMetadata::new(child_id, "snapshot").with_access_token(Some(&child_token));

        assert_eq!(child.id, child_id);
        assert_eq!(
            common.sandbox.envd_access_token.as_ref(),
            Some(&child_token)
        );
        assert_eq!(metadata.sandbox_id, child_id.to_string());
        assert_eq!(metadata.access_token_hash, expected.access_token_hash);
        assert_ne!(
            metadata.access_token_hash,
            GuestMetadata::new(source_id, "snapshot")
                .with_access_token(Some(&source_token))
                .access_token_hash
        );
        Ok(())
    }

    #[test]
    fn executor_requires_running_envd_instance() -> Result<()> {
        let sandbox = FirecrackerSandbox::new(fresh_config(), SandboxId::new(), None)?;
        let err = match SandboxExecutor::executor(&sandbox) {
            Ok(_) => panic!("envd should be missing"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("Sandbox is not running"));
        Ok(())
    }

    #[tokio::test]
    async fn wait_for_ready_requires_envd_instance() -> Result<()> {
        let sandbox = FirecrackerSandbox::new(fresh_config(), SandboxId::new(), None)?;
        let err = sandbox
            .wait_for_ready()
            .await
            .expect_err("envd should be missing");
        assert!(err.to_string().contains("envd instance not initialized"));
        Ok(())
    }

    #[tokio::test]
    async fn stop_without_process_clears_envd_instance() -> Result<()> {
        let mut sandbox = FirecrackerSandbox::new(fresh_config(), SandboxId::new(), None)?;
        sandbox.envd_instance = Some(EnvdInstance::new(
            format!(
                "http://127.0.0.1:{}",
                ToolsConfig::default().control_plane_port
            ),
            None,
        ));

        sandbox.stop().await?;

        assert!(sandbox.envd_instance.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn stop_paused_sandbox_reaps_process_and_network_slot() -> Result<()> {
        let mut sandbox = FirecrackerSandbox::new(fresh_config(), SandboxId::new(), None)?;
        let manager: &'static NetworkManager =
            Box::leak(Box::new(NetworkManager::new(false, 0, 0)));
        let lease = manager.allocate_test_lease()?;
        let expected_idx = lease.idx;
        sandbox.resources.network_slot = Some(lease);
        let child = tokio::process::Command::new("sleep")
            .arg("60")
            .spawn()
            .context("spawn dummy paused process")?;
        sandbox
            .driver
            .fc_instance
            .set_paused_process_for_test(child);

        // The public `stop` returns only after the background reaper finishes.
        sandbox.stop().await?;
        assert!(sandbox.teardown_task.is_none());

        // Re-allocating must reuse the same slot right after `stop` returns.
        let reused = manager.allocate_test_lease()?;
        assert_eq!(reused.idx, expected_idx);
        reused.release()?;
        Ok(())
    }

    #[test]
    fn host_interaction_ip_reflects_network_slot_state() -> Result<()> {
        let mut sandbox = FirecrackerSandbox::new(fresh_config(), SandboxId::new(), None)?;
        assert_eq!(sandbox.host_interaction_ip(), None);

        // A lease borrows its manager for `'static`, like the global one.
        let manager: &'static NetworkManager =
            Box::leak(Box::new(NetworkManager::new(false, 0, 0)));
        let lease = manager.allocate_test_lease()?;
        let expected = lease.host_interaction_ip;
        sandbox.resources.network_slot = Some(lease);

        assert_eq!(sandbox.host_interaction_ip(), Some(expected));
        let lease = sandbox
            .resources
            .network_slot
            .take()
            .expect("network slot should still be present");
        lease.release()?;
        Ok(())
    }

    #[test]
    fn work_rootfs_path_uses_overlaybd_symlink_path() -> Result<()> {
        let sandbox = FirecrackerSandbox::new(overlaybd_config(), SandboxId::new(), None)?;
        assert_eq!(
            sandbox.work_rootfs_path(),
            sandbox.work_dir.path().join("user-rootfs")
        );
        Ok(())
    }

    #[test]
    fn build_drives_boot_arg_uses_custom_mount_path() -> Result<()> {
        let drives = vec![
            ExtraDrive::try_new_overlaybd_with_mount_path(
                "data",
                "/tmp/data-image.json",
                true,
                "/workspace/data",
                None::<std::path::PathBuf>,
            )?,
            ExtraDrive::try_new_overlaybd("logs", "/tmp/logs-image.json", true)?,
        ];

        assert_eq!(
            build_drives_boot_arg(&drives),
            Some("agentenv_drives=vdc:/workspace/data,vdd:/mnt/logs".to_string())
        );
        Ok(())
    }

    #[test]
    fn build_drives_boot_arg_includes_sub_path() -> Result<()> {
        let drives = vec![ExtraDrive::try_new_overlaybd_with_mount_path(
            "data",
            "/tmp/data-image.json",
            true,
            "/mnt/data",
            Some("sub/dir"),
        )?];

        assert_eq!(
            build_drives_boot_arg(&drives),
            Some("agentenv_drives=vdc:/mnt/data:sub/dir".to_string())
        );
        Ok(())
    }

    #[test]
    fn build_drives_boot_arg_omits_drives_mounted_after_boot() -> Result<()> {
        let drives = vec![
            ExtraDrive::try_new_overlaybd("image", "/tmp/image.json", true)?
                .with_volume_snapshot_output_dir(None),
        ];

        assert_eq!(build_drives_boot_arg(&drives), None);
        Ok(())
    }

    #[test]
    fn fresh_slot_drives_precede_volumes() -> Result<()> {
        let work_base = TempDir::new()?;
        let volume = ExtraDrive::try_new_overlaybd("volume", "/tmp/volume-image.json", false)?
            .with_volume_snapshot_output_dir(None);
        let slot_drive = ExtraDrive::try_new_overlaybd("data", "/tmp/data-image.json", false)?
            .with_kind(ExtraDriveKind::LaunchSlot);
        let mut config = fresh_config();
        config.common.sandbox.work_base_dir = Some(work_base.path().to_path_buf());
        config.common.sandbox.extra_drives = vec![volume.clone(), slot_drive.clone()];

        let sandbox = FirecrackerSandbox::new(config, SandboxId::new(), None)?;

        let common = sandbox.driver.launch.common();
        assert_eq!(common.physical_extra_drive_count, 0);
        assert_eq!(common.sandbox.extra_drives, vec![slot_drive, volume]);
        Ok(())
    }

    #[test]
    fn snapshot_launch_adds_drives_after_committed_slot_drives() -> Result<()> {
        let committed_drive = ExtraDrive::Overlaybd {
            drive_id: "data".to_owned(),
            image_config_path: "/tmp/data-image.json".into(),
            layers: None,
            read_only: false,
            virtual_size: Some(4096),
            mount_path: ExtraDrive::default_mount_path("data"),
            sub_path: None,
            snapshot_output_dir: None,
            kind: crate::sandbox::ExtraDriveKind::Physical,
        };
        let snapshot = crate::snapshot::SnapshotHandle::record_from_test_slot_drive_manifest(
            SnapshotRecord::mock_ready(SnapshotManifest::mock()),
            &[committed_drive],
        );
        let volume = ExtraDrive::try_new_overlaybd("volume", "/tmp/volume-image.json", false)?
            .with_volume_snapshot_output_dir(None);
        let launch_config = SandboxLaunchConfig {
            sandbox_id: SandboxId::new(),
            snapshot_id: "tpl-test".to_string(),
            extra_drives: vec![volume.clone()],
            ..SandboxLaunchConfig::default()
        };

        let snapshot_config =
            FirecrackerSandbox::snapshot_config_for_launch(&snapshot, &launch_config)?;

        assert_eq!(snapshot_config.common.physical_extra_drive_count, 0);
        assert_eq!(
            snapshot_config
                .common
                .sandbox
                .extra_drives
                .iter()
                .map(ExtraDrive::kind)
                .collect::<Vec<_>>(),
            vec![ExtraDriveKind::LaunchSlot, ExtraDriveKind::Volume]
        );
        assert_eq!(
            initial_guest_drive_mounts_for_snapshot_launch(&snapshot_config, &launch_config),
            vec![(1, volume.clone())]
        );

        let free_slots = snapshot.manifest.runtime_manifest().free_drive_slots();
        let too_many = SandboxLaunchConfig {
            extra_drives: vec![volume.clone(); free_slots + 1],
            ..launch_config.clone()
        };
        assert!(FirecrackerSandbox::snapshot_config_for_launch(&snapshot, &too_many).is_err());

        let slot_drive = ExtraDrive::try_new_overlaybd("logs", "/tmp/logs-image.json", false)?
            .with_kind(ExtraDriveKind::LaunchSlot);
        for extra_drives in [
            vec![ExtraDrive::try_new_overlaybd(
                "logs",
                "/tmp/logs-image.json",
                false,
            )?],
            vec![volume, slot_drive],
        ] {
            let invalid = SandboxLaunchConfig {
                extra_drives,
                ..launch_config.clone()
            };
            assert!(FirecrackerSandbox::snapshot_config_for_launch(&snapshot, &invalid).is_err());
        }
        Ok(())
    }

    #[test]
    fn from_snapshot_merges_launch_env_over_snapshot_env() -> Result<()> {
        let mut snapshot_env_vars = HashMap::new();
        snapshot_env_vars.insert("FROM_SNAPSHOT".to_string(), "true".to_string());
        snapshot_env_vars.insert("SHARED_KEY".to_string(), "snapshot".to_string());
        let record = SnapshotRecord {
            id: crate::snapshot::SnapshotId::generate(),
            snapshot_type: crate::snapshot::SnapshotPlacement::Distributed,
            owner_node_id: None,
            ..SnapshotRecord {
                config: crate::snapshot::SnapshotConfig {
                    context: crate::snapshot::CommandContext::new(snapshot_env_vars, "/"),
                    ..crate::snapshot::SnapshotConfig::mock()
                },
                ..SnapshotRecord::mock_ready(SnapshotManifest::mock())
            }
        };
        let snapshot = crate::snapshot::SnapshotHandle::record_from_test_manifest(record, &[]);
        let launch_config = SandboxLaunchConfig {
            team_id: crate::types::TeamId::new(42).unwrap(),
            env_vars: Some(HashMap::from([
                ("FROM_LAUNCH".to_string(), "true".to_string()),
                ("SHARED_KEY".to_string(), "launch".to_string()),
            ])),
            sandbox_id: SandboxId::new(),
            snapshot_id: "tpl-test".to_string(),
            network: None,
            extra_mmds: serde_json::Map::new(),
            extra_drives: Vec::new(),
            extra_drives_in_snapshot: false,
            custom_extension_params: None,
            user_metadata: None,
            envd_access_token: None,
        };

        let snapshot_config =
            FirecrackerSandbox::snapshot_config_for_launch(&snapshot, &launch_config)
                .expect("snapshot launch config should merge env vars");
        let team_id = snapshot_config.common.sandbox.team_id;
        assert_eq!(team_id, launch_config.team_id);
        let env_vars = snapshot_config
            .common
            .sandbox
            .env_vars
            .as_ref()
            .expect("env vars should be present after merge");
        assert_eq!(env_vars.get("FROM_SNAPSHOT"), Some(&"true".to_string()));
        assert_eq!(env_vars.get("FROM_LAUNCH"), Some(&"true".to_string()));
        assert_eq!(env_vars.get("SHARED_KEY"), Some(&"launch".to_string()));
        Ok(())
    }

    /// Build custom extension params from a JSON object literal.
    fn params(value: serde_json::Value) -> CustomExtensionParams {
        value
            .as_object()
            .expect("params must be a JSON object")
            .clone()
    }

    #[test]
    fn from_snapshot_custom_extension_params_launch_overrides_snapshot() -> Result<()> {
        let record = SnapshotRecord {
            id: crate::snapshot::SnapshotId::generate(),
            snapshot_type: crate::snapshot::SnapshotPlacement::Distributed,
            owner_node_id: None,
            ..SnapshotRecord {
                config: crate::snapshot::SnapshotConfig {
                    custom_extension_params: Some(params(serde_json::json!({"from": "snapshot"}))),
                    ..crate::snapshot::SnapshotConfig::mock()
                },
                ..SnapshotRecord::mock_ready(SnapshotManifest::mock())
            }
        };
        let snapshot = crate::snapshot::SnapshotHandle::record_from_test_manifest(record, &[]);

        // Launch-provided value wins over the snapshot-persisted one.
        let launch_config = SandboxLaunchConfig {
            sandbox_id: SandboxId::new(),
            snapshot_id: "tpl-test".to_string(),
            custom_extension_params: Some(params(serde_json::json!({"from": "launch"}))),
            ..SandboxLaunchConfig::default()
        };
        let snapshot_config =
            FirecrackerSandbox::snapshot_config_for_launch(&snapshot, &launch_config)?;
        assert_eq!(
            snapshot_config.common.sandbox.custom_extension_params,
            Some(params(serde_json::json!({"from": "launch"})))
        );

        // Without a launch value, the snapshot's persisted config is inherited.
        let launch_config = SandboxLaunchConfig {
            sandbox_id: SandboxId::new(),
            snapshot_id: "tpl-test".to_string(),
            ..SandboxLaunchConfig::default()
        };
        let snapshot_config =
            FirecrackerSandbox::snapshot_config_for_launch(&snapshot, &launch_config)?;
        assert_eq!(
            snapshot_config.common.sandbox.custom_extension_params,
            Some(params(serde_json::json!({"from": "snapshot"})))
        );
        Ok(())
    }
    #[test]
    fn concurrent_drive_capture_preserves_terminal_failure_in_either_completion_order() {
        for terminal_first in [false, true] {
            let recoverable = Err(anyhow::anyhow!("drive not ready"));
            let terminal =
                Err(SandboxCaptureError::terminal(anyhow::anyhow!("upper consumed")).into());
            let results = if terminal_first {
                vec![terminal, recoverable]
            } else {
                vec![recoverable, terminal]
            };
            let error = finish_drive_capture::<ExtraDrive>(results).expect_err("capture must fail");
            assert!(error
                .downcast_ref::<SandboxCaptureError>()
                .is_some_and(SandboxCaptureError::is_terminal));
        }
    }

    #[test]
    fn from_snapshot_user_metadata_is_launch_only() -> Result<()> {
        let record = SnapshotRecord {
            id: crate::snapshot::SnapshotId::generate(),
            config: crate::snapshot::SnapshotConfig {
                source: crate::snapshot::SnapshotSource::Sandbox {
                    source_sandbox_id: "source-sandbox".to_string(),
                    source_sandbox_metadata: Some(HashMap::from([(
                        "team".to_string(),
                        "source".to_string(),
                    )])),
                },
                ..crate::snapshot::SnapshotConfig::mock()
            },
            ..SnapshotRecord::mock_ready(SnapshotManifest::mock())
        };
        let snapshot = crate::snapshot::SnapshotHandle::record_from_test_manifest(record, &[]);

        // Launch-provided metadata is delivered to the hooks.
        let launch_config = SandboxLaunchConfig {
            sandbox_id: SandboxId::new(),
            snapshot_id: "tpl-test".to_string(),
            user_metadata: Some(HashMap::from([("team".to_string(), "alpha".to_string())])),
            ..SandboxLaunchConfig::new(SandboxId::new(), "tpl-test")
        };
        let snapshot_config =
            FirecrackerSandbox::snapshot_config_for_launch(&snapshot, &launch_config)?;
        assert_eq!(
            snapshot_config.common.sandbox.user_metadata,
            Some(HashMap::from([("team".to_string(), "alpha".to_string())]))
        );

        // Without a launch value, metadata stays empty: it is never
        // inherited from the source snapshot.
        let launch_config = SandboxLaunchConfig {
            sandbox_id: SandboxId::new(),
            snapshot_id: "tpl-test".to_string(),
            ..SandboxLaunchConfig::new(SandboxId::new(), "tpl-test")
        };
        let snapshot_config =
            FirecrackerSandbox::snapshot_config_for_launch(&snapshot, &launch_config)?;
        assert_eq!(snapshot_config.common.sandbox.user_metadata, None);
        Ok(())
    }

    fn test_sandbox_with_mock_api(root: &Path, socket_path: PathBuf) -> Result<FirecrackerSandbox> {
        let mut config = FirecrackerSandboxConfig::new(
            PathBuf::from("/bin/true"),
            PathBuf::from("/dev/null"),
            "0.1.1".to_string(),
            root.join("image.json"),
        );
        config.common.clear_dirty_pages = true;
        let mut sandbox = FirecrackerSandbox::new(config, SandboxId::new(), Some(root))?;
        sandbox
            .driver
            .fc_instance
            .redirect_api_for_test(socket_path);
        Ok(sandbox)
    }

    fn spawn_mock_fc_api(
        socket: &Path,
        expected: Vec<(&'static str, &'static str, &'static str, &'static str)>,
    ) -> Result<tokio::task::JoinHandle<()>> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::UnixListener::bind(socket)?;
        Ok(tokio::spawn(async move {
            for (method, path, status, body) in expected {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 1024];
                let n = stream.read(&mut buf).await.unwrap();
                let req_line = std::str::from_utf8(&buf[..n])
                    .unwrap()
                    .lines()
                    .next()
                    .unwrap();
                let mut parts = req_line.split_whitespace();
                assert_eq!((parts.next(), parts.next()), (Some(method), Some(path)));
                let reply = format!(
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(reply.as_bytes()).await.unwrap();
                let _ = stream.shutdown().await;
            }
        }))
    }

    #[tokio::test]
    async fn resume_clear_lifecycle_handles_success_recovery_and_unsupported() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let socket = temp.path().join("mock-fc.sock");
        let server = spawn_mock_fc_api(
            &socket,
            vec![
                // 1) PendingClear -> PUT clear + PATCH Resumed
                ("PUT", "/vm/dirty-memory-ranges/clear", "204 No Content", ""),
                ("PATCH", "/vm", "204 No Content", ""),
                // 2) recover_capture_error revokes PendingClear -> PATCH Resumed only
                ("PATCH", "/vm", "204 No Content", ""),
                // 3) Unsupported 404 -> degrades cleanly + PATCH Resumed
                (
                    "PUT",
                    "/vm/dirty-memory-ranges/clear",
                    "404 Not Found",
                    r#"{"fault_message":"not found"}"#,
                ),
                ("PATCH", "/vm", "204 No Content", ""),
            ],
        )?;

        let mut sandbox = test_sandbox_with_mock_api(temp.path(), socket)?;
        sandbox.driver.pause_memory_clear_state = PauseMemoryClearState::PendingClear;
        sandbox.resume().await?;
        assert_eq!(
            sandbox.driver.pause_memory_clear_state,
            PauseMemoryClearState::Idle
        );

        sandbox.driver.pause_memory_clear_state = PauseMemoryClearState::PendingClear;
        let err = sandbox
            .driver
            .recover_capture(SandboxCaptureError::recoverable(anyhow::anyhow!(
                "transient failure"
            )))
            .await;
        assert!(!err.is_terminal());
        assert_eq!(
            sandbox.driver.pause_memory_clear_state,
            PauseMemoryClearState::Idle
        );

        sandbox.driver.pause_memory_clear_state = PauseMemoryClearState::PendingClear;
        sandbox.resume().await?;
        server.await?;
        assert!(!sandbox.driver.clear_policy.is_active());
        Ok(())
    }

    #[tokio::test]
    async fn resume_poisons_instance_when_clear_fails_and_blocks_retry_or_capture() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let socket = temp.path().join("mock-fc-fail.sock");
        let server = spawn_mock_fc_api(
            &socket,
            vec![(
                "PUT",
                "/vm/dirty-memory-ranges/clear",
                "500 Internal Server Error",
                r#"{"fault_message":"partial KVM dirty-log failure"}"#,
            )],
        )?;

        let mut sandbox = test_sandbox_with_mock_api(temp.path(), socket)?;
        sandbox.driver.pause_memory_clear_state = PauseMemoryClearState::PendingClear;
        assert!(format!("{:#}", sandbox.resume().await.unwrap_err())
            .contains("partial KVM dirty-log failure"));
        assert_eq!(
            sandbox.driver.pause_memory_clear_state,
            PauseMemoryClearState::BaselinePoisoned
        );
        assert!(sandbox.resume().await.is_err());
        assert!(SandboxBackend::pause(&mut sandbox)
            .await
            .unwrap_err()
            .is_terminal());
        assert!(sandbox
            .capture_snapshot(
                crate::snapshot::SnapshotId::generate(),
                SnapshotPlacement::Local
            )
            .await
            .unwrap_err()
            .is_terminal());
        server.await?;
        sandbox.stop().await?;
        assert_eq!(
            sandbox.driver.pause_memory_clear_state,
            PauseMemoryClearState::Idle
        );
        Ok(())
    }

    #[tokio::test]
    async fn deferred_memory_layer_reclaim_runs_after_resume_and_drains_on_stop() -> Result<()> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let temp = tempfile::tempdir()?;
        let runtime = temp.path().join("runtime");
        let mem_dir = runtime.join("mem_overlaybd");
        std::fs::create_dir_all(&mem_dir)?;
        let (old1, old2, kept) = (
            mem_dir.join("layer-old-1.commit"),
            mem_dir.join("layer-old-2.commit"),
            mem_dir.join("layer-new.commit"),
        );
        std::fs::write(&old1, b"old1")?;
        std::fs::write(&old2, b"old2")?;
        std::fs::write(&kept, b"kept")?;

        let socket = temp.path().join("mock-fc-reclaim.sock");
        let listener = tokio::net::UnixListener::bind(&socket)?;
        let check = old1.clone();
        let server = tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 256];
            let _ = s.read(&mut buf).await;
            let existed = check.exists();
            let _ = s
                .write_all(
                    b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await;
            existed
        });

        let retained = LayerChain::from(vec![crate::layer::LayerSource::File(
            overlaybd::layer::LayerFile::sealed_sparse(kept.clone(), uuid::Uuid::new_v4()),
        )]);
        let mut sandbox = test_sandbox_with_mock_api(temp.path(), socket)?;
        sandbox
            .driver
            .pending_memory_layer_reclaims
            .push(DeferredMemoryLayerReclaim {
                anchor_config_path: runtime.join("mem_image.json"),
                previous: vec![old1.clone()],
                retained: retained.clone(),
            });

        sandbox.resume().await?;
        assert!(
            server.await?,
            "old layer must not be unlinked before Firecracker resumes"
        );
        assert!(sandbox.driver.pending_memory_layer_reclaims.is_empty());

        sandbox
            .driver
            .pending_memory_layer_reclaims
            .push(DeferredMemoryLayerReclaim {
                anchor_config_path: runtime.join("mem_image.json"),
                previous: vec![old2.clone()],
                retained,
            });
        sandbox.stop().await?;
        assert!(!old1.exists() && !old2.exists() && kept.exists());
        Ok(())
    }
}

//! Shared helpers for recording the first memory reads during snapshot restore.
//! Each backend boots and stops its own temporary VM. The publisher converts
//! the resulting trace into a startup manifest, or proceeds without one if
//! recording fails.

use anyhow::{Context, Result};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tracing::{debug, info, warn};
use uvm_ublk_daemon::protocol::PackRecordingState;

use crate::cfg::ConfigManager;
use crate::sandbox::ublk::UblkDeviceManager;
use crate::snapshot::MEMORY_STARTUP_TRACE_ARTIFACT;

/// Recording is opt-in for every repository backend. The publisher selects
/// the durable manifest destination appropriate to its backend.
pub(crate) fn recording_enabled_for(config: &crate::cfg::SnapshotConfig) -> bool {
    config.memory_startup_pack.enabled
}

/// Prepare a private memory image config before the backend boots its recording VM.
pub(super) async fn prepare_recording(src: &Path, snapshot_dir: &Path) -> Option<PathBuf> {
    if !recording_enabled_for(&ConfigManager::global_config().snapshot) {
        return None;
    }
    info!(dir = %snapshot_dir.display(), "startup pack recording started");
    match derive_recording_mem_config(src, snapshot_dir).await {
        Ok(path) => Some(path),
        Err(error) => {
            warn!(%error, "startup pack: derive recording mem config failed");
            None
        }
    }
}

/// Called after the backend has stopped the VM, including on startup failure.
pub(super) async fn finish_recording(
    snapshot_dir: &Path,
    recording_config: &Path,
    succeeded: bool,
) -> Option<PathBuf> {
    let trace_path = snapshot_dir.join(MEMORY_STARTUP_TRACE_ARTIFACT);
    if !succeeded {
        cleanup_pack_files(&trace_path, recording_config).await;
        return None;
    }
    if let Err(error) = tokio::fs::remove_file(recording_config).await {
        debug!(%error, "startup pack: remove derived recording config failed");
    }
    info!(path = %trace_path.display(), "startup trace recorded");
    Some(trace_path)
}

/// Only the daemon status wait is bounded by the recording budget. The caller
/// owns the VM and stops it after this returns, even on timeout or shutdown.
pub(super) async fn wait_for_recording(dev_id: u32) -> bool {
    let budget_secs = ConfigManager::global_config()
        .snapshot
        .memory_startup_pack
        .record_budget_secs;
    let phase_t0 = std::time::Instant::now();
    info!("startup pack: recording VM started; status wait begins");
    let wait = async {
        loop {
            match UblkDeviceManager::global()
                .pack_recording_status(dev_id)
                .await
            {
                Ok(PackRecordingState::Done { pages, bytes, .. }) => {
                    break Some((pages, bytes));
                }
                Ok(PackRecordingState::Failed { reason }) => {
                    warn!(%reason, "startup pack: daemon recording failed");
                    break None;
                }
                Ok(PackRecordingState::Recording) => {}
                Err(error) => {
                    warn!(%error, "startup pack: recording status poll failed");
                    break None;
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    };
    let outcome = tokio::select! {
        outcome = tokio::time::timeout(Duration::from_secs(budget_secs), wait) => {
            match outcome {
                Ok(done) => WaitOutcome::Done(done),
                Err(_) => WaitOutcome::Timeout,
            }
        }
        _ = crate::snapshot::startup_pack::startup_manifest_abort_notify() => {
            WaitOutcome::Shutdown
        }
    };
    info!(
        elapsed_ms = phase_t0.elapsed().as_millis() as u64,
        "startup pack: status wait ended"
    );

    // Bound the abort RPC so an unresponsive daemon cannot prevent VM teardown.
    let succeeded = matches!(outcome, WaitOutcome::Done(Some(_)));
    if !succeeded {
        let abort = async {
            if let Err(error) = UblkDeviceManager::global()
                .abort_pack_recording(dev_id)
                .await
            {
                warn!(%error, "startup pack: abort recording failed");
            }
        };
        let _ = tokio::time::timeout(Duration::from_secs(3), abort).await;
    }
    match outcome {
        WaitOutcome::Done(Some((pages, bytes))) => {
            debug!(pages, bytes, "startup pack recording finished");
            true
        }
        WaitOutcome::Done(None) => false,
        WaitOutcome::Timeout => {
            warn!(budget_secs, "startup pack: recording budget exceeded");
            false
        }
        WaitOutcome::Shutdown => false,
    }
}

enum WaitOutcome {
    Done(Option<(u32, u64)>),
    Timeout,
    Shutdown,
}

async fn cleanup_pack_files(trace_path: &Path, recording_config: &Path) {
    let mut tmp = trace_path.as_os_str().to_owned();
    tmp.push(".tmp");
    for path in [trace_path, Path::new(&tmp), recording_config] {
        if let Err(error) = tokio::fs::remove_file(path).await {
            if error.kind() != std::io::ErrorKind::NotFound {
                debug!(%error, path = %path.display(), "startup pack: cleanup remove failed");
            }
        }
    }
}

/// Derive a recording variant of the captured memory image config: same
/// lowers, background download force-disabled. Recording-time foreground
/// reads are still allowed (chain snapshots have remote parents fetched
/// on demand), but nothing should trigger a background bulk download.
async fn derive_recording_mem_config(src: &Path, snapshot_dir: &Path) -> Result<PathBuf> {
    let raw = tokio::fs::read(src)
        .await
        .with_context(|| format!("read memory image config {}", src.display()))?;
    let mut image_config: overlaybd::config::ImageConfig =
        serde_json::from_slice(&raw).context("parse memory image config")?;
    image_config.download_override = Some(overlaybd::config::DownloadConfig {
        enable: false,
        ..Default::default()
    });
    let derived = snapshot_dir.join("mem_image.pack-rec.json");
    tokio::fs::write(&derived, serde_json::to_vec_pretty(&image_config)?)
        .await
        .with_context(|| format!("write recording mem config {}", derived.display()))?;
    Ok(derived)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cfg::SnapshotRepositoryBackendKind;

    #[tokio::test]
    async fn finish_recording_keeps_only_successful_traces() -> Result<()> {
        let tmp = tempfile::TempDir::new()?;
        let config = tmp.path().join("mem_image.pack-rec.json");
        let trace = tmp.path().join(MEMORY_STARTUP_TRACE_ARTIFACT);
        let partial = tmp
            .path()
            .join(format!("{MEMORY_STARTUP_TRACE_ARTIFACT}.tmp"));
        for success in [true, false] {
            tokio::fs::write(&config, b"{}").await?;
            tokio::fs::write(&trace, b"trace").await?;
            if !success {
                tokio::fs::write(&partial, b"partial").await?;
            }
            let result = finish_recording(tmp.path(), &config, success).await;
            assert_eq!(result.as_ref(), success.then_some(&trace));
            assert_eq!(trace.exists(), success);
            assert!(!config.exists());
            assert!(!partial.exists());
        }
        Ok(())
    }

    #[tokio::test]
    async fn recording_mem_config_disables_background_download() -> Result<()> {
        let tmp = tempfile::TempDir::new()?;
        let src = tmp.path().join("mem_image.json");
        let image_config = overlaybd::config::ImageConfig {
            repo_blob_url: "https://example/v2/repo/blobs".into(),
            lowers: vec![overlaybd::config::LayerConfig {
                file: "/layers/a.commit".into(),
                digest: "sha256:a".into(),
                size: 4096,
                ..Default::default()
            }],
            ..Default::default()
        };
        tokio::fs::write(&src, serde_json::to_vec_pretty(&image_config)?).await?;

        let derived = derive_recording_mem_config(&src, tmp.path()).await?;

        assert_eq!(derived, tmp.path().join("mem_image.pack-rec.json"));
        let written: overlaybd::config::ImageConfig =
            serde_json::from_slice(&tokio::fs::read(&derived).await?)?;
        let download = written.download_override.expect("download override");
        assert!(!download.enable);
        assert_eq!(written.lowers.len(), 1);
        assert_eq!(written.lowers[0].digest, "sha256:a");
        Ok(())
    }

    #[test]
    fn recording_gate_uses_feature_enablement_for_all_backends() {
        fn startup_pack_config(enabled: bool) -> crate::cfg::SnapshotStartupPackConfig {
            crate::cfg::SnapshotStartupPackConfig {
                enabled,
                record_min_window_ms: 200,
                record_quiet_ms: 300,
                record_max_window_ms: 2000,
                record_budget_secs: 10,
                max_pack_bytes: 1 << 30,
                consume_enabled: false,
                consume_timeout_secs: 30,
            }
        }

        let default_config = crate::cfg::SnapshotConfig::default();
        assert!(
            !recording_enabled_for(&default_config),
            "feature must be off by default"
        );

        let posix_enabled = crate::cfg::SnapshotConfig {
            repository_backend: SnapshotRepositoryBackendKind::PosixFs,
            memory_startup_pack: startup_pack_config(true),
            ..Default::default()
        };
        assert!(
            recording_enabled_for(&posix_enabled),
            "enabled=true with posix_fs backend must record"
        );

        let oss_enabled = crate::cfg::SnapshotConfig {
            repository_backend: SnapshotRepositoryBackendKind::Oss,
            memory_startup_pack: startup_pack_config(true),
            ..Default::default()
        };
        assert!(
            recording_enabled_for(&oss_enabled),
            "enabled=true with oss backend must record"
        );

        let oss_disabled = crate::cfg::SnapshotConfig {
            repository_backend: SnapshotRepositoryBackendKind::Oss,
            memory_startup_pack: startup_pack_config(false),
            ..Default::default()
        };
        assert!(
            !recording_enabled_for(&oss_disabled),
            "enabled=false with oss backend must NOT record"
        );
    }
}

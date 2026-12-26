use std::collections::HashSet;
use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use anyhow::{bail, ensure, Context, Result};
use tempfile::TempDir;

use super::{SnapshotId, SnapshotRuntimeManifest};
use crate::cfg::ConfigManager;
use crate::image::attach_local_layer_locations;
use agentenv_domain::{WindowsBootKind, WindowsDiskFormat};

// This is a node-wide soft limit; avoid repeatedly walking all retained artifacts.
const USAGE_RECHECK_INTERVAL: Duration = Duration::from_secs(60);
static SNAPSHOT_USAGE: Mutex<Option<(Instant, std::io::Result<u64>)>> = Mutex::new(None);

fn snapshot_usage(
    root: &Path,
    last_check: &Mutex<Option<(Instant, std::io::Result<u64>)>>,
) -> Result<u64> {
    let mut last_check = last_check.lock().expect("snapshot usage mutex poisoned");
    if last_check
        .as_ref()
        .is_none_or(|(checked_at, _)| checked_at.elapsed() >= USAGE_RECHECK_INTERVAL)
    {
        let result = snapshot_disk_usage(root);
        *last_check = Some((Instant::now(), result));
    }
    match &last_check.as_ref().expect("usage was checked").1 {
        Ok(usage) => Ok(*usage),
        Err(error) => anyhow::bail!("scan snapshot disk usage under {}: {error}", root.display()),
    }
}

#[derive(Debug, thiserror::Error)]
#[error("snapshot quota exceeded under {root}: {usage} allocated bytes reached limit {limit}")]
pub struct SnapshotQuotaExceeded {
    root: PathBuf,
    usage: u64,
    limit: u64,
}

pub(crate) async fn create_snapshot_dir(id: &SnapshotId) -> Result<TempDir> {
    let config = &ConfigManager::global_config().snapshot;
    let root = config.local_root.clone();
    let limit = config.max_local_artifact_bytes;
    let id = id.clone();
    tokio::task::spawn_blocking(move || {
        if let Some(limit) = limit {
            check_snapshot_quota(&root, snapshot_usage(&root, &SNAPSHOT_USAGE)?, limit)?;
        }
        allocate_snapshot(&root, &id)
    })
    .await
    .context("allocate snapshot directory")?
}

fn check_snapshot_quota(root: &Path, usage: u64, limit: u64) -> Result<()> {
    if usage >= limit {
        return Err(SnapshotQuotaExceeded {
            root: root.to_path_buf(),
            usage,
            limit,
        }
        .into());
    }
    Ok(())
}

fn allocate_snapshot(root: &Path, id: &SnapshotId) -> Result<TempDir> {
    fs::create_dir_all(root)?;
    tempfile::Builder::new()
        .prefix(&id.to_string())
        .rand_bytes(0)
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(root)
        .with_context(|| format!("create snapshot {id} under {}", root.display()))
}

fn snapshot_disk_usage(root: &Path) -> std::io::Result<u64> {
    let mut pending = Vec::new();
    match fs::read_dir(root) {
        Ok(entries) => {
            for entry in entries {
                let entry = entry?;
                if SnapshotId::parse(&entry.file_name().to_string_lossy()).is_err() {
                    continue;
                }
                let kind = match entry.file_type() {
                    Ok(kind) => kind,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(error),
                };
                if kind.is_dir() {
                    pending.push(entry.path());
                }
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error),
    }
    let mut seen = HashSet::new();
    let mut total = 0u64;
    while let Some(path) = pending.pop() {
        let entries = match fs::read_dir(&path) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        for entry in entries {
            let entry = entry?;
            let metadata = match fs::symlink_metadata(entry.path()) {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            if metadata.is_dir() {
                pending.push(entry.path());
            } else if metadata.is_file() && seen.insert((metadata.dev(), metadata.ino())) {
                total = total.saturating_add(metadata.blocks() * 512);
            }
        }
    }
    Ok(total)
}

pub(crate) fn finish_snapshot(manifest: &mut SnapshotRuntimeManifest, root: &Path) -> Result<()> {
    manifest.validate_attached_drives()?;
    let windows_cold = match (
        manifest.backend.as_str(),
        manifest.stratovirt.as_ref(),
        manifest.windows.as_ref(),
    ) {
        ("stratovirt", Some(sv), None) => {
            ensure!(
                sv.profile.migration.format_version == 2,
                "unsupported StratoVirt snapshot format {}",
                sv.profile.migration.format_version
            );
            ensure!(
                sv.profile.memory_layout == "external",
                "StratoVirt native RAM snapshots are not supported"
            );
            ensure!(
                sv.profile.external_memory_bytes > 0,
                "StratoVirt external memory is missing"
            );
            ensure!(
                sv.memory_file.is_file(),
                "StratoVirt memory artifact is missing"
            );
            ensure!(
                !manifest.memory.layers.layers.is_empty(),
                "StratoVirt external RAM layers are missing"
            );
            false
        }
        ("stratovirt", Some(_), Some(_)) => {
            bail!("StratoVirt snapshot carries both Linux and Windows profiles")
        }
        ("stratovirt", None, Some(windows)) => {
            let profile = &windows.profile;
            ensure!(
                profile.format_version == 1 && profile.guest == "windows",
                "unsupported Windows snapshot profile"
            );
            ensure!(
                profile.arch == "aarch64"
                    && profile.machine == "virt"
                    && profile.virtualization_mode == "kvm",
                "Windows snapshot requires aarch64 virt KVM"
            );
            ensure!(
                windows.firmware.is_file() && windows.variables.is_file(),
                "Windows firmware or variables artifact is missing"
            );
            let memory = match profile.boot_kind {
                WindowsBootKind::Memory => {
                    ensure!(
                        profile.migration.is_some(),
                        "Windows memory profile is missing"
                    );
                    ensure!(
                        windows.state.as_ref().is_some_and(|p| p.is_file())
                            && windows.memory.as_ref().is_some_and(|p| p.is_file()),
                        "Windows migration artifacts are missing"
                    );
                    ensure!(
                        manifest.memory.layers.layers.is_empty(),
                        "Windows memory snapshot must not carry Linux memory layers"
                    );
                    true
                }
                WindowsBootKind::Cold => {
                    ensure!(
                        profile.migration.is_none(),
                        "Windows cold profile carries migration"
                    );
                    ensure!(
                        windows.state.is_none() && windows.memory.is_none(),
                        "Windows cold snapshot carries migration artifacts"
                    );
                    ensure!(
                        manifest.memory.layers.layers.is_empty(),
                        "Windows cold snapshot carries memory layers"
                    );
                    false
                }
            };
            ensure!(
                manifest.attached_drives.is_empty(),
                "Windows snapshot carries attached drives"
            );
            ensure!(
                matches!(
                    profile.disk.format,
                    WindowsDiskFormat::Qcow2 | WindowsDiskFormat::Raw
                ),
                "Windows templates require QCOW2 or RAW system disks"
            );
            ensure!(
                windows.disk.path.is_file(),
                "Windows disk artifact is missing: {}",
                windows.disk.path.display()
            );
            ensure!(
                manifest.rootfs.layers.layers.is_empty(),
                "Windows file disk must not carry rootfs layers"
            );
            !memory
        }
        ("stratovirt", None, None) => {
            bail!("StratoVirt snapshot is missing its profile")
        }
        (_, Some(_), _) => bail!("non-StratoVirt snapshot carries a StratoVirt profile"),
        (_, None, Some(_)) => bail!("non-StratoVirt snapshot carries a Windows profile"),
        _ => false,
    };
    if !windows_cold {
        ensure!(
            manifest.vm_state_path.is_file(),
            "snapshot VM state is missing"
        );
    }
    let root = fs::canonicalize(root).context("resolve snapshot directory")?;
    if !manifest.memory.layers.layers.is_empty() {
        manifest.memory.layers.finalize_retained_config(
            &manifest.memory.image_config_path,
            &root,
            attach_local_layer_locations,
        )?;
    }
    if !manifest.rootfs.layers.layers.is_empty() {
        manifest.rootfs.layers.finalize_retained_config(
            &manifest.rootfs.image_config_path,
            &root,
            attach_local_layer_locations,
        )?;
    }
    for drive in &mut manifest.attached_drives {
        drive.layers.finalize_retained_config(
            &drive.image_config_path,
            &root,
            attach_local_layer_locations,
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::image::cache::{ImageCacheService, OverlaybdLayerStore};
    use crate::layer::{LayerRef, LayerSource};
    use crate::snapshot::SnapshotHandle;
    use overlaybd::config::load_image_config;
    use overlaybd::layer::LayerFile;
    use std::os::unix::fs::FileExt;
    use std::sync::Arc;

    #[test]
    fn admission_counts_shared_snapshot_inodes_once_and_excludes_cache() -> Result<()> {
        let root = tempfile::tempdir()?;
        let id = SnapshotId::generate();
        let first = allocate_snapshot(root.path(), &id)?;
        assert_eq!(first.path(), root.path().join(id.to_string()));
        fs::write(first.path().join("layer"), [0u8; 4096])?;
        let second = allocate_snapshot(root.path(), &SnapshotId::generate())?;
        fs::hard_link(first.path().join("layer"), second.path().join("layer"))?;
        fs::create_dir(root.path().join("cache"))?;
        fs::write(root.path().join("cache/ignored"), [0u8; 8192])?;
        std::os::unix::fs::symlink(root.path().join("cache"), second.path().join("alias"))?;
        let usage = fs::metadata(first.path().join("layer"))?.blocks() * 512;
        assert_eq!(snapshot_disk_usage(root.path())?, usage);
        let rejected = check_snapshot_quota(root.path(), usage, usage).unwrap_err();
        assert!(rejected.downcast_ref::<SnapshotQuotaExceeded>().is_some());
        assert!(allocate_snapshot(root.path(), &id).is_err());
        assert!(first.path().join("layer").is_file());
        drop(first);
        assert_eq!(snapshot_disk_usage(root.path())?, usage);
        drop(second);
        assert_eq!(snapshot_disk_usage(root.path())?, 0);
        check_snapshot_quota(root.path(), snapshot_disk_usage(root.path())?, usage)?;
        Ok(())
    }

    #[test]
    fn admission_rechecks_usage_after_expiry_and_recovers_after_reclamation() -> Result<()> {
        let root = tempfile::tempdir()?;
        let last_check = Mutex::new(None);
        assert_eq!(snapshot_usage(root.path(), &last_check)?, 0);
        let snapshot = allocate_snapshot(root.path(), &SnapshotId::generate())?;
        fs::write(snapshot.path().join("layer"), [0u8; 4096])?;
        check_snapshot_quota(root.path(), snapshot_usage(root.path(), &last_check)?, 1)?;
        last_check.lock().unwrap().as_mut().unwrap().0 -= USAGE_RECHECK_INTERVAL;
        let usage = snapshot_usage(root.path(), &last_check)?;
        assert!(check_snapshot_quota(root.path(), usage, 1).is_err());
        drop(snapshot);
        assert_eq!(snapshot_usage(root.path(), &last_check)?, usage);
        last_check.lock().unwrap().as_mut().unwrap().0 -= USAGE_RECHECK_INTERVAL;
        check_snapshot_quota(root.path(), snapshot_usage(root.path(), &last_check)?, 1)?;
        Ok(())
    }

    #[test]
    fn failed_usage_scan_is_reused_without_admitting_from_an_expired_result() -> Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path().join("snapshots");
        let last_check = Mutex::new(None);
        assert_eq!(snapshot_usage(&path, &last_check)?, 0);
        last_check.lock().unwrap().as_mut().unwrap().0 -= USAGE_RECHECK_INTERVAL;
        fs::write(&path, b"not a directory")?;
        assert!(snapshot_usage(&path, &last_check).is_err());
        fs::remove_file(&path)?;
        assert!(snapshot_usage(&path, &last_check).is_err());
        last_check.lock().unwrap().as_mut().unwrap().0 -= USAGE_RECHECK_INTERVAL;
        assert_eq!(snapshot_usage(&path, &last_check)?, 0);
        Ok(())
    }

    #[test]
    fn completed_capture_owns_private_layers_without_pin_of_remote_cache() -> Result<()> {
        let source = tempfile::tempdir()?;
        let roots = tempfile::tempdir()?;
        let id = SnapshotId::generate();
        let directory = allocate_snapshot(roots.path(), &id)?;
        let mut manifest = crate::snapshot::mock::write_mock_built_artifacts(directory.path())?.2;
        let private = source.path().join("private.commit");
        let file = fs::File::create(&private)?;
        file.set_len(64 * 1024 * 1024)?;
        file.write_all_at(b"private data", 32 * 1024 * 1024)?;
        manifest.memory.layers = vec![
            LayerSource::Referenced {
                reference: LayerRef::External(crate::layer::ExternalLayer {
                    digest: "sha256:remote".into(),
                    size: 0,
                    repo_blob_url: "s3://bucket/layers".into(),
                }),
                local_file: None,
            },
            LayerSource::File(LayerFile::dense(private.clone(), uuid::Uuid::nil(), None)),
        ]
        .into();
        let inode = fs::metadata(&private)?.ino();
        let mut image = manifest.memory.layers.to_runtime_config();
        let cache = source.path().join("remote-cache");
        fs::create_dir(&cache)?;
        image.lowers[0].dir = cache.display().to_string();
        image.result_file = source
            .path()
            .join("runtime-result.json")
            .display()
            .to_string();
        image.download_override = Some(overlaybd::config::DownloadConfig {
            enable: true,
            concurrency: 3,
            ..Default::default()
        });
        image.record_trace_path = source.path().join("trace.log").display().to_string();
        fs::write(
            &manifest.rootfs.image_config_path,
            serde_json::to_vec_pretty(&image)?,
        )?;
        fs::remove_file(&manifest.memory.image_config_path)?;
        assert!(!manifest.memory.image_config_path.exists());
        finish_snapshot(&mut manifest, directory.path())?;
        let image = load_image_config(&manifest.memory.image_config_path)?;
        let store = ImageCacheService::shared_from_global_config();
        let crate::image::cache::OverlaybdLayerLocation::CacheDir(expected_cache) =
            store.layer_location("sha256:remote", 0, true)
        else {
            panic!("remote cache must remain reclaimable");
        };
        assert_eq!(Path::new(&image.lowers[0].dir), expected_cache);
        assert_ne!(expected_cache, cache);
        assert!(image.lowers[0].file.is_empty());
        assert!(image.result_file.is_empty());
        assert!(image.download_override.is_none());
        assert!(image.record_trace_path.is_empty());
        assert!(!image.acceleration_layer);
        let disk = load_image_config(&manifest.rootfs.image_config_path)?;
        assert!(disk.download_override.is_none());
        assert!(disk.record_trace_path.is_empty());
        let retained = Path::new(&image.lowers[1].file);
        assert!(retained.starts_with(directory.path()));
        assert_eq!(fs::metadata(retained)?.ino(), inode);
        let path = directory.path().to_path_buf();
        let snapshot = Arc::new(SnapshotHandle::new(id, manifest, directory));
        let reader = Arc::clone(&snapshot);
        drop(file);
        source.close()?;
        assert!(!cache.exists());
        drop(snapshot);
        let mut data = [0; 12];
        fs::File::open(retained)?.read_exact_at(&mut data, 32 * 1024 * 1024)?;
        assert_eq!(&data, b"private data");
        drop(reader);
        assert!(!path.exists());
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn completed_capture_preserves_sparse_layers_across_filesystems() -> Result<()> {
        let source = tempfile::tempdir_in("/tmp")?;
        let roots = tempfile::tempdir_in("/dev/shm")?;
        let directory = allocate_snapshot(roots.path(), &SnapshotId::generate())?;
        let mut manifest = crate::snapshot::mock::write_mock_built_artifacts(directory.path())?.2;
        let layer = source.path().join("private.commit");
        let file = fs::File::create(&layer)?;
        file.set_len(64 * 1024 * 1024)?;
        file.write_all_at(b"private data", 32 * 1024 * 1024)?;
        manifest.memory.layers = vec![LayerSource::File(LayerFile::dense(
            layer,
            uuid::Uuid::nil(),
            None,
        ))]
        .into();
        finish_snapshot(&mut manifest, directory.path())?;
        drop(file);
        source.close()?;
        let image = load_image_config(&manifest.memory.image_config_path)?;
        let retained = fs::File::open(&image.lowers[0].file)?;
        let mut data = [0; 12];
        retained.read_exact_at(&mut data, 32 * 1024 * 1024)?;
        assert_eq!(&data, b"private data");
        assert!(retained.metadata()?.blocks() * 512 < 1024 * 1024);
        assert_eq!(
            fs::metadata(directory.path())?.permissions().mode() & 0o777,
            0o700
        );
        Ok(())
    }
}

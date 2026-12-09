use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use overlaybd::config::UpperMode;
use uvm_ublk_daemon::CreateOverlaybdRuntimeDeviceRequest;

use crate::sandbox::config::MAX_EXTRA_DRIVES;
use crate::sandbox::ublk::{OverlaybdRuntimeHandle, UblkDeviceManager};
use crate::types::ExtraDrive;

#[derive(Clone, Debug)]
pub(crate) struct DriveMount {
    pub(crate) drive_id: String,
    pub(crate) attachment_path: PathBuf,
    pub(crate) read_only: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ExtraDrivePrepareMode {
    Fresh {
        allow_shrink: bool,
    },
    Snapshot,
    /// Reopen a paused sandbox's existing upper instead of building a runtime copy.
    Paused,
}

impl ExtraDrivePrepareMode {
    fn device_sizes(self, drive: &ExtraDrive) -> (Option<u64>, Option<u64>) {
        match self {
            Self::Fresh { .. } => {
                // For fresh launches, virtual_size mirrors rootfs_virtual_size:
                // it is the optional API-requested target size. The source/base
                // size is intentionally left unknown so the daemon can read it.
                (drive.virtual_size(), None)
            }
            Self::Snapshot | Self::Paused => {
                // Snapshot and paused launches use the actual block-device
                // size recorded in the saved state.
                (drive.virtual_size(), drive.virtual_size())
            }
        }
    }

    fn allow_shrink(self) -> bool {
        match self {
            Self::Fresh { allow_shrink } => allow_shrink,
            Self::Snapshot | Self::Paused => false,
        }
    }
}

/// Read-only drives in writable reserved slots, such as read-only volumes,
/// would have their superblock written by init's default mount. They are
/// mounted `ro,noload` through envd after boot instead, as on snapshot launches.
pub(crate) fn mounts_after_boot(drive: &ExtraDrive) -> bool {
    drive.uses_reserved_slot() && drive.read_only()
}

/// Build the `agentenv_drives=vdc:/mnt/data,vdd:/mnt/logs:sub/path` boot arg
/// for extra drives that init mounts. Returns `None` if there are none.
/// Drive letter mapping: vda = tools drive, vdb = user image, vdc = first extra drive.
/// Each entry is `vd<letter>:<mountPath>[:<subPath>]`, with optional
/// Kubernetes-style `subPath` semantics. API validation rejects `:` in both
/// `mountPath` and `subPath`, so the `:` separators are unambiguous.
pub(crate) fn build_drives_boot_arg(extra_drives: &[ExtraDrive]) -> Option<String> {
    assert!(
        extra_drives.len() <= MAX_EXTRA_DRIVES,
        "too many extra drives for guest naming: {} > {}",
        extra_drives.len(),
        MAX_EXTRA_DRIVES
    );
    let entries: Vec<String> = extra_drives
        .iter()
        .enumerate()
        .filter(|(_, drive)| !mounts_after_boot(drive))
        .map(|(i, drive)| {
            let dev_letter = (b'c' + i as u8) as char;
            let mut entry = format!("vd{}:{}", dev_letter, drive.mount_path().display());
            if let Some(sub_path) = drive.sub_path() {
                entry.push(':');
                entry.push_str(&sub_path.display().to_string());
            }
            entry
        })
        .collect();
    (!entries.is_empty()).then(|| format!("agentenv_drives={}", entries.join(",")))
}

/// Append devices as soon as they are acquired so sandbox stop owns rollback,
/// including failures that occur before the attachment is ready.
pub(crate) async fn prepare_extra_drives(
    extra_drives: &[ExtraDrive],
    global_config_path: &Path,
    sandbox_work_dir: &Path,
    storage_root: &Path,
    runtime_upper_mode: UpperMode,
    mode: impl Fn(usize) -> ExtraDrivePrepareMode,
    runtimes: &mut Vec<OverlaybdRuntimeHandle>,
) -> Result<Vec<DriveMount>> {
    let mut mounts = Vec::with_capacity(extra_drives.len());
    for (index, drive) in extra_drives.iter().enumerate() {
        let mode = mode(index);
        let layers =
            crate::sandbox::ublk::resolve_layer_chain(drive.image_config_path(), drive.layers())
                .await?;
        let runtime_dir = drive.runtime_dir(storage_root);
        let (requested_virtual_size, known_source_virtual_size) = mode.device_sizes(drive);
        let allow_shrink = mode.allow_shrink();
        let (image, source_root) =
            crate::sandbox::ublk::load_runtime_source(drive.image_config_path())?;
        let reuse_paused_runtime = matches!(mode, ExtraDrivePrepareMode::Paused)
            && (drive.read_only() || !image.upper.data.is_empty());
        let manager = UblkDeviceManager::global();
        let runtime_device = if reuse_paused_runtime {
            manager
                .open_overlaybd_runtime(
                    drive.image_config_path(),
                    global_config_path,
                    drive.virtual_size().context("paused drive size")?,
                    layers,
                )
                .await?
        } else {
            if matches!(
                mode,
                ExtraDrivePrepareMode::Snapshot | ExtraDrivePrepareMode::Paused
            ) && runtime_dir != source_root
            {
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
                        global_config: global_config_path,
                        runtime_dir: &runtime_dir,
                        read_only: drive.read_only(),
                        runtime_upper_mode,
                        requested_virtual_size,
                        known_source_virtual_size,
                        allow_shrink,
                    },
                    layers,
                )
                .await
                .context("create overlaybd extra drive runtime device")?
        };
        let symlink_name = drive.attachment_symlink_name();
        let symlink_path = sandbox_work_dir.join(&symlink_name);
        let device_path = runtime_device.device.device_path().to_path_buf();
        runtimes.push(runtime_device);
        std::os::unix::fs::symlink(&device_path, &symlink_path).with_context(|| {
            format!(
                "symlink extra drive {} -> {}",
                symlink_path.display(),
                device_path.display()
            )
        })?;
        mounts.push(DriveMount {
            drive_id: drive.drive_id().to_string(),
            attachment_path: PathBuf::from(symlink_name),
            read_only: drive.read_only(),
        });
    }
    Ok(mounts)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extra_drive_prepare_mode_maps_virtual_size_by_launch_phase() {
        let drive_without_size = ExtraDrive::try_new_overlaybd("data", "/tmp/image.json", true)
            .expect("drive should parse");
        assert_eq!(
            ExtraDrivePrepareMode::Fresh {
                allow_shrink: false
            }
            .device_sizes(&drive_without_size),
            (None, None)
        );
        assert_eq!(
            ExtraDrivePrepareMode::Snapshot.device_sizes(&drive_without_size),
            (None, None)
        );

        let sized = drive_without_size
            .try_with_virtual_size(2 * 1024 * 1024 * 1024)
            .expect("virtual size should parse");

        assert_eq!(
            ExtraDrivePrepareMode::Fresh { allow_shrink: true }.device_sizes(&sized),
            (Some(2 * 1024 * 1024 * 1024), None)
        );
        assert_eq!(
            ExtraDrivePrepareMode::Snapshot.device_sizes(&sized),
            (Some(2 * 1024 * 1024 * 1024), Some(2 * 1024 * 1024 * 1024))
        );
    }
}

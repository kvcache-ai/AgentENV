use std::collections::HashSet;
use std::path::{Path, PathBuf};

use anyhow::{bail, Result};

pub use agentenv_domain::{FIRECRACKER_BACKEND, STRATOVIRT_BACKEND};

use crate::layer::LayerChain;
use crate::types::{ExtraDrive, ExtraDriveKind};

/// Names a restore knows how to reach a VMM by.
const KNOWN_BACKENDS: &[&str] = &[FIRECRACKER_BACKEND, STRATOVIRT_BACKEND];

/// Node-local runtime artifact layout for a captured or resolved sandbox snapshot.
///
/// The shape is the same whichever VMM took the capture: one VM-state file,
/// an overlaybd image for the memory and one for the root filesystem, and a
/// descriptor per attached drive. `backend` names the VMM, so a factory can
/// refuse a snapshot it cannot restore.
///
/// All paths in the manifest should be absolute.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StratoVirtRuntimeArtifacts {
    pub profile: agentenv_domain::StratoVirtLinuxSnapshot,
    pub memory_file: PathBuf,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WindowsDiskRuntime {
    pub path: PathBuf,
    pub format: agentenv_domain::WindowsDiskFormat,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WindowsRuntimeArtifacts {
    pub profile: agentenv_domain::WindowsSnapshot,
    pub firmware: PathBuf,
    pub variables: PathBuf,
    pub disk: WindowsDiskRuntime,
    pub state: Option<PathBuf>,
    pub memory: Option<PathBuf>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotRuntimeManifest {
    /// The VMM which took the capture.
    pub backend: String,
    pub stratovirt: Option<StratoVirtRuntimeArtifacts>,
    pub windows: Option<WindowsRuntimeArtifacts>,
    pub vm_state_path: PathBuf,
    pub memory: SnapshotImageArtifacts,
    pub rootfs: SnapshotImageArtifacts,
    pub attached_drives: Vec<SnapshotAttachedDriveArtifacts>,
    /// Number of reserved virtio-block slots for launch-time drives.
    pub volume_drive_slots: usize,
    /// Number of attached drives represented by IDs in the Firecracker snapshot.
    /// Later attached drives occupy the first reserved slots, and launch-time
    /// drives use the slots that follow them.
    pub physical_extra_drive_count: usize,
    /// Runtime-only startup pack reference resolved from the committed
    /// record when consumption is enabled. It is absent for older snapshots,
    /// disabled consumption, and best-effort manifest resolution failures.
    pub memory_startup_pack: Option<crate::snapshot::ResolvedStartupPack>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotImageArtifacts {
    pub image_config_path: PathBuf,
    pub layers: LayerChain,
    pub virtual_size: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotAttachedDriveArtifacts {
    pub drive_id: String,
    pub read_only: bool,
    pub mount_path: PathBuf,
    pub sub_path: Option<PathBuf>,
    pub virtual_size: u64,
    pub image_config_path: PathBuf,
    pub layers: LayerChain,
}

impl SnapshotRuntimeManifest {
    pub(crate) fn validate_attached_drives(&self) -> Result<()> {
        let mut drive_ids = HashSet::with_capacity(self.attached_drives.len());
        for drive in &self.attached_drives {
            if !drive_ids.insert(drive.drive_id.as_str()) {
                bail!(
                    "duplicate attached drive id in publish request: {}",
                    drive.drive_id
                );
            }
            if drive.virtual_size == 0 {
                bail!(
                    "attached drive '{}' virtual_size must be non-zero",
                    drive.drive_id
                );
            }
        }
        Ok(())
    }

    /// Describe a capture `backend` wrote. Pass the backend's own name, one
    /// of the `*_BACKEND` constants, so a restore reaches the VMM which took
    /// it. A name no restore knows is refused here, before it reaches a
    /// published record.
    pub fn new(
        backend: &str,
        vm_state_path: impl Into<PathBuf>,
        mem_image_config_path: impl Into<PathBuf>,
        mem_virtual_size: u64,
        rootfs_image_config_path: impl Into<PathBuf>,
        rootfs_virtual_size: u64,
        attached_drives: &[ExtraDrive],
    ) -> Result<Self> {
        if !KNOWN_BACKENDS.contains(&backend) {
            bail!("backend '{backend}' names no VMM a restore can reach");
        }
        Self {
            backend: backend.to_string(),
            stratovirt: None,
            windows: None,
            vm_state_path: vm_state_path.into(),
            memory: SnapshotImageArtifacts {
                image_config_path: mem_image_config_path.into(),
                layers: LayerChain::default(),
                virtual_size: mem_virtual_size,
            },
            rootfs: SnapshotImageArtifacts {
                image_config_path: rootfs_image_config_path.into(),
                layers: LayerChain::default(),
                virtual_size: rootfs_virtual_size,
            },
            attached_drives: Vec::new(),
            volume_drive_slots: 0,
            physical_extra_drive_count: attached_drives
                .iter()
                .filter(|drive| !drive.uses_reserved_slot())
                .count(),
            memory_startup_pack: None,
        }
        .with_extra_drives(attached_drives)
    }

    /// Attached drives with their own Firecracker drive IDs. Snapshots created
    /// before reserved slots existed contain only such drives.
    pub fn effective_physical_extra_drive_count(&self) -> usize {
        if self.volume_drive_slots == 0 {
            self.attached_drives.len()
        } else {
            self.physical_extra_drive_count
        }
    }

    /// Reserved slots not occupied by attached drives.
    pub fn free_drive_slots(&self) -> usize {
        let slot_drives = self
            .attached_drives
            .len()
            .saturating_sub(self.effective_physical_extra_drive_count());
        self.volume_drive_slots.saturating_sub(slot_drives)
    }

    pub fn extra_drives(&self) -> Vec<ExtraDrive> {
        let physical_count = self.effective_physical_extra_drive_count();
        self.attached_drives
            .iter()
            .enumerate()
            .map(|(index, drive)| ExtraDrive::Overlaybd {
                drive_id: drive.drive_id.clone(),
                image_config_path: drive.image_config_path.clone(),
                layers: Some(drive.layers.clone()),
                read_only: drive.read_only,
                virtual_size: Some(drive.virtual_size),
                mount_path: crate::types::normalize_mount_path_for_drive(
                    &drive.drive_id,
                    drive.mount_path.clone(),
                )
                .unwrap_or_else(|_| ExtraDrive::default_mount_path(&drive.drive_id)),
                sub_path: drive.sub_path.clone(),
                snapshot_output_dir: None,
                kind: if index < physical_count {
                    ExtraDriveKind::Physical
                } else {
                    ExtraDriveKind::LaunchSlot
                },
            })
            .collect()
    }

    pub fn with_extra_drives(&self, extra_drives: &[ExtraDrive]) -> Result<Self> {
        let mut new = self.clone();
        new.attached_drives = extra_drives
            .iter()
            .map(|drive| {
                let virtual_size = drive.virtual_size().ok_or_else(|| {
                    anyhow::anyhow!(
                        "snapshot attached drive '{}' virtual size must be known",
                        drive.drive_id()
                    )
                })?;
                if virtual_size == 0 {
                    bail!(
                        "snapshot attached drive '{}' virtual size must be non-zero",
                        drive.drive_id()
                    );
                }
                Ok(SnapshotAttachedDriveArtifacts {
                    drive_id: drive.drive_id().to_string(),
                    read_only: drive.read_only(),
                    mount_path: drive.mount_path().to_path_buf(),
                    sub_path: drive.sub_path().map(Path::to_path_buf),
                    virtual_size,
                    image_config_path: drive.image_config_path().to_path_buf(),
                    layers: drive.layers().cloned().unwrap_or_default(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(new)
    }
}

#[cfg(test)]
#[doc(hidden)]
impl SnapshotRuntimeManifest {
    pub(crate) fn for_test(
        rootfs_virtual_size: u64,
        attached_drives: &[ExtraDrive],
    ) -> SnapshotRuntimeManifest {
        let mut manifest = SnapshotRuntimeManifest::new(
            FIRECRACKER_BACKEND,
            "vm_state.bin",
            "mem_image.json",
            0,
            "rootfs/image.json",
            rootfs_virtual_size,
            attached_drives,
        )
        .expect("test snapshot attached drive virtual size must be known");

        for drive in &mut manifest.attached_drives {
            drive.image_config_path = PathBuf::from("drives")
                .join(&drive.drive_id)
                .join("image.json");
        }
        manifest.volume_drive_slots = 4;

        manifest
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attached_drive_virtual_size_is_mapped_to_runtime_input() {
        let known = SnapshotAttachedDriveArtifacts {
            layers: Default::default(),
            drive_id: "data".to_string(),
            read_only: true,
            mount_path: PathBuf::from("/mnt/data"),
            sub_path: None,
            virtual_size: 4096,
            image_config_path: PathBuf::from("drives/data/image.json"),
        };

        let manifest = SnapshotRuntimeManifest {
            backend: FIRECRACKER_BACKEND.to_string(),
            stratovirt: None,
            windows: None,
            vm_state_path: PathBuf::from("vm_state.bin"),
            memory: SnapshotImageArtifacts {
                layers: Default::default(),
                image_config_path: PathBuf::from("mem_image.json"),
                virtual_size: 4096,
            },
            rootfs: SnapshotImageArtifacts {
                layers: Default::default(),
                image_config_path: PathBuf::from("rootfs/image.json"),
                virtual_size: 4096,
            },
            attached_drives: vec![known],
            volume_drive_slots: 0,
            physical_extra_drive_count: 1,
            memory_startup_pack: None,
        };

        let drives = manifest.extra_drives();
        assert_eq!(drives[0].virtual_size(), Some(4096));
    }

    #[test]
    fn new_rejects_attached_drive_without_virtual_size() {
        let drive = ExtraDrive::Overlaybd {
            layers: None,

            drive_id: "data".to_string(),
            image_config_path: PathBuf::from("/tmp/data/image.json"),
            read_only: true,
            mount_path: ExtraDrive::default_mount_path("data"),
            virtual_size: None,
            sub_path: None,
            snapshot_output_dir: None,
            kind: ExtraDriveKind::Physical,
        };

        let err = SnapshotRuntimeManifest::new(
            FIRECRACKER_BACKEND,
            "vm_state.bin",
            "mem_image.json",
            4096,
            "rootfs/image.json",
            4096,
            &[drive],
        )
        .expect_err("snapshot attached drive virtual size should be required");

        assert!(err.to_string().contains("virtual size must be known"));
    }

    #[test]
    fn with_extra_drives_rejects_zero_virtual_size() {
        let manifest = SnapshotRuntimeManifest::new(
            FIRECRACKER_BACKEND,
            "vm_state.bin",
            "mem_image.json",
            4096,
            "rootfs/image.json",
            4096,
            &[],
        )
        .expect("empty attached drives should be valid");
        let drive = ExtraDrive::Overlaybd {
            layers: None,

            drive_id: "data".to_string(),
            image_config_path: PathBuf::from("/tmp/data/image.json"),
            read_only: true,
            mount_path: ExtraDrive::default_mount_path("data"),
            virtual_size: Some(0),
            sub_path: None,
            snapshot_output_dir: None,
            kind: ExtraDriveKind::Physical,
        };

        let err = manifest
            .with_extra_drives(&[drive])
            .expect_err("snapshot attached drive virtual size should be non-zero");

        assert!(err.to_string().contains("virtual size must be non-zero"));
    }
}

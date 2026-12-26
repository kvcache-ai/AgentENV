//! Pure validation for persisted StratoVirt snapshot profiles.
use anyhow::{bail, ensure, Result};

use crate::virtualization::VirtualizationMode;
use agentenv_domain::{
    SnapshotConfig, SnapshotManifest, StratoVirtDevice, StratoVirtLinuxSnapshot, WindowsBootKind,
    WindowsDiskFormat, WindowsReadiness, WindowsSnapshot, STRATOVIRT_BACKEND,
};

pub(crate) const STRATOVIRT_PROFILE_VERSION: u32 = 2;
pub(crate) const STRATOVIRT_MEMORY_LAYOUT: &str = "external";

fn is_sha256_digest(value: &str) -> bool {
    let Some(hex) = value.strip_prefix("sha256:") else {
        return false;
    };
    hex.len() == 64
        && hex
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

pub(crate) fn validate_profile(
    profile: &StratoVirtLinuxSnapshot,
    committed: &SnapshotManifest,
    config: &SnapshotConfig,
) -> Result<()> {
    ensure!(
        profile.migration.format_version == STRATOVIRT_PROFILE_VERSION,
        "unsupported StratoVirt snapshot profile version {}",
        profile.migration.format_version
    );
    ensure!(
        profile.migration.arch == "aarch64",
        "StratoVirt snapshot requires aarch64"
    );
    ensure!(
        profile.migration.machine == "microvm",
        "StratoVirt snapshot requires microvm"
    );
    ensure!(
        profile.migration.virtualization_mode == "kvm",
        "StratoVirt snapshot requires kvm virtualization mode"
    );
    ensure!(
        config.virtualization_mode == VirtualizationMode::Kvm,
        "StratoVirt snapshot requires KVM node mode"
    );
    for (name, value) in [
        ("vmm_digest", &profile.migration.vmm_digest),
        ("cpu_profile", &profile.migration.cpu_profile),
        ("kernel_digest", &profile.kernel_digest),
        ("state.sha256", &profile.state.sha256),
        ("memory.sha256", &profile.memory.sha256),
    ] {
        ensure!(is_sha256_digest(value), "invalid StratoVirt {name} digest");
    }
    ensure!(
        profile.state.size > 0,
        "StratoVirt state size must be non-zero"
    );
    ensure!(
        profile.memory.size > 0,
        "StratoVirt memory metadata size must be non-zero"
    );
    ensure!(
        profile.control_plane_port > 0,
        "StratoVirt control_plane_port must be non-zero"
    );
    ensure!(
        profile.memory_layout == STRATOVIRT_MEMORY_LAYOUT,
        "unsupported StratoVirt memory layout '{}'; only external layered RAM is supported",
        profile.memory_layout
    );
    ensure!(
        profile.external_memory_bytes > 0,
        "unsupported StratoVirt native RAM snapshot"
    );
    let memory_bytes = u64::from(config.resources.memory_mib)
        .checked_mul(1024 * 1024)
        .ok_or_else(|| anyhow::anyhow!("StratoVirt memory size overflows"))?;
    ensure!(
        profile.external_memory_bytes == committed.memory_virtual_size
            && profile.external_memory_bytes == memory_bytes,
        "StratoVirt external memory size does not match snapshot resources"
    );
    ensure!(
        !committed.memory_layers.is_empty(),
        "StratoVirt snapshot is missing external RAM layers"
    );
    ensure!(
        !config
            .runtime_versions
            .tools_drive_version
            .trim()
            .is_empty(),
        "StratoVirt snapshot is missing tools drive version"
    );
    ensure!(
        committed.volume_drive_slots == 0,
        "StratoVirt snapshot must record zero FC volume slots"
    );
    validate_devices(profile, committed, config)?;
    Ok(())
}

fn normalize_mount_path(path: &str) -> String {
    if path.len() > 1 {
        path.trim_end_matches('/').to_string()
    } else {
        path.to_string()
    }
}

fn validate_devices(
    profile: &StratoVirtLinuxSnapshot,
    committed: &SnapshotManifest,
    config: &SnapshotConfig,
) -> Result<()> {
    ensure!(
        profile.devices.len() <= 4,
        "StratoVirt snapshot has too many block devices: {} > 4",
        profile.devices.len()
    );
    ensure!(
        profile.devices.len() >= 2,
        "StratoVirt snapshot is missing tools/rootfs devices"
    );
    ensure!(
        matches!(
            profile.devices[0],
            StratoVirtDevice::Tools { read_only: true }
        ),
        "StratoVirt first device must be read-only tools"
    );
    ensure!(
        matches!(profile.devices[1], StratoVirtDevice::Rootfs { .. }),
        "StratoVirt second device must be rootfs"
    );
    let attached: Vec<(String, String, bool)> = profile
        .devices
        .iter()
        .filter_map(|device| match device {
            StratoVirtDevice::Attached {
                drive_id,
                mount_path,
                read_only,
            } => Some((
                drive_id.clone(),
                normalize_mount_path(mount_path),
                *read_only,
            )),
            _ => None,
        })
        .collect();
    let volumes: Vec<(String, bool)> = profile
        .devices
        .iter()
        .filter_map(|device| match device {
            StratoVirtDevice::Volume {
                mount_path,
                read_only,
            } => Some((normalize_mount_path(mount_path), *read_only)),
            _ => None,
        })
        .collect();
    ensure!(
        attached.len() == committed.attached_drives.len()
            && volumes.len() == config.volume_snapshots.len(),
        "StratoVirt device inventory does not match snapshot attached drives/volumes"
    );
    ensure!(
        attached.len() == committed.physical_extra_drive_count,
        "StratoVirt physical_extra_drive_count does not match attached devices"
    );
    let mut attached_used = vec![false; committed.attached_drives.len()];
    for (drive_id, mount_path, read_only) in attached {
        let mut found = false;
        for (index, drive) in committed.attached_drives.iter().enumerate() {
            let agentenv_domain::CommittedAttachedDrive::Overlaybd {
                drive_id: committed_id,
                read_only: committed_read_only,
                mount_path: committed_mount_path,
                ..
            } = drive;
            if !attached_used[index]
                && committed_id == &drive_id
                && normalize_mount_path(&committed_mount_path.to_string_lossy()) == mount_path
                && *committed_read_only == read_only
            {
                attached_used[index] = true;
                found = true;
                break;
            }
        }
        ensure!(
            found,
            "StratoVirt attached device '{drive_id}' does not match snapshot drive"
        );
    }
    ensure!(
        attached_used.iter().all(|used| *used),
        "missing StratoVirt attached device"
    );
    let mut volume_used = vec![false; config.volume_snapshots.len()];
    for (mount_path, read_only) in volumes {
        let mut found = false;
        for (index, volume) in config.volume_snapshots.iter().enumerate() {
            let expected_read_only = volume.mode == crate::volume::VolumeMode::ReadOnly;
            if !volume_used[index]
                && normalize_mount_path(&volume.mount_path) == mount_path
                && expected_read_only == read_only
            {
                volume_used[index] = true;
                found = true;
                break;
            }
        }
        ensure!(
            found,
            "StratoVirt volume device at '{mount_path}' does not match captured volumes"
        );
    }
    ensure!(
        volume_used.iter().all(|used| *used),
        "missing StratoVirt volume device"
    );
    Ok(())
}

pub(crate) fn validate_windows(
    profile: &WindowsSnapshot,
    committed: &SnapshotManifest,
    config: &SnapshotConfig,
) -> Result<()> {
    ensure!(
        profile.format_version == 1,
        "unsupported Windows snapshot profile version {}",
        profile.format_version
    );
    ensure!(
        profile.guest == "windows",
        "Windows profile guest must be windows"
    );
    ensure!(
        profile.machine == "virt",
        "Windows snapshot requires machine virt"
    );
    ensure!(
        profile.arch == "aarch64",
        "Windows snapshot requires aarch64"
    );
    ensure!(
        profile.virtualization_mode == "kvm",
        "Windows snapshot requires kvm virtualization mode"
    );
    ensure!(
        config.virtualization_mode == VirtualizationMode::Kvm,
        "Windows snapshot requires KVM node mode"
    );
    for (name, value) in [
        ("firmware.sha256", &profile.firmware.sha256),
        ("variables.sha256", &profile.variables.sha256),
    ] {
        ensure!(is_sha256_digest(value), "invalid Windows {name} digest");
    }
    ensure!(
        profile.firmware.size > 0,
        "Windows firmware size must be non-zero"
    );
    ensure!(
        profile.variables.size > 0,
        "Windows variables size must be non-zero"
    );
    match profile.boot_kind {
        WindowsBootKind::Memory => {
            let migration = profile.migration.as_ref().ok_or_else(|| {
                anyhow::anyhow!("Windows memory snapshot is missing its migration profile")
            })?;
            for (name, value) in [
                ("migration.vmm_digest", &migration.vmm_digest),
                ("migration.cpu_profile", &migration.cpu_profile),
                ("migration.state.sha256", &migration.state.sha256),
                ("migration.memory.sha256", &migration.memory.sha256),
            ] {
                ensure!(is_sha256_digest(value), "invalid Windows {name} digest");
            }
            ensure!(
                migration.state.size > 0,
                "Windows state size must be non-zero"
            );
            ensure!(
                migration.memory.size > 0,
                "Windows memory size must be non-zero"
            );
        }
        WindowsBootKind::Cold => {
            ensure!(
                profile.migration.is_none(),
                "Windows cold snapshot must omit its migration profile"
            );
        }
    }
    ensure!(
        committed.memory_virtual_size == 0 && committed.memory_layers.is_empty(),
        "Windows snapshot must not carry Linux memory layers"
    );
    ensure!(
        committed.memory_startup.is_none(),
        "Windows snapshot must not carry a startup pack"
    );
    ensure!(
        committed.attached_drives.is_empty() && committed.physical_extra_drive_count == 0,
        "Windows snapshot must not carry arbitrary attached drives"
    );
    ensure!(
        committed.rootfs_virtual_size > 0,
        "Windows rootfs virtual size must be non-zero"
    );
    ensure!(
        matches!(
            profile.disk.format,
            WindowsDiskFormat::Qcow2 | WindowsDiskFormat::Raw
        ),
        "Windows templates require QCOW2 or RAW system disks"
    );
    let file = profile
        .disk
        .file
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("Windows file disk is missing its file digest"))?;
    ensure!(file.size > 0, "Windows disk file size must be non-zero");
    if profile.disk.format == WindowsDiskFormat::Raw {
        ensure!(
            file.size == committed.rootfs_virtual_size,
            "Windows RAW disk file size mismatch"
        );
    }
    ensure!(
        is_sha256_digest(&file.sha256),
        "invalid Windows disk file digest"
    );
    ensure!(
        committed.rootfs_layers.is_empty(),
        "Windows file disk must not carry rootfs layers"
    );
    match profile.readiness {
        WindowsReadiness::Probe => {
            ensure!(
                profile.envd_version.is_none() && profile.control_plane_port.is_none(),
                "Windows probe readiness must omit envd settings"
            );
            ensure!(
                profile.volumes.is_empty(),
                "Windows probe readiness must not carry volumes"
            );
            ensure!(
                config.runtime_versions.envd_version == "0.0.0",
                "Windows probe snapshot envd_version must be 0.0.0"
            );
        }
        WindowsReadiness::Envd => {
            let version = profile
                .envd_version
                .as_deref()
                .ok_or_else(|| anyhow::anyhow!("Windows envd readiness is missing envd_version"))?;
            ensure!(
                version != "0.0.0" && semver::Version::parse(version).is_ok(),
                "invalid Windows envd_version '{version}'"
            );
            let port = profile.control_plane_port.ok_or_else(|| {
                anyhow::anyhow!("Windows envd readiness is missing control_plane_port")
            })?;
            ensure!(port > 0, "Windows control_plane_port must be non-zero");
            ensure!(
                config.runtime_versions.envd_version == version,
                "Windows snapshot envd version differs from committed record"
            );
        }
    }
    ensure!(
        config.runtime_versions.kernel_version.is_empty()
            && config.runtime_versions.firecracker_version.is_empty()
            && config.runtime_versions.tools_drive_version.is_empty(),
        "Windows snapshot must keep Linux kernel, tools and FC version strings empty"
    );
    ensure!(
        profile.volumes.len() == config.volume_snapshots.len()
            && committed.volume_drive_slots == profile.volumes.len(),
        "Windows volume inventory does not match snapshot volumes"
    );
    let mut sorted_slots: Vec<u16> = profile.volumes.iter().map(|volume| volume.slot).collect();
    sorted_slots.sort_unstable();
    ensure!(
        sorted_slots
            .iter()
            .enumerate()
            .all(|(index, slot)| *slot as usize == index),
        "Windows volume slots must be contiguous from 0"
    );
    let mut used = vec![false; config.volume_snapshots.len()];
    for snapshot in &config.volume_snapshots {
        ensure!(
            snapshot.filesystem == crate::volume::VolumeFilesystem::Ntfs,
            "Windows snapshots require NTFS volumes"
        );
    }
    for volume in &profile.volumes {
        let mount_path = normalize_mount_path(&volume.mount_path);
        ensure!(
            mount_path.starts_with('/') && mount_path.len() > 1,
            "Windows volume mount path must be absolute"
        );
        let mut found = false;
        for (index, snapshot) in config.volume_snapshots.iter().enumerate() {
            if !used[index]
                && normalize_mount_path(&snapshot.mount_path) == mount_path
                && (snapshot.mode == crate::volume::VolumeMode::ReadOnly) == volume.read_only
            {
                used[index] = true;
                found = true;
                break;
            }
        }
        ensure!(
            found,
            "Windows volume at '{mount_path}' does not match captured volumes"
        );
    }
    ensure!(
        used.iter().all(|used| *used),
        "missing Windows volume entry"
    );
    Ok(())
}

pub(crate) fn validate_committed(
    committed: &SnapshotManifest,
    config: &SnapshotConfig,
) -> Result<()> {
    match (
        committed.backend.as_str(),
        committed.stratovirt.as_ref(),
        committed.windows.as_ref(),
    ) {
        (STRATOVIRT_BACKEND, Some(profile), None) => validate_profile(profile, committed, config),
        (STRATOVIRT_BACKEND, None, Some(profile)) => validate_windows(profile, committed, config),
        (STRATOVIRT_BACKEND, Some(_), Some(_)) => {
            bail!("StratoVirt snapshot carries both Linux and Windows profiles")
        }
        (STRATOVIRT_BACKEND, None, None) => {
            bail!("StratoVirt snapshot is missing its profile")
        }
        (_, Some(_), _) => bail!("non-StratoVirt snapshot carries a StratoVirt profile"),
        (_, _, Some(_)) => bail!("non-StratoVirt snapshot carries a Windows profile"),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::digest::sha256_digest;
    use crate::snapshot::{
        SnapshotImageArtifacts, SnapshotRuntimeManifest, StratoVirtRuntimeArtifacts,
    };
    use agentenv_domain::{
        CommittedAttachedDrive, LayerRef, ManagedLayerRef, SnapshotManifest, SnapshotVolume,
        StratoVirtBalloon, StratoVirtDevice, StratoVirtFileDigest, StratoVirtMigrationProfile,
        StratoVirtNetwork, VolumeMode,
    };
    use serde_json::json;

    fn example_manifest() -> SnapshotManifest {
        let digest = sha256_digest(b"fixture");
        serde_json::from_value(json!({
            "backend": "stratovirt",
            "memory_virtual_size": 536870912,
            "volume_drive_slots": 0,
            "physical_extra_drive_count": 1,
            "rootfs_layers": [],
            "memory_layers": [{"digest": digest, "size": 4096}],
            "attached_drives": [{
                "Overlaybd": {
                    "drive_id": "data",
                    "layers": [],
                    "read_only": true,
                    "virtual_size": 4194304,
                    "mount_path": "/mnt/data"
                }
            }],
            "stratovirt": {
                "migration": {
                    "format_version": 2,
                    "vmm_digest": digest,
                    "cpu_profile": digest,
                    "arch": "aarch64",
                    "machine": "microvm",
                    "virtualization_mode": "kvm"
                },
                "kernel_digest": digest,
                "control_plane_port": 49983,
                "memory_layout": "external",
                "external_memory_bytes": 536870912,
                "state": {"size": 8192, "sha256": digest},
                "memory": {"size": 4096, "sha256": digest},
                "devices": [
                    {"role": "tools", "read_only": true},
                    {"role": "rootfs", "read_only": false},
                    {"role": "attached", "drive_id": "data", "mount_path": "/mnt/data", "read_only": true},
                    {"role": "volume", "mount_path": "/mnt/work", "read_only": false}
                ],
                "network": {"id": "eth0", "mac": "06:00:AC:10:00:02"},
                "balloon": {"free_page_reporting": true, "deflate_on_oom": true}
            }
        }))
        .unwrap()
    }

    fn example_config() -> SnapshotConfig {
        let mut config = SnapshotConfig::mock();
        config.resources.memory_mib = 512;
        config.runtime_versions.tools_drive_version = "0.1.0".into();
        config.virtualization_mode = VirtualizationMode::Kvm;
        config.volume_snapshots = vec![SnapshotVolume {
            mount_path: "/mnt/work".into(),
            mode: VolumeMode::Exclusive,
            size_mb: 64,
            layers: vec![],
            filesystem: Default::default(),
        }];
        config
    }

    #[test]
    fn vmm_stratovirt_profile_roundtrip_and_validation() -> Result<()> {
        let manifest = example_manifest();
        assert_eq!(manifest.backend, STRATOVIRT_BACKEND);
        let profile = manifest.stratovirt.as_ref().expect("profile");
        assert_eq!(profile.migration.format_version, 2);
        assert_eq!(profile.devices.len(), 4);
        validate_committed(&manifest, &example_config())?;
        // JSON round-trip preserves exact profile shape.
        let value = serde_json::to_value(&manifest)?;
        let roundtrip: SnapshotManifest = serde_json::from_value(value)?;
        assert_eq!(
            roundtrip
                .stratovirt
                .as_ref()
                .unwrap()
                .migration
                .format_version,
            2
        );
        assert_eq!(
            roundtrip.stratovirt.as_ref().unwrap().devices[3],
            StratoVirtDevice::Volume {
                mount_path: "/mnt/work".into(),
                read_only: false
            }
        );
        Ok(())
    }

    #[test]
    fn vmm_stratovirt_profile_rejects_native_ram_and_bad_devices() {
        let mut manifest = example_manifest();
        manifest.stratovirt.as_mut().unwrap().memory_layout = "native".into();
        assert!(validate_committed(&manifest, &example_config()).is_err());

        let mut manifest = example_manifest();
        manifest.stratovirt.as_mut().unwrap().external_memory_bytes = 0;
        assert!(validate_committed(&manifest, &example_config()).is_err());

        let mut manifest = example_manifest();
        manifest.stratovirt.as_mut().unwrap().devices.swap(0, 1);
        assert!(validate_committed(&manifest, &example_config()).is_err());

        let mut manifest = example_manifest();
        manifest
            .stratovirt
            .as_mut()
            .unwrap()
            .devices
            .push(StratoVirtDevice::Attached {
                drive_id: "extra".into(),
                mount_path: "/mnt/extra".into(),
                read_only: false,
            });
        assert!(validate_committed(&manifest, &example_config()).is_err());
    }

    #[test]
    fn vmm_stratovirt_fc_json_omits_stratovirt() -> Result<()> {
        let fc = SnapshotManifest::default();
        let value = serde_json::to_value(&fc)?;
        assert!(value.get("stratovirt").is_none());
        assert_eq!(value["backend"], "firecracker");
        Ok(())
    }

    #[test]
    fn vmm_stratovirt_missing_fixed_file_is_rejected() -> Result<()> {
        let root = tempfile::tempdir()?;
        let state = root.path().join("vm_state.bin");
        std::fs::write(&state, b"state")?;
        let committed = example_manifest();
        let profile = committed.stratovirt.clone().unwrap();
        let mut runtime = SnapshotRuntimeManifest {
            backend: STRATOVIRT_BACKEND.into(),
            windows: None,
            stratovirt: Some(StratoVirtRuntimeArtifacts {
                profile,
                memory_file: root.path().join("missing-stratovirt-memory.bin"),
            }),
            vm_state_path: state,
            memory: SnapshotImageArtifacts {
                image_config_path: root.path().join("mem_image.json"),
                layers: Default::default(),
                virtual_size: 4096,
            },
            rootfs: SnapshotImageArtifacts {
                image_config_path: root.path().join("rootfs.json"),
                layers: Default::default(),
                virtual_size: 4096,
            },
            attached_drives: Vec::new(),
            volume_drive_slots: 0,
            physical_extra_drive_count: 0,
            memory_startup_pack: None,
        };
        assert!(crate::snapshot::local::finish_snapshot(&mut runtime, root.path()).is_err());
        let _ = (
            CommittedAttachedDrive::Overlaybd {
                drive_id: "x".into(),
                layers: Vec::new(),
                read_only: true,
                virtual_size: 1,
                mount_path: "/mnt/x".into(),
                sub_path: None,
            },
            LayerRef::Managed(ManagedLayerRef {
                digest: sha256_digest(b"x"),
                size: 1,
                uuid: None,
            }),
            StratoVirtMigrationProfile {
                format_version: 2,
                vmm_digest: sha256_digest(b"x"),
                cpu_profile: sha256_digest(b"x"),
                arch: "aarch64".into(),
                machine: "microvm".into(),
                virtualization_mode: "kvm".into(),
            },
            StratoVirtFileDigest {
                size: 1,
                sha256: sha256_digest(b"x"),
            },
            StratoVirtNetwork {
                id: "eth0".into(),
                mac: "06:00:AC:10:00:02".into(),
            },
            StratoVirtBalloon {
                free_page_reporting: true,
                deflate_on_oom: true,
            },
        );
        Ok(())
    }
    #[test]
    fn vmm_stratovirt_windows_profile_validation_roundtrip() {
        let digest = sha256_digest(b"fixture");
        let profile_json = json!({
            "format_version": 1,
            "guest": "windows",
            "machine": "virt",
            "arch": "aarch64",
            "virtualization_mode": "kvm",
            "boot_kind": "cold",
            "readiness": "envd",
            "envd_version": "0.4.0",
            "control_plane_port": 49983,
            "firmware": {"size": 67108864, "sha256": digest},
            "variables": {"size": 67108864, "sha256": digest},
            "disk": {"format": "raw", "file": {"size": 4096, "sha256": digest}},
            "volumes": []
        });
        let profile: WindowsSnapshot = serde_json::from_value(profile_json).unwrap();
        let mut config = SnapshotConfig::mock();
        config.runtime_versions = agentenv_domain::SnapshotRuntimeVersions::new(
            String::new(),
            String::new(),
            "0.4.0".into(),
            String::new(),
        );
        config.virtualization_mode = VirtualizationMode::Kvm;
        config.volume_snapshots.clear();
        let manifest = SnapshotManifest {
            backend: STRATOVIRT_BACKEND.into(),
            windows: Some(profile.clone()),
            rootfs_virtual_size: 4096,
            ..Default::default()
        };
        validate_committed(&manifest, &config).unwrap();
        // Both profiles together are rejected.
        let mut both = manifest.clone();
        both.stratovirt = Some(
            serde_json::from_value(json!({
                "migration": {
                    "format_version": 2, "vmm_digest": digest, "cpu_profile": digest,
                    "arch": "aarch64", "machine": "microvm", "virtualization_mode": "kvm"
                },
                "kernel_digest": digest, "control_plane_port": 49983,
                "memory_layout": "external", "external_memory_bytes": 4096,
                "state": {"size": 1, "sha256": digest}, "memory": {"size": 1, "sha256": digest},
                "devices": [], "network": {"id":"eth0","mac":"06:00:AC:10:00:02"},
                "balloon": {"free_page_reporting": true, "deflate_on_oom": true}
            }))
            .unwrap(),
        );
        assert!(validate_committed(&both, &config).is_err());
        // A memory profile without migration data is rejected.
        let mut memory = profile;
        memory.boot_kind = WindowsBootKind::Memory;
        let mut bad = manifest;
        bad.windows = Some(memory);
        assert!(validate_committed(&bad, &config).is_err());
    }
}

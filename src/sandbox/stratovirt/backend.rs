//! StratoVirt migration files and compatibility checks.
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};

use crate::digest::{sha256_digest, FileDigest};
use crate::snapshot::{
    StratoVirtBalloon, StratoVirtDevice, StratoVirtFileDigest, StratoVirtLinuxSnapshot,
    StratoVirtMigrationProfile, StratoVirtNetwork,
};

pub(crate) const SNAPSHOT_FORMAT_VERSION: u32 = 2;
pub(crate) const STRATOVIRT_ARCH: &str = "aarch64";
pub(crate) const STRATOVIRT_MACHINE: &str = "microvm";
pub(crate) const STRATOVIRT_MODE: &str = "kvm";
pub(crate) const STRATOVIRT_MEMORY_LAYOUT: &str = "external";
pub(crate) const STRATOVIRT_NETWORK_ID: &str = "eth0";
pub(crate) const STRATOVIRT_NETWORK_MAC: &str = "06:00:AC:10:00:02";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct BootFiles {
    pub(crate) memory: PathBuf,
    pub(crate) state: PathBuf,
}

impl BootFiles {
    /// Stage symlinks named `state` and `memory` in an incoming directory for
    /// StratoVirt's `-incoming file:<dir>` form.
    pub(crate) fn stage(&self, incoming: &Path) -> Result<()> {
        fs::create_dir_all(incoming)?;
        for (source, name) in [(&self.state, "state"), (&self.memory, "memory")] {
            let source = fs::canonicalize(source)
                .with_context(|| format!("resolve StratoVirt boot file {}", source.display()))?;
            ensure!(
                source.is_file(),
                "StratoVirt boot file {} is not a regular file",
                source.display()
            );
            let target = incoming.join(name);
            // The previous capture may already have released its files.
            if target.is_symlink() {
                fs::remove_file(&target)?;
            }
            std::os::unix::fs::symlink(source, target)?;
        }
        Ok(())
    }

    /// Copy migration files to the snapshot directory under the committed
    /// fixed names.
    pub(crate) async fn persist_fixed(
        &self,
        dest: &Path,
        state_name: &str,
        memory_name: &str,
    ) -> Result<BootFiles> {
        let target = BootFiles {
            state: dest.join(state_name),
            memory: dest.join(memory_name),
        };
        for (source, target) in [(&self.state, &target.state), (&self.memory, &target.memory)] {
            if tokio::fs::hard_link(source, target).await.is_err() {
                tokio::fs::copy(source, target).await?;
            }
            tokio::fs::File::open(target).await?.sync_all().await?;
        }
        Ok(target)
    }
}

pub(crate) fn cpu_profile_from_text(cpuinfo: &str) -> Result<String> {
    let mut fields = cpuinfo
        .lines()
        .filter_map(|line| {
            let (key, value) = line.split_once(':')?;
            matches!(
                key.trim(),
                "Features"
                    | "flags"
                    | "CPU implementer"
                    | "CPU architecture"
                    | "CPU variant"
                    | "CPU part"
                    | "CPU revision"
                    | "model name"
            )
            .then(|| format!("{}:{}", key.trim(), value.trim()))
        })
        .collect::<Vec<_>>();
    fields.sort_unstable();
    fields.dedup();
    ensure!(!fields.is_empty(), "no CPU profile reported by the host");
    Ok(sha256_digest(fields.join("\n").as_bytes()))
}

pub(crate) fn cpu_profile() -> Result<String> {
    let info = fs::read_to_string("/proc/cpuinfo").context("read CPU profile for StratoVirt")?;
    cpu_profile_from_text(&info)
}

pub(crate) async fn capture_profile(binary: &Path) -> Result<StratoVirtMigrationProfile> {
    let exe = which::which(binary)?;
    Ok(StratoVirtMigrationProfile {
        format_version: SNAPSHOT_FORMAT_VERSION,
        vmm_digest: FileDigest::describe(&exe).await?.sha256,
        cpu_profile: cpu_profile()?,
        arch: STRATOVIRT_ARCH.to_string(),
        machine: STRATOVIRT_MACHINE.to_string(),
        virtualization_mode: STRATOVIRT_MODE.to_string(),
    })
}

pub(crate) async fn capture_kernel_digest(kernel: &Path) -> Result<String> {
    Ok(FileDigest::describe(kernel).await?.sha256)
}

pub(crate) async fn file_digest(path: &Path) -> Result<StratoVirtFileDigest> {
    let digest = FileDigest::describe(path).await?;
    Ok(StratoVirtFileDigest {
        size: digest.size,
        sha256: digest.sha256,
    })
}

/// Validate that the local installation can restore the captured profile.
pub(crate) fn verify_profile(
    binary: &Path,
    kernel: &Path,
    profile: &StratoVirtLinuxSnapshot,
) -> Result<()> {
    ensure!(
        profile.migration.format_version == SNAPSHOT_FORMAT_VERSION,
        "unsupported StratoVirt snapshot format {}",
        profile.migration.format_version
    );
    ensure!(
        profile.migration.arch == STRATOVIRT_ARCH
            && profile.migration.machine == STRATOVIRT_MACHINE
            && profile.migration.virtualization_mode == STRATOVIRT_MODE,
        "StratoVirt snapshot requires aarch64 microvm KVM"
    );
    ensure!(
        profile.memory_layout == STRATOVIRT_MEMORY_LAYOUT && profile.external_memory_bytes > 0,
        "StratoVirt snapshots require external layered memory"
    );
    let exe = which::which(binary).context("locate StratoVirt binary")?;
    ensure!(
        FileDigest::describe_blocking(&exe)?.sha256 == profile.migration.vmm_digest,
        "StratoVirt snapshot requires its original executable digest"
    );
    ensure!(
        FileDigest::describe_blocking(kernel)?.sha256 == profile.kernel_digest,
        "StratoVirt snapshot requires its captured kernel digest"
    );
    ensure!(
        cpu_profile()? == profile.migration.cpu_profile,
        "StratoVirt snapshot requires the captured CPU profile"
    );
    Ok(())
}

pub(crate) fn build_devices(drives: &[crate::types::ExtraDrive]) -> Vec<StratoVirtDevice> {
    let mut devices = vec![
        StratoVirtDevice::Tools { read_only: true },
        StratoVirtDevice::Rootfs { read_only: false },
    ];
    for drive in drives {
        if drive.is_volume() {
            devices.push(StratoVirtDevice::Volume {
                mount_path: drive.mount_path().to_string_lossy().to_string(),
                read_only: drive.read_only(),
            });
        } else {
            devices.push(StratoVirtDevice::Attached {
                drive_id: drive.drive_id().to_string(),
                mount_path: drive.mount_path().to_string_lossy().to_string(),
                read_only: drive.read_only(),
            });
        }
    }
    devices
}

pub(crate) fn default_network() -> StratoVirtNetwork {
    StratoVirtNetwork {
        id: STRATOVIRT_NETWORK_ID.to_string(),
        mac: STRATOVIRT_NETWORK_MAC.to_string(),
    }
}

pub(crate) fn default_balloon() -> StratoVirtBalloon {
    StratoVirtBalloon {
        free_page_reporting: true,
        deflate_on_oom: true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::digest::sha256_digest;

    #[test]
    fn vmm_stratovirt_restage_after_previous_capture_is_released() -> Result<()> {
        let workspace = tempfile::tempdir()?;
        let incoming = workspace.path().join("incoming");
        for generation in ["first", "second"] {
            let capture = tempfile::tempdir()?;
            let files = BootFiles {
                state: capture.path().join("state"),
                memory: capture.path().join("memory"),
            };
            fs::write(&files.state, generation)?;
            fs::write(&files.memory, generation)?;
            files.stage(&incoming)?;
            for name in ["state", "memory"] {
                assert_eq!(fs::read_to_string(incoming.join(name))?, generation);
            }
        }
        Ok(())
    }

    #[test]
    fn vmm_stratovirt_cpu_profile_is_order_and_duplicate_independent() {
        let a = "processor\t: 0\nFeatures\t: fp asimd\nCPU implementer\t: 0x41\nprocessor\t: 1\nFeatures\t: fp asimd\nCPU implementer\t: 0x41\n";
        let b = "CPU implementer\t: 0x41\nFeatures\t: fp asimd\n";
        assert_eq!(
            cpu_profile_from_text(a).unwrap(),
            cpu_profile_from_text(b).unwrap()
        );
        assert_ne!(
            cpu_profile_from_text("Features : fp asimd").unwrap(),
            cpu_profile_from_text("Features : sve").unwrap()
        );
        assert!(cpu_profile_from_text("processor : 0").is_err());
    }

    #[test]
    fn vmm_stratovirt_verify_profile_rejects_mismatched_cpu_fingerprint() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let binary = temp.path().join("stratovirt");
        let kernel = temp.path().join("vmlinux");
        fs::write(&binary, b"binary")?;
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o755))?;
        fs::write(&kernel, b"kernel")?;
        let binary_digest = FileDigest::describe_blocking(&binary)?;
        let kernel_digest = FileDigest::describe_blocking(&kernel)?;
        let profile = StratoVirtLinuxSnapshot {
            migration: StratoVirtMigrationProfile {
                format_version: SNAPSHOT_FORMAT_VERSION,
                vmm_digest: binary_digest.sha256,
                cpu_profile: sha256_digest(b"different-cpu"),
                arch: STRATOVIRT_ARCH.into(),
                machine: STRATOVIRT_MACHINE.into(),
                virtualization_mode: STRATOVIRT_MODE.into(),
            },
            kernel_digest: kernel_digest.sha256,
            control_plane_port: 49983,
            memory_layout: STRATOVIRT_MEMORY_LAYOUT.into(),
            external_memory_bytes: 4096,
            state: StratoVirtFileDigest {
                size: 1,
                sha256: sha256_digest(b"s"),
            },
            memory: StratoVirtFileDigest {
                size: 1,
                sha256: sha256_digest(b"m"),
            },
            devices: vec![
                StratoVirtDevice::Tools { read_only: true },
                StratoVirtDevice::Rootfs { read_only: false },
            ],
            network: default_network(),
            balloon: default_balloon(),
        };
        let error = verify_profile(&binary, &kernel, &profile).unwrap_err();
        assert!(error.to_string().contains("CPU profile"), "{error:#}");
        Ok(())
    }
}

use crate::types::SnapshotId;

/// One blob a repository stores. This is the only place that names blob paths;
/// changing one strands the blobs already stored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BlobKey {
    /// A content-addressed layer, stored once for every snapshot, volume, and
    /// published image that uses it.
    Layer(String),
    /// One file of one snapshot, removed with the snapshot.
    Snapshot(SnapshotId, SnapshotFile),
    /// A build's persisted JSON log file.
    BuildLog(SnapshotId),
}

/// The files a snapshot stores besides its layers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnapshotFile {
    VmState,
    StratoVirtMemory,
    WindowsFirmware,
    WindowsVars,
    WindowsDisk,
    Record,
    StartupManifest,
}

impl SnapshotFile {
    /// The file's name among the snapshot's files.
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::VmState => "vm_state.bin",
            Self::StratoVirtMemory => "stratovirt-memory.bin",
            Self::WindowsFirmware => "windows-firmware.raw",
            Self::WindowsVars => "windows-vars.raw",
            Self::WindowsDisk => "windows-disk.img",
            Self::Record => "snapshot.json",
            Self::StartupManifest => "memory-startup.pack",
        }
    }
}

impl BlobKey {
    pub(crate) fn managed_layers_repo_blob_url(bucket: &str, prefix: &str) -> String {
        let bucket = bucket.trim();
        let prefix = prefix.trim().trim_matches('/');
        let key = agentenv_domain::LAYERS_DIR;
        if prefix.is_empty() {
            format!("s3://{bucket}/{key}")
        } else {
            format!("s3://{bucket}/{prefix}/{key}")
        }
    }

    /// Where a POSIX repository prepares blobs before storing them, so they
    /// are on the repository's filesystem.
    pub(crate) const POSIX_STAGING_DIR: &'static str = "staging";

    /// The object key in an object-store repository.
    pub(crate) fn path(&self) -> String {
        match self {
            Self::Layer(digest) => agentenv_domain::layer_path(digest),
            Self::Snapshot(id, file) => {
                format!("{}/{}", agentenv_domain::snapshot_dir(id), file.name())
            }
            Self::BuildLog(id) => format!("snapshots/build-logs/{id}.json"),
        }
    }

    /// Label used on upload metrics and logs for this blob kind.
    pub(crate) fn metric_label(&self) -> &'static str {
        match self {
            Self::Layer(_) => "layer",
            Self::Snapshot(_, SnapshotFile::VmState) => "vm_state",
            Self::Snapshot(_, SnapshotFile::StratoVirtMemory) => "stratovirt_memory",
            Self::Snapshot(_, SnapshotFile::WindowsFirmware) => "windows_firmware",
            Self::Snapshot(_, SnapshotFile::WindowsVars) => "windows_vars",
            Self::Snapshot(_, SnapshotFile::WindowsDisk) => "windows_disk",
            Self::Snapshot(_, SnapshotFile::StartupManifest) => "startup_pack",
            Self::Snapshot(_, SnapshotFile::Record) => "record",
            Self::BuildLog(_) => "build_log",
        }
    }

    /// The path in a POSIX repository, which predates the shared layout.
    pub(crate) fn posix_path(&self) -> String {
        match self {
            Self::Layer(digest) => agentenv_domain::posix_layer_path(digest),
            Self::Snapshot(id, file) => {
                format!(
                    "{}/{}",
                    agentenv_domain::posix_snapshot_dir(id),
                    file.name()
                )
            }
            Self::BuildLog(id) => format!("snapshots/build-logs/{id}.json"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blob_paths_match_existing_repositories() {
        let layer = BlobKey::Layer("sha256:abc".to_owned());
        assert_eq!(layer.path(), "managed-layers/sha256:abc");
        assert_eq!(
            layer.posix_path(),
            "managed-layers/sha256_abc.overlaybd.commit"
        );
        let id = SnapshotId::generate();
        let vm_state = BlobKey::Snapshot(id.clone(), SnapshotFile::VmState);
        assert_eq!(vm_state.path(), format!("artifacts/{id}/vm_state.bin"));
        assert_eq!(
            vm_state.posix_path(),
            format!("snapshots/{id}/vm_state.bin")
        );
        let record = BlobKey::Snapshot(id.clone(), SnapshotFile::Record);
        assert_eq!(record.path(), format!("artifacts/{id}/snapshot.json"));
        let startup = BlobKey::Snapshot(id.clone(), SnapshotFile::StartupManifest);
        assert_eq!(
            startup.posix_path(),
            format!("snapshots/{id}/memory-startup.pack")
        );
        let build_log = BlobKey::BuildLog(id.clone());
        assert_eq!(build_log.path(), format!("snapshots/build-logs/{id}.json"));
        assert_eq!(build_log.posix_path(), build_log.path());
        assert!(vm_state
            .path()
            .starts_with(&format!("{}/", agentenv_domain::snapshot_dir(&id))));
    }
}

pub(crate) mod acr;
pub(crate) mod artifact_cache;
mod gc;
mod layer_size;
mod local;
mod manager;
mod manifest;
#[doc(hidden)]
pub mod mock;
mod p2p;
mod regctl;
mod resolver;
mod runtime;
pub(crate) mod startup_pack;
pub(crate) mod store;
pub(crate) mod stratovirt;
pub mod tool;

pub(crate) use crate::types::now_unix_ms;
pub(crate) use agentenv_domain::rootfs_snapshot_image_tag;
pub use agentenv_domain::{
    CommandContext, CommittedAttachedDrive, ExternalLayer, LayerRef, ManagedLayerRef,
    PersistedDiskImagePublication, SnapshotAlias, SnapshotConfig, SnapshotId, SnapshotListCursor,
    SnapshotListFilter, SnapshotManifest, SnapshotPlacement, SnapshotRecord,
    SnapshotRuntimeVersions, SnapshotSource, SnapshotSourceKind, SnapshotVolume, StartupCommand,
    StratoVirtBalloon, StratoVirtDevice, StratoVirtFileDigest, StratoVirtLinuxSnapshot,
    StratoVirtMigrationProfile, StratoVirtNetwork, WindowsBootKind, WindowsDisk, WindowsDiskFormat,
    WindowsImageVersions, WindowsMigrationProfile, WindowsReadiness, WindowsSnapshot,
    WindowsVolume,
};
pub use agentenv_metadata::{SnapshotEntry, SnapshotState};
pub use gc::{open_metadata, open_metadata_read_only, open_node_metadata, SnapshotGcStorage};
pub(crate) use local::{create_snapshot_dir, finish_snapshot};
pub use manager::SnapshotManager;
pub use manifest::{
    SnapshotAttachedDriveArtifacts, SnapshotImageArtifacts, SnapshotRuntimeManifest,
    StratoVirtRuntimeArtifacts, WindowsDiskRuntime, WindowsRuntimeArtifacts, FIRECRACKER_BACKEND,
    STRATOVIRT_BACKEND,
};
pub use resolver::{build_snapshot_storage_from_config, RepositoryRuntimeResolver};
pub use runtime::SnapshotHandle;
pub use startup_pack::{
    drain_startup_manifest_tasks, MemoryStartupPackInfo, ResolvedStartupPack,
    ResolvedStartupPackSource, StartupRecording, MEMORY_STARTUP_TRACE_ARTIFACT,
};
pub(crate) use store::publish_snapshot;

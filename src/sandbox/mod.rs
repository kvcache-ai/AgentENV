mod access;
mod backend;
mod config;
pub(crate) mod custom_extension;
mod envd;
mod extra_drive;
mod factory;
mod firecracker;
mod guest_metadata;
mod guest_volumes;
mod lingcore;
pub(crate) mod logs;
mod memory_snapshot;
mod metrics;
#[cfg(test)]
pub(crate) mod mock;
mod network;
mod overlaybd_snapshot;
mod process;
mod process_vm_reader;
mod qemu;
mod resources;
mod runtime_versions;
pub(crate) mod startup_pack;
mod tools_image;
mod ublk;

use std::{collections::HashMap, path::PathBuf};

pub(crate) use custom_extension::{
    custom_extension_params_is_empty, CustomExtensionClient, CustomExtensionParams,
};

pub use crate::types::RuntimeArtifactSet;
use crate::types::{ImageConfigs, SandboxId};

pub use crate::snapshot::{
    SnapshotRuntimeManifest, FIRECRACKER_BACKEND, LINGCORE_BACKEND, QEMU_BACKEND,
};
pub use crate::types::{
    normalize_mount_path, normalize_mount_path_for_drive, validate_drive_id, validate_mount_path,
    validate_sub_path, ExtraDrive, ExtraDriveKind,
};
pub use ::envd::process::Signal;
pub use access::{EnvdAccessToken, SandboxAccessTokenGenerator};
pub use backend::{
    PausedSandboxState, SandboxBackend, SandboxBackendFactory, SandboxCaptureError,
    SandboxCaptureResult, SandboxExecutor, SandboxForkResult, SandboxForkSpec, SandboxForkSpecs,
    SandboxRuntimeInfo,
};
pub use config::SandboxCommonConfig;
pub use envd::EnvdApi;
pub use factory::SandboxFactory;
pub use firecracker::{
    FirecrackerCommonConfig, FirecrackerPausedState, FirecrackerPool, FirecrackerRuntimePolicy,
    FirecrackerSandbox, FirecrackerSandboxConfig, FirecrackerSandboxFactory,
    FirecrackerSnapshotConfig,
};
pub use guest_metadata::GuestMetadata;
pub use lingcore::{
    LingcoreCommonConfig, LingcorePausedState, LingcoreSandbox, LingcoreSandboxConfig,
    LingcoreSandboxFactory, LingcoreSnapshotConfig,
};
pub use logs::SandboxLogEntry;
pub use metrics::SandboxMetric;
pub(crate) use network::{prepare_runtime as prepare_network_runtime, NetworkManager};
pub use network::{
    BaseSandboxNetworkPolicy, SandboxNetworkEgressPolicy, SandboxNetworkPolicy,
    ALL_INTERNET_TRAFFIC_CIDR,
};
pub use process::{Executor, ProcessHandle, ProcessOpts, ProcessOutput};
pub use qemu::{
    prepare_disk as prepare_qemu_disk, PreparedDisk, QemuPausedState, QemuSandboxFactory,
    UnsupportedDisk,
};
pub use runtime_versions::probe_runtime_versions;
pub(crate) use runtime_versions::{probe_guest_versions, probe_vmm_version};
pub(crate) use tools_image::resolve_tools_image;
pub use ublk::{OverlaybdConfig, UblkDaemonConfig, UblkDeviceManager};

/// VMM that runs a sandbox, chosen per cold start.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SandboxBackendKind {
    #[default]
    Firecracker,
    Qemu,
    Lingcore,
}

impl SandboxBackendKind {
    /// The backend that restores `snapshot`: the VMM which captured it.
    pub fn of_snapshot(
        snapshot: &crate::snapshot::SnapshotRecord<std::sync::Arc<crate::snapshot::SnapshotHandle>>,
    ) -> Self {
        match snapshot.manifest.runtime_manifest().backend.as_str() {
            QEMU_BACKEND => Self::Qemu,
            LINGCORE_BACKEND => Self::Lingcore,
            _ => Self::Firecracker,
        }
    }
}

#[derive(Clone, Debug)]
pub struct FreshSandboxBuildSpec {
    pub backend: SandboxBackendKind,
    pub guest_os: crate::types::GuestOs,
    pub layers: Option<crate::layer::LayerChain>,
    pub image_config_path: PathBuf,
    pub context: crate::snapshot::CommandContext,
    pub resources: crate::types::SandboxResources,
    pub extra_drives: Vec<ExtraDrive>,
    pub extra_boot_args: Option<String>,
}

/// High-level launch request consumed by sandbox backend factories.
///
/// Carries launch-time inputs from upper layers (for example orchestrator)
/// into backend construction.
#[derive(Clone, Debug, Default)]
pub struct SandboxLaunchConfig {
    /// Stable sandbox identity
    pub sandbox_id: SandboxId,
    /// Team that owns the sandbox, reported to custom extension hooks.
    pub team_id: crate::types::TeamId,
    /// Snapshot/template identity
    pub snapshot_id: String,
    /// One-off environment variable overrides to apply on top of snapshot defaults.
    pub env_vars: Option<HashMap<String, String>>,
    /// Per-sandbox egress policy.
    pub network: Option<SandboxNetworkPolicy>,
    /// Opaque extra key-value pairs merged into the MMDS metadata JSON.
    /// The sandbox layer does not interpret these; they are passed through
    /// as-is to the VM via the Firecracker MMDS interface.
    pub extra_mmds: serde_json::Map<String, serde_json::Value>,
    /// Additional drives supplied for this launch, such as persistent volume mounts.
    pub extra_drives: Vec<ExtraDrive>,
    /// Whether `extra_drives` already occupy reserved slots in the source
    /// Firecracker state and can be bound before snapshot load.
    pub extra_drives_in_snapshot: bool,
    /// Opaque user-provided JSON passed through to the custom extension hooks.
    /// Takes precedence over any value persisted in the source snapshot.
    pub custom_extension_params: Option<CustomExtensionParams>,
    /// User-provided sandbox metadata from the create request.
    pub user_metadata: Option<HashMap<String, String>>,
    /// Runtime-only credential used by envd. The token is never serialized and
    /// its Debug representation is redacted.
    pub envd_access_token: Option<EnvdAccessToken>,
}

impl SandboxLaunchConfig {
    pub(crate) fn new(sandbox_id: SandboxId, snapshot_id: impl Into<String>) -> Self {
        Self {
            sandbox_id,
            team_id: crate::types::TeamId::default(),
            snapshot_id: snapshot_id.into(),
            env_vars: None,
            network: None,
            extra_mmds: serde_json::Map::new(),
            extra_drives: Vec::new(),
            extra_drives_in_snapshot: false,
            custom_extension_params: None,
            user_metadata: None,
            envd_access_token: None,
        }
    }

    pub(crate) fn with_team(mut self, team_id: crate::types::TeamId) -> Self {
        self.team_id = team_id;
        self
    }

    pub(crate) fn with_image_configs(mut self, image_configs: &ImageConfigs) -> Self {
        if !image_configs.is_empty() {
            self.extra_mmds
                .insert("imageConfigs".to_string(), image_configs.to_value());
        }
        self
    }
}

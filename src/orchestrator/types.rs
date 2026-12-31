use std::collections::HashMap;
use std::fmt::Display;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::sandbox::{CustomExtensionParams, FreshSandboxBuildSpec};
use crate::types::{ImageConfigs, SandboxId, SandboxResources, TeamId};

#[derive(Clone)]
pub enum SandboxLaunchSource {
    Snapshot(Box<crate::snapshot::SnapshotRecord<Arc<crate::snapshot::SnapshotHandle>>>),
    Image {
        image_ref: String,
        build_spec: Box<FreshSandboxBuildSpec>,
        /// Raw source image config metadata for the sandbox's resolved images.
        image_configs: Box<ImageConfigs>,
    },
}

#[derive(Clone)]
pub struct CreateSandboxRequest {
    /// Team that will own the sandbox.
    pub team_id: TeamId,
    pub source: SandboxLaunchSource,
    /// Launch-time drives that are not part of the source snapshot.
    pub extra_drives: Vec<crate::sandbox::ExtraDrive>,
    /// Whether `extra_drives` already occupy reserved slots in the source
    /// Firecracker state. Restored volume snapshots can be bound before load;
    /// newly requested volumes must replace placeholders after load.
    pub extra_drives_in_snapshot: bool,
    pub timeout: Option<Duration>,
    pub timeout_action: super::SandboxTimeoutAction,
    /// How long the sandbox may stay paused before it is deleted.
    pub paused_retention: Option<Duration>,
    pub auto_resume: bool,
    pub user_metadata: Option<HashMap<String, String>>,
    pub env_vars: Option<HashMap<String, String>>,
    pub network_policy: crate::sandbox::SandboxNetworkPolicy,
    pub secure: bool,
    /// Opaque user-provided JSON passed through to the custom extension hooks.
    pub custom_extension_params: Option<CustomExtensionParams>,
    /// Volume mounts requested for this sandbox, keyed by guest path.
    pub volume_mounts: HashMap<String, String>,
}

#[derive(Clone, Debug, Default)]
pub struct SandboxForkChildSpec {
    pub sandbox_id: SandboxId,
    pub volume_mounts: HashMap<String, String>,
    pub extra_drives: Vec<crate::sandbox::ExtraDrive>,
    /// Pairs of `(source_drive_id, replacement_drive_id)`.
    pub replace_drive_ids: Vec<(String, String)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SandboxLifecycleEventType {
    Create,
    Delete,
    Pause,
    Resume,
    Fork,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SandboxLifecycleEvent {
    pub event_type: SandboxLifecycleEventType,
    pub sandbox_id: SandboxId,
    pub resources: SandboxResources,
}

#[derive(Clone, Debug, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SandboxState {
    Creating,
    Resuming,
    Running,
    Snapshotting,
    Forking,
    Pausing,
    Paused,
    Killing,
    Unhealthy,
    /// Exited, with runtime cleanup still outstanding.
    Failing,
    /// Only an in-memory diagnostic record remains.
    Failed,
}

impl SandboxState {
    pub fn is_faulted(self) -> bool {
        matches!(self, Self::Unhealthy | Self::Failing | Self::Failed)
    }
}

impl Display for SandboxState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = match self {
            SandboxState::Creating => "creating",
            SandboxState::Resuming => "resuming",
            SandboxState::Running => "running",
            SandboxState::Unhealthy => "unhealthy",
            SandboxState::Failing | SandboxState::Failed => "failed",
            SandboxState::Snapshotting => "snapshotting",
            SandboxState::Forking => "forking",
            SandboxState::Pausing => "pausing",
            SandboxState::Paused => "paused",
            SandboxState::Killing => "killing",
        };
        write!(f, "{s}")
    }
}

#[derive(Debug)]
pub struct SnapshotCaptureResult {
    pub metadata: super::store::SandboxMetadata,
    pub captured_snapshot: std::sync::Arc<crate::snapshot::SnapshotHandle>,
}

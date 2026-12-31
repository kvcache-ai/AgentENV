use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
    time::{Duration, SystemTime},
};

use serde::{Deserialize, Serialize};

use crate::orchestrator::SandboxState;
use crate::sandbox::{
    CustomExtensionParams, PausedSandboxState, SandboxBackendKind, SandboxLogEntry,
    SandboxNetworkPolicy,
};
use crate::snapshot::{CommandContext, SnapshotRuntimeVersions, StartupCommand};
use crate::types::{GuestOs, ImageConfigs, SandboxId, SandboxResources, TeamId, DEFAULT_TEAM_ID};
use crate::virtualization::VirtualizationMode;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum SandboxTimeoutAction {
    Pause,
    Delete,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NewTimeout {
    UseExisting,
    Set(Duration),
    EnsureMinimum(Duration),
    None,
}

fn default_team_id() -> TeamId {
    DEFAULT_TEAM_ID
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SandboxMetadata {
    /// VMM running this sandbox. Records written before QEMU support are
    /// Firecracker's.
    #[serde(default)]
    pub backend: SandboxBackendKind,
    /// Guest operating system, used by clients to pick the shell.
    #[serde(default)]
    pub guest_os: GuestOs,
    pub id: SandboxId,
    /// Team that owns the sandbox. Records persisted before tenancy belong to
    /// the admin team, so the record version stays unchanged.
    #[serde(default = "default_team_id")]
    pub team_id: TeamId,
    /// Server-owned template builder, excluded from public sandbox APIs.
    pub template_builder: bool,
    pub snapshot_id: String,
    pub snapshot_alias: Option<String>,
    pub state: SandboxState,
    pub created_at: SystemTime,
    pub timeout: Option<Duration>,
    pub timeout_action: SandboxTimeoutAction,
    pub expires_at: Option<SystemTime>,
    /// Recent node events for this sandbox, never persisted.
    #[serde(skip)]
    pub runtime_events: VecDeque<SandboxLogEntry>,
    /// Isolation timeout while unhealthy, or the retention deadline after cleanup.
    #[serde(skip)]
    pub fault_deadline: Option<SystemTime>,
    /// How long the sandbox may stay paused before it is deleted. Applies from
    /// the next pause when set on a running sandbox.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paused_retention: Option<Duration>,
    /// When a paused sandbox is deleted for its paused retention. Set while
    /// the sandbox is paused and a retention is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paused_retention_deadline: Option<SystemTime>,
    pub auto_resume: bool,
    /// Virtualization mode used by this sandbox for its entire lifecycle.
    pub virtualization_mode: VirtualizationMode,
    pub runtime_versions: SnapshotRuntimeVersions,
    pub resources: SandboxResources,
    pub context: CommandContext,
    pub startup: Option<StartupCommand>,
    #[serde(default, skip_serializing_if = "ImageConfigs::is_empty")]
    pub image_configs: ImageConfigs,
    pub user_metadata: Option<HashMap<String, String>>,
    pub network_policy: SandboxNetworkPolicy,
    /// Opaque user-provided JSON passed through to the custom extension hooks.
    /// Persisted into committed snapshots so template launches inherit it
    /// unless overridden at create time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_extension_params: Option<CustomExtensionParams>,
    /// Independently managed volume mounts keyed by guest path.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub volume_mounts: HashMap<String, String>,
    /// Whether envd requires the access token derived from this sandbox's ID.
    pub secure: bool,
    /// Paused state produced by the sandbox backend during `pause`.
    /// Passed back to the backend factory when `resume_sandbox` is called.
    #[serde(skip)]
    pub paused_state: Option<Arc<dyn PausedSandboxState>>,
}

impl Default for SandboxMetadata {
    fn default() -> Self {
        Self {
            backend: SandboxBackendKind::default(),
            guest_os: GuestOs::default(),
            id: SandboxId::new(),
            team_id: DEFAULT_TEAM_ID,
            template_builder: false,
            snapshot_id: "unknown".to_string(),
            snapshot_alias: None,
            state: SandboxState::Creating,
            created_at: SystemTime::now(),
            timeout: None,
            timeout_action: SandboxTimeoutAction::Pause,
            expires_at: None,
            runtime_events: VecDeque::new(),
            fault_deadline: None,
            paused_retention: None,
            paused_retention_deadline: None,
            auto_resume: false,
            virtualization_mode: VirtualizationMode::default(),
            runtime_versions: SnapshotRuntimeVersions::new(
                "unknown".to_string(),
                "unknown".to_string(),
                "unknown".to_string(),
                "unknown".to_string(),
            ),
            resources: SandboxResources::default(),
            context: CommandContext::default(),
            startup: None,
            image_configs: ImageConfigs::new(),
            user_metadata: None,
            network_policy: SandboxNetworkPolicy::default(),
            custom_extension_params: None,
            volume_mounts: HashMap::new(),
            secure: false,
            paused_state: None,
        }
    }
}

impl SandboxMetadata {
    pub fn set_timeout(&mut self, timeout: Option<Duration>) {
        self._set_timeout(timeout, SystemTime::now());
    }

    fn _set_timeout(&mut self, timeout: Option<Duration>, from: SystemTime) {
        self.timeout = timeout;
        self.expires_at = timeout.and_then(|ttl| from.checked_add(ttl));
    }

    pub fn update_timeout(&mut self, new_timeout: NewTimeout) {
        self._update_timeout(new_timeout, SystemTime::now());
    }

    fn _update_timeout(&mut self, new_timeout: NewTimeout, from: SystemTime) {
        let timeout = match new_timeout {
            NewTimeout::UseExisting => self.timeout,
            NewTimeout::Set(timeout) => Some(timeout),
            NewTimeout::EnsureMinimum(minimum) => match self.timeout {
                Some(existing) => Some(existing.max(minimum)),
                None => Some(minimum),
            },
            NewTimeout::None => None,
        };
        self._set_timeout(timeout, from);
    }

    /// Replaces the paused retention. A paused sandbox restarts its retention
    /// clock at `now`; any other sandbox only keeps it for its next pause.
    pub fn set_paused_retention(&mut self, retention: Option<Duration>, now: SystemTime) {
        self.paused_retention = retention;
        if self.state == SandboxState::Paused {
            self.start_paused_retention(now);
        }
    }

    /// Starts the paused retention clock at `now`.
    pub fn start_paused_retention(&mut self, now: SystemTime) {
        self.paused_retention_deadline = self
            .paused_retention
            .and_then(|retention| now.checked_add(retention));
    }

    /// Paused and isolated sandboxes defer automatic pause, but an explicit
    /// delete TTL still applies alongside the state's own deletion deadline.
    pub fn eviction_deadline(&self) -> Option<SystemTime> {
        let state_deadline = match self.state {
            SandboxState::Unhealthy => self.fault_deadline,
            SandboxState::Paused => self.paused_retention_deadline,
            SandboxState::Failed => return self.fault_deadline.or(self.expires_at),
            _ => return self.expires_at,
        };
        let timeout_deadline = match self.timeout_action {
            SandboxTimeoutAction::Delete => self.expires_at,
            SandboxTimeoutAction::Pause => None,
        };
        match (timeout_deadline, state_deadline) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    pub fn is_expired(&self, now: SystemTime) -> bool {
        self.eviction_deadline()
            .is_some_and(|deadline| deadline <= now)
    }

    pub(crate) fn record_runtime_event(&mut self, entry: SandboxLogEntry) {
        const MAX_RUNTIME_EVENTS: usize = 64;
        if self.runtime_events.len() == MAX_RUNTIME_EVENTS {
            self.runtime_events.pop_front();
        }
        self.runtime_events.push_back(entry);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::UNIX_EPOCH;

    #[test]
    fn metadata_timeout_work() {
        let base = UNIX_EPOCH + Duration::from_secs(100);
        let mut metadata = SandboxMetadata {
            created_at: base,
            ..Default::default()
        };
        metadata._set_timeout(Some(Duration::from_secs(10)), base);

        assert_eq!(metadata.expires_at, Some(base + Duration::from_secs(10)));
        assert!(!metadata.is_expired(base + Duration::from_secs(9)));
        assert!(metadata.is_expired(base + Duration::from_secs(10)));

        metadata.set_timeout(None);
        assert_eq!(metadata.timeout, None);
        assert_eq!(metadata.expires_at, None);
    }

    #[test]
    fn unhealthy_timeout_and_delete_ttl_use_the_earlier_deadline() {
        let early = UNIX_EPOCH + Duration::from_secs(10);
        let late = UNIX_EPOCH + Duration::from_secs(30);
        let mut m = SandboxMetadata {
            state: SandboxState::Unhealthy,
            timeout_action: SandboxTimeoutAction::Pause,
            expires_at: Some(early),
            fault_deadline: Some(late),
            ..Default::default()
        };
        assert_eq!(m.eviction_deadline(), Some(late));
        m.timeout_action = SandboxTimeoutAction::Delete;
        assert_eq!(m.eviction_deadline(), Some(early));
        m.fault_deadline = Some(early);
        m.expires_at = Some(late);
        assert_eq!(m.eviction_deadline(), Some(early));
        m.state = SandboxState::Running;
        assert_eq!(m.eviction_deadline(), Some(late));
    }

    #[test]
    fn paused_retention_sets_the_eviction_deadline_of_a_paused_sandbox() {
        let base = UNIX_EPOCH + Duration::from_secs(1_000);
        let hour = Duration::from_secs(3600);
        let mut metadata = SandboxMetadata {
            state: SandboxState::Running,
            timeout_action: SandboxTimeoutAction::Pause,
            expires_at: Some(base + Duration::from_secs(10)),
            ..Default::default()
        };

        // A running sandbox keeps the retention for its next pause.
        metadata.set_paused_retention(Some(hour), base);
        assert_eq!(metadata.paused_retention, Some(hour));
        assert_eq!(metadata.paused_retention_deadline, None);
        assert_eq!(metadata.eviction_deadline(), metadata.expires_at);

        // Pause starts the clock. The timeout deadline does not apply to a
        // paused sandbox whose timeout action is pause.
        metadata.state = SandboxState::Paused;
        metadata.start_paused_retention(base + hour);
        assert_eq!(metadata.eviction_deadline(), Some(base + 2 * hour));
        assert!(!metadata.is_expired(base + hour));
        assert!(metadata.is_expired(base + 2 * hour));

        // Replacing the retention of a paused sandbox restarts the clock.
        metadata.set_paused_retention(Some(2 * hour), base + 3 * hour);
        assert_eq!(metadata.eviction_deadline(), Some(base + 5 * hour));

        // The earlier deadline wins when the timeout action is delete.
        metadata.timeout_action = SandboxTimeoutAction::Delete;
        assert_eq!(metadata.eviction_deadline(), metadata.expires_at);

        // Null removes the retention.
        metadata.set_paused_retention(None, base + 4 * hour);
        assert_eq!(metadata.paused_retention_deadline, None);
        metadata.timeout_action = SandboxTimeoutAction::Pause;
        assert_eq!(metadata.eviction_deadline(), None);
    }

    #[test]
    fn update_timeout_ensure_minimum_respects_longer_existing_timeout() {
        let base = UNIX_EPOCH + Duration::from_secs(100);
        let mut metadata = SandboxMetadata::default();
        metadata.set_timeout(Some(Duration::from_secs(900)));

        metadata._update_timeout(NewTimeout::EnsureMinimum(Duration::from_secs(300)), base);
        assert_eq!(metadata.timeout, Some(Duration::from_secs(900)));
        assert_eq!(metadata.expires_at, Some(base + Duration::from_secs(900)));
    }

    #[test]
    fn update_timeout_supports_set_use_existing_and_clear() {
        let base = UNIX_EPOCH + Duration::from_secs(100);
        let mut metadata = SandboxMetadata::default();
        metadata.set_timeout(Some(Duration::from_secs(120)));

        metadata._update_timeout(NewTimeout::EnsureMinimum(Duration::from_secs(300)), base);
        assert_eq!(metadata.timeout, Some(Duration::from_secs(300)));
        assert_eq!(metadata.expires_at, Some(base + Duration::from_secs(300)));

        metadata._update_timeout(NewTimeout::UseExisting, base);
        assert_eq!(metadata.timeout, Some(Duration::from_secs(300)));
        assert_eq!(metadata.expires_at, Some(base + Duration::from_secs(300)));

        metadata._update_timeout(NewTimeout::Set(Duration::from_secs(45)), base);
        assert_eq!(metadata.timeout, Some(Duration::from_secs(45)));
        assert_eq!(metadata.expires_at, Some(base + Duration::from_secs(45)));

        metadata.update_timeout(NewTimeout::None);
        assert_eq!(metadata.timeout, None);
        assert_eq!(metadata.expires_at, None);
    }

    #[test]
    fn runtime_events_keep_the_latest_64_without_changing_prior_readers() {
        let mut metadata = SandboxMetadata::default();
        let event = |index: usize| SandboxLogEntry {
            timestamp: chrono::Utc::now(),
            level: crate::logging::LogLevel::Info,
            message: index.to_string(),
            fields: Default::default(),
        };
        for index in 0..64 {
            metadata.record_runtime_event(event(index));
        }
        let previous = metadata.clone();
        metadata.record_runtime_event(event(64));

        let entries = metadata.runtime_events;
        assert_eq!(entries.len(), 64);
        assert_eq!(entries.front().unwrap().message, "1");
        assert_eq!(entries.back().unwrap().message, "64");
        assert_eq!(previous.runtime_events.front().unwrap().message, "0");
    }
}

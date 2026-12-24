use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use axum_extra::extract::CookieJar;
use headers::Host;
use http::Method;

use tracing::{warn, Instrument};
use uuid::Uuid;

use crate::cfg::ConfigManager;
use crate::image::ResolvedBlockImage;
use crate::orchestrator::{
    CreateReservation, CreateSandboxRequest, NewTimeout, OrchestratorError, SandboxForkChildSpec,
    SandboxLaunchSource, SandboxListFilter, SandboxMetadata, SandboxState, SandboxTimeoutAction,
};
use crate::prometheus::SandboxStageTimer;
use crate::repository::RepositoryError;
use crate::sandbox::{normalize_mount_path, CustomExtensionParams, ExtraDrive, ExtraDriveKind};
use crate::sandbox::{BaseSandboxNetworkPolicy, SandboxNetworkEgressPolicy, SandboxNetworkPolicy};
use crate::snapshot::{SnapshotAlias, SnapshotId, SnapshotSource, SnapshotVolume};
use crate::types::{ImageConfigs, SandboxId, SandboxResources};
use crate::volume::{VolumeManager, VolumeMode};
use agentenv_http_server::apis::sandboxes::*;
use agentenv_http_server::models;
use agentenv_http_server::types::Nullable;

use super::attached_drives::resolve_attached_drives;
use super::error::{hook_client_error_message, hook_status_error, ApiError};
use super::pagination::PaginationCursor;
use super::volumes::resolve_volume_mounts;
use super::ApiImpl;

fn sandbox_not_found(id: impl Into<String>) -> models::Error {
    ApiError::not_found(format!("sandbox {} not found", id.into())).into_model()
}

fn default_sandbox_timeout() -> Duration {
    static DEFAULT_SANDBOX_TIMEOUT: OnceLock<Duration> = OnceLock::new();

    *DEFAULT_SANDBOX_TIMEOUT.get_or_init(|| {
        Duration::from_secs(
            ConfigManager::global_config()
                .orchestrator
                .default_sandbox_timeout_secs,
        )
    })
}

/// Canonical fingerprint of an idempotent creation request.
///
/// The request serializes to a JSON value whose object entries are sorted by
/// key at every level before hashing, so two requests with the same
/// parameters produce the same fingerprint regardless of JSON field order
/// (the workspace enables serde_json's `preserve_order`, so object order
/// would otherwise follow the request document).
fn create_request_fingerprint(body: impl serde::Serialize) -> anyhow::Result<String> {
    let value = canonicalize(&serde_json::to_value(body)?);
    Ok(crate::digest::sha256_hex(&serde_json::to_vec(&value)?))
}

/// Sorts object entries by key at every level, so serialization order follows
/// content instead of the request document or map iteration order.
fn canonicalize(value: &serde_json::Value) -> serde_json::Value {
    use serde_json::Value;
    match value {
        Value::Object(entries) => {
            let mut sorted: Vec<(&String, &Value)> = entries.iter().collect();
            sorted.sort_by_key(|(key, _)| *key);
            let mut object = serde_json::Map::new();
            for (key, value) in sorted {
                object.insert(key.clone(), canonicalize(value));
            }
            Value::Object(object)
        }
        Value::Array(items) => Value::Array(items.iter().map(canonicalize).collect()),
        other => other.clone(),
    }
}

/// Outcome of reserving an idempotency key before a creation task spawns.
enum CreateReservationOutcome {
    /// The key is reserved and the creation may proceed.
    Reserved(String),
    /// The key completed earlier; the caller replays this answer.
    Completed {
        sandbox_id: String,
        body: models::Sandbox,
    },
    /// The same key and parameters are currently in flight.
    InProgress,
    /// The key was already used with different parameters.
    FingerprintMismatch { sandbox_id: Option<String> },
    /// The stored answer of a completed key cannot be decoded.
    StoredAnswerInvalid(String),
    /// The reservation could not be persisted.
    ReserveFailed(String),
}

fn idempotency_in_progress_error(key: &str) -> models::Error {
    ApiError::conflict(format!(
        "a sandbox creation with idempotency key '{key}' is still in progress"
    ))
    .into_model()
}

fn idempotency_mismatch_error(key: &str, sandbox_id: &Option<String>) -> models::Error {
    match sandbox_id {
        Some(sandbox_id) => ApiError::conflict(format!(
            "idempotency key '{key}' was already used with different parameters for sandbox {sandbox_id}"
        ))
        .into_model(),
        None => ApiError::conflict(format!(
            "idempotency key '{key}' was already used with different parameters"
        ))
        .into_model(),
    }
}

/// An `Idempotency-Key` header that is present but empty is treated as absent.
fn idempotency_key(key: Option<&str>) -> Option<&str> {
    key.filter(|key| !key.is_empty())
}

/// Mark the creation attempt behind a reserved idempotency key as failed so a
/// retry with the same key and parameters is allowed.
async fn fail_idempotency_if_reserved(api: &ApiImpl, task_idempotency: &Option<String>) {
    if let Some(key) = task_idempotency {
        if let Err(error) = api
            .orchestrator
            .idempotency_records()
            .fail(key, SystemTime::now())
            .await
        {
            warn!(%error, key, "failed to mark idempotency record as failed");
        }
    }
}

impl From<OrchestratorError> for models::Error {
    fn from(err: OrchestratorError) -> Self {
        ApiError::from(err).into_model()
    }
}

impl From<SandboxState> for models::SandboxState {
    fn from(state: SandboxState) -> Self {
        match state {
            SandboxState::Pausing
            | SandboxState::Paused
            | SandboxState::Snapshotting
            | SandboxState::Forking => Self::Paused,
            SandboxState::Creating
            | SandboxState::Resuming
            | SandboxState::Running
            | SandboxState::Killing => Self::Running,
        }
    }
}

/// The internal states that the API reports as `state`.
///
/// The list filter must agree with the sandbox answers: a sandbox whose answer
/// says `running` must be returned by `?state=running`, including while it is
/// being created, resumed, or killed.
fn states_for_api_state(state: models::SandboxState) -> Vec<SandboxState> {
    match state {
        models::SandboxState::Running => vec![
            SandboxState::Creating,
            SandboxState::Resuming,
            SandboxState::Running,
            SandboxState::Killing,
        ],
        models::SandboxState::Paused => vec![
            SandboxState::Pausing,
            SandboxState::Paused,
            SandboxState::Snapshotting,
            SandboxState::Forking,
        ],
    }
}

/// The number of sandboxes that the API reports as running.
fn running_sandbox_count(list: &[SandboxMetadata]) -> i32 {
    list.iter()
        .filter(|sandbox| {
            models::SandboxState::from(sandbox.state) == models::SandboxState::Running
        })
        .count()
        .try_into()
        .unwrap_or(i32::MAX)
}

fn started_at(created_at: SystemTime) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::<chrono::Utc>::from(created_at)
}

fn end_at(expires_at: Option<SystemTime>) -> chrono::DateTime<chrono::Utc> {
    expires_at
        .map(chrono::DateTime::<chrono::Utc>::from)
        // distant future for non-expiring sandbox
        .unwrap_or(chrono::DateTime::<chrono::Utc>::from(
            std::time::UNIX_EPOCH + Duration::from_secs(60 * 60 * 24 * 365 * 100),
        ))
}

/// The time at which the orchestrator deletes a paused sandbox by itself.
///
/// It is the earlier of the paused retention deadline and, when the timeout
/// action is delete, the timeout deadline, which a pause does not restart.
/// A sandbox that is not paused has no such time.
fn paused_expires_at(m: &SandboxMetadata) -> Nullable<chrono::DateTime<chrono::Utc>> {
    match (m.state, m.eviction_deadline()) {
        (SandboxState::Paused, Some(deadline)) => Nullable::Present(deadline.into()),
        _ => Nullable::Null,
    }
}

fn paused_retention_seconds_model(m: &SandboxMetadata) -> Nullable<i64> {
    match m.paused_retention {
        Some(retention) => Nullable::Present(retention.as_secs() as i64),
        None => Nullable::Null,
    }
}

/// The paused retention of a request. The generated models check its range.
fn paused_retention_from_model(secs: Option<&Nullable<u64>>) -> Option<Duration> {
    match secs {
        Some(Nullable::Present(secs)) => Some(Duration::from_secs(*secs)),
        Some(Nullable::Null) | None => None,
    }
}

fn volume_mounts_model(mounts: &HashMap<String, String>) -> Vec<models::SandboxVolumeMount> {
    mounts
        .iter()
        .map(|(path, name)| models::SandboxVolumeMount::new(name.clone(), path.clone()))
        .collect()
}

fn volume_mounts_from_model(
    mounts: Option<&[models::SandboxVolumeMount]>,
) -> Result<Option<HashMap<String, String>>, ApiError> {
    let Some(mounts) = mounts.filter(|mounts| !mounts.is_empty()) else {
        return Ok(None);
    };

    let mut result = HashMap::with_capacity(mounts.len());
    for mount in mounts {
        if result
            .insert(mount.path.clone(), mount.name.clone())
            .is_some()
        {
            return Err(ApiError::bad_request(format!(
                "duplicate volume mount path: {}",
                mount.path
            )));
        }
    }
    Ok(Some(result))
}

fn check_snapshot_volume_replacement(
    snapshot_volumes: &[SnapshotVolume],
    explicit_mounts: bool,
) -> Result<(), ApiError> {
    if explicit_mounts && !snapshot_volumes.is_empty() {
        return Err(ApiError::bad_request(
            "this snapshot has volume mounts, which cannot be replaced; \
             omit volumeMounts to restore them",
        ));
    }
    Ok(())
}

/// The restored guest keeps its captured filesystems, so launch-time attached
/// drives are accepted only by snapshots without volumes or attached drives.
fn check_snapshot_attached_drives(
    snapshot: &crate::snapshot::SnapshotRecord<std::sync::Arc<crate::snapshot::SnapshotHandle>>,
    explicit_drives: bool,
) -> Result<(), ApiError> {
    if explicit_drives
        && (!snapshot.config.volume_snapshots.is_empty()
            || !snapshot
                .manifest
                .runtime_manifest()
                .attached_drives
                .is_empty())
    {
        return Err(ApiError::bad_request(
            "this snapshot has volume mounts or attached drives, which cannot be replaced; \
             omit attachedDrives to restore them",
        ));
    }
    Ok(())
}

fn check_attached_drive_overlap(
    drives: &[ExtraDrive],
    volume_mounts: &HashMap<String, String>,
) -> Result<(), ApiError> {
    for path in volume_mounts.keys() {
        let path = normalize_mount_path(path.into())
            .map_err(|error| ApiError::bad_request(error.to_string()))?;
        if let Some(drive) = drives.iter().find(|drive| {
            path.starts_with(drive.mount_path()) || drive.mount_path().starts_with(&path)
        }) {
            return Err(ApiError::bad_request(format!(
                "attached drive '{}' mount path {} overlaps volume mount path {}",
                drive.drive_id(),
                drive.mount_path().display(),
                path.display()
            )));
        }
    }
    Ok(())
}

#[derive(Default)]
struct VolumeLaunchCleanup {
    reserved_ids: Vec<String>,
    created_ids: Vec<String>,
}

impl VolumeLaunchCleanup {
    async fn rollback(&self, manager: &VolumeManager, owner: &str) {
        let _ = manager.release_for(owner, &self.reserved_ids).await;
        cleanup_volume_ids(manager, &self.created_ids).await;
    }
}

#[derive(Default)]
struct PreparedVolumeMounts {
    drives: Vec<ExtraDrive>,
    mounts: HashMap<String, String>,
    cleanup: VolumeLaunchCleanup,
}

async fn prepare_volume_mounts(
    api: &ApiImpl,
    sandbox_id: SandboxId,
    mounts: Option<&HashMap<String, String>>,
) -> Result<PreparedVolumeMounts, ApiError> {
    let Some(mounts) = mounts.filter(|mounts| !mounts.is_empty()) else {
        return Ok(PreparedVolumeMounts::default());
    };
    let owner = sandbox_id.to_string();
    let (drives, mounts) = resolve_volume_mounts(&api.volume_manager, mounts, &owner).await?;
    let reserved_ids = mounts.values().cloned().collect();
    Ok(PreparedVolumeMounts {
        drives,
        mounts,
        cleanup: VolumeLaunchCleanup {
            reserved_ids,
            created_ids: Vec::new(),
        },
    })
}

async fn cleanup_fork_volume_children(
    manager: &VolumeManager,
    children: &HashMap<SandboxId, Vec<String>>,
    shared_ro_ids: &[String],
) {
    for (owner, created_ids) in children {
        let owner = owner.to_string();
        let _ = manager.release_for(&owner, created_ids).await;
        let _ = manager.release_for(&owner, shared_ro_ids).await;
        cleanup_volume_ids(manager, created_ids).await;
    }
}

async fn cleanup_volume_ids(manager: &VolumeManager, volume_ids: &[String]) {
    for volume_id in volume_ids {
        let _ = manager.delete(volume_id).await;
    }
}

async fn prepare_volume_fork_specs(
    manager: &VolumeManager,
    source: &SandboxMetadata,
    count: u32,
) -> Result<
    (
        Vec<SandboxForkChildSpec>,
        HashMap<SandboxId, Vec<String>>,
        Vec<String>,
    ),
    ApiError,
> {
    let source_owner = source.id.to_string();
    let mut source_volumes = HashMap::with_capacity(source.volume_mounts.len());
    for reference in source.volume_mounts.values() {
        let volume = manager.get(reference).await.map_err(ApiError::from)?;
        source_volumes.insert(reference, volume);
    }
    let shared_ro_ids: Vec<String> = source_volumes
        .values()
        .filter(|v| v.mode == VolumeMode::ReadOnly)
        .map(|v| v.id.clone())
        .collect();

    let mut children: HashMap<SandboxId, Vec<String>> = HashMap::new();
    let mut specs = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let child_id = SandboxId::new();
        let owner = child_id.to_string();
        children.entry(child_id).or_default();
        let mut volume_mounts = HashMap::with_capacity(source.volume_mounts.len());
        let mut child_mounts = HashMap::new();
        let mut replace_drive_ids = Vec::new();

        for (mount_path, reference) in &source.volume_mounts {
            let volume = source_volumes
                .get(reference)
                .expect("source volume was resolved above");
            if volume.mode == VolumeMode::Exclusive {
                let child_name = format!("volume-fork-{}", Uuid::now_v7().simple());
                let child = match manager
                    .create_child_for_owner(
                        &volume.id,
                        child_name,
                        VolumeMode::Exclusive,
                        volume.size_mb,
                        &source_owner,
                        &owner,
                    )
                    .await
                {
                    Ok(child) => child,
                    Err(error) => {
                        cleanup_fork_volume_children(manager, &children, &shared_ro_ids).await;
                        return Err(ApiError::from(error));
                    }
                };
                children.entry(child_id).or_default().push(child.id.clone());
                child_mounts.insert(mount_path.clone(), child.id.clone());
                replace_drive_ids.push((volume.id.clone(), child.id.clone()));
                volume_mounts.insert(mount_path.clone(), child.id);
            } else {
                volume_mounts.insert(mount_path.clone(), volume.id.clone());
                child_mounts.insert(mount_path.clone(), volume.id.clone());
            }
        }

        let (extra_drives, _) = match resolve_volume_mounts(manager, &child_mounts, &owner).await {
            Ok(result) => result,
            Err(error) => {
                cleanup_fork_volume_children(manager, &children, &shared_ro_ids).await;
                return Err(error);
            }
        };

        specs.push(SandboxForkChildSpec {
            sandbox_id: child_id,
            volume_mounts,
            extra_drives,
            replace_drive_ids,
        });
    }

    Ok((specs, children, shared_ro_ids))
}

async fn snapshot_sandbox_volumes(
    api: &ApiImpl,
    metadata: &SandboxMetadata,
) -> Result<Vec<SnapshotVolume>, ApiError> {
    let mut snapshots = Vec::with_capacity(metadata.volume_mounts.len());
    for (mount_path, reference) in &metadata.volume_mounts {
        let snapshot = api
            .volume_manager
            .snapshot_volume_state(reference)
            .await
            .map_err(ApiError::from)?;
        snapshots.push(SnapshotVolume {
            mount_path: mount_path.clone(),
            mode: snapshot.mode,
            size_mb: snapshot.size_mb,
            layers: snapshot.backing_layers,
        });
    }
    Ok(snapshots)
}

async fn restore_snapshot_volume_mounts(
    api: &ApiImpl,
    sandbox_id: SandboxId,
    snapshot: &crate::snapshot::SnapshotRecord<std::sync::Arc<crate::snapshot::SnapshotHandle>>,
) -> Result<PreparedVolumeMounts, ApiError> {
    let owner = sandbox_id.to_string();
    let count = snapshot.config.volume_snapshots.len();
    let mut prepared = PreparedVolumeMounts {
        drives: Vec::with_capacity(count),
        mounts: HashMap::with_capacity(count),
        cleanup: VolumeLaunchCleanup {
            reserved_ids: Vec::with_capacity(count),
            created_ids: Vec::with_capacity(count),
        },
    };
    let result = async {
        for volume_snapshot in &snapshot.config.volume_snapshots {
            let mount_path = normalize_mount_path(volume_snapshot.mount_path.clone().into())
                .map_err(|error| ApiError::bad_request(error.to_string()))?;
            let name = format!("volume-restore-{}", Uuid::now_v7().simple());
            let child = api
                .volume_manager
                .create_from_snapshot(
                    name,
                    volume_snapshot.mode,
                    volume_snapshot.size_mb,
                    volume_snapshot.layers.clone(),
                    Some(&owner),
                )
                .await
                .map_err(ApiError::from)?;
            prepared.cleanup.reserved_ids.push(child.id.clone());
            prepared.cleanup.created_ids.push(child.id.clone());
            let normalized_path = mount_path.to_string_lossy().into_owned();
            let drive = api
                .volume_manager
                .prepare_mount_drive(&child, mount_path)
                .await
                .map_err(ApiError::from)?;
            prepared.drives.push(drive);
            prepared.mounts.insert(normalized_path, child.id);
        }
        Ok(())
    }
    .await;
    if let Err(error) = result {
        prepared.cleanup.rollback(&api.volume_manager, &owner).await;
        return Err(error);
    }
    Ok(prepared)
}

impl From<SandboxTimeoutAction> for models::SandboxOnTimeout {
    fn from(action: SandboxTimeoutAction) -> Self {
        match action {
            SandboxTimeoutAction::Pause => Self::Pause,
            SandboxTimeoutAction::Delete => Self::Kill,
        }
    }
}

impl From<SandboxMetadata> for models::ListedSandbox {
    fn from(m: SandboxMetadata) -> Self {
        let expires_at = paused_expires_at(&m);
        let paused_retention_seconds = paused_retention_seconds_model(&m);
        Self {
            template_id: m.snapshot_id,
            alias: m.snapshot_alias,
            sandbox_id: m.id.into(),
            client_id: "".to_string(), // Deprecated field, only reserved for E2B Python SDK.
            started_at: started_at(m.created_at),
            end_at: end_at(m.expires_at),
            cpu_count: m.resources.cpu_count,
            memory_mb: m.resources.memory_mib,
            disk_size_mb: m.resources.disk_size_mib,
            metadata: m.user_metadata,
            state: m.state.into(),
            envd_version: m.runtime_versions.envd_version.clone(),
            paused_retention_seconds,
            expires_at,
            volume_mounts: Some(volume_mounts_model(&m.volume_mounts)),
        }
    }
}

impl From<SandboxMetadata> for models::Sandbox {
    fn from(m: SandboxMetadata) -> Self {
        Self {
            template_id: m.snapshot_id,
            sandbox_id: m.id.into(),
            alias: m.snapshot_alias,
            client_id: "".to_string(), // Deprecated field, only reserved for E2B Python SDK.
            envd_version: m.runtime_versions.envd_version.clone(),
            envd_access_token: None,
            traffic_access_token: None,
            domain: None,
        }
    }
}

impl From<&SandboxNetworkPolicy> for models::SandboxNetworkConfig {
    fn from(policy: &SandboxNetworkPolicy) -> Self {
        let egress = &policy.egress;
        Self {
            allow_public_traffic: Some(policy.allow_public_traffic),
            allow_out: (!egress.allowed_cidrs.is_empty() || !egress.allowed_domains.is_empty())
                .then(|| {
                    egress
                        .allowed_cidrs
                        .iter()
                        .map(ToString::to_string)
                        .chain(egress.allowed_domains.iter().cloned())
                        .collect()
                }),
            deny_out: (!egress.denied_cidrs.is_empty()).then(|| {
                egress
                    .denied_cidrs
                    .iter()
                    .map(ToString::to_string)
                    .collect()
            }),
            dns_servers: egress
                .dns_servers
                .as_ref()
                .map(|ips| ips.iter().map(ToString::to_string).collect()),
            mask_request_host: None,
        }
    }
}

fn base_policy_from_allow_internet_access(value: Option<bool>) -> BaseSandboxNetworkPolicy {
    match value {
        Some(true) => BaseSandboxNetworkPolicy::Allow,
        Some(false) => BaseSandboxNetworkPolicy::Deny,
        None => BaseSandboxNetworkPolicy::Default,
    }
}

fn allow_internet_access_from_base_policy(policy: BaseSandboxNetworkPolicy) -> Nullable<bool> {
    match policy {
        BaseSandboxNetworkPolicy::Default => Nullable::Null,
        BaseSandboxNetworkPolicy::Allow => Nullable::Present(true),
        BaseSandboxNetworkPolicy::Deny => Nullable::Present(false),
    }
}

impl From<SandboxMetadata> for models::SandboxDetail {
    fn from(m: SandboxMetadata) -> Self {
        let network = (!m.network_policy.allow_public_traffic
            || m.network_policy.has_explicit_egress_rules())
        .then(|| models::SandboxNetworkConfig::from(&m.network_policy));
        let allow_internet_access = Some(allow_internet_access_from_base_policy(
            m.network_policy.base_policy,
        ));
        let expires_at = paused_expires_at(&m);
        let paused_retention_seconds = paused_retention_seconds_model(&m);

        Self {
            template_id: m.snapshot_id,
            alias: m.snapshot_alias,
            sandbox_id: m.id.into(),
            client_id: "".to_string(), // Deprecated field, only reserved for E2B Python SDK.
            started_at: started_at(m.created_at),
            end_at: end_at(m.expires_at),
            envd_version: m.runtime_versions.envd_version.clone(),
            envd_access_token: None,
            allow_internet_access,
            domain: None,
            cpu_count: m.resources.cpu_count,
            memory_mb: m.resources.memory_mib,
            disk_size_mb: m.resources.disk_size_mib,
            metadata: m.user_metadata,
            state: m.state.into(),
            network,
            lifecycle: Some(models::SandboxLifecycle {
                auto_resume: m.auto_resume,
                on_timeout: m.timeout_action.into(),
            }),
            paused_retention_seconds,
            expires_at,
            volume_mounts: Some(volume_mounts_model(&m.volume_mounts)),
        }
    }
}

impl ApiImpl {
    fn sandbox_model(&self, metadata: SandboxMetadata) -> models::Sandbox {
        let traffic_access_token = (!metadata.network_policy.allow_public_traffic)
            .then(|| self.traffic_access_token(metadata.id));
        let envd_access_token = self
            .orchestrator
            .get_envd_access_token(&metadata)
            .map(|token| token.expose().to_owned());
        let mut sandbox = models::Sandbox::from(metadata);
        sandbox.envd_access_token = envd_access_token;
        sandbox.traffic_access_token = Some(match traffic_access_token {
            Some(token) => Nullable::Present(token),
            None => Nullable::Null,
        });
        sandbox.domain = self
            .sandbox_proxy_domains()
            .first()
            .map(|domain| Nullable::Present(domain.clone()));
        sandbox
    }

    fn sandbox_detail_model(&self, metadata: SandboxMetadata) -> models::SandboxDetail {
        let envd_access_token = self
            .orchestrator
            .get_envd_access_token(&metadata)
            .map(|token| token.expose().to_owned());
        let mut sandbox = models::SandboxDetail::from(metadata);
        sandbox.envd_access_token = envd_access_token;
        sandbox.domain = self
            .sandbox_proxy_domains()
            .first()
            .map(|domain| Nullable::Present(domain.clone()));
        sandbox
    }
}

fn parse_metadata_filter(raw: &Option<String>) -> Option<HashMap<String, String>> {
    let raw = raw.as_ref()?;
    let map: HashMap<String, String> = url::form_urlencoded::parse(raw.as_bytes())
        .filter(|(key, value)| !key.is_empty() && !value.is_empty())
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect();
    if map.is_empty() {
        None
    } else {
        Some(map)
    }
}

fn duration_from_secs(secs: Option<u32>) -> Option<Duration> {
    secs.map(|s| Duration::from_secs(s as u64))
}

fn cold_start_resources(body: &models::NewColdSandbox) -> Result<SandboxResources, ApiError> {
    let config = ConfigManager::global_config();
    let default_cpu = config.machine.vcpu_count;
    let default_mem = config.machine.mem_size_mib;
    let cpu_count = body.cpu_count.unwrap_or(default_cpu);
    if cpu_count == 0 {
        return Err(ApiError::bad_request("cpuCount must be greater than 0"));
    }
    let memory_mib = body.memory_mb.unwrap_or(default_mem);
    if memory_mib < 128 {
        return Err(ApiError::bad_request("memoryMB must be at least 128"));
    }
    let disk_size_mib = body.disk_size_mb.unwrap_or(0);
    if body.disk_size_mb.is_some() && (disk_size_mib < 1024 || !disk_size_mib.is_multiple_of(1024))
    {
        return Err(ApiError::bad_request(
            "diskSizeMB must be at least 1024 and divisible by 1024",
        ));
    }
    Ok(SandboxResources {
        cpu_count,
        memory_mib,
        // Zero means omitted; the orchestrator fills it from the resolved rootfs.
        disk_size_mib,
    })
}

/// Build source image configs from the resolved rootfs and attached drives.
fn build_image_configs(
    rootfs: &ResolvedBlockImage,
    attached: &[super::attached_drives::ResolvedAttachedDrive],
) -> ImageConfigs {
    let mut image_configs = ImageConfigs::new();
    if let Some(config) = &rootfs.raw_config {
        image_configs.add(None::<String>, "/", config.clone());
    }
    for r in attached {
        if let Some(config) = &r.raw_config {
            image_configs.add(
                Some(r.drive.drive_id()),
                r.drive.mount_path().display().to_string(),
                config.clone(),
            );
        }
    }
    image_configs
}

/// Convert a generated params model into the internal params map.
fn params_model_to_map(
    model: &std::collections::HashMap<String, agentenv_http_server::types::Object>,
) -> serde_json::Map<String, serde_json::Value> {
    model
        .iter()
        .map(|(key, value)| (key.clone(), value.0.clone()))
        .collect()
}

/// Convert stored params into the generated response model. Absent params
/// yield an empty object (empty params).
fn params_map_to_model(
    params: Option<&serde_json::Map<String, serde_json::Value>>,
) -> std::collections::HashMap<String, agentenv_http_server::types::Object> {
    match params {
        Some(map) => map
            .iter()
            .map(|(key, value)| {
                (
                    key.clone(),
                    agentenv_http_server::types::Object(value.clone()),
                )
            })
            .collect(),
        None => std::collections::HashMap::new(),
    }
}

/// Reject non-empty custom extension params when no custom extension is
/// configured. Empty params (absent or `{}`) are always allowed.
fn validate_custom_extension_params(params: Option<&CustomExtensionParams>) -> anyhow::Result<()> {
    if !crate::sandbox::custom_extension_params_is_empty(params)
        && crate::sandbox::CustomExtensionClient::global().is_none()
    {
        anyhow::bail!(
            "customExtensionParams requires the custom extension to be configured ([custom_extension].url)"
        );
    }
    Ok(())
}

fn network_policy_from_create(
    allow_internet_access: Option<bool>,
    network: Option<&models::SandboxNetworkConfig>,
) -> anyhow::Result<SandboxNetworkPolicy> {
    let base_policy = base_policy_from_allow_internet_access(allow_internet_access);
    let allow_out = network.and_then(|network| network.allow_out.clone());
    let deny_out = network.and_then(|network| network.deny_out.clone());
    let dns_servers = network.and_then(|network| network.dns_servers.as_deref());
    let egress = SandboxNetworkEgressPolicy::new(allow_out, deny_out, dns_servers)?;
    let allow_public_traffic = network
        .and_then(|network| network.allow_public_traffic)
        .unwrap_or(true);
    let policy = SandboxNetworkPolicy::new(allow_public_traffic, base_policy, egress);
    validate_ipv4_cidrs(&policy)?;
    validate_domain_allowlist(&policy)?;
    Ok(policy)
}

fn network_policy_from_update(
    body: &models::SandboxNetworkUpdateConfig,
) -> anyhow::Result<SandboxNetworkPolicy> {
    let policy = SandboxNetworkEgressPolicy::new(
        body.allow_out.clone(),
        body.deny_out.clone(),
        body.dns_servers.as_deref(),
    )?;
    let policy = SandboxNetworkPolicy::new(
        true,
        base_policy_from_allow_internet_access(body.allow_internet_access),
        policy,
    );
    validate_ipv4_cidrs(&policy)?;
    validate_domain_allowlist(&policy)?;
    Ok(policy)
}

fn validate_ipv4_cidrs(policy: &SandboxNetworkPolicy) -> anyhow::Result<()> {
    if policy
        .egress
        .allowed_cidrs
        .iter()
        .chain(policy.egress.denied_cidrs.iter())
        .any(|cidr| matches!(cidr, ipnetwork::IpNetwork::V6(_)))
    {
        anyhow::bail!("IPv6 CIDRs are not supported by the sandbox network API");
    }
    Ok(())
}

fn validate_domain_allowlist(policy: &SandboxNetworkPolicy) -> anyhow::Result<()> {
    use crate::sandbox::ALL_INTERNET_TRAFFIC_CIDR;

    // E2B's domain inspection applies to HTTP/HTTPS (TCP 80/443); other TCP
    // ports remain CIDR-only. Do not reject a mixed domain/CIDR policy here:
    // the runtime still honors its explicit CIDR grants on every port.
    if policy.has_domain_allow_rules()
        && !policy
            .egress
            .denied_cidrs
            .iter()
            .any(|cidr| cidr == &ALL_INTERNET_TRAFFIC_CIDR)
    {
        anyhow::bail!("allowOut contains domains but denyOut is missing {ALL_INTERNET_TRAFFIC_CIDR} (ALL_TRAFFIC)");
    }
    Ok(())
}

impl ApiImpl {
    /// Reserve `key` for a sandbox creation whose parameters serialize to the
    /// fingerprint of `body`. A replayed request answers from the reservation
    /// instead of spawning a second creation task.
    async fn reserve_create_key(
        &self,
        key: &str,
        body: impl serde::Serialize,
    ) -> CreateReservationOutcome {
        let fingerprint = match create_request_fingerprint(body) {
            Ok(fingerprint) => fingerprint,
            Err(error) => {
                warn!(%error, key, "failed to fingerprint idempotent creation request");
                return CreateReservationOutcome::ReserveFailed(format!(
                    "failed to fingerprint idempotent creation request: {error}"
                ));
            }
        };
        match self
            .orchestrator
            .idempotency_records()
            .reserve(key, &fingerprint, SystemTime::now())
            .await
        {
            Ok(CreateReservation::Reserved) => CreateReservationOutcome::Reserved(key.to_string()),
            Ok(CreateReservation::Completed {
                sandbox_id,
                response,
            }) => match serde_json::from_value::<models::Sandbox>(response) {
                Ok(body) => CreateReservationOutcome::Completed { sandbox_id, body },
                Err(error) => {
                    warn!(%error, key, "stored idempotency answer is invalid");
                    CreateReservationOutcome::StoredAnswerInvalid(error.to_string())
                }
            },
            Ok(CreateReservation::InProgress) => CreateReservationOutcome::InProgress,
            Ok(CreateReservation::FingerprintMismatch { sandbox_id }) => {
                CreateReservationOutcome::FingerprintMismatch { sandbox_id }
            }
            Err(error) => {
                warn!(%error, key, "failed to reserve idempotency key");
                CreateReservationOutcome::ReserveFailed(error.to_string())
            }
        }
    }

    /// Creates a sandbox from a template or snapshot. `attached_drives` are
    /// added at launch and are only accepted by the v2 endpoint.
    async fn create_sandbox_from_snapshot(
        &self,
        body: &models::NewSandbox,
        attached_drives: Option<&[models::AttachedDrive]>,
        idempotency_key: Option<&str>,
    ) -> Result<SandboxesPostResponse, ()> {
        let timer = SandboxStageTimer::new("create_warm");
        let snapshot = match timer
            .time(
                "load_snapshot",
                self.snapshot_manager
                    .load_runnable_distributed(&body.template_id),
            )
            .await
        {
            Ok(Some(snapshot)) => snapshot,
            Ok(None) => {
                return Ok(SandboxesPostResponse::Status400_BadRequest(
                    ApiError::bad_request(format!("template {} not found", body.template_id))
                        .into_model(),
                ));
            }
            Err(err) => {
                warn!(error = ?err, template_id = %body.template_id, "failed to load runnable snapshot");
                let error = ApiError::from_reusable_snapshot_manager(&err);
                return Ok(match error {
                    ApiError::BadRequest(_) => {
                        SandboxesPostResponse::Status400_BadRequest(error.into_model())
                    }
                    ApiError::ServiceUnavailable(_) => {
                        SandboxesPostResponse::Status503_ServiceUnavailable(error.into_model())
                    }
                    other => SandboxesPostResponse::Status500_ServerError(
                        other.into_server_error_model(),
                    ),
                });
            }
        };

        let network_policy =
            match network_policy_from_create(body.allow_internet_access, body.network.as_ref()) {
                Ok(network) => network,
                Err(err) => {
                    return Ok(SandboxesPostResponse::Status400_BadRequest(
                        ApiError::bad_request(err.to_string()).into_model(),
                    ));
                }
            };

        let custom_params = body
            .custom_extension_params
            .as_ref()
            .map(params_model_to_map);
        if let Err(err) = validate_custom_extension_params(custom_params.as_ref()) {
            return Ok(SandboxesPostResponse::Status400_BadRequest(
                ApiError::bad_request(err.to_string()).into_model(),
            ));
        }

        if let Err(error) = check_snapshot_volume_replacement(
            &snapshot.config.volume_snapshots,
            body.volume_mounts.is_some(),
        ) {
            return Ok(SandboxesPostResponse::Status400_BadRequest(
                error.into_bad_request_model(),
            ));
        }
        if let Err(error) = check_snapshot_attached_drives(&snapshot, attached_drives.is_some()) {
            return Ok(SandboxesPostResponse::Status400_BadRequest(
                error.into_bad_request_model(),
            ));
        }
        let attached_drives = attached_drives.unwrap_or_default();
        let requested_drive_count =
            attached_drives.len() + body.volume_mounts.as_ref().map_or(0, Vec::len);
        let free_slots = snapshot.manifest.runtime_manifest().free_drive_slots();
        if requested_drive_count > free_slots {
            return Ok(SandboxesPostResponse::Status400_BadRequest(
                ApiError::bad_request(format!(
                    "this snapshot has {free_slots} free drive slots, but \
                     {requested_drive_count} attached drives and volumes were requested"
                ))
                .into_model(),
            ));
        }
        let image_resolver = self.image_resolver();
        let attached_drives: Vec<_> = match timer
            .time(
                "resolve_attached_drives",
                resolve_attached_drives(attached_drives, image_resolver.as_ref()),
            )
            .await
        {
            Ok(resolved) => resolved
                .into_iter()
                .map(|resolved| resolved.drive.with_kind(ExtraDriveKind::LaunchSlot))
                .collect(),
            Err(err) => {
                warn!(error = %err.message(), "failed to resolve attached drives");
                return Ok(err.client_or_server_response(
                    SandboxesPostResponse::Status400_BadRequest,
                    SandboxesPostResponse::Status500_ServerError,
                ));
            }
        };

        let extra_drives_in_snapshot =
            body.volume_mounts.is_none() && !snapshot.config.volume_snapshots.is_empty();
        let explicit_volume_mounts = if let Some(mounts) = body.volume_mounts.as_deref() {
            let mounts = match volume_mounts_from_model(Some(mounts)) {
                Ok(mounts) => mounts,
                Err(error) => {
                    return Ok(SandboxesPostResponse::Status400_BadRequest(
                        error.into_bad_request_model(),
                    ));
                }
            };
            if let Some(mounts) = &mounts {
                if let Err(error) = check_attached_drive_overlap(&attached_drives, mounts) {
                    return Ok(SandboxesPostResponse::Status400_BadRequest(
                        error.into_bad_request_model(),
                    ));
                }
            }
            Some(mounts)
        } else {
            None
        };

        let timeout = duration_from_secs(body.timeout);
        let timeout_action = match body.auto_pause {
            Some(false) => SandboxTimeoutAction::Delete,
            _ => SandboxTimeoutAction::Pause,
        };
        let paused_retention = paused_retention_from_model(body.paused_retention_seconds.as_ref());
        let auto_resume = body.auto_resume.as_ref().is_some_and(|cfg| cfg.enabled);
        let user_metadata = body.metadata.clone();
        let env_vars = body
            .env_vars
            .clone()
            .filter(|env_vars| !env_vars.is_empty());
        let secure = body.secure == Some(true);
        // Reserve the idempotency key before spawning the creation task. The
        // SandboxId is generated inside the task, so a replayed request would
        // otherwise start a second task with a fresh ID that the key can no
        // longer detect.
        let idempotency = match idempotency_key {
            None => None,
            Some(key) => match self.reserve_create_key(key, body).await {
                CreateReservationOutcome::Reserved(idempotency) => Some(idempotency),
                CreateReservationOutcome::Completed { sandbox_id, body } => {
                    return Ok(
                        SandboxesPostResponse::Status201_TheSandboxWasCreatedSuccessfully {
                            body,
                            x_agentenv_sandbox_id: Some(sandbox_id),
                        },
                    );
                }
                CreateReservationOutcome::InProgress => {
                    return Ok(SandboxesPostResponse::Status409_Conflict(
                        idempotency_in_progress_error(key),
                    ));
                }
                CreateReservationOutcome::FingerprintMismatch { sandbox_id } => {
                    return Ok(SandboxesPostResponse::Status409_Conflict(
                        idempotency_mismatch_error(key, &sandbox_id),
                    ));
                }
                CreateReservationOutcome::StoredAnswerInvalid(error) => {
                    return Ok(SandboxesPostResponse::Status500_ServerError(
                        ApiError::internal(format!(
                            "stored idempotency answer for key '{key}' is invalid: {error}"
                        ))
                        .into_model(),
                    ));
                }
                CreateReservationOutcome::ReserveFailed(error) => {
                    return Ok(SandboxesPostResponse::Status500_ServerError(
                        ApiError::internal(format!(
                            "failed to reserve idempotency key '{key}': {error}"
                        ))
                        .into_model(),
                    ));
                }
            },
        };
        let api = self.clone();
        let task_idempotency = idempotency.clone();
        let (response_tx, response_rx) = tokio::sync::oneshot::channel();
        // Run volume restoration, lease acquisition, sandbox launch, and failure
        // cleanup in a detached task so an HTTP client disconnect cannot strand
        // a volume lease or leaked restored volume.
        tokio::spawn(
            async move {
                let sandbox_id = SandboxId::new();
                let PreparedVolumeMounts {
                    drives: volume_drives,
                    mounts: volume_mounts,
                    cleanup: volume_cleanup,
                } = if let Some(mounts) = explicit_volume_mounts {
                    match prepare_volume_mounts(&api, sandbox_id, mounts.as_ref()).await {
                        Ok(prepared) => prepared,
                        Err(error) => {
                            fail_idempotency_if_reserved(&api, &task_idempotency).await;
                            let _ = response_tx.send(match error {
                                ApiError::Conflict(_) => {
                                    SandboxesPostResponse::Status409_Conflict(error.into_model())
                                }
                                ApiError::BadRequest(_) | ApiError::NotFound(_) => {
                                    SandboxesPostResponse::Status400_BadRequest(
                                        error.into_bad_request_model(),
                                    )
                                }
                                other => SandboxesPostResponse::Status500_ServerError(
                                    other.into_server_error_model(),
                                ),
                            });
                            return;
                        }
                    }
                } else {
                    match restore_snapshot_volume_mounts(&api, sandbox_id, &snapshot).await {
                        Ok(restored) => restored,
                        Err(error) => {
                            fail_idempotency_if_reserved(&api, &task_idempotency).await;
                            let _ = response_tx.send(match error {
                                ApiError::Internal(_) => {
                                    SandboxesPostResponse::Status500_ServerError(error.into_model())
                                }
                                other => SandboxesPostResponse::Status400_BadRequest(
                                    other.into_bad_request_model(),
                                ),
                            });
                            return;
                        }
                    }
                };
                if response_tx.is_closed() {
                    volume_cleanup
                        .rollback(&api.volume_manager, &sandbox_id.to_string())
                        .await;
                    fail_idempotency_if_reserved(&api, &task_idempotency).await;
                    return;
                }
                // Attached drives take the first free slots, before volumes.
                let mut extra_drives = attached_drives;
                extra_drives.extend(volume_drives);

                let request = CreateSandboxRequest {
                    source: SandboxLaunchSource::Snapshot(Box::new(snapshot)),
                    extra_drives,
                    extra_drives_in_snapshot,
                    timeout,
                    timeout_action,
                    paused_retention,
                    auto_resume,
                    user_metadata,
                    env_vars,
                    network_policy,
                    secure,
                    custom_extension_params: custom_params,
                    volume_mounts,
                };

                let response = match api
                    .orchestrator
                    .create_sandbox_with_id(sandbox_id, request)
                    .await
                {
                    Ok(metadata) => {
                        let sandbox_id = metadata.id.to_string();
                        let body = api.sandbox_model(metadata);
                        if let Some(key) = &task_idempotency {
                            match serde_json::to_value(body.clone()) {
                                Ok(response) => {
                                    if let Err(error) = api
                                        .orchestrator
                                        .idempotency_records()
                                        .complete(key, &sandbox_id, response, SystemTime::now())
                                        .await
                                    {
                                        warn!(%error, key, "failed to store completed idempotency record");
                                    }
                                }
                                Err(error) => {
                                    warn!(%error, key, "failed to serialize the idempotency answer");
                                    fail_idempotency_if_reserved(&api, &task_idempotency).await;
                                }
                            }
                        }
                        SandboxesPostResponse::Status201_TheSandboxWasCreatedSuccessfully {
                            body,
                            x_agentenv_sandbox_id: Some(sandbox_id),
                        }
                    }
                    Err(err) => {
                        volume_cleanup
                            .rollback(&api.volume_manager, &sandbox_id.to_string())
                            .await;
                        fail_idempotency_if_reserved(&api, &task_idempotency).await;
                        // The custom extension rejected the start hook with a 4xx
                        // (start-resume for template-based creates).
                        if let Some(message) = hook_client_error_message(&err) {
                            SandboxesPostResponse::Status400_BadRequest(
                                ApiError::bad_request(message).into_model(),
                            )
                        } else {
                            SandboxesPostResponse::Status500_ServerError(
                                ApiError::internal_from(&err).into_model(),
                            )
                        }
                    }
                };
                let _ = response_tx.send(response);
            }
            .instrument(tracing::Span::current()),
        );

        match response_rx.await {
            Ok(response) => Ok(response),
            Err(_) => {
                fail_idempotency_if_reserved(self, &idempotency).await;
                Ok(SandboxesPostResponse::Status500_ServerError(
                    ApiError::internal("sandbox creation task terminated unexpectedly")
                        .into_model(),
                ))
            }
        }
    }
}

#[async_trait]
impl Sandboxes<()> for ApiImpl {
    type Claims = super::Claims;

    async fn sandboxes_cold_post(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        header_params: &models::SandboxesColdPostHeaderParams,
        body: &models::NewColdSandbox,
    ) -> Result<SandboxesColdPostResponse, ()> {
        let image_resolver = self.image_resolver();
        let timer = SandboxStageTimer::new("create_cold");
        // TODO: Move cold-start image resolution into an async create operation
        // once the API supports 202 Accepted + status polling.
        let resolved_rootfs = match timer
            .time("resolve_rootfs", image_resolver.resolve(&body.image))
            .await
        {
            Ok(resolved) => resolved,
            Err(err) if err.is_user_error() => {
                return Ok(SandboxesColdPostResponse::Status400_BadRequest(
                    ApiError::bad_request(err.to_string()).into_model(),
                ));
            }
            Err(err) => {
                warn!(error = %format_args!("{err:#}"), image = %body.image, "failed to resolve sandbox rootfs image");
                return Ok(SandboxesColdPostResponse::Status500_ServerError(
                    ApiError::internal(format!(
                        "resolve sandbox rootfs image '{}': {err:#}",
                        body.image
                    ))
                    .into_model(),
                ));
            }
        };
        let resources = match cold_start_resources(body) {
            Ok(resources) => resources,
            Err(err) => {
                return Ok(SandboxesColdPostResponse::Status400_BadRequest(
                    err.into_bad_request_model(),
                ));
            }
        };
        let resolved_attached = match timer
            .time(
                "resolve_attached_drives",
                resolve_attached_drives(
                    body.attached_drives.as_deref().unwrap_or_default(),
                    image_resolver.as_ref(),
                ),
            )
            .await
        {
            Ok(resolved) => resolved,
            Err(err) => {
                warn!(error = %err.message(), "failed to resolve attached drives");
                return Ok(err.client_or_server_response(
                    SandboxesColdPostResponse::Status400_BadRequest,
                    SandboxesColdPostResponse::Status500_ServerError,
                ));
            }
        };

        let network_policy =
            match network_policy_from_create(body.allow_internet_access, body.network.as_ref()) {
                Ok(network) => network,
                Err(err) => {
                    return Ok(SandboxesColdPostResponse::Status400_BadRequest(
                        ApiError::bad_request(err.to_string()).into_model(),
                    ));
                }
            };

        let custom_params = body
            .custom_extension_params
            .as_ref()
            .map(params_model_to_map);
        if let Err(err) = validate_custom_extension_params(custom_params.as_ref()) {
            return Ok(SandboxesColdPostResponse::Status400_BadRequest(
                ApiError::bad_request(err.to_string()).into_model(),
            ));
        }

        let requested_volume_mounts = match volume_mounts_from_model(body.volume_mounts.as_deref())
        {
            Ok(mounts) => mounts,
            Err(error) => {
                return Ok(SandboxesColdPostResponse::Status400_BadRequest(
                    error.into_bad_request_model(),
                ));
            }
        };
        let extra_boot_args = body.extra_boot_args.clone();
        let timeout = duration_from_secs(body.timeout);
        let timeout_action = match body.auto_pause {
            Some(false) => SandboxTimeoutAction::Delete,
            _ => SandboxTimeoutAction::Pause,
        };
        let paused_retention = paused_retention_from_model(body.paused_retention_seconds.as_ref());
        let auto_resume = body.auto_resume.as_ref().is_some_and(|cfg| cfg.enabled);
        let user_metadata = body.metadata.clone();
        let env_vars = body
            .env_vars
            .clone()
            .filter(|env_vars| !env_vars.is_empty());
        let secure = body.secure == Some(true);
        // Reserve the idempotency key before spawning the creation task, for
        // the same reason as in the warm path.
        let idempotency = match idempotency_key(header_params.idempotency_key.as_deref()) {
            None => None,
            Some(key) => match self.reserve_create_key(key, body).await {
                CreateReservationOutcome::Reserved(idempotency) => Some(idempotency),
                CreateReservationOutcome::Completed { sandbox_id, body } => {
                    return Ok(
                        SandboxesColdPostResponse::Status201_TheSandboxWasCreatedSuccessfully {
                            body,
                            x_agentenv_sandbox_id: Some(sandbox_id),
                        },
                    );
                }
                CreateReservationOutcome::InProgress => {
                    return Ok(SandboxesColdPostResponse::Status409_Conflict(
                        idempotency_in_progress_error(key),
                    ));
                }
                CreateReservationOutcome::FingerprintMismatch { sandbox_id } => {
                    return Ok(SandboxesColdPostResponse::Status409_Conflict(
                        idempotency_mismatch_error(key, &sandbox_id),
                    ));
                }
                CreateReservationOutcome::StoredAnswerInvalid(error) => {
                    return Ok(SandboxesColdPostResponse::Status500_ServerError(
                        ApiError::internal(format!(
                            "stored idempotency answer for key '{key}' is invalid: {error}"
                        ))
                        .into_model(),
                    ));
                }
                CreateReservationOutcome::ReserveFailed(error) => {
                    return Ok(SandboxesColdPostResponse::Status500_ServerError(
                        ApiError::internal(format!(
                            "failed to reserve idempotency key '{key}': {error}"
                        ))
                        .into_model(),
                    ));
                }
            },
        };
        let api = self.clone();
        let task_idempotency = idempotency.clone();
        let (response_tx, response_rx) = tokio::sync::oneshot::channel();
        // Run volume lease acquisition, cold launch, and failure cleanup in a
        // detached task so an HTTP client disconnect cannot strand a lease.
        tokio::spawn(
            async move {
                let sandbox_id = SandboxId::new();
                let PreparedVolumeMounts {
                    drives: volume_drives,
                    mounts: volume_mounts,
                    cleanup: volume_cleanup,
                } = match prepare_volume_mounts(&api, sandbox_id, requested_volume_mounts.as_ref())
                    .await
                {
                    Ok(prepared) => prepared,
                    Err(error) => {
                        fail_idempotency_if_reserved(&api, &task_idempotency).await;
                        let _ = response_tx.send(match error {
                            ApiError::Conflict(_) => {
                                SandboxesColdPostResponse::Status409_Conflict(error.into_model())
                            }
                            ApiError::BadRequest(_) | ApiError::NotFound(_) => {
                                SandboxesColdPostResponse::Status400_BadRequest(
                                    error.into_bad_request_model(),
                                )
                            }
                            other => SandboxesColdPostResponse::Status500_ServerError(
                                other.into_server_error_model(),
                            ),
                        });
                        return;
                    }
                };
                if response_tx.is_closed() {
                    volume_cleanup
                        .rollback(&api.volume_manager, &sandbox_id.to_string())
                        .await;
                    fail_idempotency_if_reserved(&api, &task_idempotency).await;
                    return;
                }

                let image_configs = build_image_configs(&resolved_rootfs, &resolved_attached);
                let mut extra_drives: Vec<_> =
                    resolved_attached.into_iter().map(|r| r.drive).collect();
                extra_drives.extend(volume_drives);

                let request = CreateSandboxRequest {
                    source: SandboxLaunchSource::Image {
                        image_ref: resolved_rootfs.image_ref,
                        build_spec: Box::new(crate::sandbox::FreshSandboxBuildSpec {
                            image_config_path: resolved_rootfs.overlaybd_config_path,
                            layers: Some(resolved_rootfs.layers),
                            context: resolved_rootfs.base_context,
                            resources,
                            extra_drives,
                            extra_boot_args,
                        }),
                        image_configs: Box::new(image_configs),
                    },
                    extra_drives: Vec::new(),
                    extra_drives_in_snapshot: false,
                    timeout,
                    timeout_action,
                    paused_retention,
                    auto_resume,
                    user_metadata,
                    env_vars,
                    network_policy,
                    secure,
                    custom_extension_params: custom_params,
                    volume_mounts,
                };

                let response = match api
                    .orchestrator
                    .create_sandbox_with_id(sandbox_id, request)
                    .await
                {
                    Ok(metadata) => {
                        let sandbox_id = metadata.id.to_string();
                        let body = api.sandbox_model(metadata);
                        if let Some(key) = &task_idempotency {
                            match serde_json::to_value(body.clone()) {
                                Ok(response) => {
                                    if let Err(error) = api
                                        .orchestrator
                                        .idempotency_records()
                                        .complete(key, &sandbox_id, response, SystemTime::now())
                                        .await
                                    {
                                        warn!(%error, key, "failed to store completed idempotency record");
                                    }
                                }
                                Err(error) => {
                                    warn!(%error, key, "failed to serialize the idempotency answer");
                                    fail_idempotency_if_reserved(&api, &task_idempotency).await;
                                }
                            }
                        }
                        SandboxesColdPostResponse::Status201_TheSandboxWasCreatedSuccessfully {
                            body,
                            x_agentenv_sandbox_id: Some(sandbox_id),
                        }
                    }
                    Err(err) => {
                        volume_cleanup
                            .rollback(&api.volume_manager, &sandbox_id.to_string())
                            .await;
                        fail_idempotency_if_reserved(&api, &task_idempotency).await;
                        let invalid_request = match &err {
                            OrchestratorError::SandboxOperationFailed { source, .. } => {
                                source.chain().find_map(|cause| {
                                    cause
                                        .downcast_ref::<uvm_ublk_daemon::InvalidRequestError>()
                                        .map(ToString::to_string)
                                })
                            }
                            _ => None,
                        };
                        // The custom extension rejecting the start hook with a 4xx is
                        // a client error too.
                        let invalid_request =
                            invalid_request.or_else(|| hook_client_error_message(&err));
                        match invalid_request {
                            Some(message) => SandboxesColdPostResponse::Status400_BadRequest(
                                ApiError::bad_request(message).into_model(),
                            ),
                            None => SandboxesColdPostResponse::Status500_ServerError(
                                ApiError::internal_from(&err).into_model(),
                            ),
                        }
                    }
                };
                let _ = response_tx.send(response);
            }
            .instrument(tracing::Span::current()),
        );

        match response_rx.await {
            Ok(response) => Ok(response),
            Err(_) => {
                fail_idempotency_if_reserved(self, &idempotency).await;
                Ok(SandboxesColdPostResponse::Status500_ServerError(
                    ApiError::internal("sandbox creation task terminated unexpectedly")
                        .into_model(),
                ))
            }
        }
    }

    async fn sandboxes_metrics_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        query: &models::SandboxesMetricsGetQueryParams,
    ) -> Result<SandboxesMetricsGetResponse, ()> {
        use SandboxesMetricsGetResponse::*;
        let ids = match parse_metrics_ids(&query.sandbox_ids) {
            Ok(ids) => ids,
            Err(message) => {
                return Ok(Status400_BadRequest(
                    ApiError::bad_request(message).into_model(),
                ));
            }
        };
        match self.orchestrator.latest_sandbox_metrics(&ids).await {
            Ok(samples) => Ok(
                Status200_SuccessfullyReturnedAllRunningSandboxesWithMetrics(
                    models::SandboxesWithMetrics {
                        sandboxes: samples
                            .into_iter()
                            .map(|(id, metric)| (id.to_string(), metric.into()))
                            .collect(),
                    },
                ),
            ),
            Err(error) => Ok(Status500_ServerError(
                ApiError::from(error).into_server_error_model(),
            )),
        }
    }

    async fn v2_sandboxes_sandbox_id_logs_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path: &models::V2SandboxesSandboxIdLogsGetPathParams,
        query: &models::V2SandboxesSandboxIdLogsGetQueryParams,
    ) -> Result<V2SandboxesSandboxIdLogsGetResponse, ()> {
        use V2SandboxesSandboxIdLogsGetResponse::*;
        let Ok(id) = SandboxId::parse_str(&path.sandbox_id) else {
            return Ok(Status404_NotFound(sandbox_not_found(&path.sandbox_id)));
        };
        let level = query.level.map(Into::into);
        match self
            .orchestrator
            .sandbox_logs(
                id,
                query.cursor.map(|value| value as i64),
                query.limit.unwrap_or(1000) as usize,
                query.direction != Some(models::LogsDirection::LogsDirectionForward),
                level,
                query.search.clone(),
            )
            .await
        {
            Ok(entries) => Ok(Status200_SuccessfullyReturnedTheSandboxLogs(
                models::SandboxLogsV2Response {
                    logs: entries
                        .into_iter()
                        .map(|entry| models::SandboxLogEntry {
                            timestamp: entry.timestamp,
                            level: entry.level.into(),
                            message: entry.message,
                            fields: entry.fields.into_iter().collect(),
                        })
                        .collect(),
                },
            )),
            Err(OrchestratorError::SandboxNotFound(_)) => {
                Ok(Status404_NotFound(sandbox_not_found(&path.sandbox_id)))
            }
            Err(error) => {
                warn!(sandbox_id = %id, %error, "sandbox log query failed");
                Ok(Status500_ServerError(
                    ApiError::internal("Failed to fetch sandbox logs").into_model(),
                ))
            }
        }
    }

    async fn sandboxes_sandbox_id_metrics_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path: &models::SandboxesSandboxIdMetricsGetPathParams,
        query: &models::SandboxesSandboxIdMetricsGetQueryParams,
    ) -> Result<SandboxesSandboxIdMetricsGetResponse, ()> {
        use SandboxesSandboxIdMetricsGetResponse::*;
        if !valid_metrics_interval(query.start, query.end) {
            return Ok(Status400_BadRequest(
                ApiError::bad_request(
                    "start/end must be non-negative and start must not exceed end",
                )
                .into_model(),
            ));
        }
        let Ok(id) = SandboxId::parse_str(&path.sandbox_id) else {
            return Ok(Status404_NotFound(sandbox_not_found(&path.sandbox_id)));
        };
        match self
            .orchestrator
            .sandbox_metrics_history(
                id,
                query.start.map(|t| t as i64),
                query.end.map(|t| t as i64),
            )
            .await
        {
            Ok(samples) => Ok(Status200_SuccessfullyReturnedTheSandboxMetrics(
                samples.into_iter().map(Into::into).collect(),
            )),
            Err(OrchestratorError::SandboxNotFound(_)) => {
                Ok(Status404_NotFound(sandbox_not_found(&path.sandbox_id)))
            }
            Err(error) => Ok(Status500_ServerError(
                ApiError::from(error).into_server_error_model(),
            )),
        }
    }

    async fn sandboxes_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        query_params: &models::SandboxesGetQueryParams,
    ) -> Result<SandboxesGetResponse, ()> {
        let filter = SandboxListFilter {
            states: Some(vec![SandboxState::Running]),
            user_metadata: parse_metadata_filter(&query_params.metadata),
            ..SandboxListFilter::matches_all()
        };

        let list = match self.orchestrator.list_sandboxes_filtered(filter).await {
            Ok(list) => list,
            Err(err) => {
                return Ok(SandboxesGetResponse::Status500_ServerError(
                    ApiError::from(err).into_server_error_model(),
                ));
            }
        };

        let out = list.into_iter().map(models::ListedSandbox::from).collect();

        Ok(SandboxesGetResponse::Status200_SuccessfullyReturnedAllRunningSandboxes(out))
    }

    async fn sandboxes_post(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        header_params: &models::SandboxesPostHeaderParams,
        body: &models::NewSandbox,
    ) -> Result<SandboxesPostResponse, ()> {
        self.create_sandbox_from_snapshot(
            body,
            None,
            idempotency_key(header_params.idempotency_key.as_deref()),
        )
        .await
    }

    async fn v2_sandboxes_post(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        header_params: &models::V2SandboxesPostHeaderParams,
        body: &models::NewSandboxV2,
    ) -> Result<V2SandboxesPostResponse, ()> {
        let attached_drives = body.attached_drives.as_deref();
        let body = models::NewSandbox {
            template_id: body.template_id.clone(),
            timeout: Some(body.timeout.unwrap_or(300)),
            auto_pause: body.auto_pause,
            auto_resume: body.auto_resume.clone(),
            paused_retention_seconds: body.paused_retention_seconds,
            secure: Some(true),
            allow_internet_access: body.allow_internet_access,
            network: body.network.clone(),
            metadata: body.metadata.clone(),
            env_vars: body.env_vars.clone(),
            custom_extension_params: body.custom_extension_params.clone(),
            mcp: body.mcp.clone(),
            volume_mounts: body.volume_mounts.clone(),
        };
        Ok(
            match self
                .create_sandbox_from_snapshot(
                    &body,
                    attached_drives,
                    idempotency_key(header_params.idempotency_key.as_deref()),
                )
                .await?
            {
                SandboxesPostResponse::Status201_TheSandboxWasCreatedSuccessfully {
                    body,
                    x_agentenv_sandbox_id,
                } => V2SandboxesPostResponse::Status201_TheSandboxWasCreatedSuccessfully {
                    body,
                    x_agentenv_sandbox_id,
                },
                SandboxesPostResponse::Status400_BadRequest(error) => {
                    V2SandboxesPostResponse::Status400_BadRequest(error)
                }
                SandboxesPostResponse::Status401_AuthenticationError(error) => {
                    V2SandboxesPostResponse::Status401_AuthenticationError(error)
                }
                SandboxesPostResponse::Status409_Conflict(error) => {
                    V2SandboxesPostResponse::Status409_Conflict(error)
                }
                SandboxesPostResponse::Status500_ServerError(error) => {
                    V2SandboxesPostResponse::Status500_ServerError(error)
                }
                SandboxesPostResponse::Status503_ServiceUnavailable(error) => {
                    V2SandboxesPostResponse::Status503_ServiceUnavailable(error)
                }
            },
        )
    }

    async fn v2_sandboxes_sandbox_id_connect_post(
        &self,
        method: &Method,
        host: &Host,
        cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::V2SandboxesSandboxIdConnectPostPathParams,
        body: &Option<models::ConnectSandboxV2>,
    ) -> Result<V2SandboxesSandboxIdConnectPostResponse, ()> {
        use SandboxesSandboxIdConnectPostResponse as V1;
        use V2SandboxesSandboxIdConnectPostResponse as V2;

        let path_params = models::SandboxesSandboxIdConnectPostPathParams {
            sandbox_id: path_params.sandbox_id.clone(),
        };
        let body = models::ConnectSandbox {
            timeout: body.as_ref().and_then(|body| body.timeout).unwrap_or(300),
        };
        Ok(
            match self
                .sandboxes_sandbox_id_connect_post(
                    method,
                    host,
                    cookies,
                    claims,
                    &path_params,
                    &body,
                )
                .await?
            {
                V1::Status200_TheSandboxWasAlreadyRunning(body) => {
                    V2::Status200_TheSandboxWasAlreadyRunning(body)
                }
                V1::Status201_TheSandboxWasResumedSuccessfully(body) => {
                    V2::Status201_TheSandboxWasResumedSuccessfully(body)
                }
                V1::Status400_BadRequest(error) => V2::Status400_BadRequest(error),
                V1::Status401_AuthenticationError(error) => {
                    V2::Status401_AuthenticationError(error)
                }
                V1::Status404_NotFound(error) => V2::Status404_NotFound(error),
                V1::Status409_Conflict(error) => V2::Status409_Conflict(error),
                V1::Status500_ServerError(error) => V2::Status500_ServerError(error),
            },
        )
    }

    async fn sandboxes_sandbox_id_connect_post(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::SandboxesSandboxIdConnectPostPathParams,
        body: &models::ConnectSandbox,
    ) -> Result<SandboxesSandboxIdConnectPostResponse, ()> {
        let path_id = &path_params.sandbox_id;
        let Ok(sandbox_id) = SandboxId::parse_str(path_id) else {
            return Ok(SandboxesSandboxIdConnectPostResponse::Status404_NotFound(
                sandbox_not_found(path_id),
            ));
        };
        let metadata = match self.orchestrator.get_sandbox(&sandbox_id).await {
            Ok(Some(metadata)) => metadata,
            Ok(None) => {
                return Ok(SandboxesSandboxIdConnectPostResponse::Status404_NotFound(
                    sandbox_not_found(sandbox_id),
                ));
            }
            Err(err) => {
                return Ok(
                    SandboxesSandboxIdConnectPostResponse::Status500_ServerError(
                        ApiError::from(err).into_server_error_model(),
                    ),
                );
            }
        };

        match metadata.state {
            SandboxState::Creating
            | SandboxState::Resuming
            | SandboxState::Running
            | SandboxState::Snapshotting
            | SandboxState::Forking => {
                match self
                    .orchestrator
                    .keep_alive_for(sandbox_id, duration_from_secs(Some(body.timeout)), false)
                    .await
                {
                    Ok(_) => {}
                    Err(OrchestratorError::SandboxNotFound(id)) => {
                        return Ok(SandboxesSandboxIdConnectPostResponse::Status404_NotFound(
                            sandbox_not_found(id),
                        ));
                    }
                    Err(err @ OrchestratorError::SandboxOperationConflict { .. }) => {
                        return Ok(SandboxesSandboxIdConnectPostResponse::Status409_Conflict(
                            ApiError::conflict(err.to_string()).into_model(),
                        ));
                    }
                    Err(err) => {
                        return Ok(
                            SandboxesSandboxIdConnectPostResponse::Status500_ServerError(
                                ApiError::from(err).into_server_error_model(),
                            ),
                        );
                    }
                }
                return Ok(
                    SandboxesSandboxIdConnectPostResponse::Status200_TheSandboxWasAlreadyRunning(
                        self.sandbox_model(metadata),
                    ),
                );
            }
            SandboxState::Killing => {
                return Ok(SandboxesSandboxIdConnectPostResponse::Status404_NotFound(
                    sandbox_not_found(sandbox_id),
                ));
            }
            SandboxState::Pausing | SandboxState::Paused => {}
        }

        // try to resume the sandbox
        match self
            .orchestrator
            .resume_sandbox(
                sandbox_id,
                NewTimeout::Set(Duration::from_secs(body.timeout as u64)),
            )
            .await
        {
            Ok(resumed_metadata) => return Ok(
                SandboxesSandboxIdConnectPostResponse::Status201_TheSandboxWasResumedSuccessfully(
                    self.sandbox_model(resumed_metadata),
                ),
            ),
            Err(OrchestratorError::SandboxNotFound(id)) => {
                return Ok(SandboxesSandboxIdConnectPostResponse::Status404_NotFound(
                    sandbox_not_found(id),
                ));
            }
            Err(OrchestratorError::InvalidSandboxState { state, .. }) => {
                return Ok(SandboxesSandboxIdConnectPostResponse::Status400_BadRequest(
                    ApiError::bad_request(format!("sandbox cannot be resumed from {state} state"))
                        .into_model(),
                ));
            }
            Err(err @ OrchestratorError::SandboxOperationConflict { .. }) => {
                return Ok(SandboxesSandboxIdConnectPostResponse::Status409_Conflict(
                    ApiError::conflict(err.to_string()).into_model(),
                ));
            }
            Err(err) => {
                // The custom extension rejected the start-resume hook with a 4xx.
                if let Some(message) = hook_client_error_message(&err) {
                    return Ok(SandboxesSandboxIdConnectPostResponse::Status400_BadRequest(
                        ApiError::bad_request(message).into_model(),
                    ));
                }
                return Ok(
                    SandboxesSandboxIdConnectPostResponse::Status500_ServerError(
                        ApiError::from(err).into_server_error_model(),
                    ),
                );
            }
        }
    }

    async fn sandboxes_sandbox_id_delete(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::SandboxesSandboxIdDeletePathParams,
    ) -> Result<SandboxesSandboxIdDeleteResponse, ()> {
        let path_id = &path_params.sandbox_id;
        let Ok(sandbox_id) = SandboxId::parse_str(path_id) else {
            return Ok(SandboxesSandboxIdDeleteResponse::Status404_NotFound(
                sandbox_not_found(path_id),
            ));
        };
        match self.orchestrator.delete_sandbox(sandbox_id).await {
            Ok(_) => {
                Ok(SandboxesSandboxIdDeleteResponse::Status204_TheSandboxWasKilledSuccessfully)
            }
            Err(OrchestratorError::SandboxNotFound(id)) => Ok(
                SandboxesSandboxIdDeleteResponse::Status404_NotFound(sandbox_not_found(id)),
            ),
            Err(err) => Ok(SandboxesSandboxIdDeleteResponse::Status500_ServerError(
                ApiError::from(err).into_server_error_model(),
            )),
        }
    }

    async fn sandboxes_sandbox_id_fork_post(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::SandboxesSandboxIdForkPostPathParams,
        body: &Option<models::SandboxForkRequest>,
    ) -> Result<SandboxesSandboxIdForkPostResponse, ()> {
        let path_id = &path_params.sandbox_id;
        let Ok(sandbox_id) = SandboxId::parse_str(path_id) else {
            return Ok(SandboxesSandboxIdForkPostResponse::Status404_NotFound(
                sandbox_not_found(path_id),
            ));
        };

        let source_metadata = match self.orchestrator.get_sandbox(&sandbox_id).await {
            Ok(Some(metadata)) => metadata,
            Ok(None) => {
                return Ok(SandboxesSandboxIdForkPostResponse::Status404_NotFound(
                    sandbox_not_found(sandbox_id),
                ));
            }
            Err(error) => {
                return Ok(SandboxesSandboxIdForkPostResponse::Status500_ServerError(
                    ApiError::from(error).into_server_error_model(),
                ));
            }
        };

        let count = body.as_ref().and_then(|b| b.count).unwrap_or(1);
        if !(1..=100).contains(&count) {
            return Ok(SandboxesSandboxIdForkPostResponse::Status400_BadRequest(
                ApiError::bad_request("count must be between 1 and 100").into_model(),
            ));
        }
        if !source_metadata.volume_mounts.is_empty() {
            if let Err(error) = self
                .volume_manager
                .recover_backings(
                    &sandbox_id.to_string(),
                    &source_metadata
                        .volume_mounts
                        .values()
                        .cloned()
                        .collect::<Vec<_>>(),
                )
                .await
            {
                return Ok(SandboxesSandboxIdForkPostResponse::Status500_ServerError(
                    ApiError::internal(format!(
                        "failed to recover local volume backing before fork: {error}"
                    ))
                    .into_model(),
                ));
            }
        }
        // The fork describes its children only after capturing the source, so
        // their volumes are cloned from the backings sealed with its memory.
        let child_volumes = Arc::new(StdMutex::new(None));
        let child_specs = {
            let volume_manager = Arc::clone(&self.volume_manager);
            let source_metadata = source_metadata.clone();
            let child_volumes = Arc::clone(&child_volumes);
            async move {
                if source_metadata.volume_mounts.is_empty() {
                    return Ok((0..count)
                        .map(|_| SandboxForkChildSpec {
                            sandbox_id: SandboxId::new(),
                            ..Default::default()
                        })
                        .collect());
                }
                let (specs, prepared) =
                    match prepare_volume_fork_specs(&volume_manager, &source_metadata, count).await
                    {
                        Ok((specs, children, shared_ro)) => (Ok(specs), Ok((children, shared_ro))),
                        Err(error) => {
                            (Err(anyhow::anyhow!(error.message().to_owned())), Err(error))
                        }
                    };
                *child_volumes.lock().unwrap() = Some(prepared);
                specs
            }
        };
        let new_timeout = body
            .as_ref()
            .and_then(|body| body.timeout)
            .map_or(NewTimeout::UseExisting, |timeout| {
                NewTimeout::Set(Duration::from_secs(timeout as u64))
            });
        let api = self.clone();
        let (response_tx, response_rx) = tokio::sync::oneshot::channel();
        // Keep fork child-volume cleanup attached to the detached fork task so
        // a client disconnect cannot leak reserved child volumes.
        tokio::spawn(
            async move {
                let fork_result = api
                    .orchestrator
                    .fork_sandbox_with_specs(sandbox_id, count, child_specs, new_timeout)
                    .await;
                let prepared = child_volumes.lock().unwrap().take();
                let (mut child_volume_ids, shared_ro_ids) = match prepared {
                    Some(Ok(prepared)) => prepared,
                    Some(Err(error)) => {
                        let _ = response_tx.send(match error {
                            ApiError::NotFound(_) => {
                                SandboxesSandboxIdForkPostResponse::Status404_NotFound(
                                    error.into_model(),
                                )
                            }
                            ApiError::Conflict(_) => {
                                SandboxesSandboxIdForkPostResponse::Status409_Conflict(
                                    error.into_model(),
                                )
                            }
                            ApiError::Internal(_) => {
                                SandboxesSandboxIdForkPostResponse::Status500_ServerError(
                                    error.into_model(),
                                )
                            }
                            other => SandboxesSandboxIdForkPostResponse::Status400_BadRequest(
                                other.into_bad_request_model(),
                            ),
                        });
                        return;
                    }
                    None => (HashMap::new(), Vec::new()),
                };
                if !child_volume_ids.is_empty() {
                    if let Ok(outcomes) = &fork_result {
                        for metadata in outcomes.iter().flatten() {
                            child_volume_ids.remove(&metadata.id);
                        }
                    }
                    cleanup_fork_volume_children(
                        &api.volume_manager,
                        &child_volume_ids,
                        &shared_ro_ids,
                    )
                    .await;
                }
                let response = match fork_result {
                    Ok(outcomes) => {
                        let results = outcomes
                            .into_iter()
                            .map(|outcome| match outcome {
                                Ok(metadata) => models::SandboxForkResult {
                                    sandbox: Some(api.sandbox_model(metadata)),
                                    error: None,
                                },
                                Err(err) => models::SandboxForkResult {
                                    sandbox: None,
                                    error: Some(models::Error::from(err)),
                                },
                            })
                            .collect();
                        SandboxesSandboxIdForkPostResponse::Status201_TheSandboxWasSnapshottedAndTheForksWereAttempted(results)
                    }
                    Err(OrchestratorError::SandboxNotFound(id)) => {
                        SandboxesSandboxIdForkPostResponse::Status404_NotFound(sandbox_not_found(
                            id,
                        ))
                    }
                    Err(OrchestratorError::InvalidSandboxState { state, .. }) => {
                        SandboxesSandboxIdForkPostResponse::Status409_Conflict(
                            ApiError::conflict(format!(
                                "sandbox cannot be forked from {state} state"
                            ))
                            .into_model(),
                        )
                    }
                    Err(err @ OrchestratorError::SandboxOperationConflict { .. }) => {
                        SandboxesSandboxIdForkPostResponse::Status409_Conflict(
                            ApiError::conflict(err.to_string()).into_model(),
                        )
                    }
                    Err(err) => {
                        // The custom extension rejected the fork's start hook with a 4xx.
                        if let Some(message) = hook_client_error_message(&err) {
                            SandboxesSandboxIdForkPostResponse::Status400_BadRequest(
                                ApiError::bad_request(message).into_model(),
                            )
                        } else {
                            SandboxesSandboxIdForkPostResponse::Status500_ServerError(
                                ApiError::from(err).into_server_error_model(),
                            )
                        }
                    }
                };
                let _ = response_tx.send(response);
            }
            .instrument(tracing::Span::current()),
        );

        match response_rx.await {
            Ok(response) => Ok(response),
            Err(_) => Ok(SandboxesSandboxIdForkPostResponse::Status500_ServerError(
                ApiError::internal("sandbox fork task terminated unexpectedly").into_model(),
            )),
        }
    }

    async fn sandboxes_sandbox_id_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::SandboxesSandboxIdGetPathParams,
    ) -> Result<SandboxesSandboxIdGetResponse, ()> {
        let path_id = &path_params.sandbox_id;
        let Ok(sandbox_id) = SandboxId::parse_str(path_id) else {
            return Ok(SandboxesSandboxIdGetResponse::Status404_NotFound(
                sandbox_not_found(path_id),
            ));
        };
        let metadata = match self.orchestrator.get_sandbox(&sandbox_id).await {
            Ok(Some(metadata)) => metadata,
            Ok(None) => {
                return Ok(SandboxesSandboxIdGetResponse::Status404_NotFound(
                    sandbox_not_found(sandbox_id),
                ));
            }
            Err(err) => {
                return Ok(SandboxesSandboxIdGetResponse::Status500_ServerError(
                    ApiError::from(err).into_server_error_model(),
                ));
            }
        };
        Ok(
            SandboxesSandboxIdGetResponse::Status200_SuccessfullyReturnedTheSandbox(
                self.sandbox_detail_model(metadata),
            ),
        )
    }

    async fn sandboxes_sandbox_id_network_put(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::SandboxesSandboxIdNetworkPutPathParams,
        body: &models::SandboxNetworkUpdateConfig,
    ) -> Result<SandboxesSandboxIdNetworkPutResponse, ()> {
        let path_id = &path_params.sandbox_id;
        let Ok(sandbox_id) = SandboxId::parse_str(path_id) else {
            return Ok(SandboxesSandboxIdNetworkPutResponse::Status404_NotFound(
                sandbox_not_found(path_id),
            ));
        };
        let network = match network_policy_from_update(body) {
            Ok(network) => network,
            Err(err) => {
                return Ok(SandboxesSandboxIdNetworkPutResponse::Status400_BadRequest(
                    ApiError::bad_request(err.to_string()).into_model(),
                ));
            }
        };

        match self
            .orchestrator
            .replace_sandbox_network_policy(sandbox_id, network)
            .await
        {
            Ok(()) => Ok(SandboxesSandboxIdNetworkPutResponse::Status204_SuccessfullyUpdatedTheSandboxNetworkConfiguration),
            Err(OrchestratorError::SandboxNotFound(id)) => Ok(
                SandboxesSandboxIdNetworkPutResponse::Status404_NotFound(sandbox_not_found(id)),
            ),
            Err(OrchestratorError::InvalidSandboxState { state, .. }) => {
                Ok(SandboxesSandboxIdNetworkPutResponse::Status409_Conflict(
                    ApiError::conflict(format!(
                        "sandbox network cannot be updated from {state} state"
                    ))
                    .into_model(),
                ))
            }
            Err(err @ OrchestratorError::SandboxOperationConflict { .. }) => {
                Ok(SandboxesSandboxIdNetworkPutResponse::Status409_Conflict(
                    ApiError::conflict(err.to_string()).into_model(),
                ))
            }
            Err(err) => Ok(SandboxesSandboxIdNetworkPutResponse::Status500_ServerError(
                ApiError::from(err).into_server_error_model(),
            )),
        }
    }

    async fn sandboxes_sandbox_id_custom_extension_params_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::SandboxesSandboxIdCustomExtensionParamsGetPathParams,
    ) -> Result<SandboxesSandboxIdCustomExtensionParamsGetResponse, ()> {
        let path_id = &path_params.sandbox_id;
        let Ok(sandbox_id) = SandboxId::parse_str(path_id) else {
            return Ok(
                SandboxesSandboxIdCustomExtensionParamsGetResponse::Status404_NotFound(
                    sandbox_not_found(path_id),
                ),
            );
        };

        match self.orchestrator.get_sandbox(&sandbox_id).await {
            Ok(Some(metadata)) => Ok(
                SandboxesSandboxIdCustomExtensionParamsGetResponse::Status200_TheCurrentCustomExtensionParams(
                    params_map_to_model(metadata.custom_extension_params.as_ref()),
                ),
            ),
            Ok(None) => Ok(
                SandboxesSandboxIdCustomExtensionParamsGetResponse::Status404_NotFound(
                    sandbox_not_found(path_id),
                ),
            ),
            Err(err) => Ok(
                SandboxesSandboxIdCustomExtensionParamsGetResponse::Status500_ServerError(
                    ApiError::from(err).into_server_error_model(),
                ),
            ),
        }
    }

    async fn sandboxes_sandbox_id_custom_extension_params_patch(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::SandboxesSandboxIdCustomExtensionParamsPatchPathParams,
        body: &std::collections::HashMap<String, agentenv_http_server::types::Object>,
    ) -> Result<SandboxesSandboxIdCustomExtensionParamsPatchResponse, ()> {
        let path_id = &path_params.sandbox_id;
        let Ok(sandbox_id) = SandboxId::parse_str(path_id) else {
            return Ok(
                SandboxesSandboxIdCustomExtensionParamsPatchResponse::Status404_NotFound(
                    sandbox_not_found(path_id),
                ),
            );
        };
        let patch = params_model_to_map(body);

        match self
            .orchestrator
            .patch_sandbox_custom_extension_params(sandbox_id, patch)
            .await
        {
            Ok(new_params) => Ok(SandboxesSandboxIdCustomExtensionParamsPatchResponse::Status200_TheUpdatedFullCustomExtensionParams(
                params_map_to_model(new_params.as_ref()),
            )),
            Err(OrchestratorError::SandboxNotFound(id)) => Ok(
                SandboxesSandboxIdCustomExtensionParamsPatchResponse::Status404_NotFound(
                    sandbox_not_found(id),
                ),
            ),
            Err(OrchestratorError::InvalidSandboxState { state, .. }) => Ok(
                SandboxesSandboxIdCustomExtensionParamsPatchResponse::Status409_Conflict(
                    ApiError::conflict(format!(
                        "sandbox custom extension params cannot be patched from {state} state"
                    ))
                    .into_model(),
                ),
            ),
            Err(err @ OrchestratorError::SandboxOperationConflict { .. }) => Ok(
                SandboxesSandboxIdCustomExtensionParamsPatchResponse::Status409_Conflict(
                    ApiError::conflict(err.to_string()).into_model(),
                ),
            ),
            // The extension rejected the patch (4xx), the extension itself
            // failed (5xx), or no extension is configured.
            Err(err @ OrchestratorError::SandboxOperationFailed { .. }) => {
                match hook_status_error(&err).filter(|hook_err| hook_err.is_server_error()) {
                    Some(hook_err) => Ok(
                        SandboxesSandboxIdCustomExtensionParamsPatchResponse::Status500_ServerError(
                            ApiError::internal(hook_err.to_string()).into_model(),
                        ),
                    ),
                    None => Ok(
                        SandboxesSandboxIdCustomExtensionParamsPatchResponse::Status400_BadRequest(
                            ApiError::bad_request(err.to_string()).into_model(),
                        ),
                    ),
                }
            }
            Err(err) => Ok(
                SandboxesSandboxIdCustomExtensionParamsPatchResponse::Status500_ServerError(
                    ApiError::from(err).into_server_error_model(),
                ),
            ),
        }
    }

    async fn sandboxes_sandbox_id_pause_post(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::SandboxesSandboxIdPausePostPathParams,
    ) -> Result<SandboxesSandboxIdPausePostResponse, ()> {
        let path_id = &path_params.sandbox_id;
        let Ok(sandbox_id) = SandboxId::parse_str(path_id) else {
            return Ok(SandboxesSandboxIdPausePostResponse::Status404_NotFound(
                sandbox_not_found(path_id),
            ));
        };
        match self.orchestrator.pause_sandbox(sandbox_id).await
        {
            Ok(_) => Ok(
                SandboxesSandboxIdPausePostResponse::Status204_TheSandboxWasPausedSuccessfullyAndCanBeResumed,
            ),
            Err(OrchestratorError::SandboxNotFound(id)) => Ok(
                SandboxesSandboxIdPausePostResponse::Status404_NotFound(sandbox_not_found(id)),
            ),
            Err(OrchestratorError::InvalidSandboxState { state, .. }) => Ok(
                SandboxesSandboxIdPausePostResponse::Status409_Conflict(
                    ApiError::conflict(format!("sandbox cannot be paused from {state} state"))
                        .into_model(),
                ),
            ),
            Err(err @ OrchestratorError::SandboxOperationConflict { .. }) => Ok(
                SandboxesSandboxIdPausePostResponse::Status409_Conflict(
                    ApiError::conflict(err.to_string()).into_model(),
                ),
            ),
            Err(err) => Ok(SandboxesSandboxIdPausePostResponse::Status500_ServerError(
                ApiError::from(err).into_server_error_model(),
            )),
        }
    }

    async fn sandboxes_sandbox_id_snapshots_post(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::SandboxesSandboxIdSnapshotsPostPathParams,
        body: &models::SandboxSnapshotRequest,
    ) -> Result<SandboxesSandboxIdSnapshotsPostResponse, ()> {
        let timer = SandboxStageTimer::new("snapshot");
        let path_id = &path_params.sandbox_id;
        let Ok(sandbox_id) = SandboxId::parse_str(path_id) else {
            return Ok(SandboxesSandboxIdSnapshotsPostResponse::Status404_NotFound(
                sandbox_not_found(path_id),
            ));
        };

        let placement = match body.snapshot_type.as_ref() {
            Some(models::SnapshotType::Local) => crate::snapshot::SnapshotPlacement::Local,
            _ => crate::snapshot::SnapshotPlacement::Distributed,
        };
        if placement == crate::snapshot::SnapshotPlacement::Local && body.name.is_some() {
            return Ok(
                SandboxesSandboxIdSnapshotsPostResponse::Status400_BadRequest(
                    ApiError::bad_request("Local snapshots do not support names").into_model(),
                ),
            );
        }
        let alias = match &body.name {
            Some(name) => match SnapshotAlias::parse(name) {
                Ok(alias) => Some(alias),
                Err(err) => {
                    return Ok(
                        SandboxesSandboxIdSnapshotsPostResponse::Status400_BadRequest(
                            ApiError::bad_request(format!("invalid snapshot alias: {err}"))
                                .into_model(),
                        ),
                    );
                }
            },
            None => None,
        };

        let capture = match self
            .orchestrator
            .capture_snapshot(sandbox_id, SnapshotId::generate(), placement)
            .await
        {
            Ok(capture) => capture,
            Err(OrchestratorError::SandboxNotFound(id)) => {
                return Ok(SandboxesSandboxIdSnapshotsPostResponse::Status404_NotFound(
                    sandbox_not_found(id),
                ));
            }
            Err(OrchestratorError::InvalidSandboxState { state, .. }) => {
                return Ok(
                    SandboxesSandboxIdSnapshotsPostResponse::Status400_BadRequest(
                        ApiError::bad_request(format!(
                            "sandbox cannot be snapshotted from {state} state"
                        ))
                        .into_model(),
                    ),
                );
            }
            Err(err) => {
                return Ok(
                    SandboxesSandboxIdSnapshotsPostResponse::Status500_ServerError(
                        ApiError::internal_from(&err).into_model(),
                    ),
                );
            }
        };

        let volume_snapshots = match snapshot_sandbox_volumes(self, &capture.metadata).await {
            Ok(snapshots) => snapshots,
            Err(error) => {
                return Ok(match error {
                    ApiError::Internal(_) => {
                        SandboxesSandboxIdSnapshotsPostResponse::Status500_ServerError(
                            error.into_model(),
                        )
                    }
                    other => SandboxesSandboxIdSnapshotsPostResponse::Status400_BadRequest(
                        other.into_bad_request_model(),
                    ),
                });
            }
        };

        let published = match timer
            .time(
                "publish",
                self.snapshot_manager.publish_snapshot(
                    capture.captured_snapshot,
                    placement,
                    alias.clone(),
                    crate::snapshot::SnapshotConfig {
                        source: SnapshotSource::Sandbox {
                            source_sandbox_id: capture.metadata.id.to_string(),
                            source_sandbox_metadata: capture.metadata.user_metadata.clone(),
                        },
                        context: capture.metadata.context.clone(),
                        startup: capture.metadata.startup.clone(),
                        resources: capture.metadata.resources,
                        runtime_versions: capture.metadata.runtime_versions.clone(),
                        virtualization_mode: capture.metadata.virtualization_mode,
                        image_configs: capture.metadata.image_configs.clone(),
                        volume_snapshots,
                        custom_extension_params: capture.metadata.custom_extension_params.clone(),
                    },
                ),
            )
            .await
        {
            Ok(snapshot) => snapshot,
            Err(err) => {
                let error = if matches!(
                    err,
                    RepositoryError::Backend { .. } | RepositoryError::Unavailable { .. }
                ) {
                    ApiError::from_reusable_repository(&err)
                } else {
                    ApiError::from_repository_build(&err).unwrap_or_else(|| {
                        warn!(error = ?err, %sandbox_id, "failed to publish captured snapshot");
                        ApiError::internal(err.to_string())
                    })
                };
                return Ok(match error {
                    ApiError::BadRequest(_) => {
                        SandboxesSandboxIdSnapshotsPostResponse::Status400_BadRequest(
                            error.into_model(),
                        )
                    }
                    ApiError::ServiceUnavailable(_) => {
                        SandboxesSandboxIdSnapshotsPostResponse::Status503_ServiceUnavailable(
                            error.into_model(),
                        )
                    }
                    other => SandboxesSandboxIdSnapshotsPostResponse::Status500_ServerError(
                        other.into_server_error_model(),
                    ),
                });
            }
        };

        let info = super::snapshots::snapshot_info_from_entry(
            crate::snapshot::SnapshotEntry::from_record(&published),
        );

        Ok(SandboxesSandboxIdSnapshotsPostResponse::Status201_SnapshotCreatedSuccessfully(info))
    }

    async fn sandboxes_sandbox_id_refreshes_post(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::SandboxesSandboxIdRefreshesPostPathParams,
        body: &Option<models::SandboxRefreshRequest>,
    ) -> Result<SandboxesSandboxIdRefreshesPostResponse, ()> {
        let path_id = &path_params.sandbox_id;
        let Ok(sandbox_id) = SandboxId::parse_str(path_id) else {
            return Ok(SandboxesSandboxIdRefreshesPostResponse::Status404_NotFound(
                sandbox_not_found(path_id),
            ));
        };
        let timeout = body
            .as_ref()
            .and_then(|b| b.duration)
            .map(|d| Duration::from_secs(d as u64));

        match self
            .orchestrator
            .keep_alive_for(sandbox_id, timeout, false)
            .await
        {
            Ok(_) => Ok(
                SandboxesSandboxIdRefreshesPostResponse::Status204_SuccessfullyRefreshedTheSandbox,
            ),
            Err(OrchestratorError::SandboxNotFound(id)) => Ok(
                SandboxesSandboxIdRefreshesPostResponse::Status404_NotFound(sandbox_not_found(id)),
            ),
            Err(err) => Ok(
                SandboxesSandboxIdRefreshesPostResponse::Status500_ServerError(
                    ApiError::from(err).into_server_error_model(),
                ),
            ),
        }
    }

    async fn sandboxes_sandbox_id_resume_post(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::SandboxesSandboxIdResumePostPathParams,
        body: &models::ResumedSandbox,
    ) -> Result<SandboxesSandboxIdResumePostResponse, ()> {
        let path_id = &path_params.sandbox_id;
        let Ok(sandbox_id) = SandboxId::parse_str(path_id) else {
            return Ok(SandboxesSandboxIdResumePostResponse::Status404_NotFound(
                sandbox_not_found(path_id),
            ));
        };
        let timeout = duration_from_secs(body.timeout).unwrap_or(default_sandbox_timeout());

        match self
            .orchestrator
            .resume_sandbox(sandbox_id, NewTimeout::Set(timeout))
            .await
        {
            Ok(metadata) => {
                return Ok(
                    SandboxesSandboxIdResumePostResponse::Status201_TheSandboxWasResumedSuccessfully(
                        self.sandbox_model(metadata),
                    ),
                );
            }
            Err(OrchestratorError::SandboxNotFound(id)) => {
                return Ok(SandboxesSandboxIdResumePostResponse::Status404_NotFound(
                    sandbox_not_found(id),
                ));
            }
            Err(OrchestratorError::InvalidSandboxState { state, .. }) => {
                return Ok(SandboxesSandboxIdResumePostResponse::Status409_Conflict(
                    ApiError::conflict(format!("sandbox cannot be resumed from {state} state"))
                        .into_model(),
                ));
            }
            Err(err @ OrchestratorError::SandboxOperationConflict { .. }) => {
                return Ok(SandboxesSandboxIdResumePostResponse::Status409_Conflict(
                    ApiError::conflict(err.to_string()).into_model(),
                ));
            }
            Err(err) => {
                // The custom extension rejected the start-resume hook with a
                // 4xx; the resume API has no 400 variant, so surface it as a
                // (still 4xx) 409.
                if let Some(message) = hook_client_error_message(&err) {
                    return Ok(SandboxesSandboxIdResumePostResponse::Status409_Conflict(
                        ApiError::conflict(message).into_model(),
                    ));
                }
                return Ok(SandboxesSandboxIdResumePostResponse::Status500_ServerError(
                    ApiError::from(err).into_server_error_model(),
                ));
            }
        }
    }

    async fn sandboxes_sandbox_id_timeout_post(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::SandboxesSandboxIdTimeoutPostPathParams,
        body: &Option<models::SandboxTimeoutRequest>,
    ) -> Result<SandboxesSandboxIdTimeoutPostResponse, ()> {
        let path_id = &path_params.sandbox_id;
        let Ok(sandbox_id) = SandboxId::parse_str(path_id) else {
            return Ok(SandboxesSandboxIdTimeoutPostResponse::Status404_NotFound(
                sandbox_not_found(path_id),
            ));
        };
        let timeout = body.as_ref().map(|b| Duration::from_secs(b.timeout as u64));

        match self
            .orchestrator
            .keep_alive_for(sandbox_id, timeout, true)
            .await
        {
            Ok(_) => Ok(
                SandboxesSandboxIdTimeoutPostResponse::Status204_SuccessfullySetTheSandboxTimeout,
            ),
            Err(OrchestratorError::SandboxNotFound(id)) => Ok(
                SandboxesSandboxIdTimeoutPostResponse::Status404_NotFound(sandbox_not_found(id)),
            ),
            Err(err) => Ok(
                SandboxesSandboxIdTimeoutPostResponse::Status500_ServerError(
                    ApiError::from(err).into_server_error_model(),
                ),
            ),
        }
    }

    async fn sandboxes_sandbox_id_paused_retention_put(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::SandboxesSandboxIdPausedRetentionPutPathParams,
        body: &models::SandboxPausedRetentionRequest,
    ) -> Result<SandboxesSandboxIdPausedRetentionPutResponse, ()> {
        let path_id = &path_params.sandbox_id;
        let Ok(sandbox_id) = SandboxId::parse_str(path_id) else {
            return Ok(
                SandboxesSandboxIdPausedRetentionPutResponse::Status404_NotFound(
                    sandbox_not_found(path_id),
                ),
            );
        };
        let retention = paused_retention_from_model(Some(&body.paused_retention_seconds));

        match self
            .orchestrator
            .set_paused_retention(sandbox_id, retention)
            .await
        {
            Ok(()) => Ok(
                SandboxesSandboxIdPausedRetentionPutResponse::Status204_SuccessfullySetThePausedSandboxRetention,
            ),
            Err(OrchestratorError::SandboxNotFound(id)) => Ok(
                SandboxesSandboxIdPausedRetentionPutResponse::Status404_NotFound(sandbox_not_found(id)),
            ),
            Err(OrchestratorError::InvalidSandboxState { state, .. }) => Ok(
                SandboxesSandboxIdPausedRetentionPutResponse::Status409_Conflict(
                    ApiError::conflict(format!(
                        "sandbox paused retention cannot be set from {state} state"
                    ))
                    .into_model(),
                ),
            ),
            Err(err) => Ok(
                SandboxesSandboxIdPausedRetentionPutResponse::Status500_ServerError(err.into()),
            ),
        }
    }

    async fn v2_sandboxes_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        query_params: &models::V2SandboxesGetQueryParams,
    ) -> Result<V2SandboxesGetResponse, ()> {
        let states = if query_params.state.len() == 1 {
            Some(states_for_api_state(query_params.state[0]))
        } else {
            // Only two states are supported. If multiple states are provided,
            // treat it as no state filter (i.e. return all sandboxes regardless of state)
            None
        };
        let include_running = states
            .as_ref()
            .is_none_or(|states| states.contains(&SandboxState::Running));
        let descending = !matches!(query_params.order, Some(models::OrderDirection::Asc));

        let filter = SandboxListFilter {
            states,
            excluded_states: None,
            user_metadata: parse_metadata_filter(&query_params.metadata),
            started_after: query_params.started_after.map(SystemTime::from),
            template: query_params.template.clone(),
        };

        let cursor = match query_params.next_token.as_deref() {
            Some(token) => match PaginationCursor::parse(token) {
                Ok(cursor) if cursor.is_descending() == descending => cursor,
                Ok(_) => {
                    return Ok(V2SandboxesGetResponse::Status400_BadRequest(
                        ApiError::bad_request("next token was issued for a different sort order")
                            .into_model(),
                    ));
                }
                Err(err) => {
                    return Ok(V2SandboxesGetResponse::Status400_BadRequest(
                        ApiError::bad_request(format!("invalid next token: {err}")).into_model(),
                    ));
                }
            },
            None if descending => {
                PaginationCursor::new_descending(SystemTime::now(), SandboxId::max())
            }
            None => PaginationCursor::new_ascending(SystemTime::UNIX_EPOCH, SandboxId::max()),
        };

        let list = match self.orchestrator.list_sandboxes_filtered(filter).await {
            Ok(list) => list,
            Err(err) => {
                return Ok(V2SandboxesGetResponse::Status500_ServerError(
                    ApiError::from(err).into_server_error_model(),
                ));
            }
        };

        let x_total_running = include_running.then(|| running_sandbox_count(&list));

        let page = cursor.paginate(
            list,
            query_params.limit,
            |a, b| PaginationCursor::compare(descending, a.created_at, &a.id, b.created_at, &b.id),
            |sandbox, cursor| {
                PaginationCursor::compare(
                    descending,
                    sandbox.created_at,
                    &sandbox.id,
                    cursor.time(),
                    cursor.value(),
                )
            },
            |sandbox| PaginationCursor::new(sandbox.created_at, sandbox.id, descending),
        );

        let out = page
            .items
            .into_iter()
            .map(models::ListedSandbox::from)
            .collect::<Vec<_>>();

        Ok(
            V2SandboxesGetResponse::Status200_SuccessfullyReturnedAllRunningSandboxes {
                body: out,
                x_next_token: page.next_token,
                x_total_running,
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestrator::SandboxOperation;
    use crate::sandbox::custom_extension::HookStatusError;
    use crate::sandbox::SandboxCaptureError;
    use crate::snapshot::SnapshotManifest;

    #[test]
    fn create_fingerprint_ignores_field_order_and_distinguishes_parameters() -> anyhow::Result<()> {
        use serde_json::json;

        let first = json!({
            "templateID": "tpl",
            "metadata": {"app": "worker", "task": "42"},
            "timeout": 300,
        });
        // The same parameters with object keys in a different order.
        let reordered = json!({
            "timeout": 300,
            "metadata": {"task": "42", "app": "worker"},
            "templateID": "tpl",
        });
        let different = json!({
            "templateID": "tpl",
            "metadata": {"app": "worker", "task": "43"},
            "timeout": 300,
        });

        assert_eq!(
            create_request_fingerprint(first.clone())?,
            create_request_fingerprint(reordered)?
        );
        assert_ne!(
            create_request_fingerprint(first)?,
            create_request_fingerprint(different)?
        );
        Ok(())
    }

    #[test]
    fn empty_idempotency_header_is_treated_as_absent() {
        assert!(idempotency_key(Some("")).is_none());
        assert_eq!(idempotency_key(Some("key")), Some("key"));
        assert!(idempotency_key(None).is_none());
    }

    async fn post_sandbox_with_idempotency_key(
        api: &ApiImpl,
        body: &models::NewSandbox,
        key: &str,
    ) -> SandboxesPostResponse {
        api.sandboxes_post(
            &Method::POST,
            &Host::from(http::uri::Authority::from_static("localhost")),
            &CookieJar::new(),
            &super::super::Claims,
            &models::SandboxesPostHeaderParams {
                idempotency_key: Some(key.to_string()),
            },
            body,
        )
        .await
        .expect("handler should not fail")
    }

    #[tokio::test]
    async fn idempotent_create_conflicts_then_replays_the_stored_answer() -> anyhow::Result<()> {
        use crate::api::impls::template::tests::test_api;

        let (_root, api, record) = test_api(crate::volume::VolumeLimits::default()).await?;
        let template_id = record
            .alias
            .as_ref()
            .expect("published template alias")
            .to_string();
        let body = models::NewSandbox {
            template_id,
            timeout: None,
            auto_pause: None,
            auto_resume: None,
            paused_retention_seconds: None,
            secure: None,
            allow_internet_access: None,
            network: None,
            metadata: None,
            env_vars: None,
            custom_extension_params: None,
            mcp: None,
            volume_mounts: None,
        };
        let mut other_body = body.clone();
        other_body.metadata = Some({
            let mut metadata = HashMap::new();
            metadata.insert("task".to_string(), "42".to_string());
            metadata
        });
        let key = format!("attempt-{}", uuid::Uuid::now_v7());
        let records = api.orchestrator.idempotency_records();
        let fingerprint = create_request_fingerprint(&body)?;
        let now = SystemTime::now();

        // A key whose first creation is still in progress answers 409 instead
        // of starting a second creation.
        let reservation = records.reserve(&key, &fingerprint, now).await?;
        assert!(
            matches!(reservation, CreateReservation::Reserved),
            "fresh key must reserve, got: {reservation:?}"
        );
        let response = post_sandbox_with_idempotency_key(&api, &body, &key).await;
        assert!(
            matches!(response, SandboxesPostResponse::Status409_Conflict(_)),
            "in-progress key must conflict, got: {response:?}"
        );
        // The same key with different parameters is a conflict too.
        let response = post_sandbox_with_idempotency_key(&api, &other_body, &key).await;
        assert!(
            matches!(response, SandboxesPostResponse::Status409_Conflict(_)),
            "parameter mismatch must conflict, got: {response:?}"
        );

        // A completed key replays the answer of the first creation.
        let sandbox_id = SandboxId::new();
        let answer = models::Sandbox::from(SandboxMetadata {
            id: sandbox_id,
            ..Default::default()
        });
        records
            .complete(
                &key,
                &sandbox_id.to_string(),
                serde_json::to_value(answer)?,
                now,
            )
            .await?;
        match post_sandbox_with_idempotency_key(&api, &body, &key).await {
            SandboxesPostResponse::Status201_TheSandboxWasCreatedSuccessfully {
                body,
                x_agentenv_sandbox_id,
            } => {
                assert_eq!(x_agentenv_sandbox_id, Some(sandbox_id.to_string()));
                assert_eq!(body.sandbox_id, sandbox_id.to_string());
            }
            response => panic!("expected the stored answer, got: {response:?}"),
        }
        Ok(())
    }

    /// A listed sandbox and the sandbox detail, as the API serializes them.
    fn sandbox_answers(m: &SandboxMetadata) -> anyhow::Result<[serde_json::Value; 2]> {
        Ok([
            serde_json::to_value(models::ListedSandbox::from(m.clone()))?,
            serde_json::to_value(models::SandboxDetail::from(m.clone()))?,
        ])
    }

    #[test]
    fn state_filter_covers_every_state_the_api_reports() {
        let states = [
            SandboxState::Creating,
            SandboxState::Resuming,
            SandboxState::Running,
            SandboxState::Snapshotting,
            SandboxState::Forking,
            SandboxState::Pausing,
            SandboxState::Paused,
            SandboxState::Killing,
        ];

        let running = states_for_api_state(models::SandboxState::Running);
        let paused = states_for_api_state(models::SandboxState::Paused);

        // A sandbox must be returned by the filter of the state its answer
        // reports, including while it is in a transitional state.
        for state in states {
            let reported = models::SandboxState::from(state);
            let filter = match reported {
                models::SandboxState::Running => &running,
                models::SandboxState::Paused => &paused,
            };
            assert!(
                filter.contains(&state),
                "{state} is reported as {reported:?} but the filter leaves it out"
            );
        }
        assert_eq!(
            running.len() + paused.len(),
            states.len(),
            "the state filters must cover every internal state exactly once"
        );
    }

    #[test]
    fn running_count_counts_every_sandbox_the_api_reports_as_running() {
        let sandbox = |state| SandboxMetadata {
            state,
            ..Default::default()
        };
        let list = [
            sandbox(SandboxState::Running),
            sandbox(SandboxState::Creating),
            sandbox(SandboxState::Resuming),
            sandbox(SandboxState::Killing),
            sandbox(SandboxState::Pausing),
            sandbox(SandboxState::Paused),
            sandbox(SandboxState::Snapshotting),
            sandbox(SandboxState::Forking),
        ];

        assert_eq!(running_sandbox_count(&list), 4);

        // For a running filter the header counts the same sandboxes the
        // filter returns, so it matches the page length.
        let running_filter = states_for_api_state(models::SandboxState::Running);
        let filtered = list
            .iter()
            .filter(|sandbox| running_filter.contains(&sandbox.state))
            .count();
        assert_eq!(
            usize::try_from(running_sandbox_count(&list)).unwrap(),
            filtered
        );
    }

    #[test]
    fn sandbox_answers_report_when_a_paused_sandbox_is_deleted() -> anyhow::Result<()> {
        use serde_json::Value::Null;

        let at = |secs| SystemTime::UNIX_EPOCH + Duration::from_secs(secs);
        let sandbox = |state, timeout_action, expires_at| SandboxMetadata {
            state,
            timeout_action,
            expires_at,
            ..Default::default()
        };

        // The orchestrator deletes a paused sandbox at its deadline when its
        // timeout action is delete. A deadline that has passed stays in the
        // answer until the sandbox is gone.
        for (deadline, text) in [
            (1_800_000_000, "2027-01-15T08:00:00Z"),
            (1_000_000_000, "2001-09-09T01:46:40Z"),
        ] {
            let deleted = sandbox(
                SandboxState::Paused,
                SandboxTimeoutAction::Delete,
                Some(at(deadline)),
            );
            for answer in sandbox_answers(&deleted)? {
                assert_eq!(
                    answer.get("expiresAt"),
                    Some(&serde_json::json!(text)),
                    "{answer}"
                );
                assert_eq!(answer.get("expiresAt"), answer.get("endAt"), "{answer}");
                assert_eq!(
                    answer.get("pausedRetentionSeconds"),
                    Some(&Null),
                    "{answer}"
                );
            }
        }

        // No other sandbox is deleted while it is paused. The E2B API requires
        // both keys in every answer, so they are null and not left out.
        for kept in [
            sandbox(SandboxState::Paused, SandboxTimeoutAction::Delete, None),
            sandbox(
                SandboxState::Paused,
                SandboxTimeoutAction::Pause,
                Some(at(1_000_000_000)),
            ),
            sandbox(
                SandboxState::Running,
                SandboxTimeoutAction::Delete,
                Some(at(1_800_000_000)),
            ),
            sandbox(
                SandboxState::Pausing,
                SandboxTimeoutAction::Delete,
                Some(at(1_800_000_000)),
            ),
        ] {
            for answer in sandbox_answers(&kept)? {
                assert_eq!(answer.get("expiresAt"), Some(&Null), "{answer}");
                assert_eq!(
                    answer.get("pausedRetentionSeconds"),
                    Some(&Null),
                    "{answer}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn sandbox_answers_report_the_paused_retention() -> anyhow::Result<()> {
        let at = |secs| SystemTime::UNIX_EPOCH + Duration::from_secs(secs);
        let sandbox = |state, timeout_action, expires_at, retention_deadline| SandboxMetadata {
            state,
            timeout_action,
            expires_at,
            paused_retention: Some(Duration::from_secs(7200)),
            paused_retention_deadline: retention_deadline,
            ..Default::default()
        };

        for (metadata, expires_at) in [
            // A running sandbox keeps the retention for its next pause.
            (
                sandbox(
                    SandboxState::Running,
                    SandboxTimeoutAction::Pause,
                    Some(at(1_800_000_000)),
                    None,
                ),
                serde_json::Value::Null,
            ),
            // A paused sandbox is deleted at its retention deadline.
            (
                sandbox(
                    SandboxState::Paused,
                    SandboxTimeoutAction::Pause,
                    Some(at(1_000_000_000)),
                    Some(at(1_800_000_000)),
                ),
                serde_json::json!("2027-01-15T08:00:00Z"),
            ),
            // ...or at its timeout deadline when that comes first and the
            // timeout action is delete.
            (
                sandbox(
                    SandboxState::Paused,
                    SandboxTimeoutAction::Delete,
                    Some(at(1_000_000_000)),
                    Some(at(1_800_000_000)),
                ),
                serde_json::json!("2001-09-09T01:46:40Z"),
            ),
        ] {
            for answer in sandbox_answers(&metadata)? {
                assert_eq!(answer.get("expiresAt"), Some(&expires_at), "{answer}");
                assert_eq!(
                    answer.get("pausedRetentionSeconds"),
                    Some(&serde_json::json!(7200)),
                    "{answer}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn paused_retention_requests_accept_null() {
        let parse =
            |body: &str| serde_json::from_str::<models::SandboxPausedRetentionRequest>(body);
        let body = parse(r#"{"pausedRetentionSeconds": null}"#).unwrap();
        assert_eq!(
            paused_retention_from_model(Some(&body.paused_retention_seconds)),
            None
        );
        let body = parse(r#"{"pausedRetentionSeconds": 3600}"#).unwrap();
        assert_eq!(
            paused_retention_from_model(Some(&body.paused_retention_seconds)),
            Some(Duration::from_secs(3600))
        );
        // The key is required, and null is the way to remove the retention.
        assert!(parse("{}").is_err());

        let create = |body: &str| serde_json::from_str::<models::NewSandbox>(body).unwrap();
        let body = create(r#"{"templateID": "t"}"#);
        assert_eq!(
            paused_retention_from_model(body.paused_retention_seconds.as_ref()),
            None
        );
        let body = create(r#"{"templateID": "t", "pausedRetentionSeconds": 86400}"#);
        assert_eq!(
            paused_retention_from_model(body.paused_retention_seconds.as_ref()),
            Some(Duration::from_secs(86400))
        );
    }

    #[test]
    fn hook_status_error_found_in_direct_anyhow_chain() {
        let err = OrchestratorError::SandboxOperationFailed {
            sandbox_id: SandboxId::new(),
            operation: SandboxOperation::Start,
            source: anyhow::Error::new(HookStatusError::new_for_test(
                reqwest::StatusCode::FORBIDDEN,
            )),
        };
        let hook_err = hook_status_error(&err).expect("hook status error must be found");
        assert!(hook_err.is_client_error());
        assert!(hook_client_error_message(&err)
            .expect("4xx hook failure must surface as a client error")
            .contains("403"));
    }

    #[test]
    fn hook_status_error_found_through_capture_error_wrapping() {
        // Fork wraps child start failures in SandboxCaptureError before the
        // orchestrator stores them as the SandboxOperationFailed source.
        let source = SandboxCaptureError::recoverable(
            anyhow::Error::new(HookStatusError::new_for_test(
                reqwest::StatusCode::BAD_GATEWAY,
            ))
            .context("start forked sandbox"),
        );
        let err = OrchestratorError::SandboxOperationFailed {
            sandbox_id: SandboxId::new(),
            operation: SandboxOperation::Fork,
            source: source.into(),
        };
        let hook_err = hook_status_error(&err)
            .expect("hook status error must be found through SandboxCaptureError");
        assert!(hook_err.is_server_error());
        // A 5xx hook failure must not be classified as a client error.
        assert!(hook_client_error_message(&err).is_none());
    }

    #[test]
    fn fork_result_error_preserves_extension_rejection() {
        for (status, expected_code) in [
            (reqwest::StatusCode::FORBIDDEN, 400),
            (reqwest::StatusCode::BAD_GATEWAY, 500),
        ] {
            let error = OrchestratorError::SandboxOperationFailed {
                sandbox_id: SandboxId::new(),
                operation: SandboxOperation::Start,
                source: anyhow::Error::new(HookStatusError::new_for_test(status)),
            };
            let response = models::Error::from(error);
            assert_eq!(response.code, expected_code);
            assert!(response.message.contains(status.as_str()));
        }
    }

    #[test]
    fn hook_status_error_absent_for_other_errors() {
        let err = OrchestratorError::SandboxNotFound(SandboxId::new());
        assert!(hook_status_error(&err).is_none());

        let err = OrchestratorError::SandboxOperationFailed {
            sandbox_id: SandboxId::new(),
            operation: SandboxOperation::Start,
            source: anyhow::anyhow!("boom"),
        };
        assert!(hook_status_error(&err).is_none());
        assert!(hook_client_error_message(&err).is_none());
    }

    #[test]
    fn snapshot_volume_replacement_requires_implicit_mounts() {
        let snapshot_volumes = [SnapshotVolume {
            mount_path: "/volume".to_string(),
            mode: VolumeMode::Exclusive,
            size_mb: 16,
            layers: Vec::new(),
        }];

        assert!(check_snapshot_volume_replacement(&[], true).is_ok());
        assert!(check_snapshot_volume_replacement(&snapshot_volumes, false).is_ok());

        let error = check_snapshot_volume_replacement(&snapshot_volumes, true)
            .expect_err("explicit mounts must not replace snapshot volumes");
        assert_eq!(error.status_code(), 400);
    }

    #[test]
    fn snapshot_attached_drives_require_a_snapshot_without_mounts() {
        let empty = crate::snapshot::SnapshotHandle::mock_record();
        let mut with_volume = empty.clone();
        with_volume.config.volume_snapshots.push(SnapshotVolume {
            mount_path: "/volume".into(),
            mode: VolumeMode::Exclusive,
            size_mb: 16,
            layers: Vec::new(),
        });
        let with_drive = crate::snapshot::SnapshotHandle::record_from_test_manifest(
            crate::snapshot::SnapshotRecord::mock_ready(SnapshotManifest::mock()),
            &[ExtraDrive::Overlaybd {
                drive_id: "data".into(),
                image_config_path: "/tmp/data/image.json".into(),
                layers: None,
                read_only: true,
                virtual_size: Some(4096),
                mount_path: "/mnt/data".into(),
                sub_path: None,
                snapshot_output_dir: None,
                kind: crate::types::ExtraDriveKind::Physical,
            }],
        );

        assert!(check_snapshot_attached_drives(&empty, true).is_ok());
        for committed in [&with_volume, &with_drive] {
            assert!(check_snapshot_attached_drives(committed, false).is_ok());
            let error = check_snapshot_attached_drives(committed, true)
                .expect_err("explicit attached drives must not join existing mounts");
            assert_eq!(error.status_code(), 400);
        }
    }

    #[test]
    fn attached_drive_mount_paths_must_not_overlap_volume_mounts() -> anyhow::Result<()> {
        let drives = [ExtraDrive::try_new_overlaybd_with_mount_path(
            "data",
            "/tmp/image.json",
            true,
            "/workspace/data",
            None::<std::path::PathBuf>,
        )?];
        let mounts = |path: &str| HashMap::from([(path.to_string(), "vol_1".to_string())]);

        assert!(check_attached_drive_overlap(&drives, &mounts("/workspace/logs")).is_ok());
        for path in ["/workspace/data", "/workspace//data/cache", "/workspace"] {
            let error = check_attached_drive_overlap(&drives, &mounts(path))
                .expect_err("overlapping mount paths should fail");
            assert_eq!(error.status_code(), 400);
        }
        Ok(())
    }

    #[test]
    fn volume_mounts_from_model_maps_names_by_path() {
        let mounts = vec![
            models::SandboxVolumeMount::new("cache".to_string(), "/cache".to_string()),
            models::SandboxVolumeMount::new("vol_123".to_string(), "/data".to_string()),
        ];

        let result = volume_mounts_from_model(Some(&mounts)).unwrap().unwrap();

        assert_eq!(result.get("/cache").map(String::as_str), Some("cache"));
        assert_eq!(result.get("/data").map(String::as_str), Some("vol_123"));
    }

    #[test]
    fn volume_mounts_from_model_rejects_duplicate_paths() {
        let mounts = vec![
            models::SandboxVolumeMount::new("first".to_string(), "/data".to_string()),
            models::SandboxVolumeMount::new("second".to_string(), "/data".to_string()),
        ];

        let error = volume_mounts_from_model(Some(&mounts)).unwrap_err();

        assert_eq!(error.status_code(), 400);
        assert!(error.message().contains("duplicate volume mount path"));
    }

    #[test]
    fn parse_metadata_filter_with_none_returns_none() {
        assert_eq!(parse_metadata_filter(&None), None);
    }

    #[test]
    fn parse_metadata_filter_with_empty_string_returns_none() {
        assert_eq!(parse_metadata_filter(&Some(String::new())), None);
    }

    #[test]
    fn parse_metadata_filter_with_single_pair() {
        let result = parse_metadata_filter(&Some("key=value".to_string()));
        assert_eq!(
            result,
            Some(HashMap::from([("key".to_string(), "value".to_string())]))
        );
    }

    #[test]
    fn parse_metadata_filter_with_multiple_pairs() {
        let result = parse_metadata_filter(&Some("a=1&b=2".to_string()));
        assert_eq!(result.map(|m| m.len()), Some(2));
    }

    #[test]
    fn parse_metadata_filter_filters_empty_keys() {
        let result = parse_metadata_filter(&Some("=value&key=val".to_string()));
        let map = result.unwrap();
        assert!(!map.contains_key(""));
        assert!(map.contains_key("key"));
    }

    #[test]
    fn parse_metadata_filter_with_encoded_characters() {
        let result = parse_metadata_filter(&Some(
            "key%20with%20spaces=value%20with%20spaces".to_string(),
        ));
        assert_eq!(
            result,
            Some(HashMap::from([(
                "key with spaces".to_string(),
                "value with spaces".to_string()
            )]))
        );
    }

    #[test]
    fn cold_start_resources_maps_and_validates_optional_disk_mb() {
        let mut body = models::NewColdSandbox::new("ubuntu:24.04".to_string());
        body.cpu_count = Some(2);
        body.memory_mb = Some(512);

        let resources = cold_start_resources(&body).unwrap();
        assert_eq!(resources.cpu_count, 2);
        assert_eq!(resources.memory_mib, 512);
        assert_eq!(resources.disk_size_mib, 0);

        body.disk_size_mb = Some(8192);
        assert_eq!(cold_start_resources(&body).unwrap().disk_size_mib, 8192);

        body.disk_size_mb = Some(0);
        assert!(cold_start_resources(&body).is_err());

        body.disk_size_mb = Some(512);
        assert!(cold_start_resources(&body).is_err());

        body.disk_size_mb = Some(1536);
        assert!(cold_start_resources(&body).is_err());
    }

    #[test]
    fn build_image_configs_preserves_rootfs_and_attached_drives() {
        let rootfs_config = serde_json::json!({
            "Cmd": ["/bin/bash"],
            "WorkingDir": "/workspace"
        });
        let rootfs = ResolvedBlockImage {
            image_ref: "ubuntu:24.04".to_string(),
            overlaybd_config_path: "/tmp/rootfs-image.json".into(),
            layers: Default::default(),
            base_context: crate::snapshot::CommandContext::default(),
            raw_config: Some(rootfs_config.clone()),
        };
        let drive_config = serde_json::json!({
            "Env": ["DATA=1"]
        });
        let attached = super::super::attached_drives::ResolvedAttachedDrive {
            drive: crate::sandbox::ExtraDrive::try_new_overlaybd_with_mount_path(
                "data",
                "/tmp/data-image.json",
                true,
                "/data",
                None::<std::path::PathBuf>,
            )
            .expect("valid test drive"),
            raw_config: Some(drive_config.clone()),
        };

        let image_configs = build_image_configs(&rootfs, &[attached]);

        assert_eq!(image_configs.len(), 2);
        let entries = image_configs.entries();
        assert_eq!(entries[0].drive_id, None);
        assert_eq!(entries[0].mount_path, "/");
        assert_eq!(entries[0].config, rootfs_config);
        assert_eq!(entries[1].drive_id.as_deref(), Some("data"));
        assert_eq!(entries[1].mount_path, "/data");
        assert_eq!(entries[1].config, drive_config);
    }

    #[test]
    fn network_dns_servers_round_trip_and_omission_on_update() {
        for servers in [vec![], vec!["1.1.1.1"], vec!["8.8.8.8"; 10]] {
            let network = serde_json::json!({"dnsServers": servers});
            let create = serde_json::from_value(network.clone()).unwrap();
            let update = serde_json::from_value(network).unwrap();
            let policy = network_policy_from_create(None, Some(&create)).unwrap();
            assert_eq!(network_policy_from_update(&update).unwrap(), policy);
            assert!(policy.runtime_policy().is_none());
            let saved = serde_json::to_value(&policy).unwrap();
            let detail = models::SandboxDetail::from(SandboxMetadata {
                network_policy: serde_json::from_value(saved).unwrap(),
                ..Default::default()
            });
            assert_eq!(
                serde_json::to_value(detail).unwrap()["network"]["dnsServers"],
                serde_json::json!(servers)
            );
        }

        let update = serde_json::from_value(serde_json::json!({
            "allowOut": ["example.com"], "denyOut": ["0.0.0.0/0"]
        }))
        .unwrap();
        let policy = network_policy_from_update(&update).unwrap();
        assert_eq!(policy.egress.dns_servers, None);
        let network = serde_json::to_value(models::SandboxNetworkConfig::from(&policy)).unwrap();
        assert!(network.get("dnsServers").is_none());
        assert_eq!(network["allowOut"], serde_json::json!(["example.com"]));
    }

    #[test]
    fn network_rejects_invalid_dns_servers_on_create_and_update() {
        for servers in [
            vec!["0.0.0.0"],
            vec!["::1"],
            vec!["1.1.1.1/32"],
            vec!["example.com"],
            vec![""],
            vec!["1.1.1.1"; 11],
        ] {
            let network = serde_json::json!({"dnsServers": servers});
            let create = serde_json::from_value(network.clone()).unwrap();
            let update = serde_json::from_value(network).unwrap();
            for error in [
                network_policy_from_create(None, Some(&create)).unwrap_err(),
                network_policy_from_update(&update).unwrap_err(),
            ] {
                assert!(error.to_string().contains("dnsServers"));
            }
        }
    }

    #[test]
    fn network_update_replaces_base_policy_and_egress() {
        let body = models::SandboxNetworkUpdateConfig {
            allow_out: Some(vec!["8.8.8.8".to_string()]),
            deny_out: Some(vec!["203.0.113.0/24".to_string()]),
            dns_servers: None,
            allow_internet_access: Some(false),
        };

        let policy = network_policy_from_update(&body).unwrap();

        assert_eq!(policy.base_policy, BaseSandboxNetworkPolicy::Deny);
        assert_eq!(
            policy.egress.allowed_cidrs,
            vec!["8.8.8.8/32".parse().unwrap()]
        );
        assert_eq!(
            policy.egress.denied_cidrs,
            vec!["203.0.113.0/24".parse().unwrap()]
        );
    }

    #[test]
    fn network_create_preserves_private_ingress() {
        let mut network = models::SandboxNetworkConfig::new();
        network.allow_public_traffic = Some(false);

        let policy = network_policy_from_create(None, Some(&network)).unwrap();

        assert!(!policy.allow_public_traffic);
        assert_eq!(
            models::SandboxNetworkConfig::from(&policy).allow_public_traffic,
            Some(false)
        );
    }

    #[test]
    fn empty_network_update_clears_base_policy_and_egress() {
        let policy = network_policy_from_update(&models::SandboxNetworkUpdateConfig::new())
            .expect("empty update should be valid");

        assert_eq!(policy, SandboxNetworkPolicy::default());
    }

    #[test]
    fn network_create_accepts_domain_allowlist_with_explicit_deny_all() {
        let network = models::SandboxNetworkConfig {
            allow_out: Some(vec!["example.com".to_string()]),
            deny_out: Some(vec!["0.0.0.0/0".to_string()]),
            ..models::SandboxNetworkConfig::new()
        };

        let policy = network_policy_from_create(None, Some(&network)).unwrap();
        assert_eq!(policy.egress.allowed_domains, ["example.com"]);
        assert_eq!(
            policy.egress.denied_cidrs,
            vec!["0.0.0.0/0".parse().unwrap()]
        );
    }

    #[test]
    fn network_create_rejects_ipv6_cidrs() {
        let network = models::SandboxNetworkConfig {
            allow_out: Some(vec!["2001:db8::/32".to_string()]),
            ..models::SandboxNetworkConfig::new()
        };

        let error = network_policy_from_create(None, Some(&network)).unwrap_err();
        assert!(error.to_string().contains("IPv6 CIDRs"));
    }

    #[test]
    fn network_create_rejects_domain_allowlist_without_explicit_deny_all() {
        let network = models::SandboxNetworkConfig {
            allow_out: Some(vec!["example.com".to_string()]),
            ..models::SandboxNetworkConfig::new()
        };

        let error = network_policy_from_create(None, Some(&network)).unwrap_err();
        assert!(error.to_string().contains("0.0.0.0/0"));
    }

    #[test]
    fn network_update_accepts_domain_allowlist_with_explicit_deny_all() {
        let body = models::SandboxNetworkUpdateConfig {
            allow_out: Some(vec!["example.com".to_string()]),
            deny_out: Some(vec!["0.0.0.0/0".to_string()]),
            dns_servers: None,
            allow_internet_access: None,
        };
        let policy = network_policy_from_update(&body).unwrap();
        assert_eq!(policy.egress.allowed_domains, ["example.com"]);
        assert_eq!(
            policy.egress.denied_cidrs,
            vec!["0.0.0.0/0".parse().unwrap()]
        );
    }

    #[test]
    fn network_update_rejects_ipv6_cidrs() {
        let body = models::SandboxNetworkUpdateConfig {
            allow_out: Some(vec!["2001:db8::/32".to_string()]),
            deny_out: None,
            dns_servers: None,
            allow_internet_access: None,
        };

        let error = network_policy_from_update(&body).unwrap_err();
        assert!(error.to_string().contains("IPv6 CIDRs"));
    }

    #[test]
    fn network_update_rejects_domain_allowlist_without_explicit_deny_all() {
        let body = models::SandboxNetworkUpdateConfig {
            allow_out: Some(vec!["example.com".to_string()]),
            deny_out: None,
            dns_servers: None,
            allow_internet_access: None,
        };
        let error = network_policy_from_update(&body).unwrap_err();
        assert!(error.to_string().contains("0.0.0.0/0"));
    }
}

impl From<crate::sandbox::SandboxMetric> for models::SandboxMetric {
    fn from(sample: crate::sandbox::SandboxMetric) -> Self {
        Self::new(
            sample.timestamp,
            sample.timestamp.timestamp(),
            sample.cpu_count,
            sample.cpu_used_pct,
            sample.mem_used,
            sample.mem_total,
            sample.mem_cache,
            sample.disk_used,
            sample.disk_total,
        )
    }
}

fn valid_metrics_interval(start: Option<u64>, end: Option<u64>) -> bool {
    start.is_none_or(|s| s <= i64::MAX as u64)
        && end.is_none_or(|e| e <= i64::MAX as u64)
        && !matches!((start, end), (Some(s), Some(e)) if s > e)
}

fn parse_metrics_ids(values: &[String]) -> Result<Vec<SandboxId>, &'static str> {
    if values.len() != 1 {
        return Err("sandbox_ids must be a single comma-separated list");
    }
    let ids: Vec<_> = values[0].split(',').collect();
    if ids.len() > 100 {
        return Err("sandbox_ids must contain at most 100 IDs");
    }
    let mut seen = HashSet::new();
    let mut parsed = Vec::new();
    for id in ids {
        let id =
            SandboxId::parse_str(id).map_err(|_| "sandbox_ids must contain valid sandbox IDs")?;
        if !seen.insert(id) {
            return Err("sandbox_ids must contain distinct IDs");
        }
        parsed.push(id);
    }
    Ok(parsed)
}

#[cfg(test)]
mod metrics_contract_tests {
    use super::*;

    #[test]
    fn sandbox_metrics_validates_csv_and_interval() {
        let a = SandboxId::new();
        let b = SandboxId::new();
        assert_eq!(
            parse_metrics_ids(&[format!("{a},{b}")]).unwrap(),
            vec![a, b]
        );
        let alternate_a = a.to_string().replace('-', "");
        for values in [
            vec![],
            vec!["".into()],
            vec!["not-a-uuid".into()],
            vec![format!("{a},not-a-uuid")],
            vec![format!("{a},{a}")],
            vec![format!("{a},{alternate_a}")],
            vec![format!("{a},")],
            vec![a.to_string(), b.to_string()],
            vec![(0..101)
                .map(|n| n.to_string())
                .collect::<Vec<_>>()
                .join(",")],
        ] {
            assert!(parse_metrics_ids(&values).is_err());
        }
        assert!(valid_metrics_interval(Some(0), Some(i64::MAX as u64)));
        assert!(!valid_metrics_interval(Some(u64::MAX), None));
        assert!(!valid_metrics_interval(Some(2), Some(1)));
    }
}

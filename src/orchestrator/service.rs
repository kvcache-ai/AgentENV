use std::collections::{HashMap, HashSet};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use std::time::{Duration, SystemTime};

use tokio::sync::{broadcast, oneshot, watch, Mutex, OnceCell, RwLock};
use tokio::time::MissedTickBehavior;
use tracing::{debug, info, trace, warn};

use crate::cfg::ConfigManager;
use crate::image::cache::{ImageCacheService, RuntimeImageOwner};
use crate::metadata::SnapshotPinner;
use crate::prometheus::SandboxStageTimer;
use crate::repository::RepositoryError;
use crate::sandbox::{
    CustomExtensionClient, CustomExtensionParams, EnvdAccessToken, EnvdApi, PausedSandboxState,
    RuntimeArtifactSet, SandboxAccessTokenGenerator, SandboxBackend, SandboxBackendFactory,
    SandboxBackendKind, SandboxCaptureError, SandboxFactory, SandboxForkSpec, SandboxLaunchConfig,
    SandboxLogEntry, SandboxNetworkPolicy, SandboxRuntimeInfo,
};
use crate::snapshot::{SnapshotId, SnapshotRuntimeVersions};
use crate::types::{bytes_to_mib_ceil, SandboxId, SandboxResources};
use crate::volume::VolumeManager;

use super::launch_plan::{CreateLaunchSource, LaunchPlan};
use super::metrics::{
    aggregate_resource_metrics, OrchestratorCounters, OrchestratorMetrics, SandboxContribution,
};
use super::persistence::{DisabledSandboxPersister, FileBackedSandboxPersister, SandboxPersister};
use super::proxy::{
    unix_nanos_to_system_time, ProxyLookupResult, ProxyRoute, ProxyRouteTable, ProxyTarget,
};
use super::store::*;
use super::types::{
    CreateSandboxRequest, SandboxForkChildSpec, SandboxLaunchSource, SandboxLifecycleEvent,
    SandboxLifecycleEventType, SandboxState, SnapshotCaptureResult,
};
use super::{OrchestratorError, Result, SandboxForkOutcome, SandboxOperation};

#[path = "sandbox_metrics.rs"]
mod sandbox_metrics;
use crate::logging::LogLevel;
use crate::sandbox::logs::log_query_window;
use sandbox_metrics::SandboxMetrics;

type SandboxHandle = Arc<Mutex<Box<dyn SandboxBackend>>>;
#[derive(Default)]
enum DeleteProgress {
    #[default]
    Capture,
    Stop {
        capture_failed: bool,
    },
    Release {
        capture_failed: bool,
    },
    Done,
}

/// Maximum time to wait for a sandbox to leave a transitional state.
/// Guards against indefinite blocking when a sandbox's in-progress operation
/// never completes (e.g. the task holding the state panics without rolling back).
const WAIT_TRANSITION_TIMEOUT: Duration = Duration::from_secs(60);
const SANDBOX_EVENT_CHANNEL_CAPACITY: usize = 1024;
const MAX_SANDBOX_LOG_LIMIT: usize = 1000;
const SANDBOX_LOG_QUERY_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug)]
enum ShutdownOutcome {
    Success,
    Failed(String),
}

impl ShutdownOutcome {
    fn from_result(result: Result<()>) -> Self {
        match result {
            Ok(()) => Self::Success,
            Err(OrchestratorError::InternalError(message)) => Self::Failed(message),
            Err(err) => Self::Failed(err.to_string()),
        }
    }

    fn as_result(&self) -> Result<()> {
        match self {
            Self::Success => Ok(()),
            Self::Failed(message) => Err(OrchestratorError::InternalError(message.clone())),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FailedLaunchStage {
    Registered,
    TransitionalPersisted,
}

pub struct Orchestrator<
    S: MetadataStore = InMemoryMetadataStore,
    F: SandboxBackendFactory = SandboxFactory,
    P: SandboxPersister = FileBackedSandboxPersister,
> {
    store: S,
    factory: F,
    persister: P,
    sandboxes: RwLock<HashMap<SandboxId, SandboxHandle>>,
    template_build_ids: RwLock<HashSet<SandboxId>>,
    deletions: Mutex<HashMap<SandboxId, Arc<Mutex<DeleteProgress>>>>,
    proxy_routes: RwLock<ProxyRouteTable>,
    next_proxy_route_version: AtomicU64,
    counters: OrchestratorCounters,
    sandbox_metrics: Mutex<SandboxMetrics>,
    sandbox_event_tx: broadcast::Sender<SandboxLifecycleEvent>,
    default_sandbox_timeout: Duration,
    renew_timeout_on_command_activity: bool,
    is_shutting_down: std::sync::atomic::AtomicBool,
    shutdown_tx: watch::Sender<bool>,
    shutdown_outcome: OnceCell<ShutdownOutcome>,
    image_cache: Arc<ImageCacheService>,
    access_tokens: SandboxAccessTokenGenerator,
    volume_manager: Option<Arc<VolumeManager>>,
    snapshot_pinner: Option<Arc<dyn SnapshotPinner>>,
    background_teardowns: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl Orchestrator<InMemoryMetadataStore, SandboxFactory, DisabledSandboxPersister> {
    pub async fn with_in_memory_store() -> Arc<Self> {
        Self::new(
            InMemoryMetadataStore::new(),
            SandboxFactory::new(),
            DisabledSandboxPersister::default(),
        )
        .await
        .expect("in-memory orchestrator should never fail to initialize")
    }
}

impl<F> Orchestrator<InMemoryMetadataStore, F>
where
    F: SandboxBackendFactory,
{
    pub async fn with_file_backed_store_factory_and_volumes(
        factory: F,
        volume_manager: Arc<VolumeManager>,
        snapshot_pinner: Option<Arc<dyn SnapshotPinner>>,
    ) -> Result<Arc<Self>> {
        let config = ConfigManager::global_config();
        let store = InMemoryMetadataStore::new();
        let persister = FileBackedSandboxPersister::new(
            config.orchestrator.persisted_sandbox_store_path.clone(),
            config.virtualization_mode,
        );
        Self::new_inner_with_services(
            store,
            factory,
            persister,
            ImageCacheService::shared_from_global_config(),
            Some(volume_manager),
            snapshot_pinner,
        )
        .await
    }
}

impl<S, F, P> Orchestrator<S, F, P>
where
    S: MetadataStore + 'static,
    F: SandboxBackendFactory,
    P: SandboxPersister + 'static,
{
    pub async fn new(store: S, factory: F, persister: P) -> Result<Arc<Self>> {
        Self::new_inner(
            store,
            factory,
            persister,
            ImageCacheService::shared_from_global_config(),
        )
        .await
    }

    async fn new_inner(
        store: S,
        factory: F,
        persister: P,
        image_cache: Arc<ImageCacheService>,
    ) -> Result<Arc<Self>> {
        Self::new_inner_with_services(store, factory, persister, image_cache, None, None).await
    }

    #[cfg(test)]
    async fn new_inner_with_volumes(
        store: S,
        factory: F,
        persister: P,
        image_cache: Arc<ImageCacheService>,
        volume_manager: Option<Arc<VolumeManager>>,
    ) -> Result<Arc<Self>> {
        Self::new_inner_with_services(store, factory, persister, image_cache, volume_manager, None)
            .await
    }

    async fn new_inner_with_services(
        store: S,
        factory: F,
        persister: P,
        image_cache: Arc<ImageCacheService>,
        volume_manager: Option<Arc<VolumeManager>>,
        snapshot_pinner: Option<Arc<dyn SnapshotPinner>>,
    ) -> Result<Arc<Self>> {
        let app_config = ConfigManager::global_config();
        let config = &app_config.orchestrator;
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (sandbox_event_tx, _sandbox_event_rx) =
            broadcast::channel(SANDBOX_EVENT_CHANNEL_CAPACITY);

        // Restore persisted sandboxes from the previous run, keeping the paused
        // ones (with their state) for the paused-protection restore below.
        let persisted = persister.load_all(&factory).await?;
        let managed_seed_must_exist = persisted_sandboxes_require_managed_seed(&persisted);
        let access_tokens = tokio::task::spawn_blocking(move || {
            SandboxAccessTokenGenerator::load_or_create(app_config, managed_seed_must_exist)
        })
        .await
        .map_err(|err| {
            OrchestratorError::InternalError(format!(
                "join sandbox access-token seed loader: {err}"
            ))
        })?
        .map_err(|err| {
            OrchestratorError::InternalError(format!("load sandbox access-token seed: {err:#}"))
        })?;
        let restored_paused: Vec<(SandboxId, Arc<dyn PausedSandboxState>)> = persisted
            .iter()
            .filter(|metadata| metadata.state == SandboxState::Paused)
            .filter_map(|metadata| {
                metadata
                    .paused_state
                    .as_ref()
                    .map(|paused_state| (metadata.id, Arc::clone(paused_state)))
            })
            .collect();
        for metadata in persisted {
            if metadata.state == SandboxState::Paused {
                if let (Some(pinner), Ok(id)) = (
                    snapshot_pinner.as_ref(),
                    SnapshotId::parse(&metadata.snapshot_id),
                ) {
                    if let Err(error @ RepositoryError::Backend { .. }) = pinner.pin(&id).await {
                        return Err(OrchestratorError::InternalError(format!(
                            "pin restored snapshot {id}: {error:#}"
                        )));
                    }
                }
            }
            store.add(metadata).await?;
        }

        let orchestrator = Arc::new(Self {
            store,
            factory,
            persister,
            sandboxes: RwLock::new(HashMap::new()),
            template_build_ids: RwLock::new(HashSet::new()),
            deletions: Mutex::new(HashMap::new()),
            proxy_routes: RwLock::new(ProxyRouteTable::default()),
            next_proxy_route_version: AtomicU64::new(1),
            counters: OrchestratorCounters::default(),
            sandbox_metrics: Mutex::new(SandboxMetrics::default()),
            sandbox_event_tx,
            default_sandbox_timeout: Duration::from_secs(config.default_sandbox_timeout_secs),
            renew_timeout_on_command_activity: config.renew_timeout_on_command_activity,
            is_shutting_down: std::sync::atomic::AtomicBool::new(false),
            shutdown_tx,
            shutdown_outcome: OnceCell::new(),
            image_cache,
            access_tokens,
            volume_manager,
            snapshot_pinner,
            background_teardowns: Mutex::new(Vec::new()),
        });

        Self::start_metrics_task(&orchestrator);

        // Restore durable paused protection, then start maintenance (fail-closed).
        let gc = app_config.image.cache.gc_schedule();
        if gc.enabled {
            match orchestrator
                .restore_paused_image_refs(&restored_paused)
                .await
            {
                Ok(()) => {
                    Self::start_local_image_maintenance_task(
                        Arc::clone(&orchestrator),
                        gc.interval,
                        orchestrator.shutdown_tx.subscribe(),
                    );
                }
                Err(error) => {
                    warn!(
                        error = %error,
                        "local image protection restore failed at startup, not starting maintenance"
                    );
                }
            }
        }

        // Finish the startup restore before expiry can release a paused sandbox's
        // image references. A failed restore keeps image maintenance disabled.
        let evict_interval = Duration::from_millis(config.auto_evict_interval_ms);
        Self::start_auto_evict_task(Arc::clone(&orchestrator), evict_interval, shutdown_rx);

        Ok(orchestrator)
    }

    async fn run_cancellation_safe<T>(
        self: &Arc<Self>,
        operation: &'static str,
        sandbox_id: SandboxId,
        future: impl std::future::Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T>
    where
        T: Send + 'static,
    {
        let (tx, rx) = oneshot::channel();
        tokio::spawn(async move {
            let result = future.await;
            if tx.send(result).is_err() {
                debug!(
                    sandbox_id = %sandbox_id,
                    operation,
                    "operation completed after caller stopped waiting"
                );
            }
        });

        rx.await.map_err(|err| {
            OrchestratorError::InternalError(format!(
                "operation task ended before reporting result: {err}"
            ))
        })?
    }

    async fn protect_image_refs(
        &self,
        owner: RuntimeImageOwner,
        artifacts: RuntimeArtifactSet,
        context: &'static str,
    ) -> Result<()> {
        self.image_cache
            .pin(owner, artifacts)
            .await
            .map_err(|error| {
                OrchestratorError::InternalError(format!("pin {context} image refs: {error:#}"))
            })
    }

    /// The `Running` pin is keyed by the handle, so tearing down a stale handle
    /// never releases the pin of a replacement for the same sandbox id.
    fn running_image_owner(handle: &SandboxHandle) -> RuntimeImageOwner {
        RuntimeImageOwner::Running(Arc::as_ptr(handle) as usize)
    }

    async fn publish_sandbox_volume_backings(
        &self,
        sandbox_id: SandboxId,
        volume_ids: &[String],
    ) -> Result<()> {
        let Some(manager) = self.volume_manager.as_ref() else {
            return Ok(());
        };
        manager
            .recover_and_publish_backings(&sandbox_id.to_string(), volume_ids)
            .await
            .map_err(|error| OrchestratorError::SandboxOperationFailed {
                sandbox_id,
                operation: SandboxOperation::SnapshotVolumes,
                source: error.into(),
            })
    }

    async fn finalize_terminal_volumes(&self, metadata: &SandboxMetadata, fail_volumes: bool) {
        let Some(manager) = self.volume_manager.as_ref() else {
            return;
        };
        let volume_ids = metadata.volume_mounts.values().cloned().collect::<Vec<_>>();
        if volume_ids.is_empty() {
            return;
        }
        let owner = metadata.id.to_string();
        if fail_volumes {
            // The backing lacks the writes since the last capture. Do not publish it.
            if let Err(error) = manager.fail_backings(&owner, &volume_ids).await {
                // Keep the reservations: a released volume that is still `Ready`
                // could be mounted without those writes.
                warn!(sandbox_id = %metadata.id, %error, "failed to mark volumes failed during terminal sandbox cleanup; keeping their reservations");
                return;
            }
        } else if let Err(error) = manager
            .recover_and_publish_backings(&owner, &volume_ids)
            .await
        {
            warn!(sandbox_id = %metadata.id, %error, "failed to publish volumes during terminal sandbox cleanup");
        }
        if let Err(error) = manager.release_for(&owner, &volume_ids).await {
            warn!(sandbox_id = %metadata.id, %error, "failed to release volumes during terminal sandbox cleanup");
        }
    }

    /// Fail-closed startup restore before maintenance can run: initialize the
    /// local image cache and pin every restored paused sandbox.
    async fn restore_paused_image_refs(
        &self,
        restored_paused: &[(SandboxId, Arc<dyn PausedSandboxState>)],
    ) -> Result<()> {
        self.image_cache
            .ensure_initialized()
            .await
            .map_err(|error| {
                OrchestratorError::InternalError(format!("initialize local image cache: {error:#}"))
            })?;
        for (sandbox_id, paused_state) in restored_paused {
            self.protect_image_refs(
                RuntimeImageOwner::Paused(*sandbox_id),
                paused_state.runtime_artifacts(),
                "paused sandbox",
            )
            .await?;
        }
        Ok(())
    }

    /// Creates and starts a new sandbox from a resolved launch source.
    ///
    /// This call only returns after the sandbox is fully ready and persisted
    /// as `Running`, so callers can treat a successful return as immediately
    /// usable without additional polling.
    pub async fn create_sandbox(
        self: &Arc<Self>,
        request: CreateSandboxRequest,
    ) -> Result<SandboxMetadata> {
        self.create_sandbox_with_id(SandboxId::new(), request).await
    }

    pub async fn create_sandbox_with_id(
        self: &Arc<Self>,
        sandbox_id: SandboxId,
        request: CreateSandboxRequest,
    ) -> Result<SandboxMetadata> {
        let operation = match &request.source {
            SandboxLaunchSource::Image { .. } => "create_cold",
            SandboxLaunchSource::Snapshot(_) => "create_warm",
        };
        let timer = SandboxStageTimer::new(operation);
        let this = Arc::clone(self);
        // Keep the timer with the operation when its caller stops waiting.
        self.run_cancellation_safe(operation, sandbox_id, async move {
            timer
                .time(
                    "create_sandbox",
                    this.create_sandbox_inner(sandbox_id, request, false),
                )
                .await
        })
        .await
    }

    pub(crate) async fn create_template_builder(
        self: &Arc<Self>,
        build_id: SandboxId,
        request: CreateSandboxRequest,
    ) -> Result<SandboxMetadata> {
        let this = Arc::clone(self);
        self.run_cancellation_safe("create_builder", build_id, async move {
            this.create_sandbox_inner(build_id, request, true).await
        })
        .await
    }

    #[tracing::instrument(
        name = "create_sandbox",
        skip(self, request),
        fields(sandbox_id = %sandbox_id)
    )]
    async fn create_sandbox_inner(
        self: Arc<Self>,
        sandbox_id: SandboxId,
        request: CreateSandboxRequest,
        template_builder: bool,
    ) -> Result<SandboxMetadata> {
        if let Err(err) = self.ensure_accepting_lifecycle_operations() {
            self.counters.record_create_fail(1);
            return Err(err);
        }

        let CreateSandboxRequest {
            team_id,
            source,
            timeout,
            timeout_action,
            paused_retention,
            user_metadata,
            env_vars,
            auto_resume,
            network_policy,
            custom_extension_params,
            secure,
            volume_mounts,
            extra_drives: launch_extra_drives,
            extra_drives_in_snapshot,
        } = request;
        let envd_access_token = secure.then(|| self.access_tokens.generate(sandbox_id));
        info!(timeout = ?timeout, "creating sandbox");

        let result = match source {
            SandboxLaunchSource::Snapshot(snapshot) => {
                let record = &snapshot;
                let committed = &snapshot.config;
                let configured_mode = ConfigManager::global_config().virtualization_mode;
                if committed.virtualization_mode != configured_mode {
                    self.counters.record_create_fail(1);
                    return Err(OrchestratorError::VirtualizationModeMismatch {
                        resource: format!("snapshot {}", record.id),
                        resource_mode: committed.virtualization_mode,
                        node_mode: configured_mode,
                    });
                }
                let launch_image_configs = committed.image_configs.clone();
                let mut extra_mmds = serde_json::Map::new();
                if !launch_image_configs.is_empty() {
                    extra_mmds.insert("imageConfigs".to_string(), launch_image_configs.to_value());
                };
                // Effective custom config: a launch-provided value overrides the
                // one persisted in the source snapshot; otherwise inherit it.
                // Store the effective value so publishing a snapshot from this
                // sandbox keeps the inherited config instead of dropping it.
                let effective_custom_extension_params = custom_extension_params
                    .clone()
                    .or_else(|| committed.custom_extension_params.clone());
                let launch_config = SandboxLaunchConfig {
                    sandbox_id,
                    team_id,
                    snapshot_id: record.id.to_string(),
                    env_vars,
                    network: network_policy.runtime_policy(),
                    extra_mmds,
                    custom_extension_params: effective_custom_extension_params.clone(),
                    user_metadata: user_metadata.clone(),
                    envd_access_token: envd_access_token.clone(),
                    extra_drives: launch_extra_drives.clone(),
                    extra_drives_in_snapshot,
                };

                let transitional_metadata = SandboxMetadata {
                    backend: crate::sandbox::SandboxBackendKind::of_snapshot(record),
                    guest_os: record.manifest.runtime_manifest().guest_os,
                    id: sandbox_id,
                    team_id,
                    template_builder,
                    snapshot_id: record.id.to_string(),
                    snapshot_alias: record.alias.as_ref().map(ToString::to_string),
                    virtualization_mode: committed.virtualization_mode,
                    runtime_versions: committed.runtime_versions.clone(),
                    resources: snapshot.config.resources,
                    context: committed.context.clone(),
                    startup: committed.startup.clone(),
                    image_configs: launch_image_configs,
                    timeout_action,
                    paused_retention,
                    auto_resume,
                    user_metadata,
                    network_policy,
                    custom_extension_params: effective_custom_extension_params,
                    volume_mounts: volume_mounts.clone(),
                    secure,
                    ..Default::default()
                };

                self.launch_sandbox(LaunchPlan::for_create_from_snapshot(
                    sandbox_id,
                    snapshot,
                    launch_config,
                    transitional_metadata,
                    NewTimeout::Set(timeout.unwrap_or(self.default_sandbox_timeout)),
                ))
                .await
            }
            SandboxLaunchSource::Image {
                image_ref,
                build_spec,
                image_configs,
            } => {
                let mut build_spec = *build_spec;
                let backend = build_spec.backend;
                build_spec.extra_drives.extend(launch_extra_drives);
                let guest_os = build_spec.guest_os;
                let resources = build_spec.resources;
                let context = build_spec.context.clone();
                let launch_image_configs = *image_configs;
                let mut extra_mmds = serde_json::Map::new();
                if !launch_image_configs.is_empty() {
                    extra_mmds.insert("imageConfigs".to_string(), launch_image_configs.to_value());
                };
                // Keep the source image reference out of guest-visible MMDS metadata.
                let launch_config = SandboxLaunchConfig {
                    sandbox_id,
                    team_id,
                    snapshot_id: "unknown".to_owned(),
                    env_vars,
                    network: network_policy.runtime_policy(),
                    extra_mmds,
                    custom_extension_params: custom_extension_params.clone(),
                    user_metadata: user_metadata.clone(),
                    envd_access_token,
                    extra_drives: Vec::new(),
                    extra_drives_in_snapshot: false,
                };

                let transitional_metadata = SandboxMetadata {
                    backend,
                    guest_os,
                    id: sandbox_id,
                    team_id,
                    template_builder,
                    snapshot_id: image_ref,
                    snapshot_alias: None,
                    virtualization_mode: ConfigManager::global_config().virtualization_mode,
                    runtime_versions: configured_runtime_versions(backend),
                    resources,
                    context,
                    image_configs: launch_image_configs,
                    timeout_action,
                    paused_retention,
                    auto_resume,
                    user_metadata,
                    network_policy,
                    custom_extension_params,
                    volume_mounts,
                    secure,
                    ..Default::default()
                };

                self.launch_sandbox(LaunchPlan::for_create_fresh(
                    sandbox_id,
                    build_spec,
                    launch_config,
                    transitional_metadata,
                    NewTimeout::Set(timeout.unwrap_or(self.default_sandbox_timeout)),
                ))
                .await
            }
        };

        match result {
            Ok(metadata) => {
                self.counters.record_create_success(1);
                self.publish_sandbox_event(
                    SandboxLifecycleEventType::Create,
                    metadata.id,
                    metadata.resources,
                );
                Ok(metadata)
            }
            Err(err) => {
                self.counters.record_create_fail(1);
                Err(err)
            }
        }
    }

    /// Forks a running sandbox into multiple new sandboxes on the same node.
    pub async fn fork_sandbox(
        self: &Arc<Self>,
        source_sandbox_id: SandboxId,
        count: u32,
        new_timeout: NewTimeout,
    ) -> Result<Vec<SandboxForkOutcome>> {
        if self
            .store
            .get(&source_sandbox_id)
            .await?
            .is_some_and(|metadata| !metadata.volume_mounts.is_empty())
        {
            return Err(OrchestratorError::InternalError(
                "fork with volume mounts requires volume-aware child specs".to_string(),
            ));
        }
        let child_specs = (0..count)
            .map(|_| SandboxForkChildSpec {
                sandbox_id: SandboxId::new(),
                ..Default::default()
            })
            .collect();
        self.fork_sandbox_with_specs(
            source_sandbox_id,
            count,
            async move { Ok(child_specs) },
            new_timeout,
        )
        .await
    }

    /// Forks `count` children described by `child_specs`, which is awaited
    /// only after the source is captured. Volumes cloned for the children
    /// while it runs therefore match the captured memory.
    pub async fn fork_sandbox_with_specs(
        self: &Arc<Self>,
        source_sandbox_id: SandboxId,
        count: u32,
        child_specs: impl std::future::Future<Output = anyhow::Result<Vec<SandboxForkChildSpec>>>
            + Send
            + 'static,
        new_timeout: NewTimeout,
    ) -> Result<Vec<SandboxForkOutcome>> {
        let timer = SandboxStageTimer::new("fork");
        let this = Arc::clone(self);
        self.run_cancellation_safe("fork", source_sandbox_id, async move {
            timer
                .time(
                    "fork",
                    this.fork_sandbox_inner(source_sandbox_id, count, child_specs, new_timeout),
                )
                .await
        })
        .await
    }

    #[tracing::instrument(
        name = "fork_sandbox",
        skip(self, child_specs),
        fields(source_sandbox_id = %source_sandbox_id, count)
    )]
    async fn fork_sandbox_inner(
        self: Arc<Self>,
        source_sandbox_id: SandboxId,
        count: u32,
        child_specs: impl std::future::Future<Output = anyhow::Result<Vec<SandboxForkChildSpec>>> + Send,
        new_timeout: NewTimeout,
    ) -> Result<Vec<SandboxForkOutcome>> {
        self.ensure_accepting_lifecycle_operations()?;
        info!("forking sandboxes");

        let source_handle = {
            let sandboxes = self.sandboxes.read().await;
            sandboxes.get(&source_sandbox_id).cloned()
        }
        .ok_or(OrchestratorError::SandboxNotFound(source_sandbox_id))?;

        let source_metadata = self
            .store
            .update_if_state(&source_sandbox_id, &[SandboxState::Running], |metadata| {
                metadata.state = SandboxState::Forking
            })
            .await
            .map_err(|err| match err {
                StoreError::StateConflict { actual_state, .. } => match actual_state {
                    SandboxState::Killing => OrchestratorError::SandboxNotFound(source_sandbox_id),
                    _ => OrchestratorError::InvalidSandboxState {
                        sandbox_id: source_sandbox_id,
                        state: actual_state,
                    },
                },
                err => OrchestratorError::from(err),
            })?
            .previous;

        // The backend describes the children only after capturing the source.
        let mut prepared_child_specs = None;
        let mut prepared_child_ids = Vec::new();
        let backend_specs = async {
            let child_specs = child_specs.await?;
            anyhow::ensure!(
                child_specs.len() == count as usize,
                "fork described {} children instead of {count}",
                child_specs.len()
            );
            let mut child_ids = HashSet::with_capacity(child_specs.len());
            for child in &child_specs {
                anyhow::ensure!(
                    child.sandbox_id != source_sandbox_id && child_ids.insert(child.sandbox_id),
                    "fork child sandbox IDs must be unique and differ from the source"
                );
                anyhow::ensure!(
                    self.store.get(&child.sandbox_id).await?.is_none(),
                    "fork child sandbox {} already exists",
                    child.sandbox_id
                );
            }
            let mut backend_specs = Vec::with_capacity(child_specs.len());
            for child in &child_specs {
                prepared_child_ids.push(child.sandbox_id);
                let storage_root = self
                    .persister
                    .prepare_runtime_root(&child.sandbox_id)
                    .await?;
                backend_specs.push(SandboxForkSpec {
                    storage_root,
                    sandbox_id: child.sandbox_id,
                    envd_access_token: source_metadata
                        .secure
                        .then(|| self.access_tokens.generate(child.sandbox_id)),
                    extra_drives: child.extra_drives.clone(),
                    replace_drive_ids: child.replace_drive_ids.clone(),
                });
            }
            prepared_child_specs = Some(child_specs);
            Ok(backend_specs)
        };

        let fork_result = {
            let mut sandbox = source_handle.lock().await;
            sandbox.fork(Box::pin(backend_specs)).await
        };
        let forked_backends = match fork_result {
            Ok(forked_backends) => forked_backends,
            Err(err) => {
                warn!(error = ?err, "failed to fork sandbox");
                // Backend failure returns only after its children have stopped.
                for child_id in &prepared_child_ids {
                    if let Err(error) = self.persister.delete_record_and_artifacts(child_id).await {
                        warn!(%child_id, %error, "failed to reclaim fork child storage");
                    }
                }
                self.counters.record_create_fail(u64::from(count));
                if err.is_terminal() {
                    self.detach_sandbox_handle_and_route(&source_sandbox_id)
                        .await;
                    self.stop_detached_sandbox(source_sandbox_id, source_handle)
                        .await;
                    self.discard_unrecoverable_sandbox(source_sandbox_id, false)
                        .await;
                } else {
                    let _ = self
                        .store
                        .update_state_if_state(
                            &source_sandbox_id,
                            SandboxState::Running,
                            &[SandboxState::Forking],
                        )
                        .await;
                }
                if matches!(&err, crate::sandbox::SandboxCaptureError::Unsupported(_)) {
                    return Err(OrchestratorError::UnsupportedBackendOperation {
                        backend: source_metadata.backend,
                        operation: "fork",
                    });
                }
                return Err(OrchestratorError::SandboxOperationFailed {
                    sandbox_id: source_sandbox_id,
                    operation: SandboxOperation::Fork,
                    source: err.into(),
                });
            }
        };

        let child_specs = prepared_child_specs.expect("a successful fork describes its children");
        // Register each forked sandbox before leaving Forking so a concurrent
        // parent delete cannot drop the snapshot pin refcount to 0 before children take over.
        let mut outcomes = Vec::with_capacity(child_specs.len());
        let mut successes = 0u64;
        let now = SystemTime::now();
        for (child, backend) in child_specs.into_iter().zip(forked_backends) {
            let sandbox_id = child.sandbox_id;
            let backend = match backend {
                Ok(backend) => backend,
                Err(err) => {
                    warn!(%sandbox_id, error = ?err, "failed to start forked sandbox");
                    outcomes.push(Err(Self::fork_child_error(sandbox_id, err)));
                    if let Err(error) = self
                        .persister
                        .delete_record_and_artifacts(&sandbox_id)
                        .await
                    {
                        warn!(%sandbox_id, %error, "failed to reclaim aborted fork storage");
                    }
                    continue;
                }
            };

            let mut metadata = source_metadata.clone();
            metadata.id = sandbox_id;
            metadata.state = SandboxState::Running;
            metadata.created_at = now;
            metadata.paused_state = None;
            metadata.volume_mounts = child.volume_mounts;
            metadata.update_timeout(new_timeout);

            let proxy_target = match Self::proxy_target_from_sandbox(backend.as_ref()) {
                Ok(proxy_target) => proxy_target,
                Err(err) => {
                    Self::stop_failed_fork(backend, sandbox_id).await;
                    outcomes.push(Err(Self::fork_child_error(
                        sandbox_id,
                        anyhow::Error::new(err),
                    )));
                    if let Err(error) = self
                        .persister
                        .delete_record_and_artifacts(&sandbox_id)
                        .await
                    {
                        warn!(%sandbox_id, %error, "failed to reclaim aborted fork storage");
                    }
                    continue;
                }
            };
            if let Err(err) = self.add_sandbox_metadata(metadata.clone()).await {
                warn!(%sandbox_id, error = ?err, "failed to register forked sandbox");
                Self::stop_failed_fork(backend, sandbox_id).await;
                if let Err(error) = self
                    .persister
                    .delete_record_and_artifacts(&sandbox_id)
                    .await
                {
                    warn!(%sandbox_id, %error, "failed to reclaim aborted fork storage");
                }
                outcomes.push(Err(Self::fork_child_error(
                    sandbox_id,
                    anyhow::Error::new(err),
                )));
                continue;
            }
            self.sandboxes
                .write()
                .await
                .insert(metadata.id, Arc::new(Mutex::new(backend)));
            self.upsert_proxy_route(metadata.id, proxy_target).await;
            self.publish_sandbox_event(
                SandboxLifecycleEventType::Fork,
                metadata.id,
                metadata.resources,
            );
            successes += 1;
            outcomes.push(Ok(metadata));
        }

        // Restore the source sandbox's state to Running after children hold their pins.
        if let Err(err) = self
            .store
            .update_state_if_state(
                &source_sandbox_id,
                SandboxState::Running,
                &[SandboxState::Forking],
            )
            .await
        {
            warn!(error = ?err, "failed to restore source sandbox metadata after fork");
        }

        self.counters.record_create_success(successes);
        self.counters
            .record_create_fail(u64::from(count) - successes);
        Ok(outcomes)
    }

    fn fork_child_error(sandbox_id: SandboxId, source: anyhow::Error) -> OrchestratorError {
        OrchestratorError::SandboxOperationFailed {
            sandbox_id,
            operation: SandboxOperation::Fork,
            source,
        }
    }

    async fn stop_failed_fork(mut backend: Box<dyn SandboxBackend>, sandbox_id: SandboxId) {
        backend.stop().await.unwrap_or_else(|error| {
            storage_util::fatal_exit(&format!(
                "failed fork {sandbox_id} teardown failed: {error:#}"
            ))
        });
    }

    /// Retrieves the metadata for a sandbox by its ID.
    #[tracing::instrument(skip(self), fields(sandbox_id = %sandbox_id))]
    pub async fn get_sandbox(&self, sandbox_id: &SandboxId) -> Result<Option<SandboxMetadata>> {
        let Some(mut metadata) = self.store.get(sandbox_id).await? else {
            return Ok(None);
        };
        if self.needs_command_activity_projection(&metadata) {
            let last_activity = self
                .proxy_routes
                .read()
                .await
                .route(sandbox_id)
                .and_then(ProxyRoute::last_command_activity);
            Self::refresh_deadline_from_command_activity(&mut metadata, last_activity);
        }
        Ok(Some(metadata))
    }

    /// Lists all sandboxes with their metadata.
    #[tracing::instrument(skip(self))]
    pub async fn list_sandboxes(&self) -> Result<Vec<SandboxMetadata>> {
        self.list_sandboxes_filtered(SandboxListFilter::matches_all())
            .await
    }

    /// Lists all sandbox IDs currently tracked by the store.
    pub async fn list_sandbox_ids(&self) -> Result<Vec<SandboxId>> {
        // Reserve builder routing while its image is resolving and while the
        // final template is publishing, even when no VM is currently running.
        let mut ids: HashSet<_> = self.store.list_ids().await?.into_iter().collect();
        ids.extend(self.template_build_ids.read().await.iter().copied());
        Ok(ids.into_iter().collect())
    }

    pub(crate) async fn register_template_build(&self, id: SandboxId) {
        self.template_build_ids.write().await.insert(id);
    }

    pub(crate) async fn unregister_template_build(&self, id: SandboxId) {
        self.template_build_ids.write().await.remove(&id);
    }

    /// Lists sandboxes that match the provided filter criteria:
    /// - If `states` is provided, only sandboxes in those states will be included.
    /// - If `user_metadata` is provided, only sandboxes whose user metadata contains
    ///   all the specified key-value pairs will be included.
    /// - If `started_after` is provided, only sandboxes created at or after that instant
    ///   will be included.
    /// - If `template` is provided, only sandboxes using the matching snapshot ID or alias
    ///   will be included.
    #[tracing::instrument(skip(self, filter))]
    pub async fn list_sandboxes_filtered(
        &self,
        filter: SandboxListFilter,
    ) -> Result<Vec<SandboxMetadata>> {
        let mut sandboxes: Vec<SandboxMetadata> = self
            .store
            .list_filtered(filter)
            .await?
            .into_iter()
            .filter(|metadata| !metadata.template_builder)
            .collect();
        if sandboxes
            .iter()
            .any(|metadata| self.needs_command_activity_projection(metadata))
        {
            let routes = self.proxy_routes.read().await;
            for metadata in &mut sandboxes {
                if self.needs_command_activity_projection(metadata) {
                    let last_activity = routes
                        .route(&metadata.id)
                        .and_then(ProxyRoute::last_command_activity);
                    Self::refresh_deadline_from_command_activity(metadata, last_activity);
                }
            }
        }
        Ok(sandboxes)
    }

    pub fn get_envd_access_token(&self, metadata: &SandboxMetadata) -> Option<EnvdAccessToken> {
        metadata
            .secure
            .then(|| self.access_tokens.generate(metadata.id))
    }

    pub fn validate_envd_access_token(&self, sandbox_id: SandboxId, candidate: &str) -> bool {
        self.access_tokens.matches(sandbox_id, candidate)
    }

    pub fn traffic_access_token(&self, sandbox_id: SandboxId) -> String {
        self.access_tokens.generate_traffic(sandbox_id)
    }

    pub fn validate_traffic_access_token(&self, sandbox_id: SandboxId, candidate: &str) -> bool {
        self.access_tokens.matches_traffic(sandbox_id, candidate)
    }

    /// Resolves the current proxyability of a sandbox without touching the sandbox mutex.
    #[tracing::instrument(skip(self), fields(sandbox_id = %sandbox_id))]
    pub async fn proxy_lookup_for(&self, sandbox_id: &SandboxId) -> Result<ProxyLookupResult> {
        if let Some(route) = self.proxy_routes.read().await.route(sandbox_id).cloned() {
            trace!(
                version = route.version(),
                "resolved running proxy target from runtime table"
            );
            return Ok(ProxyLookupResult::Ready(route.target().clone()));
        }

        let metadata = self.store.get(sandbox_id).await?;
        Ok(match metadata {
            None => {
                debug!("sandbox has no runtime route or persisted metadata");
                ProxyLookupResult::NotFound
            }
            Some(metadata) if metadata.state == SandboxState::Running => {
                warn!("running sandbox is missing a runtime proxy route");
                ProxyLookupResult::RouteMissing
            }
            Some(metadata) if metadata.state == SandboxState::Paused => {
                debug!(auto_resume = metadata.auto_resume, "sandbox is paused");
                ProxyLookupResult::Paused {
                    auto_resume: metadata.auto_resume,
                }
            }
            Some(metadata) => {
                debug!(state = ?metadata.state, "sandbox exists but is not proxyable");
                ProxyLookupResult::Unavailable(metadata.state)
            }
        })
    }

    /// Updates the keep-alive timeout for a RUNNING sandbox.
    /// If `timeout` is `None`, default timeout will be applied.
    /// If `allow_shorter` is `false`, the update will be skipped if the new TTL is not longer than the existing TTL.
    ///
    /// When the sandbox is in a transitional state that may resolve to `Running`,
    /// this method waits for the transition to complete before re-evaluating the state.
    #[tracing::instrument(skip(self), fields(sandbox_id = %sandbox_id, allow_shorter = allow_shorter))]
    pub async fn keep_alive_for(
        &self,
        sandbox_id: SandboxId,
        timeout: Option<Duration>,
        allow_shorter: bool,
    ) -> Result<Option<SandboxMetadata>> {
        self.ensure_accepting_lifecycle_operations()?;

        if timeout.is_none() {
            debug!("applying default timeout for keep-alive");
        } else {
            debug!(?timeout, "updating keep-alive timeout");
        }
        let valid_timeout = timeout.unwrap_or(self.default_sandbox_timeout);

        let mut metadata = match self.store.get(&sandbox_id).await? {
            Some(metadata) => metadata,
            None => return Err(OrchestratorError::SandboxNotFound(sandbox_id)),
        };

        // If the sandbox is in a transitional state that may lead to Running,
        // wait for the transition to complete before checking whether the
        // keep-alive is applicable.
        if matches!(
            metadata.state,
            SandboxState::Creating
                | SandboxState::Resuming
                | SandboxState::Snapshotting
                | SandboxState::Forking
        ) {
            debug!(state = ?metadata.state, "sandbox in transitional state, waiting before applying keep-alive");
            metadata = self.wait_for_transition(sandbox_id, metadata.state).await?;
        }

        if metadata.state != SandboxState::Running {
            info!(state = ?metadata.state, "cannot update keep-alive timeout in non-running state");
            return Err(OrchestratorError::InvalidSandboxState {
                sandbox_id,
                state: metadata.state,
            });
        }

        let activity_tracker = if self.renew_timeout_on_command_activity {
            self.command_activity_tracker(&sandbox_id).await
        } else {
            None
        };
        let mut timeout_updated = false;
        let update_result = self
            .store
            .update_if_state(&sandbox_id, &[SandboxState::Running], |metadata| {
                let last_activity = activity_tracker
                    .as_deref()
                    .and_then(|tracker| unix_nanos_to_system_time(tracker.load(Ordering::Acquire)));
                Self::refresh_deadline_from_command_activity(metadata, last_activity);
                let new_expire_time = SystemTime::now().checked_add(valid_timeout);
                if !allow_shorter {
                    if let Some(current_expire) = metadata.expires_at {
                        if let Some(new_expire) = new_expire_time {
                            if new_expire <= current_expire {
                                info!(
                                    current_expire = ?current_expire,
                                    new_expire = ?new_expire,
                                    "new timeout is not longer than current timeout, skipping update",
                                );
                                return;
                            }
                        }
                    }
                }

                metadata.set_timeout(Some(valid_timeout));
                timeout_updated = true;
            })
            .await
            .map_err(|err| match err {
                StoreError::StateConflict { actual_state, .. } => {
                    info!(state = ?actual_state, "keep-alive update failed due to state conflict");
                    OrchestratorError::InvalidSandboxState {
                        sandbox_id,
                        state: actual_state,
                    }
                }
                other => OrchestratorError::from(other),
            })?;
        if timeout_updated {
            info!(?valid_timeout, "sandbox keep-alive timeout updated");
        }

        Ok(Some(update_result.current))
    }

    fn needs_command_activity_projection(&self, metadata: &SandboxMetadata) -> bool {
        self.renew_timeout_on_command_activity
            && !metadata.template_builder
            && metadata.state == SandboxState::Running
            && metadata.timeout.is_some()
            && metadata.expires_at.is_some()
    }

    fn refresh_deadline_from_command_activity(
        metadata: &mut SandboxMetadata,
        last_activity: Option<SystemTime>,
    ) -> Option<(Duration, SystemTime)> {
        if metadata.template_builder {
            return None;
        }
        let (Some(timeout), Some(current_expires_at), Some(activity_at)) =
            (metadata.timeout, metadata.expires_at, last_activity)
        else {
            return None;
        };
        let new_expires_at = activity_at.checked_add(timeout)?;
        if new_expires_at > current_expires_at {
            metadata.expires_at = Some(new_expires_at);
            return Some((timeout, new_expires_at));
        }
        None
    }

    async fn command_activity_tracker(&self, sandbox_id: &SandboxId) -> Option<Arc<AtomicU64>> {
        self.proxy_routes
            .read()
            .await
            .route(sandbox_id)
            .map(ProxyRoute::command_activity_tracker)
    }

    /// Records command activity for a running sandbox without acquiring the
    /// metadata store write lock when `renew_timeout_on_command_activity` is
    /// enabled.
    ///
    /// The timestamp is stored atomically on the sandbox's runtime proxy route
    /// and coalesced into `expires_at` / the expiration index when expiry is
    /// rechecked before eviction or during lifecycle transitions.
    pub async fn record_command_activity(&self, sandbox_id: &SandboxId) {
        self.record_command_activity_at(sandbox_id, SystemTime::now())
            .await;
    }

    async fn record_command_activity_at(&self, sandbox_id: &SandboxId, at: SystemTime) {
        if !self.renew_timeout_on_command_activity {
            return;
        }
        if let Some(route) = self.proxy_routes.read().await.route(sandbox_id) {
            route.record_command_activity(at);
        }
    }

    /// Replaces the paused retention of a sandbox; `None` removes it.
    ///
    /// A paused sandbox restarts its retention clock now. Its persisted record
    /// is written first, so a failed write leaves the sandbox unchanged. A
    /// running sandbox keeps the retention for its next pause. A sandbox in a
    /// transitional state is waited for.
    #[tracing::instrument(skip(self), fields(sandbox_id = %sandbox_id))]
    pub async fn set_paused_retention(
        &self,
        sandbox_id: SandboxId,
        retention: Option<Duration>,
    ) -> Result<()> {
        self.ensure_accepting_lifecycle_operations()?;

        loop {
            let mut metadata = self
                .store
                .get(&sandbox_id)
                .await?
                .ok_or(OrchestratorError::SandboxNotFound(sandbox_id))?;
            if matches!(
                metadata.state,
                SandboxState::Creating
                    | SandboxState::Resuming
                    | SandboxState::Snapshotting
                    | SandboxState::Forking
                    | SandboxState::Pausing
            ) {
                metadata = self.wait_for_transition(sandbox_id, metadata.state).await?;
            }
            let expected_state = match metadata.state {
                SandboxState::Running | SandboxState::Paused => metadata.state,
                SandboxState::Killing => {
                    return Err(OrchestratorError::SandboxNotFound(sandbox_id))
                }
                state => return Err(OrchestratorError::InvalidSandboxState { sandbox_id, state }),
            };

            let now = SystemTime::now();
            if expected_state == SandboxState::Paused {
                if let Err(err) = self
                    .persister
                    .update_paused_retention(&sandbox_id, retention, now)
                    .await
                {
                    warn!(error = ?err, "failed to persist the paused retention");
                    return Err(OrchestratorError::InternalError(format!(
                        "failed to persist the paused retention: {err:#}"
                    )));
                }
            }

            // The persisted record belongs to the pause read above. If the
            // sandbox resumed and paused again since, that pause wrote a new
            // record without this retention, so start over.
            let pause = metadata.paused_state;
            let mut applied = false;
            let update = self
                .store
                .update_if_state(&sandbox_id, &[expected_state], |metadata| {
                    let same_pause = match (&pause, &metadata.paused_state) {
                        (Some(read), Some(current)) => Arc::ptr_eq(read, current),
                        (None, None) => true,
                        _ => false,
                    };
                    if same_pause {
                        metadata.set_paused_retention(retention, now);
                        applied = true;
                    }
                })
                .await;
            match update {
                Ok(update) if applied => {
                    info!(
                        ?retention,
                        deadline = ?update.current.paused_retention_deadline,
                        "sandbox paused retention updated"
                    );
                    return Ok(());
                }
                Ok(_) => debug!("sandbox paused again while its retention was set, retrying"),
                Err(StoreError::StateConflict {
                    actual_state: SandboxState::Killing,
                    ..
                }) => return Err(OrchestratorError::SandboxNotFound(sandbox_id)),
                // The state changed after it was read; read it again.
                Err(StoreError::StateConflict { .. }) => {}
                Err(err) => return Err(OrchestratorError::from(err)),
            }
        }
    }

    /// Stops and deletes the sandbox with the given ID.
    ///
    /// If the sandbox is currently in a transitional state, this method waits for
    /// the in-progress operation to finish before proceeding with deletion, preventing
    /// races where an ongoing operation might overwrite the `Killing` state.
    pub async fn delete_sandbox(self: &Arc<Self>, sandbox_id: SandboxId) -> Result<()> {
        let timer = SandboxStageTimer::new("delete");
        let this = Arc::clone(self);
        self.run_cancellation_safe("delete", sandbox_id, async move {
            timer
                .time("delete", this.delete_sandbox_inner(sandbox_id, false))
                .await
        })
        .await
    }

    async fn deletion_progress(&self, sandbox_id: SandboxId) -> Arc<Mutex<DeleteProgress>> {
        self.deletions
            .lock()
            .await
            .entry(sandbox_id)
            .or_default()
            .clone()
    }

    #[tracing::instrument(
        name = "delete_sandbox",
        skip(self),
        fields(sandbox_id = %sandbox_id)
    )]
    async fn delete_sandbox_inner(
        self: &Arc<Self>,
        sandbox_id: SandboxId,
        force: bool,
    ) -> Result<()> {
        info!("deleting sandbox");
        let deletion = self.deletion_progress(sandbox_id).await;
        let mut progress = deletion.lock().await;
        match *progress {
            DeleteProgress::Done => return Ok(()),
            DeleteProgress::Capture => {}
            _ => {
                return self
                    .delete_sandbox_impl(sandbox_id, SandboxState::Killing, &mut progress, force)
                    .await
            }
        }

        // Attempt to transition to Killing, retrying after waiting whenever we
        // find the sandbox in a transitional state.
        let previous_state = loop {
            match self
                .store
                .update_state_if_state(
                    &sandbox_id,
                    SandboxState::Killing,
                    &[SandboxState::Running, SandboxState::Paused],
                )
                .await
            {
                Ok(previous_state) => break previous_state,
                Err(StoreError::StateConflict { actual_state, .. }) => match actual_state {
                    SandboxState::Killing => {
                        debug!("sandbox already in killing state, waiting for delete to finish");
                        match self
                            .wait_for_transition(sandbox_id, SandboxState::Killing)
                            .await
                        {
                            Ok(_) => {
                                // A recoverable deletion failure restored a stable state.
                                // Retry the Killing CAS rather than letting multiple
                                // deleters run concurrently.
                                continue;
                            }
                            Err(OrchestratorError::SandboxNotFound(_)) => {
                                info!("sandbox was deleted by a concurrent delete");
                                return Ok(());
                            }
                            Err(e) => return Err(e),
                        }
                    }
                    SandboxState::Creating
                    | SandboxState::Snapshotting
                    | SandboxState::Forking
                    | SandboxState::Pausing
                    | SandboxState::Resuming => {
                        // An in-progress operation is currently holding the sandbox in this
                        // transitional state.  Wait for it to finish so our Killing transition
                        // doesn't race with the final state write from that operation.
                        debug!(
                            state = ?actual_state,
                            "sandbox in transitional state, waiting before deletion"
                        );
                        match self.wait_for_transition(sandbox_id, actual_state).await {
                            Ok(_) => {
                                // Transition finished; retry the Killing CAS.
                                continue;
                            }
                            Err(OrchestratorError::SandboxNotFound(_)) => {
                                // Sandbox was removed while we waited (e.g. by
                                // another concurrent delete).
                                info!("sandbox was deleted while waiting for transitional state");
                                return Ok(());
                            }
                            Err(e) => return Err(e),
                        }
                    }
                    _ => {
                        return Err(OrchestratorError::from(StoreError::StateConflict {
                            sandbox_id,
                            expected_states: vec![SandboxState::Running, SandboxState::Paused],
                            actual_state,
                        }));
                    }
                },
                Err(err) => {
                    if matches!(err, StoreError::SandboxNotFound { .. }) {
                        self.deletions.lock().await.remove(&sandbox_id);
                    }
                    return Err(OrchestratorError::from(err));
                }
            }
        };

        self.delete_sandbox_impl(sandbox_id, previous_state, &mut progress, force)
            .await
    }

    async fn claim_expired_sandbox(
        &self,
        sandbox_id: SandboxId,
        cutoff: SystemTime,
        expected_state: SandboxState,
        claimed_state: SandboxState,
    ) -> Result<bool> {
        let activity_tracker =
            if self.renew_timeout_on_command_activity && expected_state == SandboxState::Running {
                self.command_activity_tracker(&sandbox_id).await
            } else {
                None
            };
        let mut refreshed_deadline = None;
        match self
            .store
            .update_if_state(&sandbox_id, &[expected_state], |metadata| {
                let last_activity = activity_tracker
                    .as_deref()
                    .and_then(|tracker| unix_nanos_to_system_time(tracker.load(Ordering::Acquire)));
                refreshed_deadline =
                    Self::refresh_deadline_from_command_activity(metadata, last_activity);
                if metadata.is_expired(cutoff) {
                    metadata.state = claimed_state;
                }
            })
            .await
        {
            Ok(update) if update.current.state == claimed_state => Ok(true),
            Ok(update) => {
                if let Some((timeout, expires_at)) = refreshed_deadline {
                    debug!(
                        sandbox_id = %sandbox_id,
                        ?timeout,
                        ?expires_at,
                        ?cutoff,
                        "coalesced command activity into sandbox TTL and skipped auto-eviction"
                    );
                } else {
                    debug!(
                        expires_at = ?update.current.expires_at,
                        ?cutoff,
                        "skipping auto-eviction because sandbox expiry was updated"
                    );
                }
                Ok(false)
            }
            Err(StoreError::StateConflict { actual_state, .. }) => {
                debug!(
                    state = ?actual_state,
                    "skipping auto-eviction because sandbox state changed"
                );
                Ok(false)
            }
            Err(StoreError::SandboxNotFound { .. }) => {
                debug!("skipping auto-eviction because sandbox no longer exists");
                Ok(false)
            }
            Err(err) => Err(OrchestratorError::from(err)),
        }
    }

    /// With `force`, a failed volume capture does not put the sandbox back for a
    /// retry: the sandbox is stopped and deleted, as a template builder is. The
    /// capture error is returned, except for a builder, whose cache is optional.
    async fn delete_sandbox_impl(
        self: &Arc<Self>,
        sandbox_id: SandboxId,
        previous_state: SandboxState,
        progress: &mut DeleteProgress,
        force: bool,
    ) -> Result<()> {
        let metadata = self.store.get(&sandbox_id).await?;
        let optional_cache = metadata
            .as_ref()
            .is_some_and(|record| record.template_builder);
        let stop_on_capture_failure = optional_cache || force;
        let volume_ids = metadata
            .map(|metadata| metadata.volume_mounts.into_values().collect::<Vec<_>>())
            .unwrap_or_default();
        let (handle, removed_route) = self.detach_sandbox_handle_and_route(&sandbox_id).await;
        let mut capture_error = None;

        if matches!(progress, DeleteProgress::Capture) {
            let mut volumes_frozen = false;
            let capture_result: std::result::Result<(), SandboxCaptureError> = async {
                if let Some(handle) = handle.as_ref() {
                    if previous_state == SandboxState::Running && !volume_ids.is_empty() {
                        handle.lock().await.freeze_and_snapshot_volumes().await?;
                        volumes_frozen = true;
                    }
                }
                self.publish_sandbox_volume_backings(sandbox_id, &volume_ids)
                    .await
                    .map_err(|error| SandboxCaptureError::recoverable(error.into()))
            }
            .await;
            if let Err(mut error) = capture_result {
                if volumes_frozen && !error.is_terminal() && !stop_on_capture_failure {
                    if let Some(handle) = handle.as_ref() {
                        if let Err(thaw_error) = handle.lock().await.thaw_volumes().await {
                            error = SandboxCaptureError::terminal(anyhow::anyhow!(
                                "delete failed: {error}; thaw failed: {thaw_error:#}"
                            ));
                        }
                    }
                }
                // Builder caches are optional; still stop and release the worker on capture failure.
                if !error.is_terminal() && !stop_on_capture_failure {
                    if let Some(handle) = handle {
                        self.sandboxes.write().await.insert(sandbox_id, handle);
                    }
                    self.restore_proxy_route(sandbox_id, removed_route).await;
                    self.store
                        .update_state_if_state(
                            &sandbox_id,
                            previous_state,
                            &[SandboxState::Killing],
                        )
                        .await?;
                    return Err(OrchestratorError::SandboxOperationFailed {
                        sandbox_id,
                        operation: SandboxOperation::Stop,
                        source: error.into(),
                    });
                }
                warn!(
                    ?error,
                    "volume capture failed; stopping sandbox and failing its volumes"
                );
                capture_error = Some(error);
            }
            *progress = DeleteProgress::Stop {
                capture_failed: capture_error.is_some(),
            };
        }

        if previous_state == SandboxState::Paused {
            if let Err(err) = self
                .persister
                .delete_record_and_artifacts(&sandbox_id)
                .await
            {
                self.store
                    .update_state_if_state(
                        &sandbox_id,
                        SandboxState::Paused,
                        &[SandboxState::Killing],
                    )
                    .await?;
                *progress = DeleteProgress::Capture;
                return Err(err.into());
            }
        }

        let cleanup: anyhow::Result<()> = async {
            if let DeleteProgress::Stop { capture_failed } = *progress {
                if let Some(handle) = handle.as_ref() {
                    let (stop_result, teardown_task) = handle.lock().await.stop_detached().await;
                    self.track_teardown_task(teardown_task).await;
                    stop_result?;
                    self.image_cache.unpin(Self::running_image_owner(handle));
                }
                *progress = DeleteProgress::Release { capture_failed };
            }
            if let DeleteProgress::Release { capture_failed } = *progress {
                if let Some(manager) = self.volume_manager.as_ref() {
                    let owner = sandbox_id.to_string();
                    // An incomplete restack may leave image.json pointing at old
                    // layers. Never publish that backing as a successful capture.
                    if capture_failed {
                        manager.fail_backings(&owner, &volume_ids).await?;
                    }
                    manager.release_for(&owner, &volume_ids).await?;
                }
                self.remove_deleted_sandbox(sandbox_id, previous_state)
                    .await?;
                *progress = DeleteProgress::Done;
            }
            Ok(())
        }
        .await;
        if let Err(error) = cleanup {
            if matches!(progress, DeleteProgress::Stop { .. }) {
                if let Some(handle) = handle {
                    self.sandboxes.write().await.insert(sandbox_id, handle);
                }
            }
            warn!(?error, "sandbox deletion needs a cleanup retry");
            return Err(OrchestratorError::SandboxOperationFailed {
                sandbox_id,
                operation: SandboxOperation::Stop,
                source: error,
            });
        }
        if let Some(error) = capture_error.filter(|_| !optional_cache) {
            return Err(OrchestratorError::SandboxOperationFailed {
                sandbox_id,
                operation: SandboxOperation::Stop,
                source: error.into(),
            });
        }
        Ok(())
    }

    async fn add_sandbox_metadata(
        &self,
        metadata: SandboxMetadata,
    ) -> std::result::Result<(), StoreError> {
        let mut pinned = None;
        if let (Some(pinner), Ok(id)) = (
            &self.snapshot_pinner,
            SnapshotId::parse(&metadata.snapshot_id),
        ) {
            match pinner.pin(&id).await {
                Ok(()) => pinned = Some((pinner, id)),
                Err(error @ RepositoryError::Backend { .. }) => {
                    return Err(StoreError::Backend {
                        source: anyhow::anyhow!("pin snapshot {id}: {error:#}"),
                    });
                }
                Err(_) => {}
            }
        }
        let result = self.store.add(metadata).await;
        if result.is_err() {
            if let Some((pinner, id)) = pinned {
                pinner.unpin(&id);
            }
        }
        result
    }

    async fn remove_sandbox_metadata(
        &self,
        sandbox_id: &SandboxId,
    ) -> std::result::Result<Option<SandboxMetadata>, StoreError> {
        let removed = self.store.remove(sandbox_id).await?;
        if let (Some(pinner), Some(meta)) = (&self.snapshot_pinner, &removed) {
            if let Ok(id) = SnapshotId::parse(&meta.snapshot_id) {
                pinner.unpin(&id);
            }
        }
        Ok(removed)
    }

    async fn remove_deleted_sandbox(
        &self,
        sandbox_id: SandboxId,
        previous_state: SandboxState,
    ) -> Result<()> {
        let metadata = self.remove_sandbox_metadata(&sandbox_id).await?;
        if let Some(metadata) = metadata {
            self.publish_sandbox_event(
                SandboxLifecycleEventType::Delete,
                metadata.id,
                metadata.resources,
            );
        }
        if previous_state != SandboxState::Paused {
            if let Err(err) = self
                .persister
                .delete_record_and_artifacts(&sandbox_id)
                .await
            {
                warn!(error = ?err, "failed to delete persisted sandbox state");
            }
        }
        self.image_cache
            .unpin(RuntimeImageOwner::Paused(sandbox_id));
        self.deletions.lock().await.remove(&sandbox_id);
        info!("sandbox deleted");

        Ok(())
    }

    /// Stops every known sandbox and tears down in-memory runtime state.
    ///
    /// This is single-flight: the first caller performs cleanup and subsequent
    /// callers wait for the same outcome rather than starting duplicate work.
    ///
    /// Cleanup itself is still best-effort: the executor keeps attempting
    /// remaining sandboxes even if individual deletions fail, then returns an
    /// error if any sandbox could not be cleaned up after several passes.
    /// A sandbox whose pause fails in the last pass is stopped and removed.
    #[tracing::instrument(skip(self))]
    pub async fn shutdown(self: &Arc<Self>) -> Result<()> {
        let was_already_shutting_down = self.is_shutting_down.swap(true, Ordering::AcqRel);
        let _ = self.shutdown_tx.send_replace(true);

        if !was_already_shutting_down {
            info!("orchestrator shutdown requested; stopping all sandboxes");
        }

        let this = Arc::clone(self);
        let outcome = self
            .shutdown_outcome
            .get_or_init(|| async move {
                ShutdownOutcome::from_result(this.run_shutdown_cleanup().await)
            })
            .await;

        outcome.as_result()
    }

    /// Pauses a running sandbox by taking a snapshot and stopping its VM.
    ///
    /// If another `pause_sandbox` call is already in progress for the same
    /// sandbox (`Pausing` state), this call waits for it to complete and then
    /// returns the outcome rather than duplicating the work.
    pub async fn pause_sandbox(self: &Arc<Self>, sandbox_id: SandboxId) -> Result<()> {
        let timer = SandboxStageTimer::new("pause");
        let this = Arc::clone(self);
        self.run_cancellation_safe("pause", sandbox_id, async move {
            timer
                .time("pause", this.pause_sandbox_inner(sandbox_id, false))
                .await
        })
        .await
    }

    #[tracing::instrument(
        name = "pause_sandbox",
        skip(self),
        fields(sandbox_id = %sandbox_id)
    )]
    async fn pause_sandbox_inner(
        self: &Arc<Self>,
        sandbox_id: SandboxId,
        force: bool,
    ) -> Result<()> {
        info!("pausing sandbox");
        match self
            .store
            .update_state_if_state(&sandbox_id, SandboxState::Pausing, &[SandboxState::Running])
            .await
        {
            Ok(_) => {}
            Err(StoreError::StateConflict { actual_state, .. }) => {
                return match actual_state {
                    // Another task is already performing the pause.  Wait for
                    // it to finish and then report the final outcome.
                    SandboxState::Pausing => self.join_concurrent_pause(sandbox_id).await,
                    SandboxState::Paused => Ok(()),
                    SandboxState::Killing => {
                        info!("sandbox is being deleted while pausing");
                        Err(OrchestratorError::SandboxNotFound(sandbox_id))
                    }
                    _ => {
                        info!(state = ?actual_state, "cannot pause sandbox in current state");
                        Err(OrchestratorError::InvalidSandboxState {
                            sandbox_id,
                            state: actual_state,
                        })
                    }
                };
            }
            Err(err) => return Err(OrchestratorError::from(err)),
        }

        self.pause_sandbox_impl(sandbox_id, force).await
    }

    /// With `force`, a failed pause does not put the sandbox back to `Running`:
    /// the sandbox is stopped and removed, and the pause error is returned.
    async fn pause_sandbox_impl(
        self: &Arc<Self>,
        sandbox_id: SandboxId,
        force: bool,
    ) -> Result<()> {
        // Pin paused runtime artifacts before detaching from the running set.
        let runtime_artifacts = {
            let handle = self.sandboxes.read().await.get(&sandbox_id).cloned();
            match handle {
                Some(handle) => {
                    let sandbox = handle.lock().await;
                    sandbox.runtime_info().runtime_artifacts
                }
                None => RuntimeArtifactSet::empty(),
            }
        };
        if let Err(error) = self
            .protect_image_refs(
                RuntimeImageOwner::Paused(sandbox_id),
                runtime_artifacts,
                "paused sandbox",
            )
            .await
        {
            if force {
                warn!(error = %error, "failed to protect paused runtime artifacts; stopping sandbox");
                if let (Some(handle), _) = self.detach_sandbox_handle_and_route(&sandbox_id).await {
                    self.stop_detached_sandbox(sandbox_id, handle).await;
                }
                self.discard_unrecoverable_sandbox(sandbox_id, true).await;
                return Err(error);
            }
            warn!(error = %error, "failed to protect paused runtime artifacts; keeping sandbox Running");
            let _ = self
                .store
                .update_state_if_state(&sandbox_id, SandboxState::Running, &[SandboxState::Pausing])
                .await;
            return Err(error);
        }

        let (handle, removed_proxy_route) = self.detach_sandbox_handle_and_route(&sandbox_id).await;

        let Some(handle) = handle else {
            warn!("sandbox handle not found while pausing, removing from store");
            self.image_cache
                .unpin(RuntimeImageOwner::Paused(sandbox_id));
            if let Some(metadata) = self.store.get(&sandbox_id).await? {
                self.finalize_terminal_volumes(&metadata, false).await;
            }
            self.remove_sandbox_metadata(&sandbox_id).await?;
            return Err(OrchestratorError::SandboxNotFound(sandbox_id));
        };

        // Pause the sandbox and capture the paused state for resuming later.
        let paused_state_result = {
            let mut sandbox = handle.lock().await;
            sandbox.pause().await
        };

        // If pausing failed, attempt to put the sandbox back and return an error.
        let paused_state = match paused_state_result {
            Ok(s) => s,
            Err(err) => {
                warn!(error = ?err, "failed to pause sandbox");
                if err.is_terminal() {
                    // The runtime may have been mutated. Keep it unavailable
                    // until stop confirms its storage can be reclaimed.
                    self.stop_detached_sandbox(sandbox_id, handle).await;
                    self.discard_unrecoverable_sandbox(sandbox_id, false).await;
                } else if force {
                    // The guest kept running, so its volumes hold writes that
                    // no capture sealed.
                    self.stop_detached_sandbox(sandbox_id, handle).await;
                    self.discard_unrecoverable_sandbox(sandbox_id, true).await;
                } else {
                    self.image_cache
                        .unpin(RuntimeImageOwner::Paused(sandbox_id));
                    self.sandboxes.write().await.insert(sandbox_id, handle);
                    self.restore_proxy_route(sandbox_id, removed_proxy_route)
                        .await;
                    let _ = self
                        .store
                        .update_state_if_state(
                            &sandbox_id,
                            SandboxState::Running,
                            &[SandboxState::Pausing],
                        )
                        .await;
                }
                return Err(OrchestratorError::SandboxOperationFailed {
                    sandbox_id,
                    operation: SandboxOperation::Pause,
                    source: err.into(),
                });
            }
        };

        let persisted_metadata = {
            let mut metadata = self
                .store
                .get(&sandbox_id)
                .await?
                .ok_or(OrchestratorError::SandboxNotFound(sandbox_id))?;
            if self.renew_timeout_on_command_activity {
                Self::refresh_deadline_from_command_activity(
                    &mut metadata,
                    removed_proxy_route
                        .as_ref()
                        .and_then(ProxyRoute::last_command_activity),
                );
            }
            metadata.state = SandboxState::Paused;
            metadata.paused_state = Some(paused_state.clone());
            metadata.start_paused_retention(SystemTime::now());
            metadata
        };
        if let Err(err) = self
            .persister
            .persist_paused(&persisted_metadata, paused_state.as_ref())
            .await
        {
            warn!(error = ?err, "failed to persist paused sandbox state");
            let error = OrchestratorError::InternalError(format!(
                "failed to persist paused sandbox state: {err:#}"
            ));
            if force {
                self.stop_detached_sandbox(sandbox_id, handle).await;
                self.discard_unrecoverable_sandbox(sandbox_id, false).await;
                return Err(error);
            }
            // A failed write may still have installed the record. Clear it
            // before allowing the VM to mutate its captured storage again.
            let resume_result = match self.persister.delete_record(&sandbox_id).await {
                Ok(()) => {
                    let mut sandbox = handle.lock().await;
                    sandbox.resume().await
                }
                Err(error) => Err(anyhow::Error::from(error)),
            };
            if let Err(resume_err) = resume_result {
                warn!(error = ?resume_err, "failed to resume sandbox after pause failure");
                self.stop_detached_sandbox(sandbox_id, handle).await;
                self.discard_unrecoverable_sandbox(sandbox_id, false).await;
            } else {
                self.image_cache
                    .unpin(RuntimeImageOwner::Paused(sandbox_id));
                self.sandboxes.write().await.insert(sandbox_id, handle);
                self.restore_proxy_route(sandbox_id, removed_proxy_route)
                    .await;
                let _ = self
                    .store
                    .update_state_if_state(
                        &sandbox_id,
                        SandboxState::Running,
                        &[SandboxState::Pausing],
                    )
                    .await;
            }
            return Err(error);
        }
        let resources = persisted_metadata.resources;

        // Release the old devices before HTTP callers can resume the same storage.
        self.stop_detached_sandbox(sandbox_id, handle).await;
        self.store.update(persisted_metadata).await?;
        self.publish_sandbox_event(SandboxLifecycleEventType::Pause, sandbox_id, resources);
        info!("sandbox paused");

        Ok(())
    }

    /// Resumes a paused sandbox from its snapshot.
    ///
    /// If another `resume_sandbox` call is already in progress (`Resuming`
    /// state), this call waits for the ongoing resume to finish and then
    /// returns the actual outcome (either `Running` or an error) rather than
    /// duplicating the work. On success the sandbox is ready for use when this
    /// method returns.
    pub async fn resume_sandbox(
        self: &Arc<Self>,
        sandbox_id: SandboxId,
        timeout: NewTimeout,
    ) -> Result<SandboxMetadata> {
        let timer = SandboxStageTimer::new("resume");
        let this = Arc::clone(self);
        self.run_cancellation_safe("resume", sandbox_id, async move {
            timer
                .time("resume", this.resume_sandbox_inner(sandbox_id, timeout))
                .await
        })
        .await
    }

    #[tracing::instrument(
        name = "resume_sandbox",
        skip(self),
        fields(sandbox_id = %sandbox_id, timeout = ?timeout)
    )]
    async fn resume_sandbox_inner(
        self: Arc<Self>,
        sandbox_id: SandboxId,
        timeout: NewTimeout,
    ) -> Result<SandboxMetadata> {
        self.ensure_accepting_lifecycle_operations()?;

        info!("resuming sandbox");
        let metadata = self
            .store
            .get(&sandbox_id)
            .await?
            .ok_or(OrchestratorError::SandboxNotFound(sandbox_id))?;

        // If another resume is in progress, wait for it to complete and
        // re-evaluate the resulting stable state.
        if metadata.state == SandboxState::Resuming {
            return self.join_concurrent_resume(sandbox_id, timeout).await;
        }

        match metadata.state {
            SandboxState::Killing => {
                return Err(OrchestratorError::SandboxNotFound(sandbox_id));
            }
            SandboxState::Running => {
                // Already running — just update the timeout if requested and return.
                return self.maybe_update_running_timeout(sandbox_id, timeout).await;
            }
            SandboxState::Paused => {}
            state => {
                return Err(OrchestratorError::InvalidSandboxState { sandbox_id, state });
            }
        }

        let node_mode = ConfigManager::global_config().virtualization_mode;
        if metadata.virtualization_mode != node_mode {
            return Err(OrchestratorError::VirtualizationModeMismatch {
                resource: format!("paused sandbox {sandbox_id}"),
                resource_mode: metadata.virtualization_mode,
                node_mode,
            });
        }
        let paused_state = metadata.paused_state.as_ref().cloned().ok_or_else(|| {
            warn!("missing paused state while resuming");
            OrchestratorError::InternalError("missing paused state".to_string())
        })?;

        match self
            .store
            .update_state_if_state(&sandbox_id, SandboxState::Resuming, &[SandboxState::Paused])
            .await
        {
            Ok(_) => {}
            Err(StoreError::StateConflict { actual_state, .. }) => {
                return match actual_state {
                    SandboxState::Running => {
                        // Another task already completed the resume.
                        self.maybe_update_running_timeout(sandbox_id, timeout).await
                    }
                    SandboxState::Resuming => {
                        // A second concurrent resume snuck in between our state
                        // read and CAS.  Wait for it and return the outcome.
                        self.join_concurrent_resume(sandbox_id, timeout).await
                    }
                    SandboxState::Killing => {
                        info!("sandbox is being deleted while resuming");
                        Err(OrchestratorError::SandboxNotFound(sandbox_id))
                    }
                    _ => {
                        info!(state = ?actual_state, "cannot resume sandbox in current state");
                        Err(OrchestratorError::InvalidSandboxState {
                            sandbox_id,
                            state: actual_state,
                        })
                    }
                };
            }
            Err(err) => return Err(OrchestratorError::from(err)),
        }

        if let Err(err) = self.persister.mark_resuming(&sandbox_id).await {
            warn!(error = ?err, "failed to mark persisted sandbox record as resuming");
            let _ = self
                .store
                .update_state_if_state(&sandbox_id, SandboxState::Paused, &[SandboxState::Resuming])
                .await;
            return Err(OrchestratorError::InternalError(format!(
                "failed to mark persisted sandbox record as resuming: {err:#}"
            )));
        }

        let resumed = self
            .launch_sandbox(LaunchPlan::for_resume(
                sandbox_id,
                paused_state,
                timeout,
                metadata.resources,
                metadata
                    .secure
                    .then(|| self.access_tokens.generate(metadata.id)),
            ))
            .await;
        if let Ok(metadata) = resumed.as_ref() {
            self.publish_sandbox_event(
                SandboxLifecycleEventType::Resume,
                metadata.id,
                metadata.resources,
            );
        }
        resumed
    }

    /// Captures a snapshot of a running sandbox.
    pub async fn capture_snapshot(
        self: &Arc<Self>,
        sandbox_id: SandboxId,
        snapshot_id: crate::snapshot::SnapshotId,
        placement: crate::snapshot::SnapshotPlacement,
    ) -> Result<SnapshotCaptureResult> {
        let timer = SandboxStageTimer::new("snapshot");
        let this = Arc::clone(self);
        self.run_cancellation_safe("snapshot", sandbox_id, async move {
            timer
                .time(
                    "capture",
                    this.capture_snapshot_inner(sandbox_id, snapshot_id, placement),
                )
                .await
        })
        .await
    }

    async fn begin_snapshot_operation(&self, sandbox_id: SandboxId) -> Result<SandboxHandle> {
        self.ensure_accepting_lifecycle_operations()?;
        self.store
            .update_state_if_state(
                &sandbox_id,
                SandboxState::Snapshotting,
                &[SandboxState::Running],
            )
            .await
            .map_err(|error| match error {
                StoreError::StateConflict {
                    actual_state: SandboxState::Killing,
                    ..
                } => OrchestratorError::SandboxNotFound(sandbox_id),
                StoreError::StateConflict { actual_state, .. } => {
                    OrchestratorError::InvalidSandboxState {
                        sandbox_id,
                        state: actual_state,
                    }
                }
                error => OrchestratorError::from(error),
            })?;

        if let Some(handle) = self.sandboxes.read().await.get(&sandbox_id).cloned() {
            return Ok(handle);
        }
        warn!("sandbox handle not found while snapshotting, removing from store");
        self.detach_sandbox_handle_and_route(&sandbox_id).await;
        if let Some(metadata) = self.store.get(&sandbox_id).await? {
            self.finalize_terminal_volumes(&metadata, false).await;
        }
        self.remove_sandbox_metadata(&sandbox_id).await?;
        Err(OrchestratorError::SandboxNotFound(sandbox_id))
    }

    async fn fail_snapshot_operation<T>(
        &self,
        sandbox_id: SandboxId,
        handle: &SandboxHandle,
        error: SandboxCaptureError,
        operation: SandboxOperation,
    ) -> Result<T> {
        warn!(?error, ?operation, "sandbox snapshot operation failed");
        if error.is_terminal() {
            self.detach_sandbox_handle_and_route(&sandbox_id).await;
            self.stop_detached_sandbox(sandbox_id, Arc::clone(handle))
                .await;
            self.discard_unrecoverable_sandbox(sandbox_id, false).await;
        } else {
            let _ = self
                .store
                .update_state_if_state(
                    &sandbox_id,
                    SandboxState::Running,
                    &[SandboxState::Snapshotting],
                )
                .await;
        }
        Err(OrchestratorError::SandboxOperationFailed {
            sandbox_id,
            operation,
            source: error.into(),
        })
    }

    async fn finish_snapshot_operation(&self, sandbox_id: SandboxId) -> Result<()> {
        self.store
            .update_state_if_state(
                &sandbox_id,
                SandboxState::Running,
                &[SandboxState::Snapshotting],
            )
            .await?;
        Ok(())
    }

    #[tracing::instrument(
        name = "capture_snapshot",
        skip(self),
        fields(sandbox_id = %sandbox_id)
    )]
    async fn capture_snapshot_inner(
        self: Arc<Self>,
        sandbox_id: SandboxId,
        snapshot_id: crate::snapshot::SnapshotId,
        placement: crate::snapshot::SnapshotPlacement,
    ) -> Result<SnapshotCaptureResult> {
        info!("capturing sandbox snapshot");
        let handle = self.begin_snapshot_operation(sandbox_id).await?;
        let result = {
            let mut sandbox = handle.lock().await;
            sandbox.snapshot(snapshot_id, placement).await
        };
        let captured_snapshot = match result {
            Ok(captured_snapshot) => captured_snapshot,
            Err(error) => {
                return self
                    .fail_snapshot_operation(sandbox_id, &handle, error, SandboxOperation::Snapshot)
                    .await;
            }
        };

        // Pin the source snapshot before returning to Running so a concurrent
        // delete cannot release backing layers before publish finishes.
        let mut captured_snapshot = captured_snapshot;
        if let Some(pinner) = self.snapshot_pinner.as_ref() {
            if let Some(id) = self
                .store
                .get(&sandbox_id)
                .await?
                .and_then(|meta| SnapshotId::parse(&meta.snapshot_id).ok())
            {
                if pinner.pin(&id).await.is_ok() {
                    captured_snapshot = captured_snapshot.with_unpin(Arc::clone(pinner), id);
                }
            }
        }

        self.finish_snapshot_operation(sandbox_id).await?;
        let metadata = match self.store.get(&sandbox_id).await? {
            Some(metadata) => metadata,
            None => {
                warn!("sandbox disappeared after snapshotting");
                return Err(OrchestratorError::SandboxNotFound(sandbox_id));
            }
        };

        info!("snapshot captured");
        Ok(SnapshotCaptureResult {
            metadata,
            captured_snapshot,
        })
    }

    pub async fn replace_sandbox_network_policy(
        self: &Arc<Self>,
        sandbox_id: SandboxId,
        network_policy: SandboxNetworkPolicy,
    ) -> Result<()> {
        let timer = SandboxStageTimer::new("update_network");
        let this = Arc::clone(self);
        self.run_cancellation_safe("update_network", sandbox_id, async move {
            timer
                .time(
                    "update_network",
                    this.replace_sandbox_network_policy_inner(sandbox_id, network_policy),
                )
                .await
        })
        .await
    }

    #[tracing::instrument(
        name = "replace_sandbox_network_policy",
        skip(self, network_policy),
        fields(sandbox_id = %sandbox_id))
    ]
    async fn replace_sandbox_network_policy_inner(
        &self,
        sandbox_id: SandboxId,
        mut network_policy: SandboxNetworkPolicy,
    ) -> Result<()> {
        let metadata = self
            .store
            .get(&sandbox_id)
            .await?
            .ok_or(OrchestratorError::SandboxNotFound(sandbox_id))?;
        if metadata.state != SandboxState::Running {
            return Err(OrchestratorError::InvalidSandboxState {
                sandbox_id,
                state: metadata.state,
            });
        }
        network_policy.allow_public_traffic = metadata.network_policy.allow_public_traffic;

        let sandbox = {
            let sandboxes = self.sandboxes.read().await;
            sandboxes.get(&sandbox_id).cloned()
        }
        .ok_or_else(|| OrchestratorError::SandboxOperationConflict {
            sandbox_id,
            operation: SandboxOperation::UpdateNetwork,
        })?;

        let runtime_policy = network_policy.runtime_policy();

        let update_result = {
            let mut sandbox = sandbox.lock().await;
            sandbox.update_network_policy(runtime_policy).await
        };
        update_result.map_err(|source| OrchestratorError::SandboxOperationFailed {
            sandbox_id,
            operation: SandboxOperation::UpdateNetwork,
            source,
        })?;

        self.store
            .update_if_state(&sandbox_id, &[SandboxState::Running], |metadata| {
                metadata.network_policy = network_policy;
            })
            .await?;

        Ok(())
    }

    /// VNC socket of a running sandbox's graphical console; `None` when its
    /// backend exports none.
    pub async fn vnc_socket(&self, sandbox_id: SandboxId) -> Result<Option<std::path::PathBuf>> {
        let metadata = self
            .store
            .get(&sandbox_id)
            .await?
            .ok_or(OrchestratorError::SandboxNotFound(sandbox_id))?;
        let not_running = OrchestratorError::InvalidSandboxState {
            sandbox_id,
            state: metadata.state,
        };
        if metadata.state != SandboxState::Running || metadata.template_builder {
            return Err(not_running);
        }
        let sandbox = self
            .sandboxes
            .read()
            .await
            .get(&sandbox_id)
            .cloned()
            .ok_or(not_running)?;
        let socket = sandbox.lock().await.vnc_socket();
        Ok(socket)
    }

    /// Patch the custom extension params of a running sandbox.
    ///
    /// The patch document is passed through verbatim to the custom
    /// extension's patch-params hook, which returns the updated full params.
    /// On hook failure the sandbox keeps its previous params and the
    /// metadata store is left untouched. Returns the new full params (`None`
    /// means empty params).
    pub async fn patch_sandbox_custom_extension_params(
        self: &Arc<Self>,
        sandbox_id: SandboxId,
        patch: serde_json::Map<String, serde_json::Value>,
    ) -> Result<Option<CustomExtensionParams>> {
        let timer = SandboxStageTimer::new("patch_custom_extension_params");
        let this = Arc::clone(self);
        self.run_cancellation_safe("patch_custom_extension_params", sandbox_id, async move {
            timer
                .time(
                    "patch_custom_extension_params",
                    this.patch_sandbox_custom_extension_params_inner(sandbox_id, patch),
                )
                .await
        })
        .await
    }

    #[tracing::instrument(
        name = "patch_sandbox_custom_extension_params",
        skip(self, patch),
        fields(sandbox_id = %sandbox_id))
    ]
    async fn patch_sandbox_custom_extension_params_inner(
        &self,
        sandbox_id: SandboxId,
        patch: serde_json::Map<String, serde_json::Value>,
    ) -> Result<Option<CustomExtensionParams>> {
        let metadata = self
            .store
            .get(&sandbox_id)
            .await?
            .ok_or(OrchestratorError::SandboxNotFound(sandbox_id))?;
        if metadata.state != SandboxState::Running {
            return Err(OrchestratorError::InvalidSandboxState {
                sandbox_id,
                state: metadata.state,
            });
        }

        let sandbox = {
            let sandboxes = self.sandboxes.read().await;
            sandboxes.get(&sandbox_id).cloned()
        }
        .ok_or_else(|| OrchestratorError::SandboxOperationConflict {
            sandbox_id,
            operation: SandboxOperation::PatchCustomExtensionParams,
        })?;

        // Invoke the extension's patch-params hook here (the backend only
        // stores the approved value). The sandbox lock is not held during
        // the hook call so pause/stop are not blocked on extension latency.
        let client = CustomExtensionClient::global().ok_or_else(|| {
            OrchestratorError::SandboxOperationFailed {
                sandbox_id,
                operation: SandboxOperation::PatchCustomExtensionParams,
                source: anyhow::anyhow!(
                    "custom extension is not configured ([custom_extension].url is unset)"
                ),
            }
        })?;
        let new_params = client
            .hook_patch_params(
                sandbox_id,
                metadata.team_id,
                patch,
                metadata.user_metadata.as_ref(),
            )
            .await
            .map_err(|source| OrchestratorError::SandboxOperationFailed {
                sandbox_id,
                operation: SandboxOperation::PatchCustomExtensionParams,
                source,
            })?;

        {
            let mut sandbox = sandbox.lock().await;
            sandbox.update_custom_extension_params(new_params.clone());
        }

        // NOTE: a concurrent pause may have transitioned the sandbox since the entry check,
        // so this may fail. But it's acceptable since extension state should be transient like network policy
        self.store
            .update_if_state(&sandbox_id, &[SandboxState::Running], |metadata| {
                metadata.custom_extension_params = new_params.clone();
            })
            .await
            .map_err(|err| match err {
                // Lost a race against a concurrent state transition (e.g.
                // pause): report it as a conflict instead of a 500.
                StoreError::StateConflict {
                    sandbox_id,
                    actual_state,
                    ..
                } => OrchestratorError::InvalidSandboxState {
                    sandbox_id,
                    state: actual_state,
                },
                other => OrchestratorError::from(other),
            })?;

        Ok(new_params)
    }

    /// Returns the current orchestrator metrics snapshot.
    ///
    /// Counter fields are read atomically; resource fields are aggregated by
    /// scanning the metadata store, so the returned snapshot is always
    /// consistent with the orchestrator's current set of sandboxes.
    pub async fn metrics_snapshot(&self) -> Result<OrchestratorMetrics> {
        let mut metrics = OrchestratorMetrics::default();
        self.store
            .list_with_callback(|metadata| {
                aggregate_resource_metrics(
                    &mut metrics,
                    SandboxContribution::new(metadata.state, metadata.resources),
                );
            })
            .await?;
        metrics.create_successes = self.counters.create_successes();
        metrics.create_fails = self.counters.create_fails();
        Ok(metrics)
    }

    pub fn subscribe_sandbox_events(&self) -> broadcast::Receiver<SandboxLifecycleEvent> {
        self.sandbox_event_tx.subscribe()
    }

    fn publish_sandbox_event(
        &self,
        event_type: SandboxLifecycleEventType,
        sandbox_id: SandboxId,
        resources: SandboxResources,
    ) {
        let event = SandboxLifecycleEvent {
            event_type,
            sandbox_id,
            resources,
        };
        let _ = self.sandbox_event_tx.send(event);
    }

    /// Waits for `sandbox_id` to leave `transitional_state`, then returns the
    /// resulting metadata. Returns `SandboxNotFound` if the sandbox is removed
    /// while waiting, or `InvalidSandboxState` if the sandbox is still in the
    /// transitional state after the [`WAIT_TRANSITION_TIMEOUT`] elapses.
    async fn wait_for_transition(
        &self,
        sandbox_id: SandboxId,
        transitional_state: SandboxState,
    ) -> Result<SandboxMetadata> {
        let states = [transitional_state];
        let wait = self.store.wait_while_in_states(&sandbox_id, &states);
        let result = tokio::time::timeout(WAIT_TRANSITION_TIMEOUT, wait).await;
        match result {
            Ok(Ok(Some(m))) => Ok(m),
            Ok(Ok(None)) => Err(OrchestratorError::SandboxNotFound(sandbox_id)),
            Ok(Err(e)) => Err(OrchestratorError::from(e)),
            Err(_elapsed) => {
                warn!(
                    sandbox_id = %sandbox_id,
                    state = ?transitional_state,
                    "timed out waiting for sandbox to leave transitional state"
                );
                Err(OrchestratorError::InvalidSandboxState {
                    sandbox_id,
                    state: transitional_state,
                })
            }
        }
    }

    /// Applies `timeout` to `metadata` and persists the change if the sandbox
    /// is still `Running`. Returns the updated metadata. If `timeout` is `None`,
    /// the timeout will be cleared, which indicates no expiration.
    async fn maybe_update_running_timeout(
        &self,
        sandbox_id: SandboxId,
        timeout: NewTimeout,
    ) -> Result<SandboxMetadata> {
        let update_result = self
            .store
            .update_if_state(&sandbox_id, &[SandboxState::Running], |metadata| {
                metadata.update_timeout(timeout);
            })
            .await
            .map_err(|err| match err {
                StoreError::StateConflict { actual_state, .. } => {
                    info!(state = ?actual_state, "cannot update timeout for sandbox in current state");
                    OrchestratorError::InvalidSandboxState {
                        sandbox_id,
                        state: actual_state,
                    }
                }
                other => OrchestratorError::from(other),
            })?;
        Ok(update_result.current)
    }

    /// Joins a concurrent pause already in progress for the same sandbox.
    /// Waits for the `Pausing` state to resolve and maps the final state to
    /// the appropriate `Ok(())` / `Err(...)` result.
    async fn join_concurrent_pause(&self, sandbox_id: SandboxId) -> Result<()> {
        debug!("concurrent pause in progress, waiting for completion");
        let m = self
            .wait_for_transition(sandbox_id, SandboxState::Pausing)
            .await?;
        match m.state {
            SandboxState::Paused => {
                debug!("concurrent pause succeeded");
                Ok(())
            }
            SandboxState::Running => {
                info!("concurrent pause failed; sandbox returned to running state");
                Err(OrchestratorError::InvalidSandboxState {
                    sandbox_id,
                    state: SandboxState::Running,
                })
            }
            SandboxState::Killing => {
                info!("sandbox is being deleted after concurrent pause attempt");
                Err(OrchestratorError::SandboxNotFound(sandbox_id))
            }
            other => {
                info!(state = ?other, "unexpected state after waiting for concurrent pause");
                Err(OrchestratorError::InvalidSandboxState {
                    sandbox_id,
                    state: other,
                })
            }
        }
    }

    /// Joins a concurrent resume already in progress for the same sandbox.
    /// Waits for the `Resuming` state to resolve, then applies `timeout` if
    /// the sandbox reached `Running`, and returns the final metadata.
    async fn join_concurrent_resume(
        &self,
        sandbox_id: SandboxId,
        timeout: NewTimeout,
    ) -> Result<SandboxMetadata> {
        debug!("concurrent resume in progress, waiting for completion");
        let m = self
            .wait_for_transition(sandbox_id, SandboxState::Resuming)
            .await?;
        match m.state {
            SandboxState::Running => self.maybe_update_running_timeout(sandbox_id, timeout).await,
            SandboxState::Paused => {
                info!("concurrent resume failed; sandbox returned to paused state");
                Err(OrchestratorError::InvalidSandboxState {
                    sandbox_id,
                    state: SandboxState::Paused,
                })
            }
            SandboxState::Killing => {
                info!("sandbox is being deleted while resuming");
                Err(OrchestratorError::SandboxNotFound(sandbox_id))
            }
            state => {
                info!(state = ?state, "unexpected state after waiting for concurrent resume");
                Err(OrchestratorError::InvalidSandboxState { sandbox_id, state })
            }
        }
    }

    /// Automatically pauses or stops sandboxes whose timeout has expired.
    async fn evict_expired_sandboxes(self: &Arc<Self>) -> Result<Vec<SandboxId>> {
        if self.is_shutting_down() {
            debug!("skipping auto-evict because orchestrator is shutting down");
            return Ok(Vec::new());
        }

        let eviction_cutoff = SystemTime::now();
        let expired = self.store.list_expired(eviction_cutoff).await?;
        let mut evicted_ids = Vec::new();

        for metadata in expired {
            let claimed_state = match (metadata.state, metadata.timeout_action) {
                (SandboxState::Running, SandboxTimeoutAction::Pause) => SandboxState::Pausing,
                (SandboxState::Running, SandboxTimeoutAction::Delete)
                | (SandboxState::Paused, _) => SandboxState::Killing,
                _ => continue,
            };
            // Use the same operation lock as explicit deletion before claiming Killing.
            let deletion = self.deletion_progress(metadata.id).await;
            let mut progress = deletion.lock_owned().await;
            let result = match self
                .claim_expired_sandbox(metadata.id, eviction_cutoff, metadata.state, claimed_state)
                .await
            {
                Ok(true) => {
                    let this = Arc::clone(self);
                    let sandbox_id = metadata.id;
                    let action = metadata.timeout_action;
                    let previous_state = metadata.state;
                    let eviction = self.run_cancellation_safe("auto_evict", sandbox_id, async move {
                        let result = match claimed_state {
                            SandboxState::Pausing => {
                                this.pause_sandbox_impl(sandbox_id, false).await
                            }
                            _ => {
                                this.delete_sandbox_impl(
                                    sandbox_id,
                                    previous_state,
                                    &mut progress,
                                    false,
                                )
                                .await
                            }
                        };
                        if let Err(err) = &result {
                            warn!(%sandbox_id, ?action, ?claimed_state, error = ?err, "failed to auto-evict expired sandbox");
                        }
                        Ok(result.is_ok())
                    });
                    // Only the scanner stops waiting; the claimed operation retains its resources.
                    match tokio::time::timeout(WAIT_TRANSITION_TIMEOUT, eviction).await {
                        Ok(result) => result,
                        Err(_) => {
                            warn!(%sandbox_id, ?action, ?claimed_state, "auto-eviction still running; continuing scan");
                            Ok(false)
                        }
                    }
                }
                Ok(false) => Ok(false),
                Err(err) => Err(err),
            };
            match result {
                Ok(true) => evicted_ids.push(metadata.id),
                Ok(false) => continue,
                Err(err) => warn!(
                    sandbox_id = %metadata.id,
                    action = ?metadata.timeout_action,
                    error = ?err,
                    "failed to auto-evict expired sandbox"
                ),
            }
        }

        Ok(evicted_ids)
    }

    /// Starts a background task that periodically evicts expired sandboxes.
    /// The eviction policy is defined by the sandbox's [`timeout_action`](SandboxMetadata::timeout_action).
    fn start_auto_evict_task(
        this: Arc<Self>,
        evict_interval: Duration,
        mut shutdown_rx: watch::Receiver<bool>,
    ) {
        let Ok(runtime_handle) = tokio::runtime::Handle::try_current() else {
            warn!("auto-evict task not started: no Tokio runtime available");
            return;
        };

        let this = Arc::downgrade(&this);
        runtime_handle.spawn(async move {
            let mut ticker = tokio::time::interval(evict_interval);
            ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
            debug!("auto-evict task started with interval {:?}", evict_interval);

            loop {
                tokio::select! {
                    changed = shutdown_rx.changed() => {
                        // A dropped orchestrator closes the channel: `changed()` then fails at once on every call.
                        if changed.is_err() || *shutdown_rx.borrow() {
                            debug!("auto-evict task stopping because orchestrator is shutting down");
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        let Some(this) = this.upgrade() else {
                            debug!("auto-evict task stopping because orchestrator was dropped");
                            break;
                        };
                        if let Err(err) = this.evict_expired_sandboxes().await {
                            warn!("auto-evict task failed: {err}");
                        }
                    }
                }
            }
        });
    }

    /// Starts a background task that periodically runs local image maintenance
    /// (capacity eviction + fail-closed GC) over the current running set.
    fn start_local_image_maintenance_task(
        this: Arc<Self>,
        interval: Duration,
        mut shutdown_rx: watch::Receiver<bool>,
    ) {
        let Ok(runtime_handle) = tokio::runtime::Handle::try_current() else {
            warn!("local image maintenance task not started: no Tokio runtime available");
            return;
        };

        let this = Arc::downgrade(&this);
        runtime_handle.spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
            info!(interval = ?interval, "local image maintenance task started");

            loop {
                tokio::select! {
                    changed = shutdown_rx.changed() => {
                        // A dropped orchestrator closes the channel: `changed()` then fails at once on every call.
                        if changed.is_err() || *shutdown_rx.borrow() {
                            debug!("local image maintenance task stopping because orchestrator is shutting down");
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        let Some(this) = this.upgrade() else {
                            debug!("local image maintenance task stopping because orchestrator was dropped");
                            break;
                        };

                        if let Err(err) = this.image_cache.maintain().await {
                            warn!("local image maintenance pass failed: {err:#}");
                        }
                    }
                }
            }
        });
    }

    #[tracing::instrument(skip(self, plan))]
    async fn launch_sandbox(self: &Arc<Self>, plan: LaunchPlan) -> Result<SandboxMetadata> {
        if let Err(error) = self.ensure_accepting_lifecycle_operations() {
            if matches!(&plan, LaunchPlan::Resume(_)) {
                self.finalize_failed_launch_metadata(&plan, plan.transitional_state(), false)
                    .await;
            }
            return Err(error);
        }

        let sandbox_id = plan.sandbox_id();
        let transitional_state = plan.transitional_state();

        // Build and start the sandbox first, before making any state changes, so that we don't
        // have to roll back any persisted state if the build fails.
        // Meanwhile, the start process can be overlapped with the initial state persistence.
        let storage_root = match self.persister.prepare_runtime_root(&sandbox_id).await {
            Ok(root) => root,
            Err(error) => {
                self.finalize_failed_launch_metadata(&plan, transitional_state, false)
                    .await;
                return Err(error.into());
            }
        };
        let mut sandbox = match self.build_sandbox(&plan, &storage_root) {
            Ok(sandbox) => sandbox,
            Err(err) => {
                self.finalize_failed_launch_metadata(&plan, transitional_state, false)
                    .await;
                return Err(err);
            }
        };

        // Protect artifacts before the backend opens them.
        let startup_artifacts = sandbox.startup_artifacts();
        if let Err(err) = self
            .protect_image_refs(
                RuntimeImageOwner::Starting(sandbox_id),
                startup_artifacts,
                "starting sandbox",
            )
            .await
        {
            warn!(error = %format_args!("{err:#}"), "failed to protect starting runtime artifacts");
            self.finalize_failed_launch_metadata(&plan, transitional_state, false)
                .await;
            return Err(err);
        }
        if let Err(source) = sandbox.start_nowait().await {
            warn!(error = %format_args!("{source:#}"), "failed to start sandbox");
            let consumed = sandbox.consumed_paused_state();
            sandbox.stop().await.unwrap_or_else(|error| {
                storage_util::fatal_exit(&format!("failed launch teardown: {error:#}"))
            });
            self.finalize_failed_launch_metadata(&plan, transitional_state, consumed)
                .await;
            return Err(OrchestratorError::SandboxOperationFailed {
                sandbox_id,
                operation: SandboxOperation::Start,
                source,
            });
        }
        debug!("sandbox start requested");

        // If the orchestrator started shutting down, stop here before we persist any state.
        if self.is_shutting_down() {
            info!("orchestrator started shutting down just after starting the sandbox");
            sandbox.stop().await.unwrap_or_else(|error| {
                storage_util::fatal_exit(&format!("failed launch teardown: {error:#}"))
            });
            self.finalize_failed_launch_metadata(&plan, transitional_state, true)
                .await;
            return Err(OrchestratorError::ShuttingDown);
        }

        let runtime_info = sandbox.runtime_info();
        let runtime_artifacts = runtime_info.runtime_artifacts.clone();
        let runtime_resources = resources_with_runtime_info(plan.resources(), runtime_info);
        let transitional_metadata = plan.transitional_metadata().map(|metadata| {
            let mut metadata = metadata.clone();
            metadata.resources = runtime_resources;
            metadata
        });

        // Store the sandbox handle in memory after pinning its materialized runtime artifacts.
        let handle = Arc::new(Mutex::new(sandbox));
        if let Err(err) = self
            .protect_image_refs(
                Self::running_image_owner(&handle),
                runtime_artifacts,
                "running sandbox",
            )
            .await
        {
            warn!(error = %format_args!("{err:#}"), "failed to protect running runtime artifacts");
            self.stop_detached_sandbox(sandbox_id, handle).await;
            self.finalize_failed_launch_metadata(&plan, transitional_state, true)
                .await;
            return Err(err);
        }
        self.sandboxes
            .write()
            .await
            .insert(sandbox_id, handle.clone());

        self.image_cache
            .unpin(RuntimeImageOwner::Starting(sandbox_id));

        // Persist the sandbox metadata if needed (during creation).
        if let Some(metadata) = transitional_metadata.as_ref() {
            if let Err(err) = self.add_sandbox_metadata(metadata.clone()).await {
                warn!(error = %format_args!("{err:#}"), "failed to persist sandbox metadata; cleaning up");
                self.cleanup_failed_launch(&plan, handle, FailedLaunchStage::Registered)
                    .await;
                return Err(OrchestratorError::from(err));
            }
        }

        // Check for shutdown again before we wait for the sandbox to become ready.
        if self.is_shutting_down() {
            info!("orchestrator started shutting down before sandbox became ready");
            self.cleanup_failed_launch(&plan, handle, FailedLaunchStage::TransitionalPersisted)
                .await;
            return Err(OrchestratorError::ShuttingDown);
        }

        // Wait for the sandbox to be ready
        let wait_result = {
            let sandbox = handle.lock().await;
            sandbox.wait_for_ready().await
        };
        if let Err(source) = wait_result {
            warn!(error = %format_args!("{source:#}"), "sandbox failed to become ready");
            self.cleanup_failed_launch(&plan, handle, FailedLaunchStage::TransitionalPersisted)
                .await;
            return Err(OrchestratorError::SandboxOperationFailed {
                sandbox_id,
                operation: SandboxOperation::WaitReady,
                source,
            });
        }

        // Check for shutdown again before we persist the final state and publish the proxy route.
        if self.is_shutting_down() {
            info!("orchestrator started shutting down while sandbox was becoming ready");
            self.cleanup_failed_launch(&plan, handle, FailedLaunchStage::TransitionalPersisted)
                .await;
            return Err(OrchestratorError::ShuttingDown);
        }

        let proxy_target = {
            let sandbox = handle.lock().await;
            match Self::proxy_target_from_sandbox(sandbox.as_ref()) {
                Ok(proxy_target) => proxy_target,
                Err(err) => {
                    warn!(error = %format_args!("{err:#}"), "sandbox became ready without a proxy target; rolling back launch");
                    drop(sandbox);
                    self.cleanup_failed_launch(
                        &plan,
                        handle,
                        FailedLaunchStage::TransitionalPersisted,
                    )
                    .await;
                    return Err(err);
                }
            }
        };

        let launch_timeout = plan.timeout();
        let is_resume = matches!(plan, LaunchPlan::Resume(_));
        if is_resume {
            if let Err(err) = self.persister.delete_record(&sandbox_id).await {
                warn!(error = %format_args!("{err:#}"), "failed to delete persisted sandbox paused state after resume");
            }
            // The running pin is installed; release the paused pin before a
            // subsequent pause can install a new one for this sandbox id.
            self.image_cache
                .unpin(RuntimeImageOwner::Paused(sandbox_id));
        }
        let final_metadata = match self
            .store
            .update_if_state(
                &sandbox_id,
                std::slice::from_ref(&transitional_state),
                move |metadata| {
                    metadata.resources = runtime_resources;
                    metadata.state = SandboxState::Running;
                    metadata.paused_retention_deadline = None;
                    if is_resume {
                        metadata.paused_state = None;
                    }
                    metadata.update_timeout(launch_timeout);
                },
            )
            .await
        {
            Ok(update) => update.current,
            Err(err) => {
                warn!(error = %format_args!("{err:#}"), "failed to persist final sandbox metadata after launch");
                self.cleanup_failed_launch(&plan, handle, FailedLaunchStage::TransitionalPersisted)
                    .await;
                return Err(OrchestratorError::from(err));
            }
        };

        if !self
            .upsert_proxy_route_if_current_handle(sandbox_id, &handle, proxy_target)
            .await
        {
            debug!("skipping runtime proxy route publication because sandbox handle is stale");
        }

        info!(
            cpu = runtime_resources.cpu_count,
            memory_mib = runtime_resources.memory_mib,
            disk_mib = runtime_resources.disk_size_mib,
            "sandbox launch completed"
        );
        Ok(final_metadata)
    }

    fn build_sandbox(
        &self,
        plan: &LaunchPlan,
        storage_root: &std::path::Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        let build_result = match plan {
            LaunchPlan::Create(plan) => match &plan.source {
                CreateLaunchSource::Snapshot { snapshot } => self.factory.build_from_snapshot(
                    snapshot,
                    plan.launch_config.clone(),
                    storage_root,
                ),
                CreateLaunchSource::Fresh { build_spec } => self.factory.build(
                    (**build_spec).clone(),
                    plan.launch_config.clone(),
                    storage_root,
                ),
            },
            LaunchPlan::Resume(plan) => self.factory.build_from_paused_state(
                plan.sandbox_id,
                plan.paused_state.as_ref(),
                plan.envd_access_token.clone(),
                storage_root,
            ),
        };
        build_result.map_err(|source| {
            warn!(error = %format_args!("{source:#}"), "failed to build sandbox");
            OrchestratorError::SandboxOperationFailed {
                sandbox_id: plan.sandbox_id(),
                operation: SandboxOperation::Build,
                source,
            }
        })
    }

    async fn cleanup_failed_launch(
        &self,
        plan: &LaunchPlan,
        handle: SandboxHandle,
        stage: FailedLaunchStage,
    ) {
        let should_rollback_shared_state = self
            .detach_launch_runtime_if_current(&plan.sandbox_id(), &handle)
            .await;

        if !should_rollback_shared_state {
            self.stop_detached_sandbox(plan.sandbox_id(), handle).await;
            return;
        }

        self.stop_detached_sandbox(plan.sandbox_id(), handle).await;
        if stage == FailedLaunchStage::TransitionalPersisted {
            self.finalize_failed_launch_metadata(plan, plan.transitional_state(), true)
                .await;
        }
    }

    async fn stop_detached_sandbox(&self, sandbox_id: SandboxId, handle: SandboxHandle) {
        let owner = Self::running_image_owner(&handle);
        let (stop_result, teardown_task) = handle.lock().await.stop_detached().await;
        self.track_teardown_task(teardown_task).await;
        stop_result.unwrap_or_else(|error| {
            storage_util::fatal_exit(&format!("sandbox {sandbox_id} stop failed: {error:#}"))
        });
        self.image_cache.unpin(owner);
    }

    async fn track_teardown_task(&self, task: Option<tokio::task::JoinHandle<()>>) {
        let Some(task) = task else {
            return;
        };
        let mut teardowns = self.background_teardowns.lock().await;
        teardowns.retain(|handle| !handle.is_finished());
        teardowns.push(task);
    }

    async fn drain_background_teardowns(&self) {
        loop {
            let batch = std::mem::take(&mut *self.background_teardowns.lock().await);
            if batch.is_empty() {
                break;
            }
            for handle in batch {
                if let Err(error) = handle.await {
                    warn!(
                        ?error,
                        "background sandbox teardown task failed during shutdown"
                    );
                }
            }
        }
    }

    async fn finalize_failed_launch_metadata(
        &self,
        plan: &LaunchPlan,
        expected_state: SandboxState,
        backend_start_attempted: bool,
    ) {
        self.image_cache
            .unpin(RuntimeImageOwner::Starting(plan.sandbox_id()));
        match plan {
            LaunchPlan::Create(_) => {
                if let Err(error) = self
                    .persister
                    .delete_record_and_artifacts(&plan.sandbox_id())
                    .await
                {
                    warn!(%error, "failed to reclaim aborted sandbox storage");
                }
                if let Err(err) = self.remove_sandbox_metadata(&plan.sandbox_id()).await {
                    warn!(error = %format_args!("{err:#}"), "failed to remove sandbox metadata during launch rollback");
                }
            }
            LaunchPlan::Resume(resume) => {
                if backend_start_attempted {
                    self.discard_unrecoverable_sandbox(plan.sandbox_id(), false)
                        .await;
                    return;
                }
                if let Err(err) = self.persister.rollback_resuming(&plan.sandbox_id()).await {
                    warn!(error = %format_args!("{err:#}"), "failed to restore persisted sandbox record lifecycle during launch rollback; keeping sandbox Resuming");
                    return;
                }
                let paused_state = Arc::clone(&resume.paused_state);
                if let Err(err) = self
                    .store
                    .update_if_state(
                        &plan.sandbox_id(),
                        std::slice::from_ref(&expected_state),
                        move |metadata| {
                            metadata.state = SandboxState::Paused;
                            metadata.paused_state = Some(paused_state);
                        },
                    )
                    .await
                {
                    warn!(error = %format_args!("{err:#}"), "failed to restore sandbox metadata during launch rollback");
                }
            }
        }
    }

    /// `fail_volumes` marks the sandbox's volumes failed instead of publishing
    /// them. Pass it when the guest wrote to them after their last capture.
    async fn discard_unrecoverable_sandbox(&self, sandbox_id: SandboxId, fail_volumes: bool) {
        if let Ok(Some(metadata)) = self.store.get(&sandbox_id).await {
            self.finalize_terminal_volumes(&metadata, fail_volumes)
                .await;
        }
        self.image_cache
            .unpin(RuntimeImageOwner::Paused(sandbox_id));
        if let Err(err) = self
            .persister
            .delete_record_and_artifacts(&sandbox_id)
            .await
        {
            warn!(
                error = %format_args!("{err:#}"),
                "failed to delete paused state while discarding unrecoverable sandbox"
            );
        }
        if let Err(err) = self.remove_sandbox_metadata(&sandbox_id).await {
            warn!(
                error = %format_args!("{err:#}"),
                "failed to remove metadata while discarding unrecoverable sandbox"
            );
        }
    }

    async fn detach_launch_runtime_if_current(
        &self,
        sandbox_id: &SandboxId,
        handle: &SandboxHandle,
    ) -> bool {
        let mut sandboxes = self.sandboxes.write().await;
        let Some(current_handle) = sandboxes.get(sandbox_id) else {
            return true;
        };

        if !Arc::ptr_eq(current_handle, handle) {
            warn!(
                "sandbox handle was replaced during failed launch cleanup; skipping shared state rollback"
            );
            return false;
        }

        sandboxes.remove(sandbox_id);

        drop(sandboxes);
        true
    }

    fn proxy_target_from_sandbox(sandbox: &dyn SandboxBackend) -> Result<ProxyTarget> {
        sandbox
            .host_interaction_ip()
            .map(ProxyTarget::new)
            .ok_or_else(|| {
                warn!("sandbox started without an interaction IP");
                OrchestratorError::InternalError(
                    "sandbox missing host interaction IP after start".to_string(),
                )
            })
    }

    async fn upsert_proxy_route(&self, sandbox_id: SandboxId, target: ProxyTarget) {
        let version = self
            .next_proxy_route_version
            .fetch_add(1, Ordering::Relaxed);
        let route = self
            .proxy_routes
            .write()
            .await
            .upsert(sandbox_id, target, version);
        debug!(
            version = route.version(),
            updated_at = ?route.updated_at(),
            host_interaction_ip = %route.target().ip,
            "updated runtime proxy route"
        );
    }

    async fn upsert_proxy_route_if_current_handle(
        &self,
        sandbox_id: SandboxId,
        handle: &SandboxHandle,
        target: ProxyTarget,
    ) -> bool {
        // Keep the lock order aligned with detach_sandbox_handle_and_route:
        // sandboxes first, then proxy_routes.
        let sandboxes = self.sandboxes.write().await;
        let Some(current_handle) = sandboxes.get(&sandbox_id) else {
            return false;
        };

        if !Arc::ptr_eq(current_handle, handle) {
            return false;
        }

        let version = self
            .next_proxy_route_version
            .fetch_add(1, Ordering::Relaxed);
        let route = self
            .proxy_routes
            .write()
            .await
            .upsert(sandbox_id, target, version);
        drop(sandboxes);

        debug!(
            version = route.version(),
            updated_at = ?route.updated_at(),
            host_interaction_ip = %route.target().ip,
            "updated runtime proxy route"
        );
        true
    }

    async fn upsert_proxy_route_with_activity(
        &self,
        sandbox_id: SandboxId,
        target: ProxyTarget,
        activity_tracker: Arc<AtomicU64>,
    ) {
        let version = self
            .next_proxy_route_version
            .fetch_add(1, Ordering::Relaxed);
        let route = self.proxy_routes.write().await.upsert_with_activity(
            sandbox_id,
            target,
            version,
            activity_tracker,
        );
        debug!(
            version = route.version(),
            updated_at = ?route.updated_at(),
            host_interaction_ip = %route.target().ip,
            "updated runtime proxy route"
        );
    }

    async fn restore_proxy_route(&self, sandbox_id: SandboxId, route: Option<ProxyRoute>) {
        let Some(route) = route else {
            return;
        };
        self.upsert_proxy_route_with_activity(
            sandbox_id,
            route.target().clone(),
            route.command_activity_tracker(),
        )
        .await;
    }

    async fn detach_sandbox_handle_and_route(
        &self,
        sandbox_id: &SandboxId,
    ) -> (Option<SandboxHandle>, Option<ProxyRoute>) {
        // Keep the lock order aligned with upsert_proxy_route_if_current_handle:
        // sandboxes first, then proxy_routes.
        let mut sandboxes = self.sandboxes.write().await;
        let handle = sandboxes.remove(sandbox_id);

        let removed_route = self.proxy_routes.write().await.remove(sandbox_id);
        if let Some(route) = removed_route.as_ref() {
            debug!(version = route.version(), "removed runtime proxy route");
        }

        drop(sandboxes);
        (handle, removed_route)
    }

    async fn run_shutdown_cleanup(self: &Arc<Self>) -> Result<()> {
        const MAX_SHUTDOWN_PASSES: usize = 3;
        let mut last_failures = Vec::new();

        // Preserve recoverable sandboxes by pausing running VMs before process exit.
        for pass in 1..=MAX_SHUTDOWN_PASSES {
            // Nothing retries a pause that fails in the last pass.
            let force = pass == MAX_SHUTDOWN_PASSES;
            let sandboxes = match self
                .store
                .list_filtered(SandboxListFilter {
                    excluded_states: Some(vec![SandboxState::Paused]),
                    ..SandboxListFilter::matches_all()
                })
                .await
            {
                Ok(sandboxes) => sandboxes,
                Err(error) => {
                    self.drain_background_teardowns().await;
                    return Err(error.into());
                }
            };
            if sandboxes.is_empty() {
                break;
            }
            last_failures.clear();

            info!(
                pass,
                remaining = sandboxes.len(),
                "preserving sandboxes during shutdown"
            );

            for metadata in sandboxes {
                let sandbox_id = metadata.id;
                let metadata = match metadata.state {
                    SandboxState::Paused => {
                        unreachable!("paused sandboxes should have been filtered out")
                    }
                    SandboxState::Running => metadata,
                    SandboxState::Creating
                    | SandboxState::Snapshotting
                    | SandboxState::Forking
                    | SandboxState::Pausing
                    | SandboxState::Resuming
                    | SandboxState::Killing => {
                        match self.wait_for_transition(sandbox_id, metadata.state).await {
                            Ok(metadata) => metadata,
                            Err(OrchestratorError::SandboxNotFound(_)) => continue,
                            Err(err) => {
                                warn!(
                                    sandbox_id = %sandbox_id,
                                    error = ?err,
                                    pass,
                                    "failed to wait for sandbox transition during orchestrator shutdown"
                                );
                                last_failures.push(format!("{sandbox_id}: {err}"));
                                continue;
                            }
                        }
                    }
                };
                // If an operation finishes during the last shutdown pass, this
                // is the final chance to save the sandbox.
                if metadata.state == SandboxState::Running {
                    let result = if metadata.template_builder {
                        self.delete_sandbox_inner(sandbox_id, force).await
                    } else {
                        self.pause_sandbox_inner(sandbox_id, force).await
                    };
                    if let Err(err) = result {
                        last_failures.push(format!("{sandbox_id}: {err}"));
                    }
                }
            }

            if last_failures.is_empty() {
                continue;
            }

            warn!(
                pass,
                failures = last_failures.len(),
                max_passes = MAX_SHUTDOWN_PASSES,
                "shutdown preservation pass completed with failures"
            );
        }

        // Wait for any detached paused-VM reapers before tearing down host
        // network slots or returning from shutdown (avoiding runtime-exit
        // cancellation of `abort_on_drop` teardown guards).
        self.drain_background_teardowns().await;

        // Clean up remaining network resources.
        if let Some(manager) = crate::sandbox::NetworkManager::global_if_initialized() {
            if let Err(err) = manager.shutdown() {
                warn!(error = ?err, "failed to clean up network resources during orchestrator shutdown");
            }
        }

        if !last_failures.is_empty() {
            return Err(OrchestratorError::InternalError(format!(
                "failed to preserve all sandboxes during shutdown after {MAX_SHUTDOWN_PASSES} passes: {}",
                last_failures.join(", ")
            )));
        }

        info!("orchestrator shutdown completed");
        Ok(())
    }

    fn is_shutting_down(&self) -> bool {
        self.is_shutting_down.load(Ordering::Acquire)
    }

    fn ensure_accepting_lifecycle_operations(&self) -> Result<()> {
        if self.is_shutting_down() {
            info!("rejecting lifecycle operation because orchestrator is shutting down");
            return Err(OrchestratorError::ShuttingDown);
        }

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn sandbox_logs(
        &self,
        id: SandboxId,
        cursor: Option<i64>,
        limit: usize,
        backward: bool,
        level: Option<LogLevel>,
        search: Option<String>,
    ) -> Result<Vec<SandboxLogEntry>> {
        let operation = async {
            let metadata = self
                .store
                .get(&id)
                .await?
                .ok_or(OrchestratorError::SandboxNotFound(id))?;
            if metadata.state != SandboxState::Running {
                return Err(OrchestratorError::InvalidSandboxState {
                    sandbox_id: id,
                    state: metadata.state,
                });
            }
            if limit > MAX_SANDBOX_LOG_LIMIT {
                return Err(OrchestratorError::InternalError(format!(
                    "sandbox log limit cannot exceed {MAX_SANDBOX_LOG_LIMIT}"
                )));
            }
            if limit == 0 {
                return Ok(Vec::new());
            }
            let (start, end) = log_query_window(cursor, backward);
            let start = start.max(metadata.created_at.into());
            let envd = self.running_envd(id).await?;
            envd.logs(start, end, limit, backward, level, search)
                .await
                .map_err(|err| {
                    OrchestratorError::InternalError(format!("query sandbox logs: {err:#}"))
                })
        };

        tokio::time::timeout(SANDBOX_LOG_QUERY_TIMEOUT, operation)
            .await
            .map_err(|_| OrchestratorError::InternalError("sandbox log query timed out".into()))?
    }

    /// Returns the envd API of a running sandbox for a request-time guest
    /// call. The runtime lock is held only while the API is taken, and the
    /// sandbox is confirmed to still be running under that lock.
    async fn running_envd(&self, id: SandboxId) -> Result<Arc<dyn EnvdApi>> {
        let handle = self
            .sandboxes
            .read()
            .await
            .get(&id)
            .cloned()
            .ok_or_else(|| {
                OrchestratorError::InternalError("sandbox runtime is transitioning; retry".into())
            })?;
        let sandbox = handle.lock().await;
        let current = self
            .store
            .get(&id)
            .await?
            .ok_or(OrchestratorError::SandboxNotFound(id))?;
        if current.state != SandboxState::Running {
            return Err(OrchestratorError::InvalidSandboxState {
                sandbox_id: id,
                state: current.state,
            });
        }
        sandbox.envd().ok_or_else(|| {
            OrchestratorError::InternalError("sandbox guest agent is not connected".into())
        })
    }
}

fn persisted_sandboxes_require_managed_seed(persisted: &[SandboxMetadata]) -> bool {
    persisted
        .iter()
        .any(|metadata| metadata.secure || !metadata.network_policy.allow_public_traffic)
}

#[cfg(test)]
impl<S, F, P> Orchestrator<S, F, P>
where
    S: MetadataStore + 'static,
    F: SandboxBackendFactory,
    P: SandboxPersister + 'static,
{
    pub(crate) async fn set_proxy_target_for_test(
        &self,
        sandbox_id: SandboxId,
        target: ProxyTarget,
        state: SandboxState,
    ) {
        self.set_metadata_state_for_test(sandbox_id, state)
            .await
            .expect("seed proxy metadata state for test");

        if state == SandboxState::Running {
            self.upsert_proxy_route(sandbox_id, target).await;
        } else {
            let _ = self.proxy_routes.write().await.remove(&sandbox_id);
        }
    }

    pub(crate) async fn add_metadata_for_test(&self, metadata: SandboxMetadata) -> Result<()> {
        self.store.add(metadata).await?;
        Ok(())
    }

    pub(crate) async fn set_metadata_state_for_test(
        &self,
        sandbox_id: SandboxId,
        state: SandboxState,
    ) -> Result<()> {
        let existing = self.store.get(&sandbox_id).await?;
        match existing {
            Some(mut metadata) => {
                metadata.state = state;
                self.store.update(metadata).await?;
            }
            None => {
                let metadata = SandboxMetadata {
                    id: sandbox_id,
                    state,
                    ..Default::default()
                };
                self.add_metadata_for_test(metadata).await?;
            }
        }

        Ok(())
    }

    pub(crate) async fn set_auto_resume_for_test(
        &self,
        sandbox_id: &SandboxId,
        auto_resume_enabled: bool,
    ) -> Result<()> {
        let Some(mut metadata) = self.store.get(sandbox_id).await? else {
            return Err(OrchestratorError::SandboxNotFound(*sandbox_id));
        };

        metadata.auto_resume = auto_resume_enabled;
        self.store.update(metadata).await?;

        Ok(())
    }

    pub(crate) async fn set_secure_for_test(
        &self,
        sandbox_id: &SandboxId,
        secure: bool,
    ) -> Result<()> {
        let Some(mut metadata) = self.store.get(sandbox_id).await? else {
            return Err(OrchestratorError::SandboxNotFound(*sandbox_id));
        };
        metadata.secure = secure;
        self.store.update(metadata).await?;
        Ok(())
    }

    pub(crate) async fn set_template_builder_for_test(&self, sandbox_id: &SandboxId) -> Result<()> {
        let Some(mut metadata) = self.store.get(sandbox_id).await? else {
            return Err(OrchestratorError::SandboxNotFound(*sandbox_id));
        };
        metadata.template_builder = true;
        self.store.update(metadata).await?;
        Ok(())
    }

    pub(crate) async fn set_allow_public_traffic_for_test(
        &self,
        sandbox_id: &SandboxId,
        allow_public_traffic: bool,
    ) -> Result<()> {
        let Some(mut metadata) = self.store.get(sandbox_id).await? else {
            return Err(OrchestratorError::SandboxNotFound(*sandbox_id));
        };
        metadata.network_policy.allow_public_traffic = allow_public_traffic;
        self.store.update(metadata).await?;
        Ok(())
    }

    pub(crate) async fn remove_proxy_route_for_test(&self, sandbox_id: &SandboxId) {
        let _ = self.proxy_routes.write().await.remove(sandbox_id);
    }
}

fn resources_with_runtime_info(
    mut resources: SandboxResources,
    runtime_info: SandboxRuntimeInfo,
) -> SandboxResources {
    // This API resource field tracks the rootfs block device size. Attached
    // drives are separately configured storage and are not folded into it.
    if let Some(size) = runtime_info.rootfs_virtual_size {
        resources.disk_size_mib = bytes_to_mib_ceil(size);
    }
    resources
}

/// Versions a fresh sandbox of `backend` boots with on this node.
fn configured_runtime_versions(backend: SandboxBackendKind) -> SnapshotRuntimeVersions {
    let config = ConfigManager::global_config();
    let (kernel_version, vmm_version) = match backend {
        SandboxBackendKind::Firecracker => (
            config.resolved_kernel_version(),
            config.resolved_firecracker_version(),
        ),
        SandboxBackendKind::Qemu => (
            config.resolved_qemu_kernel_version(),
            config.resolved_qemu_version(),
        ),
    };
    SnapshotRuntimeVersions::new(
        kernel_version.to_string(),
        vmm_version.to_string(),
        config.envd.version.clone(),
        config.resolved_tools_version().to_string(),
    )
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;

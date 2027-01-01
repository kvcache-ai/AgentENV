use std::collections::{HashMap, VecDeque};
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::result::Result as StdResult;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::Instant;

use async_trait::async_trait;
use futures::future::BoxFuture;
use serde_json::json;
use tempfile::TempDir;
use tokio::sync::Mutex;
use tokio::time::{sleep, Duration};
use uuid::Uuid;

use super::super::launch_plan::LaunchPlan;
use super::super::persistence::{
    DisabledSandboxPersister, RecordingCall, RecordingPersister, SandboxPersister,
};
use super::super::types::SandboxLaunchSource;
use super::sandbox_metrics::metrics_concurrency;
use super::*;
use crate::image::cache::ImageCacheService;
use crate::sandbox::mock::{
    MockAction, MockBackendFactory, MockBehavior, MockOperation, MockSandboxBackend, MockSnapshot,
};
use crate::sandbox::{
    BaseSandboxNetworkPolicy, PausedSandboxState, RuntimeArtifactSet, SandboxLaunchConfig,
    SandboxLogEntry, SandboxMetric, SandboxNetworkEgressPolicy, SandboxNetworkPolicy,
    SandboxRuntimeInfo,
};
use crate::snapshot::{SnapshotHandle, SnapshotRecord};
use crate::types::{ImageConfigs, SandboxId, SandboxResources};

const STATE_POLL_INTERVAL: Duration = Duration::from_millis(50);

type TestOrchestrator<
    S = InMemoryMetadataStore,
    F = MockBackendFactory,
    P = DisabledSandboxPersister,
> = Orchestrator<S, F, P>;

fn setup() {
    crate::logging::init_for_tests();
}

fn test_image_cache() -> Arc<ImageCacheService> {
    ImageCacheService::shared_from_global_config()
}

async fn make_orchestrator() -> Arc<TestOrchestrator> {
    Orchestrator::new_inner(
        InMemoryMetadataStore::new(),
        MockBackendFactory::new(),
        DisabledSandboxPersister::default(),
        test_image_cache(),
    )
    .await
    .expect("in-memory orchestrator should not fail to construct")
}

async fn make_orchestrator_with_factory(factory: MockBackendFactory) -> Arc<TestOrchestrator> {
    Orchestrator::new_inner(
        InMemoryMetadataStore::new(),
        factory,
        DisabledSandboxPersister::default(),
        test_image_cache(),
    )
    .await
    .expect("in-memory orchestrator should not fail to construct")
}

fn make_orchestrator_without_background<S: MetadataStore + 'static>(
    store: S,
) -> Arc<TestOrchestrator<S>> {
    make_orchestrator_without_background_with_factory(store, MockBackendFactory::new())
}

fn make_orchestrator_without_background_with_factory<
    S: MetadataStore + 'static,
    F: SandboxBackendFactory,
>(
    store: S,
    factory: F,
) -> Arc<TestOrchestrator<S, F>> {
    make_orchestrator_without_background_with_factory_and_persister(
        store,
        factory,
        DisabledSandboxPersister::default(),
    )
}

fn make_orchestrator_without_background_with_factory_and_persister<
    S: MetadataStore + 'static,
    F: SandboxBackendFactory,
    P: SandboxPersister + 'static,
>(
    store: S,
    factory: F,
    persister: P,
) -> Arc<TestOrchestrator<S, F, P>> {
    let (sandbox_event_tx, _sandbox_event_rx) =
        tokio::sync::broadcast::channel(SANDBOX_EVENT_CHANNEL_CAPACITY);
    Arc::new(Orchestrator {
        store,
        factory,
        persister,
        sandboxes: RwLock::new(HashMap::new()),
        template_build_ids: RwLock::new(HashSet::new()),
        deletions: tokio::sync::Mutex::new(HashMap::new()),
        proxy_routes: RwLock::new(ProxyRouteTable::default()),
        next_proxy_route_version: AtomicU64::new(1),
        counters: Default::default(),
        sandbox_metrics: Mutex::new(SandboxMetrics::default()),
        sandbox_event_tx,
        default_sandbox_timeout: Duration::from_secs(15),
        renew_timeout_on_command_activity: false,
        is_shutting_down: std::sync::atomic::AtomicBool::new(false),
        shutdown_tx: tokio::sync::watch::channel(false).0,
        shutdown_outcome: tokio::sync::OnceCell::new(),
        image_cache: test_image_cache(),
        access_tokens: SandboxAccessTokenGenerator::new("orchestrator-test-seed").unwrap(),
        volume_manager: None,
        snapshot_pinner: None,
        background_teardowns: tokio::sync::Mutex::new(Vec::new()),
    })
}

enum StoreAction {
    Delegate,
    Fail(StoreError),
}

type StoreHook = Arc<dyn Fn(&SandboxMetadata) + Send + Sync>;
type StoreHookSlot = StdMutex<Option<StoreHook>>;

#[derive(Clone)]
struct StoreClaimGate {
    claimed: Arc<tokio::sync::Barrier>,
    release: Arc<tokio::sync::Barrier>,
}

impl StoreClaimGate {
    fn new() -> Self {
        Self {
            claimed: Arc::new(tokio::sync::Barrier::new(2)),
            release: Arc::new(tokio::sync::Barrier::new(2)),
        }
    }
}

#[derive(Clone)]
struct StoreListGate {
    listed: Arc<tokio::sync::Barrier>,
    release: Arc<tokio::sync::Barrier>,
}

impl StoreListGate {
    fn new() -> Self {
        Self {
            listed: Arc::new(tokio::sync::Barrier::new(2)),
            release: Arc::new(tokio::sync::Barrier::new(2)),
        }
    }
}

#[derive(Default)]
struct ScriptedStoreControl {
    add_actions: StdMutex<VecDeque<StoreAction>>,
    update_if_state_actions: StdMutex<VecDeque<StoreAction>>,
    on_add: StoreHookSlot,
    claim_gate: StdMutex<Option<StoreClaimGate>>,
    list_gate: StdMutex<Option<StoreListGate>>,
    on_update: StoreHookSlot,
}

impl ScriptedStoreControl {
    fn push_add_action(&self, action: StoreAction) {
        self.add_actions
            .lock()
            .expect("add actions mutex poisoned")
            .push_back(action);
    }

    fn push_update_if_state_action(&self, action: StoreAction) {
        self.update_if_state_actions
            .lock()
            .expect("update_if_state actions mutex poisoned")
            .push_back(action);
    }

    fn set_on_add(&self, hook: StoreHook) {
        *self.on_add.lock().expect("on_add mutex poisoned") = Some(hook);
    }

    fn set_claim_gate(&self, gate: StoreClaimGate) {
        *self.claim_gate.lock().expect("claim gate mutex poisoned") = Some(gate);
    }

    fn take_claim_gate(&self) -> Option<StoreClaimGate> {
        self.claim_gate
            .lock()
            .expect("claim gate mutex poisoned")
            .take()
    }

    fn set_list_gate(&self, gate: StoreListGate) {
        *self.list_gate.lock().expect("list gate mutex poisoned") = Some(gate);
    }

    fn list_gate(&self) -> Option<StoreListGate> {
        self.list_gate
            .lock()
            .expect("list gate mutex poisoned")
            .clone()
    }

    fn take_action(queue: &StdMutex<VecDeque<StoreAction>>) -> StoreAction {
        queue
            .lock()
            .expect("store action mutex poisoned")
            .pop_front()
            .unwrap_or(StoreAction::Delegate)
    }

    fn run_hook(slot: &StoreHookSlot, metadata: &SandboxMetadata) {
        if let Some(hook) = slot.lock().expect("store hook mutex poisoned").clone() {
            hook(metadata);
        }
    }
}

struct ScriptedStore {
    inner: InMemoryMetadataStore,
    control: Arc<ScriptedStoreControl>,
}

impl ScriptedStore {
    fn new(control: Arc<ScriptedStoreControl>) -> Self {
        Self {
            inner: InMemoryMetadataStore::new(),
            control,
        }
    }
}

#[async_trait]
impl MetadataStore for ScriptedStore {
    async fn add(&self, metadata: SandboxMetadata) -> StdResult<(), StoreError> {
        ScriptedStoreControl::run_hook(&self.control.on_add, &metadata);
        match ScriptedStoreControl::take_action(&self.control.add_actions) {
            StoreAction::Delegate => self.inner.add(metadata).await,
            StoreAction::Fail(err) => Err(err),
        }
    }

    async fn update(&self, metadata: SandboxMetadata) -> StdResult<(), StoreError> {
        self.inner.update(metadata).await
    }

    async fn update_state_if_state(
        &self,
        sandbox_id: &SandboxId,
        new_state: SandboxState,
        expected_states: &[SandboxState],
    ) -> StdResult<SandboxState, StoreError> {
        match ScriptedStoreControl::take_action(&self.control.update_if_state_actions) {
            StoreAction::Delegate => {
                self.inner
                    .update_state_if_state(sandbox_id, new_state, expected_states)
                    .await
            }
            StoreAction::Fail(err) => Err(err),
        }
    }

    async fn update_if_state<F>(
        &self,
        sandbox_id: &SandboxId,
        expected_states: &[SandboxState],
        update: F,
    ) -> StdResult<MetadataUpdateResult, StoreError>
    where
        F: FnOnce(&mut SandboxMetadata) + Send,
    {
        let result = match ScriptedStoreControl::take_action(&self.control.update_if_state_actions)
        {
            StoreAction::Delegate => {
                let result = self
                    .inner
                    .update_if_state(sandbox_id, expected_states, update)
                    .await?;
                ScriptedStoreControl::run_hook(&self.control.on_update, &result.current);
                Ok(result)
            }
            StoreAction::Fail(err) => Err(err),
        };

        if result.as_ref().is_ok_and(|update| {
            matches!(
                update.current.state,
                SandboxState::Pausing | SandboxState::Killing
            )
        }) {
            if let Some(gate) = self.control.take_claim_gate() {
                gate.claimed.wait().await;
                gate.release.wait().await;
            }
        }

        result
    }

    async fn get(&self, sandbox_id: &SandboxId) -> StdResult<Option<SandboxMetadata>, StoreError> {
        self.inner.get(sandbox_id).await
    }

    async fn remove(
        &self,
        sandbox_id: &SandboxId,
    ) -> StdResult<Option<SandboxMetadata>, StoreError> {
        self.inner.remove(sandbox_id).await
    }

    async fn list(&self) -> StdResult<Vec<SandboxMetadata>, StoreError> {
        self.inner.list().await
    }

    async fn list_with_callback<F>(&self, callback: F) -> StdResult<(), StoreError>
    where
        F: FnMut(&SandboxMetadata) + Send,
    {
        self.inner.list_with_callback(callback).await
    }

    async fn list_filtered(
        &self,
        filter: SandboxListFilter,
    ) -> StdResult<Vec<SandboxMetadata>, StoreError> {
        self.inner.list_filtered(filter).await
    }

    async fn list_expired(
        &self,
        now: std::time::SystemTime,
    ) -> StdResult<Vec<SandboxMetadata>, StoreError> {
        let expired = self.inner.list_expired(now).await?;
        if !expired.is_empty() {
            if let Some(gate) = self.control.list_gate() {
                gate.listed.wait().await;
                gate.release.wait().await;
            }
        }
        Ok(expired)
    }

    async fn list_ids(&self) -> StdResult<Vec<SandboxId>, StoreError> {
        self.inner.list_ids().await
    }

    async fn wait_while_in_states(
        &self,
        sandbox_id: &SandboxId,
        transitional_states: &[SandboxState],
    ) -> StdResult<Option<SandboxMetadata>, StoreError> {
        self.inner
            .wait_while_in_states(sandbox_id, transitional_states)
            .await
    }
}

enum WaitScript {
    Return(StdResult<Option<SandboxMetadata>, StoreError>),
}

struct ScriptedWaitStore {
    next_wait: Mutex<Option<WaitScript>>,
}

impl ScriptedWaitStore {
    fn with_wait(script: WaitScript) -> Self {
        Self {
            next_wait: Mutex::new(Some(script)),
        }
    }
}

struct ConflictOnUpdateStore {
    metadata: Mutex<Option<SandboxMetadata>>,
}

impl ConflictOnUpdateStore {
    fn new(metadata: SandboxMetadata) -> Self {
        Self {
            metadata: Mutex::new(Some(metadata)),
        }
    }
}

struct RaceBeforeUpdateStore {
    inner: InMemoryMetadataStore,
    injected: Mutex<bool>,
    injected_timeout: Duration,
}

impl RaceBeforeUpdateStore {
    fn new(injected_timeout: Duration) -> Self {
        Self {
            inner: InMemoryMetadataStore::new(),
            injected: Mutex::new(false),
            injected_timeout,
        }
    }
}

#[async_trait::async_trait]
impl MetadataStore for RaceBeforeUpdateStore {
    async fn add(&self, metadata: SandboxMetadata) -> StdResult<(), StoreError> {
        self.inner.add(metadata).await
    }

    async fn update(&self, metadata: SandboxMetadata) -> StdResult<(), StoreError> {
        self.inner.update(metadata).await
    }

    async fn update_state_if_state(
        &self,
        sandbox_id: &SandboxId,
        new_state: SandboxState,
        expected_states: &[SandboxState],
    ) -> StdResult<SandboxState, StoreError> {
        self.inner
            .update_state_if_state(sandbox_id, new_state, expected_states)
            .await
    }

    async fn update_if_state<F>(
        &self,
        sandbox_id: &SandboxId,
        expected_states: &[SandboxState],
        update: F,
    ) -> StdResult<MetadataUpdateResult, StoreError>
    where
        F: FnOnce(&mut SandboxMetadata) + Send,
    {
        let should_inject = {
            let mut injected = self.injected.lock().await;
            if *injected {
                false
            } else {
                *injected = true;
                true
            }
        };

        if should_inject {
            let injected_timeout = self.injected_timeout;
            self.inner
                .update_if_state(sandbox_id, expected_states, |metadata| {
                    metadata.set_timeout(Some(injected_timeout));
                })
                .await?;
        }

        self.inner
            .update_if_state(sandbox_id, expected_states, update)
            .await
    }

    async fn get(&self, sandbox_id: &SandboxId) -> StdResult<Option<SandboxMetadata>, StoreError> {
        self.inner.get(sandbox_id).await
    }

    async fn remove(
        &self,
        sandbox_id: &SandboxId,
    ) -> StdResult<Option<SandboxMetadata>, StoreError> {
        self.inner.remove(sandbox_id).await
    }

    async fn list_ids(&self) -> StdResult<Vec<SandboxId>, StoreError> {
        self.inner.list_ids().await
    }

    async fn list(&self) -> StdResult<Vec<SandboxMetadata>, StoreError> {
        self.inner.list().await
    }

    async fn list_with_callback<F>(&self, callback: F) -> StdResult<(), StoreError>
    where
        F: FnMut(&SandboxMetadata) + Send,
    {
        self.inner.list_with_callback(callback).await
    }

    async fn list_filtered(
        &self,
        filter: SandboxListFilter,
    ) -> StdResult<Vec<SandboxMetadata>, StoreError> {
        self.inner.list_filtered(filter).await
    }

    async fn list_expired(
        &self,
        now: std::time::SystemTime,
    ) -> StdResult<Vec<SandboxMetadata>, StoreError> {
        self.inner.list_expired(now).await
    }

    async fn wait_while_in_states(
        &self,
        sandbox_id: &SandboxId,
        transitional_states: &[SandboxState],
    ) -> StdResult<Option<SandboxMetadata>, StoreError> {
        self.inner
            .wait_while_in_states(sandbox_id, transitional_states)
            .await
    }
}

#[async_trait::async_trait]
impl MetadataStore for ConflictOnUpdateStore {
    async fn add(&self, metadata: SandboxMetadata) -> StdResult<(), StoreError> {
        *self.metadata.lock().await = Some(metadata);
        Ok(())
    }

    async fn update(&self, metadata: SandboxMetadata) -> StdResult<(), StoreError> {
        *self.metadata.lock().await = Some(metadata);
        Ok(())
    }

    async fn update_state_if_state(
        &self,
        _sandbox_id: &SandboxId,
        _new_state: SandboxState,
        _expected_states: &[SandboxState],
    ) -> StdResult<SandboxState, StoreError> {
        Err(StoreError::Backend {
            source: anyhow::anyhow!("unused in conflict test store"),
        })
    }

    async fn update_if_state<F>(
        &self,
        sandbox_id: &SandboxId,
        expected_states: &[SandboxState],
        _update: F,
    ) -> StdResult<MetadataUpdateResult, StoreError>
    where
        F: FnOnce(&mut SandboxMetadata) + Send,
    {
        let current =
            self.metadata
                .lock()
                .await
                .clone()
                .ok_or_else(|| StoreError::SandboxNotFound {
                    sandbox_id: *sandbox_id,
                })?;

        if !expected_states.contains(&current.state) {
            return Err(StoreError::StateConflict {
                sandbox_id: *sandbox_id,
                expected_states: expected_states.to_vec(),
                actual_state: current.state,
            });
        }

        Err(StoreError::StateConflict {
            sandbox_id: *sandbox_id,
            expected_states: expected_states.to_vec(),
            actual_state: SandboxState::Paused,
        })
    }

    async fn get(&self, _sandbox_id: &SandboxId) -> StdResult<Option<SandboxMetadata>, StoreError> {
        Ok(self.metadata.lock().await.clone())
    }

    async fn remove(
        &self,
        _sandbox_id: &SandboxId,
    ) -> StdResult<Option<SandboxMetadata>, StoreError> {
        Ok(self.metadata.lock().await.take())
    }

    async fn list_ids(&self) -> StdResult<Vec<SandboxId>, StoreError> {
        Ok(self
            .metadata
            .lock()
            .await
            .clone()
            .into_iter()
            .map(|metadata| metadata.id)
            .collect())
    }

    async fn list(&self) -> StdResult<Vec<SandboxMetadata>, StoreError> {
        Ok(self.metadata.lock().await.clone().into_iter().collect())
    }

    async fn list_with_callback<F>(&self, mut callback: F) -> StdResult<(), StoreError>
    where
        F: FnMut(&SandboxMetadata) + Send,
    {
        if let Some(metadata) = self.metadata.lock().await.as_ref() {
            callback(metadata);
        }
        Ok(())
    }

    async fn list_filtered(
        &self,
        _filter: SandboxListFilter,
    ) -> StdResult<Vec<SandboxMetadata>, StoreError> {
        Ok(self.metadata.lock().await.clone().into_iter().collect())
    }

    async fn list_expired(
        &self,
        _now: std::time::SystemTime,
    ) -> StdResult<Vec<SandboxMetadata>, StoreError> {
        Ok(vec![])
    }

    async fn wait_while_in_states(
        &self,
        _sandbox_id: &SandboxId,
        _transitional_states: &[SandboxState],
    ) -> StdResult<Option<SandboxMetadata>, StoreError> {
        Ok(self.metadata.lock().await.clone())
    }
}

#[async_trait::async_trait]
impl MetadataStore for ScriptedWaitStore {
    async fn add(&self, _metadata: SandboxMetadata) -> StdResult<(), StoreError> {
        Ok(())
    }

    async fn update(&self, _metadata: SandboxMetadata) -> StdResult<(), StoreError> {
        Ok(())
    }

    async fn update_state_if_state(
        &self,
        _sandbox_id: &SandboxId,
        _new_state: SandboxState,
        _expected_states: &[SandboxState],
    ) -> StdResult<SandboxState, StoreError> {
        Err(StoreError::Backend {
            source: anyhow::anyhow!("unused in this test store"),
        })
    }

    async fn update_if_state<F>(
        &self,
        _sandbox_id: &SandboxId,
        _expected_states: &[SandboxState],
        _update: F,
    ) -> StdResult<MetadataUpdateResult, StoreError>
    where
        F: FnOnce(&mut SandboxMetadata) + Send,
    {
        Err(StoreError::Backend {
            source: anyhow::anyhow!("unused in this test store"),
        })
    }

    async fn get(&self, _sandbox_id: &SandboxId) -> StdResult<Option<SandboxMetadata>, StoreError> {
        Ok(None)
    }

    async fn remove(
        &self,
        _sandbox_id: &SandboxId,
    ) -> StdResult<Option<SandboxMetadata>, StoreError> {
        Ok(None)
    }

    async fn list_ids(&self) -> StdResult<Vec<SandboxId>, StoreError> {
        Ok(vec![])
    }

    async fn list(&self) -> StdResult<Vec<SandboxMetadata>, StoreError> {
        Ok(vec![])
    }

    async fn list_with_callback<F>(&self, _callback: F) -> StdResult<(), StoreError>
    where
        F: FnMut(&SandboxMetadata) + Send,
    {
        Ok(())
    }

    async fn list_filtered(
        &self,
        _filter: SandboxListFilter,
    ) -> StdResult<Vec<SandboxMetadata>, StoreError> {
        Ok(vec![])
    }

    async fn list_expired(
        &self,
        _now: std::time::SystemTime,
    ) -> StdResult<Vec<SandboxMetadata>, StoreError> {
        Ok(vec![])
    }

    async fn wait_while_in_states(
        &self,
        _sandbox_id: &SandboxId,
        _transitional_states: &[SandboxState],
    ) -> StdResult<Option<SandboxMetadata>, StoreError> {
        let script = self
            .next_wait
            .lock()
            .await
            .take()
            .unwrap_or(WaitScript::Return(Ok(None)));
        match script {
            WaitScript::Return(result) => result,
        }
    }
}

#[tokio::test]
async fn new_loads_persisted_sandboxes_into_store() -> Result<()> {
    setup();
    let sandbox_id = SandboxId::new();
    let mut paused = paused_resume_metadata(sandbox_id);
    paused.auto_resume = true;
    let persister = RecordingPersister::with_loaded(vec![paused.clone()]);

    let orchestrator = Orchestrator::new(
        InMemoryMetadataStore::new(),
        MockBackendFactory::new(),
        persister.clone(),
    )
    .await?;

    assert_eq!(persister.calls(), vec![RecordingCall::LoadAll]);
    let restored = orchestrator
        .get_sandbox(&sandbox_id)
        .await?
        .expect("persisted paused sandbox should be restored into metadata store");
    assert_eq!(restored.state, SandboxState::Paused);
    assert!(restored.paused_state.is_some());
    assert_eq!(
        orchestrator.proxy_lookup_for(&sandbox_id).await?,
        ProxyLookupResult::Paused { auto_resume: true }
    );
    assert_metrics_values(&orchestrator, 0, 0, 0, 0, 0, 0).await;
    Ok(())
}

#[test]
fn managed_seed_continuity_only_applies_to_token_protected_sandboxes() {
    let public_insecure = SandboxMetadata::default();
    assert!(!persisted_sandboxes_require_managed_seed(
        std::slice::from_ref(&public_insecure)
    ));

    let mut secure = public_insecure.clone();
    secure.secure = true;
    assert!(persisted_sandboxes_require_managed_seed(&[secure]));

    let mut private = public_insecure;
    private.network_policy.allow_public_traffic = false;
    assert!(persisted_sandboxes_require_managed_seed(&[private]));
}

#[tokio::test]
async fn new_returns_error_when_loading_persisted_sandboxes_fails() {
    setup();
    let persister = RecordingPersister::default();
    persister.fail_next(RecordingCall::LoadAll);

    let result = Orchestrator::new(
        InMemoryMetadataStore::new(),
        MockBackendFactory::new(),
        persister.clone(),
    )
    .await;

    let err = match result {
        Ok(_) => panic!("orchestrator construction should fail when persister load fails"),
        Err(err) => err,
    };
    assert!(matches!(
        err,
        OrchestratorError::SandboxPersistenceFailed(_)
    ));
    assert_eq!(persister.calls(), vec![RecordingCall::LoadAll]);
}

fn test_paused_state() -> &'static Arc<dyn PausedSandboxState> {
    static STATE: OnceLock<Arc<dyn PausedSandboxState>> = OnceLock::new();
    STATE.get_or_init(|| Arc::new(MockSnapshot))
}

fn test_runnable_snapshot() -> &'static SnapshotRecord<Arc<SnapshotHandle>> {
    static SNAPSHOT: OnceLock<SnapshotRecord<Arc<SnapshotHandle>>> = OnceLock::new();
    SNAPSHOT.get_or_init(crate::snapshot::SnapshotHandle::mock_record)
}

fn create_launch_plan_with_resources(sandbox_id: SandboxId) -> LaunchPlan {
    let transitional_metadata = SandboxMetadata {
        id: sandbox_id,
        state: SandboxState::Creating,
        ..Default::default()
    };
    LaunchPlan::for_create_from_snapshot(
        sandbox_id,
        Box::new(test_runnable_snapshot().clone()),
        SandboxLaunchConfig::default(),
        transitional_metadata,
        NewTimeout::Set(Duration::from_secs(15)),
    )
}

fn resume_launch_plan(sandbox_id: SandboxId) -> LaunchPlan {
    LaunchPlan::for_resume(
        sandbox_id,
        Arc::clone(test_paused_state()),
        NewTimeout::None,
        SandboxResources::default(),
        None,
    )
}

fn paused_resume_metadata(sandbox_id: SandboxId) -> SandboxMetadata {
    SandboxMetadata {
        id: sandbox_id,
        state: SandboxState::Paused,
        paused_state: Some(test_paused_state().clone()),
        ..Default::default()
    }
}

async fn proxy_target_for<S, F, P>(
    orchestrator: &TestOrchestrator<S, F, P>,
    sandbox_id: &SandboxId,
) -> Result<Option<ProxyTarget>>
where
    S: MetadataStore + 'static,
    F: SandboxBackendFactory,
    P: SandboxPersister + 'static,
{
    Ok(match orchestrator.proxy_lookup_for(sandbox_id).await? {
        ProxyLookupResult::Ready(target) => Some(target),
        ProxyLookupResult::NotFound
        | ProxyLookupResult::Paused { .. }
        | ProxyLookupResult::Unavailable(_)
        | ProxyLookupResult::RouteMissing => None,
    })
}

async fn current_metrics<S, F, P>(orchestrator: &TestOrchestrator<S, F, P>) -> OrchestratorMetrics
where
    S: MetadataStore + 'static,
    F: SandboxBackendFactory,
    P: SandboxPersister + 'static,
{
    orchestrator
        .metrics_snapshot()
        .await
        .expect("metrics snapshot succeeds")
}

async fn assert_metrics_values<S, F, P>(
    orchestrator: &TestOrchestrator<S, F, P>,
    create_successes: u64,
    create_fails: u64,
    running_sandbox_count: u32,
    starting_sandbox_count: u32,
    allocated_cpu: u32,
    allocated_memory_mib: u32,
) where
    S: MetadataStore + 'static,
    F: SandboxBackendFactory,
    P: SandboxPersister + 'static,
{
    let metrics = current_metrics(orchestrator).await;
    assert_eq!(metrics.create_successes, create_successes);
    assert_eq!(metrics.create_fails, create_fails);
    assert_eq!(metrics.running_sandbox_count, running_sandbox_count);
    assert_eq!(metrics.starting_sandbox_count, starting_sandbox_count);
    assert_eq!(metrics.allocated_cpu, allocated_cpu);
    assert_eq!(
        metrics.allocated_memory_bytes,
        u64::from(allocated_memory_mib) * 1024 * 1024
    );
}

async fn assert_metrics_snapshot<S, F, P>(
    orchestrator: &TestOrchestrator<S, F, P>,
    expected: &OrchestratorMetrics,
) where
    S: MetadataStore + 'static,
    F: SandboxBackendFactory,
    P: SandboxPersister + 'static,
{
    assert_eq!(&current_metrics(orchestrator).await, expected);
}

#[tokio::test]
async fn proxy_target_for_only_returns_running_routes() {
    let orchestrator = make_orchestrator().await;
    let sandbox_id = SandboxId::new();
    let target = ProxyTarget::new(Ipv4Addr::new(10, 11, 0, 42));

    orchestrator
        .upsert_proxy_route(sandbox_id, target.clone())
        .await;
    assert_eq!(
        proxy_target_for(&orchestrator, &sandbox_id).await.unwrap(),
        Some(target)
    );
}

#[tokio::test]
async fn restore_proxy_route_republishes_running_target() {
    let orchestrator = make_orchestrator().await;
    let sandbox_id = SandboxId::new();
    let target = ProxyTarget::new(Ipv4Addr::new(10, 11, 0, 77));

    orchestrator
        .upsert_proxy_route(sandbox_id, target.clone())
        .await;

    let (_, removed) = orchestrator
        .detach_sandbox_handle_and_route(&sandbox_id)
        .await;
    assert!(proxy_target_for(&orchestrator, &sandbox_id)
        .await
        .unwrap()
        .is_none());

    orchestrator.restore_proxy_route(sandbox_id, removed).await;
    assert_eq!(
        proxy_target_for(&orchestrator, &sandbox_id).await.unwrap(),
        Some(target)
    );
}

#[tokio::test]
async fn proxy_lookup_reports_route_missing_for_running_metadata_without_route() {
    let orchestrator = make_orchestrator().await;
    let sandbox_id = SandboxId::new();

    orchestrator
        .set_metadata_state_for_test(sandbox_id, SandboxState::Running)
        .await
        .unwrap();

    assert_eq!(
        orchestrator.proxy_lookup_for(&sandbox_id).await.unwrap(),
        ProxyLookupResult::RouteMissing
    );
}

#[tokio::test]
async fn proxy_lookup_reports_paused_for_paused_sandbox() {
    let orchestrator = make_orchestrator().await;
    let sandbox_id = SandboxId::new();

    orchestrator
        .set_metadata_state_for_test(sandbox_id, SandboxState::Paused)
        .await
        .unwrap();
    assert_eq!(
        orchestrator.proxy_lookup_for(&sandbox_id).await.unwrap(),
        ProxyLookupResult::Paused { auto_resume: false }
    );

    orchestrator
        .set_auto_resume_for_test(&sandbox_id, true)
        .await
        .unwrap();
    assert_eq!(
        orchestrator.proxy_lookup_for(&sandbox_id).await.unwrap(),
        ProxyLookupResult::Paused { auto_resume: true }
    );
}

#[tokio::test]
async fn cleanup_failed_launch_removes_created_metadata() {
    let orchestrator = make_orchestrator().await;
    let sandbox_id = SandboxId::new();
    let plan = create_launch_plan_with_resources(sandbox_id);
    let handle: SandboxHandle = Arc::new(Mutex::new(Box::new(MockSandboxBackend::new(Arc::new(
        MockBehavior::new(),
    )))));

    orchestrator
        .store
        .add(SandboxMetadata {
            id: sandbox_id,
            state: SandboxState::Creating,
            ..Default::default()
        })
        .await
        .unwrap();

    orchestrator
        .cleanup_failed_launch(&plan, handle, FailedLaunchStage::TransitionalPersisted)
        .await;

    assert!(orchestrator.store.get(&sandbox_id).await.unwrap().is_none());
}

#[tokio::test]
async fn cleanup_failed_launch_invalidates_resumed_state() {
    let orchestrator = make_orchestrator().await;
    let sandbox_id = SandboxId::new();
    let rollback_metadata = paused_resume_metadata(sandbox_id);
    let mut resuming_metadata = rollback_metadata.clone();
    resuming_metadata.state = SandboxState::Resuming;
    let plan = resume_launch_plan(sandbox_id);
    let handle: SandboxHandle = Arc::new(Mutex::new(Box::new(MockSandboxBackend::new(Arc::new(
        MockBehavior::new(),
    )))));

    orchestrator.store.add(resuming_metadata).await.unwrap();

    orchestrator
        .cleanup_failed_launch(&plan, handle, FailedLaunchStage::TransitionalPersisted)
        .await;

    assert!(orchestrator.store.get(&sandbox_id).await.unwrap().is_none());
}

#[tokio::test]
async fn stale_handle_cannot_republish_running_proxy_route() {
    let orchestrator = make_orchestrator().await;
    let sandbox_id = SandboxId::new();
    let behavior = Arc::new(MockBehavior::new());
    let current_handle: SandboxHandle = Arc::new(Mutex::new(Box::new(MockSandboxBackend::new(
        behavior.clone(),
    ))));
    let stale_handle: SandboxHandle = Arc::new(Mutex::new(Box::new(MockSandboxBackend::new(
        behavior.clone(),
    ))));

    orchestrator
        .sandboxes
        .write()
        .await
        .insert(sandbox_id, current_handle);

    let published = orchestrator
        .upsert_proxy_route_if_current_handle(
            sandbox_id,
            &stale_handle,
            ProxyTarget::new(Ipv4Addr::new(10, 11, 0, 99)),
        )
        .await;

    assert!(!published);
    assert!(proxy_target_for(&orchestrator, &sandbox_id)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn cleanup_failed_launch_does_not_remove_replacement_runtime_state() {
    let orchestrator = make_orchestrator().await;
    let sandbox_id = SandboxId::new();
    let plan = create_launch_plan_with_resources(sandbox_id);
    let stale_handle: SandboxHandle = Arc::new(Mutex::new(Box::new(MockSandboxBackend::new(
        Arc::new(MockBehavior::new()),
    ))));
    let replacement_handle: SandboxHandle = Arc::new(Mutex::new(Box::new(
        MockSandboxBackend::new(Arc::new(MockBehavior::new())),
    )));
    let replacement_target = ProxyTarget::new(Ipv4Addr::new(10, 11, 0, 42));

    orchestrator
        .store
        .add(SandboxMetadata {
            id: sandbox_id,
            state: SandboxState::Running,
            ..Default::default()
        })
        .await
        .unwrap();
    orchestrator
        .sandboxes
        .write()
        .await
        .insert(sandbox_id, replacement_handle.clone());
    orchestrator
        .upsert_proxy_route(sandbox_id, replacement_target.clone())
        .await;

    orchestrator
        .cleanup_failed_launch(
            &plan,
            stale_handle,
            FailedLaunchStage::TransitionalPersisted,
        )
        .await;

    let current_handle = orchestrator
        .sandboxes
        .read()
        .await
        .get(&sandbox_id)
        .cloned()
        .expect("replacement handle should remain registered");
    assert!(Arc::ptr_eq(&current_handle, &replacement_handle));
    assert_eq!(
        proxy_target_for(&orchestrator, &sandbox_id).await.unwrap(),
        Some(replacement_target)
    );
    assert_eq!(
        orchestrator
            .store
            .get(&sandbox_id)
            .await
            .unwrap()
            .expect("running metadata should remain untouched")
            .state,
        SandboxState::Running
    );
}

fn create_request(
    timeout_secs: Option<u64>,
    user_metadata: &[(&str, &str)],
) -> CreateSandboxRequest {
    let user_metadata = if user_metadata.is_empty() {
        None
    } else {
        Some(
            user_metadata
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect::<HashMap<_, _>>(),
        )
    };

    CreateSandboxRequest {
        team_id: crate::types::DEFAULT_TEAM_ID,
        source: SandboxLaunchSource::Snapshot(Box::new(
            crate::snapshot::SnapshotHandle::mock_record(),
        )),
        extra_drives: Vec::new(),
        extra_drives_in_snapshot: false,
        timeout: timeout_secs.map(Duration::from_secs),
        timeout_action: SandboxTimeoutAction::Pause,
        paused_retention: None,
        user_metadata,
        env_vars: None,
        network_policy: SandboxNetworkPolicy::default(),
        custom_extension_params: None,
        volume_mounts: HashMap::new(),
        auto_resume: false,
        secure: false,
    }
}

fn write_local_commit_image_config(path: &Path, file: &Path, digest: &str, size: u64) {
    std::fs::create_dir_all(path.parent().expect("image config parent"))
        .expect("create image config dir");
    std::fs::write(
        path,
        serde_json::to_vec_pretty(&json!({
            "repoBlobUrl": "",
            "lowers": [{
                "file": file.display().to_string(),
                "digest": digest,
                "size": size
            }],
            "upper": {},
            "resultFile": ""
        }))
        .expect("serialize image config"),
    )
    .expect("write image config");
}

#[tokio::test]
async fn create_sandbox_from_image_uses_fresh_launch_metadata() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    behavior.set_runtime_info(SandboxRuntimeInfo {
        rootfs_virtual_size: Some((3 * 1024 * 1024) + 1),
        ..Default::default()
    });
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(behavior)).await;
    let resources = SandboxResources {
        cpu_count: 2,
        memory_mib: 512,
        disk_size_mib: 1024,
    };
    let expected_resources = SandboxResources {
        disk_size_mib: 4,
        ..resources
    };
    let created = orchestrator
        .create_sandbox(CreateSandboxRequest {
            team_id: crate::types::DEFAULT_TEAM_ID,
            source: SandboxLaunchSource::Image {
                image_ref: "ubuntu:24.04".to_string(),
                build_spec: Box::new(crate::sandbox::FreshSandboxBuildSpec {
                    backend: Default::default(),
                    guest_os: Default::default(),
                    layers: Some(Default::default()),
                    image_config_path: PathBuf::from("/tmp/ubuntu-image.json"),
                    context: Default::default(),
                    resources,
                    extra_drives: Vec::new(),
                    extra_boot_args: None,
                }),
                image_configs: Box::new(ImageConfigs::new()),
            },
            extra_drives: Vec::new(),
            extra_drives_in_snapshot: false,
            timeout: Some(Duration::from_secs(60)),
            timeout_action: SandboxTimeoutAction::Pause,
            paused_retention: None,
            user_metadata: None,
            env_vars: None,
            network_policy: SandboxNetworkPolicy::default(),
            custom_extension_params: None,
            volume_mounts: HashMap::new(),
            auto_resume: false,
            secure: false,
        })
        .await?;

    assert_eq!(created.state, SandboxState::Running);
    assert_eq!(created.snapshot_id, "ubuntu:24.04");
    assert_eq!(created.snapshot_alias, None);
    assert_eq!(created.resources, expected_resources);
    assert_proxy_ready(&orchestrator, &created.id).await?;
    Ok(())
}

#[tokio::test]
async fn pause_uses_runtime_config_when_source_config_was_evicted() -> Result<()> {
    setup();
    let temp = TempDir::new().expect("tempdir");
    let root_dir = temp.path().join("image-cache");
    let commit_file = root_dir.join("commits/sha256-paused/overlaybd.commit");
    std::fs::create_dir_all(commit_file.parent().expect("commit parent")).expect("commit dir");
    std::fs::write(&commit_file, b"paused").expect("write cached commit");

    let source_config = temp.path().join("source/image.json");
    let runtime_config = temp.path().join("runtime/image.json");
    write_local_commit_image_config(&source_config, &commit_file, "sha256:paused", 6);
    write_local_commit_image_config(&runtime_config, &commit_file, "sha256:paused", 6);

    let mut app_config = ConfigManager::global_config().clone();
    app_config.image.cache.root_dir = root_dir;
    app_config.image.cache.capacity_gb = None;
    app_config.image.cache.gc.min_age_secs = 0;
    let image_cache = ImageCacheService::shared_from_app_config(&app_config);

    let behavior = Arc::new(MockBehavior::new());
    behavior.set_source_config_paths(vec![source_config.clone()]);
    behavior.set_runtime_info(SandboxRuntimeInfo {
        runtime_artifacts: RuntimeArtifactSet::from_overlaybd_image_configs(vec![
            runtime_config.clone()
        ]),
        ..Default::default()
    });
    let mut orchestrator = make_orchestrator_without_background_with_factory(
        InMemoryMetadataStore::new(),
        MockBackendFactory::with_behavior(Arc::clone(&behavior)),
    );
    Arc::get_mut(&mut orchestrator)
        .expect("orchestrator should be uniquely owned")
        .image_cache = Arc::clone(&image_cache);

    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[]))
        .await?;
    std::fs::remove_file(&source_config).expect("evict source config");
    image_cache.maintain().await.expect("run gc while running");
    assert!(commit_file.exists());

    orchestrator.pause_sandbox(created.id).await?;
    image_cache.maintain().await.expect("run gc while paused");
    assert!(commit_file.exists());

    behavior.set_source_config_paths(vec![runtime_config]);
    orchestrator
        .resume_sandbox(created.id, NewTimeout::UseExisting)
        .await?;
    image_cache.maintain().await.expect("run gc after resume");
    assert!(commit_file.exists());

    orchestrator.delete_sandbox(created.id).await?;
    image_cache.maintain().await.expect("run gc after delete");
    assert!(!commit_file.exists());
    Ok(())
}

#[tokio::test]
async fn vnc_socket_reports_backend_console() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(Arc::clone(&behavior)))
            .await;
    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[]))
        .await?;
    assert!(orchestrator.vnc_socket(created.id).await?.is_none());

    behavior.set_vnc_socket(PathBuf::from("/run/vnc.socket"));
    assert_eq!(
        orchestrator.vnc_socket(created.id).await?,
        Some(PathBuf::from("/run/vnc.socket"))
    );

    let missing = SandboxId::new();
    assert!(matches!(
        orchestrator.vnc_socket(missing).await,
        Err(OrchestratorError::SandboxNotFound(id)) if id == missing
    ));
    Ok(())
}

#[tokio::test]
async fn sandbox_network_policy_is_applied_and_persisted() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(Arc::clone(&behavior)))
            .await;
    let initial_policy = SandboxNetworkPolicy::new(
        false,
        BaseSandboxNetworkPolicy::Deny,
        SandboxNetworkEgressPolicy::new(
            Some(vec!["8.8.8.8".to_string()]),
            Some(vec!["203.0.113.0/24".to_string()]),
            Some(&["1.1.1.1".to_string()]),
        )
        .unwrap(),
    );
    let mut request = create_request(Some(60), &[]);
    request.network_policy = initial_policy.clone();

    let created = orchestrator.create_sandbox(request).await?;
    assert_eq!(created.network_policy, initial_policy);

    let updated_policy = SandboxNetworkPolicy::new(
        true,
        BaseSandboxNetworkPolicy::Allow,
        SandboxNetworkEgressPolicy::new(None, Some(vec!["198.51.100.0/24".to_string()]), None)
            .unwrap(),
    );
    let expected_policy = SandboxNetworkPolicy::new(
        false,
        BaseSandboxNetworkPolicy::Allow,
        SandboxNetworkEgressPolicy::new(None, Some(vec!["198.51.100.0/24".to_string()]), None)
            .unwrap(),
    );
    orchestrator
        .replace_sandbox_network_policy(created.id, updated_policy)
        .await?;
    assert_eq!(behavior.update_network_calls(), 1);

    let updated = orchestrator
        .get_sandbox(&created.id)
        .await?
        .expect("sandbox metadata should exist");
    assert_eq!(updated.network_policy, expected_policy);

    Ok(())
}

async fn wait_for_state(
    orchestrator: &Arc<TestOrchestrator>,
    sandbox_id: &SandboxId,
    expected: SandboxState,
) -> Result<SandboxMetadata> {
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let metadata = orchestrator
            .get_sandbox(sandbox_id)
            .await?
            .expect("sandbox metadata should exist while waiting for state");
        if metadata.state == expected {
            return Ok(metadata);
        }
        if std::time::Instant::now() >= deadline {
            return Err(OrchestratorError::InternalError(format!(
                "sandbox {} did not reach {:?}, final state: {:?}",
                sandbox_id, expected, metadata.state
            )));
        }
        sleep(STATE_POLL_INTERVAL).await;
    }
}

async fn assert_proxy_ready<S, F, P>(
    orchestrator: &Arc<TestOrchestrator<S, F, P>>,
    sandbox_id: &SandboxId,
) -> Result<()>
where
    S: MetadataStore + 'static,
    F: SandboxBackendFactory,
    P: SandboxPersister + 'static,
{
    let lookup = orchestrator.proxy_lookup_for(sandbox_id).await?;
    assert!(
        matches!(lookup, ProxyLookupResult::Ready(_)),
        "expected proxy lookup Ready for sandbox {sandbox_id}, got {lookup:?}"
    );
    Ok(())
}

async fn assert_proxy_paused<S, F, P>(
    orchestrator: &Arc<TestOrchestrator<S, F, P>>,
    sandbox_id: &SandboxId,
) -> Result<()>
where
    S: MetadataStore + 'static,
    F: SandboxBackendFactory,
    P: SandboxPersister + 'static,
{
    let expected = ProxyLookupResult::Paused { auto_resume: false };
    let actual = orchestrator.proxy_lookup_for(sandbox_id).await?;
    assert_eq!(actual, expected);
    Ok(())
}

async fn assert_proxy_not_found<S, F, P>(
    orchestrator: &Arc<TestOrchestrator<S, F, P>>,
    sandbox_id: &SandboxId,
) -> Result<()>
where
    S: MetadataStore + 'static,
    F: SandboxBackendFactory,
    P: SandboxPersister + 'static,
{
    let actual = orchestrator.proxy_lookup_for(sandbox_id).await?;
    assert_eq!(actual, ProxyLookupResult::NotFound);
    Ok(())
}

#[tokio::test]
async fn wait_for_transition_maps_none_to_not_found() {
    setup();
    let orchestrator = make_orchestrator_without_background(ScriptedWaitStore::with_wait(
        WaitScript::Return(Ok(None)),
    ));
    let sandbox_id = SandboxId::new();

    let err = orchestrator
        .wait_for_transition(sandbox_id, SandboxState::Resuming)
        .await
        .expect_err("none from store wait should map to not found");
    assert!(matches!(err, OrchestratorError::SandboxNotFound(_)));
}

#[tokio::test]
async fn wait_for_transition_maps_store_error() {
    setup();
    let orchestrator = make_orchestrator_without_background(ScriptedWaitStore::with_wait(
        WaitScript::Return(Err(StoreError::Backend {
            source: anyhow::anyhow!("forced wait error"),
        })),
    ));
    let sandbox_id = SandboxId::new();

    let err = orchestrator
        .wait_for_transition(sandbox_id, SandboxState::Pausing)
        .await
        .expect_err("store wait error should bubble as store operation failure");
    assert!(matches!(err, OrchestratorError::StoreOperationFailed(_)));
}

#[tokio::test]
async fn join_concurrent_pause_maps_killing_to_not_found() {
    setup();
    let sandbox_id = SandboxId::new();
    let orchestrator = make_orchestrator_without_background(ScriptedWaitStore::with_wait(
        WaitScript::Return(Ok(Some(SandboxMetadata {
            id: sandbox_id,
            state: SandboxState::Killing,
            ..Default::default()
        }))),
    ));

    let err = orchestrator
        .join_concurrent_pause(sandbox_id)
        .await
        .expect_err("killing after joined pause should map to not found");
    assert!(matches!(err, OrchestratorError::SandboxNotFound(_)));
}

#[tokio::test]
async fn join_concurrent_resume_maps_unexpected_state() {
    setup();
    let sandbox_id = SandboxId::new();
    let orchestrator = make_orchestrator_without_background(ScriptedWaitStore::with_wait(
        WaitScript::Return(Ok(Some(SandboxMetadata {
            id: sandbox_id,
            state: SandboxState::Creating,
            ..Default::default()
        }))),
    ));

    let err = orchestrator
        .join_concurrent_resume(sandbox_id, NewTimeout::None)
        .await
        .expect_err("unexpected joined resume state should map to invalid state");
    assert!(matches!(
        err,
        OrchestratorError::InvalidSandboxState {
            state: SandboxState::Creating,
            ..
        }
    ));
}

#[tokio::test]
async fn pause_resume_transitions_and_is_idempotent() -> Result<()> {
    setup();
    let orchestrator = make_orchestrator().await;
    let case_id = Uuid::now_v7().to_string();
    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[("case_id", case_id.as_str())]))
        .await?;
    let sandbox_id = created.id;
    assert_proxy_ready(&orchestrator, &sandbox_id).await?;
    assert_metrics_values(
        &orchestrator,
        1,
        0,
        1,
        0,
        created.resources.cpu_count,
        created.resources.memory_mib,
    )
    .await;

    orchestrator.pause_sandbox(sandbox_id).await?;
    assert_proxy_paused(&orchestrator, &sandbox_id).await?;

    let paused = orchestrator
        .get_sandbox(&sandbox_id)
        .await?
        .expect("sandbox metadata should exist after pause");
    assert_eq!(paused.state, SandboxState::Paused);
    assert_eq!(
        paused
            .user_metadata
            .as_ref()
            .and_then(|metadata| metadata.get("case_id"))
            .map(String::as_str),
        Some(case_id.as_str())
    );
    assert!(
        paused.paused_state.is_some(),
        "paused sandbox should persist paused state"
    );
    assert_metrics_values(&orchestrator, 1, 0, 0, 0, 0, 0).await;

    // Calling pause again while already paused should be idempotent.
    orchestrator.pause_sandbox(sandbox_id).await?;

    // keep_alive_for only supports RUNNING sandboxes.
    let keep_alive_error = orchestrator
        .keep_alive_for(sandbox_id, Some(Duration::from_secs(10)), true)
        .await
        .expect_err("keep_alive_for on paused sandbox should fail");
    assert!(matches!(
        keep_alive_error,
        OrchestratorError::InvalidSandboxState {
            state: SandboxState::Paused,
            ..
        }
    ));

    let resumed_metadata = orchestrator
        .resume_sandbox(sandbox_id, NewTimeout::Set(Duration::from_secs(90)))
        .await?;
    assert_eq!(resumed_metadata.state, SandboxState::Running);
    assert_eq!(resumed_metadata.timeout, Some(Duration::from_secs(90)));

    let resumed = orchestrator
        .get_sandbox(&sandbox_id)
        .await?
        .expect("sandbox metadata should exist after resume");
    assert_eq!(resumed.state, SandboxState::Running);
    assert_proxy_ready(&orchestrator, &sandbox_id).await?;
    assert_metrics_values(
        &orchestrator,
        1,
        0,
        1,
        0,
        created.resources.cpu_count,
        created.resources.memory_mib,
    )
    .await;

    // Calling resume again while already running should be idempotent.
    let resumed_metadata = orchestrator
        .resume_sandbox(sandbox_id, NewTimeout::Set(Duration::from_secs(120)))
        .await?;
    assert_eq!(resumed_metadata.state, SandboxState::Running);
    assert_eq!(resumed_metadata.timeout, Some(Duration::from_secs(120)));

    orchestrator.delete_sandbox(sandbox_id).await?;
    assert!(orchestrator.get_sandbox(&sandbox_id).await?.is_none());
    assert_proxy_not_found(&orchestrator, &sandbox_id).await?;
    assert_metrics_values(&orchestrator, 1, 0, 0, 0, 0, 0).await;

    Ok(())
}

#[tokio::test]
async fn pause_terminal_failure_removes_sandbox_and_metrics() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    behavior.push_action(
        MockOperation::Pause,
        MockAction::FailTerminal {
            message: "restack succeeded but snapshot staging failed".to_string(),
        },
    );
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(behavior)).await;
    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[]))
        .await?;
    let sandbox_id = created.id;

    let err = orchestrator
        .pause_sandbox(sandbox_id)
        .await
        .expect_err("pause should fail terminally");
    assert!(matches!(
        err,
        OrchestratorError::SandboxOperationFailed {
            operation: SandboxOperation::Pause,
            ..
        }
    ));

    assert!(
        orchestrator.get_sandbox(&sandbox_id).await?.is_none(),
        "terminal pause failure should remove sandbox metadata"
    );
    assert_proxy_not_found(&orchestrator, &sandbox_id).await?;
    assert_metrics_values(&orchestrator, 1, 0, 0, 0, 0, 0).await;
    Ok(())
}

#[tokio::test]
async fn pause_removes_handle_less_running_sandbox_and_releases_metrics() -> Result<()> {
    setup();
    let orchestrator = make_orchestrator().await;
    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[("team", "missing-handle")]))
        .await?;
    let sandbox_id = created.id;

    assert_proxy_ready(&orchestrator, &sandbox_id).await?;
    assert_metrics_values(
        &orchestrator,
        1,
        0,
        1,
        0,
        created.resources.cpu_count,
        created.resources.memory_mib,
    )
    .await;

    let removed = orchestrator.sandboxes.write().await.remove(&sandbox_id);
    assert!(
        removed.is_some(),
        "created sandbox should have a registered runtime handle"
    );

    let err = orchestrator
        .pause_sandbox(sandbox_id)
        .await
        .expect_err("pause should fail when persisted running sandbox has no handle");
    assert!(matches!(err, OrchestratorError::SandboxNotFound(_)));

    assert!(
        orchestrator.get_sandbox(&sandbox_id).await?.is_none(),
        "handle-less running sandbox should be removed from the store"
    );
    assert_proxy_not_found(&orchestrator, &sandbox_id).await?;
    assert_metrics_values(&orchestrator, 1, 0, 0, 0, 0, 0).await;

    Ok(())
}

#[tokio::test]
async fn pause_persists_before_publishing_paused_metadata() -> Result<()> {
    setup();
    let persister = RecordingPersister::default();
    let orchestrator = make_orchestrator_without_background_with_factory_and_persister(
        InMemoryMetadataStore::new(),
        MockBackendFactory::new(),
        persister.clone(),
    );
    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[("team", "pause-persist")]))
        .await?;

    orchestrator.pause_sandbox(created.id).await?;

    assert_eq!(
        persister.calls(),
        vec![
            RecordingCall::PrepareRuntimeRoot,
            RecordingCall::PersistPaused
        ]
    );
    let metadata = orchestrator
        .get_sandbox(&created.id)
        .await?
        .expect("metadata should remain after pause");
    assert_eq!(metadata.state, SandboxState::Paused);
    Ok(())
}

#[tokio::test]
async fn pause_persistence_failure_rolls_back_to_running() -> Result<()> {
    setup();
    let persister = RecordingPersister::default();
    persister.fail_next(RecordingCall::PersistPaused);
    let orchestrator = make_orchestrator_without_background_with_factory_and_persister(
        InMemoryMetadataStore::new(),
        MockBackendFactory::new(),
        persister.clone(),
    );
    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[("team", "pause-persist-fail")]))
        .await?;

    let err = orchestrator
        .pause_sandbox(created.id)
        .await
        .expect_err("pause should fail when persisted paused state cannot be written");

    assert!(matches!(err, OrchestratorError::InternalError(_)));
    assert_eq!(
        persister.calls(),
        vec![
            RecordingCall::PrepareRuntimeRoot,
            RecordingCall::PersistPaused,
            RecordingCall::DeleteRecord,
        ]
    );
    let metadata = orchestrator
        .get_sandbox(&created.id)
        .await?
        .expect("metadata should remain after pause persistence failure");
    assert_eq!(metadata.state, SandboxState::Running);
    assert!(metadata.paused_state.is_none());
    assert_proxy_ready(&orchestrator, &created.id).await?;
    assert_metrics_values(
        &orchestrator,
        1,
        0,
        1,
        0,
        created.resources.cpu_count,
        created.resources.memory_mib,
    )
    .await;
    Ok(())
}

#[tokio::test]
async fn forced_pause_persistence_failure_stops_sandbox() -> Result<()> {
    setup();
    let persister = RecordingPersister::default();
    persister.fail_next(RecordingCall::PersistPaused);
    let behavior = Arc::new(MockBehavior::new());
    let orchestrator = make_orchestrator_without_background_with_factory_and_persister(
        InMemoryMetadataStore::new(),
        MockBackendFactory::with_behavior(behavior.clone()),
        persister,
    );
    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[]))
        .await?;

    let err = orchestrator
        .pause_sandbox_inner(created.id, true)
        .await
        .expect_err("a forced pause should return the persistence error");

    assert!(err.to_string().contains("forced persist_paused failure"));
    assert_eq!(behavior.stop_calls(), 1);
    assert_proxy_not_found(&orchestrator, &created.id).await?;
    Ok(())
}

#[tokio::test]
async fn runtime_directory_failure_does_not_start_a_vm() -> Result<()> {
    setup();
    let persister = RecordingPersister::default();
    persister.fail_next(RecordingCall::PrepareRuntimeRoot);
    let behavior = Arc::new(MockBehavior::new());
    let orchestrator = make_orchestrator_without_background_with_factory_and_persister(
        InMemoryMetadataStore::new(),
        MockBackendFactory::with_behavior(behavior.clone()),
        persister,
    );
    assert!(orchestrator
        .create_sandbox(create_request(Some(60), &[]))
        .await
        .is_err());
    assert!(orchestrator.store.list().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn capture_snapshot_returns_snapshot_and_preserves_running_sandbox() -> Result<()> {
    setup();
    let orchestrator = make_orchestrator().await;
    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[("team", "snapshot-success")]))
        .await?;
    let sandbox_id = created.id;

    let snapshot_id = crate::snapshot::SnapshotId::generate();
    let result = orchestrator
        .capture_snapshot(
            sandbox_id,
            snapshot_id.clone(),
            crate::snapshot::SnapshotPlacement::Distributed,
        )
        .await?;
    assert_eq!(result.metadata.id, sandbox_id);
    assert_eq!(result.metadata.state, SandboxState::Running);
    assert_eq!(result.captured_snapshot.id(), &snapshot_id);

    let persisted = orchestrator
        .get_sandbox(&sandbox_id)
        .await?
        .expect("sandbox metadata should still exist after snapshot capture");
    assert_eq!(persisted.state, SandboxState::Running);
    assert_proxy_ready(&orchestrator, &sandbox_id).await?;
    assert_metrics_values(
        &orchestrator,
        1,
        0,
        1,
        0,
        created.resources.cpu_count,
        created.resources.memory_mib,
    )
    .await;

    orchestrator.delete_sandbox(sandbox_id).await?;
    Ok(())
}

#[tokio::test]
async fn capture_snapshot_recoverable_failure_rolls_back_to_running_and_allows_retry() -> Result<()>
{
    setup();
    let behavior = Arc::new(MockBehavior::new());
    behavior.push_action(
        MockOperation::Snapshot,
        MockAction::Fail {
            message: "snapshot staging failed".to_string(),
        },
    );
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(behavior)).await;
    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[("team", "snapshot-retry")]))
        .await?;
    let sandbox_id = created.id;
    let baseline_metrics = current_metrics(&orchestrator).await;

    let err = orchestrator
        .capture_snapshot(
            sandbox_id,
            crate::snapshot::SnapshotId::generate(),
            crate::snapshot::SnapshotPlacement::Distributed,
        )
        .await
        .expect_err("recoverable snapshot failure should be returned to the caller");
    assert!(matches!(
        err,
        OrchestratorError::SandboxOperationFailed {
            operation: SandboxOperation::Snapshot,
            ..
        }
    ));

    let persisted = orchestrator
        .get_sandbox(&sandbox_id)
        .await?
        .expect("sandbox metadata should remain after recoverable snapshot failure");
    assert_eq!(persisted.state, SandboxState::Running);
    assert_proxy_ready(&orchestrator, &sandbox_id).await?;
    assert_metrics_snapshot(&orchestrator, &baseline_metrics).await;

    let snapshot_id = crate::snapshot::SnapshotId::generate();
    let retry = orchestrator
        .capture_snapshot(
            sandbox_id,
            snapshot_id.clone(),
            crate::snapshot::SnapshotPlacement::Distributed,
        )
        .await?;
    assert_eq!(retry.metadata.state, SandboxState::Running);
    assert_eq!(retry.captured_snapshot.id(), &snapshot_id);

    orchestrator.delete_sandbox(sandbox_id).await?;
    Ok(())
}

#[tokio::test]
async fn capture_snapshot_terminal_failure_stops_and_removes_sandbox() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    behavior.push_action(
        MockOperation::Snapshot,
        MockAction::FailTerminal {
            message: "snapshot failed after sealing the upper layer".into(),
        },
    );
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(Arc::clone(&behavior)))
            .await;
    let sandbox = orchestrator
        .create_sandbox(create_request(Some(60), &[]))
        .await?;

    let error = orchestrator
        .capture_snapshot(
            sandbox.id,
            crate::snapshot::SnapshotId::generate(),
            crate::snapshot::SnapshotPlacement::Distributed,
        )
        .await
        .expect_err("terminal capture failure must reach the caller");
    assert!(matches!(
        error,
        OrchestratorError::SandboxOperationFailed {
            operation: SandboxOperation::Snapshot,
            ..
        }
    ));
    assert_eq!(behavior.stop_calls(), 1);
    assert!(orchestrator.get_sandbox(&sandbox.id).await?.is_none());
    assert_proxy_not_found(&orchestrator, &sandbox.id).await?;
    assert_metrics_values(&orchestrator, 1, 0, 0, 0, 0, 0).await;
    Ok(())
}

#[tokio::test]
async fn capture_snapshot_without_runtime_handle_removes_sandbox_and_releases_metrics() -> Result<()>
{
    setup();
    let orchestrator = make_orchestrator().await;
    let created = orchestrator
        .create_sandbox(create_request(
            Some(60),
            &[("team", "snapshot-missing-handle")],
        ))
        .await?;
    let sandbox_id = created.id;
    assert_proxy_ready(&orchestrator, &sandbox_id).await?;
    assert_metrics_values(
        &orchestrator,
        1,
        0,
        1,
        0,
        created.resources.cpu_count,
        created.resources.memory_mib,
    )
    .await;

    let removed = orchestrator.sandboxes.write().await.remove(&sandbox_id);
    assert!(
        removed.is_some(),
        "created sandbox should have a registered runtime handle"
    );

    let err = orchestrator
        .capture_snapshot(
            sandbox_id,
            crate::snapshot::SnapshotId::generate(),
            crate::snapshot::SnapshotPlacement::Distributed,
        )
        .await
        .expect_err("capture_snapshot should fail when persisted running sandbox has no handle");
    assert!(matches!(err, OrchestratorError::SandboxNotFound(_)));

    assert!(
        orchestrator.get_sandbox(&sandbox_id).await?.is_none(),
        "handle-less running sandbox should be removed from the store"
    );
    assert_proxy_not_found(&orchestrator, &sandbox_id).await?;
    assert_metrics_values(&orchestrator, 1, 0, 0, 0, 0, 0).await;
    Ok(())
}

#[tokio::test]
async fn capture_snapshot_rejects_non_running_states() -> Result<()> {
    setup();
    let orchestrator = make_orchestrator().await;
    let created = orchestrator
        .create_sandbox(create_request(
            Some(60),
            &[("team", "snapshot-invalid-state")],
        ))
        .await?;
    let sandbox_id = created.id;
    orchestrator.pause_sandbox(sandbox_id).await?;

    let err = orchestrator
        .capture_snapshot(
            sandbox_id,
            crate::snapshot::SnapshotId::generate(),
            crate::snapshot::SnapshotPlacement::Distributed,
        )
        .await
        .expect_err("capture_snapshot should reject paused sandboxes");
    assert!(matches!(
        err,
        OrchestratorError::InvalidSandboxState {
            sandbox_id: id,
            state: SandboxState::Paused,
        } if id == sandbox_id
    ));

    Ok(())
}

#[tokio::test]
async fn capture_snapshot_maps_killing_state_to_not_found() -> Result<()> {
    setup();
    let orchestrator = make_orchestrator().await;
    let sandbox_id = SandboxId::new();
    orchestrator
        .set_metadata_state_for_test(sandbox_id, SandboxState::Killing)
        .await?;

    let err = orchestrator
        .capture_snapshot(
            sandbox_id,
            crate::snapshot::SnapshotId::generate(),
            crate::snapshot::SnapshotPlacement::Distributed,
        )
        .await
        .expect_err("capture_snapshot should treat killing sandboxes as gone");
    assert!(matches!(err, OrchestratorError::SandboxNotFound(id) if id == sandbox_id));

    Ok(())
}

#[tokio::test]
async fn resume_sandbox_build_failure_does_not_subtract_metrics_that_were_never_added() -> Result<()>
{
    setup();
    let behavior = Arc::new(MockBehavior::new());
    behavior.push_action(
        MockOperation::BuildFromSnapshot,
        MockAction::Fail {
            message: "resume build failed".to_string(),
        },
    );
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(behavior)).await;

    let running = orchestrator
        .create_sandbox(create_request(Some(60), &[]))
        .await?;

    let paused_id = SandboxId::new();
    orchestrator
        .store
        .add(SandboxMetadata {
            id: paused_id,
            state: SandboxState::Paused,
            paused_state: Some(test_paused_state().clone()),
            ..Default::default()
        })
        .await?;

    // Capture the baseline *after* introducing the paused sandbox so the
    // expected snapshot reflects its paused_* contribution; the test then
    // asserts that a failed resume leaves both running and paused
    // contributions untouched.
    let baseline_metrics = current_metrics(&orchestrator).await;

    let err = orchestrator
        .resume_sandbox(paused_id, NewTimeout::None)
        .await
        .expect_err("resume should fail when building from paused state fails");
    assert!(matches!(
        err,
        OrchestratorError::SandboxOperationFailed {
            operation: SandboxOperation::Build,
            ..
        }
    ));

    assert_metrics_snapshot(&orchestrator, &baseline_metrics).await;

    let still_running = orchestrator
        .get_sandbox(&running.id)
        .await?
        .expect("baseline running sandbox should remain present");
    assert_eq!(still_running.state, SandboxState::Running);
    Ok(())
}

#[tokio::test]
async fn orchestrator_proxy_lookup_tracks_create_pause_resume_delete_lifecycle() -> Result<()> {
    setup();
    let orchestrator = make_orchestrator().await;
    let case_id = Uuid::now_v7().to_string();
    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[("case_id", case_id.as_str())]))
        .await?;
    let sandbox_id = created.id;
    assert_metrics_values(
        &orchestrator,
        1,
        0,
        1,
        0,
        created.resources.cpu_count,
        created.resources.memory_mib,
    )
    .await;
    assert_proxy_ready(&orchestrator, &sandbox_id).await?;

    orchestrator.pause_sandbox(sandbox_id).await?;
    assert_metrics_values(&orchestrator, 1, 0, 0, 0, 0, 0).await;
    assert_proxy_paused(&orchestrator, &sandbox_id).await?;

    orchestrator
        .resume_sandbox(sandbox_id, NewTimeout::UseExisting)
        .await?;
    assert_metrics_values(
        &orchestrator,
        1,
        0,
        1,
        0,
        created.resources.cpu_count,
        created.resources.memory_mib,
    )
    .await;
    assert_proxy_ready(&orchestrator, &sandbox_id).await?;

    orchestrator.delete_sandbox(sandbox_id).await?;
    assert_metrics_values(&orchestrator, 1, 0, 0, 0, 0, 0).await;
    assert_proxy_not_found(&orchestrator, &sandbox_id).await?;

    Ok(())
}

// ── Concurrent state-modification tests ──────────────────────────────────────
//
// These tests exercise the wait-for-transitional-state logic in
// `pause_sandbox`, `resume_sandbox`, `delete_sandbox`, and `keep_alive_for`.
// Multiple tasks race to modify the same sandbox concurrently; the orchestrator
// must serialise the operations correctly and return consistent results to every
// caller rather than returning stale/incorrect states or errors.

/// Spawning N concurrent `pause_sandbox` calls on the same running sandbox
/// must result in every caller receiving `Ok(())` and the sandbox ending up in
/// the `Paused` state exactly once.
#[tokio::test]
async fn orchestrator_concurrent_pause_calls_all_succeed() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    behavior.push_action(
        MockOperation::Stop,
        MockAction::SucceedAfter(Duration::from_millis(200)),
    );
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(behavior)).await;
    let case_id = Uuid::now_v7().to_string();
    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[("case_id", case_id.as_str())]))
        .await?;
    let sandbox_id = created.id;
    assert_metrics_values(
        &orchestrator,
        1,
        0,
        1,
        0,
        created.resources.cpu_count,
        created.resources.memory_mib,
    )
    .await;

    // Spawn 3 concurrent pause calls.  At most one will win the
    // Running → Pausing CAS; the others will detect the Pausing state and
    // wait until the winner finishes, then observe Paused and return Ok(()).
    const N: usize = 3;
    let handles: Vec<_> = (0..N)
        .map(|_| {
            let orch = Arc::clone(&orchestrator);
            let id = sandbox_id;
            tokio::spawn(async move { orch.pause_sandbox(id).await })
        })
        .collect();

    for (i, handle) in handles.into_iter().enumerate() {
        handle
            .await
            .unwrap_or_else(|e| panic!("pause task {i} panicked: {e}"))
            .unwrap_or_else(|e| panic!("concurrent pause call {i} failed: {e}"));
    }

    // All callers returned Ok(()); the sandbox must now be Paused.
    let metadata = orchestrator
        .get_sandbox(&sandbox_id)
        .await?
        .expect("sandbox should still exist after concurrent pauses");
    assert_eq!(
        metadata.state,
        SandboxState::Paused,
        "sandbox should be Paused after all concurrent pause calls complete"
    );
    assert_metrics_values(&orchestrator, 1, 0, 0, 0, 0, 0).await;
    assert_proxy_paused(&orchestrator, &sandbox_id).await?;

    orchestrator.delete_sandbox(sandbox_id).await?;
    assert!(orchestrator.get_sandbox(&sandbox_id).await?.is_none());
    assert_metrics_values(&orchestrator, 1, 0, 0, 0, 0, 0).await;
    assert_proxy_not_found(&orchestrator, &sandbox_id).await?;

    Ok(())
}

/// Spawning N concurrent `resume_sandbox` calls on the same paused sandbox
/// must result in every caller receiving metadata with state `Running` and the
/// sandbox ending up running.
#[tokio::test]
async fn orchestrator_concurrent_resume_calls_all_return_running() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    behavior.push_action(
        MockOperation::BuildFromSnapshot,
        MockAction::SucceedAfter(Duration::from_millis(200)),
    );
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(behavior)).await;
    let case_id = Uuid::now_v7().to_string();
    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[("case_id", case_id.as_str())]))
        .await?;
    let sandbox_id = created.id;
    assert_metrics_values(
        &orchestrator,
        1,
        0,
        1,
        0,
        created.resources.cpu_count,
        created.resources.memory_mib,
    )
    .await;

    // Put the sandbox into Paused state first.
    orchestrator.pause_sandbox(sandbox_id).await?;
    assert_metrics_values(&orchestrator, 1, 0, 0, 0, 0, 0).await;
    assert_eq!(
        orchestrator.get_sandbox(&sandbox_id).await?.unwrap().state,
        SandboxState::Paused
    );

    // Spawn 3 concurrent resume calls, each requesting the same timeout.
    const N: usize = 3;
    let handles: Vec<_> = (0..N)
        .map(|_| {
            let orch = Arc::clone(&orchestrator);
            let id = sandbox_id;
            tokio::spawn(async move { orch.resume_sandbox(id, NewTimeout::UseExisting).await })
        })
        .collect();

    for (i, handle) in handles.into_iter().enumerate() {
        let metadata = handle
            .await
            .unwrap_or_else(|e| panic!("resume task {i} panicked: {e}"))
            .unwrap_or_else(|e| panic!("concurrent resume call {i} failed: {e}"));

        assert!(
            matches!(metadata.state, SandboxState::Running),
            "resume call {i} should return running metadata"
        );
    }

    // The sandbox must be Running after all callers complete.
    let final_state = wait_for_state(&orchestrator, &sandbox_id, SandboxState::Running)
        .await?
        .state;
    assert_eq!(
        final_state,
        SandboxState::Running,
        "sandbox should be Running after all concurrent resume calls complete"
    );
    assert_metrics_values(
        &orchestrator,
        1,
        0,
        1,
        0,
        created.resources.cpu_count,
        created.resources.memory_mib,
    )
    .await;
    assert_proxy_ready(&orchestrator, &sandbox_id).await?;

    orchestrator.delete_sandbox(sandbox_id).await?;
    assert!(orchestrator.get_sandbox(&sandbox_id).await?.is_none());
    assert_metrics_values(&orchestrator, 1, 0, 0, 0, 0, 0).await;
    assert_proxy_not_found(&orchestrator, &sandbox_id).await?;

    Ok(())
}

/// Spawning N concurrent `delete_sandbox` calls on the same sandbox must
/// result in every caller returning `Ok(())` or `SandboxNotFound`, and
/// the sandbox being absent afterwards.
#[tokio::test]
async fn orchestrator_concurrent_delete_calls_are_idempotent() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    behavior.push_action(
        MockOperation::Stop,
        MockAction::SucceedAfter(Duration::from_millis(200)),
    );
    let stopping = Arc::new(tokio::sync::Notify::new());
    let notify = stopping.clone();
    behavior.set_on_operation(MockOperation::Stop, Arc::new(move || notify.notify_one()));
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(behavior.clone())).await;
    let case_id = Uuid::now_v7().to_string();
    let mut request = create_request(Some(60), &[("case_id", case_id.as_str())]);
    request
        .volume_mounts
        .insert("/data".to_owned(), "volume".to_owned());
    let created = orchestrator.create_sandbox(request).await?;
    let sandbox_id = created.id;
    assert_metrics_values(
        &orchestrator,
        1,
        0,
        1,
        0,
        created.resources.cpu_count,
        created.resources.memory_mib,
    )
    .await;

    // Cancel the first request while stop is pending. Its owned cleanup must
    // finish, and other deleters must not remove metadata in the meantime.
    let first = {
        let orchestrator = orchestrator.clone();
        tokio::spawn(async move { orchestrator.delete_sandbox(sandbox_id).await })
    };
    tokio::time::timeout(Duration::from_secs(2), stopping.notified())
        .await
        .unwrap();
    first.abort();

    // Spawn 3 concurrent delete calls.
    const N: usize = 3;
    let handles: Vec<_> = (0..N)
        .map(|_| {
            let orch = Arc::clone(&orchestrator);
            let id = sandbox_id;
            tokio::spawn(async move { orch.delete_sandbox(id).await })
        })
        .collect();

    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        orchestrator.get_sandbox(&sandbox_id).await?.unwrap().state,
        SandboxState::Killing
    );
    for (i, handle) in handles.into_iter().enumerate() {
        let outcome = handle
            .await
            .unwrap_or_else(|e| panic!("delete task {i} panicked: {e}"));
        // The first caller performs the real teardown and returns Ok(()).
        // Later callers may find the sandbox already gone and receive
        // SandboxNotFound — that is also an acceptable outcome.
        assert!(
            outcome.is_ok() || matches!(outcome, Err(OrchestratorError::SandboxNotFound(_))),
            "concurrent delete {i} should succeed or report SandboxNotFound, got: {outcome:?}"
        );
    }

    // Sandbox must be gone after all callers complete.
    assert!(
        orchestrator.get_sandbox(&sandbox_id).await?.is_none(),
        "sandbox should be removed after concurrent deletes complete"
    );
    assert_metrics_values(&orchestrator, 1, 0, 0, 0, 0, 0).await;
    assert_proxy_not_found(&orchestrator, &sandbox_id).await?;
    assert_eq!(behavior.stop_calls(), 1);

    Ok(())
}

/// `keep_alive_for` called concurrently with `resume_sandbox` must never
/// surface transitional states to the caller.
///
/// Accepted outcomes:
/// - `Ok(_)` — `keep_alive_for` saw `Running` (or waited and observed
///   `Running` after the resume completed).
/// - `Err(InvalidSandboxState { state: Paused })` — `keep_alive_for` ran
///   before `resume_sandbox` had a chance to set `Resuming`; the sandbox was
///   still paused.
///
/// Forbidden outcome:
/// - `Err(InvalidSandboxState { state: Resuming })` — means `keep_alive_for`
///   returned without waiting.
#[tokio::test]
async fn orchestrator_keep_alive_during_resume_never_reports_resuming_state() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    behavior.push_action(
        MockOperation::BuildFromSnapshot,
        MockAction::SucceedAfter(Duration::from_millis(200)),
    );
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(behavior)).await;
    let case_id = Uuid::now_v7().to_string();
    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[("case_id", case_id.as_str())]))
        .await?;
    let sandbox_id = created.id;

    orchestrator.pause_sandbox(sandbox_id).await?;
    assert_metrics_values(&orchestrator, 1, 0, 0, 0, 0, 0).await;

    // Race resume_sandbox against keep_alive_for.  The exact winner of the
    // race is non-deterministic, but the forbidden outcome is clear.
    let orch_resume = Arc::clone(&orchestrator);
    let orch_ka = Arc::clone(&orchestrator);

    let resume_handle = tokio::spawn(async move {
        orch_resume
            .resume_sandbox(sandbox_id, NewTimeout::UseExisting)
            .await
    });
    let keep_alive_handle = tokio::spawn(async move {
        orch_ka
            .keep_alive_for(sandbox_id, Some(Duration::from_secs(120)), true)
            .await
    });

    let (resume_result, ka_result) = tokio::join!(resume_handle, keep_alive_handle);

    resume_result
        .expect("resume task should not panic")
        .expect("resume_sandbox should always succeed");

    let ka_outcome = ka_result.expect("keep_alive task should not panic");

    // The one outcome that must NEVER happen: returning Resuming as the
    // conflicting state.  Without the fix this would be returned because
    // keep_alive_for did not wait for the Resuming transition.
    if let Err(ref e) = ka_outcome {
        assert!(
            !matches!(
                e,
                OrchestratorError::InvalidSandboxState {
                    state: SandboxState::Resuming,
                    ..
                }
            ),
            "keep_alive_for must not return InvalidSandboxState{{Resuming}}; \
             it should wait for the transition to complete instead"
        );
    }

    // After both futures settle the sandbox must be Running.
    let final_state = orchestrator
        .get_sandbox(&sandbox_id)
        .await?
        .expect("sandbox should still exist")
        .state;
    assert_eq!(
        final_state,
        SandboxState::Running,
        "sandbox must be Running after resume completes"
    );
    assert_metrics_values(
        &orchestrator,
        1,
        0,
        1,
        0,
        created.resources.cpu_count,
        created.resources.memory_mib,
    )
    .await;
    assert_proxy_ready(&orchestrator, &sandbox_id).await?;

    orchestrator.delete_sandbox(sandbox_id).await?;
    assert!(orchestrator.get_sandbox(&sandbox_id).await?.is_none());
    assert_metrics_values(&orchestrator, 1, 0, 0, 0, 0, 0).await;
    assert_proxy_not_found(&orchestrator, &sandbox_id).await?;

    Ok(())
}

/// Calling `delete_sandbox` concurrently with an in-progress `pause_sandbox`
/// must be safe: the delete waits for the pause to leave its `Pausing`
/// transitional state before acquiring `Killing`, so the two operations
/// never corrupt each other's state writes.
///
/// The invariant under test: regardless of which operation wins the race, the
/// sandbox is cleanly removed by the time both futures complete.
#[tokio::test]
async fn orchestrator_delete_during_pause_completes_cleanly() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    behavior.push_action(
        MockOperation::Pause,
        MockAction::SucceedAfter(Duration::from_millis(200)),
    );
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(behavior)).await;
    let case_id = Uuid::now_v7().to_string();
    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[("case_id", case_id.as_str())]))
        .await?;
    let sandbox_id = created.id;
    assert_metrics_values(
        &orchestrator,
        1,
        0,
        1,
        0,
        created.resources.cpu_count,
        created.resources.memory_mib,
    )
    .await;

    // Race pause and delete against each other.
    let orch_pause = Arc::clone(&orchestrator);
    let orch_delete = Arc::clone(&orchestrator);

    let pause_handle = tokio::spawn(async move { orch_pause.pause_sandbox(sandbox_id).await });
    let delete_handle = tokio::spawn(async move { orch_delete.delete_sandbox(sandbox_id).await });

    let (pause_result, delete_result) = tokio::join!(pause_handle, delete_handle);

    // The pause may succeed (if it finished before delete took over) or fail
    // with SandboxNotFound (if delete transitioned to Killing first).  Both
    // outcomes are acceptable — what matters is that neither panics and that
    // delete always succeeds.
    let pause_outcome = pause_result.expect("pause task should not panic");
    assert!(
        pause_outcome.is_ok()
            || matches!(
                pause_outcome,
                Err(OrchestratorError::SandboxNotFound(_))
            ),
        "pause during delete should either succeed or report SandboxNotFound, got: {pause_outcome:?}"
    );

    delete_result
        .expect("delete task should not panic")
        .expect("delete_sandbox must always succeed in this race");

    // The sandbox must be absent regardless of which operation won.
    assert!(
        orchestrator.get_sandbox(&sandbox_id).await?.is_none(),
        "sandbox should be removed after concurrent pause+delete complete"
    );
    assert_metrics_values(&orchestrator, 1, 0, 0, 0, 0, 0).await;
    assert_proxy_not_found(&orchestrator, &sandbox_id).await?;

    Ok(())
}

#[tokio::test]
async fn orchestrator_unknown_sandbox_behaviors() -> Result<()> {
    setup();
    let orchestrator = make_orchestrator().await;

    let missing_id = SandboxId::new();

    let got = orchestrator.get_sandbox(&missing_id).await?;
    assert!(
        got.is_none(),
        "get_sandbox should return None for unknown id"
    );

    let keep_alive_err = orchestrator
        .keep_alive_for(missing_id, Some(Duration::from_secs(10)), true)
        .await
        .expect_err("keep_alive_for should fail for unknown sandbox");
    assert!(matches!(
        keep_alive_err,
        OrchestratorError::SandboxNotFound(_)
    ));

    let pause_err = orchestrator
        .pause_sandbox(missing_id)
        .await
        .expect_err("pause_sandbox should fail for unknown sandbox");
    assert!(matches!(pause_err, OrchestratorError::SandboxNotFound(_)));

    let resume_err = orchestrator
        .resume_sandbox(missing_id, NewTimeout::None)
        .await
        .expect_err("resume_sandbox should fail for unknown sandbox");
    assert!(matches!(resume_err, OrchestratorError::SandboxNotFound(_)));

    let err = orchestrator
        .delete_sandbox(missing_id)
        .await
        .expect_err("deleting unknown sandbox should fail");

    assert!(matches!(err, OrchestratorError::SandboxNotFound(_)));

    Ok(())
}

#[tokio::test]
async fn orchestrator_list_empty_returns_empty() -> Result<()> {
    setup();
    let orchestrator = make_orchestrator().await;

    let all = orchestrator.list_sandboxes().await?;
    assert!(
        all.is_empty(),
        "empty store should return empty sandbox list"
    );

    let filtered = orchestrator
        .list_sandboxes_filtered(SandboxListFilter {
            states: Some(vec![SandboxState::Running]),
            ..SandboxListFilter::matches_all()
        })
        .await?;
    assert!(
        filtered.is_empty(),
        "empty store should return empty filtered sandbox list"
    );

    Ok(())
}

#[tokio::test]
async fn volume_deletion_stop_failure_preserves_runtime_for_retry() -> Result<()> {
    for builder in [false, true] {
        let behavior = Arc::new(MockBehavior::new());
        for _ in 0..2 {
            behavior.push_action(
                MockOperation::Stop,
                MockAction::Fail {
                    message: "stop failed".to_owned(),
                },
            );
        }
        let thawed = Arc::new(AtomicBool::new(false));
        let thawed_hook = thawed.clone();
        behavior.set_on_operation(
            MockOperation::ThawVolumes,
            Arc::new(move || {
                thawed_hook.store(true, Ordering::SeqCst);
            }),
        );
        let orchestrator =
            make_orchestrator_with_factory(MockBackendFactory::with_behavior(behavior)).await;
        let mut request = create_request(Some(60), &[]);
        request
            .volume_mounts
            .insert("/data".to_owned(), "volume".to_owned());
        let id = if builder {
            orchestrator
                .create_template_builder(SandboxId::new(), request)
                .await?
                .id
        } else {
            orchestrator.create_sandbox(request).await?.id
        };
        assert!(orchestrator.delete_sandbox(id).await.is_err());
        assert!(!thawed.load(Ordering::SeqCst));
        assert_eq!(
            orchestrator
                .get_sandbox(&id)
                .await?
                .expect("Killing record")
                .state,
            SandboxState::Killing
        );
        assert!(orchestrator.sandboxes.read().await.get(&id).is_some());
        assert!(orchestrator.delete_sandbox(id).await.is_err());
        assert_eq!(
            orchestrator
                .get_sandbox(&id)
                .await?
                .expect("Killing record")
                .state,
            SandboxState::Killing
        );
        orchestrator.delete_sandbox(id).await?;
        assert!(orchestrator.get_sandbox(&id).await?.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn volume_deletion_capture_failure_preserves_runtime() -> Result<()> {
    let behavior = Arc::new(MockBehavior::new());
    behavior.push_action(
        MockOperation::SnapshotVolumes,
        MockAction::Fail {
            message: "freeze or seal failed".to_owned(),
        },
    );
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(behavior.clone())).await;
    let mut request = create_request(Some(60), &[]);
    request
        .volume_mounts
        .insert("/data".to_owned(), "volume".to_owned());
    let sandbox = orchestrator.create_sandbox(request).await?;
    let result = orchestrator.delete_sandbox(sandbox.id).await;
    assert!(result.is_err());
    assert_eq!(behavior.stop_calls(), 0);
    assert_eq!(
        orchestrator.get_sandbox(&sandbox.id).await?.unwrap().state,
        SandboxState::Running
    );
    assert!(matches!(
        orchestrator.proxy_lookup_for(&sandbox.id).await?,
        ProxyLookupResult::Ready(_)
    ));
    orchestrator.delete_sandbox(sandbox.id).await?;
    Ok(())
}

#[tokio::test]
async fn forced_volume_deletion_capture_failure_stops_sandbox() -> Result<()> {
    let behavior = Arc::new(MockBehavior::new());
    behavior.push_action(
        MockOperation::SnapshotVolumes,
        MockAction::Fail {
            message: "freeze or seal failed".to_owned(),
        },
    );
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(behavior.clone())).await;
    let mut request = create_request(Some(60), &[]);
    request
        .volume_mounts
        .insert("/data".to_owned(), "volume".to_owned());
    let sandbox = orchestrator.create_sandbox(request).await?;
    let error = orchestrator
        .delete_sandbox_inner(sandbox.id, true)
        .await
        .expect_err("a forced delete should return the capture error");
    assert!(error.to_string().contains("freeze or seal failed"));
    assert_eq!(behavior.stop_calls(), 1);
    assert_proxy_not_found(&orchestrator, &sandbox.id).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn volume_deletion_publication_and_terminal_cleanup_failures_are_retryable(
) -> anyhow::Result<()> {
    use crate::repository::backends::PosixFsRepository;
    use crate::repository::Repository;
    use crate::volume::{VolumeMode, VolumeRecord, VolumeStatus};
    use agentenv_metadata::{transport, DatabaseConfig, MetaServer};

    fn bind_reusable(addr: std::net::SocketAddr) -> std::io::Result<tokio::net::TcpListener> {
        let socket = tokio::net::TcpSocket::new_v4()?;
        socket.set_reuseaddr(true)?;
        socket.bind(addr)?;
        socket.listen(128)
    }

    let temp = TempDir::new()?;
    let repository: Arc<dyn Repository> =
        Arc::new(PosixFsRepository::new(temp.path().join("repository")));
    let db = DatabaseConfig::Sqlite {
        path: temp.path().join("metadata.sqlite3"),
    };
    db.migrate().await?;
    let server1 = MetaServer::open(&db).await?;
    let listener1 = bind_reusable("127.0.0.1:0".parse().unwrap())?;
    let addr = listener1.local_addr()?;
    let (stop_tx1, stop_rx1) = tokio::sync::oneshot::channel::<()>();
    let rpc1 = tokio::spawn(transport::serve_tcp(
        listener1,
        server1.clone(),
        "metadata-test-token",
        async move {
            let _ = stop_rx1.await;
            Ok(())
        },
    ));
    let meta = transport::connect(&addr.to_string(), "metadata-test-token").await?;
    let volumes = Arc::new(VolumeManager::open_with_metadata(
        temp.path().join("volumes"),
        repository.clone(),
        meta.clone(),
    ));
    let behavior = Arc::new(MockBehavior::new());
    let thawed = Arc::new(AtomicBool::new(false));
    let thawed_hook = thawed.clone();
    behavior.set_on_operation(
        MockOperation::ThawVolumes,
        Arc::new(move || {
            thawed_hook.store(true, Ordering::SeqCst);
        }),
    );
    let orchestrator = TestOrchestrator::new_inner_with_volumes(
        InMemoryMetadataStore::new(),
        MockBackendFactory::with_behavior(behavior.clone()),
        DisabledSandboxPersister::default(),
        test_image_cache(),
        Some(volumes.clone()),
    )
    .await?;
    let sandbox = orchestrator
        .create_sandbox(create_request(Some(60), &[]))
        .await?;
    let volume = VolumeRecord {
        id: "vol_missing_backing".to_owned(),
        team_id: agentenv_domain::DEFAULT_TEAM_ID,
        name: "missing-backing".to_owned(),
        mode: VolumeMode::Exclusive,
        size_mb: 1024,
        status: VolumeStatus::Ready,
        reserved_by_sandbox_id: Some(sandbox.id.to_string()),
        backing_layers: Vec::new(),
        read_only_mounts: Vec::new(),
    };
    meta.create_volume(volume.clone(), None, Vec::new()).await?;
    let owner = sandbox.id.to_string();
    orchestrator
        .store
        .update_if_state(&sandbox.id, &[SandboxState::Running], |metadata| {
            metadata
                .volume_mounts
                .insert("/cache".to_owned(), volume.id.clone());
        })
        .await?;
    let deleted = orchestrator.delete_sandbox(sandbox.id).await;
    let record = volumes
        .get(crate::types::Scope::DEFAULT_TEAM, &volume.id)
        .await?;
    assert_eq!(record.status, VolumeStatus::Failed);
    assert!(deleted.is_err());
    assert!(thawed.load(Ordering::SeqCst));
    assert_eq!(behavior.stop_calls(), 0);
    assert_eq!(
        orchestrator.get_sandbox(&sandbox.id).await?.unwrap().state,
        SandboxState::Running
    );
    assert!(matches!(
        orchestrator.proxy_lookup_for(&sandbox.id).await?,
        ProxyLookupResult::Ready(_)
    ));
    assert!(orchestrator.store.get(&sandbox.id).await?.is_some());
    assert_eq!(
        record.reserved_by_sandbox_id.as_deref(),
        Some(sandbox.id.to_string().as_str())
    );
    // A subsequent terminal capture must not publish the incomplete backing.
    // Fail catalog access after stop to exercise cleanup retry without a runtime.
    behavior.push_action(
        MockOperation::SnapshotVolumes,
        MockAction::FailTerminal {
            message: "incomplete restack".to_owned(),
        },
    );
    let volumes_hook = Arc::clone(&volumes);
    let server1_hook = server1.clone();
    let stop_tx1 = std::sync::Mutex::new(Some(stop_tx1));
    let volume_id = volume.id.clone();
    behavior.set_on_operation(
        MockOperation::Stop,
        Arc::new(move || {
            let record = tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current()
                    .block_on(volumes_hook.get(crate::types::Scope::DEFAULT_TEAM, &volume_id))
                    .unwrap()
            });
            assert_eq!(
                record.reserved_by_sandbox_id.as_deref(),
                Some(owner.as_str()),
                "ownership must remain held until stop completes"
            );
            tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(server1_hook.close());
            });
            if let Some(tx) = stop_tx1.lock().unwrap().take() {
                let _ = tx.send(());
            }
        }),
    );
    assert!(orchestrator.delete_sandbox(sandbox.id).await.is_err());
    assert_eq!(
        orchestrator.get_sandbox(&sandbox.id).await?.unwrap().state,
        SandboxState::Killing
    );
    assert!(orchestrator
        .sandboxes
        .read()
        .await
        .get(&sandbox.id)
        .is_none());
    assert_eq!(behavior.stop_calls(), 1);
    let _ = rpc1.await;
    let server2 = MetaServer::open(&db).await?;
    let listener2 = bind_reusable(addr)?;
    let (stop_tx2, stop_rx2) = tokio::sync::oneshot::channel::<()>();
    let rpc2 = tokio::spawn(transport::serve_tcp(
        listener2,
        server2.clone(),
        "metadata-test-token",
        async move {
            let _ = stop_rx2.await;
            Ok(())
        },
    ));
    assert_eq!(
        volumes
            .get(crate::types::Scope::DEFAULT_TEAM, &volume.id)
            .await?
            .reserved_by_sandbox_id,
        Some(sandbox.id.to_string())
    );
    orchestrator.delete_sandbox(sandbox.id).await?;
    assert_eq!(behavior.stop_calls(), 1, "cleanup must not stop twice");
    let record = volumes
        .get(crate::types::Scope::DEFAULT_TEAM, &volume.id)
        .await?;
    assert_eq!(record.status, VolumeStatus::Failed);
    assert!(record.reserved_by_sandbox_id.is_none());
    assert!(orchestrator.get_sandbox(&sandbox.id).await?.is_none());
    let _ = stop_tx2.send(());
    let _ = rpc2.await;
    server2.close().await;
    Ok(())
}

#[tokio::test]
async fn buildkit_workers_are_hidden_but_keep_scheduler_bindings() -> Result<()> {
    let orchestrator = make_orchestrator().await;
    let id = SandboxId::new();
    orchestrator.register_template_build(id).await;
    assert_eq!(orchestrator.list_sandbox_ids().await?, vec![id]);
    let metadata = orchestrator
        .create_template_builder(id, create_request(Some(60), &[]))
        .await?;
    assert!(metadata.template_builder);
    assert_eq!(orchestrator.list_sandbox_ids().await?, vec![id]);
    assert!(orchestrator.list_sandboxes().await?.is_empty());
    assert!(orchestrator
        .list_sandboxes_filtered(SandboxListFilter::matches_all())
        .await?
        .is_empty());
    orchestrator.delete_sandbox(id).await?;
    assert_eq!(orchestrator.list_sandbox_ids().await?, vec![id]);
    orchestrator.unregister_template_build(id).await;
    assert!(orchestrator.list_sandbox_ids().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn buildkit_worker_shutdown_discards_vm_state() -> Result<()> {
    let behavior = Arc::new(MockBehavior::new());
    behavior.set_on_operation(
        MockOperation::Pause,
        Arc::new(|| panic!("disposable workers must not pause")),
    );
    let orchestrator = make_orchestrator_without_background_with_factory(
        InMemoryMetadataStore::new(),
        MockBackendFactory::with_behavior(behavior.clone()),
    );
    let mut request = create_request(Some(60), &[]);
    request
        .volume_mounts
        .insert("/var/lib/buildkit".to_owned(), "cache".to_owned());
    let id = SandboxId::new();
    orchestrator.create_template_builder(id, request).await?;
    orchestrator.shutdown().await?;
    assert!(orchestrator.get_sandbox(&id).await?.is_none());
    assert_eq!(behavior.stop_calls(), 1);
    Ok(())
}

#[tokio::test]
async fn buildkit_worker_seals_before_stop_without_pause() -> Result<()> {
    let behavior = Arc::new(MockBehavior::new());
    let calls = Arc::new(StdMutex::new(Vec::new()));
    for operation in [
        MockOperation::Stop,
        MockOperation::SnapshotVolumes,
        MockOperation::Pause,
    ] {
        let calls = calls.clone();
        behavior.set_on_operation(
            operation,
            Arc::new(move || {
                calls.lock().unwrap().push(operation);
            }),
        );
    }
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(behavior)).await;
    let mut request = create_request(Some(60), &[]);
    request
        .volume_mounts
        .insert("/var/lib/buildkit".to_owned(), "cache".to_owned());
    let metadata = orchestrator
        .create_template_builder(SandboxId::new(), request)
        .await?;
    let id = metadata.id;
    orchestrator.delete_sandbox(id).await?;
    assert_eq!(
        *calls.lock().unwrap(),
        vec![MockOperation::SnapshotVolumes, MockOperation::Stop]
    );
    assert!(orchestrator.get_sandbox(&id).await?.is_none());
    assert!(orchestrator.sandboxes.read().await.get(&id).is_none());
    Ok(())
}

#[tokio::test]
async fn buildkit_worker_eviction_skips_vm_snapshot() -> Result<()> {
    let behavior = Arc::new(MockBehavior::new());
    behavior.set_on_operation(
        MockOperation::Pause,
        Arc::new(|| panic!("deletion must not capture VM state")),
    );
    let orchestrator = make_orchestrator_without_background_with_factory(
        InMemoryMetadataStore::new(),
        MockBackendFactory::with_behavior(behavior.clone()),
    );
    let mut request = create_request(Some(60), &[]);
    request.timeout_action = SandboxTimeoutAction::Delete;
    request
        .volume_mounts
        .insert("/var/lib/buildkit".to_owned(), "cache".to_owned());
    let metadata = orchestrator
        .create_template_builder(SandboxId::new(), request)
        .await?;
    let id = metadata.id;
    orchestrator
        .store
        .update_if_state(&id, &[SandboxState::Running], |metadata| {
            metadata.expires_at = Some(SystemTime::now() - Duration::from_secs(1));
        })
        .await?;
    assert_eq!(orchestrator.evict_expired_sandboxes().await?, vec![id]);
    assert_eq!(behavior.stop_calls(), 1);
    Ok(())
}

#[tokio::test]
async fn buildkit_worker_capture_failure_discards_optional_cache() -> Result<()> {
    let behavior = Arc::new(MockBehavior::new());
    behavior.push_action(
        MockOperation::SnapshotVolumes,
        MockAction::Fail {
            message: "freeze or seal failed".to_owned(),
        },
    );
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(behavior.clone())).await;
    let mut request = create_request(Some(60), &[]);
    request
        .volume_mounts
        .insert("/data".to_owned(), "volume".to_owned());
    let sandbox = orchestrator
        .create_template_builder(SandboxId::new(), request)
        .await?;
    let result = orchestrator.delete_sandbox(sandbox.id).await;
    result?;
    assert_eq!(behavior.stop_calls(), 1);
    assert!(orchestrator.get_sandbox(&sandbox.id).await?.is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn buildkit_cache_publication_failure_releases_worker_after_stop() -> anyhow::Result<()> {
    use crate::metadata::test_meta;
    use crate::repository::backends::PosixFsRepository;
    use crate::repository::Repository;
    use crate::volume::{VolumeMode, VolumeRecord, VolumeStatus};

    let temp = TempDir::new()?;
    let repository: Arc<dyn Repository> =
        Arc::new(PosixFsRepository::new(temp.path().join("repository")));
    let (_server, meta) = test_meta(temp.path()).await;
    let volumes = Arc::new(VolumeManager::open_with_metadata(
        temp.path().join("volumes"),
        repository.clone(),
        meta.clone(),
    ));
    let behavior = Arc::new(MockBehavior::new());
    let orchestrator = TestOrchestrator::new_inner_with_volumes(
        InMemoryMetadataStore::new(),
        MockBackendFactory::with_behavior(behavior.clone()),
        DisabledSandboxPersister::default(),
        test_image_cache(),
        Some(volumes.clone()),
    )
    .await?;
    let sandbox = orchestrator
        .create_template_builder(SandboxId::new(), create_request(Some(60), &[]))
        .await?;
    let volume = VolumeRecord {
        id: "vol_missing_backing".to_owned(),
        team_id: agentenv_domain::DEFAULT_TEAM_ID,
        name: "missing-backing".to_owned(),
        mode: VolumeMode::Exclusive,
        size_mb: 1024,
        status: VolumeStatus::Ready,
        reserved_by_sandbox_id: Some(sandbox.id.to_string()),
        backing_layers: Vec::new(),
        read_only_mounts: Vec::new(),
    };
    meta.create_volume(volume.clone(), None, Vec::new()).await?;
    let owner = sandbox.id.to_string();
    let volumes_hook = Arc::clone(&volumes);
    let volume_id = volume.id.clone();
    behavior.set_on_operation(
        MockOperation::Stop,
        Arc::new(move || {
            let record = tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current()
                    .block_on(volumes_hook.get(crate::types::Scope::DEFAULT_TEAM, &volume_id))
                    .unwrap()
            });
            assert_eq!(
                record.reserved_by_sandbox_id.as_deref(),
                Some(owner.as_str()),
                "ownership must remain held until stop completes"
            );
        }),
    );
    orchestrator
        .store
        .update_if_state(&sandbox.id, &[SandboxState::Running], |metadata| {
            metadata
                .volume_mounts
                .insert("/cache".to_owned(), volume.id.clone());
        })
        .await?;
    let deleted = orchestrator.delete_sandbox(sandbox.id).await;
    let record = volumes
        .get(crate::types::Scope::DEFAULT_TEAM, &volume.id)
        .await?;
    assert_eq!(record.status, VolumeStatus::Failed);
    deleted?;
    assert!(orchestrator.store.get(&sandbox.id).await?.is_none());
    assert!(record.reserved_by_sandbox_id.is_none());
    Ok(())
}

#[tokio::test]
async fn forced_pause_pin_failure_marks_volume_failed() -> anyhow::Result<()> {
    use crate::metadata::test_meta;
    use crate::repository::backends::PosixFsRepository;
    use crate::repository::Repository;
    use crate::volume::{VolumeMode, VolumeRecord, VolumeStatus};

    let temp = TempDir::new()?;
    let repository: Arc<dyn Repository> =
        Arc::new(PosixFsRepository::new(temp.path().join("repository")));
    let (_server, meta) = test_meta(temp.path()).await;
    let volumes = Arc::new(VolumeManager::open_with_metadata(
        temp.path().join("volumes"),
        repository,
        meta.clone(),
    ));
    let behavior = Arc::new(MockBehavior::new());
    let orchestrator = TestOrchestrator::new_inner_with_volumes(
        InMemoryMetadataStore::new(),
        MockBackendFactory::with_behavior(behavior.clone()),
        DisabledSandboxPersister::default(),
        test_image_cache(),
        Some(volumes.clone()),
    )
    .await?;
    let sandbox = orchestrator
        .create_sandbox(create_request(Some(60), &[]))
        .await?;
    let volume = VolumeRecord {
        id: "vol_unsealed".to_owned(),
        team_id: agentenv_domain::DEFAULT_TEAM_ID,
        name: "unsealed".to_owned(),
        mode: VolumeMode::Exclusive,
        size_mb: 1024,
        status: VolumeStatus::Ready,
        reserved_by_sandbox_id: Some(sandbox.id.to_string()),
        backing_layers: Vec::new(),
        read_only_mounts: Vec::new(),
    };
    meta.create_volume(volume.clone(), None, Vec::new()).await?;
    // The backing of the last capture exists, so publishing it would succeed.
    let backing = volumes.data_dir(&volume.id).join("image.json");
    std::fs::create_dir_all(backing.parent().expect("backing parent"))?;
    std::fs::write(
        &backing,
        r#"{"repoBlobUrl":"","lowers":[],"upper":{},"resultFile":""}"#,
    )?;
    orchestrator
        .store
        .update_if_state(&sandbox.id, &[SandboxState::Running], |metadata| {
            metadata
                .volume_mounts
                .insert("/data".to_owned(), volume.id.clone());
        })
        .await?;
    // The pin of the paused sandbox reads this image config, which is missing.
    behavior.set_runtime_info(SandboxRuntimeInfo {
        runtime_artifacts: RuntimeArtifactSet::from_overlaybd_image_configs(vec![temp
            .path()
            .join("runtime/image.json")]),
        ..Default::default()
    });

    let err = orchestrator
        .pause_sandbox_inner(sandbox.id, true)
        .await
        .expect_err("a forced pause should return the pin error");

    assert!(err.to_string().contains("pin paused sandbox image refs"));
    assert_eq!(behavior.stop_calls(), 1);
    let record = volumes
        .get(crate::types::Scope::DEFAULT_TEAM, &volume.id)
        .await?;
    assert_eq!(record.status, VolumeStatus::Failed);
    assert!(record.reserved_by_sandbox_id.is_none());
    Ok(())
}

#[tokio::test]
async fn orchestrator_keep_alive_none_sets_default_timeout() -> Result<()> {
    setup();
    let orchestrator = make_orchestrator().await;
    let case_id = Uuid::now_v7().to_string();
    let created = orchestrator
        .create_sandbox(create_request(Some(45), &[("case_id", case_id.as_str())]))
        .await?;
    let sandbox_id = created.id;

    let updated = orchestrator
        .keep_alive_for(sandbox_id, None, true)
        .await?
        .expect("keep_alive_for should return updated metadata");
    assert_eq!(updated.timeout, Some(Duration::from_secs(15)));
    assert_ne!(
        updated.expires_at, created.expires_at,
        "expires_at should be updated when timeout is reset"
    );

    let fetched = orchestrator
        .get_sandbox(&sandbox_id)
        .await?
        .expect("sandbox metadata should exist after keep_alive_for");
    assert_eq!(fetched.timeout, Some(Duration::from_secs(15)));
    assert_eq!(
        fetched.expires_at, updated.expires_at,
        "get_sandbox should reflect updated expires_at"
    );

    orchestrator.delete_sandbox(sandbox_id).await?;
    Ok(())
}

#[tokio::test]
async fn keep_alive_skips_shorter_timeout_when_disallowed() -> Result<()> {
    setup();
    let orchestrator = make_orchestrator().await;
    let case_id = Uuid::now_v7().to_string();
    let created = orchestrator
        .create_sandbox(create_request(Some(90), &[("case_id", case_id.as_str())]))
        .await?;
    let sandbox_id = created.id;

    let skipped = orchestrator
        .keep_alive_for(sandbox_id, Some(Duration::from_secs(10)), false)
        .await
        .expect("shorter timeout should be skipped when allow_shorter=false")
        .expect("sandbox metadata should be returned when update is skipped");
    assert_eq!(skipped.timeout, created.timeout);
    assert_eq!(skipped.expires_at, created.expires_at);

    let fetched = orchestrator
        .get_sandbox(&sandbox_id)
        .await?
        .expect("sandbox metadata should still exist after skipped keep_alive_for");
    assert_eq!(fetched.timeout, created.timeout);
    assert_eq!(fetched.expires_at, created.expires_at);

    let updated = orchestrator
        .keep_alive_for(sandbox_id, Some(Duration::from_secs(10)), true)
        .await?
        .expect("allow_shorter=true should allow timeout decrease");
    assert_eq!(updated.timeout, Some(Duration::from_secs(10)));

    orchestrator.delete_sandbox(sandbox_id).await?;
    Ok(())
}

#[tokio::test]
async fn keep_alive_uses_latest_metadata_when_deciding_whether_to_shorten() -> Result<()> {
    setup();
    let sandbox_id = SandboxId::new();
    let mut metadata = SandboxMetadata {
        id: sandbox_id,
        state: SandboxState::Running,
        ..Default::default()
    };
    metadata.set_timeout(Some(Duration::from_secs(30)));

    let store = RaceBeforeUpdateStore::new(Duration::from_secs(300));
    store.add(metadata).await?;
    let orchestrator = make_orchestrator_without_background(store);

    let updated = orchestrator
        .keep_alive_for(sandbox_id, Some(Duration::from_secs(5)), false)
        .await?
        .expect("keep_alive_for should return sandbox metadata");
    assert_eq!(updated.timeout, Some(Duration::from_secs(300)));

    let fetched = orchestrator
        .get_sandbox(&sandbox_id)
        .await?
        .expect("sandbox metadata should still exist after keep-alive");
    assert_eq!(fetched.timeout, Some(Duration::from_secs(300)));
    assert_eq!(fetched.expires_at, updated.expires_at);
    Ok(())
}

#[tokio::test]
async fn keep_alive_maps_update_conflict_to_invalid_state() {
    setup();
    let sandbox_id = SandboxId::new();
    let mut metadata = SandboxMetadata {
        id: sandbox_id,
        state: SandboxState::Running,
        ..Default::default()
    };
    metadata.set_timeout(Some(Duration::from_secs(60)));

    let orchestrator = make_orchestrator_without_background(ConflictOnUpdateStore::new(metadata));

    let err = orchestrator
        .keep_alive_for(sandbox_id, Some(Duration::from_secs(120)), true)
        .await
        .expect_err("state conflict from store should map to invalid sandbox state");

    assert!(matches!(
        err,
        OrchestratorError::InvalidSandboxState {
            state: SandboxState::Paused,
            ..
        }
    ));
}

#[tokio::test]
async fn maybe_update_running_timeout_maps_conflict_to_invalid_state() {
    setup();
    let sandbox_id = SandboxId::new();
    let metadata = SandboxMetadata {
        id: sandbox_id,
        state: SandboxState::Running,
        ..Default::default()
    };
    let orchestrator = make_orchestrator_without_background(ConflictOnUpdateStore::new(metadata));

    let err = orchestrator
        .maybe_update_running_timeout(sandbox_id, NewTimeout::Set(Duration::from_secs(30)))
        .await
        .expect_err("state conflict should map to invalid sandbox state");

    assert!(matches!(
        err,
        OrchestratorError::InvalidSandboxState {
            state: SandboxState::Paused,
            ..
        }
    ));
}

#[tokio::test]
async fn auto_evict_sandboxes_skips_non_running_and_non_expired_and_continues_on_error(
) -> Result<()> {
    setup();
    let store = InMemoryMetadataStore::new();
    let now = std::time::SystemTime::now();

    let running_id = SandboxId::new();
    let paused_id = SandboxId::new();
    let non_expired_id = SandboxId::new();

    let running_expired = SandboxMetadata {
        id: running_id,
        state: SandboxState::Running,
        created_at: now,
        timeout: Some(Duration::from_secs(1)),
        expires_at: now.checked_sub(Duration::from_secs(1)),
        ..Default::default()
    };
    let paused_expired = SandboxMetadata {
        id: paused_id,
        state: SandboxState::Paused,
        created_at: now,
        timeout: Some(Duration::from_secs(1)),
        expires_at: now.checked_sub(Duration::from_secs(1)),
        ..Default::default()
    };
    let non_expired = SandboxMetadata {
        id: non_expired_id,
        state: SandboxState::Running,
        created_at: now,
        timeout: None,
        expires_at: None,
        ..Default::default()
    };

    store.add(running_expired).await?;
    store.add(paused_expired).await?;
    store.add(non_expired).await?;

    let orchestrator = make_orchestrator_without_background(store);
    let paused_ids = orchestrator.evict_expired_sandboxes().await?;
    assert!(
        paused_ids.is_empty(),
        "running sandbox pause should fail without handle and be skipped"
    );

    let running = orchestrator.get_sandbox(&running_id).await?;
    assert!(
        running.is_none(),
        "expired, handle-less running sandbox should be removed"
    );

    let paused = orchestrator
        .get_sandbox(&paused_id)
        .await?
        .expect("paused metadata should remain");
    assert_eq!(paused.state, SandboxState::Paused);

    let non_expired = orchestrator
        .get_sandbox(&non_expired_id)
        .await?
        .expect("non-expired metadata should remain");
    assert_eq!(non_expired.state, SandboxState::Running);

    Ok(())
}

/// A dropped orchestrator closes the shutdown channel without sending `true`.
/// Its background tasks must stop then. The clock is paused, so no tick can end them.
#[tokio::test(start_paused = true)]
async fn background_tasks_stop_when_the_orchestrator_is_dropped() {
    async fn alive_tasks_reach(count: usize, within: std::time::Duration) -> usize {
        let metrics = tokio::runtime::Handle::current().metrics();
        let deadline = Instant::now() + within;
        while metrics.num_alive_tasks() != count && Instant::now() < deadline {
            tokio::task::yield_now().await;
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        metrics.num_alive_tasks()
    }

    setup();
    let before = tokio::runtime::Handle::current()
        .metrics()
        .num_alive_tasks();
    let orchestrator = make_orchestrator().await;
    // Each task takes the first tick of its interval while the orchestrator lives.
    alive_tasks_reach(before, std::time::Duration::from_millis(100)).await;
    drop(orchestrator);
    assert_eq!(
        alive_tasks_reach(before, std::time::Duration::from_secs(5)).await,
        before,
        "a background task outlived its orchestrator"
    );
}

#[tokio::test(start_paused = true)]
async fn startup_restore_failure_disables_image_maintenance_but_not_expiry() -> anyhow::Result<()> {
    setup();
    let config = ConfigManager::global_config();
    assert!(config.image.cache.gc_schedule().enabled);
    for restore_fails in [true, false] {
        let temp = TempDir::new()?;
        let mut app_config = config.clone();
        app_config.image.cache.root_dir = temp.path().join("image-cache");
        let layout = app_config.image_cache_layout();
        let orphan = layout.commit_store.join("sha256-orphan/overlaybd.commit");
        std::fs::create_dir_all(orphan.parent().expect("orphan commit parent"))?;
        std::fs::write(&orphan, b"orphan")?;
        if restore_fails {
            // An unreadable config dir fails the startup restore closed.
            std::fs::write(layout.root_dir.join("configs"), b"not a directory")?;
        }

        let persister = FileBackedSandboxPersister::new_for_test(temp.path().join("sandboxes"));
        let metadata = SandboxMetadata {
            state: SandboxState::Paused,
            timeout_action: SandboxTimeoutAction::Delete,
            expires_at: Some(std::time::UNIX_EPOCH),
            paused_state: Some(test_paused_state().clone()),
            ..Default::default()
        };
        let runtime_root = persister.prepare_runtime_root(&metadata.id).await?;
        persister
            .persist_paused(&metadata, test_paused_state().as_ref())
            .await?;
        let orchestrator = Orchestrator::new_inner(
            InMemoryMetadataStore::new(),
            MockBackendFactory::new(),
            persister,
            ImageCacheService::shared_from_app_config(&app_config),
        )
        .await?;

        tokio::time::timeout(Duration::from_secs(10), async {
            while orchestrator.get_sandbox(&metadata.id).await?.is_some() || runtime_root.exists() {
                sleep(STATE_POLL_INTERVAL).await;
            }
            anyhow::Ok(())
        })
        .await
        .expect("expiry must finish cleanup after either restore outcome")?;
        assert!(orchestrator
            .persister
            .load_all(&MockBackendFactory::new())
            .await?
            .is_empty());
        assert_eq!(
            orphan.exists(),
            restore_fails,
            "image maintenance must stay disabled after a restore failure"
        );
        orchestrator.shutdown().await?;
    }
    Ok(())
}

#[tokio::test]
async fn auto_evict_deletes_paused_sandbox_and_its_persisted_state() -> Result<()> {
    setup();
    let persister = RecordingPersister::default();
    let orchestrator = make_orchestrator_without_background_with_factory_and_persister(
        InMemoryMetadataStore::new(),
        MockBackendFactory::new(),
        persister.clone(),
    );
    let mut request = create_request(Some(60), &[]);
    request.timeout_action = SandboxTimeoutAction::Delete;
    let created = orchestrator.create_sandbox(request).await?;
    orchestrator.pause_sandbox(created.id).await?;
    persister.clear_calls();

    assert!(orchestrator.evict_expired_sandboxes().await?.is_empty());
    assert!(persister.calls().is_empty());
    orchestrator
        .store
        .update_if_state(&created.id, &[SandboxState::Paused], |metadata| {
            metadata.expires_at = Some(std::time::UNIX_EPOCH);
        })
        .await?;

    assert_eq!(
        orchestrator.evict_expired_sandboxes().await?,
        vec![created.id]
    );
    assert!(orchestrator.get_sandbox(&created.id).await?.is_none());
    assert_eq!(
        persister.calls(),
        vec![RecordingCall::DeleteRecordAndArtifacts]
    );
    assert!(orchestrator.evict_expired_sandboxes().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn paused_retention_deletes_a_paused_sandbox_after_its_deadline() -> Result<()> {
    setup();
    let hour = Duration::from_secs(3600);
    let persister = RecordingPersister::default();
    let orchestrator = make_orchestrator_without_background_with_factory_and_persister(
        InMemoryMetadataStore::new(),
        MockBackendFactory::new(),
        persister.clone(),
    );
    let mut request = create_request(Some(60), &[]);
    request.paused_retention = Some(2 * hour);
    let created = orchestrator.create_sandbox(request).await?;
    assert_eq!(created.paused_retention, Some(2 * hour));
    assert_eq!(created.paused_retention_deadline, None);

    // A running sandbox keeps a new retention for its next pause, and its
    // persisted record is not touched.
    persister.clear_calls();
    orchestrator
        .set_paused_retention(created.id, Some(hour))
        .await?;
    let running = orchestrator.get_sandbox(&created.id).await?.unwrap();
    assert_eq!(running.paused_retention, Some(hour));
    assert_eq!(running.paused_retention_deadline, None);
    assert!(persister.calls().is_empty());

    // Pause starts the clock. The timeout action is pause, so only the
    // retention can delete the paused sandbox.
    let before_pause = SystemTime::now();
    orchestrator.pause_sandbox(created.id).await?;
    let paused = orchestrator.get_sandbox(&created.id).await?.unwrap();
    let deadline = paused.paused_retention_deadline.unwrap();
    assert!(deadline >= before_pause + hour && deadline <= SystemTime::now() + hour);
    assert!(orchestrator.evict_expired_sandboxes().await?.is_empty());

    // Replacing the retention of a paused sandbox restarts the clock and
    // updates the persisted record.
    persister.clear_calls();
    orchestrator
        .set_paused_retention(created.id, Some(3 * hour))
        .await?;
    let paused = orchestrator.get_sandbox(&created.id).await?.unwrap();
    assert!(paused.paused_retention_deadline.unwrap() >= before_pause + 3 * hour);
    assert_eq!(
        persister.calls(),
        vec![RecordingCall::UpdatePausedRetention]
    );

    // Null removes the retention and its deadline.
    orchestrator.set_paused_retention(created.id, None).await?;
    let paused = orchestrator.get_sandbox(&created.id).await?.unwrap();
    assert_eq!(paused.paused_retention, None);
    assert_eq!(paused.eviction_deadline(), None);

    // Resume clears the deadline and keeps the retention for the next pause.
    orchestrator
        .set_paused_retention(created.id, Some(hour))
        .await?;
    let resumed = orchestrator
        .resume_sandbox(created.id, NewTimeout::UseExisting)
        .await?;
    assert_eq!(resumed.paused_retention, Some(hour));
    assert_eq!(resumed.paused_retention_deadline, None);

    // A paused sandbox whose retention deadline passed is deleted.
    orchestrator.pause_sandbox(created.id).await?;
    orchestrator
        .store
        .update_if_state(&created.id, &[SandboxState::Paused], |metadata| {
            metadata.paused_retention_deadline = Some(std::time::UNIX_EPOCH);
        })
        .await?;
    persister.clear_calls();
    assert_eq!(
        orchestrator.evict_expired_sandboxes().await?,
        vec![created.id]
    );
    assert!(orchestrator.get_sandbox(&created.id).await?.is_none());
    assert_eq!(
        persister.calls(),
        vec![RecordingCall::DeleteRecordAndArtifacts]
    );
    assert!(matches!(
        orchestrator.set_paused_retention(created.id, None).await,
        Err(OrchestratorError::SandboxNotFound(_))
    ));
    Ok(())
}

#[tokio::test]
async fn paused_retention_is_unchanged_when_its_record_cannot_be_written() -> Result<()> {
    setup();
    let persister = RecordingPersister::default();
    let orchestrator = make_orchestrator_without_background_with_factory_and_persister(
        InMemoryMetadataStore::new(),
        MockBackendFactory::new(),
        persister.clone(),
    );
    let mut request = create_request(Some(60), &[]);
    request.paused_retention = Some(Duration::from_secs(3600));
    let created = orchestrator.create_sandbox(request).await?;
    orchestrator.pause_sandbox(created.id).await?;
    let before = orchestrator.get_sandbox(&created.id).await?.unwrap();

    persister.fail_next(RecordingCall::UpdatePausedRetention);
    assert!(matches!(
        orchestrator.set_paused_retention(created.id, None).await,
        Err(OrchestratorError::InternalError(_))
    ));
    let after = orchestrator.get_sandbox(&created.id).await?.unwrap();
    assert_eq!(after.paused_retention, before.paused_retention);
    assert_eq!(
        after.paused_retention_deadline,
        before.paused_retention_deadline
    );
    Ok(())
}

#[tokio::test]
async fn auto_evict_retains_paused_sandboxes_without_delete_deadline() -> Result<()> {
    setup();
    let store = InMemoryMetadataStore::new();
    let paused_id = SandboxId::new();
    let unlimited_id = SandboxId::new();
    let capturing_id = SandboxId::new();
    for (id, state, timeout_action, expires_at) in [
        (
            paused_id,
            SandboxState::Paused,
            SandboxTimeoutAction::Pause,
            Some(std::time::UNIX_EPOCH),
        ),
        (
            unlimited_id,
            SandboxState::Paused,
            SandboxTimeoutAction::Delete,
            None,
        ),
        (
            capturing_id,
            SandboxState::Snapshotting,
            SandboxTimeoutAction::Delete,
            Some(std::time::UNIX_EPOCH),
        ),
    ] {
        store
            .add(SandboxMetadata {
                id,
                state,
                timeout_action,
                expires_at,
                ..Default::default()
            })
            .await?;
    }
    let orchestrator = make_orchestrator_without_background(store);

    assert!(orchestrator.evict_expired_sandboxes().await?.is_empty());
    assert_eq!(
        orchestrator.get_sandbox(&paused_id).await?.unwrap().state,
        SandboxState::Paused
    );
    assert_eq!(
        orchestrator
            .get_sandbox(&unlimited_id)
            .await?
            .unwrap()
            .state,
        SandboxState::Paused
    );
    assert_eq!(
        orchestrator
            .get_sandbox(&capturing_id)
            .await?
            .unwrap()
            .state,
        SandboxState::Snapshotting
    );
    Ok(())
}

#[tokio::test]
async fn resume_wins_against_inflight_auto_evict_of_paused_sandbox() -> Result<()> {
    setup();
    let control = Arc::new(ScriptedStoreControl::default());
    let orchestrator = make_orchestrator_without_background(ScriptedStore::new(control.clone()));
    let mut request = create_request(Some(60), &[]);
    request.timeout_action = SandboxTimeoutAction::Delete;
    let created = orchestrator.create_sandbox(request).await?;
    orchestrator.pause_sandbox(created.id).await?;
    orchestrator
        .store
        .update_if_state(&created.id, &[SandboxState::Paused], |metadata| {
            metadata.expires_at = Some(std::time::UNIX_EPOCH);
        })
        .await?;

    let gate = StoreListGate::new();
    control.set_list_gate(gate.clone());
    let eviction = tokio::spawn({
        let orchestrator = orchestrator.clone();
        async move { orchestrator.evict_expired_sandboxes().await }
    });
    gate.listed.wait().await;
    orchestrator
        .resume_sandbox(created.id, NewTimeout::Set(Duration::from_secs(60)))
        .await?;
    gate.release.wait().await;

    assert!(eviction.await.unwrap()?.is_empty());
    assert_eq!(
        orchestrator.get_sandbox(&created.id).await?.unwrap().state,
        SandboxState::Running
    );
    assert_proxy_ready(&orchestrator, &created.id).await?;
    orchestrator.delete_sandbox(created.id).await?;
    Ok(())
}

#[tokio::test]
async fn auto_evict_revalidates_expiry_after_listing() -> Result<()> {
    setup();

    for (state, timeout_action) in [
        (SandboxState::Running, SandboxTimeoutAction::Pause),
        (SandboxState::Running, SandboxTimeoutAction::Delete),
        (SandboxState::Paused, SandboxTimeoutAction::Delete),
    ] {
        let cutoff = std::time::SystemTime::now();
        let sandbox_id = SandboxId::new();
        // Inject a renewal immediately before auto-eviction's first metadata
        // CAS, after list_expired has returned its stale candidate.
        let store = RaceBeforeUpdateStore::new(Duration::from_secs(60));
        store
            .add(SandboxMetadata {
                id: sandbox_id,
                state,
                created_at: cutoff,
                timeout: Some(Duration::from_secs(1)),
                expires_at: cutoff.checked_sub(Duration::from_secs(1)),
                timeout_action,
                ..Default::default()
            })
            .await?;

        let orchestrator = make_orchestrator_without_background(store);
        let evicted = orchestrator.evict_expired_sandboxes().await?;
        assert!(
            evicted.is_empty(),
            "renewed sandbox must not be reported as evicted for {timeout_action:?}"
        );

        let metadata = orchestrator
            .get_sandbox(&sandbox_id)
            .await?
            .expect("renewed sandbox metadata should remain");
        assert_eq!(metadata.state, state);
        assert_eq!(metadata.timeout, Some(Duration::from_secs(60)));
        assert!(!metadata.is_expired(std::time::SystemTime::now()));
    }

    Ok(())
}

#[tokio::test]
async fn keep_alive_success_wins_against_inflight_auto_evict() -> Result<()> {
    setup();

    let control = Arc::new(ScriptedStoreControl::default());
    let orchestrator = make_orchestrator_without_background(ScriptedStore::new(control.clone()));
    let mut sandbox_ids = Vec::new();

    for timeout_action in [SandboxTimeoutAction::Pause, SandboxTimeoutAction::Delete] {
        let mut request = create_request(Some(60), &[]);
        request.timeout_action = timeout_action;
        let created = orchestrator.create_sandbox(request).await?;
        orchestrator
            .store
            .update_if_state(&created.id, &[SandboxState::Running], |metadata| {
                metadata.timeout = Some(Duration::from_secs(1));
                metadata.expires_at =
                    std::time::SystemTime::now().checked_sub(Duration::from_secs(1));
            })
            .await?;
        sandbox_ids.push(created.id);
    }

    let gate = StoreListGate::new();
    control.set_list_gate(gate.clone());
    let eviction = tokio::spawn({
        let orchestrator = orchestrator.clone();
        async move { orchestrator.evict_expired_sandboxes().await }
    });

    tokio::time::timeout(Duration::from_secs(5), gate.listed.wait())
        .await
        .expect("auto-eviction should capture the expired metadata snapshot");

    for sandbox_id in &sandbox_ids {
        let renewed = orchestrator
            .keep_alive_for(*sandbox_id, Some(Duration::from_secs(60)), true)
            .await?
            .expect("keep-alive should acknowledge the running sandbox renewal");
        assert_eq!(renewed.state, SandboxState::Running);
        assert!(!renewed.is_expired(std::time::SystemTime::now()));
    }

    tokio::time::timeout(Duration::from_secs(5), gate.release.wait())
        .await
        .expect("auto-eviction release barrier should complete");
    let evicted = tokio::time::timeout(Duration::from_secs(5), eviction)
        .await
        .expect("auto-eviction should finish after release")
        .expect("auto-eviction task should not panic")?;
    assert!(
        evicted.is_empty(),
        "sandboxes renewed after listing must not be evicted"
    );

    for sandbox_id in sandbox_ids {
        let metadata = orchestrator
            .get_sandbox(&sandbox_id)
            .await?
            .expect("renewed sandbox metadata should remain");
        assert_eq!(metadata.state, SandboxState::Running);
        assert_eq!(metadata.timeout, Some(Duration::from_secs(60)));
        assert!(!metadata.is_expired(std::time::SystemTime::now()));
        assert_proxy_ready(&orchestrator, &sandbox_id).await?;
        orchestrator.delete_sandbox(sandbox_id).await?;
    }

    Ok(())
}

#[tokio::test]
async fn auto_evict_revalidates_later_candidate_after_prior_claim() -> Result<()> {
    setup();

    for renewed_action in [SandboxTimeoutAction::Pause, SandboxTimeoutAction::Delete] {
        let control = Arc::new(ScriptedStoreControl::default());
        let orchestrator =
            make_orchestrator_without_background(ScriptedStore::new(control.clone()));

        let mut first_request = create_request(Some(60), &[]);
        first_request.timeout_action = SandboxTimeoutAction::Delete;
        let first = orchestrator.create_sandbox(first_request).await?;

        let mut renewed_request = create_request(Some(60), &[]);
        renewed_request.timeout_action = renewed_action;
        let renewed = orchestrator.create_sandbox(renewed_request).await?;

        let cutoff = std::time::SystemTime::now();
        for (sandbox_id, age) in [(first.id, 2), (renewed.id, 1)] {
            orchestrator
                .store
                .update_if_state(&sandbox_id, &[SandboxState::Running], |metadata| {
                    metadata.timeout = Some(Duration::from_secs(1));
                    metadata.expires_at = cutoff.checked_sub(Duration::from_secs(age));
                })
                .await?;
        }

        let gate = StoreClaimGate::new();
        control.set_claim_gate(gate.clone());
        let eviction = tokio::spawn({
            let orchestrator = orchestrator.clone();
            async move { orchestrator.evict_expired_sandboxes().await }
        });

        tokio::time::timeout(Duration::from_secs(5), gate.claimed.wait())
            .await
            .expect("auto-eviction should claim the first expired sandbox");
        let first_metadata = orchestrator
            .get_sandbox(&first.id)
            .await?
            .expect("first sandbox should still exist while delete is blocked");
        assert_eq!(first_metadata.state, SandboxState::Killing);

        orchestrator
            .keep_alive_for(renewed.id, Some(Duration::from_secs(60)), true)
            .await?
            .expect("later stale candidate should be renewed while the first delete is blocked");

        tokio::time::timeout(Duration::from_secs(5), gate.release.wait())
            .await
            .expect("first auto-eviction release barrier should complete");
        let evicted = tokio::time::timeout(Duration::from_secs(5), eviction)
            .await
            .expect("auto-eviction batch should finish after release")
            .expect("auto-eviction task should not panic")?;
        assert_eq!(evicted, vec![first.id]);

        let renewed_metadata = orchestrator
            .get_sandbox(&renewed.id)
            .await?
            .expect("renewed later candidate should remain");
        assert_eq!(renewed_metadata.state, SandboxState::Running);
        assert_eq!(renewed_metadata.timeout, Some(Duration::from_secs(60)));
        assert!(!renewed_metadata.is_expired(std::time::SystemTime::now()));
        assert_proxy_ready(&orchestrator, &renewed.id).await?;
        tokio::time::timeout(
            Duration::from_secs(5),
            orchestrator.delete_sandbox(renewed.id),
        )
        .await
        .expect("renewed sandbox cleanup should not block on the consumed claim gate")?;
    }

    Ok(())
}

#[tokio::test]
async fn auto_evict_claim_prevents_late_keep_alive_success() -> Result<()> {
    setup();

    for (timeout_action, claimed_state, with_volume) in [
        (SandboxTimeoutAction::Pause, SandboxState::Pausing, false),
        (SandboxTimeoutAction::Delete, SandboxState::Killing, false),
        (SandboxTimeoutAction::Delete, SandboxState::Killing, true),
    ] {
        let control = Arc::new(ScriptedStoreControl::default());
        let orchestrator =
            make_orchestrator_without_background(ScriptedStore::new(control.clone()));
        let mut request = create_request(Some(60), &[]);
        request.timeout_action = timeout_action;
        if with_volume {
            request
                .volume_mounts
                .insert("/mnt/data".to_owned(), "vol_test".to_owned());
        }
        let created = orchestrator.create_sandbox(request).await?;
        let sandbox_id = created.id;

        orchestrator
            .store
            .update_if_state(&sandbox_id, &[SandboxState::Running], |metadata| {
                metadata.timeout = Some(Duration::from_secs(1));
                metadata.expires_at =
                    std::time::SystemTime::now().checked_sub(Duration::from_secs(1));
            })
            .await?;

        let gate = StoreClaimGate::new();
        control.set_claim_gate(gate.clone());
        let eviction = tokio::spawn({
            let orchestrator = orchestrator.clone();
            async move { orchestrator.evict_expired_sandboxes().await }
        });

        tokio::time::timeout(Duration::from_secs(5), gate.claimed.wait())
            .await
            .expect("auto-eviction should atomically claim the expired sandbox");

        let error = orchestrator
            .keep_alive_for(sandbox_id, Some(Duration::from_secs(60)), true)
            .await
            .expect_err("keep-alive must not succeed after auto-eviction has claimed the sandbox");
        assert!(matches!(
            error,
            OrchestratorError::InvalidSandboxState { state, .. } if state == claimed_state
        ));

        tokio::time::timeout(Duration::from_secs(5), gate.release.wait())
            .await
            .expect("auto-eviction release barrier should complete");
        let evicted = tokio::time::timeout(Duration::from_secs(5), eviction)
            .await
            .expect("auto-eviction should finish after release")
            .expect("auto-eviction task should not panic")?;
        assert_eq!(evicted, vec![sandbox_id]);

        match timeout_action {
            SandboxTimeoutAction::Pause => {
                let metadata = orchestrator
                    .get_sandbox(&sandbox_id)
                    .await?
                    .expect("auto-paused sandbox metadata should remain");
                assert_eq!(metadata.state, SandboxState::Paused);
                tokio::time::timeout(
                    Duration::from_secs(5),
                    orchestrator.delete_sandbox(sandbox_id),
                )
                .await
                .expect("paused sandbox cleanup should not block on the consumed claim gate")?;
            }
            SandboxTimeoutAction::Delete => {
                assert!(orchestrator.get_sandbox(&sandbox_id).await?.is_none());
            }
        }
    }

    Ok(())
}

#[tokio::test]
async fn orchestrator_list_filtered_returns_empty_on_non_matching_metadata() -> Result<()> {
    setup();
    let orchestrator = make_orchestrator().await;
    let case_id = Uuid::now_v7().to_string();
    let created = orchestrator
        .create_sandbox(create_request(
            Some(30),
            &[
                ("team", "alpha"),
                ("owner", "alice"),
                ("case_id", case_id.as_str()),
            ],
        ))
        .await?;

    let mut required_metadata = HashMap::new();
    required_metadata.insert("team".to_string(), "beta".to_string());

    let filtered = orchestrator
        .list_sandboxes_filtered(SandboxListFilter {
            states: Some(vec![SandboxState::Running]),
            user_metadata: Some(required_metadata),
            ..SandboxListFilter::matches_all()
        })
        .await?;
    assert!(
        filtered.is_empty(),
        "non-matching metadata filter should return empty list"
    );

    orchestrator.delete_sandbox(created.id).await?;
    Ok(())
}

#[tokio::test]
async fn orchestrator_delete_paused_sandbox_removes_metadata() -> Result<()> {
    setup();
    let persister = RecordingPersister::default();
    let orchestrator = make_orchestrator_without_background_with_factory_and_persister(
        InMemoryMetadataStore::new(),
        MockBackendFactory::new(),
        persister.clone(),
    );
    let case_id = Uuid::now_v7().to_string();
    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[("case_id", case_id.as_str())]))
        .await?;
    let sandbox_id = created.id;

    orchestrator.pause_sandbox(sandbox_id).await?;
    assert_metrics_values(&orchestrator, 1, 0, 0, 0, 0, 0).await;

    let paused = orchestrator
        .get_sandbox(&sandbox_id)
        .await?
        .expect("sandbox metadata should exist in paused state");
    assert_eq!(paused.state, SandboxState::Paused);
    assert_eq!(
        paused
            .user_metadata
            .as_ref()
            .and_then(|metadata| metadata.get("case_id"))
            .map(String::as_str),
        Some(case_id.as_str())
    );
    assert_proxy_paused(&orchestrator, &sandbox_id).await?;

    orchestrator.delete_sandbox(sandbox_id).await?;
    assert_eq!(
        persister.calls(),
        vec![
            RecordingCall::PrepareRuntimeRoot,
            RecordingCall::PersistPaused,
            RecordingCall::DeleteRecordAndArtifacts
        ]
    );
    assert!(orchestrator.get_sandbox(&sandbox_id).await?.is_none());
    assert_metrics_values(&orchestrator, 1, 0, 0, 0, 0, 0).await;
    assert_proxy_not_found(&orchestrator, &sandbox_id).await?;

    Ok(())
}

#[tokio::test]
async fn pause_failure_rolls_back_to_running_and_preserves_handle() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    let resume_calls = Arc::new(StdMutex::new(0usize));
    let resume_calls_for_hook = Arc::clone(&resume_calls);
    behavior.set_on_operation(
        MockOperation::Resume,
        Arc::new(move || {
            *resume_calls_for_hook
                .lock()
                .expect("resume call counter mutex poisoned") += 1;
        }),
    );
    behavior.push_action(
        MockOperation::Pause,
        MockAction::Fail {
            message: "forced pause failure".to_string(),
        },
    );
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(Arc::clone(&behavior)))
            .await;

    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[("team", "pause-failure")]))
        .await?;
    let sandbox_id = created.id;
    assert_metrics_values(
        &orchestrator,
        1,
        0,
        1,
        0,
        created.resources.cpu_count,
        created.resources.memory_mib,
    )
    .await;

    let err = orchestrator
        .pause_sandbox(sandbox_id)
        .await
        .expect_err("pause should fail when backend pause fails");
    assert!(matches!(
        err,
        OrchestratorError::SandboxOperationFailed {
            operation: SandboxOperation::Pause,
            ..
        }
    ));

    let metadata = orchestrator
        .get_sandbox(&sandbox_id)
        .await?
        .expect("sandbox should still exist after failed pause");
    assert_eq!(metadata.state, SandboxState::Running);
    assert_metrics_values(
        &orchestrator,
        1,
        0,
        1,
        0,
        created.resources.cpu_count,
        created.resources.memory_mib,
    )
    .await;
    assert_eq!(
        *resume_calls
            .lock()
            .expect("resume call counter mutex poisoned"),
        1,
        "recoverable pause failure should resume the backend before returning"
    );

    orchestrator.delete_sandbox(sandbox_id).await?;
    Ok(())
}

#[tokio::test]
async fn pause_failure_with_failed_recovery_removes_sandbox() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    behavior.push_action(
        MockOperation::Pause,
        MockAction::Fail {
            message: "forced pause failure".to_string(),
        },
    );
    behavior.push_action(
        MockOperation::Resume,
        MockAction::Fail {
            message: "forced resume failure".to_string(),
        },
    );
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(Arc::clone(&behavior)))
            .await;

    let created = orchestrator
        .create_sandbox(create_request(
            Some(60),
            &[("team", "pause-recovery-failure")],
        ))
        .await?;
    let sandbox_id = created.id;

    let err = orchestrator
        .pause_sandbox(sandbox_id)
        .await
        .expect_err("pause should fail terminally when the backend cannot recover");
    let message = format!("{err:#}");
    assert!(matches!(
        err,
        OrchestratorError::SandboxOperationFailed {
            operation: SandboxOperation::Pause,
            ..
        }
    ));
    assert!(message.contains("forced pause failure"), "{message}");
    assert!(message.contains("forced resume failure"), "{message}");

    assert!(orchestrator.get_sandbox(&sandbox_id).await?.is_none());
    assert_proxy_not_found(&orchestrator, &sandbox_id).await?;
    assert_eq!(behavior.stop_calls(), 1);
    assert_metrics_values(&orchestrator, 1, 0, 0, 0, 0, 0).await;
    Ok(())
}

#[tokio::test]
async fn concurrent_pause_when_leader_fails_maps_waiter_to_running_state() -> anyhow::Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    behavior.push_action(
        MockOperation::Pause,
        MockAction::FailAfter {
            delay: Duration::from_millis(150),
            message: "forced concurrent pause failure".to_string(),
        },
    );
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(behavior)).await;

    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[("team", "pause-join-failure")]))
        .await?;
    let sandbox_id = created.id;
    assert_metrics_values(
        &orchestrator,
        1,
        0,
        1,
        0,
        created.resources.cpu_count,
        created.resources.memory_mib,
    )
    .await;

    let orch1 = Arc::clone(&orchestrator);
    let orch2 = Arc::clone(&orchestrator);

    let h1 = tokio::spawn(async move { orch1.pause_sandbox(sandbox_id).await });
    sleep(Duration::from_millis(20)).await;
    let h2 = tokio::spawn(async move { orch2.pause_sandbox(sandbox_id).await });

    let r1 = h1.await.expect("pause leader should not panic");
    let r2 = h2.await.expect("pause waiter should not panic");

    let mut saw_pause_failed = false;
    let mut saw_waiter_running = false;
    for result in [r1, r2] {
        match result {
            Err(OrchestratorError::SandboxOperationFailed {
                operation: SandboxOperation::Pause,
                ..
            }) => saw_pause_failed = true,
            Err(OrchestratorError::InvalidSandboxState {
                state: SandboxState::Running,
                ..
            }) => saw_waiter_running = true,
            other => anyhow::bail!("unexpected concurrent pause result: {other:?}"),
        }
    }

    assert!(
        saw_pause_failed,
        "one caller should observe backend pause failure"
    );
    assert!(
        saw_waiter_running,
        "one caller should map joined pause outcome to InvalidSandboxState::Running"
    );
    assert_metrics_values(
        &orchestrator,
        1,
        0,
        1,
        0,
        created.resources.cpu_count,
        created.resources.memory_mib,
    )
    .await;

    orchestrator.delete_sandbox(sandbox_id).await?;
    Ok(())
}

#[tokio::test]
async fn concurrent_resume_when_leader_build_fails_is_consistent() -> anyhow::Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    behavior.push_action(
        MockOperation::BuildFromSnapshot,
        MockAction::FailAfter {
            delay: Duration::from_millis(250),
            message: "forced concurrent resume failure".to_string(),
        },
    );
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(behavior)).await;

    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[("team", "resume-join-failure")]))
        .await?;
    let id = created.id;
    orchestrator.pause_sandbox(id).await?;
    assert_metrics_values(&orchestrator, 1, 0, 0, 0, 0, 0).await;

    let orch1 = Arc::clone(&orchestrator);
    let orch2 = Arc::clone(&orchestrator);

    let h1 = tokio::spawn(async move { orch1.resume_sandbox(id, NewTimeout::UseExisting).await });
    sleep(Duration::from_millis(100)).await;
    let h2 = tokio::spawn(async move { orch2.resume_sandbox(id, NewTimeout::UseExisting).await });

    let r1 = h1.await.expect("resume leader should not panic");
    let r2 = h2.await.expect("resume waiter should not panic");

    let mut saw_launch_build_failed = false;
    for result in [r1, r2] {
        match result {
            Err(OrchestratorError::SandboxOperationFailed {
                operation: SandboxOperation::Build,
                ..
            }) => saw_launch_build_failed = true,
            Err(OrchestratorError::InvalidSandboxState {
                state: SandboxState::Paused,
                ..
            }) => {}
            Ok(metadata) if metadata.state == SandboxState::Running => {}
            other => anyhow::bail!("unexpected concurrent resume result: {other:?}"),
        }
    }
    assert!(
        saw_launch_build_failed,
        "at least one caller should observe launch build failure"
    );

    let final_state = orchestrator
        .get_sandbox(&id)
        .await?
        .expect("sandbox should still exist")
        .state;
    assert!(
        matches!(final_state, SandboxState::Paused | SandboxState::Running),
        "final state after concurrent resume failure race should be Paused or Running"
    );
    match final_state {
        SandboxState::Paused => assert_metrics_values(&orchestrator, 1, 0, 0, 0, 0, 0).await,
        SandboxState::Running => {
            assert_metrics_values(
                &orchestrator,
                1,
                0,
                1,
                0,
                created.resources.cpu_count,
                created.resources.memory_mib,
            )
            .await
        }
        _ => unreachable!(),
    }

    orchestrator.delete_sandbox(id).await?;
    Ok(())
}

#[tokio::test]
async fn failed_resume_stops_runtime_before_reclaiming_storage() -> Result<()> {
    setup();
    for operation in [MockOperation::StartNowait, MockOperation::WaitForReady] {
        let behavior = Arc::new(MockBehavior::new());
        let persister = RecordingPersister::default();
        let orchestrator = make_orchestrator_without_background_with_factory_and_persister(
            InMemoryMetadataStore::new(),
            MockBackendFactory::with_behavior(Arc::clone(&behavior)),
            persister.clone(),
        );
        let created = orchestrator
            .create_sandbox(create_request(Some(60), &[]))
            .await?;
        orchestrator.pause_sandbox(created.id).await?;
        persister.clear_calls();
        behavior.push_action(
            operation,
            MockAction::Fail {
                message: "resume failed".into(),
            },
        );
        assert!(orchestrator
            .resume_sandbox(created.id, NewTimeout::UseExisting)
            .await
            .is_err());
        assert_eq!(behavior.stop_calls(), 2);
        assert!(persister
            .calls()
            .contains(&RecordingCall::DeleteRecordAndArtifacts));
        assert!(orchestrator.get_sandbox(&created.id).await?.is_none());
        assert_proxy_not_found(&orchestrator, &created.id).await?;
    }
    Ok(())
}

#[tokio::test]
async fn failed_teardown_terminates_instance() -> anyhow::Result<()> {
    const CASE: &str = "AENV_TEST_FAILED_TEARDOWN";
    const ROOT: &str = "AENV_TEST_TEARDOWN_ROOT";
    if let Ok(case) = std::env::var(CASE) {
        setup();
        let root = PathBuf::from(std::env::var(ROOT)?);
        let _backing = tempfile::Builder::new()
            .prefix("backing")
            .rand_bytes(0)
            .tempdir_in(&root)?;
        let behavior = Arc::new(MockBehavior::new());
        let orchestrator = make_orchestrator_without_background_with_factory_and_persister(
            InMemoryMetadataStore::new(),
            MockBackendFactory::with_behavior(Arc::clone(&behavior)),
            RecordingPersister::default(),
        );
        let sandbox = orchestrator
            .create_sandbox(create_request(Some(60), &[]))
            .await?;
        if case == "resume" {
            orchestrator.pause_sandbox(sandbox.id).await?;
            behavior.push_action(
                MockOperation::StartNowait,
                MockAction::Fail {
                    message: "resume rejected".into(),
                },
            );
        }
        behavior.push_action(
            MockOperation::Stop,
            MockAction::Fail {
                message: "cannot confirm teardown".into(),
            },
        );
        match case.as_str() {
            "pause" => {
                let _ = orchestrator.pause_sandbox(sandbox.id).await;
            }
            "resume" => {
                let _ = orchestrator
                    .resume_sandbox(sandbox.id, NewTimeout::UseExisting)
                    .await;
            }
            "capture" => {
                behavior.push_action(
                    MockOperation::Snapshot,
                    MockAction::FailTerminal {
                        message: "capture failed terminally".into(),
                    },
                );
                let _ = orchestrator
                    .capture_snapshot(
                        sandbox.id,
                        crate::snapshot::SnapshotId::generate(),
                        crate::snapshot::SnapshotPlacement::Local,
                    )
                    .await;
            }
            _ => unreachable!(),
        }
        std::fs::write(root.join("returned"), b"operation returned")?;
        panic!("failed stop returned to caller");
    }
    for case in ["pause", "resume", "capture"] {
        let root = tempfile::tempdir()?;
        let output = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "orchestrator::service::tests::failed_teardown_terminates_instance",
                "--nocapture",
            ])
            .env(CASE, case)
            .env(ROOT, root.path())
            .output()?;
        assert_eq!(
            output.status.code(),
            Some(70),
            "{case}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(root.path().join("backing").is_dir(), "{case}");
        assert!(!root.path().join("returned").exists(), "{case}");
    }
    Ok(())
}

#[tokio::test]
async fn resume_deletes_old_record_before_publishing_running() -> Result<()> {
    setup();
    let persister = RecordingPersister::default();
    let control = Arc::new(ScriptedStoreControl::default());
    let orchestrator = make_orchestrator_without_background_with_factory_and_persister(
        ScriptedStore::new(Arc::clone(&control)),
        MockBackendFactory::new(),
        persister.clone(),
    );
    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[("team", "resume-persist")]))
        .await?;
    orchestrator.pause_sandbox(created.id).await?;
    persister.clear_calls();

    let observed_persister = persister.clone();
    *control.on_update.lock().unwrap() = Some(Arc::new(move |metadata| {
        if metadata.state == SandboxState::Running {
            assert!(
                observed_persister
                    .calls()
                    .contains(&RecordingCall::DeleteRecord),
                "a new pause must not become possible before the old resume record is deleted"
            );
        }
    }));

    orchestrator
        .resume_sandbox(created.id, NewTimeout::UseExisting)
        .await?;

    assert_eq!(
        persister.calls(),
        vec![
            RecordingCall::MarkResuming,
            RecordingCall::PrepareRuntimeRoot,
            RecordingCall::DeleteRecord,
        ]
    );
    let metadata = orchestrator
        .get_sandbox(&created.id)
        .await?
        .expect("metadata should remain after resume");
    assert_eq!(metadata.state, SandboxState::Running);
    assert!(
        metadata.paused_state.is_none(),
        "successful resume must consume the single-use paused continuation"
    );
    persister.clear_calls();

    orchestrator.delete_sandbox(created.id).await?;
    assert_eq!(
        persister.calls(),
        vec![RecordingCall::DeleteRecordAndArtifacts]
    );
    Ok(())
}

#[tokio::test]
async fn resume_mark_resuming_failure_restores_paused_metadata() -> Result<()> {
    setup();
    let persister = RecordingPersister::default();
    let orchestrator = make_orchestrator_without_background_with_factory_and_persister(
        InMemoryMetadataStore::new(),
        MockBackendFactory::new(),
        persister.clone(),
    );
    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[("team", "resume-mark-fail")]))
        .await?;
    orchestrator.pause_sandbox(created.id).await?;
    persister.clear_calls();
    persister.fail_next(RecordingCall::MarkResuming);

    let err = orchestrator
        .resume_sandbox(created.id, NewTimeout::UseExisting)
        .await
        .expect_err("resume should fail when persister cannot mark record resuming");

    assert!(matches!(err, OrchestratorError::InternalError(_)));
    assert_eq!(persister.calls(), vec![RecordingCall::MarkResuming]);
    let metadata = orchestrator
        .get_sandbox(&created.id)
        .await?
        .expect("metadata should remain after resume mark failure");
    assert_eq!(metadata.state, SandboxState::Paused);
    assert!(metadata.paused_state.is_some());
    assert_proxy_paused(&orchestrator, &created.id).await?;
    assert_metrics_values(&orchestrator, 1, 0, 0, 0, 0, 0).await;
    Ok(())
}

#[tokio::test]
async fn resume_build_failure_rolls_back_resuming_record() -> Result<()> {
    setup();
    let persister = RecordingPersister::default();
    let behavior = Arc::new(MockBehavior::new());
    let orchestrator = make_orchestrator_without_background_with_factory_and_persister(
        InMemoryMetadataStore::new(),
        MockBackendFactory::with_behavior(behavior.clone()),
        persister.clone(),
    );
    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[("team", "resume-launch-fail")]))
        .await?;
    orchestrator.pause_sandbox(created.id).await?;
    persister.clear_calls();
    behavior.push_action(
        MockOperation::BuildFromSnapshot,
        MockAction::Fail {
            message: "forced resume build failure".to_string(),
        },
    );

    let err = orchestrator
        .resume_sandbox(created.id, NewTimeout::UseExisting)
        .await
        .expect_err("resume should fail when paused sandbox construction fails");

    assert!(matches!(
        err,
        OrchestratorError::SandboxOperationFailed {
            operation: SandboxOperation::Build,
            ..
        }
    ));
    assert_eq!(
        persister.calls(),
        vec![
            RecordingCall::MarkResuming,
            RecordingCall::PrepareRuntimeRoot,
            RecordingCall::RollbackResuming
        ]
    );
    let metadata = orchestrator
        .get_sandbox(&created.id)
        .await?
        .expect("metadata should remain after resume launch failure");
    assert_eq!(metadata.state, SandboxState::Paused);
    assert_proxy_paused(&orchestrator, &created.id).await?;
    assert_metrics_values(&orchestrator, 1, 0, 0, 0, 0, 0).await;
    Ok(())
}

#[tokio::test]
async fn failed_resume_stays_resuming_when_durable_rollback_fails() -> Result<()> {
    setup();
    let persister = RecordingPersister::default();
    let behavior = Arc::new(MockBehavior::new());
    let orchestrator = make_orchestrator_without_background_with_factory_and_persister(
        InMemoryMetadataStore::new(),
        MockBackendFactory::with_behavior(behavior.clone()),
        persister.clone(),
    );
    let created = orchestrator
        .create_sandbox(create_request(
            Some(60),
            &[("team", "resume-rollback-fail")],
        ))
        .await?;
    orchestrator.pause_sandbox(created.id).await?;
    persister.clear_calls();
    persister.fail_next(RecordingCall::RollbackResuming);
    behavior.push_action(
        MockOperation::BuildFromSnapshot,
        MockAction::Fail {
            message: "forced resume with durable rollback failure".to_string(),
        },
    );

    orchestrator
        .resume_sandbox(created.id, NewTimeout::UseExisting)
        .await
        .expect_err("resume should retain the launch failure");

    assert_eq!(
        persister.calls(),
        vec![
            RecordingCall::MarkResuming,
            RecordingCall::PrepareRuntimeRoot,
            RecordingCall::RollbackResuming
        ]
    );
    assert_eq!(
        orchestrator
            .get_sandbox(&created.id)
            .await?
            .expect("failed rollback should retain fail-closed metadata")
            .state,
        SandboxState::Resuming
    );
    assert_eq!(
        orchestrator.proxy_lookup_for(&created.id).await?,
        ProxyLookupResult::Unavailable(SandboxState::Resuming)
    );
    Ok(())
}

#[tokio::test]
async fn delete_when_stop_fails_returns_error_and_allows_retry() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    behavior.push_action(
        MockOperation::Stop,
        MockAction::Fail {
            message: "forced stop failure".to_string(),
        },
    );
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(behavior)).await;

    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[("team", "delete-stop-failure")]))
        .await?;
    let sandbox_id = created.id;
    assert_metrics_values(
        &orchestrator,
        1,
        0,
        1,
        0,
        created.resources.cpu_count,
        created.resources.memory_mib,
    )
    .await;

    let err = orchestrator
        .delete_sandbox(sandbox_id)
        .await
        .expect_err("delete should fail when backend stop fails");
    assert!(matches!(
        err,
        OrchestratorError::SandboxOperationFailed {
            operation: SandboxOperation::Stop,
            ..
        }
    ));

    assert_eq!(
        orchestrator
            .get_sandbox(&sandbox_id)
            .await?
            .expect("Killing record")
            .state,
        SandboxState::Killing
    );
    orchestrator
        .store
        .update_if_state(&sandbox_id, &[SandboxState::Killing], |metadata| {
            metadata.expires_at = Some(std::time::UNIX_EPOCH);
        })
        .await?;
    assert!(orchestrator.evict_expired_sandboxes().await?.is_empty());
    assert_eq!(
        orchestrator.get_sandbox(&sandbox_id).await?.unwrap().state,
        SandboxState::Killing
    );
    orchestrator.delete_sandbox(sandbox_id).await?;
    assert!(orchestrator.get_sandbox(&sandbox_id).await?.is_none());
    assert_metrics_values(&orchestrator, 1, 0, 0, 0, 0, 0).await;
    Ok(())
}

#[tokio::test]
async fn paused_delete_persistence_failure_keeps_sandbox_retryable() -> Result<()> {
    setup();
    let persister = RecordingPersister::default();
    let orchestrator = make_orchestrator_without_background_with_factory_and_persister(
        InMemoryMetadataStore::new(),
        MockBackendFactory::new(),
        persister.clone(),
    );
    let created = orchestrator
        .create_sandbox(create_request(
            Some(60),
            &[("team", "paused-delete-persist")],
        ))
        .await?;
    orchestrator.pause_sandbox(created.id).await?;
    persister.clear_calls();
    persister.fail_next(RecordingCall::DeleteRecordAndArtifacts);

    let err = orchestrator
        .delete_sandbox(created.id)
        .await
        .expect_err("durable delete failure must not hide a paused sandbox");

    assert!(matches!(
        err,
        OrchestratorError::SandboxPersistenceFailed(_)
    ));
    let retained = orchestrator
        .get_sandbox(&created.id)
        .await?
        .expect("paused metadata should remain after durable delete failure");
    assert_eq!(retained.state, SandboxState::Paused);
    assert!(retained.paused_state.is_some());
    assert_eq!(
        persister.calls(),
        vec![RecordingCall::DeleteRecordAndArtifacts]
    );

    orchestrator.delete_sandbox(created.id).await?;
    assert!(orchestrator.get_sandbox(&created.id).await?.is_none());
    assert_eq!(
        persister.calls(),
        vec![
            RecordingCall::DeleteRecordAndArtifacts,
            RecordingCall::DeleteRecordAndArtifacts,
        ]
    );
    Ok(())
}

#[tokio::test]
async fn paused_delete_completes_when_artifact_retirement_fails() -> anyhow::Result<()> {
    setup();
    let temp = TempDir::new()?;
    let artifacts = temp.path().join("artifacts");
    let persister = FileBackedSandboxPersister::new(
        artifacts.clone(),
        crate::virtualization::VirtualizationMode::Kvm,
    )
    .with_durability(crate::local_store::LocalStoreDurability::Memory);
    let orchestrator = make_orchestrator_without_background_with_factory_and_persister(
        InMemoryMetadataStore::new(),
        MockBackendFactory::new(),
        persister,
    );
    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[]))
        .await?;
    orchestrator.pause_sandbox(created.id).await?;

    // Keep the real record and artifacts, but make directory retirement fail.
    let held_artifacts = temp.path().join("held-artifacts");
    tokio::fs::rename(&artifacts, &held_artifacts).await?;
    tokio::fs::write(&artifacts, b"not a directory").await?;
    let deleted = orchestrator.delete_sandbox(created.id).await;
    tokio::fs::remove_file(&artifacts).await?;
    tokio::fs::rename(&held_artifacts, &artifacts).await?;

    deleted?;
    assert!(orchestrator.get_sandbox(&created.id).await?.is_none());
    assert!(artifacts.join(created.id.to_string()).exists());

    let loaded = orchestrator
        .persister
        .load_all(&MockBackendFactory::new())
        .await?;
    assert!(loaded.is_empty(), "deleted sandbox must not be restored");
    assert!(!artifacts.join(created.id.to_string()).exists());
    Ok(())
}

#[tokio::test]
async fn resume_running_with_none_timeout_clears_timeout() -> Result<()> {
    setup();
    let orchestrator = make_orchestrator().await;
    let created = orchestrator
        .create_sandbox(create_request(
            Some(77),
            &[("team", "resume-running-none-timeout")],
        ))
        .await?;
    let sandbox_id = created.id;
    assert_metrics_values(
        &orchestrator,
        1,
        0,
        1,
        0,
        created.resources.cpu_count,
        created.resources.memory_mib,
    )
    .await;

    let resumed = orchestrator
        .resume_sandbox(sandbox_id, NewTimeout::None)
        .await?;
    assert_eq!(resumed.state, SandboxState::Running);
    assert_eq!(resumed.timeout, None);
    assert_metrics_values(
        &orchestrator,
        1,
        0,
        1,
        0,
        created.resources.cpu_count,
        created.resources.memory_mib,
    )
    .await;

    orchestrator.delete_sandbox(sandbox_id).await?;
    Ok(())
}

#[tokio::test]
async fn resume_rejects_paused_sandbox_from_other_virtualization_mode_without_mutation() {
    use crate::virtualization::VirtualizationMode;

    setup();
    let sandbox_id = SandboxId::new();
    let node_mode = ConfigManager::global_config().virtualization_mode;
    let sandbox_mode = match node_mode {
        VirtualizationMode::Kvm => VirtualizationMode::Pvm,
        VirtualizationMode::Pvm => VirtualizationMode::Kvm,
    };
    let persister = RecordingPersister::with_loaded(vec![SandboxMetadata {
        id: sandbox_id,
        state: SandboxState::Paused,
        virtualization_mode: sandbox_mode,
        paused_state: None,
        ..Default::default()
    }]);
    let orchestrator = Orchestrator::new_inner(
        InMemoryMetadataStore::new(),
        MockBackendFactory::new(),
        persister.clone(),
        test_image_cache(),
    )
    .await
    .expect("orchestrator should retain incompatible paused metadata");

    let listed = orchestrator.list_sandboxes().await.expect("list metadata");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, sandbox_id);
    assert_eq!(listed[0].virtualization_mode, sandbox_mode);

    let error = orchestrator
        .resume_sandbox(sandbox_id, NewTimeout::UseExisting)
        .await
        .expect_err("cross-mode paused sandbox must not resume");

    assert!(matches!(
        error,
        OrchestratorError::VirtualizationModeMismatch {
            resource,
            resource_mode,
            node_mode: actual_node_mode,
        } if resource == format!("paused sandbox {sandbox_id}")
            && resource_mode == sandbox_mode
            && actual_node_mode == node_mode
    ));
    let metadata = orchestrator
        .get_sandbox(&sandbox_id)
        .await
        .expect("get metadata")
        .expect("metadata remains visible");
    assert_eq!(metadata.state, SandboxState::Paused);
    assert_eq!(metadata.virtualization_mode, sandbox_mode);
    assert!(metadata.paused_state.is_none());
    assert_eq!(persister.calls(), vec![RecordingCall::LoadAll]);
}

#[tokio::test]
async fn auto_evict_expired_sandbox() -> anyhow::Result<()> {
    setup();
    let orchestrator = make_orchestrator().await;
    let case_id = Uuid::now_v7().to_string();
    let pause_request = create_request(Some(1), &[("case_id", case_id.as_str())]);
    let mut delete_request = pause_request.clone();
    delete_request.timeout_action = SandboxTimeoutAction::Delete;

    let to_pause = orchestrator.create_sandbox(pause_request).await?;
    let to_delete = orchestrator.create_sandbox(delete_request).await?;

    assert!(orchestrator.get_sandbox(&to_pause.id).await?.is_some());
    assert!(orchestrator.get_sandbox(&to_delete.id).await?.is_some());
    assert_metrics_values(
        &orchestrator,
        2,
        0,
        2,
        0,
        to_pause.resources.cpu_count + to_delete.resources.cpu_count,
        to_pause.resources.memory_mib + to_delete.resources.memory_mib,
    )
    .await;

    let auto_evict_timeout = Duration::from_secs(20);
    let poll_interval = Duration::from_millis(100);
    let deadline = std::time::Instant::now() + auto_evict_timeout;

    let mut paused = false;
    let mut deleted = false;
    while !(paused && deleted) {
        if !paused {
            let metadata = orchestrator
                .get_sandbox(&to_pause.id)
                .await?
                .expect("sandbox metadata should exist while waiting for auto-evict");

            if metadata.state == SandboxState::Paused {
                paused = true;
            }

            if std::time::Instant::now() >= deadline {
                orchestrator.delete_sandbox(to_pause.id).await?;
                return Err(anyhow::anyhow!(
                    "sandbox was not auto-paused before timeout, final state: {:?}",
                    metadata.state
                ));
            }
        }
        if !deleted {
            if orchestrator.get_sandbox(&to_delete.id).await?.is_none() {
                deleted = true;
            } else if std::time::Instant::now() >= deadline {
                orchestrator.delete_sandbox(to_delete.id).await?;
                return Err(anyhow::anyhow!(
                    "sandbox was not auto-deleted before timeout"
                ));
            }
        }

        sleep(poll_interval).await;
    }

    let paused_sandbox = orchestrator
        .get_sandbox(&to_pause.id)
        .await?
        .expect("sandbox should still exist after auto-pause");
    assert_eq!(paused_sandbox.state, SandboxState::Paused);
    assert_metrics_values(&orchestrator, 2, 0, 0, 0, 0, 0).await;
    assert_proxy_paused(&orchestrator, &to_pause.id).await?;

    orchestrator.delete_sandbox(to_pause.id).await?;
    assert!(orchestrator.get_sandbox(&to_pause.id).await?.is_none());
    assert_metrics_values(&orchestrator, 2, 0, 0, 0, 0, 0).await;
    assert_proxy_not_found(&orchestrator, &to_pause.id).await?;

    Ok(())
}

#[tokio::test]
async fn auto_evict_task_does_not_keep_orchestrator_alive() -> anyhow::Result<()> {
    setup();
    let orchestrator = make_orchestrator().await;
    let weak = Arc::downgrade(&orchestrator);

    drop(orchestrator);
    tokio::task::yield_now().await;

    assert!(weak.upgrade().is_none());
    Ok(())
}

#[tokio::test]
async fn shutdown_pauses_running_sandboxes_and_rejects_new_lifecycle_operations() -> Result<()> {
    setup();
    let persister = RecordingPersister::default();
    let orchestrator = make_orchestrator_without_background_with_factory_and_persister(
        InMemoryMetadataStore::new(),
        MockBackendFactory::new(),
        persister.clone(),
    );
    let first = orchestrator
        .create_sandbox(create_request(Some(60), &[("team", "shutdown-all-1")]))
        .await?;
    let second = orchestrator
        .create_sandbox(create_request(Some(60), &[("team", "shutdown-all-2")]))
        .await?;
    assert_metrics_values(
        &orchestrator,
        2,
        0,
        2,
        0,
        first.resources.cpu_count + second.resources.cpu_count,
        first.resources.memory_mib + second.resources.memory_mib,
    )
    .await;

    orchestrator.shutdown().await?;

    let sandboxes = orchestrator.list_sandboxes().await?;
    assert_eq!(sandboxes.len(), 2);
    assert!(sandboxes
        .iter()
        .all(|metadata| metadata.state == SandboxState::Paused));
    assert_metrics_values(&orchestrator, 2, 0, 0, 0, 0, 0).await;
    assert_proxy_paused(&orchestrator, &first.id).await?;
    assert_proxy_paused(&orchestrator, &second.id).await?;
    assert_eq!(
        persister.calls(),
        vec![
            RecordingCall::PrepareRuntimeRoot,
            RecordingCall::PrepareRuntimeRoot,
            RecordingCall::PersistPaused,
            RecordingCall::PersistPaused
        ]
    );

    let err = orchestrator
        .create_sandbox(create_request(Some(60), &[("team", "shutdown-reject")]))
        .await
        .expect_err("shutdown orchestrator should reject new sandbox creation");
    assert!(matches!(err, OrchestratorError::ShuttingDown));
    assert_metrics_values(&orchestrator, 2, 1, 0, 0, 0, 0).await;

    Ok(())
}

#[tokio::test]
async fn shutdown_retries_pause_failures_and_preserves_sandbox_on_success() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    behavior.push_action(
        MockOperation::Pause,
        MockAction::Fail {
            message: "shutdown pause failure".to_string(),
        },
    );
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(behavior)).await;

    let created = orchestrator
        .create_sandbox(create_request(
            Some(60),
            &[("team", "shutdown-pause-retry")],
        ))
        .await?;
    let sandbox_id = created.id;

    orchestrator.shutdown().await?;

    let metadata = orchestrator
        .get_sandbox(&sandbox_id)
        .await?
        .expect("sandbox metadata should remain after shutdown retry succeeds");
    assert_eq!(metadata.state, SandboxState::Paused);

    Ok(())
}

#[tokio::test(start_paused = true)]
async fn shutdown_preserves_sandbox_that_finishes_snapshot_during_final_pass() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    behavior.push_action(
        MockOperation::Snapshot,
        MockAction::SucceedAfter(Duration::from_secs(121)),
    );
    let orchestrator = make_orchestrator_without_background_with_factory(
        InMemoryMetadataStore::new(),
        MockBackendFactory::with_behavior(behavior.clone()),
    );
    let created = orchestrator
        .create_sandbox(create_request(Some(600), &[]))
        .await?;
    let capture = orchestrator.clone().capture_snapshot_inner(
        created.id,
        crate::snapshot::SnapshotId::generate(),
        crate::snapshot::SnapshotPlacement::Distributed,
    );
    tokio::pin!(capture);
    assert!(futures::poll!(&mut capture).is_pending());
    let cleanup = orchestrator.run_shutdown_cleanup();
    tokio::pin!(cleanup);
    assert!(futures::poll!(&mut cleanup).is_pending());

    // Let the first two shutdown waits time out, then finish the snapshot
    // while the third and final pass is waiting.
    tokio::time::advance(Duration::from_secs(60)).await;
    assert!(futures::poll!(&mut cleanup).is_pending());
    tokio::time::advance(Duration::from_secs(60)).await;
    assert!(futures::poll!(&mut cleanup).is_pending());
    tokio::time::advance(Duration::from_secs(1)).await;
    capture.await?;
    cleanup.await?;

    let metadata = orchestrator.get_sandbox(&created.id).await?.unwrap();
    assert_eq!(metadata.state, SandboxState::Paused);
    assert_eq!(behavior.stop_calls(), 1);
    assert!(orchestrator.sandboxes.read().await.is_empty());
    Ok(())
}

#[tokio::test]
async fn shutdown_stops_unsaved_sandbox_after_exhausting_pause_retries() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    for pass in 1..=3 {
        behavior.push_action(
            MockOperation::Pause,
            MockAction::Fail {
                message: format!("shutdown pause failure pass {pass}"),
            },
        );
    }
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(Arc::clone(&behavior)))
            .await;

    let created = orchestrator
        .create_sandbox(create_request(
            Some(60),
            &[("team", "shutdown-pause-failure")],
        ))
        .await?;

    let err = orchestrator
        .shutdown()
        .await
        .expect_err("shutdown should fail after exhausting pause retries");
    assert!(matches!(err, OrchestratorError::InternalError(_)));
    assert!(err.to_string().contains("shutdown pause failure pass 3"));

    assert_eq!(behavior.stop_calls(), 1);
    assert_proxy_not_found(&orchestrator, &created.id).await?;
    assert!(orchestrator.sandboxes.read().await.is_empty());

    Ok(())
}

#[tokio::test]
async fn shutdown_reuses_recorded_success_instead_of_running_cleanup_again() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(Arc::clone(&behavior)))
            .await;

    let created = orchestrator
        .create_sandbox(create_request(
            Some(60),
            &[("team", "shutdown-memoized-failure")],
        ))
        .await?;
    let sandbox_id = created.id;

    orchestrator.shutdown().await?;
    let stop_calls = behavior.stop_calls();
    orchestrator.shutdown().await?;
    assert_eq!(behavior.stop_calls(), stop_calls);

    let metadata = orchestrator
        .get_sandbox(&sandbox_id)
        .await?
        .expect("paused sandbox metadata should remain after shutdown");
    assert_eq!(metadata.state, SandboxState::Paused);

    Ok(())
}

#[tokio::test]
async fn launch_sandbox_rejects_when_orchestrator_is_already_shutting_down() -> Result<()> {
    setup();
    let orchestrator = make_orchestrator_without_background_with_factory(
        InMemoryMetadataStore::new(),
        MockBackendFactory::new(),
    );
    orchestrator.is_shutting_down.store(true, Ordering::Release);

    let err = Arc::clone(&orchestrator)
        .launch_sandbox(create_launch_plan_with_resources(SandboxId::new()))
        .await
        .expect_err("launch_sandbox should reject when shutdown has already begun");

    assert!(matches!(err, OrchestratorError::ShuttingDown));
    assert!(orchestrator.store.list().await?.is_empty());
    assert_eq!(
        current_metrics(orchestrator.as_ref()).await,
        OrchestratorMetrics::default()
    );
    Ok(())
}

#[tokio::test]
async fn launch_sandbox_create_add_failure_stops_backend_and_reverts_metrics() -> Result<()> {
    setup();
    let store_control = Arc::new(ScriptedStoreControl::default());
    store_control.push_add_action(StoreAction::Fail(StoreError::Backend {
        source: anyhow::anyhow!("forced add failure"),
    }));
    let backend_control = Arc::new(MockBehavior::new());
    let orchestrator = make_orchestrator_without_background_with_factory(
        ScriptedStore::new(store_control),
        MockBackendFactory::with_behavior(backend_control.clone()),
    );

    let err = Arc::clone(&orchestrator)
        .launch_sandbox(create_launch_plan_with_resources(SandboxId::new()))
        .await
        .expect_err("launch_sandbox should fail when persisting creating metadata fails");

    assert!(matches!(err, OrchestratorError::StoreOperationFailed(_)));
    assert_eq!(backend_control.stop_calls(), 1);
    assert!(orchestrator.sandboxes.read().await.is_empty());
    assert!(orchestrator.store.list().await?.is_empty());
    assert_eq!(
        current_metrics(orchestrator.as_ref()).await,
        OrchestratorMetrics::default()
    );
    Ok(())
}

#[tokio::test]
async fn launch_sandbox_create_starts_timeout_after_ready() -> Result<()> {
    setup();
    let store_control = Arc::new(ScriptedStoreControl::default());
    let saw_creating_expiry = Arc::new(StdMutex::new(None));
    let saw_creating_expiry_for_hook = Arc::clone(&saw_creating_expiry);
    store_control.set_on_add(Arc::new(move |metadata| {
        *saw_creating_expiry_for_hook
            .lock()
            .expect("creating expiry mutex poisoned") = Some(metadata.expires_at);
    }));
    let orchestrator = make_orchestrator_without_background(ScriptedStore::new(store_control));

    let created = Arc::clone(&orchestrator)
        .launch_sandbox(create_launch_plan_with_resources(SandboxId::new()))
        .await?;

    assert_eq!(
        *saw_creating_expiry
            .lock()
            .expect("creating expiry mutex poisoned"),
        Some(None),
        "creating metadata should not start the timeout clock"
    );
    assert_eq!(created.timeout, Some(Duration::from_secs(15)));
    assert!(
        created.expires_at.is_some(),
        "running metadata should start the timeout clock"
    );

    orchestrator.delete_sandbox(created.id).await?;
    Ok(())
}

#[tokio::test]
async fn launch_sandbox_shutdown_just_after_start_stops_without_persisting_state() -> Result<()> {
    setup();
    let backend_control = Arc::new(MockBehavior::new());
    backend_control.push_action(
        MockOperation::StartNowait,
        MockAction::SucceedAfter(Duration::from_millis(10)),
    );
    let orchestrator = make_orchestrator_without_background_with_factory(
        InMemoryMetadataStore::new(),
        MockBackendFactory::with_behavior(backend_control.clone()),
    );
    let orchestrator_weak = Arc::downgrade(&orchestrator);
    backend_control.set_on_operation(
        MockOperation::StartNowait,
        Arc::new(move || {
            if let Some(orchestrator) = orchestrator_weak.upgrade() {
                orchestrator.is_shutting_down.store(true, Ordering::Release);
            }
        }),
    );

    let err = Arc::clone(&orchestrator)
        .launch_sandbox(create_launch_plan_with_resources(SandboxId::new()))
        .await
        .expect_err("launch_sandbox should stop after start if shutdown begins immediately");

    assert!(matches!(err, OrchestratorError::ShuttingDown));
    assert_eq!(backend_control.stop_calls(), 1);
    assert!(orchestrator.sandboxes.read().await.is_empty());
    assert!(orchestrator.store.list().await?.is_empty());
    assert_eq!(
        current_metrics(orchestrator.as_ref()).await,
        OrchestratorMetrics::default()
    );
    Ok(())
}

#[tokio::test]
async fn launch_sandbox_shutdown_before_wait_for_ready_rolls_back_create_state() -> Result<()> {
    setup();
    let store_control = Arc::new(ScriptedStoreControl::default());
    let backend_control = Arc::new(MockBehavior::new());
    let orchestrator = make_orchestrator_without_background_with_factory(
        ScriptedStore::new(store_control.clone()),
        MockBackendFactory::with_behavior(backend_control.clone()),
    );
    let orchestrator_weak = Arc::downgrade(&orchestrator);
    store_control.set_on_add(Arc::new(move |_| {
        if let Some(orchestrator) = orchestrator_weak.upgrade() {
            orchestrator.is_shutting_down.store(true, Ordering::Release);
        }
    }));

    let err = Arc::clone(&orchestrator)
        .launch_sandbox(create_launch_plan_with_resources(SandboxId::new()))
        .await
        .expect_err("launch_sandbox should roll back if shutdown starts before readiness wait");

    assert!(matches!(err, OrchestratorError::ShuttingDown));
    assert_eq!(backend_control.stop_calls(), 1);
    assert!(orchestrator.sandboxes.read().await.is_empty());
    assert!(orchestrator.store.list().await?.is_empty());
    assert_eq!(
        current_metrics(orchestrator.as_ref()).await,
        OrchestratorMetrics::default()
    );
    Ok(())
}

#[tokio::test]
async fn launch_sandbox_shutdown_after_ready_rolls_back_create_state() -> Result<()> {
    setup();
    let backend_control = Arc::new(MockBehavior::new());
    backend_control.push_action(
        MockOperation::WaitForReady,
        MockAction::SucceedAfter(Duration::from_millis(10)),
    );
    let orchestrator = make_orchestrator_without_background_with_factory(
        InMemoryMetadataStore::new(),
        MockBackendFactory::with_behavior(backend_control.clone()),
    );
    let orchestrator_weak = Arc::downgrade(&orchestrator);
    backend_control.set_on_operation(
        MockOperation::WaitForReady,
        Arc::new(move || {
            if let Some(orchestrator) = orchestrator_weak.upgrade() {
                orchestrator.is_shutting_down.store(true, Ordering::Release);
            }
        }),
    );

    let err = Arc::clone(&orchestrator)
        .launch_sandbox(create_launch_plan_with_resources(SandboxId::new()))
        .await
        .expect_err("launch_sandbox should roll back if shutdown starts after readiness");

    assert!(matches!(err, OrchestratorError::ShuttingDown));
    assert_eq!(backend_control.stop_calls(), 1);
    assert!(orchestrator.sandboxes.read().await.is_empty());
    assert!(orchestrator.store.list().await?.is_empty());
    assert_eq!(
        current_metrics(orchestrator.as_ref()).await,
        OrchestratorMetrics::default()
    );
    Ok(())
}

#[tokio::test]
async fn launch_sandbox_create_running_metadata_persist_failure_rolls_back() -> Result<()> {
    setup();
    let store_control = Arc::new(ScriptedStoreControl::default());
    store_control.push_update_if_state_action(StoreAction::Fail(StoreError::Backend {
        source: anyhow::anyhow!("forced running update failure"),
    }));
    let backend_control = Arc::new(MockBehavior::new());
    let orchestrator = make_orchestrator_without_background_with_factory(
        ScriptedStore::new(store_control),
        MockBackendFactory::with_behavior(backend_control.clone()),
    );

    let err = Arc::clone(&orchestrator)
        .launch_sandbox(create_launch_plan_with_resources(SandboxId::new()))
        .await
        .expect_err("launch_sandbox should fail when persisting running metadata fails");

    assert!(matches!(err, OrchestratorError::StoreOperationFailed(_)));
    assert_eq!(backend_control.stop_calls(), 1);
    assert!(orchestrator.sandboxes.read().await.is_empty());
    assert!(orchestrator.store.list().await?.is_empty());
    assert_eq!(
        current_metrics(orchestrator.as_ref()).await,
        OrchestratorMetrics::default()
    );
    Ok(())
}

#[tokio::test]
async fn launch_sandbox_create_missing_proxy_target_never_publishes_running() -> Result<()> {
    setup();
    let backend_control = Arc::new(MockBehavior::new());
    let store_control = Arc::new(ScriptedStoreControl::default());
    *store_control.on_update.lock().unwrap() = Some(Arc::new(|metadata| {
        assert_ne!(
            metadata.state,
            SandboxState::Running,
            "a launch without a proxy target is not ready"
        );
    }));
    let orchestrator = make_orchestrator_without_background_with_factory(
        ScriptedStore::new(store_control),
        MockBackendFactory::with_behavior_and_host_ip(backend_control.clone(), None),
    );

    let err = Arc::clone(&orchestrator)
        .launch_sandbox(create_launch_plan_with_resources(SandboxId::new()))
        .await
        .expect_err("launch_sandbox should roll back if ready sandbox has no proxy target");

    match err {
        OrchestratorError::InternalError(message) => {
            assert!(message.contains("missing host interaction IP"));
        }
        other => panic!("expected internal error for missing proxy target, got {other:?}"),
    }
    assert_eq!(backend_control.stop_calls(), 1);
    assert!(orchestrator.sandboxes.read().await.is_empty());
    assert!(orchestrator.store.list().await?.is_empty());
    assert_eq!(
        current_metrics(orchestrator.as_ref()).await,
        OrchestratorMetrics::default()
    );
    Ok(())
}

#[tokio::test]
async fn launch_sandbox_create_with_stale_handle_skips_proxy_route_publication() -> Result<()> {
    setup();
    let sandbox_id = SandboxId::new();
    let backend_control = Arc::new(MockBehavior::new());
    backend_control.push_action(
        MockOperation::WaitForReady,
        MockAction::SucceedAfter(Duration::from_millis(10)),
    );
    let orchestrator = make_orchestrator_without_background_with_factory(
        InMemoryMetadataStore::new(),
        MockBackendFactory::with_behavior(backend_control.clone()),
    );
    let replacement_control = Arc::new(MockBehavior::new());
    let replacement_handle: SandboxHandle =
        Arc::new(Mutex::new(Box::new(MockSandboxBackend::new_with_host_ip(
            replacement_control,
            Some(Ipv4Addr::new(127, 0, 0, 2)),
        ))));
    let sandbox_id_for_hook = sandbox_id;
    let replacement_for_hook = replacement_handle.clone();
    let orchestrator_weak = Arc::downgrade(&orchestrator);
    backend_control.set_on_operation(
        MockOperation::WaitForReady,
        Arc::new(move || {
            if let Some(orchestrator) = orchestrator_weak.upgrade() {
                let sandbox_id = sandbox_id_for_hook;
                let replacement = replacement_for_hook.clone();
                tokio::spawn(async move {
                    orchestrator
                        .sandboxes
                        .write()
                        .await
                        .insert(sandbox_id, replacement);
                });
            }
        }),
    );

    let metadata = Arc::clone(&orchestrator)
        .launch_sandbox(create_launch_plan_with_resources(sandbox_id))
        .await?;

    assert_eq!(metadata.state, SandboxState::Running);
    assert_eq!(
        orchestrator.proxy_lookup_for(&sandbox_id).await?,
        ProxyLookupResult::RouteMissing
    );
    let persisted = orchestrator
        .store
        .get(&sandbox_id)
        .await?
        .expect("running metadata should remain persisted");
    assert_eq!(persisted.state, SandboxState::Running);
    assert_eq!(
        current_metrics(orchestrator.as_ref())
            .await
            .running_sandbox_count,
        1
    );
    Ok(())
}

#[tokio::test]
async fn resume_metadata_failure_invalidates_paused_state() -> Result<()> {
    setup();
    let sandbox_id = SandboxId::new();
    let paused_metadata = paused_resume_metadata(sandbox_id);
    let mut resuming_metadata = paused_metadata.clone();
    resuming_metadata.state = SandboxState::Resuming;

    let store_control = Arc::new(ScriptedStoreControl::default());
    store_control.push_update_if_state_action(StoreAction::Fail(StoreError::Backend {
        source: anyhow::anyhow!("forced running update failure on resume"),
    }));
    let backend_control = Arc::new(MockBehavior::new());
    let orchestrator = make_orchestrator_without_background_with_factory(
        ScriptedStore::new(store_control),
        MockBackendFactory::with_behavior(backend_control.clone()),
    );
    orchestrator.store.add(resuming_metadata).await?;

    let err = Arc::clone(&orchestrator)
        .launch_sandbox(resume_launch_plan(sandbox_id))
        .await
        .expect_err("resume launch should fail when running metadata update fails");

    assert!(matches!(err, OrchestratorError::StoreOperationFailed(_)));
    assert_eq!(backend_control.stop_calls(), 1);
    assert!(orchestrator.sandboxes.read().await.is_empty());
    assert!(orchestrator.store.get(&sandbox_id).await?.is_none());
    assert_proxy_not_found(&orchestrator, &sandbox_id).await?;
    assert_eq!(
        current_metrics(orchestrator.as_ref()).await,
        OrchestratorMetrics::default()
    );
    Ok(())
}

#[tokio::test]
async fn resume_readiness_failure_removes_persisted_state() -> Result<()> {
    setup();
    let sandbox_id = SandboxId::new();
    let paused_metadata = SandboxMetadata {
        id: sandbox_id,
        state: SandboxState::Paused,
        paused_state: Some(Arc::new(MockSnapshot)),
        ..Default::default()
    };

    let persister = RecordingPersister::default();
    let backend_control = Arc::new(MockBehavior::new());
    backend_control.push_action(
        MockOperation::WaitForReady,
        MockAction::Fail {
            message: "forced resume wait failure".to_string(),
        },
    );
    let orchestrator = make_orchestrator_without_background_with_factory_and_persister(
        InMemoryMetadataStore::new(),
        MockBackendFactory::with_behavior(backend_control.clone()),
        persister.clone(),
    );
    orchestrator.store.add(paused_metadata).await?;

    let err = Arc::clone(&orchestrator)
        .resume_sandbox(sandbox_id, NewTimeout::UseExisting)
        .await
        .expect_err("resume should fail when readiness fails");

    assert!(matches!(
        err,
        OrchestratorError::SandboxOperationFailed { .. }
    ));
    assert_eq!(backend_control.stop_calls(), 1);
    assert!(orchestrator.sandboxes.read().await.is_empty());
    assert!(orchestrator.store.get(&sandbox_id).await?.is_none());
    assert_eq!(
        persister.calls(),
        vec![
            RecordingCall::MarkResuming,
            RecordingCall::PrepareRuntimeRoot,
            RecordingCall::DeleteRecordAndArtifacts,
        ]
    );
    Ok(())
}

#[tokio::test]
async fn resume_build_failure_preserves_persisted_state() -> Result<()> {
    setup();
    let sandbox_id = SandboxId::new();
    let paused_metadata = SandboxMetadata {
        id: sandbox_id,
        state: SandboxState::Paused,
        paused_state: Some(Arc::new(MockSnapshot)),
        ..Default::default()
    };

    let persister = RecordingPersister::default();
    let backend_control = Arc::new(MockBehavior::new());
    backend_control.push_action(
        MockOperation::BuildFromSnapshot,
        MockAction::Fail {
            message: "forced resume build failure".to_string(),
        },
    );
    let orchestrator = make_orchestrator_without_background_with_factory_and_persister(
        InMemoryMetadataStore::new(),
        MockBackendFactory::with_behavior(backend_control),
        persister.clone(),
    );
    orchestrator.store.add(paused_metadata).await?;

    let err = Arc::clone(&orchestrator)
        .resume_sandbox(sandbox_id, NewTimeout::UseExisting)
        .await
        .expect_err("resume build failure should be retryable before source state is consumed");

    assert!(matches!(
        err,
        OrchestratorError::SandboxOperationFailed {
            operation: SandboxOperation::Build,
            ..
        }
    ));
    let restored = orchestrator
        .store
        .get(&sandbox_id)
        .await?
        .expect("pre-consume failure should retain paused metadata");
    assert_eq!(restored.state, SandboxState::Paused);
    assert!(restored.paused_state.is_some());
    assert_eq!(
        persister.calls(),
        vec![
            RecordingCall::MarkResuming,
            RecordingCall::PrepareRuntimeRoot,
            RecordingCall::RollbackResuming
        ]
    );
    Ok(())
}

#[tokio::test]
async fn resume_missing_proxy_target_invalidates_paused_state() -> Result<()> {
    setup();
    let sandbox_id = SandboxId::new();
    let paused_metadata = paused_resume_metadata(sandbox_id);
    let mut resuming_metadata = paused_metadata.clone();
    resuming_metadata.state = SandboxState::Resuming;

    let backend_control = Arc::new(MockBehavior::new());
    let orchestrator = make_orchestrator_without_background_with_factory(
        InMemoryMetadataStore::new(),
        MockBackendFactory::with_behavior_and_host_ip(backend_control.clone(), None),
    );
    orchestrator.store.add(resuming_metadata).await?;

    let err = Arc::clone(&orchestrator)
        .launch_sandbox(resume_launch_plan(sandbox_id))
        .await
        .expect_err("resume launch should fail when restored sandbox has no proxy target");

    match err {
        OrchestratorError::InternalError(message) => {
            assert!(message.contains("missing host interaction IP"));
        }
        other => panic!("expected internal error for missing proxy target, got {other:?}"),
    }
    assert_eq!(backend_control.stop_calls(), 1);
    assert!(orchestrator.sandboxes.read().await.is_empty());
    assert!(orchestrator.store.get(&sandbox_id).await?.is_none());
    assert_proxy_not_found(&orchestrator, &sandbox_id).await?;
    assert_eq!(
        current_metrics(orchestrator.as_ref()).await,
        OrchestratorMetrics::default()
    );
    Ok(())
}

#[tokio::test]
async fn create_sandbox_records_failed_create_when_launch_start_fails() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    behavior.push_action(
        MockOperation::StartNowait,
        MockAction::FailAfter {
            delay: Duration::from_millis(10),
            message: "forced start_nowait failure".to_string(),
        },
    );
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(behavior)).await;

    let err = orchestrator
        .create_sandbox(create_request(
            Some(30),
            &[("team", "create-start-failure")],
        ))
        .await
        .expect_err("create_sandbox should fail when start_nowait fails");

    assert!(matches!(
        err,
        OrchestratorError::SandboxOperationFailed {
            operation: SandboxOperation::Start,
            ..
        }
    ));

    assert!(
        orchestrator.list_sandboxes().await?.is_empty(),
        "failed create must not leave persisted sandbox metadata"
    );

    Ok(())
}

#[tokio::test]
async fn create_sandbox_records_failed_create_when_launch_wait_ready_fails() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    behavior.push_action(
        MockOperation::WaitForReady,
        MockAction::Fail {
            message: "forced wait_for_ready failure".to_string(),
        },
    );
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(behavior)).await;

    let err = orchestrator
        .create_sandbox(create_request(
            Some(30),
            &[("team", "create-ready-failure")],
        ))
        .await
        .expect_err("create_sandbox should fail when wait_for_ready fails");

    assert!(matches!(
        err,
        OrchestratorError::SandboxOperationFailed {
            operation: SandboxOperation::WaitReady,
            ..
        }
    ));

    assert!(
        orchestrator.list_sandboxes().await?.is_empty(),
        "failed readiness must clean up in-memory handle and metadata"
    );

    Ok(())
}

#[tokio::test]
async fn create_sandbox_reports_build_failure_and_leaves_store_empty() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    behavior.push_action(
        MockOperation::Build,
        MockAction::Fail {
            message: "forced build failure".to_string(),
        },
    );
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(behavior)).await;

    let err = orchestrator
        .create_sandbox(create_request(
            Some(30),
            &[("team", "create-build-failure")],
        ))
        .await
        .expect_err("create_sandbox should fail when build fails");

    assert!(matches!(
        err,
        OrchestratorError::SandboxOperationFailed {
            operation: SandboxOperation::Build,
            ..
        }
    ));
    assert!(orchestrator.list_sandboxes().await?.is_empty());

    Ok(())
}

#[tokio::test]
async fn fork_sandbox_creates_running_children_from_one_source() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    behavior.push_action(MockOperation::Build, MockAction::Succeed);
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(Arc::clone(&behavior)))
            .await;
    let mut request = create_request(Some(60), &[("team", "batch-fork-source")]);
    request.secure = true;
    let source = orchestrator.create_sandbox(request).await?;
    assert!(source.secure);
    let source_token = orchestrator
        .get_envd_access_token(&source)
        .expect("secure source has a token");
    behavior.push_action(
        MockOperation::Build,
        MockAction::Fail {
            message: "fork should not use the fresh build path".to_string(),
        },
    );

    let outcomes = orchestrator
        .fork_sandbox(source.id, 3, NewTimeout::UseExisting)
        .await?;
    let children = outcomes.into_iter().collect::<StdResult<Vec<_>, _>>()?;

    assert_eq!(children.len(), 3);
    let mut child_tokens = Vec::with_capacity(children.len());
    for child in &children {
        assert_ne!(child.id, source.id);
        assert_eq!(child.state, SandboxState::Running);
        assert_eq!(child.snapshot_id, source.snapshot_id);
        assert_eq!(child.user_metadata, source.user_metadata);
        assert_eq!(child.timeout, source.timeout);
        assert!(child.secure);
        let child_token = orchestrator
            .get_envd_access_token(child)
            .expect("secure child has a token");
        assert_ne!(child_token, source_token);
        assert!(!child_tokens.contains(&child_token));
        child_tokens.push(child_token);
        assert_proxy_ready(&orchestrator, &child.id).await?;
    }
    let source_after = orchestrator
        .get_sandbox(&source.id)
        .await?
        .expect("source sandbox should remain after batch fork");
    assert_eq!(source_after.state, SandboxState::Running);
    assert_eq!(source_after.timeout, source.timeout);
    assert_proxy_ready(&orchestrator, &source.id).await?;
    assert_metrics_values(
        &orchestrator,
        4,
        0,
        4,
        0,
        source_after.resources.cpu_count * 4,
        source_after.resources.memory_mib * 4,
    )
    .await;

    for child in children {
        orchestrator.delete_sandbox(child.id).await?;
    }
    orchestrator.delete_sandbox(source.id).await?;
    Ok(())
}

#[tokio::test]
async fn fork_sandbox_keeps_successful_siblings_when_one_start_fails() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(Arc::clone(&behavior)))
            .await;
    let source = orchestrator
        .create_sandbox(create_request(Some(60), &[("team", "partial-fork")]))
        .await?;

    behavior.push_action(MockOperation::ForkChild, MockAction::Succeed);
    behavior.push_action(
        MockOperation::ForkChild,
        MockAction::Fail {
            message: "injected child start failure".to_string(),
        },
    );
    behavior.push_action(MockOperation::ForkChild, MockAction::Succeed);

    let outcomes = orchestrator
        .fork_sandbox(source.id, 3, NewTimeout::Set(Duration::from_secs(30)))
        .await?;

    assert_eq!(outcomes.len(), 3);
    assert_eq!(outcomes.iter().filter(|outcome| outcome.is_ok()).count(), 2);
    let failed_child_id = match outcomes
        .iter()
        .find_map(|outcome| outcome.as_ref().err())
        .expect("one fork should fail")
    {
        OrchestratorError::SandboxOperationFailed {
            sandbox_id,
            operation: SandboxOperation::Fork,
            source,
        } => {
            assert!(source
                .chain()
                .any(|cause| cause.to_string().contains("injected child start failure")));
            *sandbox_id
        }
        err => panic!("unexpected fork outcome error: {err:?}"),
    };

    let successful_children = outcomes
        .into_iter()
        .filter_map(std::result::Result::ok)
        .collect::<Vec<_>>();
    assert!(successful_children
        .iter()
        .all(|child| child.id != failed_child_id));
    for child in &successful_children {
        assert_eq!(child.state, SandboxState::Running);
        assert_eq!(child.timeout, Some(Duration::from_secs(30)));
        assert_proxy_ready(&orchestrator, &child.id).await?;
    }
    let source_after = orchestrator
        .get_sandbox(&source.id)
        .await?
        .expect("source should remain after a child start failure");
    assert_eq!(source_after.state, SandboxState::Running);
    assert_eq!(source_after.timeout, source.timeout);
    assert_proxy_ready(&orchestrator, &source.id).await?;
    assert_metrics_values(
        &orchestrator,
        3,
        1,
        3,
        0,
        source_after.resources.cpu_count * 3,
        source_after.resources.memory_mib * 3,
    )
    .await;

    for child in successful_children {
        orchestrator.delete_sandbox(child.id).await?;
    }
    orchestrator.delete_sandbox(source.id).await?;
    Ok(())
}

// fork failure metrics tests
//
// These tests cover creation counters and live resource metrics when fork
// fails before child startup or when an individual child cannot be registered.

/// A recoverable pre-start failure records each requested child as failed while
/// leaving live resource metrics with only the source sandbox.
#[tokio::test]
async fn fork_sandbox_recoverable_failure_cleans_up_metrics() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(Arc::clone(&behavior)))
            .await;
    let source = orchestrator
        .create_sandbox(create_request(Some(60), &[("team", "fork-recoverable")]))
        .await?;

    // Make the fork fail recoverably.
    behavior.push_action(
        MockOperation::Fork,
        MockAction::Fail {
            message: "recoverable fork failure".to_string(),
        },
    );

    let err = orchestrator
        .fork_sandbox(source.id, 3, NewTimeout::Set(Duration::from_secs(15)))
        .await
        .expect_err("fork should fail when backend fork fails");
    assert!(matches!(
        err,
        OrchestratorError::SandboxOperationFailed {
            operation: SandboxOperation::Fork,
            ..
        }
    ));

    // Source sandbox must still be Running and metrics must be back to baseline.
    let source_after = orchestrator
        .get_sandbox(&source.id)
        .await?
        .expect("source sandbox should survive a recoverable fork failure");
    assert_eq!(source_after.state, SandboxState::Running);
    assert_proxy_ready(&orchestrator, &source.id).await?;
    assert_metrics_values(
        &orchestrator,
        1,
        3,
        1,
        0,
        source_after.resources.cpu_count,
        source_after.resources.memory_mib,
    )
    .await;

    orchestrator.delete_sandbox(source.id).await?;
    Ok(())
}

/// Fork children are described only after the backend captures the source,
/// so volumes cloned for them come from the seal taken with its memory.
#[tokio::test]
async fn fork_sandbox_describes_children_after_capturing_the_source() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    let events = Arc::new(StdMutex::new(Vec::new()));
    let captured = Arc::clone(&events);
    behavior.set_on_operation(
        MockOperation::Fork,
        Arc::new(move || captured.lock().unwrap().push("capture")),
    );
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(Arc::clone(&behavior)))
            .await;
    let source = orchestrator
        .create_sandbox(create_request(Some(60), &[("team", "fork-describe")]))
        .await?;

    let described = Arc::clone(&events);
    let outcomes = orchestrator
        .fork_sandbox_with_specs(
            source.id,
            2,
            async move {
                described.lock().unwrap().push("describe");
                Ok((0..2)
                    .map(|_| SandboxForkChildSpec {
                        sandbox_id: SandboxId::new(),
                        ..Default::default()
                    })
                    .collect())
            },
            NewTimeout::UseExisting,
        )
        .await?;

    assert_eq!(*events.lock().unwrap(), vec!["capture", "describe"]);
    for outcome in outcomes {
        assert_eq!(outcome?.state, SandboxState::Running);
    }
    Ok(())
}

/// Failing to describe the children after the capture is recoverable: the
/// source keeps running and every requested child is counted as failed.
#[tokio::test]
async fn fork_sandbox_child_description_failure_leaves_source_running() -> Result<()> {
    setup();
    let orchestrator = make_orchestrator().await;
    let source = orchestrator
        .create_sandbox(create_request(Some(60), &[("team", "fork-describe-fail")]))
        .await?;

    let err = orchestrator
        .fork_sandbox_with_specs(
            source.id,
            3,
            async { anyhow::bail!("volume clone failed") },
            NewTimeout::UseExisting,
        )
        .await
        .expect_err("fork should fail when its children cannot be described");
    assert!(
        format!("{err:#}").contains("volume clone failed"),
        "{err:#}"
    );

    let source_after = orchestrator
        .get_sandbox(&source.id)
        .await?
        .expect("source sandbox should survive");
    assert_eq!(source_after.state, SandboxState::Running);
    assert_proxy_ready(&orchestrator, &source.id).await?;
    assert_metrics_values(
        &orchestrator,
        1,
        3,
        1,
        0,
        source_after.resources.cpu_count,
        source_after.resources.memory_mib,
    )
    .await;
    Ok(())
}

/// A terminal pre-start failure records each requested child as failed and
/// releases the source sandbox's resource contribution.
#[tokio::test]
async fn fork_sandbox_terminal_failure_removes_source_and_cleans_up_metrics() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(Arc::clone(&behavior)))
            .await;
    let source = orchestrator
        .create_sandbox(create_request(Some(60), &[("team", "fork-terminal")]))
        .await?;

    // Make the fork fail terminally.
    behavior.push_action(
        MockOperation::Fork,
        MockAction::FailTerminal {
            message: "terminal fork failure".to_string(),
        },
    );

    let err = orchestrator
        .fork_sandbox(source.id, 3, NewTimeout::Set(Duration::from_secs(15)))
        .await
        .expect_err("fork should fail terminally when backend fork is terminal");
    assert!(matches!(
        err,
        OrchestratorError::SandboxOperationFailed {
            operation: SandboxOperation::Fork,
            ..
        }
    ));

    // Source sandbox must be gone and all metrics zeroed.
    assert_eq!(behavior.stop_calls(), 1);
    assert!(
        orchestrator.get_sandbox(&source.id).await?.is_none(),
        "source sandbox must be removed after a terminal fork failure"
    );
    assert_proxy_not_found(&orchestrator, &source.id).await?;
    assert_metrics_values(&orchestrator, 1, 3, 0, 0, 0, 0).await;

    Ok(())
}

/// A failure during one child registration is reported for that child without
/// rolling back a sibling that was registered successfully.
#[tokio::test]
async fn fork_sandbox_register_failure_cleans_up_metrics() -> Result<()> {
    setup();
    let control = Arc::new(ScriptedStoreControl::default());
    let store = ScriptedStore::new(Arc::clone(&control));
    let orchestrator =
        make_orchestrator_without_background_with_factory(store, MockBackendFactory::new());

    let source = orchestrator
        .create_sandbox(create_request(Some(60), &[("team", "fork-register-fail")]))
        .await?;
    let baseline = current_metrics(&orchestrator).await;

    // Inject a store failure for the first child registration add.
    control.push_add_action(StoreAction::Fail(StoreError::Backend {
        source: anyhow::anyhow!("injected store failure during child registration"),
    }));

    let outcomes = orchestrator
        .fork_sandbox(source.id, 2, NewTimeout::Set(Duration::from_secs(15)))
        .await?;
    assert_eq!(outcomes.len(), 2);
    assert!(matches!(
        &outcomes[0],
        Err(OrchestratorError::SandboxOperationFailed {
            operation: SandboxOperation::Fork,
            source,
            ..
        }) if source.chain().any(|cause| cause.to_string().contains(
            "injected store failure during child registration"
        ))
    ));
    let child = outcomes[1]
        .as_ref()
        .expect("the sibling should remain successful after registration failure");

    // Source sandbox must still be Running.
    let source_after = orchestrator
        .get_sandbox(&source.id)
        .await?
        .expect("source sandbox should survive a register failure");
    assert_eq!(source_after.state, SandboxState::Running);

    // The failed registration is counted without rolling back the sibling.
    assert_metrics_values(
        &orchestrator,
        baseline.create_successes + 1,
        baseline.create_fails + 1,
        2,
        0,
        source_after.resources.cpu_count + child.resources.cpu_count,
        source_after.resources.memory_mib + child.resources.memory_mib,
    )
    .await;

    orchestrator.delete_sandbox(child.id).await?;
    orchestrator.delete_sandbox(source.id).await?;
    Ok(())
}
fn sandbox_metric_sample(timestamp: i64) -> SandboxMetric {
    SandboxMetric {
        timestamp: chrono::DateTime::from_timestamp(timestamp, 0).unwrap(),
        cpu_count: 2,
        cpu_used_pct: 25.0,
        mem_used: 4_000_000_000,
        mem_total: 8_000_000_000,
        mem_cache: 3_000_000_000,
        disk_used: 9_000_000_000,
        disk_total: 20_000_000_000,
    }
}

type FakeEnvdMetrics =
    Box<dyn Fn() -> BoxFuture<'static, anyhow::Result<SandboxMetric>> + Send + Sync>;
type FakeEnvdLogs = Box<
    dyn Fn(
            chrono::DateTime<chrono::Utc>,
        ) -> BoxFuture<'static, anyhow::Result<Vec<SandboxLogEntry>>>
        + Send
        + Sync,
>;

/// Envd stand-in whose calls run test closures. Calls without one fail.
#[derive(Default)]
struct FakeEnvd {
    metrics: Option<FakeEnvdMetrics>,
    logs: Option<FakeEnvdLogs>,
}

#[async_trait]
impl crate::sandbox::EnvdApi for FakeEnvd {
    async fn metrics(&self) -> anyhow::Result<SandboxMetric> {
        match &self.metrics {
            Some(metrics) => metrics().await,
            None => anyhow::bail!("fake envd has no metrics"),
        }
    }

    async fn logs(
        &self,
        start: chrono::DateTime<chrono::Utc>,
        _end: chrono::DateTime<chrono::Utc>,
        _limit: usize,
        _backward: bool,
        _level: Option<crate::logging::LogLevel>,
        _search: Option<String>,
    ) -> anyhow::Result<Vec<SandboxLogEntry>> {
        match &self.logs {
            Some(logs) => logs(start).await,
            None => anyhow::bail!("fake envd has no logs"),
        }
    }
}

fn fake_envd_metrics(
    metrics: impl Fn() -> BoxFuture<'static, anyhow::Result<SandboxMetric>> + Send + Sync + 'static,
) -> Arc<dyn crate::sandbox::EnvdApi> {
    Arc::new(FakeEnvd {
        metrics: Some(Box::new(metrics)),
        ..Default::default()
    })
}

fn fake_envd_logs(
    logs: impl Fn(
            chrono::DateTime<chrono::Utc>,
        ) -> BoxFuture<'static, anyhow::Result<Vec<SandboxLogEntry>>>
        + Send
        + Sync
        + 'static,
) -> Arc<dyn crate::sandbox::EnvdApi> {
    Arc::new(FakeEnvd {
        logs: Some(Box::new(logs)),
        ..Default::default()
    })
}

async fn add_metrics_runtime(
    orchestrator: &TestOrchestrator,
    id: SandboxId,
    behavior: Arc<MockBehavior>,
) {
    orchestrator
        .store
        .add(SandboxMetadata {
            id,
            state: SandboxState::Running,
            ..Default::default()
        })
        .await
        .unwrap();
    orchestrator.sandboxes.write().await.insert(
        id,
        Arc::new(Mutex::new(Box::new(MockSandboxBackend::new(behavior)))),
    );
    orchestrator.proxy_routes.write().await.upsert(
        id,
        ProxyTarget::new(std::net::Ipv4Addr::LOCALHOST),
        1,
    );
}

#[tokio::test]
async fn sandbox_metrics_history_latest_pause_generation_and_retention() {
    let orchestrator = make_orchestrator_without_background(InMemoryMetadataStore::new());
    let id = SandboxId::new();
    add_metrics_runtime(&orchestrator, id, Arc::new(MockBehavior::new())).await;
    let now = Instant::now();
    for timestamp in [10, 30, 20] {
        orchestrator.sandbox_metrics.lock().await.insert(
            id,
            1,
            now,
            sandbox_metric_sample(timestamp),
        );
    }
    let history = orchestrator
        .sandbox_metrics_history(id, Some(20), Some(30))
        .await
        .unwrap();
    assert_eq!(
        history
            .iter()
            .map(|sample| sample.timestamp.timestamp())
            .collect::<Vec<_>>(),
        vec![20, 30]
    );
    assert_eq!(
        orchestrator
            .latest_sandbox_metrics(&[id, SandboxId::new()])
            .await
            .unwrap()
            .len(),
        1
    );

    let mut metadata = orchestrator.store.get(&id).await.unwrap().unwrap();
    metadata.state = SandboxState::Paused;
    orchestrator.store.update(metadata.clone()).await.unwrap();
    assert!(orchestrator
        .latest_sandbox_metrics(&[id])
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        orchestrator
            .sandbox_metrics_history(id, None, None)
            .await
            .unwrap()
            .len(),
        3
    );

    metadata.state = SandboxState::Running;
    orchestrator.store.update(metadata).await.unwrap();
    orchestrator.proxy_routes.write().await.upsert(
        id,
        ProxyTarget::new(std::net::Ipv4Addr::LOCALHOST),
        2,
    );
    assert!(orchestrator
        .latest_sandbox_metrics(&[id])
        .await
        .unwrap()
        .is_empty());

    orchestrator
        .sandbox_metrics
        .lock()
        .await
        .prune(now + Duration::from_secs(61), Duration::from_secs(60));
    assert!(orchestrator
        .sandbox_metrics_history(id, None, None)
        .await
        .unwrap()
        .is_empty());
    assert!(matches!(
        orchestrator
            .sandbox_metrics_history(SandboxId::new(), None, None)
            .await,
        Err(OrchestratorError::SandboxNotFound(_))
    ));
}

#[test]
fn metrics_parallelism_matches_running_sandbox_count() {
    for (running, expected) in [(0, 0), (1, 1), (5, 1), (6, 2), (10, 2), (11, 3)] {
        assert_eq!(metrics_concurrency(running), expected);
    }
}

#[tokio::test]
async fn sandbox_metrics_export_filters_lifecycle_and_runtime_generation_without_polling() {
    let orchestrator = make_orchestrator_without_background(InMemoryMetadataStore::new());
    let id = SandboxId::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let behavior = Arc::new(MockBehavior::new());
    behavior.set_envd(fake_envd_metrics({
        let calls = calls.clone();
        move || {
            calls.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Ok(sandbox_metric_sample(100)) })
        }
    }));
    add_metrics_runtime(&orchestrator, id, behavior).await;
    let max_age = Duration::from_secs(60);
    assert!(orchestrator
        .sandbox_metrics_snapshot(max_age)
        .await
        .unwrap()[0]
        .1
        .is_none());
    orchestrator.collect_sandbox_metrics(None).await;
    let snapshot = orchestrator
        .sandbox_metrics_snapshot(max_age)
        .await
        .unwrap();
    assert_eq!(snapshot[0].0, id);
    assert_eq!(snapshot[0].1.as_ref().unwrap().cpu_used_pct, 25.0);
    let metadata = orchestrator.store.get(&id).await.unwrap().unwrap();
    let expires_at = metadata.expires_at;
    assert_eq!(calls.load(Ordering::Relaxed), 1, "scrapes only read cache");

    let mut paused = metadata;
    paused.state = SandboxState::Paused;
    orchestrator.store.update(paused.clone()).await.unwrap();
    assert!(orchestrator
        .sandbox_metrics_snapshot(max_age)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        orchestrator
            .store
            .get(&id)
            .await
            .unwrap()
            .unwrap()
            .expires_at,
        expires_at
    );

    paused.state = SandboxState::Running;
    orchestrator.store.update(paused).await.unwrap();
    orchestrator
        .proxy_routes
        .write()
        .await
        .upsert(id, ProxyTarget::new(Ipv4Addr::LOCALHOST), 2);
    assert!(orchestrator
        .sandbox_metrics_snapshot(max_age)
        .await
        .unwrap()[0]
        .1
        .is_none());
    orchestrator.collect_sandbox_metrics(None).await;
    assert!(orchestrator
        .sandbox_metrics_snapshot(max_age)
        .await
        .unwrap()[0]
        .1
        .is_some());

    // A fork starts with its own identity and cannot inherit its parent's sample.
    let child = SandboxId::new();
    add_metrics_runtime(&orchestrator, child, Arc::new(MockBehavior::new())).await;
    let snapshot = orchestrator
        .sandbox_metrics_snapshot(max_age)
        .await
        .unwrap();
    assert!(snapshot
        .iter()
        .any(|(id, sample)| *id == child && sample.is_none()));
    orchestrator.store.remove(&id).await.unwrap();
    assert!(!orchestrator
        .sandbox_metrics_snapshot(max_age)
        .await
        .unwrap()
        .iter()
        .any(|(row, _)| *row == id));
    assert_eq!(calls.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn sandbox_metrics_export_expires_samples_without_discarding_api_history() {
    let orchestrator = make_orchestrator_without_background(InMemoryMetadataStore::new());
    let id = SandboxId::new();
    add_metrics_runtime(&orchestrator, id, Arc::new(MockBehavior::new())).await;
    orchestrator.sandbox_metrics.lock().await.insert(
        id,
        1,
        Instant::now() - Duration::from_secs(61),
        sandbox_metric_sample(100),
    );
    assert!(orchestrator
        .sandbox_metrics_snapshot(Duration::from_secs(60))
        .await
        .unwrap()[0]
        .1
        .is_none());
    assert_eq!(
        orchestrator
            .sandbox_metrics_history(id, None, None)
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(orchestrator
        .latest_sandbox_metrics(&[id])
        .await
        .unwrap()
        .contains_key(&id));

    // A missing route is unavailable even when the cache has a fresh sample.
    orchestrator.sandbox_metrics.lock().await.insert(
        id,
        1,
        Instant::now(),
        sandbox_metric_sample(101),
    );
    assert!(orchestrator
        .sandbox_metrics_snapshot(Duration::ZERO)
        .await
        .unwrap()[0]
        .1
        .is_none());
    orchestrator.proxy_routes.write().await.remove(&id);
    assert!(orchestrator
        .sandbox_metrics_snapshot(Duration::from_secs(60))
        .await
        .unwrap()[0]
        .1
        .is_none());
}

#[tokio::test]
async fn sandbox_metrics_collects_without_holding_runtime_lock_and_discards_old_response() {
    let orchestrator = make_orchestrator_without_background(InMemoryMetadataStore::new());
    let id = SandboxId::new();
    let behavior = Arc::new(MockBehavior::new());
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    behavior.set_envd(fake_envd_metrics({
        let entered = entered.clone();
        let release = release.clone();
        move || {
            let entered = entered.clone();
            let release = release.clone();
            Box::pin(async move {
                entered.notify_one();
                release.notified().await;
                Ok(sandbox_metric_sample(100))
            })
        }
    }));
    add_metrics_runtime(&orchestrator, id, behavior.clone()).await;
    let task = tokio::spawn({
        let orchestrator = orchestrator.clone();
        async move {
            orchestrator.collect_sandbox_metrics(None).await;
        }
    });
    tokio::time::timeout(Duration::from_secs(1), entered.notified())
        .await
        .unwrap();
    let handle = orchestrator.sandboxes.read().await[&id].clone();
    assert!(
        handle.try_lock().is_ok(),
        "HTTP sampling must not hold the runtime lock"
    );
    orchestrator.proxy_routes.write().await.upsert(
        id,
        ProxyTarget::new(std::net::Ipv4Addr::LOCALHOST),
        2,
    );
    release.notify_one();
    task.await.unwrap();
    assert!(orchestrator
        .sandbox_metrics_history(id, None, None)
        .await
        .unwrap()
        .is_empty());

    behavior.set_envd(fake_envd_metrics(|| {
        Box::pin(async { Ok(sandbox_metric_sample(101)) })
    }));
    orchestrator.collect_sandbox_metrics(None).await;
    assert_eq!(
        orchestrator.latest_sandbox_metrics(&[id]).await.unwrap()[&id]
            .timestamp
            .timestamp(),
        101
    );
}

#[tokio::test]
async fn sandbox_metrics_failure_is_not_zero_and_paused_guests_are_not_polled() {
    let orchestrator = make_orchestrator_without_background(InMemoryMetadataStore::new());
    let id = SandboxId::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let behavior = Arc::new(MockBehavior::new());
    behavior.set_envd(fake_envd_metrics({
        let calls = calls.clone();
        move || {
            calls.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { anyhow::bail!("unreachable guest") })
        }
    }));
    add_metrics_runtime(&orchestrator, id, behavior).await;
    orchestrator.collect_sandbox_metrics(None).await;
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(orchestrator
        .sandbox_metrics_history(id, None, None)
        .await
        .unwrap()
        .is_empty());

    let mut metadata = orchestrator.store.get(&id).await.unwrap().unwrap();
    metadata.state = SandboxState::Paused;
    let expiration = metadata.expires_at;
    orchestrator.store.update(metadata).await.unwrap();
    orchestrator.collect_sandbox_metrics(None).await;
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    let metadata = orchestrator.store.get(&id).await.unwrap().unwrap();
    assert_eq!(metadata.state, SandboxState::Paused);
    assert_eq!(metadata.expires_at, expiration);
}

#[tokio::test]
async fn sandbox_logs_query_live_guest_and_reject_paused_sandbox() -> Result<()> {
    use crate::logging::LogLevel;
    use crate::sandbox::SandboxLogEntry;
    let behavior = Arc::new(MockBehavior::new());
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(behavior.clone())).await;
    let metadata = orchestrator
        .create_sandbox(create_request(Some(60), &[]))
        .await?;
    let entry = SandboxLogEntry {
        timestamp: chrono::Utc::now(),
        level: LogLevel::Warn,
        message: "guest message".into(),
        fields: Default::default(),
    };
    behavior.set_envd(fake_envd_logs({
        let entry = entry.clone();
        move |_| {
            let entry = entry.clone();
            Box::pin(async move { Ok(vec![entry]) })
        }
    }));
    assert_eq!(
        orchestrator
            .sandbox_logs(metadata.id, None, 1000, false, None, None)
            .await?,
        vec![entry]
    );
    let error = orchestrator
        .sandbox_logs(metadata.id, None, 1001, false, None, None)
        .await
        .unwrap_err();
    assert!(error
        .to_string()
        .contains("sandbox log limit cannot exceed 1000"));

    orchestrator.pause_sandbox(metadata.id).await?;
    behavior.set_envd(fake_envd_logs(|_| {
        panic!("paused query must not contact guest")
    }));
    let error = orchestrator
        .sandbox_logs(metadata.id, None, 1000, false, None, None)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        OrchestratorError::InvalidSandboxState {
            state: SandboxState::Paused,
            ..
        }
    ));
    orchestrator.delete_sandbox(metadata.id).await?;
    Ok(())
}

#[tokio::test]
async fn sandbox_logs_filters_inherited_history_and_does_not_hold_runtime_lock() -> Result<()> {
    use crate::logging::LogLevel;
    use crate::sandbox::SandboxLogEntry;
    let orchestrator = make_orchestrator_without_background(InMemoryMetadataStore::new());
    let id = SandboxId::new();
    let behavior = Arc::new(MockBehavior::new());
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    behavior.set_envd(fake_envd_logs({
        let entered = entered.clone();
        let release = release.clone();
        move |start| {
            let entered = entered.clone();
            let release = release.clone();
            Box::pin(async move {
                entered.notify_one();
                release.notified().await;
                let inherited = SandboxLogEntry {
                    timestamp: chrono::Utc::now() - chrono::Duration::hours(1),
                    level: LogLevel::Info,
                    message: "parent sandbox".into(),
                    fields: Default::default(),
                };
                Ok((inherited.timestamp >= start)
                    .then_some(inherited)
                    .into_iter()
                    .collect())
            })
        }
    }));
    add_metrics_runtime(&orchestrator, id, behavior).await;
    let task = tokio::spawn({
        let orchestrator = orchestrator.clone();
        async move {
            orchestrator
                .sandbox_logs(id, None, 1000, true, None, None)
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(1), entered.notified())
        .await
        .unwrap();
    assert!(
        orchestrator.sandboxes.try_write().is_ok(),
        "network I/O must release the runtime map lock"
    );
    let handle = orchestrator.sandboxes.read().await[&id].clone();
    assert!(
        handle.try_lock().is_ok(),
        "network I/O must release the backend lock"
    );
    release.notify_one();
    assert!(task.await.unwrap()?.is_empty());
    Ok(())
}

#[tokio::test]
async fn fork_storage_failure_reclaims_unstarted_child_and_keeps_source_running() -> Result<()> {
    setup();
    let persister = RecordingPersister::default();
    let orchestrator = make_orchestrator_without_background_with_factory_and_persister(
        InMemoryMetadataStore::new(),
        MockBackendFactory::with_behavior(Arc::new(MockBehavior::new())),
        persister.clone(),
    );
    let source = orchestrator
        .create_sandbox(create_request(Some(60), &[]))
        .await?;
    persister.clear_calls();
    persister.fail_next(RecordingCall::PrepareRuntimeRoot);
    assert!(orchestrator
        .fork_sandbox(source.id, 1, NewTimeout::UseExisting)
        .await
        .is_err());
    assert_eq!(
        persister.calls(),
        vec![
            RecordingCall::PrepareRuntimeRoot,
            RecordingCall::DeleteRecordAndArtifacts
        ]
    );
    assert_eq!(
        orchestrator.get_sandbox(&source.id).await?.unwrap().state,
        SandboxState::Running
    );
    Ok(())
}

type PinHook = Arc<
    dyn Fn(SnapshotId) -> BoxFuture<'static, crate::repository::RepositoryResult<()>> + Send + Sync,
>;

#[derive(Default)]
struct PinHookPinner {
    on_pin: Option<PinHook>,
    unpins: Arc<StdMutex<Vec<SnapshotId>>>,
}

#[async_trait]
impl SnapshotPinner for PinHookPinner {
    async fn pin(&self, id: &SnapshotId) -> crate::repository::RepositoryResult<()> {
        match &self.on_pin {
            Some(hook) => hook(id.clone()).await,
            None => Ok(()),
        }
    }

    fn unpin(&self, id: &SnapshotId) {
        self.unpins.lock().unwrap().push(id.clone());
    }
}

#[tokio::test]
async fn fork_child_is_hidden_while_pin_blocks_and_delete_stops_backend() -> Result<()> {
    use tokio::sync::Notify;

    setup();
    let calls = Arc::new(AtomicUsize::new(0));
    let child_pin_started = Arc::new(Notify::new());
    let allow_child_pin = Arc::new(Notify::new());
    let unpins = Arc::new(StdMutex::new(Vec::new()));
    let hook_calls = Arc::clone(&calls);
    let hook_started = Arc::clone(&child_pin_started);
    let hook_allow = Arc::clone(&allow_child_pin);
    let pinner: Arc<dyn SnapshotPinner> = Arc::new(PinHookPinner {
        on_pin: Some(Arc::new(move |_| {
            let calls = Arc::clone(&hook_calls);
            let started = Arc::clone(&hook_started);
            let allow = Arc::clone(&hook_allow);
            Box::pin(async move {
                if calls.fetch_add(1, Ordering::SeqCst) == 1 {
                    started.notify_one();
                    allow.notified().await;
                }
                Ok(())
            })
        })),
        unpins: Arc::clone(&unpins),
    });
    let behavior = Arc::new(MockBehavior::new());
    let orchestrator = Orchestrator::new_inner_with_services(
        InMemoryMetadataStore::new(),
        MockBackendFactory::with_behavior(Arc::clone(&behavior)),
        DisabledSandboxPersister::default(),
        test_image_cache(),
        None,
        Some(pinner),
    )
    .await?;

    let source = orchestrator
        .create_sandbox(create_request(Some(60), &[]))
        .await?;
    let fork_orchestrator = Arc::clone(&orchestrator);
    let fork_task = tokio::spawn(async move {
        fork_orchestrator
            .fork_sandbox(source.id, 1, NewTimeout::UseExisting)
            .await
    });

    tokio::time::timeout(Duration::from_secs(2), child_pin_started.notified())
        .await
        .expect("fork should reach child pinner.pin");

    // While child pin is blocked, LIST must not expose the child as Running.
    let listed = orchestrator.list_sandboxes().await?;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, source.id);

    allow_child_pin.notify_one();
    let outcomes = fork_task.await.expect("fork task should not panic")?;
    assert_eq!(outcomes.len(), 1);
    let child_id = outcomes[0].as_ref().expect("fork child succeeds").id;

    orchestrator.delete_sandbox(child_id).await?;
    assert!(orchestrator.get_sandbox(&child_id).await?.is_none());
    assert!(!orchestrator.sandboxes.read().await.contains_key(&child_id));
    assert_eq!(
        orchestrator.proxy_lookup_for(&child_id).await?,
        ProxyLookupResult::NotFound
    );
    assert_eq!(behavior.stop_calls(), 1);
    assert_eq!(unpins.lock().unwrap().len(), 1);

    orchestrator.delete_sandbox(source.id).await?;
    assert_eq!(unpins.lock().unwrap().len(), 2);
    Ok(())
}

#[tokio::test]
async fn restore_paused_sandbox_fails_on_backend_pin_error_but_allows_unavailable() -> Result<()> {
    setup();
    let sandbox_id = SandboxId::new();
    let mut paused = paused_resume_metadata(sandbox_id);
    paused.snapshot_id = SnapshotId::generate().to_string();

    let persister = RecordingPersister::with_loaded(vec![paused.clone()]);
    let backend_err: Arc<dyn SnapshotPinner> = Arc::new(PinHookPinner {
        on_pin: Some(Arc::new(|_| {
            Box::pin(async {
                Err(RepositoryError::Backend {
                    message: "metadata timeout".into(),
                    source: None,
                })
            })
        })),
        ..Default::default()
    });
    let err = Orchestrator::new_inner_with_services(
        InMemoryMetadataStore::new(),
        MockBackendFactory::new(),
        persister.clone(),
        test_image_cache(),
        None,
        Some(backend_err),
    )
    .await
    .err()
    .expect("Backend pin error during Paused restore must fail startup");
    assert!(matches!(err, OrchestratorError::InternalError(_)));
    assert_eq!(persister.calls(), vec![RecordingCall::LoadAll]);

    let unavailable_err: Arc<dyn SnapshotPinner> = Arc::new(PinHookPinner {
        on_pin: Some(Arc::new(|_| {
            Box::pin(async {
                Err(RepositoryError::Unavailable {
                    reason: "retired".into(),
                })
            })
        })),
        ..Default::default()
    });
    let orchestrator = Orchestrator::new_inner_with_services(
        InMemoryMetadataStore::new(),
        MockBackendFactory::new(),
        RecordingPersister::with_loaded(vec![paused]),
        test_image_cache(),
        None,
        Some(unavailable_err),
    )
    .await?;
    assert_eq!(
        orchestrator
            .get_sandbox(&sandbox_id)
            .await?
            .expect("retired paused sandbox should still restore")
            .state,
        SandboxState::Paused
    );
    Ok(())
}

struct CountingMetadataStore {
    inner: InMemoryMetadataStore,
    get_calls: Arc<AtomicUsize>,
    update_if_state_calls: Arc<AtomicUsize>,
}

impl CountingMetadataStore {
    fn new() -> Self {
        Self {
            inner: InMemoryMetadataStore::new(),
            get_calls: Arc::new(AtomicUsize::new(0)),
            update_if_state_calls: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn reset_counts(&self) {
        self.get_calls.store(0, Ordering::SeqCst);
        self.update_if_state_calls.store(0, Ordering::SeqCst);
    }

    fn get_calls(&self) -> usize {
        self.get_calls.load(Ordering::SeqCst)
    }

    fn update_if_state_calls(&self) -> usize {
        self.update_if_state_calls.load(Ordering::SeqCst)
    }
}

type StoreResult<T> = crate::orchestrator::store::Result<T>;

#[async_trait]
impl MetadataStore for CountingMetadataStore {
    async fn add(&self, metadata: SandboxMetadata) -> StoreResult<()> {
        self.inner.add(metadata).await
    }

    async fn update(&self, metadata: SandboxMetadata) -> StoreResult<()> {
        self.inner.update(metadata).await
    }

    async fn update_state_if_state(
        &self,
        sandbox_id: &SandboxId,
        new_state: SandboxState,
        expected_states: &[SandboxState],
    ) -> StoreResult<SandboxState> {
        self.inner
            .update_state_if_state(sandbox_id, new_state, expected_states)
            .await
    }

    async fn update_if_state<F>(
        &self,
        sandbox_id: &SandboxId,
        expected_states: &[SandboxState],
        update: F,
    ) -> StoreResult<MetadataUpdateResult>
    where
        F: FnOnce(&mut SandboxMetadata) + Send,
    {
        self.update_if_state_calls.fetch_add(1, Ordering::SeqCst);
        self.inner
            .update_if_state(sandbox_id, expected_states, update)
            .await
    }

    async fn get(&self, sandbox_id: &SandboxId) -> StoreResult<Option<SandboxMetadata>> {
        self.get_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.get(sandbox_id).await
    }

    async fn remove(&self, sandbox_id: &SandboxId) -> StoreResult<Option<SandboxMetadata>> {
        self.inner.remove(sandbox_id).await
    }

    async fn list(&self) -> StoreResult<Vec<SandboxMetadata>> {
        self.inner.list().await
    }

    async fn list_with_callback<F>(&self, callback: F) -> StoreResult<()>
    where
        F: FnMut(&SandboxMetadata) + Send,
    {
        self.inner.list_with_callback(callback).await
    }

    async fn list_filtered(&self, filter: SandboxListFilter) -> StoreResult<Vec<SandboxMetadata>> {
        self.inner.list_filtered(filter).await
    }

    async fn list_expired(&self, now: SystemTime) -> StoreResult<Vec<SandboxMetadata>> {
        self.inner.list_expired(now).await
    }

    async fn list_ids(&self) -> StoreResult<Vec<SandboxId>> {
        self.inner.list_ids().await
    }

    async fn wait_while_in_states(
        &self,
        sandbox_id: &SandboxId,
        transitional_states: &[SandboxState],
    ) -> StoreResult<Option<SandboxMetadata>> {
        self.inner
            .wait_while_in_states(sandbox_id, transitional_states)
            .await
    }
}

fn make_orchestrator_with_command_activity_renewal<S: MetadataStore + 'static>(
    store: S,
) -> Arc<TestOrchestrator<S>> {
    let (sandbox_event_tx, _sandbox_event_rx) =
        tokio::sync::broadcast::channel(SANDBOX_EVENT_CHANNEL_CAPACITY);
    Arc::new(Orchestrator {
        store,
        factory: MockBackendFactory::new(),
        persister: DisabledSandboxPersister::default(),
        sandboxes: RwLock::new(HashMap::new()),
        template_build_ids: RwLock::new(HashSet::new()),
        deletions: tokio::sync::Mutex::new(HashMap::new()),
        proxy_routes: RwLock::new(ProxyRouteTable::default()),
        next_proxy_route_version: AtomicU64::new(1),
        counters: Default::default(),
        sandbox_metrics: Mutex::new(SandboxMetrics::default()),
        sandbox_event_tx,
        default_sandbox_timeout: Duration::from_secs(15),
        renew_timeout_on_command_activity: true,
        is_shutting_down: std::sync::atomic::AtomicBool::new(false),
        shutdown_tx: tokio::sync::watch::channel(false).0,
        shutdown_outcome: tokio::sync::OnceCell::new(),
        image_cache: test_image_cache(),
        access_tokens: SandboxAccessTokenGenerator::new("orchestrator-test-seed").unwrap(),
        volume_manager: None,
        snapshot_pinner: None,
        background_teardowns: tokio::sync::Mutex::new(Vec::new()),
    })
}

#[tokio::test]
async fn command_activity_does_not_renew_ttl_when_disabled_by_default() -> Result<()> {
    setup();
    let orchestrator = make_orchestrator_without_background(InMemoryMetadataStore::new());
    let mut request = create_request(Some(50), &[]);
    request.timeout_action = SandboxTimeoutAction::Delete;
    let created = orchestrator.create_sandbox(request).await?;

    let expired_at = SystemTime::now().checked_sub(Duration::from_secs(1));
    orchestrator
        .store
        .update_if_state(&created.id, &[SandboxState::Running], |metadata| {
            metadata.expires_at = expired_at;
        })
        .await?;

    orchestrator.record_command_activity(&created.id).await;
    assert_eq!(
        orchestrator
            .proxy_routes
            .read()
            .await
            .route(&created.id)
            .and_then(ProxyRoute::last_command_activity),
        None
    );

    let after = orchestrator
        .get_sandbox(&created.id)
        .await?
        .expect("sandbox should still exist before eviction");
    assert_eq!(after.expires_at, expired_at);

    assert_eq!(
        orchestrator.evict_expired_sandboxes().await?,
        vec![created.id]
    );
    assert!(orchestrator.get_sandbox(&created.id).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn command_activity_refreshes_running_sandbox_ttl_and_prevents_eviction() -> Result<()> {
    setup();
    let orchestrator =
        make_orchestrator_with_command_activity_renewal(InMemoryMetadataStore::new());
    let created = orchestrator
        .create_sandbox(create_request(Some(50), &[]))
        .await?;

    // Move expires_at into the past, then dispatch a new command.
    orchestrator
        .store
        .update_if_state(&created.id, &[SandboxState::Running], |metadata| {
            metadata.expires_at = SystemTime::now().checked_sub(Duration::from_secs(1));
        })
        .await?;

    orchestrator.record_command_activity(&created.id).await;

    let refreshed = orchestrator
        .get_sandbox(&created.id)
        .await?
        .expect("sandbox should still exist");
    let remaining = refreshed
        .expires_at
        .expect("expires_at should remain set")
        .duration_since(SystemTime::now())
        .unwrap_or_default();
    assert!(
        remaining >= Duration::from_secs(45),
        "new command should project expires_at close to 50s, got {remaining:?}"
    );

    let listed = orchestrator.list_sandboxes().await?;
    let listed_remaining = listed
        .into_iter()
        .find(|metadata| metadata.id == created.id)
        .and_then(|metadata| metadata.expires_at)
        .expect("listed sandbox should expose projected expires_at")
        .duration_since(SystemTime::now())
        .unwrap_or_default();
    assert!(
        listed_remaining >= Duration::from_secs(45),
        "list_sandboxes should project refreshed expires_at, got {listed_remaining:?}"
    );

    // Eviction rechecks activity, coalesces expires_at into the store, and skips eviction.
    assert!(orchestrator.evict_expired_sandboxes().await?.is_empty());
    let stored_after_evict_scan = orchestrator
        .store
        .get(&created.id)
        .await?
        .expect("sandbox metadata should remain in store");
    let stored_remaining = stored_after_evict_scan
        .expires_at
        .expect("coalesced expires_at should be stored")
        .duration_since(SystemTime::now())
        .unwrap_or_default();
    assert!(
        stored_remaining >= Duration::from_secs(45),
        "eviction recheck should coalesce expires_at into store, got {stored_remaining:?}"
    );

    // Once the full idle window elapses with no newer command, eviction pauses the sandbox.
    orchestrator
        .proxy_routes
        .read()
        .await
        .route(&created.id)
        .expect("running sandbox should have a proxy route")
        .set_command_activity_for_test(SystemTime::now().checked_sub(Duration::from_secs(51)));
    orchestrator
        .store
        .update_if_state(&created.id, &[SandboxState::Running], |metadata| {
            metadata.expires_at = SystemTime::now().checked_sub(Duration::from_secs(1));
        })
        .await?;
    assert_eq!(
        orchestrator.evict_expired_sandboxes().await?,
        vec![created.id]
    );
    let paused = orchestrator
        .get_sandbox(&created.id)
        .await?
        .expect("expired sandbox with default Pause action should remain paused");
    assert_eq!(paused.state, SandboxState::Paused);
    Ok(())
}

#[tokio::test]
async fn command_activity_avoids_metadata_store_writes_and_coalesces_on_eviction() -> Result<()> {
    setup();
    let orchestrator =
        make_orchestrator_with_command_activity_renewal(CountingMetadataStore::new());
    let created = orchestrator
        .create_sandbox(create_request(Some(50), &[]))
        .await?;

    orchestrator
        .store
        .update_if_state(&created.id, &[SandboxState::Running], |metadata| {
            metadata.expires_at = SystemTime::now().checked_sub(Duration::from_secs(1));
        })
        .await?;

    orchestrator.store.reset_counts();

    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..10 {
        let orch = Arc::clone(&orchestrator);
        let id = created.id;
        tasks.spawn(async move {
            for _ in 0..100 {
                orch.record_command_activity(&id).await;
            }
        });
    }
    while let Some(res) = tasks.join_next().await {
        res.expect("activity task should not panic");
    }

    assert_eq!(
        orchestrator.store.update_if_state_calls(),
        0,
        "command starts must not acquire metadata store write locks"
    );
    assert_eq!(
        orchestrator.store.get_calls(),
        0,
        "command starts must not read from metadata store"
    );

    // First eviction scan coalesces all 1000 commands into a single expiration-index update.
    assert!(orchestrator.evict_expired_sandboxes().await?.is_empty());
    assert_eq!(orchestrator.store.update_if_state_calls(), 1);

    // Subsequent scan sees the updated index and performs zero store writes.
    assert!(orchestrator.evict_expired_sandboxes().await?.is_empty());
    assert_eq!(orchestrator.store.update_if_state_calls(), 1);
    Ok(())
}

#[tokio::test]
async fn command_activity_does_not_shorten_longer_deadline() -> Result<()> {
    setup();
    let orchestrator =
        make_orchestrator_with_command_activity_renewal(InMemoryMetadataStore::new());
    let created = orchestrator
        .create_sandbox(create_request(Some(50), &[]))
        .await?;

    orchestrator
        .store
        .update_if_state(&created.id, &[SandboxState::Running], |metadata| {
            metadata.expires_at = SystemTime::now().checked_add(Duration::from_secs(300));
        })
        .await?;

    orchestrator.record_command_activity(&created.id).await;

    let refreshed = orchestrator
        .get_sandbox(&created.id)
        .await?
        .expect("sandbox should still exist");
    let remaining = refreshed
        .expires_at
        .expect("expires_at should remain set")
        .duration_since(SystemTime::now())
        .unwrap_or_default();
    assert!(
        remaining >= Duration::from_secs(290),
        "command activity should not shorten an existing longer deadline, got {remaining:?}"
    );

    // Uncoalesced command activity must also be respected by keep_alive_for(..., allow_shorter=false).
    let active = orchestrator
        .create_sandbox(create_request(Some(500), &[]))
        .await?;
    orchestrator
        .store
        .update_if_state(&active.id, &[SandboxState::Running], |metadata| {
            metadata.expires_at = SystemTime::now().checked_add(Duration::from_secs(100));
        })
        .await?;
    orchestrator.record_command_activity(&active.id).await;

    let updated = orchestrator
        .keep_alive_for(active.id, Some(Duration::from_secs(200)), false)
        .await?
        .expect("sandbox should still exist");
    let active_remaining = updated
        .expires_at
        .expect("expires_at should remain set")
        .duration_since(SystemTime::now())
        .unwrap_or_default();
    assert!(
        active_remaining >= Duration::from_secs(490),
        "allow_shorter=false must not shorten an uncoalesced command-activity deadline, got {active_remaining:?}"
    );
    Ok(())
}

#[tokio::test]
async fn command_activity_skips_template_builder_and_non_expiring_sandboxes() -> Result<()> {
    setup();
    let orchestrator =
        make_orchestrator_with_command_activity_renewal(InMemoryMetadataStore::new());

    let builder_id = SandboxId::new();
    let builder = orchestrator
        .create_template_builder(builder_id, create_request(Some(50), &[]))
        .await?;
    let past_deadline = SystemTime::now().checked_sub(Duration::from_secs(1));
    orchestrator
        .store
        .update_if_state(&builder.id, &[SandboxState::Running], |metadata| {
            metadata.expires_at = past_deadline;
        })
        .await?;

    orchestrator.record_command_activity(&builder.id).await;
    let builder_after = orchestrator
        .get_sandbox(&builder.id)
        .await?
        .expect("template builder should still exist");
    assert_eq!(builder_after.expires_at, past_deadline);

    let non_expiring = orchestrator
        .create_sandbox(create_request(Some(50), &[]))
        .await?;
    orchestrator
        .store
        .update_if_state(&non_expiring.id, &[SandboxState::Running], |metadata| {
            metadata.timeout = None;
            metadata.expires_at = None;
        })
        .await?;

    orchestrator.record_command_activity(&non_expiring.id).await;
    let non_expiring_after = orchestrator
        .get_sandbox(&non_expiring.id)
        .await?
        .expect("sandbox should still exist");
    assert_eq!(non_expiring_after.timeout, None);
    assert_eq!(non_expiring_after.expires_at, None);
    Ok(())
}

#[tokio::test]
async fn command_activity_clears_across_pause_and_resume() -> Result<()> {
    setup();
    let orchestrator =
        make_orchestrator_with_command_activity_renewal(InMemoryMetadataStore::new());
    let created = orchestrator
        .create_sandbox(create_request(Some(60), &[]))
        .await?;

    orchestrator.record_command_activity(&created.id).await;
    assert!(orchestrator
        .proxy_routes
        .read()
        .await
        .route(&created.id)
        .and_then(ProxyRoute::last_command_activity)
        .is_some());

    orchestrator.pause_sandbox(created.id).await?;
    assert!(orchestrator
        .proxy_routes
        .read()
        .await
        .route(&created.id)
        .is_none());

    let resumed = orchestrator
        .resume_sandbox(created.id, NewTimeout::UseExisting)
        .await?;
    assert_eq!(resumed.state, SandboxState::Running);
    assert_eq!(
        orchestrator
            .proxy_routes
            .read()
            .await
            .route(&created.id)
            .and_then(ProxyRoute::last_command_activity),
        None
    );
    Ok(())
}

#[tokio::test]
async fn shutdown_drains_detached_pause_teardown_tasks() -> Result<()> {
    setup();
    let behavior = Arc::new(MockBehavior::new());
    let orchestrator =
        make_orchestrator_with_factory(MockBackendFactory::with_behavior(Arc::clone(&behavior)))
            .await;
    let sandbox = orchestrator
        .create_sandbox(create_request(Some(60), &[("team", "pause-shutdown")]))
        .await?;

    let (allow_exit_tx, allow_exit_rx) = tokio::sync::oneshot::channel();
    let reaped = Arc::new(AtomicBool::new(false));
    let reaped_in_task = Arc::clone(&reaped);
    behavior.push_teardown_task(tokio::spawn(async move {
        let _ = allow_exit_rx.await;
        reaped_in_task.store(true, Ordering::Release);
    }));

    orchestrator.pause_sandbox(sandbox.id).await?;
    assert!(
        !reaped.load(Ordering::Acquire),
        "pause must return while background teardown is still in flight"
    );

    let orchestrator_for_shutdown = Arc::clone(&orchestrator);
    let shutdown_fut = tokio::spawn(async move { orchestrator_for_shutdown.shutdown().await });
    tokio::task::yield_now().await;
    sleep(Duration::from_millis(20)).await;
    assert!(
        !shutdown_fut.is_finished(),
        "orchestrator shutdown must wait for detached pause teardown tasks"
    );

    let _ = allow_exit_tx.send(());
    shutdown_fut.await.expect("join shutdown")?;
    assert!(reaped.load(Ordering::Acquire));
    Ok(())
}

fn qemu_create_request(
    timeout_action: SandboxTimeoutAction,
    auto_resume: bool,
) -> CreateSandboxRequest {
    CreateSandboxRequest {
        team_id: crate::types::DEFAULT_TEAM_ID,
        source: SandboxLaunchSource::Image {
            image_ref: "ubuntu:24.04".into(),
            build_spec: Box::new(crate::sandbox::FreshSandboxBuildSpec {
                backend: crate::sandbox::SandboxBackendKind::Qemu,
                guest_os: Default::default(),
                layers: Some(Default::default()),
                image_config_path: "/tmp/qemu-test-image.json".into(),
                context: Default::default(),
                resources: Default::default(),
                extra_drives: Vec::new(),
                extra_boot_args: None,
            }),
            image_configs: Default::default(),
        },
        extra_drives: Vec::new(),
        extra_drives_in_snapshot: false,
        timeout: Some(Duration::from_secs(300)),
        timeout_action,
        paused_retention: None,
        auto_resume,
        user_metadata: None,
        env_vars: None,
        network_policy: Default::default(),
        secure: false,
        custom_extension_params: None,
        volume_mounts: Default::default(),
    }
}

#[tokio::test]
async fn qemu_sandbox_pauses_and_supports_snapshot_and_fork() -> Result<()> {
    setup();
    let persister = RecordingPersister::default();
    let orchestrator = make_orchestrator_without_background_with_factory_and_persister(
        InMemoryMetadataStore::new(),
        MockBackendFactory::new(),
        persister.clone(),
    );
    let created = orchestrator
        .create_sandbox(qemu_create_request(SandboxTimeoutAction::Pause, true))
        .await?;
    assert_eq!(created.backend, crate::sandbox::SandboxBackendKind::Qemu);
    let config = ConfigManager::global_config();
    assert_eq!(
        created.runtime_versions.kernel_version,
        config.resolved_qemu_kernel_version()
    );
    assert_eq!(
        created.runtime_versions.vmm_version,
        config.resolved_qemu_version()
    );
    orchestrator
        .capture_snapshot(
            created.id,
            crate::snapshot::SnapshotId::generate(),
            crate::snapshot::SnapshotPlacement::Distributed,
        )
        .await?;
    let outcomes = orchestrator
        .fork_sandbox(created.id, 1, NewTimeout::UseExisting)
        .await?;
    assert_eq!(outcomes.len(), 1);
    let child = outcomes.into_iter().next().expect("one fork result")?;
    assert_ne!(child.id, created.id);
    assert_eq!(child.backend, crate::sandbox::SandboxBackendKind::Qemu);
    assert_eq!(child.state, SandboxState::Running);
    assert_proxy_ready(&orchestrator, &child.id).await?;
    orchestrator.delete_sandbox(child.id).await?;
    assert_proxy_ready(&orchestrator, &created.id).await?;

    orchestrator.pause_sandbox(created.id).await?;
    assert_eq!(
        orchestrator.get_sandbox(&created.id).await?.unwrap().state,
        SandboxState::Paused
    );
    let resumed = orchestrator
        .resume_sandbox(created.id, NewTimeout::UseExisting)
        .await?;
    assert_eq!(resumed.state, SandboxState::Running);
    assert_eq!(resumed.backend, crate::sandbox::SandboxBackendKind::Qemu);

    // Shutdown saves a running QEMU sandbox as it does a Firecracker one.
    let persisted = persister.calls().len();
    orchestrator.shutdown().await?;
    assert_eq!(
        orchestrator.get_sandbox(&created.id).await?.unwrap().state,
        SandboxState::Paused
    );
    assert!(persister.calls()[persisted..].contains(&RecordingCall::PersistPaused));
    Ok(())
}

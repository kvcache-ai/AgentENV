use std::{
    collections::HashMap,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex as StdMutex},
    time::Duration,
};

use agentenv_domain::{
    BuildErrorReason, BuildJobRecord, BuildJobTransition, BuildStatus, BuildTarget, Scope, TeamId,
    ADMIN_TEAM_ID,
};
use agentenv_http_server::models;
use anyhow::{ensure, Context, Result};
use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Path, State,
    },
    response::Response as AxumResponse,
    routing::get,
    Router,
};
use futures::{FutureExt, SinkExt, StreamExt};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::{oneshot, watch, Mutex, OwnedRwLockReadGuard, RwLock},
    time::Instant,
};
use tracing::{debug, info, warn};

use super::{
    error::ApiError,
    template::{parse_matching_build_id, BuildLookup},
    ApiImpl,
};
use crate::{
    cfg::ConfigManager,
    image::{
        buildkit::{build_image_name, BuildkitContent, BuildkitHistory, BUILDKIT_PORT},
        ResolvedBlockImage,
    },
    orchestrator::{
        CreateSandboxRequest, ProxyLookupResult, SandboxLaunchSource, SandboxTimeoutAction,
    },
    repository::RepositoryError,
    sandbox::{normalize_mount_path, Executor, ExtraDrive, ProcessOpts, SandboxNetworkPolicy},
    snapshot::{CommandContext, SnapshotHandle, SnapshotId, SnapshotRecord},
    template::{
        logs::{BuildLogSession, BuildLogger, BuildLogs},
        TemplateBuildError, TemplateBuildSpec,
    },
    types::{ImageName, ImageTag, SandboxId},
    volume::{VolumeError, VolumeMode, VolumeRecord, VolumeStatus},
};

pub(super) const MAX_TUNNEL_CONNECTIONS: u32 = 8;
const BUILD_CACHE_VOLUME: &str = "aenv-buildkit-cache";
/// Deterministic volume ID distinguishing the system BuildKit cache volume from
/// any user-created volume (whose IDs are always `vol_<uuidv7>`).
const BUILD_CACHE_VOLUME_ID: &str = "vol_aenv_buildkit_cache";
const BUILDER_READY: &str =
    "command -v buildkitd && command -v buildctl && mkdir -p /var/lib/buildkit /run/aenv-buildkit";

pub(super) fn work_cache_name(id: &SnapshotId) -> String {
    format!("aenv-buildkit-work-{id}")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BuildKind {
    Steps,
    Buildkit,
}

#[derive(Clone)]
pub(super) enum SessionState {
    Running,
    Starting,
    Ready(SocketAddr),
    Publishing,
    Cancelled,
    Finished(Option<BuildErrorReason>),
}

impl SessionState {
    fn is_closed(&self) -> bool {
        matches!(self, Self::Cancelled | Self::Finished(_))
    }
}

#[derive(Clone)]
pub(super) struct BuildSession {
    pub(super) kind: BuildKind,
    pub(super) state: watch::Sender<SessionState>,
    pub(super) cleanup: Arc<Mutex<()>>,
    pub(super) connections: Arc<RwLock<()>>,
}

impl BuildSession {
    pub(super) fn new(kind: BuildKind) -> Self {
        let initial = match kind {
            BuildKind::Steps => SessionState::Running,
            BuildKind::Buildkit => SessionState::Starting,
        };
        Self {
            kind,
            state: watch::channel(initial).0,
            cleanup: Arc::new(Mutex::new(())),
            connections: Arc::new(RwLock::with_max_readers((), MAX_TUNNEL_CONNECTIONS)),
        }
    }

    pub(super) fn ready(&self, address: SocketAddr) -> bool {
        self.state.send_if_modified(|state| {
            if !matches!(state, SessionState::Starting) {
                return false;
            }
            *state = SessionState::Ready(address);
            true
        })
    }

    pub(super) fn publish(&self) -> Result<(), ApiError> {
        let accepted = self.state.send_if_modified(|state| {
            if !matches!(state, SessionState::Ready(_)) {
                return false;
            }
            *state = SessionState::Publishing;
            true
        });
        if !accepted {
            return Err(ApiError::conflict(
                "builder is not ready or build is already publishing or cancelled",
            ));
        }
        Ok(())
    }

    pub(super) fn request_cancel(&self) -> Result<(), ApiError> {
        let mut publishing = false;
        self.state.send_if_modified(|state| {
            publishing = matches!(state, SessionState::Publishing);
            if !matches!(state, SessionState::Starting | SessionState::Ready(_)) {
                return false;
            }
            *state = SessionState::Cancelled;
            true
        });
        if publishing {
            return Err(ApiError::conflict(
                "publication already started; the server will finish it and release the builder",
            ));
        }
        Ok(())
    }
}

/// Pure node-local runtime coordination state for in-flight builds and temporary build logs.
#[derive(Default)]
pub(crate) struct BuildState {
    entries: StdMutex<HashMap<SnapshotId, BuildSession>>,
    builder_init: Arc<Mutex<()>>,
    pub(super) logs: BuildLogs,
}

impl BuildState {
    pub(super) fn reserve(
        &self,
        id: SnapshotId,
        kind: BuildKind,
    ) -> Result<BuildSession, ApiError> {
        let mut entries = self.entries.lock().unwrap();
        if entries.contains_key(&id) {
            return Err(match kind {
                BuildKind::Steps => ApiError::bad_request("template build has already started"),
                BuildKind::Buildkit => ApiError::conflict("build has already started"),
            });
        }
        if kind == BuildKind::Buildkit {
            let active_buildkit = entries
                .values()
                .filter(|session| session.kind == BuildKind::Buildkit)
                .count();
            if active_buildkit
                >= ConfigManager::global_config()
                    .template_build
                    .max_concurrent_builds
            {
                return Err(ApiError::TooManyRequests(
                    "node concurrent build limit reached; retry later".to_owned(),
                ));
            }
        }
        let session = BuildSession::new(kind);
        entries.insert(id, session.clone());
        Ok(session)
    }

    pub(super) fn get(&self, id: &SnapshotId) -> Option<BuildSession> {
        self.entries.lock().unwrap().get(id).cloned()
    }

    pub(super) fn contains(&self, id: &SnapshotId) -> bool {
        self.entries.lock().unwrap().contains_key(id)
    }

    pub(super) fn is_same_session(&self, id: &SnapshotId, session: &BuildSession) -> bool {
        self.entries
            .lock()
            .unwrap()
            .get(id)
            .is_some_and(|current| Arc::ptr_eq(&current.cleanup, &session.cleanup))
    }

    pub(super) fn remove(&self, id: &SnapshotId) {
        self.entries.lock().unwrap().remove(id);
    }

    pub(super) fn remove_if_same(&self, id: &SnapshotId, session: &BuildSession) {
        let mut entries = self.entries.lock().unwrap();
        if entries
            .get(id)
            .is_some_and(|current| Arc::ptr_eq(&current.cleanup, &session.cleanup))
        {
            entries.remove(id);
        }
    }

    pub(super) fn finished_sessions(&self) -> Vec<(SnapshotId, BuildSession)> {
        self.entries
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, session)| matches!(*session.state.borrow(), SessionState::Finished(_)))
            .map(|(id, session)| (id.clone(), session.clone()))
            .collect()
    }

    pub(super) fn blocks_delete(&self, id: &SnapshotId) -> bool {
        self.entries
            .lock()
            .unwrap()
            .get(id)
            .is_some_and(|session| !matches!(*session.state.borrow(), SessionState::Finished(None)))
    }

    pub(super) fn project_status(
        &self,
        id: &SnapshotId,
        status: &mut BuildStatus,
        image_digest: &mut Option<String>,
    ) {
        let entries = self.entries.lock().unwrap();
        let Some(session) = entries.get(id) else {
            return;
        };
        match *session.state.borrow() {
            SessionState::Starting => *status = BuildStatus::Waiting,
            SessionState::Publishing if *status == BuildStatus::Ready => {
                *status = BuildStatus::Building;
                *image_digest = None;
            }
            _ => {}
        };
    }
}

/// Hand-written Axum route for the BuildKit WebSocket tunnel (`GET .../builder`),
/// which OpenAPI codegen cannot express alongside `PUT`/`DELETE` on the same path.
pub(crate) fn router<I: AsRef<ApiImpl> + Clone + Send + Sync + 'static>(state: I) -> Router {
    Router::new()
        .route(
            "/templates/{template_id}/builds/{build_id}/builder",
            get(connect_builder_tunnel::<I>),
        )
        .with_state(state)
}

async fn connect_builder_tunnel<I: AsRef<ApiImpl>>(
    State(state): State<I>,
    Path((template_id, build_id)): Path<(String, String)>,
    ws: WebSocketUpgrade,
) -> AxumResponse {
    match state
        .as_ref()
        .open_builder_tunnel(&template_id, &build_id)
        .await
    {
        Ok((stream, session_state, connection)) => ws
            .max_message_size(1024 * 1024)
            .max_frame_size(1024 * 1024)
            .on_upgrade(move |socket| async move {
                let _connection = connection;
                if let Err(error) = bridge_builder_tunnel(socket, stream, session_state).await {
                    debug!(%build_id, %error, "BuildKit connection closed");
                }
            }),
        Err(error) => error.into_response(),
    }
}

pub(super) async fn bridge_builder_tunnel(
    socket: WebSocket,
    stream: TcpStream,
    mut state: watch::Receiver<SessionState>,
) -> Result<()> {
    stream.set_nodelay(true)?;
    let (mut sender, mut receiver) = socket.split();
    let (mut read, mut write) = stream.into_split();
    let upstream = async {
        while let Some(message) = receiver.next().await {
            match message? {
                Message::Binary(bytes) => write.write_all(&bytes).await?,
                Message::Close(_) => break,
                Message::Ping(_) | Message::Pong(_) => {}
                Message::Text(_) => anyhow::bail!("expected binary BuildKit stream"),
            }
        }
        Ok::<_, anyhow::Error>(())
    };
    let downstream = async {
        let mut buffer = vec![0u8; 64 * 1024];
        let mut ping = tokio::time::interval(Duration::from_secs(20));
        loop {
            tokio::select! {
                n = read.read(&mut buffer) => {
                    let n = n?;
                    if n == 0 {
                        break;
                    }
                    sender.send(Message::Binary(buffer[..n].to_vec().into())).await?;
                }
                _ = ping.tick() => sender.send(Message::Ping(Vec::new().into())).await?,
            }
        }
        Ok::<_, anyhow::Error>(())
    };
    tokio::select! {
        result = upstream => result,
        result = downstream => result,
        _ = state.wait_for(|state| state.is_closed()) => Ok(()),
    }
}

impl ApiImpl {
    pub(super) fn start_owner_node_id(&self) -> Option<String> {
        let id = self.snapshot_manager.node_id();
        (!id.is_empty()).then(|| id.to_owned())
    }

    async fn open_builder_tunnel(
        &self,
        template_id: &str,
        build_id: &str,
    ) -> Result<
        (
            TcpStream,
            watch::Receiver<SessionState>,
            OwnedRwLockReadGuard<()>,
        ),
        ApiError,
    > {
        let id = parse_matching_build_id(
            template_id,
            build_id,
            || ApiError::not_found("template build not found"),
            || ApiError::not_found("active template build not found"),
        )?;
        let session = self
            .builds
            .get(&id)
            .filter(|s| s.kind == BuildKind::Buildkit)
            .ok_or_else(|| ApiError::not_found("active template build not found"))?;
        let SessionState::Ready(address) = *session.state.borrow() else {
            return Err(ApiError::conflict("builder is not ready"));
        };
        let connection = session.connections.clone().try_read_owned().map_err(|_| {
            ApiError::TooManyRequests("builder tunnel connection limit reached; retry later".into())
        })?;
        let stream = tokio::time::timeout(Duration::from_secs(10), TcpStream::connect(address))
            .await
            .map_err(|_| ApiError::GatewayTimeout("builder connection timed out".into()))?
            .map_err(|error| ApiError::BadGateway(format!("builder connection failed: {error}")))?;
        Ok((stream, session.state.subscribe(), connection))
    }

    pub(super) async fn start_buildkit_build(
        &self,
        scope: Scope,
        template_id: &str,
        build_id: &str,
        body: &models::TemplateBuilderRequest,
    ) -> Result<String, ApiError> {
        let id = parse_matching_build_id(
            template_id,
            build_id,
            || ApiError::not_found("template build not found"),
            || ApiError::not_found("template build not found"),
        )?;
        let session = self.builds.reserve(id.clone(), BuildKind::Buildkit)?;
        let api = self.clone();
        let body = body.clone();
        let (sender, receiver) = oneshot::channel();
        tokio::spawn(async move {
            let result = api
                .allocate_buildkit_build(scope, id.clone(), body, session)
                .await;
            if result.is_err() {
                api.builds.remove(&id);
            }
            if let Err(Ok(_)) = sender.send(result) {
                let id_str = id.to_string();
                if let Err(error) = api.cancel_buildkit_build(scope, &id_str, &id_str).await {
                    warn!(build_id = %id_str, error = ?error, "disconnected build cleanup will be retried");
                }
            }
        });
        receiver
            .await
            .map_err(|error| ApiError::internal(error.to_string()))?
    }

    async fn allocate_buildkit_build(
        &self,
        scope: Scope,
        id: SnapshotId,
        request: models::TemplateBuilderRequest,
        session: BuildSession,
    ) -> Result<String, ApiError> {
        if ConfigManager::global_config().template_build.cache_size_mb
            > self.volume_manager.limits().max_size_mb
        {
            return Err(ApiError::bad_request(
                "template_build.cache_size_mb exceeds volume.max_size_mb",
            ));
        }
        let job = match self.build_lookup_id(scope, &id).await? {
            BuildLookup::ReadyTemplate(_) => {
                return Err(ApiError::conflict("build has already started"));
            }
            BuildLookup::Job(job) => {
                if matches!(job.target, BuildTarget::Image { .. })
                    && (request.start_cmd.is_some() || request.ready_cmd.is_some())
                {
                    return Err(ApiError::bad_request(
                        "startCmd and readyCmd do not apply to imageOnly builds",
                    ));
                }
                if job.status != BuildStatus::Waiting {
                    return Err(ApiError::conflict("build has already started"));
                }
                job
            }
        };
        let started = self
            .meta()
            .update_build_job(
                id.clone(),
                BuildJobTransition::Start {
                    owner_node_id: self.start_owner_node_id(),
                },
            )
            .await?
            .is_some();
        if !started {
            let exists = self
                .meta()
                .get_build_job(scope, id.clone())
                .await?
                .is_some();
            return Err(if exists {
                ApiError::conflict("build has already started")
            } else {
                ApiError::not_found("template build not found")
            });
        }
        let id_str = id.to_string();
        self.orchestrator
            .register_template_build(SandboxId::parse_str(&id_str).expect("build ID is a UUID"))
            .await;
        let api = self.clone();
        tokio::spawn(async move {
            Box::pin(api.run_buildkit_build(id, job, request, session)).await;
        });
        Ok(build_image_name(&id_str))
    }

    pub(super) async fn cancel_buildkit_build(
        &self,
        scope: Scope,
        template_id: &str,
        build_id: &str,
    ) -> Result<(), ApiError> {
        let id = parse_matching_build_id(
            template_id,
            build_id,
            || ApiError::not_found("template build not found"),
            || ApiError::not_found("active template build not found"),
        )?;
        match self.builds.get(&id) {
            Some(session) if session.kind != BuildKind::Buildkit => {
                Err(ApiError::not_found("active template build not found"))
            }
            Some(session) => {
                let mut state = session.state.subscribe();
                session.request_cancel()?;
                tokio::time::timeout(Duration::from_secs(60), async {
                    state
                        .wait_for(|state| matches!(state, SessionState::Finished(_)))
                        .await
                        .map_err(|_| ApiError::internal("builder cleanup stopped unexpectedly"))?;
                    self.cleanup_finished_build(&id, &session)
                        .await
                        .map_err(|err| {
                            ApiError::internal(format!("builder cleanup failed: {err:#}"))
                        })
                })
                .await
                .map_err(|_| {
                    ApiError::internal("builder cleanup is still running; retry cancellation later")
                })?
            }
            None => {
                let lookup = self.build_lookup_id(scope, &id).await?;
                if let BuildLookup::Job(job) = lookup {
                    let node_id = self.snapshot_manager.node_id();
                    if job.status == BuildStatus::Building
                        && !node_id.is_empty()
                        && job.owner_node_id.as_deref() == Some(node_id)
                    {
                        self.recover_interrupted_build(&id).await.map_err(|err| {
                            ApiError::internal(format!("builder cleanup failed: {err:#}"))
                        })?;
                    }
                }
                Ok(())
            }
        }
    }

    #[tracing::instrument(skip_all, fields(build_id = %build_id))]
    async fn run_buildkit_build(
        &self,
        build_id: SnapshotId,
        job: BuildJobRecord,
        request: models::TemplateBuilderRequest,
        session: BuildSession,
    ) {
        let id = build_id.to_string();
        let work_cache = work_cache_name(&build_id);
        let deadline = Instant::now() + Duration::from_secs(request.timeout.unwrap_or(3600).into());
        let logs = self
            .builds
            .logs
            .start(build_id.clone(), self.snapshot_manager.repository());
        info!(build_id = %id, "build starting");
        let logger = logs.logger.clone();
        let image_only = matches!(job.target, BuildTarget::Image { .. });
        let work = async {
            let (address, digest) = Box::pin(self.wait_for_buildkit_solve(
                &build_id,
                &request,
                &session,
                &work_cache,
                deadline,
                &logger,
            ))
            .await?;
            let resolved = Box::pin(self.import_build_image(address, &digest)).await?;
            let _connections =
                tokio::time::timeout(Duration::from_secs(10), session.connections.write()).await;
            let cache_ready = Box::pin(self.release_builder(&id, &work_cache)).await?;
            if cache_ready {
                if let Err(error) = Box::pin(self.publish_build_cache(&id, &work_cache)).await {
                    warn!(build_id = %id, error = %format_args!("{error:#}"), "cache publication failed; shared build cache not updated");
                }
            }
            if let Err(error) = self.cleanup_build_cache(&work_cache).await {
                warn!(build_id = %id, %error, "work cache cleanup failed; will retry");
            }
            match job.target {
                BuildTarget::Image { name, tags } => {
                    Box::pin(self.publish_built_image(
                        job.team_id,
                        &build_id,
                        &name,
                        &tags,
                        &resolved,
                    ))
                    .await?;
                }
                BuildTarget::Template { alias, resources } => {
                    let context = resolved.base_context;
                    let (start, ready) =
                        build_startup_commands(&request, &context, resolved.raw_config.as_ref())?;
                    let mut spec = TemplateBuildSpec::new()
                        .with_logger(logger.clone())
                        .alias(alias.as_ref().context("template name missing")?.to_string())
                        .resources(resources.cpu_count, resources.memory_mib)
                        .with_startup_shell("/bin/sh")
                        .with_resolved_root_image(
                            resolved.overlaybd_config_path,
                            resolved.raw_config,
                        )
                        .with_base_context(context);
                    if let Some(start) = start {
                        spec = spec.start_cmd(start);
                    }
                    if let Some(ready) = ready {
                        spec = spec.ready_cmd(ready);
                    }
                    Box::pin(self.template_builder.build_and_publish_with_id(
                        self.snapshot_manager.as_ref(),
                        job.team_id,
                        build_id.clone(),
                        spec,
                    ))
                    .await?;
                    if let Err(error) = self
                        .meta()
                        .update_build_job(
                            build_id.clone(),
                            BuildJobTransition::Finish { image_digest: None },
                        )
                        .await
                    {
                        warn!(build_id = %id, %error, "failed to mark template build job ready");
                    }
                }
            }
            Ok::<_, anyhow::Error>(())
        };
        let work = Box::pin(async {
            deliver_build_failure(&session, image_only, work.await)
                .await
                .map_err(|error| BuildErrorReason::new(format!("{error:#}")))
        });
        self.supervise_build(&build_id, &session, logs, work).await;
    }

    pub(super) async fn supervise_build(
        &self,
        build_id: &SnapshotId,
        session: &BuildSession,
        logs: BuildLogSession,
        work: impl std::future::Future<Output = Result<(), BuildErrorReason>>,
    ) {
        let reason = match std::panic::AssertUnwindSafe(work).catch_unwind().await {
            Ok(Ok(())) => None,
            Ok(Err(reason)) => Some(reason),
            Err(_) => Some(BuildErrorReason::new("build worker panicked")),
        };
        if let Err(error) = logs.finish().await {
            warn!(%build_id, %error, "failed to persist final build logs");
        }
        self.finish_build(build_id, session, reason).await;
    }

    pub(super) async fn finish_build(
        &self,
        build_id: &SnapshotId,
        session: &BuildSession,
        reason: Option<BuildErrorReason>,
    ) {
        match &reason {
            None => info!(%build_id, "build completed"),
            Some(reason) => warn!(%build_id, error = %reason, "build failed"),
        }
        session.state.send_replace(SessionState::Finished(reason));
        if let Err(error) = self.cleanup_finished_build(build_id, session).await {
            warn!(%build_id, error = %format_args!("{error:#}"), "build finalization failed; cleanup will be retried");
        }
    }

    async fn cleanup_finished_build(&self, id: &SnapshotId, session: &BuildSession) -> Result<()> {
        let _cleanup = session.cleanup.lock().await;
        let SessionState::Finished(reason) = session.state.borrow().clone() else {
            return Ok(());
        };
        if !self.builds.is_same_session(id, session) {
            return Ok(());
        }
        let id_str = id.to_string();
        let work_cache = work_cache_name(id);
        if session.kind == BuildKind::Buildkit {
            self.release_builder(&id_str, &work_cache).await?;
            self.cleanup_build_cache(&work_cache).await?;
        }
        if let Some(reason) = reason {
            self.meta()
                .update_build_job(id.clone(), BuildJobTransition::Fail { reason })
                .await
                .context("fail build job in metadata service")?;
        }
        self.orchestrator
            .unregister_template_build(SandboxId::parse_str(&id_str)?)
            .await;
        self.builds.remove_if_same(id, session);
        Ok(())
    }

    async fn recover_interrupted_build(&self, id: &SnapshotId) -> Result<()> {
        let id_str = id.to_string();
        let work_cache = work_cache_name(id);
        self.release_builder(&id_str, &work_cache).await?;
        self.cleanup_build_cache(&work_cache).await?;
        let transition = if self
            .snapshot_manager
            .get_metadata(Scope::System, &id_str)
            .await?
            .is_some_and(|e| e.source_kind == crate::snapshot::SnapshotSourceKind::Template)
        {
            BuildJobTransition::Finish { image_digest: None }
        } else {
            BuildJobTransition::Fail {
                reason: BuildErrorReason::new("build interrupted by server restart"),
            }
        };
        self.meta()
            .update_build_job(id.clone(), transition)
            .await
            .context("finalize interrupted build job")?;
        Ok(())
    }

    /// Retries failed in-process build finalizations and recovers any SQL `building`
    /// jobs owned by this node that were interrupted by a previous server restart.
    pub async fn recover_builds(&self) -> Result<()> {
        for (id, session) in self.builds.finished_sessions() {
            if let Err(error) = self.cleanup_finished_build(&id, &session).await {
                warn!(
                    %id,
                    error = %format_args!("{error:#}"),
                    "build finalization retry failed; session retained"
                );
            }
        }
        let node_id = self.snapshot_manager.node_id();
        if node_id.is_empty() {
            return Ok(());
        }
        for job in self.meta().list_building_jobs(node_id.to_owned()).await? {
            if self.builds.contains(&job.build_id) {
                continue;
            }
            if let Err(error) = self.recover_interrupted_build(&job.build_id).await {
                warn!(
                    build_id = %job.build_id,
                    error = %format_args!("{error:#}"),
                    "interrupted build recovery failed; will retry"
                );
            }
        }
        Ok(())
    }

    pub fn start_build_cleanup(
        self: &Arc<Self>,
        mut shutdown: watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let api = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(30)) => {}
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            break;
                        }
                    }
                }
                if *shutdown.borrow() {
                    break;
                }
                let Some(api) = api.upgrade() else {
                    break;
                };
                if let Err(error) = api.recover_builds().await {
                    warn!(error = %format_args!("{error:#}"), "build recovery scan failed; will retry");
                }
            }
        })
    }

    async fn publish_built_image(
        &self,
        owner: TeamId,
        build_id: &SnapshotId,
        name: &str,
        tags: &[String],
        resolved: &ResolvedBlockImage,
    ) -> Result<()> {
        let image_name = ImageName::parse(name)?;
        let image_tags = tags
            .iter()
            .map(|tag| ImageTag::new(&image_name, tag))
            .collect::<Result<Vec<_>, _>>()?;
        let digest = self
            .image_resolver
            .publish_image_with_tags(owner, resolved, &image_tags)
            .await?;
        self.meta()
            .update_build_job(
                build_id.clone(),
                BuildJobTransition::Finish {
                    image_digest: Some(digest.clone()),
                },
            )
            .await
            .context("finish image build job")?;
        info!(%build_id, image_digest = %digest, ?tags, image = %name, "image published");
        Ok(())
    }

    async fn import_build_image(
        &self,
        address: SocketAddr,
        digest: &str,
    ) -> Result<ResolvedBlockImage> {
        let content = BuildkitContent::connect(address).await?;
        tokio::time::timeout(
            Duration::from_secs(3600),
            self.image_resolver.resolve_buildkit(&content, digest),
        )
        .await
        .context("image import deadline exceeded")?
    }

    async fn wait_for_buildkit_solve(
        &self,
        build_id: &SnapshotId,
        request: &models::TemplateBuilderRequest,
        session: &BuildSession,
        work_cache: &str,
        deadline: Instant,
        logger: &BuildLogger,
    ) -> Result<(SocketAddr, String)> {
        let mut cancellation = session.state.subscribe();
        let solve = async {
            let snapshot = self.builder_template().await?;
            let id = build_id.to_string();
            let cleanup = session.cleanup.clone().lock_owned().await;
            let api = self.clone();
            let timeout = request.timeout;
            let work_cache = work_cache.to_owned();
            let (address, executor) = tokio::spawn(async move {
                let _cleanup = cleanup;
                Box::pin(api.prepare_builder(&id, timeout, &work_cache, snapshot)).await
            })
            .await??;
            worker_command(&executor, START_BUILDKIT, 90).await?;
            let history = BuildkitHistory::connect(address).await?;
            ensure!(session.ready(address), "build cancelled");
            let digest = history
                .wait_for_image(&build_id.to_string(), logger)
                .await?;
            session
                .publish()
                .map_err(|error| anyhow::anyhow!("{}", error.message()))?;
            Ok((address, digest))
        };
        tokio::select! {
            biased;
            _ = cancellation.wait_for(|state| matches!(state, SessionState::Cancelled)) => {
                anyhow::bail!("build cancelled");
            }
            result = tokio::time::timeout_at(deadline, solve) => {
                result.context("Dockerfile build deadline exceeded")?
            }
        }
    }

    pub(super) async fn builder_template(&self) -> Result<SnapshotRecord<Arc<SnapshotHandle>>> {
        let alias = builder_template_alias()?;
        if let Some(snapshot) = self
            .snapshot_manager
            .load_runnable_distributed(Scope::ADMIN, &alias)
            .await?
        {
            info!(snapshot_id = %snapshot.id, "reusing prepared Dockerfile builder template");
            return Ok(snapshot);
        }
        let api = self.clone();
        tokio::spawn(async move {
            let _init = api.builds.builder_init.lock().await;
            if let Some(snapshot) = api
                .snapshot_manager
                .load_runnable_distributed(Scope::ADMIN, &alias)
                .await?
            {
                info!(snapshot_id = %snapshot.id, "reusing prepared Dockerfile builder template");
                return Ok(snapshot);
            }
            Box::pin(api.initialize_builder_template(&alias)).await
        })
        .await?
    }

    async fn initialize_builder_template(
        &self,
        alias: &str,
    ) -> Result<SnapshotRecord<Arc<SnapshotHandle>>> {
        let builder = &ConfigManager::global_config().template_build;
        info!("preparing Dockerfile builder template for the first build");
        let resolved = self
            .image_resolver
            .resolve_unpublished(ADMIN_TEAM_ID, &builder.builder_image)
            .await?;
        let context = CommandContext::from_env_and_workdir(
            resolved.base_context.env_vars,
            Some("/".to_owned()),
        )
        .with_user(Some("root".to_owned()));
        let spec = TemplateBuildSpec::new()
            .alias(alias)
            .resources(builder.builder_cpu_count, builder.builder_memory_mb)
            .with_startup_shell("/bin/sh")
            .with_resolved_root_image(resolved.overlaybd_config_path, resolved.raw_config)
            .with_base_context(context)
            .ready_cmd(BUILDER_READY);
        if let Err(error) = self
            .template_builder
            .build_and_publish(self.snapshot_manager.as_ref(), ADMIN_TEAM_ID, spec)
            .await
        {
            if !matches!(
                error,
                TemplateBuildError::Repository(RepositoryError::AliasConflict { .. })
            ) {
                return Err(error.into());
            }
        }
        self.snapshot_manager
            .load_runnable_distributed(Scope::ADMIN, alias)
            .await?
            .context("prepared builder template is missing")
    }

    async fn builder_endpoint(
        &self,
        metadata: &crate::orchestrator::SandboxMetadata,
    ) -> Result<Option<(SocketAddr, Executor)>> {
        let ProxyLookupResult::Ready(target) =
            self.orchestrator.proxy_lookup_for(&metadata.id).await?
        else {
            return Ok(None);
        };
        let executor = Executor::for_endpoint(
            format!(
                "http://{}:{}",
                target.ip,
                ConfigManager::global_config().tools.control_plane_port
            ),
            self.orchestrator.get_envd_access_token(metadata),
        );
        Ok(Some((
            SocketAddr::new(target.ip.into(), BUILDKIT_PORT),
            executor,
        )))
    }

    async fn prepare_builder(
        &self,
        id: &str,
        timeout_secs: Option<u32>,
        work_cache_name: &str,
        snapshot: SnapshotRecord<Arc<SnapshotHandle>>,
    ) -> Result<(SocketAddr, Executor)> {
        let volume = self.fork_build_cache(id, work_cache_name).await?;
        let mount_path = normalize_mount_path(PathBuf::from("/var/lib/buildkit"))?;
        let normalized_path = mount_path.to_string_lossy().into_owned();
        let drive: ExtraDrive = self
            .volume_manager
            .prepare_mount_drive(&volume, mount_path)
            .await?;
        let metadata = Box::pin(self.orchestrator.create_template_builder(
            SandboxId::parse_str(id)?,
            CreateSandboxRequest {
                // Builders are server-owned and hidden from every team.
                team_id: ADMIN_TEAM_ID,
                source: SandboxLaunchSource::Snapshot(Box::new(snapshot)),
                extra_drives: vec![drive],
                extra_drives_in_snapshot: false,
                timeout: Some(Duration::from_secs(
                    u64::from(timeout_secs.unwrap_or(3600)) + 3900,
                )),
                timeout_action: SandboxTimeoutAction::Delete,
                paused_retention: None,
                auto_resume: false,
                user_metadata: None,
                env_vars: None,
                network_policy: SandboxNetworkPolicy {
                    allow_public_traffic: false,
                    ..Default::default()
                },
                secure: true,
                custom_extension_params: None,
                volume_mounts: HashMap::from([(normalized_path, volume.id)]),
            },
        ))
        .await?;
        self.builder_endpoint(&metadata)
            .await?
            .context("builder has no route")
    }

    async fn release_builder(&self, id: &str, cache: &str) -> Result<bool> {
        let sandbox_id = SandboxId::parse_str(id)?;
        let mut cache_ready = false;
        let had_sandbox = if let Some(metadata) = self.orchestrator.get_sandbox(&sandbox_id).await?
        {
            if let Some((_, executor)) = self.builder_endpoint(&metadata).await? {
                let started = std::time::Instant::now();
                match worker_command(&executor, STOP_BUILDKIT, 40).await {
                    Ok(()) => {
                        cache_ready = true;
                        info!(build_id = %id, elapsed_ms = started.elapsed().as_millis() as u64, "BuildKit daemon stopped");
                    }
                    Err(error) => {
                        warn!(build_id = %id, %error, "BuildKit shutdown failed; shared build cache will not be updated");
                    }
                }
            }
            self.orchestrator.delete_sandbox(sandbox_id).await?;
            true
        } else {
            false
        };
        match self.volume_manager.get(Scope::ADMIN, cache).await {
            Ok(volume) => {
                cache_ready &= volume.status == VolumeStatus::Ready;
                if volume.reserved_by_sandbox_id.as_deref() == Some(id) {
                    self.volume_manager.release_for(id, &[volume.id]).await?;
                }
            }
            Err(VolumeError::NotFound(_)) if !had_sandbox => {}
            Err(error) => return Err(error.into()),
        }
        Ok(cache_ready)
    }

    async fn get_system_build_cache(&self) -> Result<Option<VolumeRecord>, VolumeError> {
        match self
            .volume_manager
            .get(Scope::ADMIN, BUILD_CACHE_VOLUME_ID)
            .await
        {
            Ok(v) if v.id == BUILD_CACHE_VOLUME_ID => Ok(Some(v)),
            Ok(_) | Err(VolumeError::NotFound(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn fork_build_cache(&self, id: &str, work_name: &str) -> Result<VolumeRecord> {
        let size = ConfigManager::global_config().template_build.cache_size_mb;
        let source = match self.get_system_build_cache().await {
            Ok(Some(seed)) if seed.mode == VolumeMode::ReadOnly && seed.size_mb == size => {
                Some(seed)
            }
            Ok(Some(_)) => {
                warn!(build_id = id, "cache seed is incompatible with the configured builder; starting with an empty cache");
                None
            }
            Ok(None) => None,
            Err(error) => {
                warn!(build_id = id, %error, "cache lookup failed; starting with an empty cache");
                None
            }
        };
        if let Some(seed) = source {
            let seed_id = seed.id.clone();
            match self
                .volume_manager
                .create_reserved(ADMIN_TEAM_ID, work_name.to_owned(), Some(seed), size, id)
                .await
            {
                Ok(volume) => {
                    info!(build_id = id, seed = %seed_id, cache = %volume.id, "forked shared build cache");
                    return Ok(volume);
                }
                Err(error) => {
                    warn!(build_id = id, %error, "cache seed unavailable; starting with an empty cache");
                }
            }
        }
        Ok(self
            .volume_manager
            .create_reserved(ADMIN_TEAM_ID, work_name.to_owned(), None, size, id)
            .await?)
    }

    async fn publish_build_cache(&self, id: &str, cache: &str) -> Result<()> {
        let work = self.volume_manager.get(Scope::ADMIN, cache).await?;
        ensure!(
            work.status == VolumeStatus::Ready && work.reserved_by_sandbox_id.is_none(),
            "builder cache did not finish publication"
        );
        let mut cache_name = BUILD_CACHE_VOLUME;
        for _ in 0..3 {
            if let Some(mut existing) = self.get_system_build_cache().await? {
                if existing.mode == VolumeMode::ReadOnly && existing.size_mb == work.size_mb {
                    self.volume_manager
                        .replace_backing_layers(&mut existing, work.backing_layers)
                        .await?;
                    info!(build_id = id, cache = %existing.id, "published shared build cache");
                    return Ok(());
                }
                match self
                    .volume_manager
                    .delete(Scope::System, &existing.id)
                    .await
                {
                    Ok(()) | Err(VolumeError::NotFound(_)) => {}
                    Err(error) => return Err(error.into()),
                }
            }
            match self
                .volume_manager
                .create_system_readonly_clone(BUILD_CACHE_VOLUME_ID, cache_name.to_owned(), &work)
                .await
            {
                Ok(seed) => {
                    info!(build_id = id, cache = %seed.id, "published shared build cache");
                    return Ok(());
                }
                Err(VolumeError::NameConflict(_))
                    if self.get_system_build_cache().await?.is_some() =>
                {
                    continue;
                }
                Err(VolumeError::NameConflict(_)) if cache_name != BUILD_CACHE_VOLUME_ID => {
                    // Public name is owned by a non-system volume; keep it untouched.
                    cache_name = BUILD_CACHE_VOLUME_ID;
                    continue;
                }
                Err(error) => return Err(error.into()),
            }
        }
        anyhow::bail!("concurrent build cache creation did not converge")
    }

    async fn cleanup_build_cache(&self, cache: &str) -> Result<()> {
        match self.volume_manager.delete(Scope::ADMIN, cache).await {
            Ok(()) | Err(VolumeError::NotFound(_)) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}

pub(super) fn builder_template_alias() -> Result<String> {
    let config = ConfigManager::global_config();
    let builder = &config.template_build;
    let inputs = serde_json::to_vec(&(
        1,
        &builder.builder_image,
        builder.builder_cpu_count,
        builder.builder_memory_mb,
        BUILDER_READY,
        config.virtualization_mode,
    ))?;
    Ok(format!("aenv-builder-{:x}", Sha256::digest(inputs)))
}

async fn worker_command(executor: &Executor, script: &str, seconds: u64) -> Result<()> {
    let timeout = Duration::from_secs(seconds);
    let output = tokio::time::timeout(
        timeout,
        executor.run_command_with_opts(
            "/bin/sh",
            &["-c", script],
            &ProcessOpts::default().with_timeout(timeout),
        ),
    )
    .await
    .context("builder command timed out")??;
    ensure!(
        output.exit_code == 0,
        "builder command failed: {}",
        output.stderr
    );
    Ok(())
}

async fn deliver_build_failure(
    session: &BuildSession,
    image_only: bool,
    result: Result<()>,
) -> Result<()> {
    if image_only && result.is_err() {
        let _connections =
            tokio::time::timeout(Duration::from_secs(10), session.connections.write()).await;
    }
    result
}

fn build_startup_commands(
    request: &models::TemplateBuilderRequest,
    context: &CommandContext,
    image_config: Option<&serde_json::Value>,
) -> Result<(Option<String>, Option<String>)> {
    let start = request
        .start_cmd
        .clone()
        .or_else(|| context.effective_start_cmd());
    let ready = match &request.ready_cmd {
        Some(command) => Some(command.clone()),
        None => dockerfile_ready_command(image_config)?,
    };
    Ok((start, ready))
}

fn dockerfile_ready_command(config: Option<&serde_json::Value>) -> Result<Option<String>> {
    let Some(config) = config else {
        return Ok(None);
    };
    let Some(test) = config.pointer("/Healthcheck/Test") else {
        return Ok(None);
    };
    let test: Vec<String> =
        serde_json::from_value(test.clone()).context("parse Dockerfile HEALTHCHECK")?;
    let command = match test.as_slice() {
        [] => return Ok(None),
        [mode] if mode == "NONE" => return Ok(None),
        [mode, command] if mode == "CMD-SHELL" => {
            let mut shell: Vec<String> = match config.get("Shell") {
                Some(value) => {
                    serde_json::from_value(value.clone()).context("parse Dockerfile SHELL")?
                }
                None => vec!["/bin/sh".into(), "-c".into()],
            };
            ensure!(!shell.is_empty(), "Dockerfile SHELL must not be empty");
            shell.push(command.clone());
            shell
        }
        [mode, args @ ..] if mode == "CMD" && !args.is_empty() => args.to_vec(),
        _ => anyhow::bail!("invalid Dockerfile HEALTHCHECK command"),
    };
    Ok(Some(
        command
            .iter()
            .map(|arg| shell_util::shell_quote(arg))
            .collect::<Vec<_>>()
            .join(" "),
    ))
}

const START_BUILDKIT: &str = r#"
set -eu
mkdir -p /run/aenv-buildkit
nohup buildkitd --root /var/lib/buildkit --addr tcp://0.0.0.0:1234 \
  --oci-worker=true --containerd-worker=false --oci-worker-net host \
  >/run/aenv-buildkit/log 2>&1 </dev/null &
echo $! >/run/aenv-buildkit/pid
for attempt in $(seq 1 60); do
  if buildctl --addr tcp://127.0.0.1:1234 debug workers >/dev/null 2>&1; then exit 0; fi
  kill -0 $(cat /run/aenv-buildkit/pid) 2>/dev/null || break
  sleep 1
done
cat /run/aenv-buildkit/log >&2
exit 1
"#;

const STOP_BUILDKIT: &str = r#"
set -eu
running() { grep -s '^State:' "/proc/$1/status" | grep -qv 'Z'; }
if test -f /run/aenv-buildkit/pid; then
  pid=$(cat /run/aenv-buildkit/pid)
  kill -TERM "$pid" 2>/dev/null || true
  for attempt in $(seq 1 300); do
    running "$pid" || break
    sleep 0.1
  done
  if running "$pid"; then exit 1; fi
fi
"#;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn dockerfile_healthcheck_and_startup_precedence() -> Result<()> {
        assert_eq!(dockerfile_ready_command(None)?, None);
        assert_eq!(
            dockerfile_ready_command(Some(&json!({"Healthcheck": {"Test": ["NONE"]}})))?,
            None
        );
        assert_eq!(
            dockerfile_ready_command(Some(
                &json!({"Healthcheck": {"Test": ["CMD-SHELL", "test -f /ok"]}})
            ))?
            .unwrap(),
            "/bin/sh -c 'test -f /ok'"
        );
        assert_eq!(
            dockerfile_ready_command(Some(
                &json!({"Healthcheck": {"Test": ["CMD", "test", "$x", "=", "$x"]}})
            ))?
            .unwrap(),
            "test '$x' = '$x'"
        );
        assert_eq!(
            dockerfile_ready_command(Some(
                &json!({"Shell": ["/bin/bash", "-c"], "Healthcheck": {"Test": ["CMD-SHELL", "[[ -f /ok ]]"]}})
            ))?
            .unwrap(),
            "/bin/bash -c '[[ -f /ok ]]'"
        );
        assert!(
            dockerfile_ready_command(Some(&json!({"Healthcheck": {"Test": ["CMD"]}}))).is_err()
        );

        let context = CommandContext::default()
            .with_entrypoint(Some(vec!["/server".into()]))
            .with_cmd(Some(vec!["--port".into(), "8080".into()]));
        let image = json!({"Healthcheck": {"Test": ["CMD", "test", "-f", "/ready"]}});
        let mut req = models::TemplateBuilderRequest::new();
        assert_eq!(
            build_startup_commands(&req, &context, Some(&image))?,
            (
                Some("/server --port 8080".into()),
                Some("test -f /ready".into())
            )
        );
        req.ready_cmd = Some("true".into());
        assert_eq!(
            build_startup_commands(
                &req,
                &context,
                Some(&json!({"Healthcheck": {"Test": ["CMD"]}}))
            )?
            .1
            .as_deref(),
            Some("true")
        );
        Ok(())
    }

    #[test]
    fn session_transitions_and_concurrency_cap() {
        let state = BuildState::default();
        let limit = ConfigManager::global_config()
            .template_build
            .max_concurrent_builds;
        let first = SnapshotId::generate();
        let session = state.reserve(first.clone(), BuildKind::Buildkit).unwrap();
        assert!(state.reserve(first.clone(), BuildKind::Buildkit).is_err());
        // Steps builds do not count against `max_concurrent_builds`.
        state
            .reserve(SnapshotId::generate(), BuildKind::Steps)
            .unwrap();
        for _ in 1..limit {
            state
                .reserve(SnapshotId::generate(), BuildKind::Buildkit)
                .unwrap();
        }
        assert!(matches!(
            state.reserve(SnapshotId::generate(), BuildKind::Buildkit),
            Err(ApiError::TooManyRequests(_))
        ));

        let addr: SocketAddr = "127.0.0.1:1234".parse().unwrap();
        assert!(session.ready(addr));
        session.publish().unwrap();
        assert!(matches!(
            session.request_cancel(),
            Err(ApiError::Conflict(_))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn only_failed_image_builds_wait_for_buildctl_to_receive_the_error() {
        let session = BuildSession::new(BuildKind::Buildkit);
        let _tunnel = session.connections.clone().read_owned().await;
        for (image_only, failed, waits) in [
            (true, true, true),
            (false, true, false),
            (true, false, false),
        ] {
            let started = Instant::now();
            let input = if failed {
                Err(anyhow::anyhow!("push failed"))
            } else {
                Ok(())
            };
            let out = deliver_build_failure(&session, image_only, input).await;
            assert_eq!(out.is_err(), failed);
            assert_eq!(started.elapsed() >= Duration::from_secs(10), waits);
        }
    }
}

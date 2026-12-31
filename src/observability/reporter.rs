use std::cmp;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;
use tokio::time::{sleep, Instant};
use tonic::transport::{Channel, Endpoint};
use tonic::Request;
use tracing::{debug, error, info, trace, warn};

use super::ObservabilityService;
use crate::cfg::{ClusterConfig, ObservabilitySchedulerReportConfig};
use crate::orchestrator::{SandboxLifecycleEvent, SandboxLifecycleEventType};
use crate::p2p::P2pEndpoint;
use crate::proto::scheduler::{self, scheduler_client::SchedulerClient};

const INITIAL_DISCOVERY_GRACE: Duration = Duration::from_secs(30);
const DISCOVERY_RETRY_INTERVAL: Duration = Duration::from_secs(1);
const MAX_REPORT_BACKOFF: Duration = Duration::from_secs(60);
const GRPC_CALL_TIMEOUT: Duration = Duration::from_secs(10);
/// Bounds the TCP connect of a reconnect, which `GRPC_CALL_TIMEOUT` does not:
/// the `grpc-timeout` deadline it sets is started by the channel when the call
/// reaches it, and a call only reaches it once a connection is up. A SYN that
/// is never answered is therefore left to the kernel's own retry limit, over
/// two minutes at the default `tcp_syn_retries`, and a node refreshes every one
/// of its sandbox bindings through this channel.
const GRPC_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Returned by [`ObservabilityReporter::send_heartbeat`] when the scheduler
/// rejects the heartbeat because this node's ID is not in its configured node
/// list.
#[derive(Debug, thiserror::Error)]
#[error("node is not in the scheduler's configured node list")]
struct HeartbeatNodeNotConfigured;

#[derive(Clone)]
struct ReporterConfig {
    scheduler_endpoint: String,
    interval: Duration,
}

struct HostCpuConfigState {
    config: Option<String>,
    send: bool,
    warned_missing: bool,
}

impl HostCpuConfigState {
    fn new(config: Option<String>) -> Self {
        Self {
            config,
            send: true,
            warned_missing: false,
        }
    }

    fn payload(&self) -> Option<&str> {
        if self.send {
            self.config.as_deref()
        } else {
            None
        }
    }

    fn on_response(&mut self, request_cpu_config: bool) -> bool {
        self.send = request_cpu_config;
        if request_cpu_config && self.config.is_none() && !self.warned_missing {
            self.warned_missing = true;
            return true;
        }
        false
    }
}

pub struct ObservabilityReporter {
    config: ReporterConfig,
    service: Arc<ObservabilityService>,
    scheduler_channel: Channel,
    p2p_endpoint: Option<P2pEndpoint>,
    shutdown_tx: Option<watch::Sender<bool>>,
    heartbeat_join: Option<JoinHandle<()>>,
    event_join: Option<JoinHandle<()>>,
    /// Set to `true` on the first successful heartbeat RPC. Checked in
    /// [`shutdown`] to skip `UnregisterNode` when the reporter never managed
    /// to reach the scheduler at all.
    ever_heartbeat_succeeded: Arc<AtomicBool>,
}

impl ObservabilityReporter {
    pub fn new(
        service: Arc<ObservabilityService>,
        config: &ObservabilitySchedulerReportConfig,
        cluster_config: &ClusterConfig,
        p2p_endpoint: Option<P2pEndpoint>,
    ) -> Result<Option<Self>> {
        let Some(config) = ReporterConfig::resolve(config, cluster_config) else {
            return Ok(None);
        };
        let scheduler_channel = Self::build_scheduler_channel(&config.scheduler_endpoint)?;

        Ok(Some(Self {
            config,
            service,
            scheduler_channel,
            p2p_endpoint,
            shutdown_tx: None,
            heartbeat_join: None,
            event_join: None,
            ever_heartbeat_succeeded: Arc::new(AtomicBool::new(false)),
        }))
    }

    /// Spawns the background heartbeat task.
    ///
    /// [`ObservabilityReporter::new`] only builds the reporter without starting
    /// any background work.  Call `start` **exactly once** before calling
    /// [`shutdown`].
    pub fn start(&mut self) {
        if self.shutdown_tx.is_some() {
            warn!("reporter already started, ignoring duplicate start call");
            return;
        }

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let config = self.config.clone();
        let event_config = self.config.clone();
        let service = Arc::clone(&self.service);
        let event_service = Arc::clone(&self.service);
        let scheduler_channel = self.scheduler_channel.clone();
        let event_scheduler_channel = self.scheduler_channel.clone();
        let ever_heartbeat_succeeded = Arc::clone(&self.ever_heartbeat_succeeded);
        let p2p_endpoint = self.p2p_endpoint.clone();
        let mut heartbeat_shutdown_rx = shutdown_rx.clone();
        let mut event_shutdown_rx = shutdown_rx;
        let mut sandbox_event_rx = event_service.subscribe_sandbox_events();
        let mut draining_rx = service.subscribe_draining();

        let heartbeat_join = tokio::spawn(async move {
            let started_at = Instant::now();
            let mut backoff = config.interval;
            let mut wait = Duration::from_millis(100);
            let mut host_cpu_config = HostCpuConfigState::new(service.take_cpu_config_json());
            let mut status_sync_token = String::new();

            loop {
                if wait > Duration::ZERO {
                    tokio::select! {
                        _ = sleep(wait) => {}
                        _ = draining_rx.changed() => {}
                        changed = heartbeat_shutdown_rx.changed() => {
                            if changed.is_err() || *heartbeat_shutdown_rx.borrow() {
                                info!("observability heartbeat reporter stopping");
                                return;
                            }
                        }
                    }
                }

                (wait, backoff) = match Self::send_heartbeat(
                    &config,
                    &service,
                    &scheduler_channel,
                    host_cpu_config.payload().map(str::to_owned),
                    p2p_endpoint.as_ref(),
                    &status_sync_token,
                )
                .await
                {
                    Ok((request_cpu_config, next_token)) => {
                        if host_cpu_config.on_response(request_cpu_config) {
                            warn!(
                                node_id = %service.node_id(),
                                "scheduler requested host CPU config, but none is available"
                            );
                        }
                        ever_heartbeat_succeeded.store(true, Ordering::Relaxed);
                        // A status write finished since the last sample. Send a
                        // fresh snapshot promptly, including after a lost HTTP reply.
                        let next_wait = if next_token != status_sync_token && !next_token.is_empty()
                        {
                            Duration::ZERO
                        } else {
                            config.interval
                        };
                        status_sync_token = next_token;
                        (next_wait, config.interval)
                    }
                    Err(err) => config.heartbeat_retry_delays(
                        &err,
                        service.node_id(),
                        ever_heartbeat_succeeded.load(Ordering::Relaxed),
                        started_at.elapsed(),
                        backoff,
                    ),
                };
            }
        });

        let event_join = tokio::spawn(async move {
            loop {
                tokio::select! {
                    changed = event_shutdown_rx.changed() => {
                        if changed.is_err() || *event_shutdown_rx.borrow() {
                            info!("observability sandbox event reporter stopping");
                            return;
                        }
                    }
                    events = Self::recv_sandbox_event_batch(&mut sandbox_event_rx) => {
                        let Some(events) = events else {
                            return;
                        };
                        if let Err(err) = Self::send_sandbox_events(
                            &event_config,
                            &event_service,
                            &event_scheduler_channel,
                            events,
                        ).await {
                            warn!(
                                error = %format_args!("{err:#}"),
                                "observability sandbox event batch report failed"
                            );
                        }
                    }
                }
            }
        });

        self.shutdown_tx = Some(shutdown_tx);
        self.heartbeat_join = Some(heartbeat_join);
        self.event_join = Some(event_join);

        info!(
            scheduler_endpoint = %self.config.scheduler_endpoint,
            interval_secs = self.config.interval.as_secs(),
            "observability reporter started"
        );
    }

    pub async fn shutdown(&mut self) -> Result<()> {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(true);
        }

        if let Some(join) = self.heartbeat_join.take() {
            if let Err(err) = join.await {
                warn!(error = %err, "observability heartbeat reporter task join failed");
            }
        }

        if let Some(join) = self.event_join.take() {
            if let Err(err) = join.await {
                warn!(error = %err, "observability sandbox event reporter task join failed");
            }
        }

        // If we never succeeded in sending a heartbeat, it's likely the scheduler
        // endpoint is misconfigured or the scheduler is unreachable. In that case,
        // skip the UnregisterNode RPC.
        if !self.ever_heartbeat_succeeded.load(Ordering::Relaxed) {
            debug!("skipping node unregister: no heartbeat ever succeeded");
            return Ok(());
        }

        for attempt in 1..=3 {
            match self.unregister_node().await {
                Ok(()) => {
                    info!(
                        node_id = %self.service.node_id(),
                        service_instance_id = %self.service.service_instance_id(),
                        attempt,
                        "observability node unregistered from scheduler"
                    );
                    return Ok(());
                }
                Err(err) => {
                    warn!(
                        node_id = %self.service.node_id(),
                        service_instance_id = %self.service.service_instance_id(),
                        attempt,
                        error = %format_args!("{err:#}"),
                        "failed to unregister node from scheduler during shutdown"
                    );
                    sleep(Duration::from_millis(200 * attempt)).await;
                }
            }
        }

        Ok(())
    }

    fn build_scheduler_channel(scheduler_endpoint: &str) -> Result<Channel> {
        let raw_endpoint = scheduler_endpoint.to_string();
        let endpoint = Endpoint::from_shared(raw_endpoint.clone())
            .with_context(|| format!("invalid scheduler endpoint: {raw_endpoint}"))?
            .connect_timeout(GRPC_CONNECT_TIMEOUT);
        Ok(endpoint.connect_lazy())
    }

    async fn send_heartbeat(
        config: &ReporterConfig,
        service: &ObservabilityService,
        scheduler_channel: &Channel,
        cpu_config_json: Option<String>,
        p2p_endpoint: Option<&P2pEndpoint>,
        status_sync_token: &str,
    ) -> Result<(bool, String)> {
        let mut snapshot = service
            .node_snapshot()
            .await
            .context("failed to collect heartbeat snapshot")?;
        snapshot.machine_info.cpu_config_json = cpu_config_json;
        let node_id = snapshot.node_id.clone();
        let now_ms = chrono::Utc::now().timestamp_millis();
        let req = Self::build_heartbeat_request(snapshot, now_ms, p2p_endpoint, status_sync_token);

        let mut request = Request::new(req);
        request.set_timeout(GRPC_CALL_TIMEOUT);
        let response = SchedulerClient::new(scheduler_channel.clone())
            .heartbeat(request)
            .await
            .map_err(|s| {
                if s.code() == tonic::Code::InvalidArgument
                    && s.message().contains("node is not in scheduler node list")
                {
                    anyhow::Error::new(HeartbeatNodeNotConfigured)
                } else {
                    anyhow::Error::from(s).context("heartbeat rpc failed")
                }
            })?
            .into_inner();
        let scheduler::HeartbeatResponse {
            cpu_config_json: cluster_cpu_config_json,
            request_cpu_config,
            status_sync_token: returned_status_sync_token,
        } = response;

        if !cluster_cpu_config_json.is_empty() {
            service.store_cluster_cpu_config(cluster_cpu_config_json);
            info!("received cluster cpu config intersection from scheduler");
        }

        trace!(
            node_id = %node_id,
            scheduler_endpoint = %config.scheduler_endpoint,
            "observability heartbeat sent"
        );

        Ok((request_cpu_config, returned_status_sync_token))
    }

    async fn recv_sandbox_event_batch(
        rx: &mut broadcast::Receiver<SandboxLifecycleEvent>,
    ) -> Option<Vec<SandboxLifecycleEvent>> {
        let first = loop {
            match rx.recv().await {
                Ok(event) => break event,
                Err(broadcast::error::RecvError::Lagged(skipped)) => {
                    warn!(skipped, "observability sandbox event receiver lagged");
                }
                Err(broadcast::error::RecvError::Closed) => {
                    debug!("observability sandbox event channel closed");
                    return None;
                }
            }
        };

        let mut events = Vec::with_capacity(rx.len() + 1);
        events.push(first);
        loop {
            match rx.try_recv() {
                Ok(event) => events.push(event),
                Err(broadcast::error::TryRecvError::Empty) => break,
                Err(broadcast::error::TryRecvError::Lagged(skipped)) => {
                    warn!(skipped, "observability sandbox event receiver lagged");
                }
                Err(broadcast::error::TryRecvError::Closed) => {
                    debug!("observability sandbox event channel closed");
                    break;
                }
            }
        }

        Some(events)
    }

    async fn send_sandbox_events(
        config: &ReporterConfig,
        service: &ObservabilityService,
        scheduler_channel: &Channel,
        events: Vec<SandboxLifecycleEvent>,
    ) -> Result<()> {
        if events.is_empty() {
            return Ok(());
        }

        let event_count = events.len();
        let mut request = Request::new(Self::build_sandbox_event_request(service, events));
        request.set_timeout(GRPC_CALL_TIMEOUT);
        SchedulerClient::new(scheduler_channel.clone())
            .report_sandbox_event(request)
            .await
            .context("sandbox event batch report rpc failed")?;

        trace!(
            node_id = %service.node_id(),
            event_count,
            scheduler_endpoint = %config.scheduler_endpoint,
            "observability sandbox event batch sent"
        );

        Ok(())
    }

    fn build_heartbeat_request(
        snapshot: super::NodeSnapshot,
        now_ms: i64,
        p2p_endpoint: Option<&P2pEndpoint>,
        status_sync_token: &str,
    ) -> scheduler::HeartbeatRequest {
        scheduler::HeartbeatRequest {
            status_sync_token: status_sync_token.to_owned(),
            node_id: snapshot.node_id,
            cluster_id: snapshot.cluster_id.to_string(),
            service_instance_id: snapshot.service_instance_id,
            version: snapshot.version,
            commit: snapshot.commit,
            machine_info: Some(scheduler::MachineInfo {
                cpu_family: snapshot.machine_info.cpu_family,
                cpu_model: snapshot.machine_info.cpu_model,
                cpu_model_name: snapshot.machine_info.cpu_model_name,
                cpu_architecture: snapshot.machine_info.cpu_architecture,
                cpu_config_json: snapshot.machine_info.cpu_config_json.unwrap_or_default(),
            }),
            snapshot: Some(scheduler::NodeSnapshot {
                status: if snapshot.draining {
                    scheduler::NodeStatus::Lingering
                } else {
                    scheduler::NodeStatus::Ready
                }
                .into(),
                status_changed_at_unix_ms: snapshot.status_changed_at.timestamp_millis(),
                allocated_cpu: snapshot.metrics.allocated_cpu,
                allocated_memory_bytes: snapshot.metrics.allocated_memory_bytes,
                cpu_percent: snapshot.metrics.cpu_percent,
                cpu_count: snapshot.metrics.cpu_count,
                memory_used_bytes: snapshot.metrics.memory_used_bytes,
                memory_total_bytes: snapshot.metrics.memory_total_bytes,
                disks: snapshot
                    .metrics
                    .disks
                    .into_iter()
                    .map(|disk| scheduler::DiskMetric {
                        mount_point: disk.mount_point,
                        device: disk.device,
                        filesystem_type: disk.filesystem_type,
                        used_bytes: disk.used_bytes,
                        total_bytes: disk.total_bytes,
                    })
                    .collect(),
                sandbox_count: snapshot.sandbox_count,
                sandbox_starting_count: snapshot.sandbox_starting_count,
                create_successes: snapshot.create_successes,
                create_fails: snapshot.create_fails,
                reported_at_unix_ms: now_ms,
                paused_sandbox_count: snapshot.paused_sandbox_count,
                paused_allocated_cpu: snapshot.metrics.paused_allocated_cpu,
                paused_allocated_memory_bytes: snapshot.metrics.paused_allocated_memory_bytes,
            }),
            sandbox_ids: snapshot
                .sandbox_ids
                .into_iter()
                .map(|id| id.to_string())
                .collect(),
            p2p_endpoint: p2p_endpoint.map(|endpoint| scheduler::P2pEndpoint {
                backend: endpoint.backend.clone(),
                address: endpoint.address.clone(),
            }),
        }
    }

    fn build_sandbox_event_request(
        service: &ObservabilityService,
        events: Vec<SandboxLifecycleEvent>,
    ) -> scheduler::ReportSandboxEventRequest {
        scheduler::ReportSandboxEventRequest {
            node_id: service.node_id().to_string(),
            cluster_id: service.cluster_id().to_string(),
            service_instance_id: service.service_instance_id().to_string(),
            events: events
                .into_iter()
                .map(|event| scheduler::SandboxEvent {
                    sandbox_id: event.sandbox_id.to_string(),
                    event_type: Self::map_sandbox_event_type(event.event_type).into(),
                    requested_cpu: event.resources.cpu_count,
                    requested_memory_bytes: u64::from(event.resources.memory_mib) * 1024 * 1024,
                    requested_disk_bytes: u64::from(event.resources.disk_size_mib) * 1024 * 1024,
                })
                .collect(),
        }
    }

    fn map_sandbox_event_type(
        event_type: SandboxLifecycleEventType,
    ) -> scheduler::SandboxEventType {
        match event_type {
            SandboxLifecycleEventType::Create => scheduler::SandboxEventType::Create,
            SandboxLifecycleEventType::Delete => scheduler::SandboxEventType::Delete,
            SandboxLifecycleEventType::Pause => scheduler::SandboxEventType::Pause,
            SandboxLifecycleEventType::Resume => scheduler::SandboxEventType::Resume,
            SandboxLifecycleEventType::Fork => scheduler::SandboxEventType::Fork,
        }
    }

    async fn unregister_node(&self) -> Result<()> {
        let mut request = Request::new(scheduler::UnregisterNodeRequest {
            node_id: self.service.node_id().to_string(),
            service_instance_id: self.service.service_instance_id().to_string(),
        });
        request.set_timeout(GRPC_CALL_TIMEOUT);
        SchedulerClient::new(self.scheduler_channel.clone())
            .unregister_node(request)
            .await
            .context("unregister node rpc failed")?;
        Ok(())
    }
}

impl ReporterConfig {
    /// Returns (wait before retrying, backoff for the next failure).
    fn heartbeat_retry_delays(
        &self,
        err: &anyhow::Error,
        node_id: &str,
        ever_succeeded: bool,
        elapsed: Duration,
        backoff: Duration,
    ) -> (Duration, Duration) {
        if err.is::<HeartbeatNodeNotConfigured>() {
            // Discovery retries must not consume the normal backoff budget.
            if !ever_succeeded && elapsed < INITIAL_DISCOVERY_GRACE {
                debug!(
                    node_id,
                    scheduler_endpoint = %self.scheduler_endpoint,
                    retry_after_secs = DISCOVERY_RETRY_INTERVAL.as_secs(),
                    "waiting for scheduler to discover node"
                );
                return (DISCOVERY_RETRY_INTERVAL, backoff);
            }
            error!(
                node_id,
                scheduler_endpoint = %self.scheduler_endpoint,
                retry_after_secs = backoff.as_secs(),
                "scheduler rejected heartbeat: this node is not in the scheduler's \
                 configured node list — check scheduler discovery and AENV_NODE_ID"
            );
        } else {
            // Include the full error chain so transport failures retain their cause.
            warn!(
                error = %format_args!("{err:#}"),
                retry_after_secs = backoff.as_secs(),
                "observability heartbeat failed"
            );
        }

        let next_backoff = cmp::min(backoff.saturating_mul(2), MAX_REPORT_BACKOFF);
        (backoff, next_backoff)
    }

    fn resolve(
        config: &ObservabilitySchedulerReportConfig,
        cluster_config: &ClusterConfig,
    ) -> Option<Self> {
        if !config.enabled {
            return None;
        }

        let Some(scheduler_endpoint) = cluster_config
            .scheduler_endpoint
            .as_deref()
            .map(str::trim)
            .filter(|endpoint| !endpoint.is_empty())
            .map(ToOwned::to_owned)
        else {
            warn!(
                "observability scheduler reporter is enabled but cluster scheduler endpoint is not configured"
            );
            return None;
        };

        Some(ReporterConfig {
            scheduler_endpoint,
            interval: Duration::from_secs(config.interval_secs.max(1)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cfg::{ClusterConfig, ObservabilitySchedulerReportConfig};

    fn make_cluster_config(endpoint: Option<&str>) -> ClusterConfig {
        ClusterConfig {
            scheduler_endpoint: endpoint.map(|s| s.to_string()),
        }
    }

    #[tokio::test]
    async fn drain_transitions_wake_reporter_and_update_heartbeat() -> Result<()> {
        use crate::identity::NodeIdentity;
        use crate::orchestrator::{
            FileBackedSandboxPersister, InMemoryMetadataStore, Orchestrator,
        };
        use crate::sandbox::SandboxFactory;

        let tmp = tempfile::tempdir()?;
        let orchestrator = Orchestrator::new(
            InMemoryMetadataStore::new(),
            SandboxFactory::new(),
            FileBackedSandboxPersister::new_for_test(tmp.path().to_path_buf()),
        )
        .await?;
        let service = ObservabilityService::new(
            NodeIdentity::from_config(&Default::default()),
            orchestrator,
            None,
            Default::default(),
            None,
        )
        .await;
        let mut changes = service.subscribe_draining();
        for (draining, expected) in [
            (true, scheduler::NodeStatus::Lingering),
            (false, scheduler::NodeStatus::Ready),
        ] {
            service.set_draining(draining);
            assert!(changes.has_changed()?);
            let admission = *changes.borrow_and_update();
            assert_eq!(admission.draining, draining);
            service.set_draining(draining);
            assert!(!changes.has_changed()?);
            let snapshot = service.node_snapshot().await?;
            let request = ObservabilityReporter::build_heartbeat_request(snapshot, 1, None, "sync");
            assert_eq!(request.status_sync_token, "sync");
            let reported = request.snapshot.unwrap();
            assert_eq!(reported.status(), expected);
            assert_eq!(
                reported.status_changed_at_unix_ms,
                admission.changed_at.timestamp_millis()
            );
        }
        Ok(())
    }

    fn make_report_config(
        enabled: Option<bool>,
        interval_secs: Option<u64>,
    ) -> ObservabilitySchedulerReportConfig {
        ObservabilitySchedulerReportConfig {
            enabled: enabled.unwrap_or_default(),
            interval_secs: interval_secs.unwrap_or(5),
        }
    }

    #[test]
    fn test_resolve_returns_none_when_no_config() {
        let cfg = make_report_config(None, None);
        let cluster = make_cluster_config(None);
        let result = ReporterConfig::resolve(&cfg, &cluster);
        assert!(result.is_none());
    }

    #[test]
    fn test_resolve_returns_none_when_report_is_disabled() {
        let cluster = make_cluster_config(Some("http://scheduler:9090"));
        let cfg = make_report_config(Some(false), Some(10));
        let result = ReporterConfig::resolve(&cfg, &cluster);
        assert!(result.is_none());
    }

    #[test]
    fn test_resolve_returns_none_when_endpoint_is_blank() {
        let cluster = make_cluster_config(Some("   "));
        let cfg = make_report_config(Some(true), None);
        let result = ReporterConfig::resolve(&cfg, &cluster);
        assert!(result.is_none());
    }

    #[test]
    fn test_resolve_uses_config_values() {
        let cluster = make_cluster_config(Some("http://scheduler:9090"));
        let cfg = make_report_config(Some(true), Some(10));
        let result = ReporterConfig::resolve(&cfg, &cluster).unwrap();
        assert_eq!(result.scheduler_endpoint, "http://scheduler:9090");
        assert_eq!(result.interval, Duration::from_secs(10));
    }

    #[test]
    fn test_resolve_clamps_interval_to_minimum_one() {
        let cluster = make_cluster_config(Some("http://scheduler:9090"));
        let cfg = make_report_config(Some(true), Some(0));
        let result = ReporterConfig::resolve(&cfg, &cluster).unwrap();
        assert_eq!(result.interval, Duration::from_secs(1));
    }

    #[test]
    fn test_host_cpu_config_resends_only_when_requested() {
        let mut state = HostCpuConfigState::new(Some(r#"{"ht":true}"#.to_string()));
        assert_eq!(state.payload(), Some(r#"{"ht":true}"#));
        // A failed heartbeat never calls on_response, so the next attempt
        // keeps sending the initial configuration.
        assert_eq!(state.payload(), Some(r#"{"ht":true}"#));

        assert!(!state.on_response(false));
        assert_eq!(state.payload(), None);
        assert_eq!(state.payload(), None);

        assert!(!state.on_response(true));
        assert_eq!(state.payload(), Some(r#"{"ht":true}"#));
        assert!(!state.on_response(false));
        assert_eq!(state.payload(), None);
    }

    #[test]
    fn test_host_cpu_config_reports_missing_config_once() {
        let mut state = HostCpuConfigState::new(None);
        assert_eq!(state.payload(), None);
        assert!(state.on_response(true));
        assert!(!state.on_response(true));
        assert_eq!(state.payload(), None);
    }

    #[test]
    fn discovery_retries_quickly_until_grace_expires_then_backs_off() {
        let config = ReporterConfig {
            scheduler_endpoint: "http://scheduler:9090".into(),
            interval: Duration::from_secs(5),
        };
        let err = anyhow::Error::new(HeartbeatNodeNotConfigured);
        let mut backoff = config.interval;
        for (elapsed, expected_wait, expected_backoff) in [
            (0, 1, 5),
            (5, 1, 5),
            (29, 1, 5),
            (30, 5, 10),
            (35, 10, 20),
            (45, 20, 40),
            (65, 40, 60),
            (125, 60, 60),
        ] {
            let (wait, next_backoff) = config.heartbeat_retry_delays(
                &err,
                "node",
                false,
                Duration::from_secs(elapsed),
                backoff,
            );
            assert_eq!(wait, Duration::from_secs(expected_wait));
            assert_eq!(next_backoff, Duration::from_secs(expected_backoff));
            backoff = next_backoff;
        }
    }

    #[test]
    fn discovery_grace_excludes_registered_nodes_and_unrelated_errors() {
        let config = ReporterConfig {
            scheduler_endpoint: "http://scheduler:9090".into(),
            interval: Duration::from_secs(5),
        };
        for (err, ever_succeeded) in [
            (anyhow::Error::new(HeartbeatNodeNotConfigured), true),
            (anyhow::anyhow!("heartbeat rpc failed"), false),
        ] {
            let (wait, next_backoff) = config.heartbeat_retry_delays(
                &err,
                "node",
                ever_succeeded,
                Duration::from_secs(2),
                config.interval,
            );
            assert_eq!(wait, config.interval);
            assert_eq!(next_backoff, config.interval * 2);
        }
    }

    #[test]
    fn test_heartbeat_node_not_configured_is_detectable_via_anyhow() {
        let err = anyhow::Error::new(HeartbeatNodeNotConfigured);
        assert!(
            err.is::<HeartbeatNodeNotConfigured>(),
            "anyhow::Error::is should detect HeartbeatNodeNotConfigured"
        );
    }

    #[test]
    fn test_heartbeat_node_not_configured_displays_message() {
        let msg = HeartbeatNodeNotConfigured.to_string();
        assert!(
            msg.contains("node is not in"),
            "error message should be descriptive, got: {msg}"
        );
    }

    #[test]
    fn test_regular_anyhow_error_is_not_heartbeat_node_not_configured() {
        let err = anyhow::anyhow!("some transient network error");
        assert!(
            !err.is::<HeartbeatNodeNotConfigured>(),
            "generic errors must not be mistaken for HeartbeatNodeNotConfigured"
        );
    }
}

use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock};

use anyhow::Result;
use chrono::{DateTime, Utc};
use tokio::sync::{broadcast, watch};

use crate::orchestrator::{Orchestrator, SandboxLifecycleEvent};

use super::host::HostMetricsCollector;
use super::machine::detect_machine_info;
use super::{MachineInfo, NodeMetricsSnapshot, NodeSnapshot};
use crate::identity::NodeIdentity;

#[derive(Clone, Copy)]
pub(super) struct NodeAdmission {
    pub(super) draining: bool,
    pub(super) changed_at: DateTime<Utc>,
}

/// Projects node-level observability responses from precomputed inputs.
///
/// The service merges:
/// - orchestrator runtime metrics sampled on request via `metrics_snapshot()`
/// - static node identity and machine information
/// - host metrics sampled on request
/// - the list of running sandbox IDs sampled on request
///
/// Configuration can disable this service entirely at the server wiring layer.
#[derive(Clone)]
pub struct ObservabilityService {
    orchestrator: Arc<Orchestrator>,
    identity: NodeIdentity,
    admission: watch::Sender<NodeAdmission>,
    machine_info: MachineInfo,
    host_metrics: HostMetricsCollector,
    pending_cpu_config: Arc<Mutex<Option<String>>>,
    cluster_cpu_config: Arc<RwLock<Option<String>>>,
    p2p_endpoint: Option<crate::p2p::P2pEndpoint>,
}

impl ObservabilityService {
    pub async fn new(
        identity: NodeIdentity,
        orchestrator: Arc<Orchestrator>,
        cpu_template_helper: Option<PathBuf>,
        cluster_cpu_arc: Arc<RwLock<Option<String>>>,
        p2p_endpoint: Option<crate::p2p::P2pEndpoint>,
    ) -> Self {
        let machine_info = detect_machine_info();
        let host_metrics = HostMetricsCollector::new();
        let cpu_config_json = if let Some(p) = cpu_template_helper {
            super::machine::dump_cpu_config(p).await
        } else {
            None
        };
        Self {
            orchestrator,
            identity,
            admission: watch::Sender::new(NodeAdmission {
                draining: false,
                changed_at: Utc::now(),
            }),
            machine_info,
            host_metrics,
            pending_cpu_config: Arc::new(Mutex::new(cpu_config_json)),
            cluster_cpu_config: cluster_cpu_arc,
            p2p_endpoint,
        }
    }

    pub(crate) fn is_draining(&self) -> bool {
        self.admission.borrow().draining
    }

    pub(crate) fn set_draining(&self, draining: bool) {
        // Wake the heartbeat task only on transitions, including when a
        // previous heartbeat is still in flight.
        if self.admission.send_if_modified(|current| {
            if current.draining == draining {
                return false;
            }
            *current = NodeAdmission {
                draining,
                changed_at: Utc::now(),
            };
            true
        }) {
            tracing::info!(node_id = self.node_id(), draining, "node admission changed");
        }
    }

    pub(super) fn subscribe_draining(&self) -> watch::Receiver<NodeAdmission> {
        self.admission.subscribe()
    }

    pub fn take_cpu_config_json(&self) -> Option<String> {
        // Recover from poisoning: a stale value beats panicking the
        // heartbeat/admin path (matches snapshot/startup_pack.rs).
        self.pending_cpu_config
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take()
    }

    pub fn store_cluster_cpu_config(&self, config: String) {
        *self
            .cluster_cpu_config
            .write()
            .unwrap_or_else(|poison| poison.into_inner()) = Some(config);
    }

    pub fn subscribe_sandbox_events(&self) -> broadcast::Receiver<SandboxLifecycleEvent> {
        self.orchestrator.subscribe_sandbox_events()
    }

    /// Returns the latest node snapshot exposed by the admin/node APIs and heartbeat reporting.
    pub async fn node_snapshot(&self) -> Result<NodeSnapshot> {
        let runtime = self.orchestrator.metrics_snapshot().await?;
        let host = self.host_metrics.collect();

        // Admin consumers (e.g. a newly elected scheduler rebuilding state,
        // #341 R5) need the cluster CPU config this node last received;
        // detect_machine_info() leaves the field unset.
        let mut machine_info = self.machine_info.clone();
        machine_info.cpu_config_json = self
            .cluster_cpu_config
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone();

        let admission = *self.admission.borrow();
        Ok(NodeSnapshot {
            draining: admission.draining,
            status_changed_at: admission.changed_at,
            version: self.identity.version.clone(),
            commit: self.identity.commit.clone(),
            node_id: self.identity.id.clone(),
            service_instance_id: self.identity.service_instance_id.clone(),
            cluster_id: self.identity.cluster_id,
            machine_info,
            sandbox_count: runtime.running_sandbox_count,
            sandbox_ids: self.orchestrator.list_sandbox_ids().await?,
            metrics: NodeMetricsSnapshot {
                allocated_cpu: runtime.allocated_cpu,
                allocated_memory_bytes: runtime.allocated_memory_bytes,
                cpu_percent: host.cpu_percent,
                cpu_count: host.cpu_count,
                memory_used_bytes: host.memory_used_bytes,
                memory_total_bytes: host.memory_total_bytes,
                disks: host.disks,
                paused_allocated_cpu: runtime.paused_allocated_cpu,
                paused_allocated_memory_bytes: runtime.paused_allocated_memory_bytes,
            },
            create_successes: runtime.create_successes,
            create_fails: runtime.create_fails,
            sandbox_starting_count: runtime.starting_sandbox_count,
            paused_sandbox_count: runtime.paused_sandbox_count,
            p2p_endpoint: self.p2p_endpoint.clone(),
        })
    }

    pub fn node_id(&self) -> &str {
        &self.identity.id
    }

    pub fn cluster_id(&self) -> uuid::Uuid {
        self.identity.cluster_id
    }

    pub fn service_instance_id(&self) -> &str {
        &self.identity.service_instance_id
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestrator::{FileBackedSandboxPersister, InMemoryMetadataStore, Orchestrator};
    use crate::sandbox::SandboxFactory;
    use crate::virtualization::VirtualizationMode;

    // Issue ③ / R5 (#341 maintainer review): a real node's admin /nodes must
    // expose the cluster CPU config the node last received, so a newly
    // elected scheduler can rebuild the CPU intersection from a pull instead
    // of never recovering it. detect_machine_info() leaves the field null,
    // so this fails until node_snapshot sources it from cluster_cpu_config.
    #[tokio::test]
    async fn node_snapshot_exposes_cluster_cpu_config() {
        let tmp = tempfile::TempDir::new().expect("tempdir");
        let orchestrator = Orchestrator::new(
            InMemoryMetadataStore::new(),
            SandboxFactory::new(),
            FileBackedSandboxPersister::new(tmp.path().to_path_buf(), VirtualizationMode::Kvm),
        )
        .await
        .expect("in-memory orchestrator");

        let assigned = r#"{"ht":true}"#.to_string();
        let cluster_cpu_arc = Arc::new(RwLock::new(Some(assigned.clone())));
        let service = ObservabilityService::new(
            NodeIdentity::from_config(&Default::default()),
            orchestrator,
            None,
            cluster_cpu_arc,
            None,
        )
        .await;

        let snapshot = service.node_snapshot().await.expect("node snapshot");
        assert_eq!(
            snapshot.machine_info.cpu_config_json.as_deref(),
            Some(assigned.as_str()),
            "admin /nodes must expose the received cluster cpu config for scheduler rebuild"
        );
    }
}

use async_trait::async_trait;
use axum_extra::extract::CookieJar;
use headers::Host;
use http::Method;

use crate::observability::{
    DiskMetric, MachineInfo, NodeMetricsSnapshot, NodeSnapshot, ObservabilityService,
};
use crate::orchestrator::{SandboxListFilter, SandboxMetadata, SandboxState};
use agentenv_http_server::{apis::admin::*, models};

use super::error::ApiError;
use super::ApiImpl;

impl ApiImpl {
    fn local_node(
        &self,
        node_id: &str,
        cluster_id: Option<uuid::Uuid>,
    ) -> Result<&ObservabilityService, ApiError> {
        let node = self
            .observability
            .as_deref()
            .ok_or_else(|| ApiError::not_found("observability is disabled on this node"))?;
        if node_id != node.node_id() || cluster_id.is_some_and(|id| id != node.cluster_id()) {
            return Err(ApiError::not_found(format!("node {node_id} not found")));
        }
        Ok(node)
    }
}

impl From<SandboxMetadata> for models::NodeSandbox {
    fn from(sandbox: SandboxMetadata) -> Self {
        // Networking is node-local and the orchestrator has no migration holds.
        Self::new(
            sandbox.team_id.to_string(),
            sandbox.id.into(),
            "legacy".into(),
            !sandbox.volume_mounts.is_empty(),
        )
    }
}

impl From<MachineInfo> for models::MachineInfo {
    fn from(machine_info: MachineInfo) -> Self {
        let mut out = models::MachineInfo::new(
            machine_info.cpu_family,
            machine_info.cpu_model,
            machine_info.cpu_model_name,
            machine_info.cpu_architecture,
        );
        out.cpu_config_json = machine_info.cpu_config_json;
        out
    }
}

impl From<DiskMetric> for models::DiskMetrics {
    fn from(disk: DiskMetric) -> Self {
        models::DiskMetrics::new(
            disk.mount_point,
            disk.device,
            disk.filesystem_type,
            disk.used_bytes,
            disk.total_bytes,
        )
    }
}

impl From<NodeMetricsSnapshot> for models::NodeMetrics {
    fn from(metrics: NodeMetricsSnapshot) -> Self {
        models::NodeMetrics::new(
            metrics.allocated_cpu,
            metrics.cpu_percent,
            metrics.cpu_count,
            metrics.allocated_memory_bytes,
            metrics.memory_used_bytes,
            metrics.memory_total_bytes,
            metrics
                .disks
                .into_iter()
                .map(models::DiskMetrics::from)
                .collect(),
            metrics.paused_allocated_cpu,
            metrics.paused_allocated_memory_bytes,
        )
    }
}

fn node_status(draining: bool) -> models::NodeStatus {
    if draining {
        models::NodeStatus::NodeStatusDraining
    } else {
        models::NodeStatus::NodeStatusReady
    }
}

impl From<NodeSnapshot> for models::Node {
    fn from(node: NodeSnapshot) -> Self {
        let mut out = models::Node::new(
            node.version,
            node.commit,
            node.node_id,
            node.service_instance_id,
            node.cluster_id.to_string(),
            node.machine_info.into(),
            node_status(node.draining),
            node.sandbox_count,
            node.metrics.into(),
            node.create_successes,
            node.create_fails,
            node.sandbox_starting_count,
            node.paused_sandbox_count,
        );
        out.status_changed_at = Some(node.status_changed_at);
        out.p2p_endpoint = node
            .p2p_endpoint
            .map(|ep| models::P2pEndpoint::new(ep.backend, ep.address));
        out
    }
}

#[async_trait]
impl Admin<()> for ApiImpl {
    type Claims = super::Claims;

    async fn nodes_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        query_params: &models::NodesGetQueryParams,
    ) -> Result<NodesGetResponse, ()> {
        let Some(observability) = self.observability() else {
            // When observability is disabled, the collection endpoint exposes
            // no nodes rather than returning a partial or synthetic record.
            return Ok(NodesGetResponse::Status200_SuccessfullyReturnedAllNodes(
                vec![],
            ));
        };
        if query_params
            .cluster_id
            .is_some_and(|cluster_id| cluster_id != observability.cluster_id())
        {
            return Ok(NodesGetResponse::Status200_SuccessfullyReturnedAllNodes(
                vec![],
            ));
        }
        let node = match observability.node_snapshot().await {
            Ok(node) => node,
            Err(err) => {
                return Ok(NodesGetResponse::Status500_ServerError(
                    ApiError::internal(err.to_string()).into_model(),
                ));
            }
        };
        Ok(NodesGetResponse::Status200_SuccessfullyReturnedAllNodes(
            vec![models::Node::from(node)],
        ))
    }

    async fn nodes_node_id_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::NodesNodeIdGetPathParams,
        query_params: &models::NodesNodeIdGetQueryParams,
    ) -> Result<NodesNodeIdGetResponse, ()> {
        let observability = match self.local_node(&path_params.node_id, query_params.cluster_id) {
            Ok(node) => node,
            Err(err) => return Ok(NodesNodeIdGetResponse::Status404_NotFound(err.into_model())),
        };

        let node = match observability.node_snapshot().await {
            Ok(node) => node,
            Err(err) => {
                return Ok(NodesNodeIdGetResponse::Status500_ServerError(
                    ApiError::internal(err.to_string()).into_model(),
                ));
            }
        };

        let mut detail = models::NodeDetail::new(
            node.cluster_id.to_string(),
            node.version,
            node.commit,
            node.node_id,
            node.service_instance_id,
            node.machine_info.into(),
            node_status(node.draining),
            node.sandbox_count,
            node.metrics.into(),
            node.create_successes,
            node.create_fails,
            node.paused_sandbox_count,
        );
        detail.status_changed_at = Some(node.status_changed_at);
        Ok(NodesNodeIdGetResponse::Status200_SuccessfullyReturnedTheNode(detail))
    }

    async fn nodes_node_id_post(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::NodesNodeIdPostPathParams,
        body: &models::NodeStatusChange,
    ) -> Result<NodesNodeIdPostResponse, ()> {
        use NodesNodeIdPostResponse::*;

        let node = match self.local_node(&path_params.node_id, body.cluster_id) {
            Ok(node) => node,
            Err(err) => return Ok(Status404_NotFound(err.into_model())),
        };
        node.set_draining(match body.status {
            models::NodeTargetStatus::Draining => true,
            models::NodeTargetStatus::Ready => false,
        });
        Ok(Status204_TheNodeStatusWasChangedSuccessfully)
    }

    async fn nodes_node_id_sandboxes_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _claims: &Self::Claims,
        path_params: &models::NodesNodeIdSandboxesGetPathParams,
        query_params: &models::NodesNodeIdSandboxesGetQueryParams,
    ) -> Result<NodesNodeIdSandboxesGetResponse, ()> {
        use NodesNodeIdSandboxesGetResponse::*;

        let node = match self.local_node(&path_params.node_id, query_params.cluster_id) {
            Ok(node) => node,
            Err(err) => return Ok(Status404_NotFound(err.into_model())),
        };
        // This admin inventory spans the node, including sandboxes owned by other teams.
        let filter = SandboxListFilter {
            states: Some(vec![SandboxState::Running]),
            ..SandboxListFilter::matches_all()
        };
        let sandboxes = match self.orchestrator.list_sandboxes_filtered(filter).await {
            Ok(sandboxes) => sandboxes,
            Err(err) => {
                return Ok(Status500_ServerError(
                    ApiError::from(err).into_server_error_model(),
                ));
            }
        };
        Ok(Status200_SuccessfullyReturnedTheNode(
            models::NodeSandboxes::new(
                node.node_id().to_owned(),
                chrono::Utc::now(),
                sandboxes.into_iter().map(Into::into).collect(),
            ),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::impls::template::tests::{send_auth, test_api_without_template};
    use crate::identity::NodeIdentity;
    use crate::types::SandboxId;
    use http::StatusCode;
    use serde_json::json;

    async fn enable_node(api: &mut ApiImpl) -> uuid::Uuid {
        let identity = NodeIdentity::from_config(&crate::cfg::NodeIdentityConfig {
            node_id: Some("node-a".into()),
            ..Default::default()
        });
        let cluster_id = identity.cluster_id;
        api.observability = Some(std::sync::Arc::new(
            ObservabilityService::new(identity, api.orchestrator(), None, Default::default(), None)
                .await,
        ));
        cluster_id
    }

    #[tokio::test]
    async fn node_status_change_requires_auth_and_matching_identity() -> anyhow::Result<()> {
        let (_root, mut api) = test_api_without_template(Default::default()).await?;
        let path = "/nodes/node-a";
        let drain = json!({"status": "draining"});
        let (status, _) = send_auth(&api, Method::POST, path, Some(drain.clone()), true).await?;
        assert_eq!(status, StatusCode::NOT_FOUND);
        enable_node(&mut api).await;
        let (status, _) = send_auth(&api, Method::POST, path, Some(drain.clone()), false).await?;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let (status, _) = send_auth(&api, Method::POST, "/nodes/other", Some(drain), true).await?;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let wrong_cluster = json!({"status": "draining", "clusterID": uuid::Uuid::now_v7()});
        let (status, _) = send_auth(&api, Method::POST, path, Some(wrong_cluster), true).await?;
        assert_eq!(status, StatusCode::NOT_FOUND);
        for body in [
            json!({}),
            json!({"status":"unhealthy"}),
            json!({"status":"standby"}),
        ] {
            let (status, _) = send_auth(&api, Method::POST, path, Some(body), true).await?;
            assert!(status.is_client_error(), "{status}");
        }
        let (_, detail) = send_auth(&api, Method::GET, path, None, true).await?;
        assert_eq!(detail["status"], "ready");
        Ok(())
    }

    #[tokio::test]
    async fn draining_rejects_new_sandboxes_and_keeps_existing_ones() -> anyhow::Result<()> {
        let (_root, mut api) = test_api_without_template(Default::default()).await?;
        let cluster_id = enable_node(&mut api).await;
        let existing = SandboxId::new();
        api.orchestrator
            .set_metadata_state_for_test(existing, SandboxState::Running)
            .await?;
        let path = "/nodes/node-a";
        let (_, mut previous) = send_auth(&api, Method::GET, path, None, true).await?;
        for target in ["draining", "draining", "ready"] {
            let before = chrono::Utc::now();
            let body = json!({"status":target, "clusterID":cluster_id});
            let (status, _) = send_auth(&api, Method::POST, path, Some(body), true).await?;
            assert_eq!(status, StatusCode::NO_CONTENT);
            let (_, detail) = send_auth(&api, Method::GET, path, None, true).await?;
            let (_, list) = send_auth(&api, Method::GET, "/nodes", None, true).await?;
            assert_eq!(detail["status"], target);
            assert_eq!(list[0]["status"], target);
            assert_eq!(list[0]["statusChangedAt"], detail["statusChangedAt"]);
            let changed_at: chrono::DateTime<chrono::Utc> =
                serde_json::from_value(detail["statusChangedAt"].clone())?;
            if previous["status"] == target {
                assert_eq!(previous["statusChangedAt"], detail["statusChangedAt"]);
            } else {
                assert!(changed_at >= before && changed_at <= chrono::Utc::now());
            }
            previous = detail;
            let (_, sandboxes) =
                send_auth(&api, Method::GET, "/nodes/node-a/sandboxes", None, true).await?;
            assert_eq!(sandboxes["items"][0]["sandboxID"], json!(existing));
            let warm = json!({"templateID":"missing"});
            if target == "ready" {
                let (status, _) =
                    send_auth(&api, Method::POST, "/sandboxes", Some(warm), true).await?;
                assert_eq!(status, StatusCode::BAD_REQUEST);
                continue;
            }
            let fork = format!("/sandboxes/{existing}/fork");
            for (uri, body) in [
                ("/sandboxes", warm.clone()),
                ("/v2/sandboxes", warm),
                ("/sandboxes-cold", json!({"image":"ubuntu:24.04"})),
                (&fork, json!({"count":1})),
            ] {
                let (status, error) = send_auth(&api, Method::POST, uri, Some(body), true).await?;
                assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{uri}: {error}");
                assert_eq!(error["message"], "node is draining");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn node_sandboxes_lists_only_running_user_sandboxes() -> anyhow::Result<()> {
        let (_root, mut api) = test_api_without_template(Default::default()).await?;
        let path = "/nodes/node-a/sandboxes";
        let (status, _) = send_auth(&api, Method::GET, path, None, true).await?;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let cluster_id = enable_node(&mut api).await;
        let (status, _) = send_auth(&api, Method::GET, path, None, false).await?;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        for uri in [
            "/nodes/other/sandboxes".to_owned(),
            format!("{path}?clusterID={}", uuid::Uuid::now_v7()),
        ] {
            let (status, _) = send_auth(&api, Method::GET, &uri, None, true).await?;
            assert_eq!(status, StatusCode::NOT_FOUND);
        }

        let builder = SandboxId::new();
        let user = SandboxId::new();
        api.orchestrator
            .set_metadata_state_for_test(builder, SandboxState::Running)
            .await?;
        api.orchestrator
            .set_template_builder_for_test(&builder)
            .await?;
        api.orchestrator
            .set_metadata_state_for_test(user, SandboxState::Paused)
            .await?;
        let (status, body) = send_auth(&api, Method::GET, path, None, true).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["items"], json!([]));

        api.orchestrator
            .set_metadata_state_for_test(user, SandboxState::Running)
            .await?;
        let other = SandboxId::new();
        api.orchestrator
            .add_metadata_for_test(SandboxMetadata {
                id: other,
                team_id: agentenv_domain::TeamId::new(42)?,
                state: SandboxState::Running,
                volume_mounts: [("/data".into(), "vol-1".into())].into(),
                ..Default::default()
            })
            .await?;
        let uri = format!("{path}?clusterID={cluster_id}");
        let (status, body) = send_auth(&api, Method::GET, &uri, None, true).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["nodeID"], "node-a");
        chrono::DateTime::parse_from_rfc3339(body["observedAt"].as_str().unwrap())?;
        let items = body["items"].as_array().unwrap();
        assert_eq!(items.len(), 2);
        assert!(items.contains(&json!({
            "teamID": "1", "sandboxID": user, "networkMode": "legacy", "volumesAttached": false
        })));
        assert!(items.contains(&json!({
            "teamID": "42", "sandboxID": other, "networkMode": "legacy", "volumesAttached": true
        })));
        Ok(())
    }
}

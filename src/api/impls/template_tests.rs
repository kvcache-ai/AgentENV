use std::{sync::Arc, time::Duration};

use agentenv_domain::{
    BuildErrorReason, BuildJobTransition, BuildStatus, BuildTarget, Scope, DEFAULT_TEAM_ID,
};
use anyhow::{Context, Result};
use axum::body::{to_bytes, Body};
use http::{Method, Request, StatusCode};
use serde_json::{json, Value};
use tower::ServiceExt;

use crate::{
    api::{
        impls::buildkit::{
            builder_template_alias, router as buildkit_router, work_cache_name, BuildKind,
            BuildState, SessionState, MAX_TUNNEL_CONNECTIONS,
        },
        ApiImpl,
    },
    cfg::ConfigManager,
    image::PublishedImage,
    layer::{LayerRef, ManagedLayerRef},
    logging::LogLevel,
    repository::RepositoryError,
    snapshot::{
        mock::{test_metadata, test_snapshot_manager, write_mock_built_artifacts},
        SnapshotAlias, SnapshotConfig, SnapshotId, SnapshotManager, SnapshotRecord,
    },
    template::{
        logs::{read_build_logs, write_build_logs, BuildLogEntry},
        TemplateBuilder,
    },
    types::{ImageTag, SandboxId, SandboxResources},
    volume::{VolumeLimits, VolumeManager, VolumeMode, VolumeRecord, VolumeStatus},
};

pub(crate) const TEST_API_KEY: &str = "build-cleanup-test-api-key-0123456789";

pub(crate) async fn test_api_without_template(
    limits: VolumeLimits,
) -> Result<(tempfile::TempDir, ApiImpl)> {
    use crate::{
        api_key::ApiKey,
        cfg::AppConfig,
        image::ImageResolver,
        orchestrator::{FileBackedSandboxPersister, InMemoryMetadataStore, Orchestrator},
        sandbox::NodeSandboxFactory,
    };

    let root = tempfile::tempdir()?;
    let (_server, manager) = test_snapshot_manager(root.path()).await;
    let manager = Arc::new(manager.with_node_id("test-node"));
    let orchestrator = Orchestrator::new(
        InMemoryMetadataStore::new(),
        NodeSandboxFactory::new(),
        FileBackedSandboxPersister::new_for_test(root.path().join("sandboxes")),
    )
    .await?;
    let meta = manager.meta().clone();
    let volumes = Arc::new(VolumeManager::open_with_metadata_and_limits(
        root.path().join("volumes"),
        manager.repository(),
        meta.clone(),
        limits,
    ));
    let resolver = Arc::new(
        ImageResolver::new(&AppConfig::default()).with_repository(manager.repository(), meta),
    );
    let api = ApiImpl::new(
        orchestrator,
        manager,
        TemplateBuilder::new(),
        resolver,
        volumes,
        None,
        Vec::new(),
        ApiKey::new(TEST_API_KEY)?,
    );
    Ok((root, api))
}

pub(crate) async fn test_api(
    limits: VolumeLimits,
) -> Result<(tempfile::TempDir, ApiImpl, SnapshotRecord)> {
    let (root, api) = test_api_without_template(limits).await?;
    let (_, _, manifest) = write_mock_built_artifacts(&root.path().join("artifacts"))?;
    let record = api
        .snapshot_manager
        .publish(
            crate::types::DEFAULT_TEAM_ID,
            SnapshotId::generate(),
            Some(SnapshotAlias::parse("test-template")?),
            SnapshotConfig::mock(),
            manifest,
            None,
        )
        .await?;
    Ok((root, api, record))
}

async fn send(
    api: &ApiImpl,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> Result<(StatusCode, Value)> {
    send_auth(api, method, uri, body, true).await
}

async fn send_auth(
    api: &ApiImpl,
    method: Method,
    uri: &str,
    body: Option<Value>,
    authenticated: bool,
) -> Result<(StatusCode, Value)> {
    let (status, _, body) = send_with_headers(api, method, uri, body, authenticated).await?;
    Ok((status, body))
}

async fn send_with_headers(
    api: &ApiImpl,
    method: Method,
    uri: &str,
    body: Option<Value>,
    authenticated: bool,
) -> Result<(StatusCode, http::HeaderMap, Value)> {
    let mut req = Request::builder()
        .method(method)
        .uri(uri)
        .header("host", "localhost")
        .header("content-type", "application/json");
    if authenticated {
        req = req.header("x-api-key", TEST_API_KEY);
    }
    let response = crate::api::server::new(Arc::new(api.clone()))
        .oneshot(req.body(body.map_or_else(Body::empty, |b| Body::from(b.to_string())))?)
        .await?;
    let (parts, body) = response.into_parts();
    let bytes = to_bytes(body, 4 * 1024 * 1024).await?;
    Ok((
        parts.status,
        parts.headers,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    ))
}

async fn create_work_volume(api: &ApiImpl, build_id: &SnapshotId) -> Result<String> {
    let id = format!("vol_{}", uuid::Uuid::now_v7().simple());
    api.meta()
        .create_volume(
            VolumeRecord {
                id: id.clone(),
                team_id: DEFAULT_TEAM_ID,
                name: work_cache_name(build_id),
                mode: VolumeMode::Exclusive,
                size_mb: 1024,
                status: VolumeStatus::Ready,
                reserved_by_sandbox_id: Some(build_id.to_string()),
                backing_layers: Vec::new(),
                read_only_mounts: Vec::new(),
                filesystem: Default::default(),
                clean_detach_layers: None,
            },
            None,
            Vec::new(),
        )
        .await?;
    Ok(id)
}

async fn create_job(api: &ApiImpl, target: BuildTarget) -> Result<SnapshotId> {
    let id = SnapshotId::generate();
    api.meta()
        .create_build_job(DEFAULT_TEAM_ID, id.clone(), target)
        .await?;
    Ok(id)
}

async fn start_job(api: &ApiImpl, id: &SnapshotId, owner: Option<&str>) -> Result<()> {
    assert!(api
        .meta()
        .update_build_job(
            id.clone(),
            BuildJobTransition::Start {
                owner_node_id: owner.map(str::to_owned),
            },
        )
        .await?
        .is_some());
    Ok(())
}

#[tokio::test]
async fn template_list_tracks_same_name_retry_through_publication() -> Result<()> {
    async fn request(api: &ApiImpl) -> Result<SnapshotId> {
        let (status, body) = send(
            api,
            Method::POST,
            "/v3/templates",
            Some(json!({"name": "demo", "cpuCount": 3, "memoryMB": 768})),
        )
        .await?;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(body["templateID"], body["buildID"]);
        SnapshotId::parse(body["templateID"].as_str().unwrap())
    }

    let (root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let first = request(&api).await?;
    start_job(&api, &first, Some("test-node")).await?;
    api.meta()
        .update_build_job(
            first.clone(),
            BuildJobTransition::Fail {
                reason: BuildErrorReason {
                    message: "bad Dockerfile".into(),
                    step: None,
                },
            },
        )
        .await?;
    let alias = "/templates/aliases/demo";
    assert_eq!(
        send(&api, Method::GET, alias, None).await?.0,
        StatusCode::NOT_FOUND
    );

    let retry = request(&api).await?;
    assert_ne!(first, retry);
    let image = create_job(
        &api,
        BuildTarget::Image {
            name: "demo".into(),
            tags: vec!["latest".into()],
        },
    )
    .await?;
    start_job(&api, &image, Some("test-node")).await?;
    for status in ["waiting", "building"] {
        if status == "building" {
            start_job(&api, &retry, Some("remote-node")).await?;
        }
        assert_eq!(
            send(&api, Method::GET, alias, None).await?.0,
            StatusCode::NOT_FOUND
        );
        let (_, failed) = send(
            &api,
            Method::GET,
            &format!("/templates/{first}/builds/{first}/status"),
            None,
        )
        .await?;
        assert_eq!(failed["status"], "error");
        assert_eq!(failed["reason"]["message"], "bad Dockerfile");
        for path in ["/v2/templates", "/templates"] {
            let (code, rows) = send(&api, Method::GET, path, None).await?;
            assert_eq!(code, StatusCode::OK);
            let rows = rows.as_array().unwrap();
            assert_eq!(rows.len(), 2);
            for (id, expected) in [(&first, "error"), (&retry, status)] {
                let row = rows
                    .iter()
                    .find(|row| row["templateID"] == id.to_string())
                    .unwrap();
                assert_eq!(row["buildID"], id.to_string());
                assert_eq!(row["names"], json!(["admin/demo"]));
                assert_eq!(row["buildStatus"], expected);
                assert_eq!(row["cpuCount"], 3);
                assert_eq!(row["memoryMB"], 768);
            }
        }
    }

    // Publish while the job still says building. Even a later page must suppress it.
    let (_, _, manifest) = write_mock_built_artifacts(&root.path().join("retry"))?;
    api.snapshot_manager
        .publish(
            crate::types::DEFAULT_TEAM_ID,
            retry.clone(),
            Some(SnapshotAlias::parse("demo")?),
            SnapshotConfig::mock(),
            manifest,
            None,
        )
        .await?;
    assert_eq!(
        send(&api, Method::GET, alias, None).await?.1["templateID"],
        retry.to_string()
    );
    let (_, all) = send(&api, Method::GET, "/templates", None).await?;
    assert_eq!(all.as_array().unwrap().len(), 2);
    let mut uri = "/v2/templates?limit=1".to_owned();
    for (index, expected) in all.as_array().unwrap().iter().enumerate() {
        let (code, headers, page) = send_with_headers(&api, Method::GET, &uri, None, true).await?;
        assert_eq!(code, StatusCode::OK);
        assert_eq!(page, json!([expected]));
        if index == 0 {
            uri = format!(
                "/v2/templates?limit=1&nextToken={}",
                headers["x-next-token"].to_str()?
            );
        } else {
            assert!(!headers.contains_key("x-next-token"));
        }
    }
    let ready = all
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["templateID"] == retry.to_string())
        .unwrap();
    assert_eq!(ready["buildStatus"], "ready");
    assert_eq!(ready["buildID"], retry.to_string());
    Ok(())
}

#[tokio::test]
async fn template_list_keeps_unseen_build_when_it_publishes_between_pages() -> Result<()> {
    async fn request(api: &ApiImpl, name: &str) -> Result<SnapshotId> {
        let (status, body) = send(
            api,
            Method::POST,
            "/v3/templates",
            Some(json!({"name": name, "cpuCount": 3, "memoryMB": 768})),
        )
        .await?;
        assert_eq!(status, StatusCode::ACCEPTED);
        SnapshotId::parse(body["templateID"].as_str().unwrap())
    }

    let (root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let older = request(&api, "older").await?;
    start_job(&api, &older, Some("test-node")).await?;
    tokio::time::sleep(Duration::from_millis(5)).await;
    let newer = request(&api, "newer").await?;
    start_job(&api, &newer, Some("test-node")).await?;

    let (code, headers, page) =
        send_with_headers(&api, Method::GET, "/v2/templates?limit=1", None, true).await?;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(page[0]["templateID"], newer.to_string());
    assert_eq!(page[0]["buildStatus"], "building");
    let token = headers["x-next-token"].to_str()?;

    // The pending build on page two publishes before that page is requested.
    let (_, _, manifest) = write_mock_built_artifacts(&root.path().join("older"))?;
    api.snapshot_manager
        .publish(
            crate::types::DEFAULT_TEAM_ID,
            older.clone(),
            Some(SnapshotAlias::parse("older")?),
            SnapshotConfig::mock(),
            manifest,
            None,
        )
        .await?;

    let url = format!("/v2/templates?limit=1&nextToken={token}");
    let (code, headers, page) = send_with_headers(&api, Method::GET, &url, None, true).await?;
    assert_eq!(code, StatusCode::OK);
    let rows = page.as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["templateID"], older.to_string());
    assert_eq!(rows[0]["buildID"], older.to_string());
    assert_eq!(rows[0]["buildStatus"], "ready");
    assert!(!headers.contains_key("x-next-token"));

    let (_, all) = send(&api, Method::GET, "/templates", None).await?;
    let all = all.as_array().unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(all[0]["templateID"], newer.to_string());
    assert_eq!(all[1]["templateID"], older.to_string());
    assert_eq!(all[1]["buildStatus"], "ready");
    Ok(())
}

#[tokio::test]
async fn image_and_template_build_creation_alias_resolution_and_tombstone() -> Result<()> {
    let (root, api, _) = test_api(VolumeLimits::default()).await?;

    // 1. imageOnly builds validate inputs, default/deduplicate tags, and stay hidden from /templates/{id}.
    for (body, tags) in [
        (
            json!({"imageOnly": true, "name": "web:v1", "tags": ["latest", "v1"]}),
            json!(["v1", "latest"]),
        ),
        (json!({"imageOnly": true, "name": "web"}), json!(["latest"])),
    ] {
        let (st, created) = send(&api, Method::POST, "/v3/templates", Some(body)).await?;
        assert_eq!(st, StatusCode::ACCEPTED);
        assert_eq!(created["tags"], tags);
        assert_eq!(created["aliases"], json!([]));
        let id = created["buildID"].as_str().unwrap();
        assert_eq!(
            send(
                &api,
                Method::GET,
                &format!("/templates/{id}/builds/{id}/status"),
                None
            )
            .await?
            .1["status"],
            "waiting"
        );
        assert_eq!(
            send(&api, Method::GET, &format!("/templates/{id}"), None)
                .await?
                .0,
            StatusCode::NOT_FOUND
        );
    }
    for invalid in [
        json!({"imageOnly": true}),
        json!({"imageOnly": true, "name": "Web"}),
        json!({"imageOnly": true, "name": "web", "tags": ["v/1"]}),
        json!({"imageOnly": true, "name": "web", "cpuCount": 2}),
    ] {
        assert_eq!(
            send(&api, Method::POST, "/v3/templates", Some(invalid.clone()))
                .await?
                .0,
            StatusCode::BAD_REQUEST,
            "{invalid}"
        );
    }

    // 2. Concurrent same-alias template builds resolve at commit; active alias fast-fails new builds.
    let (_, b1) = send(
        &api,
        Method::POST,
        "/v3/templates",
        Some(json!({"name": "shared-alias"})),
    )
    .await?;
    let (_, b2) = send(
        &api,
        Method::POST,
        "/v3/templates",
        Some(json!({"name": "shared-alias"})),
    )
    .await?;
    let id1 = SnapshotId::parse(b1["buildID"].as_str().unwrap())?;
    let id2 = SnapshotId::parse(b2["buildID"].as_str().unwrap())?;
    assert_eq!(
        send(&api, Method::GET, "/templates/aliases/shared-alias", None)
            .await?
            .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        send(&api, Method::GET, &format!("/templates/{id1}"), None)
            .await?
            .1["builds"][0]["status"],
        "waiting"
    );

    start_job(&api, &id1, Some("test-node")).await?;
    start_job(&api, &id2, Some("test-node")).await?;
    let (_, _, manifest1) = write_mock_built_artifacts(&root.path().join("win"))?;
    api.snapshot_manager
        .publish(
            crate::types::DEFAULT_TEAM_ID,
            id1.clone(),
            Some(SnapshotAlias::parse("shared-alias")?),
            SnapshotConfig::mock(),
            manifest1,
            None,
        )
        .await?;
    assert_eq!(
        send(
            &api,
            Method::GET,
            &format!("/templates/{id1}/builds/{id1}/status"),
            None
        )
        .await?
        .1["status"],
        "ready"
    );
    let (_, _, manifest2) = write_mock_built_artifacts(&root.path().join("lose"))?;
    assert!(matches!(
        api.snapshot_manager
            .publish(
                crate::types::DEFAULT_TEAM_ID,
                id2,
                Some(SnapshotAlias::parse("shared-alias")?),
                SnapshotConfig::mock(),
                manifest2,
                None,
            )
            .await
            .unwrap_err(),
        RepositoryError::AliasConflict { .. }
    ));
    assert_eq!(
        send(
            &api,
            Method::POST,
            "/v3/templates",
            Some(json!({"name": "shared-alias"}))
        )
        .await?
        .0,
        StatusCode::BAD_REQUEST
    );

    // 3. Deleting a waiting template build removes the job cleanly without leaving a dead snapshot row.
    let (_, b3) = send(
        &api,
        Method::POST,
        "/v3/templates",
        Some(json!({"name": "deleted-waiting-tpl"})),
    )
    .await?;
    let id3 = SnapshotId::parse(b3["buildID"].as_str().unwrap())?;
    assert_eq!(
        send(&api, Method::DELETE, &format!("/templates/{id3}"), None)
            .await?
            .0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        send(
            &api,
            Method::GET,
            &format!("/templates/{id3}/builds/{id3}/status"),
            None,
        )
        .await?
        .0,
        StatusCode::NOT_FOUND
    );
    assert!(api
        .meta()
        .get_snapshot_by_id(id3.to_string())
        .await?
        .is_none());
    Ok(())
}

#[tokio::test]
async fn builder_allocation_guards_and_concurrency_cap() -> Result<()> {
    // 1. Cache size exceeding volume limit fails before touching SQL or orchestrator, including uppercase UUIDs.
    let (_small_root, small_api, _) = test_api(VolumeLimits {
        max_size_mb: 1024,
        ..VolumeLimits::default()
    })
    .await?;
    let upper_raw = SnapshotId::generate();
    let upper_id = upper_raw.to_string().to_uppercase();
    assert_eq!(
        send(
            &small_api,
            Method::PUT,
            &format!("/templates/{upper_id}/builds/{upper_id}/builder"),
            Some(json!({})),
        )
        .await?
        .0,
        StatusCode::BAD_REQUEST
    );
    assert!(!small_api.builds.contains(&upper_raw));

    // 2. Waiting requirement, imageOnly startup override rejection, and node concurrency saturation.
    let (_root, api, record) = test_api(VolumeLimits::default()).await?;
    let waiting_img = create_job(
        &api,
        BuildTarget::Image {
            name: "web".into(),
            tags: vec!["v1".into()],
        },
    )
    .await?;
    let started_tpl = create_job(
        &api,
        BuildTarget::Template {
            alias: None,
            resources: SandboxResources::default(),
        },
    )
    .await?;
    start_job(&api, &started_tpl, Some("other-node")).await?;

    for (id, body, expected) in [
        (SnapshotId::generate(), json!({}), StatusCode::NOT_FOUND),
        (record.id.clone(), json!({}), StatusCode::CONFLICT),
        (started_tpl.clone(), json!({}), StatusCode::CONFLICT),
        (
            waiting_img.clone(),
            json!({"startCmd": "serve"}),
            StatusCode::BAD_REQUEST,
        ),
        (
            waiting_img.clone(),
            json!({"readyCmd": "true"}),
            StatusCode::BAD_REQUEST,
        ),
    ] {
        assert_eq!(
            send(
                &api,
                Method::PUT,
                &format!("/templates/{id}/builds/{id}/builder"),
                Some(body)
            )
            .await?
            .0,
            expected
        );
    }
    assert!(!api.builds.contains(&waiting_img));
    assert!(!api.builds.contains(&started_tpl));

    let waiting_tpl = create_job(
        &api,
        BuildTarget::Template {
            alias: None,
            resources: SandboxResources::default(),
        },
    )
    .await?;
    let limit = ConfigManager::global_config()
        .template_build
        .max_concurrent_builds;
    let mut active = Vec::new();
    for _ in 0..limit {
        let id = create_job(
            &api,
            BuildTarget::Template {
                alias: None,
                resources: SandboxResources::default(),
            },
        )
        .await?;
        api.builds
            .reserve(id.clone(), BuildKind::Buildkit, DEFAULT_TEAM_ID)
            .unwrap();
        active.push(id);
    }
    assert_eq!(
        send(
            &api,
            Method::PUT,
            &format!("/templates/{waiting_tpl}/builds/{waiting_tpl}/builder"),
            Some(json!({})),
        )
        .await?
        .0,
        StatusCode::TOO_MANY_REQUESTS
    );
    assert_eq!(
        send(
            &api,
            Method::PUT,
            &format!("/templates/{0}/builds/{0}/builder", active[0]),
            Some(json!({})),
        )
        .await?
        .0,
        StatusCode::CONFLICT
    );
    assert_eq!(
        api.meta()
            .get_build_job_by_id(waiting_tpl)
            .await?
            .unwrap()
            .status,
        BuildStatus::Waiting
    );
    Ok(())
}

#[tokio::test]
async fn build_status_projection_active_delete_protection_and_route_disambiguation() -> Result<()> {
    let (root, api, record) = test_api(VolumeLimits::default()).await?;

    // 1. Active local session blocks DELETE by ID and alias; cross-node SQL `building` also returns 409.
    api.builds
        .reserve(record.id.clone(), BuildKind::Buildkit, DEFAULT_TEAM_ID)
        .unwrap();
    for reference in [
        record.id.to_string(),
        record.alias.as_ref().unwrap().to_string(),
    ] {
        assert_eq!(
            send(
                &api,
                Method::DELETE,
                &format!("/templates/{reference}"),
                None
            )
            .await?
            .0,
            StatusCode::CONFLICT
        );
    }
    api.builds.remove(&record.id);

    let remote_build = create_job(
        &api,
        BuildTarget::Template {
            alias: None,
            resources: SandboxResources::default(),
        },
    )
    .await?;
    start_job(&api, &remote_build, Some("node-b")).await?;
    assert_eq!(
        send(
            &api,
            Method::DELETE,
            &format!("/templates/{remote_build}"),
            None
        )
        .await?
        .0,
        StatusCode::CONFLICT
    );

    // 2. Steps builds reject DELETE .../builder with 404 instead of masquerading as BuildKit.
    let steps_id = create_job(
        &api,
        BuildTarget::Template {
            alias: None,
            resources: SandboxResources::default(),
        },
    )
    .await?;
    api.builds
        .reserve(steps_id.clone(), BuildKind::Steps, DEFAULT_TEAM_ID)
        .unwrap();
    assert_eq!(
        send(
            &api,
            Method::DELETE,
            &format!("/templates/{steps_id}/builds/{steps_id}/builder"),
            None,
        )
        .await?
        .0,
        StatusCode::NOT_FOUND
    );
    api.builds.remove(&steps_id);

    // 3. Image build Publishing masks Ready and blocks DELETE; Finished(None) exposes Ready + allows immediate DELETE
    // while retaining the published image and tags.
    let data = b"published-image-layer";
    let digest = api
        .meta()
        .put_image(
            DEFAULT_TEAM_ID,
            PublishedImage::new(
                "amd64".into(),
                vec![LayerRef::Managed(ManagedLayerRef {
                    digest: crate::digest::sha256_digest(data),
                    size: data.len() as u64,
                    uuid: None,
                })],
                json!({}),
            ),
            Vec::new(),
        )
        .await?;
    api.meta()
        .put_image_tag(
            DEFAULT_TEAM_ID,
            ImageTag::parse("web:v1")?,
            digest.clone(),
            None,
        )
        .await?;
    let img_id = create_job(
        &api,
        BuildTarget::Image {
            name: "web".into(),
            tags: vec!["v1".into()],
        },
    )
    .await?;
    start_job(&api, &img_id, Some("test-node")).await?;
    api.meta()
        .update_build_job(
            img_id.clone(),
            BuildJobTransition::Finish {
                image_digest: Some(digest.clone()),
            },
        )
        .await?;

    let session = api
        .builds
        .reserve(img_id.clone(), BuildKind::Buildkit, DEFAULT_TEAM_ID)
        .unwrap();
    session.state.send_replace(SessionState::Publishing);
    let status_uri = format!("/templates/{img_id}/builds/{img_id}/status");
    let (_, masked) = send(&api, Method::GET, &status_uri, None).await?;
    assert_eq!(masked["status"], "building");
    assert!(masked.get("imageDigest").is_none());
    assert_eq!(
        send(&api, Method::DELETE, &format!("/templates/{img_id}"), None)
            .await?
            .0,
        StatusCode::CONFLICT
    );

    session.state.send_replace(SessionState::Finished(None));
    let (_, ready) = send(&api, Method::GET, &status_uri, None).await?;
    assert_eq!(ready["status"], "ready");
    assert_eq!(ready["imageDigest"], digest);
    assert_eq!(
        send(&api, Method::DELETE, &format!("/templates/{img_id}"), None)
            .await?
            .0,
        StatusCode::NO_CONTENT
    );
    api.builds.remove(&img_id);
    assert!(api
        .meta()
        .get_image(DEFAULT_TEAM_ID, digest)
        .await?
        .is_some());

    // 4. Template aliased "builds" resolves on /templates/builds, and repeated DELETE is idempotent & cleans logs.
    let (_, _, builds_manifest) = write_mock_built_artifacts(&root.path().join("builds-tpl"))?;
    let builds_tpl = api
        .snapshot_manager
        .publish(
            crate::types::DEFAULT_TEAM_ID,
            SnapshotId::generate(),
            Some(SnapshotAlias::parse("builds")?),
            SnapshotConfig::mock(),
            builds_manifest,
            None,
        )
        .await?;
    write_build_logs(
        api.snapshot_manager.repository().as_ref(),
        &builds_tpl.id,
        vec![BuildLogEntry {
            timestamp: chrono::Utc::now(),
            level: LogLevel::Info,
            message: "log".into(),
            step: None,
        }],
    )
    .await?;
    assert_eq!(
        send(&api, Method::GET, "/templates/builds", None).await?.0,
        StatusCode::OK
    );
    assert_eq!(
        send(&api, Method::DELETE, "/templates/builds", None)
            .await?
            .0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        send(
            &api,
            Method::DELETE,
            &format!("/templates/{}", builds_tpl.id),
            None
        )
        .await?
        .0,
        StatusCode::NO_CONTENT
    );
    assert!(
        read_build_logs(api.snapshot_manager.repository().as_ref(), &builds_tpl.id)
            .await?
            .is_empty()
    );
    Ok(())
}

#[tokio::test]
async fn supervision_cleanup_retries_and_sql_restart_recovery() -> Result<()> {
    use agentenv_metadata::{transport, DatabaseConfig, MetaServer};

    fn bind_reusable(addr: std::net::SocketAddr) -> std::io::Result<tokio::net::TcpListener> {
        let socket = tokio::net::TcpSocket::new_v4()?;
        socket.set_reuseaddr(true)?;
        socket.bind(addr)?;
        socket.listen(128)
    }

    let (root, mut api, _) = test_api(VolumeLimits::default()).await?;

    // 1. Worker panic persists final logs, marks SQL error, and releases work volume + scheduler binding.
    let panic_id = create_job(
        &api,
        BuildTarget::Image {
            name: "web".into(),
            tags: vec!["v1".into()],
        },
    )
    .await?;
    start_job(&api, &panic_id, Some("test-node")).await?;
    let panic_vol = create_work_volume(&api, &panic_id).await?;
    let panic_session = api
        .builds
        .reserve(panic_id.clone(), BuildKind::Buildkit, DEFAULT_TEAM_ID)
        .unwrap();
    api.orchestrator
        .register_template_build(SandboxId::parse_str(&panic_id.to_string())?)
        .await;
    let logs = api
        .builds
        .logs
        .start(panic_id.clone(), api.snapshot_manager.repository());
    logs.logger.log(LogLevel::Info, None, "before panic");
    api.supervise_build(&panic_id, &panic_session, logs, async {
        panic!("injected worker panic");
    })
    .await;
    let panic_job = api
        .meta()
        .get_build_job_by_id(panic_id.clone())
        .await?
        .unwrap();
    assert_eq!(panic_job.status, BuildStatus::Error);
    assert_eq!(
        panic_job.error_reason.unwrap().message,
        "build worker panicked"
    );
    assert!(api.meta().get_volume_by_id(panic_vol).await?.is_none());
    assert!(api.orchestrator.list_sandbox_ids().await?.is_empty());
    assert_eq!(
        read_build_logs(api.snapshot_manager.repository().as_ref(), &panic_id)
            .await?
            .len(),
        1
    );

    // 2. Real transient metadata outage during finalization retains the session slot,
    // preserves the original failure reason in memory, and cleans up on reconnect.
    let db = DatabaseConfig::Sqlite {
        path: root.path().join("retry-meta.sqlite3"),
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
    let tcp_meta = transport::connect(&addr.to_string(), "metadata-test-token").await?;
    let (_, resolver) =
        crate::snapshot::mock::test_posix_storage(root.path(), root.path().join("retry-local"))?;
    api.snapshot_manager = Arc::new(
        SnapshotManager::from_parts(
            tcp_meta.clone(),
            api.snapshot_manager.repository(),
            resolver,
            None,
        )
        .with_node_id("test-node"),
    );
    api.volume_manager = Arc::new(VolumeManager::open_with_metadata(
        root.path().join("retry-volumes"),
        api.snapshot_manager.repository(),
        tcp_meta,
    ));

    let retry_id = create_job(
        &api,
        BuildTarget::Template {
            alias: None,
            resources: SandboxResources::default(),
        },
    )
    .await?;
    start_job(&api, &retry_id, Some("test-node")).await?;
    let retry_vol = create_work_volume(&api, &retry_id).await?;
    let retry_session = api
        .builds
        .reserve(retry_id.clone(), BuildKind::Buildkit, DEFAULT_TEAM_ID)
        .unwrap();

    server1.close().await;
    let _ = stop_tx1.send(());
    let _ = rpc1.await;

    api.finish_build(
        &retry_id,
        &retry_session,
        Some(BuildErrorReason::new("original build failure")),
    )
    .await;
    assert!(api.builds.contains(&retry_id));
    assert_eq!(
        send(
            &api,
            Method::DELETE,
            &format!("/templates/{retry_id}/builds/{retry_id}/builder"),
            None,
        )
        .await?
        .0,
        StatusCode::INTERNAL_SERVER_ERROR
    );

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

    api.recover_builds().await?;
    assert!(!api.builds.contains(&retry_id));
    assert!(api.meta().get_volume_by_id(retry_vol).await?.is_none());
    assert_eq!(
        api.meta()
            .get_build_job_by_id(retry_id)
            .await?
            .unwrap()
            .error_reason
            .unwrap()
            .message,
        "original build failure"
    );

    // 3. Simulated server restart (fresh BuildState) recovers this node's SQL `building` jobs
    // while skipping active local builds and jobs owned by other nodes.
    let interrupted_bk = create_job(
        &api,
        BuildTarget::Image {
            name: "web".into(),
            tags: vec!["v2".into()],
        },
    )
    .await?;
    start_job(&api, &interrupted_bk, Some("test-node")).await?;
    let interrupted_vol = create_work_volume(&api, &interrupted_bk).await?;

    let interrupted_steps = create_job(
        &api,
        BuildTarget::Template {
            alias: None,
            resources: SandboxResources::default(),
        },
    )
    .await?;
    start_job(&api, &interrupted_steps, Some("test-node")).await?;

    let remote_running = create_job(
        &api,
        BuildTarget::Template {
            alias: None,
            resources: SandboxResources::default(),
        },
    )
    .await?;
    start_job(&api, &remote_running, Some("other-node")).await?;

    api.builds = Arc::new(BuildState::default());
    let live_id = create_job(
        &api,
        BuildTarget::Template {
            alias: None,
            resources: SandboxResources::default(),
        },
    )
    .await?;
    start_job(&api, &live_id, Some("test-node")).await?;
    api.builds
        .reserve(live_id.clone(), BuildKind::Buildkit, DEFAULT_TEAM_ID)
        .unwrap();

    api.recover_builds().await?;

    for id in [&interrupted_bk, &interrupted_steps] {
        let job = api.meta().get_build_job_by_id(id.clone()).await?.unwrap();
        assert_eq!(job.status, BuildStatus::Error);
        assert_eq!(
            job.error_reason.unwrap().message,
            "build interrupted by server restart"
        );
    }
    assert!(api
        .meta()
        .get_volume_by_id(interrupted_vol)
        .await?
        .is_none());
    assert_eq!(
        api.meta()
            .get_build_job_by_id(remote_running)
            .await?
            .unwrap()
            .status,
        BuildStatus::Building
    );
    assert_eq!(
        api.meta()
            .get_build_job_by_id(live_id)
            .await?
            .unwrap()
            .status,
        BuildStatus::Building
    );
    let _ = stop_tx2.send(());
    let _ = rpc2.await;
    server2.close().await;
    Ok(())
}

#[tokio::test]
async fn builder_template_respects_delete_and_releases_pin_for_gc() -> Result<()> {
    use crate::{
        api_key::ApiKey,
        cfg::{AppConfig, PosixFsBackendConfig, SnapshotRepositoryBackendKind},
        image::ImageResolver,
        orchestrator::{FileBackedSandboxPersister, InMemoryMetadataStore, Orchestrator},
        sandbox::NodeSandboxFactory,
    };

    let root = tempfile::tempdir()?;
    let mut cfg = ConfigManager::global_config().clone();
    cfg.snapshot.repository_backend = SnapshotRepositoryBackendKind::PosixFs;
    cfg.snapshot.local_root = root.path().join("local");
    cfg.backend.posix_fs = Some(PosixFsBackendConfig {
        snapshot_store: root.path().to_path_buf(),
    });
    let repository = crate::repository::open_from_config(&cfg)?;
    let (server, meta) = test_metadata(root.path(), Arc::clone(&repository)).await;
    let manager =
        Arc::new(SnapshotManager::with_metadata(&cfg, "node-a".into(), meta.clone(), None).await?);
    let orchestrator = Orchestrator::new(
        InMemoryMetadataStore::new(),
        NodeSandboxFactory::new(),
        FileBackedSandboxPersister::new_for_test(root.path().join("sandboxes")),
    )
    .await?;
    let volumes = Arc::new(VolumeManager::open_with_metadata(
        root.path().join("volumes"),
        Arc::clone(&repository),
        meta.clone(),
    ));
    let api = ApiImpl::new(
        orchestrator,
        Arc::clone(&manager),
        TemplateBuilder::new(),
        Arc::new(ImageResolver::new(&AppConfig::default()).with_repository(repository, meta)),
        volumes,
        None,
        Vec::new(),
        ApiKey::new(TEST_API_KEY)?,
    );

    // The builder is an internal template: published without an alias and
    // then marked internal under the builder alias.
    let alias = builder_template_alias()?;
    let (_, _, manifest_a) = write_mock_built_artifacts(&root.path().join("a"))?;
    let snap_a = manager
        .publish(
            crate::types::DEFAULT_TEAM_ID,
            SnapshotId::generate(),
            None,
            SnapshotConfig::mock(),
            manifest_a,
            None,
        )
        .await?;
    assert!(
        api.meta()
            .set_snapshot_internal(DEFAULT_TEAM_ID, snap_a.id.clone(), alias.clone())
            .await?
    );

    let handle_a = api.builder_template().await?;
    assert_eq!(handle_a.id, snap_a.id);
    // It never resolves for a team, not even for the team that owns it.
    for reference in [alias.clone(), snap_a.id.to_string()] {
        assert!(manager
            .get_metadata(Scope::DEFAULT_TEAM, &reference)
            .await?
            .is_none());
    }

    assert!(api.delete_internal_template(&alias).await.unwrap());
    assert_eq!(server.collect_garbage(64).await?.reaped_snapshots, 0);

    let (_, _, manifest_b) = write_mock_built_artifacts(&root.path().join("b"))?;
    let snap_b = manager
        .publish(
            crate::types::DEFAULT_TEAM_ID,
            SnapshotId::generate(),
            None,
            SnapshotConfig::mock(),
            manifest_b,
            None,
        )
        .await?;
    assert!(
        api.meta()
            .set_snapshot_internal(DEFAULT_TEAM_ID, snap_b.id.clone(), alias)
            .await?
    );
    let handle_b = api.builder_template().await?;
    assert_eq!(handle_b.id, snap_b.id);

    drop(handle_a);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while server.collect_garbage(64).await?.reaped_snapshots == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "retired builder remained pinned"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    drop(handle_b);
    server.close().await;
    Ok(())
}

#[tokio::test]
async fn build_logs_http_pagination_filtering_validation_and_failed_step() -> Result<()> {
    let (_root, mut api, _) = test_api(VolumeLimits::default()).await?;
    let id = create_job(
        &api,
        BuildTarget::Template {
            alias: None,
            resources: SandboxResources::default(),
        },
    )
    .await?;
    let session = api
        .builds
        .logs
        .start(id.clone(), api.snapshot_manager.repository());
    for n in 0..210 {
        session.logger.log(
            if n % 2 == 0 {
                LogLevel::Info
            } else {
                LogLevel::Warn
            },
            Some("2"),
            format!("line {n}"),
        );
    }
    let path = format!("/templates/{id}/builds/{id}");
    assert_eq!(
        send(
            &api,
            Method::GET,
            &format!("{path}/status?logsOffset=1&limit=1&level=warn"),
            None
        )
        .await?
        .1["logEntries"][0]["message"],
        "line 3"
    );
    assert_eq!(
        send(
            &api,
            Method::GET,
            &format!("{path}/logs?direction=backward&limit=2&level=warn"),
            None
        )
        .await?
        .1["logs"][0]["message"],
        "line 209"
    );
    assert_eq!(
        send(&api, Method::GET, &format!("{path}/logs?limit=0"), None)
            .await?
            .1,
        json!({"logs": []})
    );

    // Source selection & persistent fallback on another node after flush.
    let mut persisted = api.builds.logs.temporary(&id).unwrap();
    persisted[0].message = "persisted".into();
    write_build_logs(api.snapshot_manager.repository().as_ref(), &id, persisted).await?;
    assert_eq!(
        send(
            &api,
            Method::GET,
            &format!("{path}/logs?source=persistent"),
            None
        )
        .await?
        .1["logs"][0]["message"],
        "persisted"
    );
    assert_eq!(
        send(
            &api,
            Method::GET,
            &format!("{path}/logs?source=temporary"),
            None
        )
        .await?
        .1["logs"][0]["message"],
        "line 0"
    );
    session.logger.log(LogLevel::Error, Some("1"), "other step");
    session.finish().await?;

    api.meta()
        .update_build_job(
            id.clone(),
            BuildJobTransition::Fail {
                reason: BuildErrorReason {
                    message: "failed".into(),
                    step: Some("2".into()),
                },
            },
        )
        .await?;
    api.builds = Arc::new(BuildState::default());
    assert_eq!(
        send(
            &api,
            Method::GET,
            &format!("{path}/logs?source=temporary"),
            None
        )
        .await?
        .1,
        json!({"logs": []})
    );
    let (_, failed_info) = send(&api, Method::GET, &format!("{path}/status?limit=0"), None).await?;
    assert_eq!(failed_info["logEntries"], json!([]));
    assert_eq!(failed_info["reason"]["logEntries"][0]["message"], "line 1");

    // Auth and query validation.
    assert_eq!(
        send_auth(&api, Method::GET, &format!("{path}/logs"), None, false)
            .await?
            .0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        send(
            &api,
            Method::GET,
            &format!("/templates/other/builds/{id}/logs"),
            None
        )
        .await?
        .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        send(&api, Method::GET, "/templates/bad/builds/bad/status", None)
            .await?
            .0,
        StatusCode::BAD_REQUEST
    );
    for bad_query in ["logs?cursor=-1", "logs?limit=101", "status?limit=101"] {
        assert_eq!(
            send(&api, Method::GET, &format!("{path}/{bad_query}"), None)
                .await?
                .0,
            StatusCode::BAD_REQUEST,
            "{bad_query}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn builder_websocket_tunnel_cap_drain_and_close() -> Result<()> {
    use futures::{SinkExt, StreamExt};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    use tokio_tungstenite::{
        connect_async,
        tungstenite::{client::IntoClientRequest, Error, Message as ClientMessage},
    };

    let (_root, api, record) = test_api(VolumeLimits::default()).await?;
    let other_key = crate::api::impls::tenancy_tests::team_key(&api, "alpha").await?;
    let dead_worker = TcpListener::bind("127.0.0.1:0").await?;
    let address = dead_worker.local_addr()?;
    drop(dead_worker);

    let session = api
        .builds
        .reserve(record.id.clone(), BuildKind::Buildkit, DEFAULT_TEAM_ID)
        .unwrap();
    assert!(session.ready(address));

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!(
        "ws://{}/templates/{1}/builds/{1}/builder",
        listener.local_addr()?,
        record.id
    );
    let request = |key: &str| {
        let mut req = url.as_str().into_client_request().unwrap();
        let key = key.parse().unwrap();
        req.headers_mut().insert("x-api-key", key);
        req
    };
    let app = buildkit_router(Arc::new(api));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let result = tokio::time::timeout(Duration::from_secs(10), async {
        let Error::Http(resp) = connect_async(request(&other_key)).await.unwrap_err() else {
            panic!("expected HTTP error");
        };
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        // Failed upstream connects return their connection permits.
        for _ in 0..MAX_TUNNEL_CONNECTIONS + 1 {
            let Error::Http(resp) = connect_async(request(TEST_API_KEY)).await.unwrap_err() else {
                panic!("expected HTTP error");
            };
            assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
        }

        let worker = TcpListener::bind(address).await?;
        let mut sockets = Vec::new();
        let mut streams = Vec::new();
        for _ in 0..MAX_TUNNEL_CONNECTIONS {
            sockets.push(connect_async(request(TEST_API_KEY)).await?.0);
            streams.push(worker.accept().await?.0);
        }
        let Error::Http(resp) = connect_async(request(TEST_API_KEY)).await.unwrap_err() else {
            panic!("expected 429 saturation");
        };
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);

        // Publishing still lets final Solve bytes drain over open tunnels, then Finished closes them
        // even while worker TCP sockets remain open.
        sockets[0]
            .send(ClientMessage::Binary(b"solve".as_slice().into()))
            .await?;
        let mut buf = [0u8; 5];
        streams[0].read_exact(&mut buf).await?;
        assert_eq!(&buf, b"solve");

        session.state.send_replace(SessionState::Publishing);
        streams[0].write_all(b"done").await?;
        loop {
            match sockets[0].next().await.context("closed during publish")?? {
                ClientMessage::Ping(_) => continue,
                ClientMessage::Binary(bytes) => {
                    assert_eq!(bytes.as_ref(), b"done");
                    break;
                }
                other => panic!("unexpected frame: {other:?}"),
            }
        }

        session.state.send_replace(SessionState::Finished(None));
        let _drained = session.connections.write().await;
        Ok::<_, anyhow::Error>(())
    })
    .await;
    server.abort();
    result??;
    Ok(())
}

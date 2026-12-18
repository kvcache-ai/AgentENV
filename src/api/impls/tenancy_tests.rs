//! API-level tenancy: cross-team isolation of catalog resources.

use std::collections::HashMap;
use std::sync::Arc;

use agentenv_domain::{
    ApiKeyHash, NewApiKey, SnapshotManifest, SnapshotRecord, SnapshotSource, TeamSlug,
};
use anyhow::Result;
use axum::body::{to_bytes, Body};
use http::{Method, Request, StatusCode};
use serde_json::{json, Value};
use tower::ServiceExt;
use uuid::Uuid;

use super::error::ApiError;
use super::sandbox::prepare_volume_fork_specs;
use super::template::tests::{test_api, test_api_without_template, TEST_API_KEY};
use super::ApiImpl;
use crate::orchestrator::SandboxMetadata;
use crate::types::DEFAULT_TEAM_ID;
use crate::volume::VolumeLimits;

struct Client {
    app: axum::Router,
}

impl Client {
    fn new(api: &ApiImpl) -> Self {
        Self {
            app: crate::api::server::new(Arc::new(api.clone())),
        }
    }

    async fn send(
        &self,
        key: &str,
        method: Method,
        uri: &str,
        body: Option<Value>,
    ) -> Result<(StatusCode, Value)> {
        let request = Request::builder()
            .method(method)
            .uri(uri)
            .header("host", "localhost")
            .header("content-type", "application/json")
            .header("x-api-key", key)
            .body(body.map_or_else(Body::empty, |body| Body::from(body.to_string())))?;
        let response = self.app.clone().oneshot(request).await?;
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 1 << 20).await?;
        Ok((
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        ))
    }
}

fn has_id(list: &Value, field: &str, id: &str) -> bool {
    list.as_array()
        .unwrap()
        .iter()
        .any(|item| item[field] == json!(id))
}

/// Creates a team with one API key in the catalog and returns the raw key.
pub(super) async fn team_key(api: &ApiImpl, slug: &str) -> Result<String> {
    let team = api
        .meta()
        .create_team(TeamSlug::parse(slug)?, slug.into())
        .await?;
    let raw = format!("e2b_{}", Uuid::now_v7().simple());
    api.meta()
        .create_api_key(NewApiKey {
            id: Uuid::now_v7(),
            team_id: team.id,
            name: "test".into(),
            hash: ApiKeyHash::of(&raw),
            mask_prefix: raw[4..6].into(),
            mask_suffix: raw[raw.len() - 4..].into(),
            value_length: (raw.len() - 4) as u32,
        })
        .await?;
    Ok(raw)
}
#[tokio::test]
async fn templates_stay_private_until_their_owner_publishes_them() -> Result<()> {
    let (_root, api, record) = test_api(VolumeLimits::default()).await?;
    let client = Client::new(&api);
    let key = team_key(&api, "alpha").await?;
    let template = format!("/templates/{}", record.id);
    let publish = |public: bool| Some(json!({ "public": public }));

    let (status, _) = client.send(&key, Method::GET, &template, None).await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = client
        .send(&key, Method::PATCH, &template, publish(true))
        .await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (_, listed) = client.send(&key, Method::GET, "/templates", None).await?;
    assert!(!has_id(&listed, "templateID", &record.id.to_string()));
    let alias = "/templates/aliases/test-template";
    let (status, found) = client.send(TEST_API_KEY, Method::GET, alias, None).await?;
    assert_eq!((status, &found["public"]), (StatusCode::OK, &json!(false)));

    let (status, updated) = client
        .send(TEST_API_KEY, Method::PATCH, &template, publish(true))
        .await?;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["names"], json!(["admin/test-template"]));
    // The alias lookup reports the same visibility as the template itself.
    let (_, found) = client.send(TEST_API_KEY, Method::GET, alias, None).await?;
    assert_eq!(found["public"], json!(true));

    let (status, visible) = client.send(&key, Method::GET, &template, None).await?;
    assert_eq!(status, StatusCode::OK, "{visible}");
    assert_eq!(
        (&visible["public"], &visible["names"]),
        (&json!(true), &json!(["admin/test-template"]))
    );
    // As in E2B, template lists show only the caller's own templates.
    for path in ["/templates", "/v2/templates"] {
        let (status, listed) = client.send(&key, Method::GET, path, None).await?;
        assert_eq!(status, StatusCode::OK, "{path}");
        assert!(
            !has_id(&listed, "templateID", &record.id.to_string()),
            "{path}"
        );
    }

    // Another team can launch a public template but not change or delete it.
    let (status, _) = client
        .send(&key, Method::PATCH, &template, publish(false))
        .await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = client.send(&key, Method::DELETE, &template, None).await?;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _) = client
        .send(TEST_API_KEY, Method::GET, &template, None)
        .await?;
    assert_eq!(status, StatusCode::OK);

    let (status, _) = client
        .send(TEST_API_KEY, Method::PATCH, &template, publish(false))
        .await?;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = client.send(&key, Method::GET, &template, None).await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    Ok(())
}

#[tokio::test]
async fn names_carry_the_owning_team_namespace() -> Result<()> {
    let (_root, api, record) = test_api(VolumeLimits::default()).await?;
    let client = Client::new(&api);
    let key = team_key(&api, "alpha").await?;

    // The name a template list returns resolves through the alias lookup, but
    // only within the caller's own namespace.
    let alias_path = "/templates/aliases/admin%2Ftest-template";
    let (status, found) = client
        .send(TEST_API_KEY, Method::GET, alias_path, None)
        .await?;
    assert_eq!(status, StatusCode::OK, "{found}");
    assert_eq!(found["templateID"], json!(record.id.to_string()));
    for (caller, path) in [
        (key.as_str(), alias_path),
        (TEST_API_KEY, "/templates/aliases/alpha%2Ftest-template"),
    ] {
        let (status, _) = client.send(caller, Method::GET, path, None).await?;
        assert_eq!(status, StatusCode::NOT_FOUND, "{path}");
    }

    // An unnamed template is named by its ID, also in an update response.
    let unnamed = SnapshotRecord::mock_ready(SnapshotManifest::default());
    let unnamed_id = unnamed.id.to_string();
    api.meta()
        .register_snapshot(DEFAULT_TEAM_ID, unnamed, Vec::new())
        .await?;
    let (status, updated) = client
        .send(
            TEST_API_KEY,
            Method::PATCH,
            &format!("/templates/{unnamed_id}"),
            Some(json!({ "public": false })),
        )
        .await?;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["names"], json!([unnamed_id]));

    // A template that is still building already carries its final name.
    let building = crate::types::SnapshotId::generate();
    api.meta()
        .create_build_job(
            DEFAULT_TEAM_ID,
            building.clone(),
            agentenv_domain::BuildTarget::Template {
                alias: Some(crate::types::SnapshotAlias::parse("pending")?),
                resources: crate::types::SandboxResources::default(),
            },
        )
        .await?;
    let building_path = format!("/templates/{building}");
    let (status, pending) = client
        .send(TEST_API_KEY, Method::GET, &building_path, None)
        .await?;
    assert_eq!(status, StatusCode::OK, "{pending}");
    assert_eq!(
        (&pending["names"], &pending["public"]),
        (&json!(["admin/pending"]), &json!(false))
    );

    // A snapshot name filter matches only within the caller's namespace.
    let mut snapshot = SnapshotRecord::mock_ready(SnapshotManifest::default());
    snapshot.alias = Some(crate::types::SnapshotAlias::parse("checkpoint")?);
    snapshot.config.source = SnapshotSource::Sandbox {
        source_sandbox_id: "source".into(),
        source_sandbox_metadata: None,
    };
    api.meta()
        .register_snapshot(DEFAULT_TEAM_ID, snapshot, Vec::new())
        .await?;
    for (name, matches) in [
        ("checkpoint", 1),
        ("admin/checkpoint", 1),
        ("alpha/checkpoint", 0),
    ] {
        let path = format!("/snapshots?name={name}");
        let (status, listed) = client.send(TEST_API_KEY, Method::GET, &path, None).await?;
        assert_eq!(status, StatusCode::OK, "{name}");
        assert_eq!(listed.as_array().unwrap().len(), matches, "{name}");
    }
    Ok(())
}

#[tokio::test]
async fn snapshots_belong_to_one_team() -> Result<()> {
    let (_root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let client = Client::new(&api);
    let key = team_key(&api, "alpha").await?;

    let mut snapshot = SnapshotRecord::mock_ready(SnapshotManifest::default());
    snapshot.config.source = SnapshotSource::Sandbox {
        source_sandbox_id: "source".into(),
        source_sandbox_metadata: None,
    };
    let snapshot_id = snapshot.id.to_string();
    api.meta()
        .register_snapshot(DEFAULT_TEAM_ID, snapshot, Vec::new())
        .await?;
    let snapshot_path = format!("/snapshots/{snapshot_id}");
    for method in [Method::GET, Method::DELETE] {
        let (status, _) = client
            .send(&key, method.clone(), &snapshot_path, None)
            .await?;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method}");
    }
    let (status, _) = client
        .send(TEST_API_KEY, Method::GET, &snapshot_path, None)
        .await?;
    assert_eq!(status, StatusCode::OK);
    let (status, listed) = client.send(&key, Method::GET, "/snapshots", None).await?;
    assert_eq!((status, listed), (StatusCode::OK, json!([])));
    Ok(())
}

#[tokio::test]
async fn active_builds_belong_to_one_team() -> Result<()> {
    let (_root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let client = Client::new(&api);
    let key = team_key(&api, "alpha").await?;

    let build = crate::types::SnapshotId::generate();
    api.meta()
        .create_build_job(
            DEFAULT_TEAM_ID,
            build.clone(),
            agentenv_domain::BuildTarget::Template {
                alias: None,
                resources: crate::types::SandboxResources::default(),
            },
        )
        .await?;
    let session = api
        .builds
        .reserve(
            build.clone(),
            super::buildkit::BuildKind::Buildkit,
            DEFAULT_TEAM_ID,
        )
        .unwrap();
    let template = format!("/templates/{build}");
    let builder = format!("{template}/builds/{build}/builder");
    let steps = format!("/v2/templates/{build}/builds/{build}");

    let (status, _) = client
        .send(&key, Method::PUT, &builder, Some(json!({})))
        .await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = client
        .send(&key, Method::POST, &steps, Some(json!({})))
        .await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = client.send(&key, Method::DELETE, &builder, None).await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = client.send(&key, Method::DELETE, &template, None).await?;
    assert_eq!(status, StatusCode::NO_CONTENT);

    assert!(matches!(
        *session.state.borrow(),
        super::buildkit::SessionState::Starting
    ));
    assert!(api.meta().get_build_job_by_id(build).await?.is_some());
    let (status, _) = client
        .send(TEST_API_KEY, Method::DELETE, &template, None)
        .await?;
    assert_eq!(status, StatusCode::CONFLICT);
    Ok(())
}

#[tokio::test]
async fn admin_delete_resolves_its_own_template_before_an_internal_one() -> Result<()> {
    let (_root, api, record) = test_api(VolumeLimits::default()).await?;
    let client = Client::new(&api);
    let alias = "test-template";
    let by_alias = format!("/templates/{alias}");

    let internal = SnapshotRecord::mock_ready(SnapshotManifest::default());
    let internal_id = internal.id.clone();
    api.meta()
        .register_snapshot(DEFAULT_TEAM_ID, internal, Vec::new())
        .await?;
    assert!(
        api.meta()
            .set_snapshot_internal(DEFAULT_TEAM_ID, internal_id.clone(), alias.to_owned())
            .await?
    );

    let (status, found) = client
        .send(TEST_API_KEY, Method::GET, &by_alias, None)
        .await?;
    assert_eq!(status, StatusCode::OK, "{found}");
    assert_eq!(found["templateID"], json!(record.id.to_string()));
    let (status, _) = client
        .send(TEST_API_KEY, Method::DELETE, &by_alias, None)
        .await?;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(api
        .snapshot_manager
        .get_metadata(agentenv_domain::Scope::DEFAULT_TEAM, alias)
        .await?
        .is_none());
    let remaining = api.snapshot_manager.get_internal_metadata(alias).await?;
    assert_eq!(remaining.map(|entry| entry.id), Some(internal_id));

    let (status, _) = client
        .send(TEST_API_KEY, Method::DELETE, &by_alias, None)
        .await?;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(api
        .snapshot_manager
        .get_internal_metadata(alias)
        .await?
        .is_none());
    Ok(())
}

// ---- volumes ----

#[tokio::test]
async fn volumes_belong_to_one_team() -> Result<()> {
    let (_root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let client = Client::new(&api);
    let key = team_key(&api, "alpha").await?;
    let new_volume = || Some(json!({ "name": "data", "sizeMB": 1024 }));

    let (status, volume) = client
        .send(TEST_API_KEY, Method::POST, "/volumes", new_volume())
        .await?;
    assert_eq!(status, StatusCode::CREATED, "{volume}");
    let volume_id = volume["volumeID"].as_str().unwrap().to_owned();
    let volume_path = format!("/volumes/{volume_id}");
    for method in [Method::GET, Method::DELETE] {
        let (status, _) = client
            .send(&key, method.clone(), &volume_path, None)
            .await?;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method}");
    }
    let (status, listed) = client.send(&key, Method::GET, "/volumes", None).await?;
    assert_eq!((status, listed), (StatusCode::OK, json!([])));

    // Volume names are unique within a team, not across teams.
    let (status, theirs) = client
        .send(&key, Method::POST, "/volumes", new_volume())
        .await?;
    assert_eq!(status, StatusCode::CREATED, "{theirs}");
    let (status, _) = client
        .send(TEST_API_KEY, Method::POST, "/volumes", new_volume())
        .await?;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, ours) = client
        .send(TEST_API_KEY, Method::GET, "/volumes/data", None)
        .await?;
    assert_eq!(
        (status, &ours["volumeID"]),
        (StatusCode::OK, &json!(volume_id))
    );
    Ok(())
}

#[tokio::test]
async fn fork_resolves_volumes_within_the_sandbox_team() -> Result<()> {
    let (_root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let client = Client::new(&api);
    let team = api
        .meta()
        .create_team(TeamSlug::parse("alpha")?, "alpha".into())
        .await?;
    let new_volume = || Some(json!({ "name": "data", "sizeMB": 1024 }));
    let (status, volume) = client
        .send(TEST_API_KEY, Method::POST, "/volumes", new_volume())
        .await?;
    assert_eq!(status, StatusCode::CREATED, "{volume}");
    let volume_id = volume["volumeID"].as_str().unwrap().to_owned();

    // Another team's volume is as good as missing to a fork, so no child
    // volume is cloned from it.
    let source = SandboxMetadata {
        team_id: team.id,
        volume_mounts: HashMap::from([("/mnt/data".to_owned(), volume_id)]),
        ..Default::default()
    };
    let forked = prepare_volume_fork_specs(&api.volume_manager, &source, 1).await;
    assert!(matches!(forked, Err(ApiError::NotFound(_))));
    let (status, listed) = client
        .send(TEST_API_KEY, Method::GET, "/volumes", None)
        .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(listed.as_array().unwrap().len(), 1);
    Ok(())
}

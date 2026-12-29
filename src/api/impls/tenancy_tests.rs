//! API-level tenancy: team management, team API keys, and cross-team isolation.

use std::collections::HashMap;
use std::net::Ipv4Addr;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use agentenv_domain::{
    ApiKeyHash, LimitPatch, NewApiKey, SnapshotManifest, SnapshotRecord, SnapshotSource, TeamBan,
    TeamId, TeamLimits, TeamLimitsUpdate, TeamSlug, TeamUpdate,
};
use anyhow::{Context, Result};
use axum::body::{to_bytes, Body};
use hmac::{Hmac, Mac};
use http::{HeaderMap, Method, Request, StatusCode};
use serde_json::{json, Value};
use sha2::Sha256;
use tower::ServiceExt;
use uuid::Uuid;

use super::error::ApiError;
use super::sandbox::{launch_error_response, prepare_volume_fork_specs};
use super::template::tests::{test_api, test_api_without_template, TEST_API_KEY};
use super::ApiImpl;
use crate::orchestrator::{NewTimeout, ProxyTarget, SandboxMetadata, SandboxState};
use crate::types::{SandboxResources, DEFAULT_TEAM_ID};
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
        let (status, _, payload) = self.send_with_headers(key, method, uri, &[], body).await?;
        Ok((status, payload))
    }

    async fn send_with_headers(
        &self,
        key: &str,
        method: Method,
        uri: &str,
        extra_headers: &[(&str, &str)],
        body: Option<Value>,
    ) -> Result<(StatusCode, HeaderMap, Value)> {
        let mut builder = Request::builder()
            .method(method)
            .uri(uri)
            .header("host", "localhost")
            .header("x-api-key", key);
        for (name, value) in extra_headers {
            builder = builder.header(*name, *value);
        }
        let payload = match body {
            Some(body) => {
                builder = builder.header("content-type", "application/json");
                Body::from(body.to_string())
            }
            None => Body::empty(),
        };
        let response = self.app.clone().oneshot(builder.body(payload)?).await?;
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = to_bytes(response.into_body(), 1 << 20).await?;
        Ok((
            status,
            headers,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        ))
    }
}

async fn set_limits(
    api: &ApiImpl,
    team_id: TeamId,
    update: TeamLimitsUpdate,
) -> Result<TeamLimits> {
    let limits = api
        .meta()
        .update_team_limits(team_id, update)
        .await?
        .context("team should exist")?;
    api.team_limits.invalidate(team_id);
    Ok(limits)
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
    let value = Uuid::now_v7().simple().to_string();
    let raw = format!("aenv_{value}");
    api.meta()
        .create_api_key(NewApiKey {
            id: Uuid::now_v7(),
            team_id: team.id,
            name: "test".into(),
            hash: ApiKeyHash::of(&raw),
            mask_prefix: value[..2].into(),
            mask_suffix: value[value.len() - 4..].into(),
            value_length: value.len() as u32,
        })
        .await?;
    Ok(raw)
}

#[tokio::test]
async fn other_teams_sandboxes_return_the_same_json_as_missing_sandboxes() -> Result<()> {
    let (_root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let client = Client::new(&api);
    let key = team_key(&api, "alpha").await?;
    let id = crate::types::SandboxId::new();
    let path = format!("/sandboxes/{id}");

    let missing = client.send(&key, Method::GET, &path, None).await?;
    assert_eq!(missing.0, StatusCode::NOT_FOUND);
    assert_eq!(missing.1["code"], 404);
    assert_eq!(missing.1["message"], format!("sandbox {id} not found"));

    // The default team now owns this ID. The SDK must still get the same error.
    api.orchestrator()
        .set_metadata_state_for_test(id, crate::orchestrator::SandboxState::Running)
        .await?;
    let hidden = client.send(&key, Method::GET, &path, None).await?;
    assert_eq!(hidden, missing);
    Ok(())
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

// ---- team management and self-service key creation ----

/// Issues a key for `team_id` through the admin API and returns the raw key.
async fn create_key(client: &Client, team_id: &str) -> Result<String> {
    let (status, key) = client
        .send(
            TEST_API_KEY,
            Method::POST,
            &format!("/admin/teams/{team_id}/api-keys"),
            Some(json!({ "name": "ci" })),
        )
        .await?;
    assert_eq!(status, StatusCode::CREATED, "{key}");
    Ok(key["key"].as_str().unwrap().to_owned())
}

#[tokio::test]
async fn team_key_creates_a_usable_key_with_the_e2b_response_shape() -> Result<()> {
    let (_root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let client = Client::new(&api);
    let original = team_key(&api, "alpha").await?;
    let (status, created) = client
        .send(
            &original,
            Method::POST,
            "/api-keys",
            Some(json!({ "name": "nightly" })),
        )
        .await?;
    assert_eq!(status, StatusCode::CREATED);
    let raw = created["key"].as_str().context("missing key")?;
    assert_ne!(raw, original);
    let value = raw.strip_prefix("aenv_").context("wrong key prefix")?;
    assert_eq!(value.len(), 40);
    assert!(value.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let id = created["id"].as_str().context("missing id")?;
    Uuid::parse_str(id)?;
    let created_at = created["createdAt"].as_str().context("missing createdAt")?;
    chrono::DateTime::parse_from_rfc3339(created_at)?;
    assert_eq!(created["name"], "nightly");
    assert_eq!(
        created["mask"],
        json!({
            "prefix": "aenv_",
            "valueLength": 40,
            "maskedValuePrefix": &value[..2],
            "maskedValueSuffix": &value[value.len() - 4..],
        })
    );
    assert!(created.get("createdBy").is_none());
    assert!(created.get("lastUsed").is_none());

    let (status, identity) = client
        .send(raw, Method::GET, "/internal/auth", None)
        .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(identity, json!({ "teamID": "2", "admin": false }));
    let (status, _) = client
        .send(raw, Method::GET, "/admin/teams/2/api-keys", None)
        .await?;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, keys) = client
        .send(TEST_API_KEY, Method::GET, "/admin/teams/2/api-keys", None)
        .await?;
    assert_eq!(status, StatusCode::OK);
    assert!(has_id(&keys, "id", id));
    assert!(!keys.to_string().contains(raw));
    Ok(())
}

#[tokio::test]
async fn self_service_key_creation_ignores_team_overrides_even_for_admin_teams() -> Result<()> {
    let (_root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let client = Client::new(&api);
    let ordinary = team_key(&api, "alpha").await?;
    let admin_team = create_key(&client, "1").await?;
    for (key, owner, other) in [(&ordinary, "2", "1"), (&admin_team, "1", "2")] {
        let request = Request::post("/api-keys")
            .header("host", "localhost")
            .header("content-type", "application/json")
            .header("x-api-key", key)
            .header("x-team-id", other)
            .body(Body::from(
                json!({ "name": "ci", "teamID": other }).to_string(),
            ))?;
        let response = client.app.clone().oneshot(request).await?;
        assert_eq!(response.status(), StatusCode::CREATED);
        let created: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 1 << 20).await?)?;
        let raw = created["key"].as_str().context("missing key")?;
        let (status, identity) = client
            .send(raw, Method::GET, "/internal/auth", None)
            .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(identity["teamID"], owner);
        assert_eq!(identity["admin"], owner == "1");
    }
    Ok(())
}

#[tokio::test]
async fn self_service_key_creation_requires_a_team_key_and_name() -> Result<()> {
    let (_root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let client = Client::new(&api);
    let key = team_key(&api, "alpha").await?;
    for header in [
        None,
        Some(("x-api-key", "unknown")),
        Some(("x-api-key", TEST_API_KEY)),
        Some(("x-admin-token", TEST_API_KEY)),
    ] {
        let mut request = Request::post("/api-keys")
            .header("host", "localhost")
            .header("content-type", "application/json");
        if let Some((name, value)) = header {
            request = request.header(name, value);
        }
        let response = client
            .app
            .clone()
            .oneshot(request.body(Body::from(r#"{"name":"ci"}"#))?)
            .await?;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let error: Value = serde_json::from_slice(&to_bytes(response.into_body(), 1 << 20).await?)?;
        assert_eq!(error["code"], 401);
    }
    for body in [None, Some(json!({})), Some(json!({ "name": 42 }))] {
        let (status, error) = client.send(&key, Method::POST, "/api-keys", body).await?;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(error["code"], 400);
        assert!(error["message"].is_string());
    }
    assert!(api.meta().list_api_keys(DEFAULT_TEAM_ID).await?.is_empty());
    let (_, keys) = client
        .send(TEST_API_KEY, Method::GET, "/admin/teams/2/api-keys", None)
        .await?;
    assert_eq!(keys.as_array().unwrap().len(), 1);
    Ok(())
}

#[tokio::test]
async fn admin_api_manages_teams_keys_and_limits() -> Result<()> {
    let (_root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let client = Client::new(&api);

    // `POST /unstable/admin/teams` creates a team in one request with an auto-incremented ID.
    let (status, created) = client
        .send(
            TEST_API_KEY,
            Method::POST,
            "/unstable/admin/teams",
            Some(json!({
                "slug": "alpha",
                "name": "Alpha",
                "email": "alpha@example.com",
            })),
        )
        .await?;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let created_at = created["createdAt"].as_str().context("missing createdAt")?;
    chrono::DateTime::parse_from_rfc3339(created_at)?;
    assert_eq!(
        created,
        json!({
            "teamID": "2",
            "slug": "alpha",
            "name": "Alpha",
            "isAdmin": false,
            "isBanned": false,
            "createdAt": created_at,
        })
    );
    let (status, detail) = client
        .send(TEST_API_KEY, Method::GET, "/unstable/admin/teams/2", None)
        .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(detail["id"], created["teamID"]);
    assert_eq!(detail["email"], json!("alpha@example.com"));

    // Patches change only the supplied fields and cannot rename the namespace.
    let path = "/unstable/admin/teams/2";
    let (status, renamed) = client
        .send(
            TEST_API_KEY,
            Method::PATCH,
            path,
            Some(json!({"name": "Alpha Team"})),
        )
        .await?;
    assert_eq!(status, StatusCode::OK, "{renamed}");
    assert_eq!(renamed["name"], "Alpha Team");
    assert_eq!(renamed["email"], detail["email"]);
    let (status, updated) = client
        .send(
            TEST_API_KEY,
            Method::PATCH,
            path,
            Some(json!({"email": "team@alpha.example.com"})),
        )
        .await?;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["name"], renamed["name"]);
    assert_eq!(updated["email"], "team@alpha.example.com");
    for invalid in [
        json!({}),
        json!({"name": "  "}),
        json!({"name": "bad", "slug": "renamed"}),
        json!({"name": "bad", "isAdmin": true}),
    ] {
        let (status, _) = client
            .send(TEST_API_KEY, Method::PATCH, path, Some(invalid))
            .await?;
        assert!(matches!(
            status,
            StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY
        ));
    }
    let (status, _) = client
        .send(
            TEST_API_KEY,
            Method::PATCH,
            "/unstable/admin/teams/3",
            Some(json!({"name": "missing"})),
        )
        .await?;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let team_id = "2";
    let key = create_key(&client, team_id).await?;
    let value = key.strip_prefix("aenv_").context("wrong team key prefix")?;
    assert_eq!(value.len(), 40);

    // The issued key authenticates as its team, never on operator or limits routes.
    let (status, sandboxes) = client.send(&key, Method::GET, "/sandboxes", None).await?;
    assert_eq!((status, sandboxes), (StatusCode::OK, json!([])));
    for (method, path, body) in [
        (
            Method::POST,
            "/unstable/admin/teams",
            Some(json!({ "slug": "x", "name": "x" })),
        ),
        (Method::GET, "/unstable/admin/teams", None),
        (Method::GET, "/unstable/admin/teams/2", None),
        (
            Method::PATCH,
            "/unstable/admin/teams/2",
            Some(json!({"name": "denied"})),
        ),
        (Method::GET, "/unstable/admin/teams/2/limits", None),
        (
            Method::PATCH,
            "/unstable/admin/teams/2/limits",
            Some(json!({"maxVcpu": 1})),
        ),
        (Method::GET, "/admin/teams/2/api-keys", None),
        (Method::GET, "/nodes", None),
    ] {
        let (status, _) = client.send(&key, method, path, body).await?;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}");
    }

    // Single-team admin view carries E2B's required fields (`id`, `email`,
    // `isBlocked`, `sandboxSchedulingLabels`) and AgentENV's `isAdmin`.
    let (status, inspected) = client
        .send(TEST_API_KEY, Method::GET, "/unstable/admin/teams/2", None)
        .await?;
    assert_eq!(status, StatusCode::OK, "{inspected}");
    assert_eq!(inspected["id"], json!("2"));
    assert_eq!(inspected["slug"], json!("alpha"));
    assert_eq!(inspected["name"], json!("Alpha Team"));
    assert_eq!(inspected["email"], json!("team@alpha.example.com"));
    assert_eq!(inspected["isBlocked"], json!(false));
    assert_eq!(inspected["isBanned"], json!(false));
    assert_eq!(inspected["sandboxSchedulingLabels"], json!([]));
    assert_eq!(inspected["isAdmin"], json!(false));

    // Team query returns `{ items, total }` with `memberCount: 0` and `isBlocked: false`.
    let (status, listed) = client
        .send(TEST_API_KEY, Method::GET, "/unstable/admin/teams", None)
        .await?;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["total"], json!(2));
    assert!(has_id(&listed["items"], "id", "1") && has_id(&listed["items"], "id", "2"));
    let alpha_item = listed["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["id"] == json!("2"))
        .unwrap();
    assert_eq!(alpha_item["email"], json!("team@alpha.example.com"));
    assert_eq!(alpha_item["isBlocked"], json!(false));
    assert_eq!(alpha_item["isBanned"], json!(false));
    assert_eq!(alpha_item["memberCount"], json!(0));
    assert!(alpha_item.get("runningSandboxCount").is_none());

    // Filtering and sorting by `runningSandboxes` exposes `runningSandboxCount`.
    let (status, filtered) = client
        .send(
            TEST_API_KEY,
            Method::GET,
            "/unstable/admin/teams?search=alpha.example.com&sortBy=runningSandboxes",
            None,
        )
        .await?;
    assert_eq!(status, StatusCode::OK, "{filtered}");
    assert_eq!(filtered["total"], json!(1));
    assert_eq!(filtered["items"][0]["id"], json!("2"));
    assert_eq!(filtered["items"][0]["runningSandboxCount"], json!(0));

    let (status, page) = client
        .send(
            TEST_API_KEY,
            Method::GET,
            "/unstable/admin/teams?sortBy=email&sortOrder=asc&limit=1&offset=1",
            None,
        )
        .await?;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(page["total"], 2);
    assert_eq!(page["items"], json!([alpha_item]));
    for query in ["limit=0", "limit=101", "offset=-1", "sortBy=unknown"] {
        let (status, _) = client
            .send(
                TEST_API_KEY,
                Method::GET,
                &format!("/unstable/admin/teams?{query}"),
                None,
            )
            .await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}");
    }

    for (slug, expected) in [
        ("alpha", StatusCode::CONFLICT),
        ("Not A Slug", StatusCode::BAD_REQUEST),
    ] {
        let (status, body) = client
            .send(
                TEST_API_KEY,
                Method::POST,
                "/unstable/admin/teams",
                Some(json!({ "slug": slug, "name": "x", "email": "x@example.com" })),
            )
            .await?;
        assert_eq!(status, expected, "{slug}: {body}");
    }
    let (status, _) = client
        .send(TEST_API_KEY, Method::GET, "/unstable/admin/teams/3", None)
        .await?;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Listed keys are masked and never include the raw value.
    let keys_path = format!("/admin/teams/{team_id}/api-keys");
    let (status, keys) = client
        .send(TEST_API_KEY, Method::GET, &keys_path, None)
        .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(keys.as_array().unwrap().len(), 1);
    assert!(keys[0].get("key").is_none());
    assert_eq!(keys[0]["mask"]["prefix"], "aenv_");
    assert_eq!(keys[0]["mask"]["valueLength"], 40);
    assert_eq!(keys[0]["mask"]["maskedValuePrefix"], json!(&value[..2]));
    assert_eq!(
        keys[0]["mask"]["maskedValueSuffix"],
        json!(&key[key.len() - 4..])
    );
    let key_id = keys[0]["id"].as_str().unwrap().to_owned();
    let (status, _) = client
        .send(
            TEST_API_KEY,
            Method::DELETE,
            &format!("{keys_path}/{key_id}"),
            None,
        )
        .await?;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _) = client
        .send(
            TEST_API_KEY,
            Method::DELETE,
            &format!("{keys_path}/{key_id}"),
            None,
        )
        .await?;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let limits_path = format!("/unstable/admin/teams/{team_id}/limits");

    // Keys of an admin team have the admin key's rights, including reading limits.
    let admin_ext_path = format!("/unstable/admin/teams/{team_id}/admin");
    let (status, promoted) = client
        .send(TEST_API_KEY, Method::PUT, &admin_ext_path, None)
        .await?;
    assert_eq!(
        (status, &promoted["isAdmin"]),
        (StatusCode::OK, &json!(true))
    );
    let admin_team_key = create_key(&client, team_id).await?;
    let (status, _) = client
        .send(&admin_team_key, Method::GET, "/unstable/admin/teams", None)
        .await?;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = client
        .send(&admin_team_key, Method::GET, &limits_path, None)
        .await?;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = client
        .send(TEST_API_KEY, Method::DELETE, &admin_ext_path, None)
        .await?;
    assert_eq!(status, StatusCode::NO_CONTENT);

    // Existing bans still apply to new keys, including self-service requests.
    api.meta()
        .update_team(
            TeamId::parse(team_id)?,
            TeamUpdate {
                ban: Some(TeamBan::Banned {
                    reason: Some("billing".into()),
                }),
                ..TeamUpdate::default()
            },
        )
        .await?;
    let (status, banned_view) = client
        .send(TEST_API_KEY, Method::GET, "/unstable/admin/teams/2", None)
        .await?;
    assert_eq!(
        (
            status,
            &banned_view["isBanned"],
            &banned_view["blockedReason"]
        ),
        (StatusCode::OK, &json!(true), &json!("billing"))
    );
    let banned_key = create_key(&client, team_id).await?;
    let (status, _) = client
        .send(&banned_key, Method::GET, "/sandboxes", None)
        .await?;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = client
        .send(
            &banned_key,
            Method::POST,
            "/api-keys",
            Some(json!({"name": "ci"})),
        )
        .await?;
    assert_eq!(status, StatusCode::FORBIDDEN);
    Ok(())
}

#[tokio::test]
async fn patch_team_limits_preserves_omitted_fields_and_null_clears() -> Result<()> {
    let (_root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let client = Client::new(&api);
    let path = "/unstable/admin/teams/1/limits";
    let (status, initial) = client.send(TEST_API_KEY, Method::GET, path, None).await?;
    assert_eq!(status, StatusCode::OK, "{initial}");
    let configurable_fields = [
        "maxVcpu",
        "maxRamMb",
        "maxLengthHours",
        "concurrentSandboxes",
        "concurrentTemplateBuilds",
        "diskMb",
        "apiTeamRpsList",
        "apiTeamRpsDelete",
    ];
    for field in configurable_fields {
        assert_eq!(initial["limits"][field], Value::Null, "{field}");
    }
    for unsupported in ["eventsTtlDays", "maxFreeDiskSizeMb", "maxSecrets"] {
        assert_eq!(initial["limits"][unsupported], Value::Null, "{unsupported}");
    }
    assert_eq!(initial["limits"]["defaultFreeDiskSizeMb"], json!(0));

    let (status, set) = client
        .send(
            TEST_API_KEY,
            Method::PATCH,
            path,
            Some(json!({
                "maxVcpu": 4,
                "maxRamMb": 8192,
                "maxLengthHours": 12,
                "concurrentSandboxes": 20,
                "concurrentTemplateBuilds": 3,
                "diskMb": 65536,
                "apiTeamRpsList": 50,
                "apiTeamRpsDelete": 10
            })),
        )
        .await?;
    assert_eq!(status, StatusCode::OK, "{set}");
    assert_eq!(set["limits"]["maxVcpu"], 4);
    assert_eq!(set["limits"]["maxRamMb"], 8192);
    assert_eq!(set["limits"]["maxLengthHours"], 12);
    assert_eq!(set["limits"]["concurrentSandboxes"], 20);
    assert_eq!(set["limits"]["concurrentTemplateBuilds"], 3);
    assert_eq!(set["limits"]["diskMb"], 65536);
    assert_eq!(set["limits"]["apiTeamRpsList"], 50);
    assert_eq!(set["limits"]["apiTeamRpsDelete"], 10);
    assert_eq!(set["limits"]["defaultFreeDiskSizeMb"], 0);

    // `null` clears a field to unlimited, omitted fields keep their values,
    // and `concurrentSandboxes: 0` is valid and freezes sandbox launches.
    let (status, patched) = client
        .send(
            TEST_API_KEY,
            Method::PATCH,
            path,
            Some(json!({
                "maxVcpu": null,
                "concurrentSandboxes": 0
            })),
        )
        .await?;
    assert_eq!(status, StatusCode::OK, "{patched}");
    assert_eq!(patched["limits"]["maxVcpu"], Value::Null);
    assert_eq!(patched["limits"]["concurrentSandboxes"], 0);
    assert_eq!(patched["limits"]["maxRamMb"], 8192);
    assert_eq!(patched["limits"]["maxLengthHours"], 12);
    assert_eq!(patched["limits"]["concurrentTemplateBuilds"], 3);
    assert_eq!(patched["limits"]["diskMb"], 65536);
    assert_eq!(patched["limits"]["apiTeamRpsList"], 50);
    assert_eq!(patched["limits"]["apiTeamRpsDelete"], 10);

    for invalid in [
        json!({}),
        json!({"maxVcpu": 0}),
        json!({"maxRamMb": 0}),
        json!({"maxLengthHours": 0}),
        json!({"concurrentTemplateBuilds": 0}),
        json!({"diskMb": 0}),
        json!({"apiTeamRpsList": 0}),
        json!({"apiTeamRpsDelete": 0}),
        json!({"concurrentSandboxes": -1}),
        json!({"maxVcpu": -1}),
        json!({"maxRamMb": u64::MAX}),
        json!({"maxVcpu": 5, "maxRam": 10}),
        json!({"eventsTtlDays": 7}),
        json!({"defaultFreeDiskSizeMb": 512}),
        json!({"maxFreeDiskSizeMb": 1024}),
        json!({"maxSecrets": 10}),
    ] {
        let (status, body) = client
            .send(TEST_API_KEY, Method::PATCH, path, Some(invalid.clone()))
            .await?;
        assert!(
            matches!(
                status,
                StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY
            ),
            "expected 400/422 for {invalid}, got {status}: {body}"
        );
    }
    let (status, stored) = client.send(TEST_API_KEY, Method::GET, path, None).await?;
    assert_eq!((status, stored), (StatusCode::OK, patched));

    let (status, cleared) = client
        .send(
            TEST_API_KEY,
            Method::PATCH,
            path,
            Some(json!({
                "maxVcpu": null,
                "maxRamMb": null,
                "maxLengthHours": null,
                "concurrentSandboxes": null,
                "concurrentTemplateBuilds": null,
                "diskMb": null,
                "apiTeamRpsList": null,
                "apiTeamRpsDelete": null
            })),
        )
        .await?;
    assert_eq!((status, cleared), (StatusCode::OK, initial));
    assert_eq!(
        api.meta().get_team_limits(DEFAULT_TEAM_ID).await?,
        TeamLimits::default()
    );
    let (status, _) = client
        .send(
            TEST_API_KEY,
            Method::PATCH,
            "/unstable/admin/teams/2/limits",
            Some(json!({"maxVcpu": 1})),
        )
        .await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    Ok(())
}

#[tokio::test]
async fn team_limits_read_endpoint_allows_own_team_and_admins_only() -> Result<()> {
    let (_root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let client = Client::new(&api);
    let alpha_key = team_key(&api, "alpha").await?;
    let _beta_key = team_key(&api, "beta").await?;

    set_limits(
        &api,
        TeamId::new(2)?,
        TeamLimitsUpdate {
            max_vcpu: LimitPatch::Set(4),
            concurrent_sandboxes: LimitPatch::Set(0),
            disk_mb: LimitPatch::Set(65536),
            ..TeamLimitsUpdate::default()
        },
    )
    .await?;

    // Team key can read its own limits (`teamID = 2`).
    let (status, own) = client
        .send(&alpha_key, Method::GET, "/unstable/teams/2/limits", None)
        .await?;
    assert_eq!(status, StatusCode::OK, "{own}");
    assert_eq!(own["limits"]["maxVcpu"], json!(4));
    assert_eq!(own["limits"]["concurrentSandboxes"], json!(0));
    assert_eq!(own["limits"]["diskMb"], json!(65536));
    assert_eq!(own["limits"]["maxRamMb"], Value::Null);
    assert_eq!(own["limits"]["defaultFreeDiskSizeMb"], json!(0));

    // Team key receives 403 for any other team ID (existing or non-existent).
    for forbidden_id in ["1", "3", "999"] {
        let (status, _) = client
            .send(
                &alpha_key,
                Method::GET,
                &format!("/unstable/teams/{forbidden_id}/limits"),
                None,
            )
            .await?;
        assert_eq!(status, StatusCode::FORBIDDEN, "team_id={forbidden_id}");
    }
    let (status, _) = client
        .send(&alpha_key, Method::GET, "/unstable/teams/abc/limits", None)
        .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Deployment admin key and admin-team keys can read any team's limits.
    let (status, inspected) = client
        .send(TEST_API_KEY, Method::GET, "/unstable/teams/2/limits", None)
        .await?;
    assert_eq!((status, inspected), (StatusCode::OK, own));
    let (status, _) = client
        .send(
            TEST_API_KEY,
            Method::GET,
            "/unstable/teams/999/limits",
            None,
        )
        .await?;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let admin_team_key = create_key(&client, "1").await?;
    let (status, via_admin_team) = client
        .send(
            &admin_team_key,
            Method::GET,
            "/unstable/teams/3/limits",
            None,
        )
        .await?;
    assert_eq!(status, StatusCode::OK, "{via_admin_team}");
    Ok(())
}

#[tokio::test]
async fn team_limits_cap_new_sandboxes() -> Result<()> {
    let (_root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let team = api
        .meta()
        .create_team(TeamSlug::parse("limited")?, "Limited".into())
        .await?;
    let resources = |cpu_count, memory_mib, disk_size_mib| SandboxResources {
        cpu_count,
        memory_mib,
        disk_size_mib,
    };
    let hour = Some(Duration::from_secs(3600));
    // Unset limits do not apply.
    let (_, effective) = api
        .check_team_limits(team.id, resources(64, 1 << 20, 131072), None)
        .await
        .unwrap();
    assert_eq!(effective, None);

    set_limits(
        &api,
        team.id,
        TeamLimitsUpdate {
            max_vcpu: LimitPatch::Set(2),
            max_ram_mb: LimitPatch::Set(4096),
            max_length_hours: LimitPatch::Set(1),
            disk_mb: LimitPatch::Set(65536),
            ..TeamLimitsUpdate::default()
        },
    )
    .await?;
    let (_, effective) = api
        .check_team_limits(team.id, resources(2, 4096, 65536), hour)
        .await
        .unwrap();
    assert_eq!(effective, hour);
    // Omitted diskSizeMB (`0` before runtime rootfs resolution) passes pre-check
    // and omitted timeout is capped at `min(default_timeout, max_length_hours)`.
    let (_, omitted_timeout) = api
        .check_team_limits(team.id, resources(2, 4096, 0), None)
        .await
        .unwrap();
    assert!(omitted_timeout.unwrap() <= Duration::from_secs(3600));

    for (res, timeout) in [
        (resources(3, 1024, 65536), hour),
        (resources(1, 4097, 65536), hour),
        (resources(1, 1024, 65537), hour),
        (resources(1, 1024, 65536), Some(Duration::from_secs(3601))),
    ] {
        assert!(matches!(
            api.check_team_limits(team.id, res, timeout).await,
            Err(ApiError::BadRequest(_))
        ));
    }
    // Limits are per team.
    api.check_team_limits(DEFAULT_TEAM_ID, resources(64, 1 << 20, 131072), None)
        .await
        .unwrap();
    Ok(())
}

#[tokio::test]
async fn team_limits_cap_later_timeouts_and_continuous_session_lifetime() -> Result<()> {
    let (_root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let client = Client::new(&api);
    let two_hours = Some(Duration::from_secs(7200));
    // Unset limits leave the requested timeout, and the default, unchanged.
    assert_eq!(
        api.cap_timeout(DEFAULT_TEAM_ID, two_hours).await.unwrap(),
        two_hours
    );
    assert_eq!(api.cap_timeout(DEFAULT_TEAM_ID, None).await.unwrap(), None);

    set_limits(
        &api,
        DEFAULT_TEAM_ID,
        TeamLimitsUpdate {
            max_length_hours: LimitPatch::Set(1),
            ..TeamLimitsUpdate::default()
        },
    )
    .await?;
    let hour = Some(Duration::from_secs(3600));
    let minute = Some(Duration::from_secs(60));
    assert_eq!(
        api.cap_timeout(DEFAULT_TEAM_ID, two_hours).await.unwrap(),
        hour
    );
    assert_eq!(
        api.cap_timeout(DEFAULT_TEAM_ID, minute).await.unwrap(),
        minute
    );

    // Setting a running sandbox's timeout beyond the limit caps to `time_left`.
    let sandbox_id = crate::types::SandboxId::new();
    api.orchestrator()
        .set_metadata_state_for_test(sandbox_id, SandboxState::Running)
        .await?;
    api.orchestrator()
        .set_execution_started_at_for_test(&sandbox_id, SystemTime::now())
        .await?;
    let (status, _) = client
        .send(
            TEST_API_KEY,
            Method::POST,
            &format!("/sandboxes/{sandbox_id}/timeout"),
            Some(json!({ "timeout": 7200 })),
        )
        .await?;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let metadata = api
        .orchestrator()
        .get_sandbox(&sandbox_id)
        .await?
        .context("sandbox metadata")?;
    assert_eq!(metadata.timeout, hour);

    // On a running sandbox, explicit `connect` timeout > maxLengthHours is 400.
    let (status, err_body) = client
        .send(
            TEST_API_KEY,
            Method::POST,
            &format!("/sandboxes/{sandbox_id}/connect"),
            Some(json!({ "timeout": 7200 })),
        )
        .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{err_body}");

    // Halfway through a 1-hour session (1800s elapsed, 600s currently left on
    // its keep-alive timer), `/refreshes` requesting 3600s caps the extension
    // to the remaining ~1800s instead of granting a fresh 1-hour window.
    let (status, _) = client
        .send(
            TEST_API_KEY,
            Method::POST,
            &format!("/sandboxes/{sandbox_id}/timeout"),
            Some(json!({ "timeout": 600 })),
        )
        .await?;
    assert_eq!(status, StatusCode::NO_CONTENT);
    api.orchestrator()
        .set_execution_started_at_for_test(
            &sandbox_id,
            SystemTime::now() - Duration::from_secs(1800),
        )
        .await?;
    let (status, _) = client
        .send(
            TEST_API_KEY,
            Method::POST,
            &format!("/sandboxes/{sandbox_id}/refreshes"),
            Some(json!({ "duration": 3600 })),
        )
        .await?;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let metadata = api
        .orchestrator()
        .get_sandbox(&sandbox_id)
        .await?
        .context("sandbox metadata after refresh")?;
    let remaining_secs = metadata.timeout.unwrap().as_secs();
    assert!(
        (1795..=1800).contains(&remaining_secs),
        "expected ~1800s remaining, got {remaining_secs}s"
    );

    // Once continuous runtime exceeds `maxLengthHours`, extensions fail with 400.
    api.orchestrator()
        .set_execution_started_at_for_test(
            &sandbox_id,
            SystemTime::now() - Duration::from_secs(3605),
        )
        .await?;
    for (uri, payload) in [
        (
            format!("/sandboxes/{sandbox_id}/timeout"),
            json!({ "timeout": 60 }),
        ),
        (
            format!("/sandboxes/{sandbox_id}/refreshes"),
            json!({ "duration": 60 }),
        ),
        (
            format!("/sandboxes/{sandbox_id}/connect"),
            json!({ "timeout": 60 }),
        ),
        (
            format!("/v2/sandboxes/{sandbox_id}/connect"),
            json!({ "timeout": 60 }),
        ),
    ] {
        let (status, body) = client
            .send(TEST_API_KEY, Method::POST, &uri, Some(payload))
            .await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
        assert!(
            body["message"]
                .as_str()
                .unwrap_or_default()
                .contains("Max instance length exceeded"),
            "{uri}: {body}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn team_limits_cap_template_builds_and_build_concurrency() -> Result<()> {
    let (_root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let client = Client::new(&api);
    let alpha_key = team_key(&api, "alpha").await?;
    set_limits(
        &api,
        DEFAULT_TEAM_ID,
        TeamLimitsUpdate {
            max_vcpu: LimitPatch::Set(2),
            max_ram_mb: LimitPatch::Set(1024),
            disk_mb: LimitPatch::Set(32768),
            ..TeamLimitsUpdate::default()
        },
    )
    .await?;

    // `POST /v3/templates` creates the waiting build job (202 Accepted) because
    // the base source (`fromTemplate` vs 64 GiB BuildKit/OCI image) is supplied
    // in step 2; BuildKit allocation (`PUT .../builder`) for a template build
    // produces a 64 GiB (`65536 MiB`) rootfs and rejects `diskMb = 32768` with 400.
    let (status, created_job) = client
        .send(
            TEST_API_KEY,
            Method::POST,
            "/v3/templates",
            Some(json!({ "name": "too-small-disk", "cpuCount": 2, "memoryMB": 1024 })),
        )
        .await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{created_job}");
    let created_id = created_job["buildID"].as_str().unwrap();
    let (status, disk_rejected) = client
        .send(
            TEST_API_KEY,
            Method::PUT,
            &format!("/templates/{created_id}/builds/{created_id}/builder"),
            Some(json!({})),
        )
        .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{disk_rejected}");
    assert!(disk_rejected["message"]
        .as_str()
        .unwrap()
        .contains("diskSizeMB (65536) exceeds the team limit of 32768 MiB"));
    let (status, _) = client
        .send(
            TEST_API_KEY,
            Method::DELETE,
            &format!("/templates/{created_id}"),
            None,
        )
        .await?;
    assert_eq!(status, StatusCode::NO_CONTENT);

    set_limits(
        &api,
        DEFAULT_TEAM_ID,
        TeamLimitsUpdate {
            disk_mb: LimitPatch::Set(65536),
            concurrent_template_builds: LimitPatch::Set(2),
            ..TeamLimitsUpdate::default()
        },
    )
    .await?;

    // A build boots a VM of the requested size, so it is held to cpu/ram limits.
    for (cpu_count, memory_mb, expected) in [
        (3, 512, StatusCode::BAD_REQUEST),
        (2, 1025, StatusCode::BAD_REQUEST),
        (2, 1024, StatusCode::ACCEPTED),
    ] {
        let body = json!({ "name": "sized", "cpuCount": cpu_count, "memoryMB": memory_mb });
        let (status, answer) = client
            .send(TEST_API_KEY, Method::POST, "/v3/templates", Some(body))
            .await?;
        assert_eq!(status, expected, "{answer}");
        if expected == StatusCode::BAD_REQUEST {
            assert!(answer["message"].as_str().unwrap().contains("team limit"));
        }
    }
    // 2nd active build (`imageOnly`) reaches `concurrentTemplateBuilds = 2`.
    let image = json!({ "imageOnly": true, "name": "web" });
    let (status, answer) = client
        .send(TEST_API_KEY, Method::POST, "/v3/templates", Some(image))
        .await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{answer}");

    // 3rd active build for the same team is rejected with 429 Too Many Requests,
    // while another team (`alpha`) can still start builds.
    let (status, over_concurrency) = client
        .send(
            TEST_API_KEY,
            Method::POST,
            "/v3/templates",
            Some(json!({ "name": "third-build", "cpuCount": 1, "memoryMB": 512 })),
        )
        .await?;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{over_concurrency}");
    let (status, other_team_build) = client
        .send(
            &alpha_key,
            Method::POST,
            "/v3/templates",
            Some(json!({ "name": "alpha-build", "cpuCount": 1, "memoryMB": 512 })),
        )
        .await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{other_team_build}");
    Ok(())
}

#[tokio::test]
async fn team_limits_cap_forks() -> Result<()> {
    let (_root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let source = |cpu_count, disk_size_mib, timeout_secs: Option<u64>| SandboxMetadata {
        resources: SandboxResources {
            cpu_count,
            memory_mib: 1024,
            disk_size_mib,
        },
        timeout: timeout_secs.map(Duration::from_secs),
        ..Default::default()
    };
    let hour = Duration::from_secs(3600);
    // Unset limits leave a fork with its source's resources and timeout.
    assert_eq!(
        api.fork_timeout(DEFAULT_TEAM_ID, &source(64, 131072, Some(7200)), None)
            .await
            .unwrap(),
        NewTimeout::UseExisting
    );

    // The limits may have been lowered since the source was created.
    set_limits(
        &api,
        DEFAULT_TEAM_ID,
        TeamLimitsUpdate {
            max_vcpu: LimitPatch::Set(2),
            disk_mb: LimitPatch::Set(65536),
            max_length_hours: LimitPatch::Set(1),
            ..TeamLimitsUpdate::default()
        },
    )
    .await?;
    for (src, requested, expected) in [
        // Children inherit the source's timeout, capped at the limit.
        (source(2, 65536, Some(7200)), None, NewTimeout::Set(hour)),
        (source(2, 65536, None), None, NewTimeout::Set(hour)),
        (source(2, 65536, Some(60)), None, NewTimeout::UseExisting),
        (
            source(2, 65536, Some(60)),
            Some(hour),
            NewTimeout::Set(hour),
        ),
    ] {
        assert_eq!(
            api.fork_timeout(DEFAULT_TEAM_ID, &src, requested)
                .await
                .unwrap(),
            expected
        );
    }
    // Explicit requested timeout above `maxLengthHours` is rejected with 400.
    assert!(matches!(
        api.fork_timeout(DEFAULT_TEAM_ID, &source(2, 65536, Some(60)), Some(2 * hour))
            .await,
        Err(ApiError::BadRequest(_))
    ));
    // Children also take the source's vCPU and disk resources.
    for oversized in [source(4, 65536, Some(60)), source(2, 65537, Some(60))] {
        assert!(matches!(
            api.fork_timeout(DEFAULT_TEAM_ID, &oversized, None).await,
            Err(ApiError::BadRequest(_))
        ));
    }
    Ok(())
}

#[tokio::test]
async fn cold_start_wake_fork_and_proxy_auto_resume_enforce_disk_and_concurrency_limits(
) -> Result<()> {
    let (_root, api, record) = test_api(VolumeLimits::default()).await?;
    let client = Client::new(&api);

    // 1. Cold start rejects explicit diskSizeMB > diskMb (400), explicit
    // timeout > maxLengthHours (400), and concurrentSandboxes == 0 (429).
    set_limits(
        &api,
        DEFAULT_TEAM_ID,
        TeamLimitsUpdate {
            disk_mb: LimitPatch::Set(65536),
            max_length_hours: LimitPatch::Set(1),
            ..TeamLimitsUpdate::default()
        },
    )
    .await?;
    let (status, bad_disk) = client
        .send(
            TEST_API_KEY,
            Method::POST,
            "/sandboxes-cold",
            Some(json!({ "image": "ubuntu:24.04", "diskSizeMB": 131072 })),
        )
        .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{bad_disk}");
    let (status, bad_timeout) = client
        .send(
            TEST_API_KEY,
            Method::POST,
            "/sandboxes-cold",
            Some(json!({ "image": "ubuntu:24.04", "timeout": 7200 })),
        )
        .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{bad_timeout}");

    set_limits(
        &api,
        DEFAULT_TEAM_ID,
        TeamLimitsUpdate {
            concurrent_sandboxes: LimitPatch::Set(0),
            ..TeamLimitsUpdate::default()
        },
    )
    .await?;
    for (uri, payload) in [
        (
            "/sandboxes-cold",
            json!({ "image": "ubuntu:24.04", "diskSizeMB": 65536 }),
        ),
        ("/sandboxes", json!({ "templateID": record.id.to_string() })),
    ] {
        let (status, parked) = client
            .send(TEST_API_KEY, Method::POST, uri, Some(payload))
            .await?;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{uri}: {parked}");
    }

    // 2. Paused sandboxes: lowering `diskMb` below sandbox's `disk_size_mib`
    // rejects resume, connect (wake), and proxy auto-resume with 400.
    let paused_id = crate::types::SandboxId::new();
    api.orchestrator()
        .set_proxy_target_for_test(
            paused_id,
            ProxyTarget::new(Ipv4Addr::LOCALHOST),
            SandboxState::Paused,
        )
        .await;
    api.orchestrator()
        .set_auto_resume_for_test(&paused_id, true)
        .await?;
    api.orchestrator()
        .set_sandbox_team_and_resources_for_test(
            &paused_id,
            DEFAULT_TEAM_ID,
            SandboxResources {
                cpu_count: 2,
                memory_mib: 1024,
                disk_size_mib: 65536,
            },
        )
        .await?;

    set_limits(
        &api,
        DEFAULT_TEAM_ID,
        TeamLimitsUpdate {
            disk_mb: LimitPatch::Set(32768),
            concurrent_sandboxes: LimitPatch::Clear,
            ..TeamLimitsUpdate::default()
        },
    )
    .await?;
    for (uri, payload) in [
        (format!("/sandboxes/{paused_id}/resume"), json!({})),
        (
            format!("/sandboxes/{paused_id}/connect"),
            json!({ "timeout": 300 }),
        ),
    ] {
        let (status, body) = client
            .send(TEST_API_KEY, Method::POST, &uri, Some(payload))
            .await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
    }
    let id_str = paused_id.to_string();
    let (proxy_status, _, proxy_body) = client
        .send_with_headers(
            TEST_API_KEY,
            Method::GET,
            "/proxy",
            &[
                ("x-agentenv-sandbox-id", id_str.as_str()),
                ("x-agentenv-target-port", "8080"),
            ],
            None,
        )
        .await?;
    assert_eq!(proxy_status, StatusCode::BAD_REQUEST, "{proxy_body}");
    assert!(proxy_body["message"]
        .as_str()
        .unwrap_or_default()
        .contains("diskSizeMB"));

    // 3. When `concurrentSandboxes = 1` and another active non-builder sandbox
    // already holds the slot, resume, connect (wake), warm start, and proxy
    // auto-resume all return 429; paused or template_builder sandboxes do not count.
    let active_id = crate::types::SandboxId::new();
    api.orchestrator()
        .set_metadata_state_for_test(active_id, SandboxState::Running)
        .await?;
    api.orchestrator()
        .set_sandbox_team_and_resources_for_test(
            &active_id,
            DEFAULT_TEAM_ID,
            SandboxResources {
                cpu_count: 2,
                memory_mib: 1024,
                disk_size_mib: 65536,
            },
        )
        .await?;

    set_limits(
        &api,
        DEFAULT_TEAM_ID,
        TeamLimitsUpdate {
            disk_mb: LimitPatch::Set(65536),
            concurrent_sandboxes: LimitPatch::Set(1),
            ..TeamLimitsUpdate::default()
        },
    )
    .await?;
    for (uri, payload) in [
        (
            "/sandboxes".to_owned(),
            json!({ "templateID": record.id.to_string() }),
        ),
        (format!("/sandboxes/{paused_id}/resume"), json!({})),
        (
            format!("/sandboxes/{paused_id}/connect"),
            json!({ "timeout": 300 }),
        ),
    ] {
        let (status, body) = client
            .send(TEST_API_KEY, Method::POST, &uri, Some(payload))
            .await?;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{uri}: {body}");
    }
    let (proxy_status, _, proxy_body) = client
        .send_with_headers(
            TEST_API_KEY,
            Method::GET,
            "/proxy",
            &[
                ("x-agentenv-sandbox-id", id_str.as_str()),
                ("x-agentenv-target-port", "8080"),
            ],
            None,
        )
        .await?;
    assert_eq!(proxy_status, StatusCode::TOO_MANY_REQUESTS, "{proxy_body}");

    // Fork concurrency semantics: with `concurrentSandboxes = 2` and 2 active
    // sandboxes, `count = 2` (>= limit) returns 400 Bad Request, whereas
    // `count = 1` (< limit, but active + 1 > 2) returns 429 Too Many Requests.
    let second_active = crate::types::SandboxId::new();
    api.orchestrator()
        .set_metadata_state_for_test(second_active, SandboxState::Running)
        .await?;
    api.orchestrator()
        .set_sandbox_team_and_resources_for_test(
            &second_active,
            DEFAULT_TEAM_ID,
            SandboxResources {
                cpu_count: 2,
                memory_mib: 1024,
                disk_size_mib: 65536,
            },
        )
        .await?;
    set_limits(
        &api,
        DEFAULT_TEAM_ID,
        TeamLimitsUpdate {
            concurrent_sandboxes: LimitPatch::Set(2),
            ..TeamLimitsUpdate::default()
        },
    )
    .await?;
    let fork_uri = format!("/sandboxes/{active_id}/fork");
    let (status, fork_impossible) = client
        .send(
            TEST_API_KEY,
            Method::POST,
            &fork_uri,
            Some(json!({ "count": 2 })),
        )
        .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{fork_impossible}");
    let (status, fork_busy) = client
        .send(
            TEST_API_KEY,
            Method::POST,
            &fork_uri,
            Some(json!({ "count": 1 })),
        )
        .await?;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{fork_busy}");

    // Marking `second_active` as a `template_builder` frees its tenant quota slot!
    api.orchestrator()
        .set_template_builder_for_test(&second_active)
        .await?;
    let limits = api.team_limits.get_limits(DEFAULT_TEAM_ID).await?;
    let guard = api
        .team_limits
        .acquire_sandbox_quota(
            api.orchestrator().as_ref(),
            DEFAULT_TEAM_ID,
            &limits,
            &[paused_id],
            false,
        )
        .await
        .unwrap();
    drop(guard);
    Ok(())
}

#[tokio::test]
async fn admin_teams_list_reports_and_sorts_by_real_running_sandbox_counts() -> Result<()> {
    let (_root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let client = Client::new(&api);
    let alpha = api
        .meta()
        .create_team(TeamSlug::parse("alpha")?, "Alpha".into())
        .await?;
    let beta = api
        .meta()
        .create_team(TeamSlug::parse("beta")?, "Beta".into())
        .await?;

    let add_sandbox = |team_id: TeamId, state: SandboxState, builder: bool| {
        let orch = api.orchestrator();
        async move {
            let id = crate::types::SandboxId::new();
            orch.set_metadata_state_for_test(id, state).await?;
            orch.set_sandbox_team_and_resources_for_test(&id, team_id, SandboxResources::default())
                .await?;
            if builder {
                orch.set_template_builder_for_test(&id).await?;
            }
            Ok::<_, anyhow::Error>(())
        }
    };

    // Alpha: 2 active user sandboxes + 1 paused + 1 running template_builder -> count = 2.
    add_sandbox(alpha.id, SandboxState::Running, false).await?;
    add_sandbox(alpha.id, SandboxState::Resuming, false).await?;
    add_sandbox(alpha.id, SandboxState::Paused, false).await?;
    add_sandbox(alpha.id, SandboxState::Running, true).await?;
    // Beta: 1 active user sandbox -> count = 1. Admin (team 1): 0.
    add_sandbox(beta.id, SandboxState::Running, false).await?;

    let (status, desc) = client
        .send(
            TEST_API_KEY,
            Method::GET,
            "/unstable/admin/teams?sortBy=runningSandboxes&sortOrder=desc",
            None,
        )
        .await?;
    assert_eq!(status, StatusCode::OK, "{desc}");
    let items = desc["items"].as_array().unwrap();
    assert_eq!(items.len(), 3);
    assert_eq!(
        (
            &items[0]["id"],
            &items[0]["runningSandboxCount"],
            &items[1]["id"],
            &items[1]["runningSandboxCount"],
            &items[2]["id"],
            &items[2]["runningSandboxCount"],
        ),
        (
            &json!("2"),
            &json!(2),
            &json!("3"),
            &json!(1),
            &json!("1"),
            &json!(0),
        )
    );
    Ok(())
}

#[tokio::test]
async fn rps_rate_limits_enforce_list_and_delete_headers_and_fanout_dedup() -> Result<()> {
    let (_root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let client = Client::new(&api);
    let alpha_key = team_key(&api, "alpha").await?;
    let alpha_id = TeamId::new(2)?;

    let (status, _, policy) = client
        .send_with_headers(
            &alpha_key,
            Method::GET,
            "/internal/auth/fanout-policy",
            &[],
            None,
        )
        .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(policy["teamID"], "2");
    assert_eq!(policy.get("apiTeamRpsList"), Some(&serde_json::Value::Null));
    assert!((1..=5000).contains(&policy["validForMs"].as_u64().unwrap()));

    set_limits(
        &api,
        alpha_id,
        TeamLimitsUpdate {
            api_team_rps_list: LimitPatch::Set(2),
            api_team_rps_delete: LimitPatch::Set(1),
            ..TeamLimitsUpdate::default()
        },
    )
    .await?;

    let (status, _, policy) = client
        .send_with_headers(
            TEST_API_KEY,
            Method::GET,
            "/internal/auth/fanout-policy",
            &[("x-team-id", "2")],
            None,
        )
        .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(policy["teamID"], "2");
    assert_eq!(policy["apiTeamRpsList"], 2);

    // Independently admitted fan-outs skip local accounting, but not authentication.
    let issued = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)?
        .as_secs();
    let expires = issued + 60;
    let nonce = "0123456789abcdef0123456789abcdef";
    let receipt = |path: &str| {
        let mut mac = Hmac::<Sha256>::new_from_slice(TEST_API_KEY.as_bytes()).unwrap();
        mac.update(
            format!("aenv-fanout-v2\n2\nGET\n{path}\n{nonce}\n{issued}\n{expires}").as_bytes(),
        );
        format!(
            "v2.2.{nonce}.{issued}.{expires}.{}",
            hex::encode(mac.finalize().into_bytes())
        )
    };
    let token = receipt("/sandboxes");
    for (key, expected) in [
        (alpha_key.as_str(), StatusCode::OK),
        ("aenv_unknown", StatusCode::UNAUTHORIZED),
    ] {
        let (status, headers, _) = client
            .send_with_headers(
                key,
                Method::GET,
                "/sandboxes",
                &[("x-agentenv-fanout-token", token.as_str())],
                None,
            )
            .await?;
        assert_eq!(status, expected);
        assert!(!headers.contains_key("ratelimit-limit"));
    }

    // 1. `apiTeamRpsList = 2` on `GET /sandboxes`: 2 allowed, 3rd returns 429.
    let (status, headers, _) = client
        .send_with_headers(&alpha_key, Method::GET, "/sandboxes", &[], None)
        .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["ratelimit-limit"], "2");
    assert_eq!(headers["ratelimit-remaining"], "1");
    assert_eq!(headers["ratelimit-reset"], "1");
    assert!(!headers.contains_key("retry-after"));

    let (status, headers, _) = client
        .send_with_headers(&alpha_key, Method::GET, "/sandboxes", &[], None)
        .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["ratelimit-remaining"], "0");

    let (status, headers, body) = client
        .send_with_headers(&alpha_key, Method::GET, "/sandboxes", &[], None)
        .await?;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(body["code"], json!(429));
    assert_eq!(headers["ratelimit-limit"], "2");
    assert_eq!(headers["ratelimit-remaining"], "0");
    assert_eq!(headers["retry-after"], "1");

    // Even a correctly signed receipt cannot exempt a non-fan-out route.
    let volume_token = receipt("/volumes");
    let (status, headers, _) = client
        .send_with_headers(
            &alpha_key,
            Method::GET,
            "/volumes",
            &[("x-agentenv-fanout-token", volume_token.as_str())],
            None,
        )
        .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["ratelimit-remaining"], "1");

    // 2. Gateway fan-out token deduplicates multi-node sub-requests on `GET /v2/sandboxes`.
    let now_secs = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)?
        .as_secs();
    let nonce = "0123456789abcdef0123456789abcdef";
    let mut mac = Hmac::<Sha256>::new_from_slice(TEST_API_KEY.as_bytes()).unwrap();
    mac.update(format!("aenv-fanout-v1\nGET\n/v2/sandboxes\n{nonce}\n{now_secs}").as_bytes());
    let fanout_token = format!(
        "{nonce}.{now_secs}.{}",
        hex::encode(mac.finalize().into_bytes())
    );

    for _ in 0..2 {
        let (status, headers, _) = client
            .send_with_headers(
                &alpha_key,
                Method::GET,
                "/v2/sandboxes",
                &[("x-agentenv-fanout-token", fanout_token.as_str())],
                None,
            )
            .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers["ratelimit-remaining"], "1");
    }

    // 3. `apiTeamRpsDelete = 1` on `DELETE /templates/{templateID}`.
    let (status, headers, _) = client
        .send_with_headers(
            &alpha_key,
            Method::DELETE,
            "/templates/missing-1",
            &[],
            None,
        )
        .await?;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(headers["ratelimit-limit"], "1");
    assert_eq!(headers["ratelimit-remaining"], "0");

    let (status, headers, body) = client
        .send_with_headers(
            &alpha_key,
            Method::DELETE,
            "/templates/missing-2",
            &[],
            None,
        )
        .await?;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(headers["retry-after"], "1");
    Ok(())
}

#[tokio::test]
async fn multi_node_quota_coordinator_delegates_to_scheduler_grpc() -> Result<()> {
    use std::sync::Mutex as StdMutex;
    use tokio::net::TcpListener;
    use tonic::{Request as TonicRequest, Response as TonicResponse, Status as TonicStatus};

    use crate::api::team_limits::TeamQuotaCoordinator;
    use crate::proto::scheduler::{
        scheduler_server::{Scheduler, SchedulerServer},
        AcquireTeamSandboxQuotaRequest, AcquireTeamSandboxQuotaResponse, AdmitFanoutRequest,
        AdmitFanoutResponse, CheckRateLimitRequest, CheckRateLimitResponse,
        ForgetP2pArtifactRequest, ForgetP2pArtifactResponse, GetNodeRequest, GetNodeResponse,
        GetTeamSandboxCountsRequest, GetTeamSandboxCountsResponse, HeartbeatRequest,
        HeartbeatResponse, ListNodesRequest, ListNodesResponse, ListObservedNodesRequest,
        ListObservedNodesResponse, ListP2pPeersRequest, ListP2pPeersResponse, LookupNodeRequest,
        LookupNodeResponse, LookupP2pArtifactRequest, LookupP2pArtifactResponse,
        RecordAssignmentRequest, RecordAssignmentResponse, RecordP2pArtifactRequest,
        RecordP2pArtifactResponse, ReleaseTeamSandboxQuotaRequest, ReleaseTeamSandboxQuotaResponse,
        ReportSandboxEventRequest, ReportSandboxEventResponse, ScheduleRequest, ScheduleResponse,
        TeamSandboxQuotaStatus, UnregisterNodeRequest, UnregisterNodeResponse,
    };

    #[derive(Default)]
    struct MockScheduler {
        next_status: StdMutex<TeamSandboxQuotaStatus>,
        releases: StdMutex<Vec<ReleaseTeamSandboxQuotaRequest>>,
        last_dedup: StdMutex<String>,
    }

    #[tonic::async_trait]
    impl Scheduler for Arc<MockScheduler> {
        async fn admit_fanout(
            &self,
            _: TonicRequest<AdmitFanoutRequest>,
        ) -> std::result::Result<TonicResponse<AdmitFanoutResponse>, TonicStatus> {
            Err(TonicStatus::unimplemented("gateway only"))
        }

        async fn acquire_team_sandbox_quota(
            &self,
            _request: TonicRequest<AcquireTeamSandboxQuotaRequest>,
        ) -> std::result::Result<TonicResponse<AcquireTeamSandboxQuotaResponse>, TonicStatus>
        {
            let status = *self.next_status.lock().unwrap();
            Ok(TonicResponse::new(AcquireTeamSandboxQuotaResponse {
                status: status as i32,
                reservation_id: "res-42".into(),
                active_count: 2,
                message: "cluster quota decision".into(),
            }))
        }

        async fn release_team_sandbox_quota(
            &self,
            request: TonicRequest<ReleaseTeamSandboxQuotaRequest>,
        ) -> std::result::Result<TonicResponse<ReleaseTeamSandboxQuotaResponse>, TonicStatus>
        {
            self.releases.lock().unwrap().push(request.into_inner());
            Ok(TonicResponse::new(ReleaseTeamSandboxQuotaResponse {}))
        }

        async fn get_team_sandbox_counts(
            &self,
            _request: TonicRequest<GetTeamSandboxCountsRequest>,
        ) -> std::result::Result<TonicResponse<GetTeamSandboxCountsResponse>, TonicStatus> {
            Ok(TonicResponse::new(GetTeamSandboxCountsResponse {
                counts: HashMap::from([(2_i64, 7_u64)]),
            }))
        }

        async fn check_rate_limit(
            &self,
            request: TonicRequest<CheckRateLimitRequest>,
        ) -> std::result::Result<TonicResponse<CheckRateLimitResponse>, TonicStatus> {
            let inner = request.into_inner();
            *self.last_dedup.lock().unwrap() = inner.dedup_key;
            Ok(TonicResponse::new(CheckRateLimitResponse {
                allowed: false,
                limit: inner.rate_per_sec,
                remaining: 0,
                reset_after_secs: 1,
                retry_after_secs: 1,
            }))
        }

        async fn schedule(
            &self,
            _: TonicRequest<ScheduleRequest>,
        ) -> std::result::Result<TonicResponse<ScheduleResponse>, TonicStatus> {
            Err(TonicStatus::unimplemented("unused"))
        }
        async fn list_nodes(
            &self,
            _: TonicRequest<ListNodesRequest>,
        ) -> std::result::Result<TonicResponse<ListNodesResponse>, TonicStatus> {
            Err(TonicStatus::unimplemented("unused"))
        }
        async fn lookup_node(
            &self,
            _: TonicRequest<LookupNodeRequest>,
        ) -> std::result::Result<TonicResponse<LookupNodeResponse>, TonicStatus> {
            Err(TonicStatus::unimplemented("unused"))
        }
        async fn record_assignment(
            &self,
            _: TonicRequest<RecordAssignmentRequest>,
        ) -> std::result::Result<TonicResponse<RecordAssignmentResponse>, TonicStatus> {
            Err(TonicStatus::unimplemented("unused"))
        }
        async fn heartbeat(
            &self,
            _: TonicRequest<HeartbeatRequest>,
        ) -> std::result::Result<TonicResponse<HeartbeatResponse>, TonicStatus> {
            Err(TonicStatus::unimplemented("unused"))
        }
        async fn report_sandbox_event(
            &self,
            _: TonicRequest<ReportSandboxEventRequest>,
        ) -> std::result::Result<TonicResponse<ReportSandboxEventResponse>, TonicStatus> {
            Err(TonicStatus::unimplemented("unused"))
        }
        async fn list_observed_nodes(
            &self,
            _: TonicRequest<ListObservedNodesRequest>,
        ) -> std::result::Result<TonicResponse<ListObservedNodesResponse>, TonicStatus> {
            Err(TonicStatus::unimplemented("unused"))
        }
        async fn get_node(
            &self,
            _: TonicRequest<GetNodeRequest>,
        ) -> std::result::Result<TonicResponse<GetNodeResponse>, TonicStatus> {
            Err(TonicStatus::unimplemented("unused"))
        }
        async fn unregister_node(
            &self,
            _: TonicRequest<UnregisterNodeRequest>,
        ) -> std::result::Result<TonicResponse<UnregisterNodeResponse>, TonicStatus> {
            Err(TonicStatus::unimplemented("unused"))
        }
        async fn list_p2p_peers(
            &self,
            _: TonicRequest<ListP2pPeersRequest>,
        ) -> std::result::Result<TonicResponse<ListP2pPeersResponse>, TonicStatus> {
            Err(TonicStatus::unimplemented("unused"))
        }
        async fn record_p2p_artifact(
            &self,
            _: TonicRequest<RecordP2pArtifactRequest>,
        ) -> std::result::Result<TonicResponse<RecordP2pArtifactResponse>, TonicStatus> {
            Err(TonicStatus::unimplemented("unused"))
        }
        async fn forget_p2p_artifact(
            &self,
            _: TonicRequest<ForgetP2pArtifactRequest>,
        ) -> std::result::Result<TonicResponse<ForgetP2pArtifactResponse>, TonicStatus> {
            Err(TonicStatus::unimplemented("unused"))
        }
        async fn lookup_p2p_artifact(
            &self,
            _: TonicRequest<LookupP2pArtifactRequest>,
        ) -> std::result::Result<TonicResponse<LookupP2pArtifactResponse>, TonicStatus> {
            Err(TonicStatus::unimplemented("unused"))
        }
    }

    let (_root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let team = api
        .meta()
        .create_team(TeamSlug::parse("alpha")?, "Alpha".into())
        .await?;
    api.meta()
        .update_team_limits(
            team.id,
            TeamLimitsUpdate {
                concurrent_sandboxes: LimitPatch::Set(5),
                api_team_rps_list: LimitPatch::Set(10),
                ..TeamLimitsUpdate::default()
            },
        )
        .await?;

    let mock = Arc::new(MockScheduler {
        next_status: StdMutex::new(TeamSandboxQuotaStatus::Allowed),
        releases: StdMutex::new(Vec::new()),
        last_dedup: StdMutex::new(String::new()),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let incoming = futures::stream::unfold(listener, |listener| async {
        Some((listener.accept().await.map(|(socket, _)| socket), listener))
    });
    let server_mock = Arc::clone(&mock);
    let server_task = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(SchedulerServer::new(server_mock))
            .serve_with_incoming(incoming)
            .await;
    });

    let coordinator = Arc::new(TeamQuotaCoordinator::with_scheduler_endpoint_for_test(
        api.meta().clone(),
        "node-1".into(),
        &format!("http://{addr}"),
    ));
    let limits = coordinator.get_limits(team.id).await?;
    let sbx = crate::types::SandboxId::new();

    // Commit path sends `committed = true`.
    let guard = coordinator
        .acquire_sandbox_quota(api.orchestrator().as_ref(), team.id, &limits, &[sbx], false)
        .await
        .unwrap();
    guard.commit(&[sbx]).await;
    assert_eq!(mock.releases.lock().unwrap().len(), 1);
    assert!(mock.releases.lock().unwrap()[0].committed);

    // Cluster rejection surfaces as 429 Too Many Requests.
    *mock.next_status.lock().unwrap() = TeamSandboxQuotaStatus::LimitExceeded;
    let rejected = coordinator
        .acquire_sandbox_quota(api.orchestrator().as_ref(), team.id, &limits, &[sbx], false)
        .await;
    assert!(matches!(rejected, Err(ApiError::TooManyRequests(_))));

    // Cluster counts come from Scheduler.
    let counts = coordinator
        .running_sandbox_counts(api.orchestrator().as_ref())
        .await;
    assert_eq!(counts.get(&team.id).copied(), Some(7));

    // Rate-limit check forwards verified fan-out nonce to Scheduler.
    let now_secs = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)?
        .as_secs();
    let nonce = "fedcba9876543210fedcba9876543210";
    let mut mac = Hmac::<Sha256>::new_from_slice(TEST_API_KEY.as_bytes()).unwrap();
    mac.update(format!("aenv-fanout-v1\nGET\n/sandboxes\n{nonce}\n{now_secs}").as_bytes());
    let token = format!(
        "{nonce}.{now_secs}.{}",
        hex::encode(mac.finalize().into_bytes())
    );
    let mut headers = HeaderMap::new();
    headers.insert("x-agentenv-fanout-token", token.parse()?);
    let decision = coordinator
        .check_rate_limit(team.id, &Method::GET, "/sandboxes", &headers, TEST_API_KEY)
        .await?
        .context("rate limit decision")?;
    assert!(!decision.allowed);
    assert_eq!(mock.last_dedup.lock().unwrap().as_str(), nonce);

    server_task.abort();
    Ok(())
}

#[test]
fn launch_failures_keep_their_status() {
    use agentenv_http_server::apis::sandboxes::SandboxesPostResponse;

    // The limits are read from the catalog, whose outage is not a server error.
    assert!(matches!(
        launch_error_response(ApiError::ServiceUnavailable("catalog is down".into())),
        SandboxesPostResponse::Status503_ServiceUnavailable(_)
    ));
    assert!(matches!(
        launch_error_response(ApiError::bad_request("over the limit")),
        SandboxesPostResponse::Status400_BadRequest(_)
    ));
    assert!(matches!(
        launch_error_response(ApiError::TooManyRequests("concurrency limit".into())),
        SandboxesPostResponse::Status429_TooManyRequests(_)
    ));
}

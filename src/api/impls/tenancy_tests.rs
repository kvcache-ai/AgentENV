//! API-level tenancy: team management, team API keys, and cross-team isolation.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use agentenv_domain::{
    ApiKeyHash, NewApiKey, SnapshotManifest, SnapshotRecord, SnapshotSource, TeamLimits, TeamSlug,
};
use anyhow::{Context, Result};
use axum::body::{to_bytes, Body};
use http::{Method, Request, StatusCode};
use serde_json::{json, Value};
use tower::ServiceExt;
use uuid::Uuid;

use super::error::ApiError;
use super::sandbox::{launch_error_response, prepare_volume_fork_specs};
use super::template::tests::{test_api, test_api_without_template, TEST_API_KEY};
use super::ApiImpl;
use crate::orchestrator::{NewTimeout, SandboxMetadata};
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
        let mut builder = Request::builder()
            .method(method)
            .uri(uri)
            .header("host", "localhost")
            .header("x-api-key", key);
        let payload = match body {
            Some(body) => {
                builder = builder.header("content-type", "application/json");
                Body::from(body.to_string())
            }
            None => Body::empty(),
        };
        let response = self.app.clone().oneshot(builder.body(payload)?).await?;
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

    // `POST /admin/teams` creates a team in one request with an auto-incremented ID.
    let (status, created) = client
        .send(
            TEST_API_KEY,
            Method::POST,
            "/admin/teams",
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

    // `PUT /unstable/management/projects/{projectID}` reconciles name/email with 200,
    // rejects changing an existing team's slug with 400, and creates new teams with 201.
    let (status, reconciled) = client
        .send(
            TEST_API_KEY,
            Method::PUT,
            "/unstable/management/projects/2",
            Some(json!({
                "slug": "alpha",
                "name": "Alpha Team",
                "email": "team@alpha.example.com",
            })),
        )
        .await?;
    assert_eq!(status, StatusCode::OK, "{reconciled}");
    assert_eq!(reconciled["name"], json!("Alpha Team"));
    assert_eq!(reconciled["email"], json!("team@alpha.example.com"));

    let (status, _) = client
        .send(
            TEST_API_KEY,
            Method::PUT,
            "/unstable/management/projects/2",
            Some(json!({
                "slug": "renamed",
                "name": "Alpha Team",
                "email": "team@alpha.example.com",
            })),
        )
        .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);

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
            "/admin/teams",
            Some(json!({ "slug": "x", "name": "x" })),
        ),
        (Method::POST, "/unstable/admin/teams/query", Some(json!({}))),
        (Method::GET, "/unstable/admin/teams/2", None),
        (
            Method::PUT,
            "/unstable/management/projects/2",
            Some(json!({})),
        ),
        (Method::GET, "/unstable/teams/2/limits", None),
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
        .send(
            TEST_API_KEY,
            Method::POST,
            "/unstable/admin/teams/query",
            Some(json!({})),
        )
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
            Method::POST,
            "/unstable/admin/teams/query",
            Some(json!({
                "search": "alpha.example.com",
                "sortBy": "runningSandboxes",
            })),
        )
        .await?;
    assert_eq!(status, StatusCode::OK, "{filtered}");
    assert_eq!(filtered["total"], json!(1));
    assert_eq!(filtered["items"][0]["id"], json!("2"));
    assert_eq!(filtered["items"][0]["runningSandboxCount"], json!(0));

    let (status, empty_filter) = client
        .send(
            TEST_API_KEY,
            Method::POST,
            "/unstable/admin/teams/query",
            Some(json!({ "projectIds": [] })),
        )
        .await?;
    assert_eq!(
        (status, empty_filter["total"].clone()),
        (StatusCode::OK, json!(0))
    );

    // Explicit upsert advances the auto-increment sequence for subsequent POST /admin/teams.
    let (status, explicit) = client
        .send(
            TEST_API_KEY,
            Method::PUT,
            "/unstable/management/projects/5",
            Some(json!({
                "slug": "epsilon",
                "name": "Epsilon",
                "email": "eps@example.com",
            })),
        )
        .await?;
    assert_eq!(
        (status, &explicit["id"]),
        (StatusCode::CREATED, &json!("5"))
    );
    let (status, next_auto) = client
        .send(
            TEST_API_KEY,
            Method::POST,
            "/admin/teams",
            Some(json!({ "slug": "zeta", "name": "Zeta" })),
        )
        .await?;
    assert_eq!(status, StatusCode::CREATED, "{next_auto}");
    assert!(next_auto["teamID"].as_str().unwrap().parse::<i64>()? > 5);

    for (method, path, slug, expected) in [
        (Method::POST, "/admin/teams", "alpha", StatusCode::CONFLICT),
        (
            Method::POST,
            "/admin/teams",
            "Not A Slug",
            StatusCode::BAD_REQUEST,
        ),
        (
            Method::PUT,
            "/unstable/management/projects/9",
            "alpha",
            StatusCode::CONFLICT,
        ),
        (
            Method::PUT,
            "/unstable/management/projects/0",
            "valid",
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let (status, body) = client
            .send(
                TEST_API_KEY,
                method,
                path,
                Some(json!({ "slug": slug, "name": "x", "email": "x@example.com" })),
            )
            .await?;
        assert_eq!(status, expected, "{path} {slug}: {body}");
    }
    let (status, _) = client
        .send(
            TEST_API_KEY,
            Method::GET,
            &format!("/unstable/admin/teams/{}", i64::MAX),
            None,
        )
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

    // Limits use `0` for unlimited/disabled fields, reconcile via
    // `/unstable/management/projects/{projectID}/limits` (204), and read back
    // wrapped in `{"limits": ...}` for operator credentials only.
    let put_limits_path = format!("/unstable/management/projects/{team_id}/limits");
    let get_limits_path = format!("/unstable/teams/{team_id}/limits");
    let (status, initial_limits) = client
        .send(TEST_API_KEY, Method::GET, &get_limits_path, None)
        .await?;
    assert_eq!(status, StatusCode::OK, "{initial_limits}");
    assert_eq!(initial_limits["limits"]["maxVcpu"], json!(0));
    assert_eq!(initial_limits["limits"]["maxRamMb"], json!(0));
    assert_eq!(initial_limits["limits"]["maxLengthHours"], json!(0));

    let management_limits = |vcpu: i64, ram_mb: i64, hours: i64| {
        json!({
            "revision": 1,
            "concurrent_sandboxes": 0,
            "max_sandbox_length_hours": hours,
            "max_vcpu": vcpu,
            "max_ram_mb": ram_mb,
            "disk_mb": 0,
            "concurrent_template_builds": 0,
            "events_ttl_days": 0,
            "default_free_disk_size_mb": 0,
            "max_free_disk_size_mb": 0,
            "api_team_rps_list": 0,
            "api_team_rps_delete": 0,
            "max_secrets": 0,
        })
    };
    let (status, _) = client
        .send(
            TEST_API_KEY,
            Method::PUT,
            &put_limits_path,
            Some(management_limits(2, 4096, 1)),
        )
        .await?;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let (status, stored) = client
        .send(TEST_API_KEY, Method::GET, &get_limits_path, None)
        .await?;
    assert_eq!(status, StatusCode::OK, "{stored}");
    assert_eq!(stored["limits"]["maxVcpu"], json!(2));
    assert_eq!(stored["limits"]["maxRamMb"], json!(4096));
    assert_eq!(stored["limits"]["maxLengthHours"], json!(1));
    assert_eq!(stored["limits"]["concurrentSandboxes"], json!(0));

    // Negative limits are rejected with 400; `0` clears enforced limits.
    let (status, _) = client
        .send(
            TEST_API_KEY,
            Method::PUT,
            &put_limits_path,
            Some(management_limits(-1, 4096, 1)),
        )
        .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = client
        .send(
            TEST_API_KEY,
            Method::PUT,
            &put_limits_path,
            Some(management_limits(0, 0, 0)),
        )
        .await?;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(
        api.meta()
            .get_team_limits(agentenv_domain::TeamId::new(2)?)
            .await?,
        TeamLimits::default()
    );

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
        .send(
            &admin_team_key,
            Method::POST,
            "/unstable/admin/teams/query",
            Some(json!({})),
        )
        .await?;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = client
        .send(&admin_team_key, Method::GET, &get_limits_path, None)
        .await?;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = client
        .send(TEST_API_KEY, Method::DELETE, &admin_ext_path, None)
        .await?;
    assert_eq!(status, StatusCode::NO_CONTENT);

    // Banning accepts both `{"reason"}` (AgentENV CLI) and an empty body with
    // no Content-Type header (E2B standard PUT); an admin team cannot be banned.
    let ban_path = format!("/unstable/admin/teams/{team_id}/ban");
    let (status, ban_result) = client
        .send(
            TEST_API_KEY,
            Method::PUT,
            &ban_path,
            Some(json!({ "reason": "billing" })),
        )
        .await?;
    assert_eq!(status, StatusCode::OK, "{ban_result}");
    assert_eq!(
        ban_result,
        json!({
            "teamID": "2",
            "sandboxesKilled": 0,
            "sandboxesFailedToKill": 0,
            "buildsCancelled": 0,
            "buildsFailedToCancel": 0,
        })
    );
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

    let (status, _) = client
        .send(TEST_API_KEY, Method::DELETE, &ban_path, None)
        .await?;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, unbanned_view) = client
        .send(TEST_API_KEY, Method::GET, "/unstable/admin/teams/2", None)
        .await?;
    assert_eq!(
        (
            status,
            &unbanned_view["isBanned"],
            unbanned_view.get("blockedReason")
        ),
        (StatusCode::OK, &json!(false), None)
    );
    let unbanned_key = create_key(&client, team_id).await?;
    let (status, _) = client
        .send(&unbanned_key, Method::GET, "/sandboxes", None)
        .await?;
    assert_eq!(status, StatusCode::OK);

    // Body-less E2B PUT with no Content-Type header also bans the team cleanly.
    let (status, _) = client
        .send(TEST_API_KEY, Method::PUT, &ban_path, None)
        .await?;
    assert_eq!(status, StatusCode::OK);
    let (status, empty_reason_view) = client
        .send(TEST_API_KEY, Method::GET, "/unstable/admin/teams/2", None)
        .await?;
    assert_eq!(
        (
            status,
            &empty_reason_view["isBanned"],
            empty_reason_view.get("blockedReason")
        ),
        (StatusCode::OK, &json!(true), None)
    );
    let (status, _) = client
        .send(TEST_API_KEY, Method::DELETE, &ban_path, None)
        .await?;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let (status, _) = client
        .send(
            TEST_API_KEY,
            Method::PUT,
            &format!("/unstable/admin/teams/{DEFAULT_TEAM_ID}/ban"),
            None,
        )
        .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    Ok(())
}

#[tokio::test]
async fn team_limits_cap_new_sandboxes() -> Result<()> {
    let (_root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let team = api
        .meta()
        .create_team(TeamSlug::parse("limited")?, "Limited".into())
        .await?;
    let resources = |cpu_count, memory_mib| SandboxResources {
        cpu_count,
        memory_mib,
        disk_size_mib: 0,
    };
    let hour = Some(Duration::from_secs(3600));
    // Unset limits do not apply.
    api.check_team_limits(team.id, resources(64, 1 << 20), None)
        .await
        .unwrap();

    api.meta()
        .put_team_limits(
            team.id,
            TeamLimits {
                max_vcpu: Some(2),
                max_ram_mb: Some(4096),
                max_length_hours: Some(1),
            },
        )
        .await?;
    api.check_team_limits(team.id, resources(2, 4096), hour)
        .await
        .unwrap();
    for (resources, timeout) in [
        (resources(3, 1024), hour),
        (resources(1, 4097), hour),
        (resources(1, 1024), Some(Duration::from_secs(3601))),
    ] {
        assert!(matches!(
            api.check_team_limits(team.id, resources, timeout).await,
            Err(ApiError::BadRequest(_))
        ));
    }
    // Limits are per team.
    api.check_team_limits(DEFAULT_TEAM_ID, resources(64, 1 << 20), None)
        .await
        .unwrap();
    Ok(())
}

#[tokio::test]
async fn team_limits_cap_later_timeouts() -> Result<()> {
    let (_root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let two_hours = Some(Duration::from_secs(7200));
    // Unset limits leave the requested timeout, and the default, unchanged.
    assert_eq!(
        api.cap_timeout(DEFAULT_TEAM_ID, two_hours).await.unwrap(),
        two_hours
    );
    assert_eq!(api.cap_timeout(DEFAULT_TEAM_ID, None).await.unwrap(), None);

    api.meta()
        .put_team_limits(
            DEFAULT_TEAM_ID,
            TeamLimits {
                max_length_hours: Some(1),
                ..TeamLimits::default()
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

    // Setting a running sandbox's timeout beyond the limit stores the limit.
    let sandbox_id = crate::types::SandboxId::new();
    api.orchestrator()
        .set_metadata_state_for_test(sandbox_id, crate::orchestrator::SandboxState::Running)
        .await
        .unwrap();
    let (status, _) = Client::new(&api)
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
        .await
        .unwrap()
        .unwrap();
    assert_eq!(metadata.timeout, hour);
    Ok(())
}

#[tokio::test]
async fn team_limits_cap_template_builds() -> Result<()> {
    let (_root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let client = Client::new(&api);
    api.meta()
        .put_team_limits(
            DEFAULT_TEAM_ID,
            TeamLimits {
                max_vcpu: Some(2),
                max_ram_mb: Some(1024),
                ..TeamLimits::default()
            },
        )
        .await?;

    // A build boots a VM of the requested size, so it is held to the limits.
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
    // An image build has no sandbox resources to check.
    let image = json!({ "imageOnly": true, "name": "web" });
    let (status, answer) = client
        .send(TEST_API_KEY, Method::POST, "/v3/templates", Some(image))
        .await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{answer}");
    Ok(())
}

#[tokio::test]
async fn team_limits_cap_forks() -> Result<()> {
    let (_root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let source = |cpu_count, timeout_secs: Option<u64>| SandboxMetadata {
        resources: SandboxResources {
            cpu_count,
            memory_mib: 1024,
            disk_size_mib: 0,
        },
        timeout: timeout_secs.map(Duration::from_secs),
        ..Default::default()
    };
    let hour = Duration::from_secs(3600);
    // Unset limits leave a fork with its source's resources and timeout.
    assert_eq!(
        api.fork_timeout(DEFAULT_TEAM_ID, &source(64, Some(7200)), None)
            .await
            .unwrap(),
        NewTimeout::UseExisting
    );

    // The limits may have been lowered since the source was created.
    api.meta()
        .put_team_limits(
            DEFAULT_TEAM_ID,
            TeamLimits {
                max_vcpu: Some(2),
                max_length_hours: Some(1),
                ..TeamLimits::default()
            },
        )
        .await?;
    for (source, requested, expected) in [
        // Children inherit the source's timeout, capped at the limit.
        (source(2, Some(7200)), None, NewTimeout::Set(hour)),
        (source(2, None), None, NewTimeout::Set(hour)),
        (source(2, Some(60)), None, NewTimeout::UseExisting),
        (source(2, Some(60)), Some(2 * hour), NewTimeout::Set(hour)),
    ] {
        assert_eq!(
            api.fork_timeout(DEFAULT_TEAM_ID, &source, requested)
                .await
                .unwrap(),
            expected
        );
    }
    // Children also take the source's resources.
    let oversized = source(4, Some(60));
    assert!(matches!(
        api.fork_timeout(DEFAULT_TEAM_ID, &oversized, None).await,
        Err(ApiError::BadRequest(_))
    ));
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
}

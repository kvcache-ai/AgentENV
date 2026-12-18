//! API-level tenancy: team management, team API keys, and cross-team isolation.

use std::sync::Arc;
use std::time::Duration;

use agentenv_domain::{
    ApiKeyHash, NewApiKey, SnapshotManifest, SnapshotRecord, SnapshotSource, TeamLimits, TeamSlug,
};
use anyhow::Result;
use axum::body::{to_bytes, Body};
use http::{Method, Request, StatusCode};
use serde_json::{json, Value};
use tower::ServiceExt;
use uuid::Uuid;

use super::error::ApiError;
use super::template::tests::{test_api, test_api_without_template, TEST_API_KEY};
use super::ApiImpl;
use crate::types::{SandboxResources, ADMIN_TEAM_ID};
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
async fn team_key(api: &ApiImpl, slug: &str) -> Result<String> {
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

    let (status, updated) = client
        .send(TEST_API_KEY, Method::PATCH, &template, publish(true))
        .await?;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["names"], json!(["admin/test-template"]));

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
        .register_snapshot(ADMIN_TEAM_ID, unnamed, Vec::new())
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
            ADMIN_TEAM_ID,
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
        .register_snapshot(ADMIN_TEAM_ID, snapshot, Vec::new())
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
        .register_snapshot(ADMIN_TEAM_ID, snapshot, Vec::new())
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
// ---- team management (admin API and limits) ----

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
async fn admin_api_manages_teams_keys_and_limits() -> Result<()> {
    let (_root, api) = test_api_without_template(VolumeLimits::default()).await?;
    let client = Client::new(&api);
    let (status, team) = client
        .send(
            TEST_API_KEY,
            Method::POST,
            "/admin/teams",
            Some(json!({ "slug": "alpha", "name": "Alpha" })),
        )
        .await?;
    assert_eq!(status, StatusCode::CREATED, "{team}");
    assert_eq!(team["isAdmin"], json!(false));
    let team_id = team["teamID"].as_str().unwrap().to_owned();
    let key = create_key(&client, &team_id).await?;
    assert!(key.starts_with("e2b_") && key.len() == 44, "{key}");

    // The issued key authenticates as its team, but not on operator routes.
    let (status, sandboxes) = client.send(&key, Method::GET, "/sandboxes", None).await?;
    assert_eq!((status, sandboxes), (StatusCode::OK, json!([])));
    for path in ["/admin/teams", "/nodes"] {
        let (status, _) = client.send(&key, Method::GET, path, None).await?;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}");
    }

    let (status, teams) = client
        .send(TEST_API_KEY, Method::GET, "/admin/teams", None)
        .await?;
    assert_eq!(status, StatusCode::OK);
    assert!(has_id(&teams, "slug", "admin") && has_id(&teams, "slug", "alpha"));
    for (slug, expected) in [
        ("alpha", StatusCode::CONFLICT),
        ("Not A Slug", StatusCode::BAD_REQUEST),
    ] {
        let (status, body) = client
            .send(
                TEST_API_KEY,
                Method::POST,
                "/admin/teams",
                Some(json!({ "slug": slug, "name": "x" })),
            )
            .await?;
        assert_eq!(status, expected, "{slug}: {body}");
    }
    let (status, _) = client
        .send(
            TEST_API_KEY,
            Method::GET,
            &format!("/admin/teams/{}", i64::MAX),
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
    assert_eq!(keys[0]["mask"]["maskedValuePrefix"], json!(&key[4..6]));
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

    let limits_path = format!("/admin/teams/{team_id}/limits");
    let limits = json!({ "maxVcpu": 2, "maxRamMb": 4096, "maxLengthHours": 1 });
    let (status, _) = client
        .send(
            TEST_API_KEY,
            Method::PUT,
            &limits_path,
            Some(limits.clone()),
        )
        .await?;
    assert_eq!(status, StatusCode::OK);
    let (status, stored) = client
        .send(TEST_API_KEY, Method::GET, &limits_path, None)
        .await?;
    assert_eq!((status, stored), (StatusCode::OK, limits));
    // Limits must be positive; a limit left out of the request no longer applies.
    for (body, expected) in [
        (json!({ "maxVcpu": 0 }), StatusCode::BAD_REQUEST),
        (json!({}), StatusCode::OK),
    ] {
        let (status, _) = client
            .send(TEST_API_KEY, Method::PUT, &limits_path, Some(body))
            .await?;
        assert_eq!(status, expected);
    }
    let (status, stored) = client
        .send(TEST_API_KEY, Method::GET, &limits_path, None)
        .await?;
    assert_eq!((status, stored), (StatusCode::OK, json!({})));

    // Keys of an admin team have the admin key's rights.
    let team_path = format!("/admin/teams/{team_id}");
    let (status, team) = client
        .send(
            TEST_API_KEY,
            Method::PATCH,
            &team_path,
            Some(json!({ "isAdmin": true })),
        )
        .await?;
    assert_eq!((status, &team["isAdmin"]), (StatusCode::OK, &json!(true)));
    let admin_team_key = create_key(&client, &team_id).await?;
    let (status, _) = client
        .send(&admin_team_key, Method::GET, "/admin/teams", None)
        .await?;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = client
        .send(
            TEST_API_KEY,
            Method::PATCH,
            &team_path,
            Some(json!({ "isAdmin": false })),
        )
        .await?;
    assert_eq!(status, StatusCode::OK);

    // A banned team's keys are rejected; an admin team cannot be banned.
    let ban = json!({ "isBanned": true, "blockedReason": "billing" });
    let (status, team) = client
        .send(
            TEST_API_KEY,
            Method::PATCH,
            &format!("/admin/teams/{team_id}"),
            Some(ban.clone()),
        )
        .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        (&team["isBanned"], &team["blockedReason"]),
        (&json!(true), &json!("billing"))
    );
    let banned_key = create_key(&client, &team_id).await?;
    let (status, _) = client
        .send(&banned_key, Method::GET, "/sandboxes", None)
        .await?;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = client
        .send(
            TEST_API_KEY,
            Method::PATCH,
            &format!("/admin/teams/{ADMIN_TEAM_ID}"),
            Some(ban),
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
    api.check_team_limits(ADMIN_TEAM_ID, resources(64, 1 << 20), None)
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
        api.cap_timeout(ADMIN_TEAM_ID, two_hours).await.unwrap(),
        two_hours
    );
    assert_eq!(api.cap_timeout(ADMIN_TEAM_ID, None).await.unwrap(), None);

    api.meta()
        .put_team_limits(
            ADMIN_TEAM_ID,
            TeamLimits {
                max_length_hours: Some(1),
                ..TeamLimits::default()
            },
        )
        .await?;
    let hour = Some(Duration::from_secs(3600));
    let minute = Some(Duration::from_secs(60));
    assert_eq!(
        api.cap_timeout(ADMIN_TEAM_ID, two_hours).await.unwrap(),
        hour
    );
    assert_eq!(
        api.cap_timeout(ADMIN_TEAM_ID, minute).await.unwrap(),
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

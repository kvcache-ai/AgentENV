use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use agentenv_domain::{
    ApiKeyHash, ApiKeyIdentity, BuildErrorReason, BuildJobTransition, BuildStatus, BuildTarget,
    ExternalLayer, ImageTag, LayerRef, LimitPatch, ManagedLayerRef, NewApiKey, PublishedImage,
    ResourceKind, SandboxResources, Scope, SnapshotAlias, SnapshotConfig, SnapshotId,
    SnapshotListCursor, SnapshotListFilter, SnapshotManifest, SnapshotPlacement, SnapshotRecord,
    SnapshotSource, SnapshotVolume, TeamBan, TeamId, TeamLimits, TeamLimitsUpdate, TeamRecord,
    TeamRef, TeamSlug, TeamUpdate, VolumeLeaseOp, VolumeMode, VolumeRecord, VolumeStatus,
    DEFAULT_TEAM_ID,
};
use agentenv_metadata::{
    transport, DatabaseConfig, GcStorage, MetaClient, MetaError, MetaServer, SnapshotEntry,
    SnapshotState, TemplateEntry,
};
use anyhow::{Context, Result};
use async_trait::async_trait;
use serde_json::json;
use sqlx::{ConnectOptions, Connection};
use uuid::Uuid;

const ADMIN: Scope = Scope::DEFAULT_TEAM;
const RPC_TOKEN: &str = "metadata-test-token-0123456789abcdef";

#[derive(Default)]
struct RecordingGcStorage {
    deleted_snapshots: Mutex<Vec<SnapshotId>>,
    deleted_layers: Mutex<Vec<String>>,
    failing_layers: Mutex<BTreeSet<String>>,
}

impl RecordingGcStorage {
    fn take_snapshots(&self) -> Vec<SnapshotId> {
        std::mem::take(&mut *self.deleted_snapshots.lock().unwrap())
    }

    fn take_layers(&self) -> Vec<String> {
        std::mem::take(&mut *self.deleted_layers.lock().unwrap())
    }

    fn fail_layer(&self, digest: &str) {
        self.failing_layers
            .lock()
            .unwrap()
            .insert(digest.to_owned());
    }

    fn clear_failing_layer(&self, digest: &str) {
        self.failing_layers.lock().unwrap().remove(digest);
    }
}

#[async_trait]
impl GcStorage for RecordingGcStorage {
    async fn delete_snapshot(&self, id: &SnapshotId) -> Result<()> {
        self.deleted_snapshots.lock().unwrap().push(id.clone());
        Ok(())
    }

    async fn delete_layers(&self, digests: &[String]) -> Vec<Result<()>> {
        digests
            .iter()
            .map(|digest| {
                if self.failing_layers.lock().unwrap().contains(digest) {
                    anyhow::bail!("injected delete failure for {digest}");
                }
                self.deleted_layers.lock().unwrap().push(digest.clone());
                Ok(())
            })
            .collect()
    }
}

async fn sql_rows(database: &DatabaseConfig, statement: &str) -> Result<Vec<String>> {
    let query = sqlx::AssertSqlSafe(statement);
    match database {
        DatabaseConfig::Postgres { url } => {
            let mut connection = sqlx::PgConnection::connect(url).await?;
            Ok(sqlx::query_scalar(query).fetch_all(&mut connection).await?)
        }
        DatabaseConfig::Sqlite { path } => {
            let mut connection = sqlx::sqlite::SqliteConnectOptions::new()
                .filename(path)
                .connect()
                .await?;
            Ok(sqlx::query_scalar(query).fetch_all(&mut connection).await?)
        }
    }
}

async fn layer_state(database: &DatabaseConfig, uuid: &str) -> Result<Option<String>> {
    Ok(sql_rows(
        database,
        &format!("SELECT state FROM layers WHERE uuid = '{uuid}'"),
    )
    .await?
    .into_iter()
    .next())
}

fn layer(digit: char) -> ManagedLayerRef {
    ManagedLayerRef {
        uuid: Some(SnapshotId::generate().to_string()),
        digest: format!("sha256:{}", digit.to_string().repeat(64)),
        size: 4096,
    }
}

fn now_unix_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn snapshot(rootfs_layers: Vec<LayerRef>) -> SnapshotRecord {
    let now = now_unix_ms();
    SnapshotRecord::new(
        SnapshotId::generate(),
        SnapshotPlacement::Distributed,
        None,
        SnapshotConfig {
            source: SnapshotSource::Sandbox {
                source_sandbox_id: "sandbox-source".into(),
                source_sandbox_metadata: None,
            },
            ..SnapshotConfig::mock()
        },
        Some(SnapshotManifest {
            rootfs_layers,
            ..SnapshotManifest::mock()
        }),
        now,
    )
}

fn promoted_record(local: &SnapshotRecord, committed: SnapshotManifest) -> SnapshotRecord {
    let mut record = local.clone();
    record.snapshot_type = SnapshotPlacement::Distributed;
    record.owner_node_id = None;
    record.updated_at_unix_ms += 1000;
    record.manifest = Some(committed);
    record
}

#[tokio::test]
async fn list_templates_pages_builds_and_published_snapshots() -> Result<()> {
    let root = tempfile::tempdir()?;
    let sqlite = DatabaseConfig::Sqlite {
        path: root.path().join("metadata.sqlite3"),
    };
    Box::pin(exercise_list_templates(&sqlite)).await?;
    if let Ok(url) = std::env::var("AENV_TEST_DATABASE_URL") {
        Box::pin(exercise_list_templates(&DatabaseConfig::Postgres { url })).await?;
    }
    Ok(())
}

async fn exercise_list_templates(database: &DatabaseConfig) -> Result<()> {
    database.migrate().await?;
    let client = transport::embedded(MetaServer::open(database).await?);
    // A new team each run keeps the list to this run's templates, also in a
    // PostgreSQL database that other tests share.
    let suffix = Uuid::now_v7().simple().to_string();
    let team = create_team(&client, "t", &suffix).await?.id;
    let scope = Scope::of_owner(team);
    let target = BuildTarget::Template {
        alias: Some(SnapshotAlias::parse("demo")?),
        resources: SandboxResources::default(),
    };

    let failed = SnapshotId::generate();
    let failed_record = client
        .create_build_job(team, failed.clone(), target.clone())
        .await?;
    client
        .update_build_job(
            failed.clone(),
            BuildJobTransition::Start {
                owner_node_id: Some("node-a".into()),
            },
        )
        .await?;
    client
        .update_build_job(
            failed.clone(),
            BuildJobTransition::Fail {
                reason: BuildErrorReason::new("bad Dockerfile"),
            },
        )
        .await?;

    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let published = SnapshotId::generate();
    let published_record = client
        .create_build_job(team, published.clone(), target.clone())
        .await?;
    client
        .update_build_job(
            published.clone(),
            BuildJobTransition::Start {
                owner_node_id: Some("node-a".into()),
            },
        )
        .await?;
    // Publication lands before the job reports ready.
    client
        .register_snapshot(
            team,
            SnapshotRecord::new(
                published.clone(),
                SnapshotPlacement::Distributed,
                Some(SnapshotAlias::parse("demo")?),
                SnapshotConfig {
                    source: SnapshotSource::Template,
                    ..SnapshotConfig::mock()
                },
                Some(SnapshotManifest::mock()),
                now_unix_ms(),
            ),
            Vec::new(),
        )
        .await?;

    // Image jobs never appear in the template list.
    client
        .create_build_job(
            team,
            SnapshotId::generate(),
            BuildTarget::Image {
                name: "app".into(),
                tags: vec!["latest".into()],
            },
        )
        .await?;

    let all = client.list_templates(scope, None, None).await?;
    assert_eq!(all.len(), 2);
    assert!(matches!(&all[0], TemplateEntry::Snapshot(entry)
        if entry.id == published
            && entry.created_at_unix_ms == published_record.created_at_unix_ms));
    assert!(
        matches!(&all[1], TemplateEntry::Build { id, status: BuildStatus::Error, created_at_unix_ms, .. }
        if *id == failed && *created_at_unix_ms == failed_record.created_at_unix_ms)
    );

    let first = client.list_templates(scope, None, Some(1)).await?;
    assert_eq!(first.len(), 1);
    let cursor = match &first[0] {
        TemplateEntry::Snapshot(entry) => SnapshotListCursor {
            created_at_unix_ms: entry.created_at_unix_ms,
            snapshot_id: entry.id.clone(),
        },
        TemplateEntry::Build {
            id,
            created_at_unix_ms,
            ..
        } => SnapshotListCursor {
            created_at_unix_ms: *created_at_unix_ms,
            snapshot_id: id.clone(),
        },
    };
    let second = client.list_templates(scope, Some(cursor), Some(1)).await?;
    assert_eq!(second.len(), 1);
    assert!(matches!(&second[0], TemplateEntry::Build { id, .. } if *id == failed));

    client
        .update_build_job(
            published.clone(),
            BuildJobTransition::Finish { image_digest: None },
        )
        .await?;
    assert_eq!(client.list_templates(scope, None, None).await?.len(), 2);

    // Another team lists none of them.
    let other = create_team(&client, "u", &suffix).await?.id;
    assert!(client
        .list_templates(Scope::of_owner(other), None, None)
        .await?
        .is_empty());
    Ok(())
}

#[tokio::test]
async fn published_snapshots_and_unified_resources_survive_reopen() -> Result<()> {
    let root = tempfile::tempdir()?;
    let sqlite = DatabaseConfig::Sqlite {
        path: root.path().join("metadata.sqlite3"),
    };
    Box::pin(exercise_directory(&sqlite)).await?;
    if let Ok(url) = std::env::var("AENV_TEST_DATABASE_URL") {
        Box::pin(exercise_directory(&DatabaseConfig::Postgres { url })).await?;
    }
    Ok(())
}

async fn exercise_directory(database: &DatabaseConfig) -> Result<()> {
    database.migrate().await?;
    let server = MetaServer::open(database).await?;
    let client = transport::embedded(server.clone());
    let register = |record: SnapshotRecord| {
        Box::pin(client.register_snapshot(DEFAULT_TEAM_ID, record, Vec::new()))
    };

    let [base, left, right] = [layer('a'), layer('b'), layer('c')];
    let external = LayerRef::External(ExternalLayer {
        digest: format!("sha256:{}", "e".repeat(64)),
        size: 4096,
        repo_blob_url: "https://registry.example/v2/image/blobs".into(),
    });
    let mut first = snapshot(vec![
        LayerRef::Managed(base.clone()),
        external,
        LayerRef::Managed(left.clone()),
    ]);
    let alias = format!("snap_{}", first.id);
    first.alias = Some(SnapshotAlias::parse(&alias)?);
    let source_sandbox_id = "sandbox-source-one";
    first.config.source = SnapshotSource::Sandbox {
        source_sandbox_id: source_sandbox_id.into(),
        source_sandbox_metadata: None,
    };
    let mut second = snapshot(vec![
        LayerRef::Managed(base.clone()),
        LayerRef::Managed(right.clone()),
    ]);
    second.created_at_unix_ms = first.created_at_unix_ms;
    second.updated_at_unix_ms = first.updated_at_unix_ms;
    second.alias = Some(SnapshotAlias::parse(&format!("snap-{}", second.id))?);

    let (published_left, published_right) =
        tokio::join!(register(first.clone()), register(second.clone()),);
    published_left?;
    published_right?;
    let base_id = base.uuid.as_deref().unwrap();
    for (record, head) in [(&first, &left), (&second, &right)] {
        let chain = sql_rows(
            database,
            &format!(
                "SELECT CAST(tip.uuid AS TEXT) || '/' || COALESCE(CAST(tip.managed_parent_uuid AS TEXT), '')
                 FROM layer_heads h JOIN layers tip ON tip.uuid = h.layer_uuid
                 WHERE h.owner_kind = 'snapshot' AND h.owner_id = '{}' AND NOT h.released",
                record.id
            ),
        )
        .await?;
        let head_id = head.uuid.as_deref().unwrap();
        assert_eq!(chain, [format!("{head_id}/{base_id}")]);
    }

    let mut alias_conflict = first.clone();
    alias_conflict.id = SnapshotId::generate();
    assert!(matches!(
        register(alias_conflict.clone()).await,
        Err(MetaError::AliasConflict { existing, .. }) if existing == first.id
    ));

    // A non-available parent must roll back the new snapshot as well.
    sql_rows(
        database,
        &format!("UPDATE layers SET state = 'deleting' WHERE uuid = '{base_id}' RETURNING state"),
    )
    .await?;
    let blocked = snapshot(vec![LayerRef::Managed(base), LayerRef::Managed(layer('d'))]);
    assert!(matches!(
        register(blocked.clone()).await,
        Err(MetaError::Unavailable { .. })
    ));
    assert!(client
        .get_snapshot(ADMIN, blocked.id.to_string())
        .await?
        .is_none());

    let mut local = snapshot(Vec::new());
    local.snapshot_type = SnapshotPlacement::Local;
    local.owner_node_id = Some("node-one".into());
    local.manifest = None;
    local.created_at_unix_ms = first.created_at_unix_ms + 1;
    local.updated_at_unix_ms = local.created_at_unix_ms;
    register(local.clone()).await?;
    let blocked_promotion = promoted_record(&local, first.manifest.clone().unwrap());
    assert!(matches!(
        client
            .promote_snapshot(ADMIN, blocked_promotion, Vec::new())
            .await,
        Err(MetaError::Unavailable { .. })
    ));
    drop(client);
    server.close().await;

    let server = MetaServer::open(database).await?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?.to_string();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let serving = tokio::spawn(transport::serve_tcp(
        listener,
        server.clone(),
        RPC_TOKEN,
        async move {
            let _ = stopped.await;
            Ok(())
        },
    ));
    let client = transport::connect(&address, RPC_TOKEN).await?;
    assert!(transport::connect(&address, "wrong-token").await.is_err());
    let register = |record: SnapshotRecord| {
        Box::pin(client.register_snapshot(DEFAULT_TEAM_ID, record, Vec::new()))
    };
    let entry = client.get_snapshot(ADMIN, alias.clone()).await?.unwrap();
    assert_eq!(
        entry,
        SnapshotEntry::from_record(&first, TeamRef::default_team())
    );

    let source_filter = SnapshotListFilter::sandbox_snapshots(Some(source_sandbox_id.into()), None);
    let mut distributed_ids = [&first.id, &second.id];
    distributed_ids.sort_unstable();
    for (filter, expected) in [
        (
            SnapshotListFilter::default(),
            vec![&local.id, distributed_ids[0], distributed_ids[1]],
        ),
        (
            SnapshotListFilter {
                alias: Some(alias.clone()),
                ..SnapshotListFilter::default()
            },
            vec![&first.id],
        ),
        (
            SnapshotListFilter::sandbox_snapshots(None, Some(alias)),
            vec![&first.id],
        ),
        (
            SnapshotListFilter::sandbox_snapshots(None, Some(second.id.to_string())),
            vec![&second.id],
        ),
        (
            SnapshotListFilter::sandbox_snapshots(
                None,
                Some(second.id.as_uuid().simple().to_string()),
            ),
            vec![],
        ),
        (source_filter.clone(), vec![&first.id]),
        (
            SnapshotListFilter {
                snapshot_id_or_alias: Some(second.id.to_string()),
                ..source_filter
            },
            vec![],
        ),
        (
            SnapshotListFilter {
                sources: Some(vec![]),
                ..SnapshotListFilter::default()
            },
            vec![],
        ),
        (
            SnapshotListFilter {
                source_sandbox_id: Some("\0".into()),
                ..SnapshotListFilter::default()
            },
            vec![],
        ),
        (
            SnapshotListFilter {
                cursor: Some(SnapshotListCursor {
                    created_at_unix_ms: local.created_at_unix_ms,
                    snapshot_id: local.id.clone(),
                }),
                limit: Some(1),
                ..SnapshotListFilter::default()
            },
            vec![distributed_ids[0]],
        ),
        (
            SnapshotListFilter {
                cursor: Some(SnapshotListCursor {
                    created_at_unix_ms: first.created_at_unix_ms,
                    snapshot_id: distributed_ids[0].clone(),
                }),
                ..SnapshotListFilter::default()
            },
            vec![distributed_ids[1]],
        ),
    ] {
        let listed = client.list_snapshots(ADMIN, filter).await?;
        assert_eq!(
            listed.iter().map(|entry| &entry.id).collect::<Vec<_>>(),
            expected
        );
    }

    let entry = client
        .get_snapshot(ADMIN, local.id.to_string())
        .await?
        .unwrap();
    assert_eq!(
        entry,
        SnapshotEntry::from_record(&local, TeamRef::default_team())
    );
    Box::pin(exercise_lifecycle(&client, &server, database, &local)).await?;
    client.retire_snapshot(ADMIN, first.id.clone()).await?;
    let listed = client
        .list_snapshots(ADMIN, SnapshotListFilter::default())
        .await?;
    assert!(!listed.iter().any(|entry| entry.id == first.id));
    assert!(listed.iter().any(|entry| entry.id == second.id));

    let mut replacement = snapshot(Vec::new());
    replacement.alias = first.alias.clone();
    register(replacement.clone()).await?;
    client.retire_snapshot(ADMIN, first.id.clone()).await?;
    assert_eq!(
        client
            .get_snapshot(ADMIN, replacement.alias.as_ref().unwrap().to_string())
            .await?
            .unwrap()
            .id,
        replacement.id
    );

    Box::pin(exercise_unified_resources(&client, database)).await?;

    let _ = stop.send(());
    serving.await??;
    server.close().await;
    Ok(())
}

async fn exercise_lifecycle(
    client: &MetaClient,
    server: &MetaServer,
    database: &DatabaseConfig,
    local: &SnapshotRecord,
) -> Result<()> {
    let register = |record: SnapshotRecord| {
        Box::pin(client.register_snapshot(DEFAULT_TEAM_ID, record, Vec::new()))
    };
    let head = layer('f');
    let content = SnapshotManifest {
        memory_layers: vec![head.clone()],
        ..SnapshotManifest::mock()
    };
    let mut target = promoted_record(local, content.clone());
    target.alias = Some(SnapshotAlias::parse(&format!("promoted-{}", local.id))?);
    let expected = target.clone();
    let promote =
        |record: SnapshotRecord| Box::pin(client.promote_snapshot(ADMIN, record, Vec::new()));
    let retire = |id: &SnapshotId| client.retire_snapshot(ADMIN, id.clone());

    let entry = promote(target.clone()).await?.unwrap();
    let mut retry_target = target.clone();
    retry_target.updated_at_unix_ms += 500;
    retry_target.config.source = SnapshotSource::Sandbox {
        source_sandbox_id: "retry-source-ignored".into(),
        source_sandbox_metadata: None,
    };
    retry_target
        .manifest
        .as_mut()
        .unwrap()
        .memory_layers
        .push(layer('0'));
    let retry = promote(retry_target).await?.unwrap();
    assert_eq!(entry, retry);
    assert_eq!(
        retry,
        SnapshotEntry::from_record(&expected, TeamRef::default_team())
    );
    let mut changed_alias = target.clone();
    changed_alias.alias = Some(SnapshotAlias::parse(&format!("other-{}", local.id))?);
    assert!(matches!(
        promote(changed_alias).await,
        Err(MetaError::SnapshotConflict { .. })
    ));

    retire(&local.id).await?;
    retire(&local.id).await?;
    assert!(matches!(
        promote(target).await,
        Err(MetaError::Unavailable { .. })
    ));
    let heads = format!(
        "SELECT CAST(layer_uuid AS TEXT) FROM layer_heads WHERE owner_kind = 'snapshot' AND owner_id = '{}'",
        local.id
    );
    assert_eq!(sql_rows(database, &heads).await?, [head.uuid.unwrap()]);

    let local_record = || {
        let mut record = local.clone();
        record.id = SnapshotId::generate();
        record
    };
    let late = local_record();
    assert!(promote(promoted_record(&late, content.clone()))
        .await?
        .is_none());
    // Retiring an unknown ID is a no-op and never inserts a dead row.
    retire(&late.id).await?;
    retire(&late.id).await?;
    assert!(client
        .get_snapshot(ADMIN, late.id.to_string())
        .await?
        .is_none());
    let mut uuid_aliased = snapshot(vec![LayerRef::Managed(layer('9'))]);
    uuid_aliased.alias = Some(SnapshotAlias::parse(&late.id.to_string())?);
    register(uuid_aliased.clone()).await?;
    assert_eq!(
        client
            .get_snapshot(ADMIN, late.id.to_string())
            .await?
            .unwrap()
            .id,
        uuid_aliased.id
    );
    let filter = SnapshotListFilter::sandbox_snapshots(None, Some(late.id.to_string()));
    let listed = client.list_snapshots(ADMIN, filter).await?;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, uuid_aliased.id);

    // Batch retirement marks all active Local rows owned by a node retired in one statement.
    let node_local = local_record();
    register(node_local.clone()).await?;
    assert_eq!(
        client
            .retire_local_snapshots(node_local.owner_node_id.clone().unwrap())
            .await?,
        1
    );
    assert!(!client
        .get_snapshot(ADMIN, node_local.id.to_string())
        .await?
        .unwrap()
        .is_visible());

    let racing = local_record();
    register(racing.clone()).await?;
    let (promotion, retirement) = tokio::join!(
        promote(promoted_record(&racing, content.clone())),
        retire(&racing.id),
    );
    retirement?;
    let expected_placement = match promotion {
        Ok(Some(_)) => SnapshotPlacement::Distributed,
        Err(MetaError::Unavailable { .. }) => SnapshotPlacement::Local,
        other => panic!("unexpected promotion result: {other:?}"),
    };
    let retired = client
        .get_snapshot(ADMIN, racing.id.to_string())
        .await?
        .unwrap();
    assert!(!retired.is_visible());
    assert_eq!(retired.snapshot_placement()?, expected_placement);

    let candidate = local_record();
    register(candidate.clone()).await?;
    let shared = layer('e');
    let mut registration = snapshot(vec![LayerRef::Managed(shared.clone())]);
    registration.alias = Some(SnapshotAlias::parse(&format!(
        "contested-{}",
        candidate.id
    ))?);
    let mut promotion = promoted_record(
        &candidate,
        SnapshotManifest {
            memory_layers: vec![shared],
            ..SnapshotManifest::mock()
        },
    );
    promotion.alias = registration.alias.clone();
    let (registered, promoted) = tokio::join!(register(registration.clone()), promote(promotion),);
    assert!(matches!(
        (registered, promoted),
        (Ok(_), Err(MetaError::AliasConflict { .. }))
            | (Err(MetaError::AliasConflict { .. }), Ok(Some(_)))
    ));
    Box::pin(exercise_pins_and_gc(client, server, database)).await
}

async fn exercise_pins_and_gc(
    client: &MetaClient,
    server: &MetaServer,
    database: &DatabaseConfig,
) -> Result<()> {
    let storage = Arc::new(RecordingGcStorage::default());
    let gc_server = server.clone().with_gc_storage(Arc::clone(&storage) as _);
    let register = |record: SnapshotRecord| {
        Box::pin(client.register_snapshot(DEFAULT_TEAM_ID, record, Vec::new()))
    };
    let retire = |id: &SnapshotId| Box::pin(client.retire_snapshot(ADMIN, id.clone()));

    // Drain any retired snapshots left over from earlier lifecycle steps.
    gc_server.collect_garbage(64).await?;
    storage.take_snapshots();
    storage.take_layers();

    // Retired Local snapshot with managed volume layer reaps the layer without calling delete_snapshot.
    let local_vol_layer = layer('1');
    let mut local = snapshot(Vec::new());
    local.snapshot_type = SnapshotPlacement::Local;
    local.owner_node_id = Some("local-owner".into());
    local.manifest = None;
    local.config.volume_snapshots.push(SnapshotVolume {
        mount_path: "/data".into(),
        mode: VolumeMode::Exclusive,
        size_mb: 32,
        layers: vec![LayerRef::Managed(local_vol_layer.clone())],
    });
    register(local.clone()).await?;
    retire(&local.id).await?;
    let report = gc_server.collect_garbage(64).await?;
    assert_eq!(report.reaped_snapshots, 1);
    assert_eq!(report.deleted_layers, 1);
    assert_eq!(storage.take_snapshots(), std::slice::from_ref(&local.id));
    assert_eq!(
        storage.take_layers(),
        std::slice::from_ref(&local_vol_layer.digest)
    );
    let reaped_local = client
        .get_snapshot(ADMIN, local.id.to_string())
        .await?
        .unwrap();
    assert_eq!(reaped_local.state, SnapshotState::Reaped);
    assert_eq!(reaped_local.placement, None);
    assert_eq!(reaped_local.owner_node_id, None);

    // Pin/release tombstones, wave-by-wave leaf layer GC, failure recovery, and revival.
    let [layer_x, layer_y, layer_z] = [layer('7'), layer('8'), layer('6')];
    let s0 = snapshot(vec![
        LayerRef::Managed(layer_x.clone()),
        LayerRef::Managed(layer_y.clone()),
    ]);
    let s1 = snapshot(vec![
        LayerRef::Managed(layer_x.clone()),
        LayerRef::Managed(layer_y.clone()),
        LayerRef::Managed(layer_z.clone()),
    ]);

    // Release arriving before registration/pin records a tombstone that blocks a late pin.
    let tombstone_pin = Uuid::now_v7();
    client
        .release_pin(ResourceKind::Snapshot, s0.id.to_string(), tombstone_pin)
        .await?;
    register(s0.clone()).await?;
    register(s1.clone()).await?;
    assert!(matches!(
        client
            .register_pin(
                ResourceKind::Snapshot,
                s0.id.to_string(),
                tombstone_pin,
                Some("node-one".into()),
            )
            .await,
        Err(MetaError::Unavailable { .. })
    ));

    let active_pin = Uuid::now_v7();
    client
        .register_pin(
            ResourceKind::Snapshot,
            s0.id.to_string(),
            active_pin,
            Some("node-one".into()),
        )
        .await?;
    // Repeated pin with the same pin_id is idempotent.
    client
        .register_pin(
            ResourceKind::Snapshot,
            s0.id.to_string(),
            active_pin,
            Some("node-one".into()),
        )
        .await?;
    assert_eq!(
        sql_rows(
            database,
            &format!("SELECT owner_node_id FROM gc_pins WHERE pin_id = '{active_pin}'")
        )
        .await?,
        ["node-one"]
    );

    // Retiring s0 blocks new pins, but active_pin prevents reaping s0's heads.
    retire(&s0.id).await?;
    assert!(matches!(
        client
            .register_pin(
                ResourceKind::Snapshot,
                s0.id.to_string(),
                Uuid::now_v7(),
                Some("node-one".into()),
            )
            .await,
        Err(MetaError::Unavailable { .. })
    ));
    let report = gc_server.collect_garbage(64).await?;
    assert_eq!(report.reaped_snapshots, 0);
    assert!(storage.take_snapshots().is_empty());

    // Releasing active_pin with a mismatched resource_id must be rejected and leave s0 pinned.
    assert!(matches!(
        client
            .release_pin(ResourceKind::Snapshot, s1.id.to_string(), active_pin)
            .await,
        Err(MetaError::InvalidRequest { .. })
    ));
    assert_eq!(gc_server.collect_garbage(64).await?.reaped_snapshots, 0);

    // Releasing active_pin makes s0 reapable; s1 still retains z -> y -> x.
    client
        .release_pin(ResourceKind::Snapshot, s0.id.to_string(), active_pin)
        .await?;
    let report = gc_server.collect_garbage(64).await?;
    assert_eq!(report.reaped_snapshots, 1);
    assert_eq!(report.deleted_layers, 0);
    assert_eq!(
        storage.take_snapshots().as_slice(),
        std::slice::from_ref(&s0.id)
    );
    assert!(storage.take_layers().is_empty());

    // Inject a failure on layer_y so wave 1 deletes z, wave 2 stalls leaving y in deleting
    // (which protects x), and the next sweep recovers y and then deletes x.
    storage.fail_layer(&layer_y.digest);
    retire(&s1.id).await?;
    assert!(gc_server.collect_garbage(64).await.is_err());
    assert_eq!(
        storage.take_snapshots().as_slice(),
        std::slice::from_ref(&s1.id)
    );
    assert_eq!(
        storage.take_layers().as_slice(),
        std::slice::from_ref(&layer_z.digest)
    );
    assert_eq!(
        layer_state(database, layer_z.uuid.as_deref().unwrap())
            .await?
            .as_deref(),
        Some("deleted")
    );
    assert_eq!(
        layer_state(database, layer_y.uuid.as_deref().unwrap())
            .await?
            .as_deref(),
        Some("deleting")
    );
    assert_eq!(
        layer_state(database, layer_x.uuid.as_deref().unwrap())
            .await?
            .as_deref(),
        Some("available")
    );

    storage.clear_failing_layer(&layer_y.digest);
    let recovery = gc_server.collect_garbage(64).await?;
    assert_eq!(recovery.reaped_snapshots, 0);
    assert_eq!(recovery.deleted_layers, 2);
    assert_eq!(
        storage.take_layers(),
        [layer_y.digest.clone(), layer_x.digest.clone()]
    );

    assert_eq!(
        layer_state(database, layer_x.uuid.as_deref().unwrap())
            .await?
            .as_deref(),
        Some("deleted")
    );
    assert_eq!(
        layer_state(database, "01010101-0101-0101-0101-010101010101").await?,
        None
    );

    // Deleted layers become available in the same transaction as their new heads.
    let s2 = snapshot(vec![LayerRef::Managed(layer_x.clone())]);
    let Err(MetaError::MissingLayers { uuids }) = register(s2.clone()).await else {
        anyhow::bail!("publication must require the deleted layer's UUID");
    };
    assert_eq!(uuids, vec![layer_x.uuid.clone().unwrap()]);
    client.register_snapshot(DEFAULT_TEAM_ID, s2, uuids).await?;

    // Retired Distributed snapshot with only external layers (no managed heads) is still reapable.
    let mut ext_only = snapshot(vec![LayerRef::External(ExternalLayer {
        digest: format!("sha256:{}", "9".repeat(64)),
        size: 4096,
        repo_blob_url: "https://registry.example/v2/image/blobs".into(),
    })]);
    ext_only.alias = Some(SnapshotAlias::parse(&format!("reaped-{}", ext_only.id))?);
    register(ext_only.clone()).await?;
    retire(&ext_only.id).await?;
    let ext_gc = gc_server.collect_garbage(64).await?;
    assert_eq!(ext_gc.reaped_snapshots, 1);
    assert_eq!(
        storage.take_snapshots().as_slice(),
        std::slice::from_ref(&ext_only.id)
    );
    assert_eq!(gc_server.collect_garbage(64).await?.reaped_snapshots, 0);
    let reaped = client
        .get_snapshot(ADMIN, ext_only.id.to_string())
        .await?
        .unwrap();
    assert!(!reaped.is_visible());
    assert!(reaped.source_sandbox_id.is_some());
    let alias = ext_only.alias.as_ref().unwrap().to_string();
    assert!(client.get_snapshot(ADMIN, alias.clone()).await?.is_none());
    let mut new_owner = snapshot(Vec::new());
    new_owner.alias = ext_only.alias.clone();
    register(new_owner.clone()).await?;
    retire(&ext_only.id).await?;
    assert_eq!(
        client.get_snapshot(ADMIN, alias).await?.unwrap().id,
        new_owner.id
    );
    let mut uuid_alias = snapshot(Vec::new());
    uuid_alias.alias = Some(SnapshotAlias::parse(&ext_only.id.to_string())?);
    register(uuid_alias).await?;
    assert_eq!(
        client
            .get_snapshot(ADMIN, ext_only.id.to_string())
            .await?
            .unwrap()
            .id,
        ext_only.id
    );
    Ok(())
}

async fn exercise_unified_resources(client: &MetaClient, database: &DatabaseConfig) -> Result<()> {
    // 1. Volumes, cloning, atomic backing swap, and leases.
    let vol_layer = layer('2');
    let vol_suffix = Uuid::now_v7().simple().to_string();
    let user_vol = VolumeRecord {
        id: format!("vol_u_{vol_suffix}"),
        team_id: DEFAULT_TEAM_ID,
        name: format!("data-{vol_suffix}"),
        mode: VolumeMode::Exclusive,
        size_mb: 256,
        status: VolumeStatus::Ready,
        reserved_by_sandbox_id: None,
        backing_layers: vec![LayerRef::Managed(vol_layer.clone())],
        read_only_mounts: Vec::new(),
    };
    client
        .create_volume(user_vol.clone(), None, Vec::new())
        .await?;
    assert_eq!(
        client
            .get_volume(ADMIN, user_vol.name.clone())
            .await?
            .unwrap()
            .id,
        user_vol.id
    );
    assert!(matches!(
        client
            .create_volume(
                VolumeRecord {
                    id: format!("vol_dup_{vol_suffix}"),
                    ..user_vol.clone()
                },
                None,
                Vec::new(),
            )
            .await,
        Err(MetaError::VolumeNameConflict { .. })
    ));

    // Read-only volume cloned from user_vol inherits layers and supports in-place backing updates.
    let ro_clone = VolumeRecord {
        id: format!("vol_ro_{vol_suffix}"),
        team_id: DEFAULT_TEAM_ID,
        name: format!("ro-{vol_suffix}"),
        mode: VolumeMode::ReadOnly,
        size_mb: 256,
        status: VolumeStatus::Ready,
        reserved_by_sandbox_id: None,
        backing_layers: Vec::new(),
        read_only_mounts: Vec::new(),
    };
    let mut created_ro = client
        .create_volume(ro_clone.clone(), Some(user_vol.id.clone()), Vec::new())
        .await?;
    assert_eq!(created_ro.backing_layers, user_vol.backing_layers);

    let (listed, _) = client.list_volumes(ADMIN, None, 100).await?;
    assert!(listed.iter().any(|v| v.id == user_vol.id));
    assert!(listed.iter().any(|v| v.id == created_ro.id));

    let next_vol_layer = layer('7');
    created_ro.backing_layers = vec![LayerRef::Managed(next_vol_layer.clone())];
    let updated_ro = client.update_volume(created_ro.clone(), Vec::new()).await?;
    assert_eq!(
        updated_ro.backing_layers,
        vec![LayerRef::Managed(next_vol_layer)]
    );

    let acquired_ro = client
        .update_volume_lease(
            ADMIN,
            created_ro.id.clone(),
            VolumeLeaseOp::Acquire {
                owner: "sbx-ro".into(),
            },
        )
        .await?
        .unwrap();
    assert_eq!(acquired_ro.read_only_mounts, vec!["sbx-ro".to_string()]);
    assert!(matches!(
        client.delete_volume(ADMIN, created_ro.id.clone()).await,
        Err(MetaError::VolumeReserved { .. })
    ));
    let mut mounted_swap = created_ro.clone();
    mounted_swap.backing_layers.clear();
    assert!(matches!(
        client.update_volume(mounted_swap, Vec::new()).await,
        Err(MetaError::VolumeReserved { .. })
    ));
    client
        .update_volume_lease(
            ADMIN,
            created_ro.id.clone(),
            VolumeLeaseOp::Release {
                owner: "sbx-ro".into(),
            },
        )
        .await?;
    assert_eq!(
        client.delete_volume(ADMIN, created_ro.name.clone()).await?,
        Some(created_ro.id.clone())
    );

    // Exclusive reservation & conflict reporting (returning the locked record).
    let acquired = client
        .update_volume_lease(
            ADMIN,
            user_vol.name.clone(),
            VolumeLeaseOp::Acquire {
                owner: "sbx-1".into(),
            },
        )
        .await?
        .unwrap();
    assert_eq!(acquired.id, user_vol.id);
    assert_eq!(acquired.reserved_by_sandbox_id.as_deref(), Some("sbx-1"));
    assert!(matches!(
        client
            .update_volume_lease(
                ADMIN,
                user_vol.id.clone(),
                VolumeLeaseOp::Acquire {
                    owner: "sbx-2".into(),
                },
            )
            .await,
        Err(MetaError::VolumeReserved { owner, .. }) if owner == "sbx-1"
    ));
    // Inheriting layers from an exclusively reserved source fails in SQL;
    // owner-authorized clones that pass explicit layers still succeed.
    assert!(matches!(
        client
            .create_volume(
                VolumeRecord {
                    id: format!("vol_race_{vol_suffix}"),
                    name: format!("race-{vol_suffix}"),
                    backing_layers: Vec::new(),
                    ..user_vol.clone()
                },
                Some(user_vol.id.clone()),
                Vec::new(),
            )
            .await,
        Err(MetaError::VolumeReserved { owner, .. }) if owner == "sbx-1"
    ));
    let owner_fork = client
        .create_volume(
            VolumeRecord {
                id: format!("vol_fork_{vol_suffix}"),
                name: format!("fork-{vol_suffix}"),
                ..user_vol.clone()
            },
            Some(user_vol.id.clone()),
            Vec::new(),
        )
        .await?;
    assert_eq!(owner_fork.backing_layers, user_vol.backing_layers);
    client.delete_volume(ADMIN, owner_fork.id).await?;
    client
        .update_volume_lease(
            ADMIN,
            user_vol.id.clone(),
            VolumeLeaseOp::Release {
                owner: "sbx-1".into(),
            },
        )
        .await?;

    // 3. Published images & image tags.
    let img_layer = layer('3');
    let image = PublishedImage::new(
        "amd64".into(),
        vec![LayerRef::Managed(img_layer.clone())],
        json!({"Env": ["PATH=/usr/bin"]}),
    );
    let digest = client
        .put_image(DEFAULT_TEAM_ID, image.clone(), Vec::new())
        .await?;
    assert_eq!(
        client.get_image(DEFAULT_TEAM_ID, digest.clone()).await?,
        Some(image.clone())
    );
    let image_heads = sql_rows(
        database,
        &format!(
            "SELECT CAST(layer_uuid AS TEXT) FROM layer_heads WHERE owner_kind = 'image' AND owner_id = '{digest}'"
        ),
    )
    .await?;
    assert_eq!(image_heads, [img_layer.uuid.unwrap()]);
    let tag = ImageTag::parse(&format!("app-{vol_suffix}:v1"))?;
    client
        .put_image_tag(DEFAULT_TEAM_ID, tag.clone(), digest.clone(), None)
        .await?;
    let (tag_record, resolved_image) = client.get_image_tag(DEFAULT_TEAM_ID, tag).await?.unwrap();
    assert_eq!(tag_record.image_digest, digest);
    assert_eq!(tag_record.source_manifest_digest, None);
    assert_eq!(resolved_image, image);

    // 4. Build jobs: concurrent same-alias template builds, atomic finish on register, and tombstone delete.
    let contested_alias = SnapshotAlias::parse(&format!("tpl-{vol_suffix}"))?;
    let target = BuildTarget::Template {
        alias: Some(contested_alias.clone()),
        resources: SandboxResources::default(),
    };
    let job_a = SnapshotId::generate();
    let job_b = SnapshotId::generate();
    let rec_a = client
        .create_build_job(DEFAULT_TEAM_ID, job_a.clone(), target.clone())
        .await?;
    let rec_b = client
        .create_build_job(DEFAULT_TEAM_ID, job_b.clone(), target.clone())
        .await?;
    assert_eq!(rec_a.status, BuildStatus::Waiting);
    assert_eq!(rec_b.status, BuildStatus::Waiting);
    assert!(client
        .update_build_job(
            job_a.clone(),
            BuildJobTransition::Start {
                owner_node_id: Some("node-a".into()),
            },
        )
        .await?
        .is_some());
    assert!(client
        .update_build_job(
            job_a.clone(),
            BuildJobTransition::Start {
                owner_node_id: Some("node-a".into()),
            },
        )
        .await?
        .is_none());
    assert!(client
        .update_build_job(
            job_b.clone(),
            BuildJobTransition::Start {
                owner_node_id: Some("node-b".into()),
            },
        )
        .await?
        .is_some());
    assert_eq!(
        client
            .list_building_jobs("node-a".into())
            .await?
            .into_iter()
            .map(|j| j.build_id)
            .collect::<Vec<_>>(),
        vec![job_a.clone()]
    );

    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let tpl_record_a = SnapshotRecord::new(
        job_a.clone(),
        SnapshotPlacement::Distributed,
        Some(contested_alias.clone()),
        SnapshotConfig {
            source: SnapshotSource::Template,
            ..SnapshotConfig::mock()
        },
        Some(SnapshotManifest::mock()),
        now_unix_ms(),
    );
    client
        .register_snapshot(DEFAULT_TEAM_ID, tpl_record_a.clone(), Vec::new())
        .await?;
    let finished_a = client
        .update_build_job(
            job_a.clone(),
            BuildJobTransition::Finish { image_digest: None },
        )
        .await?
        .unwrap();
    assert_eq!(finished_a.status, BuildStatus::Ready);
    assert!(finished_a.owner_node_id.is_none());
    assert!(client.list_building_jobs("node-a".into()).await?.is_empty());

    let mut tpl_record_b = tpl_record_a;
    tpl_record_b.id = job_b.clone();
    assert!(matches!(
        client.register_snapshot(DEFAULT_TEAM_ID, tpl_record_b, Vec::new()).await,
        Err(MetaError::AliasConflict { existing, .. }) if existing == job_a
    ));
    let failed_b = client
        .update_build_job(
            job_b.clone(),
            BuildJobTransition::Fail {
                reason: BuildErrorReason::with_step("alias conflict", "commit"),
            },
        )
        .await?
        .unwrap();
    assert_eq!(failed_b.status, BuildStatus::Error);
    assert_eq!(
        failed_b
            .error_reason
            .as_ref()
            .and_then(|r| r.step.as_deref()),
        Some("commit")
    );

    let templates = client.list_templates(ADMIN, None, None).await?;
    assert!(templates.iter().any(|entry| matches!(entry,
        TemplateEntry::Snapshot(snapshot) if snapshot.id == job_a
            && snapshot.created_at_unix_ms == rec_a.created_at_unix_ms)));
    assert!(templates.iter().any(|entry| matches!(entry,
        TemplateEntry::Build { id, status: BuildStatus::Error, created_at_unix_ms, .. }
            if *id == job_b && *created_at_unix_ms == rec_b.created_at_unix_ms)));
    assert_eq!(
        client
            .get_snapshot(ADMIN, contested_alias.to_string())
            .await?
            .unwrap()
            .id,
        job_a
    );

    // Deleting a waiting build job succeeds, while deleting a building job conflicts.
    let cancelled = SnapshotId::generate();
    client
        .create_build_job(DEFAULT_TEAM_ID, cancelled.clone(), target)
        .await?;
    assert!(client.delete_build_job(cancelled.clone()).await?);
    assert!(client
        .get_build_job(ADMIN, cancelled.clone())
        .await?
        .is_none());
    assert!(client
        .get_snapshot(ADMIN, cancelled.to_string())
        .await?
        .is_none());

    // Image build job lifecycle.
    let img_job = SnapshotId::generate();
    client
        .create_build_job(
            DEFAULT_TEAM_ID,
            img_job.clone(),
            BuildTarget::Image {
                name: format!("app-{vol_suffix}"),
                tags: vec!["v1".into()],
            },
        )
        .await?;
    assert!(client
        .update_build_job(
            img_job.clone(),
            BuildJobTransition::Start {
                owner_node_id: None,
            },
        )
        .await?
        .is_some());
    assert!(matches!(
        client.delete_build_job(img_job.clone()).await,
        Err(MetaError::BuildConflict { .. })
    ));
    let done = client
        .update_build_job(
            img_job.clone(),
            BuildJobTransition::Finish {
                image_digest: Some(digest.clone()),
            },
        )
        .await?
        .unwrap();
    assert_eq!(done.status, BuildStatus::Ready);
    assert_eq!(done.result_image_digest.as_deref(), Some(digest.as_str()));

    Ok(())
}

#[tokio::test]
async fn teams_scope_catalog_resources() -> Result<()> {
    let root = tempfile::tempdir()?;
    let sqlite = DatabaseConfig::Sqlite {
        path: root.path().join("tenancy.sqlite3"),
    };
    Box::pin(exercise_tenancy_transports(&sqlite)).await?;
    if let Ok(url) = std::env::var("AENV_TEST_DATABASE_URL") {
        Box::pin(exercise_tenancy_transports(&DatabaseConfig::Postgres {
            url,
        }))
        .await?;
    }
    Ok(())
}

async fn exercise_tenancy_transports(database: &DatabaseConfig) -> Result<()> {
    database.migrate().await?;
    let server = MetaServer::open(database).await?;
    Box::pin(exercise_tenancy(
        database,
        &transport::embedded(server.clone()),
    ))
    .await?;
    Box::pin(exercise_image_rows(database, &server)).await?;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?.to_string();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let serving = tokio::spawn(transport::serve_tcp(
        listener,
        server.clone(),
        RPC_TOKEN,
        async move {
            let _ = stopped.await;
            Ok(())
        },
    ));
    Box::pin(exercise_tenancy(
        database,
        &transport::connect(&address, RPC_TOKEN).await?,
    ))
    .await?;
    let _ = stop.send(());
    serving.await??;
    server.close().await;
    Ok(())
}

async fn create_team(client: &MetaClient, prefix: &str, suffix: &str) -> Result<TeamRecord> {
    Ok(client
        .create_team(
            TeamSlug::parse(&format!("{prefix}-{suffix}"))?,
            format!("Team {prefix}"),
        )
        .await?)
}

const ROW_TAG: &str = "COALESCE(name || ':' || tag, '')";
const ROW_ID: &str = "CAST(image_id AS TEXT)";

/// One column of each row a team has for an image, sorted. [`ROW_TAG`] is
/// empty for a row without a tag.
async fn image_rows(
    database: &DatabaseConfig,
    team: TeamId,
    digest: &str,
    column: &str,
) -> Result<Vec<String>> {
    let mut rows = sql_rows(
        database,
        &format!(
            "SELECT {column} FROM images WHERE team_id = {} AND digest = '{digest}'",
            team.get()
        ),
    )
    .await?;
    rows.sort();
    Ok(rows)
}

/// `images` has one row for each image of a team and for each tag on it.
async fn exercise_image_rows(database: &DatabaseConfig, server: &MetaServer) -> Result<()> {
    let suffix = Uuid::now_v7().simple().to_string();
    let team = server
        .create_team(TeamSlug::parse(&format!("r-{suffix}"))?, "Rows".into())
        .await?
        .id;
    let image = |command: &str| {
        PublishedImage::new(
            "amd64".into(),
            // PostgreSQL runs share one database and nothing collects images,
            // so these use a layer digest that no test expects to collect.
            vec![LayerRef::Managed(layer('4'))],
            json!({"Cmd": [command, suffix]}),
        )
    };
    let tag = |tag: &str| ImageTag::parse(&format!("rows-{suffix}:{tag}"));
    let (first_image, next_image) = (image("first"), image("next"));
    let (v1, latest) = (tag("v1")?, tag("latest")?);
    let both = [latest.to_string(), v1.to_string()];

    // Publishing an image again adds no row.
    let first = server.put_image(team, &first_image, &[]).await?;
    assert_eq!(server.put_image(team, &first_image, &[]).await?, first);
    assert_eq!(image_rows(database, team, &first, ROW_TAG).await?, [""]);
    let first_id = image_rows(database, team, &first, ROW_ID).await?;
    Uuid::parse_str(&first_id[0])?;

    // The first tag goes on the image's row, and a second tag gets its own.
    server.put_image_tag(team, &v1, &first, None).await?;
    assert_eq!(
        image_rows(database, team, &first, ROW_TAG).await?,
        [v1.to_string()]
    );
    assert_eq!(image_rows(database, team, &first, ROW_ID).await?, first_id);
    server
        .put_image_tag(team, &latest, &first, Some("sha256:source"))
        .await?;
    assert_eq!(image_rows(database, team, &first, ROW_TAG).await?, both);
    // Publishing a tagged image again adds no untagged row.
    server.put_image(team, &first_image, &[]).await?;
    assert_eq!(image_rows(database, team, &first, ROW_TAG).await?, both);
    // Writing a tag where it already is only replaces its source.
    server.put_image_tag(team, &latest, &first, None).await?;
    let (record, resolved) = server
        .get_image_tag(team, &latest)
        .await?
        .context("latest tag")?;
    assert_eq!(
        (record.image_digest, record.source_manifest_digest, resolved),
        (first.clone(), None, first_image.clone())
    );

    // A tag that moves takes its row of the old image with it, unless that
    // row is the image's last.
    let next = server.put_image(team, &next_image, &[]).await?;
    server.put_image_tag(team, &latest, &next, None).await?;
    assert_eq!(
        image_rows(database, team, &first, ROW_TAG).await?,
        [v1.to_string()]
    );
    assert_eq!(
        image_rows(database, team, &next, ROW_TAG).await?,
        [latest.to_string()]
    );
    server.put_image_tag(team, &v1, &next, None).await?;
    assert_eq!(image_rows(database, team, &first, ROW_TAG).await?, [""]);
    assert_eq!(image_rows(database, team, &first, ROW_ID).await?, first_id);
    assert_eq!(image_rows(database, team, &next, ROW_TAG).await?, both);
    assert_eq!(
        server.get_image(team, &first).await?,
        Some(first_image.clone())
    );
    // An image without a tag has one row.
    let duplicate = format!(
        "INSERT INTO images (image_id, team_id, digest, payload_json)
         VALUES ('{}', {}, '{first}', '{{}}')",
        Uuid::now_v7(),
        team.get()
    );
    assert!(sql_rows(database, &duplicate).await.is_err());
    // A tag that moves back goes on the untagged row.
    server.put_image_tag(team, &v1, &first, None).await?;
    assert_eq!(
        image_rows(database, team, &first, ROW_TAG).await?,
        [v1.to_string()]
    );
    assert_eq!(image_rows(database, team, &first, ROW_ID).await?, first_id);
    assert_eq!(
        image_rows(database, team, &next, ROW_TAG).await?,
        [latest.to_string()]
    );

    // Concurrent writers keep every image resolvable and each tag on one row.
    let third = server.put_image(team, &image("third"), &[]).await?;
    let fourth = server.put_image(team, &image("fourth"), &[]).await?;
    let racing = [tag("r0")?, tag("r1")?, tag("r2")?];
    let mut tagged: Vec<String> = racing.iter().map(ToString::to_string).collect();
    tagged.sort();
    for (target, other) in [(&third, &fourth), (&fourth, &third), (&third, &fourth)] {
        let writes = racing
            .iter()
            .chain(&racing)
            .map(|tag| server.put_image_tag(team, tag, target, None));
        futures::future::try_join_all(writes).await?;
        assert_eq!(image_rows(database, team, target, ROW_TAG).await?, tagged);
        assert_eq!(image_rows(database, team, other, ROW_TAG).await?, [""]);
    }
    Ok(())
}

fn template(alias: &SnapshotAlias) -> SnapshotRecord {
    let mut record = snapshot(Vec::new());
    record.alias = Some(alias.clone());
    record.config.source = SnapshotSource::Template;
    record
}

async fn exercise_tenancy(database: &DatabaseConfig, client: &MetaClient) -> Result<()> {
    // Every run uses fresh names because PostgreSQL state is shared across runs.
    let suffix = Uuid::now_v7().simple().to_string();
    let team_a = create_team(client, "a", &suffix).await?;
    let team_b = create_team(client, "b", &suffix).await?;
    let team_c = create_team(client, "c", &suffix).await?;
    let (a, b, c) = (
        Scope::of_owner(team_a.id),
        Scope::of_owner(team_b.id),
        Scope::of_owner(team_c.id),
    );

    // Teams: sequential auto-incremented IDs, unique slugs, and a seeded admin team that cannot be banned.
    assert!(
        team_a.id > DEFAULT_TEAM_ID && team_b.id > team_a.id && team_c.id > team_b.id,
        "expected sequential team IDs, got: {:?}, {:?}, {:?}",
        team_a.id,
        team_b.id,
        team_c.id
    );
    assert!(matches!(
        client.create_team(team_a.slug.clone(), "dup".into()).await,
        Err(MetaError::TeamConflict { .. })
    ));
    let admin = client
        .get_team(DEFAULT_TEAM_ID)
        .await?
        .context("admin team")?;
    assert_eq!(admin.slug, TeamSlug::default_team());
    assert!(admin.is_admin && !team_a.is_admin);
    assert!(client.list_teams().await?.iter().any(|t| t.id == team_c.id));
    assert!(matches!(
        client
            .update_team(
                DEFAULT_TEAM_ID,
                TeamUpdate {
                    ban: Some(TeamBan::Banned { reason: None }),
                    ..TeamUpdate::default()
                },
            )
            .await,
        Err(MetaError::InvalidRequest { .. })
    ));
    assert!(client
        .update_team(TeamId::new(i64::MAX)?, TeamUpdate::default())
        .await?
        .is_none());

    let with_email = client
        .create_team_with_email(
            TeamSlug::parse(&format!("contact-{suffix}"))?,
            "Contact".into(),
            "team@example.com".into(),
        )
        .await?;
    let renamed = client
        .update_team(
            with_email.id,
            TeamUpdate {
                name: Some("Renamed".into()),
                ..TeamUpdate::default()
            },
        )
        .await?
        .context("updated team")?;
    assert_eq!(renamed.name, "Renamed");
    assert_eq!(renamed.slug, with_email.slug);
    assert_eq!(renamed.email, "team@example.com");

    // Snapshot aliases are unique per team; a bare alias resolves to the caller's own.
    let alias = SnapshotAlias::parse(&format!("python-{suffix}"))?;
    let a_tpl = template(&alias);
    let b_tpl = template(&alias);
    client
        .register_snapshot(team_a.id, a_tpl.clone(), Vec::new())
        .await?;
    let registered = client
        .register_snapshot(team_b.id, b_tpl.clone(), Vec::new())
        .await?;
    assert_eq!(registered.team, team_b.team_ref());
    assert!(!registered.public);
    assert!(matches!(
        client
            .register_snapshot(team_a.id, template(&alias), Vec::new())
            .await,
        Err(MetaError::AliasConflict { existing, .. }) if existing == a_tpl.id
    ));
    let resolve = |scope: Scope, reference: String| async move {
        anyhow::Ok(
            client
                .get_snapshot(scope, reference)
                .await?
                .map(|entry| entry.id),
        )
    };
    let b_name = format!("{}/{alias}", team_b.slug);
    assert_eq!(resolve(a, alias.to_string()).await?, Some(a_tpl.id.clone()));
    assert_eq!(resolve(b, alias.to_string()).await?, Some(b_tpl.id.clone()));
    assert_eq!(resolve(b, b_name.clone()).await?, Some(b_tpl.id.clone()));
    assert_eq!(resolve(a, b_tpl.id.to_string()).await?, None);
    assert_eq!(resolve(a, b_name.clone()).await?, None);
    assert_eq!(resolve(c, alias.to_string()).await?, None);
    // A server path that already holds an ID reads it whichever team owns
    // it; an alias is not an ID.
    assert_eq!(
        client
            .get_snapshot_by_id(b_tpl.id.to_string())
            .await?
            .map(|entry| entry.id),
        Some(b_tpl.id.clone())
    );
    assert!(client
        .get_snapshot_by_id(alias.to_string())
        .await?
        .is_none());
    let listed = client
        .list_snapshots(a, SnapshotListFilter::templates())
        .await?;
    assert_eq!(
        listed.iter().map(|entry| &entry.id).collect::<Vec<_>>(),
        [&a_tpl.id]
    );

    // Foreign retirement and promotion are no-ops.
    client.retire_snapshot(a, b_tpl.id.clone()).await?;
    assert!(client
        .get_snapshot(b, b_tpl.id.to_string())
        .await?
        .context("b template")?
        .is_visible());
    let mut local = snapshot(Vec::new());
    local.snapshot_type = SnapshotPlacement::Local;
    local.owner_node_id = Some("tenancy-node".into());
    local.manifest = None;
    client
        .register_snapshot(team_b.id, local.clone(), Vec::new())
        .await?;
    let promotion = promoted_record(&local, SnapshotManifest::mock());
    assert!(client
        .promote_snapshot(a, promotion.clone(), Vec::new())
        .await?
        .is_none());
    assert!(client
        .promote_snapshot(b, promotion, Vec::new())
        .await?
        .is_some());

    // Only the owner publishes, only templates become public, and public
    // templates are reachable by every team without overriding its own alias.
    assert!(client
        .set_snapshot_public(team_a.id, b_tpl.id.clone(), true)
        .await?
        .is_none());
    assert!(client
        .set_snapshot_public(team_b.id, local.id.clone(), true)
        .await?
        .is_none());
    let published = client
        .set_snapshot_public(team_b.id, b_tpl.id.clone(), true)
        .await?
        .context("published template")?;
    assert!(published.public);
    assert_eq!(resolve(a, alias.to_string()).await?, Some(a_tpl.id.clone()));
    assert_eq!(resolve(c, alias.to_string()).await?, Some(b_tpl.id.clone()));
    assert_eq!(resolve(c, b_name).await?, Some(b_tpl.id.clone()));
    assert_eq!(
        resolve(a, b_tpl.id.to_string()).await?,
        Some(b_tpl.id.clone())
    );
    assert!(client
        .list_snapshots(c, SnapshotListFilter::templates())
        .await?
        .is_empty());
    client.retire_snapshot(c, b_tpl.id.clone()).await?;
    assert_eq!(resolve(c, alias.to_string()).await?, Some(b_tpl.id.clone()));
    assert!(matches!(
        client
            .set_snapshot_public(team_a.id, a_tpl.id.clone(), true)
            .await,
        Err(MetaError::AliasConflict { existing, .. }) if existing == b_tpl.id
    ));
    // Retirement releases the public alias.
    client.retire_snapshot(b, b_tpl.id.clone()).await?;
    assert_eq!(resolve(c, alias.to_string()).await?, None);
    assert!(
        client
            .set_snapshot_public(team_a.id, a_tpl.id.clone(), true)
            .await?
            .context("republished template")?
            .public
    );
    assert_eq!(resolve(c, alias.to_string()).await?, Some(a_tpl.id.clone()));

    // Volume names are unique per team; IDs resolve in the system scope only.
    let volume = |team: TeamId, id: &str| VolumeRecord {
        id: format!("vol_{id}_{suffix}"),
        team_id: team,
        name: format!("data-{suffix}"),
        mode: VolumeMode::Exclusive,
        size_mb: 64,
        status: VolumeStatus::Ready,
        reserved_by_sandbox_id: None,
        backing_layers: Vec::new(),
        read_only_mounts: Vec::new(),
    };
    let va = client
        .create_volume(volume(team_a.id, "a"), None, Vec::new())
        .await?;
    let vb = client
        .create_volume(volume(team_b.id, "b"), None, Vec::new())
        .await?;
    assert!(matches!(
        client
            .create_volume(volume(team_a.id, "a2"), None, Vec::new())
            .await,
        Err(MetaError::VolumeNameConflict { .. })
    ));
    let volume_id = |scope: Scope, reference: String| async move {
        anyhow::Ok(
            client
                .get_volume(scope, reference)
                .await?
                .map(|record| record.id),
        )
    };
    assert_eq!(volume_id(a, va.name.clone()).await?, Some(va.id.clone()));
    assert_eq!(volume_id(b, vb.name.clone()).await?, Some(vb.id.clone()));
    assert_eq!(volume_id(a, vb.id.clone()).await?, None);
    // By ID a volume reads whichever team owns it; a name is not an ID.
    assert_eq!(
        client
            .get_volume_by_id(vb.id.clone())
            .await?
            .map(|record| record.id),
        Some(vb.id.clone())
    );
    assert!(client.get_volume_by_id(vb.name.clone()).await?.is_none());
    let (listed, _) = client.list_volumes(a, None, 100).await?;
    assert_eq!(
        listed.iter().map(|record| &record.id).collect::<Vec<_>>(),
        [&va.id]
    );
    assert!(matches!(
        client
            .create_volume(
                VolumeRecord {
                    name: format!("clone-{suffix}"),
                    ..volume(team_a.id, "clone")
                },
                Some(vb.id.clone()),
                Vec::new(),
            )
            .await,
        Err(MetaError::VolumeNotFound { .. })
    ));
    assert!(matches!(
        client
            .update_volume_lease(
                a,
                vb.id.clone(),
                VolumeLeaseOp::Acquire {
                    owner: "sbx-a".into(),
                },
            )
            .await,
        Err(MetaError::VolumeNotFound { .. })
    ));
    assert_eq!(client.delete_volume(a, vb.id.clone()).await?, None);
    assert!(matches!(
        client
            .update_volume(
                VolumeRecord {
                    team_id: team_a.id,
                    ..vb.clone()
                },
                Vec::new(),
            )
            .await,
        Err(MetaError::InvalidRequest { .. })
    ));
    assert_eq!(client.delete_volume(b, vb.name).await?, Some(vb.id));

    // Images and their tags are per team. A team reaches an image only by
    // publishing it, even when another team published the same content.
    let image = PublishedImage::new(
        "amd64".into(),
        vec![LayerRef::Managed(layer('4'))],
        json!({}),
    );
    let digest = client
        .put_image(team_a.id, image.clone(), Vec::new())
        .await?;
    assert_eq!(
        client.get_image(team_a.id, digest.clone()).await?,
        Some(image.clone())
    );
    assert_eq!(client.get_image(team_b.id, digest.clone()).await?, None);
    let tag = ImageTag::parse(&format!("app-{suffix}:v1"))?;
    client
        .put_image_tag(team_a.id, tag.clone(), digest.clone(), None)
        .await?;
    assert!(client
        .get_image_tag(team_b.id, tag.clone())
        .await?
        .is_none());
    assert!(matches!(
        client
            .put_image_tag(team_b.id, tag.clone(), digest.clone(), None)
            .await,
        Err(MetaError::Unavailable { .. })
    ));
    assert_eq!(
        client
            .put_image(team_b.id, image.clone(), Vec::new())
            .await?,
        digest
    );
    client
        .put_image_tag(
            team_b.id,
            tag.clone(),
            digest.clone(),
            Some("sha256:source".into()),
        )
        .await?;
    let (a_tag, _) = client
        .get_image_tag(team_a.id, tag.clone())
        .await?
        .context("a tag")?;
    let (b_tag, _) = client
        .get_image_tag(team_b.id, tag.clone())
        .await?
        .context("b tag")?;
    assert_eq!(
        (a_tag.image_digest, b_tag.image_digest),
        (digest.clone(), digest.clone())
    );
    assert_eq!(a_tag.source_manifest_digest, None);
    assert_eq!(
        b_tag.source_manifest_digest.as_deref(),
        Some("sha256:source")
    );
    // A moved tag leaves the old digest with its publisher.
    let newer = PublishedImage::new("amd64".into(), image.layers, json!({"Cmd": ["v2"]}));
    let newer = client.put_image(team_a.id, newer, Vec::new()).await?;
    assert_ne!(newer, digest);
    client.put_image_tag(team_a.id, tag, newer, None).await?;
    assert!(client.get_image(team_a.id, digest).await?.is_some());

    // Build jobs belong to their creator.
    let job = SnapshotId::generate();
    let created = client
        .create_build_job(
            team_a.id,
            job.clone(),
            BuildTarget::Template {
                alias: None,
                resources: SandboxResources::default(),
            },
        )
        .await?;
    assert_eq!(created.team_id, team_a.id);
    assert!(client.get_build_job(b, job.clone()).await?.is_none());
    assert_eq!(
        client
            .get_build_job(a, job.clone())
            .await?
            .context("a build job")?,
        created
    );
    assert!(client.get_build_job_by_id(job).await?.is_some());

    // API keys resolve to their team, follow bans, and are deleted by their team only.
    let raw = format!("aenv_{suffix}{}", &suffix[..8]);
    let key = NewApiKey {
        id: Uuid::now_v7(),
        team_id: team_a.id,
        name: "ci".into(),
        hash: ApiKeyHash::of(&raw),
        mask_prefix: suffix[..2].into(),
        mask_suffix: raw[raw.len() - 4..].into(),
        value_length: 40,
    };
    let issued = client.create_api_key(key.clone()).await?;
    assert_eq!(client.list_api_keys(team_a.id).await?, [issued]);
    assert!(client.list_api_keys(team_b.id).await?.is_empty());
    assert_eq!(
        client.resolve_api_key(ApiKeyHash::of(&raw)).await?,
        Some(ApiKeyIdentity {
            key_id: key.id,
            team: team_a.team_ref(),
            team_banned: false,
            team_admin: false,
        })
    );
    assert!(client
        .resolve_api_key(ApiKeyHash::of("aenv_unknown"))
        .await?
        .is_none());
    client.touch_api_key(key.id, 2_000).await?;
    client.touch_api_key(key.id, 1_000).await?;
    assert_eq!(
        client.list_api_keys(team_a.id).await?[0].last_used_at_unix_ms,
        Some(2_000)
    );
    let banned = client
        .update_team(
            team_a.id,
            TeamUpdate {
                ban: Some(TeamBan::Banned {
                    reason: Some("abuse".into()),
                }),
                ..TeamUpdate::default()
            },
        )
        .await?
        .context("banned team")?;
    assert!(banned.is_banned);
    assert_eq!(banned.blocked_reason.as_deref(), Some("abuse"));
    assert!(
        client
            .resolve_api_key(ApiKeyHash::of(&raw))
            .await?
            .context("banned key")?
            .team_banned
    );
    let restored = client
        .update_team(
            team_a.id,
            TeamUpdate {
                name: Some("Team A2".into()),
                ban: Some(TeamBan::Active),
                ..TeamUpdate::default()
            },
        )
        .await?
        .context("restored team")?;
    assert!(!restored.is_banned);
    assert_eq!(restored.blocked_reason, None);
    assert_eq!(restored.name, "Team A2");
    assert_eq!(restored.slug, team_a.slug);
    // Keys of an admin team resolve as admin; a banned team cannot become one.
    let promoted = client
        .update_team(
            team_a.id,
            TeamUpdate {
                is_admin: Some(true),
                ..TeamUpdate::default()
            },
        )
        .await?
        .context("promoted team")?;
    assert!(promoted.is_admin);
    assert!(
        client
            .resolve_api_key(ApiKeyHash::of(&raw))
            .await?
            .context("admin key")?
            .team_admin
    );
    client
        .update_team(
            team_c.id,
            TeamUpdate {
                ban: Some(TeamBan::Banned { reason: None }),
                ..TeamUpdate::default()
            },
        )
        .await?;
    assert!(matches!(
        client
            .update_team(
                team_c.id,
                TeamUpdate {
                    is_admin: Some(true),
                    ..TeamUpdate::default()
                },
            )
            .await,
        Err(MetaError::InvalidRequest { .. })
    ));
    assert!(!client.delete_api_key(team_b.id, key.id).await?);
    assert!(client.delete_api_key(team_a.id, key.id).await?);
    assert!(client
        .resolve_api_key(ApiKeyHash::of(&raw))
        .await?
        .is_none());
    assert!(matches!(
        client
            .create_api_key(NewApiKey {
                id: Uuid::now_v7(),
                team_id: TeamId::new(i64::MAX)?,
                hash: ApiKeyHash::of(&format!("{raw}-orphan")),
                ..key
            })
            .await,
        Err(MetaError::InvalidRequest { .. })
    ));

    // Limits default to unlimited (None); concurrentSandboxes allows 0 while the other 7 require >= 1.
    assert_eq!(
        client.get_team_limits(team_a.id).await?,
        TeamLimits::default()
    );
    let cpu = TeamLimitsUpdate {
        max_vcpu: LimitPatch::Set(4),
        ..TeamLimitsUpdate::default()
    };
    let ram = TeamLimitsUpdate {
        max_ram_mb: LimitPatch::Set(8192),
        ..TeamLimitsUpdate::default()
    };
    let (first, second) = tokio::try_join!(
        client.update_team_limits(team_a.id, cpu),
        client.update_team_limits(team_a.id, ram),
    )?;
    assert_eq!(first.context("CPU limits")?.max_vcpu, Some(4));
    assert_eq!(second.context("RAM limits")?.max_ram_mb, Some(8192));
    let mut limits = TeamLimits {
        max_vcpu: Some(4),
        max_ram_mb: Some(8192),
        ..TeamLimits::default()
    };
    assert_eq!(client.get_team_limits(team_a.id).await?, limits);

    // Setting all 8 fields, including concurrent_sandboxes = 0 (parked team).
    let full = client
        .update_team_limits(
            team_a.id,
            TeamLimitsUpdate {
                max_length_hours: LimitPatch::Set(24),
                concurrent_sandboxes: LimitPatch::Set(0),
                concurrent_template_builds: LimitPatch::Set(2),
                disk_mb: LimitPatch::Set(65536),
                api_team_rps_list: LimitPatch::Set(15),
                api_team_rps_delete: LimitPatch::Set(5),
                ..TeamLimitsUpdate::default()
            },
        )
        .await?
        .context("full limits")?;
    limits.max_length_hours = Some(24);
    limits.concurrent_sandboxes = Some(0);
    limits.concurrent_template_builds = Some(2);
    limits.disk_mb = Some(65536);
    limits.api_team_rps_list = Some(15);
    limits.api_team_rps_delete = Some(5);
    assert_eq!(full, limits);

    let cleared = client
        .update_team_limits(
            team_a.id,
            TeamLimitsUpdate {
                max_vcpu: LimitPatch::Clear,
                concurrent_sandboxes: LimitPatch::Clear,
                ..TeamLimitsUpdate::default()
            },
        )
        .await?;
    limits.max_vcpu = None;
    limits.concurrent_sandboxes = None;
    assert_eq!(cleared, Some(limits));

    // Zero is rejected for positive-only limits; values > i64::MAX are rejected.
    for invalid_update in [
        TeamLimitsUpdate {
            max_vcpu: LimitPatch::Set(0),
            ..TeamLimitsUpdate::default()
        },
        TeamLimitsUpdate {
            concurrent_template_builds: LimitPatch::Set(0),
            ..TeamLimitsUpdate::default()
        },
        TeamLimitsUpdate {
            disk_mb: LimitPatch::Set(0),
            ..TeamLimitsUpdate::default()
        },
        TeamLimitsUpdate {
            api_team_rps_list: LimitPatch::Set(0),
            ..TeamLimitsUpdate::default()
        },
        TeamLimitsUpdate {
            api_team_rps_delete: LimitPatch::Set(0),
            ..TeamLimitsUpdate::default()
        },
        TeamLimitsUpdate {
            max_vcpu: LimitPatch::Set(u64::MAX),
            ..TeamLimitsUpdate::default()
        },
    ] {
        assert!(matches!(
            client.update_team_limits(team_a.id, invalid_update).await,
            Err(MetaError::InvalidRequest { .. })
        ));
    }
    assert!(client
        .update_team_limits(TeamId::new(i64::MAX)?, cpu)
        .await?
        .is_none());

    // Enforce concurrent_template_builds atomically across waiting (fresh) and building jobs.
    let quota_team = create_team(client, "build-quota", &suffix).await?;
    client
        .update_team_limits(
            quota_team.id,
            TeamLimitsUpdate {
                concurrent_template_builds: LimitPatch::Set(1),
                ..TeamLimitsUpdate::default()
            },
        )
        .await?;
    let quota_target = BuildTarget::Template {
        alias: None,
        resources: SandboxResources::default(),
    };
    let job_one = SnapshotId::generate();
    client
        .create_build_job(quota_team.id, job_one.clone(), quota_target.clone())
        .await?;
    let job_two = SnapshotId::generate();
    assert!(matches!(
        client
            .create_build_job(quota_team.id, job_two.clone(), quota_target.clone())
            .await,
        Err(MetaError::BuildConcurrencyLimitReached { limit: 1 })
    ));
    // Backdate job_one's waiting timestamp beyond 15 minutes: orphaned waiting jobs no longer block.
    let stale_ts = now_unix_ms() - 16 * 60 * 1000;
    sql_rows(
        database,
        &format!(
            "UPDATE build_jobs SET created_at = {stale_ts} WHERE build_id = '{job_one}' RETURNING status"
        ),
    )
    .await?;
    client
        .create_build_job(quota_team.id, job_two.clone(), quota_target.clone())
        .await?;
    // Transitioning job_two to building keeps blocking job_three even if backdated.
    client
        .update_build_job(
            job_two.clone(),
            BuildJobTransition::Start {
                owner_node_id: Some("node-a".into()),
            },
        )
        .await?;
    sql_rows(
        database,
        &format!(
            "UPDATE build_jobs SET created_at = {stale_ts} WHERE build_id = '{job_two}' RETURNING status"
        ),
    )
    .await?;
    assert!(matches!(
        client
            .create_build_job(quota_team.id, SnapshotId::generate(), quota_target.clone())
            .await,
        Err(MetaError::BuildConcurrencyLimitReached { limit: 1 })
    ));
    // Finishing job_two frees the concurrency slot.
    client
        .update_build_job(job_two, BuildJobTransition::Finish { image_digest: None })
        .await?;
    client
        .create_build_job(quota_team.id, SnapshotId::generate(), quota_target)
        .await?;
    Ok(())
}

#[tokio::test]
async fn tenancy_migration_assigns_existing_resources_to_admin() -> Result<()> {
    let root = tempfile::tempdir()?;
    Box::pin(exercise_tenancy_upgrade(&DatabaseConfig::Sqlite {
        path: root.path().join("upgrade.sqlite3"),
    }))
    .await?;
    if let Ok(url) = std::env::var("AENV_TEST_DATABASE_URL") {
        // The upgrade needs a database that has only the first migration applied.
        let name = format!("aenv_tenancy_upgrade_{}", Uuid::now_v7().simple());
        let admin = DatabaseConfig::Postgres { url: url.clone() };
        sql_rows(&admin, &format!("CREATE DATABASE {name}")).await?;
        let (base, query) = url
            .split_once('?')
            .map_or((url.as_str(), None), |(b, q)| (b, Some(q)));
        let prefix = &base[..base
            .rfind('/')
            .context("database URL has no database name")?];
        let fresh = match query {
            Some(query) => format!("{prefix}/{name}?{query}"),
            None => format!("{prefix}/{name}"),
        };
        let result = Box::pin(exercise_tenancy_upgrade(&DatabaseConfig::Postgres {
            url: fresh,
        }))
        .await;
        sql_rows(&admin, &format!("DROP DATABASE {name} WITH (FORCE)")).await?;
        result?;
    }
    Ok(())
}

async fn apply_first_migration(database: &DatabaseConfig) -> Result<()> {
    use sqlx::migrate::{Migration, MigrationType, Migrator};
    use sqlx::SqlSafeStr;

    let sql = match database {
        DatabaseConfig::Postgres { .. } => {
            include_str!("../migrations/postgres/0001_metadata_schema.sql")
        }
        DatabaseConfig::Sqlite { .. } => {
            include_str!("../migrations/sqlite/0001_metadata_schema.sql")
        }
    };
    let migrator = Migrator::with_migrations(vec![Migration::new(
        1,
        "metadata schema".into(),
        MigrationType::Simple,
        sql.into_sql_str(),
        false,
    )]);
    match database {
        DatabaseConfig::Postgres { url } => {
            let pool = sqlx::PgPool::connect(url).await?;
            migrator.run(&pool).await?;
            pool.close().await;
        }
        DatabaseConfig::Sqlite { path } => {
            let pool = sqlx::SqlitePool::connect_with(
                sqlx::sqlite::SqliteConnectOptions::new()
                    .filename(path)
                    .create_if_missing(true),
            )
            .await?;
            migrator.run(&pool).await?;
            pool.close().await;
        }
    }
    Ok(())
}

async fn exercise_tenancy_upgrade(database: &DatabaseConfig) -> Result<()> {
    apply_first_migration(database).await?;
    let snapshot_id = SnapshotId::generate();
    let build_id = SnapshotId::generate();
    let image = PublishedImage::new(
        "amd64".into(),
        vec![LayerRef::Managed(layer('5'))],
        json!({}),
    );
    let (digest, payload) = image.encode()?;
    let untagged = PublishedImage::new(
        "amd64".into(),
        vec![LayerRef::Managed(layer('6'))],
        json!({}),
    );
    let (untagged_digest, untagged_payload) = untagged.encode()?;
    let target = serde_json::to_string(&BuildTarget::Template {
        alias: None,
        resources: SandboxResources::default(),
    })?;
    for statement in [
        format!(
            "INSERT INTO snapshots (snapshot_id, source_kind, alias, state, placement, created_at, updated_at)
             VALUES ('{snapshot_id}', 'template', 'legacy', 'active', 'distributed', 1, 1)"
        ),
        "INSERT INTO volumes (volume_id, name, mode, size_mb, status)
         VALUES ('vol_legacy', 'legacy', 'exclusive', 64, 'ready')"
            .to_owned(),
        format!(
            "INSERT INTO images (digest, payload_json) VALUES ('{digest}', '{}')",
            String::from_utf8(payload)?
        ),
        format!(
            "INSERT INTO images (digest, payload_json) VALUES ('{untagged_digest}', '{}')",
            String::from_utf8(untagged_payload)?
        ),
        format!(
            "INSERT INTO image_tags (name, tag, image_digest) VALUES ('legacy', 'v1', '{digest}')"
        ),
        format!(
            "INSERT INTO image_tags (name, tag, image_digest, source_manifest_digest)
             VALUES ('legacy', 'stable', '{digest}', 'sha256:legacy-source')"
        ),
        format!(
            "INSERT INTO build_jobs (build_id, status, target_json, created_at, updated_at)
             VALUES ('{build_id}', 'waiting', '{target}', 1, 1)"
        ),
    ] {
        sql_rows(database, &statement).await?;
    }

    database.migrate().await?;
    assert!(database.status().await?.pending.is_empty());
    let server = MetaServer::open(database).await?;
    let entry = server
        .get_snapshot(ADMIN, "legacy")
        .await?
        .context("legacy template")?;
    assert_eq!(
        (entry.id, entry.team, entry.public),
        (snapshot_id.clone(), TeamRef::default_team(), false)
    );
    assert_eq!(
        server
            .get_volume(ADMIN, "legacy")
            .await?
            .context("legacy volume")?
            .team_id,
        DEFAULT_TEAM_ID
    );
    assert!(server
        .get_image_tag(DEFAULT_TEAM_ID, &ImageTag::parse("legacy:v1")?)
        .await?
        .is_some());
    let (stable, _) = server
        .get_image_tag(DEFAULT_TEAM_ID, &ImageTag::parse("legacy:stable")?)
        .await?
        .context("legacy stable tag")?;
    assert_eq!(
        (
            stable.image_digest,
            stable.source_manifest_digest.as_deref()
        ),
        (digest.clone(), Some("sha256:legacy-source"))
    );
    // Images that predate tenancy belong to admin, tagged or not: each tag
    // became a row of its image, and an image without one kept a row.
    for digest in [&digest, &untagged_digest] {
        assert!(server.get_image(DEFAULT_TEAM_ID, digest).await?.is_some());
    }
    assert_eq!(
        image_rows(database, DEFAULT_TEAM_ID, &digest, ROW_TAG).await?,
        ["legacy:stable", "legacy:v1"]
    );
    assert_eq!(
        image_rows(database, DEFAULT_TEAM_ID, &untagged_digest, ROW_TAG).await?,
        [""]
    );
    // Every backfilled row has its own version 4 UUID.
    let image_ids = sql_rows(database, "SELECT CAST(image_id AS TEXT) FROM images").await?;
    let mut unique = BTreeSet::new();
    for id in &image_ids {
        let id = Uuid::parse_str(id)?;
        assert_eq!(id.get_version_num(), 4);
        unique.insert(id);
    }
    assert_eq!((image_ids.len(), unique.len()), (3, 3));
    let tags_table = sql_rows(database, "SELECT name FROM image_tags").await;
    assert!(tags_table.is_err(), "image_tags should be gone");
    server
        .put_image_tag(
            DEFAULT_TEAM_ID,
            &ImageTag::parse("legacy:v2")?,
            &untagged_digest,
            None,
        )
        .await?;
    assert_eq!(
        server
            .get_build_job(ADMIN, &build_id)
            .await?
            .context("legacy build job")?
            .team_id,
        DEFAULT_TEAM_ID
    );
    assert_eq!(
        server
            .get_team(DEFAULT_TEAM_ID)
            .await?
            .context("admin team")?
            .slug,
        TeamSlug::default_team()
    );
    // New teams created after migration advance the auto-increment sequence past admin (1).
    let created = server
        .create_team(TeamSlug::parse("post-upgrade")?, "Post Upgrade".into())
        .await?;
    assert_eq!(created.id, TeamId::new(2)?);
    // Any admin team is protected from bans, not only the built-in one.
    sql_rows(
        database,
        "UPDATE teams SET is_admin = TRUE WHERE team_id = 2",
    )
    .await?;
    assert!(matches!(
        server
            .update_team(
                created.id,
                TeamUpdate {
                    ban: Some(TeamBan::Banned { reason: None }),
                    ..TeamUpdate::default()
                },
            )
            .await,
        Err(MetaError::InvalidRequest { .. })
    ));
    // Foreign keys are enforced on `team_id`. An image names its owner and its
    // ID, a tag has both parts, and a team has each tag once.
    let image_id = Uuid::now_v7();
    for statement in [
        "INSERT INTO volumes (volume_id, name, mode, size_mb, status, team_id)
         VALUES ('vol_bad_owner', 'bad-owner', 'exclusive', 64, 'ready', 999999)"
            .to_owned(),
        format!(
            "INSERT INTO images (image_id, team_id, digest, payload_json)
             VALUES ('{image_id}', NULL, '{digest}', '{{}}')"
        ),
        format!(
            "INSERT INTO images (team_id, digest, payload_json)
             VALUES (1, '{digest}', '{{}}')"
        ),
        format!(
            "INSERT INTO images (image_id, team_id, digest, payload_json, tag)
             VALUES ('{image_id}', 1, '{digest}', '{{}}', 'v3')"
        ),
        format!(
            "INSERT INTO images (image_id, team_id, digest, payload_json, name, tag)
             VALUES ('{image_id}', 1, '{untagged_digest}', '{{}}', 'legacy', 'v1')"
        ),
    ] {
        assert!(
            sql_rows(database, &statement).await.is_err(),
            "expected invalid owner write to fail: {statement}"
        );
    }
    // Neither backend keeps the backfill default on the altered tables.
    // PostgreSQL requires an owner there. SQLite cannot add that constraint in
    // place, so a write that omits the owner stores NULL.
    for statement in [
        format!(
            "INSERT INTO snapshots (snapshot_id, source_kind, alias, state, placement, created_at, updated_at)
             VALUES ('{}', 'template', 'unowned', 'active', 'distributed', 1, 1)",
            SnapshotId::generate()
        ),
        "INSERT INTO volumes (volume_id, name, mode, size_mb, status)
         VALUES ('vol_unowned', 'unowned', 'exclusive', 64, 'ready')"
            .to_owned(),
        format!(
            "INSERT INTO build_jobs (build_id, status, target_json, created_at, updated_at)
             VALUES ('{}', 'waiting', '{target}', 1, 1)",
            SnapshotId::generate()
        ),
    ] {
        let unowned = sql_rows(database, &statement).await;
        if let DatabaseConfig::Sqlite { .. } = database {
            unowned?;
        } else {
            assert!(
                unowned.is_err(),
                "expected unowned write to fail: {statement}"
            );
        }
    }
    // An internal template never resolves or lists for a team, not even its
    // owner, while server paths still read it by ID or by its internal alias.
    assert!(
        server
            .set_snapshot_internal(DEFAULT_TEAM_ID, snapshot_id.clone(), "builder")
            .await?
    );
    for reference in ["builder".to_owned(), snapshot_id.to_string()] {
        assert!(server.get_snapshot(ADMIN, &reference).await?.is_none());
        let internal = server
            .get_internal_snapshot(&reference)
            .await?
            .context("internal template")?;
        assert_eq!((&internal.id, internal.public), (&snapshot_id, true));
    }
    assert!(server
        .list_snapshots(ADMIN, SnapshotListFilter::templates())
        .await?
        .is_empty());
    assert!(server
        .get_snapshot_by_id(&snapshot_id.to_string())
        .await?
        .is_some());
    if let DatabaseConfig::Sqlite { .. } = database {
        assert_eq!(
            sql_rows(
                database,
                "SELECT volume_id FROM volumes WHERE team_id IS NULL"
            )
            .await?,
            ["vol_unowned"]
        );
        assert!(
            sql_rows(database, "SELECT \"table\" FROM pragma_foreign_key_check")
                .await?
                .is_empty()
        );
    }
    server.close().await;
    Ok(())
}

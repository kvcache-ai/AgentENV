//! Metadata error translation and node-local snapshot GC pin ledger (`pins.db`).

use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;

use agentenv_domain::{ResourceKind, SnapshotId};
pub use agentenv_metadata::{
    DatabaseConfig, GcReport, GcStorage, MetaClient, MetaError, MetaResult, MetaServer,
    SnapshotEntry, SnapshotState,
};
use async_trait::async_trait;
use uuid::Uuid;

use crate::local_store::{LocalKvStore, LocalStoreDurability};
use crate::repository::{RepositoryError, RepositoryResult};

pub fn map_meta_error(error: MetaError) -> RepositoryError {
    match error {
        MetaError::InvalidRequest { reason } => RepositoryError::InvalidRequest { reason },
        conflict @ (MetaError::SnapshotConflict { .. }
        | MetaError::BuildConflict { .. }
        | MetaError::BuildConcurrencyLimitReached { .. }
        | MetaError::TeamConflict { .. }) => RepositoryError::InvalidRequest {
            reason: conflict.to_string(),
        },
        MetaError::AliasConflict {
            alias,
            existing,
            new_id,
        } => RepositoryError::AliasConflict {
            alias,
            existing,
            new_id,
        },
        error @ (MetaError::VolumeNotFound { .. }
        | MetaError::VolumeNameConflict { .. }
        | MetaError::VolumeReserved { .. }
        | MetaError::VolumeNotReady { .. }) => RepositoryError::InvalidRequest {
            reason: error.to_string(),
        },
        error @ MetaError::MissingLayers { .. } => RepositoryError::Unavailable {
            reason: error.to_string(),
        },
        MetaError::Unavailable { reason } => RepositoryError::Unavailable { reason },
        MetaError::Backend { message } => RepositoryError::Backend {
            message,
            source: None,
        },
    }
}

/// Runs a metadata commit that attaches managed layers. If GC reclaimed any
/// referenced layers before the commit transaction ran, restores them from the
/// local uploads and retries the commit once with the restored layer UUIDs.
pub(crate) async fn commit_with_layer_restore<T, E, F, Fut>(
    repository: &dyn crate::repository::Repository,
    layers: &[&agentenv_domain::ManagedLayerRef],
    uploads: &[crate::layer::PreparedLayerUpload],
    map_meta: impl Fn(MetaError) -> E,
    map_repo: impl Fn(RepositoryError) -> E,
    mut commit: F,
) -> Result<T, E>
where
    F: FnMut(Vec<String>) -> Fut,
    Fut: std::future::Future<Output = MetaResult<T>>,
{
    match commit(Vec::new()).await {
        Ok(value) => Ok(value),
        Err(MetaError::MissingLayers { uuids }) => {
            crate::repository::restore_missing_managed_layers(repository, layers, &uuids, uploads)
                .await
                .map_err(map_repo)?;
            commit(uuids).await.map_err(map_meta)
        }
        Err(error) => Err(map_meta(error)),
    }
}

/// Narrow snapshot GC pin interface used by the Orchestrator and `SnapshotHandle`.
#[async_trait]
pub trait SnapshotPinner: Send + Sync {
    async fn pin(&self, id: &SnapshotId) -> RepositoryResult<()>;
    fn unpin(&self, id: &SnapshotId);
}

const PINS_DB_DIR: &str = "pins.db";

struct PinEntry {
    pin_id: Uuid,
    refs: usize,
}

pub struct NodePins {
    meta: MetaClient,
    db: Option<LocalKvStore>,
    node_id: String,
    runtime: Option<tokio::runtime::Handle>,
    entries: Mutex<HashMap<SnapshotId, PinEntry>>,
}

impl NodePins {
    /// Opens `<root>/pins.db`, verifies persisted pins against SQL (newest first),
    /// keeps at most one live pin per snapshot at refcount 0, and releases any duplicates.
    pub async fn open(meta: MetaClient, root: &Path, node_id: String) -> anyhow::Result<Self> {
        let db = LocalKvStore::open(root.join(PINS_DB_DIR), LocalStoreDurability::Sync).await?;
        let mut by_snapshot = HashMap::<SnapshotId, Vec<Uuid>>::new();
        for (key, value) in db.entries().await? {
            let Some((pin_id, snapshot_id)) = std::str::from_utf8(&key)
                .ok()
                .and_then(|k| Uuid::parse_str(k).ok())
                .zip(
                    std::str::from_utf8(&value)
                        .ok()
                        .and_then(|v| SnapshotId::parse(v).ok()),
                )
            else {
                let _ = db.delete(key).await;
                continue;
            };
            by_snapshot.entry(snapshot_id).or_default().push(pin_id);
        }
        let mut entries = HashMap::<SnapshotId, PinEntry>::new();
        for (snapshot_id, mut pin_ids) in by_snapshot {
            // Check newest UUIDv7 first so an already-released older pin never
            // preempts a live pin protecting paused sandboxes on restart.
            pin_ids.sort_unstable_by(|a, b| b.cmp(a));
            let mut iter = pin_ids.into_iter();
            while let Some(pin_id) = iter.next() {
                match meta
                    .register_pin(
                        ResourceKind::Snapshot,
                        snapshot_id.to_string(),
                        pin_id,
                        Some(node_id.clone()),
                    )
                    .await
                {
                    Ok(()) => {
                        entries.insert(snapshot_id.clone(), PinEntry { pin_id, refs: 0 });
                        for stale in iter {
                            Self::release_now(&meta, Some(&db), snapshot_id.clone(), stale).await;
                        }
                        break;
                    }
                    Err(MetaError::Unavailable { .. }) => {
                        let _ = db.delete(pin_id.to_string().into_bytes()).await;
                    }
                    Err(error) => return Err(error.into()),
                }
            }
        }
        Ok(Self {
            meta,
            db: Some(db),
            node_id,
            runtime: tokio::runtime::Handle::try_current().ok(),
            entries: Mutex::new(entries),
        })
    }

    /// Creates an in-memory pin tracker for short-lived CLI processes (no `pins.db`).
    pub fn ephemeral(meta: MetaClient, owner_label: impl Into<String>) -> Self {
        Self {
            meta,
            db: None,
            node_id: owner_label.into(),
            runtime: tokio::runtime::Handle::try_current().ok(),
            entries: Mutex::new(HashMap::new()),
        }
    }

    pub async fn pin_snapshot(&self, id: &SnapshotId) -> RepositoryResult<()> {
        if let Some(entry) = self.entries.lock().unwrap().get_mut(id) {
            entry.refs += 1;
            return Ok(());
        }

        let pin_id = Uuid::now_v7();
        self.meta
            .register_pin(
                ResourceKind::Snapshot,
                id.to_string(),
                pin_id,
                Some(self.node_id.clone()),
            )
            .await
            .map_err(map_meta_error)?;

        if let Some(db) = &self.db {
            if let Err(error) = db
                .put(pin_id.to_string().into_bytes(), id.to_string().into_bytes())
                .await
            {
                // Compensate the SQL pin immediately so a local ledger write failure
                // cannot leave an unrecoverable orphan pin blocking GC.
                Self::release_now(&self.meta, None, id.clone(), pin_id).await;
                return Err(RepositoryError::backend("persist snapshot pin", error));
            }
        }

        let duplicate = {
            let mut entries = self.entries.lock().unwrap();
            match entries.get_mut(id) {
                Some(entry) => {
                    entry.refs += 1;
                    true
                }
                None => {
                    entries.insert(id.clone(), PinEntry { pin_id, refs: 1 });
                    false
                }
            }
        };
        if duplicate {
            self.spawn_release(id.clone(), pin_id);
        }
        Ok(())
    }

    pub fn unpin_snapshot(&self, id: &SnapshotId) {
        if let Some(pin_id) = self.decrement(id) {
            self.spawn_release(id.clone(), pin_id);
        }
    }

    pub async fn unpin_snapshot_and_wait(&self, id: &SnapshotId) {
        if let Some(pin_id) = self.decrement(id) {
            Self::release_now(&self.meta, self.db.as_ref(), id.clone(), pin_id).await;
        }
    }

    fn decrement(&self, id: &SnapshotId) -> Option<Uuid> {
        let mut entries = self.entries.lock().unwrap();
        let entry = entries.get_mut(id)?;
        if entry.refs > 1 {
            entry.refs -= 1;
            return None;
        }
        entries.remove(id).map(|entry| entry.pin_id)
    }

    pub fn release_orphans(&self) {
        let mut released = Vec::new();
        self.entries.lock().unwrap().retain(|id, entry| {
            if entry.refs == 0 {
                released.push((id.clone(), entry.pin_id));
                false
            } else {
                true
            }
        });
        for (id, pin_id) in released {
            self.spawn_release(id, pin_id);
        }
    }

    async fn release_now(
        meta: &MetaClient,
        db: Option<&LocalKvStore>,
        id: SnapshotId,
        pin_id: Uuid,
    ) {
        if !matches!(
            meta.release_pin(ResourceKind::Snapshot, id.to_string(), pin_id)
                .await,
            Err(MetaError::Backend { .. })
        ) {
            if let Some(db) = db {
                let _ = db.delete(pin_id.to_string().into_bytes()).await;
            }
        }
    }

    fn spawn_release(&self, id: SnapshotId, pin_id: Uuid) {
        let Some(rt) = tokio::runtime::Handle::try_current()
            .ok()
            .or_else(|| self.runtime.clone())
        else {
            return;
        };
        let (meta, db) = (self.meta.clone(), self.db.clone());
        rt.spawn(async move {
            Self::release_now(&meta, db.as_ref(), id, pin_id).await;
        });
    }
}

#[async_trait]
impl SnapshotPinner for NodePins {
    async fn pin(&self, id: &SnapshotId) -> RepositoryResult<()> {
        self.pin_snapshot(id).await
    }

    fn unpin(&self, id: &SnapshotId) {
        self.unpin_snapshot(id);
    }
}

#[cfg(test)]
pub(crate) async fn test_meta(root: &Path) -> (MetaServer, MetaClient) {
    let db = DatabaseConfig::Sqlite {
        path: root.join("metadata.sqlite3"),
    };
    db.migrate().await.expect("migrate test metadata db");
    let server = MetaServer::open(&db)
        .await
        .expect("open test metadata server");
    let client = agentenv_metadata::transport::embedded(server.clone());
    (server, client)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use agentenv_domain::{
        Scope, SnapshotManifest, SnapshotRecord, SnapshotSource, DEFAULT_TEAM_ID,
    };

    use super::*;

    fn sandbox_record() -> SnapshotRecord {
        let mut record = SnapshotRecord::mock_ready(SnapshotManifest::default());
        record.config.source = SnapshotSource::Sandbox {
            source_sandbox_id: "pin-test-sbx".into(),
            source_sandbox_metadata: None,
        };
        record
    }

    async fn wait_pin_released(server: &MetaServer, snap_id: &SnapshotId, pin_id: Uuid) -> bool {
        for _ in 0..200 {
            if matches!(
                server
                    .register_pin(
                        ResourceKind::Snapshot,
                        &snap_id.to_string(),
                        pin_id,
                        Some("node-a".into()),
                    )
                    .await,
                Err(MetaError::Unavailable { .. })
            ) {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        false
    }

    #[tokio::test]
    async fn restart_claims_paused_pin_and_releases_orphan_pins() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let (server, meta) = test_meta(root.path()).await;

        let s_paused = sandbox_record();
        let s_orphan = sandbox_record();
        server
            .register_snapshot(DEFAULT_TEAM_ID, s_paused.clone(), &[])
            .await?;
        server
            .register_snapshot(DEFAULT_TEAM_ID, s_orphan.clone(), &[])
            .await?;

        let node1 = NodePins::open(meta.clone(), root.path(), "node-a".into()).await?;
        node1.pin_snapshot(&s_paused.id).await?;
        node1.pin_snapshot(&s_paused.id).await?;
        node1.pin_snapshot(&s_orphan.id).await?;
        node1.unpin_snapshot(&s_paused.id);
        drop(node1);

        let kv =
            LocalKvStore::open(root.path().join(PINS_DB_DIR), LocalStoreDurability::Sync).await?;
        let entries = kv.entries().await?;
        assert_eq!(entries.len(), 2);
        let (mut paused_pin, mut orphan_pin) = (None, None);
        for (k, v) in entries {
            let pin_id = Uuid::parse_str(std::str::from_utf8(&k)?)?;
            let snap_id = SnapshotId::parse(std::str::from_utf8(&v)?)?;
            if snap_id == s_paused.id {
                paused_pin = Some(pin_id);
            } else if snap_id == s_orphan.id {
                orphan_pin = Some(pin_id);
            }
        }
        let (paused_pin, orphan_pin) = (paused_pin.unwrap(), orphan_pin.unwrap());
        drop(kv);

        server
            .retire_snapshot(Scope::DEFAULT_TEAM, s_paused.id.clone())
            .await?;
        server
            .retire_snapshot(Scope::DEFAULT_TEAM, s_orphan.id.clone())
            .await?;

        let node2 = NodePins::open(meta.clone(), root.path(), "node-a".into()).await?;
        node2.pin_snapshot(&s_paused.id).await?;
        node2.release_orphans();
        assert!(wait_pin_released(&server, &s_orphan.id, orphan_pin).await);
        server
            .register_pin(
                ResourceKind::Snapshot,
                &s_paused.id.to_string(),
                paused_pin,
                Some("node-a".into()),
            )
            .await?;

        node2.unpin_snapshot(&s_paused.id);
        assert!(wait_pin_released(&server, &s_paused.id, paused_pin).await);
        server.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn missing_duplicate_and_ephemeral_snapshot_pins() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let (server, meta) = test_meta(root.path()).await;

        let record = sandbox_record();
        let node = NodePins::open(meta.clone(), root.path(), "node-a".into()).await?;
        assert!(matches!(
            node.pin_snapshot(&record.id).await,
            Err(RepositoryError::Unavailable { .. })
        ));
        server
            .register_snapshot(DEFAULT_TEAM_ID, record.clone(), &[])
            .await?;
        node.pin_snapshot(&record.id).await?;
        drop(node);

        // Simulate a crash leaving two persisted pins for the same snapshot in pins.db.
        let extra_pin = Uuid::now_v7();
        server
            .register_pin(
                ResourceKind::Snapshot,
                &record.id.to_string(),
                extra_pin,
                Some("node-a".into()),
            )
            .await?;
        let kv =
            LocalKvStore::open(root.path().join(PINS_DB_DIR), LocalStoreDurability::Sync).await?;
        kv.put(
            extra_pin.to_string().into_bytes(),
            record.id.to_string().into_bytes(),
        )
        .await?;
        let entries = kv.entries().await?;
        assert_eq!(entries.len(), 2);
        let persisted_pins: Vec<Uuid> = entries
            .iter()
            .map(|(k, _)| Uuid::parse_str(std::str::from_utf8(k).unwrap()).unwrap())
            .collect();
        drop(kv);

        server
            .retire_snapshot(Scope::DEFAULT_TEAM, record.id.clone())
            .await?;
        let node2 = NodePins::open(meta.clone(), root.path(), "node-a".into()).await?;
        node2.release_orphans();
        for pin_id in persisted_pins {
            assert!(wait_pin_released(&server, &record.id, pin_id).await);
        }

        let exported = sandbox_record();
        server
            .register_snapshot(DEFAULT_TEAM_ID, exported.clone(), &[])
            .await?;
        let ephemeral = NodePins::ephemeral(meta, "cli-export");
        ephemeral.pin_snapshot(&exported.id).await?;
        ephemeral.unpin_snapshot_and_wait(&exported.id).await;

        server.close().await;
        Ok(())
    }
}

//! Physical GC storage adapter for snapshot artifacts and shared managed layers.

use std::sync::Arc;

use agentenv_domain::{is_sha256_digest, SnapshotId};
use agentenv_metadata::{GcStorage, MetaClient, MetaServer};
use anyhow::Context;
use async_trait::async_trait;

use super::store::{delete_snapshot_artifacts, read_snapshot_content};
use crate::cfg::{AppConfig, MetadataStoreConfig};
use crate::repository::{Repository, RepositoryError};

/// Opens the configured metadata service for a Node, applying embedded SQLite
/// migrations when needed and wiring [`SnapshotGcStorage`] for embedded servers.
pub async fn open_node_metadata(config: &AppConfig) -> anyhow::Result<MetaClient> {
    if let MetadataStoreConfig::Embedded(db @ agentenv_metadata::DatabaseConfig::Sqlite { .. }) =
        config.database.store_config()?
    {
        db.migrate().await?;
    }
    open_metadata(config).await
}

/// Opens the configured metadata service, dialing `database.meta_address` when
/// set or starting an embedded [`MetaServer`] with [`SnapshotGcStorage`].
pub async fn open_metadata(config: &AppConfig) -> anyhow::Result<MetaClient> {
    open_metadata_with_mode(config, false).await
}

/// Opens the configured metadata service read-only when backed by embedded
/// SQLite, avoiding file creation or journal-mode writes on backups.
pub async fn open_metadata_read_only(config: &AppConfig) -> anyhow::Result<MetaClient> {
    open_metadata_with_mode(config, true).await
}

async fn open_metadata_with_mode(
    config: &AppConfig,
    read_only: bool,
) -> anyhow::Result<MetaClient> {
    match config.database.store_config()? {
        MetadataStoreConfig::Remote { address } => agentenv_metadata::transport::connect(&address)
            .await
            .with_context(|| format!("connect to metadata server at '{address}'")),
        MetadataStoreConfig::Embedded(db) => {
            let server = if read_only {
                MetaServer::open_read_only(&db).await?
            } else {
                MetaServer::open(&db)
                    .await?
                    .with_gc_storage(SnapshotGcStorage::open(config)?)
            };
            Ok(agentenv_metadata::transport::embedded(server))
        }
    }
}

/// Adapts a durable [`Repository`] for physical snapshot and managed-layer GC.
pub struct SnapshotGcStorage(pub Arc<dyn Repository>);

impl SnapshotGcStorage {
    pub fn open(config: &AppConfig) -> anyhow::Result<Arc<dyn GcStorage>> {
        Ok(Arc::new(Self(crate::repository::open_from_config(config)?)))
    }
}

#[async_trait]
impl GcStorage for SnapshotGcStorage {
    async fn delete_snapshot(&self, id: &SnapshotId) -> anyhow::Result<()> {
        let repo = self.0.as_ref();
        let publications = match read_snapshot_content(repo, id).await {
            Ok(Some((_, manifest))) => manifest.disk_publications,
            Ok(None) => Vec::new(),
            Err(RepositoryError::Backend {
                source: Some(source),
                ..
            }) if source.is::<serde_json::Error>() => {
                tracing::warn!(
                    snapshot_id = %id,
                    error = %source,
                    "retired snapshot.json is corrupt; deleting snapshot blobs anyway"
                );
                Vec::new()
            }
            Err(error) => return Err(error.into()),
        };
        Ok(delete_snapshot_artifacts(repo, id, &publications).await?)
    }

    async fn delete_layers(&self, digests: &[String]) -> Vec<anyhow::Result<()>> {
        let (valid_indices, valid_digests): (Vec<_>, Vec<_>) = digests
            .iter()
            .enumerate()
            .filter(|(_, digest)| is_sha256_digest(digest))
            .map(|(idx, digest)| (idx, digest.clone()))
            .unzip();
        let mut results: Vec<anyhow::Result<()>> = (0..digests.len())
            .map(|_| Err(anyhow::anyhow!("invalid stored layer digest")))
            .collect();
        if !valid_digests.is_empty() {
            for (idx, outcome) in valid_indices
                .into_iter()
                .zip(self.0.delete_managed_layers(&valid_digests).await)
            {
                results[idx] = outcome.map_err(anyhow::Error::from);
            }
        }
        results
    }
}

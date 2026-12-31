//! Physical GC storage adapter for snapshot artifacts and shared managed layers.

use std::sync::Arc;
use std::time::{Duration, Instant};

use agentenv_domain::{is_sha256_digest, SnapshotId};
use agentenv_metadata::{GcStorage, MetaClient, MetaServer};
use anyhow::Context;
use async_trait::async_trait;

use super::store::{delete_snapshot_artifacts, read_snapshot_content};
use crate::api_key::ApiKey;
use crate::cfg::{AppConfig, MetadataStoreConfig};
use crate::repository::{Repository, RepositoryError};

const REMOTE_METADATA_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const REMOTE_METADATA_INITIAL_BACKOFF: Duration = Duration::from_millis(250);
const REMOTE_METADATA_MAX_BACKOFF: Duration = Duration::from_secs(2);

/// Opens the configured metadata service for a Node, applying embedded SQLite
/// migrations when needed, retrying briefly while a standalone metadata service
/// finishes booting, and wiring [`SnapshotGcStorage`] for embedded servers.
pub async fn open_node_metadata(config: &AppConfig) -> anyhow::Result<MetaClient> {
    match config.database.store_config()? {
        MetadataStoreConfig::Embedded(db @ agentenv_metadata::DatabaseConfig::Sqlite { .. }) => {
            db.migrate().await?;
            open_metadata(config).await
        }
        MetadataStoreConfig::Embedded(_) => open_metadata(config).await,
        MetadataStoreConfig::Remote { address } => {
            connect_remote_with_retry(&address, &ApiKey::resolve(config)?).await
        }
    }
}

async fn connect_remote_with_retry(address: &str, api_key: &ApiKey) -> anyhow::Result<MetaClient> {
    let deadline = Instant::now() + REMOTE_METADATA_CONNECT_TIMEOUT;
    let mut backoff = REMOTE_METADATA_INITIAL_BACKOFF;
    loop {
        match agentenv_metadata::transport::connect(address, api_key.expose()).await {
            Ok(client) => return Ok(client),
            Err(error) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(error)
                        .with_context(|| format!("connect to metadata server at '{address}'"));
                }
                let delay = backoff.min(remaining);
                tracing::warn!(
                    target: "agentenv",
                    address = %address,
                    error = %error,
                    retry_in_ms = delay.as_millis() as u64,
                    "metadata service not ready yet; retrying startup connection"
                );
                tokio::time::sleep(delay).await;
                backoff = (backoff * 2).min(REMOTE_METADATA_MAX_BACKOFF);
            }
        }
    }
}

/// Opens the configured metadata service, dialing a remote `http(s)://`
/// `database.url` when configured or starting an embedded [`MetaServer`] with
/// [`SnapshotGcStorage`].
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
        MetadataStoreConfig::Remote { address } => {
            agentenv_metadata::transport::connect(&address, ApiKey::resolve(config)?.expose())
                .await
                .with_context(|| format!("connect to metadata server at '{address}'"))
        }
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

use std::sync::Arc;

use crate::db::{DatabaseConfig, DatabasePool};
use crate::gc::GcCursor;
use crate::GcStorage;

/// Unified metadata service and the database connections it owns.
///
/// Resource operations are implemented directly on [`MetaServer`] in their
/// respective domain modules (`snapshots`, `volumes`, `images`, `build_jobs`,
/// `layers`, and `gc`).
#[derive(Clone)]
pub struct MetaServer {
    pub(crate) database: DatabasePool,
    pub(crate) storage: Option<Arc<dyn GcStorage>>,
    pub(crate) gc_cursor: Arc<tokio::sync::Mutex<GcCursor>>,
    pub(crate) active_collections: Arc<tokio::sync::RwLock<()>>,
}

impl MetaServer {
    pub async fn open(config: &DatabaseConfig) -> anyhow::Result<Self> {
        Self::open_with_mode(config, false).await
    }

    /// Opens metadata without mutating SQLite files (no file creation or WAL
    /// journal-mode switch), for read-only inspection such as `import --dry-run`.
    pub async fn open_read_only(config: &DatabaseConfig) -> anyhow::Result<Self> {
        Self::open_with_mode(config, true).await
    }

    async fn open_with_mode(config: &DatabaseConfig, read_only: bool) -> anyhow::Result<Self> {
        // Inspect SQLite read-only first so missing/uninitialized files are never
        // created on disk when callers open metadata.
        if matches!(config, DatabaseConfig::Sqlite { .. }) {
            config.status().await?.ensure_ready()?;
        }
        let database = if read_only {
            config.open_read_only().await?
        } else {
            config.open().await?
        };
        let ready = database
            .migration_status()
            .await
            .and_then(|status| status.ensure_ready());
        if let Err(error) = ready {
            database.close().await;
            return Err(error);
        }
        Ok(Self {
            database,
            storage: None,
            gc_cursor: Default::default(),
            active_collections: Default::default(),
        })
    }

    pub fn with_gc_storage(mut self, storage: Arc<dyn GcStorage>) -> Self {
        self.storage = Some(storage);
        self
    }

    pub async fn health(&self) -> crate::MetaResult<()> {
        Ok(())
    }

    pub async fn close(&self) {
        let _drained = self.active_collections.write().await;
        self.database.close().await;
    }
}

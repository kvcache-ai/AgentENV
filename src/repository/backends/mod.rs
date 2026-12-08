pub(crate) mod oss;
pub(crate) mod posixfs;

use std::sync::Arc;

use anyhow::{Context, Result};

use super::{BlobKey, Repository};
use crate::cfg::{AppConfig, SnapshotRepositoryBackendKind};

pub(crate) use oss::OssRepository;
pub(crate) use posixfs::PosixFsRepository;

/// Open the configured durable artifact repository without starting
/// node-local runtime caches, resolvers, or P2P transports.
pub fn open_from_config(config: &AppConfig) -> Result<Arc<dyn Repository>> {
    match config.snapshot.repository_backend {
        SnapshotRepositoryBackendKind::PosixFs => {
            let posix = config.backend.posix_fs.as_ref().context(
                "backend.posix_fs config is required when repository_backend = posix_fs",
            )?;
            Ok(Arc::new(PosixFsRepository::new(
                posix.snapshot_store.join("repository"),
            )))
        }
        SnapshotRepositoryBackendKind::Oss => {
            let oss_config = config
                .backend
                .oss
                .as_ref()
                .context("backend.oss config is required when repository_backend = oss")?;
            Ok(Arc::new(OssRepository::from_config(
                oss_config,
                config.image_storage_policy(),
                &config.effective_snapshot_publish_compression(),
            )?))
        }
    }
}

/// Returns the managed-layers `repoBlobUrl` implied by `config` when the
/// configured repository serves layers remotely (OSS), or `None` for local POSIX.
pub(crate) fn managed_layers_repo_blob_url_from_config(config: &AppConfig) -> Option<String> {
    config
        .backend
        .oss
        .as_ref()
        .filter(|_| config.snapshot.repository_backend == SnapshotRepositoryBackendKind::Oss)
        .map(|oss| {
            BlobKey::managed_layers_repo_blob_url(
                &oss.bucket,
                oss.prefix.as_deref().unwrap_or_default(),
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cfg::ConfigManager;
    use std::path::Path;
    use tempfile::tempdir;

    #[test]
    fn open_from_config_accepts_stock_and_minimal_posix_configs() -> Result<()> {
        let workspace = Path::new(env!("CARGO_MANIFEST_DIR"));
        let bundled =
            ConfigManager::load_unvalidated(Some(&workspace.join("config/default.toml")))?;
        open_from_config(&bundled)?;

        let temp = tempdir()?;
        let minimal_cfg = temp.path().join("minimal-posix.toml");
        std::fs::write(&minimal_cfg, "home_path = \"./state\"\n")?;
        let minimal = ConfigManager::load_unvalidated(Some(&minimal_cfg))?;
        open_from_config(&minimal)?;
        Ok(())
    }
}

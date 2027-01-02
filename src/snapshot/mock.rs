use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Result;

use super::{
    build_snapshot_storage_from_config, RepositoryRuntimeResolver, SnapshotGcStorage,
    SnapshotManager, SnapshotRuntimeManifest,
};
use crate::repository::{Repository, SnapshotFile};

/// Join the recorder for a capture that the test will never publish. Normally
/// publication consumes this task. Dropping the handle alone leaves its VM
/// running when the test's Tokio runtime shuts down.
pub async fn wait_for_startup_recording(snapshot: impl AsRef<super::SnapshotHandle>) -> Result<()> {
    if let Some(recording) = snapshot.as_ref().take_startup_recording() {
        recording.trace.await?;
    }
    Ok(())
}

pub fn snapshot_config_for_test(source: super::SnapshotSource) -> super::SnapshotConfig {
    crate::snapshot::SnapshotConfig {
        source,
        context: super::CommandContext::default(),
        startup: None,
        resources: crate::types::SandboxResources::default(),
        runtime_versions: super::SnapshotRuntimeVersions {
            kernel_version: "kernel".to_string(),
            vmm_version: "firecracker".to_string(),
            envd_version: "envd".to_string(),
            tools_drive_version: crate::cfg::ConfigManager::global_config()
                .resolved_tools_version()
                .to_string(),
            tools_drive_source: None,
        },
        virtualization_mode: crate::cfg::ConfigManager::global_config().virtualization_mode,
        image_configs: crate::types::ImageConfigs::new(),
        volume_snapshots: Vec::new(),
        custom_extension_params: None,
    }
}

/// Test double for repository interactions that should stay unreachable:
/// every operation reports itself unsupported.
#[derive(Clone, Debug, Default)]
pub struct MockRepository;

impl Repository for MockRepository {}

/// Opens a SQLite-backed [`MetaServer`](agentenv_metadata::MetaServer) and
/// embedded [`MetaClient`](agentenv_metadata::MetaClient) under `root`, wired
/// with [`SnapshotGcStorage`] for `repository`.
pub async fn test_metadata(
    root: &Path,
    repository: Arc<dyn Repository>,
) -> (agentenv_metadata::MetaServer, agentenv_metadata::MetaClient) {
    let db = agentenv_metadata::DatabaseConfig::Sqlite {
        path: root.join("metadata.sqlite3"),
    };
    db.migrate().await.expect("migrate test metadata db");
    let server = agentenv_metadata::MetaServer::open(&db)
        .await
        .expect("open test metadata server")
        .with_gc_storage(Arc::new(SnapshotGcStorage(repository)));
    let meta = agentenv_metadata::transport::embedded(server.clone());
    (server, meta)
}

/// Opens a POSIX durable repository and node-local runtime resolver for tests.
pub fn test_posix_storage(
    store_root: &Path,
    local_root: PathBuf,
) -> Result<(Arc<dyn Repository>, Arc<RepositoryRuntimeResolver>)> {
    let mut config = crate::cfg::ConfigManager::global_config().clone();
    config.snapshot.repository_backend = crate::cfg::SnapshotRepositoryBackendKind::PosixFs;
    config.snapshot.local_root = local_root;
    config.backend.posix_fs = Some(crate::cfg::PosixFsBackendConfig {
        snapshot_store: store_root.to_path_buf(),
    });
    build_snapshot_storage_from_config(&config, None)
}

/// Opens a POSIX + SQLite [`SnapshotManager`] under `root` for tests.
pub async fn test_snapshot_manager(
    root: &Path,
) -> (agentenv_metadata::MetaServer, SnapshotManager) {
    let (repository, resolver) =
        test_posix_storage(root, root.to_path_buf()).expect("posix storage");
    let (server, meta) = test_metadata(root, Arc::clone(&repository)).await;
    let manager = SnapshotManager::from_parts(meta, repository, resolver, None);
    (server, manager)
}

/// Writes a minimal exported snapshot artifact set for snapshot publish/resolve tests.
pub fn write_mock_built_artifacts(
    root: &Path,
) -> Result<(PathBuf, PathBuf, SnapshotRuntimeManifest)> {
    std::fs::create_dir_all(root.join("rootfs"))?;

    let rootfs_lower = root.join("base.overlaybd.commit");
    let memory_lower = root.join("mem.overlaybd.commit");

    std::fs::write(&rootfs_lower, b"base-layer")?;
    std::fs::write(&memory_lower, b"mem-layer")?;
    let rootfs_descriptor = crate::digest::FileDigest::describe_blocking(&rootfs_lower)?;
    let memory_descriptor = crate::digest::FileDigest::describe_blocking(&memory_lower)?;
    let vm_state = root.join(SnapshotFile::VmState.name());
    let rootfs_image_config = root.join("rootfs/image.json");
    let memory_image_config = root.join("mem_image.json");
    std::fs::write(&vm_state, b"vm state")?;
    std::fs::write(
        &rootfs_image_config,
        format!(
            r#"{{
  "repoBlobUrl": "",
  "lowers": [{{ "file": "{}", "digest": "{}", "size": {} }}],
  "upper": {{}},
  "resultFile": ""
}}"#,
            rootfs_lower.display(),
            rootfs_descriptor.sha256,
            rootfs_descriptor.size
        ),
    )?;
    std::fs::write(
        &memory_image_config,
        format!(
            r#"{{"lowers":[{{"file":"{}","digest":"{}","size":{}}}]}}"#,
            memory_lower.display(),
            memory_descriptor.sha256,
            memory_descriptor.size
        ),
    )?;

    let mut manifest = SnapshotRuntimeManifest::new(
        crate::snapshot::FIRECRACKER_BACKEND,
        vm_state,
        memory_image_config,
        0,
        rootfs_image_config,
        32768,
        &[],
    )?;
    manifest.memory.layers = vec![crate::layer::LayerSource::File(
        overlaybd::layer::LayerFile::dense(
            memory_lower.clone(),
            uuid::Uuid::now_v7(),
            Some(overlaybd::LayerDescriptor {
                digest: memory_descriptor.sha256,
                size: memory_descriptor.size,
            }),
        ),
    )]
    .into();
    manifest.rootfs.layers = vec![crate::layer::LayerSource::File(
        overlaybd::layer::LayerFile::dense(
            rootfs_lower.clone(),
            uuid::Uuid::now_v7(),
            Some(overlaybd::LayerDescriptor {
                digest: rootfs_descriptor.sha256,
                size: rootfs_descriptor.size,
            }),
        ),
    )]
    .into();

    Ok((rootfs_lower, memory_lower, manifest))
}

//! Committed-snapshot rootfs image export: load the record, resolve the
//! target, and publish the rootfs layer stack plus the snapshot runtime OCI
//! config as a plain OCI image through `regctl`. Attached drives and memory
//! snapshots never participate.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::target::{
    resolve_snapshot_image_target, snapshot_managed_publication_for_target, SnapshotImageTarget,
};
use crate::digest;
use crate::layer::LayerRef;
use crate::repository::{
    layer_chain_for_refs, open_from_config as open_repository_from_config, BlobKey, BlobLocation,
    Repository, RepositoryError, RepositoryResult,
};
use crate::snapshot::acr::{
    build_oci_image_manifest, host_architecture_for_oci, snapshot_oci_config_blob, OciDescriptor,
    SnapshotOciConfigInput, SourceRegistryRepository,
};
use crate::snapshot::layer_size::{checked_layer_size, fill_missing_layer_size, is_managed_source};
use crate::snapshot::regctl::Regctl;
use crate::snapshot::{SnapshotId, SnapshotManifest};

/// Outcome of one snapshot image export.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct SnapshotImageResult {
    pub image_ref: String,
    pub manifest_digest: String,
    /// True when the target already carried the identical image; nothing was
    /// transferred.
    pub reused: bool,
}

fn layer_digest_size(layer: &LayerRef) -> (&str, u64) {
    match layer {
        LayerRef::External(external) => (&external.digest, external.size),
        LayerRef::Managed(managed) => (&managed.digest, managed.size),
    }
}

/// Orchestrates committed-snapshot rootfs image export.
pub struct SnapshotImageService {
    meta: agentenv_metadata::MetaClient,
    repository: Arc<dyn Repository>,
    pins: crate::metadata::NodePins,
    regctl: Regctl,
}

impl SnapshotImageService {
    /// Builds the service from an explicit [`AppConfig`], intentionally skipping
    /// the node-runtime resolver, artifact cache, layer store, and P2P machinery.
    pub fn from_config(
        config: &crate::cfg::AppConfig,
        meta: agentenv_metadata::MetaClient,
    ) -> anyhow::Result<Self> {
        let repository = open_repository_from_config(config)?;
        let pins = crate::metadata::NodePins::ephemeral(meta.clone(), "aenv-snapshot");
        Ok(Self {
            meta,
            repository,
            pins,
            regctl: Regctl::new(config.resolved_regctl_binary()),
        })
    }

    pub fn build_image_config(
        &self,
        record: &crate::snapshot::SnapshotRecord,
        image_index: usize,
    ) -> RepositoryResult<overlaybd::config::ImageConfig> {
        use overlaybd::config::DownloadConfig;
        let manifest = record
            .manifest
            .as_ref()
            .ok_or_else(|| RepositoryError::InvalidRequest {
                reason: format!("snapshot '{}' has no committed images", record.id),
            })?;
        let layers = Self::selected_layers(manifest, image_index)?;
        let mut image = layer_chain_for_refs(self.repository.as_ref(), layers)?.to_runtime_config();
        image.download_override = Some(DownloadConfig {
            enable: false,
            ..Default::default()
        });
        overlaybd::config::validate_image_config(&image).map_err(|error| {
            RepositoryError::InvalidRequest {
                reason: format!("invalid snapshot image configuration: {error}"),
            }
        })?;
        Ok(image)
    }

    pub async fn record(
        &self,
        reference: &str,
    ) -> RepositoryResult<crate::snapshot::SnapshotRecord> {
        crate::snapshot::store::get_snapshot(&self.meta, self.repository.as_ref(), reference)
            .await?
            .ok_or_else(|| RepositoryError::SnapshotNotFound {
                lookup: reference.to_owned(),
            })
    }

    pub async fn export_image(
        &self,
        reference: &str,
        image_index: usize,
        target_repository: Option<&str>,
        tag: Option<&str>,
    ) -> RepositoryResult<SnapshotImageResult> {
        let record = self.record(reference).await?;
        let committed =
            record
                .manifest
                .as_ref()
                .ok_or_else(|| RepositoryError::InvalidRequest {
                    reason: format!(
                        "snapshot '{reference}' has no committed artifacts to export yet"
                    ),
                })?;
        let mut selected = committed.clone();
        let mut config = record.config;
        if image_index != 0 {
            selected.rootfs_layers = Self::selected_layers(committed, image_index)?.to_vec();
            config.image_configs = crate::types::ImageConfigs::new();
            config.context = crate::snapshot::CommandContext::default();
        }
        self.pins.pin_snapshot(&record.id).await?;
        let result = self
            .publish_committed_rootfs(&record.id, &config, &selected, target_repository, tag)
            .await;
        self.pins.unpin_snapshot_and_wait(&record.id).await;
        result
    }

    fn selected_layers(manifest: &SnapshotManifest, index: usize) -> RepositoryResult<&[LayerRef]> {
        if index == 0 {
            return Ok(&manifest.rootfs_layers);
        }
        let Some(crate::snapshot::CommittedAttachedDrive::Overlaybd { layers, .. }) =
            manifest.attached_drives.get(index - 1)
        else {
            return Err(RepositoryError::InvalidRequest {
                reason: format!("snapshot has no disk image {index}"),
            });
        };
        Ok(layers)
    }

    /// Publishes one committed rootfs. The deterministic manifest digest
    /// decides: identical digest at the target ref ⇒ `reused`, different ⇒
    /// conflict rejected, missing ⇒ upload only the blobs the target lacks,
    /// then `manifest put`.
    async fn publish_committed_rootfs(
        &self,
        snapshot_id: &SnapshotId,
        config: &crate::snapshot::SnapshotConfig,
        committed: &SnapshotManifest,
        target_repository: Option<&str>,
        tag: Option<&str>,
    ) -> RepositoryResult<SnapshotImageResult> {
        let target = resolve_snapshot_image_target(snapshot_id, committed, target_repository, tag)
            .map_err(|error| RepositoryError::InvalidRequest {
                reason: error.to_string(),
            })?;
        if committed.rootfs_layers.is_empty() {
            return Err(RepositoryError::InvalidRequest {
                reason: "committed snapshot has no rootfs layers to export".to_string(),
            });
        }

        // The snapshot config and the manifest are deterministic per snapshot
        // and tag, so the manifest digest identifies the exact image.
        let config_input =
            SnapshotOciConfigInput::new(&config.context, config.image_configs.rootfs_config());
        let (config_bytes, config_digest, config_size) =
            snapshot_oci_config_blob(host_architecture_for_oci(), config_input)?;
        let target_repository = format!("{}/{}", target.registry, target.repository);
        let mut layers = committed.rootfs_layers.clone();
        let mut descriptors = Vec::with_capacity(layers.len());
        for layer in &mut layers {
            fill_missing_layer_size(
                layer,
                self.repository.as_ref(),
                &self.regctl,
                None,
                Some(&target_repository),
            )
            .await?;
            let (digest, size) = layer_digest_size(layer);
            descriptors.push(OciDescriptor::overlaybd_layer(digest.to_string(), size));
        }
        let manifest = build_oci_image_manifest(
            OciDescriptor::config(config_digest.clone(), config_size),
            descriptors,
            &target.tag,
        )?;
        let manifest_digest = digest::sha256_digest(&manifest);

        let image_ref = target.image_ref();
        if let Some(publication) = snapshot_managed_publication_for_target(committed, &target) {
            tracing::warn!(
                snapshot_id = %snapshot_id,
                image_ref = %image_ref,
                manifest_digest = %publication.manifest_digest,
                "target image reference is recorded as a snapshot-managed publication and may be deleted when the snapshot is deleted"
            );
        }
        match self.regctl.manifest_head(&image_ref).await? {
            Some(existing) if existing == manifest_digest => {
                // Older exporters could publish an incorrect descriptor for a
                // blob already present at the target. Don't endorse it on reuse.
                for layer in &layers {
                    let (digest, size) = layer_digest_size(layer);
                    let actual = self
                        .regctl
                        .require_blob_size(&target_repository, digest)
                        .await?;
                    checked_layer_size(digest, size, actual)?;
                }
                return Ok(SnapshotImageResult {
                    image_ref,
                    manifest_digest,
                    reused: true,
                });
            }
            Some(existing) => {
                return Err(RepositoryError::InvalidRequest {
                    reason: format!(
                        "target image ref '{image_ref}' already points to manifest {existing}, \
                         refusing to overwrite it with {manifest_digest}; choose another tag"
                    ),
                });
            }
            None => {}
        }

        // Payloads (config, manifest, managed layers) materialize under this
        // tempdir so regctl children can stream them from file descriptors.
        let tempdir = tempfile::tempdir()
            .map_err(|e| RepositoryError::backend("create snapshot image export tempdir", e))?;
        let config_path = write_payload(tempdir.path(), "config.json", &config_bytes).await?;
        let manifest_path = write_payload(tempdir.path(), "manifest.json", &manifest).await?;
        for layer in &layers {
            self.ensure_layer_blob(&target, &target_repository, layer, tempdir.path())
                .await?;
        }
        if self
            .regctl
            .blob_size(&target_repository, &config_digest)
            .await?
            .is_none()
        {
            self.regctl
                .blob_put(&target_repository, &config_digest, &config_path)
                .await?;
        }
        self.regctl.manifest_put(&image_ref, &manifest_path).await?;
        Ok(SnapshotImageResult {
            image_ref,
            manifest_digest,
            reused: false,
        })
    }

    /// Ensures one rootfs layer blob exists in the target repository. The
    /// `blob head` probe runs first, so blobs the target already has are
    /// neither materialized nor transferred.
    async fn ensure_layer_blob(
        &self,
        target: &SnapshotImageTarget,
        target_repository: &str,
        layer: &LayerRef,
        tempdir: &Path,
    ) -> RepositoryResult<()> {
        let (layer_digest, size) = layer_digest_size(layer);
        if let Some(actual) = self
            .regctl
            .blob_size(target_repository, layer_digest)
            .await?
        {
            checked_layer_size(layer_digest, size, actual)?;
            return Ok(());
        }
        match layer {
            LayerRef::External(external)
                if !is_managed_source(self.repository.as_ref(), &external.repo_blob_url) =>
            {
                let source = SourceRegistryRepository::parse(&external.repo_blob_url)?;
                let source_repository = format!("{}/{}", source.registry, source.repository);
                if source_repository == target_repository {
                    return Err(RepositoryError::ArtifactNotFound {
                        artifact: format!("{source_repository}@{layer_digest}"),
                    });
                }
                let actual = self
                    .regctl
                    .require_blob_size(&source_repository, layer_digest)
                    .await?;
                checked_layer_size(layer_digest, size, actual)?;
                if source.registry != target.registry {
                    self.regctl
                        .blob_pipe(&source_repository, target_repository, layer_digest)
                        .await
                } else {
                    self.regctl
                        .blob_copy(&source_repository, target_repository, layer_digest)
                        .await
                }
            }
            _ => {
                let path = self
                    .materialize_managed_layer(layer_digest, size, tempdir)
                    .await?;
                self.regctl
                    .blob_put(target_repository, layer_digest, &path)
                    .await
            }
        }
    }

    /// Locates one managed rootfs layer locally through [`Repository`]:
    /// in-place local blobs are validated without copying; remote blobs are
    /// downloaded to `tempdir`. Both branches verify the byte size against the
    /// committed record.
    async fn materialize_managed_layer(
        &self,
        digest: &str,
        size: u64,
        tempdir: &Path,
    ) -> RepositoryResult<PathBuf> {
        let key = BlobKey::Layer(digest.to_string());
        match self.repository.locate_blob(&key)? {
            BlobLocation::Local(path) => {
                let metadata = tokio::fs::metadata(&path).await.map_err(|error| {
                    if error.kind() == std::io::ErrorKind::NotFound {
                        RepositoryError::ManagedLayerNotFound {
                            digest: digest.to_string(),
                        }
                    } else {
                        RepositoryError::backend(
                            format!("stat managed layer '{}' at {}", digest, path.display()),
                            error,
                        )
                    }
                })?;
                checked_layer_size(digest, size, metadata.len())?;
                Ok(path)
            }
            BlobLocation::Remote(_) => {
                let name = digest.replace([':', '/'], "_");
                let destination = tempdir.join(format!("{name}.overlaybd.commit"));
                let downloaded = self
                    .repository
                    .fetch_blob(&key, &destination)
                    .await
                    .map_err(|error| match error {
                        RepositoryError::ArtifactNotFound { .. } => {
                            RepositoryError::ManagedLayerNotFound {
                                digest: digest.to_string(),
                            }
                        }
                        other => other,
                    })?;
                checked_layer_size(digest, size, downloaded)?;
                Ok(destination)
            }
        }
    }
}

#[cfg(test)]
fn rootfs_layer_key(digest: &str) -> BlobKey {
    BlobKey::Layer(digest.to_owned())
}

/// Writes one regctl payload file (config or manifest JSON) into `tempdir`.
async fn write_payload(tempdir: &Path, name: &str, bytes: &[u8]) -> RepositoryResult<PathBuf> {
    let path = tempdir.join(name);
    tokio::fs::write(&path, bytes)
        .await
        .map_err(|e| RepositoryError::backend(format!("write {name} payload"), e))?;
    Ok(path)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fs;

    use serde_json::json;
    use tempfile::TempDir;

    use super::super::target::SnapshotImageTargetError;
    use super::*;
    use crate::repository::backends::PosixFsRepository;
    use crate::snapshot::mock::test_metadata;
    use crate::snapshot::regctl::fixture::{
        argv_lines, blob_path, external_ref, install_fake_regctl, managed_ref, seed_blob,
        seed_manifest, stored_manifest,
    };
    use crate::snapshot::{
        rootfs_snapshot_image_tag, CommandContext, PersistedDiskImagePublication,
        SnapshotPlacement, SnapshotRecord, SnapshotSource,
    };

    const TARGET_REPOSITORY: &str = "reg.example/team/newapp";
    const TARGET_REF: &str = "reg.example/team/newapp:snap-1";
    const SRC_URL: &str = "https://reg.example/v2/team/app/blobs";
    const CROSS_URL: &str = "https://other.example/v2/team/app/blobs";
    const LEGACY_URL: &str = "https://reg.example/v2/legacy/app/blobs";

    async fn posix_service(
        dir: &Path,
        root: PathBuf,
        regctl: impl Into<PathBuf>,
    ) -> (agentenv_metadata::MetaServer, SnapshotImageService) {
        let repository: Arc<dyn Repository> = Arc::new(PosixFsRepository::new(root));
        let (server, meta) = test_metadata(dir, Arc::clone(&repository)).await;
        let pins = crate::metadata::NodePins::ephemeral(meta.clone(), "aenv-snapshot-test");
        (
            server,
            SnapshotImageService {
                meta,
                repository,
                pins,
                regctl: Regctl::new(regctl),
            },
        )
    }

    fn seed_posix_layer(root: &Path, digest: &str, bytes: &[u8]) -> PathBuf {
        let path = root.join(rootfs_layer_key(digest).posix_path());
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, bytes).unwrap();
        path
    }

    fn committed_with_layers(layers: Vec<LayerRef>) -> SnapshotManifest {
        let mut committed = SnapshotManifest::mock();
        committed.rootfs_layers = layers;
        committed
    }

    fn publication(tag: String, repo_blob_url: &str) -> PersistedDiskImagePublication {
        PersistedDiskImagePublication {
            image_ref: format!("reg.example/legacy/app:{tag}"),
            tag,
            manifest_digest: "sha256:manifest".to_string(),
            repo_blob_url: repo_blob_url.to_string(),
        }
    }

    async fn publish(
        service: &SnapshotImageService,
        committed: &SnapshotManifest,
    ) -> RepositoryResult<SnapshotImageResult> {
        service
            .publish_committed_rootfs(
                &SnapshotId::generate(),
                &crate::snapshot::SnapshotConfig::mock(),
                committed,
                Some(TARGET_REPOSITORY),
                Some("snap-1"),
            )
            .await
    }

    #[tokio::test]
    async fn unknown_or_uncommitted_snapshot_is_rejected() {
        let dir = TempDir::new().unwrap();
        let root = dir.path().join("repository");
        let repository: Arc<dyn Repository> = Arc::new(PosixFsRepository::new(root));
        let (server, meta) = test_metadata(dir.path(), Arc::clone(&repository)).await;
        let mut uncommitted = SnapshotRecord::mock_ready(SnapshotManifest::default());
        uncommitted.snapshot_type = SnapshotPlacement::Local;
        uncommitted.owner_node_id = Some("node-a".into());
        uncommitted.manifest = None;
        uncommitted.config.source = SnapshotSource::Sandbox {
            source_sandbox_id: "sbx-local".into(),
            source_sandbox_metadata: None,
        };
        let lookup = uncommitted.id.to_string();
        crate::snapshot::store::commit_local(&meta, uncommitted)
            .await
            .unwrap();
        let pins = crate::metadata::NodePins::ephemeral(meta.clone(), "test-export");
        let service = SnapshotImageService {
            meta,
            repository,
            pins,
            regctl: Regctl::new("/nonexistent/regctl"),
        };

        let error = service
            .export_image("missing", 0, None, None)
            .await
            .unwrap_err();
        assert!(matches!(error, RepositoryError::SnapshotNotFound { .. }));
        let error = service
            .export_image(&lookup, 0, None, None)
            .await
            .unwrap_err();
        assert!(matches!(error, RepositoryError::InvalidRequest { .. }));
        server.close().await;
    }

    #[tokio::test]
    async fn canonical_legacy_publication_uses_registry_truth() {
        let dir = TempDir::new().unwrap();
        let root = dir.path().join("repository");
        let (_server, service) =
            posix_service(dir.path(), root.clone(), install_fake_regctl(dir.path())).await;
        let snapshot_id = SnapshotId::generate();
        let publication = publication(rootfs_snapshot_image_tag(&snapshot_id), LEGACY_URL);
        let layer = managed_ref(b"managed bytes");
        seed_posix_layer(&root, layer_digest_size(&layer).0, b"managed bytes");
        let mut committed = committed_with_layers(vec![layer]);
        committed.disk_publications = vec![publication.clone()];

        let result = service
            .publish_committed_rootfs(
                &snapshot_id,
                &crate::snapshot::SnapshotConfig::mock(),
                &committed,
                None,
                None,
            )
            .await
            .unwrap();

        let expected_ref = format!("reg.example/legacy/app:snapshot-{snapshot_id}");
        assert_eq!(result.image_ref, expected_ref);
        assert_ne!(result.image_ref, publication.image_ref);
        let argv = argv_lines(dir.path());
        assert!(argv.contains(&format!("argv:manifest head {expected_ref}")));
        assert!(argv
            .iter()
            .any(|line| line.starts_with("argv:manifest put")));
    }

    #[tokio::test]
    async fn explicit_target_publishes_mixed_stack_end_to_end() {
        let dir = TempDir::new().unwrap();
        let (_server, service) = posix_service(
            dir.path(),
            dir.path().join("repository"),
            install_fake_regctl(dir.path()),
        )
        .await;
        let layers = vec![
            external_ref(b"same-registry layer", SRC_URL),
            managed_ref(b"managed local layer"),
            external_ref(b"cross-registry layer", CROSS_URL),
        ];
        let digests: Vec<String> = layers
            .iter()
            .map(|layer| layer_digest_size(layer).0.to_string())
            .collect();
        seed_blob(
            dir.path(),
            "reg.example/team/app",
            &digests[0],
            b"same-registry layer",
        );
        seed_blob(
            dir.path(),
            "other.example/team/app",
            &digests[2],
            b"cross-registry layer",
        );
        seed_posix_layer(
            &dir.path().join("repository"),
            &digests[1],
            b"managed local layer",
        );
        let committed = committed_with_layers(layers);
        let mut capture_config = crate::snapshot::SnapshotConfig::mock();
        capture_config.context = CommandContext::new(
            HashMap::from([("APP_ENV".to_string(), "snapshot".to_string())]),
            "/workspace",
        );
        capture_config.image_configs.add(
            None::<String>,
            "/",
            json!({
                "Env": ["APP_ENV=source"],
                "WorkingDir": "/source",
                "StopSignal": "SIGTERM"
            }),
        );

        let result = service
            .publish_committed_rootfs(
                &SnapshotId::generate(),
                &capture_config,
                &committed,
                Some(TARGET_REPOSITORY),
                Some("snap-1"),
            )
            .await
            .unwrap();

        assert!(!result.reused);
        assert_eq!(result.image_ref, TARGET_REF);
        let (body, stored_digest) = stored_manifest(dir.path(), TARGET_REF);
        assert_eq!(result.manifest_digest, stored_digest);
        let manifest: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let config_digest = manifest["config"]["digest"].as_str().unwrap();
        for digest in digests.iter().map(String::as_str).chain([config_digest]) {
            assert!(blob_path(dir.path(), TARGET_REPOSITORY, digest).exists());
        }
        let config_bytes =
            fs::read(blob_path(dir.path(), TARGET_REPOSITORY, config_digest)).expect("config blob");
        let config: serde_json::Value = serde_json::from_slice(&config_bytes).unwrap();
        assert_eq!(config["config"]["Env"], json!(["APP_ENV=snapshot"]));
        assert_eq!(config["config"]["WorkingDir"], "/workspace");
        assert_eq!(config["config"]["StopSignal"], "SIGTERM");
        let piped = fs::read(blob_path(dir.path(), TARGET_REPOSITORY, &digests[2])).unwrap();
        assert_eq!(piped, b"cross-registry layer");

        let argv = argv_lines(dir.path());
        for expected in [
            format!("argv:blob copy reg.example/team/app {TARGET_REPOSITORY} {}", digests[0]),
            format!("argv:blob put {TARGET_REPOSITORY} --digest {}", digests[1]),
            format!("argv:blob get other.example/team/app {}", digests[2]),
            format!("argv:manifest put --content-type application/vnd.oci.image.manifest.v1+json {TARGET_REF}"),
        ] {
            assert!(argv.contains(&expected), "missing invocation: {expected}");
        }
    }

    #[tokio::test]
    async fn export_resolves_legacy_sizes_before_building_or_reusing_a_manifest() {
        let dir = TempDir::new().unwrap();
        let root = dir.path().join("repository");
        let (_server, service) =
            posix_service(dir.path(), root.clone(), install_fake_regctl(dir.path())).await;
        let managed_bytes = b"managed lower";
        let external_bytes = b"external lower";
        let mut managed = managed_ref(managed_bytes);
        let mut external = external_ref(external_bytes, SRC_URL);
        let LayerRef::Managed(m) = &mut managed else {
            unreachable!()
        };
        m.size = 0;
        let path = seed_posix_layer(&root, &m.digest, managed_bytes);
        let LayerRef::External(e) = &mut external else {
            unreachable!()
        };
        e.size = 0;
        seed_blob(
            dir.path(),
            "reg.example/team/app",
            &e.digest,
            external_bytes,
        );
        let source = blob_path(dir.path(), "reg.example/team/app", &e.digest);
        let record = committed_with_layers(vec![managed, external]);

        let first = publish(&service, &record).await.unwrap();
        let (body, _) = stored_manifest(dir.path(), TARGET_REF);
        let manifest: serde_json::Value = serde_json::from_slice(&body).unwrap();
        for (layer, bytes) in manifest["layers"]
            .as_array()
            .unwrap()
            .iter()
            .zip([managed_bytes.as_slice(), external_bytes.as_slice()])
        {
            assert_eq!(layer["digest"], digest::sha256_digest(bytes));
            assert_eq!(layer["size"], bytes.len());
            assert_eq!(
                layer["annotations"]["containerd.io/snapshot/overlaybd/blob-size"],
                bytes.len().to_string()
            );
        }

        // Existing blobs are sufficient even after their original sources disappear.
        fs::remove_file(path).unwrap();
        fs::remove_file(source).unwrap();
        let reused = publish(&service, &record).await.unwrap();
        assert!(reused.reused);
        assert_eq!(reused.manifest_digest, first.manifest_digest);
    }

    #[tokio::test]
    async fn export_rejects_wrong_declared_size_even_if_blob_is_already_at_target() {
        let dir = TempDir::new().unwrap();
        let (_server, service) = posix_service(
            dir.path(),
            dir.path().join("repository"),
            install_fake_regctl(dir.path()),
        )
        .await;
        let bytes = b"cached layer";
        let mut layer = managed_ref(bytes);
        let LayerRef::Managed(m) = &mut layer else {
            unreachable!()
        };
        seed_blob(dir.path(), TARGET_REPOSITORY, &m.digest, bytes);
        m.size += 1;
        let wrong_descriptor = OciDescriptor::overlaybd_layer(m.digest.clone(), m.size);
        let committed = committed_with_layers(vec![layer]);
        let error = publish(&service, &committed).await.unwrap_err();
        assert!(matches!(error, RepositoryError::IntegrityMismatch { .. }));
        assert!(service
            .regctl
            .manifest_head(TARGET_REF)
            .await
            .unwrap()
            .is_none());

        // A tag written by an older exporter can match the incorrect metadata.
        let cfg = crate::snapshot::SnapshotConfig::mock();
        let input = SnapshotOciConfigInput::new(&cfg.context, cfg.image_configs.rootfs_config());
        let (_, config_digest, config_size) =
            snapshot_oci_config_blob(host_architecture_for_oci(), input).unwrap();
        let old_manifest = build_oci_image_manifest(
            OciDescriptor::config(config_digest, config_size),
            vec![wrong_descriptor],
            "snap-1",
        )
        .unwrap();
        let old_digest = digest::sha256_digest(&old_manifest);
        seed_manifest(dir.path(), TARGET_REF, &old_digest);
        assert!(matches!(
            publish(&service, &committed).await,
            Err(RepositoryError::IntegrityMismatch { .. })
        ));
        assert_eq!(
            service.regctl.manifest_head(TARGET_REF).await.unwrap(),
            Some(old_digest)
        );
    }

    #[tokio::test]
    async fn republish_is_reused_and_conflicting_ref_is_rejected() {
        let dir = TempDir::new().unwrap();
        let (_server, service) = posix_service(
            dir.path(),
            dir.path().join("repository"),
            install_fake_regctl(dir.path()),
        )
        .await;
        let layer = managed_ref(b"managed layer bytes");
        let root = dir.path().join("repository");
        seed_posix_layer(&root, layer_digest_size(&layer).0, b"managed layer bytes");
        let committed = committed_with_layers(vec![layer]);

        let first = publish(&service, &committed).await.unwrap();
        assert!(!first.reused);
        fs::remove_file(dir.path().join("log")).unwrap();

        let second = publish(&service, &committed).await.unwrap();
        assert!(second.reused);
        assert_eq!(second.manifest_digest, first.manifest_digest);
        let probes = argv_lines(dir.path());
        assert_eq!(probes.len(), 2);
        assert_eq!(probes[0], format!("argv:manifest head {TARGET_REF}"));
        assert!(probes[1].starts_with(&format!("argv:blob head {TARGET_REPOSITORY} ")));

        seed_manifest(
            dir.path(),
            TARGET_REF,
            &digest::sha256_digest(b"foreign manifest"),
        );
        fs::remove_file(dir.path().join("log")).unwrap();
        let error = publish(&service, &committed).await.unwrap_err();
        assert!(matches!(error, RepositoryError::InvalidRequest { .. }));
        assert_eq!(
            argv_lines(dir.path()),
            [format!("argv:manifest head {TARGET_REF}")]
        );
    }

    #[test]
    fn resolves_explicit_or_original_repository_target() {
        let snapshot_id = SnapshotId::generate();
        let legacy_tag = rootfs_snapshot_image_tag(&snapshot_id);
        let mut committed = SnapshotManifest::mock();
        committed.disk_publications = vec![publication(legacy_tag, LEGACY_URL)];

        let explicit = resolve_snapshot_image_target(
            &snapshot_id,
            &committed,
            Some("other.example/team/app"),
            None,
        )
        .unwrap();
        assert_eq!(explicit.image_ref(), "other.example/team/app:latest");

        let inferred = resolve_snapshot_image_target(&snapshot_id, &committed, None, None).unwrap();
        assert_eq!(
            inferred.image_ref(),
            format!("reg.example/legacy/app:snapshot-{snapshot_id}")
        );

        let legacy_target = SnapshotImageTarget::parse(
            "reg.example/legacy/app",
            Some(&rootfs_snapshot_image_tag(&snapshot_id)),
        )
        .unwrap();
        assert!(snapshot_managed_publication_for_target(&committed, &legacy_target).is_some());
        let explicit_default_port = SnapshotImageTarget::parse(
            "reg.example:443/legacy/app",
            Some(&rootfs_snapshot_image_tag(&snapshot_id)),
        )
        .unwrap();
        assert!(
            snapshot_managed_publication_for_target(&committed, &explicit_default_port).is_some()
        );
        let release_target =
            SnapshotImageTarget::parse("reg.example/legacy/app", Some("release-1")).unwrap();
        assert!(snapshot_managed_publication_for_target(&committed, &release_target).is_none());

        committed.disk_publications[0].image_ref = format!(
            "reg.example:443/legacy/app:{}",
            rootfs_snapshot_image_tag(&snapshot_id)
        );
        committed.disk_publications[0].repo_blob_url =
            "https://reg.example:443/v2/legacy/app/blobs".to_string();
        assert!(snapshot_managed_publication_for_target(&committed, &legacy_target).is_some());

        committed.disk_publications.clear();
        committed.rootfs_layers = vec![external_ref(b"a", SRC_URL), managed_ref(b"managed")];
        let source = resolve_snapshot_image_target(&snapshot_id, &committed, None, None).unwrap();
        assert_eq!(
            source.image_ref(),
            format!("reg.example/team/app:snapshot-{snapshot_id}")
        );

        for layers in [
            vec![managed_ref(b"managed")],
            vec![external_ref(b"oss", "s3://bucket/prefix/managed-layers")],
            vec![external_ref(b"a", SRC_URL), external_ref(b"b", CROSS_URL)],
        ] {
            committed.rootfs_layers = layers;
            assert!(matches!(
                resolve_snapshot_image_target(&snapshot_id, &committed, None, None),
                Err(SnapshotImageTargetError::CannotInfer { .. })
            ));
        }
    }
}

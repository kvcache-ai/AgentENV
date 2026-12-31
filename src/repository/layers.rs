//! Repository-level OverlayBD layer-chain resolution, materialization, and
//! content-addressed storage shared by snapshots, volumes, and published images.

use std::path::{Path, PathBuf};

use overlaybd::config::OverlaybdCompactOutput;
use overlaybd::layer::LayerFile;

use super::{
    BlobBody, BlobKey, BlobLocation, LayerRole, Repository, RepositoryError, RepositoryResult,
};
use crate::layer::{
    load_layer_chain_from_config, prepare_layer_file_upload, write_image_config, LayerChain,
    LayerRef, LayerSource, ManagedLayerRef, PreparedLayerUpload,
};

pub(crate) fn same_repo_blob_url(left: &str, right: &str) -> bool {
    !left.is_empty() && left.trim_end_matches('/') == right.trim_end_matches('/')
}

/// Resolve committed [`LayerRef`] entries against `repository` into a
/// [`LayerChain`] carrying any in-place local paths and the repository's
/// remote `repoBlobUrl` for managed layers.
pub(crate) fn layer_chain_for_refs(
    repository: &dyn Repository,
    references: &[LayerRef],
) -> RepositoryResult<LayerChain> {
    let layers = references
        .iter()
        .cloned()
        .map(|reference| {
            let local_file = match &reference {
                LayerRef::Managed(layer) => {
                    match repository.locate_blob(&BlobKey::Layer(layer.digest.clone()))? {
                        BlobLocation::Local(path) => Some(path),
                        BlobLocation::Remote(_) => None,
                    }
                }
                LayerRef::External(_) => None,
            };
            Ok(LayerSource::Referenced {
                reference,
                local_file,
            })
        })
        .collect::<RepositoryResult<Vec<_>>>()?;
    Ok(LayerChain {
        layers,
        managed_repo_blob_url: repository.managed_layers_repo_blob_url(),
    })
}

/// Atomically writes a runtime OverlayBD image config at `destination` for
/// stored backing layers (used by volumes and repository-backed images).
pub(crate) async fn materialize_layer_config(
    repository: &dyn Repository,
    layers: &[LayerRef],
    destination: &Path,
) -> RepositoryResult<PathBuf> {
    let chain = layer_chain_for_refs(repository, layers)?;
    let image_config = chain.to_runtime_config();
    let parent = destination
        .parent()
        .ok_or_else(|| RepositoryError::Backend {
            message: format!(
                "layer image config '{}' has no parent",
                destination.display()
            ),
            source: None,
        })?;
    tokio::fs::create_dir_all(parent).await.map_err(|error| {
        RepositoryError::backend(
            format!("create layer image config dir '{}'", parent.display()),
            error,
        )
    })?;
    let dest = destination.to_path_buf();
    tokio::task::spawn_blocking(move || {
        write_image_config(&dest, &image_config, "layer image config")
    })
    .await
    .map_err(|error| RepositoryError::backend("write layer image config task", error))?
    .map_err(|error| RepositoryError::backend("write layer image config", error))?;
    Ok(destination.to_path_buf())
}

/// Stores the node-local layers described by an OverlayBD image config into
/// `repository`'s shared `managed-layers/` store and returns their references
/// alongside any temporary prepared upload files retained for restoration retry.
pub(crate) async fn store_disk_layers_with_uploads<R>(
    repository: &R,
    image_config_path: &Path,
) -> RepositoryResult<(Vec<LayerRef>, Vec<PreparedLayerUpload>)>
where
    R: Repository + ?Sized,
{
    let mut writer = RepositoryLayerWriter::new(repository);
    let layers = writer
        .store_disk_config(image_config_path, LayerRole::Rootfs)
        .await?;
    // Config imports have no live seals to reuse.
    Ok((layers, writer.uploads.prepared))
}

/// Snapshots retain the prepared bytes or, on a hit, the seal that can reproduce them.
#[derive(Default, Debug)]
pub(crate) struct LayerUploads {
    pub(crate) prepared: Vec<PreparedLayerUpload>,
    reused: Vec<ReusedLayer>,
}

#[derive(Debug)]
struct ReusedLayer {
    layer: ManagedLayerRef,
    source: LayerFile,
    output: OverlaybdCompactOutput,
}

impl LayerUploads {
    /// Peer publication must skip local files whose contents were not prepared.
    pub(crate) fn reused_paths(&self) -> impl Iterator<Item = &Path> {
        self.reused.iter().map(|entry| entry.source.path.as_path())
    }
}

/// Images and volumes can restore directly from prepared files. Snapshots can
/// also regenerate a reused object from a retained seal.
pub(crate) struct LayerRecovery<'a> {
    prepared: &'a [PreparedLayerUpload],
    reused: &'a [ReusedLayer],
}

impl<'a> From<&'a [PreparedLayerUpload]> for LayerRecovery<'a> {
    fn from(prepared: &'a [PreparedLayerUpload]) -> Self {
        Self {
            prepared,
            reused: &[],
        }
    }
}

impl<'a> From<&'a LayerUploads> for LayerRecovery<'a> {
    fn from(uploads: &'a LayerUploads) -> Self {
        Self {
            prepared: &uploads.prepared,
            reused: &uploads.reused,
        }
    }
}

impl LayerRecovery<'_> {
    pub(crate) async fn restore(
        self,
        repository: &dyn Repository,
        layers: &[&ManagedLayerRef],
        missing: &[String],
    ) -> RepositoryResult<()> {
        let Self { prepared, reused } = self;
        for &layer in layers {
            let uuid = layer
                .directory_uuid()
                .map_err(|reason| RepositoryError::InvalidRequest { reason })?;
            if !missing.contains(&uuid.to_string()) {
                continue;
            }
            let key = BlobKey::Layer(layer.digest.clone());
            if let Some(entry) = reused.iter().find(|entry| &entry.layer == layer) {
                // Publication and GC recovery serialize repairs of the same seal.
                let _guard = entry.source.lock_export().await.map_err(|error| {
                    RepositoryError::backend(
                        format!("validate retained layer '{}'", entry.source.path.display()),
                        error,
                    )
                })?;
                if let Some(upload) = entry.prepare_if_missing(repository).await? {
                    repository
                        .put_blob(&key, BlobBody::File(upload.path()))
                        .await?;
                }
            } else if !repository.has_blob(&key).await? {
                let file = prepared
                    .iter()
                    .find(|upload| upload.digest() == layer.digest)
                    .ok_or_else(|| RepositoryError::ManagedLayerNotFound {
                        digest: layer.digest.clone(),
                    })?;
                repository
                    .put_blob(&key, BlobBody::File(file.path()))
                    .await?;
            }
        }
        Ok(())
    }
}

async fn prepare<R: Repository + ?Sized>(
    repository: &R,
    file: LayerFile,
    output: OverlaybdCompactOutput,
) -> RepositoryResult<(PreparedLayerUpload, Option<String>)> {
    let staging_dir = repository.staging_dir();
    prepare_layer_file_upload(file, output, move || {
        super::interfaces::create_staging_file(staging_dir.as_deref()).map_err(anyhow::Error::from)
    })
    .await
    .map_err(|error| RepositoryError::backend("prepare layer upload", error))
}

impl ReusedLayer {
    /// The caller holds the seal lock through the following write, if any.
    async fn prepare_if_missing<R: Repository + ?Sized>(
        &self,
        repository: &R,
    ) -> RepositoryResult<Option<PreparedLayerUpload>> {
        let expected = &self.layer;
        if let Some(size) = repository
            .stat_blob(&BlobKey::Layer(expected.digest.clone()))
            .await?
        {
            if size != expected.size {
                return Err(RepositoryError::IntegrityMismatch {
                    artifact: format!("managed layer '{}'", expected.digest),
                    expected: expected.size.to_string(),
                    actual: size.to_string(),
                });
            }
            return Ok(None);
        }

        // Discard the original descriptor so raw passthrough also hashes the retained bytes.
        let file = LayerFile::from_path(self.source.path.clone(), None)
            .await
            .map_err(|error| {
                RepositoryError::backend(
                    format!(
                        "reopen '{}' for {}",
                        self.source.path.display(),
                        expected.digest
                    ),
                    error,
                )
            })?;
        let (upload, uuid) = prepare(repository, file, self.output).await?;
        let actual = ManagedLayerRef {
            digest: upload.digest().to_owned(),
            size: upload.size(),
            uuid,
        };
        if &actual != expected {
            return Err(RepositoryError::IntegrityMismatch {
                artifact: "rebuilt disk layer".into(),
                expected: format!("{expected:?}"),
                actual: format!("{actual:?}"),
            });
        }
        Ok(Some(upload))
    }
}

/// Uploads and deduplicates OverlayBD [`LayerChain`] layers into a
/// [`Repository`], retaining any temporary prepared upload files for
/// post-commit consumers (such as P2P announcement).
pub(crate) struct RepositoryLayerWriter<'a, R: ?Sized> {
    repository: &'a R,
    compression: OverlaybdCompactOutput,
    managed_layers_repo_blob_url: Option<String>,
    uploads: LayerUploads,
}

impl<'a, R: Repository + ?Sized> RepositoryLayerWriter<'a, R> {
    pub(crate) fn new(repository: &'a R) -> Self {
        let policy = repository.publish_policy();
        Self {
            repository,
            compression: OverlaybdCompactOutput::from(&policy.compression),
            managed_layers_repo_blob_url: repository.managed_layers_repo_blob_url(),
            uploads: LayerUploads::default(),
        }
    }

    pub(crate) fn compression(&self) -> OverlaybdCompactOutput {
        self.compression
    }

    pub(crate) fn managed_layers_repo_blob_url(&self) -> Option<&str> {
        self.managed_layers_repo_blob_url.as_deref()
    }

    pub(crate) fn record_local_layers(
        &mut self,
        layers: impl IntoIterator<Item = PreparedLayerUpload>,
    ) {
        self.uploads.prepared.extend(layers);
    }

    pub(crate) fn into_local_layers(self) -> LayerUploads {
        self.uploads
    }

    /// Volumes, built/pulled images, and legacy config inputs enter the same
    /// validated layer-chain adapter.
    pub(crate) async fn store_disk_config(
        &mut self,
        image_config_path: &Path,
        role: LayerRole,
    ) -> RepositoryResult<Vec<LayerRef>> {
        let layers = load_layer_chain_from_config(
            image_config_path,
            self.managed_layers_repo_blob_url.as_deref(),
        )
        .await
        .map_err(|error| RepositoryError::backend("import layer configuration", error))?;
        self.store_disk_chain(&layers, role).await
    }

    pub(crate) async fn store_disk_chain(
        &mut self,
        chain: &LayerChain,
        role: LayerRole,
    ) -> RepositoryResult<Vec<LayerRef>> {
        let mut layers = Vec::with_capacity(chain.layers.len());
        for layer in &chain.layers {
            match layer {
                LayerSource::Referenced {
                    reference: LayerRef::External(external),
                    ..
                } => {
                    layers.push(LayerRef::External(external.clone()));
                }
                layer => layers.push(LayerRef::Managed(
                    self.store_source(layer, role, chain.managed_repo_blob_url.as_deref())
                        .await?,
                )),
            }
        }
        Ok(layers)
    }

    pub(crate) async fn store_memory_chain(
        &mut self,
        chain: &LayerChain,
    ) -> RepositoryResult<Vec<ManagedLayerRef>> {
        let mut layers = Vec::with_capacity(chain.layers.len());
        for layer in &chain.layers {
            layers.push(
                self.store_source(
                    layer,
                    LayerRole::Memory,
                    chain.managed_repo_blob_url.as_deref(),
                )
                .await?,
            );
        }
        Ok(layers)
    }

    async fn store_source(
        &mut self,
        source: &LayerSource,
        role: LayerRole,
        managed_repo: Option<&str>,
    ) -> RepositoryResult<ManagedLayerRef> {
        let file = match source {
            LayerSource::Referenced {
                reference: LayerRef::Managed(metadata),
                local_file,
            } => {
                let key = BlobKey::Layer(metadata.digest.clone());
                match self.repository.locate_blob(&key)? {
                    BlobLocation::Remote(_) => {
                        let current = self
                            .repository
                            .managed_layers_repo_blob_url()
                            .unwrap_or_default();
                        if !managed_repo.is_some_and(|source| same_repo_blob_url(source, &current))
                        {
                            return Err(RepositoryError::Unsupported {
                                feature: "managed layer belongs to a different repository".into(),
                            });
                        }
                    }
                    BlobLocation::Local(destination) => {
                        if managed_repo.is_some() {
                            return Err(RepositoryError::Unsupported {
                                feature: "POSIX publication of a remote managed layer".into(),
                            });
                        }
                        let source = local_file.as_deref().unwrap_or(&destination);
                        if !source.is_file() {
                            return Err(RepositoryError::ArtifactNotFound {
                                artifact: format!("managed layer '{}'", metadata.digest),
                            });
                        }
                        match tokio::fs::metadata(&destination).await {
                            Ok(stored) if stored.len() != metadata.size => {
                                return Err(RepositoryError::IntegrityMismatch {
                                    artifact: format!("managed layer '{}'", metadata.digest),
                                    expected: metadata.size.to_string(),
                                    actual: stored.len().to_string(),
                                });
                            }
                            Ok(_) => {}
                            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                            Err(error) => {
                                return Err(RepositoryError::backend(
                                    "read managed layer metadata",
                                    error,
                                ))
                            }
                        }
                        self.repository
                            .put_layer(&metadata.digest, BlobBody::File(source), role)
                            .await?;
                    }
                }
                return Ok(metadata.clone());
            }
            LayerSource::Referenced {
                reference: LayerRef::External(_),
                ..
            } => {
                return Err(RepositoryError::Unsupported {
                    feature: "external memory layers".into(),
                });
            }
            LayerSource::File(file) => file,
        };
        let mut export = match role {
            LayerRole::Memory => None,
            _ => file.lock_export().await.map_err(|error| {
                RepositoryError::backend(
                    format!("validate sealed layer '{}'", file.path.display()),
                    error,
                )
            })?,
        };
        if let Some(descriptor) = export
            .as_ref()
            .and_then(|state| state.descriptor(self.compression))
        {
            let layer = ManagedLayerRef {
                digest: descriptor.digest.clone(),
                size: descriptor.size,
                uuid: Some(file.uuid.to_string()),
            };
            let entry = ReusedLayer {
                layer: layer.clone(),
                source: file.clone(),
                output: self.compression,
            };
            if let Some(upload) = entry.prepare_if_missing(self.repository).await? {
                return self.put_prepared(upload, layer.uuid, role).await;
            }
            self.uploads.reused.push(entry);
            return Ok(layer);
        }

        let (upload, uuid) = prepare(self.repository, file.clone(), self.compression).await?;
        let layer = self.put_prepared(upload, uuid, role).await?;
        if let Some(state) = &mut export {
            state.record_stored(
                self.compression,
                overlaybd::LayerDescriptor {
                    digest: layer.digest.clone(),
                    size: layer.size,
                },
            );
        }
        Ok(layer)
    }

    /// The layer's digest and size describe exactly the prepared (possibly
    /// recontainerized) bytes.
    async fn put_prepared(
        &mut self,
        upload: PreparedLayerUpload,
        uuid: Option<String>,
        role: LayerRole,
    ) -> RepositoryResult<ManagedLayerRef> {
        let layer = ManagedLayerRef {
            digest: upload.digest().to_string(),
            size: upload.size(),
            uuid,
        };
        self.repository
            .put_layer(&layer.digest, BlobBody::File(upload.path()), role)
            .await?;
        self.uploads.prepared.push(upload);
        Ok(layer)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use object_store_operator::CredentialSource;
    use overlaybd::config::ImageConfig;
    use serde_json::json;

    use super::*;
    use crate::cfg::{SnapshotImageStoragePolicy, SnapshotPublishCompressionConfig};
    use crate::layer::ExternalLayer;
    use crate::repository::backends::oss::{OssClient, OssRepository};

    fn oss_repository() -> OssRepository {
        let client = OssClient::new(
            "bucket".to_string(),
            "https://oss.example.com".to_string(),
            "region".to_string(),
            "prefix".to_string(),
            CredentialSource::Anonymous,
            None,
        )
        .expect("oss client");
        OssRepository::new(
            Arc::new(client),
            SnapshotImageStoragePolicy::ObjectStorage,
            &SnapshotPublishCompressionConfig {
                enabled: false,
                ..Default::default()
            },
        )
    }

    #[tokio::test]
    async fn materializes_layer_config_with_backend_layer_urls() {
        let temp = tempfile::tempdir().expect("tempdir");
        let repository = oss_repository();
        let destination = temp.path().join("volume/image.json");
        let layers = vec![
            LayerRef::Managed(ManagedLayerRef {
                digest: "sha256:managed".to_string(),
                size: 12,
                uuid: None,
            }),
            LayerRef::External(ExternalLayer {
                digest: "sha256:external".to_string(),
                repo_blob_url: "https://registry.example/v2/data/blobs".to_string(),
                size: 24,
            }),
        ];

        materialize_layer_config(&repository, &layers, &destination)
            .await
            .expect("materialize layer config");
        let config: ImageConfig =
            serde_json::from_slice(&tokio::fs::read(&destination).await.unwrap()).unwrap();
        assert_eq!(config.lowers.len(), 2);
        assert_eq!(
            config.lowers[0].repo_blob_url,
            "s3://bucket/prefix/managed-layers"
        );
        assert_eq!(
            config.lowers[1].repo_blob_url,
            "https://registry.example/v2/data/blobs"
        );
        assert!(config.lowers.iter().all(|layer| layer.file.is_empty()));
    }

    #[tokio::test]
    async fn derives_external_layers_from_layer_repo_blob_urls() {
        struct EmptyRepository;
        impl Repository for EmptyRepository {}

        let temp = tempfile::tempdir().expect("tempdir");
        let image = temp.path().join("image.json");
        std::fs::write(
            &image,
            serde_json::to_vec_pretty(&json!({
                "repoBlobUrl": "",
                "lowers": [
                    {
                        "digest": "sha256:base",
                        "size": 4096,
                        "repoBlobUrl": "https://registry.example/v2/ns/image/blobs"
                    },
                    {
                        "digest": "sha256:delta",
                        "size": 8192,
                        "repoBlobUrl": "s3://bucket/prefix/managed-layers"
                    }
                ],
                "upper": {},
                "resultFile": "",
                "download": {}
            }))
            .expect("serialize image config"),
        )
        .expect("write image config");

        let (layers, _) = store_disk_layers_with_uploads(&EmptyRepository, &image)
            .await
            .expect("derive layers");
        assert_eq!(
            layers,
            vec![
                LayerRef::External(ExternalLayer {
                    digest: "sha256:base".to_string(),
                    repo_blob_url: "https://registry.example/v2/ns/image/blobs".to_string(),
                    size: 4096,
                }),
                LayerRef::External(ExternalLayer {
                    digest: "sha256:delta".to_string(),
                    repo_blob_url: "s3://bucket/prefix/managed-layers".to_string(),
                    size: 8192,
                }),
            ]
        );
    }
}

#[cfg(test)]
pub(super) mod reuse_tests;

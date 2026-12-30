use crate::layer::{LayerChain, LayerRef, LayerSource};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use overlaybd::layer::read_sealed_layer_uuids;
use tokio::io::AsyncReadExt;
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::overlaybd::{layer_key_from_digest, layer_key_from_uuid, LayerMetadata};
use crate::p2p::{P2pArtifactKey, P2pPublishMode, P2pPublishRequest, P2pTransport};
use crate::snapshot::SnapshotId;

const SNAPSHOT_P2P_KEY_PREFIX: &str = "snapshot/v1";

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SnapshotP2pArtifact {
    pub(crate) key: P2pArtifactKey,
    pub(crate) source: PathBuf,
    publish_mode: P2pPublishMode,
    metadata: serde_json::Value,
}

async fn layer_uuid(layer: &LayerSource, path: &Path) -> Result<Uuid> {
    let mut magic = [0; 4];
    tokio::fs::File::open(path)
        .await?
        .read_exact(&mut magic)
        .await?;
    if &magic != b"QFI\xfb" {
        return Ok(read_sealed_layer_uuids(path).await?.0);
    }

    Ok(match layer {
        LayerSource::File(file) => file.uuid,
        LayerSource::Referenced {
            reference: LayerRef::Managed(reference),
            ..
        } => reference
            .uuid
            .as_deref()
            .map(Uuid::parse_str)
            .transpose()?
            .unwrap_or_default(),
        LayerSource::Referenced { .. } => Uuid::nil(),
    })
}

impl SnapshotP2pArtifact {
    pub(crate) fn fixed(
        snapshot_id: &SnapshotId,
        name: impl AsRef<str>,
        source: impl Into<PathBuf>,
    ) -> Self {
        Self {
            key: fixed_artifact_key(snapshot_id, name),
            source: source.into(),
            publish_mode: P2pPublishMode::Copy,
            metadata: serde_json::Value::Null,
        }
    }

    pub(crate) fn content_addressed_overlaybd_layer(
        source: impl Into<PathBuf>,
        sha256: impl Into<String>,
        size: u64,
    ) -> Self {
        let sha256 = sha256.into();
        let key = layer_key_from_digest(&sha256);
        let metadata = LayerMetadata::from_digest(sha256, Some(size), None).to_value();
        Self {
            key,
            source: source.into(),
            publish_mode: P2pPublishMode::Copy,
            metadata,
        }
    }

    fn uuid_overlaybd_layer(source: impl Into<PathBuf>, uuid: Uuid, size: u64) -> Self {
        let key = layer_key_from_uuid(&uuid);
        let metadata = LayerMetadata::from_uuid(uuid, Some(size)).to_value();
        Self {
            key,
            source: source.into(),
            publish_mode: P2pPublishMode::Copy,
            metadata,
        }
    }

    /// Collect the local overlaybd layers referenced by a snapshot image
    /// config into publishable P2P artifacts.
    ///
    /// `committed_digests` holds every layer digest the committed record
    /// carries for this image config's subject (memory, rootfs, or one
    /// attached drive). A local layer is only published under its
    /// descriptor digest when that digest is what the committed record
    /// references: publish-time compression recontainerizes raw local layers
    /// as zfile before upload, so the record names the compressed bytes and a
    /// raw-digest key would never be looked up by consumers.
    ///
    /// UUID publication is restricted to identities in the committed record.
    pub(crate) async fn local_overlaybd_layers(
        layers: &LayerChain,
        committed_digests: &HashSet<String>,
        committed_uuids: &HashSet<String>,
    ) -> Vec<Self> {
        let mut artifacts = Vec::new();
        for layer in &layers.layers {
            let Some(path) = layer.path() else {
                continue;
            };
            let descriptor = match layer {
                LayerSource::File(file) => file
                    .descriptor
                    .as_ref()
                    .map(|descriptor| (descriptor.digest.as_str(), descriptor.size)),
                LayerSource::Referenced {
                    reference: LayerRef::Managed(reference),
                    ..
                } => Some((reference.digest.as_str(), reference.size)),
                LayerSource::Referenced {
                    reference: LayerRef::External(crate::layer::ExternalLayer { digest, size, .. }),
                    ..
                } => Some((digest.as_str(), *size)),
            };
            if let Some((digest, size)) = descriptor.filter(|(digest, size)| {
                !digest.is_empty() && *size > 0 && committed_digests.contains(*digest)
            }) {
                artifacts.push(Self::content_addressed_overlaybd_layer(path, digest, size));
            }
            if committed_uuids.is_empty() {
                continue;
            }
            let uuid = match layer_uuid(layer, path).await {
                Ok(uuid) if !uuid.is_nil() => uuid,
                Ok(_) => {
                    info!(
                        path = %path.display(),
                        "skipping snapshot P2P layer publication because overlaybd layer uuid is nil"
                    );
                    continue;
                }
                Err(error) => {
                    warn!(
                        path = %path.display(),
                        error = %error,
                        "skipping snapshot P2P layer publication because overlaybd layer uuid could not be read"
                    );
                    continue;
                }
            };
            if !committed_uuids.contains(&uuid.to_string()) {
                continue;
            }
            let size = match std::fs::metadata(path) {
                Ok(metadata) if metadata.is_file() => metadata.len(),
                Ok(_) => {
                    warn!(
                        path = %path.display(),
                        "skipping snapshot P2P layer publication because path is not a regular file"
                    );
                    continue;
                }
                Err(error) => {
                    warn!(
                        path = %path.display(),
                        error = %error,
                        "skipping snapshot P2P layer publication because layer size could not be read"
                    );
                    continue;
                }
            };
            artifacts.push(Self::uuid_overlaybd_layer(path, uuid, size));
        }
        artifacts
    }

    pub(crate) async fn publish(&self, transport: &Arc<dyn P2pTransport>) -> Result<()> {
        let request = P2pPublishRequest::file(self.key.clone(), self.source.clone())
            .with_publish_mode(self.publish_mode)
            .with_metadata(self.metadata.clone());

        transport
            .publish(&request)
            .await
            .with_context(|| format!("publish snapshot artifact '{}' to P2P", self.key))
    }
}

pub(crate) fn fixed_artifact_key(
    snapshot_id: &SnapshotId,
    name: impl AsRef<str>,
) -> P2pArtifactKey {
    format!(
        "{SNAPSHOT_P2P_KEY_PREFIX}/artifacts/{snapshot_id}/{}",
        name.as_ref()
    )
}

pub(crate) async fn fetch_artifact(
    transport: &Arc<dyn P2pTransport>,
    key: &P2pArtifactKey,
    destination: &Path,
) -> Result<u64> {
    let Some(descriptor) = transport.lookup(key).await? else {
        anyhow::bail!("snapshot P2P artifact '{key}' was not found");
    };
    let size = transport
        .fetch(&descriptor, destination)
        .await
        .with_context(|| format!("fetch snapshot P2P artifact '{key}'"))?;
    debug!(key, destination = %destination.display(), size, "fetched snapshot artifact from P2P");
    Ok(size)
}

#[cfg(test)]
mod tests {
    use super::*;
    use overlaybd::backend::local::LocalFile;
    use overlaybd::index_file::{CommitArgs, LSMTFile};
    use overlaybd::virtual_file::VirtualFile;
    use overlaybd::zfile::{CompressArgs, CompressOptions, ZFileCompactWriter};
    use std::sync::Arc;

    async fn write_sealed_layer(path: &Path, uuid: Uuid, zfile: bool) {
        let data: Arc<dyn VirtualFile> =
            Arc::new(LocalFile::new(path.with_extension("data")).expect("data file"));
        let index: Arc<dyn VirtualFile> =
            Arc::new(LocalFile::new(path.with_extension("index")).expect("index file"));
        let layer = LSMTFile::create(data, Some(index), 8192, false)
            .await
            .expect("create rw layer");
        layer.write_at(0, &[0x5a; 4096]).await.expect("write layer");
        let output: Arc<dyn VirtualFile> = Arc::new(LocalFile::new(path).expect("output"));
        let mut args = if zfile {
            let opt = CompressOptions::new(CompressOptions::LZ4, 4096, 0);
            let writer = ZFileCompactWriter::new(output, &CompressArgs::new(opt))
                .await
                .expect("zfile writer");
            CommitArgs::from_writer(Arc::new(writer))
        } else {
            CommitArgs::new(output)
        };
        args.uuid = Some(uuid);
        layer.commit_with_args(args).await.expect("seal layer");
    }

    #[tokio::test]
    async fn qcow2_publishes_using_the_layer_uuid_without_an_lsmt_trailer() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("disk.qcow2");
        std::fs::write(&path, b"QFI\xfb\0\0\0\x03").unwrap();
        let uuid = Uuid::new_v4();
        let layers = LayerChain::from(vec![LayerSource::File(overlaybd::layer::LayerFile::dense(
            path, uuid, None,
        ))]);
        let artifacts = SnapshotP2pArtifact::local_overlaybd_layers(
            &layers,
            &HashSet::new(),
            &HashSet::from([uuid.to_string()]),
        )
        .await;
        assert_eq!(artifacts.len(), 1);
        assert_eq!(artifacts[0].key, layer_key_from_uuid(&uuid));
    }

    #[tokio::test]
    async fn local_overlaybd_layers_publish_only_digest_layers_without_committed_uuid() {
        let temp = tempfile::TempDir::new().expect("tempdir");
        let descriptorless = temp.path().join("snapshot.commit");
        let described = temp.path().join("described.commit");
        std::fs::write(&descriptorless, b"snapshot").expect("write descriptorless layer");
        std::fs::write(&described, b"described").expect("write described layer");

        let described_digest =
            "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string();
        let layers = LayerChain::from(vec![
            LayerSource::File(overlaybd::layer::LayerFile::dense(
                descriptorless,
                Uuid::nil(),
                None,
            )),
            LayerSource::File(overlaybd::layer::LayerFile::dense(
                described,
                Uuid::nil(),
                Some(overlaybd::LayerDescriptor {
                    digest: described_digest.clone(),
                    size: 9,
                }),
            )),
        ]);

        let artifacts = SnapshotP2pArtifact::local_overlaybd_layers(
            &layers,
            &HashSet::from([described_digest]),
            &HashSet::new(),
        )
        .await;

        assert_eq!(artifacts.len(), 1);
        assert_eq!(artifacts[0].publish_mode, P2pPublishMode::Copy);
        assert_eq!(
            artifacts[0].key,
            "overlaybd-layer/v1/sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        );
    }

    /// Publish-time compression recontainerizes a raw local layer before
    /// upload, so the committed record names the compressed digest and the
    /// raw descriptor digest must not be published: no consumer ever looks
    /// the raw key up. The uuid-keyed publication is unaffected by the
    /// digest guard.
    #[tokio::test]
    async fn local_overlaybd_layers_skips_digest_absent_from_committed_record() {
        let temp = tempfile::TempDir::new().expect("tempdir");
        let layer_path = temp.path().join("snapshot.commit");
        let uuid = Uuid::parse_str("44444444-5555-6666-7777-888888888888").unwrap();
        write_sealed_layer(&layer_path, uuid, false).await;
        let raw_descriptor = crate::digest::FileDigest::describe(&layer_path)
            .await
            .expect("describe raw layer");
        let layers = LayerChain::from(vec![LayerSource::File(overlaybd::layer::LayerFile::dense(
            layer_path,
            uuid,
            Some(overlaybd::LayerDescriptor {
                digest: raw_descriptor.sha256.clone(),
                size: raw_descriptor.size,
            }),
        ))]);
        // The committed record references the recontainerized (compressed)
        // bytes, not the raw local file.
        let committed_digests = HashSet::from([
            "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_string(),
        ]);
        let committed_uuids = HashSet::from([uuid.to_string()]);

        let artifacts = SnapshotP2pArtifact::local_overlaybd_layers(
            &layers,
            &committed_digests,
            &committed_uuids,
        )
        .await;

        assert_eq!(artifacts.len(), 1);
        assert_eq!(
            artifacts[0].key,
            "overlaybd-layer/v1/uuid/44444444-5555-6666-7777-888888888888"
        );
        assert!(!artifacts
            .iter()
            .any(|artifact| artifact.key == layer_key_from_digest(&raw_descriptor.sha256)));
    }

    #[tokio::test]
    async fn local_overlaybd_layers_publishes_uuid_alongside_digest_layers() {
        let temp = tempfile::TempDir::new().expect("tempdir");
        let committed_layer_path = temp.path().join("snapshot.commit");
        let skipped_layer_path = temp.path().join("skipped.commit");
        let committed_uuid = Uuid::parse_str("22222222-3333-4444-5555-666666666666").unwrap();
        let skipped_uuid = Uuid::parse_str("33333333-4444-5555-6666-777777777777").unwrap();
        write_sealed_layer(&committed_layer_path, committed_uuid, true).await;
        write_sealed_layer(&skipped_layer_path, skipped_uuid, false).await;
        let committed_descriptor = crate::digest::FileDigest::describe(&committed_layer_path)
            .await
            .expect("describe committed layer");
        let layers = LayerChain::from(vec![
            LayerSource::File(overlaybd::layer::LayerFile::dense(
                committed_layer_path,
                committed_uuid,
                Some(overlaybd::LayerDescriptor {
                    digest: committed_descriptor.sha256.clone(),
                    size: committed_descriptor.size,
                }),
            )),
            LayerSource::File(overlaybd::layer::LayerFile::dense(
                skipped_layer_path,
                skipped_uuid,
                None,
            )),
        ]);
        let committed_digests = HashSet::from([committed_descriptor.sha256.clone()]);
        let committed_uuids = HashSet::from([committed_uuid.to_string()]);

        let artifacts = SnapshotP2pArtifact::local_overlaybd_layers(
            &layers,
            &committed_digests,
            &committed_uuids,
        )
        .await;

        assert_eq!(artifacts.len(), 2);
        assert!(artifacts
            .iter()
            .any(|artifact| artifact.key == layer_key_from_digest(&committed_descriptor.sha256)));
        assert!(artifacts.iter().any(|artifact| artifact.key
            == "overlaybd-layer/v1/uuid/22222222-3333-4444-5555-666666666666"));
    }
}

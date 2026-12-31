//! Repository- and SQL-backed storage, resolution, and background publication
//! for published OverlayBD images (`sha256:...` digests and `aenv/...` tags).

use std::collections::HashMap;
use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use agentenv_domain::TeamId;
use anyhow::{Context, Result};
use serde_json::Value;
use tracing::{debug, info, warn};

use super::cache::{ImageCacheService, OverlaybdLayerStore};
use super::oci_image;
use super::resolver::{detect_arch, resolved_from_cached_config, ResolvedBlockImage};
use super::{ImageError, ImageResult, ImageTagRecord, PublishedImage};
use crate::layer::{LayerRef, PreparedLayerUpload};
use crate::metadata::{commit_with_layer_restore, map_meta_error, MetaClient, MetaError};
use crate::repository::{BlobKey, BlobLocation, Repository};
use crate::types::ImageTag;

const MAX_PULLED_PUBLICATION_CACHE: usize = 1024;

/// A pulled-image tag within the team that owns it.
type PulledKey = (TeamId, ImageTag);

struct PulledPublicationLockGuard {
    locks: Arc<Mutex<HashMap<PulledKey, Arc<tokio::sync::Mutex<()>>>>>,
    tag: PulledKey,
    lock: Option<Arc<tokio::sync::Mutex<()>>>,
    _guard: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl Drop for PulledPublicationLockGuard {
    fn drop(&mut self) {
        self._guard.take();
        let Some(lock) = self.lock.take() else {
            return;
        };
        let mut locks = self
            .locks
            .lock()
            .expect("pulled image publication locks poisoned");
        if locks.get(&self.tag).is_some_and(|existing| {
            Arc::ptr_eq(existing, &lock) && Arc::strong_count(existing) <= 2
        }) {
            locks.remove(&self.tag);
        }
    }
}

/// The outcome of publishing a pulled image.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum PulledPublication {
    /// The image was published with this digest.
    Published(String),
    /// The tag already points to this digest, published from the same source.
    Unchanged(String),
    /// The tag points to an image of this architecture and was left alone.
    OtherArchitecture(String),
}

/// Manages published OverlayBD images and tags over `MetaClient` + `Repository`,
/// including deduplicated and ordered background publication of pulled images.
#[derive(Clone)]
pub(super) struct PublishedImageStore {
    repository: Arc<dyn Repository>,
    meta: MetaClient,
    cache: Arc<ImageCacheService>,
    /// The source manifest of each pulled-image tag this node is publishing
    /// or has published, so repeated resolutions skip the repository.
    pulled_publications: Arc<Mutex<HashMap<PulledKey, String>>>,
    /// Orders this node's publications of each pulled-image tag, so an older
    /// source cannot overwrite a newer one.
    pulled_publication_locks: Arc<Mutex<HashMap<PulledKey, Arc<tokio::sync::Mutex<()>>>>>,
}

impl PublishedImageStore {
    pub(super) fn new(
        repository: Arc<dyn Repository>,
        meta: MetaClient,
        cache: Arc<ImageCacheService>,
    ) -> Self {
        Self {
            repository,
            meta,
            cache,
            pulled_publications: Arc::new(Mutex::new(HashMap::new())),
            pulled_publication_locks: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub(super) async fn publish_image_with_tags(
        &self,
        team: TeamId,
        image: &ResolvedBlockImage,
        tags: &[ImageTag],
    ) -> Result<String> {
        // Capacity eviction takes this same source-image lock. Keep the local
        // converted layers rooted until the repository has committed them.
        // OCI refs carry `"host/repo@sha256:..."`, while `ImageCacheService`
        // keys entries by the bare manifest digest.
        let lock_key = image
            .image_ref
            .rsplit_once('@')
            .map(|(_, digest)| digest)
            .unwrap_or(&image.image_ref);
        let _source_lock = self.cache.begin_image_conversion(lock_key, None).await?;
        let config = image
            .raw_config
            .clone()
            .context("built image configuration is missing")?;
        let (layers, uploads) = crate::repository::store_disk_layers_with_uploads(
            self.repository.as_ref(),
            image.overlaybd_config_path.as_path(),
        )
        .await?;
        let description = PublishedImage::new(
            oci_image::host_arch_to_oci(&detect_arch()?)?.into(),
            layers,
            config,
        );
        let digest = put_image_with_restore(
            &self.meta,
            self.repository.as_ref(),
            team,
            &description,
            &uploads,
        )
        .await?;
        for tag in tags {
            self.meta
                .put_image_tag(team, tag.clone(), digest.clone(), None)
                .await
                .map_err(|error| anyhow::Error::from(map_meta_error(error)))
                .context("put image tag in metadata service")?;
        }
        Ok(digest)
    }

    /// Resolves an image digest that `team` published, so a guessed digest of
    /// another team's image is not found.
    pub(super) async fn resolve_digest(
        &self,
        team: TeamId,
        digest: &str,
    ) -> ImageResult<ResolvedBlockImage> {
        if !crate::digest::is_sha256_digest(digest) {
            return Err(ImageError::InvalidReference {
                reason: "expected a lowercase sha256 image digest".to_owned(),
            });
        }
        let image = self
            .meta
            .get_image(team, digest.to_owned())
            .await
            .map_err(|error| match error {
                MetaError::InvalidRequest { reason } => ImageError::InvalidReference { reason },
                other => ImageError::Other(anyhow::Error::from(map_meta_error(other))),
            })?
            .ok_or_else(|| ImageError::NotFound {
                reason: format!("published OverlayBD image '{digest}' was not found"),
            })?;
        self.materialize_published_image(digest, image).await
    }

    async fn lookup_tag(
        &self,
        team: TeamId,
        tag: &ImageTag,
    ) -> ImageResult<Option<(ImageTagRecord, PublishedImage)>> {
        self.meta
            .get_image_tag(team, tag.clone())
            .await
            .map_err(|error| ImageError::Other(anyhow::Error::from(map_meta_error(error))))
    }

    /// Only implicit OCI lookups can fall back to the registry. An explicit
    /// `aenv/...` reference still reports a missing or incompatible image.
    pub(super) async fn resolve_pulled(
        &self,
        team: TeamId,
        tag: &ImageTag,
        arch: &str,
    ) -> ImageResult<Option<ResolvedBlockImage>> {
        let Some((entry, image)) = self.lookup_tag(team, tag).await? else {
            return Ok(None);
        };
        if entry.source_manifest_digest.is_none()
            || image.architecture != oci_image::host_arch_to_oci(arch)?
        {
            return Ok(None);
        }
        self.materialize_published_image(&entry.image_digest, image)
            .await
            .map(Some)
            .map_err(|error| error.context(format_args!("image tag '{tag}'")))
    }

    /// Resolves a tag to the digest it points to now. The result carries only
    /// the digest, so moving the tag later never changes this resolution.
    pub(super) async fn resolve_tag(
        &self,
        team: TeamId,
        reference: &str,
    ) -> ImageResult<ResolvedBlockImage> {
        let tag = ImageTag::parse(reference).map_err(|error| ImageError::InvalidReference {
            reason: error.to_string(),
        })?;
        let (tag_entry, image) =
            self.lookup_tag(team, &tag)
                .await?
                .ok_or_else(|| ImageError::NotFound {
                    reason: format!("image tag '{tag}' was not found"),
                })?;
        let digest = tag_entry.image_digest.as_str();
        debug!(%tag, digest, "resolved image tag");
        self.materialize_published_image(digest, image)
            .await
            .map_err(|error| error.context(format_args!("image tag '{tag}'")))
    }

    async fn materialize_published_image(
        &self,
        digest: &str,
        image: PublishedImage,
    ) -> ImageResult<ResolvedBlockImage> {
        if image.architecture != oci_image::host_arch_to_oci(&detect_arch()?)? {
            return Err(ImageError::UnsupportedImage {
                reason: format!("image requires {}", image.architecture),
            });
        }
        let mut metadata = oci_image::parse_oci_container_config(Some(image.config.clone()))?;
        let layers =
            crate::repository::layer_chain_for_refs(self.repository.as_ref(), &image.layers)
                .map_err(anyhow::Error::from)?;
        let scope = self.published_cache_scope(&image);
        let mut runtime_config = layers.to_runtime_config();
        metadata.layers = Some(layers);
        if let Some((image_config_path, _)) =
            self.cache.lookup_image_config(digest, Some(&scope)).await?
        {
            return Ok(resolved_from_cached_config(
                digest,
                image_config_path,
                metadata,
            ));
        }
        self.cache.attach_to_image_config(&mut runtime_config);
        let config = serde_json::to_value(runtime_config).map_err(anyhow::Error::from)?;
        let path = self
            .cache
            .begin_image_conversion(digest, Some(&scope))
            .await?
            .publish(&config, metadata.clone())
            .await?;
        Ok(resolved_from_cached_config(digest, path, metadata))
    }

    fn published_cache_scope(&self, image: &PublishedImage) -> String {
        if let Some(url) = self.repository.managed_layers_repo_blob_url() {
            return format!("published-overlaybd-v1:{}", url.trim_end_matches('/'));
        }
        let local_root = image
            .layers
            .first()
            .and_then(|layer| match layer {
                LayerRef::Managed(m) => self
                    .repository
                    .locate_blob(&BlobKey::Layer(m.digest.clone()))
                    .ok(),
                LayerRef::External(_) => None,
            })
            .and_then(|location| match location {
                BlobLocation::Local(path) => path.parent().map(|p| p.display().to_string()),
                BlobLocation::Remote(url) => Some(url),
            })
            .unwrap_or_default();
        format!("published-overlaybd-v1:{local_root}")
    }

    fn record_pulled_publication(
        publications: &Mutex<HashMap<PulledKey, String>>,
        tag: PulledKey,
        digest: String,
    ) {
        let mut map = publications
            .lock()
            .expect("pulled image publications lock poisoned");
        if map.len() >= MAX_PULLED_PUBLICATION_CACHE && !map.contains_key(&tag) {
            map.clear();
        }
        map.insert(tag, digest);
    }

    /// Publishes the copy of a pulled image in the background unless this
    /// node already did for `source_manifest_digest`, after this node's
    /// earlier publications of `tag`, and not once a newer source of `tag`
    /// supersedes it. Returns the task, or `None` when there is nothing to
    /// publish.
    pub(super) fn spawn_pulled_publication(
        &self,
        team: TeamId,
        tag: ImageTag,
        source_manifest_digest: String,
        image: &ResolvedBlockImage,
    ) -> Option<tokio::task::JoinHandle<()>> {
        let publication = self.pulled_publication(team, &tag, &source_manifest_digest, image)?;
        let tag: PulledKey = (team, tag);
        {
            let mut publications = self
                .pulled_publications
                .lock()
                .expect("pulled image publications lock poisoned");
            if publications.get(&tag) == Some(&source_manifest_digest) {
                return None;
            }
            if publications.len() >= MAX_PULLED_PUBLICATION_CACHE
                && !publications.contains_key(&tag)
            {
                publications.clear();
            }
            publications.insert(tag.clone(), source_manifest_digest.clone());
        }
        let locks = Arc::clone(&self.pulled_publication_locks);
        let publications = Arc::clone(&self.pulled_publications);
        Some(tokio::spawn(async move {
            let _lock = Self::acquire_pulled_publication_lock(locks, tag.clone()).await;
            let superseded = publications
                .lock()
                .expect("pulled image publications lock poisoned")
                .get(&tag)
                != Some(&source_manifest_digest);
            if superseded {
                return;
            }
            if publication.await.is_err() {
                // Let a later resolution retry.
                let mut publications = publications
                    .lock()
                    .expect("pulled image publications lock poisoned");
                if publications.get(&tag) == Some(&source_manifest_digest) {
                    publications.remove(&tag);
                }
            }
        }))
    }

    /// Publishes `image` as `tag` and waits for it, in a task that finishes
    /// even if the caller goes away.
    pub(super) async fn publish_pulled_now(
        &self,
        team: TeamId,
        tag: &ImageTag,
        source_manifest_digest: &str,
        image: &ResolvedBlockImage,
    ) -> ImageResult<PulledPublication> {
        let publication = self
            .pulled_publication(team, tag, source_manifest_digest, image)
            .context("pulled image publication is not configured")?;
        let locks = Arc::clone(&self.pulled_publication_locks);
        let publications = Arc::clone(&self.pulled_publications);
        let tag_owned: PulledKey = (team, tag.clone());
        let digest_owned = source_manifest_digest.to_owned();
        let outcome = tokio::spawn(async move {
            let _lock = Self::acquire_pulled_publication_lock(locks, tag_owned.clone()).await;
            let result = publication.await;
            if matches!(
                result,
                Ok(PulledPublication::Published(_) | PulledPublication::Unchanged(_))
            ) {
                Self::record_pulled_publication(&publications, tag_owned, digest_owned);
            }
            result
        })
        .await
        .context("pulled image publication task failed")??;
        Ok(outcome)
    }

    /// Acquires the per-tag lock that orders this node's publications of `tag`
    /// and removes the entry from the map when the last waiter finishes.
    async fn acquire_pulled_publication_lock(
        locks: Arc<Mutex<HashMap<PulledKey, Arc<tokio::sync::Mutex<()>>>>>,
        tag: PulledKey,
    ) -> PulledPublicationLockGuard {
        let lock = {
            let mut map = locks
                .lock()
                .expect("pulled image publication locks poisoned");
            Arc::clone(map.entry(tag.clone()).or_default())
        };
        let mut lease = PulledPublicationLockGuard {
            locks,
            tag,
            lock: Some(Arc::clone(&lock)),
            _guard: None,
        };
        lease._guard = Some(lock.lock_owned().await);
        lease
    }

    /// The publication of `image` as `tag`, independent of `self` so it can
    /// run in its own task. `None` without an image config.
    fn pulled_publication(
        &self,
        team: TeamId,
        tag: &ImageTag,
        source_manifest_digest: &str,
        image: &ResolvedBlockImage,
    ) -> Option<impl Future<Output = Result<PulledPublication>> + Send + 'static> {
        let config = image.raw_config.clone()?;
        let published = self.clone();
        let tag = tag.clone();
        let source_manifest_digest = source_manifest_digest.to_owned();
        let image_config_path = image.overlaybd_config_path.clone();
        Some(async move {
            let result = published
                .publish_pulled_image(
                    team,
                    &tag,
                    &source_manifest_digest,
                    image_config_path,
                    config,
                )
                .await;
            let outcome = match &result {
                Ok(PulledPublication::Published(digest)) => {
                    info!(%tag, %digest, "published pulled image to the repository");
                    "published"
                }
                Ok(PulledPublication::Unchanged(_)) => {
                    debug!(%tag, "pulled image is already published");
                    "unchanged"
                }
                Ok(PulledPublication::OtherArchitecture(architecture)) => {
                    warn!(
                        %tag,
                        %architecture,
                        "pulled image tag points to an image of another architecture; leaving it"
                    );
                    "skipped"
                }
                Err(error) => {
                    warn!(
                        %tag,
                        error = %format_args!("{error:#}"),
                        "failed to publish pulled image to the repository"
                    );
                    "failed"
                }
            };
            metrics::counter!("agentenv_image_pulled_publication_total", "result" => outcome)
                .increment(1);
            result
        })
    }

    /// Publishes the image at `image_config_path`, converted from
    /// `source_manifest_digest`, and points `tag` at it. Skips an unchanged
    /// source, and leaves a tag that points to another architecture's image.
    async fn publish_pulled_image(
        &self,
        team: TeamId,
        tag: &ImageTag,
        source_manifest_digest: &str,
        image_config_path: PathBuf,
        config: Value,
    ) -> Result<PulledPublication> {
        let architecture = oci_image::host_arch_to_oci(&detect_arch()?)?;
        if let Some((tag_entry, current)) = self
            .meta
            .get_image_tag(team, tag.clone())
            .await
            .map_err(map_meta_error)?
        {
            if tag_entry.source_manifest_digest.as_deref() == Some(source_manifest_digest) {
                return Ok(PulledPublication::Unchanged(tag_entry.image_digest));
            }
            if current.architecture != architecture {
                return Ok(PulledPublication::OtherArchitecture(current.architecture));
            }
        }
        // Capacity eviction takes this same source-image lock. Keep the local
        // converted layers rooted until the repository has committed them.
        let _source_lock = self
            .cache
            .begin_image_conversion(source_manifest_digest, None)
            .await?;
        let (layers, uploads) = crate::repository::store_disk_layers_with_uploads(
            self.repository.as_ref(),
            &image_config_path,
        )
        .await?;
        let image = PublishedImage::new(architecture.into(), layers, config);
        let digest =
            put_image_with_restore(&self.meta, self.repository.as_ref(), team, &image, &uploads)
                .await?;
        self.meta
            .put_image_tag(
                team,
                tag.clone(),
                digest.clone(),
                Some(source_manifest_digest.to_owned()),
            )
            .await
            .map_err(map_meta_error)?;
        Ok(PulledPublication::Published(digest))
    }
}

async fn put_image_with_restore(
    meta: &MetaClient,
    repository: &dyn Repository,
    owner: TeamId,
    description: &PublishedImage,
    uploads: &[PreparedLayerUpload],
) -> Result<String> {
    let managed: Vec<_> = description
        .layers
        .iter()
        .filter_map(|layer| match layer {
            LayerRef::Managed(layer) => Some(layer),
            LayerRef::External(_) => None,
        })
        .collect();
    commit_with_layer_restore(
        repository,
        &managed,
        uploads,
        |error| anyhow::Error::from(map_meta_error(error)),
        anyhow::Error::from,
        |restored| {
            let description = description.clone();
            async move { meta.put_image(owner, description, restored).await }
        },
    )
    .await
}

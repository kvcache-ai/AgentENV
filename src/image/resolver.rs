use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{anyhow, bail, Context, Result};
use serde::Deserialize;
use serde_json::Value;
use tracing::{info, trace, warn};

use crate::layer::{LayerChain, LayerRef, LayerSource};

use super::cache::{ImageCacheService, ImageReferenceRecord};
use super::oci_image::{self, RegistryAuth, ResolvedImage};
use super::published::{PublishedImageStore, PulledPublication};
use super::reference::{image_ref_candidates, pulled_image_tag, registry_host_of};
use super::{ImageError, ImageResolutionMetadata, ImageResult, IMAGE_TAG_PREFIX};
use crate::cfg::{AppConfig, ImagePullPolicy};
use crate::image::oci_image::ImageFormat;
use crate::metadata::MetaClient;
use crate::prometheus::MetricGuard;
use crate::repository::Repository;
use crate::types::{ImageTag, TeamId};

const IMAGE_RESOLVE_STAGE_DURATION: &str = "agentenv_image_resolve_stage_duration_seconds";

/// artifactType published by accelerated-container-image (`obdconv`) for
/// overlaybd-native images.
const OVERLAYBD_NATIVE_ARTIFACT_TYPE: &str = "application/vnd.containerd.overlaybd.native.v1+json";

/// artifactType published by Azure Container Registry artifact streaming.
///
/// ACR converts an image to overlaybd and attaches the result as an OCI
/// referrer, but labels it with its own artifactType instead of
/// [`OVERLAYBD_NATIVE_ARTIFACT_TYPE`]. The referrer manifest itself is an
/// ordinary overlaybd-native manifest: each layer carries a tar `mediaType`
/// plus a `containerd.io/snapshot/overlaybd/blob-digest` annotation equal to
/// the layer's own digest, which [`ImageFormat::OverlaybdNative`] already
/// recognises. Only the discovery label differs, so accepting this
/// artifactType is enough to stream ACR images.
const ACR_ARTIFACT_STREAMING_ARTIFACT_TYPE: &str = "application/vnd.azure.artifact.streaming.v1";

/// artifactTypes that may front an overlaybd-native referrer, in preference
/// order. The referrer manifest is always re-validated by
/// [`try_resolve_overlaybd_referrer`] before it is used, so this list only
/// controls discovery.
const OVERLAYBD_REFERRER_ARTIFACT_TYPES: &[&str] = &[
    OVERLAYBD_NATIVE_ARTIFACT_TYPE,
    ACR_ARTIFACT_STREAMING_ARTIFACT_TYPE,
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedBlockImage {
    pub image_ref: String,
    pub overlaybd_config_path: PathBuf,
    pub layers: LayerChain,
    pub base_context: agentenv_domain::CommandContext,
    /// Raw source image config JSON, `None` when the image source has no config
    /// (e.g. bare overlaybd config path) or when loaded from a legacy cache entry.
    pub raw_config: Option<serde_json::Value>,
}

pub struct ImageResolver {
    published: Option<PublishedImageStore>,
    cache: Arc<ImageCacheService>,
    overlaybd_install_root: PathBuf,
    overlaybd_convert_global_config: PathBuf,
    overlaybd_oci_converter_id: String,
    regctl_binary: PathBuf,
    pull_policy: ImagePullPolicy,
    default_image: String,
    search_registries: Vec<String>,
    allowed_registries: Option<Vec<String>>,
    try_referrers_overlaybd_prefixes: Vec<String>,
    convert_standard_oci: bool,
    publish_pulled_images: bool,
    publish_pulled_registries: Vec<String>,
    pulled_image_publication_enabled: bool,
}

impl std::fmt::Debug for ImageResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ImageResolver").finish_non_exhaustive()
    }
}

impl ImageResolver {
    pub fn new(config: &AppConfig) -> Self {
        Self {
            published: None,
            cache: ImageCacheService::shared_from_app_config(config),
            overlaybd_install_root: config.deps_path.join("overlaybd"),
            overlaybd_convert_global_config: config.resolved_overlaybd_convert_global_config_path(),
            overlaybd_oci_converter_id: config.resolved_overlaybd_oci_converter_id(),
            regctl_binary: config.resolved_regctl_binary(),
            pull_policy: config.image.resolver.pull_policy,
            default_image: config.image.resolver.default_image.clone(),
            search_registries: config.image.resolver.search_registries.clone(),
            allowed_registries: config.image.resolver.allowed_registries.clone(),
            try_referrers_overlaybd_prefixes: config
                .image
                .resolver
                .try_referrers_overlaybd_prefixes
                .clone(),
            convert_standard_oci: config.image.resolver.convert_standard_oci,
            publish_pulled_images: config.image.resolver.publish_pulled_images,
            publish_pulled_registries: config.image.resolver.publish_pulled_registries.clone(),
            pulled_image_publication_enabled: false,
        }
    }

    pub fn default_image(&self) -> &str {
        &self.default_image
    }

    pub(crate) async fn resolve_buildkit(
        &self,
        content: &super::buildkit::BuildkitContent,
        digest: &str,
    ) -> Result<ResolvedBlockImage> {
        anyhow::ensure!(
            self.convert_standard_oci,
            "standard OCI conversion is disabled"
        );
        let (fetched, mut metadata) =
            oci_image::fetch_content_manifest(content, digest, &detect_arch()?).await?;
        if let Some((image_config_path, cached)) = self
            .cache
            .lookup_image_config(&fetched.manifest_digest, None)
            .await?
        {
            if cached.layers.is_some() {
                return Ok(resolved_from_cached_config(
                    &fetched.manifest_digest,
                    image_config_path,
                    cached,
                ));
            }
        }
        let mut conversion = self
            .cache
            .begin_image_conversion(&fetched.manifest_digest, None)
            .await?;
        let image = oci_image::convert_content_image(
            content,
            &fetched,
            oci_image::OverlaybdConversionEnv {
                install_root: &self.overlaybd_install_root,
                global_config: &self.overlaybd_convert_global_config,
                converter_id: &self.overlaybd_oci_converter_id,
                regctl_binary: &self.regctl_binary,
                registry_config: None,
            },
            &mut conversion,
        )
        .await?;
        let layers = resolved_layer_chain(&image);
        metadata.layers = Some(layers.clone());
        let path = conversion
            .publish(
                &overlaybd_image_config_json(&image, &layers),
                metadata.clone(),
            )
            .await?;
        Ok(resolved_from_cached_config(
            &fetched.manifest_digest,
            path,
            metadata,
        ))
    }

    pub(crate) async fn resolve_tools(
        mut self,
        image_ref: &str,
    ) -> ImageResult<Option<ResolvedBlockImage>> {
        // System dependencies use their configured release source, independently
        // of the admission policy and conversion settings for user images.
        let arch = detect_arch()?;
        let mut fetched =
            oci_image::fetch_oci_manifest(&self.regctl_binary, image_ref, &arch, None).await?;
        if fetched.format() != ImageFormat::OverlaybdNative {
            let metadata = oci_image::fetch_oci_image_config_metadata(
                &self.regctl_binary,
                &fetched.selected_image_ref,
                fetched.config_digest(),
                None,
            )
            .await?;
            match metadata
                .base_context
                .labels
                .get("io.agentenv.tools-drive.format")
                .map(String::as_str)
            {
                None => return Ok(None),
                Some("oci-rootfs-v1") => {}
                Some(format) => {
                    return Err(ImageError::UnsupportedImage {
                        reason: format!("unsupported tools image format '{format}'"),
                    })
                }
            }
            // v1 is part of the immutable tools release contract, independently
            // of runtime upgrades and the conversion policy for user images.
            const _: () = assert!(oci_image::LAYER_VIRTUAL_SIZE_GIB == 64);
            let deps = self
                .overlaybd_install_root
                .parent()
                .context("overlaybd dependency root")?;
            self.overlaybd_install_root =
                crate::deps::overlaybd_tools::ensure_tools_converter_v1(deps).await?;
            self.overlaybd_oci_converter_id = "tools-oci-rootfs-v1:overlaybd-v1.0.18-aenv.1".into();
            self.convert_standard_oci = true;
            self.try_referrers_overlaybd_prefixes.clear();
            fetched.repository_scope = Some("tools-oci-rootfs-v1".into());
        }
        let (resolved, _) = self
            .resolve_fetched_manifest(image_ref, &arch, fetched, None)
            .await?;
        Ok(Some(resolved))
    }

    pub fn with_repository(mut self, repository: Arc<dyn Repository>, meta: MetaClient) -> Self {
        self.published = Some(PublishedImageStore::new(
            repository,
            meta,
            Arc::clone(&self.cache),
        ));
        self
    }

    /// Publishes pulled standard OCI images to the repository as
    /// `aenv/<host>/<path>:<tag>`: in the background when
    /// `publish_pulled_images` allows it, and on [`Self::pull_and_publish`].
    pub fn with_pulled_image_publication(mut self) -> Self {
        self.pulled_image_publication_enabled = true;
        self
    }

    pub(crate) async fn publish_image_with_tags(
        &self,
        team: TeamId,
        image: &ResolvedBlockImage,
        tags: &[ImageTag],
    ) -> Result<String> {
        self.published
            .as_ref()
            .context("image repository is not configured")?
            .publish_image_with_tags(team, image, tags)
            .await
    }

    fn spawn_pulled_publication(
        &self,
        team: TeamId,
        tag: ImageTag,
        source_manifest_digest: String,
        image: &ResolvedBlockImage,
    ) -> Option<tokio::task::JoinHandle<()>> {
        if !self.pulled_image_publication_enabled {
            return None;
        }
        self.published
            .as_ref()?
            .spawn_pulled_publication(team, tag, source_manifest_digest, image)
    }

    async fn publish_pulled_now(
        &self,
        team: TeamId,
        tag: &ImageTag,
        source_manifest_digest: &str,
        image: &ResolvedBlockImage,
    ) -> ImageResult<PulledPublication> {
        let published = self
            .published
            .as_ref()
            .filter(|_| self.pulled_image_publication_enabled)
            .context("pulled image publication is not configured")?;
        published
            .publish_pulled_now(team, tag, source_manifest_digest, image)
            .await
    }

    /// Whether background publication covers the copy named `tag`.
    fn publishes_pulled(&self, tag: &ImageTag) -> bool {
        let host = tag.name().as_ref().split('/').next();
        self.publish_pulled_images
            && (self.publish_pulled_registries.is_empty()
                || self
                    .publish_pulled_registries
                    .iter()
                    .any(|registry| Some(registry.as_str()) == host))
    }

    async fn resolve_published(
        &self,
        team: TeamId,
        digest: &str,
    ) -> ImageResult<ResolvedBlockImage> {
        self.published
            .as_ref()
            .context("image repository is not configured")?
            .resolve_digest(team, digest)
            .await
    }

    async fn resolve_tag(&self, team: TeamId, reference: &str) -> ImageResult<ResolvedBlockImage> {
        self.published
            .as_ref()
            .context("image repository is not configured")?
            .resolve_tag(team, reference)
            .await
    }

    /// Resolves `image_ref` for `team`: AgentENV-published tags resolve among
    /// the team's own tags and digests among the images it published, and
    /// pulled images publish as its tags.
    pub async fn resolve(&self, team: TeamId, image_ref: &str) -> ImageResult<ResolvedBlockImage> {
        self.resolve_with_registry_auth(team, image_ref, None).await
    }

    /// Resolves `image_ref` without publishing a pulled image.
    pub(crate) async fn resolve_unpublished(
        &self,
        team: TeamId,
        image_ref: &str,
    ) -> ImageResult<ResolvedBlockImage> {
        Ok(self.resolve_inner(team, image_ref, None, false).await?.0)
    }

    /// Resolves `image_ref`. Images pulled with request credentials are never
    /// published.
    pub(crate) async fn resolve_with_registry_auth(
        &self,
        team: TeamId,
        image_ref: &str,
        auth: Option<&RegistryAuth>,
    ) -> ImageResult<ResolvedBlockImage> {
        let (resolved, pulled) = self.resolve_inner(team, image_ref, auth, false).await?;
        if let Some((tag, manifest_digest)) = pulled.filter(|(tag, _)| self.publishes_pulled(tag)) {
            self.spawn_pulled_publication(team, tag, manifest_digest, &resolved);
        }
        Ok(resolved)
    }

    /// Resolves `image_ref` and publishes it as `aenv/<host>/<path>:<tag>`,
    /// whatever `publish_pulled_images` and `publish_pulled_registries` say.
    pub(crate) async fn pull_and_publish(
        &self,
        team: TeamId,
        image_ref: &str,
    ) -> ImageResult<(ImageTag, PulledPublication)> {
        // An explicit pull is how an operator renews an image on a node.
        let (resolved, pulled) = self.resolve_inner(team, image_ref, None, true).await?;
        let (tag, manifest_digest) = pulled.ok_or_else(|| ImageError::InvalidReference {
            reason: format!(
                "image '{}' cannot be published; only standard OCI images referenced by tag \
                 from a registry host without a port can be",
                image_ref.trim()
            ),
        })?;
        let publication = self
            .publish_pulled_now(team, &tag, &manifest_digest, &resolved)
            .await?;
        Ok((tag, publication))
    }

    /// Resolves `image_ref`, with the tag that names its published copy and
    /// its source manifest when it is a pulled image that can be published.
    /// With `ask_registry` the pull policy does not apply.
    async fn resolve_inner(
        &self,
        team: TeamId,
        image_ref: &str,
        auth: Option<&RegistryAuth>,
        ask_registry: bool,
    ) -> ImageResult<(ResolvedBlockImage, Option<(ImageTag, String)>)> {
        // Bare digests identify repository-owned OverlayBD descriptions, not
        // OCI manifests or node-local conversion cache entries.
        let trimmed = image_ref.trim();
        if let Some(reference) = trimmed.strip_prefix(IMAGE_TAG_PREFIX) {
            if auth.is_some() {
                return Err(ImageError::InvalidReference {
                    reason: "fromImageRegistry cannot be used with AgentENV published images"
                        .into(),
                });
            }
            let mut metric =
                MetricGuard::stage(IMAGE_RESOLVE_STAGE_DURATION, "resolve_published_tag");
            let resolved = self.resolve_tag(team, reference).await;
            metric.finish(&resolved);
            return Ok((resolved?, None));
        }
        if trimmed.starts_with("sha256:") {
            if auth.is_some() {
                return Err(ImageError::InvalidReference {
                    reason: "fromImageRegistry cannot be used with AgentENV published images"
                        .into(),
                });
            }
            let mut metric =
                MetricGuard::stage(IMAGE_RESOLVE_STAGE_DURATION, "resolve_published_digest");
            let resolved = self.resolve_published(team, trimmed).await;
            metric.finish(&resolved);
            return Ok((resolved?, None));
        }
        let candidates = image_ref_candidates(
            image_ref,
            &self.search_registries,
            self.allowed_registries.as_deref(),
        )?;
        if auth.is_some() && candidates.len() != 1 {
            return Err(ImageError::InvalidReference {
                reason: "fromImageRegistry requires an unambiguous image registry; use a fully-qualified fromImage".into(),
            });
        }
        let registry_config = match auth {
            Some(auth) => Some(
                auth.config(registry_host_of(&candidates[0]).context("image registry host")?)
                    .await?,
            ),
            None => None,
        };
        let config_path = registry_config.as_ref().map(|config| config.path());
        let arch = detect_arch()?;
        let mut manifest_failures = Vec::new();
        // Track whether every candidate failed specifically because the
        // registry returned HTTP 404. If so, the overall failure is a user
        // error (the image does not exist) rather than a server error, and we
        // return a typed `NotFound` so the API layer can map it to a 4xx.
        let mut all_not_found = true;

        // Credentials of a request prove its access to the image at the
        // registry, so such a request always asks the registry.
        let reuse_present =
            self.pull_policy == ImagePullPolicy::IfNotPresent && auth.is_none() && !ask_registry;

        for candidate in candidates {
            if reuse_present {
                if let Some(present) = self.resolve_present(&candidate).await {
                    return Ok(present);
                }
            }
            // The manifest fetch is the only "wrong registry, try the next one"
            // stage. Once a manifest is fetched, any later failure is fatal and
            // aborts the whole resolve.
            let mut metric = MetricGuard::stage(IMAGE_RESOLVE_STAGE_DURATION, "manifest_fetch");
            let fetched =
                oci_image::fetch_oci_manifest(&self.regctl_binary, &candidate, &arch, config_path)
                    .await;
            metric.finish(&fetched);
            let fetched = match fetched {
                Ok(fetched) => fetched,
                Err(ImageError::NotFound { reason }) => {
                    warn!(
                        image = %candidate,
                        error = %reason,
                        "image resolver candidate does not exist; trying next candidate"
                    );
                    manifest_failures.push(format!("{candidate}: {reason}"));
                    continue;
                }
                // The manifest was fetched successfully but describes an image
                // AgentENV cannot run (e.g. overlaybd turbo-OCI). The image
                // exists, so trying other registries is pointless; surface the
                // typed error directly so the API maps it to a 4xx.
                Err(err @ ImageError::UnsupportedImage { .. }) => {
                    return Err(err.context(format!("resolve image '{candidate}'")));
                }
                Err(err) => {
                    warn!(
                        image = %candidate,
                        error = %format_args!("{err:#}"),
                        "image resolver candidate manifest fetch failed; trying next candidate"
                    );
                    all_not_found = false;
                    manifest_failures.push(format!("{candidate}: {err:#}"));
                    continue;
                }
            };
            // Only locally converted images have layers to publish; images
            // eligible for OverlayBD referrers may resolve to remote layers.
            let pulled = (auth.is_none()
                && fetched.format() == ImageFormat::StandardOci
                && !should_try_overlaybd_referrers(
                    &fetched.selected_image_ref,
                    &self.try_referrers_overlaybd_prefixes,
                ))
            .then(|| pulled_image_tag(&candidate))
            .flatten()
            .map(|tag| (tag, fetched.manifest_digest.clone()));
            let (resolved, source) = self
                .resolve_fetched_manifest(&candidate, &arch, fetched, config_path)
                .await?;
            // Under both policies, so that a record never names an image
            // that a later resolution replaced.
            if auth.is_none() {
                self.record_present(&candidate, &resolved, source, &pulled)
                    .await;
            }
            return Ok((resolved, pulled));
        }

        let message = format!(
            "resolve image '{}' to overlaybd: all registry candidates failed during manifest fetch: {}",
            image_ref.trim(),
            manifest_failures.join("; ")
        );
        if all_not_found {
            Err(ImageError::NotFound { reason: message })
        } else {
            Err(ImageError::Other(anyhow!(message)))
        }
    }

    /// The image that `candidate` resolved to before on this node, when its
    /// source image is still in the image cache. `None` sends the resolution
    /// to the registry.
    async fn resolve_present(
        &self,
        candidate: &str,
    ) -> Option<(ResolvedBlockImage, Option<(ImageTag, String)>)> {
        let present = async {
            let Some(record) = self.cache.lookup_image_reference(candidate).await? else {
                return Ok(None);
            };
            let Some((image_config_path, metadata)) = self
                .cache
                .lookup_image_config(&record.manifest_digest, record.repository_scope.as_deref())
                .await?
            else {
                return Ok(None);
            };
            if metadata.layers.is_none() {
                return Ok(None);
            }
            anyhow::Ok(Some((record, image_config_path, metadata)))
        };
        let (record, image_config_path, metadata) = match present.await {
            Ok(present) => present?,
            Err(error) => {
                warn!(
                    image = %candidate,
                    error = %format_args!("{error:#}"),
                    "cannot tell whether the image is present; asking the registry"
                );
                return None;
            }
        };
        // No `manifest_fetch` stage is recorded for this resolution: that is
        // how the lookups that skip the registry show in the metrics.
        metrics::counter!(
            "agentenv_image_resolve_cache_total",
            "result" => "hit",
            "image_format" => record.image_format,
            "registry" => registry_label(&record.source_image_ref),
        )
        .increment(1);
        let pulled = record
            .pulled_manifest_digest
            .and_then(|digest| Some((pulled_image_tag(candidate)?, digest)));
        let resolved =
            resolved_from_cached_config(&record.source_image_ref, image_config_path, metadata);
        Some((resolved, pulled))
    }

    /// Records what `candidate` resolved to, so that [`Self::resolve_present`]
    /// finds it. A failure costs later resolutions a registry lookup, nothing
    /// else.
    async fn record_present(
        &self,
        candidate: &str,
        resolved: &ResolvedBlockImage,
        source: CachedSourceImage,
        pulled: &Option<(ImageTag, String)>,
    ) {
        let record = ImageReferenceRecord {
            reference: candidate.to_owned(),
            source_image_ref: resolved.image_ref.clone(),
            manifest_digest: source.manifest_digest,
            repository_scope: source.repository_scope,
            image_format: source.format.to_string(),
            pulled_manifest_digest: pulled.as_ref().map(|(_, digest)| digest.clone()),
        };
        // Most resolutions at the registry find the record they would write.
        if matches!(self.cache.lookup_image_reference(candidate).await, Ok(Some(known)) if known == record)
        {
            return;
        }
        if let Err(error) = self.cache.record_image_reference(&record).await {
            warn!(
                image = %candidate,
                error = %format_args!("{error:#}"),
                "failed to record the resolved image reference"
            );
        }
    }

    /// Resolve a successfully-fetched manifest into a block image, with the
    /// key of its source image in the image cache. Failures here are fatal:
    /// the manifest already proved the registry has the image.
    async fn resolve_fetched_manifest(
        &self,
        image_ref: &str,
        arch: &str,
        fetched: oci_image::FetchedManifest,
        registry_config: Option<&std::path::Path>,
    ) -> ImageResult<(ResolvedBlockImage, CachedSourceImage)> {
        let source_image_ref = fetched.selected_image_ref.clone();
        // Config metadata comes from the source image even when layer
        // resolution is redirected to an overlaybd referrer below.
        let source_config_digest = fetched.config_digest().to_string();
        let mut overlaybd_image_ref = source_image_ref.clone();
        let fetched = if should_try_overlaybd_referrers(
            &source_image_ref,
            &self.try_referrers_overlaybd_prefixes,
        ) && fetched.format() != ImageFormat::OverlaybdNative
        {
            match try_resolve_overlaybd_referrer(
                &self.regctl_binary,
                &source_image_ref,
                arch,
                registry_config,
            )
            .await
            {
                Ok(Some((referrer, artifact_type))) => {
                    overlaybd_image_ref = referrer.selected_image_ref.clone();
                    info!(
                        image = %image_ref,
                        subject = %source_image_ref,
                        overlaybd_referrer = %overlaybd_image_ref,
                        artifact_type,
                        "using overlaybd-native OCI referrer instead of source image"
                    );
                    referrer
                }
                Ok(None) => {
                    trace!(
                        image = %image_ref,
                        subject = %source_image_ref,
                        artifact_types = ?OVERLAYBD_REFERRER_ARTIFACT_TYPES,
                        "no overlaybd-native OCI referrer found; continuing with source image"
                    );
                    fetched
                }
                Err(err) => {
                    warn!(
                        image = %image_ref,
                        subject = %source_image_ref,
                        error = %err,
                        "failed to use overlaybd OCI referrer; continuing with source image"
                    );
                    fetched
                }
            }
        } else {
            fetched
        };
        validate_registry_auth_for_format(fetched.format(), registry_config.is_some())?;
        if fetched.format() == ImageFormat::StandardOci && !self.convert_standard_oci {
            return Err(ImageError::InvalidReference {
                reason: format!(
                    "image '{image_ref}' is standard OCI, but AgentENV standard OCI to overlaybd conversion is disabled by image.resolver.convert_standard_oci=false; publish an overlaybd-native image or enable conversion"
                ),
            });
        }
        let manifest_digest = fetched.manifest_digest.clone();
        let repository_scope = fetched.repository_scope.clone();
        let scope = repository_scope.as_deref();
        let cached_source = CachedSourceImage {
            manifest_digest: manifest_digest.clone(),
            repository_scope: repository_scope.clone(),
            format: fetched.format(),
        };

        if let Some((image_config_path, metadata)) = self
            .cache
            .lookup_image_config(&manifest_digest, scope)
            .await?
        {
            if metadata.layers.is_some() {
                metrics::counter!(
                    "agentenv_image_resolve_cache_total",
                    "result" => "hit",
                    "image_format" => fetched.format().to_string(),
                    "registry" => registry_label(&source_image_ref),
                )
                .increment(1);
                return Ok((
                    resolved_from_cached_config(&source_image_ref, image_config_path, metadata),
                    cached_source,
                ));
            }
        }
        metrics::counter!(
            "agentenv_image_resolve_cache_total",
            "result" => "miss",
            "image_format" => fetched.format().to_string(),
            "registry" => registry_label(&source_image_ref),
        )
        .increment(1);

        let mut conversion = self
            .cache
            .begin_image_conversion(&manifest_digest, scope)
            .await?;

        let disk = super::oci_image::detect_disk(&self.regctl_binary, &fetched, registry_config)
            .await
            .map_err(|e| e.context(format!("inspect image '{source_image_ref}'")))?;
        let converted_disk = if let Some(disk) = disk {
            // Disk images carry no container config to run.
            let mut metric = MetricGuard::stage(IMAGE_RESOLVE_STAGE_DURATION, "disk_convert");
            let resolved = super::oci_image::convert_disk(
                &overlaybd_image_ref,
                disk,
                oci_image::OverlaybdConversionEnv {
                    install_root: &self.overlaybd_install_root,
                    global_config: &self.overlaybd_convert_global_config,
                    converter_id: &self.overlaybd_oci_converter_id,
                    regctl_binary: &self.regctl_binary,
                    registry_config,
                },
                &mut conversion,
            )
            .await
            .map_err(|e| e.context(format!("convert disk image '{image_ref}' to overlaybd")));
            metric.finish(&resolved);
            resolved?
        } else {
            None
        };
        let (resolved, mut image_config_metadata) = if let Some(resolved) = converted_disk {
            (resolved, ImageResolutionMetadata::default())
        } else {
            let mut metric = MetricGuard::stage(IMAGE_RESOLVE_STAGE_DURATION, "config_fetch");
            let image_config_metadata = oci_image::fetch_oci_image_config_metadata(
                &self.regctl_binary,
                &source_image_ref,
                &source_config_digest,
                registry_config,
            )
            .await
            .map_err(|e| e.context(format!("fetch image metadata for '{source_image_ref}'")));
            metric.finish(&image_config_metadata);
            let image_config_metadata = image_config_metadata?;

            let mut metric = MetricGuard::stage(IMAGE_RESOLVE_STAGE_DURATION, "layer_convert");
            let resolved = oci_image::convert_fetched_oci_image_to_overlaybd(
                &overlaybd_image_ref,
                fetched,
                oci_image::OverlaybdConversionEnv {
                    install_root: &self.overlaybd_install_root,
                    global_config: &self.overlaybd_convert_global_config,
                    converter_id: &self.overlaybd_oci_converter_id,
                    regctl_binary: &self.regctl_binary,
                    registry_config,
                },
                &mut conversion,
                arch,
            )
            .await
            .map_err(|e| e.context(format!("resolve image '{image_ref}' to overlaybd")));
            metric.finish(&resolved);
            (resolved?, image_config_metadata)
        };
        let layers = resolved_layer_chain(&resolved);
        let overlaybd_config = overlaybd_image_config_json(&resolved, &layers);
        image_config_metadata.layers = Some(layers);
        let image_config_path = conversion
            .publish(&overlaybd_config, image_config_metadata.clone())
            .await?;

        info!(
            image = %image_ref,
            source_image = %source_image_ref,
            resolved_image = %overlaybd_image_ref,
            manifest_digest = %manifest_digest,
            repository_scope = ?scope,
            config = %image_config_path.display(),
            "image resolved to overlaybd config"
        );

        Ok((
            resolved_from_cached_config(
                &source_image_ref,
                image_config_path,
                image_config_metadata,
            ),
            cached_source,
        ))
    }
}

/// The key of a source image in the image cache, and the format of the
/// manifest that the key names.
struct CachedSourceImage {
    manifest_digest: String,
    repository_scope: Option<String>,
    format: ImageFormat,
}

/// Validate the final selected format, including any OverlayBD referrer,
/// before accessing the image cache or fetching config/layer blobs.
fn validate_registry_auth_for_format(
    format: ImageFormat,
    has_registry_auth: bool,
) -> ImageResult<()> {
    if format == ImageFormat::OverlaybdNative && has_registry_auth {
        return Err(ImageError::UnsupportedImage {
            reason: "fromImageRegistry is not supported for OverlayBD images (including OverlayBD referrers); use a standard OCI image or omit fromImageRegistry and configure server-side registry credentials".into(),
        });
    }
    Ok(())
}

pub(super) fn resolved_from_cached_config(
    source_image_ref: &str,
    image_config_path: PathBuf,
    metadata: ImageResolutionMetadata,
) -> ResolvedBlockImage {
    ResolvedBlockImage {
        image_ref: source_image_ref.to_string(),
        overlaybd_config_path: image_config_path,
        layers: metadata.layers.expect("resolved image layer chain"),
        base_context: metadata.base_context,
        raw_config: metadata.raw_config,
    }
}

fn should_try_overlaybd_referrers(image_ref: &str, prefixes: &[String]) -> bool {
    prefixes.iter().any(|prefix| image_ref.starts_with(prefix))
}

async fn try_resolve_overlaybd_referrer(
    regctl_binary: &std::path::Path,
    subject_ref: &str,
    arch: &str,
    registry_config: Option<&std::path::Path>,
) -> Result<Option<(oci_image::FetchedManifest, &'static str)>> {
    let Some((referrer_digest, artifact_type)) =
        discover_overlaybd_referrer(regctl_binary, subject_ref, registry_config).await?
    else {
        return Ok(None);
    };
    let referrer_ref = oci_image::image_ref_with_digest(subject_ref, &referrer_digest)
        .with_context(|| format!("build overlaybd referrer reference for {subject_ref}"))?;
    let referrer =
        oci_image::fetch_oci_manifest(regctl_binary, &referrer_ref, arch, registry_config)
            .await
            .with_context(|| format!("fetch overlaybd referrer manifest for {referrer_ref}"))?;
    if referrer.format() != ImageFormat::OverlaybdNative {
        bail!(
            "OCI referrer {referrer_ref} advertised artifactType {artifact_type} but its manifest is not overlaybd-native"
        );
    }
    Ok(Some((referrer, artifact_type)))
}

async fn discover_overlaybd_referrer(
    regctl_binary: &std::path::Path,
    subject_ref: &str,
    registry_config: Option<&std::path::Path>,
) -> Result<Option<(String, &'static str)>> {
    oci_image::ensure_regctl_binary(regctl_binary)
        .context("regctl is required to query OCI referrers")?;

    // The referrers index is fetched unfiltered and matched locally against
    // OVERLAYBD_REFERRER_ARTIFACT_TYPES: `regctl artifact list` takes a single
    // `--filter-artifact-type`, which cannot express "any of these types" in
    // one call.
    let output = oci_image::regctl_command(regctl_binary, registry_config)
        .arg("artifact")
        .arg("list")
        .arg("--format")
        .arg("body")
        .arg(subject_ref)
        .output()
        .await
        .context("spawn regctl artifact list")?;

    if !output.status.success() {
        bail!(
            "regctl artifact list failed for {subject_ref}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }

    let body = String::from_utf8(output.stdout).context("regctl output is not UTF-8")?;
    parse_overlaybd_referrer(&body)
        .with_context(|| format!("parse regctl referrers response for {subject_ref}"))
}

fn parse_overlaybd_referrer(body: &str) -> Result<Option<(String, &'static str)>> {
    let index: ReferrersIndex = serde_json::from_str(body).context("parse referrers index JSON")?;
    for &artifact_type in OVERLAYBD_REFERRER_ARTIFACT_TYPES {
        let mut matches = index
            .manifests
            .iter()
            .filter(|descriptor| descriptor.artifact_type.as_deref() == Some(artifact_type));
        let Some(selected) = matches.next() else {
            continue;
        };
        let candidates = matches.count() + 1;
        if candidates > 1 {
            warn!(
                artifact_type,
                selected_digest = %selected.digest,
                candidates,
                "multiple overlaybd-native OCI referrers found; using first"
            );
        }
        return Ok(Some((selected.digest.clone(), artifact_type)));
    }
    Ok(None)
}

#[derive(Debug, Deserialize)]
struct ReferrersIndex {
    #[serde(default)]
    manifests: Vec<ReferrerDescriptor>,
}

#[derive(Debug, Deserialize)]
struct ReferrerDescriptor {
    digest: String,
    #[serde(rename = "artifactType", default)]
    artifact_type: Option<String>,
}

pub(super) fn detect_arch() -> Result<String> {
    match std::env::consts::ARCH {
        "x86_64" => Ok("x86_64".into()),
        "aarch64" => Ok("aarch64".into()),
        other => bail!("unsupported architecture: {other}"),
    }
}

/// Registry-host label for resolve metrics. Falls back to `"unknown"` when the
/// reference has no recognizable host segment, keeping cardinality bounded.
fn registry_label(image_ref: &str) -> String {
    registry_host_of(image_ref).unwrap_or("unknown").to_string()
}

fn resolved_layer_chain(resolved: &ResolvedImage) -> LayerChain {
    let layers: Vec<LayerSource> = match resolved {
        ResolvedImage::Local(files) => files.iter().cloned().map(LayerSource::File).collect(),
        ResolvedImage::Remote {
            repo_blob_url,
            layers,
        } => layers
            .iter()
            .map(|layer| LayerSource::Referenced {
                reference: LayerRef::External(crate::layer::ExternalLayer {
                    digest: layer.digest.clone(),
                    size: layer.size,
                    repo_blob_url: repo_blob_url.clone(),
                }),
                local_file: None,
            })
            .collect(),
    };
    LayerChain::from(layers)
}

fn overlaybd_image_config_json(resolved: &ResolvedImage, layers: &LayerChain) -> Value {
    let mut config = layers.to_runtime_config();
    if let ResolvedImage::Remote { layers, .. } = resolved {
        for (lower, layer) in config.lowers.iter_mut().zip(layers) {
            lower.dir = layer.dir.display().to_string();
        }
    }
    serde_json::to_value(config).expect("serialize image config")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cfg::{ImageConfig, ImageResolverConfig};
    use crate::image::cache::ImageCacheService;
    use agentenv_domain::DEFAULT_TEAM_ID;
    use serde_json::json;
    use tempfile::TempDir;

    fn test_resolver_with_search(temp: &TempDir, search_registries: Vec<&str>) -> ImageResolver {
        let mut config = AppConfig {
            image: ImageConfig {
                resolver: ImageResolverConfig {
                    search_registries: search_registries
                        .into_iter()
                        .map(ToString::to_string)
                        .collect(),
                    ..ImageResolverConfig::default()
                },
                ..ImageConfig::default()
            },
            ..AppConfig::default()
        };
        ImageConfig::normalize(&mut config.image, temp.path(), temp.path());
        ImageResolver::new(&config)
    }

    #[tokio::test]
    async fn registry_auth_rejects_ambiguous_search_before_access() {
        let temp = tempfile::tempdir().unwrap();
        let resolver = test_resolver_with_search(&temp, vec!["one.example", "two.example"]);
        let auth = RegistryAuth::General {
            username: "reader".into(),
            password: "secret".into(),
        };
        let error = resolver
            .resolve_with_registry_auth(DEFAULT_TEAM_ID, "team/base", Some(&auth))
            .await
            .unwrap_err();
        assert!(error.is_user_error());
        assert!(error.to_string().contains("unambiguous"));
    }

    #[test]
    fn registry_auth_validates_selected_image_format() {
        for (format, has_auth, rejected) in [
            (ImageFormat::StandardOci, false, false),
            (ImageFormat::StandardOci, true, false),
            (ImageFormat::OverlaybdNative, false, false),
            (ImageFormat::OverlaybdNative, true, true),
        ] {
            let result = validate_registry_auth_for_format(format, has_auth);
            if rejected {
                assert!(matches!(result, Err(ImageError::UnsupportedImage { .. })));
                assert!(result.unwrap_err().is_user_error());
            } else {
                result.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn registry_auth_rejects_published_images_before_repository_access() {
        let temp = tempfile::tempdir().unwrap();
        // No repository is configured: rejection must precede tag/digest lookup.
        let resolver = test_resolver_with_search(&temp, vec!["registry.example"]);
        let auth = RegistryAuth::General {
            username: "reader".into(),
            password: "secret".into(),
        };
        let digest = crate::digest::sha256_digest(b"published image");
        for reference in [" aenv/web:v1 ", digest.as_str()] {
            let error = resolver
                .resolve_with_registry_auth(DEFAULT_TEAM_ID, reference, Some(&auth))
                .await
                .unwrap_err();
            assert!(matches!(error, ImageError::InvalidReference { .. }));
            assert!(error
                .to_string()
                .contains("fromImageRegistry cannot be used with AgentENV published images"));
        }
    }

    #[test]
    fn image_config_normalize_resolver_fields() {
        let temp = tempfile::tempdir().expect("tempdir");
        let mut config = ImageConfig {
            resolver: ImageResolverConfig {
                default_image: " ghcr.io/example/base:latest ".to_string(),
                search_registries: vec![
                    " registry.internal:5000/team/ ".to_string(),
                    "ghcr.io".to_string(),
                ],
                try_referrers_overlaybd_prefixes: vec![
                    " registry.example.com/team/ ".to_string(),
                    "".to_string(),
                    "registry.example.com/".to_string(),
                ],
                ..ImageResolverConfig::default()
            },
            ..ImageConfig::default()
        };
        ImageConfig::normalize(&mut config, temp.path(), temp.path());

        assert_eq!(config.resolver.default_image, "ghcr.io/example/base:latest");
        assert_eq!(
            config.resolver.search_registries,
            vec![
                "registry.internal:5000/team".to_string(),
                "ghcr.io".to_string()
            ]
        );
        assert_eq!(
            config.resolver.try_referrers_overlaybd_prefixes,
            vec![
                "registry.example.com/team/".to_string(),
                "registry.example.com/".to_string()
            ]
        );
    }

    #[test]
    fn image_config_normalize_allowed_registries_distinguishes_unset_and_empty() {
        let temp = tempfile::tempdir().expect("tempdir");

        // Unset key => None (no restriction).
        let mut unset = ImageConfig::default();
        ImageConfig::normalize(&mut unset, temp.path(), temp.path());
        assert_eq!(unset.resolver.allowed_registries, None);

        // Explicit empty list => Some([]) (deny all), distinct from None.
        let mut empty = ImageConfig {
            resolver: ImageResolverConfig {
                allowed_registries: Some(vec![]),
                ..ImageResolverConfig::default()
            },
            ..ImageConfig::default()
        };
        ImageConfig::normalize(&mut empty, temp.path(), temp.path());
        assert_eq!(empty.resolver.allowed_registries, Some(vec![]));

        // Non-empty list is trimmed, trailing slashes stripped, empties dropped.
        let mut set = ImageConfig {
            resolver: ImageResolverConfig {
                allowed_registries: Some(vec![
                    " registry.example.com/ ".to_string(),
                    "".to_string(),
                    "   ".to_string(),
                    "ghcr.io".to_string(),
                ]),
                ..ImageResolverConfig::default()
            },
            ..ImageConfig::default()
        };
        ImageConfig::normalize(&mut set, temp.path(), temp.path());
        assert_eq!(
            set.resolver.allowed_registries,
            Some(vec![
                "registry.example.com".to_string(),
                "ghcr.io".to_string()
            ])
        );
    }

    #[test]
    fn image_config_normalize_blank_default_image_to_schema_default() {
        let temp = tempfile::tempdir().expect("tempdir");
        let mut config = ImageConfig {
            resolver: ImageResolverConfig {
                default_image: "   ".to_string(),
                ..ImageResolverConfig::default()
            },
            ..ImageConfig::default()
        };
        ImageConfig::normalize(&mut config, temp.path(), temp.path());

        assert_eq!(
            config.resolver.default_image,
            ImageResolverConfig::default().default_image
        );
    }

    #[test]
    fn resolver_uses_normalized_config_fields() {
        let temp = tempfile::tempdir().expect("tempdir");
        let mut config = AppConfig {
            image: ImageConfig {
                resolver: ImageResolverConfig {
                    default_image: " ghcr.io/example/base:latest ".to_string(),
                    ..ImageResolverConfig::default()
                },
                ..ImageConfig::default()
            },
            ..AppConfig::default()
        };
        ImageConfig::normalize(&mut config.image, temp.path(), temp.path());
        let resolver = ImageResolver::new(&config);

        assert_eq!(resolver.default_image(), "ghcr.io/example/base:latest");
    }

    #[test]
    fn should_try_overlaybd_referrers_matches_domain_or_namespace_prefixes() {
        let prefixes = vec![
            "registry.example.com/team/".to_string(),
            "other.example.com/".to_string(),
        ];

        assert!(should_try_overlaybd_referrers(
            "registry.example.com/team/app:tag",
            &prefixes
        ));
        assert!(should_try_overlaybd_referrers(
            "registry.example.com/team/app@sha256:abc",
            &prefixes
        ));
        assert!(should_try_overlaybd_referrers(
            "other.example.com/app:tag",
            &prefixes
        ));
        assert!(!should_try_overlaybd_referrers(
            "registry.example.com/team2/app:tag",
            &prefixes
        ));
    }

    #[test]
    fn parse_overlaybd_referrer_picks_matching_artifact() {
        let body = json!({
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.index.v1+json",
            "manifests": [
                {
                    "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "digest": "sha256:other",
                    "size": 10,
                    "artifactType": "application/vnd.example.other"
                },
                {
                    "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "digest": "sha256:overlaybd",
                    "size": 20,
                    "artifactType": "application/vnd.containerd.overlaybd.native.v1+json"
                }
            ]
        });

        assert_eq!(
            parse_overlaybd_referrer(&body.to_string())
                .expect("parse")
                .map(|(digest, _)| digest),
            Some("sha256:overlaybd".to_string())
        );
    }

    #[test]
    fn parse_overlaybd_referrer_keeps_first_matching_artifact() {
        let body = json!({
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.index.v1+json",
            "manifests": [
                {
                    "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "digest": "sha256:first",
                    "size": 10,
                    "artifactType": "application/vnd.containerd.overlaybd.native.v1+json"
                },
                {
                    "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "digest": "sha256:second",
                    "size": 20,
                    "artifactType": "application/vnd.containerd.overlaybd.native.v1+json"
                }
            ]
        });

        assert_eq!(
            parse_overlaybd_referrer(&body.to_string())
                .expect("parse")
                .map(|(digest, _)| digest),
            Some("sha256:first".to_string())
        );
    }

    #[test]
    fn parse_overlaybd_referrer_returns_none_without_match() {
        let body = json!({
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.index.v1+json",
            "manifests": []
        });

        assert_eq!(
            parse_overlaybd_referrer(&body.to_string()).expect("parse"),
            None
        );
    }

    #[test]
    fn parse_overlaybd_referrer_accepts_acr_artifact_streaming() {
        // Shape emitted by `az acr artifact-streaming create`, annotations
        // included. Only the artifactType differs from
        // accelerated-container-image: the referrer it points at is an ordinary
        // overlaybd-native manifest whose layers carry a tar mediaType plus a
        // blob-digest annotation equal to the layer's own digest.
        let body = json!({
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.index.v1+json",
            "manifests": [
                {
                    "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "digest": "sha256:0a21030948e9223e054ab830dd82b0ad85f921df34f11c5bf769bb0ed636d72a",
                    "size": 1234,
                    "artifactType": "application/vnd.azure.artifact.streaming.v1",
                    "annotations": {
                        "streaming.format": "overlaybd",
                        "streaming.version": "v1",
                        "streaming.platform.os": "linux",
                        "streaming.platform.arch": "amd64"
                    }
                }
            ]
        });

        assert_eq!(
            parse_overlaybd_referrer(&body.to_string()).expect("parse"),
            Some((
                "sha256:0a21030948e9223e054ab830dd82b0ad85f921df34f11c5bf769bb0ed636d72a"
                    .to_string(),
                "application/vnd.azure.artifact.streaming.v1"
            ))
        );
    }

    #[test]
    fn parse_overlaybd_referrer_selects_first_of_acr_per_platform_referrers() {
        // Captured from `regctl artifact list --format body` against a real ACR
        // registry, using a multi-arch *tag* as the subject, with the generic
        // `org.opencontainers.image.*` annotations elided for readability.
        //
        // ACR attaches one streaming referrer per platform, all sharing the same
        // artifactType, so an index subject yields several matches. The resolver
        // never passes an index: `resolve_fetched_manifest` hands
        // `FetchedManifest::selected_image_ref` to discovery, which is already
        // pinned to the platform-resolved manifest digest, and such a subject
        // carries exactly one referrer. This multi-match shape is therefore a
        // defensive lock on first-match selection rather than the common path.
        let body = json!({
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.index.v1+json",
            "manifests": [
                {
                    "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "digest": "sha256:1bdbcce5b02202d0c4c204da05e6ffbb8605bb178f441ff2990b9924c046a69f",
                    "size": 2817,
                    "artifactType": "application/vnd.azure.artifact.streaming.v1",
                    "annotations": {
                        "streaming.format": "overlaybd",
                        "streaming.version": "v1",
                        "streaming.platform.os": "linux",
                        "streaming.platform.arch": "amd64"
                    }
                },
                {
                    "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "digest": "sha256:3a5ae9547e3ed4d44f435db3ca286f9655e9fcb43ba36b0f5a6cf7da409ce0b8",
                    "size": 2819,
                    "artifactType": "application/vnd.azure.artifact.streaming.v1",
                    "annotations": {
                        "streaming.format": "overlaybd",
                        "streaming.version": "v1",
                        "streaming.platform.os": "linux",
                        "streaming.platform.arch": "arm64"
                    }
                }
            ]
        });

        assert_eq!(
            parse_overlaybd_referrer(&body.to_string()).expect("parse"),
            Some((
                "sha256:1bdbcce5b02202d0c4c204da05e6ffbb8605bb178f441ff2990b9924c046a69f"
                    .to_string(),
                "application/vnd.azure.artifact.streaming.v1"
            ))
        );
    }

    #[test]
    fn parse_overlaybd_referrer_prefers_containerd_native_over_acr_streaming() {
        let body = json!({
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.index.v1+json",
            "manifests": [
                {
                    "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "digest": "sha256:acr",
                    "size": 10,
                    "artifactType": "application/vnd.azure.artifact.streaming.v1"
                },
                {
                    "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "digest": "sha256:native",
                    "size": 20,
                    "artifactType": "application/vnd.containerd.overlaybd.native.v1+json"
                }
            ]
        });

        assert_eq!(
            parse_overlaybd_referrer(&body.to_string()).expect("parse"),
            Some((
                "sha256:native".to_string(),
                "application/vnd.containerd.overlaybd.native.v1+json"
            ))
        );
    }

    #[test]
    fn parse_overlaybd_referrer_ignores_unrelated_artifact_types() {
        // Turbo-OCI in particular must never be selected: AgentENV's overlaybd
        // runtime does not implement the turbo read path.
        let body = json!({
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.index.v1+json",
            "manifests": [
                {
                    "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "digest": "sha256:sbom",
                    "size": 10,
                    "artifactType": "application/spdx+json"
                },
                {
                    "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "digest": "sha256:turbo",
                    "size": 20,
                    "artifactType": "application/vnd.containerd.overlaybd.turbo.v1+json"
                }
            ]
        });

        assert_eq!(
            parse_overlaybd_referrer(&body.to_string()).expect("parse"),
            None
        );
    }

    #[test]
    fn overlaybd_referrer_artifact_types_match_published_wire_values() {
        // These are registry wire values, not internal identifiers: they must
        // match byte-for-byte what accelerated-container-image and ACR publish.
        // Asserting the literals here means a typo in the constants fails with
        // a readable diff instead of only surfacing as a missed referrer.
        assert_eq!(
            OVERLAYBD_NATIVE_ARTIFACT_TYPE,
            "application/vnd.containerd.overlaybd.native.v1+json"
        );
        assert_eq!(
            ACR_ARTIFACT_STREAMING_ARTIFACT_TYPE,
            "application/vnd.azure.artifact.streaming.v1"
        );
        // Preference order is part of the contract: an image carrying both
        // referrers must resolve to the accelerated-container-image one.
        assert_eq!(
            OVERLAYBD_REFERRER_ARTIFACT_TYPES.to_vec(),
            vec![
                "application/vnd.containerd.overlaybd.native.v1+json",
                "application/vnd.azure.artifact.streaming.v1",
            ]
        );
    }

    /// Install a fake `regctl` that records its argv (one entry per line) into
    /// `<dir>/argv`, replays `stdout`/`stderr`, and exits with `exit_code`.
    ///
    /// This covers the half of discovery that fixture-only tests cannot: the
    /// argv actually handed to `regctl`.
    #[cfg(unix)]
    fn fake_regctl(
        dir: &std::path::Path,
        stdout: &str,
        stderr: &str,
        exit_code: i32,
    ) -> std::path::PathBuf {
        let stdout_path = dir.join("stdout");
        let stderr_path = dir.join("stderr");
        std::fs::write(&stdout_path, stdout).expect("write stdout fixture");
        std::fs::write(&stderr_path, stderr).expect("write stderr fixture");

        // The script locates its fixtures relative to `$0` rather than
        // embedding absolute paths, so a TMPDIR containing shell
        // metacharacters cannot break or inject into the generated script.
        let script = format!(
            "#!/bin/sh\ndir=\"$(cd \"$(dirname \"$0\")\" && pwd)\"\nprintf '%s\\n' \"$@\" > \"$dir/argv\"\ncat \"$dir/stdout\"\ncat \"$dir/stderr\" >&2\nexit {exit_code}\n",
        );

        crate::image::test_support::install_fake_regctl(dir, &script)
    }

    #[cfg(unix)]
    fn recorded_argv(dir: &std::path::Path) -> Vec<String> {
        std::fs::read_to_string(dir.join("argv"))
            .expect("fake regctl did not run")
            .lines()
            .map(ToString::to_string)
            .collect()
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn discover_overlaybd_referrer_lists_referrers_unfiltered_and_finds_acr_streaming() {
        let temp = TempDir::new().expect("tempdir");
        let subject = "demo.azurecr.io/python:3.11-slim";
        // Literal referrers index as returned by ACR for an image processed by
        // `az acr artifact-streaming create`.
        let body = json!({
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.index.v1+json",
            "manifests": [
                {
                    "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "digest": "sha256:0a21030948e9223e054ab830dd82b0ad85f921df34f11c5bf769bb0ed636d72a",
                    "size": 1234,
                    "artifactType": "application/vnd.azure.artifact.streaming.v1",
                    "annotations": {
                        "streaming.format": "overlaybd",
                        "streaming.version": "v1",
                        "streaming.platform.os": "linux",
                        "streaming.platform.arch": "amd64"
                    }
                }
            ]
        });
        let regctl = fake_regctl(temp.path(), &body.to_string(), "", 0);

        let discovered = discover_overlaybd_referrer(&regctl, subject, None)
            .await
            .expect("discover referrer");

        assert_eq!(
            discovered,
            Some((
                "sha256:0a21030948e9223e054ab830dd82b0ad85f921df34f11c5bf769bb0ed636d72a"
                    .to_string(),
                "application/vnd.azure.artifact.streaming.v1"
            ))
        );

        let argv = recorded_argv(temp.path());
        // The listing must stay unfiltered. `regctl artifact list` accepts only
        // one `--filter-artifact-type`, so reintroducing it would pin discovery
        // to a single artifactType and silently drop ACR referrers while every
        // parse-level test stayed green.
        assert!(
            !argv.iter().any(|arg| arg == "--filter-artifact-type"),
            "referrers must be listed unfiltered and matched locally, got argv: {argv:?}"
        );
        assert_eq!(
            argv,
            vec!["artifact", "list", "--format", "body", subject],
            "unexpected regctl invocation"
        );
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn discover_overlaybd_referrer_surfaces_regctl_failure() {
        let temp = TempDir::new().expect("tempdir");
        let regctl = fake_regctl(
            temp.path(),
            "",
            "unauthorized: authentication required\n",
            1,
        );

        let error = discover_overlaybd_referrer(&regctl, "demo.azurecr.io/python:3.11-slim", None)
            .await
            .expect_err("regctl failure must not be reported as 'no referrer'");

        // A registry error has to fail loudly: swallowing it into `Ok(None)`
        // would silently downgrade to a local pull-and-convert.
        let rendered = format!("{error:#}");
        assert!(
            rendered.contains("regctl artifact list failed"),
            "unexpected error: {rendered}"
        );
        assert!(
            rendered.contains("unauthorized: authentication required"),
            "regctl stderr must be preserved: {rendered}"
        );
    }

    #[tokio::test]
    async fn resolve_rejects_empty_configured_search_list_for_shortnames() {
        let temp = TempDir::new().expect("tempdir");
        let resolver = test_resolver_with_search(&temp, vec![]);

        let err = resolver
            .resolve(DEFAULT_TEAM_ID, "ubuntu")
            .await
            .expect_err("empty search list should fail");

        assert!(matches!(err, ImageError::InvalidReference { .. }));
        assert!(err.is_user_error());
        assert!(err.to_string().contains("search registry list"));
    }

    #[test]
    fn image_resolve_error_classifies_user_vs_server_errors() {
        // InvalidReference is covered by the resolve() test above; here we check
        // the NotFound (user) vs Other (server) classification.
        assert!(ImageError::NotFound {
            reason: "missing".to_string(),
        }
        .is_user_error());
        assert!(
            !ImageError::Other(anyhow!("network down")).is_user_error(),
            "Other should be a server error"
        );
    }

    #[test]
    fn overlaybd_image_config_json_preserves_local_layer_descriptor() {
        let temp = TempDir::new().expect("tempdir");
        let layer_path = temp.path().join("layer.commit");
        let uuid = uuid::Uuid::new_v4();
        let resolved = ResolvedImage::Local(vec![overlaybd::layer::LayerFile::dense(
            layer_path.clone(),
            uuid,
            Some(overlaybd::LayerDescriptor {
                digest: "sha256:commit".to_string(),
                size: 123,
            }),
        )]);

        let config = overlaybd_image_config_json(&resolved, &resolved_layer_chain(&resolved));
        let expected_file = layer_path.display().to_string();
        assert_eq!(
            config["lowers"][0]["file"].as_str(),
            Some(expected_file.as_str())
        );
        assert_eq!(
            config["lowers"][0]["digest"].as_str(),
            Some("sha256:commit")
        );
        assert_eq!(config["lowers"][0]["size"].as_u64(), Some(123));
        assert_eq!(config["lowers"][0]["uuid"], uuid.to_string());
    }

    #[test]
    fn overlaybd_image_config_json_emits_remote_layer_dir() {
        let temp = TempDir::new().expect("tempdir");
        let layer_dir = temp.path().join("commits/sha256-abc");
        let resolved = ResolvedImage::Remote {
            repo_blob_url: "https://registry.example/v2/repo/blobs".to_string(),
            layers: vec![crate::image::oci_image::RemoteLayer {
                digest: "sha256:abc".to_string(),
                size: 123,
                dir: layer_dir.clone(),
            }],
        };

        let config = overlaybd_image_config_json(&resolved, &resolved_layer_chain(&resolved));
        let expected_layer_dir = layer_dir.display().to_string();
        assert_eq!(
            config["lowers"][0]["dir"].as_str(),
            Some(expected_layer_dir.as_str())
        );
        assert!(config["lowers"][0].get("cacheFile").is_none());
    }

    fn local_resolver(temp: &TempDir) -> (ImageResolver, Arc<ImageCacheService>) {
        let mut config = AppConfig::default();
        ImageConfig::normalize(&mut config.image, temp.path(), temp.path());
        let cache = ImageCacheService::shared_from_app_config(&config);
        (ImageResolver::new(&config), cache)
    }

    #[tokio::test]
    async fn published_image_survives_source_removal_and_resolves_on_another_node() -> Result<()> {
        use crate::image::test_support::write_built_image;
        use crate::metadata::test_meta;
        use crate::repository::backends::PosixFsRepository;
        let shared = TempDir::new()?;
        let source = TempDir::new()?;
        let node_a = TempDir::new()?;
        let node_b = TempDir::new()?;
        let repository: Arc<dyn crate::repository::Repository> =
            Arc::new(PosixFsRepository::new(shared.path().join("repository")));
        let (_server, meta) = test_meta(shared.path()).await;
        let (publisher, _) = local_resolver(&node_a);
        let publisher = publisher.with_repository(repository.clone(), meta.clone());
        let raw = json!({"Env": ["A=B"], "Entrypoint": ["/app"], "Cmd": ["serve"], "Healthcheck": {"Test": ["CMD", "true"]}});
        let built = ResolvedBlockImage {
            layers: Default::default(),

            image_ref: crate::digest::sha256_digest(b"original OCI manifest"),
            overlaybd_config_path: write_built_image(source.path()).await?,
            base_context: agentenv_domain::CommandContext::default(),
            raw_config: Some(raw.clone()),
        };
        let digest = publisher
            .publish_image_with_tags(DEFAULT_TEAM_ID, &built, &[])
            .await?;
        assert_ne!(digest, built.image_ref);
        assert_eq!(
            publisher
                .publish_image_with_tags(DEFAULT_TEAM_ID, &built, &[])
                .await?,
            digest
        );
        let mut changed = built.clone();
        changed.raw_config = Some(json!({"Cmd": ["different"]}));
        assert_ne!(
            publisher
                .publish_image_with_tags(DEFAULT_TEAM_ID, &changed, &[])
                .await?,
            digest
        );
        drop(source);
        drop(node_a);
        let (reader, _) = local_resolver(&node_b);
        let reader = reader.with_repository(repository, meta.clone());
        let resolved = reader.resolve(DEFAULT_TEAM_ID, &digest).await?;
        assert_eq!(resolved.image_ref, digest);
        assert_eq!(resolved.raw_config, Some(raw));
        assert_eq!(
            resolved.base_context.env_vars.get("A").map(String::as_str),
            Some("B")
        );
        let config: Value =
            serde_json::from_slice(&tokio::fs::read(&resolved.overlaybd_config_path).await?)?;
        assert!(config["lowers"]
            .as_array()
            .unwrap()
            .iter()
            .all(|layer| { std::path::Path::new(layer["file"].as_str().unwrap()).is_file() }));
        tokio::fs::remove_file(&resolved.overlaybd_config_path).await?;
        assert!(reader
            .resolve(DEFAULT_TEAM_ID, &digest)
            .await?
            .overlaybd_config_path
            .is_file());
        assert!(matches!(
            reader
                .resolve(agentenv_domain::TeamId::new(i64::MAX)?, &digest)
                .await,
            Err(ImageError::NotFound { .. })
        ));
        let unknown = crate::digest::sha256_digest(b"unknown");
        assert!(matches!(
            reader.resolve(DEFAULT_TEAM_ID, &unknown).await,
            Err(ImageError::NotFound { .. })
        ));
        assert!(matches!(
            reader.resolve(DEFAULT_TEAM_ID, "sha256:invalid").await,
            Err(ImageError::InvalidReference { .. })
        ));
        Ok(())
    }

    #[tokio::test]
    async fn image_tags_resolve_to_the_digest_they_point_to_now() -> Result<()> {
        use crate::image::test_support::write_built_image;
        use crate::metadata::test_meta;
        use crate::repository::backends::PosixFsRepository;
        let shared = TempDir::new()?;
        let node = TempDir::new()?;
        let repository: Arc<dyn crate::repository::Repository> =
            Arc::new(PosixFsRepository::new(shared.path().join("repository")));
        let (_server, meta) = test_meta(shared.path()).await;
        let (resolver, _) = local_resolver(&node);
        let mut resolver = resolver.with_repository(repository.clone(), meta.clone());
        let mut built = ResolvedBlockImage {
            layers: Default::default(),

            image_ref: crate::digest::sha256_digest(b"source manifest"),
            overlaybd_config_path: write_built_image(&shared.path().join("build")).await?,
            base_context: agentenv_domain::CommandContext::default(),
            raw_config: Some(json!({"Cmd": ["v1"]})),
        };
        let first = resolver
            .publish_image_with_tags(DEFAULT_TEAM_ID, &built, &[])
            .await?;
        built.raw_config = Some(json!({"Cmd": ["v2"]}));
        let second = resolver
            .publish_image_with_tags(DEFAULT_TEAM_ID, &built, &[])
            .await?;

        let tag = ImageTag::parse("web:v1")?;
        meta.put_image_tag(DEFAULT_TEAM_ID, tag.clone(), first.clone(), None)
            .await?;
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new()
            .set_buckets(&[1.0])?
            .build_recorder();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let resolved = resolver.resolve(DEFAULT_TEAM_ID, " aenv/web:v1 ").await?;
        // Tags belong to a team; another team's lookup does not find them.
        assert!(matches!(
            resolver
                .resolve(agentenv_domain::TeamId::new(i64::MAX)?, "aenv/web:v1")
                .await,
            Err(ImageError::NotFound { .. })
        ));
        assert_eq!(resolved.image_ref, first);
        assert_eq!(resolved.raw_config, Some(json!({"Cmd": ["v1"]})));

        // The node cache is keyed by digest, so a moved tag is never served stale.
        meta.put_image_tag(DEFAULT_TEAM_ID, tag.clone(), second.clone(), None)
            .await?;
        let resolved = resolver.resolve(DEFAULT_TEAM_ID, "aenv/web:v1").await?;
        assert_eq!(resolved.image_ref, second);
        assert_eq!(resolved.raw_config, Some(json!({"Cmd": ["v2"]})));
        // The publisher keeps the digest its tag no longer points to.
        let resolved = resolver.resolve(DEFAULT_TEAM_ID, &first).await?;
        assert_eq!(resolved.image_ref, first);
        assert_eq!(resolved.raw_config, Some(json!({"Cmd": ["v1"]})));

        assert!(matches!(
            resolver.resolve(DEFAULT_TEAM_ID, "aenv/web").await,
            Err(ImageError::NotFound { .. })
        ));
        let missing = crate::digest::sha256_digest(b"deleted");
        assert!(matches!(
            resolver.resolve(DEFAULT_TEAM_ID, &missing).await,
            Err(ImageError::NotFound { .. })
        ));
        let output = recorder.handle().render();
        for (stage, status, count) in [
            ("resolve_published_tag", "ok", 2),
            ("resolve_published_tag", "error", 2),
            ("resolve_published_digest", "ok", 1),
            ("resolve_published_digest", "error", 1),
        ] {
            let expected = format!(
                r#"{IMAGE_RESOLVE_STAGE_DURATION}_count{{stage="{stage}",status="{status}"}} {count}"#
            );
            assert!(output.lines().any(|line| line == expected), "{output}");
        }

        let gone = ImageTag::parse("web:gone")?;
        assert!(meta
            .put_image_tag(DEFAULT_TEAM_ID, gone, missing, None)
            .await
            .is_err());
        for invalid in [
            "aenv/Web:v1",
            "aenv/",
            "aenv/web:v1:extra",
            "aenv/team/web:v1",
        ] {
            assert!(matches!(
                resolver.resolve(DEFAULT_TEAM_ID, invalid).await,
                Err(ImageError::InvalidReference { .. })
            ));
        }
        // With a registry host, an `aenv` namespace still names an OCI image;
        // denying every registry proves the reference took the OCI path.
        resolver.allowed_registries = Some(Vec::new());
        assert!(matches!(
            resolver.resolve(DEFAULT_TEAM_ID, "docker.io/aenv/web:v1").await,
            Err(ImageError::InvalidReference { reason }) if reason.contains("allowed registr")
        ));
        assert!(meta
            .put_image_tag(DEFAULT_TEAM_ID, tag, "sha256:short".to_owned(), None)
            .await
            .is_err());
        Ok(())
    }

    #[tokio::test]
    async fn an_older_source_does_not_overwrite_a_newer_one() -> Result<()> {
        use crate::image::test_support::write_built_image;
        use crate::metadata::test_meta;
        use crate::repository::backends::PosixFsRepository;
        use crate::repository::{BlobBody, BlobKey, BlobLocation, RepositoryResult};

        struct SlowFirstPutRepo {
            inner: PosixFsRepository,
            first_put: std::sync::atomic::AtomicBool,
        }

        #[async_trait::async_trait]
        impl Repository for SlowFirstPutRepo {
            fn locate_blob(&self, key: &BlobKey) -> RepositoryResult<BlobLocation> {
                self.inner.locate_blob(key)
            }
            async fn has_blob(&self, key: &BlobKey) -> RepositoryResult<bool> {
                self.inner.has_blob(key).await
            }
            async fn put_blob(&self, key: &BlobKey, body: BlobBody<'_>) -> RepositoryResult<()> {
                if self
                    .first_put
                    .swap(false, std::sync::atomic::Ordering::SeqCst)
                {
                    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                }
                self.inner.put_blob(key, body).await
            }
            fn staging_dir(&self) -> Option<PathBuf> {
                self.inner.staging_dir()
            }
        }

        let shared = TempDir::new()?;
        let node = TempDir::new()?;
        let repository: Arc<dyn Repository> = Arc::new(SlowFirstPutRepo {
            inner: PosixFsRepository::new(shared.path().join("repository")),
            first_put: std::sync::atomic::AtomicBool::new(true),
        });
        let (_server, meta) = test_meta(shared.path()).await;
        let resolver = local_resolver(&node)
            .0
            .with_repository(repository.clone(), meta.clone())
            .with_pulled_image_publication();
        let tag = ImageTag::parse("docker.io/library/python:3.12")?;
        let slow = ResolvedBlockImage {
            image_ref: "docker.io/library/python@sha256:source".into(),
            overlaybd_config_path: write_built_image(&shared.path().join("slow")).await?,
            layers: Default::default(),
            base_context: agentenv_domain::CommandContext::default(),
            raw_config: Some(json!({"Cmd": ["python3"]})),
        };
        let fast = ResolvedBlockImage {
            image_ref: "docker.io/library/python@sha256:source".into(),
            overlaybd_config_path: write_built_image(&shared.path().join("fast")).await?,
            layers: Default::default(),
            base_context: agentenv_domain::CommandContext::default(),
            raw_config: Some(json!({"Cmd": ["python3.12"]})),
        };
        let first = crate::digest::sha256_digest(b"first manifest");
        let second = crate::digest::sha256_digest(b"second manifest");

        let older = resolver
            .spawn_pulled_publication(DEFAULT_TEAM_ID, tag.clone(), first, &slow)
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let newer = resolver
            .spawn_pulled_publication(DEFAULT_TEAM_ID, tag.clone(), second.clone(), &fast)
            .unwrap();
        newer.await?;
        older.await?;
        let (record, _) = meta.get_image_tag(DEFAULT_TEAM_ID, tag).await?.unwrap();
        assert_eq!(record.source_manifest_digest, Some(second));
        Ok(())
    }

    #[tokio::test]
    async fn pulled_images_are_published_once_per_source_manifest() -> Result<()> {
        use crate::image::test_support::write_built_image;
        use crate::metadata::test_meta;
        use crate::repository::backends::PosixFsRepository;
        let shared = TempDir::new()?;
        let node_a = TempDir::new()?;
        let node_b = TempDir::new()?;
        let repository: Arc<dyn Repository> =
            Arc::new(PosixFsRepository::new(shared.path().join("repository")));
        let (_server, meta) = test_meta(shared.path()).await;
        let publisher = |node: &TempDir| {
            local_resolver(node)
                .0
                .with_repository(repository.clone(), meta.clone())
                .with_pulled_image_publication()
        };
        let (resolver, other) = (publisher(&node_a), publisher(&node_b));
        let tag = ImageTag::parse("docker.io/library/python:3.12")?;
        let mut pulled = ResolvedBlockImage {
            image_ref: "docker.io/library/python@sha256:source".into(),
            overlaybd_config_path: write_built_image(&shared.path().join("pull")).await?,
            layers: Default::default(),
            base_context: agentenv_domain::CommandContext::default(),
            raw_config: Some(json!({"Cmd": ["python3"]})),
        };
        let first = crate::digest::sha256_digest(b"first manifest");
        resolver
            .spawn_pulled_publication(DEFAULT_TEAM_ID, tag.clone(), first.clone(), &pulled)
            .unwrap()
            .await?;
        let (record, _) = meta
            .get_image_tag(DEFAULT_TEAM_ID, tag.clone())
            .await?
            .unwrap();
        assert_eq!(record.source_manifest_digest, Some(first.clone()));
        let resolved = other
            .resolve(DEFAULT_TEAM_ID, "aenv/docker.io/library/python:3.12")
            .await?;
        assert_eq!(resolved.image_ref, record.image_digest);
        assert_eq!(resolved.raw_config, pulled.raw_config);

        // This node skips a source it published; another node checks the tag
        // and leaves it unchanged.
        assert!(resolver
            .spawn_pulled_publication(DEFAULT_TEAM_ID, tag.clone(), first.clone(), &pulled)
            .is_none());
        other
            .spawn_pulled_publication(DEFAULT_TEAM_ID, tag.clone(), first, &pulled)
            .unwrap()
            .await?;
        assert_eq!(
            meta.get_image_tag(DEFAULT_TEAM_ID, tag.clone())
                .await?
                .map(|(entry, _)| entry),
            Some(record.clone())
        );

        // A new upstream manifest moves the tag.
        let second = crate::digest::sha256_digest(b"second manifest");
        pulled.raw_config = Some(json!({"Cmd": ["python3.12"]}));
        resolver
            .spawn_pulled_publication(DEFAULT_TEAM_ID, tag.clone(), second.clone(), &pulled)
            .unwrap()
            .await?;
        let (moved, _) = meta
            .get_image_tag(DEFAULT_TEAM_ID, tag.clone())
            .await?
            .unwrap();
        assert_ne!(moved.image_digest, record.image_digest);
        assert_eq!(moved.source_manifest_digest, Some(second));

        // A tag pointing to another architecture's image is left alone.
        let foreign_architecture = match oci_image::host_arch_to_oci(&detect_arch()?)? {
            "amd64" => "arm64",
            _ => "amd64",
        };
        let foreign = crate::image::PublishedImage::new(
            foreign_architecture.into(),
            meta.get_image(DEFAULT_TEAM_ID, moved.image_digest)
                .await?
                .unwrap()
                .layers,
            json!({}),
        );
        let foreign = meta.put_image(DEFAULT_TEAM_ID, foreign, Vec::new()).await?;
        meta.put_image_tag(DEFAULT_TEAM_ID, tag.clone(), foreign.clone(), None)
            .await?;
        resolver
            .spawn_pulled_publication(
                DEFAULT_TEAM_ID,
                tag.clone(),
                crate::digest::sha256_digest(b"third manifest"),
                &pulled,
            )
            .unwrap()
            .await?;
        assert_eq!(
            meta.get_image_tag(DEFAULT_TEAM_ID, tag.clone())
                .await?
                .map(|(entry, _)| entry.image_digest),
            Some(foreign)
        );

        // Without an image config, or without layer storage, nothing is published.
        let fourth = crate::digest::sha256_digest(b"fourth manifest");
        let unwired = local_resolver(&node_b)
            .0
            .with_repository(repository.clone(), meta);
        assert!(unwired
            .spawn_pulled_publication(DEFAULT_TEAM_ID, tag.clone(), fourth.clone(), &pulled)
            .is_none());
        pulled.raw_config = None;
        assert!(resolver
            .spawn_pulled_publication(DEFAULT_TEAM_ID, tag, fourth, &pulled)
            .is_none());
        Ok(())
    }

    #[tokio::test]
    async fn explicit_pulled_publication_reports_the_published_image() -> Result<()> {
        use crate::image::test_support::write_built_image;
        use crate::metadata::test_meta;
        use crate::repository::backends::PosixFsRepository;
        let shared = TempDir::new()?;
        let node = TempDir::new()?;
        let repository: Arc<dyn Repository> =
            Arc::new(PosixFsRepository::new(shared.path().join("repository")));
        let (_server, meta) = test_meta(shared.path()).await;
        let (resolver, _) = local_resolver(&node);
        let mut resolver = resolver
            .with_repository(repository.clone(), meta.clone())
            .with_pulled_image_publication();
        // Background publication settings do not apply.
        resolver.publish_pulled_images = false;
        let tag = ImageTag::parse("ghcr.io/team/app:v1")?;
        let pulled = ResolvedBlockImage {
            image_ref: "ghcr.io/team/app@sha256:source".into(),
            overlaybd_config_path: write_built_image(&shared.path().join("pull")).await?,
            layers: Default::default(),
            base_context: agentenv_domain::CommandContext::default(),
            raw_config: Some(json!({"Cmd": ["app"]})),
        };
        let first = crate::digest::sha256_digest(b"first manifest");
        let PulledPublication::Published(digest) = resolver
            .publish_pulled_now(DEFAULT_TEAM_ID, &tag, &first, &pulled)
            .await?
        else {
            panic!("expected a publication");
        };
        assert_eq!(
            meta.get_image_tag(DEFAULT_TEAM_ID, tag.clone())
                .await?
                .map(|(entry, _)| entry.image_digest),
            Some(digest.clone())
        );
        assert_eq!(
            resolver
                .publish_pulled_now(DEFAULT_TEAM_ID, &tag, &first, &pulled)
                .await?,
            PulledPublication::Unchanged(digest.clone())
        );
        // Background publication of the same source is already done.
        assert!(resolver
            .spawn_pulled_publication(DEFAULT_TEAM_ID, tag.clone(), first, &pulled)
            .is_none());

        let foreign_architecture = match oci_image::host_arch_to_oci(&detect_arch()?)? {
            "amd64" => "arm64",
            _ => "amd64",
        };
        let foreign = crate::image::PublishedImage::new(
            foreign_architecture.into(),
            meta.get_image(DEFAULT_TEAM_ID, digest)
                .await?
                .unwrap()
                .layers,
            json!({}),
        );
        let foreign = meta.put_image(DEFAULT_TEAM_ID, foreign, Vec::new()).await?;
        meta.put_image_tag(DEFAULT_TEAM_ID, tag.clone(), foreign, None)
            .await?;
        let second = crate::digest::sha256_digest(b"second manifest");
        assert_eq!(
            resolver
                .publish_pulled_now(DEFAULT_TEAM_ID, &tag, &second, &pulled)
                .await?,
            PulledPublication::OtherArchitecture(foreign_architecture.into())
        );

        let unwired = local_resolver(&node)
            .0
            .with_repository(repository.clone(), meta);
        assert!(unwired
            .publish_pulled_now(DEFAULT_TEAM_ID, &tag, &second, &pulled)
            .await
            .is_err());
        Ok(())
    }

    #[test]
    fn background_publication_follows_its_settings() -> Result<()> {
        let node = TempDir::new()?;
        let (mut resolver, _) = local_resolver(&node);
        let docker = ImageTag::parse("docker.io/library/python:3.12")?;
        let ghcr = ImageTag::parse("ghcr.io/team/app:v1")?;
        assert!(resolver.publishes_pulled(&docker));
        assert!(resolver.publishes_pulled(&ghcr));
        resolver.publish_pulled_registries = vec!["docker.io".into()];
        assert!(resolver.publishes_pulled(&docker));
        assert!(!resolver.publishes_pulled(&ghcr));
        resolver.publish_pulled_images = false;
        assert!(!resolver.publishes_pulled(&docker));
        Ok(())
    }

    const IMAGE_CONFIG: &str = r#"{"config":{"Cmd":["/bin/true"]}}"#;

    /// An OverlayBD-native manifest: resolving it needs no layer download.
    fn overlaybd_manifest(layer: &str) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.manifest.v1+json",
            "config": {
                "mediaType": "application/vnd.oci.image.config.v1+json",
                "digest": crate::digest::sha256_digest(IMAGE_CONFIG.as_bytes()),
                "size": IMAGE_CONFIG.len(),
            },
            "layers": [{
                "mediaType": "application/vnd.containerd.overlaybd.image.layer.v1.zfile",
                "digest": crate::digest::sha256_digest(layer.as_bytes()),
                "size": 4096,
            }],
        }))
        .unwrap()
    }

    /// A `regctl` that serves the manifests put into it, answers every blob
    /// request with the image config, and logs each manifest request.
    #[cfg(unix)]
    struct RegctlRegistry {
        dir: std::path::PathBuf,
        binary: std::path::PathBuf,
    }

    #[cfg(unix)]
    impl RegctlRegistry {
        fn install(dir: &std::path::Path) -> Self {
            std::fs::create_dir_all(dir.join("manifests")).expect("create manifest fixtures");
            std::fs::write(dir.join("image-config"), IMAGE_CONFIG).expect("write image config");
            let script = concat!(
                "#!/bin/sh\n",
                "dir=\"$(cd \"$(dirname \"$0\")\" && pwd)\"\n",
                "for reference; do :; done\n",
                "case \"$1\" in\n",
                "manifest)\n",
                "  printf '%s\\n' \"$reference\" >> \"$dir/manifest-requests\"\n",
                "  file=\"$dir/manifests/$(printf '%s' \"$reference\" | tr '/:' '__')\"\n",
                "  [ -f \"$file\" ] || { echo 'not found [http 404]' >&2; exit 1; }\n",
                "  cat \"$file\" ;;\n",
                "blob) cat \"$dir/image-config\" ;;\n",
                "esac\n",
            );
            Self {
                dir: dir.to_path_buf(),
                binary: crate::image::test_support::install_fake_regctl(dir, script),
            }
        }

        /// Serves `manifest` as `image_ref`. Returns the digest of the manifest.
        fn put_manifest(&self, image_ref: &str, manifest: &[u8]) -> String {
            let file = self
                .dir
                .join("manifests")
                .join(image_ref.replace(['/', ':'], "_"));
            std::fs::write(file, manifest).expect("write manifest fixture");
            crate::digest::sha256_digest(manifest)
        }

        /// How many manifest requests named an image of `registry`.
        fn manifest_requests(&self, registry: &str) -> usize {
            std::fs::read_to_string(self.dir.join("manifest-requests"))
                .unwrap_or_default()
                .lines()
                .filter(|reference| reference.starts_with(registry))
                .count()
        }
    }

    /// A resolver over the image cache in `temp` that runs `regctl_binary`.
    #[cfg(unix)]
    fn registry_resolver(
        temp: &TempDir,
        regctl_binary: &std::path::Path,
        pull_policy: ImagePullPolicy,
        search_registries: &[&str],
    ) -> ImageResolver {
        let mut config = AppConfig::default();
        config.image.resolver.pull_policy = pull_policy;
        config.image.resolver.search_registries =
            search_registries.iter().map(ToString::to_string).collect();
        crate::cfg::ImageConfig::normalize(&mut config.image, temp.path(), temp.path());
        let mut resolver = ImageResolver::new(&config);
        resolver.regctl_binary = regctl_binary.to_path_buf();
        resolver
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn pull_policy_always_asks_the_registry_and_follows_a_moved_tag() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let registry = RegctlRegistry::install(&temp.path().join("registry"));
        let first =
            registry.put_manifest("registry.test/team/app:v1", &overlaybd_manifest("first"));
        let resolver = registry_resolver(&temp, &registry.binary, ImagePullPolicy::Always, &[]);

        let before = resolver
            .resolve(DEFAULT_TEAM_ID, "registry.test/team/app:v1")
            .await?;
        let again = resolver
            .resolve(DEFAULT_TEAM_ID, "registry.test/team/app:v1")
            .await?;
        let second =
            registry.put_manifest("registry.test/team/app:v1", &overlaybd_manifest("second"));
        let after = resolver
            .resolve(DEFAULT_TEAM_ID, "registry.test/team/app:v1")
            .await?;

        assert_eq!(registry.manifest_requests("registry.test"), 3);
        assert_eq!(before, again);
        assert!(before.image_ref.ends_with(&first), "{}", before.image_ref);
        assert!(after.image_ref.ends_with(&second), "{}", after.image_ref);
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn pull_policy_if_not_present_asks_the_registry_once() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let registry = RegctlRegistry::install(&temp.path().join("registry"));
        let digest =
            registry.put_manifest("registry.test/team/app:v1", &overlaybd_manifest("first"));
        let resolver =
            registry_resolver(&temp, &registry.binary, ImagePullPolicy::IfNotPresent, &[]);

        let from_registry = resolver
            .resolve(DEFAULT_TEAM_ID, "registry.test/team/app:v1")
            .await?;
        let present = resolver
            .resolve(DEFAULT_TEAM_ID, "registry.test/team/app:v1")
            .await?;
        // The tag moves: the node keeps the image it has.
        registry.put_manifest("registry.test/team/app:v1", &overlaybd_manifest("second"));
        let still_present = resolver
            .resolve(DEFAULT_TEAM_ID, "registry.test/team/app:v1")
            .await?;

        assert_eq!(registry.manifest_requests("registry.test"), 1);
        assert_eq!(from_registry, present);
        assert_eq!(from_registry, still_present);
        assert!(
            present.image_ref.ends_with(&digest),
            "{}",
            present.image_ref
        );
        assert_eq!(
            present.base_context.cmd,
            Some(vec!["/bin/true".to_string()])
        );
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_present_image_resolves_with_a_new_resolver_while_its_registry_is_down() -> Result<()>
    {
        let temp = tempfile::tempdir()?;
        let registry = RegctlRegistry::install(&temp.path().join("registry"));
        registry.put_manifest("registry.test/team/app:v1", &overlaybd_manifest("first"));
        let from_registry =
            registry_resolver(&temp, &registry.binary, ImagePullPolicy::IfNotPresent, &[])
                .resolve(DEFAULT_TEAM_ID, "registry.test/team/app:v1")
                .await?;

        let unreachable = temp.path().join("unreachable");
        std::fs::create_dir_all(&unreachable)?;
        let regctl = fake_regctl(&unreachable, "", "registry unreachable", 1);
        let restarted = registry_resolver(&temp, &regctl, ImagePullPolicy::IfNotPresent, &[]);
        let present = restarted
            .resolve(DEFAULT_TEAM_ID, "registry.test/team/app:v1")
            .await?;

        assert_eq!(from_registry, present);
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_tag_that_moved_under_always_is_not_brought_back_by_if_not_present() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let registry = RegctlRegistry::install(&temp.path().join("registry"));
        let resolver = |policy| registry_resolver(&temp, &registry.binary, policy, &[]);
        registry.put_manifest("registry.test/team/app:v1", &overlaybd_manifest("first"));
        resolver(ImagePullPolicy::IfNotPresent)
            .resolve(DEFAULT_TEAM_ID, "registry.test/team/app:v1")
            .await?;
        let second =
            registry.put_manifest("registry.test/team/app:v1", &overlaybd_manifest("second"));
        resolver(ImagePullPolicy::Always)
            .resolve(DEFAULT_TEAM_ID, "registry.test/team/app:v1")
            .await?;

        let present = resolver(ImagePullPolicy::IfNotPresent)
            .resolve(DEFAULT_TEAM_ID, "registry.test/team/app:v1")
            .await?;

        assert!(
            present.image_ref.ends_with(&second),
            "{}",
            present.image_ref
        );
        assert_eq!(registry.manifest_requests("registry.test"), 2);
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn an_explicit_pull_follows_a_moved_tag_and_renews_the_record() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let registry = RegctlRegistry::install(&temp.path().join("registry"));
        registry.put_manifest("registry.test/team/app:v1", &overlaybd_manifest("first"));
        let resolver =
            registry_resolver(&temp, &registry.binary, ImagePullPolicy::IfNotPresent, &[]);
        resolver
            .resolve(DEFAULT_TEAM_ID, "registry.test/team/app:v1")
            .await?;
        let second =
            registry.put_manifest("registry.test/team/app:v1", &overlaybd_manifest("second"));

        let pull = resolver
            .pull_and_publish(DEFAULT_TEAM_ID, "registry.test/team/app:v1")
            .await;
        let present = resolver
            .resolve(DEFAULT_TEAM_ID, "registry.test/team/app:v1")
            .await?;

        // An OverlayBD-native image has nothing to publish, so the pull ends
        // with an error. It has asked the registry and renewed the record.
        assert!(matches!(pull, Err(ImageError::InvalidReference { .. })));
        assert!(
            present.image_ref.ends_with(&second),
            "{}",
            present.image_ref
        );
        assert_eq!(registry.manifest_requests("registry.test"), 2);
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_record_that_cannot_be_read_sends_the_resolution_to_the_registry() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let registry = RegctlRegistry::install(&temp.path().join("registry"));
        registry.put_manifest("registry.test/team/app:v1", &overlaybd_manifest("first"));
        let resolver =
            registry_resolver(&temp, &registry.binary, ImagePullPolicy::IfNotPresent, &[]);
        let from_registry = resolver
            .resolve(DEFAULT_TEAM_ID, "registry.test/team/app:v1")
            .await?;
        let mut image = AppConfig::default().image;
        crate::cfg::ImageConfig::normalize(&mut image, temp.path(), temp.path());
        let record = std::fs::read_dir(image.cache.root_dir.join("references"))?
            .next()
            .expect("the record of the reference")?
            .path();

        // A record that was cut short, as on a full disk.
        std::fs::write(&record, b"{\"reference\":")?;
        let again = resolver
            .resolve(DEFAULT_TEAM_ID, "registry.test/team/app:v1")
            .await?;
        let present = resolver
            .resolve(DEFAULT_TEAM_ID, "registry.test/team/app:v1")
            .await?;

        assert_eq!(from_registry, again);
        assert_eq!(from_registry, present);
        // Only the resolution that met the cut record asked the registry.
        assert_eq!(registry.manifest_requests("registry.test"), 2);
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn an_image_that_left_the_cache_is_asked_from_the_registry_again() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let registry = RegctlRegistry::install(&temp.path().join("registry"));
        registry.put_manifest("registry.test/team/app:v1", &overlaybd_manifest("first"));
        let resolver =
            registry_resolver(&temp, &registry.binary, ImagePullPolicy::IfNotPresent, &[]);
        let from_registry = resolver
            .resolve(DEFAULT_TEAM_ID, "registry.test/team/app:v1")
            .await?;

        std::fs::remove_file(&from_registry.overlaybd_config_path)?;
        let again = resolver
            .resolve(DEFAULT_TEAM_ID, "registry.test/team/app:v1")
            .await?;

        assert_eq!(registry.manifest_requests("registry.test"), 2);
        assert_eq!(from_registry, again);
        assert!(again.overlaybd_config_path.exists());
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn request_credentials_ask_the_registry_for_a_present_image() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let registry = RegctlRegistry::install(&temp.path().join("registry"));
        registry.put_manifest("registry.test/team/app:v1", &overlaybd_manifest("first"));
        let resolver =
            registry_resolver(&temp, &registry.binary, ImagePullPolicy::IfNotPresent, &[]);
        resolver
            .resolve(DEFAULT_TEAM_ID, "registry.test/team/app:v1")
            .await?;
        let auth = RegistryAuth::General {
            username: "reader".into(),
            password: "secret".into(),
        };

        let error = resolver
            .resolve_with_registry_auth(DEFAULT_TEAM_ID, "registry.test/team/app:v1", Some(&auth))
            .await
            .unwrap_err();

        // The registry answered; the image itself is one that request
        // credentials cannot be used with.
        assert_eq!(registry.manifest_requests("registry.test"), 2);
        assert!(
            matches!(error, ImageError::UnsupportedImage { .. }),
            "{error}"
        );
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn an_earlier_search_registry_keeps_its_priority_over_a_present_image() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let registry = RegctlRegistry::install(&temp.path().join("registry"));
        registry.put_manifest("fallback.test/team/app:v1", &overlaybd_manifest("fallback"));
        let resolver = registry_resolver(
            &temp,
            &registry.binary,
            ImagePullPolicy::IfNotPresent,
            &["preferred.test", "fallback.test"],
        );

        let from_fallback = resolver.resolve(DEFAULT_TEAM_ID, "team/app:v1").await?;
        let present = resolver.resolve(DEFAULT_TEAM_ID, "team/app:v1").await?;
        let digest = registry.put_manifest(
            "preferred.test/team/app:v1",
            &overlaybd_manifest("preferred"),
        );
        let from_preferred = resolver.resolve(DEFAULT_TEAM_ID, "team/app:v1").await?;

        assert_eq!(from_fallback, present);
        assert_eq!(registry.manifest_requests("fallback.test"), 1);
        assert_eq!(registry.manifest_requests("preferred.test"), 3);
        assert!(from_preferred.image_ref.ends_with(&digest));
        Ok(())
    }
}

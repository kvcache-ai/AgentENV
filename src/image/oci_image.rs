//! OCI image → overlaybd lower layer resolution.
//!
//! Given an OCI image reference, fetches just the manifest (via
//! `regctl manifest get`) and classifies it. Two shapes are supported:
//!
//! * **Standard OCI tar layers** (tar / tar+gzip / tar+zstd). After manifest
//!   inspection, layer digests are checked against the OCI→commit indexes. If
//!   every layer already has a converted `.commit` in the content-addressed
//!   commit cache, no blobs are downloaded. Missing cache entries trigger a
//!   background `regctl image copy` into a staging OCI layout; conversion waits
//!   only for the next needed layer blob to appear, and still applies layers
//!   strictly in image order.
//!
//! * **Overlaybd-native layers** (mediaType advertises the overlaybd/zfile
//!   format). The remote blob is already a sealed overlaybd lower — no blob
//!   download runs here. We parse the image reference, compute the registry
//!   blob-URL prefix, and return [`ResolvedImage::Remote`]. The generated
//!   `image.json` references layers by `{digest, size, dir}` +
//!   `repoBlobUrl`; overlaybd's `registryfs_v2` backend fetches blocks lazily
//!   over HTTP range requests while background download can populate the
//!   content-addressed commit cache.
//!
//! Tar-wrapped overlaybd layers (standard tar mediaType plus an overlaybd
//! annotation), images that mix the two shapes, and layers with unknown
//! mediaTypes are rejected with an explicit error.
//!
//! This lower-level converter expects normalized, fully-qualified image
//! references (`host/repository:tag` or `host/repository@sha256:<digest>`).
//! User-facing shortnames are normalized by `src/image/reference.rs` before
//! reaching this module.

use std::collections::{BTreeMap, HashMap};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use anyhow::{anyhow, bail, ensure, Context, Result};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine};
use overlaybd::backend::local::LocalFile;
use overlaybd::index_file::CommitArgs;
use overlaybd::tools::{ConvertLayerRequest, OverlaybdTools};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};
use uuid::{Builder, Uuid};

use super::buildkit::{BuildkitContent, MAX_IMAGE_BYTES};
use super::cache::ConversionHold;
use super::commit_index::sanitize_filename_component;
use super::reference::registry_host_of;
use super::registry_client::RegistryClient;
use super::{ImageError, ImageResult};
use crate::digest;
use overlaybd::layer::LayerFile;

/// Intentionally does not implement Debug: variants contain secrets.
#[derive(Clone)]
pub(crate) enum RegistryAuth {
    General {
        username: String,
        password: String,
    },
    Gcp {
        service_account_json: String,
    },
    Aws {
        access_key_id: String,
        secret_access_key: String,
        region: String,
    },
}

impl RegistryAuth {
    pub(crate) fn validate(&self) -> Result<()> {
        match self {
            Self::General { username, password } => {
                ensure!(
                    !username.is_empty() && !password.is_empty(),
                    "registry username and password must be non-empty"
                );
            }
            Self::Gcp {
                service_account_json,
            } => {
                let key = serde_json::from_str::<serde_json::Value>(service_account_json)
                    .ok()
                    .filter(|value| value.is_object());
                ensure!(key.is_some(), "serviceAccountJson must be a JSON object");
            }
            Self::Aws {
                access_key_id,
                secret_access_key,
                region,
            } => {
                ensure!(
                    !access_key_id.is_empty() && !secret_access_key.is_empty(),
                    "AWS access keys must be non-empty"
                );
                ensure!(
                    !region.is_empty()
                        && region
                            .bytes()
                            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-'),
                    "invalid AWS region"
                );
            }
        }
        Ok(())
    }

    pub(crate) async fn config(&self, host: &str) -> Result<RegistryConfig> {
        let (username, password) = match self {
            Self::General { username, password } => (username.clone(), password.clone()),
            Self::Gcp {
                service_account_json,
            } => ("_json_key".into(), service_account_json.clone()),
            Self::Aws {
                access_key_id,
                secret_access_key,
                region,
            } => ecr_credentials(access_key_id, secret_access_key, region).await?,
        };
        RegistryConfig::new(host, &username, &password)
    }
}

pub(crate) struct RegistryConfig(tempfile::NamedTempFile);

impl RegistryConfig {
    fn new(host: &str, username: &str, password: &str) -> Result<Self> {
        let mut file = tempfile::Builder::new()
            .prefix("aenv-registry-")
            .tempfile()?;
        serde_json::to_writer(
            &mut file,
            &json!({
                "version": 1,
                "incDockerCred": false,
                "hosts": {host: {"user": username, "pass": password}}
            }),
        )?;
        file.flush()?;
        Ok(Self(file))
    }

    pub(crate) fn path(&self) -> &Path {
        self.0.path()
    }
}

async fn ecr_credentials(
    access_key_id: &str,
    secret_access_key: &str,
    region: &str,
) -> Result<(String, String)> {
    let suffix = if region.starts_with("cn-") {
        "amazonaws.com.cn"
    } else {
        "amazonaws.com"
    };
    let endpoint = format!("https://api.ecr.{region}.{suffix}/");
    let mut request = http::Request::post(&endpoint)
        .header("content-type", "application/x-amz-json-1.1")
        .header(
            "x-amz-target",
            "AmazonEC2ContainerRegistry_V20150921.GetAuthorizationToken",
        )
        .header(
            "x-amz-content-sha256",
            crate::digest::sha256_digest(b"{}").trim_start_matches("sha256:"),
        )
        .body(())?;
    reqsign::AwsV4Signer::new("ecr", region)
        .sign(
            &mut request,
            &reqsign::AwsCredential {
                access_key_id: access_key_id.into(),
                secret_access_key: secret_access_key.into(),
                ..Default::default()
            },
        )
        .context("sign ECR authorization request")?;
    let response = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .build()?
        .post(endpoint)
        .headers(request.into_parts().0.headers)
        .body("{}")
        .send()
        .await
        .context("request ECR authorization token")?;
    ensure!(
        response.status().is_success(),
        "ECR authorization request failed with HTTP {}",
        response.status()
    );
    let value: serde_json::Value = response
        .json()
        .await
        .context("decode ECR authorization response")?;
    let token = value["authorizationData"][0]["authorizationToken"]
        .as_str()
        .context("ECR returned no authorization token")?;
    let decoded = STANDARD
        .decode(token)
        .ok()
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .context("invalid ECR authorization token")?;
    let (username, password) = decoded
        .split_once(':')
        .context("invalid ECR authorization token format")?;
    Ok((username.into(), password.into()))
}

/// Suffix of the converter ID of disk layers, so they never share a cache
/// entry with a filesystem conversion of the same blob.
pub(super) const DISK_CONVERTER_SUFFIX: &str = "+disk";
/// Enough of a blob to identify a disk, or the first entries of a layer tar.
const PROBE_BYTES: u64 = 64 * 1024;
const QCOW2_MAGIC: &[u8; 4] = b"QFI\xfb";
const SECTOR_SIZE: u64 = 512;

/// GOMAXPROCS ceiling applied to every spawned `regctl` process; see
/// [`regctl_command`] for the rationale.
const REGCTL_GOMAXPROCS: &str = "4";
const REGCTL_RETRY_ATTEMPTS: u32 = 5;
const REGCTL_RETRY_BASE_DELAY: Duration = Duration::from_millis(500);
/// A registry rate limit (HTTP 429) on a shared egress IP can outlast the
/// ordinary budget, so throttled calls keep retrying for about a minute.
const REGCTL_RATE_LIMIT_RETRY_ATTEMPTS: u32 = 10;
const REGCTL_RETRY_MAX_DELAY: Duration = Duration::from_secs(10);
const OCI_LAYER_BLOB_POLL_INTERVAL: Duration = Duration::from_millis(50);
const MAX_INDEX_RESOLUTION_DEPTH: usize = 4;
/// Virtual block-device size baked into every converted overlaybd layer. The
/// VM sees this as the rootfs device capacity; actual storage is only what the
/// layers contain. 64 GiB comfortably covers common base images.
pub(super) const LAYER_VIRTUAL_SIZE_GIB: u64 = 64;
const OCI_INDEX_MEDIA_TYPES: &[&str] = &[
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
];

/// Outcome of resolving an OCI image reference for overlaybd consumption.
///
/// `Local` carries locally-cached `.commit` files produced from the
/// standard-OCI conversion path. `Remote` carries registry descriptors — no
/// blob download runs here; the overlaybd runtime's `registryfs_v2` backend
/// fetches layer bytes on demand at sandbox startup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ResolvedImage {
    Local(Vec<LayerFile>),
    Remote {
        repo_blob_url: String,
        layers: Vec<RemoteLayer>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RemoteLayer {
    pub(crate) digest: String,
    pub(crate) size: u64,
    pub(crate) dir: PathBuf,
}

#[derive(Debug)]
pub(crate) struct FetchedManifest {
    pub(super) manifest_digest: String,
    pub(super) selected_image_ref: String,
    pub(super) repository_scope: Option<String>,
    format: ImageFormat,
    manifest: OciManifest,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct OverlaybdConversionEnv<'a> {
    pub(crate) install_root: &'a Path,
    pub(crate) global_config: &'a Path,
    pub(crate) converter_id: &'a str,
    pub(crate) regctl_binary: &'a Path,
    pub(crate) registry_config: Option<&'a Path>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LayerConversionKey {
    pub source_layer_digest: String,
    pub converter_id: String,
    pub virtual_size_gib: u64,
    pub mkfs: bool,
    pub parent_commit_digest: Option<String>,
}

impl LayerConversionKey {
    pub(super) fn is_whole_disk(&self) -> bool {
        self.converter_id.ends_with(DISK_CONVERTER_SUFFIX)
    }

    /// The parent commit includes its context-bound UUID, so its digest binds
    /// this identity to the complete converted prefix.
    pub fn layer_uuid(&self) -> Uuid {
        let context = serde_json::to_vec(self)
            .expect("layer conversion context serialization should not fail");
        let digest = digest::sha256_bytes(&context);
        let mut bytes = [0u8; 16];
        bytes.copy_from_slice(&digest[..16]);
        Builder::from_custom_bytes(bytes).into_uuid()
    }
}

pub(crate) async fn fetch_oci_manifest(
    registry: Option<&RegistryClient>,
    regctl_binary: &Path,
    image_ref: &str,
    host_arch: &str,
    registry_config: Option<&Path>,
) -> ImageResult<FetchedManifest> {
    let oci_arch = host_arch_to_oci(host_arch)?;
    // A request that brings its own credentials stays with `regctl`.
    let registry = registry.filter(|_| registry_config.is_none());

    fetch_manifest(
        registry,
        regctl_binary,
        image_ref,
        oci_arch,
        "linux",
        registry_config,
    )
    .await
}

/// Fetch the image config blob by `config_digest` and parse runtime metadata
/// out of it. The blob is verified against the digest after download.
pub(crate) async fn fetch_oci_image_config_metadata(
    registry: Option<&RegistryClient>,
    regctl_binary: &Path,
    image_ref: &str,
    config_digest: &str,
    registry_config: Option<&Path>,
) -> ImageResult<ImageResolutionMetadata> {
    // A request that brings its own credentials stays with `regctl`.
    let from_client = match registry.filter(|_| registry_config.is_none()) {
        Some(registry) => registry.blob(image_ref, config_digest).await,
        None => None,
    };
    let bytes = match from_client {
        Some(bytes) => {
            count_registry_request("config", "client", image_ref);
            bytes
        }
        None => {
            let repository = image_ref_repository(image_ref)?;
            let output = run_regctl(
                regctl_binary,
                &["blob", "get", repository.as_str(), config_digest],
                registry_config,
            )
            .await?;
            count_registry_request("config", "regctl", image_ref);
            output.stdout
        }
    };
    verify_blob_digest(config_digest, &bytes)
        .with_context(|| format!("verify image config blob for {image_ref}"))?;
    let raw = std::str::from_utf8(&bytes)
        .with_context(|| format!("image config blob for {image_ref} is not UTF-8"))?;
    let metadata = parse_oci_image_config(raw)
        .with_context(|| format!("parse OCI image config for {image_ref}"))?;
    let ctx = &metadata.base_context;
    debug!(
        image = image_ref,
        config_digest,
        user = ctx.user.as_deref().unwrap_or("(none)"),
        workdir = %ctx.workdir,
        entrypoint = ?ctx.entrypoint,
        cmd = ?ctx.cmd,
        exposed_ports = ctx.exposed_ports.len(),
        volumes = ctx.volumes.len(),
        env_vars = ctx.env_vars.len(),
        labels = ctx.labels.len(),
        "resolved OCI image runtime metadata",
    );
    Ok(metadata)
}

impl FetchedManifest {
    pub(crate) fn format(&self) -> ImageFormat {
        self.format
    }

    /// Digest of the image config blob declared by the selected manifest.
    pub(crate) fn config_digest(&self) -> &str {
        &self.manifest.config.digest
    }

    /// Digest and size of the only layer, if the manifest has exactly one.
    pub(crate) fn single_layer(&self) -> Option<(&str, u64)> {
        match self.manifest.layers.as_slice() {
            [layer] => Some((&layer.digest, layer.size)),
            _ => None,
        }
    }
}

pub(crate) async fn convert_fetched_oci_image_to_overlaybd(
    image_ref: &str,
    fetched: FetchedManifest,
    conversion: OverlaybdConversionEnv<'_>,
    sink: &mut ConversionHold,
    host_arch: &str,
) -> ImageResult<ResolvedImage> {
    // `fetch_oci_manifest` resolves the selected manifest for this host arch.
    // Keep the validation here too because the background copy uses
    // `--platform local`; unsupported host architecture should fail before
    // starting conversion work.
    host_arch_to_oci(host_arch)?;
    let manifest = &fetched.manifest;

    match fetched.format {
        ImageFormat::OverlaybdNative => {
            let (host, repository) = parse_image_ref(image_ref)?;
            let repo_blob_url = format!("https://{host}/v2/{repository}/blobs");
            info!(
                image = image_ref,
                layers = manifest.layers.len(),
                repo_blob_url = %repo_blob_url,
                "source image is overlaybd-native; skipping blob download — runtime registryfs_v2 will fetch on demand",
            );
            let layers = manifest
                .layers
                .iter()
                .map(|l| RemoteLayer {
                    digest: l.digest.clone(),
                    size: l.size,
                    dir: sink.remote_layer_dir_hint(&l.digest),
                })
                .collect();
            Ok(ResolvedImage::Remote {
                repo_blob_url,
                layers,
            })
        }
        ImageFormat::DiskArtifact => Err(ImageError::UnsupportedImage {
            reason: format!("'{image_ref}' is an OCI artifact, not a container image"),
        }),
        ImageFormat::StandardOci => {
            // This only runs when the digest-qualified image.json cache is
            // missing or stale. Cache-hit descriptors computed here are
            // persisted into the regenerated image.json, so later sandbox
            // starts reuse that config instead of hashing these commits again.
            if let Some(lowers) =
                cached_standard_oci_lowers(manifest, conversion, &mut *sink).await?
            {
                info!(
                    image = image_ref,
                    layers = lowers.len(),
                    "source image is standard OCI and all overlaybd layer commits are cached; skipping blob download"
                );
                return Ok(ResolvedImage::Local(lowers));
            }

            info!(
                image = image_ref,
                layers = manifest.layers.len(),
                "source image is standard OCI; starting background image copy because at least one converted layer is missing"
            );
            let work = sink.create_temp_staging_dir()?;
            let selected_image_ref = fetched.selected_image_ref.as_str();
            let converter = OverlaybdLayerConverter {
                tools: OverlaybdTools::from_overlaybd_install_root(conversion.install_root),
                global_config_path: conversion.global_config.to_path_buf(),
                virtual_size_gib: LAYER_VIRTUAL_SIZE_GIB,
            };
            let lowers = convert_standard_oci_layers_pipeline(
                conversion.regctl_binary,
                manifest,
                selected_image_ref,
                work.path(),
                conversion,
                &mut *sink,
                &converter,
            )
            .await?;
            Ok(ResolvedImage::Local(lowers))
        }
    }
}

struct OverlaybdLayerConverter {
    tools: OverlaybdTools,
    global_config_path: PathBuf,
    virtual_size_gib: u64,
}

struct LayerConversionRequest<'a> {
    idx: usize,
    layer: &'a OciLayerDescriptor,
    blob_path: PathBuf,
    layer_work: PathBuf,
    mkfs: bool,
    // Each layer conversion needs the complete lower stack that existed before
    // this layer is appended, so callers pass an owned snapshot.
    lower_paths: Vec<PathBuf>,
    layer_uuid: Uuid,
    parent_uuid: Option<Uuid>,
}

impl OverlaybdLayerConverter {
    async fn convert_layer(&self, request: LayerConversionRequest<'_>) -> Result<PathBuf> {
        let LayerConversionRequest {
            idx,
            layer,
            blob_path,
            layer_work,
            mkfs,
            lower_paths,
            layer_uuid,
            parent_uuid,
        } = request;
        debug!(
            idx,
            digest = %layer.digest,
            size = layer.size,
            media_type = %layer.media_type,
            "converting OCI layer to overlaybd"
        );
        std::fs::create_dir_all(&layer_work)
            .with_context(|| format!("create layer work dir {}", layer_work.display()))?;

        let result = self
            .tools
            .convert_local_oci_layer_to_overlaybd(&ConvertLayerRequest {
                work_dir: layer_work,
                input_layer_path: blob_path,
                global_config_path: self.global_config_path.clone(),
                virtual_size_gib: self.virtual_size_gib,
                mkfs,
                lower_layers: lower_paths,
                uuid: Some(layer_uuid),
                parent_uuid,
            })
            .await
            .with_context(|| format!("convert layer {} ({})", idx, layer.digest))?;
        Ok(result.layer_commit)
    }
}

async fn convert_standard_oci_layers_pipeline(
    regctl_binary: &Path,
    manifest: &OciManifest,
    image_ref: &str,
    work_root: &Path,
    conversion: OverlaybdConversionEnv<'_>,
    sink: &mut ConversionHold,
    converter: &OverlaybdLayerConverter,
) -> Result<Vec<LayerFile>> {
    let layout_dir = work_root.join("oci");
    let mut producer = RegctlImageCopyProducer::start(
        regctl_binary,
        image_ref,
        layout_dir,
        conversion.registry_config,
    )
    .await?;
    let result = convert_standard_oci_layers_pipeline_inner(
        manifest,
        image_ref,
        work_root,
        conversion,
        sink,
        converter,
        &mut producer,
    )
    .await;
    match result {
        Ok(lowers) => {
            if let Err(err) = producer.abort().await {
                warn!(
                    error = %err,
                    "failed to cleanly abort background regctl image copy after successful conversion"
                );
            }
            Ok(lowers)
        }
        Err(err) => {
            if let Err(abort_err) = producer.abort().await {
                warn!(
                    error = %abort_err,
                    "failed to cleanly abort background regctl image copy after conversion failure"
                );
            }
            Err(err)
        }
    }
}

async fn convert_standard_oci_layers_pipeline_inner(
    manifest: &OciManifest,
    image_ref: &str,
    work_root: &Path,
    conversion: OverlaybdConversionEnv<'_>,
    sink: &mut ConversionHold,
    converter: &OverlaybdLayerConverter,
    producer: &mut dyn LayerBlobSource,
) -> Result<Vec<LayerFile>> {
    let mut lower_paths: Vec<PathBuf> = Vec::with_capacity(manifest.layers.len());
    let mut lowers = Vec::with_capacity(manifest.layers.len());
    let mut parent_uuid = None;
    let mut parent_commit_digest: Option<String> = None;
    for (idx, layer) in manifest.layers.iter().enumerate() {
        let key = layer_conversion_key(
            layer,
            conversion.converter_id,
            idx == 0,
            parent_commit_digest.as_deref(),
        );
        if let Some(cached) = sink.lookup_converted_layer(&key).await? {
            parent_commit_digest = Some(
                cached
                    .descriptor
                    .as_ref()
                    .expect("converted layer descriptor")
                    .digest
                    .clone(),
            );
            parent_uuid = Some(cached.uuid);
            lower_paths.push(cached.path.clone());
            lowers.push(cached);
            continue;
        }

        let blob_path = producer
            .wait_layer_blob(idx, layer)
            .await
            .with_context(|| format!("wait for copied layer {} ({})", idx, layer.digest))?;
        let layer_work = work_root.join(format!("layer-{idx}"));
        let layer_commit = converter
            .convert_layer(LayerConversionRequest {
                idx,
                layer,
                blob_path,
                layer_work,
                mkfs: idx == 0,
                lower_paths: lower_paths.clone(),
                layer_uuid: key.layer_uuid(),
                parent_uuid,
            })
            .await
            .with_context(|| format!("convert layer {} ({}) for {image_ref}", idx, layer.digest))?;

        let local_layer = sink.store_converted_layer(&key, &layer_commit).await?;
        parent_commit_digest = Some(
            local_layer
                .descriptor
                .as_ref()
                .expect("converted layer descriptor")
                .digest
                .clone(),
        );
        parent_uuid = Some(local_layer.uuid);
        lower_paths.push(local_layer.path.clone());
        lowers.push(local_layer);
    }

    Ok(lowers)
}

struct RegctlImageCopyProducer {
    regctl_binary: PathBuf,
    registry_config: Option<PathBuf>,
    image_ref: String,
    layout_dir: PathBuf,
    child: Option<tokio::process::Child>,
    stdout_task: Option<JoinHandle<std::io::Result<Vec<u8>>>>,
    stderr_task: Option<JoinHandle<std::io::Result<Vec<u8>>>>,
    exit_status: Option<std::process::ExitStatus>,
    stderr: Option<String>,
    attempts_started: u32,
}

#[async_trait]
trait LayerBlobSource: Send {
    async fn wait_layer_blob(
        &mut self,
        idx: usize,
        layer: &OciLayerDescriptor,
    ) -> ImageResult<PathBuf>;
}

struct ContentLayerSource<'a> {
    content: &'a BuildkitContent,
    work: &'a Path,
}

#[async_trait]
impl LayerBlobSource for ContentLayerSource<'_> {
    async fn wait_layer_blob(
        &mut self,
        idx: usize,
        layer: &OciLayerDescriptor,
    ) -> ImageResult<PathBuf> {
        let path = self.work.join(format!("blob-{idx}"));
        self.content
            .download(&layer.digest, layer.size, &path)
            .await?;
        Ok(path)
    }
}

pub(super) async fn fetch_content_manifest(
    content: &BuildkitContent,
    digest: &str,
    arch: &str,
) -> Result<(FetchedManifest, ImageResolutionMetadata)> {
    let arch = host_arch_to_oci(arch)?;
    let mut digest = digest.to_owned();
    for _ in 0..MAX_INDEX_RESOLUTION_DEPTH {
        let bytes = content.metadata(&digest).await?;
        let value: serde_json::Value = serde_json::from_slice(&bytes)?;
        if value.get("manifests").is_some() {
            let index: OciIndex = serde_json::from_value(value)?;
            digest = select_manifest_for_platform(&index.manifests, arch, "linux")?
                .digest
                .clone();
            continue;
        }
        anyhow::ensure!(
            value.get("schemaVersion").and_then(|v| v.as_u64()) == Some(2),
            "expected OCI schema version 2"
        );
        let manifest: OciManifest = serde_json::from_value(value)?;
        anyhow::ensure!(
            classify_manifest(&manifest)? == ImageFormat::StandardOci,
            "builder must export standard OCI layers"
        );
        anyhow::ensure!(manifest.layers.len() <= 1024, "image exceeds 1024 layers");
        let size = manifest
            .layers
            .iter()
            .try_fold(0u64, |total, layer| total.checked_add(layer.size));
        anyhow::ensure!(
            size.is_some_and(|size| size <= MAX_IMAGE_BYTES),
            "image exceeds 64 GiB of compressed layers"
        );
        for layer in &manifest.layers {
            super::buildkit::validate_digest(&layer.digest)?;
        }
        let config = content.metadata(&manifest.config.digest).await?;
        let config_value: serde_json::Value = serde_json::from_slice(&config)?;
        anyhow::ensure!(
            config_value["os"] == "linux" && config_value["architecture"] == arch,
            "built image must target linux/{arch}"
        );
        let metadata = parse_oci_image_config(std::str::from_utf8(&config)?)?;
        return Ok((
            FetchedManifest {
                manifest_digest: digest.clone(),
                selected_image_ref: digest,
                repository_scope: None,
                format: ImageFormat::StandardOci,
                manifest,
            },
            metadata,
        ));
    }
    bail!("builder image index nesting exceeds {MAX_INDEX_RESOLUTION_DEPTH}")
}

pub(super) async fn convert_content_image(
    content: &BuildkitContent,
    fetched: &FetchedManifest,
    conversion: OverlaybdConversionEnv<'_>,
    sink: &mut ConversionHold,
) -> Result<ResolvedImage> {
    let work = sink.create_temp_staging_dir()?;
    let converter = OverlaybdLayerConverter {
        tools: OverlaybdTools::from_overlaybd_install_root(conversion.install_root),
        global_config_path: conversion.global_config.to_path_buf(),
        virtual_size_gib: LAYER_VIRTUAL_SIZE_GIB,
    };
    let mut producer = ContentLayerSource {
        content,
        work: work.path(),
    };
    let layers = convert_standard_oci_layers_pipeline_inner(
        &fetched.manifest,
        &fetched.manifest_digest,
        work.path(),
        conversion,
        sink,
        &converter,
        &mut producer,
    )
    .await?;
    Ok(ResolvedImage::Local(layers))
}

impl RegctlImageCopyProducer {
    async fn start(
        regctl_binary: &Path,
        image_ref: &str,
        layout_dir: PathBuf,
        registry_config: Option<&Path>,
    ) -> ImageResult<Self> {
        ensure_regctl_binary(regctl_binary)?;
        let mut producer = Self {
            regctl_binary: regctl_binary.to_path_buf(),
            registry_config: registry_config.map(Path::to_path_buf),
            image_ref: image_ref.to_string(),
            layout_dir,
            child: None,
            stdout_task: None,
            stderr_task: None,
            exit_status: None,
            stderr: None,
            attempts_started: 0,
        };
        producer.spawn_child()?;
        Ok(producer)
    }

    fn spawn_child(&mut self) -> ImageResult<()> {
        self.abort_pipe_tasks();
        self.exit_status = None;
        self.stderr = None;
        let dest = format!("ocidir://{}:latest", self.layout_dir.display());
        let mut command = regctl_command(&self.regctl_binary, self.registry_config.as_deref());
        command
            .args([
                "image",
                "copy",
                "--platform",
                "local",
                &self.image_ref,
                &dest,
            ])
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true);
        let mut child = command.spawn().context("spawn regctl image copy")?;
        let stdout_task = child
            .stdout
            .take()
            .map(|stdout| tokio::spawn(read_pipe_to_end(stdout)));
        let stderr_task = child
            .stderr
            .take()
            .map(|stderr| tokio::spawn(read_pipe_to_end(stderr)));
        self.child = Some(child);
        self.stdout_task = stdout_task;
        self.stderr_task = stderr_task;
        self.attempts_started += 1;
        Ok(())
    }
}

#[async_trait]
impl LayerBlobSource for RegctlImageCopyProducer {
    async fn wait_layer_blob(
        &mut self,
        idx: usize,
        layer: &OciLayerDescriptor,
    ) -> ImageResult<PathBuf> {
        let blob_path = blob_path_for_digest(&self.layout_dir, &layer.digest)?;
        loop {
            if layer_blob_is_ready(&blob_path, layer.size).await? {
                debug!(
                    idx,
                    digest = %layer.digest,
                    path = %blob_path.display(),
                    "OCI layer blob is ready in background image-copy layout"
                );
                return Ok(blob_path);
            }

            if let Some(status) = self.poll_exit().await? {
                if !status.success() {
                    let stderr = self.stderr_text().await;
                    if regctl_stderr_is_not_found(&stderr) {
                        return Err(ImageError::NotFound {
                            reason: format!(
                                "regctl image copy reported the OCI resource does not exist: {stderr}",
                            ),
                        });
                    }
                    if let Some(delay) = regctl_retry_delay(self.attempts_started, &stderr) {
                        warn!(
                            attempt = self.attempts_started,
                            idx,
                            digest = %layer.digest,
                            error = %stderr,
                            "regctl image copy failed before needed layer was ready; retrying"
                        );
                        tokio::time::sleep(delay).await;
                        self.spawn_child()?;
                        continue;
                    }
                    return Err(ImageError::Other(anyhow!(
                        "regctl image copy failed after {} attempts with {:?}: {stderr}",
                        self.attempts_started,
                        status.code(),
                    )));
                }
                if layer_blob_is_ready(&blob_path, layer.size).await? {
                    return Ok(blob_path);
                }
                return Err(ImageError::Other(anyhow!(
                    "regctl image copy completed but layer {idx} ({}) is missing or has unexpected size at {}",
                    layer.digest,
                    blob_path.display()
                )));
            }

            tokio::time::sleep(OCI_LAYER_BLOB_POLL_INTERVAL).await;
        }
    }
}

impl RegctlImageCopyProducer {
    async fn poll_exit(&mut self) -> Result<Option<std::process::ExitStatus>> {
        if let Some(status) = self.exit_status {
            return Ok(Some(status));
        }
        let Some(child) = self.child.as_mut() else {
            return Ok(None);
        };
        let Some(status) = child.try_wait().context("poll regctl image copy")? else {
            return Ok(None);
        };
        self.exit_status = Some(status);
        self.child = None;
        Ok(Some(status))
    }

    async fn stderr_text(&mut self) -> String {
        if let Some(stderr) = &self.stderr {
            return stderr.clone();
        }
        let stderr = match self.stderr_task.take() {
            Some(task) => match task.await {
                Ok(Ok(bytes)) => String::from_utf8_lossy(&bytes).trim().to_string(),
                Ok(Err(err)) => format!("failed to read regctl stderr: {err}"),
                Err(err) => format!("failed to join regctl stderr reader: {err}"),
            },
            None => String::new(),
        };
        self.stderr = Some(stderr.clone());
        stderr
    }

    async fn abort(&mut self) -> Result<()> {
        if let Some(mut child) = self.child.take() {
            let _ = child.start_kill();
            let status = child
                .wait()
                .await
                .context("wait killed regctl image copy")?;
            self.exit_status = Some(status);
        }
        if let Some(task) = self.stdout_task.take() {
            match task.await {
                Ok(Ok(_)) => {}
                Ok(Err(err)) => {
                    debug!(error = %err, "failed to drain regctl image copy stdout during abort");
                }
                Err(err) if err.is_cancelled() => {}
                Err(err) => return Err(anyhow::Error::new(err).context("join regctl stdout task")),
            }
        }
        if let Some(task) = self.stderr_task.take() {
            match task.await {
                Ok(Ok(bytes)) => {
                    self.stderr
                        .get_or_insert_with(|| String::from_utf8_lossy(&bytes).trim().to_string());
                }
                Ok(Err(err)) => {
                    debug!(error = %err, "failed to drain regctl image copy stderr during abort");
                }
                Err(err) if err.is_cancelled() => {}
                Err(err) => return Err(anyhow::Error::new(err).context("join regctl stderr task")),
            }
        }
        Ok(())
    }

    fn abort_pipe_tasks(&mut self) {
        if let Some(task) = self.stdout_task.take() {
            if !task.is_finished() {
                task.abort();
            }
        }
        if let Some(task) = self.stderr_task.take() {
            if !task.is_finished() {
                task.abort();
            }
        }
    }
}

impl Drop for RegctlImageCopyProducer {
    fn drop(&mut self) {
        if let Some(child) = self.child.as_mut() {
            let _ = child.start_kill();
        }
        if let Some(task) = &self.stdout_task {
            if !task.is_finished() {
                task.abort();
            }
        }
        if let Some(task) = &self.stderr_task {
            if !task.is_finished() {
                task.abort();
            }
        }
    }
}

async fn read_pipe_to_end<R>(mut reader: R) -> std::io::Result<Vec<u8>>
where
    R: tokio::io::AsyncRead + Unpin,
{
    let mut buffer = Vec::new();
    reader.read_to_end(&mut buffer).await?;
    Ok(buffer)
}

async fn layer_blob_is_ready(path: &Path, expected_size: u64) -> Result<bool> {
    match tokio::fs::metadata(path).await {
        Ok(metadata) => Ok(metadata.is_file() && metadata.len() == expected_size),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => {
            Err(anyhow::Error::new(err).context(format!("stat OCI layer blob {}", path.display())))
        }
    }
}

// ---- manifest fetch ----

/// Fetch the image manifest for a given (arch, os) without downloading any
/// layer blobs. If the registry serves a manifest list/index, walks into the
/// matching sub-manifest via a digest-qualified reference and inspects it
/// again; `MAX_INDEX_RESOLUTION_DEPTH` caps pathological nesting.
async fn fetch_manifest(
    registry: Option<&RegistryClient>,
    regctl_binary: &Path,
    image_ref: &str,
    arch: &str,
    os: &str,
    registry_config: Option<&Path>,
) -> ImageResult<FetchedManifest> {
    let mut current_ref = image_ref.to_string();
    for _ in 0..MAX_INDEX_RESOLUTION_DEPTH {
        let (raw, value) =
            manifest_json(registry, regctl_binary, &current_ref, registry_config).await?;

        let media_type = value.get("mediaType").and_then(|v| v.as_str());
        let has_index_manifests = value.get("manifests").and_then(|v| v.as_array()).is_some();
        let is_index = media_type.is_some_and(|mt| OCI_INDEX_MEDIA_TYPES.contains(&mt))
            || (media_type.is_none() && has_index_manifests);

        if !is_index {
            // This hashes only the raw manifest JSON (normally KB-scale) to
            // derive the immutable OCI manifest digest, not any layer/blob data.
            let manifest_digest = digest::sha256_digest(raw.as_bytes());
            let manifest: OciManifest = serde_json::from_value(value)
                .with_context(|| format!("parse manifest JSON for {current_ref}"))?;
            let format = classify_manifest(&manifest)?;
            let selected_image_ref = image_ref_with_digest(&current_ref, &manifest_digest)?;
            let repository_scope = match format {
                ImageFormat::StandardOci | ImageFormat::DiskArtifact => None,
                ImageFormat::OverlaybdNative => {
                    let (host, repository) = parse_image_ref(&selected_image_ref)?;
                    Some(repository_cache_key(&host, &repository))
                }
            };
            return Ok(FetchedManifest {
                manifest_digest,
                selected_image_ref,
                repository_scope,
                format,
                manifest,
            });
        }

        let index: OciIndex = serde_json::from_value(value)
            .with_context(|| format!("parse OCI index for {current_ref}"))?;
        let descriptor = select_manifest_for_platform(&index.manifests, arch, os)?;
        current_ref = image_ref_with_digest(&current_ref, &descriptor.digest)?;
    }

    Err(ImageError::Other(anyhow!(
        "OCI manifest index nesting exceeded maximum depth of {MAX_INDEX_RESOLUTION_DEPTH} \
         while resolving {image_ref}"
    )))
}

/// The manifest or index that `image_ref` names, as text and as JSON. The
/// registry client answers when it can; `regctl` answers every other lookup.
async fn manifest_json(
    registry: Option<&RegistryClient>,
    regctl_binary: &Path,
    image_ref: &str,
    registry_config: Option<&Path>,
) -> ImageResult<(String, serde_json::Value)> {
    if let Some(registry) = registry {
        if let Some(answer) = registry.manifest(image_ref).await {
            count_registry_request("manifest", "client", image_ref);
            return Ok(answer);
        }
    }
    let output = run_regctl(
        regctl_binary,
        &["manifest", "get", "--format", "raw-body", image_ref],
        registry_config,
    )
    .await?;
    count_registry_request("manifest", "regctl", image_ref);
    let raw = String::from_utf8(output.stdout)
        .with_context(|| format!("regctl manifest get output is not UTF-8 for {image_ref}"))?;
    let value = serde_json::from_str(&raw)
        .with_context(|| format!("parse manifest JSON for {image_ref}"))?;
    Ok((raw, value))
}

/// Counts one answered registry request for `image_ref` by what was asked
/// for and by which path answered.
fn count_registry_request(kind: &'static str, via: &'static str, image_ref: &str) {
    metrics::counter!(
        "agentenv_image_registry_requests_total",
        "kind" => kind,
        "via" => via,
        "registry" => registry_host_of(image_ref).unwrap_or("unknown").to_string(),
    )
    .increment(1);
}

// ---- regctl ----
//
// regctl preserves manifests byte-for-byte and accepts Docker schema2
// manifests that carry OCI descriptor mediaTypes, which skopeo rejects
// (`unsupported docker v2s2 media type`).

/// Return `true` when a failed `regctl` invocation's stderr indicates the
/// registry responded with HTTP 404 (e.g. `MANIFEST_UNKNOWN` / `BLOB_UNKNOWN`).
/// regctl renders these as `... not found [http 404]: {...}`. Network/DNS
/// failures do not carry the `[http 404]` marker and must keep their 5xx
/// classification.
pub(crate) fn regctl_stderr_is_not_found(stderr: &str) -> bool {
    stderr.contains("[http 404]")
}

/// Delay before retrying a regctl call that has failed `failed_attempts`
/// times with `stderr`, or `None` once the retry budget is spent.
pub(crate) fn regctl_retry_delay(failed_attempts: u32, stderr: &str) -> Option<Duration> {
    let max_attempts = if stderr.contains("[http 429]") {
        REGCTL_RATE_LIMIT_RETRY_ATTEMPTS
    } else {
        REGCTL_RETRY_ATTEMPTS
    };
    (failed_attempts < max_attempts).then(|| {
        REGCTL_RETRY_BASE_DELAY
            .saturating_mul(1u32 << failed_attempts.saturating_sub(1).min(16))
            .min(REGCTL_RETRY_MAX_DELAY)
    })
}

/// Build a [`Command`] for `regctl` with a bounded Go runtime.
///
/// `regctl` is a Go binary; the Go runtime defaults GOMAXPROCS to the number
/// of host CPUs, spawning roughly that many OS threads per process. Because
/// AgentENV forks a short-lived `regctl` per image operation and can do so at
/// high concurrency, on many-core hosts the default fans out into a large
/// number of threads and can exhaust the process/PID limit. regctl's work is
/// network/IO-bound rather than CPU-bound, so a small GOMAXPROCS caps the
/// thread footprint without affecting throughput.
///
/// All `regctl` invocations must be constructed through this so the cap is
/// applied uniformly.
pub(crate) fn regctl_command(
    binary: impl AsRef<std::ffi::OsStr>,
    registry_config: Option<&Path>,
) -> Command {
    let mut command = Command::new(binary);
    if let Some(path) = registry_config {
        command.env("REGCTL_CONFIG", path);
    }
    command.env("GOMAXPROCS", REGCTL_GOMAXPROCS);
    command
}

/// Run a regctl invocation, retrying failures with exponential backoff to
/// absorb transient registry errors.
pub(crate) async fn run_regctl(
    regctl_binary: &Path,
    args: &[&str],
    registry_config: Option<&Path>,
) -> ImageResult<std::process::Output> {
    ensure_regctl_binary(regctl_binary)?;
    let mut attempt = 0;
    loop {
        attempt += 1;
        let output = regctl_command(regctl_binary, registry_config)
            .args(args)
            .output()
            .await
            .context("spawn regctl")?;
        if output.status.success() {
            return Ok(output);
        }
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        // A 404 is not transient: the manifest/blob/image simply does not
        // exist. Fail fast with a typed error so the API layer can return a
        // 4xx instead of a 5xx, and skip the retry/backoff budget.
        if regctl_stderr_is_not_found(&stderr) {
            return Err(ImageError::NotFound {
                reason: format!(
                    "regctl {} reported the OCI resource does not exist: {stderr}",
                    args.join(" ")
                ),
            });
        }
        let Some(delay) = regctl_retry_delay(attempt, &stderr) else {
            return Err(ImageError::Other(anyhow!(
                "regctl {} failed after {attempt} attempts: {stderr}",
                args.join(" ")
            )));
        };
        warn!(attempt, args = ?args, error = %stderr, "regctl failed; retrying");
        tokio::time::sleep(delay).await;
    }
}

pub(crate) fn ensure_regctl_binary(path: &Path) -> ImageResult<()> {
    if path
        .metadata()
        .is_ok_and(|metadata| metadata.is_file() && metadata.len() > 0)
    {
        Ok(())
    } else {
        Err(ImageError::Other(anyhow!(
            "regctl is required for OCI registry access: {}",
            path.display()
        )))
    }
}

/// Verify that `bytes` hash to `expected_digest`. Only sha256 digests are
/// supported; anything else fails closed.
fn verify_blob_digest(expected_digest: &str, bytes: &[u8]) -> Result<()> {
    let Some(expected_hex) = expected_digest.strip_prefix("sha256:") else {
        bail!("unsupported digest algorithm (expected sha256): {expected_digest}");
    };
    let actual_hex = digest::sha256_hex(bytes);
    if !actual_hex.eq_ignore_ascii_case(expected_hex) {
        bail!(
            "blob digest mismatch: manifest declares {expected_digest}, \
             fetched bytes hash to sha256:{actual_hex}"
        );
    }
    Ok(())
}

fn env_vars_from_entries(entries: &[String]) -> HashMap<String, String> {
    // Docker-compatible last-wins behavior for duplicate ENV keys.
    entries
        .iter()
        .filter_map(|entry| {
            let (key, value) = entry.split_once('=')?;
            (!key.is_empty()).then(|| (key.to_string(), value.to_string()))
        })
        .collect()
}

fn normalize_optional_string(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ImageResolutionMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub layers: Option<crate::layer::LayerChain>,
    #[serde(default)]
    pub base_context: agentenv_domain::CommandContext,
    /// Raw source image config JSON, preserved as-is for transparent pass-through
    /// to consumers (e.g. MMDS metadata) without field-level interpretation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_config: Option<serde_json::Value>,
}

pub(super) fn parse_oci_image_config(raw: &str) -> Result<ImageResolutionMetadata> {
    // Extract just the "config" key from the top-level document as raw JSON,
    // excluding top-level fields like "created", "architecture", etc.
    let mut doc: serde_json::Value =
        serde_json::from_str(raw).context("parse OCI image config JSON")?;
    let raw_config = doc
        .get_mut("config")
        .map(serde_json::Value::take)
        .filter(|value| !value.is_null());
    parse_oci_container_config(raw_config)
}

pub(super) fn parse_oci_container_config(
    raw_config: Option<serde_json::Value>,
) -> Result<ImageResolutionMetadata> {
    let config: OciContainerConfig = match raw_config.as_ref() {
        Some(value) => serde_json::from_value(value.clone()).context("parse OCI image config")?,
        None => OciContainerConfig::default(),
    };

    Ok(ImageResolutionMetadata {
        layers: None,
        base_context: agentenv_domain::CommandContext::from_env_and_workdir(
            env_vars_from_entries(&config.env.unwrap_or_default()),
            config.working_dir,
        )
        .with_user(normalize_optional_string(config.user))
        .with_exposed_ports(
            config
                .exposed_ports
                .unwrap_or_default()
                .into_keys()
                .collect(),
        )
        .with_entrypoint(config.entrypoint)
        .with_cmd(config.cmd)
        .with_volumes(config.volumes.unwrap_or_default().into_keys().collect())
        .with_labels(config.labels.unwrap_or_default()),
        raw_config,
    })
}

// ---- OCI layout parsing ----

#[derive(Debug, Default, Deserialize)]
struct OciContainerConfig {
    #[serde(rename = "Env", default)]
    env: Option<Vec<String>>,
    #[serde(rename = "WorkingDir", default)]
    working_dir: Option<String>,
    #[serde(rename = "User", default)]
    user: Option<String>,
    #[serde(rename = "ExposedPorts", default)]
    exposed_ports: Option<HashMap<String, serde_json::Value>>,
    #[serde(rename = "Entrypoint", default)]
    entrypoint: Option<Vec<String>>,
    #[serde(rename = "Cmd", default)]
    cmd: Option<Vec<String>>,
    #[serde(rename = "Volumes", default)]
    volumes: Option<HashMap<String, serde_json::Value>>,
    #[serde(rename = "Labels", default)]
    labels: Option<HashMap<String, String>>,
}

#[derive(Debug, Deserialize)]
struct OciIndex {
    manifests: Vec<OciManifestDescriptor>,
}

#[derive(Debug, Deserialize, Clone)]
struct OciManifestDescriptor {
    digest: String,
    #[serde(default)]
    platform: Option<OciPlatform>,
}

#[derive(Debug, Deserialize, Clone)]
struct OciPlatform {
    architecture: Option<String>,
    os: Option<String>,
}

#[derive(Debug, Deserialize)]
struct OciManifest {
    /// OCI 1.1 `artifactType`; accelerated-container-image uses it to mark
    /// overlaybd images (`...overlaybd.native.v1+json` / `...overlaybd.turbo.v1+json`).
    #[serde(rename = "artifactType", default)]
    artifact_type: Option<String>,
    config: OciManifestConfigDescriptor,
    layers: Vec<OciLayerDescriptor>,
}

#[derive(Debug, Deserialize, Clone)]
struct OciManifestConfigDescriptor {
    #[serde(rename = "mediaType", default)]
    media_type: Option<String>,
    digest: String,
}

#[derive(Debug, Deserialize, Clone)]
struct OciLayerDescriptor {
    #[serde(rename = "mediaType")]
    media_type: String,
    digest: String,
    size: u64,
    #[serde(default)]
    annotations: BTreeMap<String, String>,
}

fn select_manifest_for_platform<'a>(
    manifests: &'a [OciManifestDescriptor],
    arch: &str,
    os: &str,
) -> Result<&'a OciManifestDescriptor> {
    if manifests.len() == 1 {
        return Ok(&manifests[0]);
    }

    let matched = manifests.iter().find(|m| match &m.platform {
        Some(p) => p.architecture.as_deref() == Some(arch) && p.os.as_deref() == Some(os),
        None => false,
    });

    match matched {
        Some(m) => Ok(m),
        None => {
            let available: Vec<String> = manifests
                .iter()
                .map(|m| match &m.platform {
                    Some(p) => format!(
                        "{}/{}",
                        p.os.as_deref().unwrap_or("?"),
                        p.architecture.as_deref().unwrap_or("?"),
                    ),
                    None => "no-platform".into(),
                })
                .collect();
            bail!(
                "no OCI manifest entry matches {os}/{arch}; available: [{}]",
                available.join(", ")
            )
        }
    }
}

// ---- layer / manifest classification ----

/// artifactType published by accelerated-container-image for turbo-OCI
/// (`obdconv --turboOCI`) images. Turbo layer blobs are tar archives that
/// only carry filesystem/decompression *indexes* (`ext4.fs.meta`,
/// `gzip.meta`, ...); the actual data lives in the original OCI layers
/// referenced by `turbo-oci/target-digest` annotations. AgentENV's overlaybd
/// runtime does not implement the turbo-OCI read path.
const OVERLAYBD_TURBO_ARTIFACT_TYPE: &str = "application/vnd.containerd.overlaybd.turbo.v1+json";

const OVERLAYBD_TURBO_ANNOTATION_PREFIX: &str = "containerd.io/snapshot/overlaybd/turbo-oci/";
const OVERLAYBD_VERSION_ANNOTATION: &str = "containerd.io/snapshot/overlaybd/version";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LayerClass {
    /// Standard OCI tar layer (tar / tar+gzip / tar+zstd).
    StandardTar,
    /// Overlaybd-native layer: the blob is already a sealed overlaybd lower.
    OverlaybdNative,
    /// Turbo-OCI layer: the blob is only an index over the original OCI
    /// layer. Not supported by AgentENV's overlaybd runtime.
    OverlaybdTurbo,
    /// Tar-wrapped overlaybd layer (tar+gzip blob with the overlaybd blob
    /// nested inside). Not yet supported.
    OverlaybdTarWrapped,
    /// Unknown mediaType — fail closed to avoid silently producing garbage.
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ImageFormat {
    StandardOci,
    OverlaybdNative,
    DiskArtifact,
}

impl std::fmt::Display for ImageFormat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StandardOci => f.write_str("standard_oci"),
            Self::OverlaybdNative => f.write_str("overlaybd_native"),
            Self::DiskArtifact => f.write_str("disk_artifact"),
        }
    }
}

fn classify_manifest(manifest: &OciManifest) -> ImageResult<ImageFormat> {
    if manifest.layers.is_empty() {
        return Err(ImageError::UnsupportedImage {
            reason: "OCI manifest has no layers".to_string(),
        });
    }

    let turbo_unsupported = |detail: String| ImageError::UnsupportedImage {
        reason: format!(
            "image is an overlaybd turbo-OCI image ({detail}); turbo-OCI layers carry \
             only index metadata and are not supported by AgentENV"
        ),
    };

    // Manifest-level turbo-OCI detection: the artifactType alone is
    // authoritative even before inspecting layers.
    if manifest.artifact_type.as_deref() == Some(OVERLAYBD_TURBO_ARTIFACT_TYPE) {
        return Err(turbo_unsupported(format!(
            "artifactType={OVERLAYBD_TURBO_ARTIFACT_TYPE}"
        )));
    }

    if is_disk_artifact(manifest) {
        return Ok(ImageFormat::DiskArtifact);
    }

    let classes: Vec<LayerClass> = manifest.layers.iter().map(classify_layer).collect();

    for (idx, class) in classes.iter().enumerate() {
        match class {
            LayerClass::OverlaybdTurbo => {
                let layer = &manifest.layers[idx];
                return Err(turbo_unsupported(format!(
                    "layer {idx} ({}) carries turbo-OCI annotations: {:?}",
                    layer.digest, layer.annotations,
                )));
            }
            LayerClass::OverlaybdTarWrapped => {
                let layer = &manifest.layers[idx];
                return Err(ImageError::UnsupportedImage {
                    reason: format!(
                        "layer {idx} ({}) is a tar-wrapped overlaybd layer \
                         (mediaType={}, annotations={:?}); this shape is not yet \
                         supported",
                        layer.digest, layer.media_type, layer.annotations,
                    ),
                });
            }
            LayerClass::Unknown => {
                let layer = &manifest.layers[idx];
                return Err(ImageError::UnsupportedImage {
                    reason: format!(
                        "layer {idx} ({}) has an unsupported mediaType: {}",
                        layer.digest, layer.media_type,
                    ),
                });
            }
            _ => {}
        }
    }

    let all_standard = classes.iter().all(|c| *c == LayerClass::StandardTar);
    let all_overlaybd = classes.iter().all(|c| *c == LayerClass::OverlaybdNative);

    if all_standard {
        Ok(ImageFormat::StandardOci)
    } else if all_overlaybd {
        Ok(ImageFormat::OverlaybdNative)
    } else {
        Err(ImageError::UnsupportedImage {
            reason: "image has a mix of standard OCI and overlaybd-native layers; \
                     only homogeneous images are supported"
                .to_string(),
        })
    }
}

/// Config mediaTypes of container images; any other config marks an OCI
/// artifact, such as one pushed with ORAS.
const IMAGE_CONFIG_MEDIA_TYPES: &[&str] = &[
    "application/vnd.oci.image.config.v1+json",
    "application/vnd.docker.container.image.v1+json",
];

/// A single-blob artifact that is not an overlaybd layer. Whether the blob
/// really is a disk is checked against its content before it is downloaded.
fn is_disk_artifact(manifest: &OciManifest) -> bool {
    let [layer] = manifest.layers.as_slice() else {
        return false;
    };
    manifest
        .config
        .media_type
        .as_deref()
        .is_some_and(|media_type| !IMAGE_CONFIG_MEDIA_TYPES.contains(&media_type))
        && matches!(
            classify_layer(layer),
            LayerClass::StandardTar | LayerClass::Unknown
        )
}

fn classify_layer(layer: &OciLayerDescriptor) -> LayerClass {
    // Turbo-OCI detection wins over everything else: turbo layers also carry
    // `blob-digest == layer digest`, so they would otherwise be misclassified
    // as mediaType-lying native and fail at runtime with confusing short-read
    // errors from the registryfs zfile probe.
    let is_turbo = layer
        .annotations
        .keys()
        .any(|key| key.starts_with(OVERLAYBD_TURBO_ANNOTATION_PREFIX))
        || layer
            .annotations
            .get(OVERLAYBD_VERSION_ANNOTATION)
            .is_some_and(|version| version.contains("turbo"));
    if is_turbo {
        return LayerClass::OverlaybdTurbo;
    }

    // Native mediaType wins: the blob is directly a sealed overlaybd lower,
    // even if the publisher also emitted a legacy overlaybd annotation.
    if is_overlaybd_native_media_type(&layer.media_type) {
        return LayerClass::OverlaybdNative;
    }

    if !is_standard_tar_media_type(&layer.media_type) {
        return LayerClass::Unknown;
    }

    // A `containerd.io/snapshot/overlaybd/blob-digest` annotation signals an
    // accelerated-container-image publication. Two conventions coexist:
    //
    //   * **mediaType-lying native**: the wire blob IS the overlaybd lower;
    //     the tar mediaType is only present for OCI-client compatibility.
    //     Publishers emit `blob-digest` equal to the layer's own digest to
    //     confirm "these bytes ARE the overlaybd content".
    //   * **tar-wrapped**: the wire blob is a tar archive containing an inner
    //     overlaybd blob. `blob-digest` then names the *inner* blob, which is
    //     not the same as the outer layer digest.
    //
    // We handle the first case as native (registryfs_v2 fetches the layer
    // digest and gets overlaybd bytes unchanged). The second still needs local
    // extraction and stays rejected.
    if let Some(annotated_digest) = layer
        .annotations
        .get("containerd.io/snapshot/overlaybd/blob-digest")
    {
        if annotated_digest == &layer.digest {
            return LayerClass::OverlaybdNative;
        }
        return LayerClass::OverlaybdTarWrapped;
    }

    LayerClass::StandardTar
}

fn is_overlaybd_native_media_type(media_type: &str) -> bool {
    // The upstream project uses a family of overlaybd-specific mediaTypes; match
    // on stable overlaybd/zfile tokens at component boundaries so unrelated
    // mediaTypes that happen to contain the substring aren't misclassified.
    const OVERLAYBD_TOKEN_PREFIXES: &[&str] = &[
        ".overlaybd",
        "/overlaybd",
        "+overlaybd",
        ".zfile",
        "/zfile",
        "+zfile",
    ];
    OVERLAYBD_TOKEN_PREFIXES
        .iter()
        .any(|token| media_type.contains(token))
}

fn is_standard_tar_media_type(media_type: &str) -> bool {
    matches!(
        media_type,
        "application/vnd.oci.image.layer.v1.tar"
            | "application/vnd.oci.image.layer.v1.tar+gzip"
            | "application/vnd.oci.image.layer.v1.tar+zstd"
            | "application/vnd.docker.image.rootfs.diff.tar"
            | "application/vnd.docker.image.rootfs.diff.tar.gzip"
    )
}

// ---- image reference parsing ----

/// Parse a fully-qualified OCI image reference into `(registry_host, repository)`.
///
/// The registry host is translated for wire-level use: `docker.io` and
/// `index.docker.io` both map to `registry-1.docker.io`. Shortnames
/// (references without a recognizable host segment) are rejected.
pub(super) fn parse_image_ref(image_ref: &str) -> Result<(String, String)> {
    let (host_part, rest) = image_ref
        .split_once('/')
        .with_context(|| format!("image reference must include a registry host: {image_ref}"))?;

    // A host must look like a DNS name or carry an explicit port (:N). This
    // protects the low-level registry URL builder; user-facing shortnames are
    // normalized before conversion.
    let looks_like_host =
        host_part.contains('.') || host_part.contains(':') || host_part == "localhost";
    if !looks_like_host {
        bail!(
            "image reference must be fully qualified with a registry host \
             (e.g. `docker.io/library/debian:tag`), got: {image_ref}"
        );
    }

    // Strip the trailing tag or digest off the leaf component (not the host,
    // whose port colon must survive).
    let last_slash = rest.rfind('/').map(|i| i + 1).unwrap_or(0);
    let (repo_head, leaf) = rest.split_at(last_slash);
    let leaf_stripped = leaf
        .find('@')
        .or_else(|| leaf.find(':'))
        .map(|i| &leaf[..i])
        .unwrap_or(leaf);
    if leaf_stripped.is_empty() {
        bail!("image reference has an empty repository component: {image_ref}");
    }
    let repository = format!("{repo_head}{leaf_stripped}");

    let host = match host_part {
        "docker.io" | "index.docker.io" => "registry-1.docker.io".to_string(),
        other => other.to_string(),
    };

    Ok((host, repository))
}

fn repository_cache_key(host: &str, repository: &str) -> String {
    sanitize_filename_component(&format!("{host}/{repository}"), usize::MAX)
}

/// Build a new image reference pointing at the given manifest digest. Preserves
/// the host + repository and replaces any existing tag/digest.
pub(crate) fn image_ref_with_digest(image_ref: &str, digest: &str) -> Result<String> {
    // Find the leaf component so we can strip its tag/digest without touching
    // a possible port colon inside the host.
    let last_slash = image_ref.rfind('/').with_context(|| {
        format!("image reference is missing host/repository separator: {image_ref}")
    })?;
    let (head, leaf) = image_ref.split_at(last_slash + 1);
    let leaf_stripped = leaf
        .find('@')
        .or_else(|| leaf.find(':'))
        .map(|i| &leaf[..i])
        .unwrap_or(leaf);
    Ok(format!("{head}{leaf_stripped}@{digest}"))
}

/// Strip the tag/digest off an image reference, leaving `host/repository`.
/// Keeps the host as written — regctl does its own docker.io aliasing.
fn image_ref_repository(image_ref: &str) -> Result<String> {
    let last_slash = image_ref.rfind('/').with_context(|| {
        format!("image reference is missing host/repository separator: {image_ref}")
    })?;
    let (head, leaf) = image_ref.split_at(last_slash + 1);
    let leaf_stripped = leaf
        .find('@')
        .or_else(|| leaf.find(':'))
        .map(|i| &leaf[..i])
        .unwrap_or(leaf);
    if leaf_stripped.is_empty() {
        bail!("image reference has an empty repository component: {image_ref}");
    }
    Ok(format!("{head}{leaf_stripped}"))
}

// ---- helpers ----

pub(super) fn host_arch_to_oci(host_arch: &str) -> Result<&'static str> {
    match host_arch {
        "x86_64" | "amd64" => Ok("amd64"),
        "aarch64" | "arm64" => Ok("arm64"),
        other => bail!("unsupported architecture for OCI pull: {other}"),
    }
}

/// OCI algorithm grammar: alphanumeric components joined by single `.`/`_`/`+`/`-`
/// separators. Rejecting anything else keeps the value free of path separators,
/// `..`, and other traversal payloads.
fn is_valid_digest_algorithm(algo: &str) -> bool {
    !algo.is_empty()
        && algo.split(['.', '_', '+', '-']).all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        })
}

fn blob_path_for_digest(layout_dir: &Path, digest: &str) -> Result<PathBuf> {
    let (algo, hex) = digest
        .split_once(':')
        .with_context(|| format!("malformed OCI digest: {digest}"))?;

    // `algo` and `hex` are taken verbatim from the registry-served manifest and
    // are otherwise unvalidated (see fetch_manifest). Without the checks below,
    // `Path::join` turns a hostile digest into an arbitrary host path: an
    // absolute component such as `/etc:passwd` replaces the base entirely, and
    // `sha256:../../../../root/.ssh/id_rsa` traverses out of the layout
    // (CWE-22, GHSA-hw7r-gmc9-84jv F3). Constrain both components to the OCI
    // digest grammar and confirm the joined path stays inside the blob store.
    if !is_valid_digest_algorithm(algo)
        || hex.is_empty()
        || !hex.bytes().all(|b| b.is_ascii_hexdigit())
    {
        bail!("refusing OCI digest with an unsafe algorithm or hex component: {digest}");
    }

    let blob_root = layout_dir.join("blobs");
    let blob_path = blob_root.join(algo).join(hex);
    if !blob_path.starts_with(&blob_root) {
        bail!("OCI blob path for digest {digest} escapes the layout directory");
    }
    Ok(blob_path)
}

/// Build the conversion-cache key for one OCI layer in its stacking context.
fn layer_conversion_key(
    layer: &OciLayerDescriptor,
    converter_id: &str,
    mkfs: bool,
    parent_commit_digest: Option<&str>,
) -> LayerConversionKey {
    LayerConversionKey {
        source_layer_digest: layer.digest.clone(),
        converter_id: converter_id.to_string(),
        virtual_size_gib: LAYER_VIRTUAL_SIZE_GIB,
        mkfs,
        parent_commit_digest: parent_commit_digest.map(str::to_string),
    }
}

async fn cached_standard_oci_lowers(
    manifest: &OciManifest,
    conversion: OverlaybdConversionEnv<'_>,
    sink: &mut ConversionHold,
) -> Result<Option<Vec<LayerFile>>> {
    let mut lowers = Vec::with_capacity(manifest.layers.len());
    let mut parent_commit_digest: Option<String> = None;
    for (idx, layer) in manifest.layers.iter().enumerate() {
        let key = layer_conversion_key(
            layer,
            conversion.converter_id,
            idx == 0,
            parent_commit_digest.as_deref(),
        );
        let Some(cached) = sink.lookup_converted_layer(&key).await? else {
            return Ok(None);
        };
        parent_commit_digest = Some(
            cached
                .descriptor
                .as_ref()
                .expect("converted layer descriptor")
                .digest
                .clone(),
        );
        lowers.push(cached);
    }

    Ok(Some(lowers))
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum DiskSource {
    /// The blob is the disk.
    Blob,
    /// The blob is a tar layer holding the disk at this path.
    ContainerDisk { member: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct DiskLayer {
    digest: String,
    size: u64,
    source: DiskSource,
}

/// Detect a whole-disk blob or a container layer with one disk under `disk/`.
/// Read only the start of the blob to identify it.
pub(super) async fn detect_disk(
    regctl_binary: &Path,
    fetched: &FetchedManifest,
    registry_config: Option<&Path>,
) -> ImageResult<Option<DiskLayer>> {
    let Some((digest, size)) = fetched.single_layer() else {
        return Ok(None);
    };
    let format = fetched.format();
    if format == ImageFormat::OverlaybdNative {
        return Ok(None);
    }
    let repository = image_ref_repository(&fetched.selected_image_ref)?;
    let head = read_blob_head(regctl_binary, &repository, digest, size, registry_config).await?;
    let source = match format {
        ImageFormat::DiskArtifact => {
            if disk_format(&head).is_none() {
                return Err(ImageError::UnsupportedImage {
                    reason: format!(
                        "'{}' is an OCI artifact whose blob is neither a qcow2 nor a raw disk image",
                        fetched.selected_image_ref
                    ),
                });
            }
            DiskSource::Blob
        }
        _ => {
            let head = head.clone();
            match tokio::task::spawn_blocking(move || container_disk_member(&head))
                .await
                .context("join containerDisk probe")?
            {
                Some(member) => DiskSource::ContainerDisk { member },
                None => return Ok(None),
            }
        }
    };
    Ok(Some(DiskLayer {
        digest: digest.to_owned(),
        size,
        source,
    }))
}

/// Download a whole disk and cache it as a read-only lower.
pub(super) async fn convert_disk(
    image_ref: &str,
    disk: DiskLayer,
    env: OverlaybdConversionEnv<'_>,
    sink: &mut ConversionHold,
) -> ImageResult<Option<ResolvedImage>> {
    let key = LayerConversionKey {
        source_layer_digest: disk.digest.clone(),
        converter_id: format!("{}{DISK_CONVERTER_SUFFIX}", env.converter_id),
        // The layer takes the size of the disk.
        virtual_size_gib: 0,
        mkfs: false,
        parent_commit_digest: None,
    };
    if let Some(layer) = sink.lookup_converted_layer(&key).await? {
        info!(
            image = image_ref,
            "disk image layer is cached; skipping download"
        );
        return Ok(Some(ResolvedImage::Local(vec![layer])));
    }
    info!(
        image = image_ref,
        digest = %disk.digest,
        size = disk.size,
        "downloading disk image in full"
    );
    let work = sink.create_temp_staging_dir()?;
    let blob = work.path().join("blob");
    let repository = image_ref_repository(image_ref)?;
    download_blob(
        env.regctl_binary,
        &repository,
        &disk.digest,
        disk.size,
        env.registry_config,
        &blob,
    )
    .await?;
    let source = match &disk.source {
        DiskSource::Blob => blob,
        DiskSource::ContainerDisk { member } => {
            let extracted = work.path().join("disk");
            let budget = staging_extraction_budget(work.path())?;
            if extract_member(&blob, member, &extracted, budget).await? == ExtractOutcome::NotDisk {
                info!(
                    image = image_ref,
                    "container layer is not a disk image; resolving it as a container image"
                );
                return Ok(None);
            }
            tokio::fs::remove_file(&blob).await.ok();
            extracted
        }
    };
    let Some(layer) = cache_disk_layer(&source, work.path(), &key, sink).await? else {
        return Ok(None);
    };
    info!(image = image_ref, "disk image ready");
    Ok(Some(ResolvedImage::Local(vec![layer])))
}

async fn cache_disk_layer(
    source: &Path,
    work: &Path,
    key: &LayerConversionKey,
    sink: &mut ConversionHold,
) -> Result<Option<LayerFile>> {
    let mut file = tokio::fs::File::open(source).await?;
    let size = file.metadata().await?.len();
    let mut head = vec![0u8; 2048];
    let read = file.read(&mut head).await?;
    head.truncate(read);
    match disk_format(&head) {
        Some(DiskFormat::Qcow2) => {
            standalone_qcow2_size(&head, size)?;
            Ok(Some(sink.store_qcow2_layer(key, source).await?))
        }
        Some(DiskFormat::Raw) => {
            ensure!(
                size % SECTOR_SIZE == 0,
                "raw disk image size {size} is not a multiple of {SECTOR_SIZE} bytes"
            );
            let commit = work.join("layer.commit");
            package_raw(source, &commit, key).await?;
            Ok(Some(sink.store_converted_layer(key, &commit).await?))
        }
        None => Ok(None),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DiskFormat {
    Qcow2,
    Raw,
}

/// The format of a disk starting with `head`: qcow2 by its magic, raw by a
/// partition table signature or an ext4 superblock.
fn disk_format(head: &[u8]) -> Option<DiskFormat> {
    if head.starts_with(QCOW2_MAGIC) {
        Some(DiskFormat::Qcow2)
    } else if head.get(510..512) == Some(&[0x55, 0xaa])
        || head.get(1080..1082) == Some(&[0x53, 0xef])
    {
        Some(DiskFormat::Raw)
    } else {
        None
    }
}

/// Maximum decompressed bytes the containerDisk probe scans before falling
/// back to ordinary layer handling.
const CONTAINER_DISK_PROBE_LIMIT: u64 = 16 * PROBE_BYTES;

/// The disk a containerDisk layer starts with, given the start of the layer.
/// Only directories may precede it.
fn container_disk_member(head: &[u8]) -> Option<String> {
    let reader: Box<dyn std::io::Read + '_> = if head.starts_with(&[0x1f, 0x8b]) {
        Box::new(std::io::Read::take(
            flate2::read::MultiGzDecoder::new(head),
            CONTAINER_DISK_PROBE_LIMIT,
        ))
    } else {
        Box::new(head)
    };
    let mut archive = tar::Archive::new(reader);
    for entry in archive.entries().ok()? {
        let entry = entry.ok()?;
        let kind = entry.header().entry_type();
        if kind.is_dir() {
            continue;
        }
        let path = entry.path().ok()?.to_string_lossy().into_owned();
        return (kind.is_file() && is_container_disk_path(&path)).then_some(path);
    }
    None
}

fn is_container_disk_path(path: &str) -> bool {
    let Some(name) = path.trim_start_matches("./").strip_prefix("disk/") else {
        return false;
    };
    let lower = name.to_ascii_lowercase();
    !name.contains('/')
        && [".qcow2", ".img", ".raw"]
            .iter()
            .any(|ext| lower.ends_with(ext))
}

const REGCTL_STDERR_TAIL_BYTES: usize = 16 * 1024;

/// Drain a child's stderr, retaining only its tail for diagnostics.
async fn drain_stderr_tail(mut stderr: tokio::process::ChildStderr) -> Vec<u8> {
    let mut tail = Vec::new();
    let mut buffer = [0u8; 4096];
    loop {
        match stderr.read(&mut buffer).await {
            Ok(0) | Err(_) => break,
            Ok(read) => {
                tail.extend_from_slice(&buffer[..read]);
                if tail.len() > REGCTL_STDERR_TAIL_BYTES {
                    let excess = tail.len() - REGCTL_STDERR_TAIL_BYTES;
                    tail.drain(..excess);
                }
            }
        }
    }
    tail
}

async fn read_blob_head(
    regctl_binary: &Path,
    repository: &str,
    digest: &str,
    size: u64,
    registry_config: Option<&Path>,
) -> Result<Vec<u8>> {
    let mut child = regctl_command(regctl_binary, registry_config)
        .args(["blob", "get", repository, digest])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .context("spawn regctl blob get")?;
    let mut stdout = child.stdout.take().context("regctl stdout")?;
    let stderr = child.stderr.take().context("regctl stderr")?;
    let stderr_task = tokio::spawn(drain_stderr_tail(stderr));
    let mut head = Vec::new();
    let mut buffer = vec![0u8; PROBE_BYTES as usize];
    let reached_probe = loop {
        let read = stdout
            .read(&mut buffer)
            .await
            .with_context(|| format!("read the start of blob {digest}"))?;
        if read == 0 {
            break false;
        }
        let remaining = (PROBE_BYTES as usize).saturating_sub(head.len());
        head.extend_from_slice(&buffer[..read.min(remaining)]);
        if head.len() as u64 >= PROBE_BYTES {
            break true;
        }
    };
    drop(stdout);
    if reached_probe {
        let _ = child.start_kill();
    }
    let status = child.wait().await.context("wait for regctl")?;
    let stderr_tail = stderr_task.await.context("join regctl stderr reader")?;
    if !reached_probe {
        ensure!(
            status.success(),
            "regctl blob get {repository} {digest} failed: {}",
            String::from_utf8_lossy(&stderr_tail).trim()
        );
    }
    ensure!(
        !head.is_empty(),
        "blob {digest} of {repository} is empty or unreadable"
    );
    let expected = size.min(PROBE_BYTES);
    ensure!(
        head.len() as u64 >= expected,
        "blob {digest} of {repository} is truncated: read {} of at least {expected} bytes",
        head.len()
    );
    Ok(head)
}

async fn download_blob(
    regctl_binary: &Path,
    repository: &str,
    digest: &str,
    size: u64,
    registry_config: Option<&Path>,
    dest: &Path,
) -> Result<()> {
    let expected = digest
        .strip_prefix("sha256:")
        .with_context(|| format!("unsupported digest algorithm: {digest}"))?;
    let mut child = regctl_command(regctl_binary, registry_config)
        .args(["blob", "get", repository, digest])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .context("spawn regctl blob get")?;
    let mut stdout = child.stdout.take().context("regctl stdout")?;
    let stderr = child.stderr.take().context("regctl stderr")?;
    let stderr_task = tokio::spawn(drain_stderr_tail(stderr));
    let mut file = tokio::fs::File::create(dest)
        .await
        .with_context(|| format!("create {}", dest.display()))?;
    let mut hasher = Sha256::new();
    let mut written = 0u64;
    let mut buffer = vec![0u8; 1 << 20];
    loop {
        let read = stdout.read(&mut buffer).await.context("read disk blob")?;
        if read == 0 {
            break;
        }
        ensure!(
            read as u64 <= size - written,
            "disk blob {digest} exceeds the declared {size} bytes"
        );
        hasher.update(&buffer[..read]);
        file.write_all(&buffer[..read])
            .await
            .with_context(|| format!("write {}", dest.display()))?;
        written += read as u64;
    }
    file.flush()
        .await
        .with_context(|| format!("flush {}", dest.display()))?;
    file.sync_all().await?;
    let status = child.wait().await.context("wait for regctl")?;
    let stderr_tail = stderr_task.await.context("join regctl stderr reader")?;
    ensure!(
        status.success(),
        "regctl blob get {repository} {digest} failed: {}",
        String::from_utf8_lossy(&stderr_tail).trim()
    );
    ensure!(
        written == size,
        "disk blob {digest} has {written} bytes, the manifest declares {size}"
    );
    let actual = hex::encode(hasher.finalize());
    ensure!(
        actual == expected,
        "disk blob digest mismatch: manifest declares {digest}, downloaded sha256:{actual}"
    );
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExtractOutcome {
    Extracted,
    NotDisk,
}

/// Free bytes available on the filesystem holding `dir`, leaving headroom.
fn staging_extraction_budget(dir: &Path) -> Result<u64> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(dir.as_os_str().as_bytes())
        .context("staging path contains a NUL byte")?;
    // SAFETY: `statvfs` initializes the struct it is passed.
    let mut stats: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(path.as_ptr(), &mut stats) } != 0 {
        return Err(std::io::Error::last_os_error())
            .with_context(|| format!("measure free space on {}", dir.display()));
    }
    let available = (stats.f_bavail as u64).saturating_mul(stats.f_frsize as u64);
    Ok(available.saturating_sub(available / 16))
}

/// Extract the containerDisk's disk. A layer with additional files or
/// another layout is not a containerDisk and reports `NotDisk`. The member
/// size is bounded by `budget` before writing and while copying.
async fn extract_member(
    layer: &Path,
    member: &str,
    dest: &Path,
    budget: u64,
) -> Result<ExtractOutcome> {
    let (layer, member, dest) = (layer.to_owned(), member.to_owned(), dest.to_owned());
    tokio::task::spawn_blocking(move || -> Result<ExtractOutcome> {
        let mut file = std::fs::File::open(&layer)?;
        let mut magic = [0u8; 2];
        let gzip =
            std::io::Read::read_exact(&mut file, &mut magic).is_ok() && magic == [0x1f, 0x8b];
        let file = std::fs::File::open(&layer)?;
        let reader: Box<dyn std::io::Read> = if gzip {
            Box::new(flate2::read::MultiGzDecoder::new(std::io::BufReader::new(
                file,
            )))
        } else {
            Box::new(std::io::BufReader::new(file))
        };
        let mut archive = tar::Archive::new(reader);
        let mut found = false;
        for entry in archive.entries()? {
            let entry = entry?;
            if entry.header().entry_type().is_dir() {
                continue;
            }
            let path = entry.path()?.to_string_lossy().into_owned();
            if entry.header().entry_type().is_file() && path == member && !found {
                let size = entry.header().size()?;
                ensure!(
                    size <= budget,
                    "containerDisk member {member} is {size} bytes, exceeding the {budget}-byte staging budget"
                );
                let mut out = std::fs::File::create(&dest)?;
                let mut limited = std::io::Read::take(entry, budget.saturating_add(1));
                let copied = std::io::copy(&mut limited, &mut out)
                    .with_context(|| format!("extract {member} from the containerDisk layer"))?;
                ensure!(
                    copied <= budget,
                    "containerDisk member {member} exceeded the {budget}-byte staging budget"
                );
                out.sync_all()?;
                found = true;
            } else {
                return Ok(ExtractOutcome::NotDisk);
            }
        }
        Ok(if found {
            ExtractOutcome::Extracted
        } else {
            ExtractOutcome::NotDisk
        })
    })
    .await
    .context("join containerDisk extraction")?
}

/// qcow2 incompatible feature bits AgentENV refuses.
const QCOW2_CORRUPT: u64 = 1 << 1;
const QCOW2_EXTERNAL_DATA_FILE: u64 = 1 << 2;

/// The virtual size of a qcow2 disk whose data is all in the file.
fn standalone_qcow2_size(header: &[u8], file_size: u64) -> Result<u64> {
    let field = |offset: usize, size: usize| -> Result<u64> {
        let bytes = header
            .get(offset..offset + size)
            .context("qcow2 header is truncated")?;
        Ok(bytes
            .iter()
            .fold(0, |value, byte| value << 8 | u64::from(*byte)))
    };
    ensure!(header.starts_with(QCOW2_MAGIC), "not a qcow2 disk image");
    let version = field(4, 4)?;
    ensure!(
        version == 2 || version == 3,
        "unsupported qcow2 version {version}"
    );
    let min_header_len = if version == 2 { 72 } else { 104 };
    ensure!(
        header.len() >= min_header_len && file_size >= min_header_len as u64,
        "qcow2 header is truncated"
    );
    if version == 3 {
        let header_len = field(100, 4)?;
        ensure!(
            header_len >= min_header_len as u64 && header_len <= file_size,
            "invalid qcow2 header length {header_len} for a {file_size}-byte file"
        );
    }
    ensure!(
        field(8, 8)? == 0,
        "qcow2 disk images with a backing file are not supported; flatten the disk with `qemu-img convert`"
    );
    ensure!(
        field(32, 4)? == 0,
        "encrypted qcow2 disk images are not supported"
    );
    if version == 3 {
        let incompatible = field(72, 8)?;
        ensure!(
            incompatible & QCOW2_EXTERNAL_DATA_FILE == 0,
            "qcow2 disk images with an external data file are not supported"
        );
        ensure!(
            incompatible & QCOW2_CORRUPT == 0,
            "the qcow2 disk image is marked corrupt"
        );
    }
    let size = field(24, 8)?;
    ensure!(size > 0, "the qcow2 disk image is empty");
    Ok(size)
}

async fn package_raw(raw: &Path, commit: &Path, key: &LayerConversionKey) -> Result<()> {
    let output = std::sync::Arc::new(
        LocalFile::new(commit).with_context(|| format!("create {}", commit.display()))?,
    );
    let mut args = CommitArgs::new(output);
    args.uuid = Some(key.layer_uuid());
    args.concurrency = 32;
    overlaybd::tools::package_raw_as_overlaybd_with_args(raw, args)
        .await
        .context("package disk image as overlaybd")
}

#[cfg(test)]
mod disk_tests {
    use super::*;

    fn tar_with(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut builder = tar::Builder::new(Vec::new());
        for (path, data) in entries {
            let mut header = tar::Header::new_gnu();
            if path.ends_with('/') {
                header.set_entry_type(tar::EntryType::Directory);
                header.set_size(0);
            } else {
                header.set_size(data.len() as u64);
            }
            header.set_mode(0o644);
            header.set_cksum();
            builder.append_data(&mut header, path, *data).unwrap();
        }
        builder.into_inner().unwrap()
    }

    fn gzip(bytes: &[u8]) -> Vec<u8> {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        std::io::Write::write_all(&mut encoder, bytes).unwrap();
        encoder.finish().unwrap()
    }

    #[test]
    fn container_disk_member_reads_plain_and_gzip_layers() {
        let disk = vec![7u8; 200_000];
        let layer = tar_with(&[("disk/", b""), ("disk/windows.qcow2", &disk)]);
        // The probe only sees the start of a layer.
        let head = &layer[..PROBE_BYTES as usize];
        assert_eq!(
            container_disk_member(head).as_deref(),
            Some("disk/windows.qcow2")
        );
        let compressed = gzip(&layer);
        assert_eq!(
            container_disk_member(&compressed[..compressed.len().min(1024)]).as_deref(),
            Some("disk/windows.qcow2")
        );
        let layer = tar_with(&[("./disk/disk.IMG", b"x")]);
        assert_eq!(
            container_disk_member(&layer).as_deref(),
            Some("disk/disk.IMG")
        );
    }

    #[test]
    fn ordinary_layers_are_not_container_disks() {
        for layer in [
            tar_with(&[("bin/", b""), ("bin/sh", b"x")]),
            tar_with(&[("disk/", b""), ("disk/readme.txt", b"x")]),
            tar_with(&[("disk/nested/a.qcow2", b"x")]),
            tar_with(&[("etc/hosts", b"x"), ("disk/a.qcow2", b"x")]),
            b"not a tar".to_vec(),
        ] {
            assert_eq!(container_disk_member(&layer), None);
        }
        assert_eq!(container_disk_member(&gzip(b"truncated")[..5]), None);
    }

    #[test]
    fn disk_format_recognizes_qcow2_partition_tables_and_ext4() {
        assert_eq!(disk_format(b"QFI\xfb\0\0\0\x03"), Some(DiskFormat::Qcow2));
        let mut mbr = vec![0u8; 2048];
        mbr[510..512].copy_from_slice(&[0x55, 0xaa]);
        assert_eq!(disk_format(&mbr), Some(DiskFormat::Raw));
        let mut ext4 = vec![0u8; 2048];
        ext4[1080..1082].copy_from_slice(&[0x53, 0xef]);
        assert_eq!(disk_format(&ext4), Some(DiskFormat::Raw));
        assert_eq!(disk_format(&[0u8; 2048]), None);
        assert_eq!(disk_format(b"{\"apiVersion\":\"v2\"}"), None);
    }

    #[tokio::test]
    async fn extract_member_refuses_extra_files() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let layer = temp.path().join("layer");
        let dest = temp.path().join("disk");
        std::fs::write(
            &layer,
            gzip(&tar_with(&[("disk/", b""), ("disk/a.img", b"disk")])),
        )?;
        assert_eq!(
            extract_member(&layer, "disk/a.img", &dest, u64::MAX).await?,
            ExtractOutcome::Extracted
        );
        assert_eq!(std::fs::read(&dest)?, b"disk");
        std::fs::write(
            &layer,
            tar_with(&[("disk/a.img", b"disk"), ("disk/b.img", b"other")]),
        )?;
        assert_eq!(
            extract_member(&layer, "disk/a.img", &dest, u64::MAX).await?,
            ExtractOutcome::NotDisk
        );
        Ok(())
    }

    /// A qcow2 header as `qemu-img create` writes it.
    fn qcow2_header(version: u32, backing: u64, crypt: u32, incompatible: u64) -> Vec<u8> {
        let mut header = vec![0u8; 112];
        header[..4].copy_from_slice(QCOW2_MAGIC);
        header[4..8].copy_from_slice(&version.to_be_bytes());
        header[8..16].copy_from_slice(&backing.to_be_bytes());
        header[20..24].copy_from_slice(&16u32.to_be_bytes());
        header[24..32].copy_from_slice(&(3u64 << 30).to_be_bytes());
        header[32..36].copy_from_slice(&crypt.to_be_bytes());
        header[72..80].copy_from_slice(&incompatible.to_be_bytes());
        header[100..104].copy_from_slice(&104u32.to_be_bytes());
        header
    }

    #[test]
    fn standalone_qcow2_disks_are_accepted() {
        for version in [2, 3] {
            assert_eq!(
                standalone_qcow2_size(&qcow2_header(version, 0, 0, 0), 112).unwrap(),
                3 << 30
            );
        }
        // Dirty refcounts do not affect the data.
        assert!(standalone_qcow2_size(&qcow2_header(3, 0, 0, 1), 112).is_ok());
    }

    #[test]
    fn qcow2_disks_with_data_elsewhere_are_rejected() {
        for (header, reason) in [
            (qcow2_header(3, 0x150, 0, 0), "backing file"),
            (qcow2_header(2, 0x150, 0, 0), "backing file"),
            (
                qcow2_header(3, 0, 0, QCOW2_EXTERNAL_DATA_FILE),
                "external data file",
            ),
            (qcow2_header(3, 0, 0, QCOW2_CORRUPT), "corrupt"),
            (qcow2_header(3, 0, 2, 0), "encrypted"),
            (qcow2_header(4, 0, 0, 0), "version"),
            (qcow2_header(3, 0, 0, 0)[..40].to_vec(), "truncated"),
        ] {
            let file_size = header.len() as u64;
            let error = standalone_qcow2_size(&header, file_size)
                .unwrap_err()
                .to_string();
            assert!(error.contains(reason), "{error}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn registry_auth_configs_are_isolated_private_and_removed_on_drop() {
        use std::os::unix::fs::PermissionsExt;
        let first = RegistryAuth::General {
            username: "one".into(),
            password: "secret-one".into(),
        };
        let second = RegistryAuth::General {
            username: "two".into(),
            password: "secret-two".into(),
        };
        let (first, second) = tokio::join!(
            first.config("registry.example"),
            second.config("registry.example")
        );
        let (first, second) = (first.unwrap(), second.unwrap());
        assert_ne!(first.path(), second.path());
        for (config, username, password) in [
            (&first, "one", "secret-one"),
            (&second, "two", "secret-two"),
        ] {
            let value: serde_json::Value =
                serde_json::from_slice(&std::fs::read(config.path()).unwrap()).unwrap();
            assert_eq!(value["hosts"]["registry.example"]["user"], username);
            assert_eq!(value["hosts"]["registry.example"]["pass"], password);
            assert_eq!(value["hosts"].as_object().unwrap().len(), 1);
            assert_eq!(value["incDockerCred"], false);
            assert_eq!(
                std::fs::metadata(config.path())
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
        }
        let path = first.path().to_path_buf();
        drop(first);
        assert!(!path.exists());
        assert!(second.path().exists());
    }

    #[tokio::test]
    async fn registry_auth_gcp_uses_json_key_credentials() {
        let json = r#"{"type":"service_account","private_key":"test-only"}"#;
        let config = RegistryAuth::Gcp {
            service_account_json: json.into(),
        }
        .config("example.pkg.dev")
        .await
        .unwrap();
        let value: serde_json::Value =
            serde_json::from_slice(&std::fs::read(config.path()).unwrap()).unwrap();
        assert_eq!(value["hosts"]["example.pkg.dev"]["user"], "_json_key");
        assert_eq!(value["hosts"]["example.pkg.dev"]["pass"], json);
    }

    fn annotations(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
        entries
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    #[test]
    fn host_arch_to_oci_maps_both_naming_conventions() {
        assert_eq!(host_arch_to_oci("x86_64").unwrap(), "amd64");
        assert_eq!(host_arch_to_oci("amd64").unwrap(), "amd64");
        assert_eq!(host_arch_to_oci("aarch64").unwrap(), "arm64");
        assert_eq!(host_arch_to_oci("arm64").unwrap(), "arm64");
        assert!(host_arch_to_oci("riscv64").is_err());
    }

    #[test]
    fn regctl_stderr_is_not_found_detects_http_404() {
        assert!(regctl_stderr_is_not_found(
            "failed to get manifest reg/repo:tag: request failed: not found [http 404]: {\"errors\":[{\"code\":\"MANIFEST_UNKNOWN\"}]}"
        ));
        assert!(regctl_stderr_is_not_found(
            "failed to get blob ...: request failed: not found [http 404]: {\"errors\":[{\"code\":\"BLOB_UNKNOWN\"}]}"
        ));
    }

    #[test]
    fn regctl_stderr_is_not_found_ignores_network_errors() {
        assert!(!regctl_stderr_is_not_found(
            "failed to get manifest no-such-host/foo/bar:latest: Get \"https://no-such-host/v2/...\": dial tcp: lookup no-such-host: no such host"
        ));
        assert!(!regctl_stderr_is_not_found(
            "request failed: unauthorized [http 401]"
        ));
    }

    const RATE_LIMITED: &str = "failed to get manifest ghcr.io/x/y:z: request failed: rate limit exceeded [http 429]: {\"errors\":[{\"code\":\"TOOMANYREQUESTS\"}]}";

    #[test]
    fn regctl_retry_delay_gives_rate_limits_a_longer_capped_budget() {
        let delays = |stderr: &str| {
            (1..)
                .map_while(|attempt| regctl_retry_delay(attempt, stderr))
                .map(|delay| delay.as_millis())
                .collect::<Vec<_>>()
        };
        assert_eq!(delays("dial tcp: i/o timeout"), [500, 1_000, 2_000, 4_000]);
        assert_eq!(
            delays(RATE_LIMITED),
            [500, 1_000, 2_000, 4_000, 8_000, 10_000, 10_000, 10_000, 10_000]
        );
    }

    /// Install a fake regctl that fails with `stderr` for its first `failures`
    /// calls, then prints `ok`. Returns the binary and its call counter file.
    fn flaky_regctl(dir: &Path, failures: u32, stderr: &str) -> (PathBuf, PathBuf) {
        let calls = dir.join("calls");
        std::fs::write(dir.join("stderr"), stderr).unwrap();
        let script = format!(
            r#"#!/bin/sh
cd "$(dirname "$0")" || exit 1
n=$(cat calls 2>/dev/null || echo 0)
echo $((n + 1)) > calls
if [ "$n" -lt {failures} ]; then cat stderr >&2; exit 1; fi
echo ok
"#,
        );
        let binary = crate::image::test_support::install_fake_regctl(dir, &script);
        (binary, calls)
    }

    fn call_count(calls: &Path) -> u32 {
        std::fs::read_to_string(calls)
            .unwrap()
            .trim()
            .parse()
            .unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn run_regctl_outlasts_a_rate_limit_longer_than_the_default_budget() {
        let dir = tempfile::tempdir().unwrap();
        let (binary, calls) = flaky_regctl(dir.path(), 7, RATE_LIMITED);
        let output = run_regctl(&binary, &["manifest", "get", "ghcr.io/x/y:z"], None)
            .await
            .unwrap();
        assert_eq!(output.stdout, b"ok\n");
        assert_eq!(call_count(&calls), 8);
    }

    #[tokio::test(start_paused = true)]
    async fn run_regctl_keeps_the_default_budget_for_other_failures() {
        let dir = tempfile::tempdir().unwrap();
        let (binary, calls) = flaky_regctl(dir.path(), u32::MAX, "dial tcp: i/o timeout");
        let error = run_regctl(&binary, &["manifest", "get", "ghcr.io/x/y:z"], None)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("after 5 attempts"), "{error}");
        assert_eq!(call_count(&calls), 5);
    }

    #[test]
    fn blob_path_for_digest_splits_on_colon() {
        let layout = Path::new("/tmp/oci");
        let got = blob_path_for_digest(layout, "sha256:abc123").unwrap();
        assert_eq!(got, PathBuf::from("/tmp/oci/blobs/sha256/abc123"));
    }

    #[test]
    fn blob_path_for_digest_rejects_malformed_digest() {
        let layout = Path::new("/tmp/oci");
        assert!(blob_path_for_digest(layout, "no-colon-here").is_err());
    }

    #[test]
    fn blob_path_for_digest_rejects_traversal_and_absolute_components() {
        let layout = Path::new("/tmp/oci");
        // Absolute algorithm component would replace the base via Path::join.
        assert!(blob_path_for_digest(layout, "/etc:passwd").is_err());
        // `..` / separators in the hex component.
        assert!(blob_path_for_digest(layout, "sha256:../../../../root/.ssh/id_rsa").is_err());
        assert!(blob_path_for_digest(layout, "sha256:ab/cd").is_err());
        // Separators in the algorithm component.
        assert!(blob_path_for_digest(layout, "sha256/..:abcd").is_err());
        // A well-formed digest still resolves under the blob store.
        let ok = blob_path_for_digest(layout, "sha256:0123456789abcdef").unwrap();
        assert!(ok.starts_with("/tmp/oci/blobs"));
    }

    #[test]
    fn parse_oci_image_config_extracts_base_context() {
        let metadata = parse_oci_image_config(
            r#"{"config":{"Env":[
            "FIRST=1", "INVALID", "=missing", "FIRST=2", "TOKEN=value=with=equals"
        ]}}"#,
        )
        .expect("parse image config");
        assert_eq!(
            metadata.base_context.env_vars,
            HashMap::from([
                ("FIRST".into(), "2".into()),
                ("TOKEN".into(), "value=with=equals".into()),
            ])
        );
    }

    #[test]
    fn parse_oci_image_config_extracts_all_runtime_fields() {
        let context = parse_oci_image_config(
            r#"{"config": {
            "User": "alice", "WorkingDir": "/work",
            "Entrypoint": ["/app"], "Cmd": ["--serve"],
            "ExposedPorts": {"8080/tcp": {}}, "Volumes": {"/data": {}},
            "Labels": {"app": "example"}
        }}"#,
        )
        .unwrap()
        .base_context;
        assert_eq!(
            context,
            agentenv_domain::CommandContext {
                user: Some("alice".into()),
                workdir: "/work".into(),
                entrypoint: Some(vec!["/app".into()]),
                cmd: Some(vec!["--serve".into()]),
                exposed_ports: vec!["8080/tcp".into()],
                volumes: vec!["/data".into()],
                labels: HashMap::from([("app".into(), "example".into())]),
                ..Default::default()
            }
        );
    }

    #[test]
    fn parse_oci_image_config_tolerates_missing_config() {
        let metadata = parse_oci_image_config(r#"{"architecture":"amd64"}"#).unwrap();
        assert_eq!(
            metadata.base_context,
            agentenv_domain::CommandContext::default()
        );
        assert!(metadata.raw_config.is_none());
    }

    #[test]
    fn parse_oci_image_config_tolerates_null_map_fields() {
        let context = parse_oci_image_config(
            r#"{"config": {
            "Cmd": ["/bin/sh"], "ExposedPorts": null, "Volumes": null, "Labels": null
        }}"#,
        )
        .unwrap()
        .base_context;
        assert_eq!(context.cmd, Some(vec!["/bin/sh".into()]));
        assert!(context.exposed_ports.is_empty());
        assert!(context.volumes.is_empty());
        assert!(context.labels.is_empty());
    }

    #[test]
    fn converted_layer_uuid_is_stable_and_prefix_specific() {
        let layer = layer("application/vnd.oci.image.layer.v1.tar", "sha256:x");
        let after_a = layer_conversion_key(&layer, "converter-v2", false, Some("sha256:a"));
        let after_b = layer_conversion_key(&layer, "converter-v2", false, Some("sha256:b"));
        let after_a_again = layer_conversion_key(&layer, "converter-v2", false, Some("sha256:a"));

        assert_ne!(after_a.layer_uuid(), after_b.layer_uuid());
        assert_eq!(after_a.layer_uuid(), after_a_again.layer_uuid());
        assert_eq!(
            after_a.layer_uuid().to_string(),
            "f6dcd4dd-e533-8730-828a-1ffa46f84e42"
        );
    }

    #[test]
    fn classify_layer_flags_overlaybd_native_media_types() {
        assert_eq!(
            classify_layer(&layer(
                "application/vnd.containerd.overlaybd.image.layer.v1.zfile",
                "sha256:a"
            )),
            LayerClass::OverlaybdNative,
        );
        assert_eq!(
            classify_layer(&layer(
                "application/vnd.containerd.overlaybd.v1.tar",
                "sha256:a"
            )),
            LayerClass::OverlaybdNative,
        );
    }

    #[test]
    fn classify_layer_recognizes_standard_tar_types() {
        for media_type in [
            "application/vnd.oci.image.layer.v1.tar",
            "application/vnd.oci.image.layer.v1.tar+gzip",
            "application/vnd.oci.image.layer.v1.tar+zstd",
            "application/vnd.docker.image.rootfs.diff.tar",
            "application/vnd.docker.image.rootfs.diff.tar.gzip",
        ] {
            assert_eq!(
                classify_layer(&layer(media_type, "sha256:a")),
                LayerClass::StandardTar,
                "{media_type}"
            );
        }
    }

    #[test]
    fn select_manifest_for_platform_returns_only_entry_when_single() {
        let only = OciManifestDescriptor {
            digest: "sha256:aaa".into(),
            platform: None,
        };
        let picked =
            select_manifest_for_platform(std::slice::from_ref(&only), "amd64", "linux").unwrap();
        assert_eq!(picked.digest, "sha256:aaa");
    }

    #[test]
    fn select_manifest_for_platform_picks_matching_arch() {
        let entries = vec![
            OciManifestDescriptor {
                digest: "sha256:amd".into(),
                platform: Some(OciPlatform {
                    architecture: Some("amd64".into()),
                    os: Some("linux".into()),
                }),
            },
            OciManifestDescriptor {
                digest: "sha256:arm".into(),
                platform: Some(OciPlatform {
                    architecture: Some("arm64".into()),
                    os: Some("linux".into()),
                }),
            },
        ];
        assert_eq!(
            select_manifest_for_platform(&entries, "arm64", "linux")
                .unwrap()
                .digest,
            "sha256:arm",
        );
    }

    #[test]
    fn select_manifest_for_platform_ignores_platformless_entries_when_multi_arch() {
        let entries = vec![
            OciManifestDescriptor {
                digest: "sha256:no-platform".into(),
                platform: None,
            },
            OciManifestDescriptor {
                digest: "sha256:amd".into(),
                platform: Some(OciPlatform {
                    architecture: Some("amd64".into()),
                    os: Some("linux".into()),
                }),
            },
        ];
        assert_eq!(
            select_manifest_for_platform(&entries, "amd64", "linux")
                .unwrap()
                .digest,
            "sha256:amd",
        );
    }

    #[test]
    fn select_manifest_for_platform_errors_with_available_list_when_no_match() {
        let entries = vec![
            OciManifestDescriptor {
                digest: "sha256:amd".into(),
                platform: Some(OciPlatform {
                    architecture: Some("amd64".into()),
                    os: Some("linux".into()),
                }),
            },
            OciManifestDescriptor {
                digest: "sha256:arm".into(),
                platform: Some(OciPlatform {
                    architecture: Some("arm64".into()),
                    os: Some("linux".into()),
                }),
            },
        ];
        let err = select_manifest_for_platform(&entries, "riscv64", "linux").unwrap_err();
        let msg = format!("{err}");
        assert!(
            msg.contains("linux/amd64"),
            "error missing arch list: {msg}"
        );
        assert!(
            msg.contains("linux/arm64"),
            "error missing arch list: {msg}"
        );
    }

    fn layer(media_type: &str, digest: &str) -> OciLayerDescriptor {
        OciLayerDescriptor {
            media_type: media_type.into(),
            digest: digest.into(),
            size: 100,
            annotations: BTreeMap::new(),
        }
    }

    fn manifest_config() -> OciManifestConfigDescriptor {
        OciManifestConfigDescriptor {
            media_type: Some("application/vnd.oci.image.config.v1+json".into()),
            digest: "sha256:config".into(),
        }
    }

    #[test]
    fn classify_manifest_recognizes_single_blob_artifacts() {
        let artifact = |config: &str, layers: Vec<OciLayerDescriptor>| OciManifest {
            artifact_type: None,
            config: OciManifestConfigDescriptor {
                media_type: Some(config.into()),
                digest: "sha256:config".into(),
            },
            layers,
        };
        // ORAS defaults: an empty config and a tar layer, or a custom type.
        for (config, layer_type) in [
            (
                "application/vnd.oci.empty.v1+json",
                "application/vnd.oci.image.layer.v1.tar",
            ),
            (
                "application/vnd.unknown.config.v1+json",
                "application/vnd.example.disk.qcow2",
            ),
        ] {
            assert_eq!(
                classify_manifest(&artifact(config, vec![layer(layer_type, "sha256:disk")]))
                    .unwrap(),
                ImageFormat::DiskArtifact
            );
        }
        // A container image, even with one layer, is not an artifact.
        let image = artifact(
            "application/vnd.docker.container.image.v1+json",
            vec![layer(
                "application/vnd.docker.image.rootfs.diff.tar.gzip",
                "sha256:a",
            )],
        );
        assert_eq!(classify_manifest(&image).unwrap(), ImageFormat::StandardOci);
        // Multi-blob artifacts and overlaybd layers keep their classification.
        let multi = artifact(
            "application/vnd.oci.empty.v1+json",
            vec![
                layer("application/vnd.oci.image.layer.v1.tar", "sha256:a"),
                layer("application/vnd.oci.image.layer.v1.tar", "sha256:b"),
            ],
        );
        assert_eq!(classify_manifest(&multi).unwrap(), ImageFormat::StandardOci);
        let overlaybd = artifact(
            "application/vnd.oci.empty.v1+json",
            vec![layer(
                "application/vnd.containerd.overlaybd.native.v1+json",
                "sha256:a",
            )],
        );
        assert_eq!(
            classify_manifest(&overlaybd).unwrap(),
            ImageFormat::OverlaybdNative
        );
    }

    #[test]
    fn classify_manifest_recognizes_standard_oci_image() {
        let manifest = OciManifest {
            artifact_type: None,
            config: manifest_config(),
            layers: vec![
                layer("application/vnd.oci.image.layer.v1.tar+gzip", "sha256:a"),
                layer("application/vnd.oci.image.layer.v1.tar+zstd", "sha256:b"),
                // Docker and OCI tar mediaTypes may be mixed in one manifest.
                layer(
                    "application/vnd.docker.image.rootfs.diff.tar.gzip",
                    "sha256:c",
                ),
            ],
        };
        assert_eq!(
            classify_manifest(&manifest).unwrap(),
            ImageFormat::StandardOci
        );
    }

    #[test]
    fn classify_manifest_recognizes_overlaybd_native_image() {
        let manifest = OciManifest {
            artifact_type: None,
            config: manifest_config(),
            layers: vec![layer(
                "application/vnd.containerd.overlaybd.image.layer.v1.zfile",
                "sha256:a",
            )],
        };
        assert_eq!(
            classify_manifest(&manifest).unwrap(),
            ImageFormat::OverlaybdNative
        );
    }

    #[test]
    fn classify_manifest_rejects_manifest_without_layers() {
        let manifest = OciManifest {
            artifact_type: None,
            config: manifest_config(),
            layers: vec![],
        };
        let err = classify_manifest(&manifest).unwrap_err();
        assert!(err.is_user_error(), "empty-layers image must map to 4xx");
    }

    #[test]
    fn classify_manifest_rejects_mixed_standard_and_overlaybd_layers() {
        let manifest = OciManifest {
            artifact_type: None,
            config: manifest_config(),
            layers: vec![
                layer("application/vnd.oci.image.layer.v1.tar+gzip", "sha256:a"),
                layer(
                    "application/vnd.containerd.overlaybd.image.layer.v1.zfile",
                    "sha256:b",
                ),
            ],
        };
        let err = classify_manifest(&manifest).unwrap_err();
        assert!(
            format!("{err}").contains("mix of standard OCI and overlaybd"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn classify_manifest_rejects_tar_wrapped_overlaybd() {
        let mut l = layer("application/vnd.oci.image.layer.v1.tar+gzip", "sha256:a");
        l.annotations = annotations(&[(
            "containerd.io/snapshot/overlaybd/blob-digest",
            "sha256:deadbeef",
        )]);
        let manifest = OciManifest {
            artifact_type: None,
            config: manifest_config(),
            layers: vec![l],
        };
        let err = classify_manifest(&manifest).unwrap_err();
        assert!(
            format!("{err}").contains("tar-wrapped overlaybd"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn classify_manifest_recognizes_acr_mediatype_lying_overlaybd_image() {
        // ACR uses tar mediaType with a self-referential blob digest for native bytes.
        let mut native = layer("application/vnd.oci.image.layer.v1.tar", "sha256:native");
        native.annotations = annotations(&[(
            "containerd.io/snapshot/overlaybd/blob-digest",
            "sha256:native",
        )]);
        let manifest = OciManifest {
            artifact_type: None,
            config: manifest_config(),
            layers: vec![native],
        };
        assert_eq!(
            classify_manifest(&manifest).unwrap(),
            ImageFormat::OverlaybdNative
        );
    }

    #[test]
    fn classify_manifest_rejects_unknown_media_type() {
        let manifest = OciManifest {
            artifact_type: None,
            config: manifest_config(),
            layers: vec![layer("application/vnd.something.odd", "sha256:a")],
        };
        let err = classify_manifest(&manifest).unwrap_err();
        assert!(
            format!("{err}").contains("unsupported mediaType"),
            "unexpected error: {err}"
        );
        assert!(err.is_user_error(), "unsupported mediaType must map to 4xx");
    }

    #[test]
    fn classify_manifest_rejects_turbo_oci_by_artifact_type() {
        // Even without inspecting layers, the OCI 1.1 artifactType marks the
        // image as turbo-OCI.
        let mut l = layer("application/vnd.oci.image.layer.v1.tar", "sha256:a");
        l.annotations =
            annotations(&[("containerd.io/snapshot/overlaybd/blob-digest", "sha256:a")]);
        let manifest = OciManifest {
            artifact_type: Some(OVERLAYBD_TURBO_ARTIFACT_TYPE.to_string()),
            config: manifest_config(),
            layers: vec![l],
        };
        let err = classify_manifest(&manifest).unwrap_err();
        assert!(
            matches!(err, ImageError::UnsupportedImage { .. }),
            "expected UnsupportedImage, got: {err:?}"
        );
        assert!(err.is_user_error(), "turbo-OCI must map to 4xx");
        assert!(
            format!("{err}").contains("turbo-OCI"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn classify_manifest_rejects_turbo_oci_by_layer_annotations() {
        // Turbo layers carry `blob-digest == layer digest` just like
        // mediaType-lying native layers; the turbo-oci/* annotations must win
        // so the image is rejected at resolve time instead of failing deep in
        // the runtime with a short-read zfile probe error.
        let mut turbo = layer("application/vnd.oci.image.layer.v1.tar", "sha256:a");
        turbo.annotations = annotations(&[
            ("containerd.io/snapshot/overlaybd/blob-digest", "sha256:a"),
            (
                "containerd.io/snapshot/overlaybd/turbo-oci/target-digest",
                "sha256:original",
            ),
            (
                "containerd.io/snapshot/overlaybd/version",
                "0.1.0-turbo.ociv1",
            ),
        ]);
        let mut native = layer("application/vnd.oci.image.layer.v1.tar", "sha256:b");
        native.annotations = annotations(&[
            ("containerd.io/snapshot/overlaybd/blob-digest", "sha256:b"),
            ("containerd.io/snapshot/overlaybd/version", "0.1.0"),
        ]);
        let manifest = OciManifest {
            artifact_type: None,
            config: manifest_config(),
            layers: vec![turbo, native],
        };
        let err = classify_manifest(&manifest).unwrap_err();
        assert!(
            matches!(err, ImageError::UnsupportedImage { .. }),
            "expected UnsupportedImage, got: {err:?}"
        );
        assert!(err.is_user_error(), "turbo-OCI must map to 4xx");
        assert!(
            format!("{err}").contains("turbo-OCI"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn classify_manifest_rejects_turbo_oci_by_version_annotation_only() {
        let mut l = layer("application/vnd.oci.image.layer.v1.tar", "sha256:a");
        l.annotations = annotations(&[
            ("containerd.io/snapshot/overlaybd/blob-digest", "sha256:a"),
            (
                "containerd.io/snapshot/overlaybd/version",
                "0.1.0-turbo.ociv1",
            ),
        ]);
        let manifest = OciManifest {
            artifact_type: None,
            config: manifest_config(),
            layers: vec![l],
        };
        let err = classify_manifest(&manifest).unwrap_err();
        assert!(matches!(err, ImageError::UnsupportedImage { .. }));
    }

    #[test]
    fn verify_blob_digest_checks_sha256() {
        let bytes = b"config-blob";
        verify_blob_digest(&digest::sha256_digest(bytes), bytes).expect("matching digest");
        assert!(verify_blob_digest(&digest::sha256_digest(b"other"), bytes).is_err());
        assert!(verify_blob_digest("sha512:abc", bytes).is_err());
    }

    #[test]
    fn image_ref_repository_strips_tag_and_digest() {
        assert_eq!(
            image_ref_repository("ghcr.io/org/repo:tag").unwrap(),
            "ghcr.io/org/repo"
        );
        assert_eq!(
            image_ref_repository("cr.example.com/team/app@sha256:abc").unwrap(),
            "cr.example.com/team/app"
        );
        assert_eq!(
            image_ref_repository("registry.internal:5000/team/app:v1").unwrap(),
            "registry.internal:5000/team/app"
        );
        assert!(image_ref_repository("no-repository-segment").is_err());
    }

    #[test]
    fn parse_image_ref_splits_host_and_repository() {
        let (host, repo) =
            parse_image_ref("ghcr.io/org/repo:tag").expect("parse fully qualified ref");
        assert_eq!(host, "ghcr.io");
        assert_eq!(repo, "org/repo");
    }

    #[test]
    fn parse_image_ref_strips_digest_from_leaf() {
        let (host, repo) = parse_image_ref("registry.example.com/team/app@sha256:abc0123456789")
            .expect("parse ref with digest");
        assert_eq!(host, "registry.example.com");
        assert_eq!(repo, "team/app");
    }

    #[test]
    fn parse_image_ref_rewrites_docker_io_for_wire_use() {
        let (host, repo) =
            parse_image_ref("docker.io/library/debian:bookworm-slim").expect("parse docker.io ref");
        assert_eq!(host, "registry-1.docker.io");
        assert_eq!(repo, "library/debian");
    }

    #[test]
    fn parse_image_ref_preserves_registry_port() {
        let (host, repo) =
            parse_image_ref("registry.internal:5000/team/app:v1").expect("parse ref with port");
        assert_eq!(host, "registry.internal:5000");
        assert_eq!(repo, "team/app");
    }

    #[test]
    fn parse_image_ref_rejects_shortnames() {
        assert!(parse_image_ref("ubuntu:24.04").is_err());
        assert!(parse_image_ref("library/debian:tag").is_err());
    }

    #[test]
    fn image_ref_with_digest_replaces_tag_and_keeps_host() {
        assert_eq!(
            image_ref_with_digest("docker.io/library/debian:bookworm-slim", "sha256:deadbeef",)
                .unwrap(),
            "docker.io/library/debian@sha256:deadbeef",
        );
        assert_eq!(
            image_ref_with_digest("registry.internal:5000/team/app@sha256:old", "sha256:new",)
                .unwrap(),
            "registry.internal:5000/team/app@sha256:new",
        );
    }

    #[test]
    fn a_registry_request_is_counted_by_kind_path_and_registry() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        metrics::with_local_recorder(&recorder, || {
            count_registry_request("manifest", "client", "registry.example/team/app:v1");
            count_registry_request("manifest", "regctl", "registry.example/team/app:v1");
            count_registry_request("manifest", "regctl", "registry.example/team/app:v2");

            let counted = recorder.handle().render();
            let series = |via: &str, count: u8| {
                format!(
                    "agentenv_image_registry_requests_total\
                     {{kind=\"manifest\",via=\"{via}\",registry=\"registry.example\"}} {count}"
                )
            };
            assert!(counted.contains(&series("client", 1)), "{counted}");
            assert!(counted.contains(&series("regctl", 2)), "{counted}");
        });
    }
}

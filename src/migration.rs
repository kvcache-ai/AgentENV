//! Offline migration of pre-SQL POSIX and OSS repository catalogs into SQL
//! metadata (`server snapshot import`).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use agentenv_domain::{
    is_sha256_digest, is_valid_volume_component, BuildErrorReason, BuildJobTransition, BuildStatus,
    BuildTarget, ImageName, ImageTag, ImageTagRecord, PublishedImage, VolumeMode, VolumeRecord,
};
use agentenv_metadata::{MetaClient, SnapshotEntry};
use anyhow::{bail, ensure, Context, Result};
use async_trait::async_trait;
use bytes::Bytes;
use overlaybd::layer::{read_sealed_layer_uuids, read_sealed_layer_uuids_from_file};
use overlaybd::virtual_file::VirtualFile;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::task;
use uuid::Uuid;

use crate::cfg::{AppConfig, SnapshotRepositoryBackendKind};
use crate::digest::FileDigest;
use crate::repository::backends::{oss::OssClient, OssRepository, PosixFsRepository};
use crate::repository::{
    BlobBody, BlobKey, BlobLocation, Repository, RepositoryError, RepositoryResult, SnapshotFile,
};
use crate::snapshot::{
    store::encode_snapshot_content, CommittedAttachedDrive, LayerRef, ManagedLayerRef,
    SnapshotAlias, SnapshotId, SnapshotManifest, SnapshotPlacement, SnapshotRecord,
};

const OSS_LIST_PAGE_SIZE: usize = 256;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ImportOptions {
    pub all: bool,
    pub dry_run: bool,
    pub skip_local: bool,
    pub skip_verify: bool,
}

#[derive(Debug, Default, Serialize)]
pub struct ResourceImportReport {
    pub imported: Vec<String>,
    pub reused: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped_deleting: Vec<String>,
    pub failed: BTreeMap<String, String>,
}

impl ResourceImportReport {
    pub fn is_empty(&self) -> bool {
        self.imported.is_empty()
            && self.reused.is_empty()
            && self.skipped_deleting.is_empty()
            && self.failed.is_empty()
    }
}

/// Summary printed as JSON by `server snapshot import`.
#[derive(Debug, Default, Serialize)]
pub struct RepositoryImportReport {
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub dry_run: bool,
    pub imported: Vec<SnapshotId>,
    pub reused: Vec<SnapshotId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped_local: Vec<SnapshotId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped_uncommitted: Vec<SnapshotId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped_deleting: Vec<SnapshotId>,
    pub failed: BTreeMap<SnapshotId, String>,
    #[serde(skip_serializing_if = "ResourceImportReport::is_empty")]
    pub volumes: ResourceImportReport,
    #[serde(skip_serializing_if = "ResourceImportReport::is_empty")]
    pub images: ResourceImportReport,
    #[serde(skip_serializing_if = "ResourceImportReport::is_empty")]
    pub image_tags: ResourceImportReport,
    #[serde(skip_serializing_if = "ResourceImportReport::is_empty")]
    pub image_builds: ResourceImportReport,
}

impl RepositoryImportReport {
    pub fn has_failures(&self) -> bool {
        !self.failed.is_empty()
            || !self.volumes.failed.is_empty()
            || !self.images.failed.is_empty()
            || !self.image_tags.failed.is_empty()
            || !self.image_builds.failed.is_empty()
    }
}

/// Parses deduplicated snapshot IDs (bare UUID or `aenv-snapshot-<uuid>`).
pub fn parse_snapshot_ids<'a>(
    tokens: impl IntoIterator<Item = &'a str>,
) -> Result<Vec<SnapshotId>> {
    let mut ids = Vec::new();
    let mut seen = HashSet::new();
    for raw in tokens {
        let trimmed = raw.trim();
        let id = SnapshotId::parse(trimmed.strip_prefix("aenv-snapshot-").unwrap_or(trimmed))?;
        if seen.insert(id.clone()) {
            ids.push(id);
        }
    }
    ensure!(!ids.is_empty(), "at least one snapshot ID is required");
    Ok(ids)
}

const LAYER_EDGE_HEAD_BYTES: usize = 1024;
const LAYER_EDGE_TAIL_BYTES: usize = 4096;

struct OssRangeFile {
    client: Arc<OssClient>,
    key: String,
    size: u64,
    head: Bytes,
    tail: Bytes,
    tail_offset: u64,
}

impl OssRangeFile {
    async fn open(client: Arc<OssClient>, key: String, size: u64) -> Result<Self> {
        let head_len = size.min(LAYER_EDGE_HEAD_BYTES as u64);
        let tail_offset = size.saturating_sub(LAYER_EDGE_TAIL_BYTES as u64);
        let (head, tail, tail_offset) = if tail_offset <= head_len {
            let all = client.get_range(&key, 0..size).await?;
            (all, Bytes::new(), size)
        } else {
            let (head, tail) = tokio::try_join!(
                client.get_range(&key, 0..head_len),
                client.get_range(&key, tail_offset..size),
            )?;
            (head, tail, tail_offset)
        };
        Ok(Self {
            client,
            key,
            size,
            head,
            tail,
            tail_offset,
        })
    }

    fn from_prefetched(
        client: Arc<OssClient>,
        key: String,
        size: u64,
        head: Bytes,
        tail: Bytes,
    ) -> Self {
        let tail_offset = size.saturating_sub(tail.len() as u64);
        Self {
            client,
            key,
            size,
            head,
            tail,
            tail_offset,
        }
    }
}

#[async_trait]
impl VirtualFile for OssRangeFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        if len == 0 || offset >= self.size {
            return Ok(Bytes::new());
        }
        let end = offset.saturating_add(len as u64).min(self.size);
        if end <= self.head.len() as u64 {
            return Ok(self.head.slice(offset as usize..end as usize));
        }
        if offset >= self.tail_offset && end <= self.tail_offset + self.tail.len() as u64 {
            let start = (offset - self.tail_offset) as usize;
            let stop = (end - self.tail_offset) as usize;
            return Ok(self.tail.slice(start..stop));
        }
        self.client.get_range(&self.key, offset..end).await
    }

    async fn write_at(&self, _offset: u64, _data: &[u8]) -> Result<usize> {
        bail!("OSS range file is read-only")
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.size)
    }
}

enum LegacySource {
    Posix(PathBuf),
    Oss(Arc<OssClient>),
}

impl LegacySource {
    async fn read(&self, path: &str) -> RepositoryResult<Option<Vec<u8>>> {
        match self {
            Self::Posix(root) => {
                let full = root.join(path);
                match tokio::fs::read(&full).await {
                    Ok(bytes) => Ok(Some(bytes)),
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
                    Err(err) => Err(RepositoryError::backend(
                        format!("read '{}'", full.display()),
                        err,
                    )),
                }
            }
            Self::Oss(client) => match client.get_bytes(path).await {
                Ok(bytes) => Ok(Some(bytes.to_vec())),
                Err(err) if OssClient::is_not_found_error(&err) => Ok(None),
                Err(err) => Err(RepositoryError::backend(format!("read '{path}'"), err)),
            },
        }
    }

    /// Reads a legacy alias file (omitting `.json` on POSIX, appending `.json` on OSS).
    async fn read_alias(&self, dir: &str, name: &str) -> RepositoryResult<Option<Vec<u8>>> {
        let path = match self {
            Self::Posix(_) => format!("{dir}/{name}"),
            Self::Oss(_) => format!("{dir}/{name}.json"),
        };
        self.read(&path).await
    }

    /// Reads a legacy pre-0.3.0 `firecracker-manifest.json` blob from POSIX or OSS.
    async fn read_legacy_firecracker_manifest(
        &self,
        id: &SnapshotId,
    ) -> RepositoryResult<Option<Vec<u8>>> {
        let path = match self {
            Self::Posix(_) => format!(
                "{}/firecracker-manifest.json",
                agentenv_domain::posix_snapshot_dir(id)
            ),
            Self::Oss(_) => format!(
                "{}/firecracker-manifest.json",
                agentenv_domain::snapshot_dir(id)
            ),
        };
        self.read(&path).await
    }

    async fn recheck_snapshot_live(&self, id: &SnapshotId) -> RepositoryResult<bool> {
        Ok(self
            .read(&format!("catalog/records/{id}.json"))
            .await?
            .is_some_and(|bytes| {
                serde_json::from_slice::<Value>(&bytes)
                    .ok()
                    .and_then(|v| v.get("deleting").and_then(Value::as_bool))
                    != Some(true)
            }))
    }

    async fn list_ids(
        &self,
        prefix: &'static str,
        nested_tags: bool,
        parse_id: fn(&str) -> Option<String>,
    ) -> Result<Vec<String>> {
        let rels = match self {
            Self::Posix(root) => {
                let root = root.clone();
                task::spawn_blocking(move || -> RepositoryResult<Vec<String>> {
                    let mut entries = Vec::new();
                    collect_posix_files(&root.join(prefix), "", nested_tags, &mut entries)?;
                    entries.sort_unstable();
                    Ok(entries)
                })
                .await
                .context("join legacy directory scan")??
            }
            Self::Oss(client) => {
                let mut rels = Vec::new();
                let mut start_after: Option<String> = None;
                loop {
                    let keys = client
                        .list_keys_page(prefix, start_after.as_deref(), OSS_LIST_PAGE_SIZE)
                        .await
                        .with_context(|| format!("list '{prefix}'"))?;
                    let full = keys.len() == OSS_LIST_PAGE_SIZE;
                    start_after = keys.last().cloned();
                    rels.extend(
                        keys.into_iter()
                            .filter_map(|k| k.strip_prefix(prefix).map(str::to_owned)),
                    );
                    if !full {
                        break;
                    }
                }
                rels
            }
        };
        Ok(rels.into_iter().filter_map(|rel| parse_id(&rel)).collect())
    }
}

fn collect_posix_files(
    directory: &Path,
    prefix_rel: &str,
    nested: bool,
    out: &mut Vec<String>,
) -> RepositoryResult<()> {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => {
            return Err(RepositoryError::backend(
                format!("read '{}'", directory.display()),
                err,
            ))
        }
    };
    for entry in entries {
        let entry = entry.map_err(|err| {
            RepositoryError::backend(format!("read '{}'", directory.display()), err)
        })?;
        let file_type = entry.file_type().map_err(|err| {
            RepositoryError::backend(format!("inspect '{}'", entry.path().display()), err)
        })?;
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if file_type.is_dir() && nested {
            collect_posix_files(&entry.path(), &format!("{prefix_rel}{name}/"), nested, out)?;
        } else if file_type.is_file() {
            out.push(format!("{prefix_rel}{name}"));
        }
    }
    Ok(())
}

fn flat_json_id(rel: &str, valid: fn(&str) -> bool) -> Option<String> {
    (!rel.contains('/'))
        .then(|| rel.strip_suffix(".json"))
        .flatten()
        .filter(|id| valid(id))
        .map(str::to_owned)
}

fn tag_id_from_rel(rel: &str) -> Option<String> {
    let (name, tag) = rel.strip_suffix(".json")?.rsplit_once('/')?;
    Some(ImageTag::parse(&format!("{name}:{tag}")).ok()?.to_string())
}

/// Opens the configured repository and its pre-SQL legacy catalog and imports resources.
pub async fn import_from_config(
    config: &AppConfig,
    meta: &MetaClient,
    ids: &[SnapshotId],
    options: ImportOptions,
) -> Result<RepositoryImportReport> {
    let (repo, source): (Arc<dyn Repository>, LegacySource) =
        match config.snapshot.repository_backend {
            SnapshotRepositoryBackendKind::PosixFs => {
                let posix = config.backend.posix_fs.as_ref().context(
                    "backend.posix_fs config is required when repository_backend = posix_fs",
                )?;
                let root = posix.snapshot_store.join("repository");
                (
                    Arc::new(PosixFsRepository::new(root.clone())),
                    LegacySource::Posix(root),
                )
            }
            SnapshotRepositoryBackendKind::Oss => {
                let oss_config = config
                    .backend
                    .oss
                    .as_ref()
                    .context("backend.oss config is required when repository_backend = oss")?;
                let client = Arc::new(OssClient::from_config(oss_config)?);
                let repo = Arc::new(OssRepository::new(
                    Arc::clone(&client),
                    config.image_storage_policy(),
                    &config.snapshot.publish_compression,
                ));
                (repo, LegacySource::Oss(client))
            }
        };
    import_repository(repo.as_ref(), &source, meta, ids, options).await
}

async fn import_repository(
    repository: &dyn Repository,
    source: &LegacySource,
    meta: &MetaClient,
    ids: &[SnapshotId],
    options: ImportOptions,
) -> Result<RepositoryImportReport> {
    if options.all {
        ensure!(
            ids.is_empty(),
            "--all cannot be combined with explicit snapshot IDs"
        );
    } else {
        ensure!(!options.skip_local, "--skip-local requires --all");
    }

    let mut importer = Importer::new(repository, source, meta, options);
    let mut report = RepositoryImportReport {
        dry_run: options.dry_run,
        ..RepositoryImportReport::default()
    };

    let snapshot_ids = if options.all {
        source
            .list_ids("catalog/records/", false, |rel| {
                flat_json_id(rel, |id| SnapshotId::parse(id).is_ok())
            })
            .await?
            .into_iter()
            .map(|raw| SnapshotId::parse(&raw))
            .collect::<Result<Vec<_>>>()?
    } else {
        ids.to_vec()
    };
    for id in &snapshot_ids {
        if let Err(error) = importer.import_snapshot(id, &mut report).await {
            report.failed.insert(id.clone(), format!("{error:#}"));
        }
    }
    if !options.all {
        return Ok(report);
    }

    let cache = match source
        .read("template-build/cache-head.json")
        .await
        .context("read legacy build cache state")?
    {
        Some(bytes) => serde_json::from_slice::<CacheHead>(&bytes)
            .context("parse legacy template-build/cache-head.json")?,
        None => CacheHead::default(),
    };

    for id in &source
        .list_ids("volumes/records/", false, |rel| {
            flat_json_id(rel, is_valid_volume_component)
        })
        .await?
    {
        if let Err(error) = importer
            .import_volume(id, &cache, &mut report.volumes)
            .await
        {
            report
                .volumes
                .failed
                .insert(id.clone(), format!("{error:#}"));
        }
    }
    for digest in &source
        .list_ids("images/descriptions/", false, |rel| {
            flat_json_id(rel, is_sha256_digest)
        })
        .await?
    {
        if let Err(error) = importer.import_image(digest, &mut report.images).await {
            report
                .images
                .failed
                .insert(digest.clone(), format!("{error:#}"));
        }
    }
    for tag in &source
        .list_ids("images/tags/", true, tag_id_from_rel)
        .await?
    {
        if let Err(error) = importer.import_image_tag(tag, &mut report.image_tags).await {
            report
                .image_tags
                .failed
                .insert(tag.clone(), format!("{error:#}"));
        }
    }
    for raw_id in &source
        .list_ids("images/builds/", false, |rel| {
            flat_json_id(rel, |id| SnapshotId::parse(id).is_ok())
        })
        .await?
    {
        if let Err(error) = importer
            .import_image_build(raw_id, &mut report.image_builds)
            .await
        {
            report
                .image_builds
                .failed
                .insert(raw_id.clone(), format!("{error:#}"));
        }
    }
    Ok(report)
}

#[derive(Default, Deserialize)]
struct CacheHead {
    #[serde(default)]
    current: Option<String>,
    #[serde(default)]
    retired: HashSet<String>,
}

async fn fetch_layer_to_staging(
    repo: &dyn Repository,
    key: &BlobKey,
    digest: &str,
    stat_size: u64,
) -> Result<tempfile::NamedTempFile> {
    let file = repo.staging_file()?;
    let downloaded = repo.fetch_blob(key, file.path()).await?;
    ensure!(
        downloaded == stat_size,
        "managed layer '{digest}' size changed during download"
    );
    Ok(file)
}

async fn probe_layer_uuid(
    repo: &dyn Repository,
    source: &LegacySource,
    location: BlobLocation,
    key: &BlobKey,
    digest: &str,
    stat_size: u64,
) -> Result<Uuid> {
    match location {
        BlobLocation::Local(path) => Ok(read_sealed_layer_uuids(&path).await?.0),
        BlobLocation::Remote(_) => match source {
            LegacySource::Oss(client) => {
                let object_key = key.path();
                let label = object_key.clone();
                let file =
                    Arc::new(OssRangeFile::open(Arc::clone(client), object_key, stat_size).await?);
                Ok(read_sealed_layer_uuids_from_file(file, &label).await?.0)
            }
            LegacySource::Posix(_) => {
                let file = fetch_layer_to_staging(repo, key, digest, stat_size).await?;
                Ok(read_sealed_layer_uuids(file.path()).await?.0)
            }
        },
    }
}

async fn audit_layer_blob(
    repo: &dyn Repository,
    source: &LegacySource,
    digest: &str,
    trusted_uuid: Option<Uuid>,
    skip_verify: bool,
) -> Result<(u64, Uuid)> {
    let key = BlobKey::Layer(digest.to_owned());
    let location = repo.locate_blob(&key)?;

    if !skip_verify {
        if let (BlobLocation::Remote(_), LegacySource::Oss(client)) = (&location, source) {
            let object_key = key.path();
            let streamed = match client
                .stream_hash_with_edges(&object_key, LAYER_EDGE_HEAD_BYTES, LAYER_EDGE_TAIL_BYTES)
                .await
            {
                Ok(streamed) => streamed,
                Err(error) if OssClient::is_not_found_error(&error) => {
                    bail!("missing managed layer '{digest}'");
                }
                Err(error) => {
                    return Err(error).with_context(|| format!("hash managed layer '{digest}'"));
                }
            };
            ensure!(streamed.size > 0, "managed layer '{digest}' is empty");
            ensure!(
                streamed.sha256 == digest,
                "managed layer '{digest}' digest mismatch: actual {} ({} bytes)",
                streamed.sha256,
                streamed.size
            );
            let label = object_key.clone();
            let file = Arc::new(OssRangeFile::from_prefetched(
                Arc::clone(client),
                object_key,
                streamed.size,
                streamed.head,
                streamed.tail,
            ));
            let uuid = read_sealed_layer_uuids_from_file(file, &label)
                .await
                .with_context(|| format!("read UUID of managed layer '{digest}'"))?
                .0;
            return Ok((streamed.size, uuid));
        }
    }

    let stat_size = repo
        .stat_blob(&key)
        .await?
        .with_context(|| format!("missing managed layer '{digest}'"))?;
    ensure!(stat_size > 0, "managed layer '{digest}' is empty");

    let uuid = if skip_verify {
        match trusted_uuid {
            Some(uuid) => uuid,
            None => probe_layer_uuid(repo, source, location, &key, digest, stat_size)
                .await
                .with_context(|| format!("read UUID of managed layer '{digest}'"))?,
        }
    } else {
        let (path, _staging) = match location {
            BlobLocation::Local(path) => (path, None),
            BlobLocation::Remote(_) => {
                let file = fetch_layer_to_staging(repo, &key, digest, stat_size).await?;
                (file.path().to_path_buf(), Some(file))
            }
        };
        let actual = FileDigest::describe(&path)
            .await
            .with_context(|| format!("hash managed layer '{digest}'"))?;
        ensure!(
            actual.size == stat_size && actual.sha256 == digest,
            "managed layer '{digest}' digest mismatch: actual {} ({} bytes)",
            actual.sha256,
            actual.size
        );
        read_sealed_layer_uuids(&path)
            .await
            .with_context(|| format!("read UUID of managed layer '{digest}'"))?
            .0
    };
    Ok((stat_size, uuid))
}

struct Importer<'a> {
    repo: &'a dyn Repository,
    source: &'a LegacySource,
    meta: &'a MetaClient,
    options: ImportOptions,
    managed_url: Option<String>,
    audited_layers: HashMap<String, (u64, Uuid)>,
    layer_identities: HashMap<Uuid, (Option<Uuid>, String)>,
    claimed_snapshot_ids: HashSet<SnapshotId>,
    claimed_snapshot_aliases: HashMap<SnapshotAlias, SnapshotId>,
    claimed_volume_names: HashMap<String, String>,
    available_images: HashSet<String>,
}

impl<'a> Importer<'a> {
    fn new(
        repo: &'a dyn Repository,
        source: &'a LegacySource,
        meta: &'a MetaClient,
        options: ImportOptions,
    ) -> Self {
        let managed_url = repo
            .managed_layers_repo_blob_url()
            .map(|url| url.trim_end_matches('/').to_owned());
        Self {
            repo,
            source,
            meta,
            options,
            managed_url,
            audited_layers: HashMap::new(),
            layer_identities: HashMap::new(),
            claimed_snapshot_ids: HashSet::new(),
            claimed_snapshot_aliases: HashMap::new(),
            claimed_volume_names: HashMap::new(),
            available_images: HashSet::new(),
        }
    }

    async fn read_legacy_json(&self, path: &str, kind: &str, id: &str) -> Result<(Value, bool)> {
        let bytes = self
            .source
            .read(path)
            .await?
            .with_context(|| format!("legacy {kind} '{id}' not found"))?;
        let raw: Value = serde_json::from_slice(&bytes)
            .with_context(|| format!("parse legacy {kind} '{id}'"))?;
        let deleting = raw.get("deleting").and_then(Value::as_bool) == Some(true);
        Ok((raw, deleting))
    }

    async fn audit_managed_layer(&mut self, layer: &ManagedLayerRef) -> Result<(u64, Uuid)> {
        ensure!(
            is_sha256_digest(&layer.digest),
            "invalid managed layer digest '{}'",
            layer.digest
        );
        let (size, uuid) = match self.audited_layers.get(&layer.digest).copied() {
            Some(cached) => cached,
            None => {
                let trusted_uuid = layer
                    .uuid
                    .as_deref()
                    .and_then(|raw| Uuid::parse_str(raw).ok())
                    .filter(|uuid| !uuid.is_nil());
                let audited = audit_layer_blob(
                    self.repo,
                    self.source,
                    &layer.digest,
                    trusted_uuid,
                    self.options.skip_verify,
                )
                .await?;
                self.audited_layers.insert(layer.digest.clone(), audited);
                audited
            }
        };
        ensure!(
            layer.size == 0 || layer.size == size,
            "layer '{}' size mismatch: declared {}, actual {size}",
            layer.digest,
            layer.size
        );
        if let Some(declared) = &layer.uuid {
            ensure!(
                Uuid::parse_str(declared).ok() == Some(uuid),
                "layer '{}' declares UUID {declared}, but stored layer has {uuid}",
                layer.digest
            );
        }
        Ok((size, uuid))
    }

    async fn audit_disk_chain(
        &mut self,
        layers: &mut [LayerRef],
        delta: &mut BTreeMap<Uuid, (Option<Uuid>, String)>,
    ) -> Result<()> {
        let mut managed = Vec::new();
        for layer in layers {
            if let LayerRef::External(ext) = layer {
                if self.managed_url.as_deref() == Some(ext.repo_blob_url.trim_end_matches('/')) {
                    *layer = LayerRef::Managed(ManagedLayerRef {
                        digest: std::mem::take(&mut ext.digest),
                        size: ext.size,
                        uuid: None,
                    });
                }
            }
            if let LayerRef::Managed(m) = layer {
                let (size, uuid) = self.audit_managed_layer(m).await?;
                m.size = size;
                m.uuid = (!uuid.is_nil()).then(|| uuid.to_string());
                managed.push(&*m);
            }
        }
        stage_chain_identities(managed, &self.layer_identities, delta)
    }

    async fn import_snapshot(
        &mut self,
        id: &SnapshotId,
        report: &mut RepositoryImportReport,
    ) -> Result<()> {
        ensure!(
            !self.claimed_snapshot_ids.contains(id),
            "snapshot '{id}' appears multiple times in this batch"
        );
        let id_str = id.to_string();
        let (raw, deleting) = self
            .read_legacy_json(
                &format!("catalog/records/{id_str}.json"),
                "snapshot",
                &id_str,
            )
            .await?;
        if deleting {
            ensure!(self.options.all, "legacy snapshot '{id}' is deleting");
            report.skipped_deleting.push(id.clone());
            return Ok(());
        }
        let mut record = decode_legacy_snapshot_record(raw)
            .with_context(|| format!("parse legacy snapshot '{id}'"))?;
        ensure!(&record.id == id, "legacy snapshot '{id}' has mismatched ID");

        if record.snapshot_type == SnapshotPlacement::Local {
            ensure!(
                self.options.all && self.options.skip_local,
                "snapshot '{id}' is Local; promote it on its owner before importing"
            );
            report.skipped_local.push(id.clone());
            return Ok(());
        }
        if record.manifest.is_none() {
            ensure!(
                self.options.all,
                "snapshot '{id}' is missing committed manifest"
            );
            report.skipped_uncommitted.push(id.clone());
            return Ok(());
        }
        record.validate().map_err(anyhow::Error::msg)?;

        let existing = match self
            .meta
            .get_snapshot(id_str.clone())
            .await
            .context("query SQL snapshot directory")?
            .filter(|entry| &entry.id == id)
        {
            Some(entry) => {
                ensure!(entry.is_visible(), "snapshot '{id}' is retired");
                Some(entry)
            }
            None => None,
        };

        if let Some(alias) = record.alias.as_ref() {
            let bytes = self
                .source
                .read_alias("catalog/aliases", alias.as_ref())
                .await?
                .with_context(|| {
                    format!("legacy alias '{alias}' is missing for snapshot '{id}'")
                })?;
            let bound: SnapshotId = serde_json::from_slice(&bytes)
                .with_context(|| format!("parse legacy alias '{alias}'"))?;
            ensure!(
                bound == *id,
                "legacy alias '{alias}' already points to '{bound}'"
            );
            if let Some(owner) = self
                .claimed_snapshot_aliases
                .get(alias)
                .filter(|owner| *owner != id)
            {
                bail!("legacy alias '{alias}' conflicts with snapshot '{owner}' in this batch");
            }
            if let Some(other) = self
                .meta
                .list_snapshots(agentenv_domain::SnapshotListFilter {
                    alias: Some(alias.to_string()),
                    limit: Some(1),
                    ..Default::default()
                })
                .await
                .context("check SQL snapshot alias")?
                .into_iter()
                .find(|entry| &entry.id != id)
            {
                bail!("SQL alias '{alias}' already points to '{}'", other.id);
            }
        }

        let vm_key = BlobKey::Snapshot(id.clone(), SnapshotFile::VmState);
        let vm_state_size = self
            .repo
            .stat_blob(&vm_key)
            .await?
            .with_context(|| format!("snapshot '{id}' is missing vm_state.bin"))?;
        ensure!(vm_state_size > 0, "snapshot '{id}' has empty vm_state.bin");
        let backend_bytes = self
            .source
            .read_legacy_firecracker_manifest(id)
            .await?
            .with_context(|| format!("snapshot '{id}' is missing firecracker-manifest.json"))?;
        apply_legacy_backend_manifest(
            &backend_bytes,
            record.manifest.as_mut().expect("validated manifest"),
        )?;

        let mut delta = BTreeMap::new();
        for volume in &mut record.config.volume_snapshots {
            self.audit_disk_chain(&mut volume.layers, &mut delta)
                .await?;
        }
        {
            let manifest = record.manifest.as_mut().expect("validated manifest");
            self.audit_disk_chain(&mut manifest.rootfs_layers, &mut delta)
                .await?;
            for CommittedAttachedDrive::Overlaybd { layers, .. } in &mut manifest.attached_drives {
                self.audit_disk_chain(layers, &mut delta).await?;
            }
            for layer in &mut manifest.memory_layers {
                let (size, uuid) = self.audit_managed_layer(layer).await?;
                layer.size = size;
                layer.uuid = (!uuid.is_nil()).then(|| uuid.to_string());
            }
            stage_chain_identities(&manifest.memory_layers, &self.layer_identities, &mut delta)?;
        }

        let needs_promote = existing.as_ref().is_some_and(|entry| {
            matches!(entry.snapshot_placement(), Ok(SnapshotPlacement::Local))
        });
        if let Some(entry) = existing.as_ref() {
            let expected = SnapshotEntry::from_record(&record);
            if needs_promote {
                ensure!(
                    entry.source_kind == expected.source_kind
                        && entry.source_sandbox_id == expected.source_sandbox_id
                        && entry.created_at_unix_ms == expected.created_at_unix_ms,
                    "snapshot '{id}' already exists in SQL as Local with different metadata"
                );
            } else {
                ensure!(
                    entry == &expected,
                    "snapshot '{id}' already exists in SQL with different directory metadata"
                );
            }
        }

        let expected_bytes = encode_snapshot_content(&record)?;
        let content_key = BlobKey::Snapshot(id.clone(), SnapshotFile::Record);
        match self.repo.read_blob(&content_key).await {
            Ok(bytes) if bytes == expected_bytes => {}
            Ok(bytes) => {
                let expected: Value = serde_json::from_slice(&expected_bytes)?;
                let raw_actual: Value = serde_json::from_slice(&bytes)
                    .with_context(|| format!("decode existing snapshot.json for '{id}'"))?;
                let mut actual = raw_actual.clone();
                normalize_zero_layer_sizes(&mut actual, &self.audited_layers);
                ensure!(
                    actual == expected,
                    "existing snapshot.json for '{id}' has different content"
                );
                if raw_actual != expected && !self.options.dry_run {
                    self.repo
                        .put_blob(&content_key, BlobBody::Bytes(expected_bytes))
                        .await?;
                }
            }
            Err(RepositoryError::ArtifactNotFound { .. }) => {
                ensure!(
                    existing.is_none() || needs_promote,
                    "registered snapshot '{id}' is missing snapshot.json"
                );
                if !self.options.dry_run {
                    self.repo
                        .put_blob(&content_key, BlobBody::Bytes(expected_bytes))
                        .await?;
                }
            }
            Err(error) => return Err(error.into()),
        }

        if existing.is_some() && !needs_promote {
            report.reused.push(id.clone());
        } else {
            if !self.options.dry_run {
                if needs_promote {
                    self.meta
                        .promote_snapshot(record.clone(), Vec::new())
                        .await
                        .with_context(|| format!("promote snapshot '{id}'"))?;
                } else {
                    self.meta
                        .register_snapshot(record.clone(), Vec::new())
                        .await
                        .with_context(|| format!("register snapshot '{id}'"))?;
                }
                let still_live = self
                    .source
                    .recheck_snapshot_live(id)
                    .await
                    .with_context(|| format!("recheck legacy snapshot '{id}' after register"))?;
                if !still_live {
                    self.meta
                        .retire_snapshot(id.clone())
                        .await
                        .with_context(|| format!("retire concurrently deleted snapshot '{id}'"))?;
                    bail!("legacy snapshot '{id}' was deleted during import");
                }
            }
            report.imported.push(id.clone());
        }

        self.layer_identities.extend(delta);
        self.claimed_snapshot_ids.insert(id.clone());
        if let Some(alias) = record.alias {
            self.claimed_snapshot_aliases.insert(alias, id.clone());
        }
        Ok(())
    }

    async fn import_volume(
        &mut self,
        volume_id: &str,
        cache: &CacheHead,
        report: &mut ResourceImportReport,
    ) -> Result<()> {
        ensure!(
            is_valid_volume_component(volume_id),
            "invalid legacy volume id '{volume_id}'"
        );
        let (raw, deleting) = self
            .read_legacy_json(
                &format!("volumes/records/{volume_id}.json"),
                "volume",
                volume_id,
            )
            .await?;
        if deleting {
            report.skipped_deleting.push(volume_id.to_owned());
            return Ok(());
        }
        let mut record: VolumeRecord = serde_json::from_value(raw)
            .with_context(|| format!("decode legacy volume '{volume_id}'"))?;
        ensure!(
            record.id == volume_id
                && is_valid_volume_component(&record.name)
                && record.size_mb > 0
                && !(record.mode == VolumeMode::ReadOnly
                    && record.reserved_by_sandbox_id.is_some()),
            "invalid legacy volume metadata for '{volume_id}'"
        );
        if cache.current.as_deref() == Some(record.id.as_str())
            || cache.retired.contains(&record.id)
            || ["aenv-buildkit-work-", "aenv-buildkit-seed-"]
                .iter()
                .any(|p| {
                    record
                        .name
                        .strip_prefix(p)
                        .is_some_and(|s| Uuid::parse_str(s).is_ok())
                })
        {
            return Ok(());
        }
        record.reserved_by_sandbox_id = None;
        record.read_only_mounts.clear();

        let alias_bytes = self
            .source
            .read_alias("volumes/aliases", &record.name)
            .await?
            .with_context(|| format!("legacy volume alias '{}' is missing", record.name))?;
        let bound: String = serde_json::from_slice(&alias_bytes)
            .with_context(|| format!("parse legacy volume alias '{}'", record.name))?;
        ensure!(
            bound == record.id,
            "legacy volume alias '{}' already points to '{bound}'",
            record.name
        );
        ensure!(
            self.claimed_volume_names
                .get(&record.name)
                .is_none_or(|owner| owner == &record.id),
            "legacy volume name '{}' conflicts within batch",
            record.name
        );

        let mut delta = BTreeMap::new();
        self.audit_disk_chain(&mut record.backing_layers, &mut delta)
            .await?;

        let existing = match self
            .meta
            .get_volume(record.id.clone())
            .await
            .context("query SQL volume catalog")?
        {
            Some(existing) if existing.id == record.id => {
                ensure!(
                    existing == record,
                    "volume '{}' already exists in SQL with different metadata",
                    record.id
                );
                true
            }
            Some(other) => bail!(
                "volume ID '{}' collides with volume '{}'",
                record.id,
                other.id
            ),
            None => {
                if let Some(other) = self
                    .meta
                    .get_volume(record.name.clone())
                    .await
                    .context("check SQL volume name")?
                {
                    bail!(
                        "volume name '{}' already belongs to '{}'",
                        record.name,
                        other.id
                    );
                }
                false
            }
        };

        if existing {
            report.reused.push(record.id.clone());
        } else {
            if !self.options.dry_run {
                self.meta
                    .create_volume(record.clone(), None, Vec::new())
                    .await
                    .with_context(|| format!("create volume '{}'", record.id))?;
            }
            report.imported.push(record.id.clone());
        }
        self.layer_identities.extend(delta);
        self.claimed_volume_names
            .insert(record.name, record.id.clone());
        Ok(())
    }

    async fn import_image(
        &mut self,
        digest: &str,
        report: &mut ResourceImportReport,
    ) -> Result<()> {
        ensure!(is_sha256_digest(digest), "invalid image digest '{digest}'");
        let bytes = self
            .source
            .read(&format!("images/descriptions/{digest}.json"))
            .await?
            .with_context(|| format!("legacy published image '{digest}' not found"))?;
        let image = PublishedImage::decode(digest, &bytes)
            .with_context(|| format!("verify legacy published image '{digest}'"))?;

        let mut managed = Vec::with_capacity(image.layers.len());
        for layer in &image.layers {
            let LayerRef::Managed(m) = layer else {
                bail!("published image '{digest}' must only reference managed layers");
            };
            self.audit_managed_layer(m).await?;
            managed.push(m);
        }
        let mut delta = BTreeMap::new();
        stage_chain_identities(managed, &self.layer_identities, &mut delta)?;

        if let Some(existing) = self
            .meta
            .get_image(digest.to_owned())
            .await
            .context("query SQL published image")?
        {
            ensure!(
                existing == image,
                "published image '{digest}' already exists in SQL with different payload"
            );
            report.reused.push(digest.to_owned());
        } else {
            if !self.options.dry_run {
                let stored = self
                    .meta
                    .put_image(image, Vec::new())
                    .await
                    .with_context(|| format!("put published image '{digest}'"))?;
                ensure!(
                    stored == digest,
                    "stored published image digest '{stored}' does not match '{digest}'"
                );
            }
            report.imported.push(digest.to_owned());
        }
        self.layer_identities.extend(delta);
        self.available_images.insert(digest.to_owned());
        Ok(())
    }

    async fn import_image_tag(
        &self,
        raw_tag: &str,
        report: &mut ResourceImportReport,
    ) -> Result<()> {
        let tag =
            ImageTag::parse(raw_tag).with_context(|| format!("parse image tag '{raw_tag}'"))?;
        let bytes = self
            .source
            .read(&format!("images/tags/{}/{}.json", tag.name(), tag.tag()))
            .await?
            .with_context(|| format!("legacy image tag '{tag}' not found"))?;
        let record: ImageTagRecord = serde_json::from_slice(&bytes)
            .with_context(|| format!("parse legacy image tag '{tag}'"))?;
        ensure!(
            is_sha256_digest(&record.image_digest)
                && record.source_manifest_digest.as_deref() != Some(""),
            "legacy image tag '{tag}' has invalid digest fields"
        );
        let target_exists = self.available_images.contains(&record.image_digest)
            || self
                .meta
                .get_image(record.image_digest.clone())
                .await
                .context("verify image tag target in SQL")?
                .is_some();
        ensure!(
            target_exists,
            "legacy image tag '{tag}' references missing published image '{}'",
            record.image_digest
        );

        if let Some((existing, _)) = self
            .meta
            .get_image_tag(tag.clone())
            .await
            .context("query SQL image tag")?
        {
            ensure!(
                existing.image_digest == record.image_digest
                    && existing.source_manifest_digest == record.source_manifest_digest,
                "image tag '{tag}' already exists in SQL pointing to '{}'",
                existing.image_digest
            );
            report.reused.push(raw_tag.to_owned());
        } else {
            if !self.options.dry_run {
                self.meta
                    .put_image_tag(tag, record.image_digest, record.source_manifest_digest)
                    .await
                    .with_context(|| format!("put image tag '{raw_tag}'"))?;
            }
            report.imported.push(raw_tag.to_owned());
        }
        Ok(())
    }

    async fn import_image_build(
        &self,
        raw_id: &str,
        report: &mut ResourceImportReport,
    ) -> Result<()> {
        let id = SnapshotId::parse(raw_id)
            .with_context(|| format!("parse legacy image build ID '{raw_id}'"))?;
        let (raw, deleting) = self
            .read_legacy_json(
                &format!("images/builds/{id}.json"),
                "image build",
                &id.to_string(),
            )
            .await?;
        if deleting {
            report.skipped_deleting.push(raw_id.to_owned());
            return Ok(());
        }
        let legacy: LegacyImageBuildRecord = serde_json::from_value(raw)
            .with_context(|| format!("decode legacy image build '{id}'"))?;
        let parsed_name = ImageName::parse(&legacy.name)
            .with_context(|| format!("invalid image name in legacy build '{id}'"))?;
        ensure!(
            !legacy.tags.is_empty(),
            "legacy image build '{id}' requires at least one tag"
        );
        for tag in &legacy.tags {
            ImageTag::new(&parsed_name, tag)
                .with_context(|| format!("invalid image tag '{tag}' in legacy build '{id}'"))?;
        }
        let target = BuildTarget::Image {
            name: parsed_name.to_string(),
            tags: legacy.tags,
        };

        let (desired_status, desired_digest, desired_error) = match legacy.build.status {
            LegacyBuildStatus::Waiting => (BuildStatus::Waiting, None, None),
            LegacyBuildStatus::Building => (
                BuildStatus::Error,
                None,
                Some(BuildErrorReason::new(
                    "build interrupted during offline migration",
                )),
            ),
            LegacyBuildStatus::Ready => {
                let digest = legacy.image_digest.with_context(|| {
                    format!("ready legacy image build '{id}' is missing imageDigest")
                })?;
                ensure!(
                    is_sha256_digest(&digest),
                    "ready legacy image build '{id}' has invalid imageDigest '{digest}'"
                );
                (BuildStatus::Ready, Some(digest), None)
            }
            LegacyBuildStatus::Error => (
                BuildStatus::Error,
                None,
                Some(
                    legacy
                        .build
                        .error_reason
                        .map(Into::into)
                        .unwrap_or_else(|| BuildErrorReason::new("legacy build failed")),
                ),
            ),
        };

        let existing_status = if let Some(existing) = self
            .meta
            .get_build_job(id.clone())
            .await
            .context("query SQL build job")?
        {
            if existing.target == target
                && existing.status == desired_status
                && existing.result_image_digest == desired_digest
                && existing.error_reason == desired_error
            {
                report.reused.push(raw_id.to_owned());
                return Ok(());
            }
            let resumable_partial = existing.target == target
                && existing.result_image_digest.is_none()
                && existing.error_reason.is_none()
                && (existing.status == BuildStatus::Waiting
                    || (existing.status == BuildStatus::Building
                        && matches!(desired_status, BuildStatus::Ready | BuildStatus::Error)));
            ensure!(
                resumable_partial,
                "build job '{id}' already exists in SQL with different metadata"
            );
            Some(existing.status)
        } else {
            None
        };

        if !self.options.dry_run {
            if existing_status.is_none() {
                self.meta
                    .create_build_job(id.clone(), target)
                    .await
                    .with_context(|| format!("create SQL build job '{id}'"))?;
            }
            match desired_status {
                BuildStatus::Waiting | BuildStatus::Building => {}
                BuildStatus::Ready => {
                    let digest = desired_digest.expect("validated ready digest");
                    self.meta
                        .update_build_job(
                            id.clone(),
                            BuildJobTransition::Finish {
                                image_digest: Some(digest),
                            },
                        )
                        .await
                        .with_context(|| format!("mark imported build job '{id}' ready"))?;
                }
                BuildStatus::Error => {
                    let reason = desired_error.expect("validated error reason");
                    self.meta
                        .update_build_job(id.clone(), BuildJobTransition::Fail { reason })
                        .await
                        .with_context(|| format!("mark imported build job '{id}' failed"))?;
                }
            }
        }
        report.imported.push(raw_id.to_owned());
        Ok(())
    }
}

/// Decodes pre-SQL snapshot JSON formats (flat, nested `metadata`, or `Template` build state).
fn decode_legacy_snapshot_record(mut value: Value) -> serde_json::Result<SnapshotRecord> {
    if let Some(record) = value
        .as_object_mut()
        .filter(|record| !record.contains_key("id"))
    {
        if let Some(Value::Object(mut metadata)) = record.remove("metadata") {
            for field in [
                "id",
                "snapshot_type",
                "owner_node_id",
                "alias",
                "created_at_unix_ms",
                "updated_at_unix_ms",
            ] {
                if let Some(v) = metadata.remove(field) {
                    record.insert(field.into(), v);
                }
            }
            if !record.contains_key("snapshot_type") {
                if let Some(placement) = metadata.remove("placement").filter(|v| !v.is_null()) {
                    record.insert("snapshot_type".into(), placement);
                }
            }
        }
    }
    if let Some(record) = value
        .as_object_mut()
        .filter(|record| !record.contains_key("config"))
    {
        let mut config = serde_json::Map::new();
        for key in ["source", "resources"] {
            if let Some(v) = record.remove(key) {
                config.insert(key.into(), v);
            }
        }
        if let Some(committed) = record.get_mut("committed").and_then(Value::as_object_mut) {
            for key in [
                "context",
                "startup",
                "runtime_versions",
                "virtualization_mode",
                "image_configs",
                "volume_snapshots",
                "custom_extension_params",
            ] {
                if let Some(v) = committed.remove(key) {
                    config.insert(key.into(), v);
                }
            }
        }
        if record.get("committed").is_none_or(Value::is_null)
            && config
                .get("source")
                .and_then(|source| source.get("Template"))
                .is_some()
        {
            config.insert(
                "context".into(),
                serde_json::to_value(agentenv_domain::CommandContext::default())?,
            );
            config.insert(
                "runtime_versions".into(),
                serde_json::to_value(agentenv_domain::SnapshotRuntimeVersions::default())?,
            );
        }
        if record.get("snapshot_type").and_then(Value::as_str) == Some("local") {
            record.insert("committed".into(), Value::Null);
        }
        record.insert("config".into(), Value::Object(config));
    }
    if let Some(record) = value.as_object_mut() {
        if let Some(config) = record.get_mut("config").and_then(Value::as_object_mut) {
            if config
                .get("source")
                .and_then(Value::as_object)
                .is_some_and(|map| map.len() == 1 && map.contains_key("Template"))
            {
                config.insert("source".into(), Value::String("Template".into()));
            }
        }
        if !record.contains_key("manifest") {
            let committed = record.remove("committed").unwrap_or(Value::Null);
            record.insert("manifest".into(), committed);
        }
    }
    serde_json::from_value(value)
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LegacyImageBuildRecord {
    name: String,
    tags: Vec<String>,
    build: LegacyBuildInfo,
    #[serde(default)]
    image_digest: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
struct LegacyBuildInfo {
    status: LegacyBuildStatus,
    #[serde(default)]
    error_reason: Option<LegacyBuildErrorReason>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
enum LegacyBuildStatus {
    #[serde(alias = "waiting")]
    Waiting,
    #[serde(alias = "building")]
    Building,
    #[serde(alias = "ready")]
    Ready,
    #[serde(alias = "error")]
    Error,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(untagged)]
enum LegacyBuildErrorReason {
    Structured {
        message: String,
        #[serde(default)]
        step: Option<String>,
    },
    Message(String),
}

impl From<LegacyBuildErrorReason> for BuildErrorReason {
    fn from(value: LegacyBuildErrorReason) -> Self {
        match value {
            LegacyBuildErrorReason::Structured { message, step } => Self { message, step },
            LegacyBuildErrorReason::Message(message) => Self::new(message),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LegacyBackendManifest {
    version: u32,
    #[serde(default = "default_legacy_backend")]
    backend: String,
    memory: LegacyImageSize,
    rootfs: LegacyImageSize,
    #[serde(default)]
    attached_drives: Vec<LegacyAttachedDrive>,
    #[serde(default)]
    volume_drive_slots: usize,
    #[serde(default)]
    physical_extra_drive_count: usize,
}

fn default_legacy_backend() -> String {
    agentenv_domain::FIRECRACKER_BACKEND.to_string()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LegacyImageSize {
    virtual_size: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LegacyAttachedDrive {
    drive_id: String,
    read_only: bool,
    virtual_size: u64,
}

fn apply_legacy_backend_manifest(bytes: &[u8], committed: &mut SnapshotManifest) -> Result<()> {
    let raw: Value = serde_json::from_slice(bytes).context("decode firecracker-manifest.json")?;
    ensure!(
        raw.get("guest")
            .is_none_or(|g| g.get("os").and_then(Value::as_str) == Some("linux")),
        "only Linux Firecracker snapshots can be imported"
    );
    let manifest: LegacyBackendManifest =
        serde_json::from_value(raw).context("decode firecracker-manifest.json")?;
    ensure!(
        manifest.version == 1,
        "unsupported backend manifest version"
    );
    ensure!(
        manifest.backend == agentenv_domain::FIRECRACKER_BACKEND,
        "unsupported snapshot backend"
    );
    ensure!(
        manifest.memory.virtual_size > 0
            && !committed.memory_layers.is_empty()
            && manifest.rootfs.virtual_size > 0
            && !committed.rootfs_layers.is_empty(),
        "missing memory or rootfs image"
    );
    ensure!(
        manifest.attached_drives.len() == committed.attached_drives.len(),
        "attached drive count differs from the legacy record"
    );
    let mut seen = BTreeSet::new();
    for (artifact, drive) in manifest
        .attached_drives
        .iter()
        .zip(&committed.attached_drives)
    {
        let CommittedAttachedDrive::Overlaybd {
            drive_id,
            layers,
            read_only,
            virtual_size,
            ..
        } = drive;
        ensure!(
            seen.insert(drive_id)
                && artifact.drive_id == *drive_id
                && artifact.read_only == *read_only
                && artifact.virtual_size == *virtual_size
                && *virtual_size > 0
                && !layers.is_empty(),
            "invalid attached drive '{drive_id}'"
        );
    }
    committed.backend = manifest.backend;
    committed.memory_virtual_size = manifest.memory.virtual_size;
    committed.rootfs_virtual_size = manifest.rootfs.virtual_size;
    committed.volume_drive_slots = manifest.volume_drive_slots;
    committed.physical_extra_drive_count = manifest.physical_extra_drive_count;
    Ok(())
}

fn stage_chain_identities<'a>(
    chain: impl IntoIterator<Item = &'a ManagedLayerRef>,
    committed: &HashMap<Uuid, (Option<Uuid>, String)>,
    delta: &mut BTreeMap<Uuid, (Option<Uuid>, String)>,
) -> Result<()> {
    let mut parent: Option<Uuid> = None;
    for layer in chain {
        let uuid = layer.directory_uuid().map_err(anyhow::Error::msg)?;
        let legacy = layer
            .uuid
            .as_deref()
            .is_none_or(|value| Uuid::parse_str(value).is_ok_and(|parsed| parsed.is_nil()));
        let predecessor = if legacy { None } else { parent };
        if let Some((existing_parent, existing_digest)) =
            delta.get(&uuid).or_else(|| committed.get(&uuid))
        {
            ensure!(
                *existing_parent == predecessor && existing_digest == &layer.digest,
                "managed layer '{uuid}' has conflicting lineage or digest across imported resources"
            );
        } else {
            delta.insert(uuid, (predecessor, layer.digest.clone()));
        }
        if !legacy {
            parent = Some(uuid);
        }
    }
    Ok(())
}

fn normalize_zero_layer_sizes(content: &mut Value, audited: &HashMap<String, (u64, Uuid)>) {
    let fill = |layers: Option<&mut Value>, wrapped: bool| {
        let Some(items) = layers.and_then(Value::as_array_mut) else {
            return;
        };
        for item in items {
            let target = if wrapped {
                item.get_mut("Managed")
            } else {
                Some(item)
            };
            let Some(obj) = target.and_then(Value::as_object_mut) else {
                continue;
            };
            if obj.get("size").and_then(Value::as_u64) == Some(0) {
                if let Some(&(actual, _)) = obj
                    .get("digest")
                    .and_then(Value::as_str)
                    .and_then(|digest| audited.get(digest))
                {
                    obj.insert("size".into(), json!(actual));
                }
            }
        }
    };
    if let Some(volumes) = content
        .pointer_mut("/config/volume_snapshots")
        .and_then(Value::as_array_mut)
    {
        for volume in volumes {
            fill(volume.get_mut("layers"), true);
        }
    }
    fill(content.pointer_mut("/manifest/rootfs_layers"), true);
    fill(content.pointer_mut("/manifest/memory_layers"), false);
    if let Some(drives) = content
        .pointer_mut("/manifest/attached_drives")
        .and_then(Value::as_array_mut)
    {
        for drive in drives {
            fill(drive.pointer_mut("/Overlaybd/layers"), true);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repository::LayerRole;
    use crate::snapshot::{SnapshotSource, SnapshotSourceKind};
    use agentenv_domain::{SnapshotVolume, VolumeStatus};
    use agentenv_metadata::transport;
    use overlaybd::{
        backend::local::LocalFile,
        index_file::{create_file_rw, LayerInfo},
        virtual_file::VirtualFile,
    };

    fn write_doc(root: &Path, rel: &str, bytes: &[u8]) -> Result<()> {
        let path = root.join(rel);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(path, bytes)?;
        Ok(())
    }

    async fn store_layer(
        repo: &PosixFsRepository,
        dir: &Path,
        name: &str,
        role: LayerRole,
        uuid_override: Option<Uuid>,
    ) -> Result<ManagedLayerRef> {
        let path = dir.join(name);
        let mut info = LayerInfo::new(
            Arc::new(LocalFile::new(&path)?),
            Some(Arc::new(LocalFile::new(dir.join(format!("{name}.index")))?)),
            4 * 1024 * 1024,
        );
        if let Some(uuid) = uuid_override {
            info.uuid = uuid;
        }
        let uuid = info.uuid;
        let layer = create_file_rw(info).await?;
        let mut block = [0xA5u8; 4096];
        block[..name.len()].copy_from_slice(name.as_bytes());
        layer.write_at(4096, &block).await?;
        layer.close_seal().await?;
        let bytes = fs::read(&path)?;
        let digest = crate::digest::sha256_digest(&bytes);
        repo.put_layer(&digest, BlobBody::File(&path), role).await?;
        Ok(ManagedLayerRef {
            digest,
            size: bytes.len() as u64,
            uuid: (!uuid.is_nil()).then(|| uuid.to_string()),
        })
    }

    async fn seed_legacy(
        repo: &PosixFsRepository,
        root: &Path,
        id: &SnapshotId,
        alias: Option<&str>,
        source: Value,
        rootfs: &ManagedLayerRef,
        memory: &ManagedLayerRef,
    ) -> Result<()> {
        let backend = json!({
            "version": 1, "backend": "firecracker", "vmState": {}, "vsock": true,
            "memory": {"virtualSize": 4194304}, "rootfs": {"virtualSize": 4194304}, "attachedDrives": [],
        });
        let legacy = json!({
            "id": id, "alias": alias, "source": source,
            "created_at_unix_ms": 1, "updated_at_unix_ms": 2,
            "resources": {"cpu_count": 1, "memory_mib": 128, "disk_size_mib": 1024},
            "committed": {
                "context": {"workdir": "/", "env_vars": {}},
                "runtime_versions": {"kernel_version": "k", "firecracker_version": "v", "envd_version": "e"},
                "attached_drives": [],
                "memory_layers": [{"digest": memory.digest, "size": memory.size}],
                "rootfs_layers": [{"Managed": {"digest": rootfs.digest, "size": 0}}],
            },
        });
        repo.put_blob(
            &BlobKey::Snapshot(id.clone(), SnapshotFile::VmState),
            BlobBody::Bytes(b"state".to_vec()),
        )
        .await?;
        write_doc(
            root,
            &format!(
                "{}/firecracker-manifest.json",
                agentenv_domain::posix_snapshot_dir(id)
            ),
            &serde_json::to_vec(&backend)?,
        )?;
        write_doc(
            root,
            &format!("catalog/records/{id}.json"),
            &serde_json::to_vec(&legacy)?,
        )?;
        if let Some(alias) = alias {
            write_doc(
                root,
                &format!("catalog/aliases/{alias}"),
                &serde_json::to_vec(id)?,
            )?;
        }
        Ok(())
    }

    fn sandbox_record() -> SnapshotRecord {
        let mut record = SnapshotRecord::mock_ready(SnapshotManifest::default());
        record.config.source = SnapshotSource::Sandbox {
            source_sandbox_id: "original".into(),
            source_sandbox_metadata: None,
        };
        record
    }

    #[tokio::test]
    async fn imports_legacy_repository_idempotently_and_enforces_guardrails() -> Result<()> {
        let (a, b) = (SnapshotId::generate(), SnapshotId::generate());
        assert_eq!(
            parse_snapshot_ids([
                format!("aenv-snapshot-{a}").as_str(),
                b.to_string().as_str(),
                a.to_string().as_str(),
            ])?,
            vec![a, b]
        );
        assert!(parse_snapshot_ids(std::iter::empty()).is_err());

        let tmp = tempfile::tempdir()?;
        let repo_root = tmp.path().join("repository");
        let repo = PosixFsRepository::new(repo_root.clone());
        let source = LegacySource::Posix(repo_root.clone());
        let mut import_config = AppConfig::default();
        import_config.backend.posix_fs = Some(crate::cfg::PosixFsBackendConfig {
            snapshot_store: tmp.path().to_path_buf(),
        });

        let rootfs = store_layer(&repo, tmp.path(), "rootfs", LayerRole::Rootfs, None).await?;
        let zero_uuid = store_layer(
            &repo,
            tmp.path(),
            "zero-uuid",
            LayerRole::Rootfs,
            Some(Uuid::nil()),
        )
        .await?;
        let memory = store_layer(&repo, tmp.path(), "memory", LayerRole::Memory, None).await?;
        let vol_layer = store_layer(
            &repo,
            tmp.path(),
            "vol-layer",
            LayerRole::AttachedDrive,
            None,
        )
        .await?;
        let img_layer =
            store_layer(&repo, tmp.path(), "img-layer", LayerRole::Rootfs, None).await?;

        let (server, _) = crate::metadata::test_meta(tmp.path()).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let rpc = tokio::spawn(transport::serve_tcp(listener, server.clone(), async move {
            let _ = stop_rx.await;
            Ok(())
        }));
        let meta = transport::connect(&addr.to_string()).await?;
        let sbx_src = || json!({"Sandbox": {"source_sandbox_id": "original"}});
        let import_one = |id: &SnapshotId| {
            let id = id.clone();
            let (repo, source, meta) = (&repo, &source, &meta);
            async move { import_repository(repo, source, meta, &[id], ImportOptions::default()).await }
        };
        let import_all = |dry_run: bool, skip_verify: bool| {
            import_from_config(
                &import_config,
                &meta,
                &[],
                ImportOptions {
                    all: true,
                    dry_run,
                    skip_local: true,
                    skip_verify,
                },
            )
        };

        let unrelated = sandbox_record();
        server.register_snapshot(unrelated.clone(), &[]).await?;
        let pin_id = Uuid::now_v7();
        server
            .register_pin(
                agentenv_domain::ResourceKind::Snapshot,
                &unrelated.id.to_string(),
                pin_id,
                Some("node-a".into()),
            )
            .await?;

        // 1. Targeted import (zero-UUID rootfs + volume_snapshots size=0) + idempotent rerun.
        let (selected, unselected) = (SnapshotId::generate(), SnapshotId::generate());
        seed_legacy(
            &repo,
            &repo_root,
            &selected,
            Some("kept"),
            sbx_src(),
            &zero_uuid,
            &memory,
        )
        .await?;
        let sel_rel = format!("catalog/records/{selected}.json");
        let mut sel_raw: Value = serde_json::from_slice(&source.read(&sel_rel).await?.unwrap())?;
        sel_raw["committed"]["volume_snapshots"] = serde_json::to_value(vec![SnapshotVolume {
            mount_path: "/data".into(),
            mode: VolumeMode::ReadOnly,
            size_mb: 64,
            layers: vec![LayerRef::Managed(ManagedLayerRef {
                digest: vol_layer.digest.clone(),
                size: 0,
                uuid: None,
            })],
        }])?;
        write_doc(&repo_root, &sel_rel, &serde_json::to_vec(&sel_raw)?)?;
        seed_legacy(
            &repo,
            &repo_root,
            &unselected,
            None,
            sbx_src(),
            &rootfs,
            &memory,
        )
        .await?;

        let report = import_one(&selected).await?;
        assert!(!report.has_failures() && report.imported == vec![selected.clone()]);
        assert_eq!(server.get_snapshot("kept").await?.unwrap().id, selected);
        assert!(server
            .get_snapshot(&unselected.to_string())
            .await?
            .is_none());
        let content: Value = serde_json::from_slice(
            &repo
                .read_blob(&BlobKey::Snapshot(selected.clone(), SnapshotFile::Record))
                .await?,
        )?;
        assert_eq!(
            content["manifest"]["rootfs_layers"],
            json!([{"Managed": zero_uuid}])
        );
        assert_eq!(import_one(&selected).await?.reused, vec![selected.clone()]);

        // 2. Half-promoted Local SQL row + zero-size snapshot.json normalization vs drift.
        let repaired_id = SnapshotId::generate();
        let mut local_sql = sandbox_record();
        local_sql.id = repaired_id.clone();
        local_sql.snapshot_type = SnapshotPlacement::Local;
        local_sql.owner_node_id = Some("node-1".into());
        local_sql.manifest = None;
        local_sql.created_at_unix_ms = 1;
        local_sql.updated_at_unix_ms = 1;
        server.register_snapshot(local_sql, &[]).await?;
        seed_legacy(
            &repo,
            &repo_root,
            &repaired_id,
            Some("repaired"),
            sbx_src(),
            &rootfs,
            &memory,
        )
        .await?;
        let mut zero_size_doc = content.clone();
        zero_size_doc["config"]["volume_snapshots"] = json!([]);
        zero_size_doc["manifest"]["rootfs_layers"] = json!([{"Managed": {
            "digest": rootfs.digest, "size": 0, "uuid": rootfs.uuid
        }}]);
        let repaired_blob = BlobKey::Snapshot(repaired_id.clone(), SnapshotFile::Record);
        repo.put_blob(
            &repaired_blob,
            BlobBody::Bytes(serde_json::to_vec(&zero_size_doc)?),
        )
        .await?;
        assert_eq!(
            import_one(&repaired_id).await?.imported,
            vec![repaired_id.clone()]
        );
        zero_size_doc["manifest"]["rootfs_layers"][0]["Managed"]["size"] = json!(1);
        repo.put_blob(
            &repaired_blob,
            BlobBody::Bytes(serde_json::to_vec(&zero_size_doc)?),
        )
        .await?;
        assert!(import_one(&repaired_id).await?.failed[&repaired_id].contains("different content"));
        zero_size_doc["manifest"]["rootfs_layers"][0]["Managed"]["size"] = json!(rootfs.size);
        repo.put_blob(
            &repaired_blob,
            BlobBody::Bytes(serde_json::to_vec(&zero_size_doc)?),
        )
        .await?;

        // 3. Guardrails: retired SQL ID, concurrent legacy delete during import.
        let retired = sandbox_record();
        let retired_id = retired.id.clone();
        server.register_snapshot(retired, &[]).await?;
        server.retire_snapshot(retired_id.clone()).await?;
        seed_legacy(
            &repo,
            &repo_root,
            &retired_id,
            None,
            sbx_src(),
            &rootfs,
            &memory,
        )
        .await?;
        assert!(import_one(&retired_id).await?.failed[&retired_id].contains("is retired"));
        fs::remove_file(repo_root.join(format!("catalog/records/{retired_id}.json")))?;

        // 4. Full-repository --all --dry-run -> real --all --skip-local -> idempotent rerun.
        let template_id = SnapshotId::generate();
        seed_legacy(
            &repo,
            &repo_root,
            &template_id,
            Some("python-tpl"),
            json!({"Template": {"build": {"status": "ready"}}}),
            &rootfs,
            &memory,
        )
        .await?;
        let uncommitted_id = SnapshotId::generate();
        write_doc(
            &repo_root,
            &format!("catalog/records/{uncommitted_id}.json"),
            &serde_json::to_vec(&json!({
                "id": uncommitted_id, "alias": null,
                "source": {"Template": {"build": {"status": "building"}}},
                "created_at_unix_ms": 1, "updated_at_unix_ms": 2,
                "resources": {"cpu_count": 1, "memory_mib": 128, "disk_size_mib": 1024},
                "committed": null,
            }))?,
        )?;
        let mut local = sandbox_record();
        local.snapshot_type = SnapshotPlacement::Local;
        local.owner_node_id = Some("node-1".into());
        local.manifest = None;
        let local_id = local.id.clone();
        write_doc(
            &repo_root,
            &format!("catalog/records/{local_id}.json"),
            &serde_json::to_vec(&local)?,
        )?;
        let deleting_id = SnapshotId::generate();
        write_doc(
            &repo_root,
            &format!("catalog/records/{deleting_id}.json"),
            &serde_json::to_vec(&json!({"id": deleting_id, "deleting": true}))?,
        )?;

        let work_vol_name = format!("aenv-buildkit-work-{}", SnapshotId::generate());
        for (id, name, mode, deleting) in [
            ("vol_user", "app-data", VolumeMode::Exclusive, false),
            ("vol_seed", "cache-seed", VolumeMode::ReadOnly, false),
            ("vol_retired", "cache-old", VolumeMode::ReadOnly, false),
            (
                "vol_work",
                work_vol_name.as_str(),
                VolumeMode::Exclusive,
                false,
            ),
            ("vol_gone", "gone-data", VolumeMode::Exclusive, true),
        ] {
            let mut val = serde_json::to_value(VolumeRecord {
                id: id.into(),
                name: name.into(),
                mode,
                size_mb: 128,
                status: VolumeStatus::Ready,
                reserved_by_sandbox_id: None,
                backing_layers: vec![LayerRef::Managed(ManagedLayerRef {
                    digest: vol_layer.digest.clone(),
                    size: 0,
                    uuid: None,
                })],
                read_only_mounts: Vec::new(),
            })?;
            if deleting {
                val["deleting"] = json!(true);
            }
            write_doc(
                &repo_root,
                &format!("volumes/records/{id}.json"),
                &serde_json::to_vec(&val)?,
            )?;
            if !deleting {
                write_doc(
                    &repo_root,
                    &format!("volumes/aliases/{name}"),
                    &serde_json::to_vec(id)?,
                )?;
            }
        }
        write_doc(
            &repo_root,
            "template-build/cache-head.json",
            &serde_json::to_vec(&json!({"current": "vol_seed", "retired": ["vol_retired"]}))?,
        )?;

        let image = PublishedImage::new(
            "amd64".into(),
            vec![LayerRef::Managed(ManagedLayerRef {
                digest: img_layer.digest.clone(),
                size: img_layer.size,
                uuid: None,
            })],
            json!({"Cmd": ["/bin/sh"]}),
        );
        let (image_digest, image_bytes) = image.encode()?;
        write_doc(
            &repo_root,
            &format!("images/descriptions/{image_digest}.json"),
            &image_bytes,
        )?;
        let pulled_tag = ImageTag::parse("docker.io/library/python:3.12")?;
        for (tag, src_manifest) in [
            (ImageTag::parse("web:v1")?, None),
            (pulled_tag.clone(), Some("sha256:manifest123".to_owned())),
        ] {
            write_doc(
                &repo_root,
                &format!("images/tags/{}/{}.json", tag.name(), tag.tag()),
                &serde_json::to_vec(&json!({
                    "imageDigest": image_digest,
                    "sourceManifestDigest": src_manifest,
                }))?,
            )?;
        }

        let ready_build_id = SnapshotId::generate();
        let failed_build_id = SnapshotId::generate();
        let interrupted_build_id = SnapshotId::generate();
        for (id, tag, status, err_reason, digest) in [
            (
                &ready_build_id,
                "v1",
                "Ready",
                Value::Null,
                json!(image_digest),
            ),
            (
                &failed_build_id,
                "broken",
                "Error",
                json!("legacy string error"),
                Value::Null,
            ),
            (
                &interrupted_build_id,
                "wip",
                "Building",
                Value::Null,
                Value::Null,
            ),
        ] {
            write_doc(
                &repo_root,
                &format!("images/builds/{id}.json"),
                &serde_json::to_vec(&json!({
                    "name": "web",
                    "tags": [tag],
                    "build": {"status": status, "started_at_unix_ms": 10, "error_reason": err_reason},
                    "imageDigest": digest,
                }))?,
            )?;
        }

        let dry = import_all(true, false).await?;
        assert!(dry.dry_run && !dry.has_failures(), "{dry:?}");
        assert_eq!(dry.skipped_local, vec![local_id]);
        assert_eq!(dry.skipped_uncommitted, vec![uncommitted_id]);
        assert_eq!(dry.skipped_deleting, vec![deleting_id]);
        assert_eq!(dry.volumes.imported, vec!["vol_user"]);
        assert!(server.get_snapshot("python-tpl").await?.is_none());

        assert!(!import_all(false, false).await?.has_failures());
        assert_eq!(
            server
                .get_snapshot("python-tpl")
                .await?
                .unwrap()
                .source_kind,
            SnapshotSourceKind::Template
        );
        assert!(server.get_volume("vol_user").await?.is_some());
        for skipped_vol in ["vol_seed", "vol_retired", "vol_work"] {
            assert!(server.get_volume(skipped_vol).await?.is_none());
        }
        assert_eq!(server.get_image(&image_digest).await?.unwrap(), image);
        assert_eq!(
            server
                .get_image_tag(&pulled_tag)
                .await?
                .unwrap()
                .0
                .source_manifest_digest
                .as_deref(),
            Some("sha256:manifest123")
        );
        assert_eq!(
            server.get_build_job(&ready_build_id).await?.unwrap().status,
            BuildStatus::Ready
        );
        assert_eq!(
            server
                .get_build_job(&failed_build_id)
                .await?
                .unwrap()
                .error_reason,
            Some(BuildErrorReason::new("legacy string error"))
        );
        assert_eq!(
            server
                .get_build_job(&interrupted_build_id)
                .await?
                .unwrap()
                .status,
            BuildStatus::Error
        );

        let rerun = import_all(false, false).await?;
        assert!(!rerun.has_failures() && rerun.imported.is_empty() && rerun.reused.len() == 4);

        // 5. Dangling image tag & corrupted layer bytes fail digest verification; --skip-verify skips hashing while still probing trailer UUID and checking existence.
        write_doc(
            &repo_root,
            "images/tags/orphan/v1.json",
            &serde_json::to_vec(&ImageTagRecord {
                image_digest: crate::digest::sha256_digest(b"missing"),
                source_manifest_digest: None,
            })?,
        )?;
        let BlobLocation::Local(layer_path) =
            repo.locate_blob(&BlobKey::Layer(rootfs.digest.clone()))?
        else {
            panic!("expected local path");
        };
        let mut raw_layer = fs::read(&layer_path)?;
        raw_layer[0] ^= 0xFF;
        fs::remove_file(&layer_path)?;
        fs::write(&layer_path, raw_layer)?;
        let corrupted = import_all(true, false).await?;
        assert!(corrupted.image_tags.failed["orphan:v1"].contains("missing published image"));
        assert!(corrupted.failed[&template_id].contains("digest mismatch"));
        let skipped_verify = import_all(true, true).await?;
        assert!(skipped_verify.image_tags.failed["orphan:v1"].contains("missing published image"));
        assert!(!skipped_verify.failed.contains_key(&template_id));
        assert!(skipped_verify.reused.contains(&template_id));
        fs::remove_file(&layer_path)?;
        let missing_layer = import_all(true, true).await?;
        assert!(missing_layer.failed[&template_id].contains("missing managed layer"));

        server.retire_snapshot(unrelated.id.clone()).await?;
        server
            .register_pin(
                agentenv_domain::ResourceKind::Snapshot,
                &unrelated.id.to_string(),
                pin_id,
                Some("node-a".into()),
            )
            .await?;

        drop(meta);
        let _ = stop_tx.send(());
        rpc.await??;
        server.close().await;
        Ok(())
    }
}

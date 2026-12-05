//! Offline migration of pre-SQL POSIX and OSS repository catalogs into SQL
//! metadata (`server snapshot import`).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs;
use std::future::Future;
use std::io::IsTerminal;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use agentenv_domain::{
    is_sha256_digest, is_valid_volume_component, BuildErrorReason, BuildJobTransition, BuildStatus,
    BuildTarget, ImageName, ImageTag, ImageTagRecord, PublishedImage, VolumeMode, VolumeRecord,
};
use agentenv_metadata::{MetaClient, SnapshotEntry};
use anyhow::{bail, ensure, Context, Result};
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, StreamExt};
use indicatif::{ProgressBar, ProgressDrawTarget, ProgressState, ProgressStyle};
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

pub const DEFAULT_IMPORT_CONCURRENCY: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ImportOptions {
    pub all: bool,
    pub dry_run: bool,
    pub skip_local: bool,
    pub skip_verify: bool,
    pub concurrency: usize,
    pub show_progress: bool,
}

impl Default for ImportOptions {
    fn default() -> Self {
        Self {
            all: false,
            dry_run: false,
            skip_local: false,
            skip_verify: false,
            concurrency: DEFAULT_IMPORT_CONCURRENCY,
            show_progress: false,
        }
    }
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

    fn progress_summary(&self) -> String {
        let imported = self.imported.len()
            + self.volumes.imported.len()
            + self.images.imported.len()
            + self.image_tags.imported.len()
            + self.image_builds.imported.len();
        let reused = self.reused.len()
            + self.volumes.reused.len()
            + self.images.reused.len()
            + self.image_tags.reused.len()
            + self.image_builds.reused.len();
        let skipped = self.skipped_local.len()
            + self.skipped_uncommitted.len()
            + self.skipped_deleting.len()
            + self.volumes.skipped_deleting.len()
            + self.image_builds.skipped_deleting.len();
        let failed = self.failed.len()
            + self.volumes.failed.len()
            + self.images.failed.len()
            + self.image_tags.failed.len()
            + self.image_builds.failed.len();
        format!("imported={imported} reused={reused} skipped={skipped} failed={failed}")
    }
}

struct ProgressGuard(ProgressBar);

impl Deref for ProgressGuard {
    type Target = ProgressBar;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Drop for ProgressGuard {
    fn drop(&mut self) {
        self.0.finish_and_clear();
    }
}

struct ImportProgress {
    enabled: bool,
    tty: bool,
}

impl ImportProgress {
    const ITEMS_TEMPLATE: &'static str =
        "{prefix:.bold} [{wide_bar:.cyan/blue}] {pos}/{len} ({rate}) ETA {eta} {msg}";
    const BYTES_TEMPLATE: &'static str =
        "{prefix:.bold} [{wide_bar:.cyan/blue}] {bytes}/{total_bytes} {bytes_per_sec} ETA {eta} {msg}";

    fn new(enabled: bool) -> Self {
        let tty = enabled
            && std::io::stderr().is_terminal()
            && std::env::var_os("TERM").is_none_or(|term| term != "dumb");
        Self { enabled, tty }
    }

    fn spinner(&self, message: &str) -> ProgressGuard {
        if !self.tty {
            self.note(format!("{message}..."));
            return ProgressGuard(ProgressBar::hidden());
        }
        let bar = ProgressBar::with_draw_target(None, ProgressDrawTarget::stderr_with_hz(10));
        bar.set_style(
            ProgressStyle::with_template("{spinner:.cyan} {msg} [{elapsed_precise}]")
                .expect("valid spinner template"),
        );
        bar.set_message(message.to_owned());
        bar.enable_steady_tick(Duration::from_millis(100));
        ProgressGuard(bar)
    }

    fn make_bar(&self, total: u64, prefix: &'static str, template: &'static str) -> ProgressGuard {
        if !self.tty || total == 0 {
            return ProgressGuard(ProgressBar::hidden());
        }
        let bar =
            ProgressBar::with_draw_target(Some(total), ProgressDrawTarget::stderr_with_hz(10));
        bar.set_style(
            ProgressStyle::with_template(template)
                .expect("valid progress template")
                .with_key(
                    "rate",
                    |state: &ProgressState, w: &mut dyn std::fmt::Write| {
                        let _ = write!(w, "{:.1}/s", state.per_sec());
                    },
                )
                .progress_chars("=>-"),
        );
        bar.set_prefix(prefix);
        bar.enable_steady_tick(Duration::from_millis(100));
        ProgressGuard(bar)
    }

    fn items_bar(&self, prefix: &'static str, total: u64) -> ProgressGuard {
        self.make_bar(total, prefix, Self::ITEMS_TEMPLATE)
    }

    fn bytes_bar(&self, prefix: &'static str, total_bytes: u64) -> ProgressGuard {
        self.make_bar(total_bytes, prefix, Self::BYTES_TEMPLATE)
    }

    fn note(&self, line: impl AsRef<str>) {
        if self.enabled {
            eprintln!("{}", line.as_ref());
        }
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
        let mut rels = match self {
            Self::Posix(root) => {
                let root = root.clone();
                task::spawn_blocking(move || -> RepositoryResult<Vec<String>> {
                    let mut entries = Vec::new();
                    collect_posix_files(&root.join(prefix), "", nested_tags, &mut entries)?;
                    Ok(entries)
                })
                .await
                .context("join legacy directory scan")??
            }
            Self::Oss(client) => client
                .list_keys_recursive(prefix)
                .await
                .with_context(|| format!("list '{prefix}'"))?
                .into_iter()
                .filter_map(|key| key.strip_prefix(prefix).map(str::to_owned))
                .collect(),
        };
        rels.sort_unstable();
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

async fn map_buffered<'a, T, U, F, Fut>(
    items: &'a [T],
    concurrency: usize,
    bar: &'a ProgressBar,
    f: F,
) -> Vec<(T, U)>
where
    T: Clone,
    F: Fn(&'a T) -> Fut,
    Fut: Future<Output = U>,
{
    stream::iter(items)
        .map(|item| {
            let fut = f(item);
            async move {
                let out = fut.await;
                bar.inc(1);
                (item.clone(), out)
            }
        })
        .buffered(concurrency)
        .collect()
        .await
}

async fn import_repository(
    repository: &dyn Repository,
    source: &LegacySource,
    meta: &MetaClient,
    ids: &[SnapshotId],
    options: ImportOptions,
) -> Result<RepositoryImportReport> {
    ensure!(options.concurrency > 0, "--concurrency must be at least 1");
    if options.all {
        ensure!(
            ids.is_empty(),
            "--all cannot be combined with explicit snapshot IDs"
        );
    } else {
        ensure!(!options.skip_local, "--skip-local requires --all");
    }

    let started = Instant::now();
    let progress = ImportProgress::new(options.show_progress);
    let concurrency = options.concurrency;
    let mut importer = Importer::new(repository, source, meta, options);
    let mut report = RepositoryImportReport {
        dry_run: options.dry_run,
        ..RepositoryImportReport::default()
    };

    let catalog = {
        let _discover = progress.spinner("Discovering legacy resources");
        discover_legacy_catalog(source, ids, options.all).await?
    };
    if options.all {
        progress.note(format!(
            "Discovered {} snapshots, {} volumes, {} images, {} tags, {} builds",
            catalog.snapshot_ids.len(),
            catalog.volume_ids.len(),
            catalog.image_digests.len(),
            catalog.image_tags.len(),
            catalog.image_builds.len(),
        ));
    } else {
        progress.note(format!(
            "Preparing {} targeted snapshots",
            catalog.snapshot_ids.len()
        ));
    }

    let prepare_total = (catalog.snapshot_ids.len()
        + catalog.volume_ids.len()
        + catalog.image_digests.len()) as u64;
    let prepare_bar = progress.items_bar("Metadata", prepare_total);

    let prepared_snapshots = map_buffered(&catalog.snapshot_ids, concurrency, &prepare_bar, |id| {
        importer.prepare_snapshot(id)
    })
    .await;
    let prepared_volumes = map_buffered(&catalog.volume_ids, concurrency, &prepare_bar, |id| {
        importer.prepare_volume(id, &catalog.cache)
    })
    .await;
    let prepared_images = map_buffered(
        &catalog.image_digests,
        concurrency,
        &prepare_bar,
        |digest| importer.prepare_image(digest),
    )
    .await;
    drop(prepare_bar);

    let mut unique_layers = BTreeMap::new();
    for (_, result) in &prepared_snapshots {
        if let Ok(PreparedSnapshot::Ready(ready)) = result {
            collect_managed_layers(
                ready.record.managed_layer_chains().into_iter().flatten(),
                &mut unique_layers,
            );
        }
    }
    for (_, result) in &prepared_volumes {
        if let Ok(PreparedVolume::Ready(ready)) = result {
            collect_managed_layers(
                managed_refs(&ready.record.backing_layers),
                &mut unique_layers,
            );
        }
    }
    for (_, result) in &prepared_images {
        if let Ok(prepared) = result {
            collect_managed_layers(managed_refs(&prepared.image.layers), &mut unique_layers);
        }
    }

    importer.audited_layers = audit_unique_layers(
        repository,
        source,
        unique_layers,
        options.skip_verify,
        concurrency,
        &progress,
    )
    .await;

    let apply_total = (prepared_snapshots.len()
        + prepared_volumes.len()
        + prepared_images.len()
        + catalog.image_tags.len()
        + catalog.image_builds.len()) as u64;
    let apply_prefix = if options.dry_run {
        "Dry-run "
    } else {
        "Import  "
    };
    let apply_bar = progress.items_bar(apply_prefix, apply_total);

    let mut pending_snapshots = Vec::new();
    for (id, prepared) in prepared_snapshots {
        let mut finished = true;
        match prepared {
            Ok(PreparedSnapshot::SkipDeleting) => report.skipped_deleting.push(id),
            Ok(PreparedSnapshot::SkipLocal) => report.skipped_local.push(id),
            Ok(PreparedSnapshot::SkipUncommitted) => report.skipped_uncommitted.push(id),
            Ok(PreparedSnapshot::Ready(ready)) => match importer.plan_snapshot(*ready) {
                Ok(SnapshotPlan::Reused) => report.reused.push(id),
                Ok(SnapshotPlan::DryRunImported) => report.imported.push(id),
                Ok(SnapshotPlan::Pending(commit)) => {
                    pending_snapshots.push(commit);
                    finished = false;
                }
                Err(error) => {
                    report.failed.insert(id, format!("{error:#}"));
                }
            },
            Err(error) => {
                report.failed.insert(id, format!("{error:#}"));
            }
        }
        if finished {
            apply_bar.inc(1);
        }
    }
    apply_bar.set_message(report.progress_summary());
    let mut snapshot_commits = stream::iter(pending_snapshots)
        .map(|commit| {
            let id = commit.id();
            let fut = importer.commit_snapshot(commit);
            async move { (id, fut.await) }
        })
        .buffered(concurrency);
    while let Some((id, outcome)) = snapshot_commits.next().await {
        match outcome {
            Ok(true) => report.imported.push(id),
            Ok(false) => report.reused.push(id),
            Err(error) => {
                report.failed.insert(id, format!("{error:#}"));
            }
        }
        apply_bar.inc(1);
        apply_bar.set_message(report.progress_summary());
    }
    drop(snapshot_commits);

    let mut pending_volumes = Vec::new();
    for (id, prepared) in prepared_volumes {
        let mut finished = true;
        match prepared {
            Ok(PreparedVolume::SkipDeleting) => report.volumes.skipped_deleting.push(id),
            Ok(PreparedVolume::SkipInternal) => {}
            Ok(PreparedVolume::Ready(ready)) => match importer.plan_volume(*ready) {
                Ok(None) => report.volumes.reused.push(id),
                Ok(Some(_)) if options.dry_run => report.volumes.imported.push(id),
                Ok(Some(record)) => {
                    pending_volumes.push(record);
                    finished = false;
                }
                Err(error) => {
                    report.volumes.failed.insert(id, format!("{error:#}"));
                }
            },
            Err(error) => {
                report.volumes.failed.insert(id, format!("{error:#}"));
            }
        }
        if finished {
            apply_bar.inc(1);
        }
    }
    apply_bar.set_message(report.progress_summary());
    let mut volume_commits = stream::iter(pending_volumes)
        .map(|record| {
            let id = record.id.clone();
            async move {
                let result = meta
                    .create_volume(record, None, Vec::new())
                    .await
                    .with_context(|| format!("create volume '{id}'"));
                (id, result)
            }
        })
        .buffered(concurrency);
    while let Some((id, outcome)) = volume_commits.next().await {
        match outcome {
            Ok(_) => report.volumes.imported.push(id),
            Err(error) => {
                report.volumes.failed.insert(id, format!("{error:#}"));
            }
        }
        apply_bar.inc(1);
        apply_bar.set_message(report.progress_summary());
    }
    drop(volume_commits);

    let mut pending_images = Vec::new();
    for (digest, prepared) in prepared_images {
        let mut finished = true;
        match prepared {
            Ok(prepared) => match importer.plan_image(&digest, prepared) {
                Ok(None) => report.images.reused.push(digest),
                Ok(Some(_)) if options.dry_run => report.images.imported.push(digest),
                Ok(Some(image)) => {
                    pending_images.push((digest, image));
                    finished = false;
                }
                Err(error) => {
                    report.images.failed.insert(digest, format!("{error:#}"));
                }
            },
            Err(error) => {
                report.images.failed.insert(digest, format!("{error:#}"));
            }
        }
        if finished {
            apply_bar.inc(1);
        }
    }
    apply_bar.set_message(report.progress_summary());
    let mut image_commits = stream::iter(pending_images)
        .map(|(digest, image)| async move {
            let result = async {
                let stored = meta
                    .put_image(image, Vec::new())
                    .await
                    .with_context(|| format!("put published image '{digest}'"))?;
                ensure!(
                    stored == digest,
                    "stored published image digest '{stored}' does not match '{digest}'"
                );
                Ok(())
            }
            .await;
            (digest, result)
        })
        .buffered(concurrency);
    while let Some((digest, outcome)) = image_commits.next().await {
        match outcome {
            Ok(()) => report.images.imported.push(digest),
            Err(error) => {
                report.images.failed.insert(digest, format!("{error:#}"));
            }
        }
        apply_bar.inc(1);
        apply_bar.set_message(report.progress_summary());
    }
    drop(image_commits);
    importer.available_images.extend(
        report
            .images
            .imported
            .iter()
            .chain(&report.images.reused)
            .cloned(),
    );

    let tag_results = map_buffered(&catalog.image_tags, concurrency, &apply_bar, |tag| {
        importer.import_image_tag(tag)
    })
    .await;
    record_resource_outcomes(tag_results, &mut report.image_tags);
    apply_bar.set_message(report.progress_summary());

    let build_results = map_buffered(&catalog.image_builds, concurrency, &apply_bar, |raw_id| {
        importer.import_image_build(raw_id)
    })
    .await;
    record_resource_outcomes(build_results, &mut report.image_builds);
    drop(apply_bar);

    progress.note(format!(
        "{} complete in {:.1}s: {}",
        apply_prefix.trim(),
        started.elapsed().as_secs_f64(),
        report.progress_summary()
    ));
    Ok(report)
}

#[derive(Default)]
struct DiscoveredCatalog {
    snapshot_ids: Vec<SnapshotId>,
    cache: CacheHead,
    volume_ids: Vec<String>,
    image_digests: Vec<String>,
    image_tags: Vec<String>,
    image_builds: Vec<String>,
}

async fn discover_legacy_catalog(
    source: &LegacySource,
    ids: &[SnapshotId],
    all: bool,
) -> Result<DiscoveredCatalog> {
    if !all {
        return Ok(DiscoveredCatalog {
            snapshot_ids: ids.to_vec(),
            ..DiscoveredCatalog::default()
        });
    }
    let (raw_snapshots, cache_bytes, volume_ids, image_digests, image_tags, image_builds) = tokio::try_join!(
        source.list_ids("catalog/records/", false, |rel| {
            flat_json_id(rel, |id| SnapshotId::parse(id).is_ok())
        }),
        async {
            source
                .read("template-build/cache-head.json")
                .await
                .context("read legacy build cache state")
        },
        source.list_ids("volumes/records/", false, |rel| {
            flat_json_id(rel, is_valid_volume_component)
        }),
        source.list_ids("images/descriptions/", false, |rel| {
            flat_json_id(rel, is_sha256_digest)
        }),
        source.list_ids("images/tags/", true, tag_id_from_rel),
        source.list_ids("images/builds/", false, |rel| {
            flat_json_id(rel, |id| SnapshotId::parse(id).is_ok())
        }),
    )?;
    let snapshot_ids = raw_snapshots
        .into_iter()
        .map(|raw| SnapshotId::parse(&raw))
        .collect::<Result<Vec<_>>>()?;
    let cache = match cache_bytes {
        Some(bytes) => serde_json::from_slice::<CacheHead>(&bytes)
            .context("parse legacy template-build/cache-head.json")?,
        None => CacheHead::default(),
    };
    Ok(DiscoveredCatalog {
        snapshot_ids,
        cache,
        volume_ids,
        image_digests,
        image_tags,
        image_builds,
    })
}

#[derive(Default, Deserialize)]
struct CacheHead {
    #[serde(default)]
    current: Option<String>,
    #[serde(default)]
    retired: HashSet<String>,
}

struct ReadySnapshot {
    record: SnapshotRecord,
    existing: Option<SnapshotEntry>,
    existing_content: Option<Vec<u8>>,
}

enum PreparedSnapshot {
    SkipDeleting,
    SkipLocal,
    SkipUncommitted,
    Ready(Box<ReadySnapshot>),
}

enum SnapshotCommit {
    RewriteContent {
        id: SnapshotId,
        content: Vec<u8>,
    },
    Register {
        record: Box<SnapshotRecord>,
        needs_promote: bool,
        content: Option<Vec<u8>>,
    },
}

impl SnapshotCommit {
    fn id(&self) -> SnapshotId {
        match self {
            Self::RewriteContent { id, .. } => id.clone(),
            Self::Register { record, .. } => record.id.clone(),
        }
    }
}

enum SnapshotPlan {
    Reused,
    DryRunImported,
    Pending(SnapshotCommit),
}

struct ReadyVolume {
    record: VolumeRecord,
    existing: Option<VolumeRecord>,
}

enum PreparedVolume {
    SkipDeleting,
    SkipInternal,
    Ready(Box<ReadyVolume>),
}

struct PreparedImage {
    image: PublishedImage,
    existing: Option<PublishedImage>,
}

enum ResourceOutcome {
    Imported,
    Reused,
    SkippedDeleting,
}

fn record_resource_outcomes(
    results: Vec<(String, Result<ResourceOutcome>)>,
    report: &mut ResourceImportReport,
) {
    for (id, result) in results {
        match result {
            Ok(ResourceOutcome::Imported) => report.imported.push(id),
            Ok(ResourceOutcome::Reused) => report.reused.push(id),
            Ok(ResourceOutcome::SkippedDeleting) => report.skipped_deleting.push(id),
            Err(error) => {
                report.failed.insert(id, format!("{error:#}"));
            }
        }
    }
}

#[derive(Clone, Copy, Default)]
enum DeclaredUuid {
    #[default]
    None,
    One(Uuid),
    Conflict,
}

#[derive(Default)]
struct LayerAuditInput {
    declared_size: u64,
    declared_uuid: DeclaredUuid,
}

impl LayerAuditInput {
    fn record(&mut self, layer: &ManagedLayerRef) {
        self.declared_size = self.declared_size.max(layer.size);
        let Some(raw) = layer.uuid.as_deref() else {
            return;
        };
        let parsed = Uuid::parse_str(raw).ok().filter(|uuid| !uuid.is_nil());
        self.declared_uuid = match (self.declared_uuid, parsed) {
            (DeclaredUuid::None, Some(uuid)) => DeclaredUuid::One(uuid),
            (DeclaredUuid::One(prev), Some(uuid)) if prev == uuid => DeclaredUuid::One(uuid),
            _ => DeclaredUuid::Conflict,
        };
    }

    fn trusted_uuid(&self) -> Option<Uuid> {
        match self.declared_uuid {
            DeclaredUuid::One(uuid) => Some(uuid),
            DeclaredUuid::None | DeclaredUuid::Conflict => None,
        }
    }
}

fn managed_refs(layers: &[LayerRef]) -> impl Iterator<Item = &ManagedLayerRef> {
    layers.iter().filter_map(|layer| match layer {
        LayerRef::Managed(managed) => Some(managed),
        LayerRef::External(_) => None,
    })
}

fn normalize_managed_refs(layers: &mut [LayerRef], managed_url: Option<&str>) {
    let Some(managed_url) = managed_url else {
        return;
    };
    for layer in layers {
        if let LayerRef::External(ext) = layer {
            if ext.repo_blob_url.trim_end_matches('/') == managed_url {
                *layer = LayerRef::Managed(ManagedLayerRef {
                    digest: std::mem::take(&mut ext.digest),
                    size: ext.size,
                    uuid: None,
                });
            }
        }
    }
}

fn collect_managed_layers<'a>(
    layers: impl IntoIterator<Item = &'a ManagedLayerRef>,
    out: &mut BTreeMap<String, LayerAuditInput>,
) {
    for layer in layers {
        if is_sha256_digest(&layer.digest) {
            out.entry(layer.digest.clone()).or_default().record(layer);
        }
    }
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
    on_bytes: &(impl Fn(u64) + Send + Sync),
) -> Result<(u64, Uuid)> {
    let key = BlobKey::Layer(digest.to_owned());
    let location = repo.locate_blob(&key)?;

    if !skip_verify {
        if let (BlobLocation::Remote(_), LegacySource::Oss(client)) = (&location, source) {
            let object_key = key.path();
            let streamed = match client
                .stream_hash_with_edges(
                    &object_key,
                    LAYER_EDGE_HEAD_BYTES,
                    LAYER_EDGE_TAIL_BYTES,
                    on_bytes,
                )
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

async fn audit_unique_layers(
    repo: &dyn Repository,
    source: &LegacySource,
    unique_layers: BTreeMap<String, LayerAuditInput>,
    skip_verify: bool,
    concurrency: usize,
    progress: &ImportProgress,
) -> HashMap<String, Result<(u64, Uuid), String>> {
    let total_layers = unique_layers.len() as u64;
    if total_layers == 0 {
        return HashMap::new();
    }
    let total_declared_bytes: u64 = unique_layers
        .values()
        .map(|input| input.declared_size)
        .sum();
    let track_bytes = !skip_verify && total_declared_bytes > 0;
    let bar = if track_bytes {
        progress.bytes_bar("Verify  ", total_declared_bytes)
    } else {
        let prefix = if skip_verify { "Layers  " } else { "Verify  " };
        progress.items_bar(prefix, total_layers)
    };
    let completed = AtomicU64::new(0);
    let non_tty_log = (!progress.tty && progress.enabled).then(|| {
        progress.note(format!(
            "{} {total_layers} unique layers (concurrency={concurrency})...",
            if skip_verify { "Probing" } else { "Verifying" }
        ));
        std::sync::Mutex::new(Instant::now())
    });

    stream::iter(unique_layers)
        .map(|(digest, input)| {
            let bar = &*bar;
            let completed = &completed;
            let non_tty_log = non_tty_log.as_ref();
            async move {
                let reported = AtomicU64::new(0);
                let on_bytes = |streamed: u64| {
                    if !track_bytes {
                        return;
                    }
                    let prev = reported.load(Ordering::Relaxed);
                    if streamed > prev {
                        reported.store(streamed, Ordering::Relaxed);
                        if streamed > input.declared_size {
                            bar.inc_length(streamed - prev.max(input.declared_size));
                        }
                        bar.inc(streamed - prev);
                    }
                };
                let outcome = audit_layer_blob(
                    repo,
                    source,
                    &digest,
                    input.trusted_uuid(),
                    skip_verify,
                    &on_bytes,
                )
                .await
                .map_err(|error| format!("{error:#}"));
                let done = completed.fetch_add(1, Ordering::Relaxed) + 1;
                if track_bytes {
                    let target = match &outcome {
                        Ok((actual_size, _)) => (*actual_size).max(input.declared_size),
                        Err(_) => input.declared_size,
                    };
                    on_bytes(target);
                    bar.set_message(format!("{done}/{total_layers} layers"));
                } else {
                    bar.inc(1);
                }
                if let Some(last_log) = non_tty_log {
                    let mut guard = last_log.lock().expect("progress log lock");
                    if done == total_layers || guard.elapsed() >= Duration::from_secs(5) {
                        eprintln!("Layers: {done}/{total_layers}");
                        *guard = Instant::now();
                    }
                }
                (digest, outcome)
            }
        })
        .buffer_unordered(concurrency)
        .collect()
        .await
}

struct Importer<'a> {
    repo: &'a dyn Repository,
    source: &'a LegacySource,
    meta: &'a MetaClient,
    options: ImportOptions,
    managed_url: Option<String>,
    audited_layers: HashMap<String, Result<(u64, Uuid), String>>,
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

    fn resolve_audited_layer(&self, layer: &ManagedLayerRef) -> Result<(u64, Uuid)> {
        ensure!(
            is_sha256_digest(&layer.digest),
            "invalid managed layer digest '{}'",
            layer.digest
        );
        let (size, uuid) = match self.audited_layers.get(&layer.digest) {
            Some(Ok(audited)) => *audited,
            Some(Err(message)) => bail!("{message}"),
            None => bail!("managed layer '{}' was not audited", layer.digest),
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

    fn apply_disk_chain(
        &self,
        layers: &mut [LayerRef],
        delta: &mut BTreeMap<Uuid, (Option<Uuid>, String)>,
    ) -> Result<()> {
        let mut managed = Vec::new();
        for layer in layers {
            if let LayerRef::Managed(m) = layer {
                let (size, uuid) = self.resolve_audited_layer(m)?;
                m.size = size;
                m.uuid = (!uuid.is_nil()).then(|| uuid.to_string());
                managed.push(&*m);
            }
        }
        stage_chain_identities(managed, &self.layer_identities, delta)
    }

    async fn prepare_snapshot(&self, id: &SnapshotId) -> Result<PreparedSnapshot> {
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
            return Ok(PreparedSnapshot::SkipDeleting);
        }
        let mut record = decode_legacy_snapshot_record(raw)
            .with_context(|| format!("parse legacy snapshot '{id}'"))?;
        ensure!(&record.id == id, "legacy snapshot '{id}' has mismatched ID");

        if record.snapshot_type == SnapshotPlacement::Local {
            ensure!(
                self.options.all && self.options.skip_local,
                "snapshot '{id}' is Local; promote it on its owner before importing"
            );
            return Ok(PreparedSnapshot::SkipLocal);
        }
        if record.manifest.is_none() {
            ensure!(
                self.options.all,
                "snapshot '{id}' is missing committed manifest"
            );
            return Ok(PreparedSnapshot::SkipUncommitted);
        }
        record.validate().map_err(anyhow::Error::msg)?;

        let alias = record.alias.as_ref();
        let vm_key = BlobKey::Snapshot(id.clone(), SnapshotFile::VmState);
        let content_key = BlobKey::Snapshot(id.clone(), SnapshotFile::Record);
        let (
            existing_entry,
            alias_bytes,
            alias_matches,
            vm_state_size,
            backend_bytes,
            existing_content,
        ) = tokio::try_join!(
            async {
                self.meta
                    .get_snapshot(id_str)
                    .await
                    .context("query SQL snapshot directory")
            },
            async {
                match alias {
                    Some(alias) => self
                        .source
                        .read_alias("catalog/aliases", alias.as_ref())
                        .await
                        .map_err(anyhow::Error::from),
                    None => Ok(None),
                }
            },
            async {
                match alias {
                    Some(alias) => self
                        .meta
                        .list_snapshots(agentenv_domain::SnapshotListFilter {
                            alias: Some(alias.to_string()),
                            limit: Some(1),
                            ..Default::default()
                        })
                        .await
                        .context("check SQL snapshot alias"),
                    None => Ok(Vec::new()),
                }
            },
            async {
                self.repo
                    .stat_blob(&vm_key)
                    .await
                    .map_err(anyhow::Error::from)
            },
            async {
                self.source
                    .read_legacy_firecracker_manifest(id)
                    .await
                    .map_err(anyhow::Error::from)
            },
            async {
                match self.repo.read_blob(&content_key).await {
                    Ok(bytes) => Ok(Some(bytes)),
                    Err(RepositoryError::ArtifactNotFound { .. }) => Ok(None),
                    Err(error) => Err(anyhow::Error::from(error)),
                }
            },
        )?;

        let existing = match existing_entry.filter(|entry| &entry.id == id) {
            Some(entry) => {
                ensure!(entry.is_visible(), "snapshot '{id}' is retired");
                Some(entry)
            }
            None => None,
        };

        if let Some(alias) = record.alias.as_ref() {
            let bytes = alias_bytes.with_context(|| {
                format!("legacy alias '{alias}' is missing for snapshot '{id}'")
            })?;
            let bound: SnapshotId = serde_json::from_slice(&bytes)
                .with_context(|| format!("parse legacy alias '{alias}'"))?;
            ensure!(
                bound == *id,
                "legacy alias '{alias}' already points to '{bound}'"
            );
            if let Some(other) = alias_matches.into_iter().find(|entry| &entry.id != id) {
                bail!("SQL alias '{alias}' already points to '{}'", other.id);
            }
        }

        let vm_state_size =
            vm_state_size.with_context(|| format!("snapshot '{id}' is missing vm_state.bin"))?;
        ensure!(vm_state_size > 0, "snapshot '{id}' has empty vm_state.bin");
        let backend_bytes = backend_bytes
            .with_context(|| format!("snapshot '{id}' is missing firecracker-manifest.json"))?;
        apply_legacy_backend_manifest(
            &backend_bytes,
            record.manifest.as_mut().expect("validated manifest"),
        )?;

        let managed_url = self.managed_url.as_deref();
        for volume in &mut record.config.volume_snapshots {
            normalize_managed_refs(&mut volume.layers, managed_url);
        }
        if let Some(manifest) = record.manifest.as_mut() {
            normalize_managed_refs(&mut manifest.rootfs_layers, managed_url);
            for CommittedAttachedDrive::Overlaybd { layers, .. } in &mut manifest.attached_drives {
                normalize_managed_refs(layers, managed_url);
            }
        }

        Ok(PreparedSnapshot::Ready(Box::new(ReadySnapshot {
            record,
            existing,
            existing_content,
        })))
    }

    fn plan_snapshot(&mut self, ready: ReadySnapshot) -> Result<SnapshotPlan> {
        let ReadySnapshot {
            mut record,
            existing,
            existing_content,
        } = ready;
        let id = record.id.clone();
        ensure!(
            !self.claimed_snapshot_ids.contains(&id),
            "snapshot '{id}' appears multiple times in this batch"
        );
        if let Some(alias) = record.alias.as_ref() {
            if let Some(owner) = self
                .claimed_snapshot_aliases
                .get(alias)
                .filter(|owner| *owner != &id)
            {
                bail!("legacy alias '{alias}' conflicts with snapshot '{owner}' in this batch");
            }
        }

        let mut delta = BTreeMap::new();
        for volume in &mut record.config.volume_snapshots {
            self.apply_disk_chain(&mut volume.layers, &mut delta)?;
        }
        {
            let manifest = record.manifest.as_mut().expect("validated manifest");
            self.apply_disk_chain(&mut manifest.rootfs_layers, &mut delta)?;
            for CommittedAttachedDrive::Overlaybd { layers, .. } in &mut manifest.attached_drives {
                self.apply_disk_chain(layers, &mut delta)?;
            }
            for layer in &mut manifest.memory_layers {
                let (size, uuid) = self.resolve_audited_layer(layer)?;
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
        let content_to_put = match existing_content {
            Some(bytes) if bytes == expected_bytes => None,
            Some(bytes) => {
                let expected: Value = serde_json::from_slice(&expected_bytes)?;
                let raw_actual: Value = serde_json::from_slice(&bytes)
                    .with_context(|| format!("decode existing snapshot.json for '{id}'"))?;
                let mut actual = raw_actual.clone();
                normalize_zero_layer_sizes(&mut actual, &self.audited_layers);
                ensure!(
                    actual == expected,
                    "existing snapshot.json for '{id}' has different content"
                );
                (raw_actual != expected && !self.options.dry_run).then_some(expected_bytes)
            }
            None => {
                ensure!(
                    existing.is_none() || needs_promote,
                    "registered snapshot '{id}' is missing snapshot.json"
                );
                (!self.options.dry_run).then_some(expected_bytes)
            }
        };

        self.layer_identities.extend(delta);
        self.claimed_snapshot_ids.insert(id.clone());
        if let Some(alias) = record.alias.clone() {
            self.claimed_snapshot_aliases.insert(alias, id.clone());
        }

        if existing.is_some() && !needs_promote {
            Ok(match content_to_put {
                Some(content) => {
                    SnapshotPlan::Pending(SnapshotCommit::RewriteContent { id, content })
                }
                None => SnapshotPlan::Reused,
            })
        } else if self.options.dry_run {
            Ok(SnapshotPlan::DryRunImported)
        } else {
            Ok(SnapshotPlan::Pending(SnapshotCommit::Register {
                record: Box::new(record),
                needs_promote,
                content: content_to_put,
            }))
        }
    }

    async fn commit_snapshot(&self, commit: SnapshotCommit) -> Result<bool> {
        match commit {
            SnapshotCommit::RewriteContent { id, content } => {
                let content_key = BlobKey::Snapshot(id, SnapshotFile::Record);
                self.repo
                    .put_blob(&content_key, BlobBody::Bytes(content))
                    .await?;
                Ok(false)
            }
            SnapshotCommit::Register {
                record,
                needs_promote,
                content,
            } => {
                let id = record.id.clone();
                if let Some(bytes) = content {
                    let content_key = BlobKey::Snapshot(id.clone(), SnapshotFile::Record);
                    self.repo
                        .put_blob(&content_key, BlobBody::Bytes(bytes))
                        .await?;
                }
                if needs_promote {
                    self.meta
                        .promote_snapshot(*record, Vec::new())
                        .await
                        .with_context(|| format!("promote snapshot '{id}'"))?;
                } else {
                    self.meta
                        .register_snapshot(*record, Vec::new())
                        .await
                        .with_context(|| format!("register snapshot '{id}'"))?;
                }
                let still_live = self
                    .source
                    .recheck_snapshot_live(&id)
                    .await
                    .with_context(|| format!("recheck legacy snapshot '{id}' after register"))?;
                if !still_live {
                    self.meta
                        .retire_snapshot(id.clone())
                        .await
                        .with_context(|| format!("retire concurrently deleted snapshot '{id}'"))?;
                    bail!("legacy snapshot '{id}' was deleted during import");
                }
                Ok(true)
            }
        }
    }

    async fn prepare_volume(&self, volume_id: &str, cache: &CacheHead) -> Result<PreparedVolume> {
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
            return Ok(PreparedVolume::SkipDeleting);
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
            return Ok(PreparedVolume::SkipInternal);
        }
        record.reserved_by_sandbox_id = None;
        record.read_only_mounts.clear();

        let (alias_bytes, existing_by_id, existing_by_name) = tokio::try_join!(
            async {
                self.source
                    .read_alias("volumes/aliases", &record.name)
                    .await
                    .map_err(anyhow::Error::from)
            },
            async {
                self.meta
                    .get_volume(record.id.clone())
                    .await
                    .context("query SQL volume catalog")
            },
            async {
                if record.name == record.id {
                    Ok(None)
                } else {
                    self.meta
                        .get_volume(record.name.clone())
                        .await
                        .context("check SQL volume name")
                }
            },
        )?;
        let alias_bytes = alias_bytes
            .with_context(|| format!("legacy volume alias '{}' is missing", record.name))?;
        let bound: String = serde_json::from_slice(&alias_bytes)
            .with_context(|| format!("parse legacy volume alias '{}'", record.name))?;
        ensure!(
            bound == record.id,
            "legacy volume alias '{}' already points to '{bound}'",
            record.name
        );

        normalize_managed_refs(&mut record.backing_layers, self.managed_url.as_deref());

        let existing = match existing_by_id {
            Some(existing) if existing.id == record.id => Some(existing),
            Some(other) => bail!(
                "volume ID '{}' collides with volume '{}'",
                record.id,
                other.id
            ),
            None => {
                if let Some(other) = existing_by_name {
                    bail!(
                        "volume name '{}' already belongs to '{}'",
                        record.name,
                        other.id
                    );
                }
                None
            }
        };

        Ok(PreparedVolume::Ready(Box::new(ReadyVolume {
            record,
            existing,
        })))
    }

    fn plan_volume(&mut self, ready: ReadyVolume) -> Result<Option<VolumeRecord>> {
        let ReadyVolume {
            mut record,
            existing,
        } = ready;
        ensure!(
            self.claimed_volume_names
                .get(&record.name)
                .is_none_or(|owner| owner == &record.id),
            "legacy volume name '{}' conflicts within batch",
            record.name
        );

        let mut delta = BTreeMap::new();
        self.apply_disk_chain(&mut record.backing_layers, &mut delta)?;

        let to_create = if let Some(existing) = existing {
            ensure!(
                existing == record,
                "volume '{}' already exists in SQL with different metadata",
                record.id
            );
            self.claimed_volume_names.insert(record.name, record.id);
            None
        } else {
            self.claimed_volume_names
                .insert(record.name.clone(), record.id.clone());
            Some(record)
        };
        self.layer_identities.extend(delta);
        Ok(to_create)
    }

    async fn prepare_image(&self, digest: &str) -> Result<PreparedImage> {
        ensure!(is_sha256_digest(digest), "invalid image digest '{digest}'");
        let (bytes, existing) = tokio::try_join!(
            async {
                self.source
                    .read(&format!("images/descriptions/{digest}.json"))
                    .await
                    .map_err(anyhow::Error::from)
            },
            async {
                self.meta
                    .get_image(digest.to_owned())
                    .await
                    .context("query SQL published image")
            },
        )?;
        let bytes =
            bytes.with_context(|| format!("legacy published image '{digest}' not found"))?;
        let image = PublishedImage::decode(digest, &bytes)
            .with_context(|| format!("verify legacy published image '{digest}'"))?;
        ensure!(
            image
                .layers
                .iter()
                .all(|layer| matches!(layer, LayerRef::Managed(_))),
            "published image '{digest}' must only reference managed layers"
        );
        Ok(PreparedImage { image, existing })
    }

    fn plan_image(
        &mut self,
        digest: &str,
        prepared: PreparedImage,
    ) -> Result<Option<PublishedImage>> {
        let PreparedImage { image, existing } = prepared;
        let managed: Vec<&ManagedLayerRef> = managed_refs(&image.layers).collect();
        for layer in &managed {
            self.resolve_audited_layer(layer)?;
        }
        let mut delta = BTreeMap::new();
        stage_chain_identities(managed, &self.layer_identities, &mut delta)?;

        let to_put = if let Some(existing) = existing {
            ensure!(
                existing == image,
                "published image '{digest}' already exists in SQL with different payload"
            );
            None
        } else {
            Some(image)
        };
        self.layer_identities.extend(delta);
        Ok(to_put)
    }

    async fn import_image_tag(&self, raw_tag: &str) -> Result<ResourceOutcome> {
        let tag =
            ImageTag::parse(raw_tag).with_context(|| format!("parse image tag '{raw_tag}'"))?;
        let (bytes, existing) = tokio::try_join!(
            async {
                self.source
                    .read(&format!("images/tags/{}/{}.json", tag.name(), tag.tag()))
                    .await
                    .map_err(anyhow::Error::from)
            },
            async {
                self.meta
                    .get_image_tag(tag.clone())
                    .await
                    .context("query SQL image tag")
            },
        )?;
        let bytes = bytes.with_context(|| format!("legacy image tag '{tag}' not found"))?;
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

        if let Some((existing, _)) = existing {
            ensure!(
                existing.image_digest == record.image_digest
                    && existing.source_manifest_digest == record.source_manifest_digest,
                "image tag '{tag}' already exists in SQL pointing to '{}'",
                existing.image_digest
            );
            Ok(ResourceOutcome::Reused)
        } else {
            if !self.options.dry_run {
                self.meta
                    .put_image_tag(tag, record.image_digest, record.source_manifest_digest)
                    .await
                    .with_context(|| format!("put image tag '{raw_tag}'"))?;
            }
            Ok(ResourceOutcome::Imported)
        }
    }

    async fn import_image_build(&self, raw_id: &str) -> Result<ResourceOutcome> {
        let id = SnapshotId::parse(raw_id)
            .with_context(|| format!("parse legacy image build ID '{raw_id}'"))?;
        let id_str = id.to_string();
        let path = format!("images/builds/{id_str}.json");
        let ((raw, deleting), existing) = tokio::try_join!(
            self.read_legacy_json(&path, "image build", &id_str),
            async {
                self.meta
                    .get_build_job(id.clone())
                    .await
                    .context("query SQL build job")
            },
        )?;
        if deleting {
            return Ok(ResourceOutcome::SkippedDeleting);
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

        let existing_status = if let Some(existing) = existing {
            if existing.target == target
                && existing.status == desired_status
                && existing.result_image_digest == desired_digest
                && existing.error_reason == desired_error
            {
                return Ok(ResourceOutcome::Reused);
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
        Ok(ResourceOutcome::Imported)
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

fn normalize_zero_layer_sizes(
    content: &mut Value,
    audited: &HashMap<String, Result<(u64, Uuid), String>>,
) {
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
                if let Some(Ok((actual, _))) = obj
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
                    concurrency: 4,
                    show_progress: false,
                },
            )
        };
        assert!(import_repository(
            &repo,
            &source,
            &meta,
            &[],
            ImportOptions {
                all: true,
                concurrency: 0,
                ..ImportOptions::default()
            },
        )
        .await
        .is_err());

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

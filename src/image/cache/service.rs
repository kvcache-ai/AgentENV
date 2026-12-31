//! Node-local image cache: source image configs, converted commits, runtime
//! pins, and the placement of OverlayBD lowers on this node.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard, OnceLock, Weak};
use std::time::{Duration, SystemTime};

use anyhow::{anyhow, bail, ensure, Context, Result};
use overlaybd::config::{
    lexically_normalize_path, load_image_config as load_overlaybd_image_config,
    resolve_image_config_local_paths, validate_image_config, ImageConfig,
};
use overlaybd::layer::LayerFile;
use overlaybd::layer_metadata::read_overlaybd_layer_uuid;
use serde_json::Value;
use tokio::sync::{Mutex as AsyncMutex, OnceCell, OwnedMutexGuard};
use tracing::{info, warn};

use super::reference::{self, ImageReferenceRecord};
use super::state::{CommitEntry, ImageCacheState, RuntimeImagePin};
use crate::cfg::{AppConfig, ConfigManager, ResolvedImageCacheConfig};
use crate::digest::{self, FileDigest};
use crate::image::commit_index::{
    self, sanitize_filename_component, CommitIndex, OVERLAYBD_COMMIT_FILE, QCOW2_CACHE_FILE,
};
use crate::image::oci_image::LayerConversionKey;
use crate::image::ImageResolutionMetadata;
use crate::types::{RuntimeArtifactSet, SandboxId};

const IMAGE_CACHE_CONFIG_DIR: &str = "configs";
const IMAGE_CACHE_QEMU_DIR: &str = "qemu";
const IMAGE_CACHE_INDEX_DIR: &str = "indexes";
const IMAGE_CACHE_REFERENCE_DIR: &str = "references";
const IMAGE_CACHE_STAGING_DIR: &str = "staging";
const CONFIG_MTIME_TOUCH_DEBOUNCE_SECS: u64 = 60;
const MAX_SOURCE_IMAGE_SCOPE_COMPONENT_LEN: usize = 96;
const SOURCE_IMAGE_SCOPE_HASH_HEX_LEN: usize = 16;

#[derive(Debug)]
pub(crate) enum OverlaybdLayerLocation {
    LocalFile(PathBuf),
    CacheDir(PathBuf),
}

/// Owner of a runtime pin. `Running` is keyed by the sandbox handle so a stale
/// handle being torn down never releases the pin of its replacement.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub(crate) enum RuntimeImageOwner {
    Starting(SandboxId),
    Running(usize),
    Paused(SandboxId),
}

pub(crate) trait OverlaybdLayerStore: Send + Sync + std::fmt::Debug {
    fn layer_location(&self, digest: &str, size: u64, has_remote: bool) -> OverlaybdLayerLocation;

    /// Point each unresolved lower at its node-local placement as decided by
    /// this image store (`dir=` for remote-recoverable layers so the local copy
    /// stays reclaimable, `file=` for local-only layers).
    fn attach_to_image_config(&self, image: &mut ImageConfig) {
        for lower in &mut image.lowers {
            if !lower.file.is_empty() || !lower.dir.is_empty() || lower.digest.is_empty() {
                continue;
            }
            let has_remote = !lower.repo_blob_url.is_empty();
            match self.layer_location(&lower.digest, lower.size, has_remote) {
                OverlaybdLayerLocation::LocalFile(file) => {
                    lower.file = file.to_string_lossy().into_owned();
                }
                OverlaybdLayerLocation::CacheDir(dir) => {
                    lower.dir = dir.to_string_lossy().into_owned();
                }
            }
        }
    }
}

/// Attach node-local image-cache placement hints from the global image cache.
pub(crate) fn attach_local_layer_locations(image: &mut ImageConfig) {
    ImageCacheService::shared_from_global_config().attach_to_image_config(image);
}

#[derive(Debug)]
pub(crate) struct ImageCacheService {
    pub(super) commit_store: PathBuf,
    pub(super) index_dir: PathBuf,
    pub(super) config_dir: PathBuf,
    qemu_dir: PathBuf,
    reference_dir: PathBuf,
    staging_dir: PathBuf,
    gc_watermark: Option<(u64, u64)>,
    gc_min_age: Duration,
    initialized: OnceCell<()>,
    state: Arc<StdMutex<ImageCacheState>>,
    owner_pins: StdMutex<HashMap<RuntimeImageOwner, RuntimeImagePin>>,
    config_locks: StdMutex<HashMap<String, Weak<AsyncMutex<()>>>>,
    /// Orders writes of reference records with their pruning, so that
    /// pruning never removes a record that was just replaced.
    reference_records: AsyncMutex<()>,
}

impl ImageCacheService {
    pub(crate) fn shared_from_app_config(config: &AppConfig) -> Arc<Self> {
        static SHARED: OnceLock<StdMutex<BTreeMap<PathBuf, Arc<ImageCacheService>>>> =
            OnceLock::new();
        let layout = config.image_cache_layout();
        let gc = config.image.cache.gc_schedule();
        let watermark = gc.watermark_bytes(layout.capacity_bytes);
        let key = stable_path_identity(&layout.root_dir);
        SHARED
            .get_or_init(|| StdMutex::new(BTreeMap::new()))
            .lock()
            .expect("image cache service registry lock poisoned")
            .entry(key)
            .or_insert_with(|| Arc::new(Self::new(layout, watermark, gc.min_age)))
            .clone()
    }

    pub(crate) fn shared_from_global_config() -> Arc<Self> {
        Self::shared_from_app_config(ConfigManager::global_config())
    }

    fn new(
        layout: ResolvedImageCacheConfig,
        gc_watermark: Option<(u64, u64)>,
        gc_min_age: Duration,
    ) -> Self {
        Self {
            index_dir: layout.root_dir.join(IMAGE_CACHE_INDEX_DIR),
            config_dir: layout.root_dir.join(IMAGE_CACHE_CONFIG_DIR),
            qemu_dir: layout.root_dir.join(IMAGE_CACHE_QEMU_DIR),
            reference_dir: layout.root_dir.join(IMAGE_CACHE_REFERENCE_DIR),
            staging_dir: layout.root_dir.join(IMAGE_CACHE_STAGING_DIR),
            commit_store: layout.commit_store,
            gc_watermark,
            gc_min_age,
            initialized: OnceCell::new(),
            state: Arc::new(StdMutex::new(ImageCacheState::default())),
            owner_pins: StdMutex::new(HashMap::new()),
            config_locks: StdMutex::new(HashMap::new()),
            reference_records: AsyncMutex::new(()),
        }
    }

    pub(super) fn config_path(&self, key: &str) -> PathBuf {
        if let Some(filename) = key.strip_prefix("qemu/") {
            self.qemu_dir.join(filename)
        } else {
            self.config_dir.join(key)
        }
    }

    pub(super) fn lock_state(&self) -> MutexGuard<'_, ImageCacheState> {
        self.state.lock().expect("image cache state poisoned")
    }

    pub(super) fn config_mutex(&self, filename: &str) -> Arc<AsyncMutex<()>> {
        let mut map = self.config_locks.lock().expect("config locks poisoned");
        map.retain(|_, weak| weak.strong_count() > 0);
        if let Some(existing) = map.get(filename).and_then(Weak::upgrade) {
            return existing;
        }
        let mutex = Arc::new(AsyncMutex::new(()));
        map.insert(filename.to_string(), Arc::downgrade(&mutex));
        mutex
    }

    /// Build the reference table from disk once: commits found in the commit
    /// store, and source configs with their metadata sidecars.
    pub(crate) async fn ensure_initialized(&self) -> Result<()> {
        self.initialized
            .get_or_try_init(|| self.load_initial_state())
            .await
            .copied()
    }

    async fn load_initial_state(&self) -> Result<()> {
        let commit_store = self.commit_store.clone();
        let config_dir = self.config_dir.clone();
        let qemu_dir = self.qemu_dir.clone();

        let loaded = tokio::task::spawn_blocking(move || -> Result<ImageCacheState> {
            let mut state = ImageCacheState::default();

            for entry in read_dir_if_exists(&commit_store, "commit store")? {
                if !entry.file_type().is_ok_and(|ft| ft.is_dir()) {
                    continue;
                }
                let Some(slug) = entry.file_name().to_str().map(str::to_owned) else {
                    continue;
                };
                match commit_index::cached_payload_metadata(&entry.path()) {
                    Ok((_, meta)) if meta.file_type().is_file() && meta.len() > 0 => {
                        state.confirm_commits(&[(slug, meta.len())]);
                    }
                    Ok(_) => {}
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                    Err(err) => return Err(err).context("stat cached commit at startup"),
                }
            }

            let mut config_files = Vec::new();
            let mut metadata_files = Vec::new();
            for (dir, prefix) in [(&config_dir, ""), (&qemu_dir, "qemu/")] {
                for entry in read_dir_if_exists(dir, "image config dir")? {
                    let path = entry.path();
                    let Some(filename) = path.file_name().and_then(|n| n.to_str()) else {
                        continue;
                    };
                    if filename.ends_with(".tmp") {
                        let _ = std::fs::remove_file(&path);
                    } else if filename.ends_with("-image.json") {
                        let meta = entry
                            .metadata()
                            .with_context(|| format!("stat cached config {}", path.display()))?;
                        if meta.is_file() {
                            config_files.push((format!("{prefix}{filename}"), path, meta));
                        }
                    } else if prefix.is_empty() && filename.ends_with(".metadata.json") {
                        metadata_files.push(path);
                    }
                }
            }

            config_files.sort_by(|a, b| a.0.cmp(&b.0));
            let now = unix_now_secs();
            for (filename, path, meta) in config_files {
                let meta_path = path.with_extension("metadata.json");
                let loaded_pair = (|| -> Result<(Vec<(String, u64)>, ImageResolutionMetadata)> {
                    let commits = load_config_commits(&path, &commit_store, true)?;
                    verify_commit_files(&commit_store, &commits)?;
                    let bytes = std::fs::read(&meta_path)
                        .with_context(|| format!("read image metadata {}", meta_path.display()))?;
                    let metadata = serde_json::from_slice(&bytes)
                        .with_context(|| format!("parse image metadata {}", meta_path.display()))?;
                    Ok((commits, metadata))
                })();
                match loaded_pair {
                    Ok((commits, metadata)) => {
                        let ts = mtime_secs(&meta).unwrap_or(now);
                        state.root_config(filename, commits, metadata, ts, ts)?;
                    }
                    Err(error) if is_missing_or_invalid(&error) => {
                        warn!(
                            config = %path.display(),
                            error = %error,
                            "removing invalid or incomplete cached image config at startup"
                        );
                        let _ = std::fs::remove_file(&path);
                        let _ = std::fs::remove_file(&meta_path);
                    }
                    Err(error) => return Err(error),
                }
            }

            for meta_path in metadata_files {
                let Some(stem) = meta_path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .and_then(|n| n.strip_suffix(".metadata.json"))
                else {
                    continue;
                };
                if !state.configs.contains_key(&format!("{stem}.json")) {
                    let _ = std::fs::remove_file(&meta_path);
                }
            }

            Ok(state)
        })
        .await
        .context("join image cache startup state build")??;

        *self.lock_state() = loaded;
        Ok(())
    }

    fn source_image_filename(
        manifest_digest: &str,
        repository_scope: Option<&str>,
    ) -> Result<String> {
        let manifest_digest = manifest_digest.trim();
        if manifest_digest.is_empty() {
            bail!("image cache source manifest digest is empty");
        }
        let slug = sanitize_filename_component(manifest_digest, usize::MAX);
        let slug = if slug.is_empty() { "image" } else { &slug };
        let scope = repository_scope.map(str::trim).and_then(|raw| {
            if raw.is_empty() {
                return None;
            }
            let mut comp = sanitize_filename_component(raw, usize::MAX);
            if comp.is_empty() {
                return None;
            }
            if comp.len() > MAX_SOURCE_IMAGE_SCOPE_COMPONENT_LEN {
                let hash = digest::sha256_hex(raw.as_bytes());
                comp.truncate(
                    MAX_SOURCE_IMAGE_SCOPE_COMPONENT_LEN
                        .saturating_sub(SOURCE_IMAGE_SCOPE_HASH_HEX_LEN + 1),
                );
                comp = format!("{comp}-{}", &hash[..SOURCE_IMAGE_SCOPE_HASH_HEX_LEN]);
            }
            Some(comp)
        });
        Ok(match scope {
            Some(scope) => format!("{slug}-{scope}-image.json"),
            None => format!("{slug}-image.json"),
        })
    }

    async fn store_and_pin_commit(
        &self,
        source: &Path,
        digest: &str,
        size: u64,
        filename: &'static str,
    ) -> Result<(PathBuf, RuntimeImagePin)> {
        self.ensure_initialized().await?;
        let slug = commit_index::digest_slug(digest);
        let pin = ImageCacheState::pin_waiting(&self.state, std::slice::from_ref(&slug)).await;

        let commit_store = self.commit_store.clone();
        let source_buf = source.to_path_buf();
        let digest_owned = digest.to_string();
        let state = Arc::clone(&self.state);
        tokio::task::spawn_blocking(move || -> Result<(PathBuf, RuntimeImagePin)> {
            let pin = pin;
            let cached_path = commit_index::seed_commit_file_trusted_descriptor(
                &commit_store,
                &source_buf,
                &digest_owned,
                size,
                filename,
            )?;
            state
                .lock()
                .expect("image cache state poisoned")
                .confirm_commits(&[(slug, size)]);
            Ok((cached_path, pin))
        })
        .await
        .context("join hard commit seed task")?
    }

    fn cached_layer_uuid(path: &Path, key: &LayerConversionKey) -> Result<uuid::Uuid> {
        if key.is_whole_disk() {
            return Ok(key.layer_uuid());
        }
        read_overlaybd_layer_uuid(path)
    }

    async fn try_pin_indexed_commit(
        &self,
        index: &CommitIndex,
        key: &LayerConversionKey,
    ) -> Result<Option<(PathBuf, uuid::Uuid, RuntimeImagePin)>> {
        self.ensure_initialized().await?;
        let slug = commit_index::digest_slug(&index.commit_digest);
        let Ok(pin) = ImageCacheState::try_pin(&self.state, std::slice::from_ref(&slug)) else {
            return Ok(None);
        };

        let commit_store = self.commit_store.clone();
        let expected_size = index.size;
        let expected_uuid = key.layer_uuid();
        let source_digest = key.source_layer_digest.clone();
        let key = key.clone();
        let commit_digest = index.commit_digest.clone();
        let state = Arc::clone(&self.state);

        tokio::task::spawn_blocking(move || -> Option<(PathBuf, uuid::Uuid, RuntimeImagePin)> {
            let pin = pin;
            let Some(cached) = (expected_size > 0)
                .then(|| {
                    commit_index::cached_commit_file_if_usable(
                        &commit_store,
                        &commit_digest,
                        expected_size,
                    )
                })
                .flatten()
            else {
                info!(
                    digest = %source_digest,
                    commit_digest = %commit_digest,
                    "converted user image layer commit is missing or size-mismatched in cache"
                );
                return None;
            };
            match Self::cached_layer_uuid(&cached, &key) {
                Ok(uuid) if uuid == expected_uuid => {
                    state
                        .lock()
                        .expect("image cache state poisoned")
                        .confirm_commits(&[(slug, expected_size)]);
                    Some((cached, uuid, pin))
                }
                other => {
                    info!(
                        digest = %source_digest,
                        commit_digest = %commit_digest,
                        path = %cached.display(),
                        ?other,
                        %expected_uuid,
                        "converted user image layer cache has invalid or stale UUID"
                    );
                    None
                }
            }
        })
        .await
        .context("join indexed commit verification")
    }

    /// Look up a cached source config and its metadata by source identity.
    pub(crate) async fn lookup_image_config(
        &self,
        manifest_digest: &str,
        repository_scope: Option<&str>,
    ) -> Result<Option<(PathBuf, ImageResolutionMetadata)>> {
        self.ensure_initialized().await?;
        let filename = Self::source_image_filename(manifest_digest, repository_scope)?;
        let _lock = self.config_mutex(&filename).lock_owned().await;
        self.lookup_config_locked(&filename).await
    }

    async fn lookup_config_locked(
        &self,
        filename: &str,
    ) -> Result<Option<(PathBuf, ImageResolutionMetadata)>> {
        let image_config_path = self.config_path(filename);
        let Some((commits, metadata)) = self.lock_state().lookup_config(filename) else {
            return Ok(None);
        };

        let config_check = image_config_path.clone();
        let commit_store = self.commit_store.clone();
        let valid = tokio::task::spawn_blocking(move || -> Result<()> {
            let meta = config_check
                .metadata()
                .with_context(|| format!("stat cached config {}", config_check.display()))?;
            ensure!(
                meta.is_file() && meta.len() > 0,
                "cached config {} is empty or not a regular file",
                config_check.display()
            );
            verify_commit_files(&commit_store, &commits)
        })
        .await
        .context("join cached image config validation")?;

        if let Err(error) = valid {
            if !is_missing_or_invalid(&error) {
                return Err(error);
            }
            warn!(
                config = %image_config_path.display(),
                error = %error,
                "cached image config is unusable; removing so resolver can regenerate"
            );
            self.lock_state().unroot_config(filename);
            let _ = tokio::fs::remove_file(&image_config_path).await;
            let _ = tokio::fs::remove_file(image_config_path.with_extension("metadata.json")).await;
            return Ok(None);
        }

        if self.lock_state().touch_config(
            filename,
            unix_now_secs(),
            CONFIG_MTIME_TOUCH_DEBOUNCE_SECS,
        ) {
            let path = image_config_path.clone();
            let _ = tokio::task::spawn_blocking(move || {
                if let Ok(file) = std::fs::OpenOptions::new().write(true).open(path) {
                    let _ = file.set_modified(SystemTime::now());
                }
            })
            .await;
        }

        Ok(Some((image_config_path, metadata)))
    }

    pub(crate) async fn lookup_image_reference(
        &self,
        reference: &str,
    ) -> Result<Option<ImageReferenceRecord>> {
        reference::read_record(&self.reference_dir, reference).await
    }

    pub(crate) async fn record_image_reference(&self, record: &ImageReferenceRecord) -> Result<()> {
        let _records = self.reference_records.lock().await;
        reference::write_record(&self.reference_dir, record).await
    }

    /// Removes the reference records whose source image config is gone or
    /// is one of `leaving`, the configs that are about to be evicted.
    /// Returns how many it removed.
    pub(super) async fn prune_image_references(
        &self,
        leaving: &BTreeSet<PathBuf>,
    ) -> Result<usize> {
        let mut entries = match tokio::fs::read_dir(&self.reference_dir).await {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(error) => {
                return Err(error).with_context(|| {
                    format!("read image reference dir {}", self.reference_dir.display())
                })
            }
        };
        let mut removed = 0;
        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            // A file that is still being written has another extension.
            if path.extension().is_none_or(|extension| extension != "json") {
                continue;
            }
            // Read and remove under the lock: a record that a resolution
            // writes meanwhile is either seen here or written after.
            let _records = self.reference_records.lock().await;
            if self.reference_record_is_stale(&path, leaving).await? {
                match tokio::fs::remove_file(&path).await {
                    Ok(()) => removed += 1,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => {
                        return Err(error).with_context(|| {
                            format!("remove stale image reference record {}", path.display())
                        });
                    }
                }
            }
        }
        Ok(removed)
    }

    /// Whether the record at `path` serves no lookup: its source image
    /// config is gone or is one of `leaving`, or the record is malformed.
    /// Filesystem I/O errors propagate instead of marking a record stale.
    async fn reference_record_is_stale(
        &self,
        path: &Path,
        leaving: &BTreeSet<PathBuf>,
    ) -> Result<bool> {
        let record = match reference::inspect_record_file(path).await? {
            reference::StoredRecord::Found(record) => record,
            reference::StoredRecord::Missing => return Ok(false),
            reference::StoredRecord::Malformed => return Ok(true),
        };
        match Self::source_image_filename(
            &record.manifest_digest,
            record.repository_scope.as_deref(),
        ) {
            Ok(filename) => {
                let image_config_path = self.config_dir.join(filename);
                if leaving.contains(&image_config_path) {
                    return Ok(true);
                }
                let exists = tokio::fs::try_exists(&image_config_path)
                    .await
                    .with_context(|| {
                        format!(
                            "check cached source image config {}",
                            image_config_path.display()
                        )
                    })?;
                Ok(!exists)
            }
            Err(_) => Ok(true),
        }
    }

    /// Begin a conversion for one source image. The returned hold serializes
    /// work on that source config, blocks its eviction, and pins every commit
    /// it reuses or stores until it is published or dropped.
    pub(crate) async fn begin_image_conversion(
        self: &Arc<Self>,
        manifest_digest: &str,
        repository_scope: Option<&str>,
    ) -> Result<ConversionHold> {
        self.ensure_initialized().await?;
        let filename = Self::source_image_filename(manifest_digest, repository_scope)?;
        self.begin_config_conversion(filename).await
    }

    pub(crate) async fn begin_qemu_preparation(
        self: &Arc<Self>,
        key: &str,
    ) -> Result<ConversionHold> {
        self.ensure_initialized().await?;
        self.begin_config_conversion(format!("qemu/{key}-image.json"))
            .await
    }

    async fn begin_config_conversion(self: &Arc<Self>, filename: String) -> Result<ConversionHold> {
        let lock = self.config_mutex(&filename).lock_owned().await;
        let config_path = self.config_path(&filename);
        for path in [
            &self.commit_store,
            &self.index_dir,
            config_path.parent().expect("cache config has a parent"),
            &self.staging_dir,
        ] {
            tokio::fs::create_dir_all(path)
                .await
                .with_context(|| format!("create image cache dir {}", path.display()))?;
        }
        Ok(ConversionHold {
            image_cache: Arc::clone(self),
            filename,
            _lock: lock,
            pins: Vec::new(),
        })
    }

    /// Pin the commit-store commits referenced by an owner's runtime image
    /// configs, replacing any pin the owner already holds.
    pub(crate) async fn pin(
        &self,
        owner: RuntimeImageOwner,
        artifacts: RuntimeArtifactSet,
    ) -> Result<()> {
        let paths = artifacts.into_overlaybd_image_config_paths();
        if paths.is_empty() {
            self.unpin(owner);
            return Ok(());
        }
        self.ensure_initialized().await?;
        let (context, verify) = match owner {
            RuntimeImageOwner::Paused(_) => ("parse paused image config", false),
            _ => ("parse active runtime image config", true),
        };
        let commit_store = self.commit_store.clone();
        let state = Arc::clone(&self.state);
        let pin = tokio::task::spawn_blocking(move || -> Result<Option<RuntimeImagePin>> {
            let mut refs = Vec::new();
            for path in paths {
                refs.extend(
                    load_config_commits(&path, &commit_store, false)
                        .with_context(|| format!("{context} {}", path.display()))?,
                );
            }
            if refs.is_empty() {
                return Ok(None);
            }
            let slugs: Vec<String> = refs.iter().map(|(s, _)| s.clone()).collect();
            let pin = ImageCacheState::try_pin(&state, &slugs)
                .map_err(|_| anyhow!("commit is being reclaimed by GC"))?;
            if verify {
                verify_commit_files(&commit_store, &refs)?;
                state
                    .lock()
                    .expect("image cache state poisoned")
                    .confirm_commits(&refs);
            }
            Ok(Some(pin))
        })
        .await
        .context("join runtime image config pin")??;

        let mut pins = self.owner_pins.lock().expect("runtime image pins poisoned");
        let replaced = match pin {
            Some(pin) => pins.insert(owner, pin),
            None => pins.remove(&owner),
        };
        drop(pins);
        drop(replaced);
        Ok(())
    }

    pub(crate) fn unpin(&self, owner: RuntimeImageOwner) {
        let removed = self
            .owner_pins
            .lock()
            .expect("runtime image pins poisoned")
            .remove(&owner);
        drop(removed);
    }

    /// Run one GC pass: capacity eviction of source configs, then reclaim of
    /// commits no longer referenced by a source config or a runtime pin.
    pub(crate) async fn maintain(&self) -> Result<()> {
        let (collected, freed_bytes, retained) = self
            .run_maintenance(self.gc_watermark, self.gc_min_age)
            .await?;
        info!(
            reclaimed = collected,
            freed_bytes, retained, "image cache maintenance pass complete"
        );
        Ok(())
    }
}

impl OverlaybdLayerStore for ImageCacheService {
    /// Bind to the cached `file=` only for cache-local layers with no remote
    /// fallback, else the commit `dir=` (overlaybd falls back to the remote).
    fn layer_location(&self, digest: &str, size: u64, has_remote: bool) -> OverlaybdLayerLocation {
        if !has_remote
            && !self
                .lock_state()
                .commits
                .get(&commit_index::digest_slug(digest))
                .is_some_and(CommitEntry::is_deleting)
        {
            if let Some(file) =
                commit_index::cached_commit_file_if_usable(&self.commit_store, digest, size)
            {
                return OverlaybdLayerLocation::LocalFile(file);
            }
        }
        OverlaybdLayerLocation::CacheDir(commit_index::commit_dir(&self.commit_store, digest))
    }
}

pub(crate) struct ConversionHold {
    image_cache: Arc<ImageCacheService>,
    filename: String,
    _lock: OwnedMutexGuard<()>,
    pins: Vec<RuntimeImagePin>,
}

impl ConversionHold {
    pub(crate) fn qemu_config_path(&self) -> PathBuf {
        self.image_cache.config_path(&self.filename)
    }

    pub(crate) async fn qemu_config_is_cached(&self) -> Result<bool> {
        Ok(self
            .image_cache
            .lookup_config_locked(&self.filename)
            .await?
            .is_some())
    }

    pub(crate) async fn store_qemu_bake(&mut self, layer: LayerFile) -> Result<LayerFile> {
        let described = FileDigest::describe(&layer.path).await?;
        let (path, pin) = self
            .image_cache
            .store_and_pin_commit(
                &layer.path,
                &described.sha256,
                described.size,
                OVERLAYBD_COMMIT_FILE,
            )
            .await?;
        self.pins.push(pin);
        Ok(LayerFile::dense(
            path,
            layer.uuid,
            Some(overlaybd::LayerDescriptor {
                digest: described.sha256,
                size: described.size,
            }),
        ))
    }

    pub(crate) async fn publish_qemu_preparation(
        self,
        config: Option<Value>,
        record: &impl serde::Serialize,
    ) -> Result<()> {
        let bytes = serde_json::to_vec_pretty(record)?;
        if let Some(config) = config {
            self.publish_config(&config, ImageResolutionMetadata::default(), bytes)
                .await?;
        } else {
            let path = self.qemu_config_path();
            match tokio::fs::remove_file(&path).await {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
            self.image_cache.lock_state().unroot_config(&self.filename);
            let target = path.with_extension("metadata.json");
            tokio::task::spawn_blocking(move || -> Result<()> {
                stage_temp_file(&target, &bytes, "QEMU image metadata")?
                    .persist(&target)
                    .map_err(|error| error.error)?;
                Ok(())
            })
            .await??;
        }
        Ok(())
    }

    pub(crate) fn remote_layer_dir_hint(&self, layer_digest: &str) -> PathBuf {
        commit_index::commit_dir(&self.image_cache.commit_store, layer_digest)
    }

    /// Create a fresh staging dir for OCI-pull intermediates on the same
    /// filesystem as the commit store, so `layer.commit` can be hard-linked
    /// into it (avoids EXDEV).
    pub(crate) fn create_temp_staging_dir(&self) -> Result<tempfile::TempDir> {
        let parent = &self.image_cache.staging_dir;
        std::fs::create_dir_all(parent)
            .with_context(|| format!("create staging dir {}", parent.display()))?;
        tempfile::tempdir_in(parent)
            .with_context(|| format!("create tempdir in {}", parent.display()))
    }

    pub(crate) async fn lookup_converted_layer(
        &mut self,
        key: &LayerConversionKey,
    ) -> Result<Option<LayerFile>> {
        let index_path = commit_index::index_path(&self.image_cache.index_dir, key);
        let Some(index) = CommitIndex::read(&index_path).await? else {
            return Ok(None);
        };
        if !index.matches_oci_context(key) {
            return Ok(None);
        }
        let Some((cached, uuid, pin)) =
            self.image_cache.try_pin_indexed_commit(&index, key).await?
        else {
            return Ok(None);
        };
        self.pins.push(pin);

        info!(
            digest = %key.source_layer_digest,
            commit_digest = %index.commit_digest,
            path = %cached.display(),
            "user image layer already converted, reusing content-addressed cache"
        );
        Ok(Some(LayerFile::dense(
            cached,
            uuid,
            Some(overlaybd::LayerDescriptor {
                digest: index.commit_digest,
                size: index.size,
            }),
        )))
    }

    pub(crate) async fn store_converted_layer(
        &mut self,
        key: &LayerConversionKey,
        temp_commit: &Path,
    ) -> Result<LayerFile> {
        self.store_layer(key, temp_commit, OVERLAYBD_COMMIT_FILE)
            .await
    }

    pub(crate) async fn store_qcow2_layer(
        &mut self,
        key: &LayerConversionKey,
        source: &Path,
    ) -> Result<LayerFile> {
        self.store_layer(key, source, QCOW2_CACHE_FILE).await
    }

    async fn store_layer(
        &mut self,
        key: &LayerConversionKey,
        temp_commit: &Path,
        filename: &'static str,
    ) -> Result<LayerFile> {
        let temp_for_uuid = temp_commit.to_path_buf();
        let validation_key = key.clone();
        let uuid = tokio::task::spawn_blocking(move || {
            ImageCacheService::cached_layer_uuid(&temp_for_uuid, &validation_key)
        })
        .await
        .context("join converted layer UUID check")?
        .with_context(|| format!("read converted layer UUID {}", temp_commit.display()))?;
        let expected_uuid = key.layer_uuid();
        ensure!(
            uuid == expected_uuid,
            "converted user image layer {} has UUID {uuid}, expected {expected_uuid}",
            temp_commit.display()
        );
        let described = FileDigest::describe(temp_commit)
            .await
            .with_context(|| format!("describe converted layer {}", temp_commit.display()))?;
        let (stored, pin) = self
            .image_cache
            .store_and_pin_commit(temp_commit, &described.sha256, described.size, filename)
            .await?;
        self.pins.push(pin);

        let index_path = commit_index::index_path(&self.image_cache.index_dir, key);
        CommitIndex::oci_layer(key, described.sha256.clone(), described.size)
            .write(&index_path)
            .await?;

        Ok(LayerFile::dense(
            stored,
            uuid,
            Some(overlaybd::LayerDescriptor {
                digest: described.sha256,
                size: described.size,
            }),
        ))
    }

    /// Atomically publish the source config and its metadata sidecar, root the
    /// config's commits, and then release the conversion.
    pub(crate) async fn publish(
        self,
        overlaybd_config: &Value,
        metadata: ImageResolutionMetadata,
    ) -> Result<PathBuf> {
        let meta_bytes = serde_json::to_vec_pretty(&metadata)?;
        self.publish_config(overlaybd_config, metadata, meta_bytes)
            .await
    }

    async fn publish_config(
        self,
        overlaybd_config: &Value,
        metadata: ImageResolutionMetadata,
        meta_bytes: Vec<u8>,
    ) -> Result<PathBuf> {
        let image_config_path = self.image_cache.config_path(&self.filename);
        let metadata_path = image_config_path.with_extension("metadata.json");
        let cfg_bytes = serde_json::to_vec_pretty(overlaybd_config)?;

        let mut parsed: ImageConfig = serde_json::from_slice(&cfg_bytes)
            .with_context(|| format!("parse image config json {}", image_config_path.display()))?;
        resolve_image_config_local_paths(&image_config_path, &mut parsed);
        validate_image_config(&parsed)
            .with_context(|| format!("validate image config {}", image_config_path.display()))?;
        let commits = extract_commits(
            &image_config_path,
            parsed,
            &self.image_cache.commit_store,
            true,
        )?;

        let slugs: Vec<String> = commits.iter().map(|(s, _)| s.clone()).collect();
        let temp_pin = ImageCacheState::pin_waiting(&self.image_cache.state, &slugs).await;
        let commit_store = self.image_cache.commit_store.clone();
        let state = Arc::clone(&self.image_cache.state);
        let cfg_target = image_config_path.clone();

        tokio::task::spawn_blocking(move || -> Result<()> {
            let (_pin, hold) = (temp_pin, self);
            if !commits.is_empty() {
                verify_commit_files(&commit_store, &commits)?;
            }
            let staged_cfg = stage_temp_file(&cfg_target, &cfg_bytes, "image config")?;
            let staged_meta = stage_temp_file(&metadata_path, &meta_bytes, "image metadata")?;
            staged_cfg
                .persist(&cfg_target)
                .map_err(|e| e.error)
                .with_context(|| format!("persist image config {}", cfg_target.display()))?;
            let finish = (|| -> Result<()> {
                staged_meta
                    .persist(&metadata_path)
                    .map_err(|e| e.error)
                    .with_context(|| {
                        format!("persist image metadata {}", metadata_path.display())
                    })?;
                let now = unix_now_secs();
                let mtime = std::fs::metadata(&cfg_target)
                    .ok()
                    .and_then(|m| mtime_secs(&m))
                    .unwrap_or(now);
                state
                    .lock()
                    .expect("image cache state poisoned")
                    .root_config(hold.filename.clone(), commits, metadata, now, mtime)
            })();
            if let Err(err) = finish {
                state
                    .lock()
                    .expect("image cache state poisoned")
                    .unroot_config(&hold.filename);
                let _ = std::fs::remove_file(&cfg_target);
                let _ = std::fs::remove_file(&metadata_path);
                return Err(err);
            }
            Ok(())
        })
        .await
        .context("join image config atomic publish")??;

        Ok(image_config_path)
    }
}

pub(super) fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn load_config_commits(
    image_config_path: &Path,
    commit_store: &Path,
    source_only: bool,
) -> Result<Vec<(String, u64)>> {
    let image_config = load_overlaybd_image_config(image_config_path)
        .with_context(|| format!("load image config {}", image_config_path.display()))?;
    extract_commits(image_config_path, image_config, commit_store, source_only)
}

/// Commit-store `file=` lowers of an image config, as `(slug, size)`. Lowers
/// outside the commit store (remote `dir=` layers, repository-owned files of
/// published images, runtime-owned files) are owned elsewhere and skipped.
fn extract_commits(
    image_config_path: &Path,
    image_config: ImageConfig,
    commit_store: &Path,
    source_only: bool,
) -> Result<Vec<(String, u64)>> {
    ensure!(
        !source_only || image_config.upper.data.is_empty(),
        "source image config {} must not declare an upper layer",
        image_config_path.display()
    );
    let canonical_store = stable_path_identity(commit_store);
    let mut commits = Vec::new();
    let mut seen = BTreeSet::new();

    for (idx, lower) in image_config.lowers.into_iter().enumerate() {
        if lower.file.is_empty() {
            continue;
        }
        let file = PathBuf::from(&lower.file);
        let canonical_file = stable_path_identity(&file);
        let Ok(rel) = canonical_file.strip_prefix(&canonical_store) else {
            continue;
        };
        let mut comps = rel.components();
        let slug = match (comps.next(), comps.next(), comps.next()) {
            (Some(Component::Normal(slug)), Some(Component::Normal(leaf)), None)
                if leaf == OVERLAYBD_COMMIT_FILE || leaf == QCOW2_CACHE_FILE =>
            {
                slug.to_str()
                    .with_context(|| format!("non-utf8 commit dir in {}", file.display()))?
                    .to_string()
            }
            _ => bail!(
                "commit-store path {} does not match a supported payload filename under <slug>",
                file.display()
            ),
        };
        ensure!(
            !lower.digest.trim().is_empty() && lower.size > 0,
            "image config {} lower {idx} missing digest or size",
            image_config_path.display()
        );
        if seen.insert(slug.clone()) {
            commits.push((slug, lower.size));
        }
    }
    Ok(commits)
}

/// True when an error means a cached file is missing or malformed, not that it
/// could not be read; only the former justifies dropping a cached config.
fn is_missing_or_invalid(error: &anyhow::Error) -> bool {
    error.chain().all(|cause| {
        cause.downcast_ref::<std::io::Error>().is_none_or(|io_err| {
            matches!(
                io_err.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::InvalidData
            )
        })
    })
}

fn verify_commit_files(commit_store: &Path, commits: &[(String, u64)]) -> Result<()> {
    for (slug, expected_size) in commits {
        let dir = commit_store.join(slug);
        let dir_meta = std::fs::symlink_metadata(&dir)
            .with_context(|| format!("stat cached commit dir {}", dir.display()))?;
        ensure!(
            dir_meta.file_type().is_dir(),
            "cached commit dir {} is not a real directory",
            dir.display()
        );
        let (file, meta) = commit_index::cached_payload_metadata(&dir)
            .with_context(|| format!("stat cached payload under {}", dir.display()))?;
        ensure!(
            meta.file_type().is_file() && meta.len() == *expected_size,
            "cached commit {} invalid or size mismatch (expected {expected_size}, got {})",
            file.display(),
            meta.len()
        );
    }
    Ok(())
}

fn stable_path_identity(path: &Path) -> PathBuf {
    let base = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir().unwrap_or_default().join(path)
    };
    let mut cur = lexically_normalize_path(&base);
    for _ in 0..8 {
        let mut tail = Vec::new();
        let mut p = cur.as_path();
        cur = loop {
            if let Ok(real) = std::fs::canonicalize(p) {
                return tail.into_iter().rev().fold(real, |acc, c| acc.join(c));
            }
            if let Ok(link) = std::fs::read_link(p) {
                let target = p.parent().unwrap_or(Path::new("")).join(link);
                let next = tail.into_iter().rev().fold(target, |acc, c| acc.join(c));
                break lexically_normalize_path(&next);
            }
            let (Some(name), Some(parent)) = (p.file_name(), p.parent().filter(|&x| x != p)) else {
                return cur;
            };
            tail.push(name.to_os_string());
            p = parent;
        };
    }
    cur
}

fn mtime_secs(meta: &std::fs::Metadata) -> Option<u64> {
    meta.modified()
        .ok()?
        .duration_since(SystemTime::UNIX_EPOCH)
        .ok()
        .map(|d| d.as_secs())
}

fn read_dir_if_exists(dir: &Path, label: &str) -> Result<Vec<std::fs::DirEntry>> {
    match std::fs::read_dir(dir) {
        Ok(entries) => entries
            .collect::<std::io::Result<Vec<_>>>()
            .with_context(|| format!("read {label} {}", dir.display())),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(err) => Err(err).with_context(|| format!("read {label} {}", dir.display())),
    }
}

pub(super) fn stage_temp_file(
    target: &Path,
    bytes: &[u8],
    label: &str,
) -> Result<tempfile::NamedTempFile> {
    let parent = target
        .parent()
        .with_context(|| format!("{label} path has no parent: {}", target.display()))?;
    std::fs::create_dir_all(parent)
        .with_context(|| format!("create {label} parent {}", parent.display()))?;
    let tmp = tempfile::Builder::new()
        .suffix(".tmp")
        .tempfile_in(parent)
        .with_context(|| format!("create temp {label} in {}", parent.display()))?;
    std::fs::write(tmp.path(), bytes)
        .with_context(|| format!("write temp {label} {}", tmp.path().display()))?;
    Ok(tmp)
}

#[cfg(test)]
mod tests {
    use agentenv_domain::CommandContext;
    use overlaybd::backend::local::LocalFile;
    use overlaybd::index_file::{create_file_rw, LayerInfo};
    use overlaybd::virtual_file::VirtualFile;
    use serde_json::json;
    use tempfile::TempDir;

    use super::*;

    fn test_layout(temp: &TempDir) -> ResolvedImageCacheConfig {
        let root_dir = temp.path().join("image-cache");
        ResolvedImageCacheConfig {
            commit_store: root_dir.join("commits"),
            remote_blocks_dir: root_dir.join("remote-blocks"),
            root_dir,
            remote_blocks_size_gb: 10,
            capacity_bytes: None,
            open_evict_idle_secs: 600,
            remote_blocks_refill_size: 262144,
        }
    }

    fn test_service(temp: &TempDir) -> Arc<ImageCacheService> {
        Arc::new(ImageCacheService::new(
            test_layout(temp),
            None,
            Duration::ZERO,
        ))
    }

    fn cfg_json(repo_blob_url: &str, lowers: Value) -> Value {
        json!({ "repoBlobUrl": repo_blob_url, "lowers": lowers, "upper": {}, "resultFile": "" })
    }

    fn file_lower(path: &Path, digest: &str, size: u64) -> Value {
        json!({ "file": path.display().to_string(), "digest": digest, "size": size })
    }

    fn write_cfg(path: &Path, repo_blob_url: &str, lowers: Value) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(
            path,
            serde_json::to_vec_pretty(&cfg_json(repo_blob_url, lowers)).unwrap(),
        )
        .unwrap();
    }

    fn write_cached_pair(path: &Path, repo_blob_url: &str, lowers: Value) {
        write_cfg(path, repo_blob_url, lowers);
        std::fs::write(
            path.with_extension("metadata.json"),
            serde_json::to_vec(&ImageResolutionMetadata::default()).unwrap(),
        )
        .unwrap();
    }

    fn write_commit(service: &ImageCacheService, digest: &str, payload: &[u8]) -> PathBuf {
        let path =
            commit_index::commit_dir(&service.commit_store, digest).join(OVERLAYBD_COMMIT_FILE);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, payload).unwrap();
        path
    }

    #[tokio::test]
    async fn qemu_bake_is_rooted_across_cache_restart() -> Result<()> {
        let temp = TempDir::new()?;
        let service = test_service(&temp);
        let source = temp.path().join("bake.commit");
        std::fs::write(&source, b"bake")?;
        let mut hold = service.begin_qemu_preparation("test").await?;
        let config_path = hold.qemu_config_path();
        let layer = hold
            .store_qemu_bake(LayerFile::dense(source, uuid::Uuid::nil(), None))
            .await?;
        let descriptor = layer.descriptor.as_ref().unwrap();
        let config = cfg_json(
            "",
            json!([file_lower(&layer.path, &descriptor.digest, descriptor.size)]),
        );
        hold.publish_qemu_preparation(
            Some(config),
            &json!({ "guest_os": "windows", "envd_version": "v1", "baked_layer": layer }),
        )
        .await?;
        assert!(config_path.is_file());
        assert!(config_path.with_extension("metadata.json").is_file());
        assert!(layer.path.starts_with(&service.commit_store));

        let restarted = test_service(&temp);
        restarted.run_maintenance(None, Duration::ZERO).await?;
        assert!(layer.path.is_file());
        let hold = restarted.begin_qemu_preparation("test").await?;
        assert!(hold.qemu_config_is_cached().await?);
        drop(hold);

        restarted
            .run_maintenance(Some((1, 0)), Duration::ZERO)
            .await?;
        assert!(!config_path.exists());
        assert!(!config_path.with_extension("metadata.json").exists());
        assert!(!layer.path.exists());
        Ok(())
    }

    async fn write_test_index(service: &ImageCacheService, src: &str, commit: &str) {
        let key = conv_key(src);
        CommitIndex::oci_layer(&key, commit.into(), 4)
            .write(&commit_index::index_path(&service.index_dir, &key))
            .await
            .unwrap();
    }

    async fn write_sealed_layer(path: &Path, uuid: uuid::Uuid) {
        let data_file: Arc<dyn VirtualFile> = Arc::new(LocalFile::new(path).unwrap());
        let index_file: Arc<dyn VirtualFile> =
            Arc::new(LocalFile::new(path.with_extension("index")).unwrap());
        let mut info = LayerInfo::new(data_file, Some(index_file), 8192);
        info.uuid = uuid;
        let file = create_file_rw(info).await.unwrap();
        file.write_at(0, &[0x5a; 4096]).await.unwrap();
        file.close_seal().await.unwrap();
    }

    fn conv_key(src: &str) -> LayerConversionKey {
        LayerConversionKey {
            source_layer_digest: src.into(),
            converter_id: "test-conv".into(),
            virtual_size_gib: 1,
            mkfs: false,
            parent_commit_digest: None,
        }
    }

    #[test]
    fn source_config_filename_scopes_and_bounds_remote_repository() {
        let scope_a = format!("registry.example.com/team/{}", "x".repeat(160));
        let scope_b = format!("registry.example.com/team/{}", "y".repeat(160));
        let first =
            ImageCacheService::source_image_filename("sha256:abc123", Some(&scope_a)).unwrap();
        let second =
            ImageCacheService::source_image_filename("sha256:abc123", Some(&scope_b)).unwrap();
        assert!(!first.contains('/') && first.len() < 255);
        assert_eq!(
            first,
            ImageCacheService::source_image_filename("sha256:abc123", Some(&scope_a)).unwrap()
        );
        assert_ne!(first, second);
        assert_eq!(
            ImageCacheService::source_image_filename("sha256:abc123", Some("  ")).unwrap(),
            "sha256-abc123-image.json"
        );
    }

    #[tokio::test]
    async fn converted_layer_cache_validates_commit_and_uuid() {
        let temp = TempDir::new().unwrap();
        let service = test_service(&temp);
        let mut hold = service
            .begin_image_conversion("sha256:conv-test", None)
            .await
            .unwrap();
        write_test_index(&service, "sha256:src", "sha256:missing").await;
        write_test_index(&service, "sha256:bad-src", "sha256:bad").await;
        write_commit(&service, "sha256:bad", b"junk");

        for src in ["sha256:src", "sha256:bad-src"] {
            assert!(hold
                .lookup_converted_layer(&conv_key(src))
                .await
                .unwrap()
                .is_none());
        }

        let key = conv_key("sha256:source");
        let invalid = temp.path().join("wrong.commit");
        write_sealed_layer(&invalid, conv_key("sha256:other").layer_uuid()).await;
        let err = hold
            .store_converted_layer(&key, &invalid)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("has UUID"));
        assert!(hold.lookup_converted_layer(&key).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn qcow2_lower_cache_reuses_standalone_disk_bytes() {
        let temp = TempDir::new().unwrap();
        let service = test_service(&temp);
        let mut hold = service
            .begin_image_conversion("sha256:qcow2-test", None)
            .await
            .unwrap();
        let native_key = conv_key("sha256:source");
        let disk_key = LayerConversionKey {
            converter_id: format!(
                "test-conv{}",
                crate::image::oci_image::DISK_CONVERTER_SUFFIX
            ),
            virtual_size_gib: 0,
            mkfs: false,
            ..native_key.clone()
        };
        let source = temp.path().join("disk.qcow2");
        let mut header = [0u8; 104];
        header[..4].copy_from_slice(b"QFI\xfb");
        header[4..8].copy_from_slice(&3u32.to_be_bytes());
        header[24..32].copy_from_slice(&8192u64.to_be_bytes());
        std::fs::write(&source, header).unwrap();

        let stored = hold.store_qcow2_layer(&disk_key, &source).await.unwrap();
        let cached = hold
            .lookup_converted_layer(&disk_key)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cached.path, stored.path);
        assert_eq!(stored.path.file_name().unwrap(), QCOW2_CACHE_FILE);
        assert_eq!(std::fs::read(&cached.path).unwrap(), header);
        assert!(hold
            .lookup_converted_layer(&native_key)
            .await
            .unwrap()
            .is_none());
        let descriptor = stored.descriptor.as_ref().unwrap();
        let config = cfg_json(
            "",
            json!([file_lower(
                &stored.path,
                &descriptor.digest,
                descriptor.size
            )]),
        );
        hold.publish(&config, ImageResolutionMetadata::default())
            .await
            .unwrap();

        let restarted = test_service(&temp);
        assert!(restarted
            .lookup_image_config("sha256:qcow2-test", None)
            .await
            .unwrap()
            .is_some());
        restarted
            .run_maintenance(None, Duration::ZERO)
            .await
            .unwrap();
        assert!(stored.path.is_file());
        restarted
            .run_maintenance(Some((1, 0)), Duration::ZERO)
            .await
            .unwrap();
        assert!(!stored.path.exists());
    }

    #[tokio::test]
    async fn publish_lookup_restart_and_failed_republish_preserve_atomic_state() {
        let temp = TempDir::new().unwrap();
        let service = test_service(&temp);
        let commit_file = write_commit(&service, "sha256:layer", b"payload");
        let config = cfg_json("", json!([file_lower(&commit_file, "sha256:layer", 7)]));
        let metadata = ImageResolutionMetadata {
            base_context: CommandContext {
                workdir: "/work".into(),
                ..Default::default()
            },
            ..Default::default()
        };

        let published = service
            .begin_image_conversion("sha256:m", Some("repo/app"))
            .await
            .unwrap()
            .publish(&config, metadata.clone())
            .await
            .unwrap();
        assert_eq!(
            service
                .run_maintenance(None, Duration::ZERO)
                .await
                .unwrap()
                .0,
            0
        );
        let filename = published.file_name().unwrap().to_str().unwrap().to_string();

        let missing = commit_index::commit_dir(&service.commit_store, "sha256:missing")
            .join(OVERLAYBD_COMMIT_FILE);
        let conv_bad = service
            .begin_image_conversion("sha256:m", Some("repo/app"))
            .await
            .unwrap();
        assert!(conv_bad
            .publish(
                &cfg_json("", json!([file_lower(&missing, "sha256:missing", 7)])),
                ImageResolutionMetadata::default(),
            )
            .await
            .is_err());

        for svc in [Arc::clone(&service), test_service(&temp)] {
            let (_, found_meta) = svc
                .lookup_image_config("sha256:m", Some("repo/app"))
                .await
                .unwrap()
                .expect("published config must survive failed republish & restart");
            assert_eq!(found_meta, metadata);
            assert!(svc.lock_state().commits["sha256-layer"]
                .config_refs
                .contains(&filename));
        }
        let has_tmp = std::fs::read_dir(&service.config_dir)
            .unwrap()
            .filter_map(Result::ok)
            .any(|e| e.file_name().to_string_lossy().ends_with(".tmp"));
        assert!(!has_tmp);

        // If metadata persist fails after config rename overwrote disk, rollback must
        // purge both the half-written disk config and the stale in-memory config entry.
        let commit_v2 = write_commit(&service, "sha256:layer-v2", b"payload2");
        let meta_path = published.with_extension("metadata.json");
        std::fs::remove_file(&meta_path).unwrap();
        std::fs::create_dir(&meta_path).unwrap();
        let republish_err = service
            .begin_image_conversion("sha256:m", Some("repo/app"))
            .await
            .unwrap()
            .publish(
                &cfg_json("", json!([file_lower(&commit_v2, "sha256:layer-v2", 8)])),
                metadata,
            )
            .await;
        assert!(republish_err.is_err());
        assert!(!published.exists());
        assert!(!service.lock_state().configs.contains_key(&filename));
        assert!(service.lock_state().commits["sha256-layer"]
            .config_refs
            .is_empty());
        std::fs::remove_dir(&meta_path).unwrap();
        assert!(service
            .lookup_image_config("sha256:m", Some("repo/app"))
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn published_posix_image_does_not_own_or_charge_local_commits() -> Result<()> {
        use crate::cfg::ImageConfig;
        use crate::image::test_support::write_built_image;
        use crate::image::{ImageResolver, ResolvedBlockImage};
        use crate::repository::backends::PosixFsRepository;

        let temp = TempDir::new()?;
        let node = temp.path().join("node");
        let mut config = AppConfig::default();
        ImageConfig::normalize(&mut config.image, &node, &node);
        let service = ImageCacheService::shared_from_app_config(&config);
        let repository = Arc::new(PosixFsRepository::new(temp.path().join("repository")));
        let (_server, meta) = crate::metadata::test_meta(temp.path()).await;
        let resolver = ImageResolver::new(&config).with_repository(repository, meta);
        let digest = resolver
            .publish_image_with_tags(
                crate::types::DEFAULT_TEAM_ID,
                &ResolvedBlockImage {
                    layers: Default::default(),
                    image_ref: crate::digest::sha256_digest(b"source manifest"),
                    overlaybd_config_path: write_built_image(&temp.path().join("build")).await?,
                    base_context: CommandContext::default(),
                    raw_config: Some(json!({"Cmd": ["/bin/true"]})),
                },
                &[],
            )
            .await?;

        // The published config points at repository-owned files: it is cached
        // and survives a restart, but owns no commit-store commits.
        let resolved = resolver
            .resolve(crate::types::DEFAULT_TEAM_ID, &digest)
            .await?;
        assert!(resolved
            .overlaybd_config_path
            .starts_with(&service.config_dir));
        let published_name = resolved
            .overlaybd_config_path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap()
            .to_string();
        let restarted = Arc::new(ImageCacheService::new(
            config.image_cache_layout(),
            None,
            Duration::ZERO,
        ));
        restarted.ensure_initialized().await?;
        for svc in [&service, &restarted] {
            let state = svc.lock_state();
            assert!(state.configs[&published_name].commits.is_empty());
            assert!(state.commits.is_empty());
        }
        assert_eq!(
            resolver
                .resolve(crate::types::DEFAULT_TEAM_ID, &digest)
                .await?,
            resolved
        );

        // A converted source can have a separate local copy of the same layer.
        let published = overlaybd::config::load_image_config(&resolved.overlaybd_config_path)?;
        let layer = &published.lowers[0];
        let repository_file = PathBuf::from(&layer.file);
        let payload = std::fs::read(&repository_file)?;
        let local = write_commit(&service, &layer.digest, &payload);
        let source_config = service
            .begin_image_conversion("sha256:converted", None)
            .await?
            .publish(
                &cfg_json("", json!([file_lower(&local, &layer.digest, layer.size)])),
                ImageResolutionMetadata::default(),
            )
            .await?;

        // Evicting the source must collect only its local copy, even while the
        // published config continues to refer to the same digest in POSIX.
        let (collected, freed_bytes, _) = service
            .run_maintenance(Some((0, 0)), Duration::ZERO)
            .await?;
        assert_eq!((collected, freed_bytes), (1, layer.size));
        assert!(!source_config.exists());
        assert!(!local.exists());
        assert_eq!(std::fs::read(&repository_file)?, payload);
        assert!(resolved.overlaybd_config_path.exists());
        Ok(())
    }

    #[test]
    fn overlaybd_layer_location_respects_local_remote_and_deleting_states() {
        let temp = TempDir::new().unwrap();
        let service = test_service(&temp);
        let commit_file = write_commit(&service, "sha256:layer", b"layerbytes");
        assert!(matches!(
            service.layer_location("sha256:layer", 10, false),
            OverlaybdLayerLocation::LocalFile(p) if p == commit_file
        ));

        service
            .lock_state()
            .confirm_commits(&[("sha256-layer".into(), 10)]);
        service.lock_state().claim_deleting("sha256-layer").unwrap();
        assert!(matches!(
            service.layer_location("sha256:layer", 10, false),
            OverlaybdLayerLocation::CacheDir(_)
        ));
        service.lock_state().abort_delete("sha256-layer");
        assert!(matches!(
            service.layer_location("sha256:layer", 10, true),
            OverlaybdLayerLocation::CacheDir(_)
        ));
        assert!(matches!(
            service.layer_location("sha256:absent", 10, false),
            OverlaybdLayerLocation::CacheDir(_)
        ));
    }

    #[tokio::test]
    async fn gc_preserves_rooted_active_paused_and_rejects_symlink_dir_aliases() {
        let temp = TempDir::new().unwrap();
        let service = test_service(&temp);

        let dead = write_commit(&service, "sha256:dead", b"dead!");
        let shared = write_commit(&service, "sha512-256:shared", b"shared");
        let rooted_only = write_commit(&service, "sha256:rooted", b"rooted");
        let active_only = write_commit(&service, "sha256:active", b"active");
        let paused_only = write_commit(&service, "sha256:paused", b"paused");

        let alias_dir = service.commit_store.join("sha256-alias");
        std::os::unix::fs::symlink(active_only.parent().unwrap(), &alias_dir).unwrap();

        write_cached_pair(
            &service.config_dir.join("rooted-image.json"),
            "",
            json!([
                file_lower(&shared, "sha512-256:shared", 6),
                file_lower(&rooted_only, "sha256:rooted", 6),
            ]),
        );

        let links_dir = temp.path().join("links");
        std::fs::create_dir_all(&links_dir).unwrap();
        let active_link = links_dir.join("active-link.commit");
        std::os::unix::fs::symlink(&active_only, &active_link).unwrap();
        let dangling_link = links_dir.join("dangling.commit");
        std::os::unix::fs::symlink(
            commit_index::commit_dir(&service.commit_store, "sha256:missing")
                .join(OVERLAYBD_COMMIT_FILE),
            &dangling_link,
        )
        .unwrap();

        let active_cfg = temp.path().join("runtime/active.json");
        write_cfg(
            &active_cfg,
            "https://registry.example/v2/repo/blobs",
            json!([
                file_lower(&paused_only, "sha256:paused", 6),
                file_lower(&shared, "sha512-256:shared", 6),
                file_lower(&active_link, "sha256:active", 6),
                { "file": temp.path().join("elsewhere/foreign.commit").display().to_string() },
                { "dir": "../commits/sha256-remote", "digest": "sha256:remote", "size": 9 },
            ]),
        );
        let paused_cfg = temp.path().join("runtime/paused.json");
        write_cfg(
            &paused_cfg,
            "",
            json!([file_lower(&paused_only, "sha256:paused", 6)]),
        );

        let active_owner = RuntimeImageOwner::Running(1);
        let paused_owner = RuntimeImageOwner::Paused(SandboxId::new());
        service
            .pin(
                active_owner,
                RuntimeArtifactSet::from_overlaybd_image_configs(vec![active_cfg]),
            )
            .await
            .unwrap();
        service
            .pin(
                paused_owner,
                RuntimeArtifactSet::from_overlaybd_image_configs(vec![paused_cfg]),
            )
            .await
            .unwrap();

        for bad_lower in [
            json!([file_lower(&dangling_link, "sha256:missing", 999_999)]),
            json!([{ "file": active_only.display().to_string() }]),
            json!([{ "file": active_only.display().to_string(), "digest": "sha256:active" }]),
        ] {
            let bad_path = temp.path().join("runtime/bad.json");
            write_cfg(&bad_path, "", bad_lower);
            assert!(service
                .pin(
                    RuntimeImageOwner::Running(2),
                    RuntimeArtifactSet::from_overlaybd_image_configs(vec![bad_path]),
                )
                .await
                .is_err());
        }
        assert!(service
            .lock_state()
            .plan_capacity_eviction(100, 0, u64::MAX)
            .is_empty());

        service
            .lock_state()
            .confirm_commits(&[("sha256-alias".into(), 6)]);
        let (c1, f1, _) = service.run_maintenance(None, Duration::ZERO).await.unwrap();
        assert_eq!((c1, f1), (1, 5));
        assert!(!dead.exists() && std::fs::File::open(&active_only).is_ok());
        assert!(shared.exists() && rooted_only.exists() && paused_only.exists());
        std::fs::remove_file(&alias_dir).unwrap();
        service.lock_state().complete_delete("sha256-alias");

        let (c2, _, _) = service
            .run_maintenance(Some((0, 0)), Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(c2, 1);
        assert!(!rooted_only.exists() && shared.exists());

        service.unpin(active_owner);
        service.unpin(paused_owner);
        let (c3, _, _) = service.run_maintenance(None, Duration::ZERO).await.unwrap();
        assert_eq!(c3, 3);
        assert!(!shared.exists() && !active_only.exists() && !paused_only.exists());
    }

    #[tokio::test]
    async fn startup_purges_corrupt_configs_and_fails_closed_on_io_errors() {
        let temp = TempDir::new().unwrap();
        let service = test_service(&temp);
        let orphan_commit = write_commit(&service, "sha256:orphan", b"0123456789");

        let sidecarless_path = service
            .config_dir
            .join(ImageCacheService::source_image_filename("sha256:no-meta", None).unwrap());
        write_cfg(
            &sidecarless_path,
            "https://registry.example/v2/repo/blobs",
            json!([{ "digest": "sha256:remote", "size": 123 }]),
        );
        let bad_path = service
            .config_dir
            .join(ImageCacheService::source_image_filename("sha256:bad", None).unwrap());
        let bad_meta = bad_path.with_extension("metadata.json");
        std::fs::write(&bad_path, [0xff, 0xfe]).unwrap();
        std::fs::write(&bad_meta, b"{}").unwrap();
        let orphan_meta = service.config_dir.join("orphan-image.metadata.json");
        std::fs::write(&orphan_meta, b"{}").unwrap();
        let leftover_tmp = service.config_dir.join("stale.tmp");
        std::fs::write(&leftover_tmp, b"tmp").unwrap();

        let good_path = service
            .config_dir
            .join(ImageCacheService::source_image_filename("sha256:good", None).unwrap());
        let good_meta = good_path.with_extension("metadata.json");
        write_cfg(
            &good_path,
            "https://registry.example/v2/repo/blobs",
            json!([{ "digest": "sha256:remote", "size": 123 }]),
        );
        std::fs::create_dir(&good_meta).unwrap();
        assert!(service
            .lookup_image_config("sha256:good", None)
            .await
            .is_err());
        assert!(good_path.exists());

        std::fs::remove_dir(&good_meta).unwrap();
        std::fs::write(
            &good_meta,
            serde_json::to_vec(&ImageResolutionMetadata::default()).unwrap(),
        )
        .unwrap();

        assert!(service
            .lookup_image_config("sha256:good", None)
            .await
            .unwrap()
            .is_some());
        for miss in ["sha256:no-meta", "sha256:bad"] {
            assert!(service
                .lookup_image_config(miss, None)
                .await
                .unwrap()
                .is_none());
        }
        assert!(!sidecarless_path.exists() && !bad_path.exists() && !bad_meta.exists());
        assert!(!orphan_meta.exists() && !leftover_tmp.exists());

        let (collected, _, _) = service.run_maintenance(None, Duration::ZERO).await.unwrap();
        assert_eq!(collected, 1);
        assert!(!orphan_commit.exists());
    }

    #[tokio::test]
    async fn maintenance_evicts_capacity_configs_and_sweeps_stale_indexes() {
        let temp = TempDir::new().unwrap();
        let service = test_service(&temp);
        let commit = write_commit(&service, "sha256:hard", b"hard-commit");
        let local_cfg = service.config_dir.join("base-image.json");
        let remote_cfg = service.config_dir.join("remote-image.json");
        write_cached_pair(
            &local_cfg,
            "",
            json!([{ "file": "../commits/sha256-hard/overlaybd.commit", "digest": "sha256:hard", "size": 11 }]),
        );
        write_cached_pair(
            &remote_cfg,
            "https://registry.example/v2/repo/blobs",
            json!([{ "digest": "sha256:remote", "size": 123 }]),
        );

        let _live_idx_commit = write_commit(&service, "sha256:idx-live", b"live");
        write_test_index(&service, "sha256:src-live", "sha256:idx-live").await;
        write_test_index(&service, "sha256:src-dead", "sha256:idx-dead").await;
        let tmp_idx = service.index_dir.join("sha256-src-inflight/.tmp12345");
        std::fs::create_dir_all(tmp_idx.parent().unwrap()).unwrap();
        std::fs::write(&tmp_idx, b"").unwrap();
        service.ensure_initialized().await.unwrap();
        let _idx_pin =
            ImageCacheState::try_pin(&service.state, &["sha256-idx-live".into()]).unwrap();

        // A read error other than "missing" fails the lookup and keeps the cached config.
        let parked = service.commit_store.with_file_name("commits.parked");
        std::fs::rename(&service.commit_store, &parked).unwrap();
        std::os::unix::fs::symlink("commits", &service.commit_store).unwrap();
        assert!(service.lookup_image_config("base", None).await.is_err());
        std::fs::remove_file(&service.commit_store).unwrap();
        std::fs::rename(&parked, &service.commit_store).unwrap();
        assert!(local_cfg.exists() && service.lock_state().configs.contains_key("base-image.json"));

        let (collected, _, _) = service
            .run_maintenance(Some((0, 0)), Duration::ZERO)
            .await
            .unwrap();
        assert!(!local_cfg.exists() && !commit.exists() && remote_cfg.exists());
        assert_eq!(collected, 1);
        assert!(service.index_dir.join("sha256-src-live").exists());
        assert!(!service.index_dir.join("sha256-src-dead").exists());
        assert!(tmp_idx.exists());
    }

    #[tokio::test]
    async fn conversion_reuse_deleting_gate_notify_wakeup_and_reader_isolation() {
        let temp = TempDir::new().unwrap();
        let service = test_service(&temp);

        let key = conv_key("sha256:det-src");
        let staged = temp.path().join("det.commit");
        write_sealed_layer(&staged, key.layer_uuid()).await;
        let described = FileDigest::describe(&staged).await.unwrap();
        let slug = commit_index::digest_slug(&described.sha256);

        let mut hold1 = service
            .begin_image_conversion("sha256:m1", None)
            .await
            .unwrap();
        let seeded = hold1.store_converted_layer(&key, &staged).await.unwrap();
        assert_eq!(
            service
                .run_maintenance(None, Duration::ZERO)
                .await
                .unwrap()
                .0,
            0
        );

        let mut hold2 = service
            .begin_image_conversion("sha256:m2", None)
            .await
            .unwrap();
        let reused_lookup = hold2
            .lookup_converted_layer(&key)
            .await
            .unwrap()
            .expect("indexed commit must hit");
        drop(hold1);
        assert_eq!(
            service
                .run_maintenance(None, Duration::ZERO)
                .await
                .unwrap()
                .0,
            0
        );
        assert!(std::fs::File::open(&reused_lookup.path).is_ok());

        let mut hold3 = service
            .begin_image_conversion("sha256:m3", None)
            .await
            .unwrap();
        let reused_store = hold3.store_converted_layer(&key, &staged).await.unwrap();
        drop(hold2);
        assert_eq!(
            service
                .run_maintenance(None, Duration::ZERO)
                .await
                .unwrap()
                .0,
            0
        );
        assert!(std::fs::File::open(&reused_store.path).is_ok());
        drop(hold3);

        // GC claims Deleting first: lookup misses immediately, OwnedNotified created under lock
        // never loses a pre-poll broadcast, and concurrent store waits then rebuilds cleanly.
        assert_eq!(
            service.lock_state().claim_deleting(&slug),
            Some(Some(described.size))
        );
        let mut reader = service
            .begin_image_conversion("sha256:reader", None)
            .await
            .unwrap();
        assert!(reader.lookup_converted_layer(&key).await.unwrap().is_none());

        let pre_poll_waiter =
            ImageCacheState::try_pin(&service.state, std::slice::from_ref(&slug)).unwrap_err();
        let (svc, k, stg) = (Arc::clone(&service), key.clone(), staged.clone());
        let writer = tokio::spawn(async move {
            let mut h = svc
                .begin_image_conversion("sha256:writer", None)
                .await
                .unwrap();
            let layer = h.store_converted_layer(&k, &stg).await.unwrap();
            (layer, h)
        });
        tokio::task::yield_now().await;
        assert!(!writer.is_finished());

        tokio::fs::remove_file(&seeded.path).await.unwrap();
        let _ = tokio::fs::remove_dir(seeded.path.parent().unwrap()).await;
        service.lock_state().complete_delete(&slug);

        tokio::time::timeout(Duration::from_secs(1), pre_poll_waiter)
            .await
            .expect("OwnedNotified created under state lock must not miss notify_waiters");
        let (rebuilt, writer_hold) = writer.await.unwrap();
        assert!(std::fs::File::open(&rebuilt.path).is_ok());
        drop(writer_hold);

        // Failed lookup on a missing commit with stale index must neither inflate confirmed
        // capacity nor remove a concurrent writer's shared entry.
        tokio::fs::remove_file(&rebuilt.path).await.unwrap();
        service.lock_state().claim_deleting(&slug).unwrap();
        service.lock_state().complete_delete(&slug);

        let writer_pin =
            ImageCacheState::try_pin(&service.state, std::slice::from_ref(&slug)).unwrap();
        assert!(reader.lookup_converted_layer(&key).await.unwrap().is_none());
        assert_eq!(
            service
                .lock_state()
                .commits
                .values()
                .filter(|e| e.size.is_some())
                .count(),
            0
        );
        assert_eq!(service.lock_state().commits[&slug].pins, 1);
        drop(writer_pin);
    }

    fn reference_record(reference: &str, manifest_digest: &str) -> ImageReferenceRecord {
        ImageReferenceRecord {
            reference: reference.to_string(),
            source_image_ref: format!("registry.example/app@{manifest_digest}"),
            manifest_digest: manifest_digest.to_string(),
            repository_scope: None,
            image_format: "standard_oci".to_string(),
            pulled_manifest_digest: None,
        }
    }

    #[tokio::test]
    async fn image_reference_records_answer_for_their_own_reference() {
        let temp = TempDir::new().expect("tempdir");
        let service = test_service(&temp);
        let first = reference_record("registry.example/app:v1", "sha256:first");
        let second = reference_record("registry.example/app:v1", "sha256:second");

        service
            .record_image_reference(&first)
            .await
            .expect("record");
        service
            .record_image_reference(&second)
            .await
            .expect("replace");

        assert_eq!(
            service
                .lookup_image_reference("registry.example/app:v1")
                .await
                .expect("lookup"),
            Some(second)
        );
        assert_eq!(
            service
                .lookup_image_reference("registry.example/app:v2")
                .await
                .expect("lookup of an unknown reference"),
            None
        );
    }

    #[tokio::test]
    async fn capacity_eviction_removes_the_reference_records_of_the_images_it_evicts() {
        let temp = TempDir::new().expect("tempdir");
        let service = test_service(&temp);
        let commit_path = write_commit(&service, "sha256:evict-layer", b"payload");
        let config_path = service.config_dir.join(
            ImageCacheService::source_image_filename("sha256:evicted", None).expect("filename"),
        );
        write_cached_pair(
            &config_path,
            "",
            json!([file_lower(&commit_path, "sha256:evict-layer", 7)]),
        );
        let record = reference_record("registry.example/app:v1", "sha256:evicted");
        service
            .record_image_reference(&record)
            .await
            .expect("record");

        service
            .run_maintenance(Some((0, 0)), Duration::ZERO)
            .await
            .expect("eviction");

        // The same image can come back through another reference. It must
        // then find no record of this one.
        assert!(!config_path.exists());
        assert_eq!(
            service
                .lookup_image_reference("registry.example/app:v1")
                .await
                .expect("lookup"),
            None
        );
    }

    #[tokio::test]
    async fn maintenance_prunes_reference_records_of_images_that_left_the_cache() {
        let temp = TempDir::new().expect("tempdir");
        let service = test_service(&temp);
        let kept = reference_record("registry.example/app:kept", "sha256:kept");
        let gone = reference_record("registry.example/app:gone", "sha256:gone");
        service.record_image_reference(&kept).await.expect("record");
        service.record_image_reference(&gone).await.expect("record");
        let kept_config = service
            .config_dir
            .join(ImageCacheService::source_image_filename("sha256:kept", None).expect("filename"));
        write_cfg(
            &kept_config,
            "https://registry.example/v2/app/blobs",
            json!([]),
        );

        // A record that cannot name a source image, and a record that is
        // still being written.
        let mut unusable = reference_record("registry.example/app:unusable", "sha256:x");
        unusable.manifest_digest.clear();
        service
            .record_image_reference(&unusable)
            .await
            .expect("record");
        let in_progress = service.reference_dir.join("in-progress.json.tmp");
        std::fs::write(&in_progress, b"{").expect("write partial record");

        let removed = service
            .prune_image_references(&BTreeSet::new())
            .await
            .expect("prune");

        assert_eq!(removed, 2);
        assert!(in_progress.exists());
        let lookup = |reference: &'static str| service.lookup_image_reference(reference);
        assert_eq!(
            lookup("registry.example/app:kept").await.expect("lookup"),
            Some(kept)
        );
        assert_eq!(
            lookup("registry.example/app:gone").await.expect("lookup"),
            None
        );
    }

    #[tokio::test]
    async fn capacity_eviction_prunes_reference_record_before_evicting_source_config() {
        let temp = TempDir::new().expect("tempdir");
        let service = test_service(&temp);
        let commit_path = write_commit(&service, "sha256:ordered-layer", b"payload");
        let filename =
            ImageCacheService::source_image_filename("sha256:ordered", None).expect("filename");
        let config_path = service.config_dir.join(&filename);
        write_cached_pair(
            &config_path,
            "",
            json!([file_lower(&commit_path, "sha256:ordered-layer", 7)]),
        );
        let record = reference_record("registry.example/app:ordered", "sha256:ordered");
        service
            .record_image_reference(&record)
            .await
            .expect("record");

        // Hold the config mutex so eviction skips removing the config file.
        // The final sweep then still sees the config on disk, so the record
        // is gone only because the pre-eviction prune removed it first.
        let _config_lock = service.config_mutex(&filename).lock_owned().await;
        service
            .run_maintenance(Some((0, 0)), Duration::ZERO)
            .await
            .expect("maintenance");
        drop(_config_lock);

        assert!(config_path.exists());
        assert_eq!(
            service
                .lookup_image_reference("registry.example/app:ordered")
                .await
                .expect("lookup"),
            None
        );
    }

    #[cfg(unix)]
    fn chmod_denies_unlink(root: &Path) -> bool {
        use std::os::unix::fs::PermissionsExt;

        let dir = root.join("chmod-unlink-probe");
        let file = dir.join("entry");
        std::fs::create_dir(&dir).expect("create unlink probe dir");
        std::fs::write(&file, b"probe").expect("write unlink probe file");
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o555))
            .expect("make unlink probe dir read-only");
        let denied = std::fs::remove_file(&file).is_err();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755))
            .expect("restore unlink probe dir permissions");
        let _ = std::fs::remove_dir_all(&dir);
        denied
    }

    #[cfg(unix)]
    fn chmod_denies_stat(root: &Path) -> bool {
        use std::os::unix::fs::PermissionsExt;

        let dir = root.join("chmod-stat-probe");
        let file = dir.join("entry");
        std::fs::create_dir(&dir).expect("create stat probe dir");
        std::fs::write(&file, b"probe").expect("write stat probe file");
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o000))
            .expect("make stat probe dir unreadable");
        let denied = std::fs::metadata(&file).is_err();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755))
            .expect("restore stat probe dir permissions");
        let _ = std::fs::remove_dir_all(&dir);
        denied
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn capacity_eviction_skips_eviction_when_reference_unlink_fails() {
        use std::os::unix::fs::PermissionsExt;

        let temp = TempDir::new().expect("tempdir");
        if !chmod_denies_unlink(temp.path()) {
            return;
        }
        let service = test_service(&temp);
        let commit_path = write_commit(&service, "sha256:unlink-layer", b"payload");
        let config_path = service.config_dir.join(
            ImageCacheService::source_image_filename("sha256:unlink-fail", None).expect("filename"),
        );
        write_cached_pair(
            &config_path,
            "",
            json!([file_lower(&commit_path, "sha256:unlink-layer", 7)]),
        );
        let record = reference_record("registry.example/app:unlink", "sha256:unlink-fail");
        service
            .record_image_reference(&record)
            .await
            .expect("record");

        std::fs::set_permissions(
            &service.reference_dir,
            std::fs::Permissions::from_mode(0o555),
        )
        .expect("make reference dir read-only");
        let leaving = BTreeSet::from([config_path.clone()]);
        let prune_result = service.prune_image_references(&leaving).await;
        let maintain_result = service.run_maintenance(Some((0, 0)), Duration::ZERO).await;
        std::fs::set_permissions(
            &service.reference_dir,
            std::fs::Permissions::from_mode(0o755),
        )
        .expect("restore reference dir permissions");

        let error = prune_result.expect_err("read-only reference dir must fail unlink");
        assert!(
            format!("{error:#}").contains(&service.reference_dir.display().to_string()),
            "unlink error should include the record path: {error:#}"
        );
        maintain_result.expect("maintenance logs warning and continues");
        assert!(
            config_path.exists(),
            "source config must not be evicted when pre-eviction reference prune fails"
        );
        assert_eq!(
            service
                .lookup_image_reference("registry.example/app:unlink")
                .await
                .expect("lookup"),
            Some(record)
        );
    }

    #[tokio::test]
    async fn maintenance_removes_malformed_json_but_propagates_read_errors() {
        let temp = TempDir::new().expect("tempdir");
        let service = test_service(&temp);
        let kept = reference_record("registry.example/app:kept", "sha256:kept-read");
        service.record_image_reference(&kept).await.expect("record");
        let kept_config = service.config_dir.join(
            ImageCacheService::source_image_filename("sha256:kept-read", None).expect("filename"),
        );
        write_cfg(
            &kept_config,
            "https://registry.example/v2/app/blobs",
            json!([]),
        );

        let corrupt = service.reference_dir.join("corrupt.json");
        std::fs::write(&corrupt, b"{not valid json").expect("write corrupt record");
        let removed = service
            .prune_image_references(&BTreeSet::new())
            .await
            .expect("prune corrupt record");
        assert_eq!(removed, 1);
        assert!(!corrupt.exists());

        // A directory at a .json path forces a filesystem read error (EISDIR).
        let unreadable = service.reference_dir.join("unreadable.json");
        std::fs::create_dir(&unreadable).expect("create unreadable record dir");
        let error = service
            .prune_image_references(&BTreeSet::new())
            .await
            .expect_err("read error must propagate");
        assert!(
            format!("{error:#}").contains(&unreadable.display().to_string()),
            "read error should include path: {error:#}"
        );
        assert!(unreadable.exists());
        assert_eq!(
            service
                .lookup_image_reference("registry.example/app:kept")
                .await
                .expect("lookup"),
            Some(kept)
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn maintenance_propagates_config_stat_error_without_deleting_record() {
        use std::os::unix::fs::PermissionsExt;

        let temp = TempDir::new().expect("tempdir");
        if !chmod_denies_stat(temp.path()) {
            return;
        }
        let service = test_service(&temp);
        let kept = reference_record("registry.example/app:stat-err", "sha256:stat-err");
        service.record_image_reference(&kept).await.expect("record");
        let kept_config = service.config_dir.join(
            ImageCacheService::source_image_filename("sha256:stat-err", None).expect("filename"),
        );
        write_cfg(
            &kept_config,
            "https://registry.example/v2/app/blobs",
            json!([]),
        );

        std::fs::set_permissions(&service.config_dir, std::fs::Permissions::from_mode(0o000))
            .expect("make config dir unreadable");
        let result = service.prune_image_references(&BTreeSet::new()).await;
        std::fs::set_permissions(&service.config_dir, std::fs::Permissions::from_mode(0o755))
            .expect("restore config dir permissions");

        let error = result.expect_err("stat permission error must propagate");
        assert!(
            format!("{error:#}").contains(&kept_config.display().to_string()),
            "stat error should include config path: {error:#}"
        );
        assert_eq!(
            service
                .lookup_image_reference("registry.example/app:stat-err")
                .await
                .expect("lookup"),
            Some(kept)
        );
    }
}

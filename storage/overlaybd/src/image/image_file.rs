use crate::backend::local::LocalFile;
use crate::backend::switch::new_switch_file;
use crate::backend::tar::new_tar_file_adaptor;
use crate::config::{
    DownloadConfig, ImageConfig, LayerConfig, OverlaybdCompactOutput, UpperConfig, UpperMode,
};
use crate::image::helper::prepare_runtime_upper;
use crate::image::image_service::CacheDownloadRequest;
use crate::image::image_service::ImageService;
use crate::io::virtual_file::VirtualFile;
use crate::layer::layer_metadata::{COMMIT_FILE_NAME, SEALED_FILE_NAME};
use crate::layer::{create_commit_args, LayerFile, RestackResult};
use crate::lsmt::file::{
    merge_files_ro, open_file_rw, open_files_ro_with_premerged_cache, stack_files,
    warm_premerged_index_cache, DataStat, LSMTFile, LSMTFileType, LSMTReadOnlyFile,
    LayerDescriptor, PremergedIndexCachePolicy, MAX_STACK_LAYERS, PARALLEL_LOAD_INDEX,
};
use crate::prefetch::{new_prefetcher, PrefetchMode, Prefetcher};
use anyhow::{bail, ensure, Context, Result};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream::{self, StreamExt};
use std::fmt;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::RwLock;
use tracing::warn;
use uuid::Uuid;

const DEFAULT_BLOCK_SIZE: u32 = 512;
const IO_ENGINE_LIBAIO: u32 = 2;
/// Preallocation chunk size for `O_DIRECT` hybrid uppers so concurrent appends
/// stay within `i_size` and remain 4 KiB-aligned.
const HYBRID_DIRECT_IO_PREALLOC_CHUNK_BYTES: u64 = 64 * 1024 * 1024;

struct OpenedLowerLayer {
    file: Arc<dyn VirtualFile>,
    download: Option<CacheDownloadRequest>,
}

struct OpenedLowerFiles {
    file: Option<LSMTReadOnlyFile>,
    downloads: Vec<CacheDownloadRequest>,
}

struct InitializedImageFile {
    state: LiveImageState,
    downloads: Vec<CacheDownloadRequest>,
    prefetcher: Option<Prefetcher>,
    replay_prefetch: bool,
}

enum ImageFileBase {
    ReadOnly(LSMTReadOnlyFile),
    /// Temporal memory keeps its sparse upper in writable format but opens
    /// the backing file read-only. Access permission is independent of format.
    Upper {
        file: LSMTFile,
        read_only_upper: bool,
    },
}

impl ImageFileBase {
    fn is_read_only(&self) -> bool {
        self.writable().is_none()
    }

    fn writable(&self) -> Option<&LSMTFile> {
        match self {
            Self::Upper {
                file,
                read_only_upper: false,
            } => Some(file),
            _ => None,
        }
    }

    async fn sync(&self) -> Result<()> {
        match self {
            Self::ReadOnly(file) => file.sync().await,
            Self::Upper { file, .. } => file.sync().await,
        }
    }
}

#[derive(Debug)]
struct LiveImageState {
    config: ImageConfig,
    base: ImageFileBase,
    lower_virtual_size: Option<u64>,
    premerged_index_cache_dir: PathBuf,
    premerged_index_cache_policy: PremergedIndexCachePolicy,
}

#[derive(Debug, Error)]
#[error("restack snapshot mutated live runtime before failing: {message}")]
pub struct RestackSnapshotTerminalFailure {
    message: String,
}

impl RestackSnapshotTerminalFailure {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

fn into_restack_terminal_failure(err: anyhow::Error) -> anyhow::Error {
    RestackSnapshotTerminalFailure::new(format!("{err:#}")).into()
}

impl fmt::Debug for ImageFileBase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ReadOnly(_) => f.write_str("ImageFileBase::ReadOnly(..)"),
            Self::Upper {
                read_only_upper, ..
            } => f
                .debug_struct("ImageFileBase::Upper")
                .field("read_only_upper", read_only_upper)
                .finish_non_exhaustive(),
        }
    }
}

/// Refuse an upper that cannot be sealed, naming the `operation` the user asked for.
///
/// Which files have to be present is decided by the mode: a log-structured or hybrid
/// upper keeps its mappings in a separate index, and sealing one without that index
/// would produce a layer that owns nothing. Sparse carries its index inside the data
/// file, so the data path is all it needs.
fn ensure_sealable_upper(upper: &UpperConfig, operation: &str) -> Result<()> {
    let needs_index = matches!(
        upper.writable_mode(),
        UpperMode::LogStructured | UpperMode::HybridLogStructured
    );
    if upper.data.is_empty() || (needs_index && upper.index.is_empty()) {
        bail!("{operation} requires a writable upper layer");
    }
    Ok(())
}

#[derive(Debug)]
pub struct ImageFile {
    state: RwLock<LiveImageState>,
    size_bytes: AtomicU64,
    num_lbas: AtomicU64,
    pub block_size: u32,
    prefetcher: Option<Prefetcher>,
    upper_direct_io: bool,
}

impl ImageFile {
    pub async fn open(
        config: ImageConfig,
        image_service: ImageService,
        device_key: Option<PathBuf>,
    ) -> Result<Self> {
        Self::open_with_upper_access(config, image_service, device_key, false).await
    }

    pub(crate) async fn open_with_upper_access(
        config: ImageConfig,
        image_service: ImageService,
        device_key: Option<PathBuf>,
        read_only_upper: bool,
    ) -> Result<Self> {
        ensure!(
            !read_only_upper || config.upper.writable_mode() == UpperMode::Sparse,
            "read-only upper access requires a sparse OverlayBD upper"
        );
        let download_cfg = config
            .effective_download(image_service.global_config())
            .clone();
        let upper_direct_io = image_service.global_config().upper_direct_io;
        let mut initialized =
            Self::init_image_file(&config, &image_service, &download_cfg, read_only_upper).await?;
        let size = Self::base_size(&initialized.state.base).await?;
        let block_size = DEFAULT_BLOCK_SIZE;
        let num_lbas = size / u64::from(block_size);
        image_service
            .submit_bk_downloads(initialized.downloads, device_key)
            .await?;
        if initialized.replay_prefetch {
            if let Some(prefetcher) = initialized.prefetcher.as_mut() {
                prefetcher.replay()?;
            }
        }

        Ok(Self {
            state: RwLock::new(initialized.state),
            size_bytes: AtomicU64::new(size),
            num_lbas: AtomicU64::new(num_lbas),
            block_size,
            prefetcher: initialized.prefetcher,
            upper_direct_io,
        })
    }

    pub fn size_bytes(&self) -> u64 {
        self.size_bytes.load(Ordering::Relaxed)
    }

    pub async fn lower_configs(&self) -> Vec<LayerConfig> {
        self.state.read().await.config.lowers.clone()
    }

    pub async fn image_config(&self) -> ImageConfig {
        self.state.read().await.config.clone()
    }

    pub fn num_lbas(&self) -> u64 {
        self.num_lbas.load(Ordering::Relaxed)
    }

    pub async fn is_read_only(&self) -> bool {
        let state = self.state.read().await;
        state.base.is_read_only()
    }

    /// Data usage of the live image: unique bytes mapped by the merged index
    /// (`valid_data_size`) and the top layer's physical size
    /// (`total_data_size`). Cheap in-memory index scan; feeds observability
    /// of layer bloat and TRIM headroom.
    pub async fn data_stat(&self) -> Result<DataStat> {
        let state = self.state.read().await;
        match &state.base {
            ImageFileBase::ReadOnly(file) => Ok(file.data_stat()),
            ImageFileBase::Upper { file, .. } => file.data_stat().await,
        }
    }

    /// Data usage of the writable upper layer alone, or `None` for a read-only
    /// image. Both `valid_data_size` (non-zeroed bytes written to the upper,
    /// excluding lower layers and discarded ranges) and `total_data_size`
    /// (upper physical data high-water size) are scoped to the upper layer.
    pub async fn upper_stat(&self) -> Result<Option<DataStat>> {
        let state = self.state.read().await;
        match &state.base {
            ImageFileBase::ReadOnly(_) => Ok(None),
            ImageFileBase::Upper { file, .. } => file.upper_stat().await.map(Some),
        }
    }

    /// Consumed write budget of the writable upper that can be reconstructed
    /// from its files.
    ///
    /// `Some` for append-only (log-structured) uppers, where every reserved
    /// write byte is appended to the data file, so its growth since creation
    /// is the consumed total. `None` for uppers that write data in place
    /// (sparse, hybrid), whose cumulative reserved total stays larger than
    /// anything the files record, and for read-only images.
    pub async fn upper_restorable_write_bytes(&self) -> Result<Option<u64>> {
        // Resolve the writable data file under the state guard, then read its
        // size after dropping the guard: the size is filesystem metadata I/O,
        // and holding the read guard across it would keep state-mutating
        // operations such as restack and reopen from taking the write lock
        // for as long as the upper filesystem stalls.
        let Some((data_file, header_size)) = ({
            let state = self.state.read().await;
            match &state.base {
                ImageFileBase::ReadOnly(_) => None,
                ImageFileBase::Upper {
                    read_only_upper: true,
                    ..
                } => None,
                ImageFileBase::Upper { file, .. } => file.restorable_write_size_source(),
            }
        }) else {
            return Ok(None);
        };
        Ok(Some(data_file.size().await?.saturating_sub(header_size)))
    }

    /// Opaque identifier of the current writable upper's generation, taken
    /// from its header UUID. A restack recreates the upper with a new
    /// identifier, so a record that names a different generation describes an
    /// upper this one replaced. Errors on read-only images and when the
    /// upper's header carries no valid UUID.
    pub async fn upper_generation(&self) -> Result<String> {
        let state = self.state.read().await;
        match &state.base {
            ImageFileBase::ReadOnly(_) => bail!("image has no writable upper"),
            ImageFileBase::Upper {
                read_only_upper: true,
                ..
            } => bail!("image has no writable upper"),
            ImageFileBase::Upper { file, .. } => Ok(file.rw_uuid()?.to_string()),
        }
    }

    /// Path of the writable upper's data file, as configured for the live
    /// image. Errors on read-only images.
    ///
    /// A restack (`create_snapshot_and_restack`) recreates the upper at this
    /// same path, so it is the stable place for state that must outlive the
    /// upper it describes.
    pub async fn upper_data_path(&self) -> Result<PathBuf> {
        let state = self.state.read().await;
        match &state.base {
            ImageFileBase::ReadOnly(_) => bail!("image has no writable upper"),
            ImageFileBase::Upper {
                read_only_upper: true,
                ..
            } => bail!("image has no writable upper"),
            ImageFileBase::Upper { .. } => Ok(PathBuf::from(&state.config.upper.data)),
        }
    }

    pub fn get_uuid(&self, layer_idx: usize) -> Result<Uuid> {
        let state = self.state.blocking_read();
        match &state.base {
            ImageFileBase::ReadOnly(file) => file.get_uuid(layer_idx),
            ImageFileBase::Upper { file, .. } => file.get_uuid(layer_idx),
        }
    }

    pub async fn compact(
        &self,
        destination: Arc<dyn VirtualFile>,
        output: OverlaybdCompactOutput,
        compute_digest: bool,
    ) -> Result<(Uuid, Option<LayerDescriptor>)> {
        let mut args = create_commit_args(destination, output, compute_digest).await?;
        let uuid = Uuid::new_v4();
        args.uuid = Some(uuid);
        args.concurrency = 32;
        let state = self.state.read().await;
        let descriptor = match &state.base {
            ImageFileBase::ReadOnly(file) => file.flatten(args).await,
            ImageFileBase::Upper { file, .. } => file.flatten_with_args(args).await,
        }?;
        Ok((uuid, descriptor))
    }

    /// Seal the writable upper and move the finished layer to `output_layer_path`.
    ///
    /// Named after [`LSMTFile::close_seal`] and terminal in the same way: **the image
    /// must not be used after this returns.** Its upper is sealed, so every write
    /// answers "File is sealed.", and the data file no longer exists at the path the
    /// config still names. Nothing here tries to leave a recoverable state behind,
    /// because there is no state worth recovering to — the caller asked for this
    /// upper to become a layer.
    ///
    /// [`Self::create_snapshot_and_restack`] is the same seal followed by stacking a
    /// fresh upper on the result, for a caller that has to keep serving.
    ///
    /// The move is a plain rename, so **an existing file at `output_layer_path` is
    /// replaced**. Whoever chooses that path decides whether something being there
    /// already means a previous attempt left a layer worth keeping.
    pub async fn close_seal(&self, output_layer_path: &Path) -> Result<Option<LayerDescriptor>> {
        // Exclusive rather than shared, unlike `export_upper_as_sealed`: this one
        // modifies the upper it is reading, so no I/O may be in flight beside it.
        let state = self.state.write().await;
        ensure_sealable_upper(&state.config.upper, "close_seal")?;
        let upper_data_path = Path::new(&state.config.upper.data);
        let current = state
            .base
            .writable()
            .context("close_seal requires a writable upper layer")?;

        // Before the seal, so that an output path that cannot exist is refused while
        // the upper is still intact.
        if let Some(output_dir) = output_layer_path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            tokio::fs::create_dir_all(output_dir)
                .await
                .with_context(|| {
                    format!("create the layer's directory {}", output_dir.display())
                })?;
        }

        // The seal writes the compact index and trailer through the upper's open
        // handle — `LSMTFile::close_seal` takes no path — so the rename comes last,
        // which is what leaves a failed seal's data file where it was.
        let descriptor = current
            .close_seal()
            .await
            .with_context(|| format!("seal the upper {}", upper_data_path.display()))?;
        tokio::fs::rename(upper_data_path, output_layer_path)
            .await
            .with_context(|| {
                format!(
                    "move the sealed layer from {} to {}",
                    upper_data_path.display(),
                    output_layer_path.display()
                )
            })?;
        Ok(descriptor)
    }

    /// Flush image state while excluding concurrent I/O through this image.
    ///
    /// The caller must first stop the owning VM from issuing new requests.
    /// Taking the write lock then waits for already-dispatched requests before
    /// flushing buffered index entries so the upper can be reopened. Temporal
    /// continuations do not require data to survive a host power loss.
    pub async fn flush_for_checkpoint(&self) -> Result<ImageConfig> {
        let state = self.state.write().await;
        if let Some(upper) = state.base.writable() {
            upper.flush_for_checkpoint().await?;
        }
        Ok(state.config.clone())
    }

    /// Return the reopen config under the same state lock as the restack.
    pub async fn create_snapshot_and_restack(
        &self,
        output_layer_path: &Path,
        compact_from: Option<usize>,
        compute_compaction_digest: bool,
    ) -> Result<(Option<RestackResult>, ImageConfig)> {
        let mut state = self.state.write().await;
        let upper_mode = state.config.upper.writable_mode();
        let upper_data_path = PathBuf::from(&state.config.upper.data);
        let upper_index_path = (!state.config.upper.index.is_empty())
            .then(|| PathBuf::from(&state.config.upper.index));
        ensure_sealable_upper(&state.config.upper, "create_snapshot_and_restack")?;
        let Some(output_dir) = output_layer_path.parent() else {
            bail!(
                "snapshot output path has no parent directory: {}",
                output_layer_path.display()
            );
        };
        tokio::fs::create_dir_all(output_dir)
            .await
            .with_context(|| format!("create snapshot output dir {}", output_dir.display()))?;

        let premerged_index_cache_dir = state.premerged_index_cache_dir.clone();
        let premerged_index_cache_policy = state.premerged_index_cache_policy;
        let current = state
            .base
            .writable()
            .context("create_snapshot_and_restack requires a writable image")?;

        // An empty upper can still carry a resize that the lowers do not contain.
        if state.lower_virtual_size == Some(current.size().await?)
            && current.index().read().await.upper_len() == 0
        {
            return Ok((None, state.config.clone()));
        }

        // Validate the final stack before sealing: a full stack must leave the
        // current image writable when this capture is rejected.
        let lower_count = current.lower_count();
        let mut lowers = state.config.lowers.clone();
        ensure!(
            lower_count == lowers.len(),
            "live lower/config count mismatch"
        );
        ensure!(
            lower_count == 0 || current.index().read().await.lower.is_some(),
            "{lower_count} lower layers have no merged index to restack onto"
        );
        let final_lower_count = match compact_from {
            Some(start) => {
                ensure!(
                    start < lower_count && lower_count - start >= 2,
                    "compaction requires at least two existing lower layers"
                );
                start + 2
            }
            None => lower_count + 1,
        };
        ensure!(
            final_lower_count <= MAX_STACK_LAYERS,
            "snapshot would exceed lower layer limit: {final_lower_count} > {MAX_STACK_LAYERS}"
        );
        let (compacted_stack, compacted_lowers) = if let Some(start) = compact_from {
            let mut lower_files = current.lower_layer_files_bottom_to_top();
            let range = start..lowers.len();
            let compacted_path = output_dir.join("managed-base.commit");
            let (file, layer) = Self::compact_lowers(
                &lower_files[start..],
                &compacted_path,
                compute_compaction_digest,
            )
            .await?;
            lower_files.truncate(start);
            lower_files.push(file);
            lowers.truncate(start);
            lowers.push(LayerConfig::from(&layer));
            let stack = open_files_ro_with_premerged_cache(
                &lower_files,
                &premerged_index_cache_dir,
                premerged_index_cache_policy,
            )
            .await?;
            (Some(stack), Some((range, layer)))
        } else {
            (None, None)
        };

        let virtual_size = self.size_bytes();
        let sparse = current.file_type() == LSMTFileType::SparseReadWrite;
        let max_io_size = current.get_max_io_size();
        let group_commit_size = current.get_index_group_commit_size();
        let (restacked, descriptor, uuid) = async {
            let (lower, descriptor) = current.close_seal_onto(compacted_stack.as_ref()).await?;
            let uuid = lower.get_uuid(0)?;

            tokio::fs::rename(&upper_data_path, output_layer_path)
                .await
                .with_context(|| {
                    format!(
                        "move sealed upper data from {} to {}",
                        upper_data_path.display(),
                        output_layer_path.display()
                    )
                })?;

            prepare_runtime_upper(
                &upper_data_path,
                upper_index_path.as_deref(),
                virtual_size,
                upper_mode,
            )
            .context("prepare fresh upper after restack")?;

            let new_upper = Self::open_upper(&state.config.upper, self.upper_direct_io, false)
                .await
                .context("open fresh upper after restack")?
                .expect("writable upper was validated before restack");
            new_upper.set_max_io_size(max_io_size)?;
            new_upper.set_index_group_commit(group_commit_size)?;

            let restacked = stack_files(&new_upper, &lower, false)
                .await
                .context("restack fresh upper onto sealed snapshot lower")?;
            warm_premerged_index_cache(
                &lower,
                &premerged_index_cache_dir,
                premerged_index_cache_policy,
            )
            .await;
            Ok::<_, anyhow::Error>((restacked, descriptor, uuid))
        }
        .await
        .map_err(into_restack_terminal_failure)?;

        let sealed_upper = if sparse {
            LayerFile::sealed_sparse(output_layer_path.to_path_buf(), uuid)
        } else {
            LayerFile::dense(output_layer_path.to_path_buf(), uuid, descriptor)
        };
        lowers.push(LayerConfig::from(&sealed_upper));
        state.config.lowers = lowers;
        state.lower_virtual_size = Some(virtual_size);
        state.base = ImageFileBase::Upper {
            file: restacked,
            read_only_upper: false,
        };
        self.update_size_metadata(virtual_size);
        Ok((
            Some(RestackResult {
                sealed_upper,
                compacted_lowers,
            }),
            state.config.clone(),
        ))
    }

    async fn compact_lowers(
        files: &[Arc<dyn VirtualFile>],
        path: &Path,
        compute_digest: bool,
    ) -> Result<(Arc<dyn VirtualFile>, LayerFile)> {
        let temporary = path.with_extension(format!("{}.tmp", Uuid::new_v4()));
        let result = async {
            let output: Arc<dyn VirtualFile> = Arc::new(LocalFile::new(&temporary)?);
            let mut args =
                create_commit_args(output.clone(), OverlaybdCompactOutput::Raw, compute_digest)
                    .await?;
            let uuid = Uuid::new_v4();
            args.uuid = Some(uuid);
            args.concurrency = 32;
            let descriptor = merge_files_ro(files, args).await?;
            // Validate the generated layer before changing the live upper.
            LSMTReadOnlyFile::open(output.clone()).await?;
            tokio::fs::rename(&temporary, path).await?;
            Ok((
                output,
                LayerFile::dense(path.to_path_buf(), uuid, descriptor),
            ))
        }
        .await;
        if result.is_err() {
            let _ = tokio::fs::remove_file(&temporary).await;
        }
        result
    }

    async fn init_image_file(
        config: &ImageConfig,
        image_service: &ImageService,
        download_cfg: &DownloadConfig,
        read_only_upper: bool,
    ) -> Result<InitializedImageFile> {
        let mut lowers_config = config.lowers.clone();
        let mut prefetcher = None;
        let mut skip_background_download = false;
        let concurrency = image_service.global_config().prefetch_config.concurrency;

        if config.acceleration_layer && !lowers_config.is_empty() {
            let accel_layer = lowers_config.pop().expect("checked non-empty lowers");
            let trace_file = Path::new(&accel_layer.dir).join("trace");
            if Prefetcher::detect_mode(&trace_file) == PrefetchMode::Replay {
                prefetcher = Some(new_prefetcher(trace_file, concurrency)?);
            }
        } else if !config.record_trace_path.is_empty()
            && tokio::fs::try_exists(&config.record_trace_path).await?
        {
            let mode = Prefetcher::detect_mode(&config.record_trace_path);
            if mode != PrefetchMode::Disabled {
                prefetcher = Some(new_prefetcher(&config.record_trace_path, concurrency)?);
                if mode == PrefetchMode::Record {
                    skip_background_download = true;
                }
            }
        }

        let lowers = Self::open_lowers(
            &lowers_config,
            &config.repo_blob_url,
            download_cfg,
            download_cfg.enable && !skip_background_download,
            image_service,
            prefetcher.as_ref(),
        )
        .await?;
        let upper_file = Self::open_upper(
            &config.upper,
            image_service.global_config().upper_direct_io,
            read_only_upper,
        )
        .await?;
        let replay_prefetch = prefetcher
            .as_ref()
            .map(|prefetcher| prefetcher.mode() == PrefetchMode::Replay)
            .unwrap_or(false)
            && lowers.file.is_some();
        let premerged_index_cache_dir =
            PathBuf::from(&image_service.global_config().cache_config.cache_dir);
        let premerged_index_cache_policy = PremergedIndexCachePolicy::hybrid(
            image_service.global_config().cache_config.cache_size_gb,
        );

        let lower_virtual_size = match lowers.file.as_ref() {
            Some(lower) => Some(lower.size().await?),
            None => None,
        };
        let downloads = lowers.downloads;
        let base = match (lowers.file, upper_file) {
            (Some(lower), Some(upper)) => {
                let upper = stack_files(&upper, &lower, false).await?;
                ImageFileBase::Upper {
                    file: upper,
                    read_only_upper,
                }
            }
            (Some(lower), None) => ImageFileBase::ReadOnly(lower),
            (None, Some(upper)) => ImageFileBase::Upper {
                file: upper,
                read_only_upper,
            },
            (None, None) => bail!("image config has no lower and no upper layer"),
        };

        Ok(InitializedImageFile {
            state: LiveImageState {
                config: config.clone(),
                base,
                lower_virtual_size,
                premerged_index_cache_dir,
                premerged_index_cache_policy,
            },
            downloads,
            prefetcher,
            replay_prefetch,
        })
    }

    async fn open_lowers(
        lowers: &[LayerConfig],
        repo_blob_url: &str,
        download_cfg: &DownloadConfig,
        collect_download_requests: bool,
        image_service: &ImageService,
        prefetcher: Option<&Prefetcher>,
    ) -> Result<OpenedLowerFiles> {
        if lowers.is_empty() {
            return Ok(OpenedLowerFiles {
                file: None,
                downloads: Vec::new(),
            });
        }

        let results = stream::iter(lowers.iter().cloned().enumerate())
            .map(|(index, layer)| {
                let image_service = image_service.clone();
                let repo_blob_url = layer.effective_repo_blob_url(repo_blob_url).to_string();
                async move {
                    let file = Self::open_lower_layer(
                        &image_service,
                        &repo_blob_url,
                        download_cfg,
                        collect_download_requests,
                        prefetcher,
                        layer,
                        index,
                    )
                    .await;
                    (index, file)
                }
            })
            .buffer_unordered(PARALLEL_LOAD_INDEX)
            .collect::<Vec<_>>()
            .await;

        let mut ordered: Vec<Option<OpenedLowerLayer>> = (0..lowers.len()).map(|_| None).collect();
        for (index, result) in results {
            ordered[index] =
                Some(result.with_context(|| format!("failed to open lower layer {index}"))?);
        }

        let mut files = Vec::with_capacity(ordered.len());
        let mut downloads = Vec::new();
        for entry in ordered.into_iter().flatten() {
            files.push(entry.file);
            if let Some(download) = entry.download {
                downloads.push(download);
            }
        }
        let cache_cfg = &image_service.global_config().cache_config;
        let merged = open_files_ro_with_premerged_cache(
            &files,
            &cache_cfg.cache_dir,
            PremergedIndexCachePolicy::hybrid(cache_cfg.cache_size_gb),
        )
        .await?;

        Ok(OpenedLowerFiles {
            file: Some(merged),
            downloads,
        })
    }

    async fn open_lower_layer(
        image_service: &ImageService,
        repo_blob_url: &str,
        download_cfg: &DownloadConfig,
        collect_download_requests: bool,
        prefetcher: Option<&Prefetcher>,
        layer: LayerConfig,
        index: usize,
    ) -> Result<OpenedLowerLayer> {
        let local_path = Self::open_localfile_path(&layer).await?;
        let mut opened = if let Some(local_path) = local_path {
            match Self::open_ro_file(&local_path, image_service).await {
                Ok(file) => OpenedLowerLayer {
                    file,
                    download: None,
                },
                Err(err) if is_not_found(&err) && !layer.uuid.is_empty() => {
                    Self::open_ro_p2p_uuid(image_service, &layer).await?
                }
                Err(err) => return Err(err),
            }
        } else {
            Self::open_ro_remote(
                image_service,
                repo_blob_url,
                download_cfg,
                collect_download_requests,
                &layer,
                index,
            )
            .await?
        };

        if let Some(prefetcher) = prefetcher {
            opened.file = prefetcher.new_prefetch_file(opened.file, index as u32);
        }

        if !layer.target_file.is_empty()
            || !layer.target_digest.is_empty()
            || !layer.gzip_index.is_empty()
        {
            return Err(anyhow::anyhow!(
                "warp/targetDigest/gzipIndex lower layers are not migrated in Rust image_file yet",
            ));
        }

        Ok(opened)
    }

    async fn open_upper(
        upper: &UpperConfig,
        upper_direct_io: bool,
        read_only_upper: bool,
    ) -> Result<Option<LSMTFile>> {
        if upper.data.is_empty() {
            return Ok(None);
        }
        if !upper.target.is_empty() || !upper.gzip_index.is_empty() {
            return Err(anyhow::anyhow!(
                "warp/gzipIndex upper layers are not migrated in Rust image_file yet",
            ));
        }

        let data_file: Arc<dyn VirtualFile> = if read_only_upper {
            Arc::new(LocalFile::open_ro(&upper.data)?)
        } else {
            Arc::new(
                LocalFile::builder()
                    .create(false)
                    .direct_io(upper_direct_io)
                    .open(&upper.data)?,
            )
        };
        let idx_file = if upper.index.is_empty() {
            ensure!(
                upper.writable_mode() == UpperMode::Sparse,
                "log-structured upper requires upper.index"
            );
            None
        } else {
            let file = if read_only_upper {
                LocalFile::open_ro(&upper.index)?
            } else {
                LocalFile::open_rw(&upper.index, false)?
            };
            Some(Arc::new(file) as Arc<dyn VirtualFile>)
        };
        let lsmt = open_file_rw(data_file, idx_file).await?;
        if !read_only_upper && upper_direct_io && lsmt.file_type() == LSMTFileType::HybridReadWrite
        {
            lsmt.set_prealloc_chunk_size(HYBRID_DIRECT_IO_PREALLOC_CHUNK_BYTES);
        }
        Ok(Some(lsmt))
    }

    async fn open_localfile_path(layer: &LayerConfig) -> Result<Option<PathBuf>> {
        if !layer.file.is_empty() {
            return Ok(Some(PathBuf::from(&layer.file)));
        }
        if layer.dir.is_empty() {
            return Ok(None);
        }

        let commit = Path::new(&layer.dir).join(COMMIT_FILE_NAME);
        if tokio::fs::try_exists(&commit).await? {
            return Ok(Some(commit));
        }

        let sealed = Path::new(&layer.dir).join(SEALED_FILE_NAME);
        if tokio::fs::try_exists(&sealed).await? {
            return Ok(Some(sealed));
        }

        Ok(None)
    }

    async fn open_ro_file(
        path: &Path,
        image_service: &ImageService,
    ) -> Result<Arc<dyn VirtualFile>> {
        let path_display = path.to_string_lossy().into_owned();
        let direct_io = image_service.io_engine() == IO_ENGINE_LIBAIO;
        let file: Arc<dyn VirtualFile> = Arc::new(
            LocalFile::builder()
                .write(false)
                .create(false)
                .direct_io(direct_io)
                .open(path)?,
        );
        let tar_file = new_tar_file_adaptor(file).await?;
        let switch = new_switch_file(tar_file, true, Some(path_display.as_str())).await?;
        Ok(switch)
    }

    async fn open_ro_p2p_uuid(
        image_service: &ImageService,
        layer: &LayerConfig,
    ) -> Result<OpenedLowerLayer> {
        let uuid = Uuid::parse_str(&layer.uuid)
            .with_context(|| format!("invalid overlaybd layer uuid '{}'", layer.uuid))?;
        let p2p_uuid_address = image_service
            .p2p_uuid_address()
            .context("lower layer local file is missing and p2p uuid facade is not configured")?;
        let url = format!("{}/{}", p2p_uuid_address.trim_end_matches('/'), uuid);
        let remote_file = image_service
            .open_source_blob_with_size(&url, (layer.size != 0).then_some(layer.size))
            .await?;
        let tar_file = new_tar_file_adaptor(remote_file).await?;
        let switch_file = new_switch_file(tar_file, false, Some(&url)).await?;
        Ok(OpenedLowerLayer {
            file: switch_file,
            download: None,
        })
    }

    async fn base_size(base: &ImageFileBase) -> Result<u64> {
        match base {
            ImageFileBase::ReadOnly(file) => file.size().await,
            ImageFileBase::Upper { file, .. } => file.size().await,
        }
    }

    fn update_size_metadata(&self, size: u64) {
        self.size_bytes.store(size, Ordering::Relaxed);
        self.num_lbas
            .store(size / u64::from(self.block_size), Ordering::Relaxed);
    }

    async fn open_ro_remote(
        image_service: &ImageService,
        repo_blob_url: &str,
        download_cfg: &DownloadConfig,
        collect_download_requests: bool,
        layer: &LayerConfig,
        index: usize,
    ) -> Result<OpenedLowerLayer> {
        if layer.digest.is_empty() {
            bail!("lower layer {index} has no local file and no digest");
        }
        if repo_blob_url.is_empty() {
            bail!("repoBlobUrl is empty for remote lower layer");
        }

        if !layer.uuid.is_empty() && image_service.p2p_uuid_address().is_some() {
            match Self::open_ro_p2p_uuid(image_service, layer).await {
                Ok(opened) => return Ok(opened),
                Err(error) => {
                    warn!(
                        layer_index = index,
                        uuid = %layer.uuid,
                        error = ?error,
                        "p2p uuid lower open failed; falling back to remote digest"
                    );
                }
            }
        }

        let url = format!("{}/{}", repo_blob_url.trim_end_matches('/'), layer.digest);
        let source_size = (layer.size != 0).then_some(layer.size);
        let (remote_file, download) = if collect_download_requests {
            match image_service
                .open_remote_blob_for_bk_download_with_size(&url, source_size, download_cfg.clone())
                .await
            {
                Ok((remote_file, request)) => (remote_file, Some(request)),
                // Background request construction is an optimization; a
                // cache/source hiccup must not abort the image open. Log only
                // the fixed category (the error chain may embed the URL).
                Err(_) => {
                    tracing::warn!(
                        error_category = "bk_download_request_build_failed",
                        "falling back to foreground-only open for remote layer"
                    );
                    (
                        image_service
                            .open_remote_blob_with_size(&url, source_size)
                            .await?,
                        None,
                    )
                }
            }
        } else {
            (
                image_service
                    .open_remote_blob_with_size(&url, source_size)
                    .await?,
                None,
            )
        };
        let tar_file = new_tar_file_adaptor(remote_file).await?;
        let switch_file = new_switch_file(tar_file, false, Some(&url)).await?;
        Ok(OpenedLowerLayer {
            file: switch_file,
            download,
        })
    }
}

fn is_not_found(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        cause
            .downcast_ref::<std::io::Error>()
            .is_some_and(|io| io.kind() == ErrorKind::NotFound)
    })
}

impl Drop for ImageFile {
    fn drop(&mut self) {
        let _ = self.prefetcher.take();
    }
}

#[async_trait]
impl VirtualFile for ImageFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let state = self.state.read().await;
        match &state.base {
            ImageFileBase::ReadOnly(file) => file.read_at(offset, len).await,
            ImageFileBase::Upper { file, .. } => file.read_at(offset, len).await,
        }
    }

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        let state = self.state.read().await;
        match &state.base {
            ImageFileBase::ReadOnly(file) => file.read_at_into(offset, dst).await,
            ImageFileBase::Upper { file, .. } => file.read_at_into(offset, dst).await,
        }
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        let state = self.state.read().await;
        state
            .base
            .writable()
            .context("writing read-only image file")?
            .write_at(offset, data)
            .await
    }

    #[cfg(feature = "io-uring")]
    fn read_at_with_ctx<'a>(
        &'a self,
        ctx: crate::io::virtual_file::IoCtx<'a>,
        offset: u64,
        len: usize,
    ) -> crate::io::virtual_file::LocalBoxFuture<'a, Result<Bytes>> {
        Box::pin(async move {
            let state = self.state.read().await;
            match &state.base {
                ImageFileBase::ReadOnly(file) => file.read_at_with_ctx(ctx, offset, len).await,
                ImageFileBase::Upper { file, .. } => file.read_at_with_ctx(ctx, offset, len).await,
            }
        })
    }

    #[cfg(feature = "io-uring")]
    fn read_at_into_with_ctx<'a>(
        &'a self,
        ctx: crate::io::virtual_file::IoCtx<'a>,
        offset: u64,
        dst: &'a mut [u8],
    ) -> crate::io::virtual_file::LocalBoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            let state = self.state.read().await;
            match &state.base {
                ImageFileBase::ReadOnly(file) => file.read_at_into_with_ctx(ctx, offset, dst).await,
                ImageFileBase::Upper { file, .. } => {
                    file.read_at_into_with_ctx(ctx, offset, dst).await
                }
            }
        })
    }

    #[cfg(feature = "io-uring")]
    fn write_at_with_ctx<'a>(
        &'a self,
        ctx: crate::io::virtual_file::IoCtx<'a>,
        offset: u64,
        data: &'a [u8],
    ) -> crate::io::virtual_file::LocalBoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            let state = self.state.read().await;
            state
                .base
                .writable()
                .context("writing read-only image file")?
                .write_at_with_ctx(ctx, offset, data)
                .await
        })
    }

    #[cfg(feature = "io-uring")]
    fn write_bytes_at_with_ctx<'a>(
        &'a self,
        ctx: crate::io::virtual_file::IoCtx<'a>,
        offset: u64,
        data: Bytes,
    ) -> crate::io::virtual_file::LocalBoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            let state = self.state.read().await;
            state
                .base
                .writable()
                .context("writing read-only image file")?
                .write_bytes_at_with_ctx(ctx, offset, data)
                .await
        })
    }

    async fn discard(&self, offset: u64, len: u64) -> Result<()> {
        let state = self.state.read().await;
        state
            .base
            .writable()
            .context("discarding read-only image file")?
            .discard(offset, len)
            .await?;
        self.update_size_metadata(Self::base_size(&state.base).await?);
        Ok(())
    }

    async fn size(&self) -> Result<u64> {
        let state = self.state.read().await;
        let size = Self::base_size(&state.base).await?;
        self.update_size_metadata(size);
        Ok(size)
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        let state = self.state.read().await;
        state
            .base
            .writable()
            .context("truncating read-only image file")?
            .truncate(size)
            .await?;
        self.update_size_metadata(Self::base_size(&state.base).await?);
        Ok(())
    }

    async fn sync(&self) -> Result<()> {
        let state = self.state.read().await;
        state.base.sync().await
    }

    async fn seek_data(&self, offset: u64) -> Result<Option<u64>> {
        let state = self.state.read().await;
        match &state.base {
            ImageFileBase::ReadOnly(file) => {
                <LSMTReadOnlyFile as VirtualFile>::seek_data(file, offset).await
            }
            ImageFileBase::Upper { file, .. } => {
                <LSMTFile as VirtualFile>::seek_data(file, offset).await
            }
        }
    }

    async fn seek_hole(&self, offset: u64) -> Result<Option<u64>> {
        let state = self.state.read().await;
        match &state.base {
            ImageFileBase::ReadOnly(file) => {
                <LSMTReadOnlyFile as VirtualFile>::seek_hole(file, offset).await
            }
            ImageFileBase::Upper { file, .. } => {
                <LSMTFile as VirtualFile>::seek_hole(file, offset).await
            }
        }
    }

    async fn evict_range(&self, offset: u64, len: u64) -> Result<()> {
        let state = self.state.read().await;
        match &state.base {
            ImageFileBase::ReadOnly(file) => file.evict_range(offset, len).await,
            ImageFileBase::Upper { file, .. } => file.evict_range(offset, len).await,
        }
    }

    async fn evict_all(&self) -> Result<()> {
        let state = self.state.read().await;
        match &state.base {
            ImageFileBase::ReadOnly(file) => file.evict_all().await,
            ImageFileBase::Upper { file, .. } => file.evict_all().await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::DownloadConfig;
    use crate::layer::layer_metadata::read_overlaybd_layer_uuid;
    use crate::layer::layer_metadata::read_overlaybd_layer_virtual_size;
    use crate::lsmt::file::{create_file_rw, open_file_ro, open_files_ro, LayerInfo, RwLayout};
    use crate::prefetch::new_prefetcher;
    use axum::body::Body;
    use axum::extract::{Request, State};
    use axum::http::header::CONTENT_RANGE as CONTENT_RANGE_RAW;
    use axum::http::{HeaderMap as HttpHeaderMap, Response, StatusCode as HttpStatusCode};
    use axum::routing::{any, get};
    use axum::{Json, Router};
    use serde_json::json;
    use sha2::{Digest, Sha256};
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
    use std::sync::Arc;
    use tempfile::TempDir;
    use tokio::net::TcpListener;
    use tokio::time::{sleep, Duration};

    async fn create_sealed_lower(path: &Path, index_path: &Path, payload: &[u8]) -> Result<()> {
        let data_file: Arc<dyn VirtualFile> = Arc::new(LocalFile::new(path)?);
        let index_file: Arc<dyn VirtualFile> = Arc::new(LocalFile::new(index_path)?);
        let args = LayerInfo::new(data_file.clone(), Some(index_file), payload.len() as u64);
        let lsmt = create_file_rw(args).await?;
        lsmt.write_at(0, payload).await?;
        lsmt.close_seal().await?;
        Ok(())
    }

    fn write_json(path: &Path, value: &serde_json::Value) {
        std::fs::write(
            path,
            serde_json::to_vec_pretty(value).expect("serialize json"),
        )
        .expect("write json");
    }

    async fn spawn_server(app: Router) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind server");
        let addr = listener.local_addr().expect("server addr");
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("run server");
        });
        (format!("http://{addr}"), handle)
    }

    fn parse_request_range(headers: &HttpHeaderMap) -> Option<(u64, u64)> {
        let raw = headers.get(reqwest::header::RANGE)?.to_str().ok()?.trim();
        let raw = raw.strip_prefix("bytes=")?;
        let (start, end) = raw.split_once('-')?;
        Some((start.parse().ok()?, end.parse().ok()?))
    }

    fn encode_hex(bytes: &[u8]) -> String {
        let mut out = String::with_capacity(bytes.len() * 2);
        for byte in bytes {
            use std::fmt::Write as _;
            let _ = write!(&mut out, "{byte:02x}");
        }
        out
    }

    fn digest_of(data: &[u8]) -> String {
        format!("sha256:{}", encode_hex(&Sha256::digest(data)))
    }

    #[derive(Clone, Debug)]
    struct RemoteLayerState {
        blob: Arc<Vec<u8>>,
        data_bytes: Arc<AtomicUsize>,
        digest: String,
    }

    async fn handle_remote_blob(
        State(state): State<RemoteLayerState>,
        headers: HttpHeaderMap,
    ) -> Response<Body> {
        let host = headers
            .get("host")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        let location = format!("http://{host}/data/{}", state.digest);
        Response::builder()
            .status(HttpStatusCode::FOUND)
            .header(reqwest::header::LOCATION, location)
            .body(Body::empty())
            .expect("302 response")
    }

    async fn handle_remote_data(
        State(state): State<RemoteLayerState>,
        headers: HttpHeaderMap,
    ) -> Response<Body> {
        let len = state.blob.len() as u64;
        let (start, end) = parse_request_range(&headers).expect("range header");
        let start = start.min(len.saturating_sub(1));
        let end = end.min(len.saturating_sub(1));
        let body = state.blob[start as usize..=end as usize].to_vec();
        state
            .data_bytes
            .fetch_add(body.len(), AtomicOrdering::Relaxed);
        Response::builder()
            .status(HttpStatusCode::PARTIAL_CONTENT)
            .header(CONTENT_RANGE_RAW, format!("bytes {start}-{end}/{len}"))
            .header(reqwest::header::CONTENT_LENGTH, body.len().to_string())
            .body(Body::from(body))
            .expect("206 response")
    }

    async fn handle_token() -> Json<serde_json::Value> {
        Json(json!({ "token": "read-token" }))
    }

    async fn handle_remote_request(
        State(state): State<RemoteLayerState>,
        request: Request,
    ) -> Response<Body> {
        let path = request.uri().path().to_string();
        let headers = request.headers().clone();

        if path.starts_with("/v2/ns/repo/blobs/") {
            return handle_remote_blob(State(state), headers).await;
        }
        if path.starts_with("/data/") {
            return handle_remote_data(State(state), headers).await;
        }

        Response::builder()
            .status(HttpStatusCode::NOT_FOUND)
            .body(Body::empty())
            .expect("404 response")
    }

    async fn create_initialized_upper_with_mode(
        data_path: &Path,
        index_path: Option<&Path>,
        virtual_size: u64,
        mode: UpperMode,
    ) -> Result<()> {
        let data_file: Arc<dyn VirtualFile> = Arc::new(LocalFile::new(data_path)?);
        let index_file = match mode {
            UpperMode::Sparse => None,
            UpperMode::LogStructured | UpperMode::HybridLogStructured => {
                let index_path =
                    index_path.context("log-structured test upper requires an index path")?;
                Some(Arc::new(LocalFile::new(index_path)?) as Arc<dyn VirtualFile>)
            }
        };
        let mut args = LayerInfo::new(data_file, index_file, virtual_size);
        args.rw_layout = RwLayout::from(mode);
        let _upper = create_file_rw(args).await?;
        Ok(())
    }

    async fn create_initialized_upper(
        data_path: &Path,
        index_path: &Path,
        virtual_size: u64,
    ) -> Result<()> {
        create_initialized_upper_with_mode(
            data_path,
            Some(index_path),
            virtual_size,
            UpperMode::LogStructured,
        )
        .await
    }

    async fn build_service_with_io_engine(tmp: &TempDir, io_engine: u32) -> ImageService {
        let global_path = tmp.path().join("overlaybd.json");
        write_json(
            &global_path,
            &json!({
                "registryFsVersion": "v2",
                "ioEngine": io_engine,
                "cacheConfig": {
                    "cacheType": "file",
                    "cacheDir": tmp.path().join("cache"),
                    "cacheSizeGB": 1,
                    "refillSize": 262144,
                    "blockSize": 65536
                },
                "download": serde_json::to_value(DownloadConfig::default()).expect("download")
            }),
        );
        ImageService::from_config_path(global_path)
            .await
            .expect("service")
    }

    async fn build_service(tmp: &TempDir) -> ImageService {
        build_service_with_io_engine(tmp, 0).await
    }

    async fn build_service_with_p2p_address(tmp: &TempDir, p2p_address: &str) -> ImageService {
        let global_path = tmp.path().join("overlaybd.json");
        write_json(
            &global_path,
            &json!({
                "registryFsVersion": "v2",
                "ioEngine": 0,
                "cacheConfig": {
                    "cacheType": "file",
                    "cacheDir": tmp.path().join("cache"),
                    "cacheSizeGB": 1,
                    "refillSize": 262144,
                    "blockSize": 65536
                },
                "download": serde_json::to_value(DownloadConfig::default()).expect("download"),
                "p2pConfig": {
                    "enable": true,
                    "address": p2p_address
                }
            }),
        );
        ImageService::from_config_path(global_path)
            .await
            .expect("service")
    }

    #[derive(Clone, Debug)]
    struct P2pUuidLayerState {
        blob: Arc<Vec<u8>>,
        hits: Arc<AtomicUsize>,
        miss: bool,
    }

    async fn handle_p2p_uuid_request(
        State(state): State<P2pUuidLayerState>,
        request: Request,
    ) -> Response<Body> {
        let path = request.uri().path();
        if !path.starts_with("/p2p-uuid/") {
            return Response::builder()
                .status(HttpStatusCode::NOT_FOUND)
                .body(Body::empty())
                .expect("404 response");
        }
        state.hits.fetch_add(1, AtomicOrdering::Relaxed);
        if state.miss {
            return Response::builder()
                .status(HttpStatusCode::NOT_FOUND)
                .body(Body::empty())
                .expect("404 response");
        }
        let len = state.blob.len() as u64;
        let headers = request.headers().clone();
        if *request.method() == axum::http::Method::HEAD {
            return Response::builder()
                .status(HttpStatusCode::OK)
                .header(reqwest::header::CONTENT_LENGTH, len.to_string())
                .body(Body::empty())
                .expect("head response");
        }
        let Some((start, end)) = parse_request_range(&headers) else {
            // The real UUID facade requires Range, including for URL probes.
            return Response::builder()
                .status(HttpStatusCode::BAD_REQUEST)
                .body(Body::from("missing Range header"))
                .expect("missing range response");
        };
        let start = start.min(len.saturating_sub(1));
        let end = end.min(len.saturating_sub(1));
        let body = state.blob[start as usize..=end as usize].to_vec();
        Response::builder()
            .status(HttpStatusCode::PARTIAL_CONTENT)
            .header(CONTENT_RANGE_RAW, format!("bytes {start}-{end}/{len}"))
            .header(reqwest::header::CONTENT_LENGTH, body.len().to_string())
            .body(Body::from(body))
            .expect("206 response")
    }

    #[tokio::test]
    async fn test_image_file_open_local_lower_only() {
        let tmp = TempDir::new().expect("tempdir");
        let lower_path = tmp.path().join("lower.data");
        let lower_index = tmp.path().join("lower.index");
        let payload = vec![0x5a; 8192];
        create_sealed_lower(&lower_path, &lower_index, &payload)
            .await
            .expect("build sealed lower");

        let image_cfg = ImageConfig {
            lowers: vec![LayerConfig {
                file: lower_path.to_string_lossy().into_owned(),
                ..LayerConfig::default()
            }],
            download_override: Some(DownloadConfig::default()),
            ..Default::default()
        };

        let service = build_service(&tmp).await;
        let image = ImageFile::open(image_cfg, service, None)
            .await
            .expect("open image");
        let got = image.read_at(0, payload.len()).await.expect("read image");
        assert_eq!(got.as_ref(), payload.as_slice());
        assert!(image.is_read_only().await);
    }

    #[tokio::test]
    async fn test_image_file_stack_lower_and_existing_upper() {
        let tmp = TempDir::new().expect("tempdir");
        let lower_path = tmp.path().join("lower.data");
        let lower_index = tmp.path().join("lower.index");
        let lower_payload = vec![0x11; 4096];
        create_sealed_lower(&lower_path, &lower_index, &lower_payload)
            .await
            .expect("build sealed lower");

        let upper_data = tmp.path().join("upper.data");
        let upper_index = tmp.path().join("upper.index");
        create_initialized_upper(&upper_data, &upper_index, lower_payload.len() as u64)
            .await
            .expect("build initialized upper");
        let image_cfg = ImageConfig {
            lowers: vec![LayerConfig {
                file: lower_path.to_string_lossy().into_owned(),
                ..LayerConfig::default()
            }],
            upper: UpperConfig {
                index: upper_index.to_string_lossy().into_owned(),
                data: upper_data.to_string_lossy().into_owned(),
                ..Default::default()
            },
            download_override: Some(DownloadConfig::default()),
            ..Default::default()
        };

        let service = build_service(&tmp).await;
        let image = ImageFile::open(image_cfg, service, None)
            .await
            .expect("open image");

        let overlay = vec![0x22; 4096];
        image.write_at(0, &overlay).await.expect("write overlay");

        let got_overlay = image.read_at(0, overlay.len()).await.expect("read overlay");
        assert_eq!(got_overlay.as_ref(), overlay.as_slice());

        let hole = image.read_at(4096, 4096).await.expect("read hole");
        assert_eq!(hole.len(), 0);
        assert!(!image.is_read_only().await);
    }

    // Sparse LSMT files are rejected where the filesystem does not guarantee
    // that unwritten regions read back as holes; see
    // `sys::sparse_extents_are_reliable`. Lift this together with that gate.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn test_image_file_stack_lower_and_existing_sparse_upper() {
        let tmp = TempDir::new().expect("tempdir");
        let lower_path = tmp.path().join("lower.data");
        let lower_index = tmp.path().join("lower.index");
        let lower_payload = vec![0x11; 4096];
        create_sealed_lower(&lower_path, &lower_index, &lower_payload)
            .await
            .expect("build sealed lower");

        let upper_data = tmp.path().join("upper.data");
        let upper_index = tmp.path().join("upper.index");
        create_initialized_upper_with_mode(
            &upper_data,
            None,
            lower_payload.len() as u64,
            UpperMode::Sparse,
        )
        .await
        .expect("build initialized sparse upper");
        let image_cfg = ImageConfig {
            lowers: vec![LayerConfig {
                file: lower_path.to_string_lossy().into_owned(),
                ..LayerConfig::default()
            }],
            upper: UpperConfig {
                mode: Some(UpperMode::Sparse),
                data: upper_data.to_string_lossy().into_owned(),
                ..Default::default()
            },
            download_override: Some(DownloadConfig::default()),
            ..Default::default()
        };

        let service = build_service(&tmp).await;
        let read_only_cfg = image_cfg.clone();
        let image = ImageFile::open(image_cfg, service.clone(), None)
            .await
            .expect("open image");

        let overlay = vec![0x22; 4096];
        image.write_at(0, &overlay).await.expect("write overlay");

        let got_overlay = image.read_at(0, overlay.len()).await.expect("read overlay");
        assert_eq!(got_overlay.as_ref(), overlay.as_slice());

        let hole = image.read_at(4096, 4096).await.expect("read hole");
        assert_eq!(hole.len(), 0);
        assert!(
            !upper_index.exists(),
            "sparse upper should not create an index file"
        );
        assert!(!image.is_read_only().await);

        drop(image);
        let read_only = ImageFile::open_with_upper_access(read_only_cfg, service, None, true)
            .await
            .expect("open sparse upper read-only");
        assert!(read_only.is_read_only().await);
        assert_eq!(
            read_only
                .read_at(0, overlay.len())
                .await
                .expect("read overlay"),
            overlay
        );
        assert!(read_only.write_at(0, &[0x33; 4096]).await.is_err());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn test_read_only_sparse_upper_survives_external_seal_and_rename() {
        let tmp = TempDir::new().expect("tempdir");
        let upper_data = tmp.path().join("upper.data");
        create_initialized_upper_with_mode(&upper_data, None, 8192, UpperMode::Sparse)
            .await
            .expect("build initialized sparse upper");
        let image_cfg = ImageConfig {
            repo_blob_url: String::new(),
            lowers: Vec::new(),
            upper: UpperConfig {
                mode: Some(UpperMode::Sparse),
                index: String::new(),
                data: upper_data.to_string_lossy().into_owned(),
                target: String::new(),
                gzip_index: String::new(),
            },
            result_file: String::new(),
            download_override: Some(DownloadConfig::default()),
            acceleration_layer: false,
            record_trace_path: String::new(),
        };
        let service = build_service(&tmp).await;
        let image = ImageFile::open(image_cfg.clone(), service.clone(), None)
            .await
            .expect("open writable image");
        image
            .write_at(0, &[0x22; 4096])
            .await
            .expect("write source upper");
        image.sync().await.expect("sync source upper");
        drop(image);

        let read_only = ImageFile::open_with_upper_access(image_cfg, service.clone(), None, true)
            .await
            .expect("open read-only upper");

        let sealed_path = tmp.path().join("sealed.commit");
        let data_file: Arc<dyn VirtualFile> =
            Arc::new(LocalFile::open_rw(&upper_data, false).expect("reopen upper data"));
        let upper = open_file_rw(data_file.clone(), None)
            .await
            .expect("open upper for sealing");
        upper.close_seal().await.expect("seal upper");
        data_file.sync().await.expect("sync sealed upper");
        tokio::fs::rename(&upper_data, &sealed_path)
            .await
            .expect("move sealed upper");

        assert_eq!(
            read_only
                .read_at(0, 4096)
                .await
                .expect("read sealed inode through existing image"),
            vec![0x22; 4096]
        );
        assert!(read_only.write_at(0, &[0x33; 4096]).await.is_err());

        let next_upper = tmp.path().join("upper.data");
        prepare_runtime_upper(&next_upper, None, 8192, UpperMode::Sparse)
            .expect("create next sparse upper");
        let next_config = ImageConfig {
            repo_blob_url: String::new(),
            lowers: vec![LayerConfig {
                file: sealed_path.to_string_lossy().into_owned(),
                ..LayerConfig::default()
            }],
            upper: UpperConfig {
                mode: Some(UpperMode::Sparse),
                index: String::new(),
                data: next_upper.to_string_lossy().into_owned(),
                target: String::new(),
                gzip_index: String::new(),
            },
            result_file: String::new(),
            download_override: Some(DownloadConfig::default()),
            acceleration_layer: false,
            record_trace_path: String::new(),
        };
        let next = ImageFile::open(next_config, service, None)
            .await
            .expect("open next upper");
        next.write_at(0, &[0x44; 4096])
            .await
            .expect("write next upper");
        assert_eq!(
            next.read_at(0, 4096).await.expect("read next upper"),
            vec![0x44; 4096]
        );
    }

    // Sparse LSMT files are rejected where the filesystem does not guarantee
    // that unwritten regions read back as holes; see
    // `sys::sparse_extents_are_reliable`. Lift this together with that gate.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn test_image_file_sparse_discard_passthrough() {
        let tmp = TempDir::new().expect("tempdir");
        let upper_data = tmp.path().join("upper.data");
        let upper_index = tmp.path().join("upper.index");
        create_initialized_upper_with_mode(&upper_data, None, 8192, UpperMode::Sparse)
            .await
            .expect("build initialized sparse upper");
        let image_cfg = ImageConfig {
            upper: UpperConfig {
                mode: Some(UpperMode::Sparse),
                data: upper_data.to_string_lossy().into_owned(),
                ..Default::default()
            },
            download_override: Some(DownloadConfig::default()),
            ..Default::default()
        };

        let service = build_service(&tmp).await;
        let image = ImageFile::open(image_cfg.clone(), service.clone(), None)
            .await
            .expect("open sparse image");

        let overlay = vec![0x22; 4096];
        image.write_at(0, &overlay).await.expect("write overlay");
        <ImageFile as VirtualFile>::discard(&image, 0, overlay.len() as u64)
            .await
            .expect("discard sparse overlay");

        let got = image
            .read_at(0, overlay.len())
            .await
            .expect("read discarded region");
        assert!(got.iter().all(|&b| b == 0));

        drop(image);
        let reopened = ImageFile::open(image_cfg, service, None)
            .await
            .expect("reopen sparse image");
        let reopened_got = reopened
            .read_at(0, overlay.len())
            .await
            .expect("read discarded region after reopen");
        assert!(reopened_got.iter().all(|&b| b == 0));
        assert!(
            !upper_index.exists(),
            "image-level sparse discard should not materialize an index file",
        );
    }

    #[tokio::test]
    async fn test_data_stat_reports_mapped_and_upper_bytes() {
        let tmp = TempDir::new().expect("tempdir");
        let lower_path = tmp.path().join("lower.data");
        let lower_index = tmp.path().join("lower.index");
        create_sealed_lower(&lower_path, &lower_index, &[0x11; 8192])
            .await
            .expect("build sealed lower");
        let upper_data = tmp.path().join("upper.data");
        let upper_index = tmp.path().join("upper.index");
        create_initialized_upper(&upper_data, &upper_index, 8192)
            .await
            .expect("build initialized upper");
        let image_cfg = ImageConfig {
            lowers: vec![LayerConfig {
                file: lower_path.to_string_lossy().into_owned(),
                ..LayerConfig::default()
            }],
            upper: UpperConfig {
                index: upper_index.to_string_lossy().into_owned(),
                data: upper_data.to_string_lossy().into_owned(),
                ..Default::default()
            },
            download_override: Some(DownloadConfig::default()),
            ..Default::default()
        };

        let service = build_service(&tmp).await;
        let image = ImageFile::open(image_cfg, service, None)
            .await
            .expect("open image");
        // Overlay the first half of the lower: merged view must count it once.
        image
            .write_at(0, &[0x22; 4096])
            .await
            .expect("write overlay");

        let stat = image.data_stat().await.expect("data stat");
        assert_eq!(stat.valid_data_size, 8192);
        assert!(stat.total_data_size >= 4096);
    }

    #[tokio::test]
    async fn test_upper_stat_tracks_upper_writes_and_excludes_discards_and_lowers() {
        let tmp = TempDir::new().expect("tempdir");
        let lower_path = tmp.path().join("lower.data");
        let lower_index = tmp.path().join("lower.index");
        create_sealed_lower(&lower_path, &lower_index, &[0x11; 16384])
            .await
            .expect("build sealed lower");

        // Read-only image has no writable upper.
        let ro_cfg = ImageConfig {
            lowers: vec![LayerConfig {
                file: lower_path.to_string_lossy().into_owned(),
                ..LayerConfig::default()
            }],
            download_override: Some(DownloadConfig::default()),
            ..Default::default()
        };
        let service = build_service(&tmp).await;
        let ro_image = ImageFile::open(ro_cfg, service.clone(), None)
            .await
            .expect("open read-only image");
        assert_eq!(ro_image.upper_stat().await.expect("ro upper stat"), None);

        // Writable hybrid upper stacked over the 16 KiB lower.
        let upper_data = tmp.path().join("upper.data");
        let upper_index = tmp.path().join("upper.index");
        create_initialized_upper_with_mode(
            &upper_data,
            Some(&upper_index),
            16384,
            UpperMode::HybridLogStructured,
        )
        .await
        .expect("build hybrid upper");
        let rw_cfg = ImageConfig {
            lowers: vec![LayerConfig {
                file: lower_path.to_string_lossy().into_owned(),
                ..LayerConfig::default()
            }],
            upper: UpperConfig {
                mode: Some(UpperMode::HybridLogStructured),
                index: upper_index.to_string_lossy().into_owned(),
                data: upper_data.to_string_lossy().into_owned(),
                ..Default::default()
            },
            download_override: Some(DownloadConfig::default()),
            ..Default::default()
        };
        let image = ImageFile::open(rw_cfg, service, None)
            .await
            .expect("open rw image");

        // Before any write: upper is empty while merged data_stat includes the lower.
        assert_eq!(
            image.upper_stat().await.expect("initial upper stat"),
            Some(DataStat {
                total_data_size: 0,
                valid_data_size: 0,
            })
        );
        assert_eq!(
            image
                .data_stat()
                .await
                .expect("initial data stat")
                .valid_data_size,
            16384
        );

        // Overwrite 8 KiB of the lower: upper_stat counts only the 8 KiB upper write.
        image.write_at(0, &[0x22; 8192]).await.expect("write upper");
        assert_eq!(
            image.upper_stat().await.expect("after write upper stat"),
            Some(DataStat {
                total_data_size: 8192,
                valid_data_size: 8192,
            })
        );

        // Discard 4 KiB of the upper write: valid drops to 4 KiB while hybrid retains 8 KiB physical.
        image.discard(0, 4096).await.expect("discard upper range");
        assert_eq!(
            image.upper_stat().await.expect("after discard upper stat"),
            Some(DataStat {
                total_data_size: 8192,
                valid_data_size: 4096,
            })
        );

        // Discard 4 KiB of untouched lower: unbacked zero marker does not add to upper stats.
        image
            .discard(12288, 4096)
            .await
            .expect("discard lower range");
        assert_eq!(
            image
                .upper_stat()
                .await
                .expect("after lower discard upper stat"),
            Some(DataStat {
                total_data_size: 8192,
                valid_data_size: 4096,
            })
        );

        // Rewrite the discarded 4 KiB upper range: reuses physical space without growing total_data_size.
        image
            .write_at(0, &[0x33; 4096])
            .await
            .expect("rewrite discarded upper range");
        assert_eq!(
            image.upper_stat().await.expect("after rewrite upper stat"),
            Some(DataStat {
                total_data_size: 8192,
                valid_data_size: 8192,
            })
        );
    }

    #[tokio::test]
    async fn snapshot_compaction_bounds_layers_and_preserves_old_snapshots() -> Result<()> {
        for mode in [
            UpperMode::LogStructured,
            UpperMode::Sparse,
            UpperMode::HybridLogStructured,
        ] {
            let tmp = TempDir::new()?;
            let base = tmp.path().join("base.commit");
            create_sealed_lower(&base, &tmp.path().join("base.index"), &[0x11; 8192]).await?;
            let data = tmp.path().join("upper.data");
            let index = (mode != UpperMode::Sparse).then(|| tmp.path().join("upper.index"));
            create_initialized_upper_with_mode(&data, index.as_deref(), 8192, mode).await?;
            let mut config = ImageConfig {
                lowers: vec![LayerConfig {
                    file: base.display().to_string(),
                    ..Default::default()
                }],
                upper: UpperConfig {
                    data: data.display().to_string(),
                    index: index
                        .map(|path| path.display().to_string())
                        .unwrap_or_default(),
                    mode: Some(mode),
                    ..Default::default()
                },
                download_override: Some(DownloadConfig::default()),
                ..Default::default()
            };
            let service = build_service(&tmp).await;
            let mut image = ImageFile::open(config.clone(), service.clone(), None).await?;
            let mut saved = Vec::new();
            for capture in 1..=70 {
                let value = (capture % 251) as u8;
                image.write_at(4096, &[value; 4096]).await?;
                let output = tmp.path().join(capture.to_string()).join("snapshot.commit");
                let compact_from = (config.lowers.len() >= 32).then_some(1);
                (_, config) = image
                    .create_snapshot_and_restack(&output, compact_from, false)
                    .await?;
                assert!(config.lowers.len() <= 32);
                if capture == 1 || capture == 33 {
                    let mut snapshot = config.clone();
                    snapshot.upper = UpperConfig::default();
                    saved.push((snapshot, value));
                }
                image.flush_for_checkpoint().await?;
                drop(image);
                image = ImageFile::open(config.clone(), service.clone(), None).await?;
                assert_eq!(image.read_at(0, 4096).await?.as_ref(), &[0x11; 4096]);
                assert_eq!(image.read_at(4096, 4096).await?.as_ref(), &[value; 4096]);
            }
            drop(image);
            for (snapshot, value) in saved {
                let snapshot = ImageFile::open(snapshot, service.clone(), None).await?;
                assert_eq!(snapshot.read_at(4096, 4096).await?.as_ref(), &[value; 4096]);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn snapshot_layer_limit_requires_compaction_only_for_nonempty_upper() -> Result<()> {
        let tmp = TempDir::new()?;
        let base = tmp.path().join("base.commit");
        create_sealed_lower(&base, &tmp.path().join("base.index"), &[0x11; 8192]).await?;
        let data = tmp.path().join("upper.data");
        let index = tmp.path().join("upper.index");
        create_initialized_upper(&data, &index, 8192).await?;
        let config = ImageConfig {
            lowers: vec![
                LayerConfig {
                    file: base.display().to_string(),
                    ..Default::default()
                };
                MAX_STACK_LAYERS
            ],
            upper: UpperConfig {
                data: data.display().to_string(),
                index: index.display().to_string(),
                ..Default::default()
            },
            download_override: Some(DownloadConfig::default()),
            ..Default::default()
        };
        let service = build_service(&tmp).await;
        let image = ImageFile::open(config.clone(), service.clone(), None).await?;
        let path = tmp.path().join("snapshot.commit");
        assert!(image
            .create_snapshot_and_restack(&path, None, false)
            .await?
            .0
            .is_none());
        assert_eq!(image.state.read().await.config.lowers, config.lowers);
        assert!(!path.exists());
        image.write_at(0, &[0x33; 4096]).await?;
        let error = image
            .create_snapshot_and_restack(&path, None, false)
            .await
            .unwrap_err();
        assert!(format!("{error:#}").contains("layer limit"));
        assert!(!error.is::<RestackSnapshotTerminalFailure>());
        assert!(!path.exists());
        image.write_at(4096, &[0x22; 4096]).await?;
        image.flush_for_checkpoint().await?;
        drop(image);
        let image = ImageFile::open(config, service, None).await?;
        assert_eq!(image.read_at(4096, 4096).await?.as_ref(), &[0x22; 4096]);
        let result = image
            .create_snapshot_and_restack(&path, Some(0), true)
            .await?
            .0
            .unwrap();
        assert_eq!(
            result.compacted_lowers.as_ref().unwrap().0,
            0..MAX_STACK_LAYERS
        );
        assert!(result.compacted_lowers.unwrap().1.descriptor.is_some());
        assert_eq!(image.state.read().await.config.lowers.len(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn snapshot_compaction_failure_keeps_the_upper_writable_and_retryable() -> Result<()> {
        let tmp = TempDir::new()?;
        let base = tmp.path().join("base.commit");
        create_sealed_lower(&base, &tmp.path().join("base.index"), &[0x11; 8192]).await?;
        let data = tmp.path().join("upper.data");
        let index = tmp.path().join("upper.index");
        create_initialized_upper(&data, &index, 8192).await?;
        let config = ImageConfig {
            lowers: vec![
                LayerConfig {
                    file: base.display().to_string(),
                    ..Default::default()
                };
                3
            ],
            upper: UpperConfig {
                data: data.display().to_string(),
                index: index.display().to_string(),
                ..Default::default()
            },
            download_override: Some(DownloadConfig::default()),
            ..Default::default()
        };
        let service = build_service(&tmp).await;
        let image = ImageFile::open(config, service, None).await?;
        image.discard(4096, 4096).await?;
        let path = tmp.path().join("snapshot.commit");
        let blocked = tmp.path().join("managed-base.commit");
        std::fs::create_dir(&blocked)?;
        let error = image
            .create_snapshot_and_restack(&path, Some(1), false)
            .await
            .unwrap_err();
        assert!(!error.is::<RestackSnapshotTerminalFailure>());
        assert!(!path.exists());
        assert!(!std::fs::read_dir(tmp.path())?.any(|entry| entry
            .unwrap()
            .path()
            .extension()
            .is_some_and(|ext| ext == "tmp")));
        image.write_at(4096, &[0x22; 4096]).await?;
        assert_eq!(image.read_at(4096, 4096).await?.as_ref(), &[0x22; 4096]);
        std::fs::remove_dir(&blocked)?;
        let result = image
            .create_snapshot_and_restack(&path, Some(1), false)
            .await?
            .0
            .unwrap();
        assert_eq!(result.compacted_lowers.as_ref().unwrap().0, 1..3);
        assert_eq!(image.state.read().await.config.lowers.len(), 3);
        assert_eq!(image.read_at(0, 4096).await?.as_ref(), &[0x11; 4096]);
        assert_eq!(image.read_at(4096, 4096).await?.as_ref(), &[0x22; 4096]);
        Ok(())
    }

    #[tokio::test]
    async fn test_upper_restorable_write_bytes_tracks_appends() {
        let tmp = TempDir::new().expect("tempdir");
        let lower_path = tmp.path().join("lower.data");
        let lower_index = tmp.path().join("lower.index");
        create_sealed_lower(&lower_path, &lower_index, &vec![0x11; 8192])
            .await
            .expect("build sealed lower");
        let upper_data = tmp.path().join("upper.data");
        let upper_index = tmp.path().join("upper.index");
        create_initialized_upper(&upper_data, &upper_index, 8192)
            .await
            .expect("build initialized upper");
        let image_cfg = ImageConfig {
            repo_blob_url: String::new(),
            lowers: vec![LayerConfig {
                file: lower_path.to_string_lossy().into_owned(),
                ..LayerConfig::default()
            }],
            upper: UpperConfig {
                mode: None,
                index: upper_index.to_string_lossy().into_owned(),
                data: upper_data.to_string_lossy().into_owned(),
                target: String::new(),
                gzip_index: String::new(),
            },
            result_file: String::new(),
            download_override: Some(DownloadConfig::default()),
            acceleration_layer: false,
            record_trace_path: String::new(),
        };

        let service = build_service(&tmp).await;
        let image = ImageFile::open(image_cfg, service, None)
            .await
            .expect("open image");
        // A fresh log-structured upper has appended nothing.
        assert_eq!(
            image.upper_restorable_write_bytes().await.expect("fresh"),
            Some(0)
        );
        image
            .write_at(0, &vec![0x22; 4096])
            .await
            .expect("write overlay");
        assert_eq!(
            image
                .upper_restorable_write_bytes()
                .await
                .expect("after write"),
            Some(4096)
        );
        // The log-structured upper appends every write, so a second write to
        // the same offset grows the recorded budget as well.
        image
            .write_at(0, &vec![0x33; 4096])
            .await
            .expect("rewrite overlay");
        assert_eq!(
            image
                .upper_restorable_write_bytes()
                .await
                .expect("after rewrite"),
            Some(8192)
        );
    }

    #[tokio::test]
    async fn test_upper_generation_rejects_header_without_uuid() {
        use std::io::{Seek, SeekFrom, Write as _};

        let tmp = TempDir::new().expect("tempdir");
        let lower_path = tmp.path().join("lower.data");
        let lower_index = tmp.path().join("lower.index");
        create_sealed_lower(&lower_path, &lower_index, &vec![0x11; 8192])
            .await
            .expect("build sealed lower");
        let upper_data = tmp.path().join("upper.data");
        let upper_index = tmp.path().join("upper.index");
        create_initialized_upper(&upper_data, &upper_index, 8192)
            .await
            .expect("build initialized upper");
        // Zero the header's UUID field. The header stays valid (magic and
        // type are untouched), so open succeeds with the nil sentinel, which
        // must not be accepted as a generation.
        let uuid_offset = std::mem::offset_of!(crate::lsmt::format::HeaderTrailer, uuid);
        let mut upper_file = std::fs::OpenOptions::new()
            .write(true)
            .open(&upper_data)
            .expect("open upper data");
        upper_file
            .seek(SeekFrom::Start(uuid_offset as u64))
            .expect("seek to upper header uuid");
        upper_file
            .write_all(&[0u8; 37])
            .expect("zero upper header uuid");
        upper_file.sync_all().expect("sync upper data");
        drop(upper_file);

        let image_cfg = ImageConfig {
            repo_blob_url: String::new(),
            lowers: vec![LayerConfig {
                file: lower_path.to_string_lossy().into_owned(),
                ..LayerConfig::default()
            }],
            upper: UpperConfig {
                mode: None,
                index: upper_index.to_string_lossy().into_owned(),
                data: upper_data.to_string_lossy().into_owned(),
                target: String::new(),
                gzip_index: String::new(),
            },
            result_file: String::new(),
            download_override: Some(DownloadConfig::default()),
            acceleration_layer: false,
            record_trace_path: String::new(),
        };

        let service = build_service(&tmp).await;
        let image = ImageFile::open(image_cfg, service, None)
            .await
            .expect("open image");
        let err = image
            .upper_generation()
            .await
            .expect_err("an upper without a header UUID must not yield a generation");
        assert!(
            format!("{err:#}").contains("no valid UUID"),
            "unexpected error: {err:#}"
        );
        // Only generation-tagged accounting is refused; the file itself still
        // records the budget.
        assert_eq!(
            image.upper_restorable_write_bytes().await.expect("budget"),
            Some(0)
        );
    }

    /// [`VirtualFile`] wrapper whose `size()` parks on demand, proving that a
    /// caller does not hold its own lock across the size I/O.
    struct ParkedSizeFile {
        inner: Arc<dyn VirtualFile>,
        park_size: std::sync::atomic::AtomicBool,
        entered: tokio::sync::Notify,
        release: tokio::sync::Semaphore,
    }

    #[async_trait]
    impl VirtualFile for ParkedSizeFile {
        async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
            self.inner.read_at(offset, len).await
        }

        async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
            self.inner.write_at(offset, data).await
        }

        async fn size(&self) -> Result<u64> {
            if self.park_size.load(std::sync::atomic::Ordering::Acquire) {
                self.entered.notify_one();
                self.release
                    .acquire()
                    .await
                    .expect("release permit")
                    .forget();
            }
            self.inner.size().await
        }

        async fn truncate(&self, size: u64) -> Result<()> {
            self.inner.truncate(size).await
        }

        async fn sync(&self) -> Result<()> {
            self.inner.sync().await
        }

        async fn seek_data(&self, offset: u64) -> Result<Option<u64>> {
            self.inner.seek_data(offset).await
        }

        async fn seek_hole(&self, offset: u64) -> Result<Option<u64>> {
            self.inner.seek_hole(offset).await
        }
    }

    #[tokio::test]
    async fn test_upper_restorable_write_bytes_releases_state_lock_across_size_io() {
        let tmp = TempDir::new().expect("tempdir");
        let upper_data = tmp.path().join("upper.data");
        let upper_index = tmp.path().join("upper.index");
        create_initialized_upper(&upper_data, &upper_index, 8192)
            .await
            .expect("build initialized upper");

        let parked = Arc::new(ParkedSizeFile {
            inner: Arc::new(LocalFile::open_rw(&upper_data, false).expect("open upper data")),
            park_size: std::sync::atomic::AtomicBool::new(false),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(0),
        });
        let lsmt = open_file_rw(
            Arc::clone(&parked) as Arc<dyn VirtualFile>,
            Some(
                Arc::new(LocalFile::open_rw(&upper_index, false).expect("open upper index"))
                    as Arc<dyn VirtualFile>,
            ),
        )
        .await
        .expect("open writable LSMT file");
        let image_cfg = ImageConfig {
            repo_blob_url: String::new(),
            lowers: Vec::new(),
            upper: UpperConfig {
                mode: None,
                index: upper_index.to_string_lossy().into_owned(),
                data: upper_data.to_string_lossy().into_owned(),
                target: String::new(),
                gzip_index: String::new(),
            },
            result_file: String::new(),
            download_override: Some(DownloadConfig::default()),
            acceleration_layer: false,
            record_trace_path: String::new(),
        };
        let image = ImageFile {
            state: RwLock::new(LiveImageState {
                config: image_cfg,
                base: ImageFileBase::Upper {
                    file: lsmt,
                    read_only_upper: false,
                },
                lower_virtual_size: None,
                premerged_index_cache_dir: PathBuf::new(),
                premerged_index_cache_policy: PremergedIndexCachePolicy::disabled(),
            }),
            size_bytes: AtomicU64::new(8192),
            num_lbas: AtomicU64::new(8192 / DEFAULT_BLOCK_SIZE as u64),
            block_size: DEFAULT_BLOCK_SIZE,
            prefetcher: None,
            upper_direct_io: false,
        };

        parked
            .park_size
            .store(true, std::sync::atomic::Ordering::Release);
        let call = image.upper_restorable_write_bytes();
        tokio::pin!(call);
        tokio::select! {
            _ = parked.entered.notified() => {}
            result = &mut call => panic!("returned before the size I/O could park: {result:?}"),
        }
        // While the size I/O is pending, state-mutating operations (restack,
        // reopen) must be able to take the write lock.
        let write_guard = tokio::time::timeout(Duration::from_millis(500), image.state.write())
            .await
            .expect("the state lock must be free while the size I/O is pending");
        drop(write_guard);
        parked
            .park_size
            .store(false, std::sync::atomic::Ordering::Release);
        parked.release.add_permits(1);
        assert_eq!(call.await.expect("budget"), Some(0));
    }

    #[tokio::test]
    async fn test_create_snapshot_and_restack_keeps_image_writable() {
        let tmp = TempDir::new().expect("tempdir");
        let lower_path = tmp.path().join("lower.data");
        let lower_index = tmp.path().join("lower.index");
        let lower_payload = vec![0x11; 8192];
        create_sealed_lower(&lower_path, &lower_index, &lower_payload)
            .await
            .expect("build sealed lower");

        let upper_data = tmp.path().join("upper.data");
        let upper_index = tmp.path().join("upper.index");
        create_initialized_upper(&upper_data, &upper_index, 8192)
            .await
            .expect("build initialized upper");
        let image_cfg = ImageConfig {
            lowers: vec![LayerConfig {
                file: lower_path.to_string_lossy().into_owned(),
                ..LayerConfig::default()
            }],
            upper: UpperConfig {
                index: upper_index.to_string_lossy().into_owned(),
                data: upper_data.to_string_lossy().into_owned(),
                ..Default::default()
            },
            download_override: Some(DownloadConfig::default()),
            ..Default::default()
        };

        let service = build_service(&tmp).await;
        let image = ImageFile::open(image_cfg, service.clone(), None)
            .await
            .expect("open image");

        image.truncate(16384).await.expect("grow image");
        let resized = tmp.path().join("resized.commit");
        image
            .create_snapshot_and_restack(&resized, None, false)
            .await
            .expect("capture empty upper with a resize");
        assert_eq!(read_overlaybd_layer_virtual_size(&resized).unwrap(), 16384);

        let first_overlay = vec![0; 4096];
        image
            .write_at(0, &first_overlay)
            .await
            .expect("write first overlay");
        image.sync().await.expect("sync first overlay");

        let snapshot_path = tmp.path().join("snapshot.commit");
        let restack = image
            .create_snapshot_and_restack(&snapshot_path, None, false)
            .await
            .expect("restack snapshot")
            .0
            .expect("sealed upper");
        let snapshot_bytes = tokio::fs::read(&snapshot_path)
            .await
            .expect("read snapshot commit");
        assert_eq!(
            restack.sealed_upper.descriptor,
            Some(LayerDescriptor {
                digest: digest_of(&snapshot_bytes),
                size: snapshot_bytes.len() as u64,
            })
        );

        let got_after_snapshot = image.read_at(0, 8192).await.expect("read after snapshot");
        assert_eq!(&got_after_snapshot[..4096], first_overlay.as_slice());
        assert_eq!(&got_after_snapshot[4096..8192], &lower_payload[4096..8192]);

        let second_overlay = vec![0x33; 4096];
        image
            .write_at(4096, &second_overlay)
            .await
            .expect("write second overlay");
        image.sync().await.expect("sync second overlay");

        let got_full = image.read_at(0, 8192).await.expect("read full image");
        assert_eq!(&got_full[..4096], first_overlay.as_slice());
        assert_eq!(&got_full[4096..8192], second_overlay.as_slice());

        let snapshot_file: Arc<dyn VirtualFile> =
            Arc::new(LocalFile::open_ro(&snapshot_path).expect("open snapshot file"));
        let snapshot = LSMTReadOnlyFile::open(snapshot_file)
            .await
            .expect("open snapshot lower");
        let got_snapshot = snapshot.read_at(0, 4096).await.expect("read snapshot");
        assert_eq!(got_snapshot.as_ref(), first_overlay.as_slice());
    }

    // Sparse LSMT files are rejected where the filesystem does not guarantee
    // that unwritten regions read back as holes; see
    // `sys::sparse_extents_are_reliable`. Lift this together with that gate.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn test_create_snapshot_and_restack_keeps_sparse_image_writable() {
        let tmp = TempDir::new().expect("tempdir");
        let lower_path = tmp.path().join("lower.data");
        let lower_index = tmp.path().join("lower.index");
        let lower_payload = vec![0x11; 8192];
        create_sealed_lower(&lower_path, &lower_index, &lower_payload)
            .await
            .expect("build sealed lower");

        let upper_data = tmp.path().join("upper.data");
        let upper_index = tmp.path().join("upper.index");
        create_initialized_upper_with_mode(&upper_data, None, 8192, UpperMode::Sparse)
            .await
            .expect("build initialized sparse upper");
        let image_cfg = ImageConfig {
            lowers: vec![LayerConfig {
                file: lower_path.to_string_lossy().into_owned(),
                ..LayerConfig::default()
            }],
            upper: UpperConfig {
                mode: Some(UpperMode::Sparse),
                data: upper_data.to_string_lossy().into_owned(),
                ..Default::default()
            },
            download_override: Some(DownloadConfig::default()),
            ..Default::default()
        };

        let service = build_service(&tmp).await;
        let image = ImageFile::open(image_cfg, service.clone(), None)
            .await
            .expect("open image");

        let first_overlay = vec![0x22; 4096];
        image
            .write_at(0, &first_overlay)
            .await
            .expect("write first overlay");
        image.sync().await.expect("sync first overlay");

        let snapshot_path = tmp.path().join("snapshot.commit");
        let restack = image
            .create_snapshot_and_restack(&snapshot_path, None, false)
            .await
            .expect("restack sparse snapshot")
            .0
            .expect("sealed upper");
        assert_eq!(restack.sealed_upper.descriptor, None);

        let got_after_snapshot = image.read_at(0, 8192).await.expect("read after snapshot");
        assert_eq!(&got_after_snapshot[..4096], first_overlay.as_slice());
        assert_eq!(&got_after_snapshot[4096..8192], &lower_payload[4096..8192]);

        let second_overlay = vec![0x33; 4096];
        image
            .write_at(4096, &second_overlay)
            .await
            .expect("write second overlay");
        image.sync().await.expect("sync second overlay");

        let got_full = image.read_at(0, 8192).await.expect("read full image");
        assert_eq!(&got_full[..4096], first_overlay.as_slice());
        assert_eq!(&got_full[4096..8192], second_overlay.as_slice());
        assert!(
            !upper_index.exists(),
            "restacked sparse upper should not materialize an index file",
        );

        let snapshot_file: Arc<dyn VirtualFile> =
            Arc::new(LocalFile::open_ro(&snapshot_path).expect("open snapshot file"));
        let snapshot = LSMTReadOnlyFile::open(snapshot_file)
            .await
            .expect("open snapshot lower");
        let got_snapshot = snapshot.read_at(0, 4096).await.expect("read snapshot");
        assert_eq!(got_snapshot.as_ref(), first_overlay.as_slice());
    }

    #[tokio::test]
    async fn test_create_snapshot_and_restack_keeps_hybrid_image_writable() {
        let tmp = TempDir::new().expect("tempdir");
        let lower_path = tmp.path().join("lower.data");
        let lower_index = tmp.path().join("lower.index");
        let lower_payload = vec![0x11; 8192];
        create_sealed_lower(&lower_path, &lower_index, &lower_payload)
            .await
            .expect("build sealed lower");

        let upper_data = tmp.path().join("upper.data");
        let upper_index = tmp.path().join("upper.index");
        create_initialized_upper_with_mode(
            &upper_data,
            Some(&upper_index),
            8192,
            UpperMode::HybridLogStructured,
        )
        .await
        .expect("build initialized hybrid upper");
        let image_cfg = ImageConfig {
            lowers: vec![LayerConfig {
                file: lower_path.to_string_lossy().into_owned(),
                ..LayerConfig::default()
            }],
            upper: UpperConfig {
                mode: Some(UpperMode::HybridLogStructured),
                index: upper_index.to_string_lossy().into_owned(),
                data: upper_data.to_string_lossy().into_owned(),
                ..Default::default()
            },
            download_override: Some(DownloadConfig::default()),
            ..Default::default()
        };

        let service = build_service(&tmp).await;
        let image = ImageFile::open(image_cfg, service.clone(), None)
            .await
            .expect("open image");

        let first_overlay = vec![0x22; 4096];
        image
            .write_at(0, &first_overlay)
            .await
            .expect("write first overlay");
        image
            .write_at(0, &[0x23; 4096])
            .await
            .expect("force hybrid in-place overwrite");
        image.sync().await.expect("sync first overlay");

        let snapshot_path = tmp.path().join("snapshot.commit");
        let restack = image
            .create_snapshot_and_restack(&snapshot_path, None, false)
            .await
            .expect("restack hybrid snapshot")
            .0
            .expect("sealed upper");
        assert_eq!(restack.sealed_upper.descriptor, None);

        let got_after_snapshot = image.read_at(0, 8192).await.expect("read after snapshot");
        assert_eq!(&got_after_snapshot[..4096], &[0x23; 4096]);
        assert_eq!(&got_after_snapshot[4096..8192], &lower_payload[4096..8192]);

        let second_overlay = vec![0x33; 4096];
        image
            .write_at(4096, &second_overlay)
            .await
            .expect("write second overlay");
        image
            .write_at(4096, &[0x34; 4096])
            .await
            .expect("force restacked hybrid in-place overwrite");
        image.sync().await.expect("sync second overlay");

        let got_full = image.read_at(0, 8192).await.expect("read full image");
        assert_eq!(&got_full[..4096], &[0x23; 4096]);
        assert_eq!(&got_full[4096..8192], &[0x34; 4096]);
        assert!(
            upper_index.exists(),
            "restacked hybrid upper should keep an index file",
        );

        let snapshot_file: Arc<dyn VirtualFile> =
            Arc::new(LocalFile::open_ro(&snapshot_path).expect("open snapshot file"));
        let snapshot = LSMTReadOnlyFile::open(snapshot_file)
            .await
            .expect("open snapshot lower");
        let got_snapshot = snapshot.read_at(0, 4096).await.expect("read snapshot");
        assert_eq!(got_snapshot.as_ref(), &[0x23; 4096]);
    }

    #[tokio::test]
    async fn test_create_snapshot_and_restack_rename_failure_is_terminal() {
        let tmp = TempDir::new().expect("tempdir");
        let lower_path = tmp.path().join("lower.data");
        let lower_index = tmp.path().join("lower.index");
        let lower_payload = vec![0x11; 4096];
        create_sealed_lower(&lower_path, &lower_index, &lower_payload)
            .await
            .expect("build sealed lower");

        let upper_data = tmp.path().join("upper.data");
        let upper_index = tmp.path().join("upper.index");
        create_initialized_upper(&upper_data, &upper_index, 4096)
            .await
            .expect("build initialized upper");
        let image_cfg = ImageConfig {
            lowers: vec![LayerConfig {
                file: lower_path.to_string_lossy().into_owned(),
                ..LayerConfig::default()
            }],
            upper: UpperConfig {
                index: upper_index.to_string_lossy().into_owned(),
                data: upper_data.to_string_lossy().into_owned(),
                ..Default::default()
            },
            download_override: Some(DownloadConfig::default()),
            ..Default::default()
        };

        let service = build_service(&tmp).await;
        let image = ImageFile::open(image_cfg, service, None)
            .await
            .expect("open image");
        image
            .write_at(0, &[0x44; 4096])
            .await
            .expect("write overlay");
        image.sync().await.expect("sync overlay");

        let snapshot_path = tmp.path().join("snapshot.commit");
        std::fs::create_dir(&snapshot_path).expect("create conflicting directory");
        let err = image
            .create_snapshot_and_restack(&snapshot_path, None, false)
            .await
            .expect_err("rename conflict should fail");
        assert!(
            err.downcast_ref::<RestackSnapshotTerminalFailure>()
                .is_some(),
            "expected terminal restack failure, got: {err:#}"
        );

        let write_err = image
            .write_at(0, &[0x55; 4096])
            .await
            .expect_err("sealed runtime should reject further writes");
        assert!(
            write_err.to_string().contains("File is sealed"),
            "expected sealed write failure, got: {write_err:#}"
        );
    }

    /// A lower whose handle fails like a FUSE file after its mount is replaced:
    /// every access returns ENOTCONN while `severed` is set.
    struct SeverableFile {
        inner: LocalFile,
        severed: std::sync::atomic::AtomicBool,
    }

    impl SeverableFile {
        fn check(&self) -> Result<()> {
            if self.severed.load(AtomicOrdering::SeqCst) {
                return Err(std::io::Error::from(ErrorKind::NotConnected).into());
            }
            Ok(())
        }
    }

    #[async_trait]
    impl VirtualFile for SeverableFile {
        async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
            self.check()?;
            self.inner.read_at(offset, len).await
        }

        async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
            self.check()?;
            self.inner.write_at(offset, data).await
        }

        async fn size(&self) -> Result<u64> {
            self.check()?;
            self.inner.size().await
        }

        async fn sync(&self) -> Result<()> {
            self.check()?;
            self.inner.sync().await
        }
    }

    #[tokio::test]
    async fn test_create_snapshot_and_restack_does_not_read_lowers() {
        let tmp = TempDir::new().expect("tempdir");
        let lower_path = tmp.path().join("lower.data");
        let lower_index = tmp.path().join("lower.index");
        create_sealed_lower(&lower_path, &lower_index, &[0x11; 12288])
            .await
            .expect("build sealed lower");

        let upper_data = tmp.path().join("upper.data");
        let upper_index = tmp.path().join("upper.index");
        create_initialized_upper(&upper_data, &upper_index, 12288)
            .await
            .expect("build initialized upper");
        let image_cfg = ImageConfig {
            repo_blob_url: String::new(),
            lowers: vec![LayerConfig {
                file: lower_path.to_string_lossy().into_owned(),
                ..LayerConfig::default()
            }],
            upper: UpperConfig {
                mode: None,
                index: upper_index.to_string_lossy().into_owned(),
                data: upper_data.to_string_lossy().into_owned(),
                target: String::new(),
                gzip_index: String::new(),
            },
            result_file: String::new(),
            download_override: Some(DownloadConfig::default()),
            acceleration_layer: false,
            record_trace_path: String::new(),
        };
        let image = ImageFile::open(image_cfg, build_service(&tmp).await, None)
            .await
            .expect("open image");

        let lower = Arc::new(SeverableFile {
            inner: LocalFile::open_ro(&lower_path).expect("open lower"),
            severed: std::sync::atomic::AtomicBool::new(false),
        });
        {
            let mut state = image.state.write().await;
            let data: Arc<dyn VirtualFile> =
                Arc::new(LocalFile::open_rw(&upper_data, false).expect("open upper data"));
            let index: Arc<dyn VirtualFile> =
                Arc::new(LocalFile::open_rw(&upper_index, false).expect("open upper index"));
            let upper = open_file_rw(data, Some(index)).await.expect("open upper");
            let lowers = open_files_ro(&[lower.clone() as Arc<dyn VirtualFile>])
                .await
                .expect("open lower stack");
            state.base = ImageFileBase::Upper {
                file: stack_files(&upper, &lowers, false)
                    .await
                    .expect("stack severable lower"),
                read_only_upper: false,
            };
        }
        image
            .write_at(0, &[0x22; 4096])
            .await
            .expect("write first overlay");
        image.sync().await.expect("sync first overlay");

        lower.severed.store(true, AtomicOrdering::SeqCst);
        let snapshot_path = tmp.path().join("snapshot.commit");
        image
            .create_snapshot_and_restack(&snapshot_path, None, false)
            .await
            .expect("restack without reading the lower");
        image
            .write_at(4096, &[0x33; 4096])
            .await
            .expect("write to the fresh upper");
        image.sync().await.expect("sync second overlay");

        lower.severed.store(false, AtomicOrdering::SeqCst);
        let restacked_index = {
            let state = image.state.read().await;
            let current = state.base.writable().expect("restacked image is writable");
            let index = current.index();
            let lower_index = index.read().await.lower.clone();
            lower_index.expect("restacked lower index")
        };
        let snapshot_file: Arc<dyn VirtualFile> =
            Arc::new(LocalFile::open_ro(&snapshot_path).expect("open snapshot file"));
        let reopened = open_files_ro(&[lower.clone() as Arc<dyn VirtualFile>, snapshot_file])
            .await
            .expect("open the restacked layers from their files");
        assert_eq!(
            restacked_index.mappings(),
            reopened.index_view().expect("merged index").mappings(),
            "the restacked index must match merging the layers again"
        );

        let got = image.read_at(0, 12288).await.expect("read restacked image");
        assert_eq!(&got[..4096], &[0x22; 4096], "sealed layer");
        assert_eq!(&got[4096..8192], &[0x33; 4096], "fresh upper");
        assert_eq!(&got[8192..], &[0x11; 4096], "original lower");
    }

    async fn assert_restack_rejected_before_seal(lower_count: usize, with_lower_index: bool) {
        let tmp = TempDir::new().expect("tempdir");
        let lower_path = tmp.path().join("lower.data");
        let lower_index = tmp.path().join("lower.index");
        create_sealed_lower(&lower_path, &lower_index, &[0x11; 4096])
            .await
            .expect("build sealed lower");
        let upper_data = tmp.path().join("upper.data");
        let upper_index = tmp.path().join("upper.index");
        create_initialized_upper(&upper_data, &upper_index, 4096)
            .await
            .expect("build initialized upper");
        let image_cfg = ImageConfig {
            repo_blob_url: String::new(),
            lowers: vec![
                LayerConfig {
                    file: lower_path.to_string_lossy().into_owned(),
                    ..LayerConfig::default()
                };
                lower_count
            ],
            upper: UpperConfig {
                mode: None,
                index: upper_index.to_string_lossy().into_owned(),
                data: upper_data.to_string_lossy().into_owned(),
                target: String::new(),
                gzip_index: String::new(),
            },
            result_file: String::new(),
            download_override: Some(DownloadConfig::default()),
            acceleration_layer: false,
            record_trace_path: String::new(),
        };
        let image = ImageFile::open(image_cfg, build_service(&tmp).await, None)
            .await
            .expect("open image");
        {
            let mut state = image.state.write().await;
            let lower: Arc<dyn VirtualFile> =
                Arc::new(LocalFile::open_ro(&lower_path).expect("open lower"));
            let merged = open_file_ro(lower.clone())
                .await
                .expect("open lower stack")
                .index_view();
            let data: Arc<dyn VirtualFile> =
                Arc::new(LocalFile::open_rw(&upper_data, false).expect("open upper data"));
            let index: Arc<dyn VirtualFile> =
                Arc::new(LocalFile::open_rw(&upper_index, false).expect("open upper index"));
            state.base = ImageFileBase::Upper {
                file: LSMTFile::open(
                    data,
                    Some(index),
                    merged.filter(|_| with_lower_index),
                    vec![lower; lower_count],
                )
                .await
                .expect("open writable stack"),
                read_only_upper: false,
            };
        }

        image.write_at(0, &[0x33; 4096]).await.expect("dirty upper");
        let snapshot_path = tmp.path().join("snapshot.commit");
        let err = image
            .create_snapshot_and_restack(&snapshot_path, None, false)
            .await
            .expect_err("the restack should be rejected");
        assert!(
            err.downcast_ref::<RestackSnapshotTerminalFailure>()
                .is_none(),
            "a restack rejected before the seal must not be terminal, got: {err:#}"
        );
        assert!(!snapshot_path.exists(), "the upper must stay in place");
        image
            .write_at(0, &[0x22; 4096])
            .await
            .expect("the upper stays writable");
    }

    #[tokio::test]
    async fn test_create_snapshot_and_restack_rejects_a_full_stack_before_sealing() {
        assert_restack_rejected_before_seal(MAX_STACK_LAYERS, true).await;
    }

    #[tokio::test]
    async fn test_create_snapshot_and_restack_rejects_lowers_without_an_index() {
        assert_restack_rejected_before_seal(1, false).await;
    }

    /// An image with a hybrid upper and nothing under it, so a layer sealed out of it
    /// has to own everything that reads back.
    async fn hybrid_image_without_lowers(tmp: &TempDir, virtual_size: u64) -> (ImageFile, PathBuf) {
        let upper_data = tmp.path().join("upper.data");
        let upper_index = tmp.path().join("upper.index");
        create_initialized_upper_with_mode(
            &upper_data,
            Some(&upper_index),
            virtual_size,
            UpperMode::HybridLogStructured,
        )
        .await
        .expect("build initialized hybrid upper");

        let image_cfg = ImageConfig {
            repo_blob_url: String::new(),
            lowers: Vec::new(),
            upper: UpperConfig {
                mode: Some(UpperMode::HybridLogStructured),
                index: upper_index.to_string_lossy().into_owned(),
                data: upper_data.to_string_lossy().into_owned(),
                target: String::new(),
                gzip_index: String::new(),
            },
            result_file: String::new(),
            download_override: Some(DownloadConfig::default()),
            acceleration_layer: false,
            record_trace_path: String::new(),
        };

        let image = ImageFile::open(image_cfg, build_service(tmp).await, None)
            .await
            .expect("open image");
        (image, upper_data)
    }

    struct PausedWriteFile {
        inner: LocalFile,
        entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
        pause_next: std::sync::atomic::AtomicBool,
    }

    #[async_trait]
    impl VirtualFile for PausedWriteFile {
        async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
            self.inner.read_at(offset, len).await
        }

        async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
            if self.pause_next.swap(false, AtomicOrdering::SeqCst) {
                self.entered.notify_one();
                self.release.notified().await;
            }
            self.inner.write_at(offset, data).await
        }

        async fn size(&self) -> Result<u64> {
            self.inner.size().await
        }

        async fn sync(&self) -> Result<()> {
            self.inner.sync().await
        }
    }

    #[tokio::test]
    async fn test_write_at_completes_with_restack_waiting_for_state_lock() {
        let tmp = TempDir::new().expect("tempdir");
        let (image, upper_data) = hybrid_image_without_lowers(&tmp, 1 << 20).await;
        let data = Arc::new(PausedWriteFile {
            inner: LocalFile::open_rw(&upper_data, false).expect("open upper data"),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            pause_next: std::sync::atomic::AtomicBool::new(false),
        });
        {
            let mut state = image.state.write().await;
            let index: Arc<dyn VirtualFile> = Arc::new(
                LocalFile::open_rw(&state.config.upper.index, false).expect("open upper index"),
            );
            state.base = ImageFileBase::Upper {
                file: open_file_rw(data.clone(), Some(index))
                    .await
                    .expect("reopen upper with paused writes"),
                read_only_upper: false,
            };
        }
        data.pause_next.store(true, AtomicOrdering::SeqCst);

        let payload = [0xAB; 4096];
        let write = image.write_at(0, &payload);
        tokio::pin!(write);
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                result = &mut write => panic!("write completed before the gate: {result:?}"),
                _ = data.entered.notified() => {}
            }
        })
        .await
        .expect("write must reach the bottom file while holding the state read lock");

        let output = tmp.path().join("snapshot.commit");
        let snapshot = image.create_snapshot_and_restack(&output, None, false);
        tokio::pin!(snapshot);
        // Polling, rather than spawning and sleeping, guarantees that the writer
        // is queued before the blocked I/O is released.
        assert!(futures_util::poll!(&mut snapshot).is_pending());
        assert!(
            image.state.try_read().is_err(),
            "snapshot must queue a writer"
        );
        data.release.notify_one();

        tokio::time::timeout(Duration::from_secs(5), async {
            let (written, sealed) = tokio::join!(&mut write, &mut snapshot);
            assert_eq!(written.expect("write completes"), payload.len());
            sealed.expect("restack completes");
        })
        .await
        .expect("write and restack deadlocked while refreshing size metadata");
        assert_eq!(
            image.read_at(0, payload.len()).await.unwrap().as_ref(),
            payload
        );
    }

    /// The property that makes sealing affordable: the upper *becomes* the layer.
    /// `close_seal` appends a compact index and a trailer to the data file that is
    /// already on disk and renames it, so an upper the guest filled with 58 GiB costs
    /// a rename rather than a 58 GiB copy — which is what `export_upper_as_sealed`
    /// costs, since it compacts into a fresh file.
    ///
    /// This test arrived with the implementation, from the NBD server that used to
    /// seal by reopening the files itself; it was the only thing pinning this.
    #[tokio::test]
    async fn test_close_seal_turns_the_upper_into_a_layer_without_copying() {
        let tmp = TempDir::new().expect("tempdir");
        let virtual_size = 1 << 20;
        let (image, upper_data) = hybrid_image_without_lowers(&tmp, virtual_size).await;

        let payload = vec![0xAB; 4096];
        image.write_at(0, &payload).await.expect("write payload");
        image.sync().await.expect("sync payload");

        let before = std::fs::metadata(&upper_data)
            .expect("stat the upper")
            .len();
        let output = tmp.path().join("layers/delta.commit");
        image.close_seal(&output).await.expect("seal the upper");

        // Moved rather than copied. The runtime path being empty afterwards is also
        // what stops the next `prepare_runtime_upper` from truncating the layer.
        assert!(
            !upper_data.exists(),
            "the upper was left at its runtime path"
        );
        let after = std::fs::metadata(&output).expect("stat the layer").len();
        assert!(
            after >= before && after < before + (1 << 20),
            "sealing appended an index and a trailer, not a second copy: {before} -> {after}",
        );

        // Read the layer back through fresh handles, which is the first time anything
        // reads the index and trailer that sealing wrote out of memory.
        assert_eq!(
            read_overlaybd_layer_virtual_size(&output).expect("read the trailer"),
            virtual_size
        );
        let layer_file: Arc<dyn VirtualFile> =
            Arc::new(LocalFile::open_ro(&output).expect("open the layer"));
        let layer = open_file_ro(layer_file)
            .await
            .expect("open it as a sealed layer");
        let mut read = vec![0u8; payload.len()];
        layer
            .read_at_into(0, &mut read)
            .await
            .expect("read it back");
        assert_eq!(read, payload);

        // A block the upper never owned still reads as zeros, so sealing did not
        // invent mappings for the rest of the virtual size.
        let mut hole = vec![0xFF; 4096];
        layer
            .read_at_into(8192, &mut hole)
            .await
            .expect("read a hole");
        assert!(hole.iter().all(|byte| *byte == 0));
    }

    /// Sealing twice must be refused rather than append a second trailer. The refusal
    /// comes from `LSMTFile::close_seal`'s own flag, so it does not depend on the data
    /// file still being where the config says it is — after the first call it is not.
    #[tokio::test]
    async fn test_close_seal_twice_is_refused() {
        let tmp = TempDir::new().expect("tempdir");
        let (image, _upper_data) = hybrid_image_without_lowers(&tmp, 1 << 20).await;
        image
            .write_at(0, &[0xCD; 4096])
            .await
            .expect("write payload");

        image
            .close_seal(&tmp.path().join("first.commit"))
            .await
            .expect("seal the upper");
        let error = image
            .close_seal(&tmp.path().join("second.commit"))
            .await
            .expect_err("a sealed upper must not be sealed again");
        // The whole chain rather than `to_string()`: the outermost context names the
        // file, and the refusal itself comes from the layer underneath it.
        assert!(
            format!("{error:#}").contains("already been sealed"),
            "{error:#}"
        );
    }

    #[tokio::test]
    async fn test_image_file_requires_prepared_upper_files() {
        let tmp = TempDir::new().expect("tempdir");
        let lower_path = tmp.path().join("lower.data");
        let lower_index = tmp.path().join("lower.index");
        create_sealed_lower(&lower_path, &lower_index, &[0x41; 4096])
            .await
            .expect("build sealed lower");

        let image_cfg = ImageConfig {
            lowers: vec![LayerConfig {
                file: lower_path.to_string_lossy().into_owned(),
                ..LayerConfig::default()
            }],
            upper: UpperConfig {
                index: tmp
                    .path()
                    .join("missing-upper.index")
                    .to_string_lossy()
                    .into_owned(),
                data: tmp
                    .path()
                    .join("missing-upper.data")
                    .to_string_lossy()
                    .into_owned(),
                ..Default::default()
            },
            download_override: Some(DownloadConfig::default()),
            ..Default::default()
        };

        let service = build_service(&tmp).await;
        let err = ImageFile::open(image_cfg, service, None)
            .await
            .expect_err("missing upper should not be auto-created");
        let message = format!("{err:?}");
        assert!(
            message.contains("No such file")
                || message.contains("not found")
                || message.contains("NotFound"),
            "expected not-found error, got: {err:?}"
        );
    }

    #[tokio::test]
    async fn test_missing_file_lower_with_uuid_opens_from_p2p_uuid_facade() {
        let tmp = TempDir::new().expect("tempdir");
        let lower_path = tmp.path().join("lower.data");
        let lower_index = tmp.path().join("lower.index");
        let payload = vec![0x7c; 8192];
        create_sealed_lower(&lower_path, &lower_index, &payload)
            .await
            .expect("build sealed lower");
        let blob = std::fs::read(&lower_path).expect("read lower blob");
        let uuid = read_overlaybd_layer_uuid(&lower_path).expect("read layer uuid");
        assert!(!uuid.is_nil());

        let hits = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route("/{*path}", any(handle_p2p_uuid_request))
            .with_state(P2pUuidLayerState {
                blob: Arc::new(blob),
                hits: hits.clone(),
                miss: false,
            });
        let (base, handle) = spawn_server(app).await;
        let service = build_service_with_p2p_address(&tmp, &format!("{base}/p2p-http")).await;
        let image_cfg = ImageConfig {
            lowers: vec![LayerConfig {
                file: tmp
                    .path()
                    .join("missing")
                    .join("snapshot.commit")
                    .to_string_lossy()
                    .into_owned(),
                uuid: uuid.to_string(),
                size: lower_path.metadata().expect("lower metadata").len(),
                ..LayerConfig::default()
            }],
            download_override: Some(DownloadConfig::default()),
            ..Default::default()
        };

        let image = ImageFile::open(image_cfg, service, None)
            .await
            .expect("open image from p2p uuid facade");
        let got = image.read_at(0, payload.len()).await.expect("read layer");

        assert_eq!(got.as_ref(), payload.as_slice());
        assert!(hits.load(AtomicOrdering::Relaxed) > 0);
        handle.abort();
    }

    #[tokio::test]
    async fn test_missing_file_lower_without_uuid_errors_without_remote_fallback() {
        let tmp = TempDir::new().expect("tempdir");
        let service = build_service(&tmp).await;
        let image_cfg = ImageConfig {
            lowers: vec![LayerConfig {
                file: tmp
                    .path()
                    .join("missing")
                    .join("snapshot.commit")
                    .to_string_lossy()
                    .into_owned(),
                ..LayerConfig::default()
            }],
            download_override: Some(DownloadConfig::default()),
            ..Default::default()
        };

        let err = ImageFile::open(image_cfg, service, None)
            .await
            .expect_err("missing file without uuid should fail");

        let message = format!("{err:?}");
        assert!(
            message.contains("No such file")
                || message.contains("not found")
                || message.contains("NotFound"),
            "expected not-found error, got: {err:?}"
        );
    }

    #[tokio::test]
    async fn test_remote_lower_with_uuid_prefers_p2p_uuid_facade() {
        let tmp = TempDir::new().expect("tempdir");
        let lower_path = tmp.path().join("lower.data");
        let lower_index = tmp.path().join("lower.index");
        let payload = vec![0x7d; 8192];
        create_sealed_lower(&lower_path, &lower_index, &payload)
            .await
            .expect("build sealed lower");
        let blob = std::fs::read(&lower_path).expect("read lower blob");
        let uuid = read_overlaybd_layer_uuid(&lower_path).expect("read layer uuid");
        assert!(!uuid.is_nil());

        let hits = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route("/{*path}", any(handle_p2p_uuid_request))
            .with_state(P2pUuidLayerState {
                blob: Arc::new(blob),
                hits: hits.clone(),
                miss: false,
            });
        let (base, handle) = spawn_server(app).await;
        let service = build_service_with_p2p_address(&tmp, &format!("{base}/p2p-http")).await;
        let image_cfg = ImageConfig {
            repo_blob_url: "http://127.0.0.1:9/managed-layers".to_string(),
            lowers: vec![LayerConfig {
                digest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                    .to_string(),
                uuid: uuid.to_string(),
                size: lower_path.metadata().expect("lower metadata").len(),
                ..LayerConfig::default()
            }],
            download_override: Some(DownloadConfig::default()),
            ..Default::default()
        };

        let image = ImageFile::open(image_cfg, service, None)
            .await
            .expect("open remote lower from p2p uuid facade");
        let got = image.read_at(0, payload.len()).await.expect("read layer");

        assert_eq!(got.as_ref(), payload.as_slice());
        assert!(hits.load(AtomicOrdering::Relaxed) > 0);
        handle.abort();
    }

    #[tokio::test]
    async fn test_remote_lower_with_uuid_falls_back_to_digest_remote_on_p2p_miss() {
        let tmp = TempDir::new().expect("tempdir");
        let lower_path = tmp.path().join("lower.data");
        let lower_index = tmp.path().join("lower.index");
        let payload = vec![0x7e; 8192];
        create_sealed_lower(&lower_path, &lower_index, &payload)
            .await
            .expect("build sealed lower");
        let blob = std::fs::read(&lower_path).expect("read lower blob");
        let digest = digest_of(&blob);
        let uuid = read_overlaybd_layer_uuid(&lower_path).expect("read layer uuid");
        assert!(!uuid.is_nil());

        let p2p_hits = Arc::new(AtomicUsize::new(0));
        let p2p_app = Router::new()
            .route("/{*path}", any(handle_p2p_uuid_request))
            .with_state(P2pUuidLayerState {
                blob: Arc::new(blob.clone()),
                hits: p2p_hits.clone(),
                miss: true,
            });
        let (p2p_base, p2p_handle) = spawn_server(p2p_app).await;

        let remote_state = RemoteLayerState {
            blob: Arc::new(blob),
            data_bytes: Arc::new(AtomicUsize::new(0)),
            digest: digest.clone(),
        };
        let remote_app = Router::new()
            .route("/{*path}", any(handle_remote_request))
            .route("/token", get(handle_token))
            .with_state(remote_state.clone());
        let (remote_base, remote_handle) = spawn_server(remote_app).await;

        let service = build_service_with_p2p_address(&tmp, &format!("{p2p_base}/p2p-http")).await;
        let image_cfg = ImageConfig {
            repo_blob_url: format!("{remote_base}/v2/ns/repo/blobs"),
            lowers: vec![LayerConfig {
                digest,
                uuid: uuid.to_string(),
                size: lower_path.metadata().expect("lower metadata").len(),
                ..LayerConfig::default()
            }],
            upper: UpperConfig::default(),
            result_file: String::new(),
            download_override: Some(DownloadConfig::default()),
            acceleration_layer: false,
            record_trace_path: String::new(),
        };

        let image = ImageFile::open(image_cfg, service, None)
            .await
            .expect("open remote lower via digest fallback");
        let got = image.read_at(0, payload.len()).await.expect("read layer");

        assert_eq!(got.as_ref(), payload.as_slice());
        assert!(p2p_hits.load(AtomicOrdering::Relaxed) > 0);
        assert!(remote_state.data_bytes.load(AtomicOrdering::Relaxed) > 0);
        p2p_handle.abort();
        remote_handle.abort();
    }

    #[tokio::test]
    async fn test_remote_lower_prefers_layer_repo_blob_url() {
        let tmp = TempDir::new().expect("tempdir");
        let lower_path = tmp.path().join("lower.data");
        let lower_index = tmp.path().join("lower.index");
        let payload = vec![0x7f; 8192];
        create_sealed_lower(&lower_path, &lower_index, &payload)
            .await
            .expect("build sealed lower");
        let blob = std::fs::read(&lower_path).expect("read lower blob");
        let digest = digest_of(&blob);

        let remote_state = RemoteLayerState {
            blob: Arc::new(blob),
            data_bytes: Arc::new(AtomicUsize::new(0)),
            digest: digest.clone(),
        };
        let remote_app = Router::new()
            .route("/{*path}", any(handle_remote_request))
            .route("/token", get(handle_token))
            .with_state(remote_state.clone());
        let (remote_base, remote_handle) = spawn_server(remote_app).await;

        let service = build_service(&tmp).await;
        let image_cfg = ImageConfig {
            repo_blob_url: "http://127.0.0.1:9/wrong/blobs".to_string(),
            lowers: vec![LayerConfig {
                digest,
                repo_blob_url: format!("{remote_base}/v2/ns/repo/blobs"),
                size: lower_path.metadata().expect("lower metadata").len(),
                ..LayerConfig::default()
            }],
            upper: UpperConfig::default(),
            result_file: String::new(),
            download_override: Some(DownloadConfig::default()),
            acceleration_layer: false,
            record_trace_path: String::new(),
        };

        let image = ImageFile::open(image_cfg, service, None)
            .await
            .expect("open remote lower from layer repoBlobUrl");
        let got = image.read_at(0, payload.len()).await.expect("read layer");

        assert_eq!(got.as_ref(), payload.as_slice());
        assert!(remote_state.data_bytes.load(AtomicOrdering::Relaxed) > 0);
        remote_handle.abort();
    }

    #[tokio::test]
    async fn test_image_file_remote_lowers_batch_background_downloads_into_foreground_cache() {
        let tmp = TempDir::new().expect("tempdir");
        let lower_path = tmp.path().join("remote-lower.data");
        let lower_index = tmp.path().join("remote-lower.index");
        let mut seed = 0x1234_5678_9abc_def0u64;
        let payload: Vec<u8> = (0..(1024 * 1024))
            .map(|_| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed as u8
            })
            .collect();
        create_sealed_lower(&lower_path, &lower_index, &payload)
            .await
            .expect("build remote lower blob");
        let blob = std::fs::read(&lower_path).expect("read remote lower blob");
        let digest = digest_of(&blob);

        let state = RemoteLayerState {
            blob: Arc::new(blob.clone()),
            data_bytes: Arc::new(AtomicUsize::new(0)),
            digest: digest.clone(),
        };
        let app = Router::new()
            .route("/{*path}", any(handle_remote_request))
            .route("/token", get(handle_token))
            .with_state(state.clone());
        let (base, handle) = spawn_server(app).await;

        let image_cfg = ImageConfig {
            repo_blob_url: format!("{base}/v2/ns/repo/blobs"),
            lowers: vec![
                LayerConfig {
                    dir: tmp
                        .path()
                        .join("download-layer-a")
                        .to_string_lossy()
                        .into_owned(),
                    digest: format!("{digest}-a"),
                    size: blob.len() as u64,
                    ..LayerConfig::default()
                },
                LayerConfig {
                    dir: tmp
                        .path()
                        .join("download-layer-b")
                        .to_string_lossy()
                        .into_owned(),
                    digest: format!("{digest}-b"),
                    size: blob.len() as u64,
                    ..LayerConfig::default()
                },
            ],
            upper: UpperConfig::default(),
            result_file: String::new(),
            download_override: Some(DownloadConfig {
                enable: true,
                delay: 0,
                delay_extra: 0,
                max_mbps: 0,
                try_cnt: 1,
                block_size: 4096,
                concurrency: 1,
                max_inflight_blocks: 16,
                max_concurrent_files: 8,
            }),
            acceleration_layer: false,
            record_trace_path: String::new(),
        };

        let service = build_service(&tmp).await;
        service
            .cached_file_stats("initialize-runtime")
            .await
            .expect("initialize remote runtime");
        service.set_remote_mode_direct_for_test();
        let remote_urls: Vec<_> = image_cfg
            .lowers
            .iter()
            .map(|layer| format!("{}/{}", image_cfg.repo_blob_url, layer.digest))
            .collect();
        let image = ImageFile::open(image_cfg.clone(), service.clone(), None)
            .await
            .expect("open remote image");

        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let mut complete = true;
                for remote_url in &remote_urls {
                    let stats = service
                        .cached_file_stats(remote_url)
                        .await
                        .expect("read cache stats")
                        .expect("remote layer cache entry");
                    complete &= stats.bytes_used >= blob.len() as u64;
                }
                if complete {
                    break;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("background download batch did not fill both remote layer caches");

        for layer in &image_cfg.lowers {
            let commit = Path::new(&layer.dir).join(COMMIT_FILE_NAME);
            assert!(
                !commit.exists(),
                "cache background download must not create a layer commit file"
            );
        }

        let offset = 512 * 1024;
        let before_foreground_read = state.data_bytes.load(AtomicOrdering::Relaxed);
        let later = image
            .read_at(offset as u64, 4096)
            .await
            .expect("read background-completed block from foreground cache");
        assert_eq!(later.as_ref(), &payload[offset..offset + 4096]);
        assert_eq!(
            state.data_bytes.load(AtomicOrdering::Relaxed),
            before_foreground_read,
            "foreground read should reuse the background-completed cache block"
        );
        handle.abort();

        let later = image
            .read_at(offset as u64, 4096)
            .await
            .expect("read cached block after remote source shutdown");
        assert_eq!(later.as_ref(), &payload[offset..offset + 4096]);
    }

    #[tokio::test]
    async fn test_image_file_open_registers_all_layers_under_execution_pressure() {
        let tmp = TempDir::new().expect("tempdir");
        let lower_path = tmp.path().join("remote-lower.data");
        let lower_index = tmp.path().join("remote-lower.index");
        let payload = vec![7u8; 1024 * 1024];
        create_sealed_lower(&lower_path, &lower_index, &payload)
            .await
            .expect("build remote lower blob");
        let blob = std::fs::read(&lower_path).expect("read remote lower blob");
        let digest = digest_of(&blob);
        let state = RemoteLayerState {
            blob: Arc::new(blob.clone()),
            data_bytes: Arc::new(AtomicUsize::new(0)),
            digest: digest.clone(),
        };
        let app = Router::new()
            .route("/{*path}", any(handle_remote_request))
            .route("/token", get(handle_token))
            .with_state(state);
        let (base, handle) = spawn_server(app).await;

        // More layers than the scheduler's file-slot cap, all held pending by
        // a long delay: the scheduler must register every layer (the old
        // bounded queue silently skipped the whole batch when full).
        let layer_count = 12;
        let repo_blob_url = format!("{base}/v2/ns/repo/blobs");
        let lowers: Vec<LayerConfig> = (0..layer_count)
            .map(|index| LayerConfig {
                dir: tmp
                    .path()
                    .join(format!("saturated-layer-{index}"))
                    .to_string_lossy()
                    .into_owned(),
                digest: format!("{digest}-{index}"),
                size: blob.len() as u64,
                ..LayerConfig::default()
            })
            .collect();
        let image_cfg = ImageConfig {
            repo_blob_url: repo_blob_url.clone(),
            lowers,
            upper: UpperConfig::default(),
            result_file: String::new(),
            download_override: Some(DownloadConfig {
                enable: true,
                delay: 3600,
                delay_extra: 0,
                max_mbps: 0,
                try_cnt: 1,
                block_size: 4096,
                concurrency: 1,
                max_inflight_blocks: 16,
                max_concurrent_files: 8,
            }),
            acceleration_layer: false,
            record_trace_path: String::new(),
        };

        let service = build_service(&tmp).await;
        let image = ImageFile::open(image_cfg.clone(), service.clone(), None)
            .await
            .expect("open remote image must succeed under execution pressure");

        let cache = service
            .file_cache_for_test()
            .await
            .expect("remote runtime")
            .expect("file cache");
        for layer in &image_cfg.lowers {
            let remote_url = format!("{}/{}", repo_blob_url, layer.digest);
            let cache_id = encode_hex(&Sha256::digest(remote_url.as_bytes()));
            assert!(
                cache.bk_download_registered(&cache_id),
                "every layer must stay registered; submission never skips"
            );
        }
        cache.shutdown_bk_downloads().await;

        // Foreground reads still refill from the origin on demand.
        let data = image.read_at(0, 4096).await.expect("foreground read");
        assert_eq!(data.as_ref(), &payload[..4096]);
        handle.abort();
    }

    #[tokio::test]
    async fn test_image_file_record_trace_disables_background_download() {
        let tmp = TempDir::new().expect("tempdir");
        let lower_path = tmp.path().join("remote-lower.data");
        let lower_index = tmp.path().join("remote-lower.index");
        let trace_path = tmp.path().join("record.trace");
        let mut seed = 0xfedc_ba98_7654_3210u64;
        let payload: Vec<u8> = (0..(1024 * 1024))
            .map(|_| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed as u8
            })
            .collect();
        create_sealed_lower(&lower_path, &lower_index, &payload)
            .await
            .expect("build remote lower blob");
        std::fs::write(&trace_path, []).expect("create empty trace file");

        let blob = std::fs::read(&lower_path).expect("read remote lower blob");
        let digest = digest_of(&blob);
        let state = RemoteLayerState {
            blob: Arc::new(blob),
            data_bytes: Arc::new(AtomicUsize::new(0)),
            digest: digest.clone(),
        };
        let remote_size = state.blob.len() as u64;
        let app = Router::new()
            .route("/{*path}", any(handle_remote_request))
            .route("/token", get(handle_token))
            .with_state(state.clone());
        let (base, handle) = spawn_server(app).await;

        let image_cfg = ImageConfig {
            repo_blob_url: format!("{base}/v2/ns/repo/blobs"),
            lowers: vec![LayerConfig {
                dir: tmp
                    .path()
                    .join("record-download-layer")
                    .to_string_lossy()
                    .into_owned(),
                digest: digest.clone(),
                size: remote_size,
                ..LayerConfig::default()
            }],
            upper: UpperConfig::default(),
            result_file: String::new(),
            download_override: Some(DownloadConfig {
                enable: true,
                delay: 0,
                delay_extra: 1,
                max_mbps: 0,
                try_cnt: 1,
                block_size: 4096,
                concurrency: 1,
                max_inflight_blocks: 16,
                max_concurrent_files: 8,
            }),
            acceleration_layer: false,
            record_trace_path: trace_path.to_string_lossy().into_owned(),
        };

        let service = build_service(&tmp).await;
        let remote_url = format!("{}/{}", image_cfg.repo_blob_url, digest);
        let image = ImageFile::open(image_cfg.clone(), service.clone(), None)
            .await
            .expect("open image with record trace");

        let first = image.read_at(0, 4096).await.expect("read first block");
        assert_eq!(first.as_ref(), &payload[..4096]);
        let cached_before_wait = service
            .cached_file_stats(&remote_url)
            .await
            .expect("read cache stats")
            .expect("remote layer cache entry")
            .bytes_used;

        sleep(Duration::from_millis(500)).await;
        let cached_after_wait = service
            .cached_file_stats(&remote_url)
            .await
            .expect("read cache stats")
            .expect("remote layer cache entry")
            .bytes_used;
        assert_eq!(cached_after_wait, cached_before_wait);
        assert!(cached_after_wait < remote_size);
        let commit = Path::new(&image_cfg.lowers[0].dir).join(COMMIT_FILE_NAME);
        assert!(
            !commit.exists(),
            "background download should be skipped while recording trace"
        );

        drop(image);
        handle.abort();

        let trace_size = std::fs::metadata(&trace_path)
            .expect("trace metadata")
            .len();
        assert!(trace_size > 0);
        assert!(PathBuf::from(format!("{}.ok", trace_path.display())).exists());
        assert!(state.data_bytes.load(AtomicOrdering::Relaxed) > 0);
    }

    #[tokio::test]
    async fn test_image_file_acceleration_layer_ignores_last_lower() {
        let tmp = TempDir::new().expect("tempdir");
        let lower_path = tmp.path().join("lower.data");
        let lower_index = tmp.path().join("lower.index");
        let payload = vec![0x6b; 8192];
        create_sealed_lower(&lower_path, &lower_index, &payload)
            .await
            .expect("build sealed lower");

        let accel_dir = tmp.path().join("accel");
        std::fs::create_dir_all(&accel_dir).expect("create accel dir");
        let trace_path = accel_dir.join("trace");
        std::fs::write(&trace_path, []).expect("create accel trace");
        let prefetcher = new_prefetcher(&trace_path, 1).expect("create record prefetcher");
        drop(prefetcher);

        let image_cfg = ImageConfig {
            lowers: vec![
                LayerConfig {
                    file: lower_path.to_string_lossy().into_owned(),
                    ..LayerConfig::default()
                },
                LayerConfig {
                    dir: accel_dir.to_string_lossy().into_owned(),
                    ..LayerConfig::default()
                },
            ],
            download_override: Some(DownloadConfig::default()),
            acceleration_layer: true,
            ..Default::default()
        };

        let service = build_service(&tmp).await;
        let image = ImageFile::open(image_cfg, service, None)
            .await
            .expect("open image with acceleration layer");
        let got = image.read_at(0, payload.len()).await.expect("read image");
        assert_eq!(got.as_ref(), payload.as_slice());
        assert!(image.is_read_only().await);
    }

    #[tokio::test]
    async fn test_image_file_refreshes_size_metadata_after_size_probe() {
        let tmp = TempDir::new().expect("tempdir");
        let upper_data = tmp.path().join("upper.data");
        let upper_index = tmp.path().join("upper.index");
        create_initialized_upper(&upper_data, &upper_index, 4096)
            .await
            .expect("build initialized upper");

        let image_cfg = ImageConfig {
            upper: UpperConfig {
                index: upper_index.to_string_lossy().into_owned(),
                data: upper_data.to_string_lossy().into_owned(),
                ..Default::default()
            },
            download_override: Some(DownloadConfig::default()),
            ..Default::default()
        };

        let service = build_service(&tmp).await;
        let image = ImageFile::open(image_cfg, service, None)
            .await
            .expect("open image");
        assert_eq!(image.size_bytes(), 4096);
        assert_eq!(image.num_lbas(), 8);

        image.update_size_metadata(0);

        assert_eq!(image.size().await.expect("refresh size"), 4096);
        assert_eq!(image.size_bytes(), 4096);
        assert_eq!(image.num_lbas(), 8);
        let output = tmp.path().join("base.commit");
        let result = image
            .create_snapshot_and_restack(&output, None, false)
            .await
            .expect("capture an empty image without lowers")
            .0
            .unwrap();
        assert_eq!(result.sealed_upper.path, output);
        assert_eq!(image.state.read().await.config.lowers.len(), 1);
        assert_eq!(read_overlaybd_layer_virtual_size(&output).unwrap(), 4096);
    }

    /// Mocked remote-path test: ImageService::create_image_file -> mocked registry ->
    /// LSMT index parsing -> data read verification -> upper layer write -> overlay
    /// read-back. This is not the live registry/download-to-local E2E test.
    #[tokio::test]
    async fn test_e2e_remote_registry_lsmt_read_write() {
        let tmp = TempDir::new().expect("tempdir");

        // --- build a sealed LSMT lower layer blob ---
        let lower_path = tmp.path().join("e2e-lower.data");
        let lower_index = tmp.path().join("e2e-lower.index");
        let payload: Vec<u8> = (0..1024 * 1024)
            .map(|i| ((i * 13 + 7) % 251) as u8)
            .collect();
        create_sealed_lower(&lower_path, &lower_index, &payload)
            .await
            .expect("build sealed lower");
        let blob = std::fs::read(&lower_path).expect("read lower blob");
        let digest = digest_of(&blob);

        // --- mock registry server ---
        let state = RemoteLayerState {
            blob: Arc::new(blob.clone()),
            data_bytes: Arc::new(AtomicUsize::new(0)),
            digest: digest.clone(),
        };
        let app = Router::new()
            .route("/{*path}", any(handle_remote_request))
            .route("/token", get(handle_token))
            .with_state(state.clone());
        let (base, server_handle) = spawn_server(app).await;

        // --- write image config JSON consumed by create_image_file ---
        let image_path = tmp.path().join("e2e-image.json");
        let result_path = tmp.path().join("e2e-result.txt");
        let upper_data = tmp.path().join("e2e-upper.data");
        let upper_index = tmp.path().join("e2e-upper.index");
        create_initialized_upper(&upper_data, &upper_index, payload.len() as u64)
            .await
            .expect("build upper");

        write_json(
            &image_path,
            &json!({
                "repoBlobUrl": format!("{base}/v2/ns/repo/blobs"),
                "lowers": [{
                    "digest": digest,
                    "size": blob.len() as u64
                }],
                "upper": {
                    "index": upper_index,
                    "data": upper_data
                },
                "resultFile": result_path,
                "download": {
                    "enable": false,
                    "delay": 0,
                    "delayExtra": 0,
                    "maxMBps": 0,
                    "tryCnt": 1,
                    "blockSize": 4096
                }
            }),
        );

        // --- create ImageService and open image via the full path ---
        let service = build_service(&tmp).await;
        let image = service
            .create_image_file(&image_path)
            .await
            .expect("create_image_file e2e");

        // result file should say "success"
        let result = std::fs::read_to_string(&result_path).expect("read result");
        assert_eq!(result, "success");

        // remote data hits must have occurred (LSMT trailer + index + data reads)
        assert!(
            state.data_bytes.load(AtomicOrdering::Relaxed) > 0,
            "no remote data reads occurred"
        );

        let bytes_before = state.data_bytes.load(AtomicOrdering::Relaxed);
        let compacted = Arc::new(LocalFile::new(tmp.path().join("compacted.commit")).unwrap());
        image
            .compact(compacted.clone(), OverlaybdCompactOutput::Raw, false)
            .await
            .expect("compact remote data before reading the full image");
        assert!(state.data_bytes.load(AtomicOrdering::Relaxed) > bytes_before);
        let snapshot = LSMTReadOnlyFile::open(compacted).await.unwrap();
        assert_eq!(snapshot.read_at(0, payload.len()).await.unwrap(), payload);

        // --- verify LSMT read path: data matches original payload ---
        let got = image.read_at(0, payload.len()).await.expect("read lower");
        assert_eq!(got.as_ref(), &payload[..]);

        // partial read in the middle
        let mid: u64 = 8192;
        let mid_len = 4096;
        let mid_got = image.read_at(mid, mid_len).await.expect("read mid");
        assert_eq!(
            mid_got.as_ref(),
            &payload[mid as usize..(mid as usize + mid_len)]
        );

        // --- verify write path: overlay upper layer ---
        assert!(
            !image.is_read_only().await,
            "image should be read-write with upper"
        );
        let overlay = vec![0xBB; 4096];
        image.write_at(0, &overlay).await.expect("write overlay");

        // read back overlay region — should see the written data
        let got_overlay = image.read_at(0, 4096).await.expect("read overlay");
        assert_eq!(got_overlay.as_ref(), overlay.as_slice());

        // read beyond overlay — should still see original lower data
        let got_lower = image
            .read_at(4096, 4096)
            .await
            .expect("read lower after overlay");
        assert_eq!(got_lower.as_ref(), &payload[4096..8192]);

        // size should match the original virtual size
        let size = image.size().await.expect("image size");
        assert_eq!(size, payload.len() as u64);

        drop(image);
        server_handle.abort();
    }

    #[tokio::test]
    async fn test_image_file_rejects_unmigrated_warp_fields() {
        let tmp = TempDir::new().expect("tempdir");
        let lower_path = tmp.path().join("lower.data");
        let lower_index = tmp.path().join("lower.index");
        create_sealed_lower(&lower_path, &lower_index, &[0x31; 4096])
            .await
            .expect("build sealed lower");

        let image_cfg = ImageConfig {
            lowers: vec![LayerConfig {
                file: lower_path.to_string_lossy().into_owned(),
                target_file: "/tmp/target".to_string(),
                ..LayerConfig::default()
            }],
            download_override: Some(DownloadConfig::default()),
            ..Default::default()
        };

        let service = build_service(&tmp).await;
        let err = ImageFile::open(image_cfg, service, None)
            .await
            .expect_err("warp path should be unsupported");
        assert!(
            format!("{err:?}").contains("not migrated"),
            "expected unsupported/not-migrated error, got: {err:?}"
        );
    }

    #[tokio::test]
    async fn test_image_file_open_local_lower_with_libaio_io_engine() {
        let tmp = TempDir::new().expect("tempdir");
        let lower_path = tmp.path().join("lower.data");
        let lower_index = tmp.path().join("lower.index");
        let payload: Vec<u8> = (0..8192).map(|v| (v % 251) as u8).collect();
        create_sealed_lower(&lower_path, &lower_index, &payload)
            .await
            .expect("build sealed lower");

        let image_cfg = ImageConfig {
            lowers: vec![LayerConfig {
                file: lower_path.to_string_lossy().into_owned(),
                ..LayerConfig::default()
            }],
            download_override: Some(DownloadConfig::default()),
            ..Default::default()
        };

        let service = build_service_with_io_engine(&tmp, IO_ENGINE_LIBAIO).await;
        let image = ImageFile::open(image_cfg, service, None)
            .await
            .expect("open image with libaio");

        let got = image.read_at(512, 1024).await.expect("direct-io read");
        assert_eq!(got.as_ref(), &payload[512..1536]);
    }
}

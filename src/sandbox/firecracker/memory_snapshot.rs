//! Save paused memory and capture independent OverlayBD memory snapshots.
use super::process_vm_reader::ProcessVmReader;
use crate::layer::{LayerChain, LayerSource};
use crate::sandbox::memory_snapshot::{
    commit_memory_upper, prepare_sparse_memory_upper, remove_replaced_memory_layers,
    write_virtual_file_memory_layer, OVERLAYBD_ALIGNMENT,
};
use crate::sandbox::overlaybd_snapshot::{
    record_sealed_upper_size, rewrite_lowers_with_runtime_roots,
    runtime_owned_roots_for_live_config, write_image_config,
};
use crate::sandbox::{SandboxCaptureError, SandboxCaptureResult};
use crate::snapshot::SnapshotImageArtifacts;
use crate::snapshot::SnapshotPlacement;
use anyhow::{ensure, Context, Result};
use firecracker_client::models::DirtyMemoryRanges;
use nix::unistd::Pid;
use overlaybd::backend::local::LocalFile;
use overlaybd::config::{load_image_config, OverlaybdCompactOutput, UpperConfig, UpperMode};
use overlaybd::index::{Segment, SegmentMapping};
use overlaybd::index_file::{checkpoint_sparse_index, open_file_rw};
use overlaybd::layer::{export_sparse_layer, LayerFile};
use overlaybd::virtual_file::VirtualFile;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::NamedTempFile;

const FIRECRACKER_DIRTY_PAGE_SIZE: u64 = 4096;
const SPARSE_MEMORY_WRITE_CHUNK_SIZE: usize = 4 * 1024 * 1024;

pub(super) async fn save_paused_memory(
    pid: Pid,
    dirty: &DirtyMemoryRanges,
    base_image_config_path: Option<&Path>,
    runtime_dir: &Path,
    overlaybd_global_config_path: &Path,
    owned_roots: &[PathBuf],
    base_layers: &mut LayerChain,
) -> SandboxCaptureResult<crate::sandbox::OverlaybdConfig> {
    let config_path = runtime_dir.join("mem_image.json");
    if config_path.exists() {
        let image = load_image_config(&config_path)?;
        let upper = if image.upper.data.is_empty() {
            runtime_dir.join("mem_overlaybd/upper.data")
        } else {
            PathBuf::from(&image.upper.data)
        };
        write_dirty_memory_to_sparse_upper(pid, dirty, &upper).await?;
    } else {
        let upper = runtime_dir.join("mem_overlaybd/upper.data");
        tokio::fs::create_dir_all(upper.parent().unwrap())
            .await
            .context("prepare memory upper")?;
        prepare_sparse_memory_upper(&upper, dirty.memory_size as u64)?;
        // This new file is not backing the running VM.
        write_dirty_memory_to_sparse_upper(pid, dirty, &upper)
            .await
            .map_err(|error| SandboxCaptureError::recoverable(error.into()))?;
        let roots = base_image_config_path
            .map(|path| runtime_owned_roots_for_live_config(owned_roots, path))
            .unwrap_or_default();
        let layers = rewrite_lowers_with_runtime_roots(
            base_layers,
            overlaybd_global_config_path,
            runtime_dir,
            None,
            "mem_compacted.commit",
            &roots,
            false,
        )
        .await?
        .0;
        let mut image = layers.to_runtime_config();
        image.upper = UpperConfig {
            data: upper.display().to_string(),
            index: upper.with_extension("index").display().to_string(),
            mode: Some(UpperMode::Sparse),
            ..Default::default()
        };
        image.result_file.clear();
        write_image_config(&config_path, &image, "paused memory")?;
        *base_layers = layers;
    }
    Ok(crate::sandbox::OverlaybdConfig {
        image_config_path: config_path,
        layers: Some(base_layers.clone()),
        read_only: true,
        runtime_upper_mode: UpperMode::Sparse,
    })
}

fn canonical_or_owned(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

/// Replaced runtime memory layers whose filesystem unlink can run after the
/// parent VM resumes rather than inside the `pause -> resume` critical section.
#[derive(Debug, Clone)]
pub(super) struct DeferredMemoryLayerReclaim {
    pub(super) anchor_config_path: PathBuf,
    pub(super) previous: Vec<PathBuf>,
    pub(super) retained: LayerChain,
}

impl DeferredMemoryLayerReclaim {
    pub(super) async fn execute(self) {
        remove_replaced_memory_layers(&self.anchor_config_path, &self.previous, &self.retained)
            .await;
    }
}

/// Runtime-owned baseline context for incremental Local CLEAR and deferred reclaim.
pub(super) struct RuntimeMemoryBaseline<'a> {
    pub(super) runtime_dir: &'a Path,
    pub(super) advance: bool,
    pub(super) deferred_reclaims: Option<&'a mut Vec<DeferredMemoryLayerReclaim>>,
}

#[cfg(test)]
impl<'a> RuntimeMemoryBaseline<'a> {
    fn disabled(runtime_dir: &'a Path) -> Self {
        Self {
            runtime_dir,
            advance: false,
            deferred_reclaims: None,
        }
    }

    fn advancing(runtime_dir: &'a Path) -> Self {
        Self {
            runtime_dir,
            advance: true,
            deferred_reclaims: None,
        }
    }
}

async fn reclaim_or_defer_memory_layers(
    anchor_config_path: PathBuf,
    previous: Vec<PathBuf>,
    retained: &LayerChain,
    deferred_reclaims: Option<&mut Vec<DeferredMemoryLayerReclaim>>,
) {
    if let Some(deferred) = deferred_reclaims {
        if !previous.is_empty() {
            deferred.push(DeferredMemoryLayerReclaim {
                anchor_config_path,
                previous,
                retained: retained.clone(),
            });
        }
    } else {
        remove_replaced_memory_layers(&anchor_config_path, &previous, retained).await;
    }
}

/// Keep `runtime_dir/mem_image.json` consistent after `base_layers` changes:
/// update lowers in place when it backs the live resumed paused device (staging
/// a fresh empty upper at a new path when advancing after CLEAR so publish
/// failure leaves the prior config and upper intact, returning replaced upper
/// paths for post-commit reclaim), or drop stale in-place pause configs on
/// non-paused launches.
fn sync_runtime_memory_config(
    runtime_dir: &Path,
    live_config_path: Option<&Path>,
    layers: &LayerChain,
    reset_upper_virtual_size: Option<u64>,
) -> Result<Vec<PathBuf>> {
    let config_path = runtime_dir.join("mem_image.json");
    if !config_path.exists() {
        return Ok(Vec::new());
    }
    let is_live_config = live_config_path
        .is_some_and(|live| canonical_or_owned(live) == canonical_or_owned(&config_path));
    if is_live_config {
        let mut image = load_image_config(&config_path)?;
        let projected = layers.to_runtime_config();
        image.lowers = projected.lowers;
        image.repo_blob_url = projected.repo_blob_url;
        let mut replaced_upper = Vec::new();
        let mut staged_upper = None;
        if let Some(virtual_size) =
            reset_upper_virtual_size.filter(|_| !image.upper.data.is_empty())
        {
            let old_data = PathBuf::from(&image.upper.data);
            let old_index = if image.upper.index.is_empty() {
                old_data.with_extension("index")
            } else {
                PathBuf::from(&image.upper.index)
            };
            replaced_upper.push(old_data);
            replaced_upper.push(old_index);

            let mem_dir = runtime_dir.join("mem_overlaybd");
            std::fs::create_dir_all(&mem_dir)?;
            let new_data = mem_dir.join(format!("upper-{}.data", uuid::Uuid::new_v4()));
            let new_index = new_data.with_extension("index");
            if let Err(err) = prepare_sparse_memory_upper(&new_data, virtual_size) {
                let _ = std::fs::remove_file(&new_data);
                let _ = std::fs::remove_file(&new_index);
                return Err(err);
            }
            image.upper.data = new_data.display().to_string();
            image.upper.index = new_index.display().to_string();
            staged_upper = Some((new_data, new_index));
        }
        if let Err(err) = write_image_config(&config_path, &image, "advanced memory base") {
            if let Some((new_data, new_index)) = staged_upper {
                let _ = std::fs::remove_file(&new_data);
                let _ = std::fs::remove_file(&new_index);
            }
            return Err(err);
        }
        Ok(replaced_upper)
    } else {
        if let Err(err) = std::fs::remove_file(&config_path) {
            if err.kind() != std::io::ErrorKind::NotFound {
                return Err(err.into());
            }
        }
        Ok(Vec::new())
    }
}

/// Promote snapshot-local layers into a fresh `runtime_dir/mem_overlaybd/memory-base-*`
/// staging directory (matching `commit_memory_upper`) and advance `base_layers`.
/// Any error or async cancellation before `staging.keep()` drops the `TempDir`,
/// leaving the prior baseline intact.
async fn advance_runtime_memory_baseline(
    runtime_dir: &Path,
    live_config_path: Option<&Path>,
    snapshot_dir: &Path,
    snapshot_layers: &LayerChain,
    base_layers: &mut LayerChain,
    virtual_size: Option<u64>,
    deferred_reclaims: Option<&mut Vec<DeferredMemoryLayerReclaim>>,
) -> Result<()> {
    let snapshot_root = canonical_or_owned(snapshot_dir);
    let mut next = snapshot_layers.clone();
    let mut pending = Vec::new();
    for (index, layer) in next.layers.iter().enumerate() {
        let Some(path) = layer.path() else {
            continue;
        };
        let resolved = canonical_or_owned(path);
        if !resolved.starts_with(&snapshot_root) {
            continue;
        }
        let file_name = match layer {
            LayerSource::File(file) => format!("layer-{index}-{}.commit", file.uuid),
            LayerSource::Referenced { .. } => {
                format!("ref-{index}-{}.commit", uuid::Uuid::new_v4())
            }
        };
        pending.push((index, resolved, file_name));
    }

    let staging = if pending.is_empty() {
        None
    } else {
        let mem_dir = runtime_dir.join("mem_overlaybd");
        tokio::fs::create_dir_all(&mem_dir).await?;
        let staging = tempfile::Builder::new()
            .prefix("memory-base-")
            .tempdir_in(&mem_dir)
            .context("prepare memory baseline directory")?;
        let mut copies = Vec::with_capacity(pending.len());
        for (index, source, file_name) in pending {
            let dest = staging.path().join(file_name);
            next.layers[index].relocate_file(dest.clone());
            copies.push((source, dest));
        }
        let staging = tokio::task::spawn_blocking(move || -> Result<tempfile::TempDir> {
            for (source, dest) in copies {
                crate::layer::retain_layer_file_blocking(&source, &dest)?;
            }
            Ok(staging)
        })
        .await
        .context("join runtime memory baseline retain task")??;
        Some(staging)
    };

    let replaced_upper =
        sync_runtime_memory_config(runtime_dir, live_config_path, &next, virtual_size)?;
    if let Some(staging) = staging {
        let _ = staging.keep();
    }

    let mut previous: Vec<_> = base_layers
        .layers
        .iter()
        .filter_map(|layer| layer.path().map(Path::to_path_buf))
        .collect();
    previous.extend(replaced_upper);
    *base_layers = next;
    reclaim_or_defer_memory_layers(
        runtime_dir.join("mem_image.json"),
        previous,
        base_layers,
        deferred_reclaims,
    )
    .await;
    Ok(())
}

/// Capture an independent memory snapshot.
///
/// An already-resumed paused upper is sealed once. When `baseline.advance` is
/// set on a Local snapshot, newly sealed layers are retained under
/// `baseline.runtime_dir/mem_overlaybd` and `base_layers` advances only after
/// export succeeds so the caller can safely CLEAR Firecracker's dirty bitmap.
#[allow(clippy::too_many_arguments)]
pub(super) async fn capture_memory_snapshot(
    pid: Pid,
    dirty: &DirtyMemoryRanges,
    base_image_config_path: Option<&Path>,
    snapshot_dir: &Path,
    overlaybd_global_config_path: &Path,
    upper_needs_sealing: &mut bool,
    placement: SnapshotPlacement,
    owned_roots: &[PathBuf],
    base_layers: &mut LayerChain,
    mut baseline: RuntimeMemoryBaseline<'_>,
) -> Result<SnapshotImageArtifacts> {
    let compute_digest = placement == SnapshotPlacement::Distributed;
    let sealed_paused_upper = *upper_needs_sealing;
    let mut image = if sealed_paused_upper {
        let config_path = base_image_config_path.context("paused memory config path missing")?;
        let image = load_image_config(config_path)?;
        write_dirty_memory_to_sparse_upper(pid, dirty, Path::new(&image.upper.data)).await?;
        image
    } else if compute_digest {
        base_image_config_path
            .map(load_image_config)
            .transpose()?
            .unwrap_or_default()
    } else {
        Default::default()
    };

    let mut roots = base_image_config_path
        .map(|path| runtime_owned_roots_for_live_config(owned_roots, path))
        .unwrap_or_else(|| owned_roots.to_vec());
    let runtime_mem_dir = baseline.runtime_dir.join("mem_overlaybd");
    let runtime_mem_root = canonical_or_owned(&runtime_mem_dir);
    if !roots.contains(&runtime_mem_root) {
        roots.push(runtime_mem_root.clone());
    }

    if sealed_paused_upper {
        let config_path = base_image_config_path.context("paused memory config path missing")?;
        commit_memory_upper(
            &mut image,
            base_layers,
            config_path,
            overlaybd_global_config_path,
            &roots,
            compute_digest,
        )
        .await?;
        *upper_needs_sealing = false;
    }
    let has_paused_upper = !image.upper.data.is_empty();
    if compute_digest && (has_paused_upper || runtime_mem_dir.exists()) {
        let previous: Vec<_> = base_layers
            .layers
            .iter()
            .filter_map(|layer| layer.path().map(Path::to_path_buf))
            .collect();
        let mut converted = base_layers.clone();
        let mut changed = false;
        for layer in &mut converted.layers {
            let LayerSource::File(source) = layer else {
                continue;
            };
            if !has_paused_upper && !canonical_or_owned(&source.path).starts_with(&runtime_mem_root)
            {
                continue;
            }
            let destination = source.path.with_extension("published.commit");
            let mut temporary = None;
            let Some(mut prepared) = export_sparse_layer(
                source,
                || {
                    let file = NamedTempFile::new_in(source.path.parent().unwrap())?;
                    let path = file.path().to_path_buf();
                    temporary = Some(file);
                    Ok(path)
                },
                OverlaybdCompactOutput::Raw,
            )
            .await?
            else {
                continue;
            };
            temporary
                .expect("export created a staging file")
                .persist(&destination)
                .map_err(|error| error.error)?;
            prepared.path = destination;
            *source = prepared;
            changed = true;
        }
        if changed {
            if let Some(config_path) = base_image_config_path.filter(|_| has_paused_upper) {
                let projected = converted.to_runtime_config();
                image.lowers = projected.lowers;
                image.repo_blob_url = projected.repo_blob_url;
                write_image_config(config_path, &image, "published memory base")?;
            } else {
                let _ = sync_runtime_memory_config(
                    baseline.runtime_dir,
                    base_image_config_path,
                    &converted,
                    None,
                )?;
            }
            *base_layers = converted;
            let runtime_anchor = baseline.runtime_dir.join("mem_image.json");
            reclaim_or_defer_memory_layers(
                runtime_anchor.clone(),
                previous.clone(),
                base_layers,
                baseline.deferred_reclaims.as_deref_mut(),
            )
            .await;
            if let Some(config_path) = base_image_config_path.filter(|p| {
                has_paused_upper && canonical_or_owned(p) != canonical_or_owned(&runtime_anchor)
            }) {
                reclaim_or_defer_memory_layers(
                    config_path.to_path_buf(),
                    previous,
                    base_layers,
                    baseline.deferred_reclaims.as_deref_mut(),
                )
                .await;
            }
        }
    }
    let delta = if sealed_paused_upper {
        None
    } else if placement == SnapshotPlacement::Local && !dirty.ranges.is_empty() {
        let directory = snapshot_dir.join("mem_overlaybd");
        tokio::fs::create_dir_all(&directory).await?;
        let path = directory.join("overlaybd.commit");
        prepare_sparse_memory_upper(&path, dirty.memory_size as u64)?;
        write_dirty_memory_to_sparse_upper(pid, dirty, &path)
            .await
            .map_err(|error| SandboxCaptureError::recoverable(error.into()))?;
        let file: Arc<dyn VirtualFile> = Arc::new(LocalFile::open_rw(&path, false)?);
        let index: Arc<dyn VirtualFile> =
            Arc::new(LocalFile::open_rw(path.with_extension("index"), false)?);
        let upper = open_file_rw(file, Some(index)).await?;
        let uuid = upper.get_uuid(0)?;
        upper.close_seal().await?;
        // Sealed lowers contain their index; only writable uppers need the sidecar.
        tokio::fs::remove_file(path.with_extension("index")).await?;
        Some(LayerFile::sealed_sparse(path, uuid))
    } else {
        write_dirty_memory_layer(
            pid,
            dirty,
            &snapshot_dir.join("mem_overlaybd"),
            compute_digest,
        )
        .await?
    };
    let delta_path = delta.as_ref().map(|layer| layer.path.clone());
    let has_new_delta = delta.is_some();
    tokio::fs::create_dir_all(snapshot_dir).await?;
    let (layers, compacted) = rewrite_lowers_with_runtime_roots(
        base_layers,
        overlaybd_global_config_path,
        snapshot_dir,
        delta,
        "mem_compacted.commit",
        &roots,
        compute_digest,
    )
    .await?;
    let virtual_size = checked_i64_to_u64(dirty.memory_size, "memory_size")?;
    if baseline.advance && has_new_delta {
        advance_runtime_memory_baseline(
            baseline.runtime_dir,
            base_image_config_path,
            snapshot_dir,
            &layers,
            base_layers,
            Some(virtual_size),
            baseline.deferred_reclaims,
        )
        .await?;
    }
    if let Some(delta) = delta_path {
        record_sealed_upper_size("memory", &delta, compacted).await;
    }
    Ok(SnapshotImageArtifacts {
        image_config_path: snapshot_dir.join("mem_image.json"),
        layers,
        virtual_size,
    })
}

fn checked_i64_to_u64(value: i64, field: &str) -> Result<u64> {
    u64::try_from(value).with_context(|| format!("{field} must be non-negative, got {value}"))
}

fn dirty_ranges_to_segment_mappings(
    dirty_ranges: &DirtyMemoryRanges,
) -> Result<(Vec<SegmentMapping>, u64)> {
    ensure!(
        dirty_ranges.page_size == FIRECRACKER_DIRTY_PAGE_SIZE as i32,
        "dirty memory page_size must be {FIRECRACKER_DIRTY_PAGE_SIZE}, got {}",
        dirty_ranges.page_size
    );
    let memory_size = checked_i64_to_u64(dirty_ranges.memory_size, "memory_size")?;
    ensure!(
        memory_size % FIRECRACKER_DIRTY_PAGE_SIZE == 0,
        "dirty memory_size {memory_size} is not {FIRECRACKER_DIRTY_PAGE_SIZE}-byte aligned"
    );

    let mut mappings = Vec::new();
    for range in &dirty_ranges.ranges {
        let mut base_host_virt_addr =
            checked_i64_to_u64(range.base_host_virt_addr, "base_host_virt_addr")?;
        let mut image_offset = checked_i64_to_u64(range.image_offset, "image_offset")?;
        let length = checked_i64_to_u64(range.length, "length")?;
        ensure!(length > 0, "dirty memory range length must be positive");
        ensure!(
            base_host_virt_addr % FIRECRACKER_DIRTY_PAGE_SIZE == 0,
            "dirty range base_host_virt_addr {base_host_virt_addr:#x} is not {FIRECRACKER_DIRTY_PAGE_SIZE}-byte aligned"
        );
        ensure!(
            image_offset % FIRECRACKER_DIRTY_PAGE_SIZE == 0,
            "dirty range image_offset {image_offset} is not {FIRECRACKER_DIRTY_PAGE_SIZE}-byte aligned"
        );
        ensure!(
            length % FIRECRACKER_DIRTY_PAGE_SIZE == 0,
            "dirty range length {length} is not {FIRECRACKER_DIRTY_PAGE_SIZE}-byte aligned"
        );
        ensure!(
            image_offset
                .checked_add(length)
                .is_some_and(|end| end <= memory_size),
            "dirty range [{image_offset}, {}) exceeds memory_size {memory_size}",
            image_offset.saturating_add(length)
        );

        let mut remaining_sectors = length / OVERLAYBD_ALIGNMENT;
        while remaining_sectors > 0 {
            let sector_count = remaining_sectors.min(Segment::MAX_LENGTH as u64);
            mappings.push(SegmentMapping::new(
                image_offset / OVERLAYBD_ALIGNMENT,
                sector_count as u32,
                base_host_virt_addr / OVERLAYBD_ALIGNMENT,
                false,
                0,
            ));
            let bytes = sector_count * OVERLAYBD_ALIGNMENT;
            base_host_virt_addr += bytes;
            image_offset += bytes;
            remaining_sectors -= sector_count;
        }
    }

    mappings.sort_unstable();
    // `offset` and `length` describe destination memory-image sectors, while
    // `moffset` carries the source Firecracker HVA in sector units. This check
    // intentionally rejects overlapping destination ranges, not overlapping
    // source virtual addresses.
    for pair in mappings.windows(2) {
        let previous = &pair[0];
        let next = &pair[1];
        let previous_end = previous
            .offset()
            .checked_add(u64::from(previous.length()))
            .context("dirty memory segment end overflow")?;
        ensure!(
            previous_end <= next.offset(),
            "overlapping dirty memory destination ranges detected at image sectors {} and {}",
            previous.offset(),
            next.offset()
        );
    }
    Ok((mappings, memory_size))
}

/// Write dirty Firecracker memory ranges into a sealed OverlayBD layer.
async fn write_dirty_memory_layer(
    firecracker_pid: Pid,
    dirty_ranges: &DirtyMemoryRanges,
    output_dir: &Path,
    compute_digest: bool,
) -> Result<Option<LayerFile>> {
    let (mappings, memory_size) = dirty_ranges_to_segment_mappings(dirty_ranges)?;
    if mappings.is_empty() {
        return Ok(None);
    }

    let source_file: Arc<dyn VirtualFile> = Arc::new(ProcessVmReader::new(firecracker_pid));
    write_virtual_file_memory_layer(
        &[source_file],
        &mappings,
        memory_size,
        output_dir,
        compute_digest,
    )
    .await
    .context("compact dirty memory ranges as overlaybd layer")
}

struct MemoryCopyRange {
    host_address: u64,
    file_offset: u64,
    len: usize,
}

async fn write_memory_batch(
    file: &LocalFile,
    batch: &[MemoryCopyRange],
    buffer: &[u8],
) -> Result<()> {
    let mut offset = 0;
    let mut ranges = batch.iter().peekable();
    while let Some(range) = ranges.next() {
        let mut len = range.len;
        while ranges
            .peek()
            .is_some_and(|next| next.file_offset == range.file_offset + len as u64)
        {
            len += ranges.next().unwrap().len;
        }
        overlaybd::index_file::write_sparse_upper(
            file,
            range.file_offset,
            &buffer[offset..offset + len],
        )
        .await
        .with_context(|| format!("write dirty memory at image offset {}", range.file_offset))?;
        offset += len;
    }
    Ok(())
}

/// Copy dirty pages through two owned buffers: read the next batch on a
/// blocking worker while the current batch is written. Both finish before an
/// error returns, so the caller can safely clean up a failed pause.
async fn write_dirty_memory_to_sparse_upper(
    firecracker_pid: Pid,
    dirty_ranges: &DirtyMemoryRanges,
    upper_path: &Path,
) -> SandboxCaptureResult<()> {
    let buffer_size = dirty_ranges
        .ranges
        .iter()
        .map(|range| range.length as u64)
        .sum::<u64>()
        .min(SPARSE_MEMORY_WRITE_CHUNK_SIZE as u64) as usize;
    let sparse_ranges: Vec<Segment> = dirty_ranges
        .ranges
        .iter()
        .flat_map(|range| {
            let mut offset = range.image_offset as u64 / OVERLAYBD_ALIGNMENT;
            let mut remaining = range.length as u64 / OVERLAYBD_ALIGNMENT;
            std::iter::from_fn(move || {
                if remaining == 0 {
                    return None;
                }
                let length = remaining.min(u64::from(Segment::MAX_LENGTH));
                let segment = Segment::new(offset, length as u32);
                offset += length;
                remaining -= length;
                Some(segment)
            })
        })
        .collect();
    let mut chunks = dirty_ranges
        .ranges
        .iter()
        .flat_map(|range| {
            let len = range.length as usize;
            (0..len)
                .step_by(SPARSE_MEMORY_WRITE_CHUNK_SIZE)
                .map(move |offset| MemoryCopyRange {
                    host_address: range.base_host_virt_addr as u64 + offset as u64,
                    file_offset: range.image_offset as u64 + offset as u64,
                    len: (len - offset).min(SPARSE_MEMORY_WRITE_CHUNK_SIZE),
                })
        })
        .collect::<Vec<_>>();
    chunks.sort_unstable_by_key(|range| range.file_offset);
    let mut chunks = chunks.into_iter().peekable();
    let mut next_batch = || {
        let mut batch = Vec::new();
        let mut size = 0;
        while let Some(chunk) = chunks.peek() {
            if size + chunk.len > buffer_size {
                break;
            }
            let chunk = chunks.next().unwrap();
            size += chunk.len;
            batch.push(chunk);
        }
        (!batch.is_empty()).then_some(batch)
    };
    let Some(first) = next_batch() else {
        return Ok(());
    };
    let file = LocalFile::open_rw(upper_path, false)
        .with_context(|| format!("open sparse memory upper {}", upper_path.display()))
        .map_err(SandboxCaptureError::recoverable)?;
    if buffer_size == FIRECRACKER_DIRTY_PAGE_SIZE as usize {
        let mut buffer = vec![0; buffer_size];
        ProcessVmReader::new(firecracker_pid)
            .read_exact_remote(first[0].host_address, &mut buffer)
            .map_err(SandboxCaptureError::recoverable)?;
        write_memory_batch(&file, &first, &buffer)
            .await
            .map_err(SandboxCaptureError::terminal)?;
        checkpoint_sparse_index(&upper_path.with_extension("index"), sparse_ranges)
            .await
            .map_err(SandboxCaptureError::terminal)?;
        return Ok(());
    }
    let read_batch = |batch: Vec<MemoryCopyRange>, mut buffer: Vec<u8>| {
        tokio::task::spawn_blocking(move || {
            if buffer.is_empty() {
                buffer = vec![0; buffer_size];
            }
            let reader = ProcessVmReader::new(firecracker_pid);
            let len = batch.iter().map(|range| range.len).sum::<usize>();
            let contiguous_source = batch
                .windows(2)
                .all(|pair| pair[0].host_address + pair[0].len as u64 == pair[1].host_address);
            if contiguous_source {
                reader.read_exact_remote(batch[0].host_address, &mut buffer[..len])?;
            } else {
                let mut remote_iovs = batch
                    .iter()
                    .map(|range| nix::sys::uio::RemoteIoVec {
                        base: range.host_address as usize,
                        len: range.len,
                    })
                    .collect::<Vec<_>>();
                reader.read_exact_remote_vectored(&mut remote_iovs, &mut buffer[..len])?;
            }
            Ok::<_, anyhow::Error>((batch, buffer))
        })
    };
    let (mut batch, mut buffer) = read_batch(first, Vec::new())
        .await
        .context("join first dirty-memory read")
        .and_then(|result| result)
        .map_err(SandboxCaptureError::recoverable)?;
    let mut spare = Vec::new();
    while let Some(next) = next_batch() {
        let pending = read_batch(next, spare);
        let (written, read) = tokio::join!(write_memory_batch(&file, &batch, &buffer), pending);
        written.map_err(SandboxCaptureError::terminal)?;
        let next = read
            .context("join dirty-memory read")
            .and_then(|result| result)
            .map_err(SandboxCaptureError::terminal)?;
        spare = buffer;
        (batch, buffer) = next;
    }
    write_memory_batch(&file, &batch, &buffer)
        .await
        .map_err(SandboxCaptureError::terminal)?;
    checkpoint_sparse_index(&upper_path.with_extension("index"), sparse_ranges)
        .await
        .map_err(SandboxCaptureError::terminal)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use bytes::Bytes;
    use firecracker_client::models::DirtyMemoryRange;
    use overlaybd::index_file::open_file_ro;
    use overlaybd::layer_metadata::resolve_local_layer_path;
    use std::fs;
    use std::os::unix::fs::MetadataExt;
    #[tokio::test]
    async fn capture_resolves_relative_layers_from_the_opened_backing_path() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let global_config_path = &crate::cfg::ConfigManager::global_config()
            .memory_snapshot
            .overlaybd_global_config_path;
        let original = temp.path().join("original");
        let opened = temp.path().join("opened");
        for (directory, byte) in [(&original, 0x11), (&opened, 0x55)] {
            fs::create_dir(directory)?;
            let layer = directory.join("base.commit");
            prepare_sparse_memory_upper(&layer, 4096)?;
            let file = LocalFile::open_rw(&layer, false)?;
            overlaybd::index_file::write_sparse_upper(&file, 0, &[byte; 4096]).await?;
            open_file_rw(Arc::new(file), None)
                .await?
                .close_seal()
                .await?;
        }
        let config = original.join("image.json");
        fs::write(
            &config,
            br#"{"lowers":[{"file":"./base.commit"},{"dir":"./trace-layer"}],"accelerationLayer":true,"upper":{},"resultFile":"./reader-result.json","download":{"enable":true,"concurrency":3}}"#,
        )?;
        let actual = opened.join("image.json");
        std::os::unix::fs::symlink(&config, &actual)?;
        let mut upper_needs_sealing = false;
        let mut layers = crate::layer::load_layer_chain_from_config(&actual, None).await?;
        let (runtime_source, _) = crate::sandbox::ublk::load_runtime_source(&actual)?;
        assert_eq!(layers.layers.len(), 1);
        assert_eq!(runtime_source.lowers.len(), 1);
        assert!(!runtime_source.acceleration_layer);
        let snapshot = capture_memory_snapshot(
            Pid::this(),
            &DirtyMemoryRanges {
                page_size: 4096,
                memory_size: 4096,
                ranges: Vec::new(),
            },
            Some(&actual),
            &temp.path().join("snapshot"),
            global_config_path,
            &mut upper_needs_sealing,
            SnapshotPlacement::Local,
            &[],
            &mut layers,
            RuntimeMemoryBaseline::disabled(temp.path()),
        )
        .await?;
        assert!(!snapshot.image_config_path.exists());
        let paused = save_paused_memory(
            Pid::this(),
            &DirtyMemoryRanges {
                page_size: 4096,
                memory_size: 4096,
                ranges: Vec::new(),
            },
            Some(&actual),
            &temp.path().join("paused"),
            global_config_path,
            &[],
            &mut layers,
        )
        .await?;
        let paused_image = load_image_config(&paused.image_config_path)?;
        assert!(paused_image.download_override.is_none());
        assert!(paused_image.result_file.is_empty());
        fs::remove_dir_all(original)?;
        fs::remove_dir_all(opened)?;
        let image = snapshot.layers.to_runtime_config();
        assert!(image.download_override.is_none());
        let layer = open_file_ro(Arc::new(LocalFile::open_ro(&image.lowers[0].file)?)).await?;
        assert_eq!(layer.read_at(0, 4096).await?, vec![0x55; 4096]);
        Ok(())
    }

    #[test]
    fn dirty_ranges_to_segment_mappings_splits_large_ranges() {
        let first_chunk = Segment::MAX_LENGTH as i64 * OVERLAYBD_ALIGNMENT as i64;
        let dirty_ranges = DirtyMemoryRanges {
            page_size: 4096,
            memory_size: first_chunk + OVERLAYBD_ALIGNMENT as i64,
            ranges: vec![DirtyMemoryRange {
                base_host_virt_addr: 0x1000_0000,
                image_offset: 0,
                length: first_chunk + OVERLAYBD_ALIGNMENT as i64,
            }],
        };

        let (mappings, memory_size) =
            dirty_ranges_to_segment_mappings(&dirty_ranges).expect("convert mappings");

        assert_eq!(memory_size, dirty_ranges.memory_size as u64);
        assert_eq!(mappings.len(), 2);
        assert_eq!(mappings[0].offset(), 0);
        assert_eq!(mappings[0].length(), Segment::MAX_LENGTH);
        assert_eq!(mappings[0].moffset, 0x1000_0000 / OVERLAYBD_ALIGNMENT);
        assert_eq!(mappings[1].offset(), Segment::MAX_LENGTH as u64);
        assert_eq!(mappings[1].length(), 1);
        assert_eq!(
            mappings[1].moffset,
            0x1000_0000 / OVERLAYBD_ALIGNMENT + Segment::MAX_LENGTH as u64
        );
    }

    #[test]
    fn dirty_ranges_to_segment_mappings_rejects_non_4k_page_size() {
        let dirty_ranges = DirtyMemoryRanges {
            page_size: 2048,
            memory_size: FIRECRACKER_DIRTY_PAGE_SIZE as i64,
            ranges: Vec::new(),
        };

        let err = dirty_ranges_to_segment_mappings(&dirty_ranges).unwrap_err();
        assert!(
            err.to_string()
                .contains("dirty memory page_size must be 4096"),
            "{err:#}"
        );
    }

    #[test]
    fn dirty_ranges_to_segment_mappings_rejects_non_page_aligned_range() {
        let dirty_ranges = DirtyMemoryRanges {
            page_size: FIRECRACKER_DIRTY_PAGE_SIZE as i32,
            memory_size: FIRECRACKER_DIRTY_PAGE_SIZE as i64,
            ranges: vec![DirtyMemoryRange {
                base_host_virt_addr: 0x1000_0000,
                image_offset: 0,
                length: OVERLAYBD_ALIGNMENT as i64,
            }],
        };

        let err = dirty_ranges_to_segment_mappings(&dirty_ranges).unwrap_err();
        assert!(
            err.to_string()
                .contains("dirty range length 512 is not 4096-byte aligned"),
            "{err:#}"
        );
    }

    #[test]
    fn dirty_ranges_to_segment_mappings_rejects_overlaps() {
        let dirty_ranges = DirtyMemoryRanges {
            page_size: FIRECRACKER_DIRTY_PAGE_SIZE as i32,
            memory_size: (FIRECRACKER_DIRTY_PAGE_SIZE * 3) as i64,
            ranges: vec![
                DirtyMemoryRange {
                    base_host_virt_addr: 0x1000_0000,
                    image_offset: 0,
                    length: (FIRECRACKER_DIRTY_PAGE_SIZE * 2) as i64,
                },
                DirtyMemoryRange {
                    base_host_virt_addr: 0x2000_0000,
                    image_offset: FIRECRACKER_DIRTY_PAGE_SIZE as i64,
                    length: FIRECRACKER_DIRTY_PAGE_SIZE as i64,
                },
            ],
        };

        let err = dirty_ranges_to_segment_mappings(&dirty_ranges).unwrap_err();
        assert!(
            err.to_string()
                .contains("overlapping dirty memory destination ranges detected"),
            "{err:#}"
        );
    }

    #[tokio::test]
    async fn sparse_memory_pipeline_classifies_read_failures_after_completed_writes() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("upper.data");
        let size = SPARSE_MEMORY_WRITE_CHUNK_SIZE;
        prepare_sparse_memory_upper(&path, (size + 4096) as u64).unwrap();
        let mut backing = vec![0x67u8; size + 4096];
        let alignment = backing.as_ptr().align_offset(4096);
        let source = &mut backing[alignment..alignment + size];
        let mut ranges = DirtyMemoryRanges {
            page_size: 4096,
            memory_size: (size + 4096) as i64,
            ranges: vec![DirtyMemoryRange {
                base_host_virt_addr: 0,
                image_offset: size as i64,
                length: 4096,
            }],
        };
        let error = write_dirty_memory_to_sparse_upper(Pid::this(), &ranges, &path)
            .await
            .unwrap_err();
        assert!(!error.is_terminal());
        ranges.ranges.insert(
            0,
            DirtyMemoryRange {
                base_host_virt_addr: source.as_ptr() as i64,
                image_offset: 0,
                length: size as i64,
            },
        );
        let error = write_dirty_memory_to_sparse_upper(Pid::this(), &ranges, &path)
            .await
            .unwrap_err();
        assert!(error.is_terminal());
        assert_eq!(&std::fs::read(path).unwrap()[4096..4096 + size], source);
    }

    #[tokio::test]
    async fn sparse_memory_pipeline_preserves_multiple_batches_and_holes() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("upper.data");
        let mib = 1024 * 1024;
        let data_len = 10 * mib + 4096;
        prepare_sparse_memory_upper(&path, 32 * mib as u64).unwrap();
        let mut backing = vec![0u8; data_len + 4096];
        let alignment = backing.as_ptr().align_offset(4096);
        let source = &mut backing[alignment..alignment + data_len];
        source[..2 * mib].fill(0x51);
        source[2 * mib..].fill(0xA7);
        let ranges = DirtyMemoryRanges {
            page_size: 4096,
            memory_size: 32 * mib as i64,
            ranges: vec![
                DirtyMemoryRange {
                    base_host_virt_addr: source.as_ptr() as i64,
                    image_offset: 0,
                    length: (2 * mib) as i64,
                },
                DirtyMemoryRange {
                    base_host_virt_addr: source[2 * mib..].as_ptr() as i64,
                    image_offset: (8 * mib) as i64,
                    length: (8 * mib + 4096) as i64,
                },
            ],
        };
        write_dirty_memory_to_sparse_upper(Pid::this(), &ranges, &path)
            .await
            .unwrap();
        let output = std::fs::read(&path).unwrap();
        assert_eq!(&output[4096..4096 + 2 * mib], &source[..2 * mib]);
        assert!(output[4096 + 2 * mib..4096 + 8 * mib]
            .iter()
            .all(|byte| *byte == 0));
        assert_eq!(
            &output[4096 + 8 * mib..4096 + 16 * mib + 4096],
            &source[2 * mib..]
        );
        let allocated = std::fs::metadata(&path).unwrap().blocks();
        assert!(allocated * 512 < 16 * mib as u64);
        source[..4096].fill(0x33);
        let overwrite = DirtyMemoryRanges {
            ranges: vec![DirtyMemoryRange {
                base_host_virt_addr: source.as_ptr() as i64,
                image_offset: 0,
                length: 4096,
            }],
            ..ranges
        };
        write_dirty_memory_to_sparse_upper(Pid::this(), &overwrite, &path)
            .await
            .unwrap();
        let updated = std::fs::read(&path).unwrap();
        assert_eq!(&updated[4096..8192], &[0x33; 4096]);
        assert_eq!(&updated[8192..], &output[8192..]);
        assert_eq!(std::fs::metadata(&path).unwrap().blocks(), allocated);
        let data: Arc<dyn VirtualFile> = Arc::new(LocalFile::open_rw(&path, false).unwrap());
        let index: Arc<dyn VirtualFile> =
            Arc::new(LocalFile::open_rw(path.with_extension("index"), false).unwrap());
        let reopened = open_file_rw(data, Some(index)).await.unwrap();
        assert_eq!(reopened.read_at(0, 4096).await.unwrap(), vec![0x33; 4096]);
        assert!(reopened
            .read_at(4 * mib as u64, 4096)
            .await
            .unwrap()
            .iter()
            .all(|byte| *byte == 0));
    }

    #[tokio::test]
    async fn repeated_snapshots_preserve_the_fixed_base_and_previous_snapshots() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let global_config_path = &crate::cfg::ConfigManager::global_config()
            .memory_snapshot
            .overlaybd_global_config_path;
        let runtime = temp.path().join("runtime");
        fs::create_dir(&runtime)?;
        let mut upper_needs_sealing = true;
        let mut layers = LayerChain::default();
        let mut allocation = vec![0u8; 8192];
        let offset = (4096 - allocation.as_ptr() as usize % 4096) % 4096;
        let page = &mut allocation[offset..offset + 4096];
        page.fill(0x5a);
        let mut dirty = DirtyMemoryRanges {
            page_size: 4096,
            memory_size: 8192,
            ranges: vec![DirtyMemoryRange {
                base_host_virt_addr: page.as_ptr() as i64,
                image_offset: 0,
                length: 4096,
            }],
        };
        let paused = save_paused_memory(
            Pid::this(),
            &dirty,
            None,
            &runtime,
            global_config_path,
            &[],
            &mut layers,
        )
        .await?;
        let clean = DirtyMemoryRanges {
            ranges: Vec::new(),
            ..dirty.clone()
        };
        let config = paused.image_config_path;
        let upper = runtime.join("mem_overlaybd/upper.data");
        let first_image = capture_memory_snapshot(
            Pid::this(),
            &clean,
            Some(&config),
            &temp.path().join("first"),
            global_config_path,
            &mut upper_needs_sealing,
            SnapshotPlacement::Local,
            &[],
            &mut layers,
            RuntimeMemoryBaseline::disabled(&runtime),
        )
        .await?
        .layers
        .to_runtime_config();
        page.fill(0xa5);
        dirty.ranges[0].image_offset = 4096;
        let second_image = capture_memory_snapshot(
            Pid::this(),
            &dirty,
            Some(&config),
            &temp.path().join("second"),
            global_config_path,
            &mut upper_needs_sealing,
            SnapshotPlacement::Local,
            &[],
            &mut layers,
            RuntimeMemoryBaseline::disabled(&runtime),
        )
        .await?
        .layers
        .to_runtime_config();
        let first_layer: Arc<dyn VirtualFile> = Arc::new(LocalFile::open_ro(
            &first_image.lowers.last().unwrap().file,
        )?);
        let second_layer: Arc<dyn VirtualFile> = Arc::new(LocalFile::open_ro(
            &second_image.lowers.last().unwrap().file,
        )?);
        let first_layer = open_file_ro(first_layer).await?;
        let second_layer = open_file_ro(second_layer).await?;
        assert_eq!(first_layer.read_at(0, 4096).await?, vec![0x5a; 4096]);
        assert_eq!(second_layer.read_at(4096, 4096).await?, vec![0xa5; 4096]);
        let runtime_image = load_image_config(&config)?;
        assert_eq!(Path::new(&runtime_image.upper.data), upper);
        assert_eq!(runtime_image.lowers.len(), 1);

        for cycle in 0..3 {
            let changes = if cycle == 0 { &clean } else { &dirty };
            save_paused_memory(
                Pid::this(),
                changes,
                Some(&config),
                &runtime,
                global_config_path,
                &[],
                &mut layers,
            )
            .await?;
            upper_needs_sealing = true;
            page.fill(cycle as u8);
            let output = temp.path().join(format!("capture-{cycle}"));
            capture_memory_snapshot(
                Pid::this(),
                changes,
                Some(&config),
                &output,
                global_config_path,
                &mut upper_needs_sealing,
                if cycle % 2 == 0 {
                    SnapshotPlacement::Local
                } else {
                    SnapshotPlacement::Distributed
                },
                &[],
                &mut layers,
                RuntimeMemoryBaseline::disabled(&runtime),
            )
            .await?;
            fs::remove_dir_all(output)?;

            let image = load_image_config(&config)?;
            assert_eq!(image.lowers.len(), cycle + 1);
            let retained: Vec<_> = image
                .lowers
                .iter()
                .filter_map(resolve_local_layer_path)
                .collect();
            let mut directories = vec![runtime.clone()];
            while let Some(directory) = directories.pop() {
                for entry in fs::read_dir(directory)? {
                    let path = entry?.path();
                    if path.is_dir() {
                        assert!(
                            fs::read_dir(&path)?.next().is_some(),
                            "empty directory: {}",
                            path.display()
                        );
                        directories.push(path);
                    } else if path != config
                        && path != upper
                        && path != Path::new(&image.upper.index)
                    {
                        assert!(
                            retained.contains(&path),
                            "unowned memory file: {}",
                            path.display()
                        );
                    }
                }
            }
        }
        fs::remove_dir_all(runtime)?;
        let first_layer = open_file_ro(Arc::new(LocalFile::open_ro(
            &first_image.lowers.last().unwrap().file,
        )?))
        .await?;
        let second_layer = open_file_ro(Arc::new(LocalFile::open_ro(
            &second_image.lowers.last().unwrap().file,
        )?))
        .await?;
        assert_eq!(first_layer.read_at(0, 4096).await?, vec![0x5a; 4096]);
        assert_eq!(second_layer.read_at(4096, 4096).await?, vec![0xa5; 4096]);
        Ok(())
    }

    struct FailingSource;

    #[async_trait]
    impl VirtualFile for FailingSource {
        async fn read_at(&self, _offset: u64, _len: usize) -> Result<Bytes> {
            anyhow::bail!("injected memory source read failure")
        }

        async fn write_at(&self, _offset: u64, _data: &[u8]) -> Result<usize> {
            anyhow::bail!("injected memory source write failure")
        }

        async fn size(&self) -> Result<u64> {
            Ok(OVERLAYBD_ALIGNMENT)
        }
    }

    fn one_page_mapping() -> Vec<SegmentMapping> {
        vec![SegmentMapping::new(0, 1, 0, false, 0)]
    }

    #[tokio::test]
    async fn memory_layer_write_failure_removes_temp_and_preserves_final() {
        let temp = tempfile::tempdir().expect("tempdir");
        let output = temp.path().join("overlaybd.commit");
        let lower_tmp = output.with_extension("commit.tmp");
        let existing = b"existing final";
        tokio::fs::write(&output, existing)
            .await
            .expect("write existing final");
        let source: Arc<dyn VirtualFile> = Arc::new(FailingSource);
        write_virtual_file_memory_layer(
            &[source],
            &one_page_mapping(),
            OVERLAYBD_ALIGNMENT,
            temp.path(),
            false,
        )
        .await
        .expect_err("copy failure should be returned");

        assert!(!lower_tmp.exists());
        assert_eq!(
            tokio::fs::read(&output).await.expect("read final"),
            existing
        );
    }

    struct AlignedPage {
        buf: Vec<u8>,
        offset: usize,
    }

    impl AlignedPage {
        fn new(byte: u8) -> Self {
            let mut buf = vec![0u8; 4096 * 2];
            let offset = buf.as_ptr().align_offset(4096);
            buf[offset..offset + 4096].fill(byte);
            Self { buf, offset }
        }

        fn fill(&mut self, byte: u8) {
            self.buf[self.offset..self.offset + 4096].fill(byte);
        }

        fn ptr(&self) -> i64 {
            self.buf[self.offset..].as_ptr() as i64
        }
    }

    fn dirty_ranges(memory_size: i64, ranges: &[(i64, i64, i64)]) -> DirtyMemoryRanges {
        DirtyMemoryRanges {
            page_size: 4096,
            memory_size,
            ranges: ranges
                .iter()
                .map(|&(hva, off, len)| DirtyMemoryRange {
                    base_host_virt_addr: hva,
                    image_offset: off,
                    length: len,
                })
                .collect(),
        }
    }

    async fn seal_sparse_test_layer(path: &Path, memory_size: u64, byte: u8) -> Result<uuid::Uuid> {
        prepare_sparse_memory_upper(path, memory_size)?;
        let file = LocalFile::open_rw(path, false)?;
        overlaybd::index_file::write_sparse_upper(&file, 0, &[byte; 4096]).await?;
        let index_path = path.with_extension("index");
        checkpoint_sparse_index(
            &index_path,
            vec![Segment::new(0, (4096 / OVERLAYBD_ALIGNMENT) as u32)],
        )
        .await?;
        let rw = open_file_rw(
            Arc::new(file),
            Some(Arc::new(LocalFile::open_rw(&index_path, false)?)),
        )
        .await?;
        let uuid = rw.get_uuid(0)?;
        rw.close_seal().await?;
        fs::remove_file(index_path)?;
        Ok(uuid)
    }

    async fn open_chain_ro(chain: &LayerChain) -> Result<overlaybd::index_file::LSMTReadOnlyFile> {
        let files: Vec<Arc<dyn VirtualFile>> = chain
            .layers
            .iter()
            .map(|l| {
                Arc::new(LocalFile::open_ro(l.path().unwrap()).unwrap()) as Arc<dyn VirtualFile>
            })
            .collect();
        overlaybd::index_file::open_files_ro(&files).await
    }

    async fn capture_test_memory(
        dirty: &DirtyMemoryRanges,
        base_config: Option<&Path>,
        snap_dir: &Path,
        placement: SnapshotPlacement,
        layers: &mut LayerChain,
        baseline: RuntimeMemoryBaseline<'_>,
    ) -> Result<SnapshotImageArtifacts> {
        let global_cfg = crate::cfg::ConfigManager::global_config()
            .memory_snapshot
            .overlaybd_global_config_path
            .clone();
        let mut upper_needs_sealing = false;
        capture_memory_snapshot(
            Pid::this(),
            dirty,
            base_config,
            snap_dir,
            &global_cfg,
            &mut upper_needs_sealing,
            placement,
            &[],
            layers,
            baseline,
        )
        .await
    }

    #[tokio::test]
    async fn advancing_local_snapshots_chain_deltas_survive_deletion_and_reclaim_on_publish(
    ) -> Result<()> {
        let temp = tempfile::tempdir()?;
        let runtime = temp.path().join("runtime");
        let runtime_mem = runtime.join("mem_overlaybd");
        fs::create_dir_all(&runtime_mem)?;

        let ref_layer_path = runtime_mem.join("referenced-base.commit");
        seal_sparse_test_layer(&ref_layer_path, 4096 * 4, 0x77).await?;
        let mut layers = LayerChain::from(vec![LayerSource::Referenced {
            reference: crate::layer::LayerRef::Managed(crate::layer::ManagedLayerRef {
                digest: "sha256:0000000000000000000000000000000000000000000000000000000000000001"
                    .to_string(),
                size: fs::metadata(&ref_layer_path)?.len(),
                uuid: None,
            }),
            local_file: Some(ref_layer_path),
        }]);
        let mut page = AlignedPage::new(0x11);

        // Snap 1 advances runtime baseline; deleting snap1 dir must not break runtime baseline.
        let snap1_dir = temp.path().join("snap1");
        capture_test_memory(
            &dirty_ranges(4096 * 4, &[(page.ptr(), 4096, 4096)]),
            None,
            &snap1_dir,
            SnapshotPlacement::Local,
            &mut layers,
            RuntimeMemoryBaseline::advancing(&runtime),
        )
        .await?;
        fs::remove_dir_all(&snap1_dir)?;
        assert_eq!(layers.layers.len(), 2);

        // Stale non-live `runtime/mem_image.json` must be dropped when advancing snap2.
        let stale_pause_cfg = runtime.join("mem_image.json");
        fs::write(
            &stale_pause_cfg,
            r#"{"lowers":[],"upper":{"data":"stale"}}"#,
        )?;
        page.fill(0x22);
        let snap2 = capture_test_memory(
            &dirty_ranges(4096 * 4, &[(page.ptr(), 8192, 4096)]),
            None,
            &temp.path().join("snap2"),
            SnapshotPlacement::Local,
            &mut layers,
            RuntimeMemoryBaseline::advancing(&runtime),
        )
        .await?;
        assert!(!stale_pause_cfg.exists());
        assert_eq!((snap2.layers.layers.len(), layers.layers.len()), (3, 3));
        let sparse_delta1 = layers.layers[1].path().expect("delta1 path").to_path_buf();
        assert!(sparse_delta1.starts_with(&runtime_mem) && sparse_delta1.exists());

        // Cumulative fallback (advance = false) must not advance runtime baseline.
        page.fill(0x33);
        let snap3 = capture_test_memory(
            &dirty_ranges(4096 * 4, &[(page.ptr(), 12288, 4096)]),
            None,
            &temp.path().join("snap3"),
            SnapshotPlacement::Local,
            &mut layers,
            RuntimeMemoryBaseline::disabled(&runtime),
        )
        .await?;
        assert_eq!((snap3.layers.layers.len(), layers.layers.len()), (4, 3));

        // Distributed publish converts & reclaims runtime sparse deltas.
        let external_config = temp.path().join("source-snap/mem_image.json");
        fs::create_dir(external_config.parent().unwrap())?;
        fs::write(
            &external_config,
            r#"{"lowers":[{"file":"./base.commit"}],"upper":{}}"#,
        )?;
        capture_test_memory(
            &dirty_ranges(4096 * 4, &[]),
            Some(&external_config),
            &temp.path().join("snap4-dist"),
            SnapshotPlacement::Distributed,
            &mut layers,
            RuntimeMemoryBaseline::disabled(&runtime),
        )
        .await?;
        assert!(!sparse_delta1.exists());

        // Exported snapshots remain readable after runtime removal.
        fs::remove_dir_all(&runtime)?;
        let ro2 = open_chain_ro(&snap2.layers).await?;
        assert_eq!(ro2.read_at(0, 4096).await?.as_ref(), &[0x77; 4096]);
        assert_eq!(ro2.read_at(4096, 4096).await?.as_ref(), &[0x11; 4096]);
        assert_eq!(ro2.read_at(8192, 4096).await?.as_ref(), &[0x22; 4096]);
        let ro3 = open_chain_ro(&snap3.layers).await?;
        assert_eq!(ro3.read_at(12288, 4096).await?.as_ref(), &[0x33; 4096]);
        Ok(())
    }

    #[tokio::test]
    async fn capture_memory_snapshot_disabled_clear_preserves_rc1_behavior() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let external_dir = temp.path().join("external");
        fs::create_dir_all(&external_dir)?;
        let base_path = external_dir.join("base.commit");
        let base_uuid = seal_sparse_test_layer(&base_path, 4096 * 2, 0x44).await?;

        let mut layers = LayerChain::from(vec![LayerSource::File(LayerFile::sealed_sparse(
            base_path.clone(),
            base_uuid,
        ))]);
        let page = AlignedPage::new(0x99);
        let dirty = dirty_ranges(4096 * 2, &[(page.ptr(), 4096, 4096)]);

        for (name, placement) in [
            ("local-snap", SnapshotPlacement::Local),
            ("dist-snap", SnapshotPlacement::Distributed),
        ] {
            let snap = capture_test_memory(
                &dirty,
                None,
                &temp.path().join(name),
                placement,
                &mut layers,
                RuntimeMemoryBaseline::disabled(temp.path()),
            )
            .await?;
            assert_eq!((snap.layers.layers.len(), layers.layers.len()), (2, 1));
            assert_eq!(layers.layers[0].path(), Some(base_path.as_path()));
            assert!(!temp.path().join("mem_overlaybd").exists());
        }
        Ok(())
    }

    async fn read_paused_image_page(config_path: &Path, offset: u64) -> Result<Vec<u8>> {
        let image = load_image_config(config_path)?;
        let lower_files: Vec<Arc<dyn VirtualFile>> = image
            .lowers
            .iter()
            .map(|lower| {
                let path = resolve_local_layer_path(lower).expect("local lower path");
                Arc::new(LocalFile::open_ro(path).expect("open lower")) as Arc<dyn VirtualFile>
            })
            .collect();
        let lowers = overlaybd::index_file::open_files_ro(&lower_files).await?;
        let upper_data: Arc<dyn VirtualFile> =
            Arc::new(LocalFile::open_rw(&image.upper.data, false)?);
        let upper_index: Arc<dyn VirtualFile> =
            Arc::new(LocalFile::open_rw(&image.upper.index, false)?);
        let upper = open_file_rw(upper_data, Some(upper_index)).await?;
        let stacked = overlaybd::index_file::stack_files(&upper, &lowers, false).await?;
        Ok(stacked.read_at(offset, 4096).await?.to_vec())
    }

    #[tokio::test]
    async fn live_paused_upper_does_not_shadow_advanced_local_clear_lower() -> Result<()> {
        let global_cfg = &crate::cfg::ConfigManager::global_config()
            .memory_snapshot
            .overlaybd_global_config_path;

        for mark_upper_for_sealing in [true, false] {
            let temp = tempfile::tempdir()?;
            let runtime = temp.path().join("runtime");
            fs::create_dir(&runtime)?;
            let mut layers = LayerChain::default();
            let mut page = AlignedPage::new(0x11);
            let page0_dirty = dirty_ranges(8192, &[(page.ptr(), 0, 4096)]);
            let empty_dirty = dirty_ranges(8192, &[]);

            let paused = save_paused_memory(
                Pid::this(),
                &page0_dirty,
                None,
                &runtime,
                global_cfg,
                &[],
                &mut layers,
            )
            .await?;
            let live_config = paused.image_config_path;
            let mut upper_needs_sealing = true;

            capture_memory_snapshot(
                Pid::this(),
                &empty_dirty,
                Some(&live_config),
                &temp.path().join("snap-init"),
                global_cfg,
                &mut upper_needs_sealing,
                SnapshotPlacement::Local,
                &[],
                &mut layers,
                RuntimeMemoryBaseline::advancing(&runtime),
            )
            .await?;

            // Pause writes 0x22 to live upper, then VM resumes in-place on persistence failure.
            page.fill(0x22);
            save_paused_memory(
                Pid::this(),
                &page0_dirty,
                Some(&live_config),
                &runtime,
                global_cfg,
                &[],
                &mut layers,
            )
            .await?;
            upper_needs_sealing = mark_upper_for_sealing;

            // Guest writes 0x33 and captures an advancing Local CLEAR snapshot.
            page.fill(0x33);
            let local_snap = capture_memory_snapshot(
                Pid::this(),
                &page0_dirty,
                Some(&live_config),
                &temp.path().join("snap-clear"),
                global_cfg,
                &mut upper_needs_sealing,
                SnapshotPlacement::Local,
                &[],
                &mut layers,
                RuntimeMemoryBaseline::advancing(&runtime),
            )
            .await?;
            let snap_ro = open_chain_ro(&local_snap.layers).await?;
            assert_eq!(snap_ro.read_at(0, 4096).await?.as_ref(), &[0x33; 4096]);

            // Subsequent clean pause must read back 0x33, not stale 0x22 from upper.
            save_paused_memory(
                Pid::this(),
                &empty_dirty,
                Some(&live_config),
                &runtime,
                global_cfg,
                &[],
                &mut layers,
            )
            .await?;
            assert_eq!(
                read_paused_image_page(&live_config, 0).await?,
                vec![0x33; 4096],
                "mark_upper_for_sealing={mark_upper_for_sealing}"
            );
        }
        Ok(())
    }
}

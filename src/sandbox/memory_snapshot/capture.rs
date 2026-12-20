//! Save paused memory and capture independent OverlayBD memory snapshots.
use super::{
    commit_memory_upper, prepare_sparse_memory_upper, remove_replaced_memory_layers,
    write_virtual_file_memory_layer, DirtyMemoryRange, DirtyMemoryRanges, OVERLAYBD_ALIGNMENT,
};
use crate::cfg::SnapshotPublishCompressionConfig;
use crate::layer::{LayerChain, LayerSource};
use crate::sandbox::overlaybd_snapshot::{
    record_sealed_upper_size, rewrite_lowers_with_prefix, rewrite_lowers_with_runtime_roots,
    runtime_owned_roots_for_live_config, write_image_config,
};
use crate::sandbox::process_vm_reader::ProcessVmReader;
use crate::sandbox::{SandboxCaptureError, SandboxCaptureResult};
use crate::snapshot::SnapshotImageArtifacts;
use crate::snapshot::SnapshotPlacement;
use anyhow::{ensure, Context, Result};
use nix::unistd::Pid;
use overlaybd::backend::local::LocalFile;
use overlaybd::config::{load_image_config, OverlaybdCompactOutput, UpperConfig, UpperMode};
use overlaybd::format::NO_PHYSICAL_OFFSET;
use overlaybd::index::{Segment, SegmentMapping};
use overlaybd::index_file::{checkpoint_sparse_index_with_zeros, open_file_rw};
use overlaybd::layer::{export_sparse_layer, LayerFile};
use overlaybd::virtual_file::VirtualFile;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::NamedTempFile;

const DIRTY_PAGE_SIZE: u64 = 4096;
const SPARSE_MEMORY_WRITE_CHUNK_SIZE: usize = 4 * 1024 * 1024;
const PAGEMAP_PRESENT_OR_SWAPPED: u64 = (1 << 63) | (1 << 62);
const PAGEMAP_BATCH_PAGES: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum VmaKind {
    /// Private anonymous mapping: `!present && !swapped` reads back as zeros.
    AnonPrivate,
    /// Private file/device-backed mapping (e.g. `rw-p /dev/ublkbN`):
    /// `!present && !swapped` reverts to the backing lower layer.
    FilePrivate,
    /// Anything else (shared, unreadable, or unmapped): fail safe and read.
    Other,
}

#[derive(Clone, Copy, Debug)]
struct VmaEntry {
    start: u64,
    end: u64,
    kind: VmaKind,
}

fn parse_proc_maps(pid: Pid) -> Option<Vec<VmaEntry>> {
    let text = std::fs::read_to_string(format!("/proc/{}/maps", pid.as_raw())).ok()?;
    let mut entries = Vec::new();
    for line in text.lines() {
        let mut fields = line.split_whitespace();
        let Some(addr_range) = fields.next() else {
            continue;
        };
        let Some(perms) = fields.next() else {
            continue;
        };
        let _offset = fields.next();
        let Some(dev) = fields.next() else {
            continue;
        };
        let Some(inode) = fields.next() else {
            continue;
        };
        let path = fields.next().unwrap_or("");
        let Some((s, e)) = addr_range.split_once('-') else {
            continue;
        };
        let (Ok(start), Ok(end)) = (u64::from_str_radix(s, 16), u64::from_str_radix(e, 16)) else {
            continue;
        };
        let readable = perms.starts_with('r');
        let private = perms.ends_with('p');
        let kind = if !readable || !private {
            VmaKind::Other
        } else if dev == "00:00"
            && inode == "0"
            && (path.is_empty() || path.starts_with("[anon:"))
        {
            VmaKind::AnonPrivate
        } else if dev != "00:00" && !path.is_empty() && !path.starts_with('[') {
            VmaKind::FilePrivate
        } else {
            VmaKind::Other
        };
        entries.push(VmaEntry { start, end, kind });
    }
    entries.sort_unstable_by_key(|entry| entry.start);
    Some(entries)
}

fn classify_vma(vmas: &[VmaEntry], addr: u64) -> VmaKind {
    let idx = vmas.partition_point(|entry| entry.end <= addr);
    vmas.get(idx)
        .filter(|entry| entry.start <= addr && addr < entry.end)
        .map(|entry| entry.kind)
        .unwrap_or(VmaKind::Other)
}

fn push_coalesced_range(out: &mut Vec<DirtyMemoryRange>, next: DirtyMemoryRange) {
    if let Some(last) = out.last_mut() {
        if last.base_host_virt_addr + last.length == next.base_host_virt_addr
            && last.image_offset + last.length == next.image_offset
        {
            last.length += next.length;
            return;
        }
    }
    out.push(next);
}

/// Partition KVM dirty ranges using `/proc/<pid>/maps` + `/proc/<pid>/pagemap`
/// so pages reclaimed by `free_page_reporting` (`MADV_DONTNEED`) are never
/// re-faulted as zeros by `process_vm_readv` and persisted to disk:
/// - resident or swapped pages stay in `resident_dirty` (copied normally);
/// - non-present pages in `AnonPrivate` VMAs go to `zero_ranges` (emitted as
///   unbacked `SegmentMapping::zeroed` so lower-layer data is masked by zeros);
/// - non-present pages in `FilePrivate` VMAs (e.g. `/dev/ublkb*`) are skipped
///   only when `allow_skip_file_backed` guarantees the live backing still
///   matches the destination baseline; otherwise they stay in `resident_dirty`
///   so we re-read the backing page rather than exposing a newer snapshot delta;
/// - unmapped or unreadable VMAs stay in `resident_dirty` (fail safe / preserve `EFAULT`).
fn split_resident_and_zero_ranges(
    vmm_pid: Pid,
    dirty_ranges: &DirtyMemoryRanges,
    allow_skip_file_backed: bool,
) -> (DirtyMemoryRanges, Vec<DirtyMemoryRange>) {
    use std::os::unix::fs::FileExt;

    if dirty_ranges.page_size != DIRTY_PAGE_SIZE || dirty_ranges.ranges.is_empty() {
        return (dirty_ranges.clone(), Vec::new());
    }
    let Some(vmas) = parse_proc_maps(vmm_pid) else {
        return (dirty_ranges.clone(), Vec::new());
    };
    let Ok(pagemap) = std::fs::File::open(format!("/proc/{}/pagemap", vmm_pid.as_raw())) else {
        return (dirty_ranges.clone(), Vec::new());
    };

    let mut resident = Vec::with_capacity(dirty_ranges.ranges.len());
    let mut zeros = Vec::new();
    let mut buf = vec![0u8; PAGEMAP_BATCH_PAGES * 8];

    for range in &dirty_ranges.ranges {
        if range.length == 0
            || range.base_host_virt_addr % DIRTY_PAGE_SIZE != 0
            || range.image_offset % DIRTY_PAGE_SIZE != 0
            || range.length % DIRTY_PAGE_SIZE != 0
        {
            resident.push(range.clone());
            continue;
        }
        let total_pages = (range.length / DIRTY_PAGE_SIZE) as usize;
        let mut page_idx = 0usize;
        while page_idx < total_pages {
            let chunk_pages = (total_pages - page_idx).min(PAGEMAP_BATCH_PAGES);
            let chunk_hva = range.base_host_virt_addr + page_idx as u64 * DIRTY_PAGE_SIZE;
            let chunk_off = range.image_offset + page_idx as u64 * DIRTY_PAGE_SIZE;
            let pm_off = (chunk_hva / DIRTY_PAGE_SIZE) * 8;
            let bytes = &mut buf[..chunk_pages * 8];
            if pagemap.read_exact_at(bytes, pm_off).is_err() {
                push_coalesced_range(
                    &mut resident,
                    DirtyMemoryRange {
                        base_host_virt_addr: chunk_hva,
                        image_offset: chunk_off,
                        length: chunk_pages as u64 * DIRTY_PAGE_SIZE,
                    },
                );
                page_idx += chunk_pages;
                continue;
            }
            for (i, entry_bytes) in bytes.chunks_exact(8).enumerate() {
                let entry = u64::from_ne_bytes(entry_bytes.try_into().unwrap());
                let hva = chunk_hva + i as u64 * DIRTY_PAGE_SIZE;
                let off = chunk_off + i as u64 * DIRTY_PAGE_SIZE;
                if (entry & PAGEMAP_PRESENT_OR_SWAPPED) != 0 {
                    push_coalesced_range(
                        &mut resident,
                        DirtyMemoryRange {
                            base_host_virt_addr: hva,
                            image_offset: off,
                            length: DIRTY_PAGE_SIZE,
                        },
                    );
                } else {
                    match classify_vma(&vmas, hva) {
                        VmaKind::AnonPrivate => push_coalesced_range(
                            &mut zeros,
                            DirtyMemoryRange {
                                base_host_virt_addr: hva,
                                image_offset: off,
                                length: DIRTY_PAGE_SIZE,
                            },
                        ),
                        VmaKind::FilePrivate if allow_skip_file_backed => {
                            // Live backing matches the destination baseline; omit from delta.
                        }
                        VmaKind::FilePrivate | VmaKind::Other => push_coalesced_range(
                            &mut resident,
                            DirtyMemoryRange {
                                base_host_virt_addr: hva,
                                image_offset: off,
                                length: DIRTY_PAGE_SIZE,
                            },
                        ),
                    }
                }
            }
            page_idx += chunk_pages;
        }
    }

    (
        DirtyMemoryRanges {
            page_size: dirty_ranges.page_size,
            memory_size: dirty_ranges.memory_size,
            ranges: resident,
        },
        zeros,
    )
}

async fn split_dirty_ranges_blocking(
    vmm_pid: Pid,
    dirty_ranges: &DirtyMemoryRanges,
    allow_skip_file_backed: bool,
) -> Result<(DirtyMemoryRanges, Vec<DirtyMemoryRange>)> {
    if dirty_ranges.ranges.is_empty() {
        return Ok((dirty_ranges.clone(), Vec::new()));
    }
    let input = dirty_ranges.clone();
    tokio::task::spawn_blocking(move || {
        split_resident_and_zero_ranges(vmm_pid, &input, allow_skip_file_backed)
    })
    .await
    .context("join dirty memory pagemap scan task")
}

fn ranges_to_segments(ranges: &[DirtyMemoryRange]) -> Vec<Segment> {
    ranges
        .iter()
        .flat_map(|range| {
            let mut offset = range.image_offset / OVERLAYBD_ALIGNMENT;
            let mut remaining = range.length / OVERLAYBD_ALIGNMENT;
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
        .collect()
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn save_paused_memory(
    pid: Pid,
    dirty: &DirtyMemoryRanges,
    base_image_config_path: Option<&Path>,
    runtime_dir: &Path,
    overlaybd_global_config_path: &Path,
    owned_roots: &[PathBuf],
    base_layers: &mut LayerChain,
    file_backing_matches_baseline: bool,
) -> SandboxCaptureResult<crate::sandbox::OverlaybdConfig> {
    let config_path = runtime_dir.join("mem_image.json");
    if config_path.exists() {
        let image = load_image_config(&config_path)?;
        let upper = if image.upper.data.is_empty() {
            runtime_dir.join("mem_overlaybd/upper.data")
        } else {
            PathBuf::from(&image.upper.data)
        };
        write_dirty_memory_to_sparse_upper(pid, dirty, &upper, file_backing_matches_baseline)
            .await?;
    } else {
        let upper = runtime_dir.join("mem_overlaybd/upper.data");
        tokio::fs::create_dir_all(upper.parent().unwrap())
            .await
            .context("prepare memory upper")?;
        prepare_sparse_memory_upper(&upper, dirty.memory_size)?;
        // This new file is not backing the running VM.
        write_dirty_memory_to_sparse_upper(pid, dirty, &upper, file_backing_matches_baseline)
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
            OverlaybdCompactOutput::Raw,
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MemoryCaptureMode {
    /// Ephemeral fork or default Local snapshot: minimize VM pause time with
    /// double-buffered sparse writes (no compression or digest).
    Sparse,
    /// Precompressed Local snapshot: write publication-ready encoded dense
    /// layers with digests so promotion skips re-encoding and staging writes,
    /// while keeping any paused sparse lowers deferred until promotion.
    LocalPrecompressed,
    /// Distributed snapshot: write publication-ready encoded dense layers with
    /// digests and eagerly export any paused sparse lowers.
    Distributed,
}

impl MemoryCaptureMode {
    pub(crate) fn for_snapshot(
        placement: SnapshotPlacement,
        compression: &SnapshotPublishCompressionConfig,
    ) -> Self {
        match placement {
            SnapshotPlacement::Distributed => Self::Distributed,
            SnapshotPlacement::Local if compression.enabled && compression.precompress_local => {
                Self::LocalPrecompressed
            }
            SnapshotPlacement::Local => Self::Sparse,
        }
    }
}

fn canonical_or_owned(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

/// Replaced runtime memory layers whose filesystem unlink can run after the
/// parent VM resumes rather than inside the `pause -> resume` critical section.
#[derive(Debug, Clone)]
pub(crate) struct DeferredMemoryLayerReclaim {
    pub(crate) anchor_config_path: PathBuf,
    pub(crate) previous: Vec<PathBuf>,
    pub(crate) retained: LayerChain,
}

impl DeferredMemoryLayerReclaim {
    pub(crate) async fn execute(self) {
        remove_replaced_memory_layers(&self.anchor_config_path, &self.previous, &self.retained)
            .await;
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

/// Promote newly produced snapshot suffix layers into a fresh
/// `runtime_dir/mem_overlaybd/memory-base-*` staging directory while keeping
/// the unchanged prefix already owned by `base_layers`. Any error or async
/// cancellation before `staging.keep()` drops the `TempDir`, leaving the prior
/// baseline intact.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn advance_runtime_memory_baseline(
    runtime_dir: &Path,
    live_config_path: Option<&Path>,
    snapshot_dir: &Path,
    snapshot_layers: &LayerChain,
    kept_prefix_len: usize,
    base_layers: &mut LayerChain,
    virtual_size: Option<u64>,
    deferred_reclaims: Option<&mut Vec<DeferredMemoryLayerReclaim>>,
) -> Result<()> {
    let kept = kept_prefix_len.min(base_layers.layers.len());
    let snapshot_root = canonical_or_owned(snapshot_dir);
    let mut next = LayerChain {
        layers: Vec::with_capacity(snapshot_layers.layers.len()),
        managed_repo_blob_url: snapshot_layers.managed_repo_blob_url.clone(),
    };
    next.layers
        .extend(base_layers.layers[..kept].iter().cloned());
    next.layers
        .extend(snapshot_layers.layers[kept..].iter().cloned());

    let mut pending = Vec::new();
    for (index, layer) in next.layers.iter().enumerate().skip(kept) {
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

    let mut previous: Vec<_> = base_layers.layers[kept..]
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
/// An already-resumed paused upper is sealed once. Returns the captured memory
/// artifacts plus `Some(kept_prefix_len)` when a new delta layer was produced
/// so the caller can invoke [`advance_runtime_memory_baseline`] only after the
/// entire snapshot (disks and manifest finalization) succeeds.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn capture_memory_snapshot(
    pid: Pid,
    dirty: &DirtyMemoryRanges,
    base_image_config_path: Option<&Path>,
    snapshot_dir: &Path,
    overlaybd_global_config_path: &Path,
    memory_encoding: OverlaybdCompactOutput,
    upper_needs_sealing: &mut bool,
    mode: MemoryCaptureMode,
    owned_roots: &[PathBuf],
    base_layers: &mut LayerChain,
    runtime_dir: &Path,
    file_backing_matches_baseline: bool,
) -> Result<(SnapshotImageArtifacts, Option<usize>)> {
    let export_paused_lowers = mode == MemoryCaptureMode::Distributed;
    let prepare_for_publication = mode != MemoryCaptureMode::Sparse;
    let compaction_output = if prepare_for_publication {
        memory_encoding
    } else {
        OverlaybdCompactOutput::Raw
    };
    let sealed_paused_upper = *upper_needs_sealing;
    let mut image = if sealed_paused_upper {
        let config_path = base_image_config_path.context("paused memory config path missing")?;
        let image = load_image_config(config_path)?;
        write_dirty_memory_to_sparse_upper(
            pid,
            dirty,
            Path::new(&image.upper.data),
            file_backing_matches_baseline,
        )
        .await?;
        image
    } else if export_paused_lowers {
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
    let runtime_mem_dir = runtime_dir.join("mem_overlaybd");
    let runtime_mem_root = canonical_or_owned(&runtime_mem_dir);
    if !roots.contains(&runtime_mem_root) {
        roots.push(runtime_mem_root);
    }

    if sealed_paused_upper {
        let config_path = base_image_config_path.context("paused memory config path missing")?;
        commit_memory_upper(
            &mut image,
            base_layers,
            config_path,
            overlaybd_global_config_path,
            &roots,
            compaction_output,
            prepare_for_publication,
        )
        .await?;
        *upper_needs_sealing = false;
    }
    if export_paused_lowers && !image.upper.data.is_empty() {
        let previous: Vec<_> = base_layers
            .layers
            .iter()
            .filter_map(|layer| layer.path().map(Path::to_path_buf))
            .collect();
        let mut converted = base_layers.clone();
        let mut staged_exports: Vec<(NamedTempFile, PathBuf)> = Vec::new();
        for layer in &mut converted.layers {
            let LayerSource::File(source) = layer else {
                continue;
            };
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
                memory_encoding,
            )
            .await?
            else {
                continue;
            };
            prepared.path = destination.clone();
            *source = prepared;
            staged_exports.push((
                temporary.expect("export created a staging file"),
                destination,
            ));
        }
        if !staged_exports.is_empty() {
            let mut persisted = Vec::with_capacity(staged_exports.len());
            let publish_result = (|| -> Result<()> {
                for (temp, dest) in staged_exports {
                    temp.persist(&dest).map_err(|error| error.error)?;
                    persisted.push(dest);
                }
                let projected = converted.to_runtime_config();
                image.lowers = projected.lowers;
                image.repo_blob_url = projected.repo_blob_url;
                write_image_config(
                    base_image_config_path.unwrap(),
                    &image,
                    "published memory base",
                )?;
                Ok(())
            })();
            if let Err(err) = publish_result {
                for path in persisted {
                    let _ = std::fs::remove_file(path);
                }
                return Err(err);
            }
            *base_layers = converted;
            remove_replaced_memory_layers(base_image_config_path.unwrap(), &previous, base_layers)
                .await;
        }
    }
    let delta = if sealed_paused_upper {
        None
    } else if mode == MemoryCaptureMode::Sparse && !dirty.ranges.is_empty() {
        let directory = snapshot_dir.join("mem_overlaybd");
        tokio::fs::create_dir_all(&directory).await?;
        let path = directory.join("overlaybd.commit");
        prepare_sparse_memory_upper(&path, dirty.memory_size)?;
        write_dirty_memory_to_sparse_upper(pid, dirty, &path, file_backing_matches_baseline)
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
            memory_encoding,
            prepare_for_publication,
            file_backing_matches_baseline,
        )
        .await?
    };
    let delta_path = delta.as_ref().map(|layer| layer.path.clone());
    let has_new_delta = delta.is_some();
    tokio::fs::create_dir_all(snapshot_dir).await?;
    let (layers, compacted, kept_prefix_len) = rewrite_lowers_with_prefix(
        base_layers,
        overlaybd_global_config_path,
        snapshot_dir,
        delta,
        "mem_compacted.commit",
        &roots,
        compaction_output,
        prepare_for_publication,
    )
    .await?;
    let virtual_size = dirty.memory_size;
    if let Some(delta) = delta_path {
        record_sealed_upper_size("memory", &delta, compacted).await;
    }
    Ok((
        SnapshotImageArtifacts {
            image_config_path: snapshot_dir.join("mem_image.json"),
            layers,
            virtual_size,
        },
        has_new_delta.then_some(kept_prefix_len),
    ))
}

fn dirty_ranges_to_segment_mappings(
    dirty_ranges: &DirtyMemoryRanges,
) -> Result<(Vec<SegmentMapping>, u64)> {
    ensure!(
        dirty_ranges.page_size == DIRTY_PAGE_SIZE,
        "dirty memory page_size must be {DIRTY_PAGE_SIZE}, got {}",
        dirty_ranges.page_size
    );
    let memory_size = dirty_ranges.memory_size;
    ensure!(
        memory_size.is_multiple_of(DIRTY_PAGE_SIZE),
        "dirty memory_size {memory_size} is not {DIRTY_PAGE_SIZE}-byte aligned"
    );

    let mut mappings = Vec::new();
    for range in &dirty_ranges.ranges {
        let mut base_host_virt_addr = range.base_host_virt_addr;
        let mut image_offset = range.image_offset;
        let length = range.length;
        ensure!(length > 0, "dirty memory range length must be positive");
        ensure!(
            base_host_virt_addr % DIRTY_PAGE_SIZE == 0,
            "dirty range base_host_virt_addr {base_host_virt_addr:#x} is not {DIRTY_PAGE_SIZE}-byte aligned"
        );
        ensure!(
            image_offset % DIRTY_PAGE_SIZE == 0,
            "dirty range image_offset {image_offset} is not {DIRTY_PAGE_SIZE}-byte aligned"
        );
        ensure!(
            length % DIRTY_PAGE_SIZE == 0,
            "dirty range length {length} is not {DIRTY_PAGE_SIZE}-byte aligned"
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
    // `moffset` carries the source VMM HVA in sector units. This check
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

/// Write dirty guest memory ranges into a sealed OverlayBD layer.
async fn write_dirty_memory_layer(
    vmm_pid: Pid,
    dirty_ranges: &DirtyMemoryRanges,
    output_dir: &Path,
    mode: OverlaybdCompactOutput,
    compute_digest: bool,
    allow_skip_file_backed: bool,
) -> Result<Option<LayerFile>> {
    // Validate bounds and non-overlap on the original ranges before splitting
    // so zeroed or omitted pages cannot bypass validation.
    let (_, validated_memory_size) = dirty_ranges_to_segment_mappings(dirty_ranges)?;
    let (resident_dirty, zero_ranges) =
        split_dirty_ranges_blocking(vmm_pid, dirty_ranges, allow_skip_file_backed).await?;
    let (mut mappings, _) = dirty_ranges_to_segment_mappings(&resident_dirty)?;
    let memory_size = validated_memory_size;
    for seg in ranges_to_segments(&zero_ranges) {
        mappings.push(SegmentMapping::new(
            seg.offset,
            seg.length,
            NO_PHYSICAL_OFFSET,
            true,
            0,
        ));
    }
    if mappings.is_empty() {
        return Ok(None);
    }
    mappings.sort_unstable();

    let source_file: Arc<dyn VirtualFile> = Arc::new(ProcessVmReader::new(vmm_pid));
    write_virtual_file_memory_layer(
        &[source_file],
        &mappings,
        memory_size,
        output_dir,
        mode,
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
    vmm_pid: Pid,
    dirty_ranges: &DirtyMemoryRanges,
    upper_path: &Path,
    allow_skip_file_backed: bool,
) -> SandboxCaptureResult<()> {
    // Validate bounds and non-overlap on the original ranges before splitting
    // so zeroed or omitted pages cannot bypass validation.
    dirty_ranges_to_segment_mappings(dirty_ranges).map_err(SandboxCaptureError::recoverable)?;
    let (resident_dirty, zero_ranges) =
        split_dirty_ranges_blocking(vmm_pid, dirty_ranges, allow_skip_file_backed)
            .await
            .map_err(SandboxCaptureError::recoverable)?;
    let zero_segments = ranges_to_segments(&zero_ranges);
    let sparse_ranges = ranges_to_segments(&resident_dirty.ranges);
    let dirty_ranges = &resident_dirty;
    let buffer_size = dirty_ranges
        .ranges
        .iter()
        .map(|range| range.length)
        .sum::<u64>()
        .min(SPARSE_MEMORY_WRITE_CHUNK_SIZE as u64) as usize;
    let mut chunks = dirty_ranges
        .ranges
        .iter()
        .flat_map(|range| {
            let len = range.length as usize;
            (0..len)
                .step_by(SPARSE_MEMORY_WRITE_CHUNK_SIZE)
                .map(move |offset| MemoryCopyRange {
                    host_address: range.base_host_virt_addr + offset as u64,
                    file_offset: range.image_offset + offset as u64,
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
        if !zero_segments.is_empty() {
            checkpoint_sparse_index_with_zeros(
                &upper_path.with_extension("index"),
                Vec::new(),
                zero_segments,
            )
            .await
            .map_err(SandboxCaptureError::terminal)?;
        }
        return Ok(());
    };
    let file = LocalFile::open_rw(upper_path, false)
        .with_context(|| format!("open sparse memory upper {}", upper_path.display()))
        .map_err(SandboxCaptureError::recoverable)?;
    if buffer_size == DIRTY_PAGE_SIZE as usize {
        let mut buffer = vec![0; buffer_size];
        ProcessVmReader::new(vmm_pid)
            .read_exact_remote(first[0].host_address, &mut buffer)
            .map_err(SandboxCaptureError::recoverable)?;
        write_memory_batch(&file, &first, &buffer)
            .await
            .map_err(SandboxCaptureError::terminal)?;
        checkpoint_sparse_index_with_zeros(
            &upper_path.with_extension("index"),
            sparse_ranges,
            zero_segments,
        )
        .await
        .map_err(SandboxCaptureError::terminal)?;
        return Ok(());
    }
    let read_batch = |batch: Vec<MemoryCopyRange>, mut buffer: Vec<u8>| {
        tokio::task::spawn_blocking(move || {
            if buffer.is_empty() {
                buffer = vec![0; buffer_size];
            }
            let reader = ProcessVmReader::new(vmm_pid);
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
    checkpoint_sparse_index_with_zeros(
        &upper_path.with_extension("index"),
        sparse_ranges,
        zero_segments,
    )
    .await
    .map_err(SandboxCaptureError::terminal)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sandbox::memory_snapshot::DirtyMemoryRange;
    use async_trait::async_trait;
    use bytes::Bytes;
    use overlaybd::backend::switch::new_switch_file;
    use overlaybd::config::CompressionAlgorithm;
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
            OverlaybdCompactOutput::Raw,
            &mut upper_needs_sealing,
            MemoryCaptureMode::Sparse,
            &[],
            &mut layers,
            temp.path(),
            true,
        )
        .await?
        .0;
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
            true,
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
        let first_chunk = Segment::MAX_LENGTH as u64 * OVERLAYBD_ALIGNMENT;
        let dirty_ranges = DirtyMemoryRanges {
            page_size: 4096,
            memory_size: first_chunk + OVERLAYBD_ALIGNMENT,
            ranges: vec![DirtyMemoryRange {
                base_host_virt_addr: 0x1000_0000,
                image_offset: 0,
                length: first_chunk + OVERLAYBD_ALIGNMENT,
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
            memory_size: DIRTY_PAGE_SIZE,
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
            page_size: DIRTY_PAGE_SIZE,
            memory_size: DIRTY_PAGE_SIZE,
            ranges: vec![DirtyMemoryRange {
                base_host_virt_addr: 0x1000_0000,
                image_offset: 0,
                length: OVERLAYBD_ALIGNMENT,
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
            page_size: DIRTY_PAGE_SIZE,
            memory_size: (DIRTY_PAGE_SIZE * 3),
            ranges: vec![
                DirtyMemoryRange {
                    base_host_virt_addr: 0x1000_0000,
                    image_offset: 0,
                    length: (DIRTY_PAGE_SIZE * 2),
                },
                DirtyMemoryRange {
                    base_host_virt_addr: 0x2000_0000,
                    image_offset: DIRTY_PAGE_SIZE,
                    length: DIRTY_PAGE_SIZE,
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
            memory_size: (size + 4096) as u64,
            ranges: vec![DirtyMemoryRange {
                base_host_virt_addr: 0,
                image_offset: size as u64,
                length: 4096,
            }],
        };
        let error = write_dirty_memory_to_sparse_upper(Pid::this(), &ranges, &path, true)
            .await
            .unwrap_err();
        assert!(!error.is_terminal());
        ranges.ranges.insert(
            0,
            DirtyMemoryRange {
                base_host_virt_addr: source.as_ptr() as u64,
                image_offset: 0,
                length: size as u64,
            },
        );
        let error = write_dirty_memory_to_sparse_upper(Pid::this(), &ranges, &path, true)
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
            memory_size: 32 * mib as u64,
            ranges: vec![
                DirtyMemoryRange {
                    base_host_virt_addr: source.as_ptr() as u64,
                    image_offset: 0,
                    length: (2 * mib) as u64,
                },
                DirtyMemoryRange {
                    base_host_virt_addr: source[2 * mib..].as_ptr() as u64,
                    image_offset: (8 * mib) as u64,
                    length: (8 * mib + 4096) as u64,
                },
            ],
        };
        write_dirty_memory_to_sparse_upper(Pid::this(), &ranges, &path, true)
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
                base_host_virt_addr: source.as_ptr() as u64,
                image_offset: 0,
                length: 4096,
            }],
            ..ranges
        };
        write_dirty_memory_to_sparse_upper(Pid::this(), &overwrite, &path, true)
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
                base_host_virt_addr: page.as_ptr() as u64,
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
            true,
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
            OverlaybdCompactOutput::Raw,
            &mut upper_needs_sealing,
            MemoryCaptureMode::Sparse,
            &[],
            &mut layers,
            &runtime,
            true,
        )
        .await?
        .0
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
            OverlaybdCompactOutput::Raw,
            &mut upper_needs_sealing,
            MemoryCaptureMode::Sparse,
            &[],
            &mut layers,
            &runtime,
            true,
        )
        .await?
        .0
        .layers
        .to_runtime_config();
        use MemoryCaptureMode as Mode;
        use SnapshotPlacement::{Distributed, Local};
        let mk_cfg = |enabled, precompress_local| SnapshotPublishCompressionConfig {
            enabled,
            precompress_local,
            ..SnapshotPublishCompressionConfig::default()
        };
        for (placement, enabled, precompress, expected) in [
            (Local, true, false, Mode::Sparse),
            (Local, true, true, Mode::LocalPrecompressed),
            (Local, false, true, Mode::Sparse),
            (Distributed, false, false, Mode::Distributed),
        ] {
            assert_eq!(
                Mode::for_snapshot(placement, &mk_cfg(enabled, precompress)),
                expected,
            );
        }
        let zfile = OverlaybdCompactOutput::ZFile {
            algorithm: CompressionAlgorithm::Lz4,
            workers: 1,
        };
        let mut last_delta_path = None;
        for (label, mode, base_stays_sparse) in [
            ("precompressed-local", Mode::LocalPrecompressed, true),
            ("distributed", Mode::Distributed, false),
        ] {
            let captured = capture_memory_snapshot(
                Pid::this(),
                &dirty,
                Some(&config),
                &temp.path().join(label),
                global_config_path,
                zfile,
                &mut upper_needs_sealing,
                mode,
                &[],
                &mut layers,
                &runtime,
                true,
            )
            .await?
            .0;
            let Some(LayerSource::File(base)) = captured.layers.layers.first() else {
                panic!("expected base layer");
            };
            assert_eq!(base.is_sparse_rw(), base_stays_sparse);
            assert_eq!(base.descriptor.is_some(), !base_stays_sparse);
            let Some(LayerSource::File(delta)) = captured.layers.layers.last() else {
                panic!("expected memory delta file");
            };
            assert!(!delta.is_sparse_rw());
            let descriptor = delta.descriptor.as_ref().expect("recorded descriptor");
            let actual = crate::digest::FileDigest::describe_blocking(&delta.path)?;
            assert_eq!(descriptor.digest, actual.sha256);
            assert_eq!(descriptor.size, actual.size);
            last_delta_path = Some(delta.path.clone());
        }
        let distributed_path = last_delta_path.unwrap();
        let distributed_display = distributed_path.display().to_string();
        let distributed_layer = open_file_ro(
            new_switch_file(
                Arc::new(LocalFile::open_ro(&distributed_path)?),
                true,
                Some(distributed_display.as_str()),
            )
            .await?,
        )
        .await?;
        assert_eq!(
            distributed_layer.read_at(4096, 4096).await?,
            vec![0xa5; 4096]
        );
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
                true,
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
                OverlaybdCompactOutput::Raw,
                &mut upper_needs_sealing,
                if cycle % 2 == 0 {
                    MemoryCaptureMode::Sparse
                } else {
                    MemoryCaptureMode::Distributed
                },
                &[],
                &mut layers,
                &runtime,
                true,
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

        // Default PosixFs uses Raw layers even when `publish_compression.enabled = true`,
        // so pause -> resume -> Local -> Distributed -> promote(Local) registers the
        // shared paused layer UUID with matching Raw digests.
        let posix_root = temp.path().join("posix-promote");
        let posix_runtime = posix_root.join("runtime");
        fs::create_dir_all(&posix_runtime)?;
        let (server, manager) = crate::snapshot::mock::test_snapshot_manager(&posix_root).await;
        let manager = manager.with_node_id("node-a");
        let mut default_posix_cfg = crate::cfg::AppConfig::default();
        default_posix_cfg
            .snapshot
            .publish_compression
            .precompress_local = true;
        let posix_compression = default_posix_cfg.effective_snapshot_publish_compression();
        let posix_encoding = OverlaybdCompactOutput::from(&posix_compression);
        assert_eq!(posix_encoding, OverlaybdCompactOutput::Raw);
        let mut posix_layers = LayerChain::default();
        let posix_paused = save_paused_memory(
            Pid::this(),
            &dirty,
            None,
            &posix_runtime,
            global_config_path,
            &[],
            &mut posix_layers,
            true,
        )
        .await?;
        let mut posix_needs_seal = true;
        let sbx_cfg = crate::snapshot::SnapshotConfig {
            source: crate::snapshot::SnapshotSource::Sandbox {
                source_sandbox_id: "sbx-posix".into(),
                source_sandbox_metadata: None,
            },
            ..crate::snapshot::SnapshotConfig::mock()
        };
        let mut published = Vec::new();
        for (placement, ranges) in [
            (SnapshotPlacement::Local, &clean),
            (SnapshotPlacement::Distributed, &dirty),
        ] {
            let dir = tempfile::tempdir_in(&posix_root)?;
            let (_, _, mut manifest) =
                crate::snapshot::mock::write_mock_built_artifacts(dir.path())?;
            manifest.memory = capture_memory_snapshot(
                Pid::this(),
                ranges,
                Some(&posix_paused.image_config_path),
                dir.path(),
                global_config_path,
                posix_encoding,
                &mut posix_needs_seal,
                MemoryCaptureMode::for_snapshot(placement, &posix_compression),
                &[],
                &mut posix_layers,
                dir.path(),
                true,
            )
            .await?
            .0;
            let id = crate::snapshot::SnapshotId::generate();
            let handle = Arc::new(crate::snapshot::SnapshotHandle::new(id, manifest, dir));
            published.push(
                manager
                    .publish_snapshot(handle, placement, None, sbx_cfg.clone())
                    .await?,
            );
        }
        let local_id = &published[0].id;
        assert!(manager.promote(&local_id.to_string()).await?.is_some());
        let (_, promoted_manifest) =
            crate::snapshot::store::read_snapshot_content(manager.repository().as_ref(), local_id)
                .await?
                .unwrap();
        assert_eq!(
            promoted_manifest.memory_layers[0].digest,
            published[1].manifest.as_ref().unwrap().memory_layers[0].digest,
        );
        server.close().await;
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
            OverlaybdCompactOutput::Raw,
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

        fn ptr(&self) -> u64 {
            self.buf[self.offset..].as_ptr() as u64
        }
    }

    fn dirty_page(memory_size: u64, page: &AlignedPage, image_offset: u64) -> DirtyMemoryRanges {
        DirtyMemoryRanges {
            page_size: 4096,
            memory_size,
            ranges: vec![DirtyMemoryRange {
                base_host_virt_addr: page.ptr(),
                image_offset,
                length: 4096,
            }],
        }
    }

    async fn seal_sparse_test_layer(path: &Path, memory_size: u64, byte: u8) -> Result<uuid::Uuid> {
        prepare_sparse_memory_upper(path, memory_size)?;
        let file = LocalFile::open_rw(path, false)?;
        overlaybd::index_file::write_sparse_upper(&file, 0, &[byte; 4096]).await?;
        let index_path = path.with_extension("index");
        checkpoint_sparse_index_with_zeros(
            &index_path,
            vec![Segment::new(0, (4096 / OVERLAYBD_ALIGNMENT) as u32)],
            Vec::new(),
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

    #[allow(clippy::too_many_arguments)]
    async fn capture_test_memory(
        dirty: &DirtyMemoryRanges,
        base_config: Option<&Path>,
        snap_dir: &Path,
        mode: MemoryCaptureMode,
        upper_needs_sealing: &mut bool,
        layers: &mut LayerChain,
        runtime_dir: &Path,
        advance: bool,
    ) -> Result<SnapshotImageArtifacts> {
        let global_cfg = crate::cfg::ConfigManager::global_config()
            .memory_snapshot
            .overlaybd_global_config_path
            .clone();
        let (artifacts, pending_kept) = capture_memory_snapshot(
            Pid::this(),
            dirty,
            base_config,
            snap_dir,
            &global_cfg,
            OverlaybdCompactOutput::Raw,
            upper_needs_sealing,
            mode,
            &[],
            layers,
            runtime_dir,
            true,
        )
        .await?;
        if let Some(kept_prefix_len) = advance.then_some(pending_kept).flatten() {
            advance_runtime_memory_baseline(
                runtime_dir,
                base_config,
                snap_dir,
                &artifacts.layers,
                kept_prefix_len,
                layers,
                Some(artifacts.virtual_size),
                None,
            )
            .await?;
        }
        Ok(artifacts)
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
        let mut upper_needs_sealing = false;

        // Snap 1 advances runtime baseline; deleting snap1 dir must not break runtime baseline.
        let snap1_dir = temp.path().join("snap1");
        capture_test_memory(
            &dirty_page(4096 * 4, &page, 4096),
            None,
            &snap1_dir,
            MemoryCaptureMode::Sparse,
            &mut upper_needs_sealing,
            &mut layers,
            &runtime,
            true,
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
            &dirty_page(4096 * 4, &page, 8192),
            None,
            &temp.path().join("snap2"),
            MemoryCaptureMode::Sparse,
            &mut upper_needs_sealing,
            &mut layers,
            &runtime,
            true,
        )
        .await?;
        assert!(!stale_pause_cfg.exists());
        assert_eq!((snap2.layers.layers.len(), layers.layers.len()), (3, 3));
        let sparse_delta1 = layers.layers[1].path().expect("delta1 path").to_path_buf();
        assert!(sparse_delta1.starts_with(&runtime_mem) && sparse_delta1.exists());

        // Cumulative fallback (advance = false) must not advance runtime baseline.
        page.fill(0x33);
        let snap3 = capture_test_memory(
            &dirty_page(4096 * 4, &page, 12288),
            None,
            &temp.path().join("snap3"),
            MemoryCaptureMode::Sparse,
            &mut upper_needs_sealing,
            &mut layers,
            &runtime,
            false,
        )
        .await?;
        assert_eq!((snap3.layers.layers.len(), layers.layers.len()), (4, 3));

        // Advancing Distributed capture retains prior sparse layers in the snapshot
        // and appends its dense delta to the runtime baseline.
        let external_config = temp.path().join("source-snap/mem_image.json");
        fs::create_dir(external_config.parent().unwrap())?;
        fs::write(
            &external_config,
            r#"{"lowers":[{"file":"./base.commit"}],"upper":{}}"#,
        )?;
        page.fill(0x44);
        let snap4 = capture_test_memory(
            &dirty_page(4096 * 4, &page, 12288),
            Some(&external_config),
            &temp.path().join("snap4-dist"),
            MemoryCaptureMode::Distributed,
            &mut upper_needs_sealing,
            &mut layers,
            &runtime,
            true,
        )
        .await?;
        assert!(sparse_delta1.exists());
        assert_eq!((snap4.layers.layers.len(), layers.layers.len()), (4, 4));
        let Some(LayerSource::File(dist_delta)) = layers.layers.last() else {
            panic!("expected advanced distributed delta layer");
        };
        assert!(!dist_delta.is_sparse_rw() && dist_delta.descriptor.is_some());

        // Exported snapshots remain readable after runtime removal.
        fs::remove_dir_all(&runtime)?;
        for (layers, expected) in [
            (&snap2.layers, &[(0, 0x77), (4096, 0x11), (8192, 0x22)][..]),
            (&snap3.layers, &[(12288, 0x33)][..]),
            (
                &snap4.layers,
                &[(0, 0x77), (4096, 0x11), (8192, 0x22), (12288, 0x44)][..],
            ),
        ] {
            let ro = open_chain_ro(layers).await?;
            for &(offset, byte) in expected {
                assert_eq!(ro.read_at(offset, 4096).await?.as_ref(), &[byte; 4096]);
            }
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
        async fn save_pause(
            dirty: &DirtyMemoryRanges,
            base: Option<&Path>,
            runtime: &Path,
            layers: &mut LayerChain,
        ) -> Result<PathBuf> {
            let global_cfg = &crate::cfg::ConfigManager::global_config()
                .memory_snapshot
                .overlaybd_global_config_path;
            Ok(
                save_paused_memory(
                    Pid::this(),
                    dirty,
                    base,
                    runtime,
                    global_cfg,
                    &[],
                    layers,
                    true,
                )
                    .await?
                    .image_config_path,
            )
        }

        for mark_upper_for_sealing in [true, false] {
            let temp = tempfile::tempdir()?;
            let runtime = temp.path().join("runtime");
            fs::create_dir(&runtime)?;
            let mut layers = LayerChain::default();
            let mut page = AlignedPage::new(0x11);
            let page0_dirty = dirty_page(8192, &page, 0);
            let empty_dirty = DirtyMemoryRanges {
                page_size: 4096,
                memory_size: 8192,
                ranges: Vec::new(),
            };

            let live_config = save_pause(&page0_dirty, None, &runtime, &mut layers).await?;
            let mut upper_needs_sealing = true;

            capture_test_memory(
                &empty_dirty,
                Some(&live_config),
                &temp.path().join("snap-init"),
                MemoryCaptureMode::Sparse,
                &mut upper_needs_sealing,
                &mut layers,
                &runtime,
                true,
            )
            .await?;

            // Pause writes 0x22 to live upper, then VM resumes in-place on persistence failure.
            page.fill(0x22);
            save_pause(&page0_dirty, Some(&live_config), &runtime, &mut layers).await?;
            upper_needs_sealing = mark_upper_for_sealing;

            // Guest writes 0x33 and captures an advancing Local CLEAR snapshot.
            page.fill(0x33);
            let local_snap = capture_test_memory(
                &page0_dirty,
                Some(&live_config),
                &temp.path().join("snap-clear"),
                MemoryCaptureMode::Sparse,
                &mut upper_needs_sealing,
                &mut layers,
                &runtime,
                true,
            )
            .await?;
            let snap_ro = open_chain_ro(&local_snap.layers).await?;
            assert_eq!(snap_ro.read_at(0, 4096).await?.as_ref(), &[0x33; 4096]);

            // Subsequent clean pause must read back 0x33, not stale 0x22 from upper.
            save_pause(&empty_dirty, Some(&live_config), &runtime, &mut layers).await?;
            assert_eq!(
                read_paused_image_page(&live_config, 0).await?,
                vec![0x33; 4096],
                "mark_upper_for_sealing={mark_upper_for_sealing}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn pagemap_filter_records_dontneed_anon_pages_as_unbacked_zeros() -> Result<()> {
        const MAP_PRIVATE: i32 = 0x02;
        const MAP_ANONYMOUS: i32 = 0x20;
        const PROT_READ: i32 = 0x1;
        const PROT_WRITE: i32 = 0x2;
        const MADV_DONTNEED: i32 = 4;
        const MAP_FAILED: *mut std::ffi::c_void = !0usize as *mut std::ffi::c_void;

        extern "C" {
            fn mmap(
                addr: *mut std::ffi::c_void,
                length: usize,
                prot: i32,
                flags: i32,
                fd: i32,
                offset: i64,
            ) -> *mut std::ffi::c_void;
            fn madvise(addr: *mut std::ffi::c_void, length: usize, advice: i32) -> i32;
            fn munmap(addr: *mut std::ffi::c_void, length: usize) -> i32;
        }

        let len = 1024 * 1024usize; // 1 MiB
        let quarter = len / 4; // 256 KiB
        let ptr = unsafe {
            mmap(
                std::ptr::null_mut(),
                len,
                PROT_READ | PROT_WRITE,
                MAP_PRIVATE | MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        assert_ne!(ptr, MAP_FAILED, "anonymous mmap failed");
        struct UnmapGuard(*mut std::ffi::c_void, usize);
        impl Drop for UnmapGuard {
            fn drop(&mut self) {
                unsafe {
                    let _ = munmap(self.0, self.1);
                }
            }
        }
        let _guard = UnmapGuard(ptr, len);

        // Fault all 1 MiB with 0xAB, then release the middle 512 KiB like free_page_reporting.
        unsafe {
            std::ptr::write_bytes(ptr as *mut u8, 0xAB, len);
            let rc = madvise((ptr as *mut u8).add(quarter) as *mut _, 2 * quarter, MADV_DONTNEED);
            assert_eq!(rc, 0, "madvise(MADV_DONTNEED) failed");
        }

        let dirty = DirtyMemoryRanges {
            page_size: 4096,
            memory_size: len as u64,
            ranges: vec![DirtyMemoryRange {
                base_host_virt_addr: ptr as u64,
                image_offset: 0,
                length: len as u64,
            }],
        };
        let (resident, zeros) = split_resident_and_zero_ranges(Pid::this(), &dirty, true);
        let resident_bytes: u64 = resident.ranges.iter().map(|r| r.length).sum();
        let zero_bytes: u64 = zeros.iter().map(|r| r.length).sum();
        assert_eq!(resident_bytes, 2 * quarter as u64);
        assert_eq!(zero_bytes, 2 * quarter as u64);

        // Verify sparse path writes unbacked zero mappings and masks a non-zero lower layer.
        let temp = tempfile::tempdir()?;
        let lower_path = temp.path().join("lower.commit");
        prepare_sparse_memory_upper(&lower_path, len as u64)?;
        let lower_file = LocalFile::open_rw(&lower_path, false)?;
        let fill = vec![0x77u8; len];
        overlaybd::index_file::write_sparse_upper(&lower_file, 0, &fill).await?;
        let lower_idx = lower_path.with_extension("index");
        checkpoint_sparse_index_with_zeros(
            &lower_idx,
            vec![Segment::new(0, (len as u64 / OVERLAYBD_ALIGNMENT) as u32)],
            Vec::new(),
        )
        .await?;
        let lower_rw = open_file_rw(
            Arc::new(lower_file),
            Some(Arc::new(LocalFile::open_rw(&lower_idx, false)?)),
        )
        .await?;
        let lower_uuid = lower_rw.get_uuid(0)?;
        lower_rw.close_seal().await?;
        fs::remove_file(&lower_idx)?;

        let upper_path = temp.path().join("upper.data");
        prepare_sparse_memory_upper(&upper_path, len as u64)?;
        write_dirty_memory_to_sparse_upper(Pid::this(), &dirty, &upper_path, true).await?;
        let upper_idx = upper_path.with_extension("index");
        let upper_rw = open_file_rw(
            Arc::new(LocalFile::open_rw(&upper_path, false)?),
            Some(Arc::new(LocalFile::open_rw(&upper_idx, false)?)),
        )
        .await?;
        let upper_uuid = upper_rw.get_uuid(0)?;
        upper_rw.close_seal().await?;
        fs::remove_file(&upper_idx)?;

        let mut chain = LayerChain::default();
        chain.layers.push(LayerSource::File(LayerFile::sealed_sparse(
            lower_path, lower_uuid,
        )));
        chain.layers.push(LayerSource::File(LayerFile::sealed_sparse(
            upper_path.clone(),
            upper_uuid,
        )));
        let ro = open_chain_ro(&chain).await?;
        let out = ro.read_at(0, len).await?;
        assert!(out[..quarter].iter().all(|&b| b == 0xAB));
        assert!(out[quarter..3 * quarter].iter().all(|&b| b == 0x00));
        assert!(out[3 * quarter..].iter().all(|&b| b == 0xAB));

        // Verify the dense layer path also keeps released pages as zeroed (unbacked) mappings.
        let dense_dir = temp.path().join("dense");
        let dense = write_dirty_memory_layer(
            Pid::this(),
            &dirty,
            &dense_dir,
            OverlaybdCompactOutput::Raw,
            false,
            true,
        )
        .await?
        .expect("dense layer");
        let dense_meta = fs::metadata(&dense.path)?;
        assert!(
            dense_meta.len() < (len as u64) - (quarter as u64),
            "expected unbacked zero pages to shrink dense raw layer, got {} bytes",
            dense_meta.len()
        );
        Ok(())
    }

    #[tokio::test]
    async fn capture_keeps_discarded_file_backed_page_when_backing_diverges() -> Result<()> {
        use std::os::unix::io::AsRawFd;

        const MAP_PRIVATE: i32 = 0x02;
        const PROT_READ: i32 = 0x1;
        const PROT_WRITE: i32 = 0x2;
        const MADV_DONTNEED: i32 = 4;
        const MAP_FAILED: *mut std::ffi::c_void = !0usize as *mut std::ffi::c_void;

        extern "C" {
            fn mmap(
                addr: *mut std::ffi::c_void,
                length: usize,
                prot: i32,
                flags: i32,
                fd: i32,
                offset: i64,
            ) -> *mut std::ffi::c_void;
            fn madvise(addr: *mut std::ffi::c_void, length: usize, advice: i32) -> i32;
            fn munmap(addr: *mut std::ffi::c_void, length: usize) -> i32;
        }

        let temp = tempfile::tempdir()?;
        let runtime = temp.path().join("runtime");
        let runtime_mem = runtime.join("mem_overlaybd");
        fs::create_dir_all(&runtime_mem)?;

        // Backing file holds A (0xAA) and stays read-only / unremapped across captures,
        // mirroring a live VM's read-only ublk memory device.
        let mem_size = 4096usize * 2;
        let backing_path = temp.path().join("backing.bin");
        fs::write(&backing_path, vec![0xAAu8; mem_size])?;
        let backing_file = fs::File::open(&backing_path)?;
        let ptr = unsafe {
            mmap(
                std::ptr::null_mut(),
                mem_size,
                PROT_READ | PROT_WRITE,
                MAP_PRIVATE,
                backing_file.as_raw_fd(),
                0,
            )
        };
        assert_ne!(ptr, MAP_FAILED, "file-backed private mmap failed");
        struct UnmapGuard(*mut std::ffi::c_void, usize);
        impl Drop for UnmapGuard {
            fn drop(&mut self) {
                unsafe {
                    let _ = munmap(self.0, self.1);
                }
            }
        }
        let _guard = UnmapGuard(ptr, mem_size);

        // Initial baseline layer matches backing file (0xAA).
        let base_path = runtime_mem.join("base.commit");
        seal_sparse_test_layer(&base_path, mem_size as u64, 0xAA).await?;
        let base_uuid = LocalFile::open_ro(&base_path)
            .map(Arc::new)
            .unwrap();
        let base_ro = overlaybd::index_file::open_files_ro(&[base_uuid as Arc<dyn VirtualFile>])
            .await?;
        let base_layer_uuid = base_ro.get_uuid(0)?;
        drop(base_ro);
        let mut layers = LayerChain::from(vec![LayerSource::File(LayerFile::sealed_sparse(
            base_path,
            base_layer_uuid,
        ))]);

        let global_cfg = crate::cfg::ConfigManager::global_config()
            .memory_snapshot
            .overlaybd_global_config_path
            .clone();
        let page0_dirty = DirtyMemoryRanges {
            page_size: 4096,
            memory_size: mem_size as u64,
            ranges: vec![DirtyMemoryRange {
                base_host_virt_addr: ptr as u64,
                image_offset: 0,
                length: 4096,
            }],
        };

        // Capture 1: guest writes B (0xBB) on page 0 while live backing still matches baseline (A).
        unsafe {
            std::ptr::write_bytes(ptr as *mut u8, 0xBB, 4096);
        }
        let snap1 = temp.path().join("snap1");
        let mut upper_needs_sealing = false;
        let (art1, kept1) = capture_memory_snapshot(
            Pid::this(),
            &page0_dirty,
            None,
            &snap1,
            &global_cfg,
            OverlaybdCompactOutput::Raw,
            &mut upper_needs_sealing,
            MemoryCaptureMode::Sparse,
            &[],
            &mut layers,
            &runtime,
            true,
        )
        .await?;
        let kept1 = kept1.expect("capture 1 must advance baseline with delta B");
        advance_runtime_memory_baseline(
            &runtime,
            None,
            &snap1,
            &art1.layers,
            kept1,
            &mut layers,
            Some(art1.virtual_size),
            None,
        )
        .await?;

        // After resume: guest dirties page 0 to C (0xCC) and discards it via MADV_DONTNEED.
        // Live backing still holds A (0xAA), whereas `layers` now contains delta B (0xBB).
        unsafe {
            std::ptr::write_bytes(ptr as *mut u8, 0xCC, 4096);
            assert_eq!(madvise(ptr, 4096, MADV_DONTNEED), 0);
        }
        let (skipped_resident, _) = split_resident_and_zero_ranges(Pid::this(), &page0_dirty, true);
        assert!(
            skipped_resident.ranges.is_empty(),
            "test setup must exercise non-present FilePrivate classification"
        );
        let (kept_resident, kept_zeros) =
            split_resident_and_zero_ranges(Pid::this(), &page0_dirty, false);
        assert_eq!(kept_resident.ranges.len(), 1);
        assert!(kept_zeros.is_empty());

        // Capture 2: backing has diverged from `layers`, so page 0 must be re-read (A)
        // instead of omitted (which would erroneously restore B).
        let snap2 = temp.path().join("snap2");
        let (art2, _) = capture_memory_snapshot(
            Pid::this(),
            &page0_dirty,
            None,
            &snap2,
            &global_cfg,
            OverlaybdCompactOutput::Raw,
            &mut upper_needs_sealing,
            MemoryCaptureMode::Sparse,
            &[],
            &mut layers,
            &runtime,
            false,
        )
        .await?;
        let ro2 = open_chain_ro(&art2.layers).await?;
        let page0 = ro2.read_at(0, 4096).await?;
        assert!(
            page0.iter().all(|&b| b == 0xAA),
            "expected discarded page to restore backing value 0xAA, got 0x{:02x}",
            page0[0]
        );
        Ok(())
    }

    #[tokio::test]
    async fn validation_rejects_out_of_bounds_and_overlapping_discarded_pages() -> Result<()> {
        const MAP_PRIVATE: i32 = 0x02;
        const MAP_ANONYMOUS: i32 = 0x20;
        const PROT_READ: i32 = 0x1;
        const PROT_WRITE: i32 = 0x2;
        const MADV_DONTNEED: i32 = 4;
        const MAP_FAILED: *mut std::ffi::c_void = !0usize as *mut std::ffi::c_void;

        extern "C" {
            fn mmap(
                addr: *mut std::ffi::c_void,
                length: usize,
                prot: i32,
                flags: i32,
                fd: i32,
                offset: i64,
            ) -> *mut std::ffi::c_void;
            fn madvise(addr: *mut std::ffi::c_void, length: usize, advice: i32) -> i32;
            fn munmap(addr: *mut std::ffi::c_void, length: usize) -> i32;
        }

        let len = 8192usize;
        let ptr = unsafe {
            mmap(
                std::ptr::null_mut(),
                len,
                PROT_READ | PROT_WRITE,
                MAP_PRIVATE | MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        assert_ne!(ptr, MAP_FAILED);
        struct UnmapGuard(*mut std::ffi::c_void, usize);
        impl Drop for UnmapGuard {
            fn drop(&mut self) {
                unsafe {
                    let _ = munmap(self.0, self.1);
                }
            }
        }
        let _guard = UnmapGuard(ptr, len);

        // Keep page 0 resident and discard page 1 via MADV_DONTNEED.
        unsafe {
            std::ptr::write_bytes(ptr as *mut u8, 0x5A, len);
            assert_eq!(
                madvise((ptr as *mut u8).add(4096) as *mut _, 4096, MADV_DONTNEED),
                0
            );
        }

        let temp = tempfile::tempdir()?;
        let upper_path = temp.path().join("upper.data");
        prepare_sparse_memory_upper(&upper_path, 4096)?;
        let dense_dir = temp.path().join("dense");

        // Case A: discarded anonymous page past `memory_size` (image_offset == memory_size).
        let oob = DirtyMemoryRanges {
            page_size: 4096,
            memory_size: 4096,
            ranges: vec![DirtyMemoryRange {
                base_host_virt_addr: (ptr as u64) + 4096,
                image_offset: 4096,
                length: 4096,
            }],
        };
        assert!(write_dirty_memory_to_sparse_upper(Pid::this(), &oob, &upper_path, true)
            .await
            .is_err());
        assert!(write_dirty_memory_layer(
            Pid::this(),
            &oob,
            &dense_dir,
            OverlaybdCompactOutput::Raw,
            false,
            true,
        )
        .await
        .is_err());

        // Case B: discarded anonymous page overlapping a resident page at image_offset 0.
        let overlap = DirtyMemoryRanges {
            page_size: 4096,
            memory_size: 4096,
            ranges: vec![
                DirtyMemoryRange {
                    base_host_virt_addr: ptr as u64,
                    image_offset: 0,
                    length: 4096,
                },
                DirtyMemoryRange {
                    base_host_virt_addr: (ptr as u64) + 4096,
                    image_offset: 0,
                    length: 4096,
                },
            ],
        };
        assert!(write_dirty_memory_to_sparse_upper(Pid::this(), &overlap, &upper_path, true)
            .await
            .is_err());
        assert!(write_dirty_memory_layer(
            Pid::this(),
            &overlap,
            &dense_dir,
            OverlaybdCompactOutput::Raw,
            false,
            true,
        )
        .await
        .is_err());
        Ok(())
    }
}

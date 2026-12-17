use super::format;
use super::helper::*;
use super::readonly::LSMTReadOnlyFile;
use super::readwrite::LSMTFile;
use super::types::*;
use anyhow::{anyhow, ensure, Context, Result};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use uuid::Uuid;

use crate::io::virtual_file::VirtualFile;
use crate::lsmt::index::ReadOnlyIndex;
use crate::lsmt::LayerDataSource;

pub async fn create_file_rw(args: LayerInfo) -> Result<LSMTFile> {
    LSMTFile::create_with_metadata(
        args.fdata.clone(),
        args.findex.clone(),
        args.virtual_size,
        args.rw_layout,
        args.uuid,
        args.parent_uuid,
        args.user_tag.as_deref(),
    )
    .await
}

pub async fn open_file_rw(
    fdata: Arc<dyn VirtualFile>,
    findex: Option<Arc<dyn VirtualFile>>,
) -> Result<LSMTFile> {
    LSMTFile::open(fdata, findex, None, vec![]).await
}

pub async fn open_file_ro(file: Arc<dyn VirtualFile>) -> Result<LSMTReadOnlyFile> {
    LSMTReadOnlyFile::open(file).await
}

fn validate_open_files_ro_inputs(files: &[Arc<dyn VirtualFile>]) -> Result<()> {
    ensure!(!files.is_empty(), "empty file list");
    ensure!(
        files.len() <= MAX_STACK_LAYERS,
        "too many layers: {} > {}",
        files.len(),
        MAX_STACK_LAYERS
    );
    Ok(())
}

/// Open a read-only stack, oldest to newest, optionally omitting ancestors. Layers may mix
/// formats (native sealed LSMT, QCOW2); see `format::open_stack` for checks.
/// The caller supplies each QCOW2 parent by position, not by backing filename.
pub async fn open_files_ro(files: &[Arc<dyn VirtualFile>]) -> Result<LSMTReadOnlyFile> {
    validate_open_files_ro_inputs(files)?;
    let probed = format::probe_layers(files).await?;
    format::open_stack(files, &probed).await
}

pub async fn open_files_ro_with_premerged_cache(
    files: &[Arc<dyn VirtualFile>],
    cache_dir: impl AsRef<Path>,
    policy: PremergedIndexCachePolicy,
) -> Result<LSMTReadOnlyFile> {
    validate_open_files_ro_inputs(files)?;
    if !policy.read && !policy.write {
        return open_files_ro(files).await;
    }

    let cache_dir = cache_dir.as_ref().to_path_buf();
    if cache_dir.as_os_str().is_empty() {
        return open_files_ro(files).await;
    }

    let probed = format::probe_layers(files).await?;
    let Some(key) = format::premerged_cache_key(&probed) else {
        return format::open_stack(files, &probed).await;
    };

    if policy.read {
        if let Some(merged) = try_read_premerged_index_artifact(&cache_dir, &key).await {
            return Ok(format::build_stack(files, &probed, merged));
        }
    }

    let lock = acquire_premerged_index_lock(&key.digest_hex).await;
    let guard = lock.clone().lock_owned().await;

    if policy.read {
        if let Some(merged) = try_read_premerged_index_artifact(&cache_dir, &key).await {
            let result = Ok(format::build_stack(files, &probed, merged));
            drop(guard);
            release_premerged_index_lock(&key.digest_hex, &lock).await;
            return result;
        }
    }

    let merged = match format::open_stack(files, &probed).await {
        Ok(merged) => merged,
        Err(err) => {
            drop(guard);
            release_premerged_index_lock(&key.digest_hex, &lock).await;
            return Err(err);
        }
    };

    if policy.write {
        spawn_premerged_index_artifact_write(
            cache_dir.clone(),
            key.clone(),
            merged.index_view().context("missing merged index")?,
            policy.max_dir_bytes,
            lock.clone(),
            guard,
        );
        return Ok(merged);
    }

    drop(guard);
    release_premerged_index_lock(&key.digest_hex, &lock).await;
    Ok(merged)
}

/// Write the merged index of `stack` to the premerged index cache in the
/// background, as `open_files_ro_with_premerged_cache` does after a miss, so a
/// later open of the same layers skips the merge. The key comes from the
/// metadata the stack already holds; the layers are not read.
pub async fn warm_premerged_index_cache(
    stack: &LSMTReadOnlyFile,
    cache_dir: impl AsRef<Path>,
    policy: PremergedIndexCachePolicy,
) {
    let cache_dir = cache_dir.as_ref().to_path_buf();
    if !policy.write || cache_dir.as_os_str().is_empty() {
        return;
    }
    let Some(merged) = stack.index_view.clone() else {
        return;
    };
    // A key over fewer layers than the index holds would hand this index to
    // an open of those layers alone.
    if stack.metadata.len() != stack.layers.len() {
        return;
    }
    // The key takes layers bottom-to-top, as open_files_ro receives them.
    let metadata: Vec<_> = stack.metadata.iter().rev().cloned().collect();
    let Some(key) = PremergedIndexCacheKey::from_metadata(&metadata) else {
        return;
    };
    let lock = acquire_premerged_index_lock(&key.digest_hex).await;
    let guard = lock.clone().lock_owned().await;
    spawn_premerged_index_artifact_write(cache_dir, key, merged, policy.max_dir_bytes, lock, guard);
}

pub async fn merge_files_ro(
    src_files: &[Arc<dyn VirtualFile>],
    args: CommitArgs,
) -> Result<Option<LayerDescriptor>> {
    ensure!(!src_files.is_empty(), "empty src files");
    let lower = open_files_ro(src_files).await?;
    lower.flatten(args).await
}

fn verify_layer_order(layers: &[NativeLayerMetadata], start_layer: usize) -> Result<()> {
    for (i, pair) in layers.windows(2).enumerate().skip(start_layer) {
        if let Some(expected) = pair[0].parent_uuid {
            ensure!(
                pair[1].uuid == expected,
                "parent uuid mismatch at layer {}: got {}, expected {}",
                i + 1,
                pair[1].uuid,
                expected
            );
        }
    }
    Ok(())
}

// NOTE: the lower_layers.layers order is as following:
// [top layer, top - 1 layer, ... , bottom layer].
// Top means the newest (the direct parent of upper) and the bottom means the oldest (base layer).
pub async fn stack_files(
    upper_layer: &LSMTFile,
    lower_layers: &LSMTReadOnlyFile,
    check_order: bool,
) -> Result<LSMTFile> {
    if check_order {
        // Mixed stacks already checked native parent links at open time.
        verify_layer_order(&lower_layers.metadata, 1)?;
    }
    let lower_index = lower_layers
        .index_view
        .clone()
        .ok_or_else(|| anyhow!("missing lower readonly index"))?;
    let mut stacked = LSMTFile::open(
        upper_layer.rw_data_file.clone(),
        upper_layer.rw_index_file.clone(),
        Some(lower_index),
        lower_layers.layers.clone(),
    )
    .await?;

    if stacked.virtual_size.load(Ordering::Acquire) == 0 {
        stacked.update_vsize(lower_layers.virtual_size).await?;
    }
    stacked.max_io_size.store(
        upper_layer.max_io_size.load(Ordering::Acquire),
        Ordering::Release,
    );
    stacked.group_commit_size.store(
        upper_layer.group_commit_size.load(Ordering::Acquire),
        Ordering::Release,
    );
    stacked.set_prealloc_chunk_size(upper_layer.get_prealloc_chunk_size());
    let mut uuids = lower_layers.uuids.clone();
    uuids.push(upper_layer.uuids.first().copied().unwrap_or_else(Uuid::nil));
    stacked.uuids = uuids;
    stacked.lower_metadata = lower_layers.metadata.clone();
    Ok(stacked)
}

pub async fn open_file_index(file: Arc<dyn VirtualFile>) -> Result<ReadOnlyIndex> {
    let layer = format::load_layer(&file).await?;
    ensure!(
        matches!(layer.data_source, LayerDataSource::Direct(_)),
        "compressed QCOW2 requires open_file_ro for decoded offsets"
    );
    Ok(layer.index)
}

pub async fn is_lsmt(file: Arc<dyn VirtualFile>) -> i32 {
    let file_size = match file.size().await {
        Ok(s) => s,
        Err(_) => return 0,
    };
    if verify_ht(&file, false, file_size).await.is_err() {
        return 0;
    }
    if verify_ht(&file, true, file_size).await.is_ok() {
        return 1;
    }
    0
}

use super::types::*;
use anyhow::{anyhow, bail, ensure, Context, Result};
use futures_util::stream::{self, StreamExt};
use sha2::{Digest, Sha256};
use std::cmp::min;
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{self, ErrorKind};
use std::mem::size_of;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock, Weak};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, OwnedMutexGuard, Semaphore};
use uuid::Uuid;
use zerocopy::little_endian::{U32, U64};
use zerocopy::{FromBytes, IntoBytes};

use crate::backend::local::LocalFile;
use crate::backend::switch::{check_retry_deadline, SwitchFile};
use crate::backend::tar::TarFile;
use crate::io::virtual_file::{BlockingRead, VirtualFile, VirtualFileWriter};
use crate::lsmt::format::{DiskSegmentMapping, HeaderTrailer, NO_PHYSICAL_OFFSET};
use crate::lsmt::index::{
    compress_raw_index, MutableIndex, ReadOnlyIndex, Segment, SegmentMapping,
};
use storage_util::{AlignedBuffer, CompactBuffer, CompactWriter};

pub(super) const MAX_LOCAL_COMPACT_READ_CONCURRENCY: usize = 16;
const ORDERED_LOCAL_WRITE_CHANNEL_CAPACITY: usize = 16;

/// Validate the headers and physical layout of an unsealed RW layer pair.
///
/// This is intended for external tools that mutate an OverlayBD upper in place
/// and need a cheap structural check before reopening the image.
pub fn validate_rw_header_pair_paths(
    data_path: &Path,
    index_path: Option<&Path>,
    expected_virtual_size: u64,
    expected_layout: RwLayout,
) -> Result<()> {
    fn read_header(path: &Path, expected_virtual_size: u64) -> Result<(HeaderTrailer, u64)> {
        let file = File::open(path).with_context(|| format!("open RW layer {}", path.display()))?;
        let size = file
            .metadata()
            .with_context(|| format!("stat RW layer {}", path.display()))?
            .len();
        ensure!(
            size >= HEADER_SIZE,
            "RW layer is shorter than its header block: {}",
            path.display()
        );
        let mut bytes = vec![0u8; size_of::<HeaderTrailer>()];
        file.read_exact_at(&mut bytes, 0)
            .with_context(|| format!("read RW header {}", path.display()))?;
        let header = HeaderTrailer::read_from_bytes(&bytes)
            .map_err(|_| anyhow!("invalid RW header bytes: {}", path.display()))?;
        ensure!(
            header.verify_magic(),
            "invalid RW header magic: {}",
            path.display()
        );
        ensure!(
            header.is_header() && !header.is_sealed(),
            "expected unsealed RW header: {}",
            path.display()
        );
        ensure!(
            header.virtual_size.get() == expected_virtual_size,
            "RW virtual size mismatch in {}: expected {}, got {}",
            path.display(),
            expected_virtual_size,
            header.virtual_size.get()
        );
        Ok((header, size))
    }

    let (data_header, data_size) = read_header(data_path, expected_virtual_size)?;
    ensure!(
        data_header.is_data_file(),
        "RW data header has index-file type: {}",
        data_path.display()
    );
    let actual_layout = match (data_header.is_sparse_rw(), data_header.is_hybrid_rw()) {
        (false, false) => RwLayout::LogStructured,
        (true, false) => RwLayout::Sparse,
        (false, true) => RwLayout::HybridLogStructured,
        (true, true) => bail!("RW data header has both sparse and hybrid flags"),
    };
    ensure!(
        actual_layout == expected_layout,
        "RW layout mismatch: expected {expected_layout:?}, got {actual_layout:?}"
    );

    match expected_layout {
        RwLayout::Sparse => {
            ensure!(
                data_size == HEADER_SIZE + expected_virtual_size,
                "sparse RW data size mismatch: expected {}, got {}",
                HEADER_SIZE + expected_virtual_size,
                data_size
            );
        }
        RwLayout::LogStructured | RwLayout::HybridLogStructured => {
            ensure!(
                index_path.is_some(),
                "log-structured RW layer requires an index file"
            );
        }
    }
    if let Some(index_path) = index_path {
        let (index_header, index_size) = read_header(index_path, expected_virtual_size)?;
        ensure!(
            !index_header.is_data_file(),
            "RW index header has data-file type: {}",
            index_path.display()
        );
        let data_uuid = data_header.uuid;
        let index_uuid = index_header.uuid;
        ensure!(index_uuid == data_uuid, "RW data/index UUID mismatch");
        ensure!(
            index_header.index_offset.get() == HEADER_SIZE,
            "RW index header has invalid unsealed index offset: {}",
            index_header.index_offset.get()
        );
        ensure!(
            index_header.is_hybrid_rw() == data_header.is_hybrid_rw(),
            "RW data/index hybrid flag mismatch"
        );
        ensure!(
            data_size.is_multiple_of(ALIGNMENT),
            "RW data file size is not {ALIGNMENT}-byte aligned: {data_size}"
        );
        ensure!(
            index_size >= HEADER_SIZE
                && (index_size - HEADER_SIZE)
                    .is_multiple_of(size_of::<DiskSegmentMapping>() as u64),
            "RW index mapping area is misaligned: {index_size}"
        );
    }
    Ok(())
}

pub(super) fn parse_uuid_field(field: &[u8]) -> Option<Uuid> {
    let end = field.iter().position(|b| *b == 0).unwrap_or(field.len());
    if end == 0 {
        return None;
    }
    let s = std::str::from_utf8(&field[..end]).ok()?;
    Uuid::parse_str(s).ok()
}

fn fill_uuid_field(dst: &mut [u8], uuid: Option<Uuid>) {
    dst.fill(0);
    if let Some(u) = uuid {
        let s = u.hyphenated().to_string();
        let bytes = s.as_bytes();
        let n = bytes.len().min(dst.len().saturating_sub(1));
        dst[..n].copy_from_slice(&bytes[..n]);
    }
}

fn fill_user_tag(dst: &mut [u8], user_tag: Option<&[u8]>) {
    dst.fill(0);
    if let Some(tag) = user_tag {
        let n = tag.len().min(dst.len());
        dst[..n].copy_from_slice(&tag[..n]);
    }
}

pub(super) fn parse_user_tag_field(field: &[u8]) -> Option<Vec<u8>> {
    let end = field.iter().position(|b| *b == 0).unwrap_or(field.len());
    if end == 0 {
        return None;
    }
    Some(field[..end].to_vec())
}

pub(super) fn rw_header(
    virtual_size: u64,
    rw_layout: RwLayout,
    uuid: Uuid,
    parent_uuid: Option<Uuid>,
    user_tag: Option<&[u8]>,
) -> HeaderTrailer {
    let mut header = HeaderTrailer::new();
    header.size = U32::new(size_of::<HeaderTrailer>() as u32);
    header.virtual_size = U64::new(virtual_size);

    header.set_header();
    header.set_data_file();
    match rw_layout {
        RwLayout::LogStructured => {}
        RwLayout::Sparse => header.set_sparse_rw(),
        RwLayout::HybridLogStructured => header.set_hybrid_rw(),
    }

    header.set_uuid(&uuid);
    fill_uuid_field(&mut header.parent_uuid, parent_uuid);
    fill_user_tag(&mut header.user_tag, user_tag);
    header
}

fn copy_header_block(dst: &mut [u8], header: &HeaderTrailer) {
    dst.fill(0);
    dst[..size_of::<HeaderTrailer>()].copy_from_slice(header.as_bytes());
}

fn append_u32(dst: &mut Vec<u8>, value: u32) {
    dst.extend_from_slice(&value.to_le_bytes());
}

fn append_u64(dst: &mut Vec<u8>, value: u64) {
    dst.extend_from_slice(&value.to_le_bytes());
}

pub(super) fn read_u32(src: &[u8], offset: usize) -> Result<u32> {
    let bytes: [u8; 4] = src
        .get(offset..offset + 4)
        .context("premerged artifact header is truncated")?
        .try_into()
        .map_err(|_| anyhow!("invalid u32 in premerged artifact header"))?;
    Ok(u32::from_le_bytes(bytes))
}

fn read_u64(src: &[u8], offset: usize) -> Result<u64> {
    let bytes: [u8; 8] = src
        .get(offset..offset + 8)
        .context("premerged artifact header is truncated")?
        .try_into()
        .map_err(|_| anyhow!("invalid u64 in premerged artifact header"))?;
    Ok(u64::from_le_bytes(bytes))
}

fn copy_array<const N: usize>(src: &[u8], offset: usize) -> Result<[u8; N]> {
    let bytes: [u8; N] = src
        .get(offset..offset + N)
        .context("premerged artifact header is truncated")?
        .try_into()
        .map_err(|_| anyhow!("invalid array in premerged artifact header"))?;
    Ok(bytes)
}

fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

impl PremergedIndexCacheKey {
    pub(super) fn from_metadata(metadata: &[ReadOnlyLayerMetadata]) -> Option<Self> {
        if metadata.is_empty() || metadata.iter().any(|m| m.uuid.is_nil()) {
            return None;
        }

        let mut key = Vec::new();
        key.extend_from_slice(b"overlaybd-premerged-index-key-v1");
        append_u32(&mut key, PREMERGED_INDEX_FORMAT_VERSION);
        append_u32(&mut key, PREMERGED_INDEX_MERGE_VERSION);
        append_u32(&mut key, metadata.len() as u32);

        // The merged index stores layer tags in top-to-bottom order, so the key
        // uses the same order even though open_files_ro receives bottom-to-top.
        for layer in metadata.iter().rev() {
            key.extend_from_slice(layer.uuid.as_bytes());
            append_u64(&mut key, layer.file_size);
            append_u64(&mut key, layer.virtual_size);
            append_u64(&mut key, layer.index_offset);
            append_u64(&mut key, layer.index_size);
            key.push(layer.header_version);
            key.push(layer.header_sub_version);
            key.push(layer.trailer_version);
            key.push(layer.trailer_sub_version);
        }

        let digest = Sha256::digest(&key);
        let mut digest_bytes = [0u8; 32];
        digest_bytes.copy_from_slice(&digest);
        Some(Self {
            digest: digest_bytes,
            digest_hex: hex_lower(&digest_bytes),
            layer_count: metadata.len(),
        })
    }

    pub(super) fn artifact_path(&self, cache_dir: &Path) -> PathBuf {
        cache_dir
            .join(PREMERGED_INDEX_DIR)
            .join(format!("{}.{}", self.digest_hex, PREMERGED_INDEX_EXT))
    }
}

pub(super) fn premerged_index_locks() -> &'static Mutex<HashMap<String, Weak<Mutex<()>>>> {
    static LOCKS: OnceLock<Mutex<HashMap<String, Weak<Mutex<()>>>>> = OnceLock::new();
    LOCKS.get_or_init(|| Mutex::new(HashMap::new()))
}

pub(super) async fn acquire_premerged_index_lock(key: &str) -> Arc<Mutex<()>> {
    let mut locks = premerged_index_locks().lock().await;
    if locks.len() > 1024 {
        locks.retain(|_, lock| lock.upgrade().is_some());
    }
    if let Some(lock) = locks.get(key).and_then(Weak::upgrade) {
        return lock;
    }

    let lock = Arc::new(Mutex::new(()));
    locks.insert(key.to_string(), Arc::downgrade(&lock));
    lock
}

pub(super) async fn release_premerged_index_lock(key: &str, lock: &Arc<Mutex<()>>) {
    let mut locks = premerged_index_locks().lock().await;
    let lock_weak = Arc::downgrade(lock);
    let should_remove = match locks.get(key) {
        Some(current) if current.ptr_eq(&lock_weak) => Arc::strong_count(lock) == 1,
        Some(current) => current.upgrade().is_none(),
        None => false,
    };
    if should_remove {
        locks.remove(key);
    }
}

pub(super) fn build_premerged_artifact_header(
    key: &PremergedIndexCacheKey,
    mapping_count: u64,
    body_len: u64,
    body_checksum: [u8; 32],
) -> Vec<u8> {
    let mut header = Vec::with_capacity(PREMERGED_INDEX_HEADER_LEN);
    header.extend_from_slice(&PREMERGED_INDEX_MAGIC);
    append_u32(&mut header, PREMERGED_INDEX_FORMAT_VERSION);
    append_u32(&mut header, PREMERGED_INDEX_MERGE_VERSION);
    append_u32(&mut header, PREMERGED_INDEX_HEADER_LEN as u32);
    append_u32(&mut header, key.layer_count as u32);
    append_u64(&mut header, mapping_count);
    append_u64(&mut header, body_len);
    header.extend_from_slice(&key.digest);
    header.extend_from_slice(&body_checksum);
    assert_eq!(
        header.len(),
        PREMERGED_INDEX_HEADER_LEN,
        "premerged artifact header serialization length changed"
    );
    header
}

fn parse_premerged_artifact_header(bytes: &[u8]) -> Result<PremergedIndexArtifactHeader> {
    ensure!(
        bytes.len() >= PREMERGED_INDEX_HEADER_LEN,
        "premerged artifact header is truncated"
    );
    ensure!(
        bytes[..8] == PREMERGED_INDEX_MAGIC,
        "premerged artifact magic mismatch"
    );

    let format_version = read_u32(bytes, 8)?;
    let merge_version = read_u32(bytes, 12)?;
    let header_len = read_u32(bytes, 16)?;
    ensure!(
        header_len as usize == PREMERGED_INDEX_HEADER_LEN,
        "premerged artifact header length mismatch"
    );

    Ok(PremergedIndexArtifactHeader {
        format_version,
        merge_version,
        layer_count: read_u32(bytes, 20)?,
        mapping_count: read_u64(bytes, 24)?,
        body_len: read_u64(bytes, 32)?,
        key_digest: copy_array(bytes, 40)?,
        body_checksum: copy_array(bytes, 72)?,
    })
}

pub(super) fn serialize_premerged_mappings(mappings: &[SegmentMapping]) -> Vec<u8> {
    let mut body = Vec::with_capacity(mappings.len() * size_of::<DiskSegmentMapping>());
    for mapping in mappings {
        let disk = DiskSegmentMapping::from_memory(mapping);
        body.extend_from_slice(disk.as_bytes());
    }
    body
}

pub(super) fn deserialize_premerged_mappings(
    body: &[u8],
    mapping_count: usize,
    layer_count: usize,
) -> Result<Vec<SegmentMapping>> {
    let stride = size_of::<DiskSegmentMapping>();
    let expected_body_len = mapping_count
        .checked_mul(stride)
        .context("premerged artifact body length overflow")?;
    ensure!(
        body.len() == expected_body_len,
        "premerged artifact body length mismatch"
    );

    let mut mappings = Vec::with_capacity(mapping_count);
    let mut previous_end = None;
    for chunk in body.chunks_exact(stride) {
        let disk = DiskSegmentMapping::read_from_bytes(chunk)
            .map_err(|_| anyhow!("invalid DiskSegmentMapping in premerged artifact"))?;
        let mapping = disk.to_memory();
        ensure!(
            mapping.length() > 0,
            "premerged artifact contains empty mapping"
        );
        ensure!(
            mapping.zeroed || mapping.has_physical_range(),
            "data mapping has no physical offset"
        );
        ensure!(
            usize::from(mapping.tag) < layer_count,
            "premerged artifact layer tag out of range"
        );
        if let Some(end) = previous_end {
            ensure!(
                mapping.offset() >= end,
                "premerged artifact mappings are not sorted or overlap"
            );
        }
        previous_end = Some(mapping.end());
        mappings.push(mapping);
    }
    Ok(mappings)
}

pub(super) fn decode_premerged_index_artifact(
    bytes: &[u8],
    key: &PremergedIndexCacheKey,
) -> Result<Arc<ReadOnlyIndex>> {
    let header = parse_premerged_artifact_header(bytes)?;

    ensure!(
        header.format_version == PREMERGED_INDEX_FORMAT_VERSION,
        "premerged artifact format version mismatch"
    );
    ensure!(
        header.merge_version == PREMERGED_INDEX_MERGE_VERSION,
        "premerged artifact merge version mismatch"
    );
    ensure!(
        header.layer_count as usize == key.layer_count,
        "premerged artifact layer count mismatch"
    );
    ensure!(
        header.key_digest == key.digest,
        "premerged artifact key digest mismatch"
    );

    let body_len = usize::try_from(header.body_len)
        .context("premerged artifact body length does not fit usize")?;
    let mapping_count = usize::try_from(header.mapping_count)
        .context("premerged artifact mapping count does not fit usize")?;
    let stride = size_of::<DiskSegmentMapping>();
    let expected_body_len = mapping_count
        .checked_mul(stride)
        .context("premerged artifact body length overflow")?;
    ensure!(
        body_len == expected_body_len,
        "premerged artifact mapping count/body length mismatch"
    );
    ensure!(
        bytes.len() == PREMERGED_INDEX_HEADER_LEN + body_len,
        "premerged artifact file length mismatch"
    );

    let body = &bytes[PREMERGED_INDEX_HEADER_LEN..];
    let checksum = Sha256::digest(body);
    ensure!(
        checksum.as_slice() == header.body_checksum,
        "premerged artifact body checksum mismatch"
    );

    Ok(Arc::new(ReadOnlyIndex::new(
        deserialize_premerged_mappings(body, mapping_count, key.layer_count)?,
    )))
}

/// Growth in artifact bytes that amortizes one full-dir prune scan.
const PREMERGED_INDEX_PRUNE_SCAN_FRACTION: u64 = 8;

/// Per-cache-dir growth accounting and scan serialization.
pub(super) struct PremergedIndexPruneState {
    account: StdMutex<PremergedIndexScanAccount>,
}

struct PremergedIndexScanAccount {
    bytes_since_scan: u64,
    scan_in_progress: bool,
    initial_scan_done: bool,
}

pub(super) async fn premerged_index_prune_state(cache_dir: &Path) -> Arc<PremergedIndexPruneState> {
    static STATES: OnceLock<Mutex<HashMap<PathBuf, Arc<PremergedIndexPruneState>>>> =
        OnceLock::new();
    STATES
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .await
        .entry(cache_dir.to_path_buf())
        .or_insert_with(|| {
            Arc::new(PremergedIndexPruneState {
                account: StdMutex::new(PremergedIndexScanAccount {
                    bytes_since_scan: 0,
                    scan_in_progress: false,
                    initial_scan_done: false,
                }),
            })
        })
        .clone()
}

impl PremergedIndexPruneState {
    /// Charge `written_bytes` and elect the single caller that runs the next scan.
    /// The first charge on a fresh state always elects one seed scan, so a
    /// cache dir already over budget at process start gets validated.
    pub(super) fn elect_scan(&self, written_bytes: u64, max_dir_bytes: u64) -> bool {
        let threshold = (max_dir_bytes / PREMERGED_INDEX_PRUNE_SCAN_FRACTION).max(1);
        let mut account = self.account.lock().unwrap_or_else(|err| err.into_inner());
        account.bytes_since_scan = account.bytes_since_scan.saturating_add(written_bytes);
        if account.scan_in_progress {
            return false;
        }
        let elected = !account.initial_scan_done || account.bytes_since_scan >= threshold;
        if elected {
            account.initial_scan_done = true;
            account.bytes_since_scan = 0;
            account.scan_in_progress = true;
        }
        elected
    }

    /// End the scan; returns true when growth charged while it ran crosses
    /// the trigger and a follow-up scan should run.
    pub(super) fn scan_finished(&self, max_dir_bytes: u64) -> bool {
        let threshold = (max_dir_bytes / PREMERGED_INDEX_PRUNE_SCAN_FRACTION).max(1);
        let mut account = self.account.lock().unwrap_or_else(|err| err.into_inner());
        account.scan_in_progress = false;
        if account.bytes_since_scan >= threshold {
            account.bytes_since_scan = 0;
            account.scan_in_progress = true;
            return true;
        }
        false
    }

    /// Release a failed scan; concurrent charges are kept so the next write
    /// re-elects.
    pub(super) fn scan_aborted(&self) {
        let mut account = self.account.lock().unwrap_or_else(|err| err.into_inner());
        account.scan_in_progress = false;
    }
}

/// One blocking task for the whole scan: async `tokio::fs` would cost a
/// blocking-pool round-trip per directory entry.
async fn prune_premerged_index_dir(dir: &Path, max_dir_bytes: u64) -> Result<()> {
    let dir = dir.to_path_buf();
    tokio::task::spawn_blocking(move || prune_premerged_index_dir_blocking(&dir, max_dir_bytes))
        .await
        .context("join premerged index cache prune task")?
}

struct PremergedArtifactEntry {
    path: PathBuf,
    len: u64,
    modified: SystemTime,
}

/// Delete oldest premerged index artifacts until `dir` fits `max_dir_bytes`.
fn prune_premerged_index_dir_blocking(dir: &Path, max_dir_bytes: u64) -> Result<()> {
    let mut entries = Vec::new();
    let mut total = 0u64;
    for entry in std::fs::read_dir(dir)
        .with_context(|| format!("read premerged index cache dir {}", dir.display()))?
    {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|v| v.to_str()) != Some(PREMERGED_INDEX_EXT) {
            continue;
        }
        let metadata = match entry.metadata() {
            Ok(metadata) => metadata,
            // Entries deleted concurrently with the scan only shrink it.
            Err(err) if err.kind() == ErrorKind::NotFound => continue,
            Err(err) => {
                return Err(err).with_context(|| format!("stat {}", path.display()));
            }
        };
        if !metadata.is_file() {
            continue;
        }
        let len = metadata.len();
        let modified = metadata.modified().unwrap_or(UNIX_EPOCH);
        total = total.saturating_add(len);
        entries.push(PremergedArtifactEntry {
            path,
            len,
            modified,
        });
    }

    if total <= max_dir_bytes {
        return Ok(());
    }

    entries.sort_by_key(|entry| entry.modified);
    for entry in entries {
        if total <= max_dir_bytes {
            break;
        }
        match std::fs::remove_file(&entry.path) {
            Ok(()) => total = total.saturating_sub(entry.len),
            // Already removed by someone else since the scan: those bytes
            // left the dir too, so count them as freed.
            Err(err) if err.kind() == ErrorKind::NotFound => {
                total = total.saturating_sub(entry.len);
            }
            Err(err) => {
                tracing::warn!(
                    ?err,
                    path = %entry.path.display(),
                    "remove premerged index artifact failed"
                )
            }
        }
    }
    Ok(())
}

/// Write the artifact atomically (tmp file + rename) and return its size in
/// bytes so callers can account cache growth.
async fn write_premerged_index_artifact(
    cache_dir: &Path,
    key: &PremergedIndexCacheKey,
    index: &ReadOnlyIndex,
) -> Result<u64> {
    let dir = cache_dir.join(PREMERGED_INDEX_DIR);
    tokio::fs::create_dir_all(&dir)
        .await
        .with_context(|| format!("create premerged index cache dir {}", dir.display()))?;

    let body = serialize_premerged_mappings(index.mappings());
    let checksum = Sha256::digest(&body);
    let mut checksum_bytes = [0u8; 32];
    checksum_bytes.copy_from_slice(&checksum);
    let mut artifact = build_premerged_artifact_header(
        key,
        index.mappings().len() as u64,
        body.len() as u64,
        checksum_bytes,
    );
    artifact.extend_from_slice(&body);

    let path = key.artifact_path(cache_dir);
    let tmp = dir.join(format!(".{}.{}.tmp", key.digest_hex, Uuid::new_v4()));
    if let Err(err) = tokio::fs::write(&tmp, &artifact).await {
        let _ = tokio::fs::remove_file(&tmp).await;
        return Err(err).with_context(|| format!("write {}", tmp.display()));
    }
    if let Err(err) = tokio::fs::rename(&tmp, &path).await {
        let _ = tokio::fs::remove_file(&tmp).await;
        return Err(err).with_context(|| {
            format!(
                "rename premerged index artifact {} to {}",
                tmp.display(),
                path.display()
            )
        });
    }

    Ok(artifact.len() as u64)
}

pub(super) async fn try_read_premerged_index_artifact(
    cache_dir: &Path,
    key: &PremergedIndexCacheKey,
) -> Option<Arc<ReadOnlyIndex>> {
    let artifact_path = key.artifact_path(cache_dir);
    match tokio::fs::read(&artifact_path).await {
        Ok(bytes) => match decode_premerged_index_artifact(&bytes, key) {
            Ok(merged) => Some(merged),
            Err(err) => {
                tracing::warn!(
                    ?err,
                    path = %artifact_path.display(),
                    "ignore invalid premerged index artifact"
                );
                None
            }
        },
        Err(err) if err.kind() == ErrorKind::NotFound => None,
        Err(err) => {
            tracing::warn!(
                ?err,
                path = %artifact_path.display(),
                "read premerged index artifact failed"
            );
            None
        }
    }
}

/// Charge `written` artifact bytes for `cache_dir` and run prune scans
/// while the growth trigger keeps electing.
async fn prune_premerged_index_cache(cache_dir: &Path, written: u64, max_dir_bytes: u64) {
    let state = premerged_index_prune_state(cache_dir).await;
    if !state.elect_scan(written, max_dir_bytes) {
        return;
    }
    let dir = cache_dir.join(PREMERGED_INDEX_DIR);
    loop {
        match prune_premerged_index_dir(&dir, max_dir_bytes).await {
            Ok(()) => {
                if !state.scan_finished(max_dir_bytes) {
                    return;
                }
            }
            Err(err) => {
                tracing::warn!(
                    ?err,
                    path = %dir.display(),
                    "prune premerged index cache dir failed"
                );
                state.scan_aborted();
                return;
            }
        }
    }
}

pub(super) fn spawn_premerged_index_artifact_write(
    cache_dir: PathBuf,
    key: PremergedIndexCacheKey,
    merged: Arc<ReadOnlyIndex>,
    max_dir_bytes: u64,
    lock: Arc<Mutex<()>>,
    guard: OwnedMutexGuard<()>,
) {
    tokio::spawn(async move {
        let write_result = write_premerged_index_artifact(&cache_dir, &key, merged.as_ref()).await;
        if let Err(err) = &write_result {
            tracing::warn!(
                ?err,
                digest = %key.digest_hex,
                "write premerged index artifact failed"
            );
        }
        // Release the merged index and the digest lock before the prune tail:
        // the index can be hundreds of MB and the prune scan may pin it for
        // the whole scan, while the held lock would block the next writer for
        // the same digest.
        drop(merged);
        drop(guard);
        release_premerged_index_lock(&key.digest_hex, &lock).await;
        if let Ok(written) = write_result {
            prune_premerged_index_cache(&cache_dir, written, max_dir_bytes).await;
        }
    });
}

pub(super) async fn update_header_vsize(file: &Arc<dyn VirtualFile>, vsize: u64) -> Result<()> {
    let mut raw = vec![0u8; HEADER_SIZE as usize];
    let read = file.read_at_into(0, &mut raw).await?;
    ensure!(
        read >= size_of::<HeaderTrailer>(),
        "failed to read header when updating virtual size"
    );
    let mut ht = HeaderTrailer::read_from_bytes(&raw[..size_of::<HeaderTrailer>()])
        .map_err(|_| anyhow!("invalid header bytes"))?;
    ht.virtual_size = U64::new(vsize);
    let bytes = ht.as_bytes();
    raw[..bytes.len()].copy_from_slice(bytes);
    file.write_at(0, &raw).await?;
    Ok(())
}

pub(super) async fn write_header_block(
    file: &Arc<dyn VirtualFile>,
    header: &HeaderTrailer,
) -> Result<()> {
    let mut header_buf = AlignedBuffer::new(HEADER_SIZE as usize, ALIGNMENT_USIZE)?;
    copy_header_block(header_buf.as_mut(), header);
    file.write_at(0, header_buf.as_ref()).await?;
    Ok(())
}

fn open_truncated_rw_file(path: &Path) -> Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o644)
        .open(path)
        .with_context(|| format!("create overlaybd upper file {}", path.display()))
}

fn write_all_at(file: &File, mut offset: u64, mut buf: &[u8]) -> io::Result<()> {
    while !buf.is_empty() {
        match file.write_at(buf, offset) {
            Ok(0) => return Err(ErrorKind::WriteZero.into()),
            Ok(n) => {
                offset += n as u64;
                buf = &buf[n..];
            }
            Err(err) if err.kind() == ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

fn write_header_block_sync(file: &File, header: &HeaderTrailer) -> Result<()> {
    let mut header_buf = vec![0u8; HEADER_SIZE as usize];
    copy_header_block(&mut header_buf, header);
    write_all_at(file, 0, &header_buf).context("write overlaybd upper header")
}

pub(crate) fn initialize_file_rw_paths(
    data_path: &Path,
    index_path: Option<&Path>,
    virtual_size: u64,
    rw_layout: RwLayout,
) -> Result<()> {
    let rw_layout = rw_layout.ensure_supported()?;
    let uuid = Uuid::new_v4();
    let header = rw_header(virtual_size, rw_layout, uuid, None, None);
    let data_file = open_truncated_rw_file(data_path)?;
    write_header_block_sync(&data_file, &header)
        .with_context(|| format!("initialize overlaybd upper data {}", data_path.display()))?;

    if rw_layout == RwLayout::Sparse {
        let sparse_size = virtual_size
            .checked_add(HEADER_SIZE)
            .context("sparse overlaybd upper size overflow")?;
        data_file.set_len(sparse_size)?;
    } else {
        ensure!(
            index_path.is_some(),
            "log-structured overlaybd upper requires an index path during initialization"
        );
    }
    if let Some(index_path) = index_path {
        let index_file = open_truncated_rw_file(index_path)?;
        let mut index_header = header;
        index_header.set_index_file();
        index_header.set_unsealed_index_offset();
        write_header_block_sync(&index_file, &index_header).with_context(|| {
            format!("initialize overlaybd upper index {}", index_path.display())
        })?;
    }
    Ok(())
}

/// Record externally-written sparse ranges after the owning VM has stopped writing.
/// Small indexes use buffered local I/O; large mapping merges run off the async workers.
pub async fn checkpoint_sparse_index(path: &Path, ranges: Vec<Segment>) -> Result<()> {
    let file = OpenOptions::new().read(true).write(true).open(path)?;
    let size = file.metadata()?.len();
    let stride = size_of::<DiskSegmentMapping>();
    ensure!(
        size >= HEADER_SIZE && (size - HEADER_SIZE).is_multiple_of(stride as u64),
        "invalid sparse index size"
    );
    let inline = size <= 64 * 1024 && ranges.len() <= 4096;
    let checkpoint = move || {
        let mut raw = vec![0u8; (size - HEADER_SIZE) as usize];
        file.read_exact_at(&mut raw, HEADER_SIZE)?;
        let mut index = MutableIndex::new();
        for bytes in raw.chunks_exact(stride) {
            let mapping = DiskSegmentMapping::read_from_bytes(bytes)
                .map_err(|_| anyhow!("invalid sparse index mapping"))?
                .to_memory();
            index.insert(mapping);
        }
        for range in ranges {
            index.insert(SegmentMapping::new(
                range.offset,
                range.length,
                range.offset + HEADER_SIZE / ALIGNMENT,
                false,
                0,
            ));
        }
        raw.clear();
        for mapping in index.dump() {
            raw.extend_from_slice(DiskSegmentMapping::from_memory(&mapping).as_bytes());
        }
        write_all_at(&file, HEADER_SIZE, &raw)?;
        file.set_len(HEADER_SIZE + raw.len() as u64)?;
        Ok(())
    };
    if inline {
        checkpoint()
    } else {
        tokio::task::spawn_blocking(checkpoint)
            .await
            .context("join sparse index checkpoint")?
    }
}

/// Scan the `file` via seek_data and seek_hole, and creating the [SegmentMapping]s
/// based on its filled ranges.
///
/// - `start_offset`: The begin offset in the file, to start to scan. It will also effect
///   the logic offset in the SegmentMapping. For example, if start_offset is 4K, then the
///   logic offset in the returned SegmentMapping will minus 4K from physical offset from the
///   file.
///
/// # The caller decides what "this range is data" is allowed to mean
///
/// The extent map is accurate about what it actually claims: which ranges are
/// *allocated*. The trap is that allocated is not the same as written. APFS
/// speculatively allocates around scattered writes — a gap smaller than roughly
/// 16-20 MiB between two written blocks gets allocated whole, see
/// [`crate::sys::sparse_extents_are_reliable`] — so a range can be reported as
/// data without anyone ever having written it.
///
/// This function therefore reports allocation and leaves the interpretation to
/// the caller, because the two callers need different things from it:
///
/// - Recovering a Sparse upper's index (`LSMTFile::open`) needs **written**, and
///   reading allocation as written is **catastrophic**: a speculatively
///   allocated block gets claimed as owned by the upper, the upper holds a hole
///   there, so the read returns zeros and masks every lower layer. That caller
///   gates on [`crate::sys::sparse_extents_are_reliable`].
/// - Packaging a raw image into a sealed layer
///   ([`crate::tools::package_raw_as_overlaybd`]) only needs **allocated**, and
///   is happy to copy more than necessary: every reported range is read out of
///   the source, where an unwritten block reads as zeros, then written to the
///   output and indexed as ordinary data. The result is byte-for-byte correct
///   and merely larger. That caller deliberately does not gate — refusing would
///   leave a fully dense copy as the only option.
///
/// The reverse error — written data reported as a hole — would be silent data
/// loss for both callers, but that would be a filesystem bug rather than a
/// documented allocation heuristic.
pub async fn create_mappings_from_sparse(
    file: &Arc<dyn VirtualFile>,
    start_offset: u64,
) -> Result<Vec<SegmentMapping>> {
    ensure!(
        start_offset.is_multiple_of(ALIGNMENT),
        "start_offset {start_offset} of create_mappings_from_sparse must be aligned to {ALIGNMENT} bytes"
    );
    let file_size = file.size().await?;
    if file_size <= start_offset {
        return Ok(Vec::new());
    }

    let mut mappings = Vec::new();
    let mut cursor = start_offset;
    loop {
        let begin = match file.seek_data(cursor).await? {
            Some(v) => v,
            None => break,
        };
        if begin >= file_size {
            break;
        }
        let end = match file.seek_hole(begin).await? {
            Some(v) => v.min(file_size),
            None => file_size,
        };
        if end <= begin {
            break;
        }

        if begin < start_offset {
            cursor = end.max(start_offset);
            continue;
        }

        // The block arithmetic below truncates, and `end` is clamped to the file
        // size, so an extent boundary that is not a multiple of ALIGNMENT would
        // silently drop the trailing partial block: it would read back as zeros
        // with no error raised anywhere. Both platforms report extent boundaries
        // at filesystem-block granularity, so in practice this only fires on a
        // source whose *size* is not a multiple of ALIGNMENT — which is worth
        // rejecting loudly rather than truncating.
        ensure!(
            begin.is_multiple_of(ALIGNMENT) && end.is_multiple_of(ALIGNMENT),
            "unaligned data extent [{begin}, {end}) reported for a file scanned by \
             create_mappings_from_sparse: extent boundaries must be multiples of \
             {ALIGNMENT} bytes"
        );

        let mut logical = (begin - start_offset) / ALIGNMENT;
        let mut physical = begin / ALIGNMENT;
        let mut blocks = (end - begin) / ALIGNMENT;
        while blocks > 0 {
            let step = blocks.min(Segment::MAX_LENGTH as u64);
            mappings.push(SegmentMapping::new(
                logical,
                step as u32,
                physical,
                false,
                0,
            ));
            logical += step;
            physical += step;
            blocks -= step;
        }
        cursor = end;
    }
    Ok(mappings)
}

pub(super) fn check_alignment(offset: u64, len: usize) -> Result<()> {
    ensure!(
        offset.is_multiple_of(ALIGNMENT) && len.is_multiple_of(ALIGNMENT_USIZE),
        "IO must be aligned to {} bytes (offset: {}, len: {})",
        ALIGNMENT,
        offset,
        len
    );
    Ok(())
}

pub(super) async fn verify_ht(
    file: &Arc<dyn VirtualFile>,
    is_trailer: bool,
    file_size: u64,
) -> Result<HeaderTrailer> {
    if !is_trailer {
        let mut bytes = vec![0u8; HEADER_SIZE as usize];
        let read = file.read_at_into(0, &mut bytes).await?;
        ensure!(
            read >= size_of::<HeaderTrailer>(),
            "failed to read file header."
        );
        let ht = HeaderTrailer::read_from_bytes(&bytes[..size_of::<HeaderTrailer>()])
            .map_err(|_| anyhow!("Invalid header"))?;
        ensure!(
            ht.verify_magic() && ht.is_header(),
            "header magic/type don't match"
        );
        Ok(ht)
    } else {
        ensure!(file_size >= HEADER_SIZE, "File too small for trailer");
        let trailer_offset = file_size - HEADER_SIZE;
        let mut bytes = vec![0u8; HEADER_SIZE as usize];
        let read = file.read_at_into(trailer_offset, &mut bytes).await?;
        ensure!(
            read >= size_of::<HeaderTrailer>(),
            "failed to read file trailer."
        );
        let ht = HeaderTrailer::read_from_bytes(&bytes[..size_of::<HeaderTrailer>()])
            .map_err(|_| anyhow!("Invalid trailer"))?;
        ensure!(
            ht.verify_magic() && ht.is_trailer() && ht.is_data_file() && ht.is_sealed(),
            "trailer magic, trailer type, file type or sealedness doesn't match"
        );
        Ok(ht)
    }
}

impl ReadOnlyLayerMetadata {
    pub(super) fn new(file_size: u64, header: &HeaderTrailer, trailer: &HeaderTrailer) -> Self {
        Self {
            uuid: parse_uuid_field(&trailer.uuid).unwrap_or_else(Uuid::nil),
            file_size,
            virtual_size: trailer.virtual_size.get(),
            index_offset: trailer.index_offset.get(),
            index_size: trailer.index_size.get(),
            header_version: header.version,
            header_sub_version: header.sub_version,
            trailer_version: trailer.version,
            trailer_sub_version: trailer.sub_version,
        }
    }
}

async fn load_readonly_layer_metadata(file: Arc<dyn VirtualFile>) -> Result<ReadOnlyLayerMetadata> {
    let file_size = file.size().await?;
    let header = verify_ht(&file, false, file_size).await?;
    let trailer = verify_ht(&file, true, file_size).await?;
    Ok(ReadOnlyLayerMetadata::new(file_size, &header, &trailer))
}

pub(crate) async fn load_readonly_layers_metadata(
    files: &[Arc<dyn VirtualFile>],
) -> Result<Vec<ReadOnlyLayerMetadata>> {
    let s = stream::iter(files.iter().cloned().enumerate())
        .map(|(layer_index, file)| async move {
            (layer_index, load_readonly_layer_metadata(file).await)
        })
        .buffer_unordered(files.len().min(PARALLEL_LOAD_INDEX))
        .collect::<Vec<_>>();
    let results = storage_util::AlwaysSend::new(s).await;

    let mut ordered: Vec<Option<ReadOnlyLayerMetadata>> =
        std::iter::repeat_with(|| None).take(files.len()).collect();
    for (layer_index, result) in results {
        ordered[layer_index] = Some(result.context(format!(
            "failed to read readonly layer {layer_index} metadata"
        ))?);
    }

    ordered
        .into_iter()
        .enumerate()
        .map(|(layer_index, entry)| {
            entry.ok_or_else(|| {
                anyhow!("parallel readonly metadata read returned missing layer slot {layer_index}")
            })
        })
        .collect()
}

async fn load_index(
    file: &Arc<dyn VirtualFile>,
    offset: u64,
    count: usize,
    reset_tag: bool,
) -> Result<Vec<SegmentMapping>> {
    if count == 0 {
        return Ok(Vec::new());
    }

    let size_bytes = count
        .checked_mul(size_of::<DiskSegmentMapping>())
        .context("index size overflow")?;
    let file_size = file.size().await?;
    ensure!(
        offset
            .checked_add(size_bytes as u64)
            .is_some_and(|end| end <= file_size),
        "index range exceeds file size"
    );
    let mut raw_bytes = vec![0u8; size_bytes];
    let read = file.read_at_into(offset, &mut raw_bytes).await?;
    ensure!(read >= size_bytes, "Index file too short");

    let mut mappings = Vec::with_capacity(count);
    let stride = size_of::<DiskSegmentMapping>();

    for i in 0..count {
        let start = i * stride;
        let end = start + stride;
        let dm = DiskSegmentMapping::read_from_bytes(&raw_bytes[start..end])
            .map_err(|_| anyhow!("Invalid DiskSegmentMapping"))?;

        let mut m = dm.to_memory();
        if m.length() == 0 || m.offset() == u64::MAX {
            continue;
        }
        ensure!(
            m.zeroed || m.has_physical_range(),
            "data mapping has no physical offset"
        );
        if reset_tag {
            m.tag = 0;
        }
        mappings.push(m);
    }

    Ok(mappings)
}

pub(super) async fn load_index_and_reset_tags(
    file: &Arc<dyn VirtualFile>,
    offset: u64,
    count: usize,
) -> Result<Vec<SegmentMapping>> {
    load_index(file, offset, count, true).await
}

fn invalid_disk_mapping() -> DiskSegmentMapping {
    DiskSegmentMapping::from_memory(&SegmentMapping::new(INVALID_SEGMENT_OFFSET, 0, 0, false, 0))
}

pub(super) fn append_invalid_index_padding(index_bytes: &mut Vec<u8>, padding_count: usize) {
    if padding_count == 0 {
        return;
    }

    let invalid = invalid_disk_mapping();
    for _ in 0..padding_count {
        index_bytes.extend_from_slice(invalid.as_bytes());
    }
}

fn compact_is_zero_block(_buf: &[u8]) -> bool {
    // Keep parity with upstream OverlayBD: file.cpp currently short-circuits
    // `is_zero_block()` to treat compacted data blocks as non-zero.
    COMPACT_ZERO_DETECTION_ENABLED
}

/// Emit a contiguous run of blocks with the same zero/non-zero properties
/// as one index segment, into `index`. Append non-zero blocks to the output
/// data buffer, then prepare `segment` to accumulate the next run.
fn push_compact_segment(
    chunk: &[u8],
    data: &mut Vec<u8>,
    prev_end_blocks: &mut usize,
    zero_detected: bool,
    segment: &mut SegmentMapping,
    index: &mut Vec<SegmentMapping>,
) {
    // A zero record occupies no physical range in the destination, so it must
    // not advance the data cursor. Save `next_moffset` before replacing the
    // record's offset with the marker: it is the physical destination offset
    // used for the next segment's data write.
    let next_moffset = if zero_detected {
        segment.moffset
    } else {
        segment.mend()
    };
    if zero_detected {
        segment.zeroed = true;
        segment.moffset = NO_PHYSICAL_OFFSET;
    } else {
        let begin = *prev_end_blocks * ALIGNMENT_USIZE;
        let len = segment.length() as usize * ALIGNMENT_USIZE;
        data.extend_from_slice(&chunk[begin..begin + len]);
    }

    *prev_end_blocks += segment.length() as usize;
    index.push(*segment);

    let next_offset = segment.end();
    segment.zeroed = false;
    segment.segment.offset = next_offset;
    segment.segment.length = 0;
    segment.moffset = next_moffset;
}

// ---------------------------------------------------------------------------
// Chunk-based compact: pack multiple SegmentMappings into buffer-sized chunks
// ---------------------------------------------------------------------------

/// One source range within a [`CompactChunk`].
#[derive(Clone)]
struct CompactChunkEntry {
    /// Source layer index (from `SegmentMapping::tag`).
    tag: u8,
    /// Physical byte offset in the source layer file.
    src_offset: u64,
    /// Number of bytes to read from this source range.
    len: usize,
    /// Logical block offset in the virtual file (for output index entries).
    logical_offset: u64,
}

/// A group of source reads whose data collectively fills one
/// [`CompactWriter`] buffer. Produced by the chunking phase in
/// [`compact_to`] and consumed by [`compact_read_chunk`].
#[derive(Clone)]
struct CompactChunk {
    /// Ordered source ranges. Each fills a portion of the buffer.
    entries: Vec<CompactChunkEntry>,
    /// Destination physical offset **in blocks** where this chunk starts.
    dest_moffset: u64,
    /// Total data bytes in this chunk (sum of entry lengths).
    /// Always `<= writer.buffer_size()`.
    total_len: usize,
    /// Insertion order so parallel results can be merged correctly.
    order: usize,
}

struct PreparedCompactChunk {
    order: usize,
    destination_offset: u64,
    len: usize,
    buffer: Box<dyn storage_util::CompactBuffer>,
    index: Vec<SegmentMapping>,
}

pub(super) struct LocalCompactLayer {
    reader: Arc<dyn BlockingRead>,
    base_offset: u64,
    limit: Option<u64>,
    /// SwitchFile owner and the backing-file Arc used to resolve this handle.
    /// Keep the wrapper's generation, not just the underlying LocalFile.
    recovery: Option<(Arc<dyn VirtualFile>, Arc<dyn VirtualFile>)>,
    /// The path of a [`LocalFile`], which the read hook of the tests reports.
    #[cfg(test)]
    path: Option<PathBuf>,
}

impl LocalCompactLayer {
    fn read_at_into_sync(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        let max_len = match self.limit {
            Some(limit) if offset >= limit => return Ok(0),
            Some(limit) => limit.saturating_sub(offset).min(dst.len() as u64) as usize,
            None => dst.len(),
        };
        let physical_offset = self
            .base_offset
            .checked_add(offset)
            .context("local compact layer offset overflow")?;
        self.reader
            .read_at_into_sync(physical_offset, &mut dst[..max_len])
    }
}

/// Unwrap transparent local wrappers (`SwitchFile`, `TarFile`) down to the
/// underlying [`LocalFile`] slice so local compaction keeps its blocking-pool
/// parallel read path even when layers are opened through `ImageFile` or the
/// tar adaptor. Any other file that offers a [`BlockingRead`] takes the same
/// path.
pub(super) async fn resolve_local_compact_layer(
    layer: &Arc<dyn VirtualFile>,
) -> Option<LocalCompactLayer> {
    let mut current = Arc::clone(layer);
    let mut base_offset = 0u64;
    let mut limit: Option<u64> = None;
    let mut recovery = None;

    loop {
        if let Some(reader) = Arc::clone(&current).into_blocking_read() {
            return Some(LocalCompactLayer {
                reader,
                base_offset,
                limit,
                recovery,
                #[cfg(test)]
                path: current
                    .as_any()
                    .and_then(|any| any.downcast_ref::<LocalFile>())
                    .map(|local| local.path().to_path_buf()),
            });
        }
        if let Some(tar) = current
            .as_any()
            .and_then(|any| any.downcast_ref::<TarFile>())
        {
            let inner_avail = tar.payload_size().saturating_sub(base_offset);
            limit = Some(limit.map_or(inner_avail, |prev| prev.min(inner_avail)));
            base_offset = base_offset.checked_add(tar.base_offset())?;
            current = Arc::clone(tar.inner_file());
            continue;
        }
        if let Some(switch) = current
            .as_any()
            .and_then(|any| any.downcast_ref::<SwitchFile>())
        {
            let local = switch.local_file().await?;
            recovery = Some((current.clone(), local.clone()));
            current = local;
            continue;
        }
        return None;
    }
}

#[cfg(test)]
pub(super) type LocalCompactReadHook = Arc<dyn Fn(&Path, bool) + Send + Sync>;

#[cfg(test)]
pub(super) static LOCAL_COMPACT_READ_HOOK: OnceLock<StdMutex<Option<LocalCompactReadHook>>> =
    OnceLock::new();

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum OrderedWriteEvent {
    Enqueued,
    Written,
    Exited,
}

#[cfg(test)]
pub(super) type OrderedLocalWriteHook = Arc<dyn Fn(&Path, OrderedWriteEvent) + Send + Sync>;

#[cfg(test)]
pub(super) static ORDERED_LOCAL_WRITE_HOOK: OnceLock<StdMutex<Option<OrderedLocalWriteHook>>> =
    OnceLock::new();

#[cfg(test)]
fn notify_ordered_write_hook(path: &Path, event: OrderedWriteEvent) {
    if let Some(hook) = ORDERED_LOCAL_WRITE_HOOK
        .get()
        .and_then(|slot| slot.lock().unwrap().clone())
    {
        hook(path, event);
    }
}

#[cfg(test)]
struct LocalReadHookExit(Option<(LocalCompactReadHook, PathBuf)>);

#[cfg(test)]
impl Drop for LocalReadHookExit {
    fn drop(&mut self) {
        if let Some((hook, path)) = self.0.take() {
            hook(&path, false);
        }
    }
}

fn compact_read_chunk_local(
    local_layers: &[Option<LocalCompactLayer>],
    chunk: &CompactChunk,
    buffer: &mut dyn CompactBuffer,
) -> std::result::Result<Vec<SegmentMapping>, (usize, anyhow::Error)> {
    #[cfg(test)]
    let _hook = LOCAL_COMPACT_READ_HOOK
        .get()
        .and_then(|slot| slot.lock().unwrap().clone())
        .and_then(|hook| {
            let path = local_layers
                .iter()
                .flatten()
                .find_map(|layer| layer.path.clone())?;
            hook(&path, true);
            Some(LocalReadHookExit(Some((hook, path))))
        });

    let buffer_slice = buffer.as_mut();
    let mut buffer_offset = 0usize;
    let mut index = Vec::with_capacity(chunk.entries.len());

    let mut run_start = 0usize;
    while run_start < chunk.entries.len() {
        let first = &chunk.entries[run_start];
        let layer_idx = first.tag as usize;
        let local = local_layers
            .get(layer_idx)
            .and_then(Option::as_ref)
            .ok_or_else(|| (layer_idx, anyhow::anyhow!("Invalid layer tag")))?;

        let mut run_end = run_start + 1;
        let mut run_len = first.len;
        while run_end < chunk.entries.len() {
            let previous = &chunk.entries[run_end - 1];
            let next = &chunk.entries[run_end];
            if next.tag as usize != layer_idx
                || previous.src_offset.checked_add(previous.len as u64) != Some(next.src_offset)
            {
                break;
            }
            run_len += next.len;
            run_end += 1;
        }

        let got = local
            .read_at_into_sync(
                first.src_offset,
                &mut buffer_slice[buffer_offset..buffer_offset + run_len],
            )
            .map_err(|error| (layer_idx, error))?;
        if got != run_len {
            return Err((
                layer_idx,
                anyhow::anyhow!(
                    "failed to read {} bytes from source layer {} at offset {}, got {}",
                    run_len,
                    layer_idx,
                    first.src_offset,
                    got
                ),
            ));
        }

        for entry in &chunk.entries[run_start..run_end] {
            let block_len = (entry.len / ALIGNMENT_USIZE) as u32;
            let dest_phys = chunk.dest_moffset + (buffer_offset / ALIGNMENT_USIZE) as u64;
            index.push(SegmentMapping::new(
                entry.logical_offset,
                block_len,
                dest_phys,
                false,
                entry.tag,
            ));

            buffer_offset += entry.len;
        }
        run_start = run_end;
    }

    Ok(index)
}

/// Read all entries in `chunk` into a single writer-provided buffer.
///
/// When every referenced source layer has a [`BlockingRead`], the whole chunk read
/// runs in one `spawn_blocking` task so `buffer_unordered`/`buffered` executes
/// reads across multiple OS threads instead of blocking the async worker.
async fn compact_read_chunk(
    src_layers: &[Arc<dyn VirtualFile>],
    local_layers: Option<&Arc<Vec<bool>>>,
    local_read_semaphore: Option<&Arc<Semaphore>>,
    writer: &dyn CompactWriter,
    mut chunk: CompactChunk,
) -> Result<PreparedCompactChunk> {
    let mut buffer = writer.alloc_buffer().await?;
    if let Some(locals) = local_layers {
        let all_local = chunk
            .entries
            .iter()
            .all(|entry| locals.get(entry.tag as usize) == Some(&true));
        if all_local {
            let mut deadline = None;
            loop {
                check_retry_deadline(deadline)?;
                // Only eligibility is cached for the whole compaction. Take
                // current handles for each chunk so later chunks use a file
                // reopened by this operation or by an unrelated reader.
                let mut layers: Vec<Option<LocalCompactLayer>> =
                    (0..src_layers.len()).map(|_| None).collect();
                for entry in &chunk.entries {
                    let tag = entry.tag as usize;
                    if layers[tag].is_none() {
                        layers[tag] = resolve_local_compact_layer(&src_layers[tag]).await;
                    }
                }
                if chunk
                    .entries
                    .iter()
                    .any(|entry| layers[entry.tag as usize].is_none())
                {
                    // A switch may now point to a non-local/non-transparent
                    // source. Its ordinary VirtualFile path remains valid.
                    break;
                }
                let permit = match local_read_semaphore {
                    Some(sem) => Some(
                        Arc::clone(sem)
                            .acquire_owned()
                            .await
                            .context("acquire local compact read permit")?,
                    ),
                    None => None,
                };
                let (read, returned_chunk, returned_buffer, layers) =
                    tokio::task::spawn_blocking(move || -> Result<_> {
                        let _permit = permit;
                        // A queued retry may have exhausted its budget.
                        check_retry_deadline(deadline)?;
                        let read = compact_read_chunk_local(&layers, &chunk, buffer.as_mut());
                        Ok((read, chunk, buffer, layers))
                    })
                    .await
                    .context("join local compact read task")??;
                chunk = returned_chunk;
                buffer = returned_buffer;
                match read {
                    Ok(index) => {
                        return Ok(PreparedCompactChunk {
                            order: chunk.order,
                            destination_offset: chunk.dest_moffset * ALIGNMENT,
                            len: chunk.total_len,
                            buffer,
                            index,
                        });
                    }
                    Err((tag, error)) => {
                        let Some((owner, failed)) = layers[tag]
                            .as_ref()
                            .and_then(|layer| layer.recovery.as_ref())
                        else {
                            return Err(error);
                        };
                        let switch = owner
                            .as_any()
                            .and_then(|any| any.downcast_ref::<SwitchFile>())
                            .expect("local compaction recovery owner is a SwitchFile");
                        // The worker and its permit have been released. Wait
                        // asynchronously on the same recovery gate as normal
                        // reads, retaining the failed generation and deadline.
                        // Keep this larger future out of the successful path.
                        Box::pin(switch.reopen_after_error(failed, error, &mut deadline)).await?;
                    }
                }
                // No part of this chunk reached the writer. Immutable source
                // data can be reread safely into the same owned buffer.
            }
        }
    }

    let buffer_slice = buffer.as_mut().as_mut();
    let mut buffer_offset = 0usize;
    let mut index = Vec::with_capacity(chunk.entries.len());

    let mut run_start = 0usize;
    while run_start < chunk.entries.len() {
        let first = &chunk.entries[run_start];
        let layer_idx = first.tag as usize;
        ensure!(layer_idx < src_layers.len(), "Invalid layer tag");

        let mut run_end = run_start + 1;
        let mut run_len = first.len;
        while run_end < chunk.entries.len() {
            let previous = &chunk.entries[run_end - 1];
            let next = &chunk.entries[run_end];
            if next.tag as usize != layer_idx
                || previous.src_offset.checked_add(previous.len as u64) != Some(next.src_offset)
            {
                break;
            }
            run_len += next.len;
            run_end += 1;
        }

        let got = src_layers[layer_idx]
            .read_at_into(
                first.src_offset,
                &mut buffer_slice[buffer_offset..buffer_offset + run_len],
            )
            .await?;
        ensure!(
            got == run_len,
            "failed to read {} bytes from source layer {} at offset {}, got {}",
            run_len,
            layer_idx,
            first.src_offset,
            got
        );

        for entry in &chunk.entries[run_start..run_end] {
            let block_len = (entry.len / ALIGNMENT_USIZE) as u32;
            let dest_phys = chunk.dest_moffset + (buffer_offset / ALIGNMENT_USIZE) as u64;
            index.push(SegmentMapping::new(
                entry.logical_offset,
                block_len,
                dest_phys,
                false,
                entry.tag,
            ));

            buffer_offset += entry.len;
        }
        run_start = run_end;
    }

    Ok(PreparedCompactChunk {
        order: chunk.order,
        destination_offset: chunk.dest_moffset * ALIGNMENT,
        len: chunk.total_len,
        buffer,
        index,
    })
}

async fn compact_write_chunk(
    writer: &dyn CompactWriter,
    prepared: PreparedCompactChunk,
) -> Result<(usize, Vec<SegmentMapping>)> {
    writer
        .write(prepared.buffer, prepared.destination_offset, prepared.len)
        .await?;
    Ok((prepared.order, prepared.index))
}

async fn compact_copy_chunk(
    src_layers: &[Arc<dyn VirtualFile>],
    local_layers: Option<&Arc<Vec<bool>>>,
    local_read_semaphore: Option<&Arc<Semaphore>>,
    writer: &dyn CompactWriter,
    chunk: CompactChunk,
) -> Result<(usize, Vec<SegmentMapping>)> {
    let prepared = compact_read_chunk(
        src_layers,
        local_layers,
        local_read_semaphore,
        writer,
        chunk,
    )
    .await?;
    compact_write_chunk(writer, prepared).await
}

// ---------------------------------------------------------------------------
// Legacy per-mapping copy — used only when COMPACT_ZERO_DETECTION_ENABLED
// ---------------------------------------------------------------------------

/// Copy data blocks for a single mapping, with optional zero-block detection.
///
/// Kept as a fallback for the zero-detection path which may change the output
/// size per mapping and therefore cannot be pre-chunked.
async fn compact_copy_mapping_with_zero_detection(
    src_layers: &[Arc<dyn VirtualFile>],
    writer: &dyn CompactWriter,
    mapping: SegmentMapping,
    moffset: u64,
) -> Result<(u64, Vec<SegmentMapping>)> {
    let layer_idx = mapping.tag as usize;
    ensure!(layer_idx < src_layers.len(), "Invalid layer tag");

    let mut src_offset = mapping.moffset * ALIGNMENT;
    let mut remaining = mapping.length() as u64 * ALIGNMENT;
    let mut dest_offset = moffset * ALIGNMENT;
    let mut written_bytes = 0u64;
    let buf_size = writer.buffer_size();
    ensure!(
        buf_size.is_multiple_of(ALIGNMENT_USIZE),
        "CompactWriter buffer size {buf_size} not aligned"
    );

    let mut index = Vec::new();
    let mut segment = SegmentMapping::new(mapping.offset(), 0, moffset, false, mapping.tag);
    let mut data = Vec::with_capacity(buf_size);

    while remaining > 0 {
        let step = min(remaining as usize, buf_size);
        let chunk = src_layers[layer_idx].read_at(src_offset, step).await?;
        ensure!(
            chunk.len() == step,
            "failed to read {} bytes from source layer {} at offset {}, got {}",
            step,
            layer_idx,
            src_offset,
            chunk.len()
        );

        data.clear();
        let mut prev_end_blocks = 0usize;
        let mut zero_detected = false;
        let mut have_detection = false;

        for block_begin in (0..step).step_by(ALIGNMENT_USIZE) {
            let block_end = block_begin + ALIGNMENT_USIZE;
            let is_zero = compact_is_zero_block(&chunk[block_begin..block_end]);
            if is_zero {
                if have_detection && !zero_detected && segment.length() > 0 {
                    push_compact_segment(
                        &chunk,
                        &mut data,
                        &mut prev_end_blocks,
                        false,
                        &mut segment,
                        &mut index,
                    );
                }
                segment.segment.length += 1;
                zero_detected = true;
                have_detection = true;
                continue;
            }

            if have_detection && zero_detected {
                push_compact_segment(
                    &chunk,
                    &mut data,
                    &mut prev_end_blocks,
                    true,
                    &mut segment,
                    &mut index,
                );
            }
            segment.segment.length += 1;
            zero_detected = false;
            have_detection = true;
        }

        if segment.length() > 0 {
            push_compact_segment(
                &chunk,
                &mut data,
                &mut prev_end_blocks,
                have_detection && zero_detected,
                &mut segment,
                &mut index,
            );
        }

        if !data.is_empty() {
            writer.write_all_at(&data, dest_offset).await?;
            dest_offset += data.len() as u64;
            written_bytes += data.len() as u64;
        }

        src_offset += step as u64;
        remaining -= step as u64;
    }

    Ok((written_bytes / ALIGNMENT, index))
}

// ---------------------------------------------------------------------------
// compact_to — main entry point
// ---------------------------------------------------------------------------

/// Compact a set of LSMT source layers into a single sealed overlaybd data file.
///
/// Reads every [`SegmentMapping`] in `mappings` from `src_layers` (resolving
/// the LSMT stack top-down) and writes the compacted data plus a fresh
/// [`HeaderTrailer`] to the destination specified in `commit_args`.
///
/// # Parameters
///
/// - `src_layers`: Ordered slice of source layer files, the order should be:
///   [top, top - 1, ..., bottom, upper]
/// - `mappings`: Pre-computed logical-to-physical segment mappings that cover
///   the region to be compacted. Typically produced by an [`Index`] lookup.
/// - `virtual_size`: The virtual disk size (in bytes) to record in the output
///   header.
/// - `commit_args`: Owns the destination writer ([`CommitArgs::writer`]) as well
///   as optional metadata (UUID, parent UUID, user tag) and the I/O concurrency
///   level. Ownership is taken so the writer can be driven to completion without
///   requiring an extra `Arc` clone at the call site. If you need to inspect or
///   reuse the writer after the call, clone the inner `Arc<dyn CompactWriter>`
///   before wrapping it in [`CommitArgs`].
///
/// # Returns
///
/// Returns the final physical byte descriptor when the writer tracks a digest,
/// or `None` otherwise, after writing the trailer and finalizing the output.
/// Finalization does not imply syncing to stable storage. Returns an error on
/// any read, write, or finalization failure.
pub async fn compact_to(
    src_layers: &[Arc<dyn VirtualFile>],
    mappings: &[SegmentMapping],
    virtual_size: u64,
    commit_args: CommitArgs,
) -> Result<Option<LayerDescriptor>> {
    let mut header = HeaderTrailer::new();
    header.size = U32::new(size_of::<HeaderTrailer>() as u32);
    header.virtual_size = U64::new(virtual_size);
    header.set_header();
    header.set_data_file();
    header.set_sealed();
    // Keep parity with OverlayBD C++: when commit UUID is not provided, use nil UUID.
    let commit_uuid = commit_args.uuid.unwrap_or_else(Uuid::nil);
    header.set_uuid(&commit_uuid);
    fill_uuid_field(&mut header.parent_uuid, commit_args.parent_uuid);
    fill_user_tag(&mut header.user_tag, commit_args.user_tag.as_deref());

    let mut header_buf = vec![0u8; HEADER_SIZE as usize];
    let header_bytes = header.as_bytes();
    header_buf[..header_bytes.len()].copy_from_slice(header_bytes);

    let writer = commit_args.writer;
    let concurrency = commit_args.concurrency.max(1);

    writer.write_all_at(&header_buf, 0).await?;

    let mut compact_index: Vec<SegmentMapping> = Vec::with_capacity(mappings.len());
    let mut dest_moffset = HEADER_SIZE / ALIGNMENT;

    if COMPACT_ZERO_DETECTION_ENABLED {
        // Legacy per-mapping path. Zero detection may change the output size
        // per mapping, so we cannot pre-chunk or pre-compute offsets.
        for m in mappings {
            if m.zeroed {
                let mut zero = *m;
                zero.moffset = NO_PHYSICAL_OFFSET;
                compact_index.push(zero);
                continue;
            }
            let (written_blocks, entries) = compact_copy_mapping_with_zero_detection(
                src_layers,
                writer.as_ref(),
                *m,
                dest_moffset,
            )
            .await?;
            compact_index.extend(entries);
            dest_moffset += written_blocks;
        }
    } else {
        // Phase 1: Pack non-zeroed mappings into buffer-sized chunks.
        //
        // Each chunk aggregates data from one or more mappings (possibly from
        // different source layers) up to `writer.buffer_size()` bytes. Large
        // mappings that exceed the buffer size are split across chunks.
        //
        // Zeroed mappings don't consume destination space — they are recorded
        // directly in `compact_index` and skipped during chunking.
        let buf_size = writer.buffer_size();
        ensure!(
            buf_size >= ALIGNMENT_USIZE && buf_size.is_multiple_of(ALIGNMENT_USIZE),
            "CompactWriter buffer size {buf_size} not aligned"
        );
        let mut chunks: Vec<CompactChunk> = Vec::new();
        let mut current_chunk: Option<CompactChunk> = None;
        let mut chunk_order = 0usize;

        for m in mappings {
            if m.zeroed {
                let mut zero = *m;
                zero.moffset = NO_PHYSICAL_OFFSET;
                compact_index.push(zero);
                // NOTE: no need to advance dest_moffset, as this is a zero segement,
                // does not occupy space in dset file.
                continue;
            }

            let mut remaining = m.length() as usize * ALIGNMENT_USIZE;
            let mut src_off = m.moffset * ALIGNMENT;
            let mut logical_off = m.offset();

            while remaining > 0 {
                let chunk = current_chunk.get_or_insert_with(|| {
                    let c = CompactChunk {
                        entries: Vec::new(),
                        dest_moffset,
                        total_len: 0,
                        order: chunk_order,
                    };
                    chunk_order += 1;
                    c
                });

                let space = buf_size - chunk.total_len;
                let take = remaining
                    .min(space)
                    .min(Segment::MAX_LENGTH as usize * ALIGNMENT_USIZE);

                chunk.entries.push(CompactChunkEntry {
                    tag: m.tag,
                    src_offset: src_off,
                    len: take,
                    logical_offset: logical_off,
                });
                chunk.total_len += take;

                let blocks_taken = (take / ALIGNMENT_USIZE) as u64;
                logical_off += blocks_taken;
                src_off += take as u64;
                remaining -= take;
                dest_moffset += blocks_taken;

                if chunk.total_len >= buf_size {
                    chunks.push(current_chunk.take().unwrap());
                }
            }
        }
        // Flush remaining partial chunk.
        if let Some(chunk) = current_chunk.take() {
            chunks.push(chunk);
        }

        // Phase 2: Copy data blocks, potentially in parallel.
        let local_layers: Option<Arc<Vec<bool>>> = {
            let mut mapped = Vec::with_capacity(src_layers.len());
            for layer in src_layers {
                mapped.push(resolve_local_compact_layer(layer).await.is_some());
            }
            mapped.iter().any(|&local| local).then(|| Arc::new(mapped))
        };
        let all_local_sources = local_layers
            .as_ref()
            .is_some_and(|layers| layers.iter().all(|&local| local));
        let concurrency = if all_local_sources {
            concurrency.min(MAX_LOCAL_COMPACT_READ_CONCURRENCY)
        } else {
            concurrency
        };
        let local_read_semaphore = (!all_local_sources
            && local_layers.is_some()
            && concurrency > MAX_LOCAL_COMPACT_READ_CONCURRENCY)
            .then(|| Arc::new(Semaphore::new(MAX_LOCAL_COMPACT_READ_CONCURRENCY)));
        if concurrency == 1 {
            for chunk in chunks {
                let (_, entries) = compact_copy_chunk(
                    src_layers,
                    local_layers.as_ref(),
                    local_read_semaphore.as_ref(),
                    writer.as_ref(),
                    chunk,
                )
                .await?;
                compact_index.extend(entries);
            }
        } else if writer.requires_ordered_writes() {
            let src_layers: Arc<[Arc<dyn VirtualFile>]> = Arc::from(src_layers.to_vec());
            let mut prepared = stream::iter(chunks)
                .map(|chunk| {
                    let layers = src_layers.clone();
                    let locals = local_layers.clone();
                    let local_sem = local_read_semaphore.clone();
                    let writer = writer.clone();
                    async move {
                        compact_read_chunk(
                            &layers,
                            locals.as_ref(),
                            local_sem.as_ref(),
                            writer.as_ref(),
                            chunk,
                        )
                        .await
                    }
                })
                .buffered(concurrency);

            if let Some(local_dest) = writer
                .as_any()
                .and_then(|any| any.downcast_ref::<VirtualFileWriter>())
                .and_then(VirtualFileWriter::buffered_local_file)
                .map(LocalFile::clone_handle)
            {
                struct CancelOnDrop(Arc<AtomicBool>);
                impl Drop for CancelOnDrop {
                    fn drop(&mut self) {
                        self.0.store(true, Ordering::Release);
                    }
                }

                let cancelled = Arc::new(AtomicBool::new(false));
                let (tx, mut rx) = tokio::sync::mpsc::channel::<(u64, usize, Box<dyn CompactBuffer>)>(
                    ORDERED_LOCAL_WRITE_CHANNEL_CAPACITY,
                );
                // Declared after `tx` so cancellation flips before `tx` closes.
                let _cancel_guard = CancelOnDrop(Arc::clone(&cancelled));
                let (done_tx, done_rx) = tokio::sync::oneshot::channel::<Result<()>>();
                let writer_cancelled = Arc::clone(&cancelled);
                #[cfg(test)]
                let dest_path = local_dest.path().to_path_buf();
                // Dedicated OS thread avoids occupying Tokio's blocking pool
                // while idle on `blocking_recv()`, preventing reader/writer
                // starvation deadlocks on bounded blocking pools.
                std::thread::Builder::new()
                    .name("overlaybd-compact-writer".to_string())
                    .spawn(move || {
                        let res = (|| -> Result<()> {
                            while let Some((offset, len, buffer)) = rx.blocking_recv() {
                                if writer_cancelled.load(Ordering::Acquire) {
                                    return Ok(());
                                }
                                let data = AsRef::<[u8]>::as_ref(buffer.as_ref());
                                ensure!(
                                    len <= data.len(),
                                    "ordered local compact write len exceeds buffer range"
                                );
                                let written =
                                    local_dest.write_at_sync_pwrite(offset, &data[..len])?;
                                ensure!(
                                    written == len,
                                    "ordered local compact short write at offset {}: expected {}, got {}",
                                    offset,
                                    len,
                                    written
                                );
                                #[cfg(test)]
                                notify_ordered_write_hook(
                                    local_dest.path(),
                                    OrderedWriteEvent::Written,
                                );
                            }
                            Ok(())
                        })();
                        #[cfg(test)]
                        notify_ordered_write_hook(local_dest.path(), OrderedWriteEvent::Exited);
                        let _ = done_tx.send(res);
                    })
                    .context("spawn ordered local compact writer thread")?;

                let mut read_err: Option<anyhow::Error> = None;
                while let Some(chunk) = prepared.next().await {
                    match chunk {
                        Ok(chunk) => {
                            compact_index.extend(chunk.index);
                            if tx
                                .send((chunk.destination_offset, chunk.len, chunk.buffer))
                                .await
                                .is_err()
                            {
                                break;
                            }
                            #[cfg(test)]
                            notify_ordered_write_hook(&dest_path, OrderedWriteEvent::Enqueued);
                        }
                        Err(err) => {
                            cancelled.store(true, Ordering::Release);
                            read_err = Some(err);
                            break;
                        }
                    }
                }
                drop(tx);
                let write_result = done_rx
                    .await
                    .context("join ordered local compact writer thread")?;
                if let Some(err) = read_err {
                    return Err(err);
                }
                write_result?;
            } else {
                while let Some(chunk) = prepared.next().await {
                    let (_, entries) = compact_write_chunk(writer.as_ref(), chunk?).await?;
                    compact_index.extend(entries);
                }
            }
        } else {
            // `buffer_unordered` already caps in-flight chunk copies at
            // `concurrency`, so no extra semaphore is needed here.
            let src_layers: Arc<[Arc<dyn VirtualFile>]> = Arc::from(src_layers.to_vec());
            let mut results: Vec<(usize, Vec<SegmentMapping>)> = stream::iter(chunks)
                .map(|chunk| {
                    let writer = writer.clone();
                    let layers = src_layers.clone();
                    let locals = local_layers.clone();
                    let local_sem = local_read_semaphore.clone();
                    async move {
                        compact_copy_chunk(
                            &layers,
                            locals.as_ref(),
                            local_sem.as_ref(),
                            writer.as_ref(),
                            chunk,
                        )
                        .await
                    }
                })
                .buffer_unordered(concurrency)
                .collect::<Vec<_>>()
                .await
                .into_iter()
                .collect::<Result<Vec<_>>>()?;
            results.sort_by_key(|(order, _)| *order);
            for (_, entries) in results {
                compact_index.extend(entries);
            }
        }
    }

    // Phase 3: Write the index and trailer.
    // Zeroed mappings were pushed in phase 1 while data entries arrive in
    // phase 2; restore logical-offset order before compressing so that
    // partition_point lookups in ReadOnlyIndex see a sorted index.
    compact_index.sort_unstable();
    compress_raw_index(&mut compact_index);

    let index_offset = dest_moffset * ALIGNMENT;
    let mut index_bytes = Vec::with_capacity(compact_index.len() * size_of::<DiskSegmentMapping>());
    for m in &compact_index {
        let dm = DiskSegmentMapping::from_memory(m);
        index_bytes.extend_from_slice(dm.as_bytes());
    }

    let n_per_block = 4096 / size_of::<DiskSegmentMapping>();
    let remainder = compact_index.len() % n_per_block;
    let padding_count = if remainder > 0 {
        n_per_block - remainder
    } else {
        0
    };

    append_invalid_index_padding(&mut index_bytes, padding_count);

    writer.write_all_at(&index_bytes, index_offset).await?;

    let index_size = compact_index.len() as u64 + padding_count as u64;
    let mut trailer_offset = index_offset + index_bytes.len() as u64;

    if !trailer_offset.is_multiple_of(4096) {
        let pad_len = 4096 - (trailer_offset % 4096);
        let pad = vec![0u8; pad_len as usize];
        writer.write_all_at(&pad, trailer_offset).await?;
        trailer_offset += pad_len;
    }

    let mut trailer = header;
    trailer.set_trailer();
    trailer.index_offset = U64::new(index_offset);
    trailer.index_size = U64::new(index_size);

    let mut trailer_buf = vec![0u8; 4096];
    let trailer_bytes_enc = trailer.as_bytes();
    trailer_buf[..trailer_bytes_enc.len()].copy_from_slice(trailer_bytes_enc);
    writer.write_all_at(&trailer_buf, trailer_offset).await?;
    writer.finalize().await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detected_zero_does_not_advance_compact_data_cursor() {
        let chunk = [0xAB; 2 * ALIGNMENT_USIZE];
        let mut data = Vec::new();
        let mut prev_end_blocks = 0;
        let mut segment = SegmentMapping::new(0, 1, 8, false, 0);
        let mut index = Vec::new();
        push_compact_segment(
            &chunk,
            &mut data,
            &mut prev_end_blocks,
            true,
            &mut segment,
            &mut index,
        );
        assert!(data.is_empty());
        assert_eq!(
            index[0],
            SegmentMapping::new(0, 1, NO_PHYSICAL_OFFSET, true, 0)
        );
        assert_eq!(segment, SegmentMapping::new(1, 0, 8, false, 0));

        segment.segment.length = 1;
        push_compact_segment(
            &chunk,
            &mut data,
            &mut prev_end_blocks,
            false,
            &mut segment,
            &mut index,
        );
        assert_eq!(data.as_slice(), &[0xAB; ALIGNMENT_USIZE]);
        assert_eq!(index[1], SegmentMapping::new(1, 1, 8, false, 0));
        assert_eq!(segment, SegmentMapping::new(2, 0, 9, false, 0));
    }
}

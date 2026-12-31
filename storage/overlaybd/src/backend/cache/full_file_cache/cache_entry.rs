use anyhow::{anyhow, bail, Result};
// Aliased to `_`: the trait methods are what we want, and the name `Context` is
// already taken by `std::task::Context` below.
use anyhow::Context as _;
use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use roaring::RoaringBitmap;
use std::collections::HashMap;
use std::fs::OpenOptions;
use std::future::Future;
use std::os::fd::AsFd;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll};
use zerocopy::U64;

use super::super::meta::{
    now_unix_nanos, BlockLoadState, CacheMetaDisk, CacheMetaDiskHeader, EntryPaths,
};
use super::super::PAGE_SIZE;
use super::cache_pool::FileCacheBackendOptions;
use super::checksum::{subblock_size_for_block, CacheBlockChecksums, VerifyResult};
use crate::sys;
use storage_util::{MMapRegion, MMapRegionSlice};

// Query once for all cache pools. The host page size can differ from the
// cache's 4 KiB block alignment (e.g. 16 KiB on native Apple Silicon macOS).
static MMAP_PAGE_SIZE: LazyLock<u64> = LazyLock::new(|| {
    // SAFETY: sysconf has no pointer arguments or additional preconditions.
    let raw = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    // sysconf reports failure as -1. Fall back to the cache block alignment
    // rather than rounding every mapping up to u64::MAX.
    match u64::try_from(raw) {
        Ok(page_size) if page_size > 0 => page_size,
        _ => {
            tracing::warn!(
                page_size = raw,
                fallback = PAGE_SIZE,
                "invalid host page size; using cache block alignment for mmap accounting"
            );
            PAGE_SIZE
        }
    }
});

/// The core per-cache-entry object. One per remote file (keyed by cache_id).
///
/// All mutable state is internally synchronised so the struct can be shared
/// via `Arc<CacheFile>` without any external lock.
pub(crate) struct CacheEntry {
    // Immutable identity (set at creation, never changed)
    pub(crate) cache_id: String,
    pub(crate) key: String,
    pub(crate) paths: EntryPaths,
    pub(crate) block_size: u64,

    // Hot: block presence bitmap (checked on every read)
    /// Each bit represents whether a [block_size][Self::block_size] block has been
    /// refilled in the cache.
    pub(crate) index: RwLock<RoaringBitmap>,
    // Hot: per-block inflight dedup (only accessed on miss)
    pub(crate) block_states: Mutex<HashMap<u64, BlockLoadState>>,
    /// Shared in-flight uncached source reads, one per block: the first
    /// reader publishes a shared future and concurrent readers await a clone
    /// of it, so the source is read once. Independent of the refill election
    /// in `block_states`.
    pub(crate) miss_fanouts: Mutex<MissFanouts>,

    /// Memory-mapped region over the data file for zero-copy I/O
    pub(crate) mem_region: MMapRegion,
    /// Sparse data file (e.g., the backing file of [mem_region][Self::mem_region])
    pub(crate) data_file: std::fs::File,
    /// Optional per-subblock CRC32C table (`crc.bin`); `None` when checksums
    /// are disabled so no checksum file is created, read, or synced.
    pub(crate) checksums: Option<CacheBlockChecksums>,
    // Size (atomic for lock-free reads)
    pub(crate) source_size: AtomicU64,
    // Stats (all AtomicU64 — no mutex needed)
    pub(crate) last_access_nanos: AtomicU64,
    pub(crate) hits: AtomicU64,
    pub(crate) misses: AtomicU64,
    pub(crate) refills: AtomicU64,
    // Dirty flag: set whenever bitmap or metadata changes
    pub(crate) dirty: AtomicBool,
    // Open-file reference count
    pub(crate) open_count: AtomicUsize,
    /// Coordinates block refills and zero-copy reads with logical eviction of
    /// this entry. Eviction takes the write side; refills and returned read
    /// slices hold read permits.
    pub(crate) refill_eviction_barrier: Arc<tokio::sync::RwLock<()>>,
}

/// Shared in-flight uncached source read of one block: any awaiter's poll
/// drives the fetch, and every awaiter receives a clone of the output
/// (errors are Arc-wrapped so the output is `Clone`).
pub(crate) type SharedBlockRead = futures_util::future::Shared<
    futures_util::future::BoxFuture<'static, Result<Bytes, Arc<anyhow::Error>>>,
>;

/// Per-entry registry of in-flight uncached block reads.
#[derive(Default)]
pub(crate) struct MissFanouts {
    pub(crate) next_round: u64,
    pub(crate) inflight: HashMap<u64, MissFanout>,
}

/// One in-flight uncached source read shared across concurrent readers of a
/// block. `round` distinguishes successive fetches for the same block so late
/// cleanup from an earlier round cannot disturb a newer one; `waiters` tracks
/// live awaiters so cancelling all waiters drops and unregisters the fetch.
pub(crate) struct MissFanout {
    pub(crate) round: u64,
    pub(crate) waiters: usize,
    pub(crate) future: SharedBlockRead,
}

impl std::fmt::Debug for CacheEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CacheEntry")
            .field("cache_id", &self.cache_id)
            .field("key", &self.key)
            .field("source_size", &self.source_size.load(Ordering::Relaxed))
            .field("open_count", &self.open_count.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

// ---------------------------------------------------------------------------
// Result of polling block load state
// ---------------------------------------------------------------------------

pub(crate) enum AcquireRefillResult {
    /// Block is already cached.
    InCache,
    /// We became the loader; proceed to fetch from source.
    ShouldLoad,
}

// ---------------------------------------------------------------------------
// Disk range reservation
// ---------------------------------------------------------------------------

/// Outcome of preallocating a byte range of the sparse data file.
pub(crate) enum RangeAllocation {
    /// Disk blocks are reserved; a punch can roll the range back.
    Reserved,
    /// The platform or filesystem cannot reserve a range; nothing was reserved
    /// and writes through the mmap keep the pre-reservation behavior — meaning
    /// the SIGBUS-on-full-disk hazard this reservation exists to remove is
    /// still present. This is the case on **all** of macOS, not just exotic
    /// filesystems; see [`sys::reserve_space`] for why.
    Unsupported,
}

/// Bytes owner for zero-copy cached reads. Keeps the mmap slice alive and
/// holds a read permit on the entry's refill/eviction barrier for the
/// lifetime of the returned `Bytes`, so a hole-punching eviction cannot run
/// while the data is still being consumed.
struct CachedBlockBytes {
    slice: MMapRegionSlice,
    _guard: tokio::sync::OwnedRwLockReadGuard<()>,
}

impl AsRef<[u8]> for CachedBlockBytes {
    fn as_ref(&self) -> &[u8] {
        self.slice.as_ref()
    }
}

/// RAII guard for a reserved-but-not-yet-published disk range, returned by
/// [`CacheEntry::reserve_range`]. Dropping an armed guard punches the range
/// back to a hole so a failed or cancelled refill leaves no allocated disk
/// blocks that capacity accounting never saw. Call
/// [`commit`](Self::commit) once the covered blocks are published.
///
/// The guard is armed only when the reservation actually happened, so on a
/// platform reporting [`RangeAllocation::Unsupported`] the whole mechanism is
/// inert — including the partially-written-page cleanup it provides on drop.
pub(crate) struct ReservedRange<'a> {
    entry: &'a CacheEntry,
    offset: u64,
    len: u64,
    armed: bool,
}

impl ReservedRange<'_> {
    /// Keep the reservation. Call this after the covered data is fully
    /// written and before publishing the blocks in the bitmap, so an armed
    /// guard never coexists with published blocks.
    pub(crate) fn commit(mut self) {
        self.armed = false;
    }
}

impl Drop for ReservedRange<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        // Best-effort: the range was never published, so leaving it allocated
        // only wastes disk until the entry is evicted (whole-file punch).
        if let Err(err) =
            sys::release_space_hint(self.entry.data_file.as_fd(), self.offset, self.len)
        {
            tracing::warn!(
                cache_id = %self.entry.cache_id,
                offset = self.offset,
                len = self.len,
                %err,
                "failed to punch back reserved cache range"
            );
        }
    }
}

// ---------------------------------------------------------------------------
// AcquireRefillFut — custom Future for block load deduplication
// ---------------------------------------------------------------------------

pub(crate) struct AcquireRefillFut<'a> {
    pub(crate) cache_entry: &'a CacheEntry,
    pub(crate) block_id: u64,
}

impl<'a> Future for AcquireRefillFut<'a> {
    type Output = AcquireRefillResult;

    fn poll(self: Pin<&mut Self>, ctx: &mut Context<'_>) -> Poll<Self::Output> {
        let index = self.cache_entry.index.read();
        if index.contains(self.block_id as u32) {
            return Poll::Ready(AcquireRefillResult::InCache);
        }

        let mut block_states = self.cache_entry.block_states.lock();

        use std::collections::hash_map::Entry;
        match block_states.entry(self.block_id) {
            Entry::Occupied(mut entry) => {
                let waker = ctx.waker();
                let BlockLoadState { wakers } = entry.get_mut();
                if wakers.iter().all(|w| !w.will_wake(waker)) {
                    wakers.push(waker.clone());
                }
                Poll::Pending
            }
            Entry::Vacant(entry) => {
                entry.insert(BlockLoadState { wakers: vec![] });
                Poll::Ready(AcquireRefillResult::ShouldLoad)
            }
        }
    }
}

impl CacheEntry {
    /// Page-rounded size of this entry's mapping, even if readers also hold it.
    pub(crate) fn mmap_bytes(&self) -> u64 {
        (self.mem_region.len() as u64).next_multiple_of(*MMAP_PAGE_SIZE)
    }

    fn account_mapping(region: &mut MMapRegion, total: Arc<AtomicU64>) -> Result<()> {
        let bytes = (region.len() as u64).next_multiple_of(*MMAP_PAGE_SIZE);
        let on_unmap_total = total.clone();
        region.on_unmap(move || {
            on_unmap_total.fetch_sub(bytes, Ordering::Relaxed);
        })?;
        // The mapping is still exclusively owned here. Count it only after
        // registering the callback, before sharing it with any readers.
        total.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Construction
    // -----------------------------------------------------------------------

    /// Create a new cache entry. Opens/creates the sparse data file and
    /// mmaps it into process memory.
    ///
    /// Returns an error if `source_size` is 0, since mmap requires a
    /// non-zero length.
    pub(crate) fn create(
        cache_id: String,
        key: String,
        source_size: u64,
        options: &FileCacheBackendOptions,
        paths: EntryPaths,
        mmap_bytes: Arc<AtomicU64>,
    ) -> Result<Arc<Self>> {
        if source_size == 0 {
            bail!("cannot create cache entry with source_size == 0");
        }

        std::fs::create_dir_all(&paths.dir)?;

        let data_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&paths.data_path)?;

        // Make it a sparse file of the right size.
        data_file.set_len(source_size)?;

        let mut mem_region = MMapRegion::from_fd(&data_file, 0, source_size as usize)
            .map_err(|e| anyhow!("mmap cache data file: {e}"))?;
        Self::account_mapping(&mut mem_region, mmap_bytes)?;

        let checksums = if options.checksum {
            Some(CacheBlockChecksums::open_or_create(
                &paths.crc_path,
                source_size,
                options.block_size,
                subblock_size_for_block(options.block_size),
            )?)
        } else {
            None
        };

        Ok(Arc::new(Self {
            cache_id,
            key,
            paths,
            block_size: options.block_size,
            index: RwLock::new(RoaringBitmap::new()),
            block_states: Mutex::new(HashMap::new()),
            data_file,
            checksums,
            mem_region,
            source_size: AtomicU64::new(source_size),
            last_access_nanos: AtomicU64::new(now_unix_nanos()),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            refills: AtomicU64::new(0),
            dirty: AtomicBool::new(false),
            open_count: AtomicUsize::new(0),
            miss_fanouts: Mutex::new(MissFanouts::default()),
            refill_eviction_barrier: Arc::new(tokio::sync::RwLock::new(())),
        }))
    }

    /// Reconstruct from persisted state on disk.
    ///
    /// On recovery, the persisted bitmap may be a subset of the actual data on disk
    /// (if a crash happened between a data write and a metadata checkpoint). This is
    /// safe: missing blocks will simply be re-fetched from the source.
    pub(crate) async fn load_from_disk(
        cache_id: String,
        paths: EntryPaths,
        options: &FileCacheBackendOptions,
        mmap_bytes: Arc<AtomicU64>,
    ) -> Result<Arc<Self>> {
        // Verify data file exists
        if !paths.meta_path.try_exists()? {
            bail!("cache meta not exists");
        }
        // Load meta.bin
        let meta = match CacheMetaDisk::load_from_path(&paths.meta_path).await {
            Ok(m) => m,
            Err(err) => {
                // Corrupt metadata → discard this entry.
                return Err(err);
            }
        };

        // Verify data file exists
        if !paths.data_path.try_exists()? {
            bail!("cache data file not exists");
        }

        // Open the existing data file.
        let data_file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&paths.data_path)?;

        // Ensure file size matches source_size.
        let source_size = meta.header.source_size.get();
        let file_len = data_file.metadata()?.len();
        if file_len != source_size {
            bail!("cache data file size {file_len} not match those in meta {source_size}");
        }

        if source_size == 0 {
            bail!("cannot load cache entry with source_size == 0");
        }

        // Reject persisted metadata whose block_size does not match the
        // current configuration.  The bitmap indices are only meaningful
        // under the original block_size; using a different value would
        // map block IDs to wrong file offsets.
        let meta_block_size = meta.header.block_size.get();
        if meta_block_size != options.block_size {
            bail!(
                "cache block_size mismatch: persisted {meta_block_size}, config {}",
                options.block_size
            );
        }

        let mut mem_region = MMapRegion::from_fd(&data_file, 0, source_size as usize)
            .map_err(|e| anyhow!("mmap cache data file on load: {e}"))?;
        Self::account_mapping(&mut mem_region, mmap_bytes)?;

        let checksums = if options.checksum {
            Some(CacheBlockChecksums::open(
                &paths.crc_path,
                source_size,
                options.block_size,
                subblock_size_for_block(options.block_size),
            )?)
        } else {
            None
        };

        Ok(Arc::new(Self {
            cache_id,
            key: meta.key,
            paths,
            block_size: options.block_size,
            index: RwLock::new(meta.bitmap),
            block_states: Mutex::new(HashMap::new()),
            data_file,
            checksums,
            mem_region,
            source_size: AtomicU64::new(source_size),
            last_access_nanos: AtomicU64::new(meta.header.last_access_unix_nanos.get()),
            hits: AtomicU64::new(meta.header.hits.get()),
            misses: AtomicU64::new(meta.header.misses.get()),
            refills: AtomicU64::new(meta.header.refills.get()),
            dirty: AtomicBool::new(false),
            open_count: AtomicUsize::new(0),
            miss_fanouts: Mutex::new(MissFanouts::default()),
            refill_eviction_barrier: Arc::new(tokio::sync::RwLock::new(())),
        }))
    }

    // -----------------------------------------------------------------------
    // Block I/O — zero-copy via mmap
    // -----------------------------------------------------------------------

    /// Read a cached block. Returns `None` if the block is not in the bitmap
    /// or if an eviction of this entry is pending or running (reported as a
    /// miss; the caller refills or falls back to the source).
    ///
    /// The returned `Bytes` is backed by the mmap region (zero-copy) and holds
    /// a read permit on the refill/eviction barrier for its whole lifetime, so
    /// the data cannot be hole-punched while it is still being consumed.
    pub(crate) fn read_block(&self, block_id: u64) -> Result<Option<Bytes>> {
        // Take the read permit first: the bitmap check must not race with an
        // eviction that clears the bitmap and hole-punches the data file. A
        // failed try-read (an eviction is pending or running) is reported as a
        // miss; the caller refills or falls back to the source.
        let Ok(guard) = self.refill_eviction_barrier.clone().try_read_owned() else {
            return Ok(None);
        };

        if !self.index.read().contains(block_id as u32) {
            return Ok(None);
        }

        let block_size = self.block_size;
        let source_size = self.source_size.load(Ordering::Relaxed);
        let offset = block_id.saturating_mul(block_size);
        if offset >= source_size {
            return Ok(None);
        }

        let want = source_size.saturating_sub(offset).min(block_size) as usize;

        let slice = self.mem_region.subslice(offset, want).ok_or_else(|| {
            anyhow!(
                "mmap subslice out of range: offset={offset}, want={want}, region_len={}",
                self.mem_region.len()
            )
        })?;

        Ok(Some(Bytes::from_owner(CachedBlockBytes {
            slice,
            _guard: guard,
        })))
    }

    /// Reserve disk blocks for `[offset, offset + len)` of the sparse data
    /// file before writing through the mmap region.
    ///
    /// Writing into an unallocated hole of a shared file mapping makes the
    /// kernel allocate blocks at page-fault time; if the filesystem is out of
    /// space that fault fails and the process gets SIGBUS instead of an error
    /// return. Allocating up front turns disk exhaustion into a plain ENOSPC
    /// that the refill path can surface, after which reads fall back to the
    /// source. Platforms and filesystems that cannot reserve a range keep the
    /// old behavior and report [`RangeAllocation::Unsupported`]; that covers
    /// all of macOS, so this protection is Linux-only in practice.
    ///
    /// Call this directly only when no fallible or cancellable step sits
    /// between the reservation and publication of the covered blocks;
    /// otherwise use [`reserve_range`](Self::reserve_range) so a failure
    /// rolls the reservation back.
    pub(crate) fn ensure_range_allocated(&self, offset: u64, len: u64) -> Result<RangeAllocation> {
        if len == 0 {
            return Ok(RangeAllocation::Unsupported);
        }
        // The reservation never moves the file length; the entry is rejected on
        // reload if the data file size drifts from source_size.
        match sys::reserve_space(self.data_file.as_fd(), offset, len) {
            Ok(()) => Ok(RangeAllocation::Reserved),
            // The platform or filesystem cannot reserve a range. Not an error:
            // the caller has to keep working without a reservation, which is
            // the pre-reservation behavior. Whole platforms land here — macOS
            // has no interior-range equivalent of `fallocate` at all — so
            // failing instead would break every refill there.
            Err(err) if err.is_unsupported() => Ok(RangeAllocation::Unsupported),
            Err(err) => Err(anyhow!(
                "preallocate cache range failed: offset={offset}, len={len}: {err}"
            )),
        }
    }

    /// Reserve `[offset, offset + len)` and return a guard that punches the
    /// range back to a hole on drop unless [`ReservedRange::commit`] is
    /// called first.
    ///
    /// Use this when a fallible or cancellable step (such as an async source
    /// read into the mmap) runs between reservation and publication: the
    /// guard guarantees a failed refill leaves neither allocated-but-
    /// unaccounted disk blocks nor partially written pages behind.
    ///
    /// # Punch invariant
    ///
    /// While the guard is armed, no block overlapping the range may be
    /// published in the bitmap and the caller must be the sole elected
    /// loader for every covered block — dropping the guard zeroes the range.
    pub(crate) fn reserve_range(&self, offset: u64, len: u64) -> Result<ReservedRange<'_>> {
        let armed = matches!(
            self.ensure_range_allocated(offset, len)?,
            RangeAllocation::Reserved
        );
        Ok(ReservedRange {
            entry: self,
            offset,
            len,
            armed,
        })
    }

    /// Write a block via the mmap region and mark it in the bitmap.
    ///
    /// The block's disk range is preallocated first so a full disk surfaces
    /// as ENOSPC instead of SIGBUS. No rollback is needed: nothing between
    /// the reservation and the bitmap publication below can fail or be
    /// cancelled, and callers may overwrite already cached blocks, which a
    /// punch-based rollback would corrupt.
    ///
    /// # Safety invariant
    /// The acquire/finish refill protocol guarantees at most one writer per
    /// block, so the `get_mut` call does not race with concurrent readers or
    /// writers for the same byte range.
    pub(crate) fn write_block(&self, block_id: u64, data: &[u8]) -> Result<()> {
        // Persist checksums before reserving data space so no fallible step
        // sits between `ensure_range_allocated` and `mark_block_cached`.
        self.record_block_checksums(block_id, data)?;

        let offset = block_id.saturating_mul(self.block_size);
        self.ensure_range_allocated(offset, data.len() as u64)?;

        let buf = unsafe {
            self.mem_region.get_mut(offset, data.len()).ok_or_else(|| {
                anyhow!(
                    "mmap get_mut out of range: offset={offset}, len={}, region_len={}",
                    data.len(),
                    self.mem_region.len()
                )
            })?
        };
        buf.copy_from_slice(data);

        self.mark_block_cached(block_id);
        Ok(())
    }

    /// Record per-subblock checksums for `block_id` when checksums are enabled.
    /// No-op when `self.checksums` is `None`.
    pub(crate) fn record_block_checksums(&self, block_id: u64, block_data: &[u8]) -> Result<()> {
        if let Some(checksums) = &self.checksums {
            checksums.write_block_checksums(block_id, block_data)?;
        }
        Ok(())
    }

    /// Verify the subblocks overlapping `range` within `block_data` when
    /// checksums are enabled. Always returns `VerifyResult::Valid` when
    /// `self.checksums` is `None`.
    pub(crate) fn verify_block_range(
        &self,
        block_id: u64,
        block_data: &[u8],
        range: std::ops::Range<usize>,
    ) -> Result<VerifyResult> {
        match &self.checksums {
            Some(checksums) => checksums.verify_block_range(block_id, block_data, range),
            None => Ok(VerifyResult::Valid),
        }
    }

    /// Try to remove a corrupted block from the in-memory bitmap so a
    /// subsequent refill can overwrite and repair it from the source.
    ///
    /// Uses non-blocking `try_write()` on `refill_eviction_barrier`: another
    /// reader — or even the same caller holding a zero-copy `CachedBlockBytes`
    /// (`&[u8]`) returned by an earlier `read_at` — may currently hold a read
    /// permit into `mem_region`. Blocking with `write().await` would deadlock
    /// when the same task holds an earlier `Bytes`, and overwriting without the
    /// write lock would alias active readers.
    ///
    /// Returns:
    /// - `Some(removed_bytes)` if the write lock was acquired (0 if already absent).
    /// - `None` if a reader/refill currently holds the barrier; the caller
    ///   should fall back directly to the source without in-place overwrite.
    pub(crate) fn try_invalidate_block_for_repair(&self, block_id: u64) -> Option<u64> {
        let Ok(_barrier) = self.refill_eviction_barrier.try_write() else {
            return None;
        };
        if !self.index.write().remove(block_id as u32) {
            return Some(0);
        }
        self.dirty.store(true, Ordering::Relaxed);
        let source_size = self.source_size.load(Ordering::Relaxed);
        let offset = block_id.saturating_mul(self.block_size);
        Some(source_size.saturating_sub(offset).min(self.block_size))
    }

    /// Evict all cached blocks within this CacheFile.
    ///
    /// Uses `fallocate(PUNCH_HOLE | KEEP_SIZE)` to release disk blocks and
    /// page cache. This avoids munmap/remap while still freeing resources.
    #[cfg(test)]
    pub(crate) async fn evict_all_blocks(self: &Arc<Self>) -> Result<u64> {
        self.evict_all_blocks_with(|_| {}).await
    }

    fn clear_blocks_with_barrier(
        &self,
        barrier: tokio::sync::OwnedRwLockWriteGuard<()>,
    ) -> (tokio::sync::OwnedRwLockWriteGuard<()>, u64, u64) {
        // Clear the in-memory bitmap before any destructive filesystem
        // operation: from here on every read misses and falls back to the
        // source, so a failure partway can never leave a bitmap that claims
        // cached data whose blocks are already gone.
        let source_size = self.source_size.load(Ordering::Relaxed);
        let bytes_before = {
            let mut index = self.index.write();
            let bytes = Self::cached_bytes_for_bitmap(&index, self.block_size, source_size);
            index.clear();
            bytes
        };
        self.dirty.store(true, Ordering::Relaxed);
        (barrier, bytes_before, source_size)
    }

    /// Acquire the refill/eviction write barrier, clear the in-memory bitmap,
    /// and return `(barrier, bytes_cleared, source_size)` for blocking disk
    /// reclamation.
    pub(crate) async fn begin_evict_all_blocks(
        self: &Arc<Self>,
    ) -> (tokio::sync::OwnedRwLockWriteGuard<()>, u64, u64) {
        // Hold the write side across bitmap clearing, metadata removal, and
        // hole punching so no refill can publish into the entry afterward.
        let barrier = self.refill_eviction_barrier.clone().write_owned().await;
        self.clear_blocks_with_barrier(barrier)
    }

    /// Non-blocking variant of [`begin_evict_all_blocks`](Self::begin_evict_all_blocks)
    /// for automatic eviction: returns `None` immediately when a reader (such as
    /// a caller holding zero-copy `Bytes`) or refill holds the barrier, avoiding
    /// deadlock while `eviction_lock` is held.
    pub(crate) fn try_begin_evict_all_blocks(
        self: &Arc<Self>,
    ) -> Option<(tokio::sync::OwnedRwLockWriteGuard<()>, u64, u64)> {
        let barrier = self
            .refill_eviction_barrier
            .clone()
            .try_write_owned()
            .ok()?;
        Some(self.clear_blocks_with_barrier(barrier))
    }

    /// Synchronous disk reclamation phase paired with `begin_evict_all_blocks`.
    /// Must run on a blocking thread while holding `barrier`.
    pub(crate) fn finish_evict_all_blocks_blocking(
        &self,
        barrier: tokio::sync::OwnedRwLockWriteGuard<()>,
        source_size: u64,
    ) -> Result<()> {
        // Cancellation of any waiting future must not let refills or
        // checkpoints race with this task's unlink and hole punch.
        let _barrier = barrier;
        let parent = std::fs::File::open(&self.paths.dir)
            .context("open cache metadata directory for sync")?;
        // Remove the on-disk index before punching: a crash after the
        // punch with meta.bin still present would otherwise reload a
        // bitmap claiming blocks the punch already released.
        match std::fs::remove_file(&self.paths.meta_path) {
            Ok(_) => {}
            Err(err) if err.raw_os_error() == Some(libc::ENOENT) => {}
            Err(err) => return Err(err.into()),
        }
        // Persist the removal before destroying the data. Even ENOENT
        // can follow an earlier removal that was not yet synchronized.
        sys::sync_directory(&parent).context("sync cache metadata removal")?;
        if source_size > 0 {
            // The bitmap was cleared above, so the bytes are already
            // logically gone; this is purely about getting the disk space
            // back. Failure still propagates: an eviction that cannot
            // reclaim must not look like it succeeded.
            sys::release_space_hint(self.data_file.as_fd(), 0, source_size)
                .with_context(|| format!("release {source_size} cached bytes"))?;
        }
        if let Some(checksums) = &self.checksums {
            checksums.evict_all()?;
        }
        Ok(())
    }

    /// Evict all cached blocks within this CacheFile, invoking `on_cleared`
    /// synchronously with the logically evicted byte count immediately after
    /// clearing the in-memory bitmap (before any fallible or cancellable disk
    /// reclamation runs).
    ///
    /// Callers tracking aggregate cached bytes should subtract inside
    /// `on_cleared` (without blocking filesystem probes) so that a failure or
    /// cancellation during disk reclamation cannot permanently leak bytes that
    /// are already cleared from the bitmap, and refresh disk pressure after
    /// reclamation completes.
    async fn evict_all_blocks_with_prepared<F>(
        self: &Arc<Self>,
        prepared: (tokio::sync::OwnedRwLockWriteGuard<()>, u64, u64),
        on_cleared: F,
    ) -> Result<u64>
    where
        F: FnOnce(u64),
    {
        let (barrier, bytes_before, source_size) = prepared;
        if bytes_before > 0 {
            on_cleared(bytes_before);
        }

        // Filesystem operations can block under disk pressure — exactly when
        // eviction runs — so keep them off the async executor.
        let entry = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            entry.finish_evict_all_blocks_blocking(barrier, source_size)
        })
        .await??;

        Ok(bytes_before)
    }

    pub(crate) async fn evict_all_blocks_with<F>(self: &Arc<Self>, on_cleared: F) -> Result<u64>
    where
        F: FnOnce(u64),
    {
        let prepared = self.begin_evict_all_blocks().await;
        self.evict_all_blocks_with_prepared(prepared, on_cleared)
            .await
    }

    /// Non-blocking variant of [`evict_all_blocks_with`](Self::evict_all_blocks_with)
    /// for automatic eviction. Returns `Ok(None)` if the refill/eviction barrier
    /// is currently held.
    pub(crate) async fn try_evict_all_blocks_with<F>(
        self: &Arc<Self>,
        on_cleared: F,
    ) -> Result<Option<u64>>
    where
        F: FnOnce(u64),
    {
        let Some(prepared) = self.try_begin_evict_all_blocks() else {
            return Ok(None);
        };
        self.evict_all_blocks_with_prepared(prepared, on_cleared)
            .await
            .map(Some)
    }

    // -----------------------------------------------------------------------
    // Direct mmap access for zero-copy refill
    // -----------------------------------------------------------------------

    /// Return a mutable slice into the mmap region for the given block.
    ///
    /// Used by the refill path to let the source write directly into the
    /// page cache, avoiding an intermediate buffer allocation.
    ///
    /// # Safety
    ///
    /// The caller must ensure exclusive access to this block. In the cache
    /// system this is guaranteed by the acquire_refill/finish_refill protocol
    /// (at most one loader per block).
    ///
    /// The caller must also reserve the block's disk range first (via
    /// [`reserve_range`](Self::reserve_range) or
    /// [`ensure_range_allocated`](Self::ensure_range_allocated)); writing the
    /// returned slice over an unallocated hole raises SIGBUS when the disk
    /// is full.
    #[allow(clippy::mut_from_ref)]
    pub(crate) unsafe fn mmap_mut_for_block(
        &self,
        block_id: u64,
        source_size: u64,
    ) -> Result<Option<&mut [u8]>> {
        let offset = block_id.saturating_mul(self.block_size);
        if offset >= source_size {
            return Ok(None);
        }
        let want = (source_size - offset).min(self.block_size) as usize;
        if want == 0 {
            return Ok(None);
        }
        let buf = self.mem_region.get_mut(offset, want).ok_or_else(|| {
            anyhow!(
                "mmap_mut_for_block out of range: offset={offset}, want={want}, region_len={}",
                self.mem_region.len()
            )
        })?;
        Ok(Some(buf))
    }

    /// Mark a block as cached in the bitmap without performing any I/O.
    ///
    /// Used after data has been written directly into the mmap region via
    /// [`mmap_mut_for_block`](Self::mmap_mut_for_block).
    pub(crate) fn mark_block_cached(&self, block_id: u64) {
        self.index.write().insert(block_id as u32);
        self.dirty.store(true, Ordering::Relaxed);
    }

    // -----------------------------------------------------------------------
    // Resize
    // -----------------------------------------------------------------------

    /// Update source_size and truncate blocks beyond the new size.
    pub(crate) fn set_source_size(&self, new_size: u64) -> Result<()> {
        let old_size = self.source_size.load(Ordering::Relaxed);
        if old_size != new_size {
            bail!("CacheEntry does not support change set_source_size");
        }
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Inflight deduplication: waker-based acquire/finish pattern
    // -----------------------------------------------------------------------

    /// Create a future that acquires the right to load `block_id`.
    pub(crate) fn acquire_refill(&self, block_id: u64) -> AcquireRefillFut<'_> {
        AcquireRefillFut {
            cache_entry: self,
            block_id,
        }
    }

    /// Called after a refill attempt completes (success or failure).
    /// Always removes the block from `block_states` and wakes waiters.
    /// On success the bitmap is already set by `do_refill_block`;
    /// on failure/cancellation the block returns to Vacant for retry.
    pub(crate) fn finish_refill(&self, block_id: u64) {
        let wakers = match self.block_states.lock().remove(&block_id) {
            Some(state) => state.wakers,
            None => vec![],
        };
        for w in wakers {
            w.wake();
        }
    }

    /// Unregister an uncached miss fanout if `block_id` still refers to
    /// `round`. Any removed `SharedBlockRead` is dropped after releasing the
    /// lock so dropping its inner fetch future cannot re-enter `miss_fanouts`.
    pub(crate) fn remove_miss_fanout(&self, block_id: u64, round: u64) {
        let _removed = {
            let mut fanouts = self.miss_fanouts.lock();
            match fanouts.inflight.entry(block_id) {
                std::collections::hash_map::Entry::Occupied(slot) if slot.get().round == round => {
                    Some(slot.remove())
                }
                _ => None,
            }
        };
    }

    /// Decrement the live waiter count for `(block_id, round)` and unregister
    /// the entry once no waiters remain. Any removed `SharedBlockRead` is
    /// dropped after releasing the lock to avoid re-entrant locking.
    pub(crate) fn release_miss_fanout_waiter(&self, block_id: u64, round: u64) {
        let _removed = {
            let mut fanouts = self.miss_fanouts.lock();
            match fanouts.inflight.entry(block_id) {
                std::collections::hash_map::Entry::Occupied(mut slot)
                    if slot.get().round == round =>
                {
                    let fanout = slot.get_mut();
                    fanout.waiters = fanout.waiters.saturating_sub(1);
                    if fanout.waiters == 0 {
                        Some(slot.remove())
                    } else {
                        None
                    }
                }
                _ => None,
            }
        };
    }

    // -----------------------------------------------------------------------
    // Metadata & checkpoint
    // -----------------------------------------------------------------------

    /// Total cached bytes according to a bitmap snapshot.
    fn cached_bytes_for_bitmap(index: &RoaringBitmap, block_size: u64, source_size: u64) -> u64 {
        let block_count = index.len();
        if block_count == 0 {
            return 0;
        }
        let full_blocks_bytes = block_count.saturating_sub(1).saturating_mul(block_size);
        let last_block_id = index.max().unwrap_or(0) as u64;
        let last_block_offset = last_block_id.saturating_mul(block_size);
        let last_block_bytes = source_size
            .saturating_sub(last_block_offset)
            .min(block_size);
        full_blocks_bytes.saturating_add(last_block_bytes)
    }

    /// Total cached bytes according to the bitmap.
    pub(crate) fn total_cached_bytes(&self) -> u64 {
        let index = self.index.read();
        let source_size = self.source_size.load(Ordering::Relaxed);
        Self::cached_bytes_for_bitmap(&index, self.block_size, source_size)
    }

    /// Publish a checkpoint after synchronizing the data referenced by its bitmap:
    ///   1. Sync mapped data using the platform-specific synchronization primitive
    ///   2. Sync `crc.bin` (when checksums are enabled)
    ///   3. Write meta.bin atomically (tmp → sync_all → rename)
    ///
    /// After a crash, the persisted bitmap may be a subset of blocks that
    /// are actually on disk. This is safe — the missing blocks will just
    /// be re-fetched from the remote source.
    pub(crate) async fn checkpoint(self: &Arc<Self>) -> Result<()> {
        // Keep checkpoint publication ordered with logical eviction. Without
        // this permit, an older bitmap snapshot could recreate meta.bin after
        // eviction punched the data file and cleared the in-memory bitmap.
        let barrier = self.refill_eviction_barrier.clone().read_owned().await;
        let bitmap_snapshot = self.index.read().clone();

        let meta = CacheMetaDisk {
            header: CacheMetaDiskHeader {
                source_size: U64::new(self.source_size.load(Ordering::Relaxed)),
                block_size: U64::new(self.block_size),
                last_access_unix_nanos: U64::new(self.last_access_nanos.load(Ordering::Relaxed)),
                hits: U64::new(self.hits.load(Ordering::Relaxed)),
                misses: U64::new(self.misses.load(Ordering::Relaxed)),
                refills: U64::new(self.refills.load(Ordering::Relaxed)),
                ..Default::default()
            },
            key: self.key.clone(),
            bitmap: bitmap_snapshot,
        };

        // A blocking task keeps running if this future is cancelled. Give it
        // an Arc clone of the entry and the eviction permit until sync ends.
        let entry = Arc::clone(self);
        let _barrier = tokio::task::spawn_blocking(move || {
            sys::sync_mapped_file(entry.data_file.as_fd(), &entry.mem_region)
                .context("sync mapped cache data")?;
            if let Some(checksums) = &entry.checksums {
                checksums.sync_all()?;
            }
            // Keep eviction excluded through metadata publication as well.
            Ok::<_, anyhow::Error>(barrier)
        })
        .await
        .context("join mapped cache data sync task")??;
        // Publish metadata only after all data and checksum synchronization succeeds.
        meta.write_to_path(&self.paths.meta_path).await?;
        self.dirty.store(false, Ordering::Relaxed);
        Ok(())
    }

    // -----------------------------------------------------------------------
    // LRU / stats helpers
    // -----------------------------------------------------------------------

    pub(crate) fn touch(&self) {
        self.last_access_nanos
            .store(now_unix_nanos(), Ordering::Relaxed);
    }

    pub(crate) fn record_hit(&self) {
        self.hits.fetch_add(1, Ordering::Relaxed);
        self.touch();
    }

    pub(crate) fn record_miss(&self) {
        self.misses.fetch_add(1, Ordering::Relaxed);
        self.touch();
    }

    pub(crate) fn record_refill(&self) {
        self.refills.fetch_add(1, Ordering::Relaxed);
        self.touch();
        self.dirty.store(true, Ordering::Relaxed);
    }

    pub(crate) fn last_access(&self) -> u64 {
        self.last_access_nanos.load(Ordering::Relaxed)
    }

    pub(crate) fn stats_snapshot(&self) -> (u64, u64, u64) {
        (
            self.hits.load(Ordering::Relaxed),
            self.misses.load(Ordering::Relaxed),
            self.refills.load(Ordering::Relaxed),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn test_opts(root: &std::path::Path, checksum: bool) -> FileCacheBackendOptions {
        FileCacheBackendOptions {
            cache_dir: root.to_path_buf(),
            block_size: 256 * 1024,
            checksum,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn checksum_disabled_creates_no_crc_file() {
        let dir = TempDir::new().unwrap();
        let opts = test_opts(dir.path(), false);
        let paths = EntryPaths::new(dir.path(), "entry-no-crc");
        let entry = CacheEntry::create(
            "entry-no-crc".to_string(),
            "k1".to_string(),
            256 * 1024,
            &opts,
            paths.clone(),
            Arc::new(AtomicU64::new(0)),
        )
        .unwrap();

        assert!(entry.checksums.is_none());
        assert!(!paths.crc_path.exists());

        let data = vec![0x5a_u8; 256 * 1024];
        entry.write_block(0, &data).unwrap();
        entry.checkpoint().await.unwrap();
        assert!(!paths.crc_path.exists());

        let loaded = CacheEntry::load_from_disk(
            "entry-no-crc".to_string(),
            paths,
            &opts,
            Arc::new(AtomicU64::new(0)),
        )
        .await
        .unwrap();
        assert!(loaded.checksums.is_none());
    }

    #[tokio::test]
    async fn checksum_enabled_lifecycle_and_legacy_rejection() {
        let dir = TempDir::new().unwrap();
        let opts_on = test_opts(dir.path(), true);
        let paths = EntryPaths::new(dir.path(), "entry-crc");
        let entry = CacheEntry::create(
            "entry-crc".to_string(),
            "k2".to_string(),
            256 * 1024,
            &opts_on,
            paths.clone(),
            Arc::new(AtomicU64::new(0)),
        )
        .unwrap();

        assert!(entry.checksums.is_some());
        assert!(paths.crc_path.exists());

        let data = vec![0x3c_u8; 256 * 1024];
        entry.write_block(0, &data).unwrap();
        assert_eq!(
            entry.verify_block_range(0, &data, 0..4096).unwrap(),
            VerifyResult::Valid
        );
        entry.checkpoint().await.unwrap();

        // Reload with checksum=true succeeds and verifies persisted crc.bin
        let loaded = CacheEntry::load_from_disk(
            "entry-crc".to_string(),
            paths.clone(),
            &opts_on,
            Arc::new(AtomicU64::new(0)),
        )
        .await
        .unwrap();
        assert_eq!(
            loaded
                .verify_block_range(0, &data, 98_304..114_688)
                .unwrap(),
            VerifyResult::Valid
        );

        // Invalidate block for repair clears bitmap and returns cached bytes
        assert_eq!(loaded.try_invalidate_block_for_repair(0), Some(256 * 1024));
        assert_eq!(loaded.try_invalidate_block_for_repair(0), Some(0));
        assert!(loaded.read_block(0).unwrap().is_none());

        // Re-populate, evict_all_blocks preserves crc.bin header
        loaded.write_block(0, &data).unwrap();
        loaded.checkpoint().await.unwrap();
        loaded.evict_all_blocks().await.unwrap();
        assert!(paths.crc_path.exists());
        assert!(!paths.meta_path.exists());

        // Legacy entry without crc.bin is rejected when checksum=true
        let legacy_paths = EntryPaths::new(dir.path(), "entry-legacy");
        let opts_off = test_opts(dir.path(), false);
        let legacy = CacheEntry::create(
            "entry-legacy".to_string(),
            "k3".to_string(),
            256 * 1024,
            &opts_off,
            legacy_paths.clone(),
            Arc::new(AtomicU64::new(0)),
        )
        .unwrap();
        legacy.write_block(0, &data).unwrap();
        legacy.checkpoint().await.unwrap();
        assert!(CacheEntry::load_from_disk(
            "entry-legacy".to_string(),
            legacy_paths,
            &opts_on,
            Arc::new(AtomicU64::new(0)),
        )
        .await
        .is_err());
    }
}

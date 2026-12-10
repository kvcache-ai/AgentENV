use anyhow::{anyhow, ensure, Context, Result};
use std::fs::OpenOptions;
use std::ops::Range;
use std::os::fd::AsFd;
use std::os::unix::fs::FileExt;
use std::path::Path;
use zerocopy::little_endian::{U32, U64};
use zerocopy::{FromBytes, Immutable, IntoBytes};

use super::super::div_round_up;
use crate::sys;

/// Default checksum granularity (16 KiB). Each cache block (`block_size`) is
/// subdivided into fixed-size subblocks of `subblock_size` bytes (a power-of-two
/// divisor of `block_size`), and one CRC32C is stored per subblock.
pub(crate) const DEFAULT_CHECKSUM_SUBBLOCK_SIZE: u64 = 16 * 1024;
const CRC_FILE_MAGIC: u32 = 0x4f42_4343; // "OBCC"
const CRC_FILE_VERSION: u32 = 1;
const CRC_ALGO_CRC32C: u32 = 1;
const CRC_HEADER_SIZE: u64 = 64;
const CRC_ENTRY_SIZE: u64 = 4;

#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable)]
#[repr(C)]
struct ChecksumFileHeader {
    magic: U32,
    version: U32,
    algorithm: U32,
    /// Checksum calculation unit in bytes; must be a power-of-two divisor of
    /// `block_size` (typically `min(block_size, 16 KiB)`).
    subblock_size: U32,
    source_size: U64,
    block_size: U64,
    reserved: [u8; 32],
}

const _: () = assert!(std::mem::size_of::<ChecksumFileHeader>() == CRC_HEADER_SIZE as usize);

/// Return the default checksum subblock size for a given cache `block_size`.
pub(crate) fn subblock_size_for_block(block_size: u64) -> u64 {
    block_size.min(DEFAULT_CHECKSUM_SUBBLOCK_SIZE)
}

/// Compute CRC32C (Castagnoli / iSCSI) via `crc-fast`, mapping 0 to 1 so that
/// an uninitialized/punched 0 slot in `crc.bin` can never match a valid block.
#[inline]
pub(crate) fn compute_subblock_crc32c(data: &[u8]) -> u32 {
    let raw = crc_fast::checksum(crc_fast::CrcAlgorithm::Crc32Iscsi, data) as u32;
    if raw == 0 {
        1
    } else {
        raw
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ChecksumMismatch {
    pub(crate) block_id: u64,
    pub(crate) subblock_index: u64,
    pub(crate) expected: u32,
    pub(crate) actual: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VerifyResult {
    Valid,
    Mismatch(ChecksumMismatch),
}

/// Per-entry persistent checksum table backed by a sparse `crc.bin` file
/// accessed via positional file I/O (`pread`/`pwrite`).
pub(crate) struct CacheBlockChecksums {
    file: std::fs::File,
    source_size: u64,
    block_size: u64,
    /// Checksum calculation unit in bytes; a power-of-two divisor of
    /// `block_size` (typically `min(block_size, 16 KiB)`).
    subblock_size: u64,
    subblocks_per_block: u64,
    total_subblocks: u64,
}

impl CacheBlockChecksums {
    fn validate_geometry(
        source_size: u64,
        block_size: u64,
        subblock_size: u64,
    ) -> Result<(u64, u64, u64)> {
        ensure!(
            source_size > 0,
            "cannot create checksums for source_size == 0"
        );
        ensure!(
            subblock_size > 0
                && subblock_size <= u32::MAX as u64
                && subblock_size.is_power_of_two(),
            "invalid checksum subblock_size: {subblock_size}"
        );
        ensure!(
            block_size >= subblock_size && block_size.is_multiple_of(subblock_size),
            "cache block_size ({block_size}) must be a multiple of checksum subblock_size ({subblock_size})"
        );
        let subblocks_per_block = block_size / subblock_size;
        let total_subblocks = div_round_up(source_size, subblock_size);
        let payload_len = total_subblocks
            .checked_mul(CRC_ENTRY_SIZE)
            .ok_or_else(|| anyhow!("checksum payload size overflow"))?;
        let file_len = CRC_HEADER_SIZE
            .checked_add(payload_len)
            .ok_or_else(|| anyhow!("checksum file size overflow"))?;
        Ok((subblocks_per_block, total_subblocks, file_len))
    }

    /// Open an existing valid `crc.bin` file if present, or create a fresh one
    /// otherwise. Matches `CacheEntry::create`'s `truncate(false)` semantics
    /// (e.g. when `rename` reuses an existing entry directory).
    pub(crate) fn open_or_create(
        path: &Path,
        source_size: u64,
        block_size: u64,
        subblock_size: u64,
    ) -> Result<Self> {
        match Self::open(path, source_size, block_size, subblock_size) {
            Ok(cs) => Ok(cs),
            Err(err) => {
                let is_not_found = err.chain().any(|cause| {
                    cause
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound)
                });
                if !is_not_found {
                    tracing::warn!(
                        path = %path.display(),
                        ?err,
                        "existing crc.bin is invalid or incompatible; recreating"
                    );
                }
                Self::create(path, source_size, block_size, subblock_size)
            }
        }
    }

    /// Create and initialize a new sparse `crc.bin` file with its 64-byte
    /// header.
    fn create(
        path: &Path,
        source_size: u64,
        block_size: u64,
        subblock_size: u64,
    ) -> Result<Self> {
        let (subblocks_per_block, total_subblocks, file_len) =
            Self::validate_geometry(source_size, block_size, subblock_size)?;

        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)
            .with_context(|| format!("create checksum file {}", path.display()))?;

        file.set_len(file_len)
            .with_context(|| format!("set checksum file length to {file_len}"))?;

        let header = ChecksumFileHeader {
            magic: U32::new(CRC_FILE_MAGIC),
            version: U32::new(CRC_FILE_VERSION),
            algorithm: U32::new(CRC_ALGO_CRC32C),
            subblock_size: U32::new(subblock_size as u32),
            source_size: U64::new(source_size),
            block_size: U64::new(block_size),
            reserved: [0u8; 32],
        };
        file.write_all_at(header.as_bytes(), 0)
            .context("write crc.bin header")?;

        Ok(Self {
            file,
            source_size,
            block_size,
            subblock_size,
            subblocks_per_block,
            total_subblocks,
        })
    }

    /// Open and validate an existing `crc.bin` file against expected entry
    /// geometry.
    pub(crate) fn open(
        path: &Path,
        expected_source_size: u64,
        expected_block_size: u64,
        expected_subblock_size: u64,
    ) -> Result<Self> {
        let (subblocks_per_block, total_subblocks, expected_file_len) = Self::validate_geometry(
            expected_source_size,
            expected_block_size,
            expected_subblock_size,
        )?;

        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .with_context(|| format!("open checksum file {}", path.display()))?;

        let file_len = file.metadata()?.len();
        ensure!(
            file_len == expected_file_len,
            "crc.bin size mismatch: got {file_len}, expected {expected_file_len}"
        );

        let mut header_buf = [0u8; CRC_HEADER_SIZE as usize];
        file.read_exact_at(&mut header_buf, 0)
            .context("read crc.bin header")?;
        let header = ChecksumFileHeader::read_from_bytes(&header_buf)
            .map_err(|_| anyhow!("parse crc.bin header failed"))?;

        ensure!(
            header.magic.get() == CRC_FILE_MAGIC,
            "crc.bin magic mismatch: expected 0x{CRC_FILE_MAGIC:08X}, got 0x{:08X}",
            header.magic.get()
        );
        ensure!(
            header.version.get() == CRC_FILE_VERSION,
            "crc.bin version mismatch: expected {CRC_FILE_VERSION}, got {}",
            header.version.get()
        );
        ensure!(
            header.algorithm.get() == CRC_ALGO_CRC32C,
            "crc.bin algorithm mismatch: expected {CRC_ALGO_CRC32C}, got {}",
            header.algorithm.get()
        );
        ensure!(
            u64::from(header.subblock_size.get()) == expected_subblock_size,
            "crc.bin subblock_size mismatch: persisted {}, expected {expected_subblock_size}",
            header.subblock_size.get()
        );
        ensure!(
            header.source_size.get() == expected_source_size,
            "crc.bin source_size mismatch: persisted {}, expected {expected_source_size}",
            header.source_size.get()
        );
        ensure!(
            header.block_size.get() == expected_block_size,
            "crc.bin block_size mismatch: persisted {}, expected {expected_block_size}",
            header.block_size.get()
        );

        Ok(Self {
            file,
            source_size: expected_source_size,
            block_size: expected_block_size,
            subblock_size: expected_subblock_size,
            subblocks_per_block,
            total_subblocks,
        })
    }

    fn expected_block_len(&self, block_id: u64) -> usize {
        self.source_size
            .saturating_sub(block_id.saturating_mul(self.block_size))
            .min(self.block_size) as usize
    }

    /// Compute and persist CRC32C checksums for every subblock covered by
    /// `block_data` of `block_id` using positional write (`pwrite`).
    ///
    /// - `block_id`: zero-based cache block index.
    /// - `block_data`: full byte slice of `block_id` from block offset `0` to
    ///   the end of the block (`min(block_size, source_size - block_id * block_size)`).
    pub(crate) fn write_block_checksums(&self, block_id: u64, block_data: &[u8]) -> Result<()> {
        if block_data.is_empty() {
            return Ok(());
        }
        let expected_len = self.expected_block_len(block_id);
        ensure!(
            block_data.len() == expected_len,
            "write_block_checksums length mismatch for block {block_id}: got {}, expected {expected_len}",
            block_data.len()
        );

        let first_sub = block_id
            .checked_mul(self.subblocks_per_block)
            .ok_or_else(|| anyhow!("subblock index overflow"))?;
        let count = div_round_up(block_data.len() as u64, self.subblock_size);
        ensure!(
            first_sub.saturating_add(count) <= self.total_subblocks,
            "subblock range [{first_sub}..{}) exceeds total_subblocks {}",
            first_sub.saturating_add(count),
            self.total_subblocks
        );

        let mut buf = Vec::with_capacity((count * CRC_ENTRY_SIZE) as usize);
        for chunk in block_data.chunks(self.subblock_size as usize) {
            let crc = compute_subblock_crc32c(chunk);
            buf.extend_from_slice(&crc.to_le_bytes());
        }

        let byte_off = CRC_HEADER_SIZE + first_sub * CRC_ENTRY_SIZE;
        self.file
            .write_all_at(&buf, byte_off)
            .with_context(|| format!("write crc.bin for block {block_id} at offset {byte_off}"))?;
        Ok(())
    }

    /// Verify only the subblocks intersecting `range` within `block_data`.
    ///
    /// - `block_id`: zero-based cache block index.
    /// - `block_data`: full byte slice of `block_id` from block offset `0` to
    ///   the end of the block (`min(block_size, source_size - block_id * block_size)`).
    /// - `range`: block-local byte range (`0..block_data.len()`) requested by
    ///   the caller inside `block_id`, so small reads only verify the
    ///   overlapping `subblock_size` subblocks instead of the entire block.
    ///
    /// Returns `Ok(VerifyResult::Valid)` if all covered subblocks match,
    /// `Ok(VerifyResult::Mismatch(_))` on the first mismatch, or `Err(...)` on
    /// I/O or bounds error.
    pub(crate) fn verify_block_range(
        &self,
        block_id: u64,
        block_data: &[u8],
        range: Range<usize>,
    ) -> Result<VerifyResult> {
        if range.is_empty() {
            return Ok(VerifyResult::Valid);
        }
        let expected_len = self.expected_block_len(block_id);
        ensure!(
            block_data.len() == expected_len,
            "verify_block_range length mismatch for block {block_id}: got {}, expected {expected_len}",
            block_data.len()
        );
        ensure!(
            range.start <= range.end && range.end <= block_data.len(),
            "verify_block_range out of bounds: range={range:?}, block_len={}",
            block_data.len()
        );

        let first_local = range.start / (self.subblock_size as usize);
        let last_local = (range.end - 1) / (self.subblock_size as usize);
        let base_sub = block_id
            .checked_mul(self.subblocks_per_block)
            .ok_or_else(|| anyhow!("subblock index overflow"))?;
        let first_global = base_sub + first_local as u64;
        let count = (last_local - first_local + 1) as u64;
        ensure!(
            first_global.saturating_add(count) <= self.total_subblocks,
            "verify_block_range subblocks [{first_global}..{}) out of bounds (total {})",
            first_global.saturating_add(count),
            self.total_subblocks
        );

        // Read all needed CRC entries in a single pread.
        let mut stored_buf = vec![0u8; (count * CRC_ENTRY_SIZE) as usize];
        let byte_off = CRC_HEADER_SIZE + first_global * CRC_ENTRY_SIZE;
        self.file
            .read_exact_at(&mut stored_buf, byte_off)
            .with_context(|| format!("read crc.bin for block {block_id} at offset {byte_off}"))?;

        for (i, local_sub) in (first_local..=last_local).enumerate() {
            let expected = u32::from_le_bytes(
                stored_buf[i * 4..(i + 1) * 4]
                    .try_into()
                    .map_err(|_| anyhow!("short crc entry slice"))?,
            );
            let data_start = local_sub * (self.subblock_size as usize);
            let data_end = (data_start + self.subblock_size as usize).min(block_data.len());
            let actual = compute_subblock_crc32c(&block_data[data_start..data_end]);
            if expected != actual {
                return Ok(VerifyResult::Mismatch(ChecksumMismatch {
                    block_id,
                    subblock_index: base_sub + local_sub as u64,
                    expected,
                    actual,
                }));
            }
        }
        Ok(VerifyResult::Valid)
    }

    /// Flush all checksum writes to disk (called during checkpoint before
    /// publishing `meta.bin`).
    pub(crate) fn sync_all(&self) -> Result<()> {
        self.file.sync_all().context("sync crc.bin")
    }

    /// Evict all cached checksums by releasing disk space for the payload
    /// `[CRC_HEADER_SIZE..file_len)` while preserving the 64-byte header
    /// (called during `CacheEntry::evict_all_blocks`).
    pub(crate) fn evict_all(&self) -> Result<()> {
        let payload_len = self.total_subblocks * CRC_ENTRY_SIZE;
        if payload_len > 0 {
            sys::release_space_hint(self.file.as_fd(), CRC_HEADER_SIZE, payload_len)
                .with_context(|| format!("release {payload_len} crc.bin payload bytes"))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn patterned_block(len: usize, seed: u8) -> Vec<u8> {
        (0..len)
            .map(|i| seed.wrapping_add((i.wrapping_mul(31) >> 3) as u8))
            .collect()
    }

    #[test]
    fn roundtrip_256k_block_and_partial_range_verify() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("crc.bin");
        let block_size = 256 * 1024;
        let sub_size = subblock_size_for_block(block_size);
        assert_eq!(sub_size, 16 * 1024);
        let source_size = block_size * 2 + 20_000;

        let cs = CacheBlockChecksums::create(&path, source_size, block_size, sub_size).unwrap();
        let b0 = patterned_block(block_size as usize, 1);
        let b2 = patterned_block(20_000, 9);
        cs.write_block_checksums(0, &b0).unwrap();
        cs.write_block_checksums(2, &b2).unwrap();
        drop(cs);

        // Reopen and verify
        let cs = CacheBlockChecksums::open(&path, source_size, block_size, sub_size).unwrap();
        assert_eq!(
            cs.verify_block_range(0, &b0, 0..4096).unwrap(),
            VerifyResult::Valid
        );
        assert_eq!(
            cs.verify_block_range(0, &b0, 98_304..114_688).unwrap(),
            VerifyResult::Valid
        );
        assert_eq!(
            cs.verify_block_range(2, &b2, 16_384..20_000).unwrap(),
            VerifyResult::Valid
        );

        // Corrupt 16 KiB at offset 98304 (exact reproduction of macOS mmap hole)
        let mut corrupted = b0.clone();
        corrupted[98_304..114_688].fill(0);

        // Reading an untouched subblock still passes
        assert_eq!(
            cs.verify_block_range(0, &corrupted, 0..4096).unwrap(),
            VerifyResult::Valid
        );
        // Reading the corrupted 16 KiB subblock fails with exact subblock index (6)
        let VerifyResult::Mismatch(err) = cs
            .verify_block_range(0, &corrupted, 98_304..102_400)
            .unwrap()
        else {
            panic!("expected checksum mismatch");
        };
        assert_eq!(err.block_id, 0);
        assert_eq!(err.subblock_index, 6);
        assert_ne!(err.expected, err.actual);

        // Unwritten block 1 (zeroed slot in crc.bin) fails even for all-zero data
        let zeros = vec![0u8; block_size as usize];
        let VerifyResult::Mismatch(err) = cs.verify_block_range(1, &zeros, 0..4096).unwrap() else {
            panic!("expected checksum mismatch for unwritten block");
        };
        assert_eq!(err.block_id, 1);
        assert_eq!(err.expected, 0);
        assert_ne!(err.actual, 0);
    }

    #[test]
    fn works_with_4k_block_size() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("crc.bin");
        let block_size = 4096;
        let sub_size = subblock_size_for_block(block_size);
        assert_eq!(sub_size, 4096);

        let cs = CacheBlockChecksums::create(&path, 8192, block_size, sub_size).unwrap();
        let b0 = patterned_block(4096, 42);
        cs.write_block_checksums(0, &b0).unwrap();
        assert_eq!(
            cs.verify_block_range(0, &b0, 512..1024).unwrap(),
            VerifyResult::Valid
        );
    }

    #[test]
    fn open_rejects_missing_or_mismatched_header() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("crc.bin");

        assert!(CacheBlockChecksums::open(&path, 256 * 1024, 256 * 1024, 16 * 1024).is_err());

        let _cs = CacheBlockChecksums::create(&path, 256 * 1024, 256 * 1024, 16 * 1024).unwrap();
        assert!(CacheBlockChecksums::open(&path, 512 * 1024, 256 * 1024, 16 * 1024).is_err());
        assert!(CacheBlockChecksums::open(&path, 256 * 1024, 256 * 1024, 4 * 1024).is_err());
    }
}

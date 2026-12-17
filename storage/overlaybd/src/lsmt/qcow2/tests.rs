use super::*;
use crate::backend::local::LocalFile;
use crate::index_file::{
    merge_files_ro, open_file_index, open_file_ro, open_files_ro,
    open_files_ro_with_premerged_cache, CommitArgs, PremergedIndexCachePolicy,
};
use anyhow::bail;
use async_trait::async_trait;
use bytes::Bytes;
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

const CLUSTER: u64 = 65536;
const VSIZE: u64 = 3 * CLUSTER + 512;

#[test]
fn incremental_mappings_match_batch_compression() {
    let mut raw = (0..256)
        .map(|i| SegmentMapping::new(i * 128, 128, i * 128, false, 0))
        .collect::<Vec<_>>();
    raw.extend([32768, 32896].map(|i| SegmentMapping::new(i, 128, NO_PHYSICAL_OFFSET, true, 0)));
    let mut mappings = Vec::new();
    for &mapping in &raw {
        push_mapping(&mut mappings, mapping);
    }
    crate::lsmt::index::compress_raw_index(&mut raw);
    assert_eq!(mappings, raw);
}

/// Record reads to distinguish metadata loading from payload access.
struct RecordedFile {
    bytes: Bytes,
    reads: Mutex<Vec<(u64, usize)>>,
    #[cfg(feature = "io-uring")]
    ctx_reads: Mutex<Vec<u64>>,
}

#[async_trait]
impl VirtualFile for RecordedFile {
    async fn size(&self) -> Result<u64> {
        Ok(self.bytes.len() as u64)
    }
    async fn read_at(&self, off: u64, n: usize) -> Result<Bytes> {
        self.reads.lock().unwrap().push((off, n));
        let start = (off as usize).min(self.bytes.len());
        Ok(self.bytes.slice(start..(start + n).min(self.bytes.len())))
    }
    #[cfg(feature = "io-uring")]
    fn read_at_into_with_ctx<'a>(
        &'a self,
        _: crate::io::virtual_file::IoCtx<'a>,
        offset: u64,
        dst: &'a mut [u8],
    ) -> crate::io::virtual_file::LocalBoxFuture<'a, Result<usize>> {
        self.ctx_reads.lock().unwrap().push(offset);
        Box::pin(self.read_at_into(offset, dst))
    }
    async fn write_at(&self, _: u64, _: &[u8]) -> Result<usize> {
        bail!("read only")
    }
}

/// `[header | L1 | refcount | L2]` occupy the first 4 clusters; payload clusters
/// start at `4 * CLUSTER`.
struct Image {
    bytes: Vec<u8>,
}

impl Image {
    fn new(version: u32, vsize: u64, backing: Option<&str>) -> Self {
        let c = CLUSTER as usize;
        let mut b = vec![0u8; 8 * c];
        b[..4].copy_from_slice(SIGNATURE);
        b[4..8].copy_from_slice(&version.to_be_bytes());
        b[20..24].copy_from_slice(&16u32.to_be_bytes()); // 64 KiB clusters
        b[24..32].copy_from_slice(&vsize.to_be_bytes());
        b[36..40].copy_from_slice(&1u32.to_be_bytes()); // One L1 entry covers all test disks.
        b[40..48].copy_from_slice(&CLUSTER.to_be_bytes()); // L1 at cluster 1
        b[48..56].copy_from_slice(&(2 * CLUSTER).to_be_bytes()); // refcounts at cluster 2
        b[56..60].copy_from_slice(&1u32.to_be_bytes());
        if version == 3 {
            b[100..104].copy_from_slice(&104u32.to_be_bytes());
        }
        if let Some(name) = backing {
            let boff = 128u64;
            b[8..16].copy_from_slice(&boff.to_be_bytes());
            b[16..20].copy_from_slice(&(name.len() as u32).to_be_bytes());
            b[boff as usize..boff as usize + name.len()].copy_from_slice(name.as_bytes());
        }
        // L1[0] points to L2 table at cluster 3.
        b[c..c + 8].copy_from_slice(&(COPIED | (3 * CLUSTER)).to_be_bytes());
        Self { bytes: b }
    }

    fn l2(&mut self, idx: usize, entry: u64) {
        let off = 3 * CLUSTER as usize + idx * 8;
        self.bytes[off..off + 8].copy_from_slice(&entry.to_be_bytes());
    }

    fn put(&mut self, off: u64, data: Vec<u8>) {
        let start = off as usize;
        self.bytes[start..start + data.len()].copy_from_slice(&data);
    }

    fn file(self) -> Arc<RecordedFile> {
        Arc::new(RecordedFile {
            bytes: self.bytes.into(),
            reads: Mutex::default(),
            #[cfg(feature = "io-uring")]
            ctx_reads: Mutex::default(),
        })
    }
}

fn base_image() -> Image {
    let mut img = Image::new(3, VSIZE, None);
    for (guest, physical, fill) in [(0, 4, 0xaa), (1, 5, 0xbb), (3, 6, 0xdd)] {
        img.l2(guest, COPIED | (physical * CLUSTER));
        img.put(physical * CLUSTER, vec![fill; CLUSTER as usize]);
    }
    img
}

pub(in crate::lsmt) fn qcow2_base() -> Arc<dyn VirtualFile> {
    base_image().file()
}

fn err_text<T>(res: Result<T>) -> String {
    format!("{:#}", res.err().expect("expected error"))
}

#[tokio::test]
async fn qcow2_open_touches_only_tables_and_pread_touches_only_payload() -> Result<()> {
    let src = base_image().file();
    let view = open_file_ro(src.clone()).await?;
    assert_eq!(view.size().await?, VSIZE);
    assert!(src
        .reads
        .lock()
        .unwrap()
        .drain(..)
        .all(|(off, n)| off + n as u64 <= 4 * CLUSTER));

    let buf = view.read_at(CLUSTER - 512, 1024).await?;
    assert_eq!(&buf[..512], &[0xaa; 512]);
    assert_eq!(&buf[512..], &[0xbb; 512]);
    let tail = view.read_at(3 * CLUSTER, 1024).await?;
    assert_eq!(tail.len(), 512);
    assert_eq!(&tail[..], &[0xdd; 512]);

    let reads = src.reads.lock().unwrap();
    assert!(!reads.is_empty());
    assert!(reads.iter().all(|&(off, _)| off >= 4 * CLUSTER));
    Ok(())
}

#[tokio::test]
async fn qcow2_backing_chain_inherits_holes_masks_zeros_and_checks_structure() -> Result<()> {
    let dir = TempDir::new()?;
    let base = qcow2_base();

    let mut child_img = Image::new(3, VSIZE, Some("original-name.qcow2"));
    // Cluster 0: explicit zero masks base 0xaa; cluster 1: hole inherits base 0xbb;
    // cluster 2: child writes 0xcc over base hole.
    child_img.l2(0, 1);
    child_img.l2(2, COPIED | (4 * CLUSTER));
    child_img.put(4 * CLUSTER, vec![0xcc; CLUSTER as usize]);
    let child: Arc<dyn VirtualFile> = child_img.file();

    let standalone = open_file_ro(child.clone()).await?;
    let mut expected = vec![0; VSIZE as usize];
    expected[2 * CLUSTER as usize..3 * CLUSTER as usize].fill(0xcc);
    assert_eq!(standalone.read_at(0, expected.len()).await?[..], expected);

    let cache = TempDir::new()?;
    let view = open_files_ro_with_premerged_cache(
        &[base.clone(), child.clone()],
        cache.path(),
        PremergedIndexCachePolicy::hybrid(1),
    )
    .await?;
    assert_eq!(cache.path().read_dir()?.count(), 0);
    expected[CLUSTER as usize..2 * CLUSTER as usize].fill(0xbb);
    expected[3 * CLUSTER as usize..].fill(0xdd);
    assert_eq!(view.read_at(0, expected.len()).await?[..], expected);
    let output = Arc::new(LocalFile::new(dir.path().join("partial.commit"))?);
    let args = CommitArgs::new(output.clone());
    merge_files_ro(std::slice::from_ref(&child), args).await?;
    let restacked = open_files_ro(&[base.clone(), output]).await?;
    assert_eq!(restacked.read_at(0, expected.len()).await?[..], expected);
    let reversed = open_files_ro(&[child, base.clone()]).await;
    assert!(err_text(reversed).contains("must be the bottom layer"));
    let wrong = Image::new(3, VSIZE + 512, Some("base.qcow2")).file();
    assert!(err_text(open_files_ro(&[base, wrong.clone()]).await).contains("virtual size mismatch"));
    // Reject incompatible parents before reading L1/L2 tables.
    assert!(wrong
        .reads
        .lock()
        .unwrap()
        .iter()
        .all(|&(off, len)| off + len as u64 <= CLUSTER));
    Ok(())
}

#[tokio::test]
async fn qcow2_rejects_unsupported_and_corrupt_headers() -> Result<()> {
    // Unsupported version and encryption are 32-bit fields.
    for (field, value) in [(4, 4u32), (32, 1)] {
        let mut img = base_image();
        img.bytes[field..field + 4].copy_from_slice(&value.to_be_bytes());
        assert!(open_file_ro(img.file()).await.is_err());
    }
    let l2 = 3 * CLUSTER as usize;
    let eof = 8 * CLUSTER - 1;
    for (field, value) in [
        (72, 1),                // dirty
        (72, 4),                // external data
        (72, COMPRESSION_TYPE), // missing codec
        (CLUSTER as usize, 99 * CLUSTER),
        (l2, 99 * CLUSTER),
        (l2, COMPRESSED | COPIED | (4 * CLUSTER)),
        (l2, COMPRESSED | eof),
        (l2, COMPRESSED | (1 << 54) | (eof + 1 - 512)), // missing entire sector
    ] {
        let mut img = base_image();
        img.bytes.truncate(eof as usize);
        img.bytes[field..field + 8].copy_from_slice(&value.to_be_bytes());
        let err = err_text(open_file_ro(img.file()).await);
        assert!(err.contains("QCOW2"), "{field}: {value:#x}: {err}");
    }
    let mut v2 = Image::new(2, CLUSTER, None);
    v2.l2(0, 1); // explicit zero requires v3
    assert!(open_file_ro(v2.file()).await.is_err());
    Ok(())
}

#[tokio::test]
async fn qcow2_index_and_native_commit_restrictions() -> Result<()> {
    let dir = TempDir::new()?;
    let base = qcow2_base();
    let view = open_file_ro(base.clone()).await?;
    let idx = open_file_index(base).await?;
    assert_eq!(idx.mappings(), view.index_view().unwrap().mappings());

    let dest = |name: &str| -> Result<Arc<dyn VirtualFile>> {
        Ok(Arc::new(LocalFile::new(dir.path().join(name))?))
    };
    assert!(err_text(view.commit(dest("commit")?).await).contains("native sealed LSMT"));
    assert!(err_text(
        view.commit_preserving_metadata(CommitArgs::new(dest("preserve")?))
            .await
    )
    .contains("native sealed LSMT"));

    Ok(())
}

#[tokio::test]
async fn compressed_clusters_are_lazy_and_bounded() -> Result<()> {
    let mut img = base_image();
    img.bytes[72..80].copy_from_slice(&8u64.to_be_bytes());
    img.bytes[100..104].copy_from_slice(&112u32.to_be_bytes());
    img.bytes[104] = 1;
    let off = 7 * CLUSTER + 507;
    img.l2(0, COMPRESSED | (1 << 54) | off);
    img.bytes.truncate(off as usize);
    img.bytes
        .extend(zstd::bulk::compress(&vec![0x77; CLUSTER as usize], 1)?);
    img.l2(2, COMPRESSED | (6 * CLUSTER)); // invalid payload
    let src = img.file();
    let view = open_file_ro(src.clone()).await?;
    assert!(src
        .reads
        .lock()
        .unwrap()
        .drain(..)
        .all(|(o, n)| o + n as u64 <= 4 * CLUSTER));
    let data = view.read_at(CLUSTER - 512, 1024).await?;
    assert_eq!(&data[..512], &[0x77; 512]);
    assert_eq!(&data[512..], &[0xbb; 512]);
    assert!(view.read_at(2 * CLUSTER, 512).await.is_err());
    assert!(open_file_index(src).await.is_err());
    Ok(())
}

fn deflate(fill: u8, len: usize) -> Result<Vec<u8>> {
    use std::io::Write;
    let mut encoder =
        flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(&vec![fill; len])?;
    Ok(encoder.finish()?)
}

#[cfg(feature = "io-uring")]
#[tokio::test]
#[ignore = "requires io_uring_setup"]
async fn qcow2_forwards_ctx_for_raw_and_compressed_reads() -> Result<()> {
    use crate::io::virtual_file::IoCtx;
    use storage_util::io_ring::AsyncIoRingBuilder;

    let ring = AsyncIoRingBuilder::new().build()?;
    let ctx = IoCtx::new(&ring);
    let mut img = base_image();
    img.l2(1, COMPRESSED | (5 * CLUSTER));
    img.put(5 * CLUSTER, deflate(0x55, CLUSTER as usize)?);
    let src = img.file();
    let view = open_file_ro(src.clone()).await?;
    let data = view.read_at_with_ctx(ctx, CLUSTER - 512, 1024).await?;
    assert_eq!(&data[..512], &[0xaa; 512]);
    assert_eq!(&data[512..], &[0x55; 512]);
    let mut reads = src.ctx_reads.lock().unwrap();
    reads.sort_unstable();
    assert_eq!(*reads, [5 * CLUSTER - 512, 5 * CLUSTER]);
    Ok(())
}

#[tokio::test]
async fn deflate_requires_exact_cluster_size() -> Result<()> {
    for len in [CLUSTER - 1, CLUSTER + 1] {
        let mut img = Image::new(2, CLUSTER, None);
        img.l2(0, COMPRESSED | (4 * CLUSTER));
        img.put(4 * CLUSTER, deflate(0x55, len as usize)?);
        let view = open_file_ro(img.file()).await?;
        assert!(view.read_at(0, 512).await.is_err());
    }
    Ok(())
}

#[tokio::test]
async fn truncated_final_compressed_stream_fails_on_read() -> Result<()> {
    let stream = deflate(0x55, CLUSTER as usize)?;
    let mut img = Image::new(2, CLUSTER, None);
    img.l2(0, COMPRESSED | (4 * CLUSTER));
    img.bytes.truncate(4 * CLUSTER as usize);
    img.bytes.extend_from_slice(&stream[..stream.len() / 2]);
    let view = open_file_ro(img.file()).await?;
    assert!(view.read_at(0, 512).await.is_err());
    Ok(())
}

#[tokio::test]
async fn qcow2_deflate_shared_sector_survives_reopen() -> Result<()> {
    let mut img = Image::new(2, CLUSTER * 2, None);
    img.bytes.truncate(4 * CLUSTER as usize);
    for i in 0..2 {
        img.l2(i, COMPRESSED | img.bytes.len() as u64);
        img.bytes.extend(deflate(i as u8 + 1, CLUSTER as usize)?);
    }
    assert!(img.bytes.len() < 4 * CLUSTER as usize + 512);
    let view = open_file_ro(img.file()).await?;
    let reopened = open_files_ro(&view.get_lower_files()).await?;
    let data = reopened.read_at(CLUSTER - 512, 1024).await?;
    assert_eq!(&data[..512], &[1; 512]);
    assert_eq!(&data[512..], &[2; 512]);
    Ok(())
}

#[tokio::test]
async fn extended_l2_preserves_holes_zeroes_and_partial_tail() -> Result<()> {
    let mut img = Image::new(3, VSIZE, Some("base"));
    img.bytes[72..80].copy_from_slice(&16u64.to_be_bytes());
    // The two words of each extended entry occupy two standard L2 slots.
    img.l2(0, COPIED | (4 * CLUSTER));
    img.l2(1, (1 << 33) | 0x8000_000d);
    img.put(4 * CLUSTER, vec![0x55; CLUSTER as usize]);
    img.l2(3, 1 << 32); // zero without a physical cluster
    img.l2(6, 5 * CLUSTER);
    img.l2(7, 1);
    img.bytes.truncate(5 * CLUSTER as usize + 512);
    img.put(5 * CLUSTER, vec![0x77; 512]);
    let view = open_files_ro(&[base_image().file(), img.file()]).await?;
    let mut expected = vec![0xaa; CLUSTER as usize];
    expected[..2048].fill(0x55);
    expected[2048..4096].fill(0);
    expected[4096..8192].fill(0x55);
    expected[31 * 2048..].fill(0x55);
    assert_eq!(view.read_at(0, expected.len()).await?[..], expected);
    assert_eq!(view.read_at(CLUSTER, 2048).await?[..], [0; 2048]);
    assert_eq!(view.read_at(CLUSTER + 2048, 512).await?[..], [0xbb; 512]);
    assert_eq!(view.read_at(3 * CLUSTER, 2048).await?[..], [0x77; 512]);
    Ok(())
}

#[tokio::test]
async fn extended_l2_rejects_bad_descriptors() {
    for (bits, descriptor, bitmap) in [
        (13u32, 0, 0),
        (16, 0, 1),
        (16, 8 * CLUSTER, 1),
        (16, 4 * CLUSTER, (1 << 32) | 1),
        (16, 1, 0),
        (16, COMPRESSED | (4 * CLUSTER), 1),
    ] {
        let mut img = Image::new(3, CLUSTER, None);
        img.bytes[72..80].copy_from_slice(&16u64.to_be_bytes());
        img.bytes[20..24].copy_from_slice(&bits.to_be_bytes());
        img.l2(0, descriptor);
        img.l2(1, bitmap);
        assert!(open_file_ro(img.file()).await.is_err());
    }
}

#[tokio::test]
async fn compact_last_physical_cluster_followed_by_compressed_data() -> Result<()> {
    let dir = TempDir::new()?;
    let mut img = Image::new(3, 2 * CLUSTER, None);
    // Guest cluster 0 ends at physical EOF, guest cluster 1 is the first decoded slot.
    img.l2(0, 7 * CLUSTER);
    img.put(7 * CLUSTER, vec![0x11; CLUSTER as usize]);
    img.l2(1, COMPRESSED | (4 * CLUSTER));
    img.put(4 * CLUSTER, deflate(0x22, CLUSTER as usize)?);
    let view = open_file_ro(img.file()).await?;
    let output = Arc::new(LocalFile::new(dir.path().join("mixed.commit"))?);
    view.flatten(CommitArgs::new(output.clone())).await?;
    let merged = open_file_ro(output).await?;
    let data = merged.read_at(0, 2 * CLUSTER as usize).await?;
    assert!(data[..CLUSTER as usize].iter().all(|&b| b == 0x11));
    assert!(data[CLUSTER as usize..].iter().all(|&b| b == 0x22));
    Ok(())
}

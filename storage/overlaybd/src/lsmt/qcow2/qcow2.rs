//! Translate active QCOW2 L1/L2 addressing metadata, never payload, into an LSMT layer.
mod compressed;

use super::{LayerDataSource, LoadedReadOnlyLayer};
use crate::io::vfile_io::{read_exact, DirectRead, FileReader};
use crate::io::virtual_file::VirtualFile;
use crate::lsmt::format::NO_PHYSICAL_OFFSET;
use crate::lsmt::index::{ReadOnlyIndex, SegmentMapping};
use anyhow::{ensure, Context, Result};
use compressed::Qcow2File;
use std::sync::Arc;

pub(super) const SIGNATURE: &[u8] = b"QFI\xfb";
const OFFSET_MASK: u64 = 0x00ff_ffff_ffff_fe00;
const COMPRESSION_TYPE: u64 = 1 << 3;
const EXTENDED_L2: u64 = 1 << 4;
const COPIED: u64 = 1 << 63;
const COMPRESSED: u64 = 1 << 62;

fn u32_at(b: &[u8], i: usize) -> u32 {
    u32::from_be_bytes(b[i..i + 4].try_into().unwrap())
}
fn u64_at(b: &[u8], i: usize) -> u64 {
    u64::from_be_bytes(b[i..i + 8].try_into().unwrap())
}
fn within(off: u64, len: u64, limit: u64) -> Result<()> {
    ensure!(
        off <= limit && len <= limit - off,
        "QCOW2 extent {off}+{len} outside {limit}"
    );
    Ok(())
}
async fn bytes(
    reader: &impl FileReader,
    f: &dyn VirtualFile,
    off: u64,
    n: usize,
) -> Result<Vec<u8>> {
    let mut b = vec![0; n];
    read_exact(reader, f, off, &mut b).await?;
    Ok(b)
}

pub(super) struct Qcow2LayerMetadata {
    pub(super) virtual_size: u64,
    pub(super) has_backing: bool,
    file_size: u64,
    version: u32,
    bits: u32,
    extended: bool,
    zstd: bool,
    l1_table: u64,
    needed: u64,
}

// Compaction reopens lower views even when the premerged cache is disabled.
fn source_file(file: &Arc<dyn VirtualFile>) -> &Arc<dyn VirtualFile> {
    file.as_any()
        .and_then(|v| v.downcast_ref::<Qcow2File>())
        .map_or(file, |v| &v.source)
}

pub(super) async fn probe(
    file: &Arc<dyn VirtualFile>,
    mut header: Vec<u8>,
) -> Result<Qcow2LayerMetadata> {
    let f = source_file(file).as_ref();
    let file_size = f.size().await?;
    ensure!(file_size >= 512, "QCOW2 file too small");
    if header.len() < 72 {
        header = bytes(&DirectRead, f, 0, 72).await?;
    }
    let version = u32_at(&header, 4);
    ensure!(
        matches!(version, 2 | 3),
        "unsupported QCOW2 version {version}"
    );
    let bits = u32_at(&header, 20);
    ensure!(
        (9..=21).contains(&bits),
        "invalid QCOW2 cluster_bits {bits}"
    );
    let cluster = 1u64 << bits;
    within(0, cluster, file_size)?;

    let virtual_size = u64_at(&header, 24);
    ensure!(
        virtual_size > 0 && virtual_size.is_multiple_of(512) && virtual_size <= 1 << 59,
        "unsupported QCOW2 virtual size {virtual_size}"
    );
    ensure!(u32_at(&header, 32) == 0, "encrypted QCOW2 is unsupported");

    let read = header.len();
    header.resize(cluster as usize, 0);
    if read < header.len() {
        read_exact(&DirectRead, f, read as u64, &mut header[read..]).await?;
    }
    let mut zstd = false;
    let mut extended = false;
    let mut header_len = 72usize;
    if version == 3 {
        ensure!(header.len() >= 104, "truncated QCOW2 v3 header");
        let incompat = u64_at(&header, 72);
        ensure!(
            incompat & !(COMPRESSION_TYPE | EXTENDED_L2) == 0,
            "unsupported QCOW2 incompatible features {incompat:#x}"
        );
        header_len = u32_at(&header, 100) as usize;
        ensure!(
            (104..=header.len()).contains(&header_len) && header_len.is_multiple_of(8),
            "invalid QCOW2 header length"
        );
        let codec = if header_len > 104 { header[104] } else { 0 };
        ensure!(
            matches!(
                (incompat & COMPRESSION_TYPE, codec),
                (0, 0) | (COMPRESSION_TYPE, 1)
            ),
            "invalid QCOW2 compression type {codec}"
        );
        zstd = codec == 1;
        extended = incompat & EXTENDED_L2 != 0;
        ensure!(
            !extended || bits >= 14,
            "QCOW2 extended L2 requires at least 16 KiB clusters"
        );
    }

    let boff = u64_at(&header, 8);
    let blen = u32_at(&header, 16) as u64;
    // The caller supplies the parent; validate the name without resolving it.
    let has_backing = boff != 0;
    if has_backing {
        ensure!(
            boff >= header_len as u64 && (1..=1023).contains(&blen),
            "invalid QCOW2 backing filename"
        );
        within(boff, blen, cluster)?;
        let name = &header[boff as usize..(boff + blen) as usize];
        ensure!(!name.contains(&0), "invalid QCOW2 backing filename");
    }

    let limit = if boff == 0 {
        header.len()
    } else {
        boff as usize
    };
    let mut p = header_len;
    while p + 8 <= limit {
        let kind = u32_at(&header, p);
        if kind == 0 {
            break;
        }
        let len = u32_at(&header, p + 4) as usize;
        p += 8;
        within(p as u64, len as u64, limit as u64)?;
        if kind == 0xe2792aca {
            ensure!(
                &header[p..p + len] == b"qcow2" && has_backing,
                "unsupported QCOW2 backing format"
            );
        }
        p += len.next_multiple_of(8);
        ensure!(p <= limit, "invalid QCOW2 header extension padding");
    }

    let refcounts = u64_at(&header, 48);
    let refcount_clusters = u32_at(&header, 56);
    ensure!(
        refcount_clusters != 0 && refcounts >= cluster && refcounts.is_multiple_of(cluster),
        "invalid QCOW2 refcount table"
    );
    within(refcounts, u64::from(refcount_clusters) * cluster, file_size)?;

    let l1_count = u32_at(&header, 36) as u64;
    let l1_table = u64_at(&header, 40);
    let entry_size = if extended { 16 } else { 8 };
    let entries = cluster / entry_size;
    let needed = virtual_size.div_ceil(cluster * entries);
    ensure!(
        l1_count >= needed
            && l1_count <= (32 << 20) / 8
            && l1_table >= cluster
            && l1_table.is_multiple_of(cluster),
        "invalid QCOW2 L1 table"
    );
    within(l1_table, l1_count * 8, file_size)?;

    Ok(Qcow2LayerMetadata {
        virtual_size,
        has_backing,
        file_size,
        version,
        bits,
        extended,
        zstd,
        l1_table,
        needed,
    })
}

pub(super) async fn load(
    file: &Arc<dyn VirtualFile>,
    metadata: &Qcow2LayerMetadata,
) -> Result<LoadedReadOnlyLayer> {
    let Qcow2LayerMetadata {
        virtual_size,
        file_size,
        version,
        bits,
        extended,
        zstd,
        l1_table,
        needed,
        ..
    } = *metadata;
    let source = source_file(file);
    let f = source.as_ref();
    let cluster = 1u64 << bits;
    let entry_size = if extended { 16 } else { 8 };
    let entries = cluster / entry_size;
    let mut mappings = Vec::new();
    let mut compressed = Vec::new();
    // Leave one unmapped sector so neither index compression nor compaction
    // can coalesce a raw extent ending at EOF with the first decoded slot.
    let sector_end = file_size
        .checked_next_multiple_of(512)
        .context("QCOW2 file too large")?;
    let start = sector_end
        .checked_add(512)
        .context("QCOW2 file too large")?;
    for base in (0..needed).step_by(8192) {
        let l1 = bytes(
            &DirectRead,
            f,
            l1_table + base * 8,
            ((needed - base).min(8192) * 8) as usize,
        )
        .await?;
        for (i, entry) in l1.as_chunks::<8>().0.iter().enumerate() {
            let l1e = u64_at(entry, 0);
            if l1e == 0 {
                continue;
            }
            let l2 = l1e & OFFSET_MASK;
            ensure!(
                l1e & !(OFFSET_MASK | COPIED) == 0 && l2 >= cluster && l2.is_multiple_of(cluster),
                "invalid QCOW2 L1 entry"
            );
            within(l2, cluster, file_size)?;
            let buf = bytes(&DirectRead, f, l2, cluster as usize).await?;
            for (j, entry) in buf.chunks_exact(entry_size as usize).enumerate() {
                let guest = ((base + i as u64) * entries + j as u64) * cluster;
                if guest >= virtual_size {
                    break;
                }
                let e = u64_at(entry, 0);
                let bitmap = if extended { u64_at(entry, 8) } else { 0 };
                if e == 0 && bitmap == 0 {
                    continue;
                }
                if e & COMPRESSED != 0 {
                    // Bits below the sector count encode a byte offset, not a sector.
                    let shift = 62 - (bits - 8);
                    let off = e & ((1 << shift) - 1);
                    let sectors = ((e & !COMPRESSED) >> shift) + 1;
                    ensure!(
                        bitmap == 0 && e & COPIED == 0 && off >= cluster && off < 1 << 56,
                        "invalid compressed QCOW2 descriptor"
                    );
                    let len = sectors * 512 - off % 512;
                    // Descriptors count sectors, but QEMU can omit padding after
                    // the final stream. Never read past the actual EOF.
                    ensure!(off < file_size, "QCOW2 compressed offset outside file");
                    within(off, len, sector_end)?;
                    let len = len.min(file_size - off);
                    let mapped = start
                        .checked_add(compressed.len() as u64 * cluster)
                        .context("QCOW2 decoded offset overflow")?;
                    within(mapped, cluster, u64::MAX)?;
                    compressed.push((off, len as usize));
                    push_mapping(
                        &mut mappings,
                        SegmentMapping::new(
                            guest / 512,
                            ((virtual_size - guest).min(cluster) / 512) as u32,
                            mapped / 512,
                            false,
                            0,
                        ),
                    );
                    continue;
                }
                ensure!(
                    e & !(COPIED | OFFSET_MASK | 1) == 0,
                    "invalid QCOW2 L2 entry"
                );
                let offset = e & OFFSET_MASK;
                let zero = e & 1 != 0;
                ensure!(!zero || version == 3, "zero cluster in QCOW2 v2");
                ensure!(
                    offset != 0 || e & COPIED == 0,
                    "invalid QCOW2 COPIED flag without cluster offset"
                );
                if offset != 0 {
                    ensure!(
                        offset.is_multiple_of(cluster),
                        "unaligned QCOW2 data cluster"
                    );
                }
                if extended {
                    ensure!(!zero, "reserved QCOW2 extended L2 zero flag");
                    map_subclusters(
                        &mut mappings,
                        guest,
                        offset,
                        cluster,
                        virtual_size,
                        file_size,
                        bitmap,
                    )?;
                    continue;
                }
                ensure!(offset != 0 || zero, "invalid empty QCOW2 data descriptor");
                let length = (virtual_size - guest).min(cluster);
                if !zero {
                    // A sparse final host cluster may end at the mapped virtual EOF.
                    within(offset, length, file_size)?;
                }
                push_mapping(
                    &mut mappings,
                    SegmentMapping::new(
                        guest / 512,
                        (length / 512) as u32,
                        if zero {
                            NO_PHYSICAL_OFFSET
                        } else {
                            offset / 512
                        },
                        zero,
                        0,
                    ),
                );
            }
        }
    }

    let data_source = if compressed.is_empty() {
        LayerDataSource::Direct(source.clone())
    } else {
        LayerDataSource::Adapted(Arc::new(Qcow2File {
            source: source.clone(),
            decoded: start..start + cluster * compressed.len() as u64,
            cluster,
            compressed,
            zstd,
        }))
    };
    Ok(LoadedReadOnlyLayer {
        data_source,
        index: ReadOnlyIndex::new(mappings),
    })
}

// Guest offsets arrive in order, so only the last mapping can grow.
fn push_mapping(mappings: &mut Vec<SegmentMapping>, next: SegmentMapping) {
    if let Some(last) = mappings.last_mut().filter(|m| m.can_merge_with(&next)) {
        last.segment.length += next.length();
    } else {
        mappings.push(next);
    }
}

/// Emit runs of allocated or explicitly zero subclusters. Unset bits inherit
/// from the parent even if the host cluster itself has been allocated.
fn map_subclusters(
    mappings: &mut Vec<SegmentMapping>,
    guest: u64,
    offset: u64,
    cluster: u64,
    virtual_size: u64,
    file_size: u64,
    bitmap: u64,
) -> Result<()> {
    let allocated = bitmap as u32;
    let zeros = (bitmap >> 32) as u32;
    ensure!(allocated & zeros == 0, "conflicting QCOW2 subcluster bits");
    ensure!(
        allocated == 0 || offset != 0,
        "unmapped QCOW2 data subcluster"
    );
    let unit = cluster / 32;
    let mut i = 0;
    while i < 32 {
        let delta = u64::from(i) * unit;
        if guest + delta >= virtual_size {
            break;
        }
        let bit = 1u32 << i;
        let zero = zeros & bit != 0;
        let mask = if zero { zeros } else { allocated };
        if mask & bit == 0 {
            i += 1;
            continue;
        }
        let count = (mask >> i).trailing_ones();
        let length = (u64::from(count) * unit).min(virtual_size - guest - delta);
        // A sparse final host cluster may end at the last allocated subcluster.
        if !zero {
            within(offset + delta, length, file_size)?;
        }
        push_mapping(
            mappings,
            SegmentMapping::new(
                (guest + delta) / 512,
                (length / 512) as u32,
                if zero {
                    NO_PHYSICAL_OFFSET
                } else {
                    (offset + delta) / 512
                },
                zero,
                0,
            ),
        );
        i += count;
    }
    Ok(())
}

#[cfg(test)]
pub(super) mod tests;

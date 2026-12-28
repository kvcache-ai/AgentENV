//! Convert a paused StratoVirt guest's flat RAM map to an OverlayBD delta.

use anyhow::{ensure, Context, Result};
use nix::unistd::Pid;
use serde::Deserialize;

use super::StratoVirtVm;
use crate::sandbox::memory_snapshot::{DirtyMemoryRange, DirtyMemoryRanges};

#[derive(Debug, Deserialize)]
pub(super) struct Region {
    #[serde(alias = "base-host-virt-addr")]
    pub base_host_virt_addr: u64,
    pub offset: u64,
    pub size: u64,
    // StratoVirt uses the legacy name on its UFFD socket, with units of bytes.
    #[serde(rename = "page-size", alias = "page_size_kib", alias = "page_size")]
    pub page_size: u64,
}

pub(super) fn validate_regions(regions: &mut [Region], memory_size: u64) -> Result<()> {
    ensure!(
        memory_size > 0 && !regions.is_empty(),
        "empty guest RAM mapping"
    );
    regions.sort_by_key(|r| r.offset);
    let mut end = 0;
    for region in regions.iter() {
        ensure!(
            region.offset == end && region.size != 0,
            "non-contiguous guest memory offsets"
        );
        ensure!(
            region.page_size == 4096
                && region.base_host_virt_addr.is_multiple_of(4096)
                && region.size.is_multiple_of(4096),
            "expected 4 KiB StratoVirt RAM pages"
        );
        region
            .base_host_virt_addr
            .checked_add(region.size)
            .context("guest mapping overflow")?;
        end = end
            .checked_add(region.size)
            .context("guest image size overflow")?;
    }
    ensure!(
        end == memory_size,
        "StratoVirt memory size mismatch: {end} != {memory_size}"
    );
    regions.sort_by_key(|r| r.base_host_virt_addr);
    ensure!(
        regions
            .windows(2)
            .all(|pair| pair[0].base_host_virt_addr + pair[0].size <= pair[1].base_host_virt_addr),
        "overlapping guest RAM mappings"
    );
    regions.sort_by_key(|r| r.offset);
    Ok(())
}

#[derive(Deserialize)]
struct Mappings {
    mappings: Vec<Region>,
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct PageState {
    resident: Vec<u64>,
    empty: Vec<u64>,
    page_size: u64,
}

fn bit(words: &[u64], index: u64) -> bool {
    words
        .get((index / 64) as usize)
        .is_some_and(|word| word & (1 << (index % 64)) != 0)
}

fn ranges(
    regions: &mut [Region],
    pages: PageState,
    size: u64,
    has_parent: bool,
) -> Result<DirtyMemoryRanges> {
    validate_regions(regions, size)?;
    let step = pages.page_size;
    ensure!(
        step == 4096,
        "unsupported StratoVirt bitmap page size {step}"
    );
    let max_words = (size / step).div_ceil(64) as usize;
    ensure!(
        pages.resident.len() <= max_words && pages.empty.len() <= max_words,
        "oversized StratoVirt memory bitmap"
    );
    let mut ranges = Vec::new();
    for region in regions {
        let first = region.offset / step;
        let end = first + region.size / step;
        let mut page = first;
        // Never omit a zeroed resident page on top of another layer: doing
        // so would expose the previous nonzero contents of the page.
        let include = |p| bit(&pages.resident, p) && (has_parent || !bit(&pages.empty, p));
        while page < end {
            if !include(page) {
                page += 1;
                continue;
            }
            let start = page;
            while page < end && include(page) {
                page += 1;
            }
            ranges.push(DirtyMemoryRange {
                base_host_virt_addr: region.base_host_virt_addr + (start - first) * step,
                image_offset: start * step,
                length: (page - start) * step,
            });
        }
    }
    Ok(DirtyMemoryRanges {
        page_size: step,
        memory_size: size,
        ranges,
    })
}

/// The VMM must stay paused and alive until the process-memory reader finishes.
pub(super) async fn resident_pages(
    vm: &StratoVirtVm,
    memory_size: u64,
    has_parent: bool,
) -> Result<(Pid, DirtyMemoryRanges)> {
    let pid = vm.child.id().context("StratoVirt exited during capture")?;
    let mut ram: Mappings = serde_json::from_value(vm.execute("query-mem-mappings").await?)?;
    let pages: PageState = serde_json::from_value(vm.execute("query-mem-page-state").await?)?;
    let selected = ranges(&mut ram.mappings, pages, memory_size, has_parent)?;
    Ok((Pid::from_raw(pid.try_into()?), selected))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn region(base_host_virt_addr: u64, offset: u64) -> Region {
        Region {
            base_host_virt_addr,
            offset,
            size: 8192,
            page_size: 4096,
        }
    }

    #[test]
    fn sparse_regions_preserve_offsets_and_zero_overwrites() -> Result<()> {
        let mut regions = [region(0x2000, 8192), region(0xa000, 0)];
        let pages = || PageState {
            resident: vec![0b1011],
            empty: vec![0b0010],
            page_size: 4096,
        };
        let base = ranges(&mut regions, pages(), 16384, false)?;
        assert_eq!(
            base.ranges,
            vec![
                DirtyMemoryRange {
                    base_host_virt_addr: 0xa000,
                    image_offset: 0,
                    length: 4096
                },
                DirtyMemoryRange {
                    base_host_virt_addr: 0x3000,
                    image_offset: 12288,
                    length: 4096
                }
            ]
        );
        let delta = ranges(&mut regions, pages(), 16384, true)?;
        assert_eq!(delta.ranges[0].length, 8192);
        Ok(())
    }

    #[test]
    fn invalid_ram_layouts_are_rejected() {
        assert!(validate_regions(&mut [region(0x1000, 0), region(0x2000, 8192)], 16384).is_err());
        assert!(validate_regions(&mut [region(0x1000, 4096)], 8192).is_err());
        assert!(validate_regions(&mut [region(0x1000, 0)], 16384).is_err());
    }
}

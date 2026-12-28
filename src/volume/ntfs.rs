//! NTFS volume image preparation.
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use overlaybd::config::{ImageConfig, LayerConfig};
use tokio::process::Command;

use super::backing::write_volume_image_config;
use super::error::VolumeError;

pub(crate) const BYTES_PER_MB: u64 = 1024 * 1024;
pub(crate) const NTFS_MIN_SIZE_BYTES: u64 = 16 * BYTES_PER_MB;
pub(crate) const NTFS_MAX_SIZE_BYTES: u64 = 2 * 1024 * 1024 * BYTES_PER_MB;
const SECTOR_SIZE: u64 = 512;
const PARTITION_START_SECTOR: u64 = 2048;
const PARTITION_OFFSET: u64 = PARTITION_START_SECTOR * SECTOR_SIZE;

pub(crate) fn validate_size(size_mb: u64) -> Result<u64, VolumeError> {
    let size_bytes = size_mb
        .checked_mul(BYTES_PER_MB)
        .ok_or(VolumeError::InvalidSize)?;
    if !(NTFS_MIN_SIZE_BYTES..NTFS_MAX_SIZE_BYTES).contains(&size_bytes) {
        return Err(VolumeError::InvalidNtfsSize);
    }
    Ok(size_bytes)
}

/// Build the MBR with one type-0x07 partition beginning at sector 2048.
pub(crate) fn mbr_header(size_bytes: u64) -> Result<[u8; SECTOR_SIZE as usize], VolumeError> {
    if !(NTFS_MIN_SIZE_BYTES..NTFS_MAX_SIZE_BYTES).contains(&size_bytes)
        || !size_bytes.is_multiple_of(SECTOR_SIZE)
    {
        return Err(VolumeError::InvalidNtfsSize);
    }
    let total_sectors = size_bytes / SECTOR_SIZE;
    let partition_sectors = total_sectors
        .checked_sub(PARTITION_START_SECTOR)
        .filter(|sectors| *sectors > 0)
        .ok_or(VolumeError::InvalidNtfsSize)?;
    if partition_sectors > u64::from(u32::MAX) {
        return Err(VolumeError::InvalidNtfsSize);
    }
    let mut mbr = [0u8; SECTOR_SIZE as usize];
    // Windows takes disks with duplicate MBR signatures offline.
    let signature = rand::random::<u32>().max(1);
    mbr[0x1B8..0x1BC].copy_from_slice(&signature.to_le_bytes());
    let entry = &mut mbr[0x1BE..0x1CE];
    entry[0] = 0x00; // inactive
    entry[1..4].copy_from_slice(&[0xFE, 0xFF, 0xFF]);
    entry[4] = 0x07; // NTFS/exFAT/basic data
    entry[5..8].copy_from_slice(&[0xFE, 0xFF, 0xFF]);
    entry[8..12].copy_from_slice(&(PARTITION_START_SECTOR as u32).to_le_bytes());
    entry[12..16].copy_from_slice(&(partition_sectors as u32).to_le_bytes());
    mbr[510] = 0x55;
    mbr[511] = 0xAA;
    Ok(mbr)
}

fn write_sparse_disk(path: &Path, size_bytes: u64) -> Result<(), VolumeError> {
    let mbr = mbr_header(size_bytes)?;
    let mut disk = File::create(path).map_err(storage)?;
    disk.set_len(size_bytes).map_err(storage)?;
    disk.seek(SeekFrom::Start(0)).map_err(storage)?;
    disk.write_all(&mbr).map_err(storage)?;
    disk.sync_all().map_err(storage)?;
    Ok(())
}

fn copy_partition_at_offset(
    partition: &Path,
    disk_path: &Path,
    offset: u64,
    total_size: u64,
) -> Result<(), VolumeError> {
    let mut source = File::open(partition).map_err(storage)?;
    let mut destination = OpenOptions::new()
        .write(true)
        .open(disk_path)
        .map_err(storage)?;
    let mut buffer = vec![0u8; 1024 * 1024];
    let mut position = offset;
    loop {
        let read = source.read(&mut buffer).map_err(storage)?;
        if read == 0 {
            break;
        }
        if buffer[..read].iter().any(|byte| *byte != 0) {
            destination
                .seek(SeekFrom::Start(position))
                .map_err(storage)?;
            destination.write_all(&buffer[..read]).map_err(storage)?;
        }
        position = position
            .checked_add(read as u64)
            .filter(|end| *end <= total_size)
            .ok_or(VolumeError::InvalidNtfsSize)?;
    }
    destination.set_len(total_size).map_err(storage)?;
    destination.sync_all().map_err(storage)?;
    Ok(())
}

fn storage(error: std::io::Error) -> VolumeError {
    VolumeError::Storage(error.to_string())
}

pub(super) async fn create_ntfs_backing(
    directory: &Path,
    size_mb: u64,
) -> Result<PathBuf, VolumeError> {
    let size_bytes = validate_size(size_mb)?;
    let raw = directory.join("base.ntfs");
    let partition = directory.join("partition.ntfs");
    let commit = directory.join("base.commit");
    let image_config = directory.join("image.json");
    tokio::fs::create_dir_all(directory)
        .await
        .map_err(storage)?;
    let partition_bytes = size_bytes - PARTITION_OFFSET;

    let result = async {
        let raw_for_write = raw.clone();
        let partition_for_create = partition.clone();
        tokio::task::spawn_blocking(move || -> Result<(), VolumeError> {
            write_sparse_disk(&raw_for_write, size_bytes)?;
            let file = File::create(&partition_for_create).map_err(storage)?;
            file.set_len(partition_bytes).map_err(storage)?;
            file.sync_all().map_err(storage)?;
            Ok(())
        })
        .await
        .map_err(|error| VolumeError::Storage(format!("create NTFS staging failed: {error}")))??;

        let status = Command::new("mkntfs")
            .args([
                "-F", "-Q", "-s", "512", "-p", "2048", "-H", "255", "-S", "63",
            ])
            .arg(&partition)
            .status()
            .await
            .map_err(storage)?;
        if !status.success() {
            return Err(VolumeError::Storage(format!(
                "mkntfs exited with status {status}"
            )));
        }

        let raw_for_copy = raw.clone();
        let partition_for_copy = partition.clone();
        tokio::task::spawn_blocking(move || {
            copy_partition_at_offset(
                &partition_for_copy,
                &raw_for_copy,
                PARTITION_OFFSET,
                size_bytes,
            )
        })
        .await
        .map_err(|error| VolumeError::Storage(format!("copy NTFS partition failed: {error}")))??;

        overlaybd::tools::package_raw_as_overlaybd(&raw, &commit)
            .await
            .map_err(|error| VolumeError::Storage(error.to_string()))?;
        let config = ImageConfig {
            lowers: vec![LayerConfig {
                file: commit.to_string_lossy().into_owned(),
                ..LayerConfig::default()
            }],
            ..ImageConfig::default()
        };
        write_volume_image_config(&image_config, config).await?;
        Ok(image_config)
    }
    .await;

    let _ = tokio::fs::remove_file(&raw).await;
    let _ = tokio::fs::remove_file(&partition).await;
    if result.is_err() {
        let _ = tokio::fs::remove_dir_all(directory).await;
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ntfs_mbr_is_partitioned_and_rejects_bad_sizes() {
        let header = mbr_header(64 * BYTES_PER_MB).unwrap();
        assert_ne!(&header[0x1B8..0x1BC], &[0; 4]);
        assert_eq!(header[0x1BE], 0);
        assert_eq!(header[0x1C2], 0x07);
        assert_eq!(
            u32::from_le_bytes(header[0x1C6..0x1CA].try_into().unwrap()),
            2048
        );
        assert_eq!(&header[510..512], &[0x55, 0xAA]);
        assert!(validate_size(15).is_err());
        assert!(validate_size(16).is_ok());
        assert!(validate_size(2 * 1024 * 1024).is_err());
    }
}

//! Prepare a resolved disk for QEMU: detect its guest OS and, for Windows,
//! bake windows-envd into it.
//!
//! The result is cached per node by the disk's image config and the
//! windows-envd version, so only the first start of a disk reads it.

use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use overlaybd::layer::LayerFile;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tracing::{debug, info, warn};
use uvm_ublk_daemon::CreateOverlaybdRuntimeDeviceRequest;

use crate::cfg::ConfigManager;
use crate::image::cache::{ConversionHold, ImageCacheService};
use crate::layer::{LayerChain, LayerSource};
use crate::sandbox::ublk::{OverlaybdRuntimeHandle, UblkDeviceManager};
use crate::types::GuestOs;

const SECTOR_SIZE: u64 = 512;
const EXT4_MAGIC_OFFSET: u64 = 1080;
const MBR_NTFS: u8 = 0x07;
const MBR_GPT_PROTECTIVE: u8 = 0xee;
/// Microsoft basic data partition, in its on-disk byte order.
const GPT_BASIC_DATA: [u8; 16] = [
    0xa2, 0xa0, 0xd0, 0xeb, 0xe5, 0xb9, 0x33, 0x44, 0x87, 0xc0, 0x68, 0xb6, 0xb7, 0x26, 0x99, 0xc7,
];
const NTFS_OEM_ID: &[u8; 8] = b"NTFS    ";

/// Paths on the NTFS volume, as the tools address them.
const ENVD_PATH: &str = "/Program Files/AgentENV/envd.exe";
const ENVD_VERSION_PATH: &str = "/Program Files/AgentENV/envd.version";
const SYSTEM_HIVE_PATH: &str = "/Windows/System32/config/SYSTEM";
/// envd installed by other tooling, e.g. a scheduled task.
const FOREIGN_ENVD_DIR: &str = "/Program Files/window-envd";
const FOREIGN_ENVD_FILE: &str = "windows-envd.exe";

const SERVICE_NAME: &str = "AgentENV-envd";
const ENVD_PORT: u16 = 49983;
const FIREWALL_RULE_NAME: &str = "AgentENV-envd-TCP-In";
/// SERVICE_FAILURE_ACTIONS: reset after a day, restart after 1 s three times.
const FAILURE_ACTIONS: &str = "80,51,01,00,00,00,00,00,00,00,00,00,03,00,00,00,14,00,00,00,\
                               01,00,00,00,e8,03,00,00,01,00,00,00,e8,03,00,00,01,00,00,00,e8,03,00,00";

const TOOL_TIMEOUT: Duration = Duration::from_secs(300);
/// Maximum captured stdout of a bake tool; listings must fit or they are
/// treated as failed rather than silently truncated.
const TOOL_OUTPUT_LIMIT: usize = 1024 * 1024;
/// Maximum kept tail of a bake tool's stderr for diagnostics.
const TOOL_STDERR_TAIL_LIMIT: usize = 16 * 1024;
const MARKER_OUTPUT_LIMIT: usize = 4096;
/// Maximum size of a SYSTEM hive read into the staging directory.
const SYSTEM_HIVE_LIMIT: u64 = 256 * 1024 * 1024;
const PARTITION_NODE_TIMEOUT: Duration = Duration::from_secs(10);
const BLKPG: libc::c_ulong = 0x1269;
const BLKPG_ADD_PARTITION: libc::c_int = 1;
const BLKPG_DEL_PARTITION: libc::c_int = 2;

/// A disk QEMU cannot boot, or a Windows disk it cannot prepare. These are
/// problems with the user's image, not the node.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct UnsupportedDisk(pub String);

/// The disk a QEMU sandbox boots.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedDisk {
    pub guest_os: GuestOs,
    pub image_config_path: PathBuf,
    pub layers: LayerChain,
}

/// A partition, in bytes from the start of the disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Partition {
    /// 1-based, as in the partition table.
    pub(super) number: u32,
    pub(super) start: u64,
    pub(super) length: u64,
}

#[derive(Debug, PartialEq, Eq)]
enum DiskLayout {
    /// The disk is one ext4 filesystem: a Linux root filesystem.
    Ext4,
    /// NTFS partitions to probe for the Windows SYSTEM hive.
    Windows(Vec<Partition>),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Record {
    envd_version: String,
    guest_os: GuestOs,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    baked_layer: Option<LayerFile>,
}

/// Detect the guest OS of a resolved disk and bake windows-envd into a
/// Windows disk that lacks it.
pub async fn prepare_disk(image_config_path: &Path, layers: LayerChain) -> Result<PreparedDisk> {
    let config = ConfigManager::global_config();
    let envd_version = crate::deps::windows_envd_version();
    let source = tokio::fs::read(image_config_path)
        .await
        .with_context(|| format!("read {}", image_config_path.display()))?;
    let key = cache_key(&source, envd_version);
    let cache = ImageCacheService::shared_from_app_config(config);
    let mut hold = cache.begin_qemu_preparation(&key).await?;
    let prepared_config = hold.qemu_config_path();
    let (record, cached_config) = {
        let prepared_config = prepared_config.clone();
        let envd_version = envd_version.to_owned();
        tokio::task::spawn_blocking(move || {
            let Some(record) = read_record(&prepared_config, &envd_version) else {
                return (None, None);
            };
            // A restart between the config and metadata renames can leave a mixed pair.
            let cached_config = if record.baked_layer.is_some() {
                std::fs::read(&prepared_config)
                    .ok()
                    .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
            } else {
                None
            };
            (Some(record), cached_config)
        })
        .await
        .context("join disk preparation cache probe")?
    };
    if let Some(record) = record {
        let has_bake = record.baked_layer.is_some();
        let disk = record.into_prepared(image_config_path, prepared_config.clone(), layers.clone());
        if !has_bake {
            return Ok(disk);
        }
        if cached_config == Some(serde_json::to_value(disk.layers.to_runtime_config())?)
            && hold.qemu_config_is_cached().await?
        {
            return Ok(disk);
        }
    }

    let (guest_os, baked_layer) =
        prepare_uncached(image_config_path, &layers, &mut hold, config).await?;
    let record = Record {
        envd_version: envd_version.to_owned(),
        guest_os,
        baked_layer,
    };
    let has_bake = record.baked_layer.is_some();
    let disk = record
        .clone()
        .into_prepared(image_config_path, prepared_config, layers);
    let config = has_bake
        .then(|| serde_json::to_value(disk.layers.to_runtime_config()))
        .transpose()?;
    hold.publish_qemu_preparation(config, &record).await?;
    Ok(disk)
}

fn cache_key(image_config: &[u8], envd_version: &str) -> String {
    let mut identity = b"windows-system-hive-v1\0".to_vec();
    identity.extend_from_slice(image_config);
    identity.push(0);
    identity.extend_from_slice(envd_version.as_bytes());
    crate::digest::sha256_hex(&identity)
}

impl Record {
    fn into_prepared(
        self,
        source_config: &Path,
        prepared_config: PathBuf,
        mut layers: LayerChain,
    ) -> PreparedDisk {
        let image_config_path = if let Some(layer) = self.baked_layer {
            layers.layers.push(LayerSource::File(layer));
            prepared_config
        } else {
            source_config.to_owned()
        };
        PreparedDisk {
            guest_os: self.guest_os,
            image_config_path,
            layers,
        }
    }
}

fn read_record(config: &Path, envd_version: &str) -> Option<Record> {
    let bytes = std::fs::read(config.with_extension("metadata.json")).ok()?;
    let record: Record = serde_json::from_slice(&bytes).ok()?;
    let usable = record.baked_layer.as_ref().is_none_or(|layer| {
        record.guest_os == GuestOs::Windows && layer.path.is_file() && config.is_file()
    });
    (record.envd_version == envd_version && usable).then_some(record)
}

async fn prepare_uncached(
    image_config_path: &Path,
    layers: &LayerChain,
    hold: &mut ConversionHold,
    config: &crate::cfg::AppConfig,
) -> Result<(GuestOs, Option<LayerFile>)> {
    let work = hold.create_temp_staging_dir()?;
    let runtime_dir = work.path().join("overlaybd");
    let (source, source_root) = crate::sandbox::ublk::load_runtime_source(image_config_path)?;
    let mut runtime = UblkDeviceManager::global()
        .create_overlaybd_runtime_device(
            CreateOverlaybdRuntimeDeviceRequest {
                image: source,
                source_root: &source_root,
                global_config: &config.ublk.overlaybd.global_config_path,
                runtime_dir: &runtime_dir,
                read_only: false,
                runtime_upper_mode: config.ublk.overlaybd.runtime_upper_mode,
                requested_virtual_size: None,
                known_source_virtual_size: None,
                allow_shrink: false,
            },
            layers.clone(),
        )
        .await
        .context("open disk to detect its guest OS")?;
    let result =
        inspect_and_bake(&mut runtime, &runtime_dir, work.path(), layers.layers.len()).await;
    let released = UblkDeviceManager::global()
        .release_device(&runtime.device)
        .await;
    let (guest_os, baked_layer) = result?;
    released.context("release disk preparation device")?;
    let baked_layer = match baked_layer {
        Some(layer) => Some(hold.store_qemu_bake(layer).await?),
        None => None,
    };
    Ok((guest_os, baked_layer))
}

async fn inspect_and_bake(
    runtime: &mut OverlaybdRuntimeHandle,
    runtime_dir: &Path,
    work: &Path,
    base_layer_count: usize,
) -> Result<(GuestOs, Option<LayerFile>)> {
    let device = runtime.device.device_path().to_owned();
    let layout = {
        let device = device.clone();
        tokio::task::spawn_blocking(move || -> Result<DiskLayout> {
            let mut disk = std::fs::File::open(&device)
                .with_context(|| format!("open {}", device.display()))?;
            detect_layout(&mut disk)
        })
        .await??
    };
    let partitions = match layout {
        DiskLayout::Ext4 => return Ok((GuestOs::Linux, None)),
        DiskLayout::Windows(partitions) => partitions,
    };
    match bake_windows_envd(&device, partitions, work).await? {
        BakeOutcome::Unchanged => Ok((GuestOs::Windows, None)),
        BakeOutcome::Foreign => {
            warn!(
                "the Windows disk already runs another envd; using it as is. \
                 It may not read sandbox metadata, so secure sandboxes may not work"
            );
            Ok((GuestOs::Windows, None))
        }
        BakeOutcome::Changed => {
            // Keep the output separate from the scratch tree so capture moves
            // runtime-owned layers out before the scratch directory is dropped.
            let output_dir = work.join("sealed");
            let artifacts = crate::sandbox::overlaybd_snapshot::capture_disk_snapshot(
                runtime,
                &output_dir,
                "qemu_windows_bake",
                &[runtime_dir.to_owned()],
                false,
            )
            .await
            .context("seal the baked Windows disk")?;
            ensure!(
                artifacts.layers.layers.len() == base_layer_count + 1,
                "Windows bake must add exactly one layer to the source disk"
            );
            let Some(LayerSource::File(layer)) = artifacts.layers.layers.into_iter().last() else {
                bail!("Windows bake has no sealed layer file");
            };
            Ok((GuestOs::Windows, Some(layer)))
        }
    }
}

/// Classify a disk by its first sectors.
fn detect_layout(disk: &mut (impl Read + Seek)) -> Result<DiskLayout> {
    let disk_size = disk
        .seek(SeekFrom::End(0))
        .context("measure the disk size")?;
    disk.seek(SeekFrom::Start(0))?;
    let mut head = vec![0u8; 2 * SECTOR_SIZE as usize + 1024];
    if let Err(error) = disk.read_exact(&mut head) {
        if error.kind() == std::io::ErrorKind::UnexpectedEof {
            return Err(
                UnsupportedDisk(format!("the disk is too small or truncated: {error}")).into(),
            );
        }
        return Err(error).context("read disk header");
    }
    if head[EXT4_MAGIC_OFFSET as usize..EXT4_MAGIC_OFFSET as usize + 2] == [0x53, 0xef] {
        return Ok(DiskLayout::Ext4);
    }
    if head[510..512] != [0x55, 0xaa] {
        return Err(UnsupportedDisk(
            "the disk is neither an ext4 root filesystem nor a partitioned Windows disk".into(),
        )
        .into());
    }
    let candidates = if head[446 + 4] == MBR_GPT_PROTECTIVE {
        gpt_data_partitions(
            disk,
            &head[SECTOR_SIZE as usize..2 * SECTOR_SIZE as usize],
            disk_size,
        )?
    } else {
        mbr_ntfs_partitions(&head[..SECTOR_SIZE as usize], disk_size)?
    };
    let mut ntfs = Vec::new();
    for partition in candidates {
        ensure!(
            partition
                .start
                .checked_add(11)
                .is_some_and(|end| end <= disk_size),
            UnsupportedDisk(format!(
                "partition {} lies beyond the {disk_size}-byte disk",
                partition.number
            ))
        );
        disk.seek(SeekFrom::Start(partition.start))?;
        let mut boot = [0u8; 11];
        disk.read_exact(&mut boot)
            .with_context(|| format!("read the boot sector of partition {}", partition.number))?;
        if &boot[3..11] == NTFS_OEM_ID {
            ntfs.push(partition);
        }
    }
    if ntfs.is_empty() {
        bail!(UnsupportedDisk(
            "the disk has a partition table but no NTFS partition; partitioned Linux disks \
             are not supported, publish the root filesystem as a container image instead"
                .into(),
        ));
    }
    Ok(DiskLayout::Windows(ntfs))
}

fn mbr_ntfs_partitions(mbr: &[u8], disk_size: u64) -> Result<Vec<Partition>> {
    let mut partitions = Vec::new();
    for index in 0..4 {
        let entry = &mbr[446 + index * 16..446 + (index + 1) * 16];
        let kind = entry[4];
        let start_sector = u64::from(u32::from_le_bytes(entry[8..12].try_into().unwrap()));
        let sectors = u64::from(u32::from_le_bytes(entry[12..16].try_into().unwrap()));
        if kind != MBR_NTFS || sectors == 0 {
            continue;
        }
        let start = start_sector
            .checked_mul(SECTOR_SIZE)
            .ok_or_else(|| UnsupportedDisk("an MBR partition start overflows".into()))?;
        let length = sectors
            .checked_mul(SECTOR_SIZE)
            .ok_or_else(|| UnsupportedDisk("an MBR partition length overflows".into()))?;
        let end = start
            .checked_add(length)
            .ok_or_else(|| UnsupportedDisk("an MBR partition range overflows".into()))?;
        if end > disk_size {
            bail!(UnsupportedDisk(format!(
                "MBR partition {} ({start}..{end}) lies beyond the {disk_size}-byte disk",
                index + 1
            )));
        }
        partitions.push(Partition {
            number: index as u32 + 1,
            start,
            length,
        });
    }
    Ok(partitions)
}

fn gpt_data_partitions(
    disk: &mut (impl Read + Seek),
    header: &[u8],
    disk_size: u64,
) -> Result<Vec<Partition>> {
    if &header[..8] != b"EFI PART" {
        bail!(UnsupportedDisk(
            "the disk has a protective MBR but no GPT header".into()
        ));
    }
    let field = |offset: usize, size: usize| -> u64 {
        let mut bytes = [0u8; 8];
        bytes[..size].copy_from_slice(&header[offset..offset + size]);
        u64::from_le_bytes(bytes)
    };
    let entries_lba = field(72, 8);
    let count = field(80, 4);
    if count > 1024 {
        bail!(UnsupportedDisk(format!(
            "the disk's GPT has {count} entries; at most 1024 are supported"
        )));
    }
    let entry_size = field(84, 4);
    if !(128..=4096).contains(&entry_size) {
        bail!(UnsupportedDisk(format!(
            "the disk's GPT has an invalid entry size {entry_size}"
        )));
    }
    let table_len = count
        .checked_mul(entry_size)
        .and_then(|bytes| usize::try_from(bytes).ok())
        .ok_or_else(|| UnsupportedDisk("the disk's GPT table size overflows".into()))?;
    let table_offset = entries_lba
        .checked_mul(SECTOR_SIZE)
        .ok_or_else(|| UnsupportedDisk("the disk's GPT table offset overflows".into()))?;
    let table_end = table_offset
        .checked_add(table_len as u64)
        .ok_or_else(|| UnsupportedDisk("the disk's GPT table range overflows".into()))?;
    if table_end > disk_size {
        bail!(UnsupportedDisk(format!(
            "the GPT partition table ({table_offset}..{table_end}) lies beyond the {disk_size}-byte disk"
        )));
    }
    let mut table = vec![0u8; table_len];
    disk.seek(SeekFrom::Start(table_offset))?;
    disk.read_exact(&mut table).context("read the GPT")?;
    let mut partitions = Vec::new();
    for (index, entry) in table.chunks_exact(entry_size as usize).enumerate() {
        if entry[..16] != GPT_BASIC_DATA {
            continue;
        }
        let first = u64::from_le_bytes(entry[32..40].try_into().unwrap());
        let last = u64::from_le_bytes(entry[40..48].try_into().unwrap());
        if last < first {
            bail!(UnsupportedDisk(format!(
                "GPT partition {} has a reversed range ({first}..{last})",
                index + 1
            )));
        }
        let start = first
            .checked_mul(SECTOR_SIZE)
            .ok_or_else(|| UnsupportedDisk("a GPT partition start overflows".into()))?;
        let length = (last - first)
            .checked_add(1)
            .and_then(|sectors| sectors.checked_mul(SECTOR_SIZE))
            .ok_or_else(|| UnsupportedDisk("a GPT partition length overflows".into()))?;
        let end = start
            .checked_add(length)
            .ok_or_else(|| UnsupportedDisk("a GPT partition range overflows".into()))?;
        if end > disk_size {
            bail!(UnsupportedDisk(format!(
                "GPT partition {} ({start}..{end}) lies beyond the {disk_size}-byte disk",
                index + 1
            )));
        }
        partitions.push(Partition {
            number: index as u32 + 1,
            start,
            length,
        });
    }
    Ok(partitions)
}

/// What baking changed on the disk.
#[derive(Debug, PartialEq, Eq)]
enum BakeOutcome {
    /// The disk already has this windows-envd.
    Unchanged,
    /// The disk runs envd installed by other tooling; it is left alone so
    /// two agents do not compete for the envd port.
    Foreign,
    /// windows-envd was installed or upgraded; seal the disk's upper.
    Changed,
}

#[derive(Debug, PartialEq, Eq)]
enum BakePlan {
    UseOriginal,
    Foreign,
    /// Replace the binary and version marker; the service already exists.
    Upgrade,
    /// Install the binary and marker, register the service and open the port.
    Install,
}

fn plan(marker: Option<&str>, version: &str, foreign: bool) -> BakePlan {
    match marker.map(str::trim) {
        Some(installed) if installed == version => BakePlan::UseOriginal,
        Some(_) => BakePlan::Upgrade,
        None if foreign => BakePlan::Foreign,
        None => BakePlan::Install,
    }
}

/// Find the Windows system volume before writing to any candidate.
async fn bake_windows_envd(
    device: &Path,
    partitions: Vec<Partition>,
    work: &Path,
) -> Result<BakeOutcome> {
    let config = ConfigManager::global_config();
    let deps = crate::deps::ensure_windows_envd(config).await?;
    let tools = Tools(deps.tools);
    let version = crate::deps::windows_envd_version();
    let mut system_partition = None;
    for partition in partitions {
        let volume = PartitionNode::add(device, partition).await?;
        let hive = work.join(format!("SYSTEM-{}", partition.number));
        let probe = tools.read_system_hive(volume.path(), &hive).await;
        let removed = volume.remove();
        let Some(hive) = probe? else {
            removed?;
            continue;
        };
        removed?;
        if system_partition.replace((partition, hive)).is_some() {
            bail!(UnsupportedDisk(
                "the disk contains multiple Windows SYSTEM hives".into()
            ));
        }
    }
    let (partition, hive) = system_partition.ok_or_else(|| {
        UnsupportedDisk("no readable Windows SYSTEM hive found on the NTFS partitions".into())
    })?;
    info!(device = %device.display(), ?partition, "detected a Windows system volume");
    let volume = PartitionNode::add(device, partition).await?;
    let result = bake_volume(&tools, volume.path(), &deps.exe, version, work, &hive).await;
    let removed = volume.remove();
    let outcome = result?;
    removed?;
    if outcome == BakeOutcome::Changed {
        tokio::fs::File::open(device)
            .await
            .with_context(|| format!("open {}", device.display()))?
            .sync_all()
            .await
            .with_context(|| format!("flush {}", device.display()))?;
    }
    Ok(outcome)
}

async fn bake_volume(
    tools: &Tools,
    volume: &Path,
    envd: &Path,
    version: &str,
    work: &Path,
    system_hive: &Path,
) -> Result<BakeOutcome> {
    let envd_dir = tools
        .list_dir_if_present(volume, "/Program Files/AgentENV")
        .await?;
    let has_file = |names: &str, file: &str| {
        names
            .lines()
            .any(|name| name.trim().eq_ignore_ascii_case(file))
    };
    let marker = match envd_dir.as_deref() {
        Some(names) if has_file(names, "envd.version") => Some(
            String::from_utf8_lossy(
                &tools
                    .cat_limited(volume, ENVD_VERSION_PATH, MARKER_OUTPUT_LIMIT)
                    .await?,
            )
            .into_owned(),
        ),
        _ => None,
    };
    let envd_present = envd_dir
        .as_deref()
        .is_some_and(|names| has_file(names, "envd.exe"));
    let foreign = tools
        .list_dir_if_present(volume, FOREIGN_ENVD_DIR)
        .await?
        .as_deref()
        .is_some_and(|names| has_file(names, FOREIGN_ENVD_FILE));
    let plan = match plan(marker.as_deref(), version, foreign) {
        BakePlan::UseOriginal if !envd_present => {
            warn!("envd.version matches but envd.exe is missing; restoring it");
            BakePlan::Upgrade
        }
        plan => plan,
    };
    info!(?plan, installed = ?marker, version, "baking windows-envd");
    match plan {
        BakePlan::UseOriginal => return Ok(BakeOutcome::Unchanged),
        BakePlan::Foreign => return Ok(BakeOutcome::Foreign),
        BakePlan::Upgrade | BakePlan::Install => {}
    }
    tools.install(volume, envd, ENVD_PATH).await?;
    if plan == BakePlan::Install {
        let script = work.join("select.hivexsh");
        tokio::fs::write(&script, "cd \\Select\nlsval Default\n").await?;
        let control_set = parse_default_control_set(
            &tools
                .run(
                    "hivexsh",
                    &["-f".as_ref(), script.as_os_str(), system_hive.as_os_str()],
                )
                .await?,
        )?;
        for (key, name, kind, value) in registry_values(control_set) {
            let key = key.as_str();
            tools
                .run(
                    "aenv-reg-set",
                    &[
                        system_hive.as_os_str(),
                        key.as_ref(),
                        name.as_ref(),
                        kind.as_ref(),
                        value.as_ref(),
                    ],
                )
                .await?;
        }
        tools.install(volume, system_hive, SYSTEM_HIVE_PATH).await?;
    }
    let marker_file = work.join("envd.version");
    tokio::fs::write(&marker_file, version).await?;
    tools
        .install(volume, &marker_file, ENVD_VERSION_PATH)
        .await?;
    Ok(BakeOutcome::Changed)
}

/// Parse a decimal integer or a typed hexadecimal DWORD from `hivexsh`.
fn parse_default_control_set(output: &str) -> Result<u32> {
    let set = match output
        .lines()
        .find_map(|line| line.trim().strip_prefix("dword:"))
    {
        Some(value) => u32::from_str_radix(value.trim().trim_start_matches("0x"), 16),
        None => output.trim().parse::<u32>(),
    }
    .with_context(|| format!("unexpected Select\\Default value: {output:?}"))?;
    anyhow::ensure!(
        (1..=999).contains(&set),
        "Select\\Default is {set}, not a control set number"
    );
    Ok(set)
}

/// (key, name, type, value) for `aenv-reg-set`, in the SYSTEM hive.
fn registry_values(control_set: u32) -> Vec<(String, &'static str, &'static str, String)> {
    let services = format!("ControlSet{control_set:03}\\Services");
    let service = format!("{services}\\{SERVICE_NAME}");
    let image_path =
        format!("\"C:\\Program Files\\AgentENV\\envd.exe\" -port {ENVD_PORT} -init-mmds");
    let rule = format!(
        "v2.10|Action=Allow|Active=TRUE|Dir=In|Protocol=6|LPort={ENVD_PORT}|Name=AgentENV envd|"
    );
    vec![
        (service.clone(), "Type", "dword", "0x10".into()),
        (service.clone(), "Start", "dword", "2".into()),
        (service.clone(), "ErrorControl", "dword", "1".into()),
        (service.clone(), "ObjectName", "sz", "LocalSystem".into()),
        (service.clone(), "DisplayName", "sz", "AgentENV envd".into()),
        (service.clone(), "ImagePath", "expand_sz", image_path),
        (service, "FailureActions", "binary", FAILURE_ACTIONS.into()),
        (
            format!("{services}\\SharedAccess\\Parameters\\FirewallPolicy\\FirewallRules"),
            FIREWALL_RULE_NAME,
            "sz",
            rule,
        ),
    ]
}

struct Tools(PathBuf);

impl Tools {
    async fn read_system_hive(&self, volume: &Path, dest: &Path) -> Result<Option<PathBuf>> {
        let mut dir = String::new();
        for component in SYSTEM_HIVE_PATH.trim_start_matches('/').split('/') {
            let listing = self
                .ls(volume, if dir.is_empty() { "/" } else { &dir })
                .await?;
            if !listing
                .lines()
                .any(|name| name.trim().eq_ignore_ascii_case(component))
            {
                return Ok(None);
            }
            dir.push('/');
            dir.push_str(component);
        }
        if !self
            .stream_cat_to_file(volume, SYSTEM_HIVE_PATH, dest)
            .await?
        {
            let _ = tokio::fs::remove_file(dest).await;
            return Ok(None);
        }
        Ok(Some(dest.to_owned()))
    }

    async fn cat_limited(&self, volume: &Path, path: &str, limit: usize) -> Result<Vec<u8>> {
        self.output_limited("ntfscat", &[volume.as_os_str(), path.as_ref()], limit)
            .await
    }

    async fn ls(&self, volume: &Path, dir: &str) -> Result<String> {
        self.run(
            "ntfsls",
            &[
                "-a".as_ref(),
                "-s".as_ref(),
                "-p".as_ref(),
                dir.as_ref(),
                volume.as_os_str(),
            ],
        )
        .await
    }

    /// Listing of `dir`, or `None` when `dir` or one of its parents is
    /// confirmed absent from a successful parent listing. Tool failures
    /// propagate so an unreadable probe is never treated as absence.
    async fn list_dir_if_present(&self, volume: &Path, dir: &str) -> Result<Option<String>> {
        let components: Vec<&str> = dir
            .trim_start_matches('/')
            .split('/')
            .filter(|component| !component.is_empty())
            .collect();
        let mut current = String::new();
        for component in &components {
            let parent = if current.is_empty() {
                "/"
            } else {
                current.as_str()
            };
            let listing = self.ls(volume, parent).await?;
            if !listing
                .lines()
                .any(|name| name.trim().eq_ignore_ascii_case(component))
            {
                return Ok(None);
            }
            current.push('/');
            current.push_str(component);
        }
        let target = if current.is_empty() {
            "/"
        } else {
            current.as_str()
        };
        self.ls(volume, target).await.map(Some)
    }

    async fn install(&self, volume: &Path, source: &Path, dest: &str) -> Result<()> {
        self.run(
            "aenv-ntfs-install",
            &[volume.as_os_str(), source.as_os_str(), dest.as_ref()],
        )
        .await
        .map(drop)
    }

    async fn run(&self, tool: &str, args: &[&std::ffi::OsStr]) -> Result<String> {
        self.output(tool, args)
            .await
            .map(|stdout| String::from_utf8_lossy(&stdout).into_owned())
    }

    async fn output(&self, tool: &str, args: &[&std::ffi::OsStr]) -> Result<Vec<u8>> {
        self.output_limited(tool, args, TOOL_OUTPUT_LIMIT).await
    }

    async fn output_limited(
        &self,
        tool: &str,
        args: &[&std::ffi::OsStr],
        stdout_limit: usize,
    ) -> Result<Vec<u8>> {
        debug!(tool, ?args, "running Windows bake tool");
        let mut child = Command::new(self.0.join(tool))
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .with_context(|| format!("spawn {tool}"))?;
        let stdout = child.stdout.take().context("take tool stdout")?;
        let stderr = child.stderr.take().context("take tool stderr")?;
        let stdout_task = tokio::spawn(read_stdout_limited(stdout, stdout_limit));
        let stderr_task = tokio::spawn(read_stderr_tail(stderr, TOOL_STDERR_TAIL_LIMIT));
        let status = tokio::time::timeout(TOOL_TIMEOUT, child.wait())
            .await
            .with_context(|| format!("{tool} timed out"))??;
        let (stdout, truncated) = stdout_task
            .await
            .context("join tool stdout reader")?
            .with_context(|| format!("read {tool} stdout"))?;
        let stderr = stderr_task.await.context("join tool stderr reader")?;
        if status.success() {
            ensure!(!truncated, "{tool} output exceeded {stdout_limit} bytes");
            return Ok(stdout);
        }
        let args = format!("{args:?}");
        Err(tool_failure(tool, &args, status, &stderr))
    }

    /// Copy `path` from `volume` into `dest`, returning `false` when the file
    /// does not start with the Windows registry hive signature.
    async fn stream_cat_to_file(&self, volume: &Path, path: &str, dest: &Path) -> Result<bool> {
        debug!(
            tool = "ntfscat",
            ?volume,
            path,
            "streaming Windows SYSTEM hive"
        );
        let mut child = Command::new(self.0.join("ntfscat"))
            .args([volume.as_os_str(), path.as_ref()])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .with_context(|| format!("spawn ntfscat for {path}"))?;
        let mut stdout = child.stdout.take().context("take ntfscat stdout")?;
        let stderr = child.stderr.take().context("take ntfscat stderr")?;
        let stderr_task = tokio::spawn(read_stderr_tail(stderr, TOOL_STDERR_TAIL_LIMIT));
        let outcome = tokio::time::timeout(TOOL_TIMEOUT, async {
            let mut file = tokio::fs::File::create(dest)
                .await
                .with_context(|| format!("create {}", dest.display()))?;
            let mut signature = Vec::with_capacity(4);
            let mut total = 0u64;
            let mut buffer = vec![0u8; 64 * 1024];
            loop {
                let read = stdout
                    .read(&mut buffer)
                    .await
                    .with_context(|| format!("read {path}"))?;
                if read == 0 {
                    break;
                }
                if signature.len() < 4 {
                    let take = (4 - signature.len()).min(read);
                    signature.extend_from_slice(&buffer[..take]);
                    if signature.len() == 4 && signature != b"regf" {
                        let _ = child.kill().await;
                        return Ok::<_, anyhow::Error>(HiveRead::NonHiveEarly);
                    }
                }
                total = total
                    .checked_add(read as u64)
                    .context("SYSTEM hive size overflows")?;
                ensure!(
                    total <= SYSTEM_HIVE_LIMIT,
                    "{path} is larger than {SYSTEM_HIVE_LIMIT} bytes"
                );
                file.write_all(&buffer[..read]).await?;
            }
            if signature != b"regf" {
                return Ok(HiveRead::NonHiveAtEof);
            }
            file.flush().await?;
            file.sync_all().await?;
            Ok(HiveRead::Streamed)
        })
        .await
        .with_context(|| format!("ntfscat {path} timed out"))??;
        if outcome == HiveRead::NonHiveEarly {
            let _ = stderr_task.await;
            return Ok(false);
        }
        let status = tokio::time::timeout(TOOL_TIMEOUT, child.wait())
            .await
            .with_context(|| format!("ntfscat {path} timed out"))?
            .context("wait for ntfscat")?;
        let stderr = stderr_task.await.context("join ntfscat stderr reader")?;
        if !status.success() {
            return Err(tool_failure(
                "ntfscat",
                &format!("{volume:?} {path:?}"),
                status,
                &stderr,
            ));
        }
        Ok(outcome == HiveRead::Streamed)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum HiveRead {
    Streamed,
    NonHiveEarly,
    NonHiveAtEof,
}

async fn read_stdout_limited(
    mut stdout: tokio::process::ChildStdout,
    limit: usize,
) -> std::io::Result<(Vec<u8>, bool)> {
    let mut kept = Vec::new();
    let mut truncated = false;
    let mut buffer = [0u8; 8192];
    loop {
        match stdout.read(&mut buffer).await {
            Ok(0) => break,
            Ok(read) => {
                if !truncated {
                    let remaining = limit.saturating_sub(kept.len());
                    if read <= remaining {
                        kept.extend_from_slice(&buffer[..read]);
                    } else {
                        kept.extend_from_slice(&buffer[..remaining]);
                        truncated = true;
                    }
                }
            }
            Err(error) => return Err(error),
        }
    }
    Ok((kept, truncated))
}

async fn read_stderr_tail(mut stderr: tokio::process::ChildStderr, limit: usize) -> Vec<u8> {
    let mut tail = Vec::new();
    let mut buffer = [0u8; 8192];
    loop {
        match stderr.read(&mut buffer).await {
            Ok(0) | Err(_) => break,
            Ok(read) => {
                tail.extend_from_slice(&buffer[..read]);
                if tail.len() > limit {
                    let excess = tail.len() - limit;
                    tail.drain(..excess);
                }
            }
        }
    }
    tail
}

fn tool_failure(
    tool: &str,
    args: &str,
    status: std::process::ExitStatus,
    stderr: &[u8],
) -> anyhow::Error {
    let stderr = String::from_utf8_lossy(stderr);
    if is_unclean_volume(&stderr) {
        return UnsupportedDisk(
            "the Windows system volume is hibernated or was shut down with Fast Startup, \
             so it cannot be changed offline; disable Fast Startup, shut Windows down \
             fully and publish the disk again"
                .into(),
        )
        .into();
    }
    anyhow::anyhow!("{tool} {args} failed ({status}): {}", stderr.trim())
}

/// libntfs-3g refuses to write a volume Windows did not cleanly unmount.
fn is_unclean_volume(stderr: &str) -> bool {
    let stderr = stderr.to_ascii_lowercase();
    ["hibernat", "unclean file system", "kept in windows cache"]
        .iter()
        .any(|marker| stderr.contains(marker))
}

/// A partition node of a ublk disk, added with `BLKPG`: the ublk daemon
/// suppresses the kernel's partition scan.
struct PartitionNode {
    disk: File,
    number: u32,
    path: PathBuf,
}

#[repr(C)]
struct BlkpgPartition {
    start: libc::c_longlong,
    length: libc::c_longlong,
    pno: libc::c_int,
    devname: [libc::c_char; 64],
    volname: [libc::c_char; 64],
}

#[repr(C)]
struct BlkpgIoctlArg {
    op: libc::c_int,
    flags: libc::c_int,
    datalen: libc::c_int,
    data: *mut libc::c_void,
}

impl PartitionNode {
    async fn add(device: &Path, partition: Partition) -> Result<Self> {
        let disk = File::open(device).with_context(|| format!("open {}", device.display()))?;
        let path = PathBuf::from(format!("{}p{}", device.display(), partition.number));
        let fd = disk.as_raw_fd();
        crate::privileges::run_with_scoped_capabilities(
            &[crate::privileges::CAP_SYS_ADMIN],
            move || blkpg(fd, BLKPG_ADD_PARTITION, partition),
        )
        .with_context(|| format!("add partition node {}", path.display()))?;
        let node = Self {
            disk,
            number: partition.number,
            path,
        };
        // udev grants the runtime group access to the new node.
        let deadline = tokio::time::Instant::now() + PARTITION_NODE_TIMEOUT;
        while std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&node.path)
            .is_err()
        {
            if tokio::time::Instant::now() >= deadline {
                bail!(
                    "partition node {} did not become accessible; check the ublk udev rule",
                    node.path.display()
                );
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok(node)
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn remove(self) -> Result<()> {
        let fd = self.disk.as_raw_fd();
        let partition = Partition {
            number: self.number,
            start: 0,
            length: 0,
        };
        crate::privileges::run_with_scoped_capabilities(
            &[crate::privileges::CAP_SYS_ADMIN],
            move || blkpg(fd, BLKPG_DEL_PARTITION, partition),
        )
        .with_context(|| format!("remove partition node {}", self.path.display()))
    }
}

fn blkpg(fd: libc::c_int, op: libc::c_int, partition: Partition) -> Result<()> {
    let mut data = BlkpgPartition {
        start: partition.start as libc::c_longlong,
        length: partition.length as libc::c_longlong,
        pno: partition.number as libc::c_int,
        devname: [0; 64],
        volname: [0; 64],
    };
    let mut arg = BlkpgIoctlArg {
        op,
        flags: 0,
        datalen: std::mem::size_of::<BlkpgPartition>() as libc::c_int,
        data: (&mut data as *mut BlkpgPartition).cast(),
    };
    // SAFETY: `arg` points to a valid `blkpg_ioctl_arg` whose data outlives the call.
    if unsafe { libc::ioctl(fd, BLKPG as _, &mut arg) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}

#[cfg(test)]
mod bake_tests {
    use super::*;

    #[test]
    fn plan_follows_the_installed_envd() {
        assert_eq!(plan(Some("v1\n"), "v1", false), BakePlan::UseOriginal);
        // Our marker wins over another envd left on the disk.
        assert_eq!(plan(Some("v1"), "v1", true), BakePlan::UseOriginal);
        assert_eq!(plan(Some("v0"), "v1", false), BakePlan::Upgrade);
        assert_eq!(plan(None, "v1", true), BakePlan::Foreign);
        assert_eq!(plan(None, "v1", false), BakePlan::Install);
    }

    #[tokio::test]
    async fn system_hive_probe_distinguishes_windows_from_data_volumes() -> Result<()> {
        use std::os::unix::fs::PermissionsExt;

        let bin = tempfile::tempdir()?;
        let ls = bin.path().join("ntfsls");
        let cat = bin.path().join("ntfscat");
        std::fs::write(
            &ls,
            r#"#!/bin/sh
case "$5:$4" in
    data:/) echo Documents ;;
    windows:/) echo Windows ;;
    windows:/Windows) echo System32 ;;
    windows:/Windows/System32) echo config ;;
    windows:/Windows/System32/config) echo SYSTEM ;;
    *) exit 1 ;;
esac
"#,
        )?;
        std::fs::write(&cat, "#!/bin/sh\nprintf regf\n")?;
        for path in [&ls, &cat] {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))?;
        }
        let tools = Tools(bin.path().to_owned());
        let hive = bin.path().join("hive");
        assert!(tools
            .read_system_hive(Path::new("data"), &hive)
            .await?
            .is_none());
        assert_eq!(
            tools
                .read_system_hive(Path::new("windows"), &hive)
                .await?
                .as_deref(),
            Some(hive.as_path())
        );
        assert_eq!(std::fs::read(&hive)?, b"regf");
        assert!(tools
            .read_system_hive(Path::new("unreadable"), &hive)
            .await
            .is_err());
        Ok(())
    }

    #[test]
    fn default_control_set_is_read_from_hivexsh() {
        assert_eq!(parse_default_control_set("1\n").unwrap(), 1);
        assert_eq!(parse_default_control_set("10\n").unwrap(), 10);
        assert!(parse_default_control_set("1000").is_err());
        assert_eq!(parse_default_control_set("dword:0x00000001\n").unwrap(), 1);
        assert_eq!(parse_default_control_set("dword:00000002").unwrap(), 2);
        assert!(parse_default_control_set("").is_err());
        assert!(parse_default_control_set("dword:0x00000000").is_err());
        assert!(parse_default_control_set("sz:1").is_err());
    }

    #[test]
    fn registry_values_register_the_service_and_firewall_rule() {
        let values = registry_values(2);
        let get = |name: &str| {
            values
                .iter()
                .find(|(_, value_name, _, _)| *value_name == name)
                .unwrap()
        };
        let (key, _, kind, value) = get("ImagePath");
        assert_eq!(key, "ControlSet002\\Services\\AgentENV-envd");
        assert_eq!(*kind, "expand_sz");
        assert_eq!(
            value,
            "\"C:\\Program Files\\AgentENV\\envd.exe\" -port 49983 -init-mmds"
        );
        assert_eq!(get("Type").3, "0x10");
        assert_eq!(get("Start").3, "2");
        assert_eq!(get("ObjectName").3, "LocalSystem");
        let actions: Vec<u8> = get("FailureActions")
            .3
            .split(',')
            .map(|byte| u8::from_str_radix(byte, 16).unwrap())
            .collect();
        assert_eq!(actions.len(), 44);
        assert_eq!(u32::from_le_bytes(actions[12..16].try_into().unwrap()), 3);
        let (key, _, kind, value) = get(FIREWALL_RULE_NAME);
        assert_eq!(
            key,
            "ControlSet002\\Services\\SharedAccess\\Parameters\\FirewallPolicy\\FirewallRules"
        );
        assert_eq!(*kind, "sz");
        assert_eq!(
            value,
            "v2.10|Action=Allow|Active=TRUE|Dir=In|Protocol=6|LPort=49983|Name=AgentENV envd|"
        );
    }

    #[test]
    fn unclean_volumes_are_recognized() {
        assert!(is_unclean_volume(
            "Windows is hibernated, refused to mount."
        ));
        assert!(is_unclean_volume(
            "The disk contains an unclean file system (0, 0).\nMetadata kept in Windows cache, refused to mount."
        ));
        assert!(!is_unclean_volume("No such file or directory"));
    }

    #[test]
    fn blkpg_argument_matches_the_kernel_layout() {
        assert_eq!(
            std::mem::size_of::<BlkpgPartition>(),
            8 + 8 + 4 + 64 + 64 + 4
        );
        assert_eq!(std::mem::size_of::<BlkpgIoctlArg>(), 24);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    const MIB: u64 = 1024 * 1024;

    fn disk(size: u64) -> Vec<u8> {
        vec![0u8; size as usize]
    }

    fn put(disk: &mut [u8], offset: u64, bytes: &[u8]) {
        disk[offset as usize..offset as usize + bytes.len()].copy_from_slice(bytes);
    }

    fn ntfs_boot_sector(disk: &mut [u8], start: u64) {
        put(disk, start, b"\xebR\x90NTFS    ");
    }

    fn mbr_entry(disk: &mut [u8], index: u64, kind: u8, start: u32, sectors: u32) {
        let offset = 446 + index * 16;
        put(disk, offset + 4, &[kind]);
        put(disk, offset + 8, &start.to_le_bytes());
        put(disk, offset + 12, &sectors.to_le_bytes());
        put(disk, 510, &[0x55, 0xaa]);
    }

    /// A GPT disk with (type, first LBA, last LBA) partitions.
    fn gpt(partitions: &[([u8; 16], u64, u64)]) -> Vec<u8> {
        let mut disk = disk(8 * MIB);
        mbr_entry(&mut disk, 0, MBR_GPT_PROTECTIVE, 1, u32::MAX);
        put(&mut disk, 512, b"EFI PART");
        put(&mut disk, 512 + 72, &2u64.to_le_bytes());
        put(&mut disk, 512 + 80, &128u32.to_le_bytes());
        put(&mut disk, 512 + 84, &128u32.to_le_bytes());
        for (index, (kind, first, last)) in partitions.iter().enumerate() {
            let entry = 1024 + index as u64 * 128;
            put(&mut disk, entry, kind);
            put(&mut disk, entry + 32, &first.to_le_bytes());
            put(&mut disk, entry + 40, &last.to_le_bytes());
        }
        disk
    }

    fn detect(disk: Vec<u8>) -> Result<DiskLayout> {
        detect_layout(&mut Cursor::new(disk))
    }

    #[test]
    fn ext4_root_filesystem_is_linux() {
        let mut disk = disk(MIB);
        put(&mut disk, EXT4_MAGIC_OFFSET, &[0x53, 0xef]);
        assert_eq!(detect(disk).unwrap(), DiskLayout::Ext4);
    }

    #[test]
    fn gpt_keeps_both_small_and_large_ntfs_candidates() {
        const EFI_SYSTEM: [u8; 16] = [
            0x28, 0x73, 0x2a, 0xc1, 0x1f, 0xf8, 0xd2, 0x11, 0xba, 0x4b, 0x00, 0xa0, 0xc9, 0x3e,
            0xc9, 0x3b,
        ];
        let mut disk = gpt(&[
            (EFI_SYSTEM, 2048, 4095),
            // A small NTFS data partition, then C:.
            (GPT_BASIC_DATA, 4096, 6143),
            (GPT_BASIC_DATA, 6144, 16383),
        ]);
        ntfs_boot_sector(&mut disk, 4096 * 512);
        ntfs_boot_sector(&mut disk, 6144 * 512);
        assert_eq!(
            detect(disk).unwrap(),
            DiskLayout::Windows(vec![
                Partition {
                    number: 2,
                    start: 4096 * 512,
                    length: 2048 * 512
                },
                Partition {
                    number: 3,
                    start: 6144 * 512,
                    length: 10240 * 512
                },
            ])
        );
    }

    #[test]
    fn gpt_rejects_reversed_and_overflowing_ntfs_ranges() {
        for entries in [
            vec![(GPT_BASIC_DATA, 4096, 2048), (GPT_BASIC_DATA, 6144, 8191)],
            vec![
                (GPT_BASIC_DATA, u64::MAX - 1, u64::MAX),
                (GPT_BASIC_DATA, 6144, 8191),
            ],
        ] {
            let mut disk = gpt(&entries);
            ntfs_boot_sector(&mut disk, 6144 * 512);
            let error = detect(disk).unwrap_err();
            assert!(
                error.downcast_ref::<UnsupportedDisk>().is_some(),
                "{error:#}"
            );
        }
    }

    #[test]
    fn mbr_windows_disk_is_windows() {
        let mut disk = disk(8 * MIB);
        // System Reserved and C:, as Windows setup creates them on MBR.
        mbr_entry(&mut disk, 0, MBR_NTFS, 2048, 1024);
        mbr_entry(&mut disk, 1, MBR_NTFS, 4096, 8192);
        ntfs_boot_sector(&mut disk, 2048 * 512);
        ntfs_boot_sector(&mut disk, 4096 * 512);
        assert_eq!(
            detect(disk).unwrap(),
            DiskLayout::Windows(vec![
                Partition {
                    number: 1,
                    start: 2048 * 512,
                    length: 1024 * 512
                },
                Partition {
                    number: 2,
                    start: 4096 * 512,
                    length: 8192 * 512
                },
            ])
        );
    }

    #[test]
    fn partitioned_linux_and_unknown_disks_are_unsupported() {
        const LINUX_FS: [u8; 16] = [
            0xaf, 0x3d, 0xc6, 0x0f, 0x83, 0x84, 0x72, 0x47, 0x8e, 0x79, 0x3d, 0x69, 0xd8, 0x47,
            0x7d, 0xe4,
        ];
        let mut mbr_linux = disk(8 * MIB);
        mbr_entry(&mut mbr_linux, 0, 0x83, 2048, 8192);
        // A basic data partition that is not NTFS (e.g. FAT).
        let gpt_fat = gpt(&[(GPT_BASIC_DATA, 2048, 4095)]);
        for disk in [
            gpt(&[(LINUX_FS, 2048, 16383)]),
            mbr_linux,
            gpt_fat,
            disk(MIB),
        ] {
            let error = detect(disk).unwrap_err();
            assert!(
                error.downcast_ref::<UnsupportedDisk>().is_some(),
                "{error:#}"
            );
        }
    }

    #[test]
    fn cache_key_binds_the_image_and_envd_version() {
        assert_ne!(cache_key(b"{}", "v1"), cache_key(b"{}", "v2"));
        assert_ne!(cache_key(b"{}", "v1"), cache_key(b"{ }", "v1"));
        assert_eq!(cache_key(b"{}", "v1"), cache_key(b"{}", "v1"));
    }

    #[test]
    fn stale_or_incomplete_records_are_ignored() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let image = temp.path().join("image.json");
        std::fs::write(&image, "{}")?;
        let layer = temp.path().join("layer.commit");
        let record = Record {
            envd_version: "v1".into(),
            guest_os: GuestOs::Windows,
            baked_layer: Some(LayerFile::dense(layer.clone(), uuid::Uuid::nil(), None)),
        };
        std::fs::write(
            image.with_extension("metadata.json"),
            serde_json::to_vec(&record)?,
        )?;
        assert!(read_record(&image, "v1").is_none(), "layer is missing");
        std::fs::write(&layer, b"layer")?;
        assert_eq!(read_record(&image, "v1"), Some(record));
        assert!(read_record(&image, "v2").is_none());
        std::fs::remove_file(&image)?;
        assert!(read_record(&image, "v1").is_none(), "config is missing");
        Ok(())
    }
}

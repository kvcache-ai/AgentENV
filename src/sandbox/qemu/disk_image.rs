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
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use tokio::process::Command;
use tracing::{debug, info, warn};
use uvm_ublk_daemon::CreateOverlaybdRuntimeDeviceRequest;

use crate::cfg::ConfigManager;
use crate::layer::LayerChain;
use crate::sandbox::ublk::{OverlaybdRuntimeHandle, UblkDeviceManager};
use crate::types::GuestOs;

const SECTOR_SIZE: u64 = 512;
const CACHE_DIR_NAME: &str = "qemu-disks";
const RECORD_FILE_NAME: &str = "record.json";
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
    /// The largest NTFS data partition, Windows' system volume.
    Windows(Partition),
}

#[derive(Debug, Serialize, Deserialize)]
struct Record {
    envd_version: String,
    disk: PreparedDisk,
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
    let entry = config
        .image_cache_layout()
        .root_dir
        .join(CACHE_DIR_NAME)
        .join(&key);
    let lock = lock_for(&key);
    let _guard = lock.lock().await;
    if let Some(disk) = read_record(&entry, envd_version) {
        return Ok(disk);
    }
    // A missing record marks an interrupted preparation.
    if entry.exists() {
        tokio::fs::remove_dir_all(&entry).await?;
    }
    tokio::fs::create_dir_all(&entry).await?;
    let result = prepare_uncached(image_config_path, layers, &entry, config).await;
    let disk = match result {
        Ok(disk) => disk,
        Err(error) => {
            let _ = tokio::fs::remove_dir_all(&entry).await;
            return Err(error);
        }
    };
    let record = serde_json::to_vec_pretty(&Record {
        envd_version: envd_version.to_owned(),
        disk: disk.clone(),
    })?;
    let temp = entry.join(".record.tmp");
    tokio::fs::write(&temp, record).await?;
    tokio::fs::rename(&temp, entry.join(RECORD_FILE_NAME)).await?;
    Ok(disk)
}

fn cache_key(image_config: &[u8], envd_version: &str) -> String {
    let mut identity = image_config.to_vec();
    identity.push(0);
    identity.extend_from_slice(envd_version.as_bytes());
    crate::digest::sha256_hex(&identity)
}

fn lock_for(key: &str) -> Arc<tokio::sync::Mutex<()>> {
    static LOCKS: std::sync::LazyLock<dashmap::DashMap<String, Arc<tokio::sync::Mutex<()>>>> =
        std::sync::LazyLock::new(Default::default);
    LOCKS.entry(key.to_owned()).or_default().clone()
}

/// The cached disk, if complete and its layer files still exist.
fn read_record(entry: &Path, envd_version: &str) -> Option<PreparedDisk> {
    let bytes = std::fs::read(entry.join(RECORD_FILE_NAME)).ok()?;
    let record: Record = serde_json::from_slice(&bytes).ok()?;
    let files_exist = record
        .disk
        .layers
        .layers
        .iter()
        .filter_map(|layer| layer.path())
        .all(Path::exists)
        && record.disk.image_config_path.exists();
    (record.envd_version == envd_version && files_exist).then_some(record.disk)
}

async fn prepare_uncached(
    image_config_path: &Path,
    layers: LayerChain,
    entry: &Path,
    config: &crate::cfg::AppConfig,
) -> Result<PreparedDisk> {
    let original = PreparedDisk {
        guest_os: GuestOs::Linux,
        image_config_path: image_config_path.to_owned(),
        layers: layers.clone(),
    };
    // A scratch upper on the cache's filesystem, so a sealed bake layer can
    // be linked into the entry.
    let work = tempfile::Builder::new()
        .prefix(".work-")
        .tempdir_in(entry)
        .context("create disk preparation directory")?;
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
            layers,
        )
        .await
        .context("open disk to detect its guest OS")?;
    let result = inspect_and_bake(&mut runtime, &runtime_dir, entry, work.path()).await;
    let released = UblkDeviceManager::global()
        .release_device(&runtime.device)
        .await;
    let prepared = result?;
    released.context("release disk preparation device")?;
    Ok(match prepared {
        None => original,
        Some(None) => PreparedDisk {
            guest_os: GuestOs::Windows,
            ..original
        },
        Some(Some(baked)) => baked,
    })
}

/// `None` for Linux; for Windows, the baked disk if it changed.
async fn inspect_and_bake(
    runtime: &mut OverlaybdRuntimeHandle,
    runtime_dir: &Path,
    entry: &Path,
    work: &Path,
) -> Result<Option<Option<PreparedDisk>>> {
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
    let partition = match layout {
        DiskLayout::Ext4 => return Ok(None),
        DiskLayout::Windows(partition) => partition,
    };
    info!(device = %device.display(), ?partition, "detected a Windows disk");
    match bake_windows_envd(&device, partition, work).await? {
        BakeOutcome::Unchanged => Ok(Some(None)),
        BakeOutcome::Foreign => {
            warn!(
                "the Windows disk already runs another envd; using it as is. \
                 It may not read sandbox metadata, so secure sandboxes may not work"
            );
            Ok(Some(None))
        }
        BakeOutcome::Changed => {
            // Keep the output separate from the scratch tree so capture moves
            // runtime-owned layers out before the scratch directory is dropped.
            let output_dir = entry.join("disk");
            let artifacts = crate::sandbox::overlaybd_snapshot::capture_disk_snapshot(
                runtime,
                &output_dir,
                "qemu_windows_bake",
                &[runtime_dir.to_owned()],
                false,
            )
            .await
            .context("seal the baked Windows disk")?;
            crate::layer::write_image_config(
                &artifacts.image_config_path,
                &artifacts.layers.to_runtime_config(),
                "baked Windows disk",
            )?;
            Ok(Some(Some(PreparedDisk {
                guest_os: GuestOs::Windows,
                image_config_path: artifacts.image_config_path,
                layers: artifacts.layers,
            })))
        }
    }
}

/// Classify a disk by its first sectors.
fn detect_layout(disk: &mut (impl Read + Seek)) -> Result<DiskLayout> {
    let mut head = vec![0u8; 2 * SECTOR_SIZE as usize + 1024];
    disk.read_exact(&mut head)
        .context("read the disk's first sectors")?;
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
        gpt_data_partitions(disk, &head[SECTOR_SIZE as usize..2 * SECTOR_SIZE as usize])?
    } else {
        mbr_ntfs_partitions(&head[..SECTOR_SIZE as usize])
    };
    let mut windows: Option<Partition> = None;
    for partition in candidates {
        let mut boot = [0u8; 11];
        disk.seek(SeekFrom::Start(partition.start))?;
        disk.read_exact(&mut boot)?;
        if &boot[3..11] == NTFS_OEM_ID && windows.is_none_or(|best| partition.length > best.length)
        {
            windows = Some(partition);
        }
    }
    match windows {
        Some(partition) => Ok(DiskLayout::Windows(partition)),
        None => Err(UnsupportedDisk(
            "the disk has a partition table but no NTFS partition; partitioned Linux disks \
             are not supported, publish the root filesystem as a container image instead"
                .into(),
        )
        .into()),
    }
}

fn mbr_ntfs_partitions(mbr: &[u8]) -> Vec<Partition> {
    (0..4)
        .filter_map(|index| {
            let entry = &mbr[446 + index * 16..446 + (index + 1) * 16];
            let start = u64::from(u32::from_le_bytes(entry[8..12].try_into().unwrap()));
            let sectors = u64::from(u32::from_le_bytes(entry[12..16].try_into().unwrap()));
            (entry[4] == MBR_NTFS && sectors > 0).then_some(Partition {
                number: index as u32 + 1,
                start: start * SECTOR_SIZE,
                length: sectors * SECTOR_SIZE,
            })
        })
        .collect()
}

fn gpt_data_partitions(disk: &mut (impl Read + Seek), header: &[u8]) -> Result<Vec<Partition>> {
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
    let count = field(80, 4).min(1024);
    let entry_size = field(84, 4);
    if !(128..=4096).contains(&entry_size) {
        bail!(UnsupportedDisk(format!(
            "the disk's GPT has an invalid entry size {entry_size}"
        )));
    }
    let mut table = vec![0u8; (count * entry_size) as usize];
    disk.seek(SeekFrom::Start(entries_lba * SECTOR_SIZE))?;
    disk.read_exact(&mut table).context("read the GPT")?;
    Ok(table
        .chunks_exact(entry_size as usize)
        .enumerate()
        .filter(|(_, entry)| entry[..16] == GPT_BASIC_DATA)
        .filter_map(|(index, entry)| {
            let first = u64::from_le_bytes(entry[32..40].try_into().unwrap());
            let last = u64::from_le_bytes(entry[40..48].try_into().unwrap());
            (last >= first).then_some(Partition {
                number: index as u32 + 1,
                start: first * SECTOR_SIZE,
                length: (last - first + 1) * SECTOR_SIZE,
            })
        })
        .collect())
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

/// Bake windows-envd into `partition` of the writable disk `device`.
async fn bake_windows_envd(
    device: &Path,
    partition: Partition,
    work: &Path,
) -> Result<BakeOutcome> {
    let config = ConfigManager::global_config();
    let crate::deps::WindowsEnvd { exe: envd, tools } =
        crate::deps::ensure_windows_envd(config).await?;
    let tools = Tools(tools);
    let version = crate::deps::windows_envd_version();
    let volume = PartitionNode::add(device, partition).await?;
    let result = bake_volume(&tools, volume.path(), &envd, version, work).await;
    let removed = volume.remove();
    let outcome = result?;
    removed?;
    if outcome == BakeOutcome::Changed {
        File::open(device)
            .and_then(|disk| disk.sync_all())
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
) -> Result<BakeOutcome> {
    let marker = tools.cat(volume, ENVD_VERSION_PATH).await.ok();
    let marker = marker.map(|bytes| String::from_utf8_lossy(&bytes).into_owned());
    let foreign = tools
        .ls(volume, FOREIGN_ENVD_DIR)
        .await
        .is_ok_and(|names| names.lines().any(|name| name.trim() == FOREIGN_ENVD_FILE));
    let plan = plan(marker.as_deref(), version, foreign);
    info!(?plan, installed = ?marker, version, "baking windows-envd");
    match plan {
        BakePlan::UseOriginal => return Ok(BakeOutcome::Unchanged),
        BakePlan::Foreign => return Ok(BakeOutcome::Foreign),
        BakePlan::Upgrade | BakePlan::Install => {}
    }
    tools.install(volume, envd, ENVD_PATH).await?;
    let marker_file = work.join("envd.version");
    tokio::fs::write(&marker_file, version).await?;
    tools
        .install(volume, &marker_file, ENVD_VERSION_PATH)
        .await?;
    if plan == BakePlan::Install {
        let hive = work.join("SYSTEM");
        tokio::fs::write(&hive, tools.cat(volume, SYSTEM_HIVE_PATH).await?).await?;
        let script = work.join("select.hivexsh");
        tokio::fs::write(&script, "cd \\Select\nlsval Current\n").await?;
        let control_set = parse_current_control_set(
            &tools
                .run(
                    "hivexsh",
                    &["-f".as_ref(), script.as_os_str(), hive.as_os_str()],
                )
                .await?,
        )?;
        for (key, name, kind, value) in registry_values(control_set) {
            let key = key.as_str();
            tools
                .run(
                    "aenv-reg-set",
                    &[
                        hive.as_os_str(),
                        key.as_ref(),
                        name.as_ref(),
                        kind.as_ref(),
                        value.as_ref(),
                    ],
                )
                .await?;
        }
        tools.install(volume, &hive, SYSTEM_HIVE_PATH).await?;
    }
    Ok(BakeOutcome::Changed)
}

/// Parse a decimal integer or a typed hexadecimal DWORD from `hivexsh`.
fn parse_current_control_set(output: &str) -> Result<u32> {
    let set = match output
        .lines()
        .find_map(|line| line.trim().strip_prefix("dword:"))
    {
        Some(value) => u32::from_str_radix(value.trim().trim_start_matches("0x"), 16),
        None => output.trim().parse::<u32>(),
    }
    .with_context(|| format!("unexpected Select\\Current value: {output:?}"))?;
    anyhow::ensure!(
        (1..=999).contains(&set),
        "Select\\Current is {set}, not a control set number"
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
    async fn cat(&self, volume: &Path, path: &str) -> Result<Vec<u8>> {
        self.output("ntfscat", &[volume.as_os_str(), path.as_ref()])
            .await
    }

    async fn ls(&self, volume: &Path, dir: &str) -> Result<String> {
        self.run("ntfsls", &["-p".as_ref(), dir.as_ref(), volume.as_os_str()])
            .await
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
        debug!(tool, ?args, "running Windows bake tool");
        let child = Command::new(self.0.join(tool))
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .with_context(|| format!("spawn {tool}"))?;
        let output = tokio::time::timeout(TOOL_TIMEOUT, child.wait_with_output())
            .await
            .with_context(|| format!("{tool} timed out"))??;
        if output.status.success() {
            return Ok(output.stdout);
        }
        let stderr = String::from_utf8_lossy(&output.stderr);
        if is_unclean_volume(&stderr) {
            bail!(UnsupportedDisk(
                "the Windows system volume is hibernated or was shut down with Fast Startup, \
                 so it cannot be changed offline; disable Fast Startup, shut Windows down \
                 fully and publish the disk again"
                    .into()
            ));
        }
        bail!(
            "{tool} {args:?} failed ({}): {}",
            output.status,
            stderr.trim()
        )
    }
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

    #[test]
    fn current_control_set_is_read_from_hivexsh() {
        assert_eq!(parse_current_control_set("1\n").unwrap(), 1);
        assert_eq!(parse_current_control_set("10\n").unwrap(), 10);
        assert!(parse_current_control_set("1000").is_err());
        assert_eq!(parse_current_control_set("dword:0x00000001\n").unwrap(), 1);
        assert_eq!(parse_current_control_set("dword:00000002").unwrap(), 2);
        assert!(parse_current_control_set("").is_err());
        assert!(parse_current_control_set("dword:0x00000000").is_err());
        assert!(parse_current_control_set("sz:1").is_err());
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
    fn gpt_windows_disk_uses_the_largest_ntfs_data_partition() {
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
            DiskLayout::Windows(Partition {
                number: 3,
                start: 6144 * 512,
                length: 10240 * 512,
            })
        );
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
            DiskLayout::Windows(Partition {
                number: 2,
                start: 4096 * 512,
                length: 8192 * 512,
            })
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
        let record = |layer: &Path| Record {
            envd_version: "v1".into(),
            disk: PreparedDisk {
                guest_os: GuestOs::Windows,
                image_config_path: image.clone(),
                layers: LayerChain::from(vec![crate::layer::LayerSource::File(
                    overlaybd::layer::LayerFile::dense(layer.to_owned(), uuid::Uuid::nil(), None),
                )]),
            },
        };
        std::fs::write(
            temp.path().join(RECORD_FILE_NAME),
            serde_json::to_vec(&record(&layer))?,
        )?;
        assert!(read_record(temp.path(), "v1").is_none(), "layer is missing");
        std::fs::write(&layer, b"layer")?;
        assert_eq!(read_record(temp.path(), "v1"), Some(record(&layer).disk));
        assert!(read_record(temp.path(), "v2").is_none());
        Ok(())
    }
}

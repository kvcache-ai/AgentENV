//! QEMU command lines.
//!
//! Paths are relative to the sandbox work directory, QEMU's working directory.

use std::path::{Path, PathBuf};

use serde_json::{json, Value};

use crate::cfg::DiskRateLimitConfig;

pub(super) const QMP_SOCKET_FILE_NAME: &str = "qemu.socket";
/// Unauthenticated VNC server of a Windows guest's console; the API gates
/// access to it.
pub(super) const VNC_SOCKET_FILE_NAME: &str = "vnc.socket";
/// UEFI firmware, read-only, and this guest's copy of its variable store.
pub(super) const UEFI_CODE_FILE_NAME: &str = "uefi-code.fd";
pub(super) const UEFI_VARS_FILE_NAME: &str = "uefi-vars.fd";
/// QEMU object of guest RAM mapped from a memory image.
const MEMORY_BACKEND_ID: &str = "mem";

/// A virtio-blk disk, in guest order (`/dev/vda`, `/dev/vdb`, ...).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Disk {
    pub(super) path: PathBuf,
    pub(super) read_only: bool,
    /// A host block device (ublk) rather than a regular file.
    pub(super) block_device: bool,
}

/// Kernel command line of a Linux guest: the configured arguments, then
/// FC-equivalent root/init settings, then the per-boot `extra` arguments.
pub(super) fn linux_boot_args(configured: Option<&str>, extra: &[String]) -> String {
    let mut args: Vec<&str> = configured.unwrap_or_default().split_whitespace().collect();
    // Firecracker adds `root=/dev/vda ro` for its read-only root drive.
    args.extend(["root=/dev/vda", "ro", "rootwait", "init=/init"]);
    args.extend(extra.iter().map(String::as_str));
    args.join(" ")
}

/// Machine, control and network arguments shared by every guest.
pub(super) fn machine_args(vcpu_count: u32, mem_size_mib: u32) -> Vec<String> {
    [
        "-machine",
        "q35",
        "-accel",
        "kvm",
        "-cpu",
        "host",
        "-smp",
        &vcpu_count.to_string(),
        "-m",
        &mem_size_mib.to_string(),
        "-nodefaults",
        "-no-user-config",
        "-no-reboot",
        "-qmp",
        &format!("unix:{QMP_SOCKET_FILE_NAME},server=on,wait=off"),
        "-netdev",
        "tap,id=net0,ifname=tap0,script=no,downscript=no",
        "-device",
        "virtio-net-pci,netdev=net0,romfile=",
        "-device",
        "virtio-balloon-pci,free-page-reporting=on",
    ]
    .map(str::to_owned)
    .to_vec()
}

/// Direct-kernel boot of a Linux guest with its serial console on stdout.
pub(super) fn linux_args(
    vcpu_count: u32,
    mem_size_mib: u32,
    kernel_image: &Path,
    boot_args: &str,
    disks: &[Disk],
    disk_rate_limit: &DiskRateLimitConfig,
) -> Vec<String> {
    let mut args = machine_args(vcpu_count, mem_size_mib);
    args.extend([
        "-kernel".to_owned(),
        kernel_image.to_string_lossy().into_owned(),
        "-append".to_owned(),
        boot_args.to_owned(),
        "-display".to_owned(),
        "none".to_owned(),
        "-serial".to_owned(),
        "stdio".to_owned(),
    ]);
    for (index, disk) in disks.iter().enumerate() {
        let aio = if index == 0 { "threads" } else { "io_uring" };
        // As in Firecracker, only /dev/vdb is the writable user image.
        let rate_limiter = (index == 1)
            .then(|| build_disk_rate_limiter(disk_rate_limit))
            .flatten();
        add_disk(&mut args, disk, index, aio, rate_limiter);
    }
    args
}

/// UEFI boot of a Windows guest from its system disk, with a VGA console on
/// a VNC socket and a USB tablet so the VNC pointer tracks the guest's.
pub(super) fn windows_args(
    vcpu_count: u32,
    mem_size_mib: u32,
    disk: &Disk,
    disk_rate_limit: &DiskRateLimitConfig,
) -> Vec<String> {
    let mut args = machine_args(vcpu_count, mem_size_mib);
    // Windows restarts itself, e.g. to finish setup or updates.
    args.retain(|arg| arg != "-no-reboot");
    args.extend(
        [
            "-drive",
            &format!("if=pflash,format=raw,readonly=on,file={UEFI_CODE_FILE_NAME}"),
            "-drive",
            &format!("if=pflash,format=raw,file={UEFI_VARS_FILE_NAME}"),
            "-display",
            "none",
            "-vga",
            "std",
            "-device",
            "qemu-xhci",
            "-device",
            "usb-tablet",
            "-vnc",
            &format!("unix:{VNC_SOCKET_FILE_NAME}"),
            "-serial",
            "stdio",
        ]
        .map(str::to_owned),
    );
    add_disk(
        &mut args,
        disk,
        0,
        "io_uring",
        build_disk_rate_limiter(disk_rate_limit),
    );
    if let Some(device) = args.last_mut() {
        device.push_str(",bootindex=1");
    }
    args
}

/// Restore a paused guest: its RAM privately maps the memory image at
/// `memory_image` (`size` bytes), and it starts stopped (`-S`) until its
/// state is restored. `share=off` keeps guest writes copy-on-write in
/// QEMU's memory, so the image is only read.
pub(super) fn add_memory_image(args: &mut Vec<String>, memory_image: &Path, size: u64) {
    let machine = args
        .iter()
        .position(|arg| arg == "-machine")
        .expect("machine_args sets -machine")
        + 1;
    args[machine].push_str(&format!(",memory-backend={MEMORY_BACKEND_ID}"));
    args.extend([
        "-object".to_owned(),
        json!({
            "qom-type": "memory-backend-file",
            "id": MEMORY_BACKEND_ID,
            "size": size,
            "mem-path": memory_image,
            "share": false,
            "readonly": true,
            "rom": "off",
        })
        .to_string(),
        "-S".to_owned(),
    ]);
}

fn build_disk_rate_limiter(cfg: &DiskRateLimitConfig) -> Option<Value> {
    if !cfg.enabled || (cfg.bandwidth_bytes_per_sec == 0 && cfg.iops == 0) {
        return None;
    }
    Some(json!({
        "qom-type": "throttle-group",
        "id": "rootfs-limit",
        "limits": {
            "bps-total": cfg.bandwidth_bytes_per_sec,
            "iops-total": cfg.iops,
        },
    }))
}

/// JSON `-blockdev` options avoid QEMU's comma-delimited path escaping.
fn add_disk(
    args: &mut Vec<String>,
    disk: &Disk,
    index: usize,
    aio: &str,
    rate_limiter: Option<Value>,
) {
    let node_name = format!("disk{index}");
    let driver = if disk.block_device {
        "host_device"
    } else {
        "file"
    };
    let mut block = json!({
        "driver": "raw",
        "read-only": disk.read_only,
        "file": {"driver": driver, "filename": disk.path, "aio": aio},
    });
    if let Some(rate_limiter) = rate_limiter {
        args.extend(["-object".to_owned(), rate_limiter.to_string()]);
        block = json!({
            "driver": "throttle",
            "throttle-group": rate_limiter["id"],
            "file": block,
        });
    }
    block["node-name"] = json!(node_name);
    args.extend([
        "-blockdev".to_owned(),
        block.to_string(),
        "-device".to_owned(),
        format!("virtio-blk-pci,drive={node_name}"),
    ]);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn disk(path: &str, read_only: bool, block_device: bool) -> Disk {
        Disk {
            path: path.into(),
            read_only,
            block_device,
        }
    }

    fn option<'a>(args: &'a [String], flag: &str) -> &'a str {
        let index = args.iter().position(|arg| arg == flag).unwrap();
        &args[index + 1]
    }

    #[test]
    fn boot_args_keep_configured_options_and_append_launcher_options() {
        let boot = linux_boot_args(
            Some("console=ttyS0 mitigations=off aenv-custom.foo=1"),
            &["ip=169.254.0.21::169.254.0.22:255.255.255.252::eth0:off".to_owned()],
        );
        assert_eq!(
            boot,
            "console=ttyS0 mitigations=off aenv-custom.foo=1 root=/dev/vda ro rootwait \
             init=/init ip=169.254.0.21::169.254.0.22:255.255.255.252::eth0:off"
        );
    }

    #[test]
    fn linux_args_attach_disks_in_guest_order() {
        let args = linux_args(
            3,
            2048,
            Path::new("/kernel"),
            "console=ttyS0",
            &[
                disk("rootfs.ext4", true, false),
                disk("user-rootfs", false, true),
                disk("extra-data", true, true),
            ],
            &DiskRateLimitConfig::default(),
        );
        assert_eq!(option(&args, "-machine"), "q35");
        assert_eq!(option(&args, "-smp"), "3");
        assert_eq!(option(&args, "-m"), "2048");
        assert_eq!(option(&args, "-kernel"), "/kernel");
        assert_eq!(option(&args, "-append"), "console=ttyS0");
        assert!(!args.iter().any(|arg| arg == "-S"));
        let blocks: Vec<serde_json::Value> = args
            .windows(2)
            .filter(|pair| pair[0] == "-blockdev")
            .map(|pair| serde_json::from_str(&pair[1]).unwrap())
            .collect();
        let ids: Vec<_> = blocks.iter().map(|b| b["node-name"].clone()).collect();
        assert_eq!(ids, ["disk0", "disk1", "disk2"]);
        assert_eq!(blocks[0]["read-only"], true);
        assert_eq!(blocks[0]["file"]["driver"], "file");
        assert_eq!(blocks[1]["read-only"], false);
        assert_eq!(blocks[1]["file"]["driver"], "host_device");
        assert_eq!(blocks[0]["file"]["aio"], "threads");
        assert_eq!(blocks[1]["file"]["aio"], "io_uring");
        assert_eq!(blocks[2]["file"]["aio"], "io_uring");
        let devices: Vec<_> = args
            .windows(2)
            .filter(|pair| pair[0] == "-device" && pair[1].starts_with("virtio-blk"))
            .map(|pair| pair[1].as_str())
            .collect();
        assert_eq!(
            devices,
            [
                "virtio-blk-pci,drive=disk0",
                "virtio-blk-pci,drive=disk1",
                "virtio-blk-pci,drive=disk2"
            ]
        );
    }

    #[test]
    fn windows_args_boot_the_disk_through_uefi_with_a_vnc_console() {
        let args = windows_args(
            2,
            4096,
            &disk("user-rootfs", false, true),
            &DiskRateLimitConfig::default(),
        );
        assert_eq!(option(&args, "-machine"), "q35");
        assert_eq!(option(&args, "-smp"), "2");
        assert_eq!(option(&args, "-m"), "4096");
        assert!(!args
            .iter()
            .any(|arg| arg == "-kernel" || arg == "-no-reboot"));
        let drives: Vec<_> = args
            .windows(2)
            .filter(|pair| pair[0] == "-drive")
            .map(|pair| pair[1].as_str())
            .collect();
        assert_eq!(
            drives,
            [
                "if=pflash,format=raw,readonly=on,file=uefi-code.fd",
                "if=pflash,format=raw,file=uefi-vars.fd",
            ]
        );
        assert_eq!(option(&args, "-vnc"), "unix:vnc.socket");
        assert_eq!(option(&args, "-vga"), "std");
        assert!(args.iter().any(|arg| arg == "usb-tablet"));
        let block: serde_json::Value = serde_json::from_str(option(&args, "-blockdev")).unwrap();
        assert_eq!(block["read-only"], false);
        assert_eq!(block["file"]["aio"], "io_uring");
        assert_eq!(block["file"]["driver"], "host_device");
        assert_eq!(
            args.last().unwrap(),
            "virtio-blk-pci,drive=disk0,bootindex=1"
        );
    }

    #[test]
    fn memory_image_backs_guest_ram_privately_and_starts_stopped() {
        for mut args in [
            linux_args(
                2,
                1024,
                Path::new("/kernel"),
                "",
                &[],
                &DiskRateLimitConfig::default(),
            ),
            windows_args(
                2,
                1024,
                &disk("user-rootfs", false, true),
                &DiskRateLimitConfig::default(),
            ),
        ] {
            add_memory_image(&mut args, Path::new("/dev/ublkb7"), 1 << 30);
            assert_eq!(option(&args, "-machine"), "q35,memory-backend=mem");
            assert_eq!(option(&args, "-m"), "1024");
            let object: serde_json::Value = serde_json::from_str(option(&args, "-object")).unwrap();
            assert_eq!(
                object,
                json!({
                    "qom-type": "memory-backend-file",
                    "id": "mem",
                    "size": 1u64 << 30,
                    "mem-path": "/dev/ublkb7",
                    "share": false,
                    "readonly": true,
                    "rom": "off",
                })
            );
            assert!(args.iter().any(|arg| arg == "-S"));
        }
    }

    #[test]
    fn disk_rate_limiter_skips_disabled_and_unlimited_limits() {
        let mut cfg = DiskRateLimitConfig {
            iops: 3000,
            ..Default::default()
        };
        assert!(build_disk_rate_limiter(&cfg).is_none());
        cfg.enabled = true;
        assert_eq!(
            build_disk_rate_limiter(&cfg).unwrap()["limits"],
            json!({"bps-total": 0, "iops-total": 3000})
        );
        cfg.iops = 0;
        assert!(build_disk_rate_limiter(&cfg).is_none());
        cfg.bandwidth_bytes_per_sec = 1024;
        assert_eq!(
            build_disk_rate_limiter(&cfg).unwrap()["limits"],
            json!({"bps-total": 1024, "iops-total": 0})
        );
    }

    #[test]
    fn disk_rate_limiter_only_wraps_the_user_image_on_boot_and_restore() {
        let cfg = DiskRateLimitConfig {
            enabled: true,
            bandwidth_bytes_per_sec: 104_857_600,
            iops: 3000,
            ..Default::default()
        };
        let user = disk("user-rootfs", false, true);
        let windows = windows_args(2, 1024, &user, &cfg);
        assert_eq!(
            windows.last().unwrap(),
            "virtio-blk-pci,drive=disk0,bootindex=1"
        );
        let linux = linux_args(
            2,
            1024,
            Path::new("/kernel"),
            "",
            &[disk("tools", true, false), user, disk("extra", false, true)],
            &cfg,
        );
        for (mut args, rootfs) in [(windows, "disk0"), (linux, "disk1")] {
            add_memory_image(&mut args, Path::new("/dev/ublkb7"), 1 << 30);
            let group: Value = serde_json::from_str(option(&args, "-object")).unwrap();
            assert_eq!(group["qom-type"], "throttle-group");
            assert_eq!(
                group["limits"],
                json!({"bps-total":104_857_600, "iops-total":3000})
            );
            for pair in args.windows(2).filter(|pair| pair[0] == "-blockdev") {
                let block: Value = serde_json::from_str(&pair[1]).unwrap();
                if block["node-name"] == rootfs {
                    assert_eq!(block["driver"], "throttle");
                    assert_eq!(block["throttle-group"], group["id"]);
                    assert_eq!(block["file"]["driver"], "raw");
                    assert_eq!(block["file"]["file"]["filename"], "user-rootfs");
                } else {
                    assert_eq!(block["driver"], "raw");
                }
            }
        }
    }

    #[test]
    fn disk_paths_are_json_encoded() {
        let mut args = vec![];
        add_disk(&mut args, &disk("a,b\"c", true, false), 0, "threads", None);
        let block: serde_json::Value = serde_json::from_str(&args[1]).unwrap();
        assert_eq!(block["file"]["filename"], "a,b\"c");
    }
}

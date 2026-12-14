//! QEMU command lines.
//!
//! Paths are relative to the sandbox work directory, QEMU's working directory.

use std::path::{Path, PathBuf};

use serde_json::json;

pub(super) const QMP_SOCKET_FILE_NAME: &str = "qemu.socket";
/// Unauthenticated VNC server of a Windows guest's console; the API gates
/// access to it.
pub(super) const VNC_SOCKET_FILE_NAME: &str = "vnc.socket";
/// UEFI firmware, read-only, and this guest's copy of its variable store.
pub(super) const UEFI_CODE_FILE_NAME: &str = "uefi-code.fd";
pub(super) const UEFI_VARS_FILE_NAME: &str = "uefi-vars.fd";

/// A virtio-blk disk, in guest order (`/dev/vda`, `/dev/vdb`, ...).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Disk {
    pub(super) id: String,
    pub(super) path: PathBuf,
    pub(super) read_only: bool,
    /// A host block device (ublk) rather than a regular file.
    pub(super) block_device: bool,
}

/// Firecracker kernel arguments q35 must not inherit: `pci=off` hides the
/// boot disks, DAMON ranges assume Firecracker's memory layout, and the
/// root, init and network arguments are set here.
fn is_inherited_boot_arg(arg: &str) -> bool {
    !["pci=", "damon_reclaim.", "root=", "init=", "ip="]
        .iter()
        .any(|prefix| arg.starts_with(prefix))
}

/// Kernel command line of a Linux guest: the configured arguments, then
/// FC-equivalent root/init settings, then the per-boot `extra` arguments.
pub(super) fn linux_boot_args(configured: Option<&str>, extra: &[String]) -> String {
    let mut args: Vec<&str> = configured
        .unwrap_or_default()
        .split_whitespace()
        .filter(|arg| is_inherited_boot_arg(arg))
        .collect();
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
    for disk in disks {
        add_disk(&mut args, disk);
    }
    args
}

/// UEFI boot of a Windows guest from its system disk, with a VGA console on
/// a VNC socket and a USB tablet so the VNC pointer tracks the guest's.
pub(super) fn windows_args(vcpu_count: u32, mem_size_mib: u32, disk: &Disk) -> Vec<String> {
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
    add_disk(&mut args, disk);
    if let Some(device) = args.last_mut() {
        device.push_str(",bootindex=1");
    }
    args
}

/// JSON `-blockdev` options avoid QEMU's comma-delimited path escaping.
fn add_disk(args: &mut Vec<String>, disk: &Disk) {
    let driver = if disk.block_device {
        "host_device"
    } else {
        "file"
    };
    args.extend([
        "-blockdev".to_owned(),
        json!({
            "driver": "raw",
            "node-name": disk.id,
            "read-only": disk.read_only,
            "file": {"driver": driver, "filename": disk.path},
        })
        .to_string(),
        "-device".to_owned(),
        format!("virtio-blk-pci,drive={}", disk.id),
    ]);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn disk(id: &str, path: &str, read_only: bool, block_device: bool) -> Disk {
        Disk {
            id: id.to_owned(),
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
    fn boot_args_drop_firecracker_only_options() {
        let boot = linux_boot_args(
            Some("console=ttyS0 pci=off damon_reclaim.enabled=Y init=/wrong root=/wrong ip=x aenv-custom.foo=1"),
            &["ip=169.254.0.21::169.254.0.22:255.255.255.252::eth0:off".to_owned()],
        );
        assert_eq!(
            boot,
            "console=ttyS0 aenv-custom.foo=1 root=/dev/vda ro rootwait init=/init \
             ip=169.254.0.21::169.254.0.22:255.255.255.252::eth0:off"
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
                disk("rootfs", "rootfs.ext4", true, false),
                disk("user_rootfs", "user-rootfs", false, true),
                disk("data", "extra-data", true, true),
            ],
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
        assert_eq!(ids, ["rootfs", "user_rootfs", "data"]);
        assert_eq!(blocks[0]["read-only"], true);
        assert_eq!(blocks[0]["file"]["driver"], "file");
        assert_eq!(blocks[1]["read-only"], false);
        assert_eq!(blocks[1]["file"]["driver"], "host_device");
        let devices: Vec<_> = args
            .windows(2)
            .filter(|pair| pair[0] == "-device" && pair[1].starts_with("virtio-blk"))
            .map(|pair| pair[1].as_str())
            .collect();
        assert_eq!(
            devices,
            [
                "virtio-blk-pci,drive=rootfs",
                "virtio-blk-pci,drive=user_rootfs",
                "virtio-blk-pci,drive=data"
            ]
        );
    }

    #[test]
    fn windows_args_boot_the_disk_through_uefi_with_a_vnc_console() {
        let args = windows_args(2, 4096, &disk("user_rootfs", "user-rootfs", false, true));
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
        assert_eq!(block["file"]["driver"], "host_device");
        assert_eq!(
            args.last().unwrap(),
            "virtio-blk-pci,drive=user_rootfs,bootindex=1"
        );
    }

    #[test]
    fn disk_paths_are_json_encoded() {
        let mut args = vec![];
        add_disk(&mut args, &disk("d", "a,b\"c", true, false));
        let block: serde_json::Value = serde_json::from_str(&args[1]).unwrap();
        assert_eq!(block["file"]["filename"], "a,b\"c");
    }
}

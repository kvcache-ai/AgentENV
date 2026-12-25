use std::ffi::OsStr;
use std::path::Path;
use std::process::Command;

use anyhow::{bail, Context, Result};
use nix::unistd::{access, AccessFlags};
use tracing::{info, warn};

use super::udev::{self, NBD, UBLK};

const NBD_MODULE_PATH: &str = "/sys/module/nbd";
const FIRST_DEVICE: &str = "/dev/nbd0";
/// Each attached image takes one `/dev/nbdN`; the kernel default (16) is far
/// too small.
const NBD_MAX_DEVICES: u32 = 4096;
const ACTIVE_MAX: &str = "/sys/module/nbd/parameters/nbds_max";
/// Executable that connects AENV's NBD devices.
const DAEMON_BINARY: &str = "uvm-ublk-daemon";

fn nbd_module_loaded() -> bool {
    Path::new(NBD_MODULE_PATH).exists()
}

pub fn provision(group: &str) -> Result<()> {
    // Raise the device limit before the module is first loaded.
    NBD.persist_module_options(&format!("nbds_max={NBD_MAX_DEVICES}"))?;
    if nbd_module_loaded() {
        warn_if_undersized();
    } else if !modprobe_nbd()? {
        // Some kernel flavors ship nbd in the extra modules package.
        udev::install_extra_kernel_modules();
        if !modprobe_nbd()? {
            bail!(
                "failed to load the nbd kernel module; the running kernel must provide \
                 CONFIG_BLK_DEV_NBD"
            );
        }
    }
    reject_foreign_devices()?;

    // The rules grant every /dev/nbd* to the runtime group, so the NBD
    // backend requires that AENV is the host's only NBD user.
    info!(group, "installing nbd device access rules");
    NBD.activate(
        &UBLK,
        &format!(
            "KERNEL==\"nbd*\", SUBSYSTEM==\"block\", MODE=\"0660\", GROUP=\"{group}\"\n\
             ACTION==\"add\", SUBSYSTEM==\"block\", ENV{{DEVTYPE}}==\"disk\", KERNEL==\"nbd*\", ATTR{{queue/scheduler}}=\"none\"\n"
        ),
    )
}

fn modprobe_nbd() -> Result<bool> {
    let status = Command::new("modprobe")
        .arg("nbd")
        .status()
        .context("run modprobe nbd")?;
    Ok(status.success() && nbd_module_loaded())
}

/// Refuse to grant the runtime group every NBD device while another program
/// has one connected. The kernel records the connecting thread in
/// `/sys/block/nbdN/pid`; AENV connects from `uvm-ublk-daemon`.
fn reject_foreign_devices() -> Result<()> {
    let mut foreign = Vec::new();
    for entry in std::fs::read_dir("/sys/block").context("list /sys/block")? {
        let name = entry.context("list /sys/block")?.file_name();
        let name = name.to_string_lossy();
        if !name.starts_with("nbd") {
            continue;
        }
        // Only connected devices have a pid attribute.
        let Ok(pid) = std::fs::read_to_string(format!("/sys/block/{name}/pid")) else {
            continue;
        };
        let owner = std::fs::read_link(format!("/proc/{}/exe", pid.trim())).ok();
        if owner.as_deref().and_then(Path::file_name) != Some(OsStr::new(DAEMON_BINARY)) {
            foreign.push(format!("/dev/{name}"));
        }
    }
    if !foreign.is_empty() {
        bail!(
            "refusing to grant the runtime group access to all NBD devices while other \
             programs use {}; disconnect them or use the ublk backend",
            foreign.join(", ")
        );
    }
    Ok(())
}

/// An already-loaded module keeps its old limit; point at the fix instead of
/// failing, so existing hosts keep working.
fn warn_if_undersized() {
    let Ok(value) = std::fs::read_to_string(ACTIVE_MAX) else {
        return;
    };
    let Ok(active) = value.trim().parse::<u32>() else {
        return;
    };
    if active < NBD_MAX_DEVICES {
        warn!(
            active,
            wanted = NBD_MAX_DEVICES,
            "nbd is loaded with a low nbds_max; reload it (rmmod nbd && modprobe nbd) or \
             reboot to raise the device limit"
        );
    }
}

pub fn check() -> Result<()> {
    if !nbd_module_loaded() {
        bail!("nbd kernel module is not loaded; run `server --setup-host` as root");
    }
    // Only a module loaded with nbds_max=0 has no devices to check.
    // Otherwise a missing node (for example, a container without the host's
    // /dev) fails below.
    if std::fs::read_to_string(ACTIVE_MAX).is_ok_and(|value| value.trim() == "0") {
        return Ok(());
    }
    // access(2) instead of open: opening an unconfigured device triggers a
    // failing partition scan in the kernel.
    access(FIRST_DEVICE, AccessFlags::R_OK | AccessFlags::W_OK).with_context(|| {
        format!("{FIRST_DEVICE} is not readable and writable; run `server --setup-host` as root")
    })
}

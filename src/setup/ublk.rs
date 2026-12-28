use anyhow::{bail, Context, Result};
use tracing::info;
use uvm_ublk::{load_ublk_module, ublk_module_loaded};

use super::udev::{self, NBD, UBLK};

/// Each attached image takes one `/dev/ublkbN`.
const UBLK_MODULE_OPTIONS: &str = "ublks_max=4096";

/// Load `ublk_drv`, installing the distribution's extra modules if needed.
pub fn load() -> Result<()> {
    UBLK.persist_module_options(UBLK_MODULE_OPTIONS)?;
    if !ublk_module_loaded() {
        udev::install_extra_kernel_modules();
    }
    load_ublk_module()
}

pub fn provision(group: &str) -> Result<()> {
    load()?;
    info!(group, "installing ublk device access rules");
    UBLK.activate(
        &NBD,
        &format!(
            "KERNEL==\"ublk-control\", MODE=\"0660\", GROUP=\"{group}\"\n\
             KERNEL==\"ublkc*\", MODE=\"0660\", GROUP=\"{group}\"\n\
             KERNEL==\"ublkb*\", MODE=\"0660\", GROUP=\"{group}\"\n\
             ACTION==\"add\", SUBSYSTEM==\"block\", KERNEL==\"ublkb*\", ATTR{{queue/scheduler}}=\"none\"\n"
        ),
    )
}

pub fn check() -> Result<()> {
    if !ublk_module_loaded() {
        bail!("ublk_drv is not loaded; run `server --setup-host` as root");
    }
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/ublk-control")
        .context("open /dev/ublk-control for read/write access")?;
    Ok(())
}

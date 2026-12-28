//! Kernel modules, module persistence and udev rules shared by the block
//! device backends.
//!
//! Every file is named after its backend, so activating one backend can
//! remove what the other installed.

use std::path::Path;
use std::process::Command;

use anyhow::{bail, Context, Result};
use tracing::warn;

const UDEV_RULES_DIR: &str = "/etc/udev/rules.d";
const MODULES_LOAD_DIR: &str = "/etc/modules-load.d";
const MODPROBE_DIR: &str = "/etc/modprobe.d";

/// Host files and devices of one block device backend.
pub(super) struct Backend {
    name: &'static str,
    module: &'static str,
    /// `udevadm trigger` arguments selecting the backend's devices.
    triggers: &'static [&'static [&'static str]],
}

pub(super) const UBLK: Backend = Backend {
    name: "ublk",
    module: "ublk_drv",
    triggers: &[
        &["--subsystem-match=misc", "--sysname-match=ublk-control"],
        &["--sysname-match=ublkc*"],
        &["--sysname-match=ublkb*"],
    ],
};

pub(super) const NBD: Backend = Backend {
    name: "nbd",
    module: "nbd",
    triggers: &[&[
        "--action=add",
        "--subsystem-match=block",
        "--sysname-match=nbd*",
    ]],
};

impl Backend {
    fn rules_path(&self) -> String {
        format!("{UDEV_RULES_DIR}/99-agentenv-{}.rules", self.name)
    }

    fn modules_load_path(&self) -> String {
        format!("{MODULES_LOAD_DIR}/aenv-{}.conf", self.name)
    }

    fn modprobe_path(&self) -> String {
        format!("{MODPROBE_DIR}/aenv-{}.conf", self.name)
    }

    /// Persist modprobe `options` so they apply on every load, including
    /// the first one by setup.
    pub(super) fn persist_module_options(&self, options: &str) -> Result<()> {
        std::fs::create_dir_all(MODPROBE_DIR).context("create /etc/modprobe.d")?;
        let path = self.modprobe_path();
        std::fs::write(&path, format!("options {} {options}\n", self.module))
            .with_context(|| format!("install {path}"))
    }

    /// Make this backend's loaded module usable by the runtime group and
    /// load it at boot, then retire `inactive`.
    ///
    /// The inactive backend keeps its files until this backend is fully
    /// applied, so a failure leaves the host on the previous backend.
    pub(super) fn activate(&self, inactive: &Backend, rules: &str) -> Result<()> {
        let have_udev = Path::new(UDEV_RULES_DIR).exists();
        if have_udev {
            let path = self.rules_path();
            std::fs::write(
                &path,
                format!("# Managed by agentenv server setup\n{rules}"),
            )
            .with_context(|| format!("install {path}"))?;
        } else {
            warn!(
                rules_dir = UDEV_RULES_DIR,
                backend = self.name,
                "udev rules directory not present; skipping persistent rule install"
            );
        }
        apply_rules(self.triggers)?;

        std::fs::create_dir_all(MODULES_LOAD_DIR).context("create /etc/modules-load.d")?;
        let path = self.modules_load_path();
        std::fs::write(&path, format!("{}\n", self.module))
            .with_context(|| format!("install {path}"))?;

        remove_if_present(&inactive.modules_load_path())?;
        remove_if_present(&inactive.modprobe_path())?;
        // Revert the inactive backend's devices to the host defaults.
        if have_udev && remove_if_present(&inactive.rules_path())? {
            apply_rules(inactive.triggers)?;
        }
        Ok(())
    }
}

/// Reload udev rules and replay add events for the devices selected by
/// `triggers`. Skipped when the host has no udevadm.
fn apply_rules(triggers: &[&[&str]]) -> Result<()> {
    if which::which("udevadm").is_err() {
        warn!("udevadm not found; device permissions will apply after udev reloads rules");
        return Ok(());
    }
    udevadm(&["control", "--reload-rules"])?;
    for args in triggers {
        udevadm(&[&["trigger"], *args].concat())?;
    }
    udevadm(&["settle"])
}

fn udevadm(args: &[&str]) -> Result<()> {
    let status = Command::new("udevadm")
        .args(args)
        .status()
        .with_context(|| format!("run udevadm {}", args.join(" ")))?;
    if !status.success() {
        bail!("udevadm {} failed with {status}", args.join(" "));
    }
    Ok(())
}

/// Returns whether `path` existed.
fn remove_if_present(path: &str) -> Result<bool> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err).with_context(|| format!("remove {path}")),
    }
}

/// Best-effort install of the distribution package that ships modules
/// missing from the base kernel package (`ublk_drv`, and `nbd` on some
/// Ubuntu kernel flavors).
pub(super) fn install_extra_kernel_modules() {
    if which::which("apt-get").is_err() {
        return;
    }
    let release = Command::new("uname")
        .arg("-r")
        .output()
        .map(|out| String::from_utf8_lossy(&out.stdout).trim().to_string())
        .unwrap_or_default();
    if release.is_empty() {
        return;
    }
    let package = format!("linux-modules-extra-{release}");
    if !Command::new("apt-get")
        .args(["install", "-y", &package])
        .status()
        .is_ok_and(|status| status.success())
    {
        warn!(package, "extra kernel modules are not installable via apt");
    }
}

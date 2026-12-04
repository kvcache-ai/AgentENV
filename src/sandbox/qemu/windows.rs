//! Windows test-disk boot path. The disk arrives as an OverlayBD rootfs
//! converted at resolve time; QEMU boots it through UEFI firmware.
use super::pause::UEFI_VARS_FILE_NAME;
use super::*;

/// OVMF firmware and its variable-store template, shipped in the QEMU
/// runtime's `share/qemu` beside the BIOS blobs.
const UEFI_CODE_FILE_NAME: &str = "edk2-x86_64-code.fd";
const UEFI_VARS_TEMPLATE_FILE_NAME: &str = "edk2-i386-vars.fd";
/// QEMU's VNC server for the guest console listens on this work-dir socket,
/// without authentication; the API gates access to it.
pub(super) const VNC_SOCKET_FILE_NAME: &str = "vnc.socket";

impl QemuSandbox {
    pub(super) async fn boot_windows(&mut self) -> Result<()> {
        let global = ConfigManager::global_config();
        let common = self.launch.common();
        ensure!(
            common.extra_drives.is_empty(),
            "Windows test disks do not support attached drives"
        );
        ensure!(
            common.envd_access_token.is_none(),
            "Windows test disks do not support secure mode yet"
        );
        crate::deps::ensure_qemu(global).await?;
        let binary = global.resolved_qemu_binary_path();
        let firmware = binary
            .parent()
            .and_then(Path::parent)
            .context("QEMU binary has no runtime directory")?
            .join("share/qemu");
        let uefi_code = firmware.join(UEFI_CODE_FILE_NAME);
        ensure!(
            uefi_code.is_file(),
            "UEFI firmware missing at {}; the QEMU runtime must ship share/qemu/{UEFI_CODE_FILE_NAME}",
            uefi_code.display()
        );
        let image = common
            .rootfs_image_config
            .clone()
            .context("Windows rootfs missing")?;
        self.attach_rootfs(
            &image,
            self.launch.common().rootfs_virtual_size,
            None,
            self.launch.common().rootfs_allow_shrink,
        )
        .await?;
        let memory = self.attach_memory().await?;
        // UEFI variables are guest state: each sandbox writes its own copy
        // under the storage root, and a resume reopens it in place.
        let uefi_vars = match self.launch.snapshot() {
            Some(snapshot) => snapshot
                .uefi_vars_path
                .clone()
                .context("paused Windows UEFI vars missing")?,
            None => {
                let template = firmware.join(UEFI_VARS_TEMPLATE_FILE_NAME);
                let vars = self.storage_root.join(UEFI_VARS_FILE_NAME);
                fs::copy(&template, &vars).with_context(|| {
                    format!("copy UEFI variable template {}", template.display())
                })?;
                vars
            }
        };
        std::os::unix::fs::symlink(&uefi_vars, self.work_dir.path().join(UEFI_VARS_FILE_NAME))?;
        std::os::unix::fs::symlink(&uefi_code, self.work_dir.path().join("uefi-code.fd"))?;
        fs::write(self.work_dir.path().join("backend"), b"qemu-windows-test\n")?;

        // Same slot as Linux guests; the guest takes its address over DHCP.
        let netns = self.attach_network().await?;
        let mut args: Vec<String> = vec![
            "-machine".into(),
            "q35".into(),
            "-accel".into(),
            "kvm".into(),
            "-cpu".into(),
            "host".into(),
            "-smp".into(),
            self.launch.vcpu_count().to_string(),
            "-m".into(),
            self.launch.mem_size_mib().to_string(),
            "-drive".into(),
            "if=pflash,format=raw,readonly=on,file=uefi-code.fd".into(),
            "-drive".into(),
            "if=pflash,format=raw,file=uefi-vars.fd".into(),
            "-drive".into(),
            format!(
                "if=none,id=os,format=raw,file={}",
                self.resources
                    .rootfs_runtime
                    .as_ref()
                    .expect("Windows rootfs runtime must exist")
                    .device
                    .device_path()
                    .display()
            ),
            "-device".into(),
            "virtio-blk-pci,drive=os,bootindex=1".into(),
            "-netdev".into(),
            "tap,id=net0,ifname=tap0,script=no,downscript=no".into(),
            "-device".into(),
            "virtio-net-pci,netdev=net0,romfile=".into(),
            "-display".into(),
            "none".into(),
            "-vga".into(),
            "std".into(),
            // A USB tablet reports absolute pointer positions, so the VNC
            // cursor tracks the guest's.
            "-device".into(),
            "qemu-xhci".into(),
            "-device".into(),
            "usb-tablet".into(),
            "-vnc".into(),
            format!("unix:{VNC_SOCKET_FILE_NAME}"),
            "-qmp".into(),
            "unix:qemu.socket,server=on,wait=off".into(),
            "-serial".into(),
            "stdio".into(),
            "-monitor".into(),
            "none".into(),
        ];
        if let Some((device, size)) = &memory {
            args.push("-S".into());
            pause::add_memory_backend(&mut args, device, *size)?;
        }
        self.spawn_in_netns(&binary, &args, &netns).await?;
        if matches!(self.launch, LaunchMode::Paused(_)) {
            self.load_vm_state().await?;
            qmp::execute(&self.socket(), "cont").await?;
        }
        Ok(())
    }
}

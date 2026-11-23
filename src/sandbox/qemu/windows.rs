//! Windows test-disk boot path. The disk arrives as an OverlayBD rootfs
//! converted at resolve time; QEMU boots it through UEFI firmware.
use super::*;
use std::net::TcpListener;
use std::sync::atomic::{AtomicU32, Ordering};

/// OVMF firmware and its variable-store template, shipped in the QEMU
/// runtime's `share/qemu` beside the BIOS blobs.
const UEFI_CODE_FILE_NAME: &str = "edk2-x86_64-code.fd";
const UEFI_VARS_TEMPLATE_FILE_NAME: &str = "edk2-i386-vars.fd";
const UEFI_VARS_FILE_NAME: &str = "uefi-vars.fd";

impl QemuSandbox {
    pub(super) async fn boot_windows(&mut self) -> Result<()> {
        let global = ConfigManager::global_config();
        let common = &self.config.common;
        ensure!(
            common.extra_drives.is_empty(),
            "Windows test disks do not support attached drives"
        );
        ensure!(
            common.network_policy.is_none(),
            "Windows test disks do not implement egress policies"
        );
        ensure!(
            common.envd_access_token.is_none(),
            "Windows test disks do not support secure mode yet"
        );
        let control_plane_port = common.control_plane_port;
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
            .as_ref()
            .context("Windows rootfs missing")?;
        let layers = image.resolve_layers().await?;
        let (source, source_root) = load_runtime_source(&image.image_config_path)?;
        let runtime = UblkDeviceManager::global()
            .create_overlaybd_runtime_device(
                CreateOverlaybdRuntimeDeviceRequest {
                    image: source,
                    source_root: &source_root,
                    global_config: &global.ublk.overlaybd.global_config_path,
                    runtime_dir: &self.storage_root.join("overlaybd"),
                    read_only: false,
                    runtime_upper_mode: image.runtime_upper_mode,
                    requested_virtual_size: common.rootfs_virtual_size,
                    known_source_virtual_size: None,
                    allow_shrink: common.rootfs_allow_shrink,
                },
                layers,
            )
            .await?;
        self.rootfs_size = Some(runtime.actual_virtual_size);
        self.resources.rootfs_runtime = Some(runtime);
        // UEFI variables are guest state: each sandbox writes its own copy
        // under the storage root.
        let template = firmware.join(UEFI_VARS_TEMPLATE_FILE_NAME);
        let uefi_vars = self.storage_root.join(UEFI_VARS_FILE_NAME);
        fs::copy(&template, &uefi_vars)
            .with_context(|| format!("copy UEFI variable template {}", template.display()))?;
        std::os::unix::fs::symlink(&uefi_vars, self.work_dir.path().join(UEFI_VARS_FILE_NAME))?;
        std::os::unix::fs::symlink(&uefi_code, self.work_dir.path().join("uefi-code.fd"))?;
        fs::write(self.work_dir.path().join("backend"), b"qemu-windows-test\n")?;

        // Existing AgentENV routes are IP + guest port. Give each test VM a
        // different loopback IP, preserving the envd port and proxy interface.
        static NEXT_IP: AtomicU32 = AtomicU32::new(1);
        let (ip, reservation) = (0..256)
            .find_map(|_| {
                let n = NEXT_IP.fetch_add(1, Ordering::Relaxed);
                let ip = Ipv4Addr::new(127, 77, ((n >> 8) & 255) as u8, (n & 255) as u8);
                TcpListener::bind((ip, control_plane_port))
                    .ok()
                    .map(|s| (ip, s))
            })
            .context("no free Windows test envd loopback address")?;
        let args: Vec<String> = vec![
            "-machine".into(),
            "q35".into(),
            "-accel".into(),
            "kvm".into(),
            "-cpu".into(),
            "host".into(),
            "-smp".into(),
            self.config.vcpu_count.to_string(),
            "-m".into(),
            self.config.mem_size_mib.to_string(),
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
            format!(
                "user,id=net0,hostfwd=tcp:{ip}:{}-:49983",
                control_plane_port
            ),
            "-device".into(),
            "virtio-net-pci,netdev=net0,romfile=".into(),
            "-display".into(),
            "none".into(),
            "-vga".into(),
            "std".into(),
            "-qmp".into(),
            "unix:qemu.socket,server=on,wait=off".into(),
            "-serial".into(),
            "stdio".into(),
            "-monitor".into(),
            "none".into(),
        ];
        let mut command = Command::new(binary);
        command
            .args(&args)
            .current_dir(self.work_dir.path())
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(Stdio::from(fs::File::create(
                self.log_dir.join("qemu-stdout.log"),
            )?))
            .stderr(Stdio::from(fs::File::create(
                self.log_dir.join("qemu-stderr.log"),
            )?));
        drop(reservation);
        self.process =
            Some(crate::privileges::spawn_tokio_command_scoped(command, &[], || Ok(())).await?);
        self.windows_ip = Some(ip);
        self.envd = Some(EnvdInstance::new(
            format!("http://{ip}:{}", control_plane_port),
            None,
        ));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(status) = self.process.as_mut().unwrap().try_wait()? {
                bail!(
                    "Windows QEMU exited ({status}): {}",
                    fs::read_to_string(self.log_dir.join("qemu-stderr.log")).unwrap_or_default()
                );
            }
            if qmp::execute(&self.socket(), "query-status").await.is_ok() {
                return Ok(());
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "Windows QMP startup timed out"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

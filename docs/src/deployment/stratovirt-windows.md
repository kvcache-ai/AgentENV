# Windows ARM64 Sandboxes with StratoVirt

AgentENV can run Windows 11 ARM64 sandboxes on StratoVirt's `virt` machine on
an AArch64 Linux host with KVM. Windows support is opt-in and uses the shared
sandbox engine and the same StratoVirt driver as Linux.

Windows system disks are private file copies in RAW or QCOW2 format. Each
sandbox gets its own firmware variables, system disk, DHCP network namespace and
optional NTFS volumes. The same driver supports native memory snapshots, pause/resume,
fork, cold disk snapshots, VNC and envd. See the
[Windows ARM64 design](../internals/vmm-stratovirt-windows.md) for internal
details.

## Host requirements

- AArch64 Linux with `/dev/kvm`.
- Install `pixman-devel` (or `libpixman-1-dev`) on the build host. In the
  StratoVirt `dev` source tree, build the binary with Windows device support and
  the balloon device used by Linux.

  ```sh
  cargo build --locked --release --bin stratovirt \
    --features usb_storage,vnc,ramfb,virtio_balloon
  ```

  Install `target/release/stratovirt` at the path configured below.

- ARM64 EDK II firmware with RAMFB. On openEuler 24.03 LTS SP3, install
  `edk2-aarch64`, which provides the firmware and variables template under
  `/usr/share/edk2/aarch64/` (`QEMU_EFI-pflash.raw` and
  `vars-template-pflash.raw`).
- `dnsmasq` for per-slot DHCP, `mkntfs` for NTFS volumes and the normal
  [AgentENV dependencies](stratovirt-linux.md#host-requirements).
- DHCP capabilities `CAP_NET_BIND_SERVICE` and `CAP_NET_RAW` in addition
  to the standard AgentENV network capabilities. The repository install and
  capability launchers configure these automatically.
- The Windows template's management CIDR must match this node's
  `network.internal.veth_cidr`. The default is `10.12.0.0/16`.

The tested Windows guest is Windows 11 Pro ARM64 with the VirtIO drivers and
either `scripts/windows/install-envd.ps1` or
`scripts/windows/install-readiness.ps1` installed. A probe-only template omits
`envd_version` and rejects environment variables and volumes. An envd template sets
`envd_version = "0.4.0"` and supports commands, files and NTFS volumes.

## Prepare a Windows template

If you already have a prepared disk and matching UEFI variables, skip to
[Configure the node](#configure-the-node). For a new installation, create a
blank QCOW2 system disk.

```sh
qemu-img create -f qcow2 /srv/windows/windows.qcow2 200G
```

Boot the Windows 11 ARM64 installer with the standalone launcher.

```sh
server windows \
  --stratovirt /opt/stratovirt/bin/stratovirt \
  --work-dir /srv/windows/windows-state \
  --disk /srv/windows/windows.qcow2 \
  --disk-format qcow2 \
  --firmware /usr/share/edk2/aarch64/QEMU_EFI-pflash.raw \
  --firmware-vars-template /usr/share/edk2/aarch64/vars-template-pflash.raw \
  --windows-iso /path/to/Windows11-ARM64.iso \
  --virtio-iso /path/to/virtio-win-0.1.285.iso \
  --vnc-display 20
```

VNC listens on `127.0.0.1:5920` by default. To connect remotely, forward
the port over SSH.

```sh
ssh -N -L 5920:127.0.0.1:5920 user@host
```

If UEFI opens its shell, type `exit` and choose the Windows USB storage device
in Boot Manager. Load the storage driver from `viostor\w11\ARM64` when Windows
Setup asks for a disk. The launcher has no NIC unless you pass `--tap <name>`.
Install the `NetKVM\w11\ARM64` driver from the VirtIO ISO even for an offline
installation. AgentENV needs it for DHCP on the first sandbox boot.

For an envd template, build the guest agent from the AgentENV repository.

```sh
cd guest/windows-envd
GOOS=windows GOARCH=arm64 go build -o windows-envd.exe .
```

Copy `windows-envd.exe` and `scripts/windows/install-envd.ps1` into the same
directory in the guest. From that directory, run the installer in an elevated
PowerShell session.

```powershell
.\install-envd.ps1 -AgentBinary .\windows-envd.exe -ManagementCidr 10.12.0.0/16
```

Set `-ManagementCidr` to the node’s `network.internal.veth_cidr`. The script
uses it for both the firewall rule and the agent’s source address check.
If you change `tools.control_plane_port`, pass the same value as `-ControlPort`.
Add `-Generalize` only if you want Sysprep to shut down the guest and run
Windows setup again on first boot.

For a probe-only template, run `install-readiness.ps1` with the same
`-ManagementCidr` instead of installing envd.

Shut Windows down cleanly before registering the template. Keep the QCOW2 disk
paired with the UEFI variables file from the launcher's work directory
(`/srv/windows/windows-state/uefi-vars.raw`). AgentENV copies both files for each sandbox.

## Configure the node

```toml
[sandbox]
default_vmm = "firecracker" # Fresh Linux guests only
enabled_vmms = ["firecracker", "stratovirt"]

[machine.disk_rate_limit]
enabled = false

[network.internal]
host_interaction_cidr = "10.11.0.0/16"
veth_cidr = "10.12.0.0/16"

[stratovirt]
binary = "/opt/stratovirt/bin/stratovirt"
windows_enabled = true

[stratovirt.templates.windows-arm64]
disk = "/srv/windows/windows.qcow2"
disk_format = "qcow2"
firmware = "/usr/share/edk2/aarch64/QEMU_EFI-pflash.raw"
uefi_vars = "/srv/windows/windows-state/uefi-vars.raw"
cpus = 8
memory_mib = 8192
envd_version = "0.4.0"
```

`windows_enabled` requires StratoVirt in `enabled_vmms` and KVM mode. A node
may set `windows_enabled = true` without local templates to serve published
Windows snapshots. Use a self-contained QCOW2 disk or a sector-aligned RAW
file. Set `disk_format` to `qcow2` or `raw` accordingly. Omit `envd_version`
for a probe-only template. Windows templates select StratoVirt even when
Firecracker is the Linux default. StratoVirt rejects the Firecracker disk
rate limiter, so leave it disabled on this node.

Start the node with this configuration.

```sh
AENV_CONFIG_PATH=/etc/agentenv/node.toml server
```

## Create and use Windows sandboxes

Set `AENV_API_URL` to the Windows-enabled node and `AENV_API_KEY` to your
team’s API key. The gateway routes disk snapshots and VNC to the sandbox owner.
It can send template imports, requirements queries and NTFS volume creation to
any active node. Use a direct node URL for local templates or when only some
nodes have Windows dependencies installed. The scheduler does not select nodes
by Windows compatibility.

Launch the configured template directly.

```sh
curl --fail-with-body \
  -X POST "$AENV_API_URL/v2/sandboxes" \
  -H "X-API-Key: $AENV_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"templateID":"windows-arm64","timeout":1800,"autoPause":false}'
```

A successful create returns `201` with `sandboxID` and `envdVersion`. The
server copies and flushes the system disk, boots the `virt` machine, waits for
QMP, and waits up to 180 seconds for the Windows probe or envd bootstrap. Use a
client timeout long enough for the disk copy and first boot.

If `WaitReady` times out waiting for the Windows envd bootstrap listener,
check the NetKVM driver, DHCP lease and `AgentENV Windows envd` startup task.
Verify that the guest firewall allows TCP `37643` from the node’s `veth_cidr`.
If the CIDR changed, rerun the guest installer with the new value and reboot.

To publish a configured template under a new alias, use the import route.

```sh
curl --fail-with-body \
  -X POST "$AENV_API_URL/templates/windows/import" \
  -H "X-API-Key: $AENV_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"sourceTemplateID":"windows-arm64","alias":"windows-arm64-envd"}'
```

Use the returned `templateID` or alias with `/sandboxes` or `/v2/sandboxes`.
`GET /templates/{templateID}/requirements` reports the Windows firmware and
runtime requirements.

### Guest access and VNC

- Envd uses the guest's authenticated control port (default `49983`). The
  bootstrap management port `37643` is internal and blocked on the public
  proxy.
- The graphical console is binary RFB over an authenticated WebSocket.
  Use `GET /sandboxes/{id}/vnc` with `X-API-Key` and a WebSocket-to-TCP bridge.
  It returns `401` for bad credentials, `404` for unknown consoles, `409` when
  the sandbox is not running, and `502` on connection failure.
  `GET /sandboxes/{id}/vnc` is a WebSocket upgrade endpoint and is intentionally
  not included in `src/api/openapi.yml` because the `rust-axum` generator does
  not model WebSocket upgrades; it is registered directly in
  `src/api/console.rs`.
- Probe-only templates expose TCP port `37643` inside the management network
  for readiness and otherwise reject guest-agent options.

### NTFS volumes

Use the Windows agent built from this checkout. Older agents can accept
`/init` without mounting the requested disks. For requests with volumes,
the node checks the `X-AgentENV-Volume-Count` response header before marking
the guest ready. If confirmation is missing, update `windows-envd.exe` in the
template and shut down the guest cleanly before retrying.

Create an NTFS persistent volume for an envd template.

```sh
curl --fail-with-body \
  -X POST "$AENV_API_URL/volumes/windows" \
  -H "X-API-Key: $AENV_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"name":"win-data","mode":"exclusive","sizeMB":512}'
```

Attach at create time with `volumeMounts` and a Linux-style mount path, for
example `[{"name":"win-data","path":"/data"}]`. The guest path is
`C:\AgentENV\volumes\data` by default. Volumes are 16 MiB to less than 2 TiB.
A read-only clone uses `"mode":"ro","fromVolume":"<id>"` and requires a cleanly
detached source generation. A second exclusive writer is rejected with `409`.

### Pause, resume, snapshots and deletion

- Expiry deletes the sandbox by default. An envd template can opt into pause
  on expiry with `"autoPause":true`.
- `POST /sandboxes/{id}/pause` stores a private version-1 Windows continuation
  (`backend=stratovirt`, `guest=windows`) for same-node restart and resume.
  Active client streams must reconnect.
- `POST /sandboxes/{id}/snapshots` publishes a native memory snapshot, and
  `POST /sandboxes/{id}/fork` creates independent children inheriting the
  captured Windows state.
- `POST /sandboxes/{id}/disk-snapshots` with JSON body `{}` shuts down Windows,
  captures the system disk, firmware, UEFI variables and any NTFS volumes,
  cold-boots the source and publishes a distributed cold template.
- On deletion of a running sandbox with writable NTFS volumes, AgentENV
  requests a clean shutdown before sealing the volumes. A read-only clone
  requires a generation recorded as cleanly detached.

Published Windows snapshots retain the disk, firmware, UEFI variables and, for
memory snapshots, `vm_state.bin` and native `stratovirt-memory.bin`. The Windows
system disk is a standalone file. Linux disks and NTFS data volumes use the
shared OverlayBD infrastructure.

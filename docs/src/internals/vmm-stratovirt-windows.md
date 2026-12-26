# StratoVirt Driver for Windows ARM64

AgentENV runs Windows 11 ARM64 on StratoVirt’s `virt` machine with KVM.
The sandbox engine still coordinates the lifecycle, network, volumes and
snapshot publication. The StratoVirt driver chooses the machine, creates its
devices and handles VM state. The Windows guest agent runs inside the VM.

For host setup, template preparation and API examples, see
[Windows ARM64 Sandboxes with StratoVirt](../deployment/stratovirt-windows.md).

## Selecting the guest

A backend name alone no longer identifies the machine or the snapshot format.

| Backend | Guest | Boot path | Memory snapshot |
| --- | --- | --- | --- |
| Firecracker | Linux | Direct kernel boot | Firecracker VM state and layered RAM |
| [StratoVirt](vmm-stratovirt-adapter.md) | Linux | MicroVM with kernel and tools drive | Linux v2 profile with layered RAM |
| StratoVirt | Windows ARM64 | `virt` with UEFI and a system disk | Windows v1 profile with native RAM |

The create handler in `src/api/impls/sandbox.rs` looks up a published template
first. On a miss, it checks `stratovirt.templates` for a local Windows template.
Windows requires `stratovirt.windows_enabled` and an enabled StratoVirt backend.
The default VMM for fresh Linux guests has no effect on this selection.

`WindowsSandboxBuildSpec` resolves the files and resources for the orchestrator.
The driver uses separate launch modes for a cold boot, snapshot restore and
private resume. All three use the same Windows device layout. The generated API
routes template import, requirements, NTFS volume creation and disk snapshots
to the template, volume and sandbox handlers. Clients select a compatible node
directly for Windows creation and node-local templates.

## Machine and writable files

`src/sandbox/stratovirt/windows.rs` builds the command for both `server windows`
and managed sandboxes. The standalone launcher can attach installer ISOs as
USB storage. A managed sandbox gets a TAP device in its own network namespace.

| Device | Binding |
| --- | --- |
| ARM64 CPU and memory | `-cpu host,pmu=on` with the template’s vCPU count and memory size |
| UEFI | Read-only firmware on pflash unit 0, writable variables on unit 1 |
| System disk | `virtio-blk-pci` at `0x2`, self-contained QCOW2 or sector-aligned RAW |
| Network | `virtio-net-pci` at `0x6` |
| Input and display | xHCI at `0x9`, USB keyboard and tablet, RAMFB and loopback VNC |
| NTFS data disks | `virtio-blk-pci` at `0x10 + slot`, serial `aenv-volume-<slot>` |

The driver copies the firmware, variables and disk into the sandbox workspace
using `cp --sparse=always --reflink=auto`. The template stays unchanged when a
guest writes to its disk or updates UEFI boot entries. A QCOW2 backing file
would introduce a dependency outside the snapshot, so the template validator
rejects it. The system disk bypasses the Linux OverlayBD image configuration
parser and the ublk root drive.

## Boot and guest access

1. The network manager allocates a private DHCP slot. Inside the namespace,
   `dnsmasq` assigns `192.168.255.253` on `192.168.255.252/30` with gateway
   `192.168.255.254`. Each namespace can use the same guest addresses.
2. The engine isolates guest traffic during bootstrap. The driver starts
   StratoVirt and checks its status over the QMP control socket.
3. `wait_windows_readiness` gives the guest up to 180 seconds. The template’s
   `envd_version` determines which protocol the node expects on TCP `37643`.
4. Once the guest is ready, the engine applies the sandbox network policy.
   A reconstructed VM repeats guest initialization before returning to use.

| Template | Readiness check | Guest features |
| --- | --- | --- |
| Probe only, `envd_version` omitted | Read the exact TCP greeting `agentenv-windows-ready\n` | Desktop access through VNC |
| Windows envd | `POST /init` on `37643`, then `GET /health` with `X-Access-Token` on the control port (default `49983`) | VNC, commands, files, environment variables and NTFS mounts |

The private bootstrap request supplies the sandbox identity, access token,
environment and volume mounts. The guest firewall and Windows envd restrict
bootstrap to the management CIDR. This is the node’s `network.internal.veth_cidr`.
It differs from the guest’s DHCP subnet. A mismatch can leave a working desktop
visible over VNC while `WaitReady` times out.

`src/api/console.rs` checks the caller’s team and proxies binary RFB traffic
over `GET /sandboxes/{id}/vnc` with a WebSocket upgrade. The underlying VNC
listener stays on loopback. Windows rejects arbitrary attached drives, custom
extension parameters and MCP settings. Expiry defaults to deletion. An envd
guest can request pause on expiry with `autoPause: true`.

## NTFS data volumes

The volume manager records the filesystem alongside each volume. Windows
accepts up to 16 NTFS volumes through `volumeMounts` on envd templates.
`src/volume/ntfs.rs` prepares a single MBR partition starting at sector 2048.
These disks use the shared OverlayBD and ublk volume path.

The agent locates each disk by serial and maps a mount such as `/data` to
`C:\AgentENV\volumes\data`. A memory restore reuses the captured device
layout. A cold snapshot with captured volumes also rejects replacement mounts.

When deleting a running guest with volumes, the engine requests ACPI shutdown
before sealing the disks. The orchestrator records a clean detach only after
successful capture. A read-only clone requires a cleanly detached source
generation. A failed capture cannot qualify that generation for cloning.

## Capture and restore

| Operation | What happens to the source | Saved state |
| --- | --- | --- |
| Template import | The node reads the configured, offline template | Cold boot files |
| Disk snapshot | Shut down Windows, capture files and cold-boot the source | Cold boot files and any captured volumes |
| Memory snapshot or fork | Migrate state, reap the old process and reconstruct the parent | Boot files, native VM state, full RAM and any captured volumes |
| Pause | Stop the source and keep a private continuation on the node | Windows v1 paused record and local artifacts |

For memory capture, `StratoVirtDriver` keeps the original migration files
separate from the exported copies. This lets the engine reconstruct the parent
if exporting the snapshot fails after the old process exits. Clients need to
reconnect after a process replacement. A cold boot starts a new Windows session.

### Published snapshot format

A StratoVirt manifest has exactly one guest profile, `stratovirt` for Linux
or `windows` for Windows. Firecracker has neither. The Windows profile lives in
`crates/domain/src/snapshot/record.rs` and `src/snapshot/stratovirt.rs` validates
it. This example shows `manifest.windows` for a memory snapshot with one NTFS
volume. Sizes are illustrative and hashes are abbreviated.

```json
{
  "format_version": 1, "guest": "windows", "machine": "virt",
  "arch": "aarch64", "virtualization_mode": "kvm", "boot_kind": "memory",
  "readiness": "envd", "envd_version": "0.4.0", "control_plane_port": 49983,
  "firmware": {"size": 67108864, "sha256": "sha256:<code>"},
  "variables": {"size": 67108864, "sha256": "sha256:<vars>"},
  "disk": {"format": "qcow2", "file": {"size": 1073741824, "sha256": "sha256:<disk>"}},
  "volumes": [
    {"slot": 0, "mount_path": "/data", "read_only": false}
  ],
  "migration": {
    "vmm_digest": "sha256:<binary>", "cpu_profile": "sha256:<cpu>",
    "state": {"size": 8192, "sha256": "sha256:<state>"},
    "memory": {"size": 8590000128, "sha256": "sha256:<native-file>"}
  }
}
```

Both boot kinds store `windows-firmware.raw`, `windows-vars.raw` and
`windows-disk.img`. The disk format is explicit. `rootfs_virtual_size` records
the guest-visible disk capacity, while `disk.file.size` records the file length.
Volume slots start at zero and match the captured NTFS paths and access modes.

A cold profile omits `migration`. A memory profile also requires `vm_state.bin`
and `stratovirt-memory.bin`. Restore checks the file digests, StratoVirt binary
digest and CPU profile before loading the saved machine. Windows snapshots
carry no Linux root filesystem layers, layered RAM or startup pack.

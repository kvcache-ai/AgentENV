# StratoVirt driver for Linux

StratoVirt (SV) runs Linux MicroVMs on AArch64 hosts with KVM. It uses
the [shared sandbox engine](vmm-firecracker-refactor.md) for networking,
guest readiness, hooks, volumes and capture coordination. Firecracker
(FC) remains the default. See [Linux sandboxes with StratoVirt](../deployment/stratovirt-linux.md)
for build instructions and a launch example.

## 1. Differences from Firecracker

The IF numbers refer to the [current contracts](vmm-backend-boundary.md).

| Contract | StratoVirt behavior |
| --- | --- |
| IF-8 · Empty process pool | Spawn on demand. Keep the shared network and block pools. Skip VMM pool creation, refill and shutdown. |
| IF-15 · Disk count | Four block devices total. Tools and rootfs leave two positions shared by attached images and volumes. Enforce any lower node limit too. |
| IF-15 · Extra drives on restore | Preserve the captured topology. Allow verified same-position clones. Reject new attachments even if fewer than four devices were captured. |
| IF-7, IF-15 · Disk rate limiting | Reject SV launches when the FC disk limiter is enabled. SV's IOPS option alone cannot preserve bandwidth, burst and restore-time reset behavior. |
| IF-13 · Guest metadata | SV accepts basic identity fields but lacks arbitrary extras and path-specific reads. Preserve the guest contract on the AgentENV side, including Compose's `/imageConfigs`. |

## 2. Runtime contract

SV starts with guest execution paused. The driver installs the sandbox
identity and metadata responder before letting the guest run. It uses
the QEMU Machine Protocol (QMP) over a private Unix socket to control
the process. The engine checks guest readiness separately through envd.

Fresh boots need no incoming RAM. All restores, including parent
reconstruction, fork and startup recording, use layered memory backed by
ublk and Linux `userfaultfd` (UFFD). Native full-RAM images are unsupported.

## 3. Configuration and routing

This example selects SV for fresh launches and enables both drivers for
restore. Merge the first two keys into the existing `[sandbox]` table,
preserving its access-token settings. Set the binary path in the existing `[stratovirt]` table.

```toml
[sandbox]
default_vmm = "stratovirt"
enabled_vmms = ["firecracker", "stratovirt"]

[stratovirt]
binary = "/opt/stratovirt/bin/stratovirt"
```

For an SV-only run, change `enabled_vmms` to `["stratovirt"]` and keep
`default_vmm = "stratovirt"`. For a dual-driver run with FC as the fresh
default, change only `default_vmm`. These settings apply to the node.
The HTTP request schema stays unchanged.

The default must be in the enabled set. Enabling SV requires a local
binary path. Disabling FC skips its process pool, although dependency
setup still checks the FC binary.

| Source | Driver choice and validation |
| --- | --- |
| OCI cold start or image-based build | Use the configured default once and carry it through the operation. |
| Snapshot, template launch or derived build | Use the resolved manifest backend. Old records with an absent backend continue to mean FC. Reject unknown or disabled backends. |
| Paused record | Keep writing FC's existing raw config. For SV, store `backend = "stratovirt"`, a continuation version and the private config inside the existing JSON `state` object. Leave the outer record version unchanged. Only untagged FC-shaped payloads enter the FC decoder. Never retry a failed tagged decode as FC. |
| Fork | Children inherit the source driver's captured machine configuration. Check every requested volume substitution against the captured layout. |
| Recorder | Use the capture's driver and the shared recording lifetime. An SV recorder uses a private memory device and suppresses hooks. Skip ineligible captures as described in section 5. |

The startup scan in `src/orchestrator/persistence/file_backed.rs` checks
paused records before cleanup. An incompatible tagged record can prevent
startup. Drain paused workloads and check dependent templates before
disabling their driver. Changing the default does not convert saved state.

## 4. Machine driver

### Process and monitor

The driver in `src/sandbox/stratovirt/driver.rs` spawns SV after the engine
supplies the prepared devices and network lease. The `-S` option pauses
an initialized VM, so this process already has a machine configuration.
Each launch gets its own process.

For each monitor command, the client reads the QMP greeting, negotiates
`qmp_capabilities` and sends the command. Asynchronous events can arrive
before the reply. In particular, a STOP event alone cannot confirm that
disk writes have drained.

The Linux launch arguments have the following layout.

```text
-machine microvm -S -smp <cpu_count> -m <memory_mib>M
-kernel <kernel> -append "console=tty0 reboot=k panic=1 pci=off root=/dev/vda ro rootwait init=/init <boot_args>"
-qmp unix:<socket>,server,nowait
-drive file=<path>,id=<id>,format=raw,direct=off,aio=off,readonly=<on|off>
-device virtio-blk-device,drive=<id>,id=blk-<id>
-netdev tap,id=tapnet,ifname=tap0
-device virtio-net-device,netdev=tapnet,id=eth0,mac=06:00:AC:10:00:02
-device virtio-balloon-device,id=balloon0,free-page-reporting=true,deflate-on-oom=true
```

The driver repeats the drive/device pair for `tools`, `rootfs` and up to
two extras (`extra0` and `extra1`). It supplies the guest network settings,
mounts and hook arguments through the Linux boot helpers. The tools disk
appears as `vda`, user rootfs as `vdb` and extra drives as `vdc` and `vdd`.

On restore, device order and access modes must match the capture.
A cloned volume can have a different ID. Its mount path and position
identify the captured device. The driver also restores the recorded
balloon settings and binds the network device to the new slot's TAP.

### Guest metadata and Compose

SV's built-in metadata service cannot deliver arbitrary fields and
path-specific reads such as `/imageConfigs`. AgentENV omits the SV MMDS
commands and runs a metadata responder in each leased network namespace.
The guest still uses `http://169.254.169.254:80` and MMDS V2 tokens.

```text
guest eth0 (169.254.0.21/30) → default gateway tap0 (169.254.0.22)
  → namespace nat PREROUTING → tap0:<allocated_port> → responder
```

The namespace redirects traffic from this guest before the egress proxy
can intercept port 80. The listener uses an allocated port on the TAP
address. The rule has the following form.

```text
-t nat -I PREROUTING 1 -i tap0 -s <vm_ip>/32 -d 169.254.169.254/32 -p tcp --dport 80 -j REDIRECT --to-ports <allocated_port>
```

The responder builds a document from `GuestMetadata` with `instanceID`,
`envID`, `address`, `accessTokenHash` and flattened extras. The JSON limit
is 1 MiB. Each new guest identity has its own metadata tokens, separate
from the envd access token.


| Request | Reply |
| --- | --- |
| `PUT /latest/api/token` with `X-metadata-token-ttl-seconds: 60` | `200`, fresh opaque random token as plain text, without JSON quotes. Accept integer TTL 1–21600 seconds. Reject invalid or missing TTL with `400`. |
| `GET /` with `X-metadata-token: <token>` and `Accept: application/json` | `200`, complete metadata JSON object. |
| `GET /imageConfigs` with the same headers | `200`, the JSON **array** from `ImageConfigs::to_value()`. No enclosing object or drive-ID map. |
| Other GET paths | Resolve the requested JSON subtree. Return JSON for JSON requests and plain scalar text for leaf reads without a JSON Accept header. Return `404` for absent keys. |
| Missing, expired or foreign token on GET | `401`. Check header names case-insensitively. Reject `X-Forwarded-For` on token PUT with `403`. |

This is the exact request sequence used by
`crates/aenv/src/commands/compose/guest.rs::READ_IMAGE_CONFIGS`.

```sh
token=$(curl -fsS -X PUT -H 'X-metadata-token-ttl-seconds: 60' http://169.254.169.254/latest/api/token) &&
curl -fsS -H 'Accept: application/json' -H "X-metadata-token: $token" http://169.254.169.254/imageConfigs
```

Example response from `crates/domain/src/image/config.rs`. Compose
indexes entries by `driveId` itself and skips the rootfs entry.

```json
[{"driveId":"data","mountPath":"/mnt/data","config":{"Env":["DATA=1"]}},
 {"mountPath":"/","config":{"Cmd":["/bin/sh"]}}]
```

## 5. Capture, private pause and restore

### Memory ownership

The engine owns ublk leases, source pins, startup recording and prefetch.
The driver owns the monitor, UFFD socket, region map and page readers.
The snapshot manager retains both machine files and the external RAM
layers.

### Save and recover

For private pause, `precapture_pause` completes migration before the
engine starts parallel disk and memory capture. For snapshots and fork,
`capture_snapshot_machine` completes migration before disk capture.

1. Let the engine sync writable volumes. Ask the driver to stop execution
   via QMP `stop` and confirm the stopped state with `query-status`.
   Wait for completed migration before sealing disks. SV's block driver
   drains in-flight I/O on the migration notification
   (`virtio/src/device/block.rs:1480–1518`).
2. Allocate an empty, private capture directory. Request `migrate` with an
   absolute `file:<dir>,memory=external` URI. Poll `query-migrate` with a deadline until the
   result is completed. Treat failed, unknown, malformed or timed-out
   completion as an error. Keep the process and directory owned until the
   writer has stopped. Validate both `state` and `memory` as regular,
   nonempty files within the owned directory. Record sizes and digests.
   The external `memory` file describes the RAM layout.
3. Keep the paused process alive while copying RAM. The driver
   queries `query-mem-mappings` and `query-mem-page-state`. Validate offsets and
   page sizes. For each flat page index `i`, read bit `i % 64` of
   word `i / 64` in each bitmap. Include
   `resident[i] && (has_parent || !empty[i])`. Coalesce adjacent
   selected pages within each region. Use the existing memory writer and retain the resulting
   layer chain. Preserve pages overwritten with zero over a nonzero
   parent. Defer the optional dirty bitmap optimization because querying
   it also resets tracking before the new baseline is committed.
4. After memory capture, reap the saved process and finish its page
   readers before dropping their backing. Disk work can start once
   migration has drained I/O as described above. Retain an independent recovery source
   until the parent is running or private pause persistence is resolved.
   No published record may refer to temporary VM workspace paths.
5. For snapshot and fork, reconstruct the parent from retained state
   in a new process. Reinstall identity and verify agent readiness
   under the original sandbox ID. Restore the source before awaiting
   fork specifications. Keep its route usable across process replacement. Do not
   trigger a second external start hook for internal recovery. Return
   recoverable failure only after confirming parent usability. Poisoned
   disk state, ambiguous execution or failed recovery requires teardown.
6. For private pause, retain machine files and RAM references under the sandbox's service
   root. Flush the files and directory entries before persisting the record
   according to the node durability policy. Record the version, profile,
   artifact references, guest context, volume layout and private disk
   continuation via the existing opaque state field. Keep rollback possible
   until persistence succeeds. Exclude plaintext tokens from continuation
   metadata, logs and fixtures. Treat the guest RAM image as sensitive
   because it can contain credentials.

### Restore

Validate the record and check compatibility before creating a guest.
Resolve paths under owned roots and retain cache handles. Recreate the
captured device order using fresh network and writable disk resources.
Keep the canonical state and RAM immutable. If the VMM can modify incoming
files, create private copies or verified copy-on-write clones for each
launch. A hard link is insufficient isolation for a writable mapping.

Acquire the resolved read-only RAM device through shared resources.
Bind a private UFFD listener and start SV with `-S` and
`-incoming file:<dir>,mapped=false,memory=external,uffd_sock=<socket>`.
Receive the descriptor and region map, validate bounds and start the
readers **before waiting for QMP readiness**. Device restoration can
fault before the monitor answers. On a fatal page-read failure, terminate and
reap the machine, join the workers and report failure. Retain the device
until both readers and prefetch have stopped.

Check the stopped state, apply per-launch identity and policy and only then
continue. Let the engine handle health, guest initialization, mounts and
route registration. For a private resume, signal consumption before the
earliest operation capable of modifying persisted state. An ambiguous
continue reply must never permit a second execution of the continuation.
Clean only obsolete private generations whose owners have released them.

### Startup recording and prefetch

The engine calls `VmmDriver::startup_recording` for finalized distributed
captures. The SV driver skips recording when it is disabled, RAM size is
zero, runtime artifacts are missing or the sandbox has managed volumes,
including read-only ones. The driver checks live drives because the
manifest's `attached_drives` list omits managed volumes.

A recording uses a temporary restore with a dedicated memory device and
no external hooks. The recording task holds a capture lease. Ordinary
restores use shared memory devices and can prefetch from local or remote
storage. A missing startup pack only disables prefetch.

## 6. Snapshot format and compatibility

The optional `SnapshotManifest.stratovirt` field contains a version 2
Linux profile. FC manifests omit this field. The following fragment shows
an SV snapshot with two extra disks. Digest values are placeholders.
The full manifest also carries the rootfs, attached-drive and RAM layers.

```json
{
  "backend": "stratovirt",
  "memory_virtual_size": 536870912,
  "volume_drive_slots": 0,
  "physical_extra_drive_count": 1,
  "stratovirt": {
    "migration": {
      "format_version": 2,
      "vmm_digest": "sha256:<binary>",
      "cpu_profile": "sha256:<cpu>",
      "arch": "aarch64",
      "machine": "microvm",
      "virtualization_mode": "kvm"
    },
    "kernel_digest": "sha256:<kernel>",
    "control_plane_port": 49983,
    "memory_layout": "external",
    "external_memory_bytes": 536870912,
    "state": {"size": 8192, "sha256": "sha256:<state>"},
    "memory": {"size": 4096, "sha256": "sha256:<layout>"},
    "devices": [
      {"role":"tools","read_only":true},
      {"role":"rootfs","read_only":false},
      {"role":"attached","drive_id":"data","mount_path":"/mnt/data","read_only":true},
      {"role":"volume","mount_path":"/mnt/work","read_only":false}
    ],
    "network": {"id":"eth0","mac":"06:00:AC:10:00:02"},
    "balloon": {"free_page_reporting":true,"deflate_on_oom":true}
  }
}
```

- **Types.** Use `u32` for the version, `u16` for the nonzero port and
  `u64` for byte counts. Use the effective guest port. Each digest is
  `sha256:` plus 64 lowercase hex digits. Use `FileDigest::describe` in
  AgentENV for the executable, kernel and both fixed files. Keep only
  serializable values in the domain crate.
- **CPU fingerprint.** The driver uses `backend.rs::cpu_profile`.
  Split each `/proc/cpuinfo` line at the first colon. Trim both sides.
  Keep exactly `Features`, `flags`, `CPU implementer`, `CPU architecture`,
  `CPU variant`, `CPU part`, `CPU revision` and `model name`. Format each
  as `key:value`, sort lexically, deduplicate and reject an empty list.
  Join with LF, no trailing LF. Hash the UTF-8 bytes with
  `crate::digest::sha256_digest`. Compare exactly on restore.
- **Resources.** Read CPU count and RAM MiB from `SnapshotConfig.resources`,
  tools version from `runtime_versions.tools_drive_version` and mode from
  `SnapshotConfig.virtualization_mode`. Require KVM and matching profile
  mode. Check `external_memory_bytes == memory_virtual_size == u64::from(memory_mib) * 1048576`.
  The two file sizes are independent. Private continuations carry the
  same profile and their own resource and tools settings.
- **Device identity.** Use a serde enum tagged by `role`. Array position
  is the slot. Require tools then rootfs. For attached disks match
  `drive_id`, normalized `mount_path` and `read_only` to the corresponding
  `CommittedAttachedDrive`. Keep `sub_path` in that existing record.
  For volumes match normalized `mount_path` and mode to
  `SnapshotConfig.volume_snapshots`. Omit transient volume IDs.
  Count only non-volume extras in `physical_extra_drive_count`. Require
  one-to-one matches, no duplicates and at most four disks total.
  Reuse the network and balloon settings on every incoming launch.

### Storage and compatibility

| Data | Representation and checks |
| --- | --- |
| Compatibility | Require an exact match for version, executable digest, architecture, machine, mode, CPU fingerprint and kernel digest. Reject contradictory guest or device settings before opening writable storage. |
| State | Store native `state` under the existing `vm_state.bin` key with profile size and digest. |
| Memory metadata | Use `SnapshotFile::StratoVirtMemory` for `stratovirt-memory.bin`. Store its length and digest separately from guest RAM bytes. Retain it alongside VM state. |
| External RAM | Store page contents as an OverlayBD layer chain. Require `external_memory_bytes` and memory virtual size to equal configured guest RAM bytes. Allow a startup pack for this generation. |
| Disks | Reuse rootfs, attached-drive and volume layer contracts. Record zero FC slots. Keep logical volume positions in the device profile. |
| Versions | Keep `firecracker_version` populated for FC and empty for SV. Probe kernel and envd through the engine. Record SV identity in the profile. |

The runtime manifest carries the resolved memory metadata path in
`StratoVirtRuntimeArtifacts`. Only the profile is serialized. Publication
and [peer transport](p2p-design.md) treat the VM state and memory layout
as distinct files. The RAM and disk layers follow the existing
[artifact ownership rules](persistence-artifact-inventory.md).

## 7. Verification

The `vmm_stratovirt` tests cover routing, profile validation, metadata
tokens, QMP replies, UFFD descriptor handling and recording eligibility.
The [deployment guide](../deployment/stratovirt-linux.md) gives the test command.
On an AArch64 KVM host, check guest execution before and after restore,
verify that the parent remains usable after a fork and repeat the metadata
requests above with the egress proxy enabled.

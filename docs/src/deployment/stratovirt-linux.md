# Linux Sandboxes with StratoVirt

AgentENV can run Linux microVMs with StratoVirt on an AArch64 Linux host with
KVM. StratoVirt is opt-in. Fresh Linux launches continue to use
Firecracker unless `sandbox.default_vmm = "stratovirt"` is configured. Restores
always follow the backend recorded in the snapshot or paused record.

The shared sandbox engine owns lifecycle, networking, envd, volumes, hooks and
snapshot coordination. The StratoVirt driver owns the microVM process, QMP
control, external-memory snapshots and userfaultfd restore. See the
[StratoVirt adapter design](../internals/vmm-stratovirt-adapter.md) for the
internal contract.

## Host requirements

- AArch64 Linux with working `/dev/kvm`.
- Linux `userfaultfd` support for snapshot restore and parent recovery.
- AgentENV's standard `ublk`, OverlayBD, kernel and tools-drive dependencies.
- A locally built StratoVirt executable. AgentENV does not download StratoVirt
  automatically.

Build StratoVirt from its `dev` branch with the balloon device enabled.
AgentENV includes this device on every Linux MicroVM.

```sh
cargo build --locked --release --bin stratovirt --features virtio_balloon
```

## Configure the node

Add the StratoVirt binary and select a driver policy in the node configuration:

```toml
[sandbox]
# Fresh Linux and image-based builds use StratoVirt.
default_vmm = "stratovirt"
# Drivers available for fresh starts and restores.
enabled_vmms = ["firecracker", "stratovirt"]

[stratovirt]
binary = "/opt/stratovirt/bin/stratovirt"
```

For a StratoVirt-only node, keep `default_vmm = "stratovirt"` and set
`enabled_vmms = ["stratovirt"]`. To keep Firecracker as
the fresh default while restoring StratoVirt snapshots, set
`enabled_vmms = ["firecracker", "stratovirt"]` and leave
`default_vmm = "firecracker"`.

Set `enabled = false` under `[machine.disk_rate_limit]` for StratoVirt launches.
StratoVirt does not implement Firecracker's disk bandwidth limit contract.

Start the node normally with `AENV_CONFIG_PATH` pointing at this file:

```sh
AENV_CONFIG_PATH=/etc/agentenv/node.toml server
```

The node requires a configured StratoVirt path. The driver checks the binary
and kernel files at launch. A StratoVirt-only node skips the Firecracker
process pool. Dependency setup still checks for Firecracker and may download it.

## Launch and use Linux sandboxes

Fresh sandboxes, template builds, local and distributed snapshots, pause/resume,
fork and parent reconstruction use the same API and lifecycle as Firecracker.

For a direct OCI cold start:

```sh
curl --fail-with-body \
  -X POST "$AENV_API_URL/sandboxes-cold" \
  -H "X-API-Key: $AENV_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"image":"ubuntu:24.04","timeout":300,"autoPause":false}'
```

Use an ARM64 OCI image reference. The returned `sandboxID` can be used with the
regular sandbox, envd, snapshot, pause and fork APIs.

### Pause, resume and snapshots

- Paused Linux continuations are stored in
  `$AENV_HOME/sandboxes` as StratoVirt-tagged JSON using the version-2 Linux
  profile. A compatible node can restore them after a server restart.
- Snapshot memory is stored in external OverlayBD layers and restored through
  `userfaultfd`. StratoVirt native full-RAM images are rejected.
- Snapshot and paused records bind the StratoVirt executable digest, CPU
  profile, kernel digest, device layout and configured control-plane port.
  Restores must run on a compatible AArch64 KVM node with the matching runtime.
- Local snapshots can be promoted and distributed snapshots can be resolved and
  restored on compatible nodes. After a snapshot or fork, StratoVirt
  reconstructs the parent in a new process under the same sandbox ID.
  Firecracker resumes the original process in place.

### Scope and limitations

- Linux StratoVirt supports AArch64 KVM only.
- Restores require the matching StratoVirt executable, guest kernel and
  compatible device layout.
- Attached images and volumes share two extra drive slots. Restore preserves
  the captured layout, so new drives can only be added at fresh launch.
- Linux startup, snapshots and paused continuations keep the existing
  Firecracker JSON formats untouched.

## Verification

Run the focused StratoVirt driver tests on a development host:

```sh
cargo test --offline --locked -p agentenv --lib vmm_stratovirt
```

For an isolated hardware smoke test, start a node with a private configuration
and `AENV_HOME_PATH`, `AENV_RUNTIME_PATH`, and `AENV_DEPS_PATH`, then create an
ARM64 cold sandbox through `/sandboxes-cold`. Use default network pools unless
the host already has conflicting AgentENV resources.

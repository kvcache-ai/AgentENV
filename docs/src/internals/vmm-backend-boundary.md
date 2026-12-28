# The sandbox and the VMM boundary

When a sandbox starts, AgentENV talks to two different processes. It
configures **Firecracker** over a Unix socket on the host. It then contacts
**envd** over TCP inside the guest to check readiness and finish setup.
A successful Firecracker start tells the node that the virtual machine is
running. Only the second conversation tells it whether the guest can
serve requests.

That distinction explains where the sandbox engine ends and the virtual
machine monitor (VMM) driver begins. The engine manages the lifetime of
one sandbox. The driver translates machine operations into the protocol
and device model of one VMM.

## Before the split

The orchestrator already used `SandboxBackend`. Replacing it meant
replacing the entire sandbox, including networking, volume handling,
extension hooks and guest initialization. The template runner also
constructed `FirecrackerSandbox` directly. A second VMM implementation
would have needed to reproduce that coordination in both launch paths.

![Before the split, FirecrackerSandbox coordinates host resources and talks to both FirecrackerInstance and EnvdInstance.](vmm-backend-boundary.svg)

[Open the original diagram](vmm-backend-boundary.svg)

## After the split

Follow the teal arrows from the orchestrator or template runner. Both
paths reach `Sandbox<D>`. Each sandbox owns one driver, `D`, chosen at
construction. This diagram shows the Firecracker path. The
[StratoVirt driver](vmm-stratovirt-adapter.md) uses the same interface. The dashed
branch shows where tests substitute `FakeDriver` and exercise the same
lifecycle without launching a VM.

![After the split, the engine manages host resources and envd. FirecrackerDriver owns FirecrackerInstance and controls the VMM process.](vmm-backend-engine.svg)

[Open the refactored diagram](vmm-backend-engine.svg) · [Follow a launch and capture through the code](vmm-firecracker-refactor.md)

For example, restoring a sandbox can reuse an empty Firecracker process.
The driver knows how to acquire it. The engine receives the accompanying
workspace and network lease, applies the requested network policy and
prepares the disks. The driver loads the VM state. The engine then checks
guest readiness exactly as it would after a cold boot.

## Reading the arrows

Boxes are components. Arrows point from the caller to the component it
uses. The same **IF** number tracks an interaction across both diagrams.
It can refer to a Rust trait, a wire protocol, a process launch or a
convention shared with guest code. Some interactions span several arrows.

### Service and template paths

| ID | Interaction | What crosses the boundary |
| --- | --- | --- |
| IF-1 | Sandbox construction | The orchestrator calls `SandboxBackendFactory`. `NodeSandboxFactory` selects the default driver for fresh launches and the recorded driver for restores. |
| IF-2 | Sandbox lifecycle | The orchestrator and template runner still call `SandboxBackend`. The generic engine now implements start, readiness, pause, snapshot, fork and stop. |
| IF-3 | Private pause | The file persister stores the opaque state returned by `PausedSandboxState::encode`. Firecracker still encodes a `FirecrackerSnapshotConfig`, with no new envelope. |
| IF-4 | Reusable snapshots | The engine returns a `SnapshotHandle`. The API or template builder passes it to the snapshot manager for publication. The resolver supplies the files for a later launch. |
| IF-5 | Template construction | Two typed constructors in `sandbox/factory.rs` build temporary sandboxes from an image or a base snapshot. |
| IF-6 | Guest commands | The template runner uses `SandboxExecutor` for build steps. The engine provides an executor backed by envd. |

### Machine, host and guest

| ID | Interaction | What crosses the boundary |
| --- | --- | --- |
| IF-7 | VMM control | `FirecrackerDriver` calls `FirecrackerInstance`. The instance sends HTTP requests over the Firecracker Unix socket to configure, pause, capture, load and resume the VM. |
| IF-8 | Process acquisition | The driver spawns Firecracker or adopts a warm process for restore. A pool hit transfers the workspace and network lease to the engine. |
| IF-9 | Linux boot | Guest init expects tools on `vda`, user rootfs on `vdb` and extra drives starting at `vdc`. Linux argument helpers are shared. Firecracker binds the devices. |
| IF-10 | Block devices and RAM | The driver describes the rootfs and memory backing. `SandboxResources` acquires and retains the corresponding ublk devices. |
| IF-11 | Network lease | The engine configures the slot. The driver receives the namespace path, host interaction IP and Linux network boot argument. Firecracker attaches to `tap0`. |
| IF-12 | Guest communication | `EnvdInstance` reaches the guest agent over TCP. The orchestrator registers the guest IP for the proxy. This path bypasses the VMM control socket. |
| IF-13 | Guest metadata | The driver sends the sandbox identity, token hash and extra metadata through Firecracker's MicroVM Metadata Service (MMDS). It replaces inherited metadata before resuming a restored guest. |
| IF-14 | Extensions | The engine runs the fresh or resume hook and retains its guard for shutdown. The orchestrator handles parameter updates. |
| IF-15 | Volume and drive layout | The API resolves volume leases and checks available slots through a node helper. Firecracker validates the resolved layout and patches newly occupied slots. The engine mounts new drives through envd. |
| IF-16 | Image protection | The orchestrator pins the image configurations reported for starting, running and paused sandboxes. A source snapshot handle separately keeps its files alive. |

### Node services

| ID | Interaction | What crosses the boundary |
| --- | --- | --- |
| IF-17 | Runtime versions | Node helpers report configured versions for fresh starts and probe the executable and guest for template builds. Restores retain captured version metadata. |
| IF-18 | Node setup and recovery | Node helpers expose the work root and manage the Firecracker pool. Dependency installation and recovery still know the Firecracker binaries and paths. |
| IF-19 | CPU policy | The node locates the CPU template helper. The scheduler computes the cluster policy. The factory and template builder share the result for fresh boots. |
| IF-20 | Startup recording and prefetch | The driver supplies an optional recording task. The engine attaches it to a distributed capture. The resource owner manages dedicated recording devices and shared memory prefetch. |

For more detail, see [networking](networking.md), [the guest proxy](proxy-design.md),
[volume semantics](../concepts/volumes/index.md) and
[artifact ownership](persistence-artifact-inventory.md).

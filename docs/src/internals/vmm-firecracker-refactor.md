# Separating the sandbox lifecycle from Firecracker

A sandbox can outlive the process that runs it. For example, a private
pause saves the guest, releases the process and keeps enough state to
resume the same sandbox later. A reusable snapshot has a different
outcome. The original guest keeps running while another sandbox can
start from the captured state.

The engine owns those lifecycle decisions. The Firecracker driver knows
how to stop guest execution, capture machine state and resume it safely.
The [component diagrams](vmm-backend-boundary.md) show how this division
fits into the rest of the node.

## Two interfaces at different levels

`SandboxBackend` is the orchestrator's view of a complete sandbox.
`VmmDriver` is the private Rust interface that `Sandbox<D>` uses to
operate a machine. The engine also implements `SandboxExecutor` for
callers that run commands inside a guest.

The existing public name remains available through a type alias in
`src/sandbox/firecracker/sandbox.rs`.

```rust
pub type FirecrackerSandbox = Sandbox<FirecrackerDriver>;
```

Existing callers can still use `FirecrackerSandbox::new` and
`FirecrackerSandbox::from_snapshot`. The constructors initialize one
driver and one engine. There is no second copy of the sandbox state.

### Where to look in the code

Paths below are relative to `src/sandbox/`.

| File | Responsibility |
| --- | --- |
| `factory.rs` | `NodeSandboxFactory` implements the service factory. Separate typed functions construct temporary template sandboxes. |
| `node.rs` | Runtime version lookup, CPU helper selection, work root, pool lifecycle and snapshot slot queries. |
| `engine.rs` | `Sandbox<D>` orders launch, guest initialization, mount operations, capture, recovery, fork and teardown. |
| `resources.rs` | `SandboxResources` holds live device handles, the network lease, extension guard, prefetch task and source snapshot. |
| `driver.rs` | `VmmDriver` defines the machine operations, plans and results the engine can use. |
| `firecracker/driver.rs` | `FirecrackerDriver` owns the instance, device layout, Firecracker configuration, capture state and dirty-memory policy. |
| `firecracker/instance.rs` | `FirecrackerInstance` manages the process and sends Firecracker API requests over its Unix socket. |
| `linux_boot.rs` | Linux boot arguments, filtering and the rules for mounts that need a running guest agent. |

The orchestrator still owns the service record, image pins and proxy
route. The snapshot manager still owns publication. A driver can work
with resolved snapshot files without the snapshot manager constructing
a sandbox or depending on a driver implementation.

## Following a launch

**Service requests** enter through `NodeSandboxFactory`. The factory
returns an unstarted `Box<dyn SandboxBackend>`. For a Firecracker snapshot
it checks the recorded backend before delegating to the Firecracker
factory. For a private Firecracker resume it delegates decoding of the existing
Firecracker payload. The orchestrator supplies the persistent storage
directory, sandbox ID and current guest access token when required.

**Template builds** use `build_template_fresh_sandbox` or
`build_template_snapshot_sandbox`. The runner keeps a concrete type
that implements both lifecycle and guest execution. An image-based build
supplies the planned CPU configuration, guest context, CPU count and RAM.
A derived build carries its base snapshot. Both use temporary storage.

Once constructed, both paths use the same engine.

1. **Acquire the machine.** `start_nowait` prepares the tools drive,
   validates the driver configuration and calls `acquire`. On restore,
   Firecracker can adopt a pooled process. The driver keeps the instance
   and returns its workspace and network lease in `AcquiredMachine`.
   Explicit stdout or stderr paths bypass the pool. A workspace change
   only moves the storage root when it was temporary.
2. **Prepare host resources.** The driver provides a `RootfsPlan` and,
   when needed, a `MemoryPlan`. The engine prepares drives, configures
   the network lease, runs the extension hook and creates the envd client.
   It passes paths, device bindings and hook output to the driver as
   `MachineInput`. The engine retains the handles that keep them valid.
3. **Activate the VM.** On a cold boot the driver configures the machine,
   CPU, boot source, drives, network, MMDS and balloon before starting
   execution. On restore it loads the VM paused, updates the new drive
   bindings, replaces guest metadata, reconciles the disk rate limiter
   and resumes execution.
4. **Finish guest setup.** For a service launch, the orchestrator pins
   starting artifacts before `start_nowait` and running artifacts after
   it. It registers the handle and calls `wait_for_ready`. The engine
   checks envd health, notifies the block service, initializes the guest
   and mounts outstanding drives. The convenience method `start` combines
   launch and readiness for templates and fork children.

### When can a failed resume be retried?

A persisted guest memory image must agree with the writable disk it
describes. The engine validates the rootfs plan and binds the tools
drive first. Immediately before preparing the writable devices it marks
the continuation as consumed. The orchestrator reads that flag through
`consumed_paused_state()`.

An early failure can leave the saved continuation available for retry.
After that point the disk may have changed, even if the VM never started.
The orchestrator treats that continuation as consumed. Reusing it could
pair old guest memory with newer filesystem contents.

### Why drive planning stays with Firecracker

A restored Firecracker VM has a fixed device layout. The API asks
`snapshot_free_drive_slots` how many additions fit. The Firecracker
planner validates the complete list, including reserved slots and the
ordering of attachments before volumes. The driver binds captured drives
before loading the VM and patches new slots while execution is paused.
The engine only asks envd to mount drives that still need a guest mount.

## Capture and recovery

The caller determines what success means for the source sandbox.

| Operation | Result | Source on success |
| --- | --- | --- |
| `SandboxBackend::pause` | Private continuation under the service storage root | Paused until the orchestrator persists the record and stops the runtime. |
| `FirecrackerSandbox::capture_snapshot` | Reusable capture for callers that manage resume themselves | Paused. |
| `SandboxBackend::snapshot` | Independent `SnapshotHandle` for local or distributed publication | Running before the method returns. |
| `SandboxBackend::fork` | One sparse capture shared by the children | Running before the engine awaits the child plans. Child starts run concurrently and results retain input order. |
| `freeze_and_snapshot_volumes` | Sealed writable volume layers for deletion | Filesystems stay frozen until stop or an explicit thaw if deletion is abandoned. |

For a private pause, the engine syncs writable volumes and pauses the
guest. Firecracker can capture machine state first when writable volumes
require it. The engine then runs machine and disk capture concurrently.
A terminal failure in either branch takes precedence. A recoverable
failure means the source can serve requests again.

For a reusable snapshot, the engine combines the driver's machine state
and memory with the captured disks. `finish_snapshot` retains the files
before `commit_snapshot_capture` advances the live memory baseline.
Firecracker clears dirty ranges on resume only when its policy calls for
it. An unsupported clear falls back to cumulative tracking. An ambiguous
clear makes the baseline unsafe to reuse.

Distributed capture can also start a temporary VM to record memory reads
for prefetch. The recording task holds a lease on the capture directory.
A missing startup pack leaves the snapshot usable.

## Teardown

A normal stop waits for process exit and releases the resources. When
Firecracker has drained I/O and killed a paused VM, `StopOutcome::KilledPaused`
allows the engine to release eligible disk devices early. The teardown
task keeps the workspace, mapped memory, network lease and source
snapshot alive through process exit. `stop` waits for that task.
`stop_detached` transfers the join handle to the caller.

## Compatibility and tests

Firecracker remains the default VMM. This refactor introduces
no backend selector, HTTP API change, scheduler protocol change or
storage migration. Existing private pause records, snapshot keys and
Firecracker configuration names remain valid. The driver contract still
uses AgentENV's Linux boot, OverlayBD and ublk conventions.

The focused tests exercise the engine with `FakeDriver`, including
capture ordering, resource release, pause recovery, failed fork planning
and both sides of the resume retry boundary. A Firecracker-specific test
checks that restore uses the current node runtime while preserving
captured guest assets.

```sh
cargo test -p agentenv --lib vmm_refactor
```

The fake driver skips real device and guest I/O. See
[Sandbox Internals and Testing](sandbox-testing.md) for host requirements
and Firecracker integration coverage.

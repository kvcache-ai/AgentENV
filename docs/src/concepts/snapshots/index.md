# Snapshots

A snapshot is a reusable checkpoint of a sandbox. It preserves the sandbox's
filesystem and runtime state so that you can later start a new sandbox from the
same point instead of rebuilding the environment and rerunning setup work.

- **Templates** are stored as snapshots. A template build commits one snapshot;
  the template ID is an alias that resolves to it.
- **Warm-started sandboxes** restore the state of a committed template or snapshot.
- **Running sandboxes** can produce new snapshots, capturing their current
  state for later reuse or branching.

## Temporal and Local State

Temporal pause preserves a single-use continuation for resume on its node.
It drains in-flight disk I/O and flushes buffered indexes so the state can be
reopened, without fsyncing the disk upper files in that checkpoint step. The
latest paused state is not guaranteed to survive host power loss or a kernel crash.

Local snapshots keep immutable state independently of the source sandbox for
later publication. They remain available only while the publishing owner process
retains them. Creation succeeds after their files are ready and shared catalog
metadata is committed. They are not recovered into a new process after a restart.

Promotion publishes the same snapshot ID through the Distributed repository
before releasing the Local store's reference. Existing readers retain their
artifact leases. Deletion retires the catalog entry and releases the Local
store's reference. Garbage collection reclaims retired repository artifacts
after their last pin is released.

## What a Snapshot Preserves

A snapshot preserves:

- VM state and memory, allowing running processes to continue from the captured point.
- The root filesystem and its changes.
- Attached-drive contents and attachment metadata.
- Mounted-volume contents, mount paths, sizes, and access modes. Starting from
  the snapshot creates new volumes from the captured contents rather than
  reusing the source volume identities.
- CPU, memory, and disk settings, together with command context such as
  environment variables, working directory, user, and startup commands.
- The resolved tools drive OCI source and manifest digest when the sandbox used
  a registry-backed tools drive. Legacy snapshots only record the tools drive
  version and fall back to the restoring host's configured source.

---

Where to Go Next:

- [Create a Snapshot](./create.md) — capture a reusable checkpoint from a running sandbox.
- [Manage Snapshots](./manage.md) — list, inspect, and delete snapshots.
- [Rootfs as an OCI Image](./use.md) — publish or export only the captured root filesystem.
- [Optional P2P Visibility](./p2p.md) — accelerate committed snapshot artifact distribution between nodes.

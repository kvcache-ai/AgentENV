# Sandboxes

A sandbox is an isolated virtual machine run by Firecracker or QEMU.
It has its own kernel, filesystem, processes, and network stack. It is the environment where you run
code, use tools, modify files, and start services.

A sandbox moves through the lifecycle shown below.

```mermaid
stateDiagram-v2
    [*] --> Creating
    Creating --> Running
    Running --> Pausing
    Pausing --> Paused
    Paused --> Resuming
    Resuming --> Running
    Running --> Snapshotting
    Snapshotting --> Running
    Running --> Forking
    Forking --> Running
    Running --> Unhealthy
    Unhealthy --> Running
    Unhealthy --> Killing
    Running --> Failed
    Unhealthy --> Failed
    Failed --> [*]
    Running --> Killing
    Killing --> [*]
```

| State | Description |
|-------|-------------|
| **Creating** | VM is booting, block devices are being attached, networking is being configured |
| **Running** | VM is ready. Commands can be executed, proxy traffic is routed, timeout is ticking |
| **Pausing** | Memory and disk snapshots are being captured |
| **Paused** | VM is stopped. Snapshot artifacts are stored. No resources consumed |
| **Resuming** | Sandbox is being restored from its paused snapshot |
| **Snapshotting** | A persistent snapshot is being captured; sandbox returns to Running after |
| **Forking** | Sandbox is being cloned into child sandboxes; source returns to Running after |
| **Unhealthy** | The virtual machine monitor (VMM) repeatedly failed control plane checks. The VM is isolated and still reserves capacity |
| **Failed** | The VMM exited unexpectedly. The node reclaims resources and retains a diagnostic record |
| **Killing** | VM is being torn down and resources released |

## Sandbox health

The node watches the VMM process for exit and checks its control socket every
30 seconds by default. It uses `GET /` on Firecracker and QMP `query-status`
on QEMU. Each request has one second to confirm that the VM is running.
Three consecutive failures isolate the sandbox. Two consecutive successes restore
access. When another operation holds the QMP connection, the node skips that
check and leaves both counts unchanged. A stopped guest agent or application
can still leave the VMM healthy.
The node normally detects process exits immediately via pidfd. If pidfd is
unavailable, it checks the child process at the configured probe interval.

Control probes run only while the sandbox is running or isolated. If the TTL
expires during isolation, the node defers automatic pause until recovery.
You can still delete the sandbox during isolation.

`aenv list` shows isolated and failed sandboxes. To see them with HTTP, add
`X-AgentENV-Extended-States: true` to `GET /v2/sandboxes` or
`GET /sandboxes/{sandboxID}`. The response can then include `unhealthy` and
`failed` in the existing `state` field. The `state` query filter still accepts
the E2B values `running` and `paused`. Omit the filter to include faults.

Without the header, `GET /v2/sandboxes` lists isolated sandboxes as `paused`
so existing SDKs can find and delete them. The `state=paused` filter includes
them too. They recover automatically when the VMM responds. A resume
request while isolated returns HTTP 409. The running-only `GET /sandboxes`
endpoint omits isolated sandboxes. Both default lists omit failed sandboxes.

By default, a detail request for an isolated sandbox returns HTTP 200 with
`state` set to `paused`. After an unexpected exit, it returns HTTP 404.
In either case, the response to the owner includes
`X-AgentENV-Sandbox-State` with the fault state. A missing or inaccessible
sandbox has no such header. The sandbox proxy refuses new requests with
HTTP 503 during isolation and HTTP 410 after exit, with the same state header.

Use `GET /v2/sandboxes/{sandboxID}/logs` to inspect the most recent 64
node health events. Both `fields.backend` and `fields.source` identify
`firecracker` or `qemu`. Exit events include `fields.signal` or `fields.exitCode`. The node
merges these with guest logs when running and serves node events alone during
a fault. Failed records are kept in memory for one hour after cleanup. Deleting
the sandbox or restarting the node removes the record. A failed sandbox cannot
be resumed. Writable volumes whose latest writes could not be safely captured
remain unavailable.

The node logs a warning every five minutes during prolonged isolation.
You can [limit the duration of isolation](./auto-eviction.md) to release
resources held by an unresponsive VM.
Prometheus exposes current counts in `agentenv_vmm_sandboxes` by
`backend` and `state`, and transitions in `agentenv_vmm_health_transitions_total`
by `backend` and `transition` (`unhealthy`, `recovered`, or `exited`).

---

Where to Go Next:

- [Starting a Sandbox](./starting.md) — start a sandbox from a template, snapshot, or OCI image.
- [Working with Sandboxes](./working.md) — basic commands such as connect, execute commands, transfer files, pause, snapshot, fork, and delete.
- [Auto-Eviction](./auto-eviction.md) — configure TTLs and expiration behavior of the sandbox.
- [Networking](./networking.md) — configure ingress and egress policies of the sandbox.

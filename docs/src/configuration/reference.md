# Runtime Node Configuration

AgentENV reads configuration from a TOML file. The default path is `config/default.toml`. Override it with:

```bash
export AENV_CONFIG_PATH=/path/to/config.toml
# or
cargo run --bin server -- --config /path/to/config.toml
```

## Global Settings

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `home_path` | string | `"/var/lib/aenv"` | Base directory for local AgentENV state. Overridden by `AENV_HOME_PATH` |
| `runtime_path` | string | `"/run/aenv"` | Base directory for transient namespace and daemon-socket state. Overridden by `AENV_RUNTIME_PATH` |
| `deps_path` | string | `"$AENV_HOME/deps"` | Root directory for auto-downloaded runtime assets. Overridden by `AENV_DEPS_PATH` |
| `virtualization_mode` | `"kvm"` or `"pvm"` | `"kvm"` | Virtualization mode for this node. Keep the default unless following the [PVM Deployment](../deployment/pvm.md) guide. Overridden by `AENV_VIRTUALIZATION_MODE` |

Snapshots and paused sandboxes can only be restored in the mode in which they
were created.

`$AENV_HOME` is a literal placeholder in state-path values, not a shell
environment variable. AgentENV replaces it with the resolved `home_path` after
applying `AENV_HOME_PATH`; `ublk.daemon_socket_path` additionally supports
`$AENV_RUNTIME`, which resolves to `runtime_path`. Relative paths without these
placeholders are resolved against the directory containing the configuration
file.

Packaged runtime dependency versions and download URLs live in
`config/deps_manifest.toml`. Only the dependencies for the selected mode are
installed. User configuration should contain runtime behavior and explicit
local path overrides, not the default dependency catalog.

## `[firecracker]`

Firecracker VM binary and boot configuration.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `version` | string | manifest value | Optional Firecracker release override for auto-download |
| `url` | string | manifest value | Optional download URL template override with `{version}` and `{arch}` placeholders |
| `binary_path` | string | derived from manifest/config version | Explicit path to a local `firecracker` binary. Setup skips the Firecracker download and requires this to be a readable, non-empty, executable regular file |
| `boot_args` | string | `"console=ttyS0 reboot=k panic=1 pci=off init=/init …"` | Complete kernel command line. The shipped default also includes DAMON memory-reclaim and free-page-reporting parameters; see `config/default.toml` for the full value. |
| `allowed_extra_boot_args_prefixes` | array of strings | `[]` | Allowed prefixes for `extraBootArgs` on cold-start sandboxes. If empty, no request-provided extra boot args are appended |
| `benchmark_mode` | bool | `false` | Use a dedicated, serial KVM worker for CPU benchmarks. See [benchmark mode](#benchmark-mode). |
| `free_page_reporting` | bool | `true` | Allow the balloon device to report free guest pages to Firecracker at cold boot. Set `false` on a dedicated benchmark worker to test the cost of reclaiming those pages. Budget for higher resident memory. The balloon device, OOM deflation and guest DAMON settings remain in place. Restores inherit the saved device state. Rebuild templates to change it. |
| `socket_timeout_secs` | integer | `3` | Max seconds to wait for the Firecracker API socket |
| `socket_poll_ms` | integer | `1` | Poll interval (ms) for checking socket availability |
| `work_dir` | string | `"$AENV_HOME/firecracker-work"` | Parent directory for per-sandbox Firecracker work directories. These dirs contain runtime sockets, symlinks, local logs, and writable OverlayBD upper layer data such as `overlaybd/upper.data` and `overlaybd/upper.index` |
| `serial_dir` | string | `"$AENV_HOME/logs/serial"` | Directory for persistent Firecracker logs when enabled (per-sandbox subdirectories). Setting this path alone does not enable logging |
| `log_level` | string | unset (disabled) | Optional Firecracker log level (`Error`, `Warning`, `Info`, `Debug`, `Trace`, case-insensitive). A non-empty value enables `firecracker.log` and stdout/stderr capture in each sandbox's log directory. Empty/unset discards stdout/stderr and creates no log files or per-sandbox log directories. Explicit Rust stdout/stderr destinations still enable the requested stream |

## `[qemu]`

Optional QEMU (q35 + KVM) backend for Linux x86_64 KVM hosts, selected per
cold start with `backend: "qemu"`. The runtime and q35 kernel are downloaded
from `config/deps_manifest.toml` when a QEMU sandbox first starts, not at server
startup. Pausing, snapshotting and forking a QEMU sandbox need the AgentENV
QEMU patch that the manifest's runtime carries; with an unpatched
`binary_path`, the operation fails and the sandbox keeps running. Like
Firecracker's, a paused or snapshotted QEMU guest keeps its RAM in a memory
image under the sandbox's storage directory, and snapshots record the guest
machine (`boot_args` and `guest_os`) for warm starts and forks. QEMU snapshots
and forks do not support attached volumes or extra drives.

Windows guests boot with the runtime's `share/qemu` UEFI firmware. The first
start of a Windows disk that lacks windows-envd also downloads windows-envd
and the offline NTFS/registry tools that install it (`[windows_envd]` in the
manifest) to `$AENV_HOME/deps/windows-envd/<version>`. The prepared
disk config and metadata are cached under `<image.cache.root_dir>/qemu`, and
the baked layer is stored in the shared commit store. Installing
windows-envd briefly uses `CAP_SYS_ADMIN` to add a partition node for the
disk's ublk device.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `binary_path` | string | `$AENV_HOME/deps/qemu/<manifest-version>/bin/qemu-system-x86_64` | Optional `qemu-system-x86_64` override. Its runtime must keep `share/qemu` (firmware) beside `bin` |
| `kernel_image_path` | string | `$AENV_HOME/deps/kernel/<manifest-version>/vmlinux.bin` | Optional guest kernel override. q35 needs `CONFIG_PCI`, `CONFIG_VIRTIO_PCI`, `CONFIG_VIRTIO_BLK` and `CONFIG_VIRTIO_NET` built in; the Firecracker kernel lacks them |
| `boot_args` | string | `"console=ttyS0 reboot=k panic=1 mitigations=off page_reporting.page_reporting_order=6"` | Complete kernel command line for Linux guests. `root`, `init`, and per-boot network/extra arguments are appended by AgentENV |
| `allowed_extra_boot_args_prefixes` | array of strings | `[]` | Allowed prefixes for `extraBootArgs` on cold-start sandboxes. If empty, no request-provided extra boot args are appended |
| `socket_timeout_secs` | integer | `10` | Max seconds to wait for the QEMU QMP socket |
| `socket_poll_ms` | integer | `10` | Poll interval (ms) for checking QMP socket availability |
| `work_dir` | string | `"$AENV_HOME/qemu-work"` | Parent directory for per-sandbox QEMU work directories. These dirs contain the QMP socket, symlinks, local logs, and writable OverlayBD upper layer data |
| `serial_dir` | string | `"$AENV_HOME/logs/serial"` | Directory for persistent QEMU logs when enabled (per-sandbox subdirectories). Setting this path alone does not enable logging |
| `log_level` | string | unset (disabled) | Optional QEMU log level (`Error`, `Warning`, `Info`, `Debug`, `Trace`). A non-empty value keeps QEMU's console and error logs under `serial_dir` after the sandbox stops. Empty/unset discards the guest console and keeps only QEMU's error output in the ephemeral work directory |

## `[kernel]`

Linux kernel image for microVMs.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `version` | string | manifest value | Optional kernel version override for auto-download |
| `url` | string | manifest value | Optional download URL template override with `{version}` placeholder |
| `image_path` | string | derived from manifest/config version | Explicit path to a local `vmlinux.bin`. Setup skips the kernel download and requires this to be a readable, non-empty regular file |

## `[overlaybd]`

Optional override for the OverlayBD tools release that setup downloads. When the
section is omitted, the release in `config/deps_manifest.toml` is used.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `version` | string | manifest value | OverlayBD tools release; required when the section is set |
| `package_url` | string | manifest value | Download URL template for the tools archive, with `{version}` and `{arch}` placeholders |
| `url` | string | unset | Fallback for `package_url` |

## `[tools]`

Tools drive image used to boot the AgentENV control plane inside each microVM.
The default release is selected automatically; most deployments can leave this section unchanged.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `version` | string | manifest value | Immutable SemVer release of the complete tools drive; custom distributions should use a unique prerelease such as `0.1.0-custom.1` |
| `url` | string | manifest value | Optional OCI image URL template override with a `{version}` placeholder; requires an explicit `version` when set |
| `drive_path` | string | unset | Local tools ext4 source imported into the versioned dependency directory; requires an explicit `version` |
| `control_plane_port` | integer | `49983` | Port used by envd inside the guest |

Snapshots and paused sandboxes record only `tools_drive_version`. Launch and
restore fetch that version from the configured URL template when it is missing
locally. Releases must be immutable and retained for the lifetime of their
snapshots; changing the default version affects new sandboxes and templates.

OCI tools rootfs images carry `io.agentenv.tools-drive.format=oci-rootfs-v1`
(the tools Dockerfile adds it automatically). They are downloaded and converted
locally with a stable, pinned conversion contract. Converted layers live in the
versioned dependency directory, independently of image-cache eviction. Explicit
`--setup-only` prepares the default release for dependency bundles.

Native OverlayBD images keep lazy reads and automatically download tools layers
in the background after envd is ready, independently of memory and user disks.
Legacy images without the format label provide `tools.ext4`, which is downloaded
and mounted read-only. Tools are not uploaded into snapshot storage. A local
`drive_path` only identifies its declared version.

## Template Rootfs Images

User-visible rootfs images are selected at the template API layer.
`POST /v2/templates/{templateID}/builds/{buildID}` accepts an optional
`fromImage` field:

- omitted: use `[image.resolver].default_image`
- full OCI reference: use the supplied image
- short name: normalize standard Docker Hub forms such as `ubuntu:24.04`
  and `node:20`

## `[image.resolver]`

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `default_image` | string | `ubuntu:24.04` | Image used when template builds omit `fromImage` |
| `convert_standard_oci` | boolean | `true` | Convert standard OCI tar layers into local OverlayBD commits. Set `false` to require OverlayBD-native images or referrers and fail fast otherwise |
| `search_registries` | array of strings | `["docker.io", "ghcr.io"]` | Registries tried when resolving short image references |
| `allowed_registries` | array of strings | unset (no restriction) | Whitelist of registry hosts (e.g. `docker.io`, `registry.example.com:5000`). **Omitting the key** imposes no restriction; an **explicit empty list `[]`** denies every registry. When set to a non-empty list, only references whose registry host is in the list resolve; any other host is rejected as a client (4xx, `ImageReferenceError`) error. See *How the three registry settings interact* below. |
| `try_referrers_overlaybd_prefixes` | array of strings | `[]` | Image reference prefixes for which AgentENV tries OCI Referrers API via `regctl` for an overlaybd-native artifact before converting a standard OCI image locally. Prefixes are matched with simple `starts_with`; include the trailing slash yourself, for example `registry.example.com/` or `registry.example.com/team/`. Requires `regctl` on `PATH`; lookup failures fall back to the source image. |
| `publish_pulled_images` | boolean | `true` | Publish pulled standard OCI images to the shared repository in the background, as `aenv/<host>/<path>:<tag>`. See [Published copies of pulled images](../concepts/sandboxes/starting.md#published-copies-of-pulled-images). |
| `publish_pulled_registries` | array of strings | `[]` | Registry hosts whose pulled images `publish_pulled_images` publishes. An empty list allows every registry. `aenv pull --image` publishes regardless of both keys. |

### How the three registry settings interact

Image resolution runs in two phases, and the three keys act at different points:

1. **`search_registries` — completion.** Only used for *short / unqualified*
   references (e.g. `ubuntu`). Each entry is prefixed to the name to build a
   list of fully-qualified candidates (`docker.io/library/ubuntu:latest`,
   `ghcr.io/ubuntu:latest`, …). Fully-qualified references skip this step.
2. **`allowed_registries` — gating.** Applied right after candidates are built,
   to *both* fully-qualified references and the candidates expanded from
   `search_registries`. Candidates whose registry host is not whitelisted are
   dropped; if none remain, the reference is rejected with a 4xx error. In
   effect the resolvable set of short-name hosts is the **intersection** of
   `search_registries` and `allowed_registries` — e.g. searching `docker.io`
   and `ghcr.io` while only allowing `ghcr.io` resolves short names to
   `ghcr.io` only.
3. **`try_referrers_overlaybd_prefixes` — per-candidate optimization.** Runs
   later, while resolving an *already-permitted* candidate: after its manifest
   is fetched, AgentENV may query the OCI Referrers API on the **same**
   registry/repository for an overlaybd-native artifact. Because referrer
   lookups never leave the source image's own host, they are implicitly
   covered by `allowed_registries` — no separate whitelist entry is needed for
   referrers.

   Two referrer `artifactType`s are recognized, in this order:

   | `artifactType` | Produced by |
   |-----|-----|
   | `application/vnd.containerd.overlaybd.native.v1+json` | accelerated-container-image (`obdconv`) |
   | `application/vnd.azure.artifact.streaming.v1` | Azure Container Registry artifact streaming (`az acr artifact-streaming create`) |

   Both point at an overlaybd-native manifest; only the discovery label
   differs. The referrer manifest is re-validated after it is fetched, so a
   referrer that is not actually overlaybd-native is rejected rather than
   used. Turbo-OCI referrers
   (`application/vnd.containerd.overlaybd.turbo.v1+json`) are never selected —
   AgentENV's overlaybd runtime does not implement the turbo read path.

   To stream from ACR, add your registry (with the trailing slash) to the
   list, e.g. `try_referrers_overlaybd_prefixes = ["myregistry.azurecr.io/"]`.

## `[image.cache]`

Node-local cache root for resolved and converted user images.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `root_dir` | string | `"$AENV_HOME/image-cache"` | Root directory for AgentENV image-cache artifacts |
| `capacity_gb` | integer | `100` | Budget for capacity-driven eviction of local commit bytes. Enforced only when `[image.cache.gc].enabled` is `true`: the background GC evicts least-recently-used source configs once usage crosses the high watermark, down to the low watermark. Omitting this key in a custom config leaves capacity uncapped. |

## `[image.cache.gc]`

Background garbage collection for the image cache. References are tracked in
memory: at startup the cache rebuilds them from the commits and source configs
on disk, and runtime pins come from starting, running, and paused sandboxes.
When enabled, each pass first evicts least-recently-used source configs over the
high watermark (when `capacity_gb` is set) and then deletes local commit files
that are no longer rooted by a cached source config or pinned by a sandbox.
Committed snapshots are durable repository state and do not pin image-cache
commits. Repository-owned layer files of published images are never reclaimed
by the image cache.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | bool | `true` | Enable the background image-cache GC task |
| `interval_secs` | integer | `1800` | Seconds between GC passes (a value `<= 0` falls back to the default) |
| `min_age_secs` | integer | `600` | Minimum time since last use before a source config is eligible for capacity eviction (the LRU floor) |
| `high_watermark_ratio` | float | `0.95` | Begin capacity eviction once local commit bytes exceed `capacity_gb` × this ratio. Clamped to `(0, 1]` |
| `low_watermark_ratio` | float | `0.70` | Evict down to `capacity_gb` × this ratio once the high watermark trips. Clamped to `(0, high_watermark_ratio]` |

Capacity-driven eviction runs only when `[image.cache].capacity_gb` is set;
otherwise the GC still reclaims unreachable commits but performs no watermark
eviction.

## `[image.cache.remote_blocks]`

Overlaybd registryfs_v2 remote block cache settings. The directory is always
`<image.cache.root_dir>/remote-blocks`.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `max_size_gb` | integer | `100` | Maximum size of the overlaybd remote block cache in GiB. This value is written to generated overlaybd `cacheConfig.cacheSizeGB` |
| `open_evict_idle_secs` | integer | `600` | Idle age in seconds after which a cache entry held open by a running sandbox may have its cached blocks reclaimed under capacity pressure. The entry is kept and refills on demand; `0` disables open-entry eviction. Written to generated overlaybd `cacheConfig.openEvictIdleSecs` and applies to both `remote-blocks` and `memory-blocks` caches |
| `refill_size` | integer | `262144` | Bytes fetched from the registry for each cache miss, which is also the cache's block size. Must be a power of two of at least `4096`. A larger value reads an image with fewer, larger requests, but each miss waits for more bytes and the node fetches and stores data that a sandbox may never read. A change empties the `remote-blocks` cache at the next start, because cached blocks keep the size they were written with. Written to generated overlaybd `cacheConfig.refillSize` for the `remote-blocks` cache only; the `memory-blocks` cache keeps `262144` |

Resolved image data is cached under:

```text
<image.cache.root_dir>/
  commits/
    <sha256-commit-digest>/
      overlaybd.commit
                  # full overlaybd commit store shared by OCI conversion and download
  indexes/        # OCI layer + conversion context -> overlaybd commit descriptor
  remote-blocks/  # overlaybd-native remote block cache
  staging/        # temporary OCI pull and conversion workspaces
  configs/        # resolved image configs and their launch metadata sidecars
    <slug>-image.json
    <slug>-image.metadata.json
```

## `[sandbox_proxy]`

Optional host-based data-plane routing for sandbox services.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `domains` | array of strings | `[]` | DNS domains accepted by the server for host-based proxy URLs shaped like `{port}-{sandboxID}.{domain}`. The first configured domain is returned in sandbox create/detail responses as `domain`. |

When `domains` is empty, the server still supports `/proxy` and routing-header
proxy requests, but does not classify requests by `Host`. Domains are normalized
to lowercase, deduplicated, and must be valid DNS names. The configured order is
preserved because `domains[0]` is the advertised sandbox domain.

Environment variable override:

- `AENV_SANDBOX_PROXY_DOMAINS`

## `[network]`

Guest-facing network settings.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `guest_dns_server` | `"auto"` or IPv4 address | `"auto"` | Resolver advertised to guests through the kernel `ip=` boot argument. `"auto"` selects the first node resolver that node egress policy permits, skipping candidates inside `always_denied_cidrs` or the internal pools; if none qualifies, AgentENV logs the skipped candidates and falls back to `8.8.8.8`. An explicit address is always advertised, and the server refuses to start when it falls inside a denied destination. |

Environment variable override:

- `AENV_NETWORK_GUEST_DNS_SERVER`

## `[network.egress]`

Node-level sandbox egress guardrails. These rules are installed before
per-sandbox `allowOut` / `denyOut` rules, so sandbox API requests cannot
override them.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `always_denied_cidrs` | array of IPv4 CIDR strings | `["10.0.0.0/8", "100.64.0.0/10", "127.0.0.0/8", "169.254.0.0/16", "172.16.0.0/12", "192.168.0.0/16"]` | Destination CIDRs that are always rejected from sandboxes before user egress policy is evaluated. Deployments can remove selected RFC1918 ranges when sandbox egress to those destinations is required. |

## `[network.internal]`

AgentENV-internal sandbox address plan. Change these only when the defaults
overlap with host or deployment network ranges.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `host_interaction_cidr` | IPv4 CIDR | `10.11.0.0/16` | Per-slot host interaction address pool. Must contain at least 32768 addresses. |
| `veth_cidr` | IPv4 CIDR | `10.12.0.0/16` | Per-slot namespace veth pair pool. Must contain at least 65536 addresses. |

The two configured CIDRs must not overlap each other or AgentENV's fixed VM tap
link `169.254.0.20/30`. These networks are also treated as reserved sandbox
egress destinations regardless of `always_denied_cidrs`.

## `[machine]`

Default VM resources for sandboxes.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `mem_size_mib` | integer | `1024` | Guest RAM in MiB |
| `vcpu_count` | integer | `2` | Number of virtual CPUs |

## `[machine.disk_rate_limit]`

Per-sandbox disk I/O limits, applied through Firecracker's virtio-blk rate limiter.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | boolean | `false` | Enable per-sandbox disk I/O rate limiting |
| `bandwidth_bytes_per_sec` | integer | `0` | Sustained disk bandwidth limit in bytes per second; `0` means unlimited |
| `bandwidth_burst_bytes` | integer | `0` | One-time bandwidth burst in bytes, granted once when the VM starts (Firecracker's `one_time_burst`). It is consumed before the sustained bucket and never replenished, so it only absorbs the initial I/O spike. Requires `bandwidth_bytes_per_sec` |
| `iops` | integer | `0` | Sustained IOPS limit; `0` means unlimited |
| `iops_burst` | integer | `0` | One-time IOPS burst, granted once when the VM starts. Consumed before the sustained bucket and never replenished. Requires `iops` |

## `[envd]`

In-guest `envd` daemon settings.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `version` | string | `"0.5.15"` | Expected envd version baked into the tools drive image |
| `init_timeout_secs` | integer | `60` | Max seconds to wait for envd to become ready after VM start |
| `poll_ms` | integer | `3` | Poll interval (ms) for envd health check retries |

## `[sandbox]`

Sandbox control communication settings.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `access_token_hash_seed` | string | auto-generated | Optional override for the secret used to derive sandbox envd and traffic access tokens. When unset, normal server startup creates and reuses `$AENV_HOME/secrets/sandbox-access-token-hash-seed`. Configure an explicit shared value for clustered deployments. |

The managed seed is node-local persistent state and must be included in backups of `$AENV_HOME`. AgentENV refuses to generate a replacement when persisted secure or private-ingress sandboxes exist. An explicit environment or TOML value takes precedence over the managed file; changing that effective value invalidates existing sandbox access tokens.

Configure `AENV_SANDBOX_ACCESS_TOKEN_HASH_SEED` with the same value on every runtime node in a clustered deployment. Standalone runtime nodes use their managed seed when it is unset.

## `[volume]`

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `max_size_mb` | integer | `262144` | Maximum persistent volume size in MiB (256 GiB). |
| `max_volume_count` | integer | `4` | Maximum number of persistent volumes that one sandbox may mount. Must be between 1 and the Firecracker extra-drive limit. |

## `[orchestrator]`

Sandbox lifecycle management.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `auto_evict_interval_ms` | integer | `1000` | Poll interval (ms) for background timeout eviction |
| `metrics_interval_secs` | integer | `15` | Guest metrics scan interval; 0 disables collection |
| `metrics_retention_secs` | integer | `3600` | Node-local in-memory guest sample retention (seconds) |
| `metrics_prometheus_enabled` | boolean | `false` | Export per-sandbox guest CPU/memory samples on the node's unauthenticated `/metrics`; requires nonzero `metrics_interval_secs` |
| `metrics_prometheus_max_age_secs` | integer | `60` | Stop exporting resource values at this local sample age; also bounded by `metrics_retention_secs`. Zero makes every sample unavailable. |
| `default_sandbox_timeout_secs` | integer | `15` | Default keep-alive timeout for sandboxes |
| `auto_resume_min_sandbox_timeout_secs` | integer | `300` | When a data-plane request targets a non-running sandbox, automatically resume it (if auto-resume is enabled) and refresh its timeout for no-less than this duration |
| `persisted_sandbox_store_path` | string | `"$AENV_HOME/sandboxes"` | Directory for persisted sandbox state |

## `[pool]`

Shared process-wide warm-pool defaults used by network slots, block devices, and pre-spawned Firecracker processes. Pools prewarm to the low watermark, then grow the refill target geometrically toward the high watermark when real acquisitions drain the pool.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `low_watermark` | integer | `2` | Initial lower bound for all enabled warm-resource pools |
| `high_watermark` | integer | `64` | Maximum idle target for all enabled warm-resource pools |

Component sections:

| Section | Key | Type | Default | Description |
|---------|-----|------|---------|-------------|
| `[pool.network]` | `enabled` | boolean | `true` | When `false`, disables the network-slot maintenance worker; slots are still created on demand |
| `[pool.network]` | `maintenance_enabled` | boolean | `true` | Enable the background network-slot maintenance worker |
| `[pool.network]` | `startup_prewarm` | boolean | `true` | Accepted but currently unused |
| `[pool.block]` | `enabled` | boolean | `true` | Enable the ublk overlaybd warm-device pool |
| `[pool.block]` | `maintenance_enabled` | boolean | `true` | Ignored: the block pool always refills at request time, because the reusable device shape depends on the image and size |
| `[pool.block]` | `startup_prewarm` | boolean | capability-based | Prewarm block devices after the first reusable image shape is known. When omitted, it is enabled only if the kernel supports `UBLK_F_UPDATE_SIZE`; an explicit value overrides detection |
| `[pool.firecracker]` | `enabled` | boolean | `true` | Enable pre-spawned Firecracker processes for snapshot resume |
| `[pool.firecracker]` | `maintenance_enabled` | boolean | `true` | Enable the background Firecracker process maintenance worker |
| `[pool.firecracker]` | `startup_prewarm` | boolean | `true` | Spawn warm Firecracker entries up to the low watermark during server startup |
| `[pool.firecracker]` | `fill_concurrency` | integer | `4` | Maximum number of warm Firecracker processes created concurrently by one maintenance refill batch |

Validation rules:

- `low_watermark <= high_watermark`
- `[pool.firecracker].fill_concurrency > 0`

## `[node_identity]`

Stable identity fields for this node. These values appear in node API responses
and scheduler heartbeats.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `node_id` | string | hostname-derived | Stable node identifier returned by the admin/node APIs |
| `cluster_id` | string (UUID) | nil UUID | Logical cluster identifier included in node snapshots |
| `service_instance_id` | string | generated UUID | Unique process/service instance identifier for the current node runtime |

## `[observability]`

Node-level observability and host metrics collection.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | boolean | `true` | Enable the node/admin observability service. When disabled, `/nodes` returns an empty list and both `/nodes/{nodeID}` and `/nodes/{nodeID}/sandboxes` return `404` |

When observability is enabled, host CPU/memory/disk metrics are collected at request time. CPU percent is computed from two samples; the first node metrics request waits about 100ms to return a measured value.

## `[observability.scheduler_report]`

Optional scheduler heartbeat reporting for multi-node control plane integration.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | boolean | `false` | Enable periodic scheduler heartbeat reporting. Requires `[cluster].scheduler_endpoint` |
| `interval_secs` | integer | `5` | Heartbeat report interval in seconds |

Environment variable overrides:

- `AENV_OBSERVABILITY_SCHEDULER_REPORT_ENABLED`
- `AENV_OBSERVABILITY_SCHEDULER_ENDPOINT`
- `AENV_OBSERVABILITY_REPORT_INTERVAL_SECS`

`AENV_OBSERVABILITY_SCHEDULER_ENDPOINT` overrides `[cluster].scheduler_endpoint` for the reporter process only.

## `[cluster]`

Shared cluster-level service endpoints.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `scheduler_endpoint` | string | unset | gRPC endpoint for the scheduler, for example `"http://127.0.0.1:9090"`. Used by scheduler heartbeat reporting and P2P peer discovery. |

## `[p2p]`

> **Experimental:** P2P has not been tested in production. Keep it disabled in
> production unless the deployment accepts that operational risk.

Project-wide artifact transport configuration. The transport is disabled by
default. When enabled, it is used by the overlaybd P2P HTTP facade and by
snapshot publication/runtime resolution as an optional acceleration path.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | boolean | `false` | Enable the P2P artifact transport. When false, AgentENV uses `DisabledP2pTransport`, so lookups miss and publishes are no-ops. |
| `transport` | string | `"iroh"` | Transport backend. Supported values are `"disabled"` and `"iroh"`. Ignored while `enabled = false`. |
| `store_dir` | string | `"$AENV_HOME/p2p/store"` | Local store used by the transport backend. Relative explicit paths are resolved against the config file directory. |
| `listen_addr` | string | `"0.0.0.0:0"` | Optional local listen address for the embedded transport endpoint. Port `0` lets the OS choose a free port. |
| `lookup_timeout_ms` | integer | `5000` | Timeout for one artifact catalog lookup against a peer. |
| `fetch_timeout_ms` | integer | `30000` | Timeout for fetching one artifact from a peer. |
| `peer_discovery_refresh_interval_secs` | integer | `5` | Interval for refreshing peer endpoints from scheduler. Values below one second are clamped to one second. |

## `[custom_extension]`

Custom extension service configuration. When `url` is unset, the integration is fully disabled. See [Custom Extension](../concepts/custom-extension/index.md).

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `url` | string | unset | HTTP base URL of the custom extension service. When set, AgentENV invokes sandbox lifecycle hooks under `POST {url}/sandbox-hook/*`. |
| `timeout_ms` | integer | `5000` | Timeout for each custom extension HTTP call, in milliseconds. |

## `[database]`

Unified SQL metadata catalog settings (`snapshots`, `volumes`, `images`,
`build_jobs`, `layers`, `layer_heads`, `gc_pins`). Use a shared
PostgreSQL database or standalone `server metadata serve` service for nodes
sharing a repository.

| Key | Environment | Default | Description |
|-----|-------------|---------|-------------|
| `url` | `AENV_DATABASE_URL` | `"sqlite://$AENV_HOME/metadata.sqlite3"` | Metadata catalog target URL. Use `sqlite://<path>` for single-node embedded SQLite (initialized automatically on startup), `postgres://...` or `postgresql://...` for direct PostgreSQL (run `server db migrate` before node startup), or `http://...` / `https://...` to connect to a standalone `server metadata serve` service. |

## `[snapshot]`

Snapshot storage/build configuration.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `local_root` | string | `"$AENV_HOME/snapshots"` | Manager-owned node-local snapshot artifact/cache root. Relative explicit paths are resolved against the config file directory. |
| `local_cache_path` | string | unset | Deprecated pre-0.3.0 alias for `local_root`. Honored when `local_root` is left at its default. |
| `max_local_artifact_bytes` | integer | unset | Node-wide soft admission limit for retained snapshot artifacts, excluding cache. Counts allocated bytes once per inode. Capture requests scan before pausing the VM and reuse a successful result for 60 seconds; concurrent requests share the check. In-flight captures and the reuse window can exceed the limit. Failed scans also remain cached until the next check. Does not reserve capacity or block pause/resume. |
| `repository_backend` | string | `"posix_fs"` | Snapshot repository backend. Supported values: `"posix_fs"` and `"oss"` |
| `p2p_enabled` | boolean | `true` | When enabled, the snapshot manager publishes committed snapshots to the P2P transport and attempts to resolve from it before falling back to the repository backend. |

Environment variable overrides:

- `AENV_SNAPSHOT_LOCAL_ROOT`
- `AENV_SNAPSHOT_LOCAL_CACHE_PATH` (deprecated alias for `AENV_SNAPSHOT_LOCAL_ROOT`)
- `AENV_SNAPSHOT_MAX_LOCAL_ARTIFACT_BYTES`

## `[snapshot.image_publish]`

Source-registry image publication. Only takes effect when `snapshot.repository_backend = "oss"`.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | boolean | `false` | When enabled, publishing a snapshot also pushes its rootfs as an OverlayBD-native OCI image tag `agentenv-snapshot-{snapshot_id}` to the original source registry. Requires source images to be OverlayBD-native in that registry and push credentials in the Docker config (`~/.docker/config.json`). Existing remote layers are referenced by digest; only new delta layers are uploaded. Memory and VM-state artifacts always remain in the snapshot repository. |

## `[snapshot.publish_compression]`

Compression for snapshot layers uploaded to OSS/ACR. Enabled by default,
Distributed snapshot memory layers are written in the configured compressed
format at capture time, and incremental read-write disk layers are compressed
once as they are uploaded, cutting network bytes for cross-node resume. Local
snapshot memory layers stay uncompressed sparse by default so local resume pays
no decompression cost unless `precompress_local = true` opts into capture-time
encoding. This is the only compression section; the legacy knobs under
`[memory_snapshot]` and `[template_build]` were removed from the configuration
schema.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | boolean | `true` | Compress memory layers and incremental read-write layers for OSS/ACR publication. |
| `algorithm` | string | `"lz4"` | Compression algorithm: `lz4`, `zstd`, or `qpl`. `qpl` (Intel QPL / IAA) requires a build with the `qpl` feature on x86_64; startup fails otherwise. |
| `workers` | integer | `4` | Number of blocking threads used to compress 4 KiB blocks within a layer. `1` is sequential; higher values run in parallel without changing the output layout. Clamped to 64. |
| `precompress_local` | boolean | `false` | When `true` (and `enabled = true`), write reusable `Local` snapshot memory layers in the configured compressed format with digests at capture time so `promote` uploads them directly without re-encoding or staging writes. Ephemeral `fork` captures always remain uncompressed sparse. |

Known impact: compressed layers preserve any non-nil LSMT layer UUID (while
layers originally written without a UUID remain `uuid = None`), so P2P
UUID-keyed acceleration still applies to compressed layers that carry a
committed UUID. Snapshot P2P publication skips digest-keyed advertisements for
local raw layers whose digest is absent from the committed record — the
record names the compressed bytes, so the raw digest key would never be
looked up by consumers.

## `[qpl]`

Intel QPL (IAA) settings, used only by builds with the `qpl` feature. IAA work
queues must be configured with `block_on_fault=1`. Each process creates its job
pool when it first uses QPL and keeps it until exit. A hardware job takes about
192 KiB, locked in memory with `mlock`; if `RLIMIT_MEMLOCK` is too low (the
installed systemd unit sets `LimitMEMLOCK=infinity`), a warning is logged and
the jobs stay unlocked. Without IAA the software path is used, and its pool
holds at most 256 jobs. See [Intel IAA Compression (QPL)](../deployment/qpl.md)
for host setup and enablement.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `server_job_pool_size` | integer | `256` | QPL jobs in the server, which compresses layers on publish. Valid range 1-4096. |
| `ublk_daemon_job_pool_size` | integer | `1024` | QPL jobs in `uvm-ublk-daemon`, which decompresses layers on reads. Valid range 1-4096. |
| `direct_decompress` | bool | `true` | Hardware decompression writes straight into the reader's buffer. `false` writes into the job's locked bounce buffer and copies, so the device does not fault on the reader's pages. Applies to the server and `uvm-ublk-daemon`. |


## `[snapshot.memory_startup_pack]`

For both `oss` and `posix_fs` repositories, the capture node briefly resumes a
temporary VM in the background to record startup memory reads. Recording and
prefetching are enabled by default. Publishing does not wait for recording.
The recorder attaches a SHA-256-verified manifest to the committed snapshot.
If the manifest is missing or corrupt, or prefetch fails, resume reads pages
on demand.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | boolean | `true` | Record a first-touch trace after capture and persist a manifest when recording succeeds. |
| `record_min_window_ms` | integer | `200` | Minimum recorder observation window after its first read. |
| `record_quiet_ms` | integer | `300` | Stop recording after this quiet interval. |
| `record_max_window_ms` | integer | `2000` | Hard recorder observation-window cap. |
| `record_budget_secs` | integer | `10` | Best-effort recording budget; it never blocks the snapshot publish. |
| `max_pack_bytes` | integer | `1073741824` | Maximum recorded page-data budget and POSIX logical prefetch budget. |
| `consume_enabled` | boolean | `true` | Prefetch pages on resume when a manifest is available. Set to `false` to disable prefetch independently of recording. |
| `consume_timeout_secs` | integer | `30` | Deadline for queueing and dispatching further prefetch reads; an in-kernel read may outlive it. |

For POSIX, the resolver hands the normal sandbox start path a `LocalPath`
manifest. After acquiring the actual shared memory ublk device, the executor
reads its logical manifest ranges through a buffered device handle, concurrently
with recovery. This warms the device page cache used by Firecracker, rather
than the separate cache of lower-layer files. Each run uses one reader and a
1 MiB buffer; at most four readers run process-wide. In-flight sharing includes
the manifest digest and live device generation.

Cancellation and the time budget stop dispatch of subsequent reads. An already
executing kernel read cannot be interrupted. Stop and retry wait up to the sandbox
socket timeout for prefetch cleanup; after that it continues in the background,
retaining the device lease until the read finishes. `O_DIRECT`
(`io_engine = 2`) remains explicitly skipped pending validation of that lower-I/O
configuration with device prefetch; this is not a claim that device page cache
is bypassed. The configured I/O engine is never changed. OSS retains its existing
physical-range planner and executor. Prefetch is not a correctness dependency.

## `[snapshot.gc]`

Background garbage collection for retired snapshots and unreferenced shared
layers, enabled by default. Runs only on processes hosting an embedded metadata
server (single-node `server`, direct-PostgreSQL `server`, or standalone
`server metadata serve`); nodes using an `http(s)://` `database.url` leave
collection to `server metadata serve`. PostgreSQL deployments elect one
periodic scheduler per database via a session advisory lock and serialize
individual sweeps with a separate lock.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | boolean | `true` | Enable periodic background garbage collection (manual `server snapshot gc` remains available when `false`). |
| `interval_secs` | integer | `300` | Seconds between background GC sweeps, plus up to 10% jitter capped at 30 s (must be `> 0` when enabled). |
| `batch_limit` | integer | `64` | Maximum retired snapshots / released heads processed per sweep (must be `> 0` when enabled). |

Environment variable overrides:

- `AENV_SNAPSHOT_GC_ENABLED`
- `AENV_SNAPSHOT_GC_INTERVAL_SECS`
- `AENV_SNAPSHOT_GC_BATCH_LIMIT`

## `[backend.posix_fs]`

POSIX filesystem-backed snapshot repository configuration. This section is used when `snapshot.repository_backend = "posix_fs"`.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `snapshot_store` | string | `"$AENV_HOME/snapshot-store"` | Root directory for durable committed snapshot repository state. Relative explicit paths are resolved against the config file directory. |

Environment variable overrides:

- `AENV_SNAPSHOT_STORE`

## `[backend.oss]`

OSS-backed snapshot repository configuration. This section is required when `snapshot.repository_backend = "oss"`.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `endpoint` | string | none | OSS endpoint URL, for example `"https://oss-cn-hangzhou.aliyuncs.com"` |
| `bucket` | string | none | OSS bucket name used for committed snapshot state |
| `prefix` | string | empty | Optional object key prefix under the bucket |
| `credential_process` | string | unset | External command used to fetch OSS credentials. Use a plain executable-plus-args form without shell expansion, pipes, or command substitution so it behaves consistently across AgentENV and overlaybd credential consumers |
| `access_key_id` | string | unset | Static OSS access key ID. Required when `credential_process` is not set |
| `access_key_secret` | string | unset | Static OSS access key secret. Required when `credential_process` is not set |
| `security_token` | string | unset | Optional session token paired with static access key credentials |
| `region` | string | none | Region passed to the S3-compatible object-store client; required for current OSS backend |
| `addressing_style` | string | auto-detect | Bucket addressing style, `"virtual"` or `"path"`. When unset, the backend auto-detects: Alibaba OSS and bucket-in-endpoint hosts use virtual-host style, other endpoints default to path style. Set either value when a provider's required or preferred style differs from the detected default |
| `cache_max_size_gb` | integer | `10` | Maximum size of the node-local OSS artifact cache in GiB |
| `upload_concurrency` | integer | `8` | Parts of one file upload in flight at once, from 1 to 32. More parts in flight upload a file faster until the network or the store limits the total. The server holds about 64 MiB in memory for each part in flight |

Notes:

- `credential_process` and static access key settings are mutually exclusive in practice; when `credential_process` is set, the backend ignores static credential fields.
- `credential_process` should be written as a portable argv-style command line. Avoid `$VAR`, backticks, `$(...)`, pipes, and shell builtins.
- Although the config section is still named `oss`, the runtime path is implemented via a shared S3-compatible client, so `region` must be configured.
- Leave `addressing_style` unset when endpoint-based detection is correct. Set it to `"virtual"` or `"path"` when the provider's required or preferred style differs from the detected default; for example, some Tigris or Cloudflare R2 deployments use virtual-host addressing.
- The setting covers both halves of the data path: the snapshot repository client (metadata and artifact upload/download) and the generated OverlayBD runtime config (`ossConfig.defaultAddressingStyle`), which the runtime uses when reading remote managed snapshot layers during sandbox restore.

For an S3-compatible provider where virtual-host addressing is required or preferred — for example [Tigris](https://www.tigrisdata.com/docs/) — set `addressing_style` explicitly:

```toml
[backend.oss]
endpoint = "https://t3.storage.dev"
bucket = "agentenv-snapshots"
region = "auto"
addressing_style = "virtual"
```

Other path override:

- `AENV_DEPS_PATH`

Setup sysctl tuning is host-level setup. It is skipped before reading `/proc/sys`
when the server detects that it is running inside a container. Set
`AENV_FORCE_SYSCTL_TUNING=1` only for a privileged container with writable
host sysctls; otherwise configure these kernel parameters on the host.

## `[protoc]`

Protobuf compiler metadata for code generation lives in
`config/deps_manifest.toml`, not `config.toml`.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `version` | string | `"33.4"` | protoc release version |
| `url` | string | GitHub release URL | Download URL template with `{version}` and `{platform}` placeholders |

## `[ublk]`

Userspace block device configuration. Rootfs is served through an OverlayBD-backed ublk device managed by `uvm-ublk-daemon`.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `daemon_binary_path` | string | `"$AENV_HOME/ublk/uvm-ublk-daemon"` | Path to the `uvm-ublk-daemon` binary |
| `daemon_socket_path` | string | `"$AENV_RUNTIME/ublk-daemon.sock"` | Unix socket path used by the daemon |
| `daemon_log_path` | string | `"$AENV_HOME/logs/ublk-daemon.log"` | File path for daemon logs; deployments are responsible for rotation and retention |
| `daemon_metrics_listen_addr` | string | `"0.0.0.0:9103"` | HTTP listen address for daemon Prometheus metrics; empty string disables it |
| `recovery_enabled` | bool | `true` | Create devices that survive a daemon restart or crash, using kernel ublk user recovery when supported. While no daemon serves a device, its I/O waits instead of failing |
| `recovery_concurrency` | int | unset | Devices a replacement daemon recovers at the same time. Unset or `0` uses one per CPU |
| `queue_depth` | int | `16` | Maximum concurrent requests per ublk queue (`1..=1024`) |

Environment variable override:

- `AENV_UBLK_DAEMON_BINARY_PATH`
- `AENV_UBLK_DAEMON_METRICS_LISTEN_ADDR`
- `AENV_UBLK_QUEUE_DEPTH`

The daemon's `/metrics` endpoint includes OverlayBD device I/O metrics,
aggregated across devices with `target="overlaybd"` (no device ID label):

- `agentenv_ublk_io_requests_total{target,op,errno}`: completed requests; `errno="none"` on success, otherwise the positive errno number. `op` is `read`, `write`, or `other` (including flush, discard, and invalid requests).
- `agentenv_ublk_io_bytes_total{target,op}`: successfully completed read/write bytes.
- `agentenv_ublk_io_duration_seconds{target,op}`: read/write completion latency, including errors; the largest finite bucket is 30 seconds.
- `agentenv_ublk_io_in_flight{target,op,slow_io}`: pending reads/writes, sampled every 5 seconds; `slow_io="true"` means pending for at least 30 seconds.

The in-flight gauge includes requests still waiting on remote storage. Requests
cancelled during device teardown leave the gauge on the next scan and do not
count as completed requests. Series reset to zero after the last device is
released. These metrics use the existing daemon metrics listener setting above.

## `[ublk.overlaybd]`

OverlayBD configuration for ublk. Legacy `enabled` and `device_type` keys are ignored.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `global_config_path` | string | `"$AENV_HOME/overlaybd/overlaybd-global.json"` | Path to overlaybd global config JSON (see note below). Relative explicit paths are resolved against the config file directory. |
| `read_only` | boolean | `false` | When set to `true`, materializes the rootfs without a writable upper |
| `runtime_upper_mode` | string | `"hybridLogStructured"` | Runtime upper format for newly materialized writable rootfs OverlayBD images. Supported values are `"logStructured"`, `"hybridLogStructured"`, and `"sparse"`. Existing source uppers keep their own mode |
| `allow_shrink` | boolean | `false` | Allows an explicit cold-start `diskSizeMB` smaller than the source rootfs. Explicit sizes use MiB and must be divisible by 1024. Growth is always allowed; snapshot resume never resizes. |
| `resize_timeout_secs` | integer | `120` | Timeout in seconds for the cold-start OverlayBD resize tool. Must be greater than zero. |
| `remote_io_workers` | integer | `4` | Worker threads of the overlaybd runtime's dedicated remote-I/O runtime (OSS and registry downloads), written as `remoteIoWorkers` into generated overlaybd global configs. Must be greater than zero. |
| `download_enable` | boolean | `false` | Enables overlaybd layer-level background download for remote layers |
| `p2p_lookup_timeout_ms` | integer | `300` | Timeout for one foreground Overlaybd descriptor lookup through the localhost P2P HTTP facade. Timeout is treated as a cacheable miss. |
| `p2p_fetch_range_timeout_ms` | integer | `2000` | Timeout for one foreground Overlaybd range fetch through the localhost P2P HTTP facade before falling back to the origin registry. |
| `upper_direct_io` | boolean | `false` | Open writable OverlayBD `upper.data` files with `O_DIRECT` (paired with chunked preallocation on hybrid uppers) to avoid host page-cache writeback stalls and io_uring worker-thread offload. Written as `upperDirectIo` into generated overlaybd global configs. |
| `decompress_workers` | integer | `0` | Shared daemon worker threads for offloading ZFile (LZ4/ZSTD) decompression off ublk queue threads (`0` decodes inline on the queue thread). Written as `decompressWorkers` into generated overlaybd global configs. |

Environment variable overrides:

- `AENV_UBLK_OVERLAYBD_UPPER_DIRECT_IO`
- `AENV_UBLK_OVERLAYBD_DECOMPRESS_WORKERS`

The ublk daemon exposes two counters for registry requests:

- `agentenv_overlaybd_registry_http_responses_total{endpoint, status_code}`
  counts each HTTP response to the registry reader and uploader, with retries
  and auth challenges. `endpoint` is one of: `lookup` (the request that asks
  the registry for the blob URL), `storage` (a range request on the redirected
  URL), `p2p` (a range request through the P2P proxy), `registry` (any other
  request to the registry), `token`, `credential` and `upload`. A lookup that
  the reader answers from its cache makes no request, so it is not counted. A
  request that gets no HTTP response is not counted.
- `agentenv_overlaybd_registry_read_retries_total{operation}` counts each new
  attempt of a read after a failed one. `operation` is `read_range`,
  `read_range_into` or `get_length`.

For the last five minutes, the blob URL lookups that went to the registry by
status code, and the retries:

```promql
sum by (status_code) (increase(agentenv_overlaybd_registry_http_responses_total{endpoint="lookup"}[5m]))
sum(increase(agentenv_overlaybd_registry_read_retries_total[5m]))
```

### `global_config_path` and auto-generated config

The file at the configured default path
`$AENV_HOME/overlaybd/overlaybd-global.json` is **auto-generated** by the server
at startup. The generated JSON incorporates several TOML settings —
`[image.cache].root_dir`, `[image.cache.remote_blocks].max_size_gb`,
`download_enable`, `[backend.oss]` credentials, and Docker registry credentials
detected from `~/.docker/config.json` — into a single overlaybd runtime config
file.

The server regenerates the file at `global_config_path` on every startup, so
these TOML settings always take effect automatically — any manual edits to the
generated file are overwritten on the next startup. To keep customizations,
make them through the TOML settings, not by editing the generated JSON.

## `[memory_snapshot]`

Memory snapshot overlaybd configuration. The server auto-generates the file at
the default path on every startup.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `overlaybd_global_config_path` | string | `"$AENV_HOME/overlaybd/mem-overlaybd-global.json"` | Path to the overlaybd global config used for the memory-snapshot ublk backend. Regenerated at startup (manual edits are overwritten); change only to relocate the generated file. |
| `track_dirty_pages` | bool | `true` | Enable Firecracker KVM dirty-page tracking for memory snapshots. PVM automatically disables it because this combination has not been tested. Memory snapshot packaging always uses the direct OverlayBD path. Set `AGENTENV_MEMORY_SNAPSHOT_TRACK_DIRTY_PAGES=false` to disable it. |
| `capture_concurrency` | integer | `4` | Chunk reads of guest memory in flight while the capture of a Distributed snapshot copies dirty memory into a new layer. Each read runs on a blocking thread, and at most 16 run at once. Pauses, Local snapshots and a capture that seals the upper of a resumed pause write a sparse upper and do not use it. |
| `clear_dirty_pages` | bool | `true` | With dirty-page tracking enabled, clear Firecracker's dirty bits after committing a memory baseline so later snapshots can export only pages changed since the last clear. If Firecracker lacks `PUT /vm/dirty-memory-ranges/clear`, tracking continues without clearing. Set `AGENTENV_MEMORY_SNAPSHOT_CLEAR_DIRTY_PAGES=false` to disable clearing. |
| `clear_dirty_pages_max_overlap_ratio` | float | `0.75` | Overlap threshold in `(0.0, 1.0]` between the current dirty pages and the previous cleared capture; meeting or exceeding it skips one CLEAR before resuming on the next dirty capture. Override with `AGENTENV_MEMORY_SNAPSHOT_CLEAR_DIRTY_PAGES_MAX_OVERLAP_RATIO`. |

## `[memory_snapshot.background_download]`

Background download settings dedicated to remote memory-snapshot OverlayBD layers.
They do not change the general rootfs or attached-drive defaults. All fields are
serialized into the generated memory OverlayBD global config. Each remote layer
is filled block by block into the node-local remote file cache: the cache-owned
background-download scheduler registers one task per remote layer (deduplicated
by blob, shared across sandboxes) and downloads only chunks still missing
from the entry bitmap — each source request fetches `block_size` bytes
(aligned to whole cache blocks) and publishes the chunk's cache blocks as
soon as they land. Submission is never rejected under load — tasks run as
scheduler capacity allows, with at most `maxConcurrentFiles` layer tasks
concurrently per file-cache backend (from the generated overlaybd download
config, default 8)
and at most `concurrency` chunk reads in parallel per layer, subject to the
scheduler's `max_inflight_blocks` cap. Downloads of a
sandbox-bound device start only after envd is ready (plus `delay`), with a 20s
fallback if the ready signal is lost; while foreground remote reads are in
flight, background block reads yield to a small guaranteed floor instead of
competing at full speed. The generated memory
config leaves throttling off (`maxMBps = 0`); image configs that carry a positive
`maxMBps` keep their historical shared rate limit across the block tasks.
A completed cache block becomes visible to foreground reads as soon as it is
committed to the cache bitmap; there is no staging file, no full-file digest
check, and no switch-to-local, so a failed or canceled block simply stays
uncached and is fetched on demand by foreground reads or a later retry. The
cache is a bounded working set: blocks may be evicted under capacity pressure
and are then re-fetched on demand.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enable` | boolean | `true` | Enables background download for remote memory-snapshot layers. |
| `delay` | integer | `0` | Delay in seconds after envd is ready before background download begins (downloads never start before envd readiness; a 20s fallback applies if the ready signal is lost). |
| `delay_extra` | integer | `1` | Exclusive upper bound for random extra delay. The default `1` ensures `delay = 0` adds no jitter. |
| `try_cnt` | integer | `5` | Retry count, with the same semantics as OverlayBD `DownloadConfig.tryCnt`. |
| `block_size` | integer | `16777216` | Background download chunk size in bytes (16 MiB): one source request fetches a chunk of this size, aligned down to whole cache blocks. The cache keeps its own smaller block size for foreground reads, so background downloads keep large-request throughput while foreground keeps fine-grained on-demand reads. Peak scratch per active layer download is `block_size × concurrency`. |
| `concurrency` | integer | `4` | Maximum number of in-flight block remote reads within a single remote layer. `1` keeps the historical serial behavior. Must be greater than zero. |
| `max_inflight_blocks` | integer | `16` | Cap on concurrently downloading chunks enforced by each file-cache backend's download scheduler, shared by every concurrent layer download on that backend; bounds total scratch memory to `max_inflight_blocks` × the download chunk size (`block_size`). The value is fixed when the backend is created from the global config; a per-image `download` override never resizes the scheduler-owned cap (the first mismatch per scheduler is logged as `max_inflight_blocks_override_ignored`). Must be greater than zero. |

## `[template_build]`

Managed Dockerfile builder resources. The first Dockerfile
build on a node prepares a reusable builder template (`aenv-builder-<hash>`), which every team's
builds share. Each build mounts a separate clone of its team's cache volume (`aenv-buildkit-cache`);
teams never share a build cache, and concurrent builds do not queue for cache ownership. The last
successfully published cache updates the team's cache volume, with best-effort reuse of concurrent
branches.
Builder resources do not change the resulting template's CPU or memory.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `max_concurrent_builds` | integer | `4` | Per-node limit for managed builds, including preparation, publication, and cleanup. Must be greater than zero. Excess builder PUT requests return HTTP 429 and leave the build waiting for retry. |
| `builder_image` | string | `"docker.io/moby/buildkit:v0.33.0"` | Image containing the managed BuildKit daemon, client, and OCI runtime. |
| `builder_cpu_count` | integer | `16` | Builder vCPUs, from 1 to 255. |
| `builder_memory_mb` | integer | `32768` | Builder memory in MiB, from 256 to 2147483647. |
| `cache_size_mb` | integer | `65536` | Capacity in MiB for new persistent BuildKit data disks. At least 1024 and at most `volume.max_size_mb`; changing it does not resize existing caches. |

## Benchmark mode

Set `benchmark_mode = true` under `[firecracker]` on a dedicated KVM worker for
repeated CPU measurements. This is a server setting. It does not change the
sandbox API or reserve hardware on the host.

The worker admits one live VM per server process and rejects competing
launches. It skips the Firecracker process pool and forces free page reporting
off, even if `free_page_reporting = true`. Allow for higher resident memory.
Balloon OOM deflation and guest DAMON settings are unchanged.

Use fresh image launches on a drained worker with its own state directory.
The worker rejects pause, snapshot, fork and restore before changing VM
state. Delete disposable guests after each run. Drain the worker and restart
with the flag off to return to normal operation.

### Guest memory warm-up

Use a guest with at least 1536 MiB RAM, 4 KiB pages and an executable
`/tmp`. Before publishing the route, the worker uploads a static helper
and writes one byte per page of a temporary 512 MiB mapping on guest CPU 0.
The helper unmaps the buffer and reports time, peak RSS and minor faults.
Insufficient memory, a missing helper or an invalid receipt fails startup.
This adds cold-start time and can keep more memory resident on the host.

The server image includes the helper. For a native build, place it next to
the server binary. For example, after `make build-server` run

```sh
cc -std=c11 -O2 -static -s src/sandbox/envd/benchmark_pretouch.c -o target/debug/benchmark-pretouch
```

### NUMA affinity

Restrict the server launch mask to one NUMA node. On multi-node systems,
the dedicated launcher binds Firecracker memory to that node with
`set_mempolicy(MPOL_BIND)`. The host must allow the syscall and the memory
node. No other service inherits this policy. A single-node host needs no
policy change. After warm-up, at least 98% of pages in anonymous mappings
in the VMM's `/proc/<pid>/numa_maps` must be local. The check excludes
file-backed mappings, including those with copy-on-write pages. Missing topology,
a failed bind or a failed locality check prevents readiness.

### Timed CPU

Start the server with exactly two logical CPUs in its affinity mask.
They must belong to different physical cores on the same NUMA node.
The lower CPU number hosts Firecracker vCPU 0. Pin the benchmark inside the
guest to CPU 0 as well. For example, with a host mask of `4,12`, run
`taskset -c 0 ./benchmark` inside the guest. The host operator must keep
CPU 4 and its SMT siblings free from unrelated work.

The worker checks the timed thread at launch, readiness and normal stop.
Discard results if the stop log reports a placement failure. These checks
sample placement at specific times and cannot detect every interruption.

### Helper CPU and admission

The higher-numbered CPU runs the server, other vCPUs and VMM helpers. Have
the host operator provide the CPU pair, then start a dedicated worker, for
example with `AENV_FIRECRACKER_BENCHMARK_MODE=true taskset -c 4,12 ./server`.
The launcher must be allowed to adjust the affinity of its own threads.
Before boot, the timed CPU and each of its online SMT siblings must be at
least 98% idle over the same three seconds. Missing counters or a change in
online core membership between samples fail admission. This check cannot
exclude later contention.

During boot the worker can move a KVM memory helper back to the helper CPU
if it inherited vCPU 0's mask. Other unexpected masks fail the launch.
After readiness, placement checks only report drift. This mode does not
change other processes, cgroups or interrupt routing.

# Kubernetes (Multi-Node)

Deploy AgentENV across a Kubernetes cluster with a gateway, scheduler, and runtime nodes on every worker.

## Architecture

| Workload | Kind | Description |
|----------|------|-------------|
| `agentenv-gateway` | Deployment + ClusterIP Service | HTTP reverse proxy for client traffic |
| `agentenv-scheduler` | Deployment (single replica) + ClusterIP Service | gRPC node selection and sandbox binding |
| `agentenv-node` | DaemonSet (privileged) | One runtime Pod per Kubernetes node |
| `agentenv-nodes` | Headless Service | Used by the scheduler for EndpointSlice discovery |

### Why a DaemonSet for Runtime Nodes

- Each Pod needs host-local access to `/dev/kvm`
- Sandbox networking uses host iptables and network namespaces
- Runtime state is persisted per-host; runtime dependencies are pre-baked into the container image

## Prerequisites

- Kubernetes worker nodes with **Linux kernel 6.8+**
- `/dev/kvm` access on every runtime worker
- Runtime Pods run privileged
- Docker
- `build-essential` (`sudo apt install -y build-essential`)
- `kubectl` with Kustomize support
- shared storage across runtime nodes and metadata replicas, using either
  POSIXFS or OSS. For the default POSIX path, mount the same shared
  filesystem at `/var/lib/aenv/env/snapshot-store` on each host. A
  Kubernetes `hostPath` alone does not share data across hosts.
- shared PostgreSQL metadata for multi-node overlays (external PostgreSQL for `default` / `ha`, or the optional in-cluster `postgres` / `metadata` overlays; see [Snapshot Metadata & Multi-Node Storage](./snapshot-metadata.md))

The provided manifests use standard KVM. To prepare a separate PVM node pool
when standard KVM is unavailable, see [PVM Deployment](./pvm.md).

## Clone the Repository
```bash
git clone https://github.com/kvcache-ai/AgentENV.git
cd AgentENV
```

## Build Container Images

```bash
make k8s-build
```

This builds three images: `agentenv-runtime:latest`, `agentenv-gateway:latest`, and `agentenv-scheduler:latest`.

## Configure the Access-Token Seed (Optional)

See [Sandbox Access-Token Seed](../concepts/authentication/access-token-seed.md)
for the shared sandbox access-token seed configuration.

## Deploy

```bash
# Run on each worker node before deploying
sudo bash scripts/docker-setup.sh

# Render manifests (preview)
make k8s-render

# Apply to cluster (default and ha overlays require a shared external PostgreSQL URL on first apply)
AENV_DATABASE_URL="postgresql://agentenv:secret@db.example.internal:5432/agentenv" \
  make k8s-apply
```

For clusters without an external PostgreSQL database, deploy the optional
in-cluster PostgreSQL overlay (`K8S_OVERLAY=postgres`) or standalone metadata
service overlay (`K8S_OVERLAY=metadata`):

```bash
K8S_OVERLAY=postgres bash deploy/k8s/run.sh apply
# or:
K8S_OVERLAY=metadata bash deploy/k8s/run.sh apply
```

See [Snapshot Metadata & Multi-Node Storage](./snapshot-metadata.md) for
overlay details, secret reuse behavior, schema migrations, and upgrading
pre-0.3.0 repositories.

Snapshot GC runs by default. The deployment helper forwards any explicit
`AENV_SNAPSHOT_GC_ENABLED`, `AENV_SNAPSHOT_GC_INTERVAL_SECS` and
`AENV_SNAPSHOT_GC_BATCH_LIMIT` values to the runtime and metadata containers.

`make k8s-apply` generates a 256-bit API key on the first deployment and stores
it in `Secret/agentenv-auth`. Later applies reuse it. Read the key locally when
configuring clients:

```bash
kubectl -n agentenv-system get secret agentenv-auth \
  -o go-template='{{index .data "AENV_API_KEY" | base64decode}}{{"\n"}}'
```

Set `AENV_API_KEY` when applying to supply your own value. A standalone
`make k8s-render` uses an invalid `REDACTED` placeholder so preview output never
contains a deployable API key. The optional runtime seed keeps its existing
`agentenv-runtime-secrets` contract described in
[Sandbox Access-Token Seed](../concepts/authentication/access-token-seed.md).

To enable host-based sandbox data-plane URLs, set the shared sandbox proxy
domain variable when rendering or applying manifests:

```bash
SANDBOX_PROXY_DOMAINS=sandbox.example.com make k8s-apply
```

The helper writes this value into the generated ConfigMap and applies it to
both the gateway routing allowlist and runtime nodes' sandbox response metadata.
The domain must resolve to the gateway Ingress or LoadBalancer, usually through
wildcard DNS for `*.sandbox.example.com`.

The default overlay is `deploy/k8s/overlays/default`, targeting the `agentenv-system` namespace. The gateway is exposed as ClusterIP by default. Add your own Ingress or LoadBalancer for external access.

The make targets build a temporary Kustomize context so runtime Pods mount the repository's `config/default.toml` rather than a separate checked-in copy.

Runtime Pods keep the `workspace` volume, mounting the host's `/var/lib/aenv`
at `/workspace`, with `AENV_HOME_PATH=/workspace/env`. The runtime image bakes
dependencies into `/opt/aenv/deps`, selected through `AENV_DEPS_PATH`, so the
persistent workspace mount cannot hide them.
The host state directory and container state paths are unchanged. Existing
deployments reuse their workspace data without manual migration. Rebuild the
runtime image with the updated Dockerfile before deploying these manifests so
the pre-baked dependencies are available at `/opt/aenv/deps`. Existing host
dependency caches under `/var/lib/aenv/env/deps` remain on disk; the default
deployment uses the image's dependency tree. `local-dev` continues to use the
repository's `env/deps` through its `/workspace/env` mount.

For private sandbox images, create the optional registry credential Secret:

```bash
kubectl -n agentenv-system create secret generic agentenv-registry-auth \
  --from-file=config.json=/path/to/docker/config.json
```

Runtime Pods mount it read-only under `DOCKER_CONFIG=/etc/agentenv/docker`.
The Secret uses a `config.json` key. A Kubernetes image-pull Secret with a
`.dockerconfigjson` key needs that key remapped to `config.json` in the volume.
Configure workload `imagePullSecrets` separately when the AgentENV images
themselves are hosted in a private registry.

The runtime DaemonSet injects scheduler-report wiring for each node Pod:

- `AENV_UBLK_DAEMON_BINARY_PATH=/usr/local/bin/uvm-ublk-daemon` so the Pod uses the `uvm-ublk-daemon` binary included in the runtime image
- `AENV_NODE_ID` from Pod metadata name (`metadata.name`)
- `AENV_OBSERVABILITY_SCHEDULER_REPORT_ENABLED=true`
- `AENV_OBSERVABILITY_SCHEDULER_ENDPOINT=http://agentenv-scheduler:9090`
- `AENV_SANDBOX_PROXY_DOMAINS` from the shared sandbox proxy ConfigMap

The P2P listen address must be reachable Pod-to-Pod; use a concrete container port or a Pod-reachable address if your cluster policy does not allow dialing ephemeral ports.

## Operations

```bash
# Rollout restart all workloads
make k8s-redeploy

# Delete all resources
make k8s-delete
```

## Local Development (k3s)

A dedicated `local-dev` overlay mounts the repository's `env/` directory directly into the DaemonSet at `/workspace/env`, avoiding runtime asset copies:

The apply helper provisions the same generated API key used by the default
overlay. The local development overlay retains its fixed test-only runtime seed;
do not reuse that seed outside local development.

```bash
make k8s-build
make k8s-load-dev       # Import images into k3s/containerd
make k8s-render-dev     # Preview manifests
make k8s-apply-dev      # Apply to cluster
make k8s-refresh-dev    # Build + load + rollout restart (all-in-one)
```

## Configuration

The Scheduler and Gateway use `deploy/k8s/base/config/scheduler.json` and
`deploy/k8s/base/config/gateway.json`, respectively, mounted through ConfigMaps.
See [Gateway and Scheduler Configuration](../configuration/control-plane-config.md) for JSON
fields, discovery settings, environment overrides, and HTTPS options.

After editing these files, apply the manifests with `make k8s-apply` (or
`make k8s-apply-dev` for the local development overlay), then restart the affected
Deployments so the processes load the updated configuration. For the default
namespace:

```bash
kubectl -n agentenv-system rollout restart deployment/agentenv-scheduler deployment/agentenv-gateway
```

## Service Discovery

The scheduler watches EndpointSlices for the headless `agentenv-nodes` Service and watches Pods for optional label-based discovery policy. It schedules only serving, non-terminating DaemonSet Pods. Pods matching `scheduler.discovery.kubernetes.no_schedule_pod_selector` stay discoverable as lingering/no-schedule nodes, while Pods matching `scheduler.discovery.kubernetes.ignore_pod_selector` are excluded. Both IPv4 and IPv6 endpoint addresses are supported.

> By default, sandbox bindings remain in-memory, so the scheduler should run as a single replica. Bindings are lost on restart.

The single-replica Scheduler uses `Recreate` updates to prevent two independent
schedulers from serving during a rollout. Updates briefly interrupt Scheduler
requests. The `ha` overlay retains its own rolling update strategy for
leader-elected replicas.

To preserve bindings in Redis, create `Secret/agentenv-scheduler-redis`
with a `redis_addr` key containing a Redis address or URL. The reference is
optional; without it, the Scheduler uses its configured binding store.
The `ha` overlay also accepts this Secret.

Gateway and Scheduler expose named `metrics` container ports at 9102 and 9101,
respectively. If you change their metrics listen addresses, update those ports
as well so Pod discovery continues to find the correct endpoint.

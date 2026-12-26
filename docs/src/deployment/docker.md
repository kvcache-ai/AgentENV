# Docker (Single Node)

Run a single AgentENV node in a Docker container. This avoids installing the Rust toolchain on the host but still requires `/dev/kvm`.

## Prerequisites

- Linux kernel 6.8+
- `/dev/kvm` access for Firecracker microVM execution
- Local, rootful Docker Engine with seccomp enabled, systemd-udevd and devtmpfs
- Git, curl, Python 3.9+ and (on AppArmor hosts) `apparmor_parser`

Use a dedicated, trusted host. The node still runs as root with
`CAP_SYS_ADMIN` and `CAP_NET_ADMIN`. It can manage ublk devices on that host,
including those of other nodes. Do not co-locate unrelated ublk workloads.
Rootless Docker, remote daemons and user namespace remapping are unsupported.

If the server does not support standard KVM, follow
[PVM Deployment](./pvm.md) for the required host setup and PVM image.

## Host setup

Run once on the Docker host and repeat after updating the policy files:

```bash
git clone --depth 1 https://github.com/kvcache-ai/AgentENV.git
cd AgentENV
sudo bash scripts/docker-setup.sh
sudo bash scripts/docker-node-setup.sh
```

The second script installs a udev rule and a tmpfiles entry for
`/dev/aenv-ublk`, records available network modules in
`/etc/modules-load.d/aenv-docker.conf`, and loads the `aenv-node` profile on
AppArmor hosts. It verifies a pinned Moby seccomp profile from GitHub and
adds the three io_uring calls required by storage. Keep
`/etc/agentenv/docker/seccomp.json` available to the local Docker client.

## Build

Use a server with [the TAP ownership fix](https://github.com/kvcache-ai/AgentENV/pull/638).
Older images can pass the health check but fail to attach tap0 on cold start.
Build from this checkout when unsure:

```bash
docker build --build-arg AENV_GIT_COMMIT="$(git rev-parse --short HEAD)" \
  -f deploy/docker/Dockerfile.agentenv -t aenv:latest .
```

To use a compatible published image instead, run
`docker pull ghcr.io/kvcache-ai/aenv-server:latest` and substitute that image for
`aenv:latest` in the run command.

The Docker context excludes `.git`, so pass the source commit at build time
for `GET /nodes` to report it. Without that argument the image reports
`unknown`; setting the variable at runtime does not change the binary.
`make deploy-build`, `make deploy-up`, and `make k8s-build` supply the commit
automatically from a Git checkout.

To use a regional apt mirror for both build and runtime stages, pass a base URL
that contains `debian`, `debian-security`, and `ubuntu` mirror paths:

```bash
docker build \
  --build-arg AENV_GIT_COMMIT="$(git rev-parse --short HEAD)" \
  --build-arg APT_MIRROR_BASE=https://mirrors.example.com \
  -f deploy/docker/Dockerfile.agentenv \
  -t aenv:latest .
```

Source builds use Cargo's `release` profile by default. Pass
`--build-arg CARGO_PROFILE=dist` to build the binaries the same way as
published images (fat LTO, stripped); this takes noticeably longer.

## Run

```bash
bash scripts/docker-run.sh --rm -it \
  --name aenv-server \
  -p 8000:8000 \
  aenv:latest
```

Run the helper from the same checkout. It accepts Docker options before
the image name. Keep the checkout available for container restarts.
Recreate existing containers to apply the policy. Stop and remove the old
container only after preserving its state and credentials.

The node keeps Docker's private `/dev`. Docker maps KVM, TUN and ublk-control.
udev hard-links new ublk character and block devices into a read-only bind
mount. The block rule uses major 259 (shared with other disks), so the
filtered directory and dropping `CAP_MKNOD` are both important. The device
rules do not isolate one node's ublk devices from another's. Recreate the
containers if the ublk character major or device limit changes.

The entrypoint makes `/proc/sys/net` writable for network namespace setup
while keeping the rest of `/proc/sys` read-only. Use Docker's private network
namespace and the default `/run/aenv` runtime path. The AppArmor profile
restricts namespace mounts to `/run/aenv/netns/`.

The runtime image pre-bakes assets into `/opt/aenv/deps`, selected by `AENV_DEPS_PATH`; startup downloads any missing dependencies. The server is accessible at `http://127.0.0.1:8000` once ready.

On normal startup, the server generates the API key inside the container at
`/workspace/env/secrets/api-key`. Read it while the container is running with:

```bash
docker exec aenv-server cat /workspace/env/secrets/api-key
```

Removing the container also removes this generated key. Supply an explicit
`AENV_API_KEY` or a secret at `/run/secrets/api-key` when the key must remain
stable across container replacements.

## Verify

```bash
curl -f http://127.0.0.1:8000/health
bash scripts/tests/test-docker-node.sh aenv-server
```

# Docker (Single Node)

Run a single AgentENV node in a Docker container. This avoids installing the Rust toolchain on the host but still requires `/dev/kvm`.

## Prerequisites

- Linux kernel 6.8+ with `ublk_drv`, or any kernel with the `nbd` module
  (older kernels) using the [NBD backend](../configuration/reference.md#ublk)
- `/dev/kvm` access for Firecracker microVM execution
- Docker

If the server does not support standard KVM, follow
[PVM Deployment](./pvm.md) for the required host setup and PVM image.

## Build

**Option A — Pre-built Image**

```bash
docker pull ghcr.io/kvcache-ai/aenv-server:latest

curl -fsSL https://raw.githubusercontent.com/kvcache-ai/AgentENV/main/scripts/docker-setup.sh | sudo bash
```

**Option B — Build from Source**

```bash
git clone https://github.com/kvcache-ai/AgentENV.git
cd AgentENV
sudo bash scripts/docker-setup.sh
docker build --build-arg AENV_GIT_COMMIT="$(git rev-parse --short HEAD)" \
  -f deploy/docker/Dockerfile.agentenv -t aenv:latest .
```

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
docker run --rm -it \
  --name aenv-server \
  --device /dev/kvm --privileged -v /dev:/dev \
  -p 8000:8000 \
  ghcr.io/kvcache-ai/aenv-server:latest   # or aenv:latest if built from source
```

The `--privileged` flag is required for Firecracker's network namespace operations (veth pairs, iptables). The runtime image pre-bakes assets into `/opt/aenv/deps`, selected by `AENV_DEPS_PATH`; startup downloads any missing dependencies. If the container cannot see the host's `/sys/module/ublk_drv` and `docker-setup.sh` reports the `nbd` block device backend, add `-e AENV_UBLK_DEVICE_BACKEND=nbd` to the `docker run` command. The server is accessible at `http://127.0.0.1:8000` once ready.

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
curl http://127.0.0.1:8000/health
```

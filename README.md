<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/heading-logo-dark.svg" />
    <img src="assets/heading-logo.svg" alt="AgentENV" />
  </picture>
  <p><strong>Running agent environments at scale</strong></p>
  <p>
    <a href="https://github.com/kvcache-ai/AgentENV/actions/workflows/coverage.yml">
      <img src="https://github.com/kvcache-ai/AgentENV/actions/workflows/coverage.yml/badge.svg?branch=main&event=push" alt="Coverage workflow status">
    </a>
    <a href="https://github.com/kvcache-ai/AgentENV/blob/coverage-data/coverage/coverage.json">
      <img src="https://github.com/kvcache-ai/AgentENV/blob/coverage-data/coverage/badge.svg?raw=1" alt="Latest coverage report">
    </a>
    <a href="https://arxiv.org/abs/2612.35218">
      <img src="https://img.shields.io/badge/arXiv-2612.35218-b31b1b.svg" alt="arXiv: 2612.35218">
    </a>
  </p>
  <p>
    📖 Full documentation:
    <a href="https://kvcache-ai.github.io/AgentENV/latest/">Stable</a> |
    <a href="https://kvcache-ai.github.io/AgentENV/dev/">Dev</a>
  </p>
</div>

AgentENV (AENV) is a platform for running agent environments at scale, powering agentic RL training for **Kimi K3**.

---

## 🚀 Why AgentENV

- **Scale across diverse environments**: AENV runs massive numbers of Firecracker environments across machines, loading diverse OCI-compatible images on demand via [overlaybd](https://containerd.github.io/overlaybd/#/) and scaling to [1.5 million images in production](https://github.com/MoonshotAI/Kimi-K3/blob/main/k3_tech_report.pdf). Local disk acts as a bounded cache, retaining hot data and evicting cold, so the aggregate image and snapshot footprint can exceed local disk capacity by several orders of magnitude while startup stays fast cluster-wide, without pre-warming every host.
- **Make idle environments inexpensive**: Snapshot-backed environments boot or resume in under 50 ms and pause in under 100 ms. Idle environments can quickly release CPU and memory, then return when new work arrives.
- **Native snapshot and fork support**: AENV snapshots memory and filesystem changes incrementally, completing in under 100 ms even under heavy disk modification. A running environment can fork into multiple independent sandboxes for parallel agent workflows. Snapshots persist to S3-compatible object storage or a shared distributed filesystem to prevent data loss.
- **Preserve performance and density over time**: AENV delivers high-performance I/O via ublk while sharing the host page cache across storage and memory-snapshot data. Memory ballooning returns reclaimable guest memory to the host, achieving a 9.6x memory overcommit ratio in production as environments run longer and diverge.

---

## 📋 Prerequisites

- **Linux kernel 6.8+** 
- `/dev/kvm` access for Firecracker microVM execution

If your server does not support standard KVM, see the [PVM deployment guide](https://kvcache-ai.github.io/AgentENV/dev/deployment/pvm.html) before installing.

---

## ⚡ Quick Start (Single Node)

> [!WARNING]
> AgentENV authenticates API requests but does not encrypt traffic. Do not send
> the API key over an untrusted plaintext network. Run AgentENV on a trusted
> network or terminate HTTPS at a reverse proxy or load balancer.

**1. Install and start the server**

*Option A — install script*

Install both the server and the `aenv` CLI, then start the server as a systemd service:

```bash
curl -fsSL https://raw.githubusercontent.com/kvcache-ai/AgentENV/main/scripts/install.sh | sudo bash
sudo systemctl start aenv
```

*Option B — Docker*

Set up the server:

```bash
curl -fsSL https://raw.githubusercontent.com/kvcache-ai/AgentENV/main/scripts/docker-setup.sh | sudo bash
docker pull ghcr.io/kvcache-ai/aenv-server:latest
docker run -d --name aenv-server --privileged -v /dev:/dev -p 8000:8000 ghcr.io/kvcache-ai/aenv-server:latest
```

The server is accessible at `http://127.0.0.1:8000` by default.

**2. Install the aenv CLI** *(skip if you used Option A in step 1)*

Install separately if you used the Docker method above, or if you are running
the CLI on a different machine from the server. Supports Linux and macOS on
x86_64 and arm64:

```bash
curl -fsSL https://raw.githubusercontent.com/kvcache-ai/AgentENV/main/scripts/install-cli.sh | bash
```

**3. Authenticate**

The server generates an API key on its first startup. Retrieve it for the
installation method used in step 1:

```bash
# Native install
sudo cat /var/lib/aenv/secrets/api-key

# Docker
docker exec aenv-server cat /workspace/env/secrets/api-key
```

Then run `aenv auth` and paste that key:

```bash
aenv auth
# AENV server URL [http://localhost:8000]: http://127.0.0.1:8000
# API key: <paste the generated key>
```

**4. Pull a template and run a sandbox**

```bash
aenv pull ubuntu:22.04 --name ubuntu
aenv start ubuntu            # starts a sandbox and attaches an interactive shell
```

---

## 🗂 Deployment

For Docker Compose / Kubernetes cluster deployment and build-from-source instructions,
see 📖 [Deployment](https://kvcache-ai.github.io/AgentENV/latest/deployment/manual-compile.html).

---

## 🔌 E2B compatibility

AgentENV exposes an E2B-compatible HTTP API. Point `E2B_API_URL` at your
server and use the standard E2B Python / TypeScript SDK without any code
changes. See 📖 [E2B integration](https://kvcache-ai.github.io/AgentENV/latest/integration/e2b.html)
for setup details.

---

## 🛠 aenv CLI reference

```bash
# Templates
aenv pull docker.io/library/ubuntu:latest --name ubuntu    # FROM <image> → template
aenv template list                      # alias: aenv template ls

# Images
aenv pull --image python:3.12           # pull into the shared repository as aenv/docker.io/library/python:3.12
aenv pull --image node:22               # ... and as aenv/docker.io/library/node:22

# Sandboxes
aenv start ubuntu                       # start + attach interactive shell
aenv start ubuntu --detach              # start, print sandbox ID, don't attach
aenv start --cold ubuntu:24.04 --backend qemu
aenv start --cold registry.example.com/vms/windows:2022 --backend qemu  # required for Windows
aenv start ubuntu --image-mount-ro /mnt/python=aenv/docker.io/library/python:3.12 \
  --image-mount /mnt/node=aenv/docker.io/library/node:22   # + ro / rw image drives from the pulled images
aenv compose up -f compose.yaml         # build + start a Compose project, print sandbox ID
aenv cn <sandbox-id>                    # reattach a shell
aenv exec <sandbox-id> ls -la /         # one-shot command
aenv ls

aenv pause   <sandbox-id>
aenv resume  <sandbox-id>
aenv snapshot create <sandbox-id>
aenv start <snapshot-id>                # warm starts and forks inherit the original backend
aenv timeout <sandbox-id> 600           # extend TTL to 600 s from now
aenv delete  <sandbox-id>               # alias: aenv rm
```

`aenv start` accepts a template or snapshot ID or alias. With `--cold`, pass an OCI image.
For Windows, use a [bootable system disk](docs/src/concepts/sandboxes/starting.md#boot-a-disk-image-on-qemu).

`aenv list` prints a table on a TTY and JSON when piped. Override with `--output table|json`.

---

## 🔄 Upgrading from v0.2.x

`v0.3.0` moves catalog metadata to SQL and requires a one-time offline migration before upgrading existing `v0.2.x` deployments — see 📖 [Snapshot Metadata & Upgrade Guide](docs/src/deployment/snapshot-metadata.md#schema-migrations-vs-legacy-repository-import). Default installs and `:latest` image tags stay on the latest stable release; pass `AENV_VERSION=<tag>` or pull `:<tag>` to install a prerelease.

---

## 🤝 Contributing

Bug reports, feature proposals, documentation fixes, and pull requests are welcome. Please read [CONTRIBUTING.md](CONTRIBUTING.md) before opening an issue or submitting a change.

Follow [SECURITY.md](SECURITY.md) to report security vulnerabilities privately; do not disclose them in a public issue.

---

## 📚 Citation

If you use AgentENV in your research, please consider citing our paper.

```bibtex
@misc{lin2026agentenv,
  title={{AgentENV}: Scaling Execution Environments for {AI} Agents},
  author={Sixing Lin and Jinqi Hua and Zhengyan Guo and Jialiang Huang and Linzhi Zheng and Yongwei Wu and Yingdi Shan and Mingxing Zhang},
  year={2026},
  eprint={2612.35218},
  archivePrefix={arXiv},
  primaryClass={cs.DC},
  url={https://arxiv.org/abs/2612.35218},
}
```

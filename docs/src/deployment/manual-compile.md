# Manual Compile (Single Node)

Run AgentENV directly from source on a single Linux host, useful for development and testing.

If you want to skip building from source, see [Quick Start](../getting-started/quickstart.md).

## Prerequisites

- Linux kernel 6.8+
- `/dev/kvm` access for Firecracker microVM execution
- Rust toolchain (stable) — install via [rustup](https://rustup.rs)
- `sudo` access

If the server does not support standard KVM, follow
[PVM Deployment](./pvm.md) instead of this guide.

## Clone the Repository

```bash
git clone https://github.com/kvcache-ai/AgentENV.git
cd AgentENV
```

## Build

```bash
# Debug build
make

# Release build (recommended for production)
make release
```

## Prepare the Host

`make start-server` does not install packages or set up host access. On a host
that has never run AgentENV, it stops with an error such as
`/dev/kvm is not accessible for read/write`. Run these steps once, from the
repository root, after `make`. They follow the setup part of
`scripts/install.sh`.

The commands pass `AENV_HOME_PATH` through `sudo`, so the setup steps and the
server use the same data directory (`/var/lib/aenv` unless you set it).

1. Raise the ublk device limit before the `ublk_drv` module is loaded:

   ```bash
   printf 'options ublk_drv ublks_max=4096\n' | sudo tee /etc/modprobe.d/aenv-ublk.conf
   ```

   If `ublk_drv` is already loaded, reload it (or reboot) for the option to
   take effect.

2. Install the runtime packages and download the runtime assets:

   ```bash
   sudo AENV_HOME_PATH="${AENV_HOME_PATH:-/var/lib/aenv}" ./target/debug/server --setup-only
   ```

   On a host without `/etc/overlaybd/overlaybd.json`, this step can exit with
   `CLI::ValidationError` while it converts the tools image. The bundled
   `overlaybd-apply` aborts when that file is missing. The packages and assets
   are in place by then, so continue with step 3. The server converts the tools
   image when the first sandbox starts.

3. Give your user access to KVM and ublk, and install the host networking and
   the overlaybd system config:

   ```bash
   sudo AENV_HOME_PATH="${AENV_HOME_PATH:-/var/lib/aenv}" ./target/debug/server --setup-host --runtime-user "$(id -un)" --runtime-group "$(id -gn)"
   ```

   This adds your user to the `kvm` group. `make start-server` picks up the new
   group by itself, so you do not need to log in again.

4. The setup steps ran as root, so give the data directory back to your user:

   ```bash
   sudo chown -R "$(id -un):$(id -gn)" "${AENV_HOME_PATH:-/var/lib/aenv}"
   ```

   Without this, the server stops with
   `write overlaybd global config ... Permission denied`.

Use `./target/release/server` instead if you built with `make release`.

## Start the Server

Start the server. On first normal startup it generates an API key under
`$AENV_HOME/secrets/api-key` and reuses it on later starts:

```bash
# Debug build
API_ADDR=0.0.0.0:8000 make start-server

# Release build
API_ADDR=0.0.0.0:8000 make start-server-release
```

The server auto-downloads runtime assets (Firecracker binary, kernel, rootfs) on first start. Once ready, it listens at `http://127.0.0.1:8000`. Read the generated key before making authenticated requests:

```bash
export AENV_API_KEY="$(cat "${AENV_HOME_PATH:-/var/lib/aenv}/secrets/api-key")"
```

## Verify

```bash
curl http://127.0.0.1:8000/health
curl -H "X-API-Key: ${AENV_API_KEY}" http://127.0.0.1:8000/sandboxes
```

HTTP does not protect the key in transit. Use a trusted network, VPN, or
TLS-terminating reverse proxy for remote clients.

## Configuration

The server reads `config/default.toml` by default. Override with:

```bash
AENV_CONFIG_PATH=/path/to/config.toml make start-server
```

See [Runtime Node Configuration](../configuration/reference.md) for all settings.

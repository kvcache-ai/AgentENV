#!/usr/bin/env bash
# Host setup for running AgentENV in Docker.
# Loads the block device kernel module, persists it across reboots, and tunes
# the host kernel parameters that AgentENV skips writing when it detects a
# container environment.
#
# The block device backend comes from AENV_UBLK_DEVICE_BACKEND (auto, ublk, or
# nbd; default auto). auto loads ublk_drv (installing linux-modules-extra if
# missing) and falls back to nbd when the kernel has no ublk support.
#
# Usage:
#   curl -fsSL https://raw.githubusercontent.com/kvcache-ai/AgentENV/main/scripts/docker-setup.sh | sudo bash
#   # or, from a cloned repository:
#   sudo bash scripts/docker-setup.sh
#   # force a backend:
#   sudo AENV_UBLK_DEVICE_BACKEND=nbd bash scripts/docker-setup.sh

set -euo pipefail

if [[ $EUID -ne 0 ]]; then
    echo "error: this script requires root (run with sudo)" >&2
    exit 1
fi

DEVICE_BACKEND="${AENV_UBLK_DEVICE_BACKEND:-auto}"
case "$DEVICE_BACKEND" in
    auto|ublk|nbd) ;;
    *)
        echo "error: unsupported AENV_UBLK_DEVICE_BACKEND=${DEVICE_BACKEND@Q}; expected auto, ublk, or nbd" >&2
        exit 1
        ;;
esac

# ---------------------------------------------------------------------------
# 1. Block device kernel module (ublk_drv or nbd)
# ---------------------------------------------------------------------------
# Each attached image takes one device node; the kernel defaults are too small.
UBLK_OPTIONS="ublks_max=4096"
NBD_OPTIONS="nbds_max=4096"
load_error=""

# Load module $1 with options $2, keeping the error in $load_error. A
# successful modprobe is not enough: an install rule can skip the load.
modprobe_module() {
    # shellcheck disable=SC2086 # options are a word list
    load_error="$(modprobe "$1" $2 2>&1)" || return 1
    [[ -d "/sys/module/$1" ]] && return 0
    load_error="modprobe succeeded but $1 is not loaded"
    return 1
}

# Load module $1 with options $2, installing the extra modules package when
# the module is missing (it ships ublk_drv, and nbd on some kernel flavors).
load_module() {
    if [[ -d "/sys/module/$1" ]]; then
        echo "  $1 is already loaded; leaving active devices untouched"
        return 0
    fi
    modprobe_module "$1" "$2" && return 0
    if modinfo "$1" &>/dev/null || ! command -v apt-get &>/dev/null; then
        return 1
    fi
    echo "  $1 not found; installing linux-modules-extra-$(uname -r) ..."
    apt-get install -y "linux-modules-extra-$(uname -r)" && modprobe_module "$1" "$2"
}

# Persist backend $1 (module $2, options $3) and drop the other backend $4.
# The new files are written before the old ones are removed, so a failure
# leaves one backend scheduled to load at boot.
persist_backend() {
    install -d -m 0755 /etc/modprobe.d /etc/modules-load.d
    printf 'options %s %s\n' "$2" "$3" > "/etc/modprobe.d/aenv-$1.conf"
    printf '%s\n' "$2" > "/etc/modules-load.d/aenv-$1.conf"
    rm -f "/etc/modules-load.d/aenv-$4.conf" "/etc/modprobe.d/aenv-$4.conf"
    echo "  $2 loaded and persisted in /etc/modules-load.d/aenv-$1.conf"
}

if [[ "$DEVICE_BACKEND" != "nbd" ]]; then
    echo "Loading ublk_drv kernel module ..."
    if load_module ublk_drv "$UBLK_OPTIONS"; then
        DEVICE_BACKEND=ublk
        persist_backend ublk ublk_drv "$UBLK_OPTIONS" nbd
    elif [[ "$DEVICE_BACKEND" == "ublk" ]]; then
        echo "error: failed to load ublk_drv${load_error:+: $load_error}" >&2
        echo "  try upgrading the kernel to 6.8+, or use AENV_UBLK_DEVICE_BACKEND=nbd" >&2
        exit 1
    else
        echo "  ublk_drv is unavailable${load_error:+ ($load_error)}; falling back to nbd"
        DEVICE_BACKEND=nbd
    fi
fi

if [[ "$DEVICE_BACKEND" == "nbd" ]]; then
    echo "Loading nbd kernel module ..."
    if ! load_module nbd "$NBD_OPTIONS"; then
        echo "error: failed to load nbd${load_error:+: $load_error}" >&2
        echo "  the kernel must provide CONFIG_BLK_DEV_NBD" >&2
        exit 1
    fi
    active_max=$(cat /sys/module/nbd/parameters/nbds_max 2>/dev/null || echo 4096)
    if (( active_max < 4096 )); then
        echo "  warning: nbd is already loaded with nbds_max=${active_max}; reload it" \
             "(rmmod nbd && modprobe nbd) or reboot to raise the limit" >&2
    fi
    persist_backend nbd nbd "$NBD_OPTIONS" ublk
fi

# ---------------------------------------------------------------------------
# 2. Host kernel parameters
# ---------------------------------------------------------------------------
echo "Tuning host kernel parameters ..."

SYSCTL_CONF=/etc/sysctl.d/99-aenv.conf

tee "$SYSCTL_CONF" > /dev/null <<'EOF'
# AgentENV host kernel parameters — managed by scripts/docker-setup.sh
net.ipv4.neigh.default.gc_thresh1 = 4096
net.ipv4.neigh.default.gc_thresh2 = 8192
net.ipv4.neigh.default.gc_thresh3 = 16384
net.netfilter.nf_conntrack_max = 1048576
kernel.pid_max = 4194304
fs.inotify.max_user_instances = 8192
EOF

apply_sysctl() {
    local key="$1" value="$2"
    if ! sysctl -w "${key}=${value}" 2>/dev/null; then
        echo "  warning: could not set ${key} (skipped)"
    fi
}

# nf_conntrack_max requires the module to be loaded first
modprobe nf_conntrack 2>/dev/null || true

apply_sysctl net.ipv4.neigh.default.gc_thresh1 4096
apply_sysctl net.ipv4.neigh.default.gc_thresh2 8192
apply_sysctl net.ipv4.neigh.default.gc_thresh3 16384
apply_sysctl net.netfilter.nf_conntrack_max 1048576
apply_sysctl kernel.pid_max 4194304
apply_sysctl fs.inotify.max_user_instances 8192

echo "  kernel parameters written to $SYSCTL_CONF and applied"
echo ""
echo "Host setup complete. Block device backend: ${DEVICE_BACKEND}"
if [[ "$DEVICE_BACKEND" == "nbd" ]]; then
    echo ""
    echo "Pass the backend to AgentENV containers:"
    echo "  docker run -e AENV_UBLK_DEVICE_BACKEND=nbd ..."
    echo "  AENV_UBLK_DEVICE_BACKEND=nbd make deploy-up"
fi

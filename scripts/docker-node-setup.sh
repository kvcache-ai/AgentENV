#!/usr/bin/env bash
# Run after docker-setup.sh or CI host provisioning, on the Docker Engine host.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../deploy/docker"

if [[ $EUID != 0 || ! -c /dev/ublk-control ]]; then
    echo 'Run scripts/docker-setup.sh first, then run this script as root.' >&2
    exit 1
fi

# The node cannot load kernel modules. Some hosts do not auto-load these
# when packet filtering or TAP devices are first used in a network namespace.
for module in tun xt_conntrack xt_state xt_nat xt_MASQUERADE ipt_REJECT nft_ct nft_reject_ipv4; do
    if modprobe "$module" 2>/dev/null; then
        echo "$module"
    fi
done > /etc/modules-load.d/aenv-docker.conf
udevadm settle
if [[ ! -c /dev/net/tun || ! -c /dev/kvm ]]; then
    echo 'Docker runtime nodes require /dev/net/tun and /dev/kvm.' >&2
    exit 1
fi

# Use a pinned Moby allowlist plus the io_uring calls used by ublk and
# OverlayBD. Check the digest before parsing or replacing the active profile.
revision=8c7b0d245fcc96dcb12ded02e1c2a976933cda90
digest=3320527d4568265ac97a077609b1bfd4cfd0d789eeb9239b7e094b1526675406
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
curl -fsSL --retry 3 "https://raw.githubusercontent.com/moby/profiles/$revision/seccomp/default.json" -o "$tmp/default.json"
echo "$digest  $tmp/default.json" | sha256sum -c -
python3 - "$tmp/default.json" > "$tmp/seccomp.json" <<'PY'
import json
import sys

with open(sys.argv[1]) as f:
    profile = json.load(f)
profile["syscalls"].append({
    "names": ["io_uring_setup", "io_uring_enter", "io_uring_register"],
    "action": "SCMP_ACT_ALLOW",
})
json.dump(profile, sys.stdout, indent=2)
PY
install -Dm0644 "$tmp/seccomp.json" /etc/agentenv/docker/seccomp.json

if [[ -d /sys/kernel/security/apparmor ]]; then
    apparmor_parser -r aenv-node.apparmor
    install -Dm0644 aenv-node.apparmor /etc/apparmor.d/aenv-node
fi

# The mirror must live on devtmpfs for hard links to work. Recreate it at boot.
install -d -m 0755 /dev/aenv-ublk
echo 'd /dev/aenv-ublk 0755 root root -' > /etc/tmpfiles.d/aenv-docker.conf
install -Dm0644 99-aenv-docker.rules /etc/udev/rules.d/99-aenv-docker.rules
udevadm control --reload-rules
udevadm trigger --sysname-match='ublkc[0-9]*' --sysname-match='ublkb[0-9]*'
udevadm settle

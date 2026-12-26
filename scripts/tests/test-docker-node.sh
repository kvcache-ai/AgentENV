#!/usr/bin/env bash
# Check a running node. Use after the Docker smoke test or Compose startup.
set -euo pipefail
node=${1:?usage: test-docker-node.sh CONTAINER}
python3 - "$node" <<'PY'
import json
import subprocess
import sys

container = json.loads(subprocess.check_output(["docker", "inspect", sys.argv[1]]))[0]
host = container["HostConfig"]
assert not host["Privileged"]
assert set(host["CapDrop"]) == {"ALL"}
assert {cap.removeprefix("CAP_") for cap in host["CapAdd"]} == {"NET_ADMIN", "SYS_ADMIN"}
assert {dev["PathOnHost"] for dev in host["Devices"]} == {
    "/dev/kvm", "/dev/net/tun", "/dev/ublk-control",
}
with open("/proc/devices") as f:
    major = next(line.split()[0] for line in f if line.split()[1:] == ["ublk-char"])
assert set(host["DeviceCgroupRules"]) == {f"c {major}:* rw", "b 259:* rw"}
mounts = {m["Source"]: m for m in container["Mounts"]}
assert "/dev" not in mounts
assert not mounts["/dev/aenv-ublk"]["RW"]
PY

docker exec "$node" bash -ec '
    grep -Eq "^NoNewPrivs:[[:space:]]+1$" /proc/1/status
    grep -Eq "^Seccomp:[[:space:]]+2$" /proc/1/status
    # Only CAP_NET_ADMIN (bit 12) and CAP_SYS_ADMIN (bit 21).
    grep -Eq "^CapBnd:[[:space:]]+0*201000$" /proc/1/status
    exec 3<> /dev/kvm
    exec 4<> /dev/ublk-control
    test -c /dev/net/tun
    test -L /dev/ublkc0
    test -L /dev/ublkb0
    test ! -w /proc/sys/kernel
    unshare -n bash -ec "echo 1 > /proc/sys/net/ipv4/conf/all/rp_filter
                         echo 1 > /proc/sys/net/ipv4/ip_forward
                         ip tuntap add dev tap0 mode tap"
'

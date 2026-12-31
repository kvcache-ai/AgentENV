#!/usr/bin/env bash
# Check a running node. Use after the Docker smoke test or Compose startup.
set -euo pipefail
node=${1:?usage: test-docker-node.sh CONTAINER}
python3 -E - "$node" <<'PY'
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

docker exec -i "$node" bash -eu <<'NODE'
    grep -Eq "^NoNewPrivs:[[:space:]]+1$" /proc/1/status
    grep -Eq "^Seccomp:[[:space:]]+2$" /proc/1/status
    # Only CAP_NET_ADMIN (bit 12) and CAP_SYS_ADMIN (bit 21).
    grep -Eq "^CapBnd:[[:space:]]+0*201000$" /proc/1/status
    exec 3<> /dev/kvm
    exec 4<> /dev/ublk-control
    test -c /dev/net/tun
    test ! -w /proc/sys/kernel
    # Check the effective bind flags, independent of the inherited atime mode.
    opts=$(findmnt -n -o VFS-OPTIONS --mountpoint /proc/sys/net)
    for flag in rw nosuid nodev noexec; do
        [[ ,$opts, == *,"$flag",* ]]
    done
    if [[ -r /sys/module/apparmor/parameters/enabled && $(< /sys/module/apparmor/parameters/enabled) == Y ]]; then
        grep -Fxq 'aenv-node (enforce)' /proc/self/attr/apparmor/current
    fi

    # A successful write alone could be targeting the parent namespace.
    export filter=/proc/sys/net/ipv4/conf/all/rp_filter
    parent=$(< "$filter")
    value=1
    if [[ $parent == 1 ]]; then value=2; fi
    unshare -n bash -eu -s -- "$value" <<'CHILD'
        echo 1 > /proc/sys/net/ipv4/ip_forward
        echo "$1" > "$filter"
        test "$(< "$filter")" = "$1"
        ip tuntap add dev tap0 mode tap
CHILD
    test "$(< "$filter")" = "$parent"
NODE

#!/usr/bin/env bash
# Usage: bash scripts/docker-run.sh [docker run options] IMAGE
set -euo pipefail
if (( $# == 0 )); then
    echo 'Usage: bash scripts/docker-run.sh [docker run options] IMAGE' >&2
    exit 2
fi
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
major=$(awk '$2 == "ublk-char" {print $1}' /proc/devices)
if [[ -z $major || ! -d /dev/aenv-ublk || ! -f /etc/agentenv/docker/seccomp.json ]]; then
    echo 'Run scripts/docker-setup.sh and scripts/docker-node-setup.sh on the Docker host first.' >&2
    exit 1
fi

exec docker run \
    --cap-drop ALL --cap-add SYS_ADMIN --cap-add NET_ADMIN \
    --security-opt no-new-privileges \
    --security-opt apparmor=aenv-node \
    --security-opt seccomp=/etc/agentenv/docker/seccomp.json \
    --device /dev/kvm:/dev/kvm:rw \
    --device /dev/net/tun:/dev/net/tun:rw \
    --device /dev/ublk-control:/dev/ublk-control:rw \
    --device-cgroup-rule "c $major:* rw" --device-cgroup-rule "b 259:* rw" \
    --mount type=bind,src=/dev/aenv-ublk,dst=/run/aenv-ublk,readonly \
    --mount "type=bind,src=$root/deploy/docker/node-entrypoint.sh,dst=/run/aenv-node.sh,readonly" \
    --entrypoint /bin/bash --sysctl net.ipv4.ip_forward=1 --ulimit memlock=-1:-1 \
    "$@" /run/aenv-node.sh

#!/usr/bin/env bash
set -euo pipefail

# Docker makes /proc/sys read-only. Expose only network settings in the
# node and sandbox network namespaces. Binding ipv4 directly would pin
# lookups to the parent and break rp_filter writes after unshare(CLONE_NEWNET).
mount --bind /proc/sys/net /proc/sys/net
mount -o remount,bind,rw,nosuid,nodev,noexec /proc/sys/net

# udev publishes the devices after container creation. Keep Docker's private
# /dev and the paths expected by the daemon, Firecracker and snapshot readers.
limit=$(< /sys/module/ublk_drv/parameters/ublks_max)
for ((i = 0; i < limit; i += 256)); do
    links=()
    for ((j = i; j < i + 256 && j < limit; j++)); do
        links+=("/run/aenv-ublk/ublkc$j" "/run/aenv-ublk/ublkb$j")
    done
    ln -s -t /dev "${links[@]}"
done

exec /server "$@"

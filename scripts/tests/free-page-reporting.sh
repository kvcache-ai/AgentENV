#!/bin/sh
# Run on a dedicated, otherwise idle local worker with an authenticated aenv CLI.
# Compare fresh boots under [firecracker] free_page_reporting=true and false.
# Stderr shows the guest reporting bit and Firecracker RSS before and 5s after.
set -eu
tmp=$(mktemp -d)
sid=
cleanup() {
    rm -f "$tmp/probe"
    rmdir "$tmp"
    if [ -n "$sid" ]; then aenv delete "$sid" >/dev/null; fi
}
trap cleanup EXIT
cc -O2 -static "$(dirname "$0")/free-page-reporting.c" -o "$tmp/probe"
sid=$(aenv start --cold --cpu 2 --memory 1536 --timeout 180 -d docker.io/library/debian:bookworm-slim)
aenv upload "$sid" "$tmp/probe" /tmp/probe >&2
aenv exec "$sid" -- chmod +x /tmp/probe
aenv exec "$sid" -- sh -ec 'cut -c6 /sys/bus/virtio/drivers/virtio_balloon/virtio*/features' >&2
# Skip any pooled Firecracker processes waiting for vCPUs.
set -- $(ps -eLo pid=,comm= | awk '$2 == "fc_vcpu" && $3 == "0" {print $1}')
if [ "$#" -ne 1 ]; then
    echo "Expected one active VM on the local test worker" >&2
    exit 1
fi
sleep 3
grep '^VmRSS:' "/proc/$1/status" >&2
aenv exec "$sid" -- /tmp/probe
sleep 5
grep '^VmRSS:' "/proc/$1/status" >&2

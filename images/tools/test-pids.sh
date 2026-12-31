#!/usr/bin/env bash
# Boot the checkout's init scripts with the binaries from an unpacked tools
# image. No node, tap device, root privileges or pre-existing VM state needed.
set -euo pipefail
firecracker=${1:?usage: test-pids.sh FIRECRACKER VMLINUX TOOLS_ROOTFS}
kernel=${2:?missing guest kernel}
tools=${3:?missing tools rootfs}
here=$(dirname "$0")
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

mkdir -p "$work"/tools/{dev,proc,sys,mnt/user,agentenv/bin} "$work/user/etc"
install -m755 "$here/init" "$work/tools/init"
install -m755 "$here/pivot-init" "$work/tools/agentenv/pivot-init"
install -m755 "$tools/agentenv/envd" "$work/tools/agentenv/envd"
install -m755 "$tools/agentenv/bin/busybox" "$work/tools/agentenv/bin/busybox"

cat > "$work/user/init" <<'GUEST'
#!/agentenv/bin/busybox sh
set -eu
/agentenv/bin/busybox --install -s /bin
payload=/sys/fs/cgroup/payload
pidfile=/run/sv/envd/supervise/pid
health() { wget -qO /dev/null http://127.0.0.1:49983/health 2>/dev/null; }

# One Connect streaming frame (flags, big-endian length, JSON). Use the
# same command before, during and after exhaustion to catch a no-op manager.
cat > /run/request <<'RPC'
pty=''
if [ "${1:-}" = pty ]; then
    pty=',"pty":{"size":{"rows":24,"cols":80}}'
fi
req='{"process":{"cmd":"/bin/sh","args":["-c","exec cat /proc/self/cgroup > /run/group"]}'"$pty}"
printf 'POST /process.Process/Start HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n'
printf 'Content-Type: application/connect+json\r\nContent-Length: %s\r\n\r\n' "$((5 + ${#req}))"
printf "\000\000\000\000$(printf '\\%03o' "${#req}")%s" "$req"
cat > /run/response
RPC
start() { nc 127.0.0.1 49983 -e /bin/sh /run/request "$@"; }

[ "$AGENTENV_PAYLOAD_CGROUP" = /payload ]
[ "$(cat /proc/1/cgroup)" = 0::/payload/init ]
limit=$(cat "$payload/pids.max")
# On these guests pid_max should accommodate the full thread budget.
budget=$(cat /proc/sys/kernel/threads-max)
[ "$(cat /proc/sys/kernel/pid_max)" -ge "$budget" ]
case "$TEST_MEMORY_MIB" in
    128)
        [ "$budget" -lt 1024 ]
        expected=$(((budget + 1) / 2))
        ;;
    512)
        [ "$budget" -gt 1024 ]
        [ "$budget" -lt 10240 ]
        expected=$((budget - 512))
        ;;
    8192)
        [ "$budget" -gt 10240 ]
        expected=$((budget * 95 / 100))
        ;;
esac
echo "Guest ${TEST_MEMORY_MIB} MiB: budget=$budget expected=$expected actual=$limit"
[ "$limit" -eq "$expected" ]
until health; do sleep 0.1; done
old=$(cat "$pidfile")
[ "$(cat /proc/$old/cgroup)" = 0::/ ]
runsv=$(cat /run/agentenv-runsv.pid)
[ "$(cat /proc/$runsv/cgroup)" = 0::/ ]
start
[ "$(cat /run/group)" = 0::/payload/user ]
start pty
[ "$(cat /run/group)" = 0::/payload/ptys ]
[ -e "$payload/socats/pids.max" ]
rm /run/group

# Leave one workload task behind. Move just the test driver out so it can
# still issue requests while the shared parent has no free slots.
sleep 60 &
worker=$!
echo $$ > /sys/fs/cgroup/cgroup.procs
echo 1 > "$payload/pids.max"
start
grep -q 'resource temporarily unavailable' /run/response
start pty
grep -q 'resource temporarily unavailable' /run/response
health
[ "$(cat "$pidfile")" = "$old" ]
kill -9 "$old"
while [ "$(cat "$pidfile")" = "$old" ] || ! health; do sleep 0.1; done
new=$(cat "$pidfile")
[ "$(cat /proc/$new/cgroup)" = 0::/ ]
start
grep -q 'resource temporarily unavailable' /run/response
kill "$worker"
wait "$worker" 2>/dev/null || true
start
[ "$(cat /run/group)" = 0::/payload/user ]
echo "PASS: envd survived payload PID exhaustion and restarted"
reboot -f
GUEST
chmod 755 "$work/user/init"
mkfs.ext4 -q -d "$work/tools" "$work/tools.ext4" 32M
for memory in 128 512 8192; do
    mkfs.ext4 -q -d "$work/user" "$work/user-$memory.ext4" 32M
    cat > "$work/config.json" <<EOF
{
  "boot-source": {"kernel_image_path": "$kernel", "boot_args": "console=ttyS0 reboot=k panic=1 pci=off init=/init quiet TEST_MEMORY_MIB=$memory"},
  "drives": [
    {"drive_id":"tools", "path_on_host":"$work/tools.ext4", "is_root_device":true, "is_read_only":true},
    {"drive_id":"user", "path_on_host":"$work/user-$memory.ext4", "is_root_device":false, "is_read_only":false}
  ],
  "machine-config": {"vcpu_count":2, "mem_size_mib":$memory}
}
EOF
    timeout 20 "$firecracker" --no-api --config-file "$work/config.json" --level Error </dev/null | tee "$work/log"
    grep -q '^PASS: envd' "$work/log"
done

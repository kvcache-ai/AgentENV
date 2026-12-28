#!/bin/sh
# Only used at build time in the disposable test image.
set -eu
test ! -x /init
test "$(basename "$(readlink -f /sbin/init)")" = systemd
case "$2" in ''|*[!0-9]*) exit 2;; esac
cd /etc/systemd/system
mkdir -p systemd-tmpfiles-setup.service.d /etc/tmpfiles.d
printf '%s\n' "$1" >/etc/tmp-readiness-case
drop=systemd-tmpfiles-setup.service.d/tmp-test.conf
echo '[Service]' >"$drop"
case "$1" in
query-error)
    mv /usr/bin/systemctl /usr/bin/systemctl.real
    cat >/usr/bin/systemctl <<'SCRIPT'
#!/bin/sh
if [ "${1-}" = show ]; then
    echo 'Failed to connect to bus: Permission denied' >&2
    exit 1
fi
exec /usr/bin/systemctl.real "$@"
SCRIPT
    chmod 755 /usr/bin/systemctl
    ;;
failed)
    echo "ExecStartPre=/usr/bin/false" >>"$drop"
    ;;
stalled)
    echo "TimeoutStartSec=infinity" >>"$drop"
    echo "ExecStartPre=/usr/bin/sleep infinity" >>"$drop"
    ;;
cleanup)
    ln -sfn /dev/null tmp.mount
    echo 'D /tmp 1777 root root -' >/etc/tmpfiles.d/tmp.conf
    echo "ExecStartPre=/usr/bin/sleep $2" >>"$drop"
    ;;
mount|mount-only)
    echo 'd /tmp 1777 root root -' >/etc/tmpfiles.d/tmp.conf
    cat >tmp-test-delay.service <<UNIT
[Unit]
DefaultDependencies=no
[Service]
Type=oneshot
ExecStart=/usr/bin/sleep $2
UNIT
    # Replace a possible vendor mask without writing through a symlink.
    cat >tmp-test-mount.unit <<'UNIT'
[Unit]
Requires=tmp-test-delay.service
After=tmp-test-delay.service
Before=local-fs.target
[Mount]
What=tmpfs
Where=/tmp
Type=tmpfs
Options=mode=1777,nosuid,nodev
UNIT
    mv -fT tmp-test-mount.unit tmp.mount
    mkdir -p local-fs.target.wants
    ln -sfn ../tmp.mount local-fs.target.wants/tmp.mount
    if test "$1" = mount-only; then
        ln -sfn /dev/null systemd-tmpfiles-setup.service
        exit 0
    fi
    ;;
*) exit 2;;
esac
echo 'ExecStartPost=/usr/bin/touch /run/tmp-test-done' >>"$drop"

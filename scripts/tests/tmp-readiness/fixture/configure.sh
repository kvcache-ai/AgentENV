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
cleanup|wrapper|immediate)
    if test "$1" = immediate; then
        # Run alongside tmpfiles with no ordering dependency between them.
        cat >tmp-test-unrelated.service <<'UNIT'
[Unit]
DefaultDependencies=no
[Service]
Type=oneshot
ExecStart=/usr/bin/sleep 12
ExecStartPost=/usr/bin/touch /run/tmp-test-unrelated-done
UNIT
        mkdir -p sysinit.target.wants
        ln -s ../tmp-test-unrelated.service sysinit.target.wants/
    fi
    if test "$1" = wrapper; then
        mkdir -p /etc/agentenv
        touch /etc/agentenv/wait-for-systemd
        target=$(readlink -f /sbin/init)
        cat >init-wrapper <<SCRIPT
#!/bin/sh
sleep 5
exec "$target"
SCRIPT
        chmod 755 init-wrapper
        mv -fT init-wrapper /sbin/init
    fi
    ln -sfn /dev/null tmp.mount
    echo 'D /tmp 1777 root root -' >/etc/tmpfiles.d/tmp.conf
    echo "ExecStartPre=/usr/bin/sleep $2" >>"$drop"
    ;;
mount|mount-only|mount-failed|mount-chain|mount-binds|mount-masked|mount-missing|bad-mount|tmpfiles-dependency)
    echo 'd /tmp 1777 root root -' >/etc/tmpfiles.d/tmp.conf
    cat >tmp-test-delay.service <<UNIT
[Unit]
DefaultDependencies=no
[Service]
Type=oneshot
ExecStart=/usr/bin/sleep $2
UNIT
    case "$1" in
        mount-failed|mount-chain|mount-binds|tmpfiles-dependency)
            echo 'ExecStart=/usr/bin/false' >>tmp-test-delay.service ;;
    esac
    dependency=tmp-test-delay.service
    relation=Requires
    where=/tmp
    case "$1" in
        mount-binds) relation=BindsTo ;;
        mount-masked) ln -sfn /dev/null "$dependency" ;;
        mount-missing) rm "$dependency" ;;
        tmpfiles-dependency)
            ln -sfn /dev/null tmp.mount
            printf '[Unit]\nRequires=%s\nAfter=%s\n' "$dependency" "$dependency" >"$drop"
            exit 0 ;;
        mount-chain)
            # The intermediate unit is cancelled, so only the leaf reports failed.
            cat >tmp-test-middle.service <<UNIT
[Unit]
DefaultDependencies=no
Requires=$dependency
After=$dependency
[Service]
Type=oneshot
ExecStart=/usr/bin/true
UNIT
            dependency=tmp-test-middle.service ;;
        bad-mount) where=/other ;; # Does not match the tmp.mount unit name.
    esac
    # Replace a possible vendor mask without writing through a symlink.
    cat >tmp-test-mount.unit <<UNIT
[Unit]
$relation=$dependency
After=$dependency
Before=local-fs.target
[Mount]
What=tmpfs
Where=$where
Type=tmpfs
Options=mode=1777,nosuid,nodev
UNIT
    mv -fT tmp-test-mount.unit tmp.mount
    mkdir -p local-fs.target.wants
    ln -sfn ../tmp.mount local-fs.target.wants/tmp.mount
    if test "$1" != mount; then
        ln -sfn /dev/null systemd-tmpfiles-setup.service
        exit 0
    fi
    ;;
*) exit 2;;
esac
echo 'ExecStartPost=/usr/bin/touch /run/tmp-test-done' >>"$drop"

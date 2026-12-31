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
# Fixtures that query PID 1 after restore need only early boot. Keep
# unrelated console initialization out of their captured systemd state.
case "$1" in
    immediate|mount-skipped|tmpfiles-skipped|tmpfiles-exec-skip|tmpfiles-released)
        ln -sfn /usr/lib/systemd/system/sysinit.target default.target ;;
esac
case "$1" in
gated|tmpfiles-stopping|tmpfiles-oneshot)
    ln -sfn /dev/null tmp.mount
    ln -sfn /usr/lib/systemd/system/sysinit.target default.target
    if test "$1" = tmpfiles-stopping; then
        # A simple service can finish its start job and exit on its own.
        # Its ExecStopPost still owns /tmp even though there is no stop job.
        cat >>"$drop" <<'UNIT'
Type=simple
RemainAfterExit=no
ExecStart=
ExecStart=/usr/bin/true
ExecStopPost=/usr/bin/touch /run/tmp-test-entered
ExecStopPost=/bin/sh -ec 'until test -e /run/tmp-test-release; do sleep 0.1; done'
ExecStopPost=/usr/bin/touch /run/tmp-test-done
UNIT
    elif test "$1" = tmpfiles-oneshot; then
        # The done stamp precedes the last post-start command. Keep that
        # command blocked until readiness observes the outstanding start job.
        cat >>"$drop" <<'UNIT'
RemainAfterExit=no
ExecStartPost=/usr/bin/touch /run/tmp-test-done
ExecStartPost=/usr/bin/touch /run/tmp-test-entered
ExecStartPost=/bin/sh -ec 'until test -e /run/tmp-test-release; do sleep 0.1; done'
UNIT
    else
        cat >>"$drop" <<'UNIT'
ExecStartPre=/usr/bin/touch /run/tmp-test-entered
ExecStartPre=/bin/sh -ec 'until test -e /run/tmp-test-release; do sleep 0.1; done'
UNIT
    fi
    # Only a second readiness poll can release setup. A delayed client
    # command cannot make a skipped or single-shot readiness check pass.
    mv /usr/bin/systemctl /usr/bin/systemctl.real
    cat >/usr/bin/systemctl <<'SCRIPT'
#!/bin/sh
set -eu
case " $* " in
    *" -p Job "*" systemd-tmpfiles-setup.service "*)
        # The gated template's start command arms this check before capture.
        if test -e /run/tmp-test-verified || test -e /run/tmp-test-last-poll; then
            touch /run/tmp-test-repolled
        fi
        # Keep the watchdog within the host's 60s readiness deadline.
        timeout 50 sh -ec 'until test -e /run/tmp-test-entered; do sleep 0.1; done' || {
            echo 'tmpfiles did not enter the test gate' >&2
            exit 1
        }
        if test -e /run/tmp-test-polled; then
            touch /run/tmp-test-release
            kind=$(cat /etc/tmp-readiness-case)
            # Inspect the exact sample returned to readiness, excluding
            # the masked mount, which is also inactive with an empty Job.
            state=$(systemctl.real "$@")
            sample=$(printf '%s\n' "$state" | awk -v RS='' '
                /(^|\n)Id=systemd-tmpfiles-setup[.]service(\n|$)/ {print}')
            if printf '%s\n' "$sample" | grep -qx 'Job='; then
                if test "$kind" = gated; then
                    if test -e /run/tmp-test-done && printf '%s\n' "$sample" | grep -qx 'ActiveState=active'; then
                        # Readiness confirms the terminal state with a second
                        # sample. Both restores must see that same final poll.
                        if test -e /run/tmp-test-terminal && test "$(cat /run/tmp-test-terminal)" = "$state"; then
                            date +%s%N >/run/tmp-test-last-poll
                        fi
                        printf '%s\n' "$state" >/run/tmp-test-terminal
                    fi
                elif test ! -e /run/tmp-test-idle-polled &&
                     printf '%s\n' "$sample" | grep -qx 'ActiveState=inactive' &&
                     test "$(systemctl.real show -p Result -- systemd-tmpfiles-setup.service)" = Result=success; then
                    # Keep diagnostic properties out of the caller's response.
                    printf '%s\n' "$sample" Result=success >/run/tmp-test-idle-polled
                fi
            fi
            printf '%s\n' "$state"
            exit 0
        else
            state=$(systemctl.real show -p ActiveState -p Job systemd-tmpfiles-setup.service)
            if test "$(cat /etc/tmp-readiness-case)" = tmpfiles-stopping; then
                echo "$state" | grep -qx 'ActiveState=deactivating'
                echo "$state" | grep -qx 'Job='
            else
                echo "$state" | grep -Eq '^Job=[1-9][0-9]*$'
            fi
            touch /run/tmp-test-polled
        fi ;;
esac
exec /usr/bin/systemctl.real "$@"
SCRIPT
    chmod 755 /usr/bin/systemctl
    if test "$1" != gated; then exit 0; fi
    ;;
tmpfiles-cycle|tmpfiles-cycle-pair|tmpfiles-cycle-child|tmpfiles-cycle-long|tmpfiles-cycle-device|tmpfiles-cycle-optional|mount-cycle-ancestor)
    # Only the wanted branch can be dropped unless the peer is also optional.
    branch=systemd-tmpfiles-setup.service
    if test "$1" = mount-cycle-ancestor; then
        # No basic.target or local-fs.target path can independently pull in /tmp.
        ln -sfn /dev/null systemd-tmpfiles-setup.service
        branch=tmp-test-parent.target
        cat >tmp-test-mount.unit <<'UNIT'
[Unit]
DefaultDependencies=no
[Mount]
What=tmpfs
Where=/tmp
Type=tmpfs
Options=mode=1777,nosuid,nodev
UNIT
        mv -fT tmp-test-mount.unit tmp.mount
    else
        ln -sfn /dev/null tmp.mount
    fi
    cat >tmp-test-boot.target <<UNIT
[Unit]
DefaultDependencies=no
Wants=$branch
UNIT
    ln -sfn tmp-test-boot.target default.target
    peers=tmp-test-required.service
    if test "$1" = tmpfiles-cycle-long; then peers="$peers tmp-test-second.service"; fi
    relation=Requires
    if test "$1" = tmpfiles-cycle-optional; then relation=Wants; fi
    previous=$branch
    if test "$1" = tmpfiles-cycle-child; then previous=tmp-test-child.service; fi
    for peer in $peers; do
        if test "$1" != tmpfiles-cycle-pair; then
            printf '%s=%s\nAfter=%s\n' "$relation" "$peer" "$peer" >>tmp-test-boot.target
        fi
        cat >"$peer" <<UNIT
[Unit]
DefaultDependencies=no
After=$previous
[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/usr/bin/true
UNIT
        previous=$peer
    done
    if test "$1" = mount-cycle-ancestor; then
        printf '[Unit]\nDefaultDependencies=no\nWants=tmp.mount\nAfter=%s\n' "$previous" >"$branch"
        exit 0
    fi
    if test "$1" = tmpfiles-cycle-child; then
        # The setup job depends on a cycle member without being in the cycle.
        cat >tmp-test-child.service <<UNIT
[Unit]
DefaultDependencies=no
After=$previous
[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/usr/bin/true
UNIT
        printf '[Unit]\nRequires=tmp-test-child.service\n' >"$drop"
    else
        printf '[Unit]\nAfter=%s\n' "$previous" >"$drop"
    fi
    if test "$1" = tmpfiles-cycle-pair; then
        # Only the optional setup service pulls in its ordering peer.
        printf 'Requires=%s\n' "$previous" >>"$drop"
    fi
    if test "$1" = tmpfiles-cycle-device; then
        # Removing the optional job also drops its sole device request.
        printf 'Requires=dev-tmpmissing.device\nAfter=dev-tmpmissing.device\n' >>"$drop"
    fi
    echo '[Service]' >>"$drop"
    ;;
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
tmpfiles-exec-skip|tmpfiles-exec-fail)
    ln -sfn /dev/null tmp.mount
    if test "$1" = tmpfiles-exec-skip; then
        echo 'ExecCondition=/usr/bin/false' >>"$drop"
    else
        echo 'ExecCondition=/bin/sh -c "exit 255"' >>"$drop"
    fi
    ;;
tmpfiles-skipped|tmpfiles-released)
    ln -sfn /dev/null tmp.mount
    if test "$1" = tmpfiles-skipped; then
        printf '[Unit]\nConditionPathExists=/run/nonexistent-tmp-test\n' >"$drop"
        exit 0
    fi
    echo 'RemainAfterExit=no' >>"$drop"
    if test "$1" = tmpfiles-released; then
        cat >tmp-test-required.service <<'UNIT'
[Unit]
DefaultDependencies=no
StopWhenUnneeded=yes
[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/usr/bin/true
ExecStop=/usr/bin/touch /run/tmp-test-released
UNIT
        cat >>"$drop" <<'UNIT'
[Unit]
Wants=tmp-test-required.service
Requisite=tmp-test-required.service
After=tmp-test-required.service
[Service]
UNIT
        # Poll after the successful setup no longer needs its prerequisite.
        mv /usr/bin/systemctl /usr/bin/systemctl.real
        cat >/usr/bin/systemctl <<'SCRIPT'
#!/bin/sh
set -eu
if [ "${1-}" = show ]; then
    timeout 20 sh -ec '
        until test -e /run/tmp-test-released &&
              test "$(systemctl.real show -p ActiveState --value tmp-test-required.service)" = inactive; do sleep 0.1; done'
fi
exec /usr/bin/systemctl.real "$@"
SCRIPT
        chmod 755 /usr/bin/systemctl
    fi
    ;;
cleanup|wrapper|immediate)
    if test "$1" = immediate; then
        # Run alongside tmpfiles with no ordering dependency between them.
        cat >tmp-test-unrelated.service <<'UNIT'
[Unit]
DefaultDependencies=no
[Service]
Type=oneshot
TimeoutStartSec=infinity
ExecStart=/bin/sh -ec 'touch /run/tmp-test-unrelated-started; until test -e /run/tmp-test-release; do sleep 0.1; done; touch /run/tmp-test-unrelated-done'
UNIT
        mkdir -p sysinit.target.wants
        ln -s ../tmp-test-unrelated.service sysinit.target.wants/
        cat >>"$drop" <<'UNIT'
ExecStartPost=/bin/sh -ec 'cat /proc/uptime >/run/tmp-test-completed-at'
UNIT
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
mount|mount-only|mount-failed|mount-chain|mount-binds|mount-masked|mount-missing|\
mount-requisite|mount-requisite-only|mount-requisite-pending|mount-device|mount-disabled|mount-indirect|mount-late|mount-queued|mount-skipped|\
bad-mount|bad-disabled|tmpfiles-dependency|tmpfiles-queued|custom-target|\
mount-conflict|mount-conflict-indirect|mount-conflict-optional|mount-conflict-ancestor|mount-conflict-dependency)
    echo 'd /tmp 1777 root root -' >/etc/tmpfiles.d/tmp.conf
    cat >tmp-test-delay.service <<UNIT
[Unit]
DefaultDependencies=no
[Service]
Type=oneshot
ExecStart=/usr/bin/sleep $2
UNIT
    case "$1" in
        mount-failed|mount-chain|mount-binds|mount-indirect|mount-late|custom-target|tmpfiles-dependency)
            echo 'ExecStart=/usr/bin/false' >>tmp-test-delay.service ;;
    esac
    dependency=tmp-test-delay.service
    relation=Requires
    where=/tmp
    condition=
    case "$1" in
        mount-binds) relation=BindsTo ;;
        mount-masked|mount-disabled) ln -sfn /dev/null "$dependency" ;;
        mount-missing) rm "$dependency" ;;
        mount-requisite) relation=Requisite ;;
        mount-requisite-pending)
            # Queue only a verification behind an unrelated start. The guest
            # probe releases the blocker after its first successful write.
            cat >tmp-test-boot.target <<'UNIT'
[Unit]
DefaultDependencies=no
Wants=tmp-test-delay.service
Requisite=tmp.mount
After=tmp.mount
UNIT
            ln -sfn tmp-test-boot.target default.target
            cat >>tmp-test-delay.service <<'UNIT'
ExecStart=/bin/sh -ec 'until test -e /run/tmp-test-release; do sleep 0.1; done'
UNIT
            ;;
        mount-skipped)
            condition=ConditionPathExists=/run/nonexistent-tmp-test
            # Record the actual boot-time condition evaluation in the snapshot.
            # A restored PID 1 can be busy with unrelated console I/O.
            cat >>"$drop" <<'UNIT'
[Unit]
After=tmp.mount
[Service]
ExecStartPost=/bin/sh -ec 'systemctl show -p ConditionTimestampMonotonic -p ConditionResult -p ActiveState tmp.mount > /run/tmp-test-condition'
UNIT
            ;;
        mount-conflict*)
            # The mandatory service can discard an entire optional branch.
            loser=tmp.mount
            cat >tmp-test-boot.target <<'UNIT'
[Unit]
DefaultDependencies=no
Wants=sysinit.target
UNIT
            if test "$1" = mount-conflict-optional; then
                echo 'Wants=tmp-test-conflict.service tmp.mount' >>tmp-test-boot.target
            else
                echo 'Requires=tmp-test-conflict.service' >>tmp-test-boot.target
            fi
            if test "$1" = mount-conflict; then
                # A discarded mount need not bring up its backing device.
                dependency=dev-tmpmissing.device
                echo 'Wants=tmp.mount' >>tmp-test-boot.target
            elif test "$1" = mount-conflict-indirect; then
                mkdir -p sysinit.target.wants
                ln -sfn ../tmp.mount sysinit.target.wants/tmp.mount
            elif test "$1" = mount-conflict-ancestor; then
                loser=tmp-test-parent.target
                echo "Wants=$loser" >>tmp-test-boot.target
                printf '[Unit]\nDefaultDependencies=no\nWants=tmp.mount\n' >"$loser"
            elif test "$1" = mount-conflict-dependency; then
                loser=$dependency
                echo 'Wants=tmp.mount' >>tmp-test-boot.target
            fi
            ln -sfn tmp-test-boot.target default.target
            cat >tmp-test-conflict.service <<UNIT
[Unit]
DefaultDependencies=no
Conflicts=$loser
[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/usr/bin/true
UNIT
            printf '[Unit]\nAfter=tmp-test-conflict.service\n[Service]\n' >>"$drop" ;;
        mount-queued|tmpfiles-queued)
            # Keep the delay job queued until readiness observes its dependent.
            # The watchdog outlasts the host's 60s readiness budget.
            cat >tmp-test-blocker.service <<'UNIT'
[Unit]
DefaultDependencies=no
[Service]
Type=oneshot
TimeoutStartSec=90s
ExecStart=/usr/bin/sleep infinity
UNIT
            cat >>tmp-test-delay.service <<'UNIT'
[Unit]
Requires=tmp-test-blocker.service
After=tmp-test-blocker.service
UNIT
            # Require the readiness polls themselves to see a queued job
            # and then its cancellation.
            mv /usr/bin/systemctl /usr/bin/systemctl.real
            cat >/usr/bin/systemctl <<'SCRIPT'
#!/bin/sh
set -eu
case " $* " in
    " show --value -p JobType -- "*)
        if test -s /run/tmp-test-queued && test "$6" = "$(cat /run/tmp-test-queued)"; then
            kind=$(systemctl.real "$@")
            test "$kind" = start
            touch /run/tmp-test-start-observed
            echo "$kind"
            exit 0
        fi ;;
    # Dependency queries can also request Job for a single peer.
    *" -p Job "*" tmp.mount systemd-tmpfiles-setup.service ")
        # Cancel only after readiness has received the selected job's type.
        if test -s /run/tmp-test-queued && test ! -e /run/tmp-test-cancel-requested; then
            test -e /run/tmp-test-start-observed || { echo 'missing start job lookup' >&2; exit 1; }
            delay=$(systemctl.real show --value -p Job tmp-test-delay.service)
            test "$delay" -gt 0
            systemctl.real cancel "$delay"
            touch /run/tmp-test-cancel-requested
        fi
        unit=tmp.mount
        if test "$(cat /etc/tmp-readiness-case)" = tmpfiles-queued; then unit=systemd-tmpfiles-setup.service; fi
        state=$(systemctl.real "$@")
        job=$(printf '%s\n' "$state" | awk -v id="Id=$unit" '/^Id=/ {match_id=($0==id)} match_id && /^Job=/ {print}')
        case "$job" in
            Job=[1-9]*)
                if test ! -e /run/tmp-test-queued; then
                    echo "${job#Job=}" >/run/tmp-test-queued
                fi ;;
            Job=)
                if test ! -e /run/tmp-test-cancelled; then
                    test -e /run/tmp-test-cancel-requested || { echo 'missing cancellation request' >&2; exit 1; }
                    test "$(systemctl.real show -p Job tmp-test-delay.service)" = Job=
                    touch /run/tmp-test-cancelled
                fi ;;
            *) echo 'missing setup job state' >&2; exit 1 ;;
        esac
        printf '%s\n' "$state"
        exit 0 ;;
    *" -p ConditionResult -p ConditionTimestampMonotonic "*)
        test -e /run/tmp-test-cancelled || { echo 'missing queued-to-cancelled transition' >&2; exit 1; }
        echo 'observed queued job cancellation' >&2 ;;
esac
exec /usr/bin/systemctl.real "$@"
SCRIPT
            chmod 755 /usr/bin/systemctl
            ;;
        mount-indirect|mount-late|mount-requisite-only|custom-target)
            # Keep basic.target (which Wants=tmp.mount) out of the graph.
            # Exercise a helper pulled in via sysinit or via the boot target.
            target=tmp-test-boot.target
            printf '[Unit]\nDefaultDependencies=no\nWants=sysinit.target\n' >"$target"
            ln -sfn "$target" default.target
            if test "$1" = custom-target; then
                # Only the PID 1 argument selects this transaction. The
                # ordinary default.target has no path to the cancelled mount.
                target=custom.target
                printf '[Unit]\nDefaultDependencies=no\nWants=sysinit.target\n' >"$target"
                mkdir -p /etc/agentenv
                touch /etc/agentenv/wait-for-systemd
                cat >init-wrapper <<SCRIPT
#!/bin/sh
exec "$(readlink -f /sbin/init)" --unit=custom.target
SCRIPT
                chmod 755 init-wrapper
                mv -fT init-wrapper /sbin/init
            fi
            if test "$1" = mount-indirect; then target=sysinit.target; fi
            pull=Requires
            if test "$1" = mount-requisite-only; then pull=Requisite; fi
            cat >tmp-test-helper.service <<UNIT
[Unit]
DefaultDependencies=no
$pull=tmp.mount
After=tmp.mount
[Service]
Type=oneshot
ExecStart=/usr/bin/true
UNIT
            mkdir -p "$target.wants"
            ln -s ../tmp-test-helper.service "$target.wants/"
            if test "$1" = mount-requisite-only; then
                # Only the helper pulls in this witness. It runs even if the
                # helper's own start is cancelled by the unmet Requisite.
                cat >tmp-test-witness.service <<'UNIT'
[Unit]
DefaultDependencies=no
[Service]
Type=oneshot
ExecStart=/usr/bin/touch /run/tmp-test-helper-requested
UNIT
                printf '[Unit]\nWants=tmp-test-witness.service\n' >>tmp-test-helper.service
                printf '[Unit]\nAfter=tmp-test-witness.service\n[Service]\n' >>"$drop"
            else
                # Make the first poll miss the cancelled job, independent of boot speed.
                # Reserve 10s for cancellation and another 10s for the probe
                # within the default 60s readiness budget.
                test "$2" -le 40 || { echo "DELAY must be at most 40s for $1" >&2; exit 2; }
                mv /usr/bin/systemctl /usr/bin/systemctl.real
                cat >/usr/bin/systemctl <<'SCRIPT'
#!/bin/sh
set -eu
if [ "${1-}" = show ]; then
    timeout 50 sh -ec '
        until systemctl.real is-failed --quiet tmp-test-delay.service &&
              test "$(systemctl.real show -p Job tmp.mount)" = Job=; do sleep 0.1; done'
fi
exec /usr/bin/systemctl.real "$@"
SCRIPT
                chmod 755 /usr/bin/systemctl
            fi ;;
        mount-device)
            dependency=dev-tmpmissing.device
            mkdir -p "$dependency.d"
            printf '[Unit]\nJobTimeoutSec=2s\n' >"$dependency.d/tmp-test.conf" ;;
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
        bad-mount|bad-disabled) where=/other ;; # Does not match the tmp.mount unit name.
    esac
    case "$1" in
        tmpfiles-dependency|tmpfiles-queued)
            ln -sfn /dev/null tmp.mount
            printf '[Unit]\nRequires=%s\nAfter=%s\n' "$dependency" "$dependency" >"$drop"
            exit 0 ;;
    esac
    # Replace a possible vendor mask without writing through a symlink.
    cat >tmp-test-mount.unit <<UNIT
[Unit]
$relation=$dependency
After=$dependency
Before=local-fs.target
$condition
[Mount]
What=tmpfs
Where=$where
Type=tmpfs
Options=mode=1777,nosuid,nodev
UNIT
    mv -fT tmp-test-mount.unit tmp.mount
    if test "$1" = mount-indirect || test "$1" = mount-late || test "$1" = custom-target || test "$1" = mount-requisite-pending; then
        ln -sfn /dev/null systemd-tmpfiles-setup.service
        exit 0
    fi
    case "$1" in
    mount-requisite-only|mount-conflict*)
        # Keep the dedicated boot target as the only source of mount jobs.
        ;;
    mount-disabled|bad-disabled)
        # Ubuntu basic.target itself Wants=tmp.mount. Boot only through
        # sysinit so the disabled mount is outside the boot transaction.
        ln -sfn /usr/lib/systemd/system/sysinit.target default.target ;;
    *)
        mkdir -p local-fs.target.wants
        ln -sfn ../tmp.mount local-fs.target.wants/tmp.mount
        if test "$1" != mount && test "$1" != mount-skipped; then
            ln -sfn /dev/null systemd-tmpfiles-setup.service
            exit 0
        fi ;;
    esac
    ;;
*) exit 2;;
esac
echo 'ExecStartPost=/usr/bin/touch /run/tmp-test-done' >>"$drop"

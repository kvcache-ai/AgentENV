#!/bin/sh
set -eu
kind=$(cat /etc/tmp-readiness-case)

tmp_mounted() {
    awk '$5=="/tmp" && / - tmpfs / {seen=1} END {exit !seen}' /proc/self/mountinfo
}

setup_done() {
    if test "$kind" = mount-only; then
        tmp_mounted
    elif test "$kind" = tmpfiles-cycle || test "$kind" = tmpfiles-cycle-long; then
        test ! -e /run/tmp-test-done
    elif test "$kind" = tmpfiles-exec-skip; then
        test "$(systemctl show -p Result --value systemd-tmpfiles-setup.service)" = exec-condition &&
            test ! -e /run/tmp-test-done
    elif test "$kind" = tmpfiles-skipped; then
        test "$(systemctl show -p ConditionTimestampMonotonic --value systemd-tmpfiles-setup.service)" -gt 0 &&
            test "$(systemctl show -p ConditionResult --value systemd-tmpfiles-setup.service)" = no
    else
        # The fixture's tmpfiles ExecStartPost writes this stamp.
        test -e /run/tmp-test-done
    fi
}

if test "$kind" = gated || test "$kind" = tmpfiles-stopping || test "$kind" = tmpfiles-oneshot; then
    test -e /run/tmp-test-polled
    test -e /run/tmp-test-release
    test -e /run/tmp-test-done
fi
if test "$kind" = tmpfiles-stopping; then
    state=$(timeout 10 systemctl.real show -p ActiveState -p Result systemd-tmpfiles-setup.service)
    echo "$state" | grep -qx 'ActiveState=inactive'
    echo "$state" | grep -qx 'Result=success'
fi
if test "$kind" = tmpfiles-cycle || test "$kind" = tmpfiles-cycle-long; then
    # Check the complete ordering cycle and that only tmpfiles was dropped.
    setup=systemd-tmpfiles-setup.service
    peers=tmp-test-required.service
    if test "$kind" = tmpfiles-cycle-long; then peers="$peers tmp-test-second.service"; fi
    timeout 10 sh -ec 'until systemctl is-active --quiet tmp-test-boot.target; do sleep 0.1; done'
    systemctl show -p Wants --value tmp-test-boot.target | grep -Fwq "$setup"
    previous=$setup
    for peer in $peers; do
        systemctl is-active --quiet "$peer"
        systemctl show -p Requires --value tmp-test-boot.target | grep -Fwq "$peer"
        systemctl show -p After --value "$peer" | grep -Fwq "$previous"
        previous=$peer
    done
    systemctl show -p After --value "$setup" | grep -Fwq "$previous"
    state=$(systemctl show -p LoadState -p ActiveState -p Job -p ConditionTimestampMonotonic "$setup")
    echo "$state" | grep -qx 'LoadState=loaded'
    echo "$state" | grep -qx 'ActiveState=inactive'
    echo "$state" | grep -qx 'Job='
    echo "$state" | grep -qx 'ConditionTimestampMonotonic=0'
fi
if test "$kind" = tmpfiles-released; then
    test -e /run/tmp-test-released
    # The fixture's wrapper waits for release and would hide early readiness.
    test "$(systemctl.real show -p ActiveState --value tmp-test-required.service)" = inactive
    test "$(systemctl.real show -p Result --value systemd-tmpfiles-setup.service)" = success
fi
if test "$kind" = tmpfiles-oneshot; then
    state=$(timeout 10 systemctl.real show -p ActiveState -p Job systemd-tmpfiles-setup.service)
    echo "$state" | grep -qx 'ActiveState=inactive'
    echo "$state" | grep -qx 'Job='
fi
phase=pending
if setup_done; then phase="done"; fi
marker=/tmp/test-"$1"
printf '%s\n' "$1" >"$marker"
test "$(cat "$marker")" = "$1"
echo "first write succeeded: phase=$phase"
test "$(cat /proc/1/comm)" = systemd
if test "$kind" = immediate; then
    # Observe the blocked oneshot directly, without a D-Bus round trip.
    timeout 15 sh -ec 'until test -e /run/tmp-test-unrelated-started; do sleep 0.1; done'
    test ! -e /run/tmp-test-unrelated-done
    touch /run/tmp-test-release
    timeout 15 sh -ec 'until test -e /run/tmp-test-unrelated-done; do sleep 0.1; done'
fi
# On an unfixed build, wait for the race to play out before reporting failure.
remaining=45
until setup_done; do
    test "$remaining" -gt 0 || exit 1
    sleep 1
    remaining=$((remaining - 1))
done
if test "$kind" = mount; then tmp_mounted; fi
case "$kind" in
    mount-disabled|mount-skipped|bad-disabled|mount-requisite-only|mount-conflict*)
        expect_unmounted=true
        case "$kind" in
            mount-disabled) test "$(systemctl show -p LoadState --value tmp.mount)" = loaded ;;
            mount-requisite-only)
                test -e /run/tmp-test-helper-requested
                systemctl show -p Requisite --value tmp-test-helper.service | grep -Fxq 'tmp.mount' ;;
            mount-conflict*)
                relation=Requires
                if test "$kind" = mount-conflict-optional; then relation=Wants; fi
                systemctl show -p "$relation" --value tmp-test-boot.target | grep -Fwq 'tmp-test-conflict.service'
                owner=tmp-test-boot.target
                conflicts_with=tmp.mount
                if test "$kind" = mount-conflict-ancestor; then
                    owner=tmp-test-parent.target
                    conflicts_with=$owner
                    systemctl show -p Wants --value tmp-test-boot.target | grep -Fwq "$owner"
                elif test "$kind" = mount-conflict-dependency; then
                    conflicts_with=tmp-test-delay.service
                    systemctl show -p Requires --value tmp.mount | grep -Fwq "$conflicts_with"
                elif test "$kind" = mount-conflict-indirect; then
                    owner=sysinit.target
                elif test "$kind" = mount-conflict; then
                    systemctl show -p Requires --value tmp.mount | grep -Fwq 'dev-tmpmissing.device'
                    test "$(systemctl show -p ActiveState --value dev-tmpmissing.device)" = inactive
                fi
                systemctl show -p Wants --value "$owner" | grep -Fwq 'tmp.mount'
                test "$(systemctl show -p LoadState --value tmp.mount)" = loaded
                systemctl show -p Conflicts --value tmp-test-conflict.service | grep -Fwq "$conflicts_with"
                # Two Wants allow either winner. The selected job must have
                # completed and the discarded unit must never have started.
                if test "$kind" = mount-conflict-optional && tmp_mounted; then
                    expect_unmounted=false
                    winner=tmp.mount
                    discarded=tmp-test-conflict.service
                else
                    winner=tmp-test-conflict.service
                    discarded=tmp.mount
                fi
                test "$(systemctl show -p ActiveState --value "$winner")" = active
                test "$(systemctl show -p Job "$winner")" = Job=
                test "$(systemctl show -p ActiveState --value "$discarded")" = inactive
                test "$(systemctl show -p ConditionTimestampMonotonic --value "$discarded")" = 0 ;;
            mount-skipped)
                grep -Eq '^ConditionTimestampMonotonic=[1-9][0-9]*$' /run/tmp-test-condition
                grep -Fxq 'ConditionResult=no' /run/tmp-test-condition
                grep -Fxq 'ActiveState=inactive' /run/tmp-test-condition ;;
            bad-disabled) test "$(systemctl show -p LoadState --value tmp.mount)" = bad-setting ;;
        esac
        case "$kind" in
            mount-skipped|mount-conflict*) ;;
            *) test "$(systemctl show -p ActiveState --value tmp.mount)" = inactive ;;
        esac
        if "$expect_unmounted"; then awk '$5=="/tmp" {exit 1}' /proc/self/mountinfo; fi ;;
esac
test "$(cat "$marker")" = "$1"
test "$phase" = "done"

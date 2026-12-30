#!/bin/sh
set -eu
kind=$(cat /etc/tmp-readiness-case)
if test "$kind" = gated; then
    if test "$2" = armed; then test -e /run/tmp-test-verified; fi
    test ! -e /run/tmp-test-repolled
fi

tmp_mounted() {
    awk '$5=="/tmp" && / - tmpfs / {seen=1} END {exit !seen}' /proc/self/mountinfo
}

check_discarded() {
    state=$(systemctl show -p LoadState -p ActiveState -p Job -p ConditionTimestampMonotonic "$1")
    echo "$state" | grep -qx 'LoadState=loaded'
    echo "$state" | grep -qx 'ActiveState=inactive'
    echo "$state" | grep -qx 'Job='
    echo "$state" | grep -qx 'ConditionTimestampMonotonic=0'
}

setup_done() {
    if test "$kind" = mount-only; then
        tmp_mounted
    elif test "$kind" = mount-cycle-ancestor || test "$kind" = mount-requisite-pending; then
        awk '$5=="/tmp" {exit 1}' /proc/self/mountinfo
    elif test "${discarded-}" = systemd-tmpfiles-setup.service; then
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
if test "$kind" = tmpfiles-released; then
    test -e /run/tmp-test-released
    # The fixture's wrapper waits for release and would hide early readiness.
    test "$(systemctl.real show -p ActiveState --value tmp-test-required.service)" = inactive
    test "$(systemctl.real show -p Result --value systemd-tmpfiles-setup.service)" = success
fi
if test "$kind" = tmpfiles-oneshot || test "$kind" = tmpfiles-stopping; then
    # Check what readiness observed before capture. A fresh bus query
    # after restore could only tell us the later state.
    for field in Id=systemd-tmpfiles-setup.service ActiveState=inactive Job= Result=success; do
        grep -Fxq "$field" /run/tmp-test-idle-polled
    done
fi
# Sample before waiting on the boot target or querying the eventual winner.
mounted_at_write=no
if test "$kind" = mount-conflict-optional && tmp_mounted; then mounted_at_write=yes; fi
phase=pending
if setup_done; then phase="done"; fi
marker=/tmp/test-"$1"
printf '%s\n' "$1" >"$marker"
if test "$kind" = immediate && test "$2" = cold; then
    # Allow time for the CLI and exec RPC, but not most of the 60s budget.
    # Both timestamps are guest uptime, excluding host image preparation.
    read -r written _ </proc/uptime
    read -r completed _ </run/tmp-test-completed-at
    awk -v start="$completed" -v end="$written" 'BEGIN {
        printf "tmpfiles to first cold write: %.2fs\n", end - start
        exit !(end >= start && end <= start + 15)
    }'
fi
test "$(cat "$marker")" = "$1"
case "$kind" in
mount-requisite-pending)
    job=$(systemctl show -p Job --value tmp.mount)
    test "$job" -gt 0
    test "$(systemctl show --value -p JobType -- "$job")" = verify-active
    test "$(systemctl show --value -p ActiveState tmp-test-delay.service)" = activating
    touch /run/tmp-test-release
    # An unmounted /tmp alone cannot tell us the verification has finished.
    # shellcheck disable=SC2016
    timeout 10 sh -ec 'until test "$(systemctl show -p Job tmp.mount)" = Job=; do sleep 0.1; done'
    setup_done ;;
tmpfiles-cycle*|mount-cycle-ancestor)
    # Check the complete ordering cycle and which job was actually dropped.
    setup=systemd-tmpfiles-setup.service
    if test "$kind" = mount-cycle-ancestor; then setup=tmp-test-parent.target; fi
    peers=tmp-test-required.service
    if test "$kind" = tmpfiles-cycle-long; then peers="$peers tmp-test-second.service"; fi
    timeout 10 sh -ec 'until systemctl is-active --quiet tmp-test-boot.target; do sleep 0.1; done'
    systemctl show -p Wants --value tmp-test-boot.target | grep -Fwq "$setup"
    relation=Requires
    discarded=$setup
    if test "$kind" = tmpfiles-cycle-optional; then
        relation=Wants
        if test -e /run/tmp-test-done; then
            systemctl is-active --quiet "$setup"
            test "$(systemctl show -p Job "$setup")" = Job=
            discarded=$peers
        fi
    elif test "$kind" = tmpfiles-cycle-device; then
        systemctl show -p Requires --value "$setup" | grep -Fwq dev-tmpmissing.device
        systemctl show -p After --value "$setup" | grep -Fwq dev-tmpmissing.device
        test "$(systemctl show -p ActiveState --value dev-tmpmissing.device)" = inactive
        test "$(systemctl show -p Job dev-tmpmissing.device)" = Job=
    fi
    cycle_start=$setup
    if test "$kind" = tmpfiles-cycle-child; then
        cycle_start=tmp-test-child.service
        systemctl show -p Requires --value "$setup" | grep -Fwq "$cycle_start"
        check_discarded "$cycle_start"
    fi
    previous=$cycle_start
    for peer in $peers; do
        if test "$kind" = tmpfiles-cycle-pair; then
            systemctl show -p Requires --value "$setup" | grep -Fwq "$peer"
            direct=$(systemctl show -p Wants -p Requires --value tmp-test-boot.target)
            if echo "$direct" | grep -Fwq "$peer"; then exit 1; fi
            check_discarded "$peer"
        else
            if test "$peer" != "$discarded"; then systemctl is-active --quiet "$peer"; fi
            systemctl show -p "$relation" --value tmp-test-boot.target | grep -Fwq "$peer"
        fi
        systemctl show -p After --value "$peer" | grep -Fwq "$previous"
        previous=$peer
    done
    systemctl show -p After --value "$cycle_start" | grep -Fwq "$previous"
    check_discarded "$discarded"
    # Only a discarded setup job can justify a missing initial stamp.
    if test "$kind" = mount-cycle-ancestor; then
        systemctl show -p Wants --value "$setup" | grep -Fwq tmp.mount
        check_discarded tmp.mount
        test "$phase" = "done"
        echo "discarded parent pruned tmp.mount"
    elif test "$discarded" = "$setup"; then
        test "$phase" = pending
        phase=skipped
    else
        test "$phase" = "done"
    fi
    echo "ordering cycle discarded $discarded" ;;
esac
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
                    test "$mounted_at_write" = yes
                    expect_unmounted=false
                    winner=tmp.mount
                    discarded=tmp-test-conflict.service
                else
                    winner=tmp-test-conflict.service
                    discarded=tmp.mount
                fi
                test "$(systemctl show -p ActiveState --value "$winner")" = active
                test "$(systemctl show -p Job "$winner")" = Job=
                check_discarded "$discarded" ;;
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
test "$phase" = "done" || test "$phase" = skipped

#!/bin/sh
set -eu
kind=$(cat /etc/tmp-readiness-case)
if test "$kind" = immediate; then
    # Check the unrelated job is actually in progress, even on a restore.
    test "$(systemctl show -p ActiveState --value tmp-test-unrelated.service)" = activating
    test ! -e /run/tmp-test-unrelated-done
fi

tmp_mounted() {
    awk '$5=="/tmp" && / - tmpfs / {seen=1} END {exit !seen}' /proc/self/mountinfo
}

setup_done() {
    if test "$kind" = mount-only; then
        tmp_mounted
    else
        # The fixture's tmpfiles ExecStartPost writes this stamp.
        test -e /run/tmp-test-done
    fi
}

phase=pending
if setup_done; then phase="done"; fi
marker=/tmp/test-"$1"
printf '%s\n' "$1" >"$marker"
test "$(cat "$marker")" = "$1"
echo "first write succeeded: phase=$phase"
test "$(cat /proc/1/comm)" = systemd
# On an unfixed build, wait for the race to play out before reporting failure.
remaining=45
until setup_done; do
    test "$remaining" -gt 0 || exit 1
    sleep 1
    remaining=$((remaining - 1))
done
if test "$kind" = mount; then tmp_mounted; fi
test "$(cat "$marker")" = "$1"
test "$phase" = "done"

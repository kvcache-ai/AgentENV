#!/bin/sh
set -eu
# This stamp is written by ExecStartPost in the fixture, never by the runtime.
phase=pending
if test -e /run/tmp-test-done; then phase="done"; fi
marker=/tmp/test-"$1"
printf '%s\n' "$1" >"$marker"
test "$(cat "$marker")" = "$1"
echo "first write succeeded: phase=$phase"
test "$(cat /proc/1/comm)" = systemd
# On an unfixed build, wait for the race to play out before reporting failure.
timeout 45 sh -c 'until test -e /run/tmp-test-done; do sleep 1; done'
if test "$(cat /etc/tmp-readiness-case)" = mount; then
    awk '$5=="/tmp" && / - tmpfs / {seen=1} END {exit !seen}' /proc/self/mountinfo
fi
test "$(cat "$marker")" = "$1"
test "$phase" = "done"

#!/usr/bin/env bash
# Exercise the guest probe with synthetic proc files. No VM or privileges needed.
set -eu
probe=$(dirname "$0")/../../../src/sandbox/envd/wait_for_tmp_setup.sh
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
sed -e 's|/proc/1/cmdline|./argv|g' -e 's|/proc/cmdline|./kernel|g' \
    -e 's|/etc/agentenv/wait-for-systemd|./marker|g' \
    -e 's|"[$]bb" readlink|mock_busybox readlink|g' \
    -e 's|"[$]bb" sleep|mock_busybox sleep|g' \
    -e 's|"[$]bb" sed|mock_busybox sed|g' \
    -e 's|"[$]bb" awk|mock_busybox awk|g' "$probe" >"$work/probe.sh"
cd "$work"

mock_busybox() {
    case "$1" in
        readlink) echo "$exe" ;;
        sleep) mv next argv || exit 2 ;;
        *) "$@" ;;
    esac
}

# Only the default target wants the broken mount. Selecting any other
# target must leave that unit alone.
systemctl() {
    case "$3" in
        Id) printf 'Id=tmp.mount\nLoadState=%s\nActiveState=inactive\nJob=\nId=systemd-tmpfiles-setup.service\nActiveState=active\nJob=\n' "${mount_state:-error}" ;;
        ConditionResult)
            if [[ -z ${scenario:-} ]]; then return 42; fi
            echo ConditionTimestampMonotonic=0 ;;
        Requires)
            case "${!#}" in
                tmp.mount)
                    printf 'Id=tmp.mount\nActiveState=inactive\nWantedBy=default.target\n'
                    if [[ $scenario == peer-* ]]; then echo Conflicts=peer.service; fi
                    if [[ $scenario == child-* ]]; then echo 'Requires=other.service parent.service'; fi ;;
                parent.service)
                    printf 'Id=other.service\nActiveState=active\n\nId=parent.service\nActiveState=inactive\nBindsTo=child.service\n' ;;
                child.service)
                    printf 'Id=child.service\nRequires=parent.service\nBefore=helper.service\nAfter=helper.service\n'
                    case "$scenario" in
                        child-active) echo ActiveState=active ;;
                        child-pending) printf 'ActiveState=inactive\nJob=42\n' ;;
                        child-finished) printf 'ActiveState=inactive\nInactiveExitTimestampMonotonic=123\n' ;;
                        *) echo ActiveState=inactive ;;
                    esac ;;
                *) exit 2 ;;
            esac ;;
        ActiveState)
            if [[ ${!#} == peer.service ]]; then
                if [[ ! -e queried ]]; then
                    touch queried
                    printf 'ActiveState=inactive\nJob=42\n'
                elif [[ $scenario == peer-finished ]]; then
                    printf 'ActiveState=inactive\nInactiveExitTimestampMonotonic=123\n'
                else
                    echo "ActiveState=${scenario#peer-}"
                fi
            else
                echo "$3" >>queries
                echo ActiveState=inactive
                if [[ ${!#} == tmp.mount && $scenario == wide ]]; then
                    printf 'Requires=%s\nAfter=%s\n' "$children" "$children"
                fi
            fi ;;
        LoadState)
            echo "Id=$7"
            echo "$7" >selected
            if [[ $7 == missing.target ]]; then echo LoadState=not-found; else echo LoadState=loaded; fi ;;
        -p)
            case "$4" in
                JobType) return 1 ;;
                Requires,BindsTo)
                    if [[ $6 == default.target ]]; then
                        echo helper.service
                        if [[ $scenario == child-mandatory ]]; then echo child.service; fi
                    fi ;;
                RequiredBy,*) if [[ $scenario == wide ]]; then echo default.target; fi ;;
                Id) echo "$6" >selected; echo "$6" ;;
                WantedBy,*)
                    if [[ $6 == peer.service || -n ${scenario:-} ]]; then
                        echo default.target
                    elif [[ $6 == tmp.mount ]]; then
                        printf '%s\n' '"prepare\\x2dtmp.service"'
                    elif [[ $6 == 'prepare\x2dtmp.service' ]]; then
                        echo default.target
                    elif [[ $6 != default.target ]]; then
                        exit 2
                    fi ;;
                *) exit 2 ;;
            esac ;;
        *) exit 2 ;;
    esac
}

# A sourced probe under || inherits Bash's disabled errexit.
export -f mock_busybox systemctl
export exe
run_probe() { bash ./probe.sh; }

exe=/agentenv/bin/busybox
printf '%s\0' "$exe" sh /agentenv/pivot-init >argv
printf '%s\0' "$exe" sh -c 'test -f /agentenv/pivot-init && sleep 3600' >next
run_probe
test ! -e next
printf '%s\0' /bin/sh -c true /agentenv/pivot-init >argv
run_probe

exe=/usr/lib/systemd/systemd
check_target() {
    local expected=$1 result=0
    echo "$2" >kernel
    shift 2
    printf '%s\0' "${argv0-$exe}" "$@" >argv
    : >selected
    run_probe 2>error || result=$?
    test "$(cat selected)" = "$expected"
    if [[ $expected == default.target ]]; then
        test "$result" = 1
        grep -Fxq 'tmp.mount failed to load: error' error
    else
        test "$result" = 0
    fi
}
check_target default.target 'quiet rd.rescue -- single'
exe='/usr/lib/systemd/systemd (deleted)' check_target default.target quiet
for alias in rescue single s S 1; do check_target rescue.target "systemd.unit=default.target $alias"; done
for alias in emergency -b; do check_target emergency.target "single $alias"; done
for level in 2 3 4 5; do check_target "runlevel$level.target" "$level"; done
check_target default.target 'emergency systemd.unit=default.target'
check_target custom.target single --unit=custom.target
argv0=-- check_target custom.target quiet --unit=custom.target
argv0=--unit=ignored.target check_target default.target quiet
check_target custom.target emergency --unit custom.target -- --unit=ignored.target
check_target rescue.target 'systemd.unit="rescue.target"'
check_target default.target "systemd.unit='default.target' param='quiet single emergency'"
check_target default.target '"systemd.unit=default.target"'
check_target custom.target 'systemd.unit="rescue.target"' --unit=custom.target
check_target rescue.target 'systemd.unit=missing.target'
check_target rescue.target quiet --unit=missing.target

# A failed outcome query must abort the child before it examines dependencies.
export mount_state=loaded
printf '%s\0' "$exe" >argv
echo quiet >kernel
result=0
run_probe || result=$?
test "$result" = 42

# The job object can disappear between the unit and JobType queries.
scenario=peer-active run_probe
test -e queried
rm queried
scenario=peer-finished run_probe
rm queried
result=0
scenario=peer-inactive run_probe 2>error || result=$?
test "$result" = 1
grep -Fxq 'tmp.mount failed to become active' error

# A cycle can discard a required descendant and transitively its requester.
scenario=child-cycle run_probe
for state in active pending finished mandatory; do
    result=0
    scenario=child-"$state" run_probe 2>error || result=$?
    test "$result" = 1
    grep -Fxq 'tmp.mount failed to become active' error
done

# Once failure is known, a wide tree must not spawn a process per child.
children=$(printf 'child%s.service ' {1..80})
: >queries
result=0
scenario=wide children="$children" run_probe 2>error || result=$?
test "$result" = 1
test "$(head -n1 error)" = 'tmp.mount failed to become active'
test "$(wc -l <queries)" -eq 16

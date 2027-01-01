#!/usr/bin/env bash
# Exercise the guest probe with synthetic proc files. No VM or privileges needed.
set -eu
probe=$(dirname "$0")/../../../src/sandbox/envd/wait_for_tmp_setup.sh
work=$(mktemp -d)
[[ $work == /* ]] || work=$PWD/$work
trap 'rm -rf "$work"' EXIT
sed -e 's|/proc/1/cmdline|./argv|g' -e 's|/proc/cmdline|./kernel|g' \
    -e 's|/etc/agentenv/wait-for-systemd|./marker|g' \
    -e 's|"[$]bb" readlink|mock_busybox readlink|g' \
    -e 's|"[$]bb" sleep|mock_busybox sleep|g' \
    -e 's|"[$]bb" sed|mock_busybox sed|g' \
    -e 's|"[$]bb" awk|mock_busybox awk|g' "$probe" >"$work/probe.sh"
cd "$work"

# Exercise real exec limits without starting a system manager. The 800
# names alone exceed Linux's 128 KiB argument budget with a 512 KiB stack.
(
    set -f
    sed -n '/^show_many() {$/,/^}$/p' probe.sh >many.sh
    # shellcheck disable=SC1091
    . ./many.sh
    # Called by the extracted show_many function.
    # shellcheck disable=SC2329
    systemctl() {
        [[ $1 == show && $2 == -p && $3 == Id && $4 == -- ]] || return 2
        shift 4
        /bin/echo "$@" || return 3
        if [[ $1 == "$failed_first" ]]; then return 42; fi
    }
    units=()
    for i in {1..800}; do
        printf -v unit 'node%0200d.service' "$i"
        units+=("$unit")
    done
    if [[ $OSTYPE == linux* ]]; then ulimit -S -s 512; fi
    failed_first=
    show_many -p Id -- "${units[@]}" >records
    test "$(grep -c '^$' records)" -eq 6
    printf '%s\n' "${units[@]}" >expected
    tr ' ' '\n' <records | sed '/^$/d' >actual
    cmp expected actual
    failed_first=${units[128]}
    result=0
    show_many -p Id -- "${units[@]}" >partial || result=$?
    test "$result" = 42
    cmp records partial
)

mock_busybox() {
    case "$1" in
        readlink)
            if [[ -e handed_off ]]; then echo /usr/lib/systemd/systemd; else echo "$exe"; fi ;;
        sleep)
            if [[ -e marker ]]; then
                [[ ! -e handed_off ]] || exit 2
                touch handed_off
            elif [[ ${scenario:-} == reload ]]; then
                [[ ! -e reloaded ]] || exit 2
                touch reloaded
            elif [[ ${scenario:-} == maintenance ]]; then
                [[ $(wc -l <samples) -le 2 ]] || exit 2
            elif [[ ${scenario:-} == lookup-* ]]; then
                [[ $(wc -l <attempts) -lt 4 ]] || exit 2
            elif [[ ${scenario:-} == verify ]]; then
                [[ $(cat polls) -lt 5 ]] || exit 2
            elif [[ ${scenario:-} == recover-* || ${scenario:-} == upgrade-* || ${scenario:-} == vanished-* ]]; then
                [[ ! -e waited ]] || exit 2
                touch waited
            elif [[ ${scenario:-} == stale-* ]]; then
                [[ -e observed && ! -e waited ]] || exit 2
                touch waited
            else
                mv next argv || exit 2
            fi ;;
        *) "$@" ;;
    esac
}

# Only the default target wants the broken mount. Selecting any other
# target must leave that unit alone.
systemctl() {
    case "${scenario:-}" in
        cycle-*|conflict-*) echo "$*" >>calls ;;
        wide) echo "${FUNCNAME[*]}: $*" >>calls ;;
    esac
    if [[ ${scenario:-} == lookup-* ]]; then
        case "$3" in
            Id)
                echo poll >>attempts
                if [[ -e refreshed ]]; then
                    printf 'Id=tmp.mount\nActiveState=active\nJob=\n'
                else
                    printf 'Id=tmp.mount\nActiveState=failed\nJob=42\n'
                fi
                printf 'Id=systemd-tmpfiles-setup.service\nActiveState=active\nJob=\n'
                return ;;
            -p)
                case "$4" in
                    JobType)
                        [[ $scenario != lookup-empty ]] || return 0
                        echo 'Access denied' >&2
                        return 1 ;;
                    Job)
                        [[ $6 == tmp.mount ]] || return 2
                        touch refreshed
                        if [[ $scenario != lookup-gone ]]; then echo 42; fi
                        return 0 ;;
                esac ;;
        esac
    fi
    if [[ ${scenario:-} == vanished-* ]]; then
        case "$3" in
            Id)
                printf 'Id=tmp.mount\nLoadState=loaded\n'
                if [[ ! -e waited ]]; then
                    printf 'ActiveState=inactive\nJob=45\n'
                elif [[ $scenario == vanished-next ]]; then
                    printf 'ActiveState=inactive\nJob=46\n'
                elif [[ $scenario == vanished-active ]]; then
                    printf 'ActiveState=active\nJob=\n'
                else
                    printf 'ActiveState=inactive\nJob=\n'
                fi
                printf 'Id=systemd-tmpfiles-setup.service\nActiveState=active\nJob=\n'
                return ;;
            ConditionResult)
                if [[ $scenario == vanished-skipped ]]; then
                    printf 'ConditionTimestampMonotonic=123\nConditionResult=no\n'
                fi
                return 0 ;;
            -p)
                case "$4" in
                    JobType)
                        [[ $scenario == vanished-next && $6 == 46 ]] || return 1
                        touch verified_next
                        echo verify-active
                        return ;;
                    WantedBy,*) return 0 ;;
                    Conflicts,ConflictedBy)
                        case "$scenario" in
                            vanished-stop) echo helper.service ;;
                            vanished-unrelated) echo unrelated.service ;;
                        esac
                        return ;;
                    RequisiteOf) if [[ $scenario == vanished-verify ]]; then echo default.target; fi; return 0 ;;
                esac ;;
        esac
    fi
    if [[ ${scenario:-} == recover-* || ${scenario:-} == upgrade-* ]]; then
        case "$3" in
            Id)
                echo Id=tmp.mount
                echo LoadState=loaded
                if [[ -e waited || -e upgraded && $scenario == upgrade-outcome ]]; then
                    printf 'ActiveState=active\nJob=\n'
                    if [[ $scenario == upgrade-* && -e upgraded ]]; then touch upgrade_complete; fi
                elif [[ $scenario == upgrade-* ]]; then
                    printf 'ActiveState=inactive\nJob=42\n'
                elif [[ $scenario == recover-other ]]; then
                    printf 'ActiveState=failed\nJob=\n'
                elif [[ $scenario == recover-restart ]]; then
                    printf 'Job=42\nActiveState=failed\n'
                else
                    printf 'ActiveState=failed\nJob=42\n'
                fi
                printf 'Id=systemd-tmpfiles-setup.service\nActiveState=active\n'
                if [[ $scenario == recover-other ]]; then echo Job=43; else echo Job=; fi
                return ;;
            ConditionResult) printf 'ActiveState=inactive\nJob=42\n'; return ;;
            -p)
                case "$4" in
                    JobType)
                        case "$scenario" in
                            upgrade-*)
                                if [[ ! -e verified ]]; then touch verified; echo verify-active
                                else touch upgraded; echo start; fi ;;
                            recover-unknown) return 1 ;;
                            recover-other) echo start ;;
                            *) echo "${scenario#recover-}" ;;
                        esac
                        return ;;
                    WantedBy,*) if [[ $scenario == upgrade-validated ]]; then return 0; fi ;;
                esac ;;
        esac
    fi
    if [[ ${scenario:-} == verify ]]; then
        local poll other=
        poll=$(cat polls)
        case "$3" in
            Id)
                poll=$((poll + 1))
                echo "$poll" >polls
                if [[ $poll == 3 || $poll == 4 ]]; then other=43; fi
                printf 'Id=tmp.mount\nLoadState=loaded\nActiveState=inactive\nJob=42\n'
                printf 'Id=systemd-tmpfiles-setup.service\nActiveState=active\nJob=%s\n' "$other"
                return ;;
            -p)
                case "$4" in
                    JobType)
                        echo "$6" >>lookups
                        case "$6:$poll" in
                            42:1) return 1 ;;
                            42:2) return 0 ;;
                            42:*) echo verify-active ;;
                            43:*) echo restart ;;
                        esac
                        return ;;
                    WantedBy,*) return 0 ;;
                esac ;;
        esac
    fi
    case "$3" in
        Id)
            local mount_active=inactive mount_job='' setup_active=active
            if [[ ${scenario:-} == maintenance ]]; then
                echo poll >>samples
                setup_active=maintenance
                if [[ $(wc -l <samples) -gt 2 ]]; then setup_active=inactive; fi
                printf 'Id=tmp.mount\nLoadState=loaded\nActiveState=active\nJob=\n'
                printf 'Id=systemd-tmpfiles-setup.service\nLoadState=loaded\nActiveState=%s\nJob=\n' "$setup_active"
                return
            elif [[ ${scenario:-} == reload ]]; then
                mount_active=active
                if [[ -e reloaded ]]; then touch active_again; else setup_active=reloading; fi
            elif [[ ${scenario:-} == transition-* ]]; then
                if [[ -s samples ]]; then mount_active=active; fi
                echo poll >>samples
            elif [[ ( ${scenario:-} == stale-active || ${scenario:-} == stale-absent ) && ! -e queued ]]; then
                # Queue a mount after systemctl sampled the first unit.
                if [[ $scenario == stale-active ]]; then
                    mount_active=active
                else
                    local mount_state=not-found
                fi
                touch queued
            elif [[ ${scenario:-} == stale-* && -e queued ]]; then
                touch observed
                if [[ -e waited ]]; then
                    mount_active=active
                elif [[ $scenario != stale-setup ]]; then
                    mount_job=44
                else
                    setup_active=activating
                fi
            fi
            printf 'Id=tmp.mount\nLoadState=%s\nActiveState=%s\nJob=%s\n' "${mount_state:-error}" "$mount_active" "$mount_job"
            printf 'Id=systemd-tmpfiles-setup.service\nActiveState=%s\nJob=\n' "$setup_active" ;;
        ConditionResult)
            if [[ -z ${scenario:-} ]]; then return 42; fi
            case "$scenario" in
                transition-active) printf 'ActiveState=active\nJob=\n' ;;
                transition-job) printf 'ActiveState=inactive\nJob=44\n' ;;
                *) echo ConditionTimestampMonotonic=0 ;;
            esac ;;
        Requires)
            case "${!#}" in
                shared.target)
                    [[ $scenario == orphan-* ]] || exit 2
                    printf 'Id=shared.target\nLoadState=loaded\nActiveState=inactive\nWantedBy=default.target\nAfter=tmp.mount\nBefore=tmp.mount\n'
                    if [[ $scenario == orphan-started ]]; then echo InactiveExitTimestampMonotonic=123; fi ;;
                first.target|second.target)
                    printf 'Id=%s\nActiveState=inactive\nWantedBy=default.target\n' "${!#}"
                    if [[ $scenario == shared-open && ${!#} == second.target ]]; then return 0; fi
                    if [[ $scenario == shared-optional ]]; then echo Conflicts=wide80.service
                    else echo ConflictedBy=helper.service; fi ;;
                loop.service)
                    printf 'Id=loop.service\nBefore=tmp.mount\n'
                    if [[ $scenario != branch-linear ]]; then echo After=tmp.mount; fi
                    case "$scenario" in
                        branch-missing) printf 'LoadState=not-found\nActiveState=inactive\n' ;;
                        branch-failed) printf 'LoadState=loaded\nActiveState=failed\n' ;;
                        *) printf 'LoadState=loaded\nActiveState=inactive\n' ;;
                    esac ;;
                tmp.mount)
                    if [[ $scenario == orphan-* ]]; then
                        printf 'Id=tmp.mount\nLoadState=loaded\nActiveState=inactive\nAfter=shared.target\nBefore=shared.target\n'
                        if [[ $scenario == orphan-independent ]]; then echo WantedBy=shared.target default.target
                        else echo WantedBy=shared.target; fi
                        if [[ $scenario == orphan-mandatory ]]; then echo RequiredBy=default.target; fi
                        return
                    fi
                    if [[ $scenario == branch-* ]]; then
                        printf 'Id=tmp.mount\nWantedBy=default.target\nLoadState=loaded\nActiveState=inactive\nAfter=loop.service\n'
                        if [[ $scenario != branch-linear ]]; then echo Before=loop.service; fi
                        if [[ $scenario != branch-wants ]]; then echo Requires=loop.service; fi
                        if [[ $scenario == branch-started ]]; then echo InactiveExitTimestampMonotonic=123; fi
                        return
                    fi
                    if [[ $scenario == shared-* ]]; then
                        printf 'Id=tmp.mount\nActiveState=inactive\nWantedBy=first.target second.target\n'
                        return
                    fi
                    printf 'Id=tmp.mount\nActiveState=inactive\nWantedBy=default.target\n'
                    if [[ $scenario == peer-* ]]; then echo Conflicts=peer.service; fi
                    if [[ $scenario == conflict-* ]]; then
                        printf 'Conflicts=%s\n' "$peers"
                        if [[ $scenario == conflict-cycle ]]; then
                            printf 'Before=helper.service\nAfter=helper.service\n'
                        fi
                    fi
                    if [[ $scenario == cycle-* ]]; then
                        printf 'Before=wide80.service\nAfter=%s\n' "$peers"
                    fi
                    if [[ $scenario == child-* ]]; then echo 'Requires=other.service parent.service'; fi ;;
                parent.service)
                    printf 'Id=other.service\nActiveState=active\n\nId=parent.service\nActiveState=inactive\nBindsTo=child.service\n' ;;
                child.service)
                    printf 'Id=child.service\nRequires=parent.service\nBefore=helper.service\nAfter=helper.service\n'
                    case "$scenario" in
                        child-active) echo ActiveState=active ;;
                        child-start|child-restart|child-verify-active|child-stop|child-query-*) printf 'ActiveState=inactive\nJob=42\n' ;;
                        child-finished) printf 'ActiveState=inactive\nInactiveExitTimestampMonotonic=123\n' ;;
                        *) echo ActiveState=inactive ;;
                    esac ;;
                *) exit 2 ;;
            esac ;;
        ActiveState)
            if [[ ${!#} == wide*.service ]]; then
                for name in "$@"; do
                    [[ $name == wide*.service ]] || continue
                    printf 'Id=%s\n' "$name"
                    case "$name:$scenario" in
                        wide80.service:conflict-active|wide80.service:conflict-unrelated) echo ActiveState=active ;;
                        *:conflict-*|wide80.service:cycle-idle) echo ActiveState=inactive ;;
                        wide80.service:cycle-job) printf 'ActiveState=inactive\nJob=41\n' ;;
                        *) echo ActiveState=active ;;
                    esac
                    echo
                done
            elif [[ ${!#} == child.service && $scenario == child-query-* ]]; then
                printf 'Id=child.service\nActiveState=inactive\n'
                if [[ $scenario == child-query-gone ]]; then echo Job=; else echo Job=42; fi
            elif [[ ${!#} == peer.service ]]; then
                echo Id=peer.service
                if [[ $scenario == peer-skipped || $scenario == peer-unevaluated ]]; then
                    [[ "$*" == *ConditionTimestampMonotonic* && "$*" == *ConditionResult* ]] || return 2
                    echo ActiveState=inactive
                    echo ConditionResult=no
                    if [[ $scenario == peer-skipped ]]; then
                        echo ConditionTimestampMonotonic=123
                    else
                        echo ConditionTimestampMonotonic=0
                    fi
                elif [[ $scenario == peer-inactive && -e queried ]]; then
                    touch refreshed
                    printf 'ActiveState=inactive\nJob=\n'
                elif [[ $scenario == peer-unresolved || ! -e queried ]]; then
                    touch queried
                    printf 'ActiveState=inactive\nJob=42\n'
                elif [[ $scenario == peer-finished ]]; then
                    printf 'ActiveState=inactive\nInactiveExitTimestampMonotonic=123\n'
                else
                    echo "ActiveState=${scenario#peer-}"
                fi
            else
                echo "${!#}" >>queries
                echo ActiveState=inactive
                if [[ ${!#} == tmp.mount && $scenario == wide ]]; then
                    printf 'Requires=%s\nAfter=%s\n' "$children" "$children"
                fi
            fi ;;
        JobType)
            if [[ $scenario == child-* && ${!#} == 42 ]]; then
                case "$scenario" in
                    child-query-error|child-query-gone) return 1 ;;
                    child-query-empty) return 0 ;;
                    child-query-retry)
                        if [[ ! -e first_lookup ]]; then touch first_lookup; return 1; fi
                        touch retried
                        printf 'JobType=verify-active\nId=42\n'
                        return ;;
                esac
                printf 'JobType=%s\nId=42\n' "${scenario#child-}"
                return
            fi
            [[ ${!#} == 41 ]] || return 1
            printf 'JobType=start\nId=41\n' ;;
        LoadState)
            echo "Id=$7"
            echo "$7" >selected
            if [[ ${scenario:-} == orphan-* ]]; then
                if [[ $scenario == orphan-isolate ]]; then echo AllowIsolate=yes; else echo AllowIsolate=no; fi
            fi
            case "$7" in
                missing.target|runlevel*.target) echo LoadState=not-found ;;
                *) echo LoadState=loaded ;;
            esac ;;
        -p)
            case "$4" in
                JobType)
                    [[ ( ${scenario:-} == stale-* || ${scenario:-} == transition-job ) && $6 == 44 ]] || return 1
                    if [[ $scenario == transition-job ]]; then touch transition_lookup; fi
                    echo start ;;
                After) ;;
                Wants,Requires,BindsTo,Upholds)
                    if [[ $6 == default.target ]]; then
                        echo shared.target
                        if [[ $scenario == orphan-independent || $scenario == orphan-mandatory ]]; then echo tmp.mount; fi
                    elif [[ $6 == shared.target ]]; then
                        if [[ $scenario == orphan-* ]]; then
                            echo tmp.mount
                        elif [[ $scenario == branch-* ]]; then
                            echo tmp.mount loop.service
                        elif [[ $scenario == shared-optional ]]; then
                            echo wide80.service
                        elif [[ $scenario == vanished-* ]]; then
                            echo helper.service
                        elif [[ $scenario == peer-* ]]; then
                            echo peer.service
                        elif [[ $scenario == cycle-unrelated || $scenario == conflict-unrelated ]]; then
                            echo "${peers%wide80.service }"
                        else
                            echo "$peers"
                        fi
                    fi ;;
                Requires,BindsTo)
                    if [[ $6 == default.target ]]; then
                        echo helper.service
                        if [[ $scenario == orphan-mandatory ]]; then echo tmp.mount; fi
                        if [[ $scenario == conflict-mandatory ]]; then echo wide80.service; fi
                        if [[ $scenario == child-mandatory ]]; then echo child.service; fi
                    fi ;;
                RequiredBy,*) if [[ $scenario == wide ]]; then echo default.target; fi ;;
                Id) echo "$6" >selected; echo "$6" ;;
                WantedBy,*)
                    if [[ ${scenario:-} == orphan-* && $6 == tmp.mount ]]; then
                        echo shared.target
                    elif [[ ${scenario:-} == maintenance ]]; then
                        return 0
                    elif [[ ${scenario:-} == stale-* && $6 == tmp.mount ]]; then
                        touch queued
                    elif [[ $6 == peer.service || -n ${scenario:-} ]]; then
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
run_probe() {
    if command -v timeout >/dev/null; then
        timeout -k 5 30 bash ./probe.sh
    else
        # macOS lacks timeout. Preserve the exported mocks and child exit status.
        python3 -c 'import os, signal; signal.alarm(30); os.execlp("bash", "bash", "./probe.sh")'
    fi
}

exe=/agentenv/bin/busybox
printf '%s\0' "$exe" sh /agentenv/pivot-init >argv
printf '%s\0' "$exe" sh -c 'test -f /agentenv/pivot-init && sleep 3600' >next
run_probe
test ! -e next
printf '%s\0' /bin/sh -c true /agentenv/pivot-init >argv
run_probe
test ! -e selected

# Only a marked wrapper must wait for the handoff and check the boot graph.
touch marker
echo quiet >kernel
result=0
run_probe 2>error || result=$?
test -e handed_off
test "$(cat selected)" = default.target
test "$result" = 1
grep -Fxq 'tmp.mount failed to load: error' error
rm marker handed_off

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
for alias in rescue single -s s S 1; do check_target rescue.target "systemd.unit=default.target $alias"; done
for alias in emergency -b; do check_target emergency.target "single $alias"; done
# Minimal guests need not install the runlevelN.target compatibility links.
for level in 2 3 4; do check_target multi-user.target "$level"; done
check_target graphical.target 5
check_target rescue.target 'systemd.unit=runlevel3.target'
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
check_target default.target 'systemd.unit=multi-user'
check_target custom.target 'systemd.unit=custom.target systemd.unit=multi-user'
check_target rescue.target quiet --unit=multi-user
check_target rescue.target quiet --unit multi-user
check_target multi-user.service quiet --unit=multi-user.service

# A failed outcome query must abort the child before it examines dependencies.
export mount_state=loaded
printf '%s\0' "$exe" >argv
# An invalid kernel override leaves the default target's cancelled mount visible.
echo systemd.unit=multi-user >kernel
result=0
scenario=suffixless run_probe 2>error || result=$?
test "$result" = 1
grep -Fxq 'tmp.mount failed to become active' error
echo quiet >kernel
result=0
run_probe || result=$?
test "$result" = 42

# A self-initiated reload has no Job, but can still modify /tmp.
scenario=reload run_probe
test -e active_again

# Two identical jobless samples during systemctl clean are not terminal.
: >samples
scenario=maintenance run_probe
test "$(wc -l <samples)" -eq 4

# A follow-up job can start or finish during the boot dependency walk.
for state in active job; do
    : >samples
    scenario=transition-"$state" run_probe
    if [[ $state == job ]]; then test -e transition_lookup; fi
    test "$(wc -l <samples)" -eq 3 # Initial sample and two active reads.
done

# Either unit can change during the graph walk or between the two unit
# reads even when no walk is needed. Keep the change pending until sleep.
for state in active absent mount setup; do
    scenario=stale-"$state" run_probe
    test -e waited
    rm queued observed waited
done

# Retry failed and empty JobType lookups. A verify-active job may outlive
# a real restart, which still blocks readiness until it clears.
echo 0 >polls
scenario=verify run_probe
test "$(cat polls)" = 6 # Five polls and a final snapshot after the walk.
test "$(cat lookups)" = "$(printf '%s\n' 42 42 42 43 42 42 42)"

# A persistent lookup error must not hide a failed unit until the host timeout.
for state in denied empty gone; do
    : >attempts
    result=0
    scenario=lookup-"$state" run_probe 2>error || result=$?
    test -e refreshed
    rm refreshed
    if [[ $state == gone ]]; then
        test "$result" = 0
    else
        test "$result" = 1
        test "$(wc -l <attempts)" -eq 3
        grep -Fq 'cannot determine JobType for tmp.mount job 42' error
        if [[ $state == denied ]]; then grep -Fq 'Access denied' error; fi
    fi
done

# Job 42 changes type during either the outcome or final state query.
for state in validated outcome; do
    scenario=upgrade-"$state" run_probe
    test -e upgraded
    test -e upgrade_complete
    rm verified upgraded upgrade_complete
    if [[ $state == validated ]]; then
        test -e waited
        rm waited
    else
        test ! -e waited
    fi
done

# A failed unit can recover behind its own pending start, in either field order.
for state in start restart unknown; do
    scenario=recover-"$state" run_probe
    test -e waited
    rm waited
done
for state in stop verify-active other; do
    result=0
    scenario=recover-"$state" run_probe 2>error || result=$?
    test "$result" = 1
    grep -Fxq 'tmp.mount failed during boot' error
    test ! -e waited
done

# A job outside the boot graph can vanish before its type is available.
for state in cancelled active skipped verify next; do
    result=0
    scenario=vanished-"$state" run_probe 2>error || result=$?
    test -e waited
    rm waited
    # Resolving verification 46 must not erase unresolved start candidate 45.
    if [[ $state == next ]]; then test -e verified_next; fi
    if [[ $state == cancelled || $state == next ]]; then
        test "$result" = 1
        grep -Fxq 'tmp.mount failed to become active' error
    else
        test "$result" = 0
    fi
done

# The job object can disappear between the unit and JobType queries.
scenario=peer-active run_probe
test -e queried
rm queried
scenario=peer-finished run_probe
rm queried
# An unresolved job alone cannot establish a winning conflict.
for state in inactive unresolved; do
    result=0
    scenario=peer-"$state" run_probe 2>error || result=$?
    test "$result" = 1
    grep -Fxq 'tmp.mount failed to become active' error
    if [[ $state == inactive ]]; then test -e refreshed; rm refreshed; fi
    rm queried
done

# A late first poll may see only a completed condition check.
scenario=peer-skipped run_probe
result=0
scenario=peer-unevaluated run_probe 2>error || result=$?
test "$result" = 1
grep -Fxq 'tmp.mount failed to become active' error

# Dropping the only requester can orphan its wanted mount before the first poll.
scenario=orphan-cycle run_probe
for state in isolate independent started mandatory; do
    result=0
    scenario=orphan-"$state" run_probe 2>error || result=$?
    test "$result" = 1
    grep -Fxq 'tmp.mount failed to become active' error
done

# A wanted unit and the job it requires can both disappear in one cycle.
scenario=branch-cycle run_probe
for state in linear wants started failed missing; do
    result=0
    scenario=branch-"$state" run_probe 2>error || result=$?
    test "$result" = 1
    grep -Fxq 'tmp.mount failed to become active' error
done

# A cycle can discard a required descendant and transitively its requester.
scenario=child-cycle run_probe
scenario=child-verify-active run_probe
scenario=child-stop run_probe
# A missing job type is inconclusive until the job disappears or resolves.
scenario=child-query-gone run_probe
scenario=child-query-retry run_probe
test -e retried
for state in active start restart finished mandatory query-error query-empty; do
    result=0
    scenario=child-"$state" run_probe 2>error || result=$?
    test "$result" = 1
    grep -Fxq 'tmp.mount failed to become active' error
done

# Once failure is known, a wide tree must not spawn a process per child.
children=$(printf 'child%s.service ' {1..80})
: >calls
: >queries
result=0
scenario=wide children="$children" run_probe 2>error || result=$?
test "$result" = 1
test "$(head -n1 error)" = 'tmp.mount failed to become active'
grep -Eq '^child[0-9]+[.]service$' queries
# Count every diagnostic call, including helpers, but exclude readiness polling.
diagnostics=$(grep -c ' check_dependencies ' calls)
test "$diagnostics" -le 16

# A wide ordering frontier shares a single target walk and status query.
peers=$(printf 'wide%s.service ' {1..80})
for state in active job idle unrelated; do
    : >calls
    result=0
    scenario=cycle-"$state" peers="$peers" run_probe 2>error || result=$?
    case "$state" in
        active|job) test "$result" = 0 ;;
        *) test "$result" = 1; grep -Fxq 'tmp.mount failed to become active' error ;;
    esac
    grep -q 'wide1.service' calls
    test "$(wc -l <calls)" -le 16
done

# Distinct conflicts should not each trigger a reverse graph walk.
for state in active mandatory cycle idle unrelated; do
    : >calls
    result=0
    scenario=conflict-"$state" peers="$peers" run_probe 2>error || result=$?
    case "$state" in
        active|mandatory|cycle) test "$result" = 0 ;;
        *) test "$result" = 1; grep -Fxq 'tmp.mount failed to become active' error ;;
    esac
    test "$(wc -l <calls)" -le 16
done

# Both paths must be cut even when the same conflict wins twice.
scenario=shared-mandatory run_probe
scenario=shared-optional run_probe
result=0
scenario=shared-open run_probe 2>error || result=$?
test "$result" = 1
grep -Fxq 'tmp.mount failed to become active' error

# Only a selected conflict can explain a vanished stop.
scenario=vanished-stop run_probe
rm waited
result=0
scenario=vanished-unrelated run_probe 2>error || result=$?
test "$result" = 1
grep -Fxq 'tmp.mount failed to become active' error

# envd can start before pivot-init execs the image init. Identify the script
# rather than BusyBox itself, which can also be the final /bin/sh.
set -eu
bb=/agentenv/bin/busybox
while :; do
    cmdline=$("$bb" tr '\000' ' ' </proc/1/cmdline)
    case " $cmdline " in
        *" /agentenv/pivot-init "*) "$bb" sleep 0.05 ;;
        *) break ;;
    esac
done
# Only the image knows whether a wrapper will eventually exec systemd.
# The host readiness deadline also bounds this handoff.
while :; do
    init=$("$bb" readlink /proc/1/exe) || {
        echo "cannot identify guest PID 1" >&2
        exit 1
    }
    case "$init" in
        */systemd) break ;;
    esac
    [ -f /etc/agentenv/wait-for-systemd ] || exit 0
    "$bb" sleep 0.05
done

# PID 1 handles queries after queuing the boot transaction. Inactive units
# can still have a queued Job. Don't pull in absent or masked units, or wait
# for unrelated boot jobs. The host bounds the entire probe, including IPC.
PATH=/usr/bin:/bin
command -v systemctl >/dev/null || { echo "systemd is PID 1 but systemctl is missing" >&2; exit 1; }
# A failed ordered Requires= or BindsTo= prerequisite can cancel a job. The
# dependent can remain inactive, including at several levels of the chain.
# Walk only inactive units, once per name. Unit lists are space separated.
set -f
check_dependencies() {
    root=$1
    seen=
    while [ "$#" -gt 0 ]; do
        dep=$1
        shift
        case " $seen " in *" $dep "*) continue ;; esac
        seen="$seen $dep"
        details=$(systemctl show -p ActiveState -p LoadState -p Requires -p BindsTo -p After -- "$dep")
        requires=
        after=
        active=
        while IFS= read -r field; do
            case "$field" in
                LoadState=masked|LoadState=not-found)
                    # Top-level setup units are optional, ordered dependencies are not.
                    if [ "$dep" != "$root" ]; then
                        echo "$root dependency $dep failed ($field)" >&2
                        exit 1
                    fi ;;
                ActiveState=failed|LoadState=bad-setting|LoadState=error)
                    echo "$root dependency $dep failed ($field)" >&2
                    exit 1 ;;
                ActiveState=*) active=${field#ActiveState=} ;;
                Requires=*|BindsTo=*) requires="$requires ${field#*=}" ;;
                After=*) after=${field#After=} ;;
            esac
        done <<EOF_DEP
$details
EOF_DEP
        [ "$active" = inactive ] || continue
        for required in $requires; do
            case " $after " in *" $required "*) set -- "$@" "$required" ;; esac
        done
    done
}

while :; do
    if state=$(LC_ALL=C systemctl show -p Id -p Job -p ActiveState -p LoadState \
        tmp.mount systemd-tmpfiles-setup.service 2>&1); then
        pending=false
        loaded=
        inactive=
        states=0
        jobs=0
        while IFS= read -r line; do
            case "$line" in
                Id=*) unit=${line#Id=} ;;
                LoadState=loaded) loaded="$loaded $unit" ;;
                LoadState=error|LoadState=bad-setting)
                    echo "$unit failed to load: ${line#LoadState=}" >&2
                    exit 1 ;;
                Job=*) jobs=$((jobs + 1))
                    if [ "$line" != Job= ]; then pending=true; fi ;;
                ActiveState=failed)
                    echo "$unit failed during boot" >&2
                    exit 1 ;;
                ActiveState=*) states=$((states + 1))
                    if [ "$line" = ActiveState=inactive ]; then inactive="$inactive $unit"; fi
                    if [ "$line" = ActiveState=activating ]; then pending=true; fi ;;
            esac
        done <<EOF_STATE
$state
EOF_STATE
        if [ "$states" -eq 2 ] && [ "$jobs" -eq 2 ] && [ "$pending" = false ]; then
            for unit in $inactive; do
                case " $loaded " in *" $unit "*) check_dependencies "$unit" ;; esac
            done
            exit 0
        fi
    else
        # PID 1 may have exec'd systemd before its bus socket is listening.
        case "$state" in
            *"Failed to connect to "*bus*": No such file or directory"*|\
            *"Failed to connect to "*bus*": Connection refused"*|\
            *"System has not been booted with systemd as init system"*) ;;
            *) printf 'systemctl show failed: %s\n' "$state" >&2; exit 1 ;;
        esac
    fi
    "$bb" sleep 0.1
done

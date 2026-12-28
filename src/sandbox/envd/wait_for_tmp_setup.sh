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
while :; do
    if state=$(LC_ALL=C systemctl show -p Id -p Job -p ActiveState \
        -p LoadState -p Requires -p After \
        tmp.mount systemd-tmpfiles-setup.service 2>&1); then
        pending=false
        mount_loaded=false
        mount_inactive=false
        requires=
        after=
        states=0
        jobs=0
        while IFS= read -r line; do
            case "$line" in
                Id=*) unit=${line#Id=} ;;
                LoadState=loaded) if [ "$unit" = tmp.mount ]; then mount_loaded=true; fi ;;
                Requires=*) if [ "$unit" = tmp.mount ]; then requires=${line#Requires=}; fi ;;
                After=*) if [ "$unit" = tmp.mount ]; then after=${line#After=}; fi ;;
                Job=*) jobs=$((jobs + 1))
                    if [ "$line" != Job= ]; then pending=true; fi ;;
                ActiveState=failed)
                    echo "$unit failed during boot" >&2
                    exit 1 ;;
                ActiveState=*) states=$((states + 1))
                    if [ "$unit" = tmp.mount ] && [ "$line" = ActiveState=inactive ]; then
                        mount_inactive=true
                    fi
                    if [ "$line" = ActiveState=activating ]; then pending=true; fi ;;
            esac
        done <<EOF_STATE
$state
EOF_STATE
        if [ "$states" -eq 2 ] && [ "$jobs" -eq 2 ] && [ "$pending" = false ]; then
            # A failed Requires= ordered before the mount cancels its job
            # without ever putting tmp.mount itself in the failed state.
            if [ "$mount_loaded" = true ] && [ "$mount_inactive" = true ]; then
                set -f
                for dep in $requires; do
                    case " $after " in
                        *" $dep "*)
                            status=$(systemctl show -p ActiveState --value -- "$dep")
                            if [ "$status" = failed ]; then
                                echo "tmp.mount dependency $dep failed" >&2
                                exit 1
                            fi ;;
                    esac
                done
            fi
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

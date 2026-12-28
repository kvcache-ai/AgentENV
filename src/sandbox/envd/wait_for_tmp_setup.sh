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
init=$("$bb" readlink /proc/1/exe) || {
    echo "cannot identify guest PID 1" >&2
    exit 1
}
case "$init" in
    */systemd) ;;
    *) exit 0 ;;
esac

# PID 1 handles queries after queuing the boot transaction. Inactive units
# can still have a queued Job. Don't pull in absent or masked units, or wait
# for unrelated boot jobs. The host bounds the entire probe, including IPC.
PATH=/usr/bin:/bin
command -v systemctl >/dev/null || { echo "systemd is PID 1 but systemctl is missing" >&2; exit 1; }
while :; do
    if state=$(LC_ALL=C systemctl show -p Id -p Job -p ActiveState \
        tmp.mount systemd-tmpfiles-setup.service 2>&1); then
        pending=false
        states=0
        jobs=0
        while IFS= read -r line; do
            case "$line" in
                Id=*) unit=${line#Id=} ;;
                Job=*) jobs=$((jobs + 1))
                    if [ "$line" != Job= ]; then pending=true; fi ;;
                ActiveState=failed)
                    echo "$unit failed during boot" >&2
                    exit 1 ;;
                ActiveState=*) states=$((states + 1))
                    if [ "$line" = ActiveState=activating ]; then pending=true; fi ;;
            esac
        done <<EOF_STATE
$state
EOF_STATE
        if [ "$states" -eq 2 ] && [ "$jobs" -eq 2 ] && [ "$pending" = false ]; then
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

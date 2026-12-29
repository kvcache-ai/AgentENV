# envd can start before pivot-init execs the image init. Match the shebang
# invocation, not a literal mention of the script in the final init's argv.
set -eu
bb=/agentenv/bin/busybox
# shellcheck disable=SC3045
while {
    IFS= read -r -d '' interpreter && [ "$interpreter" = "$bb" ] &&
    IFS= read -r -d '' applet && [ "$applet" = sh ] &&
    IFS= read -r -d '' script && [ "$script" = /agentenv/pivot-init ]
} </proc/1/cmdline; do
    "$bb" sleep 0.05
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
# Querying a disabled unit can load it even when it had no boot job.
# A cancelled job may already be gone on the first poll. In that case
# check whether the boot target actually pulls in the unit.
boot_jobs=
checked_jobs=
requested_at_boot() {
    case " $boot_jobs " in *" $1 "*) return 0 ;; esac
    target=default.target
    # systemd unquotes kernel words but keeps literal backslashes. Preserve
    # spaces inside a value so e.g. param="quiet single" is not a runlevel.
    # shellcheck disable=SC2016
    words=$("$bb" awk '{
        for (i = 1; i <= length($0); i++) {
            c = substr($0, i, 1)
            if (quote != "") {
                if (c == quote) quote = ""
                else word = word c
            } else if (c == "\"" || c == "\047") quote = c
            else if (c ~ /[[:space:]]/) { if (word != "") print word; word = "" }
            else word = word c
        }
        if (word != "") print word
    }' /proc/cmdline) || exit 1
    while IFS= read -r arg; do
        case "$arg" in
            --) break ;;
            systemd.unit=?*) target=${arg#systemd.unit=} ;;
            emergency|-b) target=emergency.target ;;
            rescue|single|s|S|1) target=rescue.target ;;
            2|3|4|5) target=runlevel$arg.target ;;
        esac
    done <<EOF_KERNEL
$words
EOF_KERNEL
    # systemd parses its own argv after the kernel command line. Read it
    # after the wrapper handoff and preserve argument boundaries (BusyBox ash).
    unit_arg=no
    # argv[0] is chosen by the caller and is never an option.
    first=true
    # shellcheck disable=SC3045
    while IFS= read -r -d '' arg; do
        if "$first"; then first=false; continue; fi
        if [ "$unit_arg" = yes ]; then
            target=$arg
            unit_arg=no
            continue
        fi
        case "$arg" in
            --) break ;;
            --unit) unit_arg=yes ;;
            --unit=?*) target=${arg#--unit=} ;;
        esac
    done </proc/1/cmdline
    # list-dependencies includes Requisite=, which only checks state.
    # Walk reverse start dependencies one level per query, deduplicating
    # cycles. Resolve aliases such as default.target to the canonical ID.
    info=$(systemctl show -p LoadState -p Id -- "$target") || exit 1
    load=
    while IFS= read -r field; do
        case "$field" in
            Id=*) target=${field#Id=} ;;
            LoadState=*) load=${field#LoadState=} ;;
        esac
    done <<EOF_TARGET
$info
EOF_TARGET
    # Outside the initrd, systemd falls back to rescue.target if the
    # requested boot unit cannot be loaded (including default.target).
    case "$load" in
        not-found|masked|error|bad-setting)
            target=$(systemctl show --value -p Id -- rescue.target) || exit 1 ;;
    esac
    reaches_target WantedBy,RequiredBy,BoundBy,UpheldBy "$1"
}

reaches_target() {
    edges=$1
    shift
    for candidate in "$@"; do
        if [ "$candidate" = "$target" ]; then return 0; fi
    done
    seen=" $* "
    while [ "$#" -gt 0 ]; do
        parents=$(systemctl show --value -p "$edges" -- "$@") || exit 1
        set --
        for parent in $parents; do
            if [ "$parent" = "$target" ]; then return 0; fi
            case "$seen" in *" $parent "*) continue ;; esac
            seen="$seen$parent "
            set -- "$@" "$parent"
        done
    done
    return 1
}

# A conflict can discard a whole optional branch before dispatch, leaving
# its Wants edges intact. Only excuse a missed start if every path back to
# the boot target is cut. Never excuse an observed or mandatory start.
dropped_by_conflict() {
    visited=
    checked_conflicts=
    cut=false
    while [ "$#" -gt 0 ]; do
        node=$1
        shift
        case " $visited " in *" $node "*) continue ;; esac
        visited="$visited $node"
        if branch_conflicts "$node"; then
            cut=true
            continue
        fi
        upstream=$(systemctl show --value -p WantedBy,RequiredBy,BoundBy,UpheldBy -- "$node") || exit 1
        for requester in $upstream; do
            if [ "$requester" = "$target" ]; then return 1; fi
            set -- "$@" "$requester"
        done
    done
    "$cut"
}

# A conflicting Requires= or BindsTo= job also invalidates its requester.
# Unlike runtime failure propagation, transaction conflicts need no After=.
branch_conflicts() {
    required_seen=" $* "
    while [ "$#" -gt 0 ]; do
        links=$(systemctl show -p Requires -p BindsTo -p Conflicts -p ConflictedBy -- "$@") || exit 1
        set --
        while IFS= read -r link; do
            case "$link" in
                Requires=*|BindsTo=*)
                    for child in ${link#*=}; do
                        case "$required_seen" in *" $child "*) continue ;; esac
                        required_seen="$required_seen$child "
                        set -- "$@" "$child"
                    done ;;
                Conflicts=*|ConflictedBy=*)
                    if winning_conflict "${link#*=}"; then return 0; fi ;;
            esac
        done <<EOF_LINKS
$links
EOF_LINKS
    done
    return 1
}

# An optional peer must have survived the transaction. Its job may
# still be queued or have finished already.
has_start_evidence() {
    details=$(systemctl show -p ActiveState -p Job -p InactiveExitTimestampMonotonic \
        -- "$1") || exit 1
    while IFS= read -r field; do
        case "$field" in
            ActiveState=active|ActiveState=activating|ActiveState=reloading) return 0 ;;
            InactiveExitTimestampMonotonic=[1-9]*) return 0 ;;
            Job=[1-9]*)
                kind=$(systemctl show --value -p JobType -- "${field#Job=}" 2>/dev/null) || continue
                case "$kind" in start|restart) return 0 ;; esac ;;
        esac
    done <<EOF_EVIDENCE
$details
EOF_EVIDENCE
    return 1
}

winning_conflict() {
    # A required conflict wins. Between two optional jobs, require
    # evidence that systemd actually selected the conflicting unit.
    for conflict in $1; do
        case " $checked_conflicts " in *" $conflict "*) continue ;; esac
        if reaches_target RequiredBy,BoundBy "$conflict"; then return 0; fi
        if reaches_target WantedBy,RequiredBy,BoundBy,UpheldBy "$conflict" &&
            has_start_evidence "$conflict"; then return 0; fi
        checked_conflicts="$checked_conflicts $conflict"
    done
    return 1
}

# systemctl quotes list entries containing escaped unit names and doubles
# their backslashes. Keep the literal \xNN in names passed back to systemctl.
unit_names() {
    case "$1" in
        *'"'*) printf '%s\n' "$1" | "$bb" sed 's/"//g; s/\\\\/\\/g' ;;
        *) printf '%s\n' "$1" ;;
    esac
}

# An ordering cycle can force systemd to drop setup if all other jobs
# are mandatory or demonstrably survived. Ordering alone pulls in no jobs.
dropped_by_ordering_cycle() {
    [ -n "$orders_before" ] && [ -n "$orders_after" ] || return 1
    mandatory=" $target "
    set -- "$target"
    while [ "$#" -gt 0 ]; do
        children=$(systemctl show --value -p Requires,BindsTo -- "$@") || exit 1
        children=$(unit_names "$children") || exit 1
        set --
        for child in $children; do
            case "$mandatory" in *" $child "*) continue ;; esac
            mandatory="$mandatory$child "
            set -- "$@" "$child"
        done
    done

    # Walk backwards through prerequisites, not every service ordered
    # after tmpfiles. Query each predecessor at most once.
    orders_before=$(unit_names "$orders_before") || exit 1
    predecessors=$orders_after
    visited=" $unit "
    while :; do
        predecessors=$(unit_names "$predecessors") || exit 1
        set --
        for peer in $predecessors; do
            case "$visited" in *" $peer "*) continue ;; esac
            visited="$visited$peer "
            case "$mandatory" in
                *" $peer "*) ;;
                *)
                    has_start_evidence "$peer" || continue
                    reaches_target WantedBy,RequiredBy,BoundBy,UpheldBy "$peer" || continue ;;
            esac
            case " $orders_before " in *" $peer "*) return 0 ;; esac
            set -- "$@" "$peer"
        done
        [ "$#" -gt 0 ] || return 1
        predecessors=$(systemctl show --value -p After -- "$@") || exit 1
    done
}

check_dependencies() {
    root=$1
    seen=
    while [ "$#" -gt 0 ]; do
        dep=$1
        shift
        case " $seen " in *" $dep "*) continue ;; esac
        seen="$seen $dep"
        details=$(systemctl show -p ActiveState -p LoadState -p Requires -p BindsTo \
            -p Requisite -p After -- "$dep")
        requires=
        requisite=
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
                Requisite=*) requisite=${field#Requisite=} ;;
                After=*) after=${field#After=} ;;
            esac
        done <<EOF_DEP
$details
EOF_DEP
        [ "$active" = inactive ] || continue
        # A timed-out device stays inactive. A successful oneshot service
        # can also be inactive, so don't apply this rule to all Requires=.
        case "$dep" in
            *.device) echo "$root dependency $dep failed (inactive device)" >&2; exit 1 ;;
        esac
        for required in $requisite; do
            case " $after " in
                *" $required "*)
                    if ! systemctl is-active --quiet -- "$required"; then
                        echo "$root dependency $required failed (unmet Requisite)" >&2
                        exit 1
                    fi ;;
            esac
        done
        for required in $requires; do
            case " $after " in *" $required "*) set -- "$@" "$required" ;; esac
        done
    done
}

while :; do
    if state=$(LC_ALL=C systemctl show -p Id -p Job -p ActiveState -p LoadState \
        tmp.mount systemd-tmpfiles-setup.service 2>&1); then
        pending=false
        broken=
        loaded=
        inactive=
        states=0
        jobs=0
        while IFS= read -r line; do
            case "$line" in
                Id=*) unit=${line#Id=} ;;
                LoadState=loaded) loaded="$loaded $unit" ;;
                LoadState=error|LoadState=bad-setting)
                    broken="$broken $unit:${line#LoadState=}" ;;
                Job=*) jobs=$((jobs + 1))
                    if [ "$line" != Job= ]; then
                        pending=true
                        # Requisite= queues verify-active, not a start.
                        # If the job vanishes, fall back to the boot graph.
                        job=${line#Job=}
                        case " $checked_jobs " in *" $job "*) continue ;; esac
                        checked_jobs="$checked_jobs $job"
                        if kind=$(systemctl show --value -p JobType -- "$job" 2>/dev/null); then
                            case "$kind" in start|restart) boot_jobs="$boot_jobs $unit" ;; esac
                        fi
                    fi ;;
                ActiveState=failed)
                    echo "$unit failed during boot" >&2
                    exit 1 ;;
                ActiveState=*) states=$((states + 1))
                    if [ "$line" = ActiveState=inactive ]; then inactive="$inactive $unit"; fi
                    # ExecStopPost can still modify /tmp without a stop job.
                    case "$line" in ActiveState=activating|ActiveState=deactivating) pending=true ;; esac ;;
            esac
        done <<EOF_STATE
$state
EOF_STATE
        if [ "$states" -eq 2 ] && [ "$jobs" -eq 2 ] && [ "$pending" = false ]; then
            for error in $broken; do
                unit=${error%%:*}
                if requested_at_boot "$unit"; then
                    echo "$unit failed to load: ${error#*:}" >&2
                    exit 1
                fi
            done
            for unit in $inactive; do
                case " $loaded " in *" $unit "*) ;; *) continue ;; esac
                requested_at_boot "$unit" || continue
                # ConditionResult defaults to no even when a prerequisite
                # timed out before systemd could evaluate the conditions.
                outcome=$(systemctl show -p ConditionResult -p ConditionTimestampMonotonic \
                    -p RemainAfterExit -p ExecMainStartTimestampMonotonic -p Result -p Before -p After "$unit")
                orders_before=
                orders_after=
                evaluated=false
                skipped=false
                started=false
                transient=false
                result=
                while IFS= read -r field; do
                    case "$field" in
                        Before=*) orders_before=${field#Before=} ;;
                        After=*) orders_after=${field#After=} ;;
                        ConditionTimestampMonotonic=[1-9]*) evaluated=true ;;
                        ConditionResult=no) skipped=true ;;
                        ExecMainStartTimestampMonotonic=[1-9]*) started=true ;;
                        RemainAfterExit=no) transient=true ;;
                        Result=*) result=${field#Result=} ;;
                    esac
                done <<EOF_OUTCOME
$outcome
EOF_OUTCOME
                if "$evaluated" && "$skipped"; then continue; fi
                if [ "$result" = exec-condition ]; then continue; fi
                # An ordered Requisite may have stopped after a successful
                # oneshot. Its current state only helps diagnose a missed start.
                if "$started" && "$transient" && [ "$result" = success ]; then continue; fi
                case " $boot_jobs " in
                    *" $unit "*) ;;
                    *)
                        if ! "$evaluated" && ! "$started" && ! reaches_target RequiredBy,BoundBy "$unit"; then
                            # Dropping a job can also discard its device job.
                            if dropped_by_conflict "$unit" || dropped_by_ordering_cycle; then continue; fi
                        fi ;;
                esac
                check_dependencies "$unit"
                echo "$unit failed to become active" >&2
                exit 1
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

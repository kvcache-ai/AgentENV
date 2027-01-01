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
        */systemd|*/systemd' (deleted)') break ;;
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
# PID 1 needs an explicit unit type. Letting systemctl infer .service
# for a bare name could select an entirely unrelated boot graph.
has_unit_suffix() {
    case "$1" in
        ?*.target|?*.service|?*.socket|?*.device|?*.mount|?*.automount|\
        ?*.swap|?*.timer|?*.path|?*.slice|?*.scope) return 0 ;;
        *) return 1 ;;
    esac
}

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
            systemd.unit=?*)
                # Invalid kernel overrides leave the previous choice intact.
                candidate=${arg#systemd.unit=}
                if has_unit_suffix "$candidate"; then target=$candidate; fi ;;
            emergency|-b) target=emergency.target ;;
            rescue|single|-s|s|S|1) target=rescue.target ;;
            # systemd's runlevel_to_target maps numbers directly, even
            # when the image overrides the runlevelN.target symlinks.
            2|3|4) target=multi-user.target ;;
            5) target=graphical.target ;;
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
            --unit=*) target=${arg#--unit=} ;;
        esac
    done </proc/1/cmdline
    # In contrast, --unit is passed straight to the loader. Failure
    # outside the initrd selects rescue.target.
    has_unit_suffix "$target" || target=rescue.target
    # list-dependencies includes Requisite=, which only checks state.
    # Walk reverse start dependencies one level per query, deduplicating
    # cycles. Resolve aliases such as default.target to the canonical ID.
    info=$(systemctl show -p LoadState -p Id,AllowIsolate -- "$target") || exit 1
    load=
    isolate=yes
    while IFS= read -r field; do
        case "$field" in
            Id=*) target=${field#Id=} ;;
            AllowIsolate=*) isolate=${field#AllowIsolate=} ;;
            LoadState=*) load=${field#LoadState=} ;;
        esac
    done <<EOF_TARGET
$info
EOF_TARGET
    # Outside the initrd, systemd falls back to rescue.target if the
    # requested boot unit cannot be loaded (including default.target).
    case "$load" in
        not-found|masked|error|bad-setting)
            isolate=yes
            target=$(systemctl show --value -p Id -- rescue.target) || exit 1 ;;
    esac
    reaches_target WantedBy,RequiredBy,BoundBy,UpheldBy "$1"
}

# A unit name is at most 255 bytes. Limit each exec to 32 KiB of names
# including terminators, even with a small guest stack. Callers collect
# the whole level before traversing any of its children.
show_many() {
    if [ "$#" -le 128 ]; then
        systemctl show "$@"
        return
    fi
    flags=
    while [ "$1" != -- ]; do
        flags="$flags $1"
        shift
    done
    shift
    batch='' count=0 status=0
    for name do
        if [ "$count" -eq 128 ]; then
            # Only fixed options and space-free systemd names or job IDs.
            # Globbing is disabled. Keep blank lines between unit records.
            # shellcheck disable=SC2086
            systemctl show $flags -- $batch || status=$?
            echo
            batch='' count=0
        fi
        batch="$batch $name"
        count=$((count + 1))
    done
    # A vanished job must not hide results from the remaining batches.
    # shellcheck disable=SC2086
    systemctl show $flags -- $batch || status=$?
    return "$status"
}

# systemctl quotes list entries containing escaped unit names and doubles
# their backslashes. Keep the literal \xNN in names passed back to systemctl.
show_dependencies() {
    properties=$(show_many "$@") || return "$?"
    case "$properties" in
        *'"'*) printf '%s\n' "$properties" | "$bb" sed 's/"//g; s/\\\\/\\/g' ;;
        *) printf '%s\n' "$properties" ;;
    esac
}

reaches_target() {
    edges=$1
    shift
    for candidate in "$@"; do
        if [ "$candidate" = "$target" ]; then return 0; fi
    done
    seen=" $* "
    while [ "$#" -gt 0 ]; do
        parents=$(show_dependencies --value -p "$edges" -- "$@") || exit 1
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

# Conflicts and ordering cycles can discard an optional branch, leaving
# its Wants edges intact. Only excuse a missed start if every path back to
# the boot target is cut. Never excuse an observed or mandatory start.
dropped_at_boot() {
    requesters_seen=
    orphan_edges=
    reset_conflicts
    cut=false
    while [ "$#" -gt 0 ]; do
        node=$1
        shift
        case " $requesters_seen " in *" $node "*) continue ;; esac
        requesters_seen="$requesters_seen $node"
        upstream=
        if branch_conflicts "$node"; then
            cut=true
            continue
        fi
        for requester in $upstream; do
            if [ "$requester" = "$target" ]; then return 1; fi
            set -- "$@" "$requester"
        done
    done
    "$cut"
}

# Outside isolate mode systemd garbage-collects jobs orphaned by cycle
# breaking. Remember a never-dispatched child only for its sole reachable
# requester, so an unrelated idle ordering peer cannot explain a missed start.
remember_orphan() {
    [ "$isolate" = no ] && [ "$branch_unit" = "$node" ] && "$branch_loaded" || return 0
    [ -n "$orders_before" ] && [ -n "$orders_after" ] || return 0
    boot_closure reachable
    sole=
    for parent in $parents; do
        case "$reachable" in *" $parent "*) ;; *) continue ;; esac
        if [ -n "$sole" ] && [ "$sole" != "$parent" ]; then return 0; fi
        sole=$parent
    done
    if [ -n "$sole" ] && [ "$sole" != "$target" ]; then
        orphan_edges="$orphan_edges $sole|$node"
    fi
}

# Losing a Requires= or BindsTo= job to a conflict or ordering cycle also
# invalidates its requester. Batch each level, keeping evidence per unit.
branch_conflicts() {
    required_seen=" $* "
    idle_required=
    while [ "$#" -gt 0 ]; do
        links=$(show_dependencies -p Requires -p BindsTo -p Conflicts -p ConflictedBy \
            -p WantedBy,RequiredBy,BoundBy,UpheldBy -p Id,Before,After,ActiveState,Job,LoadState \
            -p InactiveExitTimestampMonotonic,ConditionTimestampMonotonic \
            -- "$@") || exit 1
        set --
        # Verification and stop jobs do not prove the unit was started.
        # Resolve pending jobs together before walking this level.
        branch_protected=$boot_jobs
        case "$links" in
            *Job=[1-9]*)
                find_started_peers --records "$links"
                # An unresolved job prevents declaring this unit discarded,
                # but cannot prove that it won a conflict.
                branch_protected="$branch_protected $started_peers $unresolved_peers" ;;
        esac
        # systemctl separates units with a blank line. Add one for the last.
        branch_unit='' parents='' required_units='' conflicts='' orders_before='' orders_after=''
        dispatched=false branch_loaded=false
        while IFS= read -r link; do
            case "$link" in
                Id=*) branch_unit=${link#Id=} ;;
                WantedBy=*|RequiredBy=*|BoundBy=*|UpheldBy=*) parents="$parents ${link#*=}" ;;
                Requires=*|BindsTo=*) required_units="$required_units ${link#*=}" ;;
                Conflicts=*|ConflictedBy=*) conflicts="$conflicts ${link#*=}" ;;
                Before=*) orders_before=${link#Before=} ;;
                After=*) orders_after=${link#After=} ;;
                LoadState=loaded) branch_loaded=true ;;
                ActiveState=inactive) ;;
                ActiveState=*|InactiveExitTimestampMonotonic=[1-9]*|ConditionTimestampMonotonic=[1-9]*) dispatched=true ;;
                '')
                    if [ "$branch_unit" = "$node" ]; then upstream=$parents; fi
                    case " $branch_protected " in *" $branch_unit "*) dispatched=true ;; esac
                    if ! "$dispatched"; then
                        if winning_conflict "$conflicts" || dropped_by_ordering_cycle; then return 0; fi
                        remember_orphan
                        # If a cycle removes this entire branch, its last
                        # member can still trace the cycle through earlier
                        # unstarted members of the same Requires/BindsTo walk.
                        if "$branch_loaded"; then idle_required="$idle_required $branch_unit"; fi
                        for child in $required_units; do
                            case "$required_seen" in *" $child "*) continue ;; esac
                            required_seen="$required_seen$child "
                            set -- "$@" "$child"
                        done
                    fi
                    branch_unit='' parents='' required_units='' conflicts='' orders_before='' orders_after=''
                    dispatched=false branch_loaded=false ;;
            esac
        done <<EOF_LINKS
$links

EOF_LINKS
    done
    return 1
}

# Batch evidence for a whole ordering frontier. A short-lived job may
# vanish between calls, so refresh only peers with a missing job once.
find_started_peers() {
    started_peers=
    for attempt in first retry; do
        if [ "$1" = --records ]; then
            details=$2
        else
            details=$(show_many -p ActiveState -p Job -p InactiveExitTimestampMonotonic \
                -p ConditionTimestampMonotonic -p ConditionResult -p Id -- "$@") || exit 1
        fi
        set --
        pending_peers=
        peer_id='' peer_job='' peer_started=false peer_evaluated=false peer_skipped=false
        while IFS= read -r field; do
            case "$field" in
                Id=*) peer_id=${field#Id=} ;;
                ActiveState=active|ActiveState=activating|ActiveState=reloading|InactiveExitTimestampMonotonic=[1-9]*)
                    peer_started=true ;;
                ConditionTimestampMonotonic=[1-9]*) peer_evaluated=true ;;
                ConditionResult=no) peer_skipped=true ;;
                Job=[1-9]*) peer_job=${field#Job=} ;;
                '')
                    # A skipped start may never leave inactive.
                    if "$peer_started" || { "$peer_evaluated" && "$peer_skipped"; }; then
                        started_peers="$started_peers $peer_id"
                    elif [ -n "$peer_job" ]; then
                        pending_peers="$pending_peers $peer_job:$peer_id"
                        set -- "$@" "$peer_job"
                    fi
                    peer_id='' peer_job='' peer_started=false peer_evaluated=false peer_skipped=false ;;
            esac
        done <<EOF_EVIDENCE
$details

EOF_EVIDENCE
        [ "$#" -gt 0 ] || break
        # Match by job ID, since some records may have disappeared.
        details=$(show_many -p JobType -p Id -- "$@" 2>/dev/null) || :
        types='' peer_job='' peer_kind=''
        while IFS= read -r field; do
            case "$field" in
                Id=*) peer_job=${field#Id=} ;;
                JobType=*) peer_kind=${field#JobType=} ;;
                '')
                    if [ -n "$peer_kind" ]; then types="$types $peer_job:$peer_kind "; fi
                    peer_job='' peer_kind='' ;;
            esac
        done <<EOF_TYPES
$details

EOF_TYPES
        set --
        for entry in $pending_peers; do
            peer_job=${entry%%:*}
            case "$types" in
                *" $peer_job:start "*|*" $peer_job:restart "*) started_peers="$started_peers ${entry#*:}" ;;
                *" $peer_job:"*) ;;
                *) set -- "$@" "${entry#*:}" ;;
            esac
        done
        [ "$attempt" = first ] && [ "$#" -gt 0 ] || break
    done
    # Only peers still awaiting a job type after the refresh remain.
    unresolved_peers="$*"
}

reset_conflicts() {
    mandatory=
    reachable=
    checked_conflicts=
    winning_peers=
}

winning_conflict() {
    # A required conflict wins. Between two optional jobs, require
    # evidence that systemd actually selected the conflicting unit.
    candidates=
    for conflict in $1; do
        boot_closure mandatory
        case "$mandatory $winning_peers " in *" $conflict "*) return 0 ;; esac
        case " $checked_conflicts " in *" $conflict "*) continue ;; esac
        candidates="$candidates $conflict"
    done
    [ -n "$candidates" ] || return 1
    checked_conflicts="$checked_conflicts $candidates"
    boot_closure reachable
    set --
    for conflict in $candidates; do
        case "$reachable" in *" $conflict "*) set -- "$@" "$conflict" ;; esac
    done
    [ "$#" -gt 0 ] || return 1
    find_started_peers "$@"
    winning_peers="$winning_peers $started_peers"
    [ -n "$started_peers" ]
}

# Each forward closure is shared by all branches of this boot graph.
boot_closure() {
    scope=$1
    case "$scope" in
        mandatory) [ -z "$mandatory" ] || return 0; edges=Requires,BindsTo ;;
        reachable) [ -z "$reachable" ] || return 0; edges=Wants,Requires,BindsTo,Upholds ;;
    esac
    closure=" $target "
    set -- "$target"
    while [ "$#" -gt 0 ]; do
        children=$(show_dependencies --value -p "$edges" -- "$@") || exit 1
        set --
        for child in $children; do
            case "$closure" in *" $child "*) continue ;; esac
            closure="$closure$child "
            set -- "$@" "$child"
        done
    done
    case "$scope" in
        mandatory) mandatory=$closure ;;
        reachable) reachable=$closure ;;
    esac
}

# Ordering alone pulls in no jobs. Include children that would be
# orphaned if this particular requester were removed.
dropped_by_ordering_cycle() {
    [ -n "$orders_before" ] && [ -n "$orders_after" ] || return 1
    boot_closure mandatory
    case "$mandatory" in *" $branch_unit "*) return 1 ;; esac
    required_peers=$mandatory
    if "$branch_loaded"; then
        required_peers="$required_peers$idle_required "
        for edge in $orphan_edges; do
            if [ "${edge%|*}" = "$branch_unit" ]; then required_peers="$required_peers${edge#*|} "; fi
        done
    fi
    # Walk backwards through prerequisites, not every service ordered
    # after tmpfiles. Query each predecessor at most once.
    predecessors=$orders_after
    visited=" $branch_unit "
    while :; do
        set --
        optional=
        for peer in $predecessors; do
            case "$visited" in *" $peer "*) continue ;; esac
            visited="$visited$peer "
            case "$required_peers" in
                *" $peer "*) ;;
                *)
                    boot_closure reachable
                    case "$reachable" in *" $peer "*) optional="$optional $peer" ;; esac
                    continue ;;
            esac
            case " $orders_before " in *" $peer "*) return 0 ;; esac
            set -- "$@" "$peer"
        done
        if [ -n "$optional" ]; then
            # shellcheck disable=SC2086
            find_started_peers $optional
            for peer in $started_peers; do
                case " $orders_before " in *" $peer "*) return 0 ;; esac
                set -- "$@" "$peer"
            done
        fi
        [ "$#" -gt 0 ] || return 1
        predecessors=$(show_dependencies --value -p After -- "$@") || exit 1
    done
}

check_dependencies() {
    root=$1
    # The setup failure is already known. Limit best-effort diagnosis,
    # including Requisite checks, to 16 additional systemctl calls.
    remaining=16
    seen=
    while [ "$#" -gt 0 ]; do
        dep=$1
        shift
        case " $seen " in *" $dep "*) continue ;; esac
        [ "$remaining" -gt 0 ] || return 0
        remaining=$((remaining - 1))
        seen="$seen $dep"
        details=$(show_dependencies -p ActiveState -p LoadState -p Requires -p BindsTo \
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
                    [ "$remaining" -gt 0 ] || return 0
                    remaining=$((remaining - 1))
                    if ! systemctl is-active --quiet -- "$required"; then
                        echo "$root dependency $required failed (unmet Requisite)" >&2
                        exit 1
                    fi ;;
            esac
        done
        for required in $requires; do
            [ "$#" -lt "$remaining" ] || break
            case " $after " in *" $required "*) set -- "$@" "$required" ;; esac
        done
    done
}

# A waiting verify-active job can become a start under the same ID.
# Cache only observed starts, which must block readiness until they clear.
start_jobs=
untyped_jobs=
known_jobs=
observe_job() {
    case " $start_jobs " in *" $1 "*) kind=start; return ;; esac
    # A job can disappear between queries. On the third consecutive
    # miss, retain stderr and confirm the unit still owns that job.
    case " $retry_jobs " in
        *" $1 "*)
            kind=$(systemctl show --value -p JobType -- "$1") || kind=
            if [ -z "$kind" ]; then
                current=$(systemctl show --value -p Job -- "$unit") || exit 1
                if [ "$current" = "$1" ]; then
                    echo "cannot determine JobType for $unit job $1" >&2
                    exit 1
                fi
            fi ;;
        *) kind=$(systemctl show --value -p JobType -- "$1" 2>/dev/null) || kind= ;;
    esac
    # Remember the exact ID. A later successful lookup can still identify
    # it as a verification, but must not clear a different vanished job.
    if [ -z "$kind" ]; then
        missing_jobs="$missing_jobs $1"
        case " $previous_misses " in *" $1 "*) repeated_misses="$repeated_misses $1" ;; esac
        case " $untyped_jobs " in
            *" $unit:$1 "*) ;;
            *) untyped_jobs="$untyped_jobs $unit:$1" ;;
        esac
    else
        case " $known_jobs " in *" $1 "*) ;; *) known_jobs="$known_jobs $1" ;; esac
    fi
    case "$kind" in
        start|restart)
            start_jobs="$start_jobs $1"
            boot_jobs="$boot_jobs $unit" ;;
    esac
}

# Verification alone need not activate a unit. If no type was ever
# observed, check for a boot Requisite before requiring a start outcome.
missed_job() {
    for entry in $untyped_jobs; do
        [ "${entry%:*}" = "$1" ] || continue
        case " $known_jobs " in *" ${entry##*:} "*) continue ;; esac
        verifiers=$(show_dependencies --value -p RequisiteOf -- "$1") || exit 1
        # shellcheck disable=SC2086
        if [ -n "$verifiers" ] && reaches_target WantedBy,RequiredBy,BoundBy,UpheldBy $verifiers; then
            return 1
        fi
        # A boot conflict can enqueue a stop for an otherwise unused unit.
        opponents=$(show_dependencies --value -p Conflicts,ConflictedBy -- "$1") || exit 1
        reset_conflicts
        if winning_conflict "$opponents"; then return 1; fi
        return 0
    done
    return 1
}

validated_state=
missing_jobs=
repeated_misses=
while :; do
    previous_misses=$missing_jobs
    retry_jobs=$repeated_misses
    missing_jobs=
    repeated_misses=
    if state=$(LC_ALL=C systemctl show -p Id -p Job -p ActiveState -p LoadState \
        tmp.mount systemd-tmpfiles-setup.service 2>&1); then
        pending=false
        failed=
        recovering=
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
                        observe_job "${line#Job=}"
                        case "$kind" in
                            start|restart|'') recovering="$recovering $unit" ;;
                        esac
                        if [ "$kind" != verify-active ]; then pending=true; fi
                    fi ;;
                ActiveState=*) states=$((states + 1))
                    case "$line" in
                        ActiveState=failed) failed="$failed $unit" ;;
                        ActiveState=inactive) inactive="$inactive $unit" ;;
                    esac
                    # Stop hooks, reloads and systemctl clean can run without a job.
                    case "$line" in
                        ActiveState=activating|ActiveState=deactivating|ActiveState=reloading|ActiveState=maintenance) pending=true ;;
                    esac ;;
            esac
        done <<EOF_STATE
$state
EOF_STATE
        # ActiveState may precede Job. Only the failed unit's own queued
        # start (or a lookup still in flight) can defer this failure.
        for unit in $failed; do
            case " $recovering " in *" $unit "*) continue ;; esac
            echo "$unit failed during boot" >&2
            exit 1
        done
        if [ "$pending" = false ] && [ "$state" = "$validated_state" ] && [ -n "$state" ]; then exit 0; fi
        validated_state=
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
                if ! requested_at_boot "$unit"; then
                    missed_job "$unit" || continue
                    boot_jobs="$boot_jobs $unit"
                fi
                # ConditionResult defaults to no even when a prerequisite
                # timed out before systemd could evaluate the conditions.
                outcome=$(systemctl show -p ConditionResult -p ConditionTimestampMonotonic \
                    -p RemainAfterExit -p ExecMainStartTimestampMonotonic -p Result -p ActiveState,Job "$unit")
                repoll=false
                evaluated=false
                skipped=false
                started=false
                transient=false
                result=
                while IFS= read -r field; do
                    case "$field" in
                        # The dependency walk can outlive a follow-up start.
                        ActiveState=inactive) ;;
                        ActiveState=*) repoll=true ;;
                        Job=[1-9]*)
                            observe_job "${field#Job=}"
                            if [ "$kind" != verify-active ]; then repoll=true; fi ;;
                        ConditionTimestampMonotonic=[1-9]*) evaluated=true ;;
                        ConditionResult=no) skipped=true ;;
                        ExecMainStartTimestampMonotonic=[1-9]*) started=true ;;
                        RemainAfterExit=no) transient=true ;;
                        Result=*) result=${field#Result=} ;;
                    esac
                done <<EOF_OUTCOME
$outcome
EOF_OUTCOME
                if "$repoll"; then continue 2; fi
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
                            if dropped_at_boot "$unit"; then continue; fi
                        fi ;;
                esac
                echo "$unit failed to become active" >&2
                check_dependencies "$unit"
                exit 1
            done
            # systemctl reads the units separately. A job can appear
            # between reads even without a dependency walk.
            validated_state=$state
            continue
        fi
    else
        validated_state=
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

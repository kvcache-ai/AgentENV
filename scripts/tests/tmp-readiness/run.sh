#!/usr/bin/env bash
# Opt-in on an isolated Linux node with a configured aenv CLI, BuildKit, jq and
# the default 60s readiness budget. Published fixture images remain on the node.
# Run all cases or select a subset: ./run.sh cleanup mount
set -euo pipefail
fixture=$(cd "$(dirname "$0")/fixture" && pwd)
command -v jq >/dev/null || { echo "jq is required for template cleanup" >&2; exit 1; }
prefix="tmp-test-$(od -An -N12 -tx1 /dev/urandom | tr -d '[:space:]')"
sandbox=
template=
failures=0

delete_template() {
  # Alias lookup only sees committed snapshots. The list also includes failed
  # builds. Match this run's random name and delete by ID, never by prefix.
  local id error deadline status
  id=$(timeout -k 5 30 aenv template list --output json | jq -r --arg name "$template" '
    map(select(any(.names[]; split("/")[-1] == $name))) |
    if length > 1 then error("ambiguous test template") else .[0].templateID // empty end
  ') || return 1
  [[ -n "$id" ]] || return 0
  deadline=$((SECONDS + 60))
  while :; do
    if error=$(timeout -k 5 30 aenv template delete "$id" 2>&1); then
      return 0
    else
      status=$?
    fi
    if (( status >= 124 )); then break; fi
    # A CLI timeout can leave the server finishing the build.
    if [[ $error == *"HTTP 404:"* ]]; then return 0; fi
    if [[ $error != *"HTTP 409:"* || $SECONDS -ge $deadline ]]; then break; fi
    sleep 2
  done
  echo "Failed to delete $template ($id, status $status): $error" >&2
  return 1
}

delete_sandbox() {
  local error status=0
  error=$(timeout -k 5 30 aenv delete "$sandbox" 2>&1) || status=$?
  # Expiry already removed the sandbox. Other failures must not prevent
  # template cleanup or abort the remaining cases under set -e.
  if [[ $status -ge 124 || ( $status != 0 && $error != *"HTTP 404:"* ) ]]; then
    echo "FAIL: delete sandbox $sandbox (status $status): $error" >&2
    failures=$((failures + 1))
  fi
  sandbox=
}

cleanup() {
  if [[ -n "$sandbox" ]]; then delete_sandbox; fi
  if [[ -n "$template" ]]; then
    if ! delete_template; then
      echo "FAIL: cleanup for $template" >&2
      failures=$((failures + 1))
    fi
    template=
  fi
}
stderr_file=$(mktemp)
trap 'rm -f "$stderr_file"; cleanup' EXIT

# Detached start may print its ID before timing out. Never delete by a
# substring of a diagnostic, even if it contains a UUID.
remember_sandbox() {
  sandbox=
  if [[ $1 =~ ^[[:xdigit:]]{8}(-[[:xdigit:]]{4}){3}-[[:xdigit:]]{12}$ ]]; then
    sandbox=$1
  fi
}

probe() {
  local mode=$1 last_poll output status=0
  shift
  echo "Testing $*"
  # A readiness regression can block before any guest probe gets to run.
  output=$(timeout -k 5 120 aenv start -d "$@") || status=$?
  remember_sandbox "$output"
  if [[ $status != 0 || -z "$sandbox" ]]; then
    if [[ -n "$sandbox" ]]; then delete_sandbox; fi
    echo "FAIL: could not start $*" >&2
    failures=$((failures + 1))
    return
  fi
  # Check the fixture independently of probe.sh, which selects its own
  # assertions from the image. Keep the first write free of extra RPCs.
  # shellcheck disable=SC2016
  if ! timeout -k 5 90 aenv exec "$sandbox" -- sh /opt/tmp-readiness/probe.sh "$sandbox" "$mode" ||
     ! last_poll=$(timeout -k 5 15 aenv exec "$sandbox" -- sh -ec '
         test "$(cat "/tmp/test-$1")" = "$1"
         actual=$(cat /etc/tmp-readiness-case)
         if test "$actual" != "$2"; then
           echo "Expected fixture $2, got $actual" >&2
           exit 1
         fi
         if test "$2" = gated; then
           if test "$3" != armed; then test ! -e /run/tmp-test-verified; fi
           cat /run/tmp-test-last-poll
         fi
       ' sh "$sandbox" "$kind" "$mode"); then
    echo "FAIL: $*" >&2
    failures=$((failures + 1))
  elif [[ $kind == gated ]]; then
    # Compare guest samples across independent restores. Recreating the
    # stamps after resume would produce different terminal poll times.
    if [[ ! $last_poll =~ ^[1-9][0-9]{18}$ ||
          ( $mode != cold && -n ${previous_poll:-} && $last_poll != "$previous_poll" ) ]]; then
      echo "FAIL: unexpected readiness poll for $* ($last_poll)" >&2
      failures=$((failures + 1))
    fi
    if [[ $mode != cold ]]; then previous_poll=$last_poll; fi
  fi
  delete_sandbox
}

expect_failure() {
  local output status=0 started=$SECONDS elapsed
  output=$(timeout -k 5 120 aenv start -d --cold "$image" 2>"$stderr_file") || status=$?
  elapsed=$((SECONDS - started))
  remember_sandbox "$output"
  if [[ $status == 0 || -n "$sandbox" ]]; then
    cat "$stderr_file" >&2
    echo "FAIL: $kind sandbox became ready" >&2
    failures=$((failures + 1))
    cleanup
    return
  fi
  output+=$'\n'"$(cat "$stderr_file")"
  echo "$output"
  local reason
  case "$kind" in
    failed|tmpfiles-exec-fail) reason="systemd-tmpfiles-setup.service failed during boot" ;;
    mount-failed|mount-chain|mount-binds|mount-indirect|mount-late|custom-target)
      reason="tmp.mount dependency tmp-test-delay.service failed (ActiveState=failed)" ;;
    mount-requisite) reason="tmp.mount dependency tmp-test-delay.service failed (unmet Requisite)" ;;
    mount-queued) reason="tmp.mount failed to become active" ;;
    mount-device) reason="tmp.mount dependency dev-tmpmissing.device failed (inactive device)" ;;
    mount-masked) reason="tmp.mount dependency tmp-test-delay.service failed (LoadState=masked)" ;;
    mount-missing) reason="tmp.mount dependency tmp-test-delay.service failed (LoadState=not-found)" ;;
    tmpfiles-dependency) reason="systemd-tmpfiles-setup.service dependency tmp-test-delay.service failed (ActiveState=failed)" ;;
    tmpfiles-queued) reason="systemd-tmpfiles-setup.service failed to become active" ;;
    bad-mount) reason="tmp.mount failed to load" ;;
    stalled) reason="timed out waiting for guest /tmp setup (configured timeout: 60s, readiness elapsed: " ;;
    query-error) reason="systemctl show failed: Failed to connect to bus: Permission denied" ;;
  esac
  # CLI time includes VM preparation, so only bound it from below.
  if [[ $status -ge 124 || $output != *"$reason"* || $output == *"Invalid unit name"* ]] ||
     [[ $kind == *-queued && $output != *"observed queued job cancellation"* ]] ||
     [[ $kind == stalled && ( $elapsed -lt 50 || ! $output =~ "$reason"([0-9]+)"ms)" ||
        ${BASH_REMATCH[1]} -lt 50000 || ${BASH_REMATCH[1]} -gt 70000 ) ]]; then
    echo "FAIL: expected a bounded guest setup error for $kind" >&2
    failures=$((failures + 1))
  fi
}

pull_template() {
  local status=0 output mode=${1:-restore} previous_poll=""
  local -a args=(--start-cmd '')
  # Register before pull so even a failed build or timeout is cleaned up.
  template=$name
  if [[ $mode == armed ]]; then
    # Check the gate once before snapshotting. Only the completion marker
    # may be polled, so a later restore cannot satisfy this assertion.
    template=$name-build
    args=(--start-cmd 'test -e /run/tmp-test-polled && test -e /run/tmp-test-release && test -e /run/tmp-test-done && touch /run/tmp-test-verified'
          --ready-cmd 'test -e /run/tmp-test-verified')
  fi
  output=$(timeout -k 5 120 aenv pull "$image" --name "$template" "${args[@]}" 2>&1) || status=$?
  echo "$output"
  if [[ $kind == failed ]]; then
    # The CLI streams the specific cause before the final build error.
    if [[ $status == 0 || $status -ge 124 || $output != *"Build failed:"* ||
          $output != *"guest /tmp setup failed: systemd-tmpfiles-setup.service failed during boot"* ]]; then
      echo "FAIL: expected tmpfiles failure during template build" >&2
      failures=$((failures + 1))
    fi
  elif (( status != 0 )); then
    echo "FAIL: could not prepare template $template for $kind" >&2
    failures=$((failures + 1))
  else
    # Fresh boots poll before capture. Restores inherit that completed
    # state and must support the first write without re-running boot checks.
    probe "$mode" "$template"
    probe "$mode" "$template"
  fi
  cleanup
}

if (( $# == 0 )); then
  set -- gated cleanup mount mount-only wrapper immediate failed mount-failed mount-chain \
    mount-binds mount-masked mount-missing mount-requisite mount-device mount-disabled \
    mount-indirect mount-late custom-target mount-queued mount-skipped tmpfiles-dependency tmpfiles-queued \
    mount-conflict-ancestor mount-conflict-dependency mount-cycle-ancestor \
    mount-requisite-only mount-requisite-pending mount-conflict mount-conflict-indirect mount-conflict-optional tmpfiles-exec-skip tmpfiles-exec-fail \
    bad-mount bad-disabled tmpfiles-skipped tmpfiles-oneshot tmpfiles-released tmpfiles-stopping \
    tmpfiles-cycle tmpfiles-cycle-pair tmpfiles-cycle-child tmpfiles-cycle-long tmpfiles-cycle-device tmpfiles-cycle-optional query-error stalled
fi
for kind in "$@"; do
  delay=12
  case "$kind" in
    gated|immediate|mount-requisite-pending|tmpfiles-exec-skip|tmpfiles-exec-fail|tmpfiles-skipped|tmpfiles-oneshot|tmpfiles-released|\
    tmpfiles-stopping|tmpfiles-cycle|tmpfiles-cycle-pair|tmpfiles-cycle-child|tmpfiles-cycle-long|tmpfiles-cycle-device|tmpfiles-cycle-optional|mount-cycle-ancestor) delay=0 ;;
    mount-failed|mount-chain|mount-binds|mount-masked|mount-missing|\
    mount-requisite|mount-requisite-only|mount-device|mount-disabled|mount-indirect|mount-late|mount-queued|mount-skipped|\
    tmpfiles-dependency|tmpfiles-queued|bad-mount|bad-disabled|custom-target|mount-conflict|mount-conflict-indirect|\
    mount-conflict-optional|mount-conflict-ancestor|mount-conflict-dependency) delay=1 ;;
    cleanup|mount|mount-only|wrapper|failed|query-error|stalled) ;;
    *) echo "Unknown fixture: $kind" >&2; exit 2 ;;
  esac
  name="$prefix-$kind"
  image="aenv/$name:v1"
  if ! timeout -k 5 600 aenv build --image --name "$name:v1" --build-arg "CASE=$kind" \
    --build-arg "DELAY=$delay" --progress plain "$fixture"; then
    echo "FAIL: could not build $kind" >&2
    failures=$((failures + 1))
    continue
  fi
  case "$kind" in
    failed|tmpfiles-exec-fail|mount-failed|mount-chain|mount-binds|mount-masked|mount-missing|\
    mount-requisite|mount-device|mount-indirect|mount-late|custom-target|mount-queued|\
    tmpfiles-dependency|tmpfiles-queued|bad-mount|query-error|stalled)
      expect_failure
      if [[ $kind == failed ]]; then pull_template; fi
      continue ;;
  esac

  before=$failures
  probe cold --cold "$image"
  if (( failures > before )); then continue; fi
  if [[ $kind == gated ]]; then pull_template armed; fi
  # No application readiness command. Each restore must already be safe.
  pull_template
done
echo "Failed checks: $failures"
(( failures == 0 ))

#!/usr/bin/env bash
# Opt-in on an isolated Linux node with a configured aenv CLI, BuildKit and
# the default 60s readiness budget. Published fixture images remain on the node.
# Run all cases or select a subset: ./run.sh cleanup mount
set -euo pipefail
fixture=$(cd "$(dirname "$0")/fixture" && pwd)
prefix="tmp-test-$(date +%s)-$$"
sandbox=
template=
failures=0

cleanup() {
  if [[ -n "$sandbox" ]]; then
    aenv delete "$sandbox" >/dev/null
    sandbox=
  fi
  if [[ -n "$template" ]]; then
    aenv template delete "$template" >/dev/null
    template=
  fi
}
stderr_file=$(mktemp)
trap 'rm -f "$stderr_file"; cleanup' EXIT

probe() {
  echo "Testing $*"
  # A readiness regression can block before any guest probe gets to run.
  if ! sandbox=$(timeout -k 5 120 aenv start -d "$@") || [[ -z "$sandbox" ]]; then
    sandbox=
    echo "FAIL: could not start $*" >&2
    failures=$((failures + 1))
    return
  fi
  # The second command reads the marker in a separate guest process.
  # shellcheck disable=SC2016
  if ! timeout -k 5 90 aenv exec "$sandbox" -- sh /opt/tmp-readiness/probe.sh "$sandbox" ||
     ! timeout -k 5 15 aenv exec "$sandbox" -- sh -ec 'test "$(cat "/tmp/test-$1")" = "$1"' sh "$sandbox"; then
    echo "FAIL: $*" >&2
    failures=$((failures + 1))
  fi
  aenv delete "$sandbox" >/dev/null
  sandbox=
}

expect_failure() {
  local output status
  if output=$(timeout -k 5 120 aenv start -d --cold "$image" 2>"$stderr_file"); then
    sandbox=$output
    cat "$stderr_file" >&2
    echo "FAIL: $kind sandbox became ready" >&2
    failures=$((failures + 1))
    cleanup
    return
  else
    status=$?
  fi
  output+=$'\n'"$(cat "$stderr_file")"
  echo "$output"
  local reason
  case "$kind" in
    failed|tmpfiles-exec-fail) reason="systemd-tmpfiles-setup.service failed during boot" ;;
    mount-failed|mount-chain|mount-binds|mount-requisite|mount-indirect|mount-late)
      reason="tmp.mount dependency tmp-test-delay.service failed" ;;
    mount-queued) reason="tmp.mount failed to become active" ;;
    mount-device) reason="tmp.mount dependency dev-tmpmissing.device failed" ;;
    mount-masked) reason="tmp.mount dependency tmp-test-delay.service failed (LoadState=masked)" ;;
    mount-missing) reason="tmp.mount dependency tmp-test-delay.service failed (LoadState=not-found)" ;;
    tmpfiles-dependency) reason="systemd-tmpfiles-setup.service dependency tmp-test-delay.service failed" ;;
    tmpfiles-queued) reason="systemd-tmpfiles-setup.service failed to become active" ;;
    bad-mount) reason="tmp.mount failed to load" ;;
    stalled) reason="timed out waiting for guest /tmp setup (configured timeout: 60s, readiness elapsed: " ;;
    query-error) reason="systemctl show failed: Failed to connect to bus: Permission denied" ;;
  esac
  # Allow 10s of slack around the 60s readiness budget, excluding VM preparation.
  if [[ $status -ge 124 || $output != *"$reason"* ]] ||
     [[ $kind == stalled && ( ! $output =~ "$reason"([0-9]+)"ms)" ||
        ${BASH_REMATCH[1]} -lt 50000 || ${BASH_REMATCH[1]} -gt 70000 ) ]]; then
    echo "FAIL: expected a bounded guest setup error for $kind" >&2
    failures=$((failures + 1))
  fi
}

if (( $# == 0 )); then
  set -- cleanup mount mount-only wrapper immediate failed mount-failed mount-chain \
    mount-binds mount-masked mount-missing mount-requisite mount-device mount-disabled \
    mount-indirect mount-late mount-queued mount-skipped tmpfiles-dependency tmpfiles-queued \
    mount-requisite-only mount-conflict mount-conflict-indirect tmpfiles-exec-skip tmpfiles-exec-fail \
    bad-mount bad-disabled tmpfiles-skipped tmpfiles-oneshot tmpfiles-released query-error stalled
fi
for kind in "$@"; do
  delay=12
  case "$kind" in
    immediate|tmpfiles-exec-skip|tmpfiles-exec-fail|tmpfiles-skipped|tmpfiles-oneshot|tmpfiles-released) delay=0 ;;
    mount-failed|mount-chain|mount-binds|mount-masked|mount-missing|\
    mount-requisite|mount-requisite-only|mount-device|mount-disabled|mount-indirect|mount-late|mount-queued|mount-skipped|\
    tmpfiles-dependency|tmpfiles-queued|bad-mount|bad-disabled|mount-conflict|mount-conflict-indirect) delay=1 ;;
    cleanup|mount|mount-only|wrapper|failed|query-error|stalled) ;;
    *) echo "Unknown fixture: $kind" >&2; exit 2 ;;
  esac
  name="$prefix-$kind"
  image="aenv/$name:v1"
  if ! aenv build --image --name "$name:v1" --build-arg "CASE=$kind" \
    --build-arg "DELAY=$delay" --progress plain "$fixture"; then
    echo "FAIL: could not build $kind" >&2
    failures=$((failures + 1))
    continue
  fi
  case "$kind" in
    failed|tmpfiles-exec-fail|mount-failed|mount-chain|mount-binds|mount-masked|mount-missing|\
    mount-requisite|mount-device|mount-indirect|mount-late|mount-queued|\
    tmpfiles-dependency|tmpfiles-queued|bad-mount|query-error|stalled)
      expect_failure; continue ;;
  esac

  before=$failures
  probe --cold "$image"
  if (( failures > before )); then continue; fi
  # No application readiness command. Each restore must already be safe.
  if ! timeout -k 5 120 aenv pull "$image" --name "$name" --start-cmd ''; then
    echo "FAIL: could not prepare template $name for $kind" >&2
    failures=$((failures + 1))
    continue
  fi
  template=$name
  probe "$template"
  probe "$template"
  cleanup
done
echo "Failed checks: $failures"
(( failures == 0 ))

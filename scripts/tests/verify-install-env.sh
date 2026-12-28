#!/usr/bin/env bash
# Check how install.sh reads values recorded in /etc/default/aenv.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "$tmp_dir"' EXIT

awk '/^env_file_value\(\) \{$/,/^\}$/' "${repo_root}/scripts/install.sh" > "${tmp_dir}/fn.sh"
# shellcheck source=/dev/null
source "${tmp_dir}/fn.sh"

check() {
    printf '%s\n' "$1" > "${tmp_dir}/env"
    local actual
    actual="$(env_file_value AENV_UBLK_DEVICE_BACKEND "${tmp_dir}/env")"
    if [[ "$actual" != "$2" ]]; then
        echo "env_file_value on ${1@Q}: expected ${2@Q}, got ${actual@Q}" >&2
        exit 1
    fi
}

check 'AENV_UBLK_DEVICE_BACKEND="nbd"' nbd
check "AENV_UBLK_DEVICE_BACKEND='nbd'" nbd
check '  AENV_UBLK_DEVICE_BACKEND=ublk  ' ublk
check $'AENV_UBLK_DEVICE_BACKEND=nbd\nAENV_UBLK_DEVICE_BACKEND="ublk"' ublk
check '#AENV_UBLK_DEVICE_BACKEND=nbd' ''
check 'AENV_UBLK_DEVICE_BACKEND_X=nbd' ''

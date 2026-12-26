#!/usr/bin/env sh
set -eu

cd "$(dirname "$0")"
module=agentenv/guest/windows-envd
protoc -I ../../thirdparty/envd/proto \
    --go_out=. --go_opt=module="$module" \
    --go_opt=Mprocess.proto="$module/internal/proto/process" \
    --go_opt=Mfilesystem.proto="$module/internal/proto/filesystem" \
    --connect-go_out=. --connect-go_opt=module="$module" \
    --connect-go_opt=Mprocess.proto="$module/internal/proto/process" \
    --connect-go_opt=Mfilesystem.proto="$module/internal/proto/filesystem" \
    process.proto filesystem.proto

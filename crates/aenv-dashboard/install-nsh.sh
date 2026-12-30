#!/usr/bin/env bash
# Install the pinned compiler and matching web runtime under the current directory.
set -euo pipefail
case "$(uname -m)" in
  x86_64) arch=x86_64; sha=e3cf02629ba3efc781f76a60a29b7a85d89c5fba700dc868f346136f987e7f01 ;;
  aarch64) arch=arm64; sha=0643a527b37af73b76e7ca6bd15b98c90bbebc010be6221e6d6731ef1c556025 ;;
  *) echo "Unsupported NSH build architecture: $(uname -m)" >&2; exit 1 ;;
esac

install_archive() {
  local file=$1 checksum=$2
  curl -fsSL --retry 3 -o "$file" "https://github.com/longbridge/nsh/releases/download/v0.10.0/$file"
  printf '%s  %s\n' "$checksum" "$file" | sha256sum --check
  tar -xzf "$file"
  rm "$file"
}

install_archive "nsh-linux-$arch.tar.gz" "$sha"
install_archive nsh-web.tar.gz 5039efe523c81afe4ced9e407de7b3404e8dc139c2ec9114d5721743d23bf603

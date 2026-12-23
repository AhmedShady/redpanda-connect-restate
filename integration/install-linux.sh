#!/usr/bin/env bash
# Install the pinned integration test binaries into a new directory.
set -euo pipefail
suite=${2:-tigerbeetle}
if [[ $# -lt 1 || $# -gt 2 || $(uname -sm) != "Linux x86_64" || ! $suite =~ ^(quickstart|tigerbeetle|queues)$ ]]; then
  echo "Usage on Linux x86_64: install-linux.sh NEW_DIRECTORY [quickstart|tigerbeetle|queues]" >&2
  exit 2
fi

dest=$1
if [[ -e "$dest" || -L "$dest" ]]; then
  echo "Choose a new directory for the tools, or reuse the existing installation." >&2
  exit 2
fi
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT

fetch() {
  curl --fail --silent --show-error --location --proto '=https' --retry 3 \
    --output "$work/$1" "$2"
  (cd "$work" && printf '%s  %s\n' "$3" "$1" | sha256sum --check -)
}

fetch restate.tgz \
  https://registry.npmjs.org/@restatedev/restate-server-linux-x64/-/restate-server-linux-x64-1.8.2.tgz \
  62ca9b906d4e6fc3764a07c63bf20e02f9baff5733c116f4d487655901e54d71
tar -xzf "$work/restate.tgz" -C "$work" package/bin/restate-server

if [[ $suite == quickstart || $suite == queues ]]; then
  fetch connect.tar.gz \
    https://github.com/redpanda-data/connect/releases/download/v4.124.0/redpanda-connect_4.124.0_linux_amd64.tar.gz \
    08e2db1bc3bfc6a23759294f3a3c7a994fc34fc96f603fc5b36499f8c182cf4b
  binaries=("$work/redpanda-connect" "$work/package/bin/restate-server")
  if [[ $suite == queues ]]; then
    fetch uv.tar.gz \
      https://github.com/astral-sh/uv/releases/download/0.11.8/uv-x86_64-unknown-linux-gnu.tar.gz \
      56dd1b66701ecb62fe896abb919444e4b83c5e8645cca953e6ddd496ff8a0feb
    tar -xzf "$work/uv.tar.gz" -C "$work" --strip-components=1 uv-x86_64-unknown-linux-gnu/uv
    binaries+=("$work/uv")
  fi
  tar -xzf "$work/connect.tar.gz" -C "$work" redpanda-connect
  mkdir -- "$dest"
  install -m 755 "${binaries[@]}" "$dest/"
else
  fetch tigerbeetle.zip \
    https://github.com/tigerbeetle/tigerbeetle/releases/download/0.17.9/tigerbeetle-x86_64-linux.zip \
    af71f2c0057e3b409bf79940fa94894b738187b0d4f1e711097bca15df5d8cd4
  fetch connect.tar.gz \
    https://github.com/redpanda-data/connect/releases/download/v4.124.0/redpanda-connect-cgo_4.124.0_linux_amd64.tar.gz \
    dc5717c58a4eecd490c3df9f2fd6b471477a175b133e1f682f8daee8a6264c14
  fetch restatectl.tar.xz \
    https://github.com/restatedev/restate/releases/download/v1.8.2/restatectl-x86_64-unknown-linux-musl.tar.xz \
    921a1dc6d06cf24ddc9caf6ded03bd6c77dca0cc6064add386bc13069c4ef38d
  tar -xJf "$work/restatectl.tar.xz" -C "$work" --strip-components=1 restatectl-x86_64-unknown-linux-musl/restatectl
  unzip -q "$work/tigerbeetle.zip" tigerbeetle -d "$work"
  tar -xzf "$work/connect.tar.gz" -C "$work" redpanda-connect
  mkdir -- "$dest"
  install -m 755 "$work/restatectl" "$work/tigerbeetle" "$work/package/bin/restate-server" "$dest/"
  install -m 755 "$work/redpanda-connect" "$dest/redpanda-connect-cgo"
fi

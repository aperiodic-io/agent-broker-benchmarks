#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
mkdir -p bin
work=$(mktemp -d bin/.nats-release.XXXXXX)
trap 'rm -rf "$work"' EXIT
release=nats-server-v2.15.4-RC.1-linux-amd64
curl --fail --location --silent --show-error --retry 2 \
    "https://github.com/nats-io/nats-server/releases/download/v2.15.4-RC.1/$release.tar.gz" \
    --output "$work/nats.tar.gz"
printf '%s  %s\n' 249ea5a6203c86cbe61d3fde255ab9fbc5ade05b5527cb9b12fad9f6418bfb45 "$work/nats.tar.gz" \
    | sha256sum --check
tar -xzf "$work/nats.tar.gz" -C "$work" --strip-components=1 "$release/nats-server"
mv "$work/nats-server" bin/nats-server

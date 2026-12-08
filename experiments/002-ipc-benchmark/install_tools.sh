#!/usr/bin/env bash
# Installs the two brokers used by experiment 002:
#   - nats-server v2.15.3 into .tools/ (gitignored), checksum-verified
#   - redis-server from the Ubuntu packages (needs sudo); its background service is disabled
# Safe to run again: it skips what is already installed.
set -euo pipefail
cd "$(dirname "$0")"

NATS_VERSION=v2.15.3
NATS_SHA256=32e18c1e78d7ef4f86e483070eef3abb2647c3d4d67e29668077c7ad81da0797
NATS_TAR=nats-server-$NATS_VERSION-linux-amd64.tar.gz

if [ -x .tools/nats-server ]; then
    echo "nats-server already installed: $(.tools/nats-server --version)"
else
    echo "Downloading $NATS_TAR ..."
    mkdir -p .tools
    curl -sSL -o ".tools/$NATS_TAR" \
        "https://github.com/nats-io/nats-server/releases/download/$NATS_VERSION/$NATS_TAR"
    echo "$NATS_SHA256  .tools/$NATS_TAR" | sha256sum --check
    tar xzf ".tools/$NATS_TAR" -C .tools --strip-components=1 "nats-server-$NATS_VERSION-linux-amd64/nats-server"
    rm ".tools/$NATS_TAR"
    echo "installed: $(.tools/nats-server --version)"
fi

if command -v redis-server >/dev/null; then
    echo "redis-server already installed: $(redis-server --version)"
else
    echo "Installing redis-server (sudo will ask for your password) ..."
    sudo apt-get update
    sudo apt-get install -y redis-server
    sudo systemctl disable --now redis-server 2>/dev/null || true
    echo "installed: $(redis-server --version)"
fi

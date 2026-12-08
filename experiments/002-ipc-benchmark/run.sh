#!/usr/bin/env bash
# Reproduces experiment 002: builds the benchmark, fetches a pinned nats-server,
# records the environment, runs every transport x profile REPEAT times and
# writes a summary with medians and min-max ranges.
# redis-server is taken from PATH (see install_tools.sh); redis-bin is skipped without it.
#
# Usage: ./run.sh                                   full matrix, 3 repetitions (~45 min)
#        REPEAT=1 ./run.sh --profiles smoke         quick check (~2 min)
#        NO_NATS=1 ./run.sh                         skip NATS (no download)
#        ./run.sh --transports ice-poll-1ms,uds-bin --profiles iex
set -euo pipefail
cd "$(dirname "$0")"

REPEAT=${REPEAT:-3}
NATS_VERSION=v2.15.3
NATS_SHA256=32e18c1e78d7ef4f86e483070eef3abb2647c3d4d67e29668077c7ad81da0797
NATS_TAR=nats-server-$NATS_VERSION-linux-amd64.tar.gz

NATS_ARGS=()
REDIS_ARGS=()
if [ -z "${NO_NATS:-}" ]; then
    if [ ! -x .tools/nats-server ]; then
        mkdir -p .tools
        curl -sSL -o ".tools/$NATS_TAR" "https://github.com/nats-io/nats-server/releases/download/$NATS_VERSION/$NATS_TAR"
        echo "$NATS_SHA256  .tools/$NATS_TAR" | sha256sum --check --quiet
        tar xzf ".tools/$NATS_TAR" -C .tools --strip-components=1 "nats-server-$NATS_VERSION-linux-amd64/nats-server"
        rm ".tools/$NATS_TAR"
    fi
    NATS_ARGS=(--nats-server .tools/nats-server)
fi
if command -v redis-server >/dev/null; then
    REDIS_ARGS=(--redis-server "$(command -v redis-server)")
fi

cargo build --release --quiet

STAMP=$(date -u +%Y%m%dT%H%M%SZ)
mkdir -p results
{
    echo "date: $(date -u +%F)"
    echo "kernel: $(uname -sr)"
    echo "cpu: $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | xargs) ($(nproc) logical cores)"
    echo "ram: $(free -g | awk '/Mem:/ {print $2}') GB"
    echo "rustc: $(rustc --version)"
    echo "libzmq: 4.3.4 (built from source by the zmq crate)"
    if [ -z "${NO_NATS:-}" ]; then echo "nats-server: $(.tools/nats-server --version)"; else echo "nats-server: skipped (NO_NATS)"; fi
    if [ ${#REDIS_ARGS[@]} -gt 0 ]; then echo "redis-server: $(redis-server --version)"; else echo "redis-server: not found, skipped"; fi
    echo "mqueue: msg_max=$(cat /proc/sys/fs/mqueue/msg_max) msgsize_max=$(cat /proc/sys/fs/mqueue/msgsize_max)"
    echo "udp: rmem_default=$(cat /proc/sys/net/core/rmem_default) rmem_max=$(cat /proc/sys/net/core/rmem_max)"
    echo "repeat: $REPEAT"
    echo "args: $*"
} | tee "results/env-$STAMP.txt"

FILES=()
for i in $(seq 1 "$REPEAT"); do
    echo "== run $i of $REPEAT =="
    OUT="results/results-$STAMP-run$i.json"
    ./target/release/ipc_benchmark run "${NATS_ARGS[@]}" "${REDIS_ARGS[@]}" --json-out "$OUT" "$@"
    FILES+=("$OUT")
done

python3 summarize.py "${FILES[@]}" | tee "results/summary-$STAMP.md"

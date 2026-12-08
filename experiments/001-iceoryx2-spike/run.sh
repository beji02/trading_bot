#!/usr/bin/env bash
# Builds the spike and runs all scenarios. Raw output goes to ./out/*.log
set -u
cd "$(dirname "$0")"
cargo build --release --quiet
BIN=./target/release/ipc_spike
mkdir -p out
rm -f out/*.log

echo "== 1. late joiner gets history, then live =="
$BIN pub 0 > out/pub1.log 2>&1 &
PUB=$!
sleep 1.1
$BIN sub > out/sub1.log 2>&1 &
SUB=$!
sleep 1.0
echo "-- sub first lines:"; head -3 out/sub1.log

echo "== 2. kill -9 publisher: subscriber pauses, restarted publisher resumes it =="
kill -9 $PUB
sleep 1.6
$BIN pub 1000 > out/pub2.log 2>&1 &
PUB=$!
sleep 1.2
echo "-- sub around the restart:"; grep -n -E "PAUSED|RESUMED|seq=100[0-9]|error" out/sub1.log | head -8
tail -2 out/sub1.log

echo "== 3. subscriber holding samples, then kill -9 of it =="
$BIN hold > out/hold.log 2>&1 &
HOLD=$!
sleep 1.0
echo "-- hold:"; tail -1 out/hold.log
PUB_BEFORE=$(wc -l < out/pub2.log)
sleep 1.0
PUB_AFTER=$(wc -l < out/pub2.log)
echo "-- publisher kept publishing while a reader held samples: $PUB_BEFORE -> $PUB_AFTER lines"
kill -9 $HOLD
sleep 0.5
echo "-- cleanup after kill -9 of the holder:"; $BIN clean 2>&1 | grep -E "DEAD|removed|failed" || echo "   (no dead node listed)"
sleep 1.0
echo "-- publisher still fine:"; tail -1 out/pub2.log; grep -c error out/pub2.log | sed 's/^/   publisher errors: /'
echo "-- normal sub still receiving:"; tail -1 out/sub1.log

echo "== 4. mismatched payload type is refused =="
$BIN badtype

echo "== 5. request-response with 50 responses =="
$BIN server > out/server.log 2>&1 &
SRV=$!
sleep 0.5
$BIN client 50
kill $SRV 2>/dev/null

echo "== 6. kill -9 publisher, dead-node cleanup, new publisher =="
kill -9 $PUB
sleep 0.3
$BIN clean 2>&1 | grep -E "DEAD|removed|failed" || echo "   (no dead node listed)"
$BIN pub 2000 > out/pub3.log 2>&1 &
PUB=$!
sleep 1.0
echo "-- sub after new publisher:"; tail -2 out/sub1.log

kill $PUB $SUB 2>/dev/null
sleep 0.3
echo "== latency summary (sub1) =="
grep -o "latency=[0-9.]*" out/sub1.log | cut -d= -f2 | sort -n | awk '{a[NR]=$1} END {print "n="NR, "min="a[1]"us", "median="a[int(NR/2)+1]"us", "max="a[NR]"us"}'
echo "== leftover shm files =="
ls /dev/shm | grep -c iox2 | sed 's/^/iox2 files in \/dev\/shm: /'

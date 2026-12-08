#!/usr/bin/env bash
# Reproduces every result in docs/experiments/003-wsl-clock.md. Takes about 2 minutes.
set -u
cd "$(dirname "$0")"
mkdir -p out

echo "== environment =="
{ date -u +"%Y-%m-%dT%H:%M:%SZ"; uname -sr; grep -m1 "model name" /proc/cpuinfo; python3 --version; } | tee out/environment.txt

echo "== 1. system clock and raw counter against NTP (60 s) =="
python3 -I clock_drift.py --samples 20 --every 3 | tee out/drift.txt

echo "== 2. what Linux's own time service thinks =="
timedatectl timesync-status 2>/dev/null | grep -E "Server|Offset|Poll" | tee out/timesyncd.txt

echo "== 3. the Windows clock (WSL2 only) =="
if command -v powershell.exe > /dev/null; then
  timeout 30 powershell.exe -NoProfile -Command \
    "w32tm /stripchart /computer:time.windows.com /samples:3 /dataonly" | tail -3 | tee out/windows.txt
else
  echo "not on WSL2, skipped"
fi

echo "== 4. network round trip to Alpaca's stream server (TCP connect) =="
for _ in 1 2 3 4 5; do
  curl -s -o /dev/null -w "%{time_connect}\n" https://stream.data.alpaca.markets/
done | tee out/alpaca_connect.txt

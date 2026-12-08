# Experiments

Each experiment answers one design question before we commit to an answer. The code lives in `experiments/NNN-name/` with pinned versions and a one-command `run.sh`. The write-up in this folder explains how to run it, what was measured, and the decision it led to. The rules are in `.agents/skills/experiments/SKILL.md`.

| # | Title | Date | Question | Decision |
|---|---|---|---|---|
| [001](001-iceoryx2-spike.md) | iceoryx2 spike | 2026-12-07 | Does iceoryx2 survive crashes, serve late joiners, refuse mismatched types and support many responses per request? | **Go**: use iceoryx2 between components, with explicit service limits and dead-node cleanup at startup. |
| [002](002-ipc-benchmark.md) | IPC benchmark | 2026-12-07 | Under our real load, how does iceoryx2 compare with a hand-written shared-memory ring, a file journal, Unix/TCP/UDP sockets, pipes, POSIX message queues, ZeroMQ, WebSocket+JSON, NATS and Redis? | **Keep iceoryx2**: it never blocks the gateway, lost nothing, and was 6–10× cheaper per message than kernel transports and 20–50× cheaper than brokers. Readers sleep until the gateway rings an iceoryx2 event once per batch (WaitSet with a 3 s deadline); no spinning on WSL2. |
| [003](003-wsl-clock.md) | The WSL2 clock | 2026-12-08 | Why does `md-tail --latency` show negative exchange → gateway delays, and which clock can we trust? | The system clock swings 100–200 ms behind real time on WSL2; the raw counter (`CLOCK_MONOTONIC_RAW`) is steady. The gateway makes every timestamp from the raw counter calibrated with NTP (`src/clock.rs`) and publishes the calibration in the snapshot for readers. |

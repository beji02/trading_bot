# 001: Does iceoryx2 behave as our design assumes?

**Date:** 2026-12-07 · **Status:** done
**Decision:** Go. Components exchange data through iceoryx2 shared memory, with explicit per-service limits and dead-node cleanup at startup.

## Question

The step 3 design (see `docs/architecture.md`) has no central hub. Components exchange `#[repr(C)]` structs through shared memory using the iceoryx2 library. That only works if iceoryx2 really does the following:

1. gives a reader that joins late the latest message (the "snapshot")
2. survives `kill -9` of the writer, and lets a **restarted** writer reach readers that are still running
3. never blocks the writer when a reader is slow or stuck
4. cleans up after a process that crashed
5. refuses a reader or writer compiled with a different message struct
6. supports one request answered by many responses (for "send me today's bars")

We checked each claim on this machine before writing any real code.

## Setup

- **Machine:** Intel Core Ultra 5 228V, 8 logical cores, 15 GB RAM, WSL2 (Linux 6.6.87), `/dev/shm` = 7.7 GB
- **Software:** rustc 1.100.0, iceoryx2 0.10.1 (pinned with `=0.10.1`, lock file committed)
- **Code:** `experiments/001-iceoryx2-spike/src/main.rs`, one program with seven modes:

| Mode | What it does |
|---|---|
| `pub [start_seq]` | Publishes a `Snap` struct (sequence number, timestamp, `[u8; 16]` symbol, 30 prices: 280 bytes) every 200 ms on service `spike/v1/snap` (history 1, reader buffer 16) |
| `sub` | Reads `Snap`, prints the sequence number and age, flags gaps in the sequence. Prints `PAUSED` after 1 s without data and `RESUMED` when data comes back. It checks for data every 5 ms. |
| `hold` | Like `sub`, but keeps the first two samples forever and then sleeps (a stuck reader) |
| `badtype` | Tries to open `spike/v1/snap` with a different struct (`SnapV2`) |
| `server` / `client [n]` | Request/response: the client asks for `n`, and the server answers with `n` responses |
| `clean` | Lists iceoryx2 nodes (processes), and removes the resources of dead ones |

The struct is declared like this. `ZeroCopySend` only accepts self-contained `#[repr(C)]` types, so it can't contain a `String` or `Vec`:

```rust
#[derive(Debug, Clone, Copy, ZeroCopySend)]
#[type_name("Snap")]
#[repr(C)]
pub struct Snap {
    pub seq: u64,
    pub ts_ns: i64,
    pub symbol: [u8; 16],
    pub prices: [f64; 30],
}
```

`SnapV2` uses the **same** `type_name("Snap")` but different fields. That checks whether iceoryx2 compares more than the name.

## How to run

```bash
./experiments/001-iceoryx2-spike/run.sh      # builds, runs all scenarios (~15 s)
```

Raw output of each process goes to `experiments/001-iceoryx2-spike/out/*.log`. Each mode can also be run by hand in separate terminals:

```bash
cd experiments/001-iceoryx2-spike && cargo build --release
./target/release/ipc_spike pub        # terminal 1
./target/release/ipc_spike sub        # terminal 2; Ctrl+C terminal 1, then restart it
```

## Method

`run.sh` runs six scenarios in order, with real processes and `kill -9`:

```mermaid
sequenceDiagram
    participant P as pub
    participant S as sub
    participant H as hold
    participant C as clean / badtype / client-server
    P->>P: 1. start, publish every 200 ms
    S->>S: starts 1.1 s later (late joiner)
    P--xP: 2. kill -9
    Note over S: should print PAUSED, not crash
    P->>P: restart with seq 1000
    Note over S: should print RESUMED without reopening
    H->>H: 3. reads 2 samples, never releases them
    Note over P: must keep publishing
    H--xH: kill -9
    C->>C: clean: dead node found and removed
    C->>C: 4. badtype: must be refused
    C->>C: 5. client asks server for 50 responses
    P--xP: 6. kill -9, clean, start a new publisher
```

## Results

| # | Check | Result |
|---|---|---|
| 1 | The late joiner gets the latest message | ✅ Its first message was `seq=5`, the newest one, delivered from history (203 ms old at that moment) |
| 2a | `kill -9` of the publisher | ✅ The reader stayed up and printed `PAUSED` after 1 s |
| 2b | Publisher restarted | ✅ The reader printed `seq=1001 … GAP`, then `RESUMED`, **without reopening anything** |
| 3a | A reader holds samples and stops reading | ✅ The publisher kept publishing (12 → 17 lines in 1 s) with 0 errors |
| 3b | `kill -9` of that reader | ✅ `clean` found one dead node and removed its resources. The publisher and the other reader carried on. |
| 4 | Different struct, same type name | ✅ Refused: `PublishSubscribeOpenError(IncompatibleTypes)` |
| 5 | 1 request, 50 responses | ✅ `client: got 50 responses, last index 49` |
| 6 | `kill -9`, cleanup, new publisher | ✅ The reader continued with `seq=2003, 2004…`. The cleanup pass found nothing left to clean: another process had already removed the dead node. |

Latency (36 messages, the reader checking every 5 ms): min 0.37 ms, median 3.0 ms, max 5 ms (excluding the 203 ms history message). The median is about half the polling interval, as expected. Experiment 002 measures the alternatives properly.

Things we learned that change the implementation:

- **iceoryx2's defaults are far too small:** a reader buffer of **2** messages, history **0**, **2** publishers per service and 20 nodes. A late joiner gets nothing unless history is set, and a burst overflows a 2-slot buffer immediately. Every service in our code sets these limits explicitly.
- **Cleanup of dead nodes** must run somewhere. We run `Node::list` and then `try_remove_stale_resources` at every component's startup.
- With no config file, iceoryx2 logs a warning. It's harmless, and we set the log level to `Error`.

## Decision

**Go: use iceoryx2 for all communication between components** (`docs/architecture.md`, section 3). Every property the design relies on held up under `kill -9`. Specifically:

- every service sets its own limits: buffer, history, publishers, subscribers, nodes
- `snapshot` uses history 1, and serves as both the late-joiner snapshot and the heartbeat
- every component runs dead-node cleanup at startup
- a sequence number in every message detects drops and publisher restarts

**Revisit if:** iceoryx2 changes its API or crash behaviour in a new version (it's 0.x, so the version stays pinned), or experiment 002 shows a transport that is clearly better for our load.

## Limits and open points

- Every process ran on one machine as the same user. That's also our production setup.
- The 5 ms polling latency was accepted here but not optimized. Experiment 002 compares polling, event-driven waking and busy spinning.
- Scenario 6's cleanup found nothing to remove, which suggests iceoryx2 cleans up dead nodes on its own when other nodes open the service. We still run the explicit cleanup, because it's cheap and doesn't depend on that behaviour.

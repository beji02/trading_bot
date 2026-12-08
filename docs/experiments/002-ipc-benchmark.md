# 002: Which way of moving market data between processes fits our load?

**Date:** 2026-12-08 · **Status:** done
**Decision:** Keep iceoryx2 for all data between components, as planned. Readers sleep until the gateway rings an iceoryx2 event (the "doorbell", rung once per batch), using iceoryx2's WaitSet. No spinning on this machine.

## Question

The step 3 design (see `docs/architecture.md`) splits the system into separate processes: the market data gateway publishes, and storage, viz and later strategies read. Experiment 001 showed that iceoryx2 shared memory **behaves** the way the design needs. This experiment asks whether it is also the right choice on **cost and speed**, compared with genuinely different ways of moving data between processes:

- How long does a message take from the gateway to a reader (median and worst case)?
- Does anything get lost, and does a slow reader slow the gateway down?
- How much CPU does it cost, both under load and while the market is closed?
- Do any of these differences matter at **our** message rates?

## Setup

### Environment

| | |
|---|---|
| Machine | Intel Core Ultra 5 228V, 8 logical cores, 15 GB RAM |
| OS | WSL2 on Windows, Linux 6.6.87.1-microsoft-standard-WSL2, `/dev/shm` = 7.7 GB |
| Rust | rustc 1.100.0, release build, `codegen-units = 1` |
| Brokers | nats-server v2.15.3 (pinned download, checksum verified), redis-server 7.0.15 (Ubuntu package) |
| Kernel limits | POSIX message queues: `msg_max` 10, `msgsize_max` 8192. UDP: `rmem_default` = `rmem_max` = 212,992 bytes. All left at their defaults. |
| Crates (all pinned with `=`) | iceoryx2 0.10.1, memmap2 0.9.12, zmq 0.10.0 (builds libzmq 4.3.4 from source), async-nats 0.53.0, redis 1.8.4, tungstenite 0.30.0, hdrhistogram 7.6.0, bytemuck 1.25.2, libc 0.2.191 |

`run.sh` writes these values to `results/env-<stamp>.txt` on every run.

### What is compared

Each **transport** is one way to get the same messages from 1 publisher process to 3 subscriber processes. They fall into four families:

| Transport | Family | How it works in this benchmark | Who waits for whom |
|---|---|---|---|
| `ice-poll-1ms` | shared memory, library | iceoryx2 publish/subscribe. The publisher writes into shared memory; each subscriber checks for new samples every 1 ms. Buffer: 16,384 messages per subscriber. | Publisher never waits. A full buffer drops the **oldest** message. |
| `shm-ring` | shared memory, hand-written | A file in `/dev/shm` mapped into every process (memmap2). One writer, a ring of 16,384 slots, and a "seqlock" per slot (explained below). Readers check every 1 ms. | Publisher never waits. A reader that falls 16,384 behind loses the oldest messages. |
| `journal-bin` | file | An append-only file in `/tmp`. The publisher does one `write()` per message (no `fsync`); readers follow the end of the file like `tail -f`, checking every 1 ms. | Nobody waits. Nothing is lost while the disk has space. |
| `uds-bin` | kernel stream | Unix domain socket, one connection per subscriber. | Publisher **blocks** when a reader's socket buffer is full (back-pressure). |
| `tcp-bin` | kernel stream | TCP over loopback (`127.0.0.1`), `TCP_NODELAY`, one connection per subscriber. | Publisher blocks (back-pressure). |
| `udp-bin` | kernel datagram | One UDP datagram per message, sent to each subscriber's address. | Nobody waits. The kernel **drops** datagrams when a reader's receive buffer (212,992 B) is full. |
| `fifo-bin` | kernel stream | One named pipe (`mkfifo`) per subscriber. 64 KB pipe buffer. | Publisher blocks (back-pressure). |
| `mq-bin` | kernel queue | One POSIX message queue per subscriber, depth 10 (the Linux limit without root), max message 8,192 B. | Publisher blocks when a queue holds 10 messages. |
| `zmq-bin` | messaging library | ZeroMQ XPUB/SUB over `ipc://` (a Unix socket underneath), high-water mark 16,384. Each process gets a ZeroMQ I/O thread. | Publisher never waits. ZeroMQ **drops** messages for a subscriber whose queue is full. |
| `ws-json` | web | WebSocket with JSON text, one connection per subscriber. This is what a browser would get. | Publisher blocks (back-pressure). |
| `nats-bin` | broker | NATS: publisher → `nats-server` process → subscribers. One subject per symbol and kind (`bench.md.AAPL.quote`). | Publisher hands off to the client library. The server buffers for slow readers and **disconnects** them beyond its limits. |
| `redis-bin` | broker | Redis publish/subscribe: publisher → `redis-server` process → subscribers. The client waits for Redis's reply to every `PUBLISH`. | Publisher waits one round trip per message. |

All transports except `ws-json` send the same bytes: a 1-byte tag followed by the raw `#[repr(C)]` struct (no serialization). `ws-json` converts each message to JSON first.

Three more iceoryx2 variants are measured to tune how readers wait:

| Transport | How the reader waits |
|---|---|
| `ice-poll-5ms` | Checks every 5 ms (the value in the original design). |
| `ice-event` | Sleeps until the publisher wakes it through an iceoryx2 event (one notify per message). |
| `ice-spin` | Never sleeps: checks in a tight loop (one full CPU core per reader). |

### The messages

`src/msg.rs` defines the payloads as `#[repr(C)]` structs, the same style the real `src/msg.rs` will use:

- **`Event`**, 64 bytes: a top-of-book update, trade or bar. It carries `send_ns`, the publisher's clock reading just before sending, which is how latency is measured.
- **`Snapshot`**, 5,312 bytes: the full state of 30 symbols, sent once per second (the heartbeat in our design).

Event kinds rotate like real data: one bar every 50 events, one trade every 5, and top-of-book updates for the rest. (The benchmark code uses Alpaca's name for them, `quote`.)

### Code layout

```mermaid
classDiagram
    class Sender {
        <<trait>>
        +send_event(&Event)
        +send_snapshot(&Snapshot)
        +finish()
    }
    class Profile {
        +name
        +steady_rate
        +duration_s
        +burst_every_s
        +burst_size
        +unpaced_events
        +schedule() Vec~u64~
    }
    class SubStats {
        -hist: Histogram
        +received
        +snapshots
        +on_raw_event(&Event)
        +on_snapshot()
        +should_stop() bool
        +report() SubReport
    }
    class frame {
        <<module>>
        +event_frame()
        +snapshot_frame()
        +handle_frame()
        +read_stream()
        +TailParser
    }
    class ready {
        <<module>>
        +wait(count) Vec~SocketAddr~
        +announce(&UdpSocket)
        +announce_once()
    }
    Sender <|.. IceSender : ice.rs
    Sender <|.. RingSender : ring.rs
    Sender <|.. JournalSender : journal.rs
    Sender <|.. BinarySender : sock.rs (uds, tcp, fifo)
    Sender <|.. UdpSender : kernel.rs
    Sender <|.. MqSender : kernel.rs
    Sender <|.. ZmqSender : zmq_pubsub.rs
    Sender <|.. JsonSender : sock.rs (ws)
    Sender <|.. NatsSender : nats.rs
    Sender <|.. RedisSender : redis_bus.rs
    Profile ..> Sender : drive() calls
    BinarySender ..> frame : encodes with
    SubStats ..> frame : fed by handle_frame
```

- `main.rs` is the **orchestrator** (`run`), and also the `pub` and `sub` processes it starts.
- `profile.rs` turns a load profile into a list of send times, and `drive()` sends the messages on time through any `Sender`. In Rust, a **trait** is like a C++ abstract base class with only pure virtual functions; `&mut dyn Sender` is a pointer to "some type that implements Sender", dispatched through a vtable.
- Each transport module has a `publish()` that sets up its side and calls `drive()`, and a `subscribe()` that reads until the end marker and returns `SubStats`.
- `stats.rs` records latencies in an HDR histogram (1 ns to 60 s, 3 significant digits) and reads CPU time with `getrusage`.
- `frame.rs` holds the shared `[tag | struct bytes]` encoding; `ready.rs` is a tiny UDP handshake used by transports that can't otherwise tell when all readers are connected (UDP, journal, ring, NATS).

### One measurement

```mermaid
sequenceDiagram
    participant O as orchestrator (run)
    participant B as broker (NATS/Redis only)
    participant S as 3 subscriber processes
    participant P as publisher process
    O->>O: cleanup(): remove old socket, FIFO, journal, ring and queue files
    O->>S: spawn "sub --transport T --profile X --id N"
    O->>P: spawn "pub --transport T --profile X" (300 ms later)
    S-->>P: connect / subscribe / announce ready
    P->>P: wait until all 3 are ready, then 200 ms
    O->>B: read broker CPU time (/proc/pid/stat)
    loop for each scheduled send time
        P->>S: Event (send_ns = clock now), via T
        Note over S: latency = clock now - send_ns, into histogram
    end
    P->>S: Snapshot every second (also during the run)
    P->>S: end marker, 3 times, 20 ms apart
    S-->>O: JSON line: received, p50/p99/p99.9/max, CPU ms
    P-->>O: JSON line: sent, send rate, CPU ms
    O->>B: read broker CPU time again
    O->>O: one row: lost, latency, CPU
```

The clock is `CLOCK_MONOTONIC`, which all processes on one machine share, so the publisher's timestamp and the reader's timestamp can be subtracted directly.

### The hand-written shared-memory ring (`shm-ring`)

This is "what iceoryx2 does, minus everything except moving bytes". It shows how much of iceoryx2's cost is the library and how much is shared memory itself.

The mapped file holds a header with a counter of messages written, then 16,384 event slots, then 8 snapshot slots. Every slot has a **version** number next to its data. The data is stored as 64-bit atomic words, so a reader racing with the writer is defined behaviour in Rust (`AtomicU64` loads and stores with `Relaxed` ordering), not a data race.

- **Writer** (message number `n`): set the slot's version to `2n+1` (odd means "being written"), write the words, set the version to `2n+2`, then bump the header counter to `n+1`.
- **Reader:** remembers the next message number it wants and follows this logic every 1 ms:

```mermaid
flowchart TD
    A[wake up every 1 ms] --> B[head = header counter]
    B --> C{next == head?}
    C -- yes --> A
    C -- no --> D{head - next > 16,384?}
    D -- yes: writer lapped us --> E[next = head - 16,384<br/>the skipped messages are lost]
    D -- no --> F
    E --> F[read slot next % 16,384]
    F --> G{version before == 2n+2?}
    G -- no --> I[count as lost]
    G -- yes --> H[copy the 8 words]
    H --> J{version after still 2n+2?}
    J -- no: overwritten while copying --> I
    J -- yes --> K[deliver message]
    K --> L[next += 1]
    I --> L
    L --> C
```

This pattern is a **seqlock**: the writer never waits, and the reader detects a torn read by checking the version before and after copying. Readers map the file **read-only**, so a buggy reader cannot corrupt the ring.

What this ring does **not** have, and iceoryx2 does: finding services by name, checking that both sides use the same struct type, history for late joiners, many publishers, request/response, event wake-ups, and cleanup after a crashed process. Each of those would have to be written by hand.

## How to run

One-time setup (downloads nats-server into `experiments/002-ipc-benchmark/.tools/` with a checksum check, and installs redis-server with `apt`, then disables the system service):

```bash
cd experiments/002-ipc-benchmark
./install_tools.sh
```

Then:

```bash
./run.sh                                              # full matrix, 3 repetitions, ~45 min
REPEAT=1 ./run.sh --profiles smoke                    # quick check, ~2 min
./run.sh --transports ice-poll-1ms,uds-bin --profiles iex   # a subset
NO_NATS=1 ./run.sh                                    # without NATS
```

Without `redis-server` on the `PATH`, `redis-bin` is skipped. Without nats-server (`NO_NATS=1`), `nats-bin` is skipped.

Outputs go to `experiments/002-ipc-benchmark/results/`:

- `env-<stamp>.txt`: the machine, versions and kernel limits
- `results-<stamp>-runN.json`: every row with all subscriber details, one file per repetition
- `summary-<stamp>.md`: the tables below. Each cell is the median of the repetitions, with the min–max range in brackets.

To summarize existing result files again: `python3 summarize.py results/results-<stamp>-run*.json`.

Why it takes ~45 minutes: the realistic profiles are paced in **real time** (20 s for `iex`, 10 s each for `sip` and `idle`). 15 transports × 4 profiles × 3 repetitions, plus start-up, is about 15 minutes per repetition.

To run one side by hand in two terminals:

```bash
cargo build --release
./target/release/ipc_benchmark sub --transport uds-bin --profile smoke --id 0     # terminal 1
./target/release/ipc_benchmark pub --transport uds-bin --profile smoke --subscribers 1   # terminal 2
```

Each prints one JSON line with its numbers.

## Method

### Load profiles, from real data

The rates come from Alpaca history for **AAPL on 2024-06-03**, downloaded with our REST client:

- **IEX top-of-book updates (Alpaca's `quotes` endpoint), regular hours:** 1.7 per second on average, peaking at 65 per second.
- **SIP trades, first 30 minutes:** 59 per second on average, peaking at 2,400 per second, with 950 trades inside one 10 ms window at the open.

Our live setup is the free IEX feed with up to 30 symbols. Thirty symbols at AAPL's average are about 50 top-of-book updates per second, and about 2,000 per second if every symbol peaked at once. The profiles give generous headroom on top of that:

| Profile | Steady rate | Bursts | Length | Represents |
|---|---|---|---|---|
| `iex` | 500 msg/s | 1,000 messages at once, every 5 s | 20 s | Our real setup (30 IEX symbols), about 10× the average |
| `sip` | 20,000 msg/s | 10,000 at once, every 2 s | 10 s | A paid full-market feed (SIP) for 30 symbols at a busy open |
| `max` | as fast as possible | none | 1,000,000 messages | Throughput ceiling and behaviour under overload |
| `idle` | 0 | none | 10 s, snapshots only | Market closed: the cost of waiting |
| `smoke` | 1,000 msg/s | 500 every 1 s | 2 s | Quick check that everything works (not in the results) |

A burst means N messages with the same scheduled send time, so they go out back to back. In all profiles a 5,312-byte snapshot is also sent every second.

### What is measured

| Column | Meaning |
|---|---|
| lost | messages sent × 3 subscribers − messages received |
| p50, p99, p99.9, max µs | send-to-receive latency over every message of every subscriber. p50 is the median of the 3 subscribers; the others are the worst subscriber. |
| CPU cores | CPU time of the publisher + 3 subscribers + broker, divided by the publisher's wall time. 1.00 = one core fully busy. The publisher's **pacing** (busy-waiting the last ~200 µs before each scheduled send, to hit the send times accurately) is measured and subtracted, because it is part of the benchmark, not of the transport. |
| CPU µs per delivered msg | the same CPU time divided by messages received. The fairest cost comparison. |
| slowest subscriber msg/s | messages received by the slowest reader ÷ time between its first and last message |

`run.sh` repeats the whole matrix 3 times by default and shows the median with the min–max range. **The results below come from a single repetition** (`REPEAT=1`, about 15 minutes instead of 45), so they don't show run-to-run noise; see Limits.

**Polling transports pay for their check interval in latency.** A reader that checks every 1 ms sees a message on average 0.5 ms after it arrived, so a median of about 500–600 µs is expected for `ice-poll-1ms`, `shm-ring` and `journal-bin`. That is a design choice, not a property of shared memory; `ice-event` and `ice-spin` show the other choices.

## Results

Run on 2026-12-08, one repetition. Raw files: `experiments/002-ipc-benchmark/results/` (`env-…txt`, `results-…json` with every subscriber's numbers, `summary-…md`). In each table the last three rows are the iceoryx2 tuning variants.

### At our load (`iex`): everything is fast enough

| transport | lost | p50 µs | p99 µs | p99.9 µs | max µs | CPU cores | CPU µs per msg | slowest reader msg/s |
|---|---|---|---|---|---|---|---|---|
| ice-poll-1ms | 0 | 622 | 1,418 | 1,556 | 3,850 | 0.17 | 81.9 | 700 |
| shm-ring | 0 | 664 | 1,402 | 1,529 | 5,960 | 0.14 | 68.1 | 700 |
| journal-bin | 0 | 746 | 1,476 | 1,741 | 26,001 | 0.19 | 93.1 | 700 |
| uds-bin | 0 | 209 | 580 | 3,154 | 4,192 | 0.17 | 82.8 | 700 |
| tcp-bin | 0 | 256 | 2,660 | 7,610 | 8,061 | 0.23 | 109.7 | 700 |
| udp-bin | **1,092 (2.6%)** | 231 | 5,882 | 7,438 | 30,048 | 0.18 | 91.3 | 673 |
| fifo-bin | 0 | 172 | 915 | 6,685 | 25,625 | 0.14 | 69.7 | 700 |
| mq-bin | 0 | 168 | 423 | 849 | 8,389 | 0.14 | 65.9 | 700 |
| zmq-bin | 0 | 536 | 26,182 | 278,135 | 306,184 | 0.32 | 156.0 | 700 |
| ws-json | 0 | 282 | 2,033 | 3,297 | 8,823 | 0.27 | 132.0 | 700 |
| nats-bin | 0 | 1,075 | 6,668 | 6,746 | 24,461 | 0.64 | 308.4 | 700 |
| redis-bin | 0 | 493 | 1,975 | 11,166 | 32,063 | 0.43 | 206.5 | 700 |
| ice-poll-5ms | 0 | 2,750 | 5,321 | 5,501 | 9,404 | 0.08 | 39.5 | 700 |
| ice-event | 0 | 240 | 1,071 | 1,647 | 25,641 | 0.20 | 97.0 | 700 |
| ice-spin | 0 | 13 | 9,003 | 9,077 | 12,526 | 3.04 | 1,474.5 | 700 |

- Every transport except UDP delivered every message. **UDP lost 2.6%**: a 1,000-message burst overflows a reader's 212 KB kernel receive buffer, and UDP has no flow control to slow the sender down.
- Median latency falls into three groups:
  - **Woken by the kernel when data arrives** (pipe, queue, Unix socket, UDP, TCP, `ice-event`, WebSocket): 170–280 µs. On WSL2 most of that is the cost of waking a sleeping thread.
  - **Checking every 1 ms** (iceoryx2, ring, journal): 620–750 µs, as expected: on average half the interval, plus the wake-up.
  - **Through ZeroMQ's I/O thread or a broker:** 490–1,075 µs, with the longest tails. ZeroMQ had one 0.3 s stall.
- **None of this matters at our load.** Alpaca's data crosses the internet with tens of milliseconds of delay (about 45 ms or more), which is 40–200× every median here, and 16× even for `ice-poll-5ms`.
- CPU per message is high for everyone (65–310 µs) because at 700 msg/s most of the cost is waking up, not moving data.

### Under heavy load (`sip`): shared memory is 6–10× cheaper per message

| transport | lost | p50 µs | p99 µs | p99.9 µs | max µs | CPU cores | CPU µs per msg | slowest reader msg/s |
|---|---|---|---|---|---|---|---|---|
| ice-poll-1ms | 0 | 665 | 1,243 | 2,035 | 6,599 | 0.17 | 2.4 | 25,001 |
| shm-ring | 0 | 617 | 1,205 | 3,297 | 11,747 | 0.11 | 1.4 | 24,998 |
| journal-bin | 0 | 632 | 1,574 | 7,983 | 29,245 | 0.17 | 2.3 | 25,001 |
| uds-bin | 0 | 47 | 1,275 | 4,252 | 21,201 | 1.06 | 14.5 | 25,001 |
| tcp-bin | 0 | 44 | 1,303 | 5,452 | 21,250 | 1.41 | 19.4 | 25,001 |
| udp-bin | **1,850 (0.25%)** | 45 | 1,117 | 5,571 | 16,114 | 1.08 | 14.9 | 24,925 |
| fifo-bin | 0 | 41 | 970 | 4,940 | 29,327 | 0.92 | 12.6 | 25,001 |
| mq-bin | 0 | 42 | 221 | 590 | 9,552 | 0.95 | 13.0 | 25,001 |
| zmq-bin | 0 | 142 | 3,129 | 3,445 | 6,521 | 1.89 | 26.0 | 25,001 |
| ws-json | 0 | 38 | 1,358 | 3,928 | 25,428 | 1.64 | 22.4 | 25,002 |
| nats-bin | 0 | 332 | 10,904 | 12,526 | 16,540 | 2.99 | 41.1 | 25,002 |
| redis-bin | 0 | 141 | 647 | 1,693 | 25,575 | 1.62 | 69.6 | **7,847** |
| ice-poll-5ms | 0 | 2,787 | 5,218 | 5,755 | 11,338 | 0.09 | 1.2 | 25,000 |
| ice-event | 0 | 37 | 1,716 | 5,833 | 15,974 | 1.18 | 16.3 | 25,001 |
| ice-spin | 0 | 1 | 2,128 | 3,086 | 5,906 | 3.09 | 42.6 | 25,000 |

```mermaid
xychart-beta horizontal
    title "CPU per delivered message at 20,000 msg/s (µs, lower is better)"
    x-axis ["ice 5ms", "ring", "journal", "ice 1ms", "fifo", "mq", "uds", "udp", "ice event", "tcp", "ws json", "zmq", "nats", "redis"]
    y-axis "µs per message" 0 --> 75
    bar [1.2, 1.4, 2.3, 2.4, 12.6, 13.0, 14.5, 14.9, 16.3, 19.4, 22.4, 26.0, 41.1, 69.6]
```

- **Shared memory costs 1.2–2.4 µs per message**: kernel transports 13–19 µs, WebSocket+JSON 22, ZeroMQ 26, NATS 41, Redis 70.
- Why: a polling reader takes everything that arrived since its last check in one go. At 20,000 msg/s that is about 20 messages per 1 ms wake-up, with no system call per message. Every kernel transport makes a system call per message per reader, on both sides: 3 sends and 3 receives for each message. A broker adds a fourth process doing the same again.
- The kernel transports reach about 40 µs median here, faster than at `iex`, because their readers stay busy and never fall asleep. But the 10,000-message bursts fill their buffers and **make the publisher wait** (back-pressure), giving worst cases of 10–30 ms. In our system that would mean one slow reader (say viz) delays the data for every other reader, including storage.
- **Redis could not keep up**: its slowest reader got 7,847 msg/s, because each `PUBLISH` waits for Redis's reply (one round trip per message).

### Overload (`max`, 1,000,000 messages): who drops, who blocks

| transport | lost | p50 µs | p99 µs | p99.9 µs | max µs | CPU cores | CPU µs per msg | slowest reader msg/s |
|---|---|---|---|---|---|---|---|---|
| ice-poll-1ms | 0 | 812 | 5,423 | 10,297 | 11,002 | 1.45 | 0.6 | 1,102,621 |
| shm-ring | 10,279 (0.34%) | 611 | 1,532 | 2,537 | 2,609 | 0.82 | 0.1 | 6,483,915 |
| journal-bin | 0 | 609 | 1,587 | 6,500 | 7,832 | 1.06 | 0.4 | 1,334,153 |
| uds-bin | 0 | 21 | 1,565 | 5,485 | 32,113 | 2.28 | 4.0 | 201,496 |
| tcp-bin | 0 | 28 | 7,365 | 14,352 | 21,316 | 2.21 | 9.4 | 79,981 |
| udp-bin | 26,354 (0.88%) | 19 | 925 | 3,824 | 15,974 | 2.03 | 5.2 | 134,690 |
| fifo-bin | 0 | 9 | 1,147 | 3,322 | 20,152 | 1.96 | 1.9 | 380,151 |
| mq-bin | 0 | 34 | 199 | 400 | 9,781 | 1.43 | 5.2 | 93,933 |
| zmq-bin | **1,771,203 (59%)** | 10,797 | 25,231 | 25,788 | 25,854 | 2.63 | 1.5 | 827,201 |
| ws-json | 0 | 21 | 904 | 5,026 | 5,460 | 2.64 | 10.8 | 83,519 |
| nats-bin | 0 | **124,715** | 200,016 | 208,142 | 208,273 | 4.96 | 2.9 | 621,031 |
| redis-bin | 0 | 131 | 732 | 2,632 | 24,642 | 1.71 | 63.8 | 8,963 |
| ice-poll-5ms | 0 | 3,178 | 9,126 | 13,074 | 13,705 | 1.29 | 0.5 | 1,224,273 |
| ice-event | 0 | 23 | 8,180 | 9,765 | 13,206 | 2.62 | 2.1 | 481,032 |
| ice-spin | 0 | 2 | 6,631 | 11,133 | 17,973 | 4.07 | 2.3 | 731,027 |

When the publisher outruns its readers, each design fails differently:

| What happens | Transports | Here |
|---|---|---|
| Publisher never waits; the oldest messages are overwritten | iceoryx2, shm-ring | iceoryx2 lost nothing: its publisher ran at 1.1 M msg/s, which 1 ms readers with a 16,384 buffer could follow. The ring's writer was 6× faster and lapped its readers: 0.34% lost. |
| Publisher never waits; whatever doesn't fit is dropped | UDP, ZeroMQ | UDP lost 0.9%. ZeroMQ lost 59% at its high-water mark. |
| Publisher waits for the slowest reader | Unix/TCP sockets, pipe, queue, WebSocket | Nothing lost; throughput limited to 80 k–380 k msg/s. |
| A broker queues the backlog | NATS | Nothing lost, but messages waited in the server: median 125 ms, worst 208 ms. |
| A round trip per message | Redis | 9 k msg/s. |

### Market closed (`idle`): polling has a price

| transport | CPU, % of one core (publisher + 3 readers + broker) |
|---|---|
| ice-poll-1ms | 16.0 |
| shm-ring | 11.6 |
| journal-bin | 12.5 |
| uds-bin, tcp-bin, fifo-bin, ws-json | 0.6–0.7 |
| udp-bin, mq-bin | 0.8 |
| zmq-bin | 1.0 |
| nats-bin | 1.1 |
| redis-bin | 1.3 |
| ice-poll-5ms | 4.3 |
| ice-event | 1.5 |
| ice-spin | 304.0 |

- Readers that sleep until the kernel wakes them cost almost nothing while nothing happens.
- Checking every 1 ms costs about 4% of a core per reader; every 5 ms, about 1%.
- Spinning burns one full core per reader doing nothing.

### iceoryx2: how should readers wait?

| | `ice-poll-5ms` | `ice-poll-1ms` | `ice-event` | `ice-spin` |
|---|---|---|---|---|
| Median latency at `iex` | 2.75 ms | 0.62 ms | 0.24 ms | 0.013 ms |
| Worst latency at `iex` | 9.4 ms | 3.9 ms | 25.6 ms | 12.5 ms |
| CPU µs per message at `sip` | 1.2 | 2.4 | 16.3 | 42.6 |
| Idle CPU, 4 processes | 4.3% | 16% | 1.5% | 304% |

Events give the best latency per CPU at low rates, but cost a system call per message at high rates. Spinning is what HFT firms do, and it only pays off on isolated cores on bare-metal Linux; on WSL2 its worst cases were no better than the others.

### Surprises

- **This run was 2–3× slower on every transport** than a partial run the day before, in both latency and CPU. For example, the Unix socket's median at `iex` was 209 µs here and 63 µs then. That points to the laptop's power state or background load, not to the transports. Within one run the ranking held.
- **The hand-written ring is only about 1.7× cheaper than iceoryx2** at `sip` (1.4 vs 2.4 µs per message), though 6× faster at raw throughput. iceoryx2's overhead is small for everything it adds.
- **A plain file journal performs like shared memory**: no loss, 1.3 M msg/s, 2.3 µs per message, because the file stays in the page cache (RAM). It also keeps every message for later replay.

## Decision

**Keep iceoryx2 for all data between components, as the step 3 plan says.**

| What we need | iceoryx2 | The best alternative, and why not |
|---|---|---|
| A slow or stuck reader must not stall the gateway | The publisher never waits | Sockets, pipes, queues and WebSocket block the publisher: 10–30 ms stalls at `sip` |
| No data lost in bursts | 0 lost in every profile | UDP and ZeroMQ drop under bursts |
| No single point of failure | No broker process | NATS and Redis add a server that every component depends on |
| Cheap at high rates | 1.2–2.4 µs per message | Kernel transports 13–19, brokers 41–70 |
| Snapshot for late joiners, type checks, crash cleanup | Built in (experiment 001) | The hand-written ring is cheaper but has none of these, and needs `unsafe` code we'd own |

How readers wait: **the doorbell** (`ice-event`), in the form the iceoryx2 authors show in their `event_based_communication` example:

- The gateway publishes a batch, then rings an iceoryx2 event **once**. The benchmark rang once per message, which is what made `ice-event` cost 16 µs per message at `sip`. One ring per Alpaca frame should cut that a lot; this is not measured yet.
- Readers sleep in an iceoryx2 **WaitSet** with the listener attached and a **3 s deadline**. A missed deadline means the gateway is gone (Paused), which replaces a hand-written heartbeat timer.
- Why the doorbell and not checking every 5 ms: delay is what matters most to us, and at our load the doorbell was among the fastest (0.24 ms median, 1.1 ms 1-in-100) while using the least CPU when idle (1.5% of a core for 4 processes).
- Why the doorbell is not much faster than sockets: at our load the delay is the cost of **waking a sleeping reader** (about 100–200 µs on WSL2), which every non-spinning method pays. iceoryx2's doorbell is itself a Unix datagram socket underneath (`UnixDatagramShmCountingBitSet` in the source).
- **No spinning on this machine.** WSL2 can't reserve a core, so spinning gave a 9 ms 1-in-100 delay and burned a core per reader. It only makes sense on bare-metal Linux with isolated cores. A later option for a strategy: spin for about 50 µs after each message, then go back to the doorbell.
- **The browser leg stays WebSocket + JSON from viz**, as planned. It costs about 2× binary framing, which is irrelevant at the rate viz forwards (top-of-book updates conflated to 100 ms).

Revisit this if:

- components move to **different machines** (then NATS, or UDP multicast and Aeron, become relevant)
- a strategy needs to react in **under 100 µs** (then events or spinning on pinned cores, on bare-metal Linux)
- we want to **replay the live stream** (a journal file was as cheap as shared memory here, and keeps history)

## Limits and open points

- **One machine, WSL2.** WSL2 runs Linux inside a Hyper-V virtual machine. Waking a sleeping thread costs more there than on bare-metal Linux (about 60–90 µs here), so every transport that wakes its reader through the kernel would look faster on real hardware. Rankings should hold; absolute numbers will not.
- **Localhost only.** All transports here are local. NATS, Redis, TCP and UDP can also cross machines, which shared memory can't. That doesn't matter for our single-machine setup.
- **One repetition, background noise.** The published numbers are from a single run, with no CPU pinning or isolation. Smoke runs of the same transport differed by up to 2–3× in median latency between runs, so treat small gaps (say, 60 vs 80 µs) as ties. Rerun with `./run.sh` (3 repetitions) to see the ranges.
- **Default settings.** Kernel limits (message queue depth, UDP buffers), NATS and Redis were left at their defaults. Raising them helps the kernel transports under bursts. Redis could also batch `PUBLISH` commands (pipelining), which would raise its throughput a lot.
- **3 subscribers.** The real system will have 2 to 4 readers (storage, viz, md-tail, later a strategy). With many more readers, fan-out cost per message grows for every kernel transport and broker, but not for shared memory.
- **The ring is a prototype.** `shm-ring` has no crash recovery, discovery, type checks or history. It measures the floor, not a production option.

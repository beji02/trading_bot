# System architecture

This doc is for a developer who knows C++ and Python and is new to Rust. It explains how the trading bot is split into separate programs, how those programs exchange data through shared memory, and what happens when one of them crashes.

It describes the design agreed for roadmap step 3 (live data). The gateway, `md_client`, `md-tail` and the viz Live tab are built; `storage` and `process-compose` are still **planned**. Sections 7 and 8 record the test run and the benchmark that confirmed the shared-memory library behaves as the design assumes.

## 1. Overview

The system is a set of **separate processes** (components). Each one has a single job:

```mermaid
flowchart LR
    Alpaca[("Alpaca<br/>WebSocket + REST")] --> GW["md-gateway-alpaca<br/>live market data"]
    GW ==>|"shared memory<br/>(iceoryx2)"| ST["storage<br/>writes Parquet"]
    GW ==>|"shared memory"| VZ["viz<br/>web backend"]
    GW ==>|"shared memory"| TL["md-tail<br/>debug printer"]
    VZ -->|"WebSocket, JSON"| BR["Browser<br/>Live tab"]
    ST --> Files[("data/live/iex/bars_1min/SYM/DATE.parquet")]
    PC["process-compose"] -.->|"starts, restarts on crash"| GW
    PC -.-> ST
    PC -.-> VZ
```

The design rests on three rules:

1. **No component crashes because another one did.** When a component it depends on disappears, it **pauses**, keeps retrying, and **resumes** on its own when the dependency is back.
2. **Any component can be recompiled and restarted on its own.** The others keep running and at most pause for a moment.
3. **Components depend only on a shared API**: the message types and channel names in the library (`src/msg.rs` and `src/md_services.rs`). They never depend on each other's internals. Changing the shared API means rebuilding every component that uses it. That's accepted.

There is **no central hub** process. Each component opens named channels in shared memory directly, so there's no middleman that could take everything down with it.

## 2. Components

| Component | Status | Job |
|---|---|---|
| `download` | built (step 1) | Fetches historical bars over REST into `data/{iex,sip}/…`. See `docs/downloader.md`. |
| `viz` | built (step 2, Live tab M4) | Web backend for the charts. It also reads live data from shared memory and forwards it to the browser. See [viz.md](viz.md) and [viz-live.md](viz-live.md). |
| `md-gateway-alpaca` | built (M2) | Owns the single Alpaca WebSocket connection. It turns Alpaca's messages into our own types and publishes them to shared memory. It owns the watchlist (at most 30 symbols on the free plan). See [md-gateway-process.md](md-gateway-process.md). |
| `storage` | planned (M3) | Subscribes to live bars and writes them to Parquet. After a pause it asks the gateway for today's bars and rewrites the files, so nothing is missing. |
| `md-tail` | built (M2) | Prints every message in readable form. It's the debugging tool, like `tcpdump` for our channels. |
| `tr-gateway-alpaca` | step 4 | Orders, fills, positions. |
| `process-compose` | planned (M5) | A process supervisor: starts the components, restarts any that crash, and restarts one by hand after you recompile it. |

Alpaca's free plan allows **one** streaming connection, so only one process may hold it. The gateway takes it, and every other component reads the gateway's output.

## 3. How components talk: shared memory with iceoryx2

### What shared memory is

Normally each process has private memory, and the operating system keeps processes apart. A shared-memory segment is a deliberate exception. It's a file in `/dev/shm`, which lives in RAM, and two processes **map** it into their address spaces. Their page tables then point at the same physical memory, so what one process writes, the other can read with no system call and no copy.

Each process sees the segment at a different address. Messages therefore can't contain pointers, a `String` or a `Vec`. They are **plain fixed-size structs** with a C memory layout (`#[repr(C)]`) that hold only numbers and fixed-size arrays. Nothing is serialized: the struct in memory *is* the message.

### Why a library

Getting shared memory right by hand is hard. You'd have to deal with torn reads, slots overwritten while someone is reading them, CPU reordering, crashed processes and mismatched layouts. We use **iceoryx2** (Eclipse Foundation, version 0.10.1, MIT/Apache licence). It handles all of that, and our own code needs no `unsafe`.

### The ownership hand-off

iceoryx2 splits the shared memory into a pool of chunks. **Each chunk has exactly one owner at a time:**

```mermaid
sequenceDiagram
    participant G as md-gateway (publisher)
    participant P as chunk pool (shared memory)
    participant S as storage (subscriber)
    participant V as viz (subscriber)
    G->>P: loan_uninit() — borrow an empty chunk
    Note over G: only the gateway can write this chunk
    G->>G: write_payload(top_of_book)
    G->>P: send() — the gateway gives the chunk up
    P-->>S: chunk number queued for storage
    P-->>V: chunk number queued for viz
    S->>P: receive() — read-only view, no copy
    V->>P: receive() — read-only view of the same chunk
    S->>P: drop the sample
    V->>P: drop the sample — last reader done, chunk returns to the pool
```

The rules that make this safe:

| Danger | What prevents it |
|---|---|
| Reading a half-written message | The writer owns the chunk until `send()`. Readers only ever see chunks that were already sent. |
| Writer reusing a chunk someone is reading | A chunk goes back to the pool only after the **last** reader drops it. The library counts readers. |
| Writing after sending | `send()` takes the sample **by value** (a Rust move), so code that touches it afterwards doesn't compile. |
| CPU or compiler reordering | Only a chunk number travels through lock-free queues inside the library, using release/acquire atomics, as with C++ `std::atomic`. |
| Pointers in a message | The `ZeroCopySend` derive accepts only self-contained `#[repr(C)]` types. A struct containing a `String` doesn't compile. |
| A crashed process | Its chunks are reclaimed when it's detected as dead (see section 7). A writer that dies before `send()` never publishes that chunk. |
| A slow or stuck reader | With "safe overflow", a full reader queue drops its **oldest** message. The writer never blocks. |
| Two programs disagreeing on a struct | Opening a channel with a different type is refused (`IncompatibleTypes`). Channel names also carry an API version (`v1`). |

Each message also carries a **sequence number** of our own, so a reader can tell that safe overflow dropped something and resynchronize.

### Messaging patterns we use

| Pattern | Used for |
|---|---|
| **Publish/subscribe** | Live top of book, trades and bars (one writer, many readers) |
| Publish/subscribe with **history 1** | The snapshot: the full current state. A reader that joins late receives the last one immediately. |
| **Request/response** | Commands, such as "add AAPL to the watchlist" or "send me today's bars". One request can get many responses. |

## 4. The shared API (M1)

The message types live in `src/msg.rs`, and every component compiles against them. They are `#[repr(C)]`, fixed size and `Copy`, with explicit padding and compile-time size checks. Prices are `Price`, a fixed-point `i64` of nano-dollars, so comparisons are exact. Fields that are logically enums (subscription state, session, upstream state, bar kind) are one-byte wrappers that are checked when read: if another process sends a bad value, it becomes an error rather than undefined behaviour, which is what an invalid Rust `enum` value would be. Details: [md-gateway.md](md-gateway.md#3-reference).

```mermaid
classDiagram
    class Price {
        i64 nano-dollars
    }
    class Symbol {
        [u8; 16]
    }
    class TopOfBook {
        +seq: u64
        +ts_ns: i64
        +recv_ns: i64
        +bid, ask: Price
        +bid_size, ask_size: u64
        +symbol: Symbol
        +bid_exchange, ask_exchange: u8
    }
    class Trade {
        +seq: u64
        +ts_ns: i64
        +recv_ns: i64
        +trade_id: u64
        +price: Price
        +size: u64
        +symbol: Symbol
        +exchange, tape: u8
    }
    class LiveBar {
        +seq: u64
        +ts_ns: i64
        +recv_ns: i64
        +open, high, low, close: Price
        +volume, trade_count: u64
        +vwap: Price
        +symbol: Symbol
        +kind: BarKindByte
    }
    class SymbolState {
        +top_of_book: TopOfBook
        +last_trade: Trade
        +day_volume: u64
        +last_update_ns: i64
        +symbol: Symbol
        +trading_status: [u8; 4]
        +reason: [u8; 8]
        +subscription: SubscriptionByte
    }
    class MdSnapshot {
        +seq: u64
        +ts_ns: i64
        +started_ns: i64
        +clock_offset_ns: i64
        +clock_error_ns: i64
        +symbol_count: u32
        +upstream: UpstreamByte
        +session: SessionByte
        +feed: LiveFeedByte
        +symbols: [SymbolState; 30]
    }
    MdSnapshot *-- SymbolState
    SymbolState *-- TopOfBook
    SymbolState *-- Trade
    TopOfBook --> Price
    TopOfBook --> Symbol
    Trade --> Price
    LiveBar --> Price
```

`ts_ns` is Alpaca's exchange timestamp and `recv_ns` is when our gateway received the WebSocket frame, so the delay can be measured and stored. The gateway takes `recv_ns` from its NTP-calibrated clock (`src/clock.rs`), not from the system clock, and publishes that calibration in the snapshot (`clock_offset_ns`, `clock_error_ns`) so readers can use the same clock. `started_ns` changes when the gateway restarts, which tells readers to reset their sequence counters.

The channels (iceoryx2 "services") are created by the gateway and opened by readers through `MdServices::open` in `src/md_services.rs`, so both sides use the same names and sizes. All names start with `trading_bot/v1/md/alpaca/`:

| Service | Pattern | Content |
|---|---|---|
| `top_of_book` | publish/subscribe | `TopOfBook`: best bid and best ask with their sizes (level 1 of the order book). Alpaca's API calls these "quotes". |
| `trades` | publish/subscribe | `Trade` |
| `bars` | publish/subscribe | `LiveBar`. `kind` is `Minute` (a new minute), `Updated` (Alpaca corrected an earlier minute) or `Backfill` (a minute fetched over REST that the stream missed). |
| `snapshot` | publish/subscribe, history 1 | `MdSnapshot`, published **every second and on every change**. It is both the snapshot and the **heartbeat**. |
| `cmd` | request/response | add or remove a symbol (at most 30), and today's bars (many `Bar` responses, then `End`) |
| `notify` | event (gateway → readers doorbell) | rung **once per published batch** (one Alpaca WebSocket frame), with every snapshot and after replies, so readers can sleep until there is something to read |
| `requests` | event (readers → gateway doorbell) | rung by a reader after it sends a request, and once when it starts (its "hello") |

## 5. Threads inside a component

iceoryx2's ports can't be moved between threads (they aren't `Send`). So in every component **one dedicated thread owns all iceoryx2 objects**, and the async (tokio) part talks to it through channels. This is the same "single owner" idea as the actor pattern.

```mermaid
flowchart LR
    subgraph gateway["md-gateway-alpaca process"]
        UP["stream task<br/>Alpaca WebSocket"] --> CORE["core task<br/>owns all state"]
        BF["backfill tasks<br/>REST bars"] --> CORE
        SE["calendar task<br/>clock + calendar"] --> CORE
        CORE -->|"to publish + wake"| IPC["ipc thread<br/>owns iceoryx2 ports"]
        IPC -->|"cmd requests"| CORE
    end
    IPC ==> SHM[("shared memory")]
    subgraph consumer["storage / viz / md-tail process"]
        IPC2["ipc thread (md_client)<br/>sleeps until a doorbell rings"] --> APP["tokio side<br/>component logic"]
        APP -->|"requests + wake"| IPC2
    end
    SHM ==> IPC2
    IPC2 -.->|"requests"| SHM
    SHM -.-> IPC
```

The consumer side is a shared module, `md_client`. It hands the component a channel of `MdUpdate` values (`Health(Live | Paused)`, `Snapshot`, `TopOfBook`, `Trade`, `Bar`, `Gap`) and a cloneable `MdRequests` handle for add, remove and today's bars. Details: [md-gateway-process.md](md-gateway-process.md).

How readers wait (decided in [experiment 002](experiments/002-ipc-benchmark.md)). This is the event-driven pattern from iceoryx2's own `event_based_communication` example:

- **Gateway:** its ipc thread publishes a whole batch (everything from one Alpaca WebSocket frame), then rings the `notify` doorbell **once**. One ring per batch keeps the cost of the wake-up system call low during bursts.
- **Readers:** the `md_client` ipc thread sleeps in an iceoryx2 **WaitSet** (`epoll` underneath) with the `notify` listener attached. When it wakes, it drains every subscriber, then sleeps again. That gave about 0.24 ms median latency and almost zero CPU while the market is closed.
- **Deadline:** the listener is attached with a **3 s deadline**. The gateway rings at least once per second (with each snapshot), so a missed deadline means the gateway is gone, and the reader switches to Paused.
- **Requests go the other way with the same idea.** A reader sends its request, then rings the `requests` doorbell; the gateway's ipc thread wakes, reads it and forwards it to the core. Nothing polls.
- **Inside one process** the tokio side wakes its own ipc thread with an in-process doorbell (an iceoryx2 `local_threadsafe` event) attached to the same WaitSet. So the ipc thread wakes for "there is something to publish" or "there is a request to send" as well as for the other process.
- **Late readers.** iceoryx2 hands the last snapshot (history 1) to a new reader only when the publisher next sends or updates its connections. So a reader rings `requests` once when it starts, and the gateway answers by updating its connections and ringing `notify`. A late reader is Live within milliseconds instead of waiting for the next snapshot.

## 6. Pausing and resuming

Every consumer tracks the gateway's health through the snapshot heartbeat:

```mermaid
stateDiagram-v2
    [*] --> Waiting
    Waiting --> Live: first snapshot
    Live --> Paused: no doorbell for 3 s (WaitSet deadline)
    Paused --> Live: snapshot again
    Live --> Live: sequence gap, so a Gap event is sent
```

A `Gap` means this reader was too slow and lost messages (or the gateway restarted). `md_client` doesn't fix it by itself; the component decides what to refill. viz reloads the chart's bars, and storage will ask the gateway for today's bars.

| What fails | What the others do |
|---|---|
| md-gateway crashes or is restarted | storage, viz and md-tail pause. viz shows a "paused" banner. When the gateway is back they resume, and storage refills today's bars. |
| Alpaca drops the connection | The gateway stays up and reports `upstream = Reconnecting` in the snapshot. Consumers display it. When it's live again, the gateway fetches the missed minutes over REST and publishes them as `Backfill` bars. |
| storage crashes | Nobody notices. On restart it refills from the gateway. |
| viz crashes | Only the browser page is affected. |
| A component's own critical task panics | That process exits, and process-compose restarts it. |

## 7. iceoryx2 test run (milestone M0)

Full write-up, code and run script: [experiment 001](experiments/001-iceoryx2-spike.md).

Before building on iceoryx2, a small test program checked each property the design relies on: two to four processes on this machine (WSL2, Linux kernel, `/dev/shm` = 7.7 GB) with a custom `#[repr(C)]` struct. All checks passed:

| Check | Result |
|---|---|
| A reader that starts late receives the last message (history 1) | ✅ It received the latest message immediately. |
| `kill -9` of the publisher | ✅ The reader kept running and detected silence after 1 s ("paused"). |
| The publisher restarted | ✅ The reader received data again **without reopening anything** ("resumed"), and its sequence check flagged the jump. |
| A reader holding samples and never releasing them | ✅ The publisher kept publishing with no errors. |
| `kill -9` of that reader | ✅ The next cleanup pass found it as a dead node and removed its resources. The publisher and other readers were unaffected. |
| Opening a channel with a different struct type | ✅ Refused: `IncompatibleTypes`. |
| Request/response with 50 responses to one request | ✅ All 50 arrived. |
| Latency with a reader polling every 5 ms | min 0.4 ms, median 3 ms. Polling adds up to 5 ms. That's negligible next to Alpaca's internet delay, and event-based waking can bring it to microseconds later. |

Lessons for the real implementation:

- **The defaults are too small for us.** A reader's buffer holds only **2** messages, history is **0**, and only **2** publishers are allowed per channel. Every service sets its own values (for example history 1 for `snapshot`, a buffer of thousands for `top_of_book`).
- **Dead-node cleanup.** iceoryx2 0.10 already cleans up dead nodes when a node is created or a service is opened. The gateway also calls `try_cleanup_dead_nodes()` every 10 s.
- iceoryx2 logs a warning when no config file exists. That's harmless; we set the log level to `Error`.

## 8. Why iceoryx2 and not something else (benchmark)

Full write-up, code and run script: [experiment 002](experiments/002-ipc-benchmark.md).

One publisher and 3 reader processes exchanged market-data-shaped messages through 12 ways of moving data between processes, under loads derived from real Alpaca data: iceoryx2, a hand-written shared-memory ring, a file journal, Unix/TCP/UDP sockets, named pipes, POSIX message queues, ZeroMQ, WebSocket with JSON, NATS and Redis.

| Finding | Consequence for the design |
|---|---|
| At our load (30 IEX symbols) every transport is fast enough: medians of 0.2–3 ms against Alpaca's tens of milliseconds | Latency doesn't decide the choice; robustness and cost do |
| Sockets, pipes, queues and WebSocket make the publisher wait for the slowest reader (10–30 ms stalls in bursts) | A slow viz could delay storage. iceoryx2 never blocks the gateway. |
| UDP and ZeroMQ drop messages under bursts | Ruled out |
| Shared memory costs 1.2–2.4 µs per message at 20,000 msg/s: kernel transports 13–19, NATS 41, Redis 70 | iceoryx2 is the cheapest option that also has discovery, type checks, history and crash cleanup |
| At our load the delay is set by waking the reader, not by moving data. The doorbell (iceoryx2 events) was among the fastest (0.24 ms median) and nearly free when idle; spinning gave bad tails on WSL2 and burns a core per reader | Readers sleep in a WaitSet until the gateway rings the `notify` doorbell, rung once per batch. A missed 3 s deadline means Paused. |

Decision: **keep iceoryx2** between components, and WebSocket + JSON only between viz and the browser.

## 9. Build order

| Milestone | Content |
|---|---|
| M0 ✅ | iceoryx2 test run (section 7) |
| M1 ✅ | `src/msg.rs`, the Alpaca streaming protocol (`src/alpaca_wire.rs`, `src/alpaca_stream.rs`) with reconnects, the **Alpaca simulator** (`src/alpaca_sim.rs`, `alpaca-sim`) it is tested against, live checks against Alpaca's test stream and IEX, and the market session from Alpaca's clock and calendar. See [md-gateway.md](md-gateway.md). |
| M2 ✅ | `md-gateway-alpaca`, `md_client`, `md-tail`. See [md-gateway-process.md](md-gateway-process.md). |
| M4 ✅ | The viz Live tab: watchlist with status, pause banner, live chart. Built before M3 to see live data sooner. See [viz-live.md](viz-live.md). |
| M3 (next) | `storage`: bars plus every top-of-book update and trade, with `recv_ns` |
| M5 | `process-compose`, kill tests, a real run during US market hours compared against downloaded IEX bars |

## 10. Limits

- **One machine only.** Shared memory doesn't cross the network. That's fine for now, because everything runs on one computer.
- **The gateway is the only source of Alpaca data**, because the free plan allows one connection. A standby gateway isn't possible. The mitigation is a fast restart plus refilling missed bars.
- **iceoryx2 is version 0.x.** Its API can change between releases, so the version is pinned in `Cargo.toml`.
- **Browsers can't read shared memory.** viz converts to JSON for the web page.
- **The system clock is unreliable on WSL2.** It runs 100–200 ms behind real time and swings within seconds ([experiment 003](experiments/003-wsl-clock.md)). So the gateway makes every timestamp from the raw counter calibrated with NTP (`src/clock.rs`), exact to about ±6 ms over the internet, and publishes the calibration in the snapshot for readers.

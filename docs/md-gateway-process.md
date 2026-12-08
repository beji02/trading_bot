# Market data gateway, part 2: the gateway process and its readers (M2)

This doc is for a developer who knows C++ and Python and is new to Rust. It covers milestone M2 of step 3 (live data): the `md-gateway-alpaca` process, which puts Alpaca's live data into shared memory, and the reader library `md_client`, which every other process uses to read it. The building blocks (message structs, the Alpaca stream client, the simulator) are in [md-gateway.md](md-gateway.md); the overall design is in [architecture.md](architecture.md).

## 1. Overview

```mermaid
flowchart LR
    A[("Alpaca<br/>or alpaca-sim")] -->|"WebSocket:<br/>live data"| G["md-gateway-alpaca"]
    A -->|"REST: today's bars,<br/>calendar"| G
    G ==>|"top_of_book, trades,<br/>bars, snapshot"| SHM[("shared memory<br/>iceoryx2")]
    G -.->|"rings the notify doorbell"| SHM
    SHM ==> T["md-tail"]
    SHM ==> V["viz (Live tab)"]
    SHM ==> L["later: storage,<br/>strategies"]
    T -.->|"requests + rings the<br/>requests doorbell"| SHM
    V -.->|"requests + rings the<br/>requests doorbell"| SHM
```

- **One gateway** owns the connection to Alpaca, the watchlist (up to 30 symbols) and the state of each symbol. It publishes every top-of-book update, trade and 1-minute bar, plus a **snapshot** of everything once a second.
- **Any number of readers** (up to 16) subscribe. They sleep until the gateway rings a doorbell; nobody polls.
- **Requests** go the other way: a reader asks the gateway to add or remove a symbol, or for today's bars, and rings the gateway's doorbell.
- **Crashes stay local.** If the gateway dies, readers notice within 3 s (no doorbell) and show *Paused*; when it is restarted they resume by themselves. If a reader dies, the gateway doesn't notice or care.

| File | Role |
|---|---|
| `src/md_services.rs` | The shared-memory services and their settings, used by the gateway and readers alike, plus the in-process doorbell. |
| `src/md_gateway.rs` | The gateway: the **core** (all state, one tokio task) and the **iceoryx2 thread** (all shared-memory ports). |
| `src/bin/md-gateway-alpaca.rs` | The gateway program: command-line options, `.env`, logging, Ctrl-C. |
| `src/md_client.rs` | The reader library: `MdClient` (updates in) and `MdRequests` (requests out). |
| `src/bin/md-tail.rs` | A reader that prints everything or a latency report, and a command line for requests. |
| `src/clock.rs` | The process clock: real time from the raw counter, calibrated with NTP (`now_ns`, `keep_calibrated`, `offset_ns`, `error_ns`, `raw_now_ns`, `calibrate`). |
| `src/signals.rs` | Waits for Ctrl-C or SIGTERM. |

## 2. How to run it

### Offline, with the simulator

Three terminals, any time of day:

```bash
cargo run --bin alpaca-sim                     # 1: fake Alpaca, market always open
cargo run --bin md-gateway-alpaca -- --sim     # 2: the gateway, pointed at the simulator
cargo run --bin md-tail                        # 3: print everything
```

`md-tail` prints one line per message, in New York time:

```
--- gateway LIVE
--- feed iex  upstream Live  session Regular  3 symbols
    AAPL active, MSFT active, SPY active
11:41:51.270  AAPL   TRADE  108.42  215
11:41:51.469  AAPL   TOB    108.41 x 108.42   7 x 3
11:41:50.000  AAPL   BAR    o 108.41 h 108.43 l 108.40 c 108.41  v 699
```

Requests from a fourth terminal:

```bash
cargo run --bin md-tail -- add NVDA        # added NVDA
cargo run --bin md-tail -- remove NVDA     # removed NVDA
cargo run --bin md-tail -- bars AAPL       # today's 1-minute bars, oldest first
cargo run --bin md-tail -- watchlist       # one table of the gateway's state
cargo run --bin md-tail -- --only AAPL     # tail one symbol
```

**Crash test:** `kill -9` the gateway (`pkill -9 md-gateway`). Within 3 s `md-tail` prints `*** gateway PAUSED`. Start the gateway again: `md-tail` prints `--- gateway LIVE` and data flows, without restarting `md-tail`. In the simulator terminal, `drop` cuts the Alpaca connection instead: `md-tail` stays LIVE, the status line shows `upstream Reconnecting` then `Live`, and the bars made meanwhile arrive marked `(backfill)`.

### Measuring latency

`md-tail --latency` prints no messages, only a latency report every 10 s (`--every N` changes it). `--only` still filters symbols.

```bash
cargo run --release --bin md-tail -- --latency
```

```
12:40:16.412 last 10 s             exchange → gateway (ms)             gateway → md-tail (ms)              exchange → md-tail (ms)
                          count         min     p50     p99     max         min     p50     p99     max         min     p50     p99     max
  top_of_book               925          54      58     124     125        0.15    0.37    1.01    1.24          54      58     125     125
  trades                     27          54      58     125     125        0.16    0.40    0.81    0.81          55      58     126     126
  bars                        0
  gateway clock calibrated with NTP, exact to ±5.44 ms (the system clock is 171 ms behind it right now)
```

The values are the minimum, the median (p50), the 99th percentile (p99) and the maximum over the last 10 s, in milliseconds.

Each message carries two timestamps, both UTC nanoseconds since 1970: `ts_ns`, set by the exchange (by Alpaca for bars), and `recv_ns`, set by the gateway when the WebSocket frame arrives. `md-tail` reads the clock a third time when the message reaches it.

| Column | Computed as | What it covers |
|---|---|---|
| exchange → gateway | `recv_ns − ts_ns` | IEX → Alpaca → internet → our gateway. Its floor is half the network round trip to Alpaca, about 52 ms from here. |
| gateway → md-tail | `now − recv_ns` | Our own pipeline: core task, ipc thread, shared memory, doorbell, the reader's thread. |
| exchange → md-tail | `now − ts_ns` | The total: from the event to the moment it shows up in a reader. |

Bars are counted only when they are new minutes (not `Updated` or `Backfill`), and measured from the **end** of their minute, since `ts_ns` is the minute's start.

#### The clock behind the timestamps

On WSL2 the system clock (what `Utc::now()` reads) is 100–200 ms behind real time and swings within seconds; at first that made exchange → gateway negative. The machine's raw counter (`CLOCK_MONOTONIC_RAW`, nanoseconds since boot) doesn't swing. The investigation is [experiment 003](experiments/003-wsl-clock.md).

So every timestamp the gateway makes comes from `clock::now_ns()`, which is `raw counter + offset`:

- At startup the gateway asks an NTP server (`--ntp-server`) for the time 8 times, keeps the answer with the shortest round trip, and sets the offset. It waits at most 5 s; it repeats every 5 minutes, or every 30 s while the server can't be reached. Each calibration is logged, with how far the system clock is off and how much the offset moved.
- Each snapshot carries the calibration: `clock_offset_ns` and `clock_error_ns` (half the NTP round trip; 0 if the gateway never calibrated). Readers on the same machine read the same raw counter, so `raw counter + clock_offset_ns` gives them exactly the gateway's clock. That's what `md-tail` uses for `now`.
- Without a calibration (`--no-ntp`, or no answer at startup), the offset is taken from the system clock once, and `md-tail` warns that the numbers may be off.

```mermaid
sequenceDiagram
    participant N as NTP server
    participant X as IEX exchange
    participant A as Alpaca
    participant G as md-gateway-alpaca
    participant T as md-tail
    G->>N: calibrate: offset = real time − raw counter (startup, then every 5 min)
    G->>T: snapshot with clock_offset_ns, clock_error_ns
    X->>A: event, stamped ts_ns (exchange clock)
    A->>G: WebSocket frame over the internet
    Note over G: recv_ns = raw counter + offset
    G->>T: shared memory + notify doorbell
    Note over T: now = raw counter + clock_offset_ns
    Note over X,G: exchange → gateway = recv_ns − ts_ns
    Note over G,T: gateway → md-tail = now − recv_ns
```

**With the simulator** the exchange column shows how far the system clock is behind real time, not a network delay: `alpaca-sim` stamps its events with the system clock.

### Against Alpaca

```bash
cargo run --release --bin md-gateway-alpaca            # IEX feed, keys and URLs from .env
cargo run --release --bin md-gateway-alpaca -- --feed test --symbols FAKEPACA   # Alpaca's test stream
```

Alpaca allows **one** stream connection per account: stop the live tests and other stream clients first. The free plan gives the IEX feed (`--feed iex`); outside 04:00–20:00 New York time it is silent, which is normal. A run on 2026-12-08 at 11:54 New York time with AAPL, MSFT and SPY gave, in 60 s, about 5,500 top-of-book updates, 98 trades and one bar per symbol per minute; the startup backfill found 145–157 bars per symbol since 04:00.

### Tests

```bash
cargo test                                   # everything, ~5 s
cargo test --test md_gateway_e2e             # simulator + gateway + readers, ~2 s
```

The end-to-end tests run the simulator, the gateway and readers in one test process, each test with its own service names, so they don't collide. One test starts the real `md-gateway-alpaca` binary and kills it with SIGKILL.

## 3. Reference

### `md-gateway-alpaca` options

| Option | Default | Meaning |
|---|---|---|
| `--feed` | `iex` | `iex` (free), `sip` (paid), or `test` (symbol `FAKEPACA`, any time; no backfill) |
| `--symbols` | `AAPL,MSFT,SPY` | The watchlist **only when no saved watchlist exists** |
| `--sim` | off | Use `alpaca-sim` on its default ports (`ws://127.0.0.1:47500`, `http://127.0.0.1:47501`); keys from `.env` if set, else dummies |
| `--watchlist` | `data/live/watchlist.json` | Saved after every change, loaded at startup. Delete it to start over from `--symbols`. |
| `--log-dir` | `logs` | One file per day: `md-gateway-alpaca.YYYY-MM-DD.log` |
| `--ntp-server` | `time.cloudflare.com:123` | Calibrates the clock behind every timestamp, at startup (waiting at most 5 s) and every 5 minutes |
| `--no-ntp` | off | Don't calibrate: timestamps follow the system clock, which swings by about 100 ms on WSL2 |

Without `--sim` it reads `APCA_STREAM_URL` (optional), `APCA_DATA_URL`, `APCA_API_BASE_URL` and the keys from `.env`. It stops cleanly on Ctrl-C or SIGTERM. A second gateway on the same machine fails at startup with "Is another md gateway already running?".

### The shared-memory services (`md_services`)

All names start with `trading_bot/v1/md/alpaca/` (`DEFAULT_PREFIX`). The `v1` means a component built against a different message layout never connects.

| Service | Pattern | Payload | Settings |
|---|---|---|---|
| `top_of_book` | publish-subscribe | `TopOfBook` | buffer 4,096 per reader |
| `trades` | publish-subscribe | `Trade` | buffer 4,096 per reader |
| `bars` | publish-subscribe | `LiveBar` | buffer 8,192 per reader |
| `snapshot` | publish-subscribe | `MdSnapshot` | history 1: a new reader gets the latest one at once |
| `cmd` | request-response | `MdRequest` → `MdResponse` | up to 4 open requests per reader, 1,100 responses each |
| `notify` | event (doorbell) | none | rung by the gateway: "something new to read" |
| `requests` | event (doorbell) | none | rung by a reader: "I sent a request" or "I just started" |

Every publish-subscribe service allows **one publisher** (that's what stops a second gateway) and 16 readers. Buffers use **safe overflow**: when a slow reader's buffer is full, its oldest message is dropped instead of the gateway waiting. The reader notices from the sequence numbers (a `Gap` update). The gateway never blocks on a reader.

### Requests

| Request | Answers | Notes |
|---|---|---|
| `AddSymbol(S)` | `Ok("added S")`, `Ok("S is already watched")` or `Rejected("watchlist full (30 symbols)")` | Subscribes at Alpaca, fetches S's bars for today, saves the watchlist |
| `RemoveSymbol(S)` | `Ok("removed S")` or `Rejected("S is not in the watchlist")` | Unsubscribes, forgets S's state |
| `TodayBars(S)` | one `Bar` per minute, oldest first, then `End`; or `Rejected` | Backfilled and live bars together, at most 1,099 |

`Ok`, `Rejected` and `End` are the last answer of a request (`MdResponse::is_last()`).

### The reader library (`md_client`)

```rust
let mut client = MdClient::start(ClientConfig::new("my-reader"))?;
while let Some(update) = client.updates.recv().await {
    match update {
        MdUpdate::Snapshot(snapshot) => { /* full state, about once a second */ }
        MdUpdate::TopOfBook(top) => { /* every change of best bid/ask */ }
        MdUpdate::Trade(trade) => {}
        MdUpdate::Bar(bar) => { /* Minute, Updated or Backfill */ }
        MdUpdate::Health(Health::Paused) => { /* gateway gone: show it, data is frozen */ }
        MdUpdate::Health(Health::Live) => { /* gateway (back): reload what matters */ }
        MdUpdate::Gap { stream, missed } => { /* this reader was too slow and lost messages */ }
    }
}
let bars = client.requests.today_bars(Symbol::new("AAPL")?).await?;   // MdRequests is Clone
```

| Item | Meaning |
|---|---|
| `ClientConfig` | `prefix`, `name` (shown by `iox2 node list`), `paused_after` (3 s), `request_timeout` (5 s) |
| `MdClient` | `updates`: a tokio channel of `MdUpdate`; `requests`: an `MdRequests`. Dropping it stops its thread and closes its ports. |
| `MdRequests` | `add_symbol`, `remove_symbol` (return the gateway's message), `today_bars` (returns `Vec<LiveBar>`) |
| `RequestError` | `GatewayNotRunning` (answered at once), `Timeout`, `Rejected(message)`, `Closed` |
| `Health::Live` | Snapshots arrive. The gateway process is up; whether *Alpaca* is reachable is in `snapshot.upstream`. |
| `Health::Paused` | No doorbell for `paused_after`. The gateway crashed, hangs, or was never started. |

### Files

- `data/live/watchlist.json`: `{"symbols": ["AAPL", "MSFT", "SPY"]}`, written through a temporary file and a rename, so a crash can't leave half a file.

## 4. How the code works

### Structure

```mermaid
classDiagram
    direction LR
    class GatewayConfig {
        +feed, stream: StreamConfig
        +bars_api, calendar_api
        +prefix, watchlist_path
        +default_symbols
        +snapshot_every, backfill_repeat
    }
    class Core {
        <<md_gateway, tokio task>>
        -watchlist: Vec~Symbol~
        -rows: Symbol to Row
        -upstream, session, schedule
        -seq: one counter per service
        -on_stream(event)
        -on_request(request)
        -on_backfill(bars)
        -on_timer()
        -push_snapshot()
    }
    class Row {
        -state: SymbolState
        -bars: time to LiveBar
        -recent_trades
        -day_volume()
    }
    class Outbox {
        -pending: Vec~Outbound~
        -push(message)
        -flush() send + wake
    }
    class GatewayPorts {
        <<md_gateway, iceoryx2 thread>>
        -4 publishers, server
        -notify notifier
        -requests listener
        -serve() WaitSet loop
        -publish_all()
        -greet_new_readers()
    }
    class MdServices {
        <<md_services>>
        +open(node, prefix)
    }
    class WakeSender {
        +wake()
    }
    class MdClient {
        +updates: Receiver~MdUpdate~
        +requests: MdRequests
        +start(config)
    }
    class Reader {
        <<md_client, iceoryx2 thread>>
        -health, last_seq
        -in_flight requests
        -drain()
        -check_seq()
        -check_in_flight()
    }
    class MdRequests {
        +add_symbol()
        +remove_symbol()
        +today_bars()
    }
    GatewayConfig --> Core : builds
    Core *-- Row : one per symbol
    Core *-- Outbox
    Outbox --> WakeSender : rings
    Outbox ..> GatewayPorts : batches of Outbound over a channel
    GatewayPorts ..> Core : IncomingRequest over a channel
    GatewayPorts --> MdServices : opens
    MdClient *-- MdRequests
    MdClient --> Reader : runs in its thread
    MdRequests --> WakeSender : rings
    Reader --> MdServices : opens
```

### Threads: why there are two halves

iceoryx2 ports (publishers, subscribers, listeners) are not `Send`: they must stay on the thread that created them. tokio may move a task to any of its threads. So each process that uses shared memory has **one ordinary thread that owns every iceoryx2 object**, and talks to the tokio side through channels. The thread sleeps in an iceoryx2 `WaitSet` (epoll underneath) until a doorbell rings.

The tokio side needs to wake that thread too. That is the **in-process doorbell** (`wake_pair()` in `md_services`): an iceoryx2 event of the `local_threadsafe` kind, whose notifier can be used from any thread and whose listener sits in the same `WaitSet`. So the thread wakes for both: another process ringing, or its own process handing it work.

```mermaid
flowchart LR
    subgraph gw["md-gateway-alpaca"]
        direction TB
        S["stream task<br/>alpaca_stream::run"] -->|"StreamEvent"| C["core task"]
        B["backfill tasks<br/>REST"] -->|"bars"| C
        K["calendar task<br/>REST"] -->|"Schedule"| C
        C -->|"Vec#lt;Outbound#gt; +<br/>in-process doorbell"| I["iceoryx2 thread<br/>WaitSet"]
        I -->|"IncomingRequest"| C
    end
    subgraph rd["a reader (md-tail, viz)"]
        direction TB
        R["iceoryx2 thread<br/>WaitSet"] -->|"MdUpdate"| APP["the program's tasks"]
        APP -->|"request +<br/>in-process doorbell"| R
    end
    I ==>|"publish, then ring notify"| R
    R -.->|"request, then ring requests"| I
```

### One frame from Alpaca to a reader

```mermaid
sequenceDiagram
    participant A as Alpaca
    participant S as stream task
    participant C as core task
    participant I as gateway iceoryx2 thread
    participant R as reader iceoryx2 thread
    participant P as reader program
    A->>S: text frame [q, q, t]
    Note over S: recv_ns = now, parse
    S->>C: Batch([TopOfBook, TopOfBook, Trade])
    Note over C: seq numbers, update rows,<br/>queue 3 Outbound
    C->>I: one Vec#lt;Outbound#gt;, ring in-process doorbell
    I->>I: wakes, publishes 3 samples
    I->>R: ring notify (once for the batch)
    R->>R: wakes, drains snapshot, top_of_book, trades, bars
    R->>P: 3 MdUpdate on a tokio channel
```

A batch is the unit everywhere: one WebSocket frame becomes one `Vec<Outbound>`, one channel send, one wake-up, and one doorbell for the readers. When Alpaca is busy, several batches can queue up while the iceoryx2 thread is publishing; it then publishes them all and rings once.

### A request, both ways

```mermaid
sequenceDiagram
    participant T as md-tail
    participant R as md-tail iceoryx2 thread
    participant I as gateway iceoryx2 thread
    participant C as core task
    T->>R: add_symbol(MSFT): channel + in-process doorbell
    R->>I: request AddSymbol(MSFT) (shared memory)
    R->>I: ring requests
    I->>C: IncomingRequest { id, request }
    Note over I: keeps the open request under id
    C->>C: watchlist += MSFT, save file,<br/>subscribe at Alpaca, start backfill
    C->>I: Reply { id, [Ok("added MSFT")] } + snapshot
    I->>R: response Ok, then the snapshot
    I->>R: ring notify
    R->>T: "added MSFT"
```

If no gateway is running, iceoryx2 reports that the request reached no server, and the reader answers `GatewayNotRunning` at once. A request without an answer fails with `Timeout` after 5 s.

### A reader that starts late

The snapshot service keeps the last snapshot (history 1). iceoryx2 hands it to a new subscriber only when the publisher next refreshes its connections. So a new reader rings `requests` right after it starts. The gateway then refreshes the connections of all its publishers (`greet_new_readers`), which delivers the stored snapshot, and rings `notify`. The new reader has the full state within milliseconds, not at the next heartbeat. Gateways and readers can start in any order.

### Health and gaps in the reader

```mermaid
stateDiagram-v2
    [*] --> Waiting
    Waiting --> Live: first snapshot
    Waiting --> Paused: no doorbell for 3 s
    Live --> Paused: no doorbell for 3 s
    Paused --> Live: a snapshot arrives
```

The gateway rings `notify` at least once a second (the snapshot heartbeat), so 3 s of silence means it is gone. The reader's `WaitSet` gives this for free: the `notify` listener is attached with a **deadline** of `paused_after`, and the `WaitSet` reports a missed deadline.

Every message carries a `seq`, one counter per service. For each stream the reader remembers the last `seq`:

```mermaid
flowchart TD
    M["message with seq"] --> F{"first message<br/>on this stream?"}
    F -->|"yes"| OK["deliver"]
    F -->|"no"| J{"seq = last + 1?"}
    J -->|"yes"| OK
    J -->|"seq > last + 1"| GAP["emit Gap { missed }, then deliver"]
    J -->|"seq ≤ last"| RST["gateway restarted: no gap, deliver"]
```

A snapshot with a different `started_ns` also resets the counters, since that is a new gateway process.

### Backfill: no missing minutes

Live bars only cover the time we were subscribed. The rest comes from Alpaca's REST API ("bars since New York midnight"):

```mermaid
flowchart TD
    W{"when?"} -->|"gateway start"| ALL["all symbols"]
    W -->|"AddSymbol"| ONE["that symbol"]
    W -->|"Alpaca connection back<br/>after Reconnecting"| ALL
    W -->|"new trading day"| ALL
    ALL --> FETCH["REST: bars since midnight"]
    ONE --> FETCH
    FETCH --> MERGE{"each bar: already have<br/>this minute?"}
    MERGE -->|"yes"| KEEP["keep ours (live wins)"]
    MERGE -->|"no"| ADD["add, publish as kind Backfill"]
    FETCH --> AGAIN["70 s later: fetch once more"]
    AGAIN --> MERGE
```

The second fetch exists because right after a reconnect, Alpaca's REST API may not have the newest minute yet. Fetching again a minute later catches it. The end-to-end test compares the gateway's bars with the simulator's own record after a dropped connection.

### Day volume

`day_volume` = the volume of all of today's bars + the trades received since the last bar's minute ended. When a minute bar arrives, trades from that minute are dropped from the second part, so nothing is counted twice. On the free IEX feed, both bars and trades are IEX only, so this is IEX volume, not the whole market's.

### Shutdown

Ctrl-C ends the core's loop. Dropping the core closes the stream's command channel (the stream task closes the WebSocket) and the outbound channel; the core then rings the iceoryx2 thread, which finds the channel closed, drops its ports and exits. Readers see the gateway go quiet and pause. After a `kill -9` nothing is cleaned up. The next iceoryx2 process to start removes the dead process's leftovers (iceoryx2 does this when a node is created), so the new gateway can create its publishers again.

### Tests

| File | What it covers |
|---|---|
| `src/md_services.rs` (unit) | The in-process doorbell wakes a `WaitSet` from another thread; a second publisher or server is refused |
| `src/md_gateway.rs` (unit) | Watchlist file round trip; day volume; New York midnight with daylight saving; REST bars to `LiveBar` |
| `tests/md_gateway_e2e.rs` | Data reaches readers with growing `seq` and `recv_ns`; a late reader gets the snapshot within 500 ms; readers pause when the gateway stops and resume when it returns; a dropped Alpaca connection keeps readers live and backfills every missed bar; wrong keys show `AuthFailed`; add/remove/full watchlist and the saved file; today's bars mix backfill and live; a second gateway is refused; requests fail fast without a gateway; the watchlist survives a restart; **the real binary killed with SIGKILL and started again** |

## 5. Rust for C++ developers

| Rust | Closest C++ | Note |
|---|---|---|
| `Send` / not `Send` | "this object must stay on its thread" in a comment | The compiler enforces it. iceoryx2 ports aren't `Send`, so trying to move one into a tokio task is a compile error, which is why the iceoryx2 thread exists. |
| `std::sync::mpsc` vs `tokio::sync::mpsc` | a blocking queue vs an awaitable one | The iceoryx2 thread uses the std one (`try_recv`, never blocks); tokio tasks `await` the tokio one. A tokio sender also has `blocking_send` for plain threads. |
| `oneshot::channel` | `std::promise` / `std::future` | Carries one answer back: each request's reply. |
| `fn run(.., shutdown: impl Future<Output = ()>)` | a template parameter | The caller decides what "stop" means: Ctrl-C in the binary, a test's signal in tests. |
| `tokio::pin!(shutdown)` | | A future must not move once polled; `pin!` fixes it in place so `select!` can poll it again on every loop. |
| `waitset.wait_and_process_once(\|id\| { .. })` | a callback lambda capturing by reference | The closure borrows `running`, the ports and the channels mutably while the call runs. The borrow checker is why the `notify` listener lives outside `Reader`: the `WaitSet` borrows it for as long as it is attached. |
| `Box<MdSnapshot>` | `std::unique_ptr` | The snapshot is 6 KB; boxing it keeps enum values and channel messages small. |
| `impl Drop for MdClient` | destructor | Closes the updates channel first, then asks the thread to stop and joins it. Without closing first, the thread could block forever on a full channel. |
| `fn ice<E: Debug>(what) -> impl FnOnce(E) -> anyhow::Error` | a function returning a lambda | Used as `.map_err(ice("creating the WaitSet"))` to turn iceoryx2's error types into one readable error. |

## 6. Limits and next steps

- **One machine.** Shared memory doesn't cross machines. A second machine would need a bridge (iceoryx2 offers a Zenoh-based tunnel).
- **IEX only on the free plan.** Prices, sizes and volume are IEX's share of the market (about 2–3 %); the top of book is IEX's own book, often wider than the national best.
- **The snapshot is copied** (6 KB) once a second per reader. Fine at this size; it could be loaned and written in place if it grows.
- **Requests are not authenticated.** Any local process can change the watchlist.
- **Next:** M4 shows this data in the browser ([viz-live.md](viz-live.md)); M3 stores the bars and every top-of-book update and trade (with `recv_ns`) to Parquet; M5 runs everything under process-compose.

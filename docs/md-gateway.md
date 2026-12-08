# Market data gateway, part 1: shared types, Alpaca stream and simulator (M1)

This doc is for a developer who knows C++ and Python and is new to Rust. It covers milestone M1 of step 3 (live data): the building blocks the market data gateway is made of. Part 2, [md-gateway-process.md](md-gateway-process.md), puts them into the `md-gateway-alpaca` process and shows how other processes read its data. The overall design is in [architecture.md](architecture.md).

## 1. Overview

M1 adds five pieces:

| File | Role |
|---|---|
| `src/msg.rs` | **The shared API.** The `#[repr(C)]` structs every component exchanges through shared memory: `TopOfBook`, `Trade`, `LiveBar`, `SymbolState`, `MdSnapshot`, `MdRequest`, `MdResponse`. Also the exact `Price` type and `Symbol`. |
| `src/alpaca_wire.rs` | **Alpaca's JSON protocol** as Rust types, used by both the client and the simulator, plus the conversions to and from our structs. |
| `src/alpaca_stream.rs` | **The client.** One async task that connects, logs in, subscribes, delivers data, and reconnects by itself. |
| `src/alpaca_sim.rs`, `src/bin/alpaca-sim.rs` | **The simulator.** A local server that speaks the same protocol (WebSocket stream plus the REST bars, clock and calendar), generates a fake market, and can misbehave on command. |
| `src/session.rs`, additions to `src/alpaca.rs` | **Market hours.** Alpaca's clock and calendar, and whether it is now pre-market, regular, after-hours or closed. |

How the data changes shape on its way in:

```mermaid
flowchart LR
    A[("Alpaca or alpaca-sim<br/>WebSocket")] -->|"text frame:<br/>JSON array"| W["Vec#lt;ServerMsg#gt;<br/>alpaca_wire"]
    W -->|"into_event()<br/>prices to fixed point"| E["MarketEvent<br/>TopOfBook / Trade / LiveBar / Status"]
    E -->|"one frame =<br/>one batch"| B["StreamEvent::Batch<br/>on a tokio channel"]
    B -->|"md_gateway: publish,<br/>then ring the doorbell once"| S[("iceoryx2<br/>shared memory")]
```

**Naming:** best bid and best ask with their sizes are called **top of book** everywhere in our code (`TopOfBook`, service `top_of_book`). Alpaca calls them "quotes", so that word only appears where we talk to Alpaca's API (the `quotes` channel, the `"q"` message).

> The diagrams use Mermaid. GitHub renders them; in VS Code use the **Markdown Preview Mermaid Support** extension. `#lt;` and `#gt;` are Mermaid's escapes for `<` and `>`.

## 2. How to run it

### Tests

```bash
cargo test                                   # unit tests + client-against-simulator tests (~1 s)
cargo test --test alpaca_stream_sim          # only the simulator scenarios
```

The live tests use the real Alpaca stream with the keys in `.env` and are skipped by default. Alpaca allows **one** stream connection per account, so don't run them while another stream client is connected:

```bash
cargo test --test live_alpaca_stream -- --ignored --nocapture    # ~90 s
```

It checks Alpaca's test stream (symbol `FAKEPACA`, works at any hour), then the real IEX feed with AAPL. A run on 2026-12-08 during regular hours printed:

```
test/FAKEPACA: live=true subscribed=[Symbol(FAKEPACA)] rejected=None top_of_book=4 trades=4 bars=0 statuses=0
clock: open=true session=Regular
iex/AAPL: live=true subscribed=[Symbol(AAPL)] rejected=None top_of_book=785 trades=43 bars=1 statuses=0
```

The free IEX feed accepts the `statuses` channel (no rejection). Status messages only arrive when a status changes, so seeing none is normal.

### The simulator

```bash
cargo run --bin alpaca-sim                                   # stream on 127.0.0.1:47500, REST on 127.0.0.1:47501
cargo run --bin alpaca-sim -- --top-of-book-per-sec 20 --bar-secs 5   # busier, faster bars
```

Any client that speaks Alpaca's protocol can connect to `ws://127.0.0.1:47500/v2/iex`; any non-empty key and secret are accepted. The easiest way to use it is `md-gateway-alpaca --sim`, which points the gateway at both ports without touching `.env` (see [md-gateway-process.md](md-gateway-process.md#2-how-to-run-it)).

The simulator's market **never closes**: its calendar says every day runs 00:00–23:59 New York time, so everything can be tested at night and at weekends. Each symbol starts with `--history-bars` (default 240) made-up closed bars, so charts aren't empty.

While it runs, type commands to cause trouble:

| Command | Effect |
|---|---|
| `drop` | Closes every connection abruptly (no WebSocket close frame), like a network cut |
| `freeze` | Current connections stop reading and writing but stay open, like a hung server |
| `pause` / `resume` | Stops or restarts market data; control messages still flow |
| `reject-auth on` / `off` | Answers logins with error 402 (bad keys) |
| `status AAPL H T12` | Sends a trading status (here: halted, reason T12); `status AAPL T` resumes |
| `info` | Connections and subscribed symbols |
| `quit` | Stops the simulator |

## 3. Reference

### Prices: `Price`

`Price` is a **fixed-point** number: an `i64` count of **nano-dollars** (10⁻⁹ $). $189.10 is stored as `189_100_000_000`.

- Comparisons and sums are exact: `0.1 + 0.2 == 0.3` holds for `Price`, not for `f64`.
- `"189.10".parse::<Price>()` parses a decimal string exactly (up to 9 decimals). `Display` prints at least 2 decimals: `189.10`, `0.0001`.
- Alpaca sends prices as JSON numbers. `Price::from_f64` multiplies by 10⁹ and rounds to the nearest integer. This gives the exact decimal for any price below about $4.5 million with up to 9 decimals; a unit test checks 1,000+ values against exact string parsing.
- `+` and `-` work between prices; there is deliberately no `Price * Price`.

### Symbols and short text

- `Symbol` is 16 ASCII bytes, zero padded. `Symbol::new("BRK.B")` accepts upper-case letters, digits, `.`, `/` and `-`, 1 to 16 characters; anything else is an error.
- Short text fields (trading status code, reason code, response message) are fixed `[u8; N]` arrays. `fixed_text` fails if the text doesn't fit; `fixed_text_lossy` cuts it; `text()` reads it back.

### Enums stored as one byte

A Rust `enum` with an invalid value is undefined behaviour, and a buggy or newer process could write any byte into shared memory. So each enum-like field is stored as a one-byte wrapper and checked when read:

| Enum | Byte wrapper | Values |
|---|---|---|
| `Subscription` | `SubscriptionByte` | Pending, Active, Rejected |
| `Upstream` | `UpstreamByte` | Connecting, Live, Reconnecting, AuthFailed |
| `Session` | `SessionByte` | Closed, Pre, Regular, After |
| `BarKind` | `BarKindByte` | Minute, Updated (a late correction of an earlier minute), Backfill (fetched from REST by the gateway) |
| `LiveFeed` | `LiveFeedByte` | Iex, Sip, Test |
| `RequestKind` | `RequestKindByte` | AddSymbol, RemoveSymbol, TodayBars |
| `ResponseKind` | `ResponseKindByte` | Ok, Rejected, Bar, End |

Writing is type-safe (`bar.kind = BarKind::Updated.into()`); reading is checked (`bar.kind.get()` returns `Result<BarKind, MsgError>`).

### Message structs

All are `#[repr(C)]` (C layout, field order kept), `Copy`, fixed size, with explicit padding fields (`_pad`) so no byte is ever uninitialised. Sizes are checked at compile time:

| Struct | Bytes | Fields |
|---|---|---|
| `TopOfBook` | 80 | `seq`, `ts_ns`, `recv_ns`, `bid`, `ask`, `bid_size`, `ask_size`, `symbol`, `bid_exchange`, `ask_exchange` |
| `Trade` | 72 | `seq`, `ts_ns`, `recv_ns`, `trade_id`, `price`, `size`, `symbol`, `exchange`, `tape` |
| `LiveBar` | 104 | `seq`, `ts_ns` (start of the minute), `recv_ns`, `open`, `high`, `low`, `close`, `volume`, `trade_count`, `vwap`, `symbol`, `kind` |
| `SymbolState` | 200 | `top_of_book`, `last_trade`, `day_volume`, `last_update_ns`, `symbol`, `trading_status`, `reason`, `subscription` |
| `MdSnapshot` | 6,048 | `seq`, `ts_ns`, `started_ns` (when this gateway process started), `clock_offset_ns` and `clock_error_ns` (the gateway's clock calibration, see [md-gateway-process.md](md-gateway-process.md#measuring-latency)), `symbol_count`, `upstream`, `session`, `feed`, `symbols: [SymbolState; 30]` (use `symbols()` to get only the used rows) |
| `MdRequest` | 24 | `symbol`, `kind`; build with `MdRequest::new(kind, symbol)` |
| `MdResponse` | 176 | `bar`, `message`, `kind`; build with `ok(..)`, `rejected(..)`, `bar(..)`, `end()`; `is_last()` tells whether more responses follow |

Times are nanoseconds since 1970 (UTC). `ts_ns` is the exchange's time, `recv_ns` the moment our stream client received the WebSocket frame. The difference is the delay from the exchange to us, which matters for HFT research and is something you can't download later. `seq` is filled in by the gateway, one counter per service, so readers can detect gaps.

Each struct has an explicit iceoryx2 type name such as `trading_bot::v1::TopOfBook`, so renaming a Rust module doesn't break compatibility between processes.

### Service names

The iceoryx2 services and their settings live in `src/md_services.rs`, described in [md-gateway-process.md](md-gateway-process.md#the-shared-memory-services-md_services).

### The stream client: `alpaca_stream::run`

```rust
pub async fn run(config: StreamConfig, commands: mpsc::Receiver<StreamCommand>, events: mpsc::Sender<StreamEvent>)
```

- **In:** `StreamCommand::Subscribe(Vec<Symbol>)` and `Unsubscribe(..)`. For each symbol it subscribes to Alpaca's `trades`, `quotes` (top of book), `bars`, `updatedBars` and `statuses` channels. It remembers the wanted symbols and **resubscribes after every reconnect**.
- **Out:** `StreamEvent::Upstream(state)`, `Subscribed(symbols)` (Alpaca's confirmation), `Rejected { symbols, code, message }`, and `Batch(Vec<MarketEvent>)`, **one batch per WebSocket frame**, so the gateway can ring the doorbell once per batch. Every event of a batch carries the same `recv_ns`, taken when the frame arrived and before parsing.
- **Stops** when the command channel is closed (all senders dropped). It then closes the WebSocket politely.

`StreamConfig::from_env("iex")` builds the URL from `APCA_STREAM_URL` (default `wss://stream.data.alpaca.markets`) plus `/v2/iex`, and reads the keys from `.env`.

| Setting | Default | Meaning |
|---|---|---|
| `connect_timeout` | 10 s | TCP + TLS + WebSocket handshake |
| `auth_timeout` | 10 s | Until "authenticated" (Alpaca's own limit is 10 s) |
| `backoff_min` … `backoff_max` | 1 s … 30 s | Wait before reconnecting, doubling after each failure; back to 1 s once a connection reached Live |
| `connection_limit_wait` | 60 s | Wait after error 406 (another client holds our one connection) |
| `idle_ping` | 30 s | Send a WebSocket ping after this long without any frame |
| `pong_timeout` | 10 s | No answer to the ping: the connection is dead, reconnect |

How Alpaca's errors are handled:

| Code | Meaning | What the client does |
|---|---|---|
| 402 | auth failed (bad keys) | Reports `AuthFailed` and **stops retrying**. The task stays alive and keeps accepting commands, so the gateway can show the problem. |
| 406 | connection limit exceeded | Reports `Reconnecting`, waits `connection_limit_wait`, tries again |
| 405 | symbol limit exceeded | Alpaca reverts the subscription. Reports `Rejected` with the symbols of the last subscribe and forgets them. |
| others (400, 401, 404, 409, 410, 500) | protocol problems | Logged. During the handshake they end the connection and trigger a reconnect. |

### The simulator: `alpaca_sim`

```rust
let any_port = "127.0.0.1:0".parse()?;
let sim = AlpacaSim::start(SimConfig::default(), any_port, any_port).await?;   // stream, REST
let url = sim.url("iex");          // ws://127.0.0.1:<port>/v2/iex
let rest = sim.rest_url();         // http://127.0.0.1:<port>, for both the data and the trading API
let control = sim.control();       // SimControl: drop_connections, freeze_connections, set_paused, ...
```

What it implements of Alpaca's protocol: `connected` on connect, `auth` with error 402 (bad keys), 403 (twice), 404 (no auth within `auth_timeout`) and 406 (more than `max_connections` logged in); `subscribe` / `unsubscribe` with the full `subscription` confirmation, 401 before auth and 405 above `max_symbols`; 400 for anything unparseable.

**One market for all connections.** A market task ticks every `tick` and simulates every symbol anyone ever asked for (by subscribing or through REST), even while nobody is connected. Each connection forwards only what its client subscribed to. So prices and trade ids continue across reconnects, and bars made while a client was away can be fetched over REST afterwards, which is exactly what the gateway's gap filling needs.

Per symbol and per tick: with probability `top_of_book_per_sec × tick` the mid price moves by −1, 0 or +1 cent and the spread becomes 1–3 cents, and a top-of-book message is made; with probability `trades_per_sec × tick` a trade happens at the bid or ask. Trades build a bar, which is closed when `bar_interval` ends (with correct open, high, low, close, volume, count and VWAP) and kept for REST. An interval without trades has no bar, as on a real exchange. All messages of one tick go out as **one frame**, like Alpaca's batching. A `seed` makes the market repeatable.

The REST side answers the three calls our code makes:

| Path | Answer |
|---|---|
| `GET /v2/stocks/bars?symbols=X&start=..&end=..` | The closed bars of X between `start` and `end` (both optional), in Alpaca's format, never paged |
| `GET /v2/clock` | Always open |
| `GET /v2/calendar?start=..&end=..` | One entry per day, open 00:00–23:59 New York time |

Wrong keys get HTTP 403, like Alpaca. `SimConfig` defaults: 1 connection, 30 symbols, 100 ms ticks, 2 top-of-book updates and 1 trade per symbol per second, 60 s bars, no made-up history (the binary uses 240).

### Market hours: `session` and `alpaca.rs`

- `Client::trading_from_env()` talks to the trading API (`APCA_API_BASE_URL`); `get_clock()` and `get_calendar(start, end)` return `Clock` and `Vec<CalendarDay>`.
- `TradingDay::from_calendar` turns a calendar entry (New York local times) into four UTC instants: pre-market start, open, close, after-hours end. Daylight-saving changes are handled by the time zone database (`chrono-tz`).
- `Schedule::session_at(now)` gives `Session::{Closed, Pre, Regular, After}`. `next_change(now)` gives the next boundary, so M2 can sleep until then instead of polling.
- **Half days** close at 13:00 and after-hours ends at **17:00**, not 20:00. This comes from the calendar's `session_close`, checked against the real API on 2026-11-27.

## 4. How the code works

### Structure

```mermaid
classDiagram
    direction LR
    class ClientMsg {
        <<enum, alpaca_wire>>
        Auth
        Subscribe(Channels)
        Unsubscribe(Channels)
    }
    class ServerMsg {
        <<enum, alpaca_wire>>
        Success, Error, Subscription
        TopOfBook, Trade, Bar, UpdatedBar, Status
        Other
        +into_event() MarketEvent
    }
    class MarketEvent {
        <<enum>>
        TopOfBook(TopOfBook)
        Trade(Trade)
        Bar(LiveBar)
        Status(StatusUpdate)
    }
    class StreamConfig {
        +url, key_id, secret_key
        +timeouts and backoff
        +from_env(feed)
    }
    class Stream {
        <<alpaca_stream, private>>
        -wanted: BTreeSet~Symbol~
        -run()
        -connection()
        -handshake()
        -serve()
        -on_frame()
    }
    class StreamEvent {
        <<enum>>
        Upstream(Upstream)
        Subscribed(Vec~Symbol~)
        Rejected
        Batch(Vec~MarketEvent~)
    }
    class AlpacaSim {
        +start(config, addr, rest_addr)
        +url(feed)
        +rest_url()
        +control() SimControl
    }
    class Market {
        <<alpaca_sim, one shared>>
        -books: symbol to price, bar, history
        -step() frame
        -bars(symbol, start, end)
    }
    class SimControl {
        +drop_connections()
        +freeze_connections()
        +set_paused(bool)
        +set_reject_auth(bool)
        +send_status(..)
    }
    class Connection {
        <<alpaca_sim, one per client>>
        -subscriptions
        -run()
    }
    class Schedule {
        +from_calendar(days)
        +session_at(now) Session
        +next_change(now)
    }
    StreamConfig --> Stream : configures
    Stream ..> ClientMsg : sends
    Stream ..> ServerMsg : parses
    ServerMsg ..> MarketEvent : converts to
    Stream ..> StreamEvent : emits
    AlpacaSim --> SimControl
    AlpacaSim --> Connection : spawns per client
    AlpacaSim --> Market : owns, ticks
    Market ..> Connection : broadcasts each frame
    Connection ..> ServerMsg : sends
    Connection ..> ClientMsg : parses
    Schedule --> TradingDay
```

The client and the simulator share `alpaca_wire`: if one of them mis-spells a field, the tests between them fail. The wire tests also parse the example messages copied from Alpaca's documentation, which protects against both sides agreeing on something wrong.

### One connection, step by step

```mermaid
sequenceDiagram
    participant G as md_gateway core
    participant C as alpaca_stream::run
    participant A as Alpaca or alpaca-sim
    G->>C: StreamCommand::Subscribe([AAPL])
    C-->>G: Upstream(Connecting)
    C->>A: WebSocket connect (TLS for wss://)
    A-->>C: [{"T":"success","msg":"connected"}]
    C->>A: {"action":"auth","key":..,"secret":..}
    A-->>C: [{"T":"success","msg":"authenticated"}]
    C->>A: {"action":"subscribe","trades":["AAPL"],"quotes":["AAPL"],...}
    C-->>G: Upstream(Live)
    A-->>C: [{"T":"subscription",...}]
    C-->>G: Subscribed([AAPL])
    loop every frame
        A-->>C: [{"T":"q",...},{"T":"t",...}]
        C-->>G: Batch([TopOfBook, Trade])
    end
    Note over A: connection drops
    C-->>G: Upstream(Reconnecting)
    Note over C: wait 1 s (then 2, 4 … 30 s)
    C->>A: connect, auth, subscribe [AAPL] again
    C-->>G: Upstream(Live)
```

### The connection state machine

```mermaid
stateDiagram-v2
    [*] --> Connecting
    Connecting --> Handshake: WebSocket open
    Connecting --> Reconnecting: connect failed or timed out
    Handshake --> Live: "authenticated"
    Handshake --> AuthFailed: error 402
    Handshake --> Reconnecting: error 406 (wait 60 s)
    Handshake --> Reconnecting: other error or timeout
    Live --> Reconnecting: closed, read error, or no pong
    Reconnecting --> Connecting: after the wait
    AuthFailed --> [*]: command channel closed
    Live --> [*]: command channel closed
```

`Connecting`, `Live`, `Reconnecting` and `AuthFailed` are reported as `StreamEvent::Upstream`; the handshake is internal. While waiting to reconnect, the task still accepts subscribe and unsubscribe commands, so nothing is lost while Alpaca is unreachable.

Inside `Live`, one `tokio::select!` waits for whichever comes first:

```mermaid
flowchart TD
    S{"select!"} -->|"frame from Alpaca"| F["parse JSON array"]
    F --> D{"each message"}
    D -->|"data"| BATCH["convert, add to batch"]
    D -->|"subscription"| SUB["emit Subscribed"]
    D -->|"error 402 / 406"| END["end connection"]
    D -->|"error 405"| REJ["emit Rejected,<br/>forget those symbols"]
    BATCH --> EMIT["emit one Batch per frame"]
    S -->|"command"| CMD["update wanted symbols,<br/>send subscribe / unsubscribe"]
    S -->|"command channel closed"| CLOSE["close WebSocket, stop"]
    S -->|"silent for 30 s"| PING["send ping"]
    S -->|"ping sent, no answer for 10 s"| LOST["connection lost: reconnect"]
```

Any frame from Alpaca (data, pong, anything) resets the idle timer.

### Which session is it?

```mermaid
flowchart TD
    N["now (UTC)"] --> FIND{"a calendar day with<br/>pre_open ≤ now #lt; after_close?"}
    FIND -->|"no: weekend, holiday, night"| CLOSED["Closed"]
    FIND -->|"yes"| P{"now #lt; open?"}
    P -->|"yes"| PRE["Pre (04:00–09:30 New York)"]
    P -->|"no"| R{"now #lt; close?"}
    R -->|"yes"| REG["Regular (09:30–16:00, or 13:00 on half days)"]
    R -->|"no"| AFT["After (until 20:00, or 17:00 on half days)"]
```

### Tests

| File | What it covers |
|---|---|
| `src/msg.rs` (unit) | Price parsing, printing and exact JSON conversion; symbol rules; checked enum bytes; text fields; a `TopOfBook` sent and received through iceoryx2 |
| `src/alpaca_wire.rs` (unit) | Every example message from Alpaca's docs; the exact JSON shape of our `auth` and `subscribe`; our types round-trip through the wire format |
| `src/session.rs`, `src/alpaca.rs` (unit) | Normal day, half day, holiday, weekend, daylight-saving change, next boundary; clock and calendar parsing from real responses |
| `tests/alpaca_stream_sim.rs` | The real client against the simulator: data arrives as our types and in multi-message batches; wrong keys stop retries; a dropped connection reconnects and **resubscribes**; a frozen server is detected by ping; error 406 waits the long pause; unsubscribe stops that symbol; error 405 rejects the extra symbol; trading status is converted; closing the command channel shuts down cleanly; the REST API serves made-up and live bars, clock and calendar; the market continues across reconnects. All 11 take under a second, with timings shortened through `StreamConfig` and `SimConfig`. |
| `tests/live_alpaca_stream.rs` (ignored) | The real Alpaca test stream and the IEX feed, see "How to run it" |

## 5. Rust for C++ developers

New concepts in this code (see [downloader.md](downloader.md#5-rust-for-c-developers) for the basics):

| Rust | Closest C++ | Note |
|---|---|---|
| `struct Price(i64)` (newtype) | `class Price { int64_t v; }` with operators | Zero cost. The compiler stops you from mixing a `Price` with a plain `i64` or a size. |
| `#[repr(C)]` | a plain C struct | Field order and padding follow C rules. Without it, Rust may reorder fields. Needed for shared memory. |
| `const _: () = assert!(size_of::<T>() == 72);` | `static_assert(sizeof(T) == 72)` | Fails the build if a layout changes by accident. |
| `macro_rules! byte_enum` | a preprocessor macro, but hygienic and type-checked | Generates each enum, its `TryFrom<u8>` and its one-byte wrapper from one line. |
| `TryFrom<u8>` / `From<T>` | converting constructors | `try_from` can fail (returns `Result`); `from` can't. `x.into()` calls `From` for you. |
| `#[serde(tag = "T")]` on an enum | hand-written JSON dispatch on a type field | serde reads the `"T"` field and picks the variant. `#[serde(other)]` catches unknown kinds instead of failing. |
| `#[serde(rename = "bp")]` | mapping JSON keys to members | Our fields keep readable names while matching Alpaca's short keys. |
| `tokio::select!` | `poll`/`epoll` over several sources, as a coroutine | Waits on several futures and runs the branch of whichever finishes first. The others are cancelled. |
| `mpsc::channel` | a thread-safe queue (`boost::lockfree::queue`) with async wait | Many senders, one receiver. When all senders are dropped, `recv()` returns `None`: that's how we tell the stream task to stop. |
| `broadcast::channel` | an observer list | Every subscriber gets every message; the simulator uses it to send `drop`/`freeze` to all connections. |
| `Arc<Mutex<T>>` | `std::shared_ptr<T>` plus `std::mutex` | The lock guard unlocks when it goes out of scope, like `std::lock_guard`. |
| `let Some(x) = .. else { return };` | `if (!x) return;` | "let-else": bind on success, leave otherwise. |
| `impl Drop for AlpacaSim` | destructor | Dropping the simulator handle shuts down its connections. |

## 6. Limits and next steps

- **Message kinds not used yet:** daily bars, LULD bands, trade corrections and cancels, imbalances. They parse as `Other` (or are converted and ignored) and can be added when a consumer needs them.
- **Trade conditions** (Alpaca's `c` list) are dropped. A strategy that must ignore odd-lot or out-of-sequence trades would need them.
- **The simulator's market** is a random walk with no order book behind it; good for protocol and failure tests, not for strategy research. Replaying recorded data through it is a possible later extension.
- **Statuses on IEX:** the channel is accepted. Whether the free feed actually delivers halts will only be visible on a day with a halt.

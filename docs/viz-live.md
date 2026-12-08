# Live tab: live market data in the browser (M4)

This doc is for a developer who knows C++ and Python and is new to Rust. It covers the **Live** tab of the web page: what it shows, the HTTP and WebSocket API behind it, and how the code works. The History tab is in [viz.md](viz.md); the gateway that produces the data is in [md-gateway-process.md](md-gateway-process.md).

## 1. Overview

```mermaid
flowchart LR
    GW["md-gateway-alpaca"] ==>|"shared memory<br/>(iceoryx2)"| MC
    subgraph viz["viz (Rust, axum)"]
        MC["md_client<br/>reader thread"] -->|"MdUpdate"| HUB["live hub task<br/>merges ticks every 100 ms"]
        HUB -->|"JSON text,<br/>broadcast"| WS1["WebSocket task<br/>per browser"]
        REST["/api/live/bars<br/>/api/live/watchlist"] -->|"MdRequests"| MC
    end
    WS1 -->|"/api/live"| B["browser: Live tab"]
    B -->|"fetch"| REST
```

- `viz` is one more **reader** of the gateway: it starts an `MdClient` at startup. The History tab works as before, whether or not the gateway runs.
- The browser talks **only to viz**: a WebSocket for the stream of updates, plain HTTP for requests (add or remove a symbol, today's bars).
- Top of book changes far faster than a screen can show (more than 30 updates a second per symbol on a busy IEX stock). viz merges them **per symbol every 100 ms** and sends only the latest. Trades are merged the same way, per symbol and minute. Bars are sent one by one.

The page:

| Part | Shows |
|---|---|
| Banner | Green `LIVE · IEX · regular session · 3 symbols`; amber when Alpaca is reconnecting; red when the gateway isn't running or Alpaca rejected the keys; grey while connecting |
| Watchlist table | Symbol, status, last trade, a small box with the best ask (red line) above the best bid (green line) and their prices beside them; the box spans 50 bp around the mid price, so the gap between the lines shows the spread (wide spreads reach the edges), the bid and ask sizes as two small vertical bars side by side (scaled so the larger one fills its bar, with the numbers underneath), spread (in $ and basis points), day volume, time since the last update; an input to add a symbol and ✕ to remove one |
| Chart | Today's 1-minute candles and volume of the selected row (click a row). The newest candle moves with every trade; pre-market and after-hours candles are faded, as on the History tab. |

| File | Role |
|---|---|
| `src/bin/viz/live.rs` | The server side: starts the `MdClient`, runs the hub, serves `/api/live*` |
| `web/src/live/useLiveSocket.ts` | A React hook: one WebSocket, reconnecting every second; keeps the table rows up to date |
| `web/src/live/LiveView.tsx` | The tab's layout; picks the charted symbol |
| `web/src/live/StatusBanner.tsx` | The banner |
| `web/src/live/Watchlist.tsx` | The table, add and remove |
| `web/src/live/LiveChart.tsx` | The chart: loads today's bars, then updates it from the WebSocket |
| `web/src/live/liveApi.ts`, `liveTypes.ts` | HTTP helpers and the JSON types |

## 2. How to run it

Offline, with the simulator (four terminals):

```bash
cargo run --bin alpaca-sim                       # fake Alpaca, market always open
cargo run --bin md-gateway-alpaca -- --sim       # the gateway
(cd web && npm run build)                        # once, after frontend changes
cargo run --bin viz                              # http://127.0.0.1:8080
```

Open <http://127.0.0.1:8080/#live>. Against real Alpaca, start the gateway without `--sim` (see [md-gateway-process.md](md-gateway-process.md#against-alpaca)).

Things to try:
- `pkill -9 md-gateway`: the banner turns red within 3 s and the data freezes. Start the gateway again: green within a fraction of a second, the chart reloads.
- In the simulator terminal, `drop`: the banner turns amber (Alpaca reconnecting) then green; the chart gets the missing bars.
- Stop and restart `viz`: the page shows "Connecting to the viz server…" and reconnects by itself.

While editing the frontend, `npm run dev` in `web/` serves it on <http://localhost:5173/#live> with live reload; its proxy forwards `/api` (including the WebSocket) to viz on port 8080.

## 3. Reference

### HTTP API

| Method and path | Answer |
|---|---|
| `GET /api/live` | Upgrades to a WebSocket. See the messages below. |
| `GET /api/live/bars?symbol=AAPL` | Today's 1-minute bars of a watched symbol, oldest first: the History tab's `ChartBar` plus `kind` (`minute`, `updated`, `backfill`) |
| `POST /api/live/watchlist/{symbol}` | Adds a symbol: `{"message": "added NVDA"}` |
| `DELETE /api/live/watchlist/{symbol}` | Removes a symbol: `{"message": "removed NVDA"}` |

Errors are plain text: **400** for a bad symbol or a refusal by the gateway ("watchlist full (30 symbols)", "XYZ is not in the watchlist"); **503** when the gateway isn't running or doesn't answer. If viz itself couldn't start its reader, these paths don't exist (404) and the log says "the Live tab is off".

### WebSocket messages (server to browser)

Every message is a JSON object with a `type`:

| `type` | Fields | When |
|---|---|---|
| `health` | `health`: `waiting`, `live` or `paused` | First message after connecting, then on every change |
| `snapshot` | `feed`, `upstream` (`connecting`, `live`, `reconnecting`, `authfailed`), `session` (`closed`, `pre`, `regular`, `after`), `ts_ms`, `rows` | Right after connecting (the latest one), then about once a second |
| `ticks` | `tops`: latest top of book per symbol; `trades`: per symbol and minute, `first`, `high`, `low`, `last` price, last `size`, total `volume` | At most every 100 ms, only if something changed |
| `bar` | `symbol`, `bar` (a `ChartBar` with `kind`) | Every bar: live, corrected, or filled in after an outage |
| `gap` | `stream` | Messages were lost (viz or this browser was too slow); the chart reloads today's bars |

A `rows` entry has `symbol`, `subscription` (`pending`, `active`, `rejected`), `trading_status` and `reason` (Alpaca's codes, for example `H` and `T12` for a halt), `bid`, `ask` (null before the first update), `bid_size`, `ask_size`, `last`, `last_size`, `day_volume`, and the times `top_ts_ms`, `trade_ts_ms`, `updated_ms` (milliseconds since 1970). Chart times (`time`) are New York wall-clock seconds, as on the History tab.

## 4. How the code works

### The server side

```mermaid
classDiagram
    direction LR
    class Live {
        <<Clone, axum state>>
        -requests: MdRequests
        -hub: Arc~Hub~
    }
    class Hub {
        -messages: broadcast Sender
        -current: Mutex~Current~
        -send(message)
    }
    class Current {
        health
        snapshot: last JSON
    }
    class run_hub {
        <<task, owns MdClient>>
        tops: symbol to TopOfBook
        trades: symbol, minute to TradesInMinute
    }
    class serve_socket {
        <<task per browser>>
    }
    class LiveMessage {
        <<enum, serde tag type>>
        Health, Snapshot, Ticks, Bar, Gap
    }
    Live --> Hub
    Hub *-- Current
    run_hub --> Hub : send
    serve_socket --> Hub : subscribe
    Hub ..> LiveMessage : serializes once
```

The hub turns each `MdUpdate` into JSON **once** and broadcasts the text to every browser task (a tokio `broadcast` channel). It also remembers the latest health and snapshot, so a browser that connects later gets them at once. If a browser falls behind by more than 1,024 messages, its task gets a "lagged" error from the channel and sends that browser a `gap` instead.

### A browser connects

```mermaid
sequenceDiagram
    participant B as browser
    participant S as serve_socket task
    participant H as hub task
    participant M as md_client thread
    B->>S: GET /api/live (WebSocket upgrade)
    S->>B: health (current)
    S->>B: snapshot (last one)
    B->>S: GET /api/live/bars?symbol=AAPL (separate HTTP request)
    loop every doorbell from the gateway
        M->>H: MdUpdate (top of book, trades, bars, snapshot)
        H->>S: JSON text (bars and snapshots at once)
        Note over H: top of book and trades:<br/>merged, flushed every 100 ms
        S->>B: WebSocket text frame
    end
```

### The browser side

`useLiveSocket` keeps three things in React state: whether the WebSocket is open, the health, and the rows of the table. Rows come from snapshots and are refreshed between snapshots by `ticks`. A snapshot can be up to a second old, so values that are newer (by their timestamps) are kept rather than overwritten. Every message is also passed to **listeners**. That's how the chart gets updates without React re-rendering the whole page for each one.

The hook also keeps an `epoch` number that grows whenever data may have been missed: the WebSocket reconnected, or the gateway came back after a pause. The chart reloads today's bars when it changes.

How the chart keeps its candles:

```mermaid
flowchart TD
    START["symbol selected or epoch changed"] --> LOAD["GET /api/live/bars"]
    LOAD --> SET["store candles, setData()"]
    MSG{"WebSocket message"} -->|"bar for this symbol"| REAL["replace the candle of that minute<br/>(real bars win)"]
    MSG -->|"ticks: trades for this symbol"| FORM{"candle for that minute?"}
    FORM -->|"none"| NEW["new forming candle:<br/>open = first trade"]
    FORM -->|"a forming one"| UPD["update high, low, close, volume"]
    FORM -->|"a real bar"| SKIP["ignore"]
    MSG -->|"gap in bars"| LOAD
    REAL --> DRAW{"newest minute?"}
    NEW --> DRAW
    UPD --> DRAW
    DRAW -->|"yes"| U["series.update(): cheap"]
    DRAW -->|"no: an older minute changed"| SET2["setData() with all candles"]
```

Alpaca sends a minute's bar just after the minute ends. Until then the browser builds that minute's candle from the trades it sees, which is why the last candle moves. When the real bar arrives it replaces the forming one. Lightweight Charts can only `update()` the newest point, so a change to an older minute (a correction or a filled gap) redraws the series with `setData()`, which is fast for a day of minutes.

## 5. New concepts in this code

| Concept | Closest C++ / Python | Note |
|---|---|---|
| `axum::extract::ws::WebSocketUpgrade` | a handler that switches protocols | The HTTP handler returns at once; `on_upgrade` runs the WebSocket in its own task. |
| `broadcast::channel` | an observer list with a bounded queue per observer | One send, every receiver gets a copy. A receiver that falls too far behind gets `Lagged` instead of blocking the sender. |
| `Arc<str>` | `std::shared_ptr<const std::string>` | The JSON text is made once and shared by every browser task without copying. |
| `#[serde(tag = "type")]` on an enum | a JSON object with a type field | `LiveMessage::Bar { .. }` becomes `{"type": "bar", ...}`; TypeScript's union type on `type` mirrors it. |
| `Router::merge` | | The History routes and the Live routes have different state types; each is finished with `.with_state(..)` and the two routers are merged. |
| React `useEffect` cleanup | a destructor | The function an effect returns runs before the effect runs again and when the component goes away: it closes the WebSocket, stops listening, cancels timers. |
| `useRef` | a member variable that isn't part of the view | Holds the listener set and the chart objects; changing it doesn't re-render. |
| `key={symbol}` on `LiveChart` | | A new key makes React build a fresh component, so switching symbols starts with an empty chart. |

## 6. Limits and next steps

- **One gateway.** The tab shows the Alpaca gateway's data only. A second gateway (another broker) would need its own service prefix and a selector on the page.
- **Updates are merged to 100 ms** for the table and the forming candle. Every update still reaches shared memory and other readers; only the browser sees fewer.
- **The forming candle starts when the page does.** Trades of the current minute from before the page loaded are missing until the real bar arrives.
- **No authentication.** viz listens on 127.0.0.1 only; anyone on this machine can change the watchlist.
- **Nothing is saved yet.** The gateway keeps today's bars in memory and refills them from Alpaca's REST API after a restart, but top-of-book updates and trades are gone once shown. Storing bars and every tick (with `recv_ns`) to Parquet is milestone M3.

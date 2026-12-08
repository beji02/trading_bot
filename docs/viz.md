# Bars viewer (web charts)

This doc is for a developer who knows C++ and Python and is new to Rust. It explains how to run the chart viewer, what the page and the HTTP API offer, and how the code works. It covers the **History** tab (downloaded bars). The **Live** tab (live market data from the gateway) is in [viz-live.md](viz-live.md).

## 1. Overview

The viewer has two halves:
- **Backend:** `viz`, a small local web server written in Rust. It reads the Parquet files written by the [downloader](downloader.md) and answers a JSON API. It also serves the built frontend.
- **Frontend:** `web/`, a **React + TypeScript** app built with **Vite**. It draws the charts with **TradingView Lightweight Charts**, installed from npm and bundled into the app, so no CDN or internet access is needed.

```mermaid
flowchart LR
    subgraph Build["once, after frontend changes"]
        Src["web/src/*.tsx, *.ts<br/>React + TypeScript"] -->|"npm run build<br/>(tsc + vite)"| Dist["web/dist/<br/>index.html + one JS + one CSS bundle"]
    end
    subgraph Browser
        Page["React app<br/>Lightweight Charts"]
    end
    subgraph Server["viz (Rust, axum) on 127.0.0.1"]
        Static["ServeDir<br/>files from web/dist"]
        Api["API handlers<br/>catalog, bars, quality"]
    end
    Files[("data/feed/bars_1min/SYMBOL/date.parquet")]

    Dist -.-> Static
    Page -->|"GET / and /assets/..."| Static
    Page -->|"GET /api/... → JSON"| Api
    Api -->|"storage::read_bars_range<br/>aggregate::aggregate"| Files
```

The page has three charts:
1. **Price and volume:** candlesticks with volume underneath. Pre-market and after-hours candles are faded.
2. **IEX vs SIP:** the closing price on each feed, and below it the gap between them for every minute both feeds have.
3. **Data quality:** how many regular-hours bars each feed has per day, against the full-day line at 390.

| File | Role |
|---|---|
| `src/bin/viz/main.rs` | The server: command-line options, routes, API handlers, error responses. (`src/bin/viz/live.rs` is the Live tab's part.) |
| `src/aggregate.rs` | Bar sizes (`Timeframe`), merging 1-minute bars into bigger ones, and the regular-hours check. |
| `src/storage.rs` | Also used by the downloader. Added for viz: `normalize_symbol`, `list_catalog`, `read_bars_range`. |
| `web/package.json` | Frontend dependencies (React, Lightweight Charts) and scripts (`dev`, `build`, `lint`). `package-lock.json` pins exact versions. |
| `web/vite.config.ts` | Vite setup: the React plugin, plus a dev-server proxy that forwards `/api` to the Rust server. |
| `web/src/api.ts` | Types for the API's JSON (`ChartBar`, `DayQuality`, `Catalog`), and typed `fetch` helpers. |
| `web/src/chartData.ts` | Colors and chart options, plus pure functions that turn API rows into chart points. |
| `web/src/App.tsx` | The History / Live tabs; the tab is kept in the URL (`#history`, `#live`). |
| `web/src/HistoryView.tsx` | The History tab: holds the state (catalog, selection, loaded data, status), loads data, lays out the sections. |
| `web/src/components/Controls.tsx` | The form: symbol, feed, dates, bar size, session, Load button. |
| `web/src/components/PriceChart.tsx`, `CompareChart.tsx`, `QualityChart.tsx` | One component per chart. Each wraps one Lightweight Charts chart. |
| `web/src/main.tsx`, `index.css`, `web/index.html`, `web/public/favicon.svg` | Entry point, styles, HTML shell, icon. |

> The diagrams use Mermaid. GitHub renders them. In VS Code, install **Markdown Preview Mermaid Support** and open the Markdown preview.

## 2. How to run it

### Start the server

The server needs data in `data/`, so run the [downloader](downloader.md) first.

**Build the frontend.** Do this once, and again after every change in `web/`:

```bash
cd web
npm install        # first time only: downloads dependencies into web/node_modules
npm run build      # type-checks and writes the bundle to web/dist
cd ..
```

**Start the server:**

```bash
cargo run --release --bin viz
```

Open **http://127.0.0.1:8080** in a browser, and stop the server with `Ctrl+C`.

- The server only accepts connections from this machine.
- Logs go to the terminal and to `logs/viz.YYYY-MM-DD.log`.
- If `web/dist/index.html` is missing, the server logs a warning that says to run the build.

### Work on the frontend (live reload)

Run the Rust server and the Vite dev server side by side:

```bash
cargo run --release --bin viz      # terminal 1: API on 8080
cd web && npm run dev              # terminal 2: page on http://localhost:5173
```

Open **http://localhost:5173**. Saving a `.tsx` or `.ts` file updates the page at once. Vite forwards `/api/...` calls to port 8080, as set in `vite.config.ts`.

Two more commands:
- `npm run lint` runs oxlint, a fast JavaScript/TypeScript linter.
- `npm run build` is also the type check: the build fails on a TypeScript error.

### Use the page

1. Pick a **symbol**. The dates jump to that symbol's last 5 downloaded days.
2. Pick a **feed** for the price chart. The IEX vs SIP chart always shows both.
3. Pick the **bar size**: 1 min, 5 min, 15 min, 1 hour or 1 day.
4. Pick the **session**:
   - **All hours** includes pre-market (from 04:00) and after-hours (until 20:00).
   - **Regular** keeps only 09:30–16:00.
5. Press **Load**. The status line shows how many bars were loaded.

You can zoom with the mouse wheel and drag to pan. Hovering shows the values.

## 3. Reference

### Command-line options

| Option | Default | Meaning |
|---|---|---|
| `--data` | `data` | Folder the downloader wrote to. |
| `--web` | `web/dist` | The built frontend, produced by `npm run build` in `web/`. |
| `--port` | `8080` | Port on `127.0.0.1`. |
| `--log-dir` | `logs` | Log folder. One file per UTC day: `viz.YYYY-MM-DD.log`. |

### HTTP API

All endpoints are `GET` and return JSON. Dates are `YYYY-MM-DD` and inclusive.

**`/api/catalog`** lists what's on disk, as feed → symbol → dates:

```json
{"iex": {"AAPL": ["2026-09-01", "2026-09-02", "..."]}, "sip": {"AAPL": ["..."]}}
```

**`/api/bars`** returns bars for one feed and symbol, aggregated to the requested bar size.

| Parameter | Required | Values |
|---|---|---|
| `feed` | yes | `iex`, `sip` |
| `symbol` | yes | ticker; letters, digits and `.` only |
| `start`, `end` | yes | dates, at most 366 days apart |
| `timeframe` | yes | `1Min`, `5Min`, `15Min`, `1Hour`, `1Day` |
| `session` | no | `all` (default) or `regular` |

```json
[{"time": 1796117400, "open": 350.82, "high": 351.33, "low": 348.45, "close": 350.32,
  "volume": 1681271, "trade_count": 30919, "vwap": 350.358, "extended": false}]
```

- `time` is **New York wall-clock time written as if it were UTC** (seconds). See "Time zone" in section 4.
- `extended` is `true` for an intraday bar that starts outside 09:30–16:00.

**`/api/quality`** returns, per date and feed, the total bars and the bars inside 09:30–16:00. It takes `symbol`, `start` and `end`:

```json
[{"date": "2026-11-25", "feed": "iex", "bars": 395, "regular_bars": 390}]
```

### Errors

| Case | Response |
|---|---|
| Unknown feed or timeframe, bad symbol, `start` after `end`, range over 366 days | `400` with a plain-text message, e.g. `unknown timeframe '2Min', expected 1Min, ...`. Logged as WARN. |
| Unreadable Parquet file or other server problem | `500` with the error chain. Logged as ERROR. |
| A path outside `web/`, e.g. `/../Cargo.toml` | `404`. `ServeDir` refuses to leave its folder. |

### Rules built into the data

| Rule | Detail |
|---|---|
| Regular hours | 09:30 ≤ New York time < 16:00, on any weekday. Half days aren't known yet; see the limits in section 6. |
| Bucket alignment | Buckets follow New York clock time: 5-minute bars start at :00, :05 and so on, and hourly bars on the hour. With the regular session, the first hourly bar covers only 09:30–10:00. |
| Daily bars | One bar per New York date. It includes extended hours unless you choose the regular session. |
| Aggregated VWAP | The volume-weighted average of the 1-minute VWAPs: Σ(vwap × volume) / Σ volume. |

## 4. How the code works

### Structure

```mermaid
classDiagram
    direction LR

    class viz {
        <<binary: src/bin/viz/main.rs>>
        +main() ExitCode
        -serve(args) Result
        -catalog(State) Json~Catalog~
        -bars(State, Query~BarsQuery~) Json~Vec~ChartBar~~
        -quality(State, Query~QualityQuery~) Json~Vec~DayQuality~~
        -blocking(work) Result~T~
        -chart_time(ts) i64
        -check_range(start, end)
    }
    class AppState {
        +PathBuf data
    }
    class BarsQuery {
        +String feed
        +String symbol
        +NaiveDate start
        +NaiveDate end
        +String timeframe
        +Session session
    }
    class ChartBar {
        +i64 time
        +f64 open, high, low, close, vwap
        +u64 volume, trade_count
        +bool extended
    }
    class ApiError {
        +StatusCode status
        +anyhow Error error
        +into_response() Response
    }
    class aggregate {
        <<module: src/aggregate.rs>>
        +aggregate(bars, timeframe) Vec~Bar~
        +is_regular_hours(ts) bool
        +new_york_time(ts) NaiveDateTime
        -bucket_start(ts, timeframe) NaiveDateTime
    }
    class Timeframe {
        <<enumeration>>
        Min1
        Min5
        Min15
        Hour1
        Day1
    }
    class storage {
        <<module: src/storage.rs>>
        +normalize_symbol(symbol) Result~String~
        +list_catalog(root) Result~Catalog~
        +read_bars_range(root, feed, symbol, start, end) Result~Vec~Bar~~
        +read_bars(path) Result~Vec~Bar~~
    }

    viz ..> AppState : shares via Arc
    viz ..> BarsQuery : parses query string into
    viz ..> ChartBar : returns as JSON
    viz ..> ApiError : returns on failure
    viz ..> storage : reads files
    viz ..> aggregate : resamples bars
    aggregate ..> Timeframe : bucket size
```

### What happens when you press Load

```mermaid
sequenceDiagram
    autonumber
    participant B as Browser (HistoryView.tsx)
    participant R as axum Router
    participant H as bars handler
    participant P as blocking thread pool
    participant F as Parquet files

    B->>R: GET /api/bars?feed=iex&... (also feed=sip and /api/quality, in parallel)
    R->>H: Query(BarsQuery), State(AppState)
    H->>H: parse feed, normalize_symbol, parse timeframe, check_range
    alt invalid input
        H-->>B: 400 + message (ApiError)
    else valid
        H->>P: spawn_blocking(read + aggregate)
        P->>F: read_bars_range: one read_bars per date
        F-->>P: Vec of Bar (1-minute)
        P->>P: keep regular hours if session=regular
        P->>P: aggregate(bars, timeframe)
        P->>P: map to ChartBar (chart_time, extended)
        P-->>H: Vec of ChartBar
        H-->>B: 200 JSON
    end
    B->>B: setLoaded(...) → React re-renders → each chart's useEffect calls setData
```

### `src/bin/viz/main.rs`: the server

**axum basics.** A `Router` maps paths to *handlers*, which are plain `async fn`s:

```rust
let app = Router::new()
    .route("/api/catalog", get(catalog))
    .route("/api/bars", get(bars))
    .route("/api/quality", get(quality))
    .fallback_service(ServeDir::new(&args.web))   // anything else: a file from web/
    .with_state(state);
```

**Extractors.** A handler's parameters say what it needs from the request, and axum fills them in before calling it:
- `State(state): State<Arc<AppState>>` is the shared server state, here just the data folder. `Arc` is a `shared_ptr`, so every request gets a cheap shared handle.
- `Query(query): Query<BarsQuery>` parses the query string into the struct with serde. A missing or badly typed parameter, like a non-date `start`, is rejected with `400` before the handler runs.

**Return types.** A handler returns `Result<Json<T>, ApiError>`:
- `Json(rows)` serializes the rows with serde and sets `Content-Type: application/json`.
- `ApiError` implements axum's `IntoResponse` trait. That's how an error becomes an HTTP response: a status code plus the `{:#}` error chain as text. It also logs the error, as WARN for a 4xx and ERROR for a 5xx.

**Blocking work.** Reading Parquet is ordinary blocking file I/O. Doing it directly inside an `async fn` would stall the tokio worker thread that is also serving other requests. `blocking(...)` moves the work onto tokio's separate thread pool for blocking jobs with `tokio::task::spawn_blocking`, and awaits the result. The closure is `move`, so it takes ownership of the copies it needs: the data path, symbol, dates and timeframe.

**Time zone.** Lightweight Charts has no time zone setting. It always displays timestamps as UTC. So `chart_time` sends New York wall-clock time as if it were UTC:

```rust
fn chart_time(ts: DateTime<Utc>) -> i64 {
    new_york_time(ts).and_utc().timestamp()   // 14:30Z in June → 10:30 local → sent as "10:30Z"
}
```

The chart then shows 10:30, matching New York. This is the approach the library's own docs recommend.

### `src/aggregate.rs`: bigger bars from 1-minute bars

`aggregate` walks the sorted 1-minute bars once. Each bar goes into a *bucket* keyed by its start time:

```mermaid
flowchart TD
    Start(["aggregate(bars, timeframe)"]) --> Next{"next bar?"}
    Next -->|"no"| Finish["finish every bucket:<br/>vwap = notional / volume"]
    Finish --> Done(["return Vec of Bar"])
    Next -->|"yes"| Key["start = bucket_start(bar.ts):<br/>New York time rounded down to the bar size,<br/>or local midnight for 1Day"]
    Key --> Same{"same start as<br/>the last bucket?"}
    Same -->|"yes"| Add["add: high = max, low = min,<br/>close = this close, add volume,<br/>notional += vwap × volume"]
    Same -->|"no"| New["new bucket: open = this open,<br/>ts = bucket start in UTC"]
    Add --> Next
    New --> Next
```

- **Sorted input:** this only works if the bars are sorted, which they are. Each file is sorted, and `read_bars_range` reads the dates in order.
- **`Bucket`:** a private helper struct holding the bar being built plus `notional`, the running Σ(vwap × volume), so the final VWAP is volume-weighted.
- **`Timeframe`:** works like `Feed`. It implements `FromStr`, so `"5Min".parse()` gives `Timeframe::Min5`, and `Display` does the reverse.

### `src/storage.rs`: the new read helpers

- **`normalize_symbol`:** upper-cases the symbol and allows only letters, digits and `.`. A symbol becomes a folder name, so this is what stops `../etc` from reaching the file system. Both `viz` and the downloader use it.
- **`list_catalog`:** walks `data/<feed>/bars_1min/<SYMBOL>/` and turns file names back into dates.
- **`read_bars_range`:** reads one file per date in the range and skips dates with no file, such as weekends.

### `web/`: the React frontend

**Components and data flow.** `App` owns all the state. Data flows down to children as *props*, which are read-only inputs. Changes flow back up through callbacks such as `onChange` and `onLoad`.

```mermaid
flowchart TD
    App["HistoryView.tsx<br/>state: catalog, selection, loaded, status"]
    Controls["Controls.tsx<br/>form inputs"]
    Price["PriceChart.tsx<br/>candles + volume"]
    Compare["CompareChart.tsx<br/>IEX vs SIP + gap"]
    Quality["QualityChart.tsx<br/>bars per day"]
    Api["api.ts<br/>fetchCatalog, fetchBars, fetchQuality"]
    Data["chartData.ts<br/>candleData, volumeData, closeData, gapData, qualityData"]

    App -->|"props: selection, symbols, dates, status"| Controls
    Controls -.->|"onChange, onSymbolChange, onLoad"| App
    App -->|"props: bars"| Price
    App -->|"props: iex, sip"| Compare
    App -->|"props: rows"| Quality
    App -->|"calls"| Api
    Price & Compare & Quality -->|"convert rows to points"| Data
```

**`HistoryView.tsx`** (was `App.tsx` before the Live tab existed):
- On first render, a `useEffect` fetches the catalog, picks the first symbol and its last 5 days, and loads them.
- `load(selection)` fetches IEX bars, SIP bars and quality **in parallel** with `Promise.all`, then stores them with `setLoaded(...)`. React then re-renders, and the charts receive new props.
- `latestRequest` is a counter in a `useRef`. If you press Load twice quickly, the older response is ignored when it arrives late.

**Chart components.** All three use the same pattern, because Lightweight Charts is not a React library: it draws into a `<div>` it controls. So a component:
1. renders an empty `<div ref={containerRef}>`
2. in a `useEffect` with `[]` (runs once after the first render), creates the chart and its series, keeps them in `handlesRef`, and returns a cleanup that calls `chart.remove()`
3. in a second `useEffect` with `[bars]` (runs whenever the data prop changes), calls `setData` on each series and `fitContent()`

```tsx
useEffect(() => {
  const chart = createChart(containerRef.current, baseChartOptions)
  const candles = chart.addSeries(CandlestickSeries, { ... })
  handlesRef.current = { chart, candles, volume }
  return () => chart.remove()               // runs when the component goes away
}, [])

useEffect(() => {
  handlesRef.current?.candles.setData(candleData(bars))
}, [bars])                                   // runs after each render where `bars` changed
```

In development React runs every effect twice on purpose (`StrictMode`), to catch missing cleanups. The cleanup removes the first chart, so only one remains.

**The Lightweight Charts v5 API used:**
- `createChart(element, options)` creates a chart that fills its `<div>`, because of `autoSize: true`.
- `chart.addSeries(CandlestickSeries | HistogramSeries | LineSeries, options, paneIndex)` adds a series. Pane `1` is a second panel under the main one, used for volume and for the IEX − SIP gap.
- `series.setData([...])` replaces the data. Points must be sorted by `time`, with no duplicate times.

**`chartData.ts`** holds pure functions with no React in them:
- a candle point can carry its own `color` and `wickColor`, which is how `extended` bars get faded colors
- `gapData` joins IEX and SIP on `time` through a `Map`, like an `std::unordered_map`, and keeps only the minutes both feeds have

**`api.ts`** declares TypeScript types that mirror the Rust structs, for example `ChartBar` ↔ `ChartBar` in `viz/main.rs`. The compiler then checks every use of the API data. The types are written by hand, so a change on the Rust side must be copied here.

## 5. New concepts in this code

### Rust

| Rust | Closest C++ | Note |
|---|---|---|
| `async fn` handler plus extractors | a callback whose arguments a framework fills in | axum looks at each parameter's type and fills it from the request. |
| `impl IntoResponse for ApiError` | a conversion operator to a response type | Lets `?` and `Err(...)` turn into HTTP responses. |
| `Arc<AppState>` in `State` | `std::shared_ptr<const AppState>` | Shared across requests and threads, read-only. |
| `tokio::task::spawn_blocking` | posting a job to a worker thread pool and waiting on a future | Keeps blocking file I/O off the async threads. |
| `move \|\| { ... }` closure | lambda capturing by value, `[=]` | Required for work sent to another thread. |
| `#[serde(default)]`, `#[serde(rename_all = "lowercase")]` | | Use the default when the parameter is missing, and map `regular` ↔ `Session::Regular`. |
| `if cond && let Some(x) = ... { }` | `if (cond) if (auto x = ...)` | A "let chain", available in Rust 2024. |
| `start.iter_days().take_while(...)` | a range-based loop over dates | Iterators are lazy, like C++20 ranges. |

### React and TypeScript

| Concept | Closest C++ idea | In this code |
|---|---|---|
| Component: a function returning JSX (HTML-like markup) | a function that builds a view from its inputs | `PriceChart({ bars })` returns a `<div>`. |
| Props | `const` parameters | `bars`, `iex`, `sip`, `rows`, `selection`. A child never changes its props. |
| `useState` | a member variable whose setter also schedules a redraw | `selection`, `loaded`, `status` in `App`. |
| Re-render | calling the view function again | React calls `HistoryView()` again after each state change and updates only what changed on the page. |
| `useEffect(fn, deps)` | code to run after drawing, with an optional cleanup like a destructor | Creating the chart (`[]`) and loading data into it (`[bars]`). |
| `useRef` | a pointer member that survives re-renders and doesn't trigger them | `containerRef` (the `<div>`), `handlesRef` (chart objects), `latestRequest`. |
| `type X = { ... }` | a `struct` declaration, checked at compile time only | `ChartBar`, `Selection`, `BarQuery`. |
| `'iex' \| 'sip'` (literal union) | an `enum class` | `Feed`, `Timeframe`, `Session`. |
| `async` / `await` / `Promise` | `std::future` | `fetch` calls in `api.ts`. |

## 6. Limits and next steps

- **No trading calendar.** On half days, such as the day after Thanksgiving with a 13:00 close, bars from 13:00 to 16:00 count as regular hours. The quality chart then shows more than 210 SIP bars, and those candles aren't faded.
- **Lines bridge gaps.** The IEX and SIP lines draw straight segments across periods with no bars, such as overnight or when IEX has no trades.
- **Rebuild after frontend changes.** `viz` serves `web/dist`, which only changes when you run `npm run build`. Use `npm run dev` while editing.
- **API types are written twice.** The JSON shapes live in Rust (`viz/main.rs`, `viz/live.rs`) and in TypeScript (`api.ts`, `live/liveTypes.ts`), kept in sync by hand.
- **Large requests.** A year of 1-minute bars is about 200k points per feed. The 366-day cap keeps requests reasonable, but use 15-minute or larger bars for long ranges.
- **History doesn't update live.** Live data is on the separate Live tab ([viz-live.md](viz-live.md)); the History tab shows only downloaded files.

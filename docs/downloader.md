# Historical bars downloader

This doc is for a developer who knows C++ and Python and is new to Rust. It explains how to run the downloader, what it produces, and how the code works.

## 1. Overview

The downloader fetches **1-minute bars** from Alpaca's market data API for a list of symbols and a date range, on one or both feeds (IEX, SIP). It saves them as **one Parquet file per feed, symbol and New York trading date**.

The data changes shape at each step:

```mermaid
flowchart LR
    API[("Alpaca REST API")] -->|"JSON page, gzip"| Page["BarsPage<br/>one response"]
    Page -->|"get_bars appends<br/>every page"| Bars["Vec#lt;Bar#gt;<br/>one feed + symbol"]
    Bars -->|"split_by_trading_date"| Days["BTreeMap#lt;NaiveDate, Vec#lt;Bar#gt;#gt;<br/>one entry per New York date"]
    Days -->|"bars_to_batch<br/>rows to columns"| Batch["RecordBatch<br/>Arrow columns"]
    Batch -->|"ArrowWriter, zstd<br/>.tmp then rename"| File[("data/feed/bars_1min/SYMBOL/date.parquet")]
```

`src/bin/download.rs` ties these steps together as a command-line program.

> The diagrams in this doc use Mermaid. GitHub renders them automatically. In VS Code, install the **Markdown Preview Mermaid Support** extension, then open the Markdown preview. `#lt;` and `#gt;` in the diagram source are Mermaid's escapes for `<` and `>`.

| File | Role |
|---|---|
| `src/lib.rs` | Declares the library modules `alpaca`, `logging` and `storage`. |
| `src/alpaca.rs` | `Feed`, `Bar`, and the HTTP `Client`, which handles pagination and retries. |
| `src/storage.rs` | Path layout, splitting bars by date, and writing and reading Parquet. |
| `src/logging.rs` | Sends logs to the terminal and to a daily log file. |
| `src/bin/download.rs` | The `download` command: parses arguments and runs the loop. |
| `tests/live_alpaca.rs` | Tests that call the real API. They are skipped by default. |

## 2. How to run it

### Set up keys

The program reads three variables from `.env` in the repo root. The file is gitignored; see `.env.example` for the names.

```
APCA_API_KEY_ID=...
APCA_API_SECRET_KEY=...
APCA_DATA_URL=https://data.alpaca.markets
```

Variables already set in the environment work too, so the `.env` file is optional.

### Download data

```bash
cargo run --release --bin download -- --symbols AAPL,MSFT,SPY --start 2026-09-01 --end 2026-12-05
```

- Arguments after `--` go to the program, not to `cargo`.
- `--release` builds an optimized binary. The first build takes about 1.5 minutes; after that the download itself takes seconds.
- Logs go to the terminal **and** to `logs/download.YYYY-MM-DD.log`. Each run adds to the end of that day's file:
  ```
  2026-12-06T15:42:31.221205Z  INFO download started args=Args { symbols: ["AAPL"], start: 2026-12-01, ... }
  2026-12-06T15:42:31.865264Z  INFO saved feed=iex symbol=AAPL days=4 bars=1623
  2026-12-06T15:42:31.865589Z  INFO download finished
  ```
- On failure, the full error chain is logged and the exit code is 1:
  ```
  ERROR download failed: downloading iex bars for NOPE_XX: GET /v2/stocks/bars failed with 400 Bad Request: {"message":"invalid symbol: NOPE_XX"}
  ```

### Run the tests

```bash
cargo test                    # offline unit tests (parsing, dates, Parquet round trip)
cargo test -- --ignored       # live tests against Alpaca; needs .env and network
cargo clippy --all-targets    # linter
```

### Load the data in Python

```python
import pandas as pd

df = pd.read_parquet("data/sip/bars_1min/AAPL/")                      # every day in the folder
day = pd.read_parquet("data/iex/bars_1min/AAPL/2026-09-02.parquet")   # one day
df["ts_ny"] = df.ts.dt.tz_convert("America/New_York")                 # New York local time
```

## 3. Reference

### Command-line options

| Option | Required | Default | Meaning |
|---|---|---|---|
| `--symbols` | yes | | Comma-separated tickers. They are converted to upper case and may contain only letters, digits and `.` (checked by `storage::normalize_symbol`). |
| `--start` | yes | | First New York date, `YYYY-MM-DD`. |
| `--end` | yes | | Last New York date, **inclusive**. |
| `--feeds` | no | `iex,sip` | Comma-separated: `iex`, `sip`. |
| `--out` | no | `data` | Output root directory. |
| `--log-dir` | no | `logs` | Log directory. One file per UTC day: `download.YYYY-MM-DD.log`. |

`--help` prints the same list.

### File layout

```
<out>/<feed>/bars_1min/<SYMBOL>/<YYYY-MM-DD>.parquet
data/sip/bars_1min/AAPL/2026-09-02.parquet
```

The date is the **New York trading date**, not the UTC date. A file holds every bar of that day from 00:00 to 24:00 New York time, including pre-market (from 04:00) and after-hours (to 20:00).

### Parquet columns

Each row is one 1-minute bar. `ts` is the **start** of the minute.

| Column | Arrow type | Alpaca field | Meaning |
|---|---|---|---|
| `ts` | `timestamp[ns, UTC]` | `t` | Start of the bar. |
| `open` | `float64` | `o` | First trade price. |
| `high` | `float64` | `h` | Highest trade price. |
| `low` | `float64` | `l` | Lowest trade price. |
| `close` | `float64` | `c` | Last trade price. |
| `volume` | `uint64` | `v` | Shares traded. |
| `trade_count` | `uint64` | `n` | Number of trades. |
| `vwap` | `float64` | `vw` | Volume-weighted average price. |

Compression is zstd. Rows are sorted by `ts` and timestamps are unique; the writer refuses anything else.

### Built-in behavior

| Situation | What happens |
|---|---|
| Date range | Requests run from `--start` 00:00 New York time to the day after `--end` at 00:00 New York time, converted to UTC. |
| Recent SIP data | The end is clamped to *now − 16 minutes*, because the free plan refuses the last 15 minutes of SIP. IEX is clamped to *now*. |
| Range entirely too recent | That feed is skipped with a warning. |
| Pagination | 10,000 bars per page, following `next_page_token` until it is `null`. |
| Prices | `adjustment=raw`: prices are **not** adjusted for splits or dividends. |
| HTTP 429 (rate limit) | Waits until the `X-Ratelimit-Reset` time (1–60 s), then retries. |
| HTTP 5xx or network error | Retries after 2, 4, 8 and 16 s. Gives up after 5 attempts. |
| Other HTTP errors (e.g. 403, bad symbol) | Fails at once with Alpaca's message. |
| Request timeout | 30 s. |
| A day with no bars (weekend, holiday) | No file is written. |
| Re-running the same range | Files are overwritten. Nothing is skipped. |
| Any error | The run stops, the error is logged to the terminal and the log file, and the exit code is 1. Files written before the error stay on disk. |
| Logging | Level INFO and up. Timestamps are UTC. The file has no color codes. The log date rolls over at midnight UTC. |
| Crash during a write | Data goes to `<date>.parquet.tmp` and is renamed when complete, so a crash never leaves a half-written `.parquet`. |

## 4. How the code works

### Structure: types, functions, and who uses whom

Dotted arrows mean "uses". The diamond means "contains": a `BarsPage` holds the bars for each symbol.

```mermaid
classDiagram
    direction LR

    class download {
        <<binary: src/bin/download.rs>>
        +main() ExitCode
        -run(args) Result
        -new_york_midnight(date) DateTime~Utc~
    }
    class logging {
        <<module: src/logging.rs>>
        +init(log_dir, name) Result~WorkerGuard~
    }
    class Args {
        <<clap Parser>>
        +Vec~String~ symbols
        +NaiveDate start
        +NaiveDate end
        +Vec~Feed~ feeds
        +PathBuf out
        +PathBuf log_dir
    }
    class Client {
        -ReqwestClient http
        -String base_url
        -String key_id
        -String secret_key
        +new(base_url, key_id, secret_key) Result~Client~
        +from_env() Result~Client~
        +get_bars(feed, symbol, start, end) Result~Vec~Bar~~
        -get_json(path, query) Result~T~
    }
    class Feed {
        <<enumeration>>
        Iex
        Sip
        +as_str() str
        +clamp_end(end, now) DateTime~Utc~
    }
    class BarsPage {
        <<private, JSON response>>
        +Option~HashMap~ bars
        +Option~String~ next_page_token
    }
    class Bar {
        +DateTime~Utc~ ts
        +f64 open
        +f64 high
        +f64 low
        +f64 close
        +u64 volume
        +u64 trade_count
        +f64 vwap
    }
    class storage {
        <<module: src/storage.rs>>
        +normalize_symbol(symbol) Result~String~
        +bars_path(root, feed, symbol, date) PathBuf
        +trading_date(ts) NaiveDate
        +split_by_trading_date(Vec~Bar~ bars) BTreeMap
        +bars_schema() SchemaRef
        +bars_to_batch(bars) RecordBatch
        +write_bars(path, bars) Result
        +read_bars(path) Result~Vec~Bar~~
    }

    download ..> Args : parses
    download ..> Client : calls get_bars
    download ..> storage : splits and writes
    download ..> logging : starts logs, keeps guard
    Args --> Feed : feeds
    Client ..> BarsPage : parses each page into
    BarsPage o-- Bar : symbol to bars
    Client ..> Bar : returns Vec
    storage ..> Bar : reads and writes
```

### Call sequence: one run, step by step

```mermaid
sequenceDiagram
    autonumber
    participant M as main() in download.rs
    participant C as Client in alpaca.rs
    participant A as Alpaca API
    participant S as storage.rs
    participant D as Disk

    M->>M: load .env, parse Args
    M->>M: logging::init(log_dir) returns guard, log "download started"
    M->>M: run(args): Client::from_env()
    M->>M: start and end dates to UTC (new_york_midnight)
    loop each feed
        M->>M: feed.clamp_end(end, now)
        loop each symbol
            M->>C: get_bars(feed, symbol, start, end)
            loop until next_page_token is null
                C->>A: GET /v2/stocks/bars via get_json
                Note over C,A: get_json retries on 429, 5xx and network errors
                A-->>C: JSON page
                C->>C: serde parses BarsPage, append its bars
            end
            C-->>M: Vec of Bar
            M->>S: split_by_trading_date(bars)
            S-->>M: BTreeMap of date to Vec of Bar
            loop each date
                M->>S: write_bars(path, day_bars)
                S->>S: check timestamps, bars_to_batch
                S->>D: write date.parquet.tmp
                S->>D: rename to date.parquet
            end
            M->>M: log "saved" with days and bars
        end
    end
    alt run returned Ok
        M->>M: log "download finished", exit code 0
    else run returned Err
        M->>M: log "download failed" with error chain, exit code 1
    end
    Note over M: guard dropped at end of main, flushes log file
```

### `src/alpaca.rs`: talking to Alpaca

**`Feed`** is a plain enum, the equivalent of a C++ `enum class`:

```rust
pub enum Feed { Iex, Sip }
```

It implements two standard traits:
- `FromStr` lets `"sip".parse::<Feed>()` work. clap uses it to parse `--feeds`.
- `Display` lets `format!("{feed}")` work, like overloading `operator<<`.

`Feed::clamp_end` holds the "SIP is 16 minutes behind" rule in one place.

**`Bar`** is the row type. `#[derive(Deserialize)]` makes the `serde` library generate the JSON parsing code at compile time. `#[serde(rename = "o")]` maps Alpaca's short field names to readable ones:

```rust
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Bar {
    #[serde(rename = "t")]
    pub ts: DateTime<Utc>,
    #[serde(rename = "o")]
    pub open: f64,
    // ...
}
```

`BarsPage` mirrors one JSON response: `{"bars": {"AAPL": [...]}, "next_page_token": "..."}`. Both fields are `Option`, because Alpaca can send `null`.

**`Client`** wraps a `reqwest::Client`, which is an HTTP connection pool, together with the keys:
- `Client::from_env()` reads the three environment variables.
- `get_bars` is the **pagination loop**: build the query, call `get_json`, append that page's bars, and stop when `next_page_token` is `None`.
- `get_json` is the **retry loop**. It is generic: `get_json::<T>` parses the response body into any type `T` that serde can deserialize, much like a C++ template with a concept constraint. A `match` on the response decides what to do:

```rust
let wait = match response {
    Ok(resp) if resp.status().is_success() => { /* parse and return */ }
    Ok(resp) if resp.status() == StatusCode::TOO_MANY_REQUESTS => rate_limit_wait(resp.headers()),
    Ok(resp) if resp.status().is_server_error() => backoff(attempt),
    Ok(resp) => { /* other status: bail! with Alpaca's message */ }
    Err(err) => backoff(attempt),   // network error
};
```

The same retry logic as a flowchart:

```mermaid
flowchart TD
    Start(["get_json(path, query)"]) --> Send["send GET with key headers<br/>attempt n of 5"]
    Send --> Resp{"response"}
    Resp -->|"2xx"| Parse["parse JSON body into T"]
    Parse -->|"ok"| Ok(["return Ok(T)"])
    Parse -->|"invalid JSON"| Fail(["return Err, no retry"])
    Resp -->|"other 4xx, e.g. bad symbol"| Fail
    Resp -->|"429 rate limit"| Reset["wait = until X-Ratelimit-Reset<br/>1 to 60 s"]
    Resp -->|"5xx or network error"| Backoff["wait = 2, 4, 8 or 16 s<br/>by attempt"]
    Reset --> Left{"attempts left?"}
    Backoff --> Left
    Left -->|"yes"| Sleep["sleep(wait)"]
    Sleep --> Send
    Left -->|"no"| GiveUp(["return Err: failed after 5 attempts"])
```

The keys go only into request headers. They are never logged, and error messages contain only the URL, which has no keys in it.

`async fn` and `.await` work like C++20 coroutines. The function pauses at each network call instead of blocking a thread. The **tokio** runtime, started by `#[tokio::main]` in `download.rs`, is the event loop that resumes it. Requests run one after another, because the 200 requests/min limit is the real bottleneck.

### `src/storage.rs`: files and Parquet

**Dates.** `trading_date(ts)` converts a UTC timestamp to `America/New_York` time and takes the date. The `chrono-tz` crate handles daylight saving: New York is UTC−4 in summer and UTC−5 in winter.

**Rows to columns.** Parquet and Arrow store data by column, so `bars_to_batch` turns a `&[Bar]` (an array of structs) into one array per column (a struct of arrays):
- `RecordBatch` is Arrow's in-memory table: a schema plus equal-length columns.
- `ArrayRef` is `Arc<dyn Array>`. `Arc` is like `std::shared_ptr`, and `dyn Array` is like a pointer to an abstract base class.
- The small closures `f64_column(|bar| bar.open)` build one column each. The closures are lambdas passed as function pointers.

**Writing.** `write_bars` does four things:
1. Checks that timestamps are strictly increasing.
2. Creates the directories (`create_dir_all` is `mkdir -p`).
3. Writes `<date>.parquet.tmp` with Arrow's `ArrowWriter` and zstd compression.
4. Renames the file to `<date>.parquet`. A rename within one filesystem is atomic.

**Reading.** `read_bars` does the reverse. Columns come back as the abstract `dyn Array`. The helper `column::<T>()` uses `as_any().downcast_ref::<T>()`, Rust's `dynamic_cast`, to get the concrete type, such as `Float64Array`. The downloader doesn't call `read_bars` yet. It exists for the round-trip test and for later steps like the backtester.

### `src/bin/download.rs`: the command

Any file under `src/bin/` becomes its own executable that can use the library (`use trading_bot::...`).

`#[derive(Parser)]` on the `Args` struct makes **clap** generate the argument parser:
- each field becomes a flag
- each `///` comment becomes its help text
- `value_delimiter = ','` turns `AAPL,MSFT` into a `Vec<String>`
- `NaiveDate` (a date without time zone) and `Feed` are parsed through their `FromStr` implementations

The work is split between two functions:
- **`main`** sets things up and reports the outcome:
  1. loads `.env` and parses the arguments
  2. starts logging with `logging::init`
  3. calls `run`
  4. logs "finished" or "failed" and returns an `ExitCode` (0 or 1)
- **`run`** does the actual download:
  1. creates the client
  2. turns the dates into a UTC range with `new_york_midnight`
  3. for each feed, clamps the end time
  4. for each symbol, downloads all bars, splits them by New York date, and writes one file per day

The split exists so that errors reach the log file. Every error inside `run` travels up through `?` as an `anyhow::Error`, and `main` logs it with `error!("download failed: {err:#}")`. The `{:#}` format prints the whole context chain on one line, for example "downloading iex bars for NOPE_XX: GET … failed with 400 …".

### `src/logging.rs`: terminal and file logs

The `tracing` crate separates *emitting* log events (`info!`, `warn!`, `error!` anywhere in the code) from *where they go*. Where they go is decided once, by a subscriber built in `logging::init`:

```rust
tracing_subscriber::registry()
    .with(LevelFilter::INFO)                                          // drop DEBUG and TRACE
    .with(fmt::layer().with_target(false))                            // terminal, with colors
    .with(fmt::layer().with_target(false).with_ansi(false).with_writer(file_writer))  // file
    .try_init()
    .context("installing the log subscriber")?;
```

- **The file:** comes from `tracing-appender`. `RollingFileAppender` with `Rotation::DAILY` starts a new `download.YYYY-MM-DD.log` each day and creates the directory if needed.
- **The background writer:** `tracing_appender::non_blocking` hands lines to a background thread that writes them to disk, so logging never waits on file I/O.
- **The guard:** `init` returns a `WorkerGuard`, and `main` keeps it in `_log_guard`. When the guard goes out of scope at the end of `main`, its `Drop` implementation (Rust's destructor) flushes the remaining lines to the file. This is RAII, the same idea as a C++ `std::lock_guard`. A name starting with `_` keeps the value alive without "unused variable" warnings. A bare `_` would drop the guard immediately, and lines could be lost.

### Tests

- Unit tests live next to the code, inside `#[cfg(test)] mod tests { ... }`. That block is compiled only by `cargo test`, so it adds nothing to the real binary.
- Files in `tests/` are integration tests. They see only the library's public API, the way an outside user would.
- `#[ignore = "..."]` skips the live tests unless you pass `--ignored`, so normal test runs don't need network or keys.

## 5. Rust for C++ developers

These are the concepts used in this code:

| Rust | Closest C++ | Note |
|---|---|---|
| `Result<T, E>` and `?` | exceptions | Errors are return values. `?` returns early if there is an error. |
| `anyhow::Result`, `.context("...")` | `std::exception` plus a message | One error type for application code. `context` adds "what we were doing" to the error chain. |
| `Option<T>` | `std::optional<T>` | There is no null. Absence is always explicit. |
| `enum` and `match` | `enum class` and `switch` | `match` must handle every case, or the code does not compile. |
| `trait` (`FromStr`, `Display`) | abstract interface, concepts | A type opts in by writing `impl Trait for Type`. |
| `#[derive(...)]` | generated code | Macros write the trait implementation at compile time. |
| `&str`, `&[Bar]` | `std::string_view`, `std::span<const Bar>` | Borrowed views; the owner is `String` or `Vec<Bar>`. |
| Passing `Vec<Bar>` by value | `std::move` | The compiler forbids using the original after a move. |
| `Arc<T>` | `std::shared_ptr<T>` | Atomically reference-counted. |
| `Drop`, guard values | destructor, RAII (`std::lock_guard`) | Cleanup runs when the value goes out of scope, as with `WorkerGuard`. |
| `dyn Trait`, `downcast_ref` | base-class pointer, `dynamic_cast` | Runtime polymorphism. |
| `async fn`, `.await`, tokio | C++20 coroutines plus an event loop | Used for network I/O. |
| `BTreeMap`, `HashMap` | `std::map`, `std::unordered_map` | |
| crate, `Cargo.toml` | library, CMake plus a package manager | `cargo add <crate>` adds a dependency. |
| `mod`, `pub` | header and `public` | One file is one module. Items are private unless marked `pub`. |

## 6. Limits and next steps

- **No resume.** Every run downloads the whole range again. That's fine for months of bars; it will need to skip existing days once ranges get large. Doing that properly needs the trading calendar, to know which days *should* exist.
- **Stops at the first error.** For example, an invalid symbol in the list ends the run, and the symbols after it are not downloaded.
- **1-minute bars only.** Trades, top of book (Alpaca's `quotes` endpoint), daily bars and corporate actions will reuse the same client and storage pattern.
- **Raw prices.** A stock split inside the range shows up as a fake price jump until corporate actions are added.
- **A missing file is ambiguous.** It can mean a holiday or missing data. The trading calendar will tell these apart.

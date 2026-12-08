use std::process::ExitCode;
use std::time::Duration;

use anyhow::{Result, bail};
use chrono::DateTime;
use chrono_tz::America::New_York;
use clap::{Parser, Subcommand};
use trading_bot::clock::{now_ns, raw_now_ns, system_now_ns};
use trading_bot::md_client::{ClientConfig, Health, MdClient, MdUpdate, StreamKind};
use trading_bot::md_services::{DEFAULT_PREFIX, quiet_iceoryx_logs};
use trading_bot::msg::{BarKind, LiveBar, MdSnapshot, Symbol, SymbolState, TopOfBook, Trade, text};
use trading_bot::signals::shutdown_signal;

/// Prints the live market data published by md-gateway-alpaca, or sends it a request
#[derive(Parser)]
struct Args {
    #[command(subcommand)]
    command: Option<Command>,

    /// Only print these symbols (comma separated)
    #[arg(long, value_delimiter = ',')]
    only: Vec<String>,

    /// Print every snapshot (the 1-second heartbeat), not only the ones that change something
    #[arg(long)]
    snapshots: bool,

    /// Print only latency statistics, every few seconds, instead of the messages
    #[arg(long)]
    latency: bool,

    /// Seconds between two latency reports
    #[arg(long, default_value_t = 10, requires = "latency")]
    every: u64,

    /// iceoryx2 service name prefix
    #[arg(long, default_value = DEFAULT_PREFIX, hide = true)]
    prefix: String,
}

#[derive(Subcommand)]
enum Command {
    /// Add a symbol to the gateway's watchlist
    Add { symbol: String },
    /// Remove a symbol from the gateway's watchlist
    Remove { symbol: String },
    /// Print today's 1-minute bars of a symbol
    Bars { symbol: String },
    /// Print the watchlist and the gateway's state once
    Watchlist,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    tracing_subscriber::fmt().with_max_level(tracing::Level::WARN).with_writer(std::io::stderr).init();
    quiet_iceoryx_logs();
    match run(Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("Error: {err:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(args: Args) -> Result<()> {
    let config = ClientConfig { prefix: args.prefix.clone(), ..ClientConfig::new("md-tail") };
    let mut client = MdClient::start(config)?;
    match args.command {
        None => tail(&mut client, &args).await,
        Some(Command::Add { symbol }) => {
            println!("{}", client.requests.add_symbol(Symbol::new(&symbol)?).await?);
            Ok(())
        }
        Some(Command::Remove { symbol }) => {
            println!("{}", client.requests.remove_symbol(Symbol::new(&symbol)?).await?);
            Ok(())
        }
        Some(Command::Bars { symbol }) => {
            let bars = client.requests.today_bars(Symbol::new(&symbol)?).await?;
            for bar in &bars {
                println!("{}", bar_line(bar));
            }
            println!("{} bars", bars.len());
            Ok(())
        }
        Some(Command::Watchlist) => watchlist(&mut client).await,
    }
}

async fn watchlist(client: &mut MdClient) -> Result<()> {
    while let Some(update) = client.updates.recv().await {
        match update {
            MdUpdate::Snapshot(snapshot) => {
                println!("{}", status_line(&snapshot));
                for state in snapshot.symbols() {
                    println!("{}", row_line(state));
                }
                return Ok(());
            }
            MdUpdate::Health(Health::Paused) => bail!("no word from md-gateway-alpaca: is it running?"),
            _ => {}
        }
    }
    bail!("the md client stopped")
}

async fn tail(client: &mut MdClient, args: &Args) -> Result<()> {
    let only: Vec<Symbol> = args.only.iter().map(|name| Symbol::new(name.trim())).collect::<Result<_, _>>()?;
    let shown = |symbol: Symbol| only.is_empty() || only.contains(&symbol);
    let mut last_status = String::new();
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);
    let every = Duration::from_secs(args.every.max(1));
    let mut report_timer = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
    let mut latency = None;
    if args.latency {
        println!("latency report every {} s, in milliseconds:", every.as_secs());
        println!("  exchange → gateway:  the event's time (set by the exchange) to the gateway's receive time");
        println!("  gateway → md-tail:   the gateway's receive time to this program (our own pipeline)");
        println!("  exchange → md-tail:  the event's time to this program (the total)");
        println!("  bars are measured from the end of their minute");
        println!("  times use the gateway's NTP-calibrated clock, which md-tail reads from the snapshot");
        latency = Some(Latency::default());
    }
    println!("waiting for md-gateway-alpaca… (Ctrl-C to stop)");
    loop {
        let update = tokio::select! {
            _ = &mut shutdown => return Ok(()),
            _ = report_timer.tick(), if latency.is_some() => {
                if let Some(latency) = latency.as_mut() {
                    latency.report(every);
                }
                continue;
            }
            update = client.updates.recv() => match update {
                Some(update) => update,
                None => bail!("the md client stopped"),
            },
        };
        if let Some(latency) = latency.as_mut()
            && !matches!(update, MdUpdate::Health(_) | MdUpdate::Gap { .. })
        {
            latency.record(&update, shown);
            continue;
        }
        match update {
            MdUpdate::Health(Health::Live) => println!("--- gateway LIVE"),
            MdUpdate::Health(Health::Paused) => {
                println!("*** gateway PAUSED: no word from it for {:?}", Duration::from_secs(3));
                last_status.clear();
            }
            MdUpdate::Snapshot(snapshot) => {
                let status = format!("{}\n{}", status_line(&snapshot), rows_summary(&snapshot));
                if args.snapshots || status != last_status {
                    println!("--- {}", status_line(&snapshot));
                    println!("    {}", rows_summary(&snapshot));
                    last_status = status;
                }
            }
            MdUpdate::TopOfBook(top) if shown(top.symbol) => println!("{}", top_line(&top)),
            MdUpdate::Trade(trade) if shown(trade.symbol) => println!("{}", trade_line(&trade)),
            MdUpdate::Bar(bar) if shown(bar.symbol) => println!("{}", bar_line(&bar)),
            MdUpdate::Gap { stream, missed } => println!("!!! lost {missed} {} messages", stream_name(stream)),
            _ => {}
        }
    }
}

const MINUTE_NS: i64 = 60_000_000_000;

#[derive(Default)]
struct Latency {
    /// The gateway's calibration from the latest snapshot: `real time = raw counter + offset`.
    gateway_clock: Option<(i64, i64)>,
    top_of_book: Delays,
    trades: Delays,
    bars: Delays,
}

impl Latency {
    fn record(&mut self, update: &MdUpdate, shown: impl Fn(Symbol) -> bool) {
        if let MdUpdate::Snapshot(snapshot) = update {
            self.gateway_clock = Some((snapshot.clock_offset_ns, snapshot.clock_error_ns));
            return;
        }
        let Some((offset_ns, _)) = self.gateway_clock else { return };
        let now = raw_now_ns() + offset_ns;
        match update {
            MdUpdate::TopOfBook(top) if shown(top.symbol) => self.top_of_book.add(top.ts_ns, top.recv_ns, now),
            MdUpdate::Trade(trade) if shown(trade.symbol) => self.trades.add(trade.ts_ns, trade.recv_ns, now),
            MdUpdate::Bar(bar) if shown(bar.symbol) && matches!(bar.kind.get(), Ok(BarKind::Minute)) => {
                self.bars.add(bar.ts_ns + MINUTE_NS, bar.recv_ns, now)
            }
            _ => {}
        }
    }

    fn report(&mut self, every: Duration) {
        let title = format!("{} last {} s", time(now_ns()), every.as_secs());
        let groups = ["exchange → gateway (ms)", "gateway → md-tail (ms)", "exchange → md-tail (ms)"];
        println!("{title:<24}{:>7}    {:<32}    {:<32}    {:<32}", "", groups[0], groups[1], groups[2]);
        println!("{:<24}{:>7}{}", "", "count", format!("    {:>8}{:>8}{:>8}{:>8}", "min", "p50", "p99", "max").repeat(3));
        for (name, delays) in [("top_of_book", &mut self.top_of_book), ("trades", &mut self.trades), ("bars", &mut self.bars)] {
            println!("  {name:<22}{}", delays.summary());
            *delays = Delays::default();
        }
        println!("  {}", self.clock_line());
    }

    fn clock_line(&self) -> String {
        match self.gateway_clock {
            None => "no snapshot from the gateway yet".to_string(),
            Some((_, 0)) => "the gateway's clock is NOT calibrated (--no-ntp, or NTP unreachable): \
                             times from the exchange may be off by ~100 ms"
                .to_string(),
            Some((offset_ns, error_ns)) => {
                let behind_ns = raw_now_ns() + offset_ns - system_now_ns();
                format!(
                    "gateway clock calibrated with NTP, exact to ±{} ms (the system clock is {} ms behind it right now)",
                    ms(error_ns),
                    ms(behind_ns)
                )
            }
        }
    }
}

#[derive(Default)]
struct Delays {
    wire: Vec<i64>,
    local: Vec<i64>,
    total: Vec<i64>,
}

impl Delays {
    fn add(&mut self, event_ns: i64, recv_ns: i64, now_ns: i64) {
        self.wire.push(recv_ns - event_ns);
        self.local.push(now_ns - recv_ns);
        self.total.push(now_ns - event_ns);
    }

    fn summary(&mut self) -> String {
        if self.wire.is_empty() {
            return format!("{:>7}", 0);
        }
        format!(
            "{:>7}{}{}{}",
            self.wire.len(),
            percentiles(&mut self.wire),
            percentiles(&mut self.local),
            percentiles(&mut self.total)
        )
    }
}

fn percentiles(values: &mut [i64]) -> String {
    values.sort_unstable();
    let at = |q: f64| values[((values.len() - 1) as f64 * q).round() as usize];
    format!("    {:>8}{:>8}{:>8}{:>8}", ms(at(0.0)), ms(at(0.5)), ms(at(0.99)), ms(at(1.0)))
}

fn ms(ns: i64) -> String {
    let ms = ns as f64 / 1e6;
    if ms.abs() < 10.0 { format!("{ms:.2}") } else { format!("{ms:.0}") }
}

fn time(ts_ns: i64) -> String {
    DateTime::from_timestamp_nanos(ts_ns).with_timezone(&New_York).format("%H:%M:%S%.3f").to_string()
}

fn top_line(top: &TopOfBook) -> String {
    format!(
        "{}  {:<6} TOB    {} x {}   {} x {}",
        time(top.ts_ns),
        top.symbol,
        top.bid,
        top.ask,
        top.bid_size,
        top.ask_size
    )
}

fn trade_line(trade: &Trade) -> String {
    format!("{}  {:<6} TRADE  {}  {}", time(trade.ts_ns), trade.symbol, trade.price, trade.size)
}

fn bar_line(bar: &LiveBar) -> String {
    let kind = match bar.kind.get() {
        Ok(BarKind::Minute) => "",
        Ok(BarKind::Updated) => " (updated)",
        Ok(BarKind::Backfill) => " (backfill)",
        Err(_) => " (?)",
    };
    format!(
        "{}  {:<6} BAR    o {} h {} l {} c {}  v {}{kind}",
        time(bar.ts_ns),
        bar.symbol,
        bar.open,
        bar.high,
        bar.low,
        bar.close,
        bar.volume
    )
}

fn status_line(snapshot: &MdSnapshot) -> String {
    let show = |value: Result<String, _>| value.unwrap_or_else(|_: trading_bot::msg::MsgError| "?".into());
    format!(
        "feed {}  upstream {}  session {}  {} symbols",
        show(snapshot.feed.get().map(|f| f.to_string())),
        show(snapshot.upstream.get().map(|u| format!("{u:?}"))),
        show(snapshot.session.get().map(|s| format!("{s:?}"))),
        snapshot.symbol_count
    )
}

fn subscription(state: &SymbolState) -> String {
    let base = state.subscription.get().map_or("?".to_string(), |s| format!("{s:?}").to_lowercase());
    match text(&state.trading_status) {
        "" => base,
        status => format!("{base} {status} {}", text(&state.reason)).trim_end().to_string(),
    }
}

fn rows_summary(snapshot: &MdSnapshot) -> String {
    snapshot.symbols().iter().map(|s| format!("{} {}", s.symbol, subscription(s))).collect::<Vec<_>>().join(", ")
}

fn row_line(state: &SymbolState) -> String {
    let top = &state.top_of_book;
    let last = if state.last_trade.seq == 0 { "-".to_string() } else { state.last_trade.price.to_string() };
    let book = if top.seq == 0 { "-".to_string() } else { format!("{} x {}", top.bid, top.ask) };
    format!("{:<6} {:<12} last {:<10} {:<22} day vol {}", state.symbol, subscription(state), last, book, state.day_volume)
}

fn stream_name(stream: StreamKind) -> &'static str {
    match stream {
        StreamKind::TopOfBook => "top_of_book",
        StreamKind::Trades => "trades",
        StreamKind::Bars => "bars",
    }
}

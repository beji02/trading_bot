use std::net::SocketAddr;
use std::time::Duration;

use anyhow::Result;
use clap::Parser;
use tokio::io::{AsyncBufReadExt, BufReader};
use trading_bot::alpaca_sim::{AlpacaSim, SimConfig, SimControl};

/// A local server that speaks Alpaca's market data WebSocket protocol, with fault injection.
#[derive(Parser)]
struct Args {
    /// WebSocket stream (APCA_STREAM_URL)
    #[arg(long, default_value = "127.0.0.1:47500")]
    listen: SocketAddr,
    /// REST API: bars, clock and calendar (APCA_DATA_URL and APCA_API_BASE_URL)
    #[arg(long, default_value = "127.0.0.1:47501")]
    rest_listen: SocketAddr,
    #[arg(long, default_value_t = 1)]
    seed: u64,
    /// One frame (a batch of messages) per tick
    #[arg(long, default_value_t = 100)]
    tick_ms: u64,
    #[arg(long, default_value_t = 2.0)]
    top_of_book_per_sec: f64,
    #[arg(long, default_value_t = 1.0)]
    trades_per_sec: f64,
    #[arg(long, default_value_t = 60)]
    bar_secs: u64,
    /// Closed bars made up for each new symbol, so charts start with some history
    #[arg(long, default_value_t = 240)]
    history_bars: usize,
    #[arg(long, default_value_t = 1)]
    max_connections: usize,
    #[arg(long, default_value_t = 30)]
    max_symbols: usize,
}

const HELP: &str = "commands:
  drop                     close every connection abruptly
  freeze                   current connections stop reading and writing (a hung server)
  pause | resume           stop or restart market data
  reject-auth on|off       answer logins with error 402
  status SYMBOL CODE [RC]  send a trading status, e.g. 'status AAPL H T12' (halt), 'status AAPL T' (trading)
  info                     connections and subscriptions
  quit";

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt().with_max_level(tracing::Level::INFO).init();
    let args = Args::parse();
    let config = SimConfig {
        credentials: None,
        max_connections: args.max_connections,
        max_symbols: args.max_symbols,
        auth_timeout: Duration::from_secs(10),
        tick: Duration::from_millis(args.tick_ms.max(1)),
        top_of_book_per_sec: args.top_of_book_per_sec,
        trades_per_sec: args.trades_per_sec,
        bar_interval: Duration::from_secs(args.bar_secs.max(1)),
        history_bars: args.history_bars,
        seed: args.seed,
    };
    let sim = AlpacaSim::start(config, args.listen, args.rest_listen).await?;
    println!("Alpaca simulator: stream {} , REST {}", sim.url("iex"), sim.rest_url());
    println!("The market is open all day, every day. Run `md-gateway-alpaca --sim` to use it.");
    println!("{HELP}");
    let control = sim.control();
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Some(line) = lines.next_line().await? {
        let words: Vec<&str> = line.split_whitespace().collect();
        if words.first() == Some(&"quit") {
            break;
        }
        run_command(&control, &words);
    }
    Ok(())
}

fn run_command(control: &SimControl, words: &[&str]) {
    match words {
        [] => {}
        ["drop"] => control.drop_connections(),
        ["freeze"] => control.freeze_connections(),
        ["pause"] => control.set_paused(true),
        ["resume"] => control.set_paused(false),
        ["reject-auth", "on"] => control.set_reject_auth(true),
        ["reject-auth", "off"] => control.set_reject_auth(false),
        ["status", symbol, code] => control.send_status(symbol, code, ""),
        ["status", symbol, code, reason] => control.send_status(symbol, code, reason),
        ["info"] => println!(
            "accepted {} connections, {} logged in, subscribed: {:?}",
            control.accepted_connections(),
            control.authenticated_connections(),
            control.subscribed_symbols()
        ),
        _ => println!("{HELP}"),
    }
}

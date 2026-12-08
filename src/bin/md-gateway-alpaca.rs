use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::Parser;
use tracing::{error, info};
use trading_bot::alpaca::{self, env_var};
use trading_bot::alpaca_stream::StreamConfig;
use trading_bot::clock::DEFAULT_NTP_SERVER;
use trading_bot::logging;
use trading_bot::md_gateway::{self, BACKFILL_REPEAT, GatewayConfig};
use trading_bot::md_services::{DEFAULT_PREFIX, quiet_iceoryx_logs};
use trading_bot::msg::{LiveFeed, Symbol};
use trading_bot::signals::shutdown_signal;

const SIM_STREAM: &str = "ws://127.0.0.1:47500";
const SIM_REST: &str = "http://127.0.0.1:47501";

/// Streams live market data from Alpaca into shared memory (iceoryx2) for the other processes
#[derive(Parser, Debug)]
struct Args {
    /// Alpaca feed: iex (free), sip (paid subscription) or test (the FAKEPACA symbol, any time of day)
    #[arg(long, default_value = "iex")]
    feed: LiveFeed,

    /// Symbols to watch when there is no saved watchlist yet
    #[arg(long, value_delimiter = ',', default_value = "AAPL,MSFT,SPY")]
    symbols: Vec<String>,

    /// Use the local simulator (`alpaca-sim` with its default ports) instead of Alpaca
    #[arg(long)]
    sim: bool,

    /// The watchlist is saved here and reloaded at startup
    #[arg(long, default_value = "data/live/watchlist.json")]
    watchlist: PathBuf,

    /// Log directory; one file per day: md-gateway-alpaca.YYYY-MM-DD.log
    #[arg(long, default_value = "logs")]
    log_dir: PathBuf,

    /// NTP server that calibrates the clock used for every timestamp (recv_ns, snapshots)
    #[arg(long, default_value = DEFAULT_NTP_SERVER)]
    ntp_server: String,

    /// Don't calibrate: timestamps follow the system clock, which swings by ~100 ms on WSL2
    #[arg(long)]
    no_ntp: bool,

    /// iceoryx2 service name prefix
    #[arg(long, default_value = DEFAULT_PREFIX, hide = true)]
    prefix: String,

    /// Snapshot (heartbeat) period
    #[arg(long, default_value_t = 1000, hide = true)]
    snapshot_ms: u64,
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    let _log_guard = match logging::init(&args.log_dir, "md-gateway-alpaca") {
        Ok(guard) => guard,
        Err(err) => {
            eprintln!("Error: {err:#}");
            return ExitCode::FAILURE;
        }
    };
    quiet_iceoryx_logs();
    info!(?args, "md-gateway-alpaca starting");
    match run(args).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            error!("md-gateway-alpaca failed: {err:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(args: Args) -> Result<()> {
    dotenvy::dotenv().ok();
    let default_symbols =
        args.symbols.iter().map(|name| Symbol::new(name.trim())).collect::<Result<Vec<_>, _>>().context("--symbols")?;
    let (stream, data_api, trading_api) = if args.sim {
        let key = env_var("APCA_API_KEY_ID").unwrap_or_else(|_| "sim".into());
        let secret = env_var("APCA_API_SECRET_KEY").unwrap_or_else(|_| "sim".into());
        let stream = StreamConfig::new(&format!("{SIM_STREAM}/v2/{}", args.feed), &key, &secret);
        let rest = Arc::new(alpaca::Client::new(SIM_REST, &key, &secret)?);
        (stream, rest.clone(), rest)
    } else {
        (
            StreamConfig::from_env(args.feed.as_str())?,
            Arc::new(alpaca::Client::from_env()?),
            Arc::new(alpaca::Client::trading_from_env()?),
        )
    };
    info!(url = %stream.url, "Alpaca stream");
    let config = GatewayConfig {
        feed: args.feed,
        stream,
        bars_api: (args.feed != LiveFeed::Test).then_some(data_api),
        calendar_api: Some(trading_api),
        prefix: args.prefix,
        watchlist_path: Some(args.watchlist),
        default_symbols,
        snapshot_every: Duration::from_millis(args.snapshot_ms.max(10)),
        backfill_repeat: BACKFILL_REPEAT,
        ntp_server: (!args.no_ntp).then_some(args.ntp_server),
    };
    md_gateway::run(config, shutdown_signal()).await
}

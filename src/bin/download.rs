use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, NaiveDate, Utc};
use chrono_tz::America::New_York;
use clap::Parser;
use tracing::{error, info, warn};

use trading_bot::alpaca::{Client, Feed};
use trading_bot::logging;
use trading_bot::storage::{bars_path, normalize_symbol, split_by_trading_date, write_bars};

/// Download Alpaca 1-minute bars into Parquet files: <out>/<feed>/bars_1min/<SYMBOL>/<YYYY-MM-DD>.parquet
#[derive(Parser, Debug)]
struct Args {
    /// Comma-separated symbols, e.g. AAPL,MSFT,SPY
    #[arg(long, value_delimiter = ',', required = true)]
    symbols: Vec<String>,

    /// First New York trading date to download (YYYY-MM-DD)
    #[arg(long)]
    start: NaiveDate,

    /// Last New York trading date to download, inclusive (YYYY-MM-DD)
    #[arg(long)]
    end: NaiveDate,

    /// Comma-separated feeds: iex, sip
    #[arg(long, value_delimiter = ',', default_value = "iex,sip")]
    feeds: Vec<Feed>,

    /// Output directory
    #[arg(long, default_value = "data")]
    out: PathBuf,

    /// Log directory; one file per day: download.YYYY-MM-DD.log
    #[arg(long, default_value = "logs")]
    log_dir: PathBuf,
}

#[tokio::main]
async fn main() -> ExitCode {
    dotenvy::dotenv().ok();
    let args = Args::parse();

    let _log_guard = match logging::init(&args.log_dir, "download") {
        Ok(guard) => guard,
        Err(err) => {
            eprintln!("Error: {err:#}");
            return ExitCode::FAILURE;
        }
    };

    info!(?args, "download started");
    match run(&args).await {
        Ok(()) => {
            info!("download finished");
            ExitCode::SUCCESS
        }
        Err(err) => {
            error!("download failed: {err:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(args: &Args) -> Result<()> {
    ensure!(args.start <= args.end, "--start must not be after --end");

    let client = Client::from_env()?;
    let start = new_york_midnight(args.start)?;
    let end = new_york_midnight(args.end.succ_opt().context("--end is out of range")?)?;
    let now = Utc::now();

    for &feed in &args.feeds {
        let feed_end = feed.clamp_end(end, now);
        if feed_end <= start {
            warn!(%feed, "skipping: the whole range is too recent for this feed");
            continue;
        }

        for symbol in &args.symbols {
            let symbol = normalize_symbol(symbol)?;
            let bars = client
                .get_bars(feed, &symbol, start, feed_end)
                .await
                .with_context(|| format!("downloading {feed} bars for {symbol}"))?;

            let total = bars.len();
            let days = split_by_trading_date(bars);
            for (date, day_bars) in &days {
                write_bars(&bars_path(&args.out, feed, &symbol, *date), day_bars)?;
            }
            info!(%feed, %symbol, days = days.len(), bars = total, "saved");
        }
    }
    Ok(())
}

fn new_york_midnight(date: NaiveDate) -> Result<DateTime<Utc>> {
    date.and_hms_opt(0, 0, 0)
        .and_then(|midnight| midnight.and_local_timezone(New_York).single())
        .map(|midnight| midnight.with_timezone(&Utc))
        .with_context(|| format!("no unique New York midnight on {date}"))
}

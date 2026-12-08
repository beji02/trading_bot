mod live;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use anyhow::{Context, Result, anyhow};
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, NaiveDate, Utc};
use clap::Parser;
use serde::{Deserialize, Serialize};
use tower_http::services::ServeDir;
use tracing::{error, info, warn};

use trading_bot::aggregate::{Timeframe, aggregate, is_regular_hours, new_york_time};
use trading_bot::alpaca::{Bar, Feed};
use trading_bot::logging;
use trading_bot::md_services::{DEFAULT_PREFIX, quiet_iceoryx_logs};
use trading_bot::storage::{Catalog, bars_path, list_catalog, normalize_symbol, read_bars, read_bars_range};

const MAX_RANGE_DAYS: i64 = 366;

/// Serve a local web page with charts of the downloaded bars
#[derive(Parser, Debug)]
struct Args {
    /// Data directory written by the downloader
    #[arg(long, default_value = "data")]
    data: PathBuf,

    /// Directory with the built web page (run `npm run build` in web/ first)
    #[arg(long, default_value = "web/dist")]
    web: PathBuf,

    /// Port to listen on; the server only accepts connections from this machine
    #[arg(long, default_value_t = 8080)]
    port: u16,

    /// Log directory; one file per day: viz.YYYY-MM-DD.log
    #[arg(long, default_value = "logs")]
    log_dir: PathBuf,

    /// iceoryx2 service name prefix of the md gateway (for the Live tab)
    #[arg(long, default_value = DEFAULT_PREFIX, hide = true)]
    md_prefix: String,
}

struct AppState {
    data: PathBuf,
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    let _log_guard = match logging::init(&args.log_dir, "viz") {
        Ok(guard) => guard,
        Err(err) => {
            eprintln!("Error: {err:#}");
            return ExitCode::FAILURE;
        }
    };

    quiet_iceoryx_logs();
    info!(?args, "viz starting");
    match serve(args).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            error!("viz failed: {err:#}");
            ExitCode::FAILURE
        }
    }
}

async fn serve(args: Args) -> Result<()> {
    if !args.web.join("index.html").exists() {
        warn!(
            web = %args.web.display(),
            "no index.html found: build the page with `npm install && npm run build` in web/"
        );
    }
    let state = Arc::new(AppState { data: args.data });
    let mut app = Router::new()
        .route("/api/catalog", get(catalog))
        .route("/api/bars", get(bars))
        .route("/api/quality", get(quality))
        .with_state(state);
    match live::start(&args.md_prefix) {
        Ok(live) => app = app.merge(live::routes().with_state(live)),
        Err(err) => warn!("the Live tab is off: {err:#}"),
    }
    let app = app.fallback_service(ServeDir::new(&args.web));

    let addr = SocketAddr::from(([127, 0, 0, 1], args.port));
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("binding {addr}"))?;
    info!("charts at http://{addr}");
    axum::serve(listener, app).await.context("serving HTTP")
}

async fn catalog(State(state): State<Arc<AppState>>) -> Result<Json<Catalog>, ApiError> {
    let root = state.data.clone();
    let catalog = blocking(move || list_catalog(&root)).await?;
    Ok(Json(catalog))
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Session {
    #[default]
    All,
    Regular,
}

#[derive(Debug, Deserialize)]
struct BarsQuery {
    feed: String,
    symbol: String,
    start: NaiveDate,
    end: NaiveDate,
    timeframe: String,
    #[serde(default)]
    session: Session,
}

#[derive(Debug, Serialize)]
struct ChartBar {
    time: i64,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    volume: u64,
    trade_count: u64,
    vwap: f64,
    extended: bool,
}

impl ChartBar {
    fn new(bar: &Bar, timeframe: Timeframe) -> Self {
        Self {
            time: chart_time(bar.ts),
            open: bar.open,
            high: bar.high,
            low: bar.low,
            close: bar.close,
            volume: bar.volume,
            trade_count: bar.trade_count,
            vwap: bar.vwap,
            extended: timeframe != Timeframe::Day1 && !is_regular_hours(bar.ts),
        }
    }
}

async fn bars(
    State(state): State<Arc<AppState>>,
    Query(query): Query<BarsQuery>,
) -> Result<Json<Vec<ChartBar>>, ApiError> {
    let feed: Feed = query.feed.parse().map_err(ApiError::bad_request)?;
    let symbol = normalize_symbol(&query.symbol).map_err(ApiError::bad_request)?;
    let timeframe: Timeframe = query.timeframe.parse().map_err(ApiError::bad_request)?;
    check_range(query.start, query.end)?;

    let root = state.data.clone();
    let (start, end, session) = (query.start, query.end, query.session);
    let rows = blocking(move || {
        let mut bars = read_bars_range(&root, feed, &symbol, start, end)?;
        if session == Session::Regular {
            bars.retain(|bar| is_regular_hours(bar.ts));
        }
        Ok(aggregate(&bars, timeframe)
            .iter()
            .map(|bar| ChartBar::new(bar, timeframe))
            .collect())
    })
    .await?;
    Ok(Json(rows))
}

#[derive(Debug, Deserialize)]
struct QualityQuery {
    symbol: String,
    start: NaiveDate,
    end: NaiveDate,
}

#[derive(Debug, Serialize)]
struct DayQuality {
    date: NaiveDate,
    feed: Feed,
    bars: usize,
    regular_bars: usize,
}

async fn quality(
    State(state): State<Arc<AppState>>,
    Query(query): Query<QualityQuery>,
) -> Result<Json<Vec<DayQuality>>, ApiError> {
    let symbol = normalize_symbol(&query.symbol).map_err(ApiError::bad_request)?;
    check_range(query.start, query.end)?;

    let root = state.data.clone();
    let (start, end) = (query.start, query.end);
    let rows = blocking(move || {
        let mut rows = Vec::new();
        for feed in [Feed::Iex, Feed::Sip] {
            for date in start.iter_days().take_while(|date| *date <= end) {
                let path = bars_path(&root, feed, &symbol, date);
                if !path.exists() {
                    continue;
                }
                let bars = read_bars(&path)?;
                rows.push(DayQuality {
                    date,
                    feed,
                    bars: bars.len(),
                    regular_bars: bars.iter().filter(|bar| is_regular_hours(bar.ts)).count(),
                });
            }
        }
        Ok(rows)
    })
    .await?;
    Ok(Json(rows))
}

fn chart_time(ts: DateTime<Utc>) -> i64 {
    new_york_time(ts).and_utc().timestamp()
}

fn check_range(start: NaiveDate, end: NaiveDate) -> Result<(), ApiError> {
    if start > end {
        return Err(ApiError::bad_request(anyhow!("start {start} is after end {end}")));
    }
    if (end - start).num_days() > MAX_RANGE_DAYS {
        return Err(ApiError::bad_request(anyhow!(
            "range is longer than {MAX_RANGE_DAYS} days"
        )));
    }
    Ok(())
}

async fn blocking<T, F>(work: F) -> Result<T, ApiError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T> + Send + 'static,
{
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|err| ApiError::internal(err.into()))?
        .map_err(ApiError::internal)
}

struct ApiError {
    status: StatusCode,
    error: anyhow::Error,
}

impl ApiError {
    fn bad_request(error: anyhow::Error) -> Self {
        Self { status: StatusCode::BAD_REQUEST, error }
    }

    fn internal(error: anyhow::Error) -> Self {
        Self { status: StatusCode::INTERNAL_SERVER_ERROR, error }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let message = format!("{:#}", self.error);
        if self.status.is_server_error() {
            error!(status = %self.status, "{message}");
        } else {
            warn!(status = %self.status, "{message}");
        }
        (self.status, message).into_response()
    }
}

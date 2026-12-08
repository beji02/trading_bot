use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::DateTime;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;
use tokio::time::{MissedTickBehavior, interval};
use tracing::{info, warn};

use trading_bot::aggregate::{is_regular_hours, new_york_time};
use trading_bot::md_client::{ClientConfig, Health, MdClient, MdRequests, MdUpdate, RequestError, StreamKind};
use trading_bot::msg::{BarKind, LiveBar, MdSnapshot, Price, Subscription, Symbol, SymbolState, TopOfBook, Trade, text};

/// Top of book and trades are merged per symbol and sent to browsers at most this often.
const TICK_EVERY: Duration = Duration::from_millis(100);
const MINUTE_NS: i64 = 60_000_000_000;

#[derive(Clone)]
pub struct Live {
    requests: MdRequests,
    hub: Arc<Hub>,
}

struct Hub {
    messages: broadcast::Sender<Arc<str>>,
    current: Mutex<Current>,
}

/// What a browser gets as soon as it connects.
struct Current {
    health: &'static str,
    snapshot: Option<Arc<str>>,
}

pub fn start(prefix: &str) -> anyhow::Result<Live> {
    let config = ClientConfig { prefix: prefix.to_string(), ..ClientConfig::new("viz") };
    let client = MdClient::start(config)?;
    let (messages, _) = broadcast::channel(1024);
    let hub = Arc::new(Hub { messages, current: Mutex::new(Current { health: "waiting", snapshot: None }) });
    let live = Live { requests: client.requests.clone(), hub: hub.clone() };
    tokio::spawn(run_hub(client, hub));
    Ok(live)
}

pub fn routes() -> Router<Live> {
    Router::new()
        .route("/api/live", get(socket))
        .route("/api/live/bars", get(today_bars))
        .route("/api/live/watchlist/{symbol}", post(add_symbol).delete(remove_symbol))
}

// ---------- JSON sent to the browser ----------

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum LiveMessage {
    Health { health: &'static str },
    Snapshot(SnapshotJson),
    Ticks { tops: Vec<TopJson>, trades: Vec<TradesJson> },
    Bar { symbol: String, bar: ChartBar },
    Gap { stream: &'static str },
}

#[derive(Serialize)]
struct SnapshotJson {
    feed: String,
    upstream: String,
    session: String,
    ts_ms: f64,
    rows: Vec<RowJson>,
}

#[derive(Serialize)]
struct RowJson {
    symbol: String,
    subscription: &'static str,
    trading_status: String,
    reason: String,
    bid: Option<f64>,
    ask: Option<f64>,
    bid_size: u64,
    ask_size: u64,
    top_ts_ms: f64,
    last: Option<f64>,
    last_size: u64,
    trade_ts_ms: f64,
    day_volume: u64,
    updated_ms: f64,
}

#[derive(Serialize)]
struct TopJson {
    symbol: String,
    ts_ms: f64,
    bid: f64,
    ask: f64,
    bid_size: u64,
    ask_size: u64,
}

/// The trades of one symbol in one minute since the last tick, for the browser's forming candle.
#[derive(Serialize)]
struct TradesJson {
    symbol: String,
    /// Start of the minute, in chart time (New York wall clock, seconds).
    time: i64,
    ts_ms: f64,
    first: f64,
    high: f64,
    low: f64,
    last: f64,
    size: u64,
    volume: u64,
}

#[derive(Serialize)]
pub struct ChartBar {
    time: i64,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    volume: u64,
    trade_count: u64,
    vwap: f64,
    extended: bool,
    kind: &'static str,
}

fn ms(ns: i64) -> f64 {
    ns as f64 / 1e6
}

fn chart_time(ts_ns: i64) -> i64 {
    new_york_time(DateTime::from_timestamp_nanos(ts_ns)).and_utc().timestamp()
}

fn price(value: Price) -> Option<f64> {
    (value != Price::ZERO).then(|| value.to_f64())
}

impl ChartBar {
    fn new(bar: &LiveBar) -> Self {
        Self {
            time: chart_time(bar.ts_ns),
            open: bar.open.to_f64(),
            high: bar.high.to_f64(),
            low: bar.low.to_f64(),
            close: bar.close.to_f64(),
            volume: bar.volume,
            trade_count: bar.trade_count,
            vwap: bar.vwap.to_f64(),
            extended: !is_regular_hours(DateTime::from_timestamp_nanos(bar.ts_ns)),
            kind: match bar.kind.get() {
                Ok(BarKind::Minute) => "minute",
                Ok(BarKind::Updated) => "updated",
                Ok(BarKind::Backfill) => "backfill",
                Err(_) => "unknown",
            },
        }
    }
}

fn debug_name<T: std::fmt::Debug, E>(value: Result<T, E>) -> String {
    value.map_or_else(|_| "unknown".to_string(), |v| format!("{v:?}").to_lowercase())
}

impl SnapshotJson {
    fn new(snapshot: &MdSnapshot) -> Self {
        Self {
            feed: snapshot.feed.get().map_or_else(|_| "unknown".to_string(), |f| f.to_string()),
            upstream: debug_name(snapshot.upstream.get()),
            session: debug_name(snapshot.session.get()),
            ts_ms: ms(snapshot.ts_ns),
            rows: snapshot.symbols().iter().map(RowJson::new).collect(),
        }
    }
}

impl RowJson {
    fn new(state: &SymbolState) -> Self {
        let top = &state.top_of_book;
        let trade = &state.last_trade;
        Self {
            symbol: state.symbol.to_string(),
            subscription: match state.subscription.get() {
                Ok(Subscription::Pending) => "pending",
                Ok(Subscription::Active) => "active",
                Ok(Subscription::Rejected) => "rejected",
                Err(_) => "unknown",
            },
            trading_status: text(&state.trading_status).to_string(),
            reason: text(&state.reason).to_string(),
            bid: price(top.bid),
            ask: price(top.ask),
            bid_size: top.bid_size,
            ask_size: top.ask_size,
            top_ts_ms: ms(top.ts_ns),
            last: price(trade.price),
            last_size: trade.size,
            trade_ts_ms: ms(trade.ts_ns),
            day_volume: state.day_volume,
            updated_ms: ms(state.last_update_ns),
        }
    }
}

impl TopJson {
    fn new(top: &TopOfBook) -> Self {
        Self {
            symbol: top.symbol.to_string(),
            ts_ms: ms(top.ts_ns),
            bid: top.bid.to_f64(),
            ask: top.ask.to_f64(),
            bid_size: top.bid_size,
            ask_size: top.ask_size,
        }
    }
}

struct TradesInMinute {
    first: Price,
    high: Price,
    low: Price,
    last: Trade,
    volume: u64,
}

impl TradesInMinute {
    fn new(trade: &Trade) -> Self {
        Self { first: trade.price, high: trade.price, low: trade.price, last: *trade, volume: trade.size }
    }

    fn add(&mut self, trade: &Trade) {
        self.high = self.high.max(trade.price);
        self.low = self.low.min(trade.price);
        self.last = *trade;
        self.volume += trade.size;
    }

    fn to_json(&self, minute_ns: i64) -> TradesJson {
        TradesJson {
            symbol: self.last.symbol.to_string(),
            time: chart_time(minute_ns),
            ts_ms: ms(self.last.ts_ns),
            first: self.first.to_f64(),
            high: self.high.to_f64(),
            low: self.low.to_f64(),
            last: self.last.price.to_f64(),
            size: self.last.size,
            volume: self.volume,
        }
    }
}

// ---------- the hub: one md client, many browsers ----------

impl Hub {
    fn send(&self, message: &LiveMessage) -> Arc<str> {
        let json: Arc<str> = serde_json::to_string(message).expect("live messages serialize").into();
        let _ = self.messages.send(json.clone());
        json
    }

    fn current(&self) -> std::sync::MutexGuard<'_, Current> {
        self.current.lock().expect("live state lock")
    }
}

async fn run_hub(mut client: MdClient, hub: Arc<Hub>) {
    let mut tops: HashMap<Symbol, TopOfBook> = HashMap::new();
    let mut trades: HashMap<(Symbol, i64), TradesInMinute> = HashMap::new();
    let mut ticks = interval(TICK_EVERY);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            update = client.updates.recv() => {
                let Some(update) = update else {
                    warn!("md client stopped; the Live tab gets no more data");
                    return;
                };
                match update {
                    MdUpdate::Health(health) => {
                        let health = match health {
                            Health::Live => "live",
                            Health::Paused => "paused",
                        };
                        info!(health, "md gateway");
                        hub.current().health = health;
                        hub.send(&LiveMessage::Health { health });
                    }
                    MdUpdate::Snapshot(snapshot) => {
                        let json = hub.send(&LiveMessage::Snapshot(SnapshotJson::new(&snapshot)));
                        hub.current().snapshot = Some(json);
                    }
                    MdUpdate::TopOfBook(top) => {
                        tops.insert(top.symbol, top);
                    }
                    MdUpdate::Trade(trade) => {
                        let minute = trade.ts_ns - trade.ts_ns.rem_euclid(MINUTE_NS);
                        trades
                            .entry((trade.symbol, minute))
                            .and_modify(|seen| seen.add(&trade))
                            .or_insert_with(|| TradesInMinute::new(&trade));
                    }
                    MdUpdate::Bar(bar) => {
                        hub.send(&LiveMessage::Bar { symbol: bar.symbol.to_string(), bar: ChartBar::new(&bar) });
                    }
                    MdUpdate::Gap { stream, .. } => {
                        let stream = match stream {
                            StreamKind::TopOfBook => "top_of_book",
                            StreamKind::Trades => "trades",
                            StreamKind::Bars => "bars",
                        };
                        hub.send(&LiveMessage::Gap { stream });
                    }
                }
            }
            _ = ticks.tick() => {
                if tops.is_empty() && trades.is_empty() {
                    continue;
                }
                let mut minutes: Vec<_> = trades.drain().collect();
                minutes.sort_by_key(|((_, minute), _)| *minute);
                let message = LiveMessage::Ticks {
                    tops: tops.drain().map(|(_, top)| TopJson::new(&top)).collect(),
                    trades: minutes.iter().map(|((_, minute), seen)| seen.to_json(*minute)).collect(),
                };
                hub.send(&message);
            }
        }
    }
}

// ---------- HTTP handlers ----------

async fn socket(ws: WebSocketUpgrade, State(live): State<Live>) -> Response {
    ws.on_upgrade(move |socket| serve_socket(socket, live.hub))
}

async fn serve_socket(mut socket: WebSocket, hub: Arc<Hub>) {
    let mut messages = hub.messages.subscribe();
    let (health, snapshot) = {
        let current = hub.current();
        (current.health, current.snapshot.clone())
    };
    let hello = serde_json::to_string(&LiveMessage::Health { health }).expect("serializes");
    if socket.send(Message::text(hello)).await.is_err() {
        return;
    }
    if let Some(snapshot) = snapshot
        && socket.send(Message::text(&*snapshot)).await.is_err()
    {
        return;
    }
    loop {
        tokio::select! {
            message = messages.recv() => {
                let text: Arc<str> = match message {
                    Ok(text) => text,
                    Err(broadcast::error::RecvError::Lagged(missed)) => {
                        warn!(missed, "a browser is too slow; it will reload today's bars");
                        serde_json::to_string(&LiveMessage::Gap { stream: "bars" }).expect("serializes").into()
                    }
                    Err(broadcast::error::RecvError::Closed) => return,
                };
                if socket.send(Message::text(&*text)).await.is_err() {
                    return;
                }
            }
            incoming = socket.recv() => match incoming {
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => return,
                Some(Ok(_)) => {}
            },
        }
    }
}

#[derive(Deserialize)]
struct BarsQuery {
    symbol: String,
}

#[derive(Serialize)]
struct Answer {
    message: String,
}

fn parse_symbol(name: &str) -> Result<Symbol, Response> {
    Symbol::new(&name.trim().to_ascii_uppercase()).map_err(|err| (StatusCode::BAD_REQUEST, err.to_string()).into_response())
}

fn request_failed(err: RequestError) -> Response {
    let status = match err {
        RequestError::Rejected(_) => StatusCode::BAD_REQUEST,
        RequestError::GatewayNotRunning | RequestError::Timeout | RequestError::Closed => StatusCode::SERVICE_UNAVAILABLE,
    };
    (status, err.to_string()).into_response()
}

async fn today_bars(State(live): State<Live>, Query(query): Query<BarsQuery>) -> Response {
    let symbol = match parse_symbol(&query.symbol) {
        Ok(symbol) => symbol,
        Err(response) => return response,
    };
    match live.requests.today_bars(symbol).await {
        Ok(bars) => Json(bars.iter().map(ChartBar::new).collect::<Vec<_>>()).into_response(),
        Err(err) => request_failed(err),
    }
}

async fn add_symbol(State(live): State<Live>, Path(name): Path<String>) -> Response {
    let symbol = match parse_symbol(&name) {
        Ok(symbol) => symbol,
        Err(response) => return response,
    };
    match live.requests.add_symbol(symbol).await {
        Ok(message) => Json(Answer { message }).into_response(),
        Err(err) => request_failed(err),
    }
}

async fn remove_symbol(State(live): State<Live>, Path(name): Path<String>) -> Response {
    let symbol = match parse_symbol(&name) {
        Ok(symbol) => symbol,
        Err(response) => return response,
    };
    match live.requests.remove_symbol(symbol).await {
        Ok(message) => Json(Answer { message }).into_response(),
        Err(err) => request_failed(err),
    }
}

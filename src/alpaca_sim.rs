use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, NaiveDate, NaiveTime, TimeDelta, TimeZone, Utc};
use chrono_tz::America::New_York;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior, interval, sleep_until};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{WebSocketStream, accept_async};
use tracing::{debug, info, warn};

use crate::alpaca_wire::{Channels, ClientMsg, ServerMsg, WireBar, WireStatus, WireTopOfBook, WireTrade, ts_ns};
use crate::msg::{BarKind, LiveBar, Price, Symbol, TopOfBook, Trade};

const MAX_HISTORY_BARS: usize = 5_000;

#[derive(Debug, Clone)]
pub struct SimConfig {
    /// `None` accepts any non-empty key and secret.
    pub credentials: Option<(String, String)>,
    pub max_connections: usize,
    pub max_symbols: usize,
    pub auth_timeout: Duration,
    /// One frame (a JSON array of messages) is sent per tick.
    pub tick: Duration,
    pub top_of_book_per_sec: f64,
    pub trades_per_sec: f64,
    pub bar_interval: Duration,
    /// Closed bars made up for a symbol the first time it is asked for, so charts aren't empty.
    pub history_bars: usize,
    pub seed: u64,
}

impl Default for SimConfig {
    fn default() -> Self {
        Self {
            credentials: None,
            max_connections: 1,
            max_symbols: 30,
            auth_timeout: Duration::from_secs(10),
            tick: Duration::from_millis(100),
            top_of_book_per_sec: 2.0,
            trades_per_sec: 1.0,
            bar_interval: Duration::from_secs(60),
            history_bars: 0,
            seed: 1,
        }
    }
}

#[derive(Debug, Clone)]
enum Control {
    DropAll,
    FreezeAll,
    Status { symbol: String, code: String, reason: String },
    Shutdown,
}

#[derive(Default)]
struct SimState {
    reject_auth: bool,
    paused: bool,
    accepted: usize,
    authenticated: usize,
    next_id: u64,
    subscriptions: HashMap<u64, BTreeSet<String>>,
}

struct Shared {
    config: SimConfig,
    state: Mutex<SimState>,
    control: broadcast::Sender<Control>,
    /// One market for all connections, so prices continue across reconnects.
    market: Mutex<Market>,
    frames: broadcast::Sender<Arc<Vec<ServerMsg>>>,
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, SimState> {
        self.state.lock().expect("sim state lock")
    }

    fn market(&self) -> MutexGuard<'_, Market> {
        self.market.lock().expect("sim market lock")
    }
}

/// A handle to change the simulator's behaviour while it runs. Cheap to clone.
#[derive(Clone)]
pub struct SimControl {
    shared: Arc<Shared>,
}

impl SimControl {
    fn state(&self) -> MutexGuard<'_, SimState> {
        self.shared.state()
    }

    /// Closes every connection abruptly, without a WebSocket close frame.
    pub fn drop_connections(&self) {
        let _ = self.shared.control.send(Control::DropAll);
    }

    /// Current connections stop reading and writing but stay open (a hung server).
    pub fn freeze_connections(&self) {
        let _ = self.shared.control.send(Control::FreezeAll);
    }

    pub fn set_reject_auth(&self, reject: bool) {
        self.state().reject_auth = reject;
    }

    /// Stops or resumes market data. Control messages still flow.
    pub fn set_paused(&self, paused: bool) {
        self.state().paused = paused;
    }

    /// Sends a trading status message (for example code "H", reason "T12" for a halt).
    pub fn send_status(&self, symbol: &str, code: &str, reason: &str) {
        let status = Control::Status { symbol: symbol.into(), code: code.into(), reason: reason.into() };
        let _ = self.shared.control.send(status);
    }

    pub fn accepted_connections(&self) -> usize {
        self.state().accepted
    }

    pub fn authenticated_connections(&self) -> usize {
        self.state().authenticated
    }

    pub fn subscribed_symbols(&self) -> BTreeSet<String> {
        self.state().subscriptions.values().flatten().cloned().collect()
    }
}

pub struct AlpacaSim {
    addr: SocketAddr,
    rest_addr: SocketAddr,
    control: SimControl,
    tasks: Vec<JoinHandle<()>>,
}

impl AlpacaSim {
    /// The WebSocket stream listens on `bind`; the REST API (bars, clock, calendar) on `rest_bind`.
    pub async fn start(config: SimConfig, bind: SocketAddr, rest_bind: SocketAddr) -> std::io::Result<Self> {
        let listener = TcpListener::bind(bind).await?;
        let addr = listener.local_addr()?;
        let rest_listener = TcpListener::bind(rest_bind).await?;
        let rest_addr = rest_listener.local_addr()?;
        let (control_tx, _) = broadcast::channel(64);
        let (frames, _) = broadcast::channel(256);
        let market = Market::new(config.seed, config.bar_interval, config.history_bars);
        let shared = Arc::new(Shared {
            config,
            state: Mutex::new(SimState::default()),
            control: control_tx,
            market: Mutex::new(market),
            frames,
        });
        let tasks = vec![
            tokio::spawn(accept_loop(listener, shared.clone())),
            tokio::spawn(market_loop(shared.clone())),
            tokio::spawn(rest_server(rest_listener, shared.clone())),
        ];
        info!(%addr, %rest_addr, "Alpaca simulator listening");
        Ok(Self { addr, rest_addr, control: SimControl { shared }, tasks })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn url(&self, feed: &str) -> String {
        format!("ws://{}/v2/{feed}", self.addr)
    }

    /// Base URL of the REST API; use it for both the data and the trading API.
    pub fn rest_url(&self) -> String {
        format!("http://{}", self.rest_addr)
    }

    pub fn control(&self) -> SimControl {
        self.control.clone()
    }
}

impl Drop for AlpacaSim {
    fn drop(&mut self) {
        let _ = self.control.shared.control.send(Control::Shutdown);
        for task in &self.tasks {
            task.abort();
        }
    }
}

async fn market_loop(shared: Arc<Shared>) {
    let config = &shared.config;
    let tick_secs = config.tick.as_secs_f64();
    let mut ticks = interval(config.tick);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        ticks.tick().await;
        if shared.state().paused {
            continue;
        }
        let frame = shared.market().step(config.top_of_book_per_sec * tick_secs, config.trades_per_sec * tick_secs);
        if !frame.is_empty() {
            let _ = shared.frames.send(Arc::new(frame));
        }
    }
}

async fn accept_loop(listener: TcpListener, shared: Arc<Shared>) {
    loop {
        let Ok((stream, peer)) = listener.accept().await else { continue };
        let id = {
            let mut state = shared.state();
            state.accepted += 1;
            state.next_id += 1;
            state.next_id
        };
        debug!(%peer, id, "connection accepted");
        tokio::spawn(Connection::serve(stream, shared.clone(), id));
    }
}

#[derive(Default, Clone)]
struct Subscriptions {
    trades: BTreeSet<String>,
    top_of_book: BTreeSet<String>,
    bars: BTreeSet<String>,
    updated_bars: BTreeSet<String>,
    statuses: BTreeSet<String>,
}

impl Subscriptions {
    fn all(&self) -> BTreeSet<String> {
        let sets = [&self.trades, &self.top_of_book, &self.bars, &self.updated_bars, &self.statuses];
        sets.into_iter().flatten().cloned().collect()
    }

    fn data(&self) -> BTreeSet<String> {
        self.trades.iter().chain(&self.top_of_book).chain(&self.bars).cloned().collect()
    }

    fn change(&mut self, channels: &Channels, add: bool) {
        let pairs = [
            (&mut self.trades, &channels.trades),
            (&mut self.top_of_book, &channels.quotes),
            (&mut self.bars, &channels.bars),
            (&mut self.updated_bars, &channels.updated_bars),
            (&mut self.statuses, &channels.statuses),
        ];
        for (set, names) in pairs {
            for name in names {
                if add {
                    set.insert(name.clone());
                } else {
                    set.remove(name);
                }
            }
        }
    }

    fn wants(&self, message: &ServerMsg) -> bool {
        match message {
            ServerMsg::TopOfBook(top) => self.top_of_book.contains(&top.symbol),
            ServerMsg::Trade(trade) => self.trades.contains(&trade.symbol),
            ServerMsg::Bar(bar) => self.bars.contains(&bar.symbol),
            _ => false,
        }
    }

    fn confirmation(&self) -> ServerMsg {
        let list = |set: &BTreeSet<String>| set.iter().cloned().collect::<Vec<_>>();
        ServerMsg::Subscription(Channels {
            trades: list(&self.trades),
            quotes: list(&self.top_of_book),
            bars: list(&self.bars),
            updated_bars: list(&self.updated_bars),
            statuses: list(&self.statuses),
            corrections: list(&self.trades),
            cancel_errors: list(&self.trades),
            ..Default::default()
        })
    }
}

struct Connection {
    ws: WebSocketStream<TcpStream>,
    shared: Arc<Shared>,
    id: u64,
    authenticated: bool,
    subscriptions: Subscriptions,
}

enum Next {
    Continue,
    Close,
}

impl Connection {
    async fn serve(stream: TcpStream, shared: Arc<Shared>, id: u64) {
        let Ok(ws) = accept_async(stream).await else { return };
        let mut connection = Connection { ws, shared, id, authenticated: false, subscriptions: Subscriptions::default() };
        connection.run().await;
        connection.forget();
    }

    fn state(&self) -> MutexGuard<'_, SimState> {
        self.shared.state()
    }

    fn forget(&self) {
        let mut state = self.state();
        state.subscriptions.remove(&self.id);
        if self.authenticated {
            state.authenticated -= 1;
        }
    }

    async fn send(&mut self, messages: &[ServerMsg]) -> bool {
        let text = serde_json::to_string(messages).expect("server messages always serialize");
        self.ws.send(Message::text(text)).await.is_ok()
    }

    async fn error(&mut self, code: u16, msg: &str) -> bool {
        self.send(&[ServerMsg::Error { code, msg: msg.into() }]).await
    }

    async fn run(&mut self) {
        let mut controls = self.shared.control.subscribe();
        let mut frames = self.shared.frames.subscribe();
        if !self.send(&[ServerMsg::Success { msg: "connected".into() }]).await {
            return;
        }
        let auth_deadline = Instant::now() + self.shared.config.auth_timeout;
        loop {
            let next = tokio::select! {
                frame = self.ws.next() => match frame {
                    Some(Ok(Message::Text(text))) => self.on_client_message(text.as_str()).await,
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => Next::Close,
                    Some(Ok(_)) => Next::Continue,
                },
                _ = sleep_until(auth_deadline), if !self.authenticated => {
                    self.error(404, "auth timeout").await;
                    Next::Close
                }
                frame = frames.recv() => match frame {
                    Ok(frame) if self.authenticated => self.on_market_frame(&frame).await,
                    Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => Next::Continue,
                    Err(broadcast::error::RecvError::Closed) => Next::Close,
                },
                control = controls.recv() => match control {
                    Ok(Control::DropAll) | Ok(Control::Shutdown) | Err(broadcast::error::RecvError::Closed) => return,
                    Ok(Control::FreezeAll) => {
                        freeze(&mut controls).await;
                        return;
                    }
                    Ok(Control::Status { symbol, code, reason }) => self.on_status(symbol, code, reason).await,
                    Err(broadcast::error::RecvError::Lagged(_)) => Next::Continue,
                },
            };
            if let Next::Close = next {
                let _ = self.ws.close(None).await;
                return;
            }
        }
    }

    async fn on_client_message(&mut self, text: &str) -> Next {
        let Ok(message) = serde_json::from_str::<ClientMsg>(text) else {
            return if self.error(400, "invalid syntax").await { Next::Continue } else { Next::Close };
        };
        match message {
            ClientMsg::Auth { key, secret } => self.on_auth(key, secret).await,
            ClientMsg::Subscribe(_) | ClientMsg::Unsubscribe(_) if !self.authenticated => {
                self.error(401, "not authenticated").await;
                Next::Continue
            }
            ClientMsg::Subscribe(channels) => self.on_subscription(&channels, true).await,
            ClientMsg::Unsubscribe(channels) => self.on_subscription(&channels, false).await,
        }
    }

    async fn on_auth(&mut self, key: String, secret: String) -> Next {
        if self.authenticated {
            self.error(403, "already authenticated").await;
            return Next::Continue;
        }
        let config = &self.shared.config;
        let keys_ok = match &config.credentials {
            Some((expected_key, expected_secret)) => key == *expected_key && secret == *expected_secret,
            None => !key.is_empty() && !secret.is_empty(),
        };
        let (reject, full) = {
            let state = self.state();
            (state.reject_auth || !keys_ok, state.authenticated >= config.max_connections)
        };
        if reject {
            self.error(402, "auth failed").await;
            return Next::Close;
        }
        if full {
            self.error(406, "connection limit exceeded").await;
            return Next::Close;
        }
        self.state().authenticated += 1;
        self.authenticated = true;
        if self.send(&[ServerMsg::Success { msg: "authenticated".into() }]).await { Next::Continue } else { Next::Close }
    }

    async fn on_subscription(&mut self, channels: &Channels, add: bool) -> Next {
        let before = self.subscriptions.clone();
        self.subscriptions.change(channels, add);
        let after = self.subscriptions.all();
        if after.len() > self.shared.config.max_symbols {
            self.subscriptions = before;
            self.error(405, "symbol limit exceeded").await;
            return Next::Continue;
        }
        self.state().subscriptions.insert(self.id, after);
        self.shared.market().watch_all(&self.subscriptions.data());
        let confirmation = self.subscriptions.confirmation();
        if self.send(&[confirmation]).await { Next::Continue } else { Next::Close }
    }

    async fn on_market_frame(&mut self, frame: &[ServerMsg]) -> Next {
        let wanted: Vec<ServerMsg> = frame.iter().filter(|m| self.subscriptions.wants(m)).cloned().collect();
        if wanted.is_empty() || self.send(&wanted).await { Next::Continue } else { Next::Close }
    }

    async fn on_status(&mut self, symbol: String, code: String, reason: String) -> Next {
        if !self.authenticated || !self.subscriptions.statuses.contains(&symbol) {
            return Next::Continue;
        }
        let status = ServerMsg::Status(WireStatus {
            symbol,
            status_code: code,
            status_message: String::new(),
            reason_code: reason,
            reason_message: String::new(),
            ts: Utc::now(),
            tape: "C".into(),
        });
        if self.send(&[status]).await { Next::Continue } else { Next::Close }
    }
}

async fn freeze(control: &mut broadcast::Receiver<Control>) {
    warn!("connection frozen");
    loop {
        match control.recv().await {
            Ok(Control::Shutdown) | Ok(Control::DropAll) | Err(broadcast::error::RecvError::Closed) => return,
            _ => {}
        }
    }
}

// ---------- the fake market ----------

/// A small deterministic random generator (SplitMix64), so a seed gives the same market every time.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }

    fn range(&mut self, low: i64, high: i64) -> i64 {
        low + (self.next() % (high - low + 1) as u64) as i64
    }

    fn happens(&mut self, probability: f64) -> bool {
        self.unit() < probability
    }
}

struct Book {
    mid_cents: i64,
    spread_cents: i64,
    bar: Option<LiveBar>,
    value_traded_nanos: i128,
    history: Vec<LiveBar>,
}

struct Market {
    rng: Rng,
    books: BTreeMap<String, Book>,
    bar_interval_ns: i64,
    bar_start_ns: i64,
    next_trade_id: u64,
    history_bars: usize,
}

impl Market {
    fn new(seed: u64, bar_interval: Duration, history_bars: usize) -> Self {
        let bar_interval_ns = bar_interval.as_nanos().max(1) as i64;
        let now = ts_ns(Utc::now());
        Self {
            rng: Rng(seed),
            books: BTreeMap::new(),
            bar_interval_ns,
            bar_start_ns: now - now % bar_interval_ns,
            next_trade_id: 1,
            history_bars,
        }
    }

    fn watch_all(&mut self, names: &BTreeSet<String>) {
        for name in names {
            self.book(name);
        }
    }

    /// The book of `name`; the first call adds the symbol to the market, with made-up history.
    fn book(&mut self, name: &str) -> &mut Book {
        if !self.books.contains_key(name) {
            let start = 2_000 + (name.bytes().map(u64::from).sum::<u64>() * 7_919 % 48_000) as i64;
            let mut book = Book { mid_cents: start, spread_cents: 2, bar: None, value_traded_nanos: 0, history: Vec::new() };
            if let Ok(symbol) = Symbol::new(name) {
                self.make_history(&mut book, symbol);
            }
            self.books.insert(name.to_string(), book);
        }
        self.books.get_mut(name).expect("just inserted")
    }

    fn make_history(&mut self, book: &mut Book, symbol: Symbol) {
        for back in (1..=self.history_bars as i64).rev() {
            let open = book.mid_cents;
            let (mut high, mut low, mut close) = (open, open, open);
            for _ in 0..self.rng.range(3, 12) {
                close = (close + self.rng.range(-2, 2)).max(100);
                high = high.max(close);
                low = low.min(close);
            }
            book.mid_cents = close;
            book.history.push(LiveBar {
                ts_ns: self.bar_start_ns - back * self.bar_interval_ns,
                open: Price::from_cents(open),
                high: Price::from_cents(high),
                low: Price::from_cents(low),
                close: Price::from_cents(close),
                volume: self.rng.range(100, 5_000) as u64,
                trade_count: self.rng.range(5, 60) as u64,
                vwap: Price::from_nanos(Price::from_cents(high + low + close).nanos() / 3),
                symbol,
                kind: BarKind::Minute.into(),
                ..Default::default()
            });
        }
    }

    fn bars(&mut self, name: &str, start_ns: i64, end_ns: i64) -> Vec<LiveBar> {
        let book = self.book(name);
        book.history.iter().filter(|bar| bar.ts_ns >= start_ns && bar.ts_ns <= end_ns).copied().collect()
    }

    fn step(&mut self, p_top: f64, p_trade: f64) -> Vec<ServerMsg> {
        let now = ts_ns(Utc::now());
        let mut frame = Vec::new();
        if now >= self.bar_start_ns + self.bar_interval_ns {
            self.close_bars(&mut frame);
            self.bar_start_ns = now - now % self.bar_interval_ns;
        }
        let names: Vec<String> = self.books.keys().cloned().collect();
        for name in names {
            let Ok(symbol) = Symbol::new(&name) else { continue };
            if self.rng.happens(p_top) {
                let step = self.rng.range(-1, 1);
                let spread = self.rng.range(1, 3);
                let book = self.book(&name);
                book.mid_cents = (book.mid_cents + step).max(100);
                book.spread_cents = spread;
                let top = self.top_of_book(&name, symbol, now);
                frame.push(ServerMsg::TopOfBook(WireTopOfBook::from(&top)));
            }
            if self.rng.happens(p_trade) {
                let trade = self.trade(&name, symbol, now);
                frame.push(ServerMsg::Trade(WireTrade::from(&trade)));
            }
        }
        frame
    }

    fn top_of_book(&mut self, name: &str, symbol: Symbol, now: i64) -> TopOfBook {
        let bid_size = self.rng.range(1, 9) as u64;
        let ask_size = self.rng.range(1, 9) as u64;
        let book = self.book(name);
        let bid = book.mid_cents - book.spread_cents / 2;
        TopOfBook {
            ts_ns: now,
            bid: Price::from_cents(bid),
            ask: Price::from_cents(bid + book.spread_cents),
            bid_size,
            ask_size,
            symbol,
            bid_exchange: b'V',
            ask_exchange: b'V',
            ..Default::default()
        }
    }

    fn trade(&mut self, name: &str, symbol: Symbol, now: i64) -> Trade {
        let side = self.rng.range(0, 1);
        let size = self.rng.range(1, 300) as u64;
        let trade_id = self.next_trade_id;
        self.next_trade_id += 1;
        let bar_start = self.bar_start_ns;
        let book = self.book(name);
        let bid = book.mid_cents - book.spread_cents / 2;
        let price = Price::from_cents(if side == 0 { bid } else { bid + book.spread_cents });
        let bar = book.bar.get_or_insert(LiveBar {
            ts_ns: bar_start,
            open: price,
            high: price,
            low: price,
            close: price,
            symbol,
            kind: BarKind::Minute.into(),
            ..Default::default()
        });
        bar.high = bar.high.max(price);
        bar.low = bar.low.min(price);
        bar.close = price;
        bar.volume += size;
        bar.trade_count += 1;
        book.value_traded_nanos += price.nanos() as i128 * size as i128;
        Trade { ts_ns: now, trade_id, price, size, symbol, exchange: b'V', tape: b'C', ..Default::default() }
    }

    fn close_bars(&mut self, frame: &mut Vec<ServerMsg>) {
        for book in self.books.values_mut() {
            let Some(mut bar) = book.bar.take() else { continue };
            let value = std::mem::take(&mut book.value_traded_nanos);
            bar.vwap = Price::from_nanos((value / bar.volume.max(1) as i128) as i64);
            book.history.push(bar);
            if book.history.len() > MAX_HISTORY_BARS {
                book.history.remove(0);
            }
            frame.push(ServerMsg::Bar(WireBar::from(&bar)));
        }
    }
}

// ---------- REST: bars, clock and calendar ----------

async fn rest_server(listener: TcpListener, shared: Arc<Shared>) {
    let app = Router::new()
        .route("/v2/stocks/bars", get(rest_bars))
        .route("/v2/clock", get(rest_clock))
        .route("/v2/calendar", get(rest_calendar))
        .with_state(shared);
    if let Err(err) = axum::serve(listener, app).await {
        warn!(%err, "simulator REST server stopped");
    }
}

fn authorized(shared: &Shared, headers: &HeaderMap) -> bool {
    let header = |name: &str| headers.get(name).and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
    let (key, secret) = (header("APCA-API-KEY-ID"), header("APCA-API-SECRET-KEY"));
    let keys_ok = match &shared.config.credentials {
        Some((expected_key, expected_secret)) => key == *expected_key && secret == *expected_secret,
        None => !key.is_empty() && !secret.is_empty(),
    };
    keys_ok && !shared.state().reject_auth
}

fn forbidden() -> Response {
    (StatusCode::FORBIDDEN, Json(serde_json::json!({ "message": "forbidden" }))).into_response()
}

#[derive(Deserialize)]
struct BarsQuery {
    symbols: String,
    start: Option<DateTime<Utc>>,
    end: Option<DateTime<Utc>>,
}

async fn rest_bars(State(shared): State<Arc<Shared>>, headers: HeaderMap, Query(query): Query<BarsQuery>) -> Response {
    if !authorized(&shared, &headers) {
        return forbidden();
    }
    let start = query.start.map_or(i64::MIN, ts_ns);
    let end = query.end.map_or(i64::MAX, ts_ns);
    let mut market = shared.market();
    let bars: BTreeMap<&str, Vec<WireBar>> = query
        .symbols
        .split(',')
        .filter(|name| Symbol::new(name).is_ok())
        .map(|name| (name, market.bars(name, start, end).iter().map(WireBar::from).collect()))
        .collect();
    Json(serde_json::json!({ "bars": bars, "next_page_token": null })).into_response()
}

/// The simulator's market never closes: every day runs 00:00–23:59 New York time.
fn new_york(date: NaiveDate, hour: u32, minute: u32) -> DateTime<Utc> {
    let local = date.and_time(NaiveTime::from_hms_opt(hour, minute, 0).expect("valid time"));
    New_York.from_local_datetime(&local).earliest().expect("midnight exists in New York").with_timezone(&Utc)
}

async fn rest_clock(State(shared): State<Arc<Shared>>, headers: HeaderMap) -> Response {
    if !authorized(&shared, &headers) {
        return forbidden();
    }
    let now = Utc::now();
    let today = now.with_timezone(&New_York).date_naive();
    Json(serde_json::json!({
        "timestamp": now,
        "is_open": true,
        "next_open": new_york(today + TimeDelta::days(1), 0, 0),
        "next_close": new_york(today, 23, 59),
    }))
    .into_response()
}

#[derive(Deserialize)]
struct CalendarQuery {
    start: NaiveDate,
    end: NaiveDate,
}

#[derive(Serialize)]
struct SimCalendarDay {
    date: NaiveDate,
    open: &'static str,
    close: &'static str,
    session_open: &'static str,
    session_close: &'static str,
    settlement_date: NaiveDate,
}

async fn rest_calendar(State(shared): State<Arc<Shared>>, headers: HeaderMap, Query(query): Query<CalendarQuery>) -> Response {
    if !authorized(&shared, &headers) {
        return forbidden();
    }
    let days: Vec<SimCalendarDay> = query
        .start
        .iter_days()
        .take_while(|date| *date <= query.end)
        .take(400)
        .map(|date| SimCalendarDay {
            date,
            open: "00:00",
            close: "23:59",
            session_open: "0000",
            session_close: "2359",
            settlement_date: date + TimeDelta::days(1),
        })
        .collect();
    Json(days).into_response()
}

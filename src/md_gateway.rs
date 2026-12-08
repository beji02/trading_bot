use std::collections::{BTreeMap, HashMap, VecDeque};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::mpsc as std_mpsc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use chrono::{DateTime, NaiveDate, NaiveTime, TimeDelta, TimeZone, Utc};
use chrono_tz::America::New_York;
use iceoryx2::active_request::ActiveRequest;
use iceoryx2::port::update_connections::UpdateConnections;
use iceoryx2::prelude::*;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, MissedTickBehavior, interval, sleep, sleep_until};
use tracing::{debug, error, info, warn};

use crate::alpaca::{self, Feed};
use crate::alpaca_stream::{self, StreamCommand, StreamConfig, StreamEvent};
use crate::alpaca_wire::{MarketEvent, ts_ns};
use crate::clock::{self, now_ns};
use crate::md_services::{Ipc, MAX_RESPONSES, MdServices, WakeReceiver, WakeSender, create_node, ice, wake_pair};
use crate::msg::{
    BarKind, LiveBar, LiveFeed, MAX_SYMBOLS, MdRequest, MdResponse, MdSnapshot, Price, RequestKind, Session,
    Subscription, Symbol, SymbolState, TopOfBook, Trade, Upstream,
};
use crate::session::Schedule;
use crate::storage::trading_date;

const MINUTE_NS: i64 = 60_000_000_000;
const CALENDAR_REFRESH: Duration = Duration::from_secs(6 * 3600);
const CALENDAR_RETRY: Duration = Duration::from_secs(60);
const DEAD_NODE_CLEANUP: Duration = Duration::from_secs(10);

pub struct GatewayConfig {
    pub feed: LiveFeed,
    pub stream: StreamConfig,
    /// Alpaca's market data REST API, for today's bars. `None` skips backfill (the `test` feed has no history).
    pub bars_api: Option<Arc<alpaca::Client>>,
    /// Alpaca's trading REST API, for the calendar. `None` leaves the session at `Closed`.
    pub calendar_api: Option<Arc<alpaca::Client>>,
    pub prefix: String,
    /// Where the watchlist is saved. `None` keeps it in memory only.
    pub watchlist_path: Option<PathBuf>,
    /// Used when there is no saved watchlist yet.
    pub default_symbols: Vec<Symbol>,
    pub snapshot_every: Duration,
    /// Every backfill runs again after this long: right after a reconnect Alpaca's REST API may not
    /// have the newest minute bar yet.
    pub backfill_repeat: Duration,
    /// Calibrates the clock used for every timestamp against this NTP server. `None` uses the system clock.
    pub ntp_server: Option<String>,
}

pub const BACKFILL_REPEAT: Duration = Duration::from_secs(70);

/// What the core hands to the iceoryx2 thread.
#[derive(Debug)]
enum Outbound {
    TopOfBook(TopOfBook),
    Trade(Trade),
    Bar(LiveBar),
    Snapshot(Box<MdSnapshot>),
    Reply { id: u64, responses: Vec<MdResponse> },
}

struct IncomingRequest {
    id: u64,
    request: MdRequest,
}

struct Backfilled {
    symbol: Symbol,
    bars: Result<Vec<LiveBar>>,
}

/// Runs the gateway until `shutdown` completes. Fails at startup if another gateway already owns the services.
pub async fn run(config: GatewayConfig, shutdown: impl Future<Output = ()>) -> Result<()> {
    if let Some(server) = config.ntp_server.clone() {
        clock::keep_calibrated(server).await;
    }
    let (outbound_tx, outbound_rx) = std_mpsc::channel::<Vec<Outbound>>();
    let (wake, wake_rx) = wake_pair()?;
    let (request_tx, mut requests) = mpsc::unbounded_channel();
    let (ready_tx, ready_rx) = oneshot::channel();
    let prefix = config.prefix.clone();
    let ipc = std::thread::Builder::new()
        .name("md-ipc".into())
        .spawn(move || ipc_thread(&prefix, outbound_rx, wake_rx, request_tx, ready_tx))
        .context("starting the iceoryx2 thread")?;
    ready_rx.await.context("the iceoryx2 thread stopped during startup")??;

    let (command_tx, command_rx) = mpsc::channel(64);
    let (event_tx, mut events) = mpsc::channel(4096);
    let stream = tokio::spawn(alpaca_stream::run(config.stream.clone(), command_rx, event_tx));
    let (backfill_tx, mut backfills) = mpsc::unbounded_channel();
    let (calendar_tx, mut calendars) = mpsc::channel(4);
    if let Some(api) = config.calendar_api.clone() {
        tokio::spawn(calendar_task(api, calendar_tx));
    }

    let mut core = Core::new(&config, Outbox { tx: outbound_tx, wake: wake.clone(), pending: Vec::new() }, command_tx, backfill_tx)?;
    core.start();
    core.outbox.flush();

    let mut snapshots = interval(config.snapshot_every);
    snapshots.set_missed_tick_behavior(MissedTickBehavior::Delay);
    tokio::pin!(shutdown);
    let result = loop {
        let session_change = core.next_session_change();
        tokio::select! {
            _ = &mut shutdown => break Ok(()),
            event = events.recv() => match event {
                Some(event) => core.on_stream(event),
                None => break Err(anyhow!("the Alpaca stream task stopped")),
            },
            request = requests.recv() => match request {
                Some(request) => core.on_request(request),
                None => break Err(anyhow!("the iceoryx2 thread stopped")),
            },
            Some(done) = backfills.recv() => core.on_backfill(done),
            Some(schedule) = calendars.recv() => core.on_schedule(schedule),
            _ = snapshots.tick() => core.on_timer(),
            _ = sleep_until(session_change) => core.on_timer(),
        }
        core.outbox.flush();
    };

    info!("md gateway stopping");
    drop(core);
    if tokio::time::timeout(Duration::from_secs(3), stream).await.is_err() {
        warn!("the Alpaca stream did not close in time");
    }
    wake.wake();
    tokio::task::spawn_blocking(move || ipc.join()).await.ok();
    result
}

// ---------- the core: all state, one task ----------

struct Outbox {
    tx: std_mpsc::Sender<Vec<Outbound>>,
    wake: WakeSender,
    pending: Vec<Outbound>,
}

impl Outbox {
    fn push(&mut self, message: Outbound) {
        self.pending.push(message);
    }

    /// Hands everything queued so far to the iceoryx2 thread as one batch, and wakes it.
    fn flush(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        if self.tx.send(std::mem::take(&mut self.pending)).is_ok() {
            self.wake.wake();
        }
    }
}

#[derive(Default)]
struct Seqs {
    top_of_book: u64,
    trades: u64,
    bars: u64,
    snapshot: u64,
}

fn next(counter: &mut u64) -> u64 {
    *counter += 1;
    *counter
}

struct Row {
    state: SymbolState,
    bars: BTreeMap<i64, LiveBar>,
    /// Trades newer than the last minute bar, so the day volume is right between bars.
    recent_trades: VecDeque<(i64, u64)>,
}

impl Row {
    fn new(symbol: Symbol) -> Self {
        let state = SymbolState { symbol, subscription: Subscription::Pending.into(), ..Default::default() };
        Self { state, bars: BTreeMap::new(), recent_trades: VecDeque::new() }
    }

    fn day_volume(&self) -> u64 {
        self.bars.values().map(|bar| bar.volume).sum::<u64>() + self.recent_trades.iter().map(|(_, size)| size).sum::<u64>()
    }

    fn new_day(&mut self) {
        self.bars.clear();
        self.recent_trades.clear();
    }
}

struct Core {
    feed: LiveFeed,
    started_ns: i64,
    watchlist: Vec<Symbol>,
    watchlist_path: Option<PathBuf>,
    rows: HashMap<Symbol, Row>,
    upstream: Upstream,
    was_live: bool,
    schedule: Schedule,
    session: Session,
    day: NaiveDate,
    seq: Seqs,
    outbox: Outbox,
    stream: mpsc::Sender<StreamCommand>,
    backfill_tx: mpsc::UnboundedSender<Backfilled>,
    bars_api: Option<(Arc<alpaca::Client>, Feed)>,
    backfill_repeat: Duration,
}

impl Core {
    fn new(
        config: &GatewayConfig,
        outbox: Outbox,
        stream: mpsc::Sender<StreamCommand>,
        backfill_tx: mpsc::UnboundedSender<Backfilled>,
    ) -> Result<Self> {
        let watchlist = match &config.watchlist_path {
            Some(path) if path.exists() => load_watchlist(path)?,
            _ => config.default_symbols.iter().copied().take(MAX_SYMBOLS).collect(),
        };
        let bars_feed = match config.feed {
            LiveFeed::Iex => Some(Feed::Iex),
            LiveFeed::Sip => Some(Feed::Sip),
            LiveFeed::Test => None,
        };
        let rows = watchlist.iter().map(|symbol| (*symbol, Row::new(*symbol))).collect();
        Ok(Self {
            feed: config.feed,
            started_ns: now_ns(),
            watchlist,
            watchlist_path: config.watchlist_path.clone(),
            rows,
            upstream: Upstream::Connecting,
            was_live: false,
            schedule: Schedule::default(),
            session: Session::Closed,
            day: trading_date(Utc::now()),
            seq: Seqs::default(),
            outbox,
            stream,
            backfill_tx,
            bars_api: config.bars_api.clone().zip(bars_feed),
            backfill_repeat: config.backfill_repeat,
        })
    }

    fn start(&mut self) {
        info!(symbols = ?self.watchlist, feed = %self.feed, "md gateway starting");
        self.save_watchlist();
        self.subscribe(true, self.watchlist.clone());
        self.backfill(self.watchlist.clone());
        self.push_snapshot();
    }

    fn subscribe(&self, add: bool, symbols: Vec<Symbol>) {
        if symbols.is_empty() {
            return;
        }
        let command = if add { StreamCommand::Subscribe(symbols) } else { StreamCommand::Unsubscribe(symbols) };
        if let Err(err) = self.stream.try_send(command) {
            error!(%err, "could not pass a subscription change to the Alpaca stream");
        }
    }

    fn save_watchlist(&self) {
        let Some(path) = &self.watchlist_path else { return };
        if let Err(err) = save_watchlist(path, &self.watchlist) {
            error!("saving the watchlist failed: {err:#}");
        }
    }

    // ----- Alpaca stream -----

    fn on_stream(&mut self, event: StreamEvent) {
        match event {
            StreamEvent::Upstream(state) => self.on_upstream(state),
            StreamEvent::Subscribed(symbols) => {
                for (symbol, row) in &mut self.rows {
                    let current = row.state.subscription.get();
                    if symbols.contains(symbol) {
                        row.state.subscription = Subscription::Active.into();
                    } else if current != Ok(Subscription::Rejected) {
                        row.state.subscription = Subscription::Pending.into();
                    }
                }
                self.push_snapshot();
            }
            StreamEvent::Rejected { symbols, code, message } => {
                warn!(?symbols, code, %message, "Alpaca rejected symbols");
                for symbol in symbols {
                    if let Some(row) = self.rows.get_mut(&symbol) {
                        row.state.subscription = Subscription::Rejected.into();
                    }
                }
                self.push_snapshot();
            }
            StreamEvent::Batch(events) => self.on_batch(events),
        }
    }

    fn on_upstream(&mut self, state: Upstream) {
        info!(?state, "upstream");
        self.upstream = state;
        match state {
            Upstream::Live if self.was_live => self.backfill(self.watchlist.clone()),
            Upstream::Live => self.was_live = true,
            Upstream::Reconnecting => {
                for row in self.rows.values_mut() {
                    if row.state.subscription.get() == Ok(Subscription::Active) {
                        row.state.subscription = Subscription::Pending.into();
                    }
                }
            }
            _ => {}
        }
        self.push_snapshot();
    }

    fn on_batch(&mut self, events: Vec<MarketEvent>) {
        let mut status_changed = false;
        for event in events {
            let Some(row) = self.rows.get_mut(&event.symbol()) else { continue };
            match event {
                MarketEvent::TopOfBook(mut top) => {
                    top.seq = next(&mut self.seq.top_of_book);
                    row.state.top_of_book = top;
                    row.state.last_update_ns = top.recv_ns;
                    self.outbox.push(Outbound::TopOfBook(top));
                }
                MarketEvent::Trade(mut trade) => {
                    trade.seq = next(&mut self.seq.trades);
                    row.state.last_trade = trade;
                    row.state.last_update_ns = trade.recv_ns;
                    row.recent_trades.push_back((trade.ts_ns, trade.size));
                    self.outbox.push(Outbound::Trade(trade));
                }
                MarketEvent::Bar(mut bar) => {
                    bar.seq = next(&mut self.seq.bars);
                    if bar.kind.get() == Ok(BarKind::Minute) {
                        let bar_end = bar.ts_ns + MINUTE_NS;
                        while row.recent_trades.front().is_some_and(|(ts, _)| *ts < bar_end) {
                            row.recent_trades.pop_front();
                        }
                    }
                    row.bars.insert(bar.ts_ns, bar);
                    self.outbox.push(Outbound::Bar(bar));
                }
                MarketEvent::Status(status) => {
                    row.state.trading_status = status.trading_status;
                    row.state.reason = status.reason;
                    status_changed = true;
                }
            }
        }
        if status_changed {
            self.push_snapshot();
        }
    }

    // ----- REST backfill -----

    /// Fetches today's bars from REST now and once more after `backfill_repeat`.
    fn backfill(&self, symbols: Vec<Symbol>) {
        let Some((api, feed)) = self.bars_api.clone() else { return };
        let start = new_york_midnight(trading_date(Utc::now()));
        let repeat = self.backfill_repeat;
        for symbol in symbols {
            let (api, done) = (api.clone(), self.backfill_tx.clone());
            tokio::spawn(async move {
                for attempt in 0..2 {
                    if attempt > 0 {
                        sleep(repeat).await;
                    }
                    let bars = api.get_bars_since(feed, symbol.as_str(), start).await;
                    let bars = bars.and_then(|bars| to_live_bars(symbol, &bars));
                    if done.send(Backfilled { symbol, bars }).is_err() {
                        return;
                    }
                }
            });
        }
    }

    fn on_backfill(&mut self, done: Backfilled) {
        let bars = match done.bars {
            Ok(bars) => bars,
            Err(err) => {
                warn!(symbol = %done.symbol, "backfill failed: {err:#}");
                return;
            }
        };
        let Some(row) = self.rows.get_mut(&done.symbol) else { return };
        let mut added = 0;
        for mut bar in bars {
            if row.bars.contains_key(&bar.ts_ns) {
                continue;
            }
            bar.seq = next(&mut self.seq.bars);
            row.bars.insert(bar.ts_ns, bar);
            self.outbox.push(Outbound::Bar(bar));
            added += 1;
        }
        if let Some(last) = row.bars.values().next_back() {
            let bar_end = last.ts_ns + MINUTE_NS;
            row.recent_trades.retain(|(ts, _)| *ts >= bar_end);
        }
        info!(symbol = %done.symbol, added, total = row.bars.len(), "backfilled today's bars");
        if added > 0 {
            self.push_snapshot();
        }
    }

    // ----- calendar, session and the heartbeat -----

    fn on_schedule(&mut self, schedule: Schedule) {
        self.schedule = schedule;
        self.on_timer();
    }

    fn next_session_change(&self) -> Instant {
        let now = Utc::now();
        match self.schedule.next_change(now).and_then(|at| (at - now).to_std().ok()) {
            Some(wait) => Instant::now() + wait + Duration::from_millis(1),
            None => Instant::now() + CALENDAR_REFRESH,
        }
    }

    fn on_timer(&mut self) {
        let now = Utc::now();
        let today = trading_date(now);
        if today != self.day {
            info!(%today, "new trading day");
            self.day = today;
            self.rows.values_mut().for_each(Row::new_day);
            self.backfill(self.watchlist.clone());
        }
        let session = self.schedule.session_at(now);
        if session != self.session {
            info!(?session, "session");
            self.session = session;
        }
        self.push_snapshot();
    }

    fn push_snapshot(&mut self) {
        let mut snapshot = Box::new(MdSnapshot {
            seq: next(&mut self.seq.snapshot),
            ts_ns: now_ns(),
            started_ns: self.started_ns,
            clock_offset_ns: clock::offset_ns(),
            clock_error_ns: clock::error_ns(),
            symbol_count: self.watchlist.len().min(MAX_SYMBOLS) as u32,
            upstream: self.upstream.into(),
            session: self.session.into(),
            feed: self.feed.into(),
            ..Default::default()
        });
        for (slot, symbol) in snapshot.symbols.iter_mut().zip(&self.watchlist) {
            let row = &self.rows[symbol];
            *slot = row.state;
            slot.day_volume = row.day_volume();
        }
        self.outbox.push(Outbound::Snapshot(snapshot));
    }

    // ----- requests from readers -----

    fn on_request(&mut self, incoming: IncomingRequest) {
        let request = incoming.request;
        let responses = match (request.kind.get(), Symbol::new(request.symbol.as_str())) {
            (Err(err), _) => vec![MdResponse::rejected(&err.to_string())],
            (_, Err(err)) => vec![MdResponse::rejected(&err.to_string())],
            (Ok(RequestKind::AddSymbol), Ok(symbol)) => vec![self.add_symbol(symbol)],
            (Ok(RequestKind::RemoveSymbol), Ok(symbol)) => vec![self.remove_symbol(symbol)],
            (Ok(RequestKind::TodayBars), Ok(symbol)) => self.today_bars(symbol),
        };
        debug!(kind = ?request.kind.get(), symbol = %request.symbol, answers = responses.len(), "request");
        self.outbox.push(Outbound::Reply { id: incoming.id, responses });
    }

    fn add_symbol(&mut self, symbol: Symbol) -> MdResponse {
        if self.rows.contains_key(&symbol) {
            return MdResponse::ok(&format!("{symbol} is already watched"));
        }
        if self.watchlist.len() >= MAX_SYMBOLS {
            return MdResponse::rejected(&format!("watchlist full ({MAX_SYMBOLS} symbols)"));
        }
        info!(%symbol, "adding symbol");
        self.watchlist.push(symbol);
        self.rows.insert(symbol, Row::new(symbol));
        self.save_watchlist();
        self.subscribe(true, vec![symbol]);
        self.backfill(vec![symbol]);
        self.push_snapshot();
        MdResponse::ok(&format!("added {symbol}"))
    }

    fn remove_symbol(&mut self, symbol: Symbol) -> MdResponse {
        if self.rows.remove(&symbol).is_none() {
            return MdResponse::rejected(&format!("{symbol} is not in the watchlist"));
        }
        info!(%symbol, "removing symbol");
        self.watchlist.retain(|s| *s != symbol);
        self.save_watchlist();
        self.subscribe(false, vec![symbol]);
        self.push_snapshot();
        MdResponse::ok(&format!("removed {symbol}"))
    }

    fn today_bars(&self, symbol: Symbol) -> Vec<MdResponse> {
        let Some(row) = self.rows.get(&symbol) else {
            return vec![MdResponse::rejected(&format!("{symbol} is not in the watchlist"))];
        };
        let skip = row.bars.len().saturating_sub(MAX_RESPONSES - 1);
        let mut responses: Vec<MdResponse> = row.bars.values().skip(skip).map(|bar| MdResponse::bar(*bar)).collect();
        responses.push(MdResponse::end());
        responses
    }
}

fn new_york_midnight(date: NaiveDate) -> DateTime<Utc> {
    New_York
        .from_local_datetime(&date.and_time(NaiveTime::MIN))
        .earliest()
        .map_or_else(|| date.and_time(NaiveTime::MIN).and_utc(), |local| local.with_timezone(&Utc))
}

fn to_live_bars(symbol: Symbol, bars: &[alpaca::Bar]) -> Result<Vec<LiveBar>> {
    let price = |value: f64| Price::from_f64(value).map_err(|err| anyhow!("{symbol}: {err}"));
    bars.iter()
        .map(|bar| {
            Ok(LiveBar {
                ts_ns: ts_ns(bar.ts),
                recv_ns: now_ns(),
                open: price(bar.open)?,
                high: price(bar.high)?,
                low: price(bar.low)?,
                close: price(bar.close)?,
                volume: bar.volume,
                trade_count: bar.trade_count,
                vwap: price(bar.vwap)?,
                symbol,
                kind: BarKind::Backfill.into(),
                ..Default::default()
            })
        })
        .collect()
}

async fn calendar_task(api: Arc<alpaca::Client>, schedules: mpsc::Sender<Schedule>) {
    loop {
        let today = trading_date(Utc::now());
        let fetched = api
            .get_calendar(today - TimeDelta::days(3), today + TimeDelta::days(10))
            .await
            .and_then(|days| Schedule::from_calendar(&days));
        let wait = match fetched {
            Ok(schedule) => {
                if schedules.send(schedule).await.is_err() {
                    return;
                }
                CALENDAR_REFRESH
            }
            Err(err) => {
                warn!("fetching the trading calendar failed: {err:#}");
                CALENDAR_RETRY
            }
        };
        sleep(wait).await;
    }
}

// ---------- watchlist file ----------

#[derive(Serialize, Deserialize)]
struct WatchlistFile {
    symbols: Vec<String>,
}

pub fn load_watchlist(path: &Path) -> Result<Vec<Symbol>> {
    let text = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let file: WatchlistFile = serde_json::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
    let mut symbols = Vec::new();
    for name in file.symbols {
        let symbol = Symbol::new(&name).with_context(|| format!("in {}", path.display()))?;
        if !symbols.contains(&symbol) {
            symbols.push(symbol);
        }
    }
    symbols.truncate(MAX_SYMBOLS);
    Ok(symbols)
}

pub fn save_watchlist(path: &Path, symbols: &[Symbol]) -> Result<()> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    }
    let file = WatchlistFile { symbols: symbols.iter().map(Symbol::to_string).collect() };
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, serde_json::to_string_pretty(&file)? + "\n").with_context(|| format!("writing {}", tmp.display()))?;
    std::fs::rename(&tmp, path).with_context(|| format!("renaming to {}", path.display()))?;
    Ok(())
}

// ---------- the iceoryx2 thread ----------

type ServerRequest = ActiveRequest<Ipc, MdRequest, (), MdResponse, ()>;

fn ipc_thread(
    prefix: &str,
    outbound: std_mpsc::Receiver<Vec<Outbound>>,
    wake: WakeReceiver,
    requests: mpsc::UnboundedSender<IncomingRequest>,
    ready: oneshot::Sender<Result<()>>,
) {
    let node = match create_node("md-gateway-alpaca") {
        Ok(node) => node,
        Err(err) => {
            let _ = ready.send(Err(err));
            return;
        }
    };
    let ports = match GatewayPorts::new(&node, prefix) {
        Ok(ports) => ports,
        Err(err) => {
            let _ = ready.send(Err(err));
            return;
        }
    };
    let _ = ready.send(Ok(()));
    if let Err(err) = ports.serve(&node, &outbound, &wake, &requests) {
        error!("iceoryx2 thread failed: {err:#}");
    }
}

struct GatewayPorts {
    top_of_book: iceoryx2::port::publisher::Publisher<Ipc, TopOfBook, ()>,
    trades: iceoryx2::port::publisher::Publisher<Ipc, Trade, ()>,
    bars: iceoryx2::port::publisher::Publisher<Ipc, LiveBar, ()>,
    snapshot: iceoryx2::port::publisher::Publisher<Ipc, MdSnapshot, ()>,
    server: iceoryx2::port::server::Server<Ipc, MdRequest, (), MdResponse, ()>,
    notify: iceoryx2::port::notifier::Notifier<Ipc>,
    requests: iceoryx2::port::listener::Listener<Ipc>,
}

impl GatewayPorts {
    fn new(node: &Node<Ipc>, prefix: &str) -> Result<Self> {
        let services = MdServices::open(node, prefix)?;
        fn already_running<E: std::fmt::Debug>(what: &'static str) -> impl FnOnce(E) -> anyhow::Error {
            move |err| anyhow!("{what}: {err:?}. Is another md gateway already running?")
        }
        Ok(Self {
            top_of_book: services.top_of_book.publisher_builder().create().map_err(already_running("top_of_book publisher"))?,
            trades: services.trades.publisher_builder().create().map_err(already_running("trades publisher"))?,
            bars: services.bars.publisher_builder().create().map_err(already_running("bars publisher"))?,
            snapshot: services.snapshot.publisher_builder().create().map_err(already_running("snapshot publisher"))?,
            server: services.cmd.server_builder().create().map_err(already_running("cmd server"))?,
            notify: services.notify.notifier_builder().create().map_err(ice("notify notifier"))?,
            requests: services.requests.listener_builder().create().map_err(ice("requests listener"))?,
        })
    }

    fn serve(
        &self,
        node: &Node<Ipc>,
        outbound: &std_mpsc::Receiver<Vec<Outbound>>,
        wake: &WakeReceiver,
        incoming: &mpsc::UnboundedSender<IncomingRequest>,
    ) -> Result<()> {
        let waitset = WaitSetBuilder::new()
            .signal_handling_mode(SignalHandlingMode::Disabled)
            .create::<Ipc>()
            .map_err(ice("creating the WaitSet"))?;
        let wake_guard = waitset.attach_notification(&wake.listener).map_err(ice("attaching the wake listener"))?;
        let request_guard = waitset.attach_notification(&self.requests).map_err(ice("attaching the requests listener"))?;
        let cleanup_guard = waitset.attach_interval(DEAD_NODE_CLEANUP).map_err(ice("attaching the cleanup timer"))?;
        let mut active: HashMap<u64, ServerRequest> = HashMap::new();
        let mut next_id = 0u64;
        let mut running = true;
        while running {
            let result = waitset.wait_and_process_once(|id| {
                if id.has_event_from(&wake_guard) {
                    wake.clear();
                    running = self.publish_all(outbound, &mut active);
                }
                if id.has_event_from(&request_guard) {
                    let _ = self.requests.try_wait(|_| {});
                    self.greet_new_readers();
                }
                if id.has_event_from(&cleanup_guard) {
                    let _ = node.try_cleanup_dead_nodes();
                }
                if running {
                    running = self.receive_requests(&mut active, &mut next_id, incoming);
                }
                if running { CallbackProgression::Continue } else { CallbackProgression::Stop }
            });
            if let Err(err) = result {
                return Err(anyhow!("WaitSet failed: {err:?}"));
            }
        }
        Ok(())
    }

    /// A reader rings the requests doorbell when it starts. Connecting to it now hands it the last
    /// snapshot (history 1) without waiting for the next heartbeat.
    fn greet_new_readers(&self) {
        let results = [
            self.snapshot.update_connections(),
            self.top_of_book.update_connections(),
            self.trades.update_connections(),
            self.bars.update_connections(),
        ];
        for err in results.into_iter().filter_map(Result::err) {
            warn!(?err, "connecting to a reader failed");
        }
        if let Err(err) = self.notify.notify() {
            warn!(?err, "ringing the readers' doorbell failed");
        }
    }

    /// Publishes everything the core queued, then rings the readers' doorbell once.
    /// Returns false when the core has gone away.
    fn publish_all(&self, outbound: &std_mpsc::Receiver<Vec<Outbound>>, active: &mut HashMap<u64, ServerRequest>) -> bool {
        let mut published = false;
        let mut core_alive = true;
        loop {
            match outbound.try_recv() {
                Ok(batch) => {
                    for message in batch {
                        self.publish(message, active);
                    }
                    published = true;
                }
                Err(std_mpsc::TryRecvError::Empty) => break,
                Err(std_mpsc::TryRecvError::Disconnected) => {
                    core_alive = false;
                    break;
                }
            }
        }
        if published && let Err(err) = self.notify.notify() {
            warn!(?err, "ringing the readers' doorbell failed");
        }
        core_alive
    }

    fn publish(&self, message: Outbound, active: &mut HashMap<u64, ServerRequest>) {
        let sent = match message {
            Outbound::TopOfBook(top) => self.top_of_book.send_copy(top).map(drop),
            Outbound::Trade(trade) => self.trades.send_copy(trade).map(drop),
            Outbound::Bar(bar) => self.bars.send_copy(bar).map(drop),
            Outbound::Snapshot(snapshot) => self.snapshot.send_copy(*snapshot).map(drop),
            Outbound::Reply { id, responses } => {
                if let Some(request) = active.remove(&id) {
                    for response in responses {
                        if let Err(err) = request.send_copy(response) {
                            warn!(?err, "answering a request failed");
                            break;
                        }
                    }
                }
                Ok(())
            }
        };
        if let Err(err) = sent {
            warn!(?err, "publishing failed");
        }
    }

    fn receive_requests(
        &self,
        active: &mut HashMap<u64, ServerRequest>,
        next_id: &mut u64,
        incoming: &mpsc::UnboundedSender<IncomingRequest>,
    ) -> bool {
        loop {
            match self.server.receive() {
                Ok(Some(request)) => {
                    *next_id += 1;
                    let payload = *request.payload();
                    active.insert(*next_id, request);
                    if incoming.send(IncomingRequest { id: *next_id, request: payload }).is_err() {
                        return false;
                    }
                }
                Ok(None) => return true,
                Err(err) => {
                    warn!(?err, "receiving a request failed");
                    return true;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn watchlist_round_trips_through_its_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("live/watchlist.json");
        let symbols: Vec<Symbol> = ["AAPL", "MSFT", "SPY"].iter().map(|s| Symbol::new(s).unwrap()).collect();
        save_watchlist(&path, &symbols).unwrap();
        assert_eq!(load_watchlist(&path).unwrap(), symbols);
        assert!(!path.with_extension("json.tmp").exists());

        std::fs::write(&path, r#"{"symbols":["AAPL","AAPL","bad symbol"]}"#).unwrap();
        assert!(load_watchlist(&path).is_err());
    }

    #[test]
    fn day_volume_counts_bars_and_the_trades_after_them() {
        let symbol = Symbol::new("AAPL").unwrap();
        let mut row = Row::new(symbol);
        row.bars.insert(0, LiveBar { volume: 100, ..Default::default() });
        row.bars.insert(MINUTE_NS, LiveBar { volume: 50, ..Default::default() });
        row.recent_trades.push_back((2 * MINUTE_NS + 5, 7));
        assert_eq!(row.day_volume(), 157);
        row.new_day();
        assert_eq!(row.day_volume(), 0);
    }

    #[test]
    fn new_york_midnight_follows_daylight_saving() {
        let winter = new_york_midnight(NaiveDate::from_ymd_opt(2026, 12, 8).unwrap());
        assert_eq!(winter.to_rfc3339(), "2026-12-08T05:00:00+00:00");
        let summer = new_york_midnight(NaiveDate::from_ymd_opt(2026, 6, 8).unwrap());
        assert_eq!(summer.to_rfc3339(), "2026-06-08T04:00:00+00:00");
    }

    #[test]
    fn rest_bars_become_backfill_bars() {
        let symbol = Symbol::new("AAPL").unwrap();
        let bar = alpaca::Bar {
            ts: "2026-12-08T14:30:00Z".parse().unwrap(),
            open: 189.1,
            high: 189.2,
            low: 189.0,
            close: 189.15,
            volume: 1200,
            trade_count: 30,
            vwap: 189.12,
        };
        let live = to_live_bars(symbol, &[bar]).unwrap();
        assert_eq!(live[0].kind.get(), Ok(BarKind::Backfill));
        assert_eq!(live[0].close, "189.15".parse().unwrap());
        assert_eq!(live[0].ts_ns, 1_796_740_200_000_000_000);
    }
}

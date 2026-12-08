//! The whole pipeline in one test process: Alpaca simulator → md gateway → shared memory → md client.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use chrono::{TimeDelta, Utc};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, timeout_at};
use trading_bot::alpaca;
use trading_bot::alpaca_sim::{AlpacaSim, SimConfig};
use trading_bot::alpaca_stream::StreamConfig;
use trading_bot::alpaca_wire::ts_ns;
use trading_bot::md_client::{ClientConfig, Health, MdClient, MdUpdate, RequestError};
use trading_bot::md_gateway::{self, GatewayConfig, load_watchlist};
use trading_bot::md_services::quiet_iceoryx_logs;
use trading_bot::msg::{
    BarKind, LiveFeed, MAX_SYMBOLS, MdSnapshot, Session, Subscription, Symbol, Upstream,
};

const WAIT: Duration = Duration::from_secs(10);
const PAUSED_AFTER: Duration = Duration::from_millis(700);

fn unique_prefix() -> String {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    format!("trading_bot_test/{}/{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed))
}

fn symbols(names: &[&str]) -> Vec<Symbol> {
    names.iter().map(|name| Symbol::new(name).unwrap()).collect()
}

fn fast_sim() -> SimConfig {
    SimConfig {
        tick: Duration::from_millis(20),
        top_of_book_per_sec: 20.0,
        trades_per_sec: 10.0,
        bar_interval: Duration::from_millis(200),
        history_bars: 20,
        ..Default::default()
    }
}

async fn start_sim(config: SimConfig) -> AlpacaSim {
    quiet_iceoryx_logs();
    let any_port = "127.0.0.1:0".parse().unwrap();
    AlpacaSim::start(config, any_port, any_port).await.unwrap()
}

struct Setup {
    prefix: String,
    dir: tempfile::TempDir,
}

impl Setup {
    fn new() -> Self {
        Self { prefix: unique_prefix(), dir: tempfile::tempdir().unwrap() }
    }

    fn watchlist(&self) -> PathBuf {
        self.dir.path().join("watchlist.json")
    }

    fn gateway_config(&self, sim: &AlpacaSim, default_symbols: &[&str], key: &str) -> GatewayConfig {
        let mut stream = StreamConfig::new(&sim.url("iex"), key, key);
        stream.connect_timeout = Duration::from_secs(2);
        stream.auth_timeout = Duration::from_secs(2);
        stream.backoff_min = Duration::from_millis(50);
        stream.backoff_max = Duration::from_millis(400);
        stream.idle_ping = Duration::from_millis(500);
        stream.pong_timeout = Duration::from_millis(500);
        let rest = Arc::new(alpaca::Client::new(&sim.rest_url(), key, key).unwrap());
        GatewayConfig {
            feed: LiveFeed::Iex,
            stream,
            bars_api: Some(rest.clone()),
            calendar_api: Some(rest),
            prefix: self.prefix.clone(),
            watchlist_path: Some(self.watchlist()),
            default_symbols: symbols(default_symbols),
            snapshot_every: Duration::from_millis(100),
            backfill_repeat: Duration::from_millis(300),
            ntp_server: None,
        }
    }

    fn client(&self, paused_after: Duration) -> MdClient {
        let config = ClientConfig {
            prefix: self.prefix.clone(),
            paused_after,
            request_timeout: Duration::from_secs(3),
            ..ClientConfig::new("md-e2e-test")
        };
        MdClient::start(config).unwrap()
    }
}

struct Gateway {
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<anyhow::Result<()>>,
}

impl Gateway {
    fn start(config: GatewayConfig) -> Self {
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(md_gateway::run(config, async {
            let _ = stopped.await;
        }));
        Self { stop: Some(stop), task }
    }

    async fn stop(mut self) {
        let _ = self.stop.take().unwrap().send(());
        tokio::time::timeout(WAIT, self.task).await.expect("gateway stops").unwrap().unwrap();
    }
}

async fn next(client: &mut MdClient, what: &str, mut wanted: impl FnMut(&MdUpdate) -> bool) -> MdUpdate {
    let deadline = Instant::now() + WAIT;
    loop {
        match timeout_at(deadline, client.updates.recv()).await {
            Ok(Some(update)) if wanted(&update) => return update,
            Ok(Some(_)) => {}
            Ok(None) => panic!("client stopped while waiting for {what}"),
            Err(_) => panic!("timed out waiting for {what}"),
        }
    }
}

async fn snapshot_where(client: &mut MdClient, what: &str, wanted: impl Fn(&MdSnapshot) -> bool) -> MdSnapshot {
    let MdUpdate::Snapshot(snapshot) =
        next(client, what, |u| matches!(u, MdUpdate::Snapshot(s) if wanted(s))).await
    else {
        unreachable!()
    };
    *snapshot
}

fn watched(snapshot: &MdSnapshot) -> Vec<&str> {
    snapshot.symbols().iter().map(|s| s.symbol.as_str()).collect()
}

fn all_active(snapshot: &MdSnapshot) -> bool {
    snapshot.symbol_count > 0
        && snapshot.symbols().iter().all(|s| s.subscription.get() == Ok(Subscription::Active))
}

#[tokio::test]
async fn data_flows_from_alpaca_to_readers() {
    let sim = start_sim(fast_sim()).await;
    let setup = Setup::new();
    let gateway = Gateway::start(setup.gateway_config(&sim, &["AAPL", "MSFT"], "key"));
    let mut client = setup.client(PAUSED_AFTER);

    assert_eq!(next(&mut client, "live", |u| matches!(u, MdUpdate::Health(_))).await, MdUpdate::Health(Health::Live));
    let snapshot = snapshot_where(&mut client, "both symbols active", all_active).await;
    assert_eq!(watched(&snapshot), vec!["AAPL", "MSFT"]);
    assert_eq!(snapshot.upstream.get(), Ok(Upstream::Live));
    assert_eq!(snapshot.session.get(), Ok(Session::Regular), "the simulator's calendar is always open");
    assert_eq!(snapshot.feed.get(), Ok(LiveFeed::Iex));

    let mut last_top_seq = 0;
    for _ in 0..5 {
        let MdUpdate::TopOfBook(top) = next(&mut client, "top of book", |u| matches!(u, MdUpdate::TopOfBook(_))).await
        else {
            unreachable!()
        };
        assert!(top.seq > last_top_seq, "sequence numbers grow");
        assert!(top.bid < top.ask);
        assert!(top.recv_ns >= top.ts_ns, "received after it happened");
        last_top_seq = top.seq;
    }
    let MdUpdate::Trade(trade) = next(&mut client, "trade", |u| matches!(u, MdUpdate::Trade(_))).await else {
        unreachable!()
    };
    assert!(trade.size > 0 && trade.recv_ns > 0);
    let MdUpdate::Bar(bar) =
        next(&mut client, "live bar", |u| matches!(u, MdUpdate::Bar(b) if b.kind.get() == Ok(BarKind::Minute))).await
    else {
        unreachable!()
    };
    assert!(bar.low <= bar.close && bar.close <= bar.high);
    let snapshot = snapshot_where(&mut client, "day volume", |s| s.symbols()[0].day_volume > 0).await;
    assert!(snapshot.symbols()[0].last_trade.seq > 0 || snapshot.symbols()[1].last_trade.seq > 0);
    gateway.stop().await;
}

#[tokio::test]
async fn a_late_reader_gets_the_last_snapshot_at_once() {
    let sim = start_sim(fast_sim()).await;
    let setup = Setup::new();
    let mut config = setup.gateway_config(&sim, &["AAPL"], "key");
    config.snapshot_every = Duration::from_secs(60);
    let gateway = Gateway::start(config);
    let mut early = setup.client(Duration::from_secs(60));
    snapshot_where(&mut early, "first snapshot", all_active).await;
    sleep(Duration::from_millis(300)).await;

    let started = Instant::now();
    let mut late = setup.client(Duration::from_secs(60));
    let snapshot = snapshot_where(&mut late, "history snapshot", |_| true).await;
    assert!(started.elapsed() < Duration::from_millis(500), "took {:?}", started.elapsed());
    assert_eq!(watched(&snapshot), vec!["AAPL"]);
    gateway.stop().await;
}

#[tokio::test]
async fn readers_pause_when_the_gateway_stops_and_resume_when_it_returns() {
    let sim = start_sim(fast_sim()).await;
    let setup = Setup::new();
    let gateway = Gateway::start(setup.gateway_config(&sim, &["AAPL"], "key"));
    let mut client = setup.client(PAUSED_AFTER);
    snapshot_where(&mut client, "first snapshot", all_active).await;

    gateway.stop().await;
    let stopped = Instant::now();
    next(&mut client, "paused", |u| *u == MdUpdate::Health(Health::Paused)).await;
    assert!(stopped.elapsed() >= PAUSED_AFTER - Duration::from_millis(150));

    let gateway = Gateway::start(setup.gateway_config(&sim, &["AAPL"], "key"));
    next(&mut client, "live again", |u| *u == MdUpdate::Health(Health::Live)).await;
    snapshot_where(&mut client, "snapshot from the new gateway", all_active).await;
    next(&mut client, "data from the new gateway", |u| matches!(u, MdUpdate::TopOfBook(_))).await;
    gateway.stop().await;
}

#[tokio::test]
async fn alpaca_dropping_keeps_readers_live_and_fills_the_gap() {
    let sim = start_sim(fast_sim()).await;
    let setup = Setup::new();
    let mut config = setup.gateway_config(&sim, &["AAPL"], "key");
    config.stream.backoff_min = Duration::from_millis(700);
    let gateway = Gateway::start(config);
    let mut client = setup.client(PAUSED_AFTER);
    snapshot_where(&mut client, "first snapshot", all_active).await;
    next(&mut client, "a live bar", |u| matches!(u, MdUpdate::Bar(b) if b.kind.get() == Ok(BarKind::Minute))).await;

    sim.control().drop_connections();
    let mut saw_paused = false;
    next(&mut client, "upstream reconnecting", |u| {
        saw_paused |= *u == MdUpdate::Health(Health::Paused);
        matches!(u, MdUpdate::Snapshot(s) if s.upstream.get() == Ok(Upstream::Reconnecting))
    })
    .await;
    next(&mut client, "bars made while Alpaca was away", |u| {
        saw_paused |= *u == MdUpdate::Health(Health::Paused);
        matches!(u, MdUpdate::Bar(b) if b.kind.get() == Ok(BarKind::Backfill))
    })
    .await;
    snapshot_where(&mut client, "upstream live again", |s| s.upstream.get() == Ok(Upstream::Live) && all_active(s)).await;
    let live_again = Utc::now();
    assert!(!saw_paused, "the gateway process never went away, so readers never pause");
    sleep(Duration::from_millis(800)).await;

    let rest = alpaca::Client::new(&sim.rest_url(), "key", "key").unwrap();
    let truth = rest.get_bars_since(alpaca::Feed::Iex, "AAPL", live_again - TimeDelta::hours(1)).await.unwrap();
    let ours = client.requests.today_bars(Symbol::new("AAPL").unwrap()).await.unwrap();
    let ours: BTreeSet<i64> = ours.iter().map(|bar| bar.ts_ns).collect();
    let missing: Vec<_> = truth.iter().filter(|bar| bar.ts <= live_again && !ours.contains(&ts_ns(bar.ts))).collect();
    assert!(missing.is_empty(), "bars the simulator made but the gateway lacks: {missing:?}");
    gateway.stop().await;
}

#[tokio::test]
async fn wrong_keys_are_reported_in_the_snapshot() {
    let sim = start_sim(SimConfig { credentials: Some(("right".into(), "right".into())), ..fast_sim() }).await;
    let setup = Setup::new();
    let gateway = Gateway::start(setup.gateway_config(&sim, &["AAPL"], "wrong"));
    let mut client = setup.client(PAUSED_AFTER);
    let snapshot = snapshot_where(&mut client, "auth failed", |s| s.upstream.get() == Ok(Upstream::AuthFailed)).await;
    assert_eq!(snapshot.symbols()[0].subscription.get(), Ok(Subscription::Pending));
    assert_eq!(snapshot.session.get(), Ok(Session::Closed), "no calendar without valid keys");
    gateway.stop().await;
}

#[tokio::test]
async fn requests_change_the_watchlist() {
    let sim = start_sim(fast_sim()).await;
    let setup = Setup::new();
    let gateway = Gateway::start(setup.gateway_config(&sim, &["AAPL"], "key"));
    let mut client = setup.client(PAUSED_AFTER);
    snapshot_where(&mut client, "first snapshot", all_active).await;
    let requests = client.requests.clone();
    let msft = Symbol::new("MSFT").unwrap();

    assert_eq!(requests.add_symbol(msft).await.unwrap(), "added MSFT");
    assert_eq!(requests.add_symbol(msft).await.unwrap(), "MSFT is already watched");
    snapshot_where(&mut client, "MSFT active", |s| watched(s) == ["AAPL", "MSFT"] && all_active(s)).await;
    next(&mut client, "MSFT data", |u| matches!(u, MdUpdate::TopOfBook(t) if t.symbol == msft)).await;
    assert_eq!(load_watchlist(&setup.watchlist()).unwrap(), symbols(&["AAPL", "MSFT"]));

    assert_eq!(requests.remove_symbol(msft).await.unwrap(), "removed MSFT");
    assert_eq!(
        requests.remove_symbol(msft).await,
        Err(RequestError::Rejected("MSFT is not in the watchlist".into()))
    );
    snapshot_where(&mut client, "MSFT gone", |s| watched(s) == ["AAPL"]).await;

    for index in 1..MAX_SYMBOLS {
        requests.add_symbol(Symbol::new(&format!("S{index}")).unwrap()).await.unwrap();
    }
    let full = requests.add_symbol(Symbol::new("ONEMORE").unwrap()).await;
    assert_eq!(full, Err(RequestError::Rejected(format!("watchlist full ({MAX_SYMBOLS} symbols)"))));
    gateway.stop().await;
}

#[tokio::test]
async fn today_bars_include_backfilled_and_live_bars() {
    let sim = start_sim(fast_sim()).await;
    let setup = Setup::new();
    let gateway = Gateway::start(setup.gateway_config(&sim, &["AAPL"], "key"));
    let mut client = setup.client(PAUSED_AFTER);
    let live = next(&mut client, "a live bar", |u| matches!(u, MdUpdate::Bar(b) if b.kind.get() == Ok(BarKind::Minute))).await;
    let MdUpdate::Bar(live) = live else { unreachable!() };

    let bars = client.requests.today_bars(Symbol::new("AAPL").unwrap()).await.unwrap();
    assert!(bars.windows(2).all(|pair| pair[0].ts_ns < pair[1].ts_ns), "oldest first");
    let backfilled = bars.iter().filter(|b| b.kind.get() == Ok(BarKind::Backfill)).count();
    assert!(backfilled >= 10, "most of the 20 history bars (REST cuts the end to whole seconds), got {backfilled}");
    assert!(bars.iter().any(|b| b.ts_ns == live.ts_ns), "and the live ones");
    let unknown = client.requests.today_bars(Symbol::new("ZZZ").unwrap()).await;
    assert_eq!(unknown, Err(RequestError::Rejected("ZZZ is not in the watchlist".into())));
    gateway.stop().await;
}

#[tokio::test]
async fn a_second_gateway_is_refused() {
    let sim = start_sim(fast_sim()).await;
    let setup = Setup::new();
    let gateway = Gateway::start(setup.gateway_config(&sim, &["AAPL"], "key"));
    let mut client = setup.client(PAUSED_AFTER);
    snapshot_where(&mut client, "first snapshot", |_| true).await;

    let second = md_gateway::run(setup.gateway_config(&sim, &["AAPL"], "key"), std::future::pending()).await;
    let message = format!("{:#}", second.unwrap_err());
    assert!(message.contains("already running"), "{message}");
    gateway.stop().await;
}

#[tokio::test]
async fn requests_fail_fast_without_a_gateway() {
    quiet_iceoryx_logs();
    let setup = Setup::new();
    let mut client = setup.client(PAUSED_AFTER);
    let started = Instant::now();
    let answer = client.requests.add_symbol(Symbol::new("AAPL").unwrap()).await;
    assert_eq!(answer, Err(RequestError::GatewayNotRunning));
    assert!(started.elapsed() < Duration::from_millis(200));
    next(&mut client, "paused", |u| *u == MdUpdate::Health(Health::Paused)).await;
}

#[tokio::test]
async fn the_watchlist_survives_a_restart() {
    let sim = start_sim(fast_sim()).await;
    let setup = Setup::new();
    let gateway = Gateway::start(setup.gateway_config(&sim, &["AAPL"], "key"));
    let mut client = setup.client(PAUSED_AFTER);
    snapshot_where(&mut client, "first snapshot", all_active).await;
    client.requests.add_symbol(Symbol::new("NVDA").unwrap()).await.unwrap();
    gateway.stop().await;

    let gateway = Gateway::start(setup.gateway_config(&sim, &["SPY"], "key"));
    snapshot_where(&mut client, "saved watchlist", |s| watched(s) == ["AAPL", "NVDA"]).await;
    gateway.stop().await;
}

// ---------- the real binary, killed with SIGKILL ----------

fn spawn_gateway(sim: &AlpacaSim, setup: &Setup) -> Child {
    let logs: &Path = setup.dir.path();
    Command::new(env!("CARGO_BIN_EXE_md-gateway-alpaca"))
        .args(["--feed", "iex", "--symbols", "AAPL", "--snapshot-ms", "100", "--prefix", &setup.prefix])
        .arg("--watchlist")
        .arg(setup.watchlist())
        .arg("--log-dir")
        .arg(logs)
        .env("APCA_STREAM_URL", format!("ws://{}", sim.addr()))
        .env("APCA_DATA_URL", sim.rest_url())
        .env("APCA_API_BASE_URL", sim.rest_url())
        .env("APCA_API_KEY_ID", "key")
        .env("APCA_API_SECRET_KEY", "secret")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("md-gateway-alpaca starts")
}

#[tokio::test]
async fn a_killed_gateway_process_is_replaced_without_restarting_readers() {
    let sim = start_sim(SimConfig { max_connections: 2, ..fast_sim() }).await;
    let setup = Setup::new();
    let mut process = spawn_gateway(&sim, &setup);
    let mut client = setup.client(PAUSED_AFTER);
    snapshot_where(&mut client, "snapshot from the process", all_active).await;
    next(&mut client, "data from the process", |u| matches!(u, MdUpdate::TopOfBook(_))).await;

    process.kill().unwrap();
    process.wait().unwrap();
    next(&mut client, "paused after kill -9", |u| *u == MdUpdate::Health(Health::Paused)).await;

    let mut process = spawn_gateway(&sim, &setup);
    next(&mut client, "live with the new process", |u| *u == MdUpdate::Health(Health::Live)).await;
    snapshot_where(&mut client, "new process subscribed", all_active).await;
    let MdUpdate::TopOfBook(top) = next(&mut client, "data again", |u| matches!(u, MdUpdate::TopOfBook(_))).await else {
        unreachable!()
    };
    assert!(top.seq > 0);
    process.kill().unwrap();
    process.wait().unwrap();
}

use std::time::Duration;

use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, timeout, timeout_at};
use chrono::{TimeDelta, Utc};
use trading_bot::alpaca;
use trading_bot::alpaca_sim::{AlpacaSim, SimConfig};
use trading_bot::alpaca_stream::{self, StreamCommand, StreamConfig, StreamEvent};
use trading_bot::alpaca_wire::MarketEvent;
use trading_bot::msg::{BarKind, Symbol, Upstream, text};

const WAIT: Duration = Duration::from_secs(5);

fn fast_sim() -> SimConfig {
    SimConfig {
        tick: Duration::from_millis(20),
        top_of_book_per_sec: 25.0,
        trades_per_sec: 15.0,
        bar_interval: Duration::from_millis(300),
        auth_timeout: Duration::from_secs(2),
        ..Default::default()
    }
}

async fn start_sim(config: SimConfig) -> AlpacaSim {
    let any_port = "127.0.0.1:0".parse().unwrap();
    AlpacaSim::start(config, any_port, any_port).await.unwrap()
}

fn fast_client(url: &str) -> StreamConfig {
    let mut config = StreamConfig::new(url, "key", "secret");
    config.connect_timeout = Duration::from_secs(2);
    config.auth_timeout = Duration::from_secs(2);
    config.backoff_min = Duration::from_millis(50);
    config.backoff_max = Duration::from_millis(400);
    config.connection_limit_wait = Duration::from_millis(500);
    config.idle_ping = Duration::from_millis(300);
    config.pong_timeout = Duration::from_millis(300);
    config
}

fn symbols(names: &[&str]) -> Vec<Symbol> {
    names.iter().map(|name| Symbol::new(name).unwrap()).collect()
}

struct Client {
    commands: mpsc::Sender<StreamCommand>,
    events: mpsc::Receiver<StreamEvent>,
    task: JoinHandle<()>,
}

impl Client {
    fn start(config: StreamConfig) -> Self {
        let (commands, command_rx) = mpsc::channel(16);
        let (event_tx, events) = mpsc::channel(4096);
        let task = tokio::spawn(alpaca_stream::run(config, command_rx, event_tx));
        Self { commands, events, task }
    }

    async fn subscribe(&self, names: &[&str]) {
        self.commands.send(StreamCommand::Subscribe(symbols(names))).await.unwrap();
    }

    async fn unsubscribe(&self, names: &[&str]) {
        self.commands.send(StreamCommand::Unsubscribe(symbols(names))).await.unwrap();
    }

    async fn wait_for(&mut self, what: &str, mut wanted: impl FnMut(&StreamEvent) -> bool) -> StreamEvent {
        let deadline = Instant::now() + WAIT;
        loop {
            match timeout_at(deadline, self.events.recv()).await {
                Ok(Some(event)) if wanted(&event) => return event,
                Ok(Some(_)) => {}
                Ok(None) => panic!("stream ended while waiting for {what}"),
                Err(_) => panic!("timed out waiting for {what}"),
            }
        }
    }

    async fn wait_upstream(&mut self, state: Upstream) {
        self.wait_for(&format!("{state:?}"), |event| *event == StreamEvent::Upstream(state)).await;
    }

    async fn wait_subscribed(&mut self, names: &[&str]) {
        let expected = symbols(names);
        self.wait_for(&format!("subscription {names:?}"), |event| {
            matches!(event, StreamEvent::Subscribed(list) if *list == expected)
        })
        .await;
    }

    async fn wait_batch(&mut self, what: &str, wanted: impl Fn(&MarketEvent) -> bool) -> MarketEvent {
        let mut found = None;
        self.wait_for(what, |event| match event {
            StreamEvent::Batch(batch) => {
                found = batch.iter().find(|e| wanted(e)).copied();
                found.is_some()
            }
            _ => false,
        })
        .await;
        found.unwrap()
    }
}

#[tokio::test]
async fn live_data_arrives_as_our_types() {
    let sim = start_sim(fast_sim()).await;
    let mut client = Client::start(fast_client(&sim.url("iex")));
    client.wait_upstream(Upstream::Connecting).await;
    client.wait_upstream(Upstream::Live).await;
    client.subscribe(&["AAPL", "MSFT"]).await;
    client.wait_subscribed(&["AAPL", "MSFT"]).await;

    let MarketEvent::TopOfBook(top) =
        client.wait_batch("top of book", |e| matches!(e, MarketEvent::TopOfBook(_))).await
    else {
        unreachable!()
    };
    assert!(top.bid < top.ask, "{top:?}");
    assert!(top.bid_size > 0 && top.ask_size > 0);

    let MarketEvent::Trade(trade) = client.wait_batch("trade", |e| matches!(e, MarketEvent::Trade(_))).await else {
        unreachable!()
    };
    assert!(trade.size > 0 && trade.trade_id > 0);

    let MarketEvent::Bar(bar) = client.wait_batch("bar", |e| matches!(e, MarketEvent::Bar(_))).await else {
        unreachable!()
    };
    assert_eq!(bar.kind.get(), Ok(BarKind::Minute));
    assert!(bar.low <= bar.open && bar.open <= bar.high);
    assert!(bar.low <= bar.close && bar.close <= bar.high);
    assert!(bar.low <= bar.vwap && bar.vwap <= bar.high);
    assert!(bar.volume > 0 && bar.trade_count > 0);

    client.wait_for("a frame with several messages", |e| matches!(e, StreamEvent::Batch(b) if b.len() > 1)).await;
}

#[tokio::test]
async fn wrong_keys_stop_without_retrying() {
    let sim = start_sim(SimConfig { credentials: Some(("right".into(), "right".into())), ..fast_sim() }).await;
    let mut client = Client::start(fast_client(&sim.url("iex")));
    client.wait_upstream(Upstream::AuthFailed).await;
    sleep(Duration::from_millis(400)).await;
    assert_eq!(sim.control().accepted_connections(), 1);
    assert!(!client.task.is_finished(), "the stream task stays up and reports the failure");
}

#[tokio::test]
async fn reconnects_and_resubscribes_after_a_drop() {
    let sim = start_sim(fast_sim()).await;
    let mut client = Client::start(fast_client(&sim.url("iex")));
    client.wait_upstream(Upstream::Live).await;
    client.subscribe(&["AAPL"]).await;
    client.wait_subscribed(&["AAPL"]).await;
    client.wait_batch("data", |_| true).await;

    sim.control().drop_connections();
    client.wait_upstream(Upstream::Reconnecting).await;
    client.wait_upstream(Upstream::Live).await;
    client.wait_subscribed(&["AAPL"]).await;
    client.wait_batch("data after reconnect", |e| e.symbol().as_str() == "AAPL").await;
    assert_eq!(sim.control().accepted_connections(), 2);
    assert_eq!(sim.control().subscribed_symbols().into_iter().collect::<Vec<_>>(), vec!["AAPL"]);
}

#[tokio::test]
async fn a_frozen_server_is_detected_by_ping() {
    let sim = start_sim(SimConfig { max_connections: 2, ..fast_sim() }).await;
    let mut client = Client::start(fast_client(&sim.url("iex")));
    client.wait_upstream(Upstream::Live).await;
    client.subscribe(&["AAPL"]).await;
    client.wait_batch("data", |_| true).await;

    sim.control().freeze_connections();
    let frozen_at = Instant::now();
    client.wait_upstream(Upstream::Reconnecting).await;
    assert!(frozen_at.elapsed() >= Duration::from_millis(300), "detected only after idle ping + pong timeout");
    client.wait_upstream(Upstream::Live).await;
    client.wait_batch("data on the new connection", |_| true).await;
}

#[tokio::test]
async fn connection_limit_waits_longer_then_recovers() {
    let sim = start_sim(fast_sim()).await;
    let mut first = Client::start(fast_client(&sim.url("iex")));
    first.wait_upstream(Upstream::Live).await;

    let mut second = Client::start(fast_client(&sim.url("iex")));
    second.wait_upstream(Upstream::Reconnecting).await;
    let limited_at = Instant::now();
    drop(first.commands);
    timeout(WAIT, first.task).await.unwrap().unwrap();

    second.wait_upstream(Upstream::Live).await;
    assert!(limited_at.elapsed() >= Duration::from_millis(450), "waited the connection-limit pause, not the short backoff");
}

#[tokio::test]
async fn unsubscribe_stops_that_symbol() {
    let sim = start_sim(fast_sim()).await;
    let mut client = Client::start(fast_client(&sim.url("iex")));
    client.wait_upstream(Upstream::Live).await;
    client.subscribe(&["AAPL", "MSFT"]).await;
    client.wait_subscribed(&["AAPL", "MSFT"]).await;
    client.wait_batch("MSFT data", |e| e.symbol().as_str() == "MSFT").await;

    client.unsubscribe(&["MSFT"]).await;
    client.wait_subscribed(&["AAPL"]).await;
    let until = Instant::now() + Duration::from_millis(400);
    while let Ok(Some(event)) = timeout_at(until, client.events.recv()).await {
        if let StreamEvent::Batch(batch) = event {
            assert!(batch.iter().all(|e| e.symbol().as_str() == "AAPL"), "{batch:?}");
        }
    }
}

#[tokio::test]
async fn symbol_limit_rejects_the_extra_symbols() {
    let sim = start_sim(SimConfig { max_symbols: 2, ..fast_sim() }).await;
    let mut client = Client::start(fast_client(&sim.url("iex")));
    client.wait_upstream(Upstream::Live).await;
    client.subscribe(&["AAPL", "MSFT"]).await;
    client.wait_subscribed(&["AAPL", "MSFT"]).await;

    client.subscribe(&["NVDA"]).await;
    let rejected = client.wait_for("rejection", |e| matches!(e, StreamEvent::Rejected { .. })).await;
    let StreamEvent::Rejected { symbols: rejected_symbols, code, .. } = rejected else { unreachable!() };
    assert_eq!((rejected_symbols, code), (symbols(&["NVDA"]), 405));
    assert_eq!(sim.control().subscribed_symbols().into_iter().collect::<Vec<_>>(), vec!["AAPL", "MSFT"]);
}

#[tokio::test]
async fn trading_status_is_converted() {
    let sim = start_sim(SimConfig { top_of_book_per_sec: 0.0, trades_per_sec: 0.0, ..fast_sim() }).await;
    let mut client = Client::start(fast_client(&sim.url("iex")));
    client.wait_upstream(Upstream::Live).await;
    client.subscribe(&["AAPL"]).await;
    client.wait_subscribed(&["AAPL"]).await;

    sim.control().send_status("AAPL", "H", "T12");
    let MarketEvent::Status(status) = client.wait_batch("status", |e| matches!(e, MarketEvent::Status(_))).await else {
        unreachable!()
    };
    assert_eq!((status.symbol.as_str(), text(&status.trading_status), text(&status.reason)), ("AAPL", "H", "T12"));
}

#[tokio::test]
async fn closing_the_command_channel_shuts_down_cleanly() {
    let sim = start_sim(fast_sim()).await;
    let mut client = Client::start(fast_client(&sim.url("iex")));
    client.wait_upstream(Upstream::Live).await;
    drop(client.commands);
    timeout(WAIT, client.task).await.expect("stream task ends").unwrap();
    let deadline = Instant::now() + WAIT;
    while sim.control().authenticated_connections() > 0 {
        assert!(Instant::now() < deadline, "the simulator saw the connection close");
        sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn rest_api_serves_bars_clock_and_calendar() {
    let sim = start_sim(SimConfig { history_bars: 30, ..fast_sim() }).await;
    let rest = alpaca::Client::new(&sim.rest_url(), "key", "secret").unwrap();
    let now = Utc::now();
    let later = now + TimeDelta::minutes(1);
    let made_up = rest.get_bars(alpaca::Feed::Iex, "AAPL", now - TimeDelta::days(1), later).await.unwrap();
    assert_eq!(made_up.len(), 30, "history appears the first time a symbol is asked for");
    assert!(made_up.windows(2).all(|pair| pair[0].ts < pair[1].ts));

    let mut client = Client::start(fast_client(&sim.url("iex")));
    client.wait_upstream(Upstream::Live).await;
    client.subscribe(&["AAPL"]).await;
    let MarketEvent::Bar(live) = client.wait_batch("bar", |e| matches!(e, MarketEvent::Bar(_))).await else {
        unreachable!()
    };
    let bars = rest.get_bars(alpaca::Feed::Iex, "AAPL", now - TimeDelta::days(1), later).await.unwrap();
    assert!(bars.len() > 30);
    assert!(bars.iter().any(|bar| bar.ts.timestamp_nanos_opt() == Some(live.ts_ns)), "live bars are kept for REST too");

    let clock = rest.get_clock().await.unwrap();
    assert!(clock.is_open);
    let today = now.date_naive();
    let calendar = rest.get_calendar(today, today + TimeDelta::days(2)).await.unwrap();
    assert_eq!(calendar.len(), 3);
    let schedule = trading_bot::session::Schedule::from_calendar(&calendar).unwrap();
    assert_eq!(schedule.session_at(Utc::now()), trading_bot::msg::Session::Regular);

    let wrong = alpaca::Client::new(&sim.rest_url(), "", "").unwrap();
    assert!(wrong.get_clock().await.is_err());
}

#[tokio::test]
async fn the_market_continues_across_reconnects() {
    let sim = start_sim(fast_sim()).await;
    let mut client = Client::start(fast_client(&sim.url("iex")));
    client.wait_upstream(Upstream::Live).await;
    client.subscribe(&["AAPL"]).await;
    let first = client.wait_batch("trade", |e| matches!(e, MarketEvent::Trade(_))).await;
    sim.control().drop_connections();
    client.wait_upstream(Upstream::Reconnecting).await;
    client.wait_upstream(Upstream::Live).await;
    let MarketEvent::Trade(after) = client.wait_batch("trade", |e| matches!(e, MarketEvent::Trade(_))).await else {
        unreachable!()
    };
    let MarketEvent::Trade(before) = first else { unreachable!() };
    assert!(after.trade_id > before.trade_id, "trade ids keep counting: one market, not one per connection");
    let distance = (after.price - before.price).nanos().abs();
    assert!(distance < trading_bot::msg::Price::from_cents(500).nanos(), "price continues from where it was");
}
